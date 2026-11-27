package mqtt

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

// A per-client identity request the server refuses to carry ends the wait at once (issue
// #191), and the barrier that observes the refusal never stands between a reply and its
// admission. The barrier's seams are process-wide, so the tests that set one are not
// parallel.

// identityNATS starts a NATS server from conf and returns it with a function that rewrites
// its config file to another conf, for a reload. The store directory is in the file, since a
// reload refuses a store directory the file does not name.
func identityNATS(t *testing.T, conf string) (*natsserver.Server, func(string)) {
	t.Helper()
	path, store := t.TempDir()+"/identity.conf", t.TempDir()
	write := func(conf string) {
		conf = strings.Replace(conf, "\njetstream: enabled\n", fmt.Sprintf("\njetstream: { store_dir: %q }\n", store), 1)
		if err := os.WriteFile(path, []byte(conf), 0o600); err != nil {
			t.Fatalf("write config: %v", err)
		}
	}
	write(conf)
	opts, err := natsserver.ProcessConfigFile(path)
	if err != nil {
		t.Fatalf("parse config: %v", err)
	}
	opts.NoSigs = true
	srv, err := natsserver.NewServer(opts)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats not ready")
	}
	t.Cleanup(srv.Shutdown)
	return srv, write
}

func identityConn(t *testing.T, srv *natsserver.Server, user, pass string) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(srv.ClientURL(), nats.UserInfo(user, pass), nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) {}))
	if err != nil {
		t.Fatalf("connect %s: %v", user, err)
	}
	t.Cleanup(nc.Close)
	return nc
}

// identityViolation is the error nats.go records for a publish the server denied.
func identityViolation(subject string) error {
	return fmt.Errorf("%w: Permissions Violation for Publish to %q", nats.ErrPermissionViolation, subject)
}

func withIdentityBarrierFlush(t *testing.T, fn func(context.Context) error) {
	t.Helper()
	mqttTestIdentityBarrierFlushV.Store(&fn)
	t.Cleanup(func() { mqttTestIdentityBarrierFlushV.Store(nil) })
}

// TestDeniedIdentityRequestRefusesWithoutWaiting: a client denied publish on the identity
// subject is refused as unanswered, at once, naming the denial rather than a timeout.
func TestDeniedIdentityRequestRefusesWithoutWaiting(t *testing.T) {
	srv, _ := identityNATS(t, authzConfNoSysAccess)
	svc := identityConn(t, srv, "svc", "svcpw")
	alice := identityConn(t, srv, "alice", "pw")

	start := time.Now()
	_, err := mqttFetchIdentity(alice, svc)
	took := time.Since(start)
	if !errors.Is(err, errMQTTIdentityUnavailable) {
		t.Fatalf("a denied identity request must refuse as unanswered, got %v", err)
	}
	if errors.Is(err, nats.ErrTimeout) || !errors.Is(err, errMQTTIdentityRequestDenied) ||
		!errors.Is(err, nats.ErrPermissionViolation) {
		t.Fatalf("the refusal must name the denial the server reported, not a timeout: %v", err)
	}
	if took >= mqttUserInfoTimeout {
		t.Fatalf("the refusal took %v: it waited out the %v bound for a denial reported at once", took, mqttUserInfoTimeout)
	}
}

// TestIdentityRequestDeniedDecision: only a NEW publish violation naming the identity subject
// is this request's denial. LastError is sticky, so the same error object before and after is
// an earlier one, and a violation on another subject is another operation's.
func TestIdentityRequestDeniedDecision(t *testing.T) {
	own := identityViolation(mqttUserInfoSubject)
	for _, tc := range []struct {
		name          string
		before, after error
		want          bool
	}{
		{"a fresh violation of the identity publish", nil, own, true},
		{"a fresh one after an earlier, different error", nats.ErrSlowConsumer, identityViolation(mqttUserInfoSubject), true},
		{"the same violation that was already there", own, own, false},
		{"a fresh violation on another subject", nil, identityViolation("denied.x"), false},
		{"a fresh slow consumer", nil, nats.ErrSlowConsumer, false},
		{"no error", nil, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := mqttIdentityRequestDenied(tc.before, tc.after); got != tc.want {
				t.Fatalf("mqttIdentityRequestDenied(%v, %v) = %v, want %v", tc.before, tc.after, got, tc.want)
			}
		})
	}
}

// TestEarlierIdentityDenialDoesNotRefuseALaterRequest: a connection denied the identity
// publish, then allowed it by a configuration reload, still holds the first denial in
// LastError; its next request must be answered, not refused on that stale error.
func TestEarlierIdentityDenialDoesNotRefuseALaterRequest(t *testing.T) {
	srv, rewrite := identityNATS(t, authzConfNoSysAccess)
	svc := identityConn(t, srv, "svc", "svcpw")
	alice := identityConn(t, srv, "alice", "pw")

	if _, err := mqttFetchIdentity(alice, svc); !errors.Is(err, errMQTTIdentityRequestDenied) {
		t.Fatalf("the first request must be denied, got %v", err)
	}
	cid, err := alice.GetClientID()
	if err != nil {
		t.Fatal(err)
	}
	rewrite(authzConfOneAccount)
	if err := srv.Reload(); err != nil {
		t.Fatalf("reload: %v", err)
	}
	if now, err := alice.GetClientID(); err != nil || now != cid {
		t.Fatalf("the connection was replaced by the reload (client id %d -> %d, %v): the witness needs the same one", cid, now, err)
	}
	if le := alice.LastError(); !mqttIdentityRequestDenied(nil, le) {
		t.Fatalf("LastError must still hold the first denial, got %v", le)
	}
	id, err := mqttFetchIdentity(alice, svc)
	if err != nil {
		t.Fatalf("a request the server now carries must be answered, got %v", err)
	}
	if id.user != "alice" {
		t.Fatalf("identity user %q, want alice", id.user)
	}
}

// TestUnrelatedViolationDoesNotRefuseIdentity: a violation on another subject, already in
// LastError, is not the identity request's.
func TestUnrelatedViolationDoesNotRefuseIdentity(t *testing.T) {
	srv, _ := identityNATS(t, authzConfOneAccount)
	svc := identityConn(t, srv, "svc", "svcpw")
	alice := identityConn(t, srv, "alice", "pw")
	if err := alice.Publish("denied.x", nil); err != nil {
		t.Fatal(err)
	}
	if err := alice.Flush(); err != nil {
		t.Fatal(err)
	}
	if le := alice.LastError(); !errors.Is(le, nats.ErrPermissionViolation) {
		t.Fatalf("the fixture must leave a violation in LastError, got %v", le)
	}
	if _, err := mqttFetchIdentity(alice, svc); err != nil {
		t.Fatalf("an unrelated violation refused the identity: %v", err)
	}
}

// TestFailedDenialBarrierIsNotADenial: a barrier whose flush fails gives no verdict. An
// allowed request is still answered, and a denied one runs to the bound as a timeout instead
// of being reported as the denial nobody observed.
func TestFailedDenialBarrierIsNotADenial(t *testing.T) {
	withIdentityBarrierFlush(t, func(context.Context) error { return errors.New("flush failed") })

	t.Run("allowed", func(t *testing.T) {
		srv, _ := identityNATS(t, authzConfOneAccount)
		if _, err := mqttFetchIdentity(identityConn(t, srv, "alice", "pw"), identityConn(t, srv, "svc", "svcpw")); err != nil {
			t.Fatalf("a failed barrier refused an answered request: %v", err)
		}
	})
	t.Run("denied, unobserved", func(t *testing.T) {
		srv, _ := identityNATS(t, authzConfNoSysAccess)
		_, err := mqttFetchIdentity(identityConn(t, srv, "alice", "pw"), identityConn(t, srv, "svc", "svcpw"))
		if !errors.Is(err, nats.ErrTimeout) || errors.Is(err, errMQTTIdentityRequestDenied) {
			t.Fatalf("with no barrier verdict the wait must run to its bound, got %v", err)
		}
	})
}

// TestIdentityReplyIsNotHeldForThePong: the barrier runs beside the wait, so a reply is
// admitted while the barrier's flush is still waiting for its PONG.
func TestIdentityReplyIsNotHeldForThePong(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	withIdentityBarrierFlush(t, func(ctx context.Context) error {
		close(entered)
		<-release
		return ctx.Err()
	})
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()
	srv, _ := identityNATS(t, authzConfOneAccount)
	alice, svc := identityConn(t, srv, "alice", "pw"), identityConn(t, srv, "svc", "svcpw")

	type result struct {
		id  *mqttIdentity
		err error
	}
	done := make(chan result, 1)
	go func() {
		id, err := mqttFetchIdentity(alice, svc)
		done <- result{id, err}
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the barrier never started")
	}
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("the request failed while the barrier was held: %v", r.err)
		}
	case <-time.After(mqttUserInfoTimeout + time.Second):
		close(release)
		released = true
		<-done
		t.Fatal("the reply was held for the barrier's PONG")
	}
}

// TestQueuedIdentityReplyWinsOverTheDenial: a reply already queued when the wait is ended
// is still the answer. The seam waits for the reply to be queued, then ends the wait with
// the denial cause before the read starts, which the context read checks before the queue.
func TestQueuedIdentityReplyWinsOverTheDenial(t *testing.T) {
	hook := func(sub *nats.Subscription, deny context.CancelCauseFunc) {
		deadline := time.Now().Add(10 * time.Second)
		for {
			if n, _, _ := sub.Pending(); n > 0 {
				break
			}
			if time.Now().After(deadline) {
				return
			}
			time.Sleep(time.Millisecond)
		}
		deny(fmt.Errorf("%w: injected", errMQTTIdentityRequestDenied))
	}
	mqttTestIdentityBeforeWaitV.Store(&hook)
	t.Cleanup(func() { mqttTestIdentityBeforeWaitV.Store(nil) })
	// Hold the real barrier so only the seam's cancellation is in play.
	withIdentityBarrierFlush(t, func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })

	srv, _ := identityNATS(t, authzConfOneAccount)
	id, err := mqttFetchIdentity(identityConn(t, srv, "alice", "pw"), identityConn(t, srv, "svc", "svcpw"))
	if err != nil {
		t.Fatalf("a queued reply lost to the wait's end: %v", err)
	}
	if id.user != "alice" {
		t.Fatalf("identity user %q, want alice", id.user)
	}
}

// TestIdentityReadFailureNamesTheConnectionsReason: a read that failed for any reason other
// than an attributed denial names what the connection last reported. A connection the
// server closed under the read (the service connection identifying itself, for one)
// returns only ErrConnectionClosed, and the server's reason is in LastError alone.
func TestIdentityReadFailureNamesTheConnectionsReason(t *testing.T) {
	reason := errors.New("nats: maximum payload exceeded")
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"closed under the read", nats.ErrConnectionClosed, true},
		{"wait ran out", nats.ErrTimeout, true},
		{"attributed denial", fmt.Errorf("%w: %w", errMQTTIdentityRequestDenied, reason), false},
	} {
		got := mqttIdentityReadFailure(tc.err, reason).Error()
		if named := strings.Contains(got, "(connection reported: "); named != tc.want {
			t.Errorf("%s: %q names the connection's reason = %v, want %v", tc.name, got, named, tc.want)
		}
		if !errors.Is(mqttIdentityReadFailure(tc.err, reason), tc.err) {
			t.Errorf("%s: the read's own error is not wrapped", tc.name)
		}
	}
}
