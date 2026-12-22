package mqtt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	"github.com/nberlee/mqtt-nats-broker/internal/backend"
	"github.com/nberlee/mqtt-nats-broker/internal/config"
)

// TestServiceReconnectRestoresValidityAndDischargesOwedWills: a service connection that came back
// is in its own account, so the handler asks nothing, restores the account's validity, and starts
// a pass over each queue of Wills held across the outage.
func TestServiceReconnectRestoresValidityAndDischargesOwedWills(t *testing.T) {
	srv, asm, account := testDelayedRetryEnv(t)
	withUserInfoHook(t, func() ([]byte, error) { return nil, errors.New("the reconnect must not ask") })
	reconnected := srv.nrc.Opts.ReconnectedCB

	published, enqueued := make(chan string, 4), make(chan string, 4)
	asm.mu.Lock()
	asm.testPublishWill = func(rec *mqttWillOutbox) error { published <- rec.Topic; return nil }
	asm.testEnqueueStore = func(subject string, expectSeq uint64, rec *mqttWillOutbox) (uint64, error) {
		enqueued <- rec.Topic
		return asm.jsa.storeWillOutboxCAS(subject, expectSeq, rec)
	}
	asm.mu.Unlock()
	t.Cleanup(func() {
		asm.mu.Lock()
		asm.testPublishWill, asm.testEnqueueStore = nil, nil
		asm.mu.Unlock()
	})

	srv.nrc.Opts.DisconnectedErrCB(srv.nrc, nil)
	if _, ok := srv.serviceAccount(); ok {
		t.Fatal("a disconnect left the service account valid")
	}
	if !srv.parkOwedImmediateWill(asm, &mqttWillOutbox{WillID: "held-1", Account: account, Topic: "held/immediate"}) {
		t.Fatal("the immediate Will was not retained")
	}
	c := testWillProducerClient(t, srv, asm, account, "held-delayed", "held/delayed", 600)
	c.mqttOweWill(3600)
	srv.mqttHandleWill(c, nil, mqttNewSessGen(), 1, asm.sessStreamEpoch)
	select {
	case topic := <-published:
		t.Fatalf("%q was published while the account was unknown", topic)
	case topic := <-enqueued:
		t.Fatalf("%q was enqueued while the account was unknown", topic)
	case <-time.After(200 * time.Millisecond):
	}

	reconnected(srv.nrc)
	if got, ok := srv.serviceAccount(); !ok || got != account {
		t.Fatalf("after the reconnect the service account is %q, %v; want %q, valid", got, ok, account)
	}
	for _, want := range []struct {
		pass  <-chan string
		topic string
	}{{published, "held/immediate"}, {enqueued, "held/delayed"}} {
		select {
		case topic := <-want.pass:
			if topic != want.topic {
				t.Fatalf("a pass handled %q, want %q", topic, want.topic)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("the reconnect started no pass over the queue holding %q", want.topic)
		}
	}
}

// TestReconnectBeforeTheAccountIsEstablishedKeepsItUnknown: Start arms the handlers before it has
// identified the connection, so a reconnect in between has no account to restore.
func TestReconnectBeforeTheAccountIsEstablishedKeepsItUnknown(t *testing.T) {
	srv, _, account := testDelayedRetryEnv(t)
	setServiceAccount(srv, _EMPTY_, false)
	t.Cleanup(func() { setServiceAccount(srv, account, true) })
	srv.nrc.Opts.ReconnectedCB(srv.nrc)
	if got, ok := srv.serviceAccount(); ok {
		t.Fatalf("the unestablished account became valid as %q", got)
	}
}

// TestDelayedWillInFlightNeverCrossesAccounts: a delayed QoS 0 Will has claimed its record and
// passed the account check when the service user is moved to another account. Its fan-out has no
// durable copy, so it must neither reach the other account nor be finalized: it arrives in its own
// account once the user is back.
func TestDelayedWillInFlightNeverCrossesAccounts(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "nats.conf")
	conf := func(account string) []byte {
		users := map[string]string{"A": "{user: in-A, password: pw}, {user: alice, password: pw}", "B": "{user: in-B, password: pw}"}
		users[account] += ", {user: svc, password: pw}"
		return fmt.Appendf(nil, `listen: "127.0.0.1:-1"
jetstream { store_dir: %q }
accounts {
  A { jetstream: enabled, users = [ %s ] }
  B { jetstream: enabled, users = [ %s ] }
}
`, dir, users["A"], users["B"])
	}
	write := func(account string) {
		t.Helper()
		if err := os.WriteFile(file, conf(account), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("A")
	opts, err := natsserver.ProcessConfigFile(file)
	if err != nil {
		t.Fatal(err)
	}
	opts.NoSigs, opts.NoLog = true, true
	ns, err := natsserver.NewServer(opts)
	if err != nil {
		t.Fatal(err)
	}
	ns.Start()
	t.Cleanup(ns.Shutdown)
	if !ns.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats-server not ready")
	}
	move := func(account string) {
		t.Helper()
		write(account)
		if err := ns.Reload(); err != nil {
			t.Fatal(err)
		}
	}
	resident := func(account string) (*nats.Conn, *nats.Subscription) {
		t.Helper()
		nc, err := nats.Connect("", nats.InProcessServer(ns), nats.UserInfo("in-"+account, "pw"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(nc.Close)
		sub, err := nc.SubscribeSync("inflight.will")
		if err != nil {
			t.Fatal(err)
		}
		if err := nc.Flush(); err != nil {
			t.Fatal(err)
		}
		return nc, sub
	}

	cfg := config.Default()
	cfg.NATSURLs, cfg.NATSUser, cfg.NATSPass = ns.ClientURL(), "svc", "pw"
	be, err := backend.Connect(context.Background(), cfg, nil, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(be.Close)
	srv := NewServer(be.Conn(), &Options{MQTT: MQTTOpts{StreamReplicas: 1, Host: "127.0.0.1", Port: -1}}, "move-node")
	srv.SetClientDialer(be.DialClient)
	if err := srv.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Shutdown)
	account, ok := srv.serviceAccountForWill()
	if !ok || account != "A" {
		t.Fatalf("the service account is %q, %v", account, ok)
	}
	asm, err := srv.getOrCreateMQTTAccountSessionManager(srv.createInternalAccountClient())
	if err != nil {
		t.Fatal(err)
	}
	inA, subA := resident("A")
	_, subB := resident("B")

	// Held inside the fan-out: the publishing claim and the account check are behind it.
	reached, release := make(chan struct{}, 8), make(chan struct{})
	hold := func(subject string) bool {
		if subject == "inflight.will" {
			select {
			case reached <- struct{}{}:
			default:
			}
			<-release
		}
		return false
	}
	mqttTestFanOutFailV.Store(&hold)
	t.Cleanup(func() { mqttTestFanOutFailV.Store(nil) })
	stored := make(chan string, 1)
	asm.mu.Lock()
	asm.testEnqueueStore = func(subject string, expectSeq uint64, rec *mqttWillOutbox) (uint64, error) {
		select {
		case stored <- subject:
		default:
		}
		return asm.jsa.storeWillOutboxCAS(subject, expectSeq, rec)
	}
	asm.mu.Unlock()
	c := testWillProducerClient(t, srv, asm, account, "inflight", "inflight/will", 1)
	c.mqttOweWill(3600)
	srv.mqttHandleWill(c, nil, mqttNewSessGen(), 1, asm.sessStreamEpoch)
	subject := <-stored
	select {
	case <-reached:
	case <-time.After(20 * time.Second):
		t.Fatal("the delayed Will never reached its fan-out")
	}

	move("B")
	for deadline := time.Now().Add(10 * time.Second); be.Conn().IsConnected(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the reload did not close the service connection")
		}
	}
	close(release)
	// nats.go retries every second, so this spans at least one refused reconnect.
	if msg, err := subB.NextMsg(2500 * time.Millisecond); err == nil {
		t.Fatalf("account B received the Will %q, authorized in account A", msg.Data)
	}
	if be.Conn().IsConnected() {
		t.Fatal("the service connection was admitted into account B")
	}
	query, err := json.Marshal(map[string]string{"last_by_subj": subject})
	if err != nil {
		t.Fatal(err)
	}
	answer, err := inA.Request("$JS.API.STREAM.MSG.GET.$MQTT_willq", query, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Message struct {
			Data []byte `json:"data"`
		} `json:"message"`
	}
	var rec mqttWillOutbox
	if err := errors.Join(json.Unmarshal(answer.Data, &got), json.Unmarshal(got.Message.Data, &rec)); err != nil {
		t.Fatalf("reading the Will's record: %v: %s", err, answer.Data)
	}
	if rec.State != mqttWillPublishing {
		t.Fatalf("the Will's record is %q while its fan-out is withheld, want %q", rec.State, mqttWillPublishing)
	}
	if msg, err := subA.NextMsg(100 * time.Millisecond); err == nil {
		t.Fatalf("fixture: account A already received %q", msg.Data)
	}

	move("A")
	if _, err := subA.NextMsg(20 * time.Second); err != nil {
		t.Fatalf("the Will never arrived in account A after the service user returned: %v", err)
	}
}
