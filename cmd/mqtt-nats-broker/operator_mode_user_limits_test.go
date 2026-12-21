package main

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	pahov3 "github.com/eclipse/paho.mqtt.golang"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// The witness for issue #255: a user JWT's max_payload and max_subscriptions, issued through
// the operator-mode auth callout, against the routes that ride the broker's service
// connection rather than the identity's own. The publishing limit is held on every route; the
// subscription limit is not, and that is the residual docs/CONFORMANCE.md states.

func int64p(v int64) *int64 { return &v }

// limitClient is an MQTT 5 client that records what it receives and whether the broker
// closed it.
type limitClient struct {
	c      *paho.Client
	conn   net.Conn
	mu     sync.Mutex
	got    []paho.Publish
	closed chan struct{}
	once   sync.Once
}

func (l *limitClient) received(topic string) [][]byte {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out [][]byte
	for _, p := range l.got {
		if p.Topic == topic {
			out = append(out, p.Payload)
		}
	}
	return out
}

func (l *limitClient) isClosed() bool {
	select {
	case <-l.closed:
		return true
	default:
		return false
	}
}

func limitConnect(t *testing.T, addr, id, user string, edit func(*paho.Connect)) *limitClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	l := &limitClient{conn: conn, closed: make(chan struct{})}
	gone := func() { l.once.Do(func() { close(l.closed) }) }
	l.c = paho.NewClient(paho.ClientConfig{Conn: conn,
		OnPublishReceived: []func(paho.PublishReceived) (bool, error){func(pr paho.PublishReceived) (bool, error) {
			l.mu.Lock()
			l.got = append(l.got, *pr.Packet)
			l.mu.Unlock()
			return true, nil
		}},
		OnClientError:      func(error) { gone() },
		OnServerDisconnect: func(*paho.Disconnect) { gone() },
	})
	cp := &paho.Connect{ClientID: id, CleanStart: true, KeepAlive: 30,
		Username: user, UsernameFlag: true, Password: []byte(user + "pass"), PasswordFlag: true}
	if edit != nil {
		edit(cp)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ca, err := l.c.Connect(ctx, cp)
	if err != nil || ca.ReasonCode != 0 {
		t.Fatalf("%s: CONNECT as %s: %v %+v", id, user, err, ca)
	}
	t.Cleanup(func() { _ = l.c.Disconnect(&paho.Disconnect{}) })
	return l
}

func (l *limitClient) subscribe(t *testing.T, topic string, qos byte) byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	sa, err := l.c.Subscribe(ctx, &paho.Subscribe{Subscriptions: []paho.SubscribeOptions{{Topic: topic, QoS: qos}}})
	if err != nil || sa == nil || len(sa.Reasons) != 1 {
		t.Fatalf("SUBSCRIBE %s: %v %+v", topic, err, sa)
	}
	return sa.Reasons[0]
}

// publish sends at QoS 1 or 2 and returns the PUBACK or PUBREC reason code.
func (l *limitClient) publish(t *testing.T, topic string, qos byte, retain bool, payload []byte) byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pr, err := l.c.Publish(ctx, &paho.Publish{Topic: topic, QoS: qos, Retain: retain, Payload: payload})
	if pr == nil {
		t.Fatalf("PUBLISH %s at QoS %d: no acknowledgement: %v", topic, qos, err)
	}
	return pr.ReasonCode
}

func (l *limitClient) publishQoS0(t *testing.T, topic string, payload []byte) {
	t.Helper()
	if _, err := l.c.Publish(context.Background(), &paho.Publish{Topic: topic, QoS: 0, Payload: payload}); err != nil {
		t.Fatalf("PUBLISH %s at QoS 0: %v", topic, err)
	}
}

// streamState is a stream's message count and last sequence: an unchanged last sequence is
// what proves nothing was written, since interest retention and per-subject limits can hide
// a write behind an unchanged count.
type streamState struct{ msgs, last uint64 }

func readStreams(t *testing.T, js jetstream.JetStream, names ...string) map[string]streamState {
	t.Helper()
	out := map[string]streamState{}
	for _, n := range names {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		s, err := js.Stream(ctx, n)
		if err != nil {
			cancel()
			t.Fatalf("stream %s: %v", n, err)
		}
		info, err := s.Info(ctx)
		cancel()
		if err != nil {
			t.Fatalf("stream %s info: %v", n, err)
		}
		out[n] = streamState{msgs: info.State.Msgs, last: info.State.LastSeq}
	}
	return out
}

func serviceJetStream(t *testing.T, f *operatorFixture) jetstream.JetStream {
	t.Helper()
	nc, err := nats.Connect(f.srv.ClientURL(), nats.UserCredentials(f.svcCreds))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	return js
}

// waitReceived waits until l has received n messages on topic; what names them for the
// failure message.
func waitReceived(t *testing.T, what string, l *limitClient, topic string, n int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for len(l.received(topic)) < n {
		if time.Now().After(deadline) {
			t.Fatalf("%s: %d of %d messages on %s arrived", what, len(l.received(topic)), n, topic)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

const userPublishingLimit = 1024

func startLimitsBroker(t *testing.T) (*operatorFixture, string, *recordingHandler) {
	t.Helper()
	f := startOperatorFixture(t, map[string]calloutUser{
		"lim":  {password: "limpass", account: "APP", payload: int64p(userPublishingLimit), subs: int64p(3)},
		"zero": {password: "zeropass", account: "APP", payload: int64p(0)},
		"free": {password: "freepass", account: "APP"},
	})
	logs := recordBrokerLog(t)
	cfg := testConfig()
	cfg.NATSCreds = f.svcCreds
	cfg.DefaultUser, cfg.DefaultPass = "free", "freepass"
	return f, startExampleBroker(t, f.srv, cfg), logs
}

// TestUserJWTPublishingLimitHoldsOnEveryRoute: a publication over the identity's
// max_payload is refused on every route, including the QoS 1, retained and QoS 2 ones that are
// stored through the service connection, and nothing of it is stored, retained, held or
// delivered. Before issue #255 each of those got a success acknowledgement and was delivered.
func TestUserJWTPublishingLimitHoldsOnEveryRoute(t *testing.T) {
	f, addr, _ := startLimitsBroker(t)
	js := serviceJetStream(t, f)

	obs1 := limitConnect(t, addr, "obs1", "free", nil)
	obs1.subscribe(t, "lim/#", 1)
	obs0 := limitConnect(t, addr, "obs0", "free", nil)
	obs0.subscribe(t, "lim/#", 0)
	free := limitConnect(t, addr, "free", "free", nil)
	if rc := free.publish(t, "lim/r", 1, true, []byte("before")); rc != 0 {
		t.Fatalf("fixture: retained control PUBACK 0x%02x", rc)
	}
	waitReceived(t, "retained control", obs1, "lim/r", 1)

	lim := limitConnect(t, addr, "lim", "lim", nil)

	// The largest QoS 1 payload the identity may publish, found by the broker's own answers.
	// It must sit just under the limit: the encoding is what is measured, not the payload.
	lo, hi := 0, userPublishingLimit+1 // lo accepted, hi refused
	accepted := 0
	for hi-lo > 1 {
		mid := (lo + hi) / 2
		switch rc := lim.publish(t, "lim/probe", 1, false, bytes.Repeat([]byte("p"), mid)); rc {
		case 0:
			lo = mid
			accepted++
		case 0x97:
			hi = mid
		default:
			t.Fatalf("probe of %d bytes: PUBACK 0x%02x", mid, rc)
		}
	}
	p1 := lo
	if p1 >= userPublishingLimit || p1 < userPublishingLimit-128 {
		t.Fatalf("the largest admitted QoS 1 payload is %d bytes, want just under the %d-byte limit", p1, userPublishingLimit)
	}
	waitReceived(t, "admitted probes", obs1, "lim/probe", accepted)
	// QoS 2's release carries a message id, so its largest admitted payload is smaller: one
	// well under is delivered (control for the refusal of P1 below).
	q2ok := bytes.Repeat([]byte("q"), p1-128)
	if rc := lim.publish(t, "lim/q2ok", 2, false, q2ok); rc != 0 {
		t.Fatalf("a QoS 2 publication under the limit: PUBREC 0x%02x", rc)
	}
	waitReceived(t, "QoS 2 under the limit", obs1, "lim/q2ok", 1)
	waitFor(t, 10*time.Second, func() bool {
		return readStreams(t, js, "$MQTT_msgs")["$MQTT_msgs"].msgs == 0
	})
	before := readStreams(t, js, "$MQTT_msgs", "$MQTT_rmsgs", "$MQTT_qos2in")

	over := bytes.Repeat([]byte("o"), p1+1)
	for _, tc := range []struct {
		topic   string
		qos     byte
		retain  bool
		payload []byte
	}{
		{"lim/q1", 1, false, over},
		{"lim/r", 1, true, over},
		{"lim/q2", 2, false, over},
		{"lim/q2edge", 2, false, bytes.Repeat([]byte("e"), p1)}, // fits QoS 1, not QoS 2's release
		{"lim/boundary", 1, false, bytes.Repeat([]byte("b"), userPublishingLimit-4)},
	} {
		if rc := lim.publish(t, tc.topic, tc.qos, tc.retain, tc.payload); rc != 0x97 {
			t.Errorf("%s (QoS %d, retain %v, %d bytes) over the identity's limit: reason 0x%02x, want 0x97",
				tc.topic, tc.qos, tc.retain, len(tc.payload), rc)
		}
	}
	lim.publishQoS0(t, "lim/q0", over)
	if after := readStreams(t, js, "$MQTT_msgs", "$MQTT_rmsgs", "$MQTT_qos2in"); !sameStreamStates(before, after) {
		t.Fatalf("a refused publication wrote to a stream: before %v, after %v", before, after)
	}

	// The unlimited identity's identical publication is delivered (control), and it fences
	// the observers: once it arrives, nothing refused before it is still in flight on the
	// stored route.
	if rc := free.publish(t, "lim/big", 1, false, over); rc != 0 {
		t.Fatalf("the unlimited identity's publication: PUBACK 0x%02x", rc)
	}
	waitReceived(t, "fence", obs1, "lim/big", 1)
	waitReceived(t, "fence", obs0, "lim/big", 1)
	time.Sleep(300 * time.Millisecond) // the QoS 0 route has no fence across publishers
	for _, topic := range []string{"lim/q1", "lim/q2", "lim/q2edge", "lim/boundary", "lim/q0"} {
		if n := len(obs1.received(topic)) + len(obs0.received(topic)); n != 0 {
			t.Errorf("a refused publication on %s was delivered %d times", topic, n)
		}
	}
	if n := len(obs1.received("lim/r")); n != 1 {
		t.Errorf("the retained topic was delivered %d times, want only the control", n)
	}
	if lim.isClosed() {
		t.Fatal("an MQTT 5 connection was closed for an over-limit publication: it is answered, not disconnected")
	}

	// The retained slot still holds the control.
	late := limitConnect(t, addr, "late", "free", nil)
	late.subscribe(t, "lim/r", 1)
	waitReceived(t, "retained replay", late, "lim/r", 1)
	if got := late.received("lim/r"); string(got[0]) != "before" {
		t.Fatalf("the retained slot was replaced: %q", got[0])
	}

	// A limited identity receives what is larger than its own publishing limit: NATS's
	// max_payload is a bound on what a connection publishes.
	lim.subscribe(t, "big/#", 1)
	if rc := free.publish(t, "big/x", 1, false, bytes.Repeat([]byte("x"), 4*userPublishingLimit)); rc != 0 {
		t.Fatalf("publication to the limited subscriber: PUBACK 0x%02x", rc)
	}
	free.publishQoS0(t, "big/y", bytes.Repeat([]byte("y"), 4*userPublishingLimit))
	waitReceived(t, "large QoS 1 delivery", lim, "big/x", 1)
	waitReceived(t, "large QoS 0 delivery", lim, "big/y", 1)

	// MQTT 3.1.1 has no reason code: the connection is closed, and nothing is delivered.
	lost := make(chan struct{})
	o := pahov3.NewClientOptions().AddBroker("tcp://" + addr).SetClientID("lim311").
		SetUsername("lim").SetPassword("limpass").SetCleanSession(true).SetAutoReconnect(false).
		SetConnectionLostHandler(func(pahov3.Client, error) { close(lost) })
	v3 := pahov3.NewClient(o)
	if tok := v3.Connect(); !tok.WaitTimeout(10*time.Second) || tok.Error() != nil {
		t.Fatalf("3.1.1 CONNECT: %v", tok.Error())
	}
	defer v3.Disconnect(100)
	v3.Publish("lim/v3", 1, false, over)
	select {
	case <-lost:
	case <-time.After(10 * time.Second):
		t.Fatal("an over-limit MQTT 3.1.1 QoS 1 publication did not close the connection")
	}
	if rc := free.publish(t, "lim/fence2", 1, false, []byte("f")); rc != 0 {
		t.Fatalf("fence: PUBACK 0x%02x", rc)
	}
	waitReceived(t, "fence", obs1, "lim/fence2", 1)
	if n := len(obs1.received("lim/v3")); n != 0 {
		t.Fatalf("the refused 3.1.1 publication was delivered %d times", n)
	}
}

func sameStreamStates(a, b map[string]streamState) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// TestUserJWTZeroPublishingLimitRefusesEveryPublication: zero is a limit, not an absent one.
func TestUserJWTZeroPublishingLimitRefusesEveryPublication(t *testing.T) {
	_, addr, _ := startLimitsBroker(t)
	obs := limitConnect(t, addr, "obs", "free", nil)
	obs.subscribe(t, "zero/#", 1)
	z := limitConnect(t, addr, "z", "zero", nil)
	if rc := z.publish(t, "zero/x", 1, false, []byte("a")); rc != 0x97 {
		t.Fatalf("a publication by an identity whose max_payload is 0: PUBACK 0x%02x, want 0x97", rc)
	}
	free := limitConnect(t, addr, "free", "free", nil)
	if rc := free.publish(t, "zero/fence", 1, false, []byte("f")); rc != 0 {
		t.Fatalf("fence: PUBACK 0x%02x", rc)
	}
	waitReceived(t, "fence", obs, "zero/fence", 1)
	if n := len(obs.received("zero/x")); n != 0 {
		t.Fatalf("the refused publication was delivered %d times", n)
	}
}

// TestUserJWTPublishingLimitRefusesAnOversizedWill: a Will is the identity's publication too,
// stored and published through the service connection, so one over its limit is never
// published, immediate or delayed; one under it is (control).
func TestUserJWTPublishingLimitRefusesAnOversizedWill(t *testing.T) {
	f, addr, logs := startLimitsBroker(t)
	js := serviceJetStream(t, f)
	obs := limitConnect(t, addr, "obs", "free", nil)
	obs.subscribe(t, "will/#", 1)
	big := bytes.Repeat([]byte("w"), 2*userPublishingLimit)

	willOf := func(topic string, payload []byte, delay uint32) func(*paho.Connect) {
		return func(cp *paho.Connect) {
			cp.WillMessage = &paho.WillMessage{Topic: topic, QoS: 1, Payload: payload}
			if delay > 0 {
				d, expiry := delay, uint32(3600)
				cp.WillProperties = &paho.WillProperties{WillDelayInterval: &d}
				cp.Properties = &paho.ConnectProperties{SessionExpiryInterval: &expiry}
				cp.CleanStart = true
			}
		}
	}
	drop := func(l *limitClient) { _ = l.conn.Close() } // no DISCONNECT: the Will is due

	// Immediate.
	drop(limitConnect(t, addr, "w-big", "lim", willOf("will/big", big, 0)))
	drop(limitConnect(t, addr, "w-small", "lim", willOf("will/small", []byte("bye"), 0)))
	waitReceived(t, "control Will", obs, "will/small", 1)

	// Delayed: a Will Delay of one second on a session that outlives the connection. The
	// oversized one runs alone first: a delayed Will's record is written several times over
	// its life (enqueue, claim, terminal), so the evidence is that the stream does not move
	// at all, past its delay; the control then shows the same route does move it.
	base := readStreams(t, js, "$MQTT_willq")["$MQTT_willq"]
	drop(limitConnect(t, addr, "wd-big", "lim", willOf("will/dbig", big, 1)))
	time.Sleep(2 * time.Second) // past the Will Delay
	if got := readStreams(t, js, "$MQTT_willq")["$MQTT_willq"]; got.last != base.last {
		t.Errorf("an oversized delayed Will was written to $MQTT_willq (last sequence %d -> %d)", base.last, got.last)
	}
	drop(limitConnect(t, addr, "wd-small", "lim", willOf("will/dsmall", []byte("later"), 1)))
	waitReceived(t, "control delayed Will", obs, "will/dsmall", 1)
	if got := readStreams(t, js, "$MQTT_willq")["$MQTT_willq"]; got.last == base.last {
		t.Error("fixture: the control's delayed Will did not go through $MQTT_willq")
	}
	for _, topic := range []string{"will/big", "will/dbig"} {
		if n := len(obs.received(topic)); n != 0 {
			t.Errorf("an oversized Will on %s was published %d times", topic, n)
		}
	}
	if !logs.logged(slog.LevelWarn, "over this identity's publishing limit") {
		t.Error("the broker did not log the oversized Will's refusal")
	}
}

// TestUserJWTSubscriptionLimitIsNotHeldOnStoredRoutes characterizes the residual
// docs/CONFORMANCE.md states ("The SUBACK of a SUBSCRIBE can misstate NATS's verdict"): NATS
// refuses the identity's raw subscriptions past max_subscriptions and the broker does not see
// it, so the SUBACK grants the filter and the service-owned QoS 1 route delivers to it while
// QoS 0 does not. A change that enforces the limit changes this test.
func TestUserJWTSubscriptionLimitIsNotHeldOnStoredRoutes(t *testing.T) {
	_, addr, _ := startLimitsBroker(t)
	lim := limitConnect(t, addr, "lim", "lim", nil)
	for _, f := range []string{"s/a", "s/b", "s/c", "s/d"} {
		if rc := lim.subscribe(t, f, 1); rc != 1 {
			t.Fatalf("SUBACK for %s: 0x%02x", f, rc)
		}
	}
	free := limitConnect(t, addr, "free", "free", nil)
	if rc := free.publish(t, "s/d", 1, false, []byte("stored")); rc != 0 {
		t.Fatalf("PUBACK 0x%02x", rc)
	}
	waitReceived(t, "QoS 1 past the limit", lim, "s/d", 1)
	free.publishQoS0(t, "s/d", []byte("live"))
	free.publishQoS0(t, "s/a", []byte("fence")) // same publisher, same subscriber connection: ordered
	waitReceived(t, "QoS 0 fence", lim, "s/a", 1)
	if got := lim.received("s/d"); len(got) != 1 {
		t.Fatalf("the filter past the limit received %d messages, want only the stored one: NATS holds its raw SUB to the limit", len(got))
	}
}
