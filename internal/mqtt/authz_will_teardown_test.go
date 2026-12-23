package mqtt

import (
	"sync"
	"testing"
	"time"

	pmqtt "github.com/eclipse/paho.mqtt.golang"
)

// TestDeniedWillIsNotPublishedByATeardownThatCannotFinish drives the two discharge routes a
// closing connection takes when it cannot run its own teardown, and proves each reads the Will
// authorization captured at CONNECT:
//
//   - the session was rebound by a reconnect before the teardown took its gate, so the teardown
//     publishes the owed Will and leaves (mqttPublishOwedWill);
//   - the session has an unresolved record write, so the close parks its Will in a deferred
//     action that the write's resolution discharges (mqttTakeWillIntoActionLocked).
//
// Both publish through the service connection, which may publish every subject, so nothing past
// the captured decision stops a denied Will. The broker needs a client dialer: without one no
// identity governs and every Will is authorized.
//
// The close is the loss of the client's own NATS connection, which invalidates its identity
// snapshot first: a route that asked again instead of reading the decision would drop the
// allowed Will.
func TestDeniedWillIsNotPublishedByATeardownThatCannotFinish(t *testing.T) {
	broker, dialed, svc, srv := authzBrokerTrackingDials(t, authzConfOneAccount)

	connect := func(t *testing.T, id, willTopic string) {
		t.Helper()
		o := pmqtt.NewClientOptions().AddBroker(broker).SetClientID(id).
			SetUsername("alice").SetPassword("pw").SetCleanSession(true).SetProtocolVersion(4).
			SetAutoReconnect(false).SetConnectTimeout(8 * time.Second)
		if willTopic != _EMPTY_ {
			// QoS 0: the live publication is the Will's only effect.
			o.SetWill(willTopic, "bye", 0, false)
		}
		c := pmqtt.NewClient(o)
		if tok := c.Connect(); !tok.WaitTimeout(10*time.Second) || tok.Error() != nil {
			t.Fatalf("%s connect: %v", id, tok.Error())
		}
		t.Cleanup(func() { c.Disconnect(100) })
	}
	await := func(t *testing.T, ch <-chan struct{}, what string) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(10 * time.Second):
			t.Fatalf("fixture: %s", what)
		}
	}

	routes := []struct {
		name, idPrefix string
		// discharge closes id's connection and returns once the route under test has decided
		// its Will, any publication included.
		discharge func(t *testing.T, id string, c *client, asm *mqttAccountSessionManager, sess *mqttSession)
	}{
		{"the session was rebound", "will-rebound-", func(t *testing.T, id string, c *client, asm *mqttAccountSessionManager, _ *mqttSession) {
			owed, release, left := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var first, done sync.Once
			releaseOnce := sync.OnceFunc(func() { close(release) })
			asm.mu.Lock()
			asm.testBeforeTeardownLock = func(cid string) {
				if cid == id {
					first.Do(func() { close(owed); <-release })
				}
			}
			asm.testAfterTeardownOwnerLost = func(cid string) {
				if cid == id {
					done.Do(func() { close(left) })
				}
			}
			asm.mu.Unlock()
			t.Cleanup(func() {
				releaseOnce()
				asm.mu.Lock()
				asm.testBeforeTeardownLock, asm.testAfterTeardownOwnerLost = nil, nil
				asm.mu.Unlock()
			})

			dialed(id).Close()
			await(t, owed, "the closing connection never classified its Will")
			c.mu.Lock()
			disposition := c.mqtt.willDisposition
			c.mu.Unlock()
			if disposition != mqttWillOwedNow {
				t.Fatalf("fixture: the Will is in disposition %v, want owed now", disposition)
			}
			connect(t, id, _EMPTY_)
			releaseOnce()
			await(t, left, "the displaced teardown never left through its lost-owner exit")
		}},
		{"the close was parked", "will-parked-", func(t *testing.T, id string, c *client, asm *mqttAccountSessionManager, sess *mqttSession) {
			// The gate is held throughout, so no periodic pass resolves the session between
			// its steps. The CONNECT may still hold it just after its CONNACK.
			for deadline := time.Now().Add(10 * time.Second); asm.lockSession(sess, c) != nil; time.Sleep(10 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("fixture: the session gate never came free")
				}
			}
			defer asm.unlockSession(sess)
			sess.mu.Lock()
			seq := sess.seq
			sess.mu.Unlock()
			testMarkUncertain(sess, seq, testRecordBody(t, sess))

			dialed(id).Close()
			for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
				sess.mu.Lock()
				parked := sess.deferredDisconnect != nil
				sess.mu.Unlock()
				if parked {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("fixture: the close never parked")
				}
			}
			if res := srv.resolveUncertainSession(asm, sess); res != mqttUncertainOurs {
				t.Fatalf("fixture: the record write resolved as %v, want ours", res)
			}
			sess.mu.Lock()
			parked := sess.deferredDisconnect != nil
			sess.mu.Unlock()
			if parked {
				t.Fatal("fixture: the resolution put the parked close back instead of discharging it")
			}
		}},
	}
	for _, route := range routes {
		for _, arm := range []struct {
			name, id, topic, subject string
			want                     int
		}{
			{"an allowed Will is published", "allowed", "wd/allowed", "wd.allowed", 1},
			{"a denied Will is not", "denied", "denied/will", "denied.will", 0},
		} {
			t.Run(route.name+"/"+arm.name, func(t *testing.T) {
				sub, err := svc.SubscribeSync(arm.subject)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = sub.Unsubscribe() }()

				id := route.idPrefix + arm.id
				connect(t, id, arm.topic)
				c := clientByID(t, srv, id)
				c.mu.Lock()
				asm, sess := c.mqtt.asm, c.mqtt.sess
				c.mu.Unlock()
				route.discharge(t, id, c, asm, sess)

				// The Will went out on this same connection before discharge returned, so the
				// flush orders its echo ahead of the count.
				if err := svc.Flush(); err != nil {
					t.Fatal(err)
				}
				n, _, err := sub.Pending()
				if err != nil {
					t.Fatal(err)
				}
				if n != arm.want {
					t.Fatalf("the Will on %q was published %d time(s), want %d: this route must read "+
						"the authorization captured at CONNECT", arm.topic, n, arm.want)
				}
			})
		}
	}
}
