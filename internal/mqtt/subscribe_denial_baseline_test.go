package mqtt

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	pmqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/nats-io/nats.go"
)

// TestSubscribeDeniedBeforeTheBaselineStillFails: Subscribe kicks nats.go's flusher, so the
// server's -ERR for a denied SUB can be recorded in LastError before processSub gets to its
// denial check. The seam holds processSub right after the SUB until that has happened; a
// baseline sampled after the SUB would then already hold the denial, see nothing new after
// the flush, and grant a subscription NATS refused. The SUBACK must still be a failure.
func TestSubscribeDeniedBeforeTheBaselineStillFails(t *testing.T) {
	broker, _ := authzBroker(t, authzConfOneAccount)
	const id = "sub-denied-early"
	seen := make(chan error, 1)
	hook := func(hc *client) {
		if hc.mqtt == nil || hc.mqtt.cid != id || !hc.ownNRC {
			return
		}
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			if le := hc.nrc.LastError(); errors.Is(le, nats.ErrPermissionViolation) {
				seen <- le
				return
			}
			time.Sleep(time.Millisecond)
		}
		seen <- nil
	}
	mqttTestProcessSubAfterNATSSubscribeV.Store(&hook)
	t.Cleanup(func() { mqttTestProcessSubAfterNATSSubscribeV.Store(nil) })

	c, err := authzClient(t, broker, id, "alice", 4)
	if err != nil {
		t.Fatal(err)
	}
	tok := c.Subscribe("foo/secret", 0, func(pmqtt.Client, pmqtt.Message) {})
	if !tok.WaitTimeout(15 * time.Second) {
		t.Fatal("SUBACK never arrived")
	}
	select {
	case le := <-seen:
		if le == nil {
			t.Fatal("the fixture never saw the denial recorded before the check: it did not reach its interleaving")
		}
	default:
		t.Fatal("the subscription never reached the per-client connection's SUB")
	}
	if rc := tok.(*pmqtt.SubscribeToken).Result()["foo/secret"]; rc != 0x80 {
		t.Fatalf("a SUB NATS denied before the check was granted: SUBACK return code %#x, want 0x80", rc)
	}
}

// TestRefusedSubscribeDeliveryInFlightIsSkipped: the denial check compares LastError by
// identity, so a violation of another operation (here a QoS 0 publish to a denied subject)
// landing between the baseline and the PONG refuses a SUB that NATS accepted. A delivery
// already dispatched for that SUB is parked on subsMu while processSub runs, and processSub
// returns before the MQTT half of the subscription exists. Once subsMu opens, that delivery
// must be skipped, not run against a subscription that was never initialized.
func TestRefusedSubscribeDeliveryInFlightIsSkipped(t *testing.T) {
	broker, _ := authzBroker(t, authzConfOneAccount)
	const id = "sub-refused-inflight"
	dispatched := make(chan struct{}, 1)
	gate := func(sessID string, _ bool) {
		if sessID == id {
			select {
			case dispatched <- struct{}{}:
			default:
			}
		}
	}
	mqttTestQoS0GateDecidedV.Store(&gate)
	t.Cleanup(func() { mqttTestQoS0GateDecidedV.Store(nil) })
	staged := make(chan error, 1)
	hook := func(hc *client) {
		if hc.mqtt == nil || hc.mqtt.cid != id || !hc.ownNRC {
			return
		}
		err := func() error {
			if err := hc.nrc.Flush(); err != nil {
				return err
			}
			if err := hc.nrc.Publish("foo.open", []byte("x")); err != nil {
				return err
			}
			select {
			case <-dispatched:
			case <-time.After(10 * time.Second):
				return errors.New("no delivery reached the QoS 0 callback")
			}
			return hc.nrc.Publish("denied.x", []byte("x"))
		}()
		staged <- err
	}
	mqttTestProcessSubAfterNATSSubscribeV.Store(&hook)
	t.Cleanup(func() { mqttTestProcessSubAfterNATSSubscribeV.Store(nil) })

	c, err := authzClient(t, broker, id, "alice", 4)
	if err != nil {
		t.Fatal(err)
	}
	var delivered atomic.Int32
	tok := c.Subscribe("foo/open", 0, func(pmqtt.Client, pmqtt.Message) { delivered.Add(1) })
	if !tok.WaitTimeout(15 * time.Second) {
		t.Fatal("SUBACK never arrived")
	}
	select {
	case err := <-staged:
		if err != nil {
			t.Fatalf("the fixture did not reach its interleaving: %v", err)
		}
	default:
		t.Fatal("the subscription never reached the per-client connection's SUB")
	}
	if rc := tok.(*pmqtt.SubscribeToken).Result()["foo/open"]; rc != 0x80 {
		t.Fatalf("SUBACK return code %#x: the unrelated violation did not refuse the SUB, so the in-flight delivery was not exercised", rc)
	}
	// The parked delivery runs once subsMu opens; give it the time to do so, then show the
	// broker still serves this client.
	time.Sleep(200 * time.Millisecond)
	if tok := c.Subscribe("foo/other", 0, func(pmqtt.Client, pmqtt.Message) {}); !tok.WaitTimeout(15*time.Second) || tok.Error() != nil {
		t.Fatalf("the broker stopped serving after the refused SUB's delivery: %v", tok.Error())
	}
	if n := delivered.Load(); n != 0 {
		t.Fatalf("a refused subscription delivered %d message(s) to the client", n)
	}
}
