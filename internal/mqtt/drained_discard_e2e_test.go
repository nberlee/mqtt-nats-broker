// Copyright 2026 The mqtt-nats-broker Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build mqtt_fulltests

package mqtt

import (
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A QoS 2 delivery whose PUBLISH is not written yet when an UNSUBSCRIBE commits is discarded: no client
// can hold it. The end is a write of the session's window, and until that landed the source is not
// acknowledged, so JetStream offers it again every AckWait. Those offers are the discarded delivery's: none
// is given a fresh identifier, through a refused write, a restart and a re-SUBSCRIBE. Its payload exceeds
// the subscriber's Maximum Packet Size, so that no connection can be sent it again either.

const (
	testDrainedDiscardTopic   = "dd/t"
	testDrainedDiscardPayload = "a payload larger than the subscriber's Maximum Packet Size, so every framing of it is refused"
)

type testDrainedDiscardRig struct {
	t    *testing.T
	o    *Options
	s    *Server
	id   string
	c    net.Conn
	r    *mqttReader
	sess *mqttSession
	pi   uint16
	dur  string
	// release lets the window's write that records the delivery land.
	release func()
	// refuse is which of the later window writes fail: those that say the delivery ended, or those that
	// omit it after that.
	refuse  atomic.Int32
	refused atomic.Int32
}

const (
	testRefuseNothing int32 = iota
	testRefuseTheEnd
	testRefuseTheOmission
)

// newTestDrainedDiscardRig leaves the subscriber's delivery admitted, the write that records it held, and
// the subscription UNSUBSCRIBEd, its drain committed. With regrant (1 or 2) a re-SUBSCRIBE at that grant
// comes first, so the drain is staged at it. Releasing the write lets the window go on to the end.
func newTestDrainedDiscardRig(t *testing.T, id string, regrant byte) *testDrainedDiscardRig {
	t.Helper()
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	rig := &testDrainedDiscardRig{t: t, o: o, s: testMQTTRunServer(t, o), id: id}
	t.Cleanup(func() { testMQTTShutdownServer(rig.s) })
	rig.connect(false)
	if codes := testMQTTSubV5(t, rig.c, rig.r, 1, []mqttV5SubFilter{{topic: testDrainedDiscardTopic, opts: 2}}); len(codes) != 1 || codes[0] != 2 {
		t.Fatalf("SUBACK = %v", codes)
	}
	testMQTTFlush(t, rig.c, nil, rig.r)
	rig.dur = testOnlyConsumerDurable(t, rig.sess)

	recording, gate := make(chan uint16, 1), make(chan struct{})
	rig.release = sync.OnceFunc(func() { close(gate) })
	var ended atomic.Bool
	mqttTestQoS2WindowStoreHook.Set(func(_ string, body []byte) error {
		rec, err := mqttDecodeQoS2Window(body)
		if err != nil {
			return nil
		}
		var phase string
		for _, e := range rec.E {
			if e.U == rig.dur {
				phase = e.S
				if phase == mqttQoS2WinPublish {
					select {
					case recording <- e.P:
						<-gate
					default:
					}
				}
			}
		}
		switch {
		case phase == mqttQoS2WinEnded && rig.refuse.Load() == testRefuseTheEnd,
			phase == _EMPTY_ && ended.Load() && rig.refuse.Load() == testRefuseTheOmission:
			rig.refused.Add(1)
			return errors.New("test: the window write is refused")
		case phase == mqttQoS2WinEnded:
			ended.Store(true)
		}
		return nil
	})
	t.Cleanup(func() { mqttTestQoS2WindowStoreHook.Set(nil); rig.release() })

	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: id + "-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	t.Cleanup(func() { pc.Close() })
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 2, false, false, testDrainedDiscardTopic, 1, []byte(testDrainedDiscardPayload))
	select {
	case rig.pi = <-recording:
	case <-time.After(10 * time.Second):
		t.Fatal("fixture: the window never recorded the delivery")
	}
	if regrant != 0 {
		if codes := testMQTTSubV5(t, rig.c, rig.r, 5, []mqttV5SubFilter{{topic: testDrainedDiscardTopic, opts: regrant}}); len(codes) != 1 || codes[0] != regrant {
			t.Fatalf("fixture: the re-SUBSCRIBE at QoS %d: SUBACK = %v", regrant, codes)
		}
	}
	if codes := testMQTTUnsubV5(t, rig.c, rig.r, 2, []string{testDrainedDiscardTopic}); len(codes) != 1 || codes[0] != mqttReasonSuccess {
		t.Fatalf("UNSUBACK = %v", codes)
	}
	if rig.sess.drainOf(rig.dur) == nil {
		t.Fatal("fixture: no drain stands over the delivery")
	}
	return rig
}

// connect opens the subscriber's connection, whose Maximum Packet Size is below the payload.
func (rig *testDrainedDiscardRig) connect(present bool) {
	rig.t.Helper()
	props := append(mqttV5ConnPropsSessionExpiry(3600), mqttV5ConnPropsMaxPacketSize(48)...)
	c, r := testMQTTConnectV5(rig.t, &mqttV5ConnInfo{clientID: rig.id, props: props}, rig.o.MQTT.Host, rig.o.MQTT.Port)
	rig.t.Cleanup(func() { c.Close() })
	if sp, rc, _ := testMQTTReadConnAckV5(rig.t, r); rc != mqttReasonSuccess || sp != present {
		rig.t.Fatalf("CONNACK reason %#x, session present %v, want success and %v", rc, sp, present)
	}
	rig.c, rig.r, rig.sess = c, r, testMQTTResidentSession(rig.t, rig.s, rig.id)
}

// restart takes the broker down with the refused write never made, and resumes the client on a new one.
func (rig *testDrainedDiscardRig) restart() {
	rig.t.Helper()
	rig.c.Close()
	rig.s = testRestartPreservingStore(rig.t, rig.s, rig.o)
	rig.refuse.Store(testRefuseNothing)
	rig.connect(true)
}

// awaitRefusal waits until the window failed to write what the rig refuses.
func (rig *testDrainedDiscardRig) awaitRefusal() {
	rig.t.Helper()
	checkFor(rig.t, 10*time.Second, 5*time.Millisecond, func() error {
		if rig.refused.Load() == 0 {
			return errors.New("no window write has been refused yet")
		}
		return nil
	})
}

// requireNoFreshAllocation fails if anything of the rig's session took an identifier over window, on any
// path (the source's re-offers arrive every AckWait), or if anything reached the client.
func (rig *testDrainedDiscardRig) requireNoFreshAllocation(window time.Duration) {
	rig.t.Helper()
	rig.sess.mu.Lock()
	before := rig.sess.last_pi
	rig.sess.mu.Unlock()
	for deadline := time.Now().Add(window); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		rig.sess.mu.Lock()
		after, n := rig.sess.last_pi, len(rig.sess.pendingPublish)
		rig.sess.mu.Unlock()
		if after != before || n != 0 || testWindowEntries(rig.sess) > 1 {
			rig.t.Fatalf("a re-offer of the discarded source was allocated an identifier (last %d -> %d, %d entries beside the window's %d)",
				before, after, n, testWindowEntries(rig.sess))
		}
	}
	testMQTTExpectNothing(rig.t, rig.r)
}

// requireOwed requires the discarded delivery to stand while its end is not recorded: its identifier is
// held, its drain is kept, and its source waits at the consumer.
func (rig *testDrainedDiscardRig) requireOwed() {
	rig.t.Helper()
	if st := testWindowState(rig.sess, rig.pi); st != mqttQoS2WinEnded {
		rig.t.Fatalf("the window holds identifier %d at %q, want its unrecorded end", rig.pi, st)
	}
	if st := testStoredWindowState(rig.t, rig.sess, rig.pi); st != mqttQoS2WinPublish {
		rig.t.Fatalf("the record says %q for identifier %d although its end was refused", st, rig.pi)
	}
	if rig.sess.drainOf(rig.dur) == nil {
		rig.t.Fatal("the drain was retired before the delivery's end was recorded")
	}
	ci, err := rig.sess.jsa.lookupConsumer(mqttStreamName, rig.dur)
	if err != nil || ci.NumAckPending+int(ci.NumPending) != 1 {
		rig.t.Fatalf("the source must stay with its consumer until the end is recorded: %+v, %v", ci, err)
	}
}

// requireConverged waits until the window is empty, resident and stored, and the drain is retired and its
// consumer deleted.
func (rig *testDrainedDiscardRig) requireConverged() {
	rig.t.Helper()
	checkFor(rig.t, 20*time.Second, 20*time.Millisecond, func() error {
		if n, stored := testWindowEntries(rig.sess), len(testStoredWindow(rig.t, rig.sess).E); n != 0 || stored != 0 {
			return fmt.Errorf("the window holds %d deliveries, its record %d", n, stored)
		}
		if rig.sess.drainOf(rig.dur) != nil {
			return errors.New("the drain outlived its last delivery")
		}
		if _, err := rig.sess.jsa.lookupConsumer(mqttStreamName, rig.dur); err == nil || isErrorOtherThan(err, JSConsumerNotFoundErr) {
			return fmt.Errorf("the drain's consumer is not deleted yet (%v)", err)
		}
		return nil
	})
}

// drainOf is the drain over dur, or nil.
func (sess *mqttSession) drainOf(dur string) *mqttDrain {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	for _, d := range sess.drains {
		if d.cc.Durable == dur {
			return d
		}
	}
	return nil
}

// The end of the discarded delivery cannot be recorded, and its source is offered again at every AckWait
// meanwhile: nothing allocates an identifier for it, and it keeps its own. Once storage answers, the
// writer's own retry records the end, frees the identifier and lets the drain retire.
func TestDrainedDiscardSurvivesAnUnrecordedEndWithoutAFreshIdentifier(t *testing.T) {
	rig := newTestDrainedDiscardRig(t, "dd-refused-end", 0)
	rig.refuse.Store(testRefuseTheEnd)
	rig.release()
	rig.awaitRefusal()
	rig.requireNoFreshAllocation(3 * time.Second)
	rig.requireOwed()
	rig.refuse.Store(testRefuseNothing)
	rig.requireConverged()
}

// A re-SUBSCRIBE while the discarded delivery's end is not recorded takes nothing over from the window:
// the identifier stays with the entry, the source is not delivered as a new message under the renewed
// subscription, and once storage answers the entry ends and the filter is served.
func TestDrainedDiscardOutlivesAReSubscribe(t *testing.T) {
	rig := newTestDrainedDiscardRig(t, "dd-resubscribe", 0)
	rig.refuse.Store(testRefuseTheEnd)
	rig.release()
	rig.awaitRefusal()
	if codes := testMQTTSubV5(t, rig.c, rig.r, 3, []mqttV5SubFilter{{topic: testDrainedDiscardTopic, opts: 2}}); len(codes) != 1 || codes[0] != 2 {
		t.Fatalf("the re-SUBSCRIBE over an unrecorded end: SUBACK = %v", codes)
	}
	rig.requireNoFreshAllocation(3 * time.Second)
	if st := testWindowState(rig.sess, rig.pi); st != mqttQoS2WinEnded {
		t.Fatalf("the re-SUBSCRIBE left identifier %d at %q, want its unrecorded end", rig.pi, st)
	}
	rig.refuse.Store(testRefuseNothing)
	checkFor(t, 20*time.Second, 20*time.Millisecond, func() error {
		if n, stored := testWindowEntries(rig.sess), len(testStoredWindow(t, rig.sess).E); n != 0 || stored != 0 {
			return fmt.Errorf("the window holds %d deliveries, its record %d", n, stored)
		}
		return nil
	})
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: rig.id + "-pub2", cleanSess: true}, rig.o.MQTT.Host, rig.o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 2, false, false, testDrainedDiscardTopic, 1, []byte("fits"))
	flags, _, payload, pi, _ := testMQTTReadPubV5Packet(t, rig.r)
	if string(payload) != "fits" || mqttGetQoS(flags) != 2 || flags&mqttPubFlagDup != 0 {
		t.Fatalf("the renewed subscription delivered %q with flags %x, want the next message", payload, flags)
	}
	testMQTTSendPIPacket(mqttPacketPubRec, t, rig.c, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, rig.r, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, rig.c, pi)
}

// The broker restarts with the end recorded and the entry not yet removed: the resumed session reads that
// the delivery is over, settles its source without an identifier for it, and retires the drain.
func TestDrainedDiscardConvergesAfterARestart(t *testing.T) {
	rig := newTestDrainedDiscardRig(t, "dd-restart", 0)
	rig.refuse.Store(testRefuseTheOmission)
	rig.release()
	rig.awaitRefusal()
	if st := testStoredWindowState(t, rig.sess, rig.pi); st != mqttQoS2WinEnded {
		t.Fatalf("fixture: the record says %q for identifier %d, want its end", st, rig.pi)
	}
	rig.restart()
	rig.requireConverged()
	rig.requireNoFreshAllocation(2 * time.Second)
}

// The broker restarts before the end was recorded. The record has the delivery at its PUBLISH, which a
// client may hold for all the new broker can tell, so the exchange keeps its identifier for the client's
// answer; the PUBLISH does not fit this connection, so it is given up, its source is acknowledged, and
// nothing allocates an identifier for it. The client's answer ends it, and the drain retires.
func TestDrainedDiscardConvergesAfterARestartBeforeItsEndIsRecorded(t *testing.T) {
	rig := newTestDrainedDiscardRig(t, "dd-restart-unrecorded", 0)
	rig.refuse.Store(testRefuseTheEnd)
	rig.release()
	rig.awaitRefusal()
	rig.requireOwed()
	rig.restart()
	testAwaitWindowState(t, rig.sess, rig.pi, mqttQoS2WinGivenUp)
	rig.requireNoFreshAllocation(2 * time.Second)
	testMQTTSendPIPacket(mqttPacketPubRec, t, rig.c, rig.pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, rig.r, rig.pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, rig.c, rig.pi)
	rig.requireConverged()
}

// The subscription is re-SUBSCRIBEd at QoS 1 while the QoS 2 delivery waits for its record, so the drain
// is staged at grant 1. The source is then offered again at that grant: nothing allocates an identifier for
// it, on the QoS 1 path either (an in-flight QoS 2 message never becomes a QoS 1 one), and the end lands.
func TestDrainedDiscardUnderALoweredGrantStartsNoQoS1Delivery(t *testing.T) {
	rig := newTestDrainedDiscardRig(t, "dd-lowered-grant", 1)
	if d := rig.sess.drainOf(rig.dur); d.qos != 1 {
		t.Fatalf("fixture: the drain over %d must be staged at grant 1, got %d", rig.pi, d.qos)
	}
	rig.refuse.Store(testRefuseTheEnd)
	rig.release()
	rig.awaitRefusal()
	rig.requireNoFreshAllocation(3 * time.Second)
	rig.requireOwed()
	rig.refuse.Store(testRefuseNothing)
	rig.requireConverged()
}
