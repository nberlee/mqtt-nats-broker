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
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// A session's QoS 2 window across takeovers, refused and unanswered writes and lost acknowledgements,
// on a real JetStream of one server and of three replicas (docs/ARCHITECTURE.md, "The QoS 2 window").
// Each test holds one step of the protocol at the point its rule is about, lets a second broker take
// the session over, and then releases it.

// testWindowBroker is one of a pair's two brokers.
type testWindowBroker struct {
	s *Server
	o *Options
}

// testWindowPair is two brokers on one JetStream, a publisher on the first, and an MQTT 5.0 subscriber
// with a persistent session that moves between them.
type testWindowPair struct {
	t     *testing.T
	a, b  testWindowBroker
	id    string
	pc    net.Conn
	pr    *mqttReader
	c     net.Conn
	r     *mqttReader
	props []byte // the subscriber's CONNECT properties beside its session expiry
	sent  uint16
	clean bool // connects with Clean Start
}

const testWindowTopic = "win/t"

// testOnWindowPairs runs f on a pair over one nats-server and on one over a three-node cluster.
func testOnWindowPairs(t *testing.T, ackWait time.Duration, f func(t *testing.T, p *testWindowPair)) {
	t.Helper()
	tune := func(o *Options) { o.MQTT.AckWait = ackWait }
	t.Run("one server", func(t *testing.T) {
		oa := testMQTTDefaultOptionsV5()
		tune(oa)
		sa := testMQTTRunServer(t, oa)
		t.Cleanup(func() { testMQTTShutdownServer(sa) }) // owns the nats-server: shut down last
		ob := testMQTTDefaultOptionsV5()
		tune(ob)
		testSetStoreDir(ob, testStoreDir(oa))
		sb := testMQTTRunServer(t, ob)
		t.Cleanup(sb.Shutdown)
		f(t, testNewWindowPair(t, testWindowBroker{sa, oa}, testWindowBroker{sb, ob}))
	})
	t.Run("three replicas", func(t *testing.T) {
		cl := testNewJetStreamCluster(t, 3)
		a, b := cl.startBroker(t, 0, tune), cl.startBroker(t, 1, tune)
		f(t, testNewWindowPair(t, testWindowBroker{a.s, a.opts}, testWindowBroker{b.s, b.opts}))
	})
}

func testNewWindowPair(t *testing.T, a, b testWindowBroker) *testWindowPair {
	t.Helper()
	p := &testWindowPair{t: t, a: a, b: b, id: "win-sub"}
	p.pc, p.pr = testMQTTConnect(t, &mqttConnInfo{clientID: "win-pub", cleanSess: true}, a.o.MQTT.Host, a.o.MQTT.Port)
	t.Cleanup(func() { p.pc.Close() })
	testMQTTCheckConnAck(t, p.pr, mqttConnAckRCConnectionAccepted, false)
	p.connect(a, false)
	if codes := testMQTTSubV5(t, p.c, p.r, 1, []mqttV5SubFilter{{topic: testWindowTopic, opts: 2}}); len(codes) != 1 || codes[0] != 2 {
		t.Fatalf("SUBACK %v, want QoS 2 granted", codes)
	}
	return p
}

func (p *testWindowPair) connect(at testWindowBroker, present bool) {
	p.t.Helper()
	p.c, p.r = testMQTTConnectV5(p.t, &mqttV5ConnInfo{clientID: p.id, cleanStart: p.clean,
		props: append(mqttV5ConnPropsSessionExpiry(300), p.props...)}, at.o.MQTT.Host, at.o.MQTT.Port)
	c := p.c
	p.t.Cleanup(func() { c.Close() })
	if sp, rc, _ := testMQTTReadConnAckV5(p.t, p.r); rc != mqttReasonSuccess || sp != present {
		p.t.Fatalf("CONNACK reason %x session present %v, want success and %v", rc, sp, present)
	}
}

// move cuts the subscriber's transport and resumes its session at another broker.
func (p *testWindowPair) move(to testWindowBroker) {
	p.t.Helper()
	p.c.Close()
	p.connect(to, true)
}

// keepStored has another subscriber, which answers nothing, keep the messages from here on in the stream.
func (p *testWindowPair) keepStored() {
	p.t.Helper()
	c, r := testMQTTConnectV5(p.t, &mqttV5ConnInfo{clientID: "win-other", props: mqttV5ConnPropsSessionExpiry(300)},
		p.a.o.MQTT.Host, p.a.o.MQTT.Port)
	p.t.Cleanup(func() { c.Close() })
	if _, rc, _ := testMQTTReadConnAckV5(p.t, r); rc != mqttReasonSuccess {
		p.t.Fatalf("CONNACK reason %x", rc)
	}
	testMQTTSubV5(p.t, c, r, 1, []mqttV5SubFilter{{topic: testWindowTopic, opts: 2}})
}

func (p *testWindowPair) sess(at testWindowBroker) *mqttSession {
	p.t.Helper()
	return testMQTTResidentSession(p.t, at.s, p.id)
}

func (p *testWindowPair) publish(qos byte, payload string) {
	p.t.Helper()
	p.sent++
	testMQTTPublish(p.t, p.pc, p.pr, qos, false, false, testWindowTopic, p.sent, []byte(payload))
}

// receive reads the next packet, a PUBLISH of payload at QoS 2 with DUP as dup, and returns its identifier.
func (p *testWindowPair) receive(payload string, dup bool) uint16 {
	p.t.Helper()
	flags, _, got, pi, _ := testMQTTReadPubV5Packet(p.t, p.r)
	if string(got) != payload || mqttGetQoS(flags) != 2 || (flags&mqttPubFlagDup != 0) != dup {
		p.t.Fatalf("received %.40q with flags %x, want %.40q at QoS 2 with DUP %v", got, flags, payload, dup)
	}
	return pi
}

// receiveQoS1 reads the next packet, a first PUBLISH of payload at QoS 1, and returns its identifier.
func (p *testWindowPair) receiveQoS1(payload string) uint16 {
	p.t.Helper()
	flags, _, got, pi, _ := testMQTTReadPubV5Packet(p.t, p.r)
	if string(got) != payload || mqttGetQoS(flags) != 1 || flags&mqttPubFlagDup != 0 {
		p.t.Fatalf("received %.40q with flags %x, want a first copy of %.40q at QoS 1", got, flags, payload)
	}
	return pi
}

func (p *testWindowPair) answer(packet byte, pi uint16) {
	p.t.Helper()
	testMQTTSendPIPacket(packet, p.t, p.c, pi)
}

// finish takes a received delivery through the rest of its exchange.
func (p *testWindowPair) finish(pi uint16) {
	p.t.Helper()
	p.answer(mqttPacketPubRec, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, p.t, p.r, pi)
	p.answer(mqttPacketPubComp, pi)
}

func (p *testWindowPair) quiet(d time.Duration) {
	p.t.Helper()
	testMQTTExpectNothingFor(p.t, p.r, d)
}

// settled waits until the session's window is empty, resident and stored, and its consumer owes nothing.
func (p *testWindowPair) settled(at testWindowBroker) {
	p.t.Helper()
	sess := p.sess(at)
	checkFor(p.t, 20*time.Second, 20*time.Millisecond, func() error {
		if n, stored := testWindowEntries(sess), len(testStoredWindow(p.t, sess).E); n != 0 || stored != 0 {
			return fmt.Errorf("the window holds %d exchanges, its record %d", n, stored)
		}
		if n := p.unacknowledged(sess); n != 0 {
			return fmt.Errorf("%d sources are not acknowledged", n)
		}
		return nil
	})
}

// durable is the subscriber's consumer.
func (p *testWindowPair) durable(sess *mqttSession) string {
	p.t.Helper()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	for _, cc := range sess.cons {
		return cc.Durable
	}
	p.t.Fatal("the session has no consumer")
	return _EMPTY_
}

// unacknowledged is how many messages the subscriber's consumer delivered and waits for.
func (p *testWindowPair) unacknowledged(sess *mqttSession) int {
	p.t.Helper()
	ci, err := sess.jsa.lookupConsumer(mqttStreamName, p.durable(sess))
	if err != nil {
		p.t.Fatalf("looking the subscriber's consumer up: %v", err)
	}
	return ci.NumAckPending
}

// staysUnacknowledged requires the consumer to wait for exactly n messages throughout d.
func (p *testWindowPair) staysUnacknowledged(sess *mqttSession, n int, d time.Duration) {
	p.t.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if got := p.unacknowledged(sess); got != n {
			p.t.Fatalf("the consumer waits for %d messages, want %d", got, n)
		}
	}
}

// natsDeleteConsumer deletes the subscriber's consumer as an operator would, past the broker's own rules.
func (p *testWindowPair) natsDeleteConsumer(sess *mqttSession) error {
	dur := p.durable(sess)
	js, err := sess.serverFor(nil).nrc.JetStream()
	if err != nil {
		return err
	}
	return js.DeleteConsumer(mqttStreamName, dur)
}

// testHeldWrite is one window write held before it is sent, at the sequence its writer chose.
type testHeldWrite struct {
	t    *testing.T
	sess *mqttSession
	w    *mqttQoS2Win
	held chan struct{}
	free func()
}

// holdWrite holds the next write of the session's standing window that pick accepts.
func (p *testWindowPair) holdWrite(sess *mqttSession, pick func(*mqttQoS2Window) bool) *testHeldWrite {
	p.t.Helper()
	sess.mu.Lock()
	h := &testHeldWrite{t: p.t, sess: sess, w: sess.win, held: make(chan struct{})}
	sess.mu.Unlock()
	gate := make(chan struct{})
	var once atomic.Bool
	mqttTestQoS2WindowStoreHook.Set(func(_ string, body []byte) error {
		rec, err := mqttDecodeQoS2Window(body)
		if err == nil && rec.T == h.w.t.tenure && pick(rec) && once.CompareAndSwap(false, true) {
			close(h.held)
			<-gate
		}
		return nil
	})
	h.free = sync.OnceFunc(func() { close(gate) })
	p.t.Cleanup(func() { mqttTestQoS2WindowStoreHook.Set(nil); h.free() })
	return h
}

func (h *testHeldWrite) await() {
	h.t.Helper()
	testAwait(h.t, h.held, "the window's write")
}

// testWindowNames reports whether some entry of a record stands in phase s.
func testWindowNames(s string) func(*mqttQoS2Window) bool {
	return func(w *mqttQoS2Window) bool {
		for _, e := range w.E {
			if e.S == s {
				return true
			}
		}
		return false
	}
}

// lateWriteChangesNothing releases a predecessor's held write after the takeover: it must not land, now
// or at a retry, and its writer must end.
func (p *testWindowPair) lateWriteChangesNothing(h *testHeldWrite, owner testWindowBroker) {
	p.t.Helper()
	sess := p.sess(owner)
	h.free()
	checkFor(p.t, 10*time.Second, 10*time.Millisecond, func() error {
		if rd := testStoredWindow(p.t, sess); rd.T == h.w.t.tenure {
			p.t.Fatal("the predecessor's late write landed over its successor's window")
		}
		if !h.writerEnded() {
			return errors.New("the predecessor's writer still runs")
		}
		return nil
	})
	if rd := testStoredWindow(p.t, sess); rd.T == h.w.t.tenure {
		p.t.Fatal("the predecessor's writer wrote again under its successor's window")
	}
}

// writerEnded reads the writer's flag of the held window, whose session may be gone.
func (h *testHeldWrite) writerEnded() bool {
	h.sess.mu.Lock()
	defer h.sess.mu.Unlock()
	return !h.w.writing
}

// A PUBLISH leaves only after its entry landed: a successor reads no entry, so it would send the message
// again as a new one under any identifier, and the client would get it twice.
func TestQoS2WindowDeliveryIsNotSentBeforeItsEntryLands(t *testing.T) {
	testOnWindowPairs(t, 2*time.Second, func(t *testing.T, p *testWindowPair) {
		h := p.holdWrite(p.sess(p.a), testWindowNames(mqttQoS2WinPublish))
		p.publish(2, "m1")
		h.await()
		p.quiet(500 * time.Millisecond)
		p.move(p.b)
		pi := p.receive("m1", false)
		p.lateWriteChangesNothing(h, p.b)
		p.finish(pi)
		p.settled(p.b)
		p.quiet(500 * time.Millisecond)
	})
}

// A PUBREL leaves, and the source is acknowledged, only after the release landed: the client may then
// deliver the message to its application, while a successor that reads the exchange at its PUBLISH
// sends that again.
func TestQoS2WindowPubRelIsNotSentBeforeItsReleaseLands(t *testing.T) {
	testOnWindowPairs(t, 2*time.Second, func(t *testing.T, p *testWindowPair) {
		p.publish(2, "m1")
		pi := p.receive("m1", false)
		sa := p.sess(p.a)
		h := p.holdWrite(sa, testWindowNames(mqttQoS2WinReleased))
		p.answer(mqttPacketPubRec, pi)
		h.await()
		p.quiet(500 * time.Millisecond)
		p.staysUnacknowledged(sa, 1, 200*time.Millisecond)
		p.move(p.b)
		if again := p.receive("m1", true); again != pi {
			t.Fatalf("the successor sent the delivery again under identifier %d, want %d", again, pi)
		}
		p.lateWriteChangesNothing(h, p.b)
		p.finish(pi)
		p.settled(p.b)
	})
}

// A power loss can take a session's window whole. The session is refused then, and a Clean Start ends that: the
// client gets a new session whose QoS 2 deliveries work.
func TestQoS2WindowACleanStartReplacesASessionWhoseWindowIsLost(t *testing.T) {
	testOnWindowPairs(t, 20*time.Second, func(t *testing.T, p *testWindowPair) {
		sa := p.sess(p.a)
		p.publish(2, "held")
		testAwaitStoredWindowState(t, sa, p.receive("held", false), mqttQoS2WinPublish)
		p.c.Close()
		sa.mu.Lock()
		subj := mqttQoS2WindowSubject(sa.idHash, sa.gen)
		sa.mu.Unlock()
		last, err := sa.jsa.loadLastMsgFor(mqttSessStreamName, subj)
		if err != nil {
			t.Fatal(err)
		}
		if err := sa.jsa.deleteMsg(mqttSessStreamName, last.Sequence, true); err != nil {
			t.Fatal(err)
		}
		p.clean = true
		p.connect(p.b, false)
		if codes := testMQTTSubV5(t, p.c, p.r, 1, []mqttV5SubFilter{{topic: testWindowTopic, opts: 2}}); len(codes) != 1 || codes[0] != 2 {
			t.Fatalf("SUBACK %v, want QoS 2 granted", codes)
		}
		p.publish(2, "next")
		p.finish(p.receive("next", false))
	})
}

// A broker that has not heard of a takeover finds the successor's record at its next write. It writes nothing
// over it, sends nothing more, and closes its connection.
func TestQoS2WindowWritesNothingOverItsSuccessorsRecord(t *testing.T) {
	testOnWindowPairs(t, 20*time.Second, func(t *testing.T, p *testWindowPair) {
		sess := p.sess(p.a)
		p.publish(2, "held")
		pi := p.receive("held", false)
		testAwaitStoredWindowState(t, sess, pi, mqttQoS2WinPublish)
		successors := testStoredWindow(t, sess)
		successors.T = mqttNewInflightNonce()
		testTakeBackWindow(t, sess, successors)
		p.publish(2, "late")
		testMQTTExpectDisconnect(t, p.c)
		if rd := testStoredWindow(t, sess); rd.T != successors.T || len(rd.E) != 1 {
			t.Fatalf("the record is %+v, want the successor's with its one delivery", rd)
		}
	})
}

// A write that failed, or whose outcome is unknown, licenses neither packet, however often it is tried:
// only the write that lands does.
func TestQoS2WindowAFailedWriteLicensesNothing(t *testing.T) {
	testOnWindowPairs(t, 2*time.Second, func(t *testing.T, p *testWindowPair) {
		sa := p.sess(p.a)
		fail := func(s string) (tried func(), land func()) {
			var n atomic.Int32
			names := testWindowNames(s)
			mqttTestQoS2WindowStoreHook.Set(func(_ string, body []byte) error {
				if rec, err := mqttDecodeQoS2Window(body); err == nil && names(rec) {
					n.Add(1)
					return errors.New("injected: no answer to the window's write")
				}
				return nil
			})
			return func() {
				t.Helper()
				checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
					if n.Load() < 2 {
						return fmt.Errorf("the write naming a %q was tried %d times, want a second one", s, n.Load())
					}
					return nil
				})
			}, func() { mqttTestQoS2WindowStoreHook.Set(nil) }
		}
		defer mqttTestQoS2WindowStoreHook.Set(nil)

		tried, land := fail(mqttQoS2WinPublish)
		p.publish(2, "m1")
		tried()
		p.quiet(500 * time.Millisecond)
		land()
		pi := p.receive("m1", false)

		tried, land = fail(mqttQoS2WinReleased)
		p.answer(mqttPacketPubRec, pi)
		tried()
		p.quiet(500 * time.Millisecond)
		p.staysUnacknowledged(sa, 1, 200*time.Millisecond)
		land()
		testMQTTReadPIPacket(mqttPacketPubRel, t, p.r, pi)
		p.answer(mqttPacketPubComp, pi)
		p.settled(p.a)
	})
}

// A subscription's messages keep their order across QoS 2 and QoS 1, however long the record of the earlier
// one takes: the later one is withheld once its wait for it has run out.
func TestQoS2WindowAQoS1MessageNeverOvertakesAnUnwrittenDelivery(t *testing.T) {
	wait := mqttPhaseGateWaitMax.Get()
	mqttPhaseGateWaitMax.Set(200 * time.Millisecond)
	defer mqttPhaseGateWaitMax.Set(wait)
	defer mqttTestQoS2WindowStoreHook.Set(nil)
	testOnWindowPairs(t, 10*time.Second, func(t *testing.T, p *testWindowPair) {
		// Once through, so that the consumer's source is judged and the QoS 1 route is open.
		p.publish(1, "m0")
		pi := p.receiveQoS1("m0")
		p.answer(mqttPacketPubAck, pi)
		p.settled(p.a)

		mqttTestQoS2WindowStoreHook.Set(func(string, []byte) error { return errors.New("injected: no answer to the window's write") })
		p.publish(2, "m1")
		p.publish(1, "m2")
		p.quiet(5 * mqttPhaseGateWaitMax.Get())
		mqttTestQoS2WindowStoreHook.Set(nil)
		first := p.receive("m1", false)
		p.answer(mqttPacketPubAck, p.receiveQoS1("m2"))
		p.finish(first)
		p.settled(p.a)
	})
}

// A delivery the client refused ends in the record first and at its consumer second: acknowledged before,
// a successor would hold an exchange at its PUBLISH that no offer ever brings again.
func TestQoS2WindowRefusedDeliveryIsNotAcknowledgedBeforeItsEndLands(t *testing.T) {
	testOnWindowPairs(t, 2*time.Second, func(t *testing.T, p *testWindowPair) {
		p.publish(2, "m1")
		pi := p.receive("m1", false)
		sa := p.sess(p.a)
		h := p.holdWrite(sa, testWindowNames(mqttQoS2WinEnded))
		testDrainRefusePubRec(t, p.c, pi)
		h.await()
		p.staysUnacknowledged(sa, 1, 500*time.Millisecond)
		p.move(p.b)
		if again := p.receive("m1", true); again != pi {
			t.Fatalf("the successor sent the delivery again under identifier %d, want %d", again, pi)
		}
		p.lateWriteChangesNothing(h, p.b)
		testDrainRefusePubRec(t, p.c, pi)
		p.settled(p.b)
		p.quiet(500 * time.Millisecond)
	})
}

// A finished exchange stays in the record until its source is settled: the record is all that tells a
// successor that the message JetStream offers again was delivered. It is recorded as over, so the
// successor sends no PUBREL for it: the client answered that one ([MQTT-4.4.0-1]).
func TestQoS2WindowKeepsAFinishedExchangeUntilItsSourceIsSettled(t *testing.T) {
	testOnWindowPairs(t, 2*time.Second, func(t *testing.T, p *testWindowPair) {
		p.publish(2, "m1")
		pi := p.receive("m1", false)
		sa := p.sess(p.a)
		var lost atomic.Int32
		mqttTestSourceAckDropHook.Set(func(string) bool { lost.Add(1); return true })
		defer mqttTestSourceAckDropHook.Set(nil)
		p.finish(pi)
		checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
			if lost.Load() == 0 {
				return errors.New("the source's acknowledgement was not sent")
			}
			return nil
		})
		checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
			if st := testStoredWindowState(t, sa, pi); st != mqttQoS2WinEnded {
				return fmt.Errorf("the record says %q for a completed exchange whose source is not settled, want x", st)
			}
			return nil
		})
		time.Sleep(500 * time.Millisecond) // the omission a faulty table would write lands in this
		if st := testStoredWindowState(t, sa, pi); st != mqttQoS2WinEnded {
			t.Fatalf("the record says %q for an exchange whose source is not settled, want x", st)
		}
		p.move(p.b)
		mqttTestSourceAckDropHook.Set(nil)
		p.settled(p.b)
		p.quiet(3 * time.Second) // past AckWait: the message is not offered as a new one
	})
}

// A finished exchange waits for its consumer's floor, which an older unanswered message can hold for as
// long as the client likes. Once another broker serves the session, that wait is the successor's: the
// object left behind reads nothing more, or every takeover would leave a reader for good.
func TestQoS2WindowOfAnAbandonedSessionStopsReading(t *testing.T) {
	testOnWindowPairs(t, 2*time.Second, func(t *testing.T, p *testWindowPair) {
		// Another subscriber owes the messages, so that the second one's absence settles nothing.
		kc, kr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "win-keeper", props: mqttV5ConnPropsSessionExpiry(300)}, p.a.o.MQTT.Host, p.a.o.MQTT.Port)
		t.Cleanup(func() { kc.Close() })
		testMQTTReadConnAckV5(t, kr)
		testMQTTSubV5(t, kc, kr, 1, []mqttV5SubFilter{{topic: testWindowTopic, opts: 1}})
		kc.Close()

		p.publish(2, "m1")
		p.publish(2, "m2")
		first := p.receive("m1", false)
		second := p.receive("m2", false)
		p.finish(second)
		sa := p.sess(p.a)
		testAwaitStoredWindowState(t, sa, second, mqttQoS2WinEnded)
		sa.mu.Lock()
		w := sa.win
		reads := w.observing
		sa.mu.Unlock()
		if !reads {
			t.Fatal("fixture: nothing reads the consumer of a finished exchange whose floor stands still")
		}

		p.move(p.b)
		checkFor(t, 20*time.Second, 20*time.Millisecond, func() error {
			sa.mu.Lock()
			defer sa.mu.Unlock()
			if !sa.abandoned || w.observing || w.writing || w.acking != 0 {
				return fmt.Errorf("the object left behind is abandoned: %v; its window reads %v, writes %v and acknowledges %d",
					sa.abandoned, w.observing, w.writing, w.acking)
			}
			return nil
		})
		if again := p.receive("m1", true); again != first {
			t.Fatalf("the successor sent the first delivery under identifier %d, want %d", again, first)
		}
		p.finish(first)
		p.settled(p.b)
	})
}

// The PUBREL an MQTT 3.1.1 client has not answered is due again an AckWait later. A connection that takes the
// session over on the same broker owes its own, so the timer of the first one, and that connection with it,
// go at the takeover and not at the end of the AckWait.
func TestQoS2WindowATakenOverConnectionIsLetGoAtOnce(t *testing.T) {
	o := testMQTTDefaultOptionsV5()
	o.MQTT.AckWait = time.Minute
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	connect := func(present bool) (net.Conn, *mqttReader) {
		c, r := testMQTTConnect(t, &mqttConnInfo{clientID: "win-311", cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
		t.Cleanup(func() { c.Close() })
		testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, present)
		return c, r
	}
	c, r := connect(false)
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: testWindowTopic, qos: 2}}, []byte{2})
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "win-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 2, false, false, testWindowTopic, 1, []byte("m1"))
	pi := testMQTTCheckPubMsgNoAck(t, c, r, testWindowTopic, mqttPubQoS2, []byte("m1"))
	testMQTTSendPIPacket(mqttPacketPubRec, t, c, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, r, pi)

	sess := testMQTTResidentSession(t, s, "win-311")
	sess.mu.Lock()
	first := sess.win
	sess.mu.Unlock()
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if first.relTimer == nil {
			return errors.New("fixture: the unanswered PUBREL is not due again")
		}
		return nil
	})

	c, r = connect(true)
	sess.mu.Lock()
	kept, armed, replaced := first.cc != nil, first.relTimer != nil, sess.win != first
	sess.mu.Unlock()
	if kept || armed || !replaced {
		t.Fatalf("after the takeover the first window keeps its connection: %v, its timer: %v; replaced: %v", kept, armed, replaced)
	}
	testMQTTReadPIPacket(mqttPacketPubRel, t, r, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, c, pi)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		if n := testWindowEntries(sess); n != 0 {
			return fmt.Errorf("the window holds %d exchanges", n)
		}
		return nil
	})
}

// An identifier is free only after the record without its entry landed: a successor restores the old
// exchange at it.
func TestQoS2WindowKeepsAnIdentifierUntilTheRecordOmitsIt(t *testing.T) {
	testOnWindowPairs(t, 2*time.Second, func(t *testing.T, p *testWindowPair) {
		p.publish(2, "m1")
		pi := p.receive("m1", false)
		sa := p.sess(p.a)
		h := p.holdWrite(sa, func(w *mqttQoS2Window) bool { return len(w.E) == 0 })
		p.finish(pi)
		h.await()
		if got := testCustodyMints(sa, pi); got == pi {
			t.Fatalf("identifier %d was handed out while the record still names its exchange", pi)
		}
		h.free()
		p.settled(p.a)
		if got := testCustodyMints(sa, pi); got != pi {
			t.Fatalf("identifier %d is not free after the record omits it: got %d", pi, got)
		}
	})
}

// A PUBLISH handed to the transport may be the client's, whatever its write has returned: an UNSUBSCRIBE
// meanwhile completes the delivery instead of withdrawing it ([MQTT-3.10.4-3]).
func TestQoS2WindowCompletesADeliveryUnsubscribedDuringItsWrite(t *testing.T) {
	testOnWindowPairs(t, 2*time.Second, func(t *testing.T, p *testWindowPair) {
		sa := p.sess(p.a)
		held, release := testHoldWindowFrames(t, mqttPacketPub, func(s *mqttSession) bool { return s == sa })
		p.publish(2, "m1")
		checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
			if held.Load() == 0 {
				return errors.New("the PUBLISH is not being written yet")
			}
			return nil
		})
		if codes := testMQTTUnsubV5(t, p.c, p.r, 2, []string{testWindowTopic}); len(codes) != 1 || codes[0] != mqttReasonSuccess {
			t.Fatalf("UNSUBACK %v", codes)
		}
		release()
		p.finish(p.receive("m1", false))
		checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
			if n, d := testWindowEntries(sa), testDrainCount(sa); n != 0 || d != 0 {
				return fmt.Errorf("the window holds %d exchanges and %d drains are left", n, d)
			}
			return nil
		})
	})
}

// An exchange with two PUBRELs on the wire leaves the record at the first PUBCOMP and keeps its consumer
// until the second. When the client has unsubscribed meanwhile, that PUBCOMP is the last packet about the
// consumer, so it has to be what retires it.
func TestQoS2WindowTheLastPubCompRetiresAnUnsubscribedConsumer(t *testing.T) {
	testOnWindowPairs(t, 2*time.Second, func(t *testing.T, p *testWindowPair) {
		sa := p.sess(p.a)
		dur := p.durable(sa)
		p.publish(2, "m1")
		pi := p.receive("m1", false)
		for range 2 {
			p.answer(mqttPacketPubRec, pi)
			testMQTTReadPIPacket(mqttPacketPubRel, t, p.r, pi)
		}
		if codes := testMQTTUnsubV5(t, p.c, p.r, 2, []string{testWindowTopic}); len(codes) != 1 || codes[0] != mqttReasonSuccess {
			t.Fatalf("UNSUBACK %v", codes)
		}
		p.answer(mqttPacketPubComp, pi)
		checkFor(t, 20*time.Second, 20*time.Millisecond, func() error {
			if stored := len(testStoredWindow(t, sa).E); stored != 0 {
				return fmt.Errorf("the record still names %d exchanges", stored)
			}
			return nil
		})
		time.Sleep(time.Second) // what the record's landing wakes finds the consumer still held
		sa.mu.Lock()
		held := sa.win.t.holdsPI(pi)
		sa.mu.Unlock()
		if d := testDrainCount(sa); !held || d != 1 {
			t.Fatalf("fixture: the window holds the identifier: %v, and %d drains are left; want true and one", held, d)
		}
		p.answer(mqttPacketPubComp, pi)
		checkFor(t, 20*time.Second, 20*time.Millisecond, func() error {
			if d := testDrainCount(sa); d != 0 {
				return fmt.Errorf("%d drains are left", d)
			}
			if _, err := sa.jsa.lookupConsumer(mqttStreamName, dur); err == nil {
				return fmt.Errorf("consumer %s is still there", dur)
			}
			return nil
		})
	})
}

// A connection that stays keeps nothing per finished delivery: neither the entry, nor its bytes, nor the
// memory of its source once the consumer's floor passed it. The first delivery stays unanswered until the
// others are finished, so that the window has to remember every one of them.
func TestQoS2WindowRetainsNothingOfFinishedDeliveries(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: "long-lived", cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: "kept", qos: 2}}, []byte{2})
	testMQTTFlush(t, c, nil, r)
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)

	sess := testMQTTGetClient(t, s, "long-lived").mqtt.sess
	sess.mu.Lock()
	empty := sess.win.t.bytes
	sess.mu.Unlock()
	receive := func() uint16 {
		testMQTTPublish(t, pc, pr, 2, false, false, "kept", 1, []byte("m"))
		return testMQTTCheckPubMsgNoAck(t, c, r, "kept", mqttPubQoS2, []byte("m"))
	}
	finish := func(pi uint16) {
		testMQTTSendPIPacket(mqttPacketPubRec, t, c, pi)
		testMQTTReadPIPacket(mqttPacketPubRel, t, r, pi)
		testMQTTSendPIPacket(mqttPacketPubComp, t, c, pi)
	}
	first := receive()
	for range 100 {
		finish(receive())
	}
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if w := sess.win.t; len(w.byPI) != 1 || w.doneSeqs != 100 {
			return fmt.Errorf("with the first delivery unanswered the window keeps %d entries and remembers %d finished sources, want 1 and 100",
				len(w.byPI), w.doneSeqs)
		}
		return nil
	})
	finish(first)
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		w, seqs := sess.win.t, 0
		for _, d := range w.done {
			seqs += len(d.seqs)
		}
		if len(w.byPI) != 0 || len(w.bySource) != 0 || w.bytes != empty || seqs != 0 || w.doneSeqs != 0 || len(w.done) > 1 {
			return fmt.Errorf("after 101 finished deliveries the window keeps %d entries, %d sources, %d bytes over an empty one and %d (counted %d) finished sources of %d consumers",
				len(w.byPI), len(w.bySource), w.bytes-empty, seqs, w.doneSeqs, len(w.done))
		}
		return nil
	})
}

// An exchange past its PUBREC needs its consumer no more: one deleted out of band settles the source, and
// the PUBCOMP ends the exchange.
func TestQoS2WindowEndsAnExchangeWhoseConsumerIsGone(t *testing.T) {
	testOnWindowPairs(t, 2*time.Second, func(t *testing.T, p *testWindowPair) {
		p.publish(2, "m1")
		pi := p.receive("m1", false)
		p.answer(mqttPacketPubRec, pi)
		testMQTTReadPIPacket(mqttPacketPubRel, t, p.r, pi)
		sa := p.sess(p.a)
		if err := p.natsDeleteConsumer(sa); err != nil {
			t.Fatalf("deleting the consumer: %v", err)
		}
		p.answer(mqttPacketPubComp, pi)
		checkFor(t, 20*time.Second, 20*time.Millisecond, func() error {
			if n := testWindowEntries(sa); n != 0 {
				return fmt.Errorf("the window still holds %d exchanges", n)
			}
			return nil
		})
	})
}

// A delivery the client may hold keeps its identifier and its place when its message is gone, and later
// messages do not wait for it.
func TestQoS2WindowKeepsAPossiblySentDeliveryWhoseMessageIsGone(t *testing.T) {
	testOnWindowPairs(t, 2*time.Second, func(t *testing.T, p *testWindowPair) {
		p.publish(2, "gone")
		pi := p.receive("gone", false)
		sa := p.sess(p.a)
		seq := testStoredWindow(t, sa).E[0].Q
		p.c.Close()
		if err := sa.jsa.deleteMsg(mqttStreamName, seq, true); err != nil {
			t.Fatalf("deleting the message: %v", err)
		}
		p.connect(p.b, true)
		p.publish(2, "next")
		next := p.receive("next", false)
		if next == pi {
			t.Fatalf("identifier %d was used again while the client may hold its first delivery", pi)
		}
		p.finish(next)
		sb := p.sess(p.b)
		checkFor(t, 20*time.Second, 20*time.Millisecond, func() error {
			if n := testWindowEntries(sb); n != 1 {
				return fmt.Errorf("the window holds %d exchanges, want the one without a message", n)
			}
			return nil
		})
		if st := testStoredWindowState(t, sb, pi); st != mqttQoS2WinPublish {
			t.Fatalf("the record says %q for the delivery whose message is gone, want p", st)
		}
		if got := testCustodyMints(sb, pi); got == pi {
			t.Fatalf("identifier %d was handed out", pi)
		}
	})
}

// What a resume sends again is the PUBLISH the subscription delivers, with the message's properties, its
// RETAIN flag as the subscription asked for it, and the Subscription Identifier. So it is after the client
// unsubscribed, which ends no delivery that was started.
func TestQoS2WindowAResentDeliveryIsTheOneItsSubscriptionDelivers(t *testing.T) {
	testOnWindowPairs(t, 20*time.Second, func(t *testing.T, p *testWindowPair) {
		const retainAsPublished = 0x08
		testMQTTSubV5Props(t, p.c, p.r, 1, mqttV5SubIDProps(7), []mqttV5SubFilter{{topic: testWindowTopic, opts: 2 | retainAsPublished}})
		pc, pr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "win-pub-5", cleanStart: true}, p.a.o.MQTT.Host, p.a.o.MQTT.Port)
		defer pc.Close()
		if _, rc, _ := testMQTTReadConnAckV5(t, pr); rc != mqttReasonSuccess {
			t.Fatalf("CONNACK reason %x", rc)
		}
		w := newMQTTWriter(0)
		w.WriteByte(mqttPropContentType)
		w.WriteBytes([]byte("text/x"))
		testMQTTPubV5Props(t, pc, pr, 2, true, 1, testWindowTopic, []byte("m"), mqttMakePropsBlock(w.Bytes()))
		var first uint16
		for i, how := range []string{"live", "resent", "resent after an UNSUBSCRIBE"} {
			flags, topic, payload, pi, props := testMQTTReadPubV5Packet(t, p.r)
			if i == 0 {
				first = pi
			}
			if topic != testWindowTopic || string(payload) != "m" || pi != first || flags&mqttPubFlagRetain == 0 ||
				(flags&mqttPubFlagDup != 0) != (i > 0) {
				t.Fatalf("%s: %q on %q at %d with flags %x, want m at %d with RETAIN", how, payload, topic, pi, flags, first)
			}
			if props == nil || string(props.contentType) != "text/x" {
				t.Fatalf("%s: properties %+v, want the publisher's Content Type", how, props)
			}
			testMQTTCheckSubID(t, props, 7)
			if i == 1 {
				testMQTTUnsubV5(t, p.c, p.r, 2, []string{testWindowTopic})
			}
			if i < 2 {
				p.move([]testWindowBroker{p.b, p.a}[i])
			}
		}
		p.finish(first)
	})
}

// A power loss can take messages from the stream that the record names, and the stream gives their sequences to
// later ones. One its subscription does not cover is not sent in the lost one's place, and holds nothing back.
func TestQoS2WindowSendsNoMessageItsSubscriptionDoesNotCover(t *testing.T) {
	testOnWindowPairs(t, 20*time.Second, func(t *testing.T, p *testWindowPair) {
		other, or := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "win-other", props: mqttV5ConnPropsSessionExpiry(300)},
			p.a.o.MQTT.Host, p.a.o.MQTT.Port)
		defer other.Close()
		if _, rc, _ := testMQTTReadConnAckV5(t, or); rc != mqttReasonSuccess {
			t.Fatalf("CONNACK reason %x", rc)
		}
		testMQTTSubV5(t, other, or, 1, []mqttV5SubFilter{{topic: "private/t", opts: 2}})
		sa := p.sess(p.a)
		p.publish(2, "lost")
		pi := p.receive("lost", false)
		testAwaitStoredWindowState(t, sa, pi, mqttQoS2WinPublish)
		testMQTTPublish(t, p.pc, p.pr, 2, false, false, "private/t", 100, []byte("private"))
		p.c.Close()
		taken := testStoredWindow(t, sa)
		private, err := sa.jsa.loadLastMsgFor(mqttStreamName, mqttStreamSubjectPrefix+"private.t")
		if err != nil {
			t.Fatal(err)
		}
		taken.E[0].Q = private.Sequence
		testTakeBackWindow(t, sa, taken)
		p.connect(p.b, true)
		p.publish(2, "next")
		p.finish(p.receive("next", false))
		p.quiet(300 * time.Millisecond)
		if st := testStoredWindowState(t, p.sess(p.b), pi); st != mqttQoS2WinPublish {
			t.Fatalf("the record says %q for the delivery whose message is lost, want p", st)
		}
	})
}

// A resume that gets no answer about its messages asks again, and holds later ones back until it knows. One
// whose message is gone then holds nothing back, while an older delivery stays unanswered.
func TestQoS2WindowAsksAgainForMessagesItGotNoAnswerAbout(t *testing.T) {
	testOnWindowPairs(t, 2*time.Second, func(t *testing.T, p *testWindowPair) {
		p.publish(2, "first")
		p.publish(2, "gone")
		first := p.receive("first", false)
		held := p.receive("gone", false)
		sa := p.sess(p.a)
		var seq uint64
		for _, e := range testStoredWindow(t, sa).E {
			if e.P == held {
				seq = e.Q
			}
		}
		p.c.Close()
		if err := sa.jsa.deleteMsg(mqttStreamName, seq, true); err != nil {
			t.Fatalf("deleting the message: %v", err)
		}
		oc, or := testMQTTConnect(t, &mqttConnInfo{clientID: "win-other", cleanSess: true}, p.b.o.MQTT.Host, p.b.o.MQTT.Port)
		defer oc.Close()
		testMQTTCheckConnAck(t, or, mqttConnAckRCConnectionAccepted, false)
		jsa := testMQTTGetAccountSessionManager(t, p.b.s, "win-other").jsa
		var looks atomic.Int32
		unanswered := func(subject string, _ []byte) bool {
			return subject == fmt.Sprintf(JSApiMsgGetT, mqttStreamName) && looks.Add(1) <= 2
		}
		jsa.testDropRequest.Store(&unanswered)
		defer jsa.testDropRequest.Store(nil)
		p.connect(p.b, true)
		if again := p.receive("first", true); again != first {
			t.Fatalf("the older delivery came under identifier %d, want %d", again, first)
		}
		p.publish(2, "next")
		p.finish(p.receive("next", false))
		if n := looks.Load(); n < 3 {
			t.Fatalf("fixture: the resume read %d messages, want a second read of the one that is gone", n)
		}
		p.finish(first)
	})
}

// A power loss can take back the end of the record and leave the consumers' state, which then counts a
// source as acknowledged that the record says is unanswered. Its consumer never offers that message again,
// although another subscriber keeps it stored. The client may hold the delivery, so it gets it again from the
// stream, and later messages wait for nothing else: not for an older delivery the client leaves unanswered.
func TestQoS2WindowARecordOlderThanItsConsumerHoldsNothingBack(t *testing.T) {
	testOnWindowPairs(t, 20*time.Second, func(t *testing.T, p *testWindowPair) {
		p.keepStored()
		at, next := p.a, p.b
		for _, older := range []bool{false, true} {
			sess := p.sess(at)
			var first uint16
			if older {
				p.publish(2, "older")
				first = p.receive("older", false)
			}
			p.publish(2, "done")
			pi := p.receive("done", false)
			testAwaitStoredWindowState(t, sess, pi, mqttQoS2WinPublish)
			behind := testStoredWindow(t, sess)
			p.finish(pi)
			testAwaitStoredWindowState(t, sess, pi, map[bool]string{false: _EMPTY_, true: mqttQoS2WinEnded}[older])
			p.c.Close()
			testTakeBackWindow(t, sess, behind)

			p.connect(next, true)
			p.publish(2, "later")
			if older {
				if got := p.receive("older", true); got != first {
					t.Fatalf("the older delivery came back at %d, want %d", got, first)
				}
			}
			if got := p.receive("done", true); got != pi {
				t.Fatalf("the delivery the record calls unanswered came back at %d, want %d", got, pi)
			}
			later := p.receive("later", false)
			if later == pi || later == first {
				t.Fatalf("identifier %d was used again, and the record says that the client may hold it", later)
			}
			p.finish(pi)
			p.finish(later)
			if older {
				p.finish(first)
			}
			sess = p.sess(next)
			for _, pi := range []uint16{pi, later} {
				testAwaitStoredWindowState(t, sess, pi, _EMPTY_)
			}
			at, next = next, at
		}
	})
}

// A power loss can take back the end of the record, and with it an identifier that the client still holds.
// The broker that resumes the session gives it to no other message, which the client would drop as a repeat.
// It starts past the identifiers the lost writes can have named, once, however often the session moves on
// without a new message.
func TestQoS2WindowIdentifiersOfALostRecordAreNotReused(t *testing.T) {
	testOnWindowPairs(t, 2*time.Second, func(t *testing.T, p *testWindowPair) {
		sa := p.sess(p.a)
		p.publish(2, "m1")
		one := p.receive("m1", false)
		p.finish(one)
		testAwaitStoredWindowState(t, sa, one, _EMPTY_)
		behind := testStoredWindow(t, sa)
		if behind.L != one {
			t.Fatalf("the record says that %d was allocated last, want %d", behind.L, one)
		}
		p.publish(2, "held")
		held := p.receive("held", false)
		p.answer(mqttPacketPubRec, held)
		testAwaitStoredWindowState(t, sa, held, mqttQoS2WinReleased)
		p.c.Close()
		testTakeBackWindow(t, sa, behind)

		p.connect(p.b, true)
		var last uint16
		for _, m := range []string{"held", "m2", "m3", "m4"} {
			if m != "held" {
				p.publish(2, m)
			}
			if last = p.receive(m, false); last == held {
				t.Fatalf("%s came under identifier %d, which the client still holds", m, held)
			}
			p.finish(last)
		}
		p.settled(p.b)
		for _, at := range []testWindowBroker{p.a, p.b, p.a} {
			p.move(at)
			if got := testStoredWindow(t, p.sess(at)).L; got != last {
				t.Fatalf("after a resume without a message the record says that %d was allocated last, want %d", got, last)
			}
		}
		p.publish(2, "m5")
		if pi := p.receive("m5", false); pi <= last || pi > last+mqttPIResumeGap+1 {
			t.Fatalf("m5 came under identifier %d, want one within %d of %d", pi, mqttPIResumeGap+1, last)
		}
	})
}

// A broker that took messages and died before it admitted them leaves them to be offered again after
// AckWait. Later ones go ahead, and another subscriber keeps them stored, so that their finished exchanges
// wait for the first ones. They are more than the record can name, and the first ones find room all the same.
func TestQoS2WindowFinishedExchangesNeverFillTheRecord(t *testing.T) {
	testOnWindowPairs(t, 20*time.Second, func(t *testing.T, p *testWindowPair) {
		other, or := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "win-other", props: mqttV5ConnPropsSessionExpiry(300)},
			p.a.o.MQTT.Host, p.a.o.MQTT.Port)
		if _, rc, _ := testMQTTReadConnAckV5(t, or); rc != mqttReasonSuccess {
			t.Fatalf("CONNACK reason %x", rc)
		}
		testMQTTSubV5(t, other, or, 1, []mqttV5SubFilter{{topic: testWindowTopic, opts: 2}})
		other.Close()

		dur := p.durable(p.sess(p.a))
		ci, err := p.sess(p.a).jsa.lookupConsumer(mqttStreamName, dur)
		if err != nil {
			t.Fatal(err)
		}
		p.c.Close()
		nc := p.b.s.nrc
		js, err := nc.JetStream(nats.PublishAsyncMaxPending(256))
		if err != nil {
			t.Fatal(err)
		}
		checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
			if ci, err := js.ConsumerInfo(mqttStreamName, dur); err != nil || ci.PushBound {
				return fmt.Errorf("the consumer still has its broker (%v)", err)
			}
			return nil
		})
		stored := 0
		store := func(n int) {
			t.Helper()
			for range n {
				m := nats.NewMsg(mqttStreamSubjectPrefix + "win.t")
				m.Header.Set(mqttNatsHeader, "2")
				m.Data = fmt.Appendf(nil, "m%d", stored)
				stored++
				if _, err := js.PublishMsgAsync(m); err != nil {
					t.Fatal(err)
				}
			}
			<-js.PublishAsyncComplete()
		}
		const first = 20
		dying, err := nc.SubscribeSync(ci.Config.DeliverSubject)
		if err != nil {
			t.Fatal(err)
		}
		store(first)
		for i := range first {
			if _, err := dying.NextMsg(10 * time.Second); err != nil {
				t.Fatalf("message %d did not reach the broker that dies: %v", i, err)
			}
		}
		if err := dying.Unsubscribe(); err != nil {
			t.Fatal(err)
		}
		room := mqttQoS2WindowMaxBytes / mqttQoS2WindowEntryWorstCase(len(dur))
		store(room + 50)

		p.connect(p.b, true)
		got, held, ahead := map[string]int{}, map[uint16]bool{}, -1
		for len(got) < stored || len(held) > 0 {
			b, pl, ok := testMQTTReadPacketReady(p.r, 40*time.Second)
			if !ok {
				t.Fatalf("%d of %d messages arrived", len(got), stored)
			}
			switch b & mqttPacketMask {
			case mqttPacketPub:
				_, _, payload, pi, _ := testMQTTParsePubV5Packet(t, p.r, b, pl)
				if string(payload) == "m0" {
					ahead = len(got)
				}
				held[pi] = true
				got[string(payload)]++
				p.answer(mqttPacketPubRec, pi)
			case mqttPacketPubRel:
				pi, err := p.r.readUint16("packet identifier")
				if err != nil {
					t.Fatal(err)
				}
				delete(held, pi)
				p.answer(mqttPacketPubComp, pi)
			default:
				t.Fatalf("unexpected packet %x", b)
			}
		}
		for m, n := range got {
			if n != 1 {
				t.Errorf("%s arrived %d times", m, n)
			}
		}
		if ahead < room {
			t.Errorf("%d messages went ahead of the first one, want more than the %d the record can name", ahead, room)
		}
		p.settled(p.b)
	})
}

// A delivery given up because it exceeds the client's new Maximum Packet Size is not asked for again and
// holds nothing back, on that connection or a later one, although another subscriber keeps its message
// stored. The client may hold it: its PUBREC still gets its PUBREL.
func TestQoS2WindowGivenUpDeliveryHoldsNothingBack(t *testing.T) {
	testOnWindowPairs(t, 2*time.Second, func(t *testing.T, p *testWindowPair) {
		big := string(bytes.Repeat([]byte("x"), 2000))
		other, or := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "win-other", props: mqttV5ConnPropsSessionExpiry(300)},
			p.a.o.MQTT.Host, p.a.o.MQTT.Port)
		defer other.Close()
		if _, rc, _ := testMQTTReadConnAckV5(t, or); rc != mqttReasonSuccess {
			t.Fatalf("CONNACK reason %x", rc)
		}
		testMQTTSubV5(t, other, or, 1, []mqttV5SubFilter{{topic: testWindowTopic, opts: 2}})
		p.publish(2, big)
		testMQTTReadPubV5Packet(t, or) // unanswered: its consumer keeps the message stored
		pi := p.receive(big, false)

		p.props = mqttV5ConnPropsMaxPacketSize(500)
		p.move(p.b)
		sb := p.sess(p.b)
		testAwaitWindowState(t, sb, pi, mqttQoS2WinGivenUp)
		checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
			if n := p.unacknowledged(sb); n != 0 {
				return fmt.Errorf("the consumer still waits for %d messages", n)
			}
			return nil
		})
		if st := testStoredWindowState(t, sb, pi); st != mqttQoS2WinGivenUp {
			t.Fatalf("the record says %q for the delivery given up, want a", st)
		}

		p.props = nil
		p.move(p.a)
		p.publish(2, "next")
		next := p.receive("next", false)
		if next == pi {
			t.Fatalf("identifier %d was used again", pi)
		}
		p.finish(next)
		p.finish(pi) // the client held it all along
		p.settled(p.a)
	})
}

// The deliveries a resume sends again are charged to the Receive Maximum already: at a maximum equal to
// their number all of them go out, and at once, not at AckWait.
func TestQoS2WindowResumesEveryDeliveryAtAFullReceiveMaximum(t *testing.T) {
	testOnWindowPairs(t, time.Minute, func(t *testing.T, p *testWindowPair) {
		p.props = mqttV5ConnPropsReceiveMax(2)
		p.move(p.b)
		p.publish(2, "m1")
		p.publish(2, "m2")
		p.publish(2, "m3")
		one, two := p.receive("m1", false), p.receive("m2", false)
		p.quiet(300 * time.Millisecond)
		p.move(p.a)
		again := map[string]uint16{}
		for range 2 {
			flags, _, got, pi, _ := testMQTTReadPubV5Packet(t, p.r)
			if flags&mqttPubFlagDup == 0 {
				t.Fatalf("%q was sent as a new delivery", got)
			}
			again[string(got)] = pi
		}
		if again["m1"] != one || again["m2"] != two {
			t.Fatalf("sent again under %v, want m1 at %d and m2 at %d", again, one, two)
		}
		p.quiet(300 * time.Millisecond)
		p.finish(one)
		p.finish(two)
		p.finish(p.receive("m3", false))
		p.settled(p.a)
	})
}

// The end of a shared subscription ends nothing of the window: only ordinary deliveries are in it.
func TestQoS2WindowOutlivesTheUnsubscribeOfASharedGroup(t *testing.T) {
	testOnWindowPairs(t, 2*time.Second, func(t *testing.T, p *testWindowPair) {
		testMQTTSubV5(t, p.c, p.r, 2, []mqttV5SubFilter{{topic: "$share/g/win/shared", opts: 2}})
		p.publish(2, "m1")
		pi := p.receive("m1", false)
		if codes := testMQTTUnsubV5(t, p.c, p.r, 3, []string{"$share/g/win/shared"}); len(codes) != 1 || codes[0] != mqttReasonSuccess {
			t.Fatalf("UNSUBACK %v", codes)
		}
		if st := testWindowState(p.sess(p.a), pi); st != mqttQoS2WinPublish {
			t.Fatalf("the ordinary delivery stands at %q, want p", st)
		}
		p.finish(pi)
		p.settled(p.a)
	})
}

// A resume that cannot read the window answers no CONNECT with success: it could hand out an identifier
// the client holds. The session is untouched, and resumes once the record reads again.
func TestQoS2WindowThatCannotBeReadRefusesTheResume(t *testing.T) {
	testOnWindowPairs(t, 2*time.Second, func(t *testing.T, p *testWindowPair) {
		p.publish(2, "m1")
		pi := p.receive("m1", false)
		sa := p.sess(p.a)
		sa.mu.Lock()
		subj := mqttQoS2WindowSubject(sa.idHash, sa.gen)
		sa.mu.Unlock()
		p.c.Close()
		sm, err := sa.jsa.loadLastMsgFor(mqttSessStreamName, subj)
		if err != nil {
			t.Fatalf("reading the window: %v", err)
		}
		refused := func(what string) {
			t.Helper()
			c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: p.id, props: mqttV5ConnPropsSessionExpiry(300)},
				p.b.o.MQTT.Host, p.b.o.MQTT.Port)
			defer c.Close()
			b, pl, ok := testMQTTReadPacketReady(r, 30*time.Second)
			if !ok || pl == 0 {
				return // closed without an answer
			}
			if b&mqttPacketMask != mqttPacketConnectAck {
				t.Fatalf("%s: answered with packet %x", what, b)
			}
			if rc := r.buf[r.pos+1]; rc == mqttReasonSuccess {
				t.Fatalf("a resume over a window that is %s was accepted", what)
			}
		}
		if _, err := sa.jsa.storeMsg(subj, 0, []byte("{")); err != nil {
			t.Fatalf("damaging the window: %v", err)
		}
		refused("undecodable")
		last, err := sa.jsa.loadLastMsgFor(mqttSessStreamName, subj)
		if err != nil || string(last.Data) != "{" {
			t.Fatalf("the refused resume changed the window to %q (%v)", last.Data, err)
		}
		if err := sa.jsa.deleteMsg(mqttSessStreamName, last.Sequence, true); err != nil {
			t.Fatalf("deleting the window: %v", err)
		}
		refused("absent")
		if _, err := sa.jsa.storeMsg(subj, 0, sm.Data); err != nil {
			t.Fatalf("restoring the window: %v", err)
		}
		p.connect(p.b, true)
		if again := p.receive("m1", true); again != pi {
			t.Fatalf("the delivery came back under identifier %d, want %d", again, pi)
		}
		p.finish(pi)
		p.settled(p.b)
	})
}

// The retirement of a generation closes its window before it samples its purge bound: a write that was on
// its way when the session was discarded would otherwise land past the bound and outlive the purge.
func TestQoS2WindowOfARetiredGenerationTakesNoLateWrite(t *testing.T) {
	testOnWindowPairs(t, 2*time.Second, func(t *testing.T, p *testWindowPair) {
		sa := p.sess(p.a)
		sa.mu.Lock()
		gen, asm := sa.gen, sa.asm
		sa.mu.Unlock()
		asm.testHoldGenerationRetirement.Store(true)
		defer asm.testHoldGenerationRetirement.Store(false)
		h := p.holdWrite(sa, testWindowNames(mqttQoS2WinPublish))
		p.publish(2, "m1")
		h.await()
		p.c.Close()
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: p.id, cleanStart: true}, p.a.o.MQTT.Host, p.a.o.MQTT.Port)
		defer c.Close()
		if sp, rc, _ := testMQTTReadConnAckV5(t, r); rc != mqttReasonSuccess || sp {
			t.Fatalf("CONNACK reason %x session present %v", rc, sp)
		}
		checkFor(t, 30*time.Second, 50*time.Millisecond, func() error {
			asm.sweepOutboundRecovery(p.a.s, nil)
			if cert, err := asm.jsa.loadGenCompletionCert(p.id, asm.sessStreamEpoch, gen); err != nil || cert == nil {
				return fmt.Errorf("generation %q is not certified (%v)", gen, err)
			}
			return nil
		})
		var bounded atomic.Bool
		testArmTransitionSeam(t, &asm.jsa, func(tr *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
			if tr.Auth != nil && tr.Auth.Life != nil {
				for _, o := range tr.Auth.Life.Outstanding {
					if o.Phase == mqttOutstandingBounded && bounded.CompareAndSwap(false, true) {
						h.free() // the bound is sampled and the purge has not run
						for end := time.Now().Add(10 * time.Second); !h.writerEnded() && time.Now().Before(end); {
							time.Sleep(10 * time.Millisecond)
						}
					}
				}
			}
			return send()
		})
		checkFor(t, 30*time.Second, 50*time.Millisecond, func() error {
			_ = asm.jsa.retireGeneration(p.id, asm.sessStreamEpoch, gen, nil)
			if st, _ := asm.genStanding(p.id, gen); st != mqttGenRetired {
				return fmt.Errorf("generation %q reads %v", gen, st)
			}
			return nil
		})
		if !bounded.Load() || !h.writerEnded() {
			t.Fatalf("the held write was not released between the bound and the purge (bound seen: %v)", bounded.Load())
		}
		if _, err := asm.jsa.loadQoS2Window(getHash(p.id), gen); !errors.Is(err, errMQTTQoS2WindowAbsent) {
			t.Fatalf("a window of the retired generation stands: %v", err)
		}
	})
}

// testLoseWindowWrites refuses some window writes and loses the answer of others, which then land as their
// writer sent them.
func testLoseWindowWrites(t *testing.T, jsa *mqttJSA, rng *rand.Rand) (refused, unanswered *atomic.Int32) {
	t.Helper()
	refused, unanswered = &atomic.Int32{}, &atomic.Int32{}
	var mu sync.Mutex
	mqttTestQoS2WindowStoreHook.Set(func(subject string, body []byte) error {
		mu.Lock()
		roll := rng.Intn(100)
		mu.Unlock()
		switch {
		case roll < 15:
			refused.Add(1)
			return errors.New("test: refused")
		case roll < 30:
			last, err := jsa.loadLastMsgFor(mqttSessStreamName, subject)
			if err != nil {
				return err
			}
			// Under its own tenure the last record is the one the writer expects.
			was, derr := mqttDecodeQoS2Window(last.Data)
			now, nerr := mqttDecodeQoS2Window(body)
			if derr != nil || nerr != nil || was.T != now.T || was.C {
				return errors.New("test: the window moved on")
			}
			hdr := fmt.Sprintf("%s%s:%d\r\n\r\n", hdrLine, JSExpectedLastSubjSeq, last.Sequence)
			if _, err := jsa.storeMsg(subject, len(hdr), append([]byte(hdr), body...)); err != nil {
				return err
			}
			unanswered.Add(1)
			return errors.New("test: the answer was lost")
		}
		return nil
	})
	t.Cleanup(func() { mqttTestQoS2WindowStoreHook.Set(nil) })
	return refused, unanswered
}

// A receiver that follows the QoS 2 rules gets every message exactly once, however its connections break,
// between two brokers whose window writes are refused and lose their answers.
func TestQoS2WindowDeliversExactlyOnceAcrossRandomTakeovers(t *testing.T) {
	// A client ID taken over a moment ago is otherwise held for a second and closed.
	prevJail := mqttSessJailDur.Get()
	mqttSessJailDur.Set(time.Nanosecond)
	t.Cleanup(func() { mqttSessJailDur.Set(prevJail) })
	testOnWindowPairs(t, time.Second, func(t *testing.T, p *testWindowPair) {
		const n = 400
		seed := time.Now().UnixNano()
		t.Logf("seed %d", seed)
		rng := rand.New(rand.NewSource(seed))
		sa := p.sess(p.a)
		p.c.Close()
		for i := range n {
			p.publish(2, fmt.Sprintf("m%d", i))
		}
		refused, unanswered := testLoseWindowWrites(t, sa.jsa, rand.New(rand.NewSource(seed+1)))
		at := []testWindowBroker{p.a, p.b}
		p.connect(p.b, true)
		got, held := map[string]int{}, map[uint16]bool{}
		takeovers := 0
		for deadline := time.Now().Add(3 * time.Minute); (len(got) < n || len(held) > 0) && time.Now().Before(deadline); {
			if rng.Intn(20) == 0 {
				takeovers++
				p.move(at[rng.Intn(2)])
			}
			b, pl, ok := testMQTTReadPacketReady(p.r, 3*time.Second)
			if !ok {
				p.move(at[rng.Intn(2)]) // the broker closed it, or nothing is owed here
				continue
			}
			switch b & mqttPacketMask {
			case mqttPacketPub:
				_, _, payload, pi, _ := testMQTTParsePubV5Packet(t, p.r, b, pl)
				if !held[pi] {
					held[pi] = true
					got[string(payload)]++
				}
				p.answer(mqttPacketPubRec, pi)
			case mqttPacketPubRel:
				pi, err := p.r.readUint16("packet identifier")
				if err != nil {
					t.Fatal(err)
				}
				delete(held, pi)
				p.answer(mqttPacketPubComp, pi)
			default:
				t.Fatalf("unexpected packet %x", b)
			}
		}
		mqttTestQoS2WindowStoreHook.Set(nil)
		for i := range n {
			if c := got[fmt.Sprintf("m%d", i)]; c != 1 {
				t.Errorf("m%d reached the application %d times", i, c)
			}
		}
		if len(held) != 0 {
			t.Errorf("%d exchanges never got their PUBREL", len(held))
		}
		t.Logf("%d takeovers, %d writes refused, %d answers lost", takeovers, refused.Load(), unanswered.Load())
		if takeovers == 0 || refused.Load() == 0 || unanswered.Load() == 0 {
			t.Error("the run lost no write or changed no broker, so it proves nothing")
		}
	})
}
