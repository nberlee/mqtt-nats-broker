// Copyright 2025 The NATS Authors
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
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// errDrainTestStillDraining names what a checkFor loop below was waiting for.
var errDrainTestStillDraining = errors.New("the drain has not retired yet")

// testHoldDrain marks the reference of the drain whose filter subject ends in suffix for removal, as a
// retirement whose save is unresolved leaves it, so nothing may take its place. It returns the release.
func testHoldDrain(t *testing.T, sess *mqttSession, suffix string) (release func()) {
	t.Helper()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	for sid, d := range sess.drains {
		if !strings.HasSuffix(d.subject, suffix) {
			continue
		}
		d.removalMarked = true
		if h := sess.drainSidHoldLocked(sid); h != mqttDrainHeldRemovalOutstanding {
			t.Fatalf("fixture: the marked drain is held as %v, want a removal outstanding", h)
		}
		return func() {
			sess.mu.Lock()
			d.removalMarked = false
			sess.mu.Unlock()
		}
	}
	t.Fatalf("fixture: no drain filters a subject ending in %q", suffix)
	return nil
}

// TestMQTTReSubscribeOverAHeldDrainIsRefused: a re-SUBSCRIBE over a drain that nothing may replace is
// refused for that filter, leaves the drain and its delivery where they were, and is granted once the
// hold is released and the drained exchange is complete.
//
// The refusal alone would satisfy a broker that refuses every re-SUBSCRIBE, so the test also asserts
// that the payload of the completed exchange is never sent again, and that the filter ends with exactly
// one consumer.
//
// AND IT CARRIES A POSITIVE DELIVERY CONTROL. "No PUBLISH arrived" is satisfied by a dead
// connection, a stalled transmission gate or an exhausted Receive Maximum just as well as
// by the fix, so the same connection must be shown delivering something else in the same
// window. Without that the negative assertion proves nothing.
func TestMQTTReSubscribeOverAHeldDrainIsRefused(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const topic = "heldintent/topic"
	const control = "heldintent/control"
	conn, sess, pi := testDrainSetup(t, s, o, "heldintent", topic, 2)
	defer conn.c.Close()

	// The control filter is subscribed BEFORE the drain exists, so it is an ordinary live
	// consumer throughout and its delivery says nothing about the drained one.
	testMQTTSub(t, 1, conn.c, conn.r, []*mqttFilter{{filter: control, qos: 1}}, []byte{1})
	testMQTTFlush(t, conn.c, nil, conn.r)

	// UNSUBSCRIBE first: the delivery is on the wire and unacknowledged, so it drains.
	testMQTTUnsub(t, 2, conn.c, conn.r, []*mqttFilter{{filter: topic}})
	testMQTTFlush(t, conn.c, nil, conn.r)
	if n := testDrainCount(sess); n != 1 {
		t.Fatalf("expected one draining consumer, got %d", n)
	}
	if got := testWindowState(sess, pi); got != mqttQoS2WinPublish {
		t.Fatalf("expected the started delivery to stand in the window, got %q", got)
	}
	release := testHoldDrain(t, sess, "topic")

	// The refusal. A held filter is answered with a failure code for that filter.
	testMQTTSub(t, 3, conn.c, conn.r, []*mqttFilter{{filter: topic, qos: 2}},
		[]byte{mqttSubAckFailure})
	testMQTTFlush(t, conn.c, nil, conn.r)

	// The drain, its durable and its delivery are all exactly where they were.
	if n := testDrainCount(sess); n != 1 {
		t.Fatalf("a refused re-SUBSCRIBE must leave the drain in place, got %d", n)
	}
	if got := testWindowState(sess, pi); got != mqttQoS2WinPublish {
		t.Fatalf("a refused re-SUBSCRIBE must leave the started delivery in place, got %q", got)
	}
	if n := testConsumerCount(sess); n != 1 {
		t.Fatalf("only the control filter's consumer may be live, got %d: a refused filter "+
			"must not provision a second durable alongside its drain (I7)", n)
	}

	// The exchange completes once the hold is gone, and the drain retires with it.
	release()
	testMQTTSendPIPacket(mqttPacketPubRec, t, conn.c, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, conn.r, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, conn.c, pi)
	testMQTTFlush(t, conn.c, nil, conn.r)

	checkFor(t, 10*time.Second, 25*time.Millisecond, func() error {
		if n := testDrainCount(sess); n != 0 {
			return errDrainTestStillDraining
		}
		return nil
	})

	// THE DAMAGE ASSERTION, paired with its control: the payload of the exchange the client completed
	// is not sent a second time.
	//
	// Publishing on the control filter proves the connection is alive and delivering in
	// this very window, so "nothing else arrived" is a fact about the drained source and
	// not about a dead socket, a stalled gate or an exhausted Receive Maximum.
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "heldintentpub2", cleanSess: true},
		o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 1, false, false, control, 1, []byte("control"))
	cpi := testMQTTCheckPubMsgNoAck(t, conn.c, conn.r, control, mqttPubQos1, []byte("control"))
	testMQTTSendPIPacket(mqttPacketPubAck, t, conn.c, cpi)

	// Past AckWait, so any re-offer of the drained source would have been transmitted.
	testMQTTExpectNothingFor(t, conn.r, 3*time.Second)

	// And the hold is RELEASED: the same filter now subscribes normally. This is the half
	// that keeps the refusal from being a permanent availability loss.
	testMQTTSub(t, 4, conn.c, conn.r, []*mqttFilter{{filter: topic, qos: 2}}, []byte{2})
	testMQTTFlush(t, conn.c, nil, conn.r)

	// Counted from JETSTREAM, not from session state. testConsumerCount returns
	// len(sess.cons), which an orphaned durable passes trivially — and an orphaned durable
	// on this filter is precisely what a wrong retirement would leave. The question is how
	// many consumers actually exist for the filter's subject.
	if n := testStreamConsumersForFilter(t, sess, topic); n != 1 {
		t.Fatalf("expected exactly ONE JetStream consumer on %q after the drain retired and "+
			"the filter was re-subscribed, got %d: a second one is the retired drain's "+
			"durable left behind beside the fresh consumer", topic, n)
	}

	// A fresh publication arrives, and it carries the "after" payload rather than a second
	// copy of the drained one — which is the damage assertion restated on the live path.
	testMQTTPublish(t, pc, pr, 2, false, false, topic, 2, []byte("after"))
	npi := testMQTTCheckPubMsgNoAck(t, conn.c, conn.r, topic, mqttPubQoS2, []byte("after"))
	testMQTTSendPIPacket(mqttPacketPubRec, t, conn.c, npi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, conn.r, npi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, conn.c, npi)
}

// TestMQTTWildcardReSubscribeRefusedByAHeldCompanion drives the per-FILTER preflight in
// processSubs, which the unit tests reach only by looping over the predicate by hand.
//
// It also has to discriminate the mutation that removes that preflight, and the SUBACK
// alone cannot: with the outer check gone the per-sid refusal in processJSConsumer still
// fails the filter. What separates them is the MAIN drain — a per-sid walk adopts it before
// reaching the companion, and the per-filter failure cleanup does not put an adopted drain
// back, so the next save drops its obligations and its durable identity together.
func TestMQTTWildcardReSubscribeRefusedByAHeldCompanion(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// A multi-level wildcard owns a main sid AND a level-up companion, and each gets its
	// own consumer and its own drain.
	const filter = "wild/#"
	const deep = "wild/a/b"
	const levelUp = "wild"

	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: "wildheld"}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: filter, qos: 2}}, []byte{2})
	testMQTTFlush(t, c, nil, r)

	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "wildheldpub", cleanSess: true},
		o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)

	// One delivery on each sid, both left unacknowledged so both drain.
	testMQTTPublish(t, pc, pr, 2, false, false, deep, 1, []byte("deep"))
	deepPI := testMQTTCheckPubMsgNoAck(t, c, r, deep, mqttPubQoS2, []byte("deep"))
	testMQTTPublish(t, pc, pr, 2, false, false, levelUp, 2, []byte("levelup"))
	upPI := testMQTTCheckPubMsgNoAck(t, c, r, levelUp, mqttPubQoS2, []byte("levelup"))

	sess := testMQTTResidentSession(t, s, "wildheld")

	testMQTTUnsub(t, 2, c, r, []*mqttFilter{{filter: filter}})
	testMQTTFlush(t, c, nil, r)
	if n := testDrainCount(sess); n != 2 {
		t.Fatalf("a multi-level wildcard must drain BOTH sids, got %d", n)
	}

	// Hold ONE of them, the level-up companion's. The other is not held and would be adopted by a
	// per-sid walk.
	release := testHoldDrain(t, sess, levelUp)

	testMQTTSub(t, 3, c, r, []*mqttFilter{{filter: filter, qos: 2}}, []byte{mqttSubAckFailure})
	testMQTTFlush(t, c, nil, r)

	// The discriminating assertion: BOTH drains survive. Without the per-filter preflight
	// the unheld one is adopted before the held one refuses, and nothing puts it back.
	if n := testDrainCount(sess); n != 2 {
		t.Fatalf("the whole FILTER must be refused with nothing adopted, got %d drain(s): a "+
			"per-sid refusal adopts the unheld sid first and the failure cleanup does not "+
			"restore it, so the next save drops its obligations and its durable identity", n)
	}
	if n := testConsumerCount(sess); n != 0 {
		t.Fatalf("a refused filter must install no consumer, got %d", n)
	}

	// Let both exchanges finish so the test leaves nothing behind.
	release()
	testMQTTSendPIPacket(mqttPacketPubRec, t, c, upPI)
	testMQTTReadPIPacket(mqttPacketPubRel, t, r, upPI)
	testMQTTSendPIPacket(mqttPacketPubComp, t, c, upPI)
	testMQTTSendPIPacket(mqttPacketPubRec, t, c, deepPI)
	testMQTTReadPIPacket(mqttPacketPubRel, t, r, deepPI)
	testMQTTSendPIPacket(mqttPacketPubComp, t, c, deepPI)
	testMQTTFlush(t, c, nil, r)
}

// TestMQTTQoS0ReSubscribeLeavesAPastPubRecDrainAlone: a QoS 0 re-SUBSCRIBE never adopts, so it is
// granted over a drain whose exchange is past PUBREC, and that exchange completes unchanged.
func TestMQTTQoS0ReSubscribeLeavesAPastPubRecDrainAlone(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const topic = "heldqos0/topic"
	conn, sess, pi := testDrainSetup(t, s, o, "heldqos0", topic, 2)
	defer conn.c.Close()

	testMQTTUnsub(t, 1, conn.c, conn.r, []*mqttFilter{{filter: topic}})
	testMQTTFlush(t, conn.c, nil, conn.r)

	// Past PUBREC, its PUBCOMP withheld.
	testMQTTSendPIPacket(mqttPacketPubRec, t, conn.c, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, conn.r, pi)
	testAwaitWindowState(t, sess, pi, mqttQoS2WinReleased)

	// QoS 0 is GRANTED: it provisions a raw subscription and leaves the
	// drain draining independently.
	testMQTTSub(t, 2, conn.c, conn.r, []*mqttFilter{{filter: topic, qos: 0}}, []byte{0})
	testMQTTFlush(t, conn.c, nil, conn.r)

	if n := testDrainCount(sess); n != 1 {
		t.Fatalf("a QoS 0 re-SUBSCRIBE must leave the drain alone, got %d", n)
	}
	if got := testWindowState(sess, pi); got != mqttQoS2WinReleased {
		t.Fatalf("a QoS 0 re-SUBSCRIBE must not disturb the exchange past PUBREC, got %q", got)
	}

	testMQTTSendPIPacket(mqttPacketPubComp, t, conn.c, pi)
	testMQTTFlush(t, conn.c, nil, conn.r)
	testAwaitWindowState(t, sess, pi, _EMPTY_)
}

// TestMQTTAdoptedDrainMustNotRedeliverAPastPubRecPayload: the payload of an exchange this client has
// already answered is never sent again, although a re-SUBSCRIBE adopts its drained consumer while the
// source is still unacknowledged (that waits for the PUBCOMP, and the first acknowledgement is lost), so
// JetStream offers it again to an ordinary live subscription, both before the PUBCOMP and after it.
//
// The SUBACK's value is deliberately NOT asserted: the test is about what is sent, whatever the broker
// answers.
//
// SCOPE: the negative assertion is evidence for the exercised schedule only. It is NOT a
// claim that retirement disposes of the consumer or excludes every re-offer.
func TestMQTTAdoptedDrainMustNotRedeliverAPastPubRecPayload(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const topic = "damage/topic"
	const control = "damage/control"
	conn, sess, pi := testDrainSetup(t, s, o, "damage", topic, 2)
	defer conn.c.Close()

	testMQTTSub(t, 1, conn.c, conn.r, []*mqttFilter{{filter: control, qos: 1}}, []byte{1})
	testMQTTFlush(t, conn.c, nil, conn.r)

	testMQTTUnsub(t, 2, conn.c, conn.r, []*mqttFilter{{filter: topic}})
	testMQTTFlush(t, conn.c, nil, conn.r)
	if n := testDrainCount(sess); n != 1 {
		t.Fatalf("expected one draining consumer, got %d", n)
	}
	if got := testWindowState(sess, pi); got != mqttQoS2WinPublish {
		t.Fatalf("expected the started delivery to stand in the window, got %q", got)
	}

	// The source's first acknowledgement is lost, when it comes.
	var lost atomic.Int32
	mqttTestSourceAckDropHook.Set(func(string) bool { return lost.Add(1) == 1 })
	defer mqttTestSourceAckDropHook.Set(nil)
	testMQTTSendPIPacket(mqttPacketPubRec, t, conn.c, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, conn.r, pi)
	if n := lost.Load(); n != 0 {
		t.Fatalf("fixture: the source was acknowledged %d time(s) before the PUBCOMP", n)
	}

	// The re-SUBSCRIBE, with its answer deliberately UNASSERTED. Both `0x80` and a granted
	// QoS 2 let this test continue to the assertion that discriminates.
	testMQTTSendSubPacketNoCheck(t, 3, conn.c, []*mqttFilter{{filter: topic, qos: 2}})
	testMQTTReadSubAckAnyCode(t, conn.r, 1)

	// Past AckWait in this phase: the PUBREL is what this 3.1.1 connection is sent again, never the PUBLISH.
	testMQTTReadPIPacket(mqttPacketPubRel, t, conn.r, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, conn.c, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, conn.c, pi) // one for each PUBREL
	testMQTTFlush(t, conn.c, nil, conn.r)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		if lost.Load() == 0 {
			return errors.New("the source was not acknowledged yet")
		}
		return nil
	})

	// The positive delivery control: the connection is alive and delivering right now, so
	// the absence below is a fact about the drained source and not about the socket.
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "damagepub2", cleanSess: true},
		o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 1, false, false, control, 1, []byte("control"))
	cpi := testMQTTCheckPubMsgNoAck(t, conn.c, conn.r, control, mqttPubQos1, []byte("control"))
	testMQTTSendPIPacket(mqttPacketPubAck, t, conn.c, cpi)

	// THE ASSERTION. Well past AckWait, so a re-offer of the drained source would have been
	// transmitted by now.
	testMQTTExpectNothingFor(t, conn.r, 3*time.Second)
	// And no second exchange was started for it either, unsent: the window empties once the lost
	// acknowledgement was made again.
	testInflightWaitWindowEmpty(t, sess)
}

// testMQTTSendSubPacketNoCheck writes a SUBSCRIBE without asserting anything about the
// SUBACK, so a caller can assert on what the broker DOES rather than on what it answers.
func testMQTTSendSubPacketNoCheck(t testing.TB, pi uint16, c net.Conn, filters []*mqttFilter) {
	t.Helper()
	w := newMQTTWriter(0)
	pkLen := 2
	for _, f := range filters {
		pkLen += 2 + len(f.filter) + 1
	}
	w.WriteByte(mqttPacketSub | mqttSubscribeFlags)
	w.WriteVarInt(pkLen)
	w.WriteUint16(pi)
	for _, f := range filters {
		w.WriteBytes([]byte(f.filter))
		w.WriteByte(f.qos)
	}
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("error writing SUBSCRIBE: %v", err)
	}
}

// testMQTTReadSubAckAnyCode consumes a SUBACK and accepts ANY return code, which is what
// lets the caller reach an assertion the return code would otherwise short-circuit.
func testMQTTReadSubAckAnyCode(t testing.TB, r *mqttReader, filters int) {
	t.Helper()
	b, pl := testMQTTReadPacket(t, r)
	if pt := b & mqttPacketMask; pt != mqttPacketSubAck {
		t.Fatalf("expected SUBACK, got packet type %x", pt)
	}
	if _, err := r.readUint16("packet identifier"); err != nil {
		t.Fatalf("reading the SUBACK identifier: %v", err)
	}
	for i := 0; i < filters; i++ {
		if _, err := r.readByte("return code"); err != nil {
			t.Fatalf("reading SUBACK return code %d: %v", i, err)
		}
	}
	_ = pl
}

// testStreamConsumersForFilter counts the $MQTT_msgs consumers whose filter subject is the
// one this topic maps to, asked of JETSTREAM rather than of sess.cons.
//
// The distinction is the point: len(sess.cons) counts what the session believes it has, so
// a durable left behind by a wrong teardown — which is exactly the residue a retirement bug
// produces — is invisible to it.
func testStreamConsumersForFilter(t testing.TB, sess *mqttSession, topic string) int {
	t.Helper()
	subj, err := mqttTopicToNATSPubSubject([]byte(topic))
	if err != nil {
		t.Fatalf("converting topic %q: %v", topic, err)
	}
	want := mqttStreamSubjectPrefix + string(subj)
	cons, err := sess.jsa.consumerList(mqttStreamName)
	if err != nil {
		t.Fatalf("consumerList: %v", err)
	}
	n := 0
	for _, ci := range cons {
		if ci != nil && ci.Config.FilterSubject == want {
			n++
		}
	}
	return n
}
