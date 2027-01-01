//go:build mqtt_fulltests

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

package mqtt

import (
	"net"
	"sync"
	"testing"
	"time"
)

// A transmission is not repeated on the MQTT 5.0 connection that may hold it ([MQTT-4.4.0-1]): a
// JetStream re-offer of an unacknowledged PUBLISH is absorbed there, an unanswered PUBREL is not
// repeated, and both are resent after a reconnect. An ordinary QoS 2 delivery is the session window's.
//
// Every test here drives the process-wide refusal seam, so none is parallel.

const testResendAckWait = 300 * time.Millisecond

// testResendClient is a bare client with connection identity cid that negotiated proto.
func testResendClient(cid uint64, proto byte) *client {
	return &client{cid: cid, mqtt: &mqtt{proto: proto}}
}

// testResendRig is a v5 subscriber with a persistent session on a broker with a short AckWait, and
// a publisher. refused counts the re-offers refused as resends, per packet type.
type testResendRig struct {
	o      *Options
	s      *Server
	id     string
	qos    byte
	sc     net.Conn
	sr     *mqttReader
	pc     net.Conn
	pr     *mqttReader
	mu     sync.Mutex
	counts map[byte]int
}

func newTestResendRig(t *testing.T, id string, qos byte) *testResendRig {
	t.Helper()
	return newTestResendRigOn(t, id, "rs/t", qos)
}

// newTestResendRigOn is the rig with the subscriber's filter given: a shared one takes its QoS 1
// deliveries through the register, its marker and its send section.
func newTestResendRigOn(t *testing.T, id, filter string, qos byte) *testResendRig {
	t.Helper()
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = testResendAckWait
	s := testMQTTRunServer(t, o)
	t.Cleanup(func() { testMQTTShutdownServer(s) })
	rig := &testResendRig{o: o, s: s, id: id, qos: qos, counts: map[byte]int{}}
	mqttTestSameConnectionResendRefusedHook.Set(func(packet byte, _ uint16) {
		rig.mu.Lock()
		rig.counts[packet]++
		rig.mu.Unlock()
	})
	t.Cleanup(func() { mqttTestSameConnectionResendRefusedHook.Set(nil) })
	rig.connect(t, false)
	testMQTTSubV5(t, rig.sc, rig.sr, 1, []mqttV5SubFilter{{topic: filter, opts: qos}})
	rig.pc, rig.pr = testMQTTConnect(t, &mqttConnInfo{clientID: id + "-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	t.Cleanup(func() { rig.pc.Close() })
	testMQTTCheckConnAck(t, rig.pr, mqttConnAckRCConnectionAccepted, false)
	return rig
}

// connect (re)connects the subscriber with Clean Start 0 and a session that outlives it.
func (rig *testResendRig) connect(t *testing.T, wantPresent bool) {
	t.Helper()
	rig.sc, rig.sr = testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: rig.id, props: mqttV5ConnPropsSessionExpiry(300)},
		rig.o.MQTT.Host, rig.o.MQTT.Port)
	sc := rig.sc
	t.Cleanup(func() { sc.Close() })
	present, rc, _ := testMQTTReadConnAckV5(t, rig.sr)
	if rc != mqttConnAckRCConnectionAccepted || present != wantPresent {
		t.Fatalf("CONNACK: reason %x session present %v, want accepted and %v", rc, present, wantPresent)
	}
}

func (rig *testResendRig) refused(packet byte) int {
	rig.mu.Lock()
	defer rig.mu.Unlock()
	return rig.counts[packet]
}

// awaitRefusals waits until n more re-offers of packet were refused than before.
func (rig *testResendRig) awaitRefusals(t *testing.T, packet byte, n int) {
	t.Helper()
	want := rig.refused(packet) + n
	deadline := time.Now().Add(time.Duration(n+10) * testResendAckWait * 4)
	for rig.refused(packet) < want {
		if time.Now().After(deadline) {
			t.Fatalf("%d re-offers of packet %x refused, want %d: no re-offer reached the opener", rig.refused(packet), packet, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// publish publishes payload at the rig's QoS and returns the subscriber's first PUBLISH.
func (rig *testResendRig) publish(t *testing.T, payload string) (flags byte, pi uint16) {
	t.Helper()
	testMQTTPublish(t, rig.pc, rig.pr, rig.qos, false, false, "rs/t", 1, []byte(payload))
	return rig.readPublish(t, payload)
}

func (rig *testResendRig) readPublish(t *testing.T, payload string) (flags byte, pi uint16) {
	t.Helper()
	b, topic, got, pi, _ := testMQTTReadPubV5Packet(t, rig.sr)
	if topic != "rs/t" || string(got) != payload {
		t.Fatalf("PUBLISH %q on %q, want %q on rs/t", got, topic, payload)
	}
	return b & mqttPacketFlagMask, pi
}

// awaitSettled waits until the session tracks nothing in flight, in its maps or in its window.
func (rig *testResendRig) awaitSettled(t *testing.T) {
	t.Helper()
	sess := testMQTTGetClient(t, rig.s, rig.id).mqtt.sess
	deadline := time.Now().Add(10 * time.Second)
	for {
		sess.mu.Lock()
		n := len(sess.pendingPublish) + len(sess.pendingPubRel)
		sess.mu.Unlock()
		n += testWindowEntries(sess)
		if n == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d exchanges still tracked after the acknowledgements", n)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestReofferOnTheSameConnectionIsNotResent: a QoS 1 PUBLISH the v5 client has not acknowledged is
// re-offered at AckWait and not written again; the late PUBACK still completes it.
func TestReofferOnTheSameConnectionIsNotResent(t *testing.T) {
	rig := newTestResendRig(t, "rs-q1", 1)
	flags, pi := rig.publish(t, "m0")
	if flags&mqttPubFlagDup != 0 {
		t.Fatalf("first transmission carries DUP: flags %x", flags)
	}
	rig.awaitRefusals(t, mqttPacketPub, 2)
	testMQTTExpectNothingFor(t, rig.sr, 2*testResendAckWait)
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.sc, pi)
	rig.awaitSettled(t)
}

// TestQoS2ReofferBeforePubRecIsNotResent: the same for a QoS 2 PUBLISH awaiting PUBREC, and the
// exchange still completes when the client answers.
func TestQoS2ReofferBeforePubRecIsNotResent(t *testing.T) {
	rig := newTestResendRig(t, "rs-q2", 2)
	_, pi := rig.publish(t, "m0")
	rig.awaitRefusals(t, mqttPacketPub, 2)
	testMQTTExpectNothingFor(t, rig.sr, 2*testResendAckWait)
	testMQTTSendPIPacket(mqttPacketPubRec, t, rig.sc, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, rig.sr, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, rig.sc, pi)
	rig.awaitSettled(t)
}

// TestReofferAfterReconnectIsResent: the absorbed delivery is resent, DUP set and under the same
// identifier of the same resident entry, as soon as the client reconnects with its session.
func TestReofferAfterReconnectIsResent(t *testing.T) {
	rig := newTestResendRig(t, "rs-reconnect", 1)
	_, pi := rig.publish(t, "m0")
	rig.awaitRefusals(t, mqttPacketPub, 1)
	rig.sc.Close()
	rig.connect(t, true)
	flags, pi2 := rig.readPublish(t, "m0")
	if flags&mqttPubFlagDup == 0 || pi2 != pi {
		t.Fatalf("resend after reconnect: flags %x identifier %d, want DUP and %d", flags, pi2, pi)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.sc, pi)
	rig.awaitSettled(t)
}

// testResendQuiet is how long a test watches for a PUBREL that must not be repeated: several of the
// AckWaits at which an MQTT 3.1.1 connection gets it again (TestUnansweredQoS2PacketsAreRepeatedToAnMQTT311Client).
const testResendQuiet = 4 * testResendAckWait

// TestPubRelReofferOnTheSameConnectionIsNotResent: a PUBREL whose PUBCOMP has not arrived is not
// written again when AckWait passes; the late PUBCOMP still completes the exchange.
func TestPubRelReofferOnTheSameConnectionIsNotResent(t *testing.T) {
	rig := newTestResendRig(t, "rs-rel", 2)
	_, pi := rig.publish(t, "m0")
	testMQTTSendPIPacket(mqttPacketPubRec, t, rig.sc, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, rig.sr, pi)
	testMQTTExpectNothingFor(t, rig.sr, testResendQuiet)
	testMQTTSendPIPacket(mqttPacketPubComp, t, rig.sc, pi)
	rig.awaitSettled(t)
}

// TestDuplicatePubRecIsStillAnswered: the client's own duplicate PUBREC is answered by one PUBREL
// on the same connection ([MQTT-4.3.3]), which is not a resend; nothing follows it.
func TestDuplicatePubRecIsStillAnswered(t *testing.T) {
	rig := newTestResendRig(t, "rs-duprec", 2)
	_, pi := rig.publish(t, "m0")
	testMQTTSendPIPacket(mqttPacketPubRec, t, rig.sc, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, rig.sr, pi)
	testMQTTExpectNothingFor(t, rig.sr, 2*testResendAckWait)
	testMQTTSendPIPacket(mqttPacketPubRec, t, rig.sc, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, rig.sr, pi)
	testMQTTExpectNothingFor(t, rig.sr, testResendQuiet)
	testMQTTSendPIPacket(mqttPacketPubComp, t, rig.sc, pi)
	rig.awaitSettled(t)
}

// TestPubRelAfterReconnectIsResent: the PUBREL that was not repeated is resent on the reconnected session.
func TestPubRelAfterReconnectIsResent(t *testing.T) {
	rig := newTestResendRig(t, "rs-rel-reconnect", 2)
	_, pi := rig.publish(t, "m0")
	testMQTTSendPIPacket(mqttPacketPubRec, t, rig.sc, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, rig.sr, pi)
	testMQTTExpectNothingFor(t, rig.sr, 2*testResendAckWait)
	rig.sc.Close()
	rig.connect(t, true)
	testMQTTReadPIPacket(mqttPacketPubRel, t, rig.sr, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, rig.sc, pi)
	rig.awaitSettled(t)
}

// TestUnansweredQoS2PacketsAreRepeatedToAnMQTT311Client: an MQTT 3.1.1 connection gets the unanswered
// PUBLISH again, with DUP under the same identifier, and then the unanswered PUBREL (docs/CONFORMANCE.md,
// "MQTT 3.1.1 resends an unacknowledged delivery every AckWait"). It is what makes the quiet an MQTT 5.0
// connection sees in the tests above a refusal rather than a wait too short.
func TestUnansweredQoS2PacketsAreRepeatedToAnMQTT311Client(t *testing.T) {
	rig := newTestResendRig(t, "rs-311-other", 2)
	legacy := &testResendRig{o: rig.o, s: rig.s, id: "rs-311"}
	sc, sr := testMQTTConnect(t, &mqttConnInfo{clientID: legacy.id}, rig.o.MQTT.Host, rig.o.MQTT.Port)
	defer sc.Close()
	testMQTTCheckConnAck(t, sr, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, sc, sr, []*mqttFilter{{filter: "rs/legacy", qos: 2}}, []byte{2})
	testMQTTPublish(t, rig.pc, rig.pr, 2, false, false, "rs/legacy", 1, []byte("m0"))
	readPublish := func(b byte, pl int) (flags byte, pi uint16) {
		flags, pi, _, payload := testMQTTGetPubMsgExEx(t, nil, sr, b, pl, "rs/legacy", nil)
		if string(payload) != "m0" {
			t.Fatalf("PUBLISH %q, want m0", payload)
		}
		return flags, pi
	}
	b, pl := testMQTTReadPacket(t, sr)
	flags, pi := readPublish(b, pl)
	if flags&mqttPubFlagDup != 0 {
		t.Fatalf("first transmission carries DUP: flags %x", flags)
	}
	b, pl = testMQTTReadPacket(t, sr)
	if flags, again := readPublish(b, pl); flags&mqttPubFlagDup == 0 || again != pi {
		t.Fatalf("the repeated PUBLISH: flags %x identifier %d, want DUP and %d", flags, again, pi)
	}
	testMQTTSendPIPacket(mqttPacketPubRec, t, sc, pi)
	for rels := 0; rels < 2; {
		b, pl = testMQTTReadPacket(t, sr)
		if b&mqttPacketMask == mqttPacketPub {
			if flags, again := readPublish(b, pl); rels != 0 || flags&mqttPubFlagDup == 0 || again != pi {
				t.Fatalf("PUBLISH after %d PUBRELs: flags %x identifier %d", rels, flags, again)
			}
			continue // a copy that crossed the PUBREC
		}
		rel, err := sr.readUint16("packet identifier")
		if err != nil || b != mqttPacketPubRel|0x2 || rel != pi {
			t.Fatalf("packet %x for identifier %d (%v), want the PUBREL for %d", b, rel, err, pi)
		}
		rels++
	}
	testMQTTSendPIPacket(mqttPacketPubComp, t, sc, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, sc, pi)
	legacy.awaitSettled(t)
}

// testResendAbortFirstSection makes the first send section of the next delivery stop at window,
// so nothing is written on its first attempt.
func testResendAbortFirstSection(t *testing.T, window string) {
	t.Helper()
	var once sync.Once
	restore := setMQTTTestMarkerSendWindowHook(func(_ *mqttSession, _ uint16, w string) bool {
		if w != window {
			return true
		}
		aborted := false
		once.Do(func() { aborted = true })
		return !aborted
	})
	t.Cleanup(restore)
}

// TestPreIntentPreventedWriteIsSentOnTheSameConnection: a first attempt stopped before its intent
// wrote nothing, so the re-offer on the same connection is the first transmission (DUP=0).
func TestPreIntentPreventedWriteIsSentOnTheSameConnection(t *testing.T) {
	rig := newTestResendRigOn(t, "rs-pre-intent", "$share/g/rs/t", 1) // only a delivery with a register has these windows
	testResendAbortFirstSection(t, mqttMarkerSendReserved)
	flags, pi := rig.publish(t, "m0")
	if flags&mqttPubFlagDup != 0 {
		t.Fatalf("the first written attempt carries DUP: flags %x", flags)
	}
	rig.awaitRefusals(t, mqttPacketPub, 1)
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.sc, pi)
	rig.awaitSettled(t)
}

// TestPostIntentPreventedWriteIsSentOnTheSameConnection: a first attempt stopped after its intent
// is possibly-attempted (DUP=1) but reached no connection, so the re-offer on the same connection
// still writes it.
func TestPostIntentPreventedWriteIsSentOnTheSameConnection(t *testing.T) {
	rig := newTestResendRigOn(t, "rs-post-intent", "$share/g/rs/t", 1) // only a delivery with a register has these windows
	testResendAbortFirstSection(t, mqttMarkerSendIntent)
	flags, pi := rig.publish(t, "m0")
	if flags&mqttPubFlagDup == 0 {
		t.Fatalf("the written attempt after a confirmed intent carries no DUP: flags %x", flags)
	}
	rig.awaitRefusals(t, mqttPacketPub, 1)
	testMQTTSendPIPacket(mqttPacketPubAck, t, rig.sc, pi)
	rig.awaitSettled(t)
}

// TestPubRecRollbackHoldsThePublishOnItsConnection: a rolled-back PUBREC reinstates the PUBLISH as
// held by the connection the PUBREC arrived on, even when the write's end never stamped it, so a
// re-offer is not resent there and is sent to any other connection. A 3.1.1 connection keeps the
// retry its §4.4 permits.
func TestPubRecRollbackHoldsThePublishOnItsConnection(t *testing.T) {
	pubrec, other := testResendClient(11, mqttProtoLevel5), testResendClient(12, mqttProtoLevel5)
	legacy := testResendClient(11, mqttProtoLevel) // the same connection identity, at 3.1.1
	const pi = uint16(7)
	// Unstamped, as a PUBREC that overtook its write's end leaves it.
	removed := &mqttPending{kind: mqttPendingOrdinary, ev: mqttPendingEvidence{gen: "g1", lin: "n1", nonce: "n1"},
		regNonce: "n1", jsDur: "DUR", sseq: 42, jsAckSubject: "$JS.ACK.x", qos: 2}
	sess := &mqttSession{
		id:             "rollback-holds",
		pendingPublish: map[uint16]*mqttPending{},
		pendingPubRel:  map[uint16]*mqttPending{},
		cpending:       map[string]map[uint64]uint16{},
		gen:            "g1",
		custody:        newMQTTCustodyLedger("g1"),
	}
	testCustodyEnsureExchange(sess.custody, "g1", "n1", pi)
	sess.mu.Lock()
	sess.retrackPublishLocked(pubrec, pi, removed)
	got := sess.pendingPublish[pi]
	sess.mu.Unlock()
	if got == nil || got.transmittedOn != pubrec.cid {
		t.Fatalf("the reinstated entry is held by %v, want the PUBREC's connection %d", got, pubrec.cid)
	}
	for _, tc := range []struct {
		c    *client
		want bool
	}{{pubrec, false}, {other, true}, {legacy, true}} {
		sess.mu.Lock()
		sess.c = tc.c
		_, ok := sess.beginSendLocked(tc.c, pi, "DUR", 42)
		sess.mu.Unlock()
		if ok != tc.want {
			t.Fatalf("opener for connection %d admitted %v, want %v", tc.c.cid, ok, tc.want)
		}
		if ok {
			sess.mu.Lock()
			got.sendNonce = _EMPTY_
			delete(sess.sendsInFlight, pi)
			sess.mu.Unlock()
		}
	}
}

// testResendRelease is a landed release of the window: its PUBREC was taken, its PUBREL is owed.
var testResendRelease = mqttQoS2WindowEntry{S: mqttQoS2WinReleased, P: 9, N: "n1", U: "DUR", Q: 42, D: 1, O: 1}

// TestPredecessorPubRelDebtIsNotTheSuccessors: a PUBREL unanswered on a predecessor connection says
// nothing about what the successor holds: the successor owes its own, and only that one's PUBCOMP ends
// the exchange there.
func TestPredecessorPubRelDebtIsNotTheSuccessors(t *testing.T) {
	pred, succ := mqttNewQoS2WinTable("t1", "g1"), mqttNewQoS2WinTable("t2", "g1")
	pe := pred.restore(testResendRelease, "reply", false)
	pe.pubrels, pe.debt = 0, 1 // on the predecessor's wire
	e := succ.restore(testResendRelease, "reply", false)
	succ.inherit(pred)
	if e.debt != 0 {
		t.Fatal("the successor is judged to hold its predecessor's PUBREL")
	}
	if got := qos2WinPIs(succ.releasable()); got != "9 " {
		t.Fatalf("the successor owes the PUBRELs of %q, want 9", got)
	}
	if owned, freed := succ.pubcomp(9); !owned || freed || e.completed || !e.charged() {
		t.Fatalf("a PUBCOMP of no PUBREL sent here: owned %v, freed %v, completed %v", owned, freed, e.completed)
	}
	if pe.debt != 1 {
		t.Fatal("the predecessor's own debt is not held by it")
	}
}

// TestUnemittedAnswerIsOwedAgain: the PUBREL owed for a PUBREC is consumed by its write, not by the
// attempt; one written is not repeated on an MQTT 5.0 connection; and one a duplicate PUBREC asks for
// during that write survives it, and the PUBCOMP of the first.
func TestUnemittedAnswerIsOwedAgain(t *testing.T) {
	newSess := func(conn *testFrameConn) (*mqttSession, *mqttQoS2WinEntry) {
		cc := testResendClient(21, mqttProtoLevel5)
		cc.outBind = mqttBindConnection(cc.cid)
		if conn != nil {
			cc.nc = conn
		}
		w := &mqttQoS2Win{t: mqttNewQoS2WinTable("t1", "g1"), cc: cc, open: true}
		return &mqttSession{id: "unemitted-answer", gen: "g1", c: cc, win: w}, w.t.restore(testResendRelease, "reply", false)
	}

	sess, e := newSess(nil) // no transport: the write is prevented
	sess.sendWindowPubRel(sess.win, sess.win.cc, e)
	if got := qos2WinPIs(sess.win.t.releasable()); got != "9 " || e.debt != 0 {
		t.Fatalf("after an unemitted answer: owed %q, unanswered %d, want the answer owed again", got, e.debt)
	}

	conn := &testFrameConn{}
	sess, e = newSess(conn)
	sess.sendWindowPubRel(sess.win, sess.win.cc, e)
	if string(conn.written) != string(testRow2PubRelFrame(9)) {
		t.Fatalf("the answer on the wire is %x", conn.written)
	}
	sess.mu.Lock()
	sess.armWindowPubRelsLocked(sess.win)
	again := sess.win.relTimer != nil
	sess.mu.Unlock()
	if got := qos2WinPIs(sess.win.t.releasable()); got != _EMPTY_ || e.debt != 1 || again {
		t.Fatalf("after an emitted answer: owed %q, unanswered %d, repeat arranged %v", got, e.debt, again)
	}

	conn = &testFrameConn{}
	sess, e = newSess(conn)
	conn.onWrite = func() {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		sess.win.t.pubrec(9, sess.c.outBind, false) // a duplicate PUBREC during the write
	}
	sess.sendWindowPubRel(sess.win, sess.win.cc, e)
	if got := qos2WinPIs(sess.win.t.releasable()); got != "9 " || e.debt != 1 {
		t.Fatalf("an answer requested during the write was lost at its end: owed %q, unanswered %d", got, e.debt)
	}
	sess.win.t.pubcomp(9)
	if got := qos2WinPIs(sess.win.t.releasable()); got != "9 " || e.debt != 0 || !sess.win.t.owns(e) {
		t.Fatalf("after the PUBCOMP of the first answer: owed %q, unanswered %d, identifier held %v; the "+
			"duplicate PUBREC is still owed its own", got, e.debt, sess.win.t.owns(e))
	}
}
