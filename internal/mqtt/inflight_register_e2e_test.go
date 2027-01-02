// Copyright 2025 The mqtt-nats-broker Authors
//go:build mqtt_fulltests

package mqtt

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// End-to-end tests for outbound in-flight identifier continuity
// (inflight_register.go): after a broker restart, a started QoS 1/2 delivery is
// re-offered to the same session under its ORIGINAL packet identifier with DUP set,
// rather than under a freshly allocated one.
//
// Each is mutation-checked: the mutation named in its comment must make it fail, or the
// test is not evidence.

// testInflightRestart shuts the broker down while leaving its embedded
// nats-server (and so all JetStream state) running, then brings a fresh broker up
// against the same store — the state a client sees across a broker restart or a
// failover onto a peer that has none of the first one's memory.
func testInflightRestart(t *testing.T, s *Server, o *Options) *Server {
	t.Helper()
	s.Shutdown()
	s, err := testMQTTRestartServerSameStore(t, s, o)
	if err != nil {
		t.Fatalf("restart the broker: %v", err)
	}
	return s
}

// testInflightWaitNoRegisters waits until one incarnation holds no in-flight registers.
//
// Polled rather than asserted once, because a register delete is deliberately
// ASYNCHRONOUS (R5: a failed delete costs a stale record, never a wedged identifier), so
// every path that removes one issues it fire-and-forget. Sampling straight afterwards
// tests send-queue timing.
func testInflightWaitNoRegisters(t *testing.T, asm *mqttAccountSessionManager, idHash, gen string) {
	t.Helper()
	filter := mqttInflightWalkFilter(idHash, gen)
	checkFor(t, 5*time.Second, 20*time.Millisecond, func() error {
		smsg, err := asm.jsa.loadNextMsgFromSeq(mqttSessStreamName, filter, 1)
		if err != nil {
			if isErrorOtherThan(err, JSNoMessageFoundErr) {
				return fmt.Errorf("walk the registers: %w", err)
			}
			return nil
		}
		return fmt.Errorf("a register still occupies %q", smsg.Subject)
	})
}

// testInflightSubscriber connects a persistent session and subscribes at qos.
func testInflightSubscriber(t *testing.T, o *Options, clientID string, qos byte) (net.Conn, *mqttReader) {
	t.Helper()
	ci := &mqttConnInfo{clientID: clientID, cleanSess: false}
	c, r := testMQTTConnect(t, ci, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: "foo", qos: qos}}, []byte{qos})
	testMQTTFlush(t, c, nil, r)
	return c, r
}

// testInflightLoseSourceAcks loses every source acknowledgement of sess until restore: land, where given,
// is called with its subject in place of the send (sess.mu held), and its confirmation never comes. The
// hook is process-global, so a test using it is not parallel.
func testInflightLoseSourceAcks(sess *mqttSession, land func(reply string)) (lost *atomic.Int64, restore func()) {
	sess.mu.Lock()
	idHash := sess.idHash
	sess.mu.Unlock()
	lost = new(atomic.Int64)
	prev := mqttTestSourceAckDropHook.Get()
	mqttTestSourceAckDropHook.Set(func(reply string) bool {
		if !strings.Contains(reply, idHash) {
			return prev != nil && prev(reply)
		}
		if land != nil {
			land(reply)
		}
		lost.Add(1)
		return true
	})
	return lost, sync.OnceFunc(func() { mqttTestSourceAckDropHook.Set(prev) })
}

// testInflightWaitWindowEmpty waits until the session's QoS 2 window holds nothing, in memory and stored.
func testInflightWaitWindowEmpty(t *testing.T, sess *mqttSession) {
	t.Helper()
	checkFor(t, 15*time.Second, 20*time.Millisecond, func() error {
		if n := testWindowEntries(sess); n != 0 {
			return fmt.Errorf("the QoS 2 window still holds %d exchange(s)", n)
		}
		return nil
	})
	if w := testStoredWindow(t, sess); len(w.E) != 0 {
		t.Fatalf("the stored QoS 2 window still names %+v", w.E)
	}
}

// testInflightReconnect reattaches to a persistent session, expecting Session
// Present.
func testInflightReconnect(t *testing.T, o *Options, clientID string) (net.Conn, *mqttReader) {
	t.Helper()
	ci := &mqttConnInfo{clientID: clientID, cleanSess: false}
	c, r := testMQTTConnect(t, ci, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, true)
	return c, r
}

// A QoS 1 delivery whose PUBACK never arrives is redelivered after a broker restart
// under its original packet identifier.
//
// The identifier is deliberately NOT the first one this session ever allocated. A
// fresh allocation on a restarted broker starts from last_pi = 0 and produces 1, so a
// test whose in-flight delivery happens to hold identifier 1 passes with the whole
// recovery path deleted — it asserts nothing. Two acknowledged deliveries first push
// the interesting one to 3.
//
// Mutation check: skip the recoverInflightRegisters call in mqttProcessConnect, or
// have it reserve nothing, and the redelivery arrives under identifier 1.
func TestMQTTInflightQoS1IdentifierSurvivesRestart(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	// A short AckWait: after a restart the redelivery is driven by AckWait rather
	// than by a NAK, because a recovered entry has no per-attempt ack subject to NAK
	// (see resendPendingRedelivery).
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	sub, subr := testInflightSubscriber(t, o, "inflight-qos1", 1)

	pub, pubr := testMQTTConnect(t, &mqttConnInfo{clientID: "pub-qos1", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)

	// Burn two identifiers on completed deliveries, so the one under test is not the
	// value a fresh allocator would hand out anyway.
	for _, payload := range []string{"one", "two"} {
		testMQTTPublish(t, pub, pubr, 1, false, false, "foo", 1, []byte(payload))
		pi := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQos1, []byte(payload))
		testMQTTSendPIPacket(mqttPacketPubAck, t, sub, pi)
		testMQTTFlush(t, sub, nil, subr)
	}

	// Now the delivery under test: take the PUBLISH and never PUBACK it.
	testMQTTPublish(t, pub, pubr, 1, false, false, "foo", 1, []byte("payload"))
	firstPI := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQos1, []byte("payload"))
	if firstPI <= 1 {
		t.Fatalf("packet identifier %d is what a fresh allocator would produce; the test would prove nothing", firstPI)
	}
	sub.Close()

	s = testInflightRestart(t, s, o)
	defer testMQTTShutdownServer(s)

	sub, subr = testInflightReconnect(t, o, "inflight-qos1")
	defer sub.Close()

	// The redelivery must be the SAME message under the SAME identifier, with DUP set.
	gotPI := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQos1|mqttPubFlagDup, []byte("payload"))
	if gotPI != firstPI {
		t.Fatalf("redelivery after a restart used packet identifier %d, want the original %d", gotPI, firstPI)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, sub, gotPI)
	testMQTTFlush(t, sub, nil, subr)
}

// The same for QoS 2, stopped before PUBREC: the session's QoS 2 window holds the exchange, and it
// then completes under that one identifier.
func TestMQTTInflightQoS2IdentifierSurvivesRestartBeforePubRec(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	sub, subr := testInflightSubscriber(t, o, "inflight-qos2", 2)

	pub, pubr := testMQTTConnect(t, &mqttConnInfo{clientID: "pub-qos2", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)

	// Two completed exchanges first, so the identifier under test is not the one a
	// fresh allocator would produce anyway (see the QoS 1 test).
	for _, payload := range []string{"one", "two"} {
		testMQTTPublish(t, pub, pubr, 2, false, false, "foo", 1, []byte(payload))
		pi := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQoS2, []byte(payload))
		testMQTTSendPIPacket(mqttPacketPubRec, t, sub, pi)
		testMQTTReadPIPacket(mqttPacketPubRel, t, subr, pi)
		testMQTTSendPIPacket(mqttPacketPubComp, t, sub, pi)
		testMQTTFlush(t, sub, nil, subr)
	}

	testMQTTPublish(t, pub, pubr, 2, false, false, "foo", 1, []byte("payload"))
	firstPI := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQoS2, []byte("payload"))
	if firstPI <= 1 {
		t.Fatalf("packet identifier %d is what a fresh allocator would produce; the test would prove nothing", firstPI)
	}
	sub.Close()

	s = testInflightRestart(t, s, o)
	defer testMQTTShutdownServer(s)

	sub, subr = testInflightReconnect(t, o, "inflight-qos2")
	defer sub.Close()

	gotPI := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQoS2|mqttPubFlagDup, []byte("payload"))
	if gotPI != firstPI {
		t.Fatalf("redelivery after a restart used packet identifier %d, want the original %d", gotPI, firstPI)
	}

	// And the exchange completes under it, on the broker that never saw it start.
	testMQTTSendPIPacket(mqttPacketPubRec, t, sub, gotPI)
	testMQTTReadPIPacket(mqttPacketPubRel, t, subr, gotPI)
	testMQTTSendPIPacket(mqttPacketPubComp, t, sub, gotPI)
	testMQTTFlush(t, sub, nil, subr)
}

// Past PUBREC the session's QoS 2 window owns the identifier, and a fresh delivery
// arriving first after a restart is not allocated the identifier of a PUBREL the
// client has not answered.
func TestMQTTInflightPubRelIdentifierReservedAcrossRestart(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	sub, subr := testInflightSubscriber(t, o, "inflight-pubrel", 2)

	pub, pubr := testMQTTConnect(t, &mqttConnInfo{clientID: "pub-pubrel", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pub, pubr, 2, false, false, "foo", 1, []byte("first"))

	relPI := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQoS2, []byte("first"))
	// PUBREC it, take the PUBREL, and never PUBCOMP: the exchange is now past PUBREC
	// and its window entry owns relPI.
	testMQTTSendPIPacket(mqttPacketPubRec, t, sub, relPI)
	testMQTTReadPIPacket(mqttPacketPubRel, t, subr, relPI)
	sub.Close()

	s = testInflightRestart(t, s, o)
	defer testMQTTShutdownServer(s)

	sub, subr = testInflightReconnect(t, o, "inflight-pubrel")
	defer sub.Close()

	// A brand new message on the same filter. Its identifier must not be relPI,
	// which the client is still holding for the unfinished exchange
	// ([MQTT-2.3.1-4]).
	pub2, pub2r := testMQTTConnect(t, &mqttConnInfo{clientID: "pub-pubrel-2", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub2.Close()
	testMQTTCheckConnAck(t, pub2r, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pub2, pub2r, 2, false, false, "foo", 1, []byte("second"))

	deadline := time.Now().Add(testMQTTTimeout)
	var sawPubRel, sawSecond bool
	for (!sawPubRel || !sawSecond) && time.Now().Before(deadline) {
		b, pl := testMQTTReadPacket(t, subr)
		switch b & mqttPacketMask {
		case mqttPacketPubRel:
			pi, err := subr.readUint16("packet identifier")
			if err != nil {
				t.Fatalf("read the redelivered PUBREL identifier: %v", err)
			}
			if pi != relPI {
				t.Fatalf("the redelivered PUBREL used identifier %d, want the original %d", pi, relPI)
			}
			sawPubRel = true
		case mqttPacketPub:
			_, pi, _, payload := testMQTTGetPubMsgExEx(t, nil, subr, b, pl, _EMPTY_, nil)
			if string(payload) != "second" {
				t.Fatalf("unexpected payload %q", payload)
			}
			if pi == relPI {
				t.Fatalf("a NEW delivery was allocated packet identifier %d, which an unreplayed PUBREL still owns", pi)
			}
			sawSecond = true
		default:
			t.Fatalf("unexpected packet type %x", b&mqttPacketMask)
		}
	}
	if !sawPubRel || !sawSecond {
		t.Fatalf("timed out (pubrel=%v second=%v)", sawPubRel, sawSecond)
	}
}

// A register that outlived its exchange (the delete was lost) must not survive the
// next resume, and must not leave a phantom in-flight delivery behind.
//
// The phantom is the real damage, and it is what this test asserts. A completed
// exchange cannot be RE-DELIVERED whatever the register says, because the source
// message was acked and $MQTT_msgs is interest-retained, so it is simply gone; what a
// retained register would cost instead is a permanently reserved packet identifier
// and a permanently consumed Receive Maximum slot, for the life of the session. The
// second half is observable on the wire: with a Receive Maximum of 1, one leaked slot
// stops the session receiving anything at all.
//
// Mutation check: remove the source-completeness classification from
// recoverInflightRegisters (trust the register alone) and the follow-up message never
// arrives, because the phantom holds the session's only in-flight slot.
func TestMQTTInflightStaleRegisterLeavesNoPhantomSlot(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// Receive Maximum 1 makes a leaked in-flight slot fatal to the session, and a
	// Session Expiry Interval is what keeps a v5 session alive across the restart.
	props := append(mqttV5ConnPropsReceiveMax(1), mqttV5ConnPropsSessionExpiry(3600)...)
	ci := &mqttV5ConnInfo{clientID: "inflight-complete", props: props}
	sub, subr := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, subr)
	// A shared QoS 1 delivery is the one with a register over its source.
	testMQTTSubV5(t, sub, subr, 1, []mqttV5SubFilter{{topic: "$share/g/foo", opts: 1}})

	// Suppress every register delete, so the register outlives the exchange exactly
	// as a lost delete would leave it.
	asm := testMQTTGetAccountSessionManager(t, s, "inflight-complete")
	asm.mu.Lock()
	asm.testInflightDelete = func(uint64) error { return nil }
	asm.mu.Unlock()

	pub, pubr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "pub-complete", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTReadConnAckV5(t, pubr)
	testMQTTPubV5Props(t, pub, pubr, 1, false, 1, "foo", []byte("first"), nil)

	_, pi := testMQTTReadPublishV5(t, subr, "foo", []byte("first"))
	// Complete the exchange in full.
	testMQTTSendPIPacket(mqttPacketPubAck, t, sub, pi)
	testMQTTFlush(t, sub, nil, subr)

	// The register really did survive, or the test proves nothing below.
	asm.mu.RLock()
	sess := asm.sessions["inflight-complete"]
	asm.mu.RUnlock()
	if sess == nil {
		t.Fatalf("no resident session for the subscriber")
	}
	sess.mu.Lock()
	idHash, gen := sess.idHash, sess.gen
	sess.mu.Unlock()
	if _, err := asm.jsa.loadNextMsgFromSeq(mqttSessStreamName,
		mqttInflightWalkFilter(idHash, gen), 1); err != nil {
		t.Fatalf("the suppressed delete should have left a stale register behind: %v", err)
	}
	sub.Close()

	s = testInflightRestart(t, s, o)
	defer testMQTTShutdownServer(s)

	sub, subr = testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	defer sub.Close()
	if present, _, _ := testMQTTReadConnAckV5(t, subr); !present {
		t.Fatalf("the session must be resumed")
	}

	// Nothing is owed from the completed exchange, and the session's single in-flight
	// slot is free: a fresh message gets through. The publisher reconnects, since its
	// connection did not survive the restart.
	pub.Close()
	pub, pubr = testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "pub-complete-2", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTReadConnAckV5(t, pubr)
	testMQTTPubV5Props(t, pub, pubr, 1, false, 1, "foo", []byte("second"), nil)
	_, got := testMQTTReadPublishV5(t, subr, "foo", []byte("second"))
	testMQTTSendPIPacket(mqttPacketPubAck, t, sub, got)
	testMQTTFlush(t, sub, nil, subr)

	// And the stale register is gone rather than accumulating.
	testInflightWaitNoRegisters(t, testMQTTGetAccountSessionManager(t, s, "inflight-complete"), idHash, gen)
}

// A QoS 2 source acknowledgement that cannot be CONFIRMED must not produce a second
// PUBLISH for the same message.
//
// The acknowledgement goes out when the client's PUBCOMP ends the exchange. If it is lost
// the source may still be pending, so JetStream re-offers it; were the exchange forgotten,
// that re-offer would be allocated a fresh identifier and re-send a payload the client has
// completed. So the window keeps the exchange, in memory and stored, until its source is
// settled, and declines the re-offer.
func TestMQTTInflightUnprovenSourceAckSendsNoSecondPublish(t *testing.T) {
	// NOT parallel: the acknowledgement hook is process-global.
	o := testMQTTDefaultOptions()
	// The DEFAULT AckWait, deliberately long: no re-offer and no repeated PUBREL arrives
	// while the states below are read. The re-offer after a restart is
	// TestMQTTInflightRetiredSourceSurvivesRestart's.
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	sub, subr := testInflightSubscriber(t, o, "inflight-unproven", 2)
	defer sub.Close()
	sess := testInflightSession(t, s, "inflight-unproven")
	confirms, restore := testInflightLoseSourceAcks(sess, nil)
	defer restore()

	pub, pubr := testMQTTConnect(t, &mqttConnInfo{clientID: "pub-unproven", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pub, pubr, 2, false, false, "foo", 1, []byte("payload"))

	pi := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQoS2, []byte("payload"))
	testMQTTSendPIPacket(mqttPacketPubRec, t, sub, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, subr, pi)

	// What the exchange at pi owes the client, and the source it names.
	owes := func() (key mqttDeferredKey, pubRels int, completed bool) {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		e := sess.win.t.byPI[pi]
		if e == nil {
			t.Fatalf("the window holds nothing at identifier %d: a re-offer of its source would be sent "+
				"again under another identifier", pi)
		}
		return e.key(), e.pubrels + e.debt, e.completed
	}
	key, pubRels, completed := owes()
	if pubRels == 0 || completed {
		t.Fatalf("identifier %d must still owe a PUBREL", pi)
	}

	// The exchange completes under its original identifier...
	testMQTTSendPIPacket(mqttPacketPubComp, t, sub, pi)
	testMQTTFlush(t, sub, nil, subr)
	checkFor(t, 5*time.Second, 20*time.Millisecond, func() error {
		if confirms.Load() == 0 {
			return fmt.Errorf("the confirmed source acknowledgement was never attempted")
		}
		return nil
	})

	// ...and the source stays the window's ACROSS the PUBCOMP, so its re-offer is declined.
	if _, pubRels, completed = owes(); pubRels != 0 || !completed {
		t.Fatalf("PUBCOMP must clear the pending PUBREL for identifier %d (%d owed)", pi, pubRels)
	}
	sess.mu.Lock()
	owned, acknowledge := sess.offerToWindowLocked(key.jsDur, key.sseq, testInflightAckSubject(key.jsDur, key.sseq, 2), nil)
	sess.mu.Unlock()
	if !owned || acknowledge {
		t.Fatalf("a re-offer of the completed exchange's source: owned %v, acknowledged as over %v; want it declined", owned, acknowledge)
	}

	// And the durable half is the stored window, which carries it across a restart.
	if w := testStoredWindow(t, sess); len(w.E) != 1 || w.E[0].P != pi || w.E[0].S != mqttQoS2WinReleased ||
		w.E[0].U != key.jsDur || w.E[0].Q != key.sseq {
		t.Fatalf("the stored window must name the exchange past PUBREC, got %+v", w.E)
	}
}

// A completed exchange whose source was never acknowledged keeps that source ACROSS A
// RESTART: the completed payload is never re-sent, and the source is settled on the new broker.
//
// This is the case a memory-only record loses: without the stored window entry the resume
// would be offered a source it knows nothing of and would re-send a payload the client has
// already completed. The entry says the exchange is past PUBREC and not that its PUBCOMP
// came, so the new broker sends the PUBREL once more ([MQTT-4.4.0-1]), and only that.
func TestMQTTInflightRetiredSourceSurvivesRestart(t *testing.T) {
	// NOT parallel: the acknowledgement hook is process-global.
	o := testMQTTDefaultOptions()
	// Long enough that no repeated PUBREL reaches the client before its PUBCOMP under suite load.
	o.MQTT.AckWait = 3 * time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	sub, subr := testInflightSubscriber(t, o, "inflight-retired-restart", 2)
	sess := testInflightSession(t, s, "inflight-retired-restart")
	_, restore := testInflightLoseSourceAcks(sess, nil)
	defer restore()

	pub, pubr := testMQTTConnect(t, &mqttConnInfo{clientID: "pub-retired-restart", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pub, pubr, 2, false, false, "foo", 1, []byte("payload"))

	// Complete the exchange in full, with the source acknowledgement unproven.
	pi := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQoS2, []byte("payload"))
	testMQTTSendPIPacket(mqttPacketPubRec, t, sub, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, subr, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, sub, pi)
	testMQTTFlush(t, sub, nil, subr)

	// The entry must be durable, or the restart below proves nothing.
	if w := testStoredWindow(t, sess); len(w.E) != 1 || w.E[0].P != pi || w.E[0].S != mqttQoS2WinReleased {
		t.Fatalf("the stored window must name the exchange past PUBREC before the restart, got %+v", w.E)
	}
	sub.Close()

	s = testInflightRestart(t, s, o)
	defer testMQTTShutdownServer(s)
	restore()

	sub, subr = testInflightReconnect(t, o, "inflight-retired-restart")
	defer sub.Close()
	testMQTTReadPIPacket(mqttPacketPubRel, t, subr, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, sub, pi)

	// The source is still unacknowledged, so the new broker is offered it. It must
	// discard and settle it, never deliver it: the client completed this exchange.
	testMQTTExpectNothingFor(t, subr, 3*o.MQTT.AckWait)

	// And the exchange is gone, because the source has been settled.
	testInflightWaitWindowEmpty(t, testInflightSession(t, s, "inflight-retired-restart"))
}

// An acknowledgement that LANDED but could not be confirmed leaves nothing behind.
//
// This is the likeliest shape of an unproven acknowledgement, and treating it as "may
// still be re-offered" forever is what would make exchanges accumulate: nothing would ever
// re-offer that source, so nothing would ever settle it, and every later resume would
// restore its entry. The window acknowledges it again by itself, without an offer, and settles
// it on that one's confirmation and the consumer's floor ("The QoS 2 window", "A source is
// settled"); until then the entry stands.
//
// "Landed" is ESTABLISHED, not hoped for: the hook sends the acknowledgement itself and
// loses only its confirmation.
func TestMQTTInflightLandedButUnconfirmedAckLeavesNothing(t *testing.T) {
	// NOT parallel: the acknowledgement hook is process-global.
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	sub, subr := testInflightSubscriber(t, o, "inflight-ambiguous", 2)
	defer sub.Close()
	sess := testInflightSession(t, s, "inflight-ambiguous")
	var landingErr atomic.Pointer[error]
	// The acknowledgement LANDS; only its confirmation is lost. That is the ambiguity.
	lost, restore := testInflightLoseSourceAcks(sess, func(reply string) {
		if err := s.nrc.Publish(reply, nil); err != nil {
			landingErr.Store(&err)
		}
	})
	defer restore()

	pub, pubr := testMQTTConnect(t, &mqttConnInfo{clientID: "pub-ambiguous", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pub, pubr, 2, false, false, "foo", 1, []byte("payload"))

	pi := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQoS2, []byte("payload"))
	testMQTTSendPIPacket(mqttPacketPubRec, t, sub, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, subr, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, sub, pi)
	testMQTTFlush(t, sub, nil, subr)
	checkFor(t, 5*time.Second, 10*time.Millisecond, func() error {
		if lost.Load() == 0 {
			return errors.New("the PUBCOMP has not reached the source acknowledgement")
		}
		return nil
	})
	if p := landingErr.Load(); p != nil {
		t.Fatalf("fixture: the acknowledgement must really land before its confirmation is lost: %v", *p)
	}
	dur := testOnlyConsumerDurable(t, sess)
	checkFor(t, 5*time.Second, 10*time.Millisecond, func() error {
		if ci, err := sess.jsa.lookupConsumer(mqttStreamName, dur); err != nil || ci.NumAckPending != 0 || ci.NumPending != 0 {
			return fmt.Errorf("fixture: the consumer has not taken the acknowledgement: %+v, %v", ci, err)
		}
		return nil
	})
	if got := testWindowState(sess, pi); got != mqttQoS2WinReleased {
		t.Fatalf("the exchange stands at %q while no acknowledgement of its source was confirmed, want r", got)
	}
	restore()

	// The entry goes, in memory and stored: either would otherwise persist for the life of the
	// session and be restored by every resume. Nothing offers the source again.
	testInflightWaitWindowEmpty(t, sess)
}

// A DRAINED QoS 2 exchange leaves nothing behind when it completes: no entry of the QoS 2
// window outlives the drain's consumer.
//
// Left behind, the entry would be restored by the next resume and keep its identifier and
// its unit, since nothing re-offers the source of a deleted consumer. Under a Receive
// Maximum of 1 that stops the session receiving anything at all, which is what this test
// measures.
func TestMQTTInflightDrainedQoS2LeavesNoExchangeBehind(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// Receive Maximum 1 makes a leaked in-flight slot fatal, and a Session Expiry keeps
	// the session across the restart.
	props := append(mqttV5ConnPropsReceiveMax(1), mqttV5ConnPropsSessionExpiry(3600)...)
	ci := &mqttV5ConnInfo{clientID: "inflight-drained", props: props}
	sub, subr := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, subr)
	testMQTTSubV5(t, sub, subr, 1, []mqttV5SubFilter{{topic: "foo", opts: 2}})

	pub, pubr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "pub-drained", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTReadConnAckV5(t, pubr)
	testMQTTPubV5Props(t, pub, pubr, 2, false, 1, "foo", []byte("first"), nil)

	// Take the PUBLISH, then UNSUBSCRIBE: the started delivery converts the consumer into
	// a drain ([MQTT-3.10.4-3]).
	_, pi := testMQTTReadPublishV5(t, subr, "foo", []byte("first"))
	testMQTTUnsubV5(t, sub, subr, 2, []string{"foo"})
	sess := testInflightSession(t, s, "inflight-drained")
	if got := testWindowState(sess, pi); got != mqttQoS2WinPublish {
		t.Fatalf("fixture: the started exchange stands at %q in the window, want %q", got, mqttQoS2WinPublish)
	}

	// Complete the exchange from the drain.
	testMQTTSendPIPacket(mqttPacketPubRec, t, sub, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, subr, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, sub, pi)
	testInflightWaitWindowEmpty(t, sess)
	sub.Close()

	s = testInflightRestart(t, s, o)
	defer testMQTTShutdownServer(s)

	sub, subr = testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	defer sub.Close()
	if present, _, _ := testMQTTReadConnAckV5(t, subr); !present {
		t.Fatalf("the session must be resumed")
	}
	// Nothing was left reserving the session's only in-flight slot, so a fresh
	// subscription delivers.
	testMQTTSubV5(t, sub, subr, 1, []mqttV5SubFilter{{topic: "foo", opts: 2}})

	pub.Close()
	pub, pubr = testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "pub-drained-2", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTReadConnAckV5(t, pubr)
	testMQTTPubV5Props(t, pub, pubr, 2, false, 1, "foo", []byte("second"), nil)

	_, got := testMQTTReadPublishV5(t, subr, "foo", []byte("second"))
	testMQTTSendPIPacket(mqttPacketPubRec, t, sub, got)
	testMQTTReadPIPacket(mqttPacketPubRel, t, subr, got)
	testMQTTSendPIPacket(mqttPacketPubComp, t, sub, got)
	testMQTTFlush(t, sub, nil, subr)
}

// TestMQTTInflightRetainedSendIsRegistered REPLACES TestMQTTInflightRetainedSendNotRegistered by
// name, with its assertion reversed (issue #107 7c): a retained QoS 1 send is no longer an unregistered
// write from the live retained slot. Its delivery stands as a register-backed exchange — the
// retained register (payload arm, no source coordinates), the exchange at Publish, and a READY copy
// naming that exchange as admitted — before and while the PUBLISH is unacknowledged. The PI and
// frame assertions are kept.
func TestMQTTInflightRetainedSendIsRegistered(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	pub, pubr := testMQTTConnect(t, &mqttConnInfo{clientID: "pub-retained", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pub, pubr, 1, false, true, "foo", 1, []byte("retained"))
	testMQTTFlush(t, pub, nil, pubr)

	// Subscribed without the helper's trailing flush: the retained delivery is the
	// next packet on the wire, and it is deliberately left unacknowledged.
	sub, subr := testMQTTConnect(t, &mqttConnInfo{clientID: "inflight-retained", cleanSess: false},
		o.MQTT.Host, o.MQTT.Port)
	defer sub.Close()
	testMQTTCheckConnAck(t, subr, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, sub, subr, []*mqttFilter{{filter: "foo", qos: 1}}, []byte{1})
	pi := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQos1|mqttPubFlagRetain, []byte("retained"))
	if pi == 0 {
		t.Fatalf("a QoS 1 retained delivery must carry a packet identifier")
	}

	asm := testMQTTGetAccountSessionManager(t, s, "inflight-retained")
	asm.mu.RLock()
	sess := asm.sessions["inflight-retained"]
	epoch := asm.sessStreamEpoch
	asm.mu.RUnlock()
	if sess == nil {
		t.Fatalf("no resident session for the subscriber")
	}
	sess.mu.Lock()
	idHash, gen := sess.idHash, sess.gen
	sess.mu.Unlock()

	reg, smsg, err := asm.loadInflightRecord(mqttInflightSubject(idHash, gen, pi))
	if err != nil || smsg == nil || reg == nil {
		t.Fatalf("a retained send must stand as a register (%v)", err)
	}
	if !reg.retainedSource() || reg.Dur != _EMPTY_ || reg.Seq != 0 || reg.QoS != 1 {
		t.Fatalf("the retained register is %+v, want the retained arm at QoS 1 with no source coordinates", reg)
	}
	x, _, xerr := asm.jsa.loadOutboundExchange("inflight-retained", epoch, gen, reg.Lin)
	if xerr != nil || x == nil || x.Phase != mqttExchangePublish || x.PI != pi {
		t.Fatalf("the retained exchange is %+v (%v), want Publish under identifier %d", x, xerr, pi)
	}
	m, _, merr := asm.jsa.loadRetainedManifest("inflight-retained", epoch, gen, reg.Payload)
	if merr != nil || m.State != mqttManifestReady || m.Admitted != reg.Lin || m.Topic != "foo" {
		t.Fatalf("the retained copy is %+v (%v), want READY admitted to %q", m, merr, reg.Lin)
	}
}

// A reconnect's ACCEPT SAVE both carries an inherited void-register verdict and CREDITS it.
//
// This is the rebind strand of the deferred-close work, end to end through a real CONNECT. The
// surviving close before it gives up its SHARED group delivery and stages a verdict it cannot
// persist — both register-stream rungs and the session store are failing — so the session is
// left with an unsaved revision and a reservation parked on the identifier, and no handoff can
// have written it because every attempt the close made failed too. The next CONNECT is then the
// first landed write, and it is not a verdict path at all: it inherits the nonce in the record
// it marshals. If crediting lived only in the paths that set out to persist a verdict, the fact
// would be durable while the identifier and its Receive Maximum slot stayed reserved in memory
// for the life of the session.
//
// SINCE issue #103 the verdict has to come from a PROVEN-UNSENT delivery, and the fixture says so
// positively. The real group delivery below is TRANSMITTED — the client received it — so the
// close reserves its identifier and stages NO verdict for it, which this test now asserts
// rather than assuming the old behaviour. A second entry is injected for the credit subject:
// a confirmed register whose PUBLISH has not been sent, its durable pair still holding the
// unsent marker, which is the population a teardown may legitimately give up. Both halves are
// asserted, so neither the inversion nor the credit can pass on the other's account.
//
// Mutation checks: drop the marshal-revision credit in saveWithDetail's success arm and the
// credit assertion fails; skip the shared purge at the close and nothing is staged to inherit;
// remove the void staging's proven-unsent gate and the transmitted delivery's no-verdict
// assertion fails.
func TestMQTTInflightReconnectAcceptSaveCreditsInheritedVerdict(t *testing.T) {
	o := testMQTTDefaultOptionsV5()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const clientID = "inflight-inherit-credit"
	// A Session Expiry Interval is what makes the close a SURVIVING one, which is the close
	// that purges its shared pending deliveries.
	props := mqttV5ConnPropsSessionExpiry(3600)
	sub, subr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: clientID, props: props}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, subr)
	testMQTTSubV5(t, sub, subr, 1, []mqttV5SubFilter{{topic: "$share/g/foo", opts: 1}})

	pub, pubr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "pub-inherit", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTReadConnAckV5(t, pubr)

	// One group delivery in flight, never acknowledged: that is the register the close gives
	// up, freeing its identifier without acking.
	testMQTTPubV5Props(t, pub, pubr, 1, false, 1, "foo", []byte("payload"), nil)
	testMQTTReadPublishV5(t, subr, "foo", []byte("payload"))

	asm := testMQTTGetAccountSessionManager(t, s, clientID)
	asm.mu.RLock()
	sess := asm.sessions[clientID]
	asm.mu.RUnlock()
	if sess == nil {
		t.Fatal("the subscriber's session must be resident")
	}

	// The delivery above is TRANSMITTED, so since issue #103 the close stages no verdict for it and
	// keeps its identifier reserved. Capture its identity now, to assert exactly that below.
	// Then inject the PROVEN-UNSENT entry the credit subject needs, on the SAME group durable
	// so the same purge reaches it: a confirmed register whose PUBLISH has not gone out, which
	// is the shape admission leaves before the first send (its marker sequence is
	// what says the unsent marker is still there).
	const unsentPI = uint16(0xF01)
	var sentNonce, groupDur string
	sess.mu.Lock()
	for dur, seqPis := range sess.cpending {
		groupDur = dur
		for _, pi := range seqPis {
			if ack := sess.pendingPublish[pi]; ack != nil {
				sentNonce = ack.regNonce
			}
		}
	}
	if groupDur != _EMPTY_ {
		sess.cpending[groupDur][0xF0100] = unsentPI
		sess.pendingPublish[unsentPI] = &mqttPending{
			jsDur: groupDur, sseq: 0xF0100, jsAckSubject: "ack.unsent",
			regNonce: mqttNewInflightNonce(), regSeq: 4241, markerSeq: 4242,
		}
	}
	unsentNonce := _EMPTY_
	if ack := sess.pendingPublish[unsentPI]; ack != nil {
		unsentNonce = ack.regNonce
	}
	sess.mu.Unlock()
	if groupDur == _EMPTY_ || sentNonce == _EMPTY_ || unsentNonce == _EMPTY_ {
		t.Fatalf("the fixture must hold one transmitted and one proven-unsent delivery on the group durable, got dur=%q sent=%q unsent=%q",
			groupDur, sentNonce, unsentNonce)
	}

	// Both register-stream rungs fail, so the close's cleanup has only the session record
	// left; and the record store fails DEFINITELY, so it cannot get there either. What
	// remains is a staged verdict with an unsaved revision.
	asm.mu.Lock()
	asm.testInflightDelete = func(uint64) error { return errors.New("test: register delete unavailable") }
	asm.testInflightStore = func(string, uint64, *mqttInflightRecord) (uint64, error) {
		return 0, errors.New("test: register store unavailable")
	}
	asm.testInflightLoad = func(string) (*mqttInflightRecord, *StoredMsg, error) {
		return nil, nil, errors.New("test: register store unavailable")
	}
	asm.mu.Unlock()
	// The record store fails for as long as the session is UNBOUND, which is what makes the
	// attribution positive: every write the close makes — its disconnect save, the purge's
	// fallback, the gate-release handoff — is refused, so the FIRST landed write on this
	// session can only be the reconnect's accept save (CONNECT binds before it saves).
	restoreSave := setMQTTTestSessSaveHook(func(cur *mqttSession) error {
		if cur != sess {
			return nil
		}
		cur.mu.Lock()
		unbound := cur.c == nil
		cur.mu.Unlock()
		if unbound {
			return errors.New("test: the session store is unavailable while unbound")
		}
		return nil
	})
	defer restoreSave()
	landed := 0
	// The record AS THE ACCEPT SAVE LEFT IT, captured the moment that write lands.
	//
	// It has to be captured rather than loaded afterwards. A resumed SHARED membership is
	// arbitrated by a further record write before the CONNACK (issue #79), and `$MQTT_sess`
	// keeps one message per subject — so that second write DELETES the accept save's
	// record, and "load the record after the reconnect" cannot see it at all. Between the
	// two writes is the only moment it exists, which is exactly where this hook runs.
	var acceptRecord *mqttPersistedSession
	restoreCount := setMQTTTestSessStoreResultHook(func(cur *mqttSession, resp *JSPubAckResponse, err error) (*JSPubAckResponse, error) {
		if cur == sess && err == nil {
			landed++
			if acceptRecord == nil {
				if got, _, lerr := asm.loadFenceSession(sess.idHash); lerr == nil && got != nil {
					acceptRecord = got
				}
			}
		}
		return resp, err
	})
	defer restoreCount()

	sub.Close()
	checkFor(t, 5*time.Second, 20*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if sess.c != nil {
			return fmt.Errorf("the close has not detached the session yet")
		}
		if sess.voidedRegsRev <= sess.voidedRegsSavedRev {
			return fmt.Errorf("no unsaved void-register revision staged")
		}
		return nil
	})

	sess.mu.Lock()
	rev := sess.voidedRegsRev
	nonces := mqttSortedNonces(sess.voidedRegNonces)
	sess.mu.Unlock()
	if len(nonces) == 0 {
		t.Fatal("the close must have staged at least one void-register verdict")
	}
	// The two halves, asserted separately. The proven-unsent delivery's verdict is what the
	// credit machinery below inherits; the TRANSMITTED delivery must have none, because a
	// teardown never establishes that the client completed and recovery reads a verdict as
	// licence to free the identifier (issue #103).
	sess.mu.Lock()
	_, sentVerdicted := sess.voidedRegNonces[sentNonce]
	_, unsentVerdicted := sess.voidedRegNonces[unsentNonce]
	_, sentStillReserved := sess.pendingPublish[1]
	sess.mu.Unlock()
	if !unsentVerdicted {
		t.Fatalf("the proven-unsent delivery's verdict must be staged, so there is something to inherit; got %v", nonces)
	}
	if sentVerdicted {
		t.Fatalf("no never-transmitted verdict may name the TRANSMITTED delivery %q: the client received it", sentNonce)
	}
	if !sentStillReserved {
		t.Fatal("the transmitted delivery's identifier must stay reserved across the surviving close")
	}

	// Nothing landed during the whole close, so nothing there can have credited.
	if landed != 0 {
		t.Fatalf("no close-path write may have landed, got %d", landed)
	}

	// The register store recovers so the resume can run; the record store stays refused
	// until the reconnect BINDS, so the accept save is the first landed write.
	asm.mu.Lock()
	asm.testInflightDelete, asm.testInflightStore, asm.testInflightLoad = nil, nil, nil
	asm.mu.Unlock()

	sub2, sub2r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: clientID, props: props}, o.MQTT.Host, o.MQTT.Port)
	defer sub2.Close()
	testMQTTReadConnAckV5(t, sub2r)

	if landed == 0 {
		t.Fatal("the reconnect's accept save must have landed")
	}

	// The record IT wrote carries the inherited verdict.
	ps := acceptRecord
	if ps == nil {
		t.Fatal("the accept save's own record was never captured, so what it carried is unknown")
	}
	for _, n := range nonces {
		found := false
		for _, got := range ps.VoidedRegs {
			if got == n {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("the accept save must carry the inherited verdict %q, got %v", n, ps.VoidedRegs)
		}
	}
	// ...and it credited what it marshalled, releasing the reservation that was waiting on
	// exactly that proof.
	asm.mu.RLock()
	cur := asm.sessions[clientID]
	asm.mu.RUnlock()
	if cur == nil {
		t.Fatal("the resumed session must be resident")
	}
	checkFor(t, 5*time.Second, 20*time.Millisecond, func() error {
		cur.mu.Lock()
		defer cur.mu.Unlock()
		if cur.voidedRegsSavedRev < rev {
			return fmt.Errorf("the accept save did not credit the revision it marshalled: rev=%d saved=%d",
				rev, cur.voidedRegsSavedRev)
		}
		if len(cur.settledVoidReservations) != 0 {
			return fmt.Errorf("%d reservation(s) still parked on a proven verdict", len(cur.settledVoidReservations))
		}
		return nil
	})
}

// TestMQTTQoS2ExchangeRecoversFromForeignCustodyOnTheWire: a slot past PUBREC that carries another
// incarnation's claim still gets the client its PUBREL. A predecessor's drain leaves that shape: it
// clears the action fields and leaves its claim behind. With Receive Maximum 1 an exchange refused over
// it stalls the session completely.
//
// The exchange is a shared QoS 2 delivery, whose slot and message are stored with the session. The
// foreign claim is INSTALLED on the slot rather than produced by a real takeover, which would exercise
// the takeover machinery instead. Everything after that is real: the client's duplicate PUBREC requests
// the PUBREL ([MQTT-4.3.3]), which arrives on the unchanged connection, the client completes the exchange
// with PUBCOMP, and the identifier's Receive Maximum slot is released for the next message. The request
// is what drives it: this MQTT 5.0 connection already holds the PUBREL, so it is not resent unasked
// ([MQTT-4.4.0-1]).
//
// Mutation check: claim equality added to the PUBREL's acquisition -> the read below times out.
func TestMQTTQoS2ExchangeRecoversFromForeignCustodyOnTheWire(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// Receive Maximum 1: one stalled exchange stops the session receiving anything, so
	// the follow-up message at the end is a real liveness assertion rather than a nicety.
	props := append(mqttV5ConnPropsReceiveMax(1), mqttV5ConnPropsSessionExpiry(3600)...)
	ci := &mqttV5ConnInfo{clientID: "f092-foreign-custody-wire", props: props}
	sub, subr := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	defer sub.Close()
	testMQTTReadConnAckV5(t, subr)
	testMQTTSubV5(t, sub, subr, 1, []mqttV5SubFilter{{topic: "$share/g/foo", opts: 2}})
	testMQTTFlush(t, sub, nil, subr)

	pub, pubr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "f092-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTReadConnAckV5(t, pubr)

	// Take the exchange past PUBREC, where its slot names a stored PUBREL.
	testMQTTPubV5Props(t, pub, pubr, 2, false, 1, "foo", []byte("stalled"), nil)
	_, pi := testMQTTReadPublishV5(t, subr, "foo", []byte("stalled"))
	testMQTTSendPIPacket(mqttPacketPubRec, t, sub, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, subr, pi)

	asm := testMQTTGetAccountSessionManager(t, s, "f092-foreign-custody-wire")
	asm.mu.RLock()
	sess := asm.sessions["f092-foreign-custody-wire"]
	asm.mu.RUnlock()
	if sess == nil {
		t.Fatal("no resident session for the subscriber")
	}
	sess.mu.Lock()
	idHash, gen, ourClaim := sess.idHash, sess.gen, sess.regClaim
	sess.mu.Unlock()
	subject := mqttInflightSubject(idHash, gen, pi)

	// INSTALL THE STALL: the slot keeps its exchange identity and its canonical PUBREL,
	// and only its custody becomes another incarnation's — with a strictly older
	// acceptance sequence, which is what a predecessor's claim carries.
	// WAIT FOR THE ACTION TO DRAIN FIRST. Immediately after the PUBREL write the slot still
	// holds its action, and that is not the state this test is about: the stall appears only
	// once the holder's action has drained and left its claim behind.
	var rec *mqttInflightRecord
	var smsg *StoredMsg
	checkFor(t, 2*time.Second, 20*time.Millisecond, func() error {
		var lerr error
		rec, smsg, lerr = asm.jsa.loadInflightRecord(subject)
		switch {
		case lerr != nil:
			return fmt.Errorf("loading the owner slot for identifier %d: %w", pi, lerr)
		case rec == nil || smsg == nil:
			return fmt.Errorf("no owner slot for identifier %d", pi)
		case rec.ActionToken != _EMPTY_:
			return fmt.Errorf("the holder's action has not drained yet (state %q)", rec.State)
		}
		return nil
	})
	if rec.Claim != ourClaim {
		t.Fatalf("the slot is not under this incarnation's custody to begin with (%+v)", rec)
	}

	stalled := *rec
	stalled.Claim = mqttNewInflightNonce()
	if stalled.ClaimSeq > 0 {
		stalled.ClaimSeq--
	}
	if _, err := asm.jsa.storeInflightCAS(subject, smsg.Sequence, &stalled); err != nil {
		t.Fatalf("installing the foreign-claimed slot: %v", err)
	}

	// The client has not received an answer it can act on, so it sends PUBREC again, which
	// owes it one PUBREL on this same connection.
	testMQTTSendPIPacket(mqttPacketPubRec, t, sub, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, subr, pi)

	// The durable proof: the foreign stamp DECIDES NOTHING (ownership is the connection's accepted
	// entitlement), so the exchange was served under it and nothing had to rewrite custody. The slot
	// still names this exchange, or it completed.
	checkFor(t, 2*time.Second, 20*time.Millisecond, func() error {
		cur, _, lerr := asm.jsa.loadInflightRecord(subject)
		switch {
		case lerr != nil:
			return fmt.Errorf("loading the slot: %w", lerr)
		case cur == nil:
			return nil // the exchange completed and cleaned up, which is stronger
		case cur.Nonce != stalled.Nonce:
			return fmt.Errorf("the slot names another exchange %q", cur.Nonce)
		}
		return nil
	})

	// The client completes it, and the identifier's Receive Maximum slot is released:
	// the next message arrives, which a stalled session could not deliver.
	testMQTTSendPIPacket(mqttPacketPubComp, t, sub, pi)
	testMQTTFlush(t, sub, nil, subr)

	testMQTTPubV5Props(t, pub, pubr, 2, false, 2, "foo", []byte("after"), nil)
	_, nextPI := testMQTTReadPublishV5(t, subr, "foo", []byte("after"))
	testMQTTSendPIPacket(mqttPacketPubRec, t, sub, nextPI)
	testMQTTReadPIPacket(mqttPacketPubRel, t, subr, nextPI)
	testMQTTSendPIPacket(mqttPacketPubComp, t, sub, nextPI)
	testMQTTFlush(t, sub, nil, subr)
}

// ---------------------------------------------------------------------------
// issue #76 acceptance tests: DUP is derived from the durable pair, never from the
// JetStream delivery count. Both are deterministic and not load-sensitive (N-1.3, N-1.4).
// ---------------------------------------------------------------------------

// T1 (N-1.3): an offer DECLINED before trackPublish raises the JetStream delivery count,
// yet the first client-visible PUBLISH carries DUP=0. The count is not where DUP comes
// from; a refusal before tracking writes no register and records no transmission.
//
// Mutation M1: reinstate dup from dcount > 1 and consume it at the sender — the first
// PUBLISH then arrives with DUP set.
func TestMQTTRefusalBeforeTrackingSendsFirstPublishWithoutDup(t *testing.T) {
	// NOT parallel: the pre-send hook is process-global.
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 500 * time.Millisecond
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	sub, subr := testInflightSubscriber(t, o, "inflight-t1", 1)
	defer sub.Close()

	// Decline the first two offers of this delivery before trackPublish — the shape of a
	// pre-tracking refusal — so AckWait re-offers it with a rising delivery count. The
	// admitting offer positively carries dcount > 1.
	// Admission is keyed on the delivery COUNT, not a call counter: silent drops are
	// re-offered by AckWait with a rising count, and keying on it directly makes the
	// admitted delivery's dcount deterministic rather than racing overlapping attempts.
	var admittedDcount uint64
	restore := setMQTTTestInflightPreSendHook(func(jsDur, reply string) bool {
		_, _, dc, _, _ := ackReplyInfo(reply)
		if dc < 3 {
			return false
		}
		admittedDcount = dc
		return true
	})
	defer restore()

	pub, pubr := testMQTTConnect(t, &mqttConnInfo{clientID: "pub-t1", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pub, pubr, 1, false, false, "foo", 1, []byte("payload"))

	// The FIRST client-visible PUBLISH: DUP=0, although the count that admitted it was > 1.
	gotPI := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQos1, []byte("payload"))
	if admittedDcount < 3 {
		t.Fatalf("the fixture must admit the delivery only after its count rose (dcount >= 3), got %d", admittedDcount)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, sub, gotPI)
	testMQTTFlush(t, sub, nil, subr)
}

// T2 (N-1.4): a broker that dies AFTER the pair is confirmed and BEFORE the socket write
// leaves the unsent marker intact, so on resume the delivery is sent under the register's own
// identifier with DUP=0: a first transmission, not a redelivery.
//
// The delivery is a shared QoS 2 one, stored with its message. A shared QoS 1 one that was never
// sent does not wait for its session: the disconnect gives it back to the group.
//
// Mutation M2: omit the marker from the batch, or M3: seed transmitted regardless of the
// marker — the redelivery then arrives with DUP set.
func TestMQTTInflightUnsentMarkerRedeliversWithoutDup(t *testing.T) {
	// NOT parallel: the marker delete hook is process-global.
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 500 * time.Millisecond
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	// The delivery under test is not identifier 1: two completed exchanges first.
	sub, subr, pub, pubr := testInflightWarmAndTarget(t, s, o, "inflight-t2", "pub-t2", 2)
	defer pub.Close()

	// The seam: EVERY send section of this delivery stops at its intent, definitely refused, so
	// nothing is recorded and no byte reaches the socket. That is the crash-between-confirm-and-send
	// window; the pair stands, and its marker records that nothing was transmitted.
	confirmed := make(chan uint16, 1)
	var once sync.Once
	restore := setMQTTTestMarkerDeleteHook(func(caller, subject string, seq uint64) error {
		if caller != mqttMarkerCallerSender {
			return nil
		}
		once.Do(func() { confirmed <- testInflightPIFromMarkerSubject(t, subject) })
		return &ApiError{Code: 400, ErrCode: uint16(JSBadRequestErr), Description: "test: refused before any mutation"}
	})

	testMQTTPublish(t, pub, pubr, 2, false, false, "foo", 1, []byte("payload"))
	var firstPI uint16
	select {
	case firstPI = <-confirmed:
	case <-time.After(5 * time.Second):
		t.Fatal("the send section never opened after the pair was confirmed")
	}
	if firstPI <= 1 {
		t.Fatalf("packet identifier %d is what a fresh allocator would produce; the test would prove nothing", firstPI)
	}
	// The client saw nothing, and the marker beside the register is still present.
	testMQTTExpectNothing(t, subr)
	sess := testInflightSession(t, s, "inflight-t2")
	sess.mu.Lock()
	idHash, gen := sess.idHash, sess.gen
	sess.mu.Unlock()
	markerSubj := mqttInflightSubject(idHash, gen, firstPI) + "." + mqttInflightMarkerSuffix
	if smsg, err := sess.jsa.loadLastMsgFor(mqttSessStreamName, markerSubj); err != nil || smsg == nil {
		t.Fatalf("the unsent marker must survive an aborted send: msg=%v err=%v", smsg, err)
	}
	// The hook is restored only once the old broker has stopped: it can open one more send section
	// after the client closed its connection, and that section would delete the marker.
	sub.Close()
	s.Shutdown()
	restore()

	s = testInflightRestart(t, s, o)
	defer testMQTTShutdownServer(s)

	since := time.Now()
	sub, subr = testInflightReconnect(t, o, "inflight-t2")
	defer sub.Close()

	// The redelivery is a FIRST transmission: the same identifier, DUP=0.
	gotPI := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQoS2, []byte("payload"))
	if gotPI != firstPI {
		t.Fatalf("the resumed delivery used packet identifier %d, want the register's %d", gotPI, firstPI)
	}
	testInflightCompletePastRetransmissions(t, sub, subr, testInflightSession(t, s, "inflight-t2"), &testRetransmitted{qos: 2, pi: gotPI, topic: "foo",
		payload: "payload", since: since, ackWait: o.MQTT.AckWait})
}

// T4 / T10: once the PUBLISH has actually been transmitted, every later delivery of that
// identifier (an in-process AckWait redelivery, then one across a restart) carries DUP=1.
//
// AckWait is a fixture BUDGET here, not a claim: the warm-up exchanges must settle before it
// elapses, or a repeated PUBLISH or PUBREL of theirs meets the reads below. Under CPU starvation a
// 500 ms budget did not hold, so it is 2 s.
func TestMQTTInflightTransmittedRedeliversWithDup(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 2 * time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	sub, subr := testInflightSubscriber(t, o, "inflight-t4", 2)

	pub, pubr := testMQTTConnect(t, &mqttConnInfo{clientID: "pub-t4", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)
	for _, payload := range []string{"one", "two"} {
		testMQTTPublish(t, pub, pubr, 2, false, false, "foo", 1, []byte(payload))
		pi := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQoS2, []byte(payload))
		testInflightCompleteQoS2(t, sub, subr, pi)
		testMQTTFlush(t, sub, nil, subr)
	}

	// Transmit and never PUBREC: the first delivery is DUP=0.
	testMQTTPublish(t, pub, pubr, 2, false, false, "foo", 1, []byte("payload"))
	firstPI := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQoS2, []byte("payload"))
	if firstPI <= 1 {
		t.Fatalf("packet identifier %d is what a fresh allocator would produce; the test would prove nothing", firstPI)
	}

	// The in-process AckWait redelivery: DUP=1, same identifier, no restart involved.
	inProc := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQoS2|mqttPubFlagDup, []byte("payload"))
	if inProc != firstPI {
		t.Fatalf("the in-process redelivery used %d, want %d", inProc, firstPI)
	}
	sub.Close()

	// And across a restart: the restored window cannot know that its PUBLISH was not sent, so the
	// redelivery is still DUP=1.
	s = testInflightRestart(t, s, o)
	defer testMQTTShutdownServer(s)
	sub, subr = testInflightReconnect(t, o, "inflight-t4")
	defer sub.Close()
	gotPI := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQoS2|mqttPubFlagDup, []byte("payload"))
	if gotPI != firstPI {
		t.Fatalf("the redelivery after a restart used %d, want %d", gotPI, firstPI)
	}
	testInflightCompleteQoS2(t, sub, subr, gotPI)
	testMQTTFlush(t, sub, nil, subr)
}

// ---------------------------------------------------------------------------
// The crash matrix around durable send intent (issue #76 redesign, contract S-5). Intent is the
// marker's CONFIRMED delete, issued after admission and before the socket write. The two
// windows it splits have different, deliberate answers on recovery: before intent the pair
// is intact and the re-offer is a first transmission (DUP=0, T2 = X1); after it the marker is
// gone and recovery cannot know whether the write happened, so it answers DUP=1 and holds
// the identifier — the conservative reading the user accepted in place of an attribution no
// protocol can make. Every fixture here runs on real persisted pairs and a real restart.
//
// Only a shared delivery has the pair. At QoS 1 its register names the source, which the group
// consumer re-offers at AckWait; at QoS 2 its message is stored with it and the session sends it alone.
// ---------------------------------------------------------------------------

// testInflightWarmAndTarget connects a subscriber to $share/g/foo at qos and a publisher, completes two
// exchanges so the delivery under test is not identifier 1, and returns everything the fixture needs.
func testInflightWarmAndTarget(t *testing.T, s *Server, o *Options, subID, pubID string, qos byte) (sub net.Conn, subr *mqttReader, pub net.Conn, pubr *mqttReader) {
	t.Helper()
	sub, subr = testMQTTConnectFor(t, "$share/g/foo", &mqttConnInfo{clientID: subID, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, subr, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, sub, subr, []*mqttFilter{{filter: "$share/g/foo", qos: qos}}, []byte{qos})
	testMQTTFlush(t, sub, nil, subr)
	pub, pubr = testMQTTConnect(t, &mqttConnInfo{clientID: pubID, cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)
	for _, payload := range []string{"one", "two"} {
		since := time.Now()
		testMQTTPublish(t, pub, pubr, qos, false, false, "foo", 1, []byte(payload))
		pi := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", qos<<1, []byte(payload))
		testInflightCompletePastRetransmissions(t, sub, subr, testInflightSession(t, s, subID), &testRetransmitted{qos: qos, pi: pi, topic: "foo",
			payload: payload, since: since, ackWait: o.MQTT.AckWait})
	}
	return sub, subr, pub, pubr
}

// testInflightSharedReconnect reattaches testInflightWarmAndTarget's subscriber, expecting Session
// Present: over MQTT 5 again, since a 3.1.1 connection is no member of the group.
func testInflightSharedReconnect(t *testing.T, o *Options, clientID string) (net.Conn, *mqttReader) {
	t.Helper()
	c, r := testMQTTConnectFor(t, "$share/g/foo", &mqttConnInfo{clientID: clientID, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, true)
	return c, r
}

// testInflightCompletePastRetransmissions answers the shared delivery x to its end, past the exact
// retransmissions of it that may still arrive, and flushes the connection.
func testInflightCompletePastRetransmissions(t *testing.T, c net.Conn, r *mqttReader, sess *mqttSession, x *testRetransmitted) {
	t.Helper()
	if x.qos == 2 {
		testFlushPastPubRelRepeats(t, c, r, testCompleteQoS2PastRetransmissions(t, c, r, sess, x))
		return
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, c, x.pi)
	checkFor(t, 5*time.Second, 2*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if ack := sess.pendingPublish[x.pi]; ack != nil || actionHeldLocked(sess.sendsInFlight[x.pi]) {
			return fmt.Errorf("the QoS 1 exchange %d has not ended after its PUBACK", x.pi)
		}
		return nil
	})
	testFlushPastRetransmissions(t, c, r, x)
}

// testInflightCompleteQoS2 answers a QoS 2 delivery to its end: PUBREC, the PUBREL, PUBCOMP.
func testInflightCompleteQoS2(t *testing.T, c net.Conn, r *mqttReader, pi uint16) {
	t.Helper()
	testMQTTSendPIPacket(mqttPacketPubRec, t, c, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, r, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, c, pi)
}

// testInflightSession returns the resident session for clientID.
func testInflightSession(t *testing.T, s *Server, clientID string) *mqttSession {
	t.Helper()
	asm := testMQTTGetAccountSessionManager(t, s, clientID)
	asm.mu.RLock()
	sess := asm.sessions[clientID]
	asm.mu.RUnlock()
	if sess == nil {
		t.Fatalf("no resident session for %q", clientID)
	}
	return sess
}

// testMQTTWaitSendSectionClosed blocks until the send section this identifier is under has
// been RELEASED, which is the only barrier that orders a reader against the delivery
// callback.
//
// Receiving the PUBLISH proves the bytes left the write path; it proves nothing about the
// section. `endPublishSend` still has to drain the durable action — a JetStream round trip —
// before `endSendWith` applies the outcome to the entry and discharges any settlement the
// acknowledgement parked. A PINGRESP flush does not order it either: that flush orders the
// MQTT read loop, and the delivery callback runs on its own goroutine.
//
// The marker is the SECTION, not the fields a caller is about to assert. `endSendWith`
// clears the hold's token, applies `onEntry` and untracks a settled entry inside one locked
// region, so a cleared token proves the outcome is already visible — while leaving every
// assertion about WHAT that outcome is to the caller. Waiting on the asserted fields
// themselves would turn a broker defect into a timeout with no state to read.
func testMQTTWaitSendSectionClosed(t *testing.T, sess *mqttSession, pi uint16) {
	t.Helper()
	if sess == nil || pi == 0 {
		t.Fatalf("no session or identifier to wait on (pi=%d)", pi)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		sess.mu.Lock()
		h := sess.sendsInFlight[pi]
		closed := h == nil || h.token == _EMPTY_
		var held, entry string
		if !closed {
			held = fmt.Sprintf("%+v", *h)
			if ack := sess.pendingPublish[pi]; ack != nil {
				entry = fmt.Sprintf("%+v", *ack)
			}
		}
		sess.mu.Unlock()
		if closed {
			return
		}
		if time.Now().After(deadline) {
			// NOT a timeout to widen. A section that never closes is a drain that never
			// landed, which is the broker holding the identifier — report the state that
			// proves it.
			t.Fatalf("the send section for packet identifier %d never closed: hold %s, entry %s", pi, held, entry)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// testInflightEntry reads the live entry for pi on the named session, under its lock.
func testInflightEntry(t *testing.T, s *Server, clientID string, pi uint16) (ack mqttPending, tracked bool) {
	t.Helper()
	asm := testMQTTGetAccountSessionManager(t, s, clientID)
	asm.mu.RLock()
	sess := asm.sessions[clientID]
	asm.mu.RUnlock()
	if sess == nil {
		t.Fatalf("no resident session for %q", clientID)
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	cur := sess.pendingPublish[pi]
	if cur == nil {
		return mqttPending{}, false
	}
	return *cur, true
}

// X2: a crash AFTER intent is confirmed and BEFORE the write. The marker is gone, so recovery
// installs the entry possibly-attempted: same identifier, DUP=1, identifier held.
// Mutation M59: record intent fire-and-forget and the restart may find the marker present;
// M61: seed DUP from the marker's presence at recovery inverted.
func TestMQTTInflightCrashAfterIntentRedeliversWithDup(t *testing.T) {
	// NOT parallel: the send-window hook is process-global.
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 500 * time.Millisecond
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	sub, subr, pub, pubr := testInflightWarmAndTarget(t, s, o, "inflight-x2", "pub-x2", 1)
	defer pub.Close()

	// Abort EVERY section for this delivery at the INTENT window — intent has been
	// confirmed, nothing has been written — until restore().
	intentSeen := make(chan uint16, 1)
	var once sync.Once
	restore := setMQTTTestMarkerSendWindowHook(func(sess *mqttSession, pi uint16, window string) bool {
		if window != mqttMarkerSendIntent {
			return true
		}
		once.Do(func() { intentSeen <- pi })
		return false
	})

	testMQTTPublish(t, pub, pubr, 1, false, false, "foo", 1, []byte("payload"))
	var firstPI uint16
	select {
	case firstPI = <-intentSeen:
	case <-time.After(5 * time.Second):
		t.Fatal("the section never reached the intent window")
	}
	if firstPI <= 1 {
		t.Fatalf("packet identifier %d is what a fresh allocator would produce", firstPI)
	}
	testMQTTExpectNothing(t, subr)
	// Intent LANDED before the abort: the marker is gone durably, the entry is retained.
	asm := testMQTTGetAccountSessionManager(t, s, "inflight-x2")
	asm.mu.RLock()
	sess := asm.sessions["inflight-x2"]
	asm.mu.RUnlock()
	sess.mu.Lock()
	idHash, gen := sess.idHash, sess.gen
	sess.mu.Unlock()
	markerSubj := mqttInflightSubject(idHash, gen, firstPI) + "." + mqttInflightMarkerSuffix
	if smsg, err := asm.jsa.loadLastMsgFor(mqttSessStreamName, markerSubj); err == nil && smsg != nil {
		t.Fatalf("the intent delete must have landed before the write window: marker still at %d", smsg.Sequence)
	}
	// The window hook fires INSIDE the section; the outcome it produces is applied by
	// endSendWith when that section closes, so the entry is read after the section, never
	// after the signal.
	testMQTTWaitSendSectionClosed(t, sess, firstPI)
	if cur, tracked := testInflightEntry(t, s, "inflight-x2", firstPI); !tracked || !cur.transmitted || cur.markerSeq != 0 {
		t.Fatalf("after confirmed intent the live entry is possibly-attempted and retained, got tracked=%v %+v", tracked, cur)
	}
	sub.Close()
	restore()

	s = testInflightRestart(t, s, o)
	defer testMQTTShutdownServer(s)
	since := time.Now()
	sub, subr = testInflightSharedReconnect(t, o, "inflight-x2")
	defer sub.Close()

	// Recovery cannot tell this from a write that happened: DUP=1, the SAME identifier.
	gotPI := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQos1|mqttPubFlagDup, []byte("payload"))
	if gotPI != firstPI {
		t.Fatalf("the resumed delivery used packet identifier %d, want the held %d", gotPI, firstPI)
	}
	testInflightCompletePastRetransmissions(t, sub, subr, testInflightSession(t, s, "inflight-x2"), &testRetransmitted{qos: 1, pi: gotPI, topic: "foo",
		payload: "payload", since: since, ackWait: o.MQTT.AckWait})
}

// X2b: the intent delete's response is lost but the delete itself NEVER landed, then a crash.
// The pair is intact, so recovery answers proven-unsent: same identifier, DUP=0. Together
// with X2 this pins that recovery reads the DURABLE state and nothing else.
func TestMQTTInflightCrashDuringUnlandedIntentRedeliversWithoutDup(t *testing.T) {
	// NOT parallel: the marker delete hook is process-global.
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 500 * time.Millisecond
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	sub, subr, pub, pubr := testInflightWarmAndTarget(t, s, o, "inflight-x2b", "pub-x2b", 2)
	defer pub.Close()

	// Every SENDER delete answers ambiguously and is never forwarded to the stream.
	attempted := make(chan uint16, 8)
	restore := setMQTTTestMarkerDeleteHook(func(caller, subject string, seq uint64) error {
		if caller != mqttMarkerCallerSender {
			return nil
		}
		select {
		case attempted <- 1:
		default:
		}
		return errors.New("test: the intent delete's response was lost")
	})
	testMQTTPublish(t, pub, pubr, 2, false, false, "foo", 1, []byte("payload"))
	select {
	case <-attempted:
	case <-time.After(5 * time.Second):
		t.Fatal("no intent delete was attempted")
	}
	testMQTTExpectNothing(t, subr)
	// The hook is restored only once the old broker has stopped: it can attempt the delivery once
	// more after the client closed its connection, and that attempt's delete would land.
	sub.Close()
	s.Shutdown()
	restore()

	s = testInflightRestart(t, s, o)
	defer testMQTTShutdownServer(s)
	since := time.Now()
	sub, subr = testInflightReconnect(t, o, "inflight-x2b")
	defer sub.Close()
	gotPI := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQoS2, []byte("payload"))
	if gotPI <= 1 {
		t.Fatalf("packet identifier %d is what a fresh allocator would produce", gotPI)
	}
	testInflightCompletePastRetransmissions(t, sub, subr, testInflightSession(t, s, "inflight-x2b"), &testRetransmitted{qos: 2, pi: gotPI, topic: "foo",
		payload: "payload", since: since, ackWait: o.MQTT.AckWait})
}

// X3: a crash AFTER the write and before the PUBACK, with persistence STOPPED after the
// write. Intent was recorded before the write, so recovery answers DUP=1 under the same
// identifier. This is the regression for holistic Finding 1: under mutation M1 — record the
// transmission AFTER the write, fire-and-forget — the suppressed post-write delete leaves the
// marker in place and the redelivery arrives DUP=0. (T4 alone cannot catch M1: its
// uncontrolled post-write delete may land before the restart.)
func TestMQTTInflightCrashAfterWriteRedeliversWithDup(t *testing.T) {
	// NOT parallel: the hooks are process-global.
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 500 * time.Millisecond
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	sub, subr, pub, pubr := testInflightWarmAndTarget(t, s, o, "inflight-x3", "pub-x3", 1)
	defer pub.Close()

	// Persistence stops the instant the write returns: any SENDER delete issued after the
	// WROTE window is refused. Under the real protocol there is none (intent preceded the
	// write), so this is inert; under M1 it is the crash that loses the record.
	var wrote atomic.Bool
	r1 := setMQTTTestMarkerSendWindowHook(func(sess *mqttSession, pi uint16, window string) bool {
		if window == mqttMarkerSendWrote {
			wrote.Store(true)
		}
		return true
	})
	defer r1()
	r2 := setMQTTTestMarkerDeleteHook(func(caller, subject string, seq uint64) error {
		if caller == mqttMarkerCallerSender && wrote.Load() {
			return errors.New("test: persistence stopped after the write")
		}
		return nil
	})
	defer r2()

	testMQTTPublish(t, pub, pubr, 1, false, false, "foo", 1, []byte("payload"))
	firstPI := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQos1, []byte("payload"))
	if firstPI <= 1 {
		t.Fatalf("packet identifier %d is what a fresh allocator would produce", firstPI)
	}
	sub.Close()
	r2()
	r1()

	s = testInflightRestart(t, s, o)
	defer testMQTTShutdownServer(s)
	since := time.Now()
	sub, subr = testInflightSharedReconnect(t, o, "inflight-x3")
	defer sub.Close()
	gotPI := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQos1|mqttPubFlagDup, []byte("payload"))
	if gotPI != firstPI {
		t.Fatalf("the redelivery after a restart used %d, want %d", gotPI, firstPI)
	}
	testInflightCompletePastRetransmissions(t, sub, subr, testInflightSession(t, s, "inflight-x3"), &testRetransmitted{qos: 1, pi: gotPI, topic: "foo",
		payload: "payload", since: since, ackWait: o.MQTT.AckWait})
}

// X4: the intent delete answers AMBIGUOUSLY and no crash follows. Nothing is written, the
// identifier is held unresolved, and the next offer RE-ATTEMPTS the same exact delete — a
// delete, never a readback — which lands, so the PUBLISH goes out DUP=0 under the same
// identifier. Mutation M62: treat an ambiguous outcome as confirmed and write.
func TestMQTTInflightAmbiguousIntentWritesNothingAndReattempts(t *testing.T) {
	// NOT parallel: the hooks are process-global.
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 500 * time.Millisecond
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	sub, subr, pub, pubr := testInflightWarmAndTarget(t, s, o, "inflight-x4", "pub-x4", 1)
	defer pub.Close()
	defer sub.Close()

	var mu sync.Mutex
	var deletes []uint64
	var reloads int
	firstSection := make(chan struct{}, 1)
	// The re-attempt is STAGED behind the silence check: it waits until the test has
	// observed that the first section wrote nothing, so a test slower than AckWait still
	// checks the first section alone rather than meeting the re-offer's first transmission.
	silenceChecked := make(chan struct{})
	var checked sync.Once
	defer checked.Do(func() { close(silenceChecked) })
	r1 := setMQTTTestMarkerDeleteHook(func(caller, subject string, seq uint64) error {
		if caller != mqttMarkerCallerSender {
			return nil
		}
		mu.Lock()
		deletes = append(deletes, seq)
		first := len(deletes) <= mqttInflightStoreAttempts // the whole first confirmed attempt, retries included
		mu.Unlock()
		if first {
			select {
			case firstSection <- struct{}{}:
			default:
			}
			return errors.New("test: no response")
		}
		<-silenceChecked
		return nil
	})
	defer r1()
	r2 := setMQTTTestMarkerReloadHook(func(caller, subject string) {
		if caller == mqttMarkerCallerSender {
			mu.Lock()
			reloads++
			mu.Unlock()
		}
	})
	defer r2()

	since := time.Now()
	testMQTTPublish(t, pub, pubr, 1, false, false, "foo", 1, []byte("payload"))
	select {
	case <-firstSection:
	case <-time.After(5 * time.Second):
		t.Fatal("no intent delete was attempted")
	}
	// The first section: no PUBLISH, and the entry is held UNRESOLVED with its marker.
	testMQTTExpectNothing(t, subr)
	checked.Do(func() { close(silenceChecked) })
	// The AckWait re-offer re-attempts the delete, which now lands: DUP=0, same identifier.
	gotPI := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQos1, []byte("payload"))
	if gotPI <= 1 {
		t.Fatalf("packet identifier %d is what a fresh allocator would produce", gotPI)
	}
	mu.Lock()
	dels, rl := append([]uint64(nil), deletes...), reloads
	mu.Unlock()
	if len(dels) < mqttInflightStoreAttempts+1 {
		t.Fatalf("the re-offer must RE-ATTEMPT the intent delete, saw %d sender delete(s): %v", len(dels), dels)
	}
	for _, seq := range dels[1:] {
		if seq != dels[0] {
			t.Fatalf("every attempt targets the same captured sequence %d, got %v", dels[0], dels)
		}
	}
	if rl != 0 {
		t.Fatalf("an unresolved intent is settled by re-attempting, never by a readback; saw %d sender reload(s)", rl)
	}
	// The three fields below are written by endSendWith, which runs after the durable
	// action is drained — receiving the PUBLISH does not order them.
	testMQTTWaitSendSectionClosed(t, testInflightSession(t, s, "inflight-x4"), gotPI)
	if cur, tracked := testInflightEntry(t, s, "inflight-x4", gotPI); !tracked || cur.intentUnresolved || cur.markerSeq != 0 || !cur.transmitted {
		t.Fatalf("after the landed re-attempt the entry is possibly-attempted, got tracked=%v %+v", tracked, cur)
	}
	testInflightCompletePastRetransmissions(t, sub, subr, testInflightSession(t, s, "inflight-x4"), &testRetransmitted{qos: 1, pi: gotPI, topic: "foo",
		payload: "payload", since: since, ackWait: o.MQTT.AckWait})
}

// X5: the intent delete is DEFINITELY refused (the server answered). Nothing is written and
// the entry stays exactly proven-unsent — marker held, not unresolved — so the next offer,
// once the refusal clears, is a first transmission with DUP=0. Mutation M63: treat a definite
// refusal as confirmed and write.
func TestMQTTInflightRefusedIntentWritesNothingAndStaysProvenUnsent(t *testing.T) {
	// NOT parallel: the hooks are process-global.
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 500 * time.Millisecond
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	sub, subr, pub, pubr := testInflightWarmAndTarget(t, s, o, "inflight-x5", "pub-x5", 1)
	defer pub.Close()
	defer sub.Close()

	var refusing atomic.Bool
	refusing.Store(true)
	refused := make(chan uint64, 8)
	restore := setMQTTTestMarkerDeleteHook(func(caller, subject string, seq uint64) error {
		if caller != mqttMarkerCallerSender || !refusing.Load() {
			return nil
		}
		select {
		case refused <- seq:
		default:
		}
		// An explicit PRE-MUTATION refusal: the one shape that proves nothing landed. (A
		// generic delete failure is ambiguous — the store may have recorded the deletion
		// before failing — and is X7's subject.)
		return &ApiError{Code: 400, ErrCode: uint16(JSBadRequestErr), Description: "test: refused before any mutation"}
	})
	defer restore()

	since := time.Now()
	testMQTTPublish(t, pub, pubr, 1, false, false, "foo", 1, []byte("payload"))
	var markerSeq uint64
	select {
	case markerSeq = <-refused:
	case <-time.After(5 * time.Second):
		t.Fatal("no intent delete was attempted")
	}
	testMQTTExpectNothing(t, subr)
	// Find the identifier through the session: the entry must still hold its marker.
	asm := testMQTTGetAccountSessionManager(t, s, "inflight-x5")
	asm.mu.RLock()
	sess := asm.sessions["inflight-x5"]
	asm.mu.RUnlock()
	var pi uint16
	sess.mu.Lock()
	for p, ack := range sess.pendingPublish {
		if ack.markerSeq == markerSeq {
			pi = p
			if ack.intentUnresolved || ack.transmitted {
				sess.mu.Unlock()
				t.Fatalf("a definite refusal leaves the entry exactly proven-unsent, got %+v", ack)
			}
		}
	}
	sess.mu.Unlock()
	if pi == 0 {
		t.Fatalf("no live entry holds the refused marker %d", markerSeq)
	}
	// The refusal clears; the next offer is a FIRST transmission, DUP=0, same identifier.
	refusing.Store(false)
	gotPI := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQos1, []byte("payload"))
	if gotPI != pi {
		t.Fatalf("the re-offer used packet identifier %d, want the held %d", gotPI, pi)
	}
	testInflightCompletePastRetransmissions(t, sub, subr, testInflightSession(t, s, "inflight-x5"), &testRetransmitted{qos: 1, pi: gotPI, topic: "foo",
		payload: "payload", since: since, ackWait: o.MQTT.AckWait})
}

// testInflightPIFromMarkerSubject reads the packet identifier out of an unsent marker's
// subject, so a fixture can name the exchange under test from INSIDE the send window
// rather than searching the session afterwards for the property it is about to assert.
func testInflightPIFromMarkerSubject(t *testing.T, subject string) uint16 {
	t.Helper()
	parts := strings.Split(subject, ".")
	if len(parts) < 2 || parts[len(parts)-1] != mqttInflightMarkerSuffix {
		t.Fatalf("%q is not an unsent marker subject", subject)
	}
	pi, err := strconv.ParseUint(parts[len(parts)-2], 10, 16)
	if err != nil || pi == 0 {
		t.Fatalf("no packet identifier in marker subject %q: %v", subject, err)
	}
	return uint16(pi)
}

// testInflightRequireReoffers waits until the QoS 1/2 delivery callback has run want more
// times than it had at base.
//
// This is what a fixed sleep never established. The property under test is that an elapsed
// Message Expiry Interval does not release an entry whose intent is UNRESOLVED, and it is
// only tested when a re-offer actually MEETS that entry with the interval elapsed. On a
// slow machine the sleep could pass with no re-offer at all, and the fixture would then be
// asserting that an entry nothing had examined was still held.
func testInflightRequireReoffers(t *testing.T, runs *atomic.Int32, base, want int32) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for runs.Load()-base < want {
		if time.Now().After(deadline) {
			t.Fatalf("the delivery callback ran %d times with the interval elapsed, want %d: no "+
				"re-offer ever met the held entry, so nothing here tests the gate",
				runs.Load()-base, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// X6 (holistic round 2, finding 1, plain path): Message Expiry elapses while an exchange's
// intent is UNRESOLVED. The expiry gate must not drop it — its marker may already be gone,
// so it may have reached the client — and once the intent settles the PUBLISH goes out
// under the held identifier. Mutation M64 (gate on !transmitted alone) drops it.
func TestMQTTInflightExpiryDoesNotReleaseAnUnresolvedIntent(t *testing.T) {
	// NOT parallel: the marker delete hook is process-global.
	o := testMQTTDefaultOptionsV5()
	o.MQTT.AckWait = 400 * time.Millisecond
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "x6-sub", cleanStart: false,
		props: mqttV5ConnPropsSessionExpiry(300)}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "$share/g/x6/topic", opts: 1}})
	testMQTTFlush(t, cs, nil, rs)

	// THE IDENTIFIER IS CAPTURED FROM THE HOOK, not scanned for by the property under
	// test. Scanning for the entry that carries `intentUnresolved` conflates FINDING the
	// exchange with ASSERTING its outcome: the scan fails when the bit is missing, so the
	// assertion below can never fail, and the fixture's only barrier was a quiet socket.
	//
	// The hook fires INSIDE the send section, so a section provably exists from this point
	// and the section waiter below is meaningful — calling it without that proof would
	// return at once on an absent hold.
	var ambiguous atomic.Bool
	ambiguous.Store(true)
	sectionPI := make(chan uint16, 1)
	// THE RE-OFFER COUNTER LIVES HERE, on the hook that is already load-bearing. Every
	// AckWait re-offer that gets PAST the expiry gate opens a send section and attempts
	// this same intent delete, so a rising count is proof of exactly the event the
	// property needs: a re-offer that MET the held entry with the interval elapsed. A
	// sleep proves nothing.
	var reoffers atomic.Int32
	restore := setMQTTTestMarkerDeleteHook(func(caller, subject string, seq uint64) error {
		if caller == mqttMarkerCallerSender && ambiguous.Load() {
			reoffers.Add(1)
			select {
			case sectionPI <- testInflightPIFromMarkerSubject(t, subject):
			default:
			}
			return errors.New("test: the intent delete's response was lost")
		}
		return nil
	})
	defer restore()

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "x6-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	// A 30 s interval: the stored message's JetStream TTL (real time) never fires in this
	// test, while the delivery gate's clock is jumped past the interval below.
	testMQTTPubV5Props(t, cp, rp, 1, false, 30, "x6/topic", []byte("held"), mqttV5PropsWithExpiry(30))

	// The first offer records an AMBIGUOUS intent and writes nothing.
	testMQTTExpectNothing(t, rs)
	var pi uint16
	select {
	case pi = <-sectionPI:
	case <-time.After(5 * time.Second):
		t.Fatal("no send section reached the intent window")
	}
	// The outcome is applied by endSendWith when that section CLOSES; receiving nothing
	// does not order it.
	testMQTTWaitSendSectionClosed(t, testInflightSession(t, s, "x6-sub"), pi)
	ack, tracked := testInflightEntry(t, s, "x6-sub", pi)
	if !tracked || !ack.intentUnresolved {
		t.Fatalf("the ambiguous intent must leave THIS entry held unresolved, got tracked=%v %+v",
			tracked, ack)
	}
	// Now the interval ELAPSES for the gate. The clock IS the instrument: every call is
	// the gate deciding on a re-offer, so waiting for two proves the elapsed interval was
	// actually met by the entry twice — which a fixed sleep never established.
	// TWO INSTRUMENTS, and they measure different halves of one property.
	//
	// The re-offer counter proves re-offers actually MET the held entry while the interval
	// was elapsed — without it the assertions below are about an entry nothing examined.
	// The clock counter proves WHERE the gate stopped: only an entry classified
	// proven-unsent reaches the interval arithmetic, so an unresolved one must never read
	// this clock at all. Mutation M64 (gate on !transmitted alone) turns that zero into a
	// read, an expiry and a released identifier.
	var clockReads atomic.Int32
	base := reoffers.Load()
	unclock := setMQTTTestExpiryNow(func() time.Time {
		clockReads.Add(1)
		return time.Now().Add(60 * time.Second)
	})
	defer unclock()
	testInflightRequireReoffers(t, &reoffers, base, 2)
	if n := clockReads.Load(); n != 0 {
		t.Fatalf("an entry held with an UNRESOLVED intent must never reach the expiry "+
			"arithmetic — its marker may already be gone, so it may have reached the client — "+
			"but the gate's clock was read %d times", n)
	}
	ack2, tracked2 := testInflightEntry(t, s, "x6-sub", pi)
	if !tracked2 {
		t.Fatalf("the held identifier %d was released by an elapsed expiry", pi)
	}
	ack = ack2
	if ack.transmitted || ack.markerSeq == 0 || !ack.intentUnresolved {
		t.Fatalf("the unresolved entry keeps its captured marker and is not transmitted, got %+v", ack)
	}
	asm := testMQTTGetAccountSessionManager(t, s, "x6-sub")
	if smsg, err := asm.jsa.loadLastMsgFor(mqttSessStreamName, ack.slot.name.subject); err != nil || smsg == nil {
		t.Fatalf("the register must survive an elapsed expiry while the intent is unresolved: msg=%v err=%v", smsg, err)
	}

	// The intent settles: the PUBLISH goes out under the HELD identifier as a first
	// transmission. Its arrival is also the proof that the expiry gate acked nothing away.
	ambiguous.Store(false)
	flags, gotPI, _ := testMQTTReadPubV5Raw(t, rs, "x6/topic", []byte("held")) // the fixed header: its DUP bit
	if gotPI != pi || flags&mqttPubFlagDup != 0 {
		t.Fatalf("want the held identifier %d with DUP=0, got pi=%d flags=%x", pi, gotPI, flags)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, cs, gotPI)
	testMQTTFlush(t, cs, nil, rs)
}

// A PUBCOMP whose durable half fails must not cost a Receive Maximum 1 client its only in-flight slot
// for the life of the session. The stored window still names the exchange past PUBREC, so the restart
// sends its PUBREL again, the client answers that with another PUBCOMP, and that one ends the exchange.
//
// The failure is held through the shutdown so the window's own retry cannot win a race with the restart
// and complete the exchange before it.
func TestMQTTInflightFailedPubCompKeepsItsPubRelAndCompletesAfterRestart(t *testing.T) {
	// NOT parallel: the window store hook is process-global.
	o := testMQTTDefaultOptionsV5()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const clientID = "inflight-failed-pubcomp"
	props := append(mqttV5ConnPropsReceiveMax(1), mqttV5ConnPropsSessionExpiry(3600)...)
	ci := &mqttV5ConnInfo{clientID: clientID, props: props}
	sub, subr := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, subr)
	testMQTTSubV5(t, sub, subr, 1, []mqttV5SubFilter{{topic: "foo", opts: 2}})
	sess := testInflightSession(t, s, clientID)
	sess.mu.Lock()
	windowSubject := mqttQoS2WindowSubject(sess.idHash, sess.gen)
	sess.mu.Unlock()

	pub, pubr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: clientID + "-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTReadConnAckV5(t, pubr)
	testMQTTPubV5Props(t, pub, pubr, 2, false, 1, "foo", []byte("phantom"), nil)

	_, pi := testMQTTReadPublishV5(t, subr, "foo", []byte("phantom"))
	testMQTTSendPIPacket(mqttPacketPubRec, t, sub, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, subr, pi)

	// Refuse every write of THIS window for as long as the broker runs. The PUBREL above went out only
	// after the write that names it, so the next one is the PUBCOMP's.
	var refusals atomic.Int64
	prev := mqttTestQoS2WindowStoreHook.Get()
	mqttTestQoS2WindowStoreHook.Set(func(subject string, body []byte) error {
		if subject == windowSubject {
			refusals.Add(1)
			return errors.New("test: the PUBCOMP completion cannot be persisted")
		}
		if prev != nil {
			return prev(subject, body)
		}
		return nil
	})
	restore := sync.OnceFunc(func() { mqttTestQoS2WindowStoreHook.Set(prev) })
	defer restore()

	testMQTTSendPIPacket(mqttPacketPubComp, t, sub, pi)
	testMQTTFlush(t, sub, nil, subr)

	checkFor(t, 5*time.Second, 20*time.Millisecond, func() error {
		if refusals.Load() == 0 {
			return fmt.Errorf("the PUBCOMP completion was never attempted")
		}
		return nil
	})
	// The record survives: the evidence a retry needs is still there.
	if w := testStoredWindow(t, sess); len(w.E) != 1 || w.E[0].P != pi || w.E[0].S != mqttQoS2WinReleased {
		t.Fatalf("the stored window moved although its completion was refused: %+v", w.E)
	}
	sub.Close()

	s = testInflightRestart(t, s, o)
	defer testMQTTShutdownServer(s)
	restore()

	sub, subr = testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	defer sub.Close()
	if present, _, _ := testMQTTReadConnAckV5(t, subr); !present {
		t.Fatalf("the session must be resumed")
	}
	// The PUBREL is sent again, and the client's PUBCOMP now completes the exchange, durably.
	testMQTTReadPIPacket(mqttPacketPubRel, t, subr, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, sub, pi)
	testMQTTFlush(t, sub, nil, subr)
	testInflightWaitWindowEmpty(t, testInflightSession(t, s, clientID))

	// THE ORACLE. The single Receive Maximum slot is free again, so a fresh message gets
	// through.
	pub.Close()
	pub, pubr = testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: clientID + "-pub2", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTReadConnAckV5(t, pubr)
	testMQTTPubV5Props(t, pub, pubr, 2, false, 1, "foo", []byte("after"), nil)
	_, got := testMQTTReadPublishV5(t, subr, "foo", []byte("after"))
	testMQTTSendPIPacket(mqttPacketPubRec, t, sub, got)
	testMQTTReadPIPacket(mqttPacketPubRel, t, subr, got)
	testMQTTSendPIPacket(mqttPacketPubComp, t, sub, got)
	testMQTTFlush(t, sub, nil, subr)
}
