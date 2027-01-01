//go:build mqtt_fulltests

package mqtt

import (
	"errors"
	"fmt"
	"net"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// testDrainQoS2Restart shuts the broker down and brings it back on the same store,
// which is what clears every in-memory shortcut and forces the resume path to
// rebuild from the record alone.
func testDrainQoS2Restart(t *testing.T, s *Server, o *Options) *Server {
	t.Helper()
	dir := strings.TrimSuffix(s.JetStreamConfig().StoreDir, JetStreamStoreDir)
	s.Shutdown()
	o.MQTT.Port = -1
	testSetStoreDir(o, dir)
	return testMQTTRunServer(t, o)
}

// q2PreRestartReader reads the setup's packets before the restart, setting aside only a
// same-connection retransmission of an exchange already seen: a JetStream re-offer past AckWait
// is retransmitted on a 3.1.1 connection (docs/CONFORMANCE.md, "MQTT 3.1.1 resends an
// unacknowledged delivery every AckWait"), so a client answer that arrives late meets its exchange's DUP
// PUBLISH, or A's PUBREL again, ahead of the packet it is waiting for. A retransmission never
// stands in for an expected packet, and anything else that arrives fails the test.
type q2PreRestartReader struct {
	t         testing.TB
	r         *mqttReader
	published map[uint16]string // identifier -> payload of a first transmission seen
	pubrels   map[uint16]bool   // identifiers whose PUBREL was seen
	deadline  time.Time
}

func newQ2PreRestartReader(t testing.TB, r *mqttReader) *q2PreRestartReader {
	return &q2PreRestartReader{t: t, r: r, published: map[uint16]string{}, pubrels: map[uint16]bool{},
		deadline: time.Now().Add(30 * time.Second)}
}

type q2Packet struct {
	typ, flags byte
	pi         uint16
	payload    string
}

// next returns the next packet that is not a retransmission of an exchange already seen.
func (q *q2PreRestartReader) next() q2Packet {
	q.t.Helper()
	for skipped := 0; ; skipped++ {
		if skipped > 32 || time.Now().After(q.deadline) {
			q.t.Fatalf("only retransmissions arrived (%d) while a setup packet was owed", skipped)
		}
		b, pl := testMQTTReadPacket(q.t, q.r)
		p := q2Packet{typ: b & mqttPacketMask}
		switch p.typ {
		case mqttPacketPub:
			flags, pi, _, payload := testMQTTGetPubMsgExEx(q.t, nil, q.r, b, pl, "q2restart/topic", nil)
			p.flags, p.pi, p.payload = flags, pi, string(payload)
			seen, ok := q.published[pi]
			if ok && seen == p.payload && flags == mqttPubQoS2|mqttPubFlagDup && !q.pubrels[pi] {
				continue
			}
		case mqttPacketPubRel, mqttPacketUnsubAck:
			// Framed exactly as 3.1.1 frames them, before anything is read or set aside.
			if (p.typ == mqttPacketPubRel && b != mqttPacketPubRel|0x2) ||
				(p.typ == mqttPacketUnsubAck && b != mqttPacketUnsubAck) || pl != 2 {
				q.t.Fatalf("malformed packet %x with remaining length %d", b, pl)
			}
			pi, err := q.r.readUint16("packet identifier")
			if err != nil {
				q.t.Fatalf("reading the packet identifier: %v", err)
			}
			p.pi = pi
			if p.typ == mqttPacketPubRel && q.pubrels[pi] {
				continue
			}
		case mqttPacketPingResp:
			if b != mqttPacketPingResp || pl != 0 {
				q.t.Fatalf("malformed packet %x with remaining length %d", b, pl)
			}
		}
		return p
	}
}

// firstPublish requires the next packet to be a first transmission of payload, and records it.
func (q *q2PreRestartReader) firstPublish(payload string) uint16 {
	q.t.Helper()
	p := q.next()
	if p.typ != mqttPacketPub || p.flags != mqttPubQoS2 || p.payload != payload || p.pi == 0 {
		q.t.Fatalf("want the first transmission of %q, got type %x flags %x identifier %d %q",
			payload, p.typ, p.flags, p.pi, p.payload)
	}
	if _, dup := q.published[p.pi]; dup {
		q.t.Fatalf("identifier %d was already in use by %q", p.pi, q.published[p.pi])
	}
	q.published[p.pi] = payload
	return p.pi
}

// expect requires the next packet to be typ with identifier pi (0 for PINGRESP), and records a
// PUBREL.
func (q *q2PreRestartReader) expect(typ byte, pi uint16) {
	q.t.Helper()
	p := q.next()
	if p.typ != typ || p.pi != pi {
		q.t.Fatalf("want packet %x identifier %d, got %x identifier %d", typ, pi, p.typ, p.pi)
	}
	if typ == mqttPacketPubRel {
		q.pubrels[pi] = true
	}
}

// q2FatalRecorder is a testing.TB whose Fatalf records the failure and ends the goroutine, so a
// test can assert that the reader refuses a packet.
type q2FatalRecorder struct {
	testing.TB
	failed atomic.Bool
}

func (r *q2FatalRecorder) Helper() {}

func (r *q2FatalRecorder) Fatalf(string, ...any) {
	r.failed.Store(true)
	runtime.Goexit()
}

// TestQ2PreRestartReaderSetsAsideOnlyWellFormedRepeats: the reader sets aside a repeated PUBREL
// only when it is framed as 3.1.1 frames it; a malformed one fails the read.
func TestQ2PreRestartReaderSetsAsideOnlyWellFormedRepeats(t *testing.T) {
	read := func(stream []byte, seen uint16, want byte) bool {
		rec := &q2FatalRecorder{TB: t}
		c1, c2 := net.Pipe()
		defer c1.Close()
		defer c2.Close()
		go func() { _, _ = c2.Write(stream) }()
		q := newQ2PreRestartReader(rec, &mqttReader{reader: c1})
		q.pubrels[seen] = true
		done := make(chan struct{})
		go func() {
			defer close(done)
			q.expect(want, 0)
		}()
		<-done
		return !rec.failed.Load()
	}
	pingresp := []byte{mqttPacketPingResp, 0}
	if !read(append([]byte{mqttPacketPubRel | 0x2, 2, 0, 1}, pingresp...), 1, mqttPacketPingResp) {
		t.Fatal("a well-formed repeated PUBREL was not set aside")
	}
	if read(append([]byte{mqttPacketPubRel, 2, 0, 1}, pingresp...), 1, mqttPacketPingResp) {
		t.Fatal("a repeated PUBREL with fixed-header flags 0 was set aside")
	}
	if read(append([]byte{mqttPacketPubRel | 0x2, 3, 0, 1, 0}, pingresp...), 1, mqttPacketPingResp) {
		t.Fatal("a repeated PUBREL of remaining length 3 was set aside")
	}
}

// TestMQTTDrainQoS2SurvivesRestartWithStoredPubRel is plan test 16 in its exact
// combined shape: after the restart the session restores NO subscription, one drained
// consumer whose delivery is still in its PUBLISH phase, AND a different exchange that is
// already past PUBREC.
//
// The two halves travel different paths — the PUBREL is sent from the session's window
// record, the payload is redelivered from $MQTT_msgs — and both have to work with nothing in
// memory to help. This is also the case that catches a resume which sends a PUBREL only when
// it finds a drain, or installs source interest only when it finds a subscription.
func TestMQTTDrainQoS2SurvivesRestartWithStoredPubRel(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer func() { testMQTTShutdownServer(s) }()

	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: "q2restart"}, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: "q2restart/topic", qos: 2}}, []byte{2})
	testMQTTFlush(t, c, nil, r)

	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "q2restartpub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	for i, payload := range []string{"past-pubrec", "still-publish"} {
		testMQTTSendPublishPacket(t, pc, 2, false, false, "q2restart/topic", uint16(i+1), []byte(payload))
		testMQTTReadPIPacket(mqttPacketPubRec, t, pr, uint16(i+1))
		testQoS2SendPubRel(t, pc, uint16(i+1))
		testMQTTReadPIPacket(mqttPacketPubComp, t, pr, uint16(i+1))
	}

	// Both are delivered and unacknowledged. Every read before the restart goes through q, which
	// sets aside what this 3.1.1 connection may legitimately retransmit when a client answer
	// arrives after AckWait (1 s here) and nothing else.
	q := newQ2PreRestartReader(t, r)
	piA := q.firstPublish("past-pubrec")
	piB := q.firstPublish("still-publish")

	// Take A past PUBREC — its release is now recorded and its PUBREL delivered, and deliberately
	// not PUBCOMP'd — while B stays in the PUBLISH phase.
	testMQTTSendPIPacket(mqttPacketPubRec, t, c, piA)
	q.expect(mqttPacketPubRel, piA)

	// UNSUBSCRIBE now: the consumer drains, and the window keeps both exchanges.
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketUnsub | mqttUnsubscribeFlags)
	w.WriteVarInt(2 + 2 + len("q2restart/topic"))
	w.WriteUint16(2)
	w.WriteBytes([]byte("q2restart/topic"))
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("UNSUBSCRIBE: %v", err)
	}
	q.expect(mqttPacketUnsubAck, 2)
	if _, err := testMQTTWrite(c, []byte{mqttPacketPing, 0}); err != nil {
		t.Fatalf("PINGREQ: %v", err)
	}
	q.expect(mqttPacketPingResp, 0)

	sess := testMQTTResidentSession(t, s, "q2restart")
	if n := testDrainCount(sess); n != 1 {
		t.Fatalf("expected one draining consumer, got %v", n)
	}
	if a, b := testStoredWindowState(t, sess, piA), testStoredWindowState(t, sess, piB); a != mqttQoS2WinReleased || b != mqttQoS2WinPublish {
		t.Fatalf("the stored window holds A at %q and B at %q, want A released and exactly B in its PUBLISH phase", a, b)
	}
	testMQTTDisconnect(t, c, nil)
	c.Close()

	s = testDrainQoS2Restart(t, s, o)

	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: "q2restart", cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)

	// Both obligations are honored, and the order between the two paths is not fixed —
	// which applies to B's OWN PUBREL as much as to the two exchanges. Once B is PUBREC'd
	// there are THREE packets outstanding across two exchanges and nothing orders them, so
	// every one of them is dispatched through this loop.
	//
	// An inline ordered read used to sit in the PUBLISH branch below, waiting for B's
	// PUBREL immediately after PUBREC'ing it. That reintroduced exactly the assumption
	// this loop exists to avoid, and a paired soak caught it under load: "Expected PI 2
	// got: 1" — A's replayed PUBREL arriving while B's was being waited for. The broker
	// promises no order between A's repeated PUBREL and B's, so the test may not require one.
	var gotPubRel, gotPublish, gotPublishPubRel bool
	pendingB := uint16(0)
	for reads := 0; reads < 8 && !(gotPubRel && gotPublish && gotPublishPubRel); reads++ {
		b, pl := testMQTTReadPacket(t, r2)
		switch b & mqttPacketMask {
		case mqttPacketPubRel:
			pi, err := r2.readUint16("packet identifier")
			if err != nil {
				t.Fatalf("reading the PUBREL identifier: %v", err)
			}
			switch {
			case pi == piA:
				gotPubRel = true
			case pendingB != 0 && pi == pendingB:
				gotPublishPubRel = true
			default:
				t.Fatalf("PUBREL for identifier %v, want the replayed %v or the PUBREC'd %v",
					pi, piA, pendingB)
			}
			// Idempotent: a redelivered PUBREL is answered again rather than failing.
			testMQTTSendPIPacket(mqttPacketPubComp, t, c2, pi)
		case mqttPacketPub:
			flags, pi, topic, payload := testMQTTGetPubMsgExEx(t, nil, r2, b, pl, "q2restart/topic", nil)
			if string(payload) != "still-publish" {
				t.Fatalf("only the PUBLISH-phase delivery may be resent, got %q", payload)
			}
			if flags&mqttPubFlagDup == 0 {
				t.Errorf("a delivery transmitted before the restart must carry DUP, flags=%x", flags)
			}
			if pi != piB {
				t.Fatalf("the resent PUBLISH-phase delivery used identifier %v, want the original %v: the window record did not restore it",
					pi, piB)
			}
			_ = topic
			testMQTTSendPIPacket(mqttPacketPubRec, t, c2, pi)
			pendingB = pi
			gotPublish = true
		default:
			t.Fatalf("unexpected packet type %x", b&mqttPacketMask)
		}
	}
	if !gotPubRel {
		t.Fatal("the recorded release's PUBREL was never sent again: the client cannot complete that exchange")
	}
	if !gotPublish {
		t.Fatal("the drained PUBLISH-phase delivery was never redelivered")
	}
	if !gotPublishPubRel {
		t.Fatal("the resent PUBLISH-phase delivery never reached its PUBREL, so that exchange did not complete")
	}

	sess2 := testMQTTResidentSession(t, s, "q2restart")
	checkFor(t, 5*time.Second, 25*time.Millisecond, func() error {
		if n := testDrainCount(sess2); n != 0 {
			return fmt.Errorf("drain still present (%d)", n)
		}
		return nil
	})
	testMQTTExpectNothing(t, r2)
}

// testStoredWindowState is the phase the session's STORED window records for identifier pi, "" where it
// names none: the only view that can prove an ordering against a durable write.
func testStoredWindowState(t *testing.T, sess *mqttSession, pi uint16) string {
	t.Helper()
	for _, e := range testStoredWindow(t, sess).E {
		if e.P == pi {
			return e.S
		}
	}
	return _EMPTY_
}

// testStoreWindowUnanswered lands a window write as its writer would and reports its response lost. For
// a mqttTestQoS2WindowStoreHook, which runs before the write.
func testStoreWindowUnanswered(sess *mqttSession, subject string, body []byte) error {
	if _, err := sess.jsa.storeMsg(subject, 0, body); err != nil {
		return err
	}
	return errors.New("test: the window write landed and its response was lost")
}

// TestMQTTDrainRefusedReleaseLeavesTheExchangeAtPublish: a PUBREC whose release DEFINITELY cannot be
// recorded licenses nothing. No PUBREL is sent while the writes are refused, the record keeps the
// exchange in its PUBLISH phase, and a same-process reconnect, which reuses this very session object,
// is resent the payload under the same identifier and completes the exchange.
func TestMQTTDrainRefusedReleaseLeavesTheExchangeAtPublish(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	conn, sess, pi := testDrainSetup(t, s, o, "definite", "definite/topic", 2)

	testMQTTUnsub(t, 1, conn.c, conn.r, []*mqttFilter{{filter: "definite/topic"}})
	testMQTTFlush(t, conn.c, nil, conn.r)

	// A definite failure: the record write is refused outright, and so is every retry of it.
	var refused atomic.Int32
	mqttTestQoS2WindowStoreHook.Set(func(string, []byte) error {
		refused.Add(1)
		return errDrainTestSaveFailed
	})
	defer mqttTestQoS2WindowStoreHook.Set(nil)
	testMQTTSendPIPacket(mqttPacketPubRec, t, conn.c, pi)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		if n := refused.Load(); n < 2 {
			return fmt.Errorf("the release was refused %d time(s), want its retry refused too", n)
		}
		return nil
	})
	testMQTTExpectNothingFor(t, conn.r, time.Second)
	conn.c.Close()

	if got := testStoredWindowState(t, sess, pi); got != mqttQoS2WinPublish {
		t.Fatalf("a release that did not land must leave the exchange in its PUBLISH phase, the record says %q", got)
	}
	if n := testDrainCount(sess); n != 1 {
		t.Fatalf("the draining consumer must survive a release that did not land, got %d", n)
	}

	// The same session object is reused by the reconnect, so a wedged identifier or a lost delivery
	// would show up right here. Its acceptance ends the refused writer, whose write never lands.
	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: "definite", cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	mqttTestQoS2WindowStoreHook.Set(nil)

	flags, pi2, topic, payload := testMQTTReadPubPacket(t, r2)
	if topic != "definite/topic" || string(payload) != "payload" {
		t.Fatalf("expected the payload to be redelivered, got %q %q", topic, payload)
	}
	if flags&mqttPubFlagDup == 0 {
		t.Errorf("the redelivery must carry DUP, flags=%x", flags)
	}
	if pi2 != pi {
		t.Fatalf("the redelivery used packet identifier %d, want the exchange's %d", pi2, pi)
	}
	// The whole exchange completes this time.
	testMQTTSendPIPacket(mqttPacketPubRec, t, c2, pi2)
	testMQTTReadPIPacket(mqttPacketPubRel, t, r2, pi2)
	testMQTTSendPIPacket(mqttPacketPubComp, t, c2, pi2)
	testMQTTFlush(t, c2, nil, r2)

	sess2 := testMQTTResidentSession(t, s, "definite")
	checkFor(t, 5*time.Second, 25*time.Millisecond, func() error {
		if n := testDrainCount(sess2); n != 0 {
			return fmt.Errorf("drain still present (%d)", n)
		}
		return nil
	})
}

// A PUBREC whose advance is definitely not recorded is rolled back onto the very entry it removed,
// and the PUBLISH section that sent that entry may have ENDED in between: its end clears the
// section token only on the entry it finds under the identifier, so the removed one would come
// back naming a section nobody will end. Held here at exactly that schedule (the PUBREC paused
// after its handoff until the section's hold is gone), the rolled-back entry must still be
// redelivered to the reconnected same-process session. Mutation: retrackPublishLocked keeping
// a section token no live hold names (every redelivery is then declined as already being
// written, and this read times out).
func TestARolledBackPubRecRedeliversAfterItsSectionEnded(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// A SHARED QoS 2 delivery: the register-backed exchange, which stores its own message.
	c, r := testMQTTConnectFor(t, "$share/ended/section/ended", &mqttConnInfo{clientID: "section-ended"}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: "$share/ended/section/ended", qos: 2}}, []byte{2})
	testMQTTFlush(t, c, nil, r)
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "section-ended-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 2, false, false, "section/ended", 1, []byte("payload"))
	pi := testMQTTCheckPubMsgNoAck(t, c, r, "section/ended", mqttPubQoS2, []byte("payload"))
	sess := testMQTTResidentSession(t, s, "section-ended")

	var waited atomic.Bool
	h := func(p uint16) {
		if p != pi {
			return
		}
		checkFor(t, 5*time.Second, 5*time.Millisecond, func() error {
			sess.mu.Lock()
			defer sess.mu.Unlock()
			if sess.sendsInFlight[pi] != nil {
				return fmt.Errorf("the PUBLISH section of %d has not ended", pi)
			}
			return nil
		})
		waited.Store(true)
	}
	mqttTestPubRecHandoffV.Store(&h)
	defer mqttTestPubRecHandoffV.Store(nil)
	var refusing atomic.Bool
	refusing.Store(true)
	testSetAckAdvance(t, sess, func(req *mqttAdvanceExchangeAckRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		if req.To == mqttExchangePubRecObserved && refusing.Load() {
			return mqttOpOutcome{}, errDrainTestSaveFailed
		}
		return write()
	})
	testMQTTSendPIPacket(mqttPacketPubRec, t, c, pi)
	testDrainWaitConnClosed(t, r)
	refusing.Store(false)
	mqttTestPubRecHandoffV.Store(nil)
	c.Close()
	if !waited.Load() {
		t.Fatal("the PUBREC never reached its handoff, so the schedule was not exercised")
	}

	c2, r2 := testMQTTConnectFor(t, "$share/ended/section/ended", &mqttConnInfo{clientID: "section-ended", cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	flags, pi2, topic, payload := testMQTTReadPubPacket(t, r2)
	if topic != "section/ended" || string(payload) != "payload" || flags&mqttPubFlagDup == 0 {
		t.Fatalf("the rolled-back delivery must be redelivered with DUP, got %q %q flags %x", topic, payload, flags)
	}
	testMQTTSendPIPacket(mqttPacketPubRec, t, c2, pi2)
	testMQTTReadPIPacket(mqttPacketPubRel, t, r2, pi2)
	testMQTTSendPIPacket(mqttPacketPubComp, t, c2, pi2)
	testMQTTFlush(t, c2, nil, r2)
}

// testDrainWaitConnClosed blocks until the broker closes the connection, which is
// how a storage failure surfaces to the client.
func testDrainWaitConnClosed(t *testing.T, r *mqttReader) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var buf [256]byte
	for time.Now().Before(deadline) {
		if err := r.reader.SetReadDeadline(time.Now().Add(200 * time.Millisecond)); err != nil {
			t.Fatalf("set read deadline: %v", err)
		}
		_, err := r.reader.Read(buf[:])
		if err != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
			r.reader.SetReadDeadline(time.Time{}) //nolint:errcheck
			return
		}
	}
	t.Fatal("the broker never closed the connection, so the failing write was never exercised")
}

// TestMQTTDrainClaimSurvivesMessageExpiry is plan test 17's expiry case: a
// restored delivery of a drained consumer carrying a v5 Message Expiry Interval must be
// REDELIVERED with DUP, not discarded as expired.
//
// Expiry may drop a message whose onward delivery has not begun; a delivery
// already put on the wire must be completed ([MQTT-3.10.4-3], Spec5 [3.3.2.3.3]).
// After a restart the in-memory tracking is empty: the window record is what says that the
// client may hold it.
//
// The interval normally drives BOTH the delivery-side check and the JetStream
// per-message TTL, so "expired for delivery" and "still in the stream" coexist
// only during the reaper's lag. The TTL is therefore suppressed here (see
// mqttStoredMsgTTL) so the invariant is tested below that boundary rather than
// against a race.
func TestMQTTDrainClaimSurvivesMessageExpiry(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer func() { testMQTTShutdownServer(s) }()

	mqttTestSuppressMsgTTLV.Store(true)
	defer mqttTestSuppressMsgTTLV.Store(false)

	const topic = "expiry/topic"
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: "expiry"}, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: topic, qos: 2}}, []byte{2})
	testMQTTFlush(t, c, nil, r)

	// A v5 publisher, so the stored copy carries a Message Expiry Interval; two
	// seconds, short enough to elapse across the restart below.
	pc, pr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "expirypub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	if _, reason, _ := testMQTTReadConnAckV5(t, pr); reason != mqttReasonSuccess {
		t.Fatalf("CONNACK for the publisher: reason=%v", reason)
	}
	props := testDrainMessageExpiryProps(2)
	testMQTTPublishV5Props(t, pc, 2, 1, topic, props, []byte("payload"))
	if reason, _ := testMQTTReadPubRecV5(t, pr, 1); reason != mqttReasonSuccess {
		t.Fatalf("PUBREC for the publisher: reason=%x", reason)
	}
	testMQTTSendPIPacket(mqttPacketPubRel|0x2, t, pc, 1)
	if reason, _ := testMQTTReadPubCompV5(t, pr, 1); reason != mqttReasonSuccess {
		t.Fatalf("PUBCOMP for the publisher: reason=%x", reason)
	}

	pi := testMQTTCheckPubMsgNoAck(t, c, r, topic, mqttPubQoS2, []byte("payload"))

	testMQTTUnsub(t, 2, c, r, []*mqttFilter{{filter: topic}})
	testMQTTFlush(t, c, nil, r)
	sess := testMQTTResidentSession(t, s, "expiry")
	if n := testDrainCount(sess); n != 1 {
		t.Fatalf("expected one draining consumer, got %d", n)
	}
	if got := testStoredWindowState(t, sess, pi); got != mqttQoS2WinPublish {
		t.Fatalf("expected the started delivery to stand in the stored window, got %q", got)
	}
	testMQTTDisconnect(t, c, nil)
	c.Close()

	s = testDrainQoS2Restart(t, s, o)

	// Let the interval elapse, so the delivery-side check really does see an
	// expired message — the discard this test must NOT observe.
	time.Sleep(2500 * time.Millisecond)

	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: "expiry", cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)

	flags, pi2, gotTopic, payload := testMQTTReadPubPacket(t, r2)
	if gotTopic != topic || string(payload) != "payload" {
		t.Fatalf("expected the started delivery to be redelivered, got %q %q", gotTopic, payload)
	}
	if flags&mqttPubFlagDup == 0 || mqttGetQoS(flags) != 2 {
		t.Errorf("a delivery transmitted before the restart must be resent at its QoS 2 with DUP, flags=%x", flags)
	}
	testInflightCompleteQoS2(t, c2, r2, pi2)

	sess2 := testMQTTResidentSession(t, s, "expiry")
	checkFor(t, 5*time.Second, 25*time.Millisecond, func() error {
		if n := testDrainCount(sess2); n != 0 {
			return fmt.Errorf("drain still present (%d)", n)
		}
		return nil
	})
}

// TestMQTTDrainNoResendAfterPubCompThenCrash is plan test 17(b): persist before
// forward.
//
// The client PUBCOMPs and only then does the broker die. If the release had been recorded AFTER
// its PUBREL was sent, the record could still hold the exchange in its PUBLISH phase when the
// client has completed it, so the resume would redeliver the PAYLOAD and the client would receive
// the message twice. The ordering is what makes that unreachable rather than unlikely.
func TestMQTTDrainNoResendAfterPubCompThenCrash(t *testing.T) {
	o := testMQTTDefaultOptions()
	// A LONG AckWait deliberately, so no re-offer of the source takes part.
	o.MQTT.AckWait = 30 * time.Second
	s := testMQTTRunServer(t, o)
	defer func() { testMQTTShutdownServer(s) }()

	conn, sess, pi := testDrainSetup(t, s, o, "pubcomp", "pubcomp/topic", 2)

	testMQTTUnsub(t, 1, conn.c, conn.r, []*mqttFilter{{filter: "pubcomp/topic"}})
	testMQTTFlush(t, conn.c, nil, conn.r)
	if got := testStoredWindowState(t, sess, pi); got != mqttQoS2WinPublish {
		t.Fatalf("expected the started delivery to stand in the stored window, got %q", got)
	}

	// The ordering is checked IN the window it exists in: the hook runs just before the PUBREL goes
	// out, so the assertion reads the STORED record at the one instant where a forward-first
	// implementation would still hold the exchange in its PUBLISH phase.
	sess.mu.Lock()
	idHash, gen := sess.idHash, sess.gen
	sess.mu.Unlock()
	atPubRel := make(chan string, 1)
	mqttTestWindowFrameHook.Set(func(from *mqttSession, packet byte, p uint16) {
		if from != sess || packet != mqttPacketPubRel || p != pi {
			return
		}
		got := "unreadable"
		if rd, err := sess.jsa.loadQoS2Window(idHash, gen); err == nil {
			got = "absent"
			for _, e := range rd.Body.E {
				if e.P == pi {
					got = e.S
				}
			}
		}
		select {
		case atPubRel <- got:
		default:
		}
	})
	defer mqttTestWindowFrameHook.Set(nil)

	testMQTTSendPIPacket(mqttPacketPubRec, t, conn.c, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, conn.r, pi)
	select {
	case got := <-atPubRel:
		if got != mqttQoS2WinReleased {
			t.Fatalf("the stored window held the exchange at %q when its PUBREL was sent, want it released: "+
				"a client PUBCOMP can now arrive before the release is durable, and the resume resends the payload", got)
		}
	default:
		t.Fatal("the hook before the PUBREL never fired, so this test proves nothing about the ordering")
	}
	mqttTestWindowFrameHook.Set(nil)

	testMQTTSendPIPacket(mqttPacketPubComp, t, conn.c, pi)
	testMQTTFlush(t, conn.c, nil, conn.r)
	// The PUBCOMP is recorded too, by the record that omits the exchange, so not even a PUBREL is owed.
	testAwaitWindowState(t, sess, pi, _EMPTY_)
	conn.c.Close()

	s = testDrainQoS2Restart(t, s, o)

	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: "pubcomp", cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)

	// Nothing at all: no payload, no PUBREL.
	testMQTTExpectNothingFor(t, r2, 3*time.Second)
}

// testDrainMessageExpiryProps builds a v5 PUBLISH properties body carrying only a
// Message Expiry Interval.
func testDrainMessageExpiryProps(secs uint32) []byte {
	body := newMQTTWriter(0)
	body.WriteByte(mqttPropMessageExpiry)
	body.WriteUint32(secs)
	return body.Bytes()
}

// TestMQTTDrainReleaseThatLandedUnansweredIsAdoptedByTheResume is plan test 17(e2): a PUBREC whose
// release LANDED with its response lost, the connection gone before the writer could tell.
//
// The same-process reconnect reuses this very session object. Its acceptance reads the record and
// takes the exchange as released: it completes under its original identifier and the payload is
// never sent again.
func TestMQTTDrainReleaseThatLandedUnansweredIsAdoptedByTheResume(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer func() { testMQTTShutdownServer(s) }()

	conn, sess, pi := testDrainSetup(t, s, o, "ambigsave", "ambigsave/topic", 2)

	testMQTTUnsub(t, 1, conn.c, conn.r, []*mqttFilter{{filter: "ambigsave/topic"}})
	testMQTTFlush(t, conn.c, nil, conn.r)
	if got := testStoredWindowState(t, sess, pi); got != mqttQoS2WinPublish {
		t.Fatalf("expected the started delivery to stand in the stored window, got %q", got)
	}

	// The record write LANDS; its writer hears of it only after the reconnect, and then as an error, so
	// it can send nothing.
	var once atomicBoolOnce
	landed, answer := make(chan struct{}), make(chan struct{})
	mqttTestQoS2WindowStoreHook.Set(func(subject string, body []byte) error {
		if !once.set() {
			return nil
		}
		err := testStoreWindowUnanswered(sess, subject, body)
		close(landed)
		<-answer
		return err
	})
	defer mqttTestQoS2WindowStoreHook.Set(nil)
	release := sync.OnceFunc(func() { close(answer) })
	defer release()
	testMQTTSendPIPacket(mqttPacketPubRec, t, conn.c, pi)
	select {
	case <-landed:
	case <-time.After(10 * time.Second):
		t.Fatal("the PUBREC's release was never written")
	}
	if got := testStoredWindowState(t, sess, pi); got != mqttQoS2WinReleased {
		t.Fatalf("fixture: the unanswered release did not land, the record says %q", got)
	}
	testMQTTExpectNothingFor(t, conn.r, 500*time.Millisecond)
	conn.c.Close()

	// The FIRST same-broker reconnect must succeed, at the sequence the unanswered write left.
	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: "ambigsave", cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	release()

	// And the release that landed is honored: the exchange completes under its
	// original identifier, with the payload never resent.
	testMQTTReadPIPacket(mqttPacketPubRel, t, r2, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, c2, pi)
	testMQTTFlush(t, c2, nil, r2)

	sess2 := testMQTTResidentSession(t, s, "ambigsave")
	checkFor(t, 5*time.Second, 25*time.Millisecond, func() error {
		if n := testDrainCount(sess2); n != 0 {
			return fmt.Errorf("drain still present (%d)", n)
		}
		return nil
	})
}

// atomicBoolOnce fires exactly once, so a hook can corrupt a single write.
type atomicBoolOnce struct{ done atomic.Bool }

func (o *atomicBoolOnce) set() bool { return o.done.CompareAndSwap(false, true) }

// TestMQTTDrainReleaseOfUnknownOutcomeLicensesNothing: while the outcome of a release's write is unknown
// and the record cannot be read, neither of the two things that cannot be undone may happen. The
// PUBREL is not sent, since the client could complete an exchange the record may still hold in its
// PUBLISH phase (I10), and the source is not acknowledged, since the record may still need it to
// resend the payload (I1). Production settles it by itself once the record can be read.
func TestMQTTDrainReleaseOfUnknownOutcomeLicensesNothing(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	conn, sess, pi := testDrainSetup(t, s, o, "ambreal", "ambreal/topic", 2)
	defer conn.c.Close()

	testMQTTUnsub(t, 1, conn.c, conn.r, []*mqttFilter{{filter: "ambreal/topic"}})
	testMQTTFlush(t, conn.c, nil, conn.r)
	if got := testStoredWindowState(t, sess, pi); got != mqttQoS2WinPublish {
		t.Fatalf("expected the started delivery to stand in the stored window, got %q", got)
	}

	// The release's write loses its response, and the readback is disabled from the same moment.
	sess.mu.Lock()
	winSubject := mqttQoS2WindowSubject(sess.idHash, sess.gen)
	sess.mu.Unlock()
	var unreadable atomic.Bool
	restoreRead := setMQTTTestLoadLastMsgHook(func(_, subject string) error {
		if subject == winSubject && unreadable.Load() {
			return errors.New("test: readback unavailable")
		}
		return nil
	})
	var once atomicBoolOnce
	mqttTestQoS2WindowStoreHook.Set(func(subject string, body []byte) error {
		if subject != winSubject || !once.set() {
			return nil
		}
		err := testStoreWindowUnanswered(sess, subject, body)
		unreadable.Store(true)
		return err
	})
	// BOTH REGISTERED IMMEDIATELY: the assertions below run inside the injected faults, and a t.Fatal
	// in any of them would leave them armed for every test that follows.
	t.Cleanup(restoreRead)
	t.Cleanup(func() { mqttTestQoS2WindowStoreHook.Set(nil) })

	testMQTTSendPIPacket(mqttPacketPubRec, t, conn.c, pi)
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		if !unreadable.Load() {
			return errors.New("the release has not been written yet")
		}
		return nil
	})

	// The writer retries inside this window, and may send NOTHING.
	testMQTTExpectNothingFor(t, conn.r, 2*time.Second)
	landed := func() string {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if e := sess.win.t.byPI[pi]; e != nil {
			return e.landed
		}
		return _EMPTY_
	}
	if got := landed(); got != mqttQoS2WinPublish {
		t.Fatalf("the exchange counts as recorded at %q although no write of its release was answered", got)
	}
	// With AckWait at 1 s the source was re-offered inside the window above, and it stands unacknowledged.
	if ci, err := sess.jsa.lookupConsumer(mqttStreamName, testDrainOnlyDurable(t, sess)); err != nil || ci == nil {
		t.Fatalf("lookupConsumer: %v", err)
	} else if ci.NumAckPending == 0 && ci.AckFloor.Stream >= 1 {
		t.Fatal("the source was acked while its release was unconfirmed: the stored record may still need it, " +
			"and there is nothing left to recover the message from (I1)")
	}

	// Deliberately NOT resolved by the test: production has to do it, or a client
	// that stays connected leaves the exchange stuck forever.
	unreadable.Store(false)
	checkFor(t, 20*time.Second, 100*time.Millisecond, func() error {
		if landed() != mqttQoS2WinReleased {
			return errors.New("still unresolved: nothing in production is retrying the write")
		}
		return nil
	})

	testMQTTReadPIPacket(mqttPacketPubRel, t, conn.r, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, conn.c, pi)
	testMQTTFlush(t, conn.c, nil, conn.r)
}

// testDrainOnlyDurable returns the single draining durable's name.
func testDrainOnlyDurable(t *testing.T, sess *mqttSession) string {
	t.Helper()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if len(sess.drainByDur) != 1 {
		t.Fatalf("expected exactly one draining durable, got %d", len(sess.drainByDur))
	}
	for dur := range sess.drainByDur {
		return dur
	}
	return _EMPTY_
}
