//go:build mqtt_fulltests

package mqtt

import (
	"net"
	"testing"
	"time"
)

// testRetransmitted names one outbound QoS 1 or QoS 2 exchange a test leaves unanswered while it
// reads something else, and bounds the exact retransmissions it may legitimately meet there.
//
// On an MQTT 3.1.1 connection an unanswered delivery is retransmitted, with DUP, each time
// JetStream re-offers it, and JetStream re-offers an unacknowledged message no sooner than
// AckWait after its previous offer (the broker's consumers set no BackOff). So by time at, at
// most floor((at - since) / ackWait) retransmissions can have been sent, where since is taken no
// later than the first offer (before the PUBLISH, or before the resume that redelivers it). One
// more is allowed for a retransmission admitted just before the client's answer was processed and
// still in flight. A copy beyond that, a copy that differs in any field, or any other PUBLISH is a
// defect, and fails at the read that meets it.
//
// seen counts the retransmissions already read on the connection, by every reader the exchange
// passes through and by the test's own explicit reads, so the allowance is one budget for the
// exchange, not one per reply.
type testRetransmitted struct {
	qos     byte
	pi      uint16
	topic   string
	payload string
	since   time.Time
	ackWait time.Duration
	seen    int
}

// allowance is how many retransmissions of x can have been sent by at.
func (x *testRetransmitted) allowance(at time.Time) int {
	return int(at.Sub(x.since)/x.ackWait) + 1
}

// testRequireRetransmission parses the PUBLISH whose fixed header r has just read (b, pl) and
// requires it to be an exact retransmission of x: QoS and DUP set, RETAIN clear, x's identifier,
// topic and payload, and the whole packet consumed.
func testRequireRetransmission(t testing.TB, r *mqttReader, b byte, pl int, x *testRetransmitted) {
	t.Helper()
	if b&mqttPacketMask != mqttPacketPub {
		t.Fatalf("only a retransmission of exchange %d may arrive here, got packet %x", x.pi, b&mqttPacketMask)
	}
	flags := b & mqttPacketFlagMask
	start := r.pos
	topic, err := r.readString("topic name")
	if err != nil {
		t.Fatal(err)
	}
	pi, err := r.readUint16("packet identifier")
	if err != nil {
		t.Fatal(err)
	}
	if r.pos-start > pl || start+pl > len(r.buf) {
		t.Fatalf("a PUBLISH of %d bytes does not hold its own topic and identifier", pl)
	}
	payload := string(r.buf[r.pos : start+pl])
	r.pos = start + pl
	if want := x.qos<<1 | mqttPubFlagDup; flags != want || pi != x.pi || topic != x.topic || payload != x.payload {
		t.Fatalf("only a retransmission of exchange %d (flags %x, %q, %q) may arrive here, got flags=%x pi=%d %q %q",
			x.pi, x.qos<<1|mqttPubFlagDup, x.topic, x.payload, flags, pi, topic, payload)
	}
}

// testReadPastRetransmissions reads until a packet that is not a PUBLISH and returns its fixed
// header, requiring every PUBLISH before it to be an exact retransmission of x within its
// allowance. One absolute deadline covers the whole read, so a retransmission never extends it.
func testReadPastRetransmissions(t testing.TB, r *mqttReader, x *testRetransmitted) (b byte, pl int) {
	t.Helper()
	deadline := time.Now().Add(testMQTTTimeout)
	for seen := 0; ; seen++ {
		wait := time.Until(deadline)
		if wait <= 0 {
			t.Fatalf("no reply within %v (read past %d retransmission(s) of exchange %d)", testMQTTTimeout, seen, x.pi)
		}
		var ok bool
		b, pl, ok = testMQTTReadPacketReady(r, wait)
		if !ok {
			t.Fatalf("no reply within %v (read past %d retransmission(s) of exchange %d)", testMQTTTimeout, seen, x.pi)
		}
		if b&mqttPacketMask != mqttPacketPub {
			return b, pl
		}
		if x.seen >= x.allowance(time.Now()) {
			t.Fatalf("retransmission %d of exchange %d arrived %v after its first offer, more than AckWait %v allows",
				x.seen+1, x.pi, time.Since(x.since), x.ackWait)
		}
		testRequireRetransmission(t, r, b, pl, x)
		x.seen++
	}
}

// testPubRelRepeats bounds the PUBREL repeats of a QoS 2 exchange that may still arrive after
// its PUBCOMP. The PUBREL is retransmitted on the AckWait cadence from its first transmission,
// which follows the PUBREC (pubRecAt), until the exchange has ENDED (endedAt): the session holds no
// PUBREL entry for pi, no live action under it, and no exchange of its window at pi. A PUBCOMP does not
// revoke a PUBREL write already under way: that holder writes once (mqttTerminalizeOnPubComp;
// sendWindowPubRel), so the end is observed only after its write returned, and no PUBREL can be written
// for the exchange after it. One more than the AckWait count is allowed for that holder's write. seen counts repeats the
// test has already read as required PUBRELs.
type testPubRelRepeats struct {
	pi       uint16
	pubRecAt time.Time
	endedAt  time.Time
	ackWait  time.Duration
	seen     int
}

func (p testPubRelRepeats) allowance() int {
	return int(p.endedAt.Sub(p.pubRecAt)/p.ackWait) + 1 - p.seen
}

// testAwaitPubRelEnded waits until sess holds no PUBREL entry for pi and no live action under it, and its
// window neither an exchange at pi (an identifier that only waits for the PUBCOMP of another copy is
// none) nor a writer at work, which is the broker having processed the PUBCOMP and every PUBREL write admitted before it
// having returned, and reports when it saw that. An exchange that never ends (an ignored PUBCOMP)
// fails here.
func testAwaitPubRelEnded(t testing.TB, sess *mqttSession, pi uint16) time.Time {
	t.Helper()
	deadline := time.Now().Add(testMQTTTimeout)
	for {
		sess.mu.Lock()
		rel, h := sess.pendingPubRel[pi], sess.sendsInFlight[pi]
		ended := rel == nil && !actionHeldLocked(h)
		if w := sess.win; w != nil {
			e := w.t.byPI[pi]
			ended = ended && !w.writing && (e == nil || e.lingering)
		}
		sess.mu.Unlock()
		if ended {
			return time.Now()
		}
		if time.Now().After(deadline) {
			t.Fatalf("the QoS 2 exchange %d never ended after its PUBCOMP (PUBREL entry %v, live action %v)",
				pi, rel != nil, actionHeldLocked(h))
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// testCompleteQoS2PastRetransmissions is testInflightCompleteQoS2 for an exchange whose PUBREC
// may be written after one or more retransmissions were sent: PUBREC, the first PUBREL read past
// exact retransmissions of x within their allowance, PUBCOMP, and the wait for the exchange to
// end in sess. It returns the bound on the PUBREL repeats the next read may meet.
func testCompleteQoS2PastRetransmissions(t testing.TB, c net.Conn, r *mqttReader, sess *mqttSession, x *testRetransmitted) testPubRelRepeats {
	t.Helper()
	pubRecAt := time.Now()
	testMQTTSendPIPacket(mqttPacketPubRec, t, c, x.pi)
	testReadPubRelPastRetransmissions(t, r, x)
	testMQTTSendPIPacket(mqttPacketPubComp, t, c, x.pi)
	return testPubRelRepeats{pi: x.pi, pubRecAt: pubRecAt, endedAt: testAwaitPubRelEnded(t, sess, x.pi), ackWait: x.ackWait}
}

// testReadPastPubRelRepeats reads until a packet that is not a PUBREL repeat of p and returns
// its fixed header, under one absolute deadline. Each repeat must be whole and exact (fixed header
// 0x62, length 2, p's identifier) and within p's allowance.
func testReadPastPubRelRepeats(t testing.TB, r *mqttReader, p testPubRelRepeats) (b byte, pl int) {
	t.Helper()
	deadline := time.Now().Add(testMQTTTimeout)
	for seen := 0; ; seen++ {
		var ok bool
		b, pl, ok = testMQTTReadPacketReady(r, time.Until(deadline))
		if !ok {
			t.Fatalf("no reply within %v (read past %d PUBREL repeat(s) of exchange %d)", testMQTTTimeout, seen, p.pi)
		}
		if b&mqttPacketMask != mqttPacketPubRel {
			return b, pl
		}
		if b != mqttPacketPubRel|0x02 || pl != 2 {
			t.Fatalf("a malformed PUBREL arrived (fixed header %x, length %d)", b, pl)
		}
		if pi, err := r.readUint16("packet identifier"); err != nil || pi != p.pi {
			t.Fatalf("a PUBREL for %d (%v) arrived where only repeats of exchange %d may", pi, err, p.pi)
		}
		if seen >= p.allowance() {
			t.Fatalf("PUBREL repeat %d of exchange %d: more than were sent before it ended (AckWait %v)",
				seen+1, p.pi, p.ackWait)
		}
	}
}

// testFlushPastPubRelRepeats is testMQTTFlush after a completed QoS 2 exchange. The PINGREQ goes
// out only after the exchange ENDED in the session (testCompleteQoS2PastRetransmissions), so every
// PUBREL it may meet was written before the PINGRESP; they are read past within their allowance,
// and whatever follows the PINGRESP is as strict as before.
func testFlushPastPubRelRepeats(t testing.TB, c net.Conn, r *mqttReader, p testPubRelRepeats) {
	t.Helper()
	if _, err := c.Write([]byte{mqttPacketPing, 0}); err != nil {
		t.Fatalf("writing the packet: %v", err)
	}
	b, pl := testReadPastPubRelRepeats(t, r, p)
	if pt := b & mqttPacketMask; pt != mqttPacketPingResp {
		t.Fatalf("Expected ping response got %x", pt)
	}
	if pl != 0 {
		t.Fatalf("Expected PINGRESP length to be 0, got %v", pl)
	}
}

// testSubPastRetransmissions is testMQTTSub on a connection that holds the unanswered exchange x:
// the SUBACK is read past x's exact retransmissions within their allowance.
func testSubPastRetransmissions(t testing.TB, pi uint16, c net.Conn, r *mqttReader, filters []*mqttFilter, expected []byte, x *testRetransmitted) {
	t.Helper()
	testMQTTSendSubOnly(t, pi, c, filters)
	b, pl := testReadPastRetransmissions(t, r, x)
	if pt := b & mqttPacketMask; pt != mqttPacketSubAck {
		t.Fatalf("Expected SUBACK packet %x, got %x", mqttPacketSubAck, pt)
	}
	rpi, err := r.readUint16("packet identifier")
	if err != nil || rpi != pi {
		t.Fatalf("Error with packet identifier expected=%v got: %v err=%v", pi, rpi, err)
	}
	for i, rem := 0, pl-2; rem > 0; rem-- {
		qos, err := r.readByte("filter qos")
		if err != nil {
			t.Fatal(err)
		}
		if expected != nil && qos != expected[i] {
			t.Fatalf("For topic filter %q expected qos of %v, got %v", filters[i].filter, expected[i], qos)
		}
		i++
	}
}

// testUnsubPastRetransmissions is testMQTTUnsub on a connection that holds the unanswered
// exchange x.
func testUnsubPastRetransmissions(t testing.TB, pi uint16, c net.Conn, r *mqttReader, filters []*mqttFilter, x *testRetransmitted) {
	t.Helper()
	w := newMQTTWriter(0)
	pkLen := 2
	for _, f := range filters {
		pkLen += 2 + len(f.filter)
	}
	w.WriteByte(mqttPacketUnsub | mqttUnsubscribeFlags)
	w.WriteVarInt(pkLen)
	w.WriteUint16(pi)
	for _, f := range filters {
		w.WriteBytes([]byte(f.filter))
	}
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("Error writing UNSUBSCRIBE protocol: %v", err)
	}
	b, _ := testReadPastRetransmissions(t, r, x)
	if pt := b & mqttPacketMask; pt != mqttPacketUnsubAck {
		t.Fatalf("Expected UNSUBACK packet %x, got %x", mqttPacketUnsubAck, pt)
	}
	if rpi, err := r.readUint16("packet identifier"); err != nil || rpi != pi {
		t.Fatalf("UNSUBACK packet identifier: want %d, got %d (%v)", pi, rpi, err)
	}
}

// testFlushPastRetransmissions is testMQTTFlush on a connection that holds the unanswered
// exchange x.
func testFlushPastRetransmissions(t testing.TB, c net.Conn, r *mqttReader, x *testRetransmitted) {
	t.Helper()
	if _, err := c.Write([]byte{mqttPacketPing, 0}); err != nil {
		t.Fatalf("writing the packet: %v", err)
	}
	b, pl := testReadPastRetransmissions(t, r, x)
	if pt := b & mqttPacketMask; pt != mqttPacketPingResp {
		t.Fatalf("Expected ping response got %x", pt)
	}
	if pl != 0 {
		t.Fatalf("Expected PINGRESP length to be 0, got %v", pl)
	}
}

// testReadPubRelPastRetransmissions requires the first PUBREL of x after its PUBREC, read past
// exact retransmissions of its PUBLISH sent before the PUBREC was processed.
func testReadPubRelPastRetransmissions(t testing.TB, r *mqttReader, x *testRetransmitted) {
	t.Helper()
	b, _ := testReadPastRetransmissions(t, r, x)
	if pt := b & mqttPacketMask; pt != mqttPacketPubRel {
		t.Fatalf("Expected packet %x, got %x", mqttPacketPubRel, pt)
	}
	if rpi, err := r.readUint16("packet identifier"); err != nil || rpi != x.pi {
		t.Fatalf("Expected PI %v got: %v, err=%v", x.pi, rpi, err)
	}
}
