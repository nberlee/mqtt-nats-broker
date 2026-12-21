//go:build mqtt_fulltests

package mqtt

import (
	"net"
	"testing"
	"time"
)

// testRetransmissionPeer is the broker side of a pipe: when request is set it first reads the
// client's request, then writes script.
func testRetransmissionPeer(t *testing.T, script []byte, request bool) (net.Conn, *mqttReader) {
	t.Helper()
	client, broker := net.Pipe()
	t.Cleanup(func() { client.Close(); broker.Close() })
	go func() {
		if request {
			buf := make([]byte, 256)
			if _, err := broker.Read(buf); err != nil {
				return
			}
		}
		if len(script) > 0 {
			_, _ = broker.Write(script)
		}
	}()
	return client, &mqttReader{reader: client}
}

func testRetransmissionPublish(flags byte, pi uint16, topic, payload string) []byte {
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketPub | flags)
	w.WriteVarInt(2 + len(topic) + 2 + len(payload))
	w.WriteString(topic)
	w.WriteUint16(pi)
	w.Write([]byte(payload))
	return w.Bytes()
}

func testRetransmissionPIPacket(pt byte, pi uint16) []byte {
	if pt == mqttPacketPubRel {
		pt |= 0x02 // PUBREL's fixed header flags are 0010 [MQTT-3.6.1-1]
	}
	return []byte{pt, 2, byte(pi >> 8), byte(pi)}
}

func testRetransmissionJoin(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func testRetransmissionRepeat(b []byte, n int) []byte {
	var out []byte
	for i := 0; i < n; i++ {
		out = append(out, b...)
	}
	return out
}

// TestRetransmissionReaderAdmitsOnlyExactCopiesWithinTheAllowance pins what a reply read past an
// unanswered exchange accepts: exact retransmissions of that exchange, no more than AckWait
// allows since its first offer, then the reply itself, intact.
func TestRetransmissionReaderAdmitsOnlyExactCopiesWithinTheAllowance(t *testing.T) {
	// A minute's AckWait keeps the allowance fixed for the test's whole run: since is 2.5
	// AckWaits back, so two retransmissions can have been sent, plus one in flight.
	const ackWait = time.Minute
	x := testRetransmitted{qos: 2, pi: 7, topic: "t", payload: "p", since: time.Now().Add(-5 * ackWait / 2), ackWait: ackWait}
	if got := x.allowance(time.Now()); got != 3 {
		t.Fatalf("fixture: allowance %d, want 3", got)
	}
	copyOf := testRetransmissionPublish(mqttPubQoS2|mqttPubFlagDup, 7, "t", "p")
	pubRel := testRetransmissionPIPacket(mqttPacketPubRel, 7)
	for _, tc := range []struct {
		name    string
		script  []byte
		refused bool
	}{
		{"the PUBREL alone", pubRel, false},
		{"three exact copies, then the PUBREL", testRetransmissionJoin(testRetransmissionRepeat(copyOf, 3), pubRel), false},
		{"one copy beyond the allowance", testRetransmissionJoin(testRetransmissionRepeat(copyOf, 4), pubRel), true},
		{"a copy under another identifier", testRetransmissionJoin(testRetransmissionPublish(mqttPubQoS2|mqttPubFlagDup, 8, "t", "p"), pubRel), true},
		{"a copy on another topic", testRetransmissionJoin(testRetransmissionPublish(mqttPubQoS2|mqttPubFlagDup, 7, "u", "p"), pubRel), true},
		{"a copy with another payload", testRetransmissionJoin(testRetransmissionPublish(mqttPubQoS2|mqttPubFlagDup, 7, "t", "q"), pubRel), true},
		{"a copy without DUP", testRetransmissionJoin(testRetransmissionPublish(mqttPubQoS2, 7, "t", "p"), pubRel), true},
		{"a copy with RETAIN", testRetransmissionJoin(testRetransmissionPublish(mqttPubQoS2|mqttPubFlagDup|mqttPubFlagRetain, 7, "t", "p"), pubRel), true},
		{"a copy at QoS 1", testRetransmissionJoin(testRetransmissionPublish(mqttPubQos1|mqttPubFlagDup, 7, "t", "p"), pubRel), true},
		{"a PUBLISH too short for its own topic", testRetransmissionJoin([]byte{mqttPacketPub | mqttPubQoS2 | mqttPubFlagDup, 1, 0}, pubRel), true},
		{"a PUBREL for another identifier", testRetransmissionPIPacket(mqttPacketPubRel, 8), true},
		{"another reply in the PUBREL's place", testRetransmissionPIPacket(mqttPacketPubRec, 7), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, r := testRetransmissionPeer(t, tc.script, false)
			xc := x // each case starts with nothing read
			failed := testRunRecorded(t, func(tb testing.TB) { testReadPubRelPastRetransmissions(tb, r, &xc) })
			if tc.refused && failed == "" {
				t.Fatalf("the read accepted %q", tc.name)
			}
			if !tc.refused && failed != "" {
				t.Fatalf("the read refused %q: %s", tc.name, failed)
			}
		})
	}
}

// TestRetransmissionReaderRepliesAreTheirOwn pins the SUBSCRIBE, UNSUBSCRIBE and PINGREQ reads
// past an unanswered exchange: each still requires its own reply, whole, after the copies.
func TestRetransmissionReaderRepliesAreTheirOwn(t *testing.T) {
	x := testRetransmitted{qos: 1, pi: 3, topic: "t", payload: "p", since: time.Now().Add(-time.Minute), ackWait: time.Minute}
	copyOf := testRetransmissionPublish(mqttPubQos1|mqttPubFlagDup, 3, "t", "p")
	subAck := []byte{mqttPacketSubAck, 3, 0, 5, 1}
	unsubAck := testRetransmissionPIPacket(mqttPacketUnsubAck, 6)
	for _, tc := range []struct {
		name    string
		script  []byte
		run     func(tb testing.TB, c net.Conn, r *mqttReader, x *testRetransmitted)
		refused bool
	}{
		{"SUBACK after a copy", testRetransmissionJoin(copyOf, subAck), func(tb testing.TB, c net.Conn, r *mqttReader, x *testRetransmitted) {
			testSubPastRetransmissions(tb, 5, c, r, []*mqttFilter{{filter: "t", qos: 1}}, []byte{1}, x)
		}, false},
		{"SUBACK for another identifier", testRetransmissionJoin(copyOf, []byte{mqttPacketSubAck, 3, 0, 4, 1}), func(tb testing.TB, c net.Conn, r *mqttReader, x *testRetransmitted) {
			testSubPastRetransmissions(tb, 5, c, r, []*mqttFilter{{filter: "t", qos: 1}}, []byte{1}, x)
		}, true},
		{"SUBACK granting another QoS", []byte{mqttPacketSubAck, 3, 0, 5, 0}, func(tb testing.TB, c net.Conn, r *mqttReader, x *testRetransmitted) {
			testSubPastRetransmissions(tb, 5, c, r, []*mqttFilter{{filter: "t", qos: 1}}, []byte{1}, x)
		}, true},
		{"UNSUBACK after a copy", testRetransmissionJoin(copyOf, unsubAck), func(tb testing.TB, c net.Conn, r *mqttReader, x *testRetransmitted) {
			testUnsubPastRetransmissions(tb, 6, c, r, []*mqttFilter{{filter: "t"}}, x)
		}, false},
		{"a PINGRESP in the UNSUBACK's place", []byte{mqttPacketPingResp, 0}, func(tb testing.TB, c net.Conn, r *mqttReader, x *testRetransmitted) {
			testUnsubPastRetransmissions(tb, 6, c, r, []*mqttFilter{{filter: "t"}}, x)
		}, true},
		{"PINGRESP after a copy", testRetransmissionJoin(copyOf, []byte{mqttPacketPingResp, 0}), func(tb testing.TB, c net.Conn, r *mqttReader, x *testRetransmitted) {
			testFlushPastRetransmissions(tb, c, r, x)
		}, false},
		{"a fresh PUBLISH before the PINGRESP", testRetransmissionJoin(testRetransmissionPublish(mqttPubQos1, 4, "t", "p"), []byte{mqttPacketPingResp, 0}), func(tb testing.TB, c net.Conn, r *mqttReader, x *testRetransmitted) {
			testFlushPastRetransmissions(tb, c, r, x)
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, r := testRetransmissionPeer(t, tc.script, true)
			xc := x
			failed := testRunRecorded(t, func(tb testing.TB) { tc.run(tb, c, r, &xc) })
			if tc.refused && failed == "" {
				t.Fatalf("the read accepted %q", tc.name)
			}
			if !tc.refused && failed != "" {
				t.Fatalf("the read refused %q: %s", tc.name, failed)
			}
		})
	}
}

// TestPubRelRepeatsAfterTheExchangeEndedAreBounded pins the flush after a completed QoS 2
// exchange: only exact PUBREL repeats of that exchange, no more than were written before it
// ended, then the PINGRESP.
func TestPubRelRepeatsAfterTheExchangeEndedAreBounded(t *testing.T) {
	const ackWait = time.Minute
	now := time.Now()
	p := testPubRelRepeats{pi: 7, pubRecAt: now.Add(-5 * ackWait / 2), endedAt: now, ackWait: ackWait}
	if got := p.allowance(); got != 3 {
		t.Fatalf("fixture: allowance %d, want 3", got)
	}
	seenOne := p
	seenOne.seen = 1
	repeat := testRetransmissionPIPacket(mqttPacketPubRel, 7)
	pingResp := []byte{mqttPacketPingResp, 0}
	for _, tc := range []struct {
		name    string
		script  []byte
		p       testPubRelRepeats
		refused bool
	}{
		{"the PINGRESP alone", pingResp, p, false},
		{"three repeats, then the PINGRESP", testRetransmissionJoin(testRetransmissionRepeat(repeat, 3), pingResp), p, false},
		{"one repeat beyond the allowance", testRetransmissionJoin(testRetransmissionRepeat(repeat, 4), pingResp), p, true},
		{"three repeats after one already read", testRetransmissionJoin(testRetransmissionRepeat(repeat, 3), pingResp), seenOne, true},
		{"a PUBREL for another identifier", testRetransmissionJoin(testRetransmissionPIPacket(mqttPacketPubRel, 8), pingResp), p, true},
		{"a PUBREL without its fixed header flags", testRetransmissionJoin([]byte{mqttPacketPubRel, 2, 0, 7}, pingResp), p, true},
		{"a PUBREL of the wrong length", testRetransmissionJoin([]byte{mqttPacketPubRel | 0x02, 3, 0, 7, 0}, pingResp), p, true},
		{"a retransmitted PUBLISH", testRetransmissionJoin(testRetransmissionPublish(mqttPubQoS2|mqttPubFlagDup, 7, "t", "p"), pingResp), p, true},
		{"a partial PUBREL and no PINGRESP", []byte{mqttPacketPubRel | 0x02, 2, 0}, p, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, r := testRetransmissionPeer(t, tc.script, true)
			failed := testRunRecorded(t, func(tb testing.TB) { testFlushPastPubRelRepeats(tb, c, r, tc.p) })
			if tc.refused && failed == "" {
				t.Fatalf("the flush accepted %q", tc.name)
			}
			if !tc.refused && failed != "" {
				t.Fatalf("the flush refused %q: %s", tc.name, failed)
			}
		})
	}
}

// TestRetransmissionAllowanceIsOneBudgetAcrossReplies pins that the allowance belongs to the
// exchange: copies read past one reply count against the next.
func TestRetransmissionAllowanceIsOneBudgetAcrossReplies(t *testing.T) {
	// One AckWait back: one retransmission can have been sent, plus one in flight.
	x := testRetransmitted{qos: 1, pi: 3, topic: "t", payload: "p", since: time.Now().Add(-time.Minute), ackWait: time.Minute}
	copyOf := testRetransmissionPublish(mqttPubQos1|mqttPubFlagDup, 3, "t", "p")
	pingResp := []byte{mqttPacketPingResp, 0}
	for _, tc := range []struct {
		name    string
		first   int
		second  int
		refused bool
	}{
		{"one copy before each of two replies", 1, 1, false},
		{"two copies before the first reply, one before the second", 2, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, broker := net.Pipe()
			t.Cleanup(func() { client.Close(); broker.Close() })
			go func() {
				buf := make([]byte, 64)
				for _, n := range []int{tc.first, tc.second} {
					if _, err := broker.Read(buf); err != nil {
						return
					}
					_, _ = broker.Write(testRetransmissionJoin(testRetransmissionRepeat(copyOf, n), pingResp))
				}
			}()
			r := &mqttReader{reader: client}
			xc := x
			failed := testRunRecorded(t, func(tb testing.TB) {
				testFlushPastRetransmissions(tb, client, r, &xc)
				testFlushPastRetransmissions(tb, client, r, &xc)
			})
			if tc.refused && failed == "" {
				t.Fatalf("the reads accepted %q", tc.name)
			}
			if !tc.refused && failed != "" {
				t.Fatalf("the reads refused %q: %s", tc.name, failed)
			}
		})
	}
}

// TestRetransmissionAllowanceCountsTheTestsOwnReads pins the handoff from a retransmission the
// test reads itself to a helper: a descriptor that counts it admits one copy fewer.
func TestRetransmissionAllowanceCountsTheTestsOwnReads(t *testing.T) {
	// One AckWait back: one retransmission can have been sent, plus one in flight.
	base := testRetransmitted{qos: 1, pi: 3, topic: "t", payload: "p", since: time.Now().Add(-time.Minute), ackWait: time.Minute}
	copyOf := testRetransmissionPublish(mqttPubQos1|mqttPubFlagDup, 3, "t", "p")
	pingResp := []byte{mqttPacketPingResp, 0}
	for _, tc := range []struct {
		name    string
		seen    int
		copies  int
		refused bool
	}{
		{"nothing read before, two copies", 0, 2, false},
		{"one read before, one copy", 1, 1, false},
		{"one read before, two copies", 1, 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, r := testRetransmissionPeer(t, testRetransmissionJoin(testRetransmissionRepeat(copyOf, tc.copies), pingResp), true)
			x := base
			x.seen = tc.seen
			failed := testRunRecorded(t, func(tb testing.TB) { testFlushPastRetransmissions(tb, c, r, &x) })
			if tc.refused && failed == "" {
				t.Fatalf("the read accepted %q", tc.name)
			}
			if !tc.refused && failed != "" {
				t.Fatalf("the read refused %q: %s", tc.name, failed)
			}
		})
	}
}
