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
	"strings"
	"testing"

	"github.com/nats-io/nats.go"
)

// A PUBLISH has its place in the send quota until the client's last answer: the PUBACK, a failing PUBREC or the
// PUBCOMP after its PUBREC (Spec5 [4.9]). A section gives back only the place it took, and only when it wrote
// nothing; an answer that comes before the section ends frees the place at that end.
func TestASendPlaceIsHeldUntilTheLastAnswer(t *testing.T) {
	const pi = 7
	for _, tc := range []struct {
		qos    byte
		fast   bool
		events string
		held   string // after each event: 1 held, 0 free
	}{
		{1, false, "wrote puback", "10"},
		{1, false, "puback wrote", "10"},
		{1, false, "unwritten", "0"},
		{1, false, "wrote pubrec failed pubcomp puback", "11110"},
		{1, false, "wrote repeat unwritten puback", "1110"},
		{1, false, "wrote unwritten puback", "110"}, // the section's second end changes nothing
		{2, false, "wrote pubrec pubcomp", "110"},
		{2, false, "wrote pubrec pubrec pubcomp pubcomp", "11100"},
		{2, false, "wrote failed", "10"},
		{2, false, "failed wrote", "10"},
		{2, false, "pubrec wrote pubcomp", "110"},
		{2, false, "wrote puback pubcomp pubrec pubcomp", "11110"},
		{2, false, "wrote repeat unwritten pubrec pubcomp", "11110"},
		{1, true, "first-byte wrote puback", "110"},
		{1, true, "first-byte puback wrote", "110"},
		{1, true, "puback first-byte wrote puback", "1110"}, // it came before the frame: an answer to nothing
		{1, true, "puback unwritten", "10"},
	} {
		q := mqttNewSendQuota()
		var fast *mqttFastAlloc
		if tc.fast {
			fast = &mqttFastAlloc{}
		}
		place, got := q.take(pi, tc.qos, mqttDeferredKey{}, fast), ""
		for _, ev := range strings.Fields(tc.events) {
			before, freed := q.used(), false
			switch ev {
			case "first-byte":
				fast.bound.Store(true)
			case "wrote", "unwritten":
				freed = place.close(ev == "wrote")
			case "repeat": // at MQTT 3.1.1: a section of its own, without a place of its own
				if place = q.take(pi, tc.qos, mqttDeferredKey{}, fast); place != nil {
					t.Errorf("QoS %d %q: a repeat took a second place", tc.qos, tc.events)
				}
			case "puback":
				freed = q.answer(mqttPacketPubAck, pi, false)
			case "pubrec", "failed":
				freed = q.answer(mqttPacketPubRec, pi, ev == "failed")
			case "pubcomp":
				freed = q.answer(mqttPacketPubComp, pi, false)
			default:
				t.Fatalf("no event %q", ev)
			}
			if freed != (q.used() < before) {
				t.Errorf("QoS %d %q: %q reports a freed place: %v", tc.qos, tc.events, ev, freed)
			}
			got += map[bool]string{true: "1", false: "0"}[q.holds(pi)]
		}
		if got != tc.held {
			t.Errorf("QoS %d, fast %v, %q: the place is held %s, want %s", tc.qos, tc.fast, tc.events, got, tc.held)
		}
	}
}

// withSendQuota gives the rig's connection the quota of a resume that restored exchanges of the window.
func (e *testInflightEnv) withSendQuota(rmax uint16) *mqttQoS2Win {
	e.sess.mu.Lock()
	defer e.sess.mu.Unlock()
	w := &mqttQoS2Win{t: mqttNewQoS2WinTable("ten", e.sess.gen), cc: e.c, open: true,
		writing: true, reading: true, quota: mqttNewSendQuota()} // neither goroutine runs
	e.sess.c, e.sess.win, e.sess.rmax = e.c, w, rmax
	return w
}

// Once the client's Receive Maximum is reached, no offer opens a send section, whether a hint asked for it or
// its AckWait brought it, whether its PUBLISH was sent before or only admitted by an earlier connection, and
// also after the last resend is out. It is asked for again when a place is free. A stored delivery has no offer
// that could bring it back: it goes, and counts.
func TestNoOfferIsSentPastTheReceiveMaximum(t *testing.T) {
	e := testNewInflightEnv(t, "client-send-quota")
	dur := e.sharedDur(t)
	sent := e.noneHeldEntry(t, dur)
	sseq := e.publishSource(t, dur)
	admitted := e.track(t, dur, sseq, 1)
	w := e.withSendQuota(1)
	e.sess.mu.Lock()
	defer e.sess.mu.Unlock()
	for _, pi := range []uint16{sent, admitted} {
		ack := e.sess.pendingPublish[pi]
		w.quota.take(900, 1, mqttDeferredKey{}, nil).close(true)
		if _, ok := e.sess.beginSendLocked(e.c, pi, ack.jsDur, ack.sseq); ok {
			t.Fatalf("identifier %d is sent with the Receive Maximum reached", pi)
		}
		if !e.sess.replayHintSelectableLocked(pi, ack) {
			t.Fatalf("nothing will ask for identifier %d again", pi)
		}
		if !e.sess.sendMayOpenLocked(e.c, 901, &mqttPending{kind: mqttPendingRetained, qos: 1}) {
			t.Fatal("a stored delivery is refused, which would close the connection")
		}
		w.quota.answer(mqttPacketPubAck, 900, false)
		tok, ok := e.sess.beginSendLocked(e.c, pi, ack.jsDur, ack.sseq)
		if !ok || !w.quota.holds(pi) || w.quota.used() != 1 {
			t.Fatalf("identifier %d with a place free: sent %v, %d places taken", pi, ok, w.quota.used())
		}
		tok.place.close(false)
	}
	// The session's own budget is no promise to the client, and a new delivery may pass it.
	e.sess.rmax, e.sess.maxp = 2, 1
	w.quota.take(900, 1, mqttDeferredKey{}, nil).close(true)
	if !e.sess.sendMayOpenLocked(e.c, admitted, e.sess.pendingPublish[admitted]) {
		t.Fatal("a delivery is refused for the session's own budget")
	}
}

// The place of a section and its hold on the identifier end in one step. Between the two another section of the
// delivery could open under the place the first one gives back, and two PUBLISHes would go out on one place.
func TestASectionEndsWithItsPlace(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 100)
	w := r.withSendQuota(1)
	if r.c.outBind == nil {
		r.c.outBind = &mqttConnBinding{}
	}
	const pi = 1
	r.sess.mu.Lock()
	ack := mqttNewRestoredFastAllocation(r.dur, 1, mqttNewInflightNonce(), r.sess.gen)
	r.sess.pendingPublish = map[uint16]*mqttPending{pi: ack}
	r.sess.mapSourceLocked(r.dur, 1, pi)
	r.sess.trackPublishAs(r.dur, testInflightAckSubject(r.dur, 1, 1), mqttOfferOrigin{}, mqttRouteFast)
	tok, ok := r.sess.beginSendLocked(r.c, pi, r.dur, 1)
	ack.fast.boundOn.Store(r.c.outBind)
	ack.fast.bound.Store(true) // its first byte is out
	r.sess.mu.Unlock()
	if !ok || tok.place == nil {
		t.Fatalf("fixture: the section opened %v, with place %v", ok, tok.place)
	}
	if err := r.c.mqttProcessPubAck(pi); err != nil { // answered before the write returned
		t.Fatalf("PUBACK: %v", err)
	}
	r.sess.mu.Lock()
	if !w.quota.holds(pi) {
		t.Error("the place is free while the PUBLISH is being written")
	}
	r.sess.mu.Unlock()
	looked := false
	// The section's end releases the lock and goes on to the source's acknowledgement, whose hook has it again.
	mqttTestSourceAckDropHook.Set(func(reply string) bool {
		if !strings.Contains(reply, "."+r.dur+".") {
			return false // the hook is the process's: another session's acknowledgement is not this section's
		}
		if looked = true; w.quota.holds(pi) {
			t.Error("the identifier's section is over and its place still held")
		}
		return false
	})
	defer mqttTestSourceAckDropHook.Set(nil)
	confirmed, err := r.s.nrc.Subscribe("$JS.ACK."+mqttStreamName+"."+r.dur+".>", func(m *nats.Msg) { _ = m.Respond(nil) })
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = confirmed.Unsubscribe() }()
	r.sess.endPublishSend(r.c, pi, tok, mqttIntentNone, true)
	if !looked {
		t.Fatal("fixture: nothing looked between the section's end and its continuation")
	}
}

// A section that outlives its connection gives its place back to that connection's quota, and never one the
// next connection gave the same identifier.
func TestASectionOfAnEarlierConnectionFreesNoPlace(t *testing.T) {
	e := testNewInflightEnv(t, "client-quota-per-connection")
	dur := e.sharedDur(t)
	pi := e.noneHeldEntry(t, dur)
	e.withSendQuota(1)
	e.sess.mu.Lock()
	ack := e.sess.pendingPublish[pi]
	tok, ok := e.sess.beginSendLocked(e.c, pi, ack.jsDur, ack.sseq)
	e.sess.mu.Unlock()
	if !ok || tok.place == nil {
		t.Fatalf("fixture: the section opened %v, with place %v", ok, tok.place)
	}
	next := e.withSendQuota(1)
	e.sess.mu.Lock()
	next.quota.take(pi, 1, mqttDeferredKey{}, nil).close(true)
	e.sess.mu.Unlock()
	e.sess.endPublishSend(e.c, pi, tok, mqttIntentNone, false)
	e.sess.mu.Lock()
	defer e.sess.mu.Unlock()
	if !next.quota.holds(pi) {
		t.Fatal("the next connection's place went with a section of the one before it")
	}
}
