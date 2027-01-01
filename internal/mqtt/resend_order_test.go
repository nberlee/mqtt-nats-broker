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
	"fmt"
	"strings"
	"testing"
	"time"
)

// One walk orders the resends of both levels and shares the room among them: an earlier delivery goes first
// within its subscription, one of the other level waits until that one is out, and none that waits, or that can
// never be sent, takes a place. Each case is the deliveries in source order as subscription, level and state.
func TestResendTurnsAreTakenInOneOrder(t *testing.T) {
	for _, tc := range []struct {
		owed string // a2: subscription a at QoS 2, its payload read; -unread, -blocked, -late, -writing: on its way out
		room int
		want string // what goes, by place: s sent, r read, q asked for
	}{
		{"a2 a2 a2", 9, "s0 s1 s2"},
		{"a1 a1 a1", 9, "q0 q1 q2"},
		{"a1 a1 a1", 2, "q0 q1"},
		{"a2 a1", 9, "s0"},
		{"a1 a2", 9, "q0"},
		{"a1 a2 a1", 9, "q0"},
		{"a2-unread a2 a1", 9, "r0"},
		{"a2 a1 b1 b2 c2", 9, "s0 q2 s4"},
		{"a2 a1 b1", 1, "s0"},
		{"a2 a1 b1", 2, "s0 q2"}, // the one that waits takes no room
		{"a1 a2 b2", 1, "q0"},
		{"a2-blocked a1 b1", 1, "q2"},
		{"a2-blocked a2 b2", 1, "s2"},
		{"a2-writing a1 a2", 9, ""}, // the last one would overtake the one that waits
		{"a2-writing a1 b1", 1, "q2"},
		{"a2-writing a2 b1", 1, "s1"},
		{"a1-writing a2", 9, ""},
		{"a1-writing a1 a2", 9, "q1"},
		{"a1-writing b2", 1, "s1"},
		{"a1-late a2", 9, "s1 q0"},
		{"a1-late a2", 1, "s1"},
		{"a1-late a1 a2", 1, "q1"},
		{"a1-late b2", 0, ""},
		{"a2 a2", 0, ""},
	} {
		var owed []mqttOwedResend
		place := map[uint64]int{}
		for i, s := range strings.Fields(tc.owed) {
			o := mqttOwedResend{dur: s[:1], sseq: uint64(i) + 1}
			if s[1] == '2' {
				o.win = &mqttQoS2WinEntry{rec: mqttQoS2WindowEntry{U: o.dur, Q: o.sseq}, blocked: strings.HasSuffix(s, "-blocked")}
				if !strings.HasSuffix(s, "-unread") {
					o.win.frame = &mqttQoS2WinFrame{}
				}
			} else {
				o.late = strings.HasSuffix(s, "-late")
			}
			o.writing = strings.HasSuffix(s, "-writing")
			place[o.sseq] = i
			owed = append([]mqttOwedResend{o}, owed...) // the walk sorts them
		}
		turns := mqttTakeResendTurns(owed, tc.room)
		var got []string
		for _, e := range turns.send {
			got = append(got, fmt.Sprint("s", place[e.rec.Q]))
		}
		for _, e := range turns.read {
			got = append(got, fmt.Sprint("r", place[e.rec.Q]))
		}
		for _, o := range turns.ask {
			got = append(got, fmt.Sprint("q", place[o.sseq]))
		}
		want := map[string]bool{}
		for _, s := range strings.Fields(tc.want) {
			want[s] = true
		}
		ok := len(got) == len(want)
		for _, s := range got {
			ok = ok && want[s]
		}
		if !ok {
			t.Errorf("%q with room %d: %v go, want %q", tc.owed, tc.room, got, tc.want)
		}
	}
}

// The resends have the places this connection's own PUBLISHes leave of its Receive Maximum, and the session's own
// budget bounds them as well. Nothing that it was not sent takes one.
func TestResendsHaveTheRoomThisConnectionLeaves(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 100)
	for _, tc := range []struct {
		rmax, maxp, sent uint16
		want             int
	}{
		{5, 100, 0, 5}, {5, 100, 2, 3}, {1, 100, 1, 0}, {1, 100, 2, 0}, {0, 100, 1, 99}, {5, 3, 1, 2},
	} {
		w := r.withSendQuota(tc.rmax)
		r.sess.mu.Lock()
		r.sess.maxp = tc.maxp
		for pi := range tc.sent {
			w.quota.take(pi+1, 1, mqttDeferredKey{}, nil).close(true)
		}
		w.t.restore(mqttQoS2WindowEntry{S: mqttQoS2WinPublish, P: 90, N: mqttNewInflightNonce(), U: r.dur, Q: 90, D: 1}, "r", false)
		r.sess.pendingPublish = map[uint16]*mqttPending{91: mqttNewRestoredFastAllocation(r.dur, 91, mqttNewInflightNonce(), r.sess.gen)}
		if got := r.sess.resendRoomLocked(); got != tc.want {
			t.Errorf("Receive Maximum %d, budget %d, %d sent: room for %d, want %d", tc.rmax, tc.maxp, tc.sent, got, tc.want)
		}
		r.sess.mu.Unlock()
	}
}

// A QoS 1 resend out of its turn is withheld, and what its offer came with is how it is asked for: also one that
// could not be asked for before, its checkpoint naming no delivery of it. In its turn it goes.
func TestAQoS1ResendOutOfItsTurnIsAskedForLater(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 100)
	w := r.withSendQuota(1)
	r.sess.mu.Lock()
	defer r.sess.mu.Unlock()
	r.sess.restoredHintsReady = true
	first := w.t.restore(mqttQoS2WindowEntry{S: mqttQoS2WinPublish, P: 1, N: mqttNewInflightNonce(), U: r.dur, Q: 1, D: 1}, "r", false)
	ack := mqttNewRestoredFastAllocation(r.dur, 2, mqttNewInflightNonce(), r.sess.gen)
	r.sess.pendingPublish = map[uint16]*mqttPending{2: ack}
	r.sess.mapSourceLocked(r.dur, 2, 2)
	offer := testInflightAckSubject(r.dur, 2, 1)
	offered := func() (mqttSendToken, bool) {
		if pi, isNew := r.sess.trackPublishAs(r.dur, offer, mqttOfferOrigin{}, mqttRouteFast); pi != 2 || isNew {
			t.Fatalf("fixture: the offer is at identifier %d, new %v", pi, isNew)
		}
		return r.sess.beginSendLocked(r.c, 2, r.dur, 2)
	}
	if _, ok := offered(); ok {
		t.Fatal("it is sent ahead of an earlier delivery of its subscription")
	}
	if naks := r.sess.takeRestoredHintsLocked(); len(naks) != 0 {
		t.Fatalf("%q are asked for while the earlier one is not sent", naks)
	}
	first.gone = true // the other entry keeps the walk deciding
	w.t.changed(first)
	w.t.restore(mqttQoS2WindowEntry{S: mqttQoS2WinPublish, P: 3, N: mqttNewInflightNonce(), U: "another", Q: 3, D: 1}, "r", false)
	if naks := r.sess.takeRestoredHintsLocked(); len(naks) != 1 || naks[0] != offer {
		t.Fatalf("%q are asked for, want %q", naks, offer)
	}
	if naks := r.sess.takeRestoredHintsLocked(); len(naks) != 0 {
		t.Fatalf("%q are asked for a second time", naks)
	}
	// Refused once more, now for its place, it has lost no turn by the wait.
	w.quota.take(900, 1, mqttDeferredKey{}, nil).close(true)
	w.asked[mqttDeferredKey{jsDur: r.dur, sseq: 2}] = time.Now().Add(-time.Hour)
	if _, ok := offered(); ok {
		t.Fatal("it is sent with the Receive Maximum reached")
	}
	w.quota.answer(mqttPacketPubAck, 900, false)
	if naks := r.sess.takeRestoredHintsLocked(); len(naks) != 1 || naks[0] != offer {
		t.Fatalf("%q are asked for, want %q", naks, offer)
	}
	if at := w.asked[mqttDeferredKey{jsDur: r.dur, sseq: 2}]; time.Since(at) > time.Minute {
		t.Fatal("its turn still counts from before its offer came")
	}
	tok, ok := offered()
	if !ok || !w.quota.holds(2) {
		t.Fatalf("in its turn it is sent: %v, with a place: %v", ok, w.quota.holds(2))
	}
	tok.place.close(false)
	// And when no walk decides any more, the Receive Maximum still holds.
	ack.sendNonce = _EMPTY_
	delete(r.sess.sendsInFlight, 2)
	w.t.replaying = false
	w.quota.take(900, 1, mqttDeferredKey{}, nil).close(true)
	if _, ok := offered(); ok {
		t.Fatal("after the last resend an offer is sent past the Receive Maximum")
	}
}

// Between the writer's choice of a resend and its write an earlier delivery can turn up, such as a QoS 1 one
// whose identifier became free. The writer looks again, and the later one waits.
func TestAResendIsNotWrittenOutOfATurnItLost(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 100)
	w := &mqttQoS2Win{t: mqttNewQoS2WinTable("ten", r.sess.gen), cc: r.c, open: true, writing: true, reading: true}
	e := w.t.restore(mqttQoS2WindowEntry{S: mqttQoS2WinPublish, P: 2, N: mqttNewInflightNonce(), U: r.dur, Q: 2, D: 1}, "r", false)
	w.t.take(e, &mqttQoS2WinFrame{subject: "a", topic: []byte("a")})
	r.sess.mu.Lock()
	r.sess.win, r.sess.pendingPublish = w, map[uint16]*mqttPending{}
	chosen := r.sess.resendTurnsLocked().sends(e)
	r.sess.mu.Unlock()
	if !chosen {
		t.Fatal("fixture: the writer would not choose the resend")
	}
	mqttTestDenySubVerdictHook.Set(func(*client, string) (mqttSubDeliveryVerdict, bool) {
		r.sess.mu.Lock()
		defer r.sess.mu.Unlock()
		r.sess.pendingPublish[1] = mqttNewRestoredFastAllocation(r.dur, 1, mqttNewInflightNonce(), r.sess.gen)
		return mqttSubDeliverAllow, true
	})
	defer mqttTestDenySubVerdictHook.Set(nil)
	writes := 0 // begun; the rig's client has no connection that could finish one
	mqttTestWindowFrameHook.Set(func(*mqttSession, byte, uint16) { writes++ })
	defer mqttTestWindowFrameHook.Set(nil)
	r.sess.sendWindowPublish(w, r.c, e)
	if writes != 0 {
		t.Fatal("the later delivery was written ahead of the earlier one")
	}
	mqttTestDenySubVerdictHook.Set(nil)
	r.sess.mu.Lock()
	r.sess.pendingPublish[1].fast.hintExcluded = true // its message is gone
	r.sess.mu.Unlock()
	r.sess.sendWindowPublish(w, r.c, e)
	if writes != 1 {
		t.Fatalf("%d writes once nothing goes first, want 1", writes)
	}
}

// The walk ends with its last resend. A delivery the stream answered it does not hold can be offered after
// that, by a consumer that still counts it: the offer starts the walk again.
func TestAnOfferAfterTheLastResendIsSent(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 100)
	r.sess.mu.Lock()
	defer r.sess.mu.Unlock()
	w := &mqttQoS2Win{t: mqttNewQoS2WinTable("ten", r.sess.gen), cc: r.c, open: true, writing: true, reading: true} // neither runs
	r.sess.win = w
	e := w.t.restore(mqttQoS2WindowEntry{S: mqttQoS2WinPublish, P: 1, N: mqttNewInflightNonce(), U: r.dur, Q: 1, D: 1}, "r", false)
	e.gone = true
	w.t.changed(e)
	r.sess.kickWindowLocked(w)
	if r.sess.resendsTogetherLocked() {
		t.Fatal("fixture: the walk goes on with nothing left to send")
	}
	r.sess.offerToWindowLocked(r.dur, 1, testInflightAckSubject(r.dur, 1, 2), func() *mqttQoS2WinFrame { return &mqttQoS2WinFrame{} })
	if !r.sess.resendTurnsLocked().sends(e) {
		t.Fatal("the delivery has its message again and is not sent")
	}
}

// A restored QoS 1 delivery holds the window's resends behind it back until its section is over, however long
// that takes and also once its first byte is out: their client could get the later one first. Then they go on,
// without waiting for its PUBACK or for a checkpoint to land.
func TestAQoS1ResendBeingWrittenKeepsItsPlace(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 100)
	w := r.withSendQuota(0)
	r.sess.mu.Lock()
	r.sess.restoredHintsReady, w.reading = true, false
	e := w.t.restore(mqttQoS2WindowEntry{S: mqttQoS2WinPublish, P: 2, N: mqttNewInflightNonce(), U: r.dur, Q: 2, D: 1}, "r", false)
	first := mqttNewRestoredFastAllocation(r.dur, 1, mqttNewInflightNonce(), r.sess.gen)
	r.sess.pendingPublish = map[uint16]*mqttPending{1: first}
	r.sess.mapSourceLocked(r.dur, 1, 1)
	r.sess.trackPublishAs(r.dur, testInflightAckSubject(r.dur, 1, 1), mqttOfferOrigin{}, mqttRouteFast)
	tok, ok := r.sess.beginSendLocked(r.c, 1, r.dur, 1)
	if !ok {
		t.Fatal("fixture: the section does not open")
	}
	waits := func(when string) {
		t.Helper()
		if r.sess.kickWindowLocked(w); w.reading || len(r.sess.resendTurnsLocked().read) != 0 {
			t.Fatalf("the later delivery has its turn %s", when)
		}
	}
	waits("while the earlier one is being written")
	w.asked = map[mqttDeferredKey]time.Time{{jsDur: r.dur, sseq: 1}: time.Now().Add(-time.Hour)}
	waits("an AckWait later")
	first.fast.boundOn.Store(r.c.outBind)
	first.fast.bound.Store(true)
	waits("with the first byte of the earlier one out")
	first.fast.hintExcluded = true
	waits("with the earlier one's message gone")
	r.sess.mu.Unlock()
	r.sess.endPublishSend(r.c, 1, tok, mqttIntentNone, true)
	r.sess.mu.Lock()
	defer r.sess.mu.Unlock()
	if !w.reading && e.frame == nil && !e.gone {
		t.Fatal("nothing reads the message of the delivery whose turn it is")
	}
}

// A restored QoS 1 delivery that leaves without being sent, its source settled meanwhile, lets what waited behind it
// go on at once, not when its turn has passed.
func TestASettledQoS1ResendLetsTheWindowGoOn(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 100)
	w := r.withSendQuota(0)
	r.sess.mu.Lock()
	defer r.sess.mu.Unlock()
	r.sess.restoredHintsReady, w.reading = true, false
	w.t.restore(mqttQoS2WindowEntry{S: mqttQoS2WinPublish, P: 2, N: mqttNewInflightNonce(), U: r.dur, Q: 2, D: 1}, "r", false)
	r.sess.pendingPublish = map[uint16]*mqttPending{1: mqttNewRestoredFastAllocation(r.dur, 1, mqttNewInflightNonce(), r.sess.gen)}
	r.sess.mapSourceLocked(r.dur, 1, 1)
	if r.sess.kickWindowLocked(w); w.reading {
		t.Fatal("fixture: the later delivery does not wait")
	}
	r.sess.untrackPublishEntry(1, mqttUntrackUnanswered)
	if !w.reading {
		t.Fatal("nothing reads the message of the delivery whose turn it is")
	}
}
