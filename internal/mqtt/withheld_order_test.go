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

// The order of withheld offers (withheld_order.go), each interleaving forced under the session lock:
// a later source of an ordinary durable never goes ahead of an earlier withheld one, and nothing
// withheld waits for its AckWait while there is capacity.

package mqtt

import (
	"cmp"
	"encoding/base64"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"
	"weak"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nuid"
)

// testOrderRig is a session with one referenced durable and a tap on the NAKs its release passes send.
type testOrderRig struct {
	*testInflightEnv
	t    *testing.T
	dur  string
	naks *nats.Subscription
}

func newTestOrderRig(t *testing.T, dur string, capacity uint16, with ...func(*Options)) *testOrderRig {
	t.Helper()
	e := testNewInflightEnv(t, "client-order-"+nuid.Next(), with...)
	if dur == _EMPTY_ {
		dur = e.sess.idHash + "_" + nuid.Next()
	}
	naks, err := e.s.nrc.SubscribeSync("$JS.ACK." + mqttStreamName + "." + dur + ".>")
	if err != nil {
		t.Fatalf("subscribing to the durable's ack subjects: %v", err)
	}
	if err := e.s.nrc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	e.sess.mu.Lock()
	testReferenceDurableLocked(e.sess, dur)
	e.sess.c, e.sess.maxp = e.c, capacity
	e.sess.mu.Unlock()
	return &testOrderRig{testInflightEnv: e, t: t, dur: dur, naks: naks}
}

func (r *testOrderRig) key(sseq uint64) mqttDeferredKey { return mqttDeferredKey{r.dur, sseq} }

// offer is one arrival of sseq at the allocation gate; it reports whether it was allocated.
func (r *testOrderRig) offer(sseq uint64, deliveries int, route mqttAllocationRoute) bool {
	r.t.Helper()
	r.sess.mu.Lock()
	defer r.sess.mu.Unlock()
	reply := testInflightAckSubject(r.dur, sseq, deliveries)
	pi, isNew := r.sess.trackPublishAs(r.dur, reply, mqttOfferOrigin{}, route)
	if pi != 0 && isNew && route == mqttRouteWindow {
		r.sess.admitToWindowLocked(r.sess.win, pi, r.dur, reply, &mqttQoS2WinFrame{})
	}
	return pi != 0 && isNew
}

// free adds capacity for n and returns the sources the freed slots NAK, in order, without sending.
func (r *testOrderRig) free(n uint16) []uint64 {
	r.t.Helper()
	r.sess.mu.Lock()
	defer r.sess.mu.Unlock()
	r.sess.maxp += n
	return testNakedSources(r.t, r.sess.deferredNaksLocked())
}

// sent returns the sources NAKed on the wire until nothing came for a while, in ascending order: the
// passes send off the lock, so their mutual order is not fixed.
func (r *testOrderRig) sent() []uint64 {
	r.t.Helper()
	var subjects []string
	for {
		m, err := r.naks.NextMsg(300 * time.Millisecond)
		if err != nil {
			break
		}
		subjects = append(subjects, m.Subject)
	}
	out := testNakedSources(r.t, subjects)
	slices.Sort(out)
	return out
}

// openFastRoute lets the durable's fresh QoS 1 offers onto the fast path: its source judged safe on
// this binding, and a checkpoint with nothing uncovered.
func (r *testOrderRig) openFastRoute() {
	r.sess.mu.Lock()
	defer r.sess.mu.Unlock()
	r.sess.fastSources = map[string]*mqttFastSourceVerdict{r.dur: {binding: weak.Make(r.c), state: mqttFastSourceSafe}}
	r.sess.fastCkWriterLocked().unread = false
}

func testNakedSources(t *testing.T, subjects []string) []uint64 {
	t.Helper()
	out := []uint64{}
	for _, s := range subjects {
		sseq, _, _, _, _ := ackReplyInfo(s)
		if sseq == 0 {
			t.Fatalf("%q names no source", s)
		}
		out = append(out, sseq)
	}
	return out
}

func (r *testOrderRig) wantSources(what string, got []uint64, want ...uint64) {
	r.t.Helper()
	if !slices.Equal(got, want) {
		r.t.Fatalf("%s: %v, want %v", what, got, want)
	}
}

// An offer withheld at the in-flight cap is NAKed when a slot frees, and a later offer that arrives
// before it is back finds the slot free. It waits, on either route, and follows the earlier one.
func TestAnOfferWaitsBehindOneWithheldAtTheReceiveMaximum(t *testing.T) {
	for name, route := range map[string]mqttAllocationRoute{"register": mqttRouteRegister, "fast": mqttRouteFast} {
		t.Run(name, func(t *testing.T) {
			r := newTestOrderRig(t, _EMPTY_, 1)
			if route == mqttRouteFast {
				r.openFastRoute()
			}
			if !r.offer(1, 1, route) || r.offer(2, 1, route) {
				t.Fatal("fixture: want source 1 allocated and source 2 withheld at the cap")
			}
			r.wantSources("NAKed by the freed slot", r.free(1), 2)
			if r.offer(3, 1, route) {
				t.Fatal("source 3 was allocated ahead of source 2, withheld at the cap and on its way back")
			}
			if !r.offer(2, 2, route) {
				t.Fatal("source 2 came back to a free slot and was not allocated")
			}
			r.wantSources("NAKed by the next freed slot", r.free(1), 3)
			if !r.offer(3, 2, route) {
				t.Fatal("source 3 was not allocated after source 2")
			}
		})
	}
}

// A shared group's re-offer may go to another member and never reach this session, so an offer
// withheld at the cap holds back no later one.
func TestASharedOfferHasNoPlaceAtTheReceiveMaximum(t *testing.T) {
	r := newTestOrderRig(t, mqttSharedConsumerDurablePrefix+nuid.Next(), 1)
	if !r.offer(1, 1, mqttRouteRegister) || r.offer(2, 1, mqttRouteRegister) {
		t.Fatal("fixture: want source 1 allocated and source 2 withheld at the cap")
	}
	r.wantSources("NAKed by the freed slot", r.free(1), 2)
	if !r.offer(3, 1, mqttRouteRegister) {
		t.Fatal("source 3 waits behind an offer that may have gone to another member")
	}
}

// From its message's expiry on, a withheld offer is owed no delivery and its NAK may be answered by
// nothing: it neither holds a later offer back nor takes a freed slot from one.
func TestAnExpiredWithheldOfferHoldsNothingBack(t *testing.T) {
	now := time.Now()
	clock := func() time.Time { return now }
	mqttTestExpiryNowV.Store(&clock)
	t.Cleanup(func() { mqttTestExpiryNowV.Store(nil) })
	props := []byte{5, mqttPropMessageExpiry, 0, 0, 0, 5}

	t.Run("a standing marker", func(t *testing.T) {
		r := newTestOrderRig(t, _EMPTY_, 1)
		if !r.offer(1, 1, mqttRouteRegister) || r.offer(2, 1, mqttRouteRegister) || r.offer(3, 1, mqttRouteRegister) {
			t.Fatal("fixture: want source 1 allocated, 2 and 3 withheld at the cap")
		}
		r.sess.mu.Lock()
		r.sess.noteWithheldExpiryLocked(r.key(2), mqttMessageExpiresAt(props, now.Add(-5*time.Second).UnixNano()))
		r.sess.mu.Unlock()
		r.wantSources("NAKed by one freed slot", r.free(1), 2, 3)
	})
	for _, age := range []time.Duration{4 * time.Second, 5 * time.Second} {
		t.Run("NAKed, stored "+age.String()+" ago", func(t *testing.T) {
			r := newTestOrderRig(t, _EMPTY_, 1)
			if !r.offer(1, 1, mqttRouteRegister) || r.offer(2, 1, mqttRouteRegister) {
				t.Fatal("fixture: want source 1 allocated and source 2 withheld at the cap")
			}
			r.sess.mu.Lock()
			r.sess.noteWithheldExpiryLocked(r.key(2), mqttMessageExpiresAt(props, now.Add(-age).UnixNano()))
			r.sess.mu.Unlock()
			r.wantSources("NAKed by the freed slot", r.free(1), 2)
			if got, want := r.offer(3, 1, mqttRouteRegister), age >= 5*time.Second; got != want {
				t.Fatalf("source 3 allocated = %v behind a message of 5 s expiry stored %v ago, want %v", got, age, want)
			}
		})
	}
}

// An offer held only by markers that stand although there is capacity has a release pass run for them,
// not at once: whatever refused them may still refuse. Behind one already on its way, or one the fast
// path will release, a pass would only repeat at every return.
func TestAHeldOfferAsksForTheOnesItWaitsFor(t *testing.T) {
	withhold := func(t *testing.T, r *testOrderRig, fast bool) {
		t.Helper()
		r.sess.mu.Lock()
		defer r.sess.mu.Unlock()
		record := r.sess.recordWithheldAttemptLocked
		if fast {
			record = r.sess.recordFastWithheldLocked
		}
		if out := record(r.dur, 2, testInflightAckSubject(r.dur, 2, 1), mqttOfferOrigin{}); out != mqttWithheldRecorded {
			t.Fatalf("fixture: source 2 was not recorded: %v", out)
		}
	}
	// due: a pass is scheduled before the places there are end of themselves.
	due := func(r *testOrderRig) bool {
		r.sess.mu.Lock()
		defer r.sess.mu.Unlock()
		wake := r.sess.withheldWake
		return wake != nil && time.Until(wake.at) < r.sess.ackWaitForDurableLocked(r.dur)-mqttWithheldRetry
	}
	t.Run("a standing marker", func(t *testing.T) {
		r := newTestOrderRig(t, _EMPTY_, 10)
		withhold(t, r, false)
		if r.offer(3, 1, mqttRouteRegister) {
			t.Fatal("source 3 was allocated ahead of the withheld source 2")
		}
		r.wantSources("NAKed at once", r.sent())
		time.Sleep(mqttWithheldRetry)
		r.wantSources("NAKed after the retry delay", r.sent(), 2, 3)
	})
	t.Run("one on its way", func(t *testing.T) {
		r := newTestOrderRig(t, _EMPTY_, 10)
		withhold(t, r, false)
		r.wantSources("fixture: NAKed", r.free(0), 2)
		if r.offer(3, 1, mqttRouteRegister) || due(r) {
			t.Fatalf("source 3 allocated ahead of the NAKed source 2, or a pass is due: %v", due(r))
		}
	})
	t.Run("one the fast path withheld", func(t *testing.T) {
		r := newTestOrderRig(t, _EMPTY_, 10)
		withhold(t, r, true)
		if r.offer(3, 1, mqttRouteRegister) || due(r) {
			t.Fatalf("source 3 allocated ahead of the withheld source 2, or a pass is due: %v", due(r))
		}
	})
}

// Behind an offer the fast path would withhold again, no pass asks for a later one either: it would come
// back only to wait. The earlier one's expiry ends that, although its condition stands.
func TestAnOfferBehindABlockedFastOneIsAskedForAtItsExpiry(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 10)
	r.openFastRoute()
	r.sess.mu.Lock()
	v := r.sess.fastSources[r.dur]
	v.state, v.at = mqttFastSourceUnsafe, time.Now().Add(time.Hour) // stands: no later offer judges it again
	expires := time.Now().Add(time.Second)
	pi, _ := r.sess.trackFastPublish(r.dur, testInflightAckSubject(r.dur, 2, 1), mqttOfferOrigin{expires: expires.UnixNano()})
	r.sess.mu.Unlock()
	if pi != 0 || r.offer(3, 1, mqttRouteRegister) {
		t.Fatal("want source 2 withheld by its consumer's verdict, and source 3 held behind it")
	}
	r.wantSources("NAKed while source 2 stands", r.free(0))
	m, err := r.naks.NextMsg(5 * time.Second)
	if err != nil {
		t.Fatalf("nothing was asked for within 5 s of source 2's expiry: %v", err)
	}
	if early := time.Until(expires); early > 0 {
		t.Fatalf("%s was asked for %v before source 2 expired", m.Subject, early)
	}
	r.wantSources("NAKed after the first at the expiry", r.sent(), 3)
	if !r.offer(3, 2, mqttRouteRegister) {
		t.Fatal("source 3 is still held behind an expired offer")
	}
}

// A QoS 2 offer behind a QoS 1 one the closed checkpoint withheld waits for it, on one durable.
func TestAnOfferWaitsBehindOneTheCheckpointWithheld(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 10)
	r.openFastRoute()
	r.sess.mu.Lock()
	r.sess.fastCk.unread = true
	r.sess.mu.Unlock()
	if r.offer(2, 1, mqttRouteFast) || r.offer(3, 1, mqttRouteRegister) {
		t.Fatal("want source 2 withheld by the closed checkpoint, and source 3 held behind it")
	}
	r.openFastRoute()
	r.wantSources("NAKed once the checkpoint is open", r.free(0), 2, 3)
	if r.offer(3, 2, mqttRouteRegister) || !r.offer(2, 2, mqttRouteFast) {
		t.Fatal("want source 3 held behind source 2, which is on its way, and source 2 allocated")
	}
	r.wantSources("NAKed by source 2's return", r.sent(), 3)
}

// A full QoS 2 window withholds what comes. A release pass then asks for as many as fit and leaves the
// rest: an offer that returned to a window without room would be withheld and asked for at every landing.
func TestAFullWindowAsksOnlyForTheOffersItHasRoomFor(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 10)
	r.openFastRoute()
	entry := mqttQoS2WindowEntryWorstCase(len(r.dur))
	r.sess.mu.Lock()
	w := &mqttQoS2Win{t: mqttNewQoS2WinTable("ten", "gen"), cc: r.c, open: true, writing: true, reading: true} // no writer or reader runs
	w.t.bytes = mqttQoS2WindowMaxBytes
	r.sess.win = w
	r.sess.mu.Unlock()
	for sseq := uint64(1); sseq <= 4; sseq++ {
		if r.offer(sseq, 1, mqttRouteWindow) {
			t.Fatalf("source %d entered a full window", sseq)
		}
	}
	r.wantSources("NAKed while the window is full", r.free(0))
	r.sess.mu.Lock()
	w.t.bytes -= 2 * entry
	r.sess.mu.Unlock()
	r.wantSources("NAKed with room for two", r.free(0), 1, 2)
	if !r.offer(1, 2, mqttRouteWindow) || !r.offer(2, 2, mqttRouteWindow) {
		t.Fatal("an offer was asked for and refused by a window that has room for it")
	}
}

// A resumed session sends what its window restored before any later message of the subscription. One given
// up, and one whose message is gone, will never be sent, so nothing waits for them.
func TestAnOfferWaitsBehindARestoredWindowDeliveryThatIsStillOwed(t *testing.T) {
	for name, route := range map[string]mqttAllocationRoute{"QoS 2": mqttRouteWindow, "QoS 1": mqttRouteFast} {
		t.Run(name, func(t *testing.T) { testWaitsBehindARestoredWindowDelivery(t, route) })
	}
}

func testWaitsBehindARestoredWindowDelivery(t *testing.T, route mqttAllocationRoute) {
	r := newTestOrderRig(t, _EMPTY_, 10)
	r.openFastRoute()
	w := &mqttQoS2Win{t: mqttNewQoS2WinTable("ten", "gen"), cc: r.c, open: true, writing: true, reading: true} // no writer or reader runs
	e := w.t.restore(mqttQoS2WindowEntry{S: mqttQoS2WinPublish, P: 7, N: mqttNewInflightNonce(), U: r.dur, Q: 1, D: 1}, "reply", false)
	r.sess.mu.Lock()
	r.sess.win = w
	r.sess.mu.Unlock()
	if r.offer(2, 1, route) {
		t.Fatal("source 2 overtook the restored delivery of source 1")
	}
	r.wantSources("NAKed while source 1 is owed", r.free(0))
	for name, ends := range map[string]func(){
		"sent":     func() { e.sentOn = &mqttConnBinding{}; w.t.changed(e) },
		"gone":     func() { e.gone = true; w.t.changed(e) },
		"given up": func() { e.rec.S = mqttQoS2WinGivenUp; w.t.changed(e) },
	} {
		r.sess.mu.Lock()
		was := *e
		ends()
		holds := w.t.holdsLater(r.dur, 2)
		counted := e.kinds
		*e = was
		e.kinds = counted // as the tally has it, so that it follows the entry back
		w.t.changed(e)
		r.sess.mu.Unlock()
		if holds {
			t.Errorf("%s: the restored delivery still holds source 2 back", name)
		}
	}
	r.sess.mu.Lock()
	e.sentOn = &mqttConnBinding{}
	w.t.changed(e)
	r.sess.mu.Unlock()
	r.wantSources("NAKed once source 1 was sent", r.free(0), 2)
	if !r.offer(2, 2, route) {
		t.Fatal("source 2 was not taken after source 1")
	}
}

// A QoS 2 PUBLISH whose record has not landed is not written. A QoS 1 offer of a later message that stopped
// waiting for it is withheld, with capacity free, and asked for again without another packet's help.
func TestAQoS1OfferWaitsBehindAnUnwrittenWindowDelivery(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 10)
	r.openFastRoute()
	w := &mqttQoS2Win{t: mqttNewQoS2WinTable("ten", "gen"), cc: r.c, open: true, writing: true, reading: true} // no writer or reader runs
	r.sess.mu.Lock()
	r.sess.win = w
	r.sess.mu.Unlock()
	if !r.offer(1, 1, mqttRouteWindow) {
		t.Fatal("source 1 was not taken by an empty window")
	}
	for deliveries := 1; deliveries <= 2; deliveries++ {
		if r.offer(2, deliveries, mqttRouteFast) {
			t.Fatal("source 2 overtook source 1, whose PUBLISH is not written")
		}
		m, err := r.naks.NextMsg(5 * time.Second)
		if err != nil {
			t.Fatalf("nothing asks for source 2 again: %v", err)
		}
		r.wantSources("NAKed by the retry", testNakedSources(t, []string{m.Subject}), 2)
	}
	r.sess.mu.Lock()
	for _, e := range w.t.byPI {
		e.frame = nil // written
		w.t.changed(e)
	}
	r.sess.mu.Unlock()
	if !r.offer(2, 3, mqttRouteFast) {
		t.Fatal("source 2 was not taken after source 1 was written")
	}
}

// The offer does not reach that refusal while the write before it is only a moment away: its callback waits
// until the PUBLISH is written. Withheld instead, it would cost a mixed backlog a round trip to JetStream
// for nearly every QoS 1 message, and each one behind it another.
func TestAQoS1OfferWaitsForTheWriteOfTheDeliveryBeforeIt(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 10)
	r.openFastRoute()
	w := &mqttQoS2Win{t: mqttNewQoS2WinTable("ten", "gen"), cc: r.c, open: true, writing: true, reading: true} // no writer or reader runs
	r.sess.mu.Lock()
	r.sess.win = w
	r.sess.mu.Unlock()
	if !r.offer(1, 1, mqttRouteWindow) {
		t.Fatal("source 1 was not taken by an empty window")
	}
	sub := &subscription{client: r.c, mqtt: &mqttSub{qos: 2, jsDur: r.dur}}
	waited := make(chan struct{})
	go func() {
		defer close(waited)
		r.sess.awaitWindowPublishes(r.c, sub, 1, testInflightAckSubject(r.dur, 2, 1), newDeliveryLifecycle(r.sess, r.c))
	}()
	select {
	case <-waited:
		t.Fatal("source 2 did not wait for the PUBLISH of source 1")
	case <-time.After(200 * time.Millisecond):
	}
	r.sess.mu.Lock()
	for _, e := range w.t.byPI {
		e.frame = nil // written
		w.t.changed(e)
	}
	r.sess.mu.Unlock()
	select {
	case <-waited:
	case <-time.After(mqttPhaseGateWaitFor(r.c) / 2):
		t.Fatal("source 2 still waits after the PUBLISH of source 1 was written")
	}
	if !r.offer(2, 1, mqttRouteFast) {
		t.Fatal("source 2 was not taken after source 1 was written")
	}
}

// JetStream refusing every admission of two durables is asked again once per retry delay. The end of a
// refused admission's custody is a release pass, and so is an offer's return: neither asks for what a
// refusal just withheld, on this durable or on the other, nor for what waits behind it.
func TestRefusedAdmissionsOfTwoDurablesWaitForTheRetryDelay(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 10)
	other := r.sess.idHash + "_" + nuid.Next()
	naks, err := r.s.nrc.SubscribeSync("$JS.ACK." + mqttStreamName + ".>")
	if err != nil {
		t.Fatal(err)
	}
	if err := r.s.nrc.Flush(); err != nil {
		t.Fatal(err)
	}
	// Sources 1 and 3 are one durable's, 2 and 4 the other's, all refused before: 1 and 4 are on their
	// way back, 2 and 3 still withheld.
	durs, admissions := []string{r.dur, other}, 0
	r.sess.mu.Lock()
	testReferenceDurableLocked(r.sess, other)
	for sseq := uint64(1); sseq <= 4; sseq++ {
		dur := durs[sseq%2]
		r.sess.recordWithheldAttemptLocked(dur, sseq, testInflightAckSubject(dur, sseq, 1), mqttOfferOrigin{})
		r.sess.noteAdmissionRefusedLocked(dur, sseq)
	}
	r.sess.takeMarkerLocked(mqttDeferredKey{durs[1], 1})
	r.sess.takeMarkerLocked(mqttDeferredKey{durs[0], 4})
	r.sess.mu.Unlock()
	arrive := func(k mqttDeferredKey) {
		r.sess.mu.Lock()
		var nonce string
		pi, isNew := r.sess.trackPublish(k.jsDur, testInflightAckSubject(k.jsDur, k.sseq, 1), mqttOfferOrigin{})
		if isNew {
			nonce = r.sess.pendingPublish[pi].regNonce
			if !r.sess.openAdmissionCustodyLocked(r.sess.gen, pi, nonce) {
				t.Error("fixture: the admission's custody was not opened")
			}
		}
		r.sess.mu.Unlock()
		if isNew {
			admissions++
			r.sess.abandonInflightRegister(mqttLicenceOf(r.c), pi, k.jsDur, k.sseq, nonce)
			r.sess.finishAdmissionCustody(r.sess.gen, nonce)
		}
	}
	arrive(mqttDeferredKey{durs[1], 1})
	arrive(mqttDeferredKey{durs[0], 4})
	for end := time.Now().Add(mqttWithheldRetry * 3 / 2); time.Now().Before(end); {
		var back []mqttDeferredKey
		for wait := 50 * time.Millisecond; ; wait = 5 * time.Millisecond {
			m, err := naks.NextMsg(wait)
			if err != nil {
				break
			}
			sseq, _, _, _, _ := ackReplyInfo(m.Subject)
			back = append(back, mqttDeferredKey{durs[sseq%2], sseq})
		}
		slices.SortFunc(back, func(a, b mqttDeferredKey) int { return cmp.Compare(a.sseq, b.sseq) })
		for _, k := range back {
			arrive(k)
		}
	}
	if admissions != 3 {
		t.Fatalf("%d admissions tried in one and a half retry delays, want 3: source 1's return, and one per durable after a delay", admissions)
	}
}

// A refused offer is left alone for the retry delay, and only it and what waits behind it are.
func TestARefusedAdmissionIsLeftAloneForTheRetryDelay(t *testing.T) {
	// refuse has the admission of sseq refused before its first attempt, so no custody ends for it.
	refuse := func(t *testing.T, r *testOrderRig, sseq uint64, expires int64) {
		t.Helper()
		r.sess.mu.Lock()
		pi, isNew := r.sess.trackPublish(r.dur, testInflightAckSubject(r.dur, sseq, 1), mqttOfferOrigin{expires: expires})
		if pi == 0 || !isNew {
			r.sess.mu.Unlock()
			t.Fatalf("fixture: source %d was not allocated", sseq)
		}
		nonce := r.sess.pendingPublish[pi].regNonce
		r.sess.mu.Unlock()
		r.sess.abandonInflightRegister(mqttLicenceOf(r.c), pi, r.dur, sseq, nonce)
	}
	t.Run("between other offers", func(t *testing.T) {
		r := newTestOrderRig(t, _EMPTY_, 10)
		refuse(t, r, 2, 0)
		r.sess.mu.Lock()
		// An earlier offer the cap withheld is not behind it.
		r.sess.recordWithheldAttemptLocked(r.dur, 1, testInflightAckSubject(r.dur, 1, 1), mqttOfferOrigin{})
		r.sess.mu.Unlock()
		if r.offer(3, 1, mqttRouteRegister) {
			t.Fatal("source 3 was allocated ahead of the refused source 2")
		}
		r.wantSources("NAKed by a freed slot", r.free(1), 1)
		if !r.offer(1, 2, mqttRouteRegister) {
			t.Fatal("source 1 came back to a free slot and was not allocated")
		}
		r.wantSources("NAKed before the retry delay", r.sent())
		time.Sleep(mqttWithheldRetry)
		r.wantSources("NAKed after the retry delay", r.sent(), 2, 3)
		r.sess.mu.Lock()
		defer r.sess.mu.Unlock()
		if n := len(r.sess.deferredRefused); n != 0 {
			t.Fatalf("%d refusals are still noted for offers that were asked for", n)
		}
	})
	t.Run("with no other event", func(t *testing.T) {
		r := newTestOrderRig(t, _EMPTY_, 10)
		refuse(t, r, 2, 0)
		r.wantSources("NAKed before the retry delay", r.sent())
		time.Sleep(mqttWithheldRetry)
		r.wantSources("NAKed after the retry delay", r.sent(), 2)
	})
	t.Run("by the pass after a sooner one", func(t *testing.T) {
		r := newTestOrderRig(t, _EMPTY_, 10)
		r.sess.mu.Lock()
		r.sess.wakeWithheldInLocked(100 * time.Millisecond) // the one timer of the session, already due
		r.sess.mu.Unlock()
		refuse(t, r, 2, 0)
		r.wantSources("NAKed by the sooner pass", r.sent())
		time.Sleep(mqttWithheldRetry)
		r.wantSources("NAKed after the retry delay", r.sent(), 2)
	})
	t.Run("expired", func(t *testing.T) {
		r := newTestOrderRig(t, _EMPTY_, 10)
		refuse(t, r, 2, 1)
		r.wantSources("NAKed by a freed slot", r.free(1), 2)
	})
	t.Run("on another connection", func(t *testing.T) {
		r := newTestOrderRig(t, _EMPTY_, 10)
		refuse(t, r, 2, 0)
		r.sess.resendPendingRedelivery(r.c, nil)
		r.wantSources("NAKed by the resume", r.sent(), 2)
	})
	t.Run("of a shared group", func(t *testing.T) {
		r := newTestOrderRig(t, mqttSharedConsumerDurablePrefix+nuid.Next(), 10)
		refuse(t, r, 2, 0)
		r.wantSources("NAKed for the other members", r.free(1), 2)
	})
}

// What waits behind an offer on its way is asked for until that one is late, and then only when it is
// back or its place ends: until then the later ones would come back to wait for it at every pass.
func TestNothingIsAskedForBehindALateReturn(t *testing.T) {
	other := "other_" + nuid.Next()
	// late has source 3 on its way since ago, 5 withheld behind it, and 2 and another durable's 9 withheld.
	late := func(t *testing.T, ago, ackWait time.Duration) *testOrderRig {
		t.Helper()
		r := newTestOrderRig(t, _EMPTY_, 10)
		r.sess.mu.Lock()
		testReferenceDurableLocked(r.sess, other)
		for _, cc := range r.sess.cons {
			cc.AckWait = ackWait
		}
		r.sess.recordWithheldAttemptLocked(r.dur, 3, testInflightAckSubject(r.dur, 3, 1), mqttOfferOrigin{})
		r.sess.takeMarkerLocked(r.key(3))
		r.sess.deferredNaked[r.key(3)] = time.Now().Add(-ago)
		r.sess.mu.Unlock()
		if r.offer(5, 1, mqttRouteRegister) {
			t.Fatal("fixture: source 5 was allocated ahead of source 3, which is on its way")
		}
		r.sess.mu.Lock()
		r.sess.recordWithheldAttemptLocked(r.dur, 2, testInflightAckSubject(r.dur, 2, 1), mqttOfferOrigin{})
		r.sess.recordWithheldAttemptLocked(other, 9, testInflightAckSubject(other, 9, 1), mqttOfferOrigin{})
		r.sess.mu.Unlock()
		return r
	}
	t.Run("not late yet", func(t *testing.T) {
		r := late(t, mqttWithheldRetry/4, time.Minute)
		r.wantSources("NAKed by a pass", r.free(0), 2, 5, 9)
		if r.offer(5, 2, mqttRouteRegister) {
			t.Fatal("source 5 was allocated ahead of source 3")
		}
		r.wantSources("NAKed by the next pass", r.free(0), 5)
	})
	t.Run("late", func(t *testing.T) {
		r := late(t, mqttWithheldRetry, time.Minute)
		r.wantSources("NAKed by a pass", r.free(0), 2, 9)
		if !r.offer(2, 2, mqttRouteRegister) || r.offer(5, 2, mqttRouteRegister) || r.offer(7, 1, mqttRouteRegister) {
			t.Fatal("want source 2 allocated, 5 and 7 held behind source 3")
		}
		r.wantSources("NAKed by a pass after their return", r.free(0))
		// Another one on its way since just now does not hide the late one, nor is it one.
		r.sess.mu.Lock()
		r.sess.recordWithheldAttemptLocked(r.dur, 6, testInflightAckSubject(r.dur, 6, 1), mqttOfferOrigin{})
		r.sess.takeMarkerLocked(r.key(6))
		r.sess.mu.Unlock()
		r.wantSources("NAKed with source 6 on its way too", r.free(0))
		if !r.offer(3, 2, mqttRouteRegister) {
			t.Fatal("source 3 came back to a free slot and was not allocated")
		}
		r.wantSources("NAKed by source 3's return", r.sent(), 5, 7)
	})
	t.Run("two late ones", func(t *testing.T) {
		r := late(t, mqttWithheldRetry, time.Minute)
		r.sess.mu.Lock()
		r.sess.recordWithheldAttemptLocked(r.dur, 6, testInflightAckSubject(r.dur, 6, 1), mqttOfferOrigin{})
		r.sess.takeMarkerLocked(r.key(6))
		r.sess.deferredNaked[r.key(6)] = time.Now().Add(-mqttWithheldRetry)
		r.sess.mu.Unlock()
		if r.offer(7, 1, mqttRouteRegister) {
			t.Fatal("fixture: source 7 was allocated ahead of 3 and 6")
		}
		r.wantSources("NAKed by a pass", r.free(0), 2, 9)
		if !r.offer(2, 2, mqttRouteRegister) || !r.offer(3, 2, mqttRouteRegister) {
			t.Fatal("want sources 2 and 3 allocated at their return")
		}
		r.wantSources("NAKed by source 3's return", r.sent(), 5)
	})
	t.Run("late and expired", func(t *testing.T) {
		r := late(t, mqttWithheldRetry, time.Minute)
		r.sess.mu.Lock()
		r.sess.noteWithheldExpiryLocked(r.key(3), 1)
		r.sess.mu.Unlock()
		r.wantSources("NAKed by a pass", r.free(0), 2, 5, 9)
	})
	t.Run("late, then withheld again", func(t *testing.T) {
		r := late(t, mqttWithheldRetry, time.Minute)
		r.wantSources("NAKed by a pass", r.free(0), 2, 9)
		r.sess.mu.Lock()
		maxp := r.sess.maxp
		r.sess.maxp = 0
		r.sess.mu.Unlock()
		if r.offer(3, 2, mqttRouteRegister) {
			t.Fatal("fixture: source 3 was allocated with no slot free")
		}
		r.wantSources("NAKed by the next freed slots", r.free(maxp), 3, 5)
	})
	t.Run("until its AckWait", func(t *testing.T) {
		const ackWait = mqttWithheldRetry * 2
		r := late(t, 0, ackWait)
		time.Sleep(mqttWithheldRetry / 2) // source 2's place ends later than source 3's
		r.wantSources("NAKed by a pass", r.free(0), 2, 5, 9)
		if r.offer(5, 2, mqttRouteRegister) {
			t.Fatal("source 5 was allocated ahead of sources 2 and 3")
		}
		start := time.Now() // from here on nothing happens in the session
		m, err := r.naks.NextMsg(ackWait * 2)
		if err != nil {
			t.Fatalf("source 5 was not asked for within two AckWaits: %v", err)
		}
		r.wantSources("NAKed first", testNakedSources(t, []string{m.Subject}), 5)
		if got := time.Since(start); got < ackWait*9/10 {
			t.Fatalf("source 5 was asked for after %v, before source 2's place ended (AckWait %v)", got, ackWait)
		}
		if !r.offer(5, 3, mqttRouteRegister) {
			t.Fatal("source 5 was not allocated after the places ahead of it ended")
		}
	})
	t.Run("an AckWait shorter than late", func(t *testing.T) {
		r := late(t, mqttWithheldRetry*3/2, time.Minute)
		r.sess.mu.Lock()
		for _, cc := range r.sess.cons {
			cc.AckWait = mqttWithheldRetry / 2
		}
		r.sess.mu.Unlock()
		r.wantSources("NAKed by a pass", r.free(0), 2, 5, 9)
	})
}

// Two release passes send their NAKs off the lock, so the later source can come back first. It is
// withheld behind the earlier one, whose return must then ask for it: the client may send nothing.
func TestAnOvertakenReofferIsAskedForAgain(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 1)
	if !r.offer(1, 1, mqttRouteRegister) || r.offer(2, 1, mqttRouteRegister) || r.offer(3, 1, mqttRouteRegister) {
		t.Fatal("fixture: want source 1 allocated, 2 and 3 withheld at the cap")
	}
	r.wantSources("NAKed by the first freed slot", r.free(1), 2)
	r.wantSources("NAKed by the second freed slot", r.free(1), 3)
	if r.offer(3, 2, mqttRouteRegister) {
		t.Fatal("source 3 was allocated ahead of source 2, which is on its way back")
	}
	r.wantSources("NAKed while source 2 is on its way", r.sent())
	if !r.offer(2, 2, mqttRouteRegister) {
		t.Fatal("source 2 came back to a free slot and was not allocated")
	}
	r.wantSources("NAKed by source 2's return", r.sent(), 3)
}

// The offer that returns need not be the last on its way: one held behind it is asked for as soon as
// nothing ahead of that one is, whatever later offers are still to come.
func TestAReturnReleasesTheNextOfferWhileALaterOneIsOnItsWay(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 1)
	if !r.offer(1, 1, mqttRouteRegister) || r.offer(2, 1, mqttRouteRegister) || r.offer(3, 1, mqttRouteRegister) ||
		r.offer(4, 1, mqttRouteRegister) {
		t.Fatal("fixture: want source 1 allocated, the others withheld at the cap")
	}
	r.wantSources("NAKed by the freed slots", r.free(4), 2, 3, 4)
	if r.offer(3, 2, mqttRouteRegister) || !r.offer(2, 2, mqttRouteRegister) {
		t.Fatal("want source 3 held behind source 2, and source 2 allocated")
	}
	r.wantSources("NAKed by source 2's return with source 4 on its way", r.sent(), 3)
}

// While no client is bound no timer runs a pass, and the resume arms it again for what came due.
func TestTheReleaseTimerStopsWithTheConnectionAndResumesWithIt(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 1)
	r.sess.mu.Lock()
	r.sess.recordWithheldAttemptLocked(r.dur, 2, testInflightAckSubject(r.dur, 2, 1), mqttOfferOrigin{})
	r.sess.c = nil
	r.sess.wakeWithheldInLocked(time.Millisecond)
	r.sess.mu.Unlock()
	r.wantSources("NAKed with no client bound", r.sent())
	r.sess.mu.Lock()
	armed := r.sess.withheldWake != nil
	r.sess.receiptPressureGen, r.sess.receiptPressureUntil = r.sess.gen, time.Now().Add(500*time.Millisecond)
	r.sess.c = r.c
	r.sess.mu.Unlock()
	if armed {
		t.Fatal("the timer was armed again with no client bound")
	}
	r.sess.resendPendingRedelivery(r.c, nil) // takes nothing under the pressure
	m, err := r.naks.NextMsg(5 * time.Second)
	if err != nil {
		t.Fatalf("source 2 was not asked for within 5 s of the resume: %v", err)
	}
	r.wantSources("NAKed after the resume", testNakedSources(t, []string{m.Subject}), 2)
}

// An offer that came back and is withheld again, by whichever gate, is no longer on its way, and it
// keeps its place.
func TestAReofferWithheldAgainKeepsItsPlace(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 1)
	if !r.offer(1, 1, mqttRouteRegister) || r.offer(2, 1, mqttRouteRegister) {
		t.Fatal("fixture: want source 1 allocated and source 2 withheld at the cap")
	}
	r.wantSources("NAKed by the freed slot", r.free(1), 2)
	r.sess.mu.Lock()
	defer r.sess.mu.Unlock()
	r.sess.recordWithheldAttemptLocked(r.dur, 2, testInflightAckSubject(r.dur, 2, 2), mqttOfferOrigin{})
	if hold := r.sess.orderHoldLocked(r.dur, 3); !hold.marker || hold.naked {
		t.Fatalf("source 2 withheld again holds source 3 back as %+v, want a standing marker only", hold)
	}
}

// All later offers have arrived when the NAKed one expires, and the client sends nothing more: the
// expiry itself has them asked for.
func TestAnExpiryReleasesWhatWaitedBehindIt(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 1)
	if !r.offer(1, 1, mqttRouteRegister) {
		t.Fatal("fixture: source 1 was not allocated")
	}
	r.sess.mu.Lock()
	expires := time.Now().Add(time.Second)
	r.sess.trackPublish(r.dur, testInflightAckSubject(r.dur, 2, 1), mqttOfferOrigin{expires: expires.UnixNano()})
	r.sess.mu.Unlock()
	r.wantSources("NAKed by the freed slot", r.free(1), 2)
	if r.offer(3, 1, mqttRouteRegister) {
		t.Fatal("source 3 was allocated ahead of source 2, which is on its way back")
	}
	m, err := r.naks.NextMsg(5 * time.Second)
	if err != nil {
		t.Fatalf("source 3 was not asked for within 5 s of source 2's expiry: %v", err)
	}
	r.wantSources("NAKed at the expiry", testNakedSources(t, []string{m.Subject}), 3)
	if early := time.Until(expires); early > 0 {
		t.Fatalf("source 3 was asked for %v before source 2 expired", early)
	}
	if !r.offer(3, 2, mqttRouteRegister) {
		t.Fatal("source 3 is still held behind an expired offer")
	}
}

// Receipt pressure refuses every fresh allocation and NAKs nothing while it lasts. A refused offer
// keeps the place it had, and the end of the pressure asks for it.
func TestReceiptPressureKeepsAWithheldOffersPlace(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 1)
	if !r.offer(1, 1, mqttRouteRegister) || r.offer(2, 1, mqttRouteRegister) {
		t.Fatal("fixture: want source 1 allocated and source 2 withheld at the cap")
	}
	r.wantSources("NAKed by the freed slot", r.free(1), 2)
	press := func(until time.Time) {
		r.sess.mu.Lock()
		defer r.sess.mu.Unlock()
		r.sess.receiptPressureGen, r.sess.receiptPressureUntil = r.sess.gen, until
	}
	press(time.Now().Add(time.Hour))
	if r.offer(2, 2, mqttRouteRegister) {
		t.Fatal("fixture: source 2 was allocated under receipt pressure")
	}
	r.wantSources("NAKed under receipt pressure", r.free(0))
	press(time.Now().Add(-time.Second))
	if r.offer(3, 1, mqttRouteRegister) {
		t.Fatal("source 3 was allocated ahead of source 2, refused under receipt pressure")
	}
	press(time.Now().Add(500 * time.Millisecond))
	r.sess.mu.Lock()
	r.sess.wakeWithheldInLocked(time.Millisecond) // due inside the pressure: it moves to its end
	r.sess.mu.Unlock()
	time.Sleep(500 * time.Millisecond)
	r.wantSources("NAKed at the pressure's end, for one free unit", r.sent(), 2)
}

// A resume takes its share of the markers through the same selector: an expired one spends no unit,
// and none is asked for again by a later pass.
func TestAResumeAsksForAWithheldOfferOnce(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 1)
	r.sess.mu.Lock()
	r.sess.recordWithheldAttemptLocked(r.dur, 2, testInflightAckSubject(r.dur, 2, 1), mqttOfferOrigin{expires: 1})
	r.sess.recordWithheldAttemptLocked(r.dur, 3, testInflightAckSubject(r.dur, 3, 1), mqttOfferOrigin{})
	r.sess.recordWithheldAttemptLocked(r.dur, 4, testInflightAckSubject(r.dur, 4, 1), mqttOfferOrigin{})
	r.sess.mu.Unlock()
	r.sess.resendPendingRedelivery(r.c, nil)
	r.wantSources("NAKed by a resume with one unit", r.sent(), 2, 3)
	r.wantSources("NAKed by the next freed slot", r.free(1), 4)
}

// An allocation taken back gives its source back to the session, which keeps its place: an abandoned
// admission, one the receipt budget refused, and one that found no identifier.
func TestAnAllocationTakenBackKeepsItsPlace(t *testing.T) {
	for name, takeBack := range map[string]func(*testOrderRig, uint16, string){
		"abandoned": func(r *testOrderRig, pi uint16, nonce string) {
			r.sess.abandonInflightRegister(mqttLicenceOf(r.c), pi, r.dur, 2, nonce)
		},
		"refused by the receipt budget": func(r *testOrderRig, pi uint16, nonce string) {
			r.sess.releaseUnsubmittedAllocation(mqttLicenceOf(r.c), r.sess.gen, "unused", pi, r.dur, 2, nonce)
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newTestOrderRig(t, _EMPTY_, 10)
			r.sess.mu.Lock()
			if r.sess.custody == nil {
				r.sess.custody = newMQTTCustodyLedger(r.sess.gen)
			}
			pi, _ := r.sess.trackPublish(r.dur, testInflightAckSubject(r.dur, 2, 1), mqttOfferOrigin{})
			nonce := r.sess.pendingPublish[pi].regNonce
			r.sess.mu.Unlock()
			takeBack(r, pi, nonce)
			r.sess.mu.Lock()
			excluded := r.sess.slotExclusionInstLocked(pi) != 0
			r.sess.mu.Unlock()
			if want := name == "abandoned"; excluded != want {
				t.Fatalf("fixture: identifier excluded: %v, want %v", excluded, want)
			}
			if r.offer(3, 1, mqttRouteRegister) {
				t.Fatal("source 3 was allocated ahead of source 2, whose allocation was taken back")
			}
		})
	}
	t.Run("no identifier", func(t *testing.T) {
		r := newTestOrderRig(t, _EMPTY_, 1)
		if !r.offer(1, 1, mqttRouteRegister) || r.offer(2, 1, mqttRouteRegister) {
			t.Fatal("fixture: want source 1 allocated and source 2 withheld at the cap")
		}
		r.wantSources("NAKed by the freed slot", r.free(1), 2)
		incomplete := func(v bool) {
			r.sess.mu.Lock()
			defer r.sess.mu.Unlock()
			r.sess.piSpaceIncomplete = v
		}
		incomplete(true)
		if r.offer(2, 2, mqttRouteRegister) {
			t.Fatal("fixture: source 2 was allocated without an identifier space")
		}
		incomplete(false)
		if r.offer(3, 1, mqttRouteRegister) {
			t.Fatal("source 3 was allocated ahead of source 2, which found no identifier")
		}
		r.wantSources("NAKed by the next pass", r.free(1), 2, 3)
	})
}

// A discarded fast allocation (its message expired before a frame of it was consumed) frees its slot
// with no acknowledgement of the client's: what waited for the slot, on any durable, is asked for.
func TestADiscardedFastAllocationReleasesWhatWaitedForItsSlot(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 1)
	r.openFastRoute()
	r.sess.mu.Lock()
	r.sess.fastCk.retrying = true // no checkpoint write starts: a landed one runs a pass of its own
	other := r.sess.idHash + "_" + nuid.Next()
	r.sess.fastSources[other] = r.sess.fastSources[r.dur]
	pi, _ := r.sess.trackFastPublish(other, testInflightAckSubject(other, 1, 1), mqttOfferOrigin{})
	r.sess.mu.Unlock()
	if pi == 0 || r.offer(2, 1, mqttRouteFast) {
		t.Fatal("fixture: want one durable's source allocated and the other's withheld at the cap")
	}
	r.sess.discardUnsentDelivery(r.c, pi, nil, mqttLicenceOf(r.c), testInflightAckSubject(other, 1, 1))
	r.wantSources("NAKed by the discard", r.sent(), 2)
}

// A withheld source can already be past its first transmission (its re-offer was withheld before the
// resume restored the window that has it past PUBREC): its next offer goes to its exchange's owner, and
// nothing later waits for it any more.
func TestAWithheldSourcePastPubRecEndsItsPlaceWhenItReturns(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 10)
	reply := testInflightAckSubject(r.dur, 2, 1)
	w := &mqttQoS2Win{t: mqttNewQoS2WinTable("ten", "gen"), cc: r.c, open: true, writing: true, reading: true} // no writer or reader runs
	r.sess.mu.Lock()
	r.sess.recordWithheldAttemptLocked(r.dur, 2, reply, mqttOfferOrigin{})
	w.t.restore(mqttQoS2WindowEntry{S: mqttQoS2WinReleased, P: 77, N: nuid.Next(), U: r.dur, Q: 2, D: 1, O: 1}, reply, false)
	r.sess.win = w
	r.sess.mu.Unlock()
	r.wantSources("NAKed by a release pass", r.free(0), 2)
	if r.offer(3, 1, mqttRouteRegister) {
		t.Fatal("fixture: want source 3 held behind source 2")
	}
	r.sess.mu.Lock()
	owned, _ := r.sess.offerToWindowLocked(r.dur, 2, testInflightAckSubject(r.dur, 2, 2), nil)
	r.sess.mu.Unlock()
	if !owned {
		t.Fatal("fixture: want source 2 left to its PUBREL-phase owner")
	}
	r.wantSources("NAKed by source 2's return", r.sent(), 3)
	if !r.offer(3, 2, mqttRouteRegister) {
		t.Fatal("source 3 still waits for a source past PUBREC")
	}
}

// A marker the displaced connection's subscription records between the resume's cutoff and its pass is
// left to that subscription's drain: asked for while it stands, the offer could only return to it.
func TestAResumeLeavesAMarkerRecordedAfterItsCutoff(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 10)
	pred := &client{}
	sub := &subscription{client: pred, mqtt: &mqttSub{qos: 1, jsDur: r.dur, drain: &mqttDetachDrain{}}}
	r.sess.testDrainAtDetach.Store(&mqttDrainAtDetachTestHooks{cutoff: func(*client) {
		r.sess.mu.Lock()
		defer r.sess.mu.Unlock()
		if out := r.sess.recordWithheldAttemptLocked(r.dur, 2, testInflightAckSubject(r.dur, 2, 1), mqttOriginOf(sub, pred)); out != mqttWithheldRecorded {
			t.Errorf("fixture: the late offer decided %v, want recorded", out)
		}
		r.sess.recordWithheldAttemptLocked(r.dur, 3, testInflightAckSubject(r.dur, 3, 1), mqttOfferOrigin{})
	}})
	defer r.sess.testDrainAtDetach.Store(nil)
	r.sess.resendPendingRedelivery(r.c, nil)
	r.sess.mu.Lock()
	r.sess.stopWithheldWakeLocked()
	_, late := r.sess.deferredLate[r.key(2)]
	r.sess.mu.Unlock()
	if !late {
		t.Fatal("the late marker is gone, or was not tagged")
	}
	r.wantSources("NAKed by the resume", r.sent(), 3)
}

// A timer callback that already started when its pass was replaced or withdrawn does nothing.
func TestAReplacedReleaseTimerRunsNoPass(t *testing.T) {
	for name, replace := range map[string]func(*testOrderRig){
		"by a sooner one": func(r *testOrderRig) { r.sess.wakeWithheldInLocked(time.Hour) },
		"by another generation": func(r *testOrderRig) {
			r.sess.resetForReuseLocked(mqttRetirementPermit{tr: r.sess.leases}, mqttNewSessGen(), 0)
			testReferenceDurableLocked(r.sess, r.dur)
			r.sess.c = r.c
		},
		"by an abandonment": func(r *testOrderRig) {
			r.sess.abandonLocked()
			r.sess.abandoned = false // what stopped it is the withdrawal, not this flag
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newTestOrderRig(t, _EMPTY_, 10)
			r.sess.mu.Lock()
			r.sess.wakeWithheldInLocked(2 * time.Hour)
			started := r.sess.withheldWake
			replace(r)
			now := r.sess.withheldWake
			r.sess.recordWithheldAttemptLocked(r.dur, 2, testInflightAckSubject(r.dur, 2, 1), mqttOfferOrigin{})
			r.sess.mu.Unlock()
			if now == started {
				t.Fatal("the pass was not replaced")
			}
			r.sess.wakeWithheld(started)
			r.wantSources("NAKed by the replaced callback", r.sent())
			r.sess.mu.Lock()
			defer r.sess.mu.Unlock()
			if r.sess.withheldWake != now {
				t.Fatal("the replaced callback changed the scheduled pass")
			}
			r.sess.stopWithheldWakeLocked()
		})
	}
}

// A callback that holds a later offer and the NAKed one it would wait for takes the NAKed one first, so
// both are delivered by it, in their order: the later one is not withheld behind an offer that is here.
// Every other offer stays as it arrived: a re-offer of a source that was not withheld, and a shared
// group's.
func TestOneCallbackTakesAReturnedOfferAheadOfLaterOnes(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 10)
	r.openFastRoute()
	w := &mqttQoS2Win{t: mqttNewQoS2WinTable("ten", "gen"), cc: r.c, open: true, writing: true, reading: true} // no writer or reader runs
	r.sess.mu.Lock()
	r.sess.win = w
	r.sess.recordWithheldAttemptLocked(r.dur, 2, testInflightAckSubject(r.dur, 2, 1), mqttOfferOrigin{})
	r.sess.mu.Unlock()
	r.wantSources("fixture: NAKed", r.free(0), 2)
	hdr := []byte("NATS/1.0\r\n" + mqttNatsHeader + ":2\r\n\r\n")
	msg := append(slices.Clone(hdr), "m"...)
	sub := &subscription{client: r.c, mqtt: &mqttSub{qos: 2, jsDur: r.dur}, held: []mqttHeldOffer{
		{subject: mqttStreamSubjectPrefix + "foo", reply: testInflightAckSubject(r.dur, 3, 1), rmsg: msg, hdr: len(hdr)}}}
	pc := &client{kind: JETSTREAM}
	pc.pa.hdr = len(hdr)
	mqttDeliverMsgCbQoS12(sub, pc, nil, mqttStreamSubjectPrefix+"foo", testInflightAckSubject(r.dur, 2, 2), msg)
	r.sess.mu.Lock()
	taken := slices.SortedFunc(maps.Values(w.t.byPI), func(a, b *mqttQoS2WinEntry) int { return cmp.Compare(a.admitted, b.admitted) })
	var entered []uint64
	for _, e := range taken {
		entered = append(entered, e.rec.Q)
	}
	r.sess.mu.Unlock()
	if !slices.Equal(entered, []uint64{2, 3}) {
		t.Fatalf("sources 3 and 2, in one callback, entered the window as %v, want 2 and then 3", entered)
	}

	shared := mqttSharedConsumerDurablePrefix + nuid.Next()
	r.sess.mu.Lock()
	for _, k := range []mqttDeferredKey{{r.dur, 6}, {r.dur, 8}, {shared, 6}} {
		r.sess.recordWithheldAttemptLocked(k.jsDur, k.sseq, testInflightAckSubject(k.jsDur, k.sseq, 1), mqttOfferOrigin{})
	}
	r.sess.mu.Unlock()
	for dur, want := range map[string][]uint64{r.dur: {6, 7, 8, 9, 5}, shared: {7, 9, 5, 8, 6}} {
		var run []mqttHeldOffer
		for _, sseq := range []uint64{7, 9, 5, 8, 6} { // 5 is a re-offer that was not withheld
			run = append(run, mqttHeldOffer{reply: testInflightAckSubject(dur, sseq, 1)})
		}
		r.sess.orderHeldRun(run)
		var got []uint64
		for _, h := range run {
			sseq, _, _, _, _ := ackReplyInfo(h.reply)
			got = append(got, sseq)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("a run of %s became %v, want %v", dur, got, want)
		}
	}
}

// An offer no callback processed, its lifecycle ended or its lease refused, keeps its message's expiry:
// asked for by the resume and gone from the stream, it holds the later one back until then, not for an
// AckWait.
func TestAnUnprocessedOfferHoldsNothingBackPastItsExpiry(t *testing.T) {
	for name, stop := range map[string]func(*testOrderRig, *subscription, *client, []byte, string){
		"lifecycle ended": func(r *testOrderRig, sub *subscription, pc *client, msg []byte, reply string) {
			r.sess.mu.Lock()
			r.sess.c = nil // the connection no longer serves the session
			r.sess.mu.Unlock()
			mqttDeliverMsgCbQoS12(sub, pc, nil, mqttStreamSubjectPrefix+"foo", reply, msg)
		},
		"lease refused": func(r *testOrderRig, sub *subscription, pc *client, msg []byte, reply string) {
			r.sess.leases.close()
			r.sess.leasedHandler(mqttDeliverMsgCbQoS12, true)(sub, pc, nil, mqttStreamSubjectPrefix+"foo", reply, msg)
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newTestOrderRig(t, _EMPTY_, 10)
			r.c.mqtt.tracker = r.sess.leases
			sub := &subscription{client: r.c, mqtt: &mqttSub{qos: 2, jsDur: r.dur}}
			hdr := []byte("NATS/1.0\r\n" + mqttNatsHeader + ":2\r\n" + mqttNatsHeaderProps + ":" +
				base64.StdEncoding.EncodeToString([]byte{5, mqttPropMessageExpiry, 0, 0, 0, 2}) + "\r\n\r\n")
			pc := &client{kind: JETSTREAM}
			pc.pa.hdr = len(hdr)
			stored := time.Now()
			reply := fmt.Sprintf("$JS.ACK.%s.%s.1.2.1.%d.0", mqttStreamName, r.dur, stored.UnixNano())
			stop(r, sub, pc, append(slices.Clone(hdr), "m"...), reply)
			r.sess.mu.Lock()
			_, withheld := r.sess.deferred[r.key(2)]
			r.sess.c = r.c
			r.sess.mu.Unlock()
			if !withheld {
				t.Fatal("fixture: the unprocessed offer left no marker")
			}
			r.sess.resendPendingRedelivery(r.c, nil)
			r.wantSources("NAKed by the resume", r.sent(), 2)
			if r.offer(3, 1, mqttRouteRegister) {
				t.Fatal("source 3 was allocated ahead of source 2, which is on its way back")
			}
			// Every NAK is answered: one that comes before the expiry finds source 2's place standing.
			for deadline, n := stored.Add(6*time.Second), 2; ; n++ {
				m, err := r.naks.NextMsg(time.Until(deadline))
				if err != nil {
					t.Fatalf("source 3 was not allocated within 6 s, with source 2 expired after 2: %v", err)
				}
				r.wantSources("NAKed", testNakedSources(t, []string{m.Subject}), 3)
				if r.offer(3, n, mqttRouteRegister) {
					break
				}
			}
			if d := time.Since(stored); d < 2*time.Second {
				t.Fatalf("source 3 was allocated %v after source 2 was stored, before its expiry", d)
			}
		})
	}
}

// A displaced connection's offer decided after the resume read the markers is NAKed at once, to the
// connection that serves now. It keeps its place there.
func TestALateNAKedOfferKeepsItsPlace(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 10)
	pred := &client{}
	sub := &subscription{client: pred, mqtt: &mqttSub{qos: 1, jsDur: r.dur, drain: &mqttDetachDrain{claimed: true, issued: true}}}
	r.sess.resendPendingRedelivery(r.c, nil)
	r.sess.mu.Lock()
	out := r.sess.recordWithheldAttemptLocked(r.dur, 2, testInflightAckSubject(r.dur, 2, 1), mqttOriginOf(sub, pred))
	r.sess.mu.Unlock()
	if out != mqttWithheldNAKOwed {
		t.Fatalf("fixture: the late offer decided %v, want NAK-owed", out)
	}
	if r.offer(3, 1, mqttRouteRegister) {
		t.Fatal("source 3 was allocated ahead of source 2, which is on its way back")
	}
	if !r.offer(2, 2, mqttRouteRegister) {
		t.Fatal("source 2 came back and was not allocated")
	}
	r.wantSources("NAKed by source 2's return", r.sent(), 3)
	if !r.offer(3, 2, mqttRouteRegister) {
		t.Fatal("source 3 came back and was not allocated")
	}

	// A re-offer the successor withheld at its cap left a marker. The late NAK takes it over: a release
	// pass does not ask for the same source again.
	r.sess.mu.Lock()
	r.sess.recordWithheldAttemptLocked(r.dur, 6, testInflightAckSubject(r.dur, 6, 2), mqttOfferOrigin{})
	out = r.sess.recordWithheldAttemptLocked(r.dur, 6, testInflightAckSubject(r.dur, 6, 1), mqttOriginOf(sub, pred))
	r.sess.mu.Unlock()
	if out != mqttWithheldNAKOwed {
		t.Fatalf("fixture: the late offer of a withheld source decided %v, want NAK-owed", out)
	}
	r.wantSources("NAKed by a pass while the late NAK is on its way", r.free(0))
	if !r.offer(6, 3, mqttRouteRegister) {
		t.Fatal("source 6 came back and was not allocated")
	}

	// One the successor delivered and acknowledged is owed nothing and gets no place.
	r.sess.mu.Lock()
	r.sess.recordAckedSourceLocked(r.dur, 7)
	out = r.sess.recordWithheldAttemptLocked(r.dur, 7, testInflightAckSubject(r.dur, 7, 1), mqttOriginOf(sub, pred))
	r.sess.mu.Unlock()
	if out != mqttWithheldRefused {
		t.Fatalf("the late offer of an acknowledged source decided %v, want refused", out)
	}
	if !r.offer(8, 1, mqttRouteRegister) {
		t.Fatal("source 8 waits behind source 7, which was acknowledged")
	}

	// One whose message expires on its way ends its place there.
	origin := mqttOriginOf(sub, pred)
	origin.expires = time.Now().Add(-time.Second).UnixNano()
	r.sess.mu.Lock()
	out = r.sess.recordWithheldAttemptLocked(r.dur, 9, testInflightAckSubject(r.dur, 9, 1), origin)
	r.sess.mu.Unlock()
	if out != mqttWithheldNAKOwed {
		t.Fatalf("fixture: the expired late offer decided %v, want NAK-owed", out)
	}
	if !r.offer(10, 1, mqttRouteRegister) {
		t.Fatal("source 10 waits behind source 9, whose message has expired")
	}
}

// An allocation taken back before its message was sent leaves a marker whose writer sees no message. The
// expiry was kept with the allocation, so a message gone from the stream by then holds the later offers
// back until it expired, not for an AckWait.
func TestAnAllocationTakenBackKeepsItsExpiry(t *testing.T) {
	for name, takeBack := range map[string]func(*testOrderRig){
		"cancelled": func(r *testOrderRig) {
			r.sess.cancelPendingRegistrationsLocked(r.dur, mqttTestLicence(r.sess, r.c))
		},
		"withdrawn by a drain's staging": func(r *testOrderRig) {
			cc := &ConsumerConfig{Durable: r.dur, DeliverSubject: mqttSubPrefix + nuid.Next()}
			r.sess.stageDrain("foo", cc, nil, mqttTestLicence(r.sess, r.c))
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newTestOrderRig(t, _EMPTY_, 10)
			expires := time.Now().Add(time.Second)
			r.sess.mu.Lock()
			pi, _ := r.sess.trackPublish(r.dur, testInflightAckSubject(r.dur, 2, 1), mqttOfferOrigin{expires: expires.UnixNano()})
			// Expiries of offers long gone make the map rebuild itself while the allocation stands.
			for sseq := uint64(100); sseq < 300; sseq++ {
				r.sess.noteWithheldExpiryLocked(r.key(sseq), 1)
			}
			takeBack(r)
			_, withheld := r.sess.deferred[r.key(2)]
			r.sess.mu.Unlock()
			if pi == 0 || !withheld {
				t.Fatalf("fixture: source 2 allocated under %d, its marker present %v", pi, withheld)
			}
			r.wantSources("NAKed by a release pass", r.free(0), 2)
			if r.offer(3, 1, mqttRouteRegister) {
				t.Fatal("source 3 was allocated ahead of source 2, which is on its way back")
			}
			m, err := r.naks.NextMsg(time.Until(expires) + 3*time.Second)
			if err != nil {
				t.Fatalf("source 3 was not asked for when source 2 expired: %v", err)
			}
			r.wantSources("NAKed at the expiry", testNakedSources(t, []string{m.Subject}), 3)
			if !r.offer(3, 2, mqttRouteRegister) {
				t.Fatal("source 3 still waits behind source 2, which has expired")
			}
		})
	}
}

// Two attempts of one source reached a displaced connection, and each is decided late. The first decision
// NAKs the source. The second must not make it one a release pass asks for again while the re-offer is on
// its way; the re-offer itself, withheld here once more, must.
func TestARepeatedLateDecisionLeavesTheNAKOutstanding(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 10)
	pred := &client{}
	sub := &subscription{client: pred, mqtt: &mqttSub{qos: 1, jsDur: r.dur, drain: &mqttDetachDrain{claimed: true, issued: true}}}
	r.sess.resendPendingRedelivery(r.c, nil)
	late := func(deliveries int) mqttWithheldOutcome {
		r.sess.mu.Lock()
		defer r.sess.mu.Unlock()
		return r.sess.recordWithheldAttemptLocked(r.dur, 2, testInflightAckSubject(r.dur, 2, deliveries), mqttOriginOf(sub, pred))
	}
	if first, second := late(1), late(2); first != mqttWithheldNAKOwed || second != mqttWithheldRecorded {
		t.Fatalf("fixture: the late decisions were %v and %v, want NAK-owed and recorded", first, second)
	}
	r.wantSources("NAKed by a pass while the late NAK is on its way", r.free(0))
	if r.offer(3, 1, mqttRouteRegister) {
		t.Fatal("source 3 was allocated ahead of source 2, which is on its way back")
	}
	r.sess.mu.Lock()
	r.sess.maxp = 0
	r.sess.mu.Unlock()
	if r.offer(2, 3, mqttRouteRegister) {
		t.Fatal("fixture: source 2 was allocated over the cap")
	}
	if late(2) != mqttWithheldRecorded {
		t.Fatal("a late decision after the return was not recorded")
	}
	r.wantSources("NAKed by the freed slots", r.free(10), 2, 3)
}
