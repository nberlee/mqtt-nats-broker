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
	"sync"
	"sync/atomic"
	"testing"
)

// testTombstoneWindow is where the cancelling packet's tombstone replaces a late admission's
// register, both after the admission read the register's sequence back.
type testTombstoneWindow int

const (
	// At the settlement's marker load: before the confirmation's door loads the register, so its
	// freshness fence meets the moved sequence.
	testTombstoneBeforeTheDoor testTombstoneWindow = iota
	// Inside the confirmation's withdrawal, after the door passed the freshness fence at the
	// read-back sequence and the withdrawal read its evidence, so the withdrawal's commit loses.
	testTombstoneInsideTheWithdrawal
)

func (w testTombstoneWindow) String() string {
	if w == testTombstoneInsideTheWithdrawal {
		return "inside the withdrawal"
	}
	return "before the door"
}

// testTombstonedLateAdmission is one allocation the packet cancelled while its admission write was
// in flight, whose cancellation tombstone then replaced the landed register before the admission's
// confirmation finished.
type testTombstonedLateAdmission struct {
	f         *testWithdrawFix
	admitSeq  uint64 // the register sequence the admission read back, which its confirmation reaps
	tombSeq   uint64 // the sequence the packet's tombstone replaced it at
	confirmed bool   // admitInflightPublish's answer
}

// testTombstoneLateAdmission drives that order with the production writers: the admission's own
// batch, the packet's cancellation staged as a membership removal stages it (cancelRegPendingLocked
// and the cancelled hold) while the batch is in flight, and the packet's tombstone writer
// (markInflightRegisterCancelledPending) in the given window. between, when set, runs right after
// the tombstone landed, so a case can change the store the confirmation meets.
func testTombstoneLateAdmission(t *testing.T, clientID string, window testTombstoneWindow,
	between func(f *testWithdrawFix)) *testTombstonedLateAdmission {
	t.Helper()
	e := testNewInflightEnv(t, clientID)
	testReadyForRealPubRelDelivery(t, e)
	dur, sseq, qos := testRealPubRelSrcDur, testRealPubRelSrcSeq, byte(1)
	e.admissionPrerequisites(t, dur, qos)
	e.sess.mu.Lock()
	pi, isNew := e.sess.trackPublish(dur, testInflightAckSubject(dur, sseq, 1), mqttOfferOrigin{})
	e.sess.mu.Unlock()
	if pi == 0 || !isNew {
		t.Fatalf("trackPublish: pi=%d new=%v", pi, isNew)
	}
	e.acceptUnderServingAuthority(t)
	nonce := e.nonceOf(pi)
	lic := mqttLicenceOf(e.c)
	e.sess.mu.Lock()
	subject := mqttInflightSubject(e.sess.idHash, e.sess.gen, pi)
	gen := e.sess.gen
	e.sess.mu.Unlock()

	w := &testTombstonedLateAdmission{}
	// The seams are instance-wide, so a background goroutine of the session may call them too:
	// what they record is guarded, and the tombstone is claimed by exactly one caller.
	var mu sync.Mutex
	var fixtureErr string
	fail := func(msg string) {
		mu.Lock()
		if fixtureErr == "" {
			fixtureErr = msg
		}
		mu.Unlock()
	}
	// The tombstone is staged by the admission's write and ARMED only by the admission's own
	// read-back of the register (landedRegisterSeq: the first read of this subject after the
	// write, which still finds it uncancelled), so it can land only after that read-back.
	var pendingTomb atomic.Pointer[mqttRegCancellation]
	var armed atomic.Bool
	// landTombstone runs the packet's tombstone writer once, then between.
	landTombstone := func() {
		if !armed.Load() {
			return
		}
		rc := pendingTomb.Swap(nil)
		if rc == nil {
			return
		}
		mu.Lock()
		f, admitSeq := w.f, w.admitSeq
		mu.Unlock()
		if terr := e.sess.markInflightRegisterCancelledPending(e.c, *rc, lic); terr != nil {
			fail("the packet's tombstone was refused: " + terr.Error())
			return
		}
		if cur, seq := f.register(t); cur != nil && cur.Cancelled && seq > admitSeq {
			mu.Lock()
			w.tombSeq = seq
			mu.Unlock()
		}
		if between != nil {
			between(f)
		}
	}
	var writes atomic.Int32
	e.asm.mu.Lock()
	e.asm.testAdmitWrite = func(s *mqttSession, _ bool, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		if s != e.sess || writes.Add(1) != 1 {
			return write()
		}
		// The packet's membership removal cancels the allocation while its write is in flight.
		e.sess.mu.Lock()
		ack := e.sess.pendingPublish[pi]
		if ack == nil || !ack.regPending || ack.regNonce != nonce {
			e.sess.mu.Unlock()
			fail("the allocation was not pending its register write when the packet cancelled it")
			return write()
		}
		rc := mqttRegCancellation{pi: pi, nonce: nonce, durable: dur, sseq: sseq, reply: ack.registerSourceAckReply()}
		if !e.sess.cancelRegPendingLocked(ack, lic) {
			e.sess.mu.Unlock()
			fail("the cancellation was not this connection's to stage")
			return write()
		}
		e.sess.setPendingLocked(mqttPendingPublishMap, pi, mqttExpectExactly(ack), mqttNewCancelledHold(nonce))
		e.sess.mu.Unlock()

		out, err := write()
		cur, smsg, lerr := e.asm.loadInflightRecord(subject)
		if err != nil || lerr != nil || smsg == nil || cur == nil || cur.Nonce != nonce || cur.Cancelled {
			fail("the admission's register did not land")
			return out, err
		}
		f := &testWithdrawFix{e: e, pi: pi, subject: subject, gen: gen, lin: cur.Lin, nonce: nonce, sseq: sseq}
		mu.Lock()
		w.admitSeq, w.f = smsg.Sequence, f
		mu.Unlock()
		if x := f.exchange(t); x == nil || x.Phase != mqttExchangePublish || !f.markerStands() {
			fail("the landed admission is not an unsent obligation at Publish with its marker standing")
			return out, err
		}
		pendingTomb.Store(&rc)
		return out, err
	}
	e.asm.testInflightLoad = func(regSubject string) (*mqttInflightRecord, *StoredMsg, error) {
		cur, smsg, err := e.asm.jsa.loadInflightRecord(regSubject)
		if regSubject == subject && pendingTomb.Load() != nil && err == nil && smsg != nil && cur != nil &&
			cur.Nonce == nonce && !cur.Cancelled {
			armed.Store(true)
		}
		return cur, smsg, err
	}
	switch window {
	case testTombstoneBeforeTheDoor:
		// The settlement's marker load is the one read between the admission's read-back
		// (landedRegisterSeq) and its confirmation. The marker is read first, so the settlement
		// takes its ordinary route to the confirmation whatever between does afterwards.
		e.asm.testInflightMarkerLoad = func(markerSubject string) (*StoredMsg, error) {
			smsg, err := e.asm.jsa.loadLastMsgFor(mqttSessStreamName, markerSubject)
			if markerSubject == subject+"."+mqttInflightMarkerSuffix {
				landTombstone()
			}
			return smsg, err
		}
	case testTombstoneInsideTheWithdrawal:
		e.asm.testWithdrawAfterEvidence = landTombstone
	}
	e.asm.mu.Unlock()
	t.Cleanup(func() {
		e.asm.mu.Lock()
		e.asm.testAdmitWrite = nil
		e.asm.testInflightLoad = nil
		e.asm.testInflightMarkerLoad = nil
		e.asm.testWithdrawAfterEvidence = nil
		e.asm.testWithdrawUnsent = nil
		e.asm.mu.Unlock()
	})

	w.confirmed = e.sess.admitInflightPublish(e.c, pi, qos, dur, sseq, nonce, _EMPTY_, _EMPTY_, nil)
	mu.Lock()
	defer mu.Unlock()
	if fixtureErr != "" {
		t.Fatalf("fixture: %s", fixtureErr)
	}
	if w.f == nil {
		t.Fatal("fixture: the admission write was never reached")
	}
	if w.tombSeq == 0 {
		t.Fatalf("fixture: the packet's tombstone must have replaced the register after sequence %d (%v)", w.admitSeq, window)
	}
	if w.confirmed {
		t.Fatal("a cancelled allocation was confirmed for transmission")
	}
	return w
}

// A cancellation tombstone that replaced a late admission's register after the admission read the
// register's sequence back, beside a Publish exchange whose unsent marker still stands, does not
// strand that exchange (issue #207): the confirmation hands the door the register at its new
// sequence, the door withdraws it (WithdrawnUnsent, releasing its holds and its Receive Maximum
// charge) and deletes it, and the marker is reaped: the end state of the opposite order. Both
// windows the tombstone can land in are covered.
//
// Mutations: no second pass (both windows fail); a second pass only on the door's preserved-moved
// answer (the window inside the withdrawal fails, where the door answers refused).
func TestACancellationTombstoneOverALateAdmissionEndsItsExchange(t *testing.T) {
	t.Parallel()
	for _, window := range []testTombstoneWindow{testTombstoneBeforeTheDoor, testTombstoneInsideTheWithdrawal} {
		t.Run(window.String(), func(t *testing.T) {
			t.Parallel()
			w := testTombstoneLateAdmission(t, "tomb-late-admit", window, nil)
			x := w.f.exchange(t)
			if x == nil || x.Phase != mqttExchangeWithdrawnUnsent {
				t.Fatalf("the admitted exchange was not ended: %+v (marker standing=%v)", x, w.f.markerStands())
			}
			if cur, seq := w.f.register(t); cur != nil {
				t.Fatalf("the cancelled allocation's register still stands at %d: %+v", seq, cur)
			}
			if ml := w.f.e.asm.jsa.loadOccupantMarkerLoad(w.f.subject); ml.kind != mqttInflightResponseAbsent {
				t.Fatalf("the cancelled allocation's unsent marker was not reaped: %+v", ml)
			}
			w.f.e.sess.mu.Lock()
			entry := w.f.e.sess.pendingPublish[w.f.pi]
			w.f.e.sess.mu.Unlock()
			if entry != nil {
				t.Fatalf("an entry still stands at identifier %d: %+v", w.f.pi, entry)
			}
		})
	}
}

// testRequireMovedRegisterPreserved asserts the late admission's moved register was left at
// wantSeq and its exchange at Publish.
func testRequireMovedRegisterPreserved(t *testing.T, w *testTombstonedLateAdmission, wantSeq uint64) {
	t.Helper()
	cur, seq := w.f.register(t)
	if cur == nil || seq != wantSeq || cur.Nonce != w.f.nonce {
		t.Fatalf("the moved register must survive at sequence %d, got %+v at %d", wantSeq, cur, seq)
	}
	if x := w.f.exchange(t); x == nil || x.Phase != mqttExchangePublish {
		t.Fatalf("an obligation the door could not prove unsent was ended: %+v", x)
	}
}

// The confirmation's second pass over a register its own cancellation moved is the gated door's,
// not a licence of its own: with the unsent marker gone (a sender's intent consumed it, so the
// PUBLISH may be on the wire) the register and its Publish exchange are preserved.
//
// Mutation: the second pass deletes the moved register directly instead of through the door.
func TestALateAdmissionsMovedTombstoneWithoutItsMarkerIsPreserved(t *testing.T) {
	t.Parallel()
	var wantSeq uint64
	w := testTombstoneLateAdmission(t, "tomb-late-nomarker", testTombstoneBeforeTheDoor, func(f *testWithdrawFix) {
		ml := f.e.asm.jsa.loadOccupantMarkerLoad(f.subject)
		if err := f.e.asm.deleteInflightMarker(mqttMarkerCallerSender, f.subject, ml.seq, true); err != nil {
			t.Errorf("deleting the marker: %v", err)
		}
		_, wantSeq = f.register(t)
	})
	testRequireMovedRegisterPreserved(t, w, wantSeq)
}

// The second pass adopts the moved register only as this allocation's own occupant cancellation. A
// same-identity rewrite that is not one (here a cleared cancellation, with the marker standing) is
// left to the existing fallback, which withdraws it and keeps the withdrawal's tombstone standing;
// nothing deletes it on the confirmation's account.
//
// Mutation: the occupant-cancellation restriction dropped (any same-identity record adopted).
func TestALateAdmissionsMovedRegisterIsAdoptedOnlyAsItsOwnCancellation(t *testing.T) {
	t.Parallel()
	w := testTombstoneLateAdmission(t, "tomb-late-cleared", testTombstoneBeforeTheDoor, func(f *testWithdrawFix) {
		cur, seq := f.register(t)
		next := *cur
		next.Cancelled, next.CancelOrigin = false, _EMPTY_
		if verr := mqttValidateInflightShape(&next); verr != nil {
			t.Errorf("the rewritten register is not a shape this broker writes: %v", verr)
			return
		}
		if _, err := f.e.asm.storeInflightCAS(f.subject, seq, &next); err != nil {
			t.Errorf("rewriting the register: %v", err)
		}
	})
	if cur, seq := w.f.register(t); cur == nil || cur.Nonce != w.f.nonce {
		t.Fatalf("the register the confirmation did not adopt was deleted on its account: %+v at %d", cur, seq)
	}
}

// A moved occupant cancellation whose transmission counter is not the one the admission landed with
// is not adopted: the counter is checked, never taken from the re-read.
//
// Mutation: the re-read counter adopted into the reference.
func TestALateAdmissionsMovedTombstoneWithAnotherCounterIsPreserved(t *testing.T) {
	t.Parallel()
	var wantSeq uint64
	w := testTombstoneLateAdmission(t, "tomb-late-counter", testTombstoneBeforeTheDoor, func(f *testWithdrawFix) {
		cur, seq := f.register(t)
		next := *cur
		next.Acq++
		if verr := mqttValidateInflightShape(&next); verr != nil {
			t.Errorf("the rewritten tombstone is not a shape this broker writes: %v", verr)
			return
		}
		nseq, err := f.e.asm.storeInflightCAS(f.subject, seq, &next)
		if err != nil {
			t.Errorf("rewriting the tombstone: %v", err)
			return
		}
		wantSeq = nseq
	})
	testRequireMovedRegisterPreserved(t, w, wantSeq)
}

// Once a successor serves, a displaced confirmation adopts nothing: the occupant cancellation it
// reads may be the successor's, so it is decided exactly as before, and its door is never asked for
// a withdrawal on the moved register.
//
// Mutation: the authority check removed (the displaced confirmation's door attempts the withdrawal).
func TestALateAdmissionsMovedTombstoneIsNotAdoptedOnceASuccessorServes(t *testing.T) {
	t.Parallel()
	var withdrawals atomic.Int32
	var wantSeq uint64
	w := testTombstoneLateAdmission(t, "tomb-late-successor", testTombstoneBeforeTheDoor, func(f *testWithdrawFix) {
		testRewriteAuthority(t, f.e, func(a *mqttOutboundAuthority) {
			a.Tenure, a.OwnerTxn = mqttNewInflightNonce(), a.Txn
		})
		_, wantSeq = f.register(t)
		f.e.asm.mu.Lock()
		f.e.asm.testWithdrawUnsent = func(req *mqttWithdrawUnsentRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
			withdrawals.Add(1)
			return write()
		}
		f.e.asm.mu.Unlock()
	})
	if n := withdrawals.Load(); n != 0 {
		t.Fatalf("the displaced confirmation asked for %d withdrawal(s) of a register it may not adopt", n)
	}
	testRequireMovedRegisterPreserved(t, w, wantSeq)
}

// mqttOwnOccupantCancellation admits exactly one rewrite of the reference's allocation.
func TestOwnOccupantCancellationIsTheOnlyAdoptedRewrite(t *testing.T) {
	t.Parallel()
	subject := mqttInflightSubject(getHash("own-occupant-cancellation"), "0000000001000000000000", 7)
	name, err := mqttParseInflightSubject(subject)
	if err != nil {
		t.Fatal(err)
	}
	ref := mqttInflightSlotRef{name: *name, seq: 5, nonce: "n1", state: mqttInflightPublish, dur: "SRC", sseq: 41}
	own := func() *mqttInflightRecord {
		return &mqttInflightRecord{PI: 7, Dur: "SRC", Seq: 41, QoS: 1, State: mqttInflightPublish, Nonce: "n1", Lin: "n1",
			Cancelled: true, CancelOrigin: mqttCancelOriginOccupant}
	}
	if !mqttOwnOccupantCancellation(ref, own()) {
		t.Fatal("this allocation's own occupant cancellation was not recognised")
	}
	for _, tc := range []struct {
		name   string
		mutate func(r *mqttInflightRecord)
	}{
		{"pending fence", func(r *mqttInflightRecord) { r.CancelOrigin = mqttCancelOriginPendingCreate }},
		{"not cancelled", func(r *mqttInflightRecord) { r.Cancelled, r.CancelOrigin = false, _EMPTY_ }},
		{"another allocation", func(r *mqttInflightRecord) { r.Nonce = "n2" }},
		{"another source delivery", func(r *mqttInflightRecord) { r.Seq = 42 }},
		{"a live action", func(r *mqttInflightRecord) { r.ActionToken = "tok" }},
		{"another transmission counter", func(r *mqttInflightRecord) { r.Acq = 1 }},
		{"past publish", func(r *mqttInflightRecord) { r.State = mqttInflightPubRelReady }},
		{"no lineage", func(r *mqttInflightRecord) { r.Lin = _EMPTY_ }},
	} {
		r := own()
		tc.mutate(r)
		if mqttOwnOccupantCancellation(ref, r) {
			t.Errorf("%s was adopted as this allocation's own occupant cancellation", tc.name)
		}
	}
	// The slot-only (experimental affine) class, with an identity that matches: refused by its
	// class alone.
	affine := ref
	affine.dur = mqttQ2AffineConsumerDurablePrefix + "x"
	slotOnly := own()
	slotOnly.Dur = affine.dur
	if !affine.matchesRecord(slotOnly) {
		t.Fatal("fixture: the slot-only record must match its reference's identity")
	}
	if mqttOwnOccupantCancellation(affine, slotOnly) {
		t.Error("the slot-only class was adopted as an ordinary occupant cancellation")
	}
	if mqttOwnOccupantCancellation(ref, nil) {
		t.Error("an absent record was adopted")
	}
}
