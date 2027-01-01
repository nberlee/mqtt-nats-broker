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
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The PUBCOMP completion worker (pubcomp_completion.go): a PUBCOMP whose completion cannot be
// confirmed keeps the canonical PUBREL stored, and the worker, which owns its record alone,
// records the completion and owns the cleanup until it settles.

// testPubCompWorld is a real-store env with one seeded exchange whose PUBREL was sent once, so a
// PUBCOMP through the handler has a delivered entry to answer.
type testPubCompWorld struct {
	e       *testInflightEnv
	seed    testRealPubRelSeed
	relSubj string // the canonical PUBREL's subject
	obs     *testPubCompObs
	// refuse, while true, refuses THIS exchange's PUBCOMP batch without writing.
	refuse atomic.Bool
	// allowOnce lets exactly one PUBCOMP batch through while refuse holds.
	allowOnce atomic.Bool
	refusals  atomic.Int32
}

// testPubCompObs records every worker enrolment and attempt.
type testPubCompObs struct {
	mu       sync.Mutex
	enrolled int
	created  int
	byRecord map[*mqttPubCompOwed][]bool // member, per attempt
}

func (o *testPubCompObs) snapshot() (enrolled, created int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.enrolled, o.created
}

// attemptsOf is each attempt rec's worker made, as whether rec was still the map's.
func (o *testPubCompObs) attemptsOf(rec *mqttPubCompOwed) []bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]bool(nil), o.byRecord[rec]...)
}

func testNewPubCompWorld(t *testing.T, clientID string) *testPubCompWorld {
	t.Helper()
	w := &testPubCompWorld{obs: &testPubCompObs{}}
	w.e = testNewInflightEnv(t, clientID)
	testReadyForRealPubRelDelivery(t, w.e)
	testWireInflightEnv(t, w.e) // its PUBRELs are transmitted, so their PUBCOMPs are owed (issue #118)
	w.seed = testSeedRealPubRelReady(t, w.e)
	if !testEmitPubRel(w.e, w.seed) {
		t.Fatal("the seeded exchange's PUBREL was not sent")
	}
	testActionDrained(t, w.e, w.seed.pi)
	w.relSubj = testRealSlot(t, w.e, w.seed).RelSubj
	asm := w.e.asm
	asm.mu.Lock()
	asm.testPubCompEnrolled = func(_ uint16, created bool) {
		w.obs.mu.Lock()
		w.obs.enrolled++
		if created {
			w.obs.created++
		}
		w.obs.mu.Unlock()
	}
	asm.testPubCompAttempt = func(rec *mqttPubCompOwed, member bool) {
		w.obs.mu.Lock()
		if w.obs.byRecord == nil {
			w.obs.byRecord = make(map[*mqttPubCompOwed][]bool)
		}
		w.obs.byRecord[rec] = append(w.obs.byRecord[rec], member)
		w.obs.mu.Unlock()
	}
	asm.testAckAdvance = func(req *mqttAdvanceExchangeAckRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		if !testIsPubCompAdvance(req, w.seed.lin) || !w.refuse.Load() || w.allowOnce.CompareAndSwap(true, false) {
			return write()
		}
		w.refusals.Add(1)
		return mqttOpOutcome{}, errors.New("test: the PUBCOMP completion is refused")
	}
	asm.mu.Unlock()
	t.Cleanup(func() {
		asm.mu.Lock()
		asm.testPubCompEnrolled, asm.testPubCompAttempt, asm.testAckAdvance = nil, nil, nil
		asm.mu.Unlock()
	})
	return w
}

// owedRecord is the worker record for the seeded exchange, if any.
func (w *testPubCompWorld) owedRecord() *mqttPubCompOwed {
	w.e.sess.mu.Lock()
	defer w.e.sess.mu.Unlock()
	for k, rec := range w.e.sess.pubCompOwed {
		if k.pi == w.seed.pi {
			return rec
		}
	}
	return nil
}

func (w *testPubCompWorld) owedCount() int {
	w.e.sess.mu.Lock()
	defer w.e.sess.mu.Unlock()
	return len(w.e.sess.pubCompOwed)
}

// recordPresent reports whether the canonical PUBREL is still stored.
func (w *testPubCompWorld) recordPresent(t *testing.T) bool {
	t.Helper()
	return testCanonicalStands(t, w.e, w.relSubj)
}

// holdRegisterDelete refuses every register delete until released, so each finalize stays
// Indeterminate over a slot it reads well.
func (w *testPubCompWorld) holdRegisterDelete(t *testing.T) (release func()) {
	t.Helper()
	var hold atomic.Bool
	hold.Store(true)
	asm := w.e.asm
	asm.mu.Lock()
	asm.testInflightDelete = func(seq uint64) error {
		if hold.Load() {
			return errors.New("test: the register delete is refused")
		}
		return asm.jsa.deleteMsg(mqttSessStreamName, seq, true)
	}
	asm.mu.Unlock()
	t.Cleanup(func() {
		asm.mu.Lock()
		asm.testInflightDelete = nil
		asm.mu.Unlock()
	})
	return func() { hold.Store(false) }
}

func (w *testPubCompWorld) pending() (entry *mqttPending, capacity int) {
	w.e.sess.mu.Lock()
	defer w.e.sess.mu.Unlock()
	if p := w.e.sess.pendingPubRel[w.seed.pi]; p != nil {
		cp := *p
		entry = &cp
	}
	return entry, w.e.sess.receiveMaxOccupancyLocked()
}

// T5. An unconfirmed completion keeps the canonical PUBREL, and a repeat of that PUBREL meanwhile is
// WITHHELD: the client has answered this exchange, so the PUBREL is not sent again [MQTT-4.3.3], and
// the worker alone records the completion and finishes the slot ("A PUBREL exchange decided complete
// is not admitted again").
//
// Mutation M5: the canonical removed before the completion is recorded -> it is gone while the slot
// still says pubrel_ready. M6: the reservation admits a PUBREL -> the repeat writes.
func TestUnrecordedPubCompKeepsThePubRelAndWithholdsItsRepeat(t *testing.T) {
	// Deliberately NOT t.Parallel(): testCountPubRelWrites counts at a process-global write
	// hook, so a parallel sibling's PUBREL would be counted here
	// (TestParallelTestsTouchNoProcessGlobalState).
	w := testNewPubCompWorld(t, "f105-worker-redelivery")
	w.refuse.Store(true)

	w.e.c.mqttProcessPubComp(w.seed.pi)

	if w.refusals.Load() == 0 {
		t.Fatal("the PUBCOMP batch was never attempted, so nothing here is under test")
	}
	if _, created := w.obs.snapshot(); created != 1 {
		t.Fatalf("an unconfirmed completion created %d worker records, want 1", created)
	}
	if !w.recordPresent(t) {
		t.Fatal("the canonical PUBREL was removed although the completion was never recorded")
	}
	rec := w.owedRecord()
	if rec == nil || rec.ref.nonce != w.seed.nonce {
		t.Fatalf("no worker record owns the exchange's completion: %+v", rec)
	}
	reservation, _ := w.pending()
	if !testAnsweredHold(reservation, w.seed.nonce) {
		t.Fatalf("the identifier is not reserved by the terminal reservation: %+v", reservation)
	}
	before := testRealSlot(t, w.e, w.seed)

	// THE REPEAT, by both routes that make one while the slot is still pubrel_ready with no action: an
	// owed emission and a duplicate PUBREC. Each is withheld before admission.
	writes := testCountPubRelWrites(t, w.e, func() {
		testEmitPubRel(w.e, w.seed)
		_ = w.e.c.mqttProcessPublishReceived(w.seed.pi, true, mqttReasonSuccess)
	})
	if writes != 0 {
		t.Fatalf("the PUBREL of an exchange the client already completed was re-sent %d time(s)", writes)
	}
	if after := testRealSlot(t, w.e, w.seed); after == nil || before == nil || after.Acq != before.Acq ||
		after.ActionToken != _EMPTY_ {
		t.Fatalf("the withheld repeat acquired an action: %+v -> %+v", before, after)
	}
	if entry, _ := w.pending(); !testAnsweredHold(entry, w.seed.nonce) {
		t.Fatalf("the repeat displaced the terminal reservation: %+v", entry)
	}
	if again := w.owedRecord(); again != rec {
		t.Fatalf("the repeat disturbed the worker's own record: %+v (was %+v)", again, rec)
	}
	if !w.recordPresent(t) {
		t.Fatal("the withheld repeat removed the canonical PUBREL")
	}

	// The store recovers: the worker ALONE records the completion and finishes the slot. No second
	// PUBCOMP is sent.
	w.refuse.Store(false)
	checkFor(t, 3*mqttActionReconcileDelay, 20*time.Millisecond, func() error {
		if slot := testRealSlot(t, w.e, w.seed); slot != nil {
			return fmt.Errorf("the slot still stands: %+v", slot)
		}
		if w.recordPresent(t) {
			return fmt.Errorf("the canonical PUBREL still stands")
		}
		if entry, capacity := w.pending(); entry != nil || capacity != 0 {
			return fmt.Errorf("pending entry %+v and capacity %d remain", entry, capacity)
		}
		return nil
	})
	if got := testRealExchangePhase(t, w.e, w.seed); got != mqttExchangeTerminal {
		t.Fatalf("the worker's completion left the exchange at phase %d", got)
	}
	if w.owedCount() != 0 {
		t.Fatal("the worker did not retire its record once it had finished the slot")
	}
	if len(w.obs.attemptsOf(rec)) == 0 {
		t.Fatal("the slot was finished without its worker")
	}
}

// T5e. An enrolment racing the worker's detach is never lost: one that comes after the detach
// starts a NEW record, whose own worker settles it.
//
// Mutation M15: the detach removes the record only after its seam -> the enrolment in the gap joins a
// record the worker then removes, and no worker ever looks at it.
func TestWorkerDetachNeverLosesAnEnrolment(t *testing.T) {
	t.Parallel()
	w := testNewPubCompWorld(t, "f105-worker-detach")
	w.refuse.Store(true)
	w.e.c.mqttProcessPubComp(w.seed.pi)
	rec := w.owedRecord()
	if rec == nil {
		t.Fatal("no worker record")
	}
	ref := rec.ref
	var installed atomic.Bool
	var second atomic.Pointer[mqttPubCompOwed]
	asm := w.e.asm
	asm.mu.Lock()
	asm.testPubCompDetached = func(uint16) {
		if !installed.CompareAndSwap(false, true) {
			return
		}
		w.e.sess.enrolPubCompOwed(w.e.c, ref)
		second.Store(w.owedRecord())
	}
	asm.mu.Unlock()
	t.Cleanup(func() {
		asm.mu.Lock()
		asm.testPubCompDetached = nil
		asm.mu.Unlock()
	})
	w.refuse.Store(false)

	checkFor(t, 4*mqttActionReconcileDelay, 20*time.Millisecond, func() error {
		if !installed.Load() {
			return fmt.Errorf("the detach seam has not run")
		}
		return nil
	})
	checkFor(t, time.Second, 20*time.Millisecond, func() error {
		if second.Load() == nil {
			return fmt.Errorf("the enrolment after the detach has no record")
		}
		return nil
	})
	r2 := second.Load()
	if r2 == rec {
		t.Fatal("the enrolment after the detach joined the detached worker's record: the detach did not remove it " +
			"before it let go of the lock")
	}
	checkFor(t, 4*mqttActionReconcileDelay, 20*time.Millisecond, func() error {
		if len(w.obs.attemptsOf(r2)) == 0 {
			return fmt.Errorf("the second record's worker has not run")
		}
		if n := w.owedCount(); n != 0 {
			return fmt.Errorf("%d worker records remain", n)
		}
		return nil
	})
}

// T5f. A generation change retires the worker: it writes nothing and frees only its placeholder.
func TestWorkerRetiresOnAGenerationChange(t *testing.T) {
	t.Parallel()
	w := testNewPubCompWorld(t, "f105-worker-generation")
	w.refuse.Store(true)
	w.e.c.mqttProcessPubComp(w.seed.pi)
	if w.owedRecord() == nil {
		t.Fatal("no worker record")
	}
	refusals := w.refusals.Load()
	w.e.sess.mu.Lock()
	w.e.sess.gen = mqttNewSessGen()
	w.e.sess.mu.Unlock()

	checkFor(t, 3*mqttActionReconcileDelay, 20*time.Millisecond, func() error {
		if w.owedCount() != 0 {
			return fmt.Errorf("the worker record survives the generation change")
		}
		return nil
	})
	if got := w.refusals.Load(); got != refusals {
		t.Fatalf("a retired generation's worker attempted the completion again (%d -> %d)", refusals, got)
	}
	if entry, _ := w.pending(); entry != nil {
		t.Fatalf("the worker's placeholder survived its retirement: %+v", entry)
	}
}

// T5g(a). A closed worker gate retires the worker with its completion unrecorded; the canonical PUBREL
// stays stored for the resume.
func TestWorkerGateRefusalLeavesThePubRelStored(t *testing.T) {
	t.Parallel()
	w := testNewPubCompWorld(t, "f105-worker-gate")
	w.refuse.Store(true)
	w.e.c.mqttProcessPubComp(w.seed.pi)
	if w.owedRecord() == nil {
		t.Fatal("no worker record")
	}
	w.e.s.willDispatchMu.Lock()
	w.e.s.willDispatchClosed = true
	w.e.s.willDispatchMu.Unlock()

	checkFor(t, 3*mqttActionReconcileDelay, 20*time.Millisecond, func() error {
		if w.owedCount() != 0 {
			return fmt.Errorf("the worker record survives the closed gate")
		}
		return nil
	})
	if !w.recordPresent(t) {
		t.Fatal("the canonical PUBREL is gone although no completion was recorded")
	}
}

// T5h. A DUPLICATE client PUBCOMP arriving over the terminal reservation (the client answering a
// PUBREL whose write had already entered) starts no second terminalization and leaves the worker's
// record alone; the worker completes. It may consume
// wire debt the duplicate answers, which the handler does before it looks at the entry.
func TestDuplicatePubCompOverTheReservationSettlesNothing(t *testing.T) {
	t.Parallel()
	w := testNewPubCompWorld(t, "f105-worker-duplicate")
	w.refuse.Store(true)
	w.e.c.mqttProcessPubComp(w.seed.pi)
	rec := w.owedRecord()
	if rec == nil {
		t.Fatal("no worker record")
	}
	refusals := w.refusals.Load()

	w.e.c.mqttProcessPubComp(w.seed.pi)
	if got := w.refusals.Load(); got != refusals {
		t.Fatalf("the duplicate PUBCOMP ran a second terminalization (%d -> %d advance attempts)", refusals, got)
	}
	if _, created := w.obs.snapshot(); created != 1 {
		t.Fatalf("the duplicate created another worker record (%d)", created)
	}
	if !w.recordPresent(t) {
		t.Fatal("the duplicate removed the canonical PUBREL of an unrecorded completion")
	}
	if again := w.owedRecord(); again != rec {
		t.Fatalf("the duplicate disturbed the worker's record: %+v (was %+v)", again, rec)
	}
	if entry, _ := w.pending(); !testAnsweredHold(entry, w.seed.nonce) {
		t.Fatalf("the duplicate removed the terminal reservation: %+v", entry)
	}

	w.refuse.Store(false)
	checkFor(t, 3*mqttActionReconcileDelay, 20*time.Millisecond, func() error {
		if w.recordPresent(t) {
			return fmt.Errorf("the canonical PUBREL still stands")
		}
		if w.owedCount() != 0 {
			return fmt.Errorf("the worker record remains")
		}
		if entry, capacity := w.pending(); entry != nil || capacity != 0 {
			return fmt.Errorf("pending entry %+v and capacity %d remain", entry, capacity)
		}
		return nil
	})
	if len(w.obs.attemptsOf(rec)) == 0 {
		t.Fatal("the exchange was completed without its worker")
	}
}

// T5i. A detached worker whose cleanup is still unsettled keeps retrying after it has left the
// map, and never touches the newer record that took its key.
//
// Mutation M19: the worker stops when its record is no longer the map's -> no attempt is observed
// with member=false, and with the newer worker's cleanup held too the slot survives.
// Mutation M14 (re-homed here when T5d's redelivery premise was removed): the worker drops
// a recorded-but-indeterminate cleanup -> W1 makes no attempt after
// its detach.
func TestDetachedWorkerKeepsItsCleanupOwnership(t *testing.T) {
	t.Parallel()
	w := testNewPubCompWorld(t, "f105-worker-overlap")
	w.refuse.Store(true)
	w.e.c.mqttProcessPubComp(w.seed.pi)
	rec := w.owedRecord()
	if rec == nil {
		t.Fatal("no worker record")
	}
	ref := rec.ref
	// Hold every finalize indeterminate until released.
	release := w.holdRegisterDelete(t)
	w.refuse.Store(false)

	// W1 records and detaches; its finalize is held.
	checkFor(t, 3*mqttActionReconcileDelay, 20*time.Millisecond, func() error {
		if w.owedCount() != 0 {
			return fmt.Errorf("W1 has not detached")
		}
		return nil
	})
	// A second withheld PUBCOMP starts R2/W2 under the same key.
	w.e.sess.enrolPubCompOwed(w.e.c, ref)
	r2 := w.owedRecord()
	if r2 == nil || r2 == rec {
		t.Fatalf("the second install did not create a new record: %+v", r2)
	}
	// W1 ITSELF keeps retrying while it is no longer the map's record: at least two attempts
	// after its detach (one could be a worker that stopped right after looking).
	checkFor(t, 5*mqttActionReconcileDelay, 20*time.Millisecond, func() error {
		w1 := w.obs.attemptsOf(rec)
		detached := 0
		for _, member := range w1 {
			if !member {
				detached++
			}
		}
		if detached < 2 {
			return fmt.Errorf("W1's attempts %v: fewer than two after its detach", w1)
		}
		return nil
	})
	// R2 is removed only by ITS OWN worker, which detaches it once it has seen the completion
	// recorded; a removal before that worker ran is the detached worker's doing.
	if got := w.owedRecord(); got != r2 && len(w.obs.attemptsOf(r2)) == 0 {
		t.Fatalf("the newer record was removed before its own worker ran: %+v", got)
	}
	release()
	checkFor(t, 4*mqttActionReconcileDelay, 20*time.Millisecond, func() error {
		if slot := testRealSlot(t, w.e, w.seed); slot != nil {
			return fmt.Errorf("the slot still stands at %q", slot.State)
		}
		if n := w.owedCount(); n != 0 {
			return fmt.Errorf("%d worker records remain", n)
		}
		return nil
	})
}

// T5b. A stale continuation meeting a successor on the identifier writes nothing, reports the
// completion settled for ITS exchange, and leaves the successor's identifier excluded.
func TestWorkerLeavesASuccessorOccupantUntouched(t *testing.T) {
	t.Parallel()
	w := testNewPubCompWorld(t, "f105-worker-successor")
	w.refuse.Store(true)
	w.e.c.mqttProcessPubComp(w.seed.pi)
	if w.owedRecord() == nil {
		t.Fatal("no worker record")
	}
	// A SUCCESSOR takes the identifier's subject: another exchange's slot (a fresh nonce and
	// lineage), written at the standing sequence.
	cur, smsg, err := w.e.asm.loadInflightRecord(w.seed.subject)
	if err != nil || cur == nil || smsg == nil {
		t.Fatalf("loading the slot: %v", err)
	}
	succ := *cur
	succ.Nonce, succ.Lin = mqttNewInflightNonce(), mqttNewInflightNonce()
	succ.State, succ.RelSubj, succ.RelID = mqttInflightPublish, _EMPTY_, _EMPTY_
	if _, err := w.e.asm.jsa.storeInflightCAS(w.seed.subject, smsg.Sequence, &succ); err != nil {
		t.Fatalf("installing the successor: %v", err)
	}
	w.refuse.Store(false)
	checkFor(t, 3*mqttActionReconcileDelay, 20*time.Millisecond, func() error {
		if w.owedCount() != 0 {
			return fmt.Errorf("the worker record remains")
		}
		return nil
	})
	after, _, _ := w.e.asm.loadInflightRecord(w.seed.subject)
	if after == nil || after.Nonce != succ.Nonce || after.Lin != succ.Lin || after.State != mqttInflightPublish {
		t.Fatalf("the successor was rewritten: %+v", after)
	}
	w.e.sess.mu.Lock()
	excluded := w.e.sess.slotExclusionInstLocked(w.seed.pi) != 0
	w.e.sess.mu.Unlock()
	if !excluded {
		t.Fatal("the successor's identifier is not excluded after the stale continuation settled")
	}
}

// testPendingDrainWorld seeds the world one step further: a live PUBREL action, and a PUBCOMP
// recorded pending-drain over it.
func testPendingDrainWorld(t *testing.T, clientID string) (*testPubCompWorld, *mqttSendAction) {
	t.Helper()
	w := &testPubCompWorld{obs: &testPubCompObs{}}
	w.e = testNewInflightEnv(t, clientID)
	testReadyForRealPubRelDelivery(t, w.e)
	w.seed = testSeedRealPubRelReady(t, w.e)
	ref := testSlotRefAt(t, w.e.sess, w.seed.pi, mqttInflightPubRelReady, false)
	act := w.e.sess.testAcquirePubRel(w.e.c, ref)
	if act == nil {
		t.Fatal("the PUBREL action was not acquired")
	}
	live := testSlotRefAt(t, w.e.sess, w.seed.pi, mqttInflightPubRelReady, true)
	if res := w.e.sess.mqttTerminalizeOnPubComp(live); !res.recorded || res.outcome != mqttTerminalHeldByAction {
		t.Fatalf("PUBCOMP over a live action concluded %+v", res)
	}
	if got := testRealExchangePhase(t, w.e, w.seed); got != mqttExchangeTerminalPendingDrain {
		t.Fatalf("the exchange stands at phase %d, want terminal-pending-drain", got)
	}
	return w, act
}

// T6. The PUBREL drain's paired completion, landed behind a lost response or refused outright,
// still ends the exchange and finishes the slot — without a restart or another PUBCOMP.
//
// Mutation M18: the landed-lost branch takes the bare early return -> the slot survives with its
// identifier excluded.
func TestPubRelDrainCompletionSurvivesALostOrRefusedBatch(t *testing.T) {
	t.Run("landed, response lost", func(t *testing.T) {
		t.Parallel()
		w, act := testPendingDrainWorld(t, "f105-drain-lost")
		var calls atomic.Int32
		asm := w.e.asm
		asm.mu.Lock()
		asm.testDrainComplete = func(req *mqttCompleteExchangeDrainRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
			if calls.Add(1) == 1 {
				if _, err := write(); err != nil {
					t.Errorf("the batch behind the lost response failed: %v", err)
				}
				return mqttOpOutcome{}, errors.New("test: response lost")
			}
			return write()
		}
		asm.mu.Unlock()
		t.Cleanup(func() { asm.mu.Lock(); asm.testDrainComplete = nil; asm.mu.Unlock() })

		start := time.Now()
		w.e.sess.startActionDrain(w.e.c, act)
		if calls.Load() != 1 {
			t.Fatalf("the drain made %d completion attempts, want exactly the one that landed", calls.Load())
		}
		if got := testRealExchangePhase(t, w.e, w.seed); got != mqttExchangeTerminal {
			t.Fatalf("the exchange stands at phase %d, want Terminal", got)
		}
		testSlotGone(t, w.e.sess, w.seed.pi, mqttActionReconcileDelay/2)
		if time.Since(start) >= mqttActionReconcileDelay {
			t.Fatal("the cleanup waited for a timer rather than running inline")
		}
		w.e.sess.mu.Lock()
		excluded := w.e.sess.slotExclusionInstLocked(w.seed.pi) != 0
		w.e.sess.mu.Unlock()
		if excluded {
			t.Fatal("the identifier is still excluded after the drain completed the exchange")
		}
	})
	t.Run("refused, then reconciled", func(t *testing.T) {
		t.Parallel()
		w, act := testPendingDrainWorld(t, "f105-drain-refused")
		var refuse atomic.Bool
		refuse.Store(true)
		var refusals atomic.Int32
		asm := w.e.asm
		asm.mu.Lock()
		asm.testDrainComplete = func(req *mqttCompleteExchangeDrainRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
			if refuse.Load() {
				refusals.Add(1)
				return mqttOpOutcome{}, errors.New("test: refused")
			}
			return write()
		}
		asm.mu.Unlock()
		t.Cleanup(func() { asm.mu.Lock(); asm.testDrainComplete = nil; asm.mu.Unlock() })

		w.e.sess.startActionDrain(w.e.c, act)
		if refusals.Load() < int32(mqttInflightStoreAttempts) {
			t.Fatalf("the drain gave up after %d refusals, want its full budget", refusals.Load())
		}
		if got := testRealExchangePhase(t, w.e, w.seed); got != mqttExchangeTerminalPendingDrain {
			t.Fatalf("a refused drain moved the exchange to phase %d", got)
		}
		refuse.Store(false)
		checkFor(t, 3*mqttActionReconcileDelay, 20*time.Millisecond, func() error {
			if got := testRealExchangePhase(t, w.e, w.seed); got != mqttExchangeTerminal {
				return fmt.Errorf("phase %d", got)
			}
			if slot := testRealSlot(t, w.e, w.seed); slot != nil {
				return fmt.Errorf("the slot stands at %q", slot.State)
			}
			return nil
		})
	})
}

// T9. The write boundary admits exactly the pairings the new operations write, and refuses each
// otherwise-valid composition that breaks one rule — asserted through the complete commit path.
//
// Mutation M3: the token/phase agreement check deleted -> the live-token Terminal composition is
// accepted. M11: the predecessor check of a token clearance deleted -> the clearance beside a PUBCOMP
// advance is accepted; the PUBCOMP re-phase beside the drain's advance is refused before the pairing
// rules, by the pair a stored slot must stand in (checkRetainedAckPredecessor). M13: pubrel_terminal removed from mqttAdvanceKindSlotState -> the accepted
// compositions are refused.
func TestBoundaryAdmitsOnlyThePubCompAndDrainPairings(t *testing.T) {
	type state struct {
		w    *testPubCompWorld
		auth *mqttOutboundAuthority
		aseq uint64
		x    *mqttOutboundExchange
		xseq uint64
		cur  *mqttInflightRecord
		cseq uint64
	}
	read := func(t *testing.T, w *testPubCompWorld) state {
		t.Helper()
		st := state{w: w}
		al := w.e.asm.jsa.loadOutboundAuthority(w.e.sess.id, w.e.asm.sessStreamEpoch)
		st.auth, st.aseq = al.rec, al.seq
		w.e.sess.mu.Lock()
		gen := w.e.sess.gen
		w.e.sess.mu.Unlock()
		x, xseq, err := w.e.asm.jsa.loadOutboundExchange(w.e.sess.id, w.e.asm.sessStreamEpoch, gen, w.seed.lin)
		if err != nil {
			t.Fatalf("reading the exchange: %v", err)
		}
		st.x, st.xseq = x, xseq
		cur, smsg, lerr := w.e.asm.loadInflightRecord(w.seed.subject)
		if lerr != nil || cur == nil || smsg == nil {
			t.Fatalf("reading the slot: %v", lerr)
		}
		st.cur, st.cseq = cur, smsg.Sequence
		return st
	}
	ackReq := func(st state, to mqttExchangePhase) *mqttAdvanceExchangeAckRequest {
		return &mqttAdvanceExchangeAckRequest{
			ID: st.w.e.sess.id, Epoch: st.w.e.asm.sessStreamEpoch, Txn: mqttNewInflightNonce(), Op: "op-t9",
			Gen: st.x.Gen, Nonce: st.x.Nonce, To: to, Acq: st.cur.Acq, Register: st.cur, RegisterSeq: st.cseq,
		}
	}
	// retamper rewrites one member's JSON body.
	retamper := func(t *testing.T, tr *mqttAuthorityTransition, exchange bool, edit func(m map[string]any)) {
		t.Helper()
		for i := range tr.Extra {
			isX := false
			if cls, ok := mqttOutboundObligationClass(tr.Extra[i].subj); ok && cls == mqttExchangeClassTk {
				isX = true
			}
			if isX != exchange {
				continue
			}
			var m map[string]any
			if err := json.Unmarshal(tr.Extra[i].body, &m); err != nil {
				t.Fatal(err)
			}
			edit(m)
			b, err := json.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			tr.Extra[i].body = b
			return
		}
		t.Fatal("no member to tamper")
	}
	// commit submits the composed acknowledgement as the production op does: an acknowledgement
	// ending leaves its holds release-owed (outbound_release_holds.go), so it carries no release.
	commit := func(st state, tr *mqttAuthorityTransition) error {
		_, err := st.w.e.asm.jsa.commitAuthorityTransition(tr)
		return err
	}
	mustRefuse := func(t *testing.T, err error, why string) {
		t.Helper()
		if err == nil {
			t.Fatalf("the composition was ACCEPTED; want it refused by %s", why)
		}
		if !strings.Contains(err.Error(), why) {
			t.Fatalf("refused for another reason: %v (want %q)", err, why)
		}
	}

	t.Run("accepted: PUBCOMP with no action", func(t *testing.T) {
		t.Parallel()
		w := testNewPubCompWorld(t, "f105-t9-acc1")
		st := read(t, w)
		tr, err := mqttAdvanceExchangeAckTransition(st.auth, st.aseq, ackReq(st, mqttExchangeTerminal), st.x, st.xseq)
		if err != nil {
			t.Fatal(err)
		}
		if err := commit(st, tr); err != nil {
			t.Fatalf("the PUBCOMP pairing was refused: %v", err)
		}
	})
	t.Run("accepted: PUBCOMP over a live action, then its drain", func(t *testing.T) {
		t.Parallel()
		w := testNewPubCompWorld(t, "f105-t9-acc2")
		st0 := read(t, w)
		ref := mqttSlotRefFromRecord(w.seed.subject, st0.cseq, st0.cur)
		act := w.e.sess.testAcquirePubRel(w.e.c, *ref)
		if act == nil {
			t.Fatal("no action")
		}
		st := read(t, w)
		tr, err := mqttAdvanceExchangeAckTransition(st.auth, st.aseq, ackReq(st, mqttExchangeTerminalPendingDrain), st.x, st.xseq)
		if err != nil {
			t.Fatal(err)
		}
		if err := commit(st, tr); err != nil {
			t.Fatalf("the pending-drain PUBCOMP pairing was refused: %v", err)
		}
		st = read(t, w)
		dr, err := mqttCompleteExchangeDrainTransition(st.auth, st.aseq, &mqttCompleteExchangeDrainRequest{
			ID: w.e.sess.id, Epoch: w.e.asm.sessStreamEpoch, Txn: mqttNewInflightNonce(), Op: "op-t9-drain",
			Gen: st.x.Gen, Nonce: st.x.Nonce, Token: act.token, Register: st.cur, RegisterSeq: st.cseq,
		}, st.x, st.xseq)
		if err != nil {
			t.Fatal(err)
		}
		if err := commit(st, dr); err != nil {
			t.Fatalf("the drain-completion pairing was refused: %v", err)
		}
	})
	t.Run("refused: Terminal over a live action", func(t *testing.T) {
		t.Parallel()
		w := testNewPubCompWorld(t, "f105-t9-r1")
		st0 := read(t, w)
		if w.e.sess.testAcquirePubRel(w.e.c, *mqttSlotRefFromRecord(w.seed.subject, st0.cseq, st0.cur)) == nil {
			t.Fatal("no action")
		}
		st := read(t, w)
		tr, err := mqttAdvanceExchangeAckTransition(st.auth, st.aseq, ackReq(st, mqttExchangeTerminalPendingDrain), st.x, st.xseq)
		if err != nil {
			t.Fatal(err)
		}
		retamper(t, tr, true, func(m map[string]any) { m["phase"] = float64(mqttExchangeTerminal) })
		mustRefuse(t, commit(st, tr), "live=true")
	})
	t.Run("refused: pending drain with no action", func(t *testing.T) {
		t.Parallel()
		w := testNewPubCompWorld(t, "f105-t9-r2")
		st := read(t, w)
		tr, err := mqttAdvanceExchangeAckTransition(st.auth, st.aseq, ackReq(st, mqttExchangeTerminal), st.x, st.xseq)
		if err != nil {
			t.Fatal(err)
		}
		retamper(t, tr, true, func(m map[string]any) { m["phase"] = float64(mqttExchangeTerminalPendingDrain) })
		mustRefuse(t, commit(st, tr), "live=false")
	})
	t.Run("refused: a PUBCOMP re-phase beside the drain's advance", func(t *testing.T) {
		t.Parallel()
		w, _ := testPendingDrainWorld(t, "f105-t9-r3")
		// Put the slot back at pubrel_ready (token kept): an otherwise-valid PUBCOMP member
		// beside a legal pending-drain -> terminal exchange advance.
		st0 := read(t, w)
		back := *st0.cur
		back.State = mqttInflightPubRelReady
		if _, err := w.e.asm.jsa.storeInflightCAS(w.seed.subject, st0.cseq, &back); err != nil {
			t.Fatal(err)
		}
		st := read(t, w)
		tr, err := mqttAdvanceExchangeTransition(st.auth, st.aseq, mqttNewInflightNonce(), "op-t9-r3", st.x, st.xseq, mqttExchangeTerminal)
		if err != nil {
			t.Fatal(err)
		}
		next := *st.cur
		next.State = mqttInflightPubRelTerminal
		body, _ := json.Marshal(&next)
		tr.Extra = append(tr.Extra, mqttTransitionMember{subj: w.seed.subject, expect: st.cseq, body: body})
		mustRefuse(t, commit(st, tr), "its register is at pubrel_ready while its exchange is not past PUBREC")
	})
	t.Run("refused: a token clearance beside a PUBCOMP advance", func(t *testing.T) {
		t.Parallel()
		w := testNewPubCompWorld(t, "f105-t9-r4")
		st0 := read(t, w)
		act := w.e.sess.testAcquirePubRel(w.e.c, *mqttSlotRefFromRecord(w.seed.subject, st0.cseq, st0.cur))
		if act == nil {
			t.Fatal("no action")
		}
		st1 := read(t, w)
		term := *st1.cur
		term.State = mqttInflightPubRelTerminal // the slot terminal with its token; the exchange still PUBREC-observed
		if _, err := w.e.asm.jsa.storeInflightCAS(w.seed.subject, st1.cseq, &term); err != nil {
			t.Fatal(err)
		}
		st := read(t, w)
		tr, err := mqttAdvanceExchangeTransition(st.auth, st.aseq, mqttNewInflightNonce(), "op-t9-r4", st.x, st.xseq, mqttExchangeTerminal)
		if err != nil {
			t.Fatal(err)
		}
		clear := *st.cur
		clear.ActionToken, clear.ActionClaim, clear.ActionClaimSeq = _EMPTY_, _EMPTY_, 0
		body, _ := json.Marshal(&clear)
		tr.Extra = append(tr.Extra, mqttTransitionMember{subj: w.seed.subject, expect: st.cseq, body: body})
		mustRefuse(t, commit(st, tr), "a token clearance completes only")
	})
	t.Run("refused: a clearance that also moves Acq", func(t *testing.T) {
		t.Parallel()
		w, act := testPendingDrainWorld(t, "f105-t9-r5")
		st := read(t, w)
		dr, err := mqttCompleteExchangeDrainTransition(st.auth, st.aseq, &mqttCompleteExchangeDrainRequest{
			ID: w.e.sess.id, Epoch: w.e.asm.sessStreamEpoch, Txn: mqttNewInflightNonce(), Op: "op-t9-r5",
			Gen: st.x.Gen, Nonce: st.x.Nonce, Token: act.token, Register: st.cur, RegisterSeq: st.cseq,
		}, st.x, st.xseq)
		if err != nil {
			t.Fatal(err)
		}
		retamper(t, dr, false, func(m map[string]any) { m["acq"] = m["acq"].(float64) + 1 })
		err = commit(st, dr)
		if err == nil {
			t.Fatal("a clearance that moves Acq was accepted")
		}
		if strings.Contains(err.Error(), "clears the PUBREL token") {
			t.Fatalf("refused by the ack checker, but the recogniser should have refused it first: %v", err)
		}
	})
	t.Run("refused: a stale exchange expectation, at its own gate", func(t *testing.T) {
		t.Parallel()
		w := testNewPubCompWorld(t, "f105-t9-r6")
		st := read(t, w)
		tr, err := mqttAdvanceExchangeAckTransition(st.auth, st.aseq, ackReq(st, mqttExchangeTerminal), st.x, st.xseq)
		if err != nil {
			t.Fatal(err)
		}
		for i := range tr.Extra {
			if cls, ok := mqttOutboundObligationClass(tr.Extra[i].subj); ok && cls == mqttExchangeClassTk {
				tr.Extra[i].expect--
			}
		}
		mustRefuse(t, commit(st, tr), "but it stands at")
	})
}

// testRealExchangePhase reads the seeded exchange's phase.
func testRealExchangePhase(t *testing.T, e *testInflightEnv, s testRealPubRelSeed) mqttExchangePhase {
	t.Helper()
	e.sess.mu.Lock()
	gen := e.sess.gen
	e.sess.mu.Unlock()
	x, _, err := e.asm.jsa.loadOutboundExchange(e.sess.id, e.asm.sessStreamEpoch, gen, s.lin)
	if err != nil || x == nil {
		t.Fatalf("reading the exchange: %+v (%v)", x, err)
	}
	return x.Phase
}

// testAnsweredHold reports whether p is the reservation a PUBCOMP left for the exchange nonce names.
func testAnsweredHold(p *mqttPending, nonce string) bool {
	return p != nil && p.kind == mqttPendingHold && p.regNonce == nonce && p.slot.nonce == nonce
}
