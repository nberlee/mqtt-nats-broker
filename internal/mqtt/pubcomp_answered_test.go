//go:build mqtt_fulltests

package mqtt

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// An exchange this broker has decided complete is not admitted again, and a terminal cleanup
// carries the observation it acts on (one of three broker defects traced from issue #136).
// Every schedule here is sequenced by the test through the real PUBREC, PUBREL and PUBCOMP handling
// of a stored exchange: the PUBCOMP's terminal advance is held open through asm.testAckAdvance, which
// runs after the handler converted the entry into its terminal reservation and before the slot
// leaves pubrel_ready.

// testAnsweredFix is a stored QoS 2 exchange at pubrel_ready, its first PUBREL written and its action
// drained.
type testAnsweredFix struct {
	e    *testInflightEnv
	seed testRealPubRelSeed
}

func testAnsweredReady(t *testing.T, clientID string) *testAnsweredFix {
	t.Helper()
	e := testNewInflightEnv(t, clientID)
	testReadyForRealPubRelDelivery(t, e)
	f := &testAnsweredFix{e: e, seed: testSeedRealPubRelReady(t, e)}
	if n := testAnsweredReemit(t, f); n != 1 {
		t.Fatalf("fixture: the first PUBREL must be written once, got %d", n)
	}
	testActionDrained(t, e, f.seed.pi)
	return f
}

// testAnsweredReemit makes one more emission of the exchange's PUBREL and reports how many frames it wrote.
func testAnsweredReemit(t *testing.T, f *testAnsweredFix) int {
	t.Helper()
	if testRealSlot(t, f.e, f.seed) == nil {
		t.Fatal("fixture: the slot is gone before the emission")
	}
	return testCountPubRelWrites(t, f.e, func() { testEmitPubRel(f.e, f.seed) })
}

// testAnsweredHoldAdvance installs a testAckAdvance hook that runs `during` inside the FIRST
// pubrel_ready advance for pi, before that advance is written. It is removed on cleanup.
func testAnsweredHoldAdvance(t *testing.T, f *testAnsweredFix, during func()) *atomic.Int64 {
	t.Helper()
	var calls atomic.Int64
	e := f.e
	e.asm.mu.Lock()
	e.asm.testAckAdvance = func(req *mqttAdvanceExchangeAckRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		if req.Register != nil && req.Register.PI == f.seed.pi && req.Register.State == mqttInflightPubRelReady &&
			calls.Add(1) == 1 {
			during()
		}
		return write()
	}
	e.asm.mu.Unlock()
	t.Cleanup(func() {
		e.asm.mu.Lock()
		e.asm.testAckAdvance = nil
		e.asm.mu.Unlock()
	})
	return &calls
}

// testAnsweredConverged waits for the exchange's terminal cleanup to finish: the slot deleted and
// the identifier allocatable again (no entry, no send hold, no exclusion).
func testAnsweredConverged(t *testing.T, f *testAnsweredFix, what string) {
	t.Helper()
	f.e.s.finishOwedTerminals()
	testCustodyEventually(t, what, func() bool {
		return testRealSlot(t, f.e, f.seed) == nil && testCustodyMints(f.e.sess, f.seed.pi) == f.seed.pi
	})
}

// D1, the entry half. An emission of the PUBREL arriving after the client's PUBCOMP and before the slot
// leaves pubrel_ready is WITHHELD before admission: no PUBREL frame, and no action acquired (the slot's
// transmission counter does not move).
//
// Mutation M1: delete the kind check at the top of emitRetainedPubRelOnce -> the emission acquires an
// action and the counter advances (the bind refusal still keeps the frame off the wire), so this test
// fails on the counter.
func TestMQTTPubCompAnsweredPubRelIsNotAdmittedAgain(t *testing.T) {
	f := testAnsweredReady(t, "answered-not-readmitted")
	e := f.e
	before := testRealSlot(t, e, f.seed)
	var writes int
	var during *mqttInflightRecord
	var reservation bool
	calls := testAnsweredHoldAdvance(t, f, func() {
		e.sess.mu.Lock()
		rel := e.sess.pendingPubRel[f.seed.pi]
		reservation = rel != nil && rel.kind == mqttPendingHold && rel.regNonce == before.Nonce
		e.sess.mu.Unlock()
		writes = testAnsweredReemit(t, f)
		during = testRealSlot(t, e, f.seed)
	})
	e.c.mqttProcessPubComp(f.seed.pi)
	if calls.Load() == 0 {
		t.Fatal("fixture: the PUBCOMP's terminal advance never ran, so nothing was emitted in its window")
	}
	if !reservation {
		t.Fatal("fixture: the PUBCOMP must have converted its entry into the terminal reservation before its advance")
	}
	if during == nil || during.State != mqttInflightPubRelReady {
		t.Fatalf("fixture: the emission must run while the slot is still pubrel_ready, got %+v", during)
	}
	if writes != 0 {
		t.Fatalf("a PUBREL the client already answered was written %d times after its PUBCOMP [MQTT-4.3.3]", writes)
	}
	if during.Acq != before.Acq || during.ActionToken != "" {
		t.Fatalf("the answered exchange's emission acquired an action: counter %d -> %d, token %q",
			before.Acq, during.Acq, during.ActionToken)
	}
	testAnsweredConverged(t, f, "the answered exchange completes and frees its identifier")
}

// D2's helper: a terminal-cleanup reference adopts the WHOLE observation it acts on.
//
// Mutation M7: drop acq from adoptObservation.
func TestMQTTSlotRefAdoptsTheWholeObservation(t *testing.T) {
	ref := mqttInflightSlotRef{seq: 3, state: mqttInflightPubRelReady, acq: 1}
	ref.adoptObservation(9, &mqttInflightRecord{State: mqttInflightPubRelTerminal, Acq: 4})
	if ref.seq != 9 || ref.state != mqttInflightPubRelTerminal || ref.acq != 4 {
		t.Fatalf("the reference must be the observation: seq %d state %q acq %d", ref.seq, ref.state, ref.acq)
	}
}

// testAnsweredEmitParked starts an emission of the PUBREL on its own goroutine, parked past its
// answered-exchange check and before anything is acquired. release lets it run on; done is closed when
// it has returned, its action drain included.
func testAnsweredEmitParked(t *testing.T, f *testAnsweredFix) (release func(), done <-chan struct{}) {
	t.Helper()
	parked, resume, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once atomic.Bool
	mqttTestRetainedPubRelRefusedHook.Set(func(*mqttSession, uint16) bool {
		if once.CompareAndSwap(false, true) {
			close(parked)
			<-resume
		}
		return false
	})
	t.Cleanup(func() { mqttTestRetainedPubRelRefusedHook.Set(nil) })
	release = sync.OnceFunc(func() { close(resume) })
	t.Cleanup(release)
	go func() {
		defer close(finished)
		testEmitPubRel(f.e, f.seed)
	}()
	testAwait(t, parked, "the emission passing its answered-exchange check")
	return release, finished
}

// D1's bind half and D2's terminalization: a PUBCOMP converting the entry AFTER an emission passed its
// check but BEFORE it acquired. The emission then acquires (the counter moves past the one the handler
// captured), its bind refuses the terminal reservation, and nothing is written; the terminalization
// adopts the counter it observes and finishes the slot.
//
// Mutation M2: delete the kind refusal in bindRetainedPubRelLocked -> a PUBREL frame is written after the
// PUBCOMP.
// Mutation M3: in mqttTerminalizeOnPubComp's loop head, adopt only the sequence and state -> the
// gated reap refuses the stale counter and the slot is never finished.
func TestMQTTPubCompBetweenCheckAndAcquisitionCompletesTheExchange(t *testing.T) {
	f := testAnsweredReady(t, "answered-between")
	before := testRealSlot(t, f.e, f.seed)
	var during *mqttInflightRecord
	writes := testCountPubRelWrites(t, f.e, func() {
		release, done := testAnsweredEmitParked(t, f)
		calls := testAnsweredHoldAdvance(t, f, func() {
			release()
			select {
			case <-done:
			case <-time.After(testCustodyBound):
				t.Error("fixture: the released emission never returned")
			}
			f.e.s.finishOwedActions()
			testCustodyEventually(t, "the refused emission's action drains", func() bool {
				cur := testRealSlot(t, f.e, f.seed)
				return cur != nil && cur.ActionToken == ""
			})
			during = testRealSlot(t, f.e, f.seed)
		})
		f.e.c.mqttProcessPubComp(f.seed.pi)
		if calls.Load() == 0 {
			t.Fatal("fixture: the PUBCOMP's terminal advance never ran")
		}
	})
	if during == nil || during.State != mqttInflightPubRelReady || during.Acq != before.Acq+1 {
		t.Fatalf("fixture: the emission must acquire once AFTER the PUBCOMP captured counter %d, "+
			"leaving the slot pubrel_ready at %d; got %+v", before.Acq, before.Acq+1, during)
	}
	if writes != 0 {
		t.Fatalf("a PUBREL the client already answered was written %d times after its PUBCOMP [MQTT-4.3.3]", writes)
	}
	testAnsweredConverged(t, f, "the terminalization adopts the observed counter and finishes the slot")
}

// D2, the terminal-observed arm: a completion worker's reference that predates an acquisition,
// re-entering over a slot already pubrel_terminal, finishes it.
//
// Mutation M3 (as above).
func TestMQTTTerminalizeAdoptsTheObservedCounterOnATerminalSlot(t *testing.T) {
	f := testAnsweredReady(t, "answered-terminal")
	e := f.e
	stale, smsg, err := e.asm.loadInflightRecord(f.seed.subject)
	if err != nil || stale == nil || smsg == nil {
		t.Fatalf("loading the slot: %+v (%v)", stale, err)
	}
	ref := *mqttSlotRefFromRecord(f.seed.subject, smsg.Sequence, stale)
	if n := testAnsweredReemit(t, f); n != 1 {
		t.Fatalf("fixture: an unanswered exchange's PUBREL must be written, got %d", n)
	}
	testActionDrained(t, e, f.seed.pi)
	testCompleteStored(t, e, f.seed)
	if cur := testRealSlot(t, e, f.seed); cur.Acq == ref.acq {
		t.Fatalf("fixture: the reference must predate the second emission's acquisition (both %d)", cur.Acq)
	}
	if res := e.sess.mqttTerminalizeOnPubComp(ref); res.outcome != mqttTerminalDone {
		t.Fatalf("a terminal slot observed afresh must be finished whatever counter the reference "+
			"captured: outcome %v (recorded %v)", res.outcome, res.recorded)
	}
	if r := testRealSlot(t, e, f.seed); r != nil {
		t.Fatalf("the terminal slot survived its finalization: %+v", r)
	}
}

// testAckReleaseFix admits one stored QoS 2 delivery whose refused PUBREC the test will process.
func testAckReleaseFix(t *testing.T, name string) (*testInflightEnv, uint16, string) {
	t.Helper()
	e := testNewInflightEnv(t, name)
	testReadyForRealPubRelDelivery(t, e)
	pi := e.trackStored(t, 2)
	return e, pi, mqttInflightSubject(e.sess.idHash, e.sess.gen, pi)
}

// testAckReleaseHooks installs the acknowledgement-advance hook (decide gets the call's ordinal and
// the real write) and counts contention waits.
func testAckReleaseHooks(t *testing.T, e *testInflightEnv, pi uint16,
	decide func(n int64, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error)) (calls, waits *atomic.Int64) {
	t.Helper()
	calls, waits = new(atomic.Int64), new(atomic.Int64)
	e.asm.mu.Lock()
	e.asm.testAckAdvance = func(req *mqttAdvanceExchangeAckRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		if req.Register != nil && req.Register.PI == pi && req.Register.State == mqttInflightPublish {
			return decide(calls.Add(1), write)
		}
		return write()
	}
	e.asm.testAuthorityContentionWait = func(time.Duration) { waits.Add(1) }
	e.asm.mu.Unlock()
	t.Cleanup(func() {
		e.asm.mu.Lock()
		e.asm.testAckAdvance, e.asm.testAuthorityContentionWait = nil, nil
		e.asm.mu.Unlock()
	})
	return calls, waits
}

var errTestAckContended = errors.New("test: transition is conditioned on the authority at a sequence it no longer stands at")

// D3: one contended advance is re-attempted inside the same acknowledgement, after a contention
// wait and a fresh read, instead of waiting out the continuation's delay.
//
// Mutation M5: give the re-attempt loop a budget of one attempt -> one advance call, and the
// register is still standing when the refused PUBREC returns.
func TestMQTTAcknowledgedReleaseReattemptsAContendedAdvance(t *testing.T) {
	e, pi, subject := testAckReleaseFix(t, "ack-release-contended")
	calls, waits := testAckReleaseHooks(t, e, pi, func(n int64, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		if n == 1 {
			return mqttOpOutcome{}, errTestAckContended // refused, nothing written
		}
		return write()
	})
	if err := e.c.mqttProcessPubRec(pi, mqttReasonUnspecifiedError); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 2 || waits.Load() != 1 {
		t.Fatalf("the contended advance must be re-attempted once, after one contention wait, within the "+
			"acknowledgement: %d advance calls, %d waits", calls.Load(), waits.Load())
	}
	if _, smsg, err := e.asm.loadInflightRecord(subject); err != nil || smsg != nil {
		t.Fatalf("the acknowledged register must be gone when the refused PUBREC returns (err %v, present %v)", err, smsg != nil)
	}
}

// D3: an advance that LANDED behind a lost response is adopted by the re-attempt's fresh read
// (publish_terminal), never advanced a second time.
//
// Mutation M6: re-attempt by resubmitting the first attempt's advance instead of re-running the
// attempt -> a second advance call.
func TestMQTTAcknowledgedReleaseAdoptsALandedAdvance(t *testing.T) {
	e, pi, subject := testAckReleaseFix(t, "ack-release-landed")
	calls, _ := testAckReleaseHooks(t, e, pi, func(n int64, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		out, err := write()
		if n == 1 && err == nil {
			return out, errors.New("test: the advance landed but its response was lost")
		}
		return out, err
	})
	if err := e.c.mqttProcessPubRec(pi, mqttReasonUnspecifiedError); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatalf("a landed advance must be adopted, not advanced again: %d advance calls", calls.Load())
	}
	if _, smsg, err := e.asm.loadInflightRecord(subject); err != nil || smsg != nil {
		t.Fatalf("the acknowledged register must be gone when the refused PUBREC returns (err %v, present %v)", err, smsg != nil)
	}
}

// D3: the budget is bounded. An advance refused every time is attempted exactly
// mqttForegroundAcquireAttempts times within the acknowledgement, and the continuation finishes
// it once the contention ends.
//
// Mutation M5 (as above) -> one call instead of the budget.
func TestMQTTAcknowledgedReleaseExhaustsToTheContinuation(t *testing.T) {
	e, pi, subject := testAckReleaseFix(t, "ack-release-exhausted")
	var refuse atomic.Bool
	refuse.Store(true)
	calls, waits := testAckReleaseHooks(t, e, pi, func(_ int64, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		if refuse.Load() {
			return mqttOpOutcome{}, errTestAckContended
		}
		return write()
	})
	if err := e.c.mqttProcessPubRec(pi, mqttReasonUnspecifiedError); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != mqttForegroundAcquireAttempts || waits.Load() != mqttForegroundAcquireAttempts-1 {
		t.Fatalf("an always-contended advance must use exactly its budget: %d calls (want %d), %d waits",
			calls.Load(), mqttForegroundAcquireAttempts, waits.Load())
	}
	if cur, _, err := e.asm.loadInflightRecord(subject); err != nil || cur == nil || cur.State != mqttInflightPublish {
		t.Fatalf("an exhausted release must leave the register for its continuation: %+v (%v)", cur, err)
	}
	refuse.Store(false)
	e.s.finishOwedTerminals()
	testCustodyEventually(t, "the continuation finishes the release", func() bool {
		_, smsg, err := e.asm.loadInflightRecord(subject)
		return err == nil && smsg == nil
	})
}
