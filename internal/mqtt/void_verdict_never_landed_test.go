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
	"errors"
	"sync/atomic"
	"testing"

	"github.com/nats-io/nuid"
)

// A void verdict names an allocation whose register may exist or may still land. Once the
// allocation's admission is proven never to have landed (mqttAdmissionRemoval.neverLanded), or
// never opened (admissionNeverOpenedLocked), there is nothing left to call void and no verdict
// stays behind.

// testVoidVerdict reports whether the session holds a void verdict for nonce.
func testVoidVerdict(sess *mqttSession, nonce string) bool {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	_, held := sess.voidedRegNonces[nonce]
	return held
}

// testEntryStands reports whether pi still has a scheduling entry.
func testEntryStands(sess *mqttSession, pi uint16) bool {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return sess.pendingPublish[pi] != nil
}

// testRequireNoDurableVerdict saves the session record and requires it to name no void verdict.
func testRequireNoDurableVerdict(t *testing.T, e *testInflightEnv) {
	t.Helper()
	if err := testSessSave(t, e.sess); err != nil {
		t.Fatalf("persist the session record: %v", err)
	}
	ps, _, err := e.asm.loadFenceSession(e.sess.idHash)
	if err != nil || ps == nil {
		t.Fatalf("load the session record: %+v (%v)", ps, err)
	}
	if len(ps.VoidedRegs) != 0 {
		t.Errorf("the session record still names %d void verdict(s)", len(ps.VoidedRegs))
	}
}

func testWriteRefusedUnsent(func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
	return mqttOpOutcome{}, errors.New("test: the admission write was refused before it was sent")
}

func testRereadStore(e *testInflightEnv, subject string) (*mqttInflightRecord, *StoredMsg, error) {
	return e.asm.jsa.loadInflightRecord(subject)
}

// testUnsentHandledWrite runs the admission write with its commit failing before it is sent: the
// attempt carries a handle, and nothing landed.
func testUnsentHandledWrite(t *testing.T, e *testInflightEnv) func(func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
	return func(write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		hook := func(*mqttAuthorityTransition, func() (uint64, error)) (uint64, error) {
			return 0, errors.New("test: the batch never left")
		}
		e.asm.jsa.testTransitionCommit.Store(&hook)
		defer e.asm.jsa.testTransitionCommit.Store(nil)
		out, err := write()
		if err == nil || out.Handle == nil {
			t.Errorf("fixture: the failed attempt must carry a handle, got %+v (%v)", out, err)
		}
		return out, err
	}
}

func testSettleAs(e *testInflightEnv, v mqttTransitionVerdict, while *atomic.Bool) {
	e.asm.mu.Lock()
	defer e.asm.mu.Unlock()
	e.asm.testCustodyResolve = func(*mqttTransitionHandle, string) (mqttTransitionVerdict, bool) {
		return v, while.Load()
	}
}

// TestACancelledAdmissionThatNeverLandedLeavesNoVerdict: every attempt of a cancelled admission is
// refused before it is sent. When the admission returns, its verdict and its parked reservation are
// gone, the identifier stays excluded until its subject is read absent, and the record names no
// verdict.
//
// Mutation M1: finishAdmissionCustody does not retire the verdict -> it stays.
func TestACancelledAdmissionThatNeverLandedLeavesNoVerdict(t *testing.T) {
	f := testRunSingleUnread(t, "void-never-landed", testSingleUnreadOpts{
		cancel: true, first: testWriteRefusedUnsent, later: testWriteRefusedUnsent, reread: testRereadStore,
	})
	f.e.sess.mu.Lock()
	excluded := f.e.sess.slotExclusionInstLocked(f.pi) != 0
	f.e.sess.mu.Unlock()
	if testVoidVerdict(f.e.sess, f.nonce) {
		t.Error("the verdict of an admission that never landed stayed")
	}
	if testEntryStands(f.e.sess, f.pi) {
		t.Error("the cancelled reservation stayed parked")
	}
	if !excluded {
		t.Error("the identifier was freed without a confirmed absence of its subject")
	}
	testRequireNoDurableVerdict(t, f.e)
}

// TestAnUnresolvedAttemptKeepsItsVerdictUntilItIsProvenNeverLanded: the last attempt's outcome is
// not known when the admission returns, so the verdict stays; the custody reconciler then proves the
// attempt never landed, and the verdict goes.
//
// Mutation M2: the reconciler's never-landed arm does not retire -> the verdict stays. Mutation M5:
// a reservation with an unsettled attempt is removed at finish -> the verdict goes too early.
func TestAnUnresolvedAttemptKeepsItsVerdictUntilItIsProvenNeverLanded(t *testing.T) {
	var unresolved atomic.Bool
	unresolved.Store(true)
	var e *testInflightEnv
	f := testRunSingleUnread(t, "void-unresolved", testSingleUnreadOpts{
		cancel: true,
		before: func(f *testSingleUnread) { e = f.e; testSettleAs(e, mqttTransitionUnresolved, &unresolved) },
		first: func(write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
			return testUnsentHandledWrite(t, e)(write)
		},
		later: testWriteRefusedUnsent, reread: testRereadStore,
	})
	if !testVoidVerdict(e.sess, f.nonce) || !testCustodyHasAdmission(e.sess, f.nonce) {
		t.Fatal("an attempt that may still land lost its verdict or its reservation")
	}
	unresolved.Store(false)
	f.release()
	testCustodyKick(e.sess)
	testCustodyEventually(t, "the attempt proven never landed retires the verdict", func() bool {
		return !testCustodyHasAdmission(e.sess, f.nonce) && !testVoidVerdict(e.sess, f.nonce)
	})
	testRequireNoDurableVerdict(t, e)
}

// TestALandedCancelledAdmissionKeepsItsVerdict: the write landed, so the verdict is what calls its
// register void until the queued withdrawal ends the exchange.
func TestALandedCancelledAdmissionKeepsItsVerdict(t *testing.T) {
	f := testRunSingleUnread(t, "void-landed", testSingleUnreadOpts{cancel: true})
	f.requireQueued(t)
	if !testVoidVerdict(f.e.sess, f.nonce) {
		t.Fatal("the verdict of a landed register was retired as never landed")
	}
	f.readsResolve()
	f.requireWithdrawnOnRelease(t)
}

// TestARetiredScopeIsNotProofThatAnAdmissionNeverLanded: the attempt is dropped because its scope
// retired, which says nothing about whether it committed, so the verdict stays.
//
// Mutation M4: the removal result ignores scopeRetired -> the verdict goes.
func TestARetiredScopeIsNotProofThatAnAdmissionNeverLanded(t *testing.T) {
	var retired atomic.Bool
	retired.Store(true)
	var e *testInflightEnv
	f := testRunSingleUnread(t, "void-scope-retired", testSingleUnreadOpts{
		cancel: true,
		before: func(f *testSingleUnread) { e = f.e; testSettleAs(e, mqttTransitionRetired, &retired) },
		first: func(write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
			return testUnsentHandledWrite(t, e)(write)
		},
		later: testWriteRefusedUnsent, reread: testRereadStore,
	})
	if testCustodyHasAdmission(e.sess, f.nonce) {
		t.Fatal("fixture: the reservation must be gone once its only attempt is dropped")
	}
	if !testVoidVerdict(e.sess, f.nonce) {
		t.Fatal("a retired scope was read as proof that the admission never landed")
	}
}

// testStageDrainOf cancels f's allocation the way an UNSUBSCRIBE's drain staging does.
func testStageDrainOf(f *t36Fix) {
	const sid = "foo"
	cc := &ConsumerConfig{Durable: f.dur, DeliverSubject: mqttSubPrefix + nuid.Next()}
	f.e.sess.mu.Lock()
	defer f.e.sess.mu.Unlock()
	f.e.sess.cons = map[string]*ConsumerConfig{sid: cc}
	f.e.sess.stageDrain(sid, cc, nil, mqttLicenceOf(f.e.c))
}

func testTeardownOf(f *t36Fix) {
	f.e.sess.mu.Lock()
	defer f.e.sess.mu.Unlock()
	f.e.sess.voidRegistrationsLocked(f.dur, mqttLicenceOf(f.e.c))
}

// TestADrainAfterTheReservationOpenedLeavesNoVerdict: the drain untracks the entry between the
// opening and the first write. Its verdict is staged, since a write could have been out, and goes
// when the admission returns having submitted nothing.
//
// Mutation M1: finishAdmissionCustody does not retire the verdict -> it stays.
func TestADrainAfterTheReservationOpenedLeavesNoVerdict(t *testing.T) {
	f := newT36Fix(t, "void-drain-after-open")
	writes := testCountAdmitWrites(t, f.e, nil)
	var staged atomic.Bool
	f.e.asm.mu.Lock()
	f.e.asm.testAdmitReserved = func(_ *mqttSession, n string) {
		if n == f.nonce {
			testStageDrainOf(f)
			staged.Store(testVoidVerdict(f.e.sess, f.nonce))
		}
	}
	f.e.asm.mu.Unlock()
	if f.admit() {
		t.Fatal("a cancelled allocation was admitted")
	}
	if !staged.Load() {
		t.Error("a cancellation under an open reservation staged no verdict")
	}
	if n := writes.Load(); n != 0 {
		t.Errorf("a cancelled allocation submitted %d write(s)", n)
	}
	if testVoidVerdict(f.e.sess, f.nonce) || testEntryStands(f.e.sess, f.pi) {
		t.Error("an admission that submitted nothing left its verdict or its entry")
	}
	testRequireNoDurableVerdict(t, f.e)
}

// TestACancellationBeforeTheReservationOpensStagesNoVerdict: no write was submitted and none can
// be, so there is nothing to call void, and the entry goes with the cancellation. The admission
// entered afterwards writes nothing.
//
// Mutation M6: the verdict is staged whatever the custody -> it stays; the slot-only exclusion is
// dropped -> the slot-only verdict goes.
func TestACancellationBeforeTheReservationOpensStagesNoVerdict(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cancel func(*t36Fix)
	}{
		{"drain", testStageDrainOf},
		{"teardown", testTeardownOf},
		{"consumer purge", func(f *t36Fix) {
			f.e.sess.mu.Lock()
			defer f.e.sess.mu.Unlock()
			f.e.sess.purgeConsumerPendingLocked(f.dur, mqttLicenceOf(f.e.c))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newT36Fix(t, "void-before-open")
			writes := testCountAdmitWrites(t, f.e, nil)
			tc.cancel(f)
			if testVoidVerdict(f.e.sess, f.nonce) {
				t.Error("a verdict was staged for an allocation no register can carry")
			}
			if testEntryStands(f.e.sess, f.pi) {
				t.Error("an entry with no store to wait for outlived its cancellation")
			}
			if f.admit() {
				t.Fatal("a cancelled allocation was admitted")
			}
			if n := writes.Load(); n != 0 {
				t.Errorf("a cancelled allocation submitted %d write(s)", n)
			}
			testRequireNoDurableVerdict(t, f.e)
		})
	}
	t.Run("a slot-only allocation still stages its verdict", func(t *testing.T) {
		// Its store takes no reservation, so the absence of one says nothing.
		e := testNewInflightEnv(t, "void-slot-only")
		dur := mqttQ2AffineConsumerDurablePrefix + nuid.Next()
		e.sess.mu.Lock()
		pi, _ := e.sess.trackPublish(dur, testInflightAckSubject(dur, 41, 1), mqttOfferOrigin{})
		nonce := e.sess.pendingPublish[pi].regNonce
		e.sess.voidRegistrationsLocked(dur, mqttLicenceOf(e.c))
		e.sess.mu.Unlock()
		if !testVoidVerdict(e.sess, nonce) || !testEntryStands(e.sess, pi) {
			t.Error("a slot-only store that may be out lost its verdict or its reservation")
		}
	})
	t.Run("a stale licence is refused", func(t *testing.T) {
		f := newT36Fix(t, "void-stale-licence")
		f.e.sess.mu.Lock()
		defer f.e.sess.mu.Unlock()
		ack := f.e.sess.pendingPublish[f.pi]
		if f.e.sess.cancelRegPendingLocked(ack, mqttDestroyLicence{}) {
			t.Error("a connection that no longer decides for this session cancelled an allocation")
		}
	})
}

// TestADiscardThatLosesItsEntryToATeardownLeavesNoReservation: Message Expiry decides to discard a
// fresh delivery, and a teardown cancels the allocation before the discard removes it. The discard
// has nothing left to remove and no admission follows, so nothing else would ever settle a
// reservation left standing: its identifier and its Receive Maximum charge would be held for the
// life of the session.
//
// Mutation M8: the teardown arms leave a cancelled hold for a never-opened allocation -> it stays.
func TestADiscardThatLosesItsEntryToATeardownLeavesNoReservation(t *testing.T) {
	f := newT36Fix(t, "void-discard-lost")
	mqttTestDiscardDecidedHook.Set(func(s *mqttSession, pi uint16) {
		if s == f.e.sess && pi == f.pi {
			testTeardownOf(f)
		}
	})
	t.Cleanup(func() { mqttTestDiscardDecidedHook.Set(nil) })
	before := testOccupancy(f.e)
	f.e.sess.discardUnsentDelivery(f.e.c, f.pi, &mqttEntryIdentity{jsDur: f.dur, sseq: f.sseq, nonce: f.nonce},
		mqttLicenceOf(f.e.c), testInflightAckSubject(f.dur, f.sseq, 1))
	if testEntryStands(f.e.sess, f.pi) {
		t.Error("the cancelled reservation has nobody left to settle it")
	}
	if got := testOccupancy(f.e); got != before-1 {
		t.Errorf("the discarded delivery still holds its Receive Maximum charge: occupancy %d, was %d", got, before)
	}
	if testCustodyMints(f.e.sess, f.pi) == f.pi {
		t.Error("the identifier was freed without a confirmed absence of its subject")
	}
	f.e.asm.addSession(f.e.sess, true)
	f.e.sess.runExclusionReclaim(mqttExclusionReclaimDelay)
	if testCustodyMints(f.e.sess, f.pi) != f.pi {
		t.Error("the identifier is not allocatable once its subject was read absent")
	}
}

// TestARefusedBatchLeavesNoVerdictOfItsCancelledDeliveries: both deliveries of a batch are cancelled
// while its write is out, one leaving a cancelled hold and one untracked by a drain, and the write
// is refused unsent.
//
// Mutation M1: finishAdmissionCustody does not retire the verdict -> the untracked one's stays (the
// batch's own entry check retires a hold's).
func TestARefusedBatchLeavesNoVerdictOfItsCancelledDeliveries(t *testing.T) {
	b := testNewReadBackBatch(t, "void-batch")
	lic := mqttLicenceOf(b.e.c)
	b.admit(t, func(write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		testCancelWithHold(b.e, b.items[0], lic)
		testCancelAsDrainStaging(b.e, b.items[1], lic)
		for _, it := range b.items {
			if !testVoidVerdict(b.e.sess, it.nonce) {
				t.Error("fixture: a cancellation under an open reservation must stage its verdict")
			}
		}
		return testWriteRefusedUnsent(write)
	})
	for _, it := range b.items {
		if it.stored || testVoidVerdict(b.e.sess, it.nonce) || testEntryStands(b.e.sess, it.pi) {
			t.Errorf("delivery %d of the refused batch: stored=%v verdict=%v entry=%v, want none", it.sseq,
				it.stored, testVoidVerdict(b.e.sess, it.nonce), testEntryStands(b.e.sess, it.pi))
		}
	}
	testRequireNoDurableVerdict(t, b.e)
}

// TestOnlyARemovalWithEveryAttemptNeverLandedProvesNoRegister is the ledger's rule, by history.
//
// Mutations: M3 (landed ignored), M4 (scopeRetired ignored), M5 (removal with an unsettled
// attempt) and M9 (the held exchange ignored) each fail their row.
func TestOnlyARemovalWithEveryAttemptNeverLandedProvesNoRegister(t *testing.T) {
	const gen, nonce = "gen", "nonce"
	h, h2 := new(mqttTransitionHandle), new(mqttTransitionHandle)
	finish := func(l *mqttCustodyLedger) mqttAdmissionRemoval { return l.finishAdmission(gen, nonce) }
	for _, tc := range []struct {
		name string
		run  func(l *mqttCustodyLedger) mqttAdmissionRemoval
		want mqttAdmissionRemoval
	}{
		{"nothing submitted", finish, mqttAdmissionRemoval{freed: true, neverLanded: true}},
		{"every attempt never landed", func(l *mqttCustodyLedger) mqttAdmissionRemoval {
			l.recordAttempt(gen, nonce, mqttCustodyAttempt{handle: h, lin: nonce})
			l.attemptNeverLanded(gen, nonce, h)
			return finish(l)
		}, mqttAdmissionRemoval{freed: true, neverLanded: true}},
		{"settled after the ladder returned", func(l *mqttCustodyLedger) mqttAdmissionRemoval {
			l.recordAttempt(gen, nonce, mqttCustodyAttempt{handle: h, lin: nonce})
			if r := finish(l); r != (mqttAdmissionRemoval{}) {
				t.Errorf("a reservation with an unsettled attempt was removed: %+v", r)
			}
			return l.attemptNeverLanded(gen, nonce, h)
		}, mqttAdmissionRemoval{freed: true, neverLanded: true}},
		{"a register-only replacement landed on another lineage", func(l *mqttCustodyLedger) mqttAdmissionRemoval {
			l.recordAttempt(gen, nonce, mqttCustodyAttempt{handle: h, lin: "occupant"})
			l.attemptLanded(gen, nonce, h, "occupant")
			return finish(l)
		}, mqttAdmissionRemoval{}},
		{"one attempt's scope retired, a later one never landed", func(l *mqttCustodyLedger) mqttAdmissionRemoval {
			l.recordAttempt(gen, nonce, mqttCustodyAttempt{handle: h, lin: nonce})
			l.attemptRetired(gen, nonce, h)
			l.recordAttempt(gen, nonce, mqttCustodyAttempt{handle: h2, lin: nonce})
			l.attemptNeverLanded(gen, nonce, h2)
			return finish(l)
		}, mqttAdmissionRemoval{freed: true}},
		{"an exchange of its own lineage was observed", func(l *mqttCustodyLedger) mqttAdmissionRemoval {
			l.heldExchanges[nonce] = &mqttCustodyExchange{pi: 7}
			return finish(l)
		}, mqttAdmissionRemoval{freed: true}},
		{"another generation", func(l *mqttCustodyLedger) mqttAdmissionRemoval {
			return l.finishAdmission("other", nonce)
		}, mqttAdmissionRemoval{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := newMQTTCustodyLedger(gen)
			if !l.openAdmission(gen, nonce, 7) {
				t.Fatal("fixture: the admission could not be opened")
			}
			if got := tc.run(l); got != tc.want {
				t.Errorf("removal %+v, want %+v", got, tc.want)
			}
		})
	}
}

// TestARetiredSourceWhoseConsumerIsGoneEndsWithItsExchange: a source acknowledgement that was never
// confirmed retires the source on the register, and then the source's consumer is deleted, so nothing
// can ever confirm it. The retirement is not parked for good: the register keeps its identifier
// through a cold resume, and the client's own PUBCOMP removes the register, the retirement and the
// exclusion.
//
// Mutation M7: finalizeTerminalSlotObserved retains a Lost source -> the terminal register stays.
func TestARetiredSourceWhoseConsumerIsGoneEndsWithItsExchange(t *testing.T) {
	f := testOrdinaryOffered(t)
	e := f.e
	e.asm.mu.Lock()
	e.asm.testInflightSourceAck = func(string) error { return errors.New("test: the confirmation was lost") }
	e.asm.mu.Unlock()
	if err := e.c.mqttProcessPubRec(f.pi, mqttReasonSuccess); err != nil {
		t.Fatal(err)
	}
	testCustodyEventually(t, "the PUBREC to retire the source on a pubrel_ready register", func() bool {
		r, _ := f.register(t)
		return r != nil && r.State == mqttInflightPubRelReady && r.PubRelStreamSeq != 0 && r.Retired
	})
	r, _ := f.register(t)
	if _, err := e.asm.jsa.deleteConsumer(mqttStreamName, r.Dur, false, mqttDeleteForeground); err != nil {
		t.Fatalf("delete the source consumer: %v", err)
	}
	if st := e.asm.inflightSourceState(r); st != mqttInflightSourceLost {
		t.Fatalf("fixture: a source whose consumer is gone reads %v, want Lost", st)
	}

	restored := testColdResume(t, e)
	restored.mu.Lock()
	restored.c, restored.pubRelSubscribed = e.c, true
	restored.mu.Unlock()
	e.c.mqtt.sess, e.sess = restored, restored
	testAcceptRigConnection(t, e.asm, restored, e.c)
	if cur, _ := f.register(t); cur == nil || !cur.Retired || cur.Nonce != f.nonce {
		t.Fatalf("the cold resume did not leave the retired register standing: %+v", cur)
	}
	if testCustodyMints(restored, f.pi) == f.pi {
		t.Fatal("an identifier the client may hold became allocatable")
	}

	testDeliverPubRelCorrelated(t, e, f.pi, testInflightAckSubject(r.PubRelDurable, r.PubRelStreamSeq, 1),
		r.Nonce, r.Dur, r.Seq)
	e.s.finishOwedActions()
	testCustodyEventually(t, "the PUBREL action to drain", func() bool {
		cur, _ := f.register(t)
		return cur != nil && cur.ActionToken == _EMPTY_
	})
	e.c.mqttProcessPubComp(f.pi)
	e.s.finishOwedTerminals()
	testCustodyEventually(t, "PUBCOMP to remove the register, the retirement and the exclusion", func() bool {
		cur, _ := f.register(t)
		restored.mu.Lock()
		retired := restored.srcAckOwed[mqttDeferredKey{jsDur: r.Dur, sseq: r.Seq}] != nil
		restored.mu.Unlock()
		return cur == nil && !retired && testCustodyMints(restored, f.pi) == f.pi
	})
	if testVoidVerdict(restored, f.nonce) {
		t.Error("a transmitted exchange was called void")
	}
}
