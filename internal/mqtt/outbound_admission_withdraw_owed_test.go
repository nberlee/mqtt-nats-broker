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

// An authority admission that gives up on a cancelled allocation whose fresh-lineage attempt
// landed, or may still land, queues the withdrawal of that exchange for the custody dispatcher:
// the single ladder at its exhaustion, receipt-pressure, unreadable-register and withheld-
// replacement exits, and a batch whose write could not be resolved. A live allocation queues
// nothing, and nor does an attempt that continued an occupant's lineage.

// testSingleUnread is one single-ladder admission of a tracked delivery, cancelled (or not) while
// its first write is in flight.
type testSingleUnread struct {
	e       *testInflightEnv
	pi      uint16
	nonce   string
	subject string
	gen     string
	lin     string
	dur     string
	sseq    uint64
	release func()
	stored  bool
}

// testSingleUnreadOpts shapes the admission: first replaces the first write (nil runs it), later
// every later write (nil runs it), and reread answers every load of the subject once the first
// write ran (nil fails it).
type testSingleUnreadOpts struct {
	cancel bool
	first  func(write func() (mqttOpOutcome, error)) (mqttOpOutcome, error)
	later  func(write func() (mqttOpOutcome, error)) (mqttOpOutcome, error)
	reread func(e *testInflightEnv, subject string) (*mqttInflightRecord, *StoredMsg, error)
	// before runs after tracking and before the admission; afterHold once the dispatcher is held.
	before    func(f *testSingleUnread)
	afterHold func(f *testSingleUnread)
}

func testRunSingleUnread(t *testing.T, clientID string, o testSingleUnreadOpts) *testSingleUnread {
	t.Helper()
	e := testNewInflightEnv(t, clientID)
	testReadyForRealPubRelDelivery(t, e)
	f := &testSingleUnread{e: e, dur: testSharedSrcDur, sseq: testSharedSrcSeq}
	e.admissionPrerequisites(t, f.dur, 1)
	e.sess.mu.Lock()
	pi, isNew := e.sess.trackPublish(f.dur, testInflightAckSubject(f.dur, f.sseq, 1), mqttOfferOrigin{})
	e.sess.mu.Unlock()
	if pi == 0 || !isNew {
		t.Fatalf("trackPublish: pi=%d new=%v", pi, isNew)
	}
	e.acceptUnderServingAuthority(t)
	lic := mqttLicenceOf(e.c)
	f.pi, f.nonce = pi, e.nonceOf(pi)
	e.sess.mu.Lock()
	f.subject, f.gen = mqttInflightSubject(e.sess.idHash, e.sess.gen, pi), e.sess.gen
	e.sess.mu.Unlock()
	f.lin, _ = mqttLineageForWrite(mqttLineageWriteCreate, nil, f.nonce)
	if o.before != nil {
		o.before(f)
	}
	f.release = testHoldCustodyDispatcher(t, e.sess)
	if o.afterHold != nil {
		o.afterHold(f)
	}
	var writes atomic.Int32
	var wrote atomic.Bool
	var fixtureErr atomic.Value
	e.asm.mu.Lock()
	e.asm.testAdmitWrite = func(s *mqttSession, _ bool, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		if s != e.sess {
			return write()
		}
		if writes.Add(1) != 1 {
			if o.later != nil {
				return o.later(write)
			}
			return write()
		}
		if o.cancel {
			e.sess.mu.Lock()
			ack := e.sess.pendingPublish[pi]
			if ack == nil || !ack.regPending || ack.regNonce != f.nonce || !e.sess.cancelRegPendingLocked(ack, lic) {
				fixtureErr.Store("the allocation could not be cancelled while its write was in flight")
			} else {
				e.sess.setPendingLocked(mqttPendingPublishMap, pi, mqttExpectExactly(ack), mqttNewCancelledHold(f.nonce))
			}
			e.sess.mu.Unlock()
		}
		defer wrote.Store(true)
		if o.first != nil {
			return o.first(write)
		}
		return write()
	}
	e.asm.testInflightLoad = func(subject string) (*mqttInflightRecord, *StoredMsg, error) {
		if subject == f.subject && wrote.Load() {
			if o.reread != nil {
				return o.reread(e, subject)
			}
			return nil, nil, errors.New("test: the register could not be read")
		}
		return e.asm.jsa.loadInflightRecord(subject)
	}
	e.asm.mu.Unlock()
	t.Cleanup(func() {
		e.asm.mu.Lock()
		e.asm.testAdmitWrite = nil
		e.asm.testInflightLoad = nil
		e.asm.testInflightMarkerLoad = nil
		e.asm.testCustodyResolve = nil
		e.asm.testWithdrawUnsent = nil
		e.asm.mu.Unlock()
	})
	f.stored = e.admitTracked(t, pi, f.dur, f.sseq, f.nonce, nil)
	if msg, _ := fixtureErr.Load().(string); msg != "" {
		t.Fatalf("fixture: %s", msg)
	}
	if !wrote.Load() {
		t.Fatal("fixture: the admission write was never reached")
	}
	if f.stored {
		t.Fatal("an admission whose reads never resolved was confirmed")
	}
	return f
}

// readsResolve lets every later load of the subject through.
func (f *testSingleUnread) readsResolve() {
	f.e.asm.mu.Lock()
	f.e.asm.testInflightLoad = nil
	f.e.asm.mu.Unlock()
}

func (f *testSingleUnread) fix() *testWithdrawFix {
	return &testWithdrawFix{e: f.e, pi: f.pi, subject: f.subject, gen: f.gen, lin: f.lin, nonce: f.nonce, sseq: f.sseq}
}

// requireQueued asserts the allocation's withdrawal is queued for its fresh lineage under the
// admitting connection's licence, and returns it.
func (f *testSingleUnread) requireQueued(t *testing.T) *mqttWithdrawOwed {
	t.Helper()
	w := testOwedWithdrawal(f.e, f.lin)
	if w == nil || w.nonce != f.nonce || w.subject != f.subject || w.gen != f.gen || !w.lic.entOK ||
		w.lic.ent != mqttLicenceOf(f.e.c).ent {
		t.Fatalf("the exit did not queue this allocation's withdrawal under the admitting licence: %+v", w)
	}
	return w
}

// testRequireSharedDependant asserts whether the shared exchange x still withholds the release of the
// acquisition it depends on, by the release's own enumeration: a shared delivery holds no resource.
func testRequireSharedDependant(t *testing.T, jsa *mqttJSA, x *mqttOutboundExchange, standing bool) {
	t.Helper()
	if x == nil || x.SharedAcq == nil {
		t.Fatalf("fixture: the obligation depends on no acquisition, so its release proves nothing: %+v", x)
	}
	census, err := mqttTraverseGenerationInventory(jsa, nil, x.ID, x.Epoch, x.Gen, nil)
	if err != nil || len(census.uncertain) != 0 {
		t.Fatalf("the generation's inventory does not read whole: %+v (%v)", census, err)
	}
	owes := false // as sharedReleaseDependants judges each exchange of the acquisition
	for _, o := range census.live {
		owes = owes || o.Nonce == x.Nonce && o.SharedAcq != nil && *o.SharedAcq == *x.SharedAcq && o.Phase == mqttExchangePublish
	}
	if owes != standing {
		t.Fatalf("exchange %q withholds the release of its acquisition: %v, want %v", x.Nonce, owes, standing)
	}
	if rerr := jsa.sharedReleaseDependants(x.ID, x.Epoch, x.Gen, *x.SharedAcq); standing && !errors.Is(rerr, errMQTTSharedReleaseWithheld) {
		t.Fatalf("the acquisition's release answers %v, want it withheld", rerr)
	}
}

// requireWithdrawnOnRelease releases the dispatcher and waits for the withdrawal: the exchange
// ends WithdrawnUnsent, its dependency on the group's acquisition and its ledger charge go, the
// register is this allocation's tombstone.
func (f *testSingleUnread) requireWithdrawnOnRelease(t *testing.T) {
	t.Helper()
	x := f.fix().exchange(t)
	if x == nil || x.Phase != mqttExchangePublish {
		t.Fatalf("the exchange did not stand at Publish before the retry: %+v", x)
	}
	testRequireSharedDependant(t, &f.e.asm.jsa, x, true)
	f.release()
	waitFor(t, "the dispatcher to withdraw the cancelled admission", func() bool {
		x, _, err := f.e.asm.jsa.loadOutboundExchange(f.e.sess.id, f.e.asm.sessStreamEpoch, f.gen, f.lin)
		return err == nil && x != nil && x.Phase == mqttExchangeWithdrawnUnsent && testOwedWithdrawal(f.e, f.lin) == nil
	})
	testRequireSharedDependant(t, &f.e.asm.jsa, f.fix().exchange(t), false)
	if cur, _ := f.fix().register(t); cur == nil || !cur.Cancelled || cur.Nonce != f.nonce || cur.Lin != f.lin {
		t.Errorf("the register is not this allocation's cancellation tombstone: %+v", cur)
	}
	waitFor(t, "the custody ledger to drop the withdrawn exchange's charge", func() bool {
		f.e.sess.mu.Lock()
		defer f.e.sess.mu.Unlock()
		return !f.e.sess.custody.chargesPI(f.pi)
	})
}

// TestACancelledSingleAdmissionWhoseReadsNeverResolveIsWithdrawnByTheDispatcher: the ladder's
// exhaustion exit queues the cancelled allocation's withdrawal, and the dispatcher withdraws it.
//
// Mutation m12: the final exit keeps the plain abandonment -> no record.
func TestACancelledSingleAdmissionWhoseReadsNeverResolveIsWithdrawnByTheDispatcher(t *testing.T) {
	f := testRunSingleUnread(t, "single-owed-withdraw", testSingleUnreadOpts{cancel: true})
	f.requireQueued(t)
	f.readsResolve()
	f.requireWithdrawnOnRelease(t)
}

// TestALiveSingleAdmissionWhoseReadsNeverResolveOwesNoWithdrawal: the same exhaustion for an
// allocation nobody cancelled queues nothing; its exchange stays at Publish.
//
// Mutation m13: the helper queues whatever the abandonment reports -> a record for a live delivery.
func TestALiveSingleAdmissionWhoseReadsNeverResolveOwesNoWithdrawal(t *testing.T) {
	f := testRunSingleUnread(t, "single-owed-live", testSingleUnreadOpts{})
	f.e.sess.mu.Lock()
	owed := len(f.e.sess.withdrawOwed)
	f.e.sess.mu.Unlock()
	if owed != 0 {
		t.Errorf("a live delivery's exhaustion queued %d withdrawal(s)", owed)
	}
	if x := f.fix().exchange(t); x == nil || x.Phase != mqttExchangePublish {
		t.Errorf("the live delivery's exchange left Publish: %+v", x)
	}
}

// TestACancelledSingleAdmissionEndedByReceiptPressureIsWithdrawnByTheDispatcher: the attempt after
// the landing is refused at a spent receipt budget; the release cannot prove the allocation
// unsubmitted and falls back to the abandonment, which queues the withdrawal.
//
// Mutation m14: releaseUnsubmittedAllocation's fallback keeps the plain abandonment -> no record.
func TestACancelledSingleAdmissionEndedByReceiptPressureIsWithdrawnByTheDispatcher(t *testing.T) {
	f := testRunSingleUnread(t, "single-owed-pressure", testSingleUnreadOpts{
		cancel: true,
		later: func(func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
			return mqttOpOutcome{}, errMQTTReceiptBudget
		},
	})
	f.requireQueued(t)
	f.readsResolve()
	f.requireWithdrawnOnRelease(t)
}

// TestACancelledSingleAdmissionMeetingAnUndecodableRegisterIsWithdrawnByTheDispatcher: the
// re-read finds the subject present but undecodable, which the classifier refuses; that does not
// show the landed write moved, so the withdrawal is queued.
//
// Mutation m15: the refusal's unreadable shape keeps the plain abandonment -> no record.
func TestACancelledSingleAdmissionMeetingAnUndecodableRegisterIsWithdrawnByTheDispatcher(t *testing.T) {
	var loads atomic.Int32
	f := testRunSingleUnread(t, "single-owed-undecodable", testSingleUnreadOpts{
		cancel: true,
		reread: func(e *testInflightEnv, subject string) (*mqttInflightRecord, *StoredMsg, error) {
			if loads.Add(1) == 1 {
				return nil, nil, errors.New("test: the read-back failed")
			}
			_, smsg, err := e.asm.jsa.loadInflightRecord(subject)
			if err != nil || smsg == nil {
				return nil, smsg, err
			}
			return nil, smsg, nil
		},
	})
	if loads.Load() < 2 {
		t.Fatalf("fixture: the ladder re-read the subject %d time(s)", loads.Load())
	}
	f.requireQueued(t)
	f.readsResolve()
	f.requireWithdrawnOnRelease(t)
}

// TestACancelledReplacementWithheldOverAnUnreadableMarkerIsWithdrawnByTheDispatcher: a create meets
// a same-delivery occupant of another allocation, its attempt unresolved; the re-read finds the
// occupant and its marker unreadable, so the replacement withholds, and the cancelled allocation
// cannot take the reservation. The unsettled attempt of its fresh lineage may still land, so the
// withdrawal is queued.
//
// Mutation m20: the withheld exit returns without the helper -> no record.
func TestACancelledReplacementWithheldOverAnUnreadableMarkerIsWithdrawnByTheDispatcher(t *testing.T) {
	var occupant string
	f := testRunSingleUnread(t, "single-owed-withheld", testSingleUnreadOpts{
		cancel: true,
		before: func(f *testSingleUnread) {
			e := f.e
			occupant = mqttNewInflightNonce()
			e.landAdmission(t, f.pi, 1, f.dur, f.sseq, occupant)
			e.asm.mu.Lock()
			e.asm.testCustodyResolve = func(*mqttTransitionHandle, string) (mqttTransitionVerdict, bool) {
				return mqttTransitionUnresolved, true
			}
			e.asm.testInflightMarkerLoad = func(subject string) (*StoredMsg, error) {
				if subject == f.subject+"."+mqttInflightMarkerSuffix {
					return nil, errors.New("test: the marker could not be read")
				}
				return e.asm.jsa.loadLastMsgFor(mqttSessStreamName, subject)
			}
			e.asm.mu.Unlock()
		},
		reread: func(e *testInflightEnv, subject string) (*mqttInflightRecord, *StoredMsg, error) {
			return e.asm.jsa.loadInflightRecord(subject)
		},
	})
	if cur, _ := f.fix().register(t); cur == nil || cur.Nonce != occupant {
		t.Fatalf("fixture: the occupant does not stand: %+v", cur)
	}
	f.e.sess.mu.Lock()
	unsettled := len(f.e.sess.custody.unsettledAttempts(f.gen, f.nonce))
	f.e.sess.mu.Unlock()
	if unsettled == 0 {
		t.Fatal("fixture: the create's attempt did not stay unsettled")
	}
	f.requireQueued(t)
}

// TestAnUnsettledAttemptIsSettledBeforeItsWithdrawal: the first write's response is lost before it
// commits and its attempt stays unsettled; the dispatcher settles it first and never withdraws
// while it is unsettled, even though no register stands yet. The write then lands late and settles
// landed, and the withdrawal ends the exchange.
//
// Mutation m16: the settle-first step removed -> the absent register retires the record (a
// withdrawal is attempted while the attempt is unsettled).
func TestAnUnsettledAttemptIsSettledBeforeItsWithdrawal(t *testing.T) {
	var held func() (mqttOpOutcome, error)
	fake := &mqttTransitionHandle{}
	var landed atomic.Bool
	var settles, withdrawals atomic.Int32
	f := testRunSingleUnread(t, "single-owed-unsettled", testSingleUnreadOpts{
		cancel: true,
		before: func(f *testSingleUnread) {
			e := f.e
			e.asm.mu.Lock()
			e.asm.testCustodyResolve = func(h *mqttTransitionHandle, step string) (mqttTransitionVerdict, bool) {
				if h != fake {
					return 0, false
				}
				settles.Add(1)
				if landed.Load() {
					return mqttTransitionLanded, true
				}
				return mqttTransitionUnresolved, true
			}
			e.asm.testWithdrawUnsent = func(req *mqttWithdrawUnsentRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
				withdrawals.Add(1)
				return write()
			}
			e.asm.mu.Unlock()
		},
		first: func(write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
			held = write
			return mqttOpOutcome{Handle: fake}, errors.New("test: the admission's response was lost")
		},
		later: func(func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
			return mqttOpOutcome{}, errors.New("test: refused before submission")
		},
	})
	f.requireQueued(t)
	if present := f.e.registerPresent(t, f.subject); present {
		t.Fatal("fixture: a register stands before the held write landed")
	}
	f.readsResolve()
	before := settles.Load()
	f.release()
	// Two settle-first units (resolve and abort each), or what an ungated unit does instead.
	waitFor(t, "the dispatcher to visit the owed withdrawal", func() bool {
		return settles.Load() >= before+4 || withdrawals.Load() != 0 || testOwedWithdrawal(f.e, f.lin) == nil
	})
	if n := withdrawals.Load(); n != 0 {
		t.Fatalf("%d withdrawal(s) were attempted while the admission's attempt was unsettled", n)
	}
	if testOwedWithdrawal(f.e, f.lin) == nil {
		t.Fatal("the owed withdrawal retired while its admission's attempt was unsettled")
	}
	// The write lands late, and its attempt settles landed.
	if _, err := held(); err != nil {
		t.Fatalf("the held write did not land: %v", err)
	}
	landed.Store(true)
	waitFor(t, "the dispatcher to withdraw the late landing", func() bool {
		x, _, err := f.e.asm.jsa.loadOutboundExchange(f.e.sess.id, f.e.asm.sessStreamEpoch, f.gen, f.lin)
		return err == nil && x != nil && x.Phase == mqttExchangeWithdrawnUnsent && testOwedWithdrawal(f.e, f.lin) == nil
	})
	testRequireSharedDependant(t, &f.e.asm.jsa, f.fix().exchange(t), false)
}

// TestOnlyAFreshLineageAttemptOwesAWithdrawal pins the helper's evidence: a cancelled allocation
// queues a withdrawal only for a committed or unsettled attempt of its own fresh lineage. An
// attempt that continued an occupant's lineage (a register-only replacement) owes none and leaves
// a record already queued for that lineage untouched, and an allocation whose custody was never
// opened queues nothing.
//
// Mutation m17: the helper queues for every attempt's lineage -> a record for the inherited one.
func TestOnlyAFreshLineageAttemptOwesAWithdrawal(t *testing.T) {
	e := testNewInflightEnv(t, "owed-fresh-lineage")
	testHoldCustodyDispatcher(t, e.sess)
	lic := mqttLicenceOf(e.c)
	sseq := uint64(100)
	cancelled := func(t *testing.T, open bool, attempts ...mqttCustodyAttempt) (pi uint16, nonce, subject, gen string) {
		t.Helper()
		sseq++ // each allocation is of its own message: the mapping of an earlier one still stands
		e.sess.mu.Lock()
		defer e.sess.mu.Unlock()
		dur := testSharedSrcDur
		pi, isNew := e.sess.trackPublish(dur, testInflightAckSubject(dur, sseq, 1), mqttOfferOrigin{})
		if pi == 0 || !isNew {
			t.Fatalf("trackPublish: pi=%d new=%v", pi, isNew)
		}
		ack := e.sess.pendingPublish[pi]
		nonce, gen = ack.regNonce, e.sess.gen
		if open && !e.sess.openAdmissionCustodyLocked(gen, pi, nonce) {
			t.Fatal("fixture: the admission's custody could not be opened")
		}
		for _, a := range attempts {
			e.sess.custody.recordAttempt(gen, nonce, a)
		}
		if !e.sess.cancelRegPendingLocked(ack, lic) {
			t.Fatal("fixture: the allocation could not be cancelled")
		}
		e.sess.setPendingLocked(mqttPendingPublishMap, pi, mqttExpectExactly(ack), mqttNewCancelledHold(nonce))
		return pi, nonce, mqttInflightSubject(e.sess.idHash, gen, pi), gen
	}
	owed := func() int {
		e.sess.mu.Lock()
		defer e.sess.mu.Unlock()
		return len(e.sess.withdrawOwed)
	}
	t.Run("an inherited lineage owes none", func(t *testing.T) {
		pi, nonce, subject, gen := cancelled(t, true, mqttCustodyAttempt{handle: &mqttTransitionHandle{}, lin: "inherited-" + nuid.Next()})
		before := owed()
		e.sess.abandonAdmissionOwingWithdrawal(mqttLicenceOf(e.c), gen, subject, pi, testSharedSrcDur, 0, nonce)
		if got := owed(); got != before {
			t.Errorf("an inherited lineage's attempt queued %d withdrawal(s)", got-before)
		}
	})
	t.Run("a record already queued for the inherited lineage is kept", func(t *testing.T) {
		inherited := "inherited-" + nuid.Next()
		pi, nonce, subject, gen := cancelled(t, true, mqttCustodyAttempt{handle: &mqttTransitionHandle{}, lin: inherited})
		e.sess.recordWithdrawOwedUnlessPending(gen, "elsewhere", "another-allocation", inherited, mqttLicenceOf(e.c))
		standing := testOwedWithdrawal(e, inherited)
		e.sess.abandonAdmissionOwingWithdrawal(mqttLicenceOf(e.c), gen, subject, pi, testSharedSrcDur, 0, nonce)
		if got := testOwedWithdrawal(e, inherited); got != standing || got.nonce != "another-allocation" {
			t.Errorf("the standing record was replaced: %+v", got)
		}
	})
	t.Run("no custody admission owes none", func(t *testing.T) {
		pi, nonce, subject, gen := cancelled(t, false)
		before := owed()
		e.sess.abandonAdmissionOwingWithdrawal(mqttLicenceOf(e.c), gen, subject, pi, testSharedSrcDur, 0, nonce)
		if got := owed(); got != before {
			t.Errorf("an allocation with no custody admission queued %d withdrawal(s)", got-before)
		}
	})
	t.Run("a fresh lineage's unsettled attempt owes one", func(t *testing.T) {
		pi, nonce, subject, gen := cancelled(t, true)
		lin, _ := mqttLineageForWrite(mqttLineageWriteCreate, nil, nonce)
		e.sess.mu.Lock()
		e.sess.custody.recordAttempt(gen, nonce, mqttCustodyAttempt{handle: &mqttTransitionHandle{}, lin: lin})
		e.sess.mu.Unlock()
		e.sess.abandonAdmissionOwingWithdrawal(mqttLicenceOf(e.c), gen, subject, pi, testSharedSrcDur, 0, nonce)
		if w := testOwedWithdrawal(e, lin); w == nil || w.nonce != nonce || w.subject != subject {
			t.Errorf("a fresh lineage's unsettled attempt queued no withdrawal: %+v", w)
		}
	})
}

// TestAnUnresolvedBatchQueuesTheWithdrawalOfItsCancelledParticipant: a batch write whose outcome
// cannot be resolved abandons every participant; the one cancelled while the write was in flight
// gets the withdrawal it owes should the batch prove landed, and the live one keeps its admission
// continuity record and gets no withdrawal.
//
// Mutation m21: the unresolved outcome keeps the plain abandonment -> no record for the cancelled
// participant.
func TestAnUnresolvedBatchQueuesTheWithdrawalOfItsCancelledParticipant(t *testing.T) {
	b := testNewReadBackBatch(t, "batch-owed-unresolved")
	e, live, second := b.e, b.items[0], b.items[1]
	lic := mqttLicenceOf(e.c)
	testHoldCustodyDispatcher(t, e.sess)
	e.asm.mu.Lock()
	e.asm.testCustodyResolve = func(*mqttTransitionHandle, string) (mqttTransitionVerdict, bool) {
		return mqttTransitionUnresolved, true
	}
	e.asm.mu.Unlock()
	t.Cleanup(func() {
		e.asm.mu.Lock()
		e.asm.testCustodyResolve = nil
		e.asm.mu.Unlock()
	})
	b.admit(t, func(write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		testCancelWithHold(e, second, lic)
		out, err := write()
		if err != nil || out.Handle == nil {
			t.Errorf("fixture: the batch write did not land with a handle: %v", err)
		}
		return out, errors.New("test: the batch's response was lost")
	})
	secondLin, _ := mqttLineageForWrite(mqttLineageWriteCreate, nil, second.nonce)
	liveLin, _ := mqttLineageForWrite(mqttLineageWriteCreate, nil, live.nonce)
	if w := testOwedWithdrawal(e, secondLin); w == nil || w.nonce != second.nonce || w.subject != b.subject(second) ||
		!w.lic.entOK || w.lic.ent != lic.ent {
		t.Errorf("the cancelled participant's withdrawal was not queued: %+v", w)
	}
	if w := testOwedWithdrawal(e, liveLin); w != nil {
		t.Errorf("the live participant was queued a withdrawal: %+v", w)
	}
	e.sess.mu.Lock()
	cont := e.sess.admissionContinuityLocked(live.jsDur, live.sseq)
	e.sess.mu.Unlock()
	if cont == nil || cont.nonce != live.nonce {
		t.Errorf("the live participant did not keep its continuity record: %+v", cont)
	}
	if live.stored || second.stored {
		t.Error("an unresolved batch's participant was admitted for sending")
	}
}

// TestAReplacedOwedWithdrawalsStaleUnitWithdrawsNothing: a dispatcher run takes the owed
// withdrawal's unit, and the record is replaced before the unit runs, while the admission's
// landed attempt is still unsettled. The stale unit does nothing (the current record has its own
// unit), so nothing is withdrawn while the attempt is unsettled.
//
// Mutation m22: a stale record falls through to the withdrawal -> a withdrawal is attempted.
func TestAReplacedOwedWithdrawalsStaleUnitWithdrawsNothing(t *testing.T) {
	var captured atomic.Pointer[mqttWithdrawOwed]
	var settles, withdrawals atomic.Int32
	var lin string
	f := testRunSingleUnread(t, "single-owed-stale-unit", testSingleUnreadOpts{
		cancel: true,
		before: func(f *testSingleUnread) {
			lin = f.lin
			e := f.e
			e.asm.mu.Lock()
			e.asm.testCustodyResolve = func(*mqttTransitionHandle, string) (mqttTransitionVerdict, bool) {
				settles.Add(1)
				return mqttTransitionUnresolved, true
			}
			e.asm.testWithdrawUnsent = func(req *mqttWithdrawUnsentRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
				withdrawals.Add(1)
				return write()
			}
			e.asm.mu.Unlock()
		},
		// Observes, ahead of the hold, which owed withdrawal each held iteration took.
		afterHold: func(f *testSingleUnread) {
			sess := f.e.sess
			sess.mu.Lock()
			seams := *sess.testCustodyDriver
			held := seams.iteration
			seams.iteration = func(gen string, units []mqttCustodyUnit, census bool) {
				for _, u := range units {
					if u.kind == mqttCustodyUnitWithdraw && u.w != nil && u.w.lin == lin {
						captured.CompareAndSwap(nil, u.w)
					}
				}
				held(gen, units, census)
			}
			sess.testCustodyDriver = &seams
			sess.mu.Unlock()
		},
		first: func(write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
			out, err := write()
			if err != nil || out.Handle == nil {
				return out, err
			}
			return out, errors.New("test: the admission's response was lost")
		},
	})
	old := f.requireQueued(t)
	f.readsResolve()
	waitFor(t, "a held dispatcher iteration to take the owed withdrawal", func() bool { return captured.Load() != nil })
	if captured.Load() != old {
		t.Fatalf("fixture: the held unit took another record: %+v", captured.Load())
	}
	if !f.e.registerPresent(t, f.subject) {
		t.Fatal("fixture: the landed register does not stand")
	}
	f.e.sess.recordWithdrawOwed(f.gen, f.subject, f.nonce, f.lin, 0, mqttLicenceOf(f.e.c))
	if cur := testOwedWithdrawal(f.e, f.lin); cur == nil || cur == old {
		t.Fatalf("fixture: the record was not replaced: %+v", cur)
	}
	before := settles.Load()
	f.release()
	waitFor(t, "the replacement's unit to settle", func() bool {
		return settles.Load() >= before+2 || withdrawals.Load() != 0
	})
	if n := withdrawals.Load(); n != 0 {
		t.Fatalf("%d withdrawal(s) were attempted while the admission's attempt was unsettled", n)
	}
}

// TestTheSettleFirstStepRotatesOverTheUnsettledAttempts: an owed withdrawal whose admission holds
// two unsettled attempts settles one per unit, alternating, so a handle that never resolves does
// not starve the other.
//
// Mutation m23: the turn does not advance -> the same attempt is settled every unit.
func TestTheSettleFirstStepRotatesOverTheUnsettledAttempts(t *testing.T) {
	e := testNewInflightEnv(t, "owed-settle-rotation")
	testHoldCustodyDispatcher(t, e.sess)
	h1, h2 := &mqttTransitionHandle{}, &mqttTransitionHandle{}
	var seen []*mqttTransitionHandle
	e.asm.mu.Lock()
	e.asm.testCustodyResolve = func(h *mqttTransitionHandle, step string) (mqttTransitionVerdict, bool) {
		if step == mqttCustodyStepResolve {
			seen = append(seen, h)
		}
		return mqttTransitionUnresolved, true
	}
	e.asm.mu.Unlock()
	t.Cleanup(func() {
		e.asm.mu.Lock()
		e.asm.testCustodyResolve = nil
		e.asm.mu.Unlock()
	})
	e.sess.mu.Lock()
	pi, isNew := e.sess.trackPublish(testSharedSrcDur, testInflightAckSubject(testSharedSrcDur, 7, 1), mqttOfferOrigin{})
	if pi == 0 || !isNew {
		e.sess.mu.Unlock()
		t.Fatalf("trackPublish: pi=%d new=%v", pi, isNew)
	}
	nonce, gen := e.sess.pendingPublish[pi].regNonce, e.sess.gen
	lin, _ := mqttLineageForWrite(mqttLineageWriteCreate, nil, nonce)
	if !e.sess.openAdmissionCustodyLocked(gen, pi, nonce) {
		e.sess.mu.Unlock()
		t.Fatal("fixture: the admission's custody could not be opened")
	}
	e.sess.custody.recordAttempt(gen, nonce, mqttCustodyAttempt{handle: h1, lin: lin})
	e.sess.custody.recordAttempt(gen, nonce, mqttCustodyAttempt{handle: h2, lin: lin})
	subject := mqttInflightSubject(e.sess.idHash, gen, pi)
	e.sess.mu.Unlock()
	e.sess.recordWithdrawOwedUnlessPending(gen, subject, nonce, lin, mqttLicenceOf(e.c))
	w := testOwedWithdrawal(e, lin)
	if w == nil {
		t.Fatal("fixture: no owed withdrawal")
	}
	for i := 0; i < 4; i++ {
		if !e.sess.settleWithdrawOwedAttempt(gen, w) {
			t.Fatalf("unit %d was not spent settling an unsettled attempt", i)
		}
	}
	want := []*mqttTransitionHandle{h1, h2, h1, h2}
	if len(seen) != len(want) {
		t.Fatalf("settled %d attempt(s) in 4 units, want one per unit", len(seen))
	}
	for i := range want {
		if seen[i] != want[i] {
			t.Fatalf("unit %d settled the wrong attempt: the turn does not rotate", i)
		}
	}
}
