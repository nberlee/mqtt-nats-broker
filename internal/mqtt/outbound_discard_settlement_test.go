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
	"sync"
	"sync/atomic"
	"testing"

	"github.com/nats-io/nuid"
)

// A discard settles its source only by its own landed withdrawal (outbound_discard_settlement.go).
// Every test starts from an ordinary QoS 2 obligation admitted through the authority (register,
// exchange at Publish, unsent marker standing), discarded through discardUnsentDelivery, the
// function the expiry and oversize sites call. "Acknowledged" is read from the session's own record
// of positive submissions (ackedSources), which the gate writes in the submission's critical section.

func (f *testWithdrawFix) reply(n int) string {
	return testInflightAckSubject(testRealPubRelSrcDur, f.sseq, n)
}

// testSettlingDiscard is testWithdrawAdmitted with the session's custody dispatcher held: each test runs
// the owed unit itself, and a background unit of the same record would race it.
func testSettlingDiscard(t *testing.T, clientID string, qos byte) *testWithdrawFix {
	t.Helper()
	f := testWithdrawAdmitted(t, clientID, qos)
	t.Cleanup(testHoldCustodyDispatcher(t, f.e.sess))
	return f
}

func (f *testWithdrawFix) discard(lic mqttDestroyLicence) {
	f.e.sess.discardUnsentDelivery(f.e.c, f.pi, nil, lic, f.reply(1))
}

func (f *testWithdrawFix) acknowledged() bool {
	f.e.sess.mu.Lock()
	defer f.e.sess.mu.Unlock()
	return f.e.sess.ackedSources.has(testRealPubRelSrcDur, f.sseq)
}

func (f *testWithdrawFix) settlement() *mqttDiscardSettlement {
	f.e.sess.mu.Lock()
	defer f.e.sess.mu.Unlock()
	return f.e.sess.discardSettle[mqttDeferredKey{testRealPubRelSrcDur, f.sseq}]
}

func (f *testWithdrawFix) owed() *mqttWithdrawOwed {
	f.e.sess.mu.Lock()
	defer f.e.sess.mu.Unlock()
	return f.e.sess.withdrawOwed[f.lin]
}

// reoffer offers the source again the way a delivery callback does, and reports the identifier it
// was given (0: withheld).
func (f *testWithdrawFix) reoffer(n int) uint16 {
	f.e.sess.mu.Lock()
	defer f.e.sess.mu.Unlock()
	pi, _ := f.e.sess.trackPublish(testRealPubRelSrcDur, f.reply(n), mqttOfferOrigin{})
	return pi
}

func (f *testWithdrawFix) runOwed(t *testing.T) {
	t.Helper()
	w := f.owed()
	if w == nil {
		t.Fatal("no owed withdrawal to run")
	}
	f.e.sess.runWithdrawOwedUnit(w.gen, w)
}

// A serving discard whose withdrawal lands acknowledges its source, and the delete is not what
// licenses it: a register delete that fails afterwards changes nothing.
//
// Mutation MB2 (acknowledge on the delete's success instead of the landing): the failed-delete arm
// is not acknowledged.
func TestLandedWithdrawalAcknowledgesDespiteItsCleanup(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fault func(f *testWithdrawFix)
	}{
		{"the delete succeeds", nil},
		{"the delete fails", func(f *testWithdrawFix) {
			f.e.asm.mu.Lock()
			f.e.asm.testInflightDelete = func(uint64) error { return errors.New("test: the register delete did not land") }
			f.e.asm.mu.Unlock()
		}},
		{"the tombstone is gone at its re-read", func(f *testWithdrawFix) {
			f.e.asm.mu.Lock()
			f.e.asm.testWithdrawUnsent = func(_ *mqttWithdrawUnsentRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
				out, err := write()
				if err == nil {
					if _, smsg, _ := f.e.asm.jsa.loadInflightRecord(f.subject); smsg != nil {
						_ = f.e.asm.jsa.deleteMsg(mqttSessStreamName, smsg.Sequence, true)
					}
				}
				return out, err
			}
			f.e.asm.mu.Unlock()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := testSettlingDiscard(t, "dsettle-land-"+nuid.Next(), 2)
			if tc.fault != nil {
				tc.fault(f)
			}
			f.discard(mqttTestLicence(f.e.sess, nil))
			if x := f.exchange(t); x.Phase != mqttExchangeWithdrawnUnsent {
				t.Fatalf("fixture: the withdrawal did not land (phase %d)", x.Phase)
			}
			if !f.acknowledged() {
				t.Fatal("a discard whose own withdrawal landed must acknowledge its source")
			}
			if f.settlement() != nil {
				t.Fatal("the settlement must end with its acknowledgement")
			}
		})
	}
}

// A takeover inside the withdrawal's read-to-commit window: the commit's authority expectation fails,
// the re-attempt is refused under the displaced licence, and nothing is acknowledged. The register
// and its exchange stay as the successor's recovery expects them.
//
// Mutation MB1 (acknowledge unconditionally): the source is acknowledged.
func TestDisplacedWithdrawalIsRefusedAtItsCommit(t *testing.T) {
	f := testSettlingDiscard(t, "dsettle-commit-"+nuid.Next(), 2)
	var once sync.Once
	f.e.asm.mu.Lock()
	f.e.asm.testWithdrawAfterEvidence = func() {
		once.Do(func() {
			testRewriteAuthority(t, f.e, func(a *mqttOutboundAuthority) { a.Tenure = "successor-" + nuid.Next() })
		})
	}
	f.e.asm.mu.Unlock()
	f.discard(mqttTestLicence(f.e.sess, nil))
	if f.acknowledged() {
		t.Fatal("a discard whose withdrawal a takeover refused acknowledged its source")
	}
	if x := f.exchange(t); x.Phase != mqttExchangePublish {
		t.Fatalf("the refused withdrawal ended the exchange (phase %d)", x.Phase)
	}
	if cur, _ := f.register(t); cur == nil {
		t.Fatal("the refused discard destroyed the register its successor serves")
	}
	if f.settlement() != nil || f.owed() != nil {
		t.Fatal("an unlicensed withdrawal is conclusive: no settlement or owed retry may stand")
	}
}

// The successor consumed the delivery's unsent marker (its marker-proven clearance) after the holder
// decided the discard: the withdrawal finds no marker, and a marker positively gone concludes the
// settlement without an acknowledgement.
func TestDiscardOnAConsumedMarkerDoesNotAcknowledge(t *testing.T) {
	f := testSettlingDiscard(t, "dsettle-marker-"+nuid.Next(), 2)
	mk := f.e.asm.jsa.loadOccupantMarkerLoad(f.subject)
	if got := f.e.asm.consumeInflightMarker("successor", f.subject, mk.seq); got != mqttMarkerConsumePerformed {
		t.Fatalf("fixture: the successor's consumption reported %v", got)
	}
	f.discard(mqttTestLicence(f.e.sess, nil))
	if f.acknowledged() {
		t.Fatal("a discard over a marker somebody else consumed acknowledged its source")
	}
	if f.settlement() != nil {
		t.Fatal("a marker positively gone is conclusive: the settlement must end")
	}
	if pi := f.reoffer(2); pi == 0 {
		t.Fatal("after a conclusive end the source's next offer must be allocated afresh")
	}
}

// Another allocation of the SAME source stands on the subject (a replacement under a fresh nonce):
// it is not this discard's to settle, and its source is still needed.
//
// Mutation MB13 (acknowledge on another allocation): the source is acknowledged.
func TestSameSourceReplacementIsNotAcknowledgedByTheDiscard(t *testing.T) {
	f := testSettlingDiscard(t, "dsettle-repl-"+nuid.Next(), 2)
	cur, seq := f.register(t)
	next := *cur
	next.Nonce = mqttNewInflightNonce()
	if _, err := f.e.asm.storeInflightCAS(f.subject, seq, &next); err != nil {
		t.Fatalf("fixture: rewriting the register under a fresh nonce: %v", err)
	}
	f.discard(mqttTestLicence(f.e.sess, nil))
	if f.acknowledged() {
		t.Fatal("the discard acknowledged a source another allocation of it still serves")
	}
	if got, _ := f.register(t); got == nil || got.Nonce != next.Nonce {
		t.Fatal("the replacement's register must stand")
	}
}

// A retryable refusal (the register read fails, or the attempt never lands) concludes nothing: the
// settlement stands, withholds the source's re-offer, and the owed withdrawal acknowledges the source
// on the newest reply once it lands.
//
// Mutations MB4 (retry treated as conclusive) and MB8 (no reallocation decline).
func TestRetryableDiscardRefusalIsRetriedByItsOwedWithdrawal(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fault func(f *testWithdrawFix) (heal func())
	}{
		{"the register read fails", func(f *testWithdrawFix) func() {
			var fail atomic.Bool
			fail.Store(true)
			f.e.asm.mu.Lock()
			f.e.asm.testInflightLoad = func(subject string) (*mqttInflightRecord, *StoredMsg, error) {
				if subject == f.subject && fail.CompareAndSwap(true, false) {
					return nil, nil, errors.New("test: register read failed")
				}
				return f.e.asm.jsa.loadInflightRecord(subject)
			}
			f.e.asm.mu.Unlock()
			return func() {}
		}},
		{"the attempt never lands", func(f *testWithdrawFix) func() {
			var fail atomic.Bool
			fail.Store(true)
			f.e.asm.mu.Lock()
			f.e.asm.testWithdrawUnsent = func(_ *mqttWithdrawUnsentRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
				if fail.Load() {
					return mqttOpOutcome{}, errors.New("test: refused before the batch was sent")
				}
				return write()
			}
			f.e.asm.mu.Unlock()
			return func() { fail.Store(false) }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := testSettlingDiscard(t, "dsettle-retry-"+nuid.Next(), 2)
			heal := tc.fault(f)
			f.discard(mqttTestLicence(f.e.sess, nil))
			if f.acknowledged() {
				t.Fatal("a refusal that concluded nothing acknowledged the source")
			}
			if f.settlement() == nil || f.owed() == nil || f.owed().settle != f.settlement() {
				t.Fatal("a retryable refusal must leave the settlement standing, carried by an owed withdrawal")
			}
			if pi := f.reoffer(2); pi != 0 {
				t.Fatalf("a source whose discard is settling was allocated again (identifier %d)", pi)
			}
			if got := f.settlement().reply; got != f.reply(2) {
				t.Fatalf("the settlement keeps reply %q, want the newest offer's %q", got, f.reply(2))
			}
			heal()
			f.runOwed(t)
			if !f.acknowledged() {
				t.Fatal("the owed withdrawal landed but the source was not acknowledged")
			}
			if f.settlement() != nil || f.owed() != nil {
				t.Fatal("a landing ends both the settlement and the owed record")
			}
		})
	}
}

// A withdrawal attempt that commits while nothing can resolve it is attributed by its handle: the
// discard's own call keeps the handle on the settlement (production, not the test, stores it), and
// the owed unit resolves that stored attempt before any fresh one, finds it landed, and acknowledges
// exactly once.
//
// Mutations MB5 (the owed unit ignores the stored handle) and MB18 (the discard's unresolved handle
// is not kept): either way the next unit reads the committed ending as discharged and acknowledges
// nothing.
func TestCommittedButUnresolvedWithdrawalIsAttributedByItsHandle(t *testing.T) {
	f := testSettlingDiscard(t, "dsettle-handle-"+nuid.Next(), 2)
	var unresolvable atomic.Bool
	unresolvable.Store(true)
	f.e.asm.mu.Lock()
	f.e.asm.testCustodyResolve = func(*mqttTransitionHandle, string) (mqttTransitionVerdict, bool) {
		if unresolvable.Load() {
			return mqttTransitionUnresolved, true
		}
		return 0, false
	}
	// The attempt commits and its answer is lost: only its handle comes back.
	f.e.asm.testWithdrawUnsent = func(_ *mqttWithdrawUnsentRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		out, err := write()
		if err == nil && unresolvable.Load() {
			return out, errors.New("test: the answer was lost")
		}
		return out, err
	}
	f.e.asm.mu.Unlock()
	acks := testCountSourceAcks(t, f)
	f.discard(mqttTestLicence(f.e.sess, nil))
	if x := f.exchange(t); x.Phase != mqttExchangeWithdrawnUnsent {
		t.Fatalf("fixture: the attempt did not commit (phase %d)", x.Phase)
	}
	s := f.settlement()
	if s == nil || f.owed() == nil || f.acknowledged() {
		t.Fatal("an attempt whose landing is unknown must leave the settlement owed and unacknowledged")
	}
	f.e.sess.mu.Lock()
	kept := len(s.attempts)
	f.e.sess.mu.Unlock()
	if kept != 1 {
		t.Fatalf("the discard kept %d unresolved attempt(s) on its settlement, want 1", kept)
	}
	unresolvable.Store(false)
	f.runOwed(t)
	if !f.acknowledged() || acks() != 1 {
		t.Fatalf("a landed attempt of this settlement, known by its handle, must acknowledge the source once (%d)", acks())
	}
}

// testCountSourceAcks counts the positive acknowledgements submitted for the fixture's source.
func testCountSourceAcks(t *testing.T, f *testWithdrawFix) func() int {
	t.Helper()
	var n atomic.Int32
	src := testRealPubRelSrcDur
	obs := func(reply string, positive bool) {
		if dur, seq := testInflightAckSubjectSource(reply); positive && dur == src && seq == f.sseq {
			n.Add(1)
		}
	}
	mqttTestSourceAckObserver.Store(&obs)
	t.Cleanup(func() { mqttTestSourceAckObserver.Store(nil) })
	return func() int { return int(n.Load()) }
}

// A stored attempt that resolves Retired (its scope is terminal) ends the settlement and its owed
// record without an acknowledgement, and the source is allocated again on its next offer, with no
// generation reset.
//
// Mutation MB17 (Retired kept as a back-off): the settlement stands and withholds the source.
func TestRetiredAttemptEndsTheSettlement(t *testing.T) {
	f := testSettlingDiscard(t, "dsettle-retired-"+nuid.Next(), 2)
	f.e.asm.mu.Lock()
	f.e.asm.testWithdrawUnsent = func(*mqttWithdrawUnsentRequest, func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		return mqttOpOutcome{}, errors.New("test: refused before the batch was sent")
	}
	f.e.asm.mu.Unlock()
	f.discard(mqttTestLicence(f.e.sess, nil))
	s := f.settlement()
	if s == nil {
		t.Fatal("fixture: no settlement")
	}
	f.e.sess.mu.Lock()
	s.attempts = append(s.attempts, &mqttTransitionHandle{})
	f.e.sess.mu.Unlock()
	f.e.asm.mu.Lock()
	f.e.asm.testCustodyResolve = func(*mqttTransitionHandle, string) (mqttTransitionVerdict, bool) {
		return mqttTransitionRetired, true
	}
	f.e.asm.mu.Unlock()
	f.runOwed(t)
	if f.acknowledged() {
		t.Fatal("a Retired attempt acknowledged the source")
	}
	if f.settlement() != nil || f.owed() != nil {
		t.Fatal("a Retired attempt must end the settlement and its owed record")
	}
	f.e.asm.mu.Lock()
	f.e.asm.testWithdrawUnsent = nil
	f.e.asm.mu.Unlock()
	if pi := f.reoffer(2); pi == 0 {
		t.Fatal("the source must be allocated again once its settlement ended")
	}
}

// An owed retry concluded by a takeover (its licence no longer serves) ends the settlement without
// an acknowledgement; the source's next offer is allocated afresh.
//
// Mutation MB6 (the owed unit acknowledges on Unlicensed).
func TestOwedSettlementEndsWithoutAcknowledgement(t *testing.T) {
	f := testSettlingDiscard(t, "dsettle-owed-end-"+nuid.Next(), 2)
	f.e.asm.mu.Lock()
	f.e.asm.testWithdrawUnsent = func(_ *mqttWithdrawUnsentRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		return mqttOpOutcome{}, errors.New("test: refused before the batch was sent")
	}
	f.e.asm.mu.Unlock()
	f.discard(mqttTestLicence(f.e.sess, nil))
	if f.settlement() == nil {
		t.Fatal("fixture: no settlement")
	}
	f.e.asm.mu.Lock()
	f.e.asm.testWithdrawUnsent = nil
	f.e.asm.mu.Unlock()
	testRewriteAuthority(t, f.e, func(a *mqttOutboundAuthority) { a.Tenure = "successor-" + nuid.Next() })
	f.runOwed(t)
	if f.acknowledged() {
		t.Fatal("an owed withdrawal refused under a displaced licence acknowledged the source")
	}
	if f.settlement() != nil {
		t.Fatal("an unlicensed owed withdrawal must end the settlement")
	}
}

// An owed record replaced under ANOTHER entitlement retries somebody else's decision: the discard's
// settlement ends at once, unacknowledged, and stops withholding the source.
//
// Mutation MB7 (the settlement is carried over whatever the entitlement).
func TestOtherEntitlementOwedRecordEndsTheSettlement(t *testing.T) {
	f := testSettlingDiscard(t, "dsettle-other-ent-"+nuid.Next(), 2)
	f.e.asm.mu.Lock()
	f.e.asm.testWithdrawUnsent = func(*mqttWithdrawUnsentRequest, func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		return mqttOpOutcome{}, errors.New("test: refused before the batch was sent")
	}
	f.e.asm.mu.Unlock()
	f.discard(mqttTestLicence(f.e.sess, nil))
	if f.settlement() == nil {
		t.Fatal("fixture: no settlement")
	}
	other := mqttEntitlementLicence(mqttOutboundEntitlement{Gen: f.gen, Tenure: "other-" + nuid.Next()}, true)
	f.e.sess.recordWithdrawOwed(f.gen, f.subject, f.nonce, f.lin, 0, other)
	if f.settlement() != nil {
		t.Fatal("a replacement under another entitlement must end the discard's settlement")
	}
	if w := f.owed(); w == nil || w.settle != nil {
		t.Fatal("the replacing record must carry no settlement")
	}
	f.e.asm.mu.Lock()
	f.e.asm.testWithdrawUnsent = nil
	f.e.asm.mu.Unlock()
	if pi := f.reoffer(2); pi == 0 {
		t.Fatal("the source must no longer be withheld")
	}
}

// A running owed attempt whose record is replaced (same entitlement) before it returns still settles
// the discard: its result is applied by the settlement's identity, not the record's. Landed: the
// acknowledgement is immediate. Unresolved: production keeps the late handle on the settlement, and
// the replacement record's unit resolves it and acknowledges once.
//
// Mutations MB16 (the running call is fenced by the record) and MB19 (a running call's unresolved
// handle is not kept).
func TestRunningWithdrawalSurvivesItsRecordsReplacement(t *testing.T) {
	for _, unresolved := range []bool{false, true} {
		name := "it lands"
		if unresolved {
			name = "its landing is unknown"
		}
		t.Run(name, func(t *testing.T) {
			f := testSettlingDiscard(t, "dsettle-running-"+nuid.Next(), 2)
			var phase atomic.Int32 // 0: refuse; 1: replace the record, then write
			var unresolvable atomic.Bool
			f.e.asm.mu.Lock()
			f.e.asm.testWithdrawUnsent = func(_ *mqttWithdrawUnsentRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
				if phase.Load() == 0 {
					return mqttOpOutcome{}, errors.New("test: refused before the batch was sent")
				}
				f.e.sess.recordWithdrawOwed(f.gen, f.subject, f.nonce, f.lin, 0, mqttTestLicence(f.e.sess, nil))
				out, err := write()
				if unresolved && err == nil {
					// The commit happened; its answer is lost and nothing resolves it now.
					unresolvable.Store(true)
					return out, errors.New("test: the answer was lost")
				}
				return out, err
			}
			f.e.asm.testCustodyResolve = func(*mqttTransitionHandle, string) (mqttTransitionVerdict, bool) {
				if unresolvable.Load() {
					return mqttTransitionUnresolved, true
				}
				return 0, false
			}
			f.e.asm.mu.Unlock()
			acks := testCountSourceAcks(t, f)
			f.discard(mqttTestLicence(f.e.sess, nil))
			w := f.owed()
			if f.settlement() == nil || w == nil {
				t.Fatal("fixture: no owed settlement")
			}
			phase.Store(1)
			f.e.sess.runWithdrawOwedUnit(w.gen, w)
			if f.owed() == w {
				t.Fatal("fixture: the record was not replaced while its attempt ran")
			}
			if unresolved {
				if f.acknowledged() {
					t.Fatal("an attempt whose landing is unknown acknowledged the source")
				}
				phase.Store(0)
				unresolvable.Store(false)
				f.runOwed(t)
			}
			if !f.acknowledged() || acks() != 1 {
				t.Fatalf("a replaced record's running attempt must settle the discard once (%d)", acks())
			}
		})
	}
}

// The generation discard drops every settlement: the map is empty afterwards and the source is
// allocated under the new generation.
//
// Mutation MB12 (the settlements survive the generation discard).
func TestGenerationDiscardDropsPendingSettlements(t *testing.T) {
	f := testWithdrawAdmitted(t, "dsettle-gen-"+nuid.Next(), 2) // the dispatcher runs: the discard drains it
	f.e.asm.mu.Lock()
	f.e.asm.testWithdrawUnsent = func(*mqttWithdrawUnsentRequest, func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		return mqttOpOutcome{}, errors.New("test: refused before the batch was sent")
	}
	f.e.asm.mu.Unlock()
	f.discard(mqttTestLicence(f.e.sess, nil))
	s := f.settlement()
	if s == nil {
		t.Fatal("fixture: no settlement")
	}
	f.e.sess.mu.Lock()
	f.e.sess.c = nil // detached: a bound incarnation is never discarded
	f.e.sess.mu.Unlock()
	if err := f.e.sess.clear(true); err != nil {
		t.Fatalf("discarding the generation: %v", err)
	}
	f.e.sess.mu.Lock()
	n := len(f.e.sess.discardSettle)
	current := f.e.sess.discardSettlementCurrentLocked(s)
	f.e.sess.mu.Unlock()
	if n != 0 || current {
		t.Fatalf("the generation discard left %d settlement(s) standing", n)
	}
}

// A registerless discard (no admission was ever opened) acknowledges at once; one whose admission
// was opened and has not landed is KEPT, its source outstanding.
//
// Mutations MB10 (the registerless predicate also requires no pending register, which every fresh
// ordinary allocation has) and MB10b (the admission-opened entry is removed and acknowledged).
func TestRegisterlessDiscardAcknowledgesAtOnce(t *testing.T) {
	e := testNewInflightEnv(t, "dsettle-regless-"+nuid.Next())
	testReadyForRealPubRelDelivery(t, e)
	for i, opened := range []bool{false, true} {
		sseq := testRealPubRelSrcSeq + uint64(10+i)
		reply := testInflightAckSubject(testRealPubRelSrcDur, sseq, 1)
		e.sess.mu.Lock()
		pi, isNew := e.sess.trackPublish(testRealPubRelSrcDur, reply, mqttOfferOrigin{})
		if pi == 0 || !isNew {
			e.sess.mu.Unlock()
			t.Fatalf("fixture: allocation refused (%d, %v)", pi, isNew)
		}
		if opened && !e.sess.openAdmissionCustodyLocked(e.sess.gen, pi, e.sess.pendingPublish[pi].regNonce) {
			e.sess.mu.Unlock()
			t.Fatal("fixture: the admission could not be opened")
		}
		e.sess.mu.Unlock()
		e.sess.discardUnsentDelivery(e.c, pi, nil, mqttTestLicence(e.sess, nil), reply)
		e.sess.mu.Lock()
		acked := e.sess.ackedSources.has(testRealPubRelSrcDur, sseq)
		_, tracked := e.sess.pendingPublish[pi]
		e.sess.mu.Unlock()
		switch {
		case !opened && !acked:
			t.Fatal("a registerless discard must acknowledge its source at once")
		case opened && (acked || !tracked):
			t.Fatalf("an entry whose admission is open must be kept (tracked %v), unacknowledged (%v)", tracked, acked)
		}
	}
}

// A lost acknowledgement is re-submitted: the settlement's acknowledgement is recorded in the
// session's acknowledged sources, which is what a later re-offer is declined and re-acknowledged on.
//
// Mutation MB14 (the settlement's acknowledgement bypasses that record).
func TestLostDiscardAcknowledgementIsResubmitted(t *testing.T) {
	f := testSettlingDiscard(t, "dsettle-lost-ack-"+nuid.Next(), 2)
	mqttTestSourceAckDropHook.Set(func(string) bool { return true })
	t.Cleanup(func() { mqttTestSourceAckDropHook.Set(nil) })
	f.discard(mqttTestLicence(f.e.sess, nil))
	if !f.acknowledged() {
		t.Fatal("a dropped acknowledgement must still be recorded, so its re-offer re-submits it")
	}
}

// The oversize path drains its own action before it discards, and that drain can fail: the
// discard then meets its OWN token (the acquisition counter still matches the entry's, which any
// other acquisition would have advanced). That concludes nothing: the settlement stands, owed, and
// once the token is drained the owed withdrawal lands and the source is acknowledged.
//
// Mutation MB20 (a standing token always read as a successor's): the settlement ends unacknowledged
// and the exchange keeps its charge.
func TestOwnTokenLeftByAFailedDrainIsRetried(t *testing.T) {
	s := testRow2OpenSection(t, "dsettle-own-token-"+nuid.Next(), 2)
	t.Cleanup(testHoldCustodyDispatcher(t, s.e.sess))
	s.acquire(t)
	cur, _, err := s.e.asm.loadInflightRecord(s.subject)
	if err != nil || cur == nil || cur.ActionToken == _EMPTY_ {
		t.Fatalf("fixture: the section's token does not stand: %+v (%v)", cur, err)
	}
	f := &testWithdrawFix{e: s.e, pi: s.pi, subject: s.subject, gen: s.tok.slot.name.gen, lin: cur.Lin, nonce: cur.Nonce,
		sseq: testRealPubRelSrcSeq}
	// The drain did not land: the discard runs with the section's token still standing.
	f.discard(mqttTestLicence(s.e.sess, nil))
	if f.acknowledged() {
		t.Fatal("a discard under its own standing token acknowledged its source")
	}
	if f.settlement() == nil || f.owed() == nil {
		t.Fatal("the discard's own token concludes nothing: the settlement must stand, owed")
	}
	if !s.e.sess.drainPublishAction(s.e.c, s.tok) {
		t.Fatal("fixture: the drain did not land on retry")
	}
	f.runOwed(t)
	if !f.acknowledged() {
		t.Fatal("once the token was drained the owed withdrawal must land and acknowledge the source")
	}
	if x := f.exchange(t); x.Phase != mqttExchangeWithdrawnUnsent {
		t.Fatalf("the exchange keeps phase %d: its charge is not released", x.Phase)
	}
}
