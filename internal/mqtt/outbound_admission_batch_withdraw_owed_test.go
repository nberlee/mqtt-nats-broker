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
)

// A landed batch item whose reads never resolve takes the exhaustion exit. When its cancellation is
// known there, the batch that WROTE its register queues a withdrawal retry for the custody
// dispatcher, which ends the exchange only on re-verified evidence; a live item queues nothing.

// testCancelledUnreadBatch runs a two-delivery batch whose second item is cancelled while the batch
// write is in flight, by cancel, and whose read-back and every re-read fail. The custody dispatcher
// is held from before the batch; release lets it run. It returns the batch, the second item, its
// subject, its lineage and the release.
func testCancelledUnreadBatch(t *testing.T, clientID string, durable bool,
	cancel func(e *testInflightEnv, it *mqttBatchAdmission, lic mqttDestroyLicence)) (*testReadBackBatch, *mqttBatchAdmission, string, string, func()) {
	t.Helper()
	b := testNewReadBackBatch(t, clientID)
	e, second := b.e, b.items[1]
	lic := mqttLicenceOf(e.c)
	subject := b.subject(second)
	release := testHoldCustodyDispatcher(t, e.sess)
	_, failures := b.failReadBack(t, second, 1+mqttInflightStoreAttempts, nil)
	saved := !durable
	b.admit(t, func(write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		cancel(e, second, lic)
		out, err := write()
		if durable {
			saved = e.sess.persistVoidedRegs(e.c)
		}
		return out, err
	})
	if failures.Load() != 1+mqttInflightStoreAttempts || !saved {
		t.Fatalf("fixture: %d loads of the item failed (want %d), verdict saved %v",
			failures.Load(), 1+mqttInflightStoreAttempts, saved)
	}
	cur, smsg, err := e.asm.jsa.loadInflightRecord(subject)
	if err != nil || smsg == nil || cur == nil || cur.Nonce != second.nonce || cur.Cancelled || cur.Lin == _EMPTY_ {
		t.Fatalf("fixture: the batch's landed register does not stand: %+v (%v)", cur, err)
	}
	if second.stored {
		t.Fatalf("the cancelled item was admitted for sending")
	}
	return b, second, subject, cur.Lin, release
}

// testCancelWithHold cancels the item as a cancellation whose entry becomes the cancelled hold.
func testCancelWithHold(e *testInflightEnv, it *mqttBatchAdmission, lic mqttDestroyLicence) {
	e.sess.mu.Lock()
	defer e.sess.mu.Unlock()
	ack := e.sess.pendingPublish[it.pi]
	e.sess.cancelRegPendingLocked(ack, lic)
	e.sess.setPendingLocked(mqttPendingPublishMap, it.pi, mqttExpectExactly(ack), mqttNewCancelledHold(it.nonce))
}

// testCancelAsDrainStaging cancels the item as stageDrain does: the verdict is recorded, the
// identifier excluded and the entry removed.
func testCancelAsDrainStaging(e *testInflightEnv, it *mqttBatchAdmission, lic mqttDestroyLicence) {
	e.sess.mu.Lock()
	defer e.sess.mu.Unlock()
	ack := e.sess.pendingPublish[it.pi]
	e.sess.cancelRegPendingLocked(ack, lic)
	e.sess.excludeIdentifierLocked(it.pi, e.sess.inflightSubjectLocked(it.pi), ack.regNonce)
	e.sess.untrackPublishEntry(it.pi, mqttUntrackUnanswered)
}

func testOwedWithdrawal(e *testInflightEnv, lin string) *mqttWithdrawOwed {
	e.sess.mu.Lock()
	defer e.sess.mu.Unlock()
	return e.sess.withdrawOwed[lin]
}

func testOccupancy(e *testInflightEnv) int {
	e.sess.mu.Lock()
	defer e.sess.mu.Unlock()
	return e.sess.receiveMaxOccupancyLocked()
}

// TestACancelledBatchItemWhoseReadsNeverResolveIsWithdrawnByTheDispatcher: the exhaustion exit
// queues one withdrawal retry for the cancelled item, under the admitting connection's licence,
// and leaves the exchange at Publish with its holds; the dispatcher then withdraws it: the
// exchange ends WithdrawnUnsent, the register becomes this allocation's cancellation tombstone,
// the source-consumer edge and the custody charge go, and once the verdict is saved the identifier
// is held by exclusion alone, so the occupancy the item took comes back.
//
// Mutation m1: the exit queues nothing -> no retry is recorded.
func TestACancelledBatchItemWhoseReadsNeverResolveIsWithdrawnByTheDispatcher(t *testing.T) {
	for _, tc := range []struct {
		name    string
		durable bool
		parked  bool // the cancelled reservation stays parked until the verdict's save
		cancel  func(*testInflightEnv, *mqttBatchAdmission, mqttDestroyLicence)
	}{
		{name: "the verdict is staged", parked: true, cancel: testCancelWithHold},
		{name: "the verdict is durable", durable: true, cancel: testCancelWithHold},
		// A drain's staging leaves no entry at all; the verdict alone names the cancellation.
		// Mutation m7: the verdict arm dropped -> no retry is recorded.
		{name: "a drain staged the cancellation", cancel: testCancelAsDrainStaging},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, second, subject, lin, release := testCancelledUnreadBatch(t, "batch-owed-withdraw", tc.durable, tc.cancel)
			e := b.e
			w := testOwedWithdrawal(e, lin)
			if w == nil || w.nonce != second.nonce || w.subject != subject || w.gen != b.gen || w.regSeq != 0 ||
				!w.lic.entOK || w.lic.ent != mqttLicenceOf(e.c).ent {
				t.Fatalf("the exhaustion exit did not queue this allocation's withdrawal under the admitting licence: %+v", w)
			}
			f := &testWithdrawFix{e: e, pi: second.pi, subject: subject, gen: b.gen, lin: lin, nonce: second.nonce}
			x := f.exchange(t)
			if x == nil || x.Phase != mqttExchangePublish {
				t.Fatalf("the exchange did not stand at Publish before the retry: %+v", x)
			}
			testRequireHolds(t, &e.asm.jsa, x, true)
			before := testOccupancy(e)
			release()
			waitFor(t, "the dispatcher to withdraw the cancelled item", func() bool {
				x, _, err := e.asm.jsa.loadOutboundExchange(e.sess.id, e.asm.sessStreamEpoch, b.gen, lin)
				return err == nil && x != nil && x.Phase == mqttExchangeWithdrawnUnsent && testOwedWithdrawal(e, lin) == nil
			})
			testRequireHolds(t, &e.asm.jsa, f.exchange(t), false)
			if cur, _ := f.register(t); cur == nil || !cur.Cancelled || cur.Nonce != second.nonce || cur.Lin != lin {
				t.Errorf("the register is not this allocation's cancellation tombstone: %+v", cur)
			}
			waitFor(t, "the custody ledger to drop the withdrawn exchange's charge", func() bool {
				e.sess.mu.Lock()
				defer e.sess.mu.Unlock()
				return !e.sess.custody.chargesPI(second.pi)
			})
			if tc.parked {
				// The ledger's charge is gone, but the parked reservation still counts until the
				// verdict's save releases it: the identifier is not handed back early.
				e.sess.mu.Lock()
				entry := e.sess.pendingPublish[second.pi]
				e.sess.mu.Unlock()
				if entry == nil || !entry.regCancelled || entry.regNonce != second.nonce {
					t.Errorf("the staged verdict's reservation was released before the verdict's save: %+v", entry)
				}
				if got := testOccupancy(e); got != before {
					t.Errorf("Receive Maximum occupancy is %d before the verdict's save, want %d", got, before)
				}
			}
			// A staged verdict's parked reservation is released by the verdict's save, as on every
			// route; a durable one already was.
			if !e.sess.persistVoidedRegs(e.c) {
				t.Fatalf("the verdict could not be saved")
			}
			e.sess.mu.Lock()
			entry, h := e.sess.pendingPublish[second.pi], e.sess.sendsInFlight[second.pi]
			e.sess.mu.Unlock()
			if entry != nil || h == nil || h.slotOwed == nil {
				t.Errorf("the withdrawn item's identifier is not held by exclusion alone: entry %+v, hold %+v", entry, h)
			}
			if after := testOccupancy(e); after != before-1 {
				t.Errorf("Receive Maximum occupancy is %d after the withdrawal and the verdict's save, want %d", after, before-1)
			}
			b.requireStoredLive(t, b.items[0])
		})
	}
}

// TestALiveBatchItemWhoseReadsNeverResolveOwesNoWithdrawal: the same failed reads for an item
// nobody cancelled queue no withdrawal; it is abandoned as before, its exchange left at Publish.
//
// Mutations m2 (the exit queues for every abandoned item) and m3 (the abandonment reports a
// cancellation from its continuity branch) -> a retry is recorded for a live delivery.
func TestALiveBatchItemWhoseReadsNeverResolveOwesNoWithdrawal(t *testing.T) {
	b := testNewReadBackBatch(t, "batch-owed-live")
	e, second := b.e, b.items[1]
	subject := b.subject(second)
	testHoldCustodyDispatcher(t, e.sess)
	_, failures := b.failReadBack(t, second, 1+mqttInflightStoreAttempts, nil)
	b.admit(t, nil)
	if failures.Load() != 1+mqttInflightStoreAttempts {
		t.Fatalf("fixture: %d loads of the item failed, want %d", failures.Load(), 1+mqttInflightStoreAttempts)
	}
	cur, _, err := e.asm.jsa.loadInflightRecord(subject)
	if err != nil || cur == nil || cur.Nonce != second.nonce || cur.Cancelled {
		t.Fatalf("fixture: the batch's landed register does not stand: %+v (%v)", cur, err)
	}
	e.sess.mu.Lock()
	owed := len(e.sess.withdrawOwed)
	e.sess.mu.Unlock()
	if owed != 0 {
		t.Errorf("a live delivery's exhaustion queued %d withdrawal(s)", owed)
	}
	f := &testWithdrawFix{e: e, pi: second.pi, subject: subject, gen: b.gen, lin: cur.Lin, nonce: second.nonce}
	if x := f.exchange(t); x == nil || x.Phase != mqttExchangePublish {
		t.Errorf("the live delivery's exchange left Publish: %+v", x)
	}
	if second.stored {
		t.Errorf("the unread item was admitted for sending")
	}
}

// testQueuedWithdrawal records an owed withdrawal as the batch exit does, the dispatcher held, and
// returns the record.
func testQueuedWithdrawal(t *testing.T, f *testWithdrawFix, nonce, lin string) *mqttWithdrawOwed {
	t.Helper()
	f.e.sess.recordWithdrawOwedUnlessPending(f.gen, f.subject, nonce, lin, mqttLicenceOf(f.e.c))
	w := testOwedWithdrawal(f.e, lin)
	if w == nil {
		t.Fatalf("fixture: no withdrawal was queued for %q", lin)
	}
	return w
}

// TestAnOwedBatchWithdrawalLeavesAnotherAllocation: a queued withdrawal whose allocation was
// replaced on the subject retires without touching what stands there.
//
// Mutation m4: opWithdrawUnsent's allocation check (register nonce and lineage against the
// request's) removed -> the standing allocation is withdrawn.
func TestAnOwedBatchWithdrawalLeavesAnotherAllocation(t *testing.T) {
	f := testWithdrawAdmitted(t, "batch-owed-successor", 2)
	testHoldCustodyDispatcher(t, f.e.sess)
	_, seq := f.register(t)
	stale := mqttNewInflightNonce()
	w := testQueuedWithdrawal(t, f, stale, mqttNewInflightNonce())
	f.e.sess.runWithdrawOwedUnit(f.gen, w)
	if x := f.exchange(t); x.Phase != mqttExchangePublish {
		t.Errorf("the standing allocation's exchange was ended at phase %d by another allocation's retry", x.Phase)
	}
	if cur, s := f.register(t); cur == nil || cur.Cancelled || cur.Nonce != f.nonce || s != seq {
		t.Errorf("the standing register was touched: %+v at %d (was %d)", cur, s, seq)
	}
	if testOwedWithdrawal(f.e, w.lin) != nil {
		t.Errorf("the retry naming a replaced allocation was not retired")
	}
}

// TestAnOwedBatchWithdrawalIsRefusedAfterATakeover: once another tenure serves, the queued retry is
// refused as unlicensed and retires, the original allocation still standing.
func TestAnOwedBatchWithdrawalIsRefusedAfterATakeover(t *testing.T) {
	f := testWithdrawAdmitted(t, "batch-owed-takeover", 2)
	testHoldCustodyDispatcher(t, f.e.sess)
	w := testQueuedWithdrawal(t, f, f.nonce, f.lin)
	testRewriteAuthority(t, f.e, func(a *mqttOutboundAuthority) { a.Tenure = mqttNewInflightNonce() })
	f.e.sess.runWithdrawOwedUnit(f.gen, w)
	if x := f.exchange(t); x.Phase != mqttExchangePublish {
		t.Errorf("a displaced tenure's retry ended the exchange at phase %d", x.Phase)
	}
	if cur, _ := f.register(t); cur == nil || cur.Cancelled {
		t.Errorf("a displaced tenure's retry touched the register: %+v", cur)
	}
	if testOwedWithdrawal(f.e, f.lin) != nil {
		t.Errorf("the unlicensed retry was not retired")
	}
}

// TestADelayedBatchWithdrawalKeepsTheRetryAlreadyQueued: the batch's retry never replaces one
// already recorded for the obligation.
//
// Mutation m5: the batch's recorder replaces -> the earlier record is lost.
func TestADelayedBatchWithdrawalKeepsTheRetryAlreadyQueued(t *testing.T) {
	f := testWithdrawAdmitted(t, "batch-owed-keep", 2)
	testHoldCustodyDispatcher(t, f.e.sess)
	f.e.sess.recordWithdrawOwed(f.gen, f.subject, f.nonce, f.lin, 7, mqttLicenceOf(f.e.c))
	first := testOwedWithdrawal(f.e, f.lin)
	f.e.sess.recordWithdrawOwedUnlessPending(f.gen, f.subject, f.nonce, f.lin, mqttLicenceOf(f.e.c))
	if got := testOwedWithdrawal(f.e, f.lin); first == nil || got != first || got.regSeq != 7 {
		t.Errorf("the delayed batch retry replaced the record already queued: %+v, want %+v", got, first)
	}
}

// TestAnOwedWithdrawalOutlivesAnUnreadableMarker: a retry whose marker cannot be read, or reads as
// a body this broker does not decode, is kept and retried; one whose marker names another
// allocation retires.
//
// Mutation m6: a no-marker answer always retires -> the unreadable case loses its retry.
func TestAnOwedWithdrawalOutlivesAnUnreadableMarker(t *testing.T) {
	t.Run("unreadable, then readable", func(t *testing.T) {
		f := testWithdrawAdmitted(t, "owed-marker-unread", 2)
		testHoldCustodyDispatcher(t, f.e.sess)
		w := testQueuedWithdrawal(t, f, f.nonce, f.lin)
		markerSubj := f.subject + "." + mqttInflightMarkerSuffix
		var failing atomic.Bool
		hook := func(_, subject string) error {
			if failing.Load() && subject == markerSubj {
				return errors.New("the marker could not be read")
			}
			return nil
		}
		failing.Store(true)
		mqttTestLoadLastMsgHookV.Store(&hook)
		t.Cleanup(func() { mqttTestLoadLastMsgHookV.Store(nil) })
		f.e.sess.runWithdrawOwedUnit(f.gen, w)
		if got := testOwedWithdrawal(f.e, f.lin); got != w {
			t.Fatalf("an unreadable marker retired the retry: %+v", got)
		}
		if x := f.exchange(t); x.Phase != mqttExchangePublish {
			t.Fatalf("the exchange moved while its marker was unreadable: phase %d", x.Phase)
		}
		failing.Store(false)
		f.e.sess.runWithdrawOwedUnit(f.gen, w)
		if x := f.exchange(t); x.Phase != mqttExchangeWithdrawnUnsent {
			t.Errorf("the kept retry did not withdraw once the marker read again: phase %d", x.Phase)
		}
		if testOwedWithdrawal(f.e, f.lin) != nil {
			t.Errorf("the landed retry was not retired")
		}
	})
	for _, tc := range []struct {
		name   string
		body   func() []byte
		retire bool
	}{
		{name: "an undecodable body", body: func() []byte { return []byte("not a marker") }},
		{name: "another allocation's marker", retire: true, body: func() []byte {
			return []byte(`{"nonce":"` + mqttNewInflightNonce() + `"}`)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := testWithdrawAdmitted(t, "owed-marker-body", 2)
			testHoldCustodyDispatcher(t, f.e.sess)
			w := testQueuedWithdrawal(t, f, f.nonce, f.lin)
			if _, err := f.e.asm.jsa.storeMsg(f.subject+"."+mqttInflightMarkerSuffix, -1, tc.body()); err != nil {
				t.Fatalf("fixture: planting the marker body: %v", err)
			}
			f.e.sess.runWithdrawOwedUnit(f.gen, w)
			got := testOwedWithdrawal(f.e, f.lin)
			if tc.retire && got != nil {
				t.Errorf("a marker naming another allocation kept the retry")
			}
			if !tc.retire && got != w {
				t.Errorf("an undecodable marker retired the retry: %+v", got)
			}
			if x := f.exchange(t); x.Phase != mqttExchangePublish {
				t.Errorf("the exchange moved without its marker: phase %d", x.Phase)
			}
		})
	}
}

// TestAnOwedWithdrawalOutlivesAnUndecodableRegister: a retry whose register reads but does not
// decode is kept, and withdraws once the same allocation's register reads again.
func TestAnOwedWithdrawalOutlivesAnUndecodableRegister(t *testing.T) {
	f := testWithdrawAdmitted(t, "owed-register-undecodable", 2)
	testHoldCustodyDispatcher(t, f.e.sess)
	w := testQueuedWithdrawal(t, f, f.nonce, f.lin)
	smsg, err := f.e.asm.jsa.loadLastMsgFor(mqttSessStreamName, f.subject)
	if err != nil || smsg == nil {
		t.Fatalf("fixture: reading the register's body: %v", err)
	}
	original := append([]byte(nil), smsg.Data...)
	if _, err := f.e.asm.jsa.storeMsg(f.subject, -1, []byte("not a register")); err != nil {
		t.Fatalf("fixture: planting an undecodable register: %v", err)
	}
	f.e.sess.runWithdrawOwedUnit(f.gen, w)
	if got := testOwedWithdrawal(f.e, f.lin); got != w {
		t.Fatalf("an undecodable register retired the retry: %+v", got)
	}
	if _, err := f.e.asm.jsa.storeMsg(f.subject, -1, original); err != nil {
		t.Fatalf("fixture: restoring the register: %v", err)
	}
	f.e.sess.runWithdrawOwedUnit(f.gen, w)
	if x := f.exchange(t); x.Phase != mqttExchangeWithdrawnUnsent {
		t.Errorf("the kept retry did not withdraw once the register read again: phase %d", x.Phase)
	}
	if testOwedWithdrawal(f.e, f.lin) != nil {
		t.Errorf("the landed retry was not retired")
	}
}

// TestAnAnswerlessMessageGetIsAnError: a message-get reply carrying neither a message nor an error
// is an unread result for every loadLastMsgFor caller; an explicit no-message answer stays that
// answer and a message is returned as it came.
//
// Mutation m11: the answerless reply returned as (nil, nil) -> a caller would read it as absence.
func TestAnAnswerlessMessageGetIsAnError(t *testing.T) {
	notFound := &ApiError{ErrCode: uint16(JSNoMessageFoundErr), Code: 404}
	stored := &StoredMsg{Sequence: 7, Data: []byte("x")}
	for _, tc := range []struct {
		name       string
		msg        *StoredMsg
		err        error
		wantMsg    *StoredMsg
		wantErr    error
		answerless bool
	}{
		{name: "an explicit no-message answer", err: notFound, wantErr: notFound},
		{name: "a message", msg: stored, wantMsg: stored},
		{name: "a reply carrying neither", answerless: true},
	} {
		msg, err := mqttLastMsgReply(tc.msg, tc.err)
		switch {
		case tc.answerless:
			if msg != nil || !errors.Is(err, errMQTTAnswerlessMsgGet) || !isErrorOtherThan(err, JSNoMessageFoundErr) {
				t.Errorf("%s: message %v, error %v, want an unread error that is not a no-message answer", tc.name, msg, err)
			}
		case msg != tc.wantMsg || err != tc.wantErr:
			t.Errorf("%s: message %v, error %v, want %v, %v", tc.name, msg, err, tc.wantMsg, tc.wantErr)
		}
	}
}
