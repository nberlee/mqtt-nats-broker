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
)

// A landed batch item whose register read-back fails is settled, never re-admitted: the batch wrote
// its register, so a re-read of its slot (read again while it does not resolve, up to
// mqttInflightStoreAttempts reads while the delivery callback lasts) decides what the landing
// left, by the item's nonce. The ladder's
// entry check, whose premise is that nothing was written, is never met, and nothing is written for
// the item afresh.

// testReadBackBatch tracks shared QoS 1 deliveries of one subscription for a batched admission on
// the real store.
type testReadBackBatch struct {
	e      *testInflightEnv
	items  []*mqttBatchAdmission
	gen    string
	writes atomic.Int32
}

func testNewReadBackBatch(t *testing.T, clientID string) *testReadBackBatch {
	t.Helper()
	return testNewReadBackBatchOf(t, clientID, 2)
}

func testNewReadBackBatchOf(t *testing.T, clientID string, n int) *testReadBackBatch {
	t.Helper()
	e := testNewInflightEnv(t, clientID)
	testReadyForRealPubRelDelivery(t, e)
	dur, qos := testSharedSrcDur, byte(1)
	e.admissionPrerequisites(t, dur, qos)
	shared := e.sharedDependency(t, dur)
	b := &testReadBackBatch{e: e}
	for sseq := uint64(41); sseq < 41+uint64(n); sseq++ {
		e.sess.mu.Lock()
		pi, isNew := e.sess.trackPublish(dur, testInflightAckSubject(dur, sseq, 1), mqttOfferOrigin{})
		e.sess.mu.Unlock()
		if pi == 0 || !isNew {
			t.Fatalf("fixture: tracking delivery %d allocated %d (new %v)", sseq, pi, isNew)
		}
		b.items = append(b.items, &mqttBatchAdmission{pi: pi, qos: qos, jsDur: dur, sseq: sseq, nonce: e.nonceOf(pi), shared: shared})
	}
	e.acceptUnderServingAuthority(t)
	e.sess.mu.Lock()
	b.gen = e.sess.gen
	e.sess.mu.Unlock()
	return b
}

func (b *testReadBackBatch) subject(it *mqttBatchAdmission) string {
	b.e.sess.mu.Lock()
	defer b.e.sess.mu.Unlock()
	return mqttInflightSubject(b.e.sess.idHash, b.gen, it.pi)
}

// admit runs the batch, counting its admission writes; between runs inside the first write, around
// the real one.
func (b *testReadBackBatch) admit(t *testing.T, between func(write func() (mqttOpOutcome, error)) (mqttOpOutcome, error)) {
	t.Helper()
	b.e.asm.mu.Lock()
	b.e.asm.testAdmitWrite = func(_ *mqttSession, _ bool, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		if b.writes.Add(1) == 1 && between != nil {
			return between(write)
		}
		return write()
	}
	b.e.asm.mu.Unlock()
	t.Cleanup(func() {
		b.e.asm.mu.Lock()
		b.e.asm.testAdmitWrite = nil
		b.e.asm.mu.Unlock()
	})
	b.e.sess.admitInflightPublishBatch(b.e.c, b.items, nil)
}

// reReads records the nonces of the landed items whose read-back failed into a re-read.
func (b *testReadBackBatch) reReads(t *testing.T) func() []string {
	t.Helper()
	var mu sync.Mutex
	var got []string
	mqttTestAdmissionBatchReReadHook.Set(func(s *mqttSession, nonce string) {
		if s == b.e.sess {
			mu.Lock()
			got = append(got, nonce)
			mu.Unlock()
		}
	})
	t.Cleanup(func() { mqttTestAdmissionBatchReReadHook.Set(nil) })
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), got...)
	}
}

// failReadBackOnce fails the first load of its subject after the batch settled Landed, which is
// that item's read-back; then runs, if non-nil, before the re-read that follows it.
func (b *testReadBackBatch) failReadBackOnce(t *testing.T, it *mqttBatchAdmission, then func()) *atomic.Bool {
	t.Helper()
	failed, _ := b.failReadBack(t, it, 1, then)
	return failed
}

// failReadBack fails the first times loads of its subject after the batch settled Landed: the
// item's read-back and then its re-reads; then runs, if non-nil, at the first. It reports whether
// the first failed and how many did.
func (b *testReadBackBatch) failReadBack(t *testing.T, it *mqttBatchAdmission, times int32, then func()) (*atomic.Bool, *atomic.Int32) {
	t.Helper()
	return b.failReadBackThen(t, it, times, 1, then)
}

// failReadBackThen is failReadBack running then at the at-th failed load instead of the first.
func (b *testReadBackBatch) failReadBackThen(t *testing.T, it *mqttBatchAdmission, times, at int32, then func()) (*atomic.Bool, *atomic.Int32) {
	t.Helper()
	subject := b.subject(it)
	var landed, failed atomic.Bool
	var count atomic.Int32
	mqttTestAdmissionBatchSettledHook.Set(func(s *mqttSession, _ []string, v mqttTransitionVerdict) {
		if s == b.e.sess && v == mqttTransitionLanded {
			landed.Store(true)
		}
	})
	t.Cleanup(func() { mqttTestAdmissionBatchSettledHook.Set(nil) })
	b.e.asm.mu.Lock()
	b.e.asm.testInflightLoad = func(s string) (*mqttInflightRecord, *StoredMsg, error) {
		if s == subject && landed.Load() && count.Load() < times {
			n := count.Add(1)
			failed.Store(true)
			if n == at && then != nil {
				then()
			}
			return nil, nil, errors.New("the register could not be read back")
		}
		return b.e.asm.jsa.loadInflightRecord(s)
	}
	b.e.asm.mu.Unlock()
	t.Cleanup(func() {
		b.e.asm.mu.Lock()
		b.e.asm.testInflightLoad = nil
		b.e.asm.mu.Unlock()
	})
	return &failed, &count
}

// requireStoredLive asserts it was admitted and its entry is confirmed at its live register's own
// sequence.
func (b *testReadBackBatch) requireStoredLive(t *testing.T, it *mqttBatchAdmission) {
	t.Helper()
	if !it.stored || !it.done {
		t.Fatalf("delivery %d was not admitted (stored %v, done %v)", it.sseq, it.stored, it.done)
	}
	cur, smsg, err := b.e.asm.loadInflightRecord(b.subject(it))
	if err != nil || smsg == nil || cur == nil || cur.Nonce != it.nonce || cur.Cancelled {
		t.Fatalf("delivery %d's register is not its live record: %+v (%v)", it.sseq, cur, err)
	}
	b.e.sess.mu.Lock()
	ack := b.e.sess.pendingPublish[it.pi]
	b.e.sess.mu.Unlock()
	if ack == nil || ack.regPending || ack.regSeq != smsg.Sequence {
		t.Fatalf("delivery %d's entry is not confirmed at its register's sequence %d: %+v", it.sseq, smsg.Sequence, ack)
	}
}

// TestACancelledBatchItemWhoseTombstoneBeatItsReadBackEndsItsExchange: the second delivery of a
// batch is cancelled while the batch write is in flight, and the cancelling packet's tombstone
// replaces its landed register before the batch reads it back. The batch's landed write is settled
// as such: the exchange is withdrawn on its unsent marker and register and marker are removed,
// with no second admission write; the first delivery is admitted normally.
func TestACancelledBatchItemWhoseTombstoneBeatItsReadBackEndsItsExchange(t *testing.T) {
	b := testNewReadBackBatch(t, "batch-readback-tomb")
	e, first, second := b.e, b.items[0], b.items[1]
	lic := mqttLicenceOf(e.c)
	subject := b.subject(second)
	var lin string
	var tombErr error
	var tombstoned bool
	reReads := b.reReads(t)
	var landedSeq, tombSeq uint64
	var staged bool
	b.admit(t, func(write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		// THE CANCELLATION, exactly as a packet staging a drain withdraws an allocation whose store
		// is in flight: the entry becomes the cancelled hold, and its tombstone follows the write.
		e.sess.mu.Lock()
		ack := e.sess.pendingPublish[second.pi]
		rc := mqttRegCancellation{pi: second.pi, nonce: second.nonce, durable: second.jsDur, sseq: second.sseq,
			reply: ack.registerSourceAckReply()}
		e.sess.cancelRegPendingLocked(ack, lic)
		e.sess.setPendingLocked(mqttPendingPublishMap, second.pi, mqttExpectExactly(ack), mqttNewCancelledHold(second.nonce))
		hold := e.sess.pendingPublish[second.pi]
		staged = hold != nil && hold.regCancelled && hold.regNonce == second.nonce
		e.sess.mu.Unlock()
		out, err := write()
		if cur, smsg, _ := e.asm.loadInflightRecord(subject); cur != nil && smsg != nil && cur.Nonce == second.nonce && !cur.Cancelled {
			lin, landedSeq = cur.Lin, smsg.Sequence
		}
		tombErr = e.sess.markInflightRegisterCancelledPending(e.c, rc, lic)
		cur, smsg, _ := e.asm.loadInflightRecord(subject)
		tombstoned = cur != nil && smsg != nil && cur.Nonce == second.nonce && cur.Cancelled &&
			cur.CancelOrigin == mqttCancelOriginOccupant
		if smsg != nil {
			tombSeq = smsg.Sequence
		}
		return out, err
	})
	// THE WINDOW WAS REACHED: the tombstone stood before the read-back, and the read-back failed.
	// Missing it, the ordinary confirmation would end the exchange too and prove nothing.
	if !staged || tombErr != nil || !tombstoned || lin == _EMPTY_ || landedSeq == 0 || tombSeq <= landedSeq {
		t.Fatalf("fixture: the tombstone did not replace the landed register before the read-back "+
			"(staged %v, err %v, tombstoned %v, lin %q, landed at %d, tombstone at %d)",
			staged, tombErr, tombstoned, lin, landedSeq, tombSeq)
	}
	if got := reReads(); len(got) != 1 || got[0] != second.nonce {
		t.Errorf("the read-back of the tombstoned item did not fail into its re-read: %v", got)
	}
	if n := b.writes.Load(); n != 1 {
		t.Errorf("settling the landed batch issued %d admission writes, want only the batch's", n)
	}
	f := &testWithdrawFix{e: e, pi: second.pi, subject: subject, gen: b.gen, lin: lin, nonce: second.nonce}
	if x := f.exchange(t); x == nil || x.Phase != mqttExchangeWithdrawnUnsent {
		t.Errorf("the cancelled item's exchange was not withdrawn: %+v", x)
	}
	if cur, seq := f.register(t); cur != nil || seq != 0 {
		t.Errorf("the cancelled item's tombstoned register survived at sequence %d: %+v", seq, cur)
	}
	if load := e.asm.jsa.loadOccupantMarkerLoad(subject); load.kind != mqttInflightResponseAbsent {
		t.Errorf("the cancelled item's unsent marker was not removed: %+v", load)
	}
	e.sess.mu.Lock()
	entry := e.sess.pendingPublish[second.pi]
	e.sess.mu.Unlock()
	if entry != nil {
		t.Errorf("the cancelled item still holds an entry: %+v", entry)
	}
	if second.stored {
		t.Errorf("the cancelled item was admitted for sending")
	}
	b.requireStoredLive(t, first)
}

// TestABatchItemWhoseReadBackFailsIsAdoptedWithoutASecondWrite: a landed batch item whose read-back
// fails once is adopted from its standing register by the re-read, with no second admission write,
// and both deliveries are admitted.
func TestABatchItemWhoseReadBackFailsIsAdoptedWithoutASecondWrite(t *testing.T) {
	b := testNewReadBackBatch(t, "batch-readback-fail")
	second := b.items[1]
	reReads := b.reReads(t)
	failed := b.failReadBackOnce(t, second, nil)
	b.admit(t, nil)
	if !failed.Load() {
		t.Fatalf("fixture: no read-back failed")
	}
	if got := reReads(); len(got) != 1 || got[0] != second.nonce {
		t.Errorf("the failed read-back did not lead to the item's re-read: %v", got)
	}
	if n := b.writes.Load(); n != 1 {
		t.Errorf("settling the landed batch issued %d admission writes, want only the batch's", n)
	}
	b.requireStoredLive(t, b.items[0])
	b.requireStoredLive(t, second)
}

// TestABatchItemWhoseReReadFindsAnotherAllocationTouchesNothing: a landed batch item whose slot holds
// another allocation's record of the same delivery by the time it is re-read is not admitted afresh
// and not replaced over it: the item is abandoned and the other record stands untouched.
func TestABatchItemWhoseReReadFindsAnotherAllocationTouchesNothing(t *testing.T) {
	b := testNewReadBackBatch(t, "batch-readback-foreign")
	e, second := b.e, b.items[1]
	subject := b.subject(second)
	reReads := b.reReads(t)
	// The continuity record's withdrawal belongs to the custody dispatcher; held, so what the
	// abandonment left is observed rather than raced.
	release := testHoldCustodyDispatcher(t, e.sess)
	defer release()
	foreign := mqttNewInflightNonce()
	var foreignSeq uint64
	var foreignErr error
	failed := b.failReadBackOnce(t, second, func() {
		cur, smsg, err := e.asm.jsa.loadInflightRecord(subject)
		if err != nil || cur == nil || smsg == nil {
			foreignErr = errors.New("the landed register could not be read")
			return
		}
		rec := *cur
		rec.Nonce, rec.Lin = foreign, foreign
		foreignSeq, foreignErr = e.asm.jsa.storeInflightCAS(subject, smsg.Sequence, &rec)
	})
	b.admit(t, nil)
	if !failed.Load() || foreignErr != nil || foreignSeq == 0 {
		t.Fatalf("fixture: the slot was not rewritten to another allocation before the re-read (failed %v, err %v)",
			failed.Load(), foreignErr)
	}
	if got := reReads(); len(got) != 1 || got[0] != second.nonce {
		t.Errorf("the failed read-back did not lead to the item's re-read: %v", got)
	}
	if n := b.writes.Load(); n != 1 {
		t.Errorf("settling the landed batch issued %d admission writes, want only the batch's", n)
	}
	if second.stored {
		t.Errorf("the item was admitted over another allocation's record")
	}
	cur, smsg, err := e.asm.loadInflightRecord(subject)
	if err != nil || smsg == nil || cur == nil || cur.Nonce != foreign || smsg.Sequence != foreignSeq {
		t.Errorf("the other allocation's record did not stand untouched at %d: %+v at %v (%v)", foreignSeq, cur, smsg, err)
	}
	e.sess.mu.Lock()
	entry := e.sess.pendingPublish[second.pi]
	e.sess.mu.Unlock()
	if entry != nil {
		t.Errorf("the abandoned item still holds an entry: %+v", entry)
	}
	testRequireAbandonedLanding(t, e, second)
	b.requireStoredLive(t, b.items[0])
}

// testRequireAbandonedLanding asserts the exhaustion exit's footprint for a live item whose batch
// landed: its identifier is excluded, its source is held by the continuity record for this
// allocation, and custody still charges the identifier once the batch's reservation has closed.
func testRequireAbandonedLanding(t *testing.T, e *testInflightEnv, it *mqttBatchAdmission) {
	t.Helper()
	e.sess.mu.Lock()
	defer e.sess.mu.Unlock()
	if h := e.sess.sendsInFlight[it.pi]; h == nil || h.slotOwed == nil {
		t.Errorf("the abandoned item's identifier %d is not excluded", it.pi)
	}
	if k := e.sess.admissionContinuity[mqttDeferredKey{it.jsDur, it.sseq}]; k == nil || k.nonce != it.nonce || k.pi != it.pi {
		t.Errorf("the abandoned item's source carries no continuity record for its allocation: %+v", k)
	}
	if !e.sess.custody.chargesPI(it.pi) {
		t.Errorf("custody no longer charges the abandoned item's identifier %d", it.pi)
	}
}

// TestACancelledBatchItemWhoseReadBackNeverResolvesKeepsItsVerdict: a landed batch item cancelled while
// the write was in flight, whose read-back fails and whose re-reads never resolve, takes the
// exhaustion exit: its void verdict is kept, its register and marker are left standing for
// recovery, and its cancelled hold is never released as if nothing had been written. The re-reads
// end by their bound or by the delivery callback ending (the first re-read runs even when it ended
// at the read-back), and the verdict may still be staged or already durable.
func TestACancelledBatchItemWhoseReadBackNeverResolvesKeepsItsVerdict(t *testing.T) {
	for _, tc := range []struct {
		name    string
		endAt   int32 // the delivery callback ends at this failed load (1: the read-back), 0 never
		durable bool  // the cancellation's verdict is saved before the batch settles
	}{
		{name: "every re-read fails"},
		{name: "the callback ends at the read-back", endAt: 1},
		{name: "the callback ends after the first re-read", endAt: 2},
		{name: "the verdict is already durable", durable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := testNewReadBackBatch(t, "batch-readback-cancel-unread")
			e, second := b.e, b.items[1]
			lic := mqttLicenceOf(e.c)
			subject := b.subject(second)
			release := testHoldCustodyDispatcher(t, e.sess)
			defer release()
			closing := make(chan struct{})
			life := &mqttDeliveryLifecycle{sess: e.sess, c: e.c, closing: closing}
			var endLife func()
			if tc.endAt > 0 {
				endLife = func() { close(closing) }
			}
			_, failures := b.failReadBackThen(t, second, 1+mqttInflightStoreAttempts, tc.endAt, endLife)
			var staged, saved bool
			b.e.asm.mu.Lock()
			b.e.asm.testAdmitWrite = func(_ *mqttSession, _ bool, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
				if b.writes.Add(1) != 1 {
					return write()
				}
				e.sess.mu.Lock()
				ack := e.sess.pendingPublish[second.pi]
				e.sess.cancelRegPendingLocked(ack, lic)
				e.sess.setPendingLocked(mqttPendingPublishMap, second.pi, mqttExpectExactly(ack), mqttNewCancelledHold(second.nonce))
				_, staged = e.sess.voidedRegNonces[second.nonce]
				e.sess.mu.Unlock()
				out, err := write()
				if tc.durable {
					saved = e.sess.persistVoidedRegs(e.c)
				}
				return out, err
			}
			b.e.asm.mu.Unlock()
			t.Cleanup(func() {
				b.e.asm.mu.Lock()
				b.e.asm.testAdmitWrite = nil
				b.e.asm.mu.Unlock()
			})
			e.sess.admitInflightPublishBatch(e.c, b.items, life)
			if !staged || (tc.durable && !saved) {
				t.Fatalf("fixture: the cancellation's verdict was not staged (%v) or saved (%v)", staged, saved)
			}
			// The first re-read always runs; every later one only while the callback lasts.
			want := int32(1 + mqttInflightStoreAttempts)
			if tc.endAt > 0 {
				want = 2
			}
			if n := failures.Load(); n != want {
				t.Errorf("%d loads of the item failed, want its read-back and %d re-read(s)", n, want-1)
			}
			if second.stored {
				t.Errorf("the cancelled item was admitted for sending")
			}
			e.sess.mu.Lock()
			_, verdict := e.sess.voidedRegNonces[second.nonce]
			h, entry := e.sess.sendsInFlight[second.pi], e.sess.pendingPublish[second.pi]
			e.sess.mu.Unlock()
			if !verdict {
				t.Errorf("the cancelled item's void verdict was retired although its register was written")
			}
			if tc.durable {
				// A DURABLE VERDICT releases the hold, the identifier staying excluded.
				if entry != nil || h == nil || h.slotOwed == nil {
					t.Errorf("the cancelled item with a durable verdict was not released to exclusion: entry %+v, hold %+v", entry, h)
				}
			} else if entry == nil || !entry.regCancelled || entry.regPending || entry.regNonce != second.nonce {
				// A STAGED VERDICT parks the settled hold until the verdict is saved.
				t.Errorf("the cancelled item's hold was not parked settled until its verdict is saved: %+v", entry)
			}
			cur, smsg, err := e.asm.jsa.loadInflightRecord(subject)
			if err != nil || smsg == nil || cur == nil || cur.Nonce != second.nonce {
				t.Errorf("the landed register did not stand for recovery: %+v (%v)", cur, err)
			}
			if !mqttMarkerNamesAllocation(e.asm.jsa.loadOccupantMarkerLoad(subject), second.nonce) {
				t.Errorf("the landed marker did not stand for recovery")
			}
			b.requireStoredLive(t, b.items[0])
		})
	}
}

// TestABatchItemWhoseReReadFailsTooIsAdoptedInItsPlace: the middle of three deliveries fails its
// read-back and its first re-read; the next re-read adopts its standing register, so every delivery
// is admitted, in order, with no second admission write.
func TestABatchItemWhoseReReadFailsTooIsAdoptedInItsPlace(t *testing.T) {
	b := testNewReadBackBatchOf(t, "batch-readback-twice", 3)
	middle := b.items[1]
	_, failures := b.failReadBack(t, middle, 2, nil)
	b.admit(t, nil)
	if failures.Load() != 2 {
		t.Fatalf("fixture: %d loads of the middle item failed, want its read-back and one re-read", failures.Load())
	}
	if n := b.writes.Load(); n != 1 {
		t.Errorf("settling the landed batch issued %d admission writes, want only the batch's", n)
	}
	for _, it := range b.items {
		b.requireStoredLive(t, it)
	}
}

// TestABatchItemWhoseReReadFailsTooIsDeliveredInItsPlace: on the wire, a backlog whose middle
// participant fails its read-back and its first re-read is delivered whole and in order.
func TestABatchItemWhoseReReadFailsTooIsDeliveredInItsPlace(t *testing.T) {
	rig := newTestBatchRig(t, "ab-reread-order", 1, nil)
	sess := rig.sess()
	var target atomic.Value // the register subject whose read-back and first re-read fail
	var failures atomic.Int32
	mqttTestAdmissionBatchSettledHook.Set(func(s *mqttSession, nonces []string, v mqttTransitionVerdict) {
		if s != sess || len(nonces) < 3 || v != mqttTransitionLanded || target.Load() != nil {
			return
		}
		s.mu.Lock()
		for pi, p := range s.pendingPublish {
			if p.regNonce == nonces[1] {
				target.Store(mqttInflightSubject(s.idHash, s.gen, pi))
			}
		}
		s.mu.Unlock()
	})
	t.Cleanup(func() { mqttTestAdmissionBatchSettledHook.Set(nil) })
	sess.asm.mu.Lock()
	sess.asm.testInflightLoad = func(subject string) (*mqttInflightRecord, *StoredMsg, error) {
		if tg, _ := target.Load().(string); tg == subject && failures.Load() < 2 {
			failures.Add(1)
			return nil, nil, errors.New("the register could not be read back")
		}
		return sess.asm.jsa.loadInflightRecord(subject)
	}
	sess.asm.mu.Unlock()
	t.Cleanup(func() {
		sess.asm.mu.Lock()
		sess.asm.testInflightLoad = nil
		sess.asm.mu.Unlock()
	})
	const n = 12
	rig.backlog(n)
	rig.readInOrder(n)
	if failures.Load() != 2 {
		t.Fatalf("fixture: %d loads of the middle participant failed, want its read-back and one re-read", failures.Load())
	}
}
