// Copyright 2025 The mqtt-nats-broker Authors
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
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/nats-io/nuid"
)

// A pass settling ONE allocation of its own (the cancelled confirmation, the voided-register
// cleanup, recovery's drop) reaps only a marker naming that allocation. Another allocation's
// marker on the subject, beside its register or alone, is its owner's or the orphan sweep's.
//
// The marker delete is fire-and-forget, so these tests assert on the delete REQUESTS
// (mqttTestMarkerDeleteHookV), never on a final read that could run before a queued delete
// lands, and they require the reap to have been reached (a cleanup-tagged marker reload).
// Deliberately NOT parallel: both hooks are process-global.

type testMarkerDelete struct {
	caller, subject string
	seq             uint64
}

// testRecordMarkerDeletes records every marker delete request; the deletes still run.
func testRecordMarkerDeletes(t *testing.T) func() []testMarkerDelete {
	t.Helper()
	var mu sync.Mutex
	var got []testMarkerDelete
	h := func(caller, subject string, seq uint64) error {
		mu.Lock()
		got = append(got, testMarkerDelete{caller, subject, seq})
		mu.Unlock()
		return nil
	}
	mqttTestMarkerDeleteHookV.Store(&h)
	t.Cleanup(func() { mqttTestMarkerDeleteHookV.Store(nil) })
	return func() []testMarkerDelete {
		mu.Lock()
		defer mu.Unlock()
		return append([]testMarkerDelete(nil), got...)
	}
}

// testRecordMarkerReloads counts the marker reloads of one caller on one marker subject.
func testRecordMarkerReloads(t *testing.T, caller, markerSubject string) *atomic.Int32 {
	t.Helper()
	var n atomic.Int32
	h := func(c, subject string) {
		if c == caller && subject == markerSubject {
			n.Add(1)
		}
	}
	mqttTestMarkerReloadHookV.Store(&h)
	t.Cleanup(func() { mqttTestMarkerReloadHookV.Store(nil) })
	return &n
}

func testDeletesAt(deletes []testMarkerDelete, markerSubject string, seq uint64) int {
	n := 0
	for _, d := range deletes {
		if d.subject == markerSubject && d.seq == seq {
			n++
		}
	}
	return n
}

// testCancelledLanding admits a two-delivery batch and makes the second item's entry the
// cancelled hold: its landed register is then settled for an allocation cancelled under it.
type testCancelledLanding struct {
	b       *testReadBackBatch
	it      *mqttBatchAdmission
	subject string
	regSeq  uint64
	rec     *mqttInflightRecord
	marker  mqttMarkerLoad
}

func testNewCancelledLanding(t *testing.T, clientID string) *testCancelledLanding {
	t.Helper()
	b := testNewReadBackBatch(t, clientID)
	e, it := b.e, b.items[1]
	b.admit(t, nil)
	b.requireStoredLive(t, it)
	subject := b.subject(it)
	cur, smsg, err := e.asm.jsa.loadInflightRecord(subject)
	if err != nil || cur == nil || smsg == nil {
		t.Fatalf("fixture: the landed register could not be read: %v", err)
	}
	marker := e.asm.jsa.loadOccupantMarkerLoad(subject)
	if !mqttMarkerNamesAllocation(marker, it.nonce) {
		t.Fatalf("fixture: the landed marker does not name the allocation: %+v", marker)
	}
	return &testCancelledLanding{b: b, it: it, subject: subject, regSeq: smsg.Sequence, rec: cur, marker: marker}
}

func (f *testCancelledLanding) cancel() {
	e := f.b.e
	e.sess.mu.Lock()
	ack := e.sess.pendingPublish[f.it.pi]
	e.sess.setPendingLocked(mqttPendingPublishMap, f.it.pi, mqttExpectExactly(ack), mqttNewCancelledHold(f.it.nonce))
	e.sess.mu.Unlock()
}

func (f *testCancelledLanding) settle() {
	f.b.e.sess.settleLandedRegister(f.b.e.c, mqttLandedRegister{gen: f.b.gen, pi: f.it.pi, jsDur: f.it.jsDur,
		sseq: f.it.sseq, regSeq: f.regSeq, nonce: f.it.nonce, lin: f.rec.Lin, qos: f.it.qos}, f.subject, false)
}

func (f *testCancelledLanding) markerSubject() string {
	return f.subject + "." + mqttInflightMarkerSuffix
}

// A landed register settled for an allocation cancelled under it, whose subject meanwhile holds
// another allocation's marker (beside that allocation's register, or alone after its register
// was removed and before its own cleanup reaped the marker) leaves that marker standing: it does
// not name this allocation, so it is not this settlement's to reap.
func TestACancelledSettlementNeverReapsAnotherAllocationsMarker(t *testing.T) {
	for _, tc := range []struct {
		name        string
		markerAlone bool
	}{
		{name: "beside its register"},
		{name: "alone", markerAlone: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := testNewCancelledLanding(t, "cancelled-settle-other-"+map[bool]string{false: "beside", true: "alone"}[tc.markerAlone])
			e := f.b.e
			// THE OTHER ALLOCATION'S PAIR replaces ours on the subject.
			other := *f.rec
			other.Nonce = mqttNewInflightNonce()
			other.Lin = other.Nonce
			otherSeq, perr := e.asm.storeInflightPair(f.subject, f.regSeq, f.marker.seq, &other)
			if perr != nil {
				t.Fatalf("fixture: the other allocation's pair could not be written: %v", perr)
			}
			otherMarker := e.asm.jsa.loadOccupantMarkerLoad(f.subject)
			if !mqttMarkerNamesAllocation(otherMarker, other.Nonce) {
				t.Fatalf("fixture: the other allocation's marker does not stand: %+v", otherMarker)
			}
			if tc.markerAlone {
				if derr := e.asm.deleteInflightRegisterConfirmed(otherSeq, nil); derr != nil {
					t.Fatalf("fixture: the other allocation's register could not be removed: %v", derr)
				}
				if cur, _, _ := e.asm.jsa.loadInflightRecord(f.subject); cur != nil {
					t.Fatalf("fixture: the other allocation's register still stands: %+v", cur)
				}
			}
			f.cancel()
			deletes := testRecordMarkerDeletes(t)
			reloads := testRecordMarkerReloads(t, mqttMarkerCallerCleanup, f.markerSubject())
			f.settle()

			if reloads.Load() == 0 {
				t.Fatal("fixture: the confirmation never reached its marker cleanup, so this test measures nothing")
			}
			if n := testDeletesAt(deletes(), f.markerSubject(), otherMarker.seq); n != 0 {
				t.Errorf("the settlement requested %d delete(s) of the other allocation's marker at %d", n, otherMarker.seq)
			}
			if !tc.markerAlone {
				if cur, smsg, err := e.asm.jsa.loadInflightRecord(f.subject); err != nil || smsg == nil || cur == nil ||
					cur.Nonce != other.Nonce || smsg.Sequence != otherSeq {
					t.Errorf("the other allocation's register did not stand at %d: %+v (%v)", otherSeq, cur, err)
				}
			}
		})
	}
}

// A cancelled settlement whose first marker read failed holds no captured sequence, yet still
// reaps its own marker once the withdrawal destroyed its register: the confirmation captures what
// stands and reaps it because its body names this allocation.
func TestACancelledSettlementWhoseMarkerReadFailedStillReapsItsOwnMarker(t *testing.T) {
	f := testNewCancelledLanding(t, "cancelled-settle-marker-timeout")
	e := f.b.e
	markerSubject := f.markerSubject()
	var failed atomic.Bool
	e.asm.mu.Lock()
	e.asm.testInflightMarkerLoad = func(subject string) (*StoredMsg, error) {
		if subject == markerSubject && failed.CompareAndSwap(false, true) {
			return nil, errors.New("injected marker read failure")
		}
		return e.asm.jsa.loadLastMsgFor(mqttSessStreamName, subject)
	}
	e.asm.mu.Unlock()
	t.Cleanup(func() {
		e.asm.mu.Lock()
		e.asm.testInflightMarkerLoad = nil
		e.asm.mu.Unlock()
	})
	f.cancel()
	deletes := testRecordMarkerDeletes(t)
	f.settle()

	if !failed.Load() {
		t.Fatal("fixture: the settlement's marker read never failed")
	}
	if cur, smsg, _ := e.asm.jsa.loadInflightRecord(f.subject); smsg != nil {
		t.Fatalf("fixture: the withdrawal did not destroy the register: %+v", cur)
	}
	if n := testDeletesAt(deletes(), markerSubject, f.marker.seq); n != 1 {
		t.Errorf("the settlement requested %d delete(s) of its own marker at %d, want 1 (requests %+v)",
			n, f.marker.seq, deletes())
	}
}

// The withdrawal ends the exchange, and before the door rereads its tombstone a peer removes it
// (Absent) or another exchange takes the subject (Superseded). The door then reports no delete,
// the fallback finds our register gone, and our marker is reaped all the same.
func TestACancelledSettlementWhoseTombstoneVanishedStillReapsItsOwnMarker(t *testing.T) {
	for _, tc := range []struct {
		name      string
		supersede bool
	}{
		{name: "absent"},
		{name: "superseded", supersede: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := testNewCancelledLanding(t, "cancelled-settle-vanished-"+tc.name)
			e := f.b.e
			var otherNonce string
			var otherSeq uint64
			var withdrew atomic.Bool
			e.asm.mu.Lock()
			e.asm.testWithdrawUnsent = func(_ *mqttWithdrawUnsentRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
				out, err := write()
				if err != nil || !withdrew.CompareAndSwap(false, true) {
					return out, err
				}
				tomb, smsg, lerr := e.asm.jsa.loadInflightRecord(f.subject)
				if lerr != nil || tomb == nil || smsg == nil || !tomb.Cancelled {
					t.Errorf("fixture: the withdrawal's tombstone does not stand: %+v (%v)", tomb, lerr)
					return out, err
				}
				if !tc.supersede {
					if derr := e.asm.deleteInflightRegisterConfirmed(smsg.Sequence, nil); derr != nil {
						t.Errorf("fixture: the tombstone could not be removed: %v", derr)
					}
					return out, err
				}
				other := *f.rec
				other.Nonce = mqttNewInflightNonce()
				other.Lin = other.Nonce
				seq, serr := e.asm.jsa.storeInflightCAS(f.subject, smsg.Sequence, &other)
				if serr != nil {
					t.Errorf("fixture: the other exchange could not take the subject: %v", serr)
				}
				otherNonce, otherSeq = other.Nonce, seq
				return out, err
			}
			e.asm.mu.Unlock()
			t.Cleanup(func() {
				e.asm.mu.Lock()
				e.asm.testWithdrawUnsent = nil
				e.asm.mu.Unlock()
			})
			f.cancel()
			deletes := testRecordMarkerDeletes(t)
			f.settle()

			if !withdrew.Load() {
				t.Fatal("fixture: the withdrawal never ran")
			}
			x, _, xerr := e.asm.jsa.loadOutboundExchange(e.sess.id, e.asm.sessStreamEpoch, f.b.gen, f.rec.Lin)
			if xerr != nil || x == nil || x.Phase != mqttExchangeWithdrawnUnsent {
				t.Fatalf("fixture: the exchange did not end WithdrawnUnsent: %+v (%v)", x, xerr)
			}
			if n := testDeletesAt(deletes(), f.markerSubject(), f.marker.seq); n != 1 {
				t.Errorf("the settlement requested %d delete(s) of its own marker at %d, want 1 (requests %+v)",
					n, f.marker.seq, deletes())
			}
			if tc.supersede {
				if cur, smsg, err := e.asm.jsa.loadInflightRecord(f.subject); err != nil || cur == nil || smsg == nil ||
					cur.Nonce != otherNonce || smsg.Sequence != otherSeq {
					t.Errorf("the other exchange's register did not stand at %d: %+v (%v)", otherSeq, cur, err)
				}
			}
		})
	}
}

// A register-only replacement whose cancellation left OUR pending fence on the subject sends the
// fence to the door's disposal; another allocation's lone marker on the subject survives it.
func TestADisposedOwnPendingFenceLeavesAnotherAllocationsMarker(t *testing.T) {
	// The production cancellation of an allocation nothing landed for writes its pending fence.
	f := newT36Fix(t, "cancelled-own-fence-other-marker")
	f.cancel(t)
	stands, fseq := f.fenceStands(t)
	if !stands {
		t.Fatal("fixture: the cancellation left no pending fence")
	}
	e := f.e
	if !e.sess.subjectHoldsOwnPendingFence(e.sess.idHash, f.gen, f.pi, f.nonce) {
		t.Fatal("fixture: the subject does not hold our own pending fence")
	}
	// A successor's lone marker lands right after the door deleted our fence (a marker standing
	// BEFORE the door makes it refuse the disposal, so the cleanup would never run).
	markerSubject := f.subject + "." + mqttInflightMarkerSuffix
	var otherMarkerSeq atomic.Uint64
	e.asm.mu.Lock()
	e.asm.testInflightDelete = func(seq uint64) error {
		if err := e.asm.jsa.deleteMsg(mqttSessStreamName, seq, true); err != nil {
			return err
		}
		if seq == fseq && otherMarkerSeq.Load() == 0 {
			body, _ := mqttBuildInflightMarker(mqttNewInflightNonce())
			resp, err := e.asm.jsa.storeMsg(markerSubject, -1, body)
			if err != nil || resp == nil {
				t.Errorf("fixture: the successor's marker could not be written: %v", err)
				return nil
			}
			otherMarkerSeq.Store(resp.Sequence)
		}
		return nil
	}
	e.asm.mu.Unlock()
	t.Cleanup(func() {
		e.asm.mu.Lock()
		e.asm.testInflightDelete = nil
		e.asm.mu.Unlock()
	})
	deletes := testRecordMarkerDeletes(t)
	reloads := testRecordMarkerReloads(t, mqttMarkerCallerCleanup, markerSubject)
	e.sess.confirmInflightRegister(e.c, mqttLandedRegister{gen: f.gen, pi: f.pi, jsDur: f.dur, sseq: f.sseq,
		regSeq: fseq, nonce: f.nonce, lin: f.nonce, qos: f.qos}, 0, true)

	if stands, _ := f.fenceStands(t); stands {
		t.Fatal("fixture: the door did not dispose of our pending fence, so the marker cleanup never ran")
	}
	if reloads.Load() == 0 {
		t.Fatal("fixture: the confirmation never reached its marker cleanup")
	}
	if otherMarkerSeq.Load() == 0 {
		t.Fatal("fixture: the successor's marker never landed")
	}
	if n := testDeletesAt(deletes(), markerSubject, otherMarkerSeq.Load()); n != 0 {
		t.Errorf("the fence's disposal requested %d delete(s) of the successor's marker at %d", n, otherMarkerSeq.Load())
	}
}

// The voided-register cleanup settles this session's own voided allocation: its own marker is
// reaped, another allocation's lone marker on the subject is not.
func TestAVoidedRegisterCleanupReapsOnlyItsOwnMarker(t *testing.T) {
	for _, tc := range []struct {
		name  string
		other bool
	}{
		{name: "own marker"},
		{name: "another allocation's lone marker", other: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewInflightEnv(t, "voided-own-marker-"+map[bool]string{false: "own", true: "other"}[tc.other])
			dur := e.sess.idHash + "_" + nuid.Next()
			pi := e.track(t, dur, 900, 2)
			subject := e.regSubject(pi)
			markerSubject := subject + "." + mqttInflightMarkerSuffix
			rec, rmsg := e.loadRegister(t, pi)
			_, mmsg := e.loadMarker(t, pi)
			if rec == nil || rmsg == nil || mmsg == nil {
				t.Fatal("fixture: the pair does not stand")
			}
			wantSeq := mmsg.Sequence
			if tc.other {
				other := *rec
				other.Nonce = mqttNewInflightNonce()
				other.Lin = other.Nonce
				otherSeq, perr := e.asm.storeInflightPair(subject, rmsg.Sequence, mmsg.Sequence, &other)
				if perr != nil {
					t.Fatalf("fixture: the other allocation's pair could not be written: %v", perr)
				}
				if derr := e.asm.deleteInflightRegisterConfirmed(otherSeq, nil); derr != nil {
					t.Fatalf("fixture: the other allocation's register could not be removed: %v", derr)
				}
				_, omsg := e.loadMarker(t, pi)
				if omsg == nil {
					t.Fatal("fixture: the other allocation's marker does not stand")
				}
				wantSeq = omsg.Sequence
			}
			e.sess.mu.Lock()
			delete(e.sess.pendingPublish, pi)
			e.sess.mu.Unlock()
			deletes := testRecordMarkerDeletes(t)
			reloads := testRecordMarkerReloads(t, mqttMarkerCallerCleanup, markerSubject)
			e.sess.voidRegistersOnStream(e.c, []mqttVoidedReg{{seq: rmsg.Sequence, nonce: rec.Nonce, pi: pi,
				dur: rec.Dur, sseq: rec.Seq}}, mqttTestLicence(e.sess, nil))

			if reloads.Load() == 0 {
				t.Fatal("fixture: the voided-register cleanup never reached its marker reap")
			}
			n := testDeletesAt(deletes(), markerSubject, wantSeq)
			if tc.other && n != 0 {
				t.Errorf("the cleanup requested %d delete(s) of the other allocation's marker at %d", n, wantSeq)
			}
			if !tc.other && n != 1 {
				t.Errorf("the cleanup requested %d delete(s) of its own marker at %d, want 1 (requests %+v)", n, wantSeq, deletes())
			}
		})
	}
}

// Recovery queues a marker-proven drop for allocation A; by the time it runs another allocation
// took the subject and removed its register, leaving its lone marker. The drop finds A's register
// gone and does not reap the other allocation's marker.
func TestARecoveryDropDoesNotReapASuccessorsLoneMarker(t *testing.T) {
	e := testNewInflightEnv(t, "recovery-drop-successor-marker")
	dur := e.sess.idHash + "_" + nuid.Next()
	sseq := e.publishSource(t, dur)
	pi := e.track(t, dur, sseq, 2)
	subject := e.regSubject(pi)
	markerSubject := subject + "." + mqttInflightMarkerSuffix
	_, mmsg := e.loadMarker(t, pi)
	if mmsg == nil {
		t.Fatal("fixture: the pair's marker does not stand")
	}
	// The successor's lone marker, served to the drop's cleanup reload at a sequence of its own.
	body, _ := mqttBuildInflightMarker(mqttNewInflightNonce())
	successorSeq := mmsg.Sequence + 1000
	var cleanupLoads atomic.Int32
	jsa := &e.asm.jsa
	e.asm.mu.Lock()
	e.asm.testInflightSourceState = func(*mqttInflightRecord) mqttInflightSourceState {
		return mqttInflightSourceLost
	}
	// The drop's door reads the subject through this hook (recovery's own walk reads through the
	// batched loader): A's register is gone.
	e.asm.testInflightLoad = func(subj string) (*mqttInflightRecord, *StoredMsg, error) {
		if subj == subject {
			return nil, nil, nil
		}
		return jsa.loadInflightRecord(subj)
	}
	e.asm.testInflightMarkerLoad = func(subj string) (*StoredMsg, error) {
		if subj == markerSubject {
			cleanupLoads.Add(1)
			return &StoredMsg{Subject: subj, Sequence: successorSeq, Data: body}, nil
		}
		return jsa.loadLastMsgFor(mqttSessStreamName, subj)
	}
	e.asm.mu.Unlock()
	t.Cleanup(func() {
		e.asm.mu.Lock()
		e.asm.testInflightSourceState, e.asm.testInflightLoad, e.asm.testInflightMarkerLoad = nil, nil, nil
		e.asm.mu.Unlock()
	})
	deletes := testRecordMarkerDeletes(t)
	e.forgetInMemory()
	if _, err := e.sess.recoverInflightRegisters(e.c); err != nil {
		t.Fatalf("recoverInflightRegisters: %v", err)
	}

	if cleanupLoads.Load() == 0 {
		t.Fatal("fixture: the drop never reached its marker cleanup, so this test measures nothing")
	}
	if n := testDeletesAt(deletes(), markerSubject, successorSeq); n != 0 {
		t.Errorf("the drop requested %d delete(s) of the successor's marker at %d", n, successorSeq)
	}
}

// The owned capture-first reap captures the marker BEFORE it reads the sibling and deletes at
// exactly the captured sequence: the sibling read here finds a successor's register-only write
// beside our still-standing marker, and row 25 reaps our marker, at its original sequence.
// Unit cases: an empty owner and an undecodable body are never this allocation's.
func TestAnOwnedReapCapturesTheMarkerBeforeTheSibling(t *testing.T) {
	t.Run("order", func(t *testing.T) {
		e := testNewInflightEnv(t, "owned-reap-order")
		dur := e.sess.idHash + "_" + nuid.Next()
		pi := e.track(t, dur, 910, 2)
		subject := e.regSubject(pi)
		markerSubject := subject + "." + mqttInflightMarkerSuffix
		rec, rmsg := e.loadRegister(t, pi)
		_, mmsg := e.loadMarker(t, pi)
		if rec == nil || rmsg == nil || mmsg == nil {
			t.Fatal("fixture: the pair does not stand")
		}
		var mu sync.Mutex
		var events []string
		record := func(ev string) {
			mu.Lock()
			events = append(events, ev)
			mu.Unlock()
		}
		jsa := &e.asm.jsa
		var replaced atomic.Bool
		e.asm.mu.Lock()
		e.asm.testInflightLoad = func(subj string) (*mqttInflightRecord, *StoredMsg, error) {
			if subj == subject {
				record("sibling")
				if replaced.CompareAndSwap(false, true) {
					successor := *rec
					successor.Nonce = mqttNewInflightNonce()
					successor.Lin = successor.Nonce
					if _, err := jsa.storeInflightCAS(subject, rmsg.Sequence, &successor); err != nil {
						t.Errorf("fixture: the successor's register-only write failed: %v", err)
					}
				}
			}
			return jsa.loadInflightRecord(subj)
		}
		e.asm.mu.Unlock()
		t.Cleanup(func() {
			e.asm.mu.Lock()
			e.asm.testInflightLoad = nil
			e.asm.mu.Unlock()
		})
		rh := func(caller, subj string) {
			if caller == mqttMarkerCallerCleanup && subj == markerSubject {
				record("marker")
			}
		}
		mqttTestMarkerReloadHookV.Store(&rh)
		t.Cleanup(func() { mqttTestMarkerReloadHookV.Store(nil) })
		dh := func(caller, subj string, seq uint64) error {
			if subj == markerSubject {
				record("delete@" + strconv.FormatUint(seq, 10))
			}
			return nil
		}
		mqttTestMarkerDeleteHookV.Store(&dh)
		t.Cleanup(func() { mqttTestMarkerDeleteHookV.Store(nil) })

		e.asm.reapOwnMarkerCaptureFirst(e.c, mqttMarkerCallerCleanup, subject, rec.Nonce)

		mu.Lock()
		got := append([]string(nil), events...)
		mu.Unlock()
		want := []string{"marker", "sibling", "delete@" + strconv.FormatUint(mmsg.Sequence, 10)}
		if len(got) != len(want) {
			t.Fatalf("events %v, want %v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("events %v, want %v", got, want)
			}
		}
	})
	for _, tc := range []struct {
		name        string
		emptyOwner  bool
		undecodable bool
	}{
		{name: "empty owner", emptyOwner: true},
		{name: "undecodable body", undecodable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewInflightEnv(t, "owned-reap-unit-"+map[bool]string{false: "body", true: "owner"}[tc.emptyOwner])
			dur := e.sess.idHash + "_" + nuid.Next()
			pi := e.track(t, dur, 920, 2)
			subject := e.regSubject(pi)
			markerSubject := subject + "." + mqttInflightMarkerSuffix
			rec, rmsg := e.loadRegister(t, pi)
			_, mmsg := e.loadMarker(t, pi)
			if rec == nil || rmsg == nil || mmsg == nil {
				t.Fatal("fixture: the pair does not stand")
			}
			markerSeq := mmsg.Sequence
			if tc.undecodable {
				resp, err := e.asm.jsa.storeMsg(markerSubject, -1, []byte("{not a marker"))
				if err != nil || resp == nil {
					t.Fatalf("fixture: the undecodable marker could not be written: %v", err)
				}
				markerSeq = resp.Sequence
			}
			// Beside an absent sibling, where the unowned reap deletes whatever is captured (row 24).
			if derr := e.asm.deleteInflightRegisterConfirmed(rmsg.Sequence, nil); derr != nil {
				t.Fatalf("fixture: the register could not be removed: %v", derr)
			}
			deletes := testRecordMarkerDeletes(t)
			owner := rec.Nonce
			if tc.emptyOwner {
				owner = _EMPTY_
			}
			if d := e.asm.reapOwnMarkerCaptureFirst(e.c, mqttMarkerCallerCleanup, subject, owner); d != mqttMarkerPreserveMarker {
				t.Errorf("the owned reap answered %v, want preserve", d)
			}
			if n := testDeletesAt(deletes(), markerSubject, markerSeq); n != 0 {
				t.Errorf("the owned reap requested %d delete(s) of a marker it cannot attribute", n)
			}
		})
	}
}
