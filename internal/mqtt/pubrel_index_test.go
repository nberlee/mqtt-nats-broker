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

package mqtt

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

// Terminal disposal enumerates through the session's PUBREL record index. These run on the
// real store with testInflightPubRelScan nil, so the index is the path under test.

const testPubRelIndexSrcDur = "pubrel-index-src"

type testPubRelIndexEnv struct {
	*testInflightEnv
	subject, durable string
}

func testNewPubRelIndexEnv(t *testing.T, id string) testPubRelIndexEnv {
	t.Helper()
	e := testNewInflightEnv(t, id)
	testReadyForRealPubRelDelivery(t, e)
	e.sess.mu.Lock()
	subject, durable := e.sess.pubRelSubject, e.sess.pubRelDurable()
	hooked := e.asm.testInflightPubRelScan != nil
	e.sess.mu.Unlock()
	if subject == _EMPTY_ || durable == _EMPTY_ || hooked {
		t.Fatalf("fixture: subject=%q durable=%q scan hooked=%v", subject, durable, hooked)
	}
	return testPubRelIndexEnv{testInflightEnv: e, subject: subject, durable: durable}
}

// terminal is a terminal slot for one exchange whose source is (testPubRelIndexSrcDur, sseq).
func (e testPubRelIndexEnv) terminal(pi uint16, sseq uint64) *mqttInflightRecord {
	return &mqttInflightRecord{
		PI: pi, QoS: 2, Nonce: mqttNewInflightNonce(), State: mqttInflightPubRelTerminal,
		Dur: testPubRelIndexSrcDur, Seq: sseq, PubRelDurable: e.durable,
	}
}

// store writes a PUBREL record for slot's exchange, source sequence sseq and affine claim, and
// returns its stream sequence.
func (e testPubRelIndexEnv) store(t *testing.T, slot *mqttInflightRecord, sseq uint64, claim string) uint64 {
	t.Helper()
	cp := _EMPTY_
	if claim != _EMPTY_ {
		cp = "copy"
	}
	msg, hdr := mqttNewCorrelatedPubRel(slot.PI, slot.Nonce, testPubRelIndexSrcDur, sseq, _EMPTY_, claim, cp)
	if msg == nil {
		t.Fatal("building the PUBREL record")
	}
	return e.storeRaw(t, hdr, msg)
}

func (e testPubRelIndexEnv) storeRaw(t *testing.T, hdr int, msg []byte) uint64 {
	t.Helper()
	resp, err := e.asm.jsa.storeMsg(e.subject, hdr, msg)
	if err != nil || resp == nil || resp.Error != nil {
		t.Fatalf("storing a PUBREL record: resp=%+v err=%v", resp, err)
	}
	if smsg, lerr := e.asm.jsa.loadMsg(mqttOutStreamName, resp.Sequence); lerr != nil || smsg == nil {
		t.Fatalf("the stored PUBREL record at %d is not retained: %v", resp.Sequence, lerr)
	}
	return resp.Sequence
}

// storeMalformed writes a record naming slot's exchange whose correlation is incomplete (a
// source durable without a source sequence), a shape this broker does not write.
func (e testPubRelIndexEnv) storeMalformed(t *testing.T, slot *mqttInflightRecord) uint64 {
	t.Helper()
	hdr := hdrLine +
		fmt.Sprintf("%s:%d%s", mqttNatsPubRelHeader, slot.PI, _CRLF_) +
		mqttPubRelOwnerHeader + ":" + slot.Nonce + _CRLF_ +
		mqttPubRelSrcDurHeader + ":" + testPubRelIndexSrcDur + _CRLF_ + _CRLF_
	if shape, err := mqttDecodeStoredPubRel([]byte(hdr)); err == nil ||
		shape.owner.State != mqttPubRelOwnerValid || shape.pi != slot.PI {
		t.Fatalf("fixture: the malformed record must decode refused with a valid owner: %+v err=%v", shape, err)
	}
	return e.storeRaw(t, len(hdr), []byte(hdr))
}

func (e testPubRelIndexEnv) present(t *testing.T, seq uint64) bool {
	t.Helper()
	smsg, err := e.asm.jsa.loadMsg(mqttOutStreamName, seq)
	if err != nil {
		if isErrorOtherThan(err, JSNoMessageFoundErr) {
			t.Fatalf("reading %d: %v", seq, err)
		}
		return false
	}
	return smsg != nil
}

func (e testPubRelIndexEnv) index(t *testing.T) *mqttPubRelIndex {
	t.Helper()
	e.sess.mu.Lock()
	idx := e.sess.pubRelIndex
	e.sess.mu.Unlock()
	if idx == nil || idx.subject != e.subject {
		t.Fatalf("terminal disposal did not enumerate through the session's index: %+v", idx)
	}
	return idx
}

func (idx *mqttPubRelIndex) holds(seq uint64) bool {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	_, ok := idx.recs[seq]
	return ok
}

func (e testPubRelIndexEnv) dispose(slot *mqttInflightRecord) bool {
	return e.sess.disposeTerminalPubRelRecords(e.c, slot)
}

// A record stored after the index last walked is read by the next disposal's walk, after a
// populated walk and after an empty one alike.
func TestPubRelIndexWalksTheSuffixOnEveryDisposal(t *testing.T) {
	e := testNewPubRelIndexEnv(t, "pubrel-index-suffix")
	a := e.terminal(1, 10)
	aSeq := e.store(t, a, 10, _EMPTY_)
	if !e.dispose(a) || e.present(t, aSeq) {
		t.Fatal("the first disposal must delete its exchange's record")
	}
	idx := e.index(t)

	for round, b := range []*mqttInflightRecord{e.terminal(2, 20), e.terminal(3, 30)} {
		canon := e.store(t, b, b.Seq, _EMPTY_)
		dup := e.store(t, b, b.Seq, _EMPTY_) // a peer's same-exchange duplicate
		if !e.dispose(b) {
			t.Fatalf("round %d: disposal refused", round)
		}
		if e.present(t, canon) || e.present(t, dup) {
			t.Fatalf("round %d: a record stored after the last walk survived disposal (canon %v, dup %v)",
				round, e.present(t, canon), e.present(t, dup))
		}
		if e.index(t) != idx {
			t.Fatalf("round %d: the index was rebuilt instead of walked from its cursor", round)
		}
		// An empty suffix next: dispose an exchange with no records.
		if !e.dispose(e.terminal(100+uint16(round), 999)) {
			t.Fatalf("round %d: disposing an exchange with no records refused", round)
		}
	}
}

// A walk that fails after a real prefix retains the slot and deletes nothing; the retry resumes
// at the first unread sequence and only then disposes.
func TestPubRelIndexIncompleteWalkResumesAtTheFirstUnreadRecord(t *testing.T) {
	e := testNewPubRelIndexEnv(t, "pubrel-index-partial")
	slot := e.terminal(5, 50)
	other := e.terminal(6, 60)
	first := e.store(t, other, 60, _EMPTY_)
	second := e.store(t, slot, 50, _EMPTY_)

	var failAt atomic.Uint64
	failAt.Store(second)
	var asked []uint64
	restore := setMQTTTestLoadNextMsgHook(func(stream, subject string, seq uint64) error {
		if stream != mqttOutStreamName || subject != e.subject {
			return nil
		}
		asked = append(asked, seq)
		if f := failAt.Load(); f != 0 && seq == f {
			return errors.New("test: the suffix read failed")
		}
		return nil
	})
	defer restore()

	if e.dispose(slot) {
		t.Fatal("disposal over an incomplete walk reported success")
	}
	if !e.present(t, second) || !e.present(t, first) {
		t.Fatal("a record was deleted before the walk completed")
	}
	idx := e.index(t)
	if !idx.holds(first) || idx.holds(second) {
		t.Fatalf("the committed prefix must hold exactly the record read: first=%v second=%v",
			idx.holds(first), idx.holds(second))
	}

	failAt.Store(0)
	asked = nil
	if !e.dispose(slot) {
		t.Fatal("the retry over a complete walk refused")
	}
	if len(asked) == 0 || asked[0] != second {
		t.Fatalf("the retry's walk must start at the first unread sequence %d, asked %v", second, asked)
	}
	if e.present(t, second) {
		t.Fatal("the retry did not delete the record the failed walk had not read")
	}
	if !e.present(t, first) {
		t.Fatal("another exchange's record was deleted")
	}
}

// An ordinary candidate removed since the index read it: its one delete attempt fails, the read
// that follows proves it gone, and it is forgotten without retaining the slot. When neither the
// delete nor the read succeeds, the slot is retained.
func TestPubRelIndexProvesAFailedDeleteAbsentBeforeForgetting(t *testing.T) {
	e := testNewPubRelIndexEnv(t, "pubrel-index-presence")
	slot := e.terminal(7, 70)
	gone := e.store(t, slot, 70, _EMPTY_)
	e.dispose(e.terminal(8, 80)) // index the record
	idx := e.index(t)
	if !idx.holds(gone) {
		t.Fatal("fixture: the record must be indexed")
	}
	if err := e.asm.jsa.deleteMsg(mqttOutStreamName, gone, true); err != nil {
		t.Fatalf("removing the record behind the index: %v", err)
	}
	var deletes, reads atomic.Int32
	restoreDel := setMQTTTestDeleteMsgHook(func(stream string, seq uint64) error {
		if seq == gone {
			deletes.Add(1)
		}
		return nil
	})
	restoreRead := setMQTTTestLoadMsgHook(func(stream string, seq uint64) error {
		if seq == gone {
			reads.Add(1)
		}
		return nil
	})
	if !e.dispose(slot) {
		t.Fatal("a removed candidate must not retain the slot")
	}
	restoreDel()
	restoreRead()
	if deletes.Load() != 1 || reads.Load() != 1 {
		t.Fatalf("a removed ordinary candidate costs one failed delete and one read, got %d and %d",
			deletes.Load(), reads.Load())
	}
	if idx.holds(gone) {
		t.Fatal("a candidate proven absent must be pruned")
	}

	held := e.terminal(9, 90)
	kept := e.store(t, held, 90, _EMPTY_)
	restoreDel = setMQTTTestDeleteMsgHook(func(stream string, seq uint64) error {
		if seq == kept {
			return errors.New("test: the delete failed")
		}
		return nil
	})
	defer restoreDel()
	restoreRead = setMQTTTestLoadMsgHook(func(stream string, seq uint64) error {
		if stream == mqttOutStreamName && seq == kept {
			return errors.New("test: the point read failed")
		}
		return nil
	})
	defer restoreRead()
	if e.dispose(held) {
		t.Fatal("a candidate neither deleted nor read must retain the slot")
	}
	restoreDel()
	restoreRead()
	if !e.present(t, kept) || !idx.holds(kept) {
		t.Fatal("a candidate neither deleted nor read must stay in the store and the index")
	}
}

// An ordinary candidate still stored whose delete fails retains the slot and stays indexed: the
// read after the failure finds it standing.
func TestPubRelIndexKeepsAStandingRecordWhoseDeleteFailed(t *testing.T) {
	e := testNewPubRelIndexEnv(t, "pubrel-index-standing")
	slot := e.terminal(13, 130)
	seq := e.store(t, slot, 130, _EMPTY_)
	restore := setMQTTTestDeleteMsgHook(func(stream string, s uint64) error {
		if s == seq {
			return errors.New("test: the delete failed")
		}
		return nil
	})
	defer restore()
	if e.dispose(slot) {
		t.Fatal("a standing record whose delete failed must retain the slot")
	}
	if !e.present(t, seq) || !e.index(t).holds(seq) {
		t.Fatal("a standing record whose delete failed must stay stored and indexed")
	}
}

// One exchange outstanding: a disposal costs what a fresh walk does, two suffix reads and one
// delete, with no point read.
func TestPubRelIndexDisposalAtOneOutstandingMatchesAFreshWalk(t *testing.T) {
	e := testNewPubRelIndexEnv(t, "pubrel-index-one")
	var next, reads, deletes atomic.Int32
	r1 := setMQTTTestLoadNextMsgHook(func(stream, subject string, _ uint64) error {
		if subject == e.subject {
			next.Add(1)
		}
		return nil
	})
	defer r1()
	r2 := setMQTTTestLoadMsgHook(func(string, uint64) error { reads.Add(1); return nil })
	defer r2()
	r3 := setMQTTTestDeleteMsgHook(func(string, uint64) error { deletes.Add(1); return nil })
	defer r3()
	for i := 0; i < 5; i++ {
		s := e.terminal(uint16(60+i), uint64(600+i))
		e.store(t, s, s.Seq, _EMPTY_)
		next.Store(0)
		reads.Store(0)
		deletes.Store(0)
		if !e.dispose(s) {
			t.Fatalf("disposal %d refused", i)
		}
		if next.Load() != 2 || reads.Load() != 0 || deletes.Load() != 1 {
			t.Fatalf("disposal %d: %d suffix reads, %d point reads, %d deletes; want 2, 0, 1",
				i, next.Load(), reads.Load(), deletes.Load())
		}
	}
}

// An affine candidate is proven present before its proof is discharged and before it is deleted:
// a stored one goes read, discharge, delete, in that order; an unreadable one, and one the read
// finds gone, is neither discharged nor deleted.
func TestPubRelIndexReadsAnAffineCandidateFirst(t *testing.T) {
	claim := mqttQ2AffClaimSubject(mqttSharedConsumerDurablePrefix+"0123456789abcdef_"+mqttSharedIncToken(1), 42)
	copySubj := mqttQ2AffCopySubject("abcd1234", testQ2AffFixtureNonce,
		strings.Repeat("a", mqttQ2AffClaimHashLen), testQ2AffFixtureNonce)
	for _, tc := range []struct {
		name string
		read func(seq uint64) error // the point read's injected outcome
		gone bool                   // remove the record behind the index first
		want []string
		ok   bool
	}{
		{"stored", func(uint64) error { return nil }, false, []string{"read", "discharge", "delete"}, true},
		{"unreadable", func(uint64) error { return errors.New("test: the point read failed") }, false,
			[]string{"read"}, false},
		{"gone", func(uint64) error { return nil }, true, []string{"read"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewPubRelIndexEnv(t, "pubrel-index-affine")
			slot := e.terminal(14, 140)
			slot.Q2AffClaim, slot.Q2AffCopy = claim, copySubj
			msg, hdr := mqttNewCorrelatedPubRel(slot.PI, slot.Nonce, testPubRelIndexSrcDur, 140, _EMPTY_,
				claim, copySubj)
			if ref := mqttParsePubRelAffineRef(msg[:hdr]); !ref.valid() {
				t.Fatalf("fixture: the affine reference must decode valid: %+v", ref)
			}
			seq := e.storeRaw(t, hdr, msg)
			e.dispose(e.terminal(15, 150)) // index the record
			if tc.gone {
				if err := e.asm.jsa.deleteMsg(mqttOutStreamName, seq, true); err != nil {
					t.Fatalf("removing the record behind the index: %v", err)
				}
			}
			var order []string
			var mu sync.Mutex
			note := func(s string) { mu.Lock(); order = append(order, s); mu.Unlock() }
			e.asm.mu.Lock()
			e.asm.testQ2AffClaimLoad = func(subject string) (*mqttQ2AffClaim, uint64, error) {
				if subject == claim {
					note("discharge")
				}
				return nil, 0, nil // no assignment stands: nothing is owed
			}
			e.asm.mu.Unlock()
			defer func() { e.asm.mu.Lock(); e.asm.testQ2AffClaimLoad = nil; e.asm.mu.Unlock() }()
			r1 := setMQTTTestLoadMsgHook(func(_ string, s uint64) error {
				if s == seq {
					note("read")
					return tc.read(s)
				}
				return nil
			})
			defer r1()
			r2 := setMQTTTestDeleteMsgHook(func(_ string, s uint64) error {
				if s == seq {
					note("delete")
				}
				return nil
			})
			defer r2()
			if got := e.dispose(slot); got != tc.ok {
				t.Fatalf("disposal returned %v, want %v", got, tc.ok)
			}
			r1()
			r2()
			mu.Lock()
			got := strings.Join(order, ",")
			mu.Unlock()
			if got != strings.Join(tc.want, ",") {
				t.Fatalf("affine candidate order %q, want %q", got, strings.Join(tc.want, ","))
			}
			if !tc.ok && (!e.present(t, seq) || !e.index(t).holds(seq)) {
				t.Fatal("a retained affine candidate must stay stored and indexed")
			}
		})
	}
}

// A present record of this exchange that disposal cannot interpret retains the slot on every
// attempt and stays indexed; once it is gone the retry succeeds.
func TestPubRelIndexKeepsARefusedRecordAsABarrier(t *testing.T) {
	for _, tc := range []struct {
		name  string
		store func(e testPubRelIndexEnv, t *testing.T, slot *mqttInflightRecord) uint64
	}{
		{"malformed", func(e testPubRelIndexEnv, t *testing.T, s *mqttInflightRecord) uint64 {
			return e.storeMalformed(t, s)
		}},
		{"source mismatch", func(e testPubRelIndexEnv, t *testing.T, s *mqttInflightRecord) uint64 {
			return e.store(t, s, s.Seq+1, _EMPTY_)
		}},
		{"affine mismatch", func(e testPubRelIndexEnv, t *testing.T, s *mqttInflightRecord) uint64 {
			return e.store(t, s, s.Seq, "claim")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewPubRelIndexEnv(t, "pubrel-index-barrier")
			slot := e.terminal(11, 110)
			bad := tc.store(e, t, slot)
			for attempt := 1; attempt <= 2; attempt++ {
				if e.dispose(slot) {
					t.Fatalf("attempt %d: disposal succeeded past a refused record", attempt)
				}
				if !e.present(t, bad) || !e.index(t).holds(bad) {
					t.Fatalf("attempt %d: the refused record must stay stored and indexed", attempt)
				}
			}
			idx := e.index(t)
			if err := e.asm.jsa.deleteMsg(mqttOutStreamName, bad, true); err != nil {
				t.Fatalf("removing the refused record: %v", err)
			}
			if !e.dispose(slot) {
				t.Fatal("disposal must succeed once the refused record is gone")
			}
			if e.index(t) != idx {
				t.Fatal("the index must not have been rebuilt")
			}
		})
	}
}

// Only a confirmed delete (or a read proving absence) forgets a record: a failed delete keeps
// it, and an acknowledgement is no proof of removal.
func TestPubRelIndexPrunesOnlyOnProof(t *testing.T) {
	e := testNewPubRelIndexEnv(t, "pubrel-index-prune")
	slot := e.terminal(12, 120)
	seq := e.store(t, slot, 120, _EMPTY_)
	restore := setMQTTTestDeleteMsgHook(func(stream string, s uint64) error {
		if s == seq {
			return errors.New("test: the delete failed")
		}
		return nil
	})
	if e.dispose(slot) {
		t.Fatal("a failed delete must retain the slot")
	}
	restore()
	idx := e.index(t)
	if !e.present(t, seq) || !idx.holds(seq) {
		t.Fatal("a record whose delete failed must stay stored and indexed")
	}
	// The acknowledgement path: sending an ack removes nothing from the index.
	e.sess.sendPubCompAck(testInflightAckSubject(e.durable, seq, 1), false)
	if !idx.holds(seq) {
		t.Fatal("an acknowledgement must not prune the index")
	}
	if !e.dispose(slot) || e.present(t, seq) || idx.holds(seq) {
		t.Fatal("the retry must delete the record and then forget it")
	}
}

// An operation on a replaced index never touches its replacement, and an overflow rebuilds the
// index (records and cursor together) while still disposing completely.
func TestPubRelIndexReplacementAndOverflow(t *testing.T) {
	e := testNewPubRelIndexEnv(t, "pubrel-index-fence")
	old := e.sess.pubRelIndexFor(e.subject)
	e.sess.mu.Lock()
	e.sess.deriveGenerationLocked(e.sess.gen) // the generation's names are re-adopted
	e.sess.mu.Unlock()
	fresh := e.sess.pubRelIndexFor(e.subject)
	if fresh == old {
		t.Fatal("adopting a generation must drop the index")
	}
	e.sess.detachPubRelIndex(old)
	if e.index(t) != fresh {
		t.Fatal("detaching a replaced index cleared its replacement")
	}

	prev := mqttPubRelIndexCap
	mqttPubRelIndexCap = 4
	defer func() { mqttPubRelIndexCap = prev }()
	var seqs []uint64
	for i := uint16(0); i < 6; i++ {
		seqs = append(seqs, e.store(t, e.terminal(20+i, uint64(200+i)), uint64(200+i), _EMPTY_))
	}
	slot := e.terminal(30, 300)
	mine := e.store(t, slot, 300, _EMPTY_)
	if !e.dispose(slot) {
		t.Fatal("disposal past the cap must still complete")
	}
	if e.present(t, mine) {
		t.Fatal("disposal past the cap must delete its exchange's record")
	}
	e.sess.mu.Lock()
	after := e.sess.pubRelIndex
	e.sess.mu.Unlock()
	if after == fresh {
		t.Fatal("an overflowing index must be dropped")
	}
	for _, s := range seqs {
		if !e.present(t, s) {
			t.Fatalf("another exchange's record %d was deleted", s)
		}
	}
	// The next disposal rebuilds from sequence 1 and sees the oldest record again.
	mqttPubRelIndexCap = prev
	e.dispose(e.terminal(40, 400))
	if !e.index(t).holds(seqs[0]) {
		t.Fatal("the rebuilt index must have walked from sequence 1")
	}
}

// Disposing N exchanges in order costs O(N) suffix reads, not a walk of every stored record per
// disposal.
func TestPubRelIndexDisposalCostIsLinear(t *testing.T) {
	e := testNewPubRelIndexEnv(t, "pubrel-index-cost")
	const n = 40
	slots := make([]*mqttInflightRecord, n)
	for i := range slots {
		slots[i] = e.terminal(uint16(50+i), uint64(500+i))
		e.store(t, slots[i], slots[i].Seq, _EMPTY_)
	}
	var reads atomic.Int64
	restore := setMQTTTestLoadNextMsgHook(func(stream, subject string, _ uint64) error {
		if stream == mqttOutStreamName && subject == e.subject {
			reads.Add(1)
		}
		return nil
	})
	defer restore()
	for i, s := range slots {
		if !e.dispose(s) {
			t.Fatalf("disposal %d refused", i)
		}
	}
	// One walk of n records plus one end-of-suffix read per disposal.
	if got, limit := reads.Load(), int64(2*n+2); got > limit {
		t.Fatalf("%d disposals made %d suffix reads, want at most %d", n, got, limit)
	}
}

// Past the cap the disposal walks afresh, and there too a record whose delete fails retains the
// slot.
func TestPubRelIndexOverflowWalkKeepsARecordWhoseDeleteFailed(t *testing.T) {
	e := testNewPubRelIndexEnv(t, "pubrel-index-overflow-delete")
	prev := mqttPubRelIndexCap
	mqttPubRelIndexCap = 1
	defer func() { mqttPubRelIndexCap = prev }()
	e.store(t, e.terminal(70, 700), 700, _EMPTY_)
	slot := e.terminal(71, 710)
	seq := e.store(t, slot, 710, _EMPTY_)
	restore := setMQTTTestDeleteMsgHook(func(_ string, s uint64) error {
		if s == seq {
			return errors.New("test: the delete failed")
		}
		return nil
	})
	defer restore()
	if e.dispose(slot) {
		t.Fatal("a record whose delete failed past the cap must retain the slot")
	}
	restore()
	if !e.present(t, seq) {
		t.Fatal("the record whose delete failed must stay stored")
	}
}
