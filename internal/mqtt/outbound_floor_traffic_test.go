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
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// THE FLOOR UNDER TRAFFIC THAT DOES NOT PAUSE (issue #319): its batch carries no authority and is
// arbitrated by the ledger, its reads are pipelined and the ledger read last, and its runs are paced
// by the endings that could make an advance pay.

// testFloorHistory admits, ends and resolves n obligations: n reclaimable positions.
func testFloorHistory(t *testing.T, e *testOutboundEnv, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		testEndAndResolve(t, e, testFloorAdmit(t, e, uint16(100+i)))
	}
}

// testFloorEndedUnresolved ends an admitted obligation and clears its slot, leaving its duty Pending.
func testFloorEndedUnresolved(t *testing.T, e *testOutboundEnv, nonce string) {
	t.Helper()
	if _, err := testAdvanceLive(t, &e.asm.jsa, e.id, e.epoch, testGen, nonce, mqttExchangeTerminal); err != nil {
		t.Fatalf("ending %q: %v", nonce, err)
	}
	testDropTerminalRegister(t, e, nonce)
}

// testComposeFloor composes one advance over the whole inventory.
func testComposeFloor(t *testing.T, e *testOutboundEnv) *mqttFloorAdvance {
	t.Helper()
	led, _ := testFloorLedger(t, e)
	f, err := e.asm.jsa.composeFloorBatch(e.id, e.epoch, testGen, led.Hi+1)
	if err != nil || f == nil || len(f.Positions) == 0 {
		t.Fatalf("composing a floor batch over %+v: %+v (%v)", led, f, err)
	}
	return f
}

// testAtFloorPresend runs act once, after every boundary read of the next floor advance and before
// its batch is sent, and counts the floor batches that reached that point.
func testAtFloorPresend(t *testing.T, jsa *mqttJSA, act func()) *atomic.Int32 {
	t.Helper()
	var sent atomic.Int32
	hook := func(tr *mqttAuthorityTransition) {
		if tr.Attempt.Kind == mqttTransitionAdvanceFloor && sent.Add(1) == 1 && act != nil {
			act()
		}
	}
	jsa.testTransitionPresend.Store(&hook)
	t.Cleanup(func() { jsa.testTransitionPresend.Store(nil) })
	return &sent
}

// testBeforeLedgerReread runs act once between a floor batch's reads and its second ledger read.
func testBeforeLedgerReread(t *testing.T, id string, act func()) {
	t.Helper()
	var ran atomic.Bool
	mqttTestFloorLedgerRereadHook.Set(func(got string) {
		if got == id && ran.CompareAndSwap(false, true) {
			act()
		}
	})
	t.Cleanup(func() {
		mqttTestFloorLedgerRereadHook.Set(nil)
		if !ran.Load() {
			t.Error("fixture: the floor never read its ledger again")
		}
	})
}

// testIsServerCASRefusal reports the store's own refusal of an expectation, not the boundary's.
func testIsServerCASRefusal(err error) bool {
	var ae *ApiError
	return errors.As(err, &ae) && isQoS2CASRejection(ae) && !errors.Is(err, errMQTTStaleExpectation)
}

// testSealFloorLedger seals the generation's ledger in place, as its closing batch does.
func testSealFloorLedger(t *testing.T, e *testOutboundEnv) {
	t.Helper()
	led, seq := testFloorLedger(t, e)
	next := *led
	next.State, next.SealedHi = mqttGenLedgerSealed, led.Hi
	b, _ := json.Marshal(&next)
	msg, hdr := mqttFrameBatchWrite(seq, b, _EMPTY_, 0, false)
	if _, err := e.asm.jsa.storeMsg(mqttGenLedgerSubject(getHash(e.id), testGen), hdr, msg); err != nil {
		t.Fatalf("sealing the ledger: %v", err)
	}
}

func testDutyAt(t *testing.T, e *testOutboundEnv, ord uint64) (*mqttDutyEntry, uint64) {
	t.Helper()
	d, seq, err := e.asm.jsa.loadDutyEntryAt(e.id, e.epoch, testGen, ord)
	if err != nil {
		t.Fatalf("reading duty %d: %v", ord, err)
	}
	return d, seq
}

// THE AUTHORITY IS NOT PART OF AN ADVANCE: one that moves after the advance's last read, as every
// admission of continuous traffic moves it, neither defeats the advance nor is written by it.
//
// Mutation: the advance carries the authority again -> the store refuses it.
func TestAFloorAdvanceLandsAcrossAnAuthorityWrite(t *testing.T) {
	e, done := testFloorEnv(t, "floor-across-authority")
	defer done()
	jsa := &e.asm.jsa
	testFloorHistory(t, e, 3)
	f := testComposeFloor(t, e)
	var moved *mqttOutboundAuthority
	var movedSeq uint64
	testAtFloorPresend(t, jsa, func() {
		testRewriteOutboundAuthority(t, e, func(*mqttOutboundAuthority) {})
		al := jsa.loadOutboundAuthority(e.id, e.epoch)
		moved, movedSeq = al.rec, al.seq
	})
	if err := jsa.opAdvanceFloor(f, mqttNewInflightNonce()); err != nil {
		t.Fatalf("an authority write defeated a floor advance: %v", err)
	}
	if moved == nil {
		t.Fatal("fixture: the authority was not moved before the batch was sent")
	}
	if led, _ := testFloorLedger(t, e); led.Lo != f.Ledger.Lo+uint64(len(f.Positions)) {
		t.Fatalf("the floor stands at %d, want %d", led.Lo, f.Ledger.Lo+uint64(len(f.Positions)))
	}
	al := jsa.loadOutboundAuthority(e.id, e.epoch)
	if al.seq != movedSeq || al.rec.Rev != moved.Rev || al.rec.Txn != moved.Txn {
		t.Fatalf("the advance wrote the authority: %+v at %d, want %+v at %d", al.rec, al.seq, moved, movedSeq)
	}
}

// ONE SHAPE: an advance-floor that carries a complete, otherwise valid authority is refused by its
// kind, so no route can bring the contention back.
//
// Mutation: the kind rule's refusal dropped -> the batch lands.
func TestAnAdvanceFloorCarryingAnAuthorityIsRefused(t *testing.T) {
	e, done := testFloorEnv(t, "floor-no-authority")
	defer done()
	jsa := &e.asm.jsa
	testFloorHistory(t, e, 1)
	members, err := mqttComposeFloorMembers(testComposeFloor(t, e))
	if err != nil {
		t.Fatalf("composing: %v", err)
	}
	auth, authSeq, err := jsa.requireAuthority(e.id, e.epoch)
	if err != nil || auth == nil {
		t.Fatalf("no authority: %v", err)
	}
	txn := mqttNewInflightNonce()
	tr := &mqttAuthorityTransition{
		Attempt: &mqttTransitionAttempt{
			ID: e.id, Epoch: e.epoch, Txn: txn, Scope: auth.Gen, Op: "op-" + txn,
			Kind: mqttTransitionAdvanceFloor, PrevTxn: auth.OwnerTxn, Rev: auth.Rev + 1,
			Gen: auth.Gen, Tenure: auth.Tenure, OwnerTxn: auth.OwnerTxn,
		},
		Prev: auth, PrevSeq: authSeq,
		Auth: &mqttOutboundAuthority{
			ID: auth.ID, Epoch: auth.Epoch, Gen: auth.Gen, Tenure: auth.Tenure,
			State: auth.State, Rev: auth.Rev + 1, Txn: txn, OwnerTxn: auth.OwnerTxn,
			Life: mqttLifeOf(auth),
		},
		Extra: members,
	}
	if err := mqttCheckAdvanceFloorKind(tr); err == nil {
		t.Fatal("the kind rule accepted an advance-floor carrying an authority")
	}
	if _, err := jsa.commitAuthorityTransition(tr); err == nil || !strings.Contains(err.Error(), "carries an authority") {
		t.Fatalf("an advance-floor carrying an authority was not refused as one: %v", err)
	}
	if led, _ := testFloorLedger(t, e); led.Lo != 1 {
		t.Fatalf("the refused batch moved the floor to %d", led.Lo)
	}
}

// THE LEDGER IS THE FENCE. A batch composed against a ledger that was since sealed, moved by a peer
// or purged with its generation writes nothing, whether the change lands before the boundary's reads
// (refused as stale) or after them (refused by the store), and from a sealed ledger with nothing
// below its floor no batch can be composed.
//
// Mutations: the boundary's ledger comparison dropped -> no stale refusal; the ledger member sent
// without its expectation -> the late batch lands.
func TestNoFloorAdvanceLandsPastItsLedger(t *testing.T) {
	// An advance that carries one outstanding obligation, so it also has a create-only member.
	compose := func(t *testing.T, e *testOutboundEnv) *mqttFloorAdvance {
		testFloorAdmit(t, e, 1)
		testFloorHistory(t, e, 2)
		return testComposeFloor(t, e)
	}
	nothingWritten := func(t *testing.T, e *testOutboundEnv, f *mqttFloorAdvance) {
		t.Helper()
		if d, _ := testDutyAt(t, e, f.Ledger.Hi+1); d != nil {
			t.Fatalf("the refused advance created a representative: %+v", d)
		}
		if d, seq := testDutyAt(t, e, f.Positions[0].Ord); d == nil || seq != f.Positions[0].Seq {
			t.Fatalf("the refused advance rewrote position %d: %+v at %d", f.Positions[0].Ord, d, seq)
		}
	}
	t.Run("sealed-before-the-boundary", func(t *testing.T) {
		e, done := testFloorEnv(t, "floor-fence-seal")
		defer done()
		f := compose(t, e)
		testSealFloorLedger(t, e)
		if err := e.asm.jsa.opAdvanceFloor(f, mqttNewInflightNonce()); !errors.Is(err, errMQTTStaleExpectation) {
			t.Fatalf("an advance composed before the seal: %v, want a stale expectation", err)
		}
		nothingWritten(t, e, f)
	})
	t.Run("sealed-after-the-boundary", func(t *testing.T) {
		e, done := testFloorEnv(t, "floor-fence-seal-late")
		defer done()
		f := compose(t, e)
		testAtFloorPresend(t, &e.asm.jsa, func() { testSealFloorLedger(t, e) })
		if err := e.asm.jsa.opAdvanceFloor(f, mqttNewInflightNonce()); !testIsServerCASRefusal(err) {
			t.Fatalf("an advance sent after the seal: %v, want the store's refusal", err)
		}
		nothingWritten(t, e, f)
	})
	t.Run("purged-after-the-boundary", func(t *testing.T) {
		e, done := testFloorEnv(t, "floor-fence-purge")
		defer done()
		f := compose(t, e)
		subj := mqttGenLedgerSubject(getHash(e.id), testGen)
		testAtFloorPresend(t, &e.asm.jsa, func() {
			if err := e.asm.jsa.purgeStream(mqttSessStreamName, subj, 0, false); err != nil {
				t.Fatalf("purging the ledger: %v", err)
			}
		})
		if err := e.asm.jsa.opAdvanceFloor(f, mqttNewInflightNonce()); !testIsServerCASRefusal(err) {
			t.Fatalf("an advance sent after the purge: %v, want the store's refusal", err)
		}
		nothingWritten(t, e, f)
		if led, _, err := e.asm.jsa.loadGenLedger(e.id, e.epoch, testGen); err != nil || led != nil {
			t.Fatalf("the late advance brought the ledger back: %+v (%v)", led, err)
		}
	})
	t.Run("watermark", func(t *testing.T) {
		e, done := testFloorEnv(t, "floor-fence-watermark")
		defer done()
		jsa := &e.asm.jsa
		testFloorHistory(t, e, 3)
		if err := jsa.opAdvanceFloor(testComposeFloor(t, e), mqttNewInflightNonce()); err != nil {
			t.Fatalf("advancing: %v", err)
		}
		testSealFloorLedger(t, e)
		// The deletes are done and their watermark is not recorded.
		if _, err := jsa.deleteRetiredPositionsStep(e.id, e.epoch, testGen, func() bool { return false }); !errors.Is(err, errMQTTForegroundRefused) {
			t.Fatalf("fixture: the watermark was not withheld: %v", err)
		}
		led, seq := testFloorLedger(t, e)
		if led.Del == led.Lo {
			t.Fatalf("fixture: the watermark is recorded: %+v", led)
		}
		late := &mqttFloorAdvance{ID: e.id, Epoch: e.epoch, Gen: testGen, Ledger: led, LedgerSeq: seq, DelTo: led.Lo}
		sent := testAtFloorPresend(t, jsa, func() {
			if _, err := jsa.deleteRetiredPositionsStep(e.id, e.epoch, testGen, nil); err != nil {
				t.Fatalf("the peer's watermark: %v", err)
			}
		})
		if err := jsa.opAdvanceFloor(late, mqttNewInflightNonce()); !testIsServerCASRefusal(err) {
			t.Fatalf("a watermark sent after a peer's: %v, want the store's refusal", err)
		}
		if err := jsa.opAdvanceFloor(late, mqttNewInflightNonce()); !errors.Is(err, errMQTTStaleExpectation) {
			t.Fatalf("a watermark behind a peer's: %v, want a stale expectation", err)
		}
		// SEALED WITH NOTHING BELOW THE FLOOR IS TERMINAL.
		led, seq = testFloorLedger(t, e)
		if led.State != mqttGenLedgerSealed || led.Del != led.Lo {
			t.Fatalf("fixture: the ledger is not terminal: %+v", led)
		}
		before := sent.Load()
		if more, err := jsa.deleteRetiredPositionsStep(e.id, e.epoch, testGen, nil); more || err != nil {
			t.Fatalf("a terminal ledger still owed deletion: more %v (%v)", more, err)
		}
		if f, err := jsa.composeFloorBatch(e.id, e.epoch, testGen, led.Hi+1); f != nil || err != nil {
			t.Fatalf("an advance was composed on a sealed ledger: %+v (%v)", f, err)
		}
		still := &mqttFloorAdvance{ID: e.id, Epoch: e.epoch, Gen: testGen, Ledger: led, LedgerSeq: seq, DelTo: led.Lo}
		if err := jsa.opAdvanceFloor(still, mqttNewInflightNonce()); err == nil || !strings.Contains(err.Error(), "neither the floor nor the watermark") {
			t.Fatalf("an advance moving nothing on a terminal ledger: %v", err)
		}
		if sent.Load() != before {
			t.Fatal("a batch was sent against a terminal ledger")
		}
	})
}

// THE BOUNDARY READS EVERY POSITION ITSELF. The composer's verdict is not evidence: a register put
// back under a position composed as reclaimable (raw corruption, no legal writer does it) is seen.
//
// Mutation: the boundary judges from the composer's responses -> the position is retired.
func TestTheFloorBoundaryReadsItsOwnPositions(t *testing.T) {
	e, done := testFloorEnv(t, "floor-boundary-reads")
	defer done()
	jsa := &e.asm.jsa
	nonce := testFloorAdmit(t, e, 7)
	if _, err := testAdvanceLive(t, jsa, e.id, e.epoch, testGen, nonce, mqttExchangeTerminal); err != nil {
		t.Fatalf("ending: %v", err)
	}
	subj := mqttInflightSubject(getHash(e.id), testGen, 7)
	reg, err := jsa.loadLastMsgFor(mqttSessStreamName, subj)
	if err != nil {
		t.Fatalf("reading the register: %v", err)
	}
	testDropTerminalRegister(t, e, nonce)
	testResolve(t, e, nonce)
	testFloorHistory(t, e, 2)
	f := testComposeFloor(t, e)
	if f.Positions[0].Class != mqttFloorReclaim {
		t.Fatalf("fixture: position 1 was composed as %v", f.Positions[0].Class)
	}
	testPrefetchStore(t, jsa, subj, reg.Data)
	if err := jsa.opAdvanceFloor(f, mqttNewInflightNonce()); err == nil || !strings.Contains(err.Error(), "not reclaimable") {
		t.Fatalf("a position whose register names its lineage was retired on the composer's word: %v", err)
	}
}

// A LOST REPLY IS A SINGLE READ, NEVER AN ABSENCE. For each kind of record that decides a position,
// the pipelined request's reply is dropped: with the single read answering the run is decided as if
// nothing had been lost, and with that read unanswered too the position is undecided and ends it.
//
// Mutations: a missing reply taken as an absence -> the register case reclaims a position its
// lineage still pins; no single read -> the answered cases stop short.
func TestALostFloorReplyIsReadSingly(t *testing.T) {
	e, done := testFloorEnv(t, "floor-lost-reply")
	defer done()
	jsa := &e.asm.jsa
	hash := getHash(e.id)
	// Three positions share one resource; the middle one's register still names its lineage.
	testPlantResource(t, e, "inc-copy", mqttResourceRetainedPayload)
	var nonces []string
	for pi := uint16(1); pi <= 3; pi++ {
		nonce := testFloorAdmit(t, e, pi)
		if _, err := testAdvanceLive(t, jsa, e.id, e.epoch, testGen, nonce, mqttExchangeTerminal); err != nil {
			t.Fatalf("ending %d: %v", pi, err)
		}
		if pi != 2 {
			testDropTerminalRegister(t, e, nonce)
		}
		testResolve(t, e, nonce)
		x, seq, err := jsa.loadOutboundExchange(e.id, e.epoch, testGen, nonce)
		if err != nil {
			t.Fatalf("reading exchange %d: %v", pi, err)
		}
		// The record of a stored delivery instead, which names its copy's owner.
		x.SharedAcq, x.PubQoS, x.RetainedOwner = nil, 0, "inc-copy"
		b, _ := json.Marshal(x)
		msg, hdr := mqttFrameBatchWrite(seq, b, _EMPTY_, 0, false)
		if _, err := jsa.storeMsg(mqttExchangeSubject(hash, testGen, nonce), hdr, msg); err != nil {
			t.Fatalf("naming the copy's owner on exchange %d: %v", pi, err)
		}
		nonces = append(nonces, nonce)
	}
	led, _ := testFloorLedger(t, e)
	// The run as its three readers (the scan, the composition, the boundary) decide it from a view.
	classes := func(view *mqttJSA) string {
		var out []string
		for ord := led.Lo; ord <= led.Hi; ord++ {
			d, _, err := view.loadDutyEntryAt(e.id, e.epoch, testGen, ord)
			if err != nil || d == nil {
				break
			}
			cls, _ := view.classifyFloorPosition(e.id, e.epoch, testGen, d)
			if cls == mqttFloorUndecided {
				break
			}
			out = append(out, fmt.Sprintf("%d:%v", ord, cls == mqttFloorReclaim))
		}
		return strings.Join(out, " ")
	}
	want := classes(jsa.withFloorPrefetch(e.id, e.epoch, testGen, led.Lo, led.Hi+1))
	if want != "1:true 2:false 3:true" {
		t.Fatalf("fixture: the run is decided as %q", want)
	}
	for _, tc := range []struct {
		name, subj, undecided string
	}{
		{"duty", mqttDutySubject(hash, testGen, 2), "1:true"},
		{"exchange", mqttExchangeSubject(hash, testGen, nonces[1]), "1:true"},
		{"register", mqttInflightSubject(hash, testGen, 2), "1:true"},
		{"shared-resource", mqttResourceSubject(hash, testGen, "inc-copy"), ""},
	} {
		for _, answered := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/single-read-%v", tc.name, answered), func(t *testing.T) {
				var lost atomic.Int32
				drop := func(subject string, body []byte) bool {
					var req JSApiMsgGetRequest
					if !strings.Contains(subject, ".MSG.GET.") || json.Unmarshal(body, &req) != nil || req.LastFor != tc.subj {
						return false
					}
					lost.Add(1)
					return true
				}
				jsa.testDropRequest.Store(&drop)
				short := *jsa
				short.deadline = time.Now().Add(300 * time.Millisecond)
				view := short.withFloorPrefetch(e.id, e.epoch, testGen, led.Lo, led.Hi+1)
				jsa.testDropRequest.Store(nil)
				if lost.Load() != 1 || view == &short {
					t.Fatalf("fixture: %d replies lost, view installed %v", lost.Load(), view != &short)
				}
				own := *view // the prefetch's deadline has passed; the single reads have none
				own.deadline = time.Time{}
				own.testDropRequest.Store(nil)
				exp := want
				if !answered {
					exp = tc.undecided
					fail := func(_, subject string) error {
						if subject == tc.subj {
							return errors.New("injected: the single read went unanswered")
						}
						return nil
					}
					mqttTestLoadLastMsgHookV.Store(&fail)
					defer mqttTestLoadLastMsgHookV.Store(nil)
				}
				if got := classes(&own); got != exp {
					t.Fatalf("the run was decided as %q, want %q", got, exp)
				}
			})
		}
	}
}

// THE LEDGER IS READ LAST, and only the ledger: what moved it between a batch's reads and that one
// is folded in, while a carried duty keeps the body and the sequence it was read at.
//
// Mutations: composed against the first ledger -> the admission case is stale; the entry's sequence
// refreshed with the ledger -> the continuation is overwritten; a sealed second reading composed ->
// the seal case yields an advance.
func TestTheFloorReadsItsLedgerLast(t *testing.T) {
	up := func(t *testing.T, cid string) (*testOutboundEnv, *mqttJSA) {
		e, done := testFloorEnv(t, cid)
		t.Cleanup(done)
		return e, &e.asm.jsa
	}
	t.Run("an-admission", func(t *testing.T) {
		e, jsa := up(t, "floor-last-admission")
		carried := testFloorAdmit(t, e, 1)
		testFloorHistory(t, e, 2)
		old, _ := testFloorLedger(t, e)
		var admitted string
		testBeforeLedgerReread(t, e.id, func() { admitted = testFloorAdmit(t, e, 50) })
		f := testComposeFloor(t, e)
		if err := jsa.opAdvanceFloor(f, mqttNewInflightNonce()); err != nil {
			t.Fatalf("an advance composed across an admission: %v", err)
		}
		if d, _ := testDutyAt(t, e, old.Hi+1); d == nil || d.Ref != admitted || d.State != mqttDutyPending || d.From != 0 {
			t.Fatalf("the admission's own position reads %+v", d)
		}
		if d, _ := testDutyAt(t, e, old.Hi+2); d == nil || d.Ref != carried || d.From != 1 {
			t.Fatalf("the carried duty's representative reads %+v", d)
		}
		if led, _ := testFloorLedger(t, e); led.Lo != old.Hi+1 || led.Hi != old.Hi+2 {
			t.Fatalf("the ledger reads %+v after an admission to %d", led, old.Hi+1)
		}
	})
	t.Run("a-seal", func(t *testing.T) {
		e, jsa := up(t, "floor-last-seal")
		testFloorHistory(t, e, 2)
		led, _ := testFloorLedger(t, e)
		testBeforeLedgerReread(t, e.id, func() { testSealFloorLedger(t, e) })
		if f, err := jsa.composeFloorBatch(e.id, e.epoch, testGen, led.Hi+1); f != nil || err != nil {
			t.Fatalf("an advance was composed across a seal: %+v (%v)", f, err)
		}
	})
	t.Run("a-peers-advance", func(t *testing.T) {
		e, jsa := up(t, "floor-last-peer")
		testFloorHistory(t, e, 3)
		led, _ := testFloorLedger(t, e)
		testBeforeLedgerReread(t, e.id, func() {
			if err := jsa.opAdvanceFloor(testComposeFloor(t, e), mqttNewInflightNonce()); err != nil {
				t.Fatalf("the peer's advance: %v", err)
			}
		})
		f, err := jsa.composeFloorBatch(e.id, e.epoch, testGen, led.Hi+1)
		if err != nil || f == nil || len(f.Positions) != 0 || f.Ledger.Lo == led.Lo {
			t.Fatalf("a floor that moved under the reads: %+v (%v)", f, err)
		}
	})
	t.Run("a-peers-watermark", func(t *testing.T) {
		e, jsa := up(t, "floor-last-mark")
		testFloorHistory(t, e, 3)
		if err := jsa.opAdvanceFloor(testComposeFloor(t, e), mqttNewInflightNonce()); err != nil {
			t.Fatalf("advancing: %v", err)
		}
		testFloorHistory(t, e, 3)
		// The peer's own step reads its ledger again too: the seam runs its act once.
		testBeforeLedgerReread(t, e.id, func() {
			if _, err := jsa.deleteRetiredPositionsStep(e.id, e.epoch, testGen, nil); err != nil {
				t.Fatalf("the peer's deletion: %v", err)
			}
		})
		if err := jsa.opAdvanceFloor(testComposeFloor(t, e), mqttNewInflightNonce()); err != nil {
			t.Fatalf("an advance composed across a peer's watermark: %v", err)
		}
		if led, _ := testFloorLedger(t, e); led.Del != 4 || led.Lo != 7 {
			t.Fatalf("the ledger reads %+v, want Lo 7 and the peer's watermark 4", led)
		}
	})
	t.Run("a-continuation", func(t *testing.T) {
		e, jsa := up(t, "floor-last-continuation")
		nonce := testFloorAdmit(t, e, 1)
		testFloorEndedUnresolved(t, e, nonce)
		testFloorHistory(t, e, 2)
		testBeforeLedgerReread(t, e.id, func() { testResolve(t, e, nonce) })
		f := testComposeFloor(t, e)
		if f.Positions[0].Class != mqttFloorRelocate {
			t.Fatalf("fixture: the pending duty was composed as %v", f.Positions[0].Class)
		}
		if err := jsa.opAdvanceFloor(f, mqttNewInflightNonce()); !errors.Is(err, errMQTTStaleExpectation) {
			t.Fatalf("a carried duty continued under the reads: %v, want a stale expectation", err)
		}
		if d, _ := testDutyAt(t, e, 1); d == nil || d.State != mqttDutyTerminal {
			t.Fatalf("the continuation was overwritten: %+v", d)
		}
	})
	for _, whole := range []bool{true, false} {
		t.Run(fmt.Sprintf("a-peers-watermark-under-the-deletes/whole-%v", whole), func(t *testing.T) {
			e, jsa := up(t, fmt.Sprintf("floor-last-deletes-%v", whole))
			testFloorHistory(t, e, 3)
			if err := jsa.opAdvanceFloor(testComposeFloor(t, e), mqttNewInflightNonce()); err != nil {
				t.Fatalf("advancing: %v", err)
			}
			limit, batches := uint64(1), int32(2)
			if whole {
				limit, batches = mqttFloorBatchPositions, 1
			}
			sent := testAtFloorPresend(t, jsa, nil)
			testBeforeLedgerReread(t, e.id, func() {
				if _, err := jsa.deleteRetiredPositionsUpTo(e.id, e.epoch, testGen, limit, nil); err != nil {
					t.Fatalf("the peer's deletion: %v", err)
				}
			})
			if more, err := jsa.deleteRetiredPositionsStep(e.id, e.epoch, testGen, nil); more || err != nil {
				t.Fatalf("the deletion step: more %v (%v)", more, err)
			}
			if led, _ := testFloorLedger(t, e); led.Del != led.Lo {
				t.Fatalf("the watermark reads %+v", led)
			}
			if n := sent.Load(); n != batches {
				t.Fatalf("%d watermark batches were sent, want %d", n, batches)
			}
		})
	}
}

// A CARRIED DUTY IS ORDERED BY ITS OWN ENTRY. A continuation that lands after the advance's last read
// leaves the ledger alone, so only the marker's expectation can defeat the advance, and it does:
// nothing of the batch lands. In the other order the continuation is the one refused.
//
// Mutation: the marker sent without its expectation -> the continued duty is overwritten.
func TestARelocationIsOrderedAgainstItsDutysContinuation(t *testing.T) {
	e, done := testFloorEnv(t, "floor-relocate-continue")
	defer done()
	jsa := &e.asm.jsa
	nonce := testFloorAdmit(t, e, 1)
	testFloorEndedUnresolved(t, e, nonce)
	testFloorHistory(t, e, 2)
	pending, _ := testDutyAt(t, e, 1)
	f := testComposeFloor(t, e)
	testAtFloorPresend(t, jsa, func() { testResolve(t, e, nonce) })
	if err := jsa.opAdvanceFloor(f, mqttNewInflightNonce()); !testIsServerCASRefusal(err) {
		t.Fatalf("an advance sent after its carried duty continued: %v, want the store's refusal", err)
	}
	if d, _ := testDutyAt(t, e, 1); d == nil || d.State != mqttDutyTerminal {
		t.Fatalf("the continued duty reads %+v", d)
	}
	if d, _ := testDutyAt(t, e, f.Ledger.Hi+1); d != nil {
		t.Fatalf("the refused advance created a representative: %+v", d)
	}
	if led, _ := testFloorLedger(t, e); led.Lo != 1 {
		t.Fatalf("the refused advance moved the floor to %d", led.Lo)
	}

	// THE RELOCATION FIRST: a second ended obligation, carried, then continued at its old position.
	second := testFloorAdmit(t, e, 2)
	testFloorEndedUnresolved(t, e, second)
	f = testComposeFloor(t, e)
	last := f.Positions[len(f.Positions)-1]
	if last.Entry.Ref != second || last.Class != mqttFloorRelocate {
		t.Fatalf("fixture: the second obligation was composed as %+v", last)
	}
	if err := jsa.opAdvanceFloor(f, mqttNewInflightNonce()); err != nil {
		t.Fatalf("relocating: %v", err)
	}
	root := &mqttRecoveryRoot{ID: e.id, Epoch: e.epoch, Gen: testGen}
	if err := jsa.opResolveDuty(root, mqttSweptDuty{Ord: last.Ord, Entry: last.Entry}, mqttNewInflightNonce()); err == nil {
		t.Fatal("a duty was continued at the position it was carried away from")
	}
	if d, _ := testDutyAt(t, e, last.Ord); d == nil || d.State != mqttDutyRelocated {
		t.Fatalf("the relocation marker reads %+v", d)
	}
	if d, _ := testDutyAt(t, e, f.Ledger.Hi+1); d == nil || d.State != pending.State || d.Ref != second {
		t.Fatalf("the representative reads %+v", d)
	}
}

// THE LEDGER'S OTHER WRITERS AND THE FLOOR ORDER EACH OTHER: an admission or a resource provision
// that lands after the advance's last read defeats it at the store, and the advance composed next
// lands with their positions standing.
//
// Mutation: the ledger member sent without its expectation -> the position they allocated is lost.
func TestAnAllocationDefeatsALateFloorAdvance(t *testing.T) {
	for _, tc := range []struct {
		name  string
		write func(t *testing.T, e *testOutboundEnv)
	}{
		{"admission", func(t *testing.T, e *testOutboundEnv) { testFloorAdmit(t, e, 40) }},
		{"provision", func(t *testing.T, e *testOutboundEnv) {
			auth, _, err := e.asm.jsa.requireAuthority(e.id, e.epoch)
			if err != nil {
				t.Fatalf("no authority: %v", err)
			}
			if _, err := e.asm.jsa.opProvisionResource(e.id, e.epoch, "txn-late", "op-late", auth.Gen, auth.Tenure,
				"inc-late", "$MQTT_late", mqttResourceSourceConsumer); err != nil {
				t.Fatalf("provisioning: %v", err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, done := testFloorEnv(t, "floor-late-"+tc.name)
			defer done()
			jsa := &e.asm.jsa
			testFloorHistory(t, e, 3)
			f := testComposeFloor(t, e)
			testAtFloorPresend(t, jsa, func() { tc.write(t, e) })
			if err := jsa.opAdvanceFloor(f, mqttNewInflightNonce()); !testIsServerCASRefusal(err) {
				t.Fatalf("an advance sent after an allocation: %v, want the store's refusal", err)
			}
			led, _ := testFloorLedger(t, e)
			if led.Lo != 1 || led.Hi <= f.Ledger.Hi {
				t.Fatalf("the ledger reads %+v after an allocation above %d", led, f.Ledger.Hi)
			}
			if err := jsa.opAdvanceFloor(testComposeFloor(t, e), mqttNewInflightNonce()); err != nil {
				t.Fatalf("the next advance: %v", err)
			}
			found := false
			if _, ok, err := jsa.findDutyInInventory(e.id, e.epoch, testGen, func(d *mqttDutyEntry) bool {
				return d.State == mqttDutyPending
			}); err == nil {
				found = ok
			}
			if !found {
				t.Fatal("the allocated position is not in the inventory after the next advance")
			}
		})
	}
}

// testFloorRig is one subscriber whose session's floor is held, so nothing advances it before the test
// lets it.
type testFloorRig struct {
	s     *Server
	sub   net.Conn
	subr  *mqttReader
	pub   net.Conn
	pubr  *mqttReader
	asm   *mqttAccountSessionManager
	sess  *mqttSession
	ended int // obligations endObligations planted
}

func testFloorRigUp(t *testing.T, cid string) *testFloorRig {
	t.Helper()
	o := testMQTTDefaultOptions()
	g := &testFloorRig{s: testMQTTRunServer(t, o)}
	t.Cleanup(func() { testMQTTShutdownServer(g.s) })
	g.sub, g.subr = testMQTTConnectFor(t, "$share/floor/bar", &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	t.Cleanup(func() { g.sub.Close() })
	testMQTTCheckConnAck(t, g.subr, mqttConnAckRCConnectionAccepted, false)
	g.asm = testMQTTGetAccountSessionManager(t, g.s, cid)
	g.asm.mu.RLock()
	g.sess = g.asm.sessions[cid]
	g.asm.mu.RUnlock()
	if g.sess == nil {
		t.Fatal("no resident session for the subscriber")
	}
	g.sess.mu.Lock()
	if g.sess.testCustodyDriver == nil {
		g.sess.testCustodyDriver = &mqttCustodyDriverSeams{}
	}
	g.sess.testCustodyDriver.floorHeld = func(string) bool { return true }
	g.sess.mu.Unlock()
	testMQTTSub(t, 1, g.sub, g.subr, []*mqttFilter{{filter: "foo", qos: 2}}, []byte{2})
	testMQTTFlush(t, g.sub, nil, g.subr)
	g.pub, g.pubr = testMQTTConnect(t, &mqttConnInfo{clientID: cid + "-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	t.Cleanup(func() { g.pub.Close() })
	testMQTTCheckConnAck(t, g.pubr, mqttConnAckRCConnectionAccepted, false)
	return g
}

// endObligations admits and ends n QoS 1 obligations of the session's generation, their slots cleared and
// their duties left pending. They are planted through the operations, as a connection that is gone leaves
// them. An admission another writer of the authority overtook is composed again, as the broker's are.
func (g *testFloorRig) endObligations(t *testing.T, n int) {
	t.Helper()
	jsa, id, epoch := &g.asm.jsa, g.sess.id, g.asm.sessStreamEpoch
	for i := 0; i < n; i++ {
		g.ended++
		var x *mqttOutboundExchange
		for deadline := time.Now().Add(10 * time.Second); ; {
			auth, authSeq, err := jsa.servingAuthority(id, epoch)
			if err != nil {
				t.Fatalf("the session's authority: %v", err)
			}
			txn := mqttNewInflightNonce()
			x = &mqttOutboundExchange{ID: id, Epoch: epoch, Gen: auth.Gen, Nonce: mqttNewInflightNonce(),
				PI: uint16(20000 + g.ended), QoS: 1, Phase: mqttExchangePublish, AdmitTxn: txn, Tenure: auth.Tenure}
			tr, err := testAdmitPublishTr(t, jsa, auth, authSeq, txn, "op-admit", x)
			if err != nil {
				t.Fatalf("composing obligation %d: %v", g.ended, err)
			}
			if _, err = jsa.commitAuthorityTransition(tr); err == nil {
				break
			}
			if !mqttIsStaleExpectation(err) || time.Now().After(deadline) {
				t.Fatalf("admitting obligation %d: %v", g.ended, err)
			}
		}
		if _, err := testAdvanceLive(t, jsa, id, epoch, x.Gen, x.Nonce, mqttExchangeTerminal); err != nil {
			t.Fatalf("completing obligation %d: %v", g.ended, err)
		}
		testDropEndedSlot(t, jsa, id, epoch, x.Gen, x.Nonce)
	}
}

// THE FLOOR ADVANCES WHILE A FOREGROUND OPERATION STANDS: it never waits for one, so it makes its own
// progress for as long as it is announced.
//
// Mutation: the floor waits for admission (admitBackgroundAuthority) -> the dispatcher is held for as long
// as the foreground lasts and the floor does not move.
func TestAnAnnouncedForegroundDoesNotHoldTheFloor(t *testing.T) {
	g := testFloorRigUp(t, "floor-and-foreground")
	g.endObligations(t, 2*mqttFloorSlack)
	before := testSessLedger(t, g.sess)
	if before == nil || before.Lo != 1 {
		t.Fatalf("fixture: the held floor moved: %+v", before)
	}
	release := g.sess.announceForegroundAuthority().release
	defer release()
	g.sess.mu.Lock()
	g.sess.testCustodyDriver.floorHeld = nil
	g.sess.armFloorLocked(g.sess.gen, time.Time{})
	g.sess.mu.Unlock()
	go g.sess.startCustodyDispatcher()
	checkFor(t, 20*time.Second, 50*time.Millisecond, func() error {
		if led := testSessLedger(t, g.sess); led == nil || led.Lo == before.Lo {
			return fmt.Errorf("under an announced foreground operation the ledger reads %+v", led)
		}
		return nil
	})
}

// THE FLOOR FOLLOWS QoS 2 TRAFFIC THAT DOES NOT PAUSE (issue #319): with eight deliveries of a shared
// group outstanding at a time and a foreground operation of the client announced throughout, the floor
// passes the finished ones while they keep coming, and the inventory's span stays a small multiple of
// what one advance needs instead of growing with the deliveries.
//
// Mutation: the floor yields to announced foreground operations -> Lo stays 1.
func TestTheFloorFollowsQoS2TrafficThatDoesNotPause(t *testing.T) {
	g := testFloorRigUp(t, "floor-under-traffic")
	g.sess.mu.Lock()
	g.sess.testCustodyDriver.floorHeld = nil
	g.sess.mu.Unlock()
	release := g.sess.announceForegroundAuthority().release
	defer release()
	// A shared QoS 2 delivery is an exchange of the inventory; an ordinary one is its session's window's.
	testMQTTSub(t, 2, g.sub, g.subr, []*mqttFilter{{filter: "$share/floor/bar", qos: 2}}, []byte{2})
	testMQTTFlush(t, g.sub, nil, g.subr)
	const window, rounds = 8, 24
	var widest uint64
	stood := map[uint64]bool{}
	r := 0
	for ; r < rounds && len(stood) < 3; r++ {
		for i := 0; i < window; i++ {
			testMQTTPublish(t, g.pub, g.pubr, 2, false, false, "bar", uint16(i+1), []byte("m"))
		}
		var pis []uint16
		for i := 0; i < window; i++ {
			pis = append(pis, testMQTTCheckPubMsgNoAck(t, g.sub, g.subr, "bar", mqttPubQoS2, []byte("m")))
		}
		for _, pi := range pis {
			testInflightCompleteQoS2(t, g.sub, g.subr, pi)
		}
		if led := testSessLedger(t, g.sess); led != nil {
			widest = max(widest, mqttLedgerSpan(led))
			stood[led.Lo] = true
		}
	}
	if len(stood) < 3 {
		t.Fatalf("the floor stood only at %v over %d deliveries without a pause", stood, window*r)
	}
	if widest > 3*mqttFloorMinReclaim {
		t.Fatalf("the inventory grew to %d positions over %d deliveries", widest, window*r)
	}
}
