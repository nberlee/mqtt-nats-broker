//go:build mqtt_fulltests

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
	"testing"
)

// The traversal's arithmetic, pinned where a test can see it.
//
// The cursor arithmetic is separated from the pass that reads records for the same reason the
// sweep cursor is: it is the part an earlier design got wrong, and the part a test can pin
// exactly. Everything here is a pure function over a header.

// TestWrappingIsACASOnTheCycle walks every row of the cycle table, including the one round 5
// found unexercised: a walker whose own walk is complete while the HEADER's position is not.
func TestWrappingIsACASOnTheCycle(t *testing.T) {
	const shard = 7

	t.Run("same cycle, merged as a maximum", func(t *testing.T) {
		stored := &mqttDirShard{Shard: shard, Hi: 9, Next: 3, Cycle: 2, Horizon: 5}
		next, err := mqttAdvanceShard(stored, 11, 2, 5)
		if err != nil || next == nil {
			t.Fatalf("a forward position in the stored cycle was not written: %v %+v", err, next)
		}
		if next.Next != 5 || next.Cycle != 2 || next.Horizon != 5 || next.Hi != 9 {
			t.Fatalf("the merge moved something it should not: %+v", next)
		}
	})

	t.Run("a stale position is never rolled back", func(t *testing.T) {
		stored := &mqttDirShard{Shard: shard, Hi: 9, Next: 5, Cycle: 2, Horizon: 5}
		next, err := mqttAdvanceShard(stored, 11, 2, 3)
		if err != nil {
			t.Fatalf("a stale position errored instead of being discarded: %v", err)
		}
		if next != nil {
			t.Fatalf("a walker behind the stored position rolled it back to %+v", next)
		}
	})

	t.Run("the cycle ends by the HEADER's progress", func(t *testing.T) {
		// The walker finished its own visit at the horizon, but the header has not: another
		// walker is still short of it. Merging is all this may do — a cycle ends when the
		// header's progress reaches the horizon, not when one worker personally visited it.
		stored := &mqttDirShard{Shard: shard, Hi: 9, Next: 3, Cycle: 2, Horizon: 5}
		next, err := mqttAdvanceShard(stored, 11, 2, 6)
		if err != nil || next == nil {
			t.Fatalf("the walker's own completion was not merged: %v %+v", err, next)
		}
		if next.Cycle != 2 {
			t.Fatalf("one walker's completed visit wrapped the shard's cycle: %+v", next)
		}
		if next.Next != 6 || next.Horizon != 5 {
			t.Fatalf("the merge did not record the position, or moved the horizon: %+v", next)
		}
		// AND THE WRAP THEN SUCCEEDS from the header that records it.
		wrapped, werr := mqttAdvanceShard(next, 12, 2, 6)
		if werr != nil || wrapped == nil {
			t.Fatalf("the completed cycle did not wrap: %v %+v", werr, wrapped)
		}
		if wrapped.Cycle != 3 || wrapped.Next != 1 || wrapped.Horizon != 9 {
			t.Fatalf("the wrap did not open a cycle over the current high-water: %+v", wrapped)
		}
	})

	t.Run("a stale cycle is discarded entirely", func(t *testing.T) {
		// Suspended across TWO wraps. The position means nothing in a cycle this walker did not
		// walk, so it is discarded rather than merged — merging it would drag a newer cycle's
		// traversal back to an older cycle's position.
		stored := &mqttDirShard{Shard: shard, Hi: 20, Next: 2, Cycle: 4, Horizon: 20}
		next, err := mqttAdvanceShard(stored, 11, 2, 19)
		if err != nil {
			t.Fatalf("a stale cycle errored instead of being discarded: %v", err)
		}
		if next != nil {
			t.Fatalf("a position from cycle 2 was written into cycle 4: %+v", next)
		}
	})

	t.Run("a cycle no committed header carried is refused", func(t *testing.T) {
		stored := &mqttDirShard{Shard: shard, Hi: 9, Next: 3, Cycle: 2, Horizon: 5}
		if _, err := mqttAdvanceShard(stored, 11, 3, 1); err == nil {
			t.Fatal("a walker offered a position in a cycle ahead of the header and it was taken")
		}
	})

	t.Run("allocation during the cycle does not move its horizon", func(t *testing.T) {
		// An allocation raises Hi; the horizon is what the cycle began at, so the walk still ends
		// where it was going to end. That is what stops continuous allocation from postponing an
		// older root for ever.
		stored := &mqttDirShard{Shard: shard, Hi: 40, Next: 4, Cycle: 2, Horizon: 5}
		next, err := mqttAdvanceShard(stored, 11, 2, 5)
		if err != nil || next == nil {
			t.Fatalf("advancing inside the cycle failed: %v", err)
		}
		if next.Horizon != 5 {
			t.Fatalf("an allocation moved the running cycle's horizon to %d", next.Horizon)
		}
		if next.Hi != 40 {
			t.Fatalf("the merge did not take the high-water from the stored header: %+v", next)
		}
	})
}

// TestProgressCapacityIsReserved pins the budget's three states and its reserve.
func TestProgressCapacityIsReserved(t *testing.T) {
	b := newMqttRecoveryBudget()
	if !b.fitsAUnit() {
		t.Fatal("a fresh budget does not fit one complete unit")
	}

	// ORDINARY WORK STOPS AT THE RESERVE, so the progress write can never be the thing that does
	// not fit.
	spent := 0
	for b.spend(1) {
		spent++
	}
	if b.left != b.reserve {
		t.Fatalf("ordinary work ran the budget to %d with a reserve of %d", b.left, b.reserve)
	}
	if spent != mqttRecoveryOpBudget-mqttRecoveryOpReserve {
		t.Fatalf("ordinary work took %d operations, want %d",
			spent, mqttRecoveryOpBudget-mqttRecoveryOpReserve)
	}
	if b.fitsAUnit() {
		t.Fatal("an exhausted budget still claims to fit a complete unit")
	}

	// AND THE RESERVE IS STILL THERE FOR PROGRESS.
	if !b.spendProgress(1) {
		t.Fatal("the reserve did not cover a progress write")
	}
	for b.spendProgress(1) {
	}
	if b.left != 0 {
		t.Fatalf("the reserve did not drain to zero: %d", b.left)
	}
	if b.progress == 0 {
		t.Fatal("no progress write was accounted for")
	}
}

// TestTheRecoveryPassStopsWithItsAccountManager establishes that a pass ends when its manager
// says stop, between store operations rather than between sweeps.
func TestTheRecoveryPassStopsWithItsAccountManager(t *testing.T) {
	e, cleanup := testNewEnv(t, "client-f105-pass-stops")
	defer cleanup()

	before := mqttRecoveryPassRuns.Load()
	// A stop that is true from the outset: the pass must complete — and count — without opening
	// a single shard.
	e.asm.sweepOutboundRecovery(e.asm.server(), func() bool { return true })
	if mqttRecoveryPassRuns.Load() != before+1 {
		t.Fatal("a stopped pass did not complete")
	}
}

// TestThePassVisitsAnEnrolledRootAndRetiresIt is the driver's end-to-end arithmetic: a
// generation closed with an empty inventory is born finished, so the first visit retires it —
// certificate first, then the root.
func TestThePassVisitsAnEnrolledRootAndRetiresIt(t *testing.T) {
	e, cleanup := testNewEnv(t, "client-f105-pass-retires")
	defer cleanup()
	auth, _ := e.bootstrap(t, "txn-boot")

	if _, err := testCloseGenerationOp(e.asm, e.id, e.epoch, auth.Gen, auth.Tenure,
		auth.OwnerTxn); err != nil {
		t.Fatalf("closing the generation: %v", err)
	}
	closed, _, _ := e.asm.jsa.loadGenClosure(e.id, e.epoch, testGen)
	if closed == nil {
		t.Fatal("the closure does not stand")
	}

	// The shard walk resumes round the fixed shard count, so one pass per shard is enough to
	// reach this client's.
	for i := 0; i < mqttDirShards; i++ {
		e.asm.sweepOutboundRecovery(e.asm.server(), nil)
		if root, _, _ := e.asm.jsa.loadRecoveryRoot(closed.RootShard, closed.RootOrd); root == nil {
			break
		}
	}

	cert, cerr := e.asm.jsa.loadGenCompletionCert(e.id, e.epoch, testGen)
	if cerr != nil {
		t.Fatalf("reading the completion certificate: %v", cerr)
	}
	if cert == nil {
		t.Fatal("an empty generation was never certified: its root is born finished and retires " +
			"on the first visit")
	}
	if cert.SealedHi != 0 {
		t.Fatalf("the certificate covers bound %d, and an empty inventory seals at 0", cert.SealedHi)
	}
	root, _, rerr := e.asm.jsa.loadRecoveryRoot(closed.RootShard, closed.RootOrd)
	if rerr != nil {
		t.Fatalf("reading the root back: %v", rerr)
	}
	if root != nil {
		t.Fatal("the root outlived its certificate, so retirement did not complete")
	}

	// AND THE GATE STILL CLEARS THE GENERATION, on the certificate rather than on the root. That
	// is the whole reason the certificate stands on its own: recovery may finish BEFORE the
	// teardown gets there, and requiring an open cursor would deadlock the release for ever.
	f, ferr := e.asm.gatherAdoptedReleaseFacts(e.id, e.epoch, testGen)
	if ferr != nil {
		t.Fatalf("gathering release facts after retirement: %v", ferr)
	}
	if f.RootEnrolled {
		t.Fatal("a retired root was still reported as enrolled")
	}
	if f.Cert == nil {
		t.Fatal("the gate did not read the completion certificate back")
	}
	if err := mqttAdoptedReleaseAuthorized(e.id, testGen, f); err != nil {
		t.Fatalf("a certified generation was not cleared for release: %v", err)
	}
}

// TestAHoleIsAnEmptySlotNotARetirement establishes that a missing root claims nothing about
// any generation, and does not end the shard walk either.
func TestAHoleIsAnEmptySlotNotARetirement(t *testing.T) {
	e, cleanup := testNewEnv(t, "client-f105-hole")
	defer cleanup()

	shard := mqttDirShardFor(getHash(e.id))
	// A header covering three ordinals with NOTHING at any of them: three holes.
	testPlantShard(t, e, shard, 3)

	before := mqttRecoveryPassRuns.Load()
	for i := 0; i < mqttDirShards; i++ {
		e.asm.sweepOutboundRecovery(e.asm.server(), nil)
	}
	if mqttRecoveryPassRuns.Load() == before {
		t.Fatal("no pass ran")
	}

	// NOTHING WAS CERTIFIED. A hole names no generation, so there is nothing a certificate could
	// be about — and a pass that treated one as a retirement would be writing a claim out of an
	// absence.
	if cert, cerr := e.asm.jsa.loadGenCompletionCert(e.id, e.epoch, testGen); cerr != nil || cert != nil {
		t.Fatalf("a hole produced a completion certificate: %+v (%v)", cert, cerr)
	}
	// AND THE WALK MOVED PAST THEM: the header's position advanced beyond the holes rather than
	// stopping at the first one.
	hdr, _, herr := e.asm.jsa.loadDirShardAt(shard)
	if herr != nil || hdr == nil {
		t.Fatalf("the header is gone: %v", herr)
	}
	if hdr.Next == 1 && hdr.Cycle == 1 {
		t.Fatalf("the walk never advanced past the holes: %+v", hdr)
	}
}

// TestACertificateMustStateItsCoverage exercises the READ path, which is where the required
// member is enforced.
//
// A zero bound is LEGAL — an empty inventory seals at zero — so the value alone can no longer say
// whether the certificate stated its coverage. What says it is the member being PRESENT and
// non-null in the body: an omitted one would decode into that legal zero, and a generation sealed
// higher would then be released on a certificate that never said what it covered.
func TestACertificateMustStateItsCoverage(t *testing.T) {
	e, cleanup := testNewEnv(t, "client-f105-cert-members")
	defer cleanup()

	store := func(t *testing.T, body string) error {
		t.Helper()
		subj := mqttGenCertSubject(getHash(e.id), testGen)
		var expect uint64
		if cur, cerr := e.asm.jsa.loadLastMsgFor(mqttSessStreamName, subj); cerr == nil && cur != nil {
			expect = cur.Sequence
		}
		msg, hdr := mqttFrameBatchWrite(expect, []byte(body), _EMPTY_, 0, false)
		if _, err := e.asm.jsa.storeMsg(subj, hdr, msg); err != nil {
			t.Fatalf("planting the certificate: %v", err)
		}
		_, lerr := e.asm.jsa.loadGenCompletionCert(e.id, e.epoch, testGen)
		return lerr
	}

	// OMITTED: refused, rather than read as a certificate about an empty inventory.
	body := `{"id":"` + e.id + `","epoch":"` + e.epoch + `","gen":"` + testGen + `"}`
	if err := store(t, body); err == nil {
		t.Fatal("a certificate that never stated its coverage was accepted")
	}
	// NULL: the same, because a null member is not a stated one either.
	body = `{"id":"` + e.id + `","epoch":"` + e.epoch + `","gen":"` + testGen +
		`","sealed_hi":null}`
	if err := store(t, body); err == nil {
		t.Fatal("a certificate with a null bound was accepted")
	}
	// AN EXPLICIT ZERO IS ACCEPTED, which is what the two refusals above must not be confused
	// with: a generation that admitted nothing seals at zero and its completion covers zero.
	body = `{"id":"` + e.id + `","epoch":"` + e.epoch + `","gen":"` + testGen +
		`","sealed_hi":0}`
	if err := store(t, body); err != nil {
		t.Fatalf("a certificate covering an empty inventory was refused: %v", err)
	}
}

// TestTheSweepIsChargedPerEntry: the budget bounds STORE OPERATIONS, not invocations.
//
// One call to the sweep reads up to 128 entries. Charging the call rather than the reads bought
// 128 round trips for one unit, so the advertised limit — and the shutdown latency that rests on
// it — meant nothing under a large inventory. This pins the charge at the entry.
func TestTheSweepIsChargedPerEntry(t *testing.T) {
	e, cleanup := testNewEnv(t, "client-f105-sweep-charge")
	defer cleanup()
	e.bootstrap(t, "txn-boot")

	// An inventory of five duties, sealed, with a root over it.
	members := []mqttTransitionMember{testLedgerMember(t, e, 0, &mqttGenLedger{
		Lo: 1, Del: 1,
		ID: e.id, Epoch: e.epoch, Gen: testGen, State: mqttGenLedgerOpen, Hi: 5,
	})}
	for ord := uint64(1); ord <= 5; ord++ {
		members = append(members, testDutyMember(t, e, 0,
			testDuty(e, ord, mqttDutyCleanup, "inc-"+string(rune('a'+ord)), mqttDutyNotYetActionable)))
	}
	if err := testSubmitInventory(t, e, "txn-alloc", members...); err != nil {
		t.Fatalf("planting the inventory: %v", err)
	}
	// start 1, resume 1, bound 5, nothing unresolved: a sweep with five entries ahead of it.
	root := testEnvRoot(e, 1, 1, 5, 0)
	testPlantRoot(t, e, root)

	// A CHARGE THAT ALLOWS EXACTLY TWO READS. A per-call charge would read all five.
	allowed := 2
	seen := 0
	charge := func() bool {
		if allowed == 0 {
			return false
		}
		allowed--
		seen++
		return true
	}
	_, out, err := e.asm.jsa.sweepOneBatchCharged(root, charge, false)
	if err != nil {
		t.Fatalf("sweeping under a charge: %v", err)
	}
	if seen != 2 {
		t.Fatalf("the charge was consulted %d times for a five-entry inventory", seen)
	}
	if out.Examined != 2 {
		t.Fatalf("the batch reported %d entries examined against a budget of 2: the cursor would "+
			"advance over ordinals nothing read", out.Examined)
	}

	// AND THE CURSOR ADVANCES OVER EXACTLY WHAT WAS EXAMINED.
	next, aerr := mqttAdvanceSweep(root, out)
	if aerr != nil {
		t.Fatalf("advancing the cursor: %v", aerr)
	}
	if next.Resume != root.Resume+2 {
		t.Fatalf("the cursor advanced to %d from %d after two entries", next.Resume, root.Resume)
	}
}
