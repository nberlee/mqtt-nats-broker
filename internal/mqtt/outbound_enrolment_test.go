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
	"encoding/json"
	"strings"
	"testing"
)

// A closing batch enrols its generation for recovery, and the rules are stated FROM THE CLOSURE.
//
// Every fixture here goes through the write boundary rather than through a composer, because the
// bypasses these rules exist to close are OMISSIONS — a closure that carries no ledger member, a
// first enrolment that seals directly and allocates no root — and a composer never produces one.
// A rule proven only through the composer is a rule the boundary never had to make.

// testClosingBatch submits a closing transition with the given extra members, under a
// closure the caller shapes: the teardown claim over the env's record (the one act that closes a
// generation), with its composed closing members replaced by the caller's.
func testClosingBatch(t *testing.T, e *testOutboundEnv, prev *mqttOutboundAuthority, prevSeq uint64,
	txn string, closure *mqttGenClosure, members ...mqttTransitionMember) error {
	t.Helper()
	tr := testClosure(e, prev, prevSeq, txn)
	tr.Closure, tr.Extra = closure, members
	_, err := e.asm.jsa.commitAuthorityTransition(tr)
	return err
}

// testClosureRecord builds a closure naming a root address.
func testClosureRecord(e *testOutboundEnv, txn string, shard, ord uint64) *mqttGenClosure {
	return &mqttGenClosure{
		ID: e.id, Epoch: e.epoch, Gen: testGen, Txn: txn,
		RootShard: shard, RootOrd: ord,
	}
}

func testMember(t *testing.T, subj string, expect uint64, v any) mqttTransitionMember {
	t.Helper()
	body, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshalling %q: %v", subj, err)
	}
	return mqttTransitionMember{subj: subj, expect: expect, body: body}
}

// TestClosureAllocatesAReachableRoot is the positive baseline: one batch leaves the closure,
// a sealed ledger, the shard header and a root the closure's own address names.
func TestClosureAllocatesAReachableRoot(t *testing.T) {
	e, cleanup := testNewEnv(t, "client-f105-enrol-happy")
	defer cleanup()
	auth, _ := e.bootstrap(t, "txn-boot")

	if _, err := testCloseGenerationOp(e.asm, e.id, e.epoch, auth.Gen, auth.Tenure,
		auth.OwnerTxn); err != nil {
		t.Fatalf("closing the generation: %v", err)
	}

	closed, _, status := e.asm.jsa.loadGenClosure(e.id, e.epoch, testGen)
	if status != mqttOutboundValid {
		t.Fatalf("the closure does not stand: status %v", status)
	}
	if closed.RootOrd == 0 {
		t.Fatalf("the closure names no recovery ordinal")
	}
	hdr, _, herr := e.asm.jsa.loadDirShardAt(closed.RootShard)
	if herr != nil || hdr == nil {
		t.Fatalf("the directory shard does not stand: %v", herr)
	}
	if closed.RootOrd > hdr.Hi {
		t.Fatalf("the closure names ordinal %d outside the shard's high-water %d",
			closed.RootOrd, hdr.Hi)
	}
	root, _, rerr := e.asm.jsa.loadRecoveryRoot(closed.RootShard, closed.RootOrd)
	if rerr != nil || root == nil {
		t.Fatalf("the recovery root does not stand: %v", rerr)
	}
	if root.Gen != testGen || root.ID != e.id || root.Epoch != e.epoch {
		t.Fatalf("the root names %q/%q/%q", root.ID, root.Epoch, root.Gen)
	}
	led, _, lerr := e.asm.jsa.loadGenLedger(e.id, e.epoch, testGen)
	if lerr != nil || led == nil || led.State != mqttGenLedgerSealed {
		t.Fatalf("the ledger is not sealed: %v %+v", lerr, led)
	}
	if root.Bound != led.SealedHi {
		t.Fatalf("the root is bounded at %d and the ledger sealed at %d", root.Bound, led.SealedHi)
	}
	// AND THE GATE FINDS IT BY ADDRESS.
	reach, gerr := e.asm.recoveryRootReachable(e.id, e.epoch, testGen, closed)
	if gerr != nil || !reach {
		t.Fatalf("the gate does not reach the root it was handed the address of: %v %v", reach, gerr)
	}
}

// TestEveryClosureSealsAndRoots pins the two arms that ONLY boundary rule 1 can reject: a
// closure carrying no ledger, header or root member at all, over a generation whose ledger stands
// OPEN, and the same over a generation with no ledger yet. Both satisfy every other rule
// vacuously, so nothing else is able to refuse them.
func TestEveryClosureSealsAndRoots(t *testing.T) {
	t.Run("open ledger, no members", func(t *testing.T) {
		e, cleanup := testNewEnv(t, "client-f105-enrol-open")
		defer cleanup()
		auth, seq := e.bootstrap(t, "txn-boot")
		// An OPEN ledger with one duty, so the generation genuinely has an inventory.
		if err := testSubmitInventory(t, e, "txn-alloc",
			testLedgerMember(t, e, 0, &mqttGenLedger{
				Lo: 1, Del: 1,
				ID: e.id, Epoch: e.epoch, Gen: testGen, State: mqttGenLedgerOpen, Hi: 1,
			}),
			testDutyMember(t, e, 0, testDuty(e, 1, mqttDutyCleanup, "inc-a", mqttDutyNotYetActionable)),
		); err != nil {
			t.Fatalf("planting an open inventory: %v", err)
		}
		al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
		err := testClosingBatch(t, e, al.rec, al.seq, "txn-close",
			testClosureRecord(e, "txn-close", mqttDirShardFor(getHash(e.id)), 1))
		if err == nil {
			t.Fatal("a closure that seals nothing was accepted")
		}
		if !strings.Contains(err.Error(), "without sealing its inventory") {
			t.Fatalf("refused for the wrong reason: %v", err)
		}
		_ = auth
		_ = seq
	})

	t.Run("absent ledger, no members", func(t *testing.T) {
		e, cleanup := testNewEnv(t, "client-f105-enrol-absent")
		defer cleanup()
		auth, seq := e.bootstrap(t, "txn-boot")
		err := testClosingBatch(t, e, auth, seq, "txn-close",
			testClosureRecord(e, "txn-close", mqttDirShardFor(getHash(e.id)), 1))
		if err == nil {
			t.Fatal("a closure over a generation with no ledger sealed nothing and was accepted")
		}
		if !strings.Contains(err.Error(), "without sealing its inventory") {
			t.Fatalf("refused for the wrong reason: %v", err)
		}
	})

	t.Run("sealed ledger, no root", func(t *testing.T) {
		e, cleanup := testNewEnv(t, "client-f105-enrol-noroot")
		defer cleanup()
		auth, seq := e.bootstrap(t, "txn-boot")
		err := testClosingBatch(t, e, auth, seq, "txn-close",
			testClosureRecord(e, "txn-close", mqttDirShardFor(getHash(e.id)), 1),
			testLedgerMember(t, e, 0, &mqttGenLedger{
				Lo: 1, Del: 1,
				ID: e.id, Epoch: e.epoch, Gen: testGen,
				State: mqttGenLedgerSealed, Hi: 0, SealedHi: 0,
			}),
		)
		if err == nil {
			t.Fatal("a closure sealed its inventory and allocated no root, and was accepted")
		}
		if !strings.Contains(err.Error(), "allocates no recovery root") {
			t.Fatalf("refused for the wrong reason: %v", err)
		}
	})
}

// TestRootMembersAreRefusedOutsideAClosingTransition establishes that a transition writing no
// closure may not carry a directory member at all.
func TestRootMembersAreRefusedOutsideAClosingTransition(t *testing.T) {
	e, cleanup := testNewEnv(t, "client-f105-root-outside")
	defer cleanup()
	e.bootstrap(t, "txn-boot")

	shard := mqttDirShardFor(getHash(e.id))
	root := &mqttRecoveryRoot{
		Shard: shard, Ord: 1, ID: e.id, Epoch: e.epoch, Gen: testGen,
		SweepStart: 1, Resume: 1, Bound: 0,
	}
	err := testSubmitInventory(t, e, "txn-smuggle",
		testMember(t, mqttRootSubject(shard, 1), 0, root))
	if err == nil {
		t.Fatal("a dispose-resource transition carried a recovery root and was accepted")
	}
	// TWO guards stand in front of this, and the fixture names both rather than assuming which
	// one fires: the per-kind member list of a dispose-resource transition, and the member
	// classifier's rule that a directory member belongs only to a closing transition. A mutation
	// that opens this route has to remove BOTH, which is what the paired mutation does.
	if !strings.Contains(err.Error(), "only a closing transition may carry") &&
		!strings.Contains(err.Error(), "neither a resource nor its inventory") {
		t.Fatalf("refused for the wrong reason: %v", err)
	}
}

// TestRootBoundEqualsTheSealTheBatchInstalls makes the pre-batch and post-batch bounds DIFFER,
// so a root bounded at the earlier one is refused rather than accidentally equal.
func TestRootBoundEqualsTheSealTheBatchInstalls(t *testing.T) {
	e, cleanup := testNewEnv(t, "client-f105-root-bound")
	defer cleanup()
	e.bootstrap(t, "txn-boot")

	// One duty already allocated, so the ledger stands OPEN at 1; the closing batch seals at 2.
	if err := testSubmitInventory(t, e, "txn-alloc",
		testLedgerMember(t, e, 0, &mqttGenLedger{
			Lo: 1, Del: 1,
			ID: e.id, Epoch: e.epoch, Gen: testGen, State: mqttGenLedgerOpen, Hi: 1,
		}),
		testDutyMember(t, e, 0, testDuty(e, 1, mqttDutyCleanup, "inc-a", mqttDutyNotYetActionable)),
	); err != nil {
		t.Fatalf("planting an open inventory: %v", err)
	}
	led, ledSeq, _ := e.asm.jsa.loadGenLedger(e.id, e.epoch, testGen)
	if led == nil || led.Hi != 1 {
		t.Fatalf("the planted ledger is not open at 1: %+v", led)
	}

	shard := mqttDirShardFor(getHash(e.id))
	al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
	// The batch seals at 1 and the root is bounded at 0 — the pre-inventory bound, which is the
	// mutation this test exists to kill. Nothing else differs, so only the bound rule can refuse.
	err := testClosingBatch(t, e, al.rec, al.seq, "txn-close",
		testClosureRecord(e, "txn-close", shard, 1),
		testLedgerMember(t, e, ledSeq, &mqttGenLedger{
			Lo: 1, Del: 1,
			ID: e.id, Epoch: e.epoch, Gen: testGen,
			State: mqttGenLedgerSealed, Hi: 1, SealedHi: 1,
		}),
		testMember(t, mqttShardSubject(shard), 0,
			&mqttDirShard{Shard: shard, Hi: 1, Next: 1, Cycle: 1, Horizon: 1}),
		testMember(t, mqttRootSubject(shard, 1), 0, &mqttRecoveryRoot{
			Shard: shard, Ord: 1, ID: e.id, Epoch: e.epoch, Gen: testGen,
			SweepStart: 1, Resume: 1, Bound: 0,
		}),
	)
	if err == nil {
		t.Fatal("a root bounded at the pre-batch high-water was accepted")
	}
	if !strings.Contains(err.Error(), "a root's bound is the inventory this batch fixes") {
		t.Fatalf("refused for the wrong reason: %v", err)
	}
}

// TestHeaderAllocationPreservesTraversalState starts from distinct non-default traversal
// state and asserts all three fields survive an allocation untouched.
func TestHeaderAllocationPreservesTraversalState(t *testing.T) {
	e, cleanup := testNewEnv(t, "client-f105-header-preserve")
	defer cleanup()
	auth, _ := e.bootstrap(t, "txn-boot")

	shard := mqttDirShardFor(getHash(e.id))
	// A header with a walk already in progress: cycle 4, horizon 3, position 3.
	planted := &mqttDirShard{Shard: shard, Hi: 3, Next: 3, Cycle: 4, Horizon: 3}
	body, _ := json.Marshal(planted)
	msg, hdr := mqttFrameBatchWrite(0, body, _EMPTY_, 0, false)
	if _, err := e.asm.jsa.storeMsg(mqttShardSubject(shard), hdr, msg); err != nil {
		t.Fatalf("planting the shard header: %v", err)
	}

	if _, err := testCloseGenerationOp(e.asm, e.id, e.epoch, auth.Gen, auth.Tenure,
		auth.OwnerTxn); err != nil {
		t.Fatalf("closing the generation: %v", err)
	}
	got, _, gerr := e.asm.jsa.loadDirShardAt(shard)
	if gerr != nil || got == nil {
		t.Fatalf("the shard header does not stand: %v", gerr)
	}
	if got.Hi != 4 {
		t.Fatalf("the high-water moved from 3 to %d, and an allocation takes exactly one", got.Hi)
	}
	if got.Next != 3 || got.Cycle != 4 || got.Horizon != 3 {
		t.Fatalf("allocation moved a walker: next %d, cycle %d, horizon %d (want 3, 4, 3)",
			got.Next, got.Cycle, got.Horizon)
	}
}

// TestAnArbitraryBatchCannotForgeAnEnrolment walks the structural refusals, each arm built so
// only the rule under test can reject it.
func TestAnArbitraryBatchCannotForgeAnEnrolment(t *testing.T) {
	shardOf := func(e *testOutboundEnv) uint64 { return mqttDirShardFor(getHash(e.id)) }

	// A helper that closes with a caller-shaped header and root.
	try := func(t *testing.T, name string, mutate func(e *testOutboundEnv, hdr *mqttDirShard,
		root *mqttRecoveryRoot, closure *mqttGenClosure), want string) {

		t.Helper()
		e, cleanup := testNewEnv(t, "client-f105-forge-"+name)
		defer cleanup()
		auth, seq := e.bootstrap(t, "txn-boot")
		shard := shardOf(e)
		hdr := &mqttDirShard{Shard: shard, Hi: 1, Next: 1, Cycle: 1, Horizon: 1}
		root := &mqttRecoveryRoot{
			Shard: shard, Ord: 1, ID: e.id, Epoch: e.epoch, Gen: testGen,
			SweepStart: 1, Resume: 1, Bound: 0,
		}
		closure := testClosureRecord(e, "txn-close", shard, 1)
		mutate(e, hdr, root, closure)
		err := testClosingBatch(t, e, auth, seq, "txn-close", closure,
			testLedgerMember(t, e, 0, &mqttGenLedger{
				Lo: 1, Del: 1,
				ID: e.id, Epoch: e.epoch, Gen: testGen,
				State: mqttGenLedgerSealed, Hi: 0, SealedHi: 0,
			}),
			testMember(t, mqttShardSubject(shard), 0, hdr),
			testMember(t, mqttRootSubject(root.Shard, root.Ord), 0, root),
		)
		if err == nil {
			t.Fatalf("%s: the batch was accepted", name)
		}
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("%s: refused for the wrong reason: %v", name, err)
		}
	}

	t.Run("header moves Hi by two", func(t *testing.T) {
		try(t, "hi-by-two", func(_ *testOutboundEnv, hdr *mqttDirShard, root *mqttRecoveryRoot, _ *mqttGenClosure) {
			hdr.Hi, root.Ord = 2, 2
		}, "a first allocation creates ordinal 1")
	})
	t.Run("header rewrites the traversal position", func(t *testing.T) {
		try(t, "rewrites-next", func(_ *testOutboundEnv, hdr *mqttDirShard, _ *mqttRecoveryRoot, _ *mqttGenClosure) {
			hdr.Next, hdr.Horizon, hdr.Cycle = 1, 1, 7
		}, "a first allocation creates ordinal 1 and a first cycle over it")
	})
	t.Run("closure names another address", func(t *testing.T) {
		try(t, "wrong-address", func(_ *testOutboundEnv, _ *mqttDirShard, _ *mqttRecoveryRoot, c *mqttGenClosure) {
			c.RootOrd = 2
		}, "and allocates")
	})
	t.Run("root names another generation", func(t *testing.T) {
		try(t, "wrong-gen", func(_ *testOutboundEnv, _ *mqttDirShard, root *mqttRecoveryRoot, _ *mqttGenClosure) {
			root.Gen = "0000000000000000000000"
		}, "allocates a root naming")
	})
	t.Run("root cursor is not at birth", func(t *testing.T) {
		try(t, "cursor", func(_ *testOutboundEnv, _ *mqttDirShard, root *mqttRecoveryRoot, _ *mqttGenClosure) {
			root.Bound, root.Resume = 3, 2
		}, "a cursor that is not at birth")
	})
}

// testEnrolClosing completes a hand-built closing transition so it satisfies the enrolment
// rules, deriving the same members the production composer derives.
//
// Every closure seals and roots (issue #107, row 6), so a fixture that hand-wrote only the closure is
// no longer building a legal batch. This fills in the address and appends the enrolment rather
// than having each fixture restate it: a test that spelled the members out would be asserting the
// shape of the enrolment while trying to test something else, and would drift from the composer
// the moment either changed.
//
// It preserves whatever the fixture already put in Extra, because several of them carry members
// of their own and the enrolment is additive.
func testEnrolClosing(t *testing.T, e *testOutboundEnv, tr *mqttAuthorityTransition) *mqttAuthorityTransition {
	t.Helper()
	if tr.Closure == nil {
		return tr
	}
	gen := tr.Closure.Gen
	// IDEMPOTENT. Several fixtures already compose their own enrolment — the shared-durable ones
	// deliberately do — and appending a second ledger member would make the batch name one
	// subject twice, which the boundary refuses for a reason that has nothing to do with the rule
	// under test.
	for _, m := range tr.Extra {
		if mqttIsRootSubject(m.subj) {
			return tr
		}
	}
	for _, m := range tr.Extra {
		if mqttIsLedgerSubject(m.subj) {
			// A fixture that seals its own ledger needs only the directory half, derived against
			// that member's bound rather than against the store.
			sealedHi, serr := mqttSealedHiOf(tr.Extra, e.id, e.epoch, gen)
			if serr != nil {
				// A fixture whose ledger member is deliberately NOT sealed is testing the seal
				// rule itself; it needs no directory half, because rule 1 refuses it before the
				// address is ever consulted.
				return tr
			}
			hdr, hdrSeq, _ := e.asm.jsa.loadDirShardAt(mqttDirShardFor(getHash(e.id)))
			sm, rm, ord, aerr := mqttAllocateRecoveryRoot(e.id, e.epoch, gen, hdr, hdrSeq, sealedHi)
			if aerr != nil {
				t.Fatalf("allocating the recovery root: %v", aerr)
			}
			tr.Closure.RootShard, tr.Closure.RootOrd = sm.shardOf(), ord
			tr.Extra = append(tr.Extra, sm, rm)
			return tr
		}
	}
	cur, curSeq, _ := e.asm.jsa.loadGenLedger(e.id, e.epoch, gen)
	hdr, hdrSeq, _ := e.asm.jsa.loadDirShardAt(mqttDirShardFor(getHash(e.id)))
	enr, err := mqttComposeClosingEnrolment(e.id, e.epoch, gen,
		cur, curSeq, hdr, hdrSeq)
	if err != nil {
		t.Fatalf("composing the closing enrolment for generation %q: %v", gen, err)
	}
	tr.Closure.RootShard, tr.Closure.RootOrd = enr.RootShard, enr.RootOrd
	tr.Extra = append(tr.Extra, enr.Members...)
	return tr
}

// TestALedgerIsSealedOnlyInAClosingBatch is holistic round 10's finding, and the worst of the
// no-closure bypasses because its consequence is PERMANENT.
//
// Sealing is the closing act: the enrolment rules derive the root's bound from the seal the batch
// installs, so a seal with no closure is a seal no root was allocated against. And it wedges the
// generation — mqttSealGenLedgerMember refuses an already-sealed ledger, so the normal composers
// can never close it, the inventory cannot be reopened, and no root will ever exist for the
// recovery pass to find. A generation that can neither close nor be recovered is exactly what the
// enrolment exists to prevent.
func TestALedgerIsSealedOnlyInAClosingBatch(t *testing.T) {
	for _, tc := range []struct {
		name   string
		expect uint64
	}{
		{"created sealed", 0},
		{"open moved to sealed", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, cleanup := testNewEnv(t, "client-f105-seal-"+strings.ReplaceAll(tc.name, " ", "-"))
			defer cleanup()
			auth, seq := e.bootstrap(t, "txn-boot")

			expect := tc.expect
			if expect != 0 {
				// Give the generation a real OPEN ledger first, so the second arm is a genuine
				// OPEN-to-SEALED move rather than another create.
				if err := testSubmitInventory(t, e, "txn-open",
					testLedgerMember(t, e, 0, &mqttGenLedger{
						Lo: 1, Del: 1,
						ID: e.id, Epoch: e.epoch, Gen: testGen,
						State: mqttGenLedgerOpen, Hi: 0,
					})); err != nil {
					t.Fatalf("opening the ledger: %v", err)
				}
				_, lseq := testLoadLedger(t, e)
				expect = lseq
				auth2 := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
				auth, seq = auth2.rec, auth2.seq
			}

			_, err := e.asm.jsa.commitAuthorityTransition(&mqttAuthorityTransition{
				Attempt: &mqttTransitionAttempt{
					ID: e.id, Epoch: e.epoch, Txn: "txn-seal-noclose", Scope: auth.Gen, Op: "op-seal-noclose",
					Kind: mqttTransitionDisposeResource, PrevTxn: auth.OwnerTxn, Rev: auth.Rev + 1,
					Gen: auth.Gen, Tenure: auth.Tenure, OwnerTxn: auth.OwnerTxn,
				},
				Prev: auth, PrevSeq: seq,
				Auth: &mqttOutboundAuthority{
					ID: e.id, Epoch: e.epoch, Gen: auth.Gen, Tenure: auth.Tenure,
					State: auth.State, Rev: auth.Rev + 1, Txn: "txn-seal-noclose",
					OwnerTxn: auth.OwnerTxn,
					Life:     mqttLifeOf(auth),
				},
				Extra: []mqttTransitionMember{
					testLedgerMember(t, e, expect, &mqttGenLedger{
						Lo: 1, Del: 1,
						ID: e.id, Epoch: e.epoch, Gen: testGen,
						State: mqttGenLedgerSealed, Hi: 0, SealedHi: 0,
					}),
				},
			})
			if err == nil {
				t.Fatal("a ledger was SEALED by a batch that writes no closure, leaving a " +
					"generation that can neither close nor be recovered")
			}
			// PIN THE REASON: another rule's refusal proves nothing about this one.
			if !strings.Contains(err.Error(), "writes no closure") {
				t.Fatalf("refused for the wrong reason, so this fixture does not reach the rule "+
					"under test: %v", err)
			}
		})
	}
}
