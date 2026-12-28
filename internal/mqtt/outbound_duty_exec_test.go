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

// What a recovery pass does about an outstanding duty, and what it refuses to do.

// testDiscardingClose provisions one source consumer per name under the bootstrap generation,
// closes that generation through the production acceptance with a discard, and returns it with the
// enrolled resources in the order of names. The records are enrolled and the physical consumers are
// not created.
func testDiscardingClose(t *testing.T, e *testOutboundEnv, names ...string) (string, []*mqttOutboundResource) {
	t.Helper()
	first, _ := e.bootstrap(t, "txn-1")
	for _, name := range names {
		if _, err := e.asm.jsa.opProvisionResource(e.id, e.epoch, "txn-prov-"+name, "op-prov-"+name, first.Gen,
			first.Tenure, "inc-"+name, name, mqttResourceSourceConsumer); err != nil {
			t.Fatalf("provisioning %q: %v", name, err)
		}
	}
	gen := testDiscardClose(t, e)
	var enrolled []*mqttOutboundResource
	for _, name := range names {
		r, _, err := e.asm.jsa.loadOutboundResource(e.id, e.epoch, gen, "inc-"+name)
		if err != nil || r == nil {
			t.Fatalf("the closed generation does not carry %q: %+v (%v)", name, r, err)
		}
		enrolled = append(enrolled, r)
	}
	return gen, enrolled
}

// testSweepUntil runs passes until cond holds or the shard walk has been round twice.
func testSweepUntil(t *testing.T, e *testOutboundEnv, cond func() bool) bool {
	t.Helper()
	for i := 0; i < 2*mqttDirShards; i++ {
		if cond() {
			return true
		}
		e.asm.sweepOutboundRecovery(e.asm.server(), nil)
	}
	return cond()
}

// TestThePassCompletesAnEnrolledCleanup is the executable core of the transfer: a pass records the
// discard, authorizes the deletion, performs it, classifies the result and ends the duty — from the
// durable records alone, with no teardown and no session object.
func TestThePassCompletesAnEnrolledCleanup(t *testing.T) {
	e, cleanup := testNewEnv(t, "client-f105-exec-cleanup")
	defer cleanup()

	gen, enrolled := testDiscardingClose(t, e, "src-cleanup")
	r := enrolled[0]

	done := testSweepUntil(t, e, func() bool {
		cur, _, _ := e.asm.jsa.loadOutboundResource(e.id, e.epoch, gen, r.Inc)
		return cur != nil && cur.State == mqttResourceCleanupComplete
	})
	if !done {
		cur, _, _ := e.asm.jsa.loadOutboundResource(e.id, e.epoch, gen, r.Inc)
		t.Fatalf("the enrolled cleanup never completed: %+v", cur)
	}

	cur, _, _ := e.asm.jsa.loadOutboundResource(e.id, e.epoch, gen, r.Inc)
	if cur.Disposal == nil || cur.Disposal.Reason != mqttDisposalGenerationDiscarded {
		t.Fatalf("the cleanup completed without the generation's discard recorded: %+v", cur.Disposal)
	}
	// The consumer was never created, so the physical act reports NOT FOUND: a POSITIVE answer,
	// classified `gone`, and not an assumption.
	if cur.Outcome != mqttCleanupGone {
		t.Fatalf("the cleanup recorded outcome %q for a consumer that was never created", cur.Outcome)
	}

	// AND THE DUTY ENDED WITH IT. Completing a resource does not complete its inventory entry,
	// so this is the assertion that says the entry was continued rather than left behind for
	// every later sweep to re-examine.
	if _, oerr := e.asm.jsa.resourceDutyOrdinal(e.id, e.epoch, gen, r.Inc, mqttDutyCleanup); oerr != nil {
		t.Fatalf("the cleanup duty vanished rather than being continued: %v", oerr)
	}
	led, _, _ := e.asm.jsa.loadGenLedger(e.id, e.epoch, gen)
	if led == nil {
		t.Fatal("the generation's ledger is gone")
	}
	for ord := uint64(1); ord <= led.SealedHi; ord++ {
		d, _, derr := e.asm.jsa.loadDutyEntryAt(e.id, e.epoch, gen, ord)
		if derr != nil || d == nil {
			t.Fatalf("duty %d could not be read: %v", ord, derr)
		}
		if d.Ref == r.Inc && d.State != mqttDutyTerminal {
			t.Fatalf("the cleanup's duty stands at state %d after its resource completed",
				d.State)
		}
	}
}

// TestAnAbsentAuthorityWithholdsEveryDuty exercises the guard on an ALREADY AUTHORIZED
// cleanup, so removing it would reach the physical delete rather than being masked by
// opAuthorizeDeletion's own refusal.
func TestAnAbsentAuthorityWithholdsEveryDuty(t *testing.T) {
	e, cleanup := testNewEnv(t, "client-f105-exec-noauth")
	defer cleanup()

	gen, enrolled := testDiscardingClose(t, e, "src-cleanup")
	r := enrolled[0]
	// Drive it to DELETE_AUTHORIZED through the ordinary route.
	if !testSweepUntil(t, e, func() bool {
		cur, _, _ := e.asm.jsa.loadOutboundResource(e.id, e.epoch, gen, r.Inc)
		return cur != nil && cur.State != mqttResourceLive
	}) {
		t.Fatal("the cleanup was never authorized")
	}

	// NOW AGAINST A CLIENT THAT HAS NO AUTHORITY AT ALL. Every operation this pass performs CASes
	// one, so with nothing there the pass may do nothing — and an ABSENCE is never permission.
	// A client that never claimed anything is the shape that reaches that branch: a foreign epoch
	// would be refused earlier as unattributable, which is a different rule.
	root := &mqttRecoveryRoot{ID: "client-f105-never-claimed", Epoch: e.epoch, Gen: gen}
	d := mqttSweptDuty{Ord: 1}
	if err := e.asm.jsa.opResolveDuty(root, d, mqttNewInflightNonce()); err == nil {
		t.Fatal("a duty was resolved under an authority this broker cannot attribute")
	}
	cur, rseq, _ := e.asm.jsa.loadOutboundResource(e.id, e.epoch, gen, r.Inc)
	if err := e.asm.jsa.completeCleanupAndResolve(root, cur, rseq, mqttSweptDuty{Ord: 1},
		mqttNewInflightNonce(), mqttCleanupGone); err == nil {
		t.Fatal("a cleanup was completed for a client that carries no authority")
	}

	// AND THE PHYSICAL ACT IS WITHHELD TOO, which the two write helpers above cannot show.
	//
	// Each of them CASes an authority and is refused by the boundary; the DELETE does not, so
	// "an absent authority withholds every duty" was true of the records and false of the one
	// duty that destroys something. An already-authorized resource dispatched under a client
	// with no authority must make NO delete attempt at all — the executor reads the authority
	// before the irreversible half, not only before the record of it.
	// The fixture is the REAL generation, whose resource is already DELETE_AUTHORIZED, with its
	// client's AUTHORITY RECORD REMOVED — rather than a hand-built duty, which would prove only
	// that a struct literal reaches a branch.
	authSubj := mqttOutboundAuthoritySubject(getHash(e.id))
	asmsg, aerr := e.asm.jsa.loadLastMsgFor(mqttSessStreamName, authSubj)
	if aerr != nil || asmsg == nil {
		t.Fatalf("reading the authority to remove it: %v", aerr)
	}
	if derr := e.asm.jsa.deleteMsg(mqttSessStreamName, asmsg.Sequence, true); derr != nil {
		t.Fatalf("removing the authority: %v", derr)
	}

	// THE REAL DUTY, DISPATCHED DIRECTLY. Going through a whole pass does not reach this branch
	// — the root's sweep has already passed the ordinal — and a fixture that never reaches the
	// route proves nothing about it.
	var ord uint64
	var entry *mqttDutyEntry
	for o := uint64(1); o <= 8 && entry == nil; o++ {
		if ent, _, lerr := e.asm.jsa.loadDutyEntryAt(e.id, e.epoch, gen, o); lerr == nil &&
			ent != nil && ent.Ref == r.Inc {
			entry, ord = ent, o
		}
	}
	if entry == nil {
		t.Fatal("the authorized cleanup duty could not be found, so nothing was dispatched")
	}

	// THE CONSUMER ITSELF IS THE ORACLE. Its continued existence is what a withheld delete looks
	// like, and it cannot be satisfied by a refusal that happens AFTER the delete: the resource
	// stays DELETE_AUTHORIZED either way, because the completion is refused for want of the same
	// authority, so state alone cannot tell the two apart.
	// The enrolment fixture writes the RECORD, not the consumer, so the physical thing whose
	// survival is the oracle has to be made to exist.
	testCreateSourceConsumer(t, e, r.Name)
	if _, cerr := e.asm.jsa.lookupConsumer(mqttStreamName, r.Name); cerr != nil {
		t.Fatalf("the consumer %q was already gone before the dispatch: %v", r.Name, cerr)
	}
	live := &mqttRecoveryRoot{ID: e.id, Epoch: e.epoch, Gen: gen}
	e.asm.executeRecoveryDuty(e.asm.server(), live,
		mqttSweptDuty{Ord: ord, Entry: entry}, newMqttRecoveryBudget(), nil, true)
	if _, cerr := e.asm.jsa.lookupConsumer(mqttStreamName, r.Name); cerr != nil {
		t.Fatalf("the consumer %q was DELETED for a client whose authority is gone, so "+
			"the irreversible half ran before the authority was established: %v", r.Name, cerr)
	}
	if after, _, _ := e.asm.jsa.loadOutboundResource(e.id, e.epoch, gen, r.Inc); after == nil ||
		after.State != mqttResourceDeleteAuthorized {
		t.Fatalf("the resource moved off DELETE_AUTHORIZED with no authority to license it: %+v",
			after)
	}
}

// TestTheBoundaryJudgesTheEndingAgainstTheBatch is the S-xor-Delta rule, with the middle arm
// pinned so no other validator can mask the binding.
func TestTheBoundaryJudgesTheEndingAgainstTheBatch(t *testing.T) {
	e, cleanup := testNewEnv(t, "client-f105-ending-binding")
	defer cleanup()

	gen, enrolled := testDiscardingClose(t, e, "src-cleanup")
	r := enrolled[0]
	if !testSweepUntil(t, e, func() bool {
		cur, _, _ := e.asm.jsa.loadOutboundResource(e.id, e.epoch, gen, r.Inc)
		return cur != nil && cur.State == mqttResourceDeleteAuthorized
	}) {
		cur, _, _ := e.asm.jsa.loadOutboundResource(e.id, e.epoch, gen, r.Inc)
		if cur == nil || cur.State != mqttResourceCleanupComplete {
			t.Fatalf("the cleanup never reached an authorized state: %+v", cur)
		}
		t.Skip("the pass completed the cleanup in one visit, so there is no authorized state to " +
			"compose against; the combined batch is exercised end to end by the cleanup test")
	}

	// THE COMBINED BATCH IS ACCEPTED, and that is the whole point of judging the ending against
	// the state the batch RESULTS IN: the stored resource is still DELETE_AUTHORIZED while this
	// is validated, so a rule reading only the store would refuse a batch that is correct.
	cur, rseq, _ := e.asm.jsa.loadOutboundResource(e.id, e.epoch, gen, r.Inc)
	led, _, _ := e.asm.jsa.loadGenLedger(e.id, e.epoch, gen)
	var ord uint64
	for i := uint64(1); i <= led.SealedHi; i++ {
		d, _, _ := e.asm.jsa.loadDutyEntryAt(e.id, e.epoch, gen, i)
		if d != nil && d.Ref == r.Inc && d.Kind == mqttDutyCleanup {
			ord = i
			break
		}
	}
	if ord == 0 {
		t.Fatal("the resource has no cleanup duty")
	}
	root := &mqttRecoveryRoot{ID: e.id, Epoch: e.epoch, Gen: gen}
	if err := e.asm.jsa.completeCleanupAndResolve(root, cur, rseq,
		mqttSweptDuty{Ord: ord}, mqttNewInflightNonce(), mqttCleanupGone); err != nil {
		t.Fatalf("the combined completion batch was refused: %v", err)
	}
	after, _, _ := e.asm.jsa.loadOutboundResource(e.id, e.epoch, gen, r.Inc)
	if after == nil || after.State != mqttResourceCleanupComplete {
		t.Fatalf("the resource did not complete: %+v", after)
	}
	d, _, _ := e.asm.jsa.loadDutyEntryAt(e.id, e.epoch, gen, ord)
	if d == nil || d.State != mqttDutyTerminal {
		t.Fatalf("the duty did not end in the same batch: %+v", d)
	}
}

// TestCleanupOfG1RunsWhileG2Serves: a retired generation's disposal runs under the CLOSED
// authority the client carries, and it neither moves the successor's ownership nor resolves a
// proposal standing beside it.
func TestCleanupOfG1RunsWhileG2Serves(t *testing.T) {
	e, cleanup := testNewEnv(t, "client-f105-exec-g1g2")
	defer cleanup()

	gen, enrolled := testDiscardingClose(t, e, "src-cleanup")
	r := enrolled[0]
	// The successor is SERVING after the discarding finalization, and it is a different
	// generation from the one being cleaned up.
	al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
	if al.status != mqttOutboundValid || al.rec.State != mqttAuthorityServing {
		t.Fatalf("the successor is not serving: status %v", al.status)
	}
	if al.rec.Gen == gen {
		t.Fatalf("the successor carries the generation being cleaned up")
	}
	before := al.rec

	if !testSweepUntil(t, e, func() bool {
		cur, _, _ := e.asm.jsa.loadOutboundResource(e.id, e.epoch, gen, r.Inc)
		return cur != nil && cur.State == mqttResourceCleanupComplete
	}) {
		t.Fatal("the predecessor's cleanup never completed while its successor served")
	}

	after := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
	if after.status != mqttOutboundValid {
		t.Fatalf("the authority no longer reads: status %v", after.status)
	}
	if after.rec.Gen != before.Gen || after.rec.Tenure != before.Tenure ||
		after.rec.OwnerTxn != before.OwnerTxn || after.rec.State != before.State {
		t.Fatalf("cleaning up a retired generation moved the serving ownership: %+v -> %+v",
			before, after.rec)
	}
}

// TestAnUnsupportedOutcomeIsRefused pins what a completion may say.
func TestAnUnsupportedOutcomeIsRefused(t *testing.T) {
	e, cleanup := testNewEnv(t, "client-f105-exec-outcome")
	defer cleanup()

	gen, enrolled := testDiscardingClose(t, e, "src-cleanup")
	r := enrolled[0]
	cur, rseq, _ := e.asm.jsa.loadOutboundResource(e.id, e.epoch, gen, r.Inc)
	root := &mqttRecoveryRoot{ID: e.id, Epoch: e.epoch, Gen: gen}
	err := e.asm.jsa.completeCleanupAndResolve(root, cur, rseq, mqttSweptDuty{Ord: 1},
		mqttNewInflightNonce(), "invented")
	if err == nil {
		t.Fatal("a cleanup completed with an outcome this broker does not write")
	}
	if !strings.Contains(err.Error(), "state") && !strings.Contains(err.Error(), "outcome") {
		t.Fatalf("refused for the wrong reason: %v", err)
	}
}

// TestTheEndingRuleBindsToItsOwnResource is the wrong-resource fixture, pinned so no other
// validator can mask the binding.
//
// The batch carries a completion for resource A that is independently valid at its own CAS
// expectation, and a terminal duty continuation for resource B — which EXISTS, stands
// cleanup-INCOMPLETE, holds a valid pending cleanup duty at the expectation the continuation
// names, and has NO completion member of its own. Every member passes its own validator; B cannot
// support its own ending; only the resource binding can reject the pairing.
func TestTheEndingRuleBindsToItsOwnResource(t *testing.T) {
	e, cleanup := testNewEnv(t, "client-f105-ending-ab")
	defer cleanup()

	// TWO resources in one generation, each with its own pending cleanup duty.
	gen, enrolled := testDiscardingClose(t, e, "src-a", "src-b")
	a, b := enrolled[0], enrolled[1]

	// A is driven to an authorized cleanup, so its completion member is independently legal.
	if !testSweepUntil(t, e, func() bool {
		cur, _, _ := e.asm.jsa.loadOutboundResource(e.id, e.epoch, gen, a.Inc)
		return cur != nil && cur.State != mqttResourceLive
	}) {
		t.Fatal("resource A never reached an authorized cleanup")
	}
	curA, seqA, _ := e.asm.jsa.loadOutboundResource(e.id, e.epoch, gen, a.Inc)
	if curA.State != mqttResourceDeleteAuthorized {
		t.Skipf("resource A completed in one visit (state %d), so there is no authorized state to "+
			"compose A's completion from", curA.State)
	}

	curB, _, _ := e.asm.jsa.loadOutboundResource(e.id, e.epoch, gen, b.Inc)
	if curB == nil || curB.State == mqttResourceCleanupComplete {
		t.Fatalf("resource B is not cleanup-incomplete: %+v", curB)
	}
	led, _, _ := e.asm.jsa.loadGenLedger(e.id, e.epoch, gen)
	var ordB, seqB uint64
	for i := uint64(1); i <= led.SealedHi; i++ {
		d, sq, _ := e.asm.jsa.loadDutyEntryAt(e.id, e.epoch, gen, i)
		if d != nil && d.Ref == b.Inc && d.Kind == mqttDutyCleanup {
			ordB, seqB = i, sq
			break
		}
	}
	if ordB == 0 {
		t.Fatal("resource B has no pending cleanup duty")
	}

	// THE PAIRING: A's completion, B's ending.
	nextA := *curA
	nextA.State, nextA.Outcome = mqttResourceCleanupComplete, mqttCleanupGone
	abody, merr := json.Marshal(&nextA)
	if merr != nil {
		t.Fatalf("marshalling A's completion: %v", merr)
	}
	dB, _, _ := e.asm.jsa.loadDutyEntryAt(e.id, e.epoch, gen, ordB)
	dbody, berr := mqttResolvedDutyBody(dB, string(mqttCleanupGone))
	if berr != nil {
		t.Fatalf("composing B's ending: %v", berr)
	}
	al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
	idHash := getHash(e.id)
	txn := mqttNewInflightNonce()
	_, err := e.asm.jsa.commitAuthorityTransition(&mqttAuthorityTransition{
		Attempt: &mqttTransitionAttempt{
			ID: e.id, Epoch: e.epoch, Txn: txn, Scope: gen, Op: "op-" + txn,
			Kind: mqttTransitionDisposeResource, PrevTxn: al.rec.OwnerTxn, Rev: al.rec.Rev + 1,
			Gen: al.rec.Gen, Tenure: al.rec.Tenure, OwnerTxn: al.rec.OwnerTxn,
		},
		Prev: al.rec, PrevSeq: al.seq,
		Auth: &mqttOutboundAuthority{
			ID: e.id, Epoch: e.epoch, Gen: al.rec.Gen, Tenure: al.rec.Tenure,
			State: al.rec.State, Rev: al.rec.Rev + 1, Txn: txn, OwnerTxn: al.rec.OwnerTxn,
			Life: mqttLifeOf(al.rec),
		},
		Extra: []mqttTransitionMember{
			{subj: mqttResourceSubject(idHash, gen, a.Inc), expect: seqA, body: abody},
			{subj: mqttDutySubject(idHash, gen, ordB), expect: seqB, body: dbody},
		},
	})
	if err == nil {
		t.Fatal("a terminal duty for resource B was earned by a completion for resource A")
	}
	if !strings.Contains(err.Error(), "cleanup duty") {
		t.Fatalf("refused for the wrong reason: %v", err)
	}
}
