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
	"testing"
)

// The whole claim of issue #107, exercised end to end against a real store.
//
// Every other test here proves one rule. This one proves they COMPOSE, which is the only
// thing that matters to a client: an obligation admitted before a retirement survives the
// retirement, keeps the resources it needs to finish, finishes, and only then lets those
// resources go. Each earlier lane in this subsystem had correct pieces and no demonstration
// that the pieces added up.

// TestObligationSurvivesRetirementAndCompletes walks two obligations from admission, through a
// closure while both are outstanding, to settlement: a QoS 1 one, whose copy must outlive it and only
// then go, and a stored QoS 2 one, which completes its whole protocol under the closed
// authority on an action acquired before the closure.
func TestObligationSurvivesRetirementAndCompletes(t *testing.T) {
	e, done := testNewEnv(t, "f105-lifecycle")
	defer done()

	// (1) A serving authority, and a source consumer beside the obligations.
	auth, _ := e.bootstrap(t, "txn-1")
	testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)

	// (2) ADMIT the QoS 1 obligation, which depends on the copy it replays, in one transaction; and the
	// stored QoS 2 one.
	replayed, incCopy := testAdmitStored(t, e, "replayed", 7, 1)
	const storedPI = uint16(8)
	stored, _, _, _ := testAdmitQoS(t, e, "txn-stored", storedPI, 2)

	// (3) ACQUIRE an action on a specific connection. Its binding is what a completion
	// resolves against later, and it is never rewritten.
	bind := mqttBindConnection(4242)
	act := &mqttOutboundAction{
		ID: e.id, Epoch: e.epoch, Gen: testGen, Nonce: stored, Acq: 1,
		Kind: mqttActionPublish, PI: storedPI,
		Run: bind.run, Conn: bind.conn, Tenure: auth.Tenure, AcqTxn: "txn-acq",
	}
	serving := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
	acq, err := mqttAcquireActionsTransition(serving.rec, serving.seq, "txn-acq", "op-acq", []*mqttOutboundAction{act})
	if err != nil {
		t.Fatalf("assembling the acquisition failed: %v", err)
	}
	acq.Extra = append(acq.Extra, testTokenMember(t, e, act.Gen, act))
	if _, err := e.asm.jsa.commitAuthorityTransition(testEnrolClosing(t, e, acq)); err != nil {
		t.Fatalf("the acquisition was refused: %v", err)
	}

	// (3b) THE ROUTE THAT ENDS THE CONSUMER DECIDES, while the generation still serves (issue #107
	// 7c-lc): a consumer is retired only on such a decision, and the decision is taken under the
	// serving entitlement. Retirement then continues under whatever authority stands, here the
	// CLOSED one.
	if _, derr := e.asm.jsa.opRequestDisposal(&mqttRequestDisposalRequest{
		ID: e.id, Epoch: e.epoch, Txn: "txn-disp-dec", Gen: testGen, Inc: "inc-src",
		Reason: mqttDisposalUnsubscribed, Entitlement: mqttOutboundEntitlement{Gen: testGen, Tenure: auth.Tenure},
	}); derr != nil {
		t.Fatalf("disposing of the consumer was refused: %v", derr)
	}
	pre := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)

	// (4) RETIREMENT WINS. The generation is closed while both obligations are outstanding and
	// the stored one's action is still executing.
	closing := testClosure(e, pre.rec, pre.seq, "txn-close")
	if _, err := e.asm.jsa.commitAuthorityTransition(testEnrolClosing(t, e, closing)); err != nil {
		t.Fatalf("the closure was refused: %v", err)
	}

	// (5) THE OBLIGATIONS AND THEIR RESOURCES SURVIVED. This is the assertion the whole
	// finding is about.
	obs, err := e.asm.enumerateGenerationObligations(e.id, e.epoch, testGen)
	if err != nil {
		t.Fatalf("enumerating the closed generation's obligations failed: %v", err)
	}
	if obs.unreadableExchanges != 0 || obs.unreadableOther != 0 {
		t.Fatalf("the closed generation reports %d unreadable exchanges and %d other "+
			"unreadable records", obs.unreadableExchanges, obs.unreadableOther)
	}
	survived := map[string]*mqttOutboundExchange{}
	for _, x := range obs.exchanges {
		survived[x.Nonce] = x
	}
	if len(obs.exchanges) != 2 || survived[replayed] == nil || survived[stored] == nil {
		t.Fatalf("the admitted exchanges did not both survive the closure: %d found", len(obs.exchanges))
	}
	if len(obs.actions) != 1 || obs.actions[0].Acq != 1 {
		t.Fatalf("the acquired action did not survive the closure: %d found", len(obs.actions))
	}
	copyOwner, _ := testBoundaryLoadResource(t, e, incCopy)
	if len(copyOwner.Deps) != 1 || copyOwner.Deps[0].Nonce != replayed {
		t.Fatalf("the copy is needed by %v after the closure, want the admitted obligation", copyOwner.Deps)
	}
	if mqttResourceDeletable(copyOwner) {
		t.Fatal("the copy became deletable while the obligation still depends on it")
	}
	if consumer, _ := testBoundaryLoadResource(t, e, "inc-src"); consumer.State != mqttResourceLive {
		t.Fatalf("the closure moved the consumer to state %d", consumer.State)
	}

	// (6) COMPLETION STILL WORKS under the closed authority. New work does not.
	al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
	if al.status != mqttOutboundValid || al.rec.State != mqttAuthorityClosed {
		t.Fatalf("the authority is not closed (status %v)", al.status)
	}
	xch := survived[stored]
	for _, op := range []mqttCompletionOp{mqttOpExecuteAcquired, mqttOpObserveAck} {
		v, cerr := mqttCompletionAllowed(mqttCompletionInput{Op: op, Auth: al.rec, Exchange: xch})
		if cerr != nil || v != mqttCompletionProceed {
			t.Fatalf("operation %d on a surviving obligation was %d (%v), want PROCEED", op, v, cerr)
		}
	}
	if v, _ := mqttCompletionAllowed(mqttCompletionInput{
		Op: mqttOpAcquireMore, Auth: al.rec, Exchange: xch,
	}); v != mqttCompletionRefuse {
		t.Fatalf("new work was permitted under a closed authority (%d)", v)
	}

	// (7) THE PROTOCOL RUNS TO ITS END, DURABLY, under the closed authority.
	//
	// Each move is an arbitrated transition that CASes the exchange record beside its slot: PUBREC
	// transfers ownership to the client, the release becomes owed, and PUBCOMP arrives while the
	// action acquired in (3) can still execute.
	for _, step := range []struct {
		to  mqttExchangePhase
		why string
	}{
		{mqttExchangePubRecObserved, "PUBREC"},
		{mqttExchangeTerminalPendingDrain, "PUBCOMP with output still outstanding"},
	} {
		authNow := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
		if authNow.status != mqttOutboundValid || authNow.rec.State != mqttAuthorityClosed {
			t.Fatalf("the authority stopped being closed before %s", step.why)
		}
		if _, cerr := testAdvanceLive(t, &e.asm.jsa, e.id, e.epoch, testGen, stored, step.to); cerr != nil {
			t.Fatalf("the advance for %s was refused under the closed authority: %v", step.why, cerr)
		}
		got, _ := testLoadExchange(t, e, testGen, stored)
		if got.Phase != step.to {
			t.Fatalf("after %s the exchange stands at phase %d, want %d", step.why, got.Phase, step.to)
		}
	}
	// A SECOND PUBCOMP CHANGES NOTHING. The relation is strictly forward, so the exchange
	// cannot be moved back to an earlier phase to be re-charged and re-emitted.
	cur, curSeq := testLoadExchange(t, e, testGen, stored)
	authNow := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
	if _, aerr := mqttAdvanceExchangeTransition(authNow.rec, authNow.seq, "txn-adv-back", "op-adv",
		cur, curSeq, mqttExchangePublish); aerr == nil {
		t.Fatalf("a terminal-pending-drain exchange was moved back to its publish phase")
	}
	xch = cur

	// The action is still outstanding, so terminal evidence does NOT release yet.
	if v, _ := mqttCompletionAllowed(mqttCompletionInput{
		Op: mqttOpReleaseTerminal, Auth: al.rec, Exchange: xch, Outstanding: true,
	}); v != mqttCompletionAwaitDrain {
		t.Fatalf("a terminal exchange with outstanding output was %d, want AWAIT DRAIN", v)
	}

	// (8) Once the action's output is over, release.
	if v, _ := mqttCompletionAllowed(mqttCompletionInput{
		Op: mqttOpReleaseTerminal, Auth: al.rec, Exchange: xch, Outstanding: false,
	}); v != mqttCompletionProceed {
		t.Fatalf("a drained terminal exchange was not releasable under a closed authority (%d)", v)
	}

	// THE DRAIN IS RECORDED DURABLY: the holder's token is cleared in the batch that ends the
	// exchange.
	if _, cerr := testAdvanceLive(t, &e.asm.jsa, e.id, e.epoch, testGen, stored, mqttExchangeTerminal); cerr != nil {
		t.Fatalf("recording the completed drain was refused: %v", cerr)
	}

	// (9) THE QoS 1 OBLIGATION ENDS TOO, on its PUBACK, and only now may its copy go: the manifest is
	// closed over the stored ending, the edge released, the owner sealed and its deletion authorized, all
	// under the CLOSED authority, which is when this work actually runs.
	if _, cerr := testAdvanceLive(t, &e.asm.jsa, e.id, e.epoch, testGen, replayed, mqttExchangeTerminal); cerr != nil {
		t.Fatalf("the PUBACK was refused under the closed authority: %v", cerr)
	}
	if r, _ := testBoundaryLoadResource(t, e, incCopy); len(r.Deps) != 1 {
		t.Fatalf("the ending changed the copy's dependents to %v: only a release removes an edge", r.Deps)
	}
	testSealCopy(t, e, incCopy)
	if err := testReleaseDependency(t, e, incCopy, replayed, "txn-rel"); err != nil {
		t.Fatalf("releasing the copy from its ended obligation was refused: %v", err)
	}
	if r, _ := testBoundaryLoadResource(t, e, incCopy); len(r.Deps) != 0 {
		t.Fatalf("the copy is still needed by %v after its only obligation ended", r.Deps)
	}

	for _, inc := range []string{"inc-src", incCopy} {
		// Through the paired production operation: the authorization retires the name in the
		// same batch (issue #107 7c-lc).
		if _, cerr := e.asm.jsa.opAuthorizeDeletion(e.id, e.epoch, "txn-disp-"+inc, "op-disp-"+inc,
			testGen, inc); cerr != nil {
			t.Fatalf("authorizing %q's deletion after completion was refused: %v", inc, cerr)
		}
		authNow = e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
		if authNow.status != mqttOutboundValid {
			t.Fatalf("the authority does not load back after %q's disposal", inc)
		}
		if authNow.rec.State != mqttAuthorityClosed {
			t.Fatalf("disposing %q reopened the authority to state %d", inc, authNow.rec.State)
		}
		fmsg, _ := e.asm.jsa.loadLastMsgFor(mqttSessStreamName,
			mqttResourceSubject(getHash(e.id), testGen, inc))
		fin, _ := mqttDecodeOutboundResource(fmsg.Data, e.id, e.epoch, testGen, inc)
		if !mqttResourceDeletable(fin) {
			t.Fatalf("resource %q is not deletable after its obligation completed: state %d", inc, fin.State)
		}
	}
}

// TestClosureBeforeAdmissionRefusesTheObligation is the other ordering, and it must come
// out the opposite way: an admission that arrives after closure wins nothing.
//
// Together with the test above this is the whole boundary — admitted-before survives,
// admitted-after is refused — and it is the pair that makes "no admission after closure"
// mean something rather than being asserted.
func TestClosureBeforeAdmissionRefusesTheObligation(t *testing.T) {
	e, done := testNewEnv(t, "f105-lifecycle-race")
	defer done()

	auth, _ := e.bootstrap(t, "txn-1")
	m, mSeq := testRetainedMaterialize(t, e, auth, "pay-1", "inc-1", []byte("stored"), 1)

	// The admission is composed against the authority as it stands, and the closure lands first.
	closed := false
	hook := func(_ *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
		if !closed {
			closed = true
			al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
			closing := testClosure(e, al.rec, al.seq, "txn-close")
			if _, err := e.asm.jsa.commitAuthorityTransition(testEnrolClosing(t, e, closing)); err != nil {
				t.Errorf("the closure was refused: %v", err)
			}
		}
		return send()
	}
	e.asm.jsa.testTransitionCommit.Store(&hook)
	reg := testRetainedRegister(7, m)
	_, err := e.asm.jsa.opAdmitRetained(&mqttAdmitRetainedRequest{
		ID: e.id, Epoch: e.epoch, Txn: "txn-late", Op: "op-late",
		Gen: auth.Gen, Tenure: auth.Tenure, Register: reg, Manifest: m, ManifestSeq: mSeq,
	})
	e.asm.jsa.testTransitionCommit.Store(nil)
	if err == nil {
		t.Fatalf("an obligation was admitted AFTER its generation closed")
	}
	if !closed {
		t.Fatalf("the admission was refused before the closure landed: %v", err)
	}

	// And it left nothing: no exchange, no register, no marker, and no dependency the
	// cleanup would then wait on forever.
	regSubj := mqttInflightSubject(getHash(e.id), testGen, 7)
	for name, subj := range map[string]string{
		"register": regSubj,
		"marker":   regSubj + "." + mqttInflightMarkerSuffix,
		"exchange": mqttExchangeSubject(getHash(e.id), testGen, reg.Lin),
	} {
		if _, err := e.asm.jsa.loadLastMsgFor(mqttSessStreamName, subj); err == nil {
			t.Fatalf("the refused post-closure admission installed its %s", name)
		}
	}
	if got, _ := testBoundaryLoadResource(t, e, "inc-1"); len(got.Deps) != 0 {
		t.Fatalf("the refused admission left %v depending on the resource, which would block "+
			"cleanup forever for an obligation that does not exist", got.Deps)
	}
}

// testLoadExchange reads one exchange as it durably stands, with the sequence an advance
// must CAS against. Read back rather than remembered: a phase advance conditioned on a
// sequence a caller held from earlier would overwrite whatever happened in between.
func testLoadExchange(t *testing.T, e *testOutboundEnv, gen, nonce string) (*mqttOutboundExchange, uint64) {
	t.Helper()
	msg, err := e.asm.jsa.loadLastMsgFor(mqttSessStreamName,
		mqttExchangeSubject(getHash(e.id), gen, nonce))
	if err != nil {
		t.Fatalf("loading exchange %q: %v", nonce, err)
	}
	x, derr := mqttDecodeOutboundExchange(msg.Data, e.id, e.epoch, gen, nonce)
	if derr != nil {
		t.Fatalf("decoding exchange %q: %v", nonce, derr)
	}
	return x, msg.Sequence
}

// TestATruncatedCensusIsNotACensus is round I-6's finding applied to the obligation census.
//
// Capacity counts custody from this enumeration. A census that stops where it cannot read
// UNDER-counts, and an under-count admits a delivery past Receive Maximum while the client still
// holds the exchange this broker never saw — the fail-open direction of reading part of the
// answer as the whole of it. Since issue #114 the census is the generation's inventory [Lo, Hi], so the
// unreadable part is the inventory's root, the ledger.
func TestATruncatedCensusIsNotACensus(t *testing.T) {
	e, done := testNewEnv(t, "f105-census-truncated")
	defer done()
	e.bootstrap(t, "txn-1")
	jsa := &e.asm.jsa
	ledSubj := mqttGenLedgerSubject(getHash(e.id), testGen)
	if _, err := jsa.storeMsg(ledSubj, -1, []byte(`{"id":"nonsense"`)); err != nil {
		t.Fatalf("planting the unreadable ledger: %v", err)
	}
	if _, err := e.asm.enumerateGenerationObligations(e.id, e.epoch, testGen); err == nil {
		t.Fatalf("an inventory whose ledger cannot be read was read as this generation's whole obligation census")
	}

	led := &mqttGenLedger{ID: e.id, Epoch: e.epoch, Gen: testGen, State: mqttGenLedgerOpen, Lo: 1, Del: 1}
	body, _ := json.Marshal(led)
	if _, err := jsa.storeMsg(ledSubj, -1, body); err != nil {
		t.Fatalf("restoring an empty ledger: %v", err)
	}
	if _, err := e.asm.enumerateGenerationObligations(e.id, e.epoch, testGen); err != nil {
		t.Fatalf("a complete answer holding nothing was refused: %v", err)
	}
}
