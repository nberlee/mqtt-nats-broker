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
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// testAbandonStored admits one stored QoS 2 delivery an earlier send may have put on the wire: its
// unsent marker is gone, its entry transmitted, its exchange unanswered. A successful PUBREC answers
// only such a delivery, so the abandoned exchange a PUBREC reaches is a stored one.
func testAbandonStored(t *testing.T, clientID string) *testAbandonFix {
	t.Helper()
	e := testNewInflightEnv(t, clientID)
	testReadyForRealPubRelDelivery(t, e)
	return testAbandonStoredOn(t, e)
}

// testAbandonStoredOn is testAbandonStored on a session already serving.
func testAbandonStoredOn(t *testing.T, e *testInflightEnv) *testAbandonFix {
	t.Helper()
	pi := e.trackStored(t, 2)
	e.sess.mu.Lock()
	subject, gen := mqttInflightSubject(e.sess.idHash, e.sess.gen, pi), e.sess.gen
	e.sess.mu.Unlock()
	cur, _, err := e.asm.loadInflightRecord(subject)
	if err != nil || cur == nil || cur.State != mqttInflightPublish || !cur.selfContained() {
		t.Fatalf("the fixture must be a stored delivery's publish register: %+v (%v)", cur, err)
	}
	ml := e.asm.jsa.loadOccupantMarkerLoad(subject)
	if err := e.asm.deleteInflightMarker(mqttMarkerCallerSender, subject, ml.seq, true); err != nil {
		t.Fatalf("deleting the marker (the transmission's intent delete): %v", err)
	}
	e.sess.mu.Lock()
	ent := e.sess.pendingPublish[pi]
	if ent != nil {
		ent.transmitted = true
	}
	e.sess.mu.Unlock()
	if ent == nil || ent.ev.lin != cur.Lin {
		t.Fatalf("fixture: the stored delivery's entry must stand: %+v", ent)
	}
	testCustodyRM1(t, e.sess)
	return &testAbandonFix{testWithdrawFix: &testWithdrawFix{
		e: e, pi: pi, subject: subject, gen: gen, lin: cur.Lin, nonce: cur.Nonce}}
}

// storedAbandonment is the abandonment decision of a testAbandonStored delivery, as its driver owns it.
func (f *testAbandonFix) storedAbandonment(t *testing.T) *mqttRetainedAbandonment {
	t.Helper()
	ent, ok := f.e.c.outboundEntitlement()
	reg, _ := f.register(t)
	if !ok || reg == nil {
		t.Fatalf("fixture: nothing to abandon under: entitled=%v register=%+v", ok, reg)
	}
	f.e.sess.mu.Lock()
	inc := f.e.sess.pendingPublish[f.pi].retainedInc
	f.e.sess.mu.Unlock()
	return &mqttRetainedAbandonment{c: f.e.c, inc: inc, ev: mqttDenyEvidence{
		Gen: f.gen, Tenure: ent.Tenure, Subject: f.subject, Nonce: f.nonce, Lin: f.lin, PI: f.pi,
		Reason: mqttAbandonReasonACLDeny, Payload: reg.Payload}}
}

// denyStored abandons a testAbandonStored delivery through the production steps, on this goroutine.
func (f *testAbandonFix) denyStored(t *testing.T) {
	t.Helper()
	a := f.storedAbandonment(t)
	testCustodyEventually(t, "the stored delivery's abandonment settled", func() bool {
		step := f.e.sess.stepRetainedAbandonment(a)
		if step == mqttRetainedAbandonPassed {
			t.Fatal("fixture: the abandonment passed to another owner")
		}
		return step == mqttRetainedAbandonSettled
	})
	f.requireAbandoned(t)
	testAwaitReclaimIdle(t, f.e.sess)
}

// testAwaitReclaimIdle waits until the session's copy reclamation has nothing left to do: its steps
// write the authority record, which a test that composes a transition itself must not race.
func testAwaitReclaimIdle(t *testing.T, sess *mqttSession) {
	t.Helper()
	testCustodyEventually(t, "the copies' reclamation is idle", func() bool {
		rc := &sess.retainedReclaim
		rc.mu.Lock()
		defer rc.mu.Unlock()
		return !rc.running && len(rc.pending) == 0
	})
}

// testAbandonedDelivery is an abandoned, unanswered delivery at qos: a shared one, whose source its
// member handed back, at QoS 1, and a stored one at QoS 2.
func testAbandonedDelivery(t *testing.T, clientID string, qos byte) *testAbandonFix {
	t.Helper()
	if qos == 2 {
		f := testAbandonStored(t, clientID)
		f.denyStored(t)
		return f
	}
	f := testAbandonAdmitted(t, clientID, qos)
	if f.deny() != mqttAbandonDone {
		t.Fatal("fixture: the deny did not land")
	}
	return f
}

func testUnitCAbandonedBinding(t *testing.T, f *testAbandonFix) *mqttAllocationAckBinding {
	t.Helper()
	f.e.sess.mu.Lock()
	defer f.e.sess.mu.Unlock()
	b := f.e.sess.abandonedAcks[mqttAbandonedAckIndex{gen: f.gen, pi: f.pi}]
	if b == nil {
		t.Fatal("no ACK-only binding after abandonment")
	}
	return b
}

// M-C4: installation after removal loses the observable handoff invariant.
// M-C12: nonce/lineage/PI/QoS/acquisition mismatch must fail before a downstream CAS.
func TestUnitCAbandonedAckBindingHandoff(t *testing.T) {
	f := testAbandonAdmitted(t, "c2-binding", 1)
	sess := f.e.sess
	seen := false
	sess.mu.Lock()
	sess.testAbandonedAckInstalled = func() {
		seen = true
		if sess.pendingPublish[f.pi] == nil ||
			sess.cpending[testSharedSrcDur][f.sseq] != f.pi ||
			sess.abandonedAcks[mqttAbandonedAckIndex{gen: f.gen, pi: f.pi}] == nil {
			t.Error("binding must be installed while both scheduling links still stand")
		}
	}
	sess.mu.Unlock()
	if f.deny() != mqttAbandonDone || !seen {
		t.Fatal("abandonment did not reach the install-before-removal boundary")
	}
	b := testUnitCAbandonedBinding(t, f)
	rec, _ := f.register(t)
	for _, change := range []func(*mqttInflightRecord){
		func(r *mqttInflightRecord) { r.Nonce = mqttNewInflightNonce() },
		func(r *mqttInflightRecord) { r.Lin = mqttNewInflightNonce() },
		func(r *mqttInflightRecord) { r.QoS = 2 },
		func(r *mqttInflightRecord) { r.PI++ },
		func(r *mqttInflightRecord) { r.Seq++ },
	} {
		other := *rec
		change(&other)
		if b.matchesRecord(&other) {
			t.Fatalf("accepted mismatched allocation: %+v", other)
		}
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if sess.pendingPublish[f.pi] != nil || sess.cpending[b.dur][b.seq] != 0 {
		t.Fatal("abandonment retained actionable scheduling links")
	}
	for _, change := range []func(*mqttAllocationAckBinding){
		func(v *mqttAllocationAckBinding) { v.nonce = mqttNewInflightNonce() },
		func(v *mqttAllocationAckBinding) { v.ev.lin = mqttNewInflightNonce() },
		func(v *mqttAllocationAckBinding) { v.qos = 2 },
		func(v *mqttAllocationAckBinding) { v.name.pi++ },
		func(v *mqttAllocationAckBinding) { v.acq++ },
		func(v *mqttAllocationAckBinding) { v.epoch += "-other" },
		func(v *mqttAllocationAckBinding) { v.sess = &mqttSession{} },
		func(v *mqttAllocationAckBinding) { v.name.gen += "-other" },
		func(v *mqttAllocationAckBinding) { v.name.subject += ".other" },
		func(v *mqttAllocationAckBinding) { v.dur += "-other" },
		func(v *mqttAllocationAckBinding) { v.seq++ },
	} {
		other := *b
		change(&other)
		if sess.removeAbandonedAckLocked(&other) {
			t.Fatal("a different identity removed the binding")
		}
	}
	before := sess.receiveMaxOccupancyLocked()
	sess.retrackPublishLocked(nil, f.pi, mqttAckSnapshot(b))
	if sess.pendingPublish[f.pi] != nil || sess.cpending[b.dur][b.seq] != 0 ||
		sess.receiveMaxOccupancyLocked() != before {
		t.Fatal("pre-intent rollback restored PUBLISH or added a charge")
	}
	if !sess.removeAbandonedAckLocked(b) || sess.removeAbandonedAckLocked(b) {
		t.Fatal("exact identity removal was not a single compare-delete")
	}
}

// M-C4 reaches the real handler with no PUBLISH entry; M-C6/M-C7 require the actual
// abandoned-origin atomic arrow. These are substrate checks, not full T-C3..T-C8.
func TestUnitCAbandonedAckHandler(t *testing.T) {
	for _, tc := range []struct {
		name   string
		qos    byte
		pubrec bool
		reason byte
		phase  mqttExchangePhase
	}{
		// The PUBACK answers a shared delivery, whose source stays handed back to its group; the
		// PUBRECs answer a stored one, which has no source.
		{"puback", 1, false, mqttReasonSuccess, mqttExchangeTerminal},
		{"failed-pubrec", 2, true, 0x80, mqttExchangeRejected},
		{"pubrec", 2, true, mqttReasonSuccess, mqttExchangePubRecObserved},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := testAbandonedDelivery(t, "c2-handler-"+tc.name, tc.qos)
			b := testUnitCAbandonedBinding(t, f)
			var advanced atomic.Int32
			f.e.asm.mu.Lock()
			f.e.asm.testAckAdvance = func(req *mqttAdvanceExchangeAckRequest,
				write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
				if req.To == tc.phase && req.Register.State == mqttInflightDeliveryAbandoned &&
					b.matchesRecord(req.Register) {
					advanced.Add(1)
				}
				return write()
			}
			f.e.asm.testInflightSourceAck = func(reply string) error {
				if !mqttSourceAckReplyBinds(reply, mqttStreamName, b.dur, b.seq) {
					t.Error("terminal settlement used a foreign reply")
				}
				return errors.New("source confirmation unavailable")
			}
			f.e.asm.mu.Unlock()
			if err := f.e.c.mqttProcessPublishReceived(f.pi, tc.pubrec, tc.reason); err != nil {
				t.Fatal(err)
			}
			if advanced.Load() == 0 || f.exchange(t).Phase != tc.phase {
				t.Fatal("bound packet did not advance the exact abandoned exchange")
			}
			if tc.phase != mqttExchangePubRecObserved {
				testCustodyEventually(t, "exact ended binding removed", func() bool {
					f.e.sess.mu.Lock()
					defer f.e.sess.mu.Unlock()
					return f.e.sess.abandonedAcks[b.index()] == nil
				})
			}
			if mqttAckSnapshot(b).jsAckSubject != _EMPTY_ {
				t.Fatal("protocol carrier exposed a source ACK handle")
			}
		})
	}
}

// M-C12 is measured at the binding decision and at handler entry, without a
// downstream transition guard masking acceptance of the wrong allocation.
//
// The abandoned delivery is a stored QoS 2 one: the QoS-mismatched acknowledgement is a PUBACK, and
// the one its binding answers is a PUBREC (a refused one, which would end it).
func TestUnitCAbandonedAckRefusesReuse(t *testing.T) {
	f := testAbandonedDelivery(t, "c2-reuse", 2)
	b := testUnitCAbandonedBinding(t, f)
	if err := f.e.c.mqttProcessPubAck(f.pi); err != nil {
		t.Fatal(err)
	}
	if f.exchange(t).Phase != mqttExchangeDeliveryAbandoned {
		t.Fatal("QoS-mismatched ACK advanced the exchange")
	}
	f.e.sess.mu.Lock()
	occupant := &mqttPending{regNonce: mqttNewInflightNonce(), ev: testPendingEv(f.e.sess.gen, mqttNewInflightNonce()), regForeign: true}
	f.e.sess.pendingPublish[f.pi] = occupant
	got, _ := f.e.sess.resolveAbandonedAckLocked(f.pi, mqttAckArrival{Packet: mqttPacketPubRec, Reason: mqttReasonUnspecifiedError})
	f.e.sess.mu.Unlock()
	if got != nil {
		t.Fatal("ACK-only index overrode a reused PI")
	}
	if err := f.e.c.mqttProcessPubRec(f.pi, mqttReasonUnspecifiedError); err != nil {
		t.Fatal(err)
	}
	if f.exchange(t).Phase != mqttExchangeDeliveryAbandoned {
		t.Fatal("reuse advanced the abandoned exchange")
	}
	f.e.sess.mu.Lock()
	if f.e.sess.pendingPublish[f.pi] != occupant {
		t.Error("handler removed the reused occupant")
	}
	delete(f.e.sess.pendingPublish, f.pi)
	f.e.sess.mu.Unlock()
	rec, seq := f.register(t)
	var advances atomic.Int32
	f.e.asm.mu.Lock()
	f.e.asm.testAckAdvance = func(*mqttAdvanceExchangeAckRequest, func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		advances.Add(1)
		return mqttOpOutcome{}, errors.New("unexpected advance")
	}
	f.e.asm.mu.Unlock()
	for _, change := range []func(*mqttInflightRecord){
		func(r *mqttInflightRecord) { r.Nonce = mqttNewInflightNonce() },
		func(r *mqttInflightRecord) { r.Lin = mqttNewInflightNonce() },
		func(r *mqttInflightRecord) { r.QoS = 1 },
		func(r *mqttInflightRecord) { r.PI++ },
	} {
		other := *rec
		change(&other)
		if b.matchesRecord(&other) {
			t.Fatal("binding accepted a forged occupant")
		}
		f.e.asm.mu.Lock()
		f.e.asm.testInflightLoad = func(string) (*mqttInflightRecord, *StoredMsg, error) {
			return &other, &StoredMsg{Sequence: seq}, nil
		}
		f.e.asm.mu.Unlock()
		if err := f.e.c.mqttProcessPubRec(f.pi, mqttReasonUnspecifiedError); err != nil {
			t.Fatal(err)
		}
		if advances.Load() != 0 {
			t.Fatal("bound handler attempted to advance a mismatched occupant")
		}
	}
	f.e.asm.mu.Lock()
	f.e.asm.testInflightLoad = nil
	f.e.asm.mu.Unlock()
}

// M-C6: terminal release must enter the acknowledged-terminal arrow from abandoned.
// M-C7: direct intent must enter the successful-PUBREC arrow from abandoned.
// The abandoned delivery is a stored QoS 2 one, so its terminal release is the refused-PUBREC arrow
// (Rejected); each arrow is taken on a fixture of its own.
func TestUnitCAbandonedAckDirectArrows(t *testing.T) {
	for _, terminal := range []bool{true, false} {
		f := testAbandonedDelivery(t, "c2-direct-"+map[bool]string{true: "terminal", false: "intent"}[terminal], 2)
		ack := mqttAckSnapshot(testUnitCAbandonedBinding(t, f))
		if terminal {
			if !f.e.sess.attemptTerminalRegisterRelease(f.e.c, f.pi, ack.slot, true) ||
				f.exchange(t).Phase != mqttExchangeRejected {
				t.Fatal("terminal release treated abandonment as no work")
			}
		} else if f.e.sess.intendPubRelSlot(f.e.c, ack) != mqttPubRelIntentConfirmed ||
			f.exchange(t).Phase != mqttExchangePubRecObserved {
			t.Fatal("abandoned origin did not record intent")
		}
	}
}

// M-C8 retries a positively unanswered abandoned origin. M-C44 retains the exact
// resolver on refusal; M-C46 retains it after a failed shutdown-final attempt.
func TestUnitCIntentRefusalAndFinalSettlement(t *testing.T) {
	f := testAbandonedDelivery(t, "c2-owed", 2)
	ack := mqttAckSnapshot(testUnitCAbandonedBinding(t, f))
	f.e.s.closeWillDispatch() // Inject admission refusal without stopping JetStream.
	var failing atomic.Bool
	var attempts atomic.Int32
	failing.Store(true)
	f.e.asm.mu.Lock()
	f.e.asm.testAuthorityContentionWait = func(time.Duration) {}
	f.e.asm.testAckAdvance = func(req *mqttAdvanceExchangeAckRequest,
		write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		attempts.Add(1)
		if failing.Load() {
			return mqttOpOutcome{}, errors.New("positively pre-intent failure")
		}
		return write()
	}
	f.e.asm.mu.Unlock()
	f.e.sess.scheduleIntentResolution(nil, f.pi, ack)
	f.e.sess.scheduleIntentResolution(nil, f.pi, ack)
	f.e.s.owedIntentsMu.Lock()
	if len(f.e.s.owedIntents) != 1 {
		f.e.s.owedIntentsMu.Unlock()
		t.Fatal("admission refusal lost or duplicated the resolver")
	}
	var owner *mqttIntentResolution
	for _, r := range f.e.s.owedIntents {
		owner = r
	}
	f.e.s.owedIntentsMu.Unlock()
	f.e.s.finishOwedIntents()
	f.e.s.owedIntentsMu.Lock()
	retained := f.e.s.owedIntents[owner.key] == owner && !owner.running
	f.e.s.owedIntentsMu.Unlock()
	if !retained || attempts.Load() == 0 || f.exchange(t).Phase != mqttExchangeDeliveryAbandoned {
		t.Fatal("failed final attempt lost its exact owner or failed to retry the abandoned origin")
	}
	// Unreadability is not a terminal classification either.
	base := testRealBaseLoad(f.e)
	f.e.asm.mu.Lock()
	f.e.asm.testInflightLoad = func(string) (*mqttInflightRecord, *StoredMsg, error) {
		return nil, nil, errors.New("unreadable")
	}
	f.e.asm.mu.Unlock()
	f.e.s.finishOwedIntents()
	f.e.s.owedIntentsMu.Lock()
	retained = f.e.s.owedIntents[owner.key] == owner
	f.e.s.owedIntentsMu.Unlock()
	if !retained {
		t.Fatal("unreadable final attempt detached its owner")
	}
	f.e.asm.mu.Lock()
	f.e.asm.testInflightLoad = base
	f.e.asm.mu.Unlock()
	failing.Store(false)
	f.e.s.finishOwedIntents()
	if f.exchange(t).Phase != mqttExchangePubRecObserved {
		t.Fatal("shutdown did not durably retain successful PUBREC without a second ACK")
	}
	rec, _ := f.register(t)
	if rec == nil || rec.State != mqttInflightPubRelReady {
		t.Fatal("shutdown did not record the owed intent with its canonical PUBREL")
	}
	f.e.s.owedIntentsMu.Lock()
	_, retained = f.e.s.owedIntents[owner.key]
	f.e.s.owedIntentsMu.Unlock()
	if retained {
		t.Fatal("the recorded intent did not remove the exact resolver")
	}
}

// M-C45: test the shutdown wiring separately from the callable final-pass contract.
// The final pass must precede the close of account infrastructure.
func TestUnitCShutdownSettlesIntentResolvers(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "shim_public.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var intent, terminal, teardown token.Pos
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Name.Name != "runShutdown" {
			continue
		}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
				switch sel.Sel.Name {
				case "finishOwedIntents":
					intent = call.Pos()
				case "finishOwedTerminals":
					terminal = call.Pos()
				}
			}
			if id, ok := call.Fun.(*ast.Ident); ok && id.Name == "close" {
				teardown = call.Pos()
			}
			return true
		})
	}
	if intent == 0 || terminal <= intent || teardown <= terminal {
		t.Fatal("shutdown lacks intent settlement before terminal cleanup and JS teardown")
	}
}

// M-C8's classification entrance, independently of retry dispatch. A successor or
// terminal record must not be mistaken for an unanswered abandoned origin.
func TestUnitCAbandonedIntentClassification(t *testing.T) {
	f := testAbandonedDelivery(t, "c2-classify", 2)
	b := testUnitCAbandonedBinding(t, f)
	rec, seq := f.register(t)
	f.e.s.closeWillDispatch()
	for _, tc := range []struct {
		name   string
		change func(*mqttInflightRecord)
		want   mqttPubRelIntentOutcome
	}{
		{"unanswered", func(*mqttInflightRecord) {}, mqttPubRelIntentStillOwed},
		{"recorded", func(r *mqttInflightRecord) {
			r.State = mqttInflightPubRelReady
			r.RelSubj, r.RelID = mqttRetainedRelSubject(f.e.sess.idHash, f.gen, f.lin), mqttNewInflightNonce()
		}, mqttPubRelIntentConfirmed},
		{"terminal", func(r *mqttInflightRecord) { r.State = mqttInflightPublishTerminal }, mqttPubRelIntentEnded},
		{"successor", func(r *mqttInflightRecord) { r.Nonce = mqttNewInflightNonce() }, mqttPubRelIntentOther},
		{"acquisition", func(r *mqttInflightRecord) { r.Acq++ }, mqttPubRelIntentOther},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cur := *rec
			tc.change(&cur)
			f.e.asm.mu.Lock()
			f.e.asm.testInflightLoad = func(string) (*mqttInflightRecord, *StoredMsg, error) {
				return &cur, &StoredMsg{Sequence: seq}, nil
			}
			f.e.asm.mu.Unlock()
			if got := f.e.sess.resolvePubRelIntent(nil, mqttAckSnapshot(b)); got != tc.want {
				t.Fatalf("classification = %v, want %v", got, tc.want)
			}
		})
	}
	f.e.asm.mu.Lock()
	f.e.asm.testInflightLoad = nil
	f.e.asm.mu.Unlock()
}

// M-C46: finishing an old instance must neither remove a replacement nor discharge
// an unresolved final attempt. No backend guard can mask this ownership comparison.
func TestUnitCIntentResolverExactCompletion(t *testing.T) {
	s := &Server{}
	key := mqttIntentResolutionKey{sess: &mqttSession{}, nonce: "allocation"}
	old := &mqttIntentResolution{key: key, srv: s}
	next := &mqttIntentResolution{key: key, srv: s}
	s.owedIntents = map[mqttIntentResolutionKey]*mqttIntentResolution{key: next}
	old.finish(true)
	if s.owedIntents[key] != next {
		t.Fatal("stale completion removed the replacement resolver")
	}
	next.finish(false)
	if s.owedIntents[key] != next {
		t.Fatal("failed final attempt removed the live resolver")
	}
	next.finish(true)
	if len(s.owedIntents) != 0 {
		t.Fatal("exact completed resolver was retained")
	}
}

// The write boundary lets an abandoned register move along an acknowledgement arrow ONLY under the
// acknowledgement's own kind: the same member shape under any other kind is the durable disposal
// record being rewritten, and is refused by exactly that rule (not by some later check that a
// different batch might not trip).
//
// Mutation M-Cbnd: the exception keyed on the member's shape alone -> these batches pass the
// abandoned-register rule and are refused elsewhere, or land.
func TestUnitCAbandonedRegisterAdvancesOnlyUnderTheAckKind(t *testing.T) {
	for _, k := range []mqttTransitionKind{mqttTransitionAdmitExchange, mqttTransitionAcquireAction} {
		t.Run(string(k), func(t *testing.T) {
			f := testAbandonedDelivery(t, "c2-bnd-"+string(k), 2)
			jsa := &f.e.asm.jsa
			auth, authSeq, err := jsa.requireAuthority(f.e.sess.id, f.e.asm.sessStreamEpoch)
			if err != nil {
				t.Fatal(err)
			}
			reg, regSeq := f.register(t)
			x, xSeq, _ := jsa.loadOutboundExchange(f.e.sess.id, f.e.asm.sessStreamEpoch, f.gen, f.lin)
			tr, terr := mqttAdvanceExchangeAckTransition(auth, authSeq, &mqttAdvanceExchangeAckRequest{
				ID: f.e.sess.id, Epoch: f.e.asm.sessStreamEpoch, Txn: mqttNewInflightNonce(), Op: "forged",
				// The abandoned delivery is QoS 2: its acknowledgement arrow ends it Rejected.
				Gen: f.gen, Nonce: f.lin, To: mqttExchangeRejected, Acq: reg.Acq, Register: reg,
				RegisterSeq: regSeq}, x, xSeq)
			if terr != nil {
				t.Fatalf("fixture: composing the acknowledgement arrow: %v", terr)
			}
			// Only the register member (the acknowledgement-shaped rewrite), under a foreign kind.
			tr.Extra = tr.Extra[len(tr.Extra)-1:]
			tr.Attempt.Kind = k
			// The acknowledgement kind is authority-free; a foreign kind writes the authority, so
			// the forged batch carries one, preserved exactly, or the authority-shape rule would
			// refuse it before the rule under test is reached.
			next := *auth
			next.Rev, next.Txn = auth.Rev+1, tr.Attempt.Txn
			tr.Prev, tr.PrevSeq, tr.Auth = auth, authSeq, &next
			tr.Attempt.Rev, tr.Attempt.PrevTxn = next.Rev, auth.OwnerTxn
			_, cerr := jsa.commitAuthorityTransition(tr)
			if cerr == nil || !strings.Contains(cerr.Error(), "rewrites the abandoned register") {
				t.Fatalf("a %s batch rewriting the abandoned register was answered %v", k, cerr)
			}
			if cur, _ := f.register(t); cur.State != mqttInflightDeliveryAbandoned {
				t.Fatalf("the register moved to %q", cur.State)
			}
		})
	}
}

// A generation discard that REUSES the session object (a clean-start handoff) leaves no ACK-only
// binding of the discarded generation behind: nothing could route an acknowledgement to it, and
// nothing observes its exchange ending after the discard.
//
// Mutation M-Cwip2: resetForReuseLocked keeps abandonedAcks -> the binding survives the re-mint.
func TestUnitCAbandonedAckBindingsGoWithTheGeneration(t *testing.T) {
	f := testAbandonAdmitted(t, "c2-reuse", 1)
	if f.deny() != mqttAbandonDone {
		t.Fatal("fixture: the deny did not land")
	}
	sess := f.e.sess
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if len(sess.abandonedAcks) == 0 {
		t.Fatal("fixture: no ACK-only binding was installed, so nothing is tested")
	}
	sess.resetForReuseLocked(mqttRetirementPermit{tr: sess.leases}, mqttNewInflightNonce(), 0)
	if n := len(sess.abandonedAcks); n != 0 {
		t.Fatalf("%d ACK-only binding(s) of the discarded generation survived its re-mint", n)
	}
}

// M-C55-binding-other: retain an unreachable ACK binding after positive displacement.
// M-C55-binding-unknown: drop the binding on an unresolved classification.
// M-C55-binding-absent: discharge an absent slot beside an unended exchange.
// M-C55-intent-final: drop a refused/failed resolver before its exact handoff.
func TestUnitCAbandonedAckOwnerLifecycle(t *testing.T) {
	for _, route := range []string{"immediate", "resolver"} {
		for _, exit := range []string{"foreign", "absent", "unreadable", "failed attempt", "epoch", "connection close", "generation discard"} {
			t.Run(route+"/"+exit, func(t *testing.T) {
				f := testAbandonedDelivery(t, "binding-lifecycle", 2)
				b := testUnitCAbandonedBinding(t, f)
				ack := mqttAckSnapshot(b)
				f.e.s.closeWillDispatch()
				cur, seq := f.register(t)
				f.e.asm.mu.Lock()
				switch exit {
				case "foreign":
					other := *cur
					other.Nonce = mqttNewInflightNonce()
					f.e.asm.testInflightLoad = func(string) (*mqttInflightRecord, *StoredMsg, error) {
						return &other, &StoredMsg{Sequence: seq, Subject: f.subject}, nil
					}
				case "absent":
					f.e.asm.testInflightLoad = func(string) (*mqttInflightRecord, *StoredMsg, error) {
						return nil, nil, nil
					}
				case "unreadable":
					f.e.asm.testInflightLoad = func(string) (*mqttInflightRecord, *StoredMsg, error) {
						return nil, &StoredMsg{Sequence: seq, Subject: f.subject}, nil
					}
				case "failed attempt", "connection close":
					f.e.asm.testAuthorityContentionWait = func(time.Duration) {}
					f.e.asm.testAckAdvance = func(*mqttAdvanceExchangeAckRequest, func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
						return mqttOpOutcome{}, errors.New("pre-intent refusal")
					}
				case "epoch":
					old := *b
					old.epoch = "another-store-epoch"
					ack = mqttAckSnapshot(&old)
				}
				f.e.asm.mu.Unlock()
				if exit == "connection close" {
					f.e.sess.mu.Lock()
					f.e.sess.c = nil
					f.e.sess.mu.Unlock()
				}
				if route == "resolver" || exit == "generation discard" {
					f.e.sess.scheduleIntentResolution(nil, f.pi, ack)
					f.e.s.owedIntentsMu.Lock()
					n := len(f.e.s.owedIntents)
					f.e.s.owedIntentsMu.Unlock()
					if n != 1 {
						t.Fatal("admission refusal lost the resolver")
					}
				}
				if exit == "generation discard" {
					f.e.sess.mu.Lock()
					f.e.sess.resetForReuseLocked(mqttRetirementPermit{tr: f.e.sess.leases}, mqttNewSessGen(), 0)
					f.e.sess.mu.Unlock()
				}
				if route == "resolver" || exit == "generation discard" {
					f.e.s.finishOwedIntents()
				} else {
					out := f.e.sess.intendPubRelSlot(nil, ack)
					if out == mqttPubRelIntentUnresolved || out == mqttPubRelIntentStillOwed {
						f.e.sess.scheduleIntentResolution(nil, f.pi, ack)
					}
				}
				wantRetained := exit != "foreign" && exit != "generation discard"
				f.e.sess.mu.Lock()
				retained := f.e.sess.abandonedAcks[b.index()] == b
				f.e.sess.mu.Unlock()
				f.e.s.owedIntentsMu.Lock()
				owed := len(f.e.s.owedIntents)
				f.e.s.owedIntentsMu.Unlock()
				if retained != wantRetained || (owed != 0) != wantRetained {
					t.Fatalf("retained=%v owed=%d, want active ownership=%v", retained, owed, wantRetained)
				}
				if !wantRetained {
					return
				}
				// Failed final passes must be repeatable, not a one-shot retention.
				f.e.s.finishOwedIntents()
				f.e.s.owedIntentsMu.Lock()
				after := len(f.e.s.owedIntents)
				f.e.s.owedIntentsMu.Unlock()
				if after != 1 {
					t.Fatal("failed final pass lost ownership")
				}
				// A proven generation discard consumes the retained resolver without
				// reinterpreting old packet evidence under a different generation.
				f.e.sess.mu.Lock()
				f.e.sess.resetForReuseLocked(mqttRetirementPermit{tr: f.e.sess.leases}, mqttNewSessGen(), 0)
				f.e.sess.mu.Unlock()
				f.e.s.finishOwedIntents()
				f.e.s.owedIntentsMu.Lock()
				left := len(f.e.s.owedIntents)
				f.e.s.owedIntentsMu.Unlock()
				if left != 0 {
					t.Fatal("discarded generation retained its resolver")
				}
			})
		}
	}
}

// M-C55-source-only: discharge an unanswered ACK binding on source completion alone.
func TestUnitCSourceCompletionPreservesUnansweredBinding(t *testing.T) {
	f := testAbandonAdmitted(t, "binding-source-only", 1)
	if f.deny() != mqttAbandonDone {
		t.Fatal("fixture: abandonment did not land")
	}
	b := testUnitCAbandonedBinding(t, f)
	ref := mqttAckSnapshot(b).slot
	f.e.sess.mu.Lock()
	f.e.sess.holdTerminalSourceLocked(ref)
	f.e.sess.mu.Unlock()
	f.e.asm.mu.Lock()
	f.e.asm.testInflightSourceState = func(*mqttInflightRecord) mqttInflightSourceState {
		return mqttInflightSourceComplete
	}
	f.e.asm.mu.Unlock()
	if !f.e.sess.finishTerminalSource(ref, false, false) {
		t.Fatal("completed source was not discharged")
	}
	f.e.sess.mu.Lock()
	retained := f.e.sess.abandonedAcks[b.index()] == b
	f.e.sess.mu.Unlock()
	if !retained {
		t.Fatal("source completion consumed the unanswered MQTT binding")
	}
	if r, _ := f.register(t); r.State != mqttInflightDeliveryAbandoned {
		t.Fatal("source completion changed the unanswered register")
	}
}
