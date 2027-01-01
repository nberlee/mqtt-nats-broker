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
	"testing"
)

// testAdmitQoS admits ONE outbound PUBLISH obligation at the given QoS and returns the
// exchange nonce, the register subject, and the register record with the sequence it stands at.
// It is testAdmitOn with the QoS as a parameter, because the acknowledgement arrows differ
// by QoS: a PUBACK ends a QoS 1 delivery at terminal, a PUBREC a QoS 2 one at PUBREC-observed.
func testAdmitQoS(t *testing.T, e *testOutboundEnv, txn string, pi uint16, qos byte,
	incs ...string) (string, string, *mqttInflightRecord, uint64) {
	t.Helper()
	al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
	if al.status != mqttOutboundValid {
		t.Fatalf("the authority does not load back: status %v", al.status)
	}
	if qos == 2 {
		if len(incs) != 0 {
			t.Fatalf("fixture: a QoS 2 exchange stores its own message and needs no source, got %q", incs)
		}
		m, mSeq := testRetainedMaterialize(t, e, al.rec, "pay-"+txn, "inc-"+txn, []byte("stored"), 2)
		reg := testRetainedAdmit(t, e, al.rec, pi, m, mSeq)
		subj := mqttInflightSubject(getHash(e.id), al.rec.Gen, pi)
		cur, smsg, lerr := e.asm.jsa.loadInflightRecord(subj)
		if lerr != nil || cur == nil || smsg == nil {
			t.Fatalf("the admitted register does not load back: %v", lerr)
		}
		return reg.Lin, subj, cur, smsg.Sequence
	}
	reg := freshRegisterLineage(&mqttInflightRecord{
		State: mqttInflightPublish, PI: pi, Dur: "$MQTT_src", Seq: 1, QoS: qos,
		Nonce: mqttNewInflightNonce(),
	})
	deps := make([]mqttAdmitDependency, 0, len(incs))
	for _, inc := range incs {
		deps = append(deps, mqttAdmitDependency{Inc: inc, Role: testAdmissionRole(t, e, inc)})
	}
	if _, err := e.asm.jsa.opAdmitPublish(&mqttAdmitPublishRequest{
		ID: e.id, Epoch: e.epoch, Txn: txn, Op: "op-" + txn,
		Gen: al.rec.Gen, Tenure: al.rec.Tenure,
		Register: reg, Deps: deps,
	}); err != nil {
		t.Fatalf("admission %s at QoS %d was refused: %v", txn, qos, err)
	}
	subj := mqttInflightSubject(getHash(e.id), al.rec.Gen, pi)
	cur, smsg, lerr := e.asm.jsa.loadInflightRecord(subj)
	if lerr != nil || cur == nil || smsg == nil {
		t.Fatalf("the admitted register does not load back: %v", lerr)
	}
	return reg.Lin, subj, cur, smsg.Sequence
}

// testAdvanceLive moves one admitted exchange to phase `to` through the production routes
// alone, re-reading the slot before every step:
//
//   - an acknowledgement (PUBACK, refused or successful PUBREC, PUBCOMP) is opAdvanceExchangeAck
//     over the slot it re-phases;
//   - past PUBREC the slot stands at pubrel_ready with its canonical PUBREL, and the PUBREL's
//     acquisition (opAcquireAction) installs its token there; where the exchange's generation no
//     longer serves, no acquisition can, and the slot stays drained;
//   - a PUBCOMP over that live token records terminal-pending-drain, and the holder's drain
//     (opCompleteExchangeDrain) is the one way from there to terminal.
//
// It returns the last operation's outcome. A refusal is returned rather than fatal, so a caller
// asserting one can.
func testAdvanceLive(t *testing.T, jsa *mqttJSA, id, epoch, gen, nonce string,
	to mqttExchangePhase) (mqttOpOutcome, error) {
	t.Helper()
	x, _, xerr := jsa.loadOutboundExchange(id, epoch, gen, nonce)
	if xerr != nil {
		return mqttOpOutcome{}, xerr
	}
	subj := mqttInflightSubject(getHash(id), gen, x.PI)
	slot := func() (*mqttInflightRecord, uint64) {
		t.Helper()
		cur, smsg, lerr := jsa.loadInflightRecord(subj)
		if lerr != nil || cur == nil || smsg == nil {
			t.Fatalf("the slot of exchange %q on %q does not load: %v", nonce, subj, lerr)
		}
		return cur, smsg.Sequence
	}
	ack := func(phase mqttExchangePhase) (mqttOpOutcome, error) {
		t.Helper()
		reg, seq := slot()
		r := &mqttAdvanceExchangeAckRequest{
			ID: id, Epoch: epoch, Txn: mqttNewInflightNonce(), Op: "op-ack",
			Gen: gen, Nonce: nonce, To: phase, Acq: reg.Acq,
			Register: reg, RegisterSeq: seq,
		}
		if phase == mqttExchangePubRecObserved {
			r.RelID = mqttNewInflightNonce()
		}
		return jsa.opAdvanceExchangeAck(r)
	}
	drain := func() (mqttOpOutcome, error) {
		t.Helper()
		reg, seq := slot()
		return jsa.opCompleteExchangeDrain(&mqttCompleteExchangeDrainRequest{
			ID: id, Epoch: epoch, Txn: mqttNewInflightNonce(), Op: "op-drain",
			Gen: gen, Nonce: nonce, Token: reg.ActionToken,
			Register: reg, RegisterSeq: seq,
		})
	}
	ending := to == mqttExchangeTerminal || to == mqttExchangeTerminalPendingDrain
	if x.Phase == mqttExchangeTerminalPendingDrain && to == mqttExchangeTerminal {
		return drain()
	}
	if x.Phase != mqttExchangePubRecObserved || !ending {
		return ack(to)
	}
	reg, seq := slot()
	if reg.State != mqttInflightPubRelReady {
		t.Fatalf("the PUBREC left the slot of exchange %q at %q, want pubrel_ready", nonce, string(reg.State))
	}
	al := jsa.loadOutboundAuthority(id, epoch)
	if al.status != mqttOutboundValid || al.rec == nil {
		t.Fatalf("no authority stands to acquire exchange %q's PUBREL under: %v", nonce, al.status)
	}
	// Once the generation no longer serves, no acquisition can happen (one needs the serving
	// authority of the exchange's own generation), and the slot stands drained as it is.
	if al.rec.State == mqttAuthorityServing && al.rec.Gen == gen {
		if _, _, err := jsa.opAcquireAction(&mqttAcquireActionRequest{
			ID: id, Epoch: epoch, Txn: mqttNewInflightNonce(), Op: "op-acquire-pubrel",
			Gen: al.rec.Gen, Tenure: al.rec.Tenure, Nonce: nonce, Acq: reg.Acq + 1,
			Kind: mqttActionPubRel, Binding: mqttBindConnection(4242),
			Register: reg, RegisterSeq: seq, Token: mqttNewInflightNonce(),
		}); err != nil {
			return mqttOpOutcome{}, err
		}
	}
	reg, _ = slot()
	if reg.ActionToken == _EMPTY_ {
		return ack(to)
	}
	out, err := ack(mqttExchangeTerminalPendingDrain)
	if err != nil || to == mqttExchangeTerminalPendingDrain {
		return out, err
	}
	return drain()
}

// testClearActionToken clears a slot's action token in place: what the holder's drain does once
// its output is over (drainPublishAction), for a fixture with no live holder to run it.
func testClearActionToken(t *testing.T, jsa *mqttJSA, subj string) {
	t.Helper()
	cur, smsg, lerr := jsa.loadInflightRecord(subj)
	if lerr != nil || cur == nil || smsg == nil {
		t.Fatalf("reading the slot on %q: %v", subj, lerr)
	}
	next := *cur
	next.ActionToken, next.ActionClaim, next.ActionClaimSeq = _EMPTY_, _EMPTY_, 0
	if _, err := jsa.storeInflightCAS(subj, smsg.Sequence, &next); err != nil {
		t.Fatalf("clearing the token on %q: %v", subj, err)
	}
}

// testWithSlotMember adds to a hand-composed exchange advance the companions the production
// acknowledgement builder (mqttAdvanceExchangeAckTransition) composes beside it: the slot member,
// read from the slot as it stands, and on a stored QoS 2 exchange's PUBREC its canonical PUBREL and
// its copy's manifest. A test composing at the transition layer keeps its own exchange member, and
// any tamper on it, so the refusal it asserts is still its own rule's and not a companion rule's.
func testWithSlotMember(t *testing.T, jsa *mqttJSA, tr *mqttAuthorityTransition, gen, nonce string,
	to mqttExchangePhase) *mqttAuthorityTransition {
	t.Helper()
	id, epoch := tr.Attempt.ID, tr.Attempt.Epoch
	x, xSeq, xerr := jsa.loadOutboundExchange(id, epoch, gen, nonce)
	if xerr != nil {
		t.Fatalf("reading exchange %q: %v", nonce, xerr)
	}
	subj := mqttInflightSubject(getHash(id), gen, x.PI)
	reg, smsg, lerr := jsa.loadInflightRecord(subj)
	if lerr != nil || reg == nil || smsg == nil {
		t.Fatalf("reading the slot of exchange %q: %v", nonce, lerr)
	}
	// The advance is authority-free and carries no predecessor; the composer still reads the
	// ownership it records in the attempt, so it gets the authority as it stands.
	al := jsa.loadOutboundAuthority(id, epoch)
	if al.status != mqttOutboundValid {
		t.Fatalf("reading the authority of %q: status %v", id, al.status)
	}
	var ack *mqttAuthorityTransition
	var aerr error
	if x.Phase == mqttExchangeTerminalPendingDrain && to == mqttExchangeTerminal {
		// The drain's own arrow: the holder's token clearance (opCompleteExchangeDrain).
		ack, aerr = mqttCompleteExchangeDrainTransition(al.rec, al.seq, &mqttCompleteExchangeDrainRequest{
			ID: id, Epoch: epoch, Txn: tr.Attempt.Txn, Op: tr.Attempt.Op,
			Gen: gen, Nonce: nonce, Token: reg.ActionToken, Register: reg, RegisterSeq: smsg.Sequence,
		}, x, xSeq)
	} else {
		req := &mqttAdvanceExchangeAckRequest{
			ID: id, Epoch: epoch, Txn: tr.Attempt.Txn, Op: tr.Attempt.Op,
			Gen: gen, Nonce: nonce, To: to, Acq: reg.Acq, Register: reg, RegisterSeq: smsg.Sequence,
		}
		if to == mqttExchangePubRecObserved {
			req.RelID = mqttNewInflightNonce()
			if reg.retainedSource() {
				var merr error
				if req.Manifest, req.ManifestSeq, merr = jsa.loadRetainedManifest(id, epoch, gen, reg.Payload); merr != nil {
					t.Fatalf("reading the manifest of exchange %q's copy: %v", nonce, merr)
				}
			}
		}
		ack, aerr = mqttAdvanceExchangeAckTransition(al.rec, al.seq, req, x, xSeq)
	}
	if aerr != nil {
		t.Fatalf("composing the slot member of exchange %q's advance to %d: %v", nonce, to, aerr)
	}
	added := false
	for _, m := range ack.Extra {
		if mqttIsRetainedRelSubject(m.subj) || mqttIsManifestSubject(m.subj) {
			tr.Extra = append(tr.Extra, m)
		} else if _, perr := mqttParseInflightSubject(m.subj); perr == nil {
			tr.Extra = append(tr.Extra, m)
			added = true
		}
	}
	if !added {
		t.Fatalf("the acknowledgement builder composed no slot member for exchange %q", nonce)
	}
	return tr
}

// A PUBACK moves the QoS 1 exchange to terminal AND re-phases its slot to publish_terminal, in
// ONE batch. The two records state one fact — the client answered — and this is the operation
// that keeps them from ever disagreeing.
func TestAckAdvanceMovesExchangeAndSlotAtomically(t *testing.T) {
	e, done := testNewEnv(t, "f105-ack-atomic")
	defer done()
	auth, _ := e.bootstrap(t, "txn-1")
	testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
	nonce, subj, reg, seq := testAdmitQoS(t, e, "txn-adm", 7, 1, "inc-src")

	if _, err := e.asm.jsa.opAdvanceExchangeAck(&mqttAdvanceExchangeAckRequest{
		ID: e.id, Epoch: e.epoch, Txn: "txn-ack", Op: "op-ack",
		Gen: auth.Gen, Nonce: nonce, To: mqttExchangeTerminal, Acq: reg.Acq,
		Register: reg, RegisterSeq: seq,
	}); err != nil {
		t.Fatalf("the atomic acknowledgement advance was refused: %v", err)
	}

	end, _ := testLoadExchange(t, e, auth.Gen, nonce)
	if end.Phase != mqttExchangeTerminal {
		t.Fatalf("the exchange stands at phase %d after PUBACK, want terminal", end.Phase)
	}
	slot, _, _ := e.asm.jsa.loadInflightRecord(subj)
	if slot == nil || slot.State != mqttInflightPublishTerminal {
		t.Fatalf("the slot stands at %v after PUBACK, want publish_terminal", slot)
	}
}

// A successful PUBREC moves a stored QoS 2 exchange to PUBREC-observed and re-phases its slot to
// pubrel_ready, and - unlike the terminal arrow - PRESERVES a live action token and is not
// bound to the answered transmission (a PUBREC may land on a retransmission).
func TestAckAdvancePubRecPreservesTokenAndIsNotAcqBound(t *testing.T) {
	e, done := testNewEnv(t, "f105-ack-pubrec")
	defer done()
	auth, _ := e.bootstrap(t, "txn-1")
	nonce, subj, reg, seq := testAdmitQoS(t, e, "txn-adm", 7, 2)

	// Acquire an output-custody token, so the slot carries a LIVE action when the PUBREC lands.
	token := mqttNewInflightNonce()
	if _, _, err := e.asm.jsa.opAcquireAction(&mqttAcquireActionRequest{
		ID: e.id, Epoch: e.epoch, Txn: "txn-acq", Op: "op-acq",
		Gen: auth.Gen, Tenure: auth.Tenure, Nonce: nonce, Acq: reg.Acq + 1, Kind: mqttActionPublish,
		Binding: mqttBindConnection(4242), Register: reg, RegisterSeq: seq, Token: token,
	}); err != nil {
		t.Fatalf("acquiring the send token was refused: %v", err)
	}
	held, hsmsg, _ := e.asm.jsa.loadInflightRecord(subj)

	// The PUBREC advance names a transmission DIFFERENT from the live one, deliberately: the
	// arrow is not acq-bound, so it must still be accepted.
	if _, err := e.asm.jsa.opAdvanceExchangeAck(&mqttAdvanceExchangeAckRequest{
		ID: e.id, Epoch: e.epoch, Txn: "txn-ack", Op: "op-ack",
		Gen: auth.Gen, Nonce: nonce, To: mqttExchangePubRecObserved, Acq: held.Acq + 99,
		Register: held, RegisterSeq: hsmsg.Sequence, RelID: mqttNewInflightNonce(),
	}); err != nil {
		t.Fatalf("the PUBREC advance over a live token was refused: %v", err)
	}

	end, _ := testLoadExchange(t, e, auth.Gen, nonce)
	if end.Phase != mqttExchangePubRecObserved {
		t.Fatalf("the exchange stands at phase %d after PUBREC, want PUBREC-observed", end.Phase)
	}
	slot, _, _ := e.asm.jsa.loadInflightRecord(subj)
	if slot == nil || slot.State != mqttInflightPubRelReady {
		t.Fatalf("the slot stands at %v after PUBREC, want pubrel_ready", slot)
	}
	if slot.ActionToken != token {
		t.Fatalf("the PUBREC arrow dropped the live action token: %+v", slot)
	}
}

// The terminal arrow refuses a live action token: its holder may still be writing the
// transmission the acknowledgement answers, and terminalising over it would license disposing
// of an exchange the client never finished with.
func TestAckAdvanceTerminalRefusesLiveToken(t *testing.T) {
	e, done := testNewEnv(t, "f105-ack-livetoken")
	defer done()
	auth, _ := e.bootstrap(t, "txn-1")
	testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
	nonce, subj, reg, seq := testAdmitQoS(t, e, "txn-adm", 7, 1, "inc-src")

	token := mqttNewInflightNonce()
	if _, _, err := e.asm.jsa.opAcquireAction(&mqttAcquireActionRequest{
		ID: e.id, Epoch: e.epoch, Txn: "txn-acq", Op: "op-acq",
		Gen: auth.Gen, Tenure: auth.Tenure, Nonce: nonce, Acq: reg.Acq + 1, Kind: mqttActionPublish,
		Binding: mqttBindConnection(4242), Register: reg, RegisterSeq: seq, Token: token,
	}); err != nil {
		t.Fatalf("acquiring the send token was refused: %v", err)
	}
	held, hsmsg, _ := e.asm.jsa.loadInflightRecord(subj)

	if _, err := e.asm.jsa.opAdvanceExchangeAck(&mqttAdvanceExchangeAckRequest{
		ID: e.id, Epoch: e.epoch, Txn: "txn-ack", Op: "op-ack",
		Gen: auth.Gen, Nonce: nonce, To: mqttExchangeTerminal, Acq: held.Acq,
		Register: held, RegisterSeq: hsmsg.Sequence,
	}); err == nil {
		t.Fatalf("a PUBACK terminalised a slot whose action was still live")
	}
}

// The terminal arrow is bound to the ONE transmission the acknowledgement answers: a PUBACK
// naming a transmission the slot has moved past records a client answer that never happened.
func TestAckAdvanceTerminalIsBoundToTheAnsweredTransmission(t *testing.T) {
	e, done := testNewEnv(t, "f105-ack-acqbound")
	defer done()
	auth, _ := e.bootstrap(t, "txn-1")
	testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
	nonce, _, reg, seq := testAdmitQoS(t, e, "txn-adm", 7, 1, "inc-src")

	if _, err := e.asm.jsa.opAdvanceExchangeAck(&mqttAdvanceExchangeAckRequest{
		ID: e.id, Epoch: e.epoch, Txn: "txn-ack", Op: "op-ack",
		Gen: auth.Gen, Nonce: nonce, To: mqttExchangeTerminal, Acq: reg.Acq + 1,
		Register: reg, RegisterSeq: seq,
	}); err == nil {
		t.Fatalf("a PUBACK answering a different transmission than the slot's was accepted")
	}
}

// A stale register read loses: the exact-sequence CAS is what makes the re-phase and the
// exchange advance one consistent act, so a read superseded by an acquisition in between must
// not commit.
func TestAckAdvanceLosesAStaleRegisterRead(t *testing.T) {
	e, done := testNewEnv(t, "f105-ack-stale")
	defer done()
	auth, _ := e.bootstrap(t, "txn-1")
	testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
	nonce, _, reg, seq := testAdmitQoS(t, e, "txn-adm", 7, 1, "inc-src")

	// An acquisition moves the register after the read above; the stale (reg, seq) is now the
	// second broker observing the same acknowledgement.
	if _, _, err := e.asm.jsa.opAcquireAction(&mqttAcquireActionRequest{
		ID: e.id, Epoch: e.epoch, Txn: "txn-acq", Op: "op-acq",
		Gen: auth.Gen, Tenure: auth.Tenure, Nonce: nonce, Acq: reg.Acq + 1, Kind: mqttActionPublish,
		Binding: mqttBindConnection(4242), Register: reg, RegisterSeq: seq, Token: mqttNewInflightNonce(),
	}); err != nil {
		t.Fatalf("the intervening acquisition was refused: %v", err)
	}
	if _, err := e.asm.jsa.opAdvanceExchangeAck(&mqttAdvanceExchangeAckRequest{
		ID: e.id, Epoch: e.epoch, Txn: "txn-ack", Op: "op-ack",
		Gen: auth.Gen, Nonce: nonce, To: mqttExchangeTerminal, Acq: reg.Acq,
		Register: reg, RegisterSeq: seq,
	}); err == nil {
		t.Fatalf("an acknowledgement advance conditioned on a superseded register read was accepted")
	}
}

// The builder refuses a slot member that names a different obligation than the exchange it
// advances: the two are one acknowledgement, so a re-phase can never ride beside a phase move
// for another obligation.
func TestAckAdvanceBuilderRefusesAMismatchedSlot(t *testing.T) {
	e, done := testNewEnv(t, "f105-ack-mismatch")
	defer done()
	auth, _ := e.bootstrap(t, "txn-1")
	testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
	nonce, _, reg, seq := testAdmitQoS(t, e, "txn-adm", 7, 1, "inc-src")

	cur, curSeq := testLoadExchange(t, e, auth.Gen, nonce)
	al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
	foreign := *reg
	foreign.Lin = mqttNewInflightNonce() // a different obligation than the exchange's
	if _, err := mqttAdvanceExchangeAckTransition(al.rec, al.seq,
		&mqttAdvanceExchangeAckRequest{
			ID: e.id, Epoch: e.epoch, Txn: "txn-ack", Op: "op-ack",
			Gen: auth.Gen, Nonce: nonce, To: mqttExchangeTerminal, Acq: foreign.Acq,
			Register: &foreign, RegisterSeq: seq,
		}, cur, curSeq); err == nil {
		t.Fatalf("a slot member naming a foreign obligation was assembled beside the advance")
	}
}

// A pending-drain ending carries the exchange ALONE: its output is still outstanding, so the
// slot cannot terminalise, and asking the acknowledgement op to re-phase it is refused.
func TestAckAdvancePendingDrainCarriesNoSlot(t *testing.T) {
	e, done := testNewEnv(t, "f105-ack-drain")
	defer done()
	auth, _ := e.bootstrap(t, "txn-1")
	testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
	nonce, _, reg, seq := testAdmitQoS(t, e, "txn-adm", 7, 1, "inc-src")

	if _, err := e.asm.jsa.opAdvanceExchangeAck(&mqttAdvanceExchangeAckRequest{
		ID: e.id, Epoch: e.epoch, Txn: "txn-ack", Op: "op-ack",
		Gen: auth.Gen, Nonce: nonce, To: mqttExchangeTerminalPendingDrain, Acq: reg.Acq,
		Register: reg, RegisterSeq: seq,
	}); err == nil {
		t.Fatalf("a pending-drain ending re-phased the slot instead of carrying the exchange alone")
	}
}

// A FAILED PUBREC ends a QoS 2 exchange at REJECTED (not Terminal), re-phasing its slot to
// publish_terminal in the same batch. This is the arrow the (B) arm selects with `cur.QoS == 2`:
// the only acknowledgement that ends a QoS 2 delivery still at PUBLISH is a PUBREC the client
// refused, and it must leave the exchange at Rejected so recovery never resends the payload under
// a fresh identifier (consult 18, arm-level owed item #1).
func TestAckAdvanceFailedPubRecRejectsTheQoS2Exchange(t *testing.T) {
	e, done := testNewEnv(t, "f105-ack-rejected")
	defer done()
	auth, _ := e.bootstrap(t, "txn-1")
	nonce, subj, reg, seq := testAdmitQoS(t, e, "txn-adm", 7, 2)

	if _, err := e.asm.jsa.opAdvanceExchangeAck(&mqttAdvanceExchangeAckRequest{
		ID: e.id, Epoch: e.epoch, Txn: "txn-ack", Op: "op-ack",
		Gen: auth.Gen, Nonce: nonce, To: mqttExchangeRejected, Acq: reg.Acq,
		Register: reg, RegisterSeq: seq,
	}); err != nil {
		t.Fatalf("the failed-PUBREC advance to Rejected was refused: %v", err)
	}

	end, _ := testLoadExchange(t, e, auth.Gen, nonce)
	if end.Phase != mqttExchangeRejected {
		t.Fatalf("the exchange stands at phase %d after a failed PUBREC, want rejected", end.Phase)
	}
	slot, _, _ := e.asm.jsa.loadInflightRecord(subj)
	if slot == nil || slot.State != mqttInflightPublishTerminal {
		t.Fatalf("the slot stands at %v after a failed PUBREC, want publish_terminal", slot)
	}
}

// A closed generation's obligation still ends: a PUBREC on G1's connection advances the G1
// exchange and re-phases its G1 slot under G2's serving authority, with the register member
// naming G1 while the transition is G2's — the generation exemption this row relies on.
func TestAckAdvanceCrossGenerationEndsAClosedObligation(t *testing.T) {
	e, done := testNewEnv(t, "f105-ack-crossgen")
	defer done()
	e.bootstrap(t, "txn-1")
	nonce, regSubj, _, _ := testAdmitQoS(t, e, "txn-adm", 7, 2)
	testCloseAndSucceed(t, e)

	reg, smsg, lerr := e.asm.jsa.loadInflightRecord(regSubj)
	if lerr != nil || reg == nil || smsg == nil {
		t.Fatalf("G1's register does not load back: %v", lerr)
	}
	if al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch); al.rec.Gen != testGen2 {
		t.Fatalf("the serving authority is at %q, want the successor", al.rec.Gen)
	}

	if _, err := e.asm.jsa.opAdvanceExchangeAck(&mqttAdvanceExchangeAckRequest{
		ID: e.id, Epoch: e.epoch, Txn: "txn-ack", Op: "op-ack",
		Gen: testGen, Nonce: nonce, To: mqttExchangePubRecObserved, Acq: reg.Acq,
		Register: reg, RegisterSeq: smsg.Sequence, RelID: mqttNewInflightNonce(),
	}); err != nil {
		t.Fatalf("a closed generation's obligation could not record its PUBREC under the successor: %v", err)
	}

	end, _ := testLoadExchange(t, e, testGen, nonce)
	if end.Phase != mqttExchangePubRecObserved {
		t.Fatalf("the G1 exchange stands at phase %d, want PUBREC-observed", end.Phase)
	}
	if end.Gen != testGen {
		t.Fatalf("advancing under the successor re-attributed the obligation to generation %q", end.Gen)
	}
	slot, _, _ := e.asm.jsa.loadInflightRecord(regSubj)
	if slot == nil || slot.State != mqttInflightPubRelReady {
		t.Fatalf("G1's slot stands at %v, want pubrel_ready", slot)
	}
}

// A SLOT WITHOUT ITS EXCHANGE IS REFUSED BY EVERY ACKNOWLEDGEMENT ARROW (consult 20).
//
// Production admits an obligation beside its exchange in one batch, so a slot with no exchange is
// a shape this broker does not write. It is refused rather than completed
// on the slot alone, which would leave the durable record of the obligation saying nothing
// about the answer. Both callers share one gate, so both are asserted, and neither may write.
//
// Mutation M3: restore "explicit absence means a legacy register", and both arms move
// the slot.
func TestAckRefusesASlotWithoutItsExchange(t *testing.T) {
	t.Parallel()
	for _, arm := range []string{"successful PUBREC", "PUBACK"} {
		arm := arm
		t.Run(arm, func(t *testing.T) {
			t.Parallel()
			e := testNewInflightEnv(t, "f105-no-exchange")
			// The exchange-less register, deliberately, planted ALONE: production admits it beside its
			// exchange, which is not this test's shape. A PUBREC answers a stored QoS 2 delivery, a
			// PUBACK a shared QoS 1 one.
			var pi uint16
			if arm == "PUBACK" {
				e.sess.mu.Lock()
				pi, _ = e.sess.trackPublish(testSharedSrcDur, testInflightAckSubject(testSharedSrcDur, testSharedSrcSeq, 1),
					mqttOfferOrigin{})
				e.sess.mu.Unlock()
				testOpenStoreCustody(t, e.sess, pi)
				if !e.sess.testStoreRegister(e.c, pi, 1, testSharedSrcDur, testSharedSrcSeq, e.nonceOf(pi)) {
					t.Fatal("fixture: the exchange-less register must land")
				}
			} else {
				pi = 7
				reg := testRetainedRegister(pi, &mqttRetainedManifest{Payload: "pay-alone", Digest: "digest-alone", QoS: 2})
				if _, err := e.asm.storeInflightCAS(mqttInflightSubject(e.sess.idHash, e.sess.gen, pi), 0, reg); err != nil {
					t.Fatalf("fixture: the exchange-less register must land: %v", err)
				}
			}
			subj := mqttInflightSubject(e.sess.idHash, e.sess.gen, pi)
			cur, smsg, lerr := e.asm.jsa.loadInflightRecord(subj)
			if lerr != nil || cur == nil || smsg == nil {
				t.Fatalf("the fixture needs its register: %+v %v", cur, lerr)
			}
			ref := mqttSlotRefFromRecord(subj, smsg.Sequence, cur)
			if ref == nil {
				t.Fatal("the seeded slot must yield a reference")
			}
			if arm == "successful PUBREC" {
				if got := e.sess.intendPubRelSlot(e.c, &mqttPending{slot: *ref}); got != mqttPubRelIntentNotRecorded {
					t.Fatalf("intent outcome = %d, want NotRecorded", got)
				}
			} else if e.sess.attemptTerminalRegisterRelease(e.c, pi, *ref, true) {
				t.Fatal("the terminal arm discharged a slot that has no exchange")
			}
			after, asmsg, aerr := e.asm.jsa.loadInflightRecord(subj)
			if aerr != nil || after == nil || after.State != mqttInflightPublish || asmsg.Sequence != smsg.Sequence {
				t.Fatalf("the refused acknowledgement wrote the slot: %+v (%v)", after, aerr)
			}
		})
	}
}
