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

// The STORED QoS 2 delivery fixture: a self-contained exchange, admitted, answered and completed
// through the production operations on the real store.
//
// A register-backed QoS 2 exchange stores its own message (a retained copy, or a shared delivery's
// body) and names no source. The fixture's is a retained copy: a sealed copy, its admission beside
// its exchange, and the real PUBREC handler, whose one batch re-phases the slot and creates the
// canonical PUBREL.

// testReadyForRealPubRelDelivery wires the session as an accepted connection serving it: bound, with
// its accepted session record standing.
func testReadyForRealPubRelDelivery(t *testing.T, e *testInflightEnv) {
	t.Helper()
	if e.c.mqtt == nil {
		e.c.mqtt = &mqtt{asm: e.asm, sess: e.sess}
	}
	testConnIdentity(t, e, e.c)
	e.sess.mu.Lock()
	e.sess.c = e.c
	e.sess.mu.Unlock()
	testPersistAcceptedRecord(t, e)
	e.installServingAuthority(t)
	e.acceptUnderServingAuthority(t)
	if e.groups == nil {
		e.groups = make(map[string]testSharedGroup)
	}
	e.groups[testSharedSrcDur] = testSharedGroup{group: testSharedSrcGroup, filter: "f092.source"}
}

// testSharedSrcDur is the consumer of the shared group testReadyForRealPubRelDelivery names, and
// testSharedSrcSeq a sequence of it whose message does not exist, so the source side is provably
// complete unless a test stores one.
const (
	testSharedSrcGroup = "stored-fixture"
	testSharedSrcSeq   = uint64(41)
)

var testSharedSrcDur = mqttSharedNamesDurable(testSharedSrcGroup, "f092.source", 1)

// trackStored allocates an identifier for a self-contained delivery and admits it: its sealed copy, its
// register and marker beside its exchange, and the entry its landing promotes. Nothing is sent.
func (e *testInflightEnv) trackStored(t *testing.T, qos byte) uint16 {
	t.Helper()
	e.installServingAuthority(t)
	e.acceptUnderServingAuthority(t)
	ent, _ := e.c.outboundEntitlement()
	payload := mqttNewInflightNonce()
	m, seq := testMaterializeCopy(t, e.asm, e.sess.id, e.asm.sessStreamEpoch,
		&mqttOutboundAuthority{Gen: ent.Gen, Tenure: ent.Tenure}, payload, mqttNewInflightNonce(), []byte("stored"), qos)
	mat := &mqttRetainedMaterial{Topic: m.Topic, QoS: qos, Data: []byte("stored")}
	e.sess.mu.Lock()
	pi := e.sess.trackPublishRetained(qos)
	e.sess.mu.Unlock()
	if pi == 0 {
		t.Fatal("no identifier for a stored delivery")
	}
	first, _ := e.sess.admitRetainedCopyOnce(e.c, newMQTTRetainedReplay(nil),
		mqttRetainedFrame{pi: pi, nonce: e.nonceOf(pi), qos: qos, mat: mat, ent: ent}, m, seq)
	if first == nil {
		t.Fatalf("the admission of stored delivery %d was refused", pi)
	}
	return pi
}

// testRealPubRelSeed is one stored exchange, as production left it.
type testRealPubRelSeed struct {
	pi      uint16
	nonce   string // the slot's exchange nonce
	lin     string // the obligation identity, the exchange's key
	subject string // the slot's subject
}

// testSeedRealPubRelReady admits a stored QoS 2 delivery and answers it with the real PUBREC handler,
// leaving the slot at pubrel_ready naming its canonical PUBREL, the exchange at PUBREC-observed, and
// the pending PUBREL entry the handler installed, its PUBREL not yet sent.
func testSeedRealPubRelReady(t *testing.T, e *testInflightEnv) testRealPubRelSeed {
	t.Helper()
	pi := e.trackStored(t, 2)
	// The connection's PUBREL queue is another goroutine's for the length of the handler, so the
	// PUBREL it queues is not sent here: a test makes the emissions it is about (testEmitPubRel).
	order := &e.c.mqtt.order
	e.sess.mu.Lock()
	order.relsOwned = true
	e.sess.mu.Unlock()
	if err := e.c.mqttProcessPublishReceived(pi, true, mqttReasonSuccess); err != nil {
		t.Fatalf("the PUBREC for packet identifier %d was not recorded: %v", pi, err)
	}
	e.sess.mu.Lock()
	order.rels, order.relsOwned = nil, false
	gen := e.sess.gen
	subject := mqttInflightSubject(e.sess.idHash, gen, pi)
	e.sess.mu.Unlock()
	rec, smsg, err := e.asm.loadInflightRecord(subject)
	if err != nil || rec == nil || smsg == nil {
		t.Fatalf("the seeded slot does not load: %+v (%v)", rec, err)
	}
	if rec.State != mqttInflightPubRelReady || rec.RelSubj == _EMPTY_ || rec.ActionToken != _EMPTY_ {
		t.Fatalf("the PUBREC left the slot at %+v, want pubrel_ready naming its canonical PUBREL with no action", rec)
	}
	x, _, xerr := e.asm.jsa.loadOutboundExchange(e.sess.id, e.asm.sessStreamEpoch, gen, rec.Lin)
	if xerr != nil || x == nil || x.Phase != mqttExchangePubRecObserved {
		t.Fatalf("the PUBREC left the exchange at %+v (%v), want PUBREC-observed", x, xerr)
	}
	return testRealPubRelSeed{pi: pi, nonce: rec.Nonce, lin: rec.Lin, subject: subject}
}

// testEmitPubRel makes one emission of the seeded exchange's PUBREL, and reports whether it is settled
// for this connection.
func testEmitPubRel(e *testInflightEnv, s testRealPubRelSeed) bool {
	return e.sess.emitRetainedPubRelOnce(e.c, s.pi, s.nonce, nil)
}

// testCompleteStored records the seeded exchange as completed by its PUBCOMP, through the production
// operation alone: the slot stands at pubrel_terminal, and none of its cleanup has run.
func testCompleteStored(t *testing.T, e *testInflightEnv, s testRealPubRelSeed) {
	t.Helper()
	cur, smsg, err := e.asm.loadInflightRecord(s.subject)
	if err != nil || cur == nil || smsg == nil {
		t.Fatalf("loading the slot to complete: %+v (%v)", cur, err)
	}
	if _, err := e.asm.jsa.opAdvanceExchangeAck(&mqttAdvanceExchangeAckRequest{
		ID: e.sess.id, Epoch: e.asm.sessStreamEpoch, Txn: mqttNewInflightNonce(), Op: "op-ack",
		Gen: e.sess.gen, Nonce: s.lin, To: mqttExchangeTerminal, Acq: cur.Acq,
		Register: cur, RegisterSeq: smsg.Sequence,
	}); err != nil {
		t.Fatalf("completing the exchange: %v", err)
	}
	if after := testRealSlot(t, e, s); after == nil || after.State != mqttInflightPubRelTerminal {
		t.Fatalf("the completed exchange's slot is %+v, want pubrel_terminal", after)
	}
}

// testSupersedeAcceptance moves the standing authority to a successor's tenure, as another broker's
// accept does: the acceptance e's connection holds no longer serves.
func testSupersedeAcceptance(t *testing.T, e *testInflightEnv) {
	t.Helper()
	al := e.asm.jsa.loadOutboundAuthority(e.sess.id, e.asm.sessStreamEpoch)
	if al.status != mqttOutboundValid || al.rec == nil {
		t.Fatalf("no authority to displace: %+v", al)
	}
	succ := *al.rec
	succ.Tenure, succ.Rev, succ.Txn = mqttNewInflightNonce(), al.rec.Rev+1, "txn-successor"
	body, err := json.Marshal(&succ)
	if err != nil {
		t.Fatalf("marshalling the successor authority: %v", err)
	}
	msg, hdr := mqttFrameBatchWrite(al.seq, body, _EMPTY_, 0, false)
	if _, err := e.asm.jsa.storeMsg(mqttOutboundAuthoritySubject(getHash(e.sess.id)), hdr, msg); err != nil {
		t.Fatalf("installing the successor's tenure: %v", err)
	}
	if ent, _ := e.c.outboundEntitlement(); ent.Tenure == succ.Tenure {
		t.Fatal("the fixture connection must still carry its own, displaced, entitlement")
	}
}

// testHookPubRelWrite runs h inside the send section of every PUBREL, after its write entry succeeded
// and before the write. PROCESS-GLOBAL: for serial tests only.
func testHookPubRelWrite(h func(act *mqttSendAction)) (restore func()) {
	prev := mqttTestRetainedPubRelEnteredV.Swap(&h)
	return mqttTestRestoreOnce(func() { mqttTestRetainedPubRelEnteredV.Store(prev) })
}

// testCanonicalStands reports whether the seeded exchange's canonical PUBREL is still stored.
func testCanonicalStands(t *testing.T, e *testInflightEnv, relSubj string) bool {
	t.Helper()
	_, err := e.asm.jsa.loadLastMsgFor(mqttSessStreamName, relSubj)
	if err != nil && isErrorOtherThan(err, JSNoMessageFoundErr) {
		t.Fatalf("reading the canonical PUBREL on %q: %v", relSubj, err)
	}
	return err == nil
}

// testRealSlot reads the seeded slot from the store (nil when absent).
func testRealSlot(t *testing.T, e *testInflightEnv, s testRealPubRelSeed) *mqttInflightRecord {
	t.Helper()
	rec, smsg, err := e.asm.loadInflightRecord(s.subject)
	if err != nil {
		t.Fatalf("reading the slot: %v", err)
	}
	if smsg == nil {
		return nil
	}
	return rec
}

// testMaterializeCopy reserves, chunks and seals one copy, returning the READY manifest and
// its sequence.
func testMaterializeCopy(t *testing.T, asm *mqttAccountSessionManager, id, epoch string, auth *mqttOutboundAuthority,
	payload, inc string, data []byte, qos byte) (*mqttRetainedManifest, uint64) {
	t.Helper()
	mat := &mqttRetainedMaterial{Topic: "rt/" + payload, QoS: qos, Data: data}
	slices, err := mqttRetainedChunkPlan(data, 0)
	if err != nil {
		t.Fatalf("chunk plan: %v", err)
	}
	m, _, err := asm.jsa.opReserveRetainedPayload(id, epoch, "rsv-"+payload, "op-rsv-"+payload,
		auth.Gen, auth.Tenure, inc, payload, mat, uint64(len(slices)))
	if err != nil {
		t.Fatalf("reserving payload %q was refused: %v", payload, err)
	}
	_, mSeq, err := asm.jsa.loadRetainedManifest(id, epoch, auth.Gen, payload)
	if err != nil {
		t.Fatalf("the reserved manifest does not load back: %v", err)
	}
	if len(slices) > 0 {
		m, _, err = asm.jsa.opWriteRetainedChunks("chk-"+payload, "op-chk-"+payload, auth.Tenure, m, mSeq, slices)
		if err != nil {
			t.Fatalf("writing payload %q's chunks was refused: %v", payload, err)
		}
		_, mSeq, _ = asm.jsa.loadRetainedManifest(id, epoch, auth.Gen, payload)
	}
	_, _, err = asm.jsa.opSealRetainedPayload("seal-"+payload, "op-seal-"+payload, auth.Tenure, m, mSeq)
	if err != nil {
		t.Fatalf("sealing payload %q was refused: %v", payload, err)
	}
	m, mSeq, err = asm.jsa.loadRetainedManifest(id, epoch, auth.Gen, payload)
	if err != nil || m.State != mqttManifestReady {
		t.Fatalf("the sealed manifest is %+v (%v), want READY", m, err)
	}
	return m, mSeq
}

// testRealBaseLoad is what a load hook delegates to: any hook already installed, else the store.
func testRealBaseLoad(e *testInflightEnv) func(string) (*mqttInflightRecord, *StoredMsg, error) {
	e.asm.mu.RLock()
	hook := e.asm.testInflightLoad
	e.asm.mu.RUnlock()
	if hook != nil {
		return hook
	}
	return e.asm.jsa.loadInflightRecord
}
