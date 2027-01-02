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

import "testing"

// The deliveries an outbound exchange is admitted for, as fixtures: a shared group's QoS 1 delivery,
// the one that names its source, and a delivery of a retained copy, the one that holds a resource.

// testPairAcq is the acquisition a transition composed by hand names. No ledger lists it: the write
// boundary judges that the register and its exchange name one acquisition (mqttCheckSharedAcqPair),
// and only the admission OPERATION asks whether the group serves it (sharedSource).
func testPairAcq() mqttSharedAcqRef {
	return mqttSharedAcqRef{Group: mqttSharedGroupKey("pair", "foo"), Inc: 1, Acq: "PairAcquisition0000001"}
}

// testPairDur is the group durable testPairAcq holds.
func testPairDur() string { return mqttSharedDurableOf(testPairAcq()) }

// testPaired makes a hand-composed QoS 1 exchange that stores no message of its own the shared
// delivery it has to be, unless it already names its acquisition, and returns it.
func testPaired(x *mqttOutboundExchange) *mqttOutboundExchange {
	if x.QoS == 1 && x.SharedAcq == nil && x.RetainedOwner == _EMPTY_ && x.Body == _EMPTY_ {
		acq := testPairAcq()
		x.SharedAcq, x.PubQoS = &acq, 1
	}
	return x
}

// testSourceRegister is the register of a fresh QoS 1 delivery of one shared group's source message.
func testSourceRegister(pi uint16, dur string, seq uint64) *mqttInflightRecord {
	return freshRegisterLineage(&mqttInflightRecord{
		State: mqttInflightPublish, PI: pi, Dur: dur, Seq: seq, QoS: 1, Nonce: mqttNewInflightNonce(),
	})
}

// sharedSource is the shared group generation gen's QoS 1 deliveries come from: an acquisition the
// generation's ledger lists and the group serves, with the group's consumer standing. One per
// generation, made at the first use.
func (e *testOutboundEnv) sharedSource(t *testing.T, gen string) *mqttAdmitShared {
	t.Helper()
	if s := e.shared[gen]; s != nil {
		return s
	}
	const group, filter = "env-src", "foo"
	jsa := &e.asm.jsa
	acq := testPlantSharedAcq(t, e, gen, group)
	queue, deliver, dur := mqttSharedNames(group, filter, acq.Inc)
	if _, err := jsa.createDurableConsumer(&CreateConsumerRequest{Stream: mqttStreamName, Config: ConsumerConfig{
		Durable: dur, DeliverSubject: deliver, DeliverGroup: queue, AckPolicy: AckExplicit,
		DeliverPolicy: DeliverNew, FilterSubject: mqttStreamSubjectPrefix + filter,
	}}); err != nil {
		t.Fatalf("creating the group's consumer %q: %v", dur, err)
	}
	l := jsa.loadSharedLedger(e.id, e.epoch, gen)
	if l.status != mqttOutboundValid {
		t.Fatalf("the shared ledger of generation %q reads %v", gen, l.status)
	}
	if e.shared == nil {
		e.shared = map[string]*mqttAdmitShared{}
	}
	s := &mqttAdmitShared{Acq: acq, Tenure: l.rec.Tenure, PubQoS: 1}
	e.shared[gen] = s
	return s
}

// testAdmitShared admits one shared QoS 1 delivery through the operation surface and returns its
// register. The operation reads the authority, the ledger and the group itself, as it does for the
// delivery path; the fixture supplies the register and the acquisition and nothing else.
func testAdmitShared(t *testing.T, e *testOutboundEnv, txn string, pi uint16) *mqttInflightRecord {
	t.Helper()
	al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
	if al.status != mqttOutboundValid {
		t.Fatalf("the authority does not load back: status %v", al.status)
	}
	src := e.sharedSource(t, al.rec.Gen)
	reg := testSourceRegister(pi, mqttSharedDurableOf(src.Acq), 1)
	if _, err := e.asm.jsa.opAdmitPublish(&mqttAdmitPublishRequest{
		ID: e.id, Epoch: e.epoch, Txn: txn, Op: "op-" + txn,
		Gen: al.rec.Gen, Tenure: al.rec.Tenure, Register: reg, Shared: src,
	}); err != nil {
		t.Fatalf("the shared admission %s was refused: %v", txn, err)
	}
	return reg
}

// testAdmitStored admits one delivery of its own retained copy, whose owner resource it then holds.
// It returns the exchange's nonce and the resource's incarnation.
func testAdmitStored(t *testing.T, e *testOutboundEnv, txn string, pi uint16, qos byte) (nonce, inc string) {
	t.Helper()
	al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
	if al.status != mqttOutboundValid {
		t.Fatalf("the authority does not load back: status %v", al.status)
	}
	inc = "inc-" + txn
	m, mSeq := testRetainedMaterialize(t, e, al.rec, "pay-"+txn, inc, []byte("stored"), qos)
	return testRetainedAdmit(t, e, al.rec, pi, m, mSeq).Lin, inc
}

// testCloseCopy closes the manifest of the copy resource inc owns, which its delivery's ending allows.
func testCloseCopy(t *testing.T, e *testOutboundEnv, inc string) {
	t.Helper()
	r, _ := testBoundaryLoadResource(t, e, inc)
	m, mSeq, err := e.asm.jsa.loadRetainedManifest(e.id, e.epoch, testGen, r.Name)
	if err != nil {
		t.Fatalf("reading the manifest of %q: %v", inc, err)
	}
	if _, err := e.asm.jsa.opCloseRetainedManifest("txn-close-"+inc, "op-close-"+inc, m, mSeq); err != nil {
		t.Fatalf("closing the copy of %q was refused: %v", inc, err)
	}
}

// testSealCopy closes the copy resource inc owns and seals inc, its dependents as they stand.
func testSealCopy(t *testing.T, e *testOutboundEnv, inc string) {
	t.Helper()
	testCloseCopy(t, e, inc)
	if _, err := e.asm.jsa.opSealProvisioning(e.id, e.epoch, "txn-seal-"+inc, "op-seal-"+inc, testGen, inc); err != nil {
		t.Fatalf("sealing %q was refused: %v", inc, err)
	}
}
