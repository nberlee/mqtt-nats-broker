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
	"strings"
	"sync/atomic"
	"testing"
)

// Only a shared QoS 1 delivery is admitted to a register that names its source: an ordinary QoS 1
// delivery takes the fast path (qos1_fast.go), an ordinary QoS 2 one its session's window
// (qos2_window.go), and a shared QoS 2 one stores its message (outbound_body.go). Each entrance
// refuses anything else before a single write, beside a shared QoS 1 control on the same fixture.

// testCountAdmitWrites counts every admission-boundary write the env's session makes.
func testCountAdmitWrites(t *testing.T, e *testInflightEnv, seen func(registerOnly bool, err error)) *atomic.Int32 {
	t.Helper()
	var writes atomic.Int32
	e.asm.mu.Lock()
	e.asm.testAdmitWrite = func(_ *mqttSession, registerOnly bool, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		writes.Add(1)
		out, err := write()
		if seen != nil {
			seen(registerOnly, err)
		}
		return out, err
	}
	e.asm.mu.Unlock()
	t.Cleanup(func() {
		e.asm.mu.Lock()
		e.asm.testAdmitWrite = nil
		e.asm.mu.Unlock()
	})
	return &writes
}

// testAllocateOffer allocates an identifier for an offer of dur the way the delivery callback does
// and returns it with its register nonce.
func testAllocateOffer(t *testing.T, e *testInflightEnv, dur string, sseq uint64) (uint16, string) {
	t.Helper()
	e.sess.mu.Lock()
	pi, isNew := e.sess.trackPublish(dur, testInflightAckSubject(dur, sseq, 1), mqttOfferOrigin{})
	e.sess.mu.Unlock()
	if pi == 0 || !isNew {
		t.Fatalf("trackPublish(%s/%d): pi=%d isNew=%v", dur, sseq, pi, isNew)
	}
	return pi, e.nonceOf(pi)
}

// testRequireNotAdmitted asserts the refused allocation is gone and no register stands for it.
func testRequireNotAdmitted(t *testing.T, e *testInflightEnv, pi uint16, nonce string) {
	t.Helper()
	e.sess.mu.Lock()
	left := e.sess.pendingPublish[pi]
	subject := mqttInflightSubject(e.sess.idHash, e.sess.gen, pi)
	e.sess.mu.Unlock()
	if left != nil && left.regNonce == nonce {
		t.Fatalf("the refused admission's allocation was not abandoned: %+v", left)
	}
	if cur, smsg, err := e.asm.loadInflightRecord(subject); err != nil || cur != nil || smsg != nil {
		t.Fatalf("a register stands for the refused admission: %+v (%v)", cur, err)
	}
}

// TestAdmissionRefusesAllButSharedQoS1BeforeAnyWrite: the admission abandons the allocation of
// any delivery that is not a shared QoS 1 one, with no admission write and no JetStream request of
// any kind; the same env then admits a shared QoS 1 delivery, so the refusal is the delivery's and
// not the fixture's.
func TestAdmissionRefusesAllButSharedQoS1BeforeAnyWrite(t *testing.T) {
	t.Parallel()
	r := newTestSharedAdmitRig(t, "admission-shared-qos1-only")
	e := r.e
	writes := testCountAdmitWrites(t, e, nil)
	o := testObserveJSA(t, &e.asm.jsa)
	// Every request but the broker's own background walks (the Will claim loop polls throughout),
	// whose filters name no session.
	every := func(target string) bool {
		filter, walk := strings.CutPrefix(target, testJSAWalkTarget)
		return !walk || strings.Contains(filter, e.sess.idHash)
	}
	for _, tc := range []struct {
		name string
		dur  string
		qos  byte
	}{
		{"an ordinary QoS 1 delivery", e.sess.idHash + "_ordinary1", 1},
		{"an ordinary QoS 2 delivery", e.sess.idHash + "_ordinary2", 2},
		{"a shared QoS 2 delivery", r.dur, 2},
	} {
		pi, nonce := testAllocateOffer(t, e, tc.dur, r.sseq)
		m := o.mark()
		if e.sess.admitSharedInflightPublish(e.c, pi, tc.qos, tc.dur, r.sseq, nonce, r.dep(), nil) {
			t.Fatalf("%s was admitted", tc.name)
		}
		if n := writes.Load(); n != 0 {
			t.Fatalf("%s: the refused admission made %d admission writes, want none", tc.name, n)
		}
		if n := o.sends(m, every); n != 0 {
			t.Fatalf("%s: the refused admission made %d JetStream requests, want none: %q", tc.name, n, o.sentSubjects(m, every))
		}
		testRequireNotAdmitted(t, e, pi, nonce)
	}

	// CONTROL: the refused shared message's re-offer, at QoS 1. A later message would wait for it
	// (withheld_order.go).
	pi, nonce := testAllocateOffer(t, e, r.dur, r.sseq)
	if !e.sess.admitSharedInflightPublish(e.c, pi, 1, r.dur, r.sseq, nonce, r.dep(), nil) {
		t.Fatal("control: the shared QoS 1 admission on the same fixture was refused")
	}
	if writes.Load() == 0 {
		t.Fatal("control: the shared QoS 1 admission landed without an admission write")
	}
	if reg, _ := e.loadRegister(t, pi); reg == nil || reg.QoS != 1 || reg.Nonce != nonce {
		t.Fatalf("control: the admitted register is not this allocation's QoS 1 register: %+v", reg)
	}
}

// TestAdmissionBatchAbandonsAllButSharedQoS1: the batched admission holds the same rule as the
// single one. An item that is not a shared QoS 1 delivery is abandoned with nothing written for
// it, and the shared QoS 1 item batched beside it is admitted (the control on the same batch).
func TestAdmissionBatchAbandonsAllButSharedQoS1(t *testing.T) {
	t.Parallel()
	r := newTestSharedAdmitRig(t, "batch-shared-qos1-only")
	e := r.e
	writes := testCountAdmitWrites(t, e, nil)
	item := func(dur string, sseq uint64, qos byte) *mqttBatchAdmission {
		pi, nonce := testAllocateOffer(t, e, dur, sseq)
		return &mqttBatchAdmission{pi: pi, qos: qos, jsDur: dur, sseq: sseq, nonce: nonce, shared: r.dep()}
	}
	admitted := item(r.dur, r.sseq, 1)
	refused := []*mqttBatchAdmission{
		item(e.sess.idHash+"_ordinary", r.sseq, 1),
		item(r.dur, r.sseq+1, 2),
	}
	e.sess.admitInflightPublishBatch(e.c, append(refused, admitted), nil)
	for _, it := range refused {
		if it.stored {
			t.Fatalf("the batch admitted a QoS %d item of %s", it.qos, it.jsDur)
		}
		testRequireNotAdmitted(t, e, it.pi, it.nonce)
	}
	// CONTROL: the batch's shared QoS 1 item lands, so the batch itself was run.
	if reg, _ := e.loadRegister(t, admitted.pi); !admitted.stored || reg == nil || reg.QoS != 1 || reg.Nonce != admitted.nonce {
		t.Fatalf("control: the shared QoS 1 item was not admitted: stored=%v register=%+v", admitted.stored, reg)
	}
	if writes.Load() == 0 {
		t.Fatal("control: the batch wrote nothing for its shared QoS 1 item")
	}
}
