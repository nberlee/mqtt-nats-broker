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
	"sync"
	"sync/atomic"
	"testing"
)

// An ordinary register-backed delivery is QoS 2: an ordinary QoS 1 delivery takes the fast path
// and no register (qos1_fast.go). The admission refuses any other QoS before a single write, and a
// pair replacement refuses an ordinary occupant at any QoS but 2 rather than replace a record this
// format does not define. Both are witnessed with both dependencies ready, so neither refusal is
// the readiness's, and each beside a QoS 2 control on the same fixture that is admitted.

// testOrdinaryAdmissionReady builds both of an ordinary admission's dependencies on the real store,
// accepts the connection, and proves the readiness passes, so a refusal that follows is not it.
func testOrdinaryAdmissionReady(t *testing.T, clientID string) *testInflightEnv {
	t.Helper()
	e := testNewInflightEnv(t, clientID)
	testReadyForRealPubRelDelivery(t, e)
	e.admissionPrerequisites(t, testRealPubRelSrcDur, 2)
	e.acceptUnderServingAuthority(t)
	ent, _ := e.c.outboundEntitlement()
	if deps, ok := e.sess.assembleAdmitDeps(e.c, testRealPubRelSrcDur, e.asm.sessStreamEpoch, ent.Gen); !ok || len(deps) != 2 {
		t.Fatalf("fixture: both dependencies must be ready, so a refusal is not the readiness's: %+v ready=%v", deps, ok)
	}
	return e
}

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

// testAllocateOrdinary allocates an identifier for an ordinary delivery the way the delivery
// callback does and returns it with its register nonce.
func testAllocateOrdinary(t *testing.T, e *testInflightEnv, sseq uint64) (uint16, string) {
	t.Helper()
	e.sess.mu.Lock()
	pi, isNew := e.sess.trackPublish(testRealPubRelSrcDur, testInflightAckSubject(testRealPubRelSrcDur, sseq, 1), mqttOfferOrigin{})
	e.sess.mu.Unlock()
	if pi == 0 || !isNew {
		t.Fatalf("trackPublish(%s/%d): pi=%d isNew=%v", testRealPubRelSrcDur, sseq, pi, isNew)
	}
	return pi, e.nonceOf(pi)
}

// TestOrdinaryAdmissionRefusesQoS1BeforeAnyWrite: admitInflightPublish refuses an ordinary
// delivery at QoS 1 and abandons its allocation, with no admission write and no JetStream request
// of any kind; the same env then admits a QoS 2 delivery of the same source, so the refusal is the
// QoS's and not the fixture's.
func TestOrdinaryAdmissionRefusesQoS1BeforeAnyWrite(t *testing.T) {
	t.Parallel()
	e := testOrdinaryAdmissionReady(t, "ordinary-admission-qos1")
	writes := testCountAdmitWrites(t, e, nil)
	o := testObserveJSA(t, &e.asm.jsa)

	pi, nonce := testAllocateOrdinary(t, e, testRealPubRelSrcSeq)
	e.sess.mu.Lock()
	idHash := e.sess.idHash
	subject := mqttInflightSubject(idHash, e.sess.gen, pi)
	e.sess.mu.Unlock()
	// Every request but the broker's own background walks (the Will claim loop polls throughout),
	// whose filters name no session.
	every := func(target string) bool {
		filter, walk := strings.CutPrefix(target, testJSAWalkTarget)
		return !walk || strings.Contains(filter, idHash)
	}
	m := o.mark()
	if e.sess.admitInflightPublish(e.c, pi, 1, testRealPubRelSrcDur, testRealPubRelSrcSeq, nonce, nil) {
		t.Fatal("an ordinary QoS 1 delivery was admitted")
	}
	if n := writes.Load(); n != 0 {
		t.Fatalf("the refused QoS 1 admission made %d admission writes, want none", n)
	}
	if n := o.sends(m, every); n != 0 {
		t.Fatalf("the refused QoS 1 admission made %d JetStream requests, want none: %q", n, o.sentSubjects(m, every))
	}
	e.sess.mu.Lock()
	left := e.sess.pendingPublish[pi]
	e.sess.mu.Unlock()
	if left != nil {
		t.Fatalf("the refused admission's allocation was not abandoned: %+v", left)
	}
	if cur, smsg, err := e.asm.loadInflightRecord(subject); err != nil || cur != nil || smsg != nil {
		t.Fatalf("a register stands for the refused QoS 1 admission: %+v (%v)", cur, err)
	}

	// CONTROL: the next delivery of the same source, at QoS 2, is admitted on the same fixture. It is the
	// refused message's re-offer: a later message would wait for it (withheld_order.go).
	pi2, nonce2 := testAllocateOrdinary(t, e, testRealPubRelSrcSeq)
	if !e.sess.admitInflightPublish(e.c, pi2, 2, testRealPubRelSrcDur, testRealPubRelSrcSeq, nonce2, nil) {
		t.Fatal("control: the QoS 2 admission on the same fixture was refused")
	}
	if writes.Load() == 0 {
		t.Fatal("control: the QoS 2 admission landed without an admission write")
	}
	if reg, _ := e.loadRegister(t, pi2); reg == nil || reg.QoS != 2 || reg.Nonce != nonce2 {
		t.Fatalf("control: the admitted register is not this allocation's QoS 2 register: %+v", reg)
	}
}

// testOrdinaryEdges is, for each resource an ordinary admission depends on (the source consumer,
// then the canonical PUBREL consumer), the set of obligations its edges name.
func testOrdinaryEdges(t *testing.T, e *testInflightEnv) (src, rel map[string]bool) {
	t.Helper()
	epoch := e.asm.sessStreamEpoch
	e.sess.mu.Lock()
	_, _, pubRelDur := mqttPubRelNames(e.sess.idHash, e.sess.gen)
	e.sess.mu.Unlock()
	edges := func(owned mqttOwnedStream, name string) map[string]bool {
		own, _, err := e.sess.jsa.loadNameOwnershipPhysical(epoch, owned, name)
		if err != nil || own == nil {
			t.Fatalf("reading the name ownership of %q: %+v (%v)", name, own, err)
		}
		out := map[string]bool{}
		for _, d := range testLoadResource(t, e, own.OwnerGen, own.OwnerInc).Deps {
			out[d.Nonce] = true
		}
		return out
	}
	return edges(mqttOwnedStreamMsgs, testRealPubRelSrcDur), edges(mqttOwnedStreamOut, pubRelDur)
}

// testLandOccupantRaw lands an ordinary obligation through a raw admission batch: register, unsent
// marker, exchange and duty at the given QoS, with the dependencies that QoS had. At QoS 2 it is
// what the production admission writes; at QoS 1 it is the ordinary QoS 1 obligation an earlier
// build admitted (on the source alone) and this one never writes — the undefined occupant a pair
// replacement must refuse. Both QoS go through this one route so the two cases differ in nothing
// else. The allocation stays on the session as its scheduling entry, as an admission leaves it.
func testLandOccupantRaw(t *testing.T, e *testInflightEnv, qos byte, sseq uint64) *testWithdrawFix {
	t.Helper()
	pi, nonce := testAllocateOrdinary(t, e, sseq)
	ent, _ := e.c.outboundEntitlement()
	epoch := e.asm.sessStreamEpoch
	deps, ok := e.sess.assembleAdmitDeps(e.c, testRealPubRelSrcDur, epoch, ent.Gen)
	if !ok {
		t.Fatal("fixture: the dependencies are not ready")
	}
	if qos == 1 {
		var src []mqttAdmitDependency
		for _, d := range deps {
			if d.Role == mqttRoleSourceReplay {
				src = append(src, d)
			}
		}
		deps = src
	}
	rec := freshRegisterLineage(&mqttInflightRecord{State: mqttInflightPublish, PI: pi, Dur: testRealPubRelSrcDur,
		Seq: sseq, QoS: qos, Nonce: nonce})
	if _, err := e.sess.jsa.opAdmitPublish(&mqttAdmitPublishRequest{
		ID: e.sess.id, Epoch: epoch, Txn: mqttNewInflightNonce(), Op: "op-admit-publish",
		Gen: ent.Gen, Tenure: ent.Tenure, Register: rec, Deps: deps,
	}); err != nil {
		t.Fatalf("fixture: landing the QoS %d occupant: %v", qos, err)
	}
	e.sess.mu.Lock()
	subject := mqttInflightSubject(e.sess.idHash, e.sess.gen, pi)
	gen := e.sess.gen
	e.sess.mu.Unlock()
	cur, _, err := e.asm.loadInflightRecord(subject)
	if err != nil || cur == nil || cur.Nonce != nonce || cur.QoS != qos {
		t.Fatalf("fixture: the landed occupant does not read back at QoS %d: %+v (%v)", qos, cur, err)
	}
	f := &testWithdrawFix{e: e, pi: pi, subject: subject, gen: gen, lin: cur.Lin, nonce: nonce, sseq: sseq}
	if x := f.exchange(t); x == nil || x.Phase != mqttExchangePublish || x.QoS != qos {
		t.Fatalf("fixture: the occupant's exchange is not at Publish at QoS %d: %+v", qos, x)
	}
	if !f.markerStands() {
		t.Fatal("fixture: the occupant's unsent marker does not stand, so it is not proven unsent")
	}
	return f
}

// TestPairReplacementRefusesAnOrdinaryQoS1Occupant: a same-delivery re-offer meeting a proven-unsent
// ordinary occupant decides a pair replacement. Over a QoS 2 occupant (the control) it lands a
// fresh QoS 2 obligation; over an ordinary QoS 1 occupant — a record this format does not define,
// and not a pending cancellation fence — it is refused before any replacement write, and the
// occupant's register, marker and exchange are left exactly as they stood. Both dependencies are
// ready throughout, so the refusal is the occupant QoS's, not the readiness's.
func TestPairReplacementRefusesAnOrdinaryQoS1Occupant(t *testing.T) {
	// The marker disposition seam is process-wide: not parallel.
	for _, tc := range []struct {
		name     string
		qos      byte
		replaced bool
	}{
		{name: "a QoS 2 occupant is replaced", qos: 2, replaced: true},
		{name: "an ordinary QoS 1 occupant is refused", qos: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var pairDecided bool
			var pairWrites int
			t.Cleanup(setMQTTTestMarkerDispositionHook(func(caller string, v mqttMarkerVerdict) {
				if caller == mqttMarkerCallerReplace && v.disposition == mqttMarkerReplacePair {
					mu.Lock()
					pairDecided = true
					mu.Unlock()
				}
			}))
			e := testOrdinaryAdmissionReady(t, "pair-replace-occupant-qos")
			f := testLandOccupantRaw(t, e, tc.qos, testRealPubRelSrcSeq)
			jsa, sess, epoch := &e.asm.jsa, e.sess, e.asm.sessStreamEpoch
			occupant, occSeq := f.register(t)
			markerSeq := jsa.loadOccupantMarkerLoad(f.subject).seq
			_, x0seq, xerr := jsa.loadOutboundExchange(sess.id, epoch, f.gen, f.lin)
			if occupant == nil || markerSeq == 0 || xerr != nil {
				t.Fatalf("fixture: occupant %+v at %d, marker at %d, exchange err %v", occupant, occSeq, markerSeq, xerr)
			}
			src0, rel0 := testOrdinaryEdges(t, e)
			if !src0[occupant.Lin] || rel0[occupant.Lin] != (tc.qos == 2) {
				t.Fatalf("fixture: the QoS %d occupant's edges: source %v, PUBREL %v", tc.qos, src0[occupant.Lin], rel0[occupant.Lin])
			}
			nonce := testW2InstallSuccessorEntry(f)
			testCountAdmitWrites(t, e, func(registerOnly bool, _ error) {
				mu.Lock()
				defer mu.Unlock()
				// The ladder's first attempt is the create-only admission, which the occupant's
				// register refuses; a write counts for the replacement arm only once it decided.
				if pairDecided && !registerOnly {
					pairWrites++
				}
			})

			admitted := sess.admitInflightPublish(e.c, f.pi, 2, testRealPubRelSrcDur, f.sseq, nonce, nil)

			mu.Lock()
			decided, wrote := pairDecided, pairWrites
			mu.Unlock()
			// ROUTE WITNESS: the ladder met the proven-unsent occupant and decided a pair replacement.
			if !decided {
				t.Fatal("fixture: the ladder never decided a pair replacement over the occupant")
			}
			ent, _ := e.c.outboundEntitlement()
			if _, ok := sess.assembleAdmitDeps(e.c, testRealPubRelSrcDur, epoch, ent.Gen); !ok {
				t.Fatal("fixture: the dependencies stopped being ready, so the outcome may be the readiness's")
			}
			if tc.replaced {
				if !admitted || wrote == 0 {
					t.Fatalf("control: the pair replacement over a QoS 2 occupant was admitted=%v after %d replacement writes", admitted, wrote)
				}
				heir, _ := f.register(t)
				if heir == nil || heir.Nonce != nonce || heir.QoS != 2 || heir.Lin == occupant.Lin {
					t.Fatalf("control: the heir is not a fresh QoS 2 obligation for %q: %+v (occupant %+v)", nonce, heir, occupant)
				}
				// The pair replacement replaces the obligation's edges on BOTH resources.
				src1, rel1 := testOrdinaryEdges(t, e)
				if !src1[heir.Lin] || !rel1[heir.Lin] || src1[occupant.Lin] || rel1[occupant.Lin] {
					t.Fatalf("control: the edges were not replaced on both resources: heir source %v PUBREL %v, occupant source %v PUBREL %v",
						src1[heir.Lin], rel1[heir.Lin], src1[occupant.Lin], rel1[occupant.Lin])
				}
				return
			}
			// TARGET: refused, with no replacement write, and the occupant untouched.
			if admitted {
				t.Fatal("a pair replacement was admitted over an ordinary QoS 1 occupant")
			}
			if wrote != 0 {
				t.Fatalf("the refused pair replacement made %d replacement writes, want none", wrote)
			}
			reg, regSeq := f.register(t)
			if reg == nil || regSeq != occSeq || reg.Nonce != occupant.Nonce || reg.Lin != occupant.Lin || reg.QoS != 1 {
				t.Fatalf("the occupant's register moved under a refused replacement: %+v at %d (was %+v at %d)", reg, regSeq, occupant, occSeq)
			}
			if ml := jsa.loadOccupantMarkerLoad(f.subject); ml.seq != markerSeq || !f.markerStands() {
				t.Fatalf("the occupant's unsent marker moved under a refused replacement: at %d (was %d)", ml.seq, markerSeq)
			}
			if x, xseq, lerr := jsa.loadOutboundExchange(sess.id, epoch, f.gen, f.lin); lerr != nil || x == nil ||
				x.Phase != mqttExchangePublish || xseq != x0seq {
				t.Fatalf("the occupant's exchange moved under a refused replacement: %+v at %d (was %d) err=%v", x, xseq, x0seq, lerr)
			}
			if xm, xerr := jsa.loadLastMsgFor(mqttSessStreamName, mqttExchangeSubject(sess.idHash, f.gen, nonce)); xm != nil ||
				!IsNatsErr(xerr, JSNoMessageFoundErr) {
				t.Fatalf("the refused replacement created an exchange for %q: %+v (%v)", nonce, xm, xerr)
			}
			// No edge for the heir on either resource, and the occupant's own edges as they stood.
			src1, rel1 := testOrdinaryEdges(t, e)
			if src1[nonce] || rel1[nonce] || !src1[occupant.Lin] || rel1[occupant.Lin] {
				t.Fatalf("the refused replacement moved an edge: heir source %v PUBREL %v, occupant source %v PUBREL %v",
					src1[nonce], rel1[nonce], src1[occupant.Lin], rel1[occupant.Lin])
			}
		})
	}
}

// TestAdmissionBatchAbandonsAnOrdinaryQoS1Item: the batched admission holds the same rule as the
// single one. A QoS 1 item of an ordinary subscription is abandoned with nothing written for it,
// and the QoS 2 item batched beside it is admitted (the control on the same batch).
func TestAdmissionBatchAbandonsAnOrdinaryQoS1Item(t *testing.T) {
	t.Parallel()
	b := testNewReadBackBatch(t, "batch-ordinary-qos1")
	refused, admitted := b.items[0], b.items[1]
	refused.qos = 1
	b.admit(t, nil)
	if refused.stored {
		t.Fatal("the batch admitted an ordinary QoS 1 item")
	}
	if cur, smsg, err := b.e.asm.loadInflightRecord(b.subject(refused)); err != nil || cur != nil || smsg != nil {
		t.Fatalf("a register stands for the abandoned QoS 1 item: %+v (%v)", cur, err)
	}
	b.e.sess.mu.Lock()
	left := b.e.sess.pendingPublish[refused.pi]
	b.e.sess.mu.Unlock()
	if left != nil && left.regNonce == refused.nonce {
		t.Fatalf("the QoS 1 item's allocation was not abandoned: %+v", left)
	}
	// CONTROL: the batch's QoS 2 item lands, so the batch itself was run.
	b.requireStoredLive(t, admitted)
	if b.writes.Load() == 0 {
		t.Fatal("control: the batch wrote nothing for its QoS 2 item")
	}
}
