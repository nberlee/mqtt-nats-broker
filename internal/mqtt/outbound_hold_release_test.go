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

// issue #107 7c-lc: an ending other than an acknowledgement's releases its holds in its own batch; an
// acknowledgement ending leaves them release-owed to a release-holds batch over its stored ending
// (outbound_release_holds.go); nothing else releases them.

// testRequireHolds asserts, for every hold x names, whether its resource still carries the edge.
// An exchange with no holds proves nothing here, so it is refused as a fixture.
func testRequireHolds(t *testing.T, jsa *mqttJSA, x *mqttOutboundExchange, standing bool) {
	t.Helper()
	if x == nil || len(x.Holds) == 0 {
		t.Fatalf("fixture: the obligation holds nothing, so its release proves nothing: %+v", x)
	}
	for _, h := range x.Holds {
		r, _, err := jsa.loadOutboundResource(x.ID, x.Epoch, x.Gen, h.Inc)
		if err != nil || r == nil {
			t.Fatalf("resource %q of %q does not load: %v", h.Inc, x.Nonce, err)
		}
		has := false
		for _, d := range r.Deps {
			if d == (mqttResourceEdge{Nonce: x.Nonce, Role: h.Role}) {
				has = true
			}
		}
		if has != standing {
			t.Fatalf("obligation %q (phase %d): its %s hold on %q stands=%v, want %v (deps %v)",
				x.Nonce, x.Phase, h.Role, h.Inc, has, standing, r.Deps)
		}
	}
}

// T1 at the operation surface: an acknowledgement ending leaves exactly its holds standing,
// release-owed, and a release-holds batch over it then releases exactly them; over a non-ending it
// releases nothing. The index names exactly what admission took.
func TestAckEndingLeavesItsHoldsOwed(t *testing.T) {
	for name, tc := range map[string]struct {
		incs  []string
		steps []mqttExchangePhase
		ended bool
	}{
		"QoS 1 PUBACK":            {[]string{"inc-src"}, []mqttExchangePhase{mqttExchangeTerminal}, true},
		"QoS 1 PUBACK, two holds": {[]string{"inc-src", "inc-src2"}, []mqttExchangePhase{mqttExchangeTerminal}, true},
		"QoS 1 unanswered":        {[]string{"inc-src"}, nil, false},
	} {
		t.Run(name, func(t *testing.T) {
			e, done := testNewEnv(t, "f105-holds-"+strings.ReplaceAll(strings.ToLower(name), " ", "-"))
			defer done()
			e.bootstrap(t, "txn-1")
			var want []mqttExchangeHold
			for _, inc := range tc.incs {
				testPlantResource(t, e, inc, mqttResourceSourceConsumer)
				want = append(want, mqttExchangeHold{Inc: inc, Role: mqttRoleSourceReplay})
			}
			nonce, _, _, _ := testAdmitQoS(t, e, "txn-adm", 7, 1, tc.incs...)

			x, _ := testLoadExchange(t, e, testGen, nonce)
			if !mqttHoldsEqual(x.Holds, want) {
				t.Fatalf("admission indexed holds %v, want %v", x.Holds, want)
			}
			testRequireHolds(t, &e.asm.jsa, x, true)

			for _, to := range tc.steps {
				if _, err := testAdvanceLive(t, &e.asm.jsa, e.id, e.epoch, testGen, nonce, to); err != nil {
					t.Fatalf("advancing to %d was refused: %v", to, err)
				}
			}
			end, _ := testLoadExchange(t, e, testGen, nonce)
			if !mqttHoldsEqual(end.Holds, want) {
				t.Fatalf("the holds index changed across the protocol: %v", end.Holds)
			}
			testRequireHolds(t, &e.asm.jsa, end, true)
			if _, err := e.asm.jsa.opReleaseHolds(e.id, e.epoch, testGen, []string{nonce}, nil,
				mqttNewInflightNonce(), nil); err != nil {
				t.Fatalf("the release-holds batch was refused: %v", err)
			}
			testRequireHolds(t, &e.asm.jsa, end, !tc.ended)
		})
	}
}

// T1, the acknowledgement arrow: a PUBACK ends the obligation and leaves its source hold standing,
// release-owed.
func TestAckEndingLeavesItsHoldOwed(t *testing.T) {
	e, done := testNewEnv(t, "f105-holds-ack")
	defer done()
	auth, _ := e.bootstrap(t, "txn-1")
	testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
	nonce, _, reg, seq := testAdmitQoS(t, e, "txn-adm", 7, 1, "inc-src")
	if _, err := e.asm.jsa.opAdvanceExchangeAck(&mqttAdvanceExchangeAckRequest{
		ID: e.id, Epoch: e.epoch, Txn: "txn-ack", Op: "op-ack",
		Gen: auth.Gen, Nonce: nonce, To: mqttExchangeTerminal, Acq: reg.Acq,
		Register: reg, RegisterSeq: seq,
	}); err != nil {
		t.Fatalf("the PUBACK advance was refused: %v", err)
	}
	end, _ := testLoadExchange(t, e, auth.Gen, nonce)
	if end.Phase != mqttExchangeTerminal {
		t.Fatalf("the exchange stands at %d, want terminal", end.Phase)
	}
	testRequireHolds(t, &e.asm.jsa, end, true)
}

// T1: a proven-unsent withdrawal releases the obligation's holds in its own batch, and an
// abandonment — which is not an ending — releases nothing.
func TestWithdrawalReleasesAndAbandonmentKeepsTheHolds(t *testing.T) {
	admitted := func(t *testing.T, id string) (*testOutboundEnv, *mqttOutboundAuthority, string, *mqttInflightRecord, string) {
		e, done := testNewEnv(t, id)
		t.Cleanup(done)
		auth, _ := e.bootstrap(t, "txn-1")
		testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
		nonce, subj, reg, _ := testAdmitQoS(t, e, "txn-adm", 7, 1, "inc-src")
		x, _ := testLoadExchange(t, e, testGen, nonce)
		testRequireHolds(t, &e.asm.jsa, x, true)
		return e, auth, nonce, reg, subj
	}
	t.Run("withdrawal", func(t *testing.T) {
		e, auth, nonce, reg, subj := admitted(t, "f105-holds-withdraw")
		if _, err := e.asm.jsa.opWithdrawUnsent(&mqttWithdrawUnsentRequest{
			ID: e.id, Epoch: e.epoch, Txn: mqttNewInflightNonce(), Op: "op-withdraw", Gen: testGen,
			Subject: subj, Nonce: reg.Nonce, Lin: reg.Lin,
			Licence: mqttEntitlementLicence(mqttOutboundEntitlement{Gen: auth.Gen, Tenure: auth.Tenure}, true),
		}); err != nil {
			t.Fatalf("the withdrawal was refused: %v", err)
		}
		x, _ := testLoadExchange(t, e, testGen, nonce)
		if x.Phase != mqttExchangeWithdrawnUnsent {
			t.Fatalf("the unsent obligation reads phase %d, want WithdrawnUnsent (%d)", x.Phase, mqttExchangeWithdrawnUnsent)
		}
		testRequireHolds(t, &e.asm.jsa, x, false)
	})
	t.Run("abandonment", func(t *testing.T) {
		e, auth, nonce, reg, subj := admitted(t, "f105-holds-abandon")
		if _, err := e.asm.jsa.opAbandonDeniedDelivery(&mqttAbandonDeliveryRequest{
			ID: e.id, Epoch: e.epoch, Txn: mqttNewInflightNonce(), Op: "op-abandon", VettedAcq: reg.Acq,
			Evidence: mqttDenyEvidence{Gen: auth.Gen, Tenure: auth.Tenure, Subject: subj, Dur: reg.Dur, Seq: reg.Seq,
				Nonce: reg.Nonce, Lin: reg.Lin, PI: reg.PI, Reason: mqttAbandonReasonACLDeny,
				Reply: testInflightAckSubject(reg.Dur, reg.Seq, 2)},
		}); err != nil {
			t.Fatalf("the abandonment was refused: %v", err)
		}
		// THE ABANDONMENT SUCCEEDED and the edges are untouched: a refusal alone would hide a
		// release on DeliveryAbandoned (M4).
		x, _ := testLoadExchange(t, e, testGen, nonce)
		if x.Phase != mqttExchangeDeliveryAbandoned {
			t.Fatalf("the exchange stands at phase %d, want DeliveryAbandoned", x.Phase)
		}
		testRequireHolds(t, &e.asm.jsa, x, true)
	})
}

// testHoldsLegitEnding composes a legitimate terminal ending of a QoS 1 obligation holding
// inc-src — an acknowledgement's, so without a release — and returns it uncommitted with the
// stored exchange.
func testHoldsLegitEnding(t *testing.T, e *testOutboundEnv, txn string) (*mqttAuthorityTransition, *mqttOutboundExchange) {
	t.Helper()
	nonce, _, _, _ := testAdmitQoS(t, e, "txn-adm-"+txn, 7, 1, "inc-src")
	cur, curSeq := testLoadExchange(t, e, testGen, nonce)
	al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
	tr, err := mqttAdvanceExchangeTransition(al.rec, al.seq, txn, "op-"+txn, cur, curSeq, mqttExchangeTerminal)
	if err != nil {
		t.Fatalf("composing the ending: %v", err)
	}
	// With its slot re-phase (the PUBACK's), so the only thing a test removes is the release.
	return testWithSlotMember(t, &e.asm.jsa, tr, testGen, nonce, mqttExchangeTerminal), cur
}

// testHoldsResourceMember returns the index of tr's member on resource inc, or -1.
func testHoldsResourceMember(e *testOutboundEnv, tr *mqttAuthorityTransition, inc string) int {
	subj := mqttResourceSubject(getHash(e.id), testGen, inc)
	for i, m := range tr.Extra {
		if m.subj == subj {
			return i
		}
	}
	return -1
}

// T2: the property, submitted DIRECTLY to the write boundary with every composer bypassed.
func TestEndingWithoutReleaseIsRefused(t *testing.T) {
	refused := func(t *testing.T, err error, why string) {
		t.Helper()
		if err == nil {
			t.Fatalf("the batch was ACCEPTED; want it refused by %q", why)
		}
		if !strings.Contains(err.Error(), why) {
			t.Fatalf("refused for another reason: %v (want %q)", err, why)
		}
	}

	t.Run("an acknowledgement ending without its release commits", func(t *testing.T) {
		e, done := testNewEnv(t, "f105-holds-t2a")
		defer done()
		e.bootstrap(t, "txn-1")
		testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
		tr, cur := testHoldsLegitEnding(t, e, "txn-bare")
		if _, err := e.asm.jsa.commitAuthorityTransition(tr); err != nil {
			t.Fatalf("the acknowledgement ending was refused: %v", err)
		}
		end, _ := testLoadExchange(t, e, testGen, cur.Nonce)
		testRequireHolds(t, &e.asm.jsa, end, true)
	})

	t.Run("an acknowledgement ending with its release is refused", func(t *testing.T) {
		e, done := testNewEnv(t, "f105-holds-t2b")
		defer done()
		e.bootstrap(t, "txn-1")
		testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
		tr, cur := testHoldsLegitEnding(t, e, "txn-ok")
		if err := e.asm.jsa.appendHoldReleases(tr, cur, mqttExchangeTerminal); err != nil {
			t.Fatalf("composing the release: %v", err)
		}
		_, err := e.asm.jsa.commitAuthorityTransition(tr)
		refused(t, err, "does not move that obligation into an ending")
	})

	t.Run("a release without an ending", func(t *testing.T) {
		e, done := testNewEnv(t, "f105-holds-t2c")
		defer done()
		e.bootstrap(t, "txn-1")
		testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
		nonce, _, _, _ := testAdmitQoS(t, e, "txn-adm", 7, 1, "inc-src")
		err := testReleaseDependency(t, e, "inc-src", nonce, "txn-rel")
		refused(t, err, "does not move that obligation into an ending")
	})

	t.Run("a release against a stored ending", func(t *testing.T) {
		// An ended exchange whose hold still stands is release-owed, and only a release-holds
		// batch releases it: the standalone dependency release of another kind is refused.
		e, done := testNewEnv(t, "f105-holds-t2d")
		defer done()
		e.bootstrap(t, "txn-1")
		testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
		nonce, _, _, _ := testAdmitQoS(t, e, "txn-adm", 7, 1, "inc-src")
		x, xSeq := testLoadExchange(t, e, testGen, nonce)
		ended := *x
		ended.Phase = mqttExchangeTerminal
		b, _ := json.Marshal(&ended)
		msg, hdr := mqttFrameBatchWrite(xSeq, b, _EMPTY_, 0, false)
		if _, err := e.asm.jsa.storeMsg(mqttExchangeSubject(getHash(e.id), testGen, nonce), hdr, msg); err != nil {
			t.Fatalf("planting the contradiction: %v", err)
		}
		err := testReleaseDependency(t, e, "inc-src", nonce, "txn-rel")
		refused(t, err, "does not move that obligation into an ending")
	})

	// UNDER A RELEASING KIND the resource member is a hold release and nothing else (P-4, M22),
	// here a release-holds batch over a stored acknowledgement ending.
	for name, edit := range map[string]func(t *testing.T, e *testOutboundEnv, tr *mqttAuthorityTransition, i int){
		"an added edge": func(t *testing.T, e *testOutboundEnv, tr *mqttAuthorityTransition, i int) {
			var r mqttOutboundResource
			_ = json.Unmarshal(tr.Extra[i].body, &r)
			r.Deps = append(r.Deps, mqttResourceEdge{Nonce: mqttNewInflightNonce(), Role: mqttRoleSourceReplay})
			tr.Extra[i].body, _ = json.Marshal(&r)
		},
		"a state change": func(t *testing.T, e *testOutboundEnv, tr *mqttAuthorityTransition, i int) {
			var r mqttOutboundResource
			_ = json.Unmarshal(tr.Extra[i].body, &r)
			r.State, r.AuthTxn = mqttResourceDeleteAuthorized, tr.Attempt.Txn
			tr.Extra[i].body, _ = json.Marshal(&r)
		},
		"a provisioning change": func(t *testing.T, e *testOutboundEnv, tr *mqttAuthorityTransition, i int) {
			var r mqttOutboundResource
			_ = json.Unmarshal(tr.Extra[i].body, &r)
			// TOGGLED, so the edit is a change whatever the fixture planted.
			if r.Prov == mqttProvisioningSealed {
				r.Prov = mqttProvisioningPending
			} else {
				r.Prov = mqttProvisioningSealed
			}
			tr.Extra[i].body, _ = json.Marshal(&r)
		},
		"a resource create": func(t *testing.T, e *testOutboundEnv, tr *mqttAuthorityTransition, i int) {
			fresh := &mqttOutboundResource{ID: e.id, Epoch: e.epoch, Gen: testGen, Inc: "inc-new",
				Kind: mqttResourceSourceConsumer, Name: "$MQTT_inc-new", State: mqttResourceLive,
				Prov: mqttProvisioningPending, Deps: []mqttResourceEdge{},
				ProvTenure: e.asm.jsa.loadOutboundAuthority(e.id, e.epoch).rec.Tenure}
			b, _ := json.Marshal(fresh)
			tr.Extra = append(tr.Extra, mqttTransitionMember{
				subj: mqttResourceSubject(getHash(e.id), testGen, "inc-new"), expect: 0, body: b})
		},
		"a release of an obligation this batch does not end": func(t *testing.T, e *testOutboundEnv, tr *mqttAuthorityTransition, i int) {
			// A second obligation on the same resource; drop ITS edge too, under this ending.
			other, _, _, _ := testAdmitQoS(t, e, "txn-adm-other", 8, 1, "inc-src")
			r, seq := testBoundaryLoadResource(t, e, "inc-src")
			var keep []mqttResourceEdge
			for _, d := range r.Deps {
				if d.Nonce != other {
					keep = append(keep, d)
				}
			}
			var mine mqttOutboundResource
			_ = json.Unmarshal(tr.Extra[i].body, &mine)
			out := []mqttResourceEdge{}
			for _, d := range keep {
				for _, m := range mine.Deps {
					if d == m {
						out = append(out, d)
					}
				}
			}
			r.Deps = out
			tr.Extra[i].body, _ = json.Marshal(r)
			tr.Extra[i].expect = seq
		},
	} {
		t.Run("release kind refuses "+name, func(t *testing.T) {
			e, done := testNewEnv(t, "f105-holds-k-"+strings.ReplaceAll(name, " ", "-"))
			defer done()
			e.bootstrap(t, "txn-1")
			testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
			ending, cur := testHoldsLegitEnding(t, e, "txn-k")
			if _, err := e.asm.jsa.commitAuthorityTransition(ending); err != nil {
				t.Fatalf("fixture: the acknowledgement ending was refused: %v", err)
			}
			tr := testReleaseBatch(t, e, cur.Nonce, []string{"inc-src"})
			i := testHoldsResourceMember(e, tr, "inc-src")
			if i < 0 {
				t.Fatal("fixture: the release carries no resource member")
			}
			edit(t, e, tr, i)
			if _, err := e.asm.jsa.commitAuthorityTransition(tr); err == nil {
				t.Fatalf("a release kind carried %s", name)
			}
			// AND NOTHING LANDED.
			end, _ := testLoadExchange(t, e, testGen, cur.Nonce)
			testRequireHolds(t, &e.asm.jsa, end, true)
		})
	}
}

// T3: the index is derived from the admitted edges, in both directions.
func TestHoldsMatchAdmittedEdges(t *testing.T) {
	for name, edit := range map[string]func(x *mqttOutboundExchange){
		"missing": func(x *mqttOutboundExchange) { x.Holds = nil },
		"extra": func(x *mqttOutboundExchange) {
			x.Holds = append(x.Holds, mqttExchangeHold{Inc: "inc-ghost", Role: mqttRoleSourceReplay})
		},
		"wrong role": func(x *mqttOutboundExchange) {
			x.Holds = []mqttExchangeHold{{Inc: "inc-src", Role: mqttRoleRetainedMaterial}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			e, done := testNewEnv(t, "f105-holds-t3-"+strings.ReplaceAll(name, " ", "-"))
			defer done()
			auth, authSeq := e.bootstrap(t, "txn-1")
			src, srcSeq := testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
			adm := testAdmission(e, auth, authSeq, "txn-adm", 7,
				[]mqttResourceDependency{{Resource: src, Seq: srcSeq, Role: mqttRoleSourceReplay}})
			tr, err := mqttAdmitPublishTransition(adm)
			if err != nil {
				t.Fatalf("composing the admission: %v", err)
			}
			subj := mqttExchangeSubject(getHash(e.id), testGen, adm.Exchange.Nonce)
			for i := range tr.Extra {
				if tr.Extra[i].subj != subj {
					continue
				}
				var x mqttOutboundExchange
				if err := json.Unmarshal(tr.Extra[i].body, &x); err != nil {
					t.Fatal(err)
				}
				edit(&x)
				tr.Extra[i].body, _ = json.Marshal(&x)
			}
			if _, err := e.asm.jsa.commitAuthorityTransition(tr); err == nil {
				t.Fatalf("an admission with a %s holds index was accepted", name)
			}
		})
	}

	t.Run("immutable after admission", func(t *testing.T) {
		e, done := testNewEnv(t, "f105-holds-t3-immutable")
		defer done()
		e.bootstrap(t, "txn-1")
		testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
		testPlantResource(t, e, "inc-src2", mqttResourceSourceConsumer)
		nonce, _, _, _ := testAdmitQoS(t, e, "txn-adm", 7, 1, "inc-src", "inc-src2")
		cur, curSeq := testLoadExchange(t, e, testGen, nonce)
		al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
		tr, err := mqttAdvanceExchangeTransition(al.rec, al.seq, "txn-pa", "op-pa", cur, curSeq, mqttExchangeTerminal)
		if err != nil {
			t.Fatal(err)
		}
		tr = testWithSlotMember(t, &e.asm.jsa, tr, testGen, nonce, mqttExchangeTerminal)
		var x mqttOutboundExchange
		_ = json.Unmarshal(tr.Extra[0].body, &x)
		x.Holds = x.Holds[:1]
		tr.Extra[0].body, _ = json.Marshal(&x)
		if _, err := e.asm.jsa.commitAuthorityTransition(tr); err == nil {
			t.Fatal("an advance rewrote the holds index")
		}
	})
}

// testSealMember builds a member sealing resource inc (LIVE, PENDING) at its standing sequence: a
// change with NO edge of its own, which only the ending-kind confinement refuses (H-2).
func testSealMember(t *testing.T, jsa *mqttJSA, id, epoch, gen, inc string) mqttTransitionMember {
	t.Helper()
	r, seq, err := jsa.loadOutboundResource(id, epoch, gen, inc)
	if err != nil || r == nil {
		t.Fatalf("loading %q: %v", inc, err)
	}
	if r.Prov == mqttProvisioningSealed {
		t.Fatalf("fixture: %q must be unsealed for the seal to be a change", inc)
	}
	sealed := *r
	sealed.Prov = mqttProvisioningSealed
	b, _ := json.Marshal(&sealed)
	return mqttTransitionMember{subj: mqttResourceSubject(getHash(id), gen, inc), expect: seq, body: b}
}

// H-2: an ending batch may not carry a SEPARATE resource member, here another resource's seal.
func TestEndingBatchCarriesNoUnrelatedResource(t *testing.T) {
	t.Run("advance", func(t *testing.T) {
		e, done := testNewEnv(t, "f105-holds-h2-adv")
		defer done()
		e.bootstrap(t, "txn-1")
		testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
		testPlantUnsealedResource(t, e, "inc-other", mqttResourceSourceConsumer)
		tr, cur := testHoldsLegitEnding(t, e, "txn-h2")
		tr = testWithHoldReleases(t, e, tr, cur, mqttExchangeTerminal)
		tr.Extra = append(tr.Extra, testSealMember(t, &e.asm.jsa, e.id, e.epoch, testGen, "inc-other"))
		_, err := e.asm.jsa.commitAuthorityTransition(tr)
		testRequireRefusal(t, err, "a resource member is an edge change")
		if r, _, _ := e.asm.jsa.loadOutboundResource(e.id, e.epoch, testGen, "inc-other"); r.Prov == mqttProvisioningSealed {
			t.Fatal("an ending batch sealed an unrelated resource")
		}
	})
	t.Run("withdraw", func(t *testing.T) {
		e, done := testNewEnv(t, "f105-holds-h2-withdraw")
		defer done()
		auth, _ := e.bootstrap(t, "txn-1")
		jsa := &e.asm.jsa
		testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
		testPlantUnsealedResource(t, e, "inc-other", mqttResourceSourceConsumer)
		_, subj, reg, _ := testAdmitQoS(t, e, "txn-adm", 7, 1, "inc-src")
		var refusal error
		hook := func(tr *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
			if tr.Attempt.Kind == mqttTransitionWithdrawUnsent {
				tr.Extra = append(tr.Extra, testSealMember(t, jsa, e.id, e.epoch, testGen, "inc-other"))
				_, refusal = send()
				return 0, refusal
			}
			return send()
		}
		jsa.testTransitionCommit.Store(&hook)
		_, _ = jsa.opWithdrawUnsent(&mqttWithdrawUnsentRequest{
			ID: e.id, Epoch: e.epoch, Txn: mqttNewInflightNonce(), Op: "op-withdraw", Gen: testGen,
			Subject: subj, Nonce: reg.Nonce, Lin: reg.Lin,
			Licence: mqttEntitlementLicence(mqttOutboundEntitlement{Gen: auth.Gen, Tenure: auth.Tenure}, true),
		})
		jsa.testTransitionCommit.Store(nil)
		testRequireRefusal(t, refusal, "a resource member is an edge change")
		if r, _, _ := jsa.loadOutboundResource(e.id, e.epoch, testGen, "inc-other"); r.Prov == mqttProvisioningSealed {
			t.Fatal("a withdrawal batch sealed an unrelated resource")
		}
	})
}

// H-3: an ADMISSION batch — ordinary, and a pair replacement — may not carry a separate resource
// member either: outside dispose-resource a resource overwrite is an edge change.
func TestAdmissionBatchCarriesNoUnrelatedResource(t *testing.T) {
	t.Run("ordinary admission", func(t *testing.T) {
		e, done := testNewEnv(t, "f105-holds-h3-adm")
		defer done()
		e.bootstrap(t, "txn-1")
		testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
		testPlantUnsealedResource(t, e, "inc-other", mqttResourceSourceConsumer)
		var refusal error
		hook := func(tr *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
			if tr.Attempt.Kind == mqttTransitionAdmitExchange {
				tr.Extra = append(tr.Extra, testSealMember(t, &e.asm.jsa, e.id, e.epoch, testGen, "inc-other"))
				_, refusal = send()
				return 0, refusal
			}
			return send()
		}
		e.asm.jsa.testTransitionCommit.Store(&hook)
		al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
		_, _ = e.asm.jsa.opAdmitPublish(&mqttAdmitPublishRequest{
			ID: e.id, Epoch: e.epoch, Txn: "txn-adm", Op: "op-adm", Gen: al.rec.Gen, Tenure: al.rec.Tenure,
			Register: freshRegisterLineage(&mqttInflightRecord{State: mqttInflightPublish, PI: 7, Dur: "$MQTT_src",
				Seq: 1, QoS: 1, Nonce: mqttNewInflightNonce()}),
			Deps: []mqttAdmitDependency{{Inc: "inc-src", Role: mqttRoleSourceReplay}},
		})
		e.asm.jsa.testTransitionCommit.Store(nil)
		testRequireRefusal(t, refusal, "a resource member is an edge change")
		if r, _, _ := e.asm.jsa.loadOutboundResource(e.id, e.epoch, testGen, "inc-other"); r.Prov == mqttProvisioningSealed {
			t.Fatal("an admission sealed an unrelated resource")
		}
	})
	t.Run("pair replacement", func(t *testing.T) {
		r, done := testNewReplEnv(t, "f105-holds-h3-pair")
		defer done()
		testPlantUnsealedResource(t, r.testOutboundEnv, "inc-other", mqttResourceSourceConsumer)
		adm := r.replacingFor(t, mqttReplacePair, "txn-h3-pair")
		adm.Exchange = &mqttOutboundExchange{
			ID: r.id, Epoch: r.epoch, Gen: testGen, Nonce: adm.Register.Lin,
			PI: r.pi, QoS: r.occ.QoS, Phase: mqttExchangePublish,
			AdmitTxn: "txn-h3-pair", Tenure: adm.Auth.Tenure,
		}
		pred := *r.occExchange(t)
		pred.Phase = mqttExchangeSupersededUnsent
		adm.Predecessor, adm.PredecessorSeq = &pred, r.exchangeSeq(t, r.occLin)
		tr, err := mqttReplacePublishTransition(adm)
		if err != nil {
			t.Fatal(err)
		}
		tr.Extra = append(tr.Extra, testSealMember(t, &r.asm.jsa, r.id, r.epoch, testGen, "inc-other"))
		_, err = r.asm.jsa.commitAuthorityTransition(tr)
		testRequireRefusal(t, err, "a resource member is an edge change")
	})
}
