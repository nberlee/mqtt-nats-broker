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

// A RESOURCE IS OVERWRITTEN BY AN ADMISSION OR A DISPOSAL AND BY NOTHING ELSE (issue #107 7c-lc): an admission
// takes the edge its stored delivery needs, and a dispose-resource transition carries every other step of a
// resource. Provisioning only creates one. An ending and a duty resolution release nothing, so neither carries one.

// testResourceOverwrite is an overwrite of resource inc at its standing sequence by its standing body.
func testResourceOverwrite(t *testing.T, e *testOutboundEnv, inc string) mqttTransitionMember {
	t.Helper()
	r, seq := testBoundaryLoadResource(t, e, inc)
	return testResourceMember(t, e, r, seq)
}

// TestOnlyAdmissionAndDisposalOverwriteAResource: each of the four kinds that end an obligation or resolve its
// duty refuses a resource member by its own rule, whether the member changes nothing or seals the resource,
// and the same batch without it lands.
//
// Mutations, one per kind: its member rule accepts a resource member -> the refusal is no longer that rule's.
func TestOnlyAdmissionAndDisposalOverwriteAResource(t *testing.T) {
	admitted := func(t *testing.T, e *testOutboundEnv) (string, string, *mqttInflightRecord, uint64) {
		t.Helper()
		e.bootstrap(t, "txn-1")
		return testAdmitQoS(t, e, "txn-adm", 7, 1)
	}
	// prepare stages the obligation and returns the composer of its batch: each call is an attempt of its
	// own, because a refused attempt is settled and cannot be submitted again.
	for name, tc := range map[string]struct {
		why     string
		prepare func(t *testing.T, e *testOutboundEnv) func() *mqttAuthorityTransition
	}{
		"advance": {"which is neither an exchange it advances nor an acknowledgement slot re-phase",
			func(t *testing.T, e *testOutboundEnv) func() *mqttAuthorityTransition {
				nonce, _, _, _ := admitted(t, e)
				return func() *mqttAuthorityTransition { return testComposeAck(t, e, nonce, mqttExchangeTerminal) }
			}},
		"resolve": {"which is not a duty it resolves",
			func(t *testing.T, e *testOutboundEnv) func() *mqttAuthorityTransition {
				nonce, _, _, _ := admitted(t, e)
				testFinishExchange(t, e, nonce)
				return func() *mqttAuthorityTransition { return testResolutionBatch(t, e, testDutyNaming(t, e, nonce)) }
			}},
		"discard": {"which is not the exchange it discards",
			func(t *testing.T, e *testOutboundEnv) func() *mqttAuthorityTransition {
				nonce, _, _, _ := admitted(t, e)
				testDiscardPlantClosure(t, &e.asm.jsa, e.id, e.epoch, testGen)
				return func() *mqttAuthorityTransition {
					x, xSeq := testLoadExchange(t, e, testGen, nonce)
					al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
					tr, err := mqttDiscardExchangeTransition(al.rec, al.seq, mqttNewInflightNonce(), "op-discard", x, xSeq)
					if err != nil {
						t.Fatalf("composing the discard: %v", err)
					}
					return tr
				}
			}},
		"withdraw": {"which is neither the register nor the exchange of the obligation it ends",
			func(t *testing.T, e *testOutboundEnv) func() *mqttAuthorityTransition {
				nonce, subj, reg, regSeq := admitted(t, e)
				return func() *mqttAuthorityTransition {
					x, xSeq := testLoadExchange(t, e, testGen, nonce)
					al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
					tr, err := mqttWithdrawUnsentTransition(al.rec, al.seq, mqttNewInflightNonce(), "op-withdraw", subj, reg, regSeq, x, xSeq)
					if err != nil {
						t.Fatalf("composing the withdrawal: %v", err)
					}
					return tr
				}
			}},
	} {
		t.Run(name, func(t *testing.T) {
			e, done := testNewEnv(t, "resource-member-"+name)
			defer done()
			compose := tc.prepare(t, e)
			testPlantUnsealedResource(t, e, "inc-other", mqttResourceSourceConsumer)
			for what, member := range map[string]mqttTransitionMember{
				"unchanged": testResourceOverwrite(t, e, "inc-other"),
				"sealed":    testSealMember(t, &e.asm.jsa, e.id, e.epoch, testGen, "inc-other"),
			} {
				tr := compose()
				tr.Extra = append(tr.Extra, member)
				_, err := e.asm.jsa.commitAuthorityTransition(tr)
				if err == nil || !strings.Contains(err.Error(), tc.why) {
					t.Fatalf("a batch carrying a resource %s was answered %v, want a refusal containing %q", what, err, tc.why)
				}
			}
			if r, _ := testBoundaryLoadResource(t, e, "inc-other"); r.Prov == mqttProvisioningSealed {
				t.Fatal("the refused batch sealed the resource")
			}
			if _, err := e.asm.jsa.commitAuthorityTransition(compose()); err != nil {
				t.Fatalf("fixture: the batch without the resource was refused, so it was not otherwise legal: %v", err)
			}
		})
	}
}

// testSealMember builds a member sealing resource inc (LIVE, PENDING) at its standing sequence: a
// change with NO edge of its own, which only the confinement of resource members refuses.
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

// An ending batch may not carry a SEPARATE resource member, here another resource's seal, and the boundary
// says so by itself: the member is added past the kind's own member rule, and the rule every kind but
// dispose-resource shares refuses it.
func TestEndingBatchCarriesNoUnrelatedResource(t *testing.T) {
	// refusedBeside commits through act with the seal of inc-other added to each batch of the kind.
	refusedBeside := func(t *testing.T, e *testOutboundEnv, kind mqttTransitionKind, act func()) {
		t.Helper()
		jsa := &e.asm.jsa
		testPlantUnsealedResource(t, e, "inc-other", mqttResourceSourceConsumer)
		var refusal error
		hook := func(tr *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
			if tr.Attempt.Kind == kind {
				tr.Extra = append(tr.Extra, testSealMember(t, jsa, e.id, e.epoch, testGen, "inc-other"))
				_, refusal = send()
				return 0, refusal
			}
			return send()
		}
		jsa.testTransitionCommit.Store(&hook)
		act()
		jsa.testTransitionCommit.Store(nil)
		testRequireRefusal(t, refusal, "a resource member is an edge change")
		if r, _, _ := jsa.loadOutboundResource(e.id, e.epoch, testGen, "inc-other"); r.Prov == mqttProvisioningSealed {
			t.Fatal("an ending batch sealed an unrelated resource")
		}
	}
	t.Run("advance", func(t *testing.T) {
		e, done := testNewEnv(t, "resource-beside-adv")
		defer done()
		e.bootstrap(t, "txn-1")
		nonce, _, _, _ := testAdmitQoS(t, e, "txn-adm", 7, 1)
		tr := testComposeAck(t, e, nonce, mqttExchangeTerminal)
		refusedBeside(t, e, mqttTransitionAdvanceExchange, func() { _, _ = e.asm.jsa.commitAuthorityTransition(tr) })
	})
	t.Run("withdraw", func(t *testing.T) {
		e, done := testNewEnv(t, "resource-beside-withdraw")
		defer done()
		auth, _ := e.bootstrap(t, "txn-1")
		_, subj, reg, _ := testAdmitQoS(t, e, "txn-adm", 7, 1)
		refusedBeside(t, e, mqttTransitionWithdrawUnsent, func() {
			_, _ = e.asm.jsa.opWithdrawUnsent(&mqttWithdrawUnsentRequest{
				ID: e.id, Epoch: e.epoch, Txn: mqttNewInflightNonce(), Op: "op-withdraw", Gen: testGen,
				Subject: subj, Nonce: reg.Nonce, Lin: reg.Lin,
				Licence: mqttEntitlementLicence(mqttOutboundEntitlement{Gen: auth.Gen, Tenure: auth.Tenure}, true),
			})
		})
	})
}

// An ADMISSION batch, ordinary or a pair replacement, may not carry a separate resource
// member either: outside dispose-resource a resource overwrite is an edge change.
func TestAdmissionBatchCarriesNoUnrelatedResource(t *testing.T) {
	t.Run("ordinary admission", func(t *testing.T) {
		e, done := testNewEnv(t, "resource-member-adm")
		defer done()
		e.bootstrap(t, "txn-1")
		src := e.sharedSource(t, testGen)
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
			Register: testSourceRegister(7, mqttSharedDurableOf(src.Acq), 1), Shared: src,
		})
		e.asm.jsa.testTransitionCommit.Store(nil)
		testRequireRefusal(t, refusal, "a resource member is an edge change")
		if r, _, _ := e.asm.jsa.loadOutboundResource(e.id, e.epoch, testGen, "inc-other"); r.Prov == mqttProvisioningSealed {
			t.Fatal("an admission sealed an unrelated resource")
		}
	})
	t.Run("pair replacement", func(t *testing.T) {
		r, done := testNewReplEnv(t, "resource-member-pair")
		defer done()
		testPlantUnsealedResource(t, r.testOutboundEnv, "inc-other", mqttResourceSourceConsumer)
		adm := r.replacingFor(t, mqttReplacePair, "txn-pair")
		adm.Exchange = testPaired(&mqttOutboundExchange{
			ID: r.id, Epoch: r.epoch, Gen: testGen, Nonce: adm.Register.Lin,
			PI: r.pi, QoS: r.occ.QoS, Phase: mqttExchangePublish,
			AdmitTxn: "txn-pair", Tenure: adm.Auth.Tenure,
		})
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
