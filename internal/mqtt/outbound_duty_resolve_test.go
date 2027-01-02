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
	"strings"
	"sync/atomic"
	"testing"
)

// THE DELIVERY DUTY OF AN ENDED OBLIGATION (outbound_duty_resolve.go): an ending leaves it pending, and a
// resolve-duties batch writes it terminal, for exactly the obligations the store shows owe no delivery.

// testAdmittedEnded admits one shared QoS 1 obligation at pi and ends it by its PUBACK.
func testAdmittedEnded(t *testing.T, e *testOutboundEnv, txn string, pi uint16) string {
	t.Helper()
	nonce := testAdmitOn(t, e, txn, pi)
	testFinishExchange(t, e, nonce)
	if x, _ := testLoadExchange(t, e, testGen, nonce); x.Phase != mqttExchangeTerminal {
		t.Fatalf("fixture: obligation %q never reached Terminal: %+v", nonce, x)
	}
	return nonce
}

// testEndedObligation is an env with one ended obligation, whose delivery duty stands pending.
func testEndedObligation(t *testing.T, client string) (*testOutboundEnv, func(), string) {
	t.Helper()
	e, done := testNewEnv(t, client)
	e.bootstrap(t, "txn-1")
	return e, done, testAdmittedEnded(t, e, "txn-adm", 7)
}

// testDutyNaming finds the delivery duty predeclared for obligation nonce.
func testDutyNaming(t *testing.T, e *testOutboundEnv, nonce string) mqttSweptDuty {
	t.Helper()
	led, _, err := e.asm.jsa.loadGenLedger(e.id, e.epoch, testGen)
	if err != nil || led == nil {
		t.Fatalf("reading the ledger: %v", err)
	}
	for ord := led.Lo; ord <= led.Hi; ord++ {
		d, _, derr := e.asm.jsa.loadDutyEntryAt(e.id, e.epoch, testGen, ord)
		if derr == nil && d != nil && d.Kind == mqttDutyExchange && d.Ref == nonce {
			return mqttSweptDuty{Ord: ord, Entry: d}
		}
	}
	t.Fatalf("no duty names obligation %q", nonce)
	return mqttSweptDuty{}
}

// testResolutionBatch composes a raw resolve-duties batch: the given duties written terminal.
func testResolutionBatch(t *testing.T, e *testOutboundEnv, duties ...mqttSweptDuty) *mqttAuthorityTransition {
	t.Helper()
	jsa := &e.asm.jsa
	al := jsa.loadOutboundAuthority(e.id, e.epoch)
	tr := &mqttAuthorityTransition{Attempt: &mqttTransitionAttempt{
		ID: e.id, Epoch: e.epoch, Txn: mqttNewInflightNonce(), Scope: al.rec.Gen, Op: "op-resolve", Kind: mqttTransitionResolveDuties,
		Gen: al.rec.Gen, Tenure: al.rec.Tenure, OwnerTxn: al.rec.OwnerTxn,
	}}
	for _, d := range duties {
		cur, seq, err := jsa.loadDutyEntryAt(e.id, e.epoch, testGen, d.Ord)
		if err != nil || cur == nil {
			t.Fatalf("reading duty %d: %v", d.Ord, err)
		}
		b, berr := mqttResolvedDutyBody(cur, mqttDutyOutcomeResolved)
		if berr != nil {
			t.Fatal(berr)
		}
		tr.Extra = append(tr.Extra, mqttTransitionMember{subj: mqttDutySubject(getHash(e.id), testGen, d.Ord),
			expect: seq, body: b})
	}
	return tr
}

// testResolveDuties resolves the given duties through the operation.
func testResolveDuties(e *testOutboundEnv, duties ...mqttSweptDuty) error {
	return e.asm.jsa.opResolveExchangeDuties(e.id, e.epoch, testGen, duties, mqttNewInflightNonce(), nil)
}

// testDutyTerminal reports whether duty d stands terminal.
func testDutyTerminal(t *testing.T, e *testOutboundEnv, d mqttSweptDuty) bool {
	t.Helper()
	cur, _, err := e.asm.jsa.loadDutyEntryAt(e.id, e.epoch, testGen, d.Ord)
	if err != nil || cur == nil {
		t.Fatalf("reading duty %d: %v", d.Ord, err)
	}
	return mqttDutyResolved(cur.State)
}

// THE ACKNOWLEDGEMENT ENDING LEAVES ITS DUTY PENDING: the completion writes no inventory member. A
// resolve-duties batch then writes the duty terminal, once.
func TestCompletionLeavesItsDutyPending(t *testing.T) {
	e, done, nonce := testEndedObligation(t, "duty-owed")
	defer done()
	duty := testDutyNaming(t, e, nonce)
	if testDutyTerminal(t, e, duty) {
		t.Fatal("the completion resolved the duty in its own batch")
	}
	if err := testResolveDuties(e, duty); err != nil {
		t.Fatalf("resolving the ended obligation's duty: %v", err)
	}
	if !testDutyTerminal(t, e, duty) {
		t.Fatal("the duty did not resolve once its obligation had ended")
	}
	if err := testResolveDuties(e, duty); err == nil || !strings.Contains(err.Error(), "is resolvable now") {
		t.Fatalf("a duty already terminal was answered %v, want nothing resolvable", err)
	}
}

// THE DUTY IS DISCOVERED FROM THE INVENTORY, with no process memory: the recovery executor's resolution
// of the pending duty is the same authority-free batch.
func TestEndedObligationsDutyIsResolvedFromTheInventory(t *testing.T) {
	e, done, nonce := testEndedObligation(t, "duty-discovered")
	defer done()
	duty := testDutyNaming(t, e, nonce)
	before := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
	if err := e.asm.jsa.opResolveDuty(&mqttRecoveryRoot{ID: e.id, Epoch: e.epoch, Gen: testGen}, duty,
		mqttNewInflightNonce()); err != nil {
		t.Fatalf("resolving the ended obligation's duty from the inventory: %v", err)
	}
	if !testDutyTerminal(t, e, duty) {
		t.Fatal("the resolution did not write the duty terminal")
	}
	if after := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch); after.seq != before.seq {
		t.Fatalf("the resolution wrote the authority: sequence %d -> %d", before.seq, after.seq)
	}
}

// THE RESOLVE-DUTIES BOUNDARY, judged on the exchange the store holds: each batch is composed by hand, its
// duties pending, correctly identified and at their current sequences.
//
// Mutation: the boundary no longer reads the obligation's phase (checkDutyEndingIsEarned) -> the unended and
// the draining obligation's duties land.
func TestDutyResolutionBoundary(t *testing.T) {
	refused := func(t *testing.T, e *testOutboundEnv, tr *mqttAuthorityTransition, want string) {
		t.Helper()
		_, err := e.asm.jsa.commitAuthorityTransition(tr)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("the batch was answered %v, want a refusal containing %q", err, want)
		}
	}
	t.Run("not ended", func(t *testing.T) {
		e, done := testNewEnv(t, "resolve-not-ended")
		defer done()
		e.bootstrap(t, "txn-1")
		d := testDutyNaming(t, e, testAdmitOn(t, e, "txn-adm", 7))
		refused(t, e, testResolutionBatch(t, e, d), "stands at phase")
		if testDutyTerminal(t, e, d) {
			t.Fatal("the duty of an unended obligation stands terminal")
		}
	})
	t.Run("pending drain", func(t *testing.T) {
		e, done := testNewEnv(t, "resolve-pending-drain")
		defer done()
		e.bootstrap(t, "txn-1")
		nonce, _ := testAdmitStored(t, e, "adm", 7, 2)
		for _, to := range []mqttExchangePhase{mqttExchangePubRecObserved, mqttExchangeTerminalPendingDrain} {
			if _, err := testAdvanceLive(t, &e.asm.jsa, e.id, e.epoch, testGen, nonce, to); err != nil {
				t.Fatalf("advancing to %d: %v", to, err)
			}
		}
		refused(t, e, testResolutionBatch(t, e, testDutyNaming(t, e, nonce)), "stands at phase")
	})
	t.Run("ended", func(t *testing.T) {
		e, done, nonce := testEndedObligation(t, "resolve-ended")
		defer done()
		d := testDutyNaming(t, e, nonce)
		if _, err := e.asm.jsa.commitAuthorityTransition(testResolutionBatch(t, e, d)); err != nil {
			t.Fatalf("the batch was refused: %v", err)
		}
		if !testDutyTerminal(t, e, d) {
			t.Fatal("the duty did not resolve")
		}
	})
	t.Run("one of the two not ended", func(t *testing.T) {
		e, done, ended := testEndedObligation(t, "resolve-half-ended")
		defer done()
		de, dl := testDutyNaming(t, e, ended), testDutyNaming(t, e, testAdmitOn(t, e, "txn-live", 8))
		refused(t, e, testResolutionBatch(t, e, de, dl), "stands at phase")
		if testDutyTerminal(t, e, de) {
			t.Fatal("half of a refused batch landed")
		}
	})
	t.Run("nothing", func(t *testing.T) {
		e, done, _ := testEndedObligation(t, "resolve-nothing")
		defer done()
		refused(t, e, testResolutionBatch(t, e), "carries nothing to resolve")
	})
	t.Run("a foreign member", func(t *testing.T) {
		e, done, nonce := testEndedObligation(t, "resolve-foreign")
		defer done()
		tr := testResolutionBatch(t, e, testDutyNaming(t, e, nonce))
		xsubj := mqttExchangeSubject(getHash(e.id), testGen, nonce)
		msg, err := e.asm.jsa.loadLastMsgFor(mqttSessStreamName, xsubj)
		if err != nil {
			t.Fatalf("reading the exchange: %v", err)
		}
		tr.Extra = append(tr.Extra, mqttTransitionMember{subj: xsubj, expect: msg.Sequence, body: msg.Data})
		refused(t, e, tr, "which is not a duty it resolves")
	})
	t.Run("an authority", func(t *testing.T) {
		e, done, nonce := testEndedObligation(t, "resolve-auth")
		defer done()
		tr := testResolutionBatch(t, e, testDutyNaming(t, e, nonce))
		al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
		mqttFenceAdvanceOnAuthority(tr, al.rec, al.seq)
		refused(t, e, tr, "carries an authority")
	})
}

// A RESOLUTION LEAVES OUT WHAT IS NOT EARNED, and resolves the rest: a duty whose obligation has not ended
// is left for a later pass, and a call with nothing else to resolve says so.
//
// Mutation: the resolver drops its phase filter -> the boundary refuses the batch whole and the ended
// obligation's duty stays pending.
func TestDutyResolutionLeavesOutWhatIsNotEarned(t *testing.T) {
	e, done, ended := testEndedObligation(t, "resolve-partly-earned")
	defer done()
	live := testDutyNaming(t, e, testAdmitOn(t, e, "txn-live", 8))
	over := testDutyNaming(t, e, ended)
	if err := testResolveDuties(e, over, live); err != nil {
		t.Fatalf("resolving one earned and one unearned duty: %v", err)
	}
	if !testDutyTerminal(t, e, over) {
		t.Fatal("the ended obligation's duty was not resolved")
	}
	if testDutyTerminal(t, e, live) {
		t.Fatal("the live obligation's duty was resolved")
	}
	if err := testResolveDuties(e, live); err == nil || !strings.Contains(err.Error(), "is resolvable now") {
		t.Fatalf("a call with no earned duty was answered %v, want nothing resolvable", err)
	}
}

// TWO RESOLVERS RACING: the one that loses a duty recomposes from a fresh read, under its own new
// transition id, and resolves what the other left. A RESOLUTION WHOSE RESPONSE IS LOST is settled by
// re-reading: the next call finds every duty terminal and writes nothing.
//
// Mutations: one attempt instead of several -> the losing call surfaces the stale expectation; the
// recomposition keeps the first attempt's transition id -> the two attempts name one id.
func TestDutyResolutionRecomposesOnAStaleExpectation(t *testing.T) {
	t.Run("one duty lost to another resolver", func(t *testing.T) {
		e, done, first := testEndedObligation(t, "resolve-race")
		defer done()
		lost := testDutyNaming(t, e, first)
		kept := testDutyNaming(t, e, testAdmittedEnded(t, e, "txn-second", 8))
		var racing atomic.Bool
		var attempts []string // the losing call's own, never the racer's
		testArmTransitionSeam(t, &e.asm.jsa, func(tr *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
			if tr.Attempt.Kind != mqttTransitionResolveDuties || racing.Load() {
				return send()
			}
			attempts = append(attempts, tr.Attempt.Txn)
			if len(attempts) == 1 {
				racing.Store(true)
				if err := testResolveDuties(e, lost); err != nil {
					t.Errorf("fixture: the racing resolution was refused: %v", err)
				}
				racing.Store(false)
			}
			return send()
		})
		if err := testResolveDuties(e, lost, kept); err != nil {
			t.Fatalf("the resolution that lost one duty answered %v, want it recomposed", err)
		}
		if !testDutyTerminal(t, e, lost) || !testDutyTerminal(t, e, kept) {
			t.Fatal("a duty stands pending after the race")
		}
		if len(attempts) != 2 || attempts[0] == attempts[1] {
			t.Fatalf("the losing resolution was sent as %q, want two attempts under two transition ids", attempts)
		}
	})
	t.Run("lost response", func(t *testing.T) {
		e, done, nonce := testEndedObligation(t, "resolve-lost")
		defer done()
		duty := testDutyNaming(t, e, nonce)
		testArmTransitionSeam(t, &e.asm.jsa, func(tr *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
			if tr.Attempt.Kind != mqttTransitionResolveDuties {
				return send()
			}
			if _, err := send(); err != nil {
				t.Errorf("the resolution's send failed: %v", err)
			}
			return 0, errors.New("test: the resolution's response was lost")
		})
		if err := testResolveDuties(e, duty); err == nil {
			t.Fatal("fixture: the lost response must surface as an error")
		}
		e.asm.jsa.testTransitionCommit.Store(nil)
		if !testDutyTerminal(t, e, duty) {
			t.Fatal("fixture: the resolution must have landed behind its lost response")
		}
		if err := testResolveDuties(e, duty); err == nil || !strings.Contains(err.Error(), "is resolvable now") {
			t.Fatalf("re-reading after the lost response answered %v, want nothing left to resolve", err)
		}
	})
}

// A DUTY PENDING IN A GENERATION THAT IS THEN DISCARDED is resolved by the account-level executor, with no
// process memory of it: the generation is closed discarding by a Clean-Start handoff, and the recovery
// sweep resolves the duty before it certifies the generation.
func TestEndedDutyOfADiscardedGenerationIsResolvedByTheExecutor(t *testing.T) {
	e, done, nonce := testEndedObligation(t, "duty-discarded")
	defer done()
	duty := testDutyNaming(t, e, nonce)
	if testDutyTerminal(t, e, duty) {
		t.Fatal("fixture: the duty is not owed")
	}
	gen := testDiscardClose(t, e)
	if gen != testGen {
		t.Fatalf("fixture: the discarded generation is %q, not the obligation's", gen)
	}
	testDiscardSweepUntilCertified(t, e, gen, func() error {
		if !testDutyTerminal(t, e, duty) {
			return errors.New("the owed duty is not terminal")
		}
		return nil
	})
}
