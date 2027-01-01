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
	"errors"
	"strings"
	"sync/atomic"
	"testing"
)

// issue #107 7d: the two acts a discarded generation's retirement takes under its closure, at the write
// boundary (plan-7d T5, T14, T16).

// testDiscardPlantClosure plants generation gen's closure (every closure discards). Direct, because what
// is under test is the boundary's READ of the licence; the transitions that write one are tested
// where they live.
func testDiscardPlantClosure(t *testing.T, jsa *mqttJSA, id, epoch, gen string) {
	t.Helper()
	body, err := json.Marshal(&mqttGenClosure{
		ID: id, Epoch: epoch, Gen: gen, Txn: "txn-planted-closure",
		RootShard: mqttDirShardFor(getHash(id)), RootOrd: 1,
	})
	if err != nil {
		t.Fatalf("marshalling the closure: %v", err)
	}
	msg, hdr := mqttFrameBatchWrite(0, body, _EMPTY_, 0, false)
	if _, serr := jsa.storeMsg(mqttGenClosureSubject(getHash(id), gen), hdr, msg); serr != nil {
		t.Fatalf("planting the closure: %v", serr)
	}
}

func testDiscardRefused(t *testing.T, err error, why string) {
	t.Helper()
	if err == nil {
		t.Fatalf("the batch was ACCEPTED; want it refused by %q", why)
	}
	if !strings.Contains(err.Error(), why) {
		t.Fatalf("refused for another reason: %v (want %q)", err, why)
	}
}

// testDiscardHeld admits one obligation holding two source consumers.
func testDiscardHeld(t *testing.T, e *testOutboundEnv) *mqttOutboundExchange {
	t.Helper()
	e.bootstrap(t, "txn-1")
	testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
	testPlantResource(t, e, "inc-other", mqttResourceSourceConsumer)
	nonce, _, _, _ := testAdmitQoS(t, e, "txn-adm", 7, 1, "inc-src", "inc-other")
	x, _ := testLoadExchange(t, e, testGen, nonce)
	testRequireHolds(t, &e.asm.jsa, x, true)
	return x
}

// The positive: under a committed discarding closure, every phase that has not ended is discarded,
// and the holds of an obligation that has any go in the same batch. A stored QoS 2 obligation holds
// no source.
func TestDiscardEndsAnObligationOfADiscardedGeneration(t *testing.T) {
	for name, tc := range map[string]struct {
		stored bool
		steps  []mqttExchangePhase
	}{
		"publish":                       {},
		"stored publish":                {stored: true},
		"stored pubrec observed":        {stored: true, steps: []mqttExchangePhase{mqttExchangePubRecObserved}},
		"stored terminal pending drain": {stored: true, steps: []mqttExchangePhase{mqttExchangePubRecObserved, mqttExchangeTerminalPendingDrain}},
		// No "rejected pending drain" row: no batch records that phase (a refusal over a live
		// PUBLISH token waits for the drain and lands as Rejected beside its slot), so
		// there is no stored exchange of that phase for a discard to meet.
	} {
		t.Run(name, func(t *testing.T) {
			e, done := testNewEnv(t, "f105-discard-"+strings.ReplaceAll(name, " ", "-"))
			defer done()
			var nonce string
			if tc.stored {
				e.bootstrap(t, "txn-1")
				nonce, _, _, _ = testAdmitQoS(t, e, "txn-adm", 7, 2)
			} else {
				nonce = testDiscardHeld(t, e).Nonce
			}
			for _, to := range tc.steps {
				if _, err := testAdvanceLive(t, &e.asm.jsa, e.id, e.epoch, testGen, nonce, to); err != nil {
					t.Fatalf("advancing to %d: %v", to, err)
				}
			}
			testDiscardPlantClosure(t, &e.asm.jsa, e.id, e.epoch, testGen)
			if _, err := e.asm.jsa.opDiscardExchange(e.id, e.epoch, "txn-discard", testGen, nonce); err != nil {
				t.Fatalf("the discard was refused: %v", err)
			}
			end, _ := testLoadExchange(t, e, testGen, nonce)
			if end.Phase != mqttExchangeDiscarded {
				t.Fatalf("the exchange stands at %d, want Discarded", end.Phase)
			}
			if !tc.stored {
				testRequireHolds(t, &e.asm.jsa, end, false)
			}
		})
	}
}

// The licence and the confinement, each submitted DIRECTLY to the write boundary with an
// otherwise-valid batch, so a composer's own refusal cannot stand in for the boundary's.
func TestDiscardBoundaryRefusals(t *testing.T) {
	compose := func(t *testing.T, e *testOutboundEnv, x *mqttOutboundExchange, releases bool) *mqttAuthorityTransition {
		t.Helper()
		cur, curSeq := testLoadExchange(t, e, testGen, x.Nonce)
		al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
		tr, err := mqttDiscardExchangeTransition(al.rec, al.seq, "txn-d", "op-d", cur, curSeq)
		if err != nil {
			t.Fatalf("composing the discard: %v", err)
		}
		if releases {
			tr = testWithHoldReleases(t, e, tr, cur, mqttExchangeDiscarded)
		}
		return tr
	}

	t.Run("no closure", func(t *testing.T) {
		e, done := testNewEnv(t, "f105-discard-b-none")
		defer done()
		x := testDiscardHeld(t, e)
		_, err := e.asm.jsa.commitAuthorityTransition(compose(t, e, x, true))
		testDiscardRefused(t, err, "only a committed closure licenses")
	})
	t.Run("another generation's closure", func(t *testing.T) {
		e, done := testNewEnv(t, "f105-discard-b-other")
		defer done()
		x := testDiscardHeld(t, e)
		testDiscardPlantClosure(t, &e.asm.jsa, e.id, e.epoch, testGen2)
		_, err := e.asm.jsa.commitAuthorityTransition(compose(t, e, x, true))
		testDiscardRefused(t, err, "only a committed closure licenses")
	})
	t.Run("without its hold releases", func(t *testing.T) {
		e, done := testNewEnv(t, "f105-discard-b-norelease")
		defer done()
		x := testDiscardHeld(t, e)
		testDiscardPlantClosure(t, &e.asm.jsa, e.id, e.epoch, testGen)
		_, err := e.asm.jsa.commitAuthorityTransition(compose(t, e, x, false))
		testDiscardRefused(t, err, "without releasing its hold")
	})
	t.Run("an ended obligation rewritten", func(t *testing.T) {
		// The composer refuses this itself (T16), so the batch is built by hand: the standing
		// record is an ending, the proposed one Discarded.
		e, done := testNewEnv(t, "f105-discard-b-ended")
		defer done()
		x := testDiscardHeld(t, e)
		if _, err := testAdvanceLive(t, &e.asm.jsa, e.id, e.epoch, testGen, x.Nonce, mqttExchangeTerminal); err != nil {
			t.Fatalf("ending the obligation: %v", err)
		}
		testDiscardPlantClosure(t, &e.asm.jsa, e.id, e.epoch, testGen)
		cur, curSeq := testLoadExchange(t, e, testGen, x.Nonce)
		pending := *cur
		pending.Phase = mqttExchangePublish
		al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
		tr, err := mqttDiscardExchangeTransition(al.rec, al.seq, "txn-d", "op-d", &pending, curSeq)
		if err != nil {
			t.Fatalf("composing over the pretended phase: %v", err)
		}
		_, err = e.asm.jsa.commitAuthorityTransition(tr)
		testDiscardRefused(t, err, "an ending is preserved, never rewritten")
	})
	t.Run("Discarded written by another kind", func(t *testing.T) {
		e, done := testNewEnv(t, "f105-discard-b-kind")
		defer done()
		x := testDiscardHeld(t, e)
		testDiscardPlantClosure(t, &e.asm.jsa, e.id, e.epoch, testGen)
		tr := compose(t, e, x, true)
		tr.Attempt.Kind = mqttTransitionAdvanceExchange
		_, err := e.asm.jsa.commitAuthorityTransition(tr)
		testDiscardRefused(t, err, "only a discard-exchange transition writes Discarded")
	})
	t.Run("a discard carrying a register", func(t *testing.T) {
		e, done := testNewEnv(t, "f105-discard-b-register")
		defer done()
		e.bootstrap(t, "txn-1")
		testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
		nonce, subj, reg, regSeq := testAdmitQoS(t, e, "txn-adm", 7, 1, "inc-src")
		x, _ := testLoadExchange(t, e, testGen, nonce)
		testDiscardPlantClosure(t, &e.asm.jsa, e.id, e.epoch, testGen)
		tr := compose(t, e, x, true)
		b, _ := json.Marshal(reg)
		tr.Extra = append(tr.Extra, mqttTransitionMember{subj: subj, expect: regSeq, body: b})
		_, err := e.asm.jsa.commitAuthorityTransition(tr)
		testDiscardRefused(t, err, "neither the exchange it discards nor one of that exchange's hold releases")
	})
}

// T16: the composer preserves an ending rather than composing over it, and nothing is written.
func TestDiscardPreservesAnEnding(t *testing.T) {
	e, done := testNewEnv(t, "f105-discard-ended")
	defer done()
	x := testDiscardHeld(t, e)
	if _, err := testAdvanceLive(t, &e.asm.jsa, e.id, e.epoch, testGen, x.Nonce, mqttExchangeTerminal); err != nil {
		t.Fatalf("ending the obligation: %v", err)
	}
	testDiscardPlantClosure(t, &e.asm.jsa, e.id, e.epoch, testGen)
	_, before := testLoadExchange(t, e, testGen, x.Nonce)
	_, err := e.asm.jsa.opDiscardExchange(e.id, e.epoch, "txn-discard", testGen, x.Nonce)
	if !errors.Is(err, errMQTTExchangeAlreadyReleased) {
		t.Fatalf("discarding an ended obligation returned %v, want errMQTTExchangeAlreadyReleased", err)
	}
	end, after := testLoadExchange(t, e, testGen, x.Nonce)
	if end.Phase != mqttExchangeTerminal || after != before {
		t.Fatalf("the ending was touched: phase %d, sequence %d -> %d", end.Phase, before, after)
	}
}

// T5, the abandonment: a DeliveryAbandoned obligation is discarded with its immutable abandonment
// fact preserved, and the holds the abandonment kept are released.
func TestDiscardPreservesTheAbandonmentFact(t *testing.T) {
	discard := func(t *testing.T, jsa *mqttJSA, id, epoch, gen, lin string) *mqttOutboundExchange {
		t.Helper()
		x, _, err := jsa.loadOutboundExchange(id, epoch, gen, lin)
		if err != nil || x == nil || x.Abandoned == nil {
			t.Fatalf("fixture: the obligation is not abandoned: %+v (%v)", x, err)
		}
		testDiscardPlantClosure(t, jsa, id, epoch, gen)
		if _, err := jsa.opDiscardExchange(id, epoch, "txn-discard", gen, lin); err != nil {
			t.Fatalf("discarding the abandoned obligation was refused: %v", err)
		}
		end, _, err := jsa.loadOutboundExchange(id, epoch, gen, lin)
		if err != nil || end == nil || end.Phase != mqttExchangeDiscarded || end.Abandoned == nil ||
			*end.Abandoned != *x.Abandoned {
			t.Fatalf("the discard lost or changed the abandonment: %+v (%v)", end, err)
		}
		return end
	}
	t.Run("holding its source", func(t *testing.T) {
		e, done := testNewEnv(t, "f105-discard-abandoned-held")
		defer done()
		x := testDiscardHeld(t, e)
		reg, _, err := e.asm.jsa.loadInflightRecord(mqttInflightSubject(getHash(e.id), testGen, x.PI))
		if err != nil || reg == nil {
			t.Fatalf("the admitted register does not load: %v", err)
		}
		al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
		if _, err := e.asm.jsa.opAbandonDeniedDelivery(&mqttAbandonDeliveryRequest{
			ID: e.id, Epoch: e.epoch, Txn: mqttNewInflightNonce(), Op: "op-abandon", VettedAcq: reg.Acq,
			Evidence: mqttDenyEvidence{Gen: testGen, Tenure: al.rec.Tenure,
				Subject: mqttInflightSubject(getHash(e.id), testGen, x.PI), Dur: reg.Dur, Seq: reg.Seq,
				Nonce: reg.Nonce, Lin: reg.Lin, PI: reg.PI, Reason: mqttAbandonReasonACLDeny,
				Reply: testInflightAckSubject(reg.Dur, reg.Seq, 2)},
		}); err != nil {
			t.Fatalf("the abandonment was refused: %v", err)
		}
		testRequireHolds(t, &e.asm.jsa, x, true)
		testRequireHolds(t, &e.asm.jsa, discard(t, &e.asm.jsa, e.id, e.epoch, testGen, x.Nonce), false)
	})
	t.Run("stored", func(t *testing.T) {
		f := testAbandonedDelivery(t, "f105-discard-abandoned-stored", 2)
		discard(t, &f.e.asm.jsa, f.e.sess.id, f.e.asm.sessStreamEpoch, f.gen, f.lin)
	})
}

// T5, the closure-licensed disposal.
func TestGenerationDiscardedDisposal(t *testing.T) {
	setup := func(t *testing.T, name string) *testOutboundEnv {
		e, done := testNewEnv(t, "f105-discard-disp-"+name)
		t.Cleanup(done)
		e.bootstrap(t, "txn-1")
		testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
		return e
	}
	direct := func(t *testing.T, e *testOutboundEnv, d *mqttResourceDisposal) error {
		t.Helper()
		cur, curSeq := testBoundaryLoadResource(t, e, "inc-src")
		next := *cur
		next.Disposal = d
		al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
		_, err := e.asm.jsa.commitResourceStep(al.rec, al.seq, d.Txn, "op-direct", &next, curSeq)
		return err
	}

	t.Run("licensed by a discarding closure, with no tenure", func(t *testing.T) {
		e := setup(t, "ok")
		testDiscardPlantClosure(t, &e.asm.jsa, e.id, e.epoch, testGen)
		if _, err := e.asm.jsa.opDisposeDiscarded(e.id, e.epoch, "txn-disp", testGen, "inc-src"); err != nil {
			t.Fatalf("the discard's disposal was refused: %v", err)
		}
		r, _ := testBoundaryLoadResource(t, e, "inc-src")
		if r.Disposal == nil || r.Disposal.Reason != mqttDisposalGenerationDiscarded ||
			r.Disposal.Tenure != _EMPTY_ || r.Disposal.Gen != testGen {
			t.Fatalf("the standing decision is not the discard's: %+v", r.Disposal)
		}
		// IDEMPOTENT, and a standing decision is never overwritten.
		if _, err := e.asm.jsa.opDisposeDiscarded(e.id, e.epoch, "txn-disp-2", testGen, "inc-src"); err != nil {
			t.Fatalf("a repeated disposal was refused: %v", err)
		}
		if again, _ := testBoundaryLoadResource(t, e, "inc-src"); again.Disposal.Txn != "txn-disp" {
			t.Fatalf("the standing decision was replaced: %+v", again.Disposal)
		}
	})
	t.Run("without a closure", func(t *testing.T) {
		e := setup(t, "none")
		err := direct(t, e, &mqttResourceDisposal{Txn: "txn-x", Reason: mqttDisposalGenerationDiscarded, Gen: testGen})
		testDiscardRefused(t, err, "only a committed closure licenses")
	})
	t.Run("naming another generation", func(t *testing.T) {
		e := setup(t, "othergen")
		testDiscardPlantClosure(t, &e.asm.jsa, e.id, e.epoch, testGen2)
		err := direct(t, e, &mqttResourceDisposal{Txn: "txn-x", Reason: mqttDisposalGenerationDiscarded, Gen: testGen2})
		testDiscardRefused(t, err, "a discard decides only its own generation's consumers")
	})
	t.Run("carrying a tenure", func(t *testing.T) {
		e := setup(t, "tenure")
		testDiscardPlantClosure(t, &e.asm.jsa, e.id, e.epoch, testGen)
		al := e.asm.jsa.loadOutboundAuthority(e.id, e.epoch)
		err := direct(t, e, &mqttResourceDisposal{Txn: "txn-x", Reason: mqttDisposalGenerationDiscarded,
			Gen: testGen, Tenure: al.rec.Tenure})
		testDiscardRefused(t, err, "a discard is decided by the closure")
	})
	t.Run("another reason without a tenure", func(t *testing.T) {
		e := setup(t, "notenure")
		testDiscardPlantClosure(t, &e.asm.jsa, e.id, e.epoch, testGen)
		d := &mqttResourceDisposal{Txn: "txn-x", Reason: mqttDisposalUnsubscribed, Gen: testGen}
		// The licence refuses it at the boundary (no serving entitlement has an empty tenure), and
		// the closed schema refuses it on its own, which is the reason-specific rule under test.
		testDiscardRefused(t, direct(t, e, d), "which is not the serving one")
		testDiscardRefused(t, mqttValidateResourceDisposal(d), "malformed tenure")
	})
}

// T14 at the predicate surface: Discarded releases holds and ends the duty, and is NOT an ending —
// no identifier, no acquisition, no captured acknowledgement binding follows it.
func TestDiscardedIsNotAnIdentifierEnding(t *testing.T) {
	if !mqttValidExchangePhase(mqttExchangeDiscarded) || !mqttExchangeReleasesHolds(mqttExchangeDiscarded) ||
		!mqttExchangeDeliveryDutyEnded(mqttExchangeDiscarded) {
		t.Fatal("Discarded must be a valid phase that releases holds and ends the duty")
	}
	if mqttExchangePhaseEnded(mqttExchangeDiscarded) {
		t.Fatal("Discarded is an identifier ending: a discard would manufacture drain and discharge evidence")
	}
	x := &mqttOutboundExchange{Phase: mqttExchangeDiscarded}
	if d, _ := mqttCustodyDisposition(x); d == mqttCustodyEnded {
		t.Fatal("custody reads a discarded obligation as ENDED, releasing its identifier")
	}
	if c, err := mqttExchangeCharge(x, true); err != nil || c != mqttChargeHeldPendingDrain {
		t.Fatalf("a discarded obligation with output outstanding is charged %v (%v), want held pending drain", c, err)
	}
	x.Abandoned = &mqttExchangeAbandonment{}
	if (&mqttAllocationAckBinding{role: mqttAckRoleHandBack}).endedBy(nil, x) {
		t.Fatal("a discard ended a captured abandoned-ACK binding")
	}
	v, _ := mqttCompletionAllowed(mqttCompletionInput{Op: mqttOpAcquireMore,
		Auth: &mqttOutboundAuthority{State: mqttAuthorityServing}, Exchange: &mqttOutboundExchange{Phase: mqttExchangeDiscarded, QoS: 2}})
	if v != mqttCompletionRefuse {
		t.Fatalf("a discarded obligation may acquire more output: verdict %v", v)
	}
}

// T4c: a client answer and the generation's discard race on ONE exchange, both orders, as REAL
// store contention: the winner commits in the loser's presend window — after every one of the
// loser's boundary reads passed — so what refuses the loser is the store's own sequence CAS on its
// batch, never a boundary re-read (testTransitionPresend).
//
// ACK wins: the answer stands, Terminal, its hold released by its own ending, and a re-attempted
// discard finds the ending preserved. DISCARD wins: no answer is recorded over the discarded
// obligation.
func TestAckAndDiscardRaceOnOneExchange(t *testing.T) {
	setup := func(t *testing.T, name string) (*testOutboundEnv, string, *mqttInflightRecord, uint64) {
		e, done := testNewEnv(t, "f105-discard-race-"+name)
		t.Cleanup(done)
		e.bootstrap(t, "txn-1")
		testPlantResource(t, e, "inc-src", mqttResourceSourceConsumer)
		nonce, _, reg, regSeq := testAdmitQoS(t, e, "txn-adm", 7, 1, "inc-src")
		testDiscardPlantClosure(t, &e.asm.jsa, e.id, e.epoch, testGen)
		return e, nonce, reg, regSeq
	}
	ack := func(e *testOutboundEnv, nonce string, reg *mqttInflightRecord, regSeq uint64) error {
		_, err := e.asm.jsa.opAdvanceExchangeAck(&mqttAdvanceExchangeAckRequest{
			ID: e.id, Epoch: e.epoch, Txn: "txn-ack", Op: "op-ack",
			Gen: testGen, Nonce: nonce, To: mqttExchangeTerminal, Acq: reg.Acq,
			Register: reg, RegisterSeq: regSeq,
		})
		return err
	}
	// race lands win() in the presend window of the transition whose txn is loser.
	race := func(t *testing.T, e *testOutboundEnv, loser string, win func() error) *error {
		var winErr error
		var fired atomic.Bool
		hook := func(tr *mqttAuthorityTransition) {
			if tr.Attempt != nil && tr.Attempt.Txn == loser && fired.CompareAndSwap(false, true) {
				winErr = win()
			}
		}
		e.asm.jsa.testTransitionPresend.Store(&hook)
		t.Cleanup(func() { e.asm.jsa.testTransitionPresend.Store(nil) })
		return &winErr
	}
	storeCAS := func(t *testing.T, err error, who string) {
		t.Helper()
		if err == nil {
			t.Fatalf("the %s committed over the winner", who)
		}
		if ae := jsAPIError(err); ae == nil || !isQoS2CASRejection(ae) {
			t.Fatalf("the %s was refused by something other than the store's sequence CAS: %v", who, err)
		}
	}

	t.Run("the acknowledgement wins", func(t *testing.T) {
		e, nonce, reg, regSeq := setup(t, "ack")
		winErr := race(t, e, "txn-discard", func() error { return ack(e, nonce, reg, regSeq) })
		_, derr := e.asm.jsa.opDiscardExchange(e.id, e.epoch, "txn-discard", testGen, nonce)
		if *winErr != nil {
			t.Fatalf("fixture: the acknowledgement did not commit in the discard's window: %v", *winErr)
		}
		storeCAS(t, derr, "discard")
		x, _ := testLoadExchange(t, e, testGen, nonce)
		if x.Phase != mqttExchangeTerminal {
			t.Fatalf("the exchange stands at %d, want the answer's Terminal", x.Phase)
		}
		// The answer's ending leaves the holds release-owed (outbound_release_holds.go).
		testRequireHolds(t, &e.asm.jsa, x, true)
		e.asm.jsa.testTransitionPresend.Store(nil)
		if _, err := e.asm.jsa.opDiscardExchange(e.id, e.epoch, "txn-discard-2", testGen, nonce); !errors.Is(err, errMQTTExchangeAlreadyReleased) {
			t.Fatalf("the re-attempted discard returned %v, want the ending preserved", err)
		}
	})

	t.Run("the discard wins", func(t *testing.T) {
		e, nonce, reg, regSeq := setup(t, "discard")
		winErr := race(t, e, "txn-ack", func() error {
			_, err := e.asm.jsa.opDiscardExchange(e.id, e.epoch, "txn-discard", testGen, nonce)
			return err
		})
		aerr := ack(e, nonce, reg, regSeq)
		if *winErr != nil {
			t.Fatalf("fixture: the discard did not commit in the acknowledgement's window: %v", *winErr)
		}
		storeCAS(t, aerr, "acknowledgement")
		x, _ := testLoadExchange(t, e, testGen, nonce)
		if x.Phase != mqttExchangeDiscarded {
			t.Fatalf("the exchange stands at %d, want Discarded", x.Phase)
		}
		testRequireHolds(t, &e.asm.jsa, x, false)
		// And a fresh acknowledgement, composed against the discarded record, is refused outright.
		e.asm.jsa.testTransitionPresend.Store(nil)
		if err := ack(e, nonce, reg, regSeq); err == nil {
			t.Fatal("a PUBACK was recorded over a discarded obligation")
		}
	})
}
