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
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// Recovery and the recovered PUBREC for an ordinary exchange, on the real store: the terminal
// cleanup owners recovery hands to, and every route that records a PUBREC from durable evidence
// before it lets a PUBREL reach the client (plan §§4.4, 4.9, 4.11).

// testAdmittedPublishWorld is a shared QoS 1 delivery admitted through the authority and never
// answered: slot publish, exchange Publish.
func testAdmittedPublishWorld(t *testing.T, clientID string, sseq uint64) (*testInflightEnv, uint16, string, string) {
	t.Helper()
	e := testNewInflightEnv(t, clientID)
	testReadyForRealPubRelDelivery(t, e)
	pi := e.track(t, testSharedSrcDur, sseq, 1)
	e.sess.mu.Lock()
	subject := mqttInflightSubject(e.sess.idHash, e.sess.gen, pi)
	e.sess.mu.Unlock()
	cur, _, err := e.asm.loadInflightRecord(subject)
	if err != nil || cur == nil || cur.State != mqttInflightPublish {
		t.Fatalf("the admitted slot is %+v (%v), want publish", cur, err)
	}
	return e, pi, subject, cur.Lin
}

func testSlotAt(t *testing.T, e *testInflightEnv, subject string) *mqttInflightRecord {
	t.Helper()
	cur, smsg, err := e.asm.loadInflightRecord(subject)
	if err != nil {
		t.Fatalf("reading the slot: %v", err)
	}
	if smsg == nil {
		return nil
	}
	return cur
}

// T12. Recovery's and the handler's unsettled terminal cleanups go to the completion worker, and
// the worker settles each outcome by its own rule.
func TestTerminalCleanupOwnersSettleByOutcome(t *testing.T) {
	t.Run("recovery's indeterminate finalize: its continuation owns it and the resume continues", func(t *testing.T) {
		// Mutation M20: the continuation gives up on its first refusal -> the slot stands.
		t.Parallel()
		w := testNewPubCompWorld(t, "f105-t12a")
		asm := w.e.asm
		asm.mu.Lock()
		asm.sessions[w.e.sess.id] = w.e.sess // a continuation serves only the resident session
		asm.mu.Unlock()
		// Two finalizes are refused, each with its attempts: the completion's own, so that recovery finds
		// a terminal slot, and recovery's first.
		var refused atomic.Int32
		asm.mu.Lock()
		asm.testInflightDelete = func(seq uint64) error {
			if refused.Add(1) <= 2*mqttInflightStoreAttempts {
				return errors.New("test: the register delete is refused")
			}
			return asm.jsa.deleteMsg(mqttSessStreamName, seq, true)
		}
		asm.mu.Unlock()
		t.Cleanup(func() { asm.mu.Lock(); asm.testInflightDelete = nil; asm.mu.Unlock() })
		ref := testSlotRefAt(t, w.e.sess, w.seed.pi, mqttInflightPubRelReady, false)
		if res := w.e.sess.mqttTerminalizeOnPubComp(ref); !res.recorded || res.outcome != mqttTerminalIndeterminate {
			t.Fatalf("the held cleanup concluded %+v", res)
		}
		// A RESUME has no in-memory PUBREL entry.
		w.e.sess.mu.Lock()
		delete(w.e.sess.pendingPubRel, w.seed.pi)
		w.e.sess.mu.Unlock()
		if _, err := w.e.sess.recoverInflightRegisters(w.e.c); err != nil {
			t.Fatalf("an indeterminate recovery finalize refused the resume: %v", err)
		}
		checkFor(t, 3*mqttActionReconcileDelay, 20*time.Millisecond, func() error {
			if slot := testRealSlot(t, w.e, w.seed); slot != nil {
				return fmt.Errorf("the slot stands at %q", slot.State)
			}
			return nil
		})
		if n := refused.Load(); n <= 2*mqttInflightStoreAttempts {
			t.Fatalf("the slot went after %d deletes: recovery's first finalize was never refused", n)
		}
		if entry, _ := w.pending(); entry != nil {
			t.Fatalf("recovery restored an entry for a finished exchange: %+v", entry)
		}
	})
	t.Run("a holder this broker cannot see finish keeps the reservation", func(t *testing.T) {
		// Mutation M21: nonlocal HeldByAction treated as settled -> the placeholder is released
		// while the token stands.
		t.Parallel()
		w, act := testPendingDrainWorld(t, "f105-t12b")
		// The local holder is gone (as if its process died) but its durable token stands.
		w.e.sess.finishAction(act, false)
		ref := testSlotRefAt(t, w.e.sess, w.seed.pi, mqttInflightPubRelTerminal, true)
		w.e.sess.enrolPubCompOwed(w.e.c, ref)
		time.Sleep(mqttActionReconcileDelay + mqttActionReconcileDelay/2)
		if entry, _ := w.pending(); entry == nil || entry.regNonce != w.seed.nonce {
			t.Fatalf("the reservation was released while an unseen holder's token stands: %+v", entry)
		}
		if slot := testRealSlot(t, w.e, w.seed); slot == nil || slot.ActionToken != act.token {
			t.Fatalf("the slot moved under an unseen holder: %+v", slot)
		}
		// The peer's drain completes both records; the worker then finalizes and releases.
		cur, smsg, _ := w.e.asm.loadInflightRecord(w.seed.subject)
		w.e.sess.mu.Lock()
		gen := w.e.sess.gen
		w.e.sess.mu.Unlock()
		if _, err := w.e.asm.jsa.opCompleteExchangeDrain(&mqttCompleteExchangeDrainRequest{
			ID: w.e.sess.id, Epoch: w.e.asm.sessStreamEpoch, Txn: mqttNewInflightNonce(), Op: "op-peer-drain",
			Gen: gen, Nonce: w.seed.lin, Token: act.token, Register: cur, RegisterSeq: smsg.Sequence,
		}); err != nil {
			t.Fatalf("the peer's drain: %v", err)
		}
		checkFor(t, 3*mqttActionReconcileDelay, 20*time.Millisecond, func() error {
			if slot := testRealSlot(t, w.e, w.seed); slot != nil {
				return fmt.Errorf("the slot stands at %q", slot.State)
			}
			if entry, _ := w.pending(); entry != nil {
				return fmt.Errorf("the placeholder remains: %+v", entry)
			}
			return nil
		})
	})
	t.Run("a stale local action does not stand for the durable token's holder", func(t *testing.T) {
		// Mutation M22: delegation back to sendReservedLocked -> the placeholder is released
		// while another action's token stands.
		t.Parallel()
		w := testNewPubCompWorld(t, "f105-t12c")
		ref := testSlotRefAt(t, w.e.sess, w.seed.pi, mqttInflightPubRelReady, false)
		actA := w.e.sess.testAcquirePubRel(w.e.c, ref)
		if actA == nil {
			t.Fatal("no local action")
		}
		// The DURABLE token becomes another holder's (B), while A's local hold stays live.
		cur, smsg, _ := w.e.asm.loadInflightRecord(w.seed.subject)
		swapped := *cur
		swapped.ActionToken = mqttNewInflightNonce()
		if _, err := w.e.asm.jsa.storeInflightCAS(w.seed.subject, smsg.Sequence, &swapped); err != nil {
			t.Fatal(err)
		}
		w.e.c.mqttProcessPubComp(w.seed.pi)
		if got := testRealExchangePhase(t, w.e, w.seed); got != mqttExchangeTerminalPendingDrain {
			t.Fatalf("PUBCOMP over B's token recorded phase %d", got)
		}
		if entry, _ := w.pending(); entry == nil || entry.kind != mqttPendingHold {
			t.Fatalf("the reservation was released on A's hold although B's token stands: %+v", entry)
		}
		if enrolled, _ := w.obs.snapshot(); enrolled == 0 {
			t.Fatal("no cleanup owner was enrolled for B's slot")
		}
		// B's drain completes it; the worker finalizes. A's own drain then finds its token gone.
		cur, smsg, _ = w.e.asm.loadInflightRecord(w.seed.subject)
		w.e.sess.mu.Lock()
		gen := w.e.sess.gen
		w.e.sess.mu.Unlock()
		if _, err := w.e.asm.jsa.opCompleteExchangeDrain(&mqttCompleteExchangeDrainRequest{
			ID: w.e.sess.id, Epoch: w.e.asm.sessStreamEpoch, Txn: mqttNewInflightNonce(), Op: "op-peer-drain",
			Gen: gen, Nonce: w.seed.lin, Token: swapped.ActionToken, Register: cur, RegisterSeq: smsg.Sequence,
		}); err != nil {
			t.Fatalf("B's drain: %v", err)
		}
		checkFor(t, 3*mqttActionReconcileDelay, 20*time.Millisecond, func() error {
			if slot := testRealSlot(t, w.e, w.seed); slot != nil {
				return fmt.Errorf("the slot stands at %q", slot.State)
			}
			return nil
		})
		w.e.sess.startActionDrain(w.e.c, actA)
	})
}

// T11. An unrelated authority writer (a second delivery's admission, which also adds its edge to
// the same source consumer) landing inside the PUBCOMP's window does not defeat it: the
// completion is authority-free and leaves its hold release-owed, so it writes neither record.
// Mutation M-L1a or M-L0a (the completion writes the authority, or releases its hold on the
// source resource, again): the first PUBCOMP batch loses its CAS.
func TestPubCompLandsOverAnAuthorityWrite(t *testing.T) {
	t.Parallel()
	w := testNewPubCompWorld(t, "f105-pubcomp-contention")
	var calls atomic.Int32
	var firstRefused atomic.Bool
	var inPubComp atomic.Bool
	w.e.asm.mu.Lock()
	w.e.asm.testAckAdvance = func(req *mqttAdvanceExchangeAckRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		if testIsPubCompAdvance(req, w.seed.lin) {
			inPubComp.Store(true)
			defer inPubComp.Store(false)
		}
		return write()
	}
	w.e.asm.mu.Unlock()
	// The contention lands between the op's authority read and its commit: an unrelated
	// authority writer (a second delivery's admission) moves the authority's revision.
	hook := func(tr *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
		if !inPubComp.Load() || calls.Add(1) != 1 {
			return send()
		}
		inPubComp.Store(false)
		w.e.track(t, testSharedSrcDur, 99, 1)
		inPubComp.Store(true)
		seq, err := send()
		firstRefused.Store(err != nil)
		return seq, err
	}
	w.e.asm.jsa.testTransitionCommit.Store(&hook)
	t.Cleanup(func() { w.e.asm.jsa.testTransitionCommit.Store(nil) })
	w.e.c.mqttProcessPubComp(w.seed.pi)
	if calls.Load() < 1 {
		t.Fatal("fixture: the PUBCOMP's batch never reached the commit, so nothing contended")
	}
	if firstRefused.Load() {
		t.Fatal("the first PUBCOMP batch lost its CAS to an unrelated admission")
	}
	if got := testRealExchangePhase(t, w.e, w.seed); got != mqttExchangeTerminal {
		t.Fatalf("the re-attempted PUBCOMP left the exchange at phase %d", got)
	}
}
