//go:build mqtt_fulltests

package mqtt

import (
	"bytes"
	"testing"
)

// Build each crash cut through production transitions, never state assignment: an abandoned stored
// delivery whose late PUBREC is recorded ("ready"), and one whose PUBCOMP was then observed under a
// live PUBREL action ("pending-drain").
func testC76History(t *testing.T, cut string) (*testAbandonFix, *mqttSendAction) {
	t.Helper()
	f := testAbandonedDelivery(t, "c76-"+cut, 2)
	e := f.e
	e.s.closeWillDispatch()
	e.s.willWorkerWG.Wait()
	ack := mqttAckSnapshot(testUnitCAbandonedBinding(t, f))
	if e.sess.intendPubRelSlot(e.c, ack) != mqttPubRelIntentConfirmed {
		t.Fatal("real abandoned-to-ready transition failed")
	}
	r, seq := f.register(t)
	if r.State != mqttInflightPubRelReady || !testCanonicalStands(t, e, r.RelSubj) {
		t.Fatal("the recorded PUBREC did not create its canonical PUBREL")
	}
	if cut == "ready" {
		return f, nil
	}
	act := e.sess.testAcquirePubRel(e.c, *mqttSlotRefFromRecord(f.subject, seq, r))
	if act == nil {
		t.Fatal("real PUBREL acquisition failed")
	}
	r, seq = f.register(t)
	res := e.sess.mqttTerminalizeOnPubComp(*mqttSlotRefFromRecord(f.subject, seq, r))
	cur, _ := f.register(t)
	if !res.recorded || cur == nil || cur.ActionToken != act.token ||
		f.exchange(t).Phase != mqttExchangeTerminalPendingDrain {
		t.Fatal("PUBCOMP did not preserve the live action")
	}
	return f, act
}

// testCanonicalSeq is the sequence of a stored exchange's canonical PUBREL.
func testCanonicalSeq(t *testing.T, e *testInflightEnv, relSubj string) uint64 {
	t.Helper()
	msg, err := e.asm.jsa.loadLastMsgFor(mqttSessStreamName, relSubj)
	if err != nil || msg == nil {
		t.Fatalf("no canonical PUBREL on %q: %v", relSubj, err)
	}
	return msg.Sequence
}

// T-C7/T-C34. A resume over an abandoned delivery whose PUBREC is recorded restores its PUBREL and
// sends exactly one; one whose completion awaits a live output token is neither restored nor finished.
func TestConsult76RecoveryHistories(t *testing.T) {
	for _, cut := range []string{"ready", "pending-drain"} {
		for _, mode := range []string{"same", "cold"} {
			t.Run(cut+"/"+mode, func(t *testing.T) {
				f, act := testC76History(t, cut)
				e := f.e
				fact := *f.exchange(t).Abandoned
				before, _ := f.register(t)
				canonical := testCanonicalSeq(t, e, before.RelSubj)
				if mode == "cold" {
					e = testUnitCColdPeer(t, e)
					f.e = e
				}
				// Workers stay closed so the snapshot stays observable.
				e.s.closeWillDispatch()
				wire := testRow2Wire(e)
				if _, err := e.sess.recoverInflightRegisters(e.c); err != nil {
					t.Fatal(err)
				}
				e.sess.mu.Lock()
				// An ended exchange is cleaned up from its register and restores no entry.
				rel := e.sess.pendingPubRel[f.pi]
				ok := (rel != nil) == (cut == "ready") && e.sess.pendingPublish[f.pi] == nil &&
					!e.sess.custody.chargesPI(f.pi) &&
					!e.sess.piSpaceIncomplete && e.sess.applyProvenanceCompleteLocked()
				e.sess.mu.Unlock()
				if !ok || len(wire.written) != 0 ||
					!mqttExchangeAbandonmentEqual(f.exchange(t).Abandoned, &fact) ||
					testCustodyMints(e.sess, f.pi) == f.pi {
					t.Fatal("recovery lost ownership, recharged, transmitted or reused PI")
				}
				if cut == "pending-drain" {
					cur, seq := f.register(t)
					if cur.ActionToken != before.ActionToken ||
						f.exchange(t).Phase != mqttExchangeTerminalPendingDrain {
						t.Fatal("recovery completed a live output token")
					}
					out, token := e.sess.finalizeTerminalSlotObserved(*mqttSlotRefFromRecord(f.subject, seq, cur))
					if out != mqttTerminalHeldByAction || token != act.token {
						t.Fatal("recovered cleanup bypassed the exact holder")
					}
					return
				}
				if testCanonicalSeq(t, e, before.RelSubj) != canonical {
					t.Fatal("recovery replaced an existing canonical record")
				}
				testEmitPubRel(e, testRealPubRelSeed{pi: f.pi, nonce: f.nonce, lin: f.lin, subject: f.subject})
				if !bytes.Equal(wire.written, testRow2PubRelFrame(f.pi)) ||
					!mqttExchangeAbandonmentEqual(f.exchange(t).Abandoned, &fact) {
					t.Fatal("recovered continuation did not emit exactly one fact-bearing PUBREL")
				}
				e.s.finishOwedActions()
			})
		}
	}
}

// T-C18/M-C41b. A completed exchange's cleanup waits for the live output token: neither its canonical
// PUBREL nor its register goes before the token's drain, and the drain's cleanup takes only this
// exchange's canonical. Assert the guard's own result: the later delete boundary cannot mask a kill.
func TestConsult76TerminalCleanupWaitsForTheLiveOutput(t *testing.T) {
	f, act := testC76History(t, "pending-drain")
	e := f.e
	fact := *f.exchange(t).Abandoned
	other := testRealSlot(t, e, testSeedRealPubRelReady(t, e))
	r, seq := f.register(t)
	out, token := e.sess.finalizeTerminalSlotObserved(*mqttSlotRefFromRecord(f.subject, seq, r))
	if out != mqttTerminalHeldByAction || token != act.token {
		t.Fatal("token guard bypassed")
	}
	if !testCanonicalStands(t, e, r.RelSubj) || !testCanonicalStands(t, e, other.RelSubj) {
		t.Fatal("guard allowed canonical disposal")
	}
	if after, afterSeq := f.register(t); after == nil || *after != *r || afterSeq != seq {
		t.Fatal("guard changed the terminal carrier")
	}
	relSubj := r.RelSubj
	e.sess.startActionDrain(e.c, act)
	r, seq = f.register(t)
	if r != nil && e.sess.finalizeTerminalSlot(*mqttSlotRefFromRecord(f.subject, seq, r)) != mqttTerminalDone {
		t.Fatal("healthy token cleanup did not finish")
	}
	if r, _ := f.register(t); r != nil {
		t.Fatal("completed terminal slot survived")
	}
	if testCanonicalStands(t, e, relSubj) {
		t.Fatal("the completed exchange's canonical PUBREL survived cleanup")
	}
	if !testCanonicalStands(t, e, other.RelSubj) ||
		!mqttExchangeAbandonmentEqual(f.exchange(t).Abandoned, &fact) ||
		f.exchange(t).Phase != mqttExchangeTerminal {
		t.Fatal("cleanup consumed foreign material or changed historical fact")
	}
}
