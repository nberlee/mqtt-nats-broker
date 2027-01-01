//go:build mqtt_fulltests

package mqtt

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Sequential: recovery and record-save fixtures include process-wide seams.
// Admit, abandon and answer a stored delivery through production, on the reused identifier. Neither the
// allocation nor its binding or output hold is planted in a map.
func testC78Successor(t *testing.T, e *testInflightEnv, pi uint16) (*testAbandonFix, func()) {
	t.Helper()
	sess := e.sess
	sess.mu.Lock()
	sess.last_pi = pi - 1
	sess.mu.Unlock()
	f := testAbandonStoredOn(t, e)
	if f.pi != pi {
		t.Fatalf("real allocator returned %d, want reused identifier %d", f.pi, pi)
	}
	f.denyStored(t)
	binding := testUnitCAbandonedBinding(t, f)
	if sess.intendPubRelSlot(e.c, mqttAckSnapshot(binding)) != mqttPubRelIntentConfirmed {
		t.Fatal("successor PUBREC did not establish durable intent")
	}
	r, _ := f.register(t)
	if r.State != mqttInflightPubRelReady || !testCanonicalStands(t, e, r.RelSubj) {
		t.Fatal("successor has no canonical PUBREL")
	}
	testUnitCRecoverySuccessor(t, f, false)
	testPersistAcceptedRecord(t, e)
	if _, err := sess.recoverInflightRegisters(e.c); err != nil {
		t.Fatal(err)
	}
	r, regSeq := f.register(t)
	act := sess.testAcquirePubRel(e.c, *mqttSlotRefFromRecord(f.subject, regSeq, r))
	if act == nil {
		t.Fatal("successor did not acquire a real output action")
	}
	t.Cleanup(func() { sess.startActionDrain(e.c, act) })
	before, beforeSeq := f.register(t)
	x := f.exchange(t)
	fact := *x.Abandoned
	sess.mu.Lock()
	entry := sess.pendingPubRel[pi]
	hold := sess.sendsInFlight[pi]
	sess.mu.Unlock()
	wire := testRow2Wire(e)
	check := func() {
		t.Helper()
		sess.mu.Lock()
		ok := entry != nil && sess.pendingPubRel[pi] == entry &&
			entry.regNonce == f.nonce && entry.ev.lin == f.lin &&
			before.Lin == f.lin && binding.matchesRecord(before) &&
			sess.pendingPublish[pi] == nil &&
			sess.abandonedAcks[binding.index()] == binding &&
			hold != nil && sess.sendsInFlight[pi] == hold &&
			hold.action == act && sess.custody.holdsPI(pi) &&
			!sess.custody.chargesPI(pi) && sess.applyProvenanceCompleteLocked() &&
			!sess.piSpaceIncomplete
		sess.mu.Unlock()
		after, afterSeq := f.register(t)
		afterX := f.exchange(t)
		if !ok || after == nil || *after != *before || afterSeq != beforeSeq ||
			after.ActionToken != act.token || afterX.Phase != x.Phase ||
			!mqttExchangeAbandonmentEqual(afterX.Abandoned, &fact) ||
			!testCanonicalStands(t, e, before.RelSubj) ||
			len(wire.written) != 0 || testCustodyMints(sess, pi) == pi {
			t.Fatal("old work altered successor entry, binding, canonical PUBREL or output hold")
		}
	}
	check()
	return f, check
}

// Reach resolvePubRelIntent's terminal-carrier arm and deferred exact binding
// removal after a recovery handoff and actual same-generation PI reuse.
func TestConsult78Successor(t *testing.T) {
	f := testAbandonedDelivery(t, "c78-successor", 2)
	e, sess := f.e, f.e.sess
	e.s.closeWillDispatch()
	e.s.willWorkerWG.Wait()
	binding := testUnitCAbandonedBinding(t, f)
	r, seq := f.register(t)
	if _, err := sess.advanceExchangeAck(sess.jsa, &mqttAdvanceExchangeAckRequest{
		ID: sess.id, Epoch: e.asm.sessStreamEpoch, Gen: f.gen, Txn: mqttNewInflightNonce(), Op: "op-ack-advance",
		Nonce: r.Lin, To: mqttExchangeRejected, Acq: r.Acq, Register: r, RegisterSeq: seq,
	}); err != nil {
		t.Fatalf("the failed PUBREC did not end the exchange: %v", err)
	}

	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan mqttPubRelIntentOutcome, 1)
	var once sync.Once
	var first atomic.Bool
	e.asm.mu.Lock()
	prior := e.asm.testInflightLoad
	e.asm.testInflightLoad = func(subject string) (*mqttInflightRecord, *StoredMsg, error) {
		r, msg, err := e.asm.jsa.loadInflightRecord(subject)
		if subject == f.subject && first.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
		return r, msg, err
	}
	e.asm.mu.Unlock()
	joined := false
	t.Cleanup(func() {
		once.Do(func() { close(release) })
		if !joined {
			<-done
		}
		e.asm.mu.Lock()
		e.asm.testInflightLoad = prior
		e.asm.mu.Unlock()
	})
	go func() { done <- sess.resolvePubRelIntent(e.c, mqttAckSnapshot(binding)) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("old terminal read did not reach the off-lock pause")
	}
	testUnitCRecoverySuccessor(t, f, false)
	testPersistAcceptedRecord(t, e)
	if _, err := sess.recoverInflightRegisters(e.c); err != nil {
		t.Fatal(err)
	}
	testCustodyEventually(t, "the ended exchange's slot is cleaned up", func() bool {
		cur, _, err := e.asm.jsa.loadInflightRecord(f.subject)
		return err == nil && cur == nil
	})
	if f.exchange(t).Phase != mqttExchangeRejected {
		t.Fatal("old MQTT ending was not established")
	}
	if _, err := sess.recoverInflightRegisters(e.c); err != nil {
		t.Fatal(err)
	}
	next, check := testC78Successor(t, e, f.pi)
	if next.gen != f.gen || next.nonce == f.nonce || next.lin == f.lin {
		t.Fatal("fixture did not allocate a distinct same-generation successor")
	}
	once.Do(func() { close(release) })
	select {
	case out := <-done:
		joined = true
		if out != mqttPubRelIntentEnded {
			t.Fatalf("old completion classified %v, want its captured terminal ending", out)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("old completion did not return")
	}
	check()
}

// Reach clearInner -> retireIncarnationLocked -> destroy -> resetForReuseLocked,
// then the old disposal's claimStep fence and the queued intent's generation exit. The old generation
// owes both: a shared delivery's denial it never submitted, and a stored delivery's PUBREC.
func TestConsult78Generation(t *testing.T) {
	denied, old := testUnitCOfferedDisposal(t, 1)
	e, sess := denied.e, denied.e.sess
	e.s.willWorkerWG.Wait()
	f := testAbandonStoredOn(t, e)
	f.denyStored(t)
	binding := testUnitCAbandonedBinding(t, f)
	sess.scheduleIntentResolution(e.c, f.pi, mqttAckSnapshot(binding))
	e.s.owedIntentsMu.Lock()
	var queued *mqttIntentResolution
	for _, w := range e.s.owedIntents {
		if w.key.sess == sess && w.key.nonce == f.nonce {
			queued = w
		}
	}
	e.s.owedIntentsMu.Unlock()
	if queued == nil {
		t.Fatal("admission-refused old PUBREC is not owned")
	}
	testUnitCDisposalOwned(t, old)
	// Model an ordinary subscription, whose source consumer goes with the generation.
	dur := testClaimedSourceConsumer(t, e, "foo.bar").name
	ci, err := e.asm.jsa.lookupConsumer(mqttStreamName, dur)
	if err != nil || ci == nil {
		t.Fatal("old source consumer is absent before retirement")
	}
	sess.mu.Lock()
	if sess.cons == nil {
		sess.cons = make(map[string]*ConsumerConfig)
	}
	sess.cons["foo.bar"] = ci.Config
	if sess.subs == nil {
		sess.subs = make(map[string]byte)
	}
	sess.subs["foo.bar"] = 2
	sess.mu.Unlock()
	testPersistAcceptedRecord(t, e)
	sess.mu.Lock()
	sess.c = nil // Production detaches before retiring the incarnation.
	sess.mu.Unlock()
	if err := sess.clear(false); err != nil {
		t.Fatal(err)
	}
	if !testGenNoncurrent(e.asm, sess.id, f.gen) || sess.gen == f.gen {
		t.Fatal("clear did not durably retire the old generation")
	}
	// RETIRED THROUGH ITS RESOURCE since issue #107 7d: the teardown transfers the source consumer to
	// the discarded generation's recovery executor rather than deleting it, so it goes once that
	// executor — kicked by the teardown — has ended its holder and authorized its deletion.
	checkFor(t, 10*time.Second, 50*time.Millisecond, func() error {
		ci, err := e.asm.jsa.lookupConsumer(mqttStreamName, dur)
		if (err != nil && !IsNatsErr(err, JSConsumerNotFoundErr)) || ci != nil {
			return fmt.Errorf("retired source consumer survived completed teardown")
		}
		return nil
	})
	sess.mu.Lock()
	clean := len(sess.abandonedAcks) == 0 && len(sess.disposals) == 0 &&
		len(sess.disposalsBySource) == 0 && len(sess.disposalsByPI) == 0 &&
		len(sess.srcAckOwed) == 0 && len(sess.terminalSources) == 0
	sess.mu.Unlock()
	e.s.owedDisposalsMu.Lock()
	_, stillOwed := e.s.owedDisposals[old]
	e.s.owedDisposalsMu.Unlock()
	if !clean || stillOwed {
		t.Fatal("real retirement retained old binding/source/disposal obligations")
	}
	e.s.owedIntentsMu.Lock()
	retained := e.s.owedIntents[queued.key] == queued
	e.s.owedIntentsMu.Unlock()
	if !retained {
		t.Fatal("queued old resolver vanished before its generation classification")
	}
	// THE DISCARDED GENERATION'S RETIREMENT is the recovery executor's, kicked by the teardown, and
	// its transitions CAS the same authority record (issue #107 7d): the raw rewrite below models the
	// next accept, so it waits for that background owner to go idle rather than racing it.
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		e.asm.recoveryKick.mu.Lock()
		defer e.asm.recoveryKick.mu.Unlock()
		if e.asm.recoveryKick.running || len(e.asm.recoveryKick.queue) != 0 {
			return fmt.Errorf("the discarded generation's prompt retirement is still running")
		}
		return nil
	})
	// Retirement leaves CLOSED authority; the next accept is a real one over it (issue #133: the
	// lifecycle installs its next generation), and the reused session object takes that generation.
	if al := e.asm.jsa.loadOutboundAuthority(e.sess.id, e.asm.sessStreamEpoch); al.status != mqttOutboundValid ||
		al.rec.State != mqttAuthorityClosed || al.rec.Gen != f.gen {
		t.Fatal("retirement did not close the old generation's authority")
	}
	bt, _, _ := testAcceptAndBindAs(t, &e.asm.jsa, e.asm.domainTk, e.sess.id, e.asm.sessStreamEpoch,
		mqttNewInflightNonce(), _EMPTY_, mqttNewInflightNonce(), true, false)
	recSeq := testStandingRecordSeq(t, e.asm, e.sess.id)
	sess.mu.Lock()
	sess.deriveGenerationLocked(bt.Auth.Gen)
	sess.seq = recSeq // the acceptance wrote the record the next save CASes
	sess.mu.Unlock()
	// A new accept on the reused object has a fresh set-once entitlement.
	e.c.mu.Lock()
	e.c.mqtt.outEnt = mqttOutboundEntitlement{}
	e.c.outBind = nil
	e.c.mu.Unlock()
	testReadyForRealPubRelDelivery(t, e)
	testPersistAcceptedRecord(t, e)
	next, check := testC78Successor(t, e, f.pi)
	if next.gen == f.gen || next.subject == f.subject || next.nonce == f.nonce {
		t.Fatal("successor did not allocate in the new generation")
	}
	old.step()
	e.s.finishOwedIntents()
	check()
	e.s.owedIntentsMu.Lock()
	_, retained = e.s.owedIntents[queued.key]
	e.s.owedIntentsMu.Unlock()
	if retained {
		t.Fatal("retired generation's queued PUBREC was not discharged")
	}
}
