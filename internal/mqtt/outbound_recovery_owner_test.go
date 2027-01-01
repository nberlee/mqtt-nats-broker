//go:build mqtt_fulltests

package mqtt

import (
	"bytes"
	"encoding/json"
	"reflect"
	"sync/atomic"
	"testing"
)

func TestConsult71AbsentRecoveryOwners(t *testing.T) {
	for _, kind := range []string{"opaque", "missing-slot", "marker", "demoted-publish", "demoted-pubrel"} {
		t.Run(kind, func(t *testing.T) {
			e := testNewInflightEnv(t, "c71-absent")
			e.s.closeWillDispatch()
			p := mqttRecoveryOpaquePending(17)
			if kind == "missing-slot" {
				p = mqttRecoveryOpaquePending(0)
			}
			if kind == "marker" {
				p = &mqttPending{regSeq: 17, regNonce: "old", jsDur: "source", sseq: 3, markerOpaque: true}
			}
			if kind == "demoted-publish" || kind == "demoted-pubrel" {
				p = &mqttPending{regSeq: 17, regNonce: "old", jsDur: "source", sseq: 3}
				testDemoteInPlace(p)
			}
			e.sess.mu.Lock()
			e.sess.c = e.c
			e.sess.pendingPublish = map[uint16]*mqttPending{7: p}
			if kind == "demoted-pubrel" {
				e.sess.pendingPublish[7] = mqttRecoveryOpaquePending(17)
				e.sess.pendingPubRel = map[uint16]*mqttPending{7: p}
			}
			e.sess.cpending = map[string]map[uint64]uint16{
				"source": {3: 7, 4: 8}, "transport": {9: 7},
			}
			e.sess.mu.Unlock()
			staged, err := e.sess.recoverInflightRegisters(e.c)
			if err != nil || len(staged) != 1 {
				t.Fatalf("absence was not staged: %v, %d", err, len(staged))
			}
			e.sess.mu.Lock()
			held := e.sess.pendingPublish[7] != nil || e.sess.pendingPubRel[7] != nil
			e.sess.mu.Unlock()
			if !held {
				t.Fatal("released before successful CONNECT")
			}
			e.sess.commitStagedReleases(e.c, staged)
			e.sess.mu.Lock()
			defer e.sess.mu.Unlock()
			if e.sess.pendingPublish[7] != nil || e.sess.pendingPubRel[7] != nil ||
				e.sess.cpending["source"][3] != 0 || e.sess.cpending["transport"][9] != 0 ||
				e.sess.cpending["source"][4] != 8 ||
				e.sess.sourceRestrictedLocked("source", 3) || e.sess.durableRestrictedLocked("source") {
				t.Fatal("retired recovery owner or mapping survived")
			}
			if !e.sess.sendReservedLocked(7) {
				t.Fatal("removal lost the exclusion before its independent absence proof")
			}
		})
	}
}

func TestConsult71RecoveryReleaseFence(t *testing.T) {
	for _, change := range []string{"replacement", "new-walk", "generation", "incomplete"} {
		t.Run(change, func(t *testing.T) {
			e := testNewInflightEnv(t, "c71-fence")
			e.s.closeWillDispatch()
			e.sess.mu.Lock()
			e.sess.c = e.c
			e.sess.pendingPublish = map[uint16]*mqttPending{7: mqttRecoveryOpaquePending(0)}
			e.sess.mu.Unlock()
			staged, err := e.sess.recoverInflightRegisters(e.c)
			if err != nil || len(staged) != 1 {
				t.Fatalf("stage: %v, %d", err, len(staged))
			}
			e.sess.mu.Lock()
			switch change {
			case "replacement":
				e.sess.pendingPublish[7] = mqttRecoveryOpaquePending(0)
			case "new-walk":
				e.sess.inflightWalks++
			case "generation":
				e.sess.gen = mqttNewSessGen()
			case "incomplete":
				e.sess.piSpaceIncomplete = true
			}
			want := e.sess.pendingPublish[7]
			e.sess.mu.Unlock()
			e.sess.commitStagedReleases(e.c, staged)
			e.sess.mu.Lock()
			defer e.sess.mu.Unlock()
			if e.sess.pendingPublish[7] != want {
				t.Fatal("stale CONNECT released a successor's reservation")
			}
		})
	}
}

func TestConsult71DemotedOrdinaryResume(t *testing.T) {
	e := testNewInflightEnv(t, "c71-demoted")
	e.s.closeWillDispatch()
	dur := e.sharedDur(t)
	seq := e.publishSource(t, dur)
	pi := e.track(t, dur, seq, 1)
	e.sess.mu.Lock()
	old := e.sess.pendingPublish[pi]
	testDemoteInPlace(old)
	e.sess.mu.Unlock()
	if _, err := e.sess.recoverInflightRegisters(e.c); err != nil {
		t.Fatal(err)
	}
	e.sess.mu.Lock()
	defer e.sess.mu.Unlock()
	p := e.sess.pendingPublish[pi]
	if p == nil || p == old || p.regForeign || p.regRecoveryDemoted ||
		p.regNonce != old.regNonce || e.sess.cpending[dur][seq] != pi {
		t.Fatal("healthy ordinary classification left the demotion standing")
	}
}

// A slot whose exchange ended while this process still schedules it (a reservation or a demoted
// entry) is finished by recovery, and the old scheduling owner goes with it.
func TestConsult71TerminalRecoveryHandoff(t *testing.T) {
	for _, marker := range []bool{false, true} {
		e, pi, subject, lin := testAdmittedPublishWorld(t, "c71-terminal", testSharedSrcSeq)
		e.s.closeWillDispatch()
		dur, seq := testSharedSrcDur, uint64(testSharedSrcSeq)
		r, smsg, err := e.asm.loadInflightRecord(subject)
		if err != nil || r == nil {
			t.Fatalf("reading the admitted slot: %v", err)
		}
		// The exchange ends the way a PUBACK ends it: exchange and slot in one batch.
		if _, err := e.asm.jsa.opAdvanceExchangeAck(&mqttAdvanceExchangeAckRequest{
			ID: e.sess.id, Epoch: e.asm.sessStreamEpoch, Txn: "c71-end", Op: "c71-end",
			Gen: e.sess.gen, Nonce: lin, To: mqttExchangeTerminal, Acq: r.Acq, Register: r, RegisterSeq: smsg.Sequence,
		}); err != nil {
			t.Fatalf("ending the exchange: %v", err)
		}
		if slot := testSlotAt(t, e, subject); slot == nil || slot.State != mqttInflightPublishTerminal {
			t.Fatalf("fixture: the slot stands at %+v, want publish_terminal", slot)
		}
		e.sess.mu.Lock()
		p := e.sess.pendingPublish[pi]
		if marker {
			p.markerOpaque = true
		} else {
			testDemoteInPlace(p)
		}
		e.sess.mu.Unlock()
		if _, err := e.sess.recoverInflightRegisters(e.c); err != nil {
			t.Fatal(err)
		}
		e.sess.mu.Lock()
		held := e.sess.pendingPublish[pi] != nil || e.sess.cpending[dur][seq] == pi
		e.sess.mu.Unlock()
		if held {
			t.Fatal("terminal successor left the old scheduling owner behind")
		}
	}
}

// A quarantined exchange past PUBREC is acted on by neither route that reaches its PUBREL entry: not a
// second PUBREC, not an emission, not the client's PUBCOMP.
func TestConsult71QuarantineLivePubRel(t *testing.T) {
	e := testNewInflightEnv(t, "c71-live")
	e.s.closeWillDispatch()
	testReadyForRealPubRelDelivery(t, e)
	seed := testSeedRealPubRelReady(t, e)
	_, regSeq := e.loadRegister(t, seed.pi)
	pi := seed.pi
	e.sess.mu.Lock()
	rel := e.sess.pendingPubRel[pi]
	if rel == nil || rel.kind != mqttPendingRetained {
		e.sess.mu.Unlock()
		t.Fatalf("fixture: no resident PUBREL entry: %+v", rel)
	}
	testDemoteInPlace(rel)
	e.sess.pendingPublish = map[uint16]*mqttPending{pi: mqttRecoveryOpaquePending(regSeq.Sequence)}
	e.sess.trackAsPubRel(pi)
	replaced := e.sess.pendingPubRel[pi] != rel
	_, admitted := e.sess.beginPubRelSendLocked(e.c, pi)
	e.sess.mu.Unlock()
	if replaced || admitted {
		t.Fatal("a PUBREC or an emission acted through a recovery reservation")
	}
	e.c.mqttProcessPubComp(pi)
	e.sess.mu.Lock()
	defer e.sess.mu.Unlock()
	if e.sess.pendingPubRel[pi] != rel || e.sess.pendingPublish[pi] == nil {
		t.Fatal("PUBCOMP consumed only one half of the quarantine")
	}
}

func TestConsult71CancelledRecoveryHandoff(t *testing.T) {
	e := testNewInflightEnv(t, "c71-cancelled")
	e.s.closeWillDispatch()
	dur := e.sharedDur(t)
	seq := e.publishSource(t, dur)
	pi := e.track(t, dur, seq, 1)
	r, oldSeq := e.loadRegister(t, pi)
	r.Cancelled, r.CancelOrigin = true, mqttCancelOriginOccupant // issue #90: an occupant CAS
	body, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.asm.jsa.storeMsg(mqttInflightSubject(e.sess.idHash, e.sess.gen, pi), 0, body); err != nil {
		t.Fatal(err)
	}
	e.sess.mu.Lock()
	e.sess.pendingPublish[pi] = mqttRecoveryOpaquePending(oldSeq.Sequence)
	e.sess.mu.Unlock()
	if _, err := e.sess.recoverInflightRegisters(e.c); err != nil {
		t.Fatal(err)
	}
	e.sess.mu.Lock()
	defer e.sess.mu.Unlock()
	if e.sess.pendingPublish[pi] != nil || e.sess.cpending[dur][seq] == pi {
		t.Fatal("cancelled register was dropped without its recovery reservation")
	}
}

func TestConsult71DemotedSourceRestrictions(t *testing.T) {
	p := &mqttPending{regSeq: 9, regNonce: "resident", jsDur: "resident-source", sseq: 1}
	testDemoteInPlace(p)
	sess := &mqttSession{
		pendingPublish: map[uint16]*mqttPending{7: p},
		pendingPubRel: map[uint16]*mqttPending{7: {
			regForeign: true, regRecoveryDemoted: true,
		}},
	}
	if !sess.sourceRestrictedLocked("rejected-pair-source", 2) ||
		!sess.durableRestrictedLocked("rejected-pair-source") {
		t.Fatal("a resident's identity attributed an unvalidated recovery pair")
	}
	if _, eligible, known := sess.drainClaimEligibleLocked(7); eligible || known {
		t.Fatal("demoted PUBREL was classified as a known drain successor")
	}
}

func TestConsult73PubCompSecondRecoveryGate(t *testing.T) {
	for _, held := range []bool{false, true} {
		name := "validated"
		if held {
			name = "held"
		}
		t.Run(name, func(t *testing.T) {
			e := testNewInflightEnv(t, "c73-pubcomp2")
			e.s.closeWillDispatch()
			testReadyForRealPubRelDelivery(t, e)
			seed := testSeedRealPubRelReady(t, e)
			wire := testRow2Wire(e)
			if !testEmitPubRel(e, seed) || !bytes.Equal(wire.written, testRow2PubRelFrame(seed.pi)) {
				t.Fatal("fixture did not send the canonical PUBREL")
			}
			testRow2Eventually(t, testRow2Timeout, "PUBREL action drain", func() bool {
				cur, _, err := e.asm.loadInflightRecord(seed.subject)
				return err == nil && cur != nil && cur.ActionToken == _EMPTY_
			})
			before, sm := e.loadRegister(t, seed.pi)
			obs := testObservePubComp(t, e.sess)
			var terminalizations atomic.Int64
			testSetAckAdvance(t, e.sess, func(req *mqttAdvanceExchangeAckRequest,
				write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
				if testIsPubCompAdvance(req, seed.lin) {
					terminalizations.Add(1)
				}
				return write()
			})
			var pub, rel *mqttPending
			var calls int
			var identityOK bool
			// The synchronous hook suspends PUBCOMP in its unlocked discharge
			// interval. No goroutine or callback referring to t can escape the test.
			hook := func(sess *mqttSession, pi uint16) {
				if sess != e.sess || pi != seed.pi {
					return
				}
				calls++
				sess.mu.Lock()
				defer sess.mu.Unlock()
				rel = sess.pendingPubRel[pi]
				identityOK = sess.c == e.c && rel != nil && !sess.recoveryPIHeldLocked(pi)
				if !identityOK {
					return
				}
				slot := rel.slot
				identityOK = rel.kind == mqttPendingRetained && rel.regNonce == seed.nonce &&
					slot.nonce == seed.nonce && slot.name.subject == seed.subject
				if held {
					pub = mqttRecoveryOpaquePending(sm.Sequence)
					sess.pendingPublish[pi] = pub
					testDemoteInPlace(rel)
				}
				identityOK = identityOK && sess.c == e.c && rel.regNonce == seed.nonce && rel.slot == slot
			}
			prev := mqttTestPubCompDischargeHookV.Load()
			mqttTestPubCompDischargeHookV.Store(&hook)
			restore := mqttTestRestoreOnce(func() { mqttTestPubCompDischargeHookV.Store(prev) })
			t.Cleanup(restore)
			e.c.mqttProcessPubComp(seed.pi)
			restore()
			if calls != 1 || !identityOK {
				t.Fatalf("did not cross the first gate with an unchanged identity: calls=%d identity=%v", calls, identityOK)
			}
			attempts, _, enrolled, _ := obs.counts()
			canonical := testCanonicalStands(t, e, before.RelSubj)
			e.sess.mu.Lock()
			sameOwners := e.sess.pendingPublish[seed.pi] == pub && e.sess.pendingPubRel[seed.pi] == rel
			released := e.sess.pendingPublish[seed.pi] == nil && e.sess.pendingPubRel[seed.pi] == nil
			e.sess.mu.Unlock()
			if held {
				after, afterMsg := e.loadRegister(t, seed.pi)
				x, _, err := e.asm.jsa.loadOutboundExchange(e.sess.id, e.asm.sessStreamEpoch, e.sess.gen, seed.lin)
				if !sameOwners || afterMsg.Sequence != sm.Sequence || !reflect.DeepEqual(after, before) ||
					err != nil || x == nil || x.Phase != mqttExchangePubRecObserved ||
					terminalizations.Load() != 0 || !canonical || enrolled != 0 {
					t.Fatalf("second gate consumed quarantine: owners=%v terminalizations=%d canonical=%v enrolled=%d exchange=%+v err=%v",
						sameOwners, terminalizations.Load(), canonical, enrolled, x, err)
				}
			} else if !released || terminalizations.Load() != 1 || canonical || attempts != 0 || enrolled != 0 {
				t.Fatalf("positive PUBCOMP did not finish directly: released=%v terminalizations=%d canonical=%v worker=%d enrolled=%d",
					released, terminalizations.Load(), canonical, attempts, enrolled)
			}
		})
	}
}
