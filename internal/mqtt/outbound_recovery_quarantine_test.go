//go:build mqtt_fulltests

package mqtt

import (
	"encoding/json"
	"testing"
)

// A pair the store contradicts is quarantined, and a later resume on the SAME session object that reads
// it consistent restores the whole obligation: the hand-back of an abandoned shared delivery
// ("publish"), or the PUBREL of an abandoned stored one whose PUBREC is recorded ("pubrel").
//
// An unreadable exchange and a conflicting resident are the source-naming register's rows: over a
// stored exchange the first refuses the resume, and a demoted resident is a reservation the
// restoration replaces.
func TestUnitCRecoveryQuarantineTwoPass(t *testing.T) {
	for _, tc := range []struct{ kind, outcome string }{
		{"publish", "healthy"}, {"publish", "unreadable"}, {"publish", "invalid"},
		{"publish", "conflict-publish"}, {"publish", "conflict-pubrel"},
		{"pubrel", "healthy"}, {"pubrel", "invalid"},
	} {
		kind, outcome := tc.kind, tc.outcome
		t.Run(kind+"/"+outcome, func(t *testing.T) {
			var f *testAbandonFix
			if kind == "pubrel" {
				f, _ = testC76History(t, "ready")
			} else {
				f = testAbandonAdmitted(t, "c70-quarantine", 1)
				f.e.s.closeWillDispatch()
				f.e.asm.mu.Lock()
				f.e.asm.testInflightSourceState = func(*mqttInflightRecord) mqttInflightSourceState {
					return mqttInflightSourceUnknown
				}
				f.e.asm.mu.Unlock()
				ev := testAbandonEvidence(t, f.e, f.pi, f.subject)
				ev.Reply = f.reply
				acq, err := f.e.sess.abandonCurrentOutputVeto(ev)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := f.e.sess.submitAbandonDeniedDelivery(ev, acq); err != nil {
					t.Fatal(err)
				}
			}
			e := f.e
			r, seq := f.register(t)
			x := f.exchange(t)
			xsubject := mqttExchangeSubject(e.sess.idHash, f.gen, f.lin)
			store := func(value any) {
				t.Helper()
				body, err := json.Marshal(value)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := e.asm.jsa.storeMsg(xsubject, 0, body); err != nil {
					t.Fatal(err)
				}
			}
			testPersistAcceptedRecord(t, e)
			// First resume is cold. Every later resume uses this exact object.
			restored, _, err := e.asm.createOrRestoreSession(e.sess.id, e.s.getOpts())
			if err != nil || restored == e.sess {
				t.Fatalf("cold session: %v", err)
			}
			e.sess, e.c.mqtt.sess = restored, restored
			restored.mu.Lock()
			restored.c = e.c
			var resident, conflict *mqttPending
			if kind == "pubrel" {
				resident = mqttRecoveredRetainedPending(f.gen, &mqttRecoveredRetained{
					kind: mqttRecoveredRetainedPubRel, subject: f.subject, seq: seq, rec: r,
				}, *mqttSlotRefFromRecord(f.subject, seq, r))
				restored.pendingPubRel = map[uint16]*mqttPending{f.pi: resident}
			}
			if outcome == "conflict-publish" || outcome == "conflict-pubrel" {
				conflict = &mqttPending{regSeq: seq, regNonce: "another-allocation",
					ev: testPendingEv(restored.gen, r.Lin), jsDur: r.Dur, sseq: r.Seq, qos: r.QoS}
				if outcome == "conflict-publish" {
					restored.pendingPublish = map[uint16]*mqttPending{f.pi: conflict}
				} else {
					restored.pendingPubRel = map[uint16]*mqttPending{f.pi: conflict}
				}
			}
			// Snapshots of the resident and the conflict as installed. Quarantine DEMOTES and a
			// healthy pass restores by replacement (a new pointer each time, so an alias of the
			// old one fails closed), so the obligation these assert — not displaced, not rebound,
			// restored whole — is CONTENT identity against these snapshots.
			var residentSnap, conflictSnap mqttPending
			if resident != nil {
				residentSnap = *resident
			}
			if conflict != nil {
				conflictSnap = *conflict
			}
			restored.mu.Unlock()
			testPersistAcceptedRecord(t, e)
			// The exchange stops agreeing with its register: undecodable for the source-naming one, a
			// phase that contradicts it for the stored one. Healthy storage is restored later. No read
			// hook or session reset can hide a sticky reservation.
			if kind == "pubrel" {
				ended := *x
				ended.Phase = mqttExchangeTerminal
				store(&ended)
			} else if _, err := e.asm.jsa.storeMsg(xsubject, 0, []byte("{")); err != nil {
				t.Fatal(err)
			}
			recover := func() {
				t.Helper()
				if _, err := restored.recoverInflightRegisters(e.c); err != nil {
					t.Fatal(err)
				}
			}
			assertQuarantined := func() {
				t.Helper()
				restored.mu.Lock()
				defer restored.mu.Unlock()
				pub, rel := restored.pendingPublish[f.pi], restored.pendingPubRel[f.pi]
				if !restored.piSpaceIncomplete || pub == nil || !pub.regForeign ||
					(rel != nil && !rel.regForeign) || restored.bumpPI() != 0 ||
					len(restored.disposals) != 0 || len(restored.terminalSources) != 0 ||
					restored.abandonedAcks[mqttAbandonedAckIndex{gen: f.gen, pi: f.pi}] != nil {
					t.Fatal("quarantine became actionable or lost occupancy")
				}
				if conflict != nil {
					cur := pub
					if outcome == "conflict-pubrel" {
						cur = rel
					}
					// Neither displaced by this pass's own install nor rebound to another
					// exchange: the same allocation, evidence, source and QoS, demoted.
					if cur == nil || cur.regNonce != conflictSnap.regNonce || cur.ev != conflictSnap.ev ||
						cur.jsDur != conflictSnap.jsDur || cur.sseq != conflictSnap.sseq || cur.qos != conflictSnap.qos ||
						cur.regSeq != conflictSnap.regSeq || cur.kind != mqttPendingHold || !cur.regForeign {
						t.Fatalf("resident conflict was replaced or rebound: %+v, was %+v", cur, conflictSnap)
					}
				}
			}
			recover()
			assertQuarantined()
			if outcome != "unreadable" {
				if outcome == "invalid" {
					x.Abandoned.Alloc = mqttNewInflightNonce()
				}
				store(x)
			}
			recover()
			if outcome != "healthy" {
				assertQuarantined()
				return
			}
			restored.mu.Lock()
			defer restored.mu.Unlock()
			if restored.piSpaceIncomplete ||
				restored.inflightApplyCompletedWalk != restored.inflightWalks ||
				restored.pendingPublish[f.pi] != nil {
				t.Fatal("healthy second pass did not complete its apply and end the PUBLISH-side reservation")
			}
			binding := restored.abandonedAcks[mqttAbandonedAckIndex{gen: f.gen, pi: f.pi}]
			if kind == "publish" {
				if !restored.disposalSourceLocked(r.Dur, r.Seq) || !restored.sourceEndingHeldLocked(r.Dur, r.Seq) {
					t.Fatal("healthy second pass did not restore source ownership")
				}
				if !binding.matchesRecord(r) || restored.pendingPubRel[f.pi] != nil {
					t.Fatal("healthy second pass lost ACK-only ownership")
				}
			} else if rel := restored.pendingPubRel[f.pi]; rel == nil || rel.kind != residentSnap.kind ||
				rel.ev != residentSnap.ev || rel.slot != residentSnap.slot || rel.custody != residentSnap.custody ||
				rel.regForeign || rel.regRecoveryDemoted || rel.regNonce != r.Nonce ||
				rel.ev.lin != r.Lin || binding != nil {
				t.Fatal("healthy second pass did not restore the resident PUBREL")
			}
		})
	}
}

func TestUnitCRecoveryOpaqueOrdinaryTwoPass(t *testing.T) {
	for _, healthy := range []bool{false, true} {
		name := "unreadable"
		if healthy {
			name = "healthy"
		}
		t.Run(name, func(t *testing.T) {
			e := testNewInflightEnv(t, "c70-ordinary")
			e.s.closeWillDispatch()
			dur := e.sharedDur(t)
			sseq := e.publishSource(t, dur)
			pi := e.track(t, dur, sseq, 1)
			r, _ := e.loadRegister(t, pi)
			_, marker := e.loadMarker(t, pi)
			body, err := json.Marshal(r)
			if err != nil || r == nil || marker == nil {
				t.Fatalf("ordinary fixture: %v", err)
			}
			subject := mqttInflightSubject(e.sess.idHash, e.sess.gen, pi)
			if _, err := e.asm.jsa.storeMsg(subject, 0, []byte("{")); err != nil {
				t.Fatal(err)
			}
			e.forgetInMemory()
			for pass := 0; pass != 2; pass++ {
				if pass == 1 && healthy {
					if _, err := e.asm.jsa.storeMsg(subject, 0, body); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := e.sess.recoverInflightRegisters(e.c); err != nil {
					t.Fatal(err)
				}
				e.sess.mu.Lock()
				p := e.sess.pendingPublish[pi]
				incomplete := e.sess.piSpaceIncomplete
				mapped := e.sess.cpending[dur][sseq] == pi
				good := p != nil && !p.regForeign && !p.regRecoveryOpaque &&
					!p.markerOpaque && !p.transmitted && p.regNonce == r.Nonce &&
					p.markerSeq == marker.Sequence && mapped
				held := p != nil && p.regForeign && p.regRecoveryOpaque && !mapped
				e.sess.mu.Unlock()
				if pass == 1 && healthy {
					if incomplete || !good {
						t.Fatal("healthy ordinary walk did not replace opaque occupancy")
					}
				} else if !incomplete || !held {
					t.Fatal("unreadable ordinary walk escaped quarantine")
				}
			}
		})
	}
}
