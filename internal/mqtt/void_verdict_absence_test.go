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
	"encoding/json"
	"errors"
	"math"
	"sync/atomic"
	"testing"
)

// A void verdict whose register a resume does not find is retired only where no write of that register
// can still land (void_verdict_absence.go).

// testVerdictWithoutAProof leaves a verdict on the session record whose proof was never made, as a
// crash inside the admission does: the delivery is purged with its group's consumer under its open
// reservation, the record is saved, and the session is restored under a new tenure with nothing in
// memory. land runs before the crash.
func testVerdictWithoutAProof(t *testing.T, clientID string, land bool) *t36Fix {
	t.Helper()
	f := newT36Fix(t, clientID)
	if land {
		f.e.landAdmission(t, f.pi, f.qos, f.dur, f.sseq, f.nonce)
	}
	f.e.sess.mu.Lock()
	testOpenAdmissionLocked(t, f.e.sess, f.pi)
	f.e.sess.mu.Unlock()
	testPurgeOf(f)
	if !testVoidVerdict(f.e.sess, f.nonce) {
		t.Fatal("fixture: the cancellation must leave a verdict")
	}
	if err := testSessSave(t, f.e.sess); err != nil {
		t.Fatalf("persist the session record: %v", err)
	}
	testRestoreUnderNewTenure(t, f)
	if testEntryStands(f.e.sess, f.pi) {
		t.Fatal("fixture: the restored session must hold no entry of the delivery")
	}
	return f
}

// testRestoreUnderNewTenure makes f's session the one a new connection was just accepted for.
func testRestoreUnderNewTenure(t *testing.T, f *t36Fix) {
	t.Helper()
	serveTenure(t, f.e)
	restored, present, err := f.e.asm.createOrRestoreSession(f.e.sess.id, f.e.s.getOpts())
	if err != nil || !present || restored.gen != f.gen {
		t.Fatalf("restore the session: present=%v (%v)", present, err)
	}
	c := f.e.s.createInternalAccountClient()
	testAcceptRigConnection(t, f.e.asm, restored, c)
	f.e.sess, f.e.c = restored, c
	if !testVoidVerdict(restored, f.nonce) {
		t.Fatal("fixture: the restored session must carry the verdict")
	}
}

// testResumeReachingApply runs the resume walk and requires that it was ONE pass that applied. at,
// when set, replaces the walk's n-th authority read: 1 before the listing, 2 directly before apply.
func testResumeReachingApply(t *testing.T, f *t36Fix, at func(n int32, load mqttAuthorityLoad) mqttAuthorityLoad) {
	t.Helper()
	var reads atomic.Int32
	as := f.e.asm
	as.mu.Lock()
	as.testResumeAuthorityLoad = func(id string) mqttAuthorityLoad {
		n := reads.Add(1)
		load := as.jsa.loadOutboundAuthority(id, as.sessStreamEpoch)
		if at != nil {
			load = at(n, load)
		}
		return load
	}
	as.mu.Unlock()
	defer func() { as.mu.Lock(); as.testResumeAuthorityLoad = nil; as.mu.Unlock() }()
	f.e.sess.mu.Lock()
	walks := f.e.sess.inflightWalks
	f.e.sess.mu.Unlock()
	if _, err := f.e.sess.recoverInflightRegisters(f.e.c); err != nil {
		t.Fatalf("recoverInflightRegisters: %v", err)
	}
	f.e.sess.mu.Lock()
	walks = f.e.sess.inflightWalks - walks
	f.e.sess.mu.Unlock()
	if n := reads.Load(); n != 2 || walks != 1 {
		t.Fatalf("fixture: the resume must apply in one pass, got %d authority read(s) in %d walk(s)", n, walks)
	}
}

// TestAResumeRetiresAVerdictNoRegisterCanCarry: a broker's admission batch is on the wire when the
// session is taken over. The successor's resume finds no register and retires the verdict, and the
// batch, sent afterwards, is refused: nothing is left for the verdict to have called void.
//
// Mutation N11: the walk retires nothing -> the verdict stays on every later record.
func TestAResumeRetiresAVerdictNoRegisterCanCarry(t *testing.T) {
	f := newT36Fix(t, "void-absent-takeover")
	f.e.asm.mu.Lock()
	f.e.asm.testCustodyResolve = func(*mqttTransitionHandle, string) (mqttTransitionVerdict, bool) {
		return mqttTransitionUnresolved, true
	}
	f.e.asm.mu.Unlock()
	var held func() (uint64, error)
	hook := func(tr *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
		if tr.Attempt.Kind != mqttTransitionAdmitExchange {
			return send()
		}
		if held == nil {
			held = send
			testPurgeOf(f)
		}
		return 0, errors.New("test: the batch is still on the wire")
	}
	f.e.asm.jsa.testTransitionCommit.Store(&hook)
	t.Cleanup(func() { f.e.asm.jsa.testTransitionCommit.Store(nil) })
	if f.admit(t) || held == nil {
		t.Fatal("fixture: the admission must be cancelled with its batch out")
	}
	if !testVoidVerdict(f.e.sess, f.nonce) {
		t.Fatal("fixture: a batch that may land must keep its verdict")
	}
	if err := testSessSave(t, f.e.sess); err != nil {
		t.Fatalf("persist the session record: %v", err)
	}
	serveTenure(t, f.e)
	asm, peer, pc := f.e.peer(t, "node2", f.e.sess.id)
	old := f.e
	f.e = &testInflightEnv{s: old.s, asm: asm, sess: peer, c: pc}
	if !testVoidVerdict(peer, f.nonce) {
		t.Fatal("fixture: the successor must restore the verdict")
	}
	testResumeReachingApply(t, f, nil)
	if testVoidVerdict(peer, f.nonce) {
		t.Error("the verdict of a register no write can produce stayed")
	}
	testRequireNoDurableVerdict(t, f.e)
	if _, err := held(); err == nil {
		t.Fatal("the displaced broker's batch landed after the successor's accept")
	}
	if rec, _ := f.register(t); rec != nil {
		t.Fatalf("a refused batch left a register: %+v", rec)
	}
	testResumeReachingApply(t, f, nil)
	if testEntryStands(peer, f.pi) {
		t.Error("a later resume reserved the voided identifier")
	}
}

// TestAResumeKeepsAVerdictItCannotProveVoid: one row per condition of the proof, each the only one
// that fails. Every row first requires that the same session without the fault loses its verdict.
//
// Mutations, each failing its row: N2 the listing's last sequence is ignored;
// N4 the listed registers are ignored; N6 the reservation is ignored; N7 only a reservation whose
// lineage still stands counts; N8 the entries of either map are ignored; N9 another generation's
// ledger answers.
func TestAResumeKeepsAVerdictItCannotProveVoid(t *testing.T) {
	inSess := func(fn func(f *t36Fix, sess *mqttSession)) func(*testing.T, *t36Fix) {
		return func(_ *testing.T, f *t36Fix) {
			f.e.sess.mu.Lock()
			defer f.e.sess.mu.Unlock()
			fn(f, f.e.sess)
		}
	}
	for _, tc := range []struct {
		name  string
		fault func(*testing.T, *t36Fix)
		at    func(int32, mqttAuthorityLoad) mqttAuthorityLoad
	}{
		{name: "the listing does not reach the serving authority", at: func(_ int32, load mqttAuthorityLoad) mqttAuthorityLoad {
			load.seq = math.MaxUint64
			return load
		}},
		{name: "a register of another delivery stands", fault: func(t *testing.T, f *t36Fix) {
			f.e.shared = nil // read again: the fixture's acquisition is a former tenure's
			f.e.sess.mu.Lock()
			f.e.sess.sharedTenure = mqttSharedTenure{Seq: 2, ID: f.e.sess.boundEnt.Tenure}
			f.e.sess.mu.Unlock()
			f.e.track(t, f.dur, f.e.publishSource(t, f.dur), 1)
			f.e.forgetInMemory()
		}},
		{name: "a reservation", fault: inSess(func(f *t36Fix, sess *mqttSession) {
			sess.custody.openAdmission(f.gen, f.nonce, f.pi)
		})},
		{name: "a reservation whose lineage ended", fault: inSess(func(f *t36Fix, sess *mqttSession) {
			sess.custody.openAdmission(f.gen, f.nonce, f.pi)
			sess.custody.heldAdmissions[f.nonce].lineageEnded = true
		})},
		{name: "a PUBLISH entry", fault: inSess(func(f *t36Fix, sess *mqttSession) {
			sess.pendingPublish = map[uint16]*mqttPending{f.pi: mqttNewCancelledHold(f.nonce)}
		})},
		{name: "a PUBREL entry", fault: inSess(func(f *t36Fix, sess *mqttSession) {
			sess.pendingPubRel = map[uint16]*mqttPending{f.pi: mqttNewPubRelSuccessor(nil, mqttNewCancelledHold(f.nonce))}
		})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			control := testVerdictWithoutAProof(t, "void-absent-control", false)
			testResumeReachingApply(t, control, nil)
			if testVoidVerdict(control.e.sess, control.nonce) {
				t.Fatal("control: a verdict nothing stands in the way of must go")
			}
			f := testVerdictWithoutAProof(t, "void-absent-kept", false)
			if tc.fault != nil {
				tc.fault(t, f)
			}
			testResumeReachingApply(t, f, tc.at)
			if !testVoidVerdict(f.e.sess, f.nonce) {
				t.Error("the verdict went without a proof that its register cannot land")
			}
		})
	}
	t.Run("another generation's ledger", func(t *testing.T) {
		f := testVerdictWithoutAProof(t, "void-absent-ledger", false)
		f.e.sess.mu.Lock()
		defer f.e.sess.mu.Unlock()
		if len(f.e.sess.quietVerdictsLocked()) != 1 {
			t.Fatal("control: the verdict must read quiet under its own ledger")
		}
		f.e.sess.custody = newMQTTCustodyLedger("another")
		if q := f.e.sess.quietVerdictsLocked(); len(q) != 0 {
			t.Errorf("a ledger that cannot answer read as quiet: %v", q)
		}
	})
}

// TestAnEarlierTenuresLandedRegisterKeepsItsVerdictUntilItsDeleteIsConfirmed: the admission landed
// before the crash and was never sent. The walk sees its register, so the verdict goes only with the
// confirmed delete.
//
// Mutation N4: the listed registers are ignored -> the verdict goes although its register stands.
func TestAnEarlierTenuresLandedRegisterKeepsItsVerdictUntilItsDeleteIsConfirmed(t *testing.T) {
	f := testVerdictWithoutAProof(t, "void-landed-before", true)
	rec, smsg := f.register(t)
	mk := f.e.asm.loadInflightMarker(mqttMarkerCallerResume, f.subject).observe(mqttMarkerReloaded, f.nonce)
	if rec == nil || rec.ActionToken != _EMPTY_ || mk.outcome != mqttMarkerMatch {
		t.Fatalf("fixture: the register must be proven unsent: %+v, marker %+v", rec, mk)
	}
	f.e.asm.mu.Lock()
	f.e.asm.testInflightDelete = func(uint64) error { return errors.New("test: the delete was not confirmed") }
	f.e.asm.mu.Unlock()
	testResumeReachingApply(t, f, nil)
	if cur, _ := f.register(t); cur == nil || cur.Nonce != f.nonce {
		t.Fatalf("fixture: the register at %d must stand, got %+v", smsg.Sequence, cur)
	}
	if !testVoidVerdict(f.e.sess, f.nonce) {
		t.Error("the verdict of a standing register went without its confirmed delete")
	}
	if testEntryStands(f.e.sess, f.pi) {
		t.Error("a voided register was restored")
	}
	f.e.asm.mu.Lock()
	f.e.asm.testInflightDelete = nil
	f.e.asm.mu.Unlock()
	testRestoreUnderNewTenure(t, f)
	if _, err := f.e.sess.recoverInflightRegisters(f.e.c); err != nil {
		t.Fatalf("recoverInflightRegisters: %v", err)
	}
	if cur, _ := f.register(t); cur != nil || testVoidVerdict(f.e.sess, f.nonce) {
		t.Errorf("the confirmed delete must take the register and its verdict: %+v, verdict %v", cur,
			testVoidVerdict(f.e.sess, f.nonce))
	}
}

// TestAResumeKeepsTheVerdictOfARegisterReadStale: the listing is fresh and names the register that
// carries the verdict's nonce, but its body is read from a responder that still holds the
// identifier's previous occupant, another allocation's pending cancellation fence. The register the
// walk did not read keeps its verdict.
//
// Mutation N4: the listed registers are ignored -> the verdict goes although its register stands.
func TestAResumeKeepsTheVerdictOfARegisterReadStale(t *testing.T) {
	f := testVerdictWithoutAProof(t, "void-stale-body", true)
	rec, smsg := f.register(t)
	if rec == nil || rec.Nonce != f.nonce {
		t.Fatalf("fixture: the verdict's register must stand, got %+v", rec)
	}
	nonce := mqttNewInflightNonce()
	previous := &mqttInflightRecord{State: mqttInflightPublish, PI: f.pi, Dur: f.dur, Seq: f.sseq, QoS: 1,
		Nonce: nonce, Lin: nonce, Cancelled: true, CancelOrigin: mqttCancelOriginPendingCreate}
	if !mqttValidPendingFence(f.subject, previous) {
		t.Fatal("fixture: the previous occupant must be a legal pending fence")
	}
	body, err := json.Marshal(previous)
	if err != nil {
		t.Fatal(err)
	}
	as := f.e.asm
	as.mu.Lock()
	as.testInflightLoadMulti = func(subjects []string) ([]*JSApiMsgGetResponse, error) {
		resps, err := as.jsa.loadLastMsgForMulti(mqttSessStreamName, subjects)
		for i, subject := range subjects {
			if err == nil && subject == f.subject {
				resps[i] = &JSApiMsgGetResponse{Message: &StoredMsg{Subject: subject, Sequence: smsg.Sequence - 1, Data: body}}
			}
		}
		return resps, err
	}
	// The previous occupant's sequence holds nothing of this identifier any more.
	as.testInflightDelete = func(uint64) error { return nil }
	as.mu.Unlock()
	testResumeReachingApply(t, f, nil)
	if cur, _ := f.register(t); cur == nil || cur.Nonce != f.nonce {
		t.Fatalf("fixture: the current register must stand, got %+v", cur)
	}
	if !testVoidVerdict(f.e.sess, f.nonce) {
		t.Error("the verdict of a standing register went on a stale read of its subject")
	}
}

// TestAResumeWhoseListingFailedRetiresNoVerdict: a walk that ends before its apply, withholding the
// identifier space or refusing the resume, proved nothing.
func TestAResumeWhoseListingFailedRetiresNoVerdict(t *testing.T) {
	f := testVerdictWithoutAProof(t, "void-absent-withheld", false)
	f.e.asm.mu.Lock()
	f.e.asm.testInflightEnumerate = func(string) (map[string]uint64, error) {
		return nil, errors.New("test: the registers could not be listed")
	}
	f.e.asm.mu.Unlock()
	_, _ = f.e.sess.recoverInflightRegisters(f.e.c)
	f.e.sess.mu.Lock()
	walks, applied := f.e.sess.inflightWalks, f.e.sess.inflightApplyCompletedWalk
	f.e.sess.mu.Unlock()
	if walks == 0 || applied == walks {
		t.Fatalf("fixture: the walk must run and not apply: walk %d, applied %d", walks, applied)
	}
	if !testVoidVerdict(f.e.sess, f.nonce) {
		t.Error("a resume that listed nothing it could read retired a verdict")
	}
	f.e.asm.mu.Lock()
	f.e.asm.testInflightEnumerate = nil
	f.e.asm.mu.Unlock()
	testResumeReachingApply(t, f, nil)
	if testVoidVerdict(f.e.sess, f.nonce) {
		t.Error("a complete resume kept the verdict")
	}
}

// TestALadderThatFinishesDuringTheWalkKeepsItsVerdict: the reservation stands when the walk starts,
// and between the walk's listings and its apply the ladder lands its register and returns. At apply
// nothing is held any more, but the listing named no register.
//
// Mutation N3: what is held is asked at apply -> the verdict of a standing register goes.
func TestALadderThatFinishesDuringTheWalkKeepsItsVerdict(t *testing.T) {
	f := newT36Fix(t, "void-ladder-in-walk")
	f.e.sess.mu.Lock()
	testOpenAdmissionLocked(t, f.e.sess, f.pi)
	f.e.sess.mu.Unlock()
	testPurgeOf(f)
	if err := testSessSave(t, f.e.sess); err != nil { // the save that carries the verdict
		t.Fatalf("persist the session record: %v", err)
	}
	testResumeReachingApply(t, f, func(n int32, load mqttAuthorityLoad) mqttAuthorityLoad {
		if n == 2 {
			f.e.landAdmission(t, f.pi, f.qos, f.dur, f.sseq, f.nonce)
			testAdmissionLandedAndReturned(f.e, f.nonce)
			// The ladder settles its cancelled hold, which the landed verdict lets go.
			f.e.sess.mu.Lock()
			f.e.sess.pendingPublish[f.pi].regPending = false
			f.e.sess.parkSettledVoidReservationLocked(f.nonce, f.pi)
			f.e.sess.releaseSettledVoidReservationsLocked()
			f.e.sess.mu.Unlock()
			if testCustodyHasAdmission(f.e.sess, f.nonce) || testEntryStands(f.e.sess, f.pi) {
				t.Error("fixture: nothing may be held at apply")
			}
		}
		return load
	})
	if cur, _ := f.register(t); cur == nil || cur.Nonce != f.nonce {
		t.Fatalf("fixture: the ladder's register must stand, got %+v", cur)
	}
	if !testVoidVerdict(f.e.sess, f.nonce) {
		t.Fatal("the verdict of a register that landed during the walk was retired as absent")
	}
	if _, err := f.e.sess.recoverInflightRegisters(f.e.c); err != nil {
		t.Fatalf("recoverInflightRegisters: %v", err)
	}
	testCustodyEventually(t, "the next resume to take the register and its verdict", func() bool {
		cur, _ := f.register(t)
		return cur == nil && !testVoidVerdict(f.e.sess, f.nonce)
	})
}

// TestAReconnectRetiresTheVerdictItInherits: the shape of
// TestMQTTInflightReconnectAcceptSaveCreditsInheritedVerdict with no register standing. A surviving
// close stages a verdict it cannot persist, and the next CONNECT's resume proves that no register can
// carry it: no record names it, its revision is credited, and no reservation stays parked on it.
//
// Mutation N11: the walk retires nothing -> the reconnect's record still names the verdict.
func TestAReconnectRetiresTheVerdictItInherits(t *testing.T) {
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	const clientID = "void-absent-reconnect"
	const pi = uint16(0xF01)
	info := &mqttV5ConnInfo{clientID: clientID, props: mqttV5ConnPropsSessionExpiry(3600)}
	sub, subr := testMQTTConnectV5(t, info, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, subr)
	testMQTTSubV5(t, sub, subr, 1, []mqttV5SubFilter{{topic: "$share/g/foo", opts: 1}})
	asm := testMQTTGetAccountSessionManager(t, s, clientID)
	asm.mu.RLock()
	sess := asm.sessions[clientID]
	asm.mu.RUnlock()

	// A proven-unsent group delivery whose register is gone from the stream.
	nonce := mqttNewInflightNonce()
	sess.mu.Lock()
	dur := _EMPTY_
	for _, cc := range sess.cons {
		dur = cc.Durable
	}
	sess.pendingPublish = map[uint16]*mqttPending{pi: {jsDur: dur, sseq: 0xF0100, jsAckSubject: "ack.unsent",
		regNonce: nonce, regSeq: 4241, markerSeq: 4242}}
	sess.cpending = map[string]map[uint64]uint16{dur: {0xF0100: pi}}
	sess.mu.Unlock()
	if dur == _EMPTY_ {
		t.Fatal("fixture: the group subscription must have a consumer")
	}
	asm.mu.Lock()
	asm.testInflightDelete = func(uint64) error { return errors.New("test: register delete unavailable") }
	asm.testInflightStore = func(string, uint64, *mqttInflightRecord) (uint64, error) {
		return 0, errors.New("test: register store unavailable")
	}
	asm.testInflightLoad = func(string) (*mqttInflightRecord, *StoredMsg, error) {
		return nil, nil, errors.New("test: register store unavailable")
	}
	asm.mu.Unlock()
	restoreSave := setMQTTTestSessSaveHook(func(cur *mqttSession) error {
		if cur != sess {
			return nil
		}
		cur.mu.Lock()
		defer cur.mu.Unlock()
		if cur.c == nil {
			return errors.New("test: the session store is unavailable while unbound")
		}
		return nil
	})
	defer restoreSave()
	sub.Close()
	testCustodyEventually(t, "the close to stage a verdict it cannot save", func() bool {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		_, held := sess.voidedRegNonces[nonce]
		return sess.c == nil && held && sess.voidedRegsRev > sess.voidedRegsSavedRev
	})
	asm.mu.Lock()
	asm.testInflightDelete, asm.testInflightStore, asm.testInflightLoad = nil, nil, nil
	asm.mu.Unlock()

	sub2, sub2r := testMQTTConnectV5(t, info, o.MQTT.Host, o.MQTT.Port)
	defer sub2.Close()
	testMQTTReadConnAckV5(t, sub2r)
	asm.mu.RLock()
	cur := asm.sessions[clientID]
	asm.mu.RUnlock()
	testCustodyEventually(t, "the reconnect to retire the verdict, credit its revision and park nothing", func() bool {
		cur.mu.Lock()
		defer cur.mu.Unlock()
		return len(cur.voidedRegNonces) == 0 && cur.voidedRegsSavedRev >= cur.voidedRegsRev &&
			len(cur.settledVoidReservations) == 0
	})
	ps, _, err := asm.loadFenceSession(cur.idHash)
	if err != nil || ps == nil || len(ps.VoidedRegs) != 0 {
		t.Fatalf("the reconnect's record must name no verdict: %+v (%v)", ps, err)
	}
}
