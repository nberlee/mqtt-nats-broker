package mqtt

import (
	"errors"
	"testing"

	"github.com/nats-io/nuid"
)

// testCensusSlot builds each supported slot shape from one exchange identity. Keeping
// this fixture here makes the census tests vary the phase without quietly varying the
// nonce or custody at the same time. A slot in a PUBLISH phase names a source, at QoS 1; one past
// PUBREC stores its own message and names its canonical PUBREL.
func testCensusSlot(state mqttInflightState) (*mqttInflightRecord, string) {
	idHash, gen := getHash("census-client"), mqttNewSessGen()
	rec := freshRegisterLineage(&mqttInflightRecord{
		State: state, PI: 7, QoS: 1, Nonce: mqttNewInflightNonce(),
	})
	// Custody is mandatory in every phase and at every QoS now (C-III clause 1), so it
	// is set unconditionally rather than only past PUBREC.
	rec.Claim, rec.ClaimSeq = mqttNewInflightNonce(), 3
	if mqttInflightPastPubRec(state) {
		rec.QoS, rec.Payload, rec.Digest = 2, mqttNewInflightNonce(), "digest"
		rec.RelSubj, rec.RelID = mqttRetainedRelSubject(idHash, gen, rec.Lin), mqttNewInflightNonce()
	} else {
		rec.Dur, rec.Seq = "SRC", 41
	}
	if state == mqttInflightPubRelReady {
		// A token is legal in every phase now, so the fixture picks one phase to carry
		// an action rather than deriving it from the phase. pubrel_ready is the one a
		// PUBREL transmission actually holds.
		rec.ActionToken = mqttNewInflightNonce()
		rec.ActionClaim, rec.ActionClaimSeq = rec.Claim, rec.ClaimSeq
	}
	return rec, mqttInflightSubject(idHash, gen, rec.PI)
}

func testCensusSessionForSlot(t *testing.T, rec *mqttInflightRecord, subject string, seq uint64) (*mqttSession, *[]uint64) {
	t.Helper()
	as := &mqttAccountSessionManager{}
	deleted := testPlantInflight(t, as, map[string]testInflightOccupant{
		subject: {rec: rec, seq: seq},
	}, nil)
	name, err := mqttParseInflightSubject(subject)
	if err != nil {
		t.Fatalf("parse fixture subject: %v", err)
	}
	sess := &mqttSession{
		asm: as, idHash: name.idHash, gen: name.gen,
		voidedRegNonces: make(map[string]uint64),
	}
	return sess, deleted
}

// C20a/C20b: the generic reaper rejects a legal exchange in the wrong phase, while a
// permitted deletion targets the sequence returned by the subject read.
func TestMQTTGatedReapRefusesAnUnpermittedTransition(t *testing.T) {
	t.Parallel()
	rec, subject := testCensusSlot(mqttInflightPubRelReady)
	sess, deleted := testCensusSessionForSlot(t, rec, subject, 91)
	ref := mqttSlotRefFromRecord(subject, 91, rec)
	if sess.reapRegisterWithVerdictGated(91, false, ref, mqttSlotDeleteComplete, mqttTestLicence(sess, nil)) {
		t.Fatal("source completion must not reap a slot that is already past PUBREC")
	}
	if len(*deleted) != 0 {
		t.Fatalf("the refused reap issued deletes %v", *deleted)
	}
}

func TestMQTTGatedReapDeletesOnlyThePermittedSequence(t *testing.T) {
	t.Parallel()
	rec, subject := testCensusSlot(mqttInflightPublish)
	sess, deleted := testCensusSessionForSlot(t, rec, subject, 91)
	// THE SLOT'S OWN UNSENT MARKER, which is what licenses a complete-delete at all
	// (C-IV arm 4). It is supplied so the assertion below measures the SEQUENCE
	// discrimination it exists for rather than an absent release authority.
	testPlantUnsentMarkers(sess.asm, map[string]string{subject: rec.Nonce})
	ref := mqttSlotRefFromRecord(subject, 91, rec)
	// The legacy remembered sequence is deliberately different. The loaded subject
	// sequence is both the freshness observation and the deletion target.
	if !sess.reapRegisterWithVerdictGated(999, false, ref, mqttSlotDeleteComplete, mqttTestLicence(sess, nil)) {
		t.Fatal("a matching PUBLISH-phase completion must be reapable")
	}
	if len(*deleted) != 1 || (*deleted)[0] != 91 {
		t.Fatalf("deletes = %v, want only the subject's current sequence 91", *deleted)
	}
}

// C21a/C21b: the pending-entry helper has no fallback when its captured slot reference
// is absent, and delegates with that snapshot when it is present.
func TestMQTTDeleteInflightRegisterForFailsClosedWithNoCapturedSlot(t *testing.T) {
	t.Parallel()
	rec, subject := testCensusSlot(mqttInflightPublish)
	sess, deleted := testCensusSessionForSlot(t, rec, subject, 91)
	sess.deleteInflightRegisterFor(&mqttPending{regSeq: 91, regNonce: rec.Nonce}, mqttSlotDeleteComplete, mqttTestLicence(sess, nil))
	if len(*deleted) != 0 {
		t.Fatalf("an entry with no captured slot issued deletes %v", *deleted)
	}
}

func TestMQTTDeleteInflightRegisterForCarriesItsEntrysReference(t *testing.T) {
	t.Parallel()
	rec, subject := testCensusSlot(mqttInflightPublish)
	sess, deleted := testCensusSessionForSlot(t, rec, subject, 91)
	// The captured slot's own marker: this test is about REFERENCE PROPAGATION — the
	// entry's snapshot beating its stale remembered sequence — and not about an
	// acknowledged exchange, so the exchange it describes never transmitted.
	testPlantUnsentMarkers(sess.asm, map[string]string{subject: rec.Nonce})
	ref := mqttSlotRefFromRecord(subject, 91, rec)
	sess.deleteInflightRegisterFor(&mqttPending{
		regSeq: 999, regNonce: rec.Nonce, slot: *ref,
	}, mqttSlotDeleteComplete, mqttTestLicence(sess, nil))
	if len(*deleted) != 1 || (*deleted)[0] != 91 {
		t.Fatalf("deletes = %v, want the captured slot's current sequence 91", *deleted)
	}
}

// The PUBREC handoff owns the identifier for the whole exchange even if its canonical
// record readback fails and leaves the slot temporarily in PUBLISH for recovery route B.
// This is the release decision shared by every source-disposition arm in the real
// acknowledgement handler; changing the successful-PUBREC row back to true recreates
// a stranding delete found during the final review.
func TestMQTTPublishAcknowledgementReleaseKeepsSuccessfulPubRecSlot(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                             string
		isPubRec, failed, deferred, want bool
	}{
		{name: "PUBACK releases", want: true},
		{name: "rejected PUBREC releases", isPubRec: true, failed: true, want: true},
		{name: "successful PUBREC keeps route-B owner", isPubRec: true},
		{name: "deferred PUBACK leaves release to send settlement", deferred: true},
		{name: "deferred rejected PUBREC leaves release to send settlement", isPubRec: true, failed: true, deferred: true},
		{name: "deferred successful PUBREC keeps owner", isPubRec: true, deferred: true},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := mqttPublishAckMayReleaseSlot(tc.isPubRec, tc.failed, tc.deferred); got != tc.want {
				t.Fatalf("release = %v, want %v", got, tc.want)
			}
		})
	}
}

// A consumer purge drops the suppression of the sources it was offered, and no register with it: the
// exchange that retired a source owns its identifier.
func TestConsumerPurgeOfARetiredSourceDeletesNoRegister(t *testing.T) {
	t.Parallel()
	const (
		dur  = "SRC"
		sseq = uint64(41)
		pi   = uint16(7)
	)
	key := mqttDeferredKey{jsDur: dur, sseq: sseq}
	sess := &mqttSession{
		srcAckOwed: map[mqttDeferredKey]*mqttRetiredSource{
			key: {pi: pi, nonce: mqttNewInflightNonce()},
		},
	}

	regs, _ := sess.purgeConsumerPendingLocked(dur, mqttTestLicenceLocked(sess, nil))
	if _, present := sess.srcAckOwed[key]; present {
		t.Fatal("consumer purge kept source suppression after its consumer was removed")
	}
	if len(regs) != 0 {
		t.Fatalf("consumer purge queued a retired source's owner slot for deletion: %+v", regs)
	}
}

// A consumer teardown deletes a register in its publish phase only: neither one past PUBREC nor one whose
// acknowledgement was recorded, the later phase a register that names a source reaches.
func TestConsumerTeardownCannotDeleteALaterPhaseSlot(t *testing.T) {
	t.Parallel()
	for _, state := range []mqttInflightState{mqttInflightPubRelReady, mqttInflightPublishTerminal} {
		t.Run(string(state), func(t *testing.T) {
			t.Parallel()
			rec, subject := testCensusSlot(state)
			sess, deleted := testCensusSessionForSlot(t, rec, subject, 91)
			sess.voidedRegNonces = make(map[string]uint64)

			unproven := sess.voidRegistersOnStream(&client{}, []mqttVoidedReg{{
				seq: 91, nonce: rec.Nonce, pi: rec.PI, dur: rec.Dur, sseq: rec.Seq,
			}}, mqttTestLicence(sess, nil))
			if !unproven {
				t.Fatalf("a teardown refused by the %s phase gate was reported fully removed", state)
			}
			if len(*deleted) != 0 {
				t.Fatalf("consumer teardown deleted a %s owner slot: %v", state, *deleted)
			}
		})
	}
}

func TestConsumerTeardownTombstonesSameExchangeRewrite(t *testing.T) {
	t.Parallel()
	idHash, gen := getHash("teardown-rewrite"), mqttNewSessGen()
	const pi = uint16(7)
	subject := mqttInflightSubject(idHash, gen, pi)
	current := mqttInflightRecord{
		State: mqttInflightPublish, PI: pi, Dur: "SRC", Seq: 41, QoS: 1,
		Nonce: mqttNewInflightNonce(),
	}
	currentSeq := uint64(91)
	deletes, stores := 0, 0
	as := &mqttAccountSessionManager{}
	as.testInflightLoad = func(got string) (*mqttInflightRecord, *StoredMsg, error) {
		if got != subject {
			t.Fatalf("load subject = %q, want %q", got, subject)
		}
		copy := current
		return &copy, &StoredMsg{Subject: subject, Sequence: currentSeq}, nil
	}
	as.testInflightDelete = func(uint64) error {
		deletes++
		return nil
	}
	as.testInflightStore = func(got string, expect uint64, next *mqttInflightRecord) (uint64, error) {
		if got != subject || expect != currentSeq {
			t.Fatalf("cancellation CAS = %q/%d, want %q/%d", got, expect, subject, currentSeq)
		}
		stores++
		current = *next
		currentSeq++
		return currentSeq, nil
	}
	sess := &mqttSession{
		asm: as, idHash: idHash, gen: gen,
		voidedRegNonces: map[string]uint64{current.Nonce: 1},
	}
	unproven := sess.voidRegistersOnStream(nil, []mqttVoidedReg{{
		seq: 71, nonce: current.Nonce, pi: pi, dur: current.Dur, sseq: current.Seq,
	}}, mqttTestLicence(sess, nil))
	if unproven || deletes != 0 || stores != 1 || !current.Cancelled {
		t.Fatalf("rewrite teardown: unproven=%v deletes=%d stores=%d current=%+v",
			unproven, deletes, stores, current)
	}
}

func TestPendingCancellationCannotRewritePastPubRecSlot(t *testing.T) {
	t.Parallel()
	rec, subject := testCensusSlot(mqttInflightPubRelReady)
	current := *rec
	stores := 0
	as := &mqttAccountSessionManager{}
	as.testInflightLoad = func(got string) (*mqttInflightRecord, *StoredMsg, error) {
		if got != subject {
			t.Fatalf("load subject = %q, want %q", got, subject)
		}
		copy := current
		return &copy, &StoredMsg{Subject: subject, Sequence: 91}, nil
	}
	as.testInflightStore = func(got string, expect uint64, next *mqttInflightRecord) (uint64, error) {
		stores++
		if got != subject || expect != 0 {
			t.Fatalf("initial create-only CAS = %q/%d, want %q/0", got, expect, subject)
		}
		return 0, errors.New("test: slot already exists")
	}
	name, err := mqttParseInflightSubject(subject)
	if err != nil {
		t.Fatalf("parse fixture subject: %v", err)
	}
	sess := &mqttSession{
		asm: as, idHash: name.idHash, gen: name.gen,
		regClaim: mqttNewInflightNonce(),
	}
	err = sess.markInflightRegisterCancelledPending(nil, mqttRegCancellation{
		pi: rec.PI, nonce: rec.Nonce, durable: "SRC", sseq: 41,
	}, mqttTestLicence(sess, nil))
	if err == nil {
		t.Fatal("pending cancellation rewrote a slot after it crossed PUBREC")
	}
	if stores != 1 || current.Cancelled {
		t.Fatalf("past-PUBREC cancellation stores=%d current=%+v", stores, current)
	}
}

func TestPubCompRefusesSlotBackedEntryWithoutCapturedSlot(t *testing.T) {
	t.Parallel()
	const pi = uint16(7)
	ack := &mqttPending{
		jsDur: "PUBREL", sseq: 41, jsAckSubject: "reply",
		regSeq: 91, regNonce: mqttNewInflightNonce(),
	}
	sess := &mqttSession{pendingPubRel: map[uint16]*mqttPending{pi: ack}}
	c := &client{mqtt: &mqtt{sess: sess}}
	sess.c = c

	c.mqttProcessPubComp(pi)
	sess.mu.Lock()
	got := sess.pendingPubRel[pi]
	sess.mu.Unlock()
	if got != ack {
		t.Fatalf("PUBCOMP removed a source-backed entry with no captured slot: got=%+v", got)
	}
}

// C22b: an enumerated register whose batched read fails is still a potentially held
// identifier. The read edge must run, and its indeterminate result must close the
// allocator rather than be interpreted as an absent slot.
func TestMQTTInflightRecoveryBatchReadFailureReservesTheIdentifierSpace(t *testing.T) {
	t.Parallel()
	idHash, gen := getHash("census-batch-read"), mqttNewSessGen()
	subject := mqttInflightSubject(idHash, gen, 7)
	loadCalled := false
	as := &mqttAccountSessionManager{}
	as.testInflightEnumerate = func(string) (map[string]uint64, error) {
		return map[string]uint64{subject: 1}, nil
	}
	as.testInflightLoadMulti = func(subjects []string) ([]*JSApiMsgGetResponse, error) {
		loadCalled = true
		if len(subjects) != 1 || subjects[0] != subject {
			t.Fatalf("batch subjects = %v, want [%s]", subjects, subject)
		}
		return nil, errors.New("injected batch-read failure")
	}
	sess := &mqttSession{
		asm: as, id: "census-batch-read", idHash: idHash, gen: gen,
	}
	if _, err := sess.recoverInflightRegisters(testHookAcceptedClient(sess.asm, sess)); err != nil {
		t.Fatalf("a failed batch read withholds allocation; it must not reject recovery: %v", err)
	}
	if !loadCalled {
		t.Fatal("recovery bypassed the protected batched-read edge")
	}
	if !sess.piSpaceIncomplete {
		t.Fatal("a failed batch read was treated as an empty identifier space")
	}
}

// C39a/C39b: identity release leaves a slot past its publish phase to its owner and never sends either
// the first or a rewritten sequence through the PUBLISH-completion delete. A slot past PUBREC names no
// source, so a release by source meets it as another exchange's and finds its own register gone; a slot
// whose acknowledgement was recorded is the source's own, and its terminal continuation releases it.
func TestMQTTIdentityReleaseInitialEdgeIsGated(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		state mqttInflightState
		want  mqttInflightIdentityOutcome
	}{
		{mqttInflightPubRelReady, mqttInflightAlreadyGone},
		{mqttInflightPublishTerminal, mqttInflightReleased},
	} {
		t.Run(string(tc.state), func(t *testing.T) {
			t.Parallel()
			rec, subject := testCensusSlot(tc.state)
			sess, deleted := testCensusSessionForSlot(t, rec, subject, 91)
			if got := sess.asm.releaseInflightRegisterByIdentity(nil, sess, subject, "SRC", 41); got != tc.want {
				t.Fatalf("handoff outcome over a %s slot = %v, want %v", tc.state, got, tc.want)
			}
			if len(*deleted) != 0 {
				t.Fatalf("identity release deleted a %s slot: %v", tc.state, *deleted)
			}
		})
	}
}

func TestMQTTIdentityReleaseRewrittenEdgeIsGated(t *testing.T) {
	t.Parallel()
	rec, subject := testCensusSlot(mqttInflightPublish)
	ended := *rec
	ended.State = mqttInflightPublishTerminal
	ended.Claim, ended.ClaimSeq = mqttNewInflightNonce(), 3
	as := &mqttAccountSessionManager{}
	reads := 0
	var deleted []uint64
	as.testInflightLoad = func(string) (*mqttInflightRecord, *StoredMsg, error) {
		reads++
		if reads == 1 {
			return rec, &StoredMsg{Sequence: 91, Subject: subject}, nil
		}
		return &ended, &StoredMsg{Sequence: 92, Subject: subject}, nil
	}
	as.testInflightDelete = func(seq uint64) error {
		deleted = append(deleted, seq)
		return nil
	}
	// The initial PUBLISH observation's own marker, so the release is licensed to delete
	// 91 and the test actually REACHES its rewrite. The rewritten occupant shares this
	// allocation's nonce, so it is covered by the same marker, which is deliberate: its
	// protection must come from the PHASE GATE and from nothing else.
	testPlantUnsentMarkers(as, map[string]string{subject: rec.Nonce})
	sess := &mqttSession{asm: as, voidedRegNonces: make(map[string]uint64)}
	if got := as.releaseInflightRegisterByIdentity(nil, sess, subject, rec.Dur, rec.Seq); got != mqttInflightReleased {
		t.Fatalf("rewritten later-phase handoff outcome = %v, want Released", got)
	}
	if len(deleted) != 1 || deleted[0] != 91 {
		t.Fatalf("deletes = %v, want only the original PUBLISH sequence 91", deleted)
	}
}

// testRecoveryReapSeesLaterPhase recovers a shared QoS 1 delivery whose register the scan reads in
// publish and the reap's own read finds acknowledged: the drop is refused.
func testRecoveryReapSeesLaterPhase(t *testing.T, cancelled bool) {
	t.Helper()
	e := testNewInflightEnv(t, "census-recovery-"+nuid.Next())
	dur := e.sharedDur(t)
	const sseq = uint64(41)
	pi := e.track(t, dur, sseq, 1)
	e.sess.mu.Lock()
	ack := e.sess.pendingPublish[pi]
	if cancelled {
		e.sess.voidRegNonceLocked(ack.regNonce)
	}
	e.sess.mu.Unlock()
	e.forgetInMemory()

	e.asm.mu.Lock()
	e.asm.testInflightSourceState = func(*mqttInflightRecord) mqttInflightSourceState {
		return mqttInflightSourceComplete
	}
	e.asm.testInflightLoad = func(subject string) (*mqttInflightRecord, *StoredMsg, error) {
		rec, smsg, err := e.asm.jsa.loadInflightRecord(subject)
		if rec != nil {
			copy := *rec
			copy.State = mqttInflightPublishTerminal
			copy.Claim, copy.ClaimSeq = mqttNewInflightNonce(), 3
			rec = &copy
		}
		return rec, smsg, err
	}
	e.asm.mu.Unlock()
	if _, err := e.sess.recoverInflightRegisters(e.c); err != nil {
		t.Fatalf("recoverInflightRegisters: %v", err)
	}
	e.asm.mu.Lock()
	e.asm.testInflightLoad = nil
	e.asm.testInflightSourceState = nil
	e.asm.mu.Unlock()
	if rec, _ := e.loadRegister(t, pi); rec == nil {
		t.Fatal("a PUBLISH-side recovery drop deleted a slot that had left the publish phase")
	}
}

func TestMQTTRecoveryDropIsGated(t *testing.T) {
	t.Parallel()
	testRecoveryReapSeesLaterPhase(t, false)
}

func TestMQTTRecoveryDropByNonceIsGated(t *testing.T) {
	t.Parallel()
	testRecoveryReapSeesLaterPhase(t, true)
}
