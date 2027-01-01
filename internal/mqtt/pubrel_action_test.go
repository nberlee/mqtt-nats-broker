// The acceptance conditions for issue #94 and issue #95, over a stored QoS 2 exchange: each test drives
// the production route and asserts the behaviour the findings name, with a route oracle so that a
// handler that returned early cannot satisfy it by doing nothing.

package mqtt

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
)

func TestUnreadableActionSlotNeverRetiresItsOnlyHolder(t *testing.T) {
	t.Parallel()
	idHash, gen := getHash("unreadable-action"), mqttNewSessGen()
	const pi = uint16(7)
	subject := mqttInflightSubject(idHash, gen, pi)
	name, err := mqttParseInflightSubject(subject)
	if err != nil {
		t.Fatalf("parse fixture subject: %v", err)
	}
	newFixture := func(state mqttSendActionState) (*mqttSession, *mqttSendAction) {
		as := &mqttAccountSessionManager{}
		as.testInflightLoad = func(got string) (*mqttInflightRecord, *StoredMsg, error) {
			if got != subject {
				t.Fatalf("load subject = %q, want %q", got, subject)
			}
			return nil, &StoredMsg{Subject: subject, Sequence: 91}, nil
		}
		act := &mqttSendAction{
			token: mqttNewInflightNonce(), state: state,
			slot: mqttInflightSlotRef{
				name: *name, seq: 71, nonce: mqttNewInflightNonce(),
				state: mqttInflightPubRelReady, actionLive: true, dur: "SRC", sseq: 41,
			},
		}
		sess := &mqttSession{
			asm: as, gen: gen,
			sendsInFlight: map[uint16]*mqttSendHold{pi: {action: act}},
		}
		return sess, act
	}

	t.Run("ambiguous acquisition", func(t *testing.T) {
		sess, act := newFixture(mqttSendActionTentative)
		sess.resolveUnacquiredAction(nil, act)
		if act.drained || sess.sendsInFlight[pi] == nil || sess.sendsInFlight[pi].action != act {
			t.Fatal("an unreadable post-CAS slot retired the tentative action holder")
		}
	})
	t.Run("durable drain", func(t *testing.T) {
		sess, act := newFixture(mqttSendActionAcquired)
		sess.startActionDrain(nil, act)
		if act.drained || sess.sendsInFlight[pi] == nil || sess.sendsInFlight[pi].action != act {
			t.Fatal("an unreadable active slot retired the acquired action holder")
		}
	})
}

func TestPubCompDoesNotTreatUnreadableSlotAsAbsent(t *testing.T) {
	t.Parallel()
	idHash, gen := getHash("unreadable-terminal"), mqttNewSessGen()
	const pi = uint16(7)
	subject := mqttInflightSubject(idHash, gen, pi)
	name, err := mqttParseInflightSubject(subject)
	if err != nil {
		t.Fatalf("parse fixture subject: %v", err)
	}
	as := &mqttAccountSessionManager{}
	as.testInflightLoad = func(got string) (*mqttInflightRecord, *StoredMsg, error) {
		if got != subject {
			t.Fatalf("load subject = %q, want %q", got, subject)
		}
		return nil, &StoredMsg{Subject: subject, Sequence: 91}, nil
	}
	sess := &mqttSession{asm: as, gen: gen}
	ref := mqttInflightSlotRef{
		name: *name, seq: 71, nonce: mqttNewInflightNonce(),
		state: mqttInflightPubRelReady, dur: "SRC", sseq: 41,
	}
	if sess.mqttTerminalizeOnPubComp(ref).outcome.completed() {
		t.Fatal("PUBCOMP reported an unreadable durable slot absent and releasable")
	}
}

func TestCurrentConnectionDebtResetPreservesTheDurableAction(t *testing.T) {
	const pi = uint16(8)
	current := &client{cid: 22}
	action := &mqttSendAction{token: "aaaaaaaaaaaaaaaaaaaaaa", state: mqttSendActionAcquired}
	sess := &mqttSession{
		c: current,
		sendsInFlight: map[uint16]*mqttSendHold{
			pi: {owner: 11, pubCompOwed: 1, action: action},
		},
	}
	token, ok := sess.beginPubRelSendLocked(current, pi)
	if !ok || token == _EMPTY_ {
		t.Fatal("the current connection must be able to replace a predecessor's inert debt")
	}
	hold := sess.sendsInFlight[pi]
	if hold == nil || hold.action != action {
		t.Fatalf("debt replacement dropped the non-connection-owned action: %+v", hold)
	}
	if hold.owner != current.cid || hold.pubCompOwed != 1 {
		t.Fatalf("replacement debt = owner %d count %d, want %d/1",
			hold.owner, hold.pubCompOwed, current.cid)
	}
}

// TestStalePubRelUnderAnotherExchangesIdentifierIsRefused is issue #94's acceptance: a PUBREL of an
// exchange that no longer owns its identifier reaches the wire under neither of its two names. One whose
// allocation is not the resident entry's is nobody's here, and one whose lineage the durable slot does
// not carry is refused by the slot, the one authoritative claimant.
//
// Each refusal leaves the slot unchanged and writes nothing; the exchange's OWN PUBREL then transmits on
// the same fixture, so the refusals are not a handler that refuses everything.
func TestStalePubRelUnderAnotherExchangesIdentifierIsRefused(t *testing.T) {
	const foreign = "yyyyyyyyyyyyyyyyyyyyyy"
	for _, tc := range []struct {
		name string
		emit func(t *testing.T, e *testInflightEnv, seed testRealPubRelSeed)
	}{
		{"an allocation the resident entry does not name", func(_ *testing.T, e *testInflightEnv, seed testRealPubRelSeed) {
			seed.nonce = foreign
			testEmitPubRel(e, seed)
		}},
		{"a lineage the slot does not carry", func(t *testing.T, e *testInflightEnv, seed testRealPubRelSeed) {
			e.sess.mu.Lock()
			resident := e.sess.pendingPubRel[seed.pi]
			if resident == nil || resident.ev.lin != seed.lin {
				e.sess.mu.Unlock()
				t.Fatalf("fixture: the PUBREC installed %+v, want this exchange's PUBREL entry", resident)
			}
			stale := *resident
			stale.ev.lin = foreign
			e.sess.pendingPubRel[seed.pi] = &stale
			e.sess.mu.Unlock()
			testEmitPubRel(e, seed)
			e.sess.mu.Lock()
			e.sess.pendingPubRel[seed.pi] = resident
			e.sess.mu.Unlock()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewInflightEnv(t, "f092-stale")
			testReadyForRealPubRelDelivery(t, e)
			seed := testSeedRealPubRelReady(t, e)
			before := testRealSlot(t, e, seed)
			if before == nil || before.Nonce == foreign || before.Lin == foreign {
				t.Fatalf("the fixture must seed a slot naming a DIFFERENT exchange: %+v", before)
			}

			writes := testCountPubRelWrites(t, e, func() { tc.emit(t, e, seed) })
			if writes != 0 {
				t.Errorf("a stale PUBREL naming exchange %q was transmitted under an identifier whose slot "+
					"names %q: %d write(s). That is issue #94 itself", foreign, before.Nonce, writes)
			}
			// The slot is untouched: no action was acquired and no phase moved.
			after := testRealSlot(t, e, seed)
			if after == nil {
				t.Fatal("the refusal must not delete the slot: the exchange it names is still live")
			}
			if after.State != mqttInflightPubRelReady || after.ActionToken != _EMPTY_ {
				t.Errorf("the refusal mutated the slot: state=%q action=%q", after.State, after.ActionToken)
			}

			writes = testCountPubRelWrites(t, e, func() { testEmitPubRel(e, seed) })
			if writes != 1 {
				t.Errorf("the exchange's OWN PUBREL was not transmitted (%d write(s)); the refusal above is "+
					"then not discriminating", writes)
			}
		})
	}
}

// TestPubRelBytesRequireAnAtomicallyAcquiredAction pins the invariant: NO PUBREL BYTES ARE TRANSMITTED
// WITHOUT FIRST ATOMICALLY ACQUIRING THE SLOT'S ACTION. While another holder's token stands on the slot
// nothing is written and that token stays; once it is drained the PUBREL goes out, and while its write
// is entered the slot carries exactly the token of the action that entered.
func TestPubRelBytesRequireAnAtomicallyAcquiredAction(t *testing.T) {
	e := testNewInflightEnv(t, "f092-direct")
	testReadyForRealPubRelDelivery(t, e)
	seed := testSeedRealPubRelReady(t, e)
	setToken := func(token string) {
		t.Helper()
		cur, smsg, err := e.asm.loadInflightRecord(seed.subject)
		if err != nil || cur == nil || smsg == nil {
			t.Fatalf("loading the slot: %+v (%v)", cur, err)
		}
		next := *cur
		next.ActionToken, next.ActionClaim, next.ActionClaimSeq = token, next.Claim, next.ClaimSeq
		if token == _EMPTY_ {
			next.ActionClaim, next.ActionClaimSeq = _EMPTY_, 0
		}
		if _, err := e.asm.jsa.storeInflightCAS(seed.subject, smsg.Sequence, &next); err != nil {
			t.Fatalf("installing token %q: %v", token, err)
		}
	}
	other := mqttNewInflightNonce()
	setToken(other)
	writes := testCountPubRelWrites(t, e, func() { testEmitPubRel(e, seed) })
	if writes != 0 {
		t.Fatalf("a PUBREL was transmitted %d time(s) under another holder's action", writes)
	}
	if after := testRealSlot(t, e, seed); after == nil || after.ActionToken != other {
		t.Fatalf("the refused emission touched the other holder's token: %+v", after)
	}

	setToken(_EMPTY_)
	var onSlot, held []string
	restore := testHookPubRelWrite(func(act *mqttSendAction) {
		held = append(held, act.token)
		if cur := testRealSlot(t, e, seed); cur != nil {
			onSlot = append(onSlot, cur.ActionToken)
		}
	})
	defer restore()
	testEmitPubRel(e, seed)
	if len(held) != 1 {
		t.Fatalf("the PUBREL of a ready slot with no action must transmit once, got %d write(s)", len(held))
	}
	if len(onSlot) != 1 || onSlot[0] == _EMPTY_ || onSlot[0] != held[0] {
		t.Fatalf("the write was entered under token %q while the slot carried %q", held, onSlot)
	}
	if after := testRealSlot(t, e, seed); after == nil || after.State != mqttInflightPubRelReady || after.ActionToken != _EMPTY_ {
		t.Fatalf("the slot must survive the transmission, drained: %+v", after)
	}
}

// TestActionAcquisitionDoesNotFollowACustodyRewrite closes the race between admission's read of a
// ready slot and the acquisition. A successor may take the exchange over after that read, by its
// acceptance alone or by a transmission it already drained; the predecessor must not follow the
// rewrite and bind a new action to custody it does not own. The register's own claim stamp decides
// nothing: the connection's accepted entitlement and the acquisition counter do.
func TestActionAcquisitionDoesNotFollowACustodyRewrite(t *testing.T) {
	for _, tc := range []struct {
		name    string
		rewrite func(t *testing.T, e *testInflightEnv, successor *mqttInflightRecord)
	}{
		{"accepted successor", func(t *testing.T, e *testInflightEnv, _ *mqttInflightRecord) {
			testSupersedeAcceptance(t, e)
		}},
		{"successor's drained transmission", func(_ *testing.T, _ *testInflightEnv, successor *mqttInflightRecord) {
			successor.Acq++
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewInflightEnv(t, "f092-action-custody-race")
			testReadyForRealPubRelDelivery(t, e)
			subject := testSeedRealPubRelReady(t, e).subject
			rec, smsg, err := e.asm.loadInflightRecord(subject)
			if err != nil || rec == nil || smsg == nil {
				t.Fatalf("loading ready slot: rec=%+v msg=%+v err=%v", rec, smsg, err)
			}
			stale := mqttSlotRefFromRecord(subject, smsg.Sequence, rec)
			if stale == nil {
				t.Fatal("the ready slot must yield a reference")
			}
			successor := *rec
			successor.Claim, successor.ClaimSeq = mqttNewInflightNonce(), 99
			tc.rewrite(t, e, &successor)
			if _, err := e.asm.jsa.storeInflightCAS(subject, smsg.Sequence, &successor); err != nil {
				t.Fatalf("installing the successor's custody: %v", err)
			}

			if act := e.sess.testAcquirePubRel(e.c, *stale); act != nil {
				t.Fatal("a stale custodian followed the successor's rewrite and acquired an action")
			}
			after, _, err := e.asm.loadInflightRecord(subject)
			if err != nil || after == nil {
				t.Fatalf("loading slot after refused acquisition: rec=%+v err=%v", after, err)
			}
			if after.Claim != successor.Claim || after.State != mqttInflightPubRelReady ||
				after.ActionToken != _EMPTY_ || after.Acq != successor.Acq {
				t.Fatalf("refused acquisition mutated successor custody: %+v", after)
			}
		})
	}
}

// TestActionDrainRequiresTheExactToken proves the token check is part of the CAS
// predicate. Letting a foreign holder reach a no-op mutator still rewrites the slot and
// moves the freshness fence under the real holder.
func TestActionDrainRequiresTheExactToken(t *testing.T) {
	e := testNewInflightEnv(t, "f092-action-drain-token")
	testReadyForRealPubRelDelivery(t, e)
	seed := testSeedRealPubRelReady(t, e)
	subject := seed.subject
	rec, smsg, err := e.asm.loadInflightRecord(subject)
	if err != nil || rec == nil || smsg == nil {
		t.Fatalf("loading ready slot: rec=%+v msg=%+v err=%v", rec, smsg, err)
	}
	ref := mqttSlotRefFromRecord(subject, smsg.Sequence, rec)
	if ref == nil {
		t.Fatal("the ready slot must yield a reference")
	}
	act := e.sess.testAcquirePubRel(e.c, *ref)
	if act == nil {
		t.Fatal("acquiring the fixture action")
	}
	before, beforeMsg, err := e.asm.loadInflightRecord(subject)
	if err != nil || before == nil || beforeMsg == nil {
		t.Fatalf("loading active slot: rec=%+v msg=%+v err=%v", before, beforeMsg, err)
	}
	foreign := act.slot
	foreign.actionToken = "yyyyyyyyyyyyyyyyyyyyyy"
	if _, ok := e.sess.casInflightSlot(e.c, foreign, mqttInflightPubRelReady,
		mqttSlotDrainAction, func(next *mqttInflightRecord) {
			next.ActionToken, next.ActionClaim, next.ActionClaimSeq = _EMPTY_, _EMPTY_, 0
		}); ok {
		t.Fatal("a foreign action token was allowed to rewrite the active slot")
	}
	after, afterMsg, err := e.asm.loadInflightRecord(subject)
	if err != nil || after == nil || afterMsg == nil {
		t.Fatalf("loading preserved active slot: rec=%+v msg=%+v err=%v", after, afterMsg, err)
	}
	if afterMsg.Sequence != beforeMsg.Sequence || after.ActionToken != act.token ||
		after.State != mqttInflightPubRelReady {
		t.Fatalf("foreign drain moved or changed the active slot: before=%+v/%d after=%+v/%d",
			before, beforeMsg.Sequence, after, afterMsg.Sequence)
	}
	e.sess.startActionDrain(e.c, act)
}

// TestTerminalReleaseFreesTheIdentifier is the other half of the pair the fifth attempt
// withdrew.
//
// Re-phasing the slot past PUBREC without a terminal release leaks an identifier per QoS 2
// message, which is strictly worse than the hazard it fixes — that is exactly why the fifth
// attempt withdrew the transition rather than shipping it half-done. So the acceptance is
// that a completed exchange leaves NOTHING: no slot, and the identifier allocatable again.
func TestTerminalReleaseFreesTheIdentifier(t *testing.T) {
	e := testNewInflightEnv(t, "f092-terminal")
	testReadyForRealPubRelDelivery(t, e)
	seed := testSeedRealPubRelReady(t, e)
	pi := seed.pi

	testEmitPubRel(e, seed)
	if slot := testRealSlot(t, e, seed); slot == nil {
		t.Fatal("the slot must survive the transmission; the exchange is not over until PUBCOMP")
	}
	// With Receive Maximum exhausted, a source delivery is parked. The terminal shadow
	// must keep it parked while cleanup is unconfirmed, then its release must wake it just
	// like the ordinary PUBCOMP path did before the shadow existed.
	e.sess.mu.Lock()
	e.sess.rmax = 1
	deferredKey := mqttDeferredKey{"SRC-DEFERRED", 99}
	// The parked delivery's durable is one the session's record references: a marker is
	// acted on only then (recordReferencedDurablesLocked).
	testReferenceDurableLocked(e.sess, deferredKey.jsDur)
	if e.sess.deferred == nil {
		e.sess.deferred = make(map[mqttDeferredKey]string)
	}
	e.sess.deferred[deferredKey] = _EMPTY_
	e.sess.mu.Unlock()

	e.c.mqttProcessPubComp(pi)

	if slot := testRealSlot(t, e, seed); slot != nil {
		t.Errorf("the completed exchange left its slot behind in state %q: a slot that outlives its "+
			"exchange reserves an identifier for the life of the session", slot.State)
	}
	e.sess.mu.Lock()
	_, terminalReservationLeft := e.sess.pendingPubRel[pi]
	e.sess.mu.Unlock()
	if terminalReservationLeft {
		t.Errorf("the confirmed terminal cleanup left packet identifier %d reserved in memory", pi)
	}
	// The custody dispatcher releases the identifier after the exchange ends, off this thread,
	// and that release is what wakes the parked delivery.
	waitFor(t, "terminal reservation release to wake the delivery parked at Receive Maximum", func() bool {
		e.sess.mu.Lock()
		defer e.sess.mu.Unlock()
		_, deferredLeft := e.sess.deferred[deferredKey]
		return !deferredLeft && !e.sess.custody.holdsPI(pi)
	})
	if !testMintsPI(t, e.sess, pi) {
		t.Errorf("packet identifier %d was not released by the completed exchange", pi)
	}
}

// TestTerminalFinalizationRereadsTheFreshnessFence forces a same-identity rewrite while the canonical
// PUBREL is being disposed of. The final reread must see the moved sequence and preserve the slot
// rather than deleting through an early observation.
func TestTerminalFinalizationRereadsTheFreshnessFence(t *testing.T) {
	e := testNewInflightEnv(t, "f092-terminal-freshness")
	testReadyForRealPubRelDelivery(t, e)
	seed := testSeedRealPubRelReady(t, e)
	subject := seed.subject
	testCompleteStored(t, e, seed)
	terminal, smsg, err := e.asm.loadInflightRecord(subject)
	if err != nil || terminal == nil || smsg == nil || terminal.State != mqttInflightPubRelTerminal {
		t.Fatalf("loading terminal slot: rec=%+v err=%v", terminal, err)
	}
	ref := mqttSlotRefFromRecord(subject, smsg.Sequence, terminal)
	if ref == nil {
		t.Fatal("the terminal slot must yield a reference")
	}

	loads := 0
	e.asm.mu.Lock()
	e.asm.testInflightLoad = func(gotSubject string) (*mqttInflightRecord, *StoredMsg, error) {
		if gotSubject == subject {
			loads++
			if loads == 2 {
				cur, msg, lerr := e.asm.jsa.loadInflightRecord(gotSubject)
				if lerr == nil && cur != nil && msg != nil {
					if _, werr := e.asm.jsa.storeInflightCAS(gotSubject, msg.Sequence, cur); werr != nil {
						return nil, nil, werr
					}
				}
			}
		}
		return e.asm.jsa.loadInflightRecord(gotSubject)
	}
	e.asm.mu.Unlock()

	e.sess.finalizeTerminalSlot(*ref)
	e.asm.mu.Lock()
	e.asm.testInflightLoad = nil
	e.asm.mu.Unlock()
	after, afterMsg, err := e.asm.loadInflightRecord(subject)
	if err != nil || after == nil || afterMsg == nil {
		t.Fatalf("the rewritten terminal slot must survive: rec=%+v msg=%+v err=%v", after, afterMsg, err)
	}
	if afterMsg.Sequence == ref.seq {
		t.Fatalf("the fixture did not move the slot sequence: still %d", ref.seq)
	}
}

// TestCompletedExchangeLeavesNoPublishEntry is issue #95's acceptance. A PUBLISH entry left beside the
// PUBREL entry its PUBREC installed would reserve the identifier, and charge Receive Maximum, for the
// life of the session. So the PUBREC hands the exchange over whole, and a completed exchange leaves no
// entry, no source mapping, the identifier allocatable and the capacity charge back at zero.
func TestCompletedExchangeLeavesNoPublishEntry(t *testing.T) {
	e := testNewInflightEnv(t, "f093-complete")
	testReadyForRealPubRelDelivery(t, e)
	e.sess.mu.Lock()
	e.sess.rmax = 1
	e.sess.mu.Unlock()
	seed := testSeedRealPubRelReady(t, e)
	pi := seed.pi

	// The PUBREC itself must already have removed the PUBLISH half. Waiting for PUBCOMP
	// would leave the identifier double-owned for the whole PUBREL round trip.
	e.sess.mu.Lock()
	_, hadPub := e.sess.pendingPublish[pi]
	_, hadRel := e.sess.pendingPubRel[pi]
	both := e.sess.receiveMaxOccupancyLocked()
	e.sess.mu.Unlock()
	if !hadRel {
		t.Fatal("the PUBREC must install the PUBREL entry, or nothing below is under test")
	}
	if hadPub {
		t.Fatal("the PUBREC left the PUBLISH entry beside the PUBREL entry")
	}
	if both != 1 {
		t.Fatalf("the handed-off exchange consumes %d capacity slots, want exactly 1", both)
	}

	testEmitPubRel(e, seed)
	e.c.mqttProcessPubComp(pi)

	e.sess.mu.Lock()
	_, pubLeft := e.sess.pendingPublish[pi]
	_, relLeft := e.sess.pendingPubRel[pi]
	mapsLeft := len(e.sess.cpending)
	retirementsLeft := len(e.sess.srcAckOwed)
	e.sess.mu.Unlock()
	// The custody dispatcher releases the identifier after the exchange ends, off this thread.
	waitFor(t, "the custody ledger to release the identifier", func() bool {
		e.sess.mu.Lock()
		defer e.sess.mu.Unlock()
		return !e.sess.custody.holdsPI(pi)
	})
	e.sess.mu.Lock()
	after := e.sess.receiveMaxOccupancyLocked()
	e.sess.mu.Unlock()

	if pubLeft {
		t.Error("the completed exchange left its PUBLISH entry behind: that entry reserves the " +
			"identifier and a Receive Maximum slot for the life of the session — issue #95 itself")
	}
	if relLeft {
		t.Error("the completed exchange left its PUBREL entry behind")
	}
	if mapsLeft != 0 {
		t.Errorf("the completed exchange left %d source mapping(s) behind", mapsLeft)
	}
	if retirementsLeft != 0 {
		t.Errorf("the completed exchange left %d source retirement(s) behind", retirementsLeft)
	}
	if after != 0 {
		t.Errorf("the completed exchange still charges %d against Receive Maximum", after)
	}
	if !testMintsPI(t, e.sess, pi) {
		t.Errorf("packet identifier %d was not released by the completed exchange", pi)
	}
}

// TestTerminalCleanupReleasesAnUndeliveredPubRelEntryByNonce: terminal cleanup of a finished slot must
// ADOPT the exchange's resident PUBREL entry (installTerminalReservationLocked) and later RELEASE it
// (releaseTerminalReservation), and both are keyed by the exchange's nonce. An entry it could neither
// adopt nor release would leak the identifier and its Receive Maximum charge (issue #95).
func TestTerminalCleanupReleasesAnUndeliveredPubRelEntryByNonce(t *testing.T) {
	const pi = uint16(30)
	nonce := mqttNewInflightNonce()
	gen := mqttNewSessGen()
	idHash := getHash("undelivered-pubrel")
	subject := mqttInflightSubject(idHash, gen, pi)
	ref := mqttInflightSlotRef{
		name: mqttInflightName{idHash: idHash, gen: gen, pi: pi, subject: subject},
		seq:  5, nonce: nonce, state: mqttInflightPubRelTerminal,
	}
	sess := &mqttSession{
		idHash: idHash, gen: gen,
		pendingPubRel: map[uint16]*mqttPending{
			// An entry never delivered: an empty ack subject, and the exchange's nonce.
			pi: {regNonce: nonce},
		},
	}

	sess.mu.Lock()
	adopted := sess.installTerminalReservationLocked(ref)
	sess.mu.Unlock()
	if !adopted {
		t.Fatal("terminal cleanup could not adopt the exchange's PUBREL entry, which leaks the identifier (issue #95)")
	}

	sess.releaseTerminalReservation(ref)

	sess.mu.Lock()
	_, leaked := sess.pendingPubRel[pi]
	sess.mu.Unlock()
	if leaked {
		t.Fatal("the PUBREL entry was not released after terminal cleanup: its " +
			"identifier and Receive Maximum charge leak for the life of the session (issue #95)")
	}
}

// TestPubRelWithoutItsSlotIsNotWritten: with the exchange's slot gone no durable action can fence the
// write, so its resident PUBREL entry alone puts nothing on the wire (issue #94).
func TestPubRelWithoutItsSlotIsNotWritten(t *testing.T) {
	e := testNewInflightEnv(t, "f092-slotless")
	testReadyForRealPubRelDelivery(t, e)
	seed := testSeedRealPubRelReady(t, e)
	_, smsg, err := e.asm.loadInflightRecord(seed.subject)
	if err != nil || smsg == nil {
		t.Fatalf("loading the slot: %v", err)
	}
	if err := e.asm.jsa.deleteMsg(mqttSessStreamName, smsg.Sequence, true); err != nil {
		t.Fatalf("removing the slot: %v", err)
	}
	e.sess.mu.Lock()
	resident := e.sess.pendingPubRel[seed.pi]
	e.sess.mu.Unlock()
	if resident == nil {
		t.Fatal("fixture: the PUBREL entry must still be resident")
	}
	writes := testCountPubRelWrites(t, e, func() { testEmitPubRel(e, seed) })
	if writes != 0 {
		t.Errorf("a PUBREL whose slot is absent was transmitted (%d write(s)): no durable action fenced it", writes)
	}
}

// TestASupersededAcceptanceTransmitsNoPubRelAndMovesNoCustody: custody is durable state shared by every
// broker serving the session, and a broker whose acceptance was superseded must neither move it nor put
// a PUBREL on the wire (issue #94). A slot that a predecessor's claim holds stands under a session that
// was accepted again elsewhere; the emission here writes nothing and leaves the claim.
//
// The same slot under the current acceptance transmits, so the refusal is the acceptance's.
func TestASupersededAcceptanceTransmitsNoPubRelAndMovesNoCustody(t *testing.T) {
	for _, superseded := range []bool{true, false} {
		t.Run(fmt.Sprintf("superseded=%v", superseded), func(t *testing.T) {
			e := testNewInflightEnv(t, "f092-custody-proof-gate")
			testReadyForRealPubRelDelivery(t, e)
			seed := testSeedRealPubRelReady(t, e)
			cur, smsg, err := e.asm.loadInflightRecord(seed.subject)
			if err != nil || cur == nil || smsg == nil {
				t.Fatalf("loading the seeded slot: %v", err)
			}
			if superseded {
				stalled := *cur
				stalled.Claim, stalled.ClaimSeq = "predecessor-incarnation-claim", cur.ClaimSeq
				if _, err := e.asm.jsa.storeInflightCAS(seed.subject, smsg.Sequence, &stalled); err != nil {
					t.Fatalf("installing the stalled slot: %v", err)
				}
				testSupersedeAcceptance(t, e)
			}
			writes := testCountPubRelWrites(t, e, func() { testEmitPubRel(e, seed) })
			after := testRealSlot(t, e, seed)
			if after == nil || after.ActionToken != _EMPTY_ {
				t.Fatalf("the slot must stand with no live action: %+v", after)
			}
			if !superseded {
				if writes != 1 {
					t.Fatalf("the current incarnation transmitted %d PUBREL(s); the refusal is not discriminating", writes)
				}
				return
			}
			if writes != 0 {
				t.Fatalf("a superseded incarnation transmitted %d PUBREL(s)", writes)
			}
			if after.Claim != "predecessor-incarnation-claim" {
				t.Fatalf("a superseded incarnation moved custody to %q", after.Claim)
			}
		})
	}
}

// AN UNRESOLVED PUBREL ACTION REACHES THE SHUTDOWN'S FINAL PASS (issue #100, holistic review round 5,
// finding 3). A drain that cannot resolve hands off to the reconciler, and the reconciler's own
// admission can be refused because shutdown has begun. Before the fix it returned there with no
// timer and no registry entry, so the token survived a shutdown that could still have ended it —
// and the next incarnation may not steal a token it cannot tell from a peer's.
//
// Phase 3b covered only PUBLISH-action drains; this is the PUBREL half of the same obligation.
//
// Mutation M126: drop the hand-off at the closed-admission branch.
func TestMQTTPubRelActionUnresolvedAfterAdmissionClosesReachesTheFinalPass(t *testing.T) {
	e := testNewInflightEnv(t, "pubrel-final-pass")
	testReadyForRealPubRelDelivery(t, e)
	seed := testSeedRealPubRelReady(t, e)
	subject := seed.subject
	rec, smsg, err := e.asm.loadInflightRecord(subject)
	if err != nil || rec == nil || smsg == nil {
		t.Fatalf("loading the ready slot: rec=%+v err=%v", rec, err)
	}
	ref := mqttSlotRefFromRecord(subject, smsg.Sequence, rec)
	if ref == nil {
		t.Fatal("the ready slot must yield a reference")
	}
	act := e.sess.testAcquirePubRel(e.c, *ref)
	if act == nil {
		t.Fatal("acquiring the fixture action")
	}

	// Storage is unavailable, so the drain cannot resolve...
	var reading atomic.Bool
	reading.Store(true)
	load := testRealBaseLoad(e)
	e.asm.mu.Lock()
	e.asm.testInflightLoad = func(subj string) (*mqttInflightRecord, *StoredMsg, error) {
		if reading.Load() {
			return nil, nil, errors.New("test: the resolving read is unavailable")
		}
		return load(subj)
	}
	e.asm.mu.Unlock()
	// ...and the shutdown gate is already closed, so the reconciler cannot arm a timer.
	e.s.closeWillDispatch()

	e.sess.startActionDrain(e.c, act)

	e.s.owedActionsMu.Lock()
	owed := len(e.s.owedActions)
	e.s.owedActionsMu.Unlock()
	if owed != 1 {
		t.Fatalf("the unresolved PUBREL action must be recorded for the final pass, got %d", owed)
	}

	reading.Store(false) // storage recovers before the teardown
	e.s.finishOwedActions()
	after, _, aerr := e.asm.loadInflightRecord(subject)
	if aerr != nil || after == nil {
		t.Fatalf("reading the slot after the final pass: %+v %v", after, aerr)
	}
	if after.ActionToken != _EMPTY_ {
		t.Fatalf("the final pass must clear the orphaned PUBREL token: %+v", after)
	}
}

// PUBREC CONTINUES UNDER THE IDENTITY ITS WRITE LANDED AT (issue #100 L1). The arrow is deliberately NOT
// counter-bound - a PUBREC may legitimately land on a retransmission - so the record it advances can
// carry a counter this handler never read: a retransmission's acquisition can land between the entry's
// capture and this write. A continuation at the CAPTURED counter fails its first identity check.
//
// Mutation M130: keep the captured counter.
func TestMQTTPubRecCarriesTheCounterItWrote(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "intent-counter")
	testReadyForRealPubRelDelivery(t, e)
	pi := e.trackStored(t, 2)
	e.sess.mu.Lock()
	entry := e.sess.pendingPublish[pi]
	subject := _EMPTY_
	if entry != nil {
		subject = entry.slot.name.subject
	}
	e.sess.mu.Unlock()
	if subject == _EMPTY_ {
		t.Fatal("the tracked entry must name its slot subject")
	}
	cur, smsg, err := e.asm.jsa.loadInflightRecord(subject)
	if err != nil || cur == nil || smsg == nil {
		t.Fatalf("the fixture needs its register: %+v %v", cur, err)
	}
	ref := mqttSlotRefFromRecord(subject, smsg.Sequence, cur)
	if ref == nil {
		t.Fatal("the seeded slot must yield a reference")
	}
	captured := *ref // the entry's view, at the counter this handler read
	before := cur.Acq

	// A retransmission's acquisition lands from INSIDE the intent CAS's own load.
	var loads, moved atomic.Int64
	e.asm.mu.Lock()
	e.asm.testInflightLoad = func(subj string) (*mqttInflightRecord, *StoredMsg, error) {
		c2, s2, e2 := e.asm.jsa.loadInflightRecord(subj)
		if subj != subject || e2 != nil || c2 == nil || s2 == nil {
			return c2, s2, e2
		}
		if loads.Add(1) == 1 && moved.CompareAndSwap(0, 1) {
			next := *c2
			next.Acq++
			if _, werr := e.asm.jsa.storeInflightCAS(subj, s2.Sequence, &next); werr != nil {
				t.Errorf("installing the retransmission's acquisition: %v", werr)
				return c2, s2, e2
			}
			return e.asm.jsa.loadInflightRecord(subj)
		}
		return c2, s2, e2
	}
	e.asm.mu.Unlock()

	pending := *entry
	ack := &pending
	ack.slot = captured
	if got := e.sess.intendPubRelSlot(e.c, ack); got != mqttPubRelIntentConfirmed {
		t.Fatalf("intent outcome = %d, want Confirmed", got)
	}
	if moved.Load() == 0 {
		t.Fatal("the fixture never reached the CAS's own load, so nothing here is tested")
	}
	after, _, aerr := e.asm.jsa.loadInflightRecord(subject)
	if aerr != nil || after == nil {
		t.Fatalf("reading the slot after the intent: %+v %v", after, aerr)
	}
	if after.Acq != before+1 {
		t.Fatalf("the record carries counter %d, want the retransmission's %d", after.Acq, before+1)
	}
	if ack.slot.acq != after.Acq {
		t.Fatalf("the PUBREC continues at counter %d while its write landed at %d", ack.slot.acq, after.Acq)
	}
}
