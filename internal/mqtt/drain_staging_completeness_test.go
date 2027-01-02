// Copyright 2024 The NATS Authors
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
	"testing"
)

// What decides whether a durable is still owed to the client under [MQTT-3.10.4-3]: the
// restriction rules, the dispositions of staging that rest on them, and a rolled-back adoption's
// reclassification, which takes a delivery by the same fact.

// testTrackSource installs a cpending mapping plus its pending entry, which is the shape
// recovery's apply phase leaves for a live, attributable source.
func testTrackSource(sess *mqttSession, dur string, sseq uint64, pi uint16, ack *mqttPending) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if sess.cpending == nil {
		sess.cpending = make(map[string]map[uint64]uint16)
	}
	if sess.cpending[dur] == nil {
		sess.cpending[dur] = make(map[uint64]uint16)
	}
	sess.cpending[dur][sseq] = pi
	if ack != nil {
		if sess.pendingPublish == nil {
			sess.pendingPublish = make(map[uint16]*mqttPending)
		}
		ack.jsDur, ack.sseq = dur, sseq
		// A planted CONFIRMED delivery is an acting entry (pending-entry closure: the kind, not
		// the shape, says it may be claimed); an allocation stays the Hold it is until it lands.
		if !ack.regPending && ack.kind == mqttPendingHold {
			ack.kind = mqttPendingOrdinary
		}
		sess.pendingPublish[pi] = ack
	}
}

// testFastDelivery plants an ordinary QoS 1 delivery of source (dur, sseq) as its allocation leaves
// it. sent says a frame of it was consumed on this binding.
func testFastDelivery(sess *mqttSession, dur string, sseq uint64, pi uint16, sent bool) *mqttPending {
	ack := mqttNewFastAllocation(dur, sseq, testInflightAckSubject(dur, sseq, 1), mqttNewInflightNonce(), sess.gen, mqttOfferOrigin{})
	ack.fast.bound.Store(sent)
	testTrackSource(sess, dur, sseq, pi, ack)
	return ack
}

// TestAFailedWalkLeavesTheApplyProvenanceBehind is the provenance's own end-to-end test, and
// it is what distinguishes stamping at the APPLY BOUNDARY from stamping on entry.
//
// An enumeration failure returns before the apply phase, so an unknown population may have
// been missed entirely: a reservation that looks fully attributable proves nothing about the
// rest, and the restriction has to be session-wide. Only a walk that reached its apply
// boundary may say otherwise, which is why the stamp cannot live at the top of the walk.
func TestAFailedWalkLeavesTheApplyProvenanceBehind(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "client-floor-failed-walk")
	dur := e.sharedDur(t)
	sseq := e.publishSource(t, dur)
	pi := e.track(t, dur, sseq, 1)
	e.transmit(t, pi, dur, sseq, true)
	e.waitMarkerAbsent(t, pi)

	// A walk that APPLIES: provenance current, so attribution is per source.
	e.forgetInMemory()
	if _, err := e.sess.recoverInflightRegisters(e.c); err != nil {
		t.Fatalf("the applying walk: %v", err)
	}
	e.sess.mu.Lock()
	appliedComplete := e.sess.applyProvenanceCompleteLocked()
	unrelatedBefore := e.sess.durableRestrictedLocked("dur-unrelated")
	e.sess.mu.Unlock()
	if !appliedComplete || unrelatedBefore {
		t.Fatalf("fixture: an applied walk leaves the provenance current and an unrelated "+
			"durable unrestricted, got complete=%v restricted=%v", appliedComplete, unrelatedBefore)
	}

	// Now a walk that FAILS before the apply phase.
	e.asm.mu.Lock()
	e.asm.testInflightEnumerate = func(string) (map[string]uint64, error) {
		return nil, errMQTTInvalidSession
	}
	e.asm.mu.Unlock()
	e.forgetInMemory()
	_, _ = e.sess.recoverInflightRegisters(e.c)
	e.asm.mu.Lock()
	e.asm.testInflightEnumerate = nil
	e.asm.mu.Unlock()

	e.sess.mu.Lock()
	failedComplete := e.sess.applyProvenanceCompleteLocked()
	unrelatedAfter := e.sess.durableRestrictedLocked("dur-unrelated")
	e.sess.mu.Unlock()

	if failedComplete {
		t.Fatal("a walk that returned before its apply phase must NOT advance the " +
			"completed-walk number: stamping on entry makes a failed reconstruction look " +
			"applied, which is the authorization defect this exists to prevent")
	}
	if !unrelatedAfter {
		t.Fatal("after a failed reconstruction the restriction is session-wide, including " +
			"for durables no surviving reservation names")
	}
}

// TestABareIdentifierReservationRestrictsTheSession is a holistic-review finding, and the
// arm the flag-only predicate missed.
//
// Recovery installs the UNREADABLE and illegal-shape registers as bare identifier
// reservations: regSeq only, no durable, no sequence, and neither markerOpaque nor
// regForeign set — they are not another owner's, and their marker was never reached. Testing
// only those two flags read them as RESOLVED, so once the apply counter was stamped the
// restriction did not fire, and a drain's delivery could be acked away or its
// consumer retired while the client may still hold the exchange.
//
// An entry with no source identity is unresolved by construction, and cannot be attributed
// to any durable, so it restricts the whole session.
func TestABareIdentifierReservationRestrictsTheSession(t *testing.T) {
	t.Parallel()
	_, _, sess, _ := drainTestSession(t, "floor-bare-reservation")
	const dur = "dur-bare-reservation"

	sess.mu.Lock()
	sess.inflightApplyCompletedWalk, sess.inflightWalks = 1, 1
	// Exactly the shape recovery's opaque arm installs for an unreadable register.
	bare := &mqttPending{regSeq: 4242}
	sess.pendingPublish = map[uint16]*mqttPending{21: bare}
	unresolved := unresolvedReservationLocked(bare)
	durRestricted := sess.durableRestrictedLocked(dur)
	srcRestricted := sess.sourceRestrictedLocked(dur, 91)
	sess.mu.Unlock()

	if !unresolved {
		t.Fatal("a bare identifier reservation is UNRESOLVED: it carries no source identity, " +
			"so nothing can say which delivery it belongs to")
	}
	if !durRestricted || !srcRestricted {
		t.Fatalf("an unattributable reservation restricts the whole session, because it "+
			"could belong to any durable: durable=%v source=%v", durRestricted, srcRestricted)
	}
}

// TestACancelledAllocationRestrictsNothing is the other side of the bare-reservation rule,
// and it is a regression this change caused and then fixed.
//
// A cancelled allocation carries no source identity either — the untrack clears its durable
// and sequence — but it is POSITIVELY classified: it was given up, nothing is owed on it,
// and its identifier is released. Reading "no identity" as "unattributable" therefore
// restricted the whole session for an entry recovery had already decided about, and an
// ordinary QoS 0 downgrade stopped tearing its consumer down, because staging read the
// empty mapping set as "completeness unknown" rather than "nothing owed".
//
// So the classified state has to be answered before the identity test, not after it.
func TestACancelledAllocationRestrictsNothing(t *testing.T) {
	t.Parallel()
	_, _, sess, _ := drainTestSession(t, "floor-cancelled")
	const dur = "dur-cancelled"

	sess.mu.Lock()
	sess.inflightApplyCompletedWalk, sess.inflightWalks = 1, 1
	// Exactly what a cancelled, untracked allocation leaves behind.
	cancelled := &mqttPending{regCancelled: true}
	sess.pendingPublish = map[uint16]*mqttPending{1: cancelled}
	unresolved := unresolvedReservationLocked(cancelled)
	restricted := sess.durableRestrictedLocked(dur)
	sess.mu.Unlock()

	if unresolved {
		t.Fatal("a cancelled allocation is CLASSIFIED, not unresolved: it was given up, so " +
			"nothing is owed and its identifier is released")
	}
	if restricted {
		t.Fatal("it must restrict nothing, or an ordinary downgrade stops tearing its " +
			"consumer down because an empty mapping set reads as completeness unknown")
	}
}

// TestPositivelyClassifiedEntriesWithoutASourceRestrictNothing closes the CLASS rather than
// its instances, which is why it is table-driven.
//
// Three holistic findings landed on this one predicate. The first: testing markerOpaque and
// regForeign alone missed the bare identifier reservation recovery installs for an
// unreadable register, so nothing restricted and an owed delivery could be acked away. The
// fix — "no source identity means unresolved" — then swept in two shapes that also lack
// identity but are positively CLASSIFIED, and each broke a destructive path that was
// supposed to run: a cancelled allocation, and a retained replay, which never had a source
// because it is not a stream delivery at all.
//
// So the rule is stated positively — a reservation that names a REGISTER but no SOURCE —
// and this test pins both directions of it, so a fourth shape cannot quietly join either
// side.
func TestPositivelyClassifiedEntriesWithoutASourceRestrictNothing(t *testing.T) {
	t.Parallel()
	_, _, sess, _ := drainTestSession(t, "floor-no-source-class")
	const dur = "dur-no-source-class"

	for _, tc := range []struct {
		name       string
		ack        *mqttPending
		unresolved bool
		why        string
	}{
		{
			name:       "bare identifier reservation from an unreadable register",
			ack:        &mqttPending{regSeq: 4242},
			unresolved: true,
			why:        "a register was found and its delivery cannot be identified, so the obligation is unaccounted for",
		},
		{
			name:       "cancelled allocation",
			ack:        &mqttPending{regCancelled: true},
			unresolved: false,
			why:        "given up: nothing is owed and the identifier is released",
		},
		{
			name:       "retained replay",
			ack:        &mqttPending{qos: 1, regNonce: "nonce-retained-replay"},
			unresolved: false,
			why:        "a retained snapshot allocation has no register until its admission lands, and never a stream source",
		},
		{
			name:       "live stream delivery",
			ack:        &mqttPending{jsDur: dur, sseq: 9, transmitted: true},
			unresolved: false,
			why:        "fully identified",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sess.mu.Lock()
			sess.inflightApplyCompletedWalk, sess.inflightWalks = 1, 1
			sess.pendingPublish = map[uint16]*mqttPending{1: tc.ack}
			got := unresolvedReservationLocked(tc.ack)
			restricted := sess.durableRestrictedLocked("dur-unrelated")
			sess.mu.Unlock()

			if got != tc.unresolved {
				t.Fatalf("unresolved=%v, want %v: %s", got, tc.unresolved, tc.why)
			}
			// An unresolved entry with no attributable source restricts the session; a
			// classified one must restrict nothing, or a destructive path that should run
			// silently stops running.
			if restricted != tc.unresolved {
				t.Fatalf("restricted=%v, want %v: %s", restricted, tc.unresolved, tc.why)
			}
		})
	}
}

// TestStagingWithholdsTheTeardownUnderUnknownCompleteness is staging's third disposition.
//
// stageDrain's callers read false as "proceed without a drain", which destroys the consumer.
// That is only sound when the emptiness is a FACT: an opaque recovered reservation loses its
// cpending mapping while keeping its source identity, so an empty mapping set can equally
// mean "an obligation exists and recovery could not place it".
func TestStagingWithholdsTheTeardownUnderUnknownCompleteness(t *testing.T) {
	t.Parallel()
	_, _, sess, _ := drainTestSession(t, "stage-incomplete")
	const sid, dur = "foo.bar", "dur-stage-incomplete"
	cc := &ConsumerConfig{
		Durable:        dur,
		DeliverSubject: mqttSubPrefix + dur,
		FilterSubject:  mqttStreamSubjectPrefix + "foo.bar",
		AckPolicy:      AckExplicit,
	}

	sess.mu.Lock()
	sess.cons = map[string]*ConsumerConfig{sid: cc}
	sess.inflightApplyCompletedWalk, sess.inflightWalks = 1, 1
	// Nothing mapped for this durable, BUT an unresolved reservation still names it.
	sess.pendingPublish = map[uint16]*mqttPending{
		20: {jsDur: dur, sseq: 91, markerOpaque: true},
	}
	staged := sess.stageDrain(sid, cc, nil)
	d := sess.drains[sid]
	byDur := sess.drainByDur[dur]
	consGone := sess.cons[sid] == nil
	sess.mu.Unlock()

	if !staged {
		t.Fatal("with completeness unknown staging must NOT report 'nothing owed': the " +
			"caller destroys the consumer on that answer, and the obligation is real")
	}
	if d == nil || byDur == nil || !consGone {
		t.Fatalf("the incomplete disposition installs a drain in BOTH maps and gives up the "+
			"cons entry: drains=%v byDur=%v consGone=%v", d, byDur, consGone)
	}
	if err := testSessSave(t, sess); err != nil {
		t.Fatalf("save: %v", err)
	}
	if _, inDrains := testRecordNamesDurable(t, sess, dur); !inDrains {
		t.Fatal("the empty drain must be NAMED, or the durable is unreferenced and a sibling " +
			"sweep deletes the consumer this disposition exists to preserve")
	}
}

// TestStagingTearsDownWhenNothingIsOwedAndTheViewIsComplete is the arm that stops the test
// above passing for a disposition that is simply unconditional.
func TestStagingTearsDownWhenNothingIsOwedAndTheViewIsComplete(t *testing.T) {
	t.Parallel()
	_, _, sess, _ := drainTestSession(t, "stage-ordinary")
	const sid, dur = "foo.bar", "dur-stage-ordinary"
	cc := &ConsumerConfig{Durable: dur, FilterSubject: mqttStreamSubjectPrefix + "foo.bar"}

	sess.mu.Lock()
	sess.cons = map[string]*ConsumerConfig{sid: cc}
	sess.inflightApplyCompletedWalk, sess.inflightWalks = 1, 1
	staged := sess.stageDrain(sid, cc, nil)
	drains := len(sess.drains)
	sess.mu.Unlock()

	if staged || drains != 0 {
		t.Fatalf("nothing mapped and nothing restricting the durable is genuinely 'nothing "+
			"owed', so the ordinary teardown stands: staged=%v drains=%d", staged, drains)
	}
}

// TestStagingKeepsTheConsumerOfAMappedHold: a mapping on the durable that is no checkpointed
// delivery restricts nothing by itself, so staging must answer for it alone. No producer maps one on
// a plain durable, and a caller that read "nothing owed" here would destroy the consumer of a
// delivery nobody classified.
func TestStagingKeepsTheConsumerOfAMappedHold(t *testing.T) {
	t.Parallel()
	_, _, sess, _ := drainTestSession(t, "stage-mapped-hold")
	const sid, dur = "foo.bar", "dur-stage-mapped-hold"
	cc := &ConsumerConfig{Durable: dur, FilterSubject: mqttStreamSubjectPrefix + "foo.bar"}
	hold := &mqttPending{regNonce: mqttNewInflightNonce(), jsDur: dur, sseq: 91}

	sess.mu.Lock()
	defer sess.mu.Unlock()
	sess.cons = map[string]*ConsumerConfig{sid: cc}
	sess.inflightApplyCompletedWalk, sess.inflightWalks = 1, 1
	sess.cpending = map[string]map[uint64]uint16{dur: {91: 20}}
	sess.pendingPublish = map[uint16]*mqttPending{20: hold}
	if hold.kind != mqttPendingHold || sess.durableRestrictedLocked(dur) {
		t.Fatalf("fixture: only the MAPPING may speak for the delivery, got kind %v restricted %v",
			hold.kind, sess.durableRestrictedLocked(dur))
	}

	staged := sess.stageDrain(sid, cc, nil)

	if d := sess.drains[sid]; !staged || d == nil || sess.drainByDur[dur] != d || sess.cons[sid] != nil {
		t.Fatalf("an unclassified mapping must keep its consumer as a drain: staged=%v drain=%v byDur=%v cons=%v",
			staged, sess.drains[sid], sess.drainByDur[dur], sess.cons[sid])
	}
	if pi, _ := sess.cpending.lookup(dur, 91); pi != 20 || sess.pendingPublish[20] != hold {
		t.Fatalf("staging must leave the entry as it stands: mapped=%d entry=%v", pi, sess.pendingPublish[20])
	}
}

// TestRollbackWithdrawsOnlyAnAllocationProvenUnsent is the rollback half, and the schedule
// it closes needs no crash.
//
// A SUBSCRIBE rollback restores the PRE-ADOPTION drain object, and the ordinary consumer may have
// allocated deliveries since. One no binding had a frame of is withdrawn, with the marker that lets a
// freed slot NAK it forward; one the client may hold stands, and keeps the drain it is offered
// through.
func TestRollbackWithdrawsOnlyAnAllocationProvenUnsent(t *testing.T) {
	t.Parallel()
	_, _, sess, _ := drainTestSession(t, "rollback-reclassify")
	const dur = "dur-rollback"

	d := addTestDrain(sess, "foo.bar", dur, "foo.bar", 1)
	unsent := mqttNewFastAllocation(dur, 101, "ack.101", mqttNewInflightNonce(), sess.gen, mqttOfferOrigin{})
	maybeSent := mqttNewRestoredFastAllocation(dur, 102, mqttNewInflightNonce(), sess.gen)
	testTrackSource(sess, dur, 101, 31, unsent)
	testTrackSource(sess, dur, 102, 32, maybeSent)

	sess.mu.Lock()
	sess.reclassifyReactivatedDrainsLocked([]string{dur})
	withdrawn, kept := sess.pendingPublish[31], sess.pendingPublish[32]
	mapped, _ := sess.cpending.lookup(dur, 102)
	marker, keptMarker := sess.deferred[mqttDeferredKey{dur, 101}], sess.deferred[mqttDeferredKey{dur, 102}]
	marked := sess.markRemovalIfEligibleLocked(d, mqttOutboundEntitlement{})
	sess.mu.Unlock()

	if withdrawn != nil {
		t.Fatal("an allocation proven unsent must be UNTRACKED: left in place it would be sent " +
			"through a subscription the client gave up")
	}
	if marker != "ack.101" {
		t.Fatalf("the withheld marker is reinstalled so a freed slot can still NAK the "+
			"delivery forward, got %q", marker)
	}
	if kept != maybeSent || mapped != 32 || keptMarker != _EMPTY_ {
		t.Fatalf("a delivery the client may hold must stand as it was: entry=%v mapped=%d marker=%q",
			kept, mapped, keptMarker)
	}
	if marked {
		t.Fatal("the drain must not be removable while the delivery it is offered through stands")
	}
}
