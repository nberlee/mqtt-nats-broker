// Copyright 2025 The NATS Authors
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
	"time"
)

// issue #96's release side. A marked removal holds its sid for exactly as long as the DRAIN OBJECT
// lives, and these pin that the drain can always be retired.
//
// Getting that wrong is not a theoretical risk: revision 2 of the plan shipped the widened
// hold with the old retirement guards, and a review round found a reachable state where the
// sid was refused for the life of the session. restoreDrains deletes the drainByDur entry
// when a delivery subscription fails to restore and KEEPS sess.drains[sid]; both reapers
// keyed on that entry, so nothing could ever retire such a drain.
//
// NOTE ON SCOPE, so a later reader does not mistake what these prove: these are about the
// sid RELEASE, which is issue #96's side. The disposal half — the delivery barrier applied with
// the map drop, the terminal per-object flag, and the classified consumer delete — is pinned
// by drain_disposal_test.go, and the guarantee it establishes is scoped to this drain object
// within this resident session object's lifetime (docs/CONFORMANCE.md).

// realDrainConsumer creates an actual durable so recovery's lookup finds it. Without one,
// recoverDrains takes its consumer-absent arm and drops the drain, bypassing the
// ownership guard these tests exist to exercise.
func realDrainConsumer(t *testing.T, sess *mqttSession, durable, filter string) *ConsumerConfig {
	t.Helper()
	cfg := ConsumerConfig{
		Durable:        durable,
		DeliverSubject: mqttSubPrefix + durable,
		FilterSubject:  mqttStreamSubjectPrefix + filter,
		AckPolicy:      AckExplicit,
		DeliverPolicy:  DeliverNew,
		AckWait:        time.Minute,
		MaxAckPending:  1024,
	}
	if _, err := sess.jsa.createDurableConsumer(&CreateConsumerRequest{
		Stream: mqttStreamName, Config: cfg,
	}); err != nil {
		t.Fatalf("createDurableConsumer(%s): %v", durable, err)
	}
	testProvisionDrainSourceOwnership(t, sess, durable)
	return &cfg
}

// testProvisionDrainSourceOwnership claims the issue #107 source name-ownership for a drain fixture's
// durable, which is what the retirement's disposal decision is recorded against. Best-effort: a
// fixture with no serving authority has nothing to record it under, and a name already provisioned
// is left alone.
func testProvisionDrainSourceOwnership(t *testing.T, sess *mqttSession, durable string) {
	t.Helper()
	if sess.asm == nil {
		return
	}
	epoch := sess.asm.sessStreamEpoch
	auth, _, err := sess.servingAuthority()
	if err != nil || auth == nil {
		return
	}
	if own, _, oerr := sess.jsa.loadNameOwnershipPhysical(epoch, mqttOwnedStreamMsgs, durable); oerr != nil || own != nil {
		return
	}
	txn := mqttNewInflightNonce()
	if _, perr := sess.jsa.opProvisionResource(sess.id, epoch, txn, "op-"+txn,
		auth.Gen, auth.Tenure, mqttNewInflightNonce(), durable, mqttResourceSourceConsumer); perr != nil {
		t.Fatalf("provisioning the source ownership of drain durable %q: %v", durable, perr)
	}
}

// TestRetirementProceedsWithoutADrainByDurEntry is the state that made revision 2's hold
// unreleasable, and it is the test that proves the hold HAS a release.
//
// The drain is durably empty and still owns its sid, but its drainByDur entry is gone —
// exactly what restoreDrains leaves behind when processQOS12Sub fails. The old guard
// (`sess.drainByDur[dur] != d`) returned early here forever.
func TestRetirementProceedsWithoutADrainByDurEntry(t *testing.T) {
	t.Parallel()
	_, c, sess, _ := drainTestSession(t, "drain-retire-nobydur")

	const dur, sid = "dur-retire-nobydur", "sid"
	cfg := realDrainConsumer(t, sess, dur, "foo")

	// Nothing needs it, and its own landed save omitted the reference: the mark stands.
	d := addTestDrain(sess, sid, dur, "foo", 2)
	sess.mu.Lock()
	d.cc = cfg
	d.removalMarked = true
	// The restore failure: the reverse index is dropped, the sid mapping is kept.
	delete(sess.drainByDur, dur)
	sess.mu.Unlock()

	// The premise, or this test passes for the wrong reason.
	sess.mu.Lock()
	held, needed := sess.drainSidHoldLocked(sid), sess.durableRestrictedLocked(dur)
	sess.mu.Unlock()
	if held != mqttDrainHeldRemovalOutstanding {
		t.Fatalf("the fixture must be HELD, or there is no release to prove, got %v", held)
	}
	if needed {
		t.Fatal("nothing may still need the fixture's durable")
	}

	sess.finishDrainIfEmpty(c, d)

	sess.mu.Lock()
	stillThere, nowHeld := sess.drains[sid], sess.drainSidHoldLocked(sid)
	sess.mu.Unlock()
	if stillThere != nil {
		t.Fatal("a durably empty drain owning its sid must retire even with no drainByDur " +
			"entry: otherwise the widened hold refuses that filter for the life of the session")
	}
	if nowHeld != mqttDrainNotHeld {
		t.Fatalf("the sid must be free once the drain is retired, got %v", nowHeld)
	}
}

// TestStaleRetirementDoesNotDeleteAnAdoptedDurable pins what the ownership guard is FOR,
// so replacing the drainByDur test with a sid test does not quietly lose that protection.
//
// The dangerous shape is a retirement call that was already in flight when the drain was
// ADOPTED. Adoption hands the SAME durable to sess.cons[sid] as a live consumer, so a stale
// finishDrainIfEmpty that got past its guard would unsubscribe that consumer's delivery
// subject and delete its durable — destroying a live subscription and its started
// deliveries. The guard stops it because the drain is no longer in sess.drains at all, so
// the durable-to-sid lookup fails.
//
// An earlier version of this test put a DIFFERENT drain under the sid and asserted the
// replacement survived. It passed with the guard deleted, and the mutation run caught that:
// dropDrainLocked resolves the sid by scanning for the durable, so a stale object that is
// not in sess.drains cannot reach any sid entry and the call was a harmless no-op. The
// assertion has to be about the DURABLE, which is the thing a stale call can still destroy.
func TestStaleRetirementDoesNotDeleteAnAdoptedDurable(t *testing.T) {
	t.Parallel()
	_, c, sess, _ := drainTestSession(t, "drain-retire-adopted")

	const dur, sid = "dur-retire-adopted", "sid"
	cfg := realDrainConsumer(t, sess, dur, "foo")

	// NOT held, so adoption is allowed: the hold covers a marked removal, and this
	// test is about what happens to an ordinary drain that was adopted away.
	d := addTestDrain(sess, sid, dur, "foo", 2)
	sess.mu.Lock()
	d.cc = cfg
	held := sess.drainSidHoldLocked(sid)
	adopted := sess.adoptDrainLocked(sid)
	consumerCfg := sess.cons[sid]
	sess.mu.Unlock()

	if held != mqttDrainNotHeld {
		t.Fatalf("the fixture must be adoptable, got %v", held)
	}
	if !adopted || consumerCfg == nil || consumerCfg.Durable != dur {
		t.Fatalf("the drain must be adopted into a live consumer keeping its durable: %v %+v",
			adopted, consumerCfg)
	}

	// The stale call, as one already in flight when the adoption landed.
	sess.finishDrainIfEmpty(c, d)

	sess.mu.Lock()
	stillLive := sess.cons[sid]
	sess.mu.Unlock()
	if stillLive == nil || stillLive.Durable != dur {
		t.Fatal("a stale retirement must not disturb the consumer the adoption installed")
	}

	// The durable itself is what a stale call destroys. The sleep is RETAINED even though
	// retirement's delete is now confirmed and synchronous: what this test asserts is that
	// no delete was issued AT ALL, and the guard it exercises returns before
	// disposeRetiredDrainConsumer is reached, so there is no request to wait on and nothing
	// to synchronise against. The window is left open so a build that issued one anyway —
	// through any route, confirmed or not — has time to complete it before the check.
	time.Sleep(500 * time.Millisecond)
	ci, err := sess.jsa.lookupConsumer(mqttStreamName, dur)
	if err != nil || ci == nil {
		t.Fatalf("a stale retirement deleted the ADOPTED consumer's durable (err=%v, ci=%v): "+
			"that destroys a live subscription and every delivery it had started", err, ci)
	}
}

// TestResumeSweepVisitsAnAlreadyEmptyDrain covers the sweep that runs BEFORE reconciliation's
// early return.
//
// A drain that owes nothing over a consumer that stands is none of reconciliation's business, so
// only the sweep retires it. The fixture establishes that condition
// positively rather than assuming it, and removes drainByDur too, so it discriminates both
// the missing sweep and a drainByDur-keyed ownership guard.
func TestResumeSweepVisitsAnAlreadyEmptyDrain(t *testing.T) {
	t.Parallel()
	_, c, sess, _ := drainTestSession(t, "drain-sweep-empty")

	const dur, sid = "dur-sweep-empty", "sid"
	cfg := realDrainConsumer(t, sess, dur, "foo")

	d := addTestDrain(sess, sid, dur, "foo", 2)
	sess.mu.Lock()
	d.cc = cfg
	delete(sess.drainByDur, dur)
	// Nothing needs the durable and its consumer stands, so reconciliation has nothing to drop:
	// asserted rather than assumed.
	needed := sess.durableRestrictedLocked(dur)
	sess.mu.Unlock()
	if needed {
		t.Fatal("the fixture must owe nothing, or it exercises the reconciliation instead of the " +
			"sweep under test")
	}

	sess.recoverDrains(c)

	sess.mu.Lock()
	stillThere := sess.drains[sid]
	sess.mu.Unlock()
	if stillThere != nil {
		t.Fatal("a resume must retire a drain that was already empty on entry: its consumer " +
			"stands, so a sweep placed only after the early return never sees it")
	}
}

// TestAdoptionRefusalIsReachedBelowTheProcessSubsPreflight enters through
// processJSConsumer, which is the route an ordinary SUBSCRIBE cannot exercise while the
// per-filter preflight stands.
//
// This matters for what a mutation can prove. The end-to-end tests all enter through
// processSubs, so removing only adoptDrainLocked's own hold check leaves every one of them
// passing — the outer preflight refuses first. Fork repair reaches adoption through a
// different door, and so does any future caller, so the guard inside the helper has to be
// pinned where it actually lives.
func TestAdoptionRefusalIsReachedBelowTheProcessSubsPreflight(t *testing.T) {
	t.Parallel()
	_, c, sess, _ := drainTestSession(t, "drain-below-preflight")

	const dur, sid = "dur-below-preflight", "sid"
	cfg := realDrainConsumer(t, sess, dur, "foo")
	d := addTestDrain(sess, sid, dur, "foo", 2)
	sess.mu.Lock()
	d.cc = cfg
	d.removalMarked = true
	sess.mu.Unlock()

	// The provisioning entry point itself, with no processSubs above it.
	cc, sub, _, err := sess.processJSConsumer(c, recordTx{}, "foo", sid, "foo", 2, false, false, 0, false)
	if err == nil {
		t.Fatal("provisioning under a held sid must fail: the drain owns it exclusively, and " +
			"a second durable on the same filter would deliver every new message twice")
	}
	if cc != nil || sub != nil {
		t.Fatalf("a refused provision must return nothing, got cc=%v sub=%v", cc, sub)
	}

	sess.mu.Lock()
	stillDraining, live := sess.drains[sid], sess.cons[sid]
	sess.mu.Unlock()
	if stillDraining != d {
		t.Fatal("the held drain must survive a refused provision")
	}
	if live != nil {
		t.Fatal("a refused provision must install no consumer membership (I7)")
	}
	sess.mu.Lock()
	marked := d.removalMarked
	sess.mu.Unlock()
	if !marked {
		t.Fatal("the outstanding removal must be untouched")
	}
}
