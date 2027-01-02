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
	"slices"
	"testing"
)

// TestForkRepairRefusedFilterIsCountedAsAConflictAndTheMergeCompletes pins the RESIDUAL
// rather than a hoped-for convergence.
//
// mergeForkedGrantLocked appends a refused change to tally.conflicts and CONTINUES. The merge
// therefore completes and is applied by the client's own accept save, after which the capsule's
// anchor no longer authorizes another merge, so the refused filter is never re-attempted through it.
//
// Asserting the tally is what makes this evidence rather than a restatement: a merge that
// ABORTED on the refusal would leave the capsule unconsumed and could legitimately be
// retried, and that is the shape this test rules out. The second filter is there so
// "completed" is observable: a merge that stopped at the refusal would never apply it.
func TestForkRepairRefusedFilterIsCountedAsAConflictAndTheMergeCompletes(t *testing.T) {
	t.Parallel()
	const held, dur = "f/held", "notretried-dur"
	const other = "f/other"
	sess := &mqttSession{subs: map[string]byte{}}
	sess.mu.Lock()
	testInstallDrain(sess, held, testPersistedDrain(dur))
	// The checkpoint the acceptance carries owes the client a delivery only this durable can offer.
	sess.forkCk = &mqttQoS1Checkpoint{E: []mqttQoS1CheckpointEntry{
		{D: mqttQoS1CkOpen, P: 9, N: testQoS1CkNonce('p'), U: dur, Q: 7},
	}}
	sess.mu.Unlock()

	survivorSnap := &mqttGrantSnap{filters: map[string]mqttGrantEntry{
		held:  {sids: map[string]mqttSidState{held: {drain: testPersistedDrain(dur)}}},
		other: {},
	}}

	// EVERY change carries a BASE equal to the survivor's own entry, and that is
	// load-bearing rather than fixture noise. mqttSurvivorDecidedGrant counts a filter as a
	// conflict whenever the survivor's grant differs from the base, BEFORE
	// applyGrantChangeLocked is ever called — so a nil base makes the held filter a conflict
	// for a reason that has nothing to do with the refusal, and the test then passes against a
	// build that refuses nothing at all. A mutation caught exactly that.
	heldBase := &mqttGrantEntry{sids: map[string]mqttSidState{held: {drain: testPersistedDrain(dur)}}}
	otherBase := &mqttGrantEntry{}
	g := &mqttForkedGrant{changes: []mqttGrantChange{
		// Refused: a membership with no consumer of its own drops the survivor's drain, and with it
		// the only route to the delivery the checkpoint owes.
		{filter: held, base: heldBase, ours: &mqttGrantEntry{
			mqttGrantTerms: mqttGrantTerms{present: true, qos: 1},
		}},
		// Independently applicable, and nothing about it touches a drain.
		{filter: other, base: otherBase, ours: &mqttGrantEntry{
			mqttGrantTerms: mqttGrantTerms{present: true, qos: 1},
			sids:           map[string]mqttSidState{other: {con: testConsumerConfig("other-dur")}},
		}},
	}}

	// The premise, asserted rather than assumed: neither filter may be counted a conflict by
	// the survivor-decided check, or the tally below says nothing about the refusal.
	heldSurvivor := survivorSnap.filters[held]
	otherSurvivor := survivorSnap.filters[other]
	if mqttSurvivorDecidedGrant(&heldSurvivor, heldBase) {
		t.Fatal("the survivor must be UNDECIDED about the held filter, or its conflict count " +
			"comes from the grant comparison instead of from the refusal under test")
	}
	if mqttSurvivorDecidedGrant(&otherSurvivor, otherBase) {
		t.Fatal("the survivor must be UNDECIDED about the other filter, or it can never apply")
	}

	sess.mu.Lock()
	tally := sess.mergeForkedGrantLocked(g, survivorSnap)
	_, heldInSubs := sess.subs[held]
	_, otherInSubs := sess.subs[other]
	stillDraining := sess.drains[held] != nil
	sess.mu.Unlock()

	if !slices.Contains(tally.conflicts, held) {
		t.Errorf("the refused filter must be COUNTED as a conflict, got conflicts=%v", tally.conflicts)
	}
	if !slices.Contains(tally.applied, other) {
		t.Errorf("the merge must COMPLETE and apply the other filter — a merge that aborted "+
			"on the refusal would leave the capsule unconsumed and retryable, which is "+
			"precisely the convergence this residual says does not exist. applied=%v",
			tally.applied)
	}
	if !stillDraining {
		t.Error("the survivor's drain must stand: the refused change is undone whole")
	}
	if heldInSubs {
		t.Error("the refused filter must not reach the membership map")
	}
	if !otherInSubs {
		t.Error("the applicable filter must reach the membership map")
	}
}
