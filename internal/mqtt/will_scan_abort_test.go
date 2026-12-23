//go:build mqtt_fulltests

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

// When a failed read of a delayed Will's evidence ends the claim scan's pass, and when
// evidence that settles nothing must not.

package mqtt

import (
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
)

// testEvidenceReads answers every authority read of as with status and records whose it was.
func testEvidenceReads(as *mqttAccountSessionManager, status mqttOutboundLoadStatus) func() []string {
	var mu sync.Mutex
	var read []string
	as.mu.Lock()
	as.testAnchorEvidenceLoad = func(clientID string) mqttAuthorityLoad {
		mu.Lock()
		defer mu.Unlock()
		read = append(read, clientID)
		return mqttAuthorityLoad{status: status}
	}
	as.mu.Unlock()
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(read)
	}
}

// testSeedDueWill stores a due record of clientID, pending, or publishing under a dead
// broker's lapsed lease.
func testSeedDueWill(t *testing.T, as *mqttAccountSessionManager, clientID string, state mqttWillState) string {
	t.Helper()
	willID, err := mqttWillToken(1, 1)
	if err != nil {
		t.Fatal(err)
	}
	rec := testWillFor(as, clientID, willID, time.Now().Add(-time.Second).UnixNano(), 1)
	if state == mqttWillPublishing {
		rec.State = mqttWillPublishing
		rec.ClaimOwner = "a-dead-broker"
		rec.ClaimUntil = time.Now().Add(-time.Hour).UnixNano()
	}
	subject, _ := testSeedWill(t, as, rec)
	return subject
}

// testRequireUnlicensed fails unless every record still stands and carries no decision.
func testRequireUnlicensed(t *testing.T, as *mqttAccountSessionManager, subjects ...string) {
	t.Helper()
	for _, subject := range subjects {
		if cur, _ := testReloadWill(t, as, subject); cur == nil || cur.Decision != mqttWillDecisionUnset {
			t.Fatalf("a record whose evidence was not read must stand undecided, got %+v", cur)
		}
	}
}

// A failed read of one due record's evidence ends the pass, from each of the two arms that
// claim a record. With one record the pass ends either way, so each case seeds two. The next
// pass reaches the other one: the claim put the first behind it, under a lease.
func TestAFailedEvidenceReadEndsTheWillScanPass(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state mqttWillState
	}{
		{"due pending records", mqttWillPending},
		{"publishing records whose lease lapsed", mqttWillPublishing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withLongWillScan(t)
			a, _ := testNewTeardownEnv(t)
			first := testSeedDueWill(t, a.asm, "first", tc.state)
			second := testSeedDueWill(t, a.asm, "second", tc.state)
			reads := testEvidenceReads(a.asm, mqttOutboundIndeterminate)

			a.asm.scanWillOutbox(a.s)
			if got := reads(); !slices.Equal(got, []string{"first"}) {
				t.Fatalf("a failed evidence read must end the pass: it read the evidence of %q, want only the first record's", got)
			}
			a.asm.scanWillOutbox(a.s)
			if got := reads(); !slices.Equal(got, []string{"first", "second"}) {
				t.Fatalf("the next pass must reach the record behind the failed one: evidence read of %q", got)
			}
			testRequireUnlicensed(t, a.asm, first, second)
		})
	}
}

// Evidence that was answered and settles nothing defers its own record only. Ending the pass
// there would let one client's corrupt authority delay every other client's Will.
func TestUnsettledEvidenceDoesNotEndTheWillScanPass(t *testing.T) {
	withLongWillScan(t)
	a, _ := testNewTeardownEnv(t)
	first := testSeedDueWill(t, a.asm, "first", mqttWillPending)
	second := testSeedDueWill(t, a.asm, "second", mqttWillPending)
	reads := testEvidenceReads(a.asm, mqttOutboundCorrupt)

	a.asm.scanWillOutbox(a.s)
	if got := reads(); !slices.Equal(got, []string{"first", "second"}) {
		t.Fatalf("a corrupt authority must defer its own record only: evidence read of %q, want both records'", got)
	}
	testRequireUnlicensed(t, a.asm, first, second)
}

// The registry read that settles a retired lifecycle is evidence too: its failure ends the
// pass, and a corrupt shard defers the record.
func TestAFailedRegistryReadIsAFailedEvidenceRead(t *testing.T) {
	withLongWillScan(t)
	a, _ := testNewTeardownEnv(t)
	willID, err := mqttWillToken(1, 1)
	if err != nil {
		t.Fatal(err)
	}
	rec := testWillFor(a.asm, "registry", willID, time.Now().UnixNano(), 1)
	testEvidenceReads(a.asm, mqttOutboundAbsent)
	if v, _ := a.asm.decideFromAnchor(rec); v != mqttAnchorDefer {
		t.Fatalf("fixture: an unretired lifecycle reads verdict %d, want %d", v, mqttAnchorDefer)
	}

	shard := mqttLifecycleRegistrySubject(mqttLifecycleRegistryShardFor(getHash("registry")))
	hook := func(_, subject string) error {
		if subject == shard {
			return errors.New("test: the registry read failed")
		}
		return nil
	}
	mqttTestLoadLastMsgHookV.Store(&hook)
	t.Cleanup(func() { mqttTestLoadLastMsgHookV.Store(nil) })
	if v, _ := a.asm.decideFromAnchor(rec); v != mqttAnchorDeferPass {
		t.Fatalf("a failed registry read reads verdict %d, want %d", v, mqttAnchorDeferPass)
	}
}
