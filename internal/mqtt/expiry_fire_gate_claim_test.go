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

package mqtt

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// A fired session expiry keeps its pending entry installed until it claims the client-ID
// gate, and consumes it in the same critical section (issue #222). These tests pin each
// outcome of that claim. They are serial: the fire seams and the retry knob are
// process-global.

// testExpiryEntry reads the installed expiry entry for hash.
func testExpiryEntry(asm *mqttAccountSessionManager, hash string) (*time.Timer, uint64, bool) {
	asm.mu.Lock()
	defer asm.mu.Unlock()
	t, ok := asm.pendingExpiries[hash]
	return t.timer, t.token, ok
}

// testInstallExpiryEntry installs an entry whose timer never fires on its own, so the test
// drives every callback itself.
func testInstallExpiryEntry(asm *mqttAccountSessionManager, hash string, token uint64) *time.Timer {
	tm := time.NewTimer(time.Hour)
	asm.mu.Lock()
	asm.pendingExpiries[hash] = mqttPendingExpiry{timer: tm, token: token}
	asm.mu.Unlock()
	return tm
}

// testParkExpiryFireOnce runs fn once, inside the fire for hash, after it resolved its session
// and captured its tracker and before it takes a lease or the gate.
func testParkExpiryFireOnce(t *testing.T, hash string, fn func()) {
	t.Helper()
	done := false
	hook := func(h string) {
		if h != hash || done {
			return
		}
		done = true
		fn()
	}
	mqttTestExpiryFireResolvedHookV.Store(&hook)
	t.Cleanup(func() { mqttTestExpiryFireResolvedHookV.Store(nil) })
}

// testShortExpiryFireRetry makes a fire's retry run within the test.
func testShortExpiryFireRetry(t *testing.T) {
	t.Helper()
	prev := mqttExpiryFireRetry.Get()
	mqttExpiryFireRetry.Set(20 * time.Millisecond)
	t.Cleanup(func() { mqttExpiryFireRetry.Set(prev) })
}

// testJoinExpiryFires counts the expiry fires for hash in flight from here on, and makes the
// test's cleanup wait for them before the rig and its store go down. A retried fire runs on
// its own timer goroutine and writes the generation's release after the record is gone, so a
// test that is done once the record is absent would otherwise tear the store down under that
// write. A deadline still armed when the test ends is cancelled first, so none fires later.
// Serial: the fire hooks are process-global.
func testJoinExpiryFires(t *testing.T, as *mqttAccountSessionManager, idHash string) {
	t.Helper()
	var inflight atomic.Int64
	entry := func(h string, _ uint64) {
		if h == idHash {
			inflight.Add(1)
		}
	}
	exit := func(h string, _ uint64) {
		if h == idHash {
			inflight.Add(-1)
		}
	}
	prevEntry := mqttTestExpiryFireEntryHookV.Swap(&entry)
	prevExit := mqttTestExpiryFireExitHookV.Swap(&exit)
	t.Cleanup(func() {
		mqttTestExpiryFireEntryHookV.Store(prevEntry)
		mqttTestExpiryFireExitHookV.Store(prevExit)
	})
	// Registered after the hooks' restore, so it runs before it.
	t.Cleanup(func() {
		as.cancelSessionExpiry(idHash)
		deadline := time.Now().Add(10 * time.Second)
		for inflight.Load() != 0 {
			if time.Now().After(deadline) {
				t.Errorf("an expiry fire for the test's session did not return within 10s")
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
}

// A fire that meets a held gate keeps its deadline: the same entry, under the same token, is
// re-armed for a retry, and once the gate is released the retry expires the due session. The
// close holds the gate across its Will handling right after it arms the timer, so dropping the
// deadline here left an overdue session to the periodic sweep.
//
// Mutations: consuming the entry at resolution (no entry left to re-arm), or a deferred claim
// that returns without re-arming.
func TestMQTTExpiryFireMeetingAHeldGateKeepsItsDeadline(t *testing.T) {
	testShortExpiryFireRetry(t)
	e, token := testOwnedExpiringEnv(t, "client-expiry-held-gate", "expiry.heldgate")
	hash := e.sess.idHash
	testJoinExpiryFires(t, e.asm, hash)
	before, _, _ := testExpiryEntry(e.asm, hash)
	if err := e.asm.lockSession(e.sess, nil); err != nil {
		t.Fatalf("fixture: take the gate as the closing teardown holds it: %v", err)
	}

	e.asm.expireSessionFired(e.s, hash, token)

	tm, got, ok := testExpiryEntry(e.asm, hash)
	if !ok || got != token {
		e.asm.unlockSession(e.sess)
		t.Fatalf("a fire meeting a held gate must keep its own entry installed: present=%v token=%d, want %d", ok, got, token)
	}
	if tm == before {
		e.asm.unlockSession(e.sess)
		t.Fatal("a fire meeting a held gate must re-arm its entry for a retry, not leave the fired timer in place")
	}
	if !e.resident() {
		e.asm.unlockSession(e.sess)
		t.Fatal("a fire meeting a held gate must not act on the session")
	}
	e.asm.unlockSession(e.sess)

	for deadline := time.Now().Add(5 * time.Second); e.resident() || e.recordPresent(t); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the retried expiry never expired the due session once the gate was released")
		}
	}
}

// A fire whose entry was replaced before it claimed the gate yields to the replacement: a
// newer close's deadline, with its own timer and token, survives, and so does the session.
//
// Mutation: a claim that checks only presence, not the fire's own token.
func TestMQTTExpiryFireYieldsToAReplacementInstalledBeforeItsClaim(t *testing.T) {
	e, tokenA := testOwnedExpiringEnv(t, "client-expiry-replaced", "expiry.replaced")
	hash := e.sess.idHash
	var timerB *time.Timer
	var tokenB uint64
	testParkExpiryFireOnce(t, hash, func() {
		e.asm.scheduleSessionExpiry(e.s, hash, time.Hour)
		timerB, tokenB, _ = testExpiryEntry(e.asm, hash)
	})

	e.asm.expireSessionFired(e.s, hash, tokenA)

	tm, got, ok := testExpiryEntry(e.asm, hash)
	if !ok || tm != timerB || got != tokenB {
		t.Fatalf("a replaced fire must leave the replacement installed: present=%v token=%d (want %d), same timer=%v",
			ok, got, tokenB, tm == timerB)
	}
	if !e.resident() {
		t.Fatal("a fire whose deadline was replaced before its claim expired the session against the replacement's terms")
	}
	e.asm.cancelSessionExpiry(hash)
}

// A fire that finds its incarnation retiring retries only a deadline that is still its own. A
// re-mint's CONNECT, or a newer close, owns the deadline afterwards; overwriting it would hand a
// fresh session a one-second expiry, and the retry would then destroy a session that had just
// connected. With its own entry still installed, the fire re-arms that entry under its token.
//
// Mutation: a lease-refusal retry that re-arms unconditionally.
func TestMQTTExpiryFireRefusedByARetiringIncarnationRetriesOnlyItsOwnDeadline(t *testing.T) {
	for _, tc := range []struct {
		name     string
		replaced bool
	}{{"a replacement survives", true}, {"its own entry is re-armed", false}} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewInflightEnv(t, "lease-expiry-retiring")
			hash := e.sess.idHash
			e.sess.mu.Lock()
			e.sess.c = nil
			e.sess.mu.Unlock()
			e.asm.mu.Lock()
			e.asm.sessByHash[hash] = e.sess
			e.asm.mu.Unlock()
			own := testInstallExpiryEntry(e.asm, hash, 1)
			var fresh *time.Timer
			// The re-mint happens under the fire, after it captured its tracker, so its lease
			// acquisition is refused.
			testParkExpiryFireOnce(t, hash, func() {
				if err := e.sess.clear(true); err != nil && !errors.Is(err, errMQTTClearSuperseded) {
					t.Errorf("the fixture's re-mint must run: %v", err)
				}
				if tc.replaced {
					fresh = testInstallExpiryEntry(e.asm, hash, 99)
				}
			})

			e.asm.expireSessionFired(e.s, hash, 1)

			tm, got, ok := testExpiryEntry(e.asm, hash)
			defer e.asm.cancelSessionExpiry(hash)
			if tc.replaced {
				if !ok || tm != fresh || got != 99 {
					t.Fatalf("a fire refused by a retiring incarnation replaced the fresh deadline: present=%v token=%d", ok, got)
				}
				return
			}
			if !ok || got != 1 || tm == own {
				t.Fatalf("a fire refused by a retiring incarnation must re-arm its own entry: present=%v token=%d re-armed=%v",
					ok, got, tm != own)
			}
		})
	}
}

// An entry still installed behind a bound client, with the gate free, was installed after the
// CONNECT's cancel by a writer that holds no gate. The fire drops it rather than retry once a
// second for the connection's life; the connection's own close arms the next deadline.
//
// Mutation: re-arming instead of dropping.
func TestMQTTExpiryFireDropsAnEntryInstalledBehindABoundClient(t *testing.T) {
	e := testNewInflightEnv(t, "lease-expiry-bound")
	hash := e.sess.idHash
	e.sess.mu.Lock()
	e.sess.c = e.c
	e.sess.mu.Unlock()
	e.asm.mu.Lock()
	e.asm.sessions[e.sess.id] = e.sess
	e.asm.sessByHash[hash] = e.sess
	e.asm.mu.Unlock()
	testInstallExpiryEntry(e.asm, hash, 1)

	e.asm.expireSessionFired(e.s, hash, 1)

	// Still bound while asserting: the outcome is about a bound client behind a free gate.
	if _, _, ok := testExpiryEntry(e.asm, hash); ok {
		e.asm.cancelSessionExpiry(hash)
		t.Fatal("a fire behind a bound client must drop its entry, not re-arm it")
	}
	e.asm.mu.Lock()
	resident := e.asm.sessions[e.sess.id] == e.sess
	_, held := e.asm.sessLocked[e.sess.id]
	e.asm.mu.Unlock()
	if !resident || held {
		t.Fatalf("a fire behind a bound client must leave the session alone: resident=%v gate held=%v", resident, held)
	}
	e.sess.mu.Lock()
	e.sess.c = nil
	e.sess.mu.Unlock()
}

// A fire that claims the gate expires only a session that is overdue by the one definition. A
// session that never expires, and one with no disconnect stamp (a close parked on an unresolved
// write keeps its stamp in the parked action), are never due here, whatever installed the timer.
//
// Mutations: counting a never-expire session as due; counting an unstamped one as due.
func TestMQTTExpiryFireExpiresOnlyAnOverdueSession(t *testing.T) {
	for _, tc := range []struct {
		name     string
		cid      string
		stamp    func(int64) int64
		interval uint32
	}{
		{"never-expire", "client-expiry-never", func(at int64) int64 { return at }, mqttSessionNeverExpire},
		{"unstamped", "client-expiry-unstamped", func(int64) int64 { return 0 }, 60},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, token := testOwnedExpiringEnv(t, tc.cid, "expiry.notdue")
			hash := e.sess.idHash
			e.sess.mu.Lock()
			e.sess.disconnectedAt = tc.stamp(e.sess.disconnectedAt)
			e.sess.expiryInterval = tc.interval
			gen := e.sess.gen
			e.sess.mu.Unlock()

			e.asm.expireSessionFired(e.s, hash, token)

			e.sess.mu.Lock()
			genAfter := e.sess.gen
			e.sess.mu.Unlock()
			if !e.resident() || genAfter != gen || !e.recordPresent(t) {
				t.Fatalf("a fire expired a session that is not due: resident=%v generation kept=%v record=%v",
					e.resident(), genAfter == gen, e.recordPresent(t))
			}
		})
	}
}
