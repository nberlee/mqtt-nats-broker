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

package mqtt

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// A delivery sent alone whose acquisition loses only to stale expectations keeps its place in the
// subscription's order, as a flush's batched one does: admitted and unsent it holds nothing back, so
// giving up would send every later delivery ahead of it.

// testPastAcquireBudget is a number of lost attempts only the contention extension outlasts.
const testPastAcquireBudget = mqttForegroundAcquireAttempts + 4

// testCountExtensions counts the contention extensions of sess's deliveries.
func testCountExtensions(t *testing.T, sess *mqttSession) *atomic.Int32 {
	t.Helper()
	var n atomic.Int32
	mqttTestAdmissionExtendedHook.Set(func(s *mqttSession, _ int) {
		if s == sess {
			n.Add(1)
		}
	})
	t.Cleanup(func() { mqttTestAdmissionExtendedHook.Set(nil) })
	return &n
}

// testAwaitAttempts waits until seen has counted n attempts.
func testAwaitAttempts(t *testing.T, seen *atomic.Int32, n int32) {
	t.Helper()
	checkFor(t, 20*time.Second, 5*time.Millisecond, func() error {
		if got := seen.Load(); got < n {
			return fmt.Errorf("%d attempts were made, want %d", got, n)
		}
		return nil
	})
}

func TestAcquisitionContentionKeepsTheSubscriptionsOrder(t *testing.T) {
	rig := newTestAdmissionContentionRig(t, "aq-order")
	const lost = testPastAcquireBudget
	seen := rig.contend(t, "op-acquire-publish", lost, 0)
	rig.publish(t, 0)
	testAwaitAttempts(t, seen, 1) // m0 is acquired alone, and the others are offered behind it
	rig.publish(t, 1)
	rig.publish(t, 2)
	for i := 0; i < 3; i++ {
		rig.checkPub(t, fmt.Sprintf("m%d", i))
	}
	if n := rig.extend.Load(); n < lost-mqttForegroundAcquireAttempts {
		t.Fatalf("the acquisition was extended %d time(s), want at least %d", n, lost-mqttForegroundAcquireAttempts)
	}
	if n := rig.waits.Load(); n < lost {
		t.Fatalf("%d contention waits spaced %d lost attempts", n, lost)
	}
}

// testOnAcquiredRegister runs act before the commit of each single acquisition of sess, handing it the
// attempt's number and the register the attempt installs its token on, as it stands.
func testOnAcquiredRegister(t *testing.T, sess *mqttSession, act func(n int32, subj string, seq uint64, cur *mqttInflightRecord)) *atomic.Int32 {
	t.Helper()
	var seen atomic.Int32
	testPresendFor(t, sess, "op-acquire-publish", _EMPTY_, func(at *mqttAuthorityTransition) {
		n := seen.Add(1)
		for _, m := range at.Extra {
			if cur, smsg, err := sess.asm.loadInflightRecord(m.subj); err == nil && cur != nil && smsg != nil {
				act(n, m.subj, smsg.Sequence, cur)
				return
			}
		}
		t.Errorf("fixture: acquisition attempt %d names no register", n)
	})
	return &seen
}

// Each attempt is made from the register as it stands then: one rewritten under every attempt is
// acquired once it is left alone.
func TestAcquisitionExtensionReadsTheRegisterAgain(t *testing.T) {
	rig := newTestAdmissionContentionRig(t, "aq-moved")
	seen := testOnAcquiredRegister(t, rig.sess, func(n int32, subj string, seq uint64, cur *mqttInflightRecord) {
		if n > testPastAcquireBudget {
			return
		}
		if _, err := rig.sess.jsa.storeInflightCAS(subj, seq, cur); err != nil {
			t.Errorf("fixture: rewriting the register under attempt %d: %v", n, err)
		}
	})
	rig.publish(t, 0)
	rig.checkPub(t, "m0")
	if got := seen.Load(); got != testPastAcquireBudget+1 {
		t.Fatalf("the acquisition took %d attempts, want %d", got, testPastAcquireBudget+1)
	}
}

// An extended acquisition ends where its premise does, and nothing is sent on it.
func TestAcquisitionExtensionEndsWithItsPremise(t *testing.T) {
	const at = testPastAcquireBudget
	expectNothing := func(t *testing.T, rig *testAdmissionContentionRig, seen *atomic.Int32) {
		t.Helper()
		rig.publish(t, 0)
		testAwaitAttempts(t, seen, at)
		if _, _, ok := testMQTTReadPacketReady(rig.sr, time.Second); ok {
			t.Fatal("a delivery was transmitted after its acquisition's premise ended")
		}
		if got := seen.Load(); got != at {
			t.Fatalf("%d attempts were made, want none after attempt %d", got, at)
		}
	}
	t.Run("the connection's tenure", func(t *testing.T) {
		rig := newTestAdmissionContentionRig(t, "aq-tenure")
		expectNothing(t, rig, rig.contend(t, "op-acquire-publish", at, at))
	})
	for _, tc := range []struct {
		name string
		move func(cur *mqttInflightRecord)
	}{
		{"the register's free token", func(cur *mqttInflightRecord) {
			cur.ActionToken, cur.ActionClaim, cur.ActionClaimSeq = mqttNewInflightNonce(), cur.Claim, cur.ClaimSeq
		}},
		{"the register's allocation", func(cur *mqttInflightRecord) { cur.Nonce = mqttNewInflightNonce() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newTestAdmissionContentionRig(t, "aq-premise")
			var subject, token atomic.Value
			seen := testOnAcquiredRegister(t, rig.sess, func(n int32, subj string, seq uint64, cur *mqttInflightRecord) {
				if n == at {
					tc.move(cur)
					subject.Store(subj)
					token.Store(cur.ActionToken)
				}
				if _, err := rig.sess.jsa.storeInflightCAS(subj, seq, cur); err != nil {
					t.Errorf("fixture: rewriting the register under attempt %d: %v", n, err)
				}
			})
			expectNothing(t, rig, seen)
			cur, _, err := rig.sess.asm.loadInflightRecord(subject.Load().(string))
			if err != nil || cur == nil || cur.ActionToken != token.Load().(string) {
				t.Fatalf("the register's token is not the other holder's any more: %+v (%v)", cur, err)
			}
		})
	}
}

// Every section of a delivery callback is extended, whichever way the callback reached it.
func TestAcquisitionExtensionCoversEveryCallbackSection(t *testing.T) {
	lose := func(r *testStopRig, landed int) {
		r.hooks(func(op string, n int, _ *mqttAuthorityTransition) {
			if op == "op-acquire-publish" && n > landed && n <= landed+testPastAcquireBudget {
				r.stale()
			}
		}, nil)
	}
	requireExtended := func(t *testing.T, r *testStopRig, extended *atomic.Int32) {
		t.Helper()
		if got, want := extended.Load(), int32(testPastAcquireBudget-mqttForegroundAcquireAttempts); got < want {
			t.Fatalf("the acquisition was extended %d time(s), want at least %d", got, want)
		}
		r.expectNothingStarted("fixture", "op-none")
	}
	t.Run("a retransmission on the client's next connection", func(t *testing.T) {
		r := newTestStopRigAckWait(t, "aq-retx", 1, 3*time.Second)
		extended := testCountExtensions(t, r.ss)
		lose(r, 1)
		r.publish(2, 0)
		r.checkPub("m0", false, false) // left unanswered
		r.detach()
		r.connectSubscriber(true)
		flags, pi, _, payload := r.getPub()
		if string(payload) != "m0" || flags&mqttPubFlagDup == 0 {
			t.Fatalf("received %q with flags %x, want m0 with DUP", payload, flags)
		}
		r.answer(pi)
		requireExtended(t, r, extended)
	})
	t.Run("a shared QoS 1 delivery", func(t *testing.T) {
		r := testSharedStopRig(t, "aq-shared", 1)
		extended := testCountExtensions(t, r.ss)
		lose(r, 0)
		r.publish(1, 0)
		testSharedReadOnce(t, r, "m0", true)
		requireExtended(t, r, extended)
	})
}

// A section without a delivery callback's lifecycle has an owner that retries it: it keeps the budget.
func TestAcquisitionWithoutACallbackKeepsItsBudget(t *testing.T) {
	e, _, tok, pi := testAcquireEnv(t, "aq-nolife")
	extended := testCountExtensions(t, e.sess)
	var attempts atomic.Int32
	testSetTransitionCommit(t, e, func(tr *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
		if testAcquisitionTokenOf(tr) != tok.token || attempts.Add(1) > testPastAcquireBudget {
			return send()
		}
		return 0, ApiErrors[JSStreamWrongLastSequenceErrF]
	})
	if e.sess.acquirePublishAction(e.c, pi, &tok) {
		t.Fatal("the acquisition landed although every attempt of its budget was lost")
	}
	if got := attempts.Load(); got != mqttForegroundAcquireAttempts || extended.Load() != 0 {
		t.Fatalf("%d attempts and %d extensions, want the budget %d and none", got, extended.Load(), mqttForegroundAcquireAttempts)
	}
}
