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
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// testKickRetryDelays sets the prompt drive's retry backoff for the test's span.
func testKickRetryDelays(t *testing.T, lo, hi time.Duration) {
	t.Helper()
	plo, phi := mqttRecoveryKickRetryMin.Get(), mqttRecoveryKickRetryMax.Get()
	mqttRecoveryKickRetryMin.Set(lo)
	mqttRecoveryKickRetryMax.Set(hi)
	t.Cleanup(func() {
		mqttRecoveryKickRetryMin.Set(plo)
		mqttRecoveryKickRetryMax.Set(phi)
	})
}

// testKickState returns a copy of one key's standing, and whether the set holds it.
func testKickState(as *mqttAccountSessionManager, id, epoch, gen string) (mqttRecoveryKickState, bool) {
	rk := &as.recoveryKick
	rk.mu.Lock()
	defer rk.mu.Unlock()
	st := rk.keys[mqttRecoveryKickKey{id: id, epoch: epoch, gen: gen}]
	if st == nil {
		return mqttRecoveryKickState{}, false
	}
	return *st, true
}

// testChargeOnly scripts every visit of gen as charged and every other root as Gone.
func testChargeOnly(t *testing.T, e *testOutboundEnv, gens ...string) {
	t.Helper()
	t.Cleanup(setMQTTTestRecoveryKickVisitOutcome(func(id, gen string) mqttRecoveryVisitOutcome {
		for _, g := range gens {
			if id == e.id && gen == g {
				return mqttRecoveryVisitCharged
			}
		}
		return mqttRecoveryVisitGone
	}))
}

// TestAnExhaustedKickRetriesItsRootAfterItsBackoff: a root whose allowance runs out stays in the set,
// waiting, and is served again after a backoff that doubles from the minimum and stays at the
// maximum once it reaches it, instead of being handed to the periodic pass (issue #211).
func TestAnExhaustedKickRetriesItsRootAfterItsBackoff(t *testing.T) {
	t.Cleanup(setMQTTSessionExpirySweepInterval(time.Hour))
	e, done := testNewEnv(t, "kick-retry-backoff")
	defer done()
	testKickRetryDelays(t, 20*time.Millisecond, 80*time.Millisecond)
	var mu sync.Mutex
	var lastVisit time.Time
	t.Cleanup(setMQTTTestRecoveryKickVisitOutcome(func(id, gen string) mqttRecoveryVisitOutcome {
		if id != e.id || gen != testGen {
			return mqttRecoveryVisitGone
		}
		mu.Lock()
		lastVisit = time.Now()
		mu.Unlock()
		return mqttRecoveryVisitCharged
	}))
	var delays []time.Duration
	var misplaced []string
	turnEnd := func(id, gen string) {
		if id != e.id || gen != testGen {
			return
		}
		end := time.Now()
		if st, ok := testKickState(e.asm, e.id, e.epoch, testGen); ok && st.retryWait {
			mu.Lock()
			delays = append(delays, st.retryBackoff)
			// The DEADLINE the worker schedules from must be this delay after the exhaustion's
			// bookkeeping, which falls between the allowance's last visit and this turn's end.
			if st.notBefore.Before(lastVisit.Add(st.retryBackoff)) || st.notBefore.After(end.Add(st.retryBackoff)) {
				misplaced = append(misplaced, fmt.Sprintf("not-before %v outside [%v, %v] for delay %v",
					st.notBefore, lastVisit.Add(st.retryBackoff), end.Add(st.retryBackoff), st.retryBackoff))
			}
			mu.Unlock()
		}
	}
	prev := mqttTestRecoveryKickTurnEndV.Swap(&turnEnd)
	t.Cleanup(func() { mqttTestRecoveryKickTurnEndV.Store(prev) })

	e.asm.kickRecoveryRoot(e.id, e.epoch, testGen)
	checkFor(t, 20*time.Second, 2*time.Millisecond, func() error {
		mu.Lock()
		defer mu.Unlock()
		if len(delays) < 4 {
			return fmt.Errorf("%d retries armed, want 4", len(delays))
		}
		return nil
	})
	mu.Lock()
	got := append([]time.Duration(nil), delays[:4]...)
	bad := append([]string(nil), misplaced...)
	mu.Unlock()
	if len(bad) != 0 {
		t.Fatalf("the retry deadline does not follow the reported delay: %q", bad)
	}
	want := []time.Duration{20 * time.Millisecond, 40 * time.Millisecond, 80 * time.Millisecond, 80 * time.Millisecond}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("retry delays %v, want %v (doubling from the minimum, capped at the maximum)", got, want)
		}
	}
}

// TestAnExhaustedKickConcludesOnALaterRetry: the retry is a real visit: a root that concludes on the
// first visit of its retry leaves the set.
func TestAnExhaustedKickConcludesOnALaterRetry(t *testing.T) {
	t.Cleanup(setMQTTSessionExpirySweepInterval(time.Hour))
	e, done := testNewEnv(t, "kick-retry-concludes")
	defer done()
	testKickRetryDelays(t, 20*time.Millisecond, 20*time.Millisecond)
	outcomes := testRecordKickOutcomes(t, e.id)
	var visits atomic.Int32
	t.Cleanup(setMQTTTestRecoveryKickVisitOutcome(func(id, gen string) mqttRecoveryVisitOutcome {
		if id != e.id || gen != testGen {
			return mqttRecoveryVisitGone
		}
		if visits.Add(1) == mqttRecoveryKickMaxVisits+1 {
			return mqttRecoveryVisitGone
		}
		return mqttRecoveryVisitCharged
	}))

	e.asm.kickRecoveryRoot(e.id, e.epoch, testGen)
	testAwaitKickIdle(t, e.asm, e.id, e.epoch, testGen)
	if ch, _, gone := outcomes.get(testGen); ch != mqttRecoveryKickMaxVisits || gone != 1 {
		t.Fatalf("the root left after %d charged and %d gone visits, want %d charged then 1 gone on its retry",
			ch, gone, mqttRecoveryKickMaxVisits)
	}
}

// TestAFreshKickMakesARetryWaitingRootDueNow: a kick of a root WAITING for its retry serves it at
// once, waking a worker asleep on that retry's not-before; a kick of a root that is not waiting (being
// visited, or in a foreground-refusal backoff after an exhaustion) changes nothing about it.
func TestAFreshKickMakesARetryWaitingRootDueNow(t *testing.T) {
	t.Cleanup(setMQTTSessionExpirySweepInterval(time.Hour))

	t.Run("waiting", func(t *testing.T) {
		e, done := testNewEnv(t, "kick-retry-due")
		defer done()
		testKickRetryDelays(t, time.Hour, time.Hour)
		outcomes := testRecordKickOutcomes(t, e.id)
		testChargeOnly(t, e, testGen)
		asleep := make(chan time.Duration, 16)
		sleep := func(wait time.Duration) {
			select {
			case asleep <- wait:
			default:
			}
		}
		prev := mqttTestRecoveryKickSleepV.Swap(&sleep)
		t.Cleanup(func() { mqttTestRecoveryKickSleepV.Store(prev) })
		e.asm.kickRecoveryRoot(e.id, e.epoch, testGen)
		// The initial kick's wake may still be buffered when the worker first sleeps on the hour-long
		// retry; it then wakes at once and sleeps again. The SECOND long sleep proves that wake was
		// consumed, so only the promotion's own wake can bring the visit before the deadline.
		deadline := time.After(10 * time.Second)
		for long := 0; long < 2; {
			select {
			case w := <-asleep:
				if w > 30*time.Minute {
					long++
				}
			case <-deadline:
				t.Fatal("the worker never went to sleep twice on the retry")
			}
		}
		e.asm.kickRecoveryRoot(e.id, e.epoch, testGen)
		checkFor(t, 10*time.Second, 2*time.Millisecond, func() error {
			if ch, _, _ := outcomes.get(testGen); ch < 2*mqttRecoveryKickMaxVisits {
				return fmt.Errorf("%d charged visits, want %d", ch, 2*mqttRecoveryKickMaxVisits)
			}
			return nil
		})
	})

	t.Run("being visited", func(t *testing.T) {
		e, done := testNewEnv(t, "kick-retry-visiting")
		defer done()
		testKickRetryDelays(t, 20*time.Millisecond, 20*time.Millisecond)
		outcomes := testRecordKickOutcomes(t, e.id)
		inVisit, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		t.Cleanup(func() { once.Do(func() { close(release) }) })
		var visits atomic.Int32
		t.Cleanup(setMQTTTestRecoveryKickVisitOutcome(func(id, gen string) mqttRecoveryVisitOutcome {
			if id != e.id || gen != testGen {
				return mqttRecoveryVisitGone
			}
			if visits.Add(1) == mqttRecoveryKickMaxVisits+1 {
				close(inVisit)
				<-release
			}
			return mqttRecoveryVisitCharged
		}))
		// The charged visits counted when the SECOND exhaustion re-arms, before any later retry runs.
		atSecond := make(chan int, 1)
		turnEnd := func(id, gen string) {
			if id != e.id || gen != testGen {
				return
			}
			if st, ok := testKickState(e.asm, e.id, e.epoch, testGen); ok && st.retryWait && st.exhaustions == 2 {
				ch, _, _ := outcomes.get(testGen)
				select {
				case atSecond <- ch:
				default:
				}
			}
		}
		prev := mqttTestRecoveryKickTurnEndV.Swap(&turnEnd)
		t.Cleanup(func() { mqttTestRecoveryKickTurnEndV.Store(prev) })
		e.asm.kickRecoveryRoot(e.id, e.epoch, testGen)
		select {
		case <-inVisit:
		case <-time.After(10 * time.Second):
			t.Fatal("the automatic retry never visited the root")
		}
		// The retry's first visit is in progress: a kick must not reset its allowance.
		e.asm.kickRecoveryRoot(e.id, e.epoch, testGen)
		once.Do(func() { close(release) })
		var ch int
		select {
		case ch = <-atSecond:
		case <-time.After(10 * time.Second):
			t.Fatal("the retry never exhausted")
		}
		if ch != 2*mqttRecoveryKickMaxVisits {
			t.Fatalf("%d charged visits at the second exhaustion, want %d: a kick during a visit reset its allowance",
				ch, 2*mqttRecoveryKickMaxVisits)
		}
	})

	t.Run("refusal backoff after an exhaustion", func(t *testing.T) {
		e, done := testNewEnv(t, "kick-retry-refused")
		defer done()
		testKickRetryDelays(t, 20*time.Millisecond, 20*time.Millisecond)
		lo, hi := mqttRecoveryKickBackoffMin.Get(), mqttRecoveryKickBackoffMax.Get()
		mqttRecoveryKickBackoffMin.Set(time.Hour)
		mqttRecoveryKickBackoffMax.Set(time.Hour)
		t.Cleanup(func() { mqttRecoveryKickBackoffMin.Set(lo); mqttRecoveryKickBackoffMax.Set(hi) })
		outcomes := testRecordKickOutcomes(t, e.id)
		var visits atomic.Int32
		t.Cleanup(setMQTTTestRecoveryKickVisitOutcome(func(id, gen string) mqttRecoveryVisitOutcome {
			if id != e.id || gen != testGen {
				return mqttRecoveryVisitGone
			}
			// The retry's first visit is charged and its second refused, so the backoff holds a
			// nonzero allowance count a wrongful reset would zero.
			if visits.Add(1) == mqttRecoveryKickMaxVisits+2 {
				return mqttRecoveryVisitRefused
			}
			return mqttRecoveryVisitCharged
		}))
		e.asm.kickRecoveryRoot(e.id, e.epoch, testGen)
		// Wait until the refusal backoff is INSTALLED (the outcome is reported before the requeue).
		var before mqttRecoveryKickState
		checkFor(t, 10*time.Second, 2*time.Millisecond, func() error {
			st, ok := testKickState(e.asm, e.id, e.epoch, testGen)
			if !ok || st.backoff != time.Hour || st.retryWait || st.notBefore.IsZero() {
				return errors.New("the refusal backoff is not installed yet")
			}
			if st.visits != 1 {
				return fmt.Errorf("fixture: the refused retry holds %d charged visits, want 1", st.visits)
			}
			before = st
			return nil
		})
		if _, rf, _ := outcomes.get(testGen); rf != 1 {
			t.Fatalf("fixture: %d refused visits, want 1", rf)
		}
		// In an hour-long refusal backoff, not waiting for a retry: a kick changes nothing.
		e.asm.kickRecoveryRoot(e.id, e.epoch, testGen)
		time.Sleep(300 * time.Millisecond)
		if n := visits.Load(); n != mqttRecoveryKickMaxVisits+2 {
			t.Fatalf("a kick during a refusal backoff made the root due: %d visits, want %d", n, mqttRecoveryKickMaxVisits+2)
		}
		if st, ok := testKickState(e.asm, e.id, e.epoch, testGen); !ok || st.retryWait || !st.notBefore.Equal(before.notBefore) ||
			st.visits != before.visits {
			t.Fatalf("the refused root's standing changed: held %v, %+v, was %+v", ok, st, before)
		}
	})
}

// TestAFullKickSetEvictsARetryWaitingRootForAFreshKick: at the cap, a fresh kick evicts the root
// WAITING for its retry whose not-before is latest, and the drop the summary reports is the evicted
// root; with no waiting root left, the fresh kick is the drop. A root the same ranked call promoted is
// never the candidate.
func TestAFullKickSetEvictsARetryWaitingRootForAFreshKick(t *testing.T) {
	t.Cleanup(setMQTTSessionExpirySweepInterval(time.Hour))
	e, done := testNewEnv(t, "kick-retry-cap")
	defer done()
	testKickRetryDelays(t, time.Hour, 4*time.Hour)
	// The worker is held inside a visit of "fill-0" for the case, so it cannot report (and clear) the
	// drop summary, or take any root, while the admissions below run.
	inFill, releaseFill := make(chan struct{}), make(chan struct{})
	var fillOnce, relOnce sync.Once
	t.Cleanup(func() { relOnce.Do(func() { close(releaseFill) }) })
	t.Cleanup(setMQTTTestRecoveryKickVisitOutcome(func(id, gen string) mqttRecoveryVisitOutcome {
		switch {
		case id == e.id && (gen == "early" || gen == "late"):
			return mqttRecoveryVisitCharged
		case id == e.id && gen == "fill-0":
			fillOnce.Do(func() { close(inFill) })
			<-releaseFill
		}
		return mqttRecoveryVisitGone
	}))
	// "early" exhausts first; "late" exhausts later, so its retry is due later.
	e.asm.kickRecoveryRoot(e.id, e.epoch, "early")
	testAwaitKickRearmed(t, e.asm, e.id, e.epoch, "early")
	e.asm.kickRecoveryRoot(e.id, e.epoch, "late")
	testAwaitKickRearmed(t, e.asm, e.id, e.epoch, "late")
	early, _ := testKickState(e.asm, e.id, e.epoch, "early")
	late, _ := testKickState(e.asm, e.id, e.epoch, "late")
	if !late.notBefore.After(early.notBefore) {
		t.Fatalf("fixture: the later exhaustion is not due later (%v, %v)", early.notBefore, late.notBefore)
	}
	fill := make([]string, 0, mqttRecoveryKickCap-2)
	for i := 0; i < mqttRecoveryKickCap-2; i++ {
		fill = append(fill, fmt.Sprintf("fill-%d", i))
	}
	e.asm.kickRecoveryRoots(e.id, e.epoch, fill...)
	select {
	case <-inFill:
	case <-time.After(10 * time.Second):
		t.Fatal("the worker never entered the filler's visit")
	}
	rk := &e.asm.recoveryKick
	rk.mu.Lock()
	full, dropped := len(rk.keys), rk.capDropped
	rk.mu.Unlock()
	if full != mqttRecoveryKickCap || dropped != 0 {
		t.Fatalf("fixture: %d keys held and %d dropped, want %d and 0", full, dropped, mqttRecoveryKickCap)
	}

	e.asm.kickRecoveryRoot(e.id, e.epoch, "fresh")
	if _, ok := testKickState(e.asm, e.id, e.epoch, "fresh"); !ok {
		t.Fatal("a fresh kick was not admitted at the cap with a retry waiting")
	}
	if _, ok := testKickState(e.asm, e.id, e.epoch, "late"); ok {
		t.Fatal("the waiting retry due latest was not the one evicted")
	}
	if _, ok := testKickState(e.asm, e.id, e.epoch, "early"); !ok {
		t.Fatal("the waiting retry due earlier was evicted")
	}

	// A ranked call that promotes the only waiting retry, then asks for a new root: the promoted
	// root is not its candidate, so the new root is the drop.
	e.asm.kickRecoveryRoots(e.id, e.epoch, "early", "rejected")
	if st, ok := testKickState(e.asm, e.id, e.epoch, "early"); !ok || st.retryWait {
		t.Fatalf("the promoted retry is not held as promoted: held %v, %+v", ok, st)
	}
	if _, ok := testKickState(e.asm, e.id, e.epoch, "rejected"); ok {
		t.Fatal("a fresh kick was admitted with no waiting retry to evict")
	}
	if _, ok := testKickState(e.asm, e.id, e.epoch, "fresh"); !ok {
		t.Fatal("the admitted fresh kick was lost")
	}
	rk.mu.Lock()
	dropped, first := rk.capDropped, rk.capFirst
	rk.mu.Unlock()
	if dropped != 2 || first != (mqttRecoveryKickKey{id: e.id, epoch: e.epoch, gen: "late"}) {
		t.Fatalf("the drop summary counts %d and names %+v first, want 2 and the evicted retry", dropped, first)
	}
	relOnce.Do(func() { close(releaseFill) })
}

// TestAStoppingServerClearsRetryWaitingRoots: a worker asleep on a long retry exits promptly when
// the server stops, and the set goes with it.
func TestAStoppingServerClearsRetryWaitingRoots(t *testing.T) {
	t.Cleanup(setMQTTSessionExpirySweepInterval(time.Hour))
	e, done := testNewEnv(t, "kick-retry-stop")
	testKickRetryDelays(t, time.Hour, time.Hour)
	testChargeOnly(t, e, testGen)
	e.asm.kickRecoveryRoot(e.id, e.epoch, testGen)
	testAwaitKickRearmed(t, e.asm, e.id, e.epoch, testGen)
	stopped := make(chan struct{})
	go func() {
		done()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(20 * time.Second):
		t.Fatal("the server did not stop with a kick worker asleep on a retry")
	}
	rk := &e.asm.recoveryKick
	rk.mu.Lock()
	defer rk.mu.Unlock()
	if rk.running || len(rk.keys) != 0 || len(rk.queue) != 0 {
		t.Fatalf("after the stop the worker runs %v and holds %d keys", rk.running, len(rk.keys))
	}
}
