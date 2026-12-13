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
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// issue #211: a discarded generation's retirement that stalls must leave a trace. The prompt drive
// warns once when a kick spends its charged visits without observing Gone, and says at Debug why a
// kick ended, which kicks the full set dropped (from the worker, never on the enqueuer's path),
// which periodic visits its client's foreground refused, and which duties recovery does not act on.

// testRecoveryLog is a lossless, level-keeping capture of one server's log.
type testRecoveryLog struct {
	mu    sync.Mutex
	lines []testRecoveryLogLine
	// block, when set, is called for every captured line with no lock held, so a test can hold
	// the emitter inside the handler.
	block atomic.Pointer[func(msg string)]
}

type testRecoveryLogLine struct {
	warn bool
	msg  string
}

func (l *testRecoveryLog) add(warn bool, format string, v ...any) {
	msg := fmt.Sprintf(format, v...)
	if b := l.block.Load(); b != nil {
		(*b)(msg)
	}
	l.mu.Lock()
	l.lines = append(l.lines, testRecoveryLogLine{warn: warn, msg: msg})
	l.mu.Unlock()
}

func (l *testRecoveryLog) Noticef(string, ...any)         {}
func (l *testRecoveryLog) Errorf(string, ...any)          {}
func (l *testRecoveryLog) Fatalf(string, ...any)          {}
func (l *testRecoveryLog) Tracef(string, ...any)          {}
func (l *testRecoveryLog) Warnf(format string, v ...any)  { l.add(true, format, v...) }
func (l *testRecoveryLog) Debugf(format string, v ...any) { l.add(false, format, v...) }
func (l *testRecoveryLog) reset()                         { l.mu.Lock(); l.lines = nil; l.mu.Unlock() }
func (l *testRecoveryLog) warns(subs ...string) []string  { return l.matching(true, subs...) }
func (l *testRecoveryLog) debugs(subs ...string) []string { return l.matching(false, subs...) }
func (l *testRecoveryLog) has(warn bool, subs ...string) bool {
	return len(l.matching(warn, subs...)) > 0
}

func (l *testRecoveryLog) matching(warn bool, subs ...string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
next:
	for _, ln := range l.lines {
		if ln.warn != warn {
			continue
		}
		for _, s := range subs {
			if !strings.Contains(ln.msg, s) {
				continue next
			}
		}
		out = append(out, ln.msg)
	}
	return out
}

// testCaptureRecoveryLog installs the capture on the env's server and proves it receives both
// levels before handing it over empty.
func testCaptureRecoveryLog(t *testing.T, e *testOutboundEnv) *testRecoveryLog {
	t.Helper()
	l := &testRecoveryLog{}
	s := e.asm.server()
	s.SetLogger(l, true, true)
	s.Debugf("recovery-diagnostics sentinel debug")
	s.Warnf("recovery-diagnostics sentinel warn")
	if !l.has(false, "sentinel debug") || !l.has(true, "sentinel warn") {
		t.Fatal("fixture: the capture logger does not receive both Debug and Warn")
	}
	l.reset()
	return l
}

// testKickIdentity is how every line names one kick: its generation, client and requested epoch.
func testKickIdentity(id, epoch, gen string) string {
	return fmt.Sprintf("generation %q of client %q (epoch %q)", gen, id, epoch)
}

// testAwaitKickIdle waits until the prompt drive no longer holds the key and its worker has exited,
// so a warning written after the key's deletion has been written.
func testAwaitKickIdle(t *testing.T, as *mqttAccountSessionManager, id, epoch, gen string) {
	t.Helper()
	checkFor(t, 20*time.Second, 2*time.Millisecond, func() error {
		rk := &as.recoveryKick
		rk.mu.Lock()
		defer rk.mu.Unlock()
		if _, held := rk.keys[mqttRecoveryKickKey{id: id, epoch: epoch, gen: gen}]; held || rk.running {
			return errors.New("the prompt drive is still running")
		}
		return nil
	})
}

// testAwaitKickRearmed waits until an exhausted kick's key is back in the set, WAITING for its
// retry, and then until the worker has written whatever that turn reports: a sentinel root kicked
// behind it is served by the same single worker only after the exhausted turn's log delivery, and
// the tests' visit hooks answer Gone for any root they do not script.
func testAwaitKickRearmed(t *testing.T, as *mqttAccountSessionManager, id, epoch, gen string) {
	t.Helper()
	checkFor(t, 20*time.Second, 2*time.Millisecond, func() error {
		rk := &as.recoveryKick
		rk.mu.Lock()
		defer rk.mu.Unlock()
		if st := rk.keys[mqttRecoveryKickKey{id: id, epoch: epoch, gen: gen}]; st == nil || !st.retryWait {
			return errors.New("the exhausted kick is not waiting for its retry")
		}
		return nil
	})
	as.kickRecoveryRoot(id, epoch, "delivery-sentinel")
	testAwaitKickGone(t, as, id, epoch, "delivery-sentinel")
}

// testAwaitKickGone waits until the prompt drive no longer holds the key, whether or not its worker
// keeps running for other roots.
func testAwaitKickGone(t *testing.T, as *mqttAccountSessionManager, id, epoch, gen string) {
	t.Helper()
	checkFor(t, 20*time.Second, 2*time.Millisecond, func() error {
		rk := &as.recoveryKick
		rk.mu.Lock()
		defer rk.mu.Unlock()
		if _, held := rk.keys[mqttRecoveryKickKey{id: id, epoch: epoch, gen: gen}]; held {
			return errors.New("the prompt drive still holds the key")
		}
		return nil
	})
}

const testExhaustedPhrase = "used its 32 charged visits without observing Gone"

func TestAnExhaustedRecoveryKickWarnsOnce(t *testing.T) {
	t.Cleanup(setMQTTSessionExpirySweepInterval(time.Hour))
	for _, tc := range []struct {
		name string
		// goneAt is the visit that reports Gone; 0 for never.
		goneAt int32
		// shutdownAt is the visit during which shutdown begins (the server stops running, quitCh
		// still open, as in BeginShutdown's drain); 0 for never.
		shutdownAt int32
		// shutdownAfterTurn begins shutdown after the exhausted turn's bookkeeping, before its
		// warning is written.
		shutdownAfterTurn bool
	}{
		{name: "every visit charged"},
		{name: "gone on the last visit", goneAt: mqttRecoveryKickMaxVisits},
		{name: "shutdown begun on the last visit", shutdownAt: mqttRecoveryKickMaxVisits},
		{name: "shutdown begun after the bookkeeping", shutdownAfterTurn: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, done := testNewEnv(t, "diag-exhausted")
			defer done()
			log := testCaptureRecoveryLog(t, e)
			outcomes := testRecordKickOutcomes(t, e.id)
			srv := e.asm.server()
			defer srv.running.Store(true)
			var visits atomic.Int32
			t.Cleanup(setMQTTTestRecoveryKickVisitOutcome(func(id, gen string) mqttRecoveryVisitOutcome {
				if id != e.id || gen != testGen {
					return mqttRecoveryVisitGone
				}
				n := visits.Add(1)
				if tc.shutdownAt != 0 && n == tc.shutdownAt {
					srv.running.Store(false)
				}
				if tc.goneAt != 0 && n == tc.goneAt {
					return mqttRecoveryVisitGone
				}
				return mqttRecoveryVisitCharged
			}))
			if tc.shutdownAfterTurn {
				turnEnd := func(id, gen string) {
					if id == e.id && gen == testGen && visits.Load() >= mqttRecoveryKickMaxVisits {
						srv.running.Store(false)
					}
				}
				prev := mqttTestRecoveryKickTurnEndV.Swap(&turnEnd)
				t.Cleanup(func() { mqttTestRecoveryKickTurnEndV.Store(prev) })
			}
			who := testKickIdentity(e.id, e.epoch, testGen)

			e.asm.kickRecoveryRoot(e.id, e.epoch, testGen)
			if tc.goneAt != 0 {
				testAwaitKickIdle(t, e.asm, e.id, e.epoch, testGen)
			} else {
				testAwaitKickRearmed(t, e.asm, e.id, e.epoch, testGen)
			}
			ch, _, gone := outcomes.get(testGen)
			if tc.goneAt != 0 {
				if ch != mqttRecoveryKickMaxVisits-1 || gone != 1 {
					t.Fatalf("the kick ended after %d charged and %d gone visits, want %d and 1", ch, gone, mqttRecoveryKickMaxVisits-1)
				}
				if w := log.warns(who); len(w) != 0 {
					t.Fatalf("a kick that observed Gone on its last visit warned: %q", w)
				}
				return
			}
			if tc.shutdownAt != 0 || tc.shutdownAfterTurn {
				if ch != mqttRecoveryKickMaxVisits || gone != 0 {
					t.Fatalf("the kick ended after %d charged and %d gone visits, want exactly %d charged", ch, gone, mqttRecoveryKickMaxVisits)
				}
				if w := log.warns(who); len(w) != 0 {
					t.Fatalf("a kick exhausted while the server drains for shutdown warned: %q", w)
				}
				return
			}
			if ch != mqttRecoveryKickMaxVisits || gone != 0 {
				t.Fatalf("the kick ended after %d charged and %d gone visits, want exactly %d charged", ch, gone, mqttRecoveryKickMaxVisits)
			}
			if w := log.warns(who); len(w) != 1 || !strings.Contains(w[0], testExhaustedPhrase) ||
				!strings.Contains(w[0], "(last visit: test visit)") || !strings.Contains(w[0], "retrying in") {
				t.Fatalf("an exhausted kick must warn exactly once, naming its visits, last visit and retry: %q", w)
			}
			// A later kick of the same root promotes the waiting retry within the same admission: its
			// second exhaustion is reported at Debug, not as a second warning.
			e.asm.kickRecoveryRoot(e.id, e.epoch, testGen)
			checkFor(t, 20*time.Second, 2*time.Millisecond, func() error {
				if ch, _, _ := outcomes.get(testGen); ch < 2*mqttRecoveryKickMaxVisits {
					return fmt.Errorf("%d charged visits, want %d", ch, 2*mqttRecoveryKickMaxVisits)
				}
				return nil
			})
			testAwaitKickRearmed(t, e.asm, e.id, e.epoch, testGen)
			if w := log.warns(who); len(w) != 1 {
				t.Fatalf("two exhaustions of one admission gave %d warnings, want 1: %q", len(w), w)
			}
			if d := log.debugs(who, "without observing Gone again (2 times"); len(d) != 1 {
				t.Fatalf("the second exhaustion must be reported once at Debug: %q", log.debugs(who))
			}
		})
	}
}

func TestAConcludedRecoveryKickDoesNotWarn(t *testing.T) {
	t.Cleanup(setMQTTSessionExpirySweepInterval(time.Hour))
	e, done := testNewEnv(t, "diag-concluded")
	defer done()
	testSharedClosingComplete(t, e.id)
	testPlantPoisedRoot(t, e, testGen, 1, 0)
	log := testCaptureRecoveryLog(t, e)
	shard := mqttDirShardFor(getHash(e.id))
	who := testKickIdentity(e.id, e.epoch, testGen)

	e.asm.kickRecoveryRoot(e.id, e.epoch, testGen)
	testAwaitKickIdle(t, e.asm, e.id, e.epoch, testGen)
	if !testDiscardCertified(e, testGen) || testRootSeq(t, e, 1) != 0 {
		t.Fatal("fixture: the kicked root did not conclude")
	}
	if d := log.debugs("MQTT recovery kick of "+who+" ended: ", fmt.Sprintf("root %d/1 absent", shard)); len(d) != 1 {
		t.Fatalf("a concluded kick must say once that its root is absent: %q", log.debugs(who))
	}
	if w := log.warns(who); len(w) != 0 {
		t.Fatalf("a concluded kick warned: %q", w)
	}
}

func TestAKickedVisitNamesWhyItEnded(t *testing.T) {
	t.Cleanup(setMQTTSessionExpirySweepInterval(time.Hour))

	t.Run("closure absent", func(t *testing.T) {
		e, done := testNewEnv(t, "diag-no-closure")
		defer done()
		log := testCaptureRecoveryLog(t, e)
		who := testKickIdentity(e.id, e.epoch, testGen)
		e.asm.kickRecoveryRoot(e.id, e.epoch, testGen)
		testAwaitKickIdle(t, e.asm, e.id, e.epoch, testGen)
		if d := log.debugs("MQTT recovery kick of " + who + " ended: closure absent"); len(d) != 1 {
			t.Fatalf("a kick of a generation with no closure must say so: %q", log.debugs(who))
		}
	})

	t.Run("root of another generation", func(t *testing.T) {
		e, done := testNewEnv(t, "diag-foreign-root")
		defer done()
		shard := mqttDirShardFor(getHash(e.id))
		testPlantClosureAt(t, e, testGen, shard, 1)
		const otherEpoch = "diag-other-epoch"
		testPlantRoot(t, e, &mqttRecoveryRoot{
			Shard: shard, Ord: 1, ID: e.id, Epoch: otherEpoch, Gen: testGen2,
			SweepStart: 1, Resume: 1, Bound: 1,
		})
		log := testCaptureRecoveryLog(t, e)
		who := testKickIdentity(e.id, e.epoch, testGen)
		e.asm.kickRecoveryRoot(e.id, e.epoch, testGen)
		testAwaitKickIdle(t, e.asm, e.id, e.epoch, testGen)
		want := fmt.Sprintf("MQTT recovery kick of %s ended: root %d/1 names client %q epoch %q generation %q",
			who, shard, e.id, otherEpoch, testGen2)
		if d := log.debugs(want); len(d) != 1 {
			t.Fatalf("a kick that finds another generation's root must name it, with both epochs: want %q, got %q",
				want, log.debugs(who))
		}
	})

	for _, tc := range []struct {
		name  string
		plant func(t *testing.T, e *testOutboundEnv) string
	}{
		{"unreadable closure", func(t *testing.T, e *testOutboundEnv) string {
			msg, hdr := mqttFrameBatchWrite(0, []byte("{not a closure"), _EMPTY_, 0, false)
			if _, err := e.asm.jsa.storeMsg(mqttGenClosureSubject(getHash(e.id), testGen), hdr, msg); err != nil {
				t.Fatalf("planting the unreadable closure: %v", err)
			}
			return "(last visit: closure unreadable ("
		}},
		{"unreadable root", func(t *testing.T, e *testOutboundEnv) string {
			shard := mqttDirShardFor(getHash(e.id))
			testPlantClosureAt(t, e, testGen, shard, 1)
			msg, hdr := mqttFrameBatchWrite(0, []byte("{not a root"), _EMPTY_, 0, false)
			if _, err := e.asm.jsa.storeMsg(mqttRootSubject(shard, 1), hdr, msg); err != nil {
				t.Fatalf("planting the unreadable root: %v", err)
			}
			return fmt.Sprintf("(last visit: root %d/1 unreadable: ", shard)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, done := testNewEnv(t, "diag-"+strings.ReplaceAll(tc.name, " ", "-"))
			defer done()
			note := tc.plant(t, e)
			log := testCaptureRecoveryLog(t, e)
			who := testKickIdentity(e.id, e.epoch, testGen)
			e.asm.kickRecoveryRoot(e.id, e.epoch, testGen)
			testAwaitKickRearmed(t, e.asm, e.id, e.epoch, testGen)
			if w := log.warns(who, testExhaustedPhrase, note); len(w) != 1 {
				t.Fatalf("an exhausted kick must name what its last visit met (%q): %q", note, log.warns(who))
			}
		})
	}
}

func TestARefusedPeriodicVisitIsReported(t *testing.T) {
	t.Cleanup(setMQTTSessionExpirySweepInterval(time.Hour))
	e, done := testNewEnv(t, "diag-periodic-refused")
	defer done()
	testSharedClosingComplete(t, e.id)
	shard := mqttDirShardFor(getHash(e.id))
	testPlantPoisedRoot(t, e, testGen, 1, 0)
	testPlantShard(t, e, shard, 1)
	// Park the prompt drive so only the pass visits the root while the client is announced.
	t.Cleanup(setMQTTTestRecoveryKickHook(func(id, _ string) bool { return id != e.id }))
	log := testCaptureRecoveryLog(t, e)
	// The handoff precedes the line: when the line is written, the prompt drive holds the kick.
	var kickedFirst, lines atomic.Int32
	key := mqttRecoveryKickKey{id: e.id, epoch: e.epoch, gen: testGen}
	blockFn := func(msg string) {
		if !strings.Contains(msg, "MQTT recovery pass: the foreground of client") {
			return
		}
		lines.Add(1)
		rk := &e.asm.recoveryKick
		rk.mu.Lock()
		if _, held := rk.keys[key]; held {
			kickedFirst.Add(1)
		}
		rk.mu.Unlock()
	}
	log.block.Store(&blockFn)

	var visits atomic.Int32
	vh := func() { visits.Add(1) }
	prev := mqttTestRecoveryRootVisitHookV.Swap(&vh)
	t.Cleanup(func() { mqttTestRecoveryRootVisitHookV.Store(prev) })
	h, _ := e.asm.announceForeground(e.id)
	defer h.release()
	for i := 0; i < 2*mqttDirShards && visits.Load() == 0; i++ {
		e.asm.sweepOutboundRecovery(e.asm.server(), nil)
	}
	if visits.Load() == 0 {
		t.Fatal("fixture: the periodic pass never walked the root's shard")
	}
	want := fmt.Sprintf("MQTT recovery pass: the foreground of client %q refused an attempt during the visit of "+
		"generation %q (epoch %q) at root %d/1; prompt recovery requested", e.id, testGen, e.epoch, shard)
	if d := log.debugs(want); len(d) == 0 {
		t.Fatalf("a refused periodic visit must be reported: want %q, got %q", want, log.debugs(e.id))
	}
	if n, k := lines.Load(), kickedFirst.Load(); n == 0 || k != n {
		t.Fatalf("the prompt drive held the kick at %d of %d refusal lines, want every one", k, n)
	}
}

func TestADutyRecoveryDoesNotActOnIsReported(t *testing.T) {
	t.Cleanup(setMQTTSessionExpirySweepInterval(time.Hour))
	root := func(e *testOutboundEnv) *mqttRecoveryRoot {
		return &mqttRecoveryRoot{Shard: mqttDirShardFor(getHash(e.id)), Ord: 1, ID: e.id, Epoch: e.epoch, Gen: testGen}
	}

	// An exchange duty whose exchange this broker cannot read is classified withheld: as an
	// outstanding duty, and as a resolved one the discarded generation's census sweeps.
	for _, census := range []bool{false, true} {
		t.Run(fmt.Sprintf("exchange unreadable, census %v", census), func(t *testing.T) {
			e, done := testNewEnv(t, "diag-withheld")
			defer done()
			e.bootstrap(t, "txn-1")
			const nonce = "diag-absent-exchange"
			log := testCaptureRecoveryLog(t, e)
			state := mqttDutyPending
			if census {
				state = mqttDutyTerminal
			}
			d := mqttSweptDuty{Ord: 3, Entry: testDuty(e, 3, mqttDutyExchange, nonce, state), Census: census}
			s := e.asm.server()
			e.asm.executeRecoveryDuty(s, root(e), d, newMqttRecoveryBudget(), nil, true)
			want := fmt.Sprintf("MQTT recovery: duty 3 (exchange) of %s is classified withheld: obligation %q",
				testKickIdentity(e.id, e.epoch, testGen), nonce)
			if got := log.debugs(want); len(got) != 1 {
				t.Fatalf("a withheld duty must be reported once: want %q, got %q", want, log.debugs(e.id))
			}
		})
	}

	// A retained copy's provision duty whose first resource read fails falls through the retained
	// dispatch; the classifier's own read then finds its provisioning unsettled, which is owed work
	// recovery does not perform.
	t.Run("owed provision recovery does not perform", func(t *testing.T) {
		e, done := testNewEnv(t, "diag-declined")
		defer done()
		e.bootstrap(t, "txn-1")
		const inc = "inc-diag-retained"
		testPlantUnsealedResource(t, e, inc, mqttResourceRetainedPayload)
		subj := mqttResourceSubject(getHash(e.id), testGen, inc)
		var reads atomic.Int32
		t.Cleanup(setMQTTTestLoadLastMsgHook(func(_, subject string) error {
			if subject == subj && reads.Add(1) == 1 {
				return errors.New("test: the first read of the retained copy fails")
			}
			return nil
		}))
		log := testCaptureRecoveryLog(t, e)
		d := mqttSweptDuty{Ord: 4, Entry: testDuty(e, 4, mqttDutyProvision, inc, mqttDutyPending)}
		e.asm.executeRecoveryDuty(e.asm.server(), root(e), d, newMqttRecoveryBudget(), nil, true)
		if reads.Load() < 2 {
			t.Fatalf("fixture: the retained copy was read %d times; the classifier never read it", reads.Load())
		}
		want := fmt.Sprintf("MQTT recovery: duty 4 (provision) of %s owes provision, which recovery does not perform",
			testKickIdentity(e.id, e.epoch, testGen))
		if got := log.debugs(want); len(got) != 1 {
			t.Fatalf("owed work recovery declines must be reported once: want %q, got %q", want, log.debugs(e.id))
		}
	})
}

// testKickGate holds the prompt drive inside one generation's visits: every visit of gen signals
// entered and waits for a step; every other visit is Gone. A Refused step ends the worker's turn,
// so its loop head (where the cap summary is written) runs before the next gated visit.
type testKickGate struct {
	gen     string
	entered chan struct{}
	step    chan mqttRecoveryVisitOutcome
}

func testGateKickVisits(t *testing.T, gen string) *testKickGate {
	t.Helper()
	g := &testKickGate{gen: gen, entered: make(chan struct{}, 1), step: make(chan mqttRecoveryVisitOutcome)}
	stopped := make(chan struct{})
	t.Cleanup(setMQTTTestRecoveryKickVisitOutcome(func(_, vg string) mqttRecoveryVisitOutcome {
		if vg != gen {
			return mqttRecoveryVisitGone
		}
		g.entered <- struct{}{}
		select {
		case out := <-g.step:
			return out
		case <-stopped:
			return mqttRecoveryVisitGone
		}
	}))
	t.Cleanup(func() { close(stopped) })
	return g
}

// awaitEntered waits for the worker to enter the gated visit.
func (g *testKickGate) awaitEntered(t *testing.T) {
	t.Helper()
	select {
	case <-g.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the prompt drive never entered the gated visit")
	}
}

// testFillKickSet fills the prompt drive's set to its cap with held keys nothing visits.
func testFillKickSet(t *testing.T, as *mqttAccountSessionManager) {
	t.Helper()
	rk := &as.recoveryKick
	rk.mu.Lock()
	defer rk.mu.Unlock()
	for i := 0; len(rk.keys) < mqttRecoveryKickCap; i++ {
		rk.keys[mqttRecoveryKickKey{id: fmt.Sprintf("diag-filler-%d", i), epoch: "e", gen: "g"}] = &mqttRecoveryKickState{}
	}
}

// testEmptyKickSet removes the fillers.
func testEmptyKickSet(as *mqttAccountSessionManager) {
	rk := &as.recoveryKick
	rk.mu.Lock()
	defer rk.mu.Unlock()
	for k := range rk.keys {
		if strings.HasPrefix(k.id, "diag-filler-") {
			delete(rk.keys, k)
		}
	}
}

func testCapSummary(n int, id, epoch, gen string) string {
	return fmt.Sprintf("MQTT recovery kick: %d kicks dropped while the set was full (cap %d) since the last report, "+
		"the first of generation %q of client %q (epoch %q)", n, mqttRecoveryKickCap, gen, id, epoch)
}

const testCapSummaryPhrase = "kicks dropped while the set was full"

func TestDroppedKicksAreSummarisedAtMostOncePerInterval(t *testing.T) {
	t.Cleanup(setMQTTSessionExpirySweepInterval(time.Hour))
	e, done := testNewEnv(t, "diag-cap")
	defer done()
	every := mqttRecoveryKickCapReportEvery.Get()
	t.Cleanup(func() { mqttRecoveryKickCapReportEvery.Set(every) })
	mqttRecoveryKickCapReportEvery.Set(time.Hour)
	log := testCaptureRecoveryLog(t, e)
	testFastKickBackoff(t)
	gate := testGateKickVisits(t, "held")

	e.asm.kickRecoveryRoot(e.id, e.epoch, "held")
	gate.awaitEntered(t)
	testFillKickSet(t, e.asm)
	e.asm.kickRecoveryRoot("diag-a", e.epoch, "gen-a")
	e.asm.kickRecoveryRoot("diag-b", e.epoch, "gen-b")

	// The first summary is due at once: the worker writes it at its next loop head, before its next
	// visit; a refused visit ends the turn, which reaches that loop head.
	gate.step <- mqttRecoveryVisitRefused
	gate.awaitEntered(t)
	if got := log.debugs(testCapSummaryPhrase); len(got) != 1 || !strings.Contains(got[0], testCapSummary(2, "diag-a", e.epoch, "gen-a")) {
		t.Fatalf("the first summary must count both drops and name the first: %q", got)
	}

	// A drop inside the interval: the worker passes its report check and visits again, writing
	// nothing.
	e.asm.kickRecoveryRoot("diag-c", e.epoch, "gen-c")
	gate.step <- mqttRecoveryVisitRefused
	gate.awaitEntered(t)
	if got := log.debugs(testCapSummaryPhrase); len(got) != 1 {
		t.Fatalf("a second summary was written inside the interval: %q", got)
	}

	// Past the interval, the next loop head writes it, with the drop it carried.
	mqttRecoveryKickCapReportEvery.Set(time.Nanosecond)
	gate.step <- mqttRecoveryVisitRefused
	gate.awaitEntered(t)
	if got := log.debugs(testCapSummaryPhrase); len(got) != 2 || !strings.Contains(got[1], testCapSummary(1, "diag-c", e.epoch, "gen-c")) {
		t.Fatalf("the second summary must carry the drop made inside the interval: %q", got)
	}

	// CARRY-FORWARD: a drop inside a fresh interval, then the worker exits as it normally does,
	// with the set empty (the fillers go first, so the held key is the last to leave); the next
	// worker run past the interval reports it.
	mqttRecoveryKickCapReportEvery.Set(time.Hour)
	e.asm.kickRecoveryRoot("diag-d", e.epoch, "gen-d")
	testEmptyKickSet(e.asm)
	gate.step <- mqttRecoveryVisitGone
	testAwaitKickIdle(t, e.asm, e.id, e.epoch, "held")
	if n := func() int { rk := &e.asm.recoveryKick; rk.mu.Lock(); defer rk.mu.Unlock(); return len(rk.keys) }(); n != 0 {
		t.Fatalf("fixture: the worker exited with %d keys in the set, want none", n)
	}
	if got := log.debugs(testCapSummaryPhrase); len(got) != 2 {
		t.Fatalf("a summary was written inside the interval: %q", got)
	}
	mqttRecoveryKickCapReportEvery.Set(time.Nanosecond)
	e.asm.kickRecoveryRoot(e.id, e.epoch, "late")
	testAwaitKickIdle(t, e.asm, e.id, e.epoch, "late")
	if got := log.debugs(testCapSummaryPhrase); len(got) != 3 || !strings.Contains(got[2], testCapSummary(1, "diag-d", e.epoch, "gen-d")) {
		t.Fatalf("a drop the exited worker left must be reported by the next run: %q", got)
	}
}

// TestADroppedKickNeverLogsOnTheEnqueuersPath: the kick that drops at the cap returns while the
// worker is held, and while the worker sits in a blocked log handler writing that drop's summary,
// a further kick still returns: the summary is the worker's, written with the set's lock released.
func TestADroppedKickNeverLogsOnTheEnqueuersPath(t *testing.T) {
	t.Cleanup(setMQTTSessionExpirySweepInterval(time.Hour))
	e, done := testNewEnv(t, "diag-cap-blocked")
	defer done()
	log := testCaptureRecoveryLog(t, e)
	inHandler, releaseHandler := make(chan string, 1), make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(releaseHandler) }) })
	blockFn := func(msg string) {
		if strings.Contains(msg, testCapSummaryPhrase) {
			inHandler <- msg
			<-releaseHandler
		}
	}
	log.block.Store(&blockFn)
	testFastKickBackoff(t)
	gate := testGateKickVisits(t, "held")

	e.asm.kickRecoveryRoot(e.id, e.epoch, "held")
	gate.awaitEntered(t)
	testFillKickSet(t, e.asm)
	kick := func(id, gen string) {
		t.Helper()
		returned := make(chan struct{})
		go func() {
			e.asm.kickRecoveryRoot(id, e.epoch, gen)
			close(returned)
		}()
		select {
		case <-returned:
		case <-time.After(5 * time.Second):
			t.Fatalf("the kick of %q blocked", gen)
		}
	}
	// Report-eligible (no summary yet), and returns while the worker is held in its visit.
	kick("diag-a", "gen-a")

	gate.step <- mqttRecoveryVisitRefused
	select {
	case msg := <-inHandler:
		if !strings.Contains(msg, testCapSummary(1, "diag-a", e.epoch, "gen-a")) {
			t.Fatalf("the worker's summary is not the drop's: %q", msg)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the worker never wrote the summary of the drop")
	}
	// The worker is inside the handler: the set's lock must be free.
	kick("diag-b", "gen-b")
	once.Do(func() { close(releaseHandler) })
	gate.awaitEntered(t)
	gate.step <- mqttRecoveryVisitGone
	testAwaitKickIdle(t, e.asm, e.id, e.epoch, "held")
}

func TestAnExhaustionWarningNeverHoldsTheKickSet(t *testing.T) {
	t.Cleanup(setMQTTSessionExpirySweepInterval(time.Hour))
	e, done := testNewEnv(t, "diag-warn-blocked")
	defer done()
	log := testCaptureRecoveryLog(t, e)
	inHandler, releaseHandler := make(chan string, 1), make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(releaseHandler) }) })
	blockFn := func(msg string) {
		if strings.Contains(msg, testExhaustedPhrase) {
			inHandler <- msg
			<-releaseHandler
		}
	}
	log.block.Store(&blockFn)
	t.Cleanup(setMQTTTestRecoveryKickVisitOutcome(func(id, gen string) mqttRecoveryVisitOutcome {
		if id == e.id && gen == testGen {
			return mqttRecoveryVisitCharged
		}
		return mqttRecoveryVisitGone
	}))

	e.asm.kickRecoveryRoot(e.id, e.epoch, testGen)
	select {
	case msg := <-inHandler:
		if !strings.Contains(msg, testKickIdentity(e.id, e.epoch, testGen)) {
			t.Fatalf("the warning is not the exhausted kick's: %q", msg)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the exhausted kick never warned")
	}
	// The worker is inside the Warn handler: an enqueuer on the CONNECT path must not wait on it.
	returned := make(chan struct{})
	go func() {
		e.asm.kickRecoveryRoot(e.id, e.epoch, "other")
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		once.Do(func() { close(releaseHandler) })
		t.Fatal("a kick blocked while the exhaustion warning was being written")
	}
	once.Do(func() { close(releaseHandler) })
	testAwaitKickGone(t, e.asm, e.id, e.epoch, "other")
}

func TestAConcludedKickFreesItsSlotBeforeSayingWhy(t *testing.T) {
	t.Cleanup(setMQTTSessionExpirySweepInterval(time.Hour))
	e, done := testNewEnv(t, "diag-gone-blocked")
	defer done()
	log := testCaptureRecoveryLog(t, e)
	inHandler, releaseHandler := make(chan string, 1), make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(releaseHandler) }) })
	who := testKickIdentity(e.id, e.epoch, testGen)
	blockFn := func(msg string) {
		if strings.Contains(msg, "MQTT recovery kick of "+who+" ended: closure absent") {
			inHandler <- msg
			<-releaseHandler
		}
	}
	log.block.Store(&blockFn)
	// One slot short of the cap: the kick below takes the last one.
	testFillKickSet(t, e.asm)
	rk := &e.asm.recoveryKick
	rk.mu.Lock()
	for k := range rk.keys {
		delete(rk.keys, k)
		break
	}
	rk.mu.Unlock()
	t.Cleanup(func() { testEmptyKickSet(e.asm) })

	// No closure: the first visit ends Gone.
	e.asm.kickRecoveryRoot(e.id, e.epoch, testGen)
	select {
	case <-inHandler:
	case <-time.After(20 * time.Second):
		t.Fatal("the concluded kick never said why it ended")
	}
	// The worker is inside the handler: the concluded kick's slot must already be free.
	next := mqttRecoveryKickKey{id: e.id, epoch: e.epoch, gen: "next"}
	admitted := make(chan bool, 1)
	go func() {
		e.asm.kickRecoveryRoot(next.id, next.epoch, next.gen)
		rk.mu.Lock()
		_, held := rk.keys[next]
		rk.mu.Unlock()
		admitted <- held
	}()
	select {
	case held := <-admitted:
		if !held {
			once.Do(func() { close(releaseHandler) })
			t.Fatal("a kick was dropped while a concluded kick's Gone line was being written")
		}
	case <-time.After(5 * time.Second):
		// Released first, so the cleanups that take the set's lock can run.
		once.Do(func() { close(releaseHandler) })
		t.Fatal("a kick blocked while a concluded kick's Gone line was being written")
	}
	once.Do(func() { close(releaseHandler) })
	testAwaitKickIdle(t, e.asm, next.id, next.epoch, next.gen)
}

// testInfoLevelHandler is a broker's default: Info and above, Debug off.
type testInfoLevelHandler struct{ slog.Handler }

func (h testInfoLevelHandler) Enabled(ctx context.Context, l slog.Level) bool {
	return l >= slog.LevelInfo && h.Handler.Enabled(ctx, l)
}

func (h testInfoLevelHandler) WithAttrs(a []slog.Attr) slog.Handler {
	return testInfoLevelHandler{h.Handler.WithAttrs(a)}
}

func (h testInfoLevelHandler) WithGroup(n string) slog.Handler {
	return testInfoLevelHandler{h.Handler.WithGroup(n)}
}

func TestAnExhaustedRecoveryKickWarnsAtTheDefaultLevel(t *testing.T) {
	t.Cleanup(setMQTTSessionExpirySweepInterval(time.Hour))
	e, done := testNewEnv(t, "diag-exhausted-info")
	defer done()
	log := testCaptureRecoveryLog(t, e)
	srv := e.asm.server()
	srv.log.Store(slog.New(testInfoLevelHandler{srv.logger().Handler()}))
	if srv.debugEnabled() {
		t.Fatal("fixture: Debug is still enabled")
	}
	t.Cleanup(setMQTTTestRecoveryKickVisitOutcome(func(id, gen string) mqttRecoveryVisitOutcome {
		if id == e.id && gen == testGen {
			return mqttRecoveryVisitCharged
		}
		return mqttRecoveryVisitGone
	}))
	who := testKickIdentity(e.id, e.epoch, testGen)

	e.asm.kickRecoveryRoot(e.id, e.epoch, testGen)
	testAwaitKickRearmed(t, e.asm, e.id, e.epoch, testGen)
	if w := log.warns(who, testExhaustedPhrase); len(w) != 1 {
		t.Fatalf("at the default level an exhausted kick must warn exactly once: %q", log.warns(who))
	}
	if d := log.debugs(); len(d) != 0 {
		t.Fatalf("Debug lines were written with Debug off: %q", d)
	}
}
