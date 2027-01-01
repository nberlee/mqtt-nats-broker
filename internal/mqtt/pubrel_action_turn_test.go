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

// A PUBREL action's drain and the PUBCOMP that answers it rewrite the same register. In this
// process they take turns (takeActionTurn), so neither defeats the other's store attempt.

// testActionTurnWorld is an exchange at pubrel_ready whose PUBREL action is live and undrained.
type testActionTurnWorld struct {
	sess   *mqttSession
	c      *client
	pi     uint16
	nonce  string
	act    *mqttSendAction
	live   mqttInflightSlotRef
	answer func() // the client's PUBCOMP, on its connection
	seams  *testPubCompSeams
	parked chan struct{} // one signal per caller that found the turn taken
	waits  atomic.Int32  // contention waits

	mu       sync.Mutex
	advances []mqttExchangePhase // PUBCOMP advances submitted, in order
	refused  int                 // of those, the ones that did not land
}

func newTestActionTurnWorld(t *testing.T, clientID string, hold func()) *testActionTurnWorld {
	t.Helper()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	t.Cleanup(func() { testMQTTShutdownServer(s) })
	sub, _, sess, c, pi, nonce, ref := testPubRelReady(t, o, s, clientID)
	w := &testActionTurnWorld{sess: sess, c: c, pi: pi, nonce: nonce, parked: make(chan struct{}, 8),
		answer: func() { testMQTTSendPIPacket(mqttPacketPubComp, t, sub, pi) }, seams: testObservePubComp(t, sess)}
	if w.act = sess.testAcquirePubRel(c, ref); w.act == nil {
		t.Fatal("the PUBREL action was not acquired")
	}
	w.live = testSlotRefAt(t, sess, pi, mqttInflightPubRelReady, true)
	parked := func(*mqttSendAction) { w.parked <- struct{}{} }
	sess.testActionTurnWait.Store(&parked)
	asm := sess.asm
	asm.mu.Lock()
	asm.testAuthorityContentionWait = func(time.Duration) { w.waits.Add(1) }
	asm.mu.Unlock()
	t.Cleanup(func() {
		sess.testActionTurnWait.Store(nil)
		asm.mu.Lock()
		asm.testAuthorityContentionWait = nil
		asm.mu.Unlock()
	})
	testSetAckAdvance(t, sess, func(req *mqttAdvanceExchangeAckRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		if !testIsPubCompAdvance(req, nonce) {
			return write()
		}
		w.mu.Lock()
		w.advances = append(w.advances, req.To)
		w.mu.Unlock()
		if hold != nil {
			hold()
		}
		out, err := write()
		if err != nil {
			w.mu.Lock()
			w.refused++
			w.mu.Unlock()
		}
		return out, err
	})
	return w
}

func (w *testActionTurnWorld) submitted() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.advances)
}

// landedOnce requires that the PUBCOMP submitted one advance, to want, and that it landed.
func (w *testActionTurnWorld) landedOnce(t *testing.T, want mqttExchangePhase) {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.advances) != 1 || w.advances[0] != want || w.refused != 0 || w.waits.Load() != 0 {
		t.Fatalf("the PUBCOMP submitted %v, %d refused, after %d contention waits; want one advance to %v that lands",
			w.advances, w.refused, w.waits.Load(), want)
	}
}

// A PUBCOMP that arrives while the drain is clearing the token waits for it, on the read loop and in
// the completion worker, and then lands on a register with no action live.
func TestPubCompWaitsForAStartedDrain(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(w *testActionTurnWorld)
	}{
		{"the client's packet", func(w *testActionTurnWorld) { w.answer() }},
		{"the completion worker", func(w *testActionTurnWorld) {
			go w.sess.attemptPubCompOwed(w.c, &mqttPubCompOwed{ref: w.live})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w := newTestActionTurnWorld(t, "turn-drain-first", nil)
			clearing, release, drained := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var held atomic.Bool
			asm := w.sess.asm
			asm.mu.Lock()
			asm.testInflightStore = func(subject string, expectSeq uint64, r *mqttInflightRecord) (uint64, error) {
				if subject == w.live.name.subject && r.ActionToken == _EMPTY_ && held.CompareAndSwap(false, true) {
					close(clearing)
					<-release
				}
				return asm.jsa.storeInflightCAS(subject, expectSeq, r)
			}
			asm.mu.Unlock()
			t.Cleanup(func() { asm.mu.Lock(); asm.testInflightStore = nil; asm.mu.Unlock() })
			free := sync.OnceFunc(func() { close(release) })
			t.Cleanup(free)

			go func() { defer close(drained); w.sess.startActionDrain(w.c, w.act) }()
			testAwait(t, clearing, "the drain's token clearance")
			tc.run(w)
			testAwait(t, w.parked, "the PUBCOMP waiting for the drain")
			if n := w.submitted(); n != 0 {
				t.Fatalf("the PUBCOMP submitted %d advances while the drain was settling the register", n)
			}
			free()
			testAwait(t, drained, "the end of the drain")
			testSlotGone(t, w.sess, w.pi, 5*time.Second)
			testExchangePhaseIs(t, w.sess, w.nonce, mqttExchangeTerminal)
			w.landedOnce(t, mqttExchangeTerminal)
		})
	}
}

// A drain that starts while the PUBCOMP is being recorded, or while its cleanup is being delegated,
// waits for it. It then ends the exchange that the PUBCOMP left pending on it, and the identifier's
// reservation is gone without the completion worker.
func TestDrainWaitsForAStartedPubComp(t *testing.T) {
	for _, delegating := range []bool{false, true} {
		t.Run(fmt.Sprintf("delegating=%v", delegating), func(t *testing.T) {
			t.Parallel()
			reached, release := make(chan struct{}), make(chan struct{})
			free := sync.OnceFunc(func() { close(release) })
			hold := sync.OnceFunc(func() { close(reached); <-release })
			w := newTestActionTurnWorld(t, "turn-pubcomp-first", func() {
				if !delegating {
					hold()
				}
			})
			t.Cleanup(free) // before the server's shutdown, which waits for the held PUBCOMP
			if delegating {
				w.sess.testPubCompDelegating.Store(&hold)
				t.Cleanup(func() { w.sess.testPubCompDelegating.Store(nil) })
			}
			var clearances, completions atomic.Int32
			asm := w.sess.asm
			asm.mu.Lock()
			asm.testInflightStore = func(subject string, expectSeq uint64, r *mqttInflightRecord) (uint64, error) {
				if subject == w.live.name.subject && r.ActionToken == _EMPTY_ {
					clearances.Add(1)
				}
				return asm.jsa.storeInflightCAS(subject, expectSeq, r)
			}
			asm.testDrainComplete = func(_ *mqttCompleteExchangeDrainRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
				completions.Add(1)
				return write()
			}
			asm.mu.Unlock()
			t.Cleanup(func() { asm.mu.Lock(); asm.testInflightStore, asm.testDrainComplete = nil, nil; asm.mu.Unlock() })

			w.answer()
			testAwait(t, reached, "the PUBCOMP's hold")
			drained := make(chan struct{})
			go func() { defer close(drained); w.sess.startActionDrain(w.c, w.act) }()
			testAwait(t, w.parked, "the drain waiting for the PUBCOMP")
			free()
			testAwait(t, drained, "the end of the drain")
			w.landedOnce(t, mqttExchangeTerminalPendingDrain)
			if clearances.Load() != 0 || completions.Load() != 1 {
				t.Fatalf("the drain cleared the token alone %d times and completed the exchange %d times, want 0 and 1",
					clearances.Load(), completions.Load())
			}
			testExchangePhaseIs(t, w.sess, w.nonce, mqttExchangeTerminal)
			testSlotGone(t, w.sess, w.pi, 5*time.Second)
			checkFor(t, 5*time.Second, 5*time.Millisecond, func() error {
				w.sess.mu.Lock()
				defer w.sess.mu.Unlock()
				if w.sess.pendingPubRel[w.pi] != nil {
					return fmt.Errorf("the identifier is still reserved")
				}
				return nil
			})
			if _, _, enrolled, _ := w.seams.counts(); enrolled != 0 {
				t.Fatalf("the completion worker was handed %d cleanups, want 0", enrolled)
			}
		})
	}
}

// A PUBCOMP never waits for a PUBREL write that has not returned: it may be blocked on the client that
// sent this PUBCOMP. The PUBREL of a stored delivery that the continuation worker owes, and every PUBREL
// of the session's window, are written off the read loop, so the PUBCOMP reaches its handler with the
// write still held.
func TestPubCompDoesNotWaitForABlockedPubRelWrite(t *testing.T) {
	t.Run("stored delivery", func(t *testing.T) {
		o := testMQTTDefaultOptions()
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)
		sub, subr, sess, pi, nonce := testQoS2Delivered(t, o, s, "turn-blocked-write")
		entered, release := make(chan struct{}), make(chan struct{})
		free := sync.OnceFunc(func() { close(release) })
		defer free()
		hold := sync.OnceFunc(func() { close(entered); <-release })
		defer testHookPubRelWrite(func(*mqttSendAction) { hold() })()
		// The read loop's own emission fails, so the worker makes the one that is held.
		var refused atomic.Bool
		mqttTestRetainedPubRelRefusedHook.Set(func(got *mqttSession, _ uint16) bool {
			return got == sess && refused.CompareAndSwap(false, true)
		})
		defer mqttTestRetainedPubRelRefusedHook.Set(nil)

		testMQTTSendPIPacket(mqttPacketPubRec, t, sub, pi)
		testAwait(t, entered, "the PUBREL's write entry")
		testMQTTSendPIPacket(mqttPacketPubComp, t, sub, pi)
		testExchangePhaseIs(t, sess, nonce, mqttExchangeTerminalPendingDrain)
		free()
		testMQTTReadPIPacket(mqttPacketPubRel, t, subr, pi)
		testExchangePhaseIs(t, sess, nonce, mqttExchangeTerminal)
		testSlotGone(t, sess, pi, 5*time.Second)
	})
	t.Run("window", func(t *testing.T) {
		o := testMQTTDefaultOptions()
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)
		sub, subr := testMQTTConnect(t, &mqttConnInfo{clientID: "turn-blocked-window"}, o.MQTT.Host, o.MQTT.Port)
		defer sub.Close()
		testMQTTCheckConnAck(t, subr, mqttConnAckRCConnectionAccepted, false)
		testMQTTSub(t, 1, sub, subr, []*mqttFilter{{filter: "foo", qos: 2}}, []byte{2})
		pub, pubr := testMQTTConnect(t, &mqttConnInfo{clientID: "turn-blocked-window-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
		defer pub.Close()
		testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)
		testMQTTPublish(t, pub, pubr, 2, false, false, "foo", 1, []byte("payload"))
		pi := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQoS2, []byte("payload"))
		sess := testMQTTResidentSession(t, s, "turn-blocked-window")
		held, release := testHoldWindowFrames(t, mqttPacketPubRel, func(got *mqttSession) bool { return got == sess })
		defer release()

		testMQTTSendPIPacket(mqttPacketPubRec, t, sub, pi)
		checkFor(t, 5*time.Second, 5*time.Millisecond, func() error {
			if held.Load() == 0 {
				return errors.New("the PUBREL is not at its write")
			}
			return nil
		})
		testMQTTSendPIPacket(mqttPacketPubComp, t, sub, pi)
		checkFor(t, 5*time.Second, 5*time.Millisecond, func() error {
			sess.mu.Lock()
			defer sess.mu.Unlock()
			if e := sess.win.t.byPI[pi]; e != nil && !e.completed {
				return fmt.Errorf("the exchange still awaits its PUBCOMP at %q", e.rec.S)
			}
			return nil
		})
		release()
		testMQTTReadPIPacket(mqttPacketPubRel, t, subr, pi)
		testAwaitWindowState(t, sess, pi, _EMPTY_)
	})
}

// The drain's turn does not extend over the terminal cleanup, whose deletes are round trips a PUBCOMP on
// the read loop must not wait out.
func TestDrainEndsItsTurnBeforeTheTerminalCleanup(t *testing.T) {
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprintf("response lost=%v", lost), func(t *testing.T) {
			t.Parallel()
			w := newTestActionTurnWorld(t, "turn-cleanup", nil)
			if res := w.sess.mqttTerminalizeOnPubComp(w.live); !res.recorded || res.outcome != mqttTerminalHeldByAction {
				t.Fatalf("the PUBCOMP over a live action concluded %+v", res)
			}
			var deletes, held atomic.Int32
			asm := w.sess.asm
			asm.mu.Lock()
			asm.testDrainComplete = func(_ *mqttCompleteExchangeDrainRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
				out, err := write()
				if err == nil && lost {
					err = errors.New("test: response lost")
				}
				return out, err
			}
			asm.testInflightDelete = func(seq uint64) error {
				deletes.Add(1)
				w.sess.mu.Lock()
				if w.act.turn != nil {
					held.Add(1)
				}
				w.sess.mu.Unlock()
				return asm.jsa.deleteMsg(mqttSessStreamName, seq, true)
			}
			asm.mu.Unlock()
			t.Cleanup(func() {
				asm.mu.Lock()
				asm.testDrainComplete, asm.testInflightDelete = nil, nil
				asm.mu.Unlock()
			})
			w.sess.startActionDrain(w.c, w.act)
			if deletes.Load() == 0 || held.Load() != 0 {
				t.Fatalf("the cleanup deleted the slot %d times, %d of them inside the drain's turn; want at least one, none inside",
					deletes.Load(), held.Load())
			}
			testExchangePhaseIs(t, w.sess, w.nonce, mqttExchangeTerminal)
		})
	}
}

// The turn is the action's of the exchange that the PUBCOMP completes, not the identifier's.
func TestPubCompTakesOnlyItsOwnExchangesTurn(t *testing.T) {
	name := mqttInflightName{subject: "s", gen: "g", pi: 7}
	for _, tc := range []struct {
		name    string
		slot    mqttInflightSlotRef
		drained bool
		waits   bool
	}{
		{name: "its own action", slot: mqttInflightSlotRef{name: name, nonce: "n"}, waits: true},
		{name: "a successor's under the identifier", slot: mqttInflightSlotRef{name: name, nonce: "other"}},
		{name: "another generation's", slot: mqttInflightSlotRef{name: mqttInflightName{subject: "s2", gen: "g2", pi: 7}, nonce: "n"}},
		{name: "a drained one", slot: mqttInflightSlotRef{name: name, nonce: "n"}, drained: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sess := &mqttSession{}
			act := &mqttSendAction{slot: tc.slot, drained: tc.drained}
			sess.sendsInFlight = map[uint16]*mqttSendHold{7: {action: act}}
			parked := make(chan struct{}, 1)
			hook := func(*mqttSendAction) { parked <- struct{}{} }
			sess.testActionTurnWait.Store(&hook)
			end := sess.takeActionTurn(act)
			took := make(chan struct{})
			go func() {
				defer close(took)
				sess.takePubCompTurn(mqttInflightSlotRef{name: name, nonce: "n"})()
			}()
			if tc.waits {
				testAwait(t, parked, "the PUBCOMP waiting for its own action's turn")
				end()
				testAwait(t, took, "the PUBCOMP getting the turn")
				return
			}
			testAwait(t, took, "the PUBCOMP going on past a turn that is not its exchange's")
			end()
		})
	}
}

// Shared QoS 2 with the PUBREL queue in the continuation worker's hands, where every drain runs beside
// the read loop: no PUBCOMP loses a store attempt to one. The overlap is forced for every identifier. A
// token clearance waits until that identifier's PUBCOMP is waiting for its turn or has read the live
// token, and an advance over a live token waits until the clearance landed or the drain is waiting.
func TestSharedQoS2PubCompsLandOnTheirFirstAttempt(t *testing.T) {
	const n = 12
	rig := newTestElectionRig(t, "pubcomp-turns", time.Minute)
	a := rig.join("a", 2)
	var pis []uint16
	for i := range n {
		rig.publish(fmt.Sprintf("m%d", i))
		pis = append(pis, a.receive(2, fmt.Sprintf("m%d", i)))
	}
	// By exchange, never by identifier. The test's own waits end on a deadline, which fails it.
	type exchange struct {
		met, submitted, refused, unclear int
		cleared                          bool
	}
	var mu sync.Mutex
	exchanges, expired := map[string]*exchange{}, 0
	with := func(nonce string, f func(x *exchange)) {
		mu.Lock()
		defer mu.Unlock()
		if exchanges[nonce] == nil {
			exchanges[nonce] = &exchange{}
		}
		f(exchanges[nonce])
	}
	until := func(nonce string, cond func(x *exchange) bool) {
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
			var ok bool
			with(nonce, func(x *exchange) {
				if ok = cond(x); !ok && time.Now().After(deadline) {
					expired++
					ok = true
				}
			})
			if ok {
				return
			}
		}
	}
	sess, asm := a.sess(), a.sess().asm
	parked := func(act *mqttSendAction) { with(act.slot.nonce, func(x *exchange) { x.met++ }) }
	sess.testActionTurnWait.Store(&parked)
	asm.mu.Lock()
	asm.testInflightStore = func(subject string, expectSeq uint64, r *mqttInflightRecord) (uint64, error) {
		if r.State != mqttInflightPubRelReady || r.ActionToken != _EMPTY_ {
			return asm.jsa.storeInflightCAS(subject, expectSeq, r)
		}
		until(r.Nonce, func(x *exchange) bool { return x.met > 0 })
		seq, err := asm.jsa.storeInflightCAS(subject, expectSeq, r)
		with(r.Nonce, func(x *exchange) {
			if x.cleared = err == nil; !x.cleared {
				x.unclear++
			}
		})
		return seq, err
	}
	asm.mu.Unlock()
	t.Cleanup(func() {
		sess.testActionTurnWait.Store(nil)
		asm.mu.Lock()
		asm.testInflightStore = nil
		asm.mu.Unlock()
	})
	var refusals atomic.Int32
	id := a.id
	mqttTestRetainedPubRelRefusedHook.Set(func(sess *mqttSession, _ uint16) bool {
		return sess.id == id && refusals.Add(1) == 1
	})
	t.Cleanup(func() { mqttTestRetainedPubRelRefusedHook.Set(nil) })
	testSetAckAdvance(t, sess, func(req *mqttAdvanceExchangeAckRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		if req.Register == nil || req.Register.State != mqttInflightPubRelReady {
			return write()
		}
		nonce := req.Register.Nonce
		if req.Register.ActionToken != _EMPTY_ {
			with(nonce, func(x *exchange) { x.met++ })
			until(nonce, func(x *exchange) bool { return x.cleared || x.met > 1 })
		}
		out, err := write()
		with(nonce, func(x *exchange) {
			x.submitted++
			if err != nil {
				x.refused++
			}
		})
		return out, err
	})
	for _, pi := range pis {
		a.answer(mqttPacketPubRec, pi)
	}
	for _, pi := range pis {
		testMQTTReadPIPacket(mqttPacketPubRel, t, a.r, pi)
		a.answer(mqttPacketPubComp, pi)
	}
	rig.nothingStored(a)
	mu.Lock()
	defer mu.Unlock()
	if len(exchanges) != n || expired != 0 {
		t.Fatalf("a drain and its PUBCOMP met on %d exchanges of %d, and %d waits expired", len(exchanges), n, expired)
	}
	for nonce, x := range exchanges {
		if x.met == 0 || x.submitted != 1 || x.refused != 0 || x.unclear != 0 {
			t.Fatalf("exchange %s: %+v; want a met drain, no failed clearance and one PUBCOMP advance that lands", nonce, *x)
		}
	}
}
