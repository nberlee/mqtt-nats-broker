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
	"go/ast"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// issue #212: the broker's paced consumer deletes take one slot per server. The slot's rule, as a
// unit: one in flight at a time, and the next only the spacing after the previous issued one
// returned.

// setMQTTBackgroundDeleteSpacing enables pacing for one test (TestMain disables it).
func setMQTTBackgroundDeleteSpacing(d time.Duration) (restore func()) {
	prev := mqttBackgroundDeleteSpacing.Get()
	mqttBackgroundDeleteSpacing.Set(d)
	return func() { mqttBackgroundDeleteSpacing.Set(prev) }
}

// holdDeleteSlot makes the server's slot unavailable until the returned release.
func holdDeleteSlot(s *Server) (release func()) {
	p := &s.deletePace
	p.mu.Lock()
	p.held = true
	p.mu.Unlock()
	return func() {
		p.mu.Lock()
		p.held = false
		p.mu.Unlock()
	}
}

func TestADeleteSlotIsOneInFlightThenTheSpacingAfterItsReturn(t *testing.T) {
	t.Cleanup(setMQTTBackgroundDeleteSpacing(200 * time.Millisecond))
	var p mqttConsumerDeletePacer
	quit := make(chan struct{})

	if reserved, ok := p.take(quit); !ok || !reserved {
		t.Fatal("an idle slot refused its first take")
	}
	if _, ok := p.take(quit); ok {
		t.Fatal("a second take was admitted while the first was in flight")
	}
	if d := p.untilDue(); d <= 0 || d > mqttDeletePacePendingPoll.Get() {
		t.Fatalf("while one is in flight a waiter must poll, got %v", d)
	}
	p.release(true)
	if _, ok := p.take(quit); ok {
		t.Fatal("a take inside the interval after an issued return was admitted")
	}
	if d := p.untilDue(); d <= 0 || d > 200*time.Millisecond {
		t.Fatalf("untilDue after an issued return = %v, want within the spacing", d)
	}
	time.Sleep(220 * time.Millisecond)
	// Idle time accumulates no credit: one take, then refused again.
	time.Sleep(300 * time.Millisecond)
	if reserved, ok := p.take(quit); !ok || !reserved {
		t.Fatal("a take after the interval was refused")
	}
	if _, ok := p.take(quit); ok {
		t.Fatal("idle time accumulated credit for a second take")
	}
	// A return that sent nothing starts no interval.
	p.release(false)
	if reserved, ok := p.take(quit); !ok || !reserved {
		t.Fatal("a take after a return that sent nothing was refused")
	}
	p.release(true)

	// Shutdown refuses a fresh take whatever the clock says.
	time.Sleep(220 * time.Millisecond)
	close(quit)
	if _, ok := p.take(quit); ok {
		t.Fatal("a take after quit was admitted")
	}
}

// A take under way when shutdown closes admission does not reserve the slot, even though the slot
// was eligible all along.
func TestATakeUnderWayWhenQuitClosesReservesNothing(t *testing.T) {
	t.Cleanup(setMQTTBackgroundDeleteSpacing(200 * time.Millisecond))
	var p mqttConsumerDeletePacer
	quit := make(chan struct{})
	h := func() { close(quit) }
	prev := mqttTestDeletePaceTakeHookV.Swap(&h)
	defer mqttTestDeletePaceTakeHookV.Store(prev)
	if _, ok := p.take(quit); ok || p.inFlight {
		t.Fatal("a take during which quit closed reserved the slot")
	}
}

// The slot is the SERVER's: two brokers in one process pace independently.
func TestTwoServersPaceTheirDeletesIndependently(t *testing.T) {
	t.Cleanup(setMQTTBackgroundDeleteSpacing(time.Hour))
	quit := make(chan struct{})
	defer close(quit)
	s1, s2 := &Server{}, &Server{}
	if p := testPacedJSA(s1, quit).deletePacer(); p != &s1.deletePace {
		t.Fatal("a jsa does not pace on its own server's slot")
	}
	if reserved, ok := testPacedJSA(s1, quit).deletePacer().take(quit); !ok || !reserved {
		t.Fatal("the first server's idle slot refused")
	}
	if _, ok := testPacedJSA(s1, quit).deletePacer().take(quit); ok {
		t.Fatal("the first server admitted a second delete while one was in flight")
	}
	if reserved, ok := testPacedJSA(s2, quit).deletePacer().take(quit); !ok || !reserved {
		t.Fatal("the second server's slot was held by the first server's delete")
	}
}

func TestADisabledSpacingAdmitsEveryTakeWithoutReserving(t *testing.T) {
	t.Cleanup(setMQTTBackgroundDeleteSpacing(0))
	var p mqttConsumerDeletePacer
	quit := make(chan struct{})
	for range 3 {
		if reserved, ok := p.take(quit); !ok || reserved {
			t.Fatalf("a disabled pacer answered reserved=%v ok=%v, want an unreserved admission", reserved, ok)
		}
	}
}

// testPacedJSA is a jsa on a server that is not running: enough for the pacer, never for a request.
func testPacedJSA(s *Server, quit chan struct{}) *mqttJSA {
	return &mqttJSA{mqttJSACore: &mqttJSACore{c: &client{srv: s}, quitCh: quit}}
}

func TestADeleteSlotWaitIsCancelledByQuitAndByStop(t *testing.T) {
	t.Cleanup(setMQTTBackgroundDeleteSpacing(time.Hour))
	t.Cleanup(func(prev time.Duration) func() {
		mqttDeletePacePendingPoll.Set(20 * time.Millisecond)
		return func() { mqttDeletePacePendingPoll.Set(prev) }
	}(mqttDeletePacePendingPoll.Get()))

	t.Run("quit only", func(t *testing.T) {
		s := &Server{}
		quit := make(chan struct{})
		jsa := testPacedJSA(s, quit)
		s.deletePace.lastReturn = time.Now() // the next slot is an hour away
		done := make(chan bool, 1)
		go func() { done <- jsa.awaitDeleteSlot(func() bool { return false }) }()
		time.Sleep(50 * time.Millisecond)
		close(quit)
		select {
		case ok := <-done:
			if ok {
				t.Fatal("a wait ended by quit reported the slot due")
			}
		case <-time.After(time.Second):
			t.Fatal("a wait did not end promptly on quit")
		}
	})
	t.Run("stop only", func(t *testing.T) {
		s := &Server{}
		quit := make(chan struct{})
		defer close(quit)
		jsa := testPacedJSA(s, quit)
		release := holdDeleteSlot(s) // the waiter polls
		defer release()
		var stopped atomic.Bool
		done := make(chan bool, 1)
		go func() { done <- jsa.awaitDeleteSlot(stopped.Load) }()
		time.Sleep(50 * time.Millisecond)
		stopped.Store(true)
		select {
		case ok := <-done:
			if ok {
				t.Fatal("a wait ended by stop reported the slot due")
			}
		case <-time.After(time.Second):
			t.Fatal("a wait did not end within one poll of stop")
		}
	})
}

func TestAPacedDeleteRefusedForWantOfASlotSendsNothing(t *testing.T) {
	t.Cleanup(setMQTTBackgroundDeleteSpacing(time.Hour))
	s := &Server{}
	quit := make(chan struct{})
	defer close(quit)
	jsa := testPacedJSA(s, quit)
	s.deletePace.lastReturn = time.Now()
	var requested atomic.Int32
	t.Cleanup(func(prev *func(string, string)) func() {
		h := func(string, string) { requested.Add(1) }
		mqttTestConsumerDeleteRequestHookV.Store(&h)
		return func() { mqttTestConsumerDeleteRequestHookV.Store(prev) }
	}(mqttTestConsumerDeleteRequestHookV.Load()))

	if _, err := jsa.deleteConsumer(mqttStreamName, "c", false, mqttDeletePaced); !isDeletePaced(err) {
		t.Fatalf("a paced delete with no slot returned %v, want errMQTTDeletePaced", err)
	}
	if !errors.Is(errMQTTDeletePaced, errMQTTRequestNotSent) {
		t.Fatal("errMQTTDeletePaced must say nothing was sent")
	}
	// A paced no-wait delete is refused outright, slot or not.
	s.deletePace.lastReturn = time.Time{}
	if _, err := jsa.deleteConsumer(mqttStreamName, "c", true, mqttDeletePaced); !errors.Is(err, errMQTTRequestNotSent) || isDeletePaced(err) {
		t.Fatalf("a paced no-wait delete returned %v, want a not-sent refusal of its own", err)
	}
	if n := requested.Load(); n != 0 {
		t.Fatalf("a refused paced delete reached the request %d time(s)", n)
	}
	if s.deletePace.inFlight {
		t.Fatal("a refused paced delete left the slot in flight")
	}
}

// The disposition of every consumer delete, by call expression (issue #212). The admission is a
// parameter, so none can be unstated; this pins WHICH each one states, each expression on its own,
// so a background delete cannot quietly become foreground or the reverse.
var testDeleteDispositions = map[string]string{
	"ephemeral_identity.go:(mqttJSA).deleteEphemeralConsumerDefinite#1":              "mqttDeleteForeground",
	"ephemeral_identity.go:(mqttJSA).deleteEphemeralConsumerBestEffort#1":            "mqttDeleteForeground",
	"ephemeral_identity.go:(mqttJSA).deleteEphemeralConsumerBestEffort#2":            "mqttDeleteForeground",
	"orphan_qos2_sweep.go:(mqttAccountSessionManager).deleteOrphanPubRelConsumers#1": "mqttDeletePaced",
	"outbound_discard_exec.go:(mqttAccountSessionManager).deleteRecoveryConsumer#1":  "mqttDeletePaced",
	"outbound_source_retire.go:(mqttSession).deleteRetiredConsumer#1":                "mqttDeletePaced",
	"qos2_shared_affine.go:(mqttSession).ensureQ2AffineConsumerSubscription#1":       "mqttDeleteForeground",
	"qos2_shared_affine.go:(mqttSession).finishQ2AffineUnwind#1":                     "mqttDeleteForeground",
	"sess_manager.go:(mqttAccountSessionManager).sweepOrphanedConsumersBefore#1":     "mqttDeletePaced",
	"sess_teardown.go:(mqttSession).deleteTeardownTargets#1":                         "mqttDeleteForeground",
	"sess_teardown.go:(mqttSession).deleteTeardownTargets#2":                         "mqttDeleteForeground",
	"sess_teardown.go:(mqttSession).deleteTeardownTargets#3":                         "mqttDeleteForeground",
	"shared_lifecycle_ops.go:(mqttJSA).deleteSharedIncarnationConsumer#1":            "mqttDeleteForeground",
	"shared_lifecycle_sweep.go:(mqttAccountSessionManager).sweepSharedConsumers#1":   "mqttDeletePaced",
}

func TestEveryConsumerDeleteStatesItsPinnedDisposition(t *testing.T) {
	t.Parallel()
	got := map[string]string{}
	for key, f := range fgCensusParse(t) {
		ord := 0
		// ast.Inspect visits in source order, so the ordinal is the expression's position in its
		// function.
		ast.Inspect(f.fd.Body, func(m ast.Node) bool {
			call, ok := m.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok || sel.Sel.Name != "deleteConsumer" {
				return true
			}
			ord++
			adm := "<not a named disposition>"
			if len(call.Args) == 4 {
				if id, ok := call.Args[3].(*ast.Ident); ok {
					adm = id.Name
				}
			}
			got[fmt.Sprintf("%s#%d", key, ord)] = adm
			return true
		})
	}
	var diff []string
	for k, want := range testDeleteDispositions {
		if got[k] != want {
			diff = append(diff, k+": got "+got[k]+", want "+want)
		}
	}
	for k, adm := range got {
		if _, ok := testDeleteDispositions[k]; !ok {
			diff = append(diff, k+": "+adm+" is not pinned")
		}
	}
	sort.Strings(diff)
	if len(diff) > 0 {
		t.Errorf("consumer delete dispositions differ from the pinned table (docs/ARCHITECTURE.md, "+
			"\"Background consumer deletes are paced\"):\n  %s", strings.Join(diff, "\n  "))
	}
}
