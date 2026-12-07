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
	"reflect"
	"testing"
)

// A landed acceptance kicks the recovery root of every generation its client left unretired,
// newest first, and never the generation it now serves (issue #209).
//
// The account manager here has no client and so no server, so kickRecoveryRoot records each key
// in the kick set and its queue and starts no worker: the set and its order are read exactly as
// the acceptance left them, in one acquisition of the kick mutex.
func TestALandedAcceptanceKicksEveryOutstandingGeneration(t *testing.T) {
	const (
		id    = "accept-kick"
		epoch = "accept-kick-epoch"
		l     = uint64(3)
	)
	tok := func(ord uint64) string {
		t.Helper()
		g, err := mqttGenToken(l, ord)
		if err != nil {
			t.Fatalf("generation token %d: %v", ord, err)
		}
		return g
	}
	outstanding := func(ords ...uint64) []mqttOutstandingGen {
		var out []mqttOutstandingGen
		for _, o := range ords {
			out = append(out, mqttOutstandingGen{Ord: o, Phase: mqttOutstandingOpen})
		}
		return out
	}
	for _, tc := range []struct {
		name string
		kind mqttTransitionKind
		// cur is the generation the landed authority serves; out its lifecycle's outstanding list,
		// in the order the list carries it.
		cur  uint64
		out  []uint64
		want []uint64 // the kicked ordinals, in queue order
		// free is how many slots the kick set has left before the acceptance; 0 means empty.
		free int
	}{
		{"reopen", mqttTransitionAcceptReopen, 7, []uint64{2, 5}, []uint64{5, 2}, 0},
		{"displace", mqttTransitionAcceptDisplace, 7, []uint64{5, 2}, []uint64{5, 2}, 0},
		// The handoff appends its immediate predecessor (6) beside an older one (2).
		{"clean start handoff", mqttTransitionAcceptHandoff, 7, []uint64{2, 6}, []uint64{6, 2}, 0},
		{"resume handoff", mqttTransitionAcceptHandoff, 7, []uint64{2}, []uint64{2}, 0},
		{"create", mqttTransitionAcceptCreate, 0, nil, nil, 0},
		// One slot left: the generation the handoff just discarded takes it, the older one is
		// the periodic pass's.
		{"clean start handoff at the cap", mqttTransitionAcceptHandoff, 7, []uint64{2, 6}, []uint64{6}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			asm := &mqttAccountSessionManager{sessStreamEpoch: epoch}
			asm.jsa.mqttJSACore = &mqttJSACore{} // no client: the kick starts no worker
			// The lifecycle drive reads as already running, so its kick is recorded as owed again
			// rather than started: the test reads whether it was requested.
			asm.lifecycleKicks = map[string]bool{id: false}
			if tc.free > 0 {
				// Other clients' roots fill the set to its last free slots.
				rk := &asm.recoveryKick
				rk.keys = make(map[mqttRecoveryKickKey]*mqttRecoveryKickState)
				for i := 0; i < mqttRecoveryKickCap-tc.free; i++ {
					k := mqttRecoveryKickKey{id: fmt.Sprintf("other-%d", i), epoch: epoch, gen: tok(1)}
					rk.keys[k] = &mqttRecoveryKickState{}
					rk.queue = append(rk.queue, k)
				}
			}
			sess := &mqttSession{id: id, asm: asm}
			tr := &mqttAuthorityTransition{
				Attempt: &mqttTransitionAttempt{ID: id, Epoch: epoch, Kind: tc.kind},
				Auth: &mqttOutboundAuthority{ID: id, Epoch: epoch, Gen: tok(tc.cur),
					State: mqttAuthorityServing, Life: &mqttLifecycleState{L: l, Outstanding: outstanding(tc.out...)}},
			}
			sess.kickRetirementAfterAcceptance(tr)

			var want []mqttRecoveryKickKey
			for _, o := range tc.want {
				want = append(want, mqttRecoveryKickKey{id: id, epoch: epoch, gen: tok(o)})
			}
			rk := &asm.recoveryKick
			rk.mu.Lock()
			var queue []mqttRecoveryKickKey
			for _, k := range rk.queue {
				if k.id == id {
					queue = append(queue, k)
				}
			}
			keys := map[mqttRecoveryKickKey]bool{}
			for k := range rk.keys {
				if k.id == id {
					keys[k] = true
				}
			}
			running := rk.running
			rk.mu.Unlock()

			if running {
				t.Fatal("fixture: a manager with no server must start no worker")
			}
			if !reflect.DeepEqual(queue, want) {
				t.Fatalf("kick queue %v, want %v (every outstanding generation, newest first)", queue, want)
			}
			if len(keys) != len(want) {
				t.Fatalf("kick set %v, want exactly %v", keys, want)
			}
			asm.mu.Lock()
			lifecycleKicked := asm.lifecycleKicks[id]
			asm.mu.Unlock()
			if wantLife := tc.kind == mqttTransitionAcceptReopen || tc.kind == mqttTransitionAcceptDisplace; lifecycleKicked != wantLife {
				t.Fatalf("lifecycle drive kicked %v, want %v", lifecycleKicked, wantLife)
			}
			if keys[mqttRecoveryKickKey{id: id, epoch: epoch, gen: tok(tc.cur)}] && tc.kind != mqttTransitionAcceptCreate {
				t.Fatalf("the generation the acceptance serves was kicked: %v", keys)
			}
		})
	}
}

// An acceptance that returns WITHOUT confirming its landing kicks only the generations its prior
// authority listed outstanding, whose closures were all committed before it was composed — never
// what the batch itself would discard, a Clean Start handoff's predecessor, which still serves if
// the batch did not land (issue #209). Its landed counterpart kicks both, predecessor first.
func TestAnUnlandedAcceptanceKicksOnlyWhatWasAlreadyOutstanding(t *testing.T) {
	const (
		id    = "accept-unlanded"
		epoch = "accept-unlanded-epoch"
		l     = uint64(4)
	)
	tok := func(ord uint64) string {
		t.Helper()
		g, err := mqttGenToken(l, ord)
		if err != nil {
			t.Fatalf("generation token %d: %v", ord, err)
		}
		return g
	}
	life := func(ords ...uint64) *mqttLifecycleState {
		ls := &mqttLifecycleState{L: l}
		for _, o := range ords {
			ls.Outstanding = append(ls.Outstanding, mqttOutstandingGen{Ord: o, Phase: mqttOutstandingOpen})
		}
		return ls
	}
	queued := func(t *testing.T, asm *mqttAccountSessionManager) []mqttRecoveryKickKey {
		t.Helper()
		rk := &asm.recoveryKick
		rk.mu.Lock()
		defer rk.mu.Unlock()
		if len(rk.keys) != len(rk.queue) {
			t.Fatalf("kick set %d keys, queue %d", len(rk.keys), len(rk.queue))
		}
		return append([]mqttRecoveryKickKey(nil), rk.queue...)
	}
	keys := func(ords ...uint64) []mqttRecoveryKickKey {
		var out []mqttRecoveryKickKey
		for _, o := range ords {
			out = append(out, mqttRecoveryKickKey{id: id, epoch: epoch, gen: tok(o)})
		}
		return out
	}
	newSess := func() (*mqttSession, *mqttAccountSessionManager) {
		asm := &mqttAccountSessionManager{sessStreamEpoch: epoch}
		asm.jsa.mqttJSACore = &mqttJSACore{} // no client: the kick starts no worker
		asm.lifecycleKicks = map[string]bool{id: false}
		return &mqttSession{id: id, asm: asm}, asm
	}
	// A Clean Start handoff over generation 6, which serves, with generation 2 already ended.
	handoff := &mqttAuthorityTransition{
		Attempt: &mqttTransitionAttempt{ID: id, Epoch: epoch, Kind: mqttTransitionAcceptHandoff},
		Prev: &mqttOutboundAuthority{ID: id, Epoch: epoch, Gen: tok(6), State: mqttAuthorityServing,
			Life: life(2)},
		Auth: &mqttOutboundAuthority{ID: id, Epoch: epoch, Gen: tok(7), State: mqttAuthorityServing,
			Life: life(2, 6)},
	}
	reopen := &mqttAuthorityTransition{
		Attempt: &mqttTransitionAttempt{ID: id, Epoch: epoch, Kind: mqttTransitionAcceptReopen},
		Prev: &mqttOutboundAuthority{ID: id, Epoch: epoch, Gen: tok(5), State: mqttAuthorityClosed,
			Life: life(2, 5)},
		Auth: &mqttOutboundAuthority{ID: id, Epoch: epoch, Gen: tok(6), State: mqttAuthorityServing,
			Life: life(2, 5)},
	}
	create := &mqttAuthorityTransition{
		Attempt: &mqttTransitionAttempt{ID: id, Epoch: epoch, Kind: mqttTransitionAcceptCreate},
		Auth:    &mqttOutboundAuthority{ID: id, Epoch: epoch, Gen: tok(0), State: mqttAuthorityServing, Life: life()},
	}
	for _, tc := range []struct {
		name   string
		t      *mqttAuthorityTransition
		landed bool
		want   []mqttRecoveryKickKey
	}{
		{"clean start handoff, unlanded: not its serving predecessor", handoff, false, keys(2)},
		{"clean start handoff, landed: the predecessor first", handoff, true, keys(6, 2)},
		{"reopen, unlanded", reopen, false, keys(5, 2)},
		{"create, unlanded", create, false, nil},
		{"nothing passed to the save path", nil, false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sess, asm := newSess()
			if tc.landed {
				sess.kickRetirementAfterAcceptance(tc.t)
			} else {
				sess.kickUnlandedAcceptanceRecovery(tc.t)
			}
			if got := queued(t, asm); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("kick queue %v, want %v", got, tc.want)
			}
		})
	}
}
