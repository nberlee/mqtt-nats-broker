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
	"time"
)

// Background consumer deletes are paced (issue #212).
//
// A consumer delete is a meta-layer operation, and the data layer applies it synchronously in the
// cluster-serial meta apply loop on every node (nats-server's processConsumerRemoval →
// processClusterDeleteConsumer: stop the consumer, delete its raft node, remove its directory). A
// consumer CREATE needs the same loop. So a backlog of retirement deletes issued as fast as the
// background workers can go competes with every resubscribing client's creates, and on slow
// storage the creates time out.
//
// THE BROKER'S BACKGROUND DELETES THEREFORE TAKE A SLOT, and the guarantee is one sentence: on one
// broker, a paced consumer delete request is issued only when no other paced delete of that broker
// is awaiting its answer, and at least mqttBackgroundDeleteSpacing has passed since the previous
// issued one returned (answer, error answer or timeout). One pacer per Server, shared by every
// account, because the meta layer is shared by every account. On the normal clustered removal path
// the consumer's former leader answers only after its local cleanup returns, so slow storage on that
// node lengthens the pacing by itself. One delete is available at once after idle, and neither idle
// time nor refusals accumulate credit.
//
// OUTSIDE THE CLAIM: when a request reaches JetStream (the service connection buffers), how long
// nodes other than the answering one take to apply it, a delete whose wait ended unanswered (it may
// still be applied later: a recovery or retirement-owner delete records nothing and its outstanding
// duty retries and classifies its own answer, and a sweep rediscovers only what still stands), a
// peer broker's deletes, and every foreground delete.
//
// A caller states its disposition at every delete (mqttDeleteAdmission). A FOREGROUND delete — a
// client's own lifecycle operation, or a cleanup whose caller is the only actor that will ever name
// the consumer — is never paced. A PACED delete that finds no slot is refused before anything is
// registered or queued (errMQTTDeletePaced), so it records nothing and needs no settlement; whether
// the caller then waits, hands the work on or skips is its own (docs/ARCHITECTURE.md, "Background
// consumer deletes are paced").

// mqttBackgroundDeleteSpacing is the least time from one paced consumer delete's return to the
// broker's next. Zero or less disables pacing. A starting value: nothing has established it as the
// interval a given store needs.
var mqttBackgroundDeleteSpacing = newMQTTKnob(3 * time.Second)

// mqttDeletePacePendingPoll is how often a waiter re-checks while another paced delete is in flight.
var mqttDeletePacePendingPoll = newMQTTKnob(20 * time.Millisecond)

// errMQTTDeletePaced reports a paced delete that found no slot, or whose wait was cancelled. Nothing
// was registered or queued.
var errMQTTDeletePaced = fmt.Errorf("%w: background consumer deletes are paced", errMQTTRequestNotSent)

// mqttDeleteAdmission is a delete's disposition, stated by its caller.
type mqttDeleteAdmission uint8

const (
	// mqttDeleteForeground is never paced: a client's own lifecycle operation, or a cleanup whose
	// caller is the only actor that will ever name the consumer.
	mqttDeleteForeground mqttDeleteAdmission = iota
	// mqttDeletePaced takes a slot or is refused with errMQTTDeletePaced.
	mqttDeletePaced
)

// mqttConsumerDeletePacer is one broker's slot for paced consumer deletes.
type mqttConsumerDeletePacer struct {
	mu sync.Mutex
	// inFlight is set from a take until its delete returns.
	inFlight bool
	// lastReturn is when the latest issued paced delete returned.
	lastReturn time.Time
	// held is a test seam: while set, no slot is available.
	held bool
}

// take reserves the slot, or reports false: quit closed (the last point at which shutdown refuses
// a fresh delete; a take admitted before quit is in flight and may still be issued), another paced
// delete in flight, or the spacing not yet elapsed since the previous one returned. Pacing disabled
// admits without reserving (reserved false).
func (p *mqttConsumerDeletePacer) take(quit <-chan struct{}) (reserved, ok bool) {
	if h := mqttTestDeletePaceTakeHookV.Load(); h != nil {
		(*h)()
	}
	spacing := mqttBackgroundDeleteSpacing.Get()
	p.mu.Lock()
	defer p.mu.Unlock()
	// QUIT IS READ LAST, under the mutex, immediately before the reservation: a take that found
	// the slot eligible after shutdown closed admission must not reserve it.
	select {
	case <-quit:
		return false, false
	default:
	}
	if spacing <= 0 {
		return false, true
	}
	if p.held || p.inFlight || time.Since(p.lastReturn) < spacing {
		return false, false
	}
	p.inFlight = true
	return true, true
}

// mqttTestDeletePaceTakeHookV, when set, runs at a take's entry, before anything is decided, so a
// test can close quit while a take is under way.
var mqttTestDeletePaceTakeHookV atomic.Pointer[func()]

// release ends a reserved take. A delete that was issued starts the interval; one that returned
// errMQTTRequestNotSent (an inherited gate's refusal, a deadline already passed) sent nothing, so no
// interval starts. A timeout, an error answer and quit while awaiting all count as issued.
func (p *mqttConsumerDeletePacer) release(issued bool) {
	p.mu.Lock()
	p.inFlight = false
	if issued {
		p.lastReturn = time.Now()
	}
	p.mu.Unlock()
}

// untilDue is how long a waiter should sleep before trying again.
func (p *mqttConsumerDeletePacer) untilDue() time.Duration {
	spacing := mqttBackgroundDeleteSpacing.Get()
	if spacing <= 0 {
		return 0
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.held || p.inFlight {
		return mqttDeletePacePendingPoll.Get()
	}
	if d := spacing - time.Since(p.lastReturn); d > 0 {
		return d
	}
	return 0
}

// deletePacer is the broker's pacer, nil when this jsa has no server (unit fixtures).
func (jsa *mqttJSA) deletePacer() *mqttConsumerDeletePacer {
	if jsa.mqttJSACore == nil || jsa.c == nil || jsa.c.srv == nil {
		return nil
	}
	return &jsa.c.srv.deletePace
}

// awaitDeleteSlot sleeps until a paced delete is worth trying again, holding no lock. It reports
// false — a cancellation, after which the caller queues nothing — when quit closes or stop reports
// true; stop is polled at each wake, so within one spacing. It reserves nothing: the caller re-runs
// its own checks and then attempts the paced delete, which may still be refused.
func (jsa *mqttJSA) awaitDeleteSlot(stop func() bool) bool {
	p := jsa.deletePacer()
	for {
		if stop != nil && stop() {
			return false
		}
		select {
		case <-jsa.quitCh:
			return false
		default:
		}
		if p == nil {
			return true
		}
		d := p.untilDue()
		if d <= 0 {
			return true
		}
		t := time.NewTimer(d)
		select {
		case <-t.C:
		case <-jsa.quitCh:
			t.Stop()
			return false
		}
	}
}

// isDeletePaced reports a paced delete's refusal.
func isDeletePaced(err error) bool { return errors.Is(err, errMQTTDeletePaced) }

// deleteSlotDue is how long until a paced delete is worth trying again on this jsa's broker.
func (jsa *mqttJSA) deleteSlotDue() time.Duration {
	if p := jsa.deletePacer(); p != nil {
		return p.untilDue()
	}
	return 0
}
