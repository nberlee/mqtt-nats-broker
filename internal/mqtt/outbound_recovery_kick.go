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
	"sync"
	"sync/atomic"
	"time"
)

// The prompt drive of a discarded generation's recovery (issue #107 7d).
//
// A teardown hands its source, drain and PUBREL consumers to the generation's recovery root
// instead of deleting them. The periodic recovery pass would retire them — eventually, at its own
// cadence — and until then each one keeps its stream's interest-retained traffic. So the teardown
// KICKS the root: this worker visits it with the pass's own visitRecoveryRoot, the same executor,
// the same cursor, the same budget per visit — except that a cleanup waiting for its paced delete
// slot (issue #212) re-reads the authority once per slot retry, uncharged, so under slot contention
// a kicked visit's store reads are not bounded by that budget. It is a CALLER, not a mechanism:
// nothing is correct because it runs, and everything it leaves is the pass's.
//
// It is a FIXED, BOUNDED attempt and judges no progress. Each kick grants its root at most
// mqttRecoveryKickMaxVisits CHARGED visits, served mqttRecoveryKickQuantum per turn, round-robin in
// FIFO order across the roots that are due; the root leaves the set when it concludes or its visits
// are spent. A root whose work is withheld, unreadable or contended therefore costs at most that
// many visits and, between completed visits, cannot starve another (one quantum per turn), and a
// kick that finds the set full is dropped. A visit waiting for a paced delete's slot (issue #212)
// is not a completed visit: while other paced callers keep winning the slot it keeps waiting, and
// every other root, the periodic pass aside, waits behind it without bound. Neither case loses
// anything: the root stays in the durable directory, which the periodic pass walks with eventual
// visitation and no latency bound.
//
// A VISIT ITS CLIENT'S FOREGROUND REFUSED IS NOT A VISIT (outbound_foreground_priority.go). An
// attempt is uncharged exactly when a coordinator check inside it actually refused it — at the
// visit's entry or at any authority attempt past it; every other attempt keeps its charge, a
// closure or root that cannot be read before the visit included (an announcement standing then
// exempts nothing). A refused root ends its turn and goes back behind a NOT-BEFORE time,
// mqttRecoveryKickBackoffMin doubling to mqttRecoveryKickBackoffMax and reset by a charged
// visit, so a client that stays announced holds its own cleanup back and nobody else's. The
// worker serves due roots only; between visits it sleeps — outside its mutex — only when none is
// due, until the earliest is or a new kick arrives, and a kick of a root already queued never
// postpones it. WITHIN a visit it waits for a paced consumer delete's slot (issue #212,
// consumer_delete_pace.go), spending no visit, and every other root waits behind it, due or not.
//
// Lifecycle: the worker is started by the first kick that finds none running and exits when the
// set is empty or the server is shutting down; a later kick starts a fresh one. One per account.
//
// WHAT IT REPORTS (issue #211), all of it written by the worker with no lock held, never by the
// enqueuer, which runs on the CONNECT path where even a log line can block. A kick that ends with
// its charged visits spent and no Gone observed WARNS once: its key's deletion is the latch, so a
// later kick of the same root is a new kick. Why a visit ended Gone is Debug, and so is a summary
// of the kicks the set dropped while full, rate-limited and carried forward to the next worker run
// so a drop is reported even if the worker that admitted its neighbours has exited.

const (
	// mqttRecoveryKickMaxVisits bounds the charged visits one kick grants its root. A typical
	// discarded generation — each consumer disposed, authorized, deleted; each obligation
	// discarded and its records deleted; the roll; the conclusion — completes in well under it.
	mqttRecoveryKickMaxVisits = 32
	// mqttRecoveryKickQuantum is how many of them a root receives per turn.
	mqttRecoveryKickQuantum = 8
	// mqttRecoveryKickCap bounds the roots awaiting the prompt drive.
	mqttRecoveryKickCap = 256
)

// mqttRecoveryKickCapReportEvery is the least interval between two summaries of the kicks the set
// dropped while full. A knob only so a test can see a second summary in bounded time.
var mqttRecoveryKickCapReportEvery = newMQTTKnob(10 * time.Second)

// mqttRecoveryKickBackoffMin and mqttRecoveryKickBackoffMax bound the not-before delay of a root
// its client's foreground refused. Knobs only so a test can drive many refusals in bounded time.
var (
	mqttRecoveryKickBackoffMin = newMQTTKnob(50 * time.Millisecond)
	mqttRecoveryKickBackoffMax = newMQTTKnob(time.Second)
)

// mqttRecoveryKickKey names one generation's root.
type mqttRecoveryKickKey struct {
	id, epoch, gen string
}

// mqttRecoveryKickState is one queued root's standing: the charged visits it has had, and the
// not-before time and backoff its last refusal set.
type mqttRecoveryKickState struct {
	visits    int
	notBefore time.Time
	backoff   time.Duration
}

// mqttRecoveryKick is the account's prompt-drive state.
type mqttRecoveryKick struct {
	mu      sync.Mutex
	queue   []mqttRecoveryKickKey
	keys    map[mqttRecoveryKickKey]*mqttRecoveryKickState
	running bool
	// wake tells a sleeping worker a new root was queued.
	wake chan struct{}
	// capDropped counts the kicks dropped while the set was full since the last summary, and
	// capFirst is the first of them; capReported is when the last summary was taken. The enqueuer
	// only counts; the worker reports (reportCapDrops).
	capDropped  int
	capFirst    mqttRecoveryKickKey
	capReported time.Time
}

// mqttRecoveryVisitOutcome is what one prompt-drive attempt came to.
type mqttRecoveryVisitOutcome uint8

const (
	// mqttRecoveryVisitCharged: the attempt counts against the kick — a visit performed, or a
	// closure or root this worker could not read. The root remains.
	mqttRecoveryVisitCharged mqttRecoveryVisitOutcome = iota
	// mqttRecoveryVisitGone: concluded, or never this worker's to visit.
	mqttRecoveryVisitGone
	// mqttRecoveryVisitRefused: a coordinator check refused it; nothing was charged.
	mqttRecoveryVisitRefused
)

// mqttTestRecoveryKickHookV, when set, is consulted before each queued root's turn: returning false
// PARKS the worker (it exits, leaving the set intact), which is how a test observes a teardown's
// state before any prompt retirement, and how it isolates the periodic pass from the prompt drive.
var mqttTestRecoveryKickHookV atomic.Pointer[func(id, gen string) bool]

// mqttTestRecoveryKickVisitV, when set, REPLACES one visit and reports its outcome, so a test can
// measure the worker's scheduling — the allowance, the quantum, the order, the refusals — apart
// from what a visit does.
var mqttTestRecoveryKickVisitV atomic.Pointer[func(id, gen string) mqttRecoveryVisitOutcome]

// mqttTestRecoveryKickOutcomeV, when set, observes every attempt's outcome. Nil in production.
var mqttTestRecoveryKickOutcomeV atomic.Pointer[func(id, gen string, out mqttRecoveryVisitOutcome)]

// mqttTestRecoveryKickTurnEndV, when set, is called after a turn's bookkeeping, with no lock held
// and before its lines are written. Nil in production.
var mqttTestRecoveryKickTurnEndV atomic.Pointer[func(id, gen string)]

// kickRecoveryRoot asks for a prompt visit of one discarded generation's root. Never blocks; safe
// with no lock held and under an open record transaction (it issues no request).
func (as *mqttAccountSessionManager) kickRecoveryRoot(id, epoch, gen string) {
	as.kickRecoveryRoots(id, epoch, gen)
}

// kickRecoveryRoots asks for prompt visits of several of one client's discarded generations'
// roots, admitted IN THE ORDER GIVEN under one hold of the kick set's lock: a caller that ranks
// them (the successor's acceptance puts the generation it just discarded first) keeps that rank
// at the cap, since no slot a worker frees between two admissions can go to a later one first.
// Never blocks; safe with no lock held and under an open record transaction (it issues no
// request).
func (as *mqttAccountSessionManager) kickRecoveryRoots(id, epoch string, gens ...string) {
	if as == nil || id == _EMPTY_ {
		return
	}
	rk := &as.recoveryKick
	rk.mu.Lock()
	if rk.keys == nil {
		rk.keys = make(map[mqttRecoveryKickKey]*mqttRecoveryKickState)
	}
	held := false
	for _, gen := range gens {
		if gen == _EMPTY_ {
			continue
		}
		k := mqttRecoveryKickKey{id: id, epoch: epoch, gen: gen}
		if _, queued := rk.keys[k]; queued {
			held = true
			continue
		}
		// THE CAP COUNTS EVERY HELD ROOT, the one the worker is visiting included: its slot is
		// reserved while it is out of the queue, so a kick landing meanwhile cannot take it and
		// a requeue always finds it.
		if len(rk.keys) >= mqttRecoveryKickCap {
			// FULL: the periodic pass owns it, as it owns everything this worker leaves. Counted
			// for the worker's summary; nothing is logged here, on the caller's path.
			if rk.capDropped == 0 {
				rk.capFirst = k
			}
			rk.capDropped++
			continue
		}
		rk.keys[k] = &mqttRecoveryKickState{}
		rk.queue = append(rk.queue, k)
		held = true
		// A sleeping worker learns of a root due now. A key already queued keeps its not-before.
		select {
		case rk.wakeLocked() <- struct{}{}:
		default:
		}
	}
	if !held {
		rk.mu.Unlock()
		return
	}
	// A key already queued is not queued twice, but a worker that a test parked is started
	// again: the set outlives the worker that served it.
	start := !rk.running
	rk.running = true
	rk.mu.Unlock()
	if !start {
		return
	}
	s := as.server()
	if s == nil {
		rk.mu.Lock()
		rk.running = false
		rk.mu.Unlock()
		return
	}
	s.startGoRoutine(func() {
		defer s.grWG.Done()
		as.runRecoveryKick(s)
	})
}

// wakeLocked returns the wake channel, making it.
//
// Lock held on entry.
func (rk *mqttRecoveryKick) wakeLocked() chan struct{} {
	if rk.wake == nil {
		rk.wake = make(chan struct{}, 1)
	}
	return rk.wake
}

// nextDueLocked returns the position of the first queued root that is due at now, or -1 and how
// long until the earliest is.
//
// Lock held on entry.
func (rk *mqttRecoveryKick) nextDueLocked(now time.Time) (int, time.Duration) {
	var wait time.Duration = -1
	for i, k := range rk.queue {
		st := rk.keys[k]
		if st == nil || !st.notBefore.After(now) {
			return i, 0
		}
		if d := st.notBefore.Sub(now); wait < 0 || d < wait {
			wait = d
		}
	}
	return -1, wait
}

// runRecoveryKick serves the queued roots until the set is empty, the server stops, or a test parks
// it.
func (as *mqttAccountSessionManager) runRecoveryKick(s *Server) {
	rk := &as.recoveryKick
	stop := func() bool {
		select {
		case <-s.quitCh:
			return true
		default:
			return false
		}
	}
	for {
		as.reportCapDrops(s, stop)
		rk.mu.Lock()
		if len(rk.queue) == 0 || stop() {
			if stop() {
				rk.queue, rk.keys = nil, nil
				rk.capDropped, rk.capFirst = 0, mqttRecoveryKickKey{}
			}
			rk.running = false
			rk.mu.Unlock()
			return
		}
		i, wait := rk.nextDueLocked(time.Now())
		if i < 0 {
			// NOTHING IS DUE: sleep until the earliest is, a new root arrives, or shutdown.
			wake := rk.wakeLocked()
			rk.mu.Unlock()
			t := time.NewTimer(wait)
			select {
			case <-wake:
			case <-t.C:
			case <-s.quitCh:
			}
			t.Stop()
			continue
		}
		k := rk.queue[i]
		rk.queue = append(rk.queue[:i:i], rk.queue[i+1:]...)
		rk.mu.Unlock()

		if h := mqttTestRecoveryKickHookV.Load(); h != nil && !(*h)(k.id, k.gen) {
			rk.mu.Lock()
			rk.requeueLocked(k, true)
			rk.running = false
			rk.mu.Unlock()
			return
		}

		concluded, refused := false, false
		lastNote, goneWhy := _EMPTY_, _EMPTY_
		for n := 0; n < mqttRecoveryKickQuantum && !concluded && !refused && !stop(); n++ {
			rk.mu.Lock()
			st := rk.keys[k]
			if st == nil || st.visits >= mqttRecoveryKickMaxVisits {
				rk.mu.Unlock()
				break
			}
			st.visits++
			rk.mu.Unlock()
			out, note := as.visitKickedRoot(s, k, stop)
			switch out {
			case mqttRecoveryVisitCharged:
				lastNote = note
			case mqttRecoveryVisitGone:
				goneWhy = note
			}
			if h := mqttTestRecoveryKickOutcomeV.Load(); h != nil {
				(*h)(k.id, k.gen, out)
			}
			switch out {
			case mqttRecoveryVisitGone:
				concluded = true
			case mqttRecoveryVisitRefused:
				// NOT CHARGED: the visit its client's foreground refused gives its charge back.
				rk.mu.Lock()
				st.visits--
				rk.mu.Unlock()
				refused = true
			}
		}

		rk.mu.Lock()
		st := rk.keys[k]
		exhausted := 0
		switch {
		case st == nil:
		case concluded || st.visits >= mqttRecoveryKickMaxVisits:
			// THE KEY'S DELETION IS THE ONCE LATCH: a later kick of this root is a new kick.
			// A turn that ends while the server stops was cut, not exhausted, so it reports
			// nothing.
			if !concluded && !stop() {
				exhausted = st.visits
			}
			delete(rk.keys, k)
		case refused:
			st.backoff = min(max(2*st.backoff, mqttRecoveryKickBackoffMin.Get()), mqttRecoveryKickBackoffMax.Get())
			st.notBefore = time.Now().Add(st.backoff)
			rk.requeueLocked(k, false)
		default:
			st.backoff, st.notBefore = 0, time.Time{}
			rk.requeueLocked(k, false)
		}
		rk.mu.Unlock()
		if h := mqttTestRecoveryKickTurnEndV.Load(); h != nil {
			(*h)(k.id, k.gen)
		}
		if concluded && goneWhy != _EMPTY_ {
			s.Debugf("MQTT recovery kick of generation %q of client %q (epoch %q) ended: %s", k.gen, k.id, k.epoch, goneWhy)
		}
		// Checked at delivery, not at the bookkeeping above: the cutoff is this check, the last
		// before the line. A shutdown begun before it, in the drain before quitCh closes too,
		// suppresses the line, where a rollout's teardown would read as a stalled retirement; one
		// that begins while the logger is writing it does not.
		if exhausted > 0 && !s.isShuttingDown() {
			s.Warnf("MQTT recovery kick of generation %q of client %q (epoch %q) used its %d charged "+
				"visits without observing Gone (last visit: %s); the periodic recovery pass owns what "+
				"remains", k.gen, k.id, k.epoch, exhausted, lastNote)
		}
	}
}

// reportCapDrops writes the summary of the kicks the set dropped while full, at most once per
// mqttRecoveryKickCapReportEvery. A summary not yet due stays pending, its count and first key
// intact, for a later turn or a later worker run; a stopping server reports nothing. A worker that
// sees the stop clears them with the set; drops pending when no worker runs stay on the stopped
// manager, never reported, and go with it: its quit channel never reopens.
//
// No lock held on entry.
func (as *mqttAccountSessionManager) reportCapDrops(s *Server, stop func() bool) {
	rk := &as.recoveryKick
	rk.mu.Lock()
	if stop() {
		rk.capDropped, rk.capFirst = 0, mqttRecoveryKickKey{}
		rk.mu.Unlock()
		return
	}
	now := time.Now()
	if rk.capDropped == 0 || (!rk.capReported.IsZero() && now.Sub(rk.capReported) < mqttRecoveryKickCapReportEvery.Get()) {
		rk.mu.Unlock()
		return
	}
	n, first := rk.capDropped, rk.capFirst
	rk.capDropped, rk.capFirst, rk.capReported = 0, mqttRecoveryKickKey{}, now
	rk.mu.Unlock()
	s.Debugf("MQTT recovery kick: %d kicks dropped while the set was full (cap %d) since the last "+
		"report, the first of generation %q of client %q (epoch %q); the periodic recovery pass "+
		"owns them", n, mqttRecoveryKickCap, first.gen, first.id, first.epoch)
}

// requeueLocked puts back a root this worker took, in front or behind, into the slot it kept: a
// held root stays in the key set, which is what the cap counts, so no kick taken while it was out
// can have displaced it, and a refused root with visits left is never dropped.
//
// Lock held on entry.
func (rk *mqttRecoveryKick) requeueLocked(k mqttRecoveryKickKey, front bool) {
	if front {
		rk.queue = append([]mqttRecoveryKickKey{k}, rk.queue...)
	} else {
		rk.queue = append(rk.queue, k)
	}
}

// visitKickedRoot performs one visit of a kicked root, reloaded fresh, and reports its outcome:
// gone — concluded, or never this worker's to visit (no closure, no reachable root) —,
// refused by its client's foreground, or charged. The note says what a charged attempt met, for the
// exhaustion warning, or why a visit ended Gone, which the worker writes at Debug once the key is
// gone from the set: a line written here would hold a slot the cap counts.
func (as *mqttAccountSessionManager) visitKickedRoot(s *Server, k mqttRecoveryKickKey, stop func() bool) (mqttRecoveryVisitOutcome, string) {
	if h := mqttTestRecoveryKickVisitV.Load(); h != nil {
		if out := (*h)(k.id, k.gen); out != mqttRecoveryVisitCharged {
			return out, _EMPTY_
		}
		return mqttRecoveryVisitCharged, "test visit"
	}
	gone := func(why string) (mqttRecoveryVisitOutcome, string) { return mqttRecoveryVisitGone, why }
	closed, _, st := as.jsa.loadGenClosure(k.id, k.epoch, k.gen)
	switch {
	case st == mqttOutboundAbsent:
		return gone("closure absent")
	case st != mqttOutboundValid:
		// Unreadable: spends a visit, the pass owns the rest.
		return mqttRecoveryVisitCharged, fmt.Sprintf("closure unreadable (%v)", st)
	}
	root, rootSeq, err := as.jsa.loadRecoveryRoot(closed.RootShard, closed.RootOrd)
	if err != nil {
		return mqttRecoveryVisitCharged, fmt.Sprintf("root %d/%d unreadable: %v", closed.RootShard, closed.RootOrd, err)
	}
	switch {
	case root == nil:
		// Retired: the normal end of a kick whose last visit concluded the root.
		return gone(fmt.Sprintf("root %d/%d absent", closed.RootShard, closed.RootOrd))
	case root.ID != k.id || root.Epoch != k.epoch || root.Gen != k.gen:
		return gone(fmt.Sprintf("root %d/%d names client %q epoch %q generation %q",
			closed.RootShard, closed.RootOrd, root.ID, root.Epoch, root.Gen))
	}
	b := newMqttRecoveryBudget()
	b.awaitDeleteSlot = true
	if as.visitRecoveryRoot(s, root, rootSeq, b, stop) {
		return mqttRecoveryVisitRefused, _EMPTY_
	}
	return mqttRecoveryVisitCharged, fmt.Sprintf("visited root %d/%d", closed.RootShard, closed.RootOrd)
}
