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
	"sync"
	"time"
)

// The PUBCOMP completion worker (issue #107, the PUBCOMP arm).
//
// # Why PUBCOMP needs an owner of its own
//
// The client's PUBCOMP is recorded on the exchange and the slot in one batch. When that batch
// cannot be CONFIRMED, the canonical PUBREL's JetStream ack is WITHHELD: acknowledging it would
// remove, from interest-retained $MQTT_out, the one record that lets a retry, a redelivery or a
// restart finish the exchange — and a recovery that then found "ready slot, no record" would have
// to call the exchange finished on nothing but an absence.
//
// So something must keep trying, and it cannot live on the pending entry: the entry is the
// identifier's terminal reservation, released nonce-keyed by cleanup and by nothing that could
// carry an ack. AckWait still re-offers the unacked PUBREL meanwhile, and the delivery callback
// WITHHOLDS it while that reservation stands (answeredByPubComp): the client has answered this
// exchange, so it is neither re-sent nor acknowledged there. The worker's record is its own, and
// its acks leave only through it.
//
// # One owner for every unsettled cleanup of an ordinary exchange
//
// The same worker, with an empty ack set, owns every terminal cleanup of a RECORDED ordinary
// completion that did not settle inline — the drain's, the handler's, recovery's — so none of
// them depends on a structure a delivered entry can displace (the cleanup-ownership property;
// consults 23-24).
//
// # What it does not do
//
// It never consumes a delivered entry's acknowledgement debt and never frees its capacity: a
// PUBREL whose write entered before the PUBCOMP was processed is a real transmission the client
// owes a PUBCOMP for, and that PUBCOMP (or the connection's teardown) settles the debt. It writes no durable state: process loss takes it with the
// in-memory reservation it guards, and the durable truth — the slot, the exchange, the unacked
// record — carries on without it. It does not settle a holder that has died: retrying cannot
// drain a token nobody will clear.

// mqttPubCompKey names one exchange's completion: its identifier and its nonce.
type mqttPubCompKey struct {
	pi    uint16
	nonce string
}

// mqttPubCompOwed is one unsettled completion.
//
// MAP MEMBERSHIP AND CLEANUP OWNERSHIP ARE DIFFERENT FACTS. The record is in pubCompOwed while it
// may still gather withheld acks; once its worker has recorded the completion it DETACHES — takes
// the acks, leaves the map — and goes on owning the cleanup privately until it settles. A later
// withheld PUBCOMP then starts a new record; pointer identity keeps the two apart, and neither
// revokes the other's obligation.
type mqttPubCompOwed struct {
	ref  mqttInflightSlotRef
	acks []string
}

// enrolPubCompOwed hands an unsettled completion to its worker: ack is the withheld JetStream
// acknowledgement to send once the completion is recorded, or empty for a cleanup whose
// completion is already recorded.
//
// JOINS a record already gathering acks for this exchange rather than starting another worker.
// Reserves the identifier with the terminal placeholder, installed
// only when nothing reserves the identifier (never over a delivered entry, which reserves it
// itself, or over a successor).
//
// Session lock NOT held on entry.
func (sess *mqttSession) enrolPubCompOwed(c *client, ref mqttInflightSlotRef, ack string) {
	if !ref.slotOK() || ref.name.subject == _EMPTY_ || ref.name.pi == 0 {
		return
	}
	key := mqttPubCompKey{pi: ref.name.pi, nonce: ref.nonce}
	sess.mu.Lock()
	if ref.name.gen != sess.gen {
		sess.mu.Unlock()
		return
	}
	if sess.pendingPubRel[ref.name.pi] == nil {
		sess.installTerminalReservationLocked(ref)
	}
	if rec := sess.pubCompOwed[key]; rec != nil {
		if ack != _EMPTY_ {
			rec.acks = append(rec.acks, ack)
		}
		sess.mu.Unlock()
		sess.notePubCompEnrolled(ref.name.pi, false)
		return
	}
	rec := &mqttPubCompOwed{ref: ref}
	if ack != _EMPTY_ {
		rec.acks = []string{ack}
	}
	if sess.pubCompOwed == nil {
		sess.pubCompOwed = make(map[mqttPubCompKey]*mqttPubCompOwed, 1)
	}
	sess.pubCompOwed[key] = rec
	sess.mu.Unlock()
	sess.notePubCompEnrolled(ref.name.pi, true)
	sess.schedulePubCompOwed(c, rec)
}

// ownTerminalCleanup is the one route an unsettled terminal cleanup of a RECORDED ordinary
// completion takes to an owner: the completion worker, with no ack to carry.
//
// Session lock NOT held on entry.
func (sess *mqttSession) ownTerminalCleanup(c *client, ref mqttInflightSlotRef) {
	sess.enrolPubCompOwed(c, ref, _EMPTY_)
}

// schedulePubCompOwed arms the worker's next attempt: unlimited attempts at a capped delay,
// shutdown-gated exactly as the other session-owned continuations are.
//
// GATE REFUSED: the worker retires its own record and leaves its acks UNSENT. What continues it
// depends on what it owned. An unconfirmed completion's canonical PUBREL is still unacked — it
// redelivers after the resume if the batch did not land, and if it did land the terminal slot is
// there for recovery to finalize. A recorded cleanup's continuation is the terminal slot, which
// recovery finalizes; its record may already be acknowledged or deleted.
//
// Session lock NOT held on entry.
func (sess *mqttSession) schedulePubCompOwed(c *client, rec *mqttPubCompOwed) {
	srv := sess.serverFor(c)
	if srv == nil || !srv.admitWillWorker() {
		sess.retirePubCompOwed(rec)
		return
	}
	time.AfterFunc(mqttActionReconcileDelay, func() {
		defer srv.willWorkerWG.Done()
		sess.attemptPubCompOwed(c, rec)
	})
}

// attemptPubCompOwed is one attempt of the worker.
//
// Session lock NOT held on entry.
func (sess *mqttSession) attemptPubCompOwed(c *client, rec *mqttPubCompOwed) {
	ref := rec.ref
	sess.mu.Lock()
	retiredGeneration := ref.name.gen != sess.gen
	member := sess.pubCompOwed[mqttPubCompKey{pi: ref.name.pi, nonce: ref.nonce}] == rec
	sess.mu.Unlock()
	if as := sess.asm; as != nil {
		as.mu.RLock()
		hook := as.testPubCompAttempt
		as.mu.RUnlock()
		if hook != nil {
			hook(rec, member)
		}
	}
	if retiredGeneration {
		// A proven generation discard: the old generation's records are teardown material. Send
		// nothing, free only this worker's placeholder, and retire — teardown never edits the
		// record, so the worker removes itself.
		sess.retirePubCompOwed(rec)
		sess.releaseTerminalReservation(ref)
		return
	}
	res, delegated := sess.settlePubComp(ref)
	if !res.recorded {
		sess.schedulePubCompOwed(c, rec)
		return
	}
	// RECORDED: detach, then send what was carried. The acks leave the record in the SAME
	// critical section that removes it from the map, so an install either joins before (and is
	// sent here) or finds nothing and starts a new record (sent by that record's worker). No ack
	// is ever carried by a record nobody runs.
	acks := sess.detachPubCompOwed(rec)
	sess.notePubCompDetached(ref.name.pi)
	for _, subj := range acks {
		sess.sendPubCompAck(subj, true)
	}
	switch res.outcome {
	case mqttTerminalDone:
		sess.releaseTerminalReservation(ref)
	case mqttTerminalRetainedReoffer:
		// The retained slot outlives this cleanup: the capacity goes, the identifier's EXCLUSION
		// is handed on together with the slot's cleanup owner, which holds the obligation until
		// the slot is gone (retained_terminal_cleanup.go). A blanket release here would leave a
		// retained slot unexcluded.
		sess.releaseRetainedTerminalReservation(c, ref)
	case mqttTerminalHeldByAction:
		if delegated {
			// THIS process's live action holds exactly the observed token, so its drain carries
			// the cleanup (startActionDrain -> the paired drain completion) and its hold reserves
			// the identifier.
			sess.releaseTerminalReservation(ref)
			return
		}
		// A holder this broker cannot see finish: the placeholder stays and the worker keeps
		// looking until the token clears.
		sess.schedulePubCompOwed(c, rec)
	default:
		sess.schedulePubCompOwed(c, rec)
	}
}

// detachPubCompOwed removes rec from the map — only rec, by pointer — and returns the acks it
// carried, in ONE critical section.
//
// Takes the session lock itself.
func (sess *mqttSession) detachPubCompOwed(rec *mqttPubCompOwed) []string {
	key := mqttPubCompKey{pi: rec.ref.name.pi, nonce: rec.ref.nonce}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if sess.pubCompOwed[key] != rec {
		return nil
	}
	acks := rec.acks
	rec.acks = nil
	delete(sess.pubCompOwed, key)
	return acks
}

// retirePubCompOwed removes rec from the map, by pointer, sending nothing.
//
// Takes the session lock itself.
func (sess *mqttSession) retirePubCompOwed(rec *mqttPubCompOwed) {
	key := mqttPubCompKey{pi: rec.ref.name.pi, nonce: rec.ref.nonce}
	sess.mu.Lock()
	if sess.pubCompOwed[key] == rec {
		delete(sess.pubCompOwed, key)
	}
	sess.mu.Unlock()
}

// answerLocalActionLocked is the delegation of an answered exchange's terminal cleanup to this
// process's live action, and it reports whether that delegation is sound: the live
// action must hold exactly the token finalize observed (localActionHoldingLocked).
// The action that holds EXACTLY the observed token is marked answered BEFORE the caller releases
// the terminal reservation, so no gap opens in which an acquired-but-unbound redelivery finds
// neither the reservation nor the mark and writes a PUBREL the client has already answered. Only
// that action: a successor holding the identifier under another token (a later exchange, after a
// takeover reused the session) still owes its PUBREL and is never marked.
//
// sess.mu must be held.
func (sess *mqttSession) answerLocalActionLocked(pi uint16, token string) bool {
	act := sess.localActionHoldingLocked(pi, token)
	if act != nil {
		act.pubCompAnswered = true
	}
	return act != nil
}

// answerLocalAction is answerLocalActionLocked taking the session lock itself.
func (sess *mqttSession) answerLocalAction(pi uint16, token string) bool {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return sess.answerLocalActionLocked(pi, token)
}

// takeActionTurn waits until no one else is settling act's register, takes the turn and returns the
// function that ends it, which may be called more than once.
//
// THE DRAIN OF A PUBREL AND THE PUBCOMP THAT ANSWERS IT TAKE TURNS (issue #322). Both rewrite the
// register, the PUBCOMP usually arrives while the drain is still clearing the token, and the one that
// loses re-reads everything: for the PUBCOMP that was a contention wait on the subscriber's read loop at
// every delivery. The turn ORDERS the two in this process and decides nothing. Each write keeps its
// exact-sequence CAS, which alone arbitrates against a peer, so a caller without a turn is only slower.
//
// A holder waits for JetStream replies, the contention wait and, in a PUBCOMP's own terminal cleanup,
// the PUBREL index lock. It never waits for a background admission, an announcement, a lease or another
// turn: the read loop may be waiting for it, inside an announcement of its own.
//
// Session lock NOT held on entry.
func (sess *mqttSession) takeActionTurn(act *mqttSendAction) (end func()) {
	mine := make(chan struct{})
	sess.mu.Lock()
	for act.turn != nil {
		theirs := act.turn
		sess.mu.Unlock()
		if h := sess.testActionTurnWait.Load(); h != nil {
			(*h)(act)
		}
		<-theirs
		sess.mu.Lock()
	}
	act.turn = mine
	sess.mu.Unlock()
	return sync.OnceFunc(func() {
		sess.mu.Lock()
		act.turn = nil
		sess.mu.Unlock()
		close(mine)
	})
}

// takePubCompTurn takes the turn of this process's live PUBREL action on the exchange that a PUBCOMP
// completes. Without one there is nothing to wait for. An action whose drain has not started holds no
// turn, so a PUBCOMP never waits for a PUBREL write, which may be blocked on the client that sent it.
//
// Session lock NOT held on entry.
func (sess *mqttSession) takePubCompTurn(ref mqttInflightSlotRef) (end func()) {
	sess.mu.Lock()
	act := sess.localActionOnExchangeLocked(ref)
	sess.mu.Unlock()
	if act == nil {
		return func() {}
	}
	return sess.takeActionTurn(act)
}

// settlePubComp is a PUBCOMP's durable step in its action's turn: the completion, and, when a live
// action of this process holds the register, the delegation of the cleanup to that action's drain
// (answerLocalAction), which delegated reports. One turn covers both. A drain that ended between them
// would leave the cleanup to the completion worker, which holds the identifier's reservation for its
// delay.
//
// Session lock NOT held on entry.
func (sess *mqttSession) settlePubComp(ref mqttInflightSlotRef) (res mqttPubCompResult, delegated bool) {
	defer sess.takePubCompTurn(ref)()
	res = sess.mqttTerminalizeOnPubComp(ref)
	if res.recorded && res.outcome == mqttTerminalHeldByAction {
		if h := sess.testPubCompDelegating.Load(); h != nil {
			(*h)()
		}
		delegated = sess.answerLocalAction(ref.name.pi, res.heldToken)
	}
	return res, delegated
}

// registeredActionLocked reports whether act — this exact holder object, not merely one carrying
// its token — is the identifier's registered, undrained PUBREL action. A value copy of a holder
// shares its token and none of its lifecycle, so only pointer identity says the lifecycle being
// judged is the one the registry and every drain act on.
//
// Session lock held on entry.
func (sess *mqttSession) registeredActionLocked(pi uint16, act *mqttSendAction) bool {
	if act == nil {
		return false
	}
	h := sess.sendsInFlight[pi]
	return h != nil && h.action == act && !act.drained
}

// localActionHoldingLocked is the one reader of "which of this process's live actions holds
// exactly this token": the live, undrained action holding the non-empty token, or nil. It is NOT
// "is this identifier reserved" — that stays sendReservedLocked's, and it is too weak here: an
// exclusion alone, or an older action whose successor holds the durable token, reserves the
// identifier while proving nothing about which drain will clear the token. A delegation of
// terminal cleanup to a local drain is sound only when that drain's action holds the very token
// finalize observed.
//
// sess.mu must be held.
func (sess *mqttSession) localActionHoldingLocked(pi uint16, token string) *mqttSendAction {
	if token == _EMPTY_ {
		return nil
	}
	if h := sess.sendsInFlight[pi]; h != nil && h.action != nil && !h.action.drained && h.action.token == token {
		return h.action
	}
	return nil
}

// localActionOnExchangeLocked returns this process's live, undrained PUBREL action on exactly ref's
// exchange (the register subject and the nonce), or nil. It says whose turn a PUBCOMP takes, never who
// holds the durable token (localActionHoldingLocked) or whether the identifier is reserved.
//
// sess.mu must be held.
func (sess *mqttSession) localActionOnExchangeLocked(ref mqttInflightSlotRef) *mqttSendAction {
	if h := sess.sendsInFlight[ref.name.pi]; h != nil && h.action != nil && !h.action.drained &&
		h.action.slot.nonce == ref.nonce && h.action.slot.name.subject == ref.name.subject {
		return h.action
	}
	return nil
}

// sendPubCompAck sends one JetStream acknowledgement of a canonical PUBREL on the PUBCOMP path,
// through the observer seam.
func (sess *mqttSession) sendPubCompAck(subject string, byWorker bool) {
	if subject == _EMPTY_ {
		return
	}
	if as := sess.asm; as != nil {
		as.mu.RLock()
		hook := as.testPubCompAck
		as.mu.RUnlock()
		if hook != nil {
			hook(subject, byWorker)
		}
	}
	_, _ = sess.submitSourceAck(subject, false, nil)
}

func (sess *mqttSession) notePubCompEnrolled(pi uint16, created bool) {
	if as := sess.asm; as != nil {
		as.mu.RLock()
		hook := as.testPubCompEnrolled
		as.mu.RUnlock()
		if hook != nil {
			hook(pi, created)
		}
	}
}

func (sess *mqttSession) notePubCompDetached(pi uint16) {
	if as := sess.asm; as != nil {
		as.mu.RLock()
		hook := as.testPubCompDetached
		as.mu.RUnlock()
		if hook != nil {
			hook(pi)
		}
	}
}
