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

// The QoS 1 fast path (docs/ARCHITECTURE.md, "The QoS 1 fast path"): an ordinary, source-backed
// QoS 1 delivery keeps its packet identifier and in-flight state in memory, with no register,
// exchange or action, and is checkpointed per generation (qos1_checkpoint.go).

package mqtt

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
	"weak"
)

// mqttFastAlloc is one fast allocation's attempt state, shared by every copy of its entry and by
// every send section opened under it, so a fact the frame writer records under c.wmu is seen by
// the PUBACK handler and the checkpoint snapshot under sess.mu without either lock taking the
// other.
type mqttFastAlloc struct {
	// bound: a frame was consumed for this allocation on THIS binding. Sticky for the
	// allocation's life on the binding: a later refused or failed attempt never clears it.
	bound atomic.Bool
	// boundOn is the binding the frame was consumed on: a PUBACK is eligible only on it, so a frame
	// an earlier binding consumed never makes a later binding's PUBACK eligible.
	boundOn atomic.Pointer[mqttConnBinding]
	// prev: a predecessor binding may have transmitted it (a restored allocation). It only makes
	// the next frame a DUP; it never makes a PUBACK on this binding eligible.
	prev bool
	// licences numbers the send sections opened under the allocation, so each section's frame
	// is consumed at most once and no two sections share an execution key.
	licences uint64
	// denied: delivery of this restored allocation was denied before any frame of it went out on
	// this binding. It is never sent again here; it keeps its identifier, its Receive Maximum unit
	// and its checkpoint entry until its source acknowledgement is confirmed (a denied settlement).
	// Written and read under sess.mu.
	denied bool
	// refusedHere: a resend of this restored allocation was refused by this binding's negotiated
	// Maximum Packet Size. It keeps its identifier, unit and checkpoint entry (the client may hold
	// an earlier frame), but later deliveries of its durable no longer wait behind it here; the next
	// binding's restored allocation starts without it. Written and read under sess.mu.
	refusedHere bool
	// ckDseq is the consumer delivery sequence of the offer whose frame was first consumed for the
	// allocation (the checkpoint entry's R), set once by the frame writer BEFORE bound is published, so
	// a snapshot that sees the allocation attempted sees it too; a restored allocation starts with the
	// accepted entry's.
	ckDseq atomic.Uint64
	// The restored allocation's REDELIVERY HINT (qos1_restore.go, takeRestoredHintsLocked), written
	// and read under sess.mu. hintArmed is the one eligibility bit; hintExcluded only forbids arming
	// (its source is gone: its charge must stay out of every replay set); hintReply, when set, is the
	// subject to NAK instead of the one rebuilt from ckDseq.
	hintArmed    bool
	hintExcluded bool
	hintReply    string
}

// checkpointDseq is the delivery sequence the allocation's checkpoint entry records (its R).
func (a *mqttFastAlloc) checkpointDseq() uint64 {
	return a.ckDseq.Load()
}

// restoreCheckpointDseq gives a restored allocation the accepted entry's R before any frame of it.
func (a *mqttFastAlloc) restoreCheckpointDseq(dseq uint64) {
	a.ckDseq.Store(dseq)
}

// consumedHere reports whether a frame of this allocation was consumed on THIS binding: the only
// fact that makes a PUBACK on the binding eligible. It reads the shared allocation, never the entry.
func (a *mqttFastAlloc) consumedHere() bool {
	return a.bound.Load()
}

// consumedOn reports whether a frame of this allocation was consumed on binding b: the PUBACK
// eligibility test, decided on arrival on that binding.
func (a *mqttFastAlloc) consumedOn(b *mqttConnBinding) bool {
	return b != nil && a.bound.Load() && a.boundOn.Load() == b
}

// attempted reports whether any binding may have received a frame of this allocation: the DUP
// flag of its next frame.
func (a *mqttFastAlloc) attempted() bool {
	return a != nil && (a.prev || a.bound.Load())
}

// mqttFastLicence authorizes one fast-path frame, the way an acquired action authorizes a
// durable one: minted only by beginSendLocked for a Fast entry, under sess.mu, for exactly one
// allocation, one section and one connection binding. It is never persisted.
type mqttFastLicence struct {
	gen, nonce string
	pi         uint16
	seq        uint64
	binding    *mqttConnBinding
	alloc      *mqttFastAlloc
	// dseq is the consumer delivery sequence of the offer this licence sends (0 when its reply does
	// not name the allocation's source): the frame that consumes the licence records it as ckDseq.
	dseq uint64
}

// key is the licence's execution key in the section's consume-once cell.
func (l *mqttFastLicence) key() mqttActionKey {
	return mqttActionKey{gen: l.gen, nonce: l.nonce, acq: l.seq}
}

// enterWriteFast admits a fast frame to its section: the section's own licence, not closed, not
// answered, executing on this connection.
func (o *mqttPublishOutput) enterWriteFast(l *mqttFastLicence, c *client) bool {
	if o == nil || l == nil || c == nil || o.fast != l || o.action != nil || o.closed.Load() || o.answered.Load() {
		return false
	}
	return o.exec != nil && o.exec.conn == c && l.pi == o.pi && l.gen == o.gen
}

// writeFastFrame writes one fast-path frame under its licence: the same binding, holder and
// consume-once checks as an action's frame, in the same order under c.wmu, and the same torn-frame
// seal. Consuming the cell is the allocation's bound attempt, recorded before the first byte.
func (c *client) writeFastFrame(r mqttFrameRequest) (mqttOutputResult, error) {
	l := r.Fast
	if r.Action != nil {
		return mqttOutputPrevented, fmt.Errorf("a frame was offered with both an action and a fast licence")
	}
	if r.Binding == nil || l.binding != r.Binding {
		return mqttOutputPrevented, fmt.Errorf("fast licence %q/%d was offered with a binding it was not minted for", l.nonce, l.seq)
	}
	if c.outBind == nil || r.Binding != c.outBind {
		return mqttOutputPrevented, fmt.Errorf("fast licence %q/%d was offered with a binding that is not this "+
			"connection's output identity", l.nonce, l.seq)
	}
	if h := mqttTestWriterPreLockHookV.Load(); h != nil {
		(*h)(c)
	}
	c.wmu.Lock()
	if !r.Binding.mayWrite() || c.nc == nil {
		c.wmu.Unlock()
		return mqttOutputPrevented, nil
	}
	po, _ := r.Holder.(*mqttPublishOutput)
	var cell *mqttExecCell
	if po.enterWriteFast(l, c) {
		cell = po.execCell()
	}
	if cell == nil || cell.conn != c {
		c.wmu.Unlock()
		return mqttOutputPrevented, fmt.Errorf("fast licence %q/%d is not held for this execution", l.nonce, l.seq)
	}
	if !cell.consume(l.key()) {
		c.wmu.Unlock()
		return mqttOutputPrevented, fmt.Errorf("fast licence %q/%d has already executed", l.nonce, l.seq)
	}
	l.alloc.ckDseq.CompareAndSwap(0, l.dseq) // before bound: a snapshot seeing the attempt sees its R
	l.alloc.boundOn.Store(l.binding)
	l.alloc.bound.Store(true)
	if h := mqttTestFastBoundHook.Get(); h != nil {
		h(l.alloc)
	}
	if c.mqtt != nil && c.mqtt.sess != nil {
		// The checkpoint's consumed-frame revision: an atomic, so the writer under c.wmu never
		// takes the session lock.
		c.mqtt.sess.fastRev.Add(1)
	}
	return c.writeConsumedFrameLocked(r, cell)
}

// fastLicenceAllowedLocked reports whether a fast licence may be minted for connection cc now: the
// connection is the session's, and its checkpoint writer admits (closed at once when the writer
// stops for a displaced tenure, and while the checkpoint does not cover earlier sends).
//
// Session lock held on entry.
func (sess *mqttSession) fastLicenceAllowedLocked(cc *client) bool {
	return cc != nil && sess.c == cc && !sess.fastCkFencedLocked() && sess.fastCkAdmitsLocked(0)
}

// fastCkFencedLocked reports that no fast licence may be issued: the resume's restore has not read
// the accepted checkpoint yet. The recovery set fences nothing globally: every snapshot carries
// its entries, its sources are withheld, and later first deliveries of their durables wait behind
// them (withholdForFastRecoveryLocked).
//
// Session lock held on entry.
func (sess *mqttSession) fastCkFencedLocked() bool {
	return sess.fastRestorePending
}

// mqttFastRouteEligible reports whether a fresh delivery takes the fast path: its wire QoS is 1,
// its subscription is not a group's, it is not a drained claim, and its durable is an ordinary
// source durable. Everything else keeps the durable path (QoS 2, shared, retained, drains).
func mqttFastRouteEligible(qos byte, shared, drainClaimed bool, jsDur string) bool {
	return qos == 1 && !shared && !drainClaimed && jsDur != _EMPTY_ && !mqttDurIsSlotOnlyClass(jsDur)
}

// abandonFastAllocation releases a fresh fast allocation whose first attempt never started: no
// frame was consumed, so it is proven unsent and nothing durable stands for it.
//
// Session lock NOT held on entry.
func (sess *mqttSession) abandonFastAllocation(pi uint16, nonce string) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if ack := sess.pendingPublish[pi]; ack != nil && ack.kind == mqttPendingFast && ack.regNonce == nonce &&
		!ack.fast.attempted() && ack.sendNonce == _EMPTY_ {
		sess.untrackPublishEntry(pi, mqttUntrackUnanswered)
	}
}

// sendFastPublish is the send section of a fast-path delivery: a fast licence in place of an
// acquisition, no admission, no intent record. It reports whether a frame was consumed for the
// allocation on this binding.
//
// Session lock NOT held on entry.
//
// nonce is the allocation identity of a FRESH allocation this offer made (empty for an entry that
// already stood): only that allocation is ever withdrawn back to a withheld offer here.
func (sess *mqttSession) sendFastPublish(pc, cc *client, sub *subscription, pi uint16, qos byte, sseq uint64,
	reply string, retainAsPub bool, subID int, originalTopic, msg, props []byte, life *mqttDeliveryLifecycle, nonce string) bool {
	sec := sess.openPublishSection(pc, cc, sub, pi, qos, sseq, reply, retainAsPub, subID, originalTopic, msg, props, life)
	if sec == nil {
		// NO LICENCE for a fresh allocation (admission closed after it was tracked: a checkpoint
		// left uncovered by another callback): it is proven unsent, so it goes back to being a
		// withheld offer, re-offered when a snapshot lands and keeping its place in the source's
		// order; left mapped it would wait for AckWait while a later offer went first.
		sess.mu.Lock()
		var owed string
		if ack := sess.pendingPublish[pi]; ack != nil && ack.kind == mqttPendingFast && ack.sseq == sseq &&
			ack.jsDur == sub.mqtt.jsDur && ack.regNonce == nonce && !ack.fast.attempted() && ack.sendNonce == _EMPTY_ {
			sess.untrackPublishEntry(pi, mqttUntrackUnanswered)
			if sess.recordFastWithheldLocked(sub.mqtt.jsDur, sseq, reply, mqttOriginOf(sub, cc)) == mqttWithheldNAKOwed {
				owed = reply // the session was abandoned meanwhile (session_abandon.go)
			}
		}
		sess.mu.Unlock()
		sess.publishLateNAKs(owed)
		return false
	}
	defer sec.end()
	if life.over() || sec.tok.out == nil || sec.tok.out.fast == nil {
		return false
	}
	if h := mqttTestFastSectionOpenHook.Get(); h != nil {
		h(sess, pi)
	}
	sess.transmitFast(sec)
	if h := mqttTestFastSectionWrittenHook.Get(); h != nil {
		h(sess, pi)
	}
	return sec.tok.out.fast.alloc.bound.Load()
}

// mqttTestFastBoundHook sees a fast frame's allocation immediately after its attempt is published
// (bound), under c.wmu, before the frame is written. Nil in production.
var mqttTestFastBoundHook = new(mqttKnob[func(a *mqttFastAlloc)])

// mqttTestFastSectionOpenHook sees a fast send section open, its licence minted and no frame consumed
// yet, with no lock held. Nil in production.
var mqttTestFastSectionOpenHook = new(mqttKnob[func(sess *mqttSession, pi uint16)])

// mqttTestFastSectionWrittenHook sees a fast send section after its frame was written, before the
// section ends, with no lock held. Nil in production.
var mqttTestFastSectionWrittenHook = new(mqttKnob[func(sess *mqttSession, pi uint16)])

// transmitFast frames and writes an opened fast section's PUBLISH through the authorized writer
// under its licence; the section's end records whether it may have been written.
//
// Session lock NOT held on entry.
func (sess *mqttSession) transmitFast(sec *mqttPublishSection) {
	cc, pi := sec.cc, sec.pi
	prep, admitted := sec.pc.mqttPreparePublishMsgTo(cc, pi, sec.qos, sec.tok.dup, sec.retainAsPub, sec.subID, sec.topic, sec.msg, sec.props)
	if !admitted {
		// NO FRAME CAN CARRY IT to this receiver. Proven unsent only if no binding ever had a frame
		// of it; otherwise it stays possibly attempted and is held, as a durable one would be.
		if !sec.tok.dup {
			sess.dropUnsentFastAllocation(pi, sec.reply)
		} else {
			sess.mu.Lock()
			sec.tok.out.fast.alloc.refusedHere = true
			sess.wakeRecoveryRepliesLocked() // later first deliveries waiting behind it may go
			sess.mu.Unlock()
		}
		return
	}
	prep.bindSection(sec.tok)
	sec.wrote = sec.pc.mqttEnqueuePreparedPublishMsgTo(cc, sec.sub, prep)
}

// standingFastResendLocked reports whether source (dur, sseq) maps to a resident fast allocation a
// binding may already have received a frame of (attempted): an offer of it is that allocation's
// redelivery, never a first delivery.
//
// Session lock held on entry.
func (sess *mqttSession) standingFastResendLocked(dur string, sseq uint64) bool {
	if dur == _EMPTY_ || sseq == 0 {
		return false
	}
	pi, _ := sess.cpending.lookup(dur, sseq)
	if pi == 0 {
		return false
	}
	ack := sess.pendingPublish[pi]
	return ack != nil && ack.kind == mqttPendingFast && ack.fast.attempted()
}

// dropUnsentFastAllocation removes a fast allocation no binding ever had a frame of, and settles
// its source, which will never be delivered to this receiver at any framing.
//
// Session lock NOT held on entry.
func (sess *mqttSession) dropUnsentFastAllocation(pi uint16, reply string) {
	sess.mu.Lock()
	ack := sess.pendingPublish[pi]
	if ack == nil || ack.kind != mqttPendingFast || ack.fast.attempted() {
		sess.mu.Unlock()
		return
	}
	sess.untrackPublishEntry(pi, mqttUntrackUnanswered)
	sess.mu.Unlock()
	_, _ = sess.submitSourceAck(reply, false, nil)
}

// mqttFastSettlement is a fast allocation whose PUBACK arrived and whose source confirmation has not
// returned. It is live-only: never checkpointed (a crash re-offers the source, a QoS 1 duplicate).
// Its identifier stays held by nonce until the confirmation for THIS record returns.
type mqttFastSettlement struct {
	pi    uint16
	nonce string
	reply string
	key   mqttDeferredKey
	// denied: the settlement of a restored allocation whose delivery was denied before it was sent
	// here. Its entry stays resident (holding the identifier, the unit and the checkpoint entry)
	// instead of a terminal hold, and leaves with the confirmation.
	denied bool
	// reservationHeld: a quarantine's reservation holds the identifier, not this settlement.
	reservationHeld bool
}

// beginDeniedFastSettlementLocked records the settlement of restored allocation ack at pi, denied
// before any frame of it went out on this binding: the entry stays resident and is never sent again
// here, and the source acknowledgement is confirmed (and retried) by the settlement driver; the
// confirmation, the consumer's ack floor or its proven deletion ends both.
//
// Session lock held on entry.
func (sess *mqttSession) beginDeniedFastSettlementLocked(pi uint16, ack *mqttPending, reply string) *mqttFastSettlement {
	ack.fast.denied = true
	rec := &mqttFastSettlement{pi: pi, nonce: ack.regNonce, reply: reply,
		key: mqttDeferredKey{jsDur: ack.jsDur, sseq: ack.sseq}, denied: true}
	if sess.fastSettling == nil {
		sess.fastSettling = make(map[mqttDeferredKey]*mqttFastSettlement)
	}
	sess.fastSettling[rec.key] = rec
	return rec
}

// beginFastSettlementLocked turns an acknowledged fast allocation, already removed from
// pendingPublish, into its settlement: the record keyed by its source, and the identifier held by
// its nonce, in the same section that removed it, so no re-offer or allocation can take either.
//
// Session lock held on entry.
func (sess *mqttSession) beginFastSettlementLocked(pi uint16, removed *mqttPending) *mqttFastSettlement {
	rec := &mqttFastSettlement{pi: pi, nonce: removed.regNonce, reply: removed.jsAckSubject,
		key: mqttDeferredKey{jsDur: removed.jsDur, sseq: removed.sseq}}
	if sess.fastSettling == nil {
		sess.fastSettling = make(map[mqttDeferredKey]*mqttFastSettlement)
	}
	sess.fastSettling[rec.key] = rec
	sess.holdTerminalCleanupLocked(pi, rec.nonce)
	return rec
}

// confirmFastSettlement submits rec's source acknowledgement with confirmation. The submission and
// its return both act only while rec is still the record for its source (pointer identity), so a
// completion that outlived its record changes nothing. Confirmed releases this record's identifier
// hold; anything else leaves record and hold for the settlement driver.
//
// Session lock NOT held on entry.
func (sess *mqttSession) confirmFastSettlement(rec *mqttFastSettlement) {
	owner := func() bool { return sess.fastSettling[rec.key] == rec }
	r, err := sess.submitSourceAck(sess.fastSettlementReply(rec), true, owner)
	sess.mu.Lock()
	if sess.fastSettling[rec.key] != rec {
		sess.mu.Unlock()
		return
	}
	if err != nil || r != mqttSourceAckConfirmed {
		sess.mu.Unlock()
		sess.kickFastSettlementRetry()
		return
	}
	sess.mu.Unlock()
	sess.endConfirmedFastSettlement(rec)
}

// endConfirmedFastSettlement ends a settlement whose source is settled (its confirmation returned
// Confirmed, its consumer's ack floor passed it, or the consumer is proven deleted): the record goes
// and its identifier hold is released. No drain record names a fast delivery, so nothing else owns
// the identifier.
//
// Session lock NOT held on entry.
func (sess *mqttSession) endConfirmedFastSettlement(rec *mqttFastSettlement) {
	sess.mu.Lock()
	if sess.fastSettling[rec.key] != rec {
		sess.mu.Unlock()
		return
	}
	delete(sess.fastSettling, rec.key)
	// The confirmation discharges a recovery set record for this exact source FIRST, in the
	// section that ends the settlement (qos1_restore.go): releasing the identifier below wakes
	// installation, which must not find the source unsettled and unowned and install it again.
	sess.fastRecoveryProveSourceLocked(rec.key.jsDur, rec.key.sseq, rec.pi, rec.nonce)
	if rec.denied {
		// The denied entry itself held the identifier: it leaves now, never sent here.
		if cur := sess.pendingPublish[rec.pi]; cur != nil && cur.kind == mqttPendingFast && cur.regNonce == rec.nonce &&
			cur.fast.denied && !cur.fast.consumedHere() && cur.sendNonce == _EMPTY_ {
			sess.untrackPublishEntry(rec.pi, mqttUntrackUnanswered)
			sess.markFastCheckpointDirtyLocked()
		}
	} else if !rec.reservationHeld {
		sess.releaseTerminalCleanupHoldLocked(rec.pi, rec.nonce)
	}
	sess.mu.Unlock()
	sess.wakeSourceRetirements() // the settlement may have been the last hold on its consumer
	sess.wakeFastHeldDrains()
}

// kickFastSettlementRetry starts the session's settlement driver unless it runs: a confirmation
// that did not return Confirmed is retried with capped backoff while the session is resident in the
// generation, independent of any re-offer of the source.
func (sess *mqttSession) kickFastSettlementRetry() {
	sess.mu.Lock()
	gen := sess.gen
	if sess.fastSettleRetrying == gen {
		sess.mu.Unlock()
		return
	}
	sess.fastSettleRetrying = gen
	sess.mu.Unlock()
	go sess.runFastSettlementRetry(gen)
}

func (sess *mqttSession) runFastSettlementRetry(gen string) {
	backoff := mqttActionReconcileDelay
	for {
		var quit chan struct{}
		if srv := sess.serverFor(nil); srv != nil {
			quit = srv.quitCh
		}
		select {
		case <-time.After(backoff):
		case <-quit:
			sess.mu.Lock()
			if sess.fastSettleRetrying == gen {
				sess.fastSettleRetrying = _EMPTY_
			}
			sess.mu.Unlock()
			return
		}
		if backoff *= 2; backoff > mqttTenureSettleBackoffMax {
			backoff = mqttTenureSettleBackoffMax
		}
		resident := sess.servesGeneration(gen)
		sess.mu.Lock()
		if !resident || sess.gen != gen || len(sess.fastSettling) == 0 {
			// Ending under the lock that checked emptiness: a failure recorded after this sees the
			// driver stopped and starts a new one.
			if sess.fastSettleRetrying == gen {
				sess.fastSettleRetrying = _EMPTY_
			}
			sess.mu.Unlock()
			return
		}
		recs := make([]*mqttFastSettlement, 0, len(sess.fastSettling))
		for _, rec := range sess.fastSettling {
			recs = append(recs, rec)
		}
		sess.mu.Unlock()
		for _, rec := range recs {
			sess.retryFastSettlement(rec)
		}
	}
}

// retryFastSettlement is one driver attempt for rec: the confirmation again, and when its consumer
// is PROVEN deleted (an authoritative not-found, never a timeout), the end of rec, whose PUBACK the
// client already sent.
func (sess *mqttSession) retryFastSettlement(rec *mqttFastSettlement) {
	owner := func() bool { return sess.fastSettling[rec.key] == rec }
	r, err := sess.submitSourceAck(sess.fastSettlementReply(rec), true, owner)
	settled := err == nil && r == mqttSourceAckConfirmed
	if !settled {
		// The source may be settled without this confirmation: its consumer's ack floor passed it,
		// or the consumer is PROVEN deleted (an authoritative not-found, never a timeout).
		ci, lerr := sess.jsa.lookupConsumer(mqttInflightSourceStream(rec.key.jsDur), rec.key.jsDur)
		settled = (lerr != nil && !isErrorOtherThan(lerr, JSConsumerNotFoundErr)) ||
			(lerr == nil && ci != nil && ci.AckFloor.Stream >= rec.key.sseq)
	}
	sess.mu.Lock()
	if sess.fastSettling[rec.key] != rec || !settled {
		sess.mu.Unlock()
		return
	}
	sess.mu.Unlock()
	sess.endConfirmedFastSettlement(rec)
}

// processFastAckLocked handles a PUBACK or PUBREC for an identifier a fast allocation or a Fast Hold
// occupies. Eligibility is decided here, on arrival: a PUBACK counts only if a frame of the
// allocation was consumed on this binding at this moment; a PUBREC is never an answer to a QoS 1
// PUBLISH.
//
// Session lock held on entry; released on return.
func (sess *mqttSession) processFastAckLocked(c *client, pi uint16, ack *mqttPending, isPubRec bool) {
	if isPubRec {
		sess.mu.Unlock()
		return
	}
	var binding *mqttConnBinding
	if c != nil {
		binding = c.outBind
	}
	if ack.fastHold && !ack.fast.consumedOn(binding) {
		// A HOLD FOR A FRAME THIS BINDING NEVER CONSUMED (a restored allocation a predecessor may have
		// sent, held by a consumer teardown): no PUBACK here can be its, so none releases it; the
		// generation's discard does.
		sess.mu.Unlock()
		return
	}
	if ack.fastHold {
		sess.untrackPublishEntry(pi, mqttUntrackAnswered)
		naks := sess.deferredNaksLocked()
		sess.mu.Unlock()
		for _, subj := range naks {
			sess.jsa.sendMsg(subj, AckNak)
		}
		if ack.holdSrc != _EMPTY_ {
			sess.wakeSourceRetirements() // the hold may have been the last on its consumer
			sess.wakeFastHeldDrains()
		}
		return
	}
	if !ack.fast.consumedOn(binding) {
		sess.mu.Unlock()
		return
	}
	if ack.sendNonce != _EMPTY_ {
		// The frame is still being written: the answer is parked and settled at the section's end.
		sess.answerOpenPublishLocked(pi)
		sess.condemnSendLocked(pi, mqttSendSettleAckComplete)
		sess.mu.Unlock()
		return
	}
	removed := sess.untrackPublishEntry(pi, mqttUntrackAnswered)
	rec := sess.beginFastSettlementLocked(pi, removed)
	naks := sess.deferredNaksLocked()
	sess.mu.Unlock()
	for _, subj := range naks {
		sess.jsa.sendMsg(subj, AckNak)
	}
	sess.confirmFastSettlementOffTheReadLoop(c, rec)
}

// mqttFastConfirmWindowSize bounds the source confirmations a server keeps outstanding for PUBACKs
// its read loops handed off (the pipelined confirmation measured in issue #244).
const mqttFastConfirmWindowSize = 64

// mqttFastConfirmWindow is a server's bounded set of outstanding fast-path confirmations.
type mqttFastConfirmWindow struct {
	once  sync.Once
	slots chan struct{}
}

// acquire takes a slot, waiting while the window is full, for at most limit: no read loop waits
// longer than one inline confirmation would have, however many other connections fill the window.
// It gives up (false) at the limit or once abort fires, the waiter's connection transport having
// closed, so no closed connection waits out other confirmations (a shutdown closes every socket
// and then waits for the read loops).
func (w *mqttFastConfirmWindow) acquire(abort <-chan struct{}, limit time.Duration) bool {
	w.once.Do(func() { w.slots = make(chan struct{}, mqttFastConfirmWindowSize) })
	select {
	case w.slots <- struct{}{}:
		return true
	default:
	}
	t := time.NewTimer(limit)
	defer t.Stop()
	select {
	case w.slots <- struct{}{}:
		return true
	case <-abort:
		return false
	case <-t.C:
		return false
	}
}

func (w *mqttFastConfirmWindow) release() { <-w.slots }

// confirmFastSettlementOffTheReadLoop confirms rec's source acknowledgement without holding up the
// read loop that took its PUBACK: the settlement record already holds the identifier and owns the
// source (beginFastSettlementLocked), so nothing about the client's exchange waits on the answer.
// The read loop waits only for a slot in the server's window, which bounds the confirmations in
// flight; each one ends exactly as an inline one would (confirmFastSettlement: confirmed, or left
// to the settlement driver). A read loop whose connection closes while it waits, or that waits as
// long as one inline confirmation could have taken, hands the settlement to the driver instead.
// The window bounds these hand-offs only: the driver's own retries run outside it.
//
// Session lock NOT held on entry.
func (sess *mqttSession) confirmFastSettlementOffTheReadLoop(c *client, rec *mqttFastSettlement) {
	srv := sess.serverFor(c)
	if srv == nil {
		sess.confirmFastSettlement(rec)
		return
	}
	w := &srv.mqtt.fastConfirms
	var abort <-chan struct{}
	if c != nil && c.mqtt != nil {
		abort = c.mqtt.abortLatch()
	}
	if !w.acquire(abort, sess.jsa.timeout) {
		sess.kickFastSettlementRetry()
		return
	}
	srv.startGoRoutine(func() {
		defer srv.grWG.Done()
		defer w.release()
		sess.confirmFastSettlement(rec)
	})
}

// purgeFastEntryLocked is a consumer teardown's purge of one fast allocation: a delivery a surviving
// teardown keeps stays as it is; otherwise a proven-unsent one is dropped, an open section is
// condemned so its end removes it, and a possibly-attempted one is removed under I1 (a Fast Hold
// stays if a frame was consumed on this binding). Nothing durable to exclude.
//
// Session lock held on entry.
func (sess *mqttSession) purgeFastEntryLocked(pi uint16, sseq uint64, ack *mqttPending, surviving bool, retained map[uint64]struct{}) {
	switch {
	case surviving && !sess.provenUnsentReleasableLocked(ack):
		retained[sseq] = struct{}{}
	case surviving:
		delete(sess.pendingPublish, pi)
	case ack.sendNonce != _EMPTY_:
		sess.condemnSendLocked(pi, mqttSendSettlePurgeTeardown)
	case sess.provenUnsentReleasableLocked(ack):
		delete(sess.pendingPublish, pi)
	case ack.fast.prev && !ack.fast.consumedHere():
		sess.settleUnsentRestoredLocked(pi, ack, mqttSendSettlePurgeTeardown, _EMPTY_)
	default:
		sess.untrackPublishEntry(pi, mqttUntrackUnanswered)
	}
}

// fastSourceHeldLocked reports whether anything of the fast path still needs durable's consumer:
// a fast allocation of its source, a Fast Hold standing for one, or a settlement still owing its
// confirmation. A source retirement withholds the delete while it does (outbound_source_retire.go).
// In memory only: a restart drops Fast Holds (their checkpoint entry names no source).
//
// Session lock held on entry.
func (sess *mqttSession) fastSourceHeldLocked(durable string) bool {
	return sess.fastHeldDurableLocked(durable) // one definition, the recovery set's records included
}

// fastSettlementReply is rec's current reply: a re-offer of its source refreshes it under sess.mu.
func (sess *mqttSession) fastSettlementReply(rec *mqttFastSettlement) string {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return rec.reply
}

// earlierWithheldLocked reports whether an offer of durable dur earlier than sseq is still withheld:
// a later one admitted first would overtake it once it is re-offered.
//
// Session lock held on entry.
func (sess *mqttSession) earlierWithheldLocked(dur string, sseq uint64) bool {
	// Each wait is bounded by the durable's own AckWait: after it JetStream re-offers a sequence that
	// is still pending anyway, so one whose re-offer never comes (an expired or removed message)
	// holds the durable back for no longer.
	horizon := time.Now().Add(-sess.ackWaitForDurableLocked(dur))
	for k := range sess.deferredFast {
		if k.jsDur != dur || k.sseq >= sseq {
			continue
		}
		if _, withheld := sess.deferred[k]; !withheld {
			delete(sess.deferredFast, k) // its marker went another way
			continue
		}
		if at, ok := sess.deferredAt[k]; ok && at.Before(horizon) {
			continue
		}
		return true
	}
	// A NAKed one whose re-offer is still on its way counts too: its marker is gone, and the
	// offer overtaking it would break the source's order.
	for k, at := range sess.deferredNaked {
		if k.jsDur != dur {
			continue
		}
		if at.Before(horizon) {
			delete(sess.deferredNaked, k)
			continue
		}
		if k.sseq < sseq {
			return true
		}
	}
	return false
}

// ackWaitForDurableLocked is the AckWait durable was created with: a consumer keeps the value it
// was created under across a configuration change, so the broker's current option is only the
// fallback for a durable the session no longer names.
//
// Session lock held on entry.
func (sess *mqttSession) ackWaitForDurableLocked(durable string) time.Duration {
	for _, cc := range sess.cons {
		if cc != nil && cc.Durable == durable && cc.AckWait > 0 {
			return cc.AckWait
		}
	}
	if aw := sess.drainAckWaitLocked(durable); aw > 0 {
		return aw
	}
	return sess.ackWaitLocked()
}

// spendNakedMarkerLocked ends source k's NAKed-offer marker when its re-offer arrived and will never
// be delivered on this binding (denied, or acknowledged on any path: recordAckedSourceLocked): the
// offers withheld behind it are re-offered now, not at AckWait, their NAKs sent off the lock and off
// the caller's path.
//
// Session lock held on entry.
func (sess *mqttSession) spendNakedMarkerLocked(dur string, sseq uint64) {
	k := mqttDeferredKey{jsDur: dur, sseq: sseq}
	if _, ok := sess.deferredNaked[k]; !ok {
		return
	}
	delete(sess.deferredNaked, k)
	if naks := sess.deferredNaksLocked(); len(naks) != 0 {
		go sess.sendDeferredNaks(naks)
	}
}

// sendDeferredNaks NAKs subjects deferredNaksLocked returned. Session lock NOT held.
func (sess *mqttSession) sendDeferredNaks(subjects []string) {
	for _, subj := range subjects {
		sess.jsa.sendMsg(subj, AckNak)
	}
}

// noteDeferredNakedLocked records that withheld source k was NAKed and its marker removed: until its
// re-offer reaches a callback, a later source of its durable waits behind it (earlierWithheldLocked).
//
// Session lock held on entry.
func (sess *mqttSession) noteDeferredNakedLocked(k mqttDeferredKey) {
	now := time.Now()
	if sess.deferredNaked == nil {
		sess.deferredNaked = make(map[mqttDeferredKey]time.Time)
	}
	// Entries past their durable's AckWait no longer order anything (earlierWithheldLocked): swept
	// here, so a re-offer that never comes (a removed message) leaves nothing behind.
	for old, at := range sess.deferredNaked {
		if at.Before(now.Add(-sess.ackWaitForDurableLocked(old.jsDur))) {
			delete(sess.deferredNaked, old)
		}
	}
	sess.deferredNaked[k] = now
}

// ackWaitLocked is the AckWait the session's consumers are created with.
//
// Session lock held on entry.
func (sess *mqttSession) ackWaitLocked() time.Duration {
	if srv := sess.serverFor(nil); srv != nil {
		if aw := srv.getOpts().MQTT.AckWait; aw > 0 {
			return aw
		}
	}
	return mqttDefaultAckWait
}

// mqttFastSourceState is a source durable's fast-path eligibility on one binding.
type mqttFastSourceState uint8

const (
	// mqttFastSourcePending: no verdict yet for this binding; fresh offers are withheld.
	mqttFastSourcePending mqttFastSourceState = iota
	// mqttFastSourceSafe: the stream imposes no consumer inactivity limit and the consumer's
	// effective threshold is zero.
	mqttFastSourceSafe
	// mqttFastSourceUnsafe: a limit was read; fresh offers are withheld, and the verdict is judged
	// again at an offer once mqttFastSourceRecheckAfter has passed.
	mqttFastSourceUnsafe
)

// mqttFastSourceRecheckAfter is how long an Unsafe verdict stands before an offer judges its
// durable again. The withheld offers come back at AckWait, so a lifted limit releases them within
// one AckWait of the next offer.
const mqttFastSourceRecheckAfter = time.Second

// mqttFastSourceVerdict is one durable's verdict, for the binding it was judged on.
type mqttFastSourceVerdict struct {
	binding weak.Pointer[client]
	state   mqttFastSourceState
	at      time.Time // when it landed
}

// fastSourceVerdictLocked is durable's fast-path eligibility on the session's current binding. A
// fast delivery writes no dependency, so nothing holds its consumer against a timer JetStream
// arms; this verdict proves it once per consumer per binding: the stream's limit and the
// consumer's EFFECTIVE threshold, as the server reports them. A missing verdict, one of another
// binding, or an Unsafe one older than mqttFastSourceRecheckAfter starts a judgment and reads as
// pending. Neither Pending nor Unsafe allocates: the offer is withheld, never given a register. A
// snapshot, not a fence: a limit imposed after a Safe verdict is the supported-configuration
// boundary's (docs/CONFORMANCE.md).
//
// Session lock held on entry.
func (sess *mqttSession) fastSourceVerdictLocked(durable string) mqttFastSourceState {
	if v := sess.fastSources[durable]; v != nil && sess.c != nil && v.binding == weak.Make(sess.c) {
		if v.state != mqttFastSourceUnsafe || time.Since(v.at) < mqttFastSourceRecheckAfter {
			return v.state
		}
	}
	if sess.c == nil || sess.jsa == nil {
		return mqttFastSourcePending
	}
	if sess.fastSources == nil {
		sess.fastSources = make(map[string]*mqttFastSourceVerdict)
	}
	v := &mqttFastSourceVerdict{binding: weak.Make(sess.c)}
	sess.fastSources[durable] = v
	go sess.judgeFastSource(durable, v)
	return mqttFastSourcePending
}

// judgeFastSource reads durable's stream and consumer and records the verdict v stands for, if v is
// still the durable's verdict. A Safe verdict NAKs the durable's withheld offers, so they are
// re-offered at once; an Unsafe one leaves them to AckWait, whose re-offer judges again; an unread
// one is dropped, to be judged again at the next offer, and the withheld offers wait for AckWait.
//
// Session lock NOT held on entry.
func (sess *mqttSession) judgeFastSource(durable string, v *mqttFastSourceVerdict) {
	stream := mqttInflightSourceStream(durable)
	si, serr := sess.jsa.lookupStream(stream)
	ci, cerr := sess.jsa.lookupConsumer(stream, durable)
	state := mqttFastSourcePending
	switch {
	case cerr != nil || ci == nil || ci.Config == nil:
	case mqttJudgeConsumerInactivity(stream, si, serr, ci.Config) != nil:
		if serr == nil && si != nil {
			state = mqttFastSourceUnsafe
		}
	default:
		state = mqttFastSourceSafe
	}
	sess.mu.Lock()
	if sess.fastSources[durable] != v {
		sess.mu.Unlock()
		return
	}
	if state == mqttFastSourcePending {
		delete(sess.fastSources, durable)
		sess.mu.Unlock()
		return
	}
	v.state, v.at = state, time.Now()
	// This durable's withheld offers go forward now, unless the verdict is Unsafe or another
	// blocker of fresh fast admission still stands on it: its release does the wake then
	// (releaseFastWithheld).
	var naks []string
	if sess.fastWithheldReleasableLocked(durable) {
		naks = sess.takeFastWithheldLocked(durable)
	}
	sess.mu.Unlock()
	for _, subj := range naks {
		sess.jsa.sendMsg(subj, AckNak)
	}
}

// settleUnsentRestoredLocked is the ONE disposition of a restored allocation a predecessor binding
// may have sent and this binding never sent, when a teardown or a denial ends its delivery here,
// whether it decides at once or at the end of the section it parked on. The client may hold the
// predecessor's frame, so the identifier is never freed by it:
//
//   - a consumer teardown (purge) makes it its own Fast Hold (the same identifier and nonce, now a
//     hold: one checkpoint entry at the identifier), kept until the client's PUBACK on a binding
//     that consumed its frame, or the binding's discard;
//   - a denial makes it a denied settlement: the entry stays, never sent here, until its source
//     acknowledgement (on reply, or else its latest offer's) is confirmed (the caller confirms the
//     returned record).
//
// It reports false (nothing done) for any other allocation.
//
// Session lock held on entry.
func (sess *mqttSession) settleUnsentRestoredLocked(pi uint16, ack *mqttPending, why mqttSendSettleKind, reply string) (*mqttFastSettlement, bool) {
	if ack == nil || ack.kind != mqttPendingFast || !ack.fast.prev || ack.fast.consumedHere() {
		return nil, false
	}
	switch why {
	case mqttSendSettlePurgeTeardown:
		// Its consumer is being destroyed, so nothing re-offers it; the hold keeps the identifier
		// and the consumer (fastSourceHeldLocked), as a durable exchange's hold would.
		sess.setPendingLocked(mqttPendingPublishMap, pi, mqttExpectExactly(ack), mqttNewFastHold(ack))
		sess.cpending.deleteIf(ack.jsDur, ack.sseq, pi)
		sess.markFastCheckpointDirtyLocked()
		return nil, true
	case mqttSendSettleDenyRelease:
		if reply == _EMPTY_ {
			reply = ack.jsAckSubject // its latest offer's
		}
		return sess.beginDeniedFastSettlementLocked(pi, ack, reply), true
	}
	return nil, false
}

// beginDemotedFastSettlementLocked records the settlement of a fast delivery whose open section a
// quarantine demoted to a reservation and whose PUBACK the client sent meanwhile: the record confirms
// the source like any settlement; the identifier stays with the quarantine's reservation (no terminal
// hold is taken, and the confirmation releases none).
//
// Session lock held on entry.
func (sess *mqttSession) beginDemotedFastSettlementLocked(pi uint16, ack *mqttPending) *mqttFastSettlement {
	rec := &mqttFastSettlement{pi: pi, nonce: ack.regNonce, reply: ack.jsAckSubject,
		key: mqttDeferredKey{jsDur: ack.jsDur, sseq: ack.sseq}, reservationHeld: true}
	if sess.fastSettling == nil {
		sess.fastSettling = make(map[mqttDeferredKey]*mqttFastSettlement)
	}
	sess.fastSettling[rec.key] = rec
	return rec
}
