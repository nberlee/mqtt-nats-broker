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

// Restoring the QoS 1 checkpoint on resume: one restored object per source obligation, one rule
// whether the predecessor was this process or another broker (docs/ARCHITECTURE.md, "The QoS 1
// fast path").

package mqtt

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"time"
)

// mqttNewRestoredFastAllocation is a checkpointed allocation a predecessor binding may have
// transmitted: its next frame is a DUP under its original identifier, it is never released on
// expiry, and it has no reply until its source is offered again.
func mqttNewRestoredFastAllocation(jsDur string, sseq uint64, nonce, gen string) *mqttPending {
	e := mqttNewFastAllocation(jsDur, sseq, _EMPTY_, nonce, gen, mqttOfferOrigin{})
	e.fast.prev = true
	return e
}

// restoreFastCheckpoint installs the checkpoint this resume accepted, after register recovery and
// before any source interest: the old binding's fast allocations and Fast Holds are discarded (its
// PUBACKs can only arrive on the old socket, which sess.c != c refuses), then every open entry whose
// identifier and source no durable custody holds becomes a restored allocation. Hold entries are
// dropped: they only absorbed a PUBACK on the binding that is gone. Live settlements stay: their
// PUBACK is known and their source still owed a confirmation.
//
// Session lock NOT held on entry.
func (sess *mqttSession) restoreFastCheckpoint(c *client) error {
	ent, ok := c.outboundEntitlement()
	if !ok {
		return fmt.Errorf("restoring the QoS 1 checkpoint: the connection carries no entitlement")
	}
	ck, err := sess.jsa.loadQoS1Checkpoint(sess.idHash, ent.Gen)
	if h := mqttTestFastRestoreReadHook.Get(); h != nil && err == nil {
		err = h(sess)
	}
	if err != nil {
		return fmt.Errorf("restoring the QoS 1 checkpoint: %w", err)
	}
	if ck.Body.T != ent.Tenure || ck.Body.C {
		// Another tenure already accepted over this one: nothing here is this resume's to restore.
		return fmt.Errorf("restoring the QoS 1 checkpoint: it names tenure %q, this resume accepted %q", ck.Body.T, ent.Tenure)
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	sess.fastRestorePending = false // the writer may snapshot once this section installed the entries
	sess.kickFastWithheldReleaseLocked()
	accepted := ck.Body.E // the stored bytes, reserved below whatever this restore installs
	// THE OLD BINDING'S REPLIES, kept as hints only (takeRestoredHintsLocked): a same-process resume
	// knows the reply each of its fast allocations was last offered under, which a NAK honours as well
	// as the rebuilt one. Nothing else of the discarded entry is adopted.
	hints := map[mqttDeferredKey]string{}
	for _, ack := range sess.pendingPublish {
		if ack != nil && ack.kind == mqttPendingFast && ack.jsAckSubject != _EMPTY_ {
			hints[mqttDeferredKey{jsDur: ack.jsDur, sseq: ack.sseq}] = ack.jsAckSubject
		}
	}
	for pi, ack := range sess.pendingPublish {
		switch {
		case ack == nil || (ack.kind != mqttPendingFast && !ack.fastHold):
		case ack.sendNonce != _EMPTY_:
			// The old binding is still writing it: its section's end removes it outright, since no
			// PUBACK for that frame can reach this binding.
			sess.condemnSendLocked(pi, mqttSendSettleRecoveryDrop)
		default:
			if ack.jsDur != _EMPTY_ {
				sess.cpending.deleteIf(ack.jsDur, ack.sseq, pi) // another owner's mapping of the source stays
			}
			delete(sess.pendingPublish, pi)
		}
	}
	// THE RECOVERY SET takes every accepted open entry (qos1_recovery_set.go): a source proven settled
	// meanwhile is not taken, the old binding's still-open section at an entry's identifier is that
	// entry's own, and every entry nothing else holds is installed now (the rest when its blocker
	// goes; while the identifier inventory is incomplete, none).
	sess.fastRecoveryAcceptLocked(accepted)
	for k, subj := range hints {
		if rec := sess.recLocked(k.jsDur, k.sseq); rec != nil && rec.state == mqttRecBlocked {
			rec.hintReply = subj // copied onto the allocation at its install
		}
	}
	sess.maybeCompleteFastRecoveryLocked()
	// THE ACCEPTED CHECKPOINT'S BYTES stay reserved until this tenure's first snapshot lands: the
	// acceptance wrote them under this tenure, entries it then dropped (holds) included.
	if w := sess.fastCkWriterLocked(); w.base == 0 {
		w.landed = make(map[uint16]int, len(accepted))
		for _, e := range accepted {
			if n := mqttQoS1CheckpointEntryWorstCase(len(e.U)); n > w.landed[e.P] {
				w.landed[e.P] = n
			}
		}
	}
	// AND A DIFFERENCE IS OWED A SNAPSHOT: where the reconciled state differs from the accepted
	// checkpoint (a dropped hold, an entry not installed, a drain-only addition), the writer is dirty,
	// so its retrier lands a replacement and the accepted bytes are released by that landing, with
	// no send or PUBACK needed to trigger it.
	if !mqttQoS1CkEntriesEqual(accepted, sess.fastCkSnapshotLocked()) {
		sess.markFastCheckpointDirtyLocked()
	}
	return nil
}

// mqttQoS1CkEntriesEqual compares two entry sets by full identity, in the checkpoint's canonical
// identifier order.
func mqttQoS1CkEntriesEqual(a, b []mqttQoS1CheckpointEntry) bool {
	if len(a) != len(b) {
		return false
	}
	sa, sb := slices.Clone(a), slices.Clone(b)
	byPI := func(x, y mqttQoS1CheckpointEntry) int { return cmp.Compare(x.P, y.P) }
	slices.SortFunc(sa, byPI)
	slices.SortFunc(sb, byPI)
	return slices.Equal(sa, sb)
}

// startFastRestoreReleaseLocked starts the release observer for restored allocations nothing may
// offer again: their consumer's ack floor reaching the sequence, or the consumer's proven deletion,
// ends the source obligation, and frees the identifier ONLY while this binding never consumed a frame
// of it (a frame consumed here is released by its PUBACK or the session's end, whatever the floor).
//
// Session lock held on entry.
func (sess *mqttSession) startFastRestoreReleaseLocked(gen string) {
	if sess.fastRestoreObserving == gen {
		return
	}
	sess.fastRestoreObserving = gen
	go sess.runFastRestoreRelease(gen)
}

func (sess *mqttSession) runFastRestoreRelease(gen string) {
	wait := mqttActionReconcileDelay
	for {
		var quit chan struct{}
		if srv := sess.serverFor(nil); srv != nil {
			quit = srv.quitCh
		}
		select {
		case <-time.After(wait):
		case <-quit:
			sess.mu.Lock()
			if sess.fastRestoreObserving == gen {
				sess.fastRestoreObserving = _EMPTY_
			}
			sess.mu.Unlock()
			return
		}
		if wait *= 2; wait > mqttTenureSettleBackoffMax {
			wait = mqttTenureSettleBackoffMax
		}
		resident := sess.servesGeneration(gen)
		sess.mu.Lock()
		durs := map[string]struct{}{}
		if resident && sess.gen == gen {
			for _, ack := range sess.pendingPublish {
				if mqttRestoredUntransmitted(ack) {
					durs[ack.jsDur] = struct{}{}
				}
			}
			sess.recEach(func(rec *mqttRecEntry) {
				if rec.owed() || rec.state == mqttRecInstalled {
					durs[rec.e.U] = struct{}{} // an owed record ends on the same source proof
				}
			})
		}
		if len(durs) == 0 {
			if sess.fastRestoreObserving == gen {
				sess.fastRestoreObserving = _EMPTY_
			}
			sess.mu.Unlock()
			return
		}
		sess.mu.Unlock()
		for dur := range durs {
			sess.releaseRestoredBelowFloor(dur)
		}
	}
}

// mqttRestoredUntransmitted reports a restored allocation no frame was consumed for on this binding.
func mqttRestoredUntransmitted(ack *mqttPending) bool {
	return ack != nil && ack.kind == mqttPendingFast && ack.fast.prev && !ack.fast.consumedHere()
}

// releaseRestoredBelowFloor reads dur's consumer once and releases every restored allocation of it
// the read proves finished, re-checking each under sess.mu: still the same allocation, still never
// transmitted on this binding, and no section open on it (an open section's end decides instead).
// A failed read proves nothing.
func (sess *mqttSession) releaseRestoredBelowFloor(dur string) {
	ci, err := sess.jsa.lookupConsumer(mqttStreamName, dur)
	deleted := err != nil && !isErrorOtherThan(err, JSConsumerNotFoundErr)
	if err != nil && !deleted {
		return
	}
	var floor uint64
	if ci != nil {
		floor = ci.AckFloor.Stream
	}
	sess.settleRestoredBelowFloor(dur, floor, deleted)
}

// settleRestoredBelowFloor is releaseRestoredBelowFloor's decision on what one read of dur's consumer
// proved: its ack floor, or the consumer deleted.
//
// Session lock NOT held on entry.
func (sess *mqttSession) settleRestoredBelowFloor(dur string, floor uint64, deleted bool) {
	sess.mu.Lock()
	for pi, ack := range sess.pendingPublish {
		if !mqttRestoredUntransmitted(ack) || ack.jsDur != dur || ack.sendNonce != _EMPTY_ {
			continue
		}
		if !deleted && ack.sseq > floor {
			continue
		}
		sess.untrackPublishEntry(pi, mqttUntrackUnanswered)
	}
	// Every record of the same durable the read proves settled ends the same way (its identifier
	// stays with any other owner).
	var proven []uint64
	sess.recEach(func(rec *mqttRecEntry) {
		if rec.e.U == dur && rec.state != mqttRecProven && (deleted || rec.e.Q <= floor) {
			proven = append(proven, rec.e.Q)
		}
	})
	for _, q := range proven {
		sess.fastRecoveryProveSourceLocked(dur, q, 0, _EMPTY_)
	}
	// What the read proves settled stays settled after its allocations and records are gone: a
	// re-offer JetStream dispatched before the floor moved (queued in a callback) is declined, never
	// allocated afresh (sourceSettledHereLocked). Nothing else would remember that this binding found
	// such a source gone, and a delivery already let past it would be overtaken.
	if deleted {
		delete(sess.floorSettled, dur)
	} else if floor > sess.floorSettled[dur] {
		if sess.floorSettled == nil {
			sess.floorSettled = make(map[string]uint64)
		}
		sess.floorSettled[dur] = floor
	}
	// Nor does a settled source keep a place in its durable's order: no re-offer of it is awaited.
	sess.dropSettledOrderLocked(dur, floor, deleted)
	naks := sess.deferredNaksLocked() // what waited behind them, re-offered now
	sess.mu.Unlock()
	sess.sendDeferredNaks(naks)
	sess.wakeFastHeldDrains()
}

// dropSettledOrderLocked removes the ordering markers of dur's sources at or below floor (all of
// them when the consumer is deleted): a withheld order reply, a NAKed-offer marker and a withheld
// marker, so no later delivery waits on a re-offer the decline will take.
//
// Session lock held on entry.
func (sess *mqttSession) dropSettledOrderLocked(dur string, floor uint64, deleted bool) {
	settled := func(k mqttDeferredKey) bool { return k.jsDur == dur && (deleted || k.sseq <= floor) }
	if r := sess.fastRec; r != nil {
		maps.DeleteFunc(r.orderReplies, func(k mqttDeferredKey, _ string) bool { return settled(k) })
	}
	maps.DeleteFunc(sess.deferredNaked, func(k mqttDeferredKey, _ time.Time) bool { return settled(k) })
	for k := range sess.deferred {
		if settled(k) {
			sess.dropMarkerLocked(k)
		}
	}
}

// sourceSettledHereLocked reports a re-offer of a source this session settled: one it acknowledged,
// or one at or below the ack floor a restored release read on its durable.
//
// Session lock held on entry.
func (sess *mqttSession) sourceSettledHereLocked(dur string, sseq uint64) bool {
	return sess.ackedSources.has(dur, sseq) || sseq <= sess.floorSettled[dur]
}

// mqttTestFastFinalFlushHook sees a same-process resume's final flush begin. Nil in production.
var mqttTestFastFinalFlushHook = new(mqttKnob[func(sess *mqttSession)])

// flushFastCheckpointBeforeAccept is a same-process resume's handoff: the old tenure's writer writes
// a final snapshot before the CONNECT reads the checkpoint for its acceptance, so the allocations
// the old binding possibly sent are carried through the durable checkpoint like any successor's. A
// write that does not land leaves the last landed snapshot: the residual covers the difference.
//
// Session lock NOT held on entry.
func (sess *mqttSession) flushFastCheckpointBeforeAccept() {
	if h := mqttTestFastFinalFlushHook.Get(); h != nil {
		h(sess)
	}
	// QUIESCE FIRST, without the session lock: the rebind already refuses the old binding new
	// licences (sess.c moved), so only sections it entered can still consume a frame; their ends are
	// awaited, bounded by the write deadline, so the snapshot names what they consumed.
	deadline := time.Now().Add(mqttWriteDeadline.Get())
	for time.Now().Before(deadline) {
		sess.mu.Lock()
		entered := false
		for _, ack := range sess.pendingPublish {
			if ack != nil && ack.kind == mqttPendingFast && ack.sendNonce != _EMPTY_ {
				entered = true
				break
			}
		}
		sess.mu.Unlock()
		if !entered {
			break
		}
		time.Sleep(time.Millisecond)
	}
	sess.mu.Lock()
	ok := sess.boundEntOK && sess.fastCk != nil && !sess.fastCk.stopped
	sess.mu.Unlock()
	if ok {
		_ = sess.writeFastCheckpoint()
	}
}

// mqttTestFastRestoreReadHook, when it returns an error, fails a resume's checkpoint read as an
// unreadable store would. Nil in production.
var mqttTestFastRestoreReadHook = new(mqttKnob[func(sess *mqttSession) error])

// THE REDELIVERY HINT of a restored allocation (docs/ARCHITECTURE.md, "The QoS 1 fast path",
// Restore). A restored allocation's re-offer would otherwise come at AckWait, and the restore's
// ordering block holds every later offer of its durable behind it. Its accepted checkpoint entry
// records the consumer delivery sequence R its frame was first consumed under, and a NAK on the
// JetStream acknowledgement subject rebuilt from it (or on the same-process old binding's reply) asks
// for that re-offer now: the pinned server honours a NAK by stream sequence and delivery sequence
// alone, on the v1 layout it still subscribes. The hint is state of the allocation it belongs to,
// copied from its recovery record at install, never a separate table: hintArmed is the one
// eligibility bit, set at exactly two places (the install, and a restored re-offer refused because
// checkpoint admission closed), neither of which arms an allocation whose source this binding's read
// found gone (hintExcluded). ONE selector NAKs, under sess.mu, claiming what it selects: only once
// this binding's initial replay is ready (restoredHintsReady, reset at every bind), only while checkpoint
// admission is open, in source order, and within the replay allowance of exactly the allocations it
// selects, so an allocation it leaves out (denied, refused at this binding's packet size, its source
// gone) keeps its Receive Maximum charge counted. A hint grants nothing: the allocation stays
// untransmitted until its re-offer's frame is consumed, and AckWait stays the fallback (a lost NAK, a
// server that stops honouring the v1 layout).

// mqttRestoredSourceReply is the v1 JetStream acknowledgement subject of delivery dseq of source
// (dur, sseq), or empty when one of them is unknown.
func mqttRestoredSourceReply(dur string, sseq, dseq uint64) string {
	if dur == _EMPTY_ || sseq == 0 || dseq == 0 {
		return _EMPTY_
	}
	stream := mqttStreamName
	// The v1 layout: <prefix><stream>.<consumer>.<delivery count>.<sseq>.<dseq>.<ts>.<pending>.
	subj := jsAckPre + fmt.Sprintf("%s.%s.1.%d.%d.0.0", stream, dur, sseq, dseq)
	if !mqttSourceAckReplyBinds(subj, stream, dur, sseq) {
		return _EMPTY_
	}
	return subj
}

// mqttSourceDeliverySeq is the consumer delivery sequence of reply when it acknowledges exactly source
// (dur, sseq), else 0.
func mqttSourceDeliverySeq(reply, dur string, sseq uint64) uint64 {
	if !mqttSourceAckReplyBinds(reply, mqttStreamName, dur, sseq) {
		return 0
	}
	_, dseq, _, _, _ := ackReplyInfo(reply)
	return dseq
}

// mqttRestoredHintSubject is the subject an armed allocation's hint NAKs.
func mqttRestoredHintSubject(ack *mqttPending) string {
	if ack.fast.hintReply != _EMPTY_ {
		return ack.fast.hintReply
	}
	return mqttRestoredSourceReply(ack.jsDur, ack.sseq, ack.fast.checkpointDseq())
}

// armRestoredHintLocked arms ack's hint and indexes it for the selector.
//
// Session lock held on entry.
func (sess *mqttSession) armRestoredHintLocked(pi uint16, ack *mqttPending) {
	ack.fast.hintArmed = true
	if sess.fastHintPIs == nil {
		sess.fastHintPIs = make(map[uint16]*mqttFastAlloc)
	}
	sess.fastHintPIs[pi] = ack.fast
}

// mqttRestoredHint is one selector candidate.
type mqttRestoredHint struct {
	pi  uint16
	ack *mqttPending
}

// armedRestoredHintsLocked is every allocation whose hint may go now, in source order. An armed one
// denied here, refused at this binding's packet size or already sent here is disarmed; one with a
// section open stays armed for a later pass. The index only finds candidates: eligibility is the
// allocation's own state.
//
// Session lock held on entry.
func (sess *mqttSession) armedRestoredHintsLocked() []mqttRestoredHint {
	var out []mqttRestoredHint
	for pi, a := range sess.fastHintPIs {
		ack := sess.pendingPublish[pi]
		if ack == nil || ack.kind != mqttPendingFast || ack.fast != a || !a.hintArmed {
			delete(sess.fastHintPIs, pi) // the allocation left, or was disarmed or claimed
			continue
		}
		if !mqttRestoredUntransmitted(ack) || a.denied || a.refusedHere {
			a.hintArmed = false
			delete(sess.fastHintPIs, pi)
			continue
		}
		if ack.sendNonce != _EMPTY_ {
			continue
		}
		out = append(out, mqttRestoredHint{pi: pi, ack: ack})
	}
	mqttSortRestoredHints(out)
	return out
}

// mqttSortRestoredHints orders hint candidates by source.
func mqttSortRestoredHints(hs []mqttRestoredHint) {
	slices.SortFunc(hs, func(x, y mqttRestoredHint) int {
		if c := cmp.Compare(x.ack.sseq, y.ack.sseq); c != 0 {
			return c
		}
		return cmp.Compare(x.ack.jsDur, y.ack.jsDur)
	})
}

// claimRestoredHintLocked claims a selected hint and returns the subject its NAK goes to: a fast
// allocation's is disarmed, another entry's replay hint is claimed on this binding
// (claimReplayHintLocked).
//
// Session lock held on entry.
func (sess *mqttSession) claimRestoredHintLocked(pi uint16, ack *mqttPending) string {
	if ack.kind != mqttPendingFast {
		return sess.claimReplayHintLocked(ack)
	}
	ack.fast.hintArmed = false
	delete(sess.fastHintPIs, pi)
	subj := mqttRestoredHintSubject(ack)
	if h := mqttTestRestoredHintHook.Get(); h != nil && subj != _EMPTY_ && !h(sess, subj) {
		return _EMPTY_
	}
	return subj
}

// mqttTestRestoredHintHook sees every claimed redelivery hint's subject, under sess.mu, before it is
// NAKed; false suppresses the NAK (the claim stands). Nil in production.
var mqttTestRestoredHintHook = new(mqttKnob[func(sess *mqttSession, subj string) bool])

// restoredHintsOpenLocked reports whether the selector may take fast allocations' hints now: this
// binding's initial replay is ready and checkpoint admission is open (a re-offer meeting it closed
// would be refused). An entry's replay hint needs only the readiness.
//
// Session lock held on entry.
func (sess *mqttSession) restoredHintsOpenLocked() bool {
	return sess.restoredHintsReady && !sess.fastCkFencedLocked() && sess.fastCkAdmitsLocked(0)
}

// takeRestoredHintsLocked is THE selector, of both kinds of restored hint: the armed fast
// allocations (while checkpoint admission is open) and the entries whose replay hint is armed
// (replay_hint.go), in source order, claimed, within the replay allowance of exactly the
// selected set. The caller NAKs the returned subjects after releasing the session lock.
//
// While the window has resends of its own, the walk over both decides instead (resend_order.go), and this pass
// is the window's too.
//
// Session lock held on entry.
func (sess *mqttSession) takeRestoredHintsLocked() []string {
	if sess.resendsTogetherLocked() {
		sess.kickWindowLocked(sess.win) // it judges first whether any is left
		if sess.restoredHintsReady && sess.resendsTogetherLocked() {
			return sess.askForResendsLocked()
		}
	}
	if !sess.restoredHintsReady || (len(sess.fastHintPIs) == 0 && len(sess.replayHintPIs) == 0) {
		return nil
	}
	var cands []mqttRestoredHint
	if len(sess.fastHintPIs) != 0 && sess.restoredHintsOpenLocked() {
		cands = sess.armedRestoredHintsLocked()
	}
	if len(sess.replayHintPIs) != 0 {
		cands = append(cands, sess.replayHintCandidatesLocked()...)
		mqttSortRestoredHints(cands)
	}
	if len(cands) == 0 {
		return nil
	}
	replay := make(map[uint16]*mqttPending, len(cands))
	for _, h := range cands {
		replay[h.pi] = h.ack
	}
	n := min(len(cands), sess.replayAllowanceLocked(replay))
	out := make([]string, 0, n)
	for _, h := range cands[:n] {
		if subj := sess.claimRestoredHintLocked(h.pi, h.ack); subj != _EMPTY_ {
			out = append(out, subj)
		}
	}
	return out
}

// excludeRestoredHintLocked is THE EXCLUSION TRANSITION: this binding's source read found (dur, sseq)
// gone, so neither its record nor any allocation installed for it may ever be armed or sent here, and
// an armed one is disarmed, whatever state either had when the read was taken. Its identifier and
// charge stay. Its own place in its durable's order goes: no re-offer of it is awaited, so neither its
// withheld order reply nor a withheld or NAKed-offer marker may hold a later delivery
// (earlierWithheldLocked).
//
// Session lock held on entry.
func (sess *mqttSession) excludeRestoredHintLocked(dur string, sseq uint64) {
	k := mqttDeferredKey{jsDur: dur, sseq: sseq}
	if rec := sess.recLocked(dur, sseq); rec != nil {
		rec.hintExcluded = true
	}
	if r := sess.fastRec; r != nil {
		delete(r.orderReplies, k)
	}
	delete(sess.deferredNaked, k)
	sess.dropMarkerLocked(k)
	if pi, _ := sess.cpending.lookup(dur, sseq); pi != 0 {
		if ack := sess.pendingPublish[pi]; ack != nil && ack.jsDur == dur && ack.sseq == sseq {
			sess.endReplayHintLocked(pi, ack) // an armed replay hint ends too
		}
		if ack := sess.pendingPublish[pi]; ack != nil && ack.kind == mqttPendingFast && ack.jsDur == dur && ack.sseq == sseq {
			ack.fast.hintExcluded = true
			ack.fast.hintArmed = false
			delete(sess.fastHintPIs, pi)
		}
	}
}

// rearmRefusedRestoredHintLocked re-arms a restored allocation whose re-offer beginSendLocked refused
// only because checkpoint admission is closed, with that re-offer's own reply, so the landing that
// reopens admission NAKs it (fastCkLanded) instead of leaving it to AckWait.
//
// Session lock held on entry.
func (sess *mqttSession) rearmRefusedRestoredHintLocked(cc *client, pi uint16, ack *mqttPending) {
	if cc == nil || sess.c != cc || sess.fastCkFencedLocked() || sess.fastCkAdmitsLocked(0) {
		return // not the admission refusal
	}
	if !mqttRestoredUntransmitted(ack) || ack.fast.hintExcluded || ack.fast.denied || ack.fast.refusedHere {
		return
	}
	if mqttSourceDeliverySeq(ack.jsAckSubject, ack.jsDur, ack.sseq) == 0 {
		return
	}
	sess.armOfferedHintLocked(pi, ack, ack.jsAckSubject)
}

// armOfferedHintLocked arms ack's hint with reply, that of an offer of it that was not sent.
//
// Session lock held on entry.
func (sess *mqttSession) armOfferedHintLocked(pi uint16, ack *mqttPending, reply string) {
	ack.fast.hintReply = reply
	sess.armRestoredHintLocked(pi, ack)
}

// resetRestoredHintsLocked starts a new binding's hints: not ready until its initial replay, and
// nothing a previous binding armed stays armed (this binding re-derives arming at its own install).
//
// Session lock held on entry.
func (sess *mqttSession) resetRestoredHintsLocked() {
	sess.restoredHintsReady = false
	for pi, a := range sess.fastHintPIs {
		a.hintArmed = false
		delete(sess.fastHintPIs, pi)
	}
}
