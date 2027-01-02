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
	"cmp"
	"slices"
	"time"
)

// THE RECOVERY SET: the one owner, per generation, of every accepted QoS 1 checkpoint entry a resume
// has not handed to this binding's ordinary fast state, and of every exact source proven settled
// while such an entry may still name it. One record per source, keyed by (durable, sequence); each
// carries the entry's identity, its state, the old binding's section still holding its identifier,
// and the reply of its withheld offer. Every reader (the snapshot, the Receive Maximum charge, the
// allocator, fast-held, the offer's withhold and order, coverage, teardown) asks this set; nothing
// else stands for "this entry is owed".
//
// A record leaves only by: handoff (its installed projection consumed a frame on this binding: the
// resident allocation is then the ordinary fast state's), a landed snapshot that omits it (a proven
// record), or the generation's end.

type mqttRecState uint8

const (
	// mqttRecBlocked: accepted, not resident; the set serializes it as open and keeps its
	// identifier and unit.
	mqttRecBlocked mqttRecState = iota
	// mqttRecInstalled: a resident restored allocation at its identifier carries it (and serializes
	// itself) until a frame of it is consumed here.
	mqttRecInstalled
	// mqttRecHeld: its consumer was torn down before it was installed: serialized as hold(P, N), it
	// keeps the identifier and the unit until the next resume, and holds no consumer.
	mqttRecHeld
	// mqttRecProven: its exact source is proven settled; never serialized nor installed, it leaves
	// once a landed snapshot omits it.
	mqttRecProven
)

type mqttRecEntry struct {
	e          mqttQoS1CheckpointEntry // identity; P == 0 for a source-only proof that met no entry yet
	state      mqttRecState
	oldSection string // the old binding's condemned section holding P, until it ends
	reply      string // the reply of its withheld offer
	provenAt   uint64 // the writer's change count once its proof was recorded (Proven only)
	// The binding-local half of its redelivery hint, copied onto its allocation at install
	// (takeRestoredHintsLocked): the same-process old binding's last reply, and whether this binding's
	// source read found the source gone (then it is never armed).
	hintReply    string
	hintExcluded bool
	// WHICH ALLOCATIONS THE PROOFS DISCHARGE (discharges), the one decision a landing and a restore
	// share: every proof is a confirmed settlement of the source, so it discharges every allocation of
	// it that already existed when it was recorded, except one whose frame was consumed on this
	// binding (the client holds it: it keeps its identifier through its own PUBACK). An allocation made
	// in this process after the latest proof (a queued re-offer's) is not discharged either (kept),
	// until a proof naming it exactly (settled) or a later proof of the source covers it.
	settled map[string]bool
	kept    map[string]bool
}

// discharges reports whether this Proven record's proofs cover the stored allocation e.
func (rec *mqttRecEntry) discharges(e mqttQoS1CheckpointEntry) bool {
	if rec.state != mqttRecProven {
		return false
	}
	return rec.settled[e.N] || !rec.kept[e.N]
}

type mqttRecoverySet struct {
	gen          string
	bySrc        map[mqttDeferredKey]*mqttRecEntry
	orderReplies map[mqttDeferredKey]string // later first deliveries waiting behind a record
	custodyAsked time.Time                  // the last custody re-observation this set asked for
}

// recSetLocked is the set of the session's generation, created on first use.
//
// Session lock held on entry.
func (sess *mqttSession) recSetLocked() *mqttRecoverySet {
	if r := sess.fastRec; r != nil && r.gen == sess.gen {
		return r
	}
	sess.fastRec = &mqttRecoverySet{gen: sess.gen, bySrc: make(map[mqttDeferredKey]*mqttRecEntry)}
	return sess.fastRec
}

// recLocked is the record of exactly (durable, sseq) in this generation, or nil.
//
// Session lock held on entry.
func (sess *mqttSession) recLocked(durable string, sseq uint64) *mqttRecEntry {
	if r := sess.fastRec; r != nil && r.gen == sess.gen {
		return r.bySrc[mqttDeferredKey{jsDur: durable, sseq: sseq}]
	}
	return nil
}

// recEach visits the generation's records (none when the set is empty: O(1)).
//
// Session lock held on entry.
func (sess *mqttSession) recEach(f func(*mqttRecEntry)) {
	if r := sess.fastRec; r != nil && r.gen == sess.gen {
		for _, rec := range r.bySrc {
			f(rec)
		}
	}
}

// recOwed reports a record whose identifier and unit the client may still be owed.
func (rec *mqttRecEntry) owed() bool {
	return rec.e.P != 0 && (rec.state == mqttRecBlocked || rec.state == mqttRecHeld)
}

// fastRecoveryAcceptLocked reconciles a resume's accepted checkpoint into the set, in the section
// that discarded the old binding's fast entries: a record of the old binding's state is reset (an
// Installed one's projection is gone, a Held one is the old binding's hold), a proven source's entry
// is not taken, and every other open entry becomes a Blocked record, with the old binding's still-
// open section at its identifier as its own.
//
// Session lock held on entry.
func (sess *mqttSession) fastRecoveryAcceptLocked(entries []mqttQoS1CheckpointEntry) {
	r := sess.recSetLocked()
	for _, rec := range r.bySrc {
		switch rec.state {
		case mqttRecInstalled:
			rec.state = mqttRecBlocked
		case mqttRecHeld:
			// The old binding's hold ends with this resume (holds are not restored), but its consumer
			// was torn down: the source is never to be delivered again, so the record stays as a proof
			// against bytes that still name it open, until a landing omits it.
			rec.state, rec.provenAt = mqttRecProven, sess.fastCkWriterLocked().changes
		}
	}
	for _, e := range entries {
		if e.D != mqttQoS1CkOpen {
			continue
		}
		k := mqttDeferredKey{jsDur: e.U, sseq: e.Q}
		rec := r.bySrc[k]
		if rec != nil && rec.discharges(e) {
			// Proven settled, or torn down at an earlier binding: not this resume's to restore, even
			// from older bytes that still name it open; the record leaves once a landing omits it. A
			// NEWER allocation of the same source (made after the proof) is a delivery the client may
			// hold, and is taken.
			continue
		}
		if rec == nil {
			rec = &mqttRecEntry{}
			r.bySrc[k] = rec
		}
		rec.e, rec.state, rec.oldSection = e, mqttRecBlocked, _EMPTY_
		rec.hintReply, rec.hintExcluded = _EMPTY_, false // re-derived by this binding
		if cur := sess.pendingPublish[e.P]; cur != nil && cur.kind == mqttPendingFast && cur.regNonce == e.N &&
			cur.jsDur == e.U && cur.sseq == e.Q && cur.sendNonce != _EMPTY_ {
			rec.oldSection = cur.sendNonce // its end hands the identifier back to this record
		}
	}
	// The checkpoint can be behind the QoS 2 window: a source whose exchange that one finished is settled.
	if sess.win != nil {
		for k, rec := range r.bySrc {
			if rec.state == mqttRecBlocked && sess.win.t.bySource[k] == nil && sess.win.t.finished(k.jsDur, k.sseq) {
				sess.fastRecoveryProveSourceLocked(k.jsDur, k.sseq, 0, _EMPTY_)
			}
		}
	}
	// The floor observer ends an owed record whose source is proven settled meanwhile, installed or
	// not: nothing else may ever offer it again.
	if len(r.bySrc) != 0 {
		sess.startFastRestoreReleaseLocked(sess.gen)
	}
}

// fastSourceOwnedElsewhereLocked is the ONE "who else owns this source" question, asked by the
// installer and by the offer: an unconfirmed fast settlement, an exchange past PUBREC, a terminal
// owner, a disposal, a hand-back, or any entry mapping it.
//
// Session lock held on entry.
func (sess *mqttSession) fastSourceOwnedElsewhereLocked(durable string, sseq uint64) bool {
	if _, settling := sess.fastSettling[mqttDeferredKey{jsDur: durable, sseq: sseq}]; settling {
		return true
	}
	if pi, _ := sess.cpending.lookup(durable, sseq); pi != 0 || sess.windowHoldsSourceLocked(durable, sseq) {
		return true
	}
	return sess.sourceEndingHeldLocked(durable, sseq) ||
		sess.disposalSourceLocked(durable, sseq) || sess.sourceHandBackHeldLocked(durable, sseq)
}

// maybeCompleteFastRecoveryLocked installs every Blocked record nothing holds any more (its old
// section ended, its source owned by nobody else, its identifier free, the inventory complete), and
// re-offers, in source order, the withheld offers that may now go. Safe to call anywhere a blocker
// may have gone.
//
// Session lock held on entry.
func (sess *mqttSession) maybeCompleteFastRecoveryLocked() {
	if w := sess.win; w != nil && w.t.hasBlocked() {
		sess.kickWindowLocked(w) // the same blockers can hold back an entry of the QoS 2 window
	}
	r := sess.fastRec
	if r == nil || r.gen != sess.gen || len(r.bySrc) == 0 {
		return
	}
	restored := 0
	custodyWait := sess.custody.withholdsAllocation()
	for _, rec := range r.bySrc {
		custodyWait = custodyWait || (rec.state == mqttRecBlocked && rec.e.P != 0 && sess.custody.holdsPI(rec.e.P))
	}
	if custodyWait && time.Since(r.custodyAsked) >= mqttActionReconcileDelay {
		// An owed record waits on the custody census (incomplete, or an exchange it knows holds the
		// record's identifier): ask for the re-observation the allocator would ask for, since an
		// owed record's re-offer never reaches the allocator. Paced, so a persistently unreadable
		// duty is not re-read on every pass.
		r.custodyAsked = time.Now()
		sess.kickCustodyPassLocked()
	}
	if !sess.piSpaceIncomplete && !sess.custody.withholdsAllocation() {
		for _, rec := range r.bySrc {
			if rec.state != mqttRecBlocked || rec.e.P == 0 || rec.oldSection != _EMPTY_ ||
				sess.fastSourceOwnedElsewhereLocked(rec.e.U, rec.e.Q) || sess.piOwnedLocked(rec.e.P) {
				continue
			}
			entry := mqttNewRestoredFastAllocation(rec.e.U, rec.e.Q, rec.e.N, sess.gen)
			entry.fast.restoreCheckpointDseq(rec.e.R)
			entry.fast.hintReply, entry.fast.hintExcluded = rec.hintReply, rec.hintExcluded
			// ARMED here, the one install site: a recorded delivery sequence or the old binding's reply,
			// never a source this binding found gone, and not one whose own saved re-offer the wake
			// below NAKs anyway.
			arm := (rec.e.R != 0 || rec.hintReply != _EMPTY_) && !rec.hintExcluded && rec.reply == _EMPTY_
			if !sess.setPendingLocked(mqttPendingPublishMap, rec.e.P, mqttExpectEmpty(), entry) {
				continue
			}
			if arm {
				sess.armRestoredHintLocked(rec.e.P, entry)
			}
			sess.mapSourceLocked(rec.e.U, rec.e.Q, rec.e.P)
			rec.state = mqttRecInstalled
			restored++
		}
	}
	if restored > 0 {
		sess.startFastRestoreReleaseLocked(sess.gen)
	}
	var hints []string
	if restored > 0 {
		// The install wake: what was just armed goes out paced, once this binding's replay is ready.
		hints = sess.takeRestoredHintsLocked()
	}
	sess.wakeRecoveryRepliesLocked(hints...)
}

// wakeRecoveryRepliesLocked re-offers withheld offers whose wait is over: a record's own offer once it
// is installed or proven; a later first delivery once no earlier record of its durable waits. hints,
// the redelivery hints an install just selected, are NAKed first, with them.
//
// Session lock held on entry.
func (sess *mqttSession) wakeRecoveryRepliesLocked(hints ...string) {
	if sess.resendsTogetherLocked() {
		hints = append(hints, sess.takeRestoredHintsLocked()...) // and the resends of the window behind it
	}
	var wake []mqttDeferredKey
	subj := map[mqttDeferredKey]string{}
	if r := sess.fastRec; r != nil {
		for k, rec := range r.bySrc {
			if rec.reply != _EMPTY_ && rec.state != mqttRecBlocked {
				wake = append(wake, k)
				subj[k] = rec.reply
				rec.reply = _EMPTY_
			}
		}
		for k, reply := range r.orderReplies {
			if !sess.recEarlierWaitsLocked(k.jsDur, k.sseq) {
				wake = append(wake, k)
				subj[k] = reply
				delete(r.orderReplies, k)
				// Until its re-offer reaches a callback, a later fresh source of its durable waits
				// behind it on either route (earlierWithheldLocked), as for any NAKed withheld offer.
				sess.noteDeferredNakedLocked(k)
			}
		}
	}
	if len(hints) == 0 && len(wake) == 0 {
		return
	}
	slices.SortFunc(wake, func(a, b mqttDeferredKey) int {
		if c := cmp.Compare(a.jsDur, b.jsDur); c != 0 {
			return c
		}
		return cmp.Compare(a.sseq, b.sseq)
	})
	subjs := append(make([]string, 0, len(hints)+len(wake)), hints...)
	for _, k := range wake {
		subjs = append(subjs, subj[k])
	}
	go func() {
		for _, s := range subjs {
			sess.jsa.sendMsg(s, AckNak)
		}
	}()
}

// recEarlierWaitsLocked reports a record of durable, earlier than sseq, whose delivery here has not
// happened yet and still can: Blocked, or Installed with its projection not yet consumed here. A
// record no frame can carry on this binding keeps its identifier, its unit and its checkpoint entry,
// but nothing later waits behind it here: its Maximum Packet Size refused the resend, or this
// binding's read found its source gone (hintExcluded), which beginSendLocked then refuses to send,
// once no section it opened before the read is still open (that section's end wakes the waiters).
//
// Session lock held on entry.
func (sess *mqttSession) recEarlierWaitsLocked(durable string, sseq uint64) bool {
	waits := false
	sess.recEach(func(rec *mqttRecEntry) {
		if waits || rec.e.U != durable || rec.e.Q >= sseq || rec.e.P == 0 {
			return
		}
		switch rec.state {
		case mqttRecBlocked:
			waits = !rec.hintExcluded
		case mqttRecInstalled:
			if cur := sess.pendingPublish[rec.e.P]; cur != nil && cur.kind == mqttPendingFast && cur.regNonce == rec.e.N &&
				!cur.fast.consumedHere() && !cur.fast.denied && !cur.fast.refusedHere &&
				(!cur.fast.hintExcluded || cur.sendNonce != _EMPTY_) {
				waits = true
			}
		}
	})
	return waits
}

// withholdForFastRecoveryLocked decides an offer of (durable, sseq) against the set, before any
// first-delivery filter: it reports true when the offer is withheld (its reply kept). A Blocked
// record's own offer is withheld unless an ACTING exchange maps the source (that exchange's
// retransmission is how the conflict ends); a later first delivery here (unmapped, or a restored
// allocation not yet resent here) is withheld behind an earlier record still waiting.
//
// Session lock held on entry.
func (sess *mqttSession) withholdForFastRecoveryLocked(durable string, sseq uint64, reply string) bool {
	r := sess.fastRec
	if r == nil || r.gen != sess.gen || len(r.bySrc) == 0 {
		return false
	}
	sess.maybeCompleteFastRecoveryLocked() // the offer is itself a moment a blocker may have gone
	if rec := sess.recLocked(durable, sseq); rec != nil && rec.state == mqttRecBlocked && rec.e.P != 0 {
		if sess.fastRecoveryOwnerDispatchLocked(durable, sseq) || sess.sourceEndingHeldLocked(durable, sseq) {
			return false // the offer is its owner's (an ended source settles with its reply)
		}
		rec.reply = reply
		return true
	}
	if rec := sess.recLocked(durable, sseq); rec != nil && rec.hintExcluded {
		return false // its source was found gone: its allocation refuses the send, nothing to order
	}
	if !sess.recEarlierWaitsLocked(durable, sseq) {
		return false
	}
	mpi, _ := sess.cpending.lookup(durable, sseq)
	if cur := sess.pendingPublish[mpi]; mpi != 0 && !mqttRestoredUntransmitted(cur) {
		return false // an exchange already sent here, or acting for another identifier's progress
	}
	if r.orderReplies == nil {
		r.orderReplies = make(map[mqttDeferredKey]string)
	}
	r.orderReplies[mqttDeferredKey{jsDur: durable, sseq: sseq}] = reply
	return true
}

// fastRecoveryOwnerDispatchLocked reports that (durable, sseq) is a Blocked record's source an ACTING
// exchange maps at its own identifier: the offer is that exchange's standing resend.
//
// Session lock held on entry.
func (sess *mqttSession) fastRecoveryOwnerDispatchLocked(durable string, sseq uint64) bool {
	rec := sess.recLocked(durable, sseq)
	if rec == nil || rec.state != mqttRecBlocked {
		return false
	}
	mpi, _ := sess.cpending.lookup(durable, sseq)
	cur := sess.pendingPublish[mpi]
	return mpi != 0 && cur != nil && cur.kind != mqttPendingFast && cur.acts()
}

// fastRecoveryNamesLocked reports a record of durable (of exactly sseq when nonzero) that keeps the
// durable fast-held: Blocked or Installed.
//
// Session lock held on entry.
func (sess *mqttSession) fastRecoveryNamesLocked(durable string, sseq uint64) bool {
	names := false
	sess.recEach(func(rec *mqttRecEntry) {
		if rec.e.U == durable && (sseq == 0 || rec.e.Q == sseq) && rec.e.P != 0 &&
			(rec.state == mqttRecBlocked || rec.state == mqttRecInstalled) {
			names = true
		}
	})
	return names
}

// fastRecoveryHoldsPILocked reports a record keeping pi from the allocator (Blocked or Held).
//
// Session lock held on entry.
func (sess *mqttSession) fastRecoveryHoldsPILocked(pi uint16) bool {
	holds := false
	sess.recEach(func(rec *mqttRecEntry) {
		holds = holds || (rec.owed() && rec.e.P == pi)
	})
	return holds
}

// fastRecoveryProveSourceLocked is the ONE proof exit: the exact source (durable, sseq) is settled (a
// fast settlement confirmed, the confirmed acknowledgement of a register exchange or of one of the QoS 2
// window, its consumer's ack floor, its consumer's proven deletion; never a message merely gone). Its record becomes Proven (created if
// no accepted entry met it yet, for a restore still to come, naming the settled allocation (pi, nonce)
// when the producer knows it, else source-only); an installed projection not consumed here leaves with
// it, unless a section holds it (that section's end decides); the writer owes a snapshot omitting it.
//
// Session lock held on entry.
func (sess *mqttSession) fastRecoveryProveSourceLocked(durable string, sseq uint64, pi uint16, nonce string) {
	r := sess.recSetLocked()
	k := mqttDeferredKey{jsDur: durable, sseq: sseq}
	rec := r.bySrc[k]
	if rec == nil {
		rec = &mqttRecEntry{e: mqttQoS1CheckpointEntry{U: durable, Q: sseq}}
		if pi != 0 && nonce != _EMPTY_ {
			rec.e.P, rec.e.N = pi, nonce
		}
		r.bySrc[k] = rec
	}
	if pi != 0 && nonce != _EMPTY_ {
		// This exact allocation is settled, whatever allocation the record names.
		if rec.settled == nil {
			rec.settled = map[string]bool{}
		}
		rec.settled[nonce] = true
	}
	// Every allocation made so far is covered, except one whose frame the client holds from this
	// binding: it waits for its own PUBACK.
	rec.kept = nil
	for _, ack := range sess.pendingPublish {
		if ack != nil && ack.kind == mqttPendingFast && ack.jsDur == durable && ack.sseq == sseq &&
			ack.fast.consumedHere() && ack.regNonce != nonce {
			rec.keepLocked(ack.regNonce)
		}
	}
	if rec.state == mqttRecInstalled {
		if cur := sess.pendingPublish[rec.e.P]; mqttRestoredUntransmitted(cur) && cur.regNonce == rec.e.N && cur.sendNonce == _EMPTY_ {
			sess.untrackPublishEntry(rec.e.P, mqttUntrackUnanswered)
		}
	}
	rec.state, rec.reply = mqttRecProven, _EMPTY_
	sess.markFastCheckpointDirtyLocked()
	rec.provenAt = sess.fastCkWriterLocked().changes // a snapshot sampled from here on omits it
	sess.wakeRecoveryRepliesLocked()
}

// fastRecoveryNoteAllocationLocked: a fresh fast allocation (nonce) of (durable, sseq) was made here. A
// proof recorded before it does not discharge it (discharges).
//
// Session lock held on entry.
func (sess *mqttSession) fastRecoveryNoteAllocationLocked(durable string, sseq uint64, nonce string) {
	if rec := sess.recLocked(durable, sseq); rec != nil && rec.state == mqttRecProven {
		rec.keepLocked(nonce)
	}
}

// keepLocked exempts the allocation nonce from the record's proofs until one names it.
func (rec *mqttRecEntry) keepLocked(nonce string) {
	if rec.kept == nil {
		rec.kept = map[string]bool{}
	}
	rec.kept[nonce] = true
}

// fastRecoveryAwaitsCustodyLocked reports a Blocked record whose identifier custody still holds: its
// withheld offer never reaches the allocator, so an unrelated allocation's success does not meet the
// custody demand it waits on.
//
// Session lock held on entry.
func (sess *mqttSession) fastRecoveryAwaitsCustodyLocked() bool {
	waits := false
	sess.recEach(func(rec *mqttRecEntry) {
		waits = waits || (rec.state == mqttRecBlocked && rec.e.P != 0 && sess.custody.holdsPI(rec.e.P))
	})
	return waits
}

// fastRecoveryLandedLocked: a snapshot sampled at change count chg landed with entries. A Proven
// record leaves only once that landing makes its omission durable: its proof was recorded by the
// sample, the landed bytes name no allocation it discharges (the same decision a restore of those
// bytes makes), and no old section or resident projection can still put one on the wire. Bytes that
// still name a discharged allocation keep the record, or a resume accepting them would restore it.
//
// Session lock held on entry.
func (sess *mqttSession) fastRecoveryLandedLocked(chg uint64, entries []mqttQoS1CheckpointEntry) {
	r := sess.fastRec
	if r == nil {
		return
	}
	for k, rec := range r.bySrc {
		if rec.state != mqttRecProven || rec.provenAt > chg || rec.oldSection != _EMPTY_ {
			continue
		}
		if cur := sess.pendingPublish[rec.e.P]; rec.e.P != 0 && cur != nil && cur.regNonce == rec.e.N {
			continue // its projection is still resident (a section holds it): it stays until that goes
		}
		if slices.ContainsFunc(entries, func(e mqttQoS1CheckpointEntry) bool {
			return e.D == mqttQoS1CkOpen && e.U == k.jsDur && e.Q == k.sseq && rec.discharges(e)
		}) {
			continue
		}
		delete(r.bySrc, k)
	}
}

// fastRecoverySectionEndLocked decides, at the end of an old binding's section a resume condemned
// (token), what becomes of the attempted allocation it held at pi; false leaves the caller's rule
// (restore it as a predecessor-attempted allocation).
//
//   - the section a record named as its own: its projection goes, and the record (still Blocked)
//     installs now if nothing else holds it; a Proven record installs nothing.
//   - any other (uncovered) section: while an identifier owner is unresolved (an incomplete
//     inventory) or it collides with an owed record at its identifier or source, it is the
//     pre-checkpoint residual and its source redelivers it.
//
// Session lock held on entry.
func (sess *mqttSession) fastRecoverySectionEndLocked(ack *mqttPending, pi uint16, token string) bool {
	if ack == nil || ack.jsDur == _EMPTY_ {
		return false
	}
	if rec := sess.recLocked(ack.jsDur, ack.sseq); rec != nil && rec.e.P == pi && rec.e.N == ack.regNonce &&
		(rec.state == mqttRecBlocked || rec.state == mqttRecProven) {
		// The section a record named as its own (its mark was taken at the section's end): the old
		// projection goes, and the record installs now if nothing else holds it.
		sess.untrackPublishEntry(pi, mqttUntrackAnswered)
		sess.maybeCompleteFastRecoveryLocked()
		return true
	}
	if sess.piSpaceIncomplete || sess.custody.withholdsAllocation() {
		sess.untrackPublishEntry(pi, mqttUntrackAnswered)
		return true
	}
	collides := false
	sess.recEach(func(rec *mqttRecEntry) {
		if rec.owed() && (rec.e.P == pi || (rec.e.U == ack.jsDur && rec.e.Q == ack.sseq)) {
			collides = true
		}
	})
	if collides {
		sess.untrackPublishEntry(pi, mqttUntrackAnswered)
		sess.maybeCompleteFastRecoveryLocked()
		return true
	}
	return false
}

// fastRecoveryAfterSectionLocked runs after any fast section of (durable, sseq) ended: an Installed
// record whose projection consumed a frame here is handed to the ordinary fast state (the record
// goes); a Proven record's unconsumed projection, kept while the section was open, leaves now; and
// later first deliveries waiting behind it may go.
//
// Session lock held on entry.
func (sess *mqttSession) fastRecoveryAfterSectionLocked(durable string, sseq uint64) {
	rec := sess.recLocked(durable, sseq)
	if rec != nil && rec.e.P != 0 {
		cur := sess.pendingPublish[rec.e.P]
		own := cur != nil && cur.kind == mqttPendingFast && cur.regNonce == rec.e.N && cur.sendNonce == _EMPTY_
		switch {
		case (rec.state == mqttRecInstalled || rec.state == mqttRecProven) && own && cur.fast.consumedHere():
			// A frame of it went out here (even after its source was proven: the client now holds
			// it): the resident allocation is the ordinary fast state's, serialized and settled by
			// its PUBACK.
			delete(sess.fastRec.bySrc, mqttDeferredKey{jsDur: durable, sseq: sseq})
		case rec.state == mqttRecProven && own && mqttRestoredUntransmitted(cur):
			sess.untrackPublishEntry(rec.e.P, mqttUntrackUnanswered)
		}
	}
	sess.wakeRecoveryRepliesLocked()
}

// fastRecoveryProjectionGoneLocked: the resident projection of an Installed record left without a
// frame consumed here and without proof (a removal by identifier): the record is owed again, Blocked,
// keeping its identifier and unit. One consumed here was handed off: the record goes.
//
// Session lock held on entry.
func (sess *mqttSession) fastRecoveryProjectionGoneLocked(ack *mqttPending) {
	if ack == nil || ack.kind != mqttPendingFast {
		return
	}
	rec := sess.recLocked(ack.jsDur, ack.sseq)
	if rec == nil || rec.state != mqttRecInstalled || rec.e.N != ack.regNonce {
		return
	}
	if ack.fast.consumedHere() {
		delete(sess.fastRec.bySrc, mqttDeferredKey{jsDur: ack.jsDur, sseq: ack.sseq})
		return
	}
	rec.state = mqttRecBlocked
}

// fastRecoveryTeardownLocked: durable's consumer is torn down with no delivery kept: a record not
// installed yet can never be offered again but the client may hold the predecessor's frame, so it
// becomes Held (serialized as hold(P, N), keeping its identifier and unit, holding no consumer).
//
// Session lock held on entry.
func (sess *mqttSession) fastRecoveryTeardownLocked(durable string) {
	changed := false
	sess.recEach(func(rec *mqttRecEntry) {
		if rec.e.U == durable && (rec.state == mqttRecBlocked || rec.state == mqttRecInstalled) && rec.e.P != 0 {
			// An Installed one's projection becomes its own Fast Hold in the same purge (or, consumed
			// here, was handed off already): either way no later resume may install it again.
			rec.state, rec.reply = mqttRecHeld, _EMPTY_
			changed = true
		}
	})
	if changed {
		sess.markFastCheckpointDirtyLocked() // the next snapshot names them as holds
	}
}

// fastRecoveryOldSectionEndedLocked: the section token ended; a record that named it as its own old
// section (its identifier held by the old binding's write) no longer waits on it, whichever parked
// settle the section's end then applies.
//
// Session lock held on entry.
func (sess *mqttSession) fastRecoveryOldSectionEndedLocked(ack *mqttPending, token string) {
	if ack == nil || token == _EMPTY_ {
		return
	}
	if rec := sess.recLocked(ack.jsDur, ack.sseq); rec != nil && rec.oldSection == token {
		rec.oldSection = _EMPTY_
	}
}
