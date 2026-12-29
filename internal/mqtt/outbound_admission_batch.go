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

// A subscription's fresh deliveries are admitted several at a time.

package mqtt

import (
	"errors"
	"fmt"
)

// mqttAdmissionBatchMax bounds how many fresh deliveries of one subscription are admitted in one
// batch, and so how many offers a subscription holds while it reads the ones already queued behind
// them. A batch carries 4 members per delivery plus one per resource and three more, far below the
// server's default atomic batch limit of 1000 messages.
const mqttAdmissionBatchMax = 16

// mqttBatchAdmission is one fresh delivery a batched admission carries: the allocation the delivery
// callback made for it, and what its send section needs once it is admitted.
type mqttBatchAdmission struct {
	pi    uint16
	qos   byte
	jsDur string
	sseq  uint64
	nonce string
	// shared is a shared-group delivery's exact acquisition, captured once under the allocating lock
	// (publish_deliver.go) and carried unchanged through the batch, the single route and every
	// retry; nil for an ordinary delivery.
	shared *mqttAdmitShared

	// rec is the register this admission writes, built by the ladder's preamble; nil until then.
	rec     *mqttInflightRecord
	subject string
	// stored is the outcome: the register is confirmed and the delivery may be sent.
	stored bool
	// done: this delivery's admission has concluded, stored or not.
	done bool
}

// mqttTestAdmissionBatchAttemptHook observes every attempt a batched admission submits: its
// participants' allocation nonces in order, and the write's error. Nil in production.
var mqttTestAdmissionBatchAttemptHook = new(mqttKnob[func(sess *mqttSession, nonces []string, err error)])

// mqttTestAdmissionBatchSettledHook observes the verdict applied to every participant of one batch
// attempt, immediately after it was applied. Nil in production.
var mqttTestAdmissionBatchSettledHook = new(mqttKnob[func(sess *mqttSession, nonces []string, v mqttTransitionVerdict)])

// mqttTestAdmissionBatchSingleHook observes a delivery a batched admission hands to the single
// ladder, before the ladder runs. Nil in production.
var mqttTestAdmissionBatchSingleHook = new(mqttKnob[func(sess *mqttSession, nonce string)])

// mqttTestAdmissionBatchReReadHook observes a landed batch item whose read-back failed, before it is
// re-read. Nil in production.
var mqttTestAdmissionBatchReReadHook = new(mqttKnob[func(sess *mqttSession, nonce string)])

// admitInflightPublishBatch admits fresh deliveries of one subscription (ordinary, or shared-group QoS 1
// carrying its exact acquisition; never drain-claimed), in their order, and reports for each whether
// it may be sent.
//
// It is admitThroughAuthority for several creates at once, and every rule of that route holds for
// each delivery: the custody reservation is opened for every delivery in one critical section and
// held until the delivery's admission concludes; the entitlement is the connection's own, captured
// once; the dependencies are readiness-gated once per QoS for the whole batch; and each attempt is
// ONE atomic batch (opAdmitPublishes) whose outcome is settled ONCE and applied to every participant
// before anything is retried, split or abandoned.
//
// A failure keeps the deliveries' order. One defeated only by a stale expectation is re-attempted
// whole while every slot still reads empty, under the budget and the delivery entrance's contention
// extension; if a slot is occupied the batch splits there, the occupant takes the single ladder
// (whose classifier decides it), and the deliveries on either side are admitted around it in order.
// Any other failure hands the first delivery to the single ladder and re-attempts the rest. An
// attempt whose outcome stays unresolved abandons every participant exactly as the ladder's
// exhaustion does, so each keeps the continuity record its unresolved attempt owes.
//
// life is the delivery callback's lifecycle: once it has ended no further segment, single hand-off
// or attempt starts, and the deliveries not yet admitted are abandoned as on exhaustion.
//
// Session lock NOT held on entry.
func (sess *mqttSession) admitInflightPublishBatch(c *client, items []*mqttBatchAdmission, life *mqttDeliveryLifecycle) {
	if len(items) == 0 {
		return
	}
	if len(items) == 1 {
		// ONE DELIVERY IS THE SINGLE ROUTE, unchanged: a batch of one would only gate its
		// dependencies twice (here and again in the ladder it would hand the delivery to).
		it := items[0]
		if mqttIsSharedDurable(it.jsDur) {
			it.stored = sess.admitSharedInflightPublish(c, it.pi, it.qos, it.jsDur, it.sseq, it.nonce, it.shared, life)
		} else {
			it.stored = sess.admitInflightPublish(c, it.pi, it.qos, it.jsDur, it.sseq, it.nonce, life)
		}
		it.done = true
		return
	}
	// THE CUSTODY RESERVATIONS, one per delivery, opened together. A delivery abandoned between its
	// tracking and here is not admitted at all, as on the single route.
	sess.mu.Lock()
	gen := sess.gen
	var open []*mqttBatchAdmission
	for _, it := range items {
		if sess.openAdmissionCustodyLocked(gen, it.pi, it.nonce) {
			open = append(open, it)
		} else {
			it.done = true
		}
	}
	sess.mu.Unlock()
	defer func() {
		for _, it := range open {
			sess.finishAdmissionCustody(gen, it.nonce)
		}
	}()
	if len(open) == 0 {
		return
	}
	fg := sess.announceForegroundAuthority()
	defer fg.release()
	if as := sess.asm; as != nil {
		as.mu.RLock()
		hook := as.testAdmitReserved
		as.mu.RUnlock()
		if hook != nil {
			for _, it := range open {
				hook(sess, it.nonce)
			}
		}
	}
	abandon := func(its []*mqttBatchAdmission) {
		for _, it := range its {
			if !it.done {
				sess.abandonInflightRegister(mqttLicenceOf(c), it.pi, it.jsDur, it.sseq, it.nonce)
				it.done = true
			}
		}
	}
	auth, eok := c.outboundEntitlement()
	if !eok {
		c.Warnf("MQTT: refusing to admit %d deliveries for client %q: the connection carries no accepted "+
			"outbound entitlement", len(open), sess.id)
		abandon(open)
		return
	}
	epoch := _EMPTY_
	if sess.asm != nil {
		epoch = sess.asm.sessStreamEpoch
	}
	// THE DEPENDENCIES, readiness-gated once: every ordinary delivery of one subscription is QoS 2
	// and depends on the same source consumer and the generation's PUBREL consumer.
	var deps []mqttAdmitDependency
	depsRead := false
	var ready []*mqttBatchAdmission
	for _, it := range open {
		if mqttIsSharedDurable(it.jsDur) {
			// A SHARED delivery takes no resource edge: its dependency is its exact acquisition,
			// checked inside each attempt (opAdmitPublishes). Without one it is refused, as the
			// single shared route refuses it.
			if it.shared == nil || it.qos != 1 {
				abandon([]*mqttBatchAdmission{it})
				continue
			}
			ready = append(ready, it)
			continue
		}
		if it.qos != 2 {
			// An ordinary register-backed delivery is QoS 2; an ordinary QoS 1 one is the fast
			// path's (admitInflightPublish refuses the same).
			abandon([]*mqttBatchAdmission{it})
			continue
		}
		if !depsRead {
			depsRead = true
			var dok bool
			if deps, dok = sess.assembleAdmitDeps(c, it.jsDur, epoch, auth.Gen); !dok {
				deps = nil
			}
		}
		if deps == nil {
			abandon([]*mqttBatchAdmission{it})
			continue
		}
		ready = append(ready, it)
	}
	ready = sess.admissionBatchPreamble(c, ready)
	if len(ready) == 0 {
		return
	}
	_ = sess.runAdmissionBatch(c, gen, epoch, auth, deps, ready, abandon, life, fg)
}

// admissionBatchPreamble is runInflightAdmission's preamble for each delivery: the allocation must
// still be this one, and its register is built and validated. A delivery that fails it is settled
// exactly as the ladder settles it and leaves the batch.
//
// Session lock NOT held on entry.
func (sess *mqttSession) admissionBatchPreamble(c *client, items []*mqttBatchAdmission) []*mqttBatchAdmission {
	as := sess.asm
	sess.persistVoidedRegs(c)
	sess.mu.Lock()
	idHash, gen, regClaim, regClaimSeq := sess.idHash, sess.gen, sess.regClaim, sess.seq
	ours := make([]bool, len(items))
	replies := make([]string, len(items))
	for i, it := range items {
		ack := sess.pendingPublish[it.pi]
		ours[i] = ack != nil && ack.regPending && !ack.regCancelled &&
			ack.jsDur == it.jsDur && ack.sseq == it.sseq && ack.regNonce == it.nonce
		if ours[i] {
			replies[i] = ack.registerSourceAckReply()
		}
	}
	sess.mu.Unlock()
	var kept []*mqttBatchAdmission
	for i, it := range items {
		if as == nil || idHash == _EMPTY_ || gen == _EMPTY_ || it.nonce == _EMPTY_ {
			sess.abandonInflightRegister(mqttLicenceOf(c), it.pi, it.jsDur, it.sseq, it.nonce)
			it.done = true
			continue
		}
		if !ours[i] {
			sess.releaseCancelledReservation(it.pi, it.nonce)
			it.done = true
			continue
		}
		createLin, _ := mqttLineageForWrite(mqttLineageWriteCreate, nil, it.nonce)
		it.subject = mqttInflightSubject(idHash, gen, it.pi)
		it.rec = &mqttInflightRecord{
			PI: it.pi, Dur: it.jsDur, Seq: it.sseq, QoS: it.qos, SourceAckReply: replies[i],
			State: mqttInflightPublish, Nonce: it.nonce, Lin: createLin,
			Claim: regClaim, ClaimSeq: regClaimSeq,
		}
		if verr := mqttValidateInflightShape(it.rec); verr != nil {
			mqttWarnf(c, "MQTT: refusing to store an in-flight register for packet identifier %d of "+
				"client %q: %v", it.pi, sess.id, verr)
			sess.abandonInflightRegister(mqttLicenceOf(c), it.pi, it.jsDur, it.sseq, it.nonce)
			it.done = true
			continue
		}
		kept = append(kept, it)
	}
	return kept
}

// runAdmissionBatch submits the batch and carries out what its settled outcome licenses, in
// delivery order. Segments are worked front to back, so a split never lets a later delivery be
// admitted ahead of an earlier one that is still undecided.
//
// EVERY SEGMENT AND EVERY SINGLE HAND-OFF IS FRESH WORK, the first included: a stale split's prefix
// recurses here from inside its parent's attempt, and the delivery split out of a batch starts a
// ladder of its own. Neither starts once life has ended; what is left is abandoned as on
// exhaustion (abandon skips what is already settled).
//
// It reports whether an elected delivery whose ownership could not be read stopped it. Everything
// behind that delivery, in an enclosing split included, is abandoned rather than admitted past it;
// the barrier ends with the flush (shared_election.go).
//
// Session lock NOT held on entry.
func (sess *mqttSession) runAdmissionBatch(c *client, gen, epoch string, auth mqttOutboundEntitlement,
	deps []mqttAdmitDependency, items []*mqttBatchAdmission, abandon func([]*mqttBatchAdmission),
	life *mqttDeliveryLifecycle, fg mqttForegroundHandle) (blocked bool) {

	for len(items) > 0 {
		if life.over() {
			abandon(items)
			return false
		}
		if len(items) == 1 {
			return !sess.admitBatchDeliverySingly(c, gen, items[0], life)
		}
		rest, single, blocked := sess.attemptAdmissionBatch(c, gen, epoch, auth, deps, items, abandon, life, fg)
		if single != nil {
			if life.over() {
				abandon(append([]*mqttBatchAdmission{single}, rest...))
				return blocked
			}
			if !sess.admitBatchDeliverySingly(c, gen, single, life) {
				abandon(rest)
				return true
			}
		}
		if blocked {
			// Nothing behind the undecided delivery is in rest: the attempt abandoned it.
			if len(rest) > 0 {
				_ = sess.runAdmissionBatch(c, gen, epoch, auth, deps, rest, abandon, life, fg)
			}
			return true
		}
		items = rest
	}
	return false
}

// attemptAdmissionBatch runs one batch to its conclusion: landed (each delivery settled), abandoned,
// or split. On a split it returns the delivery the caller hands to the single ladder next and the
// deliveries after it, in order; any deliveries before the split point it has already admitted.
//
// Session lock NOT held on entry.
func (sess *mqttSession) attemptAdmissionBatch(c *client, gen, epoch string, auth mqttOutboundEntitlement,
	deps []mqttAdmitDependency, items []*mqttBatchAdmission,
	abandon func([]*mqttBatchAdmission), life *mqttDeliveryLifecycle, fg mqttForegroundHandle) (rest []*mqttBatchAdmission, single *mqttBatchAdmission, blocked bool) {

	ext := newDeliveryContentionExtension(sess, c, life)
	budget := fg.budget(mqttForegroundAcquireAttempts)
	var lastErr error
	for attempt := 0; ; attempt++ {
		if attempt >= budget {
			if !ext.extend(attempt, lastErr) {
				break
			}
			budget = attempt + 1
		}
		// AFTER the extension's spacing, before the write: only a positively-never-landed stale
		// attempt loops, which is the state the spent budget gives up in.
		if attempt > 0 && life.over() {
			abandon(items)
			return nil, nil, blocked
		}
		nonces := make([]string, len(items))
		entries := make([]mqttAdmitPublishesEntry, len(items))
		for i, it := range items {
			nonces[i] = it.nonce
			if mqttIsSharedDurable(it.jsDur) {
				entries[i] = mqttAdmitPublishesEntry{Register: it.rec, Shared: it.shared}
			} else {
				entries[i] = mqttAdmitPublishesEntry{Register: it.rec, Deps: deps}
			}
		}
		out, err := sess.admitWrite(false, func() (mqttOpOutcome, error) {
			return sess.jsa.opAdmitPublishes(&mqttAdmitPublishesRequest{
				ID: sess.id, Epoch: epoch, Txn: mqttNewInflightNonce(), Op: "op-admit-publishes",
				Gen: auth.Gen, Tenure: auth.Tenure, Entries: entries,
			})
		})
		if h := mqttTestAdmissionBatchAttemptHook.Get(); h != nil {
			h(sess, nonces, err)
		}
		verdict := sess.settleBatchAttempt(gen, items, out, err)
		if h := mqttTestAdmissionBatchSettledHook.Get(); h != nil {
			h(sess, nonces, verdict)
		}
		switch verdict {
		case mqttTransitionLanded, mqttTransitionSuperseded:
			sess.settleLandedBatch(c, gen, items, life)
			return nil, nil, blocked
		case mqttTransitionRetired:
			// The generation retired: never a landed batch, never a resumed ladder.
			return nil, nil, blocked
		case mqttTransitionUnresolved:
			// NOTHING CAN BE CONCLUDED, so nothing may be retried or split: a re-attempt of a batch
			// that landed would meet its own registers, and a split would re-admit its deliveries.
			// Every participant is abandoned as the ladder abandons on exhaustion: a live one keeps the
			// continuity record its unsettled attempt owes, and a cancelled one the withdrawal it may
			// owe should the batch prove landed.
			c.Errorf("MQTT: the admission of %d deliveries for client %q could not be resolved: %v",
				len(items), sess.id, err)
			for _, it := range items {
				if !it.done {
					sess.abandonAdmissionOwingWithdrawal(mqttLicenceOf(c), gen, it.subject, it.pi, it.jsDur, it.sseq, it.nonce)
					it.done = true
				}
			}
			return nil, nil, blocked
		}
		// POSITIVELY NEVER LANDED, or refused before it was submitted.
		// A SPENT RECEIPT BUDGET is the session's, not one delivery's: every participant is released
		// unsubmitted rather than split into single ladders that would each meet it again
		// (receipt_pressure.go).
		if errors.Is(sess.relieveReceiptBudget(err, gen), errMQTTReceiptPressure) {
			for _, it := range items {
				sess.releaseUnsubmittedAllocation(mqttLicenceOf(c), gen, it.subject, it.pi, it.jsDur, it.sseq, it.nonce)
			}
			return nil, nil, blocked
		}
		lastErr = err
		ext.noteWrite(err)
		if !mqttIsStaleExpectation(err) {
			// A refusal that is not contention: the first delivery takes the single ladder, whose
			// classifier decides what its slot holds, and the rest are attempted again after it.
			kept, stop := sess.redecideBatch(c, items, abandon)
			if blocked = blocked || stop; len(kept) == 0 {
				return nil, nil, blocked
			}
			return kept[1:], kept[0], blocked
		}
		if out.Handle != nil && attempt+1 < budget {
			sess.authorityContentionWait()
		}
		// WHOSE EACH MESSAGE IS NOW, before any of them is composed again.
		kept, stop := sess.redecideBatch(c, items, abandon)
		if items, blocked = kept, blocked || stop; len(items) == 0 {
			return nil, nil, blocked
		}
		// WHICH SLOT, if any, made it stale: the store's create-only rejection cannot say, so each
		// register subject is read, after the wait, in order.
		for k, it := range items {
			cur, smsg, lerr := sess.asm.loadInflightRecord(it.subject)
			if lerr == nil && smsg == nil && cur == nil {
				continue
			}
			if k == 0 {
				return items[1:], items[0], blocked
			}
			// The deliveries before k are admitted first, as a batch of their own; k follows singly.
			if sess.runAdmissionBatch(c, gen, epoch, auth, deps, items[:k], abandon, life, fg) {
				abandon(items[k:])
				return nil, nil, true
			}
			return items[k+1:], items[k], blocked
		}
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("the admission was not resolved after %d attempts", budget)
	}
	c.Errorf("MQTT: unable to admit %d deliveries for client %q: %v", len(items), sess.id, lastErr)
	abandon(items)
	return nil, nil, blocked
}

// admitBatchDeliverySingly runs the single ladder for one delivery of a batch, under the custody
// reservation the batch opened for it. It reports whether later deliveries may be admitted after it,
// which an ownership that could not be read forbids.
//
// Session lock NOT held on entry.
func (sess *mqttSession) admitBatchDeliverySingly(c *client, gen string, it *mqttBatchAdmission, life *mqttDeliveryLifecycle) bool {
	if it.done {
		return true
	}
	if h := mqttTestAdmissionBatchSingleHook.Get(); h != nil {
		h(sess, it.nonce)
	}
	it.stored = sess.admitUnderReservation(c, gen, it.pi, it.qos, it.jsDur, it.sseq, it.nonce, it.shared, life)
	it.done = true
	return it.shared == nil || it.shared.Election == nil || !it.shared.Election.undecided
}

// settleBatchAttempt records one batch attempt on every participant's reservation and settles it
// ONCE: the handle is resolved (and, unresolved, aborted create-only and resolved again) a single
// time, and the verdict applied to every participant in one critical section. A refusal decided
// before submission carries no handle, records nothing and reads as never landed.
//
// Session lock NOT held on entry.
func (sess *mqttSession) settleBatchAttempt(gen string, items []*mqttBatchAdmission, out mqttOpOutcome, err error) mqttTransitionVerdict {
	if err == nil {
		sess.mu.Lock()
		for _, it := range items {
			sess.custody.attemptLanded(gen, it.nonce, nil, it.rec.Lin)
		}
		sess.mu.Unlock()
		return mqttTransitionLanded
	}
	if out.Handle == nil {
		return mqttTransitionNeverLanded
	}
	sess.mu.Lock()
	for _, it := range items {
		sess.custody.recordAttempt(gen, it.nonce, mqttCustodyAttempt{handle: out.Handle, lin: it.rec.Lin})
	}
	sess.mu.Unlock()
	v := sess.settleCustodyHandle(out.Handle, nil)
	released := false
	sess.mu.Lock()
	switch v {
	case mqttTransitionLanded, mqttTransitionSuperseded:
		for _, it := range items {
			sess.custody.attemptLanded(gen, it.nonce, out.Handle, it.rec.Lin)
		}
	case mqttTransitionNeverLanded:
		for _, it := range items {
			if sess.custody.attemptNeverLanded(gen, it.nonce, out.Handle).freed {
				released = true
			}
		}
	case mqttTransitionRetired:
		for _, it := range items {
			sess.custody.attemptRetired(gen, it.nonce, out.Handle)
		}
	}
	sess.mu.Unlock()
	if released {
		sess.releaseDeferredAfterCustody()
	}
	return v
}

// settleLandedBatch settles every register of a landed batch in order, as the ladder settles its
// own landed write: the register is read back by its nonce (the batch's acknowledgement names its
// authority member, not a register), and the send state derived from what landed. A delivery whose
// read-back fails is settled from a re-read of its slot (settleBatchItemByReRead), never handed to
// a fresh ladder: the batch's write is that delivery's landed attempt.
//
// SETTLEMENT, NOT FRESH WORK: it runs to the end whatever life says, and writes nothing beyond what
// settling a landing writes; only a repeated re-read stops with life.
//
// Session lock NOT held on entry.
func (sess *mqttSession) settleLandedBatch(c *client, gen string, items []*mqttBatchAdmission, life *mqttDeliveryLifecycle) {
	for _, it := range items {
		seq, err := sess.landedRegisterSeq(it.subject, it.nonce)
		if err != nil {
			it.stored = sess.settleBatchItemByReRead(c, gen, it, life)
			it.done = true
			continue
		}
		it.stored = sess.settleLandedRegister(c, mqttLandedRegister{gen: gen, pi: it.pi, jsDur: it.jsDur,
			sseq: it.sseq, regSeq: seq, nonce: it.nonce, lin: it.rec.Lin, qos: it.rec.QoS}, it.subject, false)
		it.done = true
	}
}

// settleBatchItemByReRead settles a landed batch item whose register could not be read back as its
// live register: unreadable, ended by a withdrawal or by its own cancellation's tombstone, or
// replaced. The batch WROTE this allocation's register, so the item is past the point where the
// ladder's entry check could release it as unwritten (releaseCancelledReservation); and it may have
// been cancelled or displaced since, so nothing may be admitted for it afresh. What it may conclude
// is only what the landing left, attributed by its nonce: the subject the batch wrote is re-read and
// classified as the ladder classifies; a record of its own nonce is settled by the ladder's adopt arm
// (settleOwnLandedRegister), and a definite other outcome takes the ladder's exhaustion exit. A read
// that does not resolve is read again, as the ladder would, while the delivery callback lasts:
// abandoning a live delivery the store still holds would let its re-offer reach the client behind
// the deliveries after it.
//
// The exhaustion exit leaves the durable register, marker and exchange untouched. A live item takes
// its abandonment. An item whose cancellation is known keeps its void verdict and, because this
// batch WROTE its register, queues a withdrawal retry for the custody dispatcher under the admitting
// connection's licence: an exchange left at Publish would otherwise keep its source-consumer hold
// and its custody charge until a recovery withdrawal. The retry withdraws only after re-verifying
// the same allocation and lineage, a withdrawable Publish exchange, the allocation's unsent marker
// and the deciding entitlement, so an absent subject, a successor or a transmitted PUBLISH is
// refused there and the retry retires.
//
// Session lock NOT held on entry.
func (sess *mqttSession) settleBatchItemByReRead(c *client, gen string, it *mqttBatchAdmission, life *mqttDeliveryLifecycle) bool {
	if h := mqttTestAdmissionBatchReReadHook.Get(); h != nil {
		h(sess, it.nonce)
	}
	for attempt := 0; attempt < mqttInflightStoreAttempts; attempt++ {
		if attempt > 0 && life.over() {
			break
		}
		cur, smsg, lerr := sess.asm.loadInflightRecord(it.subject)
		if lerr != nil {
			continue
		}
		obs := mqttSlotObservation{
			occupant:             cur,
			subjectNamesOccupant: mqttInflightRecordMatchesSubject(cur, it.subject),
		}
		if smsg == nil {
			obs.resp = mqttSlotSubjectAbsent
		} else {
			obs.resp, obs.seq = mqttSlotSubjectPresent, smsg.Sequence
		}
		v := mqttClassifyInflightSlot(obs, mqttAllocationIntent{pi: it.pi, dur: it.jsDur, sseq: it.sseq, nonce: it.nonce})
		if v.disposition == mqttSlotDispAdoptLandedWrite {
			return sess.settleOwnLandedRegister(c, gen, it.pi, it.jsDur, it.sseq, it.nonce, it.subject, cur, smsg, false)
		}
		break
	}
	c.Warnf("MQTT: the admitted in-flight register for packet identifier %d of client %q could not be "+
		"read back as this delivery's; it is withheld until the source re-offers it", it.pi, sess.id)
	if sess.abandonInflightRegister(mqttLicenceOf(c), it.pi, it.jsDur, it.sseq, it.nonce) && it.rec != nil {
		sess.recordWithdrawOwedUnlessPending(gen, it.subject, it.nonce, it.rec.Lin, mqttLicenceOf(c))
	}
	return false
}
