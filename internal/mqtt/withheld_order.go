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

// THE ORDER OF WITHHELD OFFERS (docs/ARCHITECTURE.md, "Withheld offers keep their durable's order").
// JetStream offers a durable's sources in publish order, and a fresh one this session withholds
// comes back later, by a NAK or at AckWait. Until it has come back, no later fresh source of its
// durable is allocated ahead of it ([MQTT-4.6.0-5], [MQTT-4.6.0-6]): the later one is withheld
// behind it.
//
// An offer has a PLACE in that order from the moment it is withheld until its re-offer is allocated
// or proven to be owed no delivery: as its withheld marker (sess.deferred), whatever withheld it,
// and, once a NAK asked for it, as a NAKed offer (deferredNaked). A place ends early, so that an
// offer that never comes back holds nothing for longer than it must:
//
//   - at the message's own expiry: from then on it is never delivered, whether or not the stream
//     still stores it, and an expired message is commonly gone from the stream by then, in which
//     case its NAK is answered by nothing at all;
//   - after the durable's AckWait, when JetStream re-offers a sequence that is still pending anyway.
//
// A SHARED GROUP'S SOURCE HAS NO PLACE: its re-offer may go to another member and never reach this
// session, and the specification orders no shared subscription.

package mqtt

import (
	"cmp"
	"encoding/binary"
	"math"
	"slices"
	"time"
)

// mqttWithheldRetry is how long a release pass waits where nothing else is due to run one, an offer
// being held behind markers that stand although there is capacity (a durable whose SUBSCRIBE is not saved
// yet), how long an offer whose admission was refused is left alone (noteAdmissionRefusedLocked), and how
// long after its NAK an offer that is not back is late (takeWithheldLocked).
const mqttWithheldRetry = time.Second

// mqttMessageExpiresAt is the moment from which mqttForwardExpiry reports a message stored at
// storeUnixNano with these properties expired, in Unix nanoseconds; 0 for one that never expires.
func mqttMessageExpiresAt(props []byte, storeUnixNano int64) int64 {
	off := mqttPropValueOffset(props, mqttPropMessageExpiry)
	if off < 0 {
		return 0
	}
	interval := int64(binary.BigEndian.Uint32(props[off:]))
	if interval == 0 {
		return 1 // expired on arrival, whatever its store time
	}
	if storeUnixNano <= 0 {
		return 0
	}
	return storeUnixNano + interval*int64(time.Second)
}

// mqttOfferExpiresAt is mqttMessageExpiresAt for an offer no callback decodes: its message as delivered,
// the first hdr bytes of it the header, and its reply.
func mqttOfferExpiresAt(rmsg []byte, hdr int, reply string) int64 {
	if hdr <= 0 || hdr > len(rmsg) {
		return 0
	}
	h := mqttParsePublishNATSHeader(rmsg[:hdr])
	if h == nil || len(h.props) == 0 {
		return 0
	}
	_, _, _, ts, _ := ackReplyInfo(reply)
	return mqttMessageExpiresAt(h.props, ts)
}

// withheldExpiredLocked reports whether withheld source k's message has expired, so its re-offer is
// owed no delivery and may never come.
//
// Session lock held on entry.
func (sess *mqttSession) withheldExpiredLocked(k mqttDeferredKey, now time.Time) bool {
	expires := sess.withheldExpires[k]
	return expires != 0 && now.UnixNano() >= expires
}

// noteWithheldExpiryLocked keeps when source k's message expires, for as long as something may give its
// offer a place (withheldExpiryKeptLocked): an allocation taken back (a cancellation, a drain's
// withdrawal, an abandonment) leaves a marker whose writer has no message to read it from. Entries of
// other sources are never read, only carried: they go when the map has doubled since that was last done.
//
// Session lock held on entry.
func (sess *mqttSession) noteWithheldExpiryLocked(k mqttDeferredKey, expires int64) {
	if expires == 0 {
		return
	}
	if sess.withheldExpires == nil || len(sess.withheldExpires) >= sess.withheldExpiresMax {
		kept := make(map[mqttDeferredKey]int64)
		for old, e := range sess.withheldExpires {
			if sess.withheldExpiryKeptLocked(old) {
				kept[old] = e
			}
		}
		sess.withheldExpires, sess.withheldExpiresMax = kept, 2*len(kept)+64
	}
	sess.withheldExpires[k] = expires
}

// withheldExpiryKeptLocked reports whether source k has a place, or may still be given one without its
// message being read again: it is allocated, its abandoned admission is undecided, or the QoS 1 recovery
// keeps its reply behind an earlier source. (What the recovery itself installs is never withdrawn: a
// predecessor may have sent it.)
//
// Session lock held on entry.
func (sess *mqttSession) withheldExpiryKeptLocked(k mqttDeferredKey) bool {
	if sess.withheldPlaceLocked(k) || sess.admissionContinuity[k] != nil {
		return true
	}
	if r := sess.fastRec; r != nil && r.orderReplies[k] != _EMPTY_ {
		return true
	}
	pi, _ := sess.cpending.lookup(k.jsDur, k.sseq)
	return pi != 0
}

// withheldPlaceLocked reports whether source k stands in its durable's order, as a marker or as a NAKed
// offer.
//
// Session lock held on entry.
func (sess *mqttSession) withheldPlaceLocked(k mqttDeferredKey) bool {
	_, marker := sess.deferred[k]
	_, naked := sess.deferredNaked[k]
	return marker || naked
}

// mqttOrderHold is what earlier offers of its durable hold an offer back. The zero value: none.
type mqttOrderHold struct {
	marker bool // one still withheld here, which a release pass can ask for
	fast   bool // one the fast path withheld, which the end of its condition asks for
	naked  bool // one NAKed and on its way back
}

func (h mqttOrderHold) held() bool { return h.marker || h.fast || h.naked }

// earlierWithheldLocked reports whether an earlier offer of durable dur still has its place ahead of
// sseq: a later one admitted first would overtake it.
//
// Session lock held on entry.
func (sess *mqttSession) earlierWithheldLocked(dur string, sseq uint64) bool {
	return sess.orderHoldLocked(dur, sseq).held()
}

// orderHoldLocked is earlierWithheldLocked, naming what the offer waits for.
//
// Session lock held on entry.
func (sess *mqttSession) orderHoldLocked(dur string, sseq uint64) (hold mqttOrderHold) {
	if len(sess.deferred) == 0 && len(sess.deferredNaked) == 0 || mqttIsSharedDurable(dur) {
		return hold
	}
	now := mqttExpiryNow()
	horizon := time.Now().Add(-sess.ackWaitForDurableLocked(dur))
	for k := range sess.deferred {
		if k.jsDur != dur || k.sseq >= sseq {
			continue
		}
		if at, ok := sess.deferredAt[k]; (ok && at.Before(horizon)) || sess.withheldExpiredLocked(k, now) {
			continue
		}
		if _, fast := sess.deferredFast[k]; fast {
			hold.fast = true
		} else {
			hold.marker = true
		}
	}
	for k, at := range sess.deferredNaked {
		if k.jsDur != dur {
			continue
		}
		if at.Before(horizon) || sess.withheldExpiredLocked(k, now) {
			delete(sess.deferredNaked, k)
			continue
		}
		hold.naked = hold.naked || k.sseq < sseq
	}
	return hold
}

// takeWithheldLocked consumes the withheld markers one release pass asks for and returns their NAK
// subjects, in ascending stream sequence so that the re-offers keep publication order: as many as
// capacity allows, and every expired one ahead of the last of them. An expired message is owed no
// delivery and may be gone, its NAK answered by nothing: asked for only so that a copy still stored
// is discarded, it takes no unit from one that is owed. Every pass over the session selects here, so an
// offer is asked for once. skip, when set, names the markers this pass leaves alone.
//
// What would only be withheld again is left: everything under receipt pressure, whose end runs a pass;
// an offer the fast path withheld while that condition stands (fastWithheldReleasableLocked), whose end
// asks for it; one whose admission was refused, until its retry is due (noteAdmissionRefusedLocked); and
// what waits behind either, which its return asks for. So is what waits behind an offer on its way, once
// that one is LATE, NAKed more than mqttWithheldRetry ago: until then the next offers are asked for, to
// follow it closely, and from then on they would only come back to wait for it again, once per pass.
//
// rest reports a marker passed over for a reason that need not end with an event.
//
// Session lock held on entry.
func (sess *mqttSession) takeWithheldLocked(capacity int, skip func(mqttDeferredKey) bool) (subjects []string, rest bool) {
	if len(sess.deferred) == 0 || capacity <= 0 || sess.receiptPressureLocked(time.Now()) {
		return nil, false
	}
	now := mqttExpiryNow()
	blocked := make(map[string]uint64) // per durable, the first offer that later ones are left behind
	block := func(k mqttDeferredKey) {
		if first, ok := blocked[k.jsDur]; !ok || k.sseq < first {
			blocked[k.jsDur] = k.sseq
		}
	}
	for k, at := range sess.deferredNaked {
		out := time.Since(at)
		if out > mqttWithheldRetry && out < sess.ackWaitForDurableLocked(k.jsDur) && !sess.withheldExpiredLocked(k, now) {
			block(k)
		}
	}
	all := make([]mqttDeferredKey, 0, len(sess.deferred))
	for k := range sess.deferred {
		if sess.abandonedMarkerLocked(k) {
			continue // the abandonment's alone (session_abandon.go)
		}
		_, fast := sess.deferredFast[k]
		wait := time.Until(sess.deferredRefused[k])
		if wait > 0 {
			sess.wakeWithheldInLocked(wait)
		}
		if (wait > 0 || fast && !sess.fastWithheldReleasableLocked(k.jsDur)) && !sess.withheldExpiredLocked(k, now) {
			if !sess.markerLapsedLocked(k) {
				block(k)
			}
			continue
		}
		if skip == nil || !skip(k) {
			all = append(all, k)
		}
	}
	slices.SortFunc(all, func(a, b mqttDeferredKey) int { return cmp.Compare(a.sseq, b.sseq) })
	// Only markers of durables the record references (markerOwnedLocked). The others are
	// skipped, and kept while their membership may only be tentatively removed: a definite
	// save failure restoring it must find them.
	own := sess.markerOwnershipLocked()
	asked := 0 // of the QoS 2 window's room, by this pass
	for _, k := range all {
		if first, ok := blocked[k.jsDur]; ok && k.sseq > first {
			continue
		}
		if sess.deferredFast[k] && !sess.withheldExpiredLocked(k, now) {
			if !sess.windowReadyLocked(k.jsDur, k.sseq, asked) {
				block(k) // it would only be withheld again: the landing that makes room asks for it
				continue
			}
			asked += mqttQoS2WindowEntryWorstCase(len(k.jsDur))
		}
		if !sess.markerOwnedLocked(&own, k) {
			rest = true
			continue
		}
		if !sess.withheldExpiredLocked(k, now) {
			if capacity == 0 {
				return subjects, true
			}
			capacity--
		}
		subjects = append(subjects, sess.takeMarkerLocked(k))
	}
	return subjects, rest
}

// noteAdmissionRefusedLocked tags withheld source (dur, sseq) as one whose admission ended without its
// register: whatever refused it may refuse it again at once, and the end of that admission's own custody
// is itself a release pass. No pass asks for the source, nor for what waits behind it, before
// mqttWithheldRetry, or the two would repeat the refusal at round-trip speed. A shared offer is not
// tagged: its NAK may bring it to a member that can admit it.
//
// Session lock held on entry.
func (sess *mqttSession) noteAdmissionRefusedLocked(dur string, sseq uint64) {
	if mqttIsSharedDurable(dur) {
		return
	}
	if sess.deferredRefused == nil {
		sess.deferredRefused = make(map[mqttDeferredKey]time.Time)
	}
	sess.deferredRefused[mqttDeferredKey{dur, sseq}] = time.Now().Add(mqttWithheldRetry)
	sess.wakeWithheldInLocked(mqttWithheldRetry)
}

// markerLapsedLocked reports whether withheld marker k has stood for its durable's AckWait, after which
// it orders nothing (orderHoldLocked).
//
// Session lock held on entry.
func (sess *mqttSession) markerLapsedLocked(k mqttDeferredKey) bool {
	at, ok := sess.deferredAt[k]
	return ok && at.Before(time.Now().Add(-sess.ackWaitForDurableLocked(k.jsDur)))
}

// takeMarkerLocked consumes withheld marker k for the NAK the caller owes, and returns its subject.
// The offer keeps its place as a NAKed one.
//
// Session lock held on entry.
func (sess *mqttSession) takeMarkerLocked(k mqttDeferredKey) string {
	subject := sess.deferred[k]
	sess.noteDeferredNakedLocked(k)
	return subject
}

// dropMarkerLocked removes withheld marker k with everything that tags it, and its place with it.
//
// Session lock held on entry.
func (sess *mqttSession) dropMarkerLocked(k mqttDeferredKey) {
	delete(sess.deferred, k)
	delete(sess.deferredLate, k)
	delete(sess.deferredFast, k)
	delete(sess.deferredRefused, k)
}

// noteDeferredNakedLocked records that withheld source k is on its way back: until its re-offer reaches
// a callback, a later source of its durable waits behind it. Its marker goes here, whoever sends the
// NAK: beside a NAKed offer it would have a release pass ask for the source a second time. A source this
// session settled gets no place, as in recordWithheldAttemptLocked: a recovery can keep the reply of one,
// or see it settled meanwhile. The caller's NAK is its own to send.
//
// Session lock held on entry.
func (sess *mqttSession) noteDeferredNakedLocked(k mqttDeferredKey) {
	sess.dropMarkerLocked(k)
	if mqttIsSharedDurable(k.jsDur) || sess.sourceSettledHereLocked(k.jsDur, k.sseq) {
		return
	}
	now := time.Now()
	if sess.deferredNaked == nil {
		sess.deferredNaked = make(map[mqttDeferredKey]time.Time)
	}
	// Entries past their durable's AckWait no longer order anything (orderHoldLocked): swept
	// here, so a re-offer that never comes (a removed message) leaves nothing behind.
	for old, at := range sess.deferredNaked {
		if at.Before(now.Add(-sess.ackWaitForDurableLocked(old.jsDur))) {
			delete(sess.deferredNaked, old)
		}
	}
	sess.deferredNaked[k] = now
	sess.wakeAtPlaceEndLocked(k, now)
}

// spendNakedMarkerLocked ends source (dur, sseq)'s place when it is owed no first transmission on this
// binding: denied, acknowledged on any path (recordAckedSourceLocked), or already past one, its
// re-offer going to the owner of what is left of its exchange. The offers withheld behind it are
// re-offered now, not at AckWait, their NAKs sent off the lock and off the caller's path.
//
// Session lock held on entry.
func (sess *mqttSession) spendNakedMarkerLocked(dur string, sseq uint64) {
	k := mqttDeferredKey{jsDur: dur, sseq: sseq}
	_, naked := sess.deferredNaked[k]
	if _, marker := sess.deferred[k]; !naked && !marker {
		return
	}
	delete(sess.deferredNaked, k)
	sess.dropMarkerLocked(k)
	sess.releaseWithheldLocked()
}

// orderHeldRun moves each offer of one callback's run that has a place in its durable's order ahead of
// the later sources the run holds. The re-offer a NAK asked for is queued behind later offers already on
// their way. Taken as they arrived, those would be withheld behind it although the run holds both, and
// would end the callback's batch there and wait for another. Every other offer keeps its position: one of
// an exchange that stands, or of a source already settled, follows what the callback collected before it.
//
// Session lock NOT held on entry.
func (sess *mqttSession) orderHeldRun(run []mqttHeldOffer) {
	if len(run) < 2 {
		return
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	for i := 1; i < len(run); i++ {
		dur, sseq, shared, _ := mqttSourceAckScope(run[i].reply)
		if shared {
			return // the whole run is one durable's
		}
		k := mqttDeferredKey{dur, sseq}
		_, naked := sess.deferredNaked[k]
		if _, marker := sess.deferred[k]; !naked && !marker {
			continue
		}
		to := slices.IndexFunc(run[:i], func(h mqttHeldOffer) bool {
			_, s, _, _ := mqttSourceAckScope(h.reply)
			return s > sseq
		})
		if to >= 0 {
			back := run[i]
			copy(run[to+1:i+1], run[to:i])
			run[to] = back
		}
	}
}

// releaseBehindReturnedLocked runs where NAKed offer (dur, sseq) came back and an exchange owns its
// source. NAKs of one durable can reach JetStream in another order than they were selected in, and
// then a later offer comes back first and is withheld behind the earlier one. Once none on its way is
// ahead of the first of those they are asked for, or they would wait for the client's next
// acknowledgement with capacity to spare.
//
// Session lock held on entry.
func (sess *mqttSession) releaseBehindReturnedLocked(dur string, sseq uint64) {
	first := uint64(math.MaxUint64)
	for k := range sess.deferred {
		if k.jsDur == dur && k.sseq > sseq {
			first = min(first, k.sseq)
		}
	}
	if first == math.MaxUint64 || sess.earlierWithheldLocked(dur, first) {
		return
	}
	sess.releaseWithheldLocked()
}

// releaseWithheldLocked NAKs what deferredNaksLocked selects, off the lock and off the caller's path.
//
// Session lock held on entry.
func (sess *mqttSession) releaseWithheldLocked() {
	sess.sendDeferredNaksAsync(sess.deferredNaksLocked())
}

// sendDeferredNaksAsync is sendDeferredNaks for a caller holding the session lock.
func (sess *mqttSession) sendDeferredNaksAsync(subjects []string) {
	if len(subjects) != 0 {
		go sess.sendDeferredNaks(subjects)
	}
}

// sendDeferredNaks NAKs subjects deferredNaksLocked returned. Session lock NOT held.
func (sess *mqttSession) sendDeferredNaks(subjects []string) {
	for _, subj := range subjects {
		sess.jsa.sendMsg(subj, AckNak)
	}
}

// ---------------------------------------------------------------------------
// Release passes no event runs
// ---------------------------------------------------------------------------

// mqttWithheldWake is one scheduled release pass. Its callback acts only while it is still the
// session's (sess.withheldWake): Stop does not reach one that already started and waits for the lock.
type mqttWithheldWake struct {
	at    time.Time
	timer *time.Timer
}

// wakeWithheldInLocked has a release pass run after d, or sooner where one is due sooner: for a
// change that is not an event, and that a held offer waits for (a place ending of itself, the end of
// receipt pressure, capacity beside a standing marker). One timer a session.
//
// Session lock held on entry.
func (sess *mqttSession) wakeWithheldInLocked(d time.Duration) {
	at := time.Now().Add(d)
	if sess.withheldWake != nil && !at.Before(sess.withheldWake.at) {
		return
	}
	sess.stopWithheldWakeLocked()
	wake := &mqttWithheldWake{at: at}
	wake.timer = time.AfterFunc(d, func() { sess.wakeWithheld(wake) })
	sess.withheldWake = wake
}

// stopWithheldWakeLocked withdraws the scheduled pass: a sooner one replaces it, or its object is
// abandoned or serves another generation.
//
// Session lock held on entry.
func (sess *mqttSession) stopWithheldWakeLocked() {
	if sess.withheldWake != nil {
		sess.withheldWake.timer.Stop()
		sess.withheldWake = nil
	}
}

// wakeAtPlaceEndLocked has a pass run when the place of offer k ends of itself: at its message's expiry
// or an AckWait after since, whichever is first. For an offer no freed slot asks for, NAKed or withheld by
// the fast path: nothing need arrive then, and what waits behind it is left alone meanwhile.
//
// Session lock held on entry.
func (sess *mqttSession) wakeAtPlaceEndLocked(k mqttDeferredKey, since time.Time) {
	d := time.Until(since.Add(sess.ackWaitForDurableLocked(k.jsDur)))
	if expires := sess.withheldExpires[k]; expires != 0 {
		d = min(d, time.Duration(expires-mqttExpiryNow().UnixNano()))
	}
	if d > 0 {
		sess.wakeWithheldInLocked(d)
	}
}

// wakeWithheld is the timer's release pass, and arms the next one still owed. A detached session's
// next pass is its resume, which arms the timer again (resendPendingRedelivery).
//
// Session lock NOT held on entry.
func (sess *mqttSession) wakeWithheld(wake *mqttWithheldWake) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if sess.withheldWake != wake {
		return
	}
	sess.withheldWake = nil
	if sess.c == nil || sess.abandoned {
		return
	}
	if now := time.Now(); sess.receiptPressureLocked(now) {
		sess.wakeWithheldInLocked(sess.receiptPressureUntil.Sub(now))
		return
	}
	hints := sess.takeRestoredHintsLocked()
	naks, rest := sess.takeWithheldLocked(sess.capacityAvailableLocked(), nil)
	sess.sendDeferredNaksAsync(append(hints, naks...))
	if rest {
		sess.wakeWithheldInLocked(mqttWithheldRetry)
	}
	for k, at := range sess.deferredNaked {
		sess.wakeAtPlaceEndLocked(k, at)
	}
	for k := range sess.deferredFast {
		sess.wakeAtPlaceEndLocked(k, sess.deferredAt[k])
	}
}
