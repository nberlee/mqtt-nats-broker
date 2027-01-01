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

// The QoS 1 fast path and drains (docs/ARCHITECTURE.md, "The QoS 1 fast path", drains). A drain
// record never names a fast delivery: the QoS 1 checkpoint is the only durable owner of every
// attempted fast allocation, before, during and after a drain. What a drain needs from the fast
// path is the FAST-HELD question (fastHeldDurableLocked / fastHeldSourceLocked), folded into the
// drain side's two restriction predicates so every drain decision that would acknowledge a source
// away, remove a drain or delete its consumer inherits it; and what the fast path needs from the
// drains is fresh admission's question here.

package mqtt

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"time"
	"weak"
)

// fastDrainNamesDurableLocked is FRESH ADMISSION's question: does a drain the record may name stand
// on durable (a packet's coverage fence, a consumer a SUBSCRIBE packet is creating, an active drain,
// or a retained adoption of a re-SUBSCRIBE whose membership save has not landed)? A fresh fast
// allocation on such a durable waits: the offer is withheld (fastAdmissionBlockedLocked), and the
// release of the last blocker re-offers it (releaseFastWithheld). An ordinary QoS 1 delivery never
// takes a register instead.
//
// Session lock held on entry.
func (sess *mqttSession) fastDrainNamesDurableLocked(durable string) bool {
	if sess.fastFence[durable] > 0 {
		return true // a packet is covering it before draining it
	}
	if sess.subPacketPreDurables != nil && !sess.subPacketPreDurables[durable] {
		return true // a consumer a SUBSCRIBE packet is creating: tentative until its membership commits
	}
	for _, d := range sess.drains {
		if d != nil && d.cc != nil && d.cc.Durable == durable {
			return true
		}
	}
	for _, d := range sess.adoptedDrains {
		if d != nil && d.cc != nil && d.cc.Durable == durable {
			return true
		}
	}
	return false
}

// fastHeldDurableLocked reports whether an ordinary delivery's record names durable: a resident fast
// allocation of it, a Fast Hold standing for one of its frames, a fast settlement still confirming one of
// its sources, or an entry of the QoS 2 window. While it does, no drain over the durable may acknowledge one of its sources away, be
// removed or retired, or have its consumer deleted: the durable is the route that record's
// resend needs.
//
// Session lock held on entry.
func (sess *mqttSession) fastHeldDurableLocked(durable string) bool {
	if sess.fastRecoveryNamesLocked(durable, 0) {
		return true // an accepted checkpoint entry a resume could not install yet
	}
	if sess.win != nil && sess.win.t.holdsDurable(durable) {
		return true
	}
	for _, ack := range sess.pendingPublish {
		if ack == nil {
			continue
		}
		if (ack.kind == mqttPendingFast && ack.jsDur == durable) || (ack.fastHold && ack.holdSrc == durable) {
			return true
		}
	}
	for k := range sess.fastSettling {
		if k.jsDur == durable {
			return true
		}
	}
	return false
}

// fastHeldSourceLocked reports whether an ordinary delivery's record names source (durable, sseq): a
// resident fast allocation of it, a settlement still confirming it, or an entry of the QoS 2 window. A Fast Hold names no sequence, so it holds
// the durable (fastHeldDurableLocked), not a source.
//
// Session lock held on entry.
func (sess *mqttSession) fastHeldSourceLocked(durable string, sseq uint64) bool {
	if _, ok := sess.fastSettling[mqttDeferredKey{jsDur: durable, sseq: sseq}]; ok {
		return true
	}
	if sess.fastRecoveryNamesLocked(durable, sseq) || sess.windowHoldsSourceLocked(durable, sseq) {
		return true
	}
	if pi, _ := sess.cpending.lookup(durable, sseq); pi != 0 {
		if ack := sess.pendingPublish[pi]; ack != nil && ack.kind == mqttPendingFast {
			return true
		}
	}
	return false
}

// drainAckWaitLocked is the AckWait of the consumer an active drain or retained adoption keeps on
// durable, or 0.
//
// Session lock held on entry.
func (sess *mqttSession) drainAckWaitLocked(durable string) time.Duration {
	for _, d := range sess.drains {
		if d != nil && d.cc != nil && d.cc.Durable == durable && d.cc.AckWait > 0 {
			return d.cc.AckWait
		}
	}
	for _, d := range sess.adoptedDrains {
		if d != nil && d.cc != nil && d.cc.Durable == durable && d.cc.AckWait > 0 {
			return d.cc.AckWait
		}
	}
	return 0
}

// errMQTTFastCoverage: a packet could not establish that the QoS 1 checkpoint covers every frame
// of a durable it is about to drain, so it does not drain it.
var errMQTTFastCoverage = errors.New("the QoS 1 checkpoint could not be brought to cover the durable's sent frames")

// coverFastBeforeDrain is the COVERAGE GATE a packet passes before its membership change drains a
// durable with fast state (plan: docs/ARCHITECTURE.md, "The QoS 1 fast path", drains). The drain
// record never names a fast delivery, so before the record stops naming the subscription, the
// checkpoint must name every allocation of the durable a binding may have received:
//
//  1. the caller fences the durables (fenceFastDurablesLocked) in the same section that chose
//     them: no first frame of a fast allocation on them (beginSendLocked), fresh offers on them
//     are withheld;
//  2. wait, bounded by the write deadline, until no fast send section on them is open;
//  3. sample the consumed-frame revision R and land a snapshot by the writer's own write, then
//     require the writer's covered revision to reach R.
//
// A delivery of the QoS 2 window needs no such proof: its record lands before its PUBLISH, so what a
// binding may have received is named already. The fence keeps its unsent ones from being sent.
//
// Any failure is returned and the packet must not drain (it fails, membership unchanged). The
// fence stands until releaseFastFence, which the packet calls once its outcome is decided.
//
// Session lock NOT held on entry.
func (sess *mqttSession) coverFastBeforeDrain(durs []string) error {
	fenced := make(map[string]bool, len(durs))
	for _, d := range durs {
		fenced[d] = true
	}
	deadline := time.Now().Add(mqttWriteDeadline.Get())
	for {
		sess.mu.Lock()
		open := false
		for _, ack := range sess.pendingPublish {
			if ack != nil && ack.kind == mqttPendingFast && fenced[ack.jsDur] && ack.sendNonce != _EMPTY_ {
				open = true
				break
			}
		}
		sess.mu.Unlock()
		if !open {
			break
		}
		if time.Now().After(deadline) {
			return errMQTTFastCoverage
		}
		time.Sleep(time.Millisecond)
	}
	sess.mu.Lock()
	if sess.fastRestorePending {
		// The resume's restore has not read the accepted checkpoint yet and the writer is fenced
		// until it has: nothing here can prove coverage, so the packet fails.
		sess.mu.Unlock()
		return errMQTTFastCoverage
	}
	rev, w := sess.fastRev.Load(), sess.fastCk
	need := false
	for _, ack := range sess.pendingPublish {
		if ack != nil && ack.kind == mqttPendingFast && fenced[ack.jsDur] && ack.fast.attempted() {
			need = true
			break
		}
	}
	for _, d := range durs {
		// An accepted entry the recovery set still owes is one too: every snapshot carries it,
		// so the coverage write below names it like any resident delivery.
		need = need || sess.fastRecoveryNamesLocked(d, 0)
	}
	sess.mu.Unlock()
	if !need {
		return nil // nothing of these durables a binding may hold: nothing to cover
	}
	if h := mqttTestFastCoverageHook.Get(); h != nil {
		h(sess)
	}
	if err := sess.writeFastCheckpoint(); err != nil {
		return fmt.Errorf("%w: %v", errMQTTFastCoverage, err)
	}
	sess.mu.Lock()
	covered := w != nil && sess.fastCk == w && !w.stopped && w.covered >= rev
	sess.mu.Unlock()
	if !covered {
		return errMQTTFastCoverage
	}
	return nil
}

// fenceFastDurablesLocked fences durs for a packet that may drain them (coverFastBeforeDrain);
// releaseFastFence lifts it.
//
// Session lock held on entry.
func (sess *mqttSession) fenceFastDurablesLocked(durs []string) {
	if sess.fastFence == nil {
		sess.fastFence = make(map[string]int, len(durs))
	}
	for _, d := range durs {
		sess.fastFence[d]++
	}
}

// fastAdmissionBlockedLocked is whether a fresh fast allocation on durable must wait: a drain names
// it (fastDrainNamesDurableLocked), or the checkpoint is not this binding's to extend yet
// (fastCkFencedLocked). Every condition here has a release that calls kickFastWithheldReleaseLocked
// or releaseFastFence, so a withheld offer does not wait for AckWait once the last one ends.
//
// Session lock held on entry.
func (sess *mqttSession) fastAdmissionBlockedLocked(durable string) bool {
	return sess.fastDrainNamesDurableLocked(durable) || sess.fastCkFencedLocked()
}

// fastWithheldReleasableLocked is whether re-offering durable's withheld fast offers now could
// admit them: no blocker stands (fastAdmissionBlockedLocked) and its source verdict on this binding
// is not a standing Unsafe one, which a re-offer only meets again; that verdict ends at a judgment
// an AckWait re-offer starts (fastSourceVerdictLocked).
//
// Session lock held on entry.
func (sess *mqttSession) fastWithheldReleasableLocked(durable string) bool {
	if sess.fastAdmissionBlockedLocked(durable) {
		return false
	}
	v := sess.fastSources[durable]
	return v == nil || sess.c == nil || v.binding != weak.Make(sess.c) || v.state != mqttFastSourceUnsafe
}

// takeFastWithheldLocked consumes durable's withheld fast offers and returns their NAK subjects in
// source order, whether or not the session record references the durable yet (a fresh SUBSCRIBE's
// first offers arrive before its save, which deferredNaksLocked's ownership filter would leave to
// AckWait). Each marker is recorded as NAKed in flight, as deferredNaksLocked does, so no later pass
// NAKs it again and no later offer overtakes it.
//
// Session lock held on entry.
func (sess *mqttSession) takeFastWithheldLocked(durable string) []string {
	var keys []mqttDeferredKey
	for k := range sess.deferredFast {
		if _, withheld := sess.deferred[k]; k.jsDur == durable && withheld && !sess.abandonedMarkerLocked(k) {
			keys = append(keys, k)
		}
	}
	slices.SortFunc(keys, func(a, b mqttDeferredKey) int { return cmp.Compare(a.sseq, b.sseq) })
	naks := make([]string, 0, len(keys))
	for _, k := range keys {
		naks = append(naks, sess.takeMarkerLocked(k))
	}
	return naks
}

// kickFastWithheldReleaseLocked is called where a blocker of fresh fast admission ends (a SUBSCRIBE
// packet's tentative consumers settle, an adopted drain's retention is released, a resume's
// restore runs): the withheld fast offers of every durable no longer blocked are re-offered, off
// the caller's lock.
//
// Session lock held on entry.
func (sess *mqttSession) kickFastWithheldReleaseLocked() {
	if len(sess.deferredFast) > 0 {
		go sess.releaseFastWithheld()
	}
}

// releaseFastWithheld NAKs the withheld fast offers of every durable fresh fast admission is no
// longer blocked on, each durable's in source order. A durable still blocked keeps its offers: the
// release of its last blocker does the wake.
//
// Session lock NOT held on entry.
func (sess *mqttSession) releaseFastWithheld() {
	sess.mu.Lock()
	durs := make(map[string]struct{})
	for k := range sess.deferredFast {
		durs[k.jsDur] = struct{}{}
	}
	var naks []string
	for d := range durs {
		if sess.fastWithheldReleasableLocked(d) {
			naks = append(naks, sess.takeFastWithheldLocked(d)...)
		}
	}
	sess.mu.Unlock()
	for _, subj := range naks {
		sess.jsa.sendMsg(subj, AckNak)
	}
}

// mqttTestFastCoverageHook sees a coverage gate about to land its snapshot. Nil in production.
var mqttTestFastCoverageHook = new(mqttKnob[func(sess *mqttSession)])

// releaseFastFence lifts a packet's coverage fence on durs and re-offers the fresh offers it
// withheld.
//
// Session lock NOT held on entry.
func (sess *mqttSession) releaseFastFence(durs []string) {
	sess.mu.Lock()
	for _, d := range durs {
		if sess.fastFence == nil {
			break // the generation was discarded meanwhile, its fences with it
		}
		if sess.fastFence[d]--; sess.fastFence[d] <= 0 {
			delete(sess.fastFence, d)
		}
	}
	sess.kickWindowLocked(sess.win)
	naks := sess.deferredNaksLocked()
	sess.kickFastWithheldReleaseLocked() // what deferredNaksLocked's capacity or ownership left
	sess.mu.Unlock()
	for _, subj := range naks {
		sess.jsa.sendMsg(subj, AckNak)
	}
}

// wakeFastHeldDrains is the retirement trigger of a drain fast state kept alive: once nothing of
// the fast path names its durable any more (the last settlement ended, the last Fast Hold or
// restored allocation went), an empty committed drain over it is finished like any drain whose last
// claim completed (finishDrainIfEmpty), so its reference and consumer do not outlive the obligation.
//
// Session lock NOT held on entry.
func (sess *mqttSession) wakeFastHeldDrains() {
	sess.mu.Lock()
	c := sess.c
	var done []*mqttDrain
	if c != nil {
		// Every drain the record names, indexed for delivery or not (a failed install leaves one
		// out of drainByDur), and each at most once at a time: a second worker would read the
		// first one's unconfirmed omission mark as a landed one (finishDrainIfEmpty).
		for _, d := range sess.drains {
			if d == nil || d.cc == nil || d.staged || d.retired || d.removalMarked || d.fastWaking ||
				!d.retirable() || sess.durableRestrictedLocked(d.cc.Durable) {
				continue
			}
			d.fastWaking = true
			done = append(done, d)
		}
	}
	sess.mu.Unlock()
	for _, d := range done {
		go func(d *mqttDrain) {
			sess.finishDrainIfEmpty(c, d)
			sess.mu.Lock()
			d.fastWaking = false
			sess.mu.Unlock()
		}(d)
	}
}
