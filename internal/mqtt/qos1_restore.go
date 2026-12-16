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
	// THE OLD BINDING'S REPLIES, kept as hints only: a same-process resume knows the reply each of its
	// fast allocations was last offered under, and a NAK on it brings the re-offer now instead of at
	// AckWait. Nothing else of the discarded entry is adopted.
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
	sess.maybeCompleteFastRecoveryLocked()
	sess.fastNakHints = nil
	for k, subj := range hints {
		// Only for an allocation this resume actually installed for the same source.
		if pi, _ := sess.cpending.lookup(k.jsDur, k.sseq); pi != 0 && mqttRestoredUntransmitted(sess.pendingPublish[pi]) {
			if sess.fastNakHints == nil {
				sess.fastNakHints = make(map[mqttDeferredKey]string)
			}
			sess.fastNakHints[k] = subj
		}
	}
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
	ci, err := sess.jsa.lookupConsumer(mqttInflightSourceStream(dur), dur)
	deleted := err != nil && !isErrorOtherThan(err, JSConsumerNotFoundErr)
	if err != nil && !deleted {
		return
	}
	var floor uint64
	if ci != nil {
		floor = ci.AckFloor.Stream
	}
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
	sess.mu.Unlock()
	sess.wakeFastHeldDrains()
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
