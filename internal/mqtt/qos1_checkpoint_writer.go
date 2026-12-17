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

// The QoS 1 checkpoint's writer: only the current open tenure of a serving generation advances its
// generation's checkpoint, by expected-sequence writes from a base attributed to its own tenure,
// within the measured budget of one write per sending dispatch callback plus a coalesced idle flush.

package mqtt

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// mqttQoS1CheckpointIdleInterval spaces the idle flushes: a burst of settlements, hold changes or
// failed writes costs at most one write per interval, never one per PUBACK.
const mqttQoS1CheckpointIdleInterval = 50 * time.Millisecond

// mqttQoS1CheckpointWriteAttempts bounds one write's conflict re-reads under its own tenure.
const mqttQoS1CheckpointWriteAttempts = 4

// mqttQoS1CkWriter is a session's checkpoint writer state. Every field is guarded by sess.mu, and
// snapshot+write runs under writeMu so writes land in snapshot order.
type mqttQoS1CkWriter struct {
	writeMu sync.Mutex
	// tenure and gen are the accepted entitlement the writer writes for; a new acceptance resets
	// the writer, and nothing else changes them.
	tenure, gen string
	// base is the sequence of the writer's last confirmed write, or 0 until its first base is read
	// from a checkpoint showing its own tenure, open.
	base uint64
	// stopped: the writer saw another tenure, a closed or malformed checkpoint; it never writes
	// again for this tenure, and fast admission is closed for it.
	stopped bool
	// ended is the consumed-frame revision (sess.fastRev) every ENDED dispatch callback reached;
	// covered is the revision the last LANDED snapshot captured. A new fast licence is minted only
	// while covered >= ended.
	ended, covered uint64
	// dirty: a change other than a send is not yet in a landed snapshot (idle flush). changes
	// counts those changes, so a snapshot taken before one cannot clear the flag by landing after
	// it.
	dirty   bool
	changes uint64
	// unread: the writer's last read of the checkpoint returned no answer, so its base is unknown
	// and an earlier write of its own may or may not have landed. Fast admission stays closed until
	// a snapshot lands (fastCkLanded clears it).
	unread bool
	// landed is the worst-case size of each entry of the last landed snapshot (or, until the
	// writer's first landing, of the checkpoint its acceptance carried), by identifier: bytes stay
	// reserved until a landed snapshot omits them.
	landed map[uint16]int
	// inflight is the worst-case size of each entry of every snapshot taken since the last landing:
	// any of them may still land, so their bytes stay reserved until a landing replaces them.
	inflight map[uint16]int
	// retrying: the retrier goroutine runs.
	retrying bool
}

// errMQTTQoS1CheckpointWriterFenced: the writer may not snapshot while a resume's restore has not
// read the stored checkpoint, the only copy of entries not installed yet.
var errMQTTQoS1CheckpointWriterFenced = errors.New("the QoS 1 checkpoint writer is fenced until the resume restored its checkpoint")

// fastCkWriterLocked is the session's writer for its current accepted entitlement, reset when a new
// acceptance installed another tenure.
//
// Session lock held on entry.
func (sess *mqttSession) fastCkWriterLocked() *mqttQoS1CkWriter {
	// A NEW WRITER PER ENTITLEMENT, never a reset in place: a write or a retrier of the old one may
	// hold its writeMu, and every staleness check compares the writer's identity.
	w := sess.fastCk
	if w == nil || (sess.boundEntOK && (w.tenure != sess.boundEnt.Tenure || w.gen != sess.boundEnt.Gen)) {
		w = &mqttQoS1CkWriter{}
		if sess.boundEntOK {
			w.tenure, w.gen = sess.boundEnt.Tenure, sess.boundEnt.Gen
		}
		sess.fastCk = w
	}
	return w
}

// mqttQoS1CkEntryOf is the checkpoint entry a pending entry serializes to, and whether it has one:
// an allocation possibly on the wire (a frame consumed on this binding, or restored as attempted by
// a predecessor) as open, a Fast Hold as hold. A fresh allocation has none.
func mqttQoS1CkEntryOf(pi uint16, ack *mqttPending) (mqttQoS1CheckpointEntry, bool) {
	switch {
	case ack == nil || ack.fast == nil:
		return mqttQoS1CheckpointEntry{}, false
	case ack.fastHold:
		return mqttQoS1CheckpointEntry{D: mqttQoS1CkHold, P: pi, N: ack.regNonce}, true
	case ack.kind == mqttPendingFast && ack.fast.attempted():
		return mqttQoS1CheckpointEntry{D: mqttQoS1CkOpen, P: pi, N: ack.regNonce, U: ack.jsDur, Q: ack.sseq,
			R: ack.fast.checkpointDseq()}, true
	}
	return mqttQoS1CheckpointEntry{}, false
}

// fastCkSnapshotLocked is the snapshot a write carries: every possibly-attempted fast allocation and
// Fast Hold of the session.
//
// Session lock held on entry.
func (sess *mqttSession) fastCkSnapshotLocked() []mqttQoS1CheckpointEntry {
	var out []mqttQoS1CheckpointEntry
	// FIRST every record the recovery set owes and no resident projection carries (qos1_recovery_set.go):
	// Blocked as open, Held as hold, until each is installed, proven or dropped, so no write replaces
	// the only stored copy of it.
	type src struct {
		u string
		q uint64
	}
	var byPI map[uint16]bool
	var bySrc map[src]bool
	var owned map[string]bool // the old sections records name as their own
	sess.recEach(func(rec *mqttRecEntry) {
		if rec.oldSection != _EMPTY_ {
			if owned == nil {
				owned = map[string]bool{}
			}
			owned[rec.oldSection] = true
		}
		if !rec.owed() {
			return
		}
		if byPI == nil {
			byPI, bySrc = map[uint16]bool{}, map[src]bool{}
		}
		e := rec.e
		if rec.state == mqttRecHeld {
			e = mqttQoS1CheckpointEntry{D: mqttQoS1CkHold, P: e.P, N: e.N}
		}
		out = append(out, e)
		byPI[e.P] = true
		bySrc[src{rec.e.U, rec.e.Q}] = true
	})
	// THEN the session's own: an old section a record names is that record (already emitted); one
	// colliding with an owed record at the identifier or the source is an old frame no accepted
	// checkpoint covered (the pre-checkpoint residual), never serialized over it.
	for pi, ack := range sess.pendingPublish {
		e, ok := mqttQoS1CkEntryOf(pi, ack)
		if !ok || byPI[pi] || (ack.sendNonce != _EMPTY_ && owned[ack.sendNonce]) {
			continue
		}
		if e.D == mqttQoS1CkOpen && bySrc[src{e.U, e.Q}] {
			continue
		}
		// A proven entry's own projection is still resident only while a section holds it, and that
		// section may have put a frame of it on the wire already: it is serialized like any other
		// until the section's end removes it (never sent) or hands it off (sent; its PUBACK settles).
		out = append(out, e)
	}
	return out
}

// fastCkReservationLocked is the bytes the next checkpoint may need: the worst-case size of every
// entry of the last landed snapshot, of every current possibly-attempted allocation and Fast Hold,
// and of every fast allocation holding a licence whose frame is not yet consumed, each counted once,
// plus the body's frame. Bytes a settlement frees are reusable only once a landed snapshot omits
// them, so whatever the last landed checkpoint and the session's current state can restore together
// always fits under the bound.
//
// Session lock held on entry.
func (sess *mqttSession) fastCkReservationLocked(w *mqttQoS1CkWriter) int {
	seen := make(map[uint16]int, len(w.landed))
	for pi, n := range w.landed {
		seen[pi] = n
	}
	for pi, n := range w.inflight {
		if n > seen[pi] {
			seen[pi] = n
		}
	}
	for pi, ack := range sess.pendingPublish {
		if ack == nil || ack.fast == nil {
			continue
		}
		if n := mqttQoS1CheckpointEntryWorstCase(len(ack.jsDur)); n > seen[pi] {
			seen[pi] = n
		}
	}
	sess.recEach(func(rec *mqttRecEntry) {
		if n := mqttQoS1CheckpointEntryWorstCase(len(rec.e.U)); rec.owed() && n > seen[rec.e.P] {
			seen[rec.e.P] = n
		}
	})
	total := mqttQoS1CheckpointFrameBytes(len(w.tenure))
	for _, n := range seen {
		total += n
	}
	return total
}

// fastCkAdmitsLocked reports whether the writer admits fast licences now: it writes for the
// connection's tenure, is not stopped, its last read was answered, every ended callback's consumed
// frames are covered by a
// landed snapshot, and the reservation stays under the bound with extra more bytes (a new
// allocation's worst case, or 0 for an allocation already resident and so already reserved).
//
// Session lock held on entry.
func (sess *mqttSession) fastCkAdmitsLocked(extra int) bool {
	w := sess.fastCkWriterLocked()
	if !sess.boundEntOK || w.stopped || w.unread || w.covered < w.ended {
		return false
	}
	return sess.fastCkReservationLocked(w)+extra <= mqttQoS1CheckpointMaxBytes
}

// markFastCheckpointDirty records a change that is not a send (a settlement, a Fast Hold, a release)
// and starts the idle flush.
//
// Session lock held on entry.
func (sess *mqttSession) markFastCheckpointDirtyLocked() {
	w := sess.fastCkWriterLocked()
	w.dirty = true
	w.changes++
	sess.kickFastCkRetrierLocked(w)
}

// checkpointAtCallbackBoundary is a sending dispatch callback's write: its consumed frames become
// ENDED (no new licence until a landed snapshot covers them), and it writes the snapshot now, once,
// whatever number of offers it carried. A write that does not land leaves admission closed and the
// retrier writing.
//
// Session lock NOT held on entry.
func (sess *mqttSession) checkpointAtCallbackBoundary(life *mqttDeliveryLifecycle) {
	over := life.over() // takes sess.mu itself: asked before the section below
	sess.mu.Lock()
	w := sess.fastCkWriterLocked()
	if rev := sess.fastRev.Load(); rev > w.ended {
		w.ended = rev
	}
	if over {
		// A retiring incarnation's callback starts no JetStream work of its own: the write is the
		// retrier's, and admission stays closed until it lands.
		sess.kickFastCkRetrierLocked(w)
		sess.mu.Unlock()
		return
	}
	sess.mu.Unlock()
	if err := sess.writeFastCheckpoint(); err != nil {
		sess.mu.Lock()
		sess.kickFastCkRetrierLocked(sess.fastCkWriterLocked())
		sess.mu.Unlock()
	}
}

var errMQTTQoS1CheckpointWriterStopped = errors.New("the QoS 1 checkpoint writer is stopped for its tenure")

// writeFastCheckpoint takes a snapshot and writes it with the writer's base. A conflict or an
// ambiguous result re-reads: under the writer's own tenure, open, the read sequence is the base (an
// earlier write of its own may have landed; equal bytes adopt it); another tenure, closed or
// malformed stops the writer for good and closes fast admission; an unread result keeps admission
// closed and is returned for the retrier.
//
// Session lock NOT held on entry.
// mqttTestFastCkScanHook sees a checkpoint write between sampling the consumed-frame revision and
// scanning the snapshot, with the session lock held. Nil in production.
var mqttTestFastCkScanHook = new(mqttKnob[func(sess *mqttSession)])

func (sess *mqttSession) writeFastCheckpoint() error {
	sess.mu.Lock()
	w := sess.fastCkWriterLocked()
	sess.mu.Unlock()
	w.writeMu.Lock()
	defer w.writeMu.Unlock()

	for attempt := 0; attempt < mqttQoS1CheckpointWriteAttempts; attempt++ {
		sess.mu.Lock()
		if sess.fastCk != w || w.stopped || !sess.boundEntOK {
			sess.mu.Unlock()
			return errMQTTQoS1CheckpointWriterStopped
		}
		if sess.fastRestorePending {
			// FENCED until the resume's restore ran: the stored checkpoint is the only copy of the
			// entries it has not read yet, so no snapshot replaces it; the caller gets an answer at
			// once (a coverage gate fails its packet, a pre-accept flush leaves the stored bytes for
			// the acceptance). Afterwards every snapshot carries the recovery set's records.
			sess.mu.Unlock()
			return errMQTTQoS1CheckpointWriterFenced
		}
		// THE REVISION IS SAMPLED BEFORE THE SCAN: a frame consumed in between is then in the
		// snapshot without being credited, never credited without being in it.
		rev := sess.fastRev.Load()
		if h := mqttTestFastCkScanHook.Get(); h != nil {
			h(sess)
		}
		entries := sess.fastCkSnapshotLocked()
		chg, tenure, gen, base := w.changes, w.tenure, w.gen, w.base
		if w.inflight == nil {
			w.inflight = make(map[uint16]int, len(entries))
		}
		for _, e := range entries {
			if n := mqttQoS1CheckpointEntryWorstCase(len(e.U)); n > w.inflight[e.P] {
				w.inflight[e.P] = n
			}
		}
		sess.mu.Unlock()

		ck := mqttNewQoS1Checkpoint(tenure)
		ck.E = entries
		body, err := mqttEncodeQoS1Checkpoint(ck)
		if err != nil {
			return err
		}
		subj := mqttQoS1CheckpointSubject(sess.idHash, gen)
		if base == 0 {
			b, berr := sess.fastCkReadBase(w, subj, tenure, gen)
			if berr != nil {
				return berr
			}
			base = b.seq
		}
		seq, werr := sess.jsa.storeQoS1CheckpointCAS(subj, base, body)
		if werr == nil {
			sess.fastCkLanded(w, seq, rev, chg, entries)
			return nil
		}
		// AN UNKNOWN OUTCOME IS RESOLVED ONLY BY THIS WRITER'S OWN CAS LANDING AT A NEW SEQUENCE:
		// the read gives the base for that replacement write, never a landing (equal bytes at the
		// old sequence leave an older delayed write of the same base free to win).
		b, berr := sess.fastCkReadBase(w, subj, tenure, gen)
		if berr != nil {
			return berr
		}
		sess.mu.Lock()
		if sess.fastCk == w {
			w.base = b.seq
		}
		sess.mu.Unlock()
	}
	return fmt.Errorf("the QoS 1 checkpoint of %q kept moving under its own tenure", sess.id)
}

type mqttQoS1CkBase struct {
	seq uint64
}

// fastCkReadBase reads the checkpoint for a base: its own tenure and open, it is the base for the
// writer's next expected-sequence write, whatever bytes it holds; anything else stops the writer, and
// an unanswered read keeps admission closed (unread).
func (sess *mqttSession) fastCkReadBase(w *mqttQoS1CkWriter, subj, tenure, gen string) (mqttQoS1CkBase, error) {
	sm, err := sess.jsa.loadLastMsgFor(mqttSessStreamName, subj)
	if err != nil && isErrorOtherThan(err, JSNoMessageFoundErr) {
		sess.mu.Lock()
		if sess.fastCk == w {
			w.unread = true
		}
		sess.mu.Unlock()
		return mqttQoS1CkBase{}, fmt.Errorf("reading the QoS 1 checkpoint of %q: %w", gen, err)
	}
	var ck *mqttQoS1Checkpoint
	if err == nil {
		ck, err = mqttDecodeQoS1Checkpoint(sm.Data)
	}
	if err != nil || ck.T != tenure || ck.C {
		sess.stopFastCkWriter(w)
		return mqttQoS1CkBase{}, errMQTTQoS1CheckpointWriterStopped
	}
	return mqttQoS1CkBase{seq: sm.Sequence}, nil
}

// stopFastCkWriter ends the writer for its tenure and closes fast admission at once: its tenure no
// longer owns the checkpoint.
func (sess *mqttSession) stopFastCkWriter(w *mqttQoS1CkWriter) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if sess.fastCk == w {
		w.stopped = true
	}
}

// fastCkLanded records a landed snapshot: its sequence is the next base, its revision is covered,
// and its entries are the landed reservation. It clears dirty only if no change was marked after the
// snapshot was taken (chg).
func (sess *mqttSession) fastCkLanded(w *mqttQoS1CkWriter, seq, rev, chg uint64, entries []mqttQoS1CheckpointEntry) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if sess.fastCk != w || w.stopped {
		return
	}
	w.base = seq
	w.unread = false
	if rev > w.covered {
		w.covered = rev
	}
	landed := make(map[uint16]int, len(entries))
	for _, e := range entries {
		landed[e.P] = mqttQoS1CheckpointEntryWorstCase(len(e.U))
	}
	w.landed = landed
	w.inflight = nil
	sess.fastRecoveryLandedLocked(chg, entries) // the proofs this snapshot omits are durable now
	if w.covered >= sess.fastRev.Load() && chg >= w.changes {
		w.dirty = false
	}
	// Offers withheld while admission was closed are re-offered now rather than at their AckWait.
	if naks := sess.deferredNaksLocked(); len(naks) != 0 {
		go func() {
			for _, subj := range naks {
				sess.jsa.sendMsg(subj, AckNak)
			}
		}()
	}
}

// kickFastCkRetrierLocked starts the writer's retrier unless it runs.
//
// Session lock held on entry.
func (sess *mqttSession) kickFastCkRetrierLocked(w *mqttQoS1CkWriter) {
	if w.retrying || w.stopped {
		return
	}
	w.retrying = true
	go sess.runFastCkRetrier(w)
}

// runFastCkRetrier writes the latest snapshot, at most one write in flight and one per idle
// interval, until nothing is owed (every ended callback covered, nothing dirty), the writer stops, or
// the server shuts down; a failing write backs off. It needs no further send to make progress.
func (sess *mqttSession) runFastCkRetrier(w *mqttQoS1CkWriter) {
	wait := mqttQoS1CheckpointIdleInterval
	for {
		var quit chan struct{}
		if srv := sess.serverFor(nil); srv != nil {
			quit = srv.quitCh
		}
		select {
		case <-time.After(wait):
		case <-quit:
			sess.mu.Lock()
			w.retrying = false
			sess.mu.Unlock()
			return
		}
		sess.mu.Lock()
		if sess.fastCk != w || w.stopped || (!w.dirty && !w.unread && w.covered >= w.ended) {
			w.retrying = false
			sess.mu.Unlock()
			return
		}
		sess.mu.Unlock()
		if err := sess.writeFastCheckpoint(); err != nil {
			if wait *= 2; wait > mqttTenureSettleBackoffMax {
				wait = mqttTenureSettleBackoffMax
			}
			continue
		}
		wait = mqttQoS1CheckpointIdleInterval
	}
}
