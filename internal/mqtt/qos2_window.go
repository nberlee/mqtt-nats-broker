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

// The QoS 2 window at work: ordinary QoS 2 deliveries are recorded together, one small record per
// session, and every effect follows the landing of the record that names it (docs/ARCHITECTURE.md,
// "The QoS 2 window"). Four goroutines, each running only while it has work: the writer, which lands
// the record and then sends what that landing licensed; the reader, which fetches the messages a resumed
// session sends again; the acknowledger, which confirms the acknowledgements of the sources; and the
// observer, which reads how far the consumers got.

package mqtt

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"
)

const (
	// mqttQoS2WinRetryMin and Max pace a write that failed, a floor that does not move and an acknowledgement
	// that got no confirmation.
	mqttQoS2WinRetryMin = 20 * time.Millisecond
	mqttQoS2WinRetryMax = 5 * time.Second
	// mqttQoS2WinAckers bounds the acknowledgers, so one lost confirmation holds back only its own batch.
	mqttQoS2WinAckers = 4
	// mqttQoS2WinReadAhead bounds the messages a resumed session holds in memory before they are sent.
	mqttQoS2WinReadAhead = 32
	// mqttQoS2WinAbsenceReads bounds the messages one observation reads.
	mqttQoS2WinAbsenceReads = 64
	// mqttQoS2WinOrderRecheck paces the look at what ends awaitWindowPublishes and signals nothing.
	mqttQoS2WinOrderRecheck = 50 * time.Millisecond
)

var errMQTTQoS2WindowStopped = errors.New("the QoS 2 window belongs to another tenure")

// mqttQoS2Win is a session's window for one accepted entitlement: the state (qos2_window_table.go) and
// what runs for it. Guarded by sess.mu, but base, which is the writer's own.
type mqttQoS2Win struct {
	t *mqttQoS2WinTable
	// cc is the connection the acceptance admitted: every frame goes to it and to no other. Nil once the
	// session let go of it (releaseWindowConnLocked), which the window outlives.
	cc   *client
	base uint64 // the sequence the record stands at, 0 until read
	// open: frames may be written, so the CONNACK is out. Closed for good by a refused write.
	open bool
	// quota counts what cc was sent, when the resume that installed w restored exchanges; nil otherwise.
	quota *mqttSendQuota
	// asked is since when each tracked resend has its turn on this connection (askForResendsLocked).
	asked map[mqttDeferredKey]time.Time

	writing, reading, observing bool

	acking    int
	confirmed chan struct{} // more sources wait for the observer
	// ackRetryWait and ackRetry pace the acknowledgements that got no confirmation: none is begun again
	// before the timer allows it, each batch with one doubles the pause, and a confirmed one that follows
	// a failure ends it. THEY ARE THE WINDOW'S, NOT A GOROUTINE'S: a refusal that comes at once ends the
	// acknowledger and the observer at once, and a pause one of them kept would start over with each.
	ackRetryWait time.Duration
	ackRetry     *time.Timer
	written      chan struct{} // closed when the writer has written what it could; nil while nobody waits
	relTimer     *time.Timer   // when the next unanswered PUBREL is sent again
}

// sendsLocked reports whether frames of w may be written now.
//
// Session lock held on entry.
func (w *mqttQoS2Win) sendsLocked(sess *mqttSession) bool {
	return sess.win == w && w.open && !w.t.stopped && w.cc != nil && sess.c == w.cc
}

// resends reports whether an unanswered PUBLISH or PUBREL goes out again on the same connection at each
// AckWait: MQTT 3.1.1 only.
func (w *mqttQoS2Win) resends() bool {
	return w.cc != nil && w.cc.mqtt != nil && w.cc.mqtt.proto != mqttProtoLevel5
}

// mqttWindowLicence authorizes one frame of the window on one connection, once. used is set by the frame's
// first byte, or before it by the PUBREC that answers a PUBLISH, which is then not written.
type mqttWindowLicence struct {
	binding *mqttConnBinding
	used    atomic.Bool
}

// writeWindowFrame writes one frame of the window: only on the connection the licence was made for, only
// while its output is not sealed, once, and with the seal of a torn frame every authorized frame has.
func (c *client) writeWindowFrame(r mqttFrameRequest) (mqttOutputResult, error) {
	l := r.Window
	if r.Action != nil || r.Fast != nil {
		return mqttOutputPrevented, fmt.Errorf("a frame of the QoS 2 window was offered with another licence")
	}
	if l.binding == nil || c.outBind == nil || l.binding != c.outBind || r.Binding != c.outBind {
		return mqttOutputPrevented, fmt.Errorf("a frame of the QoS 2 window was offered to another connection")
	}
	c.wmu.Lock()
	if !r.Binding.mayWrite() || c.nc == nil {
		c.wmu.Unlock()
		return mqttOutputPrevented, nil
	}
	if !l.used.CompareAndSwap(false, true) {
		c.wmu.Unlock()
		return mqttOutputPrevented, fmt.Errorf("a frame of the QoS 2 window was offered twice, or after its answer")
	}
	cell := mqttNewExecCell(c)
	cell.consume(mqttActionKey{})
	return c.writeConsumedFrameLocked(r, cell)
}

// installWindowLocked makes w the session's window. The one it replaces licenses nothing from here on.
// What that one had not landed was never sent and is not w's: its source is asked for again, not left to
// its AckWait.
//
// Session lock held on entry.
func (sess *mqttSession) installWindowLocked(w *mqttQoS2Win) {
	old := sess.win
	sess.stopWindowLocked()
	w.confirmed = make(chan struct{}, 1)
	sess.win = w
	if old == nil || old.t.gen != w.t.gen {
		return
	}
	w.t.inherit(old.t)
	for k, e := range old.t.bySource {
		if e.landed == _EMPTY_ && w.t.bySource[k] == nil {
			sess.recordWithheldAttemptLocked(k.jsDur, k.sseq, e.reply, mqttOfferOrigin{})
		}
	}
}

// stopWindowLocked ends the standing window's right to act: another entitlement was accepted, its
// generation is discarded, or nobody resumes this object. What it had not landed was never sent.
//
// NOTHING OF IT RUNS ON, AND IT KEEPS NO CONNECTION: a goroutine that waited for a floor no packet to this
// broker can move would read for ever. Its entries stay, for what replaces it to read.
//
// Session lock held on entry.
func (sess *mqttSession) stopWindowLocked() {
	if sess.win == nil {
		return
	}
	sess.win.t.stopped = true
	sess.releaseWindowConnLocked()
	if sess.win.ackRetry != nil {
		sess.win.ackRetry.Stop()
		sess.win.ackRetry = nil
	}
	select {
	case sess.win.confirmed <- struct{}{}: // ends the observer's wait
	default:
	}
}

// dropConnLocked detaches the session from its connection. The session stays, for as long as its Session
// Expiry says, so nothing of it may keep the connection.
//
// Session lock held on entry.
func (sess *mqttSession) dropConnLocked() {
	sess.c = nil
	sess.releaseWindowConnLocked()
}

// releaseWindowConnLocked drops the window's hold on its connection, which carries no further frame of it:
// what was not written is owed to the next connection, from the record. The window still lands what changed
// and settles its sources.
//
// Session lock held on entry.
func (sess *mqttSession) releaseWindowConnLocked() {
	w := sess.win
	if w == nil {
		return
	}
	w.cc, w.open = nil, false
	w.t.letGoOfConn()
	if w.relTimer != nil {
		w.relTimer.Stop()
		w.relTimer = nil
	}
}

// createWindowLocked installs the empty window of a generation c's acceptance just created.
//
// Session lock held on entry.
func (sess *mqttSession) createWindowLocked(c *client) {
	sess.installWindowLocked(&mqttQoS2Win{t: mqttNewQoS2WinTable(sess.boundEnt.Tenure, sess.boundEnt.Gen), cc: c, open: true})
}

// restoreWindow installs the window a resume accepted, before the QoS 1 checkpoint: an identifier can
// stand in both only when the checkpoint is behind. Nothing is sent before openWindow.
//
// Session lock NOT held on entry.
func (sess *mqttSession) restoreWindow(c *client) error {
	ent, ok := c.outboundEntitlement()
	if !ok {
		return fmt.Errorf("restoring the QoS 2 window: the connection carries no entitlement")
	}
	rd, err := sess.jsa.loadQoS2Window(sess.idHash, ent.Gen)
	if err != nil {
		return fmt.Errorf("restoring the QoS 2 window: %w", err)
	}
	if rd.Body.T != ent.Tenure || rd.Body.C {
		return fmt.Errorf("restoring the QoS 2 window: it names tenure %q, this resume accepted %q", rd.Body.T, ent.Tenure)
	}
	w := &mqttQoS2Win{t: mqttNewQoS2WinTable(ent.Tenure, ent.Gen), cc: c, base: rd.Seq}
	for _, rec := range rd.Body.E {
		w.t.restore(rec, mqttRestoredSourceReply(rec.U, rec.Q, rec.D), true) // blocked until judged below
	}
	if len(rd.Body.E) != 0 {
		w.quota = mqttNewSendQuota()
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	sess.seedPacketIdentifiersLocked(rd.Body.L, sess.win != nil && sess.win.t.gen == ent.Gen)
	sess.installWindowLocked(w)
	sess.judgeWindowBlocksLocked(w)
	return nil
}

// judgeWindowBlocksLocked frees each blocked entry whose identifier no other durable owner holds any
// more. While the identifiers in use are not all known, none is.
//
// Session lock held on entry.
func (sess *mqttSession) judgeWindowBlocksLocked(w *mqttQoS2Win) {
	if sess.piSpaceIncomplete || !w.t.hasBlocked() {
		return
	}
	for pi, e := range w.t.all() {
		if e.blocked && !sess.piOwnedOutsideWindowLocked(pi) {
			w.t.unblock(e)
		}
	}
}

// openWindow lets the restored window send, the CONNACK being out: the PUBRELs, and the PUBLISHes a client
// may still hold unanswered, whose messages the reader fetches.
//
// Session lock NOT held on entry.
func (sess *mqttSession) openWindow(c *client) {
	sess.mu.Lock()
	w := sess.win
	if w == nil || w.cc != c || w.t.stopped {
		sess.mu.Unlock()
		return
	}
	w.open = true
	sess.kickWindowLocked(w)
	hints := sess.takeRestoredHintsLocked()
	// Only what it withheld itself, while it was not open: any other marker has its own release. One a
	// displaced connection's callback recorded waits for that subscription's drain, or its re-offer
	// could go there again (handOffLateMarkersLocked).
	naks, _ := sess.takeWithheldLocked(sess.capacityAvailableLocked(), func(k mqttDeferredKey) bool { return !sess.deferredFast[k] })
	sess.mu.Unlock()
	sess.publishLateNAKs(append(hints, naks...)...)
}

// readWindowPayloads fetches the messages of the restored deliveries this connection is owed again, in the
// order they go out, as the client's Receive Maximum makes room. THE STREAM IS ASKED, NOT THE CONSUMER: that
// one offers a message again only while it counts it as pending, which after a power loss it need not, and
// nothing would say that no offer comes. The stream answers either way.
func (sess *mqttSession) readWindowPayloads(w *mqttQoS2Win) {
	wait := mqttQoS2WinRetryMin
	for {
		sess.mu.Lock()
		var read []*mqttQoS2WinEntry
		if w.sendsLocked(sess) {
			read = sess.resendTurnsLocked().read
		}
		if len(read) == 0 {
			w.reading = false
			sess.mu.Unlock()
			return
		}
		sess.mu.Unlock()

		answers := sess.readWindowSources(read)

		sess.mu.Lock()
		some := false
		for i, r := range answers {
			e := read[i]
			if !w.sendsLocked(sess) || !w.t.owns(e) || !e.unsent() || e.frame != nil {
				continue // answered by the client, or a queued offer brought the payload first
			}
			switch {
			case mqttReadAbsent(r):
				e.gone, some = true, true
			case r != nil && r.Error == nil && r.Message != nil:
				if f, covered := sess.storedWindowFrameLocked(e.rec.U, r.Message); covered {
					w.t.take(e, f)
				} else {
					e.gone = true
				}
				some = true
			}
			w.t.changed(e)
		}
		var naks []string
		if some {
			naks = sess.deferredNaksLocked() // has the writer send them, and what waited behind one that is gone asked for
		}
		sess.mu.Unlock()
		sess.publishLateNAKs(naks...)
		if some {
			wait = mqttQoS2WinRetryMin
			continue
		}
		if !sess.windowPause(wait) {
			sess.mu.Lock()
			w.reading = false
			sess.mu.Unlock()
			return
		}
		wait = min(2*wait, mqttQoS2WinRetryMax)
	}
}

// readWindowSources reads the messages of es from the stream. One without an answer is nil, which says
// nothing about it.
func (sess *mqttSession) readWindowSources(es []*mqttQoS2WinEntry) []*JSApiMsgGetResponse {
	seqs := make([]uint64, len(es))
	for i, e := range es {
		seqs[i] = e.rec.Q // written once, before the entry is shared
	}
	got, _ := sess.jsa.loadMsgsMulti(mqttStreamName, seqs)
	return got
}

// mqttReadAbsent reports whether the stream answered that it does not hold the message.
func mqttReadAbsent(r *JSApiMsgGetResponse) bool {
	return r != nil && r.Error != nil && !isErrorOtherThan(r.ToError(), JSNoMessageFoundErr)
}

// absentWindowSources is those of es whose message the stream answers it does not hold.
func (sess *mqttSession) absentWindowSources(es []*mqttQoS2WinEntry) (absent []*mqttQoS2WinEntry) {
	if len(es) == 0 {
		return nil
	}
	for i, r := range sess.readWindowSources(es) {
		if mqttReadAbsent(r) {
			absent = append(absent, es[i])
		}
	}
	return absent
}

// windowReadyLocked reports whether a fresh delivery of (dur, sseq) may enter the window now, beside
// others of asked bytes that are on their way back: the window is open and has room, and no earlier
// message of dur is still to be sent again.
//
// Session lock held on entry.
func (sess *mqttSession) windowReadyLocked(dur string, sseq uint64, asked int) bool {
	w := sess.win
	return w != nil && w.open && w.cc == sess.c && w.t.admits(dur, sseq, asked) && !w.t.holdsLater(dur, sseq)
}

// The window's answers for the selectors that ask who holds an identifier, a source or a unit.
//
// Session lock held on entry of each.

// durableRoutedLocked reports whether an offer of dur can still reach a delivery callback here.
func (sess *mqttSession) durableRoutedLocked(dur string) bool {
	for _, cc := range sess.cons {
		if cc != nil && cc.Durable == dur {
			return true
		}
	}
	return sess.fastDrainNamesDurableLocked(dur)
}

// windowOwesBeforeLocked reports whether a PUBLISH of dur earlier than sseq is still to be written, a first
// or a restored one: a later message sent now would overtake it.
func (sess *mqttSession) windowOwesBeforeLocked(dur string, sseq uint64) bool {
	return sess.win != nil && (sess.win.t.writesBefore(dur, sseq, false) || sess.win.t.holdsLater(dur, sseq))
}

// windowFencedLocked reports whether a packet may be about to end dur's subscription
// (coverFastBeforeDrain): a first PUBLISH of it waits for the packet's outcome.
func (sess *mqttSession) windowFencedLocked(dur string) bool { return sess.fastFence[dur] > 0 }

// withdrawWindowLocked ends dur's unsent deliveries, its subscription having ended for good.
func (sess *mqttSession) withdrawWindowLocked(dur string) {
	if sess.win != nil && sess.win.t.withdraw(dur) {
		sess.kickWindowLocked(sess.win)
	}
}

func (sess *mqttSession) windowHoldsPILocked(pi uint16) bool {
	return sess.win != nil && sess.win.t.byPI[pi] != nil
}

func (sess *mqttSession) windowHoldsSourceLocked(dur string, sseq uint64) bool {
	return sess.win != nil && sess.win.t.bySource[mqttDeferredKey{jsDur: dur, sseq: sseq}] != nil
}

func (sess *mqttSession) windowUnitsLocked() int {
	if sess.win == nil {
		return 0
	}
	return sess.win.t.units()
}

func (sess *mqttSession) windowPublishingLocked() int {
	if sess.win == nil {
		return 0
	}
	return sess.win.t.publishing()
}

// mqttNewQoS2WinFrame is the PUBLISH of a stored message, as the subscription with these options delivers it.
func mqttNewQoS2WinFrame(h *mqttParsedPublishNATSHeader, subject string, msg []byte, stored int64, retainAsPublished bool, subID int) *mqttQoS2WinFrame {
	f := &mqttQoS2WinFrame{subject: subject, subID: subID, topic: natsSubjectStrToMQTTTopic(subject), msg: msg, stored: stored}
	if h != nil {
		f.retainAsPub, f.props = retainAsPublished && h.retained, h.props
	}
	return f
}

// mqttOfferedWindowFrame is the PUBLISH an offer brings.
//
// Session lock held on entry.
func mqttOfferedWindowFrame(sub *subscription, h *mqttParsedPublishNATSHeader, subject, reply string, msg []byte) *mqttQoS2WinFrame {
	_, _, _, ts, _ := ackReplyInfo(reply)
	return mqttNewQoS2WinFrame(h, subject, msg, ts, sub.mqtt.retainAsPublished, sub.mqtt.subID)
}

// storedWindowFrameLocked is the PUBLISH of a message read from the stream for durable dur, with the options
// its subscription, or the drain of an ended one, has now. False when that subscription does not cover the
// message: after a power loss the stream can give the sequence of a message it lost to another one, and a
// consumer would never offer that.
//
// Session lock held on entry.
func (sess *mqttSession) storedWindowFrameLocked(dur string, m *StoredMsg) (*mqttQoS2WinFrame, bool) {
	var covers *ConsumerConfig
	var rap bool
	var subID int
	for sid, cc := range sess.cons {
		if cc != nil && cc.Durable == dur {
			filter := mqttFilterForSid(sid)
			covers = cc
			_, rap = sess.rapSubs[filter]
			subID = sess.subIDs[filter]
		}
	}
	for _, drains := range []map[string]*mqttDrain{sess.drains, sess.adoptedDrains} {
		for _, d := range drains {
			if d != nil && d.cc != nil && d.cc.Durable == dur {
				covers, rap, subID = d.cc, d.rap, d.subID
			}
		}
	}
	if covers == nil || !mqttSubjectMatchesFilter(m.Subject, covers.FilterSubject) {
		return nil, false
	}
	return mqttNewQoS2WinFrame(mqttParsePublishNATSHeader(m.Header), strings.TrimPrefix(m.Subject, mqttStreamSubjectPrefix),
		m.Data, m.Time.UnixNano(), rap, subID), true
}

// kickWindowLocked starts whichever goroutine has work and does not run. It judges first which entries are
// still blocked, since one that no longer is can be work for any of them.
//
// A STOPPED SERVER STARTS NONE. Shutdown leaves a persistent session in memory, and every request fails at
// once from then on: each goroutine would end with its work undone and start the next, without a pause, for
// as long as the process lives (an embedder, a test binary). The record is the next start's to read.
//
// Session lock held on entry.
func (sess *mqttSession) kickWindowLocked(w *mqttQoS2Win) {
	if w == nil || sess.win != w || w.t.stopped || sess.serverStopped() {
		return
	}
	if w.t.replaying {
		sess.judgeWindowBlocksLocked(w)
		// Not before the opening: what the QoS 1 checkpoint restores need not stand yet.
		w.t.replaying = !w.open || sess.stillResendsLocked(w)
	}
	if !w.writing {
		w.writing = true
		go sess.runWindowWriter(w)
	}
	if !w.reading && w.t.replaying && w.sendsLocked(sess) {
		if len(sess.resendTurnsLocked().read) > 0 {
			w.reading = true
			go sess.readWindowPayloads(w)
		}
	}
	for w.acking < mqttQoS2WinAckers && w.t.owesAcks() {
		batch := w.t.takeAcks()
		w.acking++
		go sess.acknowledgeWindowSources(w, batch)
	}
	if !w.observing && w.t.owesObservation() {
		w.observing = true
		go sess.observeWindowSources(w)
	}
}

// offerToWindowLocked decides an offer against the window. handled: the offer is the window's, and
// nothing else may act on it.
//
// Session lock held on entry.
func (sess *mqttSession) offerToWindowLocked(dur string, sseq uint64, reply string, frame func() *mqttQoS2WinFrame) (handled, acknowledge bool) {
	w := sess.win
	if w == nil {
		return false, false
	}
	what, e := w.t.offered(dur, sseq, reply, w.resends())
	switch what {
	case mqttQoS2WinUnowned:
		return false, false
	case mqttQoS2WinSuppressed:
		sess.spendNakedMarkerLocked(dur, sseq)
		return true, true // its consumer forgot the acknowledgement, or offered before it
	case mqttQoS2WinDecline:
		if e.sentOn != nil && e.rec.S == mqttQoS2WinPublish {
			if h := mqttTestSameConnectionResendRefusedHook.Get(); h != nil {
				h(mqttPacketPub, e.rec.P)
			}
		}
	case mqttQoS2WinTake:
		w.t.take(e, frame()) // before openWindow too, which only the sending waits for
	}
	sess.spendNakedMarkerLocked(dur, sseq)
	sess.kickWindowLocked(w)
	return true, false
}

// awaitWindowPublishes holds an offer sub takes at QoS 1 until the QoS 2 ones offered before it are written:
// those wait for the window's record, and it would overtake them. A subscription's messages keep their
// order across the two QoS levels too, as one callback decides them. It lasts no longer than a delivery
// waits on its gates, and ends early once nothing earlier can be written: the connection is gone or going,
// or a packet that may end the subscription is being processed.
//
// It spares the offer, and every one behind it, a round trip. What keeps the order is the allocation, which
// withholds the offer while an earlier one is still owed (windowOwesBeforeLocked).
//
// Session lock NOT held on entry; every condition is the caller's to read afterwards.
func (sess *mqttSession) awaitWindowPublishes(cc *client, sub *subscription, qos byte, reply string, life *mqttDeliveryLifecycle) {
	sseq, _, _, _, _ := ackReplyInfo(reply)
	var deadline time.Time
	for {
		sess.mu.Lock()
		w := sess.win
		if w == nil || !w.open || w.t.stopped || w.cc != cc || sess.c != cc || sub.mqtt == nil || sub.mqtt.shared ||
			min(qos, sub.mqtt.qos) != 1 || !w.t.writesBefore(sub.mqtt.jsDur, sseq, sess.windowFencedLocked(sub.mqtt.jsDur)) {
			sess.mu.Unlock()
			return
		}
		if w.written == nil {
			w.written = make(chan struct{})
		}
		written := w.written
		sess.mu.Unlock()
		if deadline.IsZero() {
			deadline = time.Now().Add(mqttPhaseGateWaitFor(cc))
		}
		wait := min(mqttQoS2WinOrderRecheck, time.Until(deadline))
		if wait <= 0 || life.over() {
			return
		}
		t := time.NewTimer(wait)
		select {
		case <-written:
		case <-t.C:
		}
		t.Stop()
	}
}

// admitToWindowLocked records a fresh delivery at identifier pi.
//
// Session lock held on entry.
func (sess *mqttSession) admitToWindowLocked(w *mqttQoS2Win, pi uint16, dur, reply string, f *mqttQoS2WinFrame) {
	sseq, dseq, _, _, _ := ackReplyInfo(reply)
	w.t.admit(pi, mqttNewInflightNonce(), dur, sseq, dseq, reply, f)
	k := mqttDeferredKey{jsDur: dur, sseq: sseq}
	if _, returned := sess.deferredNaked[k]; returned {
		delete(sess.deferredNaked, k)
		sess.releaseBehindReturnedLocked(dur, sseq) // this delivery's unit is counted from here
	}
	sess.kickWindowLocked(w)
}

// windowPubRecLocked takes a PUBREC, or a PUBACK, at an identifier of the window.
//
// Session lock held on entry.
func (sess *mqttSession) windowPubRecLocked(c *client, pi uint16, isPubRec, failed bool) (owned bool, naks []string) {
	w := sess.win
	if w == nil || !w.t.holdsPI(pi) {
		return false, nil
	}
	if !isPubRec || w.cc != c {
		return true, nil // a PUBACK never answers a QoS 2 PUBLISH
	}
	if !w.t.pubrec(pi, c.outBind, failed) {
		return false, nil
	}
	sess.kickWindowLocked(w)
	return true, sess.deferredNaksLocked()
}

// windowPubCompLocked takes a PUBCOMP at an identifier of the window. left: it ended the last thing the
// window kept of the exchange, and the caller calls windowEntriesLeft once the lock is released.
//
// Session lock held on entry.
func (sess *mqttSession) windowPubCompLocked(c *client, pi uint16) (owned, left bool, naks []string) {
	w := sess.win
	if w == nil || w.cc != c {
		return false, false, nil
	}
	if owned, left = w.t.pubcomp(pi); !owned {
		return false, false, nil
	}
	if left {
		sess.maybeCompleteFastRecoveryLocked() // a QoS 1 record can wait for the identifier
	}
	sess.kickWindowLocked(w)
	return true, left, sess.deferredNaksLocked()
}

// windowEntriesLeft wakes what waits for the last entry of a consumer to leave the window.
//
// Session lock NOT held on entry.
func (sess *mqttSession) windowEntriesLeft() {
	sess.wakeSourceRetirements()
	sess.wakeFastHeldDrains()
}

// windowPause waits d, or less when the server stops; false means it stopped.
func (sess *mqttSession) windowPause(d time.Duration) bool {
	var quit chan struct{}
	if srv := sess.serverFor(nil); srv != nil {
		quit = srv.quitCh
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-quit:
		return false
	}
}

// runWindowWriter sends what landed and lands what changed, until neither is left.
func (sess *mqttSession) runWindowWriter(w *mqttQoS2Win) {
	wait := mqttQoS2WinRetryMin
	for {
		sess.mu.Lock()
		if sess.win != w || w.t.stopped {
			w.writing = false
			sess.mu.Unlock()
			return
		}
		var pubs, rels []*mqttQoS2WinEntry
		if w.sendsLocked(sess) {
			rels, pubs = w.t.releasable(), w.t.publishable(sess.windowFencedLocked, sess.resendTurnsLocked().send)
		}
		if len(rels) == 0 && len(pubs) == 0 && !w.t.dirty {
			w.writing = false
			sess.armWindowPubRelsLocked(w)
			sess.mu.Unlock()
			return
		}
		dirty, cc := w.t.dirty, w.cc
		resends := slices.ContainsFunc(pubs, (*mqttQoS2WinEntry).possiblySent)
		sess.mu.Unlock()

		for _, e := range rels {
			sess.sendWindowPubRel(w, cc, e)
		}
		decided := true
		for _, e := range pubs {
			if decided = sess.sendWindowPublish(w, cc, e); !decided {
				break // the later ones stay behind it
			}
		}
		if len(pubs) > 0 {
			sess.mu.Lock()
			if w.written != nil {
				close(w.written)
				w.written = nil
			}
			var naks []string
			if resends {
				naks = sess.deferredNaksLocked() // their places are free: the reader and the hints go on
			}
			sess.mu.Unlock()
			sess.publishLateNAKs(naks...)
		}
		if !dirty && decided {
			continue
		}
		var err error
		if dirty {
			err = sess.writeWindow(w)
		}
		if err != nil || !decided {
			if errors.Is(err, errMQTTQoS2WindowStopped) {
				// Its session was accepted elsewhere, or its generation retired.
				if cc != nil {
					cc.closeTransport()
				}
				continue
			}
			if err != nil {
				mqttWarnf(cc, "MQTT: the QoS 2 window of client %q was not written: %v", sess.id, err)
			}
			if !sess.windowPause(wait) {
				sess.mu.Lock()
				w.writing = false
				sess.mu.Unlock()
				return
			}
			wait = min(2*wait, mqttQoS2WinRetryMax)
			continue
		}
		wait = mqttQoS2WinRetryMin
	}
}

// armWindowPubRelsLocked arranges the next PUBREL a connection that repeats them is due.
//
// Session lock held on entry.
func (sess *mqttSession) armWindowPubRelsLocked(w *mqttQoS2Win) {
	if w.relTimer != nil || !w.open || sess.c != w.cc || !w.resends() {
		return
	}
	wait := sess.ackWaitLocked()
	next := w.t.overdue(time.Time{}, wait)
	if next.IsZero() {
		return
	}
	w.relTimer = time.AfterFunc(time.Until(next), func() {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		w.relTimer = nil
		if sess.win == w && w.open && sess.c == w.cc {
			w.t.overdue(time.Now().Add(-wait), wait)
			sess.kickWindowLocked(w)
		}
	})
}

// writeWindow lands the window as it stands. AN UNKNOWN OUTCOME LICENSES NOTHING: the re-read gives
// only the base of the next write, whatever it shows, since an older write of the same base could still
// win over one credited by its bytes. Another tenure, a closed or an undecodable record stops the window.
//
// The writer only.
func (sess *mqttSession) writeWindow(w *mqttQoS2Win) error {
	subj := mqttQoS2WindowSubject(sess.idHash, w.t.gen)
	if w.base == 0 {
		if err := sess.readWindowBase(w); err != nil {
			return err
		}
	}
	sess.mu.Lock()
	snap, last := w.t.snapshot(), sess.allocatedPI
	sess.mu.Unlock()
	body := mqttNewQoS2Window(w.t.tenure)
	body.L = last
	body.E = append(body.E, snap.entries...)
	b, err := mqttEncodeQoS2Window(body)
	var seq uint64
	if err == nil {
		seq, err = sess.jsa.storeQoS2WindowCAS(subj, w.base, b)
	}
	if err != nil {
		sess.mu.Lock()
		w.t.dirty = true
		sess.mu.Unlock()
		w.base = 0
		if rerr := sess.readWindowBase(w); rerr != nil {
			return rerr
		}
		return err
	}
	w.base = seq
	sess.mu.Lock()
	if sess.win != w || w.t.stopped {
		sess.mu.Unlock()
		return nil
	}
	freed := w.t.landedNow(snap)
	w.t.prune(sess.durableRoutedLocked)
	if freed {
		sess.maybeCompleteFastRecoveryLocked() // a QoS 1 record can wait for one of the identifiers
	}
	var naks []string
	if len(snap.omitted) > 0 {
		naks = sess.deferredNaksLocked()
	}
	sess.kickWindowLocked(w)
	sess.mu.Unlock()
	sess.publishLateNAKs(naks...)
	if len(snap.omitted) > 0 {
		sess.windowEntriesLeft()
	}
	return nil
}

// readWindowBase reads the sequence the next write expects.
func (sess *mqttSession) readWindowBase(w *mqttQoS2Win) error {
	rd, err := sess.jsa.loadQoS2Window(sess.idHash, w.t.gen)
	switch {
	case err == nil && rd.Body.T == w.t.tenure && !rd.Body.C:
		w.base = rd.Seq
		return nil
	case err != nil && !errors.Is(err, errMQTTQoS2WindowAbsent) && !errors.Is(err, errMQTTQoS2WindowMalformed):
		return err
	}
	sess.mu.Lock()
	if sess.win == w {
		sess.stopWindowLocked()
	}
	sess.mu.Unlock()
	return errMQTTQoS2WindowStopped
}

// sendWindowPublish writes e's PUBLISH, its "p" having landed: refused for good when the client may not
// or cannot get it, dropped when it expired before its first byte. False when nothing could tell whether the
// client may get it: it stays to be sent, with its payload, which the stream may not hold any more.
//
// The writer only. Session lock NOT held on entry.
func (sess *mqttSession) sendWindowPublish(w *mqttQoS2Win, cc *client, e *mqttQoS2WinEntry) (decided bool) {
	sess.mu.Lock()
	f, pi, dup := e.frame, e.rec.P, e.possiblySent()
	sess.mu.Unlock()
	if f == nil {
		return true
	}
	verdict := cc.checkSubDeliveryVerdict(f.subject, _EMPTY_)
	props, expired := f.props, false
	if len(props) > 0 {
		if props, expired = mqttForwardExpiry(props, f.stored); expired {
			props = f.props // one the client may hold is sent again all the same ([MQTT-4.4.0-1])
		}
	}
	prep, fits := cc.mqttPreparePublishMsgTo(cc, pi, 2, dup, f.retainAsPub, f.subID, f.topic, f.msg, props)

	sess.mu.Lock()
	if sess.win != w || w.t.stopped || sess.c != cc || !w.t.owns(e) || e.frame != f || e.rec.S != mqttQoS2WinPublish {
		sess.mu.Unlock()
		return true
	}
	if e.unsent() && !sess.resendTurnsLocked().sends(e) {
		sess.mu.Unlock() // something that goes first turned up since the writer chose it
		return true
	}
	switch {
	case !dup && sess.windowFencedLocked(e.rec.U):
		sess.mu.Unlock() // the fence's release kicks the writer
		return true
	case verdict == mqttSubDeliverIndeterminate:
		sess.mu.Unlock()
		return false
	case verdict == mqttSubDeliverDenied, !fits, expired && !dup:
		w.t.refuse(e)
		naks := sess.deferredNaksLocked()
		sess.kickWindowLocked(w)
		sess.mu.Unlock()
		sess.publishLateNAKs(naks...)
		return true
	}
	again := e.resend
	prep.win, prep.requireAction = &mqttWindowLicence{binding: cc.outBind}, true
	e.sending, e.sentOn, e.resend, e.licence = true, cc.outBind, false, prep.win
	w.t.changed(e)
	place := w.quota.take(pi, 2, mqttDeferredKey{}, nil)
	sess.mu.Unlock()

	mqttTestWindowFrame(sess, mqttPacketPub, pi)
	wrote := cc.mqttEnqueuePreparedPublishMsgTo(cc, nil, prep)

	sess.mu.Lock()
	e.sending, e.licence = false, nil
	freed := place.close(wrote)
	switch {
	case wrote:
		e.frame = nil
	case e.rec.S == mqttQoS2WinPublish || e.rec.S == mqttQoS2WinGivenUp:
		// Nothing of it was written and nothing more will be on this connection.
		if !again && e.rec.S == mqttQoS2WinPublish {
			e.sentOn = nil
		}
		w.open = false
	}
	// Else its PUBREC came first, and the exchange goes on without another copy.
	w.t.changed(e)
	sess.mu.Unlock()
	if freed {
		sess.afterSendPlace(true)
	}
	return true
}

// sendWindowPubRel writes one PUBREL e owes, its release having landed.
//
// The writer only. Session lock NOT held on entry.
func (sess *mqttSession) sendWindowPubRel(w *mqttQoS2Win, cc *client, e *mqttQoS2WinEntry) {
	sess.mu.Lock()
	if sess.win != w || w.t.stopped || sess.c != cc || !w.open || !w.t.owns(e) || e.pubrels == 0 {
		sess.mu.Unlock()
		return
	}
	// COUNTED BEFORE THE WRITE: its PUBCOMP can arrive before the write returns.
	e.pubrels--
	e.debt++
	e.relAt = time.Now()
	pi := e.rec.P
	sess.mu.Unlock()

	mqttTestWindowFrame(sess, mqttPacketPubRel, pi)
	buf := cc.mqttPubResponseFrame(mqttPacketPubRel, pi, mqttReasonSuccess, _EMPTY_)
	res, _ := cc.writeAuthorizedFrame(mqttFrameRequest{
		Window: &mqttWindowLicence{binding: cc.outBind}, Binding: cc.outBind, Parts: [][]byte{buf},
	})
	if res != mqttOutputPrevented {
		cc.mqttTracePubResponse(mqttPacketPubRel, pi, mqttReasonSuccess, cc.trace)
		return
	}
	sess.mu.Lock()
	e.pubrels++
	e.debt--
	w.open = false
	sess.mu.Unlock()
}

// acknowledgeWindowSources confirms the acknowledgements of one batch of sources. A confirmation alone
// settles nothing: the observer reads whether the consumer moved past them.
func (sess *mqttSession) acknowledgeWindowSources(w *mqttQoS2Win, batch []*mqttQoS2WinEntry) {
	acks := make([]*mqttPreparedAck, len(batch))
	for i, e := range batch {
		sess.mu.Lock()
		reply := e.reply
		sess.mu.Unlock()
		acks[i], _, _ = sess.beginSourceAck(reply, func() bool {
			return sess.win == w && !w.t.stopped && w.t.owns(e)
		})
	}
	deadline := time.Now().Add(sess.jsa.timeout)
	confirmed := make([]bool, len(batch))
	for i, p := range acks {
		confirmed[i] = p != nil && p.waitFor(time.Until(deadline)) == nil
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	w.acking--
	var failed, again bool
	for i, e := range batch {
		failed, again = failed || !confirmed[i], again || e.ackAgain
		w.t.acknowledged(e, confirmed[i])
		if confirmed[i] && sess.gen == w.t.gen && sess.recLocked(e.rec.U, e.rec.Q) != nil {
			// A restored QoS 1 entry of the same source waits behind this exchange, and no offer of it
			// follows. Asked only where one stands: a proof owes the QoS 1 checkpoint a write.
			sess.fastRecoveryProveSourceLocked(e.rec.U, e.rec.Q, 0, _EMPTY_)
		}
	}
	switch {
	case failed:
		sess.pauseWindowAcksLocked(w)
	case again:
		w.ackRetryWait = 0
	}
	select {
	case w.confirmed <- struct{}{}: // with or without a confirmation, the floor may have moved
	default:
	}
	sess.kickWindowLocked(w)
}

// pauseWindowAcksLocked doubles the pause after an acknowledgement without a confirmation, and arranges its
// end: the acknowledgements that failed are owed again then. One that fails during a pause waits for that
// pause's end, and lengthens the next.
//
// Session lock held on entry.
func (sess *mqttSession) pauseWindowAcksLocked(w *mqttQoS2Win) {
	w.ackRetryWait = min(max(2*w.ackRetryWait, mqttQoS2WinRetryMin), mqttQoS2WinRetryMax)
	if w.ackRetry != nil || sess.win != w || w.t.stopped {
		return
	}
	w.ackRetry = time.AfterFunc(w.ackRetryWait, func() {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		w.ackRetry = nil
		if sess.win == w && !w.t.stopped {
			w.t.allowAcksAgain()
			sess.kickWindowLocked(w)
		}
	})
}

// observeWindowSources reads how far the consumers of the sources waited for have got, until nothing
// waits any more: the acknowledgement floor, the consumer's absence, and the message's. What waits is an
// acknowledged source to settle.
func (sess *mqttSession) observeWindowSources(w *mqttQoS2Win) {
	wait := mqttQoS2WinRetryMin
	for {
		sess.mu.Lock()
		durs, waiting, behind := w.t.observations()
		if sess.win != w || w.t.stopped || len(durs) == 0 {
			w.observing = false
			sess.mu.Unlock()
			return
		}
		sess.mu.Unlock()

		floors, gone := map[string]uint64{}, map[string]bool{}
		for _, dur := range durs {
			ci, err := sess.jsa.lookupConsumer(mqttStreamName, dur)
			switch {
			case err != nil && !isErrorOtherThan(err, JSConsumerNotFoundErr):
				gone[dur] = true
			case err == nil && ci != nil:
				floors[dur] = ci.AckFloor.Stream
			}
		}
		// The message is read only where the floor does not answer: something older is unanswered.
		var ask []*mqttQoS2WinEntry
		for _, e := range behind {
			if f, ok := floors[e.rec.U]; ok && f < e.rec.Q && len(ask) < mqttQoS2WinAbsenceReads {
				ask = append(ask, e)
			}
		}
		absent := sess.absentWindowSources(ask)

		sess.mu.Lock()
		if sess.win != w || w.t.stopped {
			w.observing = false
			sess.mu.Unlock()
			return
		}
		before := w.t.unsettled() + w.t.doneSeqs
		for dur := range gone {
			w.t.consumerGone(dur)
		}
		for dur, f := range floors {
			w.t.observedFloor(dur, f)
		}
		for _, e := range absent {
			e.absent = true
			w.t.settle(e)
		}
		w.t.relieve(behind)
		w.t.recordAnswered(waiting)
		moved := w.t.unsettled()+w.t.doneSeqs < before
		var naks []string
		if moved {
			naks = sess.deferredNaksLocked()
		}
		sess.kickWindowLocked(w)
		sess.mu.Unlock()
		sess.publishLateNAKs(naks...)
		if moved {
			wait = mqttQoS2WinRetryMin
		} else {
			wait = min(2*wait, mqttQoS2WinRetryMax)
		}
		if !w.waitsForMore(sess, wait) {
			sess.mu.Lock()
			w.observing = false
			sess.mu.Unlock()
			return
		}
	}
}

// waitsForMore paces the observer: it reads again when another source was confirmed, or after d. False
// means the server stopped.
func (w *mqttQoS2Win) waitsForMore(sess *mqttSession, d time.Duration) bool {
	sess.mu.Lock()
	idle := w.t.stopped || !w.t.owesObservation()
	sess.mu.Unlock()
	if idle {
		return true // the loop's own check ends it, under the lock that starts the next one
	}
	select {
	case <-w.confirmed:
		return true
	default:
	}
	var quit chan struct{}
	if srv := sess.serverFor(nil); srv != nil {
		quit = srv.quitCh
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-w.confirmed:
		return true
	case <-t.C:
		return true
	case <-quit:
		return false
	}
}

// mqttTestWindowFrameHook runs in the writer before each PUBLISH or PUBREL it is about to write, no
// lock held. Nil in production.
var mqttTestWindowFrameHook = new(mqttKnob[func(sess *mqttSession, packet byte, pi uint16)])

func mqttTestWindowFrame(sess *mqttSession, packet byte, pi uint16) {
	if h := mqttTestWindowFrameHook.Get(); h != nil {
		h(sess, packet, pi)
	}
}
