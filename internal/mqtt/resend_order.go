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

// THE ORDER OF THE RESENDS. A client that resumes is owed every PUBLISH it may hold unanswered again, in the
// order of the first ones whatever their QoS ([MQTT-4.4.0-1], [MQTT-4.6.0-1]), and no more at a time than
// its Receive Maximum. The two levels bring their payloads by different ways: a QoS 2 delivery of the window
// from the stream, a QoS 1 one and a shared one from an offer of their consumer, asked for by a hint. Where a
// resume restored exchanges of the window, one walk over all of them decides what goes next, until the last
// resend is out (resendTurnsLocked), and the window's reader, the hints' selector and both places that license a
// PUBLISH (send_quota.go) keep to it. At any other time the hints' own selector decides
// (takeRestoredHintsLocked).
//
// The walk holds no state: what it decides follows from what was not sent yet. A hint that went out does not
// say that an offer comes: the source can be acknowledged above its consumer's floor, and another member of a
// group can take it. So the tracked deliveries of a durable have their turn for one AckWait; after that they
// still go when their offers come and there is room, and hold back nothing.

package mqtt

import (
	"cmp"
	"slices"
	"time"
)

// mqttOwedResend is one PUBLISH owed again on this connection: the window's exchange win, or the entry tracked
// at pi.
type mqttOwedResend struct {
	dur  string
	sseq uint64
	win  *mqttQoS2WinEntry
	pi   uint16
	// writing: it is on its way out, so it has its place and only holds later ones back.
	writing bool
	// late: its turn, or that of a tracked one before it in its durable, passed without an offer.
	late bool
}

// mqttResendTurns is what may go now: send are the window's with their payload, read those whose message is to
// be read first, ask the tracked ones whose offer is asked for or expected.
type mqttResendTurns struct {
	send, read []*mqttQoS2WinEntry
	ask        []mqttOwedResend
}

// sends reports whether e has its turn and its payload.
func (r mqttResendTurns) sends(e *mqttQoS2WinEntry) bool { return slices.Contains(r.send, e) }

// asks reports whether the entry tracked at pi has its turn.
func (r mqttResendTurns) asks(pi uint16) bool {
	return slices.ContainsFunc(r.ask, func(o mqttOwedResend) bool { return o.pi == pi })
}

// mqttTakeResendTurns walks owed in source order, the late ones last, as far as room goes. Within a durable
// none goes ahead of an earlier one: those of one way follow each other, and one of the other way waits until
// the earlier ones are out, since nothing orders the two ways. One that waits takes no room from those that do
// not. At most mqttQoS2WinReadAhead of the window's have their turn at a time, which bounds the messages in
// memory.
func mqttTakeResendTurns(owed []mqttOwedResend, room int) (turns mqttResendTurns) {
	slices.SortFunc(owed, func(a, b mqttOwedResend) int {
		if a.late != b.late {
			if b.late {
				return -1
			}
			return 1
		}
		return cmp.Or(cmp.Compare(a.sseq, b.sseq), cmp.Compare(a.dur, b.dur))
	})
	type ahead struct{ win, ask, unread, all bool }
	before, window := map[string]*ahead{}, 0
	for _, o := range owed {
		b := before[o.dur]
		if b == nil {
			b = &ahead{}
			before[o.dur] = b
		}
		switch {
		case o.late:
			if room > 0 {
				room--
				turns.ask = append(turns.ask, o)
			}
		case o.writing && o.win != nil:
			b.win = true
		case o.writing:
			b.ask = true
		case b.all:
		case o.win != nil && (o.win.blocked || b.ask || window == mqttQoS2WinReadAhead),
			o.win == nil && b.win, room <= 0:
			b.all = true
		case o.win == nil:
			room--
			b.ask = true
			turns.ask = append(turns.ask, o)
		default:
			room--
			window++
			b.win = true
			if o.win.frame == nil {
				b.unread = true
				turns.read = append(turns.read, o.win)
			} else if !b.unread {
				turns.send = append(turns.send, o.win)
			}
		}
	}
	return turns
}

// resendsTogetherLocked reports whether the walk decides.
//
// Session lock held on entry.
func (sess *mqttSession) resendsTogetherLocked() bool {
	return sess.win != nil && !sess.win.t.stopped && sess.win.t.replaying
}

// stillResendsLocked reports whether a resend is left, the window's (to be sent, blocked, or being written) or a
// tracked one. A walk that started goes on to the last of both, so that what it gave a turn keeps it.
//
// Session lock held on entry.
func (sess *mqttSession) stillResendsLocked(w *mqttQoS2Win) bool {
	for _, e := range w.t.all() {
		if e.blocked || e.unsent() && !e.gone || e.prev && e.sending {
			return true
		}
	}
	for _, ack := range sess.pendingPublish {
		if sess.owesTrackedResendLocked(ack) {
			return true
		}
	}
	return len(w.quota.writing()) != 0 // it may write nothing, and is then owed again
}

// resendTurnsLocked is the walk for the session as it stands.
//
// Session lock held on entry.
func (sess *mqttSession) resendTurnsLocked() mqttResendTurns {
	w := sess.win
	if !sess.resendsTogetherLocked() {
		return mqttResendTurns{}
	}
	owed := w.t.owedResends(sess.windowFencedLocked)
	now := time.Now()
	lateFrom := map[string]uint64{}
	for pi, ack := range sess.pendingPublish {
		if !sess.owesTrackedResendLocked(ack) {
			continue
		}
		owed = append(owed, mqttOwedResend{dur: ack.jsDur, sseq: ack.sseq, pi: pi})
		if asked, ok := w.asked[mqttDeferredKey{jsDur: ack.jsDur, sseq: ack.sseq}]; ok && now.Sub(asked) >= sess.ackWaitForDurableLocked(ack.jsDur) {
			if from, ok := lateFrom[ack.jsDur]; !ok || ack.sseq < from {
				lateFrom[ack.jsDur] = ack.sseq
			}
		}
	}
	// One whose section is open holds back those behind it until that ends, whatever became of its entry.
	for _, k := range w.quota.writing() {
		owed = append(owed, mqttOwedResend{dur: k.jsDur, sseq: k.sseq, writing: true})
	}
	// One that does not come keeps the later tracked ones of its durable with it (recEarlierWaitsLocked), so a
	// turn of their own would be one more wait for nothing.
	for i := range owed {
		from, ok := lateFrom[owed[i].dur]
		owed[i].late = ok && owed[i].win == nil && !owed[i].writing && owed[i].sseq >= from
	}
	return mqttTakeResendTurns(owed, sess.resendRoomLocked())
}

// owesTrackedResendLocked reports whether ack's PUBLISH is owed again here, no section has it, and an offer of
// its source can still bring it: a restored QoS 1 allocation this connection can be sent, or an entry with a
// replay hint.
//
// Session lock held on entry.
func (sess *mqttSession) owesTrackedResendLocked(ack *mqttPending) bool {
	if ack == nil || ack.jsDur == _EMPTY_ || ack.sendNonce != _EMPTY_ {
		return false
	}
	if mqttRestoredUntransmitted(ack) {
		return !ack.fast.denied && !ack.fast.refusedHere && !ack.fast.hintExcluded
	}
	return ack.replayHint.eligible && mqttPendingRedeliverable(ack)
}

// askForResendsLocked claims the hints of the tracked deliveries whose turn it is and returns the subjects
// their NAKs go to. Their turn counts from here, whether the hint can go or not.
//
// Session lock held on entry.
func (sess *mqttSession) askForResendsLocked() (naks []string) {
	w := sess.win
	for _, o := range sess.resendTurnsLocked().ask {
		k := mqttDeferredKey{jsDur: o.dur, sseq: o.sseq}
		at, ok := w.asked[k]
		if !ok {
			at = time.Now()
			if w.asked == nil {
				w.asked = map[mqttDeferredKey]time.Time{}
			}
			w.asked[k] = at
		}
		if left := time.Until(at.Add(sess.ackWaitForDurableLocked(o.dur))); left > 0 {
			sess.wakeWithheldInLocked(left) // what waits behind it goes on then
		}
		ack := sess.pendingPublish[o.pi]
		if !sess.resendHintReadyLocked(o.pi, ack) {
			continue
		}
		if subj := sess.claimRestoredHintLocked(o.pi, ack); subj != _EMPTY_ {
			naks = append(naks, subj)
		}
	}
	return naks
}

// resendHintReadyLocked reports whether ack's hint may go: armed, not claimed on this connection, and, for a
// QoS 1 allocation, checkpoint admission open.
//
// Session lock held on entry.
func (sess *mqttSession) resendHintReadyLocked(pi uint16, ack *mqttPending) bool {
	if ack.kind != mqttPendingFast {
		return sess.replayHintSelectableLocked(pi, ack)
	}
	return ack.fast.hintArmed && sess.restoredHintsOpenLocked()
}
