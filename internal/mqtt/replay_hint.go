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

// THE REPLAY HINT: a NAK this process owes an exchange's replay, because nothing else would bring
// its re-offer before the consumer's AckWait (docs/ARCHITECTURE.md, "Outbound in-flight registers",
// "A restored register delivery is re-offered at once"; issue #263). Two places arm it, and nothing
// else:
//
//   - the custody-gated PUBLISH install of register recovery (recoverInflightRegisters): an exchange
//     rebuilt from its register after a takeover by another broker or a restart has no reply of this
//     process, and its payload comes with the source's next offer. Every ordinary source register
//     records the reply its source was offered under (source_ack_reply, shape-checked to bind the
//     source), and the pinned server honours a NAK on any delivery attempt of a still-pending
//     sequence, so the NAK goes on that recorded reply, verbatim. Never armed by the constructor,
//     which also builds placeholders and reservations that must never be re-offered as a replay.
//   - the resume's replay allowance (resendPendingRedelivery): a replay it cuts would otherwise
//     wait for AckWait; armed, the freed-slot pass takes it when capacity returns. Its NAK goes on
//     the entry's own reply.
//
// ARMED ends for good when an offer of its source reaches the entry (the replay came), when this
// binding's read finds the source gone, or with the entry. CLAIMED ON is the binding whose NAK went:
// one NAK per entry per binding, and a same-process rebind keeps the arming, so the next binding
// hints an entry whose claimed re-offer never arrived. The selector is the restored-hint selector
// (takeRestoredHintsLocked), under the replay allowance and source order the fast path's hints use.
// Shared group sources are included: the NAK asks the GROUP for a re-offer, which another member may
// take. A hint grants nothing, and AckWait stays the fallback (a lost NAK, a delivery sequence the
// consumer's acknowledgement floor has passed).

package mqtt

import "weak"

// mqttReplayHint is an entry's replay hint state.
type mqttReplayHint struct {
	eligible  bool
	claimedOn weak.Pointer[client]
}

// armRegisterHintLocked makes a just-installed recovered entry eligible when it is an acting
// PUBLISH over a source register whose recorded reply binds its source. Called only from the
// custody-gated install, with the entry already in pendingPublish at pi.
//
// Session lock held on entry.
func (sess *mqttSession) armRegisterHintLocked(pi uint16, ack *mqttPending, rec *mqttInflightRecord) {
	if ack == nil || ack.kind != mqttPendingOrdinary || !mqttOrdinarySourceRegister(rec) ||
		!mqttSourceAckReplyBinds(rec.SourceAckReply, mqttInflightSourceStream(rec.Dur), rec.Dur, rec.Seq) ||
		ack.sourceAckReply != rec.SourceAckReply || ack.jsAckSubject != _EMPTY_ {
		return
	}
	ack.replayHint = mqttReplayHint{eligible: true}
	sess.indexReplayHintLocked(pi)
}

// armCutReplayHintLocked arms the replay hint of an entry the resume's allowance cut from its replay.
// A fast allocation is excluded: its restored hints are its own (qos1_restore.go).
//
// Session lock held on entry.
func (sess *mqttSession) armCutReplayHintLocked(pi uint16) {
	ack := sess.pendingPublish[pi]
	if ack == nil || ack.kind == mqttPendingFast || ack.replayHint.eligible || mqttReplayHintSubject(ack) == _EMPTY_ {
		return
	}
	ack.replayHint = mqttReplayHint{eligible: true}
	sess.indexReplayHintLocked(pi)
}

// mqttReplayHintSubject is the reply an armed entry's NAK goes to: its own reply of this process when
// it has one, else the source reply its register recorded.
func mqttReplayHintSubject(ack *mqttPending) string {
	if ack.jsAckSubject != _EMPTY_ {
		return ack.jsAckSubject
	}
	return ack.sourceAckReply
}

// endReplayHintLocked ends ack's hint for good.
//
// Session lock held on entry.
func (sess *mqttSession) endReplayHintLocked(pi uint16, ack *mqttPending) {
	if ack == nil || !ack.replayHint.eligible {
		return
	}
	ack.replayHint = mqttReplayHint{}
}

// indexReplayHintLocked records pi as a candidate for the selector. The index holds identifiers, not
// entries: an armed entry is found through pendingPublish, and the arming is the entry's own state.
//
// Session lock held on entry.
func (sess *mqttSession) indexReplayHintLocked(pi uint16) {
	if sess.replayHintPIs == nil {
		sess.replayHintPIs = make(map[uint16]struct{})
	}
	sess.replayHintPIs[pi] = struct{}{}
}

// replayHintSelectableLocked reports whether ack's hint may go on the current binding now: still
// the entry at pi, eligible, not yet claimed on this binding, no send section open, and an entry the
// resume may re-offer at all.
//
// Session lock held on entry.
func (sess *mqttSession) replayHintSelectableLocked(pi uint16, ack *mqttPending) bool {
	return ack != nil && sess.c != nil && sess.pendingPublish[pi] == ack && ack.replayHint.eligible &&
		ack.replayHint.claimedOn != weak.Make(sess.c) && ack.sendNonce == _EMPTY_ &&
		mqttPendingRedeliverable(ack) && mqttReplayHintSubject(ack) != _EMPTY_
}

// replayHintCandidatesLocked is every entry whose replay hint may go now. An index entry whose entry
// left or lost its hint is dropped; one claimed on this binding or with
// a send section open stays indexed for a later binding or pass.
//
// Session lock held on entry.
func (sess *mqttSession) replayHintCandidatesLocked() []mqttRestoredHint {
	var out []mqttRestoredHint
	for pi := range sess.replayHintPIs {
		ack := sess.pendingPublish[pi]
		if ack == nil || !ack.replayHint.eligible {
			delete(sess.replayHintPIs, pi) // the entry left, or its hint ended
			continue
		}
		if sess.replayHintSelectableLocked(pi, ack) {
			out = append(out, mqttRestoredHint{pi: pi, ack: ack})
		}
	}
	return out
}

// claimReplayHintLocked records the claim on the current binding and returns the subject the NAK
// goes to, verbatim.
//
// Session lock held on entry.
func (sess *mqttSession) claimReplayHintLocked(ack *mqttPending) string {
	ack.replayHint.claimedOn = weak.Make(sess.c)
	subj := mqttReplayHintSubject(ack)
	if h := mqttTestRestoredHintHook.Get(); h != nil && !h(sess, subj) {
		return _EMPTY_
	}
	return subj
}
