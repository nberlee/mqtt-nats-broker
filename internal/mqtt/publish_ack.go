// Copyright 2020-2026 The NATS Authors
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

// Publish acknowledgements: PUBACK, PUBREC, PUBREL and PUBCOMP frames and responses, and
// processing a client's PUBACK, PUBREC and PUBCOMP.

package mqtt

import (
	"fmt"
	"sync/atomic"
)

// mqttPubResponseFrame encodes a PUBACK, PUBREC, PUBREL or PUBCOMP, shared by the raw emitter and
// the authorized PUBREL write so both put the same bytes on the wire.
func (c *client) mqttPubResponseFrame(packetType byte, pi uint16, reason byte, reasonStr string) []byte {
	proto := [5]byte{packetType, 0x2, 0, 0, 0}
	proto[2] = byte(pi >> 8)
	proto[3] = byte(pi)
	n := 4
	// A non-success reason needs the longer v5 form: PI + reason code,
	// properties omitted. Spec5 [3.4.2.1]. 3.1.1 has no reason codes.
	if reason != mqttReasonSuccess && c.mqtt.proto == mqttProtoLevel5 {
		proto[1] = 0x3
		proto[4] = reason
		n = 5
	}

	// Bits 3,2,1 and 0 of the fixed header in the PUBREL Control Packet are
	// reserved and MUST be set to 0,0,1 and 0 respectively. The Server MUST treat
	// any other value as malformed and close the Network Connection [MQTT-3.6.1-1].
	if packetType == mqttPacketPubRel {
		proto[0] |= 0x2
	}

	// A failure reason may carry a Reason String when the client permits it and
	// it fits; otherwise fall back to the fixed short form. Spec5 [3.4.2.2].
	buf := proto[:n]
	if n == 5 {
		if rs := c.mqttReasonString(packetType, reasonStr); rs != _EMPTY_ {
			w := newMQTTWriter(0)
			w.WriteByte(proto[0])
			var vh mqttWriter
			vh.WriteUint16(pi)
			vh.WriteByte(reason)
			vh.writeProperties(&mqttProperties{reasonString: rs})
			w.WriteVarInt(vh.Len())
			w.Write(vh.Bytes())
			if c.mqttFitsClientMax(w.Len()) {
				buf = w.Bytes()
			}
		}
	}

	return buf
}

// mqttTracePubResponse traces one acknowledgement-family packet the way the emitter always has.
func (c *client) mqttTracePubResponse(packetType byte, pi uint16, reason byte, trace bool) {
	if !trace {
		return
	}
	name := "(???)"
	switch packetType {
	case mqttPacketPubAck:
		name = "PUBACK"
	case mqttPacketPubRec:
		name = "PUBREC"
	case mqttPacketPubRel:
		name = "PUBREL"
	case mqttPacketPubComp:
		name = "PUBCOMP"
	}
	if reason != mqttReasonSuccess && c.mqtt.proto == mqttProtoLevel5 {
		c.traceOutOp(name, []byte(fmt.Sprintf("pi=%v rc=%v", pi, reason)))
	} else {
		c.traceOutOp(name, []byte(fmt.Sprintf("pi=%v", pi)))
	}
}

// Process a PUBACK (QoS1) or a PUBREC (QoS2) packet, acting as Sender. Set
// isPubRec to false to process as a PUBACK. reason is the MQTT 5.0 reason code
// (Success for 3.1.1 or the short form). A PUBREC carrying a failure code
// (>= 0x80) means the receiver rejected the QoS2 message: per Spec5 [4.3.3] the
// sender MUST NOT send a PUBREL and treats the message as unacknowledged/done,
// so we release the packet identifier and stop redelivery without moving it
// into the PUBREL (awaiting-PUBCOMP) state.
//
// Runs from the client's readLoop. No lock held on entry.
func mqttPublishAckMayReleaseSlot(isPubRec, pubRecFailed, deferredRelease bool) bool {
	// A successful PUBREC moves the slot to its PUBREL phase, even when its outcome is not
	// known yet, and the slot must keep the same owner until PUBCOMP. The send-settlement path owns every
	// deferred release, so this handler must not race it either.
	return !deferredRelease && (!isPubRec || pubRecFailed)
}

// mqttTestPubRecHandoffV holds a successful PUBREC just after its handoff released the session
// lock, before its durable intent: the exchange is past PUBREC in memory and nothing durable has
// moved. Nil outside tests.
var mqttTestPubRecHandoffV atomic.Pointer[func(pi uint16)]

func (c *client) mqttProcessPublishReceived(pi uint16, isPubRec bool, reason byte) (err error) {
	sess := c.mqtt.sess
	if sess == nil {
		return errMQTTInvalidSession
	}

	pubRecFailed := isPubRec && reason >= 0x80

	var jsAckSubject string
	var removed *mqttPending
	// ownPubRel: this PUBREC advanced its exchange, whose PUBREL goes out on return.
	var ownPubRel bool
	defer func() {
		if ownPubRel && err == nil {
			sess.queuePubRel(c, pi)
		}
	}()
	sess.mu.Lock()
	// Must be the same client, and the session must have been setup for QoS2.
	if sess.c != c {
		sess.mu.Unlock()
		return errMQTTInvalidSession
	}
	// What the client answered leaves its quota here, whatever the exchange's records still need.
	packet := byte(mqttPacketPubAck)
	if isPubRec {
		packet = mqttPacketPubRec
	}
	if sess.sendQuotaLocked(c).answer(packet, pi, pubRecFailed) {
		defer sess.afterSendPlace(true)
	}
	if owned, naks := sess.windowPubRecLocked(c, pi, isPubRec, pubRecFailed); owned {
		sess.mu.Unlock()
		sess.publishLateNAKs(naks...)
		return nil
	}
	if ack := sess.pendingPublish[pi]; ack != nil && (ack.kind == mqttPendingFast || ack.fastHold) {
		sess.processFastAckLocked(c, pi, ack, isPubRec)
		return nil
	}
	if sess.pendingPublish[pi] == nil &&
		!(isPubRec && !pubRecFailed && sess.pendingPubRel[pi] != nil) {
		arrival := mqttAckArrival{Packet: mqttPacketPubAck, Reason: reason}
		if isPubRec {
			arrival.Packet = mqttPacketPubRec
		}
		binding, phase := sess.resolveAbandonedAckLocked(pi, arrival)
		if binding == nil {
			sess.mu.Unlock()
			return nil // No captured obligation: never read an occupant by PI to invent one.
		}
		ack := mqttAckSnapshot(binding)
		if phase != mqttExchangePubRecObserved {
			sess.holdTerminalCleanupLocked(pi, binding.nonce)
			if ack.slot.namesSource() { // a retained abandonment settles no source (issue #107 7c)
				sess.holdTerminalSourceLocked(ack.slot)
			}
		}
		sess.mu.Unlock()
		// Terminal completion settles the source from the durable register reply.
		// Successful PUBREC retains its independent intent/materialization owner.
		if phase == mqttExchangePubRecObserved {
			switch sess.intendPubRelSlot(c, ack) {
			case mqttPubRelIntentUnresolved, mqttPubRelIntentStillOwed:
				sess.scheduleIntentResolution(c, pi, ack)
			case mqttPubRelIntentConfirmed:
				// An ABANDONED RETAINED exchange's advance created its canonical PUBREL (issue #107 7c):
				// nothing is materialized, so the PUBREL entry is installed here and emitted from it.
				if binding.selfContained() {
					sess.continueAbandonedRetainedPubRel(c, pi, ack)
				}
			case mqttPubRelIntentNotRecorded:
				// PROVEN NOT RECORDED, on a retained exchange: the client's PUBREC is answered by
				// nothing on this connection — no materializer, no rollback to a PUBLISH — so it is
				// closed, as a live PUBREC whose advance is not recorded is; the resume restores
				// the ACK-only identity and the client's PUBREC is taken again.
				if binding.selfContained() {
					return errMQTTPubRelIntentNotRecorded
				}
			}
		} else {
			sess.completeAcknowledgedPublish(c, pi, ack)
		}
		return nil
	}
	if ack := sess.pendingPublish[pi]; ack != nil && !ack.acts() {
		// A reservation that this acknowledgement cannot legitimately advance, declined
		// before any irreversible work — trackAsPubRel, the PUBLISH untrack, the PUBREL
		// store, the source ack and the register release all happen below this point.
		//
		// A MARKER-OPAQUE reservation is the fourth shape, declined for regForeign's
		// reason: whether its PUBLISH was ever transmitted is unknown, so nothing here may
		// settle the exchange; the next resume reads the pair whole (N-7.2).
		//
		// FOUR shapes reach here (the marker-opaque reservation above and the three below),
		// and what unifies them is that this handler cannot ADVANCE any of them safely —
		// not that the acknowledgement must be illegitimate. R1 makes the illegitimacy
		// argument hold for an ordinary allocation, whose PUBLISH was never sent. It does
		// NOT hold for one that adopted an occupant: the same-source replacement arm
		// preserves a live occupant's QoS precisely because the client may already be
		// holding that exchange, so its acknowledgement can be entirely legitimate. The
		// decline is still correct, for the mechanical reasons below, and it is not
		// self-healing: nothing replays a discarded acknowledgement. A confirmed store
		// clears regPending and a LATER acknowledgement can proceed, ordinarily after
		// another PUBLISH — conditional progress, not a guarantee.
		//
		//   - regForeign: the register behind this identifier is a record recovery could not
		//     interpret, so the exchange is not this object's to advance.
		//   - regPending: allocated but its register store has not confirmed. Accepting a
		//     PUBREC here would tear down the PUBLISH entry, so the store then finds it gone
		//     and transmits nothing, and ack the source away: the source is lost. The failed
		//     arm untracks and acks the source too, the same loss.
		//   - regCancelled: a settled-but-unproven cancellation placeholder is bodyless and
		//     equally never transmitted; a spurious success would convert it into the same
		//     bodyless PUBREL shape.
		//
		// For regForeign, acting would convert the reservation into durable state for an
		// exchange this object does not own — an UNCORRELATED PUBREL a later resume reads as
		// identifier-first with no source mapping, conflicting with the still-live register.
		// Decline is identical for all three: the reservation stands, nothing durable is
		// written, and a conforming client's real acknowledgement arrives only after the
		// PUBLISH is actually transmitted (regPending cleared) or once recovery has resolved
		// the reservation (regForeign). This is a shared PUBACK/PUBREC handler,
		// so a spurious QoS 1 PUBACK of a never-transmitted PUBLISH is declined the same way,
		// which is equally correct under R1.
		sess.mu.Unlock()
		return nil
	}
	if isPubRec && !pubRecFailed {
		// A DUPLICATE PUBREC is classified BEFORE either map is touched, and that order is
		// the whole point.
		//
		// The client may retransmit PUBREC ([MQTT-4.3.3]) and the original handoff has then
		// already replaced pendingPublish[pi] with a PUBREL entry. Calling trackAsPubRel
		// first would overwrite that live entry with an empty placeholder, and the rest of
		// this handler would then find nothing to work from — no source, and no exchange
		// identity for the record it is about to store. The store would be refused, the
		// rollback would delete the placeholder, and the handler would return an error that
		// TERMINATES THE CONNECTION, taking the live PUBREL tracking with it. A legitimate
		// duplicate acknowledgement must not do any of that.
		//
		// The PUBLISH entry's absence is what identifies the duplicate: this exchange is
		// already past PUBREC, so there is nothing to hand off and nothing to store. The
		// existing PUBREL entry keeps its own identity and its own ack subject.
		//
		// But it must be ANSWERED, not merely left alone. A client retransmits PUBREC
		// precisely because it did not receive the PUBREL ([MQTT-4.3.3]), so returning
		// silently leaves it waiting for JetStream's AckWait — a configurable interval that
		// can be long — and at a Receive Maximum of 1 that stalls the session's whole
		// outbound QoS 1/2 stream behind one exchange. An earlier revision of this branch
		// did exactly that, and its comment claimed the retransmission was "answered by the
		// exchange that already exists", which nothing performed.
		//
		// The answer is a NEW PUBREL action, acquired on the register and written from the
		// canonical record, with its fencing, its send holds and its acknowledgement debt.
		if _, hasPub := sess.pendingPublish[pi]; !hasPub {
			if _, hasRel := sess.pendingPubRel[pi]; hasRel {
				sess.mu.Unlock()
				sess.queuePubRel(c, pi)
				return nil
			}
		}
		// A section still transmitting this PUBLISH is told FIRST, while the entry it was opened
		// for is still resident to name it: the PUBREC moves the exchange past its PUBLISH, so
		// that section must not now begin its write (issue #117).
		sess.answerOpenPublishLocked(pi)
		sess.trackAsPubRel(pi)
	}
	// An IDENTIFIER-FREEING acknowledgement arriving while this entry's transmission has
	// not returned parks its freeing half instead of performing it (issue #89 WP5, class D).
	// TCP ordering proves only that this acknowledgement followed an EARLIER
	// transmission; it says nothing about a concurrent REDELIVERY of the same entry whose
	// write is blocked on this same connection, the read loop and the JetStream
	// dispatcher being different goroutines. Freed here, the identifier is re-minted and
	// the new exchange's PUBLISH queues behind the blocked duplicate under one identifier.
	//
	// A SUCCESSFUL PUBREC is exempt and needs no transfer machinery: it replaces the
	// entry with a PUBREL one, and the identifier is held by the sendsInFlight registry
	// rather than by either entry.
	deferredRelease := false
	if !isPubRec || pubRecFailed {
		kind := mqttSendSettleAckComplete
		if pubRecFailed {
			kind = mqttSendSettlePubRecFailed
		}
		// The acknowledged PUBLISH is not written by a section still open for it (issue #117); the
		// settle parked below still runs at that section's end.
		sess.answerOpenPublishLocked(pi)
		if sess.condemnSendLocked(pi, kind) {
			// The protocol-visible work below proceeds on a SNAPSHOT — the response
			// packet and the source acknowledgement free no identifier — while the
			// untrack and the register delete wait for endSend.
			snap := *sess.pendingPublish[pi]
			removed, deferredRelease = &snap, true
		}
	}
	// The nonce whose identifier the untrack below holds, if any. Released on return unless
	// the terminal completion took the hold over: arms that never run it — a drained source —
	// would otherwise leak the identifier for the life
	// of the session.
	var heldTerminalNonce string
	if !deferredRelease {
		removed = sess.untrackPublishEntry(pi, mqttUntrackAnswered)
		if removed != nil && removed.slot.slotOK() &&
			mqttPublishAckMayReleaseSlot(isPubRec, pubRecFailed, deferredRelease) {
			// The acknowledged exchange's IDENTIFIER stays held, in this same critical
			// section, until its terminal cleanup is confirmed — capacity is freed as the
			// protocol says, the identifier is not (holistic review round 1, finding 5).
			sess.holdTerminalCleanupLocked(pi, removed.slot.nonce)
			heldTerminalNonce = removed.slot.nonce
		}
	}
	if removed != nil {
		jsAckSubject = removed.jsAckSubject
		// A retained exchange's acknowledgement settles no source (issue #107 7c), so it installs no
		// source owner: its identifier hold above is released by the terminal attempt itself.
		if (!isPubRec || pubRecFailed) && removed.slot.slotOK() && removed.slot.namesSource() {
			sess.holdTerminalSourceLocked(removed.slot)
		}
	}
	// PUBACK / failed PUBREC freed an in-flight slot (a successful PUBREC is
	// net-zero under a Receive Maximum and yields no NAKs): release withheld
	// deliveries promptly. Spec5 [4.9].
	deferredNaks := sess.deferredNaksLocked()
	sess.mu.Unlock()
	if isPubRec && !pubRecFailed {
		if h := mqttTestPubRecHandoffV.Load(); h != nil {
			(*h)(pi)
		}
	}

	// PROTOCOL EVIDENCE (N-8.3 items 1 and 3): the client's acknowledgement proves the
	// PUBLISH was received, so the exchange's unsent marker — if the sender's own delete
	// was lost — is cleaned here, at the sequence the entry captured (row 21). A none-held
	// entry has nothing captured and is met by terminal cleanup's reload instead. Issued
	// outside the lock and never awaited; a register the section still owns is untouched.
	if removed != nil && removed.markerSeq != 0 && removed.slot.name.subject != _EMPTY_ && sess.asm != nil {
		sess.asm.cleanMarkerAfterEvidence(c, removed.slot.name.subject, removed.markerSeq)
	}

	// While the freeing half is parked, the register delete is parked with it: endSend
	// owns both, and issuing the delete here would remove the identity of a PUBLISH still
	// being written.
	terminalOwned := false
	defer func() {
		if heldTerminalNonce != _EMPTY_ && !terminalOwned {
			sess.releaseTerminalCleanupHold(pi, heldTerminalNonce)
		}
	}()
	releaseRegister := func(ack *mqttPending) {
		// ONE GATE FOR THE WHOLE-LIFE RULE. After a successful PUBREC the slot belongs to the
		// PUBREL exchange also while the advance is unresolved and the slot still reads PUBLISH,
		// so that shape is no permission to run the PUBLISH-completion delete.
		if !mqttPublishAckMayReleaseSlot(isPubRec, pubRecFailed, deferredRelease) {
			return
		}
		// THE DURABLE TERMINAL PHASE COMES FIRST, and the release is its consequence
		// rather than its equal. Deleting straight from `publish` is what left terminal
		// authority existing only in this goroutine: a peer, or this broker after a
		// restart, would find an ordinary `publish` slot with nothing positive to
		// release it on.
		//
		// A failed advance withholds the release. The slot, the identifier and its
		// Receive Maximum capacity stay held, and recovery finishes the exchange from
		// the phase it finds — which is exactly the case that must NOT be papered over
		// by deleting anyway.
		//
		// A step that cannot be confirmed NOW is handed to the terminal continuation with the
		// identifier still held, never dropped: before, a failed advance only logged and a
		// failed delete was ignored, and a connected idle session had no continuation at all.
		terminalOwned = true
		if ack.res == nil {
			// No section ever opened for this exchange — an entry recovery installed, for one;
			// an admitted retained exchange opens one like any other since issue #107 7c — so
			// there is no acquisition to wait on and the entry's own captured identity is the
			// binding.
			sess.completeAcknowledgedPublish(c, pi, ack)
			return
		}
		// THROUGH THE CELL, even here (holistic review round 7, finding 1): an acquisition
		// whose outcome is still unresolved may already have advanced the record past this
		// entry's captured counter, and this path is reached AFTER the section closed, which
		// the token-keyed hand-off did not cover.
		sess.mu.Lock()
		run, bound := sess.registerAckCleanupLocked(ack.res, pi)
		sess.mu.Unlock()
		if run {
			sess.completeAcknowledgedPublish(c, pi, &mqttPending{slot: bound})
		}
	}

	if isPubRec && !pubRecFailed {
		// THE PUBREC HANDOFF. The slot is no longer DELETED here: it is re-phased to
		// pubrel_ready and carries the exchange for the rest of its life, which is what
		// makes it the identifier's single durable claimant rather than one of two
		// independently changing durable sets nothing could arbitrate between.
		//
		// THE ADVANCE CREATES THE CANONICAL PUBREL in the register's own space, in one batch with
		// the phase: only an exchange that carries its own message (a retained copy, a stored
		// body) is admitted at QoS 2 here, and the PUBREL goes out once this handler releases the
		// locks. An ordinary QoS 2 delivery is the window's (qos2_window.go).
		//
		// A refusal rolls the whole PUBREC back through the existing arm below, rather
		// than storing under a slot that still reads PUBLISH.
		intent := sess.intendPubRelSlot(c, removed)
		switch intent {
		case mqttPubRelIntentNotRecorded, mqttPubRelIntentEnded, mqttPubRelIntentOther:
			err = errMQTTPubRelIntentNotRecorded
		case mqttPubRelIntentUnresolved, mqttPubRelIntentStillOwed:
			// No rollback over a phase that may be durable: the placeholder stays and an
			// identity-bound resolver decides.
			err = errMQTTPubRelIntentNotRecorded
			sess.scheduleIntentResolution(c, pi, removed)
		default:
			ownPubRel = true
		}
		if err != nil {
			// The in-memory state was advanced BEFORE the durable one. An advance that is proven not
			// recorded leaves the exchange in PUBLISH, so the entry goes back to it. One that may be
			// recorded does not go back: that would contradict the record, which says the client's
			// PUBREC was taken. Its placeholder holds the identifier.
			//
			// KEYED ON THE CLASSIFIED INTENT, never on the slot's existence: a slot whose intent
			// CAS definitely failed still reads PUBLISH, and suppressing the rollback there
			// stranded the placeholder with nothing enrolled (holistic review round 1,
			// finding 4). Confirmed and unresolved intents are the two that may be durable.
			sess.mu.Lock()
			if ack, ok := sess.pendingPubRel[pi]; ok && ack != nil && ack.jsAckSubject == _EMPTY_ &&
				!intent.intentRecorded() {
				delete(sess.pendingPubRel, pi)
				sess.retrackPublishLocked(c, pi, removed)
			}
			sess.mu.Unlock()
			// Failure to send out PUBREL will terminate the connection.
			return err
		}
	}

	// Send the ack to JS to remove the pending message from the consumer. On a
	// failed PUBREC this still applies: the receiver has rejected the message,
	// so it must not be redelivered.
	//
	// The QoS 2 slot is retained and re-phased through PUBCOMP; QoS 1 and rejected
	// deliveries still release their register here. The per-branch ordering remains
	// important because a source acknowledgement must be confirmed before its durable
	// suppression or retirement evidence can be removed.
	switch {
	case removed != nil && removed.kind == mqttPendingRetained && isPubRec && !pubRecFailed:
		// A RETAINED exchange past PUBREC has no source to acknowledge and nothing to retire
		// (issue #107 7c): its PUBREL is the canonical the advance created, emitted on return.
	case removed != nil && (!isPubRec || pubRecFailed) && removed.slot.slotOK():
		// Advance the protocol now; only the terminal owner may settle this source.
		releaseRegister(removed)
		// A RETAINED exchange's ending is the wake for its copy's reclamation (issue #107 7c). A stored
		// message goes with its terminal register (recoverPublishTerminalSlot).
		if removed.kind == mqttPendingRetained && removed.retainedInc != _EMPTY_ {
			sess.wakeRetainedReclaim(removed.ev.gen, removed.retainedInc)
		}
	case removed != nil && removed.slot.abandonedAck != nil:
		// C4 source-settlement seam for a live PUBREC that raced durable abandonment.
		// Protocol advancement is independent; its source reply is not ACK authority.
		releaseRegister(removed)
	case deferredRelease && sess.drainOwnsSource(removed):
		// PARKED WITH THE SETTLEMENT, and so is the source acknowledgement the drain owns.
		//
		// The send section that transmitted this PUBLISH is still open, which is why the
		// register delete was parked on it above ("issuing the delete here would remove the
		// identity of a PUBLISH still being written"). Finalizing the drain here releases
		// that same register, so it has to wait for the same event: run now, it deletes under
		// the writer's live action — the premature release C-IV arm 2 refuses — or, with the
		// arm in force, it is refused — after first PERSISTING a release request for a
		// register the writer still owns, a durable obligation that is known to be doomed.
		// endSendWith's settlement runs the finalize once the section closes, which is the
		// one event that can complete it.
	case sess.finalizeDrainSource(c, removed):
		// A drained source, already resolved (or resolving) by the drain state machine,
		// which owns the ack.
		//
		// The slot owns the exchange for its whole life and was re-phased at the store.
		//
		// THE ACKNOWLEDGED EXCHANGE'S OWN TERMINAL CLEANUP STILL RUNS (issue #100, holistic
		// review round 7). "The source was handled" is not "the register disappeared": the
		// drain's release legitimately PRESERVES a transmitted register under Reserved
		// authority, and it can equally be refused or come back indeterminate. Skipping the
		// cleanup here left the deferred hold to be dropped with nothing having confirmed
		// the slot gone, so the identifier became allocatable over a surviving register.
		//
		// releaseRegister self-gates on mqttPublishAckMayReleaseSlot, so a successful PUBREC
		// — where the slot owns the PUBREL phase — still does nothing here, exactly as
		// before. What changes is only the case that owed a confirmation and never got one.
		releaseRegister(removed)
	default:
		// A PUBACK or a failed PUBREC of an entry with no usable durable slot. The register
		// goes first, then the ordinary fire-and-forget ack: a lost ack costs one re-offer, which the
		// source's own retirement and acknowledged-source record answer.
		releaseRegister(removed)
		if !sess.disposalBlocksReply(jsAckSubject) {
			_, _ = sess.submitSourceAck(jsAckSubject, false, nil)
		}
	}
	for _, subj := range deferredNaks {
		sess.jsa.sendMsg(subj, AckNak)
	}
	return nil
}

func (c *client) mqttProcessPubAck(pi uint16) error {
	return c.mqttProcessPublishReceived(pi, false, mqttReasonSuccess)
}

func (c *client) mqttProcessPubRec(pi uint16, reason byte) error {
	return c.mqttProcessPublishReceived(pi, true, reason)
}

// mqttTestPubCompDischargeHookV pauses PUBCOMP after its first recovery check,
// before obligation discharge, with sess.mu released. Nil outside tests.
var mqttTestPubCompDischargeHookV atomic.Pointer[func(sess *mqttSession, pi uint16)]

// Runs from the client's readLoop. No lock held on entry.
func (c *client) mqttProcessPubComp(pi uint16) {
	sess := c.mqtt.sess
	if sess == nil {
		return
	}

	// NOTHING IS REMOVED YET. The obligations below are resolved first, and only a
	// PUBCOMP that will actually acknowledge removes the entry.
	//
	// Untracking up front and withholding afterwards destroys the very evidence the
	// withholding protects: bumpPI treats an identifier with a pendingPubRel entry as in
	// use, so a removed-then-withheld entry frees its packet identifier while its exchange
	// is still open.
	sess.mu.Lock()
	if sess.c != c {
		sess.mu.Unlock()
		return
	}
	// The acknowledgement [MQTT-2.3.1-4] frees a PUBREL's identifier at has now been
	// received, so the debt it answers is consumed HERE — before the obligations below,
	// which record the completion and can fail. Those are different questions: an
	// answered PUBREL is not sent again while its completion is unrecorded, so the
	// accounting stays exact. Deferring the consume below the gates instead would never
	// release the identifier (issue #91).
	if sess.sendQuotaLocked(c).answer(mqttPacketPubComp, pi, false) {
		defer sess.afterSendPlace(true)
	}
	if owned, left, naks := sess.windowPubCompLocked(c, pi); owned {
		sess.mu.Unlock()
		sess.publishLateNAKs(naks...)
		if left {
			sess.windowEntriesLeft()
		}
		return
	}
	sess.consumePubRelAckLocked(c, pi)
	if sess.recoveryPIHeldLocked(pi) {
		sess.mu.Unlock()
		return
	}
	first := sess.pendingPubRel[pi]
	sess.mu.Unlock()
	if first == nil {
		// A stray PUBCOMP may consume owner-scoped send debt, but it owns no pending entry. In particular it must not continue across this unlock
		// and remove an exchange that a concurrent delivery installs under the same PI.
		return
	}

	if h := mqttTestPubCompDischargeHookV.Load(); h != nil {
		(*h)(sess, pi)
	}

	// RE-VALIDATED: the lock was released above, and a teardown can have cleared pendingPubRel,
	// or a clean start or a takeover can have rebound the session and re-minted this identifier
	// for a NEW incarnation. Untracking blind there removes an exchange that is not the one this
	// PUBCOMP answered.
	sess.mu.Lock()
	if sess.c != c {
		sess.mu.Unlock()
		return
	}
	ack := sess.pendingPubRel[pi]
	if sess.recoveryPIHeldLocked(pi) || ack == nil || ack.kind != mqttPendingRetained || ack.regNonce != first.regNonce {
		sess.mu.Unlock()
		return
	}
	if ack.regSeq != 0 && (!ack.slot.slotOK() || ack.slot.name.subject == _EMPTY_ ||
		ack.slot.name.pi != pi || ack.slot.seq == 0 || ack.slot.nonce != ack.regNonce) {
		// A PUBREL entry must carry the durable slot its exchange was admitted on. Freeing local
		// custody over an incomplete reference would leave the whole-life owner unterminated.
		sess.mu.Unlock()
		return
	}
	// The slot reference is captured BEFORE the untrack, because the untrack is what
	// drops the entry that carries it. Without this the terminal transition below would
	// have nothing to address, and a sequence-addressed fallback is the addressing issue #38
	// forbids.
	termSlot := ack.slot
	// Replace the delivered entry with a terminal reservation under the SAME lock. The
	// confirmed slot delete below performs round trips, and an outbound
	// callback may allocate concurrently with them; an unlock between removal and this
	// placeholder would let bumpPI re-mint the identifier while its durable slot remained.
	terminalReserved := sess.pubCompConvertLocked(pi, ack, termSlot)
	// Read AFTER the untrack, so it sees the Receive Maximum slot this PUBCOMP just
	// completed — and only on this path, because a withheld exchange freed nothing. A
	// terminal cleanup reservation is not client-held protocol debt, but it deliberately
	// continues consuming the conservative local cap until cleanup is confirmed.
	deferredNaks := sess.deferredNaksLocked()
	sess.mu.Unlock()

	// THE TERMINAL RELEASE. The slot owns the exchange for its whole life, and this is where that
	// life ends. The delivered entry has already become a terminal placeholder, so the in-memory
	// and durable reservations overlap until cleanup is confirmed; a crash leaves a terminal slot
	// recovery finishes. An indeterminate cleanup keeps the reservation and retries.
	res, heldLocally := sess.settlePubComp(termSlot)
	// Every unsettled cleanup below goes to ONE owner, the completion worker.
	if !res.recorded {
		// THE COMPLETION IS UNCONFIRMED: the worker records it, and the reservation holds the
		// identifier until then.
		sess.enrolPubCompOwed(c, termSlot)
		for _, subj := range deferredNaks {
			sess.jsa.sendMsg(subj, AckNak)
		}
		return
	}
	switch res.outcome {
	case mqttTerminalDone:
		if terminalReserved {
			sess.releaseTerminalReservation(termSlot)
		}
	case mqttTerminalHeldByAction:
		// The client has completed the exchange, but a PUBREL write under this identifier
		// is still out, so terminal cleanup is the HOLDER'S to finish when its drain ends.
		//
		// The in-memory entry goes ONLY IF this broker's own action is what holds it: its hold
		// then carries the reservation until the write returns, and keeping the entry too would
		// consume Receive Maximum for an exchange the client already completed. A token with NO
		// matching local action is a holder this broker cannot see finish, so the reservation
		// stays and is reconciled — a live token owns the identifier until it drains (C-IV arm
		// 2), and freeing it on a PUBCOMP would be the premature release the arm exists to
		// refuse.
		//
		// "This broker's own action" means the live local action
		// holding EXACTLY the token finalize observed: any live reservation (an exclusion, an
		// older action whose successor holds the durable token) proves no drain will clear it.
		//
		// The delegation also MARKED that action answered before the reservation goes
		// (settlePubComp): a redelivery that acquired it and has not bound yet would
		// otherwise find no reservation and write.
		switch {
		case heldLocally:
			if terminalReserved {
				sess.releaseTerminalReservation(termSlot)
			}
		default:
			sess.enrolPubCompOwed(c, termSlot)
		}
	default: // mqttTerminalIndeterminate, with the completion recorded
		// A failed terminal scan or store operation is not proof that the durable owner
		// slot is gone. Keep the identifier unavailable in this process until a retry
		// proves the consequence.
		sess.enrolPubCompOwed(c, termSlot)
	}

	for _, subj := range deferredNaks {
		sess.jsa.sendMsg(subj, AckNak)
	}
}
