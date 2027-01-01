// The durable PUBREL action claim: the mechanism that lets one broker transmit a stored
// PUBREL while every other writer refuses, and that keeps refusing THROUGH the write.
//
// # Why a re-read is not enough, restated here because this is where it is exercised
//
// Broker A reads the slot, pauses before transmitting; broker B performs the peer terminal
// release; a later exchange installs a new slot under that identifier; A resumes and
// transmits the stale PUBREL under an identifier another exchange now owns. That is
// issue #94's whole population. `sendsInFlight` is process-local and fences nothing across
// brokers, so moving the read closer to the write only narrows the window.
//
// A successful CAS is different in kind: it establishes an invariant that REMAINS TRUE
// THROUGH the action. While an action is live, custody transfer, slot replacement,
// ordinary deletion, identifier release and terminal deletion all refuse — see the phase
// gate — and only the action's own holder may drain it.
//
// # Arming before the CAS, and why the order is the correctness property
//
// The tentative holder is installed and its abort armed BEFORE the CAS request can be
// issued. Otherwise a CAS that lands while the caller is unwinding — an ordinary panic, an
// early return — leaves a durable action with no local holder and therefore no drain, and
// that is the abandoned-action residual manufactured out of a recoverable failure.
//
// # There is no lease, no TTL and no steal
//
// A lease would not make this correct. A broker can pause AFTER its own expiry check, let
// the lease lapse, and resume into the same stale write; and an MQTT client cannot
// validate a fencing token, so the external effect is not fenceable downstream. An
// abandoned action therefore holds its identifier until its own holder drains it, the
// generation is discarded, or an operator intervenes — a real availability cost, stated as
// such in docs/CONFORMANCE.md rather than disguised as bounded failover.

package mqtt

import (
	"errors"
	"math/rand"
	"time"
)

// errMQTTPubRelIntentNotRecorded aborts a PUBREC whose advance past PUBREC could not be made durable:
// the exchange restarts, which is the recoverable direction.
var errMQTTPubRelIntentNotRecorded = errors.New(
	"mqtt: the exchange's advance past PUBREC could not be recorded")

// intendPubRelSlot records, DURABLY AND BEFORE ANY PUBREL, that this exchange is past PUBREC: the
// slot moves to pubrel_ready, its canonical PUBREL is created and the exchange records the ownership
// transfer, in ONE batch. A crash therefore never leaves an ordinary `publish` slot under an
// identifier the client has already answered, which a peer could legitimately reap.
//
// IT IS A MONOTONE PHASE, NEVER A HOLDER-EXCLUSIVE ACTION: a holder-exclusive intent would be
// permanently pinned by a crash after the CAS, with no other broker able to advance it.
//
// Session lock NOT held on entry.
func (sess *mqttSession) intendPubRelSlot(c *client, ack *mqttPending) (out mqttPubRelIntentOutcome) {
	// A FOREGROUND authority operation for its whole span: the retained background writers yield to
	// it (outbound_foreground_priority.go).
	fg := sess.announceForegroundAuthority()
	defer fg.release()
	defer func() { sess.finishAbandonedAckResolution(ack, out) }()
	if ack != nil && ack.slot.abandonedAck != nil && !ack.slot.abandonedAck.belongsTo(sess) {
		return mqttPubRelIntentUnresolved
	}
	if ack == nil || !ack.slot.slotOK() || ack.slot.name.subject == _EMPTY_ {
		// No captured slot identity: an uncorrelated PUBREL, or a delivery this broker
		// has no pending entry for. There is nothing to intend, and refusing the store
		// here would break a shape that predates the slot entirely.
		return mqttPubRelIntentNoSlot
	}
	// THE ANSWER MOVES TWO RECORDS, licensed by the gate the PUBACK arm asks too
	// (ackExchangeFor). An ordinary obligation stands beside its exchange,
	// and a successful PUBREC is one fact about both: the slot records the past-PUBREC intent AND
	// the exchange records the ownership transfer, in ONE batch. Moving the slot alone left the
	// exchange at PUBLISH, which recovery classifies as delivery still owed — a payload the client
	// already accepted, offered again.
	if sess.asm == nil {
		return mqttPubRelIntentUnresolved // nothing durable can be read or written
	}
	// A RETAINED exchange's canonical PUBREL is created by this advance (issue #107 7c), under an
	// identity minted ONCE per decision so a re-attempt names the same record. Retained is the
	// RECORD's arm, never the entry's kind: an abandoned exchange answers through the ACK-only
	// snapshot, which is a Hold.
	relID := _EMPTY_
	for attempt := 0; attempt < mqttPubRecAdvanceAttempts; attempt++ {
		if attempt > 0 {
			// SPACED, and BEFORE the fresh reads, never between a read and its batch: the
			// contention this outlasts is a burst — the send's own token drain on the slot, an
			// acquisition, and for the authority-fenced abandoned retained arrow a resuming
			// CONNECT's successive authority writes — not a steady rate.
			sess.authorityContentionWait()
		}
		reads := sess.ackAttemptReads(ack.slot.name.subject, ack.slot.name.gen, ack.ev.lin)
		cur, smsg, lerr := sess.asm.loadInflightRecordIn(reads, ack.slot.name.subject)
		if lerr != nil || smsg == nil || cur == nil ||
			!mqttInflightRecordMatchesSubject(cur, ack.slot.name.subject) || !ack.slot.matchesRecord(cur) ||
			mqttValidateInflightShape(cur) != nil ||
			(cur.State != mqttInflightPublish && cur.State != mqttInflightDeliveryAbandoned) ||
			(ack.slot.abandonedAck != nil && (!ack.slot.abandonedAck.belongsTo(sess) ||
				cur.Acq != ack.slot.abandonedAck.acq)) {
			// Not an unanswered PUBLISH of this exchange as far as this read can tell — landed,
			// moved on by a peer, gone, or unreadable. The resolving re-read classifies which.
			return sess.resolvePubRelIntent(c, ack)
		}
		if cur.State == mqttInflightDeliveryAbandoned && !sess.bindAbandonedAckOrigin(ack, cur) {
			return mqttPubRelIntentOther
		}
		if !cur.selfContained() {
			return mqttPubRelIntentNotRecorded // only a self-contained exchange owes a PUBREL
		}
		if relID == _EMPTY_ {
			relID = mqttNewInflightNonce()
		}
		reads, x, ok := sess.ackExchangeOfAttempt(reads, cur, ack.slot.name.gen)
		if !ok {
			// No route is licensed and nothing is written. The re-read still honours a slot a peer
			// already moved past PUBREC, so a refusal never contradicts a landed arrow.
			return sess.resolvePubRelIntent(c, ack)
		}
		// THE PHASE IS DERIVED from the packet and the exchange's QoS, never chosen here.
		to, perr := mqttPhaseForAck(mqttAckArrival{Packet: mqttPacketPubRec, Reason: mqttReasonSuccess}, x.QoS)
		if perr != nil {
			return sess.resolvePubRelIntent(c, ack)
		}
		if _, aerr := sess.advanceExchangeAck(reads, &mqttAdvanceExchangeAckRequest{
			ID: sess.id, Epoch: sess.asm.sessStreamEpoch, Txn: mqttNewInflightNonce(), Op: "op-ack-advance",
			Gen: ack.slot.name.gen, Nonce: cur.Lin, To: to, Acq: cur.Acq,
			Register: cur, RegisterSeq: smsg.Sequence, RelID: relID,
		}); aerr != nil {
			// RE-ATTEMPTED, NOT CLASSIFIED. The slot is rewritten by every acquisition and token
			// drain, and the exchange by any completion racing this one (and the authority, for
			// the one arrow fenced on it, by every authority transition), so losing a CAS is
			// ordinary contention,
			// while a "not recorded" here rolls the PUBREC back and closes the connection. Any
			// error re-attempts; nothing here establishes that the batch was refused. The next
			// iteration's read is the authoritative re-read: a batch that landed behind a lost
			// response is found there as past PUBREC and resolved as Confirmed.
			continue
		}
		// AN ACKNOWLEDGED BATCH IS THE PROOF. Nothing is read between it and the store: a
		// failed read here would turn a durable intent into a closed connection. The slot lands on
		// pubrel_ready with its canonical PUBREL already created, and its sequence is refreshed
		// best-effort: no later CAS uses it as a base, each reloads by identity.
		ack.slot.state = mqttInflightPubRelReady
		ack.slot.acq = cur.Acq
		if _, rsmsg, rerr := sess.asm.loadInflightRecord(ack.slot.name.subject); rerr == nil && rsmsg != nil {
			ack.slot.seq = rsmsg.Sequence
		}
		return mqttPubRelIntentConfirmed
	}
	// EXHAUSTED. A timed-out attempt may have committed, so nothing is concluded from the count:
	// the re-read decides between landed, proven not recorded, and unknown.
	return sess.resolvePubRelIntent(c, ack)
}

// The successful-PUBREC advance's re-attempt budget, its own rather than mqttInflightStoreAttempts
// (consult 22). A PUBREC records a monotone acknowledgement under the STANDING authority, so it
// stays valid across a handoff and may legitimately outlast a resuming CONNECT's writes, where an
// acquisition authorizes new work under a pinned tenure that a handoff SHOULD defeat. And its
// exhaustion rolls the acknowledgement back and errors the connection, where an acquisition's
// leaves the delivery pending. Eight attempts spaced by 10-25 ms bound the added delay at 70-175
// ms, none on a first-attempt success; they mitigate a contention burst and guarantee nothing
// against sustained contention.
const mqttPubRecAdvanceAttempts = 8

// The AUTHORITY-CONTENTION WAIT, one definition shared by the foreground writers that re-attempt an
// authority transition against a burst of same-session writes (the PUBREC advance; the SUBSCRIBE
// name claim against the retained driver, issue #107 7c consult 104). Each writer keeps its own budget.
const (
	mqttAuthorityContentionWaitMin    = 10 * time.Millisecond
	mqttAuthorityContentionWaitJitter = 15 * time.Millisecond
)

// mqttAuthorityContentionBackoff maps r in [0,1) to one contention wait.
func mqttAuthorityContentionBackoff(r float64) time.Duration {
	return mqttAuthorityContentionWaitMin + time.Duration(r*float64(mqttAuthorityContentionWaitJitter))
}

// authorityContentionWait spaces two attempts of an authority transition, independently jittered,
// BEFORE the next attempt's fresh reads, honouring an instance-scoped test seam that observes the
// requested wait instead of sleeping.
//
// Session lock NOT held on entry, and none is taken across the wait.
func (sess *mqttSession) authorityContentionWait() {
	d := mqttAuthorityContentionBackoff(rand.Float64())
	if as := sess.asm; as != nil {
		as.mu.RLock()
		hook := as.testAuthorityContentionWait
		as.mu.RUnlock()
		if hook != nil {
			hook(d)
			return
		}
	}
	time.Sleep(d)
}

// mqttPubRelIntentOutcome is what recording a PUBREC's intent established, CLASSIFIED,
// because each value owes a different continuation and a slot's mere existence proves none
// of them (holistic review round 1, finding 4).
type mqttPubRelIntentOutcome uint8

const (
	// mqttPubRelIntentNoSlot: the PUBREC's entry carries no durable slot identity (no pending entry
	// at all, or one without a register), so nothing durable records its PUBREC and no PUBREL
	// follows it.
	mqttPubRelIntentNoSlot mqttPubRelIntentOutcome = iota
	// mqttPubRelIntentConfirmed: the slot is PROVEN past PUBREC under this exchange's
	// identity — written by this call, found already written, or found landed after a lost
	// response. The store proceeds; a failed store is NOT rolled back, and L1's
	// materialization is enrolled to rebuild the record.
	mqttPubRelIntentConfirmed
	// mqttPubRelIntentNotRecorded: PROVEN not recorded — the slot still reads PUBLISH for
	// this exchange, belongs to another exchange, or is gone. Nothing may be stored under a
	// slot that says PUBLISH, so the whole PUBREC rolls back.
	mqttPubRelIntentNotRecorded
	// mqttPubRelIntentUnresolved: the reread could not tell. Neither continuation is safe —
	// storing might put a record under a slot that still reads PUBLISH, rolling back might
	// contradict a durable past-PUBREC phase — so the placeholder is RETAINED and an
	// identity-bound resolver decides later (scheduleIntentResolution).
	mqttPubRelIntentUnresolved
	// mqttPubRelIntentStillOwed: the successful PUBREC is STILL OWED for this bound allocation,
	// and the resolution worker retries intendPubRelSlot for it (issue #90 WP2, R6-F1; renamed from
	// "Abandoned"). Two bound allocations reach it: a HandBack whose register is
	// delivery_abandoned (an abandonment is not a rollback to PUBLISH), and an AckRoute whose
	// register still reads `publish` at the binding's own acquisition — exactly where a failed
	// first intent attempt leaves a transmitted, never-answered exchange.
	mqttPubRelIntentStillOwed
	// Positive classification of a bound allocation that ended or no longer occupies its slot.
	mqttPubRelIntentEnded
	mqttPubRelIntentOther
)

// intentRecorded reports whether rolling back to the PUBLISH phase is forbidden. Durable or
// unresolved intent, an owed successful PUBREC, and a positive ending/successor all forbid
// that rollback.
func (o mqttPubRelIntentOutcome) intentRecorded() bool {
	return o == mqttPubRelIntentConfirmed || o == mqttPubRelIntentUnresolved ||
		o == mqttPubRelIntentStillOwed || o == mqttPubRelIntentEnded || o == mqttPubRelIntentOther
}

// mqttTestResolverAckRoutePublish fires at ENTRY to the resolver's ordinary-publish AckRoute
// decision, before the acquisition comparison (issue #99 T29/M37/M38 witness): the allocation, the
// register's acquisition and the binding's. Nil in production.
var mqttTestResolverAckRoutePublish = new(mqttKnob[func(alloc string, curAcq, bindingAcq uint64)])

// resolvePubRelIntent rereads the slot after an intent CAS the caller could not see land.
//
// Session lock NOT held on entry.
func (sess *mqttSession) resolvePubRelIntent(c *client, ack *mqttPending) (out mqttPubRelIntentOutcome) {
	defer func() { sess.finishAbandonedAckResolution(ack, out) }()
	if sess.asm == nil || (ack.slot.abandonedAck != nil && !ack.slot.abandonedAck.belongsTo(sess)) {
		return mqttPubRelIntentUnresolved
	}
	cur, smsg, lerr := sess.asm.loadInflightRecord(ack.slot.name.subject)
	switch {
	case lerr != nil:
		return mqttPubRelIntentUnresolved
	case smsg == nil:
		if b := ack.slot.abandonedAck; b != nil {
			x, _, err := sess.jsa.loadOutboundExchange(sess.id, b.epoch, b.name.gen, b.ev.lin)
			if err == nil && b.endedBy(sess, x) {
				return mqttPubRelIntentEnded
			}
			return mqttPubRelIntentUnresolved // Missing slot is not an ended exchange.
		}
		return mqttPubRelIntentNotRecorded // the slot is gone; nothing recorded anything for us
	case cur == nil:
		return mqttPubRelIntentUnresolved // present but unreadable
	case !mqttInflightRecordMatchesSubject(cur, ack.slot.name.subject) ||
		mqttValidateInflightShape(cur) != nil:
		return mqttPubRelIntentUnresolved
	case !ack.slot.matchesRecord(cur) ||
		(ack.slot.abandonedAck != nil && !ack.slot.abandonedAck.belongsTo(sess)):
		if ack.slot.abandonedAck != nil {
			return mqttPubRelIntentOther
		}
		return mqttPubRelIntentNotRecorded
	case cur.State == mqttInflightDeliveryAbandoned:
		if !sess.bindAbandonedAckOrigin(ack, cur) {
			return mqttPubRelIntentOther
		}
		return mqttPubRelIntentStillOwed
	case ack.slot.abandonedAck != nil &&
		(cur.State == mqttInflightPublishTerminal || cur.State == mqttInflightPubRelTerminal):
		if cur.State == mqttInflightPublishTerminal {
			// A competing terminal ACK owns source settlement, not PUBREL creation.
			// Install its continuation before retiring this resolver/binding.
			ref := mqttSlotRefFromRecord(ack.slot.name.subject, smsg.Sequence, cur)
			if ref == nil {
				return mqttPubRelIntentUnresolved
			}
			if !sess.attemptTerminalRegisterRelease(c, cur.PI, *ref, false) {
				sess.scheduleTerminalRegisterRelease(c, cur.PI, *ref, false)
			}
		}
		return mqttPubRelIntentEnded
	case cur.State == mqttInflightPublish:
		if b := ack.slot.abandonedAck; b != nil {
			if b.role == mqttAckRoleAckRoute {
				// AN ACKROUTE'S REGISTER WAS NEVER RE-PHASED (issue #90 WP2, R6-F1): `publish` is exactly
				// where a failed first intent attempt leaves it, so the client's successful PUBREC
				// is still owed — for THIS transmission only. The allocation matched above
				// (subject, PI, nonce, lineage, source, QoS) and the binding belongs to this
				// session's generation and epoch; the acquisition decides: a moved counter is a
				// successor transmission, never retargeted, and the binding retires (Other).
				if testHook := mqttTestResolverAckRoutePublish.Get(); testHook != nil {
					testHook(b.nonce, cur.Acq, b.acq)
				}
				if cur.Acq == b.acq {
					return mqttPubRelIntentStillOwed
				}
				return mqttPubRelIntentOther
			}
			return mqttPubRelIntentUnresolved // An abandoned allocation cannot regress to PUBLISH.
		}
		return mqttPubRelIntentNotRecorded
	case mqttInflightPastPubRec(cur.State):
		// LANDED: this CAS after a lost response, or another connection's. The exchange is
		// durably past PUBREC and must not be rolled back.
		ack.slot.seq = smsg.Sequence
		ack.slot.state = cur.State
		ack.slot.acq = cur.Acq
		return mqttPubRelIntentConfirmed
	}
	// A terminal phase for this exchange: it is over, and nothing is owed a PUBREL record.
	return mqttPubRelIntentNotRecorded
}

// scheduleIntentResolution retains the packet-derived obligation before dispatch. The
// server association and resolver instance survive connection retirement and admission refusal.
// Session lock not held.
func (sess *mqttSession) scheduleIntentResolution(c *client, pi uint16, removed *mqttPending) {
	if pi == 0 || removed == nil || !removed.slot.slotOK() || removed.slot.name.subject == _EMPTY_ {
		return
	}
	srv := sess.serverFor(c)
	if srv == nil {
		return // No production session lacks both a connection server and a JSA server.
	}
	key := mqttIntentResolutionKey{
		sess: sess, name: removed.slot.name, nonce: removed.slot.nonce,
		dur: removed.slot.dur, seq: removed.slot.sseq, acq: removed.slot.acq,
		lin: removed.ev.lin, qos: removed.qos,
	}
	if sess.asm != nil {
		key.epoch = sess.asm.sessStreamEpoch
	}
	srv.owedIntentsMu.Lock()
	if srv.owedIntents == nil {
		srv.owedIntents = make(map[mqttIntentResolutionKey]*mqttIntentResolution)
	}
	r := srv.owedIntents[key]
	if r != nil && r.c != c && removed.slot.abandonedAck.selfContained() {
		// Another connection brought the PUBREC again. The earlier one's resolver would confirm the intent and
		// end without a PUBREL, because it installs for its own connection only. It is replaced, and stops at
		// its next look at the map.
		r = nil
	}
	if r == nil {
		r = &mqttIntentResolution{key: key, srv: srv, c: c, ack: *removed}
		// The exact placeholder, if any, is the only one rollback may remove.
		sess.mu.Lock()
		r.placeholder = sess.pendingPubRel[pi]
		sess.mu.Unlock()
		srv.owedIntents[key] = r
	}
	srv.owedIntentsMu.Unlock()
	r.schedule()
}

// mqttAcquirePubRelAction acquires the durable action for the exchange `ref` names,
// arming the local holder BEFORE the CAS can be issued.
//
// Returns the acquired action, or nil when the action was not taken — which is an ordinary
// outcome, not an error: another broker holds it, the slot moved, or the read was
// indeterminate. The caller returns WITHOUT acknowledging the record in every one of those
// cases, so AckWait re-offers it.
//
// Session lock NOT held on entry. The JetStream CAS is the distributed linearization
// point and must not run under sess.mu; the lock is taken only to install and to promote
// the local holder.
//
// lin is the obligation lineage of the fresh read ref came from. ended reports that the
// connection's accepted entitlement is no longer the serving one — TERMINAL for the delivery that
// asked, which must not re-dispatch it under a tenure that is not its own.
//
// admit, when given, admits each authority-transition attempt: a BACKGROUND caller (the retained
// driver) yields every attempt to announced foreground operations (outbound_foreground_priority.go).
func (sess *mqttSession) mqttAcquirePubRelAction(c *client, ref mqttInflightSlotRef, lin string,
	admit ...func() bool) (act *mqttSendAction, ended bool) {
	if !ref.slotOK() || ref.name.subject == _EMPTY_ || ref.name.pi == 0 {
		return nil, false
	}
	token := mqttNewInflightNonce()

	// ARM FIRST. The holder is installed tentative and its abort armed before the request
	// goes out, so a CAS that lands while this goroutine is unwinding still has an owner
	// that will drain it. Its pre-submit issue #107 identity is fixed here too, before any I/O.
	act = &mqttSendAction{
		token: token,
		state: mqttSendActionTentative,
		slot:  ref,
		lin:   lin,
	}
	act.exec = mqttNewExecCell(c)
	sess.mu.Lock()
	if !sess.installTentativeActionLocked(ref.name.pi, act) {
		sess.mu.Unlock()
		return nil, false
	}
	sess.mu.Unlock()

	// ARM THE DRAIN NOW, before the CAS request goes out, and actually install the unwind
	// handler the "arm first" comment promised. A recovered panic or runtime.Goexit after
	// the CAS lands but before this function hands responsibility off would otherwise leave a
	// durable action and a tentative local holder with nothing to drain them, reserving the
	// identifier for the life of the process. handedOff is set on every normal return, so
	// this fires only on an abnormal unwind.
	handedOff := false
	defer func() {
		if !handedOff {
			sess.startActionDrain(c, act)
		}
	}()

	var seq uint64
	var ok bool
	var landed *mqttOutboundAction
	seq, landed, ok, ended = sess.acquirePubRelThroughAuthority(c, ref, token, admit...)
	if !ok {
		// Not acquired. The tentative holder is retired only once a reread proves this
		// token is absent — a DEFINITE rejection and an AMBIGUOUS one are indistinguishable
		// from here, and retiring on the ambiguous case would abandon an action that
		// actually landed.
		handedOff = true
		sess.resolveUnacquiredAction(c, act)
		return nil, ended
	}
	sess.mu.Lock()
	act.state = mqttSendActionAcquired
	act.outAction = landed
	act.slot.seq = seq
	act.slot.state = mqttInflightPubRelReady
	act.slot.acq++
	act.slot.actionLive = true
	act.slot.actionToken = token
	// The acquired slot does NOT become a pending entry here. What does happen is the PHASE refresh of this exchange's own resident entry — the terminal
	// release's freshness fence compares its acquisition count — and nothing that authorizes.
	sess.advanceResidentPubRelPhaseLocked(ref.name.pi, act.slot)
	sess.mu.Unlock()
	handedOff = true
	return act, false
}

// acquirePubRelThroughAuthority takes a PUBREL acquisition as ONE authority batch
// (issue #107 row 2, §4.3 point 1): the output-custody token installed on the register at its exact
// read sequence BESIDE the create-only action record, arbitrated by the serving authority — in
// place of the standalone slot CAS, never beside it.
//
// The entitlement is the connection's OWN accepted one, passed on every attempt; after a takeover
// every attempt is refused and ended reports it, which is terminal for the caller. Each attempt
// re-reads the register and re-proves the acquisition's premise on that base
// (mqttSlotAcquisitionBaseHolds), so contention is re-attempted and a moved
// slot is not. A landing is returned with the register's own new sequence and the exact record the
// frame will consume. Anything else returns not-acquired, and the caller's reread resolves whether
// an ambiguous attempt landed; an acquisition adopted that way is drained, never emitted.
//
// Session lock NOT held on entry.
//
// FOREGROUND OR BACKGROUND BY ITS ADMISSION. A caller that passes no admission (the PUBREC
// handler's own emission) is a foreground authority operation: it
// announces itself for its whole span (outbound_foreground_priority.go), takes the foreground
// budget, and waits out the contention after an attempt that reached its commit. A caller that
// admits each attempt (the retained continuation) is background and never announces — it would
// then wait on its own announcement at its next admission — and keeps the plain budget, unspaced:
// a larger one buys a background attempt no priority.
func (sess *mqttSession) acquirePubRelThroughAuthority(c *client, ref mqttInflightSlotRef,
	token string, admit ...func() bool) (seq uint64, landed *mqttOutboundAction, ok, ended bool) {

	as := sess.asm
	if as == nil || c == nil {
		return 0, nil, false, false
	}
	ent, entOK := c.outboundEntitlement()
	if !entOK {
		return 0, nil, false, true
	}
	background := len(admit) > 0 && admit[0] != nil
	budget := mqttInflightStoreAttempts
	if !background {
		fg := sess.announceForegroundAuthority()
		defer fg.release()
		budget = fg.budget(mqttForegroundAcquireAttempts)
	}
	contended := false
	for attempt := 0; attempt < budget; attempt++ {
		if contended {
			sess.authorityContentionWait() // before the fresh reads, never between a read and its batch
			contended = false
		}
		if background && !admit[0]() {
			return 0, nil, false, false
		}
		cur, smsg, lerr := as.loadInflightRecord(ref.name.subject)
		if lerr == nil && cur != nil && cur.ActionToken != _EMPTY_ && ref.matchesRecord(cur) &&
			sess.clearCertifiedBeforeAcquire(c, ref.name.subject) {
			// A token its holder's durably certified connection left standing (issue #107 8c), just
			// cleared under that licence: read the register again and prove everything below anew.
			continue
		}
		if lerr != nil || smsg == nil || cur == nil ||
			!mqttInflightRecordMatchesSubject(cur, ref.name.subject) || !ref.matchesRecord(cur) ||
			cur.State != mqttInflightPubRelReady || mqttValidateInflightShape(cur) != nil ||
			!mqttSlotAcquisitionBaseHolds(ref, cur) {
			return 0, nil, false, false
		}
		out, act, aerr := sess.jsa.opAcquireAction(&mqttAcquireActionRequest{
			ID: sess.id, Epoch: as.sessStreamEpoch, Txn: mqttNewInflightNonce(), Op: "op-acquire-pubrel",
			Gen: ent.Gen, Tenure: ent.Tenure,
			Nonce: cur.Lin, Acq: cur.Acq + 1, Kind: mqttActionPubRel,
			// Outstanding is FALSE for the PUBLISH side's reason: admission and the tentative
			// install already refused any live token under this identifier, so no earlier action of
			// this exchange can still emit.
			Binding: c.outBind, Outstanding: false,
			Register: cur, RegisterSeq: smsg.Sequence, Token: token,
		})
		if aerr == nil {
			// The outcome carries the AUTHORITY sequence; the slot's own is read back, and must
			// show our token or the landing is resolved like a lost response.
			rcur, rsmsg, rerr := as.loadInflightRecord(ref.name.subject)
			if rerr != nil || rsmsg == nil || rcur == nil || rcur.ActionToken != token {
				return 0, nil, false, false
			}
			return rsmsg.Sequence, act, true, false
		}
		if errors.Is(aerr, errMQTTEntitlementEnded) {
			return 0, nil, false, true
		}
		// A SPENT RECEIPT BUDGET gives the acquisition up unsent (receipt_pressure.go).
		if errors.Is(sess.relieveReceiptBudget(aerr, ent.Gen), errMQTTReceiptPressure) {
			return 0, nil, false, false
		}
		// A handle says the batch reached its commit, where a same-session commit defeats it; a
		// refusal before it (the phase, the completion rules, the binding) is re-attempted unspaced.
		contended = !background && out.Handle != nil
	}
	return 0, nil, false, false
}

// enterPubRelWriteLocked is the PUBREL write ENTRY (issue #107 row 2, consult 28): the one place a
// holder moves acquired -> writing, and it refuses unless this exact holder may still emit.
//
// All of it, under the session lock: the holder is acquired, not released, not
// drained; it still holds a live token; it is still the identifier's registered action. The
// holder must also hold the exact acquisition it landed through the authority — its
// record's packet, generation, lineage, counter and identifier matching the holder — and have been
// an execution cell acquired for THIS connection; without an acquisition it refuses, since its bytes
// would be output the authority never authorized.
//
// On success the holder is writing, ONCE, and the returned ticket is the only thing the writer
// checks. A refusal moves nothing; the caller writes nothing and its deferred drain gives the
// acquisition up as before.
//
// Session lock held on entry.
func (sess *mqttSession) enterPubRelWriteLocked(act *mqttSendAction, cc *client) (*mqttWriteEntry, bool) {
	if act == nil || cc == nil {
		return nil, false
	}
	if act.state != mqttSendActionAcquired || act.released || act.drained ||
		act.slot.actionToken == _EMPTY_ || act.slot.actionToken != act.token {
		return nil, false
	}
	if !sess.registeredActionLocked(act.slot.name.pi, act) {
		return nil, false // not the identifier's registered holder: a copy, a replaced or a retired one
	}
	a := act.outAction
	if a == nil || a.Kind != mqttActionPubRel || a.Gen != act.slot.name.gen || a.Nonce != act.lin ||
		a.Acq != act.slot.acq || a.PI != act.slot.name.pi || act.exec == nil || act.exec.conn != cc {
		return nil, false
	}
	act.state = mqttSendActionWriting
	return &mqttWriteEntry{conn: cc, action: a, cell: act.exec,
		key: mqttActionKey{gen: a.Gen, nonce: a.Nonce, acq: a.Acq}}, true
}

// installTentativeActionLocked installs the tentative holder, MERGING into any existing
// one rather than replacing it.
//
// Replacement is the defect this exists to avoid: a same-connection pubCompOwed term
// legitimately survives a returned PUBREL write through endSend, and another PUBREL
// redelivery can then acquire an action — so installing by replacing the map entry would
// silently erase acknowledgement debt and the connection identity that owns it. A retained
// term is preserved for the same reason.
//
// Inert FOREIGN debt keeps today's replacement semantics (issue #91's inert-hold takeover):
// a debt owed to a connection that is no longer ours can never be answered, so it must not
// block an action this connection is entitled to take.
//
// Session lock held on entry.
func (sess *mqttSession) installTentativeActionLocked(pi uint16, act *mqttSendAction) bool {
	if sess.sendsInFlight == nil {
		sess.sendsInFlight = make(map[uint16]*mqttSendHold, 1)
	}
	h := sess.sendsInFlight[pi]
	if h == nil {
		sess.sendsInFlight[pi] = &mqttSendHold{action: act}
		return true
	}
	if h.action != nil && !h.action.drained {
		// An action is already live under this identifier. Two actions for one exchange
		// is the exclusion failing, so this refuses rather than overwriting.
		return false
	}
	h.action = act
	return true
}

// resolveUnacquiredAction settles a tentative holder whose CAS did not report success.
//
// The distinction that matters: a DEFINITE rejection means the token was never written,
// and an AMBIGUOUS one means it may have been. They are indistinguishable from the CAS's
// return, so the only safe resolution is to REREAD and ask whether this exact token is
// present. Retiring the holder without that reread would abandon an action that landed.
//
// Session lock NOT held on entry.
func (sess *mqttSession) resolveUnacquiredAction(c *client, act *mqttSendAction) {
	cur, smsg, err := sess.asm.loadInflightRecord(act.slot.name.subject)
	switch {
	case err != nil:
		// Indeterminate. Not an absence and not a licence to retire the holder: the
		// action stays live and reserved, and the drain retries.
		sess.startActionDrain(c, act)
		return
	case smsg == nil:
		// The slot is gone. Nothing of ours survives on it, so the local holder is
		// retired and no drain is owed.
		sess.finishAction(act, false)
		return
	case cur == nil:
		// PRESENT BUT UNREADABLE. The acquisition may have landed, and unreadable bytes
		// are not proof that its token is absent. Keep the holder and reconcile exactly as
		// for an indeterminate read; retiring it here would abandon a durable action.
		sess.startActionDrain(c, act)
		return
	}
	if cur.ActionToken == act.token {
		// AMBIGUOUS AND IT LANDED. The action is ours and must be drained, not abandoned.
		// `pubrel_terminal_draining` here is PROOF the acquisition landed and a concurrent
		// PUBCOMP advanced this exact token — it is adopted, not restarted.
		sess.mu.Lock()
		act.state = mqttSendActionAcquired
		act.slot.state = cur.State
		act.slot.actionToken = act.token
		sess.mu.Unlock()
		sess.startActionDrain(c, act)
		return
	}
	// A different valid token, or none. Either way this token is not present, so the
	// acquisition definitely failed and the local holder is retired — touching nothing
	// else, and in particular not the other holder's token.
	sess.finishAction(act, false)
}

// finishAction ends an action whose durable token is PROVEN gone: the shutdown debt it was owed
// under, and the holder term. An indeterminate or unreadable read finishes nothing — the holder stays
// live and the reconciler retries.
//
// Session lock NOT held on entry.
func (sess *mqttSession) finishAction(act *mqttSendAction, completed bool) {
	if act == nil {
		return
	}
	sess.serverFor(nil).clearOwedAction(act)
	sess.retireActionLocked_(act, completed)
}

// retireActionLocked_ marks the action drained and drops the holder term if it now
// reserves nothing. Takes the session lock itself.
// `completed` says this drain ITSELF ENDED THE EXCHANGE — it observed pubrel_terminal and
// its own finalizeTerminalSlot confirmed the completion. Only that licenses dropping the
// last identifier exclusion.
//
// Every other outcome installs one, and the reason is a schedule that needs no storage
// failure: A clears its token from `pubrel_ready` and pauses before retiring, B acquires a
// successor action for the same nonce and source, PUBCOMP terminalizes while B's action is
// live, A's not-yet-retired hold satisfies the handler's heldLocally check so the terminal
// reservation is removed, and A then retires. A observed `pubrel_ready`, so it ran no
// terminal finalization and no exchange-mismatch handoff fires — the identifier would be
// free while B may still transmit. A REPLACEMENT and an ABSENCE are the same interval:
// absence of OUR slot is not proof that no successor exists (issue #100).
func (sess *mqttSession) retireActionLocked_(act *mqttSendAction, completed bool) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	act.drained = true
	act.state = mqttSendActionReleased
	pi := act.slot.name.pi
	if h := sess.sendsInFlight[pi]; h != nil && h.action == act {
		if !completed {
			sess.excludeIdentifierLocked(pi, act.slot.name.subject, _EMPTY_)
		}
		h.action = nil
		if !sess.sendHoldLiveLocked(h) {
			delete(sess.sendsInFlight, pi)
		}
	}
}

// startActionDrain drives the durable drain of an acquired action to a proven conclusion.
//
// FOUR rereads prove this token is gone, and the last two are what stop a finite ambiguous
// drain retrying forever:
//
//   - the exact token resolved to a matching `pubrel_ready` — the ordinary no-PUBCOMP case;
//   - the exact token resolved to a matching `pubrel_terminal`;
//   - a DIFFERENT valid token is present, because a peer acquired from `pubrel_ready`
//     before this reread ran;
//   - the slot is ABSENT, because terminal cleanup exact-deleted it after this drain
//     landed ambiguously.
//
// In the last two the holder retires its OWN local state and acts on nothing else — in
// particular it does not touch the other token and does not resurrect a deleted slot.
//
// Session lock NOT held on entry.
func (sess *mqttSession) startActionDrain(c *client, act *mqttSendAction) {
	if act == nil {
		return
	}
	sess.mu.Lock()
	// The LOCAL released bit first, under the lock, so every saved capability attempting
	// a write is rejected from here on. It does not end the reservation: a locally
	// released but durably unresolved action still holds its identifier.
	act.released = true
	if act.state != mqttSendActionWriting {
		act.state = mqttSendActionReleased
	}
	sess.mu.Unlock()
	// The turn covers the register alone and ends before the terminal cleanup, whose record scan has no
	// bound: a PUBCOMP on the read loop may be waiting for it (takeActionTurn).
	endTurn := sess.takeActionTurn(act)
	defer endTurn()

	// THE TARGET IS DERIVED FROM THE STATE OBSERVED, not from the state at acquisition,
	// and that is the correction a fixture forced.
	//
	// A PUBCOMP arriving while the write is out advances the slot `sending ->
	// terminal_draining` underneath this holder. A drain that remembered `sending` and
	// aimed at `ready` then fails its predecessor check forever, leaving the slot in
	// `terminal_draining` with its identifier reserved for the life of the session — the
	// exact leak this mechanism exists to bound. So each attempt reads the state and picks
	// the arrow that belongs to it:
	//
	//	sending           -> ready     (the write returned, no PUBCOMP)
	//	terminal_draining -> terminal  (PUBCOMP was observed while the write was out)
	//
	// Bounded attempts here, then RESCHEDULED. A finite storage failure must not strand
	// the action: without the reschedule a single failed read after a successful
	// acquisition permanently consumes an identifier and stalls a Receive Maximum 1
	// session, which is the successful-path leak Decision 1 rejected outright.
	for attempt := 0; attempt < mqttInflightStoreAttempts; attempt++ {
		cur, smsg, err := sess.asm.loadInflightRecord(act.slot.name.subject)
		switch {
		case err != nil:
			// INDETERMINATE, and it must hand off to the reconciler rather than return.
			// Returning here was the whole defect: this is the branch a transient read
			// failure takes, so it is exactly the case the reconciler exists for, and
			// without the hand-off one failed read left the action and its identifier
			// reserved with no future event guaranteed to retry.
			sess.scheduleActionReconcile(c, act)
			return
		case smsg == nil:
			// ABSENT. Terminal cleanup exact-deleted the slot after this drain landed;
			// nothing of ours remains, so the holder retires and touches nothing else.
			sess.finishAction(act, false)
			return
		case cur == nil:
			// PRESENT BUT UNREADABLE. It may still carry this exact action, so absence
			// has not been proved and the local holder must remain live.
			sess.scheduleActionReconcile(c, act)
			return
		}
		if cur.ActionToken != act.token {
			// OUR PAIRED DRAIN LANDED BEHIND A LOST RESPONSE. The
			// clearance and the Terminal advance were one batch, so a token-free pubrel_terminal
			// slot that is still THIS exchange's is our own completion — and its cleanup is ours
			// to finish or to hand on. Returning bare here would leave a terminal slot nothing
			// owns, its identifier excluded until a restart (the cleanup-ownership property).
			if cur.ActionToken == _EMPTY_ && cur.State == mqttInflightPubRelTerminal &&
				act.slot.matchesRecord(cur) {
				// The whole observation: act.slot keeps the pre-acquisition counter when the
				// acquisition resolved ambiguously.
				ref := act.slot
				ref.adoptObservation(smsg.Sequence, cur)
				endTurn()
				sess.finishAction(act, sess.settleDrainedTerminal(c, ref))
				return
			}
			// A DIFFERENT valid token, or none: a peer acquired from `ready` before this
			// reread, or the drain already landed. Either way this action is gone. The
			// holder retires its OWN state and does not touch the other token.
			sess.finishAction(act, false)
			return
		}
		// OUR EXACT TOKEN, PROVEN. If this holder never entered its write, the acquisition the
		// token belongs to will never execute: recorded ABANDONED on the connection it was
		// acquired for, keyed by the counter READ beside the token, and BEFORE any clearing while
		// this read still proves it (issue #107 row 2). A holder that entered is the write entry's to
		// settle (its ticket's relinquish), so a drain never backfills that case.
		sess.mu.Lock()
		entered := act.state == mqttSendActionWriting
		sess.mu.Unlock()
		if !entered {
			act.abandonProven(cur.Acq)
		}
		// THE DRAIN NO LONGER PICKS A PHASE. The switch that stood here derived an
		// arrow from `pubrel_sending` / `pubrel_terminal_draining`, and it existed only
		// because the token was encoded in the phase. With the token its own field, a
		// drain PRESERVES the phase it observes and clears the action — a strictly
		// smaller rule that keeps the correction the switch was written for: the outcome
		// is derived from the state OBSERVED, never the state at acquisition.
		//
		// Which cleanup follows is then dispatched from that observed phase, below.
		observed := cur.State
		ref := act.slot
		ref.seq = smsg.Sequence
		ref.state = observed
		ref.acq = cur.Acq
		// THE DRAIN'S AUTHORITY IS THE EXACT TOKEN IT HOLDS, just proven present above — not
		// whatever the holder's captured slot records. That copy is filled only when an
		// acquisition is SEEN to land, so a holder whose acquisition landed behind a lost
		// response and an unreadable resolution reached here with an empty authority, the
		// drain CAS refused it on every reconcile, and the identifier stayed held for the life
		// of the session. The PUBLISH drain carries the same correction.
		ref.actionToken = act.token
		if observed == mqttInflightPubRelTerminal {
			// A PUBCOMP WAS OBSERVED WHILE THIS PUBREL WAS OUT, so the exchange stands at
			// terminal-pending-drain and THIS drain is what ends it: the token clearance and
			// the pending-drain -> terminal advance are ONE batch (opCompleteExchangeDrain).
			if _, derr := sess.completeExchangeDrain(&mqttCompleteExchangeDrainRequest{
				ID: sess.id, Epoch: sess.asm.sessStreamEpoch, Txn: mqttNewInflightNonce(), Op: "op-drain-complete",
				Gen: ref.name.gen, Nonce: cur.Lin, Token: act.token,
				Register: cur, RegisterSeq: smsg.Sequence,
			}); derr != nil {
				continue // re-read: a landed batch behind a lost response shows the token gone
			}
			// ACKNOWLEDGED. The op returns the commit member's sequence, not the slot's;
			// finalize's freshness fence needs the slot's own, so read it back.
			cur2, smsg2, lerr := sess.asm.loadInflightRecord(ref.name.subject)
			switch {
			case lerr == nil && smsg2 == nil:
				// Already finalized elsewhere; nothing of ours remains.
				sess.finishAction(act, false)
			case lerr == nil && cur2 != nil && act.slot.matchesRecord(cur2) &&
				cur2.State == mqttInflightPubRelTerminal && cur2.ActionToken == _EMPTY_:
				ref.seq = smsg2.Sequence
				ref.state = mqttInflightPubRelTerminal
				endTurn()
				sess.finishAction(act, sess.settleDrainedTerminal(c, ref))
			default:
				// The completion is durable and its cleanup is unsettled: hand it to the owner
				// of every such cleanup. The action itself is finished — its token is gone.
				ref.state = mqttInflightPubRelTerminal
				sess.enrolPubCompOwed(c, ref)
				sess.finishAction(act, false)
			}
			return
		}
		_, ok := sess.casInflightSlot(c, ref, observed, mqttSlotDrainAction,
			func(next *mqttInflightRecord) {
				if next.ActionToken != act.token {
					return
				}
				// The phase is untouched, and Acq is NEVER reset here: a drain ends a
				// transmission's authority, it does not un-count it (C-I).
				next.ActionToken = _EMPTY_
				next.ActionClaim = _EMPTY_
				next.ActionClaimSeq = 0
			})
		if !ok {
			continue // the slot moved; reread and drain against what is there now
		}
		// NOT COMPLETED: only the paired completion above, whose own finalize CONFIRMED it,
		// licenses dropping the identifier's last exclusion. This exchange may still be live.
		sess.finishAction(act, false)
		return
	}
	// UNRESOLVED after the bounded attempts: hand it to the reconciler.
	sess.scheduleActionReconcile(c, act)
}

// settleDrainedTerminal finalizes a pubrel_terminal slot whose PUBREL action this drain just
// ended, and reports whether this drain COMPLETED the exchange — the one fact that licenses
// dropping the identifier's last exclusion.
//
// An unsettled cleanup is handed on, never dropped: to the completion worker
// (enrolPubCompOwed).
//
// Session lock NOT held on entry.
func (sess *mqttSession) settleDrainedTerminal(c *client, ref mqttInflightSlotRef) bool {
	switch sess.finalizeTerminalSlot(ref) {
	case mqttTerminalIndeterminate:
		sess.enrolPubCompOwed(c, ref)
	case mqttTerminalHeldByAction:
		// Our token is gone — this drain just cleared it — so the live one is a
		// DIFFERENT holder's, and that holder's own drain dispatches this same
		// cleanup when it ends. Nothing here may act under it.
	default:
		// DONE IS NOT A PROOF OF COMPLETION BY ITSELF. It also covers the two
		// replacement branches, where a successor holds the subject and nothing was
		// proven absent — and those branches install their own exclusion. Treating
		// Done as completed there would suppress the retirement's install on exactly
		// the schedule it exists for, so the proof is the exclusion's absence: this
		// drain completed the exchange only if nothing is excluding the identifier
		// once the finalize has run.
		sess.mu.Lock()
		completed := sess.slotExclusionInstLocked(ref.name.pi) == 0
		sess.mu.Unlock()
		return completed
	}
	return false
}

// mqttActionReconcileDelay is the capped delay between reconciliation attempts.
//
// A CAP with unlimited attempts, never a bounded attempt count: a bounded count converts a
// long storage outage into a permanently abandoned action, which is the one outcome this
// lifecycle exists to keep out of the successful path.
const mqttActionReconcileDelay = 2 * time.Second

// scheduleActionReconcile is the session-owned reconciliation lifecycle: the continuing
// mechanism that makes an unresolved action SELF-HEALING rather than merely improbable.
//
// Decision 1 authorized it as the required completion of admission, and the reasoning is
// that every earlier revision answered a LIFECYCLE question with a fence. A re-read reports
// what was true before acting; it does not remain true through the action. So an action
// whose drain could not be confirmed is not abandoned on the strength of one failed
// attempt — it is retried until a reread PROVES the token gone, which is one of: resolved
// to a matching `pubrel_ready`, resolved to `pubrel_terminal`, replaced by a DIFFERENT
// valid token, or the slot absent.
//
// IN-MEMORY ONLY, which is what keeps it inside the compatibility boundary: the reservation
// it guards is already in memory, so process loss destroys reconciler and reservation
// together and the next resume reclassifies from the slot, which is the durable truth. No
// new durable state, no new stream, no new authority — the slot remains the single
// claimant, and a cached classification authorizes nothing.
//
// SHUTDOWN-AWARE, because an in-process Server.Shutdown() is not process loss: the timer is
// armed only while the shutdown gate admits it, and the gate closing prevents re-arming, so
// an unlimited retry can never hold shutdown open or touch torn-down JetStream state. A
// refused attempt simply leaves the reservation for the next resume to reclassify —
// exactly what admitWillWorker's refusal does for a Will record.
//
// Session lock NOT held on entry.
func (sess *mqttSession) scheduleActionReconcile(c *client, act *mqttSendAction) {
	if act == nil {
		return
	}
	sess.mu.Lock()
	if act.drained {
		sess.mu.Unlock()
		return
	}
	// The GENERATION is part of the identity: a proven discard means the next incarnation
	// uses a different PUBREL subject, so an old-generation action is teardown material
	// rather than retry state.
	if act.slot.name.gen != sess.gen {
		act.drained = true
		sess.mu.Unlock()
		return
	}
	sess.mu.Unlock()
	var srv *Server
	if c != nil {
		srv = c.srv
	}
	if srv == nil || !srv.admitWillWorker() {
		// The shutdown gate is closed, or there is no server to account the work to. Hand the
		// action to the shutdown's own registry rather than leaving it to the next resume:
		// Phase 3b runs while JetStream still answers, and a token left live here is one the
		// next incarnation cannot tell from a peer's and may not steal (round 5, finding 3).
		srv.noteOwedAction(sess, act)
		return
	}
	time.AfterFunc(mqttActionReconcileDelay, func() {
		defer srv.willWorkerWG.Done()
		sess.mu.Lock()
		done := act.drained || act.slot.name.gen != sess.gen
		sess.mu.Unlock()
		if done {
			return
		}
		sess.startActionDrain(c, act)
	})
}

// installTerminalReservationLocked installs the process-local shadow of a durable
// terminal slot. It is called while replacing the delivered PUBREL entry, before the
// session lock is released, so allocation never observes an unreserved interval.
//
// sess.mu must be held.
func (sess *mqttSession) installTerminalReservationLocked(ref mqttInflightSlotRef) bool {
	if !sess.terminalRefOKLocked(ref) {
		return false
	}
	// An EMPTY identifier gets a fresh ref-only reservation: it names only the slot nonce and is
	// released nonce-keyed (releaseTerminalReservation), never by lineage. A resident of this
	// exchange with no delivery ACK subject — a recovered placeholder, or a successor that was
	// never delivered — is REPLACED, carrying its evidence and ledger charge, so the lineage's
	// release still takes it. Anything else is another exchange's, or a live delivery's.
	ack := sess.pendingPubRel[ref.name.pi]
	if ack == nil {
		return sess.setPendingLocked(mqttPendingPubRelMap, ref.name.pi, mqttExpectEmpty(), mqttNewTerminalReservation(ref, nil))
	}
	if ack.regNonce != ref.nonce || ack.jsAckSubject != _EMPTY_ {
		return false
	}
	return sess.setPendingLocked(mqttPendingPubRelMap, ref.name.pi, mqttExpectExactly(ack), mqttNewTerminalReservation(ref, ack))
}

// advanceResidentPubRelPhaseLocked refreshes the resident PUBREL entry's slot PHASE to an
// acquisition of the same slot: only an entry whose captured slot names this exchange (subject
// and nonce) is touched, and only its sequence, phase, acquisition and action fields — the
// freshness fence a later terminal release is checked against. Its kind, evidence and identity
// are not writes this makes.
//
// sess.mu must be held.
func (sess *mqttSession) advanceResidentPubRelPhaseLocked(pi uint16, slot mqttInflightSlotRef) {
	rel := sess.pendingPubRel[pi]
	if rel == nil || !rel.slot.slotOK() || rel.slot.nonce != slot.nonce || rel.slot.name.subject != slot.name.subject {
		return
	}
	rel.slot.seq, rel.slot.state, rel.slot.acq = slot.seq, slot.state, slot.acq
	rel.slot.actionLive, rel.slot.actionToken = slot.actionLive, slot.actionToken
	rel.regSeq = slot.seq
}

// terminalRefOKLocked is the reference a terminal reservation may be installed for.
//
// sess.mu must be held.
func (sess *mqttSession) terminalRefOKLocked(ref mqttInflightSlotRef) bool {
	return ref.slotOK() && ref.name.subject != _EMPTY_ && ref.name.pi != 0 && ref.name.gen == sess.gen
}

// pubCompConvertLocked turns the PUBREL entry a PUBCOMP completes into its terminal reservation,
// under the SAME lock as the handler's checks, so allocation never observes an unreserved interval
// while the durable slot remains. ack is the entry those checks passed. Its evidence and ledger
// charge stay on the reservation. An entry whose reference fails the terminal-reference check has
// no slot to reserve, so it is simply untracked.
//
// sess.mu must be held.
func (sess *mqttSession) pubCompConvertLocked(pi uint16, ack *mqttPending, ref mqttInflightSlotRef) (reserved bool) {
	if !sess.terminalRefOKLocked(ref) {
		sess.untrackPubRel(pi)
		return false
	}
	// Refused when the entry is no longer resident (a retirement replaced it): whatever stands at
	// pi now is not this PUBCOMP's to remove.
	return sess.setPendingLocked(mqttPendingPubRelMap, pi, mqttExpectExactly(ack), mqttNewTerminalReservation(ref, ack))
}

// releaseTerminalReservation removes only the empty, nonce-bound placeholder belonging
// to ref and wakes whatever Receive Maximum capacity that removal creates. A later
// delivery under the same packet identifier is never touched.
func (sess *mqttSession) releaseTerminalReservation(ref mqttInflightSlotRef) {
	sess.mu.Lock()
	var deferredNaks []string
	if ack := sess.pendingPubRel[ref.name.pi]; ack != nil &&
		ack.regNonce == ref.nonce && ack.jsAckSubject == _EMPTY_ {
		delete(sess.pendingPubRel, ref.name.pi)
		deferredNaks = sess.deferredNaksLocked()
	}
	sess.mu.Unlock()
	for _, subj := range deferredNaks {
		sess.jsa.sendMsg(subj, AckNak)
	}
}

// mqttTerminalOutcome is the result of PUBCOMP's durable terminal step. An INDETERMINATE cleanup
// keeps the in-memory reservation and retries.
type mqttTerminalOutcome int

const (
	// mqttTerminalIndeterminate: cleanup could not be confirmed. Keep the reservation and retry.
	mqttTerminalIndeterminate mqttTerminalOutcome = iota
	// mqttTerminalDone: the durable terminal step is settled and needs no in-memory
	// reservation. That covers three shapes — the slot is gone (cleanup confirmed the
	// delete), it belongs to another exchange, OR (from `pubrel_sending`) it advanced to
	// `pubrel_terminal_draining`, where the holder's own drain owns the final arrow and the
	// live action still holds the identifier. Release the reservation in every case.
	mqttTerminalDone
	// mqttTerminalHeldByAction: the slot is terminal but an ACTION IS LIVE on it — a PUBREL
	// write whose bytes are still out, ours or a peer's. Nothing may be disposed of under a
	// holder that may still act on the record (C-IV arm 2), so NOTHING was touched: no
	// duplicate scan, no canonical acknowledgement, no delete. The
	// holder's own drain finishes cleanup from the phase it observes.
	//
	// It is NOT settled: by default the caller keeps its reservation and reconciles, because
	// a token whose holder never drains still owns the identifier. The one caller that may
	// release its in-memory entry is PUBCOMP's own path, and only when this broker's send
	// hold is what reserves the identifier — the hold then carries the reservation, and
	// keeping the entry as well would consume Receive Maximum for an exchange the client has
	// already completed.
	mqttTerminalHeldByAction
)

// mqttPubCompResult is PUBCOMP's durable conclusion: the terminal outcome, and whether the
// completion itself is DURABLY RECORDED — the slot at pubrel_terminal beside an ended or
// pending-drain exchange, or the slot provably not this exchange's any more.
//
// recorded == false means UNCONFIRMED, not absent: a batch may have landed behind a lost
// response and a failed read. It is what withholds the canonical PUBREL's JetStream ack, so a
// completion this broker cannot show is durable never loses the record that lets the client's
// next PUBCOMP (or recovery) finish it.
type mqttPubCompResult struct {
	outcome  mqttTerminalOutcome
	recorded bool
	// heldToken is the durable action token finalize observed when the outcome is
	// mqttTerminalHeldByAction: delegation to a local drain is valid only for THAT action.
	heldToken string
}

// mqttTerminalizeOnPubComp performs PUBCOMP's durable half: the named arrow out of the state
// the exchange is in, and then the terminal release.
//
// The slot's `pubrel_ready -> pubrel_terminal` and the exchange's PUBREC-observed -> Terminal (no
// PUBREL action live) or -> TerminalPendingDrain (a PUBREL action live) are ONE atomic batch
// through advanceExchangeAck, the phase derived by mqttPhaseForAck. A slot whose exchange cannot be
// read (ackExchangeFor) writes nothing.
//
// PUBCOMP does not revoke an action, it records that the exchange finished: a live token is
// KEPT on the terminal slot, finalizeTerminalSlot refuses disposal while it stands, and the
// holder's drain completes both records when its write returns (startActionDrain).
//
// A LOOP, because PUBCOMP, the action's drain and an acquisition race the same slot, and
// whichever loses re-reads and re-derives rather than giving up on the arrow. Exhaustion is not a
// refusal — the completion worker continues it after mqttActionReconcileDelay, the JetStream ack
// withheld and the Receive Maximum unit held meanwhile — so the budget is the foreground one: one
// attempt more than the background writers that may each hold an attempt admitted before the
// announcement (outbound_foreground_priority.go), each re-attempt after an advance that reached
// its commit spaced by the contention wait. The FINAL attempt's error may hide a landed batch, so
// exhaustion ends in one resolving read.
//
// Session lock NOT held on entry.
func (sess *mqttSession) mqttTerminalizeOnPubComp(ref mqttInflightSlotRef) mqttPubCompResult {
	// A FOREGROUND authority operation for its whole span (outbound_foreground_priority.go).
	fg := sess.announceForegroundAuthority()
	defer fg.release()
	if !ref.slotOK() || ref.name.subject == _EMPTY_ {
		return mqttPubCompResult{outcome: mqttTerminalDone, recorded: true}
	}
	contended := false
	for attempt := 0; attempt < fg.budget(mqttForegroundAcquireAttempts); attempt++ {
		if contended {
			// SPACED, BEFORE the fresh reads: the advance before reached its commit, where a
			// same-session commit defeats it, and the burst it lost to is outlasted, not raced.
			sess.authorityContentionWait()
		}
		// The reference carries no lineage: its nonce is the lineage of every fresh allocation.
		reads := sess.ackAttemptReads(ref.name.subject, ref.name.gen, ref.nonce)
		cur, smsg, err := sess.asm.loadInflightRecordIn(reads, ref.name.subject)
		switch {
		case err != nil:
			// Indeterminate. Neither an absence nor a licence.
			return mqttPubCompResult{outcome: mqttTerminalIndeterminate}
		case smsg == nil:
			// Gone: this broker deletes a slot only once it is terminal, so the completion is
			// recorded as far as this exchange is concerned.
			return mqttPubCompResult{outcome: mqttTerminalDone, recorded: true}
		case cur == nil:
			// PRESENT BUT UNREADABLE is not absence.
			return mqttPubCompResult{outcome: mqttTerminalIndeterminate}
		}
		if !ref.matchesRecord(cur) {
			return sess.pubCompOverSuccessor(ref)
		}
		// THE WHOLE OBSERVATION, counter included: the caller's reference (the handler's entry,
		// the completion worker's record) may predate another
		// holder's acquisition of this exchange.
		ref.adoptObservation(smsg.Sequence, cur)
		switch cur.State {
		case mqttInflightPubRelReady:
			reads, x, ok := sess.ackExchangeOfAttempt(reads, cur, ref.name.gen)
			if !ok {
				// A slot without a readable matching exchange: no route is licensed,
				// nothing is written, and the completion stays unconfirmed.
				return mqttPubCompResult{outcome: mqttTerminalIndeterminate}
			}
			// The phase is DERIVED: PUBCOMP ends the exchange whatever its reason code, and a
			// live PUBREL token is the outstanding output that makes the ending pending-drain.
			// The dispatch site has no reason code (mqttProcessPubComp(pi)); success is the
			// honest translation mqttAckArrival.Reason documents. The token is the only output
			// carrier a PUBREL has at this checkpoint — PUBREL acquisition writes no issue #107
			// action record until row 2 converts it, and no PUBLISH action can be live at
			// pubrel_ready because every PUBREL acquisition requires an empty token.
			to, perr := mqttPhaseForAck(mqttAckArrival{
				Packet: mqttPacketPubComp, Reason: mqttReasonSuccess,
				OutstandingOutput: cur.ActionToken != _EMPTY_,
			}, x.QoS)
			if perr != nil {
				return mqttPubCompResult{outcome: mqttTerminalIndeterminate}
			}
			if out, aerr := sess.advanceExchangeAck(reads, &mqttAdvanceExchangeAckRequest{
				ID: sess.id, Epoch: sess.asm.sessStreamEpoch, Txn: mqttNewInflightNonce(), Op: "op-ack-advance",
				Gen: ref.name.gen, Nonce: cur.Lin, To: to, Acq: cur.Acq,
				Register: cur, RegisterSeq: smsg.Sequence,
			}); aerr != nil {
				// The next iteration's load IS the authoritative re-read: a landed batch behind
				// a lost response shows pubrel_terminal there. Sent says the batch reached its
				// commit (not that it was lost there); a refusal before it is re-read at once.
				contended = out.Sent
				continue
			}
			// ACKNOWLEDGED: the completion is durable. The op returns the commit member's
			// sequence, not the slot's, so finalize reads the slot's own back.
			return sess.finalizeRecordedPubComp(ref)
		case mqttInflightPubRelTerminal:
			// A retried PUBCOMP, a lost response, or the drain finished it. Cleanup is
			// idempotent and neither retransmits nor re-consumes debt.
			return sess.finalizeTerminalObservedPubComp(ref, cur)
		default:
			return mqttPubCompResult{outcome: mqttTerminalIndeterminate}
		}
	}
	// EXHAUSTED. The final attempt's error may hide a batch that landed, so one resolving read
	// decides rather than the attempt count.
	cur, smsg, err := sess.asm.loadInflightRecord(ref.name.subject)
	switch {
	case err != nil || (smsg != nil && cur == nil):
		return mqttPubCompResult{outcome: mqttTerminalIndeterminate}
	case smsg == nil:
		return mqttPubCompResult{outcome: mqttTerminalDone, recorded: true}
	case !ref.matchesRecord(cur):
		return sess.pubCompOverSuccessor(ref)
	case cur.State == mqttInflightPubRelTerminal:
		// Possibly a PEER's completion of a later acquisition, not this call's advance.
		ref.adoptObservation(smsg.Sequence, cur)
		return sess.finalizeTerminalObservedPubComp(ref, cur)
	}
	return mqttPubCompResult{outcome: mqttTerminalIndeterminate}
}

// pubCompOverSuccessor is PUBCOMP meeting another exchange on its identifier. PRESERVE it:
// rewriting the current occupant is the cross-exchange mutation issue #94 exists to stop. Done
// discharges THIS PUBCOMP's obligation and nothing more; the successor's identifier stays
// excluded, because the caller frees the terminal reservation on this answer (issue #100).
func (sess *mqttSession) pubCompOverSuccessor(ref mqttInflightSlotRef) mqttPubCompResult {
	sess.mu.Lock()
	sess.excludeIdentifierLocked(ref.name.pi, ref.name.subject, _EMPTY_)
	sess.mu.Unlock()
	return mqttPubCompResult{outcome: mqttTerminalDone, recorded: true}
}

// finalizeRecordedPubComp finalizes a completion this call just recorded, from the slot's own
// sequence read back after the write. The completion is durable either way; only the cleanup
// can remain unsettled.
func (sess *mqttSession) finalizeRecordedPubComp(ref mqttInflightSlotRef) mqttPubCompResult {
	cur, smsg, err := sess.asm.loadInflightRecord(ref.name.subject)
	switch {
	case err != nil || (smsg != nil && cur == nil):
		return mqttPubCompResult{outcome: mqttTerminalIndeterminate, recorded: true}
	case smsg == nil:
		return mqttPubCompResult{outcome: mqttTerminalDone, recorded: true}
	case !ref.matchesRecord(cur):
		return sess.pubCompOverSuccessor(ref)
	case cur.State != mqttInflightPubRelTerminal:
		return mqttPubCompResult{outcome: mqttTerminalIndeterminate, recorded: true}
	}
	ref.seq = smsg.Sequence
	ref.state = mqttInflightPubRelTerminal
	out, tok := sess.finalizeObservedTerminalSlot(ref, cur, smsg)
	return mqttPubCompResult{outcome: out, recorded: true, heldToken: tok}
}

// finalizeTerminalObservedPubComp finalizes a slot OBSERVED at pubrel_terminal. For an ordinary
// obligation the atomic batch makes its exchange Terminal or TerminalPendingDrain; any other
// pairing is a shape this broker does not write, so the completion is not treated as recorded. The
// exchange is read from the store, after the slot: the attempt's round may hold an older one.
func (sess *mqttSession) finalizeTerminalObservedPubComp(ref mqttInflightSlotRef,
	cur *mqttInflightRecord) mqttPubCompResult {

	if x, ok := sess.ackExchangeFor(cur, ref.name.gen); !ok ||
		(x.Phase != mqttExchangeTerminal && x.Phase != mqttExchangeTerminalPendingDrain) {
		return mqttPubCompResult{outcome: mqttTerminalIndeterminate}
	}
	out, tok := sess.finalizeTerminalSlotObserved(ref)
	return mqttPubCompResult{outcome: out, recorded: true, heldToken: tok}
}

// finalizeTerminalSlot completes a terminal exchange and exact-deletes its slot.
//
// THREE things are required for the deletion, not two, and the third is the one an
// implementation forgets: subject addressing (issue #38), identity authorization, and a
// FRESHNESS FENCE on the observed sequence. A rewrite between the observation and the
// delete means a concurrent operation re-targeted the exchange and reinstalled memory
// around it, so a stale terminal continuation must PRESERVE the record rather than delete
// it. The "a moved register is preserved" case of
// TestMQTTInflightTerminalCleanupRemovesRegisterThenMarker is the fixture for the opposite.
//
// Session lock NOT held on entry.
func (sess *mqttSession) finalizeTerminalSlot(ref mqttInflightSlotRef) mqttTerminalOutcome {
	out, _ := sess.finalizeTerminalSlotObserved(ref)
	return out
}

// finalizeTerminalSlotObserved is finalizeTerminalSlot reporting, for mqttTerminalHeldByAction,
// the durable token it observed: a caller may delegate cleanup to a local drain only when that
// drain's action holds exactly this token (sess.localActionHoldingLocked).
//
// Session lock NOT held on entry.
func (sess *mqttSession) finalizeTerminalSlotObserved(ref mqttInflightSlotRef) (mqttTerminalOutcome, string) {
	sess.mu.Lock()
	absentInst := sess.slotExclusionInstLocked(ref.name.pi)
	sess.mu.Unlock()
	cur, smsg, err := sess.asm.loadInflightRecord(ref.name.subject)
	if err != nil {
		return mqttTerminalIndeterminate, _EMPTY_
	}
	if smsg == nil {
		// ALREADY GONE, which is the same fact the confirmed delete below establishes: the
		// subject is provably empty, so the exclusion that slot justified is lifted — fenced
		// by the instance captured BEFORE the read, so a restriction installed while it was
		// out survives. Without it, a retained arm that ran late (it observed the source live,
		// then another owner finished the slot) re-installs an exclusion nothing would lift.
		if absentInst != 0 {
			sess.mu.Lock()
			sess.liftIdentifierExclusionLocked(ref.name.pi, absentInst,
				map[string]bool{ref.name.subject: true})
			sess.mu.Unlock()
		}
		return mqttTerminalDone, _EMPTY_
	}
	return sess.finalizeObservedTerminalSlot(ref, cur, smsg)
}

// finalizeObservedTerminalSlot is finalizeTerminalSlotObserved from the slot AS JUST READ: cur and
// smsg are the caller's read of a present slot, made after the write or observation it finalizes.
//
// Session lock NOT held on entry.
func (sess *mqttSession) finalizeObservedTerminalSlot(ref mqttInflightSlotRef, cur *mqttInflightRecord,
	smsg *StoredMsg) (mqttTerminalOutcome, string) {

	if cur == nil {
		return mqttTerminalIndeterminate, _EMPTY_
	}
	if !ref.matchesRecord(cur) {
		// A REPLACEMENT, not a completion. This continuation's own obligation is over —
		// which is why Done stays the answer — but a successor occupies the subject and its
		// identifier is not ours to free. The caller releases the terminal reservation on
		// Done, so the exclusion is handed off first, nonce-less because the occupant is not
		// ours to name (issue #100).
		sess.mu.Lock()
		sess.excludeIdentifierLocked(ref.name.pi, ref.name.subject, _EMPTY_)
		sess.mu.Unlock()
		return mqttTerminalDone, _EMPTY_
	}
	if cur.State != mqttInflightPubRelTerminal {
		return mqttTerminalIndeterminate, _EMPTY_
	}
	if ref.seq != 0 && smsg.Sequence != ref.seq {
		// THE FRESHNESS FENCE. The slot was rewritten after this continuation observed
		// it, so whatever re-targeted the exchange owns it now.
		return mqttTerminalIndeterminate, _EMPTY_
	}
	if cur.ActionToken != _EMPTY_ {
		// A LIVE ACTION, BEFORE ANY DISPOSAL WORK. The deleted `pubrel_terminal_draining`
		// phase used to keep this shape out of terminal cleanup altogether; PUBCOMP now
		// advances a live-token slot to `pubrel_terminal`, so the guard lives here and at
		// the one delete door. Acknowledging canonical records
		// under a holder that may still transmit would destroy evidence it can still need.
		return mqttTerminalHeldByAction, cur.ActionToken
	}
	// Every past-PUBREC exchange is self-contained: it has no source to re-offer, and its canonical
	// PUBREL is the in-flight record its PUBREC created, removed by exact identity before the slot.
	if !cur.selfContained() || !sess.disposeRetainedRel(cur) {
		return mqttTerminalIndeterminate, _EMPTY_
	}
	if cur.bodySource() && sess.jsa.deleteDeliveryBody(getHash(sess.id), ref.name.gen, cur.Lin) != nil {
		return mqttTerminalIndeterminate, _EMPTY_
	}

	// Those deletes are round trips. Re-read after them and require
	// the exact sequence this continuation observed; this is the freshness fence at the
	// irreversible edge, not merely an early advisory check.
	cur, smsg, err := sess.asm.loadInflightRecord(ref.name.subject)
	if err != nil || cur == nil || smsg == nil || smsg.Sequence != ref.seq ||
		!ref.matchesRecord(cur) || cur.State != mqttInflightPubRelTerminal {
		return mqttTerminalIndeterminate, _EMPTY_
	}
	// No licence: a terminal slot is completion evidence, never an unsent obligation.
	if !sess.reapRegisterWithVerdictGated(smsg.Sequence, true, &ref, mqttSlotDeleteTerminal, mqttDestroyLicence{}) {
		return mqttTerminalIndeterminate, _EMPTY_
	}
	sess.wakeRetainedReclaimForPayload(ref.name.gen, cur.Payload)
	// A confirmed exact-sequence delete can race a same-identity rewrite: the old sequence
	// is then absent and its delete succeeds while the rewritten slot survives. Confirm the
	// SUBJECT consequence before releasing the in-memory reservation.
	sess.mu.Lock()
	preInst := sess.slotExclusionInstLocked(ref.name.pi)
	sess.mu.Unlock()
	cur, smsg, err = sess.asm.loadInflightRecord(ref.name.subject)
	if err != nil {
		return mqttTerminalIndeterminate, _EMPTY_
	}
	if smsg == nil {
		// THE SUBJECT IS PROVABLY EMPTY, which is the one fact that releases an identifier's
		// exclusion: this exchange is over and no successor took its slot. Lifting here is
		// what keeps an ordinary completed PUBREL from stranding its identifier — the drain's
		// retirement installs an exclusion for every outcome it cannot prove completing, and
		// this is where that proof arrives.
		//
		// `preInst` was captured BEFORE the read above, so a restriction installed while that
		// read was out is not cleared by an absence that never observed it.
		if preInst != 0 {
			sess.mu.Lock()
			sess.liftIdentifierExclusionLocked(ref.name.pi, preInst,
				map[string]bool{ref.name.subject: true})
			sess.mu.Unlock()
		}
		return mqttTerminalDone, _EMPTY_
	}
	if cur == nil {
		return mqttTerminalIndeterminate, _EMPTY_
	}
	if !ref.matchesRecord(cur) {
		// A SUCCESSOR TOOK THE SUBJECT AFTER THE DELETE, which is a different outcome from
		// the early mismatch above: the exact-sequence delete can succeed against the
		// already-absent old sequence while a peer's replacement survives. This obligation
		// is discharged — hence Done — but the caller frees the terminal reservation on
		// that answer, and the successor's identifier is not ours to free (issue #100).
		sess.mu.Lock()
		sess.excludeIdentifierLocked(ref.name.pi, ref.name.subject, _EMPTY_)
		sess.mu.Unlock()
		return mqttTerminalDone, _EMPTY_
	}
	return mqttTerminalIndeterminate, _EMPTY_
}
