// The drain: a consumer that outlives the removal of its membership.
//
// TWO operations reach it, under two different rules.
//
// [MQTT-3.10.4-3] requires the server to complete the delivery of any QoS 1 or 2
// message it has already STARTED sending, even after the client unsubscribes.
// UNSUBSCRIBE used to tear the plain consumer down immediately: it marked the
// delivery subscription closed, dropped cpending/pendingPublish, and deleted the
// durable. $MQTT_msgs is interest-retained, so deleting the durable deleted the
// messages it still held — a started PUBLISH was simply lost.
//
// A re-SUBSCRIBE that DOWNGRADES a filter to QoS 0 owes the same completion, under
// [MQTT-3.8.4-3] and [MQTT-3.8.4-4]: the replacement must be accepted and the flow of
// publications must not be interrupted, so the broker may neither refuse the packet nor
// wait for the exchange. That path destroyed outstanding exchanges the same way, and it
// converts the consumer instead — at its packet's final-update boundary rather than at the
// filter's own staging, for the reasons in convertDowngradeCandidatesLocked.
//
// A drain is what that teardown becomes when started deliveries remain. The
// durable and its delivery subscription SURVIVE the membership's removal; the deliveries
// that had already been transmitted keep being redelivered and completed; fresh
// messages on the filter are discarded — at QoS 1/2, since a downgraded filter is served
// by the raw QoS 0 subscription instead. The drain is persisted with the session,
// so it survives a disconnect, a broker restart and a failover, and it lives until
// every started delivery completes or the session ends.
//
// A drain NAMES NO DELIVERY: it keeps a consumer, and what is still owed of it stands in the
// session's own records. A QoS 1 delivery is the checkpoint's (qos1_drain_view.go) and resends through
// its standing entry; a QoS 2 one is the window's, which stores its message (qos2_window.go). What the
// drain asks of them is whether any still needs the consumer (durableRestrictedLocked).
//
// The invariants that make it safe, in the order they matter:
//
//	I1  an offer that arrives through a drain is acknowledged only where nothing owes its source
//	    (sourceRestrictedLocked): acknowledged away, a started delivery could not be resent.
//	I3  an entry exists in the record iff its durable must survive; the durable is
//	    deleted only after the save that removed the entry.
//	I5  only a delivery a frame was written for keeps the consumer. One proven unsent is withdrawn,
//	    and withheld-attempt markers are dropped: a marker records that an attempt was withheld,
//	    not the exchange's history.
//	I7  single ownership. From the moment a drain is staged its ConsumerConfig lives
//	    exclusively in sess.drains and its cons[sid] entry is gone, so nothing can
//	    reach a drained consumer through cons — which would otherwise create a
//	    second durable on the same filter and double-deliver every new message.
//
// Scope: PLAIN consumers only. A shared QoS 1 delivery may be redistributed to another member, and a
// shared QoS 2 one has no consumer to drain: its message is stored with it.

package mqtt

import (
	"encoding/json"
	"strconv"
	"strings"
	"sync/atomic"
)

// mqttPersistedDrain is one draining consumer as it appears in the session record.
//
// It is deliberately NOT written to the record's Cons map, because Cons restores
// straight into sess.cons: a drain carried there would satisfy the cons[sid] lookup
// on a re-SUBSCRIBE, take the fromSubProto early return, and never create a delivery
// subscription — so the filter would look subscribed while nothing delivered it.
type mqttPersistedDrain struct {
	// Cons is the surviving durable: its name, deliver subject and filter subject.
	Cons *ConsumerConfig `json:"cons"`
	// Subject is the NATS subject the subscription delivered on, kept because
	// ConsumerConfig carries none of the MQTT delivery metadata below.
	Subject string `json:"subject"`
	QoS     byte   `json:"qos"`
	NoLocal bool   `json:"no_local,omitempty"`
	RAP     bool   `json:"rap,omitempty"`
	SubID   int    `json:"sub_id,omitempty"`
	// Started is recognized only to be REFUSED, whatever it holds (mqttUnsupportedDrainEntry): a drain
	// names no delivery, and a record that names one was not written by this format. Never written.
	Started json.RawMessage `json:"started,omitempty"`
}

// mqttDrain is a draining consumer in memory.
type mqttDrain struct {
	cc      *ConsumerConfig
	subject string
	qos     byte
	noLocal bool
	rap     bool
	subID   int

	// fastWaking: a retirement worker the fast path scheduled (wakeFastHeldDrains) runs for it.
	fastWaking bool

	// staged is true between stageDrain and the packet's confirming save. While
	// staged nothing is torn down and a FRESH delivery is neither tracked nor
	// acked — acking before the save would lose it on rollback, and tracking it
	// would enrol it as started.
	staged bool
	// charged records whether THIS process added this durable's MaxAckPending to
	// tmaxack, so a refund (retirement, or recovery's drop) returns exactly what was
	// charged. A restored drain is never charged, matching restored consumers.
	charged bool

	// retired is TERMINAL: this drain has been through retirement, so its sid is
	// released, its delivery path is closed and its consumer has been delete-requested.
	// Nothing may hand this object back to the session.
	//
	// Never cleared. Clearing it once a delete looked slow is the refuted design in which
	// a late delete destroys a consumer that has come back into service.
	//
	// Scope: this drain OBJECT within this resident session object's lifetime. A fork
	// sibling's record can rebuild the drain on a fresh object, which no per-object flag
	// reaches; that residual is stated in docs/CONFORMANCE.md. In-memory only, and it
	// needs no crash survival — after a restart the record names no drain for a retired
	// sid, so there is no object to protect.
	retired bool

	// cancelled names the WITHHELD MARKERS this staging owns, keyed by sequence. A ROLLBACK
	// keeps them, so a freed slot can still NAK those deliveries forward; a COMMIT drops
	// them, because the staging they served is settled. That ends the prompt-NAK
	// bookkeeping only: a committed drain keeps its consumer, which may still re-offer
	// those sequences (see commitDrains). Staging state only, never persisted.
	//
	// "the sequences whose registration this staging cancelled" is what this said, and it
	// is too narrow now: a QoS 0 downgrade's conversion transfers the durable's live marker
	// set in here, which includes a delivery withheld at the in-flight CAP — never
	// transmitted, but never registered either. What the field means is ownership of the
	// marker's retirement, not the reason the marker exists.
	cancelled map[mqttDeferredKey]string
	// removalMarked says an owned retirement transition has decided this exact object's
	// reference is to be omitted, and it is the ONLY thing that authorizes the record
	// builder to leave a drain out.
	//
	// Owing nothing alone must not: omission is a property of the retirement TRANSITION, and
	// reading the absence of work instead let any writer un-name a durable whose obligations were
	// not yet known. Marking is also gated on retirement ELIGIBILITY: an unresolved reservation may
	// still belong to this durable, and once a save has omitted the entry a sibling sweep can delete
	// it, which no local postponement prevents.
	//
	// Set under sess.mu inside the transition's own record transaction, cleared on its
	// definite failure, and kept across an ambiguous one so the landed continuation owns
	// the delete. While set, the drain also REFUSES adoption through drainSidHoldLocked:
	// reusing a durable whose omission may already have landed is the one thing the
	// ambiguous window must not allow. In-memory only — the record body it produces is
	// what carries the outcome across a crash.
	removalMarked bool
	// removalEnt is the serving entitlement of the connection whose transaction set the mark:
	// the decision that this drain's consumer is ended is that connection's, and its disposal is
	// recorded under it or not at all (issue #107 7c-lc). Set and cleared with the mark.
	removalEnt mqttOutboundEntitlement
}

// persisted renders the drain for the session record.
//
// sess.mu must be held.
func (d *mqttDrain) persisted() *mqttPersistedDrain {
	return &mqttPersistedDrain{
		Cons:    d.cc,
		Subject: d.subject,
		QoS:     d.qos,
		NoLocal: d.noLocal,
		RAP:     d.rap,
		SubID:   d.subID,
	}
}

// mqttDrainFromPersisted rebuilds a drain from the session record. Restored drains start uncharged
// (matching restored consumers, so no refund returns anything and an adoption cannot double-charge).
// The record's decode refused any entry this format does not write (mqttUnsupportedDrainEntry).
func mqttDrainFromPersisted(pd *mqttPersistedDrain) *mqttDrain {
	if pd == nil || pd.Cons == nil {
		return nil
	}
	return &mqttDrain{
		cc:      pd.Cons,
		subject: pd.Subject,
		qos:     pd.QoS,
		noLocal: pd.NoLocal,
		rap:     pd.RAP,
		subID:   pd.SubID,
	}
}

// ---------------------------------------------------------------------------
// State transitions
// ---------------------------------------------------------------------------

// mqttDrainFilterSubject is the NATS subject a drain's durable filters on, which is what
// every reader of d.subject actually wants: restoreDrains passes it to
// isMQTTReservedSubscription, and that predicate answers a question about the FILTER —
// is it "#", "*" or "*.>" — not about a delivery inbox.
//
// Derived from the durable rather than copied off the delivery subscription, and that is a
// REPAIR. Both stagers used to take string(sub.subject), but a QoS 1/2 delivery
// subscription is installed on the consumer's "$MQTT.sub.<nuid>" inbox — processQOS12Sub
// is called with the inbox as both subject and sid — so the flag was computed over an
// inbox and came out false for every drain. A resumed drain of a wildcard filter therefore
// lost the reserved marking that keeps mqttMustIgnoreForReservedSub from delivering
// "$"-topics to it ([MQTT-4.7.2-1]). reclaimDrainDeliveryLocked already states the intended
// rule in its own comment — "isMQTTReservedSubscription reads the FILTER, never the
// '$MQTT.sub.*' deliver subject … restoreDrains derives it the same way" — and this is what
// makes that true.
//
// It is also the only source available to the CONNECT restore's conversion, which has no
// subscription to copy anything from: one derivation serves all three stagers rather than a
// third variant for the new one.
func mqttDrainFilterSubject(cc *ConsumerConfig) string {
	if cc == nil {
		return _EMPTY_
	}
	return strings.TrimPrefix(cc.FilterSubject, mqttStreamSubjectPrefix)
}

// stageDrain converts a consumer whose membership this packet is removing - an
// UNSUBSCRIBE, or a re-SUBSCRIBE that downgrades the filter to QoS 0 - into a drain, when
// and only when something may still need it.
//
// It moves cons[sid] into drains[sid] (I7), registers drainByDur so the delivery
// callback can find it, withdraws the durable's proven-unsent fast allocations, and drops its
// withheld-attempt markers (I5). It does NOT mark the subscription closed, does NOT purge a
// started delivery, and does NOT delete the durable: that is the whole point.
//
// Returns false when nothing of the durable was started, in which case the caller performs
// today's immediate teardown. "Nothing was started" has to be a FACT for that: a mapping that is no
// fast allocation, or an unresolved reservation that may name the durable, is completeness unknown,
// and the durable is staged rather than destroyed. Nothing then acts on the drain while the unknown
// stands (durableRestrictedLocked), and it retires once it is resolved.
//
// sess.mu must be held.
func (sess *mqttSession) stageDrain(sid string, cc *ConsumerConfig, sub *subscription) bool {
	if cc == nil || cc.DeliverGroup != _EMPTY_ {
		return false // shared consumers are out of scope
	}
	// A HELD drain already under this sid is NOT overwritten: it may be reachable only through this
	// slot, and the record serializes drains by sid. Adoption refuses a held drain and lets a fresh
	// consumer be provisioned beside it, so a second UNSUBSCRIBE meets one here. The older drain keeps
	// the slot and this consumer takes the ordinary immediate teardown.
	if sess.drainSidHoldLocked(sid) != mqttDrainNotHeld {
		return false
	}
	seqPis := sess.cpending.entries(cc.Durable)
	if len(seqPis) == 0 && !sess.durableRestrictedLocked(cc.Durable) {
		return false // nothing was started; ordinary teardown
	}

	d := &mqttDrain{
		cc:      cc,
		subject: mqttDrainFilterSubject(cc),
		staged:  true,
		charged: sess.consCharged[cc.Durable] > 0,
	}
	if sub != nil && sub.mqtt != nil {
		d.qos = sub.mqtt.qos
		d.noLocal = sub.mqtt.noLocal
		d.rap = sub.mqtt.retainAsPublished
		d.subID = sub.mqtt.subID
	}
	// cancelled collects the withdrawn sources with the ack subject each was last offered on, so
	// their withheld markers can be (re)installed AFTER the drop below rather than being deleted by it.
	cancelled := map[mqttDeferredKey]string{}
	var unresolvedSeen bool
	for sseq, pi := range seqPis {
		ack := sess.pendingPublish[pi]
		if ack == nil || ack.kind != mqttPendingFast {
			unresolvedSeen = true // what it stands for is unknown: fail closed
			continue
		}
		sess.drainFastEntryLocked(cancelled, cc.Durable, sseq, pi, ack)
	}
	for k := range sess.deferred {
		if k.jsDur == cc.Durable {
			sess.dropMarkerLocked(k)
		}
	}
	// The withdrawn allocations go in AFTER that drop. They were never transmitted, and the marker is
	// what lets a freed slot NAK them forward if this staging is rolled back.
	//
	// A CALLER may own further live markers this drop also removed and this loop cannot rediscover,
	// like one for a delivery withheld at the in-flight cap. Re-installing those is the caller's
	// (stageDrainKeepingMarksLocked). A COMMITTED teardown drops them again, in commitDrains for a
	// staged drain and in purgeConsumerPendingLocked otherwise.
	//
	// BEFORE the "nothing staged" return below, not after: when every allocation was withdrawn
	// there is no drain to stage, but the marker rule is unchanged.
	for k, ackSubject := range cancelled {
		// An empty subject records nothing: there is nothing to NAK, and it must never
		// reach sendMsg.
		sess.recordWithheldAttemptLocked(k.jsDur, k.sseq, ackSubject, mqttOfferOrigin{})
	}
	if !unresolvedSeen && !sess.durableRestrictedLocked(cc.Durable) {
		return false // everything mapped was proven unsent: ordinary teardown
	}
	// On the drain itself, so the markers commit or roll back with the staging that made them.
	d.cancelled = cancelled

	if sess.drains == nil {
		sess.drains = make(map[string]*mqttDrain)
	}
	if sess.drainByDur == nil {
		sess.drainByDur = make(map[string]*mqttDrain)
	}
	sess.drains[sid] = d
	sess.drainByDur[cc.Durable] = d
	delete(sess.cons, sid)
	return true
}

// settleAdoptedRetentionsLocked runs the retention lifecycle's settlement step over ALL
// retained adoptions, and it is called only from a CONFIRMED outcome.
//
// Over the retention map, never over sess.cons: the question is what became of each entry
// this session is still holding open, and iterating the consumers instead would visit sids
// no retention concerns while missing the one the record builder will never see again.
//
// An entry is released only where a settled disposition accounts for it:
//
//   - the sid gained ordinary MEMBERSHIP, so the builder now names the durable in Cons;
//   - responsibility moved to an ACTIVE drain under that sid, which the builder names in
//     Drains on its own account;
//   - the consumer this retention describes is no longer the one the sid holds, and this
//     outcome is confirmed, so its deletion or replacement is committed.
//
// The third is why the helper may not run speculatively: a changed pointer on its own is not
// evidence that disposal was authorized, and staging legitimately removes cons[sid] for a
// while. Releasing there is what would let a definite UNSUBSCRIBE failure restore the
// consumer and the membership with the retention already gone, leaving the next save naming
// the durable nowhere.
//
// sess.mu must be held.
func (sess *mqttSession) settleAdoptedRetentionsLocked() {
	for sid, d := range sess.adoptedDrains {
		if d == nil || d.cc == nil {
			sess.releaseAdoptedRetentionLocked(sid)
			continue
		}
		key := sid
		if strings.HasSuffix(key, mqttMultiLevelSidSuffix) {
			key = strings.TrimSuffix(key, mqttMultiLevelSidSuffix) + ".>"
		}
		if _, ok := sess.subs[key]; ok {
			sess.releaseAdoptedRetentionLocked(sid)
			continue
		}
		if sess.drains[sid] != nil {
			sess.releaseAdoptedRetentionLocked(sid)
			continue
		}
		if sess.cons[sid] != d.cc {
			sess.releaseAdoptedRetentionLocked(sid)
		}
	}
}

// reclassifyReactivatedDrainsLocked completes the sequence-level transition for the drains a
// SUBSCRIBE rollback has just handed their durables back.
//
// The snapshot is shallow, so the object restored is the PRE-ADOPTION drain, and the ordinary
// consumer may have allocated deliveries since. Staging's rule applies to them, because it is the same
// protocol fact: one proven unsent is withdrawn, with a marker so that a freed slot can NAK it
// forward, and one that may have been sent stands as the checkpoint's and keeps the drain.
//
// sess.mu must be held.
func (sess *mqttSession) reclassifyReactivatedDrainsLocked(durables []string) {
	for _, dur := range durables {
		d := sess.drainByDur[dur]
		if d == nil || d.cc == nil || d.retired {
			continue
		}
		cancelled := map[mqttDeferredKey]string{}
		for sseq, pi := range sess.cpending.entries(dur) {
			if ack := sess.pendingPublish[pi]; ack != nil && ack.kind == mqttPendingFast {
				sess.drainFastEntryLocked(cancelled, dur, sseq, pi, ack)
			}
		}
		for k, ackSubject := range cancelled {
			sess.recordWithheldAttemptLocked(k.jsDur, k.sseq, ackSubject, mqttOfferOrigin{})
		}
	}
}

// drainFastEntryLocked is how a drain's making (UNSUBSCRIBE staging, a rolled-back adoption's
// reclassification) takes a fast allocation (qos1_fast.go): proven unsent it is withdrawn, with nothing
// durable to void, and recorded in cancelled; otherwise it stays as it is. The QoS 1 checkpoint owns
// it, and the drain over its durable is restricted while fast state names it (fastHeldDurableLocked),
// so its re-offer resends through the standing entry.
//
// sess.mu must be held.
func (sess *mqttSession) drainFastEntryLocked(cancelled map[mqttDeferredKey]string, dur string,
	sseq uint64, pi uint16, ack *mqttPending) {
	if sess.provenUnsentReleasableLocked(ack) {
		cancelled[mqttDeferredKey{dur, sseq}] = ack.jsAckSubject
		sess.untrackPublishEntry(pi, mqttUntrackUnanswered)
	}
}

// commitDrains marks every staged drain committed, after the packet's save has
// been CONFIRMED. From here a fresh delivery on the filter is discarded (acked)
// rather than left to AckWait.
//
// WHOLE-SESSION, which is a precondition on the caller rather than a claim about scope:
// the session is serialized by its locked-map entry and every stager — an UNSUBSCRIBE, or
// a SUBSCRIBE's QoS 0 conversion — commits or rolls back inside its own packet, so the
// staged set is always exactly the calling packet's.
//
// sess.mu must be held.
func (sess *mqttSession) commitDrains() {
	for _, d := range sess.drains {
		if !d.staged {
			continue
		}
		d.staged = false
		if d.cc != nil {
			sess.withdrawWindowLocked(d.cc.Durable)
		}
		// The teardown is committed, so the staging these markers serve is settled and
		// they have nothing left to NAK forward; they would otherwise linger. Only
		// a rollback keeps them.
		//
		// Deliberately NOT "the consumer is gone and nothing will re-offer them": this drain
		// KEEPS its consumer, which is the whole point of draining, and an unacknowledged
		// withheld sequence can still be re-offered — the delivery callback's drain arm
		// acknowledges it there. What ends is the marker's purpose, not the re-offer.
		for k := range d.cancelled {
			sess.dropMarkerLocked(k)
		}
		d.cancelled = nil
	}
}

// rollbackStagedDrains undoes staging when the packet's save failed: the drains
// vanish and their consumers go back into cons. Nothing was torn down, so the
// subscription and its deliveries simply continue.
//
// The SUBSCRIBE path uses unconvertDowngradeDrainsLocked instead, which does the same
// per named drain: there the un-convert must run before rollbackSubscribePacket
// enumerates sess.cons, and naming the drains makes that disposition provable per drain.
//
// sess.mu must be held.
func (sess *mqttSession) rollbackStagedDrains() {
	for sid, d := range sess.drains {
		if !d.staged {
			continue
		}
		delete(sess.drains, sid)
		delete(sess.drainByDur, d.cc.Durable)
		if sess.cons == nil {
			sess.cons = make(map[string]*ConsumerConfig)
		}
		sess.cons[sid] = d.cc
	}
	if len(sess.drains) == 0 {
		sess.drains = nil
	}
	if len(sess.drainByDur) == 0 {
		sess.drainByDur = nil
	}
}

// drainSidForDurable finds the sid a drained durable is filed under.
//
// sess.mu must be held.
func (sess *mqttSession) drainSidForDurable(durable string) (string, bool) {
	for sid, d := range sess.drains {
		if d.cc != nil && d.cc.Durable == durable {
			return sid, true
		}
	}
	return _EMPTY_, false
}

// dropDrainLocked removes a drain from both maps and returns its sid.
//
// sess.mu must be held.
func (sess *mqttSession) dropDrainLocked(d *mqttDrain) string {
	sid, _ := sess.drainSidForDurable(d.cc.Durable)
	if sid != _EMPTY_ {
		delete(sess.drains, sid)
	}
	delete(sess.drainByDur, d.cc.Durable)
	if len(sess.drains) == 0 {
		sess.drains = nil
	}
	if len(sess.drainByDur) == 0 {
		sess.drainByDur = nil
	}
	return sid
}

// restoreDrainLocked files a drain under a sid, in BOTH maps.
//
// It is the only two-map insertion in the package, and that is deliberate: drains alone is
// not enough — the delivery callback finds a drain through drainByDur, drain recovery
// queries that key, and a drain missing from it looks absent to everything except a
// teardown. Three callers: undoing dropDrainLocked when the save that would have made the
// drop durable failed, restoring the record's drains on a resume, and re-asserting a drain a
// merge accepted from a recognised fork's candidate delta (sess_fork_repair.go).
//
// sess.mu must be held, or the session must not yet be reachable.
func (sess *mqttSession) restoreDrainLocked(sid string, d *mqttDrain) {
	if sid == _EMPTY_ || d == nil || d.cc == nil {
		return
	}
	// Terminal retirement, refused at the door. DEFENSIVE, and labelled so rather than
	// presented as a live route: no production schedule reaches here with a retired object
	// today — the fork-repair and record-restore callers all mint fresh objects through
	// mqttDrainFromPersisted, and recoverDrains restores under the sid dropDrainLocked
	// returned, which is empty for an already-retired object. The guard is here
	// because this is the package's only re-insertion of an EXISTING drain object into both
	// maps, and a terminal invariant belongs at that one door. (stageDrain writes both maps
	// too, but for a freshly staged drain built from a live consumer, which can never be a
	// retired object.)
	if d.retired {
		return
	}
	if sess.drains == nil {
		sess.drains = make(map[string]*mqttDrain)
	}
	if sess.drainByDur == nil {
		sess.drainByDur = make(map[string]*mqttDrain)
	}
	sess.drains[sid] = d
	sess.drainByDur[d.cc.Durable] = d
}

// ---------------------------------------------------------------------------
// Retirement
// ---------------------------------------------------------------------------

// retireDrainLocked is retirement's whole no-request half: it releases the sid AND closes
// the delivery path, both under ONE sess.mu hold, and marks the object terminally retired.
//
// Once this returns ok, this drain object can never again deliver to this session and can
// never be handed back to it — so a delete issued arbitrarily late by this session object
// can only name something that object no longer uses. That is what lets the disposal WAIT
// for an answer (disposeRetiredDrainConsumer) instead of firing and forgetting.
//
// It issues no request, so it is safe to call with a record transaction open.
//
// sess.mu must be held.
func (sess *mqttSession) retireDrainLocked(c *client, d *mqttDrain) (durable string, ok bool) {
	// Ownership is proven through the SID, not through drainByDur, and that is issue #96's
	// repair rather than a simplification. restoreDrains deletes the drainByDur entry when a
	// delivery subscription fails to restore while sess.drains[sid] survives, so a
	// drainByDur-keyed guard could never retire such a drain.
	//
	// It is REPLACED, not removed: the guard exists to stop a stale call acting on a
	// replacement, and scanning by durable and then requiring pointer equality still rejects
	// both a replacement under a different durable and a different object under the same
	// one. The lookup, the equality check and the removal all happen under this single
	// acquisition, which is what makes that true.
	sid, found := sess.drainSidForDurable(d.cc.Durable)
	if !found || sess.drains[sid] != d {
		return _EMPTY_, false // already torn down, or replaced by an adoption
	}
	d.retired = true

	// The delivery barrier goes on WITH the map drop, never after it, and that ordering is
	// the whole of the repair. A callback dispatched before retirement re-checks
	// sub.mqtt.closed and only THEN looks the drain up, both under one acquisition of this
	// same lock (mqttDeliverMsgCbQoS12). Setting closed here means no interleaving can
	// observe closed==false together with an absent drain, which is the state that let such
	// a callback fall through to ordinary PUBLISH processing and send the source under a fresh
	// identifier. processUnsub alone does not reach it: it removes the
	// subscription from c.subs while the *subscription the callback already holds stays
	// valid, which is why execDeferredConsumerDeleteClassified and
	// closeSharedGroupTargetDeliveryLocked both set this flag IN ADDITION to unsubscribing.
	//
	// Lock order sess.mu -> subsMu -> c.mu, as restoreDrains and reclaimDrainDeliveryLocked
	// both already establish by calling processQOS12Sub with sess.mu held.
	if c != nil && d.cc.DeliverSubject != _EMPTY_ {
		sess.subsMu.Lock()
		c.mu.Lock()
		sub := c.subs[d.cc.DeliverSubject]
		c.mu.Unlock()
		if sub != nil && sub.mqtt != nil {
			sub.mqtt.closed = true
		}
		sess.subsMu.Unlock()
	}

	sess.dropDrainLocked(d)
	return d.cc.Durable, true
}

// disposeRetiredDrainConsumer hands a retired drain's consumer to the retirement owner (issue #107
// 7c-lc): the drain's confirmed omission is the decision that its consumer is ended, taken under
// ent, the entitlement of the connection whose transaction carried the omission. It is never
// deleted here: a delivery may still hold it, and a delete that
// found it was no route's to make before those holds are released. The owner retires it, its
// name with it, and records the classified delete; a decision with no entitlement is not recorded
// and the consumer is left for recovery.
//
// The test seam observes the hand-off and may suppress it (send=false), which is how a test models
// a crash between the omission and the disposal decision.
//
// No lock held on entry; issues no request, so it is safe under an open record transaction.
func (sess *mqttSession) disposeRetiredDrainConsumer(c *client, durable string, ent mqttOutboundEntitlement) {
	if h := mqttTestDrainDeleteHookV.Load(); h != nil {
		if send, _, _ := (*h)(durable, false); !send {
			return
		}
	}
	sess.mu.Lock()
	gen := sess.gen
	sess.mu.Unlock()
	sess.handSourceDisposal(gen, durable, _EMPTY_, mqttDisposalDrainRetired, ent, "drain-retired")
}

// finishDrainIfEmpty tears a drain down once nothing needs its consumer: a save that omits its
// record entry first, which is what makes the durable unreferenced before it is deleted (I3), then
// the retirement.
//
// Deleting the durable also discards any still-unacked copy of a settled source. That is
// intended: those exchanges are complete.
//
// Retirement is two halves. retireDrainLocked releases the sid and closes the delivery
// barrier together under one sess.mu hold, so nothing that was already dispatched can
// deliver afterwards; then the consumer delete is CLASSIFIED rather than assumed. This form
// disposes INLINE, so it is only for callers holding no record transaction — a landed
// continuation goes through finishDrainIfEmptyInTx.
//
// No lock held on entry, and no record transaction held by this goroutine.
func (sess *mqttSession) finishDrainIfEmpty(c *client, d *mqttDrain) {
	sess.mu.Lock()
	marked := d.removalMarked
	sess.mu.Unlock()
	if marked {
		// A MARK IS AN INTENT UNTIL ITS OWNING SAVE HAS A VERDICT. The mark is set and saved inside
		// one record transaction, so waiting for the record fence waits that save out: a definite
		// failure has taken the mark back by then (inside the fence), and an outcome still unknown
		// leaves the omission to the owner's landed continuation. Only a mark that survived a
		// settled record is a landed omission this caller may retire on.
		tok := sess.beginRecordTx()
		sess.mu.Lock()
		still, uncertain := d.removalMarked, sess.seqUncertain
		sess.mu.Unlock()
		if terr := sess.endRecordTx(tok); terr != nil && c != nil {
			c.Errorf("MQTT: %v", terr)
		}
		if !still || uncertain {
			return
		}
	}
	// A save has already carried this drain's omission, so the durable is unreferenced and the
	// disposal decision may go, with no save here. Otherwise the drain is still referenced: the
	// removal needs its own transaction before anything is deleted, or a crash strands a reference
	// to a durable that no longer exists.
	if !marked && !sess.removeEmptyDrainReference(c, d) {
		return
	}
	sess.mu.Lock()
	ent := d.removalEnt
	sess.mu.Unlock()
	if durable, ok := sess.retireDrain(c, d); ok {
		sess.disposeRetiredDrainConsumer(c, durable, ent)
	}
}

// removeEmptyDrainReference is the owned transition for a drain the record still names and
// which owes nothing: it marks the object, writes the record that omits it, and reports
// whether that omission is CONFIRMED, which is the only outcome that licenses a delete.
//
// The three outcomes are the ones every classified write here has, and none of them may
// delete on an unproven omission:
//
//   - confirmed: the durable is unreferenced, so the caller retires and deletes;
//   - definite failure: nothing was stored, so the mark comes off, the reference stands, and
//     the retirement is owed to the next resume — recoverDrains revisits it through
//     retireEmptyDrains, subject to that pass's own eligibility and skip guards;
//   - ambiguous: the omission MAY be durable, so the mark STAYS — the builder keeps omitting
//     and the sid keeps refusing adoption, because reusing a durable whose omission has
//     landed is what would leave a live consumer no record names — and the landed
//     continuation owns the delete.
//
// No lock held on entry.
func (sess *mqttSession) removeEmptyDrainReference(c *client, d *mqttDrain) bool {
	// The deciding connection's entitlement, read before any session lock: a removal this
	// transaction marks is that connection's decision (issue #107 7c-lc).
	removalEnt, _ := c.outboundEntitlement()
	tok := sess.beginRecordTx()
	sess.mu.Lock()
	marked := sess.markRemovalIfEligibleLocked(d, removalEnt)
	sess.mu.Unlock()
	if !marked {
		// Not eligible: a delivery or an unresolved reservation still names this durable.
		// Leave the reference, and say nothing was removed.
		if terr := sess.endRecordTx(tok); terr != nil && c != nil {
			c.Errorf("MQTT: %v", terr)
		}
		return false
	}
	outcome, err := sess.saveClassified(tok)
	if outcome == saveMaybeLanded {
		sess.retainOnLanded(func(recordTx) {
			// The IN-TRANSACTION form, because a landed continuation runs under the
			// RESOLVER's open record transaction: disposeRetiredDrainConsumer waits for a
			// JetStream answer and requires its caller to hold no fence, so calling it
			// here would pin the session's record fence for up to the JetStream timeout
			// on a slow or unavailable delete, blocking every other writer. The queued
			// form drains at the transaction's release boundary instead, which is the
			// failure mode finishDrainIfEmptyInTx already exists for.
			//
			// It re-validates the exact object, as retireDrainLocked does: an adoption
			// cannot have taken this durable — a marked drain refuses one — but the drain
			// may have been retired or replaced by another route meanwhile.
			sess.finishDrainIfEmptyInTx(c, d)
		})
	}
	// The mark comes off INSIDE the fence, before it is released, and that ordering is the
	// repair rather than tidiness: releasing first leaves a window in which another writer
	// acquires the fence and persists the omission this attempt has just failed to make —
	// and the transaction's own verdict handoff can write in it too. The mark would then be
	// cleared over a record that no longer names the durable, adoption would be permitted,
	// and a sibling sweep could delete the reused consumer.
	if outcome == saveDefinitelyFailed {
		sess.mu.Lock()
		sess.clearRemovalMarkLocked(d)
		sess.mu.Unlock()
	}
	if terr := sess.endRecordTx(tok); terr != nil && c != nil {
		c.Errorf("MQTT: %v", terr)
	}
	if err != nil {
		if c != nil {
			c.Debugf("MQTT: unable to persist the removal of an empty drain reference for %q: %v",
				d.cc.Durable, err)
		}
		return false
	}
	return true
}

// finishDrainIfEmptyInTx is finishDrainIfEmpty for the retained continuations, which run
// under the uncertain-write resolver's OPEN record transaction. They may not block on a
// JetStream request while holding the fence, so the disposal is queued and drained at the
// transaction's release boundary in endRecordTxLocked. The split is explicit HERE, at the
// call site, rather than inferred from sess.recordTxOpen — a caller knows whether it owns a
// transaction, and a flag read cannot distinguish "mine" from "somebody else's".
//
// No lock held on entry.
func (sess *mqttSession) finishDrainIfEmptyInTx(c *client, d *mqttDrain) {
	// Under an open transaction, so no removal save can be issued here. The caller is a
	// landed continuation of the save that ALREADY carried this drain's omission, so the
	// mark is set and the delete is licensed. An unmarked drain is still referenced and is
	// left to the next resume rather than deleted on an unproven omission.
	sess.mu.Lock()
	marked, ent := d.removalMarked, d.removalEnt
	sess.mu.Unlock()
	if !marked {
		return
	}
	durable, ok := sess.retireDrain(c, d)
	if !ok {
		return
	}
	sess.mu.Lock()
	sess.pendingDrainDisposals = append(sess.pendingDrainDisposals, mqttDrainDisposal{durable: durable, ent: ent})
	sess.mu.Unlock()
}

// retireDrain is the locking and refund wrapper both forms share: the critical section, the
// charge refund, then the unsubscribe. It issues no JetStream request, so it is safe under
// an open transaction.
//
// No lock held on entry.
func (sess *mqttSession) retireDrain(c *client, d *mqttDrain) (durable string, ok bool) {
	sess.mu.Lock()
	durable, ok = sess.retireDrainLocked(c, d)
	if !ok {
		sess.mu.Unlock()
		return _EMPTY_, false
	}
	if d.charged {
		sess.refundConsumerChargeLocked(durable)
	}
	deliverSubject := d.cc.DeliverSubject
	sess.mu.Unlock()

	// Test seam, fired with sess.mu RELEASED and the barrier and map drop already both
	// applied: it is what lets a test hold retirement here and release a paused delivery
	// callback, so "the barrier is atomic with the map drop" is an assertion rather than a
	// race against the scheduler. It belongs in this caller, not in retireDrainLocked,
	// which is called with the lock already held and neither acquires nor releases it.
	if h := mqttTestDrainRetirementUnlockedHookV.Load(); h != nil {
		(*h)(durable)
	}

	if c != nil && deliverSubject != _EMPTY_ {
		if err := c.processUnsub([]byte(deliverSubject)); err != nil {
			c.Errorf("MQTT: error unsubscribing from a finished drain on %q: %v", deliverSubject, err)
		}
	}
	return durable, true
}

// drainDurablesLocked lists the draining durables, for teardown paths that must delete
// them alongside the ordinary consumers.
//
// sess.mu must be held.
func (sess *mqttSession) drainDurablesLocked() []string {
	if len(sess.drains) == 0 {
		return nil
	}
	out := make([]string, 0, len(sess.drains))
	for _, d := range sess.drains {
		if d.cc != nil {
			out = append(out, d.cc.Durable)
		}
	}
	return out
}

// restoreDrainsFromRecord rebuilds the session's drains from a persisted record.
// Called wherever Cons is restored, so a drain is never invisible to a teardown.
//
// sess.mu must not be held (the session is not yet reachable).
func (sess *mqttSession) restoreDrainsFromRecord(ps *mqttPersistedSession) {
	if len(ps.Drains) == 0 {
		return
	}
	for sid, pd := range ps.Drains {
		sess.restoreDrainLocked(sid, mqttDrainFromPersisted(pd))
	}
}

// ---------------------------------------------------------------------------
// Resume
// ---------------------------------------------------------------------------

// restoreDrains re-establishes the delivery subscriptions of drains restored from
// the session record, so their started deliveries can be redelivered and completed
// after a disconnect, a restart or a failover.
//
// drainByDur is registered BEFORE the subscription is created, and the creation
// happens under sess.mu (as processJSConsumer does), so the first delivery that
// interest triggers cannot observe an initialized subscription without its drain
// and process a started delivery as an ordinary one.
//
// Runs from the client's readLoop after the subscriptions have been restored, and
// before resendPendingRedelivery, so a NAK'd redelivery lands on a subscription
// that exists.
//
// No lock held on entry.
func (sess *mqttSession) restoreDrains(c *client) {
	sess.mu.Lock()
	if len(sess.drains) == 0 {
		sess.mu.Unlock()
		return
	}
	type pending struct {
		sid string
		d   *mqttDrain
	}
	todo := make([]pending, 0, len(sess.drains))
	for sid, d := range sess.drains {
		todo = append(todo, pending{sid, d})
	}
	sess.mu.Unlock()

	for _, p := range todo {
		d := p.d
		// Test seam, fired with sess.mu RELEASED and before the per-item lock: the only
		// point from which a test can retire this captured object and then let the install
		// proceed with nothing else failing, which is the schedule the recheck below
		// exists for. See setMQTTTestDrainRestorePreInstallHook.
		if h := mqttTestDrainRestorePreInstallHookV.Load(); h != nil {
			(*h)(d.cc.Durable)
		}
		sess.mu.Lock()
		// Re-check ownership AND retirement, under this lock, before installing anything.
		// The todo snapshot was taken under an earlier acquisition and released, so this
		// drain may have been retired in between — and retirement releases the sid and
		// closes the delivery path, so installing a reverse-index entry and a delivery
		// subscription for it would hand a terminally retired object a live delivery route
		// on a durable that has been delete-requested.
		sid, ok := sess.drainSidForDurable(d.cc.Durable)
		if !ok || sess.drains[sid] != d || d.retired {
			sess.mu.Unlock()
			continue
		}
		if sess.drainByDur == nil {
			sess.drainByDur = make(map[string]*mqttDrain)
		}
		sess.drainByDur[d.cc.Durable] = d
		inbox := d.cc.DeliverSubject
		// The FILTER's key, not empty: a drain never decides No Local while it drains, but a
		// re-SUBSCRIBE ADOPTS this very subscription as ordinary membership, and from then on
		// it does. See mqttSub.filterKey.
		_, err := sess.processQOS12Sub(c, []byte(inbox), []byte(inbox), nil, mqttSidFilterKey(sid),
			isMQTTReservedSubscription(d.subject), d.qos, d.noLocal, d.rap, false, d.subID,
			d.cc.Durable, mqttDeliverMsgCbQoS12, true)
		if err != nil {
			// Roll the registration back rather than leaving a drain nothing
			// delivers for: the next resume retries.
			delete(sess.drainByDur, d.cc.Durable)
		}
		sess.mu.Unlock()
		if err != nil {
			c.Errorf("MQTT: unable to restore the delivery subscription of drained consumer %q: %v", d.cc.Durable, err)
		}
	}
}

// recoverDrains reconciles the restored drains at a resume: it retires each one nothing needs any
// more, and drops each one whose consumer is PROVEN gone.
//
// Only an authoritative not-found says a consumer is gone. Deliberately NOT a rule: "the consumer
// reports nothing pending". This runs before source interest is re-established, and a push consumer
// whose deliver subject has no subscriber reports NumAckPending == 0 for deliveries that were merely
// reset to not-yet-delivered.
//
// The retirement comes first and asks the session alone (retireEmptyDrains), whatever the lookup
// said. What is left is restricted, and a consumer that is gone is a fact about it that the
// session's own state cannot supply: a restored fast allocation no frame on this binding carried can
// never be offered again, so its obligation ends here, and with it the drain's last restriction. A
// delivery the client may hold keeps its identifier and the drain.
//
// Every lookup happens BEFORE the record transaction opens, the transaction opens BEFORE the first
// mutation (I8), and a failed save restores the drains it dropped.
//
// No lock held on entry.
func (sess *mqttSession) recoverDrains(c *client) {
	sess.mu.Lock()
	drains := make([]*mqttDrain, 0, len(sess.drains))
	for _, d := range sess.drains {
		if d.cc == nil {
			continue
		}
		drains = append(drains, d)
	}
	id := sess.id
	sess.mu.Unlock()
	if len(drains) == 0 {
		return
	}

	var gone []*mqttDrain
	for _, d := range drains {
		if ci, err := sess.jsa.lookupConsumer(mqttStreamName, d.cc.Durable); ci == nil && err != nil &&
			!isErrorOtherThan(err, JSConsumerNotFoundErr) {
			gone = append(gone, d)
		}
	}
	sess.retireEmptyDrains(c, drains)
	if len(gone) == 0 {
		return
	}

	type droppedDrain struct {
		d   *mqttDrain
		sid string
	}
	var dropped []droppedDrain
	tok := sess.beginRecordTx()
	sess.mu.Lock()
	for _, d := range gone {
		dur := d.cc.Durable
		if sid, ok := sess.drainSidForDurable(dur); !ok || sess.drains[sid] != d {
			continue // retired above
		}
		// The obligation of a restored fast allocation ends here as the floor observer ends it on the
		// same proof (releaseRestoredBelowFloor): the deletion proves every source of it settled.
		var proven []uint64
		sess.recEach(func(rec *mqttRecEntry) {
			if rec.e.U == dur && rec.state != mqttRecProven {
				proven = append(proven, rec.e.Q)
			}
		})
		for _, q := range proven {
			sess.fastRecoveryProveSourceLocked(dur, q, 0, _EMPTY_)
		}
		for pi, ack := range sess.pendingPublish {
			if mqttRestoredUntransmitted(ack) && ack.jsDur == dur && ack.sendNonce == _EMPTY_ {
				sess.untrackPublishEntry(pi, mqttUntrackUnanswered)
			}
		}
		if sess.durableRestrictedLocked(dur) {
			// Fast state (or an unresolved reservation) still names the durable: the drain is the
			// checkpoint delivery's route, and its retirement follows the last fast owner
			// (wakeFastHeldDrains).
			continue
		}
		dropped = append(dropped, droppedDrain{d: d, sid: sess.dropDrainLocked(d)})
	}
	sess.mu.Unlock()
	if len(dropped) == 0 {
		if terr := sess.endRecordTx(tok); terr != nil {
			c.Errorf("MQTT: %v", terr)
		}
		return
	}

	outcome, err := sess.saveClassified(tok)
	// What a PROVEN save owes, for both landed arms: the local charge of every drain dropped here.
	// HERE and not at the drop, because a definite failure puts the drain back STILL CHARGED and there
	// is no honest way to charge it again. Retirement's own refund cannot cover these: they never
	// reach it. A second refund is a no-op (refundConsumerChargeLocked).
	landed := func() {
		sess.mu.Lock()
		for _, p := range dropped {
			if p.d.charged {
				sess.refundConsumerChargeLocked(p.d.cc.Durable)
			}
		}
		sess.mu.Unlock()
	}
	switch outcome {
	case saveLanded:
		landed()
	case saveDefinitelyFailed:
		// Undo exactly what was changed, still inside the transaction.
		sess.mu.Lock()
		for _, p := range dropped {
			sess.restoreDrainLocked(p.sid, p.d)
		}
		sess.mu.Unlock()
	case saveMaybeLanded:
		// The record may already carry the drop, so keep it, and the resolver settles it by
		// re-attempting those exact bytes.
		sess.retainOnLanded(func(recordTx) { landed() })
	}
	if terr := sess.endRecordTx(tok); terr != nil {
		c.Errorf("MQTT: %v", terr)
	}
	if err != nil {
		c.Debugf("MQTT: unable to persist drain reconciliation for %q: %v", id, err)
		if outcome == saveMaybeLanded {
			// Runs during CONNECT, so resolve it now rather than leaving the
			// reconciliation to the periodic pass's next tick.
			sess.resolveUncertainNow(c)
		}
	}
}

// retireEmptyDrains hands each of drains that nothing needs to the ordinary retirement path: one that
// arrived that way from the record, or whose delivery subscription failed to restore.
//
// No lock held on entry.
func (sess *mqttSession) retireEmptyDrains(c *client, drains []*mqttDrain) {
	sess.mu.Lock()
	empty := make([]*mqttDrain, 0, len(drains))
	for _, d := range drains {
		// Ownership by SID, matching finishDrainIfEmpty's own guard: a drainByDur test here
		// would skip exactly the drain whose delivery subscription failed to restore.
		sid, ok := sess.drainSidForDurable(d.cc.Durable)
		if !ok || sess.drains[sid] != d {
			continue
		}
		// A delivery the checkpoint holds, or an unresolved reservation that may name this durable:
		// retiring here would delete the consumer it belongs to.
		if sess.durableRestrictedLocked(d.cc.Durable) {
			continue
		}
		empty = append(empty, d)
	}
	sess.mu.Unlock()
	for _, d := range empty {
		sess.finishDrainIfEmpty(c, d)
	}
}

// mqttPubRelSourceKey keys a source delivery for the indexes built over these
// records.
func mqttPubRelSourceKey(dur string, seq uint64) string {
	return dur + "/" + strconv.FormatUint(seq, 10)
}

// mqttDrainHold is WHY a drain owns its sid exclusively. Any value other than
// mqttDrainNotHeld means held.
type mqttDrainHold uint8

const (
	mqttDrainNotHeld mqttDrainHold = iota
	// mqttDrainHeldRemovalOutstanding: an owned retirement transition has marked this
	// drain's reference for omission and its save has not been proven either way. The
	// omission may already be durable, so REUSING this durable is the one thing the
	// ambiguous window must not allow: an adoption there would leave a live consumer whose
	// durable no record names, and a sibling sweep acts on exactly that. A definite failure
	// clears the mark and the filter is servable again.
	mqttDrainHeldRemovalOutstanding
)

// reason renders the hold for the refusal messages.
func (h mqttDrainHold) reason() string {
	if h == mqttDrainHeldRemovalOutstanding {
		return "has an outstanding reference-removal write, so its durable may already be " +
			"unreferenced and must not be reused; the filter is servable again once that " +
			"write is resolved"
	}
	return _EMPTY_
}

// drainSidHoldLocked reports whether the drain under sid may not be taken by a subscription
// cycle, and why. Every path that would adopt it, or occupy or provision under its sid, asks this one
// question rather than re-deriving the condition.
//
// Session lock held on entry.
func (sess *mqttSession) drainSidHoldLocked(sid string) mqttDrainHold {
	if d := sess.drains[sid]; d != nil && d.removalMarked {
		return mqttDrainHeldRemovalOutstanding
	}
	return mqttDrainNotHeld
}

// markRemovalIfEligibleLocked decides whether this attempt's save may OMIT the drain's
// reference, and marks the object if so. It reports whether it marked.
//
// Nothing may still need the durable (durableRestrictedLocked), a delivery the checkpoint holds or an
// unresolved reservation that may name it. Skipping that is a cross-broker loss, not a local
// untidiness: once a save has omitted the entry, a sibling's orphan sweep may delete the durable, and
// declining to retire locally afterwards does not reach that sweep.
//
// sess.mu must be held.
func (sess *mqttSession) markRemovalIfEligibleLocked(d *mqttDrain, ent mqttOutboundEntitlement) bool {
	if d == nil || d.cc == nil || d.retired || d.removalMarked {
		return false
	}
	if sess.durableRestrictedLocked(d.cc.Durable) {
		return false
	}
	d.removalMarked = true
	d.removalEnt = ent
	return true
}

// clearRemovalMarkLocked undoes a mark whose save DEFINITELY failed: nothing was stored, so
// the reference stands and the drain is fully live again.
//
// An AMBIGUOUS outcome deliberately does not come here. The omission may have landed, so
// the mark stays, the builder keeps omitting, adoption keeps being refused, and the landed
// continuation owns the delete.
//
// sess.mu must be held.
func (sess *mqttSession) clearRemovalMarkLocked(d *mqttDrain) {
	if d != nil {
		d.removalMarked, d.removalEnt = false, mqttOutboundEntitlement{}
	}
}

// reclaimDrainDeliveryLocked gives a restored drain the delivery subscription its
// resume could not install, and adopts it, so a re-SUBSCRIBE ends with a consumer
// that actually delivers.
//
// Without it a re-SUBSCRIBE over such a drain is answered SUBACK SUCCESS and then
// delivers nothing for the rest of the connection: adoption moves the durable into
// sess.cons, and processJSConsumer's existing-consumer arm reads that entry as proof
// a delivery subscription exists. Two resumes leave a drain in that state — the
// blanket QoS 2 withholding when PUBREL setup fails, and a restore whose own
// processQOS12Sub failed.
//
// It installs with the SUBSCRIBE'S OWN terms and adopts in this same critical
// section, and both halves of that are load-bearing.
//
// Installing with the DRAIN's terms and letting processJSConsumer's refresh correct
// them afterwards is WRONG, because that refresh runs after this lock is released:
// the callback can select with the old terms against a backlog this very call made
// available. A drain carrying noLocal=true, a message from this very session that was
// never started, and a re-SUBSCRIBE asking noLocal=false is enough — the callback acks
// that message away where the unrepaired broker leaves it pending. There is no
// window to close if the terms are right at install.
//
// Adopting HERE rather than leaving it to processJSConsumer keeps the durable from
// being observable as neither a drain nor a consumer.
//
// It deliberately does NOT register drainByDur first. restoreDrains does, and is
// right to, because the drain it installs for STAYS a drain. Here the drain is about
// to stop being one, so the entry would be REDUNDANT: under this one lock nothing can
// observe it between the registration and the adoption that removes it again, which
// is the same fact that makes the adoption safe. A review round checked every
// install-time reader and found none that consults the reverse index.
//
// What it does NOT establish: that a failed filter hands the drain back — adoption keeps
// its existing behavior, and the durable an adopted-then-failed filter strands is filed.
// (This also named the already-started QoS 2 exchange retransmitted at QoS 1 under a QoS 1
// re-SUBSCRIBE; that residual is CLOSED — an exchange's QoS is now carried, not
// recomputed.) Stated in docs/CONFORMANCE.md.
//
// sess.mu must be held; the caller releases it before processJSConsumer, which
// acquires it itself.
func (sess *mqttSession) reclaimDrainDeliveryLocked(c *client, subject, sid string,
	qos byte, noLocal, retainAsPublished bool, subID int) (*mqttDrain, error) {

	d := sess.drains[sid]
	if d == nil || d.cc == nil {
		return nil, nil
	}
	// The helper's OWN refusal, not a copy of adoptDrainLocked's: it runs BEFORE that
	// one, so nothing else covers it, and installing interest for a held drain would
	// hand its filter delivery the hold exists to withhold (issue #96).
	if sess.drainSidHoldLocked(sid) != mqttDrainNotHeld {
		return nil, nil
	}
	// Already delivering. Nothing to reclaim, and adoption stays exactly where it is
	// for every healthy drain — this acts on the defective state alone.
	//
	// The test is the SUBSCRIPTION, not the reverse index, and a test that drove the
	// real producer proved why: restoreDrainLocked registers drainByDur the moment the
	// record is restored, BEFORE any subscription exists, and the blanket QoS 2
	// withholding then leaves that entry in place while installing nothing. Keying on
	// the index reads such a drain as healthy and declines to repair the one state
	// this helper exists for. The index says a drain is known; only the subscription
	// says it can deliver.
	//
	// c.mu inside sess.mu is the order closeSharedDeliveryLocked already uses.
	inbox := d.cc.DeliverSubject
	c.mu.Lock()
	existing := c.subs[inbox]
	c.mu.Unlock()
	if existing != nil {
		return nil, nil
	}
	// isMQTTReservedSubscription reads the FILTER, never the "$MQTT.sub.*" deliver
	// subject, and the flag is set once at install and never refreshed — so deriving
	// it from the filter is required rather than tidy. restoreDrains derives it the
	// same way.
	// The filter's key, because this subscription is adopted as ordinary membership right
	// below and decides No Local from then on. See mqttSub.filterKey.
	if _, err := sess.processQOS12Sub(c, []byte(inbox), []byte(inbox), nil, mqttSidFilterKey(sid),
		isMQTTReservedSubscription(subject), qos, noLocal, retainAsPublished, false, subID,
		d.cc.Durable, mqttDeliverMsgCbQoS12, true); err != nil {
		// Nothing to roll back: no map was touched, and processSub unsubscribes its own
		// NATS interest before c.subs[sid] is assigned, so no subscription survives.
		return nil, err
	}
	sess.adoptDrainLocked(sid)
	return d, nil
}

// adoptDrainLocked reclaims a draining consumer for a re-SUBSCRIBE of the same
// filter: the drain becomes an ordinary membership again, keeping its durable, its
// delivery subscription and — crucially — its started deliveries, which the client
// is still owed and which simply resume being delivered normally.
//
// No consumer is created, so nothing is charged: the drain's existing charge (if
// this process made one) carries straight back, which is why it cannot
// double-charge.
//
// Returns true when a drain was adopted.
//
// sess.mu must be held.
func (sess *mqttSession) adoptDrainLocked(sid string) bool {
	d := sess.drains[sid]
	if d == nil {
		return false
	}
	// A HELD drain REFUSES adoption: its omission may already be durable. Refusing keeps the drain and
	// its consumer exactly where they are. The caller reads false as "no drain to adopt" and provisions
	// afresh, which is what it already does for a filter that never had one.
	if sess.drainSidHoldLocked(sid) != mqttDrainNotHeld {
		return false
	}
	delete(sess.drains, sid)
	delete(sess.drainByDur, d.cc.Durable)
	if len(sess.drains) == 0 {
		sess.drains = nil
	}
	if len(sess.drainByDur) == 0 {
		sess.drainByDur = nil
	}
	if sess.cons == nil {
		sess.cons = make(map[string]*ConsumerConfig)
	}
	sess.cons[sid] = d.cc
	// RETAINED, so every record written from here names the durable — in Cons once the
	// membership lands, in Drains for as long as it has not. Between here and the packet's
	// final update the sid has a consumer and no membership, and the builder drops a cons
	// entry whose membership key is absent: without this the record names the durable
	// NOWHERE, and a sibling broker's orphan sweep deletes it, with its started deliveries,
	// while the session is live here (I8). See sess.adoptedDrains.
	sess.retainAdoptedDrainLocked(sid, d)
	return true
}

// retainAdoptedDrainLocked records the drain object an adoption has just removed, so the
// record builder can keep naming its durable while the sid holds a consumer and no
// membership key.
//
// Keyed by sid, and holding the OBJECT rather than the durable name, because the builder
// must be able to serialize the drain's terms and to confirm that the retention
// describes the consumer sess.cons[sid] currently names.
//
// sess.mu must be held.
func (sess *mqttSession) retainAdoptedDrainLocked(sid string, d *mqttDrain) {
	if sid == _EMPTY_ || d == nil || d.cc == nil {
		return
	}
	if sess.adoptedDrains == nil {
		sess.adoptedDrains = make(map[string]*mqttDrain, 1)
	}
	sess.adoptedDrains[sid] = d
}

// adoptedDrainForLocked reports the retained drain that describes the consumer this sid
// currently holds, or nil.
//
// The EXACT consumer identity is the test, not the sid alone: a retention whose cc is no
// longer the one cons[sid] names describes a consumer that has been replaced or deleted,
// and serializing it would name a durable this session no longer holds under that
// sid. Identity, never presence.
//
// sess.mu must be held.
func (sess *mqttSession) adoptedDrainForLocked(sid string) *mqttDrain {
	d := sess.adoptedDrains[sid]
	if d == nil || d.cc == nil {
		return nil
	}
	if cc := sess.cons[sid]; cc != d.cc {
		return nil
	}
	return d
}

// releaseAdoptedRetentionLocked drops the retention for one sid, and it is called ONLY from
// a settled disposition: the membership landed, responsibility moved to an active drain, or
// the consumer's deletion or replacement is committed.
//
// It is deliberately not a cleanup pass over the map. A retention whose sid has merely
// changed shape — staging that temporarily removes cons[sid], a mid-packet write, a nil
// update that saved nothing — is a settlement CANDIDATE, not a settled one, and dropping it
// there is what would let a definite UNSUBSCRIBE failure restore the consumer and the
// membership with the retention already gone.
//
// sess.mu must be held.
func (sess *mqttSession) releaseAdoptedRetentionLocked(sid string) {
	if sess.adoptedDrains == nil {
		return
	}
	if _, ok := sess.adoptedDrains[sid]; !ok {
		return
	}
	delete(sess.adoptedDrains, sid)
	if len(sess.adoptedDrains) == 0 {
		sess.adoptedDrains = nil
	}
	// Fresh fast offers withheld while the adoption stood go forward now (or behind the durable's
	// next blocker): the drain it adopted is settled one way or the other.
	sess.kickFastWithheldReleaseLocked()
}

// mqttTestDrainingAllowedV counts calls to drainingVerdictOf, so a test can pin that the
// precondition is evaluated once per PACKET rather than once per filter. Nil in production.
var mqttTestDrainingAllowedV atomic.Pointer[func()]

// mqttDrainingVerdict is drainingVerdictOf's answer: whether a drain may be created, and the
// cause of a refusal.
type mqttDrainingVerdict uint8

const (
	mqttDrainingAllowed mqttDrainingVerdict = iota
	// mqttDrainingUnverified: the messages stream could not be read; a later attempt may succeed.
	mqttDrainingUnverified
	// mqttDrainingConfiguredOff: the stream's configuration imposes a consumer inactivity limit,
	// the operator's choice; draining stays off while it stands.
	mqttDrainingConfiguredOff
)

// drainingVerdictOf reports whether a drain may be created at all, and the cause of a refusal.
//
// A drain must outlive an offline session, so a stream-level
// ConsumerLimits.InactiveThreshold is disqualifying: it gives every consumer a
// delete timer the consumer cannot opt out of, and reaping a drained durable
// takes its started deliveries with it (the messages stream is
// interest-retained). Where one is set — or where it cannot be verified — the
// calling operation — an UNSUBSCRIBE, or a QoS 0 re-SUBSCRIBE — falls back to the
// immediate teardown and says so, rather than creating a drain that will be silently
// destroyed.
//
// Mirrors the identical precondition shared subscriptions already enforce.
//
// No lock held on entry.
func (sess *mqttSession) drainingVerdictOf(c *client) mqttDrainingVerdict {
	// Test seam, fired on ENTRY: it counts eligibility evaluations specifically, which is
	// what "once per packet" is a claim about. Counting stream lookups in general would
	// not discriminate, because provisioning makes its own. Nil in production.
	if h := mqttTestDrainingAllowedV.Load(); h != nil {
		(*h)()
	}
	si, err := sess.jsa.lookupStream(mqttStreamName)
	if err != nil || si == nil {
		c.Warnf("MQTT: cannot verify the messages stream's consumer limits (%v); "+
			"UNSUBSCRIBE and a QoS 0 re-SUBSCRIBE will drop started QoS 1/2 deliveries as before "+
			"([MQTT-3.10.4-3] and [MQTT-3.8.4-4] not honored)", err)
		return mqttDrainingUnverified
	}
	if si.Config.ConsumerLimits.InactiveThreshold != 0 {
		c.Warnf("MQTT: the messages stream imposes a consumer inactivity limit, so a drained consumer " +
			"could be reaped with its messages; UNSUBSCRIBE and a QoS 0 re-SUBSCRIBE will drop " +
			"started QoS 1/2 deliveries as before ([MQTT-3.10.4-3] and [MQTT-3.8.4-4] not honored)")
		return mqttDrainingConfiguredOff
	}
	return mqttDrainingAllowed
}

// ---------------------------------------------------------------------------
// A QoS 0 re-SUBSCRIBE converts its consumer into a drain
// ---------------------------------------------------------------------------

// mqttDowngradeConversion is what one SUBSCRIBE packet's conversion produced, carried from
// the final-update boundary to the confirmation (or to the rollback) as one value.
//
// The drains are tracked INDIVIDUALLY rather than being re-derived from sess.drains,
// because the rollback owes a per-drain disposition: a consumer this packet CREATED and
// then converted has left sess.cons, so rollbackSubscribePacket's enumeration cannot see
// it, and the un-convert has to name exactly what to put back.
type mqttDowngradeConversion struct {
	drains []mqttConvertedDrain
}

// mqttConvertedDrain pairs a converted drain with the delivery subscription its STAGING
// recorded. The pointer is the identity the completion reopens against: reopening whatever
// currently occupies the deliver subject would be a write against an object another owner
// installed, and the drain maps cannot answer that question — they key on the durable, not
// on the subscription.
type mqttConvertedDrain struct {
	d *mqttDrain
	// sub is what the staging closed (closeTeardownDeliveryLocked). nil when there was nothing to close —
	// including the case where the subscription was ALREADY closed — and that is not an
	// invitation to reopen whatever is installed instead: the completion requires exact
	// equality, so a nil capture reopens nothing.
	sub *subscription
}

func (conv mqttDowngradeConversion) any() bool {
	return len(conv.drains) > 0
}

// convertDowngradeCandidatesLocked turns this packet's eligible QoS 0 downgrades into
// drains, so the record the caller is about to write names each durable in Drains instead
// of describing a consumer the packet then deletes.
//
// Runs inside updateWithDetailConverting's critical section: the membership is already
// applied, nothing has been saved yet, and the packet's record transaction excludes every
// other local writer. So the downgraded membership and the drain that replaces the consumer
// become durable together or not at all.
//
// THE WITHHELD MARKERS ARE TRANSFERRED AROUND stageDrain, and that is the subtle part.
// stageDrain owns sess.deferred for its durable: it drops every entry (I5 — a withheld
// marker is not drained) and re-installs only those of
// the allocations it withdrew itself. The marker of a delivery withheld at the in-flight CAP,
// which never had an allocation at all, is therefore invisible to it and would be destroyed.
//
// A marker is what lets a freed slot NAK that delivery forward rather than leave it to
// AckWait (DUP is not its concern: since issue #76 it is the entry's transmitted bit). Every
// live marker names an unmapped source, and stageDrain maps nothing, so the re-install can
// never stand beside a started delivery (issue #162). So the durable's LIVE
// marker set is snapshotted before the call and re-installed after it — the live map,
// never a descriptor's history, because history is neither complete (the cap case) nor
// attributable to the converting occurrence (a packet carrying the same filter at 0, then
// >0, then 0 leaves the marker on a REVOKED descriptor), and because a marker already
// CONSUMED is absent from the live map and so cannot be wrongly resurrected.
//
// The re-install is UNCONDITIONAL, whatever stageDrain returned: it has three refusal
// sites and one of them is after the drop. That site has no production producer — a
// callback holds sess.mu from its closed check through trackPublish, so no fresh
// allocation lands after staging — so the unconditionality is a helper contract rather than
// a live route, and its test says so.
//
// sess.mu must be held, and the caller must not have saved since the membership was applied.
func (sess *mqttSession) convertDowngradeCandidatesLocked(c *client, dels []*mqttDeferredDel) mqttDowngradeConversion {
	var conv mqttDowngradeConversion
	for _, dd := range dels {
		if dd == nil || !dd.convert || dd.revoked || dd.converted || dd.cc == nil {
			continue
		}
		// The entry must still be the one this packet staged, and the membership this
		// update just applied must actually be QoS 0. Read with the two-value form: a
		// MISSING key also reads as zero, and a missing key is a removal, not a
		// downgrade. Defensive rather than reachable — a revoked occurrence clears
		// convert — but a wrongful conversion destroys a live subscription's delivery.
		if cur, ok := sess.cons[dd.sid]; !ok || cur != dd.cc {
			continue
		}
		key := dd.sid
		if strings.HasSuffix(key, mqttMultiLevelSidSuffix) {
			key = strings.TrimSuffix(key, mqttMultiLevelSidSuffix) + ".>"
		}
		if qos, ok := sess.subs[key]; !ok || qos != 0 {
			continue
		}

		// A PRESERVATION, not a decision, so the ownership filter the marker readers apply
		// (recordReferencedDurablesLocked) is deliberately not applied: stageDrain drops what is
		// not re-installed, and filtering here would turn a reader into a deleter. The durable
		// is the membership's own consumer, which the just-applied QoS 0 membership still
		// references, so the filter would pass every marker anyway.
		//
		// c.mu inside sess.mu is the order closeSharedDeliveryLocked already uses. The
		// subscription is still installed and still closed; stageDrain reads this
		// packet's PRE-downgrade terms off it, which are the terms the drain owes.
		c.mu.Lock()
		sub := c.subs[dd.cc.DeliverSubject]
		c.mu.Unlock()

		staged, marks := sess.stageDrainKeepingMarksLocked(dd.sid, dd.cc, sub)
		if !staged {
			// Nothing provably started, or a held drain owns this sid. The ordinary
			// destructive teardown stands.
			continue
		}
		d := sess.drains[dd.sid]
		if d == nil {
			continue // unreachable: stageDrain filed it under this sid
		}
		// Where no subscription supplied the delivery terms — the CONNECT restore, whose
		// QoS 0 membership reconciliation skipped, so nothing is installed on the deliver
		// subject — the RECORD supplies the two that are still meaningful.
		//
		// Only these two. Retain As Published and the Subscription Identifier shape the
		// PUBLISH the drain retransmits, and the record's current values for this filter
		// are the best evidence there is. The QoS is deliberately NOT filled: a drain's
		// qos is a subscription fact, an exchange's QoS lives on its own pending entry,
		// and inventing a drain-wide maximum retransmits an exchange at a QoS its grant
		// never allowed. No Local is deliberately NOT filled either: it decides whether a
		// message is forwarded at all, and for a started delivery that decision was taken
		// at its first transmission under a grant this membership may not be.
		if sub == nil {
			key := mqttFilterForSid(dd.sid)
			_, d.rap = sess.rapSubs[key]
			d.subID = sess.subIDs[key]
		}
		// The drain now OWNS the markers, which is what retires them: commitDrains drops
		// them once the staging is settled, and a rollback leaves them standing because
		// the delivery they mark is still owed.
		if d.cancelled == nil {
			d.cancelled = make(map[mqttDeferredKey]string, len(marks))
		}
		for k, v := range marks {
			d.cancelled[k] = v
		}
		dd.converted = true
		// dd.closed is the subscription this packet's staging closed — the identity the
		// completion must reopen against, carried rather than re-derived.
		conv.drains = append(conv.drains, mqttConvertedDrain{d: d, sub: dd.closed})
		mqttTestSubPauseHook("converted:" + dd.sid)
	}
	return conv
}

// finishDowngradeDrains is everything a CONFIRMED save owes this packet's conversions, and
// it is one operation because the confirmation arrives two ways: inline, or later from the
// resolver proving an ambiguous write durable. Registered with retainOnLanded in the second
// case, which is why every record write it could make takes the CALLER's token.
//
// No lock held on entry.
func (sess *mqttSession) finishDowngradeDrains(c *client, conv mqttDowngradeConversion) {
	if len(conv.drains) == 0 {
		return
	}
	defer sess.wakeFastHeldDrains() // a drain whose last fast owner left while staged
	sess.mu.Lock()
	// Whole-session by construction, and that is sound HERE as a precondition rather than
	// as an assumption: the session is serialized by its locked-map entry and every other
	// stager commits or rolls back inside its own packet, so this packet's drains are the
	// only staged ones outstanding.
	sess.commitDrains()
	// Delivery was closed at staging so nothing would allocate behind the snapshot. A
	// committed drain must deliver again — the QoS 1/2 callback tests sub.mqtt.closed
	// BEFORE it looks for a drain, so a drain whose subscription stays closed can never
	// retransmit and its exchanges are stranded for the connection.
	//
	// Validated, in the same critical section as the check: only the object this
	// conversion staged, only while it is still filed in both maps, and never a retired
	// one — retirement has delete-requested the durable, so there is nothing to reopen and
	// nothing that reclaims it later.
	for _, cd := range conv.drains {
		d := cd.d
		if d == nil || d.cc == nil || d.retired {
			continue
		}
		sid, ok := sess.drainSidForDurable(d.cc.Durable)
		if !ok || sess.drains[sid] != d || sess.drainByDur[d.cc.Durable] != d {
			continue
		}
		c.mu.Lock()
		sub := c.subs[d.cc.DeliverSubject]
		c.mu.Unlock()
		if sub == nil {
			// Nothing installed on the deliver subject, from either of two normal
			// causes, and neither is an anomaly.
			//
			// The client is DETACHED: an ambiguous write can stay unresolved while its
			// connection closes, and the resident pass then resolves it and runs this
			// continuation against a client whose subs are gone. Nothing may touch a
			// detached object.
			//
			// Or this is the CONNECT RESTORE's conversion, where the client is attached
			// but no delivery subscription exists yet: resume reconciliation skips a QoS 0
			// membership, so it installed none, and the staging therefore closed none.
			//
			// Both take their source interest from the ordinary resume instead —
			// restoreDrains installs it after the accept transaction is released.
			continue
		}
		if sub != cd.sub {
			// Not the object this packet's staging closed. EXACT equality, with no
			// exemption for a nil capture: closeSharedDeliveryLocked returns nil for a
			// subscription that was ALREADY closed as well as for an absent one, so a nil
			// capture is not evidence that this packet owns whatever is installed now —
			// it is evidence that this packet closed nothing. Reopening on it would open
			// an object this packet never closed and does not own; the only installers
			// here are the reclaim and the resume phase, neither of which runs between
			// this conversion and its confirmation, so this is loud rather than silent.
			c.Warnf("MQTT: not reopening delivery for drained consumer %q of client %q: the "+
				"delivery subscription on %q was replaced since the downgrade staged it",
				d.cc.Durable, sess.id, d.cc.DeliverSubject)
			continue
		}
		if sub.mqtt == nil {
			continue
		}
		sess.subsMu.Lock()
		sub.mqtt.closed = false
		sess.subsMu.Unlock()
	}
	sess.mu.Unlock()
}

// unconvertDowngradeDrainsLocked puts this packet's converted consumers back, and it must
// run BEFORE rollbackSubscribePacket enumerates.
//
// That ordering is the whole point. The rollback discovers the consumers this packet
// CREATED by walking sess.cons and skipping the sids its pre-packet snapshot holds. A
// consumer created by an earlier occurrence and converted by a later one has left that map,
// so it would be classified as nothing at all: not restored, not torn down, and its durable
// left named nowhere once the rolled-back record is written. Putting it back first is what
// lets the existing classification see it — as pre-packet, as packet-created, or as an
// adopted drain — and act correctly for each.
//
// REACHABLE for a consumer that stood before the packet and holds a started delivery
// (TestMQTTQoS0DowngradeRollbackKeepsTheConsumerLive). One the packet itself created holds none:
// its offers are withheld until the packet commits
// (TestMQTTQoS0DowngradeRollbackReleasesAPacketCreatedDurable).
//
// Scoped to THIS conversion's drains rather than every staged one: on this path they are
// the same set, and naming them makes the disposition provable per drain instead of resting
// on "nothing else staged concurrently".
//
// sess.mu must be held.
func (sess *mqttSession) unconvertDowngradeDrainsLocked(conv mqttDowngradeConversion) {
	for _, cd := range conv.drains {
		d := cd.d
		if d == nil || d.cc == nil {
			continue
		}
		sid, ok := sess.drainSidForDurable(d.cc.Durable)
		if !ok || sess.drains[sid] != d {
			continue
		}
		sess.dropDrainLocked(d)
		if sess.cons == nil {
			sess.cons = make(map[string]*ConsumerConfig)
		}
		sess.cons[sid] = d.cc
	}
}

// releaseDowngradedConsumersLocked takes the DESTROYED downgrades out of sess.cons, so the
// record about to be written does not name a durable this packet is about to delete.
// Reports whether it released anything.
//
// Runs at the same boundary as the conversion and for the same reason. A downgrade's
// membership becomes QoS 0 only in this critical section, and the consumer reference is the
// other half of that one fact: a record carrying the membership while still naming the
// consumer describes a state the packet has already decided against, and three recovery
// surfaces read it as live — CONNECT restore hands it to processJSConsumer's
// existing-consumer arm, fork repair's per-sid table reads it as a live consumer, and
// clear()'s teardown marker offers its durable to whichever broker adopts the teardown.
//
// It is a SEPARATE pass rather than an arm of the conversion, because the conversion
// deliberately skips a descriptor whose stream forbids draining (dd.convert false) and that
// is exactly the population that must be released here.
//
// WHAT IT DOES NOT TOUCH, and each exclusion is the whole point:
//
//   - A CONVERTED descriptor. Its durable is a drain now, named in the record's Drains, and
//     stageDrain already removed the cons entry.
//   - A REVOKED one. A later occurrence re-established QoS > 0, so the record ends naming
//     this durable and the client is being served by it.
//   - An entry that is no longer IDENTICALLY dd.cc. Defensive, as in the conversion: the
//     staging that would replace it needs the same identity, so no production producer is
//     demonstrated — but evicting a consumer another occurrence installed would destroy a
//     live subscription's delivery.
//   - A membership that is ABSENT rather than zero. A missing key is a removal, which is
//     UNSUBSCRIBE's path and already omits the consumer by the builder's own presence test.
//     Read with the two-value form so the two facts stay distinguishable.
//
// The IN-MEMORY entry is what leaves; nothing else moves. dd.cc still carries the config the
// teardown needs, so there is no second home for it, and the durable stays referenced by
// this session's own sess.cons only until this boundary — after it, until the teardown
// deletes the durable, an orphan sweep on ANY broker may delete it instead. That is
// deliberate and bounded: every descriptor reaching this pass is one whose teardown is
// already owed, so a sweep performs the packet's own decision early. The same release
// against a drained or adopted durable would be a loss, which is why those are excluded
// above and why Drains is in the record.
//
// sess.mu must be held, the membership must already be applied, and the caller must not
// have saved since.
func (sess *mqttSession) releaseDowngradedConsumersLocked(dels []*mqttDeferredDel) bool {
	var released bool
	for _, dd := range dels {
		if dd == nil || dd.revoked || dd.converted || dd.consReleased || dd.cc == nil {
			continue
		}
		if cur, ok := sess.cons[dd.sid]; !ok || cur != dd.cc {
			continue
		}
		if qos, ok := sess.subs[mqttFilterForSid(dd.sid)]; !ok || qos != 0 {
			continue
		}
		delete(sess.cons, dd.sid)
		dd.consReleased = true
		released = true
	}
	return released
}

// restoreDowngradedConsumersLocked is releaseDowngradedConsumersLocked's inverse, run on a
// DEFINITE save failure before rollbackSubscribePacket enumerates.
//
// The rollback restores sess.cons wholesale from the pre-packet snapshot, which returns
// every entry that predates the packet for free. What it cannot recover is a consumer THIS
// PACKET CREATED and then downgraded: the rollback discovers those by walking sess.cons, so
// one this boundary released would be named nowhere in the rolled-back record and released
// by nobody. Same trap, and same fix, as unconvertDowngradeDrainsLocked above.
//
// It re-inserts only where the sid is ABSENT. Recording that we removed an entry does not
// prove nothing has been installed there since, and overwriting a config another path
// installed would repoint delivery at a durable this packet is about to delete. Where it
// therefore skips, the released durable is left named by nothing and is the orphan sweep's
// — the same disposition the release itself accepts, and the right one, because whatever
// occupies that sid now is what the session is actually serving.
//
// sess.mu must be held.
func (sess *mqttSession) restoreDowngradedConsumersLocked(dels []*mqttDeferredDel) {
	for _, dd := range dels {
		if dd == nil || !dd.consReleased || dd.cc == nil {
			continue
		}
		dd.consReleased = false
		if _, ok := sess.cons[dd.sid]; ok {
			continue
		}
		if sess.cons == nil {
			sess.cons = make(map[string]*ConsumerConfig)
		}
		sess.cons[dd.sid] = dd.cc
	}
}

// mqttReleasedDowngradeDurables names the durables a released downgrade still owes a
// MaxAckPending refund for, snapshotted while the descriptors are still the packet's.
//
// `consReleased` alone is the predicate, and it is exclusive with the other outcomes by
// construction: the release skips a converted, revoked or replaced descriptor, so a set
// bit means this packet took that consumer out of `sess.cons` and owns what follows.
func mqttReleasedDowngradeDurables(dels []*mqttDeferredDel) []string {
	var durs []string
	for _, dd := range dels {
		if dd == nil || !dd.consReleased || dd.cc == nil {
			continue
		}
		durs = append(durs, dd.cc.Durable)
	}
	return durs
}

// refundReleasedDowngrades gives back what those durables were charged, and does NOTHING
// else — no `sess.cons` entry returns and no durable is deleted.
//
// It exists for the AMBIGUOUS landed save, the one arm where the teardown that would have
// refunded never runs: the packet returns before its deferred-delete loop, and the orphan
// sweep that eventually reaps the durable deletes through `as.jsa.deleteConsumer`, which
// has no session to refund. Left alone, a resident session keeps the charge for the rest of
// its life and a later subscription can be refused by the aggregate MaxAckPending ceiling —
// a documented residual until a holistic round weighed it as lost availability rather than
// lost tidiness.
//
// **Refund only, deliberately.** Restoring the `cons` entry here is the design this item
// refuted: it re-persists `Cons` under the QoS 0 membership through the builder's unchanged
// presence predicate, which is the defect. And the DELETE is not moved here either — that
// needs a JetStream call and a classified result under the resolver's fence, for a route
// whose sweep convergence is an accepted residual, while this refund is memory-only and
// idempotent (`refundConsumerChargeLocked` deletes the entry it consumes).
//
// The charge is honest to give back: the delivery subscription stayed CLOSED on this arm, so
// the orphaned durable holds no in-flight budget the client can use.
//
// sess.mu must NOT be held: the resolver runs its continuations with the mutex released.
func (sess *mqttSession) refundReleasedDowngrades(durs []string) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	for _, dur := range durs {
		sess.refundConsumerChargeLocked(dur)
	}
}
