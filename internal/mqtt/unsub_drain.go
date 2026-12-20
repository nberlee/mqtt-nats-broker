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
// The invariants that make it safe, in the order they matter:
//
//	I1  persist-before-ack. A JetStream delivery of a claimed sequence is acked
//	    only after a CONFIRMED save in which the drain no longer claims it. One
//	    helper owns every such ack; there is no bare sendAck on a claimed sequence.
//	I2  the commit points. QoS 1 has one phase. For QoS 2 the durable PUBREL INTENT
//	    commits the exit from the PUBLISH phase (past it the payload is never
//	    resent), and only a CONFIRMED PUBREL — stored AND in delivery — authorizes
//	    removing and acking the source claim.
//	I3  an entry exists in the record iff its durable must survive; the durable is
//	    deleted only after the save that removed the entry.
//	I5  only a delivery that was actually TRANSMITTED is drained: enrolment comes from
//	    the started set (cpending). Withheld-attempt markers are dropped, not drained;
//	    a marker records that an attempt was withheld, not the exchange's history.
//	I7  single ownership. From the moment a drain is staged its ConsumerConfig lives
//	    exclusively in sess.drains and its cons[sid] entry is gone, so nothing can
//	    reach a drained consumer through cons — which would otherwise create a
//	    second durable on the same filter and double-deliver every new message.
//
// Scope: PLAIN consumers only. A started shared-subscription QoS 2 delivery is
// already session-affine (qos2_shared_affine.go), and shared QoS 1 redistribution
// to another member is permitted and stays documented.

package mqtt

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// drainPhase is where one drained sequence sits in its exchange. It is
// deliberately three-valued rather than a "do not resend" boolean: a boolean would
// conflate "a PUBREL exists" with "the store outcome is unknown", and the second
// must not authorize finalizing. Finalize-and-ack on an unlanded store would
// delete the drain and leave the client waiting for a PUBREL that does not exist —
// losing the message.
type drainPhase uint8

const (
	// drainPublish: the payload may be (re)delivered.
	drainPublish drainPhase = iota
	// drainPubRelUncertain: past PUBREC, but whether the PUBREL record exists is
	// unknown. The payload is never resent (the durable intent forbids it) and the
	// source is never finalized or acked. This is a WITHIN-CONNECTION state only:
	// it covers the interval between the intent write and the store outcome, and is
	// never a resume-time verdict, because the persisted intent always resolves the
	// question positively.
	drainPubRelUncertain
	// drainPubRelConfirmed: the PUBREL is proven to exist, because it was
	// DELIVERED (or found present at its sequence). Only this authorizes finalizing
	// and acking the source claim.
	drainPubRelConfirmed
)

func (p drainPhase) String() string {
	switch p {
	case drainPubRelUncertain:
		return "pubrel-uncertain"
	case drainPubRelConfirmed:
		return "pubrel-confirmed"
	default:
		return "publish"
	}
}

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
	// Started is one entry per stream sequence whose onward delivery had begun.
	Started []mqttPersistedDrainSeq `json:"started,omitempty"`
}

// mqttPersistedDrainSeq is one started delivery.
//
// PubRel/PI are the QoS 2 second phase's INTENT, and they are the linearization
// point of the whole thing: written BEFORE the PUBREL is stored, so recovery is
// positive rather than a guess. Either the record owes a PUBREL — recreate it,
// under the original identifier — or it does not, and the payload may be
// redelivered.
//
// Attempt exists because deduplication cannot be trusted as a completion signal: a
// dedupe entry outlives its message, so recreating under the same id can be
// accepted as a duplicate that stores nothing. A recreate that has VERIFIED its
// record absent bumps Attempt and retries under a fresh identity. It must never
// wrap — an overflow fails closed rather than reusing an old identity.
type mqttPersistedDrainSeq struct {
	Seq     uint64 `json:"seq"`
	PubRel  bool   `json:"pubrel,omitempty"`
	PI      uint16 `json:"pi,omitempty"`
	Attempt uint64 `json:"attempt,omitempty"`
	// No register sequence is persisted. The drain's register is the one PI names: the
	// release addresses it by that subject and removes only an identity-matched occupant
	// (finalizeDrainDelivery), so an absolute in-flight record sequence here would decide
	// nothing and would name an unrelated register once that stream is recreated.

	// OwnerNonce is the EXCHANGE identity this drained delivery owns, persisted with the
	// intent and BEFORE the PUBREL is stored.
	//
	// Not redundant with the record's own header: recovery may find the record MISSING and
	// have to recreate it, and minting a replacement nonce there would create a DIFFERENT
	// exchange — one the durable owner slot does not name, so the recreated record could
	// never act. The intent is therefore where the identity has to live, because the intent
	// is what proves the exchange is past PUBREC in the first place.
	//
	// MANDATORY wherever PubRel is set. A marker-less intent cannot have been written by
	// this broker, so it is an unsupported persisted shape and REFUSES THE WHOLE SESSION
	// RECORD, read-only, on issue #61's precedent — never per entry, because this field is
	// nested in the authoritative $MQTT_sess record and accepting it per entry would force
	// a later save to reserialize an unsupported shape, normalize it (migration), or refuse
	// the save.
	//
	// owesPubRel() deliberately does NOT test it. A missing nonce must never read as "no
	// PUBREL owed": that would redeliver the payload of an exchange already past PUBREC,
	// which is strictly worse than the refusal.
	OwnerNonce string `json:"owner,omitempty"`
	// Fast is recognized only to be REFUSED: a drain record never names a QoS 1 fast-path delivery
	// (the checkpoint owns it, qos1_drain_view.go). A record carrying it was written by a
	// prototype of this format and is refused at decode (mqttPersistedSession.UnmarshalJSON).
	Fast bool `json:"fast,omitempty"`

	// Rel is the POSITIVE record that this drained delivery has RELEASE WORK OUTSTANDING
	// against one exact exchange (L4, issue #100).
	//
	// Its absence means no release is pending. It NEVER means a release already happened,
	// and that asymmetry is the whole reason it exists. The finalizer used to release the
	// register and only then open its record transaction, so a discriminated return value
	// died on a crash; and REVERSING the two does not fix it, because a persisted claim
	// REMOVAL is an OMISSION — startedSeqs skips every unclaimed sequence, so the
	// identifier and exchange metadata vanish with the entry and recovery is back to
	// inferring authority from an absence, which is the first of three refuted proofs.
	//
	// A positive, identity-bound record has none of that shape: after a crash recovery
	// finds "release pending for (subject, nonce, acq)" and can act on it, or find its
	// target authoritatively absent and settle exactly that request without concluding
	// anything about whatever occupies the identifier now.
	//
	// It is a REQUEST, not evidence. It does not prove completion and it confers no
	// release authority: mqttSlotReleaseAuthority must still authorize the disposition.
	Rel *mqttPersistedDrainRelease `json:"rel,omitempty"`
}

// mqttPersistedDrainRelease names the ONE exchange a drained delivery's outstanding
// release targets, by its full transmission identity (C-I).
//
// Every member is MANDATORY where the struct is present. A Rel missing one names no
// exchange, so it is an unsupported persisted shape and REFUSES THE WHOLE SESSION
// RECORD, read-only, on issue #61's precedent and exactly as OwnerNonce does — never per
// entry, because accepting it per entry would force a later save to reserialize an
// unsupported shape, normalize it (migration), or refuse the save.
type mqttPersistedDrainRelease struct {
	// Subject is the slot's own subject, which is the identity (issue #38). It carries the
	// incarnation, so a Rel can never be applied across a generation discard.
	Subject string `json:"subject"`
	// Nonce is the ALLOCATION this release targets.
	Nonce string `json:"nonce"`
	// Acq is the TRANSMISSION within that allocation. A moved Acq means the target is
	// superseded and the request is RETIRED — never retargeted at the newer counter,
	// which is precisely the discharge C-I refuses.
	Acq uint64 `json:"acq"`
	// Attempt counts the attempts made against this target, for operator visibility. It
	// authorizes nothing and bounds nothing: the work is retried until it is settled.
	Attempt uint64 `json:"attempt,omitempty"`
}

// UnmarshalJSON refuses an INCOMPLETE request before the typed decode can lose the
// difference between "absent" and "zero" (holistic review round 5, finding 4).
//
// Every member is mandatory, and the struct's own comment says an incomplete one refuses the
// whole session record. Plain decoding cannot deliver that: a Rel omitting `acq` — or carrying
// an explicit null or 0 — arrives as a well-formed request naming transmission ZERO, which
// `valid` then accepts — and zero is a REAL counter (a register never re-acquired carries it),
// so nothing downstream can tell the fabricated identity from a genuine one. The next save
// would also normalize the missing field, which is migration.
//
// Refusing here propagates through mqttDecodeSessionRecord, whose decode failure is the
// record-level refusal issue #61's precedent requires.
func (r *mqttPersistedDrainRelease) UnmarshalJSON(b []byte) error {
	var aux struct {
		Subject *string `json:"subject"`
		Nonce   *string `json:"nonce"`
		Acq     *uint64 `json:"acq"`
		Attempt uint64  `json:"attempt,omitempty"`
	}
	if err := json.Unmarshal(b, &aux); err != nil {
		return err
	}
	switch {
	case aux.Subject == nil || *aux.Subject == _EMPTY_:
		return fmt.Errorf("drain release request names no subject")
	case aux.Nonce == nil || !mqttValidInflightNonce(*aux.Nonce):
		return fmt.Errorf("drain release request names no allocation")
	case aux.Acq == nil:
		return fmt.Errorf("drain release request names no transmission counter")
	}
	r.Subject, r.Nonce, r.Acq, r.Attempt = *aux.Subject, *aux.Nonce, *aux.Acq, aux.Attempt
	return nil
}

// valid reports whether a persisted Rel names an exchange at all.
//
// It does NOT test the counter's value: zero is the counter of a register that has never been
// re-acquired, which is an ordinary transmission identity. What zero may not mean is "the
// field was absent", and that distinction is enforced at decode time — where the information
// still exists — rather than here.
func (r *mqttPersistedDrainRelease) valid() bool {
	return r != nil && r.Subject != _EMPTY_ && mqttValidInflightNonce(r.Nonce)
}

// drainSeq is the in-memory state of one drained sequence.
//
// claimed mirrors the persisted Started list EXACTLY, and it plus the intent are
// the only fields the record reflects. A failed save leaves them unchanged, so the
// next redelivery simply retries; nothing "moves between maps". The phase is not
// persisted — the intent is — so recovery derives it from one durable authority
// rather than two.
type drainSeq struct {
	claimed bool
	// unclaimUnconfirmed means claimed was cleared by a write whose outcome is
	// UNKNOWN. It is not a third value of claimed: the record may or may not still
	// hold this sequence, so the removal must not authorize anything IRREVERSIBLE —
	// no JetStream ack, no PUBREL forwarded. Those are exactly the actions that
	// cannot be taken back if the write turns out never to have landed, which is why
	// in-memory "not claimed" is not by itself evidence of durable removal (I1).
	// Cleared by the resolution: proving the write durable discharges the ack, and a
	// definite failure restores the claim inside the writer's own transaction.
	unclaimUnconfirmed bool
	phase              drainPhase
	// intent is the persisted fact that this exchange is past PUBREC and owes a
	// PUBREL under pi. It is tracked separately from pi because pi is also set for
	// a delivery still in the PUBLISH phase — a sequence carrying an identifier is
	// NOT the same as one owing a PUBREL, and conflating them would make recovery
	// recreate a PUBREL for an exchange the client never PUBREC'd.
	intent bool
	// pi is the packet identifier this delivery is using.
	pi uint16
	// disposing marks a claimed delivery whose proven-unsent entry was discarded (Message Expiry, a
	// Maximum Packet Size refusal) with its register handed to this drain's finalizer
	// (dropProvenUnsentEntryFor). In memory only: set in the section that excludes the identifier
	// and untracks the entry, cleared when the claim's removal lands. While it stands the drain
	// holds its sid (drainSidHoldLocked), so no adoption takes the claim from the finalizer before
	// its release request exists; after a restart the preserved register restores the mapping.
	disposing bool
	// rel is the in-memory half of the persisted release request (L4). Non-nil means
	// this entry has release work outstanding against the exchange it names, and that
	// obligation OUTLIVES the entry's claim: it survives source pruning, it overrides a
	// save's removal discount, it is serialized whether or not the entry is still
	// claimed, and it withholds the dependent acknowledgement until it is settled.
	rel *mqttPersistedDrainRelease
	// attempt is the PUBREL store-attempt generation (see mqttPersistedDrainSeq).
	attempt uint64
	// ack is the latest JetStream ack subject seen for this sequence, so a
	// finalize can ack the delivery that is actually outstanding.
	ack string
	// finalizeRetry means a withheld completion already has a retry chain running, so a
	// second withheld attempt does not start a second one. In memory only: the obligation
	// itself is the persisted claim, and a restart re-derives it from that.
	finalizeRetry bool
	// regAmbiguous means recovery found MORE THAN ONE register naming this one drained
	// delivery, on different packet identifiers. A stream sequence orders the writes and
	// not the sends, so which one the client holds is unknowable: NONE may be released and
	// this delivery may not finalize.
	//
	// CONVERGENCE. The flag is an OBSERVATION, not a latch: it is not persisted, and every
	// complete recovery scan recomputes it from scratch over all claimed entries — clearing
	// it first, so a pair that has since vanished entirely does not leave it standing.
	// Review caught that too: an earlier revision only cleared it for groups the scan still
	// found, so two duplicates disappearing left the drain unfinalizable forever.
	//
	// Convergence is therefore at the NEXT RESUME rather than mid-connection, which is the
	// same contract `piSpaceIncomplete` carries for the same underlying state — that flag
	// is likewise "cleared by the next resume that completes its scans and finds nothing
	// unaccountable". A session that never resumes stays degraded, and it was already
	// degraded: recovery logs that all such registers are reserved, none released, and new
	// outbound QoS 1/2 allocation withheld for the session. What this change stops is the
	// drain FINALIZING over that state, not the state itself.
	//
	// It is a positive flag rather than the absence of some remembered register because
	// issue #38's review found the two being conflated: the release used to run only when a
	// remembered register sequence was nonzero, recovery zeroed it for exactly this
	// ambiguous case, and the finalize then removed the claim and acknowledged the source
	// while both registers survived behind a consumer about to be deleted. An absence may
	// never authorize progress.
	regAmbiguous bool
	// ownerUnusable means this sequence's PERSISTED INTENT carries no usable exchange
	// identity, so nothing may be finalized on it.
	//
	// Separate from regAmbiguous, and a review is the reason. I first reused that flag, but
	// applyDrainRegisterStateLocked deliberately RECOMPUTES it from scratch on every
	// complete scan — that is what lets a duplicate-register pair converge once the pair
	// vanishes — so the marker was cleared on the next resume and the quarantine evaporated.
	// This one is derived from the record's own bytes, not from a scan, so nothing
	// recomputes it away.
	ownerUnusable bool
	// ownerNonce is the exchange identity (see mqttPersistedDrainSeq.OwnerNonce). Set with
	// the intent, and what a recreate must write so the record names the same exchange the
	// owner slot does.
	ownerNonce string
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
	// withdrawn is every CONFIRMED, never-transmitted entry this staging withdrew from the
	// durable (N-7.7): its register and unsent marker are deleted as never transmitted
	// once the packet's save is confirmed (commitDrains hands them to the caller), and
	// its void verdict is recorded now so a crash in between still tells the next
	// resume the delivery never went out. A rollback un-voids them; the entries themselves
	// are re-allocated by the source's next offer, whose store replaces the standing pair.
	withdrawn []mqttVoidedReg

	// removalMarked says an owned retirement transition has decided this exact object's
	// reference is to be omitted, and it is the ONLY thing that authorizes the record
	// builder to leave a drain out.
	//
	// Emptiness alone must not: I3's rule — the save that clears the last claim is the save
	// that removes the entry, so the durable is unreferenced BEFORE it is deleted — is a
	// property of the retirement TRANSITION, not of the claim count, and reading the count
	// instead let any writer un-name a durable whose obligations were not yet known.
	// Marking is also gated on retirement ELIGIBILITY, not just on the known claim set
	// emptying: an unresolved reservation may still belong to this durable, and once a save
	// has omitted the entry a sibling sweep can delete it, which no local postponement
	// prevents.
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

	// seqs is the ONE map of per-sequence state. There is deliberately no second
	// "finalizing" map to fall out of sync with it.
	seqs map[uint64]*drainSeq
}

// startedSeqs renders the drain's claimed sequences in persisted form.
//
// sess.mu must be held.
func (d *mqttDrain) startedSeqs() []mqttPersistedDrainSeq {
	if len(d.seqs) == 0 {
		return nil
	}
	out := make([]mqttPersistedDrainSeq, 0, len(d.seqs))
	for seq, st := range d.seqs {
		// AN OUTSTANDING RELEASE IS SERIALIZED EVEN WHEN THE CLAIM IS ALREADY GONE, and
		// this clause is L4's whole answer to the omission problem. Skipping unclaimed
		// entries is what made a persisted claim removal erase the identifier and the
		// exchange metadata with it; a positive release request must survive its own
		// entry's unclaiming or the crash window simply moves one level down.
		if !st.claimed && !st.rel.valid() {
			continue
		}
		out = append(out, mqttPersistedDrainSeq{
			Seq: seq, PubRel: st.intent, PI: st.pi, Attempt: st.attempt,
			OwnerNonce: st.ownerNonce, Rel: st.rel,
		})
	}
	if len(out) == 0 {
		return nil
	}
	return out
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
		Started: d.startedSeqs(),
	}
}

// mqttDrainFromPersisted rebuilds a drain from the session record. Restored drains
// start uncharged (matching restored consumers, so no refund returns anything and
// an adoption cannot double-charge) and every phase starts at drainPublish —
// recovery reconstructs the real phase from the persisted intent plus the stored
// PUBREL records, BEFORE any source interest exists.
// An intent with no usable exchange identity is RESTORED, and marked non-finalizable
// rather than refused, and the reason is worth stating because I got it wrong first.
//
// Such a record cannot have been written by this broker — recordPubRelIntent validates the
// identity before it saves, and jsa.storeInflightCAS validates every register write — so it
// only exists if something else produced it. The documented answer for an unsupported
// persisted shape is a read-only refusal of the WHOLE session record (issue #61's shape), and I
// implemented it here by returning nil.
//
// A review caught that this does not refuse anything: restoreDrainsFromRecord passes the nil
// to restoreDrainLocked, whose nil guard merely SKIPS the drain. The session was then accepted
// WITHOUT its past-PUBREC drain, and a later save could erase the drain metadata while its
// consumer and its pending exchange were stranded — strictly worse than restoring it.
//
// A real refusal needs an error propagated through normal restore, expiry, teardown and
// fork-repair. That plumbing is not built, so the honest behaviour is: restore the drain, mark
// the sequence NON-FINALIZABLE so nothing acts on evidence it cannot attribute, and say in
// docs/CONFORMANCE.md that the whole-record refusal is unbuilt rather than claiming it.
func mqttDrainFromPersisted(pd *mqttPersistedDrain) *mqttDrain {
	if pd == nil || pd.Cons == nil {
		return nil
	}
	d := &mqttDrain{
		cc:      pd.Cons,
		subject: pd.Subject,
		qos:     pd.QoS,
		noLocal: pd.NoLocal,
		rap:     pd.RAP,
		subID:   pd.SubID,
		seqs:    make(map[uint64]*drainSeq, len(pd.Started)),
	}
	for _, s := range pd.Started {
		if s.Seq == 0 {
			continue
		}
		// The INTENT is what says this exchange is past PUBREC — never the mere
		// presence of a packet identifier, which a PUBLISH-phase delivery also has.
		//
		// `PubRel` ALONE is that fact, and folding the identifier into it was a defect a
		// review round found. The predicate used to be `PubRel && PI != 0`, so a record
		// explicitly saying "past PUBREC" with a zero identifier read as NOT past PUBREC:
		// neither quarantined nor visible to PUBREL recovery, restored as an ordinary
		// claimed source, and therefore eligible to have its payload redelivered — a
		// duplicate of an exchange the client has already answered. An unsupported shape
		// must never be interpreted as the SAFE-looking one.
		ds := &drainSeq{
			claimed: true, intent: s.owesPubRel(), pi: s.PI, attempt: s.Attempt,
			ownerNonce: s.OwnerNonce,
		}
		if s.Rel != nil {
			// A Rel PRESENT BUT INCOMPLETE names no exchange, so it is an unsupported
			// persisted shape. It is quarantined exactly as an unattributable intent is
			// — never dropped, because dropping it would erase a release obligation and
			// leave the absence this whole mechanism exists to stop being reasoned from.
			if !s.Rel.valid() {
				ds.ownerUnusable = true
				ds.regAmbiguous = true
			} else {
				// REHYDRATED, and the target is carried forward EXACTLY: the retry may
				// refresh its observations but never recapture the identity.
				rel := *s.Rel
				ds.rel = &rel
			}
		}
		if ds.intent && (s.PI == 0 || !s.ownerNonceUsable()) {
			ds.ownerUnusable = true
			// Past PUBREC with nothing that can attribute it — no identifier, or no
			// exchange identity: nothing may finalize on it. The same flag the
			// duplicate-register case uses, and for the same reason — which one the client
			// holds is unknowable, so NONE may be released and this delivery may not
			// finalize. Convergence is at the next resume once an operator has removed the
			// record.
			ds.regAmbiguous = true
		}
		d.seqs[s.Seq] = ds
	}
	return d
}

// owesPubRel reports whether the record says this sequence's exchange is past
// PUBREC, so its payload must never be resent and its PUBREL must be recreated if
// missing. Derived from the PERSISTED intent, never from the absence of evidence.
//
// `PubRel` is the whole predicate. It deliberately does NOT test the identifier or the
// owner nonce: those say whether the intent can be ACTED ON, which is a different question
// from whether the exchange is past PUBREC, and answering the second with the first is how
// an unsupported record came to be read as an ordinary pre-PUBREC delivery. The callers
// quarantine what they cannot attribute; none of them may un-know the phase.
func (s mqttPersistedDrainSeq) owesPubRel() bool { return s.PubRel }

// ownerNonceUsable reports whether this intent carries the exchange identity a recreate
// needs. DELIBERATELY separate from owesPubRel: a missing identity must never read as "no
// PUBREL owed", because that would redeliver the payload of an exchange already past
// PUBREC. It is asked where the intent is RESTORED, so an unsupported one is refused
// rather than turned into a drain nothing can ever complete.
func (s mqttPersistedDrainSeq) ownerNonceUsable() bool {
	return mqttValidInflightNonce(s.OwnerNonce)
}

// ---------------------------------------------------------------------------
// State transitions
// ---------------------------------------------------------------------------

// claimedExchangeQoSKnownLocked reports whether a drained sequence's own exchange QoS is
// recoverable from this session's live state.
//
// The authority is the pending entry's qos, which recovery seeds from the in-flight
// register — never the subscription's maximum, which describes a first transmission and
// says nothing about an exchange already started.
//
// IDENTITY-MATCHED, exactly as drainOwesPubRelLocked matches: a packet identifier is
// reused by later exchanges, so an entry naming a different durable or a different
// sequence is a different exchange and answers a question that was not asked. A zero qos
// is "no evidence" and reads as unknown, which is the same meaning the send section gives
// it.
//
// sess.mu must be held.
func (sess *mqttSession) claimedExchangeQoSKnownLocked(jsDur string, sseq uint64) bool {
	pi, ok := sess.cpending.lookup(jsDur, sseq)
	if !ok || pi == 0 {
		return false
	}
	ack := sess.pendingPublish[pi]
	return ack != nil && ack.qos != 0 && ack.jsDur == jsDur && ack.sseq == sseq
}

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

// stageDrain converts a consumer whose membership this packet is removing — an
// UNSUBSCRIBE, or a re-SUBSCRIBE that downgrades the filter to QoS 0 — into a drain, when
// and only when it still holds started deliveries.
//
// It moves cons[sid] into drains[sid] (I7), registers drainByDur so the delivery
// callback can find it, and drops this durable's withheld-attempt markers, which are
// not drained (I5). It does NOT mark the
// subscription closed, does NOT purge pendingPublish/cpending, and does NOT delete
// the durable — that is the whole point.
//
// Returns false when there is nothing started, in which case the caller performs
// today's immediate teardown.
//
// sess.mu must be held.
// mqttDrainClaimDisposition is what becomes of one of a durable's pending deliveries when
// its membership goes away. It answers a single protocol question — is this delivery still
// owed to the client under [MQTT-3.10.4-3]? — and it is shared by every operation that has
// to answer it: UNSUBSCRIBE staging, the recovery claim floor, and a SUBSCRIBE rollback
// reactivating a drain.
//
// It is a CLASSIFICATION, not an authority decision, and the difference is deliberate:
// recovery only reads it, because it is reconstructing obligations, while staging and
// rollback must also perform the cancel and withdraw SIDE EFFECTS, because they change live
// delivery ownership.
type mqttDrainClaimDisposition uint8

const (
	// drainClaimEnrol: transmitted, or POSSIBLY attempted — the marker is gone, or its
	// intent delete was ambiguous. The client may hold the identifier, so the delivery is
	// owed and the drain claims it.
	drainClaimEnrol mqttDrainClaimDisposition = iota
	// drainClaimCancel: allocated with its register store still in flight, so THIS
	// allocation was not transmitted (R1). Cancelled rather than skipped — the callback
	// waiting in the admission would otherwise confirm and transmit after this operation
	// committed, leaving the client holding an exchange nothing on this side remembers.
	// What the cancellation says nothing about is an INHERITED occupant: a register-only
	// replacement that lands for this allocation continues an exchange that may already be
	// on the wire, and confirmInflightRegister preserves it rather than destroying it
	// (issue #90 WP3 edit 5, staged: its drain re-enrolment waits on W5c).
	drainClaimCancel
	// drainClaimWithdraw: confirmed and PROVABLY never transmitted — the unsent marker is
	// still there and no intent is unresolved — so [MQTT-3.10.4-3] does not cover it.
	drainClaimWithdraw
)

// drainClaimDispositionLocked classifies ONE eligible, non-nil PUBLISH entry.
//
// Eligibility is the CALLER's, not this function's, and that split is load-bearing: no
// single *mqttPending can carry the phase, because a recovered PUBREL reserves its SOURCE
// under the same cpending map while pendingPublish[pi] is nil for it, and a recovered PUBREL
// entry may carry a nonzero QoS. A caller that has not established eligibility must not ask.
// See drainClaimEligibleLocked.
//
// sess.mu must be held.
func (sess *mqttSession) drainClaimDispositionLocked(ack *mqttPending) mqttDrainClaimDisposition {
	if ack.regPending {
		return drainClaimCancel
	}
	if sess.provenUnsentReleasableLocked(ack) {
		return drainClaimWithdraw
	}
	return drainClaimEnrol
}

// drainClaimEligibleLocked reports whether a (durable, sequence) mapping in cpending is an
// eligible PUBLISH entry for the classification above, and returns that entry.
//
// cpending carries PUBREL source reservations too — untrackPubRel deletes from the same map
// — so a mapping whose identifier is a live PUBREL obligation is NOT a PUBLISH entry to
// classify. It is positively identified, its own machinery owns it, and it restricts
// nothing: treating it as unknown withheld the callback for an exchange recovery had fully
// classified.
//
// A mapping with no entry at all and no PUBREL obligation is UNRESOLVED, and the caller
// fails closed on it.
//
// sess.mu must be held.
func (sess *mqttSession) drainClaimEligibleLocked(pi uint16, recovery ...*mqttDisposal) (ack *mqttPending, eligible, knownPubRel bool) {
	if sess.recoveryPIHeldLocked(pi) {
		return nil, false, false
	}
	if _, ok := sess.pendingPubRel[pi]; ok {
		return nil, false, true
	}
	ack = sess.pendingPublish[pi]
	if ack == nil || (!ack.acts() && !ack.regPending) {
		// A reservation is no delivery a drain may claim. An ALLOCATION whose store is in flight
		// is the one Hold classified here, and only ever to be cancelled (drainClaimCancel).
		return nil, false, false
	}
	if sess.disposalPILocked(pi) && !sess.disposalRecoveryFloorLocked(pi, recovery) {
		// Its durable abandonment is in flight (issue #107 row 5, consult 35): unresolved, never
		// claimed — a claim beside a landing abandonment would own a register its finalizer
		// can never release.
		return nil, false, false
	}
	return ack, true, false
}

func (sess *mqttSession) stageDrain(sid string, cc *ConsumerConfig, sub *subscription, lic mqttDestroyLicence) bool {
	if cc == nil || cc.DeliverGroup != _EMPTY_ {
		return false // shared consumers are out of scope
	}
	seqPis := sess.cpending.entries(cc.Durable)
	// A QUARANTINED drain already under this sid is NOT overwritten, and this closes the
	// second-order bypass a review found in the adoption refusal.
	//
	// Refusing adoption keeps the quarantined drain in sess.drains[sid] but lets a fresh
	// live consumer be provisioned under that same sid. A second UNSUBSCRIBE would then
	// stage a NEW drain into the same map slot, leaving the quarantined one reachable only
	// through drainByDur — and because the record serializes drains by the sid map, the
	// next successful save omitted the marker-less intent entirely. After a restart its
	// source looked like an ordinary delivery and could be retransmitted despite durable
	// evidence it was past PUBREC.
	//
	// So the older, held drain wins the slot and this consumer takes the ordinary
	// immediate teardown instead. That is the same disposition draining-not-allowed already
	// uses, and it keeps one owner per sid.
	if sess.drainSidHoldLocked(sid) != mqttDrainNotHeld {
		return false
	}
	// Nothing MAPPED for this durable. That is only "nothing was started" when the mapping
	// set is complete: an opaque recovered reservation loses its cpending mapping while
	// keeping its source identity, so an empty set can equally mean "an obligation exists
	// and recovery could not place it". The teardown below is destructive, so the two must
	// not be conflated — see stageIncompleteLocked.
	if len(seqPis) == 0 {
		if sess.durableRestrictedLocked(cc.Durable) {
			return sess.stageIncompleteLocked(sid, cc, sub)
		}
		return false // nothing was started; ordinary teardown
	}

	d := &mqttDrain{
		cc:      cc,
		staged:  true,
		charged: sess.consCharged[cc.Durable] > 0,
		seqs:    make(map[uint64]*drainSeq, len(seqPis)),
	}
	d.subject = mqttDrainFilterSubject(cc)
	if sub != nil && sub.mqtt != nil {
		d.qos = sub.mqtt.qos
		d.noLocal = sub.mqtt.noLocal
		d.rap = sub.mqtt.retainAsPublished
		d.subID = sub.mqtt.subID
	}
	// The started set is exactly the durable's pending deliveries: each is a
	// sequence that was put on the wire and has not been acknowledged.
	//
	// cancelled collects the sequences whose registration was still in flight, with the
	// ack subject each was last offered on, so their withheld markers can be (re)installed
	// AFTER the I5 drop below rather than being deleted by it.
	cancelled := map[mqttDeferredKey]string{}
	// unresolvedSeen records that at least one of this durable's mappings could not be
	// classified at all. It is what turns an empty result into "nothing DEMONSTRABLY owed,
	// completeness unknown" rather than "nothing owed", which is the difference between
	// converting and destroying. See the incomplete return below.
	var unresolvedSeen bool
	for sseq, pi := range seqPis {
		ack, eligible, knownPubRel := sess.drainClaimEligibleLocked(pi)
		if !eligible {
			// A positively identified PUBREL source reservation is its own machinery's and
			// restricts nothing. Anything else with no entry is unresolved: fail closed.
			if !knownPubRel {
				unresolvedSeen = true
			}
			continue
		}
		if ack.kind == mqttPendingFast {
			sess.drainFastEntryLocked(d, cancelled, cc.Durable, sseq, pi, ack)
			continue
		}
		switch sess.drainClaimDispositionLocked(ack) {
		case drainClaimCancel:
			// Allocated, but its in-flight register is not yet confirmed, so it has NOT
			// been transmitted (R1, inflight_register.go). [MQTT-3.10.4-3] covers started
			// deliveries only — the same rule as the withheld ones below.
			//
			// CANCELLED, not merely skipped. Skipping leaves the entry in place, and the
			// delivery callback still waiting in storeInflightRegister would then confirm
			// its CAS and enqueue the PUBLISH — after this UNSUBSCRIBE has committed and
			// given up this membership's tracking, leaving the client holding an exchange
			// nothing on this side remembers. (The consumer itself may SURVIVE, as a drain
			// keeping its durable; what ends either way is this membership's claim on the
			// delivery.) Removing the entry hands the decision to
			// that callback's own ownership revalidation: confirmInflightRegister finds the
			// allocation cancelled, refuses the send, and disposes of the register by what
			// landed (see its cancelled arm).
			//
			// It is also recorded as WITHHELD, below, so that if this staging is rolled back
			// a freed slot can NAK the redelivery forward instead of waiting out AckWait —
			// exactly the state, and the marker, that a delivery withheld at the in-flight cap
			// has. Its eventual first transmission carries DUP=0 regardless: since issue #76
			// DUP is the entry's own transmitted bit, never the delivery count.
			cancelled[mqttDeferredKey{cc.Durable, sseq}] = ack.jsAckSubject
			// The cancellation is recorded DURABLY too, keyed by the allocation's nonce.
			// The handoff above is in-memory only, and this packet is about to persist the
			// removal of this membership — tearing the consumer down, or converting it to a
			// drain — while that store may still be on the wire: if the CAS lands and this
			// broker dies before the confirmation runs, nothing written anywhere says the
			// delivery was never transmitted. Being inside this packet's own record
			// transaction is what makes it durable before that removal lands.
			// See cancelRegPendingLocked. A refused staging is not this connection's decision
			// any more (issue #107 7b): nothing is cancelled and the entry stands.
			if !sess.cancelRegPendingLocked(ack, lic) {
				delete(cancelled, mqttDeferredKey{cc.Durable, sseq})
				continue
			}
			// THE ENTRY STILL GOES — its removal is this site's own contract, since
			// cancelRegPendingLocked records only a nonce verdict and confirmInflightRegister
			// would otherwise admit the returning store on regPending and let the callback
			// transmit a delivery this drain does not claim. What is handed off is the
			// IDENTIFIER's exclusion: the store is in flight and its register may still land,
			// so nothing may allocate here until that slot is confirmed gone (issue #100).
			sess.excludeIdentifierLocked(pi, sess.inflightSubjectLocked(pi), ack.regNonce)
			sess.untrackPublishEntry(pi, mqttUntrackUnanswered) // a pending store: no binding
		case drainClaimWithdraw:
			// Confirmed, and PROVEN never transmitted — the pair still holds its marker, no
			// intent is unresolved: the PUBLISH never reached the client, so
			// [MQTT-3.10.4-3] does not cover it either. A possibly-attempted entry (marker
			// gone, or its intent delete ambiguous) is ENROLLED instead, like a transmitted
			// one: it may have reached the client, who may hold the identifier. Enrolling it
			// would make the drain redeliver, as a "started" delivery with DUP=1, a payload
			// the client has never seen. It is WITHDRAWN instead (N-7.7): untracked here,
			// its NAK marker kept exactly as a cancelled registration's is, its verdict
			// recorded now, and its register and marker deleted as never transmitted once
			// this packet's save is confirmed. An entry whose section is still writing is
			// enrolled: the write may reach the client, and endPublishSend will say so.
			if !sess.stageVoidVerdictLocked(lic, ack.regNonce) {
				continue // not this connection's decision any more (issue #107 7b): the entry stands
			}
			cancelled[mqttDeferredKey{cc.Durable, sseq}] = ack.jsAckSubject
			d.withdrawn = append(d.withdrawn, mqttVoidedReg{
				seq: ack.regSeq, nonce: ack.regNonce, pi: pi, dur: cc.Durable, sseq: sseq,
			})
			// Withdrawn on a LOCAL classification, which is an observation rather than
			// exclusion against the next acquisition: the register survives until this
			// packet's save is confirmed and its delete lands. The identifier is excluded
			// until then (issue #100); the entry's removal and its capacity release are unchanged.
			sess.excludeIdentifierLocked(pi, sess.inflightSubjectLocked(pi), ack.regNonce)
			sess.untrackPublishEntry(pi, mqttUntrackUnanswered) // marker standing: no binding
		default:
			// A transmitted delivery: the drain releases the register its pi names when the
			// exchange completes (finalizeDrainDelivery).
			d.seqs[sseq] = &drainSeq{claimed: true, pi: pi, ack: ack.jsAckSubject}
		}
	}
	// The withheld-attempt markers are dropped, not enrolled (I5): enrolment above came
	// from the started set, and a marker records only that an attempt was withheld. A
	// marker never names an enrolled sequence — markers name unmapped sources
	// (recordWithheldAttemptLocked, issue #162) — so the drop touches no started exchange.
	for k := range sess.deferred {
		if k.jsDur == cc.Durable {
			delete(sess.deferred, k)
		}
	}
	// The cancelled registrations go in AFTER that drop, which is why they were collected
	// rather than recorded in place. They are withheld in exactly the I5 sense — never
	// transmitted — and the marker is what lets a freed slot NAK them forward if this
	// staging is rolled back. (Their first transmission carries DUP=0 either way: since
	// issue #76 DUP is the entry's transmitted bit.)
	//
	// A CALLER may own further live markers this drop also removed and this loop cannot
	// rediscover — one cancelled before the call, or one for a delivery withheld at the
	// in-flight cap, which never had a registration. Re-installing those is the caller's,
	// and convertDowngradeCandidatesLocked does it by snapshotting the durable's live set
	// around this whole call. A COMMITTED teardown drops them again, in
	// commitDrains for a staged drain and in purgeConsumerPendingLocked otherwise, because
	// the staging is settled and the marker has nothing left to NAK forward.
	//
	// BEFORE the "nothing staged" return below, not after: when every entry was cancelled
	// there is no drain to stage, but the marker rule is unchanged.
	for k, ackSubject := range cancelled {
		// An empty subject records nothing: there is nothing to NAK, and it must never
		// reach sendMsg.
		sess.recordWithheldAttemptLocked(k.jsDur, k.sseq, ackSubject, mqttOfferOrigin{})
	}
	if len(d.seqs) == 0 && !unresolvedSeen && !sess.durableRestrictedLocked(cc.Durable) {
		// Nothing provably started. Same distinction as the empty-mapping return above: if
		// any mapping here could not be classified, or an unresolved reservation or fast
		// state still names this durable, the emptiness is not a fact and the teardown must
		// not run. Ordinary teardown otherwise: the withdrawn entries' verdicts stand — the
		// ordinary teardown's own void pass finds them already voided.
		return false
	}
	// Staged, claims or not: an empty drain is staged as THIS object, so the withdrawals and
	// cancellation markers recorded on it above commit or roll back with it.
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

// enrolFloorClaimsLocked treats a restored drain's persisted Started set as a FLOOR, and
// adds the claims that set could not have carried.
//
// The defect it closes: after an adoption the consumer is ordinary, so a delivery it starts
// is tracked by the ordinary in-flight machinery and nothing adds it to the retained drain's
// claims. On the next resume the drain does not claim that sequence, the callback's
// unclaimed arm acks the SOURCE away on an interest-retained stream, and the recovered
// register is installed holding its identifier with no future delivery that could ever
// discharge it. The message is destroyed and the identifier is held for the life of the
// session.
//
// What licenses adding a claim is issue #76's durable discriminator, not an inference: a
// possibly-attempted entry may have reached the client, so the delivery is owed, while a
// proven-unsent one demonstrably was not and adds nothing. That is the same classification
// staging applies, through the same function — recovery only READS it, because it is
// reconstructing obligations rather than changing live delivery ownership, so it performs
// none of the cancel or withdraw side effects.
//
// Keyed on the INSTALLED source mapping, never on the register scan. RECOVERY's own
// possibly-attempted reservation over a source it routed COMPLETE is retained with no
// mapping, and enrolling it would manufacture a claim for a payload that can never be
// delivered again; walking cpending is what keeps those out without a second exclusion
// rule to keep in step.
//
// TWO shapes are exceptions and both are deliberate. The LIVE resume reap reserves the
// same classification but KEEPS the mapping, because unlike recovery it runs after source
// interest exists, and a callback already holding that payload would otherwise be given a
// SECOND identifier for one source (issue #102). Recovery's own reservation over a source it
// routed LOST keeps its mapping for the same reason: a completed consumer lookup does not
// retract a payload already dispatched. So this pass can enrol a vanished source from
// either. That
// is why it runs before recoverDrains — see the call site — which gives such a claim a
// pruning OPPORTUNITY in the same resume. Not a guarantee: that pass skips a
// barrier-unresolved durable, retains a claim on an indeterminate lookup, and restores what
// it staged when the save definitely fails. A claim staged by a LIVE UNSUBSCRIBE after the
// reap has no opportunity at all before the next resume.
//
// Runs after the apply phase and before any drain can deliver — a record-restored drain has
// no delivery subscription until restoreDrains installs one — so nothing observes a
// half-built claim set.
//
// sess.mu must be held.
func (sess *mqttSession) enrolFloorClaimsLocked(recovery ...*mqttDisposal) {
	for _, d := range sess.drains {
		if d == nil || d.cc == nil || d.retired {
			continue
		}
		for sseq, pi := range sess.cpending.entries(d.cc.Durable) {
			if st := d.seqs[sseq]; st != nil {
				continue // already claimed, or already accounted for: annotation is not enrolment
			}
			ack, eligible, _ := sess.drainClaimEligibleLocked(pi, recovery...)
			if !eligible || ack.kind == mqttPendingFast {
				continue // a fast allocation is the checkpoint's, never a drain claim
			}
			if sess.drainClaimDispositionLocked(ack) != drainClaimEnrol {
				continue
			}
			if d.seqs == nil {
				d.seqs = make(map[uint64]*drainSeq, 1)
			}
			// Built from the ENTRY's own identity rather than from the annotation pass,
			// which runs before the marker classification and whose view is therefore the
			// wrong one to enrol on.
			d.seqs[sseq] = &drainSeq{
				claimed: true, pi: pi, ack: ack.jsAckSubject,
			}
			for _, w := range recovery {
				if sess.disposalCurrentLocked(w) && w.key.pi == pi &&
					w.recovery.drain == d {
					w.recovery.floor = d.seqs[sseq]
				}
			}
		}
	}
}

// reclassifyReactivatedDrainsLocked completes the sequence-level transition for the drains a
// SUBSCRIBE rollback has just handed their durables back.
//
// The snapshot is shallow, so the object restored is the PRE-ADOPTION drain: it claims
// nothing the ordinary consumer started after the adoption, and from the restoration onward
// that drain is live and its callback will meet those deliveries. Three dispositions, the
// same three staging applies and through the same classification, because it is the same
// protocol fact:
//
//   - ENROL, so the drain claims a delivery it owes and does not ack it away;
//   - CANCEL, and this half is what a "skip" would have got wrong: a callback parked in
//     storeInflightRegister confirms against the pending ENTRY's identity, not against drain
//     membership, so leaving the entry in place lets it transmit a sequence the reactivated
//     drain does not claim. Recording only the nonce verdict is not enough either — the
//     entry has to go;
//   - WITHDRAW, returned to the caller rather than parked on d.withdrawn, because
//     commitDrains collects that field from STAGED drains only and a snapshot-restored drain
//     is not staged. The caller settles them on its save's classified outcome.
//
// sess.mu must be held.
func (sess *mqttSession) reclassifyReactivatedDrainsLocked(durables []string, lic mqttDestroyLicence) []mqttVoidedReg {
	var withdrawn []mqttVoidedReg
	for _, dur := range durables {
		d := sess.drainByDur[dur]
		if d == nil || d.cc == nil || d.retired {
			continue
		}
		cancelled := map[mqttDeferredKey]string{}
		for sseq, pi := range sess.cpending.entries(dur) {
			if st := d.seqs[sseq]; st != nil {
				continue
			}
			ack, eligible, _ := sess.drainClaimEligibleLocked(pi)
			if !eligible {
				continue
			}
			if ack.kind == mqttPendingFast {
				if d.seqs == nil {
					d.seqs = make(map[uint64]*drainSeq, 1)
				}
				sess.drainFastEntryLocked(d, cancelled, dur, sseq, pi, ack)
				continue
			}
			switch sess.drainClaimDispositionLocked(ack) {
			case drainClaimCancel:
				if !sess.cancelRegPendingLocked(ack, lic) {
					continue // not this connection's decision any more (issue #107 7b)
				}
				cancelled[mqttDeferredKey{dur, sseq}] = ack.jsAckSubject
				// The adoption path's twin of the staging site above, and it owes the same
				// handoff for the same reason (issue #100).
				sess.excludeIdentifierLocked(pi, sess.inflightSubjectLocked(pi), ack.regNonce)
				sess.untrackPublishEntry(pi, mqttUntrackUnanswered) // a pending store: no binding
			case drainClaimWithdraw:
				if !sess.stageVoidVerdictLocked(lic, ack.regNonce) {
					continue
				}
				cancelled[mqttDeferredKey{dur, sseq}] = ack.jsAckSubject
				withdrawn = append(withdrawn, mqttVoidedReg{
					seq: ack.regSeq, nonce: ack.regNonce, pi: pi, dur: dur, sseq: sseq,
				})
				sess.excludeIdentifierLocked(pi, sess.inflightSubjectLocked(pi), ack.regNonce)
				sess.untrackPublishEntry(pi, mqttUntrackUnanswered) // marker standing: no binding
			default:
				if d.seqs == nil {
					d.seqs = make(map[uint64]*drainSeq, 1)
				}
				d.seqs[sseq] = &drainSeq{
					claimed: true, pi: pi, ack: ack.jsAckSubject,
				}
			}
		}
		// The withheld markers, so a freed slot can NAK a delivery that does eventually go
		// out forward. Same rule and same reason as staging's.
		for k, ackSubject := range cancelled {
			sess.recordWithheldAttemptLocked(k.jsDur, k.sseq, ackSubject, mqttOfferOrigin{})
		}
	}
	return withdrawn
}

// drainFastEntryLocked is how EVERY drain claim producer (UNSUBSCRIBE staging, a rolled-back
// adoption's reclassification) takes a fast allocation (qos1_fast.go): proven unsent is withdrawn
// with nothing durable to void; otherwise it is NOT claimed. A drain record never names a fast
// delivery: the QoS 1 checkpoint owns it, and the drain over its durable is restricted while fast
// state names it (fastHeldDurableLocked), so its re-offer resends through the standing entry.
//
// sess.mu must be held.
func (sess *mqttSession) drainFastEntryLocked(d *mqttDrain, cancelled map[mqttDeferredKey]string, dur string,
	sseq uint64, pi uint16, ack *mqttPending) {
	if sess.provenUnsentReleasableLocked(ack) {
		cancelled[mqttDeferredKey{dur, sseq}] = ack.jsAckSubject
		sess.untrackPublishEntry(pi, mqttUntrackUnanswered)
	}
}

// stageIncompleteLocked stages an EMPTY drain for the one case that is neither "staged" nor
// "nothing owed": no demonstrated claim, completeness unknown.
//
// It adds no mechanism. The record builder already names an empty drain, because omission is
// owned by the retirement transition rather than by the claim count — so the durable stays
// referenced and no sibling sweep can take it. And the restriction that made this path fire
// already suppresses this drain's unclaimed acks and its retirement, so nothing acts on the
// empty claim set either. The next resume, with the identifier space reconstructed, enrols
// the real claims through the recovery floor or retires the drain through its owned
// transition.
//
// Reported as STAGED to the caller, which is what stops the destructive teardown: the
// membership removal persists alongside this drain in one record, exactly as it does for an
// ordinary staged one (I4).
//
// sess.mu must be held.
func (sess *mqttSession) stageIncompleteLocked(sid string, cc *ConsumerConfig, sub *subscription) bool {
	d := &mqttDrain{
		cc:      cc,
		staged:  true,
		charged: sess.consCharged[cc.Durable] > 0,
		seqs:    make(map[uint64]*drainSeq),
	}
	d.subject = mqttDrainFilterSubject(cc)
	if sub != nil && sub.mqtt != nil {
		d.qos = sub.mqtt.qos
		d.noLocal = sub.mqtt.noLocal
		d.rap = sub.mqtt.retainAsPublished
		d.subID = sub.mqtt.subID
	}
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
func (sess *mqttSession) commitDrains() (withdrawn []mqttVoidedReg) {
	for _, d := range sess.drains {
		if !d.staged {
			continue
		}
		d.staged = false
		// The withdrawn never-transmitted pairs are the caller's to delete now that the
		// verdicts naming them are durable in this packet's record (N-7.7).
		withdrawn = append(withdrawn, d.withdrawn...)
		d.withdrawn = nil
		// The teardown is committed, so the staging these markers serve is settled and
		// they have nothing left to NAK forward; they would otherwise linger. Only
		// a rollback keeps them.
		//
		// Deliberately NOT "the consumer is gone and nothing will re-offer them": this drain
		// KEEPS its consumer, which is the whole point of draining, and an unacknowledged
		// withheld sequence can still be re-offered — the delivery callback's unclaimed arm
		// acknowledges it there. What ends is the marker's purpose, not the re-offer.
		for k := range d.cancelled {
			delete(sess.deferred, k)
		}
		d.cancelled = nil
	}
	return withdrawn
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
		// Nothing was persisted, so the withdrawn entries' verdicts go back too; their
		// pairs still stand and the source's next offer takes them over at its store.
		if len(d.withdrawn) > 0 {
			nonces := make([]string, 0, len(d.withdrawn))
			for _, w := range d.withdrawn {
				nonces = append(nonces, w.nonce)
			}
			sess.unvoidRegNoncesLocked(nonces)
			d.withdrawn = nil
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
	// mqttDrainFromPersisted, and undoPlans restores only when p.sid is non-empty, which
	// dropDrainLocked returns empty for an already-retired object. The guard is here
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
// Completion (I1: persist before ack)
// ---------------------------------------------------------------------------

// drainOwnsSource reports whether a drain owns removed's source delivery — the question the
// PUBACK path asks to decide whether the drain's finalize, and not the handler, completes it —
// without finalizing anything.
//
// Session lock NOT held on entry.
func (sess *mqttSession) drainOwnsSource(removed *mqttPending) bool {
	if removed == nil || removed.jsDur == _EMPTY_ {
		return false
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return sess.drainByDur[removed.jsDur] != nil
}

// drainReleaseRequestFor returns a COPY of the persisted release request one drained
// sequence carries, or nil. A copy, because the caller compares against it across JetStream
// round trips and must not see a concurrent retirement mutate it underneath.
//
// Session lock NOT held on entry.
func (sess *mqttSession) drainReleaseRequestFor(jsDur string, sseq uint64) *mqttPersistedDrainRelease {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	st := sess.drainSeqLocked(jsDur, sseq)
	if st == nil || st.rel == nil {
		return nil
	}
	cp := *st.rel
	return &cp
}

// retireDrainReleaseRequest retires EXACTLY the request old names, and nothing newer.
//
// A superseded request discharges only itself. It is compared field by field before it is
// cleared, so a retirement racing a later attempt that recorded a NEWER request cannot erase
// that one — the newer request is a different obligation and it stands. The in-memory clear
// is persisted by the finalize's own save, which serializes the entry without it; until that
// save lands a crash leaves the old request, and the next pass retires it again on the same
// comparison.
//
// Session lock NOT held on entry.
func (sess *mqttSession) retireDrainReleaseRequest(jsDur string, sseq uint64, old *mqttPersistedDrainRelease) {
	if old == nil {
		return
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	st := sess.drainSeqLocked(jsDur, sseq)
	if st == nil || st.rel == nil {
		return
	}
	if st.rel.Subject == old.Subject && st.rel.Nonce == old.Nonce && st.rel.Acq == old.Acq {
		st.rel = nil
	}
}

// recordDrainReleaseRequest persists the POSITIVE, identity-bound record that this
// drained delivery has release work outstanding against one exact exchange, and CONFIRMS
// the save before returning true (L4, issue #100).
//
// It captures the target from the slot ITSELF rather than from anything remembered: the
// subject the identifier names, and the nonce and transmission counter the occupant
// currently carries. The drain remembers no register sequence: a remembered one may never
// select or authorize a deletion (issue #38).
//
// AN AMBIGUOUS SAVE RETAINS THE REQUEST, and the retry may never RECAPTURE the identity.
// It re-attempts the originally captured target even if the slot has since moved, because
// recapturing would silently convert an unresolved old request into a fresh request
// against a stranger's exchange. A moved target is settled by supersession, not by
// re-aiming.
//
// Returns false when nothing durable was recorded, which withholds the whole finalize.
//
// Session lock NOT held on entry.
func (sess *mqttSession) recordDrainReleaseRequest(c *client, jsDur string, sseq uint64,
	subject string, cur *mqttInflightRecord) bool {

	if subject == _EMPTY_ || cur == nil {
		return false
	}
	sess.mu.Lock()
	d := sess.drainForDurableLocked(jsDur)
	if d == nil || d.seqs[sseq] == nil {
		// NOT A DRAINED DELIVERY. This release has no drain entry to carry a request on,
		// so there is no claim for a crash to leave inconsistent with it: the whole
		// hazard L4 addresses is the gap between a persisted CLAIM and the register the
		// claim's owner is releasing. Nothing to record, and nothing to withhold for.
		sess.mu.Unlock()
		return true
	}
	if sess.jsa == nil {
		// NO RECORD LAYER AT ALL, so this drain's claim was never persisted either.
		// Same reasoning as above: the request protects the consistency between a
		// persisted claim and the register, and with nothing persisted there is no
		// inconsistency a crash could produce.
		sess.mu.Unlock()
		return true
	}
	if existing := d.seqs[sseq].rel; existing.valid() {
		// ALREADY RECORDED by an earlier attempt of this same finalize. The captured
		// target stands; re-deriving it here is the recapture the retry rule forbids.
		sess.mu.Unlock()
		return true
	}
	sess.mu.Unlock()

	req := &mqttPersistedDrainRelease{Subject: subject, Nonce: cur.Nonce, Acq: cur.Acq}
	tok, ok := sess.tryBeginRecordTx()
	if !ok {
		return false // the fence is unavailable; the redelivery retries
	}
	resolve := false
	defer func() {
		if terr := sess.endRecordTx(tok); terr != nil && c != nil {
			c.Errorf("MQTT: %v", terr)
		}
		if resolve {
			// AFTER THE FENCE IS RELEASED, never inside it: resolution takes the fence for
			// the whole decide-clear-reconcile transition, so an attempt from within this
			// transaction is refused outright. Without this the uncertainty this save
			// created has no continuation of its own — every later save on the session is
			// refused while it stands, and the drain's completion waits behind it.
			sess.resolveUncertainNow(c)
		}
	}()
	sess.mu.Lock()
	st := d.seqs[sseq]
	if st == nil || sess.drainForDurableLocked(jsDur) != d {
		sess.mu.Unlock()
		return false
	}
	st.rel = req
	st.attempt++
	req.Attempt = st.attempt
	sess.mu.Unlock()
	// CLASSIFIED, because the three outcomes owe three different things and collapsing
	// them into "err != nil" cost this path its continuation entirely.
	outcome, err := sess.saveClassified(tok)
	switch outcome {
	case saveLanded:
		return true
	case saveDefinitelyFailed:
		// NOTHING WAS STORED. The in-memory request is withdrawn rather than left
		// standing: an unconfirmed request would block this drain's retirement and its
		// acknowledgement on a record nothing can see.
		sess.mu.Lock()
		if cur := d.seqs[sseq]; cur != nil && cur.rel == req {
			cur.rel = nil
		}
		sess.mu.Unlock()
	case saveMaybeLanded:
		// THE REQUEST MAY BE DURABLE, so it is KEPT — withdrawing it would leave the
		// record claiming an obligation this object no longer knows about, which is the
		// exact inconsistency L4 exists to prevent.
		//
		// And the withheld half gets the same continuation the removal's own uncertain
		// save uses: when the resolver PROVES the write landed, the finalize is
		// re-attempted at once. Without it the completion waits on a timer for an event
		// that has already happened, which is what made a fixture see a settled write
		// beside a claim still standing.
		sess.retainOnLanded(func(recordTx) {
			// Scheduled rather than run here: this continuation executes INSIDE the
			// resolver's transaction, and a finalize opens its own.
			sess.scheduleDrainFinalizeRetryIn(c, jsDur, sseq, sess.drainAckSubject(jsDur, sseq),
				mqttDrainFinalizePromptDelay)
		})
	}
	if err != nil {
		mqttWarnf(c, "MQTT: could not record the release request for drained sequence %d of "+
			"client %q: %v", sseq, sess.id, err)
		resolve = outcome == saveMaybeLanded
		return false
	}
	return true
}

// mqttDrainFinalizePromptDelay is the delay used when the event the completion was waiting
// for has ALREADY happened and the only reason not to act inline is that the caller holds
// the record transaction a finalize needs.
const mqttDrainFinalizePromptDelay = 5 * time.Millisecond

// drainAckSubject returns the JetStream ack subject currently outstanding for one drained
// sequence, or empty.
func (sess *mqttSession) drainAckSubject(jsDur string, sseq uint64) string {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if st := sess.drainSeqLocked(jsDur, sseq); st != nil {
		return st.ack
	}
	return _EMPTY_
}

// scheduleDrainFinalizeRetry gives a WITHHELD drain completion the continuation it
// otherwise has none of.
//
// Every other withholding arm in finalizeDrainDelivery is paced by a redelivery, and that
// is a real clock for them: they are reached while the delivery is still outstanding. The
// completion path is different — it runs on the client's PUBACK or PUBCOMP, and the client
// sends exactly one. So a register release that could not be resolved, or a release
// REQUEST whose save was uncertain, leaves the claim standing, the source unacked and every
// later save on the session refused, with nothing to try again.
//
// AN UNRESOLVED WRITE IS RESOLVED FIRST. The commonest cause of a withheld completion is
// the session's own record write being in an unknown state, and while it stands no save can
// succeed — so re-attempting the finalize without resolving it first would fail identically
// every time.
//
// UNLIMITED ATTEMPTS WITH A CAPPED DELAY, shutdown-gated, and it stops the moment the work
// is DONE rather than on a budget: an entry that is gone, or no longer claimed and carrying
// no outstanding release request, owes nothing further.
//
// Session lock NOT held on entry.
func (sess *mqttSession) scheduleDrainFinalizeRetry(c *client, jsDur string, sseq uint64, ackSubject string) {
	sess.scheduleDrainFinalizeRetryIn(c, jsDur, sseq, ackSubject, mqttActionReconcileDelay)
}

// scheduleDrainFinalizeRetryIn is scheduleDrainFinalizeRetry with an explicit delay.
func (sess *mqttSession) scheduleDrainFinalizeRetryIn(c *client, jsDur string, sseq uint64,
	ackSubject string, delay time.Duration) {

	if jsDur == _EMPTY_ || sseq == 0 {
		return
	}
	sess.mu.Lock()
	d := sess.drainForDurableLocked(jsDur)
	st := (*drainSeq)(nil)
	if d != nil {
		st = d.seqs[sseq]
	}
	if st == nil || st.finalizeRetry {
		// Nothing outstanding, or a chain is already running for this sequence.
		sess.mu.Unlock()
		return
	}
	st.finalizeRetry = true
	gen := sess.gen
	sess.mu.Unlock()
	var srv *Server
	if c != nil {
		srv = c.srv
	}
	if srv == nil || !srv.admitWillWorker() {
		// Shutting down. The claim is durable, so the next resume re-derives the
		// obligation from the record; releasing the in-memory latch keeps a later attempt
		// on this object from being refused as a duplicate chain.
		sess.mu.Lock()
		if st := sess.drainSeqLocked(jsDur, sseq); st != nil {
			st.finalizeRetry = false
		}
		sess.mu.Unlock()
		return
	}
	time.AfterFunc(delay, func() {
		defer srv.willWorkerWG.Done()
		sess.mu.Lock()
		st := sess.drainSeqLocked(jsDur, sseq)
		stop := st == nil || sess.gen != gen
		if st != nil {
			st.finalizeRetry = false
		}
		if st != nil && !st.claimed && st.rel == nil {
			stop = true
		}
		sess.mu.Unlock()
		if stop {
			return
		}
		if sess.isSeqUncertain() {
			sess.resolveUncertainNow(c)
		}
		if !sess.finalizeDrainDelivery(c, jsDur, sseq, ackSubject) {
			// Not this durable's delivery any more; nothing is owed.
			return
		}
		sess.mu.Lock()
		st = sess.drainSeqLocked(jsDur, sseq)
		again := st != nil && (st.claimed || st.rel != nil)
		sess.mu.Unlock()
		if again {
			sess.scheduleDrainFinalizeRetry(c, jsDur, sseq, ackSubject)
		}
	})
}

// drainForDurableLocked finds a drain by its durable, falling back to the sid map when the
// delivery index does not hold it.
//
// drainByDur is the DELIVERY path's index, and restoreDrains removes the entry when the
// subscription cannot be created — a drain whose consumer is gone has no delivery path and
// belongs out of it. Its RELEASE obligations do not go away with its deliveries, though: a
// persisted request names a register that may still be holding an identifier the client owns,
// and the settlement has to reach it (L4; holistic review round 3, finding 2).
//
// sess.mu must be held.
func (sess *mqttSession) drainForDurableLocked(jsDur string) *mqttDrain {
	if d := sess.drainByDur[jsDur]; d != nil {
		return d
	}
	for _, d := range sess.drains {
		if d != nil && d.cc != nil && d.cc.Durable == jsDur {
			return d
		}
	}
	return nil
}

// enrolRecoveredDrainReleases gives every RECOVERED release request a clock (L4, issue #100;
// holistic review round 3, finding 2).
//
// A persisted request is an obligation to the CLIENT's identifier, which is why recovery counts
// it as owed and prunes neither its claim nor its drain. But every event that drives a finalize
// is source-side — a redelivery, a PUBREL correlation, or an in-memory retry chain a restart
// loses — so an expired source or a deleted consumer leaves the obligation with nothing to
// settle it, and the drain stays outstanding for the life of the session while storage is
// healthy and no token is live.
//
// Session lock NOT held on entry.
func (sess *mqttSession) enrolRecoveredDrainReleases(c *client) {
	type owedRelease struct {
		dur  string
		sseq uint64
		ack  string
	}
	var work []owedRelease
	sess.mu.Lock()
	for _, d := range sess.drains {
		if d == nil || d.cc == nil {
			continue
		}
		for sseq, st := range d.seqs {
			if st != nil && st.rel.valid() {
				work = append(work, owedRelease{dur: d.cc.Durable, sseq: sseq, ack: st.ack})
			}
		}
	}
	sess.mu.Unlock()
	for _, w := range work {
		sess.scheduleDrainFinalizeRetryIn(c, w.dur, w.sseq, w.ack, mqttDrainFinalizePromptDelay)
	}
}

// drainSeqLocked returns the in-memory drain entry for one source sequence, or nil.
//
// Session lock HELD on entry.
func (sess *mqttSession) drainSeqLocked(jsDur string, sseq uint64) *drainSeq {
	d := sess.drainForDurableLocked(jsDur)
	if d == nil {
		return nil
	}
	return d.seqs[sseq]
}

// finalizeDrainDelivery is the SINGLE ack gate for a claimed sequence: it clears
// the claim, persists that, and only then acks JetStream. There is no bare
// sendAck on a claimed sequence anywhere.
//
// handled=false means this durable is not draining, so the caller acks normally.
//
// A refused fence or a failed save restores the claim and acks NOTHING — the
// message stays pending and is redelivered, which is the whole point: the ack must
// never outrun the record. The off-readLoop fence form is used deliberately, so a
// finalizer can neither block the readLoop nor observe a half-applied transaction.
//
// No lock held on entry.
func (sess *mqttSession) finalizeDrainDelivery(c *client, jsDur string, sseq uint64, ackSubject string) (handled bool) {
	// The deciding connection's entitlement, read before any session lock: a removal this
	// transaction marks is that connection's decision (issue #107 7c-lc).
	removalEnt, _ := c.outboundEntitlement()
	sess.mu.Lock()
	d := sess.drainForDurableLocked(jsDur)
	if d == nil {
		sess.mu.Unlock()
		return false
	}
	st := d.seqs[sseq]
	if st == nil || !st.claimed {
		// Already finalized — but only ack if that removal is DURABLE. An
		// unconfirmed one may not be in the record at all, and acking would then
		// destroy a message nothing claims (I1). Leave it pending instead; the
		// readback resolves the sequence and AckWait re-offers it.
		//
		// AN OUTSTANDING RELEASE WITHHOLDS THE ACKNOWLEDGEMENT TOO (L4, issue #100). An
		// unclaimed entry reads as finalized here, and acknowledging on that basis
		// destroys the delivery while this drain still owes release work against a
		// named exchange — the obligation would survive only in a record nothing
		// redelivers to. The delivery stays pending and its redelivery is what drives
		// the release to settlement.
		if st != nil && st.rel.valid() {
			sess.mu.Unlock()
			return true
		}
		unconfirmed := st != nil && st.unclaimUnconfirmed
		sess.mu.Unlock()
		if unconfirmed {
			// This delivery IS a retry clock, and for a QoS 2 exchange it may be the
			// ONLY one: the source consumer's interest can be withheld (the barrier
			// adds an unresolved durable to its skip set), leaving PUBREL redeliveries
			// as the sole recurring event on the session. Retry the readback here or
			// such a drain never resolves.
			sess.resolveUncertainNow(c)
			return true
		}
		if ackSubject != _EMPTY_ {
			_, _ = sess.submitSourceAck(ackSubject, false, nil)
		}
		return true
	}
	if ackSubject != _EMPTY_ {
		st.ack = ackSubject
	}
	ack := st.ack
	sess.mu.Unlock()

	// Release this delivery's in-flight register FIRST, and confirm it. The drain owns
	// that register from staging (stageDrain) until here, because the ordinary
	// terminal-path delete cannot run for a drained QoS 2 source: its claim is held until
	// the PUBREL is proven, so nothing else reaches this point. Left behind, the register
	// outlives the drain consumer that finishDrainIfEmpty deletes below, and the next
	// resume — finding a register whose consumer is gone, which is deliberately NOT read
	// as "complete" — reserves its identifier for the life of the session. Under a Receive
	// Maximum of 1 that stops the session receiving anything at all.
	//
	// Before the claim removal, the source ack and the PUBREL forward, for the reason every
	// ordering here has: an unconfirmed delete followed by a completed exchange is exactly
	// the state that leaves a phantom behind. A failure withholds the whole finalize, so
	// the next redelivery retries it — nothing is acked and nothing is lost.
	// Addressed by SUBJECT, never by a remembered sequence (issue #38).
	//
	// A remembered register sequence used to address this delete directly, and that was the
	// defect: the store path's replacement branch rewrites a register for the same
	// (Dur, Seq) at a NEW sequence, and after the stream is recreated the recorded
	// sequence names an unrelated register belonging to another session. Deleting there
	// destroyed it — which issue #70's table had already recorded, assigning the
	// consequence to "that mechanism's owner", i.e. here.
	//
	// The subject is derived from this delivery's own packet identifier, which the record
	// persists for every started entry, so the drain persists no register sequence at all
	// (issue #71).
	//
	// A MISMATCH is not a failure. It means the occupant belongs to another exchange —
	// commonly a later one on the same identifier — so it is preserved and this drain has
	// nothing to release. Only an unreadable or indeterminate occupant withholds the
	// finalize, on the same reasoning every ordering here has: an unconfirmed disposal
	// followed by a completed exchange is what leaves a phantom behind.
	// The register release is gated on the regAmbiguous OBSERVATION, never on the absence
	// of a remembered register: issue #38's review found a nonzero-sequence guard skipping
	// classification for exactly the ambiguous duplicate-register case.
	// Captured inside the release block below and re-checked after the fence, so they are
	// declared here. capturedIdentity is false only when there is no account manager and
	// hence no register to release; the drain-currency half of the second check still runs.
	var capIDHash, capGen string
	capturedIdentity := false
	if sess.asm != nil {
		// The one seam in the pre-release window; see testDrainBeforeRegisterRelease.
		sess.asm.mu.RLock()
		beforeRelease := sess.asm.testDrainBeforeRegisterRelease
		sess.asm.mu.RUnlock()
		if beforeRelease != nil {
			beforeRelease()
		}
		// The incarnation identity is captured in the SAME critical section that proves
		// this drain is still the session's, and holistic review round 23 found the
		// defect that makes both halves necessary. This function captures d and st at
		// its head, unlocks, and does JetStream work; a concurrent clear() nils
		// drainByDur, RE-MINTS the generation, and resets last_pi to 0 so a reused
		// object reallocates the same low identifiers. Reading sess.gen here without
		// re-proving the drain therefore pairs the OLD delivery's packet identifier with
		// the NEW generation — and releaseInflightRegisterByIdentity matches on
		// (subject, durable, source sequence), where shared group durables are named
		// deterministically. The fresh incarnation's register is then a full match and
		// gets deleted while its client may still hold that identifier. The record fence
		// below cannot prevent it: the release happens first.
		sess.mu.Lock()
		current := sess.drainForDurableLocked(jsDur) == d && d.seqs[sseq] == st
		idHash, gen, pi, ambiguous := sess.idHash, sess.gen, uint16(0), false
		pastPubRec := false
		if cur := d.seqs[sseq]; cur != nil {
			pi, ambiguous = cur.pi, cur.regAmbiguous || cur.ownerUnusable
			// A recorded intent is the durable fact that this exchange is past PUBREC and
			// owes a PUBREL, so its in-flight register is now the owner SLOT and owns the
			// exchange for its whole life (§10.5). Releasing it here — as this path did
			// before — leaves the recreated PUBREL naming a slot admission can no longer
			// find, which fail-closes forever: the exact stranding the two upstream drain
			// tests reproduce. The slot is released once, at PUBCOMP terminal cleanup,
			// addressed through the identifier the record persists.
			pastPubRec = cur.intent
		}
		sess.mu.Unlock()
		capIDHash, capGen, capturedIdentity = idHash, gen, true
		if !current {
			// This object was cleared and possibly reused while we were off-lock, so the
			// captured drain is a retired incarnation's. Same disposition as finding no
			// drain at all on entry: nothing here is ours to finalize.
			return false
		}
		switch {
		case ambiguous:
			// Two or more registers name this one delivery on different identifiers, and
			// a stream sequence orders the writes rather than the sends, so which one the
			// client holds is unknowable. Releasing either could free an identifier the
			// client is holding; completing without releasing either strands both. So
			// neither: this delivery does not finalize.
			mqttWarnf(c, "MQTT: withholding the completion of drained sequence %d for client %q: "+
				"more than one in-flight register names it, so none may be released", sseq, sess.id)
			return true
		case pi == 0:
			// No identifier was allocated for this delivery, so no register was ever written
			// for it. Nothing to release, and nothing to withhold for.
		case pastPubRec:
			// §10.5: a past-PUBREC exchange's register is the owner slot and is NOT
			// released here. The phase gate independently refuses its deletion in every
			// past-PUBREC state, so this is enforced, not merely chosen. The claim/intent
			// removal below still runs (I10), the source is acknowledged, and the PUBREL
			// forwards; PUBCOMP terminal cleanup performs the one release.
		case idHash == _EMPTY_ || gen == _EMPTY_:
			// A real session always carries both. Withhold rather than fall back to
			// addressing by a remembered sequence: falling back IS the defect.
			mqttWarnf(c, "MQTT: withholding the completion of drained sequence %d for client %q: "+
				"its in-flight register cannot be named (idHash=%q gen=%q)", sseq, sess.id, idHash, gen)
			return true
		default:
			// Addressed by the identifier. Pinned on the production path
			// by TestFinalizeDrainDeliveryAddressesByPacketIdentifier.
			subject := mqttInflightSubject(idHash, gen, pi)
			// THE POSITIVE RELEASE REQUEST is recorded INSIDE the release, from the
			// record it has already loaded and matched (L4, issue #100). Recording it here
			// instead would cost a second read AND open a window between capturing the
			// target's identity and acting on it — the release would then be bound to a
			// transmission the slot may no longer carry, which is the staleness C-I
			// exists to refuse.
			switch sess.asm.releaseInflightRegisterByIdentity(c, sess, subject, d.cc.Durable, sseq) {
			case mqttInflightUndecided:
				mqttWarnf(c, "MQTT: withholding the completion of drained sequence %d for client %q: "+
					"its in-flight register on %q could not be resolved", sseq, sess.id, subject)
				// AND IT IS RETRIED, because nothing else will. The comments on the
				// fence-unavailable arms below say "retried on redelivery", and for those
				// it is true; it is NOT true here. A finalize runs on the CLIENT'S
				// acknowledgement, and the client acknowledges once — so a completion
				// withheld on an unresolved register has no clock at all. Measured, not
				// assumed: a probe on the delivery callback's drain branch counted ZERO
				// re-entries after a withheld finalize.
				sess.scheduleDrainFinalizeRetry(c, jsDur, sseq, ackSubject)
				return true
			case mqttInflightReleased, mqttInflightAlreadyGone:
				// Released, or provably not ours. Either way this drain owes nothing
				// further on that register, so the progress below is authorized.
			}
			// THE REQUEST IS NOT CONSUMED HERE. It is cleared with the claim removal, inside
			// the transaction below, and RESTORED with it on a definite failure (holistic
			// review round 4, finding 1). Clearing it at this point survives neither a fence
			// refusal nor a rollback: the claim stays, the retry finds no request, binds to
			// whatever occupies the subject — a SUCCESSOR this very call preserved — and
			// persists a new request against it. That is the retargeting the request exists
			// to forbid, reached through its own absence.
		}
	}

	tok, ok := sess.tryBeginRecordTx()
	if !ok {
		// Fence unavailable — held, or free but reserved for an announced blocking writer
		// (see sess_recordtx.go): stays claimed and unacked.
		//
		// AND IT IS RETRIED HERE, because "retried on redelivery" is not true of every
		// caller. A finalize driven by the client's acknowledgement — and by the send
		// settlement that acknowledgement parks — runs ONCE; two drains settling on two
		// delivery goroutines contend for this fence, and the loser used to withhold with no
		// clock at all, leaving its drain unretired for the life of the session. Contention
		// clears as soon as the holder's transaction ends, so the retry is prompt.
		sess.scheduleDrainFinalizeRetryIn(c, jsDur, sseq, ackSubject, mqttDrainFinalizePromptDelay)
		return true
	}
	// Revalidated AFTER the release and AFTER the fence, which is a second window and not
	// a repetition of the first: clear() can finish during the register round trips above,
	// and this tryBeginRecordTx then opens legitimately against the NEW record epoch while
	// every local below still refers to the RETIRED incarnation's st. Mutating, saving or
	// acking on that would carry a retired delivery's decisions into a fresh session's
	// record. The token is released and the delivery withheld rather than undone, because
	// the register release above is already irreversible.
	sess.mu.Lock()
	stillOurs := sess.drainForDurableLocked(jsDur) == d && d.seqs[sseq] == st && st.claimed
	if stillOurs && capturedIdentity {
		stillOurs = sess.idHash == capIDHash && sess.gen == capGen
	}
	sess.mu.Unlock()
	if !stillOurs {
		if terr := sess.endRecordTx(tok); terr != nil && c != nil {
			c.Errorf("MQTT: %v", terr)
		}
		mqttWarnf(c, "MQTT: withholding the completion of drained sequence %d for client %q: "+
			"the session was cleared while its in-flight register was being released", sseq, sess.id)
		return true
	}
	// AMBIGUITY IS RE-READ UNDER THE FENCE, because the read above may be older than the
	// observation it relies on. A retry can read the flag before a resume's census apply
	// installs it, stall in the release, and take the fence only once that resume's accept
	// transaction has ended — and removing the claim then would finalize over a register set
	// the session now knows is ambiguous (issue #71). The release above cannot be undone, but
	// withholding keeps the claim and leaves the source unacknowledged, so the surviving
	// registers stay reserved.
	sess.mu.Lock()
	nowAmbiguous := st.regAmbiguous || st.ownerUnusable
	sess.mu.Unlock()
	if nowAmbiguous {
		if terr := sess.endRecordTx(tok); terr != nil && c != nil {
			c.Errorf("MQTT: %v", terr)
		}
		mqttWarnf(c, "MQTT: withholding the completion of drained sequence %d for client %q: "+
			"more than one in-flight register names it, so none may be released", sseq, sess.id)
		return true
	}
	// The guard goes on WITH the mutation, not after the save. A delivery or a
	// duplicate PUBREL callback can run at any point during the save, and would
	// otherwise observe claimed=false with no guard set — reading a removal whose
	// outcome is not yet known as durable, and acking or forwarding on it.
	sess.mu.Lock()
	st.claimed = false
	st.unclaimUnconfirmed = true
	// The settled request is omitted by THIS save, the one that removes the claim, and put
	// back by the rollback below: the identity a retry binds to may not change while the
	// removal is unproven.
	omittedRel := st.rel
	st.rel = nil
	// THIS save is the one that may also omit the reference, and marking here rather than
	// issuing a second save afterwards is what preserves the retry that already exists: a
	// definite failure below restores the claim and the redelivery follows, whereas a later
	// fallible save runs after the source has been acked and has no fallback at all — the
	// already-unclaimed arm acks and returns without retrying retirement, and nothing else
	// revisits it for the life of the connection.
	//
	// Eligibility, not emptiness: this attempt's own removal is discounted, every other
	// guard is kept, and an unresolved reservation still naming this durable refuses. Where
	// it refuses, this save simply RETAINS the empty reference and retirement is owed to the
	// already-empty transition.
	marked := sess.markRemovalIfEligibleLocked(d, map[uint64]bool{sseq: true}, removalEnt)
	sess.mu.Unlock()

	definiteFailure := false
	outcome, err := sess.saveClassified(tok)
	switch outcome {
	case saveLanded:
		// Proven durable: the guard comes off and the ack below is authorized.
		sess.mu.Lock()
		st.unclaimUnconfirmed = false
		st.disposing = false
		sess.mu.Unlock()
	case saveDefinitelyFailed:
		definiteFailure = true
		// Nothing was stored: put the claim back — INSIDE the transaction, so no
		// other writer can persist the removal this one is undoing — and ack
		// nothing. The message stays pending and is redelivered.
		sess.mu.Lock()
		st.claimed = true
		st.unclaimUnconfirmed = false
		st.rel = omittedRel // the identity stands with the claim it arrived with
		if marked {
			// The omission did not land either, so the reference stands and the drain
			// is fully live again — including servable, since the hold goes with it.
			sess.clearRemovalMarkLocked(d)
		}
		sess.mu.Unlock()
	case saveMaybeLanded:
		// The removal MAY be durable, and the guard is already set. What the resolver
		// owes is the half that was withheld for want of PROOF: clear the guard and
		// perform the ack and the teardown. Without it a removal the resolver makes
		// durable would stay permanently unacked and its drain never torn down.
		sess.retainOnLanded(func(recordTx) {
			sess.mu.Lock()
			st.unclaimUnconfirmed = false
			st.disposing = false
			ackNow := st.ack
			sess.mu.Unlock()
			if ackNow != _EMPTY_ {
				_, _ = sess.submitSourceAck(ackNow, false, nil)
			}
			sess.finishDrainIfEmptyInTx(c, d)
		})
	}
	if terr := sess.endRecordTx(tok); terr != nil && c != nil {
		c.Errorf("MQTT: %v", terr)
	}
	if definiteFailure {
		// AND IT IS RETRIED, after the deferred endRecordTx above releases the fence (holistic
		// review round 5, finding 2). "The message stays pending and is redelivered" holds only
		// while the source can still be delivered: the register is already released, so an
		// expired source would otherwise leave this drain with a restored claim and a restored
		// request that nothing settles — and retirement refuses while a request stands.
		sess.scheduleDrainFinalizeRetry(c, jsDur, sseq, ack)
	}
	if err != nil {
		// Nothing is acked on either failure: the ack must never outrun a removal
		// that is not known to be durable (I1).
		if c != nil {
			c.Debugf("MQTT: unable to persist the completion of drained sequence %v: %v", sseq, err)
		}
		if outcome == saveMaybeLanded {
			// Resolve it HERE rather than waiting for the periodic pass: an unresolved
			// sequence is neither restored nor acked, and every further save on the
			// session is refused meanwhile, so the sooner it settles the shorter that
			// window is. Redeliveries retry if this attempt is refused.
			sess.resolveUncertainNow(c)
		}
		return true
	}

	if ack != _EMPTY_ {
		_, _ = sess.submitSourceAck(ack, false, nil)
	}
	// The last claim gone means the durable is unreferenced and may be torn down.
	sess.finishDrainIfEmpty(c, d)
	return true
}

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
	// DURABLY empty. claimedCount() alone was the test, and it is not enough: it counts
	// st.claimed only, so a sequence whose removal is still unconfirmed read as gone and
	// retirement tore the durable down on a write whose outcome was unknown.
	if !d.retirable() {
		return _EMPTY_, false
	}
	// Ownership is proven through the SID, not through drainByDur, and that is issue #96's
	// repair rather than a simplification. restoreDrains deletes the drainByDur entry when a
	// delivery subscription fails to restore while sess.drains[sid] survives, so a
	// drainByDur-keyed guard could never retire such a drain — and with the hold widened to
	// every past-PUBREC intent, a drain nothing can retire is a sid refused for the life of
	// the session.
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
	// a callback fall through to ordinary PUBLISH processing and retransmit a past-PUBREC
	// source under a fresh identifier. processUnsub alone does not reach it: it removes the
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
// deleted here: an obligation the drain no longer claims may still hold it, and a delete that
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

// finishDrainIfEmpty tears a drain down once it claims nothing: the record entry
// is already gone — buildPersistedSessionLocked omits a drain that claims nothing,
// so the very save that cleared the last claim also removed the entry — which is
// what makes the durable unreferenced before it is deleted (I3).
//
// Deleting the durable also discards any still-unacked copy of an
// already-finalized sequence. That is intended: those exchanges are complete, or
// are completing through their own stored PUBREL.
//
// Retirement is now two halves. retireDrainLocked releases the sid and closes the delivery
// barrier together under one sess.mu hold, so nothing that was already dispatched can
// deliver afterwards; then the consumer delete is CLASSIFIED rather than assumed. This form
// disposes INLINE, so it is only for callers holding no record transaction — the other three
// go through finishDrainIfEmptyInTx.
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
	// An owning save has already carried this drain's omission, so the durable is
	// unreferenced and the disposal decision may go — HEAD's ordering exactly, and no save here.
	//
	// Otherwise this drain is ALREADY EMPTY and still referenced: it arrived that way from
	// the record, or its last-claim save was ineligible to omit it. There is no
	// claim-clearing save left to ride on, so the removal needs its own transaction before
	// anything is deleted, or a crash strands a reference to a durable that no longer
	// exists.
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
	marked := sess.markRemovalIfEligibleLocked(d, nil, removalEnt)
	sess.mu.Unlock()
	if !marked {
		// Not eligible — an unresolved reservation still names this durable, or the drain
		// owes something after all. Leave the reference, and say nothing was removed.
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

// finalizeDrainSource is the convenience form of finalizeDrainDelivery for the
// terminal paths that already hold the delivery's pending entry: PUBACK, a FAILED
// PUBREC (the receiver rejected the message, so the exchange ends there), the
// Message Expiry discard and the Maximum Packet Size discard.
//
// Returns false when the delivery is not from a draining consumer, so the caller
// acks normally.
//
// A SUCCESSFUL PUBREC deliberately does not come here: for QoS 2 the source claim
// may only be removed once its PUBREL is CONFIRMED, which is the delivery
// callback's job (I2).
//
// No lock held on entry.
func (sess *mqttSession) finalizeDrainSource(c *client, removed *mqttPending) bool {
	if removed == nil || removed.jsDur == _EMPTY_ {
		return false
	}
	return sess.finalizeDrainDelivery(c, removed.jsDur, removed.sseq, removed.jsAckSubject)
}

// drainOwesPubRelLocked reports whether this drain owes PUBREL handling: recreating a
// PUBREL, establishing PUBREL delivery on resume, or being withheld when that fails.
//
// The drain's own qos is a SUBSCRIPTION fact and cannot answer the question on its own.
// A re-SUBSCRIBE can lower it below the QoS of exchanges already started under it --
// stageDrain copies whatever sub.mqtt.qos says at staging time -- so a QoS 1 drain
// routinely holds a QoS 2 exchange. Gating on d.qos alone is what stopped a QoS 2
// exchange past PUBREC inside such a drain from ever having its PUBREL recreated: loss,
// not a wrong header byte.
//
// Three terms, none redundant:
//
//   - d.qos >= 2 covers the ordinary case and needs no per-sequence evidence.
//   - a persisted intent proves an ACCEPTED PUBREC obligation, and only a QoS 2 exchange
//     can be past PUBREC. It is sound conservative evidence for ENABLING the PUBREL path,
//     not a substitute for the register's QoS -- recordPubRelIntent validates identity
//     rather than QoS.
//   - a recovered PUBLISH entry whose register says QoS 2 covers the exchange that is
//     transmitted but NOT yet past PUBREC, which carries no intent. Without it, a resume
//     that fails to establish PUBREL delivery would not withhold such a drain, and source
//     delivery would be restored with no path for the PUBREL the client is about to owe.
//     Sourceable here because register recovery runs, and aborts CONNECT on failure,
//     before any of this runs.
//
// The third term is inert for recreation specifically -- recoverDrainPubRels re-tests
// st.intent per sequence inside its loop -- so admitting a drain on it there widens the
// outer gate and claims nothing extra. One predicate is used at all three sites rather
// than two spellings of the same fact.
//
// sess.mu must be held.
func (sess *mqttSession) drainOwesPubRelLocked(d *mqttDrain) bool {
	if d == nil {
		return false
	}
	if d.qos >= 2 {
		return true
	}
	for sseq, st := range d.seqs {
		if st == nil {
			continue
		}
		if st.intent {
			return true
		}
		if st.pi == 0 || d.cc == nil {
			continue
		}
		// Identity-matched, not merely present: the identifier is reused by later
		// exchanges, so an entry that names a different durable or sequence is another
		// exchange and says nothing about this one. Every claimed exchange is QoS 2 (an
		// ordinary QoS 1 delivery is the fast path's and never claimed; a shared
		// subscription is never drained), so its standing entry owes a PUBREL path.
		if ack := sess.pendingPublish[st.pi]; ack != nil &&
			ack.jsDur == d.cc.Durable && ack.sseq == sseq {
			return true
		}
	}
	return false
}

// qos2DrainDurables lists the draining durables that may owe a PUBREL. It is both
// the test for "does this resume need the PUBREL path" and, when establishing that
// path fails, exactly the set whose source interest must be withheld: without
// PUBREL delivery a QoS 2 drain cannot complete an exchange, and must not be given
// the chance to start resending one.
//
// No lock held on entry.
func (sess *mqttSession) qos2DrainDurables() []string {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	var out []string
	for _, d := range sess.drains {
		if d.cc != nil && sess.drainOwesPubRelLocked(d) {
			out = append(out, d.cc.Durable)
		}
	}
	return out
}

// needsPubRelDelivery reports whether this resume must re-establish the PUBREL
// delivery path before anything else touches the second phase.
//
// A stored PUBREL alone is enough: pendingPubRel is memory-only, so after a restart
// nothing else drives ensurePubRelConsumerSubscription and a session carrying only
// PUBRELs would never deliver them. A QoS 2 drain needs it because the barrier may
// have to recreate a PUBREL, and $MQTT_out is interest-retained — a store with no
// consumer succeeds and keeps nothing.
//
// No lock held on entry.
func (sess *mqttSession) needsPubRelDelivery() bool {
	sess.mu.Lock()
	if sess.pubRelConsumer != nil {
		sess.mu.Unlock()
		return true
	}
	for _, d := range sess.drains {
		if sess.drainOwesPubRelLocked(d) {
			sess.mu.Unlock()
			return true
		}
	}
	sess.mu.Unlock()
	return false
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
func (sess *mqttSession) restoreDrains(c *client, skip map[string]bool) {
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
		if skip[d.cc.Durable] {
			// The PUBREL recovery could not resolve this drain, so establishing
			// source interest could resend the payload of an exchange already past
			// PUBREC. Withhold it for this connection; the next resume retries.
			c.Warnf("MQTT: withholding source interest for drained consumer %q: its PUBREL state is unresolved", d.cc.Durable)
			continue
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

// recoverDrains reconciles each restored drain against CONSUMER PENDING STATE,
// which is the authority for what is still deliverable. Stream absence only ever
// PRUNES; it never adds a claim.
//
// Convergence comes from I1 (persist before ack), not from here: this is the
// safety net for TTL reaping and out-of-band consumer deletion.
//
// The consumer being GONE is reported as LOSS, not completion — its started
// deliveries went with it, because the messages stream is interest-retained — and
// the log names the client, the durable and each lost sequence, matching the
// posture the affine path takes for a lost delivery.
//
// It runs AFTER the past-PUBREC barrier and skips every durable the barrier could
// not resolve, because past PUBREC a claim no longer depends on its source message
// at all: what the client is owed there is a PUBREL, and the persisted intent is
// the only record of that obligation. So an intent-bearing claim is never pruned
// here, on any of the paths below (I11) — dropping one because its consumer
// vanished would abandon an exchange the client is still holding open.
//
// Only a POSITIVE fact about a specific sequence may prune it: its ack floor has
// passed it, its message is provably gone from the stream, or its consumer no
// longer exists. Deliberately NOT a rule: "the consumer reports nothing pending".
// This runs before source interest is re-established, and a push consumer whose
// deliver subject has no subscriber reports NumAckPending == 0 for deliveries that
// were merely reset to not-yet-delivered — so treating that as "nothing is owed"
// deleted every claim, and the durable with it, on every broker restart. An
// aggregate count is not evidence about an individual sequence.
//
// Every lookup happens BEFORE the record transaction opens, the transaction opens
// BEFORE the first mutation (I8), and a failed save restores exactly what was
// changed — so no other writer can observe or persist a half-applied
// reconciliation, and a reconciliation that does not land does not linger in
// memory as if it had.
//
// No lock held on entry.
func (sess *mqttSession) recoverDrains(c *client, skip map[string]bool) {
	// The deciding connection's entitlement, read before any session lock: a removal this
	// transaction marks is that connection's decision (issue #107 7c-lc).
	removalEnt, _ := c.outboundEntitlement()
	sess.mu.Lock()
	drains := make([]*mqttDrain, 0, len(sess.drains))
	for _, d := range sess.drains {
		if d.cc == nil || skip[d.cc.Durable] {
			// Barrier-unresolved: its PUBREL state is unknown, so nothing about it
			// may be pruned. The next resume retries.
			continue
		}
		drains = append(drains, d)
	}
	id := sess.id
	sess.mu.Unlock()
	if len(drains) == 0 {
		return
	}

	var firstSeq uint64
	if si, err := sess.jsa.lookupStream(mqttStreamName); err == nil && si != nil {
		firstSeq = si.State.FirstSeq
	}

	// Phase 1: decide, mutating nothing.
	type drainPlan struct {
		d       *mqttDrain
		sid     string
		drop    bool
		unclaim []uint64
		lost    []uint64
		// marked records that this plan's save also carries the omission of its drain's
		// reference, so undoPlans knows to take the mark back off.
		marked bool
	}
	var plans []drainPlan
	for _, d := range drains {
		ci, err := sess.jsa.lookupConsumer(mqttStreamName, d.cc.Durable)
		if (err != nil && isErrorOtherThan(err, JSConsumerNotFoundErr)) || (err == nil && ci == nil) {
			// Indeterminate: keep every claim. Nothing may be pruned on a lookup we
			// could not complete, nor on one that succeeded saying nothing: only an
			// authoritative not-found says the consumer is gone.
			continue
		}
		sess.mu.Lock()
		claimed := make([]uint64, 0, len(d.seqs))
		var owed int
		for seq, st := range d.seqs {
			if !st.claimed {
				continue
			}
			if st.intent {
				owed++ // past PUBREC: the PUBREL obligation outlives its source
				continue
			}
			if st.rel.valid() {
				// AN OUTSTANDING RELEASE IS NOT SOURCE-PRUNABLE (L4, issue #100). Its
				// obligation is to the CLIENT's identifier, not to the source: whether
				// the source can still be delivered says nothing about whether a
				// register is still holding an identifier the receiver may own. Counted
				// as owed, exactly as a PUBREL intent is, so the drain is neither
				// unclaimed out from under it nor dropped.
				owed++
				continue
			}
			claimed = append(claimed, seq)
		}
		sess.mu.Unlock()

		p := drainPlan{d: d}
		if ci == nil {
			// The consumer is gone, so its started deliveries are LOST, not
			// completed: nothing can deliver or ack them now. The drain itself only
			// goes away if it owes no PUBREL.
			p.lost, p.unclaim, p.drop = claimed, claimed, owed == 0
		} else {
			for _, seq := range claimed {
				switch {
				case ci.AckFloor.Stream >= seq:
					p.unclaim = append(p.unclaim, seq) // already acked
				case firstSeq > 0 && seq < firstSeq:
					p.unclaim = append(p.unclaim, seq) // reaped off the head
				default:
					// Per-message expiry leaves holes ABOVE the first sequence, so
					// below-first is not the only way a message can be gone. Only an
					// exact lookup that CONFIRMS absence prunes; an unreadable one
					// leaves the claim alone.
					if _, lerr := sess.jsa.loadMsg(mqttStreamName, seq); lerr != nil && !isErrorOtherThan(lerr, JSNoMessageFoundErr) {
						p.unclaim = append(p.unclaim, seq)
					}
				}
			}
		}
		if p.drop || len(p.unclaim) > 0 {
			plans = append(plans, p)
		}
	}
	// The ALREADY-EMPTY sweep, and it runs before the early return below because that is
	// the drain it exists for. A drain that owed nothing on entry produces no plan at all,
	// so the post-save sweep at the end of this function never sees it — and since issue #96
	// widened the hold to every past-PUBREC intent, such a drain refuses its filter until
	// something retires it. The reachable shape is a restore whose delivery subscription
	// failed: restoreDrains drops the drainByDur entry and keeps sess.drains[sid].
	//
	// This does NOT replace the post-save sweep. Moving that one here instead of adding
	// this one loses a trigger: a drain emptied by THIS pass's own pruning is still claimed
	// at this point, so only a sweep after the save can retire it.
	sess.retireEmptyDrains(c, drains)

	if len(plans) == 0 {
		return
	}

	// Phase 2: apply inside the transaction, and undo exactly this if it fails.
	tok := sess.beginRecordTx()
	sess.mu.Lock()
	for i := range plans {
		p := &plans[i]
		for _, seq := range p.unclaim {
			if st := p.d.seqs[seq]; st != nil {
				// Guard set WITH the release, so a delivery arriving during the save
				// cannot read it as durable. Cleared below on a proven outcome.
				st.claimed = false
				st.unclaimUnconfirmed = true
			}
		}
		if p.drop {
			// The consumer is PROVEN deleted: a restored fast allocation of it that no frame on this
			// binding carried can never be offered again, so its obligation ends here, as the floor
			// observer ends it on the same proof (releaseRestoredBelowFloor).
			dur := p.d.cc.Durable
			var proven []uint64
			sess.recEach(func(rec *mqttRecEntry) {
				if rec.e.U == dur && rec.state != mqttRecProven {
					proven = append(proven, rec.e.Q)
				}
			})
			for _, q := range proven {
				sess.fastRecoveryProveSourceLocked(dur, q, 0, _EMPTY_) // the deletion proves every source of it settled
			}
			for pi, ack := range sess.pendingPublish {
				if mqttRestoredUntransmitted(ack) && ack.jsDur == dur && ack.sendNonce == _EMPTY_ {
					sess.untrackPublishEntry(pi, mqttUntrackUnanswered)
				}
			}
		}
		if p.drop && sess.durableRestrictedLocked(p.d.cc.Durable) {
			// Fast state (or an unresolved reservation) still names the durable: the QoS 1
			// checkpoint's delivery needs this drain as its route, so it is not dropped here; its
			// retirement follows the last fast owner (wakeFastHeldDrains).
			p.drop = false
		}
		if p.drop {
			p.sid = sess.dropDrainLocked(p.d)
			continue // dropped outright: there is no reference left for a mark to govern
		}
		// Same rule as ordinary finalization: THIS save may also carry the omission, so
		// the mark goes on before it and its established undo carries the reversal. The
		// sequences this pass is pruning are discounted; nothing else is.
		removing := make(map[uint64]bool, len(p.unclaim))
		for _, seq := range p.unclaim {
			removing[seq] = true
		}
		p.marked = sess.markRemovalIfEligibleLocked(p.d, removing, removalEnt)
	}
	sess.mu.Unlock()

	outcome, err := sess.saveClassified(tok)
	undoPlans := func() {
		sess.mu.Lock()
		for i := range plans {
			p := &plans[i]
			if p.marked {
				sess.clearRemovalMarkLocked(p.d)
			}
			for _, seq := range p.unclaim {
				if st := p.d.seqs[seq]; st != nil {
					st.claimed = true
					st.unclaimUnconfirmed = false
				}
			}
			if p.drop && p.sid != _EMPTY_ {
				sess.restoreDrainLocked(p.sid, p.d)
			}
		}
		sess.mu.Unlock()
	}
	// landed is what a PROVEN save owes, stated once and used by both landed arms: clear
	// the unconfirmed-removal guards, and refund the local consumer charge of every drain
	// this pass removed.
	//
	// The refund belongs HERE and not at the drop, which is the whole reason this is a
	// helper. A charge released at the drop would be released for a removal that never
	// landed, and saveDefinitelyFailed restores the object through undoPlans STILL CHARGED
	// — so there would be nothing to re-charge and no honest way to re-establish it.
	// Refunding on proof needs neither a recorded amount nor an idempotent re-charge.
	//
	// finishDrainIfEmpty's own refund cannot cover this: the consumer-absent arm removes
	// the drain through p.drop without ever reaching retirement, which is the live leak —
	// such a drain is charged by stageDrain, survives into a resume, and sess.tmaxack is
	// otherwise reset only by clear(), so the session's consumer budget shrinks until
	// SUBSCRIBEs are refused against mqttMaxAckTotalLimit. Double refunding is not a
	// hazard: refundConsumerChargeLocked returns early when the entry is gone, which is
	// also why an already-empty drain retired by this same pass cannot be refunded twice.
	landed := func() {
		sess.mu.Lock()
		for i := range plans {
			p := &plans[i]
			for _, seq := range p.unclaim {
				if st := p.d.seqs[seq]; st != nil {
					st.unclaimUnconfirmed = false
				}
			}
			if p.drop && p.d.charged && p.d.cc != nil {
				sess.refundConsumerChargeLocked(p.d.cc.Durable)
			}
		}
		sess.mu.Unlock()
	}
	switch outcome {
	case saveLanded:
		landed()
	case saveDefinitelyFailed:
		// Undo exactly what was changed, still inside the transaction. The restored drain
		// is still charged, which is what makes landed()'s refund the only one.
		undoPlans()
	case saveMaybeLanded:
		// The record may already carry the reconciliation, so keep it — the guards are
		// already set — and the resolver settles it by re-attempting those exact bytes.
		sess.retainOnLanded(func(recordTx) {
			// Proven durable: the reconciliation stands, so discharge exactly what the
			// immediate landed arm discharges, then tear down whatever it emptied.
			landed()
			for i := range plans {
				sess.finishDrainIfEmptyInTx(c, plans[i].d)
			}
		})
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
		return
	}

	// Persisted, so the losses are real: report them naming the client, the durable
	// and every sequence that went with it.
	for i := range plans {
		if p := &plans[i]; len(p.lost) > 0 {
			c.Errorf("MQTT: drained consumer %q of client %q disappeared; %d started QoS 1/2 delivery(ies) are LOST: %v",
				p.d.cc.Durable, id, len(p.lost), p.lost)
		}
	}
	// Pruning to empty tears the drain down through the normal path.
	sess.retireEmptyDrains(c, drains)
}

// retireEmptyDrains hands every drain that owes nothing to the ordinary retirement path.
//
// Called TWICE from recoverDrains, and both calls are load-bearing. Before the early return
// it catches a drain that was already empty on entry, which produces no pruning plan and
// would otherwise never be visited; after the save it catches one this pass's own pruning
// emptied, which was still claimed when the first call ran. A review round found that
// collapsing the two into one relocated sweep silently drops the second case.
//
// The candidate set is the CALLER's, which is what keeps the skip-set exclusion: recoverDrains
// builds it having already dropped every barrier-unresolved durable, whose PUBREL state is
// unknown and about which nothing may be pruned or retired.
//
// No lock held on entry.
func (sess *mqttSession) retireEmptyDrains(c *client, drains []*mqttDrain) {
	sess.mu.Lock()
	empty := make([]*mqttDrain, 0, len(drains))
	for _, d := range drains {
		// Ownership by SID, matching finishDrainIfEmpty's own guard: a drainByDur test here
		// would skip exactly the drain whose delivery subscription failed to restore.
		sid, ok := sess.drainSidForDurable(d.cc.Durable)
		if !ok || sess.drains[sid] != d || !d.retirable() {
			continue
		}
		// "Owes nothing" is an inference from an absent claim, so it is only sound over a
		// complete view: an unresolved reservation still naming this durable means the
		// claim floor could not place an obligation, and retiring here would delete the
		// consumer that obligation belongs to. Waits for a resume instead.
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

// ---------------------------------------------------------------------------
// The QoS 2 second phase (I2, I10, I11, I12)
// ---------------------------------------------------------------------------

// mqttDrainPubRelAttempts bounds how many times one resume will try to recreate a
// PUBREL whose store keeps being swallowed by deduplication. Exhausting it fails
// closed — the claim survives and the next resume retries — rather than acking a
// source whose PUBREL does not exist.
const mqttDrainPubRelAttempts = 3

// recordPubRelIntent durably records that a drained sequence's exchange has moved
// past PUBREC, BEFORE its PUBREL is stored.
//
// This is the linearization point of the whole second phase. Past it the payload
// is never resent, and a missing PUBREL is RECREATED rather than read as absence —
// so recovery is a positive fact rather than an inference from silence (I11).
//
// definite reports whether a failure is certain (the fence refused, or the CAS was
// rejected) as opposed to ambiguous, because the caller must roll back completely
// in the first case and resolve the sequence in the second.
//
// No lock held on entry.
// ownerNonce is the exchange identity, persisted HERE — before the PUBREL store — for the
// reason the field's own comment gives: a recreate must be able to name the same exchange
// the durable owner slot names, and the intent is the only thing that survives to tell it.
func (sess *mqttSession) recordPubRelIntent(c *client, jsDur string, sseq uint64, pi uint16, ownerNonce string) (attempt uint64, definite bool, err error) {
	// Validated BEFORE anything is mutated or saved. Persisting an intent with no usable
	// exchange identity writes the very shape the restore path now refuses, so the session
	// would be unable to resume — the broker must not be the source of that record.
	if !mqttValidInflightNonce(ownerNonce) {
		return 0, true, errMQTTInvalidSession
	}
	sess.mu.Lock()
	d := sess.drainByDur[jsDur]
	if d == nil {
		sess.mu.Unlock()
		return 0, true, nil // not drained: no intent is owed
	}
	if st := d.seqs[sseq]; st == nil || !st.claimed {
		sess.mu.Unlock()
		return 0, true, nil
	}
	sess.mu.Unlock()

	// The fence opens BEFORE the first mutation (I8): a transaction that begins
	// after the state has already changed cannot make that change invisible to
	// another writer. The BLOCKING form is the right one here — this is a read-loop
	// path, and the off-read-loop form's refusal would turn ordinary fence
	// contention into a dropped connection.
	tok := sess.beginRecordTx()

	sess.mu.Lock()
	st := d.seqs[sseq]
	if st == nil || !st.claimed {
		// Re-validated after acquiring the fence: it completed while we waited.
		sess.mu.Unlock()
		if terr := sess.endRecordTx(tok); terr != nil && c != nil {
			c.Errorf("MQTT: %v", terr)
		}
		return 0, true, nil
	}
	// Set the phase under the lock, so a PUBREL callback that fires the instant the
	// store lands cannot take the resend path.
	prevPhase, prevPI, prevIntent, prevOwner := st.phase, st.pi, st.intent, st.ownerNonce
	st.phase, st.pi, st.intent, st.ownerNonce = drainPubRelUncertain, pi, true, ownerNonce
	attempt = st.attempt
	sess.mu.Unlock()

	outcome, err := sess.saveClassified(tok)
	if outcome == saveDefinitelyFailed {
		// Nothing landed, so put the session back exactly as it was — inside the
		// transaction, before any other writer can see (or persist) the intent.
		sess.rollbackPubRelIntent(d, sseq, prevPhase, prevPI, prevIntent, prevOwner)
	}
	if terr := sess.endRecordTx(tok); terr != nil && c != nil {
		c.Errorf("MQTT: %v", terr)
	}
	switch outcome {
	case saveLanded:
		return attempt, false, nil
	case saveMaybeLanded:
		// The intent MAY have landed, and the phase and the intent STAY: resending the
		// payload would be wrong if it did, and the resolver settles the write forward
		// by re-attempting those exact bytes rather than leaving the question open.
		// Nothing was withheld for want of proof here — the caller's next step is the
		// PUBREL store, gated on the intent it just set — so there is no landed
		// continuation to register (I11).
		return attempt, false, err
	default:
		return 0, true, err
	}
}

// rollbackPubRelIntent restores a sequence's phase after an intent write that
// definitively did not land.
func (sess *mqttSession) rollbackPubRelIntent(d *mqttDrain, sseq uint64, phase drainPhase, pi uint16, intent bool, ownerNonce string) {
	sess.mu.Lock()
	if st := d.seqs[sseq]; st != nil {
		st.phase, st.pi, st.intent, st.ownerNonce = phase, pi, intent, ownerNonce
	}
	sess.mu.Unlock()
}

// drainIntentOwnedBy reports whether the drained sequence's own intent names BOTH owner and
// pi — or whether this source is not a drained one at all, in which case there is no intent
// to contradict and the ordinary path applies.
//
// A drained sequence with a past-PUBREC intent whose identity does NOT match is refused:
// the record belongs to another exchange, and nothing about this source may be finalized on
// it. An intent with no usable identity of its own is refused too, which is what keeps the
// quarantine on a marker-less intent independent of any scan-derived ambiguity.
//
// The IDENTIFIER is part of the same question, and this is the second place it had to be
// added. Recovery compares it because a record naming the right source and exchange under a
// foreign identifier would otherwise confirm the intent; PUBREL delivery is ASYNCHRONOUS
// and races ahead of that comparison, so the same record arriving here would confirm the
// drain, persist the removal of its source claim, acknowledge the source and forward a
// PUBREL under the wrong identifier — leaving the client's original exchange with neither
// its PUBREL nor the evidence to rebuild one. Both readers now ask the whole question.
//
// No lock held on entry.
func (sess *mqttSession) drainIntentOwnedBy(jsDur string, sseq uint64, owner string, pi uint16) bool {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	d := sess.drainByDur[jsDur]
	if d == nil {
		return true // not a drained source
	}
	st := d.seqs[sseq]
	if st == nil {
		return true // this drain does not claim that sequence: not ours to contradict
	}
	if !st.intent {
		// A CLAIMED drain with NO intent is not "no intent to contradict" — it is a
		// contradiction. The drain says this sequence is still in its PUBLISH phase, and a
		// stored PUBREL for it says the client answered PUBREC; both cannot be true of the
		// same exchange, so nothing about this source may be finalized on the strength of
		// the record.
		//
		// Conflating the two was a fail-open path a review round found. Returning true here
		// let the callback call confirmDrainPubRel immediately, which — while the entry is
		// still claimed — removes the persisted claim, acknowledges the source and forwards
		// the PUBREL, with neither the owner nonce nor the identifier compared, because
		// there was no intent to compare them against. A session-record fork produces
		// exactly this pair: the surviving record keeps the pre-PUBREC drain state while a
		// superseded writer's correlated PUBREL survives on $MQTT_out, so another
		// exchange's record could consume this source and its register.
		//
		// An unclaimed entry is different and is permitted: the claim is already released,
		// so there is nothing left for the record to consume, and confirmDrainPubRel
		// refuses an unclaimed sequence on its own.
		return !st.claimed
	}
	return mqttValidInflightNonce(st.ownerNonce) && st.ownerNonce == owner && st.pi == pi
}

// confirmDrainPubRel promotes a sequence to drainPubRelConfirmed. Only DELIVERY of
// the PUBREL (or finding it present at its sequence) may do this — never a store
// response, which on an interest-retained stream is returned for a skipped store
// too (I12).
//
// Returns false when the sequence is not (or no longer) a claimed drained one.
//
// No lock held on entry.
func (sess *mqttSession) confirmDrainPubRel(jsDur string, sseq uint64) (*mqttDrain, bool) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	d := sess.drainByDur[jsDur]
	if d == nil {
		return nil, false
	}
	st := d.seqs[sseq]
	if st == nil {
		return nil, false
	}
	st.phase = drainPubRelConfirmed
	// An UNCONFIRMED removal counts as still claimed here. Its record state is
	// unknown, so forwarding the PUBREL on the strength of it would let the client
	// PUBCOMP — and ack the PUBREL record away — while the source may still be
	// claimed by the stored record, which is precisely the double-delivery the
	// persist-before-forward ordering exists to prevent (I10).
	return d, st.claimed || st.unclaimUnconfirmed
}

// drainPubRelState reports a drained sequence's identifier and attempt, for a
// PUBREL store that must name them.
//
// No lock held on entry.
func (sess *mqttSession) drainPubRelState(jsDur string, sseq uint64) (pi uint16, attempt uint64, drained bool) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	d := sess.drainByDur[jsDur]
	if d == nil {
		return 0, 0, false
	}
	st := d.seqs[sseq]
	if st == nil {
		return 0, 0, false
	}
	return st.pi, st.attempt, true
}

// bumpDrainPubRelAttempt records a fresh store-attempt generation for a sequence
// whose recreate was swallowed by deduplication, and persists it. Without this a
// poisoned identity could never be escaped: the dedupe entry outlives its message,
// so re-storing under the same id is accepted while storing nothing.
//
// No lock held on entry.
func (sess *mqttSession) bumpDrainPubRelAttempt(c *client, d *mqttDrain, sseq uint64) (uint64, error) {
	sess.mu.Lock()
	st := d.seqs[sseq]
	if st == nil {
		sess.mu.Unlock()
		return 0, nil
	}
	if st.attempt == ^uint64(0) {
		sess.mu.Unlock()
		// Fail closed rather than wrap into an identity we have already used.
		return 0, errMQTTDrainAttemptExhausted
	}
	sess.mu.Unlock()

	// The fence opens before the counter moves (I8), so no other writer can persist
	// an attempt this transaction may still roll back.
	tok := sess.beginRecordTx()
	sess.mu.Lock()
	if st = d.seqs[sseq]; st == nil {
		sess.mu.Unlock()
		if terr := sess.endRecordTx(tok); terr != nil && c != nil {
			c.Errorf("MQTT: %v", terr)
		}
		return 0, nil
	}
	if st.attempt == ^uint64(0) {
		sess.mu.Unlock()
		if terr := sess.endRecordTx(tok); terr != nil && c != nil {
			c.Errorf("MQTT: %v", terr)
		}
		return 0, errMQTTDrainAttemptExhausted
	}
	st.attempt++
	next := st.attempt
	sess.mu.Unlock()

	outcome, err := sess.saveClassified(tok)
	undoBump := func() {
		sess.mu.Lock()
		if st := d.seqs[sseq]; st != nil && st.attempt == next {
			st.attempt--
		}
		sess.mu.Unlock()
	}
	switch outcome {
	case saveDefinitelyFailed:
		// Nothing landed, so the counter goes back — inside the transaction.
		undoBump()
	case saveMaybeLanded:
		// The record may already name this attempt, so keep the bump — reusing the
		// previous identity would be exactly the poisoned deduplication the counter
		// exists to escape — and the resolver makes those exact bytes durable, so the
		// record ends up naming the identity memory holds. Nothing is owed on proof.
	}
	if terr := sess.endRecordTx(tok); terr != nil && c != nil {
		c.Errorf("MQTT: %v", terr)
	}
	if err != nil {
		return 0, err
	}
	return next, nil
}

var (
	errMQTTDrainAttemptExhausted = errors.New("PUBREL store-attempt counter exhausted")
	errMQTTDrainPubRelUnverified = errors.New("could not verify a recreated PUBREL record")
)

// ---------------------------------------------------------------------------
// The past-PUBREC barrier
// ---------------------------------------------------------------------------

// recoverDrainPubRels reconstructs each drained QoS 2 sequence's phase BEFORE any
// source interest exists, and it does so from the PERSISTED INTENT — a positive
// fact, never an inference from absence.
//
// The ordering is forced. The phase is memory-only, so after a restart every claim
// starts at drainPublish; creating the source delivery subscription establishes
// interest that can redeliver the pending PUBLISH immediately, which would take
// the claimed forced-redelivery path and RESEND the payload of an exchange already
// past PUBREC — before the correlated PUBREL callback ever ran. Registering
// drainByDur first prevents misclassification but not that resend, and subscribing
// to PUBREL first does not help either, since its delivery is asynchronous.
//
// $MQTT_out is interest-retained, so a PUBREL still present on the session's PUBREL
// subject has NOT been acked and its exchange is not complete.
//
// Fails CLOSED: a scan error, a failed batch save or a failed recreate leaves the
// affected drains' claims intact and reports which durables must not have their
// source interest installed for this connection. Denying the whole CONNECT would
// turn a JetStream hiccup into an outage, so interest is withheld instead.
//
// Returns the set of durables whose source subscriptions must be skipped.
//
// No lock held on entry. The PUBREL path must already be ready.
// mqttStoredPubRel is one PUBREL record found on a session's PUBREL subject: its
// stream sequence, the packet identifier it will be re-sent under, and the source
// delivery it completes (correlated records only — an uncorrelated one carries no
// source and srcDur is empty).
type mqttStoredPubRel struct {
	seq    uint64
	pi     uint16
	srcDur string
	srcSeq uint64
	// affRef is the session-affine shared QoS 2 assignment this record proves the
	// client answered PUBREC for, as a tri-state: absent on every PUBREL that does not
	// complete an affine copy, malformed on a shape this broker does not write, and it
	// is the caller's job to keep those two apart.
	affRef mqttPubRelAffineRef
	// shapeErr is this record's own decode verdict from mqttDecodeStoredPubRel, non-nil for
	// a shape this broker does not write. It travels WITH the record because the callers'
	// dispositions differ: a reader that would act on the record skips it, while the
	// affine-proof walk and the teardown must still see what they are about to destroy.
	shapeErr error
	// owner is the EXCHANGE identity this record belongs to, as a tri-state. Carried here
	// because every consumer of this scan decides something on the record's behalf — does
	// an intent's PUBREL exist, which identifiers are past PUBREC — and none of those
	// decisions is safe on a record whose exchange cannot be established. Absent or
	// malformed is refused by the consumer, not repaired here.
	owner mqttPubRelOwner
}

// mqttPubRelSourceKey keys a source delivery for the indexes built over these
// records.
func mqttPubRelSourceKey(dur string, seq uint64) string {
	return dur + "/" + strconv.FormatUint(seq, 10)
}

// scanPubRelRecords lists every PUBREL record still on one session incarnation's
// PUBREL subject. They are unacked by construction — an acked one is removed from the
// interest-retained $MQTT_out — so each is an exchange past PUBREC and not yet
// complete.
//
// Shared by the drain's past-PUBREC barrier and by the in-flight register recovery,
// which need the same walk for different questions: "does the PUBREL this intent
// promised exist?" and "which packet identifiers are already owned by a PUBREL rather
// than by a register?". ok is false when the walk could not be completed, and a
// partial walk is NEVER evidence of absence for either caller.
//
// Session lock NOT held on entry.
// Every record is RETURNED, each carrying its own decode verdict in shapeErr, and nothing
// is filtered out here. That is deliberate and it is the correction to a first attempt that
// dropped the refused ones.
//
// The dispositions genuinely differ per caller, so a refusal that is right for one is wrong
// for another. Register recovery and drain recovery must not DERIVE anything from an
// unsupported record — it would suppress a live source as past PUBREC, or confirm an intent
// — so they skip it. The affine-proof walk and the teardown must SEE it: their question is
// what evidence is about to be destroyed with the consumer that retains it, and a record
// they cannot attribute is still evidence they may not destroy unread. Dropping it here
// would have made the teardown silently destroy an affine PUBREC proof it exists to secure.
//
// refused is the count, for the diagnostic a caller emits to an operator.
func (sess *mqttSession) scanPubRelRecords(pubRelSubject string) (records []mqttStoredPubRel, refused int, ok bool) {
	return sess.scanPubRelRecordsCharged(pubRelSubject, nil)
}

// pubRelScanHooked reports whether a fixture stages the PUBREL scan's answer.
func (sess *mqttSession) pubRelScanHooked() bool {
	if sess.asm == nil {
		return false
	}
	sess.asm.mu.RLock()
	defer sess.asm.mu.RUnlock()
	return sess.asm.testInflightPubRelScan != nil
}

// scanPubRelRecordsCharged is scanPubRelRecords with a per-record CHARGE, for the one caller that
// runs under a bounded budget: the recovery pass.
//
// charge is called before each load and reports whether the scan may continue. Exhausting it
// returns ok=FALSE — the same disposition as a scan that could not be read in full, and the
// correct one: a partial walk of the stored PUBRELs establishes nothing about the proofs they
// carry, and a caller that treated it as complete would secure some proofs and destroy the rest.
// nil means unbounded, which is every production teardown.
func (sess *mqttSession) scanPubRelRecordsCharged(pubRelSubject string,
	charge func() bool) (records []mqttStoredPubRel, refused int, ok bool) {
	if sess.asm != nil {
		sess.asm.mu.RLock()
		hook := sess.asm.testInflightPubRelScan
		sess.asm.mu.RUnlock()
		if hook != nil {
			return hook(pubRelSubject)
		}
	}
	if pubRelSubject == _EMPTY_ {
		return nil, 0, true
	}
	for seq := uint64(1); ; {
		if charge != nil && !charge() {
			// INCOMPLETE, and reported as such rather than as an empty tail.
			return records, refused, false
		}
		smsg, err := sess.jsa.loadNextMsgFromSeq(mqttOutStreamName, pubRelSubject, seq)
		if err != nil {
			if isErrorOtherThan(err, JSNoMessageFoundErr) {
				return records, refused, false
			}
			return records, refused, true
		}
		seq = smsg.Sequence + 1
		// Decoded as ONE shape rather than header by header: a record only some of whose
		// headers are legal is evidence of nothing to any caller that would act on it.
		// See mqttDecodeStoredPubRel.
		//
		// The verdict TRAVELS with the record rather than removing it, and `ok` stays true
		// either way — conflating a per-record refusal with an unreadable SCAN would skip
		// drains that have nothing wrong with them.
		shape, derr := mqttDecodeStoredPubRel(smsg.Header)
		if derr != nil {
			refused++
		}
		records = append(records, mqttStoredPubRel{
			seq: smsg.Sequence, pi: shape.pi, srcDur: shape.srcDur, srcSeq: shape.srcSeq,
			affRef: shape.affRef, owner: shape.owner, shapeErr: derr,
		})
	}
}

func (sess *mqttSession) recoverDrainPubRels(c *client) map[string]bool {
	// The deciding connection's entitlement, read before any session lock: a removal this
	// transaction marks is that connection's decision (issue #107 7c-lc).
	removalEnt, _ := c.outboundEntitlement()
	sess.mu.Lock()
	type claim struct {
		d          *mqttDrain
		seq        uint64
		pi         uint16
		attempt    uint64
		ownerNonce string
	}
	var claims []claim
	// Durables whose past-PUBREC intent cannot be attributed at all. They are SKIPPED
	// rather than claimed: see the branch below.
	skipUnattributable := map[string]bool{}
	for _, d := range sess.drains {
		if !sess.drainOwesPubRelLocked(d) {
			continue
		}
		for seq, st := range d.seqs {
			// Only a sequence whose INTENT is recorded is past PUBREC. One without
			// it provably never got a durable PUBREC, so its payload is redelivered
			// with DUP and the client re-PUBRECs ([MQTT-4.3.3]) — the ordinary
			// failover-before-PUBREC path, which completes rather than stalls.
			if !st.claimed || !st.intent {
				continue
			}
			if st.pi == 0 || st.ownerUnusable {
				// Past PUBREC and UNATTRIBUTABLE. It cannot join the claims below —
				// there is no identifier to compare a record against, and no identity to
				// recreate one under — but it must not be silently absent either: this
				// drain's durable goes into the SKIP set, so recoverDrains does not
				// restore source interest for it and the payload of an exchange the
				// client has already answered is never redelivered. The claim stays,
				// so the source is never acknowledged either.
				skipUnattributable[d.cc.Durable] = true
				continue
			}
			claims = append(claims, claim{d, seq, st.pi, st.attempt, st.ownerNonce})
		}
	}
	pubRelSubject := sess.pubRelSubject
	idHash := sess.idHash
	gen := sess.gen
	sess.mu.Unlock()
	if len(claims) == 0 {
		// Still return the skip set: an unattributable intent with no other claim beside
		// it is exactly the case where returning nil would let source interest be
		// restored for it.
		if len(skipUnattributable) == 0 {
			return nil
		}
		return skipUnattributable
	}

	// Index every PUBREL record still on this session's subject by the source it
	// names. An unreadable scan is never evidence of absence.
	records, refused, scanned := sess.scanPubRelRecords(pubRelSubject)
	if !scanned {
		c.Errorf("MQTT: unable to scan the PUBREL records of client %q", sess.id)
	}
	if refused > 0 {
		c.Warnf("MQTT: ignoring %d stored PUBREL record(s) of client %q whose shape this broker "+
			"does not write: they are never transmitted, never acknowledged and reserve no "+
			"identifier; remove them from the %s stream", refused, sess.id, mqttOutStreamName)
	}
	// Indexed by SOURCE, but carrying the record's exchange identity, because the source
	// key alone cannot answer the question this index is used for. Two records can name one
	// source — a superseded broker's late store is a supported shape — and only one of them
	// belongs to the exchange the intent is about.
	type foundRel struct {
		seq   uint64
		pi    uint16
		owner mqttPubRelOwner
	}
	found := make(map[string]foundRel, len(records))
	key := mqttPubRelSourceKey
	for _, r := range records {
		if r.shapeErr != nil {
			// Nothing may be DERIVED from an unsupported record. Left in the index it
			// would satisfy an intent, finalize the claim and let the source be
			// acknowledged; skipped, the exchange recreates its own record under its own
			// identity and identifier, and the stray one is left for the operator or
			// generation cleanup.
			continue
		}
		found[key(r.srcDur, r.srcSeq)] = foundRel{seq: r.seq, pi: r.pi, owner: r.owner}
	}

	skip := skipUnattributable
	if !scanned {
		for _, cl := range claims {
			skip[cl.d.cc.Durable] = true
		}
		return skip
	}

	var confirmed []claim
	for _, cl := range claims {
		// THE INTENT IS DURABLE EVIDENCE OF A PUBREC, and an ordinary owner slot's EXCHANGE may
		// not have recorded it: the drained PUBREC persists this intent before its exchange
		// advance, and a crash can land between. Record it through the one PUBREC arrow BEFORE
		// the confirmation or the recreate below lets a PUBREL reach the client, or that PUBREL's
		// PUBCOMP could never end the exchange. Unresolved: this drain is not restored on this
		// resume, exactly as a failed recreate is, and nothing is recreated over an unrecorded
		// PUBREC.
		if !sess.recordDrainIntentPubRec(idHash, gen, cl.pi, cl.ownerNonce, cl.d.cc.Durable, cl.seq) {
			c.Warnf("MQTT: withholding drained sequence %v of client %q: the PUBREC its intent records could "+
				"not be recorded on its exchange yet", cl.seq, sess.id)
			skip[cl.d.cc.Durable] = true
			continue
		}
		if fr, ok := found[key(cl.d.cc.Durable, cl.seq)]; ok {
			// Intent present, record present — but "present" is not enough. The record
			// must belong to THIS EXCHANGE, proven by an exact owner-identity match
			// against the identity the intent persisted.
			//
			// Matching on the source alone was the defect a holistic review found: a
			// record naming the right source but a different exchange, or one whose owner
			// header is absent or malformed, would satisfy the intent and finalize the
			// drain claim — acknowledging a source on the strength of evidence belonging
			// to someone else. A mismatch is treated as NO record, which is the safe
			// reading: the recreate below stores the exchange's own record under its own
			// identity, and the stray one is left for the operator or generation cleanup.
			// The IDENTIFIER is part of that proof, and leaving it out was a second
			// defect of the same kind. The scan parses each record's packet identifier;
			// discarding it let a record with the right source and the right owner but a
			// FOREIGN identifier confirm the intent, after which the delivery path would
			// send a PUBREL under that other identifier — or withhold one entirely — while
			// this exchange's source was acknowledged and its evidence removed. The
			// intent persisted the identifier the client is waiting on, so an exact match
			// is required.
			if fr.owner.valid() && mqttValidInflightNonce(cl.ownerNonce) &&
				fr.owner.Nonce == cl.ownerNonce && fr.pi == cl.pi {
				// The exchange is past PUBREC and its own PUBREL exists. The callback
				// will forward it; the claim is finalized here rather than waiting on
				// that asynchronous delivery.
				confirmed = append(confirmed, cl)
				continue
			}
			c.Warnf("MQTT: the PUBREL found for drained sequence %v of client %q does not belong to "+
				"this exchange (owner state %v, identifier %d, expected %d); recreating this "+
				"exchange's own record", cl.seq, sess.id, fr.owner.State, fr.pi, cl.pi)
		}
		// Intent present, NO record: the store never landed (skipped for lack of
		// interest, say) or the record was deleted. Recreate it under the recorded
		// identifier so the client completes its ORIGINAL exchange.
		//
		// An intent that is still present also proves the exchange was not
		// finalized — the callback removes claim and intent before forwarding — so a
		// missing record can never mean "already completed".
		if err := sess.recreateDrainPubRel(c, idHash, pubRelSubject, cl.d, cl.seq, cl.pi, cl.attempt, cl.ownerNonce); err != nil {
			c.Errorf("MQTT: unable to recreate the PUBREL for drained sequence %v of client %q: %v", cl.seq, sess.id, err)
			skip[cl.d.cc.Durable] = true
			continue
		}
		confirmed = append(confirmed, cl)
	}

	if len(confirmed) == 0 {
		return skip
	}
	// One transaction for the batch: every confirmed claim is removed together, and
	// the fence opens before the first removal (I8).
	tok := sess.beginRecordTx()
	sess.mu.Lock()
	// The sequences this batch is removing, per drain, so the eligibility gate can discount
	// exactly them and nothing else.
	removing := make(map[*mqttDrain]map[uint64]bool, len(confirmed))
	for _, cl := range confirmed {
		if st := cl.d.seqs[cl.seq]; st != nil {
			st.phase = drainPubRelConfirmed
			// Guard set WITH the release; see recoverDrains.
			st.claimed = false
			st.unclaimUnconfirmed = true
		}
		if removing[cl.d] == nil {
			removing[cl.d] = make(map[uint64]bool, 1)
		}
		removing[cl.d][cl.seq] = true
	}
	// THIS save carries the omission for any drain the batch empties, for the same reason
	// ordinary finalization's does: a second save afterwards would run after the sources
	// have been acked, with no retry left, and the landed continuation's own retirement
	// would find an unmarked drain and decline. Marked here, undone below on a definite
	// failure.
	marked := make([]*mqttDrain, 0, len(removing))
	for d, seqs := range removing {
		if sess.markRemovalIfEligibleLocked(d, seqs, removalEnt) {
			marked = append(marked, d)
		}
	}
	sess.mu.Unlock()

	outcome, err := sess.saveClassified(tok)
	switch outcome {
	case saveLanded:
		sess.mu.Lock()
		for _, cl := range confirmed {
			if st := cl.d.seqs[cl.seq]; st != nil {
				st.unclaimUnconfirmed = false
			}
		}
		sess.mu.Unlock()
	case saveDefinitelyFailed:
		// Nothing landed: restore every claim, inside the transaction, and take back the
		// omissions this attempt marked — the references stand.
		sess.mu.Lock()
		for _, cl := range confirmed {
			if st := cl.d.seqs[cl.seq]; st != nil {
				st.claimed = true
				st.unclaimUnconfirmed = false
			}
		}
		for _, d := range marked {
			sess.clearRemovalMarkLocked(d)
		}
		sess.mu.Unlock()
	case saveMaybeLanded:
		// May be durable: keep the removals — the guards are already set — and let the
		// resolver settle them by re-attempting these exact bytes.
		batch := confirmed
		sess.retainOnLanded(
			func(recordTx) {
				// Proven durable: clear the markers and discharge the acks and
				// teardowns the batch withheld for want of proof.
				for _, cl := range batch {
					sess.mu.Lock()
					var ack string
					if st := cl.d.seqs[cl.seq]; st != nil {
						st.unclaimUnconfirmed = false
						ack = st.ack
					}
					sess.mu.Unlock()
					if ack != _EMPTY_ {
						_, _ = sess.submitSourceAck(ack, false, nil)
					}
					sess.finishDrainIfEmptyInTx(c, cl.d)
				}
			},
		)
	}
	if terr := sess.endRecordTx(tok); terr != nil {
		c.Errorf("MQTT: %v", terr)
	}
	if err != nil {
		// Withhold interest either way: an ambiguous batch keeps its removals (the
		// record may hold them) but must not be acked or delivered from until the
		// session resolves.
		sess.mu.Lock()
		for _, cl := range confirmed {
			skip[cl.d.cc.Durable] = true
		}
		sess.mu.Unlock()
		c.Errorf("MQTT: unable to persist the PUBREL recovery of client %q: %v", sess.id, err)
		if outcome == saveMaybeLanded {
			sess.resolveUncertainNow(c)
		}
		return skip
	}
	// Persisted: the sources may now be acked, and any emptied drain torn down.
	for _, cl := range confirmed {
		sess.mu.Lock()
		var ack string
		if st := cl.d.seqs[cl.seq]; st != nil {
			ack = st.ack
		}
		sess.mu.Unlock()
		if ack != _EMPTY_ {
			_, _ = sess.submitSourceAck(ack, false, nil)
		}
		sess.finishDrainIfEmpty(c, cl.d)
	}
	return skip
}

// recordDrainIntentPubRec records, on an ORDINARY owner slot still at publish, the PUBREC a drain
// intent proves, and reports whether the drain may proceed: true when the PUBREC is recorded, the
// slot is already past PUBREC, the slot is a slot-only class, or no slot of this exchange stands
// (the drain's own checks decide that case, unchanged); false only when an ordinary exchange's
// PUBREC could not be recorded.
//
// The slot must be the intent's exchange: its nonce, identifier and source. A slot naming another
// exchange is not evidence about this one and is left alone.
//
// No lock held on entry.
func (sess *mqttSession) recordDrainIntentPubRec(idHash, gen string, pi uint16, ownerNonce, dur string, sseq uint64) bool {
	if sess.asm == nil || pi == 0 {
		return true
	}
	subject := mqttInflightSubject(idHash, gen, pi)
	cur, smsg, err := sess.asm.loadInflightRecord(subject)
	switch {
	case err != nil || (smsg != nil && cur == nil):
		return false
	case smsg == nil:
		return true
	case cur.Nonce != ownerNonce || cur.Dur != dur || cur.Seq != sseq || cur.PI != pi:
		return true
	case cur.State != mqttInflightPublish || mqttDurIsSlotOnlyClass(cur.Dur):
		return true
	}
	ref := mqttSlotRefFromRecord(subject, smsg.Sequence, cur)
	if ref == nil {
		return false
	}
	return sess.recordRecoveredPubRec(*ref) == mqttRecoveredPubRecRecorded
}

// recreateDrainPubRel re-stores a PUBREL the record owes but the stream does not
// have, and VERIFIES it is really there.
//
// Two rules are load-bearing. The PUBREL durable must already exist — $MQTT_out is
// interest-retained, so a store with no consumer returns success and keeps
// nothing, and finalizing on that response would ack the source and leave the
// client waiting forever. And presence is checked at the RETURNED SEQUENCE rather
// than inferred from the response: a deduplication hit stores nothing, and a
// no-interest skip is an unflagged success. A record found absent bumps the
// attempt (a fresh deduplication identity) and retries.
//
// No lock held on entry.
// ownerNonce is the exchange identity from the PERSISTED INTENT, and it is not optional:
// the recreated record must name the same exchange the durable owner slot does, so minting
// a fresh one here would produce a record no slot authorizes and which therefore could
// never act. An intent that carries no valid nonce is an unsupported persisted shape and
// is refused by the caller before reaching here.
func (sess *mqttSession) recreateDrainPubRel(c *client, idHash, pubRelSubject string, d *mqttDrain, sseq uint64, pi uint16, attempt uint64, ownerNonce string) error {
	if !mqttValidInflightNonce(ownerNonce) {
		return errMQTTDrainPubRelUnverified
	}
	for i := 0; i < mqttDrainPubRelAttempts; i++ {
		msgId := mqttPubRelMsgId(idHash, d.cc.Durable, sseq, attempt)
		// No affine reference: a DRAINED source is a plain QoS 2 consumer's, never a
		// shared group's affine copy, so there is no assignment for it to name.
		natsMsg, headerLen := mqttNewCorrelatedPubRel(pi, ownerNonce, d.cc.Durable, sseq, msgId, _EMPTY_, _EMPTY_)
		resp, err := sess.jsa.storeMsg(pubRelSubject, headerLen, natsMsg)
		if err != nil {
			return err
		}
		if resp != nil && resp.Duplicate {
			// Diagnostic only: a deduplication hit is flagged, but a no-interest skip
			// is not, so the presence check below runs either way.
			c.Debugf("MQTT: the PUBREL recreate for sequence %v was deduplicated; verifying", sseq)
		}
		// Presence at the returned sequence is the ONLY proof (I12).
		if resp != nil && resp.Sequence > 0 {
			if smsg, lerr := sess.jsa.loadMsg(mqttOutStreamName, resp.Sequence); lerr == nil && smsg != nil {
				// The owner identity is verified alongside the correlation. A record at
				// this sequence naming the right source but a DIFFERENT exchange is not
				// the record this intent owes — it is another exchange's, and accepting
				// it would let the drain finalize against evidence the owner slot does
				// not authorize.
				// Through the one decoder, so this verification is at least as strict
				// as every reader that will act on the record afterwards — including
				// the IDENTIFIER, which is what the client is waiting on.
				shape, derr := mqttDecodeStoredPubRel(smsg.Header)
				if derr == nil && shape.srcDur == d.cc.Durable && shape.srcSeq == sseq &&
					shape.owner.Nonce == ownerNonce && shape.pi == pi {
					return nil
				}
			}
		}
		next, berr := sess.bumpDrainPubRelAttempt(c, d, sseq)
		if berr != nil {
			return berr
		}
		attempt = next
	}
	return errMQTTDrainPubRelUnverified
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
// mqttDrainHold is WHY a drain owns its sid exclusively. Any value other than
// mqttDrainNotHeld means held; the reason exists to tell the two apart in a log line,
// never to let a caller act on one and not the other.
type mqttDrainHold uint8

const (
	mqttDrainNotHeld mqttDrainHold = iota
	// mqttDrainHeldUnusableIdentity: a past-PUBREC intent carrying no usable exchange
	// identity. Nothing may act on it and nothing may take its place, so it is released
	// only when an operator removes the record.
	mqttDrainHeldUnusableIdentity
	// mqttDrainHeldPastPubRecIntent: the drain carries a past-PUBREC intent. Released
	// when the drain is RETIRED — see mqttDrain.retirable and the two sweeps.
	mqttDrainHeldPastPubRecIntent
	// mqttDrainHeldRemovalOutstanding: an owned retirement transition has marked this
	// drain's reference for omission and its save has not been proven either way. The
	// omission may already be durable, so REUSING this durable is the one thing the
	// ambiguous window must not allow: an adoption there would leave a live consumer whose
	// durable no record names, and a sibling sweep acts on exactly that. A definite failure
	// clears the mark and the filter is servable again.
	mqttDrainHeldRemovalOutstanding
	// mqttDrainHeldReleaseOutstanding: a claimed delivery's register release is outstanding (a
	// proven-unsent discard handed it to the finalizer, or a release request stands). An adoption
	// would take the claim, and with it the finalizer's lookup, so the register would outlive
	// every owner. Released when the claim's removal lands.
	mqttDrainHeldReleaseOutstanding
)

// reason renders the hold for the two refusal messages. It is load-bearing rather than
// decoration: before issue #96 both sites said "an unusable exchange identity ... remove that
// record to restore the filter" for EVERY refusal, which for an ordinary past-PUBREC intent
// is false twice over — the identity is usable, and the release is the drain's own
// retirement rather than an operator.
func (h mqttDrainHold) reason() string {
	switch h {
	case mqttDrainHeldUnusableIdentity:
		return "is past PUBREC with an unusable exchange identity, so nothing may act on it " +
			"and nothing may take its place; remove that record to restore the filter"
	case mqttDrainHeldPastPubRecIntent:
		// Deliberately does NOT promise release "once that exchange completes". The hold is
		// unqualified, so it also covers an intent whose own exchange is already finalized
		// while another sequence on the same drain is still outstanding — and there the
		// named exchange owes nothing and completing it releases nothing. What actually
		// frees the sid is the DRAIN being retired, so that is what the operator is told.
		return "carries past-PUBREC evidence that adoption would erase, letting the source " +
			"be sent again; the filter stays held until that drain is retired"
	case mqttDrainHeldRemovalOutstanding:
		return "has an outstanding reference-removal write, so its durable may already be " +
			"unreferenced and must not be reused; the filter is servable again once that " +
			"write is resolved"
	case mqttDrainHeldReleaseOutstanding:
		return "has a claimed delivery whose in-flight register release is outstanding; the " +
			"filter is servable again once that release and the claim's removal land"
	}
	return _EMPTY_
}

// drainSidHoldLocked reports whether a drain under sid holds evidence no subscription cycle
// may take, and why.
//
// This is the PROPERTY three review rounds converged on, and stating it once is the point.
// Each round found the same bypass one subscription cycle further out — adoption erased the
// quarantine, then a second UNSUBSCRIBE took its sid, then the dual drain-and-consumer state
// it left was lossy under fork repair. Each was a symptom of the same thing: the quarantine
// did not OWN its sid exclusively. So it does now, and every path that would occupy or
// provision under that sid asks this one question rather than re-deriving the condition.
//
// issue #96 WIDENED it from the unusable-identity case to EVERY past-PUBREC intent, and the
// predicate is deliberately unqualified — no claim flag joins it. Two narrower shapes were
// tried and both were refuted, so neither may come back:
//
//   - `intent && (claimed || unclaimUnconfirmed)`, per sequence. finalizeDrainDelivery
//     clears unclaimUnconfirmed in its saveLanded arm BEFORE sending the source
//     acknowledgement, and that send is fire-and-forget. So a finalized intent whose source
//     ack was lost was adoptable, and the live path cannot rebuild the suppression: PUBREC
//     already removed the source's cpending link, so the re-offer allocates a DIFFERENT
//     identifier and sends the payload of an exchange the client has answered.
//   - The same test hoisted to drain level — an intent anywhere plus any outstanding
//     sequence. It fails at the LAST outstanding sequence: the claim removal lands, the
//     guard clears, endRecordTx releases before the ack and the teardown, and a
//     re-SUBSCRIBE in that gap sees nothing outstanding. Those flags describe claim-removal
//     DURABILITY, not whether the retained consumer can still re-offer.
//
// What the hold establishes is exactly one thing: while an intent-bearing drain exists, no
// adoption and no destructive fork-repair row can erase that intent. It is deliberately NOT
// the claim that nothing can re-offer the source. What excludes a re-offer is retirement's
// own delivery barrier and its classified disposal (see retireDrainLocked and
// disposeRetiredDrainConsumer), which are a separate mechanism from this hold; issue #96 does
// not supply them. What remains is stated in docs/CONFORMANCE.md: disposal is confirmed for
// this session object, but an indeterminate delete is reclaimed by the orphan sweep rather
// than retried, and a fork sibling can rebuild the drain on a fresh object.
//
// Session lock held on entry.
func (sess *mqttSession) drainSidHoldLocked(sid string) mqttDrainHold {
	d := sess.drains[sid]
	if d == nil {
		return mqttDrainNotHeld
	}
	if d.removalMarked {
		// Ranked above the per-sequence holds: this one is about the DURABLE being
		// unreferenced rather than about an exchange, so no sequence state can clear it.
		return mqttDrainHeldRemovalOutstanding
	}
	hold := mqttDrainNotHeld
	for _, st := range d.seqs {
		if st == nil {
			continue
		}
		if st.ownerUnusable {
			// The stronger condition, and the one naming an operator action, so it wins
			// outright rather than depending on map traversal order.
			return mqttDrainHeldUnusableIdentity
		}
		if st.intent {
			hold = mqttDrainHeldPastPubRecIntent
		}
		if (st.disposing || st.rel != nil) && hold == mqttDrainNotHeld {
			hold = mqttDrainHeldReleaseOutstanding
		}
	}
	return hold
}

// retirable reports whether a drain owes nothing further, so retiring it takes
// nothing with it.
//
// DURABLY empty, not merely unclaimed, and the difference is the whole reason this is not
// claimedCount() == 0. claimedCount counts st.claimed alone, so a sequence mid-saveMaybeLanded
// — claimed already false, unclaimUnconfirmed still true — reads as gone while the RECORD may
// still carry its claim. Retiring there would tear down the durable on a removal whose
// outcome is unknown, which is I1 read backwards.
//
// sess.mu must be held.
func (d *mqttDrain) retirable() bool {
	return d.retirableExcept(nil)
}

// retirableExcept is retirable() with the sequences THIS attempt is removing treated as
// already gone.
//
// It exists because the owning transition has to decide, before its own save, whether that
// save may also carry the omission — and by then it has already set unclaimUnconfirmed on
// the claim it is removing, which retirable() rejects. Calling the plain predicate there
// always answers "not retirable", so the pre-save mark would never be set and no ordinary
// drain would ever be retired.
//
// Every OTHER guard is kept: a different claim, or a different sequence whose removal is
// still unconfirmed, still refuses. Only this attempt's own removals are discounted, and
// only because the same save that clears them is the one being classified.
func (d *mqttDrain) retirableExcept(removing map[uint64]bool) bool {
	for seq, st := range d.seqs {
		if st == nil {
			continue
		}
		// AN OUTSTANDING RELEASE OVERRIDES THE REMOVAL DISCOUNT, and it is checked
		// BEFORE the discount rather than after (L4, issue #100).
		//
		// The discount exists because the save clearing a claim is the same save being
		// classified, so counting that claim would refuse every ordinary retirement. A
		// pending RELEASE is not that: it is work this drain still owes against a
		// specific exchange, and it does not go away because the claim it arrived with
		// is being removed in the same transaction. Discounting it would let the drain
		// be retired — and a sibling sweep then delete its durable — with a release
		// request that nothing will ever settle.
		if st.rel.valid() {
			return false
		}
		if removing[seq] {
			continue
		}
		if st.claimed || st.unclaimUnconfirmed {
			return false
		}
	}
	return true
}

// markRemovalIfEligibleLocked decides whether this attempt's save may also OMIT the drain's
// reference, and marks the object if so. It reports whether it marked.
//
// Two conditions, and the second is the one a claim count cannot see:
//
//   - the drain owes nothing once this attempt's own removals are discounted; and
//   - no unresolved reservation restricts this durable, so "owes nothing" is a fact rather
//     than an inference from an incomplete view.
//
// Skipping the second is a cross-broker loss, not a local untidiness: once a save has
// omitted the entry, a sibling's orphan sweep may delete the durable, and declining to
// retire locally afterwards does not reach that sweep.
//
// Where it does not mark, the caller's save still proceeds and simply RETAINS the empty
// reference; retirement is owed later, through the already-empty transition.
//
// sess.mu must be held.
func (sess *mqttSession) markRemovalIfEligibleLocked(d *mqttDrain, removing map[uint64]bool, ent mqttOutboundEntitlement) bool {
	if d == nil || d.cc == nil || d.retired || d.removalMarked {
		return false
	}
	if !d.retirableExcept(removing) {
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
// available. A drain carrying noLocal=true, an unclaimed pending message from this
// session, and a re-SUBSCRIBE asking noLocal=false is enough — the callback acks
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

func (sess *mqttSession) adoptDrainLocked(sid string) bool {
	d := sess.drains[sid]
	if d == nil {
		return false
	}
	// A HELD sequence REFUSES adoption, and a review found why that matters: this is
	// reached by any ordinary QoS>0 re-SUBSCRIBE (and again by fork repair), and it removes
	// the drain from both maps and turns its consumer back into a plain membership. That
	// erased the intent by routine client behaviour — a successful save then omits it
	// entirely, so a stored PUBREL could take the ordinary non-drain path while the
	// unacknowledged source, no longer suppressed by any drain, is re-offered at AckWait and
	// sent as a FRESH PUBLISH of an exchange the client has already answered (issue #96).
	//
	// Refusing keeps the drain, its consumer and its persisted intent exactly where they
	// are. The caller reads false as "no drain to adopt" and provisions afresh, which is
	// what it already does for a filter that never had one — so the refusal costs a
	// consumer, not correctness.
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
// must be able to serialize the drain's own claims and to confirm that the retention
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
// and serializing its claims would name a durable this session no longer holds under that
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
	// cancels are the tombstones the FALLBACK arm produced — a candidate stageDrain
	// refused, whose registrations are voided into this same record. They join the
	// packet's own staged cancellations.
	cancels []mqttRegCancellation
	// voided are the transmitted-register verdicts that fallback recorded, so a rollback
	// can withdraw them exactly as it withdraws a staging's.
	voided []string
}

// mqttConvertedDrain pairs a converted drain with the delivery subscription its STAGING
// recorded. The pointer is the identity the completion reopens against: reopening whatever
// currently occupies the deliver subject would be a write against an object another owner
// installed, and the drain maps cannot answer that question — they key on the durable, not
// on the subscription.
type mqttConvertedDrain struct {
	d *mqttDrain
	// sub is what stageDeferredDeleteLocked closed. nil when there was nothing to close —
	// including the case where the subscription was ALREADY closed — and that is not an
	// invitation to reopen whatever is installed instead: the completion requires exact
	// equality, so a nil capture reopens nothing.
	sub *subscription
}

func (conv mqttDowngradeConversion) any() bool {
	return len(conv.drains) > 0 || len(conv.cancels) > 0 || len(conv.voided) > 0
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
// marker is not drained) and re-installs only the
// cancellations it discovered itself in cpending. Two kinds of live marker are therefore
// invisible to it and would be destroyed:
//
//   - one this packet's own staging cancelled, whose sequence is already out of cpending;
//   - one for a delivery withheld at the in-flight CAP, which never had a registration at
//     all. HEAD's downgrade teardown performs no I5 drop, so losing this one would be a
//     regression introduced by the conversion rather than an inherited drain behavior.
//
// A marker is what lets a freed slot NAK that delivery forward rather than leave it to
// AckWait (DUP is not its concern: since issue #76 it is the entry's transmitted bit). Every
// live marker names an unmapped source, and stageDrain maps nothing, so the re-install can
// never stand beside a sequence the drain enrolled (issue #162). So the durable's LIVE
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
		// references, so the filter would pass every marker anyway. A marker's late tag rides
		// with it, so a re-install does not forget that its origin's drain owes the NAK
		// (handOffLateMarkersLocked).
		marks := make(map[mqttDeferredKey]string)
		lateTags := make(map[mqttDeferredKey]mqttLateMarker)
		for k, v := range sess.deferred {
			if k.jsDur == dd.cc.Durable {
				marks[k] = v
				if t, ok := sess.deferredLate[k]; ok {
					lateTags[k] = t
				}
			}
		}
		// c.mu inside sess.mu is the order closeSharedDeliveryLocked already uses. The
		// subscription is still installed and still closed; stageDrain reads this
		// packet's PRE-downgrade terms off it, which are the terms the drain owes.
		c.mu.Lock()
		sub := c.subs[dd.cc.DeliverSubject]
		c.mu.Unlock()

		staged := sess.stageDrain(dd.sid, dd.cc, sub, mqttLicenceOf(c))

		for k, v := range marks {
			if sess.recordWithheldAttemptLocked(k.jsDur, k.sseq, v, mqttOfferOrigin{}) == mqttWithheldRecorded {
				if t, ok := lateTags[k]; ok {
					if sess.deferredLate == nil {
						sess.deferredLate = make(map[mqttDeferredKey]mqttLateMarker)
					}
					sess.deferredLate[k] = t
				}
			}
		}
		if !staged {
			// Nothing provably started, or a held drain owns this sid. The ordinary
			// destructive teardown stands, and its transmitted-register verdicts belong
			// in THIS record — the one that removes the membership.
			cancels, voided := sess.voidRegistrationsLocked(dd.cc.Durable, mqttLicenceOf(c))
			conv.cancels = append(conv.cancels, cancels...)
			conv.voided = append(conv.voided, voided...)
			dd.voided = append(dd.voided, voided...)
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
		// message is forwarded at all, and for a claimed sequence that decision was taken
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
// It deliberately does NOT secure the cancellation tombstones. That matches the path it
// replaces — the inline arm secures them through the packet's own
// secureRegCancellationsClassified and the ambiguous arm already returns before it — and it
// is what keeps this continuation unable to re-arm uncertainty: securing them can reach
// proveVoidedRegs, which saves. What discharges them instead is the record itself, which
// already carries the nonces: the landed credit releases settled reservations, a late store
// settling takes confirmInflightRegister's cancelled branch, and recoverInflightRegisters
// reaps a surviving nonce on resume.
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
	withdrawn := sess.commitDrains()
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
	// The withdrawn never-transmitted pairs (N-7.7), deleted now that the save carrying
	// their verdicts is confirmed. Stream-only ladder: the record already holds the nonces,
	// and this continuation must not save (see above).
	sess.voidRegistersOnStream(c, withdrawn, mqttLicenceOf(c))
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
// REACHABLE, and the barrier does not prevent it — a claim to the contrary was made here
// and refuted. mqttSubsBarrier.wait blocks only until every SUBSCRIBE *in flight when it
// sampled the barrier* finishes, and SUBSCRIBEs entering afterwards are deliberately not
// waited for. So a publisher that sampled the barrier before this packet started is never
// blocked by it, and its store can land after the packet's first occurrence creates its
// DeliverNew consumer — giving that consumer a transmitted delivery for a later occurrence
// to convert. TestMQTTQoS0DowngradeRollbackReleasesAPacketCreatedDurable forces exactly
// that schedule and fails without this call.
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
