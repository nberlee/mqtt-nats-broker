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

package mqtt

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"
)

// Restoring a retained exchange on resume (issue #107 7c).
//
// A retained register is dispatched by the resume's walk BEFORE every ordinary-source route: the
// source cache, the source grouping, the drain grouping and the source mappings never see it. The
// inventory gate still applies (the exchange must be one the generation's inventory reached), and
// the exchange is then read FRESH, with its sequence — the census is built once outside the
// reclassify loop and keeps no sequence, so it decides membership only.
//
//   - publish: the copy must be READY, admitted to this exchange, and agree on payload and digest;
//     its chunks are read and VERIFIED NOW, before any acquisition, and the bytes are held on the
//     restored entry, so the post-CONNACK replay never reads material. The marker decides first
//     send (present) versus possibly sent (absent: DUP 1).
//   - pubrel_ready: the canonical PUBREL must stand at the register's subject with its identity.
//   - delivery_abandoned: the exchange must read DeliveryAbandoned with the RETAINED arm of its
//     fact, bound to this register's allocation, acquisition and copy. The ACK-only identity is
//     installed and nothing is replayed; no material is read, so none needs to survive.
//   - publish_terminal / pubrel_terminal: the exchange ended; its cleanup is continued.
//   - a cancellation tombstone over an ended exchange (a withdrawal whose delete did not land):
//     the register is consumed, as a terminal one is.
//
// A material failure is RECLASSIFIED before it withholds: missing or corrupt material is also what a
// legitimate reclamation looks like when the exchange ended concurrently on another broker. So the
// register and the exchange are re-read; if either MOVED the pass reclassifies and the next pass
// dispatches on the fresh phase; if both are unchanged the exchange still needs its PUBLISH and its
// material is genuinely unusable: withheld, deterministically.

// mqttRecoveredRetainedKind is what the walk decided for one retained register.
type mqttRecoveredRetainedKind uint8

const (
	mqttRecoveredRetainedPublish mqttRecoveredRetainedKind = iota + 1
	mqttRecoveredRetainedPubRel
	mqttRecoveredRetainedTerminal
	mqttRecoveredRetainedAbandoned
	// mqttRecoveredRetainedWithdrawn: OUR cancellation tombstone over an exchange that ended — a
	// withdrawal landed and its register's delete did not — consumed like a terminal register.
	mqttRecoveredRetainedWithdrawn
)

// mqttRecoveredRetained is one retained register the walk restores or continues.
type mqttRecoveredRetained struct {
	kind        mqttRecoveredRetainedKind
	subject     string
	seq         uint64
	rec         *mqttInflightRecord
	mat         *mqttReplayMaterial
	markerSeq   uint64
	transmitted bool
	// order is the entry's streamOrder: at PUBLISH the sequence of its exchange, which the admission
	// wrote and nothing rewrites before the PUBREC; past it the sequence of the canonical PUBREL.
	order uint64
}

// classifyRecoveredRetained decides one retained register. A *mqttRetainedQuarantineError
// QUARANTINES it (identifier reserved, nothing acts) — only on a POSITIVE store answer, named by its
// reason, that the exchange cannot be restored from (an absent or contradicting record, material
// that does not verify): the one exception to the ownership property (consult 107). errInflightReclassify asks the
// caller to re-run the pass. A read the store did not ANSWER refuses the resume instead: a
// quarantine owns nothing, so a failed read withheld here would leave the connected client its
// PUBREL or PUBLISH owed with no owner; refused before CONNACK, the reconnect classifies again
// with the records intact (consult 106).
//
// Session lock NOT held on entry.
func (sess *mqttSession) classifyRecoveredRetained(as *mqttAccountSessionManager, gen, subject string, seq uint64,
	rec *mqttInflightRecord) (*mqttRecoveredRetained, error) {

	jsa := sess.jsa
	if jsa == nil || as == nil {
		return nil, fmt.Errorf("the retained in-flight register on %q has no store to be classified against", subject)
	}
	epoch := as.sessStreamEpoch
	x, xSeq, xerr := jsa.loadOutboundExchange(sess.id, epoch, gen, rec.Lin)
	if xerr != nil && !mqttExchangeReadAbsent(xerr) {
		return nil, mqttRetainedRecoveryUnreadable(subject, "its exchange", xerr)
	}
	if xerr != nil || x == nil || x.PI != rec.PI {
		// The register is re-read first: a register that moved is a reclassification, not evidence.
		cur, smsg, lerr := as.loadInflightRecord(subject)
		switch {
		case lerr != nil:
			return nil, mqttRetainedRecoveryUnreadable(subject, "its register, re-read", lerr)
		case smsg == nil || cur == nil || smsg.Sequence != seq:
			return nil, errMQTTRetainedReclassify
		}
		return nil, mqttQuarantine("its exchange is absent or names another identifier")
	}
	// moved re-reads the pair: nil when both stand unchanged, a RETAINED reclassification when
	// either moved, and the resume's refusal when a re-read went unanswered — a failed read is
	// not a move, and a pass that kept "re-running" on it would end in the walk's conservative
	// success with this exchange owned by nothing.
	moved := func() error {
		cur, smsg, lerr := as.loadInflightRecord(subject)
		if lerr != nil {
			return mqttRetainedRecoveryUnreadable(subject, "its register, re-read", lerr)
		}
		if smsg == nil || cur == nil || smsg.Sequence != seq {
			return errMQTTRetainedReclassify
		}
		_, again, aerr := jsa.loadOutboundExchange(sess.id, epoch, gen, rec.Lin)
		if aerr != nil && !mqttExchangeReadAbsent(aerr) {
			return mqttRetainedRecoveryUnreadable(subject, "its exchange, re-read", aerr)
		}
		if aerr != nil || again != xSeq {
			return errMQTTRetainedReclassify
		}
		return nil
	}
	// quarantine is the ONLY way this classification reaches the exception: the pair is re-read
	// first, so an answer a concurrent advance produced (a PUBCOMP on another broker removing the
	// canonical, an ending) is a reclassification, never evidence (consult 107).
	quarantine := func(reason string) error {
		if err := moved(); err != nil {
			return err
		}
		return mqttQuarantine(reason)
	}
	if h := sess.testRetainedClassify.Load(); h != nil {
		(*h)(subject)
	}
	// THE ONE CONSISTENCY DEFINITION decides the pair (retainedPairVerdict); only the material and
	// the marker of a PUBLISH it would replay are checked here beyond it.
	agrees, relSeq, reason, verr := jsa.retainedPairVerdict(sess.id, epoch, gen, rec, x, mqttCanonicalRequired)
	switch {
	case verr != nil:
		return nil, mqttRetainedRecoveryUnreadable(subject, "its canonical PUBREL", verr)
	case !agrees:
		return nil, quarantine(reason)
	}
	rr := &mqttRecoveredRetained{subject: subject, seq: seq, rec: rec, order: relSeq}
	switch rec.State {
	case mqttInflightPublishTerminal, mqttInflightPubRelTerminal:
		rr.kind = mqttRecoveredRetainedTerminal
		return rr, nil
	case mqttInflightPubRelReady:
		rr.kind = mqttRecoveredRetainedPubRel
		return rr, nil
	case mqttInflightDeliveryAbandoned:
		rr.kind = mqttRecoveredRetainedAbandoned
		return rr, nil
	}
	// PUBLISH.
	if mqttExchangePhaseEnded(x.Phase) {
		rr.kind = mqttRecoveredRetainedWithdrawn // our withdrawal's tombstone over the ended exchange
		return rr, nil
	}
	mat, why, err := sess.loadReplayMaterial(epoch, gen, rec)
	switch {
	case err != nil:
		return nil, mqttRetainedRecoveryUnreadable(subject, why, err)
	case mat == nil:
		return nil, quarantine(why)
	}
	// GOOD MATERIAL IS NOT A FRESH PHASE. An answer landing on another broker after this pass's
	// reads — a PUBREC that moved the exchange past PUBLISH, or an ending — leaves the copy intact
	// (nothing reclaims a copy its exchange still needs), so verification alone would restore a
	// PUBLISH the client already answered. The pair is re-read once more: moved, the pass re-runs
	// and dispatches on the fresh phase.
	if err := moved(); err != nil {
		return nil, err
	}
	load := as.loadInflightMarker(mqttMarkerCallerStore, subject)
	switch {
	case load.kind == mqttInflightResponsePresent && load.marker != nil && load.marker.Nonce == rec.Nonce:
		// AN OUTPUT TOKEN BESIDE A STANDING MARKER IS A POSSIBLE SEND, as for an ordinary register
		// (mqttRecoveredOutputAuthority): the token's holder may still consume the marker and write.
		// The marker stays owed, for whoever sends next.
		rr.markerSeq, rr.transmitted = load.seq, mqttRecoveredOutputAuthority(rec)
	case load.kind == mqttInflightResponseAbsent:
		rr.transmitted = true
	case load.kind == mqttInflightResponseIndeterminate:
		return nil, mqttRetainedRecoveryUnreadable(subject, "its marker", errMQTTStoreUnreadable)
	default:
		return nil, quarantine("its marker belongs to another allocation")
	}
	rr.kind, rr.mat, rr.order = mqttRecoveredRetainedPublish, mat, xSeq
	return rr, nil
}

// loadReplayMaterial reads and verifies what a PUBLISH-phase self-contained register is resent from.
// An error is a read the store did not answer, and what names it; a nil material is the positive
// answer that none is usable, and what is the quarantine's reason.
//
// Session lock NOT held on entry.
func (sess *mqttSession) loadReplayMaterial(epoch, gen string, rec *mqttInflightRecord) (mat *mqttReplayMaterial, what string, err error) {
	if rec.bodySource() {
		b, berr := sess.jsa.loadDeliveryBody(epoch, sess.idHash, gen, rec.Lin, rec.Body)
		switch {
		case errors.Is(berr, errMQTTStoreUnreadable):
			return nil, "its stored message", berr
		case berr != nil || b.PI != rec.PI:
			// THE MESSAGE IS LOST AND THE EXCHANGE IS NOT: the entry is restored to be ended by what its
			// marker proves (retainedReplayVerdict), so the loss costs this message and nothing else.
			return &mqttReplayMaterial{digest: rec.Body}, _EMPTY_, nil
		}
		return &mqttReplayMaterial{body: b, digest: rec.Body}, _EMPTY_, nil
	}
	const unusable = "its copy is absent, contradicts the register, or does not verify"
	m, _, merr := sess.jsa.loadRetainedManifest(sess.id, epoch, gen, rec.Payload)
	switch {
	case errors.Is(merr, errMQTTStoreUnreadable):
		return nil, "its copy's manifest", merr
	case merr != nil || m.State != mqttManifestReady || m.Admitted != rec.Lin || m.AdmittedPI != rec.PI ||
		m.Digest != rec.Digest || m.QoS != rec.QoS:
		return nil, unusable, nil
	}
	data, verr := sess.jsa.verifyMaterial(m)
	switch {
	case errors.Is(verr, errMQTTStoreUnreadable):
		return nil, "its copy's material", verr
	case verr != nil:
		return nil, unusable, nil
	}
	return &mqttReplayMaterial{m: m, data: data}, _EMPTY_, nil
}

// installRecoveredRetainedLocked installs the restored retained entries, custody-gated exactly as
// an ordinary restoration (recoveryRestoreRefusedLocked), each adopting its own exclusion. It
// returns the subjects it could NOT give an owner: an exchange that reached installation is this
// generation's, live and classified restorable, so a refusal here — a conflicting resident or
// binding, a custody refusal, an unaddressable record — leaves it owned by nothing, and the resume
// refuses before CONNACK rather than accept that (recoverInflightRegisters, consult 106).
//
// Lock held on entry.
func (sess *mqttSession) installRecoveredRetainedLocked(census *mqttCustodyCensus, rrs []mqttRecoveredRetained) (unowned []string) {
	for i := range rrs {
		rr := &rrs[i]
		if rr.kind == mqttRecoveredRetainedTerminal || rr.kind == mqttRecoveredRetainedWithdrawn {
			continue // cleanup only: continueRecoveredRetainedTerminals owns it
		}
		if rr.kind == mqttRecoveredRetainedAbandoned {
			// CUSTODY BEFORE THE BINDING, on the same terms as every restored entry: a late PUBREC
			// installs this exchange's PUBREL entry, which custody must hold the lineage of, so an
			// inventory this resume could not decide seeds it provisionally. A complete census
			// that does not reach the exchange seeds nothing.
			sess.seedUndecidedRecoveredCustodyLocked(census, rr.rec)
			// The ACK-only identity, and a resident PUBLISH entry of this allocation removed: the
			// charge stays released, the identifier held by the ledger's abandoned exchange.
			if !sess.settleAbandonedDeliveryLocked(mqttDenyEvidence{Gen: sess.gen, Tenure: rr.rec.AbandonTenure,
				Subject: rr.subject, Nonce: rr.rec.Nonce, Lin: rr.rec.Lin, PI: rr.rec.PI,
				Reason: rr.rec.AbandonReason, Payload: rr.rec.Payload, Body: rr.rec.Body}, rr.rec) {
				unowned = append(unowned, rr.subject)
			}
			continue
		}
		slot := mqttSlotRefFromRecord(rr.subject, rr.seq, rr.rec)
		if slot == nil {
			unowned = append(unowned, rr.subject)
			continue
		}
		which := mqttPendingPublishMap
		if rr.kind == mqttRecoveredRetainedPubRel {
			which = mqttPendingPubRelMap
		}
		resident := sess.pendingMapLocked(which)[rr.rec.PI]
		// A FAST HOLD acts for nothing but still holds its identifier for a frame a binding consumed
		// (qos1_fast.go): it is another exchange's, never a reservation a restoration may replace.
		if resident != nil && (resident.acts() || resident.fastHold) {
			if resident.regNonce != rr.rec.Nonce {
				unowned = append(unowned, rr.subject) // another exchange's entry holds the identifier
				continue
			}
			// A resident entry of this same exchange (a same-object resume) keeps its identity and
			// custody; a retained PUBLISH one gains the verified material and the marker's send
			// state, which is what its post-CONNACK replay emits.
			if rr.kind == mqttRecoveredRetainedPublish && resident.kind == mqttPendingRetained &&
				!sess.setPendingLocked(which, rr.rec.PI, mqttExpectExactly(resident), mqttWithRetainedReplay(resident, rr)) {
				unowned = append(unowned, rr.subject)
			}
			continue
		}
		restored := mqttRecoveredRetainedPending(sess.gen, rr, *slot)
		h := sess.testRecoveredRetainedRefuse.Load()
		if (h != nil && (*h)(rr.subject)) || sess.recoveryRestoreRefusedLocked(census, rr.rec, restored) ||
			!sess.setPendingLocked(which, rr.rec.PI, mqttExpectCaptured(resident), restored) {
			unowned = append(unowned, rr.subject)
			continue
		}
		if which == mqttPendingPubRelMap {
			sess.endRecoveryPublishReservationLocked(rr.rec)
		}
		sess.adoptIdentifierExclusionLocked(rr.rec.PI, rr.subject, rr.rec.Nonce)
	}
	return unowned
}

// continueRecoveredRetainedTerminals finishes the cleanup of retained exchanges that ended before
// the resume, and wakes the reclamation of an abandoned one's copy: a publish_terminal register is
// deleted at its sequence, a pubrel_terminal one through the terminal finalization (which removes
// its canonical PUBREL), and either wakes its copy's reclamation. Asynchronous: the resume does
// not wait for cleanup. A cleanup that could not complete is RETRIED, with capped backoff and no
// attempt bound, while this session object serves the generation (which a stopped server ends) —
// never dropped on its first refusal.
func (sess *mqttSession) continueRecoveredRetainedTerminals(rrs []mqttRecoveredRetained) {
	var terms []mqttRecoveredRetained
	for _, rr := range rrs {
		if rr.kind == mqttRecoveredRetainedTerminal || rr.kind == mqttRecoveredRetainedAbandoned ||
			rr.kind == mqttRecoveredRetainedWithdrawn {
			terms = append(terms, rr)
		}
	}
	if len(terms) == 0 {
		return
	}
	go func() {
		for _, rr := range terms {
			ref := mqttSlotRefFromRecord(rr.subject, rr.seq, rr.rec)
			if ref == nil {
				continue
			}
			if rr.kind == mqttRecoveredRetainedAbandoned {
				// The abandonment fact releases what the PUBLISH was sent from: clean it up.
				sess.releaseRecoveredReplaySource(ref.name.gen, rr.rec)
				continue
			}
			for attempt := 0; ; attempt++ {
				done := false
				switch rr.rec.State {
				case mqttInflightPubRelTerminal:
					out, _ := sess.finalizeTerminalSlotObserved(*ref)
					done = out != mqttTerminalIndeterminate
				default:
					d := mqttSlotDeletePublishTerminal
					if rr.kind == mqttRecoveredRetainedWithdrawn {
						d = mqttSlotDeleteComplete
					}
					done = sess.reapRegisterWithVerdictGated(rr.seq, true, ref, d, mqttDestroyLicence{})
					if done {
						sess.releaseRecoveredReplaySource(ref.name.gen, rr.rec)
					}
				}
				if done || !sess.servesGeneration(ref.name.gen) {
					break
				}
				time.Sleep(mqttRetainedStepBackoff(attempt))
			}
		}
	}()
}

// mqttTestRetainedResumeReplayV runs on entry to replayRecoveredRetained. Nil in production.
var mqttTestRetainedResumeReplayV atomic.Pointer[func(c *client)]

// replayRecoveredRetained re-sends, after CONNACK and before the restore verdict opens, every
// restored self-contained exchange this connection owns: a PUBLISH from its held, verified bytes (DUP
// as the marker said), a PUBREL from its canonical. By streamOrder, because the packet identifiers do not
// tell the order once they wrap: the PUBLISHes in the order they were first sent ([MQTT-4.6.0-1]), the
// PUBRELs in the order their canonicals were created. Entries the custody gate refused were never installed. Running while the verdict is still closed is what keeps every live
// delivery behind it.
//
// It reports whether every restored PUBLISH is settled. One that is still owed after its budget
// has had its connection's close requested, and the caller must not open the verdict: a live
// delivery released past an owed retransmission is the overtaking this ordering exists to prevent.
// A PUBREL still owed goes to its background owner as before; no live PUBLISH is ordered against it.
//
// No lock held on entry.
func (sess *mqttSession) replayRecoveredRetained(c *client) bool {
	if h := mqttTestRetainedResumeReplayV.Load(); h != nil {
		(*h)(c)
	}
	sess.mu.Lock()
	disc := sess.retainedDiscovery
	sess.retainedDiscovery = mqttRetainedDiscovery{}
	sess.mu.Unlock()
	if len(disc.incs) > 0 {
		go sess.discoverRetainedPayloads(disc.gen, disc.incs)
	}
	sess.mu.Lock()
	order := map[uint16]uint64{} // an identifier is in one of the two maps
	var pubs, rels []uint16
	for pi, p := range sess.pendingPublish {
		if p.kind == mqttPendingRetained && p.retainedReplay != nil {
			pubs, order[pi] = append(pubs, pi), p.streamOrder
		}
	}
	for pi, p := range sess.pendingPubRel {
		if p.kind == mqttPendingRetained {
			rels, order[pi] = append(rels, pi), p.streamOrder
		}
	}
	sess.mu.Unlock()
	inOrder := func(a, b uint16) int {
		return cmp.Or(cmp.Compare(order[a], order[b]), cmp.Compare(a, b))
	}
	slices.SortFunc(pubs, inOrder)
	slices.SortFunc(rels, inOrder)
	for _, pi := range rels {
		sess.queuePubRel(c, pi)
	}
	for _, pi := range pubs {
		if !sess.replayRestoredRetainedPublish(c, pi) {
			// The later ones stay owed on their records too: the reconnect replays them all.
			return false
		}
	}
	return true
}

// replayRestoredRetainedPublish transmits one restored retained PUBLISH through the send section,
// re-attempting INLINE with the owed obligation's budget and backoff, because live deliveries are
// held behind it (replayRecoveredRetained). Exhausted, it requests the connection's close, owning the
// obligation until the close is effective, and reports false; the exchange stays owed on its records
// and the reconnect's resume replays it.
func (sess *mqttSession) replayRestoredRetainedPublish(c *client, pi uint16) bool {
	for attempt := 0; ; attempt++ {
		sess.mu.Lock()
		p := sess.pendingPublish[pi]
		if p == nil || p.kind != mqttPendingRetained || p.retainedReplay == nil {
			sess.mu.Unlock()
			return true
		}
		mat := p.retainedReplay
		qos, nonce := p.qos, p.regNonce
		sess.mu.Unlock()
		f := mqttRetainedFrame{pi: pi, nonce: nonce, qos: qos}
		if sess.transmitRetained(c, nil, f, mat, false) {
			return true
		}
		if attempt+1 >= mqttRetainedOwedAttempts || c.isClosed() {
			sess.oweRetainedClose(c, pi, nonce, "replayed PUBLISH")
			return false
		}
		time.Sleep(mqttRetainedStepBackoff(attempt))
	}
}

// mqttRetainedDiscovery is one resume's resource census, for retained discovery after CONNACK.
type mqttRetainedDiscovery struct {
	gen  string
	incs []string
}

// discoverRetainedPayloads enrols every non-complete retained copy among incs with the reclaimer.
// Discovery decides nothing: the reclaimer's boundary arms decide whether a copy may close.
//
// No lock held on entry.
func (sess *mqttSession) discoverRetainedPayloads(gen string, incs []string) {
	if sess.asm == nil || sess.jsa == nil {
		return
	}
	epoch := sess.asm.sessStreamEpoch
	for _, inc := range incs {
		// An unreadable owner is NOT skipped: the reclaimer reads it again and retries.
		r, _, err := sess.jsa.loadOutboundResource(sess.id, epoch, gen, inc)
		if err == nil && (r == nil || r.Kind != mqttResourceRetainedPayload || r.State == mqttResourceCleanupComplete) {
			continue
		}
		sess.wakeRetainedReclaim(gen, inc)
	}
}

// mqttRetainedRecoveryUnreadable is the resume's refusal over a retained register a read could not
// classify.
func mqttRetainedRecoveryUnreadable(subject, what string, err error) error {
	return fmt.Errorf("the retained in-flight register on %q cannot be classified: %s could not be read: %w",
		subject, what, err)
}

// errMQTTRetainedReclassify is a retained classification's request to re-run the pass: the pair
// MOVED. It is a reclassification (errors.Is errInflightReclassify), marked retained so a walk
// that exhausts its passes on it refuses the resume rather than taking its conservative success,
// which would leave the exchange owned by nothing (consult 106).
var errMQTTRetainedReclassify = fmt.Errorf("%w: a retained exchange moved under classification", errInflightReclassify)

// mqttRetainedQuarantineError is the POSITIVE-STORE-ANSWER RECOVERY QUARANTINE (consult 107): the
// one exception to the retained ownership property. It is returned only where ANSWERED reads, after
// the applicable consistency checks, establish a named unusable or contradictory persisted
// condition; the walk then accepts the resume with this exchange unowned, its identifier reserved,
// and nothing — replay, completion, abandonment, cleanup — authorized by the quarantine. An
// unanswered read, an exhausted reclassification or a refused installation is never this.
type mqttRetainedQuarantineError struct{ reason string }

func (e *mqttRetainedQuarantineError) Error() string { return "quarantined: " + e.reason }

func mqttQuarantine(reason string) error { return &mqttRetainedQuarantineError{reason: reason} }

// mqttRetainedQuarantined is one exchange the resume quarantined, with its evidence.
type mqttRetainedQuarantined struct {
	subject, nonce, reason string
}

// retainedQuarantinedLocked reports whether the last applied resume quarantined the allocation
// nonce: a quarantine authorizes no replay, completion, abandonment or cleanup, so every surviving
// continuation that would act for it stands down (consult 107).
//
// Lock held on entry.
func (sess *mqttSession) retainedQuarantinedLocked(nonce string) bool {
	if nonce == _EMPTY_ {
		return false
	}
	for _, q := range sess.retainedQuarantined {
		if q.nonce == nonce {
			return true
		}
	}
	return false
}

// retainedCanonicalAgrees is THE canonical-PUBREL check for a retained register at pubrel_ready,
// shared by recovery's classification and the manifest close's boundary so the two can never
// disagree about it (consult 108, row 9): the canonical must stand, decode, and name this
// register's exchange and identifier. err reports a read the store did not answer; otherwise
// agrees, or the quarantine reason that it does not.
func (jsa *mqttJSA) retainedCanonicalAgrees(id, epoch, gen string, rec *mqttInflightRecord) (agrees bool, relSeq uint64, reason string, err error) {
	smsg, lerr := jsa.loadLastMsgFor(mqttSessStreamName, rec.RelSubj)
	if !mqttStoreAnswered(lerr) {
		return false, 0, _EMPTY_, lerr
	}
	if lerr != nil || smsg == nil {
		return false, 0, "its canonical PUBREL is absent", nil
	}
	rel, derr := mqttDecodeRetainedRel(smsg.Data, id, epoch, gen, rec.Lin)
	if derr != nil || rel.Identity != rec.RelID || rel.PI != rec.PI {
		return false, 0, "its canonical PUBREL does not decode or names another exchange", nil
	}
	return true, smsg.Sequence, _EMPTY_, nil
}

// mqttRetainedCanonicalCheck says whether the pair's canonical PUBREL must already stand.
type mqttRetainedCanonicalCheck uint8

const (
	// mqttCanonicalRequired: a pubrel_ready register's canonical must stand and agree.
	mqttCanonicalRequired mqttRetainedCanonicalCheck = iota + 1
	// mqttCanonicalCreatedHere: the batch being judged creates it (a PUBREC advance), and validates it
	// as its own member.
	mqttCanonicalCreatedHere
)

// retainedPairVerdict is THE consistency definition of a self-contained exchange's records, a retained
// copy's or a stored body's (consult 109):
// recovery's classification, the manifest close's boundary and the acknowledgement advance's
// boundary consume this one verdict and recreate none of it. It decides identity and identifier
// agreement, the legal pairs of register state and exchange phase, the abandonment fact's
// agreement — historical too, after a late PUBREC — and, where the phase has one, the canonical
// PUBREL, whose sequence relSeq is. err reports a read the store did not answer; otherwise the pair agrees, or reason names
// the contradiction (the quarantine's evidence). The copy's material and the unsent marker are NOT
// in it: recovery checks those itself, for the PUBLISH it would replay.
func (jsa *mqttJSA) retainedPairVerdict(id, epoch, gen string, reg *mqttInflightRecord, x *mqttOutboundExchange,
	canon mqttRetainedCanonicalCheck) (agrees bool, relSeq uint64, reason string, err error) {

	if x == nil || x.PI != reg.PI || x.Nonce != reg.Lin {
		return false, 0, "its exchange is absent or names another identifier", nil
	}
	if x.Body != reg.Body {
		return false, 0, "its exchange names another stored body", nil
	}
	f := x.Abandoned
	factAgrees := func(full bool) bool {
		if !f.selfContained() || f.Payload != reg.Payload || f.Body != reg.Body || f.Alloc != reg.Nonce {
			return false
		}
		if !full {
			// PAST THE ABANDONMENT (a late PUBREC): the register's later acquisitions move its counter,
			// so the abandonment's own acquisition is not compared; its reason and tenure, where the
			// register still carries them, are.
			return reg.AbandonReason == _EMPTY_ || (f.Reason == reg.AbandonReason && f.Tenure == reg.AbandonTenure)
		}
		return f.Acq == reg.Acq && f.Reason == reg.AbandonReason && f.Tenure == reg.AbandonTenure
	}
	switch reg.State {
	case mqttInflightPublishTerminal, mqttInflightPubRelTerminal:
		return true, 0, _EMPTY_, nil // ended; the cleanup that follows legitimately removes the canonical
	case mqttInflightPublish:
		if reg.Cancelled && mqttExchangePhaseEnded(x.Phase) {
			return true, 0, _EMPTY_, nil // our withdrawal's tombstone over the ended exchange
		}
		if x.Abandoned != nil {
			return false, 0, "its abandonment fact disagrees with its register or phase", nil
		}
		if x.Phase != mqttExchangePublish {
			return false, 0, "its register is at PUBLISH while its exchange is not", nil
		}
		return true, 0, _EMPTY_, nil
	case mqttInflightPubRelReady:
		if x.Phase != mqttExchangePubRecObserved {
			return false, 0, "its register is at pubrel_ready while its exchange is not past PUBREC", nil
		}
		if x.Abandoned != nil && !factAgrees(false) {
			return false, 0, "its abandonment fact disagrees with its register or phase", nil
		}
		if canon == mqttCanonicalRequired {
			return jsa.retainedCanonicalAgrees(id, epoch, gen, reg)
		}
		return true, 0, _EMPTY_, nil
	case mqttInflightDeliveryAbandoned:
		if x.Phase != mqttExchangeDeliveryAbandoned || !factAgrees(true) {
			return false, 0, "its abandonment fact disagrees with its register or phase", nil
		}
		return true, 0, _EMPTY_, nil
	}
	return false, 0, "its register stands in a state this broker does not restore", nil
}
