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
	"errors"
	"fmt"
)

// errMQTTReplacementDepsNotReady refuses a pair replacement whose fresh obligation's dependencies
// cannot be shown ready for use. It is a non-nil write outcome, so the shared ladder re-classifies
// the occupied slot and, after the bounded retries, abandons and AckWait re-offers — never a
// fallback.
var errMQTTReplacementDepsNotReady = errors.New("the pair replacement's dependencies are not ready for use")

// The ordinary QoS 1/2 admission orchestrator (issue #107 cutover, step 5).
//
// admitInflightPublish makes a freshly allocated identifier durable through the outbound
// obligation AUTHORITY — the register and its unsent marker, the client-facing exchange, an edge
// on every backing resource the obligation will need, and the authority's own revision, in ONE
// atomic batch (opAdmitPublish). It replaces the standalone register-and-marker write, whose
// failure issue #107 exists to close: today the register can land on its own, so a source or PUBREL
// consumer can be deleted by a teardown that never knew an obligation depended on it, and the
// register survives to prove nothing.
//
// It runs the slot ladder (runInflightAdmission) with the authority-carrying write: opAdmitPublish
// for a create, and the replacement composer.
//
// Both writes are wired: the create (opAdmitPublish) and the same-delivery replacement
// (opReplacePublish, register-only or pair). Ordinary QoS 2 is admitted here, shared-group QoS 1 by
// admitSharedInflightPublish, retained QoS 1/2 by admitRetainedCopyOnce and ordinary QoS 1 by the fast
// path (qos1_fast.go).
//
// life is the delivery callback's lifecycle (mqttDeliveryLifecycle): the ladder stops at the head
// of any attempt after the first once it has ended. Nil outside a delivery callback.
//
// An ordinary admission is QoS 2: an ordinary QoS 1 delivery is the QoS 1 fast path's and takes no
// register (qos1_fast.go), so anything else is refused here, before a single write.
func (sess *mqttSession) admitInflightPublish(c *client, pi uint16, qos byte, jsDur string, sseq uint64, nonce string,
	life *mqttDeliveryLifecycle) bool {
	if qos != 2 {
		c.Warnf("MQTT: refusing to admit delivery %s/%d at QoS %d for client %q: an ordinary "+
			"register-backed delivery is QoS 2", jsDur, sseq, qos, sess.id)
		sess.abandonInflightRegister(mqttLicenceOf(c), pi, jsDur, sseq, nonce)
		return false
	}
	return sess.admitThroughAuthority(c, pi, qos, jsDur, sseq, nonce, nil, life)
}

// admitSharedInflightPublish is the SHARED-GROUP QoS 1 admission (issue #107 cutover, unit 7a): the same
// ladder and the same authority-carrying write as an ordinary delivery, except that the obligation
// takes no RESOURCE edge — a group consumer is not a resource any generation owns — and depends on
// the exact acquisition the delivery callback selected (sharedAcqForDeliveryLocked), whose
// readiness opAdmitPublish checks after its authority read. Supported shared delivery is QoS 1;
// anything else is refused here, before a single write.
func (sess *mqttSession) admitSharedInflightPublish(c *client, pi uint16, qos byte, jsDur string, sseq uint64, nonce string,
	shared *mqttAdmitShared, life *mqttDeliveryLifecycle) bool {

	if shared == nil || qos != 1 || !mqttIsSharedDurable(jsDur) {
		c.Warnf("MQTT: refusing to admit shared delivery %s/%d at QoS %d for client %q: supported shared "+
			"delivery is QoS 1 and depends on an acquisition", jsDur, sseq, qos, sess.id)
		sess.abandonInflightRegister(mqttLicenceOf(c), pi, jsDur, sseq, nonce)
		return false
	}
	return sess.admitThroughAuthority(c, pi, qos, jsDur, sseq, nonce, shared, life)
}

// admitThroughAuthority is the one admission body both entrances share. shared is nil for an
// ordinary delivery.
func (sess *mqttSession) admitThroughAuthority(c *client, pi uint16, qos byte, jsDur string, sseq uint64, nonce string,
	shared *mqttAdmitShared, life *mqttDeliveryLifecycle) bool {
	// THE CONNECTION'S OWN ENTITLEMENT AND THE §5.1 DEPENDENCIES, assembled ONCE before the
	// ladder: they do not change across its retry attempts. The entitlement is the one this
	// connection was ACCEPTED under (recorded by the CONNECT accept loop), never a read of whatever
	// authority serves now — a displaced connection whose delivery callback enters here after a
	// takeover would otherwise capture the SUCCESSOR's tenure and admit under it, and the
	// commit-time comparison with the standing authority would pass because it compares against
	// the value this site just read. Captured here and closed over by every attempt, so a retry
	// cannot recapture either. A delivery with no entitlement, or a dependency that cannot be
	// proven ready for use, is REFUSED here — never a fallback — and the ladder is not entered;
	// AckWait re-offers.
	// THE CUSTODY RESERVATION, for the whole ladder (issue #107 row 5). In one critical section the
	// tracked allocation moves from the scheduling projection to an admission reservation in
	// the custody ledger, so the slot is never uncounted; and it stays reserved until this
	// function returns AND every attempt it submitted is positively settled. The ladder
	// retries without passing the delivery gate again, so a charge released between attempts
	// would let another delivery take the slot while a retry lands beside it. An allocation
	// already abandoned between tracking and here is not admitted at all.
	sess.mu.Lock()
	gen := sess.gen
	opened := sess.openAdmissionCustodyLocked(gen, pi, nonce)
	sess.mu.Unlock()
	if !opened {
		return false
	}
	defer sess.finishAdmissionCustody(gen, nonce)
	return sess.admitUnderReservation(c, gen, pi, qos, jsDur, sseq, nonce, shared, life)
}

// admitUnderReservation is admitThroughAuthority's ladder, run under the custody reservation its
// caller opened for (gen, nonce) and will finish: a delivery a batched admission hands back to the
// single ladder keeps the reservation the batch opened, so its charge never drops in between.
//
// Session lock NOT held on entry.
func (sess *mqttSession) admitUnderReservation(c *client, gen string, pi uint16, qos byte, jsDur string, sseq uint64,
	nonce string, shared *mqttAdmitShared, life *mqttDeliveryLifecycle) bool {
	// A FOREGROUND AUTHORITY OPERATION for the whole ladder (outbound_foreground_priority.go): its
	// bounded attempts are what a burst of background authority writes — the retained workers' and
	// the issue #114 floor unit's resolutions, advances and watermark updates — would otherwise exhaust,
	// abandoning a valid delivery for a re-offer.
	fg := sess.announceForegroundAuthority()
	defer fg.release()
	if as := sess.asm; as != nil {
		as.mu.RLock()
		hook := as.testAdmitReserved
		as.mu.RUnlock()
		if hook != nil {
			hook(sess, nonce)
		}
	}

	auth, eok := c.outboundEntitlement()
	if !eok {
		c.Warnf("MQTT: refusing to admit delivery %s/%d for client %q: the connection carries no accepted "+
			"outbound entitlement", jsDur, sseq, sess.id)
		sess.abandonInflightRegister(mqttLicenceOf(c), pi, jsDur, sseq, nonce)
		return false
	}
	epoch := _EMPTY_
	if sess.asm != nil {
		epoch = sess.asm.sessStreamEpoch
	}
	// A shared obligation takes no resource edge; its dependency is the acquisition, checked by the
	// op inside each attempt.
	var deps []mqttAdmitDependency
	if shared == nil {
		var dok bool
		deps, dok = sess.assembleAdmitDeps(c, jsDur, epoch, auth.Gen)
		if !dok {
			sess.abandonInflightRegister(mqttLicenceOf(c), pi, jsDur, sseq, nonce)
			return false
		}
	}

	// THE FOREGROUND BUDGET, as for the send-section acquisition: announced for the whole ladder,
	// it loses at most one attempt to each admitted background writer, and one more than that can
	// land. Each attempt reports contended exactly when its operation reached commitOp (a frozen
	// handle beside an error) — the only failure a same-session commit can have caused.
	//
	// AND PAST IT, while every attempt has lost only to a stale expectation: abandoning the offer
	// would let its re-offer reach the client behind later messages (outbound_admission_contention.go).
	ext := newDeliveryContentionExtension(sess, c, life)
	attempted := false
	return sess.runInflightAdmission(c, pi, qos, jsDur, sseq, nonce, fg.budget(mqttForegroundAcquireAttempts),
		func(regExpect, markerExpect uint64, registerOnly bool, cur, rec *mqttInflightRecord, subject string) (uint64, bool, error) {
			// A REFUSED ATTEMPT MAY HAVE LOST TO ANOTHER MEMBER, so an elected delivery reads its
			// message's ownership again before it is composed again.
			if attempted && !registerOnly && shared != nil && shared.Election != nil {
				if v := sess.redecide([]*mqttAdmitShared{shared})[0]; v != mqttElectionOpen {
					shared.Election.undecided = v == mqttElectionUndecided
					return 0, false, errMQTTElectionEnded
				}
			}
			attempted = true
			if regExpect == 0 && !registerOnly {
				// CREATE: the authority-carrying admission. opAdmitPublish compares the captured
				// entitlement with the standing authority and refuses a delivery whose
				// connection was displaced or whose generation has moved on.
				lin := rec.Lin
				out, err := sess.admitWrite(false, func() (mqttOpOutcome, error) {
					return sess.jsa.opAdmitPublish(&mqttAdmitPublishRequest{
						ID: sess.id, Epoch: epoch, Txn: mqttNewInflightNonce(), Op: "op-admit-publish",
						Gen: auth.Gen, Tenure: auth.Tenure, Register: rec, Deps: deps, Shared: shared,
					})
				})
				// Recorded and settled BEFORE the ladder sees the outcome: a landed attempt's
				// exchange is charged, a never-landed one is dropped, an unresolved one stays
				// on the reservation for the reconciler.
				sess.recordAdmissionAttempt(gen, nonce, lin, out, err)
				if err != nil {
					// A spent receipt budget ends the ladder (receipt_pressure.go).
					err = sess.relieveReceiptBudget(err, gen)
					ext.noteWrite(err)
					return 0, out.Handle != nil, err
				}
				seq, rerr := sess.landedRegisterSeq(subject, rec.Nonce)
				return seq, false, rerr
			}
			// REPLACEMENT of a same-delivery occupant this allocation may rewrite. The ladder has
			// already decided the mode (registerOnly) from the occupant's marker via
			// mqttDecideMarker and set the register's lineage to match; opReplacePublish composes
			// and commits it. Register-only CONTINUES a possibly-attempted occupant's obligation
			// (no fresh dependencies). A pair replacement admits a FRESH obligation over a
			// proven-unsent occupant, with the dependencies of the occupant's preserved QoS, which
			// for an ordinary occupant is 2: an ordinary QoS 1 delivery takes no register, so an
			// ordinary occupant of another QoS is a record this format does not define and is
			// refused rather than replaced.
			var repDeps []mqttAdmitDependency
			var repShared *mqttAdmitShared
			if !registerOnly && shared != nil {
				// A shared pair replacement admits a fresh QoS 1 obligation over a proven-unsent shared
				// occupant: the same dependency a create states, re-validated by the op.
				if cur.QoS != 1 {
					return 0, false, errMQTTReplacementDepsNotReady
				}
				repShared = shared
			} else if !registerOnly {
				if cur.QoS != 2 {
					return 0, false, errMQTTReplacementDepsNotReady
				}
				var dok bool
				repDeps, dok = sess.assembleAdmitDeps(c, jsDur, epoch, auth.Gen)
				if !dok {
					// A dependency that cannot be shown ready refuses the replacement; the ladder
					// re-classifies and, after the bounded retries, AckWait re-offers.
					return 0, false, errMQTTReplacementDepsNotReady
				}
			}
			// The lineage THIS attempt writes: the occupant's for a register-only replacement
			// (it continues that exchange), a fresh one for a pair replacement, as the ladder
			// froze it from mqttLineageForWrite. Custody charges exactly this value, and the
			// composer refuses a batch whose register would carry another. Copied now — the
			// ladder rewrites rec.Lin between attempts.
			lin := rec.Lin
			out, rerr := sess.admitWrite(registerOnly, func() (mqttOpOutcome, error) {
				return sess.jsa.opReplacePublish(&mqttReplacePublishRequest{
					ID: sess.id, Epoch: epoch, Txn: mqttNewInflightNonce(), Op: "op-replace-publish",
					Gen: auth.Gen, Tenure: auth.Tenure, RegisterOnly: registerOnly,
					Occupant: cur, OccupantSeq: regExpect, MarkerSeq: markerExpect, Register: rec, Deps: repDeps,
					Shared: repShared,
				})
			})
			if landed := sess.recordAdmissionAttempt(gen, nonce, lin, out, rerr); landed && !registerOnly && cur != nil {
				// The pair replacement wrote SupersededUnsent for the occupant's exchange in the
				// same batch; its charge goes when that phase is observed.
				sess.hintCustody(gen, cur.Lin)
			}
			if rerr != nil {
				rerr = sess.relieveReceiptBudget(rerr, gen)
				ext.noteWrite(rerr)
				return 0, out.Handle != nil, rerr
			}
			seq, lerr := sess.landedRegisterSeq(subject, rec.Nonce)
			return seq, false, lerr
		}, ext.extend, life)
}

// errMQTTAdmittedRegisterUnread reports that an admission batch LANDED but its register could not
// be read back as this allocation's LIVE register (unreadable, another occupant, or already ended). It is returned as a write failure on purpose: the ladder then
// re-reads the subject and classifies it, and finding its own nonce there is exactly the
// adopt-the-landed-write arm, which settles against the sequence that read returns.
var errMQTTAdmittedRegisterUnread = errors.New("the admission landed but its register could not be read back as this allocation's")

// landedRegisterSeq is the sequence the admitted REGISTER stands at, which is what the ladder's
// settlement records on the entry.
//
// It is NOT the operation's returned sequence. An authority batch acknowledges on its commit
// member — the authority — so that sequence names the authority record, not the register beside
// it; recorded as the register's, every later exact-sequence reference to this slot reads as a
// MOVED record, and the gated door's freshness fence then preserves a register it was asked to
// destroy while reporting the continuation unblocked. The register is read back by its nonce, the
// only fact that identifies this allocation on a reused subject.
//
// Session lock NOT held on entry.
func (sess *mqttSession) landedRegisterSeq(subject, nonce string) (uint64, error) {
	if sess.asm == nil {
		return 0, errMQTTAdmittedRegisterUnread
	}
	cur, smsg, err := sess.asm.loadInflightRecord(subject)
	if err != nil || smsg == nil || cur == nil || cur.Nonce != nonce {
		return 0, errMQTTAdmittedRegisterUnread
	}
	if cur.Cancelled {
		// OURS, BUT ALREADY ENDED: a withdrawal landed between the batch and this read-back. It
		// is not a settlement to confirm — confirming would install a live entry for an exchange
		// no acquisition may serve — so it is reported as a write the ladder must re-read, whose
		// adopt arm finds our own tombstone and abandons the allocation.
		return 0, errMQTTAdmittedRegisterUnread
	}
	return smsg.Sequence, nil
}

// assembleAdmitDeps resolves and READINESS-gates the resource dependencies an ordinary PUBLISH
// admission takes, which is QoS 2: the source consumer in the source-replay role and the canonical
// PUBREL consumer in the canonical-pubrel role, both admitted in the same admission. These two,
// with retained-material for a retained payload, are the only roles an edge carries; no later act
// adds a role to this obligation.
func (sess *mqttSession) assembleAdmitDeps(c *client, jsDur string, epoch, gen string) ([]mqttAdmitDependency, bool) {
	srcInc, ok := sess.readyDependencyInc(c, mqttOwnedStreamMsgs, mqttStreamName, jsDur, epoch, gen)
	if !ok {
		return nil, false
	}
	_, _, pubRelDur := mqttPubRelNames(sess.idHash, gen)
	relInc, rok := sess.readyDependencyInc(c, mqttOwnedStreamOut, mqttOutStreamName, pubRelDur, epoch, gen)
	if !rok {
		return nil, false
	}
	return []mqttAdmitDependency{{Inc: srcInc, Role: mqttRoleSourceReplay}, {Inc: relInc, Role: mqttRoleCanonicalPubRel}}, true
}

// readyDependencyInc resolves a consumer name's owning resource incarnation from its
// name-ownership record — the delivery callback holds the durable NAME, not the incarnation — and
// proves the resource READY for use before it is admitted as a dependency. Readiness is the
// durable half (the resource stands LIVE for a logical-use kind, its name-ownership stands LIVE
// and names this exact incarnation, and the stream carries no inactivity timer that could reap a
// depended-on consumer) PLUS a live check that the physical consumer actually exists. Any gap
// REFUSES the admission — never a fallback (Codex consult 11); AckWait re-offers, and once the
// consumer becomes usable the admission lands.
//
// THE OWNERSHIP IS READ ONCE. The record that resolved the incarnation is the one judged, with
// the equalities a second, client-checked read of the resource's own name used to supply checked
// explicitly: the resource is a consumer of THIS name on THIS stream, and the record is this
// client's. A LIVE name's owner cannot change (mqttNameOwnershipTransitionLegal), so a later read
// could only newly see it RETIRED, which the write boundary refuses (ownedLive). The reads are
// serial and stop at the first refusal, so no refusal reads more than the admitting path does.
func (sess *mqttSession) readyDependencyInc(c *client, owned mqttOwnedStream, streamName, durName, epoch, gen string) (string, bool) {
	own, _, oerr := sess.jsa.loadNameOwnershipPhysical(epoch, owned, durName)
	if oerr != nil {
		c.Warnf("MQTT: refusing to admit against %q on %q for client %q: its name ownership could not be read: %v",
			durName, streamName, sess.id, oerr)
		return _EMPTY_, false
	}
	if own == nil {
		c.Warnf("MQTT: refusing to admit against %q on %q for client %q: no name-ownership record stands",
			durName, streamName, sess.id)
		return _EMPTY_, false
	}
	inc := own.OwnerInc
	if rerr := sess.readyForUse(owned, streamName, durName, epoch, gen, own); rerr != nil {
		c.Warnf("MQTT: refusing to admit against %q/%q on %q for client %q: %v", gen, inc, streamName, sess.id, rerr)
		return _EMPTY_, false
	}
	ci, lerr := sess.jsa.lookupConsumer(streamName, durName)
	if lerr != nil || ci == nil || ci.Config == nil {
		c.Warnf("MQTT: refusing to admit against %q on %q for client %q: its physical consumer is not usable: %v",
			durName, streamName, sess.id, lerr)
		return _EMPTY_, false
	}
	// THE EFFECTIVE CONFIGURATION, as the server reports it (issue #107 7c-lc). The broker creates these
	// consumers with no inactivity threshold, but what it requested is not what stands: an
	// administrator's update, or a stream default substituted for zero, arms a timer that would
	// reap a consumer an admitted obligation depends on. The stream half is checked above; this is
	// the consumer's own. A snapshot, not a fence — the supported-configuration boundary in
	// docs/CONFORMANCE.md states what it cannot cover.
	if ci.Config.InactiveThreshold != 0 {
		c.Warnf("MQTT: refusing to admit against %q on %q for client %q: the consumer carries an effective "+
			"inactivity threshold of %v, which would reap it under an obligation that depends on it",
			durName, streamName, sess.id, ci.Config.InactiveThreshold)
		return _EMPTY_, false
	}
	return inc, true
}

// readyForUse is the durable and configuration half of readiness for use, judged against the
// ownership record readyDependencyInc already read: the resource it names, that record's own
// state and owner, and the owned stream's inactivity limit, read fresh because a limit the server
// substitutes at a consumer's re-add shows only on the stream (docs/ARCHITECTURE.md, "JetStream
// behaviors this design depends on").
func (sess *mqttSession) readyForUse(owned mqttOwnedStream, streamName, durName, epoch, gen string, own *mqttNameOwnership) error {
	inc := own.OwnerInc
	r, _, rerr := sess.jsa.loadOutboundResource(sess.id, epoch, gen, inc)
	stream, err := mqttJudgeReadyResource(gen, inc, r, rerr)
	if err != nil {
		return err
	}
	if stream != owned || r.Name != durName {
		return fmt.Errorf("readiness for use of %q/%q: the resource names consumer %q on %q, not %q on %q",
			gen, inc, r.Name, stream, durName, owned)
	}
	var oerr error
	if own.ID != sess.id {
		oerr = fmt.Errorf("the ownership of consumer name %q on %q names client %q, not %q",
			durName, owned, own.ID, sess.id)
	}
	if err := mqttJudgeReadyOwnership(gen, inc, durName, own, oerr); err != nil {
		return err
	}
	// The stream whose limit is read is the owned stream's: a caller naming another would have
	// the limit of the wrong stream judged.
	if name, serr := mqttStreamForOwned(owned); serr != nil || name != streamName {
		return fmt.Errorf("readiness for use of %q/%q: the owned stream %q is not %q (%v)",
			gen, inc, owned, streamName, serr)
	}
	si, lerr := sess.jsa.lookupStream(streamName)
	return mqttJudgeReadyStream(gen, inc, streamName, si, lerr)
}

// admitWrite runs one admission attempt's authority write, honoring an instance-scoped test
// seam (testAdmitWrite) exactly as advanceExchangeAck honors testAckAdvance.
//
// Session lock NOT held on entry.
func (sess *mqttSession) admitWrite(registerOnly bool, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
	if as := sess.asm; as != nil {
		as.mu.RLock()
		hook := as.testAdmitWrite
		as.mu.RUnlock()
		if hook != nil {
			return hook(sess, registerOnly, write)
		}
	}
	return write()
}
