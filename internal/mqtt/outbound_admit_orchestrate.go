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
)

// errMQTTReplacementNotShared refuses a pair replacement whose occupant is not a shared QoS 1
// delivery. It is a non-nil write outcome, so the shared ladder re-classifies the occupied slot and,
// after the bounded retries, abandons and AckWait re-offers — never a fallback.
var errMQTTReplacementNotShared = errors.New("the occupant of a pair replacement is not a shared QoS 1 delivery")

// The shared-group QoS 1 admission orchestrator (issue #107 cutover, step 5).
//
// It makes a freshly allocated identifier durable through the outbound obligation AUTHORITY — the
// register and its unsent marker, the client-facing exchange and the authority's own revision, in
// ONE atomic batch (opAdmitPublish) — so no teardown can remove what the delivery needs without
// knowing that an obligation depends on it.
//
// It runs the slot ladder (runInflightAdmission) with the authority-carrying write: opAdmitPublish
// for a create, and opReplacePublish for a same-delivery replacement (register-only or pair).
// Retained QoS 1/2 is admitted by admitRetainedCopyOnce, shared QoS 2 by admitBodies, ordinary QoS 1
// by the fast path (qos1_fast.go) and ordinary QoS 2 by the session's window (qos2_window.go): an
// ordinary delivery takes no register.
//
// life is the delivery callback's lifecycle (mqttDeliveryLifecycle): the ladder stops at the head
// of any attempt after the first once it has ended. Nil outside a delivery callback.

// admitSharedInflightPublish is the SHARED-GROUP QoS 1 admission (issue #107 cutover, unit 7a). The
// obligation takes no RESOURCE edge — a group consumer is not a resource any generation owns — and
// depends on the exact acquisition the delivery callback selected (sharedAcqForDeliveryLocked), whose
// readiness opAdmitPublish checks after its authority read. Supported shared delivery is QoS 1 here;
// anything else is refused, before a single write.
func (sess *mqttSession) admitSharedInflightPublish(c *client, pi uint16, qos byte, jsDur string, sseq uint64, nonce string,
	shared *mqttAdmitShared, life *mqttDeliveryLifecycle) bool {

	if shared == nil || qos != 1 || !mqttIsSharedDurable(jsDur) {
		c.Warnf("MQTT: refusing to admit shared delivery %s/%d at QoS %d for client %q: supported shared "+
			"delivery is QoS 1 and depends on an acquisition", jsDur, sseq, qos, sess.id)
		sess.abandonInflightRegister(mqttLicenceOf(c), pi, jsDur, sseq, nonce)
		return false
	}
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

// admitUnderReservation is admitSharedInflightPublish's ladder, run under the custody reservation its
// caller opened for (gen, nonce) and will finish: a delivery a batched admission hands back to the
// single ladder keeps the reservation the batch opened, so its charge never drops in between.
//
// Session lock NOT held on entry.
func (sess *mqttSession) admitUnderReservation(c *client, gen string, pi uint16, qos byte, jsDur string, sseq uint64,
	nonce string, shared *mqttAdmitShared, life *mqttDeliveryLifecycle) bool {
	// A FOREGROUND AUTHORITY OPERATION for the whole ladder (outbound_foreground_priority.go): its
	// bounded attempts are what a burst of the retained workers' background authority writes would
	// otherwise exhaust, abandoning a valid delivery for a re-offer.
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

	// THE CONNECTION'S OWN ENTITLEMENT, taken ONCE before the ladder: it does not change across its
	// retry attempts. It is the one this connection was ACCEPTED under (recorded by the CONNECT accept
	// loop), never a read of whatever authority serves now — a displaced connection whose delivery
	// callback enters here after a takeover would otherwise capture the SUCCESSOR's tenure and admit
	// under it, and the commit-time comparison with the standing authority would pass because it
	// compares against the value this site just read. A delivery with no entitlement is REFUSED here —
	// never a fallback — and the ladder is not entered; AckWait re-offers.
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
			if attempted && !registerOnly && shared.Election != nil {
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
						Gen: auth.Gen, Tenure: auth.Tenure, Register: rec, Shared: shared,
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
			// (no fresh dependency). A pair replacement admits a FRESH QoS 1 obligation over a
			// proven-unsent shared occupant: the same dependency a create states, re-validated by
			// the op.
			var repShared *mqttAdmitShared
			if !registerOnly {
				if cur.QoS != 1 {
					return 0, false, errMQTTReplacementNotShared
				}
				repShared = shared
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
					Occupant: cur, OccupantSeq: regExpect, MarkerSeq: markerExpect, Register: rec,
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
