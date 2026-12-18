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

// A displaced holder's PUBLISH token ends once its serving successor has consumed the holder's
// still-standing unsent marker: the holder can then never record intent, so it can never write.

package mqtt

// mqttMarkerCallerClearance tags the marker reads and deletes of a marker-proven clearance.
const mqttMarkerCallerClearance = "clearance"

// mqttMarkerClearance is what one marker-proven clearance established.
type mqttMarkerClearance struct {
	// cleared: the holder's token is gone from the register, at landed.
	cleared bool
	// pre and preSeq are the register as the licence read it; markerSeq the marker it consumed.
	pre       *mqttInflightRecord
	preSeq    uint64
	landed    uint64
	markerSeq uint64
}

// mqttTestMarkerClearanceConsumedHook runs after a clearance's consumption was answered Performed
// and before its token clearance is submitted; returning false abandons the clearance there, the
// state a successor that crashed in between leaves. Nil in production.
var mqttTestMarkerClearanceConsumedHook = new(mqttKnob[func(sess *mqttSession, subject string, markerSeq uint64) bool])

// clearMarkerProvenActionToken ends a DISPLACED holder's PUBLISH token on the strength of the
// holder's own unsent marker, consumed by this connection (issue #247).
//
// THE ARBITRATION. A fresh delivery's holder writes only after recordSendIntent consumes its
// unsent marker, and consumeInflightMarker answers Performed to at most one request per marker.
// So when this connection's consumption is the Performed one, the holder can never record intent
// for that token: it can no longer write, whether it is dead, paused or still running, and ending
// its token frees nothing it could still use. A holder that consumed the marker first has passed
// intent and may have written; its token is not ours to end and stays the stated residual. This is
// not a lease: no clock, no liveness guess, only a durable fact JetStream linearizes.
//
// THE LICENCE, each part read now from durable state:
//
//  1. the register is ordinary, readable, at Publish, and carries a token;
//  2. the action record at the register's (lineage, acquisition counter) is this client's
//     PUBLISH action for the register's identifier, acquired under a tenure that is NOT this
//     connection's accepted one;
//  3. this connection's accepted entitlement is the one the authority serves, in the register's
//     generation, so the holder's tenure is displaced (never a same-tenure section of a live
//     incarnation);
//  4. the marker read now names the register's exchange, and its consumption is answered
//     Performed to this connection.
//
// The licence then lives only in memory: a crash, or a clearance that never lands, between the
// consumption and the clearance leaves the token beside no marker, the stranded shape a holder
// past intent leaves, and stays the stated residual.
//
// Session lock NOT held on entry.
func (sess *mqttSession) clearMarkerProvenActionToken(c *client, subject string) mqttMarkerClearance {
	var none mqttMarkerClearance
	as := sess.asm
	if as == nil || sess.jsa == nil {
		return none
	}
	ent, ok := c.outboundEntitlement()
	if !ok {
		return none
	}
	sess.mu.Lock()
	id, idHash, gen := sess.id, sess.idHash, sess.gen
	sess.mu.Unlock()
	if ent.Gen != gen || ent.Tenure == _EMPTY_ {
		return none
	}
	cur, smsg, lerr := as.loadInflightRecord(subject)
	if lerr != nil || smsg == nil || cur == nil || !mqttInflightRecordMatchesSubject(cur, subject) ||
		mqttValidateInflightShape(cur) != nil || cur.ActionToken == _EMPTY_ || cur.State != mqttInflightPublish ||
		mqttDurIsSlotOnlyClass(cur.Dur) || cur.CancelOrigin == mqttCancelOriginPendingCreate || !mqttOutboundIdentTk(cur.Lin) {
		return none
	}
	epoch := as.sessStreamEpoch
	amsg, aerr := sess.jsa.loadLastMsgFor(mqttSessStreamName, mqttActionSubject(idHash, gen, cur.Lin, cur.Acq))
	if aerr != nil || amsg == nil {
		return none
	}
	act, derr := mqttDecodeOutboundAction(amsg.Data, id, epoch, gen, cur.Lin, cur.Acq)
	if derr != nil || act.Kind != mqttActionPublish || act.PI != cur.PI || act.Tenure == _EMPTY_ || act.Tenure == ent.Tenure {
		return none
	}
	// The holder's tenure differs from ours; that it is DISPLACED needs ours to be the one served.
	if sess.resumeEntitlementServes(c) != nil {
		return none
	}
	mk := as.loadInflightMarker(mqttMarkerCallerClearance, subject).observe(mqttMarkerReloaded, cur.Nonce)
	v, verr := mqttDecideMarker(mqttMarkerContext{op: mqttMarkerOpConsumeForClearance, caller: mqttMarkerCallerClearance},
		mqttRegisterObservation{kind: mqttRegisterSameExchange, seq: smsg.Sequence}, mk)
	if verr != nil || v.disposition != mqttMarkerDeleteMarker {
		return none
	}
	if as.consumeInflightMarker(mqttMarkerCallerClearance, subject, mk.seq) != mqttMarkerConsumePerformed {
		// Gone: the holder recorded intent first (or another successor consumed it); ambiguous:
		// nobody may act on it. Either way this clearance leaves the register as it is.
		return none
	}
	if h := mqttTestMarkerClearanceConsumedHook.Get(); h != nil && !h(sess, subject, mk.seq) {
		return none
	}
	landed, ok := sess.clearConsumedHolderToken(subject, smsg.Sequence, cur)
	if !ok {
		mqttWarnf(c, "MQTT: the unsent marker of %q was consumed to end a displaced holder's token, but the token "+
			"could not be cleared; it stays reserved", subject)
		return mqttMarkerClearance{pre: cur, preSeq: smsg.Sequence, markerSeq: mk.seq}
	}
	return mqttMarkerClearance{cleared: true, pre: cur, preSeq: smsg.Sequence, landed: landed, markerSeq: mk.seq}
}

// clearConsumedHolderToken writes the clearance of the token whose marker this connection
// consumed: the register with its token, claim and claim sequence cleared and nothing else
// (mqttCertifiedClearanceOf), at exactly the sequence read.
//
// BOUND TO THAT TOKEN, NOT TO A SEQUENCE: a CAS that loses to a write keeping the same allocation,
// lineage, acquisition counter and token (a custody move) is re-attempted from the fresh body; a
// register naming anything else is never touched. A token already gone from the same allocation
// and acquisition is the clearance landed, whoever wrote it (a lost response of ours, or the
// holder's own exact-token drain, which writes the identical fields).
//
// Session lock NOT held on entry.
func (sess *mqttSession) clearConsumedHolderToken(subject string, seq uint64, base *mqttInflightRecord) (uint64, bool) {
	as := sess.asm
	for attempt := 0; attempt < mqttInflightStoreAttempts; attempt++ {
		next := mqttCertifiedClearanceOf(base)
		if mqttValidateInflightShape(&next) != nil {
			return 0, false
		}
		if landed, werr := as.storeInflightCAS(subject, seq, &next); werr == nil && landed != 0 {
			return landed, true
		}
		cur, smsg, lerr := as.loadInflightRecord(subject)
		switch {
		case lerr != nil:
			continue // unread: the same write is attempted again
		case smsg == nil || cur == nil || cur.Nonce != base.Nonce || cur.Lin != base.Lin || cur.Acq != base.Acq ||
			cur.State != mqttInflightPublish:
			return 0, false
		case cur.ActionToken == _EMPTY_:
			return smsg.Sequence, true
		case cur.ActionToken != base.ActionToken:
			return 0, false
		}
		base, seq = cur, smsg.Sequence
	}
	return 0, false
}

// advanceResidentAfterMarkerClearanceLocked is advanceResidentAfterClearanceLocked plus the one
// fact a certificate never changes: the marker is gone, consumed by this connection. A resident
// entry of the cleared allocation that still holds that marker as its deletion debt drops it and is
// possibly-attempted, so its next send is a DUP=1 retransmission that records no intent.
//
// Session lock held on entry.
func (sess *mqttSession) advanceResidentAfterMarkerClearanceLocked(r mqttMarkerClearance) {
	if !r.cleared || r.pre == nil {
		return
	}
	sess.advanceResidentAfterClearanceLocked(r.pre, r.preSeq, r.landed)
	if p := sess.pendingPublish[r.pre.PI]; p != nil && p.regNonce == r.pre.Nonce && p.markerSeq == r.markerSeq {
		p.markerSeq, p.intentUnresolved, p.transmitted = 0, false, true
	}
}

// clearMarkerProvenLoaded is the resume walk's marker-proven clearance of one register it loaded:
// a register at Publish carrying a token is handed to clearMarkerProvenActionToken, which re-reads
// it and proves the whole licence. On a clearance the resident entry follows it and the register's
// fresh body is returned for the walk to classify; otherwise nil, and the walk classifies what it
// loaded (a marker it finds absent is re-read against the register in any case).
//
// Session lock NOT held on entry.
func (sess *mqttSession) clearMarkerProvenLoaded(c *client, msg *StoredMsg) *StoredMsg {
	if msg == nil {
		return nil
	}
	rec, derr := mqttDecodeInflightRecord(msg.Data)
	if derr != nil || rec.ActionToken == _EMPTY_ || rec.State != mqttInflightPublish {
		return nil
	}
	r := sess.clearMarkerProvenActionToken(c, msg.Subject)
	if !r.cleared {
		return nil
	}
	mqttWarnf(c, "MQTT: the live output token on %q was cleared: its displaced holder can no longer send, "+
		"because this connection consumed its unsent marker", msg.Subject)
	sess.mu.Lock()
	sess.advanceResidentAfterMarkerClearanceLocked(r)
	sess.mu.Unlock()
	_, fresh, lerr := sess.asm.loadInflightRecord(msg.Subject)
	if lerr != nil || fresh == nil {
		return nil
	}
	return fresh
}

// clearMarkerProvenBeforeAcquire is an acquisition's chance to end a displaced holder's token by
// its marker, for a register the resume did not clear (its read failed, or it was not
// yet reached). On a clearance the section's captured send facts are refreshed with the resident
// entry: the marker it would consume as intent is gone by our own consumption, so it records no
// intent and carries DUP=1. The caller re-reads the register and re-proves everything it acts on.
//
// Session lock NOT held on entry.
func (sess *mqttSession) clearMarkerProvenBeforeAcquire(c *client, subject string, tok *mqttSendToken) bool {
	r := sess.clearMarkerProvenActionToken(c, subject)
	if !r.cleared {
		return false
	}
	sess.mu.Lock()
	sess.advanceResidentAfterMarkerClearanceLocked(r)
	if tok != nil && tok.markerSeq == r.markerSeq {
		tok.markerSeq, tok.intentUnresolved, tok.dup = 0, false, true
	}
	sess.mu.Unlock()
	return true
}
