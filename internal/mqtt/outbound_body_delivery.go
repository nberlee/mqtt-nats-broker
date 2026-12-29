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
	"time"
)

// A shared QoS 2 delivery is ELECTED AND STORED IN ONE BATCH, and only then sent.
//
// The batch that admits the exchange also writes the message's ownership record and the message itself
// (outbound_body.go). Once it landed the message is this member's for good ([MQTT-4.8.2-4]): the group
// consumer is acknowledged, and first send, resend and ending all work from the stored message.
//
// THE ALLOCATION HAS NO SOURCE (mqttNewRetainedAllocation), as a retained copy's has none. Until the
// batch lands the source stays unacknowledged on the group consumer, and the ownership record alone
// says who gets it, so nothing this session forgets or cancels can lose the message or deliver it
// twice. After the landing the exchange is a Retained entry (qos_pending.go) and takes that kind's
// paths, none of which ends it at an UNSUBSCRIBE.

// bodyFits reports whether some framing of the delivery fits the client's Maximum Packet Size.
func (d *mqttCollectedDelivery) bodyFits() bool {
	_, fits := d.cc.mqttPrepareReplay(d.adm.pi, d.adm.qos, &mqttReplayMaterial{body: d.body}, false)
	return fits
}

// storedSize bounds the message this delivery stores.
func (d *mqttCollectedDelivery) storedSize() int {
	return mqttBodyFormMax(len(d.body.Subject), len(d.body.Props), len(d.body.Payload))
}

// bodyStorable reports whether the delivery can be stored within max_payload. A PUBLISH was accepted
// within this bound (mqttQoS2FormCandidates), which is the same for every broker of one NATS deployment;
// a Will is not checked at its CONNECT.
func (d *mqttCollectedDelivery) bodyStorable() bool {
	limit := int(d.cc.srv.getOpts().MaxPayload)
	return limit <= 0 || d.storedSize() <= limit
}

// flushBodies admits collected shared QoS 2 deliveries, in batches of at most mqttStoredBatchMaxBytes and
// in their order.
//
// Session lock NOT held on entry.
func (col *mqttDeliveryCollector) flushBodies(items []*mqttCollectedDelivery) {
	for len(items) > 0 {
		n, size := 1, items[0].storedSize()
		for ; n < len(items); n++ {
			if size += items[n].storedSize(); size > mqttStoredBatchMaxBytes {
				break
			}
		}
		all := col.flushBodyBatch(items[:n:n])
		items = items[n:]
		if !all {
			// A later message does not pass one that has to be offered again.
			if len(items) > 0 {
				col.sess.withholdBodies(items)
			}
			return
		}
	}
}

// flushBodyBatch admits one batch and sends what was admitted. It reports whether every delivery that can
// be stored was admitted.
//
// Session lock NOT held on entry.
func (col *mqttDeliveryCollector) flushBodyBatch(items []*mqttCollectedDelivery) (all bool) {
	sess, c := col.sess, items[0].cc
	if col.life.over() {
		sess.withholdBodies(items)
		return false
	}
	// BEFORE ANYTHING IS STORED: a message that expired, or that this client cannot take at any framing,
	// is acknowledged for the group as any shared delivery's is. MQTT 5 allows the discard for the whole
	// group when only this member's Maximum Packet Size refuses it (3.1.2.11.4).
	live := items[:0:0]
	for _, d := range items {
		if !d.bodyStorable() {
			// Permanent, so an offer to another member would end the same way.
			c.Errorf("MQTT: a message of %d payload byte(s) on %q is dropped for shared group %q: storing its QoS 2 "+
				"delivery takes up to %d bytes, above max_payload", len(d.body.Payload), d.body.Subject, d.body.Group, d.storedSize())
			sess.releaseBodyAllocations([]*mqttCollectedDelivery{d})
			_, _ = sess.submitSourceAck(d.reply, false, nil)
			continue
		}
		if (&mqttReplayMaterial{body: d.body}).expired() || !d.bodyFits() {
			sess.releaseBodyAllocations([]*mqttCollectedDelivery{d})
			_, _ = sess.submitSourceAck(d.reply, false, nil)
			continue
		}
		live = append(live, d)
	}
	if len(live) == 0 {
		return true
	}
	order := &c.mqtt.order
	order.admit.Lock()
	all = sess.admitBodies(c, live, col.life)
	order.admit.Unlock()
	sess.sendFirstSends(c, false, col.life)
	return all
}

// releaseBodyAllocations frees allocations proven never admitted.
//
// Session lock NOT held on entry.
func (sess *mqttSession) releaseBodyAllocations(items []*mqttCollectedDelivery) {
	refs := make([]mqttRetainedRef, 0, len(items))
	for _, d := range items {
		if !d.adm.done {
			d.adm.done = true
			refs = append(refs, mqttRetainedRef{pi: d.adm.pi, nonce: d.adm.nonce})
		}
	}
	if len(refs) > 0 {
		sess.abandonRetainedSends(items[0].cc, refs)
	}
}

// withholdBodies ends deliveries proven never admitted without deciding their messages: the
// allocations go, and each source stays unacknowledged for its next offer.
//
// Session lock NOT held on entry.
func (sess *mqttSession) withholdBodies(items []*mqttCollectedDelivery) {
	var nak []string
	open := items[:0:0]
	for _, d := range items {
		if !d.adm.done {
			open = append(open, d)
		}
	}
	if len(open) == 0 {
		return
	}
	sess.releaseBodyAllocations(open)
	sess.mu.Lock()
	for _, d := range open {
		if sess.recordWithheldAttemptLocked(d.adm.jsDur, d.adm.sseq, d.reply, mqttOriginOf(d.sub, d.cc)) == mqttWithheldNAKOwed {
			nak = append(nak, d.reply)
		}
	}
	sess.mu.Unlock()
	for _, reply := range nak {
		sess.jsa.sendMsg(reply, AckNak)
	}
}

// mqttBodyRun is one flush's admission: its deliveries by allocation, and what every attempt shares.
type mqttBodyRun struct {
	c    *client
	gen  string
	ent  mqttOutboundEntitlement
	life *mqttDeliveryLifecycle
	of   map[*mqttBatchAdmission]*mqttCollectedDelivery
}

func (run *mqttBodyRun) deliveries(adms []*mqttBatchAdmission) []*mqttCollectedDelivery {
	ds := make([]*mqttCollectedDelivery, len(adms))
	for i, a := range adms {
		ds[i] = run.of[a]
	}
	return ds
}

// withholdUnlanded ends admissions proven never landed.
func (run *mqttBodyRun) withholdUnlanded(adms []*mqttBatchAdmission) {
	sess := run.c.mqtt.sess
	for _, a := range adms {
		sess.finishAdmissionCustody(run.gen, a.nonce)
	}
	sess.withholdBodies(run.deliveries(adms))
}

// admitBodies admits a batch and gives each landed delivery its place in the connection's send order. It
// reports whether all of them landed.
//
// Session lock NOT held on entry; order.admit held.
func (sess *mqttSession) admitBodies(c *client, items []*mqttCollectedDelivery, life *mqttDeliveryLifecycle) bool {
	as := sess.asm
	ent, entOK := c.outboundEntitlement()
	if as == nil || !entOK {
		sess.withholdBodies(items)
		return false
	}
	gen, open := sess.openBodyAdmissions(as, items)
	run := &mqttBodyRun{c: c, gen: gen, ent: ent, life: life, of: make(map[*mqttBatchAdmission]*mqttCollectedDelivery, len(open))}
	adms := make([]*mqttBatchAdmission, len(open))
	for i, d := range open {
		adms[i], run.of[d.adm] = d.adm, d
	}
	defer func() {
		for _, a := range adms {
			sess.finishAdmissionCustody(gen, a.nonce)
		}
	}()
	fg := sess.announceForegroundAuthority()
	defer fg.release()
	all := run.admitInOrder(adms, fg.budget(mqttForegroundAcquireAttempts))
	// What could not be opened is behind everything admitted.
	sess.withholdBodies(items[len(open):])
	return all && len(open) == len(items)
}

// admitInOrder admits deliveries in one batch. It reports false when it stopped before the last one: the ones
// it did not admit are withheld, so none of them passes an earlier one.
//
// A REFUSAL KEEPS THE ORDER. A stale expectation is attempted again under the delivery entrance's budget,
// after the ownerships say whose each message is now. An identifier whose slot is occupied ends its
// delivery and those behind it, whose next offers take other identifiers. Any other refusal may be one
// delivery's fault, so the first is tried alone and the rest after it.
//
// AN UNRESOLVED ATTEMPT MAY HAVE LANDED: the connection is closed and the resume reads what stands. A
// later tenure's authority stops an attempt still on its way.
func (run *mqttBodyRun) admitInOrder(adms []*mqttBatchAdmission, budget int) bool {
	c, sess := run.c, run.c.mqtt.sess
	as := sess.asm
	ext := newDeliveryContentionExtension(sess, c, run.life)
	complete := true
	for attempt := 0; len(adms) > 0; attempt++ {
		if run.life.over() {
			run.withholdUnlanded(adms)
			return false
		}
		entries := make([]mqttAdmitPublishesEntry, len(adms))
		for i, a := range adms {
			entries[i] = mqttAdmitPublishesEntry{Register: a.rec, Shared: a.shared, Body: run.of[a].stored}
		}
		out, err := sess.admitWrite(false, func() (mqttOpOutcome, error) {
			return sess.jsa.opAdmitPublishes(&mqttAdmitPublishesRequest{
				ID: sess.id, Epoch: as.sessStreamEpoch, Txn: mqttNewInflightNonce(), Op: "op-admit-publishes",
				Gen: run.ent.Gen, Tenure: run.ent.Tenure, Entries: entries,
			})
		})
		switch sess.settleBatchAttempt(run.gen, adms, out, err) {
		case mqttTransitionLanded, mqttTransitionSuperseded:
			for _, a := range adms {
				a.stored, a.done = true, true
			}
			return sess.placeLandedBodies(c, run.gen, run.deliveries(adms)) && complete
		case mqttTransitionRetired:
			return false
		case mqttTransitionUnresolved:
			c.Errorf("MQTT: the admission of %d shared QoS 2 deliveries for client %q could not be resolved: %v",
				len(adms), sess.id, err)
			for _, a := range adms {
				a.done = true
			}
			sess.oweRetainedClose(c, adms[0].pi, adms[0].nonce, "admitted PUBLISH")
			return false
		}
		if errors.Is(err, errMQTTEntitlementEnded) || errors.Is(sess.relieveReceiptBudget(err, run.gen), errMQTTReceiptPressure) {
			run.withholdUnlanded(adms)
			return false
		}
		kept, stop := sess.redecideBatch(c, adms, run.withholdUnlanded)
		adms, complete = kept, complete && !stop
		if len(adms) == 0 {
			return complete
		}
		if !mqttIsStaleExpectation(err) {
			if len(adms) == 1 {
				c.Errorf("MQTT: unable to admit a shared QoS 2 delivery for client %q: %v", sess.id, err)
				run.withholdUnlanded(adms)
				return false
			}
			if !run.admitInOrder(adms[:1], budget) {
				run.withholdUnlanded(adms[1:])
				return false
			}
			return run.admitInOrder(adms[1:], budget) && complete
		}
		ext.noteWrite(err)
		if attempt+1 < budget {
			if out.Handle != nil {
				sess.authorityContentionWait()
			}
		} else if !ext.extend(attempt+1, err) {
			c.Errorf("MQTT: unable to admit %d shared QoS 2 deliveries for client %q: %v", len(adms), sess.id, err)
			run.withholdUnlanded(adms)
			return false
		}
		for k, a := range adms {
			if cur, smsg, lerr := as.loadInflightRecord(a.subject); lerr != nil || smsg != nil || cur != nil {
				run.withholdUnlanded(adms[k:])
				adms, complete = adms[:k], false
				break
			}
		}
	}
	return complete
}

// openBodyAdmissions opens the custody reservation of every delivery in one critical section and builds
// what its admission writes: the message to store, and the register that names it by its digest. A
// delivery that is no longer its allocation's, or that cannot be stored, ends the list.
//
// Session lock NOT held on entry.
func (sess *mqttSession) openBodyAdmissions(as *mqttAccountSessionManager, items []*mqttCollectedDelivery) (gen string, open []*mqttCollectedDelivery) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	gen = sess.gen
	for _, d := range items {
		a, b := d.adm, d.body
		b.Epoch, b.IDHash, b.Gen, b.Nonce, b.PI = as.sessStreamEpoch, sess.idHash, gen, a.nonce, a.pi
		data, digest, err := mqttEncodeDeliveryBody(b)
		if err != nil {
			mqttWarnf(d.cc, "MQTT: a shared QoS 2 delivery for client %q cannot be stored: %v", sess.id, err)
			return gen, open
		}
		rec := &mqttInflightRecord{PI: a.pi, QoS: a.qos, Nonce: a.nonce, Lin: a.nonce, State: mqttInflightPublish,
			Claim: sess.regClaim, ClaimSeq: sess.seq, Body: digest}
		if mqttValidateInflightShape(rec) != nil || !sess.openAdmissionCustodyLocked(gen, a.pi, a.nonce) {
			return gen, open
		}
		d.stored, a.rec, a.subject = data, rec, mqttInflightSubject(sess.idHash, gen, a.pi)
		open = append(open, d)
	}
	return gen, open
}

// placeLandedBodies promotes landed deliveries, places them in the send order and acknowledges their
// sources. A delivery whose records cannot be read back stands all the same, so it and those behind
// it are left to the resume of a closed connection.
//
// The acknowledgement is not waited for: a lost one brings an offer that reads the final ownership and
// acknowledges again.
//
// Session lock NOT held on entry; order.admit held.
func (sess *mqttSession) placeLandedBodies(c *client, gen string, items []*mqttCollectedDelivery) bool {
	for attempt := 0; len(items) > 0; attempt++ {
		if attempt == mqttRetainedStepAttempts {
			sess.oweRetainedClose(c, items[0].adm.pi, items[0].adm.nonce, "admitted PUBLISH")
			break
		}
		if attempt > 0 {
			time.Sleep(mqttRetainedStepBackoff(attempt - 1))
		}
		subjects := make([]string, 0, 2*len(items))
		for _, d := range items {
			subjects = append(subjects, d.adm.subject, d.adm.subject+"."+mqttInflightMarkerSuffix)
		}
		resps, err := sess.asm.loadInflightRecordsMulti(subjects)
		if err != nil || len(resps) != len(subjects) {
			continue
		}
		placed := 0
		for i, d := range items {
			slot, markerSeq := mqttLandedPair(d.adm, resps[2*i], resps[2*i+1])
			if slot == nil {
				break
			}
			if !sess.placeLandedBody(c, gen, d, *slot, markerSeq) {
				sess.oweRetainedClose(c, d.adm.pi, d.adm.nonce, "admitted PUBLISH")
				return false
			}
			_, _ = sess.submitSourceAck(d.reply, false, nil)
			placed++
		}
		items = items[placed:]
	}
	return len(items) == 0
}

// mqttLandedPair is the slot of a landed register and the sequence of its unsent marker, or nil when the
// answers are not both this allocation's.
func mqttLandedPair(a *mqttBatchAdmission, reg, marker *JSApiMsgGetResponse) (*mqttInflightSlotRef, uint64) {
	if mqttClassifyMsgGetResponse(reg) != mqttInflightResponsePresent ||
		mqttClassifyMsgGetResponse(marker) != mqttInflightResponsePresent {
		return nil, 0
	}
	rec, rerr := mqttDecodeInflightRecord(reg.Message.Data)
	mk, merr := mqttDecodeInflightMarker(marker.Message.Data)
	if rerr != nil || merr != nil || rec.Nonce != a.nonce || mk.Nonce != a.nonce {
		return nil, 0
	}
	return mqttSlotRefFromRecord(a.subject, reg.Message.Sequence, rec), marker.Message.Sequence
}

// placeLandedBody promotes one allocation and queues its first send, in one critical section.
func (sess *mqttSession) placeLandedBody(c *client, gen string, d *mqttCollectedDelivery, slot mqttInflightSlotRef, markerSeq uint64) bool {
	a := d.adm
	l := mqttLandedRegister{gen: gen, pi: a.pi, regSeq: slot.seq, nonce: a.nonce, lin: a.rec.Lin, qos: a.qos}
	mat := &mqttReplayMaterial{body: d.body, digest: a.rec.Body}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	prev := sess.pendingPublish[a.pi]
	if prev == nil || !prev.regPending || prev.regNonce != a.nonce ||
		!sess.setPendingLocked(mqttPendingPublishMap, a.pi, mqttExpectExactly(prev),
			mqttPromoteBodyLanded(prev, l, markerSeq, slot, a.rec.Body)) {
		return false
	}
	c.queueFirstSendLocked(mqttRetainedFrame{pi: a.pi, nonce: a.nonce, qos: a.qos}, mat, nil)
	return true
}
