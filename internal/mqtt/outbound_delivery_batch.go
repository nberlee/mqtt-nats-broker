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

// A subscription's QoS 1/2 offers that are already queued are read together, and their fresh
// deliveries admitted in one batch.

package mqtt

// mqttHeldOffer is one QoS 1/2 offer a subscription's delivery callback holds: everything its
// processing reads, owned. The header length is the offer's own — the per-subscription delivery
// client's is overwritten for every message the connection layer dispatches.
type mqttHeldOffer struct {
	subject string
	reply   string
	rmsg    []byte
	hdr     int
}

// mqttCollectedDelivery is one fresh delivery the callback has allocated and collected for a
// batched admission, with what its send section needs. Its message expiry is judged at the flush,
// once, against the ORIGINAL properties.
type mqttCollectedDelivery struct {
	adm    *mqttBatchAdmission
	sub    *subscription
	pc, cc *client
	// lic is the deciding connection's licence, taken when the delivery was collected: an expiry
	// drop at the flush executes that connection's decision.
	lic         mqttDestroyLicence
	reply       string
	expirable   bool
	retainAsPub bool
	subID       int
	topic       []byte
	msg         []byte
	props       []byte
	// body is set for a shared QoS 2 delivery: the message its admission stores, from which it is sent
	// (outbound_body_delivery.go); stored is its encoding. topic, msg and props are then unset.
	body   *mqttDeliveryBody
	stored []byte
}

// mqttDeliveryCollector carries one run's collected deliveries until they are admitted and sent.
// It belongs to the subscription's dispatch goroutine for the length of one callback.
type mqttDeliveryCollector struct {
	sess *mqttSession
	// life is the callback's delivery lifecycle, handed to every step the callback reaches.
	life  *mqttDeliveryLifecycle
	items []*mqttCollectedDelivery
	// fastSent counts the fast-path frames this callback consumed: a callback that consumed any
	// writes the QoS 1 checkpoint once, at its end (qos1_checkpoint_writer.go).
	fastSent int
	// reached counts the offers whose processing passed the delivery-done seam's point, so the
	// callback fires the seam for each once it has flushed (mqttDeliverQoS12Offer).
	reached int
	// elections are the ownerships read for this callback's shared offers (readElections).
	elections map[mqttElectionSource]mqttOwnershipRead
}

// mqttTestHeldOffersHook observes a subscription's held offers each time one is held. Nil in
// production.
var mqttTestHeldOffersHook = new(mqttKnob[func(sub *subscription, held int)])

// mqttTestDeliveryFlushHook runs at the start of every non-empty flush, before the collected
// deliveries' expiry is judged. Nil in production.
var mqttTestDeliveryFlushHook = new(mqttKnob[func(sess *mqttSession, n int)])

// mqttTestDeliveryOfferHook runs in the processing callback as each offer's processing starts, held
// or its own, after the lifecycle allowed it; col identifies the callback. Nil in production.
var mqttTestDeliveryOfferHook = new(mqttKnob[func(sub *subscription, reply string, col *mqttDeliveryCollector)])

// mqttTestOfferContinuationHook observes an offer starting its own work after a flush, by site:
// "terminal", "drain-resolve", "drain-finalize", "denied", "retired". Nil in production.
var mqttTestOfferContinuationHook = new(mqttKnob[func(site string)])

// mqttTestDeliveryCallbackDoneHook runs once as a processing callback returns, after its last
// flush. Nil in production.
var mqttTestDeliveryCallbackDoneHook = new(mqttKnob[func(sub *subscription, col *mqttDeliveryCollector)])

// mqttDeliverMsgCbQoS12 is the callback attached to a JS durable subscription for a MQTT QoS 1+
// sub.
//
// ONE OFFER AT A TIME, IN THE ORDER JETSTREAM OFFERS THEM, on the subscription's one dispatch
// goroutine: that is the carrier of a non-shared subscription's per-(Topic, QoS) order
// (MQTT-4.6.0-6), and it is unchanged. What changes is how many offers one callback processes. An
// offer of a non-shared subscription that has more offers queued behind it is HELD (nothing is
// read, allocated, acknowledged or recorded for it), up to the batch bound; the callback that finds
// nothing more queued, or the bound reached, processes every held offer and then its own, in
// arrival order, collecting the fresh deliveries among them, and admits and sends what it collected
// (mqttDeliverQoS12Offer). An offer is never held when nothing is queued behind it, so a delivery
// at rest is processed by the callback that received it, with no added delay.
//
// A held offer is an unacknowledged JetStream delivery exactly like those still queued in the
// connection layer: if the subscription stops (unsubscribe, a re-SUBSCRIBE replacing it, the
// connection closing), neither is processed and AckWait re-offers both.
//
// A RETIREMENT WAITS FOR THIS CALLBACK'S LEASE, so the callback stops starting work once its
// lifecycle has ended (mqttDeliveryLifecycle): an offer not yet processed is recorded withheld, as
// a refused callback's is, and every later step it would have reached gives up as that step's own
// refusal or exhaustion does.
func mqttDeliverMsgCbQoS12(sub *subscription, pc *client, _ *Account, subject, reply string, rmsg []byte) {
	if mqttDeliveryHoldable(sub) && mqttMoreQueued(sub) && len(sub.held) < mqttAdmissionBatchMax-1 && mqttHeldFits(sub, rmsg) {
		// A RE-OFFER OF AN OFFER ALREADY HELD is dropped; the held one keeps its position and
		// acknowledges the same stream sequence.
		if !mqttHeldOfferListed(sub.held, reply) {
			sub.held = append(sub.held, mqttHeldOffer{subject: subject, reply: reply, rmsg: rmsg, hdr: pc.pa.hdr})
		}
		if h := mqttTestHeldOffersHook.Get(); h != nil {
			h(sub, len(sub.held))
		}
		return
	}
	held := sub.held
	sub.held = nil
	sess := sub.client.mqtt.sess
	col := &mqttDeliveryCollector{sess: sess, life: newDeliveryLifecycle(sess, sub.client)}
	own := pc.pa.hdr
	col.readElections(sub, append(held[:len(held):len(held)], mqttHeldOffer{subject: subject, reply: reply, rmsg: rmsg, hdr: own}))
	for _, h := range held {
		if col.life.over() {
			sess.recordWithheldStopped(col.life, sub, h.reply)
			continue
		}
		if oh := mqttTestDeliveryOfferHook.Get(); oh != nil {
			oh(sub, h.reply, col)
		}
		pc.pa.hdr = h.hdr
		mqttDeliverQoS12Offer(sub, pc, h.subject, h.reply, h.rmsg, col)
	}
	pc.pa.hdr = own
	if !mqttHeldOfferListed(held, reply) {
		if col.life.over() {
			sess.recordWithheldStopped(col.life, sub, reply)
		} else {
			if oh := mqttTestDeliveryOfferHook.Get(); oh != nil {
				oh(sub, reply, col)
			}
			mqttDeliverQoS12Offer(sub, pc, subject, reply, rmsg, col)
		}
	}
	col.flush()
	if col.fastSent > 0 {
		sess.checkpointAtCallbackBoundary(col.life)
	}
	if dh := mqttTestDeliveryDoneHookV.Load(); dh != nil {
		for i := 0; i < col.reached; i++ {
			(*dh)(sub)
		}
	}
	if ch := mqttTestDeliveryCallbackDoneHook.Get(); ch != nil {
		ch(sub, col)
	}
}

// mqttDeliveryHoldable reports whether this subscription's offers may be held: a non-shared QoS 1/2
// subscription, or a shared one granted QoS 1 or 2. Its collected offers are the fresh register-backed
// deliveries (publish_deliver.go's batchable: a non-shared QoS 2 one, a shared one with its
// acquisition); a shared QoS 0 delivery and a hand-back flush what was collected before acting.
func mqttDeliveryHoldable(sub *subscription) bool {
	cc := sub.client
	if cc == nil || cc.mqtt == nil || cc.mqtt.sess == nil {
		return false
	}
	sess := cc.mqtt.sess
	sess.mu.Lock()
	ok := sub.mqtt != nil && (!sub.mqtt.shared || sub.mqtt.qos > 0)
	sess.mu.Unlock()
	return ok
}

// handBackAfterFlushLocked hands a re-offered source back to its group AFTER the deliveries collected
// before it are admitted and sent, so its paced NAK never overtakes them. The flush runs unlocked, so
// the HandBack is re-checked for the same source under the lock it is submitted under; a HandBack
// gone meanwhile leaves the reply unanswered (no output, no positive acknowledgement): the group
// re-offers it at AckWait. A source disposition with no client output, it is submitted whether or
// not the callback's lifecycle still lasts.
//
// Session lock held on entry; released on return.
func (sess *mqttSession) handBackAfterFlushLocked(col *mqttDeliveryCollector, dur string, sseq uint64, reply string) {
	col.unlockAndFlush(sess)
	sess.mu.Lock()
	if sess.sourceHandBackHeldLocked(dur, sseq) {
		sess.handBackLocked(reply)
	}
	sess.mu.Unlock()
}

// mqttMoreQueued reports whether another offer is queued behind the one whose callback is running.
// The connection layer counts the running one until its callback returns, hence more than one.
func mqttMoreQueued(sub *subscription) bool {
	f, _ := sub.queued.Load().(func() int)
	return f != nil && f() > 1
}

// mqttStoredBatchMaxBytes bounds the messages that one admission batch stores, in bytes. The server keeps
// a batch in memory until its commit and replicates it as one entry. One message is always allowed,
// whatever its size: max_payload already bounds it.
const mqttStoredBatchMaxBytes = 4 << 20

// mqttHeldFits reports whether a shared subscription may hold another offer: its batch stores the
// messages. A non-shared delivery's batch does not.
func mqttHeldFits(sub *subscription, rmsg []byte) bool {
	n := len(rmsg)
	for _, h := range sub.held {
		n += len(h.rmsg)
	}
	return !sub.mqtt.shared || n <= mqttStoredBatchMaxBytes
}

// mqttHeldOfferListed reports whether an offer of reply's stream sequence is already held.
func mqttHeldOfferListed(held []mqttHeldOffer, reply string) bool {
	seq, _, _, _, _ := ackReplyInfo(reply)
	if seq == 0 {
		return false
	}
	for _, h := range held {
		if hs, _, _, _, _ := ackReplyInfo(h.reply); hs == seq {
			return true
		}
	}
	return false
}

// collect adds one fresh delivery, flushing when the batch is full. A batch holds deliveries of one
// kind: with a stored message, or with a source.
func (col *mqttDeliveryCollector) collect(d *mqttCollectedDelivery) {
	if n := len(col.items); n > 0 && (col.items[n-1].body == nil) != (d.body == nil) {
		col.flush()
	}
	col.items = append(col.items, d)
	if len(col.items) >= mqttAdmissionBatchMax {
		col.flush()
	}
}

// unlockAndFlush releases the session lock and flushes: the exit of the delivery's decision region
// for every offer that does not join the collector, so whatever it does next — an acknowledgement,
// a NAK, a synchronous JetStream request, a wait, a send — follows the deliveries collected ahead
// of it.
//
// It reports whether the callback's lifecycle still lasts after the flush. THE FLUSH RUNS WHAT WERE
// EARLIER CALLBACKS before batching, and this offer's would have been refused had the retirement
// begun during them, so an offer starts no fresh work of its own after a flush that ends the
// lifecycle; it still settles a decision it made under the lock (an acknowledgement of a declined
// offer, a withheld record). TestDeliveryOfferHasOneUnflushedExit holds every exit to that.
//
// Session lock held on entry; released on return.
func (col *mqttDeliveryCollector) unlockAndFlush(sess *mqttSession) bool {
	sess.mu.Unlock()
	return col.flushLasts()
}

// flushLasts flushes and reports whether the callback's lifecycle still lasts (unlockAndFlush).
//
// Session lock NOT held on entry.
func (col *mqttDeliveryCollector) flushLasts() bool {
	col.flush()
	return !col.life.over()
}

// flush admits the collected deliveries in one batch and sends each admitted one, in order, each
// send section ended before the next one writes.
//
// Session lock NOT held on entry.
func (col *mqttDeliveryCollector) flush() {
	if col == nil || len(col.items) == 0 {
		return
	}
	items := col.items
	col.items = nil
	sess := col.sess
	if h := mqttTestDeliveryFlushHook.Get(); h != nil {
		h(sess, len(items))
	}
	if items[0].body != nil {
		col.flushBodies(items)
		return
	}
	// MESSAGE EXPIRY, judged here and only here for a collected delivery: one reduction of the
	// ORIGINAL interval by the time the message waited in the server. Only a delivery proven never
	// transmitted may be dropped on expiry ([MQTT-4.4.0-1]).
	expired := make([]bool, len(items))
	for i, d := range items {
		if len(d.props) > 0 && d.expirable {
			_, _, _, ts, _ := ackReplyInfo(d.reply)
			props, gone := mqttForwardExpiry(d.props, ts)
			if gone {
				expired[i] = true
				continue
			}
			d.props = props
		}
	}
	// IN ORDER: an expired delivery's disposal (a durable cleanup and its source acknowledgement)
	// waits for the live deliveries collected ahead of it to be admitted and sent, exactly as a
	// later offer's effects do; the live ones after it form the next batch.
	//
	// An expired delivery's disposal is work of its own: once the lifecycle has ended it and every
	// later delivery are abandoned instead, unacknowledged, as admission would abandon them.
	var live []*mqttCollectedDelivery
	for i, d := range items {
		if !expired[i] {
			live = append(live, d)
			continue
		}
		col.admitAndSend(live)
		live = nil
		if col.life.over() {
			col.abandon(items[i:])
			return
		}
		sess.discardUnsentDelivery(d.cc, d.adm.pi, &mqttEntryIdentity{jsDur: d.adm.jsDur, sseq: d.adm.sseq, nonce: d.adm.nonce}, d.lic, d.reply)
	}
	col.admitAndSend(live)
}

// admitAndSend admits collected deliveries in one batch, acquires the admitted ones' PUBLISH
// actions together, and writes them in order, each send section ended before the next one writes
// (sendAdmittedPublishes).
//
// Session lock NOT held on entry.
func (col *mqttDeliveryCollector) admitAndSend(live []*mqttCollectedDelivery) {
	if len(live) == 0 {
		return
	}
	sess := col.sess
	// NO ADMISSION STARTS once the lifecycle has ended: the collected deliveries are abandoned as a
	// batch without an entitlement abandons them.
	if col.life.over() {
		col.abandon(live)
		return
	}
	adms := make([]*mqttBatchAdmission, len(live))
	for i, d := range live {
		adms[i] = d.adm
	}
	sess.admitInflightPublishBatch(live[0].cc, adms, col.life)
	sess.sendAdmittedPublishes(live, col.life)
}

// abandon releases collected deliveries no admission will take, as abandonInflightRegister releases
// an admission that gives up: the identifier excluded until settled, the source left
// unacknowledged and recorded withheld.
//
// Session lock NOT held on entry.
func (col *mqttDeliveryCollector) abandon(items []*mqttCollectedDelivery) {
	for _, d := range items {
		if d.adm.done {
			continue
		}
		col.sess.abandonInflightRegister(d.lic, d.adm.pi, d.adm.jsDur, d.adm.sseq, d.adm.nonce)
		d.adm.done = true
	}
}
