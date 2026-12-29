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

import "sync"

// The order in which one connection first sends its SELF-CONTAINED packets: the PUBLISHes of retained
// copies and of stored messages, in the order they were admitted, and their PUBRELs, in the order the
// PUBREC handlers and the background continuations hand them over.
//
// A resume resends the PUBLISHes in the stream order of their records, so the first sends have to follow
// it too ([MQTT-4.6.0-1]). A PUBREL normally follows the order of the canonical records, which a resume
// uses; one whose PUBREC was resolved in the background can come later (docs/CONFORMANCE.md). None of these packets has a source that offers it again: one
// that could not be sent stays the head of its queue, retried with the owed budget, and the ones behind
// it wait. The wait ends when the head was written or disposed of, never at the client's answer. An
// exhausted head closes the connection, and the resume takes the order from the records.
//
// The queues are the CONNECTION's. They end with it, and nothing carries them over.
type mqttSendOrder struct {
	// admit is held from an admission's submission until its deliveries stand in pubs, so that the queue
	// order is the stream order for the two kinds together. Taken before a foreground announcement:
	// the retained driver's settlement, under it, waits for announcements to end.
	admit sync.Mutex

	// The rest is guarded by the session lock. owned: one goroutine is sending the head, or the
	// continuation worker owes it. Only the owner sends.
	pubs      []*mqttFirstSend
	pubsOwned bool
	rels      []mqttQueuedPubRel
	relsOwned bool
	// over: the connection ended with a head unsent. Nothing is queued or sent any more.
	over bool
}

// mqttFirstSend is one admitted self-contained PUBLISH on its way to its first send.
type mqttFirstSend struct {
	f   mqttRetainedFrame
	mat *mqttReplayMaterial
	// r is a retained copy's replay object, nil for a stored message.
	r *mqttRetainedReplay
	// done is closed when the PUBLISH was written or disposed of, or the queue ended.
	done chan struct{}
}

type mqttQueuedPubRel struct {
	pi    uint16
	nonce string
}

// queueFirstSendLocked gives an admitted PUBLISH its place.
//
// Session lock held on entry, in the section that promoted the allocation; order.admit held.
func (c *client) queueFirstSendLocked(f mqttRetainedFrame, mat *mqttReplayMaterial, r *mqttRetainedReplay) *mqttFirstSend {
	fs := &mqttFirstSend{f: f, mat: mat, r: r, done: make(chan struct{})}
	if o := &c.mqtt.order; o.over {
		close(fs.done)
	} else {
		o.pubs = append(o.pubs, fs)
	}
	return fs
}

// sendFirstSends sends the queued PUBLISHes unless another goroutine is sending them. life, when
// set, is the delivery callback's: once it is over the callback starts no send, and the continuation
// worker takes the queue, because no re-offer would.
//
// No lock held on entry.
func (sess *mqttSession) sendFirstSends(c *client, background bool, life *mqttDeliveryLifecycle) {
	o := &c.mqtt.order
	sess.mu.Lock()
	owner := !o.pubsOwned && !o.over && len(o.pubs) > 0
	o.pubsOwned = o.pubsOwned || owner
	sess.mu.Unlock()
	for owner {
		owner = sess.sendFirstHead(c, background, life)
	}
}

// sendFirstHead makes one attempt for the head and reports whether the caller still owns a queue with
// a next head.
//
// No lock held on entry; the caller owns pubs.
func (sess *mqttSession) sendFirstHead(c *client, background bool, life *mqttDeliveryLifecycle) bool {
	o := &c.mqtt.order
	sess.mu.Lock()
	if o.over || len(o.pubs) == 0 {
		o.pubsOwned = false
		sess.mu.Unlock()
		return false
	}
	h := o.pubs[0]
	sess.mu.Unlock()
	if (life != nil && life.over()) || !sess.transmitRetained(c, h.r, h.f, h.mat, background) {
		sess.ownRetainedOwed(c, h.f.pi, h.f.nonce, mqttRetainedOwedPublish)
		return false
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if o.over {
		return false
	}
	o.pubs[0] = nil
	o.pubs = o.pubs[1:]
	close(h.done)
	if len(o.pubs) == 0 {
		o.pubs, o.pubsOwned = nil, false
	}
	return o.pubsOwned
}

// resendOwedHead is the continuation worker's attempt for the head it owes. Settled, the worker sends
// what waited behind it.
//
// No lock held on entry.
func (sess *mqttSession) resendOwedHead(c *client, nonce string) bool {
	o := &c.mqtt.order
	sess.mu.Lock()
	var h *mqttFirstSend
	if !o.over && len(o.pubs) > 0 && o.pubs[0].f.nonce == nonce {
		h = o.pubs[0]
	}
	sess.mu.Unlock()
	if h == nil {
		return true
	}
	if !sess.transmitRetained(c, h.r, h.f, h.mat, true) {
		return false
	}
	sess.mu.Lock()
	if o.over {
		sess.mu.Unlock()
		return true
	}
	o.pubs = o.pubs[1:]
	close(h.done)
	sess.mu.Unlock()
	for sess.sendFirstHead(c, true, nil) {
	}
	return true
}

// queuePubRel gives an exchange's PUBREL its place and sends the queue unless another goroutine does.
//
// No lock held on entry.
func (sess *mqttSession) queuePubRel(c *client, pi uint16) {
	o := &c.mqtt.order
	sess.mu.Lock()
	rel := sess.pendingPubRel[pi]
	if rel == nil || o.over {
		sess.mu.Unlock()
		return
	}
	o.rels = append(o.rels, mqttQueuedPubRel{pi: pi, nonce: rel.regNonce})
	owner := !o.relsOwned
	o.relsOwned = true
	sess.mu.Unlock()
	if owner {
		sess.sendPubRels(c, nil)
	}
}

// sendPubRels sends the queued PUBRELs until none is left or the head could not be sent, which the
// continuation worker then owes.
//
// No lock held on entry; the caller owns rels.
func (sess *mqttSession) sendPubRels(c *client, admit func() bool) {
	o := &c.mqtt.order
	for {
		sess.mu.Lock()
		if o.over || len(o.rels) == 0 {
			o.rels, o.relsOwned = nil, false
			sess.mu.Unlock()
			return
		}
		h := o.rels[0]
		sess.mu.Unlock()
		if !sess.emitRetainedPubRelOnce(c, h.pi, h.nonce, admit) {
			sess.ownRetainedOwed(c, h.pi, h.nonce, mqttRetainedOwedPubRel)
			return
		}
		sess.popPubRel(c, h.nonce)
	}
}

// resendOwedPubRel is the continuation worker's attempt for the PUBREL it owes.
//
// No lock held on entry.
func (sess *mqttSession) resendOwedPubRel(c *client, pi uint16, nonce string) bool {
	if !sess.emitRetainedPubRelOnce(c, pi, nonce, sess.admitBackgroundAuthority) {
		return false
	}
	if sess.popPubRel(c, nonce) {
		sess.sendPubRels(c, sess.admitBackgroundAuthority)
	}
	return true
}

// popPubRel removes the head when it is nonce's.
func (sess *mqttSession) popPubRel(c *client, nonce string) bool {
	o := &c.mqtt.order
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if len(o.rels) == 0 || o.rels[0].nonce != nonce {
		return false
	}
	o.rels = o.rels[1:]
	return true
}

// endSendOrder ends a connection's queues, releasing whoever waits on them: the connection closed, or
// the session serves another, whose resume sends what they held.
//
// No lock held on entry.
func (sess *mqttSession) endSendOrder(c *client) {
	o := &c.mqtt.order
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if o.over {
		return
	}
	o.over = true
	for _, h := range o.pubs {
		close(h.done)
	}
	o.pubs, o.rels = nil, nil
}
