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

// mqttReplayMaterial is what a self-contained PUBLISH is built from, first send and resend alike:
// a retained copy (m and data), or the message stored with a shared QoS 2 delivery (body and its
// digest). Verified before the entry holds it, so building a frame reads no store.
type mqttReplayMaterial struct {
	m      *mqttRetainedManifest
	data   []byte
	body   *mqttDeliveryBody
	digest string
}

// lost reports a stored message that is gone or damaged: only its digest is known.
func (mat *mqttReplayMaterial) lost() bool { return mat.m == nil && mat.body == nil }

// inc is the retained copy's payload owner, empty for a stored message.
func (mat *mqttReplayMaterial) inc() string {
	if mat == nil || mat.m == nil {
		return _EMPTY_
	}
	return mat.m.Inc
}

// expired reports a stored message past its Message Expiry Interval. Only a delivery proven unsent
// ends on it (Spec5 [3.3.2.3.3]); one the client may hold is resent to complete the exchange. A
// retained copy's expiry is judged when it is served.
func (mat *mqttReplayMaterial) expired() bool {
	if mat == nil || mat.body == nil {
		return false
	}
	_, expired := mqttForwardExpiry(mat.body.Props, mat.body.TS)
	return expired
}

// mqttPrepareReplay builds the PUBLISH for this connection. ok is false only when no framing of it
// fits the client's Maximum Packet Size.
func (cc *client) mqttPrepareReplay(pi uint16, qos byte, mat *mqttReplayMaterial, dup bool) (mqttPreparedPublish, bool) {
	b := mat.body
	if b == nil {
		return cc.mqttPrepareRetainedPublish(pi, qos, mat.m, mat.data, dup)
	}
	props, expired := mqttForwardExpiry(b.Props, b.TS)
	if expired {
		props = mqttSetMessageExpiry(b.Props, 1)
	}
	return cc.mqttPreparePublishMsgTo(cc, pi, qos, dup, b.Retain, b.SubID, b.topic(), b.Payload, props)
}

// replaySubjectVerdict is the subscribe permission of the message. A stored message names the
// subject it was published to and the group it was elected in. A retained copy never rides a shared
// subscription (Spec5 [4.8.2]), and its subject is rebuilt from its topic
// (checkRetainedTopicDenyVerdict).
func (cc *client) replaySubjectVerdict(mat *mqttReplayMaterial) mqttSubDeliveryVerdict {
	if b := mat.body; b != nil {
		return cc.checkSubDeliveryVerdict(string(b.Subject), b.queue())
	}
	subj, err := mqttTopicToNATSPubSubject([]byte(mat.m.Topic))
	if err != nil {
		return mqttSubDeliverIndeterminate
	}
	return cc.checkRetainedTopicDenyVerdict(string(subj))
}

// releaseReplaySource wakes the cleanup of what an ended or abandoned self-contained exchange was
// sent from: its stored message, or its retained copy.
//
// No lock held on entry.
func (sess *mqttSession) releaseReplaySource(p *mqttPending) {
	switch {
	case p == nil || p.kind != mqttPendingRetained:
	case p.body != _EMPTY_:
		sess.dropDeliveryBody(p.ev.gen, p.ev.lin)
	case p.retainedInc != _EMPTY_:
		sess.wakeRetainedReclaim(p.ev.gen, p.retainedInc)
	}
}

// releaseRecoveredReplaySource is releaseReplaySource for a register the resume read.
func (sess *mqttSession) releaseRecoveredReplaySource(gen string, rec *mqttInflightRecord) {
	if rec.bodySource() {
		sess.dropDeliveryBody(gen, rec.Lin)
		return
	}
	sess.wakeRetainedReclaimForPayload(gen, rec.Payload)
}
