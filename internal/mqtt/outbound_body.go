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
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// The BODY of a self-contained shared QoS 2 delivery: everything its PUBLISH is rebuilt from.
//
// A QoS 2 delivery elected for one member of a group must outlive the group consumer: once it is
// stored the source is acknowledged, and [MQTT-4.8.2-4] keeps it owed to that member after an
// UNSUBSCRIBE. So the delivery carries its message with it, created by its own admission batch.
//
// Create-only, never rewritten, and without a duty of its own: it is named by its exchange's nonce,
// and the exchange's duty covers it. It stands until its exchange ended or was abandoned, which are the
// facts after which no PUBLISH of it can be owed; a PUBREC alone does not delete it. Whoever records
// that ending deletes it, and two owners guarantee it: the discard of a generation is not complete, and
// the floor reclaims no exchange, while the body stands.
//
// Stored as ONE bounded JSON line, a newline, and the payload as it was published, so a payload is
// neither escaped nor encoded. The register and the exchange carry the digest of the WHOLE stored
// message, so one comparison covers the subject, the properties and the payload, and a body that
// belongs to another exchange cannot pass for this one's.

// mqttBodyClassTk is the body's record class.
const mqttBodyClassTk = "body"

// mqttBodyFixedMetaMax bounds the metadata line without its two variable members, both of which are
// base64: every other member is a fixed-width token or a number.
const mqttBodyFixedMetaMax = 320

// mqttAtomicBatchMessages is the server's default bound on one atomic batch.
const mqttAtomicBatchMessages = 1000

// mqttBodyMemberHeaderMax is the header an admission batch puts on a body member: never the last member,
// and create-only, so only the batch sequence varies in width.
var mqttBodyMemberHeaderMax = func() int {
	_, hdr := mqttFrameBatchWrite(0, nil, mqttNewInflightNonce(), mqttAtomicBatchMessages, false)
	return hdr
}()

// mqttBodyFormMax bounds the message an admission batch stores as the body of a PUBLISH with this many
// bytes of subject, properties and payload.
func mqttBodyFormMax(subject, props, payload int) int {
	return mqttBodyMemberHeaderMax + mqttBodyFixedMetaMax + base64.StdEncoding.EncodedLen(subject) +
		base64.StdEncoding.EncodedLen(props) + 1 + payload
}

func mqttBodySubject(idHash, gen, nonce string) string {
	return mqttOutboundRecordSubjectPrefix() + mqttBodyClassTk + "." + idHash + "." + gen + "." + nonce
}

// mqttDeliveryBody is the decoded record.
type mqttDeliveryBody struct {
	Epoch  string `json:"epoch"`
	IDHash string `json:"id_hash"`
	Gen    string `json:"gen"`
	Nonce  string `json:"nonce"`
	PI     uint16 `json:"pi"`
	// Seq, TS, Group and Inc are the source: the message on $MQTT_msgs and the group incarnation it
	// was elected in. History, not a coordinate anything may ask a consumer about.
	Seq   uint64 `json:"seq"`
	TS    int64  `json:"ts"`
	Group string `json:"group"`
	Inc   uint64 `json:"inc"`
	// Subject is the NATS subject the message was published to. The topic is derived from it and
	// not the reverse, because the conversion to a topic loses characters and a later authorization
	// needs the exact subject. Bytes, so that no subject is altered by its encoding.
	Subject []byte `json:"subject"`
	// Props is the publisher's own properties block; the expiry is judged against TS at each send.
	Props []byte `json:"props,omitempty"`
	// SubID and Retain are facts about THIS delivery ([MQTT-3.8.4-3] makes a later SUBSCRIBE a new
	// subscription): the Subscription Identifier, and the RETAIN flag Retain As Published kept.
	SubID  int  `json:"sub_id,omitempty"`
	Retain bool `json:"retain,omitempty"`
	// Bytes is the payload's length.
	Bytes int `json:"bytes"`

	Payload []byte `json:"-"`
}

var (
	mqttBodyRequired = map[string]struct{}{
		"epoch": {}, "id_hash": {}, "gen": {}, "nonce": {}, "pi": {}, "seq": {}, "ts": {}, "group": {},
		"inc": {}, "subject": {}, "bytes": {},
	}
	mqttBodyOptional = map[string]struct{}{"props": {}, "sub_id": {}, "retain": {}}
	mqttBodyMembers  = func() map[string]struct{} {
		m := make(map[string]struct{}, len(mqttBodyRequired)+len(mqttBodyOptional))
		for k := range mqttBodyRequired {
			m[k] = struct{}{}
		}
		for k := range mqttBodyOptional {
			m[k] = struct{}{}
		}
		return m
	}()
)

// mqttEncodeDeliveryBody renders the stored message and its digest.
func mqttEncodeDeliveryBody(b *mqttDeliveryBody) (data []byte, digest string, err error) {
	if b == nil {
		return nil, _EMPTY_, fmt.Errorf("delivery body is absent")
	}
	if err := mqttValidateDeliveryBody(b); err != nil {
		return nil, _EMPTY_, err
	}
	meta, err := json.Marshal(b)
	if err != nil {
		return nil, _EMPTY_, err
	}
	data = bytes.Join([][]byte{meta, b.Payload}, []byte{'\n'})
	return data, mqttMaterialDigest(data), nil
}

// mqttDecodeDeliveryBody decodes the stored message named by idHash, gen and nonce, and refuses
// anything but exactly the bytes digest was taken of. wantDigest is the register's or the
// exchange's, never one computed from data.
func mqttDecodeDeliveryBody(data []byte, wantEpoch, idHash, gen, nonce, wantDigest string) (*mqttDeliveryBody, error) {
	if got := mqttMaterialDigest(data); got != wantDigest {
		return nil, fmt.Errorf("the delivery body of exchange %q has digest %q, not %q", nonce, got, wantDigest)
	}
	meta, payload, ok := bytes.Cut(data, []byte{'\n'})
	if !ok {
		return nil, fmt.Errorf("the delivery body of exchange %q has no metadata line", nonce)
	}
	const noun = "a delivery body"
	if err := mqttJSONMembersAreExactAndUnique(meta, mqttBodyMembers, noun); err != nil {
		return nil, err
	}
	if err := mqttJSONMembersArePresent(meta, mqttBodyRequired, noun); err != nil {
		return nil, err
	}
	if err := mqttJSONOptionalMembersNotNull(meta, mqttBodyOptional, noun); err != nil {
		return nil, err
	}
	b := &mqttDeliveryBody{}
	if err := json.Unmarshal(meta, b); err != nil {
		return nil, err
	}
	b.Payload = payload
	if err := mqttValidateDeliveryBody(b); err != nil {
		return nil, err
	}
	if b.Epoch != wantEpoch || b.IDHash != idHash || b.Gen != gen || b.Nonce != nonce {
		return nil, fmt.Errorf("a delivery body names %q/%q/%q/%q on the subject of %q/%q/%q/%q",
			b.Epoch, b.IDHash, b.Gen, b.Nonce, wantEpoch, idHash, gen, nonce)
	}
	return b, nil
}

// mqttValidateDeliveryBody refuses a body no PUBLISH can be rebuilt from.
func mqttValidateDeliveryBody(b *mqttDeliveryBody) error {
	switch {
	case b.Epoch == _EMPTY_ || !mqttValidIDHashToken(b.IDHash) || !mqttValidSessGen(b.Gen) || !mqttValidInflightNonce(b.Nonce):
		return fmt.Errorf("delivery body names a malformed exchange %q/%q/%q/%q", b.Epoch, b.IDHash, b.Gen, b.Nonce)
	case b.PI == 0:
		return fmt.Errorf("delivery body carries packet identifier zero")
	case b.Seq == 0 || b.TS <= 0:
		return fmt.Errorf("delivery body names source sequence %d stored at %d", b.Seq, b.TS)
	case !mqttValidSharedGroupKey(b.Group) || b.Inc == 0:
		return fmt.Errorf("delivery body names group %q incarnation %d", b.Group, b.Inc)
	case len(b.Subject) == 0:
		return fmt.Errorf("delivery body carries no subject, so no PUBLISH can be rebuilt from it")
	case b.SubID < 0 || b.SubID > mqttMaxVarInt:
		return fmt.Errorf("delivery body carries Subscription Identifier %d", b.SubID)
	case b.Bytes != len(b.Payload):
		return fmt.Errorf("delivery body states %d payload byte(s) and carries %d", b.Bytes, len(b.Payload))
	case len(b.Props) > 0 && !bytes.Equal(mqttValidateForwardProps(b.Props), b.Props):
		return fmt.Errorf("delivery body carries properties that may not be forwarded")
	}
	return nil
}

// queue is the group's queue name, which an authorization of this delivery is judged with.
func (b *mqttDeliveryBody) queue() string { return mqttSharedQueuePrefix + b.Group }

// topic is the PUBLISH's Topic Name.
func (b *mqttDeliveryBody) topic() []byte { return natsSubjectToMQTTTopic(b.Subject) }

// errMQTTDeliveryBodyUnusable marks the store's positive answer that no PUBLISH can be rebuilt: the body
// is absent, or is not the message its register names. A read that was not answered is
// errMQTTStoreUnreadable instead, and says nothing.
var errMQTTDeliveryBodyUnusable = errors.New("the stored message cannot be used")

// loadDeliveryBody reads and verifies the message stored for exchange nonce against digest, the
// register's.
func (jsa *mqttJSA) loadDeliveryBody(epoch, idHash, gen, nonce, digest string) (*mqttDeliveryBody, error) {
	smsg, err := jsa.loadLastMsgFor(mqttSessStreamName, mqttBodySubject(idHash, gen, nonce))
	switch {
	case !mqttStoreAnswered(err):
		return nil, fmt.Errorf("the message stored for exchange %q: %w: %w", nonce, errMQTTStoreUnreadable, err)
	case err != nil || smsg == nil:
		return nil, fmt.Errorf("no message is stored for exchange %q: %w", nonce, errMQTTDeliveryBodyUnusable)
	}
	b, derr := mqttDecodeDeliveryBody(smsg.Data, epoch, idHash, gen, nonce, digest)
	if derr != nil {
		return nil, fmt.Errorf("%w: %w", errMQTTDeliveryBodyUnusable, derr)
	}
	return b, nil
}

// deliveryBodyStands reports whether a message is stored for exchange nonce, without reading it.
func (jsa *mqttJSA) deliveryBodyStands(idHash, gen, nonce string) (bool, error) {
	subj := mqttBodySubject(idHash, gen, nonce)
	subs, _, err := jsa.streamSubjects(mqttSessStreamName, subj)
	return subs[subj] > 0, err
}

// mqttTestBodyDeleteHook, when set, runs before a body delete and fails it with its error. Nil in
// production.
var mqttTestBodyDeleteHook = new(mqttKnob[func(subject string) error])

// deleteDeliveryBody deletes the message stored for an exchange that can no longer need it. nil means
// that none stands. By subject, because the subject is written once and names one exchange: there is no
// later record a subject-addressed delete could take.
func (jsa *mqttJSA) deleteDeliveryBody(idHash, gen, nonce string) error {
	subj := mqttBodySubject(idHash, gen, nonce)
	if h := mqttTestBodyDeleteHook.Get(); h != nil {
		if err := h(subj); err != nil {
			return err
		}
	}
	return jsa.purgeStream(mqttSessStreamName, subj, 0, false)
}

// dropDeliveryBody deletes the body of an exchange this session has just seen end or be abandoned,
// without holding its caller up. A delete that keeps failing is left to the guarantee's owners.
//
// No lock held on entry.
func (sess *mqttSession) dropDeliveryBody(gen, nonce string) {
	if sess.jsa == nil || gen == _EMPTY_ || nonce == _EMPTY_ {
		return
	}
	idHash := getHash(sess.id)
	go func() {
		for attempt := 0; attempt < mqttRetainedStepAttempts && !sess.serverStopped(); attempt++ {
			if sess.jsa.deleteDeliveryBody(idHash, gen, nonce) == nil {
				return
			}
			time.Sleep(mqttRetainedStepBackoff(attempt))
		}
	}()
}
