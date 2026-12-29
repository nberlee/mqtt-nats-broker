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
	"encoding/json"
	"fmt"
	"strconv"
)

// The OWNERSHIP of one shared source: which member of a group a message published at QoS 2 was
// elected for.
//
// Two brokers can be offered the same source message for two members of one group, and the members'
// authorities do not contend with each other. This record is what they contend on: one per source
// sequence of one group incarnation, created by the batch that admits the elected delivery, so the
// election and the delivery it elects are one stored fact.
//
//   - At QoS 2 and QoS 0 it is written once and never rewritten: the message has its member, and a
//     re-offer of the source is acknowledged and delivered to nobody.
//   - At QoS 1 it is rewritten by a hand-over to another member, and by its owner's own first
//     acquisition (Acquired), each at the sequence its writer read. The two contend here.
//
// The record is never proof that anything was sent, only of who may send. It is removed once the source
// is settled for the group, which is what the floors in shared_floor.go make safe.

// mqttSharedOwnershipClassTk is the ownership's record class in the shared subject space.
const mqttSharedOwnershipClassTk = "own"

// mqttSharedOwnershipWindow is how many consecutive source sequences share one window token of the
// ownership's subject. The token lets a purge name exactly a range of sources. Part of the persisted
// format.
const mqttSharedOwnershipWindow = 16384

// mqttSharedOwnershipSubject is the ownership of source sequence seq in incarnation inc of group
// qkey. A sequence identifies one message within one incarnation's stream epoch, and the record's
// TS says whether it is still that message.
func mqttSharedOwnershipSubject(qkey string, inc, seq uint64) string {
	return mqttSharedOwnershipPrefix(qkey, inc) + strconv.FormatUint(seq/mqttSharedOwnershipWindow, 10) + "." +
		strconv.FormatUint(seq, 10)
}

func mqttSharedOwnershipPrefix(qkey string, inc uint64) string {
	return mqttSharedLifecycleStreamSubjectPrefix + mqttSharedOwnershipClassTk + "." + qkey + "_" +
		mqttSharedIncToken(inc) + "."
}

// mqttSharedOwnershipIncFilter names every ownership of one incarnation: what its retirement purges.
func mqttSharedOwnershipIncFilter(qkey string, inc uint64) string {
	return mqttSharedOwnershipPrefix(qkey, inc) + "*.*"
}

// mqttSharedOwnershipWindowFilter names every ownership of one window of one incarnation.
func mqttSharedOwnershipWindowFilter(qkey string, inc, window uint64) string {
	return mqttSharedOwnershipPrefix(qkey, inc) + strconv.FormatUint(window, 10) + ".*"
}

// mqttSharedOwner names the exchange a source was elected for. The nonce is the identity; the hash
// and the generation are its address.
type mqttSharedOwner struct {
	IDHash string `json:"id_hash"`
	Gen    string `json:"gen"`
	Nonce  string `json:"nonce"`
}

// mqttSharedOwnership is the persisted record.
type mqttSharedOwnership struct {
	Epoch string `json:"epoch"`
	Group string `json:"group"`
	Inc   uint64 `json:"inc"`
	// Seq and TS are the source message: its sequence on $MQTT_msgs and the timestamp it was stored
	// with. A record whose TS is not the offered message's decides nothing about that message.
	Seq uint64 `json:"seq"`
	TS  int64  `json:"ts"`
	// QoS is the QoS the message was elected at: the lesser of its own and the member's grant.
	QoS byte `json:"qos"`
	// Acquired says the QoS 1 owner took its first output action. It records that a send may have
	// happened; it does not stop a hand-over.
	Acquired bool `json:"acquired,omitempty"`
	// Owner is absent, not null, at QoS 0: a QoS 0 delivery has no exchange.
	Owner *mqttSharedOwner `json:"owner,omitempty"`
}

var (
	mqttSharedOwnershipRequired = map[string]struct{}{
		"epoch": {}, "group": {}, "inc": {}, "seq": {}, "ts": {}, "qos": {},
	}
	mqttSharedOwnershipOptional = map[string]struct{}{"acquired": {}, "owner": {}}
	mqttSharedOwnershipMembers  = map[string]struct{}{
		"epoch": {}, "group": {}, "inc": {}, "seq": {}, "ts": {}, "qos": {}, "acquired": {}, "owner": {},
	}
	mqttSharedOwnerMembers = map[string]struct{}{"id_hash": {}, "gen": {}, "nonce": {}}
)

// mqttDecodeSharedOwnership decodes the ownership stored on subject and refuses every body this
// broker does not write there.
func mqttDecodeSharedOwnership(subject string, data []byte, wantEpoch string) (*mqttSharedOwnership, error) {
	const noun = "a shared ownership"
	if err := mqttJSONMembersAreExactAndUnique(data, mqttSharedOwnershipMembers, noun); err != nil {
		return nil, err
	}
	if err := mqttJSONMembersArePresent(data, mqttSharedOwnershipRequired, noun); err != nil {
		return nil, err
	}
	if err := mqttJSONOptionalMembersNotNull(data, mqttSharedOwnershipOptional, noun); err != nil {
		return nil, err
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, err
	}
	if owner, ok := raw["owner"]; ok {
		if err := mqttJSONMembersAreExactAndUnique(owner, mqttSharedOwnerMembers, "a shared owner"); err != nil {
			return nil, err
		}
		if err := mqttJSONMembersArePresent(owner, mqttSharedOwnerMembers, "a shared owner"); err != nil {
			return nil, err
		}
	}
	o := &mqttSharedOwnership{}
	if err := json.Unmarshal(data, o); err != nil {
		return nil, err
	}
	if err := mqttValidateSharedOwnership(o, wantEpoch); err != nil {
		return nil, err
	}
	if own := mqttSharedOwnershipSubject(o.Group, o.Inc, o.Seq); own != subject {
		return nil, fmt.Errorf("a shared ownership on %q names %q", subject, own)
	}
	return o, nil
}

// mqttValidateSharedOwnership refuses an ownership this broker cannot act on.
func mqttValidateSharedOwnership(o *mqttSharedOwnership, wantEpoch string) error {
	switch {
	case o == nil:
		return fmt.Errorf("shared ownership is absent")
	case o.Epoch != wantEpoch:
		return fmt.Errorf("shared ownership carries recovery epoch %q, not %q", o.Epoch, wantEpoch)
	case !mqttValidSharedGroupKey(o.Group) || o.Inc == 0:
		return fmt.Errorf("shared ownership names group %q incarnation %d", o.Group, o.Inc)
	case o.Seq == 0 || o.TS <= 0:
		return fmt.Errorf("shared ownership names source sequence %d stored at %d", o.Seq, o.TS)
	case o.QoS > 2:
		return fmt.Errorf("shared ownership carries QoS %d", o.QoS)
	case o.Acquired && o.QoS != 1:
		return fmt.Errorf("a QoS %d shared ownership records an acquisition, which only a QoS 1 owner writes", o.QoS)
	case (o.Owner != nil) != (o.QoS > 0):
		return fmt.Errorf("a QoS %d shared ownership must name an exchange exactly when its delivery has one", o.QoS)
	}
	if w := o.Owner; w != nil && (!mqttValidIDHashToken(w.IDHash) || !mqttValidSessGen(w.Gen) || !mqttValidInflightNonce(w.Nonce)) {
		return fmt.Errorf("shared ownership names a malformed exchange %q/%q/%q", w.IDHash, w.Gen, w.Nonce)
	}
	return nil
}

// sameSource reports whether o is about exactly the message at seq stored at ts.
func (o *mqttSharedOwnership) sameSource(seq uint64, ts int64) bool {
	return o != nil && o.Seq == seq && o.TS == ts
}

// owns reports whether o elects exactly this exchange.
func (o *mqttSharedOwnership) owns(idHash, gen, nonce string) bool {
	return o != nil && o.Owner != nil && *o.Owner == mqttSharedOwner{IDHash: idHash, Gen: gen, Nonce: nonce}
}
