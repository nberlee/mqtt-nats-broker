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
	"fmt"
	"strings"
)

// An ELECTION is an ownership record (shared_ownership.go) written by the batch that makes it true.
//
// mqttAuthorityTransition.Elections is its slot. The members follow the authority and the last one
// commits, so the slot is typed for the same reason the acceptance slots are: its subjects lie
// outside the $MQTT.inflight. space the member classifier admits, and only two kinds may write it.
//
//   - An ADMISSION elects the exchanges it creates. One whose message was published at QoS 2 is
//     created only together with its election, and an election only together with its exchange.
//   - An ACQUISITION marks the ownership of the exchange it acquires the first send of, so that send
//     and a hand-over to another member contend on one record.
//
// Nothing else may write an ownership from a batch. A QoS 0 election has no exchange and no batch.
//
// A FIRST election is also fenced on its source's floor (shared_floor.go), by the member of the exchange
// it creates.

// mqttElectionKind reports whether a kind may carry elections.
func mqttElectionKind(k mqttTransitionKind) bool {
	return k == mqttTransitionAdmitExchange || k == mqttTransitionAcquireAction
}

// trailingMembers is how many members the batch stores after its authority. An atomic batch's members
// are stored at consecutive sequences and its acknowledgement names the last, so the authority's own
// sequence is the acknowledged one less this.
func (t *mqttAuthorityTransition) trailingMembers() uint64 {
	if t.Record != nil {
		return 1
	}
	return uint64(len(t.Elections))
}

// mqttCheckElectionSlot is the slot's rule about the transition alone: its kind, the slots it may not
// stand beside, and that every member is a well-formed ownership of this epoch.
func mqttCheckElectionSlot(t *mqttAuthorityTransition) error {
	for _, m := range mqttFencedMembers(t) {
		cls, ok := mqttOutboundObligationClass(m.subj)
		if t.Attempt.Kind != mqttTransitionAdmitExchange || !ok || cls != mqttExchangeClassTk || m.expect != 0 {
			return fmt.Errorf("transition %q fences member %q on %q: only the exchange a first election creates carries a fence",
				t.Attempt.Txn, m.subj, m.fence.subj)
		}
	}
	if len(t.Elections) == 0 {
		return nil
	}
	a := t.Attempt
	if !mqttElectionKind(a.Kind) || t.Auth == nil {
		return fmt.Errorf("transition %q of kind %q carries an election, which only an admission or an "+
			"acquisition under its authority writes", a.Txn, a.Kind)
	}
	if t.Registry != nil || t.Record != nil || t.Checkpoint != nil || t.Window != nil {
		return fmt.Errorf("transition %q carries an election beside an acceptance slot", a.Txn)
	}
	seen := make(map[string]struct{}, len(t.Elections))
	for _, e := range t.Elections {
		if _, dup := seen[e.subj]; dup {
			return fmt.Errorf("transition %q names ownership %q more than once", a.Txn, e.subj)
		}
		seen[e.subj] = struct{}{}
		if _, err := mqttDecodeSharedOwnership(e.subj, e.body, a.Epoch); err != nil {
			return fmt.Errorf("transition %q carries an unsupported ownership: %w", a.Txn, err)
		}
	}
	return nil
}

// mqttFencedMembers is every caller-supplied member of t that carries a fence.
func mqttFencedMembers(t *mqttAuthorityTransition) []mqttTransitionMember {
	var fenced []mqttTransitionMember
	add := func(m mqttTransitionMember) {
		if m.fence != (mqttElectionFence{}) {
			fenced = append(fenced, m)
		}
	}
	for _, m := range t.Extra {
		add(m)
	}
	for _, m := range t.Elections {
		add(m)
	}
	for _, slot := range []*mqttTransitionMember{t.Registry, t.Record, t.Checkpoint, t.Window} {
		if slot != nil {
			add(*slot)
		}
	}
	return fenced
}

// checkElections binds the batch's elections to its exchanges, in both directions.
func (jsa *mqttJSA) checkElections(t *mqttAuthorityTransition) error {
	switch t.Attempt.Kind {
	case mqttTransitionAdmitExchange:
		return jsa.checkAdmissionElections(t)
	case mqttTransitionAcquireAction:
		return jsa.checkAcquisitionElections(t)
	}
	return nil
}

// checkAdmissionElections: every election names an exchange this batch creates and says what that
// exchange says, and every created exchange that owes an election has one.
func (jsa *mqttJSA) checkAdmissionElections(t *mqttAuthorityTransition) error {
	a := t.Attempt
	idHash := getHash(a.ID)
	created := map[string]*mqttOutboundExchange{}
	fences := map[string]mqttElectionFence{}
	regs := map[string]*mqttInflightRecord{}
	bodies := map[string]mqttTransitionMember{}
	for _, e := range t.Extra {
		if _, perr := mqttParseInflightSubject(e.subj); perr == nil {
			rec, derr := mqttDecodeInflightRecord(e.body)
			if derr != nil {
				return fmt.Errorf("transition %q carries an unsupported register on %q: %w", a.Txn, e.subj, derr)
			}
			regs[rec.Lin] = rec
			continue
		}
		cls, ok := mqttOutboundObligationClass(e.subj)
		if !ok || (cls != mqttExchangeClassTk && cls != mqttBodyClassTk) || e.expect != 0 {
			continue
		}
		toks := strings.Split(e.subj[len(mqttOutboundRecordSubjectPrefix()):], ".")
		if len(toks) != 4 {
			return fmt.Errorf("transition %q carries a malformed subject %q", a.Txn, e.subj)
		}
		if cls == mqttBodyClassTk {
			bodies[toks[3]] = e
			continue
		}
		x, derr := mqttDecodeOutboundExchange(e.body, a.ID, a.Epoch, toks[2], toks[3])
		if derr != nil {
			return fmt.Errorf("transition %q carries an unsupported exchange on %q: %w", a.Txn, e.subj, derr)
		}
		created[x.Nonce], fences[x.Nonce] = x, e.fence
	}
	elected, expects := map[string]*mqttSharedOwnership{}, map[string]uint64{}
	for _, e := range t.Elections {
		o, err := mqttDecodeSharedOwnership(e.subj, e.body, a.Epoch)
		if err != nil {
			return err
		}
		if o.Owner == nil || o.Owner.IDHash != idHash || o.Owner.Gen != a.Gen || created[o.Owner.Nonce] == nil {
			return fmt.Errorf("transition %q elects an exchange it does not create on %q", a.Txn, e.subj)
		}
		if elected[o.Owner.Nonce] != nil {
			return fmt.Errorf("transition %q elects exchange %q for two sources", a.Txn, o.Owner.Nonce)
		}
		if o.Acquired {
			return fmt.Errorf("transition %q admits exchange %q as already acquired", a.Txn, o.Owner.Nonce)
		}
		if err := jsa.checkElectionOverwrites(a, e, o); err != nil {
			return err
		}
		elected[o.Owner.Nonce], expects[o.Owner.Nonce] = o, e.expect
	}
	for nonce, x := range created {
		reg, o := regs[nonce], elected[nonce]
		if reg == nil {
			return fmt.Errorf("transition %q admits exchange %q with no register beside it", a.Txn, nonce)
		}
		if err := mqttCheckSharedAcqPair(reg, x); err != nil {
			return fmt.Errorf("transition %q admits exchange %q: %w", a.Txn, nonce, err)
		}
		if owes := x.Body != _EMPTY_ || x.PubQoS == 2; owes != (o != nil) {
			return fmt.Errorf("transition %q admits exchange %q with an election %v: a shared delivery is elected "+
				"in its own admission exactly when its message was published at QoS 2", a.Txn, nonce, o != nil)
		}
		body, stored := bodies[nonce]
		if stored != (x.Body != _EMPTY_) {
			return fmt.Errorf("transition %q admits exchange %q naming body %q while it stores one is %v",
				a.Txn, nonce, x.Body, stored)
		}
		delete(bodies, nonce)
		if o == nil {
			if f := fences[nonce]; f != (mqttElectionFence{}) {
				return fmt.Errorf("transition %q fences exchange %q on %q and elects it for nothing", a.Txn, nonce, f.subj)
			}
			continue
		}
		if o.QoS != x.QoS {
			return fmt.Errorf("transition %q elects exchange %q at QoS %d, not its %d", a.Txn, nonce, o.QoS, x.QoS)
		}
		if err := mqttCheckElectedSource(a, idHash, o, x, reg, body); err != nil {
			return fmt.Errorf("transition %q elects exchange %q: %w", a.Txn, nonce, err)
		}
		if err := jsa.checkElectionFence(a, o, expects[nonce], fences[nonce]); err != nil {
			return err
		}
	}
	for nonce := range bodies {
		return fmt.Errorf("transition %q stores a delivery body for exchange %q, which it does not create", a.Txn, nonce)
	}
	return nil
}

// mqttCheckElectedSource requires an election and the delivery it elects to be about one message. A
// body states its source; a source-backed register states it in its durable, its sequence and the
// acknowledgement subject its offer arrived with.
func mqttCheckElectedSource(a *mqttTransitionAttempt, idHash string, o *mqttSharedOwnership, x *mqttOutboundExchange,
	reg *mqttInflightRecord, body mqttTransitionMember) error {
	if x.Body != _EMPTY_ {
		b, err := mqttDecodeDeliveryBody(body.body, a.Epoch, idHash, x.Gen, x.Nonce, x.Body)
		if err != nil {
			return err
		}
		if b.PI != x.PI || b.Group != o.Group || b.Inc != o.Inc || !o.sameSource(b.Seq, b.TS) {
			return fmt.Errorf("its body is identifier %d of source %q/%d/%d stored at %d", b.PI, b.Group, b.Inc, b.Seq, b.TS)
		}
		return nil
	}
	_, _, _, ts, _ := ackReplyInfo(reg.SourceAckReply)
	if x.SharedAcq.Group != o.Group || x.SharedAcq.Inc != o.Inc || !o.sameSource(reg.Seq, ts) {
		return fmt.Errorf("its register is source %q/%d stored at %d", reg.Dur, reg.Seq, ts)
	}
	return nil
}

// checkElectionOverwrites: only a QoS 1 ownership of the same message is ever rewritten. This is what
// makes a QoS 2 or a QoS 0 election final.
func (jsa *mqttJSA) checkElectionOverwrites(a *mqttTransitionAttempt, e mqttTransitionMember, o *mqttSharedOwnership) error {
	if e.expect == 0 {
		return nil
	}
	cur, err := jsa.standingElection(a, e)
	if err != nil {
		return err
	}
	if cur.QoS != 1 || !cur.sameSource(o.Seq, o.TS) {
		return fmt.Errorf("transition %q rewrites the QoS %d ownership on %q of a message stored at %d: only a "+
			"QoS 1 ownership of the same message is handed over", a.Txn, cur.QoS, e.subj, cur.TS)
	}
	return nil
}

// checkAcquisitionElections: an acquisition's election is the acquired exchange's own QoS 1 ownership,
// rewritten to say so and in nothing else.
func (jsa *mqttJSA) checkAcquisitionElections(t *mqttAuthorityTransition) error {
	a := t.Attempt
	acquired := map[string]bool{}
	for _, e := range t.Extra {
		if cls, ok := mqttOutboundObligationClass(e.subj); ok && cls == mqttActionClassTk {
			if toks := strings.Split(e.subj[len(mqttOutboundRecordSubjectPrefix()):], "."); len(toks) == 5 {
				acquired[toks[2]+"."+toks[3]] = true
			}
		}
	}
	for _, e := range t.Elections {
		o, err := mqttDecodeSharedOwnership(e.subj, e.body, a.Epoch)
		if err != nil {
			return err
		}
		if o.Owner == nil || o.Owner.IDHash != getHash(a.ID) || !acquired[o.Owner.Gen+"."+o.Owner.Nonce] || e.expect == 0 {
			return fmt.Errorf("transition %q marks the ownership on %q, whose exchange it acquires no action for",
				a.Txn, e.subj)
		}
		cur, err := jsa.standingElection(a, e)
		if err != nil {
			return err
		}
		if !cur.owns(o.Owner.IDHash, o.Owner.Gen, o.Owner.Nonce) {
			return fmt.Errorf("transition %q marks the ownership on %q, which elects another exchange", a.Txn, e.subj)
		}
		want := *cur
		want.Owner, want.Acquired = o.Owner, true
		if want != *o {
			return fmt.Errorf("transition %q marks the ownership on %q and changes more than its acquisition",
				a.Txn, e.subj)
		}
	}
	return nil
}

// standingElection reads the ownership a member overwrites, at the sequence it expects.
func (jsa *mqttJSA) standingElection(a *mqttTransitionAttempt, e mqttTransitionMember) (*mqttSharedOwnership, error) {
	smsg, err := jsa.readAtExpectation(e.subj, e.expect, fmt.Sprintf("transition %q overwrites an ownership", a.Txn))
	if err != nil {
		return nil, err
	}
	if smsg == nil {
		return nil, fmt.Errorf("transition %q overwrites an ownership on %q that does not stand", a.Txn, e.subj)
	}
	return mqttDecodeSharedOwnership(e.subj, smsg.Data, a.Epoch)
}

// mqttCheckBodyMember is the body's per-member rule: create-only, by an admission, for this client and
// the generation it admits into. Its contents are the batch's to judge (checkAdmissionElections).
func mqttCheckBodyMember(a *mqttTransitionAttempt, idHash string, e mqttTransitionMember) error {
	toks := strings.Split(e.subj[len(mqttOutboundRecordSubjectPrefix()):], ".")
	if len(toks) != 4 || toks[1] != idHash || toks[2] != a.Gen || !mqttValidInflightNonce(toks[3]) {
		return fmt.Errorf("transition %q carries delivery body %q, which is not of client %q in generation %q",
			a.Txn, e.subj, idHash, a.Gen)
	}
	if a.Kind != mqttTransitionAdmitExchange || e.expect != 0 {
		return fmt.Errorf("transition %q of kind %q writes delivery body %q at expectation %d: a body is "+
			"created once, by the admission of its delivery", a.Txn, a.Kind, e.subj, e.expect)
	}
	return nil
}
