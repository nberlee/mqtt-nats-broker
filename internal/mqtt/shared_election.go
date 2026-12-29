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
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
)

// The delivery side of a shared election: what a member's callback does about a message published at
// QoS 2 that its group was offered. The record is shared_ownership.go's and the batch rules are
// outbound_elections.go's.
//
// THE OWNERSHIP IS READ BEFORE ANYTHING IS ALLOCATED, in one request burst per callback, and that
// read decides nothing by itself: every write that follows from it (the election in an admission,
// the QoS 0 election, the first acquisition's mark) is conditioned on the sequence it read.
//
// UNDECIDED IS NOT ABSENT. An ownership that cannot be read, or that is about another message at the
// same sequence, leaves the offer unacknowledged for AckWait, holding no identifier.

// mqttElectionVerdict is what a read ownership lets an offer do.
type mqttElectionVerdict uint8

const (
	// mqttElectionUndecided: nothing is known about the message's member. The zero value.
	mqttElectionUndecided mqttElectionVerdict = iota
	// mqttElectionOpen: this member may elect itself at the sequence read, the message having no
	// member yet or a QoS 1 one, which hands over.
	mqttElectionOpen
	// mqttElectionFinal: the message has its member. The source is acknowledged, never delivered.
	mqttElectionFinal
)

// mqttOwnershipRead is one ownership as it was read: absent (nil, 0, nil), standing, or unreadable.
type mqttOwnershipRead struct {
	o   *mqttSharedOwnership
	seq uint64
	err error
}

func (r mqttOwnershipRead) verdict() mqttElectionVerdict {
	switch {
	case r.err != nil:
		return mqttElectionUndecided
	case r.o == nil || r.o.QoS == 1:
		return mqttElectionOpen
	}
	return mqttElectionFinal
}

// mqttElectionSource is the message an ownership is read for.
type mqttElectionSource struct {
	group string
	inc   uint64
	seq   uint64
	ts    int64
}

// mqttElectionSourceOf is the message a shared durable's offer names.
func mqttElectionSourceOf(dur, reply string) (mqttElectionSource, bool) {
	if !mqttIsSharedDurable(dur) {
		return mqttElectionSource{}, false
	}
	group, inc, ok := mqttParseSharedIncName(dur[len(mqttSharedConsumerDurablePrefix):])
	seq, _, _, ts, _ := ackReplyInfo(reply)
	return mqttElectionSource{group: group, inc: inc, seq: seq, ts: ts}, ok && seq != 0 && ts > 0
}

// mqttPublishedAtQoS2 reports whether a stored message was published at QoS 2. A NATS publisher can
// put any byte in the header; every one above 2 delivers as QoS 2 does.
func mqttPublishedAtQoS2(hdr []byte) bool {
	v := getHeader(mqttNatsHeader, hdr)
	return len(v) > 0 && v[0]-'0' >= 2
}

// loadSharedOwnerships reads the ownership of each source, in order. A read that did not positively
// answer, a record this broker does not write, and a record about another message are all errors.
func (jsa *mqttJSA) loadSharedOwnerships(epoch string, srcs []mqttElectionSource) []mqttOwnershipRead {
	reads := make([]mqttOwnershipRead, len(srcs))
	subjs := make([]string, len(srcs))
	for i, s := range srcs {
		subjs[i] = mqttSharedOwnershipSubject(s.group, s.inc, s.seq)
	}
	resps, err := jsa.loadLastMsgForMulti(mqttSessStreamName, subjs)
	for i, s := range srcs {
		var resp *JSApiMsgGetResponse
		if i < len(resps) {
			resp = resps[i]
		}
		if h := mqttTestOwnershipReadHook.Get(); h != nil && h(subjs[i]) {
			resp = nil
		}
		reads[i] = mqttOwnershipFromResponse(epoch, subjs[i], s, resp, err)
	}
	return reads
}

func mqttOwnershipFromResponse(epoch, subj string, s mqttElectionSource, resp *JSApiMsgGetResponse, err error) mqttOwnershipRead {
	switch mqttClassifyMsgGetResponse(resp) {
	case mqttInflightResponseAbsent:
		return mqttOwnershipRead{}
	case mqttInflightResponsePresent:
		o, derr := mqttDecodeSharedOwnership(subj, resp.Message.Data, epoch)
		if derr == nil && !o.sameSource(s.seq, s.ts) {
			derr = fmt.Errorf("the ownership on %q is of a message stored at %d, not %d", subj, o.TS, s.ts)
		}
		if derr != nil {
			return mqttOwnershipRead{err: derr}
		}
		return mqttOwnershipRead{o: o, seq: resp.Message.Sequence}
	}
	if err == nil {
		err = errMQTTAnswerlessMsgGet
	}
	return mqttOwnershipRead{err: fmt.Errorf("reading the ownership on %q: %w", subj, err)}
}

// readElections reads, for a callback's offers on a shared durable, the ownership of every message
// published at QoS 2. An offer it has no answer for reads as undecided (electionOf).
//
// Session lock NOT held on entry.
func (col *mqttDeliveryCollector) readElections(sub *subscription, offers []mqttHeldOffer) {
	sess := col.sess
	sess.mu.Lock()
	dur := _EMPTY_
	if sub.mqtt != nil && sub.mqtt.shared {
		dur = sub.mqtt.jsDur
	}
	sess.mu.Unlock()
	if dur == _EMPTY_ || sess.asm == nil || sess.jsa == nil {
		return
	}
	var srcs []mqttElectionSource
	for _, o := range offers {
		if o.hdr <= 0 || o.hdr > len(o.rmsg) || !mqttPublishedAtQoS2(o.rmsg[:o.hdr]) {
			continue
		}
		if s, ok := mqttElectionSourceOf(dur, o.reply); ok {
			srcs = append(srcs, s)
		}
	}
	if len(srcs) == 0 {
		return
	}
	col.elections = make(map[mqttElectionSource]mqttOwnershipRead, len(srcs))
	for i, r := range sess.jsa.loadSharedOwnerships(sess.asm.sessStreamEpoch, srcs) {
		col.elections[srcs[i]] = r
	}
}

// electionOf is the ownership readElections read for one offer.
func (col *mqttDeliveryCollector) electionOf(dur, reply string) (mqttElectionSource, mqttOwnershipRead) {
	s, ok := mqttElectionSourceOf(dur, reply)
	if r, read := col.elections[s]; ok && read {
		return s, r
	}
	return s, mqttOwnershipRead{err: fmt.Errorf("the ownership of source %s/%d was not read", dur, s.seq)}
}

// errMQTTElectionEnded ends an admission or an acquisition whose message is, or may be, another
// exchange's. Nothing was written, and the source is not acknowledged: its next offer reads who has it.
var errMQTTElectionEnded = errors.New("the message is no longer this delivery's to send")

// mqttTestOwnershipReadHook fails one ownership read when it returns true. Nil in production.
var mqttTestOwnershipReadHook = new(mqttKnob[func(subject string) bool])

// mqttTestElectionPauseHook runs before a write that follows from a read ownership: "qos0" before the
// QoS 0 election, "acquire" before a first acquisition is committed. Nil in production.
var mqttTestElectionPauseHook = new(mqttKnob[func(site, subject string)])

// redecide re-reads the ownerships of refused deliveries and moves each open one's expectation to what
// stands now. A refused batch does not say which member lost, so the ownerships do. Items without an
// election are open: nothing about them is decided here.
func (sess *mqttSession) redecide(shared []*mqttAdmitShared) []mqttElectionVerdict {
	verdicts := make([]mqttElectionVerdict, len(shared))
	var srcs []mqttElectionSource
	var at []int
	for i, s := range shared {
		if s == nil || s.Election == nil {
			verdicts[i] = mqttElectionOpen
			continue
		}
		srcs = append(srcs, mqttElectionSource{group: s.Acq.Group, inc: s.Acq.Inc, seq: s.Election.Seq, ts: s.Election.TS})
		at = append(at, i)
	}
	if len(srcs) == 0 {
		return verdicts
	}
	for k, r := range sess.jsa.loadSharedOwnerships(sess.asm.sessStreamEpoch, srcs) {
		verdicts[at[k]] = r.verdict()
		shared[at[k]].Election.Expect = r.seq
	}
	return verdicts
}

// redecideBatch applies redecide to a refused batch, keeping its order: a delivery whose message now has
// its member leaves the batch, and one that cannot be decided ends it, since nothing behind it may
// pass it in this flush. Both are abandoned unacknowledged. blocked reports the second.
//
// Session lock NOT held on entry.
func (sess *mqttSession) redecideBatch(c *client, items []*mqttBatchAdmission, abandon func([]*mqttBatchAdmission)) (kept []*mqttBatchAdmission, blocked bool) {
	shared := make([]*mqttAdmitShared, len(items))
	for i, it := range items {
		shared[i] = it.shared
	}
	for i, v := range sess.redecide(shared) {
		switch v {
		case mqttElectionFinal:
			abandon(items[i : i+1])
		case mqttElectionUndecided:
			c.Warnf("MQTT: withholding %d deliveries for client %q: who source %s/%d was elected for could not be read",
				len(items)-i, sess.id, items[i].jsDur, items[i].sseq)
			abandon(items[i:])
			return kept, true
		default:
			kept = append(kept, items[i])
		}
	}
	return kept, false
}

// electAtQoS0 elects this member for a message it will send at QoS 0, which has no exchange and so no
// batch. Only a confirmed write lets the caller send. After any other answer another member may be the
// elected one, or this write may still land: nothing is sent, and the source's next offer reads what
// stands, so the group can lose the message, as QoS 0 allows.
//
// Session lock NOT held on entry.
func (sess *mqttSession) electAtQoS0(s mqttElectionSource, expect uint64) error {
	epoch := sess.asm.sessStreamEpoch
	o := &mqttSharedOwnership{Epoch: epoch, Group: s.group, Inc: s.inc, Seq: s.seq, TS: s.ts}
	if err := mqttValidateSharedOwnership(o, epoch); err != nil {
		return err
	}
	body, err := json.Marshal(o)
	if err != nil {
		return err
	}
	subj := mqttSharedOwnershipSubject(s.group, s.inc, s.seq)
	if h := mqttTestElectionPauseHook.Get(); h != nil {
		h("qos0", subj)
	}
	var bb bytes.Buffer
	bb.WriteString(hdrLine)
	bb.WriteString(JSExpectedLastSubjSeq)
	bb.WriteByte(':')
	bb.WriteString(strconv.FormatUint(expect, 10))
	bb.WriteString(CR_LF)
	bb.WriteString(CR_LF)
	hdrLen := bb.Len()
	bb.Write(body)
	_, err = sess.jsa.storeMsg(subj, hdrLen, bb.Bytes())
	return err
}

// acquisitionElection is the ownership member of a PUBLISH acquisition, or nil when it carries none.
//
// A QoS 1 delivery whose message was published at QoS 2 can be handed over until its first send, so an
// acquisition of one still PROVEN UNSENT marks its ownership in the same batch, at the sequence read:
// the acquisition and a hand-over contend on that record. The caller's register carries no output
// token, and one still in flight loses to the authority this batch moves, so the marker alone proves
// it. Once the marker is gone the client may hold the PUBLISH; its resend is this client's whoever
// the message was handed to, and touches no ownership.
func (jsa *mqttJSA) acquisitionElection(r *mqttAcquireActionRequest, x *mqttOutboundExchange) (*mqttTransitionMember, error) {
	if r.Kind != mqttActionPublish || x.PubQoS != 2 || x.SharedAcq == nil {
		return nil, nil
	}
	idHash := getHash(r.ID)
	marker := jsa.loadOccupantMarkerLoad(mqttInflightSubject(idHash, x.Gen, x.PI))
	switch {
	case marker.kind == mqttInflightResponseAbsent:
		return nil, nil
	case !mqttMarkerNamesAllocation(marker, r.Register.Nonce):
		return nil, fmt.Errorf("acquiring the first send of exchange %q: its unsent marker cannot be read as its own", x.Nonce)
	}
	_, _, _, ts, _ := ackReplyInfo(r.Register.SourceAckReply)
	s := mqttElectionSource{group: x.SharedAcq.Group, inc: x.SharedAcq.Inc, seq: r.Register.Seq, ts: ts}
	read := jsa.loadSharedOwnerships(r.Epoch, []mqttElectionSource{s})[0]
	if read.err != nil {
		return nil, read.err
	}
	if !read.o.owns(idHash, x.Gen, x.Nonce) {
		return nil, fmt.Errorf("acquiring the first send of exchange %q of source %d: %w", x.Nonce, s.seq, errMQTTElectionEnded)
	}
	o := *read.o
	o.Acquired = true
	body, err := json.Marshal(&o)
	if err != nil {
		return nil, err
	}
	subj := mqttSharedOwnershipSubject(s.group, s.inc, s.seq)
	if h := mqttTestElectionPauseHook.Get(); h != nil {
		h("acquire", subj)
	}
	return &mqttTransitionMember{subj: subj, expect: read.seq, body: body}, nil
}

// withdrawDisplaced ends a delivery whose first acquisition found its message elected for another
// exchange. Nothing was sent under it, so the exchange is withdrawn and its identifier freed; the
// source is the other exchange's to acknowledge. An acquisition whose outcome is still unknown keeps
// the entry, as does one that may have been attempted before.
//
// The section is open; session lock NOT held on entry.
func (sess *mqttSession) withdrawDisplaced(sec *mqttPublishSection) {
	if !sec.tok.displaced || sec.tok.actionHeld || !sess.oversizeDisposalAllowed(sec.cc, sec.pi, sec.tok) {
		return
	}
	sess.dropProvenUnsentEntryFor(sec.pi, nil, sec.lic, false, nil)
}
