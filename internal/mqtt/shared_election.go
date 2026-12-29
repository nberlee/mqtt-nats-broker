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
	"errors"
	"fmt"
)

// The delivery side of a shared election: what a member's callback does about a message published at
// QoS 2 that its group was offered. The record is shared_ownership.go's and the batch rules are
// outbound_elections.go's.
//
// THE OWNERSHIP AND THE SOURCE'S FLOOR ARE READ BEFORE ANYTHING IS ALLOCATED, in one request burst per
// callback, and that read decides nothing by itself: every write that follows from it (the election in
// an admission, the QoS 0 election, the first acquisition's mark) is conditioned on what it read.
//
// UNDECIDED IS NOT ABSENT. An ownership that cannot be read, one about another message at the same
// sequence, and a missing one at or below the group's floor leave the offer unacknowledged for AckWait,
// holding no identifier.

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
	// floor is the sequence the source's floor stood at beside an absent ownership (loadSharedElections).
	floor uint64
	err   error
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
	subjs := make([]string, len(srcs))
	for i, s := range srcs {
		subjs[i] = mqttSharedOwnershipSubject(s.group, s.inc, s.seq)
	}
	resps, err := jsa.loadElectionRecords(subjs)
	reads := make([]mqttOwnershipRead, len(srcs))
	for i, s := range srcs {
		reads[i] = mqttOwnershipFromResponse(epoch, subjs[i], s, resps[i], err)
	}
	return reads
}

// loadSharedElections reads what electing each source depends on, in order: its ownership and, for one
// without an ownership, its floor. A floor that does not leave the source open is that read's error: the
// ownership may have been removed. A standing ownership needs no floor, whatever the floor says: it names
// its message by timestamp, and a write over it expects its sequence.
func (jsa *mqttJSA) loadSharedElections(epoch string, srcs []mqttElectionSource) []mqttOwnershipRead {
	n := len(srcs)
	subjs := make([]string, 2*n)
	for i, s := range srcs {
		subjs[i] = mqttSharedOwnershipSubject(s.group, s.inc, s.seq)
		subjs[n+i] = mqttSharedFloorSubject(s.group, s.inc, mqttSharedFloorShardOf(s.seq))
	}
	resps, err := jsa.loadElectionRecords(subjs)
	reads := make([]mqttOwnershipRead, n)
	for i, s := range srcs {
		reads[i] = mqttOwnershipFromResponse(epoch, subjs[i], s, resps[i], err)
		if reads[i].err != nil || reads[i].o != nil {
			continue
		}
		f := mqttSharedFloorFromResponse(epoch, subjs[n+i], resps[n+i], err)
		reads[i].floor, reads[i].err = f.seq, f.admits(s)
	}
	return reads
}

// loadElectionRecords reads the last record on each subject in one request burst. A subject without an
// answer has a nil response, and the error says why.
func (jsa *mqttJSA) loadElectionRecords(subjs []string) ([]*JSApiMsgGetResponse, error) {
	got, err := jsa.loadLastMsgForMulti(mqttSessStreamName, subjs)
	resps := make([]*JSApiMsgGetResponse, len(subjs))
	copy(resps, got)
	if h := mqttTestOwnershipReadHook.Get(); h != nil {
		for i, subj := range subjs {
			if h(subj) {
				resps[i] = nil
			}
		}
	}
	return resps, err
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

// readElections reads, for a callback's offers on a shared durable, what electing every message
// published at QoS 2 depends on. An offer it has no answer for reads as undecided (electionOf).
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
	for i, r := range sess.jsa.loadSharedElections(sess.asm.sessStreamEpoch, srcs) {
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

// mqttTestOwnershipReadHook fails one ownership or floor read when it returns true. Nil in production.
var mqttTestOwnershipReadHook = new(mqttKnob[func(subject string) bool])

// mqttTestElectionPauseHook runs before a write that follows from a read ownership: "qos0" before the
// QoS 0 election, "qos0-confirm" before each write confirming it, "acquire" before a first acquisition
// is committed. Nil in production.
var mqttTestElectionPauseHook = new(mqttKnob[func(site, subject string)])

// redecide re-reads the ownerships and floors of refused deliveries and moves each open one's expectations
// to what stands now. A refused batch does not say which member lost, so the ownerships do. Items without an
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
	for k, r := range sess.jsa.loadSharedElections(sess.asm.sessStreamEpoch, srcs) {
		verdicts[at[k]] = r.verdict()
		shared[at[k]].Election.Expect, shared[at[k]].Election.Floor = r.seq, r.floor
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
			c.Warnf("MQTT: withholding %d deliveries for client %q: who source %s/%d was elected for is not known",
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
// batch. Only a confirmed election lets the caller send. After any other answer another member may be the
// elected one, or a write may still land: nothing is sent, and the source's next offer reads what
// stands, so the group can lose the message, as QoS 0 allows.
//
// A write over a QoS 1 ownership expects its sequence and is confirmed by landing. A FIRST election takes
// two writes, since one write carries one expectation. The first creates the ownership. The second
// stores the same record again and expects the floor that was read before the first: a floor that had not
// moved by then removed no ownership of this source before the first write, which therefore found no
// owner. A floor that moved and still leaves the source open says the same, and is expected instead.
//
// Session lock NOT held on entry.
func (sess *mqttSession) electAtQoS0(s mqttElectionSource, e *mqttSharedElection) error {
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
	msg, hdr := mqttFrameRecordWrite(e.Expect, body)
	if _, err := sess.jsa.storeMsg(subj, hdr, msg); err != nil || e.Expect != 0 {
		return err
	}
	fence := mqttFirstElectionFence(s.group, s.inc, s.seq, e.Floor)
	for attempt := 1; ; attempt++ {
		if h := mqttTestElectionPauseHook.Get(); h != nil {
			h("qos0-confirm", subj)
		}
		msg, hdr := mqttFrameFencedWrite(fence, body, _EMPTY_, 0, false)
		_, err := sess.jsa.storeMsg(subj, hdr, msg)
		if err == nil || !mqttIsStaleExpectation(err) || attempt == mqttSharedFloorAttempts {
			return err
		}
		sess.authorityContentionWait()
		f := sess.jsa.loadSharedFloors(epoch, []string{fence.subj})[0]
		if ferr := f.admits(s); ferr != nil {
			return ferr
		}
		fence.seq = f.seq
	}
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
