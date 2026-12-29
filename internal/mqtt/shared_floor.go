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
	"math/rand"
	"strconv"
	"strings"
	"time"
)

// The settled FLOORS of a shared group: what lets an ownership be removed while its group lives.
//
// An election composed while a source had no owner is create-only on its ownership, so once that
// ownership is removed the election lands and the message has two owners. A floor closes that: it
// says that every source of its shard at or below Through is settled, it is raised BEFORE an ownership
// below it is removed, and a first election expects the floor at the sequence it read. An election that
// was overtaken loses on the floor, in the store.
//
//   - A floor is written by compare-and-set and only grows, so an old reading of one is still true.
//   - Floors come in shards by source sequence, because a store refuses two batches in process that name
//     one subject: one floor for the group would make its members' admissions refuse each other.
//   - A source at or below its floor is WITHHELD, never acknowledged: after a power loss the stream can
//     issue its sequence again, to a message nobody has seen.

const (
	// mqttSharedFloorClassTk is the floor's record class in the shared subject space.
	mqttSharedFloorClassTk = "floor"

	// mqttSharedFloorShards is how many floors an incarnation has. Part of the persisted format.
	mqttSharedFloorShards = 1024
)

// mqttSharedIncElectionFilters names every ownership and every floor of one incarnation: what its
// retirement purges.
func mqttSharedIncElectionFilters(qkey string, inc uint64) []string {
	return []string{
		mqttSharedOwnershipIncFilter(qkey, inc),
		mqttSharedLifecycleStreamSubjectPrefix + mqttSharedFloorClassTk + "." + qkey + "_" + mqttSharedIncToken(inc) + ".*",
	}
}

func mqttSharedFloorShardOf(seq uint64) uint64 { return seq % mqttSharedFloorShards }

func mqttSharedFloorSubject(qkey string, inc, shard uint64) string {
	return mqttSharedLifecycleStreamSubjectPrefix + mqttSharedFloorClassTk + "." + qkey + "_" +
		mqttSharedIncToken(inc) + "." + strconv.FormatUint(shard, 10)
}

// mqttSharedFloor is the persisted record.
type mqttSharedFloor struct {
	Epoch string `json:"epoch"`
	Group string `json:"group"`
	Inc   uint64 `json:"inc"`
	Shard uint64 `json:"shard"`
	// Through is the last settled source sequence on $MQTT_msgs, always the end of an ownership window.
	Through uint64 `json:"through"`
}

var mqttSharedFloorMembers = map[string]struct{}{
	"epoch": {}, "group": {}, "inc": {}, "shard": {}, "through": {},
}

// mqttDecodeSharedFloor decodes the floor stored on subject and refuses every body this broker does not
// write there.
func mqttDecodeSharedFloor(subject string, data []byte, wantEpoch string) (*mqttSharedFloor, error) {
	const noun = "a shared floor"
	if err := mqttJSONMembersAreExactAndUnique(data, mqttSharedFloorMembers, noun); err != nil {
		return nil, err
	}
	if err := mqttJSONMembersArePresent(data, mqttSharedFloorMembers, noun); err != nil {
		return nil, err
	}
	f := &mqttSharedFloor{}
	if err := json.Unmarshal(data, f); err != nil {
		return nil, err
	}
	switch {
	case f.Epoch != wantEpoch:
		return nil, fmt.Errorf("shared floor carries recovery epoch %q, not %q", f.Epoch, wantEpoch)
	case !mqttValidSharedGroupKey(f.Group) || f.Inc == 0 || f.Shard >= mqttSharedFloorShards:
		return nil, fmt.Errorf("shared floor names group %q incarnation %d shard %d", f.Group, f.Inc, f.Shard)
	case f.Through == 0 || (f.Through+1)%mqttSharedOwnershipWindow != 0:
		return nil, fmt.Errorf("shared floor ends at source sequence %d, which ends no window", f.Through)
	}
	if own := mqttSharedFloorSubject(f.Group, f.Inc, f.Shard); own != subject {
		return nil, fmt.Errorf("a shared floor on %q names %q", subject, own)
	}
	return f, nil
}

// mqttSharedFloorRead is one floor as it was read: absent (0, 0, nil), standing, or unreadable.
type mqttSharedFloorRead struct {
	through uint64
	seq     uint64
	err     error
}

func mqttSharedFloorFromResponse(epoch, subj string, resp *JSApiMsgGetResponse, err error) mqttSharedFloorRead {
	switch mqttClassifyMsgGetResponse(resp) {
	case mqttInflightResponseAbsent:
		return mqttSharedFloorRead{}
	case mqttInflightResponsePresent:
		f, derr := mqttDecodeSharedFloor(subj, resp.Message.Data, epoch)
		if derr != nil {
			return mqttSharedFloorRead{err: derr}
		}
		return mqttSharedFloorRead{through: f.Through, seq: resp.Message.Sequence}
	}
	if err == nil {
		err = errMQTTAnswerlessMsgGet
	}
	return mqttSharedFloorRead{err: fmt.Errorf("reading the floor on %q: %w", subj, err)}
}

// loadSharedFloors reads floors by subject, in order.
func (jsa *mqttJSA) loadSharedFloors(epoch string, subjs []string) []mqttSharedFloorRead {
	resps, err := jsa.loadLastMsgForMulti(mqttSessStreamName, subjs)
	reads := make([]mqttSharedFloorRead, len(subjs))
	for i, subj := range subjs {
		var resp *JSApiMsgGetResponse
		if i < len(resps) {
			resp = resps[i]
		}
		reads[i] = mqttSharedFloorFromResponse(epoch, subj, resp, err)
	}
	return reads
}

// admits reports, as an error, why the floor lets nobody be elected for source s.
func (f mqttSharedFloorRead) admits(s mqttElectionSource) error {
	if f.err != nil {
		return f.err
	}
	if s.seq <= f.through {
		return fmt.Errorf("group %q settled every source up to %d, so this is a sequence issued again after a "+
			"data loss, or an offer whose settlement was lost; it is withheld until the group's last member leaves",
			s.group, f.through)
	}
	return nil
}

// mqttElectionFence is the expectation a first election adds to its batch: the floor of its source,
// at the sequence it was read (0 when none stood). The zero value is no fence.
//
// The ownership's own member is create-only and a member carries one expectation, so the fence rides
// the elected exchange's member instead of that member's create-only expectation. Nothing is lost: the
// exchange's subject ends in its random nonce, and the batch is conditional on the authority.
type mqttElectionFence struct {
	subj string
	seq  uint64
}

// mqttFirstElectionFence is the fence the first election of source seq owes, its floor read at floorSeq.
func mqttFirstElectionFence(qkey string, inc, seq, floorSeq uint64) mqttElectionFence {
	return mqttElectionFence{subj: mqttSharedFloorSubject(qkey, inc, mqttSharedFloorShardOf(seq)), seq: floorSeq}
}

// electionFence is the fence the exchange admitted through s carries. An election over a standing ownership
// owes none: that is a QoS 1 one, which may be handed over for as long as it stands, and the election expects
// its sequence.
func (s *mqttAdmitShared) electionFence() mqttElectionFence {
	if s == nil || s.Election == nil || s.Election.Expect != 0 {
		return mqttElectionFence{}
	}
	return mqttFirstElectionFence(s.Acq.Group, s.Acq.Inc, s.Election.Seq, s.Election.Floor)
}

// checkElectionFence judges the fence of the exchange that ownership o elects, whose member expects
// ownership sequence expect: the floor it names, and that this floor leaves the source open.
func (jsa *mqttJSA) checkElectionFence(a *mqttTransitionAttempt, o *mqttSharedOwnership, expect uint64, fence mqttElectionFence) error {
	var want mqttElectionFence
	if expect == 0 {
		want = mqttFirstElectionFence(o.Group, o.Inc, o.Seq, fence.seq)
	}
	if fence != want {
		return fmt.Errorf("transition %q elects source %q/%d/%d at expectation %d fenced on %q at %d, not on %q",
			a.Txn, o.Group, o.Inc, o.Seq, expect, fence.subj, fence.seq, want.subj)
	}
	if fence.subj == _EMPTY_ || fence.seq == 0 {
		return nil // absence is the store's to compare
	}
	smsg, err := jsa.readAtExpectation(fence.subj, fence.seq, fmt.Sprintf("transition %q is fenced on a floor", a.Txn))
	if err != nil {
		return err
	}
	if smsg == nil {
		return fmt.Errorf("transition %q is fenced on a floor on %q that does not stand", a.Txn, fence.subj)
	}
	f, err := mqttDecodeSharedFloor(fence.subj, smsg.Data, a.Epoch)
	if err != nil {
		return fmt.Errorf("transition %q is fenced on an unsupported floor: %w", a.Txn, err)
	}
	if o.Seq <= f.Through {
		return fmt.Errorf("transition %q elects source %d of group %q, whose floor stands at %d", a.Txn, o.Seq, o.Group, f.Through)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Raising the floors and removing what they cover
// ---------------------------------------------------------------------------

const (
	// mqttSharedFloorBurst is how many floors are read or written in one request burst.
	mqttSharedFloorBurst = 128

	// mqttSharedFloorAttempts bounds the writes of one floor that an election in process refuses.
	mqttSharedFloorAttempts = 10

	// mqttSharedSettledMin is how many settled ownerships a group keeps before a pass removes them, so
	// that a pass writes no more floors than it removes records.
	mqttSharedSettledMin = mqttSharedFloorShards
)

// mqttSharedSettledThrough is the last source of the last window that lies wholly at or below an ack
// floor, or 0.
func mqttSharedSettledThrough(ackFloor uint64) uint64 {
	if n := (ackFloor + 1) / mqttSharedOwnershipWindow; n > 0 {
		return n*mqttSharedOwnershipWindow - 1
	}
	return 0
}

// removeSettledOwnerships removes the ownerships of incarnation inc in every window that ends at or
// below through, and returns how many windows it purged. The caller established that every source of the
// incarnation up to through is settled.
//
// THE FLOORS COME FIRST, ALL OF THEM, EACH CONFIRMED: from then on no first election below them can land,
// and a window is purged by its name, whatever stands in it. So the listing only says where to look: a
// window it missed is found by a later pass, and a purge that applies late is still right.
func (jsa *mqttJSA) removeSettledOwnerships(epoch, qkey string, inc, through uint64) (removed int, err error) {
	windows, n, lerr := jsa.settledOwnershipWindows(qkey, inc, through)
	if n < mqttSharedSettledMin {
		return 0, lerr
	}
	if err := jsa.raiseSharedFloors(epoch, qkey, inc, through); err != nil {
		return 0, errors.Join(lerr, err)
	}
	for _, w := range windows {
		if err := jsa.purgeStream(mqttSessStreamName, mqttSharedOwnershipWindowFilter(qkey, inc, w), 0, false); err != nil {
			return removed, errors.Join(lerr, fmt.Errorf("purging the ownerships of window %d: %w", w, err))
		}
		removed++
	}
	return removed, lerr
}

// settledOwnershipWindows lists the windows ending at or below through that hold an ownership, and how
// many they hold. An error says that the listing did not reach its end; what it returns stands.
func (jsa *mqttJSA) settledOwnershipWindows(qkey string, inc, through uint64) (windows []uint64, n int, err error) {
	prefix, filter := mqttSharedOwnershipPrefix(qkey, inc), mqttSharedOwnershipIncFilter(qkey, inc)
	seen := map[uint64]struct{}{}
	for offset, done := 0, false; !done; {
		p, perr := jsa.streamSubjectsCompletePage(mqttSessStreamName, filter, offset)
		if perr != nil {
			return windows, n, perr
		}
		next, last, ok := mqttSubjectPageAdvance(p, filter, offset)
		if !ok {
			return windows, n, fmt.Errorf("the listing of %q is incomplete", filter)
		}
		for subj := range p.Subjects {
			tk, _, _ := strings.Cut(subj[len(prefix):], ".")
			w, werr := strconv.ParseUint(tk, 10, 64)
			if werr != nil || w >= (through+1)/mqttSharedOwnershipWindow {
				continue
			}
			n++
			if _, dup := seen[w]; !dup {
				seen[w] = struct{}{}
				windows = append(windows, w)
			}
		}
		offset, done = next, last
	}
	return windows, n, nil
}

// raiseSharedFloors confirms every floor of incarnation inc at or above through, raising those below it.
func (jsa *mqttJSA) raiseSharedFloors(epoch, qkey string, inc, through uint64) error {
	for at := uint64(0); at < mqttSharedFloorShards; at += mqttSharedFloorBurst {
		shards := make([]uint64, 0, mqttSharedFloorBurst)
		for shard := at; shard < min(at+mqttSharedFloorBurst, mqttSharedFloorShards); shard++ {
			shards = append(shards, shard)
		}
		if err := jsa.raiseSharedFloorBurst(epoch, qkey, inc, through, shards); err != nil {
			return err
		}
	}
	return nil
}

// raiseSharedFloorBurst raises the floors of some shards. Each write expects the floor it read, and a
// refused one is read again before it is repeated, so a floor another sweep raised further meanwhile is
// left there. A write without an answer is not a raised floor.
func (jsa *mqttJSA) raiseSharedFloorBurst(epoch, qkey string, inc, through uint64, shards []uint64) error {
	for attempt := 1; ; attempt++ {
		subjs := make([]string, len(shards))
		for i, shard := range shards {
			subjs[i] = mqttSharedFloorSubject(qkey, inc, shard)
		}
		var sent []mqttPendingStore
		var raising []uint64
		for i, f := range jsa.loadSharedFloors(epoch, subjs) {
			if f.err != nil {
				return f.err
			}
			if f.through >= through {
				continue
			}
			body, err := json.Marshal(&mqttSharedFloor{Epoch: epoch, Group: qkey, Inc: inc, Shard: shards[i], Through: through})
			if err != nil {
				return err
			}
			msg, hdr := mqttFrameRecordWrite(f.seq, body)
			sent = append(sent, jsa.submitStoreMsg(subjs[i], hdr, msg))
			raising = append(raising, shards[i])
		}
		var refused []uint64
		var failed error
		for i := range sent {
			switch _, err := sent[i].await(); {
			case mqttIsStaleExpectation(err):
				refused = append(refused, raising[i])
			case err != nil && failed == nil:
				failed = fmt.Errorf("raising the floor on %q: %w", sent[i].subject, err)
			}
		}
		switch {
		case failed != nil:
			return failed
		case len(refused) == 0:
			return nil
		case attempt == mqttSharedFloorAttempts:
			return fmt.Errorf("%d floors of incarnation %d of %q stayed contended", len(refused), inc, qkey)
		}
		shards = refused
		time.Sleep(mqttAuthorityContentionBackoff(rand.Float64()))
	}
}
