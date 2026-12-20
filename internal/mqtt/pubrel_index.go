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
	"slices"
	"sync"
)

// The PUBREL record index terminal disposal enumerates through.
//
// # Why it exists
//
// Terminal disposal must see every same-exchange PUBREL record on the incarnation's subject
// (disposeTerminalPubRelRecords). A fresh walk from sequence 1 per disposal costs one JetStream
// request per stored record, and the canonical record of every exchange still awaiting its
// PUBCOMP is stored there, so a burst of N QoS 2 deliveries cost O(N²) requests on the read loop
// and a PINGREQ queued behind the PUBCOMPs went unanswered past the client's keepalive.
//
// # Why it is complete
//
// Stream sequences only grow and a stored record never changes, so a record below the cursor
// was read by an earlier walk and a record at or above it is read by this call's walk: the
// records it yields are those a fresh walk started now would yield, except that some may have
// been removed since. Existence is the only stale fact, so presence is proven before anything acts
// on a candidate: an ordinary record's confirmed delete proves it (a failed one is read to tell a
// record gone from one standing), and an affine or refused record is point-read first. That holds under JetStream's contract; a store that answers a failed
// read with "no message" (issue #110) can leave a record behind the cursor or prune a live
// candidate until the index is rebuilt or the incarnation ends — stated in docs/CONFORMANCE.md,
// not worked around.
//
// It closes no writer race: a record stored after a slot is gone is found by no later disposal
// of that slot, with or without the index.

// mqttPubRelIndexCap bounds the records one index retains. Past it the call that would grow the
// index enumerates with the complete walk instead and the index is rebuilt from sequence 1 on
// the next call. A variable so tests can lower it.
var mqttPubRelIndexCap = 65536

// mqttPubRelIndex is one incarnation's enumerated PUBREL records, by sequence and by exchange.
type mqttPubRelIndex struct {
	subject string
	// mu serializes the walk and every mutation; it is held across JetStream requests, sess.mu
	// never is.
	mu   sync.Mutex
	next uint64
	recs map[uint64]mqttStoredPubRel
	// byExchange lists, per (identifier, owner nonce), the sequences of records whose owner is
	// valid. Only those can be a terminal slot's records (disposeTerminalPubRelRecords' match).
	byExchange map[mqttPubCompKey][]uint64
	// walks counts suffix walks, for tests.
	walks int
}

func newMQTTPubRelIndex(subject string) *mqttPubRelIndex {
	return &mqttPubRelIndex{
		subject:    subject,
		next:       1,
		recs:       make(map[uint64]mqttStoredPubRel),
		byExchange: make(map[mqttPubCompKey][]uint64),
	}
}

// pubRelIndexFor returns the session's index for subject, installing a fresh one when there is
// none or it names another subject. Session lock NOT held on entry.
func (sess *mqttSession) pubRelIndexFor(subject string) *mqttPubRelIndex {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if idx := sess.pubRelIndex; idx != nil && idx.subject == subject {
		return idx
	}
	idx := newMQTTPubRelIndex(subject)
	sess.pubRelIndex = idx
	return idx
}

// detachPubRelIndex drops idx only if it is still the session's: a replacement, for the same
// subject or another, is never cleared by an operation on its predecessor.
func (sess *mqttSession) detachPubRelIndex(idx *mqttPubRelIndex) {
	sess.mu.Lock()
	if sess.pubRelIndex == idx {
		sess.pubRelIndex = nil
	}
	sess.mu.Unlock()
}

// mqttPubRelIndexWalk is a suffix walk's verdict.
type mqttPubRelIndexWalk int

const (
	mqttPubRelIndexComplete   mqttPubRelIndexWalk = iota
	mqttPubRelIndexIncomplete                     // a read failed; the prefix read so far is kept
	mqttPubRelIndexOverflow                       // the index would pass its cap
)

// walkSuffixLocked reads from the cursor to the end of the subject. Each record is added and the
// cursor advanced past it together, so a failure leaves no unread record behind the cursor.
// idx.mu must be held.
func (idx *mqttPubRelIndex) walkSuffixLocked(jsa *mqttJSA) mqttPubRelIndexWalk {
	idx.walks++
	for {
		smsg, err := jsa.loadNextMsgFromSeq(mqttOutStreamName, idx.subject, idx.next)
		if err != nil {
			if isErrorOtherThan(err, JSNoMessageFoundErr) {
				return mqttPubRelIndexIncomplete
			}
			return mqttPubRelIndexComplete
		}
		if len(idx.recs) >= mqttPubRelIndexCap {
			return mqttPubRelIndexOverflow
		}
		rec := mqttStoredPubRelOf(smsg)
		idx.recs[rec.seq] = rec
		if rec.owner.State == mqttPubRelOwnerValid {
			k := mqttPubCompKey{pi: rec.pi, nonce: rec.owner.Nonce}
			idx.byExchange[k] = append(idx.byExchange[k], rec.seq)
		}
		idx.next = smsg.Sequence + 1
	}
}

// candidatesLocked returns the sequences indexed under (pi, nonce), ascending. idx.mu must be
// held.
func (idx *mqttPubRelIndex) candidatesLocked(pi uint16, nonce string) []uint64 {
	seqs := slices.Clone(idx.byExchange[mqttPubCompKey{pi: pi, nonce: nonce}])
	slices.Sort(seqs)
	return seqs
}

// pruneLocked forgets seq. Called only on proof the record is gone: a confirmed delete or a
// point read answering "no message". idx.mu must be held.
func (idx *mqttPubRelIndex) pruneLocked(seq uint64) {
	rec, ok := idx.recs[seq]
	if !ok {
		return
	}
	delete(idx.recs, seq)
	if rec.owner.State != mqttPubRelOwnerValid {
		return
	}
	k := mqttPubCompKey{pi: rec.pi, nonce: rec.owner.Nonce}
	seqs := slices.DeleteFunc(idx.byExchange[k], func(s uint64) bool { return s == seq })
	if len(seqs) == 0 {
		delete(idx.byExchange, k)
	} else {
		idx.byExchange[k] = seqs
	}
}

// mqttStoredPubRelOf decodes one stored PUBREL record, its verdict travelling with it as
// scanPubRelRecordsCharged's does.
func mqttStoredPubRelOf(smsg *StoredMsg) mqttStoredPubRel {
	shape, derr := mqttDecodeStoredPubRel(smsg.Header)
	return mqttStoredPubRel{
		seq: smsg.Sequence, pi: shape.pi, srcDur: shape.srcDur, srcSeq: shape.srcSeq,
		affRef: shape.affRef, owner: shape.owner, shapeErr: derr,
	}
}
