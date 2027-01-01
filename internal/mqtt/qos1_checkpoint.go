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

// The QoS 1 checkpoint: one record per client generation naming every fast-path QoS 1 allocation
// that may be on the wire (docs/ARCHITECTURE.md, "The QoS 1 fast path").

package mqtt

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
)

// mqttQoS1CheckpointClassTk names the record's fact: which QoS 1 packet identifiers a generation's
// current tenure may have put on the wire.
const mqttQoS1CheckpointClassTk = "qos1ck"

// mqttQoS1CheckpointMaxBytes is format 3's fixed bound on a checkpoint body. It is a protocol
// constant, the same for every broker, so a checkpoint one broker wrote is one every successor can
// rewrite in its acceptance batch; every NATS peer's max_payload must cover it with the batch
// framing (backend.MinServerMaxPayload, a deployment prerequisite).
const mqttQoS1CheckpointMaxBytes = 256 * 1024

// mqttQoS1CheckpointVersion is the body's schema version within format 3.
const mqttQoS1CheckpointVersion = 1

// The two serialized dispositions. A fresh allocation (no frame ever consumed) is never
// checkpointed, and a settlement (PUBACK received) is live-only.
const (
	mqttQoS1CkOpen = "o" // a frame consumed at least once, no PUBACK: carries its source
	mqttQoS1CkHold = "h" // possibly attempted on the writing binding, its source owned elsewhere
)

// mqttQoS1CheckpointSubject is the checkpoint of generation gen of the client of idHash. It sits
// under the generation purge filter, so the generation's retirement removes it.
func mqttQoS1CheckpointSubject(idHash, gen string) string {
	return mqttOutboundRecordSubjectPrefix() + mqttQoS1CheckpointClassTk + "." + idHash + "." + gen
}

// mqttQoS1Checkpoint is the persisted body.
type mqttQoS1Checkpoint struct {
	V int                       `json:"v"`
	T string                    `json:"t"` // the tenure whose writer owns the record
	C bool                      `json:"c"` // closed by the generation's retirement: no writer may write again
	E []mqttQoS1CheckpointEntry `json:"e"`
}

// mqttQoS1CheckpointEntry is one allocation. Every field has a bounded width, so an entry's
// worst-case size is known when its licence is granted and never grows.
type mqttQoS1CheckpointEntry struct {
	D string `json:"d"`
	P uint16 `json:"p"`
	N string `json:"n"`
	U string `json:"u,omitempty"` // the source durable (open only)
	Q uint64 `json:"q,omitempty"` // the source stream sequence (open only)
	// R is the consumer delivery sequence of the offer under which the allocation's frame was first
	// consumed (open only; 0: none recorded). A resume rebuilds a NAK subject from it, a redelivery hint
	// that grants nothing (mqttRestoredSourceReply).
	R uint64 `json:"r,omitempty"`
}

var errMQTTQoS1CheckpointMalformed = errors.New("malformed QoS 1 checkpoint")

// mqttEncodeQoS1Checkpoint encodes a body with its entries ordered by packet identifier.
func mqttEncodeQoS1Checkpoint(ck *mqttQoS1Checkpoint) ([]byte, error) {
	out := *ck
	out.V = mqttQoS1CheckpointVersion
	out.E = append([]mqttQoS1CheckpointEntry(nil), ck.E...)
	if out.E == nil {
		out.E = []mqttQoS1CheckpointEntry{}
	}
	sort.Slice(out.E, func(i, j int) bool { return out.E[i].P < out.E[j].P })
	if err := mqttValidateQoS1Checkpoint(&out); err != nil {
		return nil, err
	}
	b, err := json.Marshal(&out)
	if err != nil {
		return nil, err
	}
	if len(b) > mqttQoS1CheckpointMaxBytes {
		return nil, fmt.Errorf("%w: %d bytes exceed the %d-byte bound", errMQTTQoS1CheckpointMalformed, len(b), mqttQoS1CheckpointMaxBytes)
	}
	return b, nil
}

// mqttDecodeQoS1Checkpoint decodes a stored body. The schema is closed: an unknown member, an
// unknown version or disposition, a duplicate identifier or source, or a field a disposition does
// not allow makes the whole record malformed, and a malformed checkpoint is refused, never read
// around.
func mqttDecodeQoS1Checkpoint(b []byte) (*mqttQoS1Checkpoint, error) {
	if len(b) > mqttQoS1CheckpointMaxBytes {
		return nil, fmt.Errorf("%w: %d bytes exceed the %d-byte bound", errMQTTQoS1CheckpointMalformed, len(b), mqttQoS1CheckpointMaxBytes)
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	var ck mqttQoS1Checkpoint
	if err := dec.Decode(&ck); err != nil {
		return nil, fmt.Errorf("%w: %v", errMQTTQoS1CheckpointMalformed, err)
	}
	// Nothing but whitespace may follow the object. dec.More is not that test: it reports false
	// before a stray closing delimiter, which would let a damaged record decode as its prefix.
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("%w: trailing data", errMQTTQoS1CheckpointMalformed)
	}
	if ck.E == nil {
		return nil, fmt.Errorf("%w: no entry list", errMQTTQoS1CheckpointMalformed)
	}
	if err := mqttValidateQoS1Checkpoint(&ck); err != nil {
		return nil, err
	}
	// CANONICAL BYTES ONLY: every writer encodes with mqttEncodeQoS1Checkpoint, so stored bytes are
	// exactly what it produces for the value they decode to. Anything else (a repeated or
	// differently cased member that encoding/json would fold into one value, reordered entries,
	// stray whitespace) is a shape this format never writes and is refused rather than read around.
	if canon, err := mqttEncodeQoS1Checkpoint(&ck); err != nil || !bytes.Equal(canon, b) {
		return nil, fmt.Errorf("%w: not the canonical encoding", errMQTTQoS1CheckpointMalformed)
	}
	return &ck, nil
}

func mqttValidateQoS1Checkpoint(ck *mqttQoS1Checkpoint) error {
	if ck.V != mqttQoS1CheckpointVersion {
		return fmt.Errorf("%w: version %d", errMQTTQoS1CheckpointMalformed, ck.V)
	}
	if ck.T == _EMPTY_ {
		// The tenure is the authority's value, validated there; the checkpoint only carries it.
		return fmt.Errorf("%w: no tenure", errMQTTQoS1CheckpointMalformed)
	}
	if ck.C && len(ck.E) != 0 {
		return fmt.Errorf("%w: a closed checkpoint names %d allocations", errMQTTQoS1CheckpointMalformed, len(ck.E))
	}
	pis := make(map[uint16]struct{}, len(ck.E))
	type src struct {
		u string
		q uint64
	}
	srcs := make(map[src]struct{}, len(ck.E))
	for _, e := range ck.E {
		if e.P == 0 || !mqttValidInflightNonce(e.N) {
			return fmt.Errorf("%w: entry %+v has no identifier or nonce", errMQTTQoS1CheckpointMalformed, e)
		}
		if _, dup := pis[e.P]; dup {
			return fmt.Errorf("%w: packet identifier %d named twice", errMQTTQoS1CheckpointMalformed, e.P)
		}
		pis[e.P] = struct{}{}
		switch e.D {
		case mqttQoS1CkOpen:
			if e.U == _EMPTY_ || e.Q == 0 {
				return fmt.Errorf("%w: open entry %d has no source", errMQTTQoS1CheckpointMalformed, e.P)
			}
			k := src{e.U, e.Q}
			if _, dup := srcs[k]; dup {
				return fmt.Errorf("%w: source %s/%d named twice", errMQTTQoS1CheckpointMalformed, e.U, e.Q)
			}
			srcs[k] = struct{}{}
		case mqttQoS1CkHold:
			if e.U != _EMPTY_ || e.Q != 0 || e.R != 0 {
				return fmt.Errorf("%w: hold entry %d carries a source or a delivery sequence", errMQTTQoS1CheckpointMalformed, e.P)
			}
		default:
			return fmt.Errorf("%w: entry %d has disposition %q", errMQTTQoS1CheckpointMalformed, e.P, e.D)
		}
	}
	return nil
}

// mqttQoS1CheckpointEntryWorstCase is the most bytes one entry of a source durable of length
// durLen can take in an encoded body, separator included: every number at its maximal decimal
// width, the nonce at its fixed length. A licence reserves this before its first frame, so the
// entry it becomes can never need more.
func mqttQoS1CheckpointEntryWorstCase(durLen int) int {
	maxPI := len(strconv.FormatUint(uint64(^uint16(0)), 10))
	maxSeq := len(strconv.FormatUint(^uint64(0), 10))
	// {"d":"o","p":65535,"n":"<nonce>","u":"<durable>","q":18446744073709551615,"r":18446744073709551615},
	return len(`{"d":"o","p":,"n":"","u":"","q":,"r":},`) + maxPI + mqttInflightNonceLen + durLen + 2*maxSeq
}

// mqttQoS1CheckpointFrameBytes is the body's fixed part beside its entries for a tenure of tenureLen
// characters: `{"v":1,"t":"<tenure>","c":false,"e":[]}`.
func mqttQoS1CheckpointFrameBytes(tenureLen int) int {
	return len(`{"v":,"t":"","c":false,"e":[]}`) + len(strconv.Itoa(mqttQoS1CheckpointVersion)) + tenureLen
}

// mqttNewQoS1Checkpoint is an open, empty checkpoint for tenure.
func mqttNewQoS1Checkpoint(tenure string) *mqttQoS1Checkpoint {
	return &mqttQoS1Checkpoint{V: mqttQoS1CheckpointVersion, T: tenure, E: []mqttQoS1CheckpointEntry{}}
}

// mqttCheckAcceptCheckpoint is the write boundary's rule for an acceptance's checkpoint member. An
// acceptance installing a generation creates its checkpoint empty and open, create-only, under the
// tenure it installs; a resume rewrites the generation's checkpoint under the new tenure at the
// exact sequence it read, carrying entries it does not judge (they are reconciled after the
// acceptance lands), so the predecessor's next write fails its expected sequence.
func mqttCheckAcceptCheckpoint(t *mqttAuthorityTransition) error {
	a, next := t.Attempt, t.Auth
	ck := t.Checkpoint
	if ck == nil {
		return fmt.Errorf("a %s transition of %q writes no QoS 1 checkpoint", a.Kind, a.ID)
	}
	if next == nil {
		return fmt.Errorf("a %s transition of %q installs no authority", a.Kind, a.ID)
	}
	if want := mqttQoS1CheckpointSubject(getHash(a.ID), next.Gen); ck.subj != want {
		return fmt.Errorf("a %s transition of %q writes its QoS 1 checkpoint at %q, not %q", a.Kind, a.ID, ck.subj, want)
	}
	body, err := mqttDecodeQoS1Checkpoint(ck.body)
	if err != nil {
		return fmt.Errorf("a %s transition of %q: %w", a.Kind, a.ID, err)
	}
	if body.T != next.Tenure || body.C {
		return fmt.Errorf("a %s transition of %q writes a QoS 1 checkpoint of tenure %q (closed %v) while installing tenure %q",
			a.Kind, a.ID, body.T, body.C, next.Tenure)
	}
	installs := t.Prev == nil || next.Gen != t.Prev.Gen
	switch {
	case installs && (ck.expect != 0 || len(body.E) != 0):
		return fmt.Errorf("a %s transition of %q installs generation %q but does not create its QoS 1 checkpoint empty", a.Kind, a.ID, next.Gen)
	case !installs && ck.expect == 0:
		return fmt.Errorf("a resume of %q rewrites its QoS 1 checkpoint without the sequence it read", a.ID)
	}
	return nil
}

// mqttQoS1CheckpointRead is a checkpoint as read: the body and the sequence it stands at.
type mqttQoS1CheckpointRead struct {
	Body *mqttQoS1Checkpoint
	Seq  uint64
}

// errMQTTQoS1CheckpointAbsent: a serving format-3 generation without its checkpoint. Every
// acceptance that installs a generation creates one, so its absence is a store this format does not
// define, and the resume is refused rather than read around.
var errMQTTQoS1CheckpointAbsent = errors.New("the generation's QoS 1 checkpoint is absent")

// loadQoS1Checkpoint reads generation gen's checkpoint. An explicit no-message answer is
// errMQTTQoS1CheckpointAbsent; any other failure is returned as it came (an unread result, never an
// absence); a body that does not decode is malformed.
func (jsa *mqttJSA) loadQoS1Checkpoint(idHash, gen string) (*mqttQoS1CheckpointRead, error) {
	sm, err := jsa.loadLastMsgFor(mqttSessStreamName, mqttQoS1CheckpointSubject(idHash, gen))
	if err != nil {
		if !isErrorOtherThan(err, JSNoMessageFoundErr) {
			return nil, errMQTTQoS1CheckpointAbsent
		}
		return nil, err
	}
	body, derr := mqttDecodeQoS1Checkpoint(sm.Data)
	if derr != nil {
		return nil, derr
	}
	return &mqttQoS1CheckpointRead{Body: body, Seq: sm.Sequence}, nil
}

// mqttAcceptCheckpointMember composes an acceptance's checkpoint member (mqttCheckAcceptCheckpoint
// states the rule): empty and create-only when the acceptance installs a generation; on a resume,
// the read body's entries VERBATIM under the new tenure, expecting the read sequence. A resume
// that read no checkpoint, or a closed one, is refused.
func mqttAcceptCheckpointMember(r mqttAcceptRequest, prev, next *mqttOutboundAuthority) (*mqttTransitionMember, error) {
	subj := mqttQoS1CheckpointSubject(getHash(r.ID), next.Gen)
	if prev == nil || prev.Gen != next.Gen {
		b, err := mqttEncodeQoS1Checkpoint(mqttNewQoS1Checkpoint(next.Tenure))
		if err != nil {
			return nil, err
		}
		return &mqttTransitionMember{subj: subj, expect: 0, body: b}, nil
	}
	if r.Checkpoint == nil || r.Checkpoint.Body == nil || r.Checkpoint.Seq == 0 {
		return nil, fmt.Errorf("resuming %q: %w", r.ID, errMQTTQoS1CheckpointAbsent)
	}
	if r.Checkpoint.Body.C {
		return nil, fmt.Errorf("resuming %q: the QoS 1 checkpoint of %q is closed", r.ID, next.Gen)
	}
	out := mqttNewQoS1Checkpoint(next.Tenure)
	out.E = append(out.E, r.Checkpoint.Body.E...)
	b, err := mqttEncodeQoS1Checkpoint(out)
	if err != nil {
		return nil, err
	}
	return &mqttTransitionMember{subj: subj, expect: r.Checkpoint.Seq, body: b}, nil
}

// storeQoS1CheckpointCAS writes a checkpoint body expecting expectSeq as the subject's last
// sequence and returns the sequence it landed at. Every writer but an acceptance batch uses it, and
// never at expectSeq 0, so nothing but an acceptance can create a checkpoint.
func (jsa *mqttJSA) storeQoS1CheckpointCAS(subject string, expectSeq uint64, body []byte) (uint64, error) {
	if expectSeq == 0 {
		return 0, fmt.Errorf("a QoS 1 checkpoint is created only by an acceptance")
	}
	if h := mqttTestQoS1CheckpointStoreHook.Get(); h != nil {
		if err := h(subject, body); err != nil {
			return 0, err
		}
	}
	bb := bytes.Buffer{}
	bb.WriteString(hdrLine)
	bb.WriteString(JSExpectedLastSubjSeq)
	bb.WriteString(":")
	bb.WriteString(strconv.FormatUint(expectSeq, 10))
	bb.WriteString(CR_LF)
	bb.WriteString(CR_LF)
	hdr := bb.Len()
	bb.Write(body)
	resp, err := jsa.storeMsg(subject, hdr, bb.Bytes())
	if err != nil {
		return 0, err
	}
	return resp.Sequence, nil
}

// mqttTestQoS1CheckpointStoreHook sees every checkpoint write before it is sent; a non-nil error
// fails it unsent, as a store that refused it would. Nil in production.
var mqttTestQoS1CheckpointStoreHook = new(mqttKnob[func(subject string, body []byte) error])

// mqttQoS1CheckpointCloseAttempts bounds one retirement step's close: each attempt follows a read
// showing the checkpoint moved, so it is contention, never an unread result.
const mqttQoS1CheckpointCloseAttempts = 8

// closeQoS1Checkpoint closes generation gen's checkpoint for its retirement, BEFORE the retirement
// samples its purge bound, by expected-sequence writes only: already closed or authoritatively
// absent is done (nothing can create it again), open at X is rewritten closed expecting X. A writer
// paused across the close then fails its expected sequence and reads it closed; a closer delayed past
// the bound and the purge fails its own expected sequence. Any unread result is returned, so the
// retirement stays in its fenced phase.
func (jsa *mqttJSA) closeQoS1Checkpoint(idHash, gen string) error {
	subj := mqttQoS1CheckpointSubject(idHash, gen)
	for attempt := 0; attempt < mqttQoS1CheckpointCloseAttempts; attempt++ {
		ck, err := jsa.loadQoS1Checkpoint(idHash, gen)
		switch {
		case errors.Is(err, errMQTTQoS1CheckpointAbsent):
			return nil
		case err != nil:
			return fmt.Errorf("closing the QoS 1 checkpoint of %q: %w", gen, err)
		case ck.Body.C:
			return nil
		}
		closed := &mqttQoS1Checkpoint{V: mqttQoS1CheckpointVersion, T: ck.Body.T, C: true, E: []mqttQoS1CheckpointEntry{}}
		b, eerr := mqttEncodeQoS1Checkpoint(closed)
		if eerr != nil {
			return eerr
		}
		if _, werr := jsa.storeQoS1CheckpointCAS(subj, ck.Seq, b); werr != nil {
			if isQoS2CASRejection(werr) {
				continue
			}
			return fmt.Errorf("closing the QoS 1 checkpoint of %q: %w", gen, werr)
		}
		return nil
	}
	return fmt.Errorf("closing the QoS 1 checkpoint of %q: still moving after %d attempts", gen, mqttQoS1CheckpointCloseAttempts)
}

// acceptRecordsMoved reports whether an acceptance's checkpoint or window member can no longer land.
func (jsa *mqttJSA) acceptRecordsMoved(t *mqttAuthorityTransition) (bool, error) {
	for _, m := range []*mqttTransitionMember{t.Checkpoint, t.Window} {
		if moved, err := jsa.acceptMemberMoved(m); err != nil || moved {
			return moved, err
		}
	}
	return false, nil
}

// acceptMemberMoved reports whether member ck can no longer land as composed: the subject stands at
// another sequence than it expects (or exists, for a creation). An unread result is returned as an
// error, never as unmoved.
func (jsa *mqttJSA) acceptMemberMoved(ck *mqttTransitionMember) (bool, error) {
	if ck == nil {
		return false, nil
	}
	sm, err := jsa.loadLastMsgFor(mqttSessStreamName, ck.subj)
	switch {
	case err != nil && !isErrorOtherThan(err, JSNoMessageFoundErr):
		return ck.expect != 0, nil
	case err != nil:
		return false, err
	}
	return sm.Sequence != ck.expect, nil
}
