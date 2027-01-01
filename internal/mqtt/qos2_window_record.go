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

// The QoS 2 window: one record per client generation naming every ordinary QoS 2 delivery whose
// exchange is not over (docs/ARCHITECTURE.md, "The QoS 2 window"). It is written AHEAD of every
// effect it licenses, unlike the QoS 1 checkpoint, which may forget an entry because QoS 1 permits a
// duplicate.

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

// mqttQoS2WindowClassTk names the record's fact: which QoS 2 exchanges of a generation are open.
const mqttQoS2WindowClassTk = "qos2win"

// mqttQoS2WindowMaxBytes bounds a body: a protocol constant like the checkpoint's, so a record one
// broker wrote is one every successor can rewrite in its acceptance batch.
const mqttQoS2WindowMaxBytes = mqttQoS1CheckpointMaxBytes

// mqttQoS2WindowVersion is the body's schema version within the store format.
const mqttQoS2WindowVersion = 1

// The phases of an exchange the record knows.
const (
	mqttQoS2WinPublish  = "p" // its PUBLISH was sent or is about to be
	mqttQoS2WinReleased = "r" // its PUBREC arrived: a PUBREL is owed, the PUBLISH never again
	mqttQoS2WinGivenUp  = "a" // the client may hold its PUBLISH, which is never sent again (denied, or too large)
	mqttQoS2WinEnded    = "x" // it is over, by its PUBCOMP or without a PUBREL: only its source is still to be settled
)

// mqttQoS2Window is the persisted body.
type mqttQoS2Window struct {
	V int                   `json:"v"`
	T string                `json:"t"` // the tenure whose writer owns the record
	C bool                  `json:"c"` // closed by the generation's retirement: no writer may write again
	L uint16                `json:"l"` // the last packet identifier the session allocated, at any QoS, when this was written
	E []mqttQoS2WindowEntry `json:"e"`
}

// mqttQoS2WindowEntry is one exchange. Every field has a bounded width, so an entry's worst-case size
// is known when it is admitted and never grows.
type mqttQoS2WindowEntry struct {
	S string `json:"s"`
	P uint16 `json:"p"`
	N string `json:"n"`
	U string `json:"u"` // the source durable
	Q uint64 `json:"q"` // the source stream sequence
	// D is the consumer delivery sequence of the offer it was admitted under. A resume rebuilds the
	// source's acknowledgement subject from it.
	D uint64 `json:"d"`
	// O orders the PUBRELs by the arrival of their PUBRECs ([MQTT-4.6.0-4]; released only).
	O uint64 `json:"o,omitempty"`
}

var errMQTTQoS2WindowMalformed = errors.New("malformed QoS 2 window")

// mqttQoS2WindowSubject is the window of generation gen of the client of idHash. It sits under the
// generation purge filter, so the generation's retirement removes it.
func mqttQoS2WindowSubject(idHash, gen string) string {
	return mqttOutboundRecordSubjectPrefix() + mqttQoS2WindowClassTk + "." + idHash + "." + gen
}

// mqttNewQoS2Window is an open, empty window for tenure.
func mqttNewQoS2Window(tenure string) *mqttQoS2Window {
	return &mqttQoS2Window{V: mqttQoS2WindowVersion, T: tenure, E: []mqttQoS2WindowEntry{}}
}

// mqttEncodeQoS2Window encodes a body with its entries ordered by packet identifier.
func mqttEncodeQoS2Window(w *mqttQoS2Window) ([]byte, error) {
	out := *w
	out.V = mqttQoS2WindowVersion
	out.E = append([]mqttQoS2WindowEntry{}, w.E...)
	sort.Slice(out.E, func(i, j int) bool { return out.E[i].P < out.E[j].P })
	if err := mqttValidateQoS2Window(&out); err != nil {
		return nil, err
	}
	b, err := json.Marshal(&out)
	if err != nil {
		return nil, err
	}
	if len(b) > mqttQoS2WindowMaxBytes {
		return nil, fmt.Errorf("%w: %d bytes exceed the %d-byte bound", errMQTTQoS2WindowMalformed, len(b), mqttQoS2WindowMaxBytes)
	}
	return b, nil
}

// mqttDecodeQoS2Window decodes a stored body. The schema is closed and only the canonical bytes are
// accepted, as for the QoS 1 checkpoint (mqttDecodeQoS1Checkpoint says why): a malformed window is
// refused, never read around.
func mqttDecodeQoS2Window(b []byte) (*mqttQoS2Window, error) {
	if len(b) > mqttQoS2WindowMaxBytes {
		return nil, fmt.Errorf("%w: %d bytes exceed the %d-byte bound", errMQTTQoS2WindowMalformed, len(b), mqttQoS2WindowMaxBytes)
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	var w mqttQoS2Window
	if err := dec.Decode(&w); err != nil {
		return nil, fmt.Errorf("%w: %v", errMQTTQoS2WindowMalformed, err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("%w: trailing data", errMQTTQoS2WindowMalformed)
	}
	if w.E == nil {
		return nil, fmt.Errorf("%w: no entry list", errMQTTQoS2WindowMalformed)
	}
	if err := mqttValidateQoS2Window(&w); err != nil {
		return nil, err
	}
	if canon, err := mqttEncodeQoS2Window(&w); err != nil || !bytes.Equal(canon, b) {
		return nil, fmt.Errorf("%w: not the canonical encoding", errMQTTQoS2WindowMalformed)
	}
	return &w, nil
}

func mqttValidateQoS2Window(w *mqttQoS2Window) error {
	bad := func(f string, a ...any) error {
		return fmt.Errorf("%w: %s", errMQTTQoS2WindowMalformed, fmt.Sprintf(f, a...))
	}
	if w.V != mqttQoS2WindowVersion {
		return bad("version %d", w.V)
	}
	if w.T == _EMPTY_ {
		return bad("no tenure")
	}
	if w.C && len(w.E) != 0 {
		return bad("a closed window names %d exchanges", len(w.E))
	}
	pis := make(map[uint16]struct{}, len(w.E))
	srcs := make(map[mqttDeferredKey]struct{}, len(w.E))
	orders := make(map[uint64]struct{})
	for _, e := range w.E {
		if e.P == 0 || !mqttValidInflightNonce(e.N) || e.U == _EMPTY_ || e.Q == 0 || e.D == 0 {
			return bad("entry %+v lacks an identifier, a nonce or its source", e)
		}
		if _, dup := pis[e.P]; dup {
			return bad("packet identifier %d named twice", e.P)
		}
		pis[e.P] = struct{}{}
		src := mqttDeferredKey{jsDur: e.U, sseq: e.Q}
		if _, dup := srcs[src]; dup {
			return bad("source %s/%d named twice", e.U, e.Q)
		}
		srcs[src] = struct{}{}
		switch e.S {
		case mqttQoS2WinPublish, mqttQoS2WinGivenUp, mqttQoS2WinEnded:
			if e.O != 0 {
				return bad("entry %d of phase %q carries a release order", e.P, e.S)
			}
		case mqttQoS2WinReleased:
			if e.O == 0 {
				return bad("released entry %d has no order", e.P)
			}
			if _, dup := orders[e.O]; dup {
				return bad("release order %d named twice", e.O)
			}
			orders[e.O] = struct{}{}
		default:
			return bad("entry %d has phase %q", e.P, e.S)
		}
	}
	return nil
}

// mqttQoS2WindowEntryWorstCase is the most bytes one entry of a source durable of length durLen can
// take in an encoded body, separator included. Admission reserves it, so an entry's later phases
// always fit.
func mqttQoS2WindowEntryWorstCase(durLen int) int {
	maxPI := len(strconv.FormatUint(uint64(^uint16(0)), 10))
	maxSeq := len(strconv.FormatUint(^uint64(0), 10))
	return len(`{"s":"r","p":,"n":"","u":"","q":,"d":,"o":},`) + maxPI + mqttInflightNonceLen + durLen + 3*maxSeq
}

// mqttQoS2WindowFrameBytes is the body's fixed part beside its entries for a tenure of tenureLen
// characters.
func mqttQoS2WindowFrameBytes(tenureLen int) int {
	return len(`{"v":,"t":"","c":false,"l":65535,"e":[]}`) + len(strconv.Itoa(mqttQoS2WindowVersion)) + tenureLen
}
