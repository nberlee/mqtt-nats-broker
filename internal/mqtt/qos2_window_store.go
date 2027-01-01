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

// The QoS 2 window's record in the store: created and re-tenured only by an acceptance, advanced only
// by the current tenure's writer at its expected sequence, closed by the generation's retirement
// before the purge bound is sampled. The same rules as the QoS 1 checkpoint's (qos1_checkpoint.go).

package mqtt

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"
)

// errMQTTQoS2WindowAbsent: a generation that is serving has no window. Its acceptance created one, so
// this is a store that lost a record, and a resume that went on would hand out identifiers the client
// may hold.
var errMQTTQoS2WindowAbsent = errors.New("the generation's QoS 2 window is absent")

// mqttQoS2WindowRead is a window as read, with the sequence it stood at.
type mqttQoS2WindowRead struct {
	Body *mqttQoS2Window
	Seq  uint64
}

// loadQoS2Window reads generation gen's window.
func (jsa *mqttJSA) loadQoS2Window(idHash, gen string) (*mqttQoS2WindowRead, error) {
	sm, err := jsa.loadLastMsgFor(mqttSessStreamName, mqttQoS2WindowSubject(idHash, gen))
	if err != nil {
		if !isErrorOtherThan(err, JSNoMessageFoundErr) {
			return nil, errMQTTQoS2WindowAbsent
		}
		return nil, err
	}
	body, derr := mqttDecodeQoS2Window(sm.Data)
	if derr != nil {
		return nil, derr
	}
	return &mqttQoS2WindowRead{Body: body, Seq: sm.Sequence}, nil
}

// mqttAcceptWindowMember composes an acceptance's window member: empty and create-only when the
// acceptance installs a generation; on a resume the read record VERBATIM under the new tenure at the
// sequence read, so every write of the predecessor ordered after it fails.
func mqttAcceptWindowMember(r mqttAcceptRequest, prev, next *mqttOutboundAuthority) (*mqttTransitionMember, error) {
	subj := mqttQoS2WindowSubject(getHash(r.ID), next.Gen)
	out, expect := mqttNewQoS2Window(next.Tenure), uint64(0)
	if prev != nil && prev.Gen == next.Gen {
		if r.Window == nil || r.Window.Body == nil || r.Window.Seq == 0 {
			return nil, fmt.Errorf("resuming %q: %w", r.ID, errMQTTQoS2WindowAbsent)
		}
		if r.Window.Body.C {
			return nil, fmt.Errorf("resuming %q: the QoS 2 window of %q is closed", r.ID, next.Gen)
		}
		out.E, out.L, expect = append(out.E, r.Window.Body.E...), r.Window.Body.L, r.Window.Seq
	}
	b, err := mqttEncodeQoS2Window(out)
	if err != nil {
		return nil, err
	}
	return &mqttTransitionMember{subj: subj, expect: expect, body: b}, nil
}

// mqttCheckAcceptWindow refuses an acceptance without exactly its generation's window: empty and
// create-only when it installs the generation, under the new tenure at the sequence read otherwise.
func mqttCheckAcceptWindow(t *mqttAuthorityTransition) error {
	a, next, w := t.Attempt, t.Auth, t.Window
	if w == nil || next == nil {
		return fmt.Errorf("a %s transition of %q writes no QoS 2 window", a.Kind, a.ID)
	}
	if want := mqttQoS2WindowSubject(getHash(a.ID), next.Gen); w.subj != want {
		return fmt.Errorf("a %s transition of %q writes its QoS 2 window at %q, not %q", a.Kind, a.ID, w.subj, want)
	}
	body, err := mqttDecodeQoS2Window(w.body)
	if err != nil {
		return fmt.Errorf("a %s transition of %q: %w", a.Kind, a.ID, err)
	}
	if body.T != next.Tenure || body.C {
		return fmt.Errorf("a %s transition of %q writes a QoS 2 window of tenure %q (closed %v) while installing tenure %q",
			a.Kind, a.ID, body.T, body.C, next.Tenure)
	}
	installs := t.Prev == nil || next.Gen != t.Prev.Gen
	switch {
	case installs && (w.expect != 0 || len(body.E) != 0 || body.L != 0):
		return fmt.Errorf("a %s transition of %q installs generation %q but does not create its QoS 2 window empty", a.Kind, a.ID, next.Gen)
	case !installs && w.expect == 0:
		return fmt.Errorf("a resume of %q rewrites its QoS 2 window without the sequence it read", a.ID)
	}
	return nil
}

// mqttTestQoS2WindowStoreHook sees every window write before it is sent; a non-nil error fails it
// unsent. Nil in production.
var mqttTestQoS2WindowStoreHook = new(mqttKnob[func(subject string, body []byte) error])

// storeQoS2WindowCAS writes a window body expecting expectSeq as the subject's last sequence and
// returns the sequence it landed at. Never at expectSeq 0: only an acceptance creates a window.
func (jsa *mqttJSA) storeQoS2WindowCAS(subject string, expectSeq uint64, body []byte) (uint64, error) {
	if expectSeq == 0 {
		return 0, fmt.Errorf("a QoS 2 window is created only by an acceptance")
	}
	if h := mqttTestQoS2WindowStoreHook.Get(); h != nil {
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

// closeQoS2Window closes generation gen's window for its retirement, before the retirement samples its
// purge bound: a writer paused across the close then fails its expected sequence and reads it closed.
// Its entries end with the generation.
func (jsa *mqttJSA) closeQoS2Window(idHash, gen string) error {
	subj := mqttQoS2WindowSubject(idHash, gen)
	for attempt := 0; attempt < mqttQoS1CheckpointCloseAttempts; attempt++ {
		w, err := jsa.loadQoS2Window(idHash, gen)
		switch {
		case errors.Is(err, errMQTTQoS2WindowAbsent):
			return nil
		case err != nil:
			return fmt.Errorf("closing the QoS 2 window of %q: %w", gen, err)
		case w.Body.C:
			return nil
		}
		closed := mqttNewQoS2Window(w.Body.T)
		closed.C = true
		b, err := mqttEncodeQoS2Window(closed)
		if err != nil {
			return err
		}
		// Whatever the write reports, the next read decides.
		if _, err = jsa.storeQoS2WindowCAS(subj, w.Seq, b); err == nil {
			return nil
		}
	}
	return fmt.Errorf("closing the QoS 2 window of %q: it kept moving", gen)
}
