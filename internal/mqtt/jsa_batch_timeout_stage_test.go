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
	"strings"
	"sync"
	"testing"
	"time"
)

// testStageBatchTimeout sends a one-message atomic batch on a fresh session-stream subject
// through a view capped at a short deadline, and returns the timeout it ends in.
func testStageBatchTimeout(t *testing.T, e *testInflightEnv, subj string) error {
	t.Helper()
	msg, hdr := mqttFrameBatchWrite(0, []byte("{}"), mqttNewInflightNonce(), 1, true)
	view := e.asm.jsa.withDeadline(time.Now().Add(400 * time.Millisecond))
	_, err := view.newAtomicBatchRequest(mqttJSAMsgStore, []mqttBatchMsg{{subj: subj, hdr: hdr, msg: msg}})
	if err == nil {
		t.Fatal("fixture: the batch was answered, so its wait was not held")
	}
	if !strings.Contains(err.Error(), "timeout after") {
		t.Fatalf("fixture: the batch failed with %v, not a timeout", err)
	}
	return err
}

// An atomic batch that times out says which stage its commit had reached when the wait ended:
// still in this broker's send loop, or handed to the NATS connection. The two read alike
// otherwise, and a CI red that waited five seconds could not tell a sender backlog from a wait
// after the handoff.
//
// Mutations: the trace starting when the commit is queued, not when the loop publishes it (the
// parked case reads as handed over); the trace never starting, or never marking the handoff
// (the held-reply case reads as still queued, or as a publication that never returned); the
// stage read at the moment the timeout is reported, not at the wait's expiry.
func TestAnAtomicBatchTimeoutLocatesItsCommitsWait(t *testing.T) {
	t.Run("a stage recorded after the expiry is not the wait's", func(t *testing.T) {
		queued := time.Now()
		expired := queued.Add(5 * time.Second)
		tr := &mqttJSSendTrace{queued: queued}
		tr.started, tr.handed = expired.Add(time.Millisecond), expired.Add(2*time.Millisecond)
		if got := tr.describe(expired); !strings.Contains(got, "had not begun publishing the commit 5s after") {
			t.Fatalf("a commit published only after its wait expired was reported as %q", got)
		}
		tr.started = expired.Add(-time.Millisecond)
		if got := tr.describe(expired); !strings.Contains(got, "recorded no result 1ms later") {
			t.Fatalf("a publication that returned only after the wait expired was reported as %q", got)
		}
	})
	t.Run("parked in the send loop", func(t *testing.T) {
		e := testNewInflightEnv(t, "stage-parked")
		subj := mqttSessStreamSubjectPrefix + "stage-parked"
		release := make(chan struct{})
		var once sync.Once
		free := func() { once.Do(func() { close(release) }) }
		park := func(_ *Server, subject string) {
			if strings.HasSuffix(subject, subj) {
				<-release
			}
		}
		prev := mqttTestJSSendPublishHookV.Swap(&park)
		t.Cleanup(func() { mqttTestJSSendPublishHookV.Store(prev) })
		t.Cleanup(free) // runs first: the send loop is free before the hook goes
		err := testStageBatchTimeout(t, e, subj)
		free()
		if !strings.Contains(err.Error(), "had not begun publishing the commit") {
			t.Fatalf("a commit the send loop never published was not reported as queued: %v", err)
		}
	})
	t.Run("handed to the NATS connection", func(t *testing.T) {
		e := testNewInflightEnv(t, "stage-handed")
		subj := mqttSessStreamSubjectPrefix + "stage-handed"
		hold := newMQTTJSAReplyHold(func(string) bool { return true })
		e.asm.jsa.testHoldReply.Store(hold)
		t.Cleanup(func() {
			e.asm.jsa.testHoldReply.CompareAndSwap(hold, nil)
			hold.release(&e.asm.jsa, nil)
		})
		err := testStageBatchTimeout(t, e, subj)
		if !strings.Contains(err.Error(), "recorded the commit handed to the NATS connection") {
			t.Fatalf("a commit whose reply was held after the handoff was not reported as handed over: %v", err)
		}
	})
}
