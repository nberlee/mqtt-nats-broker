//go:build mqtt_fulltests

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
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// Shutdown stops the request path only after an atomic batch request it admitted has finished:
// a background writer's batch whose COMMIT is still unsent when shutdown begins is joined, gets
// its PubAck, and is counted out before quitCh closes; a batch asked for after admission closed
// is refused with nothing queued.
func TestShutdownJoinsAnAtomicBatchStillInFlight(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	shut := false
	defer func() {
		if !shut {
			testMQTTShutdownServer(s)
		}
	}()
	s.mqtt.sessmgr.mu.RLock()
	as := s.mqtt.sessmgr.sessions[globalAccountName]
	s.mqtt.sessmgr.mu.RUnlock()
	if as == nil {
		t.Fatal("fixture: no account session manager")
	}
	jsa := &as.jsa
	subject := mqttSessStreamSubjectPrefix + "batch-join-witness"

	// (a) This batch's COMMIT is held before it is queued, and stays held until released; every
	// other request keeps flowing.
	held := make(chan struct{})
	release := make(chan struct{})
	var heldOnce atomic.Bool
	holdCommit := func(subj string) {
		if subj == subject && heldOnce.CompareAndSwap(false, true) {
			close(held)
			<-release
		}
	}
	prevHold := mqttTestAtomicBatchBeforeCommitV.Swap(&holdCommit)
	defer mqttTestAtomicBatchBeforeCommitV.Store(prevHold)

	// (c) Shutdown reaches the join with the request still counted in.
	joined := make(chan int, 4)
	restoreJoin := setMQTTTestShutdownBatchJoinHook(func(b *mqttBatchJoin, inflight int) {
		if b == &jsa.batches {
			joined <- inflight
		}
	})
	defer restoreJoin()
	// (f) What stands when quitCh is about to close.
	quitSeen := make(chan int, 1)
	var result atomic.Pointer[error]
	restoreQuit := setMQTTTestShutdownBeforeQuitHook(func(*Server) {
		quitSeen <- jsa.batches.inFlight()
	})
	defer restoreQuit()

	// (b) The request comes from a goroutine the server owns, as a background writer's does.
	done := make(chan struct{})
	if !s.startGoRoutine(func() {
		defer s.grWG.Done()
		defer close(done)
		jsa.mu.Lock()
		batchID := jsa.nuid.Next()
		jsa.mu.Unlock()
		m, h := mqttFrameBatchWrite(0, []byte("{}"), batchID, 1, true)
		bi, err := jsa.newAtomicBatchRequest(mqttJSAMsgStore, []mqttBatchMsg{{subj: subject, hdr: h, msg: m}})
		if err == nil {
			err = bi.(*JSPubAckResponse).ToError()
		}
		if err == nil {
			err = errBatchJoinWitnessAcked
		}
		result.Store(&err)
	}) {
		t.Fatal("fixture: the server refused the goroutine")
	}
	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("the batch's COMMIT never reached the send drainer")
	}

	shutDone := s.BeginShutdown()
	shut = true
	select {
	case n := <-joined:
		if n != 1 {
			t.Fatalf("shutdown closed admission with %d batch requests running, want 1", n)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("shutdown never joined the atomic batch requests")
	}
	select {
	case n := <-quitSeen:
		t.Fatalf("quitCh was about to close while the batch's COMMIT was still held (%d running)", n)
	case <-time.After(200 * time.Millisecond):
	}
	// (d) Admission is closed: a later batch is refused before anything is queued.
	if _, err := jsa.newAtomicBatchRequest(mqttJSAMsgStore, []mqttBatchMsg{{subj: subject, hdr: 0, msg: []byte("x")}}); !errors.Is(err, errMQTTRequestNotSent) {
		t.Fatalf("a batch after admission closed returned %v, want errMQTTRequestNotSent", err)
	}
	// (e) Release the COMMIT.
	close(release)
	select {
	case n := <-quitSeen:
		if n != 0 {
			t.Fatalf("at quitCh close %d batch requests were still running, want 0", n)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("shutdown never reached quitCh after the batch finished")
	}
	<-done
	if err := *result.Load(); err != errBatchJoinWitnessAcked {
		t.Fatalf("the joined batch request returned %v, want its PubAck", err)
	}
	select {
	case <-shutDone:
	case <-time.After(10 * time.Second):
		t.Fatal("shutdown did not finish")
	}
	testEmbedded.release(s)
}

var errBatchJoinWitnessAcked = errors.New("no error")

// inFlight reports the admitted requests still running.
func (b *mqttBatchJoin) inFlight() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.inflight
}
