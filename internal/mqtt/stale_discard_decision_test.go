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

//go:build mqtt_fulltests

package mqtt

import (
	"encoding/base64"
	"testing"
)

// TestADiscardDecidedBeforeTheSendDropsNothing: a shared delivery stands unsent when its re-offer finds
// the message expired, and its PUBLISH goes out before the discard acts. The client may hold it, so the
// delivery stays: its entry and identifier are kept, its source is not acknowledged, and the next offer
// reaches the send rather than being acknowledged in its place ([MQTT-4.4.0-1]).
//
// Mutation: the discard checks only that the entry is the one it sampled -> the entry goes, the late
// acknowledgement's route is left over an unsettled source, and the next offer is acknowledged unsent.
func TestADiscardDecidedBeforeTheSendDropsNothing(t *testing.T) {
	r := newTestSharedAdmitRig(t, "stale-discard-decision")
	pi, ok := r.admit(t, r.dep())
	if !ok {
		t.Fatal("fixture: the shared delivery was not admitted")
	}
	e := r.e
	e.bind()
	e.sess.mu.Lock()
	unsent := e.sess.provenUnsentReleasableLocked(e.sess.pendingPublish[pi])
	e.sess.mu.Unlock()
	if !unsent {
		t.Fatal("fixture: the admitted delivery must stand unsent")
	}
	acks := testObserveSourceAcks(t, r.dur)

	offer := func(deliveries int) {
		t.Helper()
		reply := testInflightAckSubject(r.dur, r.sseq, deliveries)
		// An interval of 0 has elapsed at any re-offer.
		props := base64.StdEncoding.EncodeToString([]byte{5, mqttPropMessageExpiry, 0, 0, 0, 0})
		hdr := []byte("NATS/1.0\r\n" + mqttNatsHeader + ":1\r\n" + mqttNatsHeaderProps + ":" + props + "\r\n\r\n")
		pc := &client{kind: JETSTREAM}
		pc.pa.hdr = len(hdr)
		sub := &subscription{client: e.c, queue: []byte("q"), mqtt: &mqttSub{qos: 1, jsDur: r.dur, shared: true}}
		mqttDeliverMsgCbQoS12(sub, pc, nil, mqttStreamSubjectPrefix+"foo.bar", reply, append(hdr, "expired"...))
	}

	decided := 0
	mqttTestDiscardDecidedHook.Set(func(s *mqttSession, at uint16) {
		if s == e.sess && at == pi {
			decided++
			e.transmit(t, pi, r.dur, r.sseq, true)
		}
	})
	t.Cleanup(func() { mqttTestDiscardDecidedHook.Set(nil) })
	offer(2)
	if decided != 1 {
		t.Fatalf("fixture: the offer decided %d discards, want one", decided)
	}
	if present, transmitted, _, _ := e.entryState(pi); !present || !transmitted {
		t.Errorf("the sent delivery was dropped by the earlier decision: present=%v transmitted=%v", present, transmitted)
	}
	e.sess.mu.Lock()
	retired := e.sess.sourceEndingHeldLocked(r.dur, r.sseq)
	e.sess.mu.Unlock()
	if retired {
		t.Error("the source of a delivery the client has not answered counts as settled")
	}
	// The hook sees an offer that passed every suppression of a settled source, and stops it there.
	reached := false
	restore := setMQTTTestInflightPreSendHook(func(dur, _ string) bool {
		reached = reached || dur == r.dur
		return false
	})
	defer restore()
	offer(3)
	if !reached {
		t.Error("the next offer of the unanswered delivery did not reach the send")
	}
	if positive, _ := acks.counts(); positive != 0 {
		t.Errorf("the source was acknowledged %d time(s) while its delivery is unanswered", positive)
	}
}
