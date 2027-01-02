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

import "testing"

// TestADrainAcknowledgesOnlyAnOfferNothingHolds: a fresh offer on a drained consumer is acknowledged
// away only once the drain is committed and nothing may still owe its source. While the drain is staged
// its save can still roll back, and under an unreadable register the missing exchange is unknown, not
// absent: an acknowledgement would take the message off the stream in either case. Neither is sent.
//
// Mutations: the staged test dropped -> the first row acknowledges. The restriction test dropped -> the
// second row acknowledges.
func TestADrainAcknowledgesOnlyAnOfferNothingHolds(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		staged     bool
		restricted bool
		wantAcked  bool
	}{
		{"staged", true, false, false},
		{"committed, a register of the session unreadable", false, true, false},
		{"committed, nothing held", false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := testNewInflightEnv(t, "drain-offer")
			e.bind()
			sess := e.sess
			dur := sess.idHash + "_drained"
			const sseq = 41
			sess.mu.Lock()
			sess.drainByDur = map[string]*mqttDrain{dur: {cc: &ConsumerConfig{Durable: dur}, staged: tc.staged}}
			if tc.restricted {
				sess.pendingPublish = map[uint16]*mqttPending{9: mqttRecoveryOpaquePending(700)}
			}
			got := sess.sourceRestrictedLocked(dur, sseq)
			sess.mu.Unlock()
			if got != tc.restricted {
				t.Fatalf("fixture: the source is restricted=%v, want %v", got, tc.restricted)
			}

			hdr := []byte("NATS/1.0\r\n" + mqttNatsHeader + ":1\r\n\r\n")
			pc := &client{kind: JETSTREAM}
			pc.pa.hdr = len(hdr)
			sub := &subscription{client: e.c, mqtt: &mqttSub{qos: 1, jsDur: dur}}
			mqttDeliverMsgCbQoS12(sub, pc, nil, mqttStreamSubjectPrefix+"foo", testInflightAckSubject(dur, sseq, 1), append(hdr, "fresh"...))

			// The submission is what records a source as acknowledged.
			sess.mu.Lock()
			acked := sess.ackedSources.has(dur, sseq)
			_, mapped := sess.cpending[dur][sseq]
			sess.mu.Unlock()
			if acked != tc.wantAcked {
				t.Errorf("the offer was acknowledged=%v, want %v", acked, tc.wantAcked)
			}
			if mapped {
				t.Error("an offer on a drained consumer was given an identifier")
			}
		})
	}
}
