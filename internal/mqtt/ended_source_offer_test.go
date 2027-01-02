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

// TestASourceWhoseEndingIsHeldIsNotDeliveredAgain: once a delivery ended, no identifier map remembers
// its source, so a re-offer of it is recognized only by what holds the ending: the terminal cleanup of
// its register, or the route kept for the client's late acknowledgement. Each alone keeps the message
// from going out again under a fresh identifier.
//
// Mutations: either half of sourceEndingHeldLocked dropped -> its row fails.
func TestASourceWhoseEndingIsHeldIsNotDeliveredAgain(t *testing.T) {
	const pi, sseq = 7, 41
	for _, tc := range []struct {
		name      string
		hold      func(sess *mqttSession, dur string, name mqttInflightName)
		wantOffer bool
	}{
		{name: "terminal cleanup", hold: func(sess *mqttSession, dur string, name mqttInflightName) {
			sess.terminalSources = map[mqttTerminalSourceKey]*mqttTerminalSource{
				{dur: dur, sseq: sseq}: {epoch: sess.asm.sessStreamEpoch, ref: mqttInflightSlotRef{name: name}},
			}
		}},
		{name: "late acknowledgement's route", hold: func(sess *mqttSession, dur string, name mqttInflightName) {
			b := &mqttAllocationAckBinding{role: mqttAckRoleAckRoute, sess: sess, epoch: sess.asm.sessStreamEpoch,
				name: name, dur: dur, seq: sseq, qos: 1}
			sess.abandonedAcks = map[mqttAbandonedAckIndex]*mqttAllocationAckBinding{b.index(): b}
		}},
		{name: "nothing held", hold: func(*mqttSession, string, mqttInflightName) {}, wantOffer: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewInflightEnv(t, "ended-source-offer")
			e.bind()
			sess := e.sess
			dur := e.sharedDur(t)
			sess.mu.Lock()
			tc.hold(sess, dur, mqttInflightName{idHash: sess.idHash, gen: sess.gen, pi: pi,
				subject: mqttInflightSubject(sess.idHash, sess.gen, pi)})
			held := sess.sourceEndingHeldLocked(dur, sseq)
			sess.mu.Unlock()
			if held == tc.wantOffer {
				t.Errorf("the source's ending is held=%v, want %v", held, !tc.wantOffer)
			}

			// The hook sees an offer that passed every suppression of an ended source, and stops it there.
			reached := false
			restore := setMQTTTestInflightPreSendHook(func(d, _ string) bool {
				reached = reached || d == dur
				return false
			})
			defer restore()
			hdr := []byte("NATS/1.0\r\n" + mqttNatsHeader + ":1\r\n\r\n")
			pc := &client{kind: JETSTREAM}
			pc.pa.hdr = len(hdr)
			sub := &subscription{client: e.c, queue: []byte("q"), mqtt: &mqttSub{qos: 1, jsDur: dur, shared: true}}
			mqttDeliverMsgCbQoS12(sub, pc, nil, mqttStreamSubjectPrefix+"foo.bar", testInflightAckSubject(dur, sseq, 2), append(hdr, "again"...))
			if reached != tc.wantOffer {
				t.Errorf("the re-offer reached the send=%v, want %v", reached, tc.wantOffer)
			}
		})
	}
}
