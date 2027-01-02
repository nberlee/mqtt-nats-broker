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

// A register-restored entry's hint eligibility is the INSTALL's fact: the constructor never sets it
// (it also builds placeholders and reservations), and the install arms only an acting PUBLISH entry
// whose recorded reply binds its source.
func TestReplayHintEligibilityIsSetOnlyByTheInstall(t *testing.T) {
	dur := testSharedSrcDur
	reply := "$JS.ACK." + mqttStreamName + "." + dur + ".1.7.3.1.0"
	rec := func(st mqttInflightState) *mqttInflightRecord {
		return &mqttInflightRecord{PI: 5, Dur: dur, Seq: 7, QoS: 1, Nonce: "n", Lin: "l",
			SourceAckReply: reply, State: st}
	}
	decided := mqttRecoveredSend{decided: true, transmitted: true}
	acting := mqttRecoveredPending("h", "g", 5, mqttRecoveredInflightReg{rec: rec(mqttInflightPublish), seq: 9, send: decided})
	placeholder := mqttRecoveredPending("h", "g", 5, mqttRecoveredInflightReg{rec: rec(mqttInflightPubRelReady), seq: 9})
	opaque := mqttRecoveredPending("h", "g", 5, mqttRecoveredInflightReg{rec: rec(mqttInflightPublish), seq: 9})
	for name, e := range map[string]*mqttPending{"acting": acting, "placeholder": placeholder, "opaque": opaque} {
		if e == nil {
			t.Fatalf("fixture: the constructor refused the %s record", name)
		}
		if e.replayHint.eligible {
			t.Fatalf("the constructor made the %s entry eligible", name)
		}
	}
	if acting.kind != mqttPendingOrdinary || placeholder.kind == mqttPendingOrdinary || opaque.kind == mqttPendingOrdinary {
		t.Fatalf("fixture: kinds acting=%v placeholder=%v opaque=%v", acting.kind, placeholder.kind, opaque.kind)
	}
	sess := &mqttSession{pendingPublish: map[uint16]*mqttPending{}}
	for name, e := range map[string]*mqttPending{"placeholder": placeholder, "opaque": opaque} {
		sess.armRegisterHintLocked(5, e, rec(mqttInflightPublish))
		if e.replayHint.eligible || len(sess.replayHintPIs) != 0 {
			t.Fatalf("the install armed the %s entry", name)
		}
	}
	bad := rec(mqttInflightPublish)
	bad.SourceAckReply = "$JS.ACK." + mqttStreamName + ".other.1.7.3.1.0"
	sess.armRegisterHintLocked(5, acting, bad)
	if acting.replayHint.eligible {
		t.Fatal("the install armed an entry whose recorded reply names another source")
	}
	sess.armRegisterHintLocked(5, acting, rec(mqttInflightPublish))
	if !acting.replayHint.eligible || !testReplayIndexed(sess, 5) {
		t.Fatal("the install did not arm and index the acting entry")
	}
}

func testReplayIndexed(sess *mqttSession, pi uint16) bool {
	_, ok := sess.replayHintPIs[pi]
	return ok
}
