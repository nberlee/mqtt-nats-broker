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

// A successful PUBREC confirms the source on the entry's own offer, and only an entry with none
// (recovered from its register) falls back to the register's recorded reply, which must name
// exactly that source: a recorded reply for another sequence or consumer acknowledges nothing.
func TestPubRecConfirmsOnlyARecordedReplyNamingItsSource(t *testing.T) {
	const dur = "$MQTT_msgs_x"
	const own = "$JS.ACK.$MQTT_msgs.$MQTT_msgs_x.1.41.41.0.0"
	recovered := func(reply string) *mqttPending {
		return &mqttPending{kind: mqttPendingOrdinary, jsDur: dur, sseq: 41, sourceAckReply: reply}
	}
	for _, tc := range []struct {
		name    string
		offered string
		removed *mqttPending
		want    string
	}{
		{"the entry's own offer", "offer", recovered(own), "offer"},
		{"a recovered entry's recorded reply", "", recovered(own), own},
		{"a recorded reply for another sequence", "", recovered("$JS.ACK.$MQTT_msgs.$MQTT_msgs_x.1.42.42.0.0"), ""},
		{"a recorded reply for another consumer", "", recovered("$JS.ACK.$MQTT_msgs.$MQTT_msgs_y.1.41.41.0.0"), ""},
		{"no recorded reply", "", recovered(""), ""},
		{"no entry", "", nil, ""},
	} {
		if got := pubRecSourceReply(tc.offered, tc.removed); got != tc.want {
			t.Errorf("%s: pubRecSourceReply = %q, want %q", tc.name, got, tc.want)
		}
	}
}
