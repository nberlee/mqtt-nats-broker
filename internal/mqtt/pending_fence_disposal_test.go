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

// A fence with no store to advance the authority against is KEPT, never disposed of by default.
func TestPendingFenceDisposalKeepsAFenceWithNoStore(t *testing.T) {
	sess := &mqttSession{}
	rec := &mqttInflightRecord{Dur: testSharedSrcDur, Nonce: "n"}
	if sess.fenceBeforePendingFenceDisposal("$MQTT.inflight.h.g.1", rec, mqttDestroyLicence{}, nil) {
		t.Fatal("a fence with no store to advance against must be kept")
	}
}
