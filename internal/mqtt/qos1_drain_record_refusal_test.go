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
	"encoding/json"
	"strings"
	"testing"
)

// TestSessionRecordRefusesAFastDrainClaim (plan C): a drain record never names a QoS 1 fast-path
// delivery, so a stored record whose drain names one (written by a prototype of this format) is a
// shape the format does not define, refused at the one decode boundary every reader shares.
func TestSessionRecordRefusesAFastDrainClaim(t *testing.T) {
	rec := `{"id":"c","drains":{"sid":{"cons":{"durable_name":"d"},"subject":"s","qos":1,` +
		`"started":[{"seq":7,"pi":3,"owner":"aaaaaaaaaaaaaaaaaaaaaa","fast":true}]}}}`
	var ps mqttPersistedSession
	err := json.Unmarshal([]byte(rec), &ps)
	if err == nil || !strings.Contains(err.Error(), "fast-path delivery") {
		t.Fatalf("a record naming a fast drain claim decoded: %v (%+v)", err, ps)
	}
	if ps.ID != "" || ps.Drains != nil {
		t.Fatalf("the refused record left content behind: %+v", ps)
	}
	ok := strings.Replace(rec, `,"fast":true`, ``, 1)
	if err := json.Unmarshal([]byte(ok), &ps); err != nil {
		t.Fatalf("the same record without the fast claim was refused: %v", err)
	}
}
