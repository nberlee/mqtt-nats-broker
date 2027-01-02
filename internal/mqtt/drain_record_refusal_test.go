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
	"reflect"
	"strings"
	"testing"
)

// TestSessionRecordRefusesADrainNoBrokerWrites: a drain is staged from a plain consumer and claims no
// delivery, so a stored drain that is null, names no consumer or a shared group's, or names a started
// delivery is a shape the format does not define. It is refused at the one decode boundary every
// reader shares, and a refused record leaves nothing behind for a reader to act on.
func TestSessionRecordRefusesADrainNoBrokerWrites(t *testing.T) {
	t.Parallel()
	const plain = `"cons":{"durable_name":"d"},"subject":"s","qos":1`
	for _, tc := range []struct {
		name, drain, why string
	}{
		{"null", `null`, "is null"},
		{"no consumer", `{"subject":"s","qos":1}`, "names no consumer"},
		{"null consumer", `{"cons":null,"subject":"s","qos":1}`, "names no consumer"},
		{"deliver group", `{"cons":{"durable_name":"d","deliver_group":"q"},"subject":"s","qos":1}`,
			"names a shared group's consumer"},
		{"shared durable", `{"cons":{"durable_name":"` + mqttSharedConsumerDurablePrefix + `x"},"subject":"s","qos":1}`,
			"names a shared group's consumer"},
		{"started delivery", `{` + plain + `,"started":[{"seq":7,"pi":3}]}`, "names a started delivery"},
		{"started fast delivery", `{` + plain + `,"started":[{"seq":7,"pi":3,"owner":"aaaaaaaaaaaaaaaaaaaaaa","fast":true}]}`,
			"names a started delivery"},
		{"started empty", `{` + plain + `,"started":[]}`, "names a started delivery"},
		{"started null", `{` + plain + `,"started":null}`, "names a started delivery"},
		{"started in another letter case", `{` + plain + `,"STARTED":[{"seq":7}]}`, "names a started delivery"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ps := mqttPersistedSession{ID: "seeded"}
			err := json.Unmarshal([]byte(`{"id":"c","drains":{"sid":`+tc.drain+`}}`), &ps)
			if err == nil {
				t.Fatalf("the record decoded: %+v", ps)
			}
			for _, want := range []string{`"c"`, `"sid"`, tc.why} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("the refusal does not say %s: %v", want, err)
				}
			}
			if !reflect.DeepEqual(ps, mqttPersistedSession{}) {
				t.Fatalf("the refused record left content behind: %+v", ps)
			}
		})
	}

	// The same drain without the fault decodes, and the teardown marker's own "started" is its time.
	var ps mqttPersistedSession
	if err := json.Unmarshal([]byte(`{"id":"c","drains":{"sid":{`+plain+`}},`+
		`"teardown":{"origin":"o","nonce":"n","started":3}}`), &ps); err != nil {
		t.Fatalf("a record with a supported drain was refused: %v", err)
	}
	if d := ps.Drains["sid"]; d == nil || d.Cons == nil || d.Cons.Durable != "d" {
		t.Fatalf("the supported drain did not decode: %+v", ps.Drains)
	}
	if ps.Teardown == nil || ps.Teardown.StartedAt != 3 {
		t.Fatalf("the teardown marker did not decode: %+v", ps.Teardown)
	}
}
