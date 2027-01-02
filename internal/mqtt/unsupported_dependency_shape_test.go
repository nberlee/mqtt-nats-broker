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

// TestExchangeWithAHoldsIndexIsRefused: an exchange names no resource it holds. What a delivery needs is
// kept by its own record, so an index of holds is a member this format does not define.
func TestExchangeWithAHoldsIndexIsRefused(t *testing.T) {
	t.Parallel()
	x := &mqttOutboundExchange{
		ID: "c", Epoch: "e", Gen: mqttNewSessGen(), Nonce: mqttNewInflightNonce(), PI: 7, QoS: 1,
		Phase: mqttExchangePublish, AdmitTxn: mqttNewInflightNonce(), Tenure: mqttNewInflightNonce(),
	}
	clean, err := json.Marshal(x)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mqttDecodeOutboundExchange(clean, x.ID, x.Epoch, x.Gen, x.Nonce); err != nil {
		t.Fatalf("fixture: the exchange without the index was refused: %v", err)
	}
	for _, holds := range []string{`[{"inc":"inc-1","role":"source-replay"}]`, `[]`, `null`} {
		body := strings.TrimSuffix(string(clean), "}") + `,"holds":` + holds + `}`
		_, err := mqttDecodeOutboundExchange([]byte(body), x.ID, x.Epoch, x.Gen, x.Nonce)
		if err == nil || !strings.Contains(err.Error(), "holds") {
			t.Errorf("an exchange with the holds index %s was not refused for it: %v", holds, err)
		}
	}
}

// TestSourceConsumerNamesNoDependent: the one dependency an admission writes is a retained exchange's on
// its payload, so a source consumer that names a dependent is refused whatever the role, and the same
// edge stands on a payload.
func TestSourceConsumerNamesNoDependent(t *testing.T) {
	t.Parallel()
	decode := func(kind mqttResourceKind, deps []mqttResourceEdge) error {
		r := &mqttOutboundResource{
			ID: "c", Epoch: "e", Gen: "g", Inc: "inc-1", Kind: kind, Name: "n",
			State: mqttResourceLive, Prov: mqttProvisioningSealed, Deps: deps,
		}
		if mqttResourceLogicalUseKind(kind) {
			r.ProvTenure = "prov-t0"
		}
		body, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		_, derr := mqttDecodeOutboundResource(body, r.ID, r.Epoch, r.Gen, r.Inc)
		return derr
	}
	edge := []mqttResourceEdge{{Nonce: mqttNewInflightNonce(), Role: mqttRoleRetainedMaterial}}
	if err := decode(mqttResourceSourceConsumer, []mqttResourceEdge{}); err != nil {
		t.Fatalf("fixture: a source consumer without dependents was refused: %v", err)
	}
	if err := decode(mqttResourceRetainedPayload, edge); err != nil {
		t.Fatalf("a retained payload with its dependent was refused: %v", err)
	}
	err := decode(mqttResourceSourceConsumer, edge)
	if err == nil || !strings.Contains(err.Error(), "dependent obligation") {
		t.Fatalf("a source consumer with a dependent was not refused for it: %v", err)
	}
}
