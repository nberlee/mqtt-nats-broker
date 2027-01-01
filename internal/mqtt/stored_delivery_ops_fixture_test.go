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

import "testing"

// The stored delivery fixture's operations, addressed by a testOutboundEnv.

// testRetainedMaterialize is testMaterializeCopy for the env's client.
func testRetainedMaterialize(t *testing.T, e *testOutboundEnv, auth *mqttOutboundAuthority, payload, inc string,
	data []byte, qos byte) (*mqttRetainedManifest, uint64) {
	t.Helper()
	return testMaterializeCopy(t, e.asm, e.id, e.epoch, auth, payload, inc, data, qos)
}

// testRetainedAdmit admits one delivery of a sealed copy and returns its register.
func testRetainedAdmit(t *testing.T, e *testOutboundEnv, auth *mqttOutboundAuthority, pi uint16,
	m *mqttRetainedManifest, mSeq uint64) *mqttInflightRecord {
	t.Helper()
	reg := testRetainedRegister(pi, m)
	if _, err := e.asm.jsa.opAdmitRetained(&mqttAdmitRetainedRequest{
		ID: e.id, Epoch: e.epoch, Txn: "adm-" + m.Payload, Op: "op-adm-" + m.Payload,
		Gen: auth.Gen, Tenure: auth.Tenure, Register: reg, Manifest: m, ManifestSeq: mSeq,
	}); err != nil {
		t.Fatalf("admitting against payload %q was refused: %v", m.Payload, err)
	}
	return reg
}

// testRetainedRegister is a retained register at its publish for one allocation.
func testRetainedRegister(pi uint16, m *mqttRetainedManifest) *mqttInflightRecord {
	return freshRegisterLineage(&mqttInflightRecord{
		State: mqttInflightPublish, PI: pi, QoS: m.QoS, Nonce: mqttNewInflightNonce(),
		Payload: m.Payload, Digest: m.Digest,
	})
}
