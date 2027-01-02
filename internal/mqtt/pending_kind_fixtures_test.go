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

// Fixture helpers for the pending-entry kinds. Production reaches kind and evidence only through
// the constructors in outbound_pending_kind.go; a fixture that PLANTS a state names it here, so a
// planted Ordinary entry is visibly a claim the fixture makes rather than an accident of a literal.

// testOpenStoreCustody opens the allocation's admission custody, as production does before any
// register store (openAdmissionCustodyLocked). A test that drives the ladder itself
// (testStoreRegister) states that precondition here; without it the landing promotes nothing,
// because an Ordinary entry exists only under custody.
func testOpenStoreCustody(t *testing.T, sess *mqttSession, pi uint16) {
	t.Helper()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	p := sess.pendingPublish[pi]
	if p == nil || !sess.openAdmissionCustodyLocked(sess.gen, pi, p.regNonce) {
		t.Fatalf("fixture: the allocation at %d could not open its admission custody", pi)
	}
}
