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

// dischargeParkedWillsAtShutdown discharges the Will of every disconnect action still parked on
// a resident session once a graceful shutdown has joined the parties that take such actions.
//
// A parked action holds the only copy of its closing connection's Will, and it lives on the
// resident alone (issue #238). Every route that removes a resident takes it, and a resume takes
// it at the bind; what none of them covers is a resident nobody removes before the process
// exits. It runs after Phase 3: clients and connection setup are joined, Will dispatch is
// closed, and the admitted Will workers (expiry fires, evictions, resolution) have finished,
// each having discharged what it took or put it back. JetStream is still up, so an immediate
// Will is published and a delayed one is enqueued in the durable outbox for the claim loop or a
// peer.
//
// Only the Will is taken, under the session lock, which orders it against every other take:
// the action's lifetime obligation (an expiry or a discard the record may not yet carry) stays
// parked, as it did before, for a resolver this process no longer runs. A crash still loses a
// parked action (docs/CONFORMANCE.md).
func (s *Server) dischargeParkedWillsAtShutdown() {
	s.mqtt.sessmgr.mu.RLock()
	managers := make([]*mqttAccountSessionManager, 0, len(s.mqtt.sessmgr.sessions))
	for _, as := range s.mqtt.sessmgr.sessions {
		managers = append(managers, as)
	}
	s.mqtt.sessmgr.mu.RUnlock()
	for _, as := range managers {
		as.dischargeParkedWillsAtShutdown(s)
	}
}

func (as *mqttAccountSessionManager) dischargeParkedWillsAtShutdown(s *Server) {
	as.mu.RLock()
	residents := make([]*mqttSession, 0, len(as.sessions))
	for _, sess := range as.sessions {
		residents = append(residents, sess)
	}
	as.mu.RUnlock()
	for _, sess := range residents {
		sess.mu.Lock()
		action := sess.takeParkedWillLocked()
		sess.mu.Unlock()
		if action != nil {
			s.dischargeDeferredWill(as, sess, action)
		}
	}
}
