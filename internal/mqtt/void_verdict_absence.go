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

// A void verdict outlives the proof that would retire it when the broker holding that proof crashes
// or is displaced before its next save. This file retires such a verdict at a later resume, on the
// ABSENCE of a register that carries its nonce (issue #50).
//
// Absence is a proof only because no write of that register can still land:
//
//   - Every register create commits in a batch that swaps the outbound authority under the writer's
//     own generation and tenure. A batch of an earlier tenure is therefore at a sequence below this
//     resume's accept, or refused.
//   - The register listing samples the stream's last sequence before its subjects, so a listing whose
//     last sequence covers a record that already serves this tenure names every register an earlier
//     tenure left standing. One that names NO register leaves none to carry the nonce. One that names
//     any retires nothing: which nonce a listed register carries takes a second read, and that read
//     brings no proof that its responder had applied the accept.
//   - This tenure's own writes come from this process, each under an open custody reservation, and a
//     reservation opens only on a pending entry of its nonce. A nonce with neither can gain neither,
//     except from a register recovery reads, so it is asked BEFORE the listing: asked afterwards, a
//     ladder that landed and finished in between would read as quiet beside a listing that missed it.
//
// The slot-only (experimental affine) create names no authority and a persisted nonce names no class,
// so a connection with that experiment enabled retires nothing here. A pending cancellation fence can
// still be written with such a nonce; it says "cancelled" itself and needs no verdict.

// quietVerdictsLocked returns the standing verdicts whose nonce no attempt of this process carries or
// can start one for: no admission reservation, whatever became of its lineage, and no scheduling
// entry. Nil when the ledger cannot answer for this generation.
//
// sess.mu must be held.
func (sess *mqttSession) quietVerdictsLocked() map[string]struct{} {
	if len(sess.voidedRegNonces) == 0 || !sess.custody.forGen(sess.gen) {
		return nil
	}
	quiet := make(map[string]struct{}, len(sess.voidedRegNonces))
	for nonce := range sess.voidedRegNonces {
		if !sess.custody.admissionHeld(sess.gen, nonce) {
			quiet[nonce] = struct{}{}
		}
	}
	for _, entries := range []map[uint16]*mqttPending{sess.pendingPublish, sess.pendingPubRel} {
		for _, p := range entries {
			if p != nil {
				delete(quiet, p.regNonce)
			}
		}
	}
	return quiet
}
