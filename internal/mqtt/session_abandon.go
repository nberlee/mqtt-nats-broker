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

// AN ABANDONED SESSION OBJECT RELEASES ITS WITHHELD OFFERS (docs/ARCHITECTURE.md, "Delivery
// subscriptions are drained at detach", An abandoned session object; issue #263). A withheld
// marker is process memory, read by a resume of the SAME object. When the object leaves residence
// for good while the session lives on (the session-record watch's eviction, a foreign disposal, a
// re-drive or a refused CONNECT discarded it, an expiry found a newer record), no resume will ever
// read its markers, and a successor elsewhere cannot: each such offer waited for AckWait, and later
// publications overtook it.
//
// The transition (abandonLocked) runs in the section that detaches or discards the object and NAKs
// every marker of an ORDINARY non-shared source the record references, once; a late callback
// deciding afterwards (recordWithheldAttemptLocked) NAKs its offer the same way. One claim per
// source (abandonNAKed) bounds both: a second decision for a claimed source records a marker that
// nothing releases. Every other marker reader leaves that class alone on an abandoned object.
//
// The contract is best effort and deliberately weaker than the resident drain's "only an issued
// drain licenses a NAK": the NAK may precede this object's own subscription teardown. That loses
// nothing for an ordinary subscription, which has no queue group: a re-offer reaching this object's
// subscription does not divert the successor's copy, and the detached callback records or NAKs it,
// never acknowledges it. What it can cost is the prompt re-offer itself, when it reaches only this
// object before the successor's interest is effective; AckWait is then the fallback, as it is for a
// shared group's source (a queue group: the re-offer could reach this member instead of another),
// which is left to it here, and for a broker that died.

package mqtt

import (
	"cmp"
	"slices"
)

// abandonReleasableLocked reports whether a marker of durable is the abandonment's to release: an
// ordinary non-shared source consumer, not a shared group's, not the affine one, not the PUBREL one.
//
// Session lock held on entry.
func (sess *mqttSession) abandonReleasableLocked(durable string) bool {
	return durable != _EMPTY_ && !mqttIsSharedDurable(durable) && !mqttDurIsSlotOnlyClass(durable) &&
		durable != sess.pubRelDurable()
}

// abandonClaimLocked claims k's one abandonment NAK, reporting whether it was still unclaimed.
//
// Session lock held on entry.
func (sess *mqttSession) abandonClaimLocked(k mqttDeferredKey) bool {
	if _, spent := sess.abandonNAKed[k]; spent {
		return false
	}
	if sess.abandonNAKed == nil {
		sess.abandonNAKed = make(map[mqttDeferredKey]struct{})
	}
	sess.abandonNAKed[k] = struct{}{}
	return true
}

// abandonLocked is THE ABANDONMENT TRANSITION: this object will not be resumed, so every marker of
// an ordinary source its record references is taken and claimed, and its reply returned for the
// caller to NAK once its locks are released (publishLateNAKs). Idempotent.
//
// Session lock held on entry.
func (sess *mqttSession) abandonLocked() []string {
	if sess.abandoned {
		return nil
	}
	sess.abandoned = true
	own := sess.markerOwnershipLocked()
	var keys []mqttDeferredKey
	for k := range sess.deferred {
		if sess.abandonReleasableLocked(k.jsDur) && sess.markerOwnedLocked(&own, k) {
			keys = append(keys, k)
		}
	}
	// In source order: the server queues NAKed sequences for redelivery in arrival order.
	slices.SortFunc(keys, func(a, b mqttDeferredKey) int {
		if c := cmp.Compare(a.sseq, b.sseq); c != 0 {
			return c
		}
		return cmp.Compare(a.jsDur, b.jsDur)
	})
	naks := make([]string, 0, len(keys))
	for _, k := range keys {
		if !sess.abandonClaimLocked(k) {
			continue
		}
		naks = append(naks, sess.deferred[k])
		delete(sess.deferred, k)
		delete(sess.deferredLate, k)
		if _, fast := sess.deferredFast[k]; fast {
			delete(sess.deferredFast, k)
			sess.noteDeferredNakedLocked(k)
		}
	}
	if h := mqttTestSessionAbandonedV.Load(); h != nil {
		(*h)(sess, len(naks))
	}
	return naks
}

// abandonedMarkerLocked reports whether k is a marker only the abandonment may release: every other
// reader skips it on an abandoned object.
//
// Session lock held on entry.
func (sess *mqttSession) abandonedMarkerLocked(k mqttDeferredKey) bool {
	return sess.abandoned && sess.abandonReleasableLocked(k.jsDur)
}

// abandonAndRemove is the refused or discarded CONNECT's removal of an existing object, with its
// abandonment: the object is not bound again and not resident.
//
// No lock held on entry.
func (as *mqttAccountSessionManager) abandonAndRemove(sess *mqttSession) {
	sess.mu.Lock()
	naks := sess.abandonLocked()
	sess.mu.Unlock()
	as.removeSession(sess, true)
	sess.publishLateNAKs(naks...)
}
