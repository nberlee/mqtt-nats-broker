// Copyright 2025 The NATS Authors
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
	"testing"
)

// A drain whose reference an owned retirement marked for omission owns its sid, so no subscription
// cycle may adopt it away: the omission may already be durable, and a live consumer on its durable
// would be one no record names, which a sibling's orphan sweep deletes (issue #96).

// heldDrainFixture builds a session holding one drain under sid whose removal is marked.
func heldDrainFixture(t *testing.T, sid, dur string) *mqttSession {
	t.Helper()
	d := &mqttDrain{
		cc:            &ConsumerConfig{Durable: dur, DeliverSubject: mqttSubPrefix + dur},
		qos:           2,
		removalMarked: true,
	}
	return &mqttSession{
		drains:     map[string]*mqttDrain{sid: d},
		drainByDur: map[string]*mqttDrain{dur: d},
	}
}

// TestAMarkedCompanionRefusesEverySidOfAWildcardFilter is the paired-sid case at the unit
// level: the FILTER is the atomicity boundary, so a wildcard whose companion's removal is
// outstanding must not have its main sid adopted.
func TestAMarkedCompanionRefusesEverySidOfAWildcardFilter(t *testing.T) {
	t.Parallel()
	const mainSid = "foo.>"
	companion := mainSid[:len(mainSid)-2] + mqttMultiLevelSidSuffix
	if !mqttNeedSubForLevelUp(mainSid) {
		t.Fatalf("%q must own a level-up companion for this test to mean anything", mainSid)
	}

	unheld := &mqttDrain{cc: &ConsumerConfig{Durable: "$MQTT_main_plain"}, qos: 2}
	held := &mqttDrain{cc: &ConsumerConfig{Durable: "$MQTT_comp_marked"}, qos: 2, removalMarked: true}
	sess := &mqttSession{
		drains: map[string]*mqttDrain{mainSid: unheld, companion: held},
		drainByDur: map[string]*mqttDrain{
			"$MQTT_main_plain": unheld, "$MQTT_comp_marked": held,
		},
	}

	// The premise both ways, or a refusal proves nothing about which sid caused it.
	if got := sess.drainSidHoldLocked(mainSid); got != mqttDrainNotHeld {
		t.Fatalf("the main drain must be UNHELD, got %v", got)
	}
	if got := sess.drainSidHoldLocked(companion); got != mqttDrainHeldRemovalOutstanding {
		t.Fatalf("the companion must be held by its outstanding removal, got %v", got)
	}

	// So the filter-level question is the one that has to be asked. A per-sid walk adopts
	// the main drain before reaching the companion, and the per-filter failure cleanup does
	// not put an adopted drain back.
	anyHeld := false
	for _, sid := range mqttUnsubSids(mainSid) {
		if sess.drainSidHoldLocked(sid) != mqttDrainNotHeld {
			anyHeld = true
		}
	}
	if !anyHeld {
		t.Fatal("the filter must report held through the question every occupying path asks")
	}
}

// TestStagingRefusedOverAHeldSid keeps one owner per sid at the second UNSUBSCRIBE.
//
// Defensive: the completed preflights stop an ordinary subscription cycle producing a live
// consumer alongside a held drain. The fixture therefore builds that state directly, with a
// non-shared config and non-empty cpending so it reaches past stageDrain's early returns.
func TestStagingRefusedOverAHeldSid(t *testing.T) {
	t.Parallel()
	const sid, dur = "1", "$MQTT_plain_marked"
	sess := heldDrainFixture(t, sid, dur)
	d := sess.drains[sid]

	fresh := &ConsumerConfig{Durable: "$MQTT_plain_fresh"}
	sess.cpending = map[string]map[uint64]uint16{fresh.Durable: {99: 8}}

	if sess.stageDrain(sid, fresh, nil) {
		t.Fatal("staging must be refused while a held drain owns this sid: otherwise the new " +
			"drain takes the map slot and the older one's retirement loses its sid")
	}
	if sess.drains[sid] != d {
		t.Fatal("the held drain must keep its sid against a later stage")
	}
	if got := sess.drainSidHoldLocked(sid); got != mqttDrainHeldRemovalOutstanding {
		t.Fatalf("the hold must survive the whole cycle, got %v", got)
	}
}
