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

import (
	"errors"
	"testing"
	"time"
)

// The inactivity prerequisite of a depended-on consumer (issue #107 WP-F W2, rows D4 and D4c).

// TestReadinessRefusesAStreamInactivityLimit pins that readiness for use refuses a source
// whose STREAM imposes a consumer inactivity limit, and does so itself: the refusal is the typed
// inactivity refusal, from the durable/configuration half of readiness, which runs before any
// physical consumer is looked up. The server substitutes the stream's limit for a consumer that
// requests none, so the consumer-threshold check after the lookup would also refuse; a readiness
// that passed here would be leaning on that later snapshot of one consumer for a stream-wide fact.
func TestReadinessRefusesAStreamInactivityLimit(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "w2-readiness-stream-limit")
	jsa := &e.asm.jsa
	cl := testClaimedSourceConsumer(t, e, "w2.readiness.limit")

	// The positive control: the same claimed source, on an unlimited stream, is ready.
	if err := testReadyForUse(jsa, e.sess.id, e.asm.sessStreamEpoch, cl.gen, cl.inc); err != nil {
		t.Fatalf("fixture: a LIVE claimed source on an unlimited stream is not ready for use: %v", err)
	}

	si, serr := jsa.lookupStream(mqttStreamName)
	if serr != nil || si == nil {
		t.Fatalf("lookupStream(%q): %v", mqttStreamName, serr)
	}
	limited := si.Config
	limited.ConsumerLimits.InactiveThreshold = 300 * time.Millisecond
	if _, err := jsa.updateStream(&limited); err != nil {
		t.Fatalf("could not impose a consumer inactivity limit on %q: %v", mqttStreamName, err)
	}

	err := testReadyForUse(jsa, e.sess.id, e.asm.sessStreamEpoch, cl.gen, cl.inc)
	if err == nil {
		t.Fatal("a source on a stream imposing a consumer inactivity limit was reported ready for use")
	}
	var unsafe mqttInactivityUnsafe
	if !errors.As(err, &unsafe) {
		t.Fatalf("readiness refused for another reason (%T: %v), want the stream inactivity refusal", err, err)
	}
}
