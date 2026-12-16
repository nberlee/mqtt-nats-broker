//go:build mqtt_fulltests

// Copyright 2025 The mqtt-nats-broker Authors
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
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// A DRAINED SOURCE'S FINALIZE WAITS FOR ITS SECTION (issue #100). The client can answer a drained
// redelivery with an identifier-freeing acknowledgement while the section that wrote it is still
// open. The register delete is parked on that section already; the drain's finalize releases the
// same register, so it is parked too. Run early, it would first PERSIST a release request for a
// register the writer still owns - a durable obligation known to be doomed, which the live-action
// veto then refuses.
//
// The answer is a refused PUBREC (MQTT 5.0, reason 0x80), the QoS 2 answer that ends the exchange
// while its source is unacknowledged, and the section is the resume's: a 5.0 connection that holds
// the PUBLISH is never resent it ([MQTT-4.4.0-1]).
//
// Deliberately NOT parallel: the send-window hook is process-global.
// Mutation M108: drop the parked arm, so the finalize runs at the refused PUBREC.
func TestMQTTDrainFinalizeIsParkedOnTheOpenSection(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 250 * time.Millisecond
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const id = "parked"
	conn, sess, pi := testDrainSetupV5QoS2(t, s, o, id, "parked/topic")
	defer func() { conn.c.Close() }()
	testMQTTUnsubV5(t, conn.c, conn.r, 2, []string{"parked/topic"})
	testMQTTFlush(t, conn.c, nil, conn.r)

	// Hold the drain's RESUMED section open after its write.
	held := make(chan struct{}, 1)
	release := make(chan struct{})
	var armed atomic.Bool
	armed.Store(true)
	restore := setMQTTTestMarkerSendWindowHook(func(hs *mqttSession, hpi uint16, window string) bool {
		if hs.id == id && hpi == pi && window == mqttMarkerSendWrote && armed.CompareAndSwap(true, false) {
			held <- struct{}{}
			<-release
		}
		return true
	})
	t.Cleanup(restore)
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})

	conn.c.Close()
	conn.c, conn.r = testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, props: mqttV5ConnPropsSessionExpiry(300)},
		o.MQTT.Host, o.MQTT.Port)
	if present, rc, _ := testMQTTReadConnAckV5(t, conn.r); rc != mqttReasonSuccess || !present {
		t.Fatalf("fixture: the reconnect must resume the session: reason %x present %v", rc, present)
	}
	sess = testMQTTResidentSession(t, s, id)
	flags, gotPI, _ := testMQTTReadPubV5Raw(t, conn.r, "parked/topic", []byte("payload"))
	if gotPI != pi || flags&mqttPubFlagDup == 0 || mqttGetQoS(flags) != 2 {
		t.Fatalf("want the drain's QoS 2 DUP redelivery under %d, got pi=%d flags=%x", pi, gotPI, flags)
	}
	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("the redelivery's section never reached the post-write window")
	}

	// The client refuses the exchange while the section is still open.
	testDrainRefusePubRec(t, conn.c, pi)
	checkFor(t, 5*time.Second, 5*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if ack := sess.pendingPublish[pi]; ack == nil || ack.sendSettle.kind != mqttSendSettlePubRecFailed {
			return fmt.Errorf("the refused PUBREC has not parked its settlement on the open section")
		}
		return nil
	})
	time.Sleep(300 * time.Millisecond)
	sess.mu.Lock()
	var rel *mqttPersistedDrainRelease
	claimed := false
	for _, d := range sess.drains {
		for _, st := range d.seqs {
			if st != nil && st.pi == pi {
				rel, claimed = st.rel, st.claimed
			}
		}
	}
	sess.mu.Unlock()
	if rel != nil {
		t.Fatalf("a release request was persisted for a register the open section still owns: %+v", rel)
	}
	if !claimed {
		t.Fatal("the claim must stand until the section's settlement finalizes it")
	}

	close(release)
	checkFor(t, 5*time.Second, 25*time.Millisecond, func() error {
		if n := testDrainCount(sess); n != 0 {
			return errDrainTestStillDraining
		}
		return nil
	})
}
