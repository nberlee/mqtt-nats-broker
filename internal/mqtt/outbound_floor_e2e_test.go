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

//go:build mqtt_fulltests

package mqtt

import (
	"net"
	"testing"
	"time"
)

// THE FLOOR, END TO END (issue #114): real clients, real deliveries, the custody dispatcher's floor
// unit doing the work.

type testSub struct {
	c    net.Conn
	r    *mqttReader
	sess *mqttSession
	qos  byte
}

// testSubscribe connects a persistent subscriber of filter at qos and returns it with its resident session.
func testSubscribe(t *testing.T, s *Server, o *Options, cid, filter string, resume bool, qos byte) *testSub {
	t.Helper()
	c, r := testMQTTConnectFor(t, filter, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, resume)
	if !resume {
		testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: filter, qos: qos}}, []byte{qos})
	}
	testMQTTFlush(t, c, nil, r)
	asm := testMQTTGetAccountSessionManager(t, s, cid)
	asm.mu.RLock()
	sess := asm.sessions[cid]
	asm.mu.RUnlock()
	if sess == nil {
		t.Fatalf("no resident session for %q", cid)
	}
	return &testSub{c: c, r: r, sess: sess, qos: qos}
}

// testFloorDeliver publishes n messages at the subscriber's QoS and has it complete each exchange.
func testFloorDeliver(t *testing.T, o *Options, sub *testSub, topic string, n int) {
	t.Helper()
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "f112-pub-" + mqttNewInflightNonce(), cleanSess: true},
		o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	for i := 0; i < n; i++ {
		testMQTTPublish(t, pc, pr, sub.qos, false, false, topic, uint16(i%60000+1), []byte("x"))
		_, pi := testMQTTGetPubMsg(t, sub.c, sub.r, topic, []byte("x"))
		if sub.qos == 2 {
			testInflightCompleteQoS2(t, sub.c, sub.r, pi)
			continue
		}
		testMQTTSendPIPacket(mqttPacketPubAck, t, sub.c, pi)
	}
}

// testSessLedger reads the session's generation ledger.
func testSessLedger(t *testing.T, sess *mqttSession) *mqttGenLedger {
	t.Helper()
	sess.mu.Lock()
	gen, id, jsa, asm := sess.gen, sess.id, sess.jsa, sess.asm
	sess.mu.Unlock()
	led, _, err := jsa.loadGenLedger(id, asm.sessStreamEpoch, gen)
	if err != nil {
		t.Fatalf("reading the ledger: %v", err)
	}
	return led
}

// T15. A healthy, continuously connected subscriber advances its floor with no reconnect and no
// census requested: its own completions arm the floor unit, which resolves the duties from the
// inventory, reclaims and deletes them, and prunes the ended-lineage veto.
func TestAHealthySessionAdvancesItsFloorWithoutAReconnect(t *testing.T) {
	const n = 600
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	// A shared group's deliveries: each is an exchange of the inventory the floor retires, which an
	// ordinary delivery never enters.
	sub := testSubscribe(t, s, o, "f112-t15", "$share/f112/f112/t15", false, 1)
	defer sub.c.Close()

	testFloorDeliver(t, o, sub, "f112/t15", n)

	// The floor follows the deliveries, and what is left at the burst's end is retired at rest and at the
	// machine's pace, the last of it by the periodic re-arm. What fails is a floor that stands still:
	// longer than one re-arm (one tick, +20% jitter) and the work of a step. An advance carries the
	// positions still in use past Hi, so the inventory outgrows the n deliveries: passing them does
	// not end the work, the span does.
	const stalled = mqttFloorTick*6/5 + 30*time.Second
	var led *mqttGenLedger
	var lo, del uint64
	for moved := time.Now(); time.Since(moved) < stalled; time.Sleep(100 * time.Millisecond) {
		if led = testSessLedger(t, sub.sess); led == nil {
			continue
		}
		if led.Lo > n-mqttFloorSlack && led.Del == led.Lo && mqttLedgerSpan(led) <= mqttFloorSlack+8 {
			break
		}
		if led.Lo != lo || led.Del != del {
			lo, del, moved = led.Lo, led.Del, time.Now()
		}
	}
	if led == nil || led.Lo <= n-mqttFloorSlack || led.Del != led.Lo {
		t.Fatalf("after %d completed deliveries the floor did not advance and delete on its own: %+v", n, led)
	}
	if span := mqttLedgerSpan(led); span > mqttFloorSlack+8 {
		t.Fatalf("the inventory's span stayed %d after the floor advanced", span)
	}
	sub.sess.mu.Lock()
	vetoed := len(sub.sess.custody.endedLineages)
	sub.sess.mu.Unlock()
	if vetoed >= n/2 {
		t.Fatalf("the ended-lineage veto still holds %d of %d lineages", vetoed, n)
	}
}
