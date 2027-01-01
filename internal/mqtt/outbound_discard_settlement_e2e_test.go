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
	"bytes"
	"sync"
	"testing"
	"time"
)

// A DISCARD DECIDED BEFORE A TAKEOVER LEAVES THE SOURCE TO THE SUCCESSOR: broker A's connection
// advertises a Maximum Packet Size the message does not fit, so A decides to discard it; the
// discard is held between that decision and its register disposal while the client resumes on
// broker B with no such limit. Released, A's withdrawal is no longer the serving decision, so A
// acknowledges nothing, and the source re-offers to B, which delivers it.
//
// Mutation MB1 (acknowledge unconditionally, the earlier contract): A acknowledges the source and B
// never receives the message.
func TestDiscardAfterATakeoverLeavesTheSourceToTheSuccessor(t *testing.T) {
	const cid = "dsettle-e2e"
	oA := testMQTTDefaultOptions()
	oA.MQTT.AckWait = time.Second
	sA := testMQTTRunServer(t, oA)
	t.Cleanup(func() { testMQTTShutdownServer(sA) }) // owns the shared nats-server: last
	oB := testMQTTDefaultOptions()
	oB.MQTT.AckWait = time.Second
	testSetStoreDir(oB, testStoreDir(oA))
	sB := testMQTTRunServer(t, oB)
	t.Cleanup(func() { sB.Shutdown() })

	held, release := make(chan struct{}), make(chan struct{})
	var once, rel sync.Once
	mqttTestDiscardDecidedHook.Set(func(s *mqttSession, _ uint16) {
		if s.id != cid {
			return
		}
		once.Do(func() {
			close(held)
			<-release
		})
	})
	t.Cleanup(func() { mqttTestDiscardDecidedHook.Set(nil) })
	t.Cleanup(func() { rel.Do(func() { close(release) }) })

	small := append(mqttV5ConnPropsSessionExpiry(3600), mqttV5MaxPacketSizeProps(64)...)
	cA, rA := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: false, props: small}, oA.MQTT.Host, oA.MQTT.Port)
	t.Cleanup(func() { cA.Close() })
	testMQTTReadConnAckV5(t, rA)
	testMQTTSubV5(t, cA, rA, 1, []mqttV5SubFilter{{topic: "$share/ds/ds/t", opts: 1}})

	payload := bytes.Repeat([]byte("x"), 200)
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: cid + "-pub", cleanSess: true}, oA.MQTT.Host, oA.MQTT.Port)
	t.Cleanup(func() { pc.Close() })
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 2, false, false, "ds/t", 1, payload)

	select {
	case <-held:
	case <-time.After(15 * time.Second):
		t.Fatal("fixture: A never decided the oversize discard")
	}

	// The takeover: B resumes the session with no packet size limit while A's discard is held.
	large := mqttV5ConnPropsSessionExpiry(3600)
	got := make(chan struct{})
	var cBc *mqttReader
	var cB interface{ Close() error }
	go func() {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: false, props: large}, oB.MQTT.Host, oB.MQTT.Port)
		cB, cBc = c, r
		close(got)
	}()
	select {
	case <-got:
	case <-time.After(10 * time.Second):
		t.Fatal("B's CONNECT did not complete while A's discard was held")
	}
	t.Cleanup(func() { cB.Close() })
	if sp, reason, _ := testMQTTReadConnAckV5(t, cBc); reason != mqttReasonSuccess || !sp {
		t.Fatalf("B must resume the session: reason 0x%x, session present %v", reason, sp)
	}
	rel.Do(func() { close(release) })

	// B delivers the message once its source re-offers; A acknowledged nothing.
	deadline := time.Now().Add(30 * time.Second)
	for {
		if time.Now().After(deadline) {
			t.Fatal("B never delivered the message A's displaced discard decided against: its source was acknowledged")
		}
		b, pl, ok := testMQTTReadPacketReady(cBc, 500*time.Millisecond)
		if !ok {
			continue
		}
		if b&mqttPacketMask == mqttPacketPub && bytes.Contains(cBc.buf[cBc.pos:cBc.pos+pl], payload) {
			return
		}
		cBc.pos += pl
	}
}
