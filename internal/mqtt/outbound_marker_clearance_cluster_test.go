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
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
)

// issue #247 rests on one JetStream behavior: a message delete answers Performed to at most one of
// the requests racing over one sequence. These are its witnesses on the real pinned server.

// testMarkerConsumptionRace races two account managers' consumeInflightMarker over many markers and
// fails if any marker is answered Performed twice. between runs after each round (a leader change,
// a restart); in a round whose index lose selects, broker 0's answer is discarded: if its delete
// landed first, it landed with its answer lost; if broker 1's landed first, broker 0 sees it gone.
func testMarkerConsumptionRace(t *testing.T, asms [2]*mqttAccountSessionManager, rounds int,
	lose func(i int) bool, between func(i int)) {
	t.Helper()
	const gen = "0000000001000000000000"
	idHash := strings.ToLower(nuid8())
	var lossRound sync.Map
	h := func(caller, subject string, seq uint64) error {
		if caller != "race-0" {
			return nil
		}
		if _, ok := lossRound.Load(seq); !ok {
			return nil
		}
		if err := asms[0].jsa.deleteMsg(mqttSessStreamName, seq, true); err != nil {
			return err
		}
		return errors.New("mqtt test: the delete's answer was lost")
	}
	mqttTestMarkerDeleteHookV.Store(&h)
	t.Cleanup(func() { mqttTestMarkerDeleteHookV.Store(nil) })
	winners := map[mqttMarkerConsumption]int{}
	for i := 1; i <= rounds; i++ {
		reg := mqttInflightSubject(idHash, gen, uint16(i))
		body, _ := mqttBuildInflightMarker(fmt.Sprintf("race-%d", i))
		var seq uint64
		for attempt := 0; attempt < 20 && seq == 0; attempt++ {
			ack, err := asms[1].jsa.storeMsg(reg+"."+mqttInflightMarkerSuffix, 0, body)
			if err == nil && ack != nil {
				seq = ack.Sequence
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if seq == 0 {
			t.Fatalf("round %d: the marker could not be stored", i)
		}
		if lose != nil && lose(i) {
			lossRound.Store(seq, true)
		}
		var got [2]mqttMarkerConsumption
		var wg sync.WaitGroup
		for k := 0; k < 2; k++ {
			wg.Add(1)
			go func(k int) {
				defer wg.Done()
				got[k] = asms[k].consumeInflightMarker(fmt.Sprintf("race-%d", k), reg, seq)
			}(k)
		}
		wg.Wait()
		if got[0] == mqttMarkerConsumePerformed && got[1] == mqttMarkerConsumePerformed {
			t.Fatalf("round %d: the marker at %d was answered Performed to both brokers", i, seq)
		}
		for _, g := range got {
			winners[g]++
		}
		if between != nil {
			between(i)
		}
	}
	if winners[mqttMarkerConsumePerformed] == 0 {
		t.Fatalf("no round had a winner at all, so the race witnessed nothing: %v", winners)
	}
	t.Logf("consumption answers over %d rounds: %v", rounds, winners)
}

func nuid8() string {
	return strings.ReplaceAll(mqttNewInflightNonce()[:8], "-", "x")
}

// Two brokers on one standalone JetStream: at most one Performed per marker.
func TestMarkerConsumptionHasOneWinner(t *testing.T) {
	oA := testMQTTDefaultOptions()
	sA := testMQTTRunServer(t, oA)
	t.Cleanup(func() { testMQTTShutdownServer(sA) })
	oB := testMQTTDefaultOptions()
	testSetStoreDir(oB, testStoreDir(oA))
	sB := testMQTTRunServer(t, oB)
	t.Cleanup(func() { sB.Shutdown() })
	asms := [2]*mqttAccountSessionManager{testMQTTGetGlobalASM(t, sA), testMQTTGetGlobalASM(t, sB)}
	testMarkerConsumptionRace(t, asms, 200, func(i int) bool { return i%7 == 0 }, nil)
}

// The same on R3, across stream-leader changes and a peer's restart (a Raft replay), with some
// answers lost.
func TestMarkerConsumptionHasOneWinnerReplicated(t *testing.T) {
	testSkipUnlessClusterFailover(t)
	c := testNewJetStreamCluster(t, 3)
	a := c.startBroker(t, 0)
	b := c.startBroker(t, 1)
	c.waitStreamCurrent(t, testGlobalAccount, mqttSessStreamName)
	asms := [2]*mqttAccountSessionManager{testMQTTGetGlobalASM(t, a.s), testMQTTGetGlobalASM(t, b.s)}
	between := func(i int) {
		switch {
		case i%40 == 0:
			if _, err := b.nc.Request(fmt.Sprintf(natsserver.JSApiStreamLeaderStepDownT, mqttSessStreamName), nil, 5*time.Second); err != nil {
				t.Logf("stream leader stepdown: %v", err)
			}
			c.waitStreamLeader(t, testGlobalAccount, mqttSessStreamName)
		case i == 100:
			// A follower restarts and replays its log; the leader keeps answering.
			ldr := c.waitStreamLeader(t, testGlobalAccount, mqttSessStreamName)
			for _, n := range c.nodes {
				if n != ldr {
					c.stopNode(n)
					c.restartNode(t, n)
					c.waitFormed(t, 3)
					c.waitStreamCurrent(t, testGlobalAccount, mqttSessStreamName)
					t.Logf("round %d: follower %s restarted and replayed", i, n.name)
					break
				}
			}
		}
	}
	testMarkerConsumptionRace(t, asms, 200, func(i int) bool { return i%7 == 0 }, between)
}

// The stranded batch of a stopped broker, delivered by its successor, on R3.
func TestStrandedBatchOfAStoppedBrokerIsDeliveredByItsSuccessorReplicated(t *testing.T) {
	testSkipUnlessClusterFailover(t)
	const n = 16
	testHoldNoCertificates(t)
	c := testNewJetStreamCluster(t, 3)
	ackWait := func(o *Options) { o.MQTT.AckWait = time.Second }
	a := c.startBroker(t, 0, ackWait)
	b := c.startBroker(t, 1, ackWait)
	c.waitStreamCurrent(t, testGlobalAccount, mqttSessStreamName)
	testStrandedBatchIsDelivered(t, newTestBatchPeersOn(t, "mpc-e2e-r3", n, a.opts, a.s, b.opts, b.s), n)
}
