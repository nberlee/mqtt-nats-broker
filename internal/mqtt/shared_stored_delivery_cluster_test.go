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
	"os"
	"testing"
	"time"
)

// The elections and the stored deliveries over three replicas, each member on a broker of its own that
// prefers another node.
func TestSharedElectionsReplicated(t *testing.T) {
	if os.Getenv("MQTTNB_CLUSTER_FAILOVER_TESTS") != "1" {
		t.Skip("set MQTTNB_CLUSTER_FAILOVER_TESTS=1 to run cluster failover tests")
	}
	oldTimeout := testMQTTTimeout
	testMQTTTimeout, testElectionsReplicated = 40*time.Second, true
	defer func() { testMQTTTimeout, testElectionsReplicated = oldTimeout, false }()
	for _, test := range []struct {
		name string
		run  func(*testing.T)
	}{
		{"exchange", TestSharedQoS2ExchangeCompletes},
		{"first PUBCOMP attempts", TestSharedQoS2PubCompsLandOnTheirFirstAttempt},
		{"message stays with its member", TestSharedQoS2MessageStaysWithItsMember},
		{"one stored fact", TestAnElectionAndItsDeliveryAreOneStoredFact},
		{"the group's until stored", TestSharedQoS2MessageIsTheGroupsUntilItIsStored},
		{"stalled member against a stored delivery", TestAStalledMemberLosesToAStoredDelivery},
		{"stalled QoS 0 sender", TestStalledQoS0SenderLosesToALaterElection},
		{"stalled first send", TestStalledFirstSendLosesToAHandOver},
		{"release", TestPausedElectionCannotFollowItsRelease},
		{"late ownership", TestLateOwnershipOfARetiredIncarnationIsSwept},
		{"stalled admission below a floor", TestAStalledAdmissionLosesAfterItsOwnershipWasRemoved},
		{"stalled QoS 0 sender below a floor", TestAStalledQoS0SenderLosesAfterTheOwnershipWasRemoved},
		{"electors against a sweep", TestConcurrentElectorsNeverShareASettledSource},
		{"one batch on one floor", TestElectionsOfOneBatchShareAFloor},
		{"resume order", TestSharedQoS2ResumeKeepsTheOrder},
		{"broker loss", testSharedQoS2SurvivesItsBroker},
	} {
		t.Run(test.name, test.run)
	}
}

// testSharedQoS2SurvivesItsBroker stops the owner's broker and the node that leads the session stream.
// The message is offered to nobody else, and its owner gets it on another broker under its identifier.
func testSharedQoS2SurvivesItsBroker(t *testing.T) {
	rig := newTestElectionRig(t, "stored-broker-loss", testElectionAckWait)
	a := rig.join("a", 2)
	for _, m := range []string{"m1", "m2"} { // moves the identifier past the one a new session starts at
		rig.publish(m)
		a.complete(a.receive(2, m))
	}
	rig.publish("m")
	pi := a.receive(2, "m")
	b := rig.join("b", 2)
	a.c.Close()
	<-a.s.BeginShutdown()
	rig.cluster.stopNode(rig.cluster.waitStreamLeader(t, testGlobalAccount, mqttSessStreamName))
	rig.cluster.waitStreamLeader(t, testGlobalAccount, mqttSessStreamName)
	testMQTTExpectNothingFor(t, b.r, 3*time.Second)
	a = rig.resume(a)
	if got := a.receiveAgain("m"); got != pi {
		t.Fatalf("the message came back under identifier %d, want %d", got, pi)
	}
	a.complete(pi)
	rig.nothingStored(a)
	testMQTTExpectNothingFor(t, b.r, time.Second)
}
