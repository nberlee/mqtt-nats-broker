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
	"errors"
	"net"
	"sync"
	"testing"
	"time"
)

// What an incarnation leaves when its last member leaves: nothing. Its ownerships go with its consumer,
// before its retirement is recorded as complete, and one written later is removed by the group sweep.

func (rig *testElectionRig) asm() *mqttAccountSessionManager {
	rig.t.Helper()
	return testMQTTGetClient(rig.t, rig.s, rig.group+"-pub").mqtt.asm
}

func (rig *testElectionRig) disposition() mqttSharedIncDisposition {
	rig.t.Helper()
	as := rig.asm()
	g := as.jsa.loadSharedGroup(as.sessStreamEpoch, mqttSharedGroupKey(rig.group, testElectionTopic))
	if g.status != mqttOutboundValid {
		rig.t.Fatalf("the group record reads %v (%v)", g.status, g.err)
	}
	return g.rec.classifyInc(1)
}

// leave ends the member's session by a CONNECT with Clean Start on another broker.
func (m *testElectionMember) leave() {
	t := m.rig.t
	t.Helper()
	s := m.rig.broker()
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: m.id, cleanStart: true}, "127.0.0.1", s.Addr().(*net.TCPAddr).Port)
	t.Cleanup(func() { c.Close() })
	testMQTTReadConnAckV5(t, r)
}

// A purge that failed leaves the retirement open, which is what the sweep finishes it from.
func TestFailedOwnershipPurgeKeepsTheRetirementOpen(t *testing.T) {
	rig := newTestElectionRig(t, "retire-purge", time.Minute)
	t.Cleanup(func() { mqttTestOwnershipPurgeHook.Set(nil) })
	failed := make(chan struct{}, 64)
	mqttTestOwnershipPurgeHook.Set(func(string, uint64) error {
		select {
		case failed <- struct{}{}:
		default:
		}
		return errors.New("test: the purge failed")
	})
	a := rig.join("a", 0)
	rig.publish("m")
	a.receive(0, "m")
	rig.sourcesGone()
	a.leave()
	rig.wait(failed, "the retirement purges the ownerships")
	time.Sleep(200 * time.Millisecond)
	if d := rig.disposition(); d != mqttSharedIncRetiring {
		t.Fatalf("the incarnation reads %v after a failed purge, want retiring", d)
	}
	if rig.ownership(1) == nil {
		t.Fatal("fixture: the ownership is gone, so the purge was not needed")
	}
	mqttTestOwnershipPurgeHook.Set(nil)
	rig.asm().sweepSharedGroupRetirements(rig.s)
	if d := rig.disposition(); d != mqttSharedIncRetired {
		t.Fatalf("the incarnation reads %v after the sweep, want retired", d)
	}
	if o := rig.ownership(1); o != nil {
		t.Fatalf("the retired incarnation keeps the ownership %+v", o)
	}
}

// An election at QoS 0 paused across the whole retirement still lands. The group sweep removes it.
func TestLateOwnershipOfARetiredIncarnationIsSwept(t *testing.T) {
	rig := newTestElectionRig(t, "retire-late", time.Minute)
	reached, release := rig.pauseFirst("qos0")
	a := rig.join("a", 0)
	rig.publish("m")
	rig.wait(reached, "the member is about to elect itself")
	a.leave()
	rig.until("the incarnation is retired", func() bool { return rig.disposition() == mqttSharedIncRetired })
	close(release)
	rig.until("the paused election lands", func() bool { return rig.ownership(1) != nil })
	rig.asm().sweepSharedGroupRetirements(rig.s)
	if o := rig.ownership(1); o != nil {
		t.Fatalf("the sweep left the late ownership %+v", o)
	}
}

// An election with its delivery, paused after every check and before the store's own comparison, cannot
// land once its acquisition is released: the release moved the authority the batch is conditional on.
func TestPausedElectionCannotFollowItsRelease(t *testing.T) {
	rig := newTestElectionRig(t, "retire-fence", time.Minute)
	a := rig.join("a", 2)
	s := a.sess()
	l := s.jsa.loadSharedLedger(s.id, s.sharedEpoch(), s.gen)
	if l.status != mqttOutboundValid || len(l.rec.Acqs) != 1 {
		t.Fatalf("fixture: the member's ledger reads %v: %+v", l.status, l.rec)
	}
	acq := l.rec.Acqs[0]
	reached, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	hook := func(tr *mqttAuthorityTransition) {
		if len(tr.Elections) > 0 {
			once.Do(func() {
				close(reached)
				<-release
			})
		}
	}
	s.jsa.testTransitionPresend.Store(&hook)
	rig.publish("m")
	rig.wait(reached, "the election is about to be sent")
	if ok, err := s.jsa.executeSharedRelease(s.sharedEpoch(), s.id, s.gen, acq, nil); err != nil || !ok {
		t.Fatalf("the release: %v %v", ok, err)
	}
	if d := rig.disposition(); d != mqttSharedIncRetired {
		t.Fatalf("the incarnation reads %v after its last release, want retired", d)
	}
	close(release)
	rig.until("the paused delivery is given up", func() bool { return a.heldIdentifiers() == 0 })
	if o := rig.ownership(1); o != nil {
		t.Fatalf("an election landed after its acquisition was released: %+v", o)
	}
	rig.nothingStored(a)
}
