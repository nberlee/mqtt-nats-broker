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
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nuid"
)

// testElectionRig is one shared group whose members live on brokers of their own over one store: the
// members' sessions, authorities and processes have nothing in common but the records.
type testElectionRig struct {
	t             *testing.T
	o             *Options
	group, prefix string
	pub           net.Conn
	pubR          *mqttReader
	pubPI         uint16
	s             *Server
	// cluster is the three-node JetStream the brokers share instead of a store directory, when set.
	cluster *testJetStreamCluster
	brokers int
}

// testElectionsReplicated makes every rig built while it is set run on a cluster of its own.
var testElectionsReplicated bool

type testElectionMember struct {
	rig *testElectionRig
	id  string
	s   *Server
	c   net.Conn
	r   *mqttReader
}

const (
	testElectionTopic   = "foo"
	testElectionAckWait = 500 * time.Millisecond
)

func newTestElectionRig(t *testing.T, group string, ackWait time.Duration) *testElectionRig {
	t.Helper()
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = ackWait
	rig := &testElectionRig{t: t, o: o, group: group,
		prefix: mqttSharedOwnershipPrefix(mqttSharedGroupKey(group, testElectionTopic), 1)}
	if testElectionsReplicated {
		rig.cluster = testNewJetStreamCluster(t, 3)
	} else {
		testSetStoreDir(o, t.TempDir())
	}
	rig.s = rig.broker()
	rig.pub, rig.pubR = testMQTTConnect(t, &mqttConnInfo{clientID: group + "-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, rig.pubR, mqttConnAckRCConnectionAccepted, false)
	t.Cleanup(func() { rig.pub.Close() })
	t.Cleanup(func() {
		mqttTestElectionPauseHook.Set(nil)
		mqttTestOwnershipReadHook.Set(nil)
		mqttTestSourceAckDropHook.Set(nil)
	})
	return rig
}

func (rig *testElectionRig) broker() *Server {
	rig.t.Helper()
	if rig.cluster != nil {
		b := rig.cluster.startBroker(rig.t, rig.brokers%3, func(o *Options) {
			o.MQTT.AckWait, o.MaxPayload = rig.o.MQTT.AckWait, rig.o.MaxPayload
		})
		rig.brokers++
		rig.o.MQTT.Host, rig.o.MQTT.Port = b.opts.MQTT.Host, b.opts.MQTT.Port
		return b.s
	}
	o := *rig.o
	o.MQTT.Port = -1
	testSetServerName(&o, nuid.Next())
	testSetStoreDir(&o, testStoreDir(rig.o))
	s := testMQTTRunServer(rig.t, &o)
	rig.t.Cleanup(func() { testMQTTShutdownServer(s) })
	rig.o.MQTT.Port = o.MQTT.Port
	return s
}

func (rig *testElectionRig) join(id string, qos byte) *testElectionMember {
	rig.t.Helper()
	m := &testElectionMember{rig: rig, id: rig.group + "-" + id, s: rig.broker()}
	m.connect()
	testMQTTSubV5(rig.t, m.c, m.r, 1, []mqttV5SubFilter{{topic: "$share/" + rig.group + "/" + testElectionTopic, opts: qos}})
	return m
}

func (m *testElectionMember) connect() {
	t := m.rig.t
	t.Helper()
	m.c, m.r = testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: m.id,
		props: []byte{mqttPropSessionExpiry, 0, 0, 0x0e, 0x10}}, "127.0.0.1", m.s.Addr().(*net.TCPAddr).Port)
	c := m.c
	t.Cleanup(func() { c.Close() })
	testMQTTReadConnAckV5(t, m.r)
}

func (rig *testElectionRig) publish(payload string) {
	rig.t.Helper()
	rig.pubPI++
	testMQTTPublish(rig.t, rig.pub, rig.pubR, 2, false, false, testElectionTopic, rig.pubPI, []byte(payload))
}

// receive reads the member's next PUBLISH and requires its payload, its QoS and a clear DUP flag.
func (m *testElectionMember) receive(qos byte, payload string) uint16 {
	m.rig.t.Helper()
	b, pi, _ := testMQTTReadPubV5Raw(m.rig.t, m.r, testElectionTopic, []byte(payload))
	if flags := b & mqttPacketFlagMask; flags != qos<<1 {
		m.rig.t.Fatalf("member %s received %q with flags %x, want a first QoS %d PUBLISH", m.id, payload, flags, qos)
	}
	return pi
}

func (m *testElectionMember) sess() *mqttSession {
	return testMQTTGetClient(m.rig.t, m.s, m.id).mqtt.sess
}

// ownership is the record of source seq, or nil.
func (rig *testElectionRig) ownership(seq uint64) *mqttSharedOwnership {
	rig.t.Helper()
	o, _ := rig.ownershipAt(seq)
	return o
}

// rewriteOwnership hands a message over as another member's admission would, at the sequence read.
func (rig *testElectionRig) rewriteOwnership(o *mqttSharedOwnership, at uint64) {
	rig.t.Helper()
	body, err := json.Marshal(o)
	if err != nil {
		rig.t.Fatal(err)
	}
	hdr := fmt.Sprintf("%s%s:%d\r\n\r\n", hdrLine, JSExpectedLastSubjSeq, at)
	jsa := testMQTTGetClient(rig.t, rig.s, rig.group+"-pub").mqtt.asm.jsa
	if _, err := jsa.storeMsg(mqttSharedOwnershipSubject(o.Group, o.Inc, o.Seq), len(hdr), append([]byte(hdr), body...)); err != nil {
		rig.t.Fatalf("handing the message over: %v", err)
	}
}

func (rig *testElectionRig) ownershipAt(seq uint64) (*mqttSharedOwnership, uint64) {
	rig.t.Helper()
	asm := testMQTTGetClient(rig.t, rig.s, rig.group+"-pub").mqtt.asm
	key := mqttSharedGroupKey(rig.group, testElectionTopic)
	subj := mqttSharedOwnershipSubject(key, 1, seq)
	smsg, err := asm.jsa.loadLastMsgFor(mqttSessStreamName, subj)
	if mqttReadIsAbsence(err) {
		return nil, 0
	}
	if err != nil {
		rig.t.Fatalf("loading the ownership: %v", err)
	}
	o, err := mqttDecodeSharedOwnership(subj, smsg.Data, asm.sessStreamEpoch)
	if err != nil {
		rig.t.Fatalf("decoding the ownership: %v", err)
	}
	return o, smsg.Sequence
}

func (rig *testElectionRig) until(what string, cond func() bool) {
	rig.t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !cond(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			rig.t.Fatalf("never happened: %s", what)
		}
	}
}

// sourcesGone waits until every published message was acknowledged for the group.
func (rig *testElectionRig) sourcesGone() {
	rig.t.Helper()
	jsa := testMQTTGetClient(rig.t, rig.s, rig.group+"-pub").mqtt.asm.jsa
	rig.until("the group's sources are acknowledged", func() bool {
		_, err := jsa.loadLastMsgFor(mqttStreamName, mqttStreamSubjectPrefix+testElectionTopic)
		return mqttReadIsAbsence(err)
	})
}

// pauseFirst parks the first writer that reaches site and lets every later one through.
func (rig *testElectionRig) pauseFirst(site string) (reached, release chan struct{}) {
	reached, release = make(chan struct{}), make(chan struct{})
	var taken atomic.Bool
	mqttTestElectionPauseHook.Set(func(at, subj string) {
		if at == site && strings.HasPrefix(subj, rig.prefix) && taken.CompareAndSwap(false, true) {
			close(reached)
			<-release
		}
	})
	return reached, release
}

func (rig *testElectionRig) wait(ch chan struct{}, what string) {
	rig.t.Helper()
	select {
	case <-ch:
	case <-time.After(20 * time.Second):
		rig.t.Fatalf("never happened: %s", what)
	}
}

func (m *testElectionMember) heldIdentifiers() int {
	s := m.sess()
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.pendingPublish)
}

// A member that is about to send at QoS 0 and stalls sends nothing once another member was elected. The
// other's election is final, so the re-offers queued at the stalled member deliver nothing either.
func TestStalledQoS0SenderLosesToALaterElection(t *testing.T) {
	rig := newTestElectionRig(t, "election-r2", testElectionAckWait)
	reached, release := rig.pauseFirst("qos0")
	a := rig.join("a", 0)
	rig.publish("m")
	rig.wait(reached, "the first member is about to elect itself")
	b := rig.join("b", 0)
	b.receive(0, "m")
	close(release)
	rig.sourcesGone()
	testMQTTExpectNothingFor(t, a.r, time.Second)
	testMQTTExpectNothingFor(t, b.r, 200*time.Millisecond)
}

// A message a member took at QoS 0 is not delivered again when its acknowledgement is lost.
func TestQoS0ElectionIsFinal(t *testing.T) {
	rig := newTestElectionRig(t, "election-qos0-final", testElectionAckWait)
	var dropped atomic.Int32
	mqttTestSourceAckDropHook.Set(func(reply string) bool {
		dur, _, shared, _ := mqttSourceAckScope(reply)
		return shared && strings.Contains(dur, mqttSharedGroupKey(rig.group, testElectionTopic)) && dropped.Add(1) == 1
	})
	a := rig.join("a", 0)
	rig.publish("m")
	a.receive(0, "m")
	b := rig.join("b", 1)
	rig.sourcesGone()
	testMQTTExpectNothingFor(t, a.r, time.Second)
	testMQTTExpectNothingFor(t, b.r, time.Second)
	if dropped.Load() < 2 {
		t.Fatal("the source was never offered again, so nothing was tested")
	}
}

// A QoS 1 member that stalls between reading its ownership and acquiring its first send loses the
// message to the member it was handed to meanwhile: it sends nothing, withdraws its exchange, frees its
// identifier, and does not acknowledge the source.
//
// The hand-over is written by the test, and AckWait is long, so that no re-offer queued at the stalled
// member can hand the message back to it.
func TestStalledFirstSendLosesToAHandOver(t *testing.T) {
	rig := newTestElectionRig(t, "election-r11", time.Minute)
	reached, release := rig.pauseFirst("acquire")
	a := rig.join("a", 1)
	rig.publish("m")
	rig.wait(reached, "the member is about to acquire its first send")
	first, at := rig.ownershipAt(1)
	if first == nil || first.Acquired || first.Owner.IDHash != getHash(a.id) {
		t.Fatalf("before the hand-over the message is owned by %+v", first)
	}
	var acked atomic.Bool
	mqttTestSourceAckDropHook.Set(func(reply string) bool {
		if dur, _, _, _ := mqttSourceAckScope(reply); strings.Contains(dur, mqttSharedGroupKey(rig.group, testElectionTopic)) {
			acked.Store(true)
		}
		return false
	})
	other := *first
	other.Owner = &mqttSharedOwner{IDHash: getHash("another member"), Gen: mqttNewSessGen(), Nonce: mqttNewInflightNonce()}
	rig.rewriteOwnership(&other, at)
	close(release)
	rig.until("the displaced member frees its identifier", func() bool { return a.heldIdentifiers() == 0 })
	as := a.sess()
	rig.until("the displaced exchange is withdrawn", func() bool {
		x, _, err := as.jsa.loadOutboundExchange(a.id, as.asm.sessStreamEpoch, first.Owner.Gen, first.Owner.Nonce)
		return mqttReadIsAbsence(err) || (err == nil && x != nil && mqttExchangePhaseEnded(x.Phase))
	})
	testMQTTExpectNothingFor(t, a.r, time.Second)
	if acked.Load() {
		t.Fatal("the displaced member acknowledged a source that is another member's")
	}
	if o, now := rig.ownershipAt(1); now == at || *o.Owner != *other.Owner || o.Acquired {
		t.Fatalf("the displaced member wrote the ownership: %+v", o)
	}
}

// An owner that took its first send and went away does not keep the message from the group.
func TestAnAcquiredQoS1MessageIsHandedOver(t *testing.T) {
	rig := newTestElectionRig(t, "election-acquired", testElectionAckWait)
	a := rig.join("a", 1)
	rig.publish("m")
	a.receive(1, "m")
	if o := rig.ownership(1); o == nil || !o.Acquired || o.Owner.IDHash != getHash(a.id) {
		t.Fatalf("the sent message is owned by %+v", o)
	}
	a.c.Close()
	b := rig.join("b", 1)
	testMQTTSendPubAck(t, b.c, b.receive(1, "m"))
	rig.sourcesGone()
	if o := rig.ownership(1); !o.Acquired || o.Owner.IDHash != getHash(b.id) {
		t.Fatalf("the handed-over message is owned by %+v", o)
	}
}

// An ownership that cannot be read withholds its message and nothing else, and holds no identifier.
func TestAnUnreadableOwnershipCostsOnlyItsMessage(t *testing.T) {
	rig := newTestElectionRig(t, "election-unreadable", testElectionAckWait)
	var refused atomic.Int32
	bad := mqttSharedOwnershipSubject(mqttSharedGroupKey(rig.group, testElectionTopic), 1, 1)
	mqttTestOwnershipReadHook.Set(func(subj string) bool {
		if subj == bad {
			refused.Add(1)
			return true
		}
		return false
	})
	a := rig.join("a", 1)
	for _, m := range []string{"m1", "m2", "m3"} {
		rig.publish(m)
	}
	testMQTTSendPubAck(t, a.c, a.receive(1, "m2"))
	testMQTTSendPubAck(t, a.c, a.receive(1, "m3"))
	rig.until("every identifier is released", func() bool { return a.heldIdentifiers() == 0 })
	seen := refused.Load()
	rig.until("the withheld message is offered again", func() bool { return refused.Load() > seen })
	mqttTestOwnershipReadHook.Set(nil)
	testMQTTSendPubAck(t, a.c, a.receive(1, "m1"))
	rig.sourcesGone()
}

// A message published below QoS 2 takes no ownership record.
func TestOnlyQoS2PublishesAreElected(t *testing.T) {
	rig := newTestElectionRig(t, "election-qos1-pub", testElectionAckWait)
	a := rig.join("a", 1)
	testMQTTPublish(t, rig.pub, rig.pubR, 1, false, false, testElectionTopic, 9, []byte("m"))
	testMQTTSendPubAck(t, a.c, a.receive(1, "m"))
	rig.sourcesGone()
	if o := rig.ownership(1); o != nil {
		t.Fatalf("a message published at QoS 1 is owned by %+v", o)
	}
}
