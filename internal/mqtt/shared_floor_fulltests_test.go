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
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The ownerships of a group that never retires are removed once their sources are settled, and no writer
// that read its ownership or its floor before that is elected after it.

func (rig *testElectionRig) qkey() string { return mqttSharedGroupKey(rig.group, testElectionTopic) }

// plantOwnerships stores a final ownership for each source, as so many settled deliveries leave them.
func (rig *testElectionRig) plantOwnerships(seqs []uint64) {
	rig.t.Helper()
	as := rig.asm()
	sent := make([]mqttPendingStore, len(seqs))
	for i, seq := range seqs {
		body, err := json.Marshal(&mqttSharedOwnership{Epoch: as.sessStreamEpoch, Group: rig.qkey(), Inc: 1, Seq: seq, TS: 1})
		if err != nil {
			rig.t.Fatal(err)
		}
		sent[i] = as.jsa.submitStoreMsg(mqttSharedOwnershipSubject(rig.qkey(), 1, seq), 0, body)
	}
	for i := range sent {
		if _, err := sent[i].await(); err != nil {
			rig.t.Fatalf("planting the ownership of %d: %v", seqs[i], err)
		}
	}
}

// testSettledSources is enough sources for a pass to remove them, counting up from first by step.
func testSettledSources(first, step uint64) []uint64 {
	seqs := make([]uint64, mqttSharedSettledMin)
	for i := range seqs {
		seqs[i] = first + uint64(i)*step
	}
	return seqs
}

// electionRecords counts what stands of the group's incarnation: its ownerships and its floors.
func (rig *testElectionRig) electionRecords() (ownerships, floors int) {
	rig.t.Helper()
	floorFilter := strings.TrimSuffix(mqttSharedFloorSubject(rig.qkey(), 1, 0), "0") + "*"
	for i, filter := range []string{mqttSharedOwnershipIncFilter(rig.qkey(), 1), floorFilter} {
		subjs, complete, err := rig.asm().jsa.streamSubjectsComplete(mqttSessStreamName, filter)
		if err != nil || !complete {
			rig.t.Fatalf("listing %q: complete %v, %v", filter, complete, err)
		}
		if i == 0 {
			ownerships = len(subjs)
		} else {
			floors = len(subjs)
		}
	}
	return ownerships, floors
}

// passWindow moves $MQTT_msgs past the first window with messages of another topic.
func (rig *testElectionRig) passWindow() {
	rig.t.Helper()
	jsa := &rig.asm().jsa
	sent := make([]mqttPendingStore, mqttSharedOwnershipWindow)
	for i := range sent {
		sent[i] = jsa.submitStoreMsg(mqttStreamSubjectPrefix+"filler", 0, []byte("x"))
	}
	var last uint64
	for i := range sent {
		resp, err := sent[i].await()
		if err != nil {
			rig.t.Fatalf("filling the window: %v", err)
		}
		last = max(last, resp.Sequence)
	}
	if last < mqttSharedOwnershipWindow {
		rig.t.Fatalf("fixture: the stream stands at %d, inside the first window", last)
	}
}

func (rig *testElectionRig) ackFloor() uint64 {
	rig.t.Helper()
	ci, err := rig.asm().jsa.lookupConsumer(mqttStreamName, mqttSharedConsumerDurablePrefix+rig.qkey()+"_"+mqttSharedIncToken(1))
	if err != nil {
		rig.t.Fatalf("reading the group's consumer: %v", err)
	}
	return ci.AckFloor.Stream
}

// settleWindow lets the group settle its whole first window: m takes one more message, above it. That one
// is elected as well, so a stalled member it was offered to first does not deliver it again.
func (rig *testElectionRig) settleWindow(m *testElectionMember) {
	rig.t.Helper()
	rig.passWindow()
	rig.publish("mark")
	flags, pi, _ := testMQTTReadPubV5Raw(rig.t, m.r, testElectionTopic, []byte("mark"))
	switch flags & mqttPacketFlagMask >> 1 {
	case 1:
		testMQTTSendPubAck(rig.t, m.c, pi)
	case 2:
		m.complete(pi)
	}
	rig.until("the ack floor passes the first window", func() bool { return rig.ackFloor() >= mqttSharedOwnershipWindow-1 })
}

// sweepAged runs two group sweeps whose readings of the ack floor lie one sweep interval apart.
func (rig *testElectionRig) sweepAged() {
	rig.t.Helper()
	as := rig.asm()
	as.mu.Lock()
	delete(as.sharedAckFloorRead, rig.qkey())
	as.mu.Unlock()
	as.sweepSharedGroupRetirements(rig.s)
	as.mu.Lock()
	r, ok := as.sharedAckFloorRead[rig.qkey()]
	r.at = r.at.Add(-mqttSessionExpirySweepInterval())
	as.sharedAckFloorRead[rig.qkey()] = r
	as.mu.Unlock()
	if !ok {
		rig.t.Fatal("the sweep read no ack floor for the group")
	}
	as.sweepSharedGroupRetirements(rig.s)
}

// removeFirstOwnership settles the first window and requires the ownership of source 1 to go.
func (rig *testElectionRig) removeFirstOwnership(m *testElectionMember) {
	rig.t.Helper()
	if rig.ownership(1) == nil {
		rig.t.Fatal("fixture: source 1 has no ownership to remove")
	}
	rig.plantOwnerships(testSettledSources(2, 1))
	rig.settleWindow(m)
	rig.sweepAged()
	if o := rig.ownership(1); o != nil {
		rig.t.Fatalf("the settled source keeps its ownership %+v", o)
	}
}

// An admission that passed every check and stalls before the store compares it elects nobody once its
// message was delivered by another member, settled, and its ownership removed.
func TestAStalledAdmissionLosesAfterItsOwnershipWasRemoved(t *testing.T) {
	for _, qos := range []byte{1, 2} {
		t.Run(fmt.Sprintf("QoS %d", qos), func(t *testing.T) {
			rig := newTestElectionRig(t, fmt.Sprintf("floor-stalled-%d", qos), testElectionAckWait)
			a := rig.join("a", qos)
			reached, release := pauseFirstElection(a.sess().jsa, nil)
			rig.publish("m")
			rig.wait(reached, "the first member is about to be elected")
			b := rig.join("b", 2) // whose elections are final, so nothing queued at the first member is handed to it
			b.complete(b.receive(2, "m"))
			rig.sourcesGone()
			rig.removeFirstOwnership(b)
			close(release)
			rig.until("the stalled delivery is given up", func() bool { return a.heldIdentifiers() == 0 })
			testMQTTExpectNothingFor(t, a.r, time.Second)
			if o := rig.ownership(1); o != nil {
				t.Fatalf("the settled message was elected again: %+v", o)
			}
			rig.nothingStored(a)
		})
	}
}

// A QoS 0 sender that stalls before either of its two writes sends nothing after its message was settled
// and its ownership removed. The ownership its first write leaves then goes with a later sweep, although
// the group settled nothing more.
func TestAStalledQoS0SenderLosesAfterTheOwnershipWasRemoved(t *testing.T) {
	for _, site := range []string{"qos0", "qos0-confirm"} {
		t.Run(site, func(t *testing.T) {
			rig := newTestElectionRig(t, "floor-"+site, testElectionAckWait)
			reached, release := rig.pauseFirst(site)
			a := rig.join("a", 0)
			rig.publish("m")
			rig.wait(reached, "the first member is about to write its election")
			b := rig.join("b", 0)
			if site == "qos0" {
				b.receive(0, "m")
			}
			rig.sourcesGone()
			rig.removeFirstOwnership(b)
			close(release)
			testMQTTExpectNothingFor(t, a.r, time.Second)
			testMQTTExpectNothingFor(t, b.r, 200*time.Millisecond)
			if site != "qos0" {
				return
			}
			if rig.ownership(1) == nil {
				t.Fatal("fixture: the stalled first write left no ownership")
			}
			rig.plantOwnerships(testSettledSources(2, 1))
			rig.sweepAged()
			if o := rig.ownership(1); o != nil {
				t.Fatalf("the ownership written below the floors was never swept: %+v", o)
			}
		})
	}
}

// A floor that moves between the two writes of a QoS 0 election and stays below its source costs nothing:
// the election is confirmed against the floor that stands now.
func TestAQoS0ElectionOutlastsAFloorBelowIt(t *testing.T) {
	rig := newTestElectionRig(t, "floor-below-qos0", time.Minute)
	reached, release := rig.pauseFirst("qos0-confirm")
	a := rig.join("a", 0)
	rig.passWindow()
	rig.publish("m")
	rig.wait(reached, "the member is about to confirm its election")
	as := rig.asm()
	if err := as.jsa.raiseSharedFloors(as.sessStreamEpoch, rig.qkey(), 1, mqttSharedOwnershipWindow-1); err != nil {
		t.Fatal(err)
	}
	close(release)
	a.receive(0, "m")
	rig.sourcesGone()
}

// A message a QoS 1 member took and did not acknowledge is handed over to a QoS 0 member, whose election
// is final.
func TestAQoS1MessageIsHandedOverAtQoS0(t *testing.T) {
	rig := newTestElectionRig(t, "floor-handover-qos0", testElectionAckWait)
	a := rig.join("a", 1)
	rig.publish("m")
	a.receive(1, "m")
	a.c.Close()
	b := rig.join("b", 0)
	b.receive(0, "m")
	rig.sourcesGone()
	if o := rig.ownership(1); o == nil || o.QoS != 0 || o.Owner != nil {
		t.Fatalf("the handed-over message is owned by %+v", o)
	}
}

// A message no member acknowledged keeps every ownership above it, and they go once it is settled.
func TestAnUnacknowledgedMessageKeepsTheOwnershipsAboveIt(t *testing.T) {
	rig := newTestElectionRig(t, "floor-lag", time.Minute)
	a := rig.join("a", 1)
	rig.publish("m")
	pi := a.receive(1, "m")
	rig.plantOwnerships(testSettledSources(2, 1))
	rig.passWindow()
	testMQTTPublish(t, rig.pub, rig.pubR, 1, false, false, testElectionTopic, 999, []byte("mark"))
	_, mark, _ := testMQTTReadPubV5Raw(t, a.r, testElectionTopic, []byte("mark"))
	testMQTTSendPubAck(t, a.c, mark)
	rig.sweepAged()
	if n, floors := rig.electionRecords(); n != mqttSharedSettledMin+1 || floors != 0 {
		t.Fatalf("with its first message unacknowledged the group keeps %d ownerships and %d floors", n, floors)
	}
	testMQTTSendPubAck(t, a.c, pi)
	rig.until("the ack floor passes the first window", func() bool { return rig.ackFloor() >= mqttSharedOwnershipWindow-1 })
	rig.sweepAged()
	if n, floors := rig.electionRecords(); n != 0 || floors != mqttSharedFloorShards {
		t.Fatalf("the settled group keeps %d ownerships and %d floors", n, floors)
	}
}

// A message whose sequence lies at or below its group's floor, without an ownership, is neither delivered
// nor acknowledged: a power loss can issue a settled sequence again, to a message nobody has seen.
func TestAMessageBelowTheFloorIsWithheld(t *testing.T) {
	rig := newTestElectionRig(t, "floor-withheld", testElectionAckWait)
	var acked atomic.Bool
	a := rig.join("a", 2)
	mqttTestSourceAckDropHook.Set(func(reply string) bool {
		if dur, _, _, _ := mqttSourceAckScope(reply); strings.Contains(dur, rig.qkey()) {
			acked.Store(true)
		}
		return false
	})
	as := rig.asm()
	if err := as.jsa.raiseSharedFloors(as.sessStreamEpoch, rig.qkey(), 1, mqttSharedOwnershipWindow-1); err != nil {
		t.Fatal(err)
	}
	rig.publish("m")
	testMQTTExpectNothingFor(t, a.r, 3*testElectionAckWait)
	if o := rig.ownership(1); acked.Load() || o != nil || a.heldIdentifiers() != 0 {
		t.Fatalf("the withheld message was acknowledged=%v, is owned by %+v and holds %d identifiers", acked.Load(), o, a.heldIdentifiers())
	}
}

// testElectInOneBatch elects each source at QoS 2 as an admission does: a fenced exchange and an ownership.
func testElectInOneBatch(t *testing.T, jsa *mqttJSA, epoch, gen string, srcs []mqttElectionSource, reads []mqttOwnershipRead) error {
	t.Helper()
	id, n := mqttNewInflightNonce(), 2*len(srcs)
	msgs := make([]mqttBatchMsg, n)
	for i, s := range srcs {
		x := &mqttOutboundExchange{Gen: gen, Nonce: mqttNewInflightNonce(), QoS: 2}
		dep := &mqttAdmitShared{Acq: mqttSharedAcqRef{Group: s.group, Inc: s.inc},
			Election: &mqttSharedElection{Seq: s.seq, TS: s.ts, Expect: reads[i].seq, Floor: reads[i].floor}}
		own, err := mqttElectionMember(epoch, getHash("elector"), dep, x)
		if err != nil {
			t.Errorf("composing the election of source %d: %v", s.seq, err)
			return err
		}
		m1, h1 := mqttFrameFencedWrite(dep.electionFence(), []byte("{}"), id, i+1, false)
		at := len(srcs) + i
		m2, h2 := mqttFrameBatchWrite(own.expect, own.body, id, at+1, at+1 == n)
		msgs[i] = mqttBatchMsg{subj: mqttExchangeSubject(getHash("elector"), gen, x.Nonce), hdr: h1, msg: m1}
		msgs[at] = mqttBatchMsg{subj: own.subj, hdr: h2, msg: m2}
	}
	_, err := jsa.sendTransitionBatch(msgs, id, n, "test")
	return err
}

// Deliveries of one batch whose sources share a shard expect one floor, absent or standing, and the store
// takes them together. Once that floor moved it takes neither.
func TestElectionsOfOneBatchShareAFloor(t *testing.T) {
	rig := newTestElectionRig(t, "floor-one-batch", time.Minute)
	as := rig.asm()
	jsa, epoch, gen := &as.jsa, as.sessStreamEpoch, mqttNewSessGen()
	const shard = 5
	pair := func(first uint64) []mqttElectionSource {
		return []mqttElectionSource{
			{group: rig.qkey(), inc: 1, seq: first + shard, ts: testSettledTS},
			{group: rig.qkey(), inc: 1, seq: first + shard + mqttSharedFloorShards, ts: testSettledTS},
		}
	}
	for window := uint64(0); window < 2; window++ {
		srcs := pair(window * mqttSharedOwnershipWindow)
		reads := jsa.loadSharedElections(epoch, srcs)
		if standing := reads[0].floor != 0; standing != (window > 0) || reads[0].floor != reads[1].floor {
			t.Fatalf("fixture: window %d reads floors at %d and %d", window, reads[0].floor, reads[1].floor)
		}
		if err := testElectInOneBatch(t, jsa, epoch, gen, srcs, reads); err != nil {
			t.Fatalf("two sources on one floor in window %d: %v", window, err)
		}
		for i, r := range jsa.loadSharedElections(epoch, srcs) {
			if r.o == nil {
				t.Fatalf("source %d has no owner: %+v", srcs[i].seq, r)
			}
		}
		late := pair((window + 1) * mqttSharedOwnershipWindow)
		stale := jsa.loadSharedElections(epoch, late)
		if err := jsa.raiseSharedFloorBurst(epoch, rig.qkey(), 1, (window+1)*mqttSharedOwnershipWindow-1, []uint64{shard}); err != nil {
			t.Fatal(err)
		}
		if err := testElectInOneBatch(t, jsa, epoch, gen, late, stale); !mqttIsStaleExpectation(err) {
			t.Fatalf("two sources on a floor that moved: %v, want a stale expectation", err)
		}
	}
}

// Every elector of one source that read it unowned, at QoS 0 and in a batch, against the raising of the
// floors and the removal of what they cover: one of them is elected, before or after the removal.
func TestConcurrentElectorsNeverShareASettledSource(t *testing.T) {
	const rounds, sources, late = 3, 32, 3
	rig := newTestElectionRig(t, "floor-electors", time.Minute)
	as := rig.asm()
	sess := testMQTTGetClient(t, rig.s, rig.group+"-pub").mqtt.sess
	jsa, epoch, gen := &as.jsa, as.sessStreamEpoch, mqttNewSessGen()

	elect := func(s mqttElectionSource, read mqttOwnershipRead) error {
		if s.seq%2 == 0 {
			return sess.electAtQoS0(s, &mqttSharedElection{Seq: s.seq, TS: s.ts, Expect: read.seq, Floor: read.floor})
		}
		return testElectInOneBatch(t, jsa, epoch, gen, []mqttElectionSource{s}, []mqttOwnershipRead{read})
	}
	for round := uint64(0); round < rounds; round++ {
		first, through := round*mqttSharedOwnershipWindow+1, (round+1)*mqttSharedOwnershipWindow-1
		srcs := make([]mqttElectionSource, sources)
		for i := range srcs {
			srcs[i] = mqttElectionSource{group: rig.qkey(), inc: 1, seq: first + uint64(i), ts: testSettledTS}
		}
		stale := jsa.loadSharedElections(epoch, srcs)
		var elected [sources]atomic.Int32
		for i, s := range srcs {
			if stale[i].verdict() != mqttElectionOpen {
				t.Fatalf("fixture: source %d reads %+v", s.seq, stale[i])
			}
			if err := elect(s, stale[i]); err != nil {
				t.Fatalf("the first election of source %d: %v", s.seq, err)
			}
			elected[i].Add(1)
		}
		rig.plantOwnerships(testSettledSources(first+sources, 1))
		var wg sync.WaitGroup
		for i, s := range srcs {
			for range late {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for read := stale[i]; read.verdict() == mqttElectionOpen; {
						time.Sleep(time.Duration(rand.Int63n(int64(400 * time.Millisecond))))
						if err := elect(s, read); err == nil {
							elected[i].Add(1)
							return
						}
						read = jsa.loadSharedElections(epoch, srcs[i:i+1])[0]
					}
				}()
			}
		}
		if n, err := jsa.removeSettledOwnerships(epoch, rig.qkey(), 1, through); err != nil || n == 0 {
			t.Errorf("round %d removed %d windows: %v", round, n, err)
		}
		// Those that still hold their first reading, after everything is gone.
		for i, s := range srcs {
			if err := elect(s, stale[i]); err == nil {
				elected[i].Add(1)
			}
		}
		wg.Wait()
		for i, s := range srcs {
			if n := elected[i].Load(); n != 1 {
				t.Errorf("source %d was elected %d times", s.seq, n)
			}
		}
	}
}

// testSettledTS is the store timestamp of sources no message stands for.
const testSettledTS = int64(1_700_000_000_000_000_000)

// A floor is never lowered: not by a sweep that starts later with an older end, and not by the repeat of a
// write that lost to a sweep that went further.
func TestAFloorIsNeverLowered(t *testing.T) {
	const w = mqttSharedOwnershipWindow
	rig := newTestElectionRig(t, "floor-monotone", time.Minute)
	as := rig.asm()
	jsa, epoch := &as.jsa, as.sessStreamEpoch
	t.Cleanup(func() { mqttTestStoreMsgHookV.Store(nil) })
	contended := mqttSharedFloorSubject(rig.qkey(), 1, 5)
	raise := func(through uint64) {
		t.Helper()
		if err := jsa.raiseSharedFloors(epoch, rig.qkey(), 1, through); err != nil {
			t.Fatal(err)
		}
	}
	require := func(subj string, through uint64) {
		t.Helper()
		if f := jsa.loadSharedFloors(epoch, []string{subj})[0]; f.err != nil || f.through != through {
			t.Fatalf("the floor on %q reads %+v, want %d", subj, f, through)
		}
	}
	raise(w - 1)
	var overtaken atomic.Bool
	hook := func(subj string, _ int, _ []byte) error {
		if subj == contended && overtaken.CompareAndSwap(false, true) {
			if err := jsa.raiseSharedFloorBurst(epoch, rig.qkey(), 1, 3*w-1, []uint64{5}); err != nil {
				t.Errorf("the overtaking sweep: %v", err)
			}
		}
		return nil
	}
	mqttTestStoreMsgHookV.Store(&hook)
	raise(2*w - 1)
	mqttTestStoreMsgHookV.Store(nil)
	if !overtaken.Load() {
		t.Fatal("fixture: no sweep was overtaken")
	}
	require(contended, 3*w-1)
	require(mqttSharedFloorSubject(rig.qkey(), 1, 6), 2*w-1)
	raise(w - 1)
	require(contended, 3*w-1)
	require(mqttSharedFloorSubject(rig.qkey(), 1, 6), 2*w-1)
}

// Nothing is removed while one floor is not confirmed, and the pass after that finishes the work. The same
// holds for a purge without an answer and for a listing that did not reach its end.
func TestAnIncompletePassRemovesOnlyWhatItsFloorsCover(t *testing.T) {
	const through = mqttSharedOwnershipWindow - 1
	for _, tc := range []struct {
		name string
		// arm breaks one step of the next pass.
		arm func(jsa *mqttJSA, qkey string)
		// kept says that the broken pass may remove nothing.
		kept bool
	}{
		{"a floor that was not written", func(jsa *mqttJSA, qkey string) {
			hook := func(subj string, _ int, _ []byte) error {
				if subj == mqttSharedFloorSubject(qkey, 1, 1) {
					return errors.New("test: no answer")
				}
				return nil
			}
			mqttTestStoreMsgHookV.Store(&hook)
		}, true},
		{"a floor that cannot be read", func(jsa *mqttJSA, qkey string) {
			subj := mqttSharedFloorSubject(qkey, 1, 1)
			if _, err := jsa.storeMsg(subj, 0, []byte("{}")); err != nil {
				panic(err)
			}
		}, true},
		{"a listing without its end", func(jsa *mqttJSA, _ string) {
			obs := func(string, int) (mqttSubjectPage, error) { return mqttSubjectPage{}, errors.New("test: no answer") }
			jsa.exchangeSubjectsObs.Store(&obs)
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newTestElectionRig(t, "floor-incomplete", time.Minute)
			as := rig.asm()
			jsa := &as.jsa
			disarm := func() {
				mqttTestStoreMsgHookV.Store(nil)
				jsa.exchangeSubjectsObs.Store(nil)
			}
			t.Cleanup(disarm)
			rig.plantOwnerships(testSettledSources(1, 1))
			tc.arm(jsa, rig.qkey())
			if n, err := jsa.removeSettledOwnerships(as.sessStreamEpoch, rig.qkey(), 1, through); err == nil || n != 0 {
				t.Fatalf("the broken pass removed %d windows: %v", n, err)
			}
			disarm()
			if n, _ := rig.electionRecords(); n != mqttSharedSettledMin {
				t.Fatalf("the broken pass left %d ownerships of %d", n, mqttSharedSettledMin)
			}
			if tc.name == "a floor that cannot be read" {
				if err := jsa.purgeStream(mqttSessStreamName, mqttSharedFloorSubject(rig.qkey(), 1, 1), 0, false); err != nil {
					t.Fatal(err)
				}
			}
			if n, err := jsa.removeSettledOwnerships(as.sessStreamEpoch, rig.qkey(), 1, through); err != nil || n != 1 {
				t.Fatalf("the next pass removed %d windows: %v", n, err)
			}
			if n, floors := rig.electionRecords(); n != 0 || floors != mqttSharedFloorShards {
				t.Fatalf("the next pass left %d ownerships and %d floors", n, floors)
			}
		})
	}
}

// A pass removes every settled window it finds, however thinly the group's messages are spread, and none
// above the end. A group with fewer settled ownerships than floors keeps them, and gets no floors.
func TestAPassRemovesEverySettledWindow(t *testing.T) {
	const w = mqttSharedOwnershipWindow
	rig := newTestElectionRig(t, "floor-sparse", time.Minute)
	as := rig.asm()
	jsa, epoch := &as.jsa, as.sessStreamEpoch
	seqs := testSettledSources(1, w/3) // three to a window
	windows := seqs[len(seqs)-1]/w + 1
	above := []uint64{windows * w, (windows + 1) * w}
	rig.plantOwnerships(append(seqs[1:], above...))
	if n, err := jsa.removeSettledOwnerships(epoch, rig.qkey(), 1, windows*w-1); err != nil || n != 0 {
		t.Fatalf("one ownership short of a pass's work, it removed %d windows: %v", n, err)
	}
	if _, floors := rig.electionRecords(); floors != 0 {
		t.Fatalf("a pass without enough work raised %d floors", floors)
	}
	rig.plantOwnerships(seqs[:1])
	if n, err := jsa.removeSettledOwnerships(epoch, rig.qkey(), 1, windows*w-1); err != nil || uint64(n) != windows || windows < 256 {
		t.Fatalf("the pass removed %d windows of %d: %v", n, windows, err)
	}
	if n, _ := rig.electionRecords(); n != len(above) || rig.ownership(above[0]) == nil {
		t.Fatalf("%d ownerships stand, want the %d above the end", n, len(above))
	}
}

// The floors go with their incarnation, and so does one a paused sweep writes after that.
func TestFloorsGoWithTheirIncarnation(t *testing.T) {
	rig := newTestElectionRig(t, "floor-retired", time.Minute)
	a := rig.join("a", 1)
	as := rig.asm()
	raise := func() {
		t.Helper()
		if err := as.jsa.raiseSharedFloorBurst(as.sessStreamEpoch, rig.qkey(), 1, mqttSharedOwnershipWindow-1, []uint64{3, 4}); err != nil {
			t.Fatal(err)
		}
	}
	raise()
	a.leave()
	rig.until("the incarnation is retired", func() bool { return rig.disposition() == mqttSharedIncRetired })
	if _, floors := rig.electionRecords(); floors != 0 {
		t.Fatalf("the retired incarnation keeps %d floors", floors)
	}
	raise()
	as.sweepSharedGroupRetirements(rig.s)
	if _, floors := rig.electionRecords(); floors != 0 {
		t.Fatalf("the sweep left %d late floors", floors)
	}
}
