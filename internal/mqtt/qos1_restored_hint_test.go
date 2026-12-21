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
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// testHoldRestoredHints suppresses every restored allocation's redelivery hint for the test, for a
// fixture that needs a restored delivery to stay unsent on its binding until AckWait (the hint would
// bring its re-offer at once, qos1_restore.go).
func testHoldRestoredHints(t *testing.T) {
	t.Helper()
	mqttTestRestoredHintHook.Set(func(*mqttSession, string) bool { return false })
	t.Cleanup(func() { mqttTestRestoredHintHook.Set(nil) })
}

// testHintLog records every claimed hint subject, in order, and lets them through.
type testHintLog struct {
	mu    sync.Mutex
	subjs []string
}

func testRecordRestoredHints(t *testing.T) *testHintLog {
	t.Helper()
	l := &testHintLog{}
	mqttTestRestoredHintHook.Set(func(_ *mqttSession, subj string) bool {
		l.mu.Lock()
		l.subjs = append(l.subjs, subj)
		l.mu.Unlock()
		return true
	})
	t.Cleanup(func() { mqttTestRestoredHintHook.Set(nil) })
	return l
}

func (l *testHintLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.subjs...)
}

// testHintPrompt bounds a restored delivery's redelivery on its new binding: far below the 30-second
// AckWait the witnesses run with, so only the hint can meet it.
const testHintPrompt = 5 * time.Second

// testHintAckWait is the source consumers' AckWait in the redelivery witnesses.
const testHintAckWait = 30 * time.Second

// testHintEntry waits until sess's checkpoint names an open entry at p carrying a delivery sequence,
// and returns that sequence.
func testHintEntry(t *testing.T, sess *mqttSession, p uint16) uint64 {
	t.Helper()
	var r uint64
	testQoS1FastWaitCheckpoint(t, sess, func(ck *mqttQoS1Checkpoint) bool {
		for _, e := range ck.E {
			if e.P == p && e.D == mqttQoS1CkOpen && e.R != 0 {
				r = e.R
				return true
			}
		}
		return false
	})
	return r
}

// testHintReadRedelivery reads the next PUBLISH, which must be payload's redelivery at identifier p
// with DUP set, within testHintPrompt of since.
func testHintReadRedelivery(t *testing.T, r *mqttReader, topic, payload string, p uint16, since time.Time) {
	t.Helper()
	flags, got := testFastReadPublishHeaderV5(t, r, topic, []byte(payload))
	if el := time.Since(since); el > testHintPrompt {
		t.Fatalf("%s was redelivered %v after the resume, past %v: it waited for its AckWait", payload, el, testHintPrompt)
	}
	if got != p || flags&mqttPubFlagDup == 0 {
		t.Fatalf("%s came at %d dup=%v, want its original identifier %d with DUP", payload, got, flags&mqttPubFlagDup != 0, p)
	}
}

// testHintReadFirst reads the next PUBLISH, which must be payload's first transmission (DUP clear).
func testHintReadFirst(t *testing.T, r *mqttReader, topic, payload string) uint16 {
	t.Helper()
	flags, got := testFastReadPublishHeaderV5(t, r, topic, []byte(payload))
	if flags&mqttPubFlagDup != 0 {
		t.Fatalf("%s's first transmission carried DUP", payload)
	}
	return got
}

// testHintConnect connects id as an MQTT 5 client with a long session and Receive Maximum rm (and
// Maximum Packet Size maxPacket when nonzero), and returns whether a session was present.
func testHintConnect(t *testing.T, o *Options, id string, rm uint16, maxPacket uint32) (net.Conn, *mqttReader, bool) {
	t.Helper()
	pw := newMQTTWriter(0)
	pw.WriteByte(mqttPropSessionExpiry)
	pw.WriteUint32(3600)
	pw.WriteByte(mqttPropReceiveMaximum)
	pw.WriteUint16(rm)
	if maxPacket != 0 {
		pw.WriteByte(mqttPropMaxPacketSize)
		pw.WriteUint32(maxPacket)
	}
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, props: pw.Bytes()}, o.MQTT.Host, o.MQTT.Port)
	present, rc, _ := testMQTTReadConnAckV5(t, r)
	if rc != mqttReasonSuccess {
		t.Fatalf("CONNACK reason %#x", rc)
	}
	return c, r, present
}

// testHintPublisher connects a clean publisher to o.
func testHintPublisher(t *testing.T, o *Options, id string) (net.Conn, *mqttReader) {
	t.Helper()
	pc, pr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id + "-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, pr)
	return pc, pr
}

// testHintSettled waits until dur's consumer has nothing pending acknowledgement.
func testHintSettled(t *testing.T, s *Server, dur string) {
	t.Helper()
	nc, js := testRecoveryJS(t, s)
	defer nc.Close()
	testHintSettledJS(t, js, dur)
}

func testHintSettledJS(t *testing.T, js nats.JetStreamContext, dur string) {
	t.Helper()
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		ci, err := js.ConsumerInfo(mqttStreamName, dur)
		if err != nil {
			return err
		}
		if ci.NumAckPending != 0 {
			return fmt.Errorf("%d deliveries still pending acknowledgement", ci.NumAckPending)
		}
		return nil
	})
}

// TestRestoredDeliveryIsRedeliveredAtOnceAfterARestart (W2): a delivery the client left
// unanswered is restored by a resume after an abrupt broker restart, with no memory of the
// predecessor: its checkpoint entry's delivery sequence brings its re-offer at once, under its
// original identifier with DUP, ahead of a later first delivery, instead of after AckWait; the
// resend keeps the recorded sequence, and both settle.
func TestRestoredDeliveryIsRedeliveredAtOnceAfterARestart(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = testHintAckWait
	s := testMQTTRunServer(t, o)
	defer func() { testMQTTShutdownServer(s) }()
	const id, topic = "rh-restart", "rh/restart"
	c, r, _ := testHintConnect(t, o, id, 10, 0)
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: topic, opts: 1}})
	pc, pr := testHintPublisher(t, o, id)
	testMQTTPubV5Props(t, pc, pr, 1, false, 1, topic, []byte("X"), nil)
	p := testHintReadFirst(t, r, topic, "X")
	sess := testMQTTResidentSession(t, s, id)
	dur := testOnlyConsumerDurable(t, sess)
	rx := testHintEntry(t, sess, p)
	pc.Close()
	// Abrupt: the subscriber sends no DISCONNECT; the shutdown cuts its connection.
	s = testRestartPreservingStore(t, s, o)
	c2, r2, present := testHintConnect(t, o, id, 10, 0)
	defer c2.Close()
	if !present {
		t.Fatal("fixture: no session after the restart")
	}
	resumed := time.Now()
	testHintReadRedelivery(t, r2, topic, "X", p, resumed)
	// The resend's frame keeps the entry's recorded sequence (the first frame's), not the re-offer's.
	if got := testHintEntry(t, testMQTTResidentSession(t, s, id), p); got != rx {
		t.Fatalf("after the resend the entry records delivery %d, want the first frame's %d", got, rx)
	}
	pc2, pr2 := testHintPublisher(t, o, id)
	defer pc2.Close()
	testMQTTPubV5Props(t, pc2, pr2, 1, false, 2, topic, []byte("Y"), nil)
	py := testHintReadFirst(t, r2, topic, "Y")
	testMQTTSendPIPacket(mqttPacketPubAck, t, c2, p)
	testMQTTSendPIPacket(mqttPacketPubAck, t, c2, py)
	testHintSettled(t, s, dur)
}

// testHintCluster is three JetStream nodes and n MQTT brokers on them, every source consumer created
// with testHintAckWait.
func testHintCluster(t *testing.T, n int) []*testClusterBroker {
	t.Helper()
	testSkipUnlessClusterFailover(t)
	c := testNewJetStreamCluster(t, 3)
	ackWait := func(o *Options) { o.MQTT.AckWait = testHintAckWait }
	out := make([]*testClusterBroker, n)
	for i := range out {
		out[i] = c.startBroker(t, i, ackWait)
	}
	c.waitStreamCurrent(t, testGlobalAccount, mqttSessStreamName)
	return out
}

// testHintDeliverUnanswered subscribes id on a with Receive Maximum 10, publishes payloads, reads
// each on a without answering, and waits until a's checkpoint records each with its delivery
// sequence. It returns the connection (still open), the identifiers in order and the durable.
func testHintDeliverUnanswered(t *testing.T, a *testClusterBroker, id, topic string, payloads ...string) (net.Conn, []uint16, string) {
	t.Helper()
	ca, ra, _ := testHintConnect(t, a.opts, id, 10, 0)
	testMQTTSubV5(t, ca, ra, 1, []mqttV5SubFilter{{topic: topic, opts: 1}})
	pc, pr := testHintPublisher(t, a.opts, id)
	defer pc.Close()
	var pis []uint16
	for i, pl := range payloads {
		testMQTTPubV5Props(t, pc, pr, 1, false, uint16(i+1), topic, []byte(pl), nil)
		pis = append(pis, testHintReadFirst(t, ra, topic, pl))
	}
	sa := testMQTTResidentSession(t, a.s, id)
	for _, p := range pis {
		testHintEntry(t, sa, p)
	}
	return ca, pis, testOnlyConsumerDurable(t, sa)
}

// TestRestoredDeliveryIsRedeliveredAtOnceOnATakeover (W1): a client with a delivery X unanswered on
// broker A is taken over by the same client ID on broker B, whose session object starts empty: B
// restores X from A's checkpoint and its recorded delivery sequence brings X's re-offer at once, under
// its original identifier with DUP, then a later message Y as a first transmission; both settle. Before
// the hint, B sent nothing until X's AckWait.
func TestRestoredDeliveryIsRedeliveredAtOnceOnATakeover(t *testing.T) {
	br := testHintCluster(t, 2)
	a, b := br[0], br[1]
	const id, topic = "rh-takeover", "rh/takeover"
	ca, pis, dur := testHintDeliverUnanswered(t, a, id, topic, "X")
	defer ca.Close()
	cb, rb, present := testHintConnect(t, b.opts, id, 10, 0) // A's connection is still open: a live takeover
	defer cb.Close()
	if !present {
		t.Fatal("fixture: no session on B")
	}
	testHintReadRedelivery(t, rb, topic, "X", pis[0], time.Now())
	pc, pr := testHintPublisher(t, b.opts, id)
	defer pc.Close()
	testMQTTPubV5Props(t, pc, pr, 1, false, 2, topic, []byte("Y"), nil)
	py := testHintReadFirst(t, rb, topic, "Y")
	testMQTTSendPIPacket(mqttPacketPubAck, t, cb, pis[0])
	testMQTTSendPIPacket(mqttPacketPubAck, t, cb, py)
	js, err := b.nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	testHintSettledJS(t, js, dur)
}

// TestRestoredHintsReplayWithinTheReceiveMaximum (W4): two restored deliveries and a Receive Maximum
// of 1 on the taking-over binding: the first is redelivered at once, the second is not sent while the
// first holds the only unit, and the first's PUBACK brings the second's re-offer at once, not at
// AckWait.
func TestRestoredHintsReplayWithinTheReceiveMaximum(t *testing.T) {
	br := testHintCluster(t, 2)
	a, b := br[0], br[1]
	const id, topic = "rh-rm1", "rh/rm1"
	ca, pis, dur := testHintDeliverUnanswered(t, a, id, topic, "X1", "X2")
	defer ca.Close()
	cb, rb, present := testHintConnect(t, b.opts, id, 1, 0)
	defer cb.Close()
	if !present {
		t.Fatal("fixture: no session on B")
	}
	testHintReadRedelivery(t, rb, topic, "X1", pis[0], time.Now())
	testMQTTExpectNothingFor(t, rb, 1500*time.Millisecond) // X2 never while X1 holds the only unit
	testMQTTSendPIPacket(mqttPacketPubAck, t, cb, pis[0])
	testHintReadRedelivery(t, rb, topic, "X2", pis[1], time.Now())
	testMQTTSendPIPacket(mqttPacketPubAck, t, cb, pis[1])
	js, err := b.nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	testHintSettledJS(t, js, dur)
}

// TestARefusedRestoredDeliveryKeepsItsHintForTheNextResume (W3): B restores X but cannot carry it (its
// Maximum Packet Size refuses the frame), so X stays owed; B's own checkpoint, once landed, still
// records X's delivery sequence from the restored allocation, and a resume on C redelivers X at once.
func TestARefusedRestoredDeliveryKeepsItsHintForTheNextResume(t *testing.T) {
	br := testHintCluster(t, 3)
	a, b, cc := br[0], br[1], br[2]
	const id, topic = "rh-second", "rh/second"
	big := string(make([]byte, 512))
	ca, pis, _ := testHintDeliverUnanswered(t, a, id, topic, big)
	defer ca.Close()
	p := pis[0]
	cb, _, present := testHintConnect(t, b.opts, id, 10, 128)
	defer cb.Close()
	if !present {
		t.Fatal("fixture: no session on B")
	}
	sb := testMQTTResidentSession(t, b.s, id)
	// B's landed checkpoint is its own snapshot (whatever it needed to rewrite), and it names X with
	// the delivery sequence A recorded.
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		sb.mu.Lock()
		gen := sb.gen
		snap := sb.fastCkSnapshotLocked()
		w := sb.fastCkWriterLocked()
		dirty := w.dirty
		sb.mu.Unlock()
		ck, err := sb.jsa.loadQoS1Checkpoint(sb.idHash, gen)
		if err != nil {
			return err
		}
		if dirty || !mqttQoS1CkEntriesEqual(ck.Body.E, snap) {
			return fmt.Errorf("B's snapshot %+v has not landed (stored %+v, dirty %v)", snap, ck.Body.E, dirty)
		}
		return nil
	})
	sb.mu.Lock()
	gen := sb.gen
	sb.mu.Unlock()
	ck, err := sb.jsa.loadQoS1Checkpoint(sb.idHash, gen)
	if err != nil {
		t.Fatal(err)
	}
	var rx uint64
	for _, e := range ck.Body.E {
		if e.P == p && e.D == mqttQoS1CkOpen {
			rx = e.R
		}
	}
	if rx == 0 {
		t.Fatalf("B's landed checkpoint lost X's delivery sequence: %+v", ck.Body.E)
	}
	// The route: B's re-offer of X reached its callback and was refused at B's packet size.
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		sb.mu.Lock()
		defer sb.mu.Unlock()
		if e := sb.pendingPublish[p]; e == nil || e.fast == nil || !e.fast.refusedHere || e.fast.consumedHere() {
			return fmt.Errorf("fixture: X at %d is not refused unsent on B: %+v", p, e)
		}
		return nil
	})
	cc2, rc, present := testHintConnect(t, cc.opts, id, 10, 0)
	defer cc2.Close()
	if !present {
		t.Fatal("fixture: no session on C")
	}
	testHintReadRedelivery(t, rc, topic, big, p, time.Now())
	testMQTTSendPIPacket(mqttPacketPubAck, t, cc2, p)
}

// testHintRig is a session whose n deliveries were left unanswered and then restored by a
// same-process resume with every hint held (claimed and suppressed), so each restored allocation
// stands installed, unsent here and disarmed, with this binding's replay done. A witness arms,
// blocks or reaps them as its case needs and drives the hint's paths directly.
type testHintRig struct {
	t      *testing.T
	s      *Server
	o      *Options
	id     string
	topic  string
	c      net.Conn
	r      *mqttReader
	sess   *mqttSession
	client *client
	dur    string
	pis    []uint16
	seqs   []uint64
	log    *testHintLog
	nc     *nats.Conn
	js     nats.JetStreamContext
	naks   chan uint64 // the stream sequence of every NAK published on the durable's ack subjects
}

func newTestHintRig(t *testing.T, id string, rm uint16, n int) *testHintRig {
	t.Helper()
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Minute
	s := testMQTTRunServer(t, o)
	t.Cleanup(func() { testMQTTShutdownServer(s) })
	h := &testHintRig{t: t, s: s, o: o, id: id, topic: "rh/" + id}
	c1, r1, _ := testHintConnect(t, o, id, 64, 0)
	testMQTTSubV5(t, c1, r1, 1, []mqttV5SubFilter{{topic: h.topic, opts: 1}})
	pc, pr := testHintPublisher(t, o, id)
	defer pc.Close()
	for i := 0; i < n; i++ {
		testMQTTPubV5Props(t, pc, pr, 1, false, uint16(i+1), h.topic, []byte(fmt.Sprintf("X%d", i+1)), nil)
		h.pis = append(h.pis, testHintReadFirst(t, r1, h.topic, fmt.Sprintf("X%d", i+1)))
	}
	sess := testMQTTResidentSession(t, s, id)
	for _, p := range h.pis {
		testHintEntry(t, sess, p)
	}
	h.dur = testOnlyConsumerDurable(t, sess)
	sess.mu.Lock()
	for _, p := range h.pis {
		h.seqs = append(h.seqs, sess.pendingPublish[p].sseq)
	}
	sess.mu.Unlock()
	testHoldRestoredHints(t)
	c1.Close()
	h.c, h.r, _ = testHintConnect(t, o, id, rm, 0)
	t.Cleanup(func() { h.c.Close() })
	h.sess = testMQTTResidentSession(t, s, id)
	h.client = testMQTTGetClient(t, s, id)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		h.sess.mu.Lock()
		defer h.sess.mu.Unlock()
		for i, p := range h.pis {
			e := h.sess.pendingPublish[p]
			if !mqttRestoredUntransmitted(e) || e.sseq != h.seqs[i] || !h.sess.restoredHintsReady {
				return fmt.Errorf("fixture: X%d at %d is not restored and replayed: %+v", i+1, p, e)
			}
		}
		return nil
	})
	// What the held replay left armed (beyond its Receive Maximum) starts disarmed too.
	h.locked(func(sess *mqttSession) {
		for i, p := range h.pis {
			h.entry(i).fast.hintArmed = false
			delete(sess.fastHintPIs, p)
		}
	})
	h.log = testRecordRestoredHints(t) // from here every claim is recorded, and let through
	h.nc, h.js = testRecoveryJS(t, s)
	t.Cleanup(h.nc.Close)
	h.naks = make(chan uint64, 64)
	sub, err := h.nc.Subscribe("$JS.ACK.>", func(m *nats.Msg) {
		if string(m.Data) == "-NAK" {
			if sseq, _, _, _, _ := ackReplyInfo(m.Subject); sseq != 0 {
				h.naks <- sseq
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	// The subscription reaches the server before the rig is used, so its first NAK is not missed.
	if err := h.nc.Flush(); err != nil {
		t.Fatal(err)
	}
	return h
}

// locked runs f under the session lock.
func (h *testHintRig) locked(f func(sess *mqttSession)) {
	h.sess.mu.Lock()
	defer h.sess.mu.Unlock()
	f(h.sess)
}

// entry is X(i+1)'s resident allocation. Session lock held.
func (h *testHintRig) entry(i int) *mqttPending { return h.sess.pendingPublish[h.pis[i]] }

// arm arms X(i+1) for each i. Session lock held.
func (h *testHintRig) arm(is ...int) {
	for _, i := range is {
		h.sess.armRestoredHintLocked(h.pis[i], h.entry(i))
	}
}

// replay runs this binding's initial replay again, from not ready.
func (h *testHintRig) replay() {
	h.locked(func(sess *mqttSession) { sess.restoredHintsReady = false })
	h.sess.resendPendingRedelivery(h.client, nil, nil)
}

// claimed is the stream sequences whose hints were claimed so far.
func (h *testHintRig) claimed() []uint64 {
	var out []uint64
	for _, s := range h.log.all() {
		sseq, _, _, _, _ := ackReplyInfo(s)
		out = append(out, sseq)
	}
	return out
}

// noNakFor fails if any NAK of the durable's sources arrives within d.
func (h *testHintRig) noNakFor(d time.Duration, why string) {
	h.t.Helper()
	select {
	case sseq := <-h.naks:
		h.t.Fatalf("%s: a NAK of source %d went out", why, sseq)
	case <-time.After(d):
	}
}

// nak waits for the next NAK and requires it to name sseq.
func (h *testHintRig) nak(sseq uint64, why string) {
	h.t.Helper()
	select {
	case got := <-h.naks:
		if got != sseq {
			h.t.Fatalf("%s: a NAK of source %d went out, want %d", why, got, sseq)
		}
	case <-time.After(testHintPrompt):
		h.t.Fatalf("%s: no NAK of source %d within %v", why, sseq, testHintPrompt)
	}
}

// closeAdmission keeps checkpoint admission closed until the returned reopen: the writer's base is
// unknown and every write of it fails, so no snapshot lands.
func (h *testHintRig) closeAdmission() (reopen func()) {
	mine := mqttQoS1CheckpointClassTk + "." + h.sess.idHash + "."
	mqttTestQoS1CheckpointStoreHook.Set(func(subject string, _ []byte) error {
		if strings.Contains(subject, mine) {
			return fmt.Errorf("test: checkpoint admission held closed")
		}
		return nil
	})
	h.locked(func(sess *mqttSession) {
		w := sess.fastCkWriterLocked()
		w.unread = true
		if sess.fastCkAdmitsLocked(0) {
			h.t.Fatal("fixture: admission still open")
		}
	})
	return func() {
		mqttTestQoS1CheckpointStoreHook.Set(nil)
		h.locked(func(sess *mqttSession) { sess.markFastCheckpointDirtyLocked() })
		checkFor(h.t, 10*time.Second, 10*time.Millisecond, func() error {
			h.sess.mu.Lock()
			defer h.sess.mu.Unlock()
			if !h.sess.fastCkAdmitsLocked(0) {
				return fmt.Errorf("admission still closed")
			}
			return nil
		})
	}
}

// blockAll puts every restored X back to Blocked behind an incomplete identifier inventory, as an
// acceptance leaves an entry nothing may install yet. Session lock held.
func (h *testHintRig) blockAll() {
	for i, p := range h.pis {
		delete(h.sess.pendingPublish, p)
		h.sess.cpending.deleteIf(h.dur, h.seqs[i], p)
		if rec := h.sess.recLocked(h.dur, h.seqs[i]); rec != nil {
			rec.state = mqttRecBlocked
		} else {
			h.t.Fatalf("fixture: no recovery record for X%d", i+1)
		}
	}
	h.sess.piSpaceIncomplete = true
}

// unblock lifts the blocker and lets the recovery set install. Session lock held.
func (h *testHintRig) unblock() {
	h.sess.piSpaceIncomplete = false
	h.sess.maybeCompleteFastRecoveryLocked()
}

// refusedReoffer plays X(i+1)'s natural re-offer reaching beginSendLocked. Session lock held.
func (h *testHintRig) refusedReoffer(i int) {
	h.t.Helper()
	e := h.entry(i)
	e.jsAckSubject = fmt.Sprintf("$JS.ACK.%s.%s.2.%d.%d.0.0", mqttStreamName, h.dur, h.seqs[i], 90+i)
	if _, ok := h.sess.beginSendLocked(h.client, h.pis[i], h.dur, h.seqs[i]); ok {
		h.t.Fatalf("fixture: X%d's re-offer was admitted with checkpoint admission closed", i+1)
	}
}

// TestADeniedRestoredDeliveryKeepsItsUnitOutOfTheReplay (W9): with a Receive Maximum of 1, a restored
// X2 denied here keeps its unit, so X1's hint is not replayed past it, and X2's own hint is dropped.
func TestADeniedRestoredDeliveryKeepsItsUnitOutOfTheReplay(t *testing.T) {
	h := newTestHintRig(t, "rh-denied", 1, 2)
	h.locked(func(*mqttSession) {
		h.arm(0, 1)
		h.entry(1).fast.denied = true
	})
	h.replay()
	if c := h.claimed(); len(c) != 0 {
		t.Fatalf("hints %v went while the denied X2 holds the only unit", c)
	}
	h.locked(func(*mqttSession) {
		if h.entry(1).fast.hintArmed || !h.entry(0).fast.hintArmed {
			t.Fatalf("X1 armed %v, denied X2 armed %v: want X1 kept, X2 dropped", h.entry(0).fast.hintArmed, h.entry(1).fast.hintArmed)
		}
	})
}

// TestAReapedRestoredSourceKeepsItsUnitOutOfTheReplay (W11): with a Receive Maximum of 1, a restored
// X2 whose source is gone keeps its identifier and unit and is excluded from every hint, so X1's hint
// is not replayed past it; a later re-offer of X2 refused at closed checkpoint admission does not arm
// it again, and the landing that reopens admission sends no hint past X2's unit.
func TestAReapedRestoredSourceKeepsItsUnitOutOfTheReplay(t *testing.T) {
	h := newTestHintRig(t, "rh-reaped", 1, 2)
	if err := h.js.DeleteMsg(mqttStreamName, h.seqs[1]); err != nil {
		t.Fatalf("fixture: %v", err)
	}
	h.locked(func(*mqttSession) { h.arm(0, 1) })
	h.replay()
	if c := h.claimed(); len(c) != 0 {
		t.Fatalf("hints %v went while the reaped X2 holds the only unit", c)
	}
	h.locked(func(*mqttSession) {
		e := h.entry(1)
		if e == nil || e.sseq != h.seqs[1] {
			t.Fatalf("the reaped X2 lost its identifier: %+v", e)
		}
		if !e.fast.hintExcluded || e.fast.hintArmed {
			t.Fatalf("reaped X2: excluded %v armed %v, want excluded and disarmed", e.fast.hintExcluded, e.fast.hintArmed)
		}
	})
	reopen := h.closeAdmission()
	h.locked(func(*mqttSession) {
		h.refusedReoffer(1)
		if h.entry(1).fast.hintArmed {
			t.Fatal("a refused re-offer re-armed the reaped X2")
		}
	})
	reopen()
	if c := h.claimed(); len(c) != 0 {
		t.Fatalf("the landing sent hints %v while the reaped X2 holds the only unit", c)
	}
}

// TestRestoredHintsWaitForCheckpointAdmission (W10a): while checkpoint admission is closed the replay
// sends no hint and keeps it; the landing that reopens admission sends it.
func TestRestoredHintsWaitForCheckpointAdmission(t *testing.T) {
	h := newTestHintRig(t, "rh-admission", 10, 1)
	reopen := h.closeAdmission()
	h.locked(func(*mqttSession) { h.arm(0) })
	h.replay()
	if c := h.claimed(); len(c) != 0 {
		t.Fatalf("hints %v went while checkpoint admission was closed", c)
	}
	h.locked(func(*mqttSession) {
		if !h.entry(0).fast.hintArmed {
			t.Fatal("X lost its hint to closed admission")
		}
	})
	reopen()
	checkFor(t, testHintPrompt, 10*time.Millisecond, func() error {
		if c := h.claimed(); len(c) != 1 || c[0] != h.seqs[0] {
			return fmt.Errorf("claimed %v, want X's hint once the landing reopened admission", c)
		}
		return nil
	})
}

// TestARefusedRestoredReofferRearmsItsHint (W10b): admission closes after X's hint was claimed and
// before its re-offer reached the callback: the refused re-offer re-arms the hint with its own reply,
// and the landing that reopens admission sends that reply's NAK.
func TestARefusedRestoredReofferRearmsItsHint(t *testing.T) {
	h := newTestHintRig(t, "rh-rearm", 10, 1)
	mqttTestRestoredHintHook.Set(func(*mqttSession, string) bool { return false }) // claimed, its NAK lost
	h.locked(func(*mqttSession) { h.arm(0) })
	h.replay()
	h.log = testRecordRestoredHints(t)
	reopen := h.closeAdmission()
	h.locked(func(*mqttSession) {
		h.refusedReoffer(0)
		if !h.entry(0).fast.hintArmed {
			t.Fatal("the refused re-offer did not re-arm X's hint")
		}
	})
	reopen()
	checkFor(t, testHintPrompt, 10*time.Millisecond, func() error {
		got := h.log.all()
		if len(got) != 1 {
			return fmt.Errorf("claimed %v, want the refused re-offer's reply once", got)
		}
		if _, dseq, _, _, _ := ackReplyInfo(got[0]); dseq != 90 {
			return fmt.Errorf("the hint NAKs %q, not the refused re-offer's reply", got[0])
		}
		return nil
	})
}

// TestRestoredHintsWaitForTheBindingsReplay (W8): a wake before this binding's initial replay (a
// checkpoint landing's deferred pass) sends no hint; the replay does. And on a second same-process
// resume, a wake between the new bind and its restore takes none of the previous binding's hints.
func TestRestoredHintsWaitForTheBindingsReplay(t *testing.T) {
	h := newTestHintRig(t, "rh-ready", 10, 1)
	h.locked(func(sess *mqttSession) {
		h.arm(0)
		sess.restoredHintsReady = false
		_ = sess.deferredNaksLocked()
	})
	if c := h.claimed(); len(c) != 0 {
		t.Fatalf("hints %v went before the binding's replay", c)
	}
	h.replay()
	if c := h.claimed(); len(c) != 1 || c[0] != h.seqs[0] {
		t.Fatalf("claimed %v, want X's hint at the replay", c)
	}
	// The reused session: ready, X armed again, and a new resume paused before its restore.
	h.locked(func(sess *mqttSession) {
		sess.restoredHintsReady = true
		h.arm(0)
	})
	before := len(h.claimed())
	var during []string
	claimedDuring := -1
	mqttTestFastRestoreReadHook.Set(func(sess *mqttSession) error {
		sess.mu.Lock()
		during = sess.deferredNaksLocked()
		sess.mu.Unlock()
		claimedDuring = len(h.claimed())
		return nil
	})
	defer mqttTestFastRestoreReadHook.Set(nil)
	h.c.Close()
	c3, _, present := testHintConnect(t, h.o, h.id, 10, 0)
	defer c3.Close()
	if !present || claimedDuring < 0 {
		t.Fatalf("fixture: the second resume (present %v) never reached its restore", present)
	}
	if len(during) != 0 || claimedDuring != before {
		t.Fatalf("a wake between the new bind and its restore sent %v (claims %d, before %d)", during, claimedDuring, before)
	}
}

// TestBlockedRestoredHintsWaitForTheirInstall (W5): two restored deliveries stay Blocked through the
// replay: no NAK goes out for them while Blocked; once both install, the first is NAKed and resent at
// once, the second is not NAKed while the first holds the only unit, and the first's PUBACK brings
// the second's NAK and resend.
func TestBlockedRestoredHintsWaitForTheirInstall(t *testing.T) {
	h := newTestHintRig(t, "rh-blocked", 1, 2)
	h.locked(func(*mqttSession) { h.blockAll() })
	h.replay()
	h.locked(func(sess *mqttSession) { sess.maybeCompleteFastRecoveryLocked() })
	h.noNakFor(time.Second, "while both are Blocked")
	h.locked(func(*mqttSession) { h.unblock() })
	h.nak(h.seqs[0], "X1 at its install")
	testHintReadRedelivery(t, h.r, h.topic, "X1", h.pis[0], time.Now())
	h.noNakFor(1500*time.Millisecond, "X2 while X1 holds the only unit")
	testMQTTSendPIPacket(mqttPacketPubAck, t, h.c, h.pis[0])
	h.nak(h.seqs[1], "X2 after X1's PUBACK")
	testHintReadRedelivery(t, h.r, h.topic, "X2", h.pis[1], time.Now())
}

// TestAReapedBlockedSourceIsNeverArmed (W12): X1 and X2 stay Blocked through the replay and X2's
// source is gone: the replay's source read excludes X2's record, so once both install X2 is never
// armed and no hint goes past its unit; a refused re-offer does not arm it either. And when X2
// installs between the read and the application of its result, the exclusion disarms the installed
// allocation too.
func TestAReapedBlockedSourceIsNeverArmed(t *testing.T) {
	for _, installDuringRead := range []bool{false, true} {
		t.Run(fmt.Sprintf("installDuringRead=%v", installDuringRead), func(t *testing.T) {
			h := newTestHintRig(t, fmt.Sprintf("rh-blocked-reaped-%v", installDuringRead), 1, 2)
			h.locked(func(*mqttSession) { h.blockAll() })
			if err := h.js.DeleteMsg(mqttStreamName, h.seqs[1]); err != nil {
				t.Fatalf("fixture: %v", err)
			}
			if installDuringRead {
				pause := func(at string) {
					if at == "reap-scanned" {
						h.locked(func(*mqttSession) { h.unblock() })
					}
				}
				mqttTestRestorePauseV.Store(&pause)
				defer mqttTestRestorePauseV.Store(nil)
			}
			h.replay()
			if !installDuringRead {
				h.locked(func(*mqttSession) { h.unblock() })
			}
			h.locked(func(*mqttSession) {
				for i := range h.pis {
					if !mqttRestoredUntransmitted(h.entry(i)) {
						t.Fatalf("fixture: X%d did not install: %+v", i+1, h.entry(i))
					}
				}
				if e := h.entry(1); e.fast.hintArmed || !e.fast.hintExcluded {
					t.Fatalf("reaped X2: armed %v excluded %v, want never armed", e.fast.hintArmed, e.fast.hintExcluded)
				}
			})
			if c := h.claimed(); len(c) != 0 {
				t.Fatalf("hints %v went while the reaped X2 holds the only unit", c)
			}
			reopen := h.closeAdmission()
			h.locked(func(*mqttSession) {
				h.refusedReoffer(1)
				if h.entry(1).fast.hintArmed {
					t.Fatal("a refused re-offer armed the reaped X2")
				}
			})
			reopen()
			if c := h.claimed(); len(c) != 0 {
				t.Fatalf("the landing sent hints %v while the reaped X2 holds the only unit", c)
			}
		})
	}
}

// TestTheFirstConsumedFramesDeliverySequenceIsPublishedWithTheAttempt (W7): at the instant a fast
// frame's attempt is published (bound), the allocation already carries the delivery sequence its
// checkpoint entry records, so no snapshot can serialize the attempt without it.
func TestTheFirstConsumedFramesDeliverySequenceIsPublishedWithTheAttempt(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer func() { testMQTTShutdownServer(s) }()
	const id, topic = "rh-capture", "rh/capture"
	c, r, _ := testHintConnect(t, o, id, 10, 0)
	defer c.Close()
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: topic, opts: 1}})
	var once sync.Once
	var attempted bool
	var dseq uint64
	mqttTestFastBoundHook.Set(func(a *mqttFastAlloc) {
		once.Do(func() { attempted, dseq = a.attempted(), a.checkpointDseq() })
	})
	defer mqttTestFastBoundHook.Set(nil)
	pc, pr := testHintPublisher(t, o, id)
	defer pc.Close()
	testMQTTPubV5Props(t, pc, pr, 1, false, 1, topic, []byte("X"), nil)
	p := testHintReadFirst(t, r, topic, "X")
	if !attempted || dseq == 0 {
		t.Fatalf("at the attempt's publication: attempted %v, delivery sequence %d", attempted, dseq)
	}
	if got := testHintEntry(t, testMQTTResidentSession(t, s, id), p); got != dseq {
		t.Fatalf("the checkpoint records delivery %d, the frame's was %d", got, dseq)
	}
}

// TestAStaleDeliverySequencesNakRedeliversItsSource (W6): the pinned server honours a NAK on the v1
// acknowledgement subject rebuilt from a source's FIRST delivery sequence after a later delivery of it,
// promptly rather than at the next AckWait, and still after a consumer leader change.
func TestAStaleDeliverySequencesNakRedeliversItsSource(t *testing.T) {
	br := testHintCluster(t, 1)
	nc := br[0].nc
	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	const stream, durable = "HINTNAK", "hintnak"
	if _, err := js.AddStream(&nats.StreamConfig{Name: stream, Subjects: []string{"hintnak.x"}, Replicas: 3}); err != nil {
		t.Fatal(err)
	}
	inbox := nats.NewInbox()
	deliveries := make(chan *nats.Msg, 16)
	sub, err := nc.ChanSubscribe(inbox, deliveries)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Unsubscribe() }()
	const ackWait = 3 * time.Second
	if _, err := js.AddConsumer(stream, &nats.ConsumerConfig{Durable: durable, DeliverSubject: inbox,
		AckPolicy: nats.AckExplicitPolicy, AckWait: ackWait, Replicas: 3}); err != nil {
		t.Fatal(err)
	}
	if _, err := js.Publish("hintnak.x", []byte("s")); err != nil {
		t.Fatal(err)
	}
	next := func(within time.Duration, why string) *nats.Msg {
		t.Helper()
		select {
		case m := <-deliveries:
			return m
		case <-time.After(within):
			t.Fatalf("%s: no delivery within %v", why, within)
			return nil
		}
	}
	first := next(5*time.Second, "the first delivery")
	sseq, d1, _, _, _ := ackReplyInfo(first.Reply)
	second := next(ackWait+2*time.Second, "the AckWait redelivery")
	if _, d2, _, _, _ := ackReplyInfo(second.Reply); d2 <= d1 {
		t.Fatalf("fixture: the redelivery's delivery sequence %d is not later than %d", d2, d1)
	}
	stale := fmt.Sprintf("$JS.ACK.%s.%s.1.%d.%d.0.0", stream, durable, sseq, d1)
	if err := nc.Publish(stale, []byte("-NAK")); err != nil {
		t.Fatal(err)
	}
	next(ackWait/3, "the NAK on the first delivery's sequence")
	if _, err := nc.Request(fmt.Sprintf("$JS.API.CONSUMER.LEADER.STEPDOWN.%s.%s", stream, durable), nil, 5*time.Second); err != nil {
		t.Fatalf("consumer leader step-down: %v", err)
	}
	checkFor(t, 10*time.Second, 50*time.Millisecond, func() error {
		ci, err := js.ConsumerInfo(stream, durable)
		if err != nil || ci.Cluster == nil || ci.Cluster.Leader == "" {
			return fmt.Errorf("no consumer leader yet: %v", err)
		}
		return nil
	})
	for len(deliveries) > 0 {
		<-deliveries
	}
	time.Sleep(200 * time.Millisecond)
	if err := nc.Publish(stale, []byte("-NAK")); err != nil {
		t.Fatal(err)
	}
	next(ackWait/3, "the NAK after a consumer leader change")
}

// TestBlockedRestoredHintsStayPacedWhileTheFirstIsInFlight (W5 variant): X1 and X2 install together
// from Blocked at Receive Maximum 1 and X1's hint is selected; in the window between that selection
// and X1's re-offer reaching its callback, a selector pass (inside the claim) and a checkpoint landing
// run, and neither may select X2, whose unit X1's in-flight re-offer still needs. X2's PUBLISH goes
// out only after X1's PUBACK.
func TestBlockedRestoredHintsStayPacedWhileTheFirstIsInFlight(t *testing.T) {
	h := newTestHintRig(t, "rh-blocked-window", 1, 2)
	h.locked(func(*mqttSession) { h.blockAll() })
	h.replay()
	var mu sync.Mutex
	var claims, window []string
	held, inWindow := true, false
	mqttTestRestoredHintHook.Set(func(sess *mqttSession, subj string) bool {
		mu.Lock()
		claims = append(claims, subj)
		open := held && !inWindow
		inWindow = inWindow || open
		pass := !held
		mu.Unlock()
		if !open {
			return pass // a claim made by the pass below is recorded, and its NAK withheld
		}
		// The window opens at X1's selection: a selector pass here (as a freed slot, an install or a
		// landing would run one) sees X1 claimed and not yet re-offered.
		got := sess.deferredNaksLocked()
		mu.Lock()
		window = append(window, got...)
		mu.Unlock()
		return false // X1's NAK is sent by hand below, closing the window when the test chooses
	})
	t.Cleanup(func() { mqttTestRestoredHintHook.Set(nil) })
	h.locked(func(*mqttSession) { h.unblock() })
	mu.Lock()
	if len(claims) == 0 {
		mu.Unlock()
		t.Fatal("fixture: the install claimed no hint")
	}
	if sseq, _, _, _, _ := ackReplyInfo(claims[0]); sseq != h.seqs[0] {
		mu.Unlock()
		t.Fatalf("fixture: the install claimed %q, not X1's hint", claims[0])
	}
	x1 := claims[0]
	mu.Unlock()
	// Still inside the window: a checkpoint landing runs its own selector pass.
	h.locked(func(sess *mqttSession) { sess.markFastCheckpointDirtyLocked() })
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		h.sess.mu.Lock()
		defer h.sess.mu.Unlock()
		if h.sess.fastCkWriterLocked().dirty {
			return fmt.Errorf("the landing has not run")
		}
		return nil
	})
	mu.Lock()
	if len(window) != 0 || len(claims) != 1 {
		mu.Unlock()
		t.Fatalf("a pass inside X1's window selected %v (claims %v): X2 was solicited while X1 holds the only unit", window, claims)
	}
	held = false
	mu.Unlock()
	// The window closes: X1's re-offer reaches its callback and goes out; X2 waits for X1's PUBACK.
	if err := h.nc.Publish(x1, []byte("-NAK")); err != nil {
		t.Fatal(err)
	}
	testHintReadRedelivery(t, h.r, h.topic, "X1", h.pis[0], time.Now())
	testMQTTExpectNothingFor(t, h.r, 1500*time.Millisecond)
	testMQTTSendPIPacket(mqttPacketPubAck, t, h.c, h.pis[0])
	testHintReadRedelivery(t, h.r, h.topic, "X2", h.pis[1], time.Now())
}
