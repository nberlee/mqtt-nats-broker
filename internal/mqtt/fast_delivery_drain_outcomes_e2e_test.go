// Copyright 2026 The mqtt-nats-broker Authors
// SPDX-License-Identifier: Apache-2.0

//go:build mqtt_fulltests

package mqtt

import (
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The drain acceptance tests on the fast path. Their register-backed twins (in
// qos0_downgrade_drain_e2e_test.go, qos0_restore_drain_test.go, unsub_drain_test.go and
// unsub_drain_pubrel_test.go) witness a drain CLAIM; an ordinary QoS 1 delivery on the fast
// path is the QoS 1 checkpoint's instead ("The QoS 1 fast path", drains): the drain never names
// it, the downgrade lands a checkpoint covering it before the membership commits, and the
// delivery keeps its identifier until its own PUBACK. The wire outcomes are the same.

// testRequireFastQoS1 fails unless the delivery at pi is a fast-path allocation.
func testRequireFastQoS1(t testing.TB, sess *mqttSession, pi uint16) {
	t.Helper()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if e := sess.pendingPublish[pi]; e == nil || e.kind != mqttPendingFast {
		t.Fatalf("fixture: the delivery at %d is not on the fast path: %+v", pi, e)
	}
}

// testCheckpointNamesOpen waits until the landed QoS 1 checkpoint names an open entry at pi.
func testCheckpointNamesOpen(t *testing.T, sess *mqttSession, pi uint16) {
	t.Helper()
	testQoS1FastWaitCheckpoint(t, sess, func(ck *mqttQoS1Checkpoint) bool {
		for _, e := range ck.E {
			if e.D == mqttQoS1CkOpen && e.P == pi {
				return true
			}
		}
		return false
	})
}

// TestMQTTQoS0ReSubscribeKeepsAStartedFastQoS1Delivery is T1 on the fast path: a QoS 0
// re-SUBSCRIBE over a transmitted, unacknowledged fast QoS 1 delivery replaces the subscription
// without interrupting it ([MQTT-3.8.4-3]): the durable survives, the checkpoint keeps naming the
// delivery under its identifier, and the client's PUBACK completes it and lets the drain retire.
func TestMQTTQoS0ReSubscribeKeepsAStartedFastQoS1Delivery(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const topic = "qos0dgf/one"
	conn, sess, pi := testDrainSetup(t, s, o, "qos0dgf1", topic, 1)
	defer conn.c.Close()
	testRequireFastQoS1(t, sess, pi)
	dur, sid := testDowngradeDurable(t, sess, topic)

	testMQTTSub(t, 2, conn.c, conn.r, []*mqttFilter{{filter: topic, qos: 0}}, []byte{0})
	testMQTTFlush(t, conn.c, nil, conn.r)

	sess.mu.Lock()
	_, stillCons := sess.cons[sid]
	drains, claims := len(sess.drains), testDrainClaimsLocked(sess)
	held := sess.pendingPublish[pi]
	sess.mu.Unlock()
	if stillCons || drains != 1 {
		t.Fatalf("the downgrade must convert its consumer into a drain (cons kept %v, %d drains)", stillCons, drains)
	}
	if claims != 0 {
		t.Fatalf("a drain never claims a fast delivery, got %d claims", claims)
	}
	if held == nil || held.kind != mqttPendingFast {
		t.Fatalf("the started delivery must keep its identifier %d: %+v", pi, held)
	}
	if !testDurableExists(t, s, dur) {
		t.Fatalf("the durable %q must survive the downgrade: deleting it deletes the message with it", dur)
	}
	testCheckpointNamesOpen(t, sess, pi)

	testMQTTSendPIPacket(mqttPacketPubAck, t, conn.c, pi)
	testMQTTFlush(t, conn.c, nil, conn.r)
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if sess.pendingPublish[pi] != nil || len(sess.fastSettling) != 0 {
			return fmt.Errorf("the PUBACK must settle the delivery at %d", pi)
		}
		if len(sess.drains) != 0 {
			return errors.New("the drain must retire once the delivery it kept is settled")
		}
		return nil
	})
}

// TestMQTTQoS0ReSubscribeOverAFastDeliveryDeliversFreshMessagesOnceAtQoS0 is T3 on the fast path:
// while the started fast delivery is still outstanding, a new message on the filter reaches the
// client exactly once, at QoS 0, from the raw subscription; the drain discards its own copy.
func TestMQTTQoS0ReSubscribeOverAFastDeliveryDeliversFreshMessagesOnceAtQoS0(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 30 * time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const topic = "qos0dgf/three"
	conn, sess, pi := testDrainSetup(t, s, o, "qos0dgf3", topic, 1)
	defer conn.c.Close()
	testRequireFastQoS1(t, sess, pi)

	testMQTTSub(t, 2, conn.c, conn.r, []*mqttFilter{{filter: topic, qos: 0}}, []byte{0})
	testMQTTFlush(t, conn.c, nil, conn.r)

	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "qos0dgf3pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 1, false, false, topic, 7, []byte("fresh"))

	testMQTTCheckPubMsg(t, conn.c, conn.r, topic, 0, []byte("fresh"))
	testMQTTExpectNothing(t, conn.r)

	sess.mu.Lock()
	drains, claims := len(sess.drains), testDrainClaimsLocked(sess)
	held := sess.pendingPublish[pi]
	sess.mu.Unlock()
	if drains != 1 {
		t.Fatalf("the drain must still be draining while the raw QoS 0 subscription serves, got %d", drains)
	}
	if claims != 0 {
		t.Fatalf("the drain claims neither the fast delivery nor the fresh one, got %d claims", claims)
	}
	if held == nil || held.kind != mqttPendingFast {
		t.Fatalf("the started fast delivery must still hold %d: %+v", pi, held)
	}
}

// TestMQTTQoS0ReSubscribeOverAFastDeliveryRecordNamesTheDrain is T4 on the fast path: the
// persisted record carries the filter at QoS 0 and the drain, with no consumer for the sid; the
// drain keeps the pre-downgrade terms and claims nothing, because the landed QoS 1 checkpoint (the
// coverage written before the record) names the started delivery under its identifier.
func TestMQTTQoS0ReSubscribeOverAFastDeliveryRecordNamesTheDrain(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 30 * time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const topic = "qos0dgf/record"
	conn, sess, pi := testDrainSetup(t, s, o, "qos0dgf4", topic, 1)
	defer conn.c.Close()
	testRequireFastQoS1(t, sess, pi)
	_, sid := testDowngradeDurable(t, sess, topic)

	w := &testSubRevokeWrittenRecords{}
	defer w.armWrittenRecords(sess)()

	testMQTTSub(t, 2, conn.c, conn.r, []*mqttFilter{{filter: topic, qos: 0}}, []byte{0})
	testMQTTFlush(t, conn.c, nil, conn.r)

	records, err := w.landed()
	if err != nil {
		t.Fatalf("observing the written records: %v", err)
	}
	if len(records) == 0 {
		t.Fatal("the downgrade must PERSIST: a conversion left only in memory is lost")
	}
	ps := records[len(records)-1]
	if qos, ok := ps.Subs[sid]; !ok || qos != 0 {
		t.Fatalf("the record must carry the filter at QoS 0, got qos=%d present=%v (Subs=%v)", qos, ok, ps.Subs)
	}
	if _, named := ps.Cons[sid]; named {
		t.Fatalf("the record must NOT name a consumer for the converted sid: the drain owns it (Cons=%v)", ps.Cons)
	}
	pd, drained := ps.Drains[sid]
	if !drained || pd == nil {
		t.Fatalf("the record must name the drain for %q (Drains=%v)", sid, ps.Drains)
	}
	if len(pd.Started) != 0 {
		t.Fatalf("a drain record never names a fast delivery, got %+v", pd.Started)
	}
	if pd.QoS != 1 {
		t.Fatalf("the drain must keep the PRE-downgrade delivery terms, got QoS %d", pd.QoS)
	}
	testCheckpointNamesOpen(t, sess, pi)
}

// TestMQTTQoS0DowngradeOverAFastDeliverySucceedsBesideAFailedSiblingFilter: in one SUBSCRIBE, the
// held filter's QoS 0 downgrade over a fast delivery succeeds while a new sibling filter fails
// its provisioning; the conversion stands (SUBACK carries both answers), the started delivery
// keeps its identifier, and its PUBACK completes it.
func TestMQTTQoS0DowngradeOverAFastDeliverySucceedsBesideAFailedSiblingFilter(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 30 * time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const good, bad = "qos0dgfsib/good", "qos0dgfsib/bad"
	conn, sess, pi := testDrainSetup(t, s, o, "qos0dgfsib", good, 1)
	defer conn.c.Close()
	testRequireFastQoS1(t, sess, pi)
	dur, sid := testDowngradeDurable(t, sess, good)

	restore := setMQTTTestQOS12SubFailHook(func(durable string) error {
		if strings.Contains(durable, sess.idHash) && durable != dur {
			return errors.New("test: delivery subscription refused")
		}
		return nil
	})
	defer restore()

	testMQTTSub(t, 2, conn.c, conn.r,
		[]*mqttFilter{{filter: good, qos: 0}, {filter: bad, qos: 1}},
		[]byte{0, mqttSubAckFailure})
	testMQTTFlush(t, conn.c, nil, conn.r)

	sess.mu.Lock()
	_, stillCons := sess.cons[sid]
	drains := len(sess.drains)
	held := sess.pendingPublish[pi]
	sess.mu.Unlock()
	if stillCons || drains != 1 {
		t.Fatalf("the conversion must survive its failed sibling (cons kept %v, %d drains)", stillCons, drains)
	}
	if held == nil || held.kind != mqttPendingFast {
		t.Fatalf("the started delivery must keep its identifier %d: %+v", pi, held)
	}
	if !testDurableExists(t, s, dur) {
		t.Fatalf("the drained durable %q must survive", dur)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, conn.c, pi)
	testMQTTFlush(t, conn.c, nil, conn.r)
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if sess.pendingPublish[pi] != nil || len(sess.fastSettling) != 0 {
			return fmt.Errorf("the PUBACK must complete the delivery at %d", pi)
		}
		return nil
	})
}

// TestMQTTRestoreDrainingNotAllowedOverAFastDeliveryHoldsItsIdentifier is T6 on the fast path: a
// cold resume restores a QoS 0 downgrade over a live consumer whose started QoS 1 delivery is a
// fast one, while the messages stream imposes a consumer inactivity limit. The restore refuses the
// conversion (no drain), so the consumer is torn down; the client may hold the started frame, so
// the restored delivery becomes its own hold and is not redelivered. No frame of it was consumed on
// this binding, so no PUBACK here releases the hold ("The QoS 1 fast path", I1): the generation's
// discard does, and the next resume starts without it.
func TestMQTTRestoreDrainingNotAllowedOverAFastDeliveryHoldsItsIdentifier(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer func() { testMQTTShutdownServer(s) }()

	const topic = "q0rf/nodrain/#"
	conn, _, sid, pi := testQoS0OverLiveConsRecord(t, s, o, "q0rfnd", topic, 1)
	prior := testMQTTResidentSession(t, s, "q0rfnd")
	testRequireFastQoS1(t, prior, pi)
	testCheckpointNamesOpen(t, prior, pi)
	conn.c.Close()

	si, lerr := prior.jsa.lookupStream(mqttStreamName)
	if lerr != nil || si == nil {
		t.Fatalf("lookupStream: %v", lerr)
	}
	cfg := si.Config
	cfg.ConsumerLimits.InactiveThreshold = time.Hour
	if _, uerr := prior.jsa.updateStream(&cfg); uerr != nil {
		t.Fatalf("could not impose a consumer inactivity limit on %q: %v", mqttStreamName, uerr)
	}

	s = testRestartPreservingStore(t, s, o)
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: "q0rfnd"}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, true)
	sess := testMQTTResidentSession(t, s, "q0rfnd")

	sess.mu.Lock()
	d := sess.drains[sid]
	sess.mu.Unlock()
	if d != nil {
		t.Fatal("a stream inactivity limit forbids draining: the restore must not convert the consumer")
	}
	// Not redelivered past AckWait: the consumer it would come from is gone.
	testMQTTExpectNothing(t, r)
	held := func() bool {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		for _, e := range sess.fastCkSnapshotLocked() {
			if e.P == pi {
				return true
			}
		}
		return false
	}
	if !held() {
		t.Fatalf("the restored delivery at %d lost its identifier although the client may hold its frame", pi)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, c, pi)
	testMQTTFlush(t, c, nil, r)
	if !held() {
		t.Fatalf("a PUBACK on a binding that never sent %d released its hold", pi)
	}
	c.Close()
	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: "q0rfnd"}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	sess = testMQTTResidentSession(t, s, "q0rfnd")
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		if held() {
			return fmt.Errorf("the next resume kept the discarded generation's hold at %d", pi)
		}
		return nil
	})
}

// TestMQTTNoLocalDoesNotAckAwayAStandingFastDelivery is the No Local guard on the fast path: a
// self-published message is delivered fast under a grant without No Local; the replacement
// SUBSCRIBE turns No Local on while the client still holds the delivery, and (drained) an
// UNSUBSCRIBE then drains the subscription. Its AckWait re-offers are the delivery's standing
// resend, never a first delivery: the No Local arm must not acknowledge its source before the
// client answers, and the client's PUBACK settles it. Like its register-backed twin
// (TestMQTTNoLocalDoesNotAckAwayAClaimedDrainedExchange) it detects the COMBINED regression: the
// standing-resend exemption removed AND the arm judging by the live option, since the message's
// ownership-time stamp alone never excludes it.
func TestMQTTNoLocalDoesNotAckAwayAStandingFastDelivery(t *testing.T) {
	for _, drained := range []bool{false, true} {
		t.Run(fmt.Sprintf("drained=%v", drained), func(t *testing.T) {
			testNoLocalStandingFastDelivery(t, drained)
		})
	}
}

func testNoLocalStandingFastDelivery(t *testing.T, drained bool) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	topic := fmt.Sprintf("q0rf/nolocal/%v", drained)
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: fmt.Sprintf("q0rfnl%v", drained)}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	if _, rc, _ := testMQTTReadConnAckV5(t, r); rc != mqttReasonSuccess {
		t.Fatalf("CONNACK reason %x", rc)
	}
	if codes := testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: topic, opts: 0x01}}); len(codes) != 1 || codes[0] != 1 {
		t.Fatalf("SUBACK %v", codes)
	}
	testMQTTFlush(t, c, nil, r)
	testMQTTPublishV5(t, c, 1, 10, topic, []byte("mine"))
	testMQTTReadPIPacket(mqttPacketPubAck, t, r, 10)
	_, pi := testMQTTReadPublishV5(t, r, topic, []byte("mine"))
	sess := testMQTTResidentSession(t, s, fmt.Sprintf("q0rfnl%v", drained))
	testRequireFastQoS1(t, sess, pi)
	sess.mu.Lock()
	srcSeq := sess.pendingPublish[pi].sseq
	sess.mu.Unlock()

	if codes := testMQTTSubV5(t, c, r, 2, []mqttV5SubFilter{{topic: topic, opts: 0x01 | 0x04}}); len(codes) != 1 || codes[0] != 1 {
		t.Fatalf("SUBACK %v", codes)
	}
	testMQTTFlush(t, c, nil, r)
	var ackedEarly atomic.Bool
	obs := func(reply string, positive bool) {
		if seq, _, _, _, _ := ackReplyInfo(reply); positive && seq == srcSeq {
			ackedEarly.Store(true)
		}
	}
	mqttTestSourceAckObserver.Store(&obs)
	t.Cleanup(func() { mqttTestSourceAckObserver.Store(nil) })
	if drained {
		testMQTTUnsubV5(t, c, r, 3, []string{topic})
		testMQTTFlush(t, c, nil, r)
	}

	time.Sleep(4 * o.MQTT.AckWait) // several re-offers of the held delivery
	if ackedEarly.Load() {
		t.Fatal("the held fast delivery's source was acknowledged before the client answered it")
	}
	sess.mu.Lock()
	held := sess.pendingPublish[pi]
	sess.mu.Unlock()
	if held == nil || held.kind != mqttPendingFast {
		t.Fatalf("the held fast delivery lost its identifier %d: %+v", pi, held)
	}
	mqttTestSourceAckObserver.Store(nil)
	testMQTTSendPIPacket(mqttPacketPubAck, t, c, pi)
	testMQTTFlush(t, c, nil, r)
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if sess.pendingPublish[pi] != nil || len(sess.fastSettling) != 0 {
			return fmt.Errorf("the PUBACK must settle the delivery at %d", pi)
		}
		return nil
	})
}

// TestMQTTDrainOverAFastDeliverySurvivesMessageExpiry is the expiry guard on the fast path: a
// fast delivery whose message carries a Message Expiry Interval is transmitted, its subscription
// is drained by an UNSUBSCRIBE, and the broker restarts; the interval elapses before the resume.
// The restored delivery is never released on expiry: the resume sends it again under its
// identifier with DUP set, and its PUBACK lets the drain retire.
func TestMQTTDrainOverAFastDeliverySurvivesMessageExpiry(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer func() { testMQTTShutdownServer(s) }()

	mqttTestSuppressMsgTTLV.Store(true)
	defer mqttTestSuppressMsgTTLV.Store(false)

	const topic = "fexpiry/topic"
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: "fexpiry"}, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: topic, qos: 1}}, []byte{1})
	testMQTTFlush(t, c, nil, r)

	pc, pr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "fexpirypub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	if _, reason, _ := testMQTTReadConnAckV5(t, pr); reason != mqttReasonSuccess {
		t.Fatalf("CONNACK for the publisher: reason=%v", reason)
	}
	testMQTTPublishV5Props(t, pc, 1, 1, topic, testDrainMessageExpiryProps(2), []byte("payload"))
	testMQTTReadPubAck(t, pr, 1)

	pi := testMQTTCheckPubMsgNoAck(t, c, r, topic, mqttPubQos1, []byte("payload"))
	sess := testMQTTResidentSession(t, s, "fexpiry")
	testRequireFastQoS1(t, sess, pi)

	testMQTTUnsub(t, 2, c, r, []*mqttFilter{{filter: topic}})
	testMQTTFlush(t, c, nil, r)
	if n := testDrainCount(sess); n != 1 {
		t.Fatalf("the UNSUBSCRIBE must stage a drain over the held delivery, got %d", n)
	}
	testCheckpointNamesOpen(t, sess, pi)
	testMQTTDisconnect(t, c, nil)
	c.Close()

	s = testDrainQoS2Restart(t, s, o)
	time.Sleep(2500 * time.Millisecond) // the interval elapses before the resume

	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: "fexpiry", cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)

	flags, pi2, gotTopic, payload := testMQTTReadPubPacket(t, r2)
	if gotTopic != topic || string(payload) != "payload" || pi2 != pi || flags&mqttPubFlagDup == 0 {
		t.Fatalf("the restored delivery came back as %q %q at %d (DUP %v), want it at %d with DUP set",
			gotTopic, payload, pi2, flags&mqttPubFlagDup != 0, pi)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, c2, pi2)

	sess2 := testMQTTResidentSession(t, s, "fexpiry")
	checkFor(t, 10*time.Second, 25*time.Millisecond, func() error {
		if n := testDrainCount(sess2); n != 0 {
			return fmt.Errorf("drain still present (%d)", n)
		}
		return nil
	})
}

// TestMQTTDrainOverAFastDeliveryDiscardsWithheldDeliveries is I5 on the fast path: only a delivery
// that was actually transmitted is kept by the drain. With Receive Maximum 1 a second message is
// withheld behind the held fast delivery; an UNSUBSCRIBE drops the withheld one (it was never on
// the wire), keeps the transmitted one under its identifier, and the PUBACK to it retires the
// drain; the withheld message is never delivered.
func TestMQTTDrainOverAFastDeliveryDiscardsWithheldDeliveries(t *testing.T) {
	o := testMQTTDefaultOptionsV5()
	o.MQTT.AckWait = 250 * time.Millisecond
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c0, r0 := testMQTTConnectV5(t, &mqttV5ConnInfo{
		clientID: "fwithheld", props: mqttV5ConnPropsSessionExpiry(300),
	}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, r0)
	testMQTTSubV5(t, c0, r0, 1, []mqttV5SubFilter{{topic: "fwithheld/topic", opts: 1}})
	testMQTTFlush(t, c0, nil, r0)
	testMQTTDisconnect(t, c0, nil)
	c0.Close()

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{
		clientID: "fwithheld",
		props:    append(mqttV5ConnPropsSessionExpiry(300), mqttV5ConnPropsReceiveMax(1)...),
	}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)
	testMQTTFlush(t, c, nil, r)

	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "fwithheldpub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 1, false, false, "fwithheld/topic", 1, []byte("payload"))
	_, pi := testMQTTReadPublishV5(t, r, "fwithheld/topic", []byte("payload"))
	sess := testMQTTResidentSession(t, s, "fwithheld")
	testRequireFastQoS1(t, sess, pi)

	testMQTTPublish(t, pc, pr, 1, false, false, "fwithheld/topic", 2, []byte("withheld"))
	testMQTTExpectNothing(t, r)
	sess.mu.Lock()
	withheldBefore := len(sess.deferred) + len(sess.deferredFast)
	sess.mu.Unlock()
	if withheldBefore == 0 {
		t.Fatal("expected a withheld delivery; the test is not exercising I5")
	}

	testMQTTUnsubV5(t, c, r, 2, []string{"fwithheld/topic"})
	testMQTTFlush(t, c, nil, r)

	sess.mu.Lock()
	claims := testDrainClaimsLocked(sess)
	withheldAfter := len(sess.deferred) + len(sess.deferredFast)
	held := sess.pendingPublish[pi]
	sess.mu.Unlock()
	if claims != 0 {
		t.Fatalf("a drain never claims a fast delivery, got %d claims", claims)
	}
	if withheldAfter != 0 {
		t.Errorf("%d withheld delivery(ies) still tracked; they were never sent and must be dropped", withheldAfter)
	}
	if held == nil || held.kind != mqttPendingFast {
		t.Fatalf("the transmitted fast delivery must keep its identifier %d: %+v", pi, held)
	}

	testMQTTSendPIPacket(mqttPacketPubAck, t, c, pi)
	checkFor(t, 10*time.Second, 25*time.Millisecond, func() error {
		if n := testDrainCount(sess); n != 0 {
			return fmt.Errorf("drain still present (%d)", n)
		}
		return nil
	})
	testMQTTExpectNothing(t, r)
}
