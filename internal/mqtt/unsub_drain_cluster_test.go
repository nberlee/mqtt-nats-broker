//go:build mqtt_fulltests

// Replicated-JetStream (R3) tests for the UNSUBSCRIBE drain, running against a
// genuine 3-node embedded cluster with TWO independent brokers (see
// jetstream_cluster_harness_test.go). The shared-store harness cannot express what
// matters here: a drain reconstructed by a broker that never saw the delivery, from
// the session record alone.

package mqtt

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// TestMQTTDrainClusterResumesOnAnotherBroker is plan test 28: a started QoS 2
// delivery survives UNSUBSCRIBE and is then completed by a DIFFERENT broker.
//
// Broker B has none of A's memory — no cpending, no pendingPublish, no phase — so
// everything it does here comes from the record: that the filter is unsubscribed,
// that a durable must nonetheless survive, and which stream sequence the client is
// still owed. That is the whole point of persisting the drain rather than keeping
// it in the connection.
func TestMQTTDrainClusterResumesOnAnotherBroker(t *testing.T) {
	c := testNewJetStreamCluster(t, 3)
	// A short AckWait, because the drained delivery is redelivered by AckWait on
	// the surviving consumer: this is a resume, not a restart, so nothing resets
	// the consumer's delivery state.
	shortAckWait := func(o *Options) { o.MQTT.AckWait = time.Second }
	a := c.startBroker(t, 0, shortAckWait)
	b := c.startBroker(t, 1, shortAckWait)

	const clientID = "cldrain"
	const topic = "cldrain/topic"

	ca, ra := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: clientID, props: mqttV5ConnPropsSessionExpiry(300)},
		a.opts.MQTT.Host, a.opts.MQTT.Port)
	defer ca.Close()
	if _, reason, _ := testMQTTReadConnAckV5(t, ra); reason != mqttReasonSuccess {
		t.Fatalf("CONNACK on broker A: reason=%v", reason)
	}
	if codes := testMQTTSubV5(t, ca, ra, 1, []mqttV5SubFilter{{topic: topic, opts: 2}}); len(codes) != 1 || codes[0] != 2 {
		t.Fatalf("SUBACK on broker A: %v", codes)
	}
	testMQTTFlush(t, ca, nil, ra)

	pc, pr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: clientID + "pub", cleanStart: true},
		a.opts.MQTT.Host, a.opts.MQTT.Port)
	defer pc.Close()
	if _, reason, _ := testMQTTReadConnAckV5(t, pr); reason != mqttReasonSuccess {
		t.Fatalf("CONNACK for the publisher: reason=%v", reason)
	}
	// Two exchanges completed first, so the subscriber's identifier allocator has moved
	// past 1 before the delivery that is left unfinished. Without this the continuity
	// comparison after the resume is vacuous: a broker allocating fresh would also
	// produce 1. Measured before this was written — the original identifier here is 3.
	for i, body := range []string{"burn-1", "burn-2"} {
		pi := uint16(10 + i)
		testMQTTPublishV5(t, pc, 2, pi, topic, []byte(body))
		testMQTTReadPIPacket(mqttPacketPubRec, t, pr, pi)
		testQoS2SendPubRel(t, pc, pi)
		testMQTTReadPIPacket(mqttPacketPubComp, t, pr, pi)
		_, spi := testMQTTReadPublishV5(t, ra, topic, []byte(body))
		testMQTTSendPIPacket(mqttPacketPubRec, t, ca, spi)
		testMQTTReadPIPacket(mqttPacketPubRel, t, ra, spi)
		testMQTTSendPIPacket(mqttPacketPubComp, t, ca, spi)
	}
	testMQTTPublishV5(t, pc, 2, 1, topic, []byte("payload"))
	testMQTTReadPIPacket(mqttPacketPubRec, t, pr, 1)
	testQoS2SendPubRel(t, pc, 1)
	testMQTTReadPIPacket(mqttPacketPubComp, t, pr, 1)

	// Delivered on A and left unacknowledged: this is the delivery [MQTT-3.10.4-3]
	// says must be completed.
	qos, piA := testMQTTReadPublishV5(t, ra, topic, []byte("payload"))
	if qos != 2 {
		t.Fatalf("delivered QoS=%v, want 2", qos)
	}
	if piA <= 1 {
		t.Fatalf("packet identifier %d is what a fresh allocator would produce; the continuity comparison after the resume would prove nothing", piA)
	}

	if codes := testMQTTUnsubV5(t, ca, ra, 2, []string{topic}); len(codes) != 1 || codes[0] != mqttReasonSuccess {
		t.Fatalf("UNSUBACK on broker A: %v", codes)
	}
	testMQTTFlush(t, ca, nil, ra)

	sessA := testMQTTResidentSession(t, a.s, clientID)
	if n := testDrainCount(sessA); n != 1 {
		t.Fatalf("broker A should hold one draining consumer, got %d", n)
	}
	if st, n := testWindowState(sessA, piA), testWindowEntries(sessA); st != "p" || n != 1 {
		t.Fatalf("broker A's window should hold exactly the started delivery at p, got %q and %d entries", st, n)
	}

	testMQTTDisconnect(t, ca, nil)
	ca.Close()

	// Resume on B. Nothing of A's state is available to it.
	cb, rb := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: clientID, props: mqttV5ConnPropsSessionExpiry(300)},
		b.opts.MQTT.Host, b.opts.MQTT.Port)
	defer cb.Close()
	sp, reason, _ := testMQTTReadConnAckV5(t, rb)
	if reason != mqttReasonSuccess {
		t.Fatalf("CONNACK on broker B: reason=%v", reason)
	}
	if !sp {
		t.Fatal("broker B must report Session Present: it is resuming a persisted session, not starting one")
	}

	// B redelivers the claim and completes the exchange UNDER THE ORIGINAL IDENTIFIER.
	// Continuity is no longer a deviation on any outbound path: the in-flight register on
	// the $MQTT.inflight. space is restored before source interest is, and drain recovery reserves the
	// identifier the drain already recorded. This assertion previously discarded piA on the
	// strength of the old deviation, so a continuity regression here would have passed.
	qos, piB := testMQTTReadPublishV5(t, rb, topic, []byte("payload"))
	if qos != 2 {
		t.Fatalf("broker B delivered QoS=%v, want 2", qos)
	}
	testMQTTSendPIPacket(mqttPacketPubRec, t, cb, piB)
	testMQTTReadPIPacket(mqttPacketPubRel, t, rb, piB)
	testMQTTSendPIPacket(mqttPacketPubComp, t, cb, piB)
	testMQTTFlush(t, cb, nil, rb)
	if piB != piA {
		t.Fatalf("broker B redelivered under packet identifier %d, want the original %d: the drain's in-flight register did not restore it",
			piB, piA)
	}

	sessB := testMQTTResidentSession(t, b.s, clientID)
	checkFor(t, testMQTTTimeout, 50*time.Millisecond, func() error {
		if n := testDrainCount(sessB); n != 0 {
			return fmt.Errorf("broker B still holds %d drain(s) after the exchange completed", n)
		}
		return nil
	})

	// The filter is NOT resubscribed by the resume: a drain is not a membership, so
	// a message published now must not reach the client.
	testMQTTPublishV5(t, pc, 1, 2, topic, []byte("after"))
	testMQTTReadPubAck(t, pr, 2)
	testMQTTExpectNothingFor(t, rb, 2*time.Second)
}

// TestMQTTDrainClusterPubRecToPubCompAcrossBrokers is plan test 17(i): a QoS 2
// exchange that is past PUBREC on broker A is completed by broker B under the
// ORIGINAL packet identifier.
//
// This is the guarantee the recorded release buys. An exchange still at its PUBLISH restarts that phase
// across a failover, under the identifier the window preserved. One recorded past its PUBREC resumes its
// SECOND phase: the client, which is still holding that identifier, gets its PUBREL and can PUBCOMP it.
func TestMQTTDrainClusterPubRecToPubCompAcrossBrokers(t *testing.T) {
	c := testNewJetStreamCluster(t, 3)
	shortAckWait := func(o *Options) { o.MQTT.AckWait = time.Second }
	a := c.startBroker(t, 0, shortAckWait)
	b := c.startBroker(t, 1, shortAckWait)

	const clientID = "clq2"
	const topic = "clq2/topic"

	ca, ra := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: clientID, props: mqttV5ConnPropsSessionExpiry(300)},
		a.opts.MQTT.Host, a.opts.MQTT.Port)
	defer ca.Close()
	if _, reason, _ := testMQTTReadConnAckV5(t, ra); reason != mqttReasonSuccess {
		t.Fatalf("CONNACK on broker A: reason=%v", reason)
	}
	if codes := testMQTTSubV5(t, ca, ra, 1, []mqttV5SubFilter{{topic: topic, opts: 2}}); len(codes) != 1 || codes[0] != 2 {
		t.Fatalf("SUBACK on broker A: %v", codes)
	}
	testMQTTFlush(t, ca, nil, ra)

	pc, pr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: clientID + "pub", cleanStart: true},
		a.opts.MQTT.Host, a.opts.MQTT.Port)
	defer pc.Close()
	if _, reason, _ := testMQTTReadConnAckV5(t, pr); reason != mqttReasonSuccess {
		t.Fatalf("CONNACK for the publisher: reason=%v", reason)
	}
	testMQTTPublishV5(t, pc, 2, 1, topic, []byte("payload"))
	testMQTTReadPIPacket(mqttPacketPubRec, t, pr, 1)
	testQoS2SendPubRel(t, pc, 1)
	testMQTTReadPIPacket(mqttPacketPubComp, t, pr, 1)

	qos, piA := testMQTTReadPublishV5(t, ra, topic, []byte("payload"))
	if qos != 2 {
		t.Fatalf("delivered QoS=%v, want 2", qos)
	}

	if codes := testMQTTUnsubV5(t, ca, ra, 2, []string{topic}); len(codes) != 1 || codes[0] != mqttReasonSuccess {
		t.Fatalf("UNSUBACK on broker A: %v", codes)
	}
	testMQTTFlush(t, ca, nil, ra)

	// Move past PUBREC on A: the window record says so before the PUBREL is sent. The
	// client deliberately does NOT PUBCOMP, so the exchange is left half-finished.
	testMQTTSendPIPacket(mqttPacketPubRec, t, ca, piA)
	testMQTTReadPIPacket(mqttPacketPubRel, t, ra, piA)

	sessA := testMQTTResidentSession(t, a.s, clientID)
	testAwaitWindowState(t, sessA, piA, "r")

	testMQTTDisconnect(t, ca, nil)
	ca.Close()

	// B has never seen this exchange. It must send the PUBREL again under the
	// SAME identifier the client is holding.
	cb, rb := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: clientID, props: mqttV5ConnPropsSessionExpiry(300)},
		b.opts.MQTT.Host, b.opts.MQTT.Port)
	defer cb.Close()
	sp, reason, _ := testMQTTReadConnAckV5(t, rb)
	if reason != mqttReasonSuccess {
		t.Fatalf("CONNACK on broker B: reason=%v", reason)
	}
	if !sp {
		t.Fatal("broker B must report Session Present")
	}

	testMQTTReadPIPacket(mqttPacketPubRel, t, rb, piA)
	testMQTTSendPIPacket(mqttPacketPubComp, t, cb, piA)
	testMQTTFlush(t, cb, nil, rb)

	// The payload is never resent: the exchange was past PUBREC before the move.
	testMQTTExpectNothingFor(t, rb, 2*time.Second)
}

// TestMQTTDrainClusterRefusedReleaseResumesElsewhere: a PUBREC whose window write definitely did not
// land leaves the drained exchange restartable on ANOTHER broker. Broker B has only the record, so this
// proves that the refused write left nothing that would make B send a PUBREL for an exchange never
// recorded past its PUBREC, or withhold a payload it owes.
func TestMQTTDrainClusterRefusedReleaseResumesElsewhere(t *testing.T) {
	c := testNewJetStreamCluster(t, 3)
	shortAckWait := func(o *Options) { o.MQTT.AckWait = time.Second }
	a := c.startBroker(t, 0, shortAckWait)
	b := c.startBroker(t, 1, shortAckWait)

	const clientID = "cldefinite"
	const topic = "cldefinite/topic"

	ca, ra := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: clientID, props: mqttV5ConnPropsSessionExpiry(300)},
		a.opts.MQTT.Host, a.opts.MQTT.Port)
	defer ca.Close()
	if _, reason, _ := testMQTTReadConnAckV5(t, ra); reason != mqttReasonSuccess {
		t.Fatalf("CONNACK on broker A: reason=%v", reason)
	}
	if codes := testMQTTSubV5(t, ca, ra, 1, []mqttV5SubFilter{{topic: topic, opts: 2}}); len(codes) != 1 || codes[0] != 2 {
		t.Fatalf("SUBACK on broker A: %v", codes)
	}
	testMQTTFlush(t, ca, nil, ra)

	pc, pr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: clientID + "pub", cleanStart: true},
		a.opts.MQTT.Host, a.opts.MQTT.Port)
	defer pc.Close()
	if _, reason, _ := testMQTTReadConnAckV5(t, pr); reason != mqttReasonSuccess {
		t.Fatalf("CONNACK for the publisher: reason=%v", reason)
	}
	// Two exchanges completed first, so the identifier allocator has moved past 1 and the
	// comparison after the resume is not vacuous — a fresh allocator would produce 1 too.
	for i, payload := range []string{"burn-1", "burn-2"} {
		pi := uint16(10 + i)
		testMQTTPublishV5(t, pc, 2, pi, topic, []byte(payload))
		testMQTTReadPIPacket(mqttPacketPubRec, t, pr, pi)
		testQoS2SendPubRel(t, pc, pi)
		testMQTTReadPIPacket(mqttPacketPubComp, t, pr, pi)
		_, spi := testMQTTReadPublishV5(t, ra, topic, []byte(payload))
		testMQTTSendPIPacket(mqttPacketPubRec, t, ca, spi)
		testMQTTReadPIPacket(mqttPacketPubRel, t, ra, spi)
		testMQTTSendPIPacket(mqttPacketPubComp, t, ca, spi)
	}
	testMQTTPublishV5(t, pc, 2, 1, topic, []byte("payload"))
	testMQTTReadPIPacket(mqttPacketPubRec, t, pr, 1)
	testQoS2SendPubRel(t, pc, 1)
	testMQTTReadPIPacket(mqttPacketPubComp, t, pr, 1)

	if qos, _ := testMQTTReadPublishV5(t, ra, topic, []byte("payload")); qos != 2 {
		t.Fatalf("delivered QoS=%v, want 2", qos)
	}
	piA := uint16(0)
	sessA := testMQTTResidentSession(t, a.s, clientID)
	sessA.mu.Lock()
	for p := range sessA.win.t.byPI {
		piA = max(piA, p)
	}
	sessA.mu.Unlock()
	if piA <= 1 {
		t.Fatalf("packet identifier %d is what a fresh allocator would produce; the comparison after the resume would prove nothing", piA)
	}
	if piA == 0 {
		t.Fatal("expected an in-flight delivery on broker A")
	}

	if codes := testMQTTUnsubV5(t, ca, ra, 2, []string{topic}); len(codes) != 1 || codes[0] != mqttReasonSuccess {
		t.Fatalf("UNSUBACK on broker A: %v", codes)
	}
	testMQTTFlush(t, ca, nil, ra)
	if n, st := testDrainCount(sessA), testWindowState(sessA, piA); n != 1 || st != "p" {
		t.Fatalf("broker A should drain the started delivery and hold it at p: %d drains, window %q", n, st)
	}

	// The release's write is refused outright, and so is every retry of it, until broker B owns the
	// session. Nothing is stored, and no PUBREL is sent for it.
	var refused atomic.Int32
	mqttTestQoS2WindowStoreHook.Set(func(string, []byte) error {
		refused.Add(1)
		return errDrainTestSaveFailed
	})
	defer mqttTestQoS2WindowStoreHook.Set(nil)
	testMQTTSendPIPacket(mqttPacketPubRec, t, ca, piA)
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		if refused.Load() == 0 {
			return errors.New("the release was never written, so nothing here is tested")
		}
		return nil
	})
	testMQTTExpectNothingFor(t, ra, time.Second)
	ca.Close()

	// Broker B rebuilds from the record alone, which says the exchange never got past its PUBREC, so the
	// payload is re-offered and completes.
	cb, rb := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: clientID, props: mqttV5ConnPropsSessionExpiry(300)},
		b.opts.MQTT.Host, b.opts.MQTT.Port)
	defer cb.Close()
	sp, reason, _ := testMQTTReadConnAckV5(t, rb)
	if reason != mqttReasonSuccess {
		t.Fatalf("CONNACK on broker B: reason=%v", reason)
	}
	if !sp {
		t.Fatal("broker B must report Session Present")
	}
	mqttTestQoS2WindowStoreHook.Set(nil)

	qos, piB := testMQTTReadPublishV5(t, rb, topic, []byte("payload"))
	if qos != 2 {
		t.Fatalf("broker B delivered QoS=%v, want 2", qos)
	}
	// Under the ORIGINAL identifier, which the window record preserved: that separates "re-offered as the
	// same exchange" from "restarted as a new message".
	if piB != piA {
		t.Fatalf("broker B re-offered under packet identifier %d, want the original %d: the window record did not restore it",
			piB, piA)
	}
	testMQTTSendPIPacket(mqttPacketPubRec, t, cb, piB)
	testMQTTReadPIPacket(mqttPacketPubRel, t, rb, piB)
	testMQTTSendPIPacket(mqttPacketPubComp, t, cb, piB)
	testMQTTFlush(t, cb, nil, rb)

	sessB := testMQTTResidentSession(t, b.s, clientID)
	checkFor(t, testMQTTTimeout, 50*time.Millisecond, func() error {
		if n := testDrainCount(sessB); n != 0 {
			return fmt.Errorf("broker B still holds %d drain(s)", n)
		}
		return nil
	})
	testMQTTExpectNothingFor(t, rb, 2*time.Second)
}
