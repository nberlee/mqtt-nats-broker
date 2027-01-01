//go:build mqtt_fulltests

package mqtt

import (
	"sync"
	"testing"
	"time"
)

// TestMQTTInflightStrandedReservationOverADeletedConsumerIsReleased is issue #104 end to end,
// through real brokers with NO source-state hook anywhere: the classifier has to answer
// Lost by itself, from a consumer this test really deletes.
//
//  1. A confirmed pair whose PUBLISH never went out: the send section is aborted at
//     mqttMarkerSendReserved, so the marker survives and the client sees nothing.
//  2. Delete the source consumer. The classifiers answer Lost, and no offer of the source is
//     left that could end the pair.
//  3. The client resumes on a second broker while its connection to the first still stands. That
//     matters: a connection that closes first gives a never sent shared delivery up itself
//     (purgeSharedPending), so the pair reaches a resume only from a broker that did not get to it.
//     Before issue #104 the resume restored the pair with its marker, its mapping and no ack
//     subject, and nothing could ever release it. Now it is consumed.
func TestMQTTInflightStrandedReservationOverADeletedConsumerIsReleased(t *testing.T) {
	// NOT parallel: the send-window hook is process-global.
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 500 * time.Millisecond
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	oB := testMQTTDefaultOptions()
	oB.MQTT.AckWait = o.MQTT.AckWait
	testSetStoreDir(oB, testStoreDir(o))
	sB := testMQTTRunServer(t, oB)
	defer sB.Shutdown()

	const clientID = "f102-e2e"
	// The only member of a shared subscription at QoS 1: the register this witness strands names its
	// source, and only such a delivery has one.
	sub, subr := testMQTTConnectFor(t, "$share/g/foo", &mqttConnInfo{clientID: clientID, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer sub.Close()
	testMQTTCheckConnAck(t, subr, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, sub, subr, []*mqttFilter{{filter: "$share/g/foo", qos: 1}}, []byte{1})
	testMQTTFlush(t, sub, nil, subr)

	pub, pubr := testMQTTConnect(t, &mqttConnInfo{clientID: "f102-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)

	// Two completed exchanges first, so the identifier under test is not the one a fresh
	// allocator would hand out and the release assertion cannot pass by accident.
	for _, payload := range []string{"one", "two"} {
		since := time.Now()
		testMQTTPublish(t, pub, pubr, 1, false, false, "foo", 1, []byte(payload))
		pi := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQos1, []byte(payload))
		testInflightCompletePastRetransmissions(t, sub, subr, testInflightSession(t, s, clientID), &testRetransmitted{qos: 1, pi: pi, topic: "foo",
			payload: payload, since: since, ackWait: o.MQTT.AckWait})
	}

	// (1) The pair confirms and the send aborts before any byte leaves. Every section for
	// this delivery is aborted, not just the first: an AckWait re-offer would otherwise
	// delete the marker and turn the exchange possibly-attempted.
	confirmed := make(chan uint16, 1)
	var once sync.Once
	restoreSend := setMQTTTestMarkerSendWindowHook(func(sess *mqttSession, pi uint16, window string) bool {
		// THIS SESSION ONLY. The hook is process-global, and a delivery of any other session in
		// the binary reaching its send window first would otherwise be the one stopped — its
		// identifier captured here, while this test's own PUBLISH went out and made the entry
		// possibly-attempted, which the reap then rightly refuses to release.
		if window != mqttMarkerSendReserved || sess.id != clientID {
			return true
		}
		once.Do(func() { confirmed <- pi })
		return false
	})
	defer restoreSend()
	testMQTTPublish(t, pub, pubr, 1, false, false, "foo", 1, []byte("stranded"))
	var pi uint16
	select {
	case pi = <-confirmed:
	case <-time.After(5 * time.Second):
		t.Fatal("the send section never opened after the pair was confirmed")
	}
	if pi <= 1 {
		t.Fatalf("packet identifier %d is what a fresh allocator would produce", pi)
	}
	testMQTTExpectNothing(t, subr)

	asm, sessA := testMQTTGetAccountSessionManager(t, s, clientID), testInflightSession(t, s, clientID)
	testMQTTWaitSendSectionClosed(t, sessA, pi)
	sessA.mu.Lock()
	idHash, gen := sessA.idHash, sessA.gen
	ack := sessA.pendingPublish[pi]
	var srcDur string
	if ack != nil {
		srcDur = ack.jsDur
	}
	sessA.mu.Unlock()
	if ack == nil {
		t.Fatalf("fixture: no live entry for %d", pi)
	}
	regSubj := mqttInflightSubject(idHash, gen, pi)
	markerSubj := regSubj + "." + mqttInflightMarkerSuffix
	pairStands := func(when string) {
		t.Helper()
		for _, subj := range []string{regSubj, markerSubj} {
			if smsg, err := asm.jsa.loadLastMsgFor(mqttSessStreamName, subj); err != nil || smsg == nil {
				t.Fatalf("fixture: %q must stand %s, or the pair is not proven-unsent: msg=%v err=%v", subj, when, smsg, err)
			}
		}
	}
	pairStands("after an aborted send")

	// (2) Now the consumer goes, and with it every offer of the source.
	if _, err := asm.jsa.deleteConsumer(mqttStreamName, srcDur, true, mqttDeleteForeground); err != nil {
		t.Fatalf("delete the source consumer: %v", err)
	}
	reg, _, err := asm.jsa.loadInflightRecord(regSubj)
	if err != nil || reg == nil {
		t.Fatalf("fixture: the register does not load: %v", err)
	}
	if st := asm.inflightSourceState(reg); st != mqttInflightSourceLost {
		t.Fatalf("fixture: the source classifies %v over a deleted consumer, want lost", st)
	}
	pairStands("until the resume")

	// (3) The resume on the second broker.
	restoreSend()
	subB, subrB := testInflightSharedReconnect(t, oB, clientID)
	defer subB.Close()
	sess := testInflightSession(t, sB, clientID)

	sess.mu.Lock()
	_, restored := sess.pendingPublish[pi]
	sess.mu.Unlock()
	if !restored {
		waitFor(t, "the withdrawn exchange's custody to let go of the identifier", func() bool {
			sess.mu.Lock()
			defer sess.mu.Unlock()
			return !sess.custody.holdsPI(pi)
		})
	}
	sess.mu.Lock()
	charge := sess.receiveMaxOccupancyLocked()
	sess.mu.Unlock()

	// Restored, it would have its marker and mapping and an EMPTY ack subject, so the reap could
	// never scan it and no consumer remains to offer the source.
	if restored {
		t.Fatalf("packet identifier %d was restored over a Lost source: with no ack subject "+
			"and no consumer, nothing can ever release it", pi)
	}
	if charge != 0 {
		t.Fatalf("the released exchange still charges Receive Maximum, got %d", charge)
	}
	if smsg, _ := asm.jsa.loadLastMsgFor(mqttSessStreamName, regSubj); smsg != nil {
		t.Fatal("the durable register survived the release")
	}
	if smsg, _ := asm.jsa.loadLastMsgFor(mqttSessStreamName, markerSubj); smsg != nil {
		t.Fatal("the unsent marker survived the release")
	}

	// And the session still works: a fresh publication is delivered over the repaired
	// subscription. Checked AFTER the assertions above, because "nothing arrived" would
	// also be the symptom of a subscription repair that failed for unrelated reasons.
	since := time.Now()
	testMQTTPublish(t, pub, pubr, 1, false, false, "foo", 1, []byte("after"))
	got := testMQTTCheckPubMsgNoAck(t, subB, subrB, "foo", mqttPubQos1, []byte("after"))
	testInflightCompletePastRetransmissions(t, subB, subrB, sess, &testRetransmitted{qos: 1, pi: got, topic: "foo",
		payload: "after", since: since, ackWait: o.MQTT.AckWait})
}
