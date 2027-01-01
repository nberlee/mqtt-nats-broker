//go:build mqtt_fulltests

package mqtt

import (
	"errors"
	"testing"
	"time"
)

// TestFlushAfterTheExchangeEndedFollowsAPubRelWrittenAcrossThePubComp stages the one PUBREL a
// flush after a PUBCOMP can meet that the PUBCOMP did not precede: a retransmission the window's writer
// took up before the PUBCOMP and that is held before its write until after the broker processed it.
// A PUBCOMP does not revoke that write (sendWindowPubRel), so the PUBREL still goes out.
// testCompleteQoS2PastRetransmissions waits for the exchange to END in the session, which includes
// that write returning, so the flush's PINGRESP follows the PUBREL and the silence after it holds.
// Without that wait the PINGRESP overtakes the held PUBREL and the silence fails: this is the
// witness that the wait, not the timing, orders them.
//
// NOT parallel: the frame hook is process-global.
func TestFlushAfterTheExchangeEndedFollowsAPubRelWrittenAcrossThePubComp(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 250 * time.Millisecond
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: "pubrel-across", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: "across", qos: 2}}, []byte{2})
	testMQTTFlush(t, c, nil, r)
	sess := testMQTTResidentSession(t, s, "pubrel-across")

	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "pubrel-across-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	since := time.Now()
	testMQTTPublish(t, pc, pr, 2, false, false, "across", 1, []byte("m"))
	pi := testMQTTCheckPubMsgNoAck(t, c, r, "across", mqttPubQoS2, []byte("m"))
	x := &testRetransmitted{qos: 2, pi: pi, topic: "across", payload: "m", since: since, ackWait: o.MQTT.AckWait}

	pubRecAt := time.Now()
	testMQTTSendPIPacket(mqttPacketPubRec, t, c, pi)
	testReadPubRelPastRetransmissions(t, r, x)

	// The PUBREL's AckWait retransmission: held before its write until the PUBCOMP has been processed.
	held, release := testHoldWindowFrames(t, mqttPacketPubRel, func(got *mqttSession) bool { return got == sess })
	checkFor(t, 10*time.Second, 2*time.Millisecond, func() error {
		if held.Load() == 0 {
			return errors.New("fixture: the PUBREL was never retransmitted")
		}
		return nil
	})
	testMQTTSendPIPacket(mqttPacketPubComp, t, c, pi)
	// Released once the PUBCOMP had time to be processed; the exchange can only end after the
	// held write returns.
	go func() {
		time.Sleep(300 * time.Millisecond)
		release()
	}()
	ended := testAwaitPubRelEnded(t, sess, pi)
	testFlushPastPubRelRepeats(t, c, r, testPubRelRepeats{pi: pi, pubRecAt: pubRecAt, endedAt: ended, ackWait: o.MQTT.AckWait})
	testMQTTExpectNothing(t, r)

	// The witness's own reading of the end, independent of the helper under test: once the held
	// write has returned and the exchange is over, nothing may still be on its way. A PUBREL the
	// flush did not read past arrives here.
	checkFor(t, 10*time.Second, 2*time.Millisecond, func() error {
		if n := len(testStoredWindow(t, sess).E); n != 0 {
			return errors.New("the exchange has not ended")
		}
		return nil
	})
	testMQTTExpectNothing(t, r)
}
