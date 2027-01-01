//go:build mqtt_fulltests

package mqtt

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// testMQTTResidentSession returns the broker's in-memory session for a client ID,
// which is where the PUBLISH/PUBREL tracking these tests assert on lives.
func testMQTTResidentSession(t testing.TB, s *Server, clientID string) *mqttSession {
	t.Helper()
	asm := testMQTTGetGlobalASM(t, s)
	asm.mu.RLock()
	sess := asm.sessions[clientID]
	asm.mu.RUnlock()
	if sess == nil {
		t.Fatalf("no resident session for client %q; it should have survived", clientID)
	}
	return sess
}

// TestMQTTStoredPubRelIsDeliveredWithoutASubscription pins that a resumed session sends the PUBREL it
// owes on the strength of the stored window alone: it has no subscription, and the drain its UNSUBSCRIBE
// left claims nothing, since it only keeps the consumer until the window no longer names it.
//
// The broker is RESTARTED, which is what makes this a real test: a same-process reconnect reuses the
// session object and its resident window. Across a restart there is none, and this session does not
// re-subscribe, so a resume that asked for a subscription or a claim first would leave the client holding
// a packet identifier it can never complete.
func TestMQTTStoredPubRelIsDeliveredWithoutASubscription(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: "relonly"}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: "relonly/topic", qos: 2}}, []byte{2})
	testMQTTFlush(t, c, nil, r)

	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "relonlypub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTSendPublishPacket(t, pc, 2, false, false, "relonly/topic", 1, []byte("payload"))
	testMQTTReadPIPacket(mqttPacketPubRec, t, pr, 1)
	testQoS2SendPubRel(t, pc, 1)
	testMQTTReadPIPacket(mqttPacketPubComp, t, pr, 1)

	// PUBREC but never PUBCOMP: a PUBREL is now stored and unacked.
	pi := testMQTTCheckPubMsgNoAck(t, c, r, "relonly/topic", mqttPubQoS2, []byte("payload"))
	testMQTTSendPIPacket(mqttPacketPubRec, t, c, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, r, pi)

	// The source is acknowledged at the PUBCOMP only, so the UNSUBSCRIBE keeps the consumer as a drain.
	testMQTTUnsub(t, 2, c, r, []*mqttFilter{{filter: "relonly/topic"}})
	testMQTTFlush(t, c, nil, r)

	sess := testMQTTResidentSession(t, s, "relonly")
	sess.mu.Lock()
	subs, cons, drains := len(sess.subs), len(sess.cons), len(sess.drains)
	sess.mu.Unlock()
	if subs != 0 || cons != 0 || drains != 1 {
		t.Fatalf("this test needs a session with no subscription, got %d subscriptions, %d consumers, %d drains", subs, cons, drains)
	}
	if n := testDrainClaims(sess); n != 0 {
		t.Fatalf("this test needs a drain that claims nothing, got %d claims", n)
	}
	if state := testWindowState(sess, pi); state != mqttQoS2WinReleased {
		t.Fatalf("this test needs an exchange past its PUBREC, the window holds it at %q", state)
	}

	// Restart, so nothing in memory can stand in for the stored window.
	dir := strings.TrimSuffix(s.JetStreamConfig().StoreDir, JetStreamStoreDir)
	s.Shutdown()
	c.Close()
	pc.Close()
	o.MQTT.Port = -1
	testSetStoreDir(o, dir)
	s = testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: "relonly"}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)

	// No re-SUBSCRIBE: the resume alone must send it.
	testMQTTReadPIPacket(mqttPacketPubRel, t, r2, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, c2, pi)
	testMQTTFlush(t, c2, nil, r2)
	// The PUBCOMP ends both: the exchange, and with it the drain.
	sess = testMQTTResidentSession(t, s, "relonly")
	checkFor(t, 5*time.Second, 25*time.Millisecond, func() error {
		if n, d := testWindowEntries(sess), testDrainCount(sess); n != 0 || d != 0 {
			return fmt.Errorf("%d exchanges in the window and %d drains outlived the PUBCOMP", n, d)
		}
		return nil
	})
}
