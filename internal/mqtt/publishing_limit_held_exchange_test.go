//go:build mqtt_fulltests

package mqtt

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
)

// TestPublishingLimitSparesAHeldQoS2Exchange drives the PUBLISH entry path under auth
// passthrough. A QoS 2 exchange the broker already holds is answered from its hold when it is
// retransmitted, whatever the publishing limit of the connection that resends it: ownership
// passed at PUBREC, and the release completes under the admission already decided. The
// same publication on a fresh identifier is a new hold and is refused, writing nothing.
func TestPublishingLimitSparesAHeldQoS2Exchange(t *testing.T) {
	broker, s := authzBroker(t, authzConfOneAccount)
	_ = broker
	addr := s.Addr().String()
	host, port := addr[:strings.LastIndex(addr, ":")], 0
	if _, err := fmt.Sscanf(addr[strings.LastIndex(addr, ":")+1:], "%d", &port); err != nil {
		t.Fatalf("broker address %q: %v", addr, err)
	}
	conn, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "held-limit", cleanStart: true, keepAlive: 60, user: "alice", pass: "pw"}, host, port)
	defer conn.Close()
	if _, rc, _ := testMQTTReadConnAckV5(t, r); rc != mqttConnAckRCConnectionAccepted {
		t.Fatalf("CONNACK 0x%x", rc)
	}
	c := clientByID(t, s, "held-limit")

	const topic = "allowed/held"
	send := func(pi uint16, dup bool, payload string) {
		t.Helper()
		vh := newMQTTWriter(0)
		vh.WriteBytes([]byte(topic))
		vh.WriteUint16(pi)
		vh.WriteVarInt(0)
		vh.Write([]byte(payload))
		flags := byte(2 << 1)
		if dup {
			flags |= 0x08
		}
		w := newMQTTWriter(0)
		w.WriteByte(mqttPacketPub | flags)
		w.WriteVarInt(vh.Len())
		w.Write(vh.Bytes())
		if _, err := testMQTTWrite(conn, w.Bytes()); err != nil {
			t.Fatalf("writing PUBLISH: %v", err)
		}
	}

	send(7, false, "held")
	if reason, _ := testMQTTReadPubRecV5(t, r, 7); reason != mqttReasonSuccess {
		t.Fatalf("fixture: the first PUBLISH must be held, got PUBREC 0x%x", reason)
	}
	heldSubject := c.mqttQoS2InternalSubject(7)
	before := loadQoS2HoldForAuthz(t, c, heldSubject)

	// The connection's limit now admits none of these publications: every one of them is
	// over it.
	if !c.ownNRC {
		t.Fatal("fixture: the client must own a per-client connection under auth passthrough")
	}
	atomic.StoreInt32(&c.pubLimit, 8)

	for _, payload := range []string{"held", strings.Repeat("x", 64)} {
		send(7, true, payload)
		if reason, _ := testMQTTReadPubRecV5(t, r, 7); reason != mqttReasonSuccess {
			t.Fatalf("a retransmission of a held exchange must be answered from its hold, got PUBREC 0x%x", reason)
		}
	}
	after := loadQoS2HoldForAuthz(t, c, heldSubject)
	if after.gen != before.gen || after.state != mqttQoS2Held || string(after.stored.Data) != "held" {
		t.Fatalf("the held exchange changed: generation %q -> %q, state %v, payload %q",
			before.gen, after.gen, after.state, after.stored.Data)
	}

	// Control: the same publication on a free identifier is a new hold, over the limit.
	send(8, false, "held")
	if reason, _ := testMQTTReadPubRecV5(t, r, 8); reason != mqttReasonQuotaExceeded {
		t.Fatalf("a new QoS 2 hold over the identity's publishing limit must be refused 0x%x, got 0x%x", mqttReasonQuotaExceeded, reason)
	}
	rec, _, err := c.mqtt.asm.loadQoS2Record(c.mqttQoS2InternalSubject(8))
	if err != nil {
		t.Fatalf("reading back the refused identifier: %v", err)
	}
	if rec != nil {
		t.Fatalf("a refused publication left a hold behind (state %v)", rec.state)
	}
}
