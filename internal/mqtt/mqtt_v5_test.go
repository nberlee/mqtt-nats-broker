//go:build mqtt_fulltests

// Copyright 2026 The NATS Authors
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

package mqtt

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// mqttV5ConnInfo describes an MQTT 5.0 CONNECT to craft. props/willProps are
// raw, already-encoded properties bodies (without the leading length varint);
// nil means an empty properties block.
type mqttV5ConnInfo struct {
	clientID   string
	cleanStart bool
	keepAlive  uint16
	props      []byte
	will       *mqttWill
	willProps  []byte
	user       string
	pass       string
}

func mqttV5CreateConnect(ci *mqttV5ConnInfo) []byte {
	flags := byte(0)
	if ci.cleanStart {
		flags |= mqttConnFlagCleanSession
	}
	if ci.will != nil {
		flags |= mqttConnFlagWillFlag | (ci.will.qos << 3)
		if ci.will.retain {
			flags |= mqttConnFlagWillRetain
		}
	}
	if ci.user != _EMPTY_ {
		flags |= mqttConnFlagUsernameFlag
	}
	if ci.pass != _EMPTY_ {
		flags |= mqttConnFlagPasswordFlag
	}

	vh := newMQTTWriter(0)
	vh.WriteString(string(mqttProtoName))
	vh.WriteByte(mqttProtoLevel5)
	vh.WriteByte(flags)
	vh.WriteUint16(ci.keepAlive)
	vh.WriteVarInt(len(ci.props))
	vh.Write(ci.props)
	vh.WriteString(ci.clientID)
	if ci.will != nil {
		vh.WriteVarInt(len(ci.willProps))
		vh.Write(ci.willProps)
		vh.WriteBytes(ci.will.topic)
		vh.WriteBytes(ci.will.message)
	}
	if ci.user != _EMPTY_ {
		vh.WriteString(ci.user)
	}
	if ci.pass != _EMPTY_ {
		vh.WriteBytes([]byte(ci.pass))
	}

	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketConnect)
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())
	return w.Bytes()
}

// testMQTTConnectV5 dials, sends a v5 CONNECT and returns the connection and a
// reader positioned to read the CONNACK.
func testMQTTConnectV5(t testing.TB, ci *mqttV5ConnInfo, host string, port int) (net.Conn, *mqttReader) {
	t.Helper()
	addr := net.JoinHostPort(host, fmt.Sprintf("%d", port))
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Error dialing: %v", err)
	}
	if _, err := testMQTTWrite(c, mqttV5CreateConnect(ci)); err != nil {
		t.Fatalf("Error writing connect: %v", err)
	}
	mr := &mqttReader{reader: c}
	return c, mr
}

// testMQTTReadConnAckV5 reads and validates an MQTT 5.0 CONNACK, returning the
// session-present flag, the reason code and the parsed properties.
func testMQTTReadConnAckV5(t testing.TB, r *mqttReader) (bool, byte, *mqttProperties) {
	t.Helper()
	b, pl := testMQTTReadPacket(t, r)
	if pt := b & mqttPacketMask; pt != mqttPacketConnectAck {
		t.Fatalf("Expected CONNACK (%x), got %x", mqttPacketConnectAck, pt)
	}
	start := r.pos
	caf, err := r.readByte("connack flags")
	if err != nil {
		t.Fatalf("Error reading connack flags: %v", err)
	}
	if caf&0xfe != 0 {
		t.Fatalf("CONNACK flag bits 7-1 must be 0, got %x", caf)
	}
	reason, err := r.readByte("reason code")
	if err != nil {
		t.Fatalf("Error reading reason code: %v", err)
	}
	props, err := r.readProperties(mqttPacketConnectAck)
	if err != nil {
		t.Fatalf("Error reading CONNACK properties: %v", err)
	}
	if consumed := r.pos - start; consumed != pl {
		t.Fatalf("CONNACK remaining length is %d but consumed %d bytes", pl, consumed)
	}
	return caf&1 == 1, reason, props
}

// ---- SUBSCRIBE / PUBLISH / UNSUBSCRIBE v5 crafting ----

type mqttV5SubFilter struct {
	topic string
	opts  byte // subscription options byte (QoS in bits 0-1)
}

func testMQTTSubV5(t testing.TB, c net.Conn, r *mqttReader, pi uint16, filters []mqttV5SubFilter) []byte {
	t.Helper()
	return testMQTTSubV5Props(t, c, r, pi, nil, filters)
}

// testMQTTSubV5Props sends a SUBSCRIBE whose variable header carries the given
// raw properties block (length prefix + body); a nil props block is encoded as a
// single 0 length byte (empty properties).
func testMQTTSubV5Props(t testing.TB, c net.Conn, r *mqttReader, pi uint16, props []byte, filters []mqttV5SubFilter) []byte {
	t.Helper()
	codes, _ := testMQTTSubV5PropsEx(t, c, r, pi, props, filters)
	return codes
}

// testMQTTSubV5PropsEx is testMQTTSubV5Props but also returns the SUBACK's parsed
// properties (e.g. to assert a Reason String).
func testMQTTSubV5PropsEx(t testing.TB, c net.Conn, r *mqttReader, pi uint16, props []byte, filters []mqttV5SubFilter) ([]byte, *mqttProperties) {
	t.Helper()
	vh := newMQTTWriter(0)
	vh.WriteUint16(pi)
	if len(props) > 0 {
		vh.Write(props)
	} else {
		vh.WriteVarInt(0) // empty properties
	}
	for _, f := range filters {
		vh.WriteBytes([]byte(f.topic))
		vh.WriteByte(f.opts)
	}
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketSub | mqttSubscribeFlags)
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("Error writing SUBSCRIBE: %v", err)
	}

	// Read SUBACK: PI + properties + one reason code per filter.
	b, pl := testMQTTReadPacket(t, r)
	if pt := b & mqttPacketMask; pt != mqttPacketSubAck {
		t.Fatalf("Expected SUBACK (%x), got %x", mqttPacketSubAck, pt)
	}
	start := r.pos
	rpi, err := r.readUint16("suback pi")
	if err != nil || rpi != pi {
		t.Fatalf("Expected SUBACK pi=%v, got %v (err=%v)", pi, rpi, err)
	}
	sprops, err := r.readProperties(mqttPacketSubAck)
	if err != nil {
		t.Fatalf("Error reading SUBACK properties: %v", err)
	}
	codes := make([]byte, 0, len(filters))
	for r.pos-start < pl {
		rc, err := r.readByte("suback reason code")
		if err != nil {
			t.Fatalf("Error reading SUBACK reason code: %v", err)
		}
		codes = append(codes, rc)
	}
	if len(codes) != len(filters) {
		t.Fatalf("Expected %d SUBACK reason codes, got %d", len(filters), len(codes))
	}
	return codes, sprops
}

func testMQTTUnsubV5(t testing.TB, c net.Conn, r *mqttReader, pi uint16, topics []string) []byte {
	t.Helper()
	codes, _ := testMQTTUnsubV5Ex(t, c, r, pi, topics)
	return codes
}

// testMQTTUnsubV5Ex is testMQTTUnsubV5 but also returns the UNSUBACK's parsed
// properties (e.g. to assert a Reason String).
func testMQTTUnsubV5Ex(t testing.TB, c net.Conn, r *mqttReader, pi uint16, topics []string) ([]byte, *mqttProperties) {
	t.Helper()
	vh := newMQTTWriter(0)
	vh.WriteUint16(pi)
	vh.WriteVarInt(0) // empty properties
	for _, tp := range topics {
		vh.WriteBytes([]byte(tp))
	}
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketUnsub | mqttUnsubscribeFlags)
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("Error writing UNSUBSCRIBE: %v", err)
	}

	b, pl := testMQTTReadPacket(t, r)
	if pt := b & mqttPacketMask; pt != mqttPacketUnsubAck {
		t.Fatalf("Expected UNSUBACK (%x), got %x", mqttPacketUnsubAck, pt)
	}
	start := r.pos
	rpi, err := r.readUint16("unsuback pi")
	if err != nil || rpi != pi {
		t.Fatalf("Expected UNSUBACK pi=%v, got %v (err=%v)", pi, rpi, err)
	}
	uprops, err := r.readProperties(mqttPacketUnsubAck)
	if err != nil {
		t.Fatalf("Error reading UNSUBACK properties: %v", err)
	}
	codes := make([]byte, 0, len(topics))
	for r.pos-start < pl {
		rc, err := r.readByte("unsuback reason code")
		if err != nil {
			t.Fatalf("Error reading UNSUBACK reason code: %v", err)
		}
		codes = append(codes, rc)
	}
	return codes, uprops
}

func testMQTTPublishV5(t testing.TB, c net.Conn, qos byte, pi uint16, topic string, payload []byte) {
	t.Helper()
	flags := qos << 1
	vh := newMQTTWriter(0)
	vh.WriteBytes([]byte(topic))
	if qos > 0 {
		vh.WriteUint16(pi)
	}
	vh.WriteVarInt(0) // empty properties
	vh.Write(payload)
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketPub | flags)
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("Error writing PUBLISH: %v", err)
	}
}

// testMQTTPubV5SelfEcho publishes a QoS1 message on a topic the same connection
// is subscribed to without No Local, then consumes both the PUBACK for the
// publish and the echoed PUBLISH (acking it) in whichever order they arrive: the
// server may begin onward delivery before it enqueues the PUBACK, so the order
// is not deterministic. It asserts the echo's topic and payload.
func testMQTTPubV5SelfEcho(t testing.TB, c net.Conn, r *mqttReader, pi uint16, topic string, payload []byte) {
	t.Helper()
	vh := newMQTTWriter(0)
	vh.WriteBytes([]byte(topic))
	vh.WriteUint16(pi)
	vh.WriteVarInt(0) // empty properties
	vh.Write(payload)
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketPub | (1 << 1))
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("Error writing PUBLISH: %v", err)
	}

	var gotAck, gotEcho bool
	for !(gotAck && gotEcho) {
		b, pl := testMQTTReadPacket(t, r)
		start := r.pos
		switch b & mqttPacketMask {
		case mqttPacketPubAck:
			if gotAck {
				t.Fatal("received two PUBACKs")
			}
			rpi, err := r.readUint16("puback pi")
			if err != nil || rpi != pi {
				t.Fatalf("Expected PUBACK pi=%v, got %v (err=%v)", pi, rpi, err)
			}
			gotAck = true
		case mqttPacketPub:
			if gotEcho {
				t.Fatal("received two PUBLISHes")
			}
			etopic, err := r.readBytes("topic", false)
			if err != nil {
				t.Fatalf("Error reading topic: %v", err)
			}
			epi, err := r.readUint16("pi")
			if err != nil {
				t.Fatalf("Error reading pi: %v", err)
			}
			if _, err := r.readProperties(mqttPropsContextPubOut); err != nil {
				t.Fatalf("Error reading PUBLISH properties: %v", err)
			}
			egot := r.buf[r.pos : start+pl]
			if string(etopic) != topic || string(egot) != string(payload) {
				t.Fatalf("Expected echo %q=%q, got %q=%q", topic, payload, etopic, egot)
			}
			pa := [4]byte{mqttPacketPubAck, 0x2, byte(epi >> 8), byte(epi)}
			if _, err := testMQTTWrite(c, pa[:]); err != nil {
				t.Fatalf("Error writing PUBACK: %v", err)
			}
			gotEcho = true
		default:
			t.Fatalf("Expected PUBACK or PUBLISH, got %x", b&mqttPacketMask)
		}
		// Consume the whole packet so the reader stays aligned for the next one.
		r.pos = start + pl
	}
}

// testMQTTReadPubCheckRetainV5 reads a delivered v5 PUBLISH, validates its
// topic, payload and RETAIN flag, and acks a QoS1 delivery.
func testMQTTReadPubCheckRetainV5(t testing.TB, c net.Conn, r *mqttReader, expTopic string, expPayload []byte, expRetain bool) {
	t.Helper()
	b, pl := testMQTTReadPacket(t, r)
	if pt := b & mqttPacketMask; pt != mqttPacketPub {
		t.Fatalf("Expected PUBLISH (%x), got %x", mqttPacketPub, pt)
	}
	if got := b&mqttPubFlagRetain != 0; got != expRetain {
		t.Fatalf("Expected RETAIN=%v for %q, got %v", expRetain, expTopic, got)
	}
	start := r.pos
	qos := mqttGetQoS(b & mqttPacketFlagMask)
	topic, err := r.readBytes("topic", false)
	if err != nil {
		t.Fatalf("Error reading topic: %v", err)
	}
	if string(topic) != expTopic {
		t.Fatalf("Expected topic %q, got %q", expTopic, topic)
	}
	var pi uint16
	if qos > 0 {
		if pi, err = r.readUint16("pi"); err != nil {
			t.Fatalf("Error reading pi: %v", err)
		}
	}
	if _, err := r.readProperties(mqttPropsContextPubOut); err != nil {
		t.Fatalf("Error reading PUBLISH properties: %v", err)
	}
	got := r.buf[r.pos : start+pl]
	if string(got) != string(expPayload) {
		t.Fatalf("Expected payload %q, got %q", expPayload, got)
	}
	r.pos = start + pl
	if qos == 1 {
		pa := [4]byte{mqttPacketPubAck, 0x2, byte(pi >> 8), byte(pi)}
		if _, err := testMQTTWrite(c, pa[:]); err != nil {
			t.Fatalf("Error writing PUBACK: %v", err)
		}
	}
}

// testMQTTReadPublishV5 reads a PUBLISH delivered by the server to a v5 client
// and validates the topic and payload. It returns the QoS and packet id.
func testMQTTReadPublishV5(t testing.TB, r *mqttReader, expTopic string, expPayload []byte) (byte, uint16) {
	t.Helper()
	b, pl := testMQTTReadPacket(t, r)
	if pt := b & mqttPacketMask; pt != mqttPacketPub {
		t.Fatalf("Expected PUBLISH (%x), got %x", mqttPacketPub, pt)
	}
	start := r.pos
	qos := mqttGetQoS(b & mqttPacketFlagMask)
	topic, err := r.readBytes("topic", false)
	if err != nil {
		t.Fatalf("Error reading topic: %v", err)
	}
	if string(topic) != expTopic {
		t.Fatalf("Expected topic %q, got %q", expTopic, topic)
	}
	var pi uint16
	if qos > 0 {
		if pi, err = r.readUint16("pi"); err != nil {
			t.Fatalf("Error reading pi: %v", err)
		}
	}
	// v5: a properties block precedes the payload.
	if _, err := r.readProperties(mqttPropsContextPubOut); err != nil {
		t.Fatalf("Error reading PUBLISH properties: %v", err)
	}
	payloadLen := pl - (r.pos - start)
	if payloadLen < 0 || r.pos+payloadLen > len(r.buf) {
		t.Fatalf("Invalid payload length %d", payloadLen)
	}
	got := r.buf[r.pos : r.pos+payloadLen]
	r.pos += payloadLen
	if string(got) != string(expPayload) {
		t.Fatalf("Expected payload %q, got %q", expPayload, got)
	}
	return qos, pi
}

func testMQTTReadPubAck(t testing.TB, r *mqttReader, expPI uint16) {
	t.Helper()
	b, _ := testMQTTReadPacket(t, r)
	if pt := b & mqttPacketMask; pt != mqttPacketPubAck {
		t.Fatalf("Expected PUBACK (%x), got %x", mqttPacketPubAck, pt)
	}
	pi, err := r.readUint16("puback pi")
	if err != nil || pi != expPI {
		t.Fatalf("Expected PUBACK pi=%v, got %v (err=%v)", expPI, pi, err)
	}
}

// ---- Tests ----

// testMQTTDefaultOptionsV5 returns the default MQTT options. Every broker accepts
// 5.0; the helper is kept for the upstream call sites.
func testMQTTDefaultOptionsV5() *Options {
	return testMQTTDefaultOptions()
}

// NOTE: upstream's TestMQTTv5DisabledByDefault (v5 rejected with reason 0x84
// until explicitly enabled) is intentionally omitted from this fork: MQTT 5.0
// is always enabled here (the experimental opt-in gate was removed), so the
// test asserts behavior this broker does not — and will not — have. See
// docs/PROVENANCE.md.

func TestMQTTv5ConnectAndCapabilities(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "v5conn", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()

	sp, reason, props := testMQTTReadConnAckV5(t, r)
	if sp {
		t.Fatalf("Did not expect session present on a clean start")
	}
	if reason != mqttReasonSuccess {
		t.Fatalf("Expected success reason 0x%x, got 0x%x", mqttReasonSuccess, reason)
	}
	if props == nil {
		t.Fatal("Expected CONNACK properties")
	}
	// Maximum QoS must be absent: a value of 2 is illegal in this property, and
	// absence signals full QoS 2 support. Spec5 [3.2.2.3.4].
	if props.present[mqttPropMaxQoS] {
		t.Fatalf("Maximum QoS property must be omitted (absence => QoS 2), got %v", props.maxQoS)
	}
	// Retain / wildcard subscriptions are supported and advertised by absence
	// (their default is "available"), so they must not be sent explicitly.
	if props.present[mqttPropRetainAvailable] {
		t.Fatalf("Retain Available should be omitted (supported by default)")
	}
	if props.present[mqttPropWildcardSubAvailable] {
		t.Fatalf("Wildcard Subscription Available should be omitted (supported by default)")
	}
	// Shared subscriptions are implemented and advertised by absence (their
	// default is "available"), so the property must not be sent explicitly.
	if props.present[mqttPropSharedSubAvailable] {
		t.Fatalf("Shared Subscription Available should be omitted (supported by default)")
	}
	// Subscription identifiers are supported, so the property must be omitted
	// (absent => available).
	if props.present[mqttPropSubIDAvailable] {
		t.Fatalf("Subscription Identifier Available should be omitted (supported)")
	}
}

func TestMQTTv5AssignedClientID(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// Empty client ID with clean start: server assigns one and echoes it.
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()

	_, reason, props := testMQTTReadConnAckV5(t, r)
	if reason != mqttReasonSuccess {
		t.Fatalf("Expected success, got 0x%x", reason)
	}
	if props == nil || props.assignedClientID == _EMPTY_ {
		t.Fatalf("Expected an assigned client identifier, got %+v", props)
	}
}

func TestMQTTv5MalformedConnectProperties(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	userProp := func(k, v string) []byte {
		w := newMQTTWriter(0)
		w.WriteByte(mqttPropUserProperty)
		w.WriteString(k)
		w.WriteBytes([]byte(v))
		return w.Bytes()
	}

	for _, test := range []struct {
		name   string
		props  []byte
		reason byte
	}{
		{
			// A property not allowed in CONNECT (0x24 Maximum QoS is CONNACK-only)
			// is a Protocol Error. Spec5 [3.1.4.1].
			"property not allowed", []byte{mqttPropMaxQoS, 0x00}, mqttReasonProtocolError,
		},
		{
			// Spec5 [3.1.2.11.7]: Request Problem Information other than 0/1.
			"request problem info out of range", []byte{mqttPropRequestProblemInfo, 0x05}, mqttReasonProtocolError,
		},
		{
			// Spec5 [3.1.2.11.6]: Request Response Information other than 0/1.
			"request response info out of range", []byte{mqttPropRequestResponseInfo, 0x02}, mqttReasonProtocolError,
		},
		{
			// Spec5 [3.1.2.11.10]: Authentication Data without Authentication Method.
			"auth data without method", []byte{mqttPropAuthData, 0x00, 0x01, 0xAB}, mqttReasonProtocolError,
		},
		{
			// Spec5 [MQTT-1.5.4-1]: ill-formed UTF-8 in a property string is a
			// Malformed Packet.
			"invalid utf8 user property", userProp("k", "\xff\xfe"), mqttReasonMalformedPacket,
		},
		{
			// Spec5 [MQTT-1.5.4-2]: U+0000 in a property string is a Malformed Packet.
			"null in user property", userProp("k", "a\x00b"), mqttReasonMalformedPacket,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "bad", cleanStart: true, props: test.props}, o.MQTT.Host, o.MQTT.Port)
			defer c.Close()

			_, reason, _ := testMQTTReadConnAckV5(t, r)
			if reason != test.reason {
				t.Fatalf("Expected reason 0x%x, got 0x%x", test.reason, reason)
			}
		})
	}
}

func TestMQTTv5MalformedConnectConnAck(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// A structurally malformed CONNECT (Password Flag set but the payload is
	// truncated before the password bytes) must draw a CONNACK with reason 0x81
	// Malformed Packet before the close, not a bare close. [MQTT-3.1.2-19].
	vh := newMQTTWriter(0)
	vh.WriteString(string(mqttProtoName))
	vh.WriteByte(mqttProtoLevel5)
	vh.WriteByte(mqttConnFlagUsernameFlag | mqttConnFlagPasswordFlag)
	vh.WriteUint16(0) // keep alive
	vh.WriteVarInt(0) // empty properties
	vh.WriteString("mal")
	vh.WriteString("user")
	// Password flag is set but no password bytes follow: the parser runs off
	// the end of the packet.
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketConnect)
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())

	addr := net.JoinHostPort(o.MQTT.Host, fmt.Sprintf("%d", o.MQTT.Port))
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Error dialing: %v", err)
	}
	defer c.Close()
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("Error writing connect: %v", err)
	}

	_, reason, _ := testMQTTReadConnAckV5(t, &mqttReader{reader: c})
	if reason != mqttReasonMalformedPacket {
		t.Fatalf("Expected reason 0x%x (malformed packet), got 0x%x", mqttReasonMalformedPacket, reason)
	}
}

func TestMQTTv5AuthMethodRejected(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// Enhanced authentication is not supported: requesting an Authentication
	// Method must be rejected with reason 0x8c (Bad authentication method).
	props := newMQTTWriter(0)
	props.WriteByte(mqttPropAuthMethod)
	props.WriteString("SCRAM-SHA-1")
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "auth", cleanStart: true, props: props.Bytes()}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()

	_, reason, _ := testMQTTReadConnAckV5(t, r)
	if reason != mqttReasonBadAuthMethod {
		t.Fatalf("Expected reason 0x%x (bad auth method), got 0x%x", mqttReasonBadAuthMethod, reason)
	}
}

func TestMQTTv5ConnectedProtocolErrorDisconnectReason(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "pe", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	// A connected client sends a PUBLISH whose Response Topic property contains
	// a wildcard (a Protocol Error, Spec5 [3.3.2.3.5]). The server must close
	// with a DISCONNECT carrying reason 0x82, not the generic 0x80.
	props := newMQTTWriter(0)
	props.WriteByte(mqttPropResponseTopic)
	props.WriteString("a/+/b")
	vh := newMQTTWriter(0)
	vh.WriteString("foo")
	vh.WriteVarInt(props.Len())
	vh.Write(props.Bytes())
	vh.Write([]byte("msg"))
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketPub)
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("Error writing PUBLISH: %v", err)
	}

	b, _ := testMQTTReadPacket(t, r)
	if pt := b & mqttPacketMask; pt != mqttPacketDisconnect {
		t.Fatalf("Expected DISCONNECT (%x), got %x", mqttPacketDisconnect, pt)
	}
	reason, err := r.readByte("disconnect reason")
	if err != nil {
		t.Fatalf("Error reading disconnect reason: %v", err)
	}
	if reason != mqttReasonProtocolError {
		t.Fatalf("Expected reason 0x%x (protocol error), got 0x%x", mqttReasonProtocolError, reason)
	}
}

// A connected v5 client that sends a malformed or protocol-violating packet gets
// a DISCONNECT carrying the specific reason code (0x81 Malformed Packet for
// encoding/content violations, 0x82 Protocol Error for well-formed-but-illegal
// packets), not the generic 0x80. Spec5 [4.13.1].
func TestMQTTv5DisconnectReasonCodes(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	pub := func(flags byte, topic []byte, withPI bool, propsLen int) []byte {
		vh := newMQTTWriter(0)
		vh.WriteBytes(topic)
		if withPI {
			vh.WriteUint16(1)
		}
		vh.WriteVarInt(propsLen)
		vh.Write([]byte("m"))
		w := newMQTTWriter(0)
		w.WriteByte(mqttPacketPub | flags)
		w.WriteVarInt(vh.Len())
		w.Write(vh.Bytes())
		return w.Bytes()
	}
	subUnsub := func(pt, flags byte, filters ...[]byte) []byte {
		vh := newMQTTWriter(0)
		vh.WriteUint16(1)
		vh.WriteVarInt(0)
		for _, f := range filters {
			vh.WriteBytes(f)
			if pt == mqttPacketSub {
				vh.WriteByte(0)
			}
		}
		w := newMQTTWriter(0)
		w.WriteByte(pt | flags)
		w.WriteVarInt(vh.Len())
		w.Write(vh.Bytes())
		return w.Bytes()
	}
	raw := func(header byte, body ...byte) []byte {
		w := newMQTTWriter(0)
		w.WriteByte(header)
		w.WriteVarInt(len(body))
		w.Write(body)
		return w.Bytes()
	}

	for i, tc := range []struct {
		name   string
		packet []byte
		reason byte
	}{
		{"pubrel bad flags", raw(mqttPacketPubRel, 0, 1), mqttReasonMalformedPacket},
		{"pingreq with body", raw(mqttPacketPing, 0), mqttReasonMalformedPacket},
		{"publish qos3", pub(mqttPubFlagQoS, []byte("foo"), true, 0), mqttReasonMalformedPacket},
		{"publish wildcard topic", pub(0, []byte("foo/+"), false, 0), mqttReasonMalformedPacket},
		{"publish invalid utf8 topic", pub(0, []byte{0xff, 0xfe, 0xc0}, false, 0), mqttReasonMalformedPacket},
		{"publish null in topic", pub(0, []byte("foo\x00bar"), false, 0), mqttReasonMalformedPacket},
		{"subscribe empty filter", subUnsub(mqttPacketSub, mqttSubscribeFlags, []byte("")), mqttReasonMalformedPacket},
		{"unknown packet type", raw(0x00), mqttReasonMalformedPacket},
		{"second connect", mqttV5CreateConnect(&mqttV5ConnInfo{clientID: "dup", cleanStart: true}), mqttReasonProtocolError},
		{"subscribe no filter", subUnsub(mqttPacketSub, mqttSubscribeFlags), mqttReasonProtocolError},
		{"unsubscribe no filter", subUnsub(mqttPacketUnsub, mqttUnsubscribeFlags), mqttReasonProtocolError},
		{"publish empty topic no alias", pub(0, []byte(""), false, 0), mqttReasonProtocolError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: fmt.Sprintf("drc%d", i), cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
			defer c.Close()
			testMQTTReadConnAckV5(t, r)
			if _, err := testMQTTWrite(c, tc.packet); err != nil {
				t.Fatalf("Error writing packet: %v", err)
			}
			if reason, _ := testMQTTReadDisconnectV5(t, r); reason != tc.reason {
				t.Fatalf("Expected DISCONNECT reason 0x%x, got 0x%x", tc.reason, reason)
			}
		})
	}
}

func TestMQTTv5PubRecFailureSkipsPubRel(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// Subscriber with a QoS2 subscription.
	subc, subr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer subc.Close()
	testMQTTReadConnAckV5(t, subr)
	testMQTTSubV5(t, subc, subr, 1, []mqttV5SubFilter{{topic: "foo", opts: 2}})
	testMQTTFlush(t, subc, nil, subr)

	// Publisher (3.1.1, so testMQTTPublish's framing matches) sends a QoS2 message.
	pubc, pubr := testMQTTConnect(t, &mqttConnInfo{clientID: "pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pubc.Close()
	testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pubc, pubr, 2, false, false, "foo", 1, []byte("msg"))

	// Subscriber receives the PUBLISH at QoS2 but rejects it with a PUBREC
	// carrying a failure reason (0x80). Per Spec5 [4.3.3] the server must NOT
	// respond with a PUBREL.
	qos, pi := testMQTTReadPublishV5(t, subr, "foo", []byte("msg"))
	if qos != 2 {
		t.Fatalf("Expected QoS2 delivery, got %d", qos)
	}
	if _, err := testMQTTWrite(subc, []byte{mqttPacketPubRec, 3, byte(pi >> 8), byte(pi), 0x80}); err != nil {
		t.Fatalf("Error writing PUBREC: %v", err)
	}
	testMQTTExpectNothing(t, subr)
}

func TestMQTTv5PubSubQoS1(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// Subscriber connects v5 and subscribes QoS1.
	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "v5sub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	codes := testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "foo/bar", opts: 1}})
	if len(codes) != 1 || codes[0] != mqttReasonGrantedQoS1 {
		t.Fatalf("Expected granted QoS1 (0x%x), got %v", mqttReasonGrantedQoS1, codes)
	}

	// Publisher connects v5 and publishes QoS1.
	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "v5pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPublishV5(t, cp, 1, 100, "foo/bar", []byte("hello-v5"))
	testMQTTReadPubAck(t, rp, 100)

	// Subscriber receives the delivered PUBLISH (v5 framing with properties).
	qos, pi := testMQTTReadPublishV5(t, rs, "foo/bar", []byte("hello-v5"))
	if qos != 1 {
		t.Fatalf("Expected delivered QoS1, got %v", qos)
	}
	// Ack it (PUBACK, 2-byte form is valid in v5).
	pa := [4]byte{mqttPacketPubAck, 0x2, byte(pi >> 8), byte(pi)}
	if _, err := testMQTTWrite(cs, pa[:]); err != nil {
		t.Fatalf("Error writing PUBACK: %v", err)
	}
}

func TestMQTTv5Unsubscribe(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "v5unsub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "foo", opts: 0}})
	codes := testMQTTUnsubV5(t, c, r, 2, []string{"foo"})
	if len(codes) != 1 || codes[0] != mqttReasonSuccess {
		t.Fatalf("Expected one success reason code, got %v", codes)
	}
}

func TestMQTTv5DisconnectWithWill(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	subscribeToWill := func(t *testing.T, id string) (net.Conn, *mqttReader) {
		t.Helper()
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "will/topic", opts: 0}})
		return c, r
	}

	will := &mqttWill{topic: []byte("will/topic"), message: []byte("bye"), qos: 0}

	t.Run("disconnect with will publishes it", func(t *testing.T) {
		cs, rs := subscribeToWill(t, "willsub1")
		defer cs.Close()

		cw, rw := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "willer1", cleanStart: true, will: will}, o.MQTT.Host, o.MQTT.Port)
		defer cw.Close()
		testMQTTReadConnAckV5(t, rw)

		// v5 DISCONNECT with reason 0x04 instructs the server to publish the will.
		dp := [3]byte{mqttPacketDisconnect, 1, mqttReasonDisconnectWithWill}
		if _, err := testMQTTWrite(cw, dp[:]); err != nil {
			t.Fatalf("Error writing DISCONNECT: %v", err)
		}

		testMQTTReadPublishV5(t, rs, "will/topic", []byte("bye"))
	})

	t.Run("normal disconnect discards will", func(t *testing.T) {
		cs, rs := subscribeToWill(t, "willsub2")
		defer cs.Close()

		cw, rw := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "willer2", cleanStart: true, will: will}, o.MQTT.Host, o.MQTT.Port)
		defer cw.Close()
		testMQTTReadConnAckV5(t, rw)

		// Normal v5 DISCONNECT (reason 0x00) discards the will.
		dp := [3]byte{mqttPacketDisconnect, 1, mqttReasonSuccess}
		if _, err := testMQTTWrite(cw, dp[:]); err != nil {
			t.Fatalf("Error writing DISCONNECT: %v", err)
		}

		testMQTTExpectNothing(t, rs)
	})
}

// mqttV5WillDelayProps returns a Will properties body (no length prefix, as
// expected by mqttV5ConnInfo.willProps) carrying only the Will Delay Interval.
func mqttV5WillDelayProps(delaySecs uint32) []byte {
	body := newMQTTWriter(0)
	body.WriteByte(mqttPropWillDelay)
	body.WriteUint32(delaySecs)
	return body.Bytes()
}

// mqttV5ConnPropsSessionExpiry returns a CONNECT properties body carrying only
// the Session Expiry Interval. A non-zero interval makes the session (and thus a
// delayed Will) survive the connection.
func mqttV5ConnPropsSessionExpiry(secs uint32) []byte {
	body := newMQTTWriter(0)
	body.WriteByte(mqttPropSessionExpiry)
	body.WriteUint32(secs)
	return body.Bytes()
}

func init() {
	// Speed up the delayed-Will claim loop for tests: firing granularity is the
	// scan interval (production defaults are 5s/30s), so a short interval keeps
	// will-delay tests fast while keeping the lease safely above it.
	mqttWillClaimInterval.Set(50 * time.Millisecond)
	mqttWillClaimLease.Set(2 * time.Second)
}

// testMQTTNumPendingWills returns the number of delayed Wills currently pending
// on the durable outbox for the account, reached via a live client sharing it.
// Pending = enqueued and not yet fired/cancelled (a fired native record is
// deleted; a cancelled native record is reaped by the claim loop).
func testMQTTNumPendingWills(t testing.TB, s *Server, liveClientID string) int {
	t.Helper()
	c := testMQTTGetClient(t, s, liveClientID)
	asm := c.mqtt.asm
	filter := mqttWillQAccountFilter(asm.domainTk)
	n := 0
	for seq := uint64(1); ; {
		smsg, err := asm.jsa.loadNextMsgFromSeq(mqttWillQStreamName, filter, seq)
		if err != nil {
			break
		}
		seq = smsg.Sequence + 1
		rec := &mqttWillOutbox{}
		if err := json.Unmarshal(smsg.Data, rec); err != nil {
			continue
		}
		if rec.State == mqttWillPending {
			n++
		}
	}
	return n
}

// The MQTT 5.0 Will Delay Interval defers publication of a client's Will until
// the delay elapses or the session ends. A reconnect to the same session before
// the delay cancels it; a clean session or a zero delay publishes immediately.
// Spec5 [3.1.3.2.2], [MQTT-3.1.2-8].
func TestMQTTv5WillDelay(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	subscribe := func(t *testing.T, id string, qos byte) (net.Conn, *mqttReader) {
		t.Helper()
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "will/topic", opts: qos}})
		return c, r
	}

	t.Run("delay fires and publishes qos0", func(t *testing.T) {
		cs, rs := subscribe(t, "wdsub1", 0)
		defer cs.Close()

		will := &mqttWill{topic: []byte("will/topic"), message: []byte("bye"), qos: 0}
		// Clean start with a non-zero Session Expiry Interval: the session (and
		// the delayed Will) survives the disconnect even though the session object
		// is removed. Mirrors the conformance client.
		cw, rw := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "wder1", cleanStart: true, will: will,
			willProps: mqttV5WillDelayProps(1), props: mqttV5ConnPropsSessionExpiry(30)}, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, rw)

		// Abruptly drop the connection: the will is deferred, not published now.
		cw.Close()
		checkFor(t, 2*time.Second, 15*time.Millisecond, func() error {
			if n := testMQTTNumPendingWills(t, s, "wdsub1"); n != 1 {
				return fmt.Errorf("expected 1 pending will, got %d", n)
			}
			return nil
		})
		testMQTTExpectNothing(t, rs)

		// After the delay elapses, the will is delivered.
		testMQTTReadPublishV5(t, rs, "will/topic", []byte("bye"))
	})

	t.Run("delay fires and publishes qos1", func(t *testing.T) {
		cs, rs := subscribe(t, "wdsub1b", 1)
		defer cs.Close()

		will := &mqttWill{topic: []byte("will/topic"), message: []byte("bye1"), qos: 1}
		cw, rw := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "wder1b", will: will,
			willProps: mqttV5WillDelayProps(1), props: mqttV5ConnPropsSessionExpiry(30)}, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, rw)

		cw.Close()
		testMQTTExpectNothing(t, rs)
		// Exercises the QoS1 store path through the account JSA.
		testMQTTReadPublishV5(t, rs, "will/topic", []byte("bye1"))
	})

	t.Run("reconnect before delay cancels", func(t *testing.T) {
		cs, rs := subscribe(t, "wdsub2", 0)
		defer cs.Close()

		will := &mqttWill{topic: []byte("will/topic"), message: []byte("bye"), qos: 0}
		cw, rw := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "wder2", cleanStart: true, will: will,
			willProps: mqttV5WillDelayProps(2), props: mqttV5ConnPropsSessionExpiry(30)}, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, rw)

		cw.Close()
		checkFor(t, 2*time.Second, 15*time.Millisecond, func() error {
			if n := testMQTTNumPendingWills(t, s, "wdsub2"); n != 1 {
				return fmt.Errorf("expected 1 pending will, got %d", n)
			}
			return nil
		})

		// Reconnect with the same client ID before the delay elapses: the will
		// MUST be cancelled, even though the clean-start session was removed on
		// disconnect. Spec5 [MQTT-3.1.2-8].
		cw2, rw2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "wder2", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer cw2.Close()
		testMQTTReadConnAckV5(t, rw2)
		checkFor(t, 2*time.Second, 15*time.Millisecond, func() error {
			if n := testMQTTNumPendingWills(t, s, "wdsub2"); n != 0 {
				return fmt.Errorf("expected pending will cancelled, got %d", n)
			}
			return nil
		})
		// Even past the original delay, nothing is delivered.
		testMQTTExpectNothing(t, rs)
	})

	t.Run("zero delay publishes immediately", func(t *testing.T) {
		cs, rs := subscribe(t, "wdsub3", 0)
		defer cs.Close()

		will := &mqttWill{topic: []byte("will/topic"), message: []byte("bye"), qos: 0}
		// No willProps => Will Delay Interval 0 => immediate.
		cw, rw := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "wder3", will: will}, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, rw)

		cw.Close()
		testMQTTReadPublishV5(t, rs, "will/topic", []byte("bye"))
		if n := testMQTTNumPendingWills(t, s, "wdsub3"); n != 0 {
			t.Fatalf("expected no pending will for zero delay, got %d", n)
		}
	})

	t.Run("zero session expiry publishes immediately", func(t *testing.T) {
		cs, rs := subscribe(t, "wdsub4", 0)
		defer cs.Close()

		will := &mqttWill{topic: []byte("will/topic"), message: []byte("bye"), qos: 0}
		// A session with a zero (absent) Session Expiry Interval ends at
		// connection close, so the will is published immediately regardless of the
		// Will Delay Interval.
		cw, rw := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "wder4", will: will,
			willProps: mqttV5WillDelayProps(2)}, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, rw)

		cw.Close()
		testMQTTReadPublishV5(t, rs, "will/topic", []byte("bye"))
		if n := testMQTTNumPendingWills(t, s, "wdsub4"); n != 0 {
			t.Fatalf("expected no pending will for zero session expiry, got %d", n)
		}
	})

	t.Run("disconnect-with-will honors delay", func(t *testing.T) {
		cs, rs := subscribe(t, "wdsub5", 0)
		defer cs.Close()

		will := &mqttWill{topic: []byte("will/topic"), message: []byte("bye"), qos: 0}
		cw, rw := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "wder5", will: will,
			willProps: mqttV5WillDelayProps(1), props: mqttV5ConnPropsSessionExpiry(30)}, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, rw)

		// v5 DISCONNECT reason 0x04 keeps the will; the delay still applies.
		dp := [3]byte{mqttPacketDisconnect, 1, mqttReasonDisconnectWithWill}
		if _, err := testMQTTWrite(cw, dp[:]); err != nil {
			t.Fatalf("Error writing DISCONNECT: %v", err)
		}
		cw.Close()
		checkFor(t, 2*time.Second, 15*time.Millisecond, func() error {
			if n := testMQTTNumPendingWills(t, s, "wdsub5"); n != 1 {
				return fmt.Errorf("expected 1 pending will, got %d", n)
			}
			return nil
		})
		testMQTTExpectNothing(t, rs)
		testMQTTReadPublishV5(t, rs, "will/topic", []byte("bye"))
	})
}

// testMQTTConnectRetryV5 is testMQTTConnectRetry for a v5 CONNECT: it dials and
// sends the CONNECT, retrying on transient errors (useful while a cluster's JS
// assets are being set up). The returned reader is positioned to read the CONNACK.
func testMQTTConnectRetryV5(t testing.TB, ci *mqttV5ConnInfo, host string, port, retryCount int) (net.Conn, *mqttReader) {
	t.Helper()
	retry := func(c net.Conn) bool {
		if c != nil {
			c.Close()
		}
		if retryCount == 0 {
			return false
		}
		time.Sleep(time.Second)
		retryCount--
		return true
	}
	addr := net.JoinHostPort(host, fmt.Sprintf("%d", port))
	var c net.Conn
	var err error
	var buf []byte
RETRY:
	if c, err = net.Dial("tcp", addr); err != nil {
		if retry(c) {
			goto RETRY
		}
		t.Fatalf("Error dialing: %v", err)
	}
	if _, err = testMQTTWrite(c, mqttV5CreateConnect(ci)); err != nil {
		if retry(c) {
			goto RETRY
		}
		t.Fatalf("Error writing connect: %v", err)
	}
	if buf, err = testMQTTRead(c); err != nil {
		if retry(c) {
			goto RETRY
		}
		t.Fatalf("Error reading connack: %v", err)
	}
	mr := &mqttReader{reader: c}
	mr.reset(buf)
	return c, mr
}

// In a cluster, a delayed Will scheduled on the server the client left must be
// cancelled when the client reconnects to a DIFFERENT server before the delay
// elapses: the session-persist propagation cancels the pending Will remotely.
// Spec5 [MQTT-3.1.2-8].

// A v5 subscriber must correctly receive a message published by a 3.1.1 client
// (exercises the outbound v5 PUBLISH framing with the empty properties field).
func TestMQTTv5InteropWith311Publisher(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "v5sub2", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "interop", opts: 0}})

	// 3.1.1 publisher.
	cp, rp := testMQTTConnect(t, &mqttConnInfo{clientID: "v311pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTCheckConnAck(t, rp, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, cp, rp, 0, false, false, "interop", 0, []byte("from-311"))

	testMQTTReadPublishV5(t, rs, "interop", []byte("from-311"))
}

// A SUBSCRIBE must be rejected (not silently ACKed) for an invalid v5
// subscription options byte: a Retain Handling value of 3 is reserved (Protocol
// Error), and the reserved bits 6-7 are a Malformed Packet. The honored options
// are covered by TestMQTTv5RetainHandling, TestMQTTv5NoLocal and
// TestMQTTv5RetainAsPublished.
func TestMQTTv5RejectsUnsupportedSubOptions(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	for _, test := range []struct {
		name      string
		opts      byte
		expReason byte
	}{
		{"retain handling 3 reserved", 0x30, mqttReasonProtocolError},
		{"retain handling 3 with other option bits", 0x3C, mqttReasonProtocolError},
		{"reserved bit 6", 0x40, mqttReasonMalformedPacket},
		{"reserved bit 7", 0x80, mqttReasonMalformedPacket},
	} {
		t.Run(test.name, func(t *testing.T) {
			// A client ID per case: the previous case's close may not be read yet, which makes a
			// reused ID a takeover and its successor sit out the flapper jail (issue #164).
			c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "subopt-" + strings.ReplaceAll(test.name, " ", "-"), cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
			defer c.Close()
			testMQTTReadConnAckV5(t, r)

			// Craft a v5 SUBSCRIBE with QoS 1 plus the rejected option bit(s).
			vh := newMQTTWriter(0)
			vh.WriteUint16(1)
			vh.WriteVarInt(0) // empty properties
			vh.WriteBytes([]byte("foo"))
			vh.WriteByte(0x01 | test.opts)
			w := newMQTTWriter(0)
			w.WriteByte(mqttPacketSub | mqttSubscribeFlags)
			w.WriteVarInt(vh.Len())
			w.Write(vh.Bytes())
			if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
				t.Fatalf("Error writing SUBSCRIBE: %v", err)
			}

			// The server must NOT send a SUBACK; it sends a v5 DISCONNECT with the
			// classified reason code before closing.
			b, _ := testMQTTReadPacket(t, r)
			if pt := b & mqttPacketMask; pt != mqttPacketDisconnect {
				t.Fatalf("Expected DISCONNECT (%x), got %x", mqttPacketDisconnect, pt)
			}
			reason, err := r.readByte("disconnect reason")
			if err != nil {
				t.Fatalf("Error reading disconnect reason: %v", err)
			}
			if reason != test.expReason {
				t.Fatalf("Expected disconnect reason 0x%x, got 0x%x", test.expReason, reason)
			}
		})
	}
}

// testMQTTTryReadPublishV5 attempts to read a single PUBLISH within the timeout,
// returning ok=false on timeout instead of failing the test. Used for
// shared-subscription distribution assertions where a given member may or may
// not receive a particular message.
func testMQTTTryReadPublishV5(r *mqttReader, timeout time.Duration) (topic string, payload []byte, qos byte, pi uint16, ok bool) {
	b, pl, ready := testMQTTReadPacketReady(r, timeout)
	if !ready {
		return _EMPTY_, nil, 0, 0, false
	}
	if pt := b & mqttPacketMask; pt != mqttPacketPub {
		return _EMPTY_, nil, 0, 0, false
	}
	return testMQTTParsePublishV5(r, b, pl)
}

// testMQTTParsePublishV5 parses the PUBLISH whose fixed header b and remaining length pl
// were just read.
func testMQTTParsePublishV5(r *mqttReader, b byte, pl int) (topic string, payload []byte, qos byte, pi uint16, ok bool) {
	start := r.pos
	qos = mqttGetQoS(b & mqttPacketFlagMask)
	tb, err := r.readBytes("topic", false)
	if err != nil {
		return _EMPTY_, nil, 0, 0, false
	}
	if qos > 0 {
		if pi, err = r.readUint16("pi"); err != nil {
			return _EMPTY_, nil, 0, 0, false
		}
	}
	if _, err := r.readProperties(mqttPropsContextPubOut); err != nil {
		return _EMPTY_, nil, 0, 0, false
	}
	payloadLen := pl - (r.pos - start)
	if payloadLen < 0 || r.pos+payloadLen > len(r.buf) {
		return _EMPTY_, nil, 0, 0, false
	}
	got := append([]byte(nil), r.buf[r.pos:r.pos+payloadLen]...)
	r.pos += payloadLen
	return string(tb), got, qos, pi, true
}

// A "$share/{ShareName}/{filter}" subscription is now accepted (v5), granting
// the requested QoS, and a message published on the underlying topic is
// delivered to exactly one member of the group. Spec5 [4.8.2].
func TestMQTTv5SharedSubscription(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// Two members of the same group, QoS1.
	ca, ra := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sharea", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer ca.Close()
	testMQTTReadConnAckV5(t, ra)
	cb, rb := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "shareb", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cb.Close()
	testMQTTReadConnAckV5(t, rb)

	for _, sub := range []struct {
		c net.Conn
		r *mqttReader
	}{{ca, ra}, {cb, rb}} {
		// A shared filter is granted alongside plain/other filters (mixed SUBACK),
		// but only the shared filter is used for the distribution check below.
		codes := testMQTTSubV5(t, sub.c, sub.r, 1, []mqttV5SubFilter{
			{topic: "$share/grp/foo", opts: 1},
			{topic: "bar", opts: 0},
		})
		if codes[0] != 1 || codes[1] != 0 {
			t.Fatalf("Expected SUBACK codes [1, 0], got %x", codes)
		}
	}

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sharepub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)

	// Publish several QoS1 messages on the underlying topic. Each must be
	// delivered to exactly one of the two group members (no duplicates), and
	// over enough messages both members should receive at least one.
	const n = 12
	got := map[string]int{}
	for i := 0; i < n; i++ {
		payload := []byte(fmt.Sprintf("m%d", i))
		testMQTTPublishV5(t, cp, 1, uint16(i+1), "foo", payload)
		testMQTTReadPubAck(t, rp, uint16(i+1))
		// The message lands on exactly one member, so both are watched until one delivers.
		// Which member gets a given message is up to queue routing and not asserted, and
		// neither is how fast: a delivery through JetStream can outlast any short window on
		// a loaded host, and a member that was given up on before its copy arrived would
		// make a late delivery read as a lost one.
		var (
			topic string
			pl    []byte
			pi    uint16
			ok    bool
		)
		// The round that starts after the deadline still polls both members, so a copy that
		// reached either one before the deadline is read rather than declared lost.
		for deadline, last := time.Now().Add(10*time.Second), false; !ok && !last; {
			last = !time.Now().Before(deadline)
			if topic, pl, pi, ok = testMQTTPollPublishV5(t, ra, 50*time.Millisecond); ok {
				testMQTTSendPIPacket(mqttPacketPubAck, t, ca, pi)
			} else if topic, pl, pi, ok = testMQTTPollPublishV5(t, rb, 50*time.Millisecond); ok {
				testMQTTSendPIPacket(mqttPacketPubAck, t, cb, pi)
			}
		}
		if !ok {
			t.Fatalf("message %d not delivered to any group member within 10s", i)
		}
		if topic != "foo" {
			t.Fatalf("Expected topic foo, got %q", topic)
		}
		if !bytes.Equal(pl, payload) {
			t.Fatalf("message %d was delivered as %q, expected %q", i, pl, payload)
		}
		got[string(pl)]++
	}
	if len(got) != n {
		t.Fatalf("Expected %d distinct messages, got %d (duplicates?): %v", n, len(got), got)
	}
	for p, dc := range got {
		if dc != 1 {
			t.Fatalf("message %q delivered %d times (expected exactly once)", p, dc)
		}
	}
	// No second copy reaches either member. The polls above stop watching a member once the
	// other delivers, so both are watched together for the same 10 s a delivery is allowed,
	// before the final check of what is left unread.
	//
	// The watch is shorter than the group consumer's AckWait, so a source a member's PUBACK
	// never acknowledged to JetStream would be re-offered only after the watch ended. The
	// group's consumers are therefore watched too, until they hold nothing unacknowledged.
	held := "not read yet"
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); {
		for _, r := range []*mqttReader{ra, rb} {
			if _, dup, _, ok := testMQTTPollPublishV5(t, r, 50*time.Millisecond); ok {
				t.Fatalf("a second copy of %q was delivered after all %d messages were received", dup, n)
			}
		}
		if held != _EMPTY_ {
			held = testMQTTSharedGroupHeld(t, s)
		}
	}
	if held != _EMPTY_ {
		t.Fatalf("the group's consumers still hold messages after every PUBACK was sent (%s): "+
			"JetStream re-offers them once AckWait expires", held)
	}
	// The final check is as strict as the watch: only silence passes, so a member whose
	// connection failed in the window is not read as quiet.
	for _, r := range []*mqttReader{ra, rb} {
		if _, dup, _, ok := testMQTTPollPublishV5(t, r, 100*time.Millisecond); ok {
			t.Fatalf("a second copy of %q was delivered after all %d messages were received", dup, n)
		}
		if r.hasMore() || len(r.pbuf) > 0 {
			t.Fatalf("Expected nothing, got unread bytes %v %v", r.pbuf, r.buf[r.pos:])
		}
	}
}

// testMQTTSharedGroupHeld describes what the shared groups' consumers still hold, a message
// awaiting its acknowledgement or one not yet delivered, or returns "" once they hold nothing.
// Finding no group consumer at all is a failure, not an empty group: the test would then be
// watching a route the deliveries never took.
func testMQTTSharedGroupHeld(t *testing.T, s *Server) string {
	t.Helper()
	consumers := sharedGroupConsumers(t, s)
	if len(consumers) == 0 {
		t.Fatalf("no shared group consumer on stream %s", mqttStreamName)
	}
	for _, ci := range consumers {
		if ci.NumAckPending != 0 || ci.NumPending != 0 {
			return fmt.Sprintf("%s: ack pending %d, pending %d", ci.Name, ci.NumAckPending, ci.NumPending)
		}
	}
	return _EMPTY_
}

// testMQTTPollPublishV5 waits up to timeout for a packet and returns the QoS 1 PUBLISH it
// is, or ok=false when nothing arrived. Anything else fails the test: another packet, a
// malformed one, one at another QoS, without a packet identifier or marked retained (every
// message is published live), or a failed connection. A poll loop that retried past it would consume what the final
// quiet check can no longer see.
func testMQTTPollPublishV5(t *testing.T, r *mqttReader, timeout time.Duration) (topic string, payload []byte, pi uint16, ok bool) {
	t.Helper()
	b, pl, err := testMQTTReadPacketErr(r, timeout)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return _EMPTY_, nil, 0, false
	}
	if err != nil {
		t.Fatalf("expected a PUBLISH or nothing, the read failed: %v", err)
	}
	if pt := b & mqttPacketMask; pt != mqttPacketPub {
		t.Fatalf("expected a PUBLISH or nothing, got packet type %x", pt)
	}
	topic, payload, qos, pi, ok := testMQTTParsePublishV5(r, b, pl)
	if !ok {
		t.Fatalf("a malformed PUBLISH was delivered")
	}
	if qos != 1 || pi == 0 {
		t.Fatalf("expected a QoS 1 PUBLISH with a packet identifier, got QoS %d with identifier %d", qos, pi)
	}
	if b&mqttPubFlagRetain != 0 {
		t.Fatalf("a live message was delivered marked retained")
	}
	return topic, payload, pi, true
}

// A group with a mix of QoS0 and QoS1 members delivers each QoS1-published
// message exactly once to the group (no double delivery via the raw queue sub and
// the shared consumer). Spec5 [4.8.2].
func TestMQTTv5SharedSubscriptionMixedQoS(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c0, r0 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mixq0", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c0.Close()
	testMQTTReadConnAckV5(t, r0)
	testMQTTSubV5(t, c0, r0, 1, []mqttV5SubFilter{{topic: "$share/g/foo", opts: 0}}) // QoS0 member
	c1, r1 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mixq1", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c1.Close()
	testMQTTReadConnAckV5(t, r1)
	testMQTTSubV5(t, c1, r1, 1, []mqttV5SubFilter{{topic: "$share/g/foo", opts: 1}}) // QoS1 member

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mixpub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)

	const n = 10
	got := map[string]int{}
	for i := 0; i < n; i++ {
		payload := []byte(fmt.Sprintf("x%d", i))
		testMQTTPublishV5(t, cp, 1, uint16(i+1), "foo", payload)
		testMQTTReadPubAck(t, rp, uint16(i+1))
		// Exactly one member receives it. The QoS0 member gets it at QoS0 (pi==0,
		// no ack needed); the QoS1 member at QoS1 (must ack).
		var pi uint16 // only the QoS1 member's delivery carries one to acknowledge
		topic, pl, qos, _, ok := testMQTTTryReadPublishV5(r0, 500*time.Millisecond)
		if ok {
			if qos != 0 {
				t.Fatalf("QoS0 member got QoS %d", qos)
			}
		} else if topic, pl, qos, pi, ok = testMQTTTryReadPublishV5(r1, 500*time.Millisecond); ok {
			if qos != 1 {
				t.Fatalf("QoS1 member got QoS %d", qos)
			}
			testMQTTSendPIPacket(mqttPacketPubAck, t, c1, pi)
		} else {
			t.Fatalf("message %d not delivered", i)
		}
		if topic != "foo" {
			t.Fatalf("Expected topic foo, got %q", topic)
		}
		got[string(pl)]++
	}
	if len(got) != n {
		t.Fatalf("Expected %d distinct messages exactly once, got %v", n, got)
	}
	testMQTTExpectNothing(t, r0)
	testMQTTExpectNothing(t, r1)
}

func TestMQTTv5SharedSubscriptionQoS2ProductionCeiling(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.ExperimentalSharedQoS2 = false
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const clientID = "q2share-capped"
	ci := &mqttV5ConnInfo{clientID: clientID, props: mqttV5ConnPropsSessionExpiry(300)}
	c, r := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	sp, reason, props := testMQTTReadConnAckV5(t, r)
	if sp || reason != mqttReasonSuccess {
		t.Fatalf("Expected a new successful session, got session-present=%v reason=0x%x", sp, reason)
	}
	if props.present[mqttPropMaxQoS] {
		t.Fatalf("Maximum QoS must remain unadvertised, got %v", props.maxQoS)
	}
	if props.present[mqttPropSharedSubAvailable] {
		t.Fatal("Shared Subscription Available must remain unadvertised (absence means available)")
	}
	codes := testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{
		{topic: "$share/g/foo", opts: 2},
		{topic: "ordinary", opts: 2},
	})
	if len(codes) != 2 || codes[0] != 1 || codes[1] != 2 {
		t.Fatalf("Expected shared QoS2 to be capped while ordinary QoS2 remains available, got %v", codes)
	}

	ps, _, ok := testMQTTLoadSessionRecord(t, s, clientID, clientID)
	if !ok {
		t.Fatal("Expected the persistent session record")
	}
	if got := ps.SharedSubs["$share/g/foo"]; got.QoS != 1 {
		t.Fatalf("Persisted shared QoS = %v, want 1", got.QoS)
	}
	if got := ps.Subs["ordinary"]; got != 2 {
		t.Fatalf("Persisted ordinary QoS = %v, want 2", got)
	}
	if ps.Q2AffGen != _EMPTY_ || ps.Q2Aff != nil {
		t.Fatalf("Production ceiling persisted affine state: Q2AffGen=%q Q2Aff=%+v", ps.Q2AffGen, ps.Q2Aff)
	}

	// Leave the persistent member offline, then publish at QoS 2. The group
	// consumer retains the message at the granted QoS 1 boundary.
	testMQTTDisconnect(t, c, nil)
	c.Close()
	pubc, pubr := testMQTTConnect(t, &mqttConnInfo{clientID: "q2share-capped-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pubc.Close()
	testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pubc, pubr, 2, false, false, "foo", 1, []byte("capped"))

	c, r = testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	if sp, _, _ := testMQTTReadConnAckV5(t, r); !sp {
		t.Fatal("Expected the capped shared subscription to survive session resume")
	}
	qos, pi := testMQTTReadPublishV5(t, r, "foo", []byte("capped"))
	if qos != 1 {
		t.Fatalf("QoS2 publication reached the capped shared member at QoS %v, want 1", qos)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, c, pi)

	asm := testMQTTGetClient(t, s, clientID).mqtt.asm
	consumers, err := asm.jsa.consumerList(mqttOutStreamName)
	if err != nil {
		t.Fatalf("List affine-output consumers: %v", err)
	}
	for _, consumer := range consumers {
		if strings.HasPrefix(consumer.Name, mqttQ2AffineConsumerDurablePrefix) {
			t.Fatalf("Production ceiling provisioned affine consumer %q", consumer.Name)
		}
	}
	var claims int
	if err := asm.scanQ2AffClaims(func(string, *mqttQ2AffClaim, uint64) error {
		claims++
		return nil
	}); err != nil {
		t.Fatalf("Scan affine claims: %v", err)
	}
	if claims != 0 {
		t.Fatalf("Production ceiling created %v affine assignment claim(s)", claims)
	}
}

// With the non-production option enabled, a QoS2 shared subscriber receives a
// QoS2-published message through the group consumer and completes the full
// PUBREC/PUBREL/PUBCOMP handshake. This preserves the parked implementation;
// it is not part of the supported-alpha conformance claim. Spec5 [4.8.2].
func TestMQTTv5SharedSubscriptionQoS2(t *testing.T) {
	t.Parallel()
	testRequireExperimentalSharedQoS2(t)
	o := testMQTTDefaultOptionsV5()
	if !o.MQTT.ExperimentalSharedQoS2 {
		t.Fatal("shared QoS2 implementation test requires the experimental option")
	}
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "q2share", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)
	codes := testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "$share/g/foo", opts: 2}})
	if len(codes) != 1 || codes[0] != 2 {
		t.Fatalf("Expected SUBACK [2], got %v", codes)
	}

	// Publisher (3.1.1 framing) sends a QoS2 message; the server completes the
	// inbound handshake with the publisher.
	pubc, pubr := testMQTTConnect(t, &mqttConnInfo{clientID: "q2pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pubc.Close()
	testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pubc, pubr, 2, false, false, "foo", 1, []byte("q2"))

	// The shared member receives it at QoS2 and completes the outbound handshake.
	qos, pi := testMQTTReadPublishV5(t, r, "foo", []byte("q2"))
	if qos != 2 {
		t.Fatalf("Expected QoS2 delivery, got %d", qos)
	}
	testMQTTSendPIPacket(mqttPacketPubRec, t, c, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, r, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, c, pi)
	testMQTTExpectNothing(t, r)
}

// A shared subscription with a multi-level wildcard ("$share/g/foo/#") receives
// messages on both the level-up subject (foo) and deeper subjects (foo/bar).
// Spec5 [4.8.2].
func TestMQTTv5SharedSubscriptionWildcard(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "wcshare", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "$share/g/foo/#", opts: 0}})

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "wcpub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)

	testMQTTPublishV5(t, cp, 0, 0, "foo/bar", []byte("deep"))
	testMQTTReadPublishV5(t, r, "foo/bar", []byte("deep"))
	testMQTTPublishV5(t, cp, 0, 0, "foo", []byte("levelup"))
	testMQTTReadPublishV5(t, r, "foo", []byte("levelup"))
	testMQTTExpectNothing(t, r)

	// UNSUBSCRIBE succeeds (removal of the level-up raw NATS sub on unsubscribe is
	// subject to a pre-existing server-wide limitation shared with non-shared
	// "foo/#" subscriptions, so delivery-cessation is not asserted here).
	codes := testMQTTUnsubV5(t, c, r, 1, []string{"$share/g/foo/#"})
	if len(codes) != 1 || codes[0] != 0 {
		t.Fatalf("Expected UNSUBACK [0], got %v", codes)
	}
	// The deeper subject's subscription (main "foo.>") is removed cleanly.
	testMQTTPublishV5(t, cp, 0, 0, "foo/bar", []byte("gone"))
	testMQTTExpectNothing(t, r)
}

// Distinct share groups each receive their own copy of a message, and a plain
// (non-shared) subscription on the same client coexists and gets a copy too.
// Spec5 [4.8.2].
func TestMQTTv5SharedSubscriptionTwoGroupsAndPlain(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	ca, ra := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "grpA", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer ca.Close()
	testMQTTReadConnAckV5(t, ra)
	testMQTTSubV5(t, ca, ra, 1, []mqttV5SubFilter{{topic: "$share/A/foo", opts: 0}})

	cb, rb := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "grpB", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cb.Close()
	testMQTTReadConnAckV5(t, rb)
	// Same client holds a shared sub in group B AND a plain subscription: expects
	// two copies of a message.
	testMQTTSubV5(t, cb, rb, 1, []mqttV5SubFilter{{topic: "$share/B/foo", opts: 0}, {topic: "foo", opts: 0}})

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "twogpub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPublishV5(t, cp, 0, 0, "foo", []byte("hello"))

	// Group A's only member receives one copy.
	testMQTTReadPublishV5(t, ra, "foo", []byte("hello"))
	testMQTTExpectNothing(t, ra)
	// Group B's member receives two copies (shared group B + plain).
	testMQTTReadPublishV5(t, rb, "foo", []byte("hello"))
	testMQTTReadPublishV5(t, rb, "foo", []byte("hello"))
	testMQTTExpectNothing(t, rb)
}

// Shared subscriptions never receive retained messages, while a plain
// subscription on the same topic still replays them. Spec5 [4.8.2].
func TestMQTTv5SharedSubscriptionRetainedSuppressed(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "retpub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	// Publish a QoS1 retained message and wait for its PUBACK so it is stored.
	testMQTTPubV5Props(t, cp, rp, 1, true, 1, "ret/topic", []byte("retained"), nil)

	// A shared subscription must not replay the retained message.
	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "retshare", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "$share/g/ret/topic", opts: 0}})
	testMQTTExpectNothing(t, rs)

	// A plain subscription on the same topic still replays the retained message.
	cn, rn := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "retplain", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cn.Close()
	testMQTTReadConnAckV5(t, rn)
	testMQTTSubV5(t, cn, rn, 1, []mqttV5SubFilter{{topic: "ret/topic", opts: 0}})
	testMQTTReadPublishV5(t, rn, "ret/topic", []byte("retained"))
}

// A malformed shared subscription filter is a Malformed Packet and closes the
// connection with DISCONNECT 0x81; No Local on a shared subscription is a
// Protocol Error 0x82. Spec5 [MQTT-4.8.2-1], [MQTT-4.8.2-2], [MQTT-3.8.3-4].
func TestMQTTv5SharedSubscriptionMalformed(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	for _, bad := range []string{"$share//foo", "$share/grp", "$share/grp/", "$share/g+x/foo", "$share/g#x/foo"} {
		t.Run(bad, func(t *testing.T) {
			c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "badshare", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
			defer c.Close()
			testMQTTReadConnAckV5(t, r)
			// Send the SUBSCRIBE directly (the helper would try to read a SUBACK).
			vh := newMQTTWriter(0)
			vh.WriteUint16(1)
			vh.WriteVarInt(0)
			vh.WriteBytes([]byte(bad))
			vh.WriteByte(0)
			w := newMQTTWriter(0)
			w.WriteByte(mqttPacketSub | mqttSubscribeFlags)
			w.WriteVarInt(vh.Len())
			w.Write(vh.Bytes())
			if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
				t.Fatalf("Error writing SUBSCRIBE: %v", err)
			}
			if reason, _ := testMQTTReadDisconnectV5(t, r); reason != mqttReasonMalformedPacket {
				t.Fatalf("Expected DISCONNECT reason 0x%x, got 0x%x", mqttReasonMalformedPacket, reason)
			}
		})
	}
}

// An MQTT 3.1.1 client has no shared-subscription semantics: "$share/..." is a
// literal topic filter. A publish to that literal topic is delivered; a publish
// to the underlying topic is not.
func TestMQTTSharedSubscription311Literal(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	o.MQTT.ExperimentalSharedQoS2 = false
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: "v3share", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	// Even at requested QoS 2 this is an ordinary literal filter in 3.1.1, so
	// the MQTT 5 shared-subscription ceiling must not downgrade it.
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: "$share/grp/foo", qos: 2}}, []byte{2})

	cp, rp := testMQTTConnect(t, &mqttConnInfo{clientID: "v3sharepub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTCheckConnAck(t, rp, mqttConnAckRCConnectionAccepted, false)

	// Publishing to the underlying topic is NOT delivered (literal filter).
	testMQTTPublish(t, cp, r, 0, false, false, "foo", 0, []byte("nope"))
	testMQTTExpectNothing(t, r)
	// Publishing to the literal "$share/grp/foo" topic IS delivered.
	testMQTTPublish(t, cp, r, 0, false, false, "$share/grp/foo", 0, []byte("literal"))
	testMQTTCheckPubMsg(t, c, r, "$share/grp/foo", 0, []byte("literal"))
}

// UNSUBSCRIBE of a shared subscription removes it (and reports 0x11 if it never
// existed), without affecting a plain subscription on the same subject. Spec5 [4.8.2].
func TestMQTTv5SharedSubscriptionUnsub(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "unsubshare", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "$share/g/foo", opts: 0}, {topic: "foo", opts: 0}})

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "unsubpub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)

	// Both deliver initially (shared + plain => two copies).
	testMQTTPublishV5(t, cp, 0, 0, "foo", []byte("a"))
	testMQTTReadPublishV5(t, r, "foo", []byte("a"))
	testMQTTReadPublishV5(t, r, "foo", []byte("a"))

	// Unsubscribe only the shared filter.
	codes := testMQTTUnsubV5(t, c, r, 1, []string{"$share/g/foo"})
	if len(codes) != 1 || codes[0] != 0 {
		t.Fatalf("Expected UNSUBACK [0], got %v", codes)
	}
	// Now only the plain subscription delivers (one copy).
	testMQTTPublishV5(t, cp, 0, 0, "foo", []byte("b"))
	testMQTTReadPublishV5(t, r, "foo", []byte("b"))
	testMQTTExpectNothing(t, r)

	// Unsubscribing again reports "no subscription existed".
	codes = testMQTTUnsubV5(t, c, r, 1, []string{"$share/g/foo"})
	if len(codes) != 1 || codes[0] != mqttReasonNoSubscriptionExisted {
		t.Fatalf("Expected UNSUBACK [0x%x], got %v", mqttReasonNoSubscriptionExisted, codes)
	}
}

// The group's shared JetStream consumer survives while any member remains, and
// is deleted once the last member unsubscribes (last-holder release). Uses QoS1
// so the shared durable (not just the raw queue sub) is exercised. Spec5 [4.8.2].

// Ending a session (here via a clean-start reconnect) releases its shared group
// consumer when it was the last holder, exercising the sharedSubs-driven release
// in clear(). Spec5 [4.8.2].

// A persistent v5 session's shared subscriptions are force-left when the client
// resumes as MQTT 3.1.1 (which cannot manage them), and are gone on a later v5
// resume. Spec5 [4.8.2].
func TestMQTTv5SharedSubscription311ForcedLeave(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	ci := &mqttV5ConnInfo{clientID: "flshare", props: mqttV5ConnPropsSessionExpiry(300)}
	c, r := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, r)
	// QoS1 so a shared group durable and an in-memory cons entry exist.
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "$share/g/foo", opts: 1}})
	testMQTTDisconnect(t, c, nil) // clean unbind so the same-id resume is not a takeover race
	c.Close()

	// Resume the same session as 3.1.1: shared membership must be force-left.
	c3, r3 := testMQTTConnect(t, &mqttConnInfo{clientID: "flshare", cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c3.Close()
	testMQTTCheckConnAck(t, r3, mqttConnAckRCConnectionAccepted, true) // session present
	testMQTTDisconnect(t, c3, nil)
	c3.Close()

	// Resume again as v5: the shared subscription must be gone (a publish is not
	// delivered), proving the group membership was released.
	c2, r2 := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTReadConnAckV5(t, r2)
	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "flpub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPublishV5(t, cp, 0, 0, "foo", []byte("gone"))
	testMQTTExpectNothing(t, r2)

	// A fresh v5 SUBSCRIBE of the same shared filter after the forced leave must
	// be a full (re)join: the forced leave deleted the group durable, so a stale
	// in-memory cons entry must not make the join skip recreating it. QoS1
	// delivery through the recreated durable proves it.
	codes := testMQTTSubV5(t, c2, r2, 1, []mqttV5SubFilter{{topic: "$share/g/foo", opts: 1}})
	if len(codes) != 1 || codes[0] != 1 {
		t.Fatalf("Expected SUBACK [1] on re-join after forced leave, got %v", codes)
	}
	testMQTTPublishV5(t, cp, 1, 1, "foo", []byte("rejoined"))
	testMQTTReadPubAck(t, rp, 1)
	topic, pl, qos, pi, ok := testMQTTTryReadPublishV5(r2, 2*time.Second)
	if !ok || topic != "foo" || string(pl) != "rejoined" || qos != 1 {
		t.Fatalf("expected QoS1 delivery after re-join; ok=%v topic=%q qos=%d", ok, topic, qos)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, c2, pi)
}

// A QoS1 message delivered to a member that disconnects without acking is
// redelivered to another member of the group after AckWait. Spec5 [4.8.2].
func TestMQTTv5SharedSubscriptionRedeliveryToOtherMember(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.AckWait = 250 * time.Millisecond
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	ca, ra := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rdA", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, ra)
	cb, rb := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rdB", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cb.Close()
	testMQTTReadConnAckV5(t, rb)
	testMQTTSubV5(t, ca, ra, 1, []mqttV5SubFilter{{topic: "$share/g/foo", opts: 1}})
	testMQTTSubV5(t, cb, rb, 1, []mqttV5SubFilter{{topic: "$share/g/foo", opts: 1}})

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rdpub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPublishV5(t, cp, 1, 1, "foo", []byte("redeliver"))
	testMQTTReadPubAck(t, rp, 1)

	// Whichever member first receives it does NOT ack and disconnects; the message
	// must be redelivered to the surviving member.
	survivor := rb
	survivorC := cb
	if _, _, _, _, ok := testMQTTTryReadPublishV5(ra, time.Second); ok {
		ca.Close() // A got it, didn't ack, drop it; B survives
	} else if _, _, _, _, ok := testMQTTTryReadPublishV5(rb, time.Second); ok {
		cb.Close() // B got it; A survives
		survivor = ra
		survivorC = ca
		defer ca.Close()
	} else {
		ca.Close()
		t.Fatal("neither member received the initial delivery")
	}
	// The survivor receives the redelivery (dup) after AckWait.
	topic, pl, _, pi, ok := testMQTTTryReadPublishV5(survivor, 3*time.Second)
	if !ok || topic != "foo" || string(pl) != "redeliver" {
		t.Fatalf("expected redelivery to survivor; ok=%v topic=%q payload=%q", ok, topic, pl)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, survivorC, pi)
}

// One UNSUBSCRIBE packet leaving several shared groups releases them off a
// single last-holder scan: durables still held by another member survive,
// the rest (including a "foo/#" filter's level-up durable) are deleted. Spec5 [4.8.2].

// Crash windows between a confirmed record save/delete and consumer teardown
// leak durables on the messages stream; the orphaned-consumer sweep reconciles
// them against the session records, while sparing referenced, non-MQTT, and
// too-young (grace window) consumers. Also exercises the sweep running at
// account session manager startup after a restart. Spec5 [4.8.2].

// A shared join whose membership persist fails is reported as a per-filter
// SUBACK failure, leaves no membership or durable behind, and an existing group
// member is unaffected by another member's failed join. Spec5 [4.8.2].

// A SUBSCRIBE packet whose FINAL session save fails is fully rolled back: no
// SUBACK (connection closes), neither the plain nor the shared filter from the
// packet is resumed, and no consumer from the packet remains. A QoS0->QoS1
// upgrade re-SUBSCRIBE rolls back to QoS0 with no durable; a QoS1->QoS0
// downgrade re-SUBSCRIBE keeps the pre-existing durable. Spec5 [4.8.2].

// A shared wildcard subscription must not match topics beginning with '$'.
// Spec [MQTT-4.7.2-1], Spec5 [4.8.2].
func TestMQTTv5SharedSubscriptionReservedTopics(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "resshare", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "$share/g/#", opts: 0}})

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "respub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	// A '$'-prefixed topic must not be delivered to the shared wildcard.
	testMQTTPublishV5(t, cp, 0, 0, "$sys/x", []byte("reserved"))
	testMQTTExpectNothing(t, r)
	// A normal topic is.
	testMQTTPublishV5(t, cp, 0, 0, "normal", []byte("ok"))
	testMQTTReadPublishV5(t, r, "normal", []byte("ok"))
}

// When the messages stream imposes a consumer InactiveThreshold (which would
// give the group durable a delete timer), a shared subscribe is refused with a
// per-filter failure and leaves no membership. Spec5 [4.8.2].

// Shared subscriptions work cluster-wide: members connected to different servers
// form one group (each message delivered exactly once across the cluster, for
// both QoS0- and QoS1-published messages), and the group durable is deleted only
// after the last member — possibly on another server — unsubscribes. Spec5 [4.8.2].

// A client must not be able to subscribe to the internal shared-subscription
// deliver subject and divert group deliveries. Spec5 [4.8.2].
func TestMQTTv5SharedSubscriptionDeliverSubjectRejected(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "qsubevil", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)
	// "$MQTT/qsub/x" converts to the internal NATS subject "$MQTT.qsub.x" and
	// must be rejected as an internal server subject.
	codes := testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "$MQTT/qsub/x", opts: 0}})
	if len(codes) != 1 || codes[0] != mqttSubAckFailure {
		t.Fatalf("Expected SUBACK [0x%x], got %v", mqttSubAckFailure, codes)
	}
}

// A persistent session's shared subscription survives a disconnect/reconnect:
// membership resumes and a QoS1 message published while offline is delivered.
// Spec5 [4.8.2].
func TestMQTTv5SharedSubscriptionSessionResume(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	ci := &mqttV5ConnInfo{clientID: "resumeshare", props: mqttV5ConnPropsSessionExpiry(300)}
	c, r := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	if sp, _, _ := testMQTTReadConnAckV5(t, r); sp {
		t.Fatal("Did not expect session present on first connect")
	}
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "$share/g/foo", opts: 1}})

	// Disconnect (session persists via the 300s expiry). Clean DISCONNECT so the
	// same-id resume below is not a takeover race.
	testMQTTDisconnect(t, c, nil)
	c.Close()

	// Publish a QoS1 message while the only member is offline; it is stored in
	// the group consumer and stalls until a member reconnects.
	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "resumepub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPublishV5(t, cp, 1, 1, "foo", []byte("offline"))
	testMQTTReadPubAck(t, rp, 1)

	// Reconnect the same session: membership resumes and the backlog is delivered.
	c2, r2 := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	if sp, _, _ := testMQTTReadConnAckV5(t, r2); !sp {
		t.Fatal("Expected session present on resume")
	}
	topic, pl, _, pi, ok := testMQTTTryReadPublishV5(r2, 2*time.Second)
	if !ok || topic != "foo" || string(pl) != "offline" {
		t.Fatalf("Expected resumed delivery of foo/offline, got topic=%q payload=%q ok=%v", topic, pl, ok)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, c2, pi)
}

// A QoS0-published message on the underlying topic is distributed to exactly one
// group member via the raw NATS queue subscription. Spec5 [4.8.2].
func TestMQTTv5SharedSubscriptionQoS0Distribution(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	ca, ra := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "q0a", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer ca.Close()
	testMQTTReadConnAckV5(t, ra)
	testMQTTSubV5(t, ca, ra, 1, []mqttV5SubFilter{{topic: "$share/g/foo", opts: 0}})
	cb, rb := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "q0b", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cb.Close()
	testMQTTReadConnAckV5(t, rb)
	testMQTTSubV5(t, cb, rb, 1, []mqttV5SubFilter{{topic: "$share/g/foo", opts: 0}})

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "q0pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)

	const n = 10
	got := map[string]int{}
	for i := 0; i < n; i++ {
		payload := []byte(fmt.Sprintf("q%d", i))
		testMQTTPublishV5(t, cp, 0, 0, "foo", payload)
		topic, pl, _, _, ok := testMQTTTryReadPublishV5(ra, 500*time.Millisecond)
		if !ok {
			topic, pl, _, _, ok = testMQTTTryReadPublishV5(rb, 500*time.Millisecond)
		}
		if !ok || topic != "foo" {
			t.Fatalf("message %d not delivered to any member (topic=%q)", i, topic)
		}
		got[string(pl)]++
	}
	if len(got) != n {
		t.Fatalf("Expected %d distinct QoS0 messages delivered once each, got %v", n, got)
	}
	testMQTTExpectNothing(t, ra)
	testMQTTExpectNothing(t, rb)
}

// The v5 Retain Handling subscription option controls whether retained messages
// are replayed at subscribe time: 0 always, 1 only when the subscription is new,
// 2 never. Spec5 [3.8.3.1].
func TestMQTTv5RetainHandling(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// Publish a retained message the subscribers below will (or won't) receive.
	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rhpub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, cp, rp, 1, true, 1, "rh/topic", []byte("retained"), nil)

	// opts byte: QoS in bits 0-1, Retain Handling in bits 4-5.
	rhOpts := func(qos, rh byte) byte { return qos | (rh << 4) }

	t.Run("RH=0 sends retained", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rh0", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "rh/topic", opts: rhOpts(1, 0)}})
		testMQTTReadPubV5Props(t, c, r, "rh/topic", []byte("retained"))
	})

	t.Run("RH=2 never sends retained", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rh2", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "rh/topic", opts: rhOpts(1, 2)}})
		testMQTTExpectNothing(t, r)
		// A live publish still reaches the subscription, proving it is active and
		// only the retained replay was suppressed.
		testMQTTPubV5Props(t, cp, rp, 1, false, 2, "rh/topic", []byte("live"), nil)
		testMQTTReadPubV5Props(t, c, r, "rh/topic", []byte("live"))
	})

	t.Run("RH=1 sends only for a new subscription", func(t *testing.T) {
		// The retained message must already exist before the first subscribe so
		// that a "new subscription" replay is actually exercised.
		testMQTTPubV5Props(t, cp, rp, 1, true, 3, "rh1/topic", []byte("retained1"), nil)

		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rh1", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		// First subscribe: the subscription is new, so retained is replayed.
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "rh1/topic", opts: rhOpts(1, 1)}})
		testMQTTReadPubV5Props(t, c, r, "rh1/topic", []byte("retained1"))
		// Re-subscribe to the same filter: the subscription already exists, so no
		// retained replay. A live publish confirms the sub is still active.
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "rh1/topic", opts: rhOpts(1, 1)}})
		testMQTTExpectNothing(t, r)
		testMQTTPubV5Props(t, cp, rp, 1, false, 4, "rh1/topic", []byte("live1"), nil)
		testMQTTReadPubV5Props(t, c, r, "rh1/topic", []byte("live1"))
	})

	// Retain Handling is per-subscription: an RH=2 filter in the same SUBSCRIBE
	// as an overlapping RH=0 wildcard must not itself replay retained messages,
	// even though the shared preload loads the subject for the wildcard.
	t.Run("RH=2 not leaked by overlapping RH=0 filter", func(t *testing.T) {
		testMQTTPubV5Props(t, cp, rp, 1, true, 5, "ov/topic", []byte("retained-ov"), nil)

		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rhov", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		// ov/+ (RH=0) matches the retained ov/topic; ov/topic (RH=2) must not add
		// a second copy. Both are QoS1 so ordering within the SUBACK is stable.
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{
			{topic: "ov/+", opts: rhOpts(1, 0)},
			{topic: "ov/topic", opts: rhOpts(1, 2)},
		})
		// Exactly one retained delivery (via ov/+), then nothing more.
		testMQTTReadPubV5Props(t, c, r, "ov/topic", []byte("retained-ov"))
		testMQTTExpectNothing(t, r)
	})
}

// The v5 Retain As Published subscription option (bit 3) controls the RETAIN
// flag on a live-forwarded message: kept as published when set, cleared when
// not. A retained replay to a new subscription always has RETAIN=1 regardless.
// Spec5 [3.8.3.1].
func TestMQTTv5RetainAsPublished(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const rapBit = byte(0x08)

	// runRAP: with both subscriptions established, a retained publish is forwarded
	// live keeping RETAIN only for the Retain As Published subscriber.
	runRAP := func(t *testing.T, qos byte, prefix string) {
		topic := prefix + "/t"

		a, ra := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: prefix + "-rap", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer a.Close()
		testMQTTReadConnAckV5(t, ra)
		testMQTTSubV5(t, a, ra, 1, []mqttV5SubFilter{{topic: topic, opts: qos | rapBit}})

		b, rb := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: prefix + "-plain", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer b.Close()
		testMQTTReadConnAckV5(t, rb)
		testMQTTSubV5(t, b, rb, 1, []mqttV5SubFilter{{topic: topic, opts: qos}})

		p, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: prefix + "-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer p.Close()
		testMQTTReadConnAckV5(t, rp)
		testMQTTPubV5Props(t, p, rp, qos, true, 1, topic, []byte("m"), nil)

		// RAP subscriber keeps RETAIN=1; the default subscriber gets RETAIN=0.
		testMQTTReadPubCheckRetainV5(t, a, ra, topic, []byte("m"), true)
		testMQTTReadPubCheckRetainV5(t, b, rb, topic, []byte("m"), false)
	}

	t.Run("QoS0", func(t *testing.T) { runRAP(t, 0, "rap0") })
	t.Run("QoS1", func(t *testing.T) { runRAP(t, 1, "rap1") })

	// A retained message replayed to a NEW subscription always has RETAIN=1, even
	// when that subscription did not request Retain As Published.
	t.Run("retained replay always sets RETAIN", func(t *testing.T) {
		p, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rapr-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer p.Close()
		testMQTTReadConnAckV5(t, rp)
		testMQTTPubV5Props(t, p, rp, 1, true, 1, "rapr/t", []byte("kept"), nil)

		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rapr-sub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "rapr/t", opts: 1}}) // no RAP
		testMQTTReadPubCheckRetainV5(t, c, r, "rapr/t", []byte("kept"), true)
	})

	// A QoS2 retained publish keeps RETAIN through the hold/PUBREL release: the
	// original RETAIN is restored from the stored marker on release. Subscribe at
	// QoS1 so the capped delivery is a simple PUBACK.
	t.Run("QoS2 publish keeps RETAIN via PUBREL", func(t *testing.T) {
		a, ra := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rap2-rap", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer a.Close()
		testMQTTReadConnAckV5(t, ra)
		testMQTTSubV5(t, a, ra, 1, []mqttV5SubFilter{{topic: "rap2/t", opts: 1 | rapBit}})

		p, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rap2-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer p.Close()
		testMQTTReadConnAckV5(t, rp)
		testMQTTPubV5Props(t, p, rp, 2, true, 1, "rap2/t", []byte("q2"), nil)
		testMQTTReadPubCheckRetainV5(t, a, ra, "rap2/t", []byte("q2"), true)
	})

	// The Nmqtt-Ret marker is honored only when its value is exactly "1"; an
	// explicit "0" (or junk) from a NATS publisher must not make a Retain As
	// Published subscriber see RETAIN=1.
	t.Run("Nmqtt-Ret not exactly 1 is not retained", func(t *testing.T) {
		a, ra := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rap-neg", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer a.Close()
		testMQTTReadConnAckV5(t, ra)
		testMQTTSubV5(t, a, ra, 1, []mqttV5SubFilter{{topic: "rapn/t", opts: rapBit}}) // QoS0 + RAP

		nc := natsConnect(t, s.ClientURL())
		defer nc.Close()
		hdr := nats.Header{}
		hdr.Set(mqttNatsHeader, "0")
		hdr.Set(mqttNatsHeaderRetain, "0") // not "1": must not be treated as retained
		if err := nc.PublishMsg(&nats.Msg{Subject: "rapn.t", Header: hdr, Data: []byte("z")}); err != nil {
			t.Fatalf("nats publish: %v", err)
		}
		nc.Flush()
		testMQTTReadPubCheckRetainV5(t, a, ra, "rapn/t", []byte("z"), false)
	})

	// Retain As Published is part of the session state and must survive a
	// reconnect of a persistent session.
	t.Run("survives reconnect", func(t *testing.T) {
		ci := &mqttV5ConnInfo{clientID: "rap-persist", props: mqttV5ConnPropsSessionExpiry(30)}
		c, r := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "rapp/t", opts: 1 | rapBit}})
		if _, err := testMQTTWrite(c, []byte{mqttPacketDisconnect, 0}); err != nil {
			t.Fatalf("Error writing DISCONNECT: %v", err)
		}
		c.Close()

		c2, r2 := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
		defer c2.Close()
		if sp, _, _ := testMQTTReadConnAckV5(t, r2); !sp {
			t.Fatal("Expected session present on reconnect")
		}
		p, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rapp-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer p.Close()
		testMQTTReadConnAckV5(t, rp)
		testMQTTPubV5Props(t, p, rp, 1, true, 1, "rapp/t", []byte("after"), nil)
		// The restored subscription still keeps RETAIN as published.
		testMQTTReadPubCheckRetainV5(t, c2, r2, "rapp/t", []byte("after"), true)
	})
}

// The v5 No Local subscription option (bit 2) must stop a message from being
// delivered back to the connection that published it, while a message from a
// different connection still arrives. Spec5 [3.8.3.1].
func TestMQTTv5NoLocal(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// opts byte: QoS in bits 0-1, No Local in bit 2.
	const noLocalBit = byte(0x04)

	// runNoLocal exercises the option at the given QoS: the No Local subscriber
	// must not get its own publish, but must get another connection's.
	runNoLocal := func(t *testing.T, qos byte, prefix string) {
		topic := prefix + "/topic"

		a, ra := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: prefix + "-a", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer a.Close()
		testMQTTReadConnAckV5(t, ra)
		testMQTTSubV5(t, a, ra, 1, []mqttV5SubFilter{{topic: topic, opts: qos | noLocalBit}})

		b, rb := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: prefix + "-b", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer b.Close()
		testMQTTReadConnAckV5(t, rb)
		testMQTTSubV5(t, b, rb, 1, []mqttV5SubFilter{{topic: topic, opts: qos}})

		// A publishes: its own No Local subscription must not receive it; B (which
		// did not set No Local) must. A gets only the PUBACK (its self-delivery is
		// suppressed), so there is no self-echo race here.
		testMQTTPubV5Props(t, a, ra, qos, false, 1, topic, []byte("from-a"), nil)
		testMQTTReadPubV5Props(t, b, rb, topic, []byte("from-a"))
		testMQTTExpectNothing(t, ra)

		// A different, unsubscribed connection publishes: A must receive it, since
		// No Local only blocks A's own publishes. Using a non-subscribed publisher
		// avoids a self-echo racing the PUBACK.
		p, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: prefix + "-p", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer p.Close()
		testMQTTReadConnAckV5(t, rp)
		testMQTTPubV5Props(t, p, rp, qos, false, 1, topic, []byte("from-p"), nil)
		testMQTTReadPubV5Props(t, a, ra, topic, []byte("from-p"))
	}

	t.Run("QoS0", func(t *testing.T) { runNoLocal(t, 0, "nl0") })
	t.Run("QoS1", func(t *testing.T) { runNoLocal(t, 1, "nl1") })

	// No Local is part of the session state, so it must survive a reconnect of a
	// persistent session (verifies the option is packed into the stored subs).
	t.Run("survives reconnect", func(t *testing.T) {
		ci := &mqttV5ConnInfo{clientID: "nl-persist", props: mqttV5ConnPropsSessionExpiry(30)}
		c, r := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "nlp/topic", opts: 1 | noLocalBit}})
		// Clean v5 DISCONNECT (reason 0), which keeps the session alive.
		if _, err := testMQTTWrite(c, []byte{mqttPacketDisconnect, 0}); err != nil {
			t.Fatalf("Error writing DISCONNECT: %v", err)
		}
		c.Close()

		// Reconnect the same client ID with a persistent session; the No Local
		// subscription is restored. Its own publish must still be suppressed.
		c2, r2 := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
		defer c2.Close()
		if sp, _, _ := testMQTTReadConnAckV5(t, r2); !sp {
			t.Fatal("Expected session present on reconnect")
		}
		testMQTTPubV5Props(t, c2, r2, 1, false, 1, "nlp/topic", []byte("own"), nil)
		testMQTTExpectNothing(t, r2)

		// A different connection publishing to the same topic still reaches it.
		other, ro := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "nlp-other", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer other.Close()
		testMQTTReadConnAckV5(t, ro)
		testMQTTPubV5Props(t, other, ro, 1, false, 1, "nlp/topic", []byte("external"), nil)
		testMQTTReadPubV5Props(t, c2, r2, "nlp/topic", []byte("external"))
	})

	// Re-subscribing an existing QoS1 filter must refresh No Local on the
	// JetStream delivery subscription used by the QoS 1/2 callback.
	t.Run("QoS1 re-subscribe toggles No Local", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "nlt", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)

		// Without No Local the client receives its own publish (PUBACK and the
		// self-echo can arrive in either order).
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "nlt/topic", opts: 1}})
		testMQTTPubV5SelfEcho(t, c, r, 1, "nlt/topic", []byte("m1"))

		// Re-subscribe with No Local: its own publish is now suppressed.
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "nlt/topic", opts: 1 | noLocalBit}})
		testMQTTPubV5Props(t, c, r, 1, false, 2, "nlt/topic", []byte("m2"), nil)
		testMQTTExpectNothing(t, r)

		// Toggle No Local back off: its own publish is delivered again.
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "nlt/topic", opts: 1}})
		testMQTTPubV5SelfEcho(t, c, r, 1, "nlt/topic", []byte("m3"))
	})

	// No Local must also suppress replaying a retained message the same session
	// published, while a different session's No Local subscription still gets it.
	t.Run("retained is suppressed for the publishing session", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "nlr", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		testMQTTPubV5Props(t, c, r, 1, true, 1, "nlr/topic", []byte("retained"), nil)

		// Same session subscribes with No Local: its own retained is not replayed.
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "nlr/topic", opts: 1 | noLocalBit}})
		testMQTTExpectNothing(t, r)

		// A different session with No Local still receives the retained message.
		d, rd := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "nlr-other", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer d.Close()
		testMQTTReadConnAckV5(t, rd)
		testMQTTSubV5(t, d, rd, 1, []mqttV5SubFilter{{topic: "nlr/topic", opts: 1 | noLocalBit}})
		testMQTTReadPubV5Props(t, d, rd, "nlr/topic", []byte("retained"))
	})

	// No Local on a Shared Subscription is a Protocol Error. Spec5 [MQTT-3.8.3-4].
	t.Run("no local on shared subscription rejected", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "nlsh", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)

		vh := newMQTTWriter(0)
		vh.WriteUint16(1)
		vh.WriteVarInt(0)
		vh.WriteBytes([]byte("$share/g/f"))
		vh.WriteByte(0x01 | noLocalBit)
		w := newMQTTWriter(0)
		w.WriteByte(mqttPacketSub | mqttSubscribeFlags)
		w.WriteVarInt(vh.Len())
		w.Write(vh.Bytes())
		if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
			t.Fatalf("Error writing SUBSCRIBE: %v", err)
		}
		b, _ := testMQTTReadPacket(t, r)
		if pt := b & mqttPacketMask; pt != mqttPacketDisconnect {
			t.Fatalf("Expected DISCONNECT (%x), got %x", mqttPacketDisconnect, pt)
		}
		reason, err := r.readByte("disconnect reason")
		if err != nil {
			t.Fatalf("Error reading disconnect reason: %v", err)
		}
		if reason != mqttReasonProtocolError {
			t.Fatalf("Expected reason 0x%x (protocol error), got 0x%x", mqttReasonProtocolError, reason)
		}
	})

	// A Will is server-originated, so it carries no No Local origin regardless of
	// which Will path fires or whether it is stored as retained. A subscriber
	// with the same client ID as the Will owner, using No Local, must still
	// receive the retained Will. Spec5 [3.8.3.1].
	t.Run("retained will is not subject to No Local", func(t *testing.T) {
		// A witness on a different client ID, subscribed before the Will fires. It
		// turns "the Will was published" from something to poll for into something
		// this test observes, so the same-ID reconnect below cannot race it.
		wit, rwit := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "wnl-witness", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer wit.Close()
		testMQTTReadConnAckV5(t, rwit)
		testMQTTSubV5(t, wit, rwit, 1, []mqttV5SubFilter{{topic: "wnl/topic", opts: 0}})

		retWill := &mqttWill{topic: []byte("wnl/topic"), message: []byte("gone"), qos: 0, retain: true}
		cw, rw := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "wnl", cleanStart: true, will: retWill}, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, rw)
		// Reason 0x04 tells the server to publish the Will immediately.
		if _, err := testMQTTWrite(cw, []byte{mqttPacketDisconnect, 1, mqttReasonDisconnectWithWill}); err != nil {
			t.Fatalf("Error writing DISCONNECT: %v", err)
		}
		cw.Close()
		testMQTTReadPublishV5(t, rwit, "wnl/topic", []byte("gone"))

		// The retained copy is stored after the live fan-out (mqttHandlePubRetain
		// runs once the message is on its way), so wait for the store itself rather
		// than for a subscribe to happen to catch it.
		testMQTTWaitRetained(t, s, "wnl.topic")

		// Reconnect with the same client ID and a No Local subscription. The Will
		// is server-originated (no origin stamped, on either the live header or the
		// retained copy), so it is delivered rather than suppressed.
		cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "wnl", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer cs.Close()
		testMQTTReadConnAckV5(t, rs)
		testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "wnl/topic", opts: noLocalBit}})
		testMQTTReadPublishV5(t, rs, "wnl/topic", []byte("gone"))
	})
}

// A No Local origin supplied by a plain NATS client must not be trusted: the
// origin marker is an HMAC under a per-server secret, so a client cannot forge
// one for a victim's session and silently drop that subscriber's messages. This
// covers both delivery paths that carry the marker.
func TestMQTTv5NoLocalOriginNotSpoofable(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// QoS0 direct path: a NATS client publishes to the subscriber's subject with
	// a forged Nmqtt-Origin. The QoS0 path never trusts the header (suppression
	// is only from a local MQTT publisher), so the message is delivered.
	t.Run("QoS0 direct", func(t *testing.T) {
		cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "spoofsub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer cs.Close()
		testMQTTReadConnAckV5(t, rs)
		testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "spoof/x", opts: 0x04}}) // No Local

		nc := natsConnect(t, s.ClientURL())
		defer nc.Close()
		hdr := nats.Header{}
		hdr.Set(mqttNatsHeader, "0") // parse MQTT metadata on the delivery path
		hdr.Set(mqttNatsHeaderNoLocal, getHash("spoofsub"))
		if err := nc.PublishMsg(&nats.Msg{Subject: "spoof.x", Header: hdr, Data: []byte("attack")}); err != nil {
			t.Fatalf("nats publish: %v", err)
		}
		nc.Flush()
		testMQTTReadPublishV5(t, rs, "spoof/x", []byte("attack"))
	})

	// QoS1/2 path: a NATS client with access to the MQTT stream subject injects a
	// QoS1-looking message carrying a forged Nmqtt-Origin. The stored marker is
	// HMAC-authenticated, so the forgery fails verification and the victim's No
	// Local QoS1 subscription still receives the message.
	t.Run("QoS1 stream injection", func(t *testing.T) {
		cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "spoofq", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer cs.Close()
		testMQTTReadConnAckV5(t, rs)
		testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "spoofq/x", opts: 0x01 | 0x04}}) // QoS1 + No Local

		nc := natsConnect(t, s.ClientURL())
		defer nc.Close()
		hdr := nats.Header{}
		hdr.Set(mqttNatsHeader, "1") // QoS1
		hdr.Set(mqttNatsHeaderNoLocal, getHash("spoofq"))
		// Inject directly into the MQTT messages stream subject for spoofq.x.
		if err := nc.PublishMsg(&nats.Msg{Subject: mqttStreamSubjectPrefix + "spoofq.x", Header: hdr, Data: []byte("attack")}); err != nil {
			t.Fatalf("nats publish: %v", err)
		}
		nc.Flush()
		testMQTTReadPublishV5(t, rs, "spoofq/x", []byte("attack"))
	})
}

// The origin marker is deterministic and emitted in a readable header, so it can
// be observed and replayed. That is benign: the marker only authenticates "this
// subscriber's own session published this subject+payload", so replaying a
// victim's marker can at most re-assert the victim's own origin (which No Local
// suppresses anyway), and cannot suppress an independently-authored message,
// which carries a different origin's marker. Spec5 [3.8.3.1].
func TestMQTTv5NoLocalMarkerReplayIsBenign(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// A plain NATS client on the subject observes the marker the victim emits.
	nc := natsConnect(t, s.ClientURL())
	defer nc.Close()
	obs, err := nc.SubscribeSync("rpx")
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	nc.Flush()

	v, rv := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rpvic", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer v.Close()
	testMQTTReadConnAckV5(t, rv)
	testMQTTSubV5(t, v, rv, 1, []mqttV5SubFilter{{topic: "rpx", opts: 0x01 | 0x04}}) // QoS1 + No Local
	testMQTTPubV5Props(t, v, rv, 1, false, 1, "rpx", []byte("P"), nil)
	testMQTTExpectNothing(t, rv) // own message suppressed

	// Capture the emitted origin marker from the live NATS delivery.
	m, err := obs.NextMsg(time.Second)
	if err != nil {
		t.Fatalf("observe: %v", err)
	}
	marker := m.Header.Get(mqttNatsHeaderNoLocal)
	if marker == _EMPTY_ {
		t.Fatal("expected an origin marker on the observed message")
	}

	// Replay the observed marker with the same payload into the messages stream.
	// It re-asserts the victim's own origin, so it is suppressed (harmless): the
	// attacker only gets its own injected duplicate dropped.
	hdr := nats.Header{}
	hdr.Set(mqttNatsHeader, "1")
	hdr.Set(mqttNatsHeaderNoLocal, marker)
	if err := nc.PublishMsg(&nats.Msg{Subject: mqttStreamSubjectPrefix + "rpx", Header: hdr, Data: []byte("P")}); err != nil {
		t.Fatalf("nats publish: %v", err)
	}
	nc.Flush()
	testMQTTExpectNothing(t, rv)

	// A legitimate third MQTT publisher sending the SAME payload is delivered:
	// its message carries a different origin's marker, so the replay cannot deny
	// independently-authored traffic.
	w, rw := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rpw", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer w.Close()
	testMQTTReadConnAckV5(t, rw)
	testMQTTPubV5Props(t, w, rw, 1, false, 1, "rpx", []byte("P"), nil)
	testMQTTReadPubV5Props(t, v, rv, "rpx", []byte("P"))
}

// No Local must still suppress a QoS1 self-published message when a subject
// mapping rewrites the published subject: the origin marker must bind the same
// (mapped) subject the message is stored and delivered under. Spec5 [3.8.3.1].

// Re-subscribing an existing QoS 1/2 filter at a different QoS must update the
// delivery cap used by the QoS 1/2 callback, which reads it off the (unchanged)
// JetStream delivery subscription. Spec5 [MQTT-3.8.4-3].
func TestMQTTv5ResubscribeRefreshesDeliveryQoS(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	sub, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rq-sub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer sub.Close()
	testMQTTReadConnAckV5(t, rs)
	// Subscribe at QoS2, then re-subscribe the same filter down to QoS1.
	testMQTTSubV5(t, sub, rs, 1, []mqttV5SubFilter{{topic: "rq/topic", opts: 2}})
	testMQTTSubV5(t, sub, rs, 1, []mqttV5SubFilter{{topic: "rq/topic", opts: 1}})

	pub, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rq-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, pub, rp, 2, false, 1, "rq/topic", []byte("m"), nil)

	// Delivery must be capped at the re-subscribed QoS1, not the original QoS2
	// (which would open a PUBREC handshake instead of a PUBACK).
	qos, pi := testMQTTReadPublishV5(t, rs, "rq/topic", []byte("m"))
	if qos != 1 {
		t.Fatalf("Expected delivery at QoS1 after re-subscribe, got QoS%d", qos)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, sub, pi)
}

// A v5 UNSUBACK must report 0x11 (No subscription existed) per filter that was
// not subscribed, not a blanket success. Spec5 [3.11.3].
func TestMQTTv5UnsubscribeNoSubscriptionExisted(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "nosub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "foo", opts: 0}})
	codes := testMQTTUnsubV5(t, c, r, 2, []string{"foo", "never/subscribed"})
	if len(codes) != 2 || codes[0] != mqttReasonSuccess || codes[1] != mqttReasonNoSubscriptionExisted {
		t.Fatalf("Expected [0x00 0x11], got %v", codes)
	}
}

// A v5 PUBCOMP for a PUBREL whose packet identifier has no session state must
// carry reason 0x92 (Packet Identifier not found). Spec5 [MQTT-4.3.3-1].
func TestMQTTv5PubCompPacketIDNotFound(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "pubrel92", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	// PUBREL for a PI the server has never seen.
	if _, err := testMQTTWrite(c, []byte{mqttPacketPubRel | 0x2, 2, 0, 42}); err != nil {
		t.Fatalf("Error writing PUBREL: %v", err)
	}
	b, pl := testMQTTReadPacket(t, r)
	if pt := b & mqttPacketMask; pt != mqttPacketPubComp {
		t.Fatalf("Expected PUBCOMP (%x), got %x", mqttPacketPubComp, pt)
	}
	if pi, err := r.readUint16("pubcomp pi"); err != nil || pi != 42 {
		t.Fatalf("Expected PUBCOMP pi=42, got %v (err=%v)", pi, err)
	}
	if pl < 3 {
		t.Fatalf("Expected a PUBCOMP reason code, got remaining length %d", pl)
	}
	reason, err := r.readByte("pubcomp reason")
	if err != nil {
		t.Fatalf("Error reading PUBCOMP reason: %v", err)
	}
	if reason != mqttReasonPacketIDNotFound {
		t.Fatalf("Expected reason 0x%x (packet ID not found), got 0x%x", mqttReasonPacketIDNotFound, reason)
	}
}

// An evicted v5 client must be told the session was taken over with a
// DISCONNECT 0x8E before the connection closes. Spec5 [3.1.4].
func TestMQTTv5SessionTakenOverDisconnect(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c1, r1 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "takeover", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c1.Close()
	testMQTTReadConnAckV5(t, r1)

	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "takeover", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTReadConnAckV5(t, r2)

	reason, props := testMQTTReadDisconnectV5(t, r1)
	if reason != mqttReasonSessionTakenOver {
		t.Fatalf("Expected reason 0x%x (session taken over), got 0x%x", mqttReasonSessionTakenOver, reason)
	}
	if props == nil || props.reasonString != mqttReasonStrSessionTakenOver {
		t.Fatalf("Expected reason string %q, got %+v", mqttReasonStrSessionTakenOver, props)
	}
}

// A connection displaced BEFORE its own CONNACK is closed silently: CONNACK must be the
// first packet a client sees [MQTT-3.2.0-1], and mqttAbortAcceptedConnect leaves a refused
// connection bound until its readLoop detaches it, so the takeover branch can find one.
//
// This is the CONNECT-takeover route's half of the CONNACK gate every displacement path
// shares (mqttNotifyDisplaced — the takeover-CLAIMING tail above it is this route's alone
// since issue #86); the persist, resolver and settlement routes are covered in
// disconnect_claim_test.go. Forcing connAckWritten false is targeted state injection — the
// second CONNECT still runs the real mqttProcessConnect displacement branch — and the test
// makes no claim about how such a connection arises. Its positive twin is the test above,
// which pins the 0x8E this case must suppress.
func TestMQTTv5TakeoverBeforeConnAckIsSilent(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c1, r1 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "takeoversilent", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c1.Close()
	testMQTTReadConnAckV5(t, r1)

	testMQTTGetClient(t, s, "takeoversilent").connAckWritten.Store(false)

	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "takeoversilent", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTReadConnAckV5(t, r2)

	if pt, _, ok := testMQTTReadPacketReady(r1, testMQTTTimeout); ok {
		t.Fatalf("Expected the displaced connection to be closed without a packet, got type %x", pt&mqttPacketMask)
	}
}

// mqttV5RequestProblemInfoProps builds a CONNECT properties body carrying only a
// Request Problem Information property with the given value (0 or 1).
func mqttV5RequestProblemInfoProps(v byte) []byte {
	return []byte{mqttPropRequestProblemInfo, v}
}

// mqttV5MaxPacketSizeProps builds a CONNECT properties body carrying only a
// Maximum Packet Size property.
func mqttV5MaxPacketSizeProps(max uint32) []byte {
	w := newMQTTWriter(0)
	w.WriteByte(mqttPropMaxPacketSize)
	w.WriteUint32(max)
	return w.Bytes()
}

// testMQTTReadPubCompV5 reads a PUBCOMP for expPI, returning its reason code and
// (when present) parsed properties.
func testMQTTReadPubCompV5(t testing.TB, r *mqttReader, expPI uint16) (byte, *mqttProperties) {
	t.Helper()
	b, pl := testMQTTReadPacket(t, r)
	if pt := b & mqttPacketMask; pt != mqttPacketPubComp {
		t.Fatalf("Expected PUBCOMP (%x), got %x", mqttPacketPubComp, pt)
	}
	start := r.pos
	pi, err := r.readUint16("pubcomp pi")
	if err != nil || pi != expPI {
		t.Fatalf("Expected PUBCOMP pi=%v, got %v (err=%v)", expPI, pi, err)
	}
	reason := byte(mqttReasonSuccess)
	if r.pos-start < pl {
		if reason, err = r.readByte("pubcomp reason"); err != nil {
			t.Fatalf("Error reading PUBCOMP reason: %v", err)
		}
	}
	var props *mqttProperties
	if r.pos-start < pl {
		if props, err = r.readProperties(mqttPacketPubComp); err != nil {
			t.Fatalf("Error reading PUBCOMP properties: %v", err)
		}
	}
	return reason, props
}

// testMQTTReadPubAckV5 reads a PUBACK for expPI, returning its reason code and
// (when present) parsed properties.
func testMQTTReadPubAckV5(t testing.TB, r *mqttReader, expPI uint16) (byte, *mqttProperties) {
	t.Helper()
	b, pl := testMQTTReadPacket(t, r)
	if pt := b & mqttPacketMask; pt != mqttPacketPubAck {
		t.Fatalf("Expected PUBACK (%x), got %x", mqttPacketPubAck, pt)
	}
	start := r.pos
	pi, err := r.readUint16("puback pi")
	if err != nil || pi != expPI {
		t.Fatalf("Expected PUBACK pi=%v, got %v (err=%v)", expPI, pi, err)
	}
	reason := byte(mqttReasonSuccess)
	if r.pos-start < pl {
		if reason, err = r.readByte("puback reason"); err != nil {
			t.Fatalf("Error reading PUBACK reason: %v", err)
		}
	}
	var props *mqttProperties
	if r.pos-start < pl {
		if props, err = r.readProperties(mqttPacketPubAck); err != nil {
			t.Fatalf("Error reading PUBACK properties: %v", err)
		}
	}
	return reason, props
}

// testMQTTReadPubRecV5 reads a PUBREC for expPI, returning its reason code and
// (when present) parsed properties.
func testMQTTReadPubRecV5(t testing.TB, r *mqttReader, expPI uint16) (byte, *mqttProperties) {
	t.Helper()
	b, pl := testMQTTReadPacket(t, r)
	if pt := b & mqttPacketMask; pt != mqttPacketPubRec {
		t.Fatalf("Expected PUBREC (%x), got %x", mqttPacketPubRec, pt)
	}
	start := r.pos
	pi, err := r.readUint16("pubrec pi")
	if err != nil || pi != expPI {
		t.Fatalf("Expected PUBREC pi=%v, got %v (err=%v)", expPI, pi, err)
	}
	reason := byte(mqttReasonSuccess)
	if r.pos-start < pl {
		if reason, err = r.readByte("pubrec reason"); err != nil {
			t.Fatalf("Error reading PUBREC reason: %v", err)
		}
	}
	var props *mqttProperties
	if r.pos-start < pl {
		if props, err = r.readProperties(mqttPacketPubRec); err != nil {
			t.Fatalf("Error reading PUBREC properties: %v", err)
		}
	}
	return reason, props
}

// A rejected v5 CONNACK carries a Reason String explaining the failure; a
// successful CONNACK carries none.
func TestMQTTv5ConnAckReasonString(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// Requesting enhanced authentication is rejected with 0x8C and a Reason
	// String. Spec5 [4.12].
	amProps := newMQTTWriter(0)
	amProps.WriteByte(mqttPropAuthMethod)
	amProps.WriteString("SCRAM-SHA-1")
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "am", cleanStart: true, props: amProps.Bytes()}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	_, reason, props := testMQTTReadConnAckV5(t, r)
	if reason != mqttReasonBadAuthMethod {
		t.Fatalf("Expected reason 0x%x, got 0x%x", mqttReasonBadAuthMethod, reason)
	}
	if props == nil || props.reasonString == _EMPTY_ {
		t.Fatalf("Expected a Reason String on the rejected CONNACK, got %+v", props)
	}

	// A successful CONNACK carries no Reason String.
	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "ok", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	_, reason, props = testMQTTReadConnAckV5(t, r2)
	if reason != mqttReasonSuccess {
		t.Fatalf("Expected success, got 0x%x", reason)
	}
	if props != nil && props.reasonString != _EMPTY_ {
		t.Fatalf("Expected no Reason String on success, got %q", props.reasonString)
	}
}

// A server-initiated DISCONNECT on a protocol error carries a Reason String.
func TestMQTTv5DisconnectReasonString(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "de", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	// A PUBLISH with a wildcard Response Topic is a Protocol Error. Spec5
	// [3.3.2.3.5].
	props := newMQTTWriter(0)
	props.WriteByte(mqttPropResponseTopic)
	props.WriteString("a/+/b")
	vh := newMQTTWriter(0)
	vh.WriteString("foo")
	vh.WriteVarInt(props.Len())
	vh.Write(props.Bytes())
	vh.Write([]byte("msg"))
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketPub)
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("Error writing PUBLISH: %v", err)
	}

	reason, dprops := testMQTTReadDisconnectV5(t, r)
	if reason != mqttReasonProtocolError {
		t.Fatalf("Expected reason 0x%x, got 0x%x", mqttReasonProtocolError, reason)
	}
	if dprops == nil || dprops.reasonString == _EMPTY_ {
		t.Fatalf("Expected a Reason String on the DISCONNECT, got %+v", dprops)
	}
}

// A SUBACK with a rejected filter (here a reserved internal subject) carries the
// failure text as the packet-level Reason String, alongside the per-filter 0x80
// code, while a valid filter in the same packet is still granted.
func TestMQTTv5SubAckReasonString(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sa", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	codes, props := testMQTTSubV5PropsEx(t, c, r, 1, nil, []mqttV5SubFilter{
		{topic: "$MQTT/sub/x", opts: 1},
		{topic: "bar", opts: 1},
	})
	if len(codes) != 2 || codes[0] != mqttSubAckFailure || codes[1] != 1 {
		t.Fatalf("Expected codes [0x%x, 1], got %v", mqttSubAckFailure, codes)
	}
	if props == nil || props.reasonString == _EMPTY_ {
		t.Fatalf("Expected a Reason String on the SUBACK, got %+v", props)
	}
}

// An UNSUBACK for a never-subscribed filter carries the failure text.
func TestMQTTv5UnsubAckReasonString(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "ua", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	codes, props := testMQTTUnsubV5Ex(t, c, r, 1, []string{"never/subscribed"})
	if len(codes) != 1 || codes[0] != mqttReasonNoSubscriptionExisted {
		t.Fatalf("Expected code [0x%x], got %v", mqttReasonNoSubscriptionExisted, codes)
	}
	if props == nil || props.reasonString == _EMPTY_ {
		t.Fatalf("Expected a Reason String on the UNSUBACK, got %+v", props)
	}
}

// A PUBCOMP with a failure reason (unknown packet identifier) carries the failure
// text as a Reason String.
func TestMQTTv5PubCompReasonString(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "pc", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	if _, err := testMQTTWrite(c, []byte{mqttPacketPubRel | 0x2, 2, 0, 42}); err != nil {
		t.Fatalf("Error writing PUBREL: %v", err)
	}
	reason, props := testMQTTReadPubCompV5(t, r, 42)
	if reason != mqttReasonPacketIDNotFound {
		t.Fatalf("Expected reason 0x%x, got 0x%x", mqttReasonPacketIDNotFound, reason)
	}
	if props == nil || props.reasonString == _EMPTY_ {
		t.Fatalf("Expected a Reason String on the PUBCOMP, got %+v", props)
	}
}

// Request Problem Information 0 suppresses Reason Strings on acks (SUBACK,
// PUBCOMP) but not on CONNACK/DISCONNECT, which the server MAY always send.
// Spec5 [3.1.2.11.7].
func TestMQTTv5ReasonStringRequestProblemInfo(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rpi", cleanStart: true, props: mqttV5RequestProblemInfoProps(0)}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	// SUBACK: failure code present, but no Reason String.
	codes, sprops := testMQTTSubV5PropsEx(t, c, r, 1, nil, []mqttV5SubFilter{{topic: "$MQTT/sub/x", opts: 1}})
	if len(codes) != 1 || codes[0] != mqttSubAckFailure {
		t.Fatalf("Expected code [0x%x], got %v", mqttSubAckFailure, codes)
	}
	if sprops != nil && sprops.reasonString != _EMPTY_ {
		t.Fatalf("RPI=0: expected no Reason String on SUBACK, got %q", sprops.reasonString)
	}

	// PUBCOMP: failure reason present, but no Reason String.
	if _, err := testMQTTWrite(c, []byte{mqttPacketPubRel | 0x2, 2, 0, 7}); err != nil {
		t.Fatalf("Error writing PUBREL: %v", err)
	}
	reason, pprops := testMQTTReadPubCompV5(t, r, 7)
	if reason != mqttReasonPacketIDNotFound {
		t.Fatalf("Expected reason 0x%x, got 0x%x", mqttReasonPacketIDNotFound, reason)
	}
	if pprops != nil && pprops.reasonString != _EMPTY_ {
		t.Fatalf("RPI=0: expected no Reason String on PUBCOMP, got %q", pprops.reasonString)
	}

	// DISCONNECT still carries a Reason String even with RPI=0.
	pw := newMQTTWriter(0)
	pw.WriteByte(mqttPropResponseTopic)
	pw.WriteString("a/+/b")
	vh := newMQTTWriter(0)
	vh.WriteString("foo")
	vh.WriteVarInt(pw.Len())
	vh.Write(pw.Bytes())
	vh.Write([]byte("msg"))
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketPub)
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("Error writing PUBLISH: %v", err)
	}
	dreason, dprops := testMQTTReadDisconnectV5(t, r)
	if dreason != mqttReasonProtocolError {
		t.Fatalf("Expected reason 0x%x, got 0x%x", mqttReasonProtocolError, dreason)
	}
	if dprops == nil || dprops.reasonString == _EMPTY_ {
		t.Fatalf("RPI=0: DISCONNECT must still carry a Reason String, got %+v", dprops)
	}

	// A rejected CONNACK on a second RPI=0 connection still carries text.
	amProps := newMQTTWriter(0)
	amProps.WriteByte(mqttPropRequestProblemInfo)
	amProps.WriteByte(0)
	amProps.WriteByte(mqttPropAuthMethod)
	amProps.WriteString("SCRAM-SHA-1")
	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rpi2", cleanStart: true, props: amProps.Bytes()}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	_, creason, cprops := testMQTTReadConnAckV5(t, r2)
	if creason != mqttReasonBadAuthMethod {
		t.Fatalf("Expected reason 0x%x, got 0x%x", mqttReasonBadAuthMethod, creason)
	}
	if cprops == nil || cprops.reasonString == _EMPTY_ {
		t.Fatalf("RPI=0: rejected CONNACK must still carry a Reason String, got %+v", cprops)
	}
}

// When adding a Reason String would exceed the client's Maximum Packet Size, the
// server drops only the Reason String, falling back to the exact short form of
// each packet. Exercises all four writer families (CONNACK, DISCONNECT, SUBACK,
// PUBCOMP) since each frames separately.
func TestMQTTv5ReasonStringMaxPacketSize(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// Small enough to leave no room for any Reason String (the shortest is ~38
	// bytes), but large enough for the success CONNACK (~16 bytes, now carrying
	// Topic Alias Maximum + Maximum Packet Size + Receive Maximum; Shared
	// Subscription Available is advertised by absence).
	tiny := mqttV5MaxPacketSizeProps(30)

	// SUBACK falls back: failure code present, no Reason String.
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mps", cleanStart: true, props: tiny}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)
	codes, sprops := testMQTTSubV5PropsEx(t, c, r, 1, nil, []mqttV5SubFilter{{topic: "$MQTT/sub/x", opts: 1}})
	if len(codes) != 1 || codes[0] != mqttSubAckFailure {
		t.Fatalf("Expected code [0x%x], got %v", mqttSubAckFailure, codes)
	}
	if sprops != nil && sprops.reasonString != _EMPTY_ {
		t.Fatalf("Tiny max: expected no Reason String on SUBACK, got %q", sprops.reasonString)
	}

	// PUBCOMP falls back to the exact 5-byte short form (reason, no properties).
	if _, err := testMQTTWrite(c, []byte{mqttPacketPubRel | 0x2, 2, 0, 5}); err != nil {
		t.Fatalf("Error writing PUBREL: %v", err)
	}
	reason, pprops := testMQTTReadPubCompV5(t, r, 5)
	if reason != mqttReasonPacketIDNotFound {
		t.Fatalf("Expected reason 0x%x, got 0x%x", mqttReasonPacketIDNotFound, reason)
	}
	if pprops != nil && pprops.reasonString != _EMPTY_ {
		t.Fatalf("Tiny max: expected no Reason String on PUBCOMP, got %q", pprops.reasonString)
	}

	// DISCONNECT falls back to the short form (no properties).
	pw := newMQTTWriter(0)
	pw.WriteByte(mqttPropResponseTopic)
	pw.WriteString("a/+/b")
	vh := newMQTTWriter(0)
	vh.WriteString("foo")
	vh.WriteVarInt(pw.Len())
	vh.Write(pw.Bytes())
	vh.Write([]byte("msg"))
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketPub)
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("Error writing PUBLISH: %v", err)
	}
	dreason, dprops := testMQTTReadDisconnectV5(t, r)
	if dreason != mqttReasonProtocolError {
		t.Fatalf("Expected reason 0x%x, got 0x%x", mqttReasonProtocolError, dreason)
	}
	if dprops != nil && dprops.reasonString != _EMPTY_ {
		t.Fatalf("Tiny max: expected no Reason String on DISCONNECT, got %q", dprops.reasonString)
	}

	// A rejected CONNACK on a second tiny-max connection also drops the text.
	amProps := newMQTTWriter(0)
	amProps.WriteByte(mqttPropMaxPacketSize)
	amProps.WriteUint32(12)
	amProps.WriteByte(mqttPropAuthMethod)
	amProps.WriteString("SCRAM-SHA-1")
	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mps2", cleanStart: true, props: amProps.Bytes()}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	_, creason, cprops := testMQTTReadConnAckV5(t, r2)
	if creason != mqttReasonBadAuthMethod {
		t.Fatalf("Expected reason 0x%x, got 0x%x", mqttReasonBadAuthMethod, creason)
	}
	if cprops != nil && cprops.reasonString != _EMPTY_ {
		t.Fatalf("Tiny max: expected no Reason String on CONNACK, got %q", cprops.reasonString)
	}

	// A control connection with a large limit still gets the SUBACK text.
	c3, r3 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mps3", cleanStart: true, props: mqttV5MaxPacketSizeProps(1024)}, o.MQTT.Host, o.MQTT.Port)
	defer c3.Close()
	testMQTTReadConnAckV5(t, r3)
	_, bigProps := testMQTTSubV5PropsEx(t, c3, r3, 1, nil, []mqttV5SubFilter{{topic: "$MQTT/sub/x", opts: 1}})
	if bigProps == nil || bigProps.reasonString == _EMPTY_ {
		t.Fatalf("Large max: expected a Reason String on SUBACK, got %+v", bigProps)
	}
}

// The server advertises its Maximum Packet Size (derived from max_payload) in the
// success CONNACK. Spec5 [3.2.2.3.6].
func TestMQTTv5MaxPacketSizeAdvertised(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		maxpay int32
	}{
		{"default", 0}, // 0 => opts default (1MB)
		{"explicit", 512},
	} {
		t.Run(test.name, func(t *testing.T) {
			o := testMQTTDefaultOptionsV5()
			if test.maxpay > 0 {
				o.MaxPayload = test.maxpay
			}
			s := testMQTTRunServer(t, o)
			defer testMQTTShutdownServer(s)

			c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "adv", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
			defer c.Close()
			_, reason, props := testMQTTReadConnAckV5(t, r)
			if reason != mqttReasonSuccess {
				t.Fatalf("Expected success, got 0x%x", reason)
			}
			if props == nil || !props.present[mqttPropMaxPacketSize] {
				t.Fatalf("Expected Maximum Packet Size advertised, got %+v", props)
			}
			if props.maxPacketSize != uint32(o.MaxPayload) {
				t.Fatalf("Expected Maximum Packet Size %d, got %d", o.MaxPayload, props.maxPacketSize)
			}
		})
	}
}

// A packet larger than the server's advertised Maximum Packet Size is rejected
// with a DISCONNECT 0x95 and the connection is closed; a packet at the limit is
// accepted. Spec5 [MQTT-3.2.2-15].
func TestMQTTv5MaxPacketSizeInboundEnforced(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MaxPayload = 512
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "in", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	// A SUBSCRIBE whose full packet is exactly 512 bytes is accepted. Fixed header
	// is 2 bytes (type + one-byte remaining length is too small; the packet is
	// >127 so remaining length takes 2 bytes -> fixed header 3). Rather than do the
	// arithmetic by hand, pad the topic filter so the whole packet lands on 512.
	buildSub := func(total int) []byte {
		// vh: pi(2) + props(1 empty) + filter(len prefix 2 + N + opts 1)
		// packet: type(1) + remlen varint + vh
		// Solve for filter length. Try 1- and 2-byte remaining-length encodings.
		for _, rl := range []int{1, 2} {
			fixed := 1 + rl
			vhLen := total - fixed
			filterLen := vhLen - (2 + 1 + 2 + 1)
			if filterLen < 1 {
				continue
			}
			vh := newMQTTWriter(0)
			vh.WriteUint16(1) // pi
			vh.WriteVarInt(0) // empty properties
			vh.WriteBytes([]byte(strings.Repeat("a", filterLen)))
			vh.WriteByte(0) // opts: QoS 0
			w := newMQTTWriter(0)
			w.WriteByte(mqttPacketSub | 0x2)
			w.WriteVarInt(vh.Len())
			w.Write(vh.Bytes())
			if b := w.Bytes(); len(b) == total {
				return b
			}
		}
		t.Fatalf("could not build a SUBSCRIBE of exactly %d bytes", total)
		return nil
	}

	// Exactly at the limit: accepted (SUBACK returned).
	if _, err := testMQTTWrite(c, buildSub(512)); err != nil {
		t.Fatalf("Error writing SUBSCRIBE: %v", err)
	}
	pt, pl := testMQTTReadPacket(t, r)
	if pt&mqttPacketMask != mqttPacketSubAck {
		t.Fatalf("Expected SUBACK for the at-limit packet, got %x", pt)
	}
	r.pos += pl // consume the SUBACK body so the next read is aligned

	// One byte over the limit: the read loop cuts it off and the server sends a
	// DISCONNECT 0x95, then closes.
	if _, err := testMQTTWrite(c, buildSub(513)); err != nil {
		t.Fatalf("Error writing SUBSCRIBE: %v", err)
	}
	reason, _ := testMQTTReadDisconnectV5(t, r)
	if reason != mqttReasonPacketTooLarge {
		t.Fatalf("Expected DISCONNECT reason 0x%x, got 0x%x", mqttReasonPacketTooLarge, reason)
	}
	testMQTTExpectDisconnect(t, c)
}

// A 3.1.1 client is not subject to the MQTT 5.0 Maximum Packet Size framing
// limit: none was advertised to it. Its framing bound is max_payload plus room
// for a topic or filter (mqttConnectedPacketOverhead, issue #122), so a post-connect
// packet larger than max_payload but within that room is processed as before.
func TestMQTTv5MaxPacketSizeInboundV4Unaffected(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MaxPayload = 512
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// A 3.1.1 CONNECT against the v5-enabled server.
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: "v4", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)

	// A SUBSCRIBE well over 512 bytes (topic filter padded) is still accepted:
	// a filter is not payload, and the 3.1.1 bound leaves room for one.
	filter := strings.Repeat("a", 700)
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: filter, qos: 0}}, []byte{0})
}

// A connected v5 client's claimed length is judged at the fixed header (issue #122):
// over the advertised Maximum Packet Size it is Packet Too Large, even when the
// length is also wrong for its type; within it, a fixed-length type claiming a
// body is Malformed. Neither waits for the claimed body.
func TestMQTTv5IncompletePacketRefusedBeforeBuffering(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MaxPayload = 1024
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	for _, test := range []struct {
		name   string
		header byte
		remLen int
		body   []byte
		reason byte
	}{
		{"publish over the maximum", mqttPacketPub, mqttMaxPayloadSize, append([]byte{0, 3, 'f', 'o', 'o'}, bytes.Repeat([]byte{'A'}, 100)...), mqttReasonPacketTooLarge},
		{"pingreq claiming a body", mqttPacketPing, 1000, nil, mqttReasonMalformedPacket},
		{"pingreq claiming over the maximum", mqttPacketPing, 2000, nil, mqttReasonPacketTooLarge},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
			defer c.Close()
			testMQTTReadConnAckV5(t, r)

			w := newMQTTWriter(0)
			w.WriteByte(test.header)
			w.WriteVarInt(test.remLen)
			w.Write(test.body)
			if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
				t.Fatalf("Error writing packet: %v", err)
			}

			reason, _ := testMQTTReadDisconnectV5(t, r)
			if reason != test.reason {
				t.Fatalf("Expected DISCONNECT reason 0x%x, got 0x%x", test.reason, reason)
			}
			testMQTTExpectDisconnect(t, c)
		})
	}
}

// A v5 PUBLISH within the advertised Maximum Packet Size whose NATS re-encoding
// exceeds the account max payload is not fatal: the message is discarded and the
// server responds with a Quota Exceeded (0x97) ack for QoS 1/2 (silently for
// QoS 0), keeping the connection alive. Spec5 [3.4.2.1], [3.5.2.1].
func TestMQTTv5MaxPacketSizeQuotaExceeded(t *testing.T) {
	t.Parallel()
	payload := bytes.Repeat([]byte("x"), 2000)
	subj, err := mqttTopicToNATSPubSubject([]byte("foo"))
	if err != nil {
		t.Fatalf("subject conversion: %v", err)
	}
	pp := &mqttPublish{topic: []byte("foo"), subject: subj, msg: payload, sz: len(payload)}
	// The smallest re-encoded form is the QoS0 non-retained delivery: no origin
	// marker (mqttProcessPub only stamps one for qos>0 or retained), no subject
	// headers, no TTL. QoS1 adds the origin and QoS2 the subject headers, so both
	// are larger. Setting max_payload one below this smallest form puts every QoS
	// over the quota, while the raw PUBLISH packet (no NATS headers) stays under
	// the advertised limit and so reaches the quota check, not the framing limit.
	minEnc := mqttComputeNatsMsgSize(pp, false, 0, _EMPTY_, false, _EMPTY_, _EMPTY_)

	pubOver := func(t *testing.T, c net.Conn, qos byte, pi uint16) {
		testMQTTPublishV5(t, c, qos, pi, "foo", payload)
	}

	run := func(t *testing.T) (*Server, *Options) {
		o := testMQTTDefaultOptionsV5()
		o.MaxPayload = int32(minEnc - 1)
		s := testMQTTRunServer(t, o)
		return s, o
	}

	t.Run("qos1", func(t *testing.T) {
		s, o := run(t)
		defer testMQTTShutdownServer(s)
		// A separate subscriber verifies nothing is delivered.
		cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "q1sub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer cs.Close()
		testMQTTReadConnAckV5(t, rs)
		testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "foo", opts: 1}})

		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "q1", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		pubOver(t, c, 1, 7)
		reason, props := testMQTTReadPubAckV5(t, r, 7)
		if reason != mqttReasonQuotaExceeded {
			t.Fatalf("Expected PUBACK reason 0x%x, got 0x%x", mqttReasonQuotaExceeded, reason)
		}
		if props == nil || props.reasonString == _EMPTY_ {
			t.Fatalf("Expected a Reason String on the quota PUBACK, got %+v", props)
		}
		// Connection stays up and nothing was delivered.
		testMQTTFlush(t, c, nil, r)
		testMQTTExpectNothing(t, rs)
	})

	t.Run("qos2", func(t *testing.T) {
		s, o := run(t)
		defer testMQTTShutdownServer(s)
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "q2", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		pubOver(t, c, 2, 8)
		reason, props := testMQTTReadPubRecV5(t, r, 8)
		if reason != mqttReasonQuotaExceeded {
			t.Fatalf("Expected PUBREC reason 0x%x, got 0x%x", mqttReasonQuotaExceeded, reason)
		}
		if props == nil || props.reasonString == _EMPTY_ {
			t.Fatalf("Expected a Reason String on the quota PUBREC, got %+v", props)
		}
		// A failed PUBREC ends the QoS2 flow; a stray PUBREL gets PUBCOMP 0x92.
		if _, err := testMQTTWrite(c, []byte{mqttPacketPubRel | 0x2, 2, 0, 8}); err != nil {
			t.Fatalf("Error writing PUBREL: %v", err)
		}
		if creason, _ := testMQTTReadPubCompV5(t, r, 8); creason != mqttReasonPacketIDNotFound {
			t.Fatalf("Expected PUBCOMP 0x%x, got 0x%x", mqttReasonPacketIDNotFound, creason)
		}
	})

	t.Run("qos0", func(t *testing.T) {
		s, o := run(t)
		defer testMQTTShutdownServer(s)
		// A subscriber verifies the over-quota QoS0 message is discarded, not
		// delivered.
		cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "q0sub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer cs.Close()
		testMQTTReadConnAckV5(t, rs)
		testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "foo", opts: 0}})

		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "q0", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		pubOver(t, c, 0, 0)
		// No ack for QoS0; the connection stays alive and nothing is delivered.
		testMQTTFlush(t, c, nil, r)
		testMQTTExpectNothing(t, rs)
	})
}

// testMQTTPublishV5Props publishes a v5 PUBLISH carrying the given raw
// properties body (without the leading length varint).
func testMQTTPublishV5Props(t testing.TB, c net.Conn, qos byte, pi uint16, topic string, propsBody, payload []byte) {
	t.Helper()
	flags := qos << 1
	vh := newMQTTWriter(0)
	vh.WriteBytes([]byte(topic))
	if qos > 0 {
		vh.WriteUint16(pi)
	}
	vh.WriteVarInt(len(propsBody))
	vh.Write(propsBody)
	vh.Write(payload)
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketPub | flags)
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("Error writing PUBLISH: %v", err)
	}
}

// A v5 PUBLISH that declares its payload is UTF-8 (Payload Format Indicator = 1)
// but carries a non-UTF-8 payload is a Payload Format Invalid error: QoS>0 gets
// a non-fatal ack with reason 0x99 and the message is discarded; QoS0 is closed
// with DISCONNECT 0x99. A valid payload, or PFI=0, is delivered normally.
// Spec5 [3.3.2.3.2], reason 0x99.
func TestMQTTv5PayloadFormatInvalid(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	pfi1 := []byte{mqttPropPayloadFormat, 1}
	pfi0 := []byte{mqttPropPayloadFormat, 0}
	badUTF8 := []byte{0xff, 0xfe, 0xfd}
	goodUTF8 := []byte("héllo")

	// A subscriber to observe whether a rejected message leaks through.
	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "pfisub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "foo", opts: 0}})

	t.Run("qos1 invalid -> PUBACK 0x99, discarded", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "pfi1", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		testMQTTPublishV5Props(t, c, 1, 7, "foo", pfi1, badUTF8)
		reason, _ := testMQTTReadPubAckV5(t, r, 7)
		if reason != mqttReasonPayloadFormatInvalid {
			t.Fatalf("Expected PUBACK reason 0x%x, got 0x%x", mqttReasonPayloadFormatInvalid, reason)
		}
		testMQTTFlush(t, c, nil, r)
		testMQTTExpectNothing(t, rs)
	})

	t.Run("qos2 invalid -> PUBREC 0x99, discarded", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "pfi2", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		testMQTTPublishV5Props(t, c, 2, 8, "foo", pfi1, badUTF8)
		reason, _ := testMQTTReadPubRecV5(t, r, 8)
		if reason != mqttReasonPayloadFormatInvalid {
			t.Fatalf("Expected PUBREC reason 0x%x, got 0x%x", mqttReasonPayloadFormatInvalid, reason)
		}
		testMQTTFlush(t, c, nil, r)
		testMQTTExpectNothing(t, rs)
	})

	t.Run("qos0 invalid -> DISCONNECT 0x99", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "pfi0", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		testMQTTPublishV5Props(t, c, 0, 0, "foo", pfi1, badUTF8)
		if reason, _ := testMQTTReadDisconnectV5(t, r); reason != mqttReasonPayloadFormatInvalid {
			t.Fatalf("Expected DISCONNECT reason 0x%x, got 0x%x", mqttReasonPayloadFormatInvalid, reason)
		}
		testMQTTExpectNothing(t, rs)
	})

	t.Run("valid UTF-8 with PFI=1 is delivered", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "pfiok", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		testMQTTPublishV5Props(t, c, 1, 9, "foo", pfi1, goodUTF8)
		if reason, _ := testMQTTReadPubAckV5(t, r, 9); reason != mqttReasonSuccess {
			t.Fatalf("Expected PUBACK success, got 0x%x", reason)
		}
		testMQTTReadPublishV5(t, rs, "foo", goodUTF8)
	})

	t.Run("PFI=0 skips validation", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "pfizero", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		testMQTTPublishV5Props(t, c, 1, 10, "foo", pfi0, badUTF8)
		if reason, _ := testMQTTReadPubAckV5(t, r, 10); reason != mqttReasonSuccess {
			t.Fatalf("Expected PUBACK success, got 0x%x", reason)
		}
		testMQTTReadPublishV5(t, rs, "foo", badUTF8)
	})
}

// A CONNECT whose Will declares PFI=1 but carries a non-UTF-8 Will payload is
// rejected with CONNACK 0x99. Spec5 [3.1.3.2.2].
func TestMQTTv5WillPayloadFormatInvalid(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	will := &mqttWill{topic: []byte("will/topic"), message: []byte{0xff, 0xfe}, qos: 0}
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{
		clientID: "willpfi", cleanStart: true, will: will,
		willProps: []byte{mqttPropPayloadFormat, 1},
	}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	if _, reason, _ := testMQTTReadConnAckV5(t, r); reason != mqttReasonPayloadFormatInvalid {
		t.Fatalf("Expected CONNACK reason 0x%x, got 0x%x", mqttReasonPayloadFormatInvalid, reason)
	}
}

// The server returns a CONNACK Response Information property only when it is
// configured with a base response topic AND the client set Request Response
// Information = 1. Spec5 [3.2.2.3.15].
func TestMQTTv5ResponseInformation(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.ResponseInformation = "resp/base"
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	reqRRI := []byte{mqttPropRequestResponseInfo, 1}

	t.Run("requested and configured -> present", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "ri1", cleanStart: true, props: reqRRI}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		_, reason, props := testMQTTReadConnAckV5(t, r)
		if reason != mqttReasonSuccess {
			t.Fatalf("Expected success, got 0x%x", reason)
		}
		if props == nil || props.responseInfo != "resp/base" {
			t.Fatalf("Expected Response Information %q, got %+v", "resp/base", props)
		}
	})

	t.Run("not requested -> absent", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "ri2", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		_, _, props := testMQTTReadConnAckV5(t, r)
		if props != nil && props.responseInfo != _EMPTY_ {
			t.Fatalf("Expected no Response Information, got %q", props.responseInfo)
		}
	})
}

// With no configured base response topic, requesting Response Information yields
// none (it is a server MAY). Spec5 [3.2.2.3.15].
func TestMQTTv5ResponseInformationUnconfigured(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "ri3", cleanStart: true, props: []byte{mqttPropRequestResponseInfo, 1}}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	_, _, props := testMQTTReadConnAckV5(t, r)
	if props != nil && props.responseInfo != _EMPTY_ {
		t.Fatalf("Expected no Response Information when unconfigured, got %q", props.responseInfo)
	}
}

// A success CONNACK that cannot fit the client's Maximum Packet Size is not sent
// and the connection is closed, with no acceptance side effects: no Will is
// published and no resumable session is left behind. Spec5 [MQTT-3.1.2-24].
func TestMQTTv5MaxPacketSizeConnAckSuppressed(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	t.Run("new session: no CONNACK, no Will, no saved session", func(t *testing.T) {
		// Subscriber for the Will topic.
		cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "csub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer cs.Close()
		testMQTTReadConnAckV5(t, rs)
		testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "will/topic", opts: 0}})

		// CONNECT with a Will and a persistent session, but a Maximum Packet Size
		// of 5 (too small for any success CONNACK).
		will := &mqttWill{topic: []byte("will/topic"), message: []byte("bye"), qos: 0}
		props := append(mqttV5MaxPacketSizeProps(5), mqttV5ConnPropsSessionExpiry(3600)...)
		c, _ := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "supp", will: will, props: props}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTExpectDisconnect(t, c)

		// No Will published to the subscriber.
		testMQTTExpectNothing(t, rs)

		// No resumable session: a normal reconnect reports session present false.
		c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "supp", cleanStart: false}, o.MQTT.Host, o.MQTT.Port)
		defer c2.Close()
		sp, reason, _ := testMQTTReadConnAckV5(t, r2)
		if reason != mqttReasonSuccess {
			t.Fatalf("Expected success on reconnect, got 0x%x", reason)
		}
		if sp {
			t.Fatalf("Expected no session present after a suppressed CONNACK")
		}
	})

	t.Run("live client not evicted by a failed reconnect", func(t *testing.T) {
		// A persistent v5 client stays connected.
		ca, ra := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "live", cleanStart: false, props: mqttV5ConnPropsSessionExpiry(3600)}, o.MQTT.Host, o.MQTT.Port)
		defer ca.Close()
		testMQTTReadConnAckV5(t, ra)

		// A reconnect with the same client ID and a too-small max fails.
		cb, _ := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "live", cleanStart: false, props: mqttV5MaxPacketSizeProps(5)}, o.MQTT.Host, o.MQTT.Port)
		defer cb.Close()
		testMQTTExpectDisconnect(t, cb)

		// The original client must still be connected and functional.
		testMQTTFlush(t, ca, nil, ra)
	})

	t.Run("disconnected persistent session preserved", func(t *testing.T) {
		// Establish then cleanly close a persistent session.
		c1, r1 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "keep", cleanStart: false, props: mqttV5ConnPropsSessionExpiry(3600)}, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, r1)
		// Normal v5 DISCONNECT (reason 0x00) keeps the persistent session.
		if _, err := testMQTTWrite(c1, []byte{mqttPacketDisconnect, 1, mqttReasonSuccess}); err != nil {
			t.Fatalf("Error writing DISCONNECT: %v", err)
		}
		c1.Close()

		// A reconnect with a too-small max fails and must not clear the session.
		cf, _ := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "keep", cleanStart: false, props: mqttV5MaxPacketSizeProps(5)}, o.MQTT.Host, o.MQTT.Port)
		defer cf.Close()
		testMQTTExpectDisconnect(t, cf)

		// A normal reconnect still resumes the session.
		c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "keep", cleanStart: false}, o.MQTT.Host, o.MQTT.Port)
		defer c2.Close()
		sp, reason, _ := testMQTTReadConnAckV5(t, r2)
		if reason != mqttReasonSuccess {
			t.Fatalf("Expected success on reconnect, got 0x%x", reason)
		}
		if !sp {
			t.Fatalf("Expected the persistent session to be preserved")
		}
	})
}

// testMQTTPublishV5Dup is testMQTTPublishV5 but sets the DUP flag, to exercise a
// re-send of an in-flight packet identifier.
func testMQTTPublishV5Dup(t testing.TB, c net.Conn, qos byte, pi uint16, topic string, payload []byte) {
	t.Helper()
	flags := qos<<1 | mqttPubFlagDup
	vh := newMQTTWriter(0)
	vh.WriteBytes([]byte(topic))
	vh.WriteUint16(pi)
	vh.WriteVarInt(0) // empty properties
	vh.Write(payload)
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketPub | flags)
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("Error writing PUBLISH: %v", err)
	}
}

// The advertised Receive Maximum in the success CONNACK reflects the configured
// option: default when unset, the explicit value otherwise, and omitted (absent
// => 65535) when disabled. Spec5 [3.2.2.3.3].
func TestMQTTv5ServerReceiveMaximumAdvertised(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		opt    int
		expSet bool
		expVal uint16
	}{
		{"default", 0, true, mqttDefaultReceiveMax},
		{"explicit", 5, true, 5},
		{"disabled", -1, false, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			o := testMQTTDefaultOptionsV5()
			o.MQTT.ReceiveMaximum = test.opt
			s := testMQTTRunServer(t, o)
			defer testMQTTShutdownServer(s)

			c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rm", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
			defer c.Close()
			_, reason, props := testMQTTReadConnAckV5(t, r)
			if reason != mqttReasonSuccess {
				t.Fatalf("Expected success, got 0x%x", reason)
			}
			if props.present[mqttPropReceiveMaximum] != test.expSet {
				t.Fatalf("Receive Maximum present=%v, want %v", props.present[mqttPropReceiveMaximum], test.expSet)
			}
			if test.expSet && props.receiveMax != test.expVal {
				t.Fatalf("Receive Maximum=%d, want %d", props.receiveMax, test.expVal)
			}
		})
	}
}

// The Receive Maximum property is part of the success CONNACK and so participates
// in the client Maximum Packet Size fit check [MQTT-3.1.2-24]: at a client limit
// that fits the CONNACK only without the property, enabling Receive Maximum makes
// the frame unsendable and the server closes the connection without committing
// session state, while disabling it lets the same connection succeed.
func TestMQTTv5ServerReceiveMaximumConnAckFit(t *testing.T) {
	t.Parallel()
	// Measure the exact success CONNACK size with Receive Maximum advertised.
	// MaxPayload is fixed so the Maximum Packet Size property is present and its
	// size constant across runs.
	measure := func() int {
		o := testMQTTDefaultOptionsV5()
		o.MaxPayload = 512
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "probe", cleanStart: true, props: mqttV5MaxPacketSizeProps(1000)}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		b, pl := testMQTTReadPacket(t, r)
		if pt := b & mqttPacketMask; pt != mqttPacketConnectAck {
			t.Fatalf("Expected CONNACK, got %x", pt)
		}
		if pl >= 128 {
			t.Fatalf("Unexpectedly large CONNACK (%d bytes); the +2 framing assumption below breaks", pl)
		}
		return 2 + pl // type byte + one-byte remaining length + body
	}
	fullLen := measure()

	// With Receive Maximum enabled (default), a client limit one byte below the
	// full CONNACK cannot fit it: the server closes without a CONNACK and leaves
	// no resumable session behind.
	t.Run("enabled: too-small limit closes with no session", func(t *testing.T) {
		o := testMQTTDefaultOptionsV5()
		o.MaxPayload = 512
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)

		props := append(mqttV5MaxPacketSizeProps(uint32(fullLen-1)), mqttV5ConnPropsSessionExpiry(3600)...)
		c, _ := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "fit", props: props}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTExpectDisconnect(t, c)

		// No session was committed: a normal reconnect reports session present false.
		c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "fit", cleanStart: false}, o.MQTT.Host, o.MQTT.Port)
		defer c2.Close()
		sp, reason, _ := testMQTTReadConnAckV5(t, r2)
		if reason != mqttReasonSuccess || sp {
			t.Fatalf("Expected fresh session on reconnect (sp=false), got sp=%v reason=0x%x", sp, reason)
		}
	})

	// An exact-fit limit succeeds and the property is present.
	t.Run("enabled: exact-fit limit succeeds", func(t *testing.T) {
		o := testMQTTDefaultOptionsV5()
		o.MaxPayload = 512
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)

		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "fit2", cleanStart: true, props: mqttV5MaxPacketSizeProps(uint32(fullLen))}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		_, reason, props := testMQTTReadConnAckV5(t, r)
		if reason != mqttReasonSuccess || !props.present[mqttPropReceiveMaximum] {
			t.Fatalf("Expected success with Receive Maximum, got reason=0x%x props=%+v", reason, props)
		}
	})

	// The very same too-small limit succeeds when Receive Maximum is disabled: its
	// 3 bytes are exactly what tipped the frame over.
	t.Run("disabled: same limit succeeds", func(t *testing.T) {
		o := testMQTTDefaultOptionsV5()
		o.MaxPayload = 512
		o.MQTT.ReceiveMaximum = -1
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)

		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "fit3", cleanStart: true, props: mqttV5MaxPacketSizeProps(uint32(fullLen - 1))}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		_, reason, props := testMQTTReadConnAckV5(t, r)
		if reason != mqttReasonSuccess {
			t.Fatalf("Expected success with Receive Maximum disabled, got 0x%x", reason)
		}
		if props.present[mqttPropReceiveMaximum] {
			t.Fatalf("Expected no Receive Maximum when disabled, got %+v", props)
		}
	})
}

// A client that keeps more inbound QoS 2 PUBLISH awaiting PUBREL than the
// advertised Receive Maximum is disconnected with reason 0x93. Spec5 [4.9].
func TestMQTTv5ServerReceiveMaximumQoS2Enforced(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.ReceiveMaximum = 2
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "enf", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	// Two QoS 2 PUBLISH fill the quota (each held awaiting PUBREL).
	for pi := uint16(1); pi <= 2; pi++ {
		testMQTTPublishV5(t, c, 2, pi, "foo", []byte("m"))
		if reason, _ := testMQTTReadPubRecV5(t, r, pi); reason != mqttReasonSuccess {
			t.Fatalf("pi=%d: expected success PUBREC, got 0x%x", pi, reason)
		}
	}
	// A third exceeds it: DISCONNECT 0x93 with a Reason String, then close.
	testMQTTPublishV5(t, c, 2, 3, "foo", []byte("m"))
	reason, props := testMQTTReadDisconnectV5(t, r)
	if reason != mqttReasonReceiveMaxExceeded {
		t.Fatalf("Expected DISCONNECT 0x%x, got 0x%x", mqttReasonReceiveMaxExceeded, reason)
	}
	if props == nil || props.reasonString == _EMPTY_ {
		t.Fatalf("Expected a Reason String on the 0x93 DISCONNECT, got %+v", props)
	}
	testMQTTExpectDisconnect(t, c)
}

// A PUBREL returns the client's send-quota slot, so a subsequent QoS 2 PUBLISH is
// accepted. Spec5 [4.9].
func TestMQTTv5ServerReceiveMaximumPubRelFreesSlot(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.ReceiveMaximum = 1
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "free", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	testMQTTPublishV5(t, c, 2, 1, "foo", []byte("m"))
	if reason, _ := testMQTTReadPubRecV5(t, r, 1); reason != mqttReasonSuccess {
		t.Fatalf("pi=1: expected success PUBREC, got 0x%x", reason)
	}
	// PUBREL frees the only slot.
	if _, err := testMQTTWrite(c, []byte{mqttPacketPubRel | 0x2, 2, 0, 1}); err != nil {
		t.Fatalf("Error writing PUBREL: %v", err)
	}
	if reason, _ := testMQTTReadPubCompV5(t, r, 1); reason != mqttReasonSuccess {
		t.Fatalf("pi=1: expected success PUBCOMP, got 0x%x", reason)
	}
	// The slot is available again.
	testMQTTPublishV5(t, c, 2, 2, "foo", []byte("m"))
	if reason, _ := testMQTTReadPubRecV5(t, r, 2); reason != mqttReasonSuccess {
		t.Fatalf("pi=2: expected success PUBREC after PUBREL freed the slot, got 0x%x", reason)
	}
}

// A DUP re-send of a QoS 2 PUBLISH already awaiting PUBREL is not a new send and
// must not consume a second quota slot. Spec5 [4.9].
func TestMQTTv5ServerReceiveMaximumDupNotDoubleCounted(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.ReceiveMaximum = 1
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "dup", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	testMQTTPublishV5(t, c, 2, 1, "foo", []byte("m"))
	if reason, _ := testMQTTReadPubRecV5(t, r, 1); reason != mqttReasonSuccess {
		t.Fatalf("pi=1: expected success PUBREC, got 0x%x", reason)
	}
	// Re-send the same PI with DUP: still one slot, so a second PUBREC and no
	// disconnect.
	testMQTTPublishV5Dup(t, c, 2, 1, "foo", []byte("m"))
	if reason, _ := testMQTTReadPubRecV5(t, r, 1); reason != mqttReasonSuccess {
		t.Fatalf("pi=1 DUP: expected success PUBREC, got 0x%x", reason)
	}
	// The flow completes normally.
	if _, err := testMQTTWrite(c, []byte{mqttPacketPubRel | 0x2, 2, 0, 1}); err != nil {
		t.Fatalf("Error writing PUBREL: %v", err)
	}
	if reason, _ := testMQTTReadPubCompV5(t, r, 1); reason != mqttReasonSuccess {
		t.Fatalf("pi=1: expected success PUBCOMP, got 0x%x", reason)
	}
	testMQTTFlush(t, c, nil, r)
}

// The Receive Maximum quota is shared across QoS 1 and QoS 2: a QoS 1 PUBLISH
// while a QoS 2 message holds the only slot is a flow-control violation. Spec5
// [4.9].
func TestMQTTv5ServerReceiveMaximumQoS1Blocked(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.ReceiveMaximum = 1
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "q1blk", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	testMQTTPublishV5(t, c, 2, 1, "foo", []byte("m"))
	if reason, _ := testMQTTReadPubRecV5(t, r, 1); reason != mqttReasonSuccess {
		t.Fatalf("pi=1: expected success PUBREC, got 0x%x", reason)
	}
	// A QoS 1 PUBLISH now exceeds the shared quota.
	testMQTTPublishV5(t, c, 1, 2, "foo", []byte("m"))
	if reason, _ := testMQTTReadDisconnectV5(t, r); reason != mqttReasonReceiveMaxExceeded {
		t.Fatalf("Expected DISCONNECT 0x%x, got 0x%x", mqttReasonReceiveMaxExceeded, reason)
	}
	testMQTTExpectDisconnect(t, c)
}

// QoS 1 publications count against the server's inbound Receive Maximum while they are
// UNANSWERED. Before the inbound acknowledgement pipeline a QoS 1 PUBLISH was answered before
// the next packet was read, so its slot was never observable and overrun went unpoliced (this
// test asserted that). Now the server sees the identifiers it has not yet answered; it releases
// one before writing its PUBACK, so a compliant client's own outstanding set always contains
// the server's. A client that has more QoS 1 PUBLISHes unacknowledged than the advertised
// Receive Maximum violates [MQTT-3.3.4-7] and is disconnected with 0x93; one that waits for
// each PUBACK is never refused. Spec5 [4.9]. docs/ARCHITECTURE.md, "The inbound acknowledgement
// pipeline"; docs/CONFORMANCE.md records the change.
//
// NOT parallel: the overrun arm holds the first store's answer through a process-global seam,
// so the second PUBLISH is checked while the first is certainly unanswered.
func TestMQTTv5ServerReceiveMaximumQoS1Counted(t *testing.T) {
	o := testMQTTDefaultOptionsV5()
	o.MQTT.ReceiveMaximum = 1
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// The control: one at a time, at the limit, is never refused.
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "q1paced", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)
	for pi := uint16(1); pi <= 5; pi++ {
		testMQTTPublishV5(t, c, 1, pi, "foo", []byte("m"))
		if reason, _ := testMQTTReadPubAckV5(t, r, pi); reason != mqttReasonSuccess {
			t.Fatalf("pi=%d: expected success PUBACK, got 0x%x", pi, reason)
		}
	}
	testMQTTFlush(t, c, nil, r)

	// The overrun: a second identifier while the first is still unanswered.
	release := make(chan struct{})
	var once sync.Once
	hook := func(subject string, resp *JSPubAckResponse, err error) (*JSPubAckResponse, error) {
		if subject == mqttStreamSubjectPrefix+"bar" {
			once.Do(func() { <-release })
		}
		return resp, err
	}
	mqttTestStoreMsgResultHookV.Store(&hook)
	defer mqttTestStoreMsgResultHookV.Store(nil)
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "q1overrun", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTReadConnAckV5(t, r2)
	// Which came first for the second PUBLISH: its admission as a job, or the connection's
	// abort (the readLoop's exit fires it before joining the held store). Both are positive.
	outcome := inboundRefusedOrAdmitted(t, clientByID(t, s, "q1overrun"), 2)
	// One write, so the second PUBLISH is already buffered behind the first and the first is
	// pipelined: its store's answer is held, so it is unanswered when the second is checked.
	both := append(inboundAckBenchPublish(1, "bar", 1, []byte("m")), inboundAckBenchPublish(1, "bar", 2, []byte("m"))...)
	if _, err := testMQTTWrite(c2, both); err != nil {
		t.Fatalf("write: %v", err)
	}
	// The first store's answer is held, so the first identifier is unanswered when the second
	// is checked.
	if !outcome() {
		t.Fatal("a second QoS 1 identifier was admitted while the first was unanswered at Receive Maximum 1")
	}
	close(release)
	// The accepted first publication is completed and answered before the DISCONNECT.
	if reason, _ := testMQTTReadPubAckV5(t, r2, 1); reason != mqttReasonSuccess {
		t.Fatalf("pi=1: expected success PUBACK before the DISCONNECT, got 0x%x", reason)
	}
	if reason, _ := testMQTTReadDisconnectV5(t, r2); reason != mqttReasonReceiveMaxExceeded {
		t.Fatalf("Expected DISCONNECT 0x%x, got 0x%x", mqttReasonReceiveMaxExceeded, reason)
	}
	testMQTTExpectDisconnect(t, c2)
}

// A PUBREL for a packet identifier the server is not holding returns PUBCOMP 0x92
// and must not free a slot that is genuinely in use. Spec5 [MQTT-4.3.3-1], [4.9].
func TestMQTTv5ServerReceiveMaximumUnknownPubRelKeepsSlots(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.ReceiveMaximum = 1
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "unk", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	testMQTTPublishV5(t, c, 2, 1, "foo", []byte("m"))
	if reason, _ := testMQTTReadPubRecV5(t, r, 1); reason != mqttReasonSuccess {
		t.Fatalf("pi=1: expected success PUBREC, got 0x%x", reason)
	}
	// PUBREL for an unheld PI: PUBCOMP 0x92, frees nothing.
	if _, err := testMQTTWrite(c, []byte{mqttPacketPubRel | 0x2, 2, 0, 99}); err != nil {
		t.Fatalf("Error writing PUBREL: %v", err)
	}
	if reason, _ := testMQTTReadPubCompV5(t, r, 99); reason != mqttReasonPacketIDNotFound {
		t.Fatalf("pi=99: expected PUBCOMP 0x%x, got 0x%x", mqttReasonPacketIDNotFound, reason)
	}
	// pi=1's slot is still occupied, so a new QoS 2 PUBLISH exceeds the quota.
	testMQTTPublishV5(t, c, 2, 2, "foo", []byte("m"))
	if reason, _ := testMQTTReadDisconnectV5(t, r); reason != mqttReasonReceiveMaxExceeded {
		t.Fatalf("Expected DISCONNECT 0x%x, got 0x%x", mqttReasonReceiveMaxExceeded, reason)
	}
	testMQTTExpectDisconnect(t, c)
}

// A PUBLISH rejected before it is stored (here Quota Exceeded 0x97 from the
// account max payload) does not consume a Receive Maximum slot. Spec5 [4.9].
func TestMQTTv5ServerReceiveMaximumRejectedPubNoSlot(t *testing.T) {
	t.Parallel()
	big := bytes.Repeat([]byte("x"), 2000)
	subj, err := mqttTopicToNATSPubSubject([]byte("foo"))
	if err != nil {
		t.Fatalf("subject conversion: %v", err)
	}
	pp := &mqttPublish{topic: []byte("foo"), subject: subj, msg: big, sz: len(big)}
	minEnc := mqttComputeNatsMsgSize(pp, false, 0, _EMPTY_, false, _EMPTY_, _EMPTY_)

	o := testMQTTDefaultOptionsV5()
	o.MaxPayload = int32(minEnc - 1)
	o.MQTT.ReceiveMaximum = 1
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "noslot", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	// Oversized QoS 2 PUBLISH: rejected with 0x97, no slot taken.
	testMQTTPublishV5(t, c, 2, 1, "foo", big)
	if reason, _ := testMQTTReadPubRecV5(t, r, 1); reason != mqttReasonQuotaExceeded {
		t.Fatalf("pi=1: expected PUBREC 0x%x, got 0x%x", mqttReasonQuotaExceeded, reason)
	}
	// A normal-sized QoS 2 PUBLISH is accepted: the rejected one consumed no slot.
	testMQTTPublishV5(t, c, 2, 2, "foo", []byte("hi"))
	if reason, _ := testMQTTReadPubRecV5(t, r, 2); reason != mqttReasonSuccess {
		t.Fatalf("pi=2: expected success PUBREC, got 0x%x", reason)
	}
}

// The send quota is per network connection: a resumed session starts with a fresh
// quota even though QoS 2 messages from the previous connection are still awaiting
// PUBREL, which the old packet identifiers still complete. Spec5 [4.9].
func TestMQTTv5ServerReceiveMaximumFreshQuotaOnResume(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.ReceiveMaximum = 1
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// Persistent session; fill the single slot then drop the connection without
	// releasing pi=1.
	c1, r1 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "resume", cleanStart: false, props: mqttV5ConnPropsSessionExpiry(3600)}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, r1)
	testMQTTPublishV5(t, c1, 2, 1, "foo", []byte("m"))
	if reason, _ := testMQTTReadPubRecV5(t, r1, 1); reason != mqttReasonSuccess {
		t.Fatalf("pi=1: expected success PUBREC, got 0x%x", reason)
	}
	c1.Close()

	// Reconnect the same session: fresh quota, so a new QoS 2 PUBLISH is accepted
	// immediately even though pi=1 is still held server-side.
	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "resume", cleanStart: false, props: mqttV5ConnPropsSessionExpiry(3600)}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	sp, reason, _ := testMQTTReadConnAckV5(t, r2)
	if reason != mqttReasonSuccess || !sp {
		t.Fatalf("Expected resumed session (sp=true), got sp=%v reason=0x%x", sp, reason)
	}
	testMQTTPublishV5(t, c2, 2, 2, "foo", []byte("m"))
	if reason, _ := testMQTTReadPubRecV5(t, r2, 2); reason != mqttReasonSuccess {
		t.Fatalf("pi=2: expected success PUBREC on the fresh quota, got 0x%x", reason)
	}
	// The old pi=1 still completes, and so does pi=2.
	for _, pi := range []byte{1, 2} {
		if _, err := testMQTTWrite(c2, []byte{mqttPacketPubRel | 0x2, 2, 0, pi}); err != nil {
			t.Fatalf("Error writing PUBREL pi=%d: %v", pi, err)
		}
		if r, _ := testMQTTReadPubCompV5(t, r2, uint16(pi)); r != mqttReasonSuccess {
			t.Fatalf("pi=%d: expected success PUBCOMP, got 0x%x", pi, r)
		}
	}
}

// A 3.1.1 client never advertised a Receive Maximum, so its inbound QoS 2 flow is
// not subject to the v5 quota even when the option is set.
func TestMQTTv5ServerReceiveMaximum311Unaffected(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.ReceiveMaximum = 1
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: "v4rm", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)

	// Several QoS 2 PUBLISH held without PUBREL: all get a PUBREC, no disconnect.
	for pi := uint16(1); pi <= 3; pi++ {
		testMQTTSendPublishPacket(t, c, 2, false, false, "foo", pi, []byte("m"))
		b, _ := testMQTTReadPacket(t, r)
		if pt := b & mqttPacketMask; pt != mqttPacketPubRec {
			t.Fatalf("pi=%d: expected PUBREC, got %x", pi, pt)
		}
		rpi, err := r.readUint16("pubrec pi")
		if err != nil || rpi != pi {
			t.Fatalf("pi=%d: bad PUBREC pi=%v err=%v", pi, rpi, err)
		}
	}
	testMQTTFlush(t, c, nil, r)
}

// A v5 SUBACK/UNSUBACK whose reason-code payload alone exceeds the client's
// Maximum Packet Size is not sent; the subscription side effects still apply and
// the connection stays alive. Spec5 [MQTT-3.1.2-24].
func TestMQTTv5MaxPacketSizeSubAckSuppressed(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// A max of 32 fits the success CONNACK (~15 bytes) but not a SUBACK/UNSUBACK
	// carrying ~40 filter reason codes.
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "subsupp", cleanStart: true, props: mqttV5MaxPacketSizeProps(32)}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	filters := make([]mqttV5SubFilter, 0, 40)
	for i := 0; i < 40; i++ {
		filters = append(filters, mqttV5SubFilter{topic: fmt.Sprintf("f%d", i), opts: 0})
	}

	// SUBSCRIBE: the SUBACK (2 + 2 + 1 + 40 = 45 bytes) exceeds 32 and is
	// suppressed, but the subscriptions take effect.
	vh := newMQTTWriter(0)
	vh.WriteUint16(1)
	vh.WriteVarInt(0)
	for _, f := range filters {
		vh.WriteBytes([]byte(f.topic))
		vh.WriteByte(f.opts)
	}
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketSub | 0x2)
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("Error writing SUBSCRIBE: %v", err)
	}
	// No SUBACK arrives; the connection is still alive.
	testMQTTExpectNothing(t, r)
	testMQTTFlush(t, c, nil, r)

	// UNSUBSCRIBE: the UNSUBACK is likewise suppressed.
	vh = newMQTTWriter(0)
	vh.WriteUint16(2)
	vh.WriteVarInt(0)
	for _, f := range filters {
		vh.WriteBytes([]byte(f.topic))
	}
	w = newMQTTWriter(0)
	w.WriteByte(mqttPacketUnsub | 0x2)
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("Error writing UNSUBSCRIBE: %v", err)
	}
	testMQTTExpectNothing(t, r)
	testMQTTFlush(t, c, nil, r)
}

// A Reason String derived from client-controlled text must be dropped when it
// exceeds the maximum length an MQTT UTF-8 string can encode; otherwise the
// uint16 length prefix would wrap and corrupt the properties block. The
// resulting DISCONNECT must still be well-formed (short form).
func TestMQTTv5ReasonStringMaxLength(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rsmax", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	// A wildcard Response Topic is a protocol error whose text embeds the topic;
	// a max-length (65535-byte) topic pushes that text over the string limit.
	bigTopic := strings.Repeat("a", 0xFFFF-1) + "+"
	props := newMQTTWriter(0)
	props.WriteByte(mqttPropResponseTopic)
	props.WriteString(bigTopic)
	vh := newMQTTWriter(0)
	vh.WriteString("foo")
	vh.WriteVarInt(props.Len())
	vh.Write(props.Bytes())
	vh.Write([]byte("msg"))
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketPub)
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("Error writing PUBLISH: %v", err)
	}

	reason, dprops := testMQTTReadDisconnectV5(t, r)
	if reason != mqttReasonProtocolError {
		t.Fatalf("Expected reason 0x%x, got 0x%x", mqttReasonProtocolError, reason)
	}
	if dprops != nil && dprops.reasonString != _EMPTY_ {
		t.Fatalf("Over-long Reason String must be dropped, got %d bytes", len(dprops.reasonString))
	}
}

// A 3.1.1 client is unaffected by Reason Strings: a failed-filter SUBACK keeps
// the legacy form (packet identifier + one reason byte per filter, no properties
// block), even against a v5-enabled server.
func TestMQTTv5ReasonStringV4Unaffected(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: "v4", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)

	// This topic converts to an internal NATS subject, which is rejected (0x80).
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: "$MQTT/sub/foo", qos: 0}}, []byte{mqttSubAckFailure})

	// The whole packet is the legacy form: fixed header + remaining length 3
	// (2-byte pi + one reason byte, no properties). testMQTTSub already consumed
	// it above; here we re-run against a fresh sub to inspect the raw length.
	vh := newMQTTWriter(0)
	vh.WriteUint16(2)
	vh.WriteBytes([]byte("$MQTT/sub/bar"))
	vh.WriteByte(0)
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketSub | mqttSubscribeFlags)
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("Error writing SUBSCRIBE: %v", err)
	}
	b, pl := testMQTTReadPacket(t, r)
	if pt := b & mqttPacketMask; pt != mqttPacketSubAck {
		t.Fatalf("Expected SUBACK (%x), got %x", mqttPacketSubAck, pt)
	}
	if pl != 3 {
		t.Fatalf("Expected legacy SUBACK remaining length 3 (pi + 1 reason, no props), got %d", pl)
	}
}

// A CONNECT whose remaining length does not match the bytes its fields actually
// consume (e.g. a lying properties length) must be rejected as malformed, not
// silently desync the packet stream.
func TestMQTTv5ConnectLengthMismatch(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	vh := newMQTTWriter(0)
	vh.WriteString(string(mqttProtoName))
	vh.WriteByte(mqttProtoLevel5)
	vh.WriteByte(mqttConnFlagCleanSession)
	vh.WriteUint16(0) // keep alive
	vh.WriteVarInt(0) // empty properties
	vh.WriteString("mismatch")
	vh.WriteByte(0) // trailing byte no CONNECT field accounts for
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketConnect)
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())

	addr := net.JoinHostPort(o.MQTT.Host, fmt.Sprintf("%d", o.MQTT.Port))
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("Error dialing: %v", err)
	}
	defer c.Close()
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("Error writing connect: %v", err)
	}

	_, reason, _ := testMQTTReadConnAckV5(t, &mqttReader{reader: c})
	if reason != mqttReasonMalformedPacket {
		t.Fatalf("Expected reason 0x%x (malformed packet), got 0x%x", mqttReasonMalformedPacket, reason)
	}
}

// ---- PUBLISH property forwarding ----

// testMQTTv5PubPropsBlock builds a raw MQTT 5.0 PUBLISH properties block
// (var-int length prefix + body) exercising the forwardable property types.
func testMQTTv5PubPropsBlock() []byte {
	body := newMQTTWriter(0)
	body.WriteByte(mqttPropPayloadFormat)
	body.WriteByte(1)
	body.WriteByte(mqttPropContentType)
	body.WriteString("application/json")
	body.WriteByte(mqttPropResponseTopic)
	body.WriteString("resp/topic")
	body.WriteByte(mqttPropCorrelationData)
	body.WriteBytes([]byte("corr-1"))
	body.WriteByte(mqttPropUserProperty)
	body.WriteString("k1")
	body.WriteString("v1")
	body.WriteByte(mqttPropUserProperty)
	body.WriteString("k2")
	body.WriteString("v2")
	w := newMQTTWriter(0)
	w.WriteVarInt(body.Len())
	w.Write(body.Bytes())
	return w.Bytes()
}

// testMQTTCheckFwdProps asserts that p matches testMQTTv5PubPropsBlock.
func testMQTTCheckFwdProps(t testing.TB, p *mqttProperties) {
	t.Helper()
	if p == nil {
		t.Fatal("Expected forwarded properties, got none")
	}
	if p.contentType != "application/json" {
		t.Fatalf("content type: got %q", p.contentType)
	}
	if p.responseTopic != "resp/topic" {
		t.Fatalf("response topic: got %q", p.responseTopic)
	}
	if string(p.correlationData) != "corr-1" {
		t.Fatalf("correlation data: got %q", p.correlationData)
	}
	if !p.present[mqttPropPayloadFormat] || p.payloadFormat != 1 {
		t.Fatalf("payload format indicator: present=%v val=%v", p.present[mqttPropPayloadFormat], p.payloadFormat)
	}
	if len(p.user) != 2 || p.user[0].key != "k1" || p.user[0].value != "v1" ||
		p.user[1].key != "k2" || p.user[1].value != "v2" {
		t.Fatalf("user properties: got %+v", p.user)
	}
}

// testMQTTPubV5Props publishes a v5 PUBLISH with the given raw properties block
// (nil => empty), completing the QoS1/QoS2 sender handshake.
func testMQTTPubV5Props(t testing.TB, c net.Conn, r *mqttReader, qos byte, retain bool, pi uint16, topic string, payload, props []byte) {
	t.Helper()
	flags := qos << 1
	if retain {
		flags |= mqttPubFlagRetain
	}
	vh := newMQTTWriter(0)
	vh.WriteBytes([]byte(topic))
	if qos > 0 {
		vh.WriteUint16(pi)
	}
	if len(props) > 0 {
		vh.Write(props)
	} else {
		vh.WriteVarInt(0)
	}
	vh.Write(payload)
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketPub | flags)
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("Error writing PUBLISH: %v", err)
	}
	switch qos {
	case 1:
		testMQTTReadPubAck(t, r, pi)
	case 2:
		testMQTTReadPIPacket(mqttPacketPubRec, t, r, pi)
		pubrel := [4]byte{mqttPacketPubRel | 0x2, 0x2, byte(pi >> 8), byte(pi)}
		if _, err := testMQTTWrite(c, pubrel[:]); err != nil {
			t.Fatalf("Error writing PUBREL: %v", err)
		}
		testMQTTReadPIPacket(mqttPacketPubComp, t, r, pi)
	}
}

// testMQTTReadPubV5Props reads a delivered v5 PUBLISH, validates topic/payload,
// acks a QoS1 delivery, and returns the parsed properties (nil if empty).
func testMQTTReadPubV5Props(t testing.TB, c net.Conn, r *mqttReader, expTopic string, expPayload []byte) *mqttProperties {
	t.Helper()
	b, pl := testMQTTReadPacket(t, r)
	if pt := b & mqttPacketMask; pt != mqttPacketPub {
		t.Fatalf("Expected PUBLISH (%x), got %x", mqttPacketPub, pt)
	}
	start := r.pos
	qos := mqttGetQoS(b & mqttPacketFlagMask)
	topic, err := r.readBytes("topic", false)
	if err != nil {
		t.Fatalf("Error reading topic: %v", err)
	}
	if string(topic) != expTopic {
		t.Fatalf("Expected topic %q, got %q", expTopic, topic)
	}
	var pi uint16
	if qos > 0 {
		if pi, err = r.readUint16("pi"); err != nil {
			t.Fatalf("Error reading pi: %v", err)
		}
	}
	props, err := r.readProperties(mqttPropsContextPubOut)
	if err != nil {
		t.Fatalf("Error reading PUBLISH properties: %v", err)
	}
	payloadLen := pl - (r.pos - start)
	if payloadLen < 0 || r.pos+payloadLen > len(r.buf) {
		t.Fatalf("Invalid payload length %d", payloadLen)
	}
	got := r.buf[r.pos : r.pos+payloadLen]
	r.pos += payloadLen
	if string(got) != string(expPayload) {
		t.Fatalf("Expected payload %q, got %q", expPayload, got)
	}
	if qos == 1 {
		pa := [4]byte{mqttPacketPubAck, 0x2, byte(pi >> 8), byte(pi)}
		if _, err := testMQTTWrite(c, pa[:]); err != nil {
			t.Fatalf("Error writing PUBACK: %v", err)
		}
	}
	return props
}

// v5 PUBLISH properties are forwarded unaltered to a v5 subscriber, across the
// QoS0/1/2 publish paths (including QoS2 store + PUBREL replay).
func TestMQTTv5PublishPropertyForwarding(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	for _, pubQoS := range []byte{0, 1, 2} {
		t.Run(fmt.Sprintf("pubqos%d", pubQoS), func(t *testing.T) {
			topic := fmt.Sprintf("fwd/q%d", pubQoS)
			cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: fmt.Sprintf("fwdsub%d", pubQoS), cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
			defer cs.Close()
			testMQTTReadConnAckV5(t, rs)
			testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: topic, opts: 1}})

			cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: fmt.Sprintf("fwdpub%d", pubQoS), cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
			defer cp.Close()
			testMQTTReadConnAckV5(t, rp)
			testMQTTPubV5Props(t, cp, rp, pubQoS, false, 10, topic, []byte("payload"), testMQTTv5PubPropsBlock())

			props := testMQTTReadPubV5Props(t, cs, rs, topic, []byte("payload"))
			testMQTTCheckFwdProps(t, props)
		})
	}
}

// A Will must not inherit the properties of the client's last PUBLISH (they
// share c.mqtt.pp). The Will's own properties are not forwarded yet, so the
// delivered Will must carry an empty properties block.
func TestMQTTv5WillDoesNotLeakPublishProps(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "wlsub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "wl/t", opts: 0}})

	// Client with a Will publishes a property-bearing message, then dies
	// ungracefully so the Will fires.
	will := &mqttWill{topic: []byte("wl/t"), message: []byte("bye"), qos: 0}
	cw, rw := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "wlpub", cleanStart: true, will: will}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, rw)
	testMQTTPubV5Props(t, cw, rw, 0, false, 0, "other", []byte("x"), testMQTTv5PubPropsBlock())
	cw.Close()

	if props := testMQTTReadPubV5Props(t, cs, rs, "wl/t", []byte("bye")); props != nil {
		t.Fatalf("Will leaked publisher properties: %+v", props)
	}
}

// Retained v5 properties are persisted and replayed to a late v5 subscriber.
func TestMQTTv5RetainedPropertyForwarding(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "retpub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, cp, rp, 1, true, 20, "ret/topic", []byte("retained"), testMQTTv5PubPropsBlock())

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "retsub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "ret/topic", opts: 1}})

	props := testMQTTReadPubV5Props(t, cs, rs, "ret/topic", []byte("retained"))
	testMQTTCheckFwdProps(t, props)
}

// A v5 publisher's properties must be stripped when delivering to a 3.1.1
// subscriber, and a 3.1.1 publisher must yield an empty properties block to a
// v5 subscriber.
func TestMQTTv5PropertyForwardingInterop(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	t.Run("v5 pub props to 3.1.1 sub are stripped", func(t *testing.T) {
		c311, r311 := testMQTTConnect(t, &mqttConnInfo{clientID: "sub311", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
		defer c311.Close()
		testMQTTCheckConnAck(t, r311, mqttConnAckRCConnectionAccepted, false)
		testMQTTSub(t, 1, c311, r311, []*mqttFilter{{filter: "interop/a", qos: 0}}, []byte{0})

		cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "pub5", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer cp.Close()
		testMQTTReadConnAckV5(t, rp)
		testMQTTPubV5Props(t, cp, rp, 0, false, 0, "interop/a", []byte("hello"), testMQTTv5PubPropsBlock())

		// A 3.1.1 reader parses the packet with no properties section; if props
		// leaked through, the payload would not match.
		testMQTTCheckPubMsg(t, c311, r311, "interop/a", 0, []byte("hello"))
	})

	t.Run("3.1.1 pub to v5 sub yields empty props", func(t *testing.T) {
		cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sub5", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer cs.Close()
		testMQTTReadConnAckV5(t, rs)
		testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "interop/b", opts: 1}})

		cp, rp := testMQTTConnect(t, &mqttConnInfo{clientID: "pub311", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
		defer cp.Close()
		testMQTTCheckConnAck(t, rp, mqttConnAckRCConnectionAccepted, false)
		testMQTTPublish(t, cp, rp, 0, false, false, "interop/b", 0, []byte("plain"))

		if props := testMQTTReadPubV5Props(t, cs, rs, "interop/b", []byte("plain")); props != nil {
			t.Fatalf("Expected no forwarded properties from a 3.1.1 publisher, got %+v", props)
		}
	})
}

// Retained-message encode/decode round-trips the properties block and stays
// backward compatible with stored messages that have none.
func TestMQTTv5RetainedMessagePropsEncodeDecode(t *testing.T) {
	t.Parallel()
	subj := mqttRetainedMsgsStreamSubject + "a.b"
	props := testMQTTv5PubPropsBlock()

	rm := &mqttRetainedMsg{Topic: "a/b", Flags: mqttPubQos1 | mqttPubFlagRetain, Origin: "orig", Source: "src", Props: props, Msg: []byte("hello")}
	natsMsg, hlen := mqttEncodeRetainedMessage(rm)
	dec, err := mqttDecodeRetainedMessage(subj, natsMsg[:hlen], natsMsg[hlen:])
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if string(dec.Props) != string(props) {
		t.Fatalf("props round-trip mismatch: got %x want %x", dec.Props, props)
	}

	// No properties: must decode with empty Props (also the shape of older
	// stored messages).
	rm2 := &mqttRetainedMsg{Topic: "a/b", Flags: mqttPubQos1 | mqttPubFlagRetain, Msg: []byte("x")}
	natsMsg2, hlen2 := mqttEncodeRetainedMessage(rm2)
	dec2, err := mqttDecodeRetainedMessage(subj, natsMsg2[:hlen2], natsMsg2[hlen2:])
	if err != nil {
		t.Fatalf("decode (no props): %v", err)
	}
	if len(dec2.Props) != 0 {
		t.Fatalf("expected no props, got %x", dec2.Props)
	}
}

// mqttMakePropsBlock wraps a raw properties body with its var-int length prefix.
func mqttMakePropsBlock(body []byte) []byte {
	w := newMQTTWriter(0)
	w.WriteVarInt(len(body))
	w.Write(body)
	return w.Bytes()
}

// Only well-formed, forwardable property blocks survive validation; malformed
// blocks and blocks carrying Topic Alias or a Subscription Identifier are
// dropped so the server never emits a malformed/forbidden outbound PUBLISH.
func TestMQTTv5ValidateForwardProps(t *testing.T) {
	t.Parallel()
	valid := testMQTTv5PubPropsBlock()
	topicAlias := mqttMakePropsBlock([]byte{mqttPropTopicAlias, 0x00, 0x01})
	subID := mqttMakePropsBlock([]byte{mqttPropSubscriptionID, 0x01})
	lyingLen := []byte{0x0a, 0x01}                      // says 10 bytes follow, only 1
	trailing := append(testMQTTv5PubPropsBlock(), 0xff) // valid block + junk

	for _, test := range []struct {
		name string
		in   []byte
		keep bool
	}{
		{"valid", valid, true},
		{"empty", nil, false},
		{"topic alias", topicAlias, false},
		{"subscription id", subID, false},
		{"lying length", lyingLen, false},
		{"trailing bytes", trailing, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			out := mqttValidateForwardProps(test.in)
			if test.keep && string(out) != string(test.in) {
				t.Fatalf("expected block kept unchanged, got %x", out)
			}
			if !test.keep && out != nil {
				t.Fatalf("expected block dropped (nil), got %x", out)
			}
		})
	}
}

// A client-to-server PUBLISH carrying a Subscription Identifier is a protocol
// error (spec5 [MQTT-3.3.4-6]); the server must reject it, not relay it.
func TestMQTTv5PublishSubscriptionIdRejected(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "subidpub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	// v5 PUBLISH (QoS1) whose properties include a Subscription Identifier.
	props := mqttMakePropsBlock([]byte{mqttPropSubscriptionID, 0x01})
	vh := newMQTTWriter(0)
	vh.WriteBytes([]byte("foo"))
	vh.WriteUint16(1)
	vh.Write(props)
	vh.Write([]byte("x"))
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketPub | (1 << 1))
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("Error writing PUBLISH: %v", err)
	}

	// Server rejects: no PUBACK, connection is closed.
	if buf, err := testMQTTRead(c); err == nil {
		if pt := buf[0] & mqttPacketMask; pt == mqttPacketPubAck {
			t.Fatal("server acked a PUBLISH carrying a Subscription Identifier")
		}
	}
}

// A non-MQTT (NATS) publisher can set Nmqtt-Pub/Nmqtt-Props on a message an MQTT
// client is subscribed to. A crafted (malformed) Nmqtt-Props must be dropped so
// the v5 subscriber still receives a well-formed PUBLISH with no properties.
func TestMQTTv5ForwardPropsFromNATSPublisherValidated(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "injsub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "inj/x", opts: 0}})

	nc := natsConnect(t, s.ClientURL())
	defer nc.Close()
	hdr := nats.Header{}
	hdr.Set(mqttNatsHeader, "0") // makes the delivery path parse MQTT metadata
	hdr.Set(mqttNatsHeaderProps, base64.StdEncoding.EncodeToString([]byte{0x0a, 0x01}))
	if err := nc.PublishMsg(&nats.Msg{Subject: "inj.x", Header: hdr, Data: []byte("hello")}); err != nil {
		t.Fatalf("nats publish: %v", err)
	}
	nc.Flush()

	if props := testMQTTReadPubV5Props(t, cs, rs, "inj/x", []byte("hello")); props != nil {
		t.Fatalf("Expected injected malformed props to be dropped, got %+v", props)
	}
}

// A Will PUBLISH must carry the Will's own properties (Payload Format, Content
// Type, Response Topic, Correlation Data, User Properties), not none and not
// the client's last PUBLISH's. Spec5 [3.1.3.2].
func TestMQTTv5WillForwardsOwnProps(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "wpsub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "wp/t", opts: 0}})

	will := &mqttWill{topic: []byte("wp/t"), message: []byte("bye"), qos: 0}
	// willProps is the raw properties body: strip the length varint (one byte,
	// the block is short) from the shared test block.
	willProps := testMQTTv5PubPropsBlock()[1:]
	cw, rw := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "wppub", cleanStart: true, will: will, willProps: willProps}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, rw)
	// Die ungracefully so the Will fires.
	cw.Close()

	props := testMQTTReadPubV5Props(t, cs, rs, "wp/t", []byte("bye"))
	testMQTTCheckFwdProps(t, props)
}

// ---- Receive Maximum ----

// mqttV5ConnPropsReceiveMax returns a CONNECT properties body carrying a
// Receive Maximum property (0x21).
func mqttV5ConnPropsReceiveMax(n uint16) []byte {
	b := newMQTTWriter(0)
	b.WriteByte(mqttPropReceiveMaximum)
	b.WriteUint16(n)
	return b.Bytes()
}

func testMQTTSessionReceiveMax(t testing.TB, s *Server, clientID string) uint16 {
	t.Helper()
	c := testMQTTGetClient(t, s, clientID)
	sess := c.mqtt.sess
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return sess.rmax
}

// The client's Receive Maximum is recorded on the session (0 for 3.1.1), and
// bounds the number of unacknowledged QoS1 PUBLISH the server has in flight:
// a second message is held until the first is acked and then redelivered.
func TestMQTTv5ReceiveMaximum(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.AckWait = time.Second // keep redelivery of the held message fast
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// 3.1.1 client imposes no limit.
	c311, r311 := testMQTTConnect(t, &mqttConnInfo{clientID: "rm311", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer c311.Close()
	testMQTTCheckConnAck(t, r311, mqttConnAckRCConnectionAccepted, false)
	if got := testMQTTSessionReceiveMax(t, s, "rm311"); got != 0 {
		t.Fatalf("expected rmax=0 for a 3.1.1 client, got %d", got)
	}

	// v5 subscriber with Receive Maximum = 1.
	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rmsub", cleanStart: true, props: mqttV5ConnPropsReceiveMax(1)}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	if got := testMQTTSessionReceiveMax(t, s, "rmsub"); got != 1 {
		t.Fatalf("expected rmax=1, got %d", got)
	}
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "rm/t", opts: 1}})

	// Publisher sends two QoS1 messages back to back.
	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rmpub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, cp, rp, 1, false, 1, "rm/t", []byte("m1"), nil)
	testMQTTPubV5Props(t, cp, rp, 1, false, 2, "rm/t", []byte("m2"), nil)

	// Only the first is delivered; the second is held while one is unacked.
	// testMQTTReadPublishV5 does not ack.
	_, pi := testMQTTReadPublishV5(t, rs, "rm/t", []byte("m1"))
	testMQTTExpectNothing(t, rs)

	// Ack the first; the held message is redelivered once a slot frees.
	pa := [4]byte{mqttPacketPubAck, 0x2, byte(pi >> 8), byte(pi)}
	if _, err := testMQTTWrite(cs, pa[:]); err != nil {
		t.Fatalf("Error writing PUBACK: %v", err)
	}
	testMQTTReadPublishV5(t, rs, "rm/t", []byte("m2"))
}

// mqttV5PropsSessionExpiryReceiveMax builds a CONNECT properties body with a
// Session Expiry Interval and, when rmax > 0, a Receive Maximum.
func mqttV5PropsSessionExpiryReceiveMax(secs uint32, rmax uint16) []byte {
	w := newMQTTWriter(0)
	w.WriteByte(mqttPropSessionExpiry)
	w.WriteUint32(secs)
	if rmax > 0 {
		w.WriteByte(mqttPropReceiveMaximum)
		w.WriteUint16(rmax)
	}
	return w.Bytes()
}

// On resume the server re-sends unacknowledged QoS 1/2 messages, but must not
// exceed the resumed connection's Receive Maximum. Spec5 [MQTT-3.3.4-9].
func TestMQTTv5ReceiveMaximumResumeCap(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.AckWait = 3 * testMQTTTimeout // keep un-NAK'd messages from redelivering during the test
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// First connection: no Receive Maximum, so several QoS1 messages are delivered
	// unacked and accumulate as pending.
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rmr", cleanStart: false,
		props: mqttV5PropsSessionExpiryReceiveMax(300, 0)}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, r)
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "rmr/t", opts: 1}})

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rmrpub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	for i, m := range []string{"m1", "m2", "m3"} {
		testMQTTPubV5Props(t, cp, rp, 1, false, uint16(i+1), "rmr/t", []byte(m), nil)
		testMQTTReadPublishV5(t, r, "rmr/t", []byte(m))
	}
	c.Close()

	// Resume with Receive Maximum = 1: only one message may be re-sent now; the
	// rest wait for AckWait (set very long above).
	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rmr", cleanStart: false,
		props: mqttV5PropsSessionExpiryReceiveMax(300, 1)}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	if sp, _, _ := testMQTTReadConnAckV5(t, r2); !sp {
		t.Fatal("expected session present on resume")
	}
	testMQTTReadPublishV5(t, r2, "rmr/t", []byte("m1"))
	testMQTTExpectNothing(t, r2)
}

// A QoS1/2 message reaped by its Message Expiry TTL while the client was offline can
// neither be redelivered nor acked. That is a fact about what this BROKER can still do,
// and it is not evidence about what the CLIENT holds: the message was transmitted and
// unacknowledged, so the receiver may hold its packet identifier from an attempt whose
// PUBACK was lost. On resume such an entry is therefore RESERVED — identifier and Receive
// Maximum slot held — and not released.
//
// This test asserted the opposite until issue #102. It is the same population recovery already
// reserves through the marker phase (inflight_register.go, the routed-Complete reservation
// arm), and the two rules contradicting each other about one record is what the finding
// was.
// Spec5 [3.3.2.3.3], [MQTT-2.3.1-4].
//
// Synchronized on the SURVIVOR's prompt redelivery, not on the CONNACK: the CONNACK
// precedes resendPendingRedelivery entirely, and the reaped entry was tracked before the
// resume, so "connected and the entry is there" would hold before the pass ran at all.
// With AckWait long, only the pass's own NAK can produce that redelivery in time.
func TestMQTTv5MessageExpiryPendingReconciledOnResume(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.AckWait = 3 * testMQTTTimeout
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cprobe, rprobe := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "h5probe", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cprobe.Close()
	testMQTTReadConnAckV5(t, rprobe)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "h5", cleanStart: false,
		props: mqttV5PropsSessionExpiryReceiveMax(300, 0)}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, r)
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "h5/t", opts: 1}})

	// Two QoS1 messages delivered unacked, so both are pending.
	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "h5pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, cp, rp, 1, false, 1, "h5/t", []byte("m1"), nil)
	testMQTTPubV5Props(t, cp, rp, 1, false, 2, "h5/t", []byte("m2"), nil)
	testMQTTReadPublishV5(t, r, "h5/t", []byte("m1"))
	testMQTTReadPublishV5(t, r, "h5/t", []byte("m2"))
	c.Close()

	asm := testMQTTGetAccountSessionManager(t, s, "h5probe")
	hash := getHash("h5")
	asm.mu.RLock()
	sess := asm.sessByHash[hash]
	asm.mu.RUnlock()
	require_NotNil(t, sess)
	sess.mu.Lock()
	var loSeq, hiSeq uint64
	for _, ack := range sess.pendingPublish {
		if loSeq == 0 || ack.sseq < loSeq {
			loSeq = ack.sseq
		}
		if ack.sseq > hiSeq {
			hiSeq = ack.sseq
		}
	}
	pendBefore := len(sess.pendingPublish)
	sess.mu.Unlock()
	require_True(t, pendBefore == 2 && loSeq > 0 && hiSeq > loSeq)

	// Simulate the Message Expiry TTL reaping only the LATER message, leaving a
	// hole above the stream's first sequence (the earlier message survives).
	require_NoError(t, asm.jsa.deleteMsg(mqttStreamName, hiSeq, true))

	// Resume. The surviving message is NAK'd by the pass and redelivered promptly; its
	// arrival is the proof that the pass ran PAST the reap, which is what the assertions
	// below need and what a CONNACK cannot give them.
	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "h5", cleanStart: false,
		props: mqttV5PropsSessionExpiryReceiveMax(300, 0)}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTReadConnAckV5(t, r2)
	testMQTTReadPublishV5(t, r2, "h5/t", []byte("m1"))

	sess.mu.Lock()
	defer sess.mu.Unlock()
	pi, reserved := findPendingBySeq(sess, hiSeq)
	if !reserved {
		t.Fatalf("the reaped entry (seq %d) was RELEASED: its source is gone, but it was transmitted and unacknowledged, so the client may still hold its packet identifier and its Receive Maximum slot", hiSeq)
	}
	if _, ok := sess.cpending[sess.pendingPublish[pi].jsDur][hiSeq]; !ok {
		t.Fatalf("the reserved entry's source mapping must be KEPT, so a callback still holding that payload reuses identifier %d rather than being given a second one", pi)
	}
	if _, ok := findPendingBySeq(sess, loSeq); !ok {
		t.Fatalf("surviving entry (seq %d) was wrongly dropped", loSeq)
	}
}

// The finding's actual harm, and the only test that measures it: a reserved entry must
// still SPEND the Receive Maximum slot it holds. Releasing the identifier freed capacity
// the client was still using, and durable per-identifier occupancy does not protect that —
// a later allocation of a DIFFERENT identifier transmits.
//
// The fixture needs two pending entries and a resumed maximum of one, so it delivers both
// under a maximum of TWO and resumes at ONE (a lowered maximum on a resumed session is a
// supported shape; see trackPublish). One source is reaped. The pass's budget is then
// replayAllowanceLocked: the negotiated maximum (1) minus the slots held by entries it is
// NOT NAKing — the reserved one — which is zero, so the survivor is NOT redelivered
// promptly and the client, which holds two identifiers, is sent nothing.
//
// Mutation M3 (capture the budget at the top of the pass instead of at the point it is
// used) counts the reserved entry in neither term, budgets one NAK, and the survivor
// arrives — a second PUBLISH to a client whose negotiated maximum is one.
func TestMQTTv5ReapedSourceStillSpendsReceiveMaximum(t *testing.T) {
	// NOT parallel: installs a process-global restore hook.
	o := testMQTTDefaultOptionsV5()
	o.MQTT.AckWait = 3 * testMQTTTimeout // only the resume NAK path can deliver in time
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cprobe, rprobe := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rmxprobe", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cprobe.Close()
	testMQTTReadConnAckV5(t, rprobe)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rmx", cleanStart: false,
		props: mqttV5PropsSessionExpiryReceiveMax(300, 2)}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, r)
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "rmx/t", opts: 1}})

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rmxpub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, cp, rp, 1, false, 1, "rmx/t", []byte("m1"), nil)
	testMQTTPubV5Props(t, cp, rp, 1, false, 2, "rmx/t", []byte("m2"), nil)
	testMQTTReadPublishV5(t, r, "rmx/t", []byte("m1"))
	testMQTTReadPublishV5(t, r, "rmx/t", []byte("m2"))
	c.Close()

	asm := testMQTTGetAccountSessionManager(t, s, "rmxprobe")
	asm.mu.RLock()
	sess := asm.sessByHash[getHash("rmx")]
	asm.mu.RUnlock()
	require_NotNil(t, sess)
	sess.mu.Lock()
	var loSeq, hiSeq uint64
	for _, ack := range sess.pendingPublish {
		if loSeq == 0 || ack.sseq < loSeq {
			loSeq = ack.sseq
		}
		if ack.sseq > hiSeq {
			hiSeq = ack.sseq
		}
	}
	pendBefore := len(sess.pendingPublish)
	sess.mu.Unlock()
	// FIXTURE guard: two pending entries are only reachable at a maximum of two, and the
	// arithmetic below needs exactly one reaped and one survivor.
	require_True(t, pendBefore == 2 && loSeq > 0 && hiSeq > loSeq)

	// The LATER message's source is reaped, leaving the earlier one deliverable.
	require_NoError(t, asm.jsa.deleteMsg(mqttStreamName, hiSeq, true))

	// The pass has no arrival to signal completion here — its whole point is that it sends
	// NOTHING — so the end-of-pass boundary is what the absence is measured against.
	done := make(chan struct{}, 1)
	restore := setMQTTTestRestorePause(func(at string) {
		if at == "resume-naks-done" {
			select {
			case done <- struct{}{}:
			default:
			}
		}
	})
	defer restore()

	// Resume at a maximum of ONE, holding two identifiers.
	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rmx", cleanStart: false,
		props: mqttV5PropsSessionExpiryReceiveMax(300, 1)}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTReadConnAckV5(t, r2)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the resume redelivery pass never completed, so an absence proves nothing about it")
	}

	sess.mu.Lock()
	_, reserved := findPendingBySeq(sess, hiSeq)
	_, survives := findPendingBySeq(sess, loSeq)
	sess.mu.Unlock()
	if !reserved {
		t.Fatalf("the reaped entry (seq %d) was released, so the capacity oracle below measures nothing", hiSeq)
	}
	if !survives {
		t.Fatalf("the surviving entry (seq %d) was dropped", loSeq)
	}
	// The client holds two identifiers against a negotiated maximum of one. Nothing may go
	// out until it frees one, and AckWait is long enough that only the pass could have.
	testMQTTExpectNothing(t, r2)
}

// findPendingBySeq reports the packet id tracking the given stream sequence.
// Session lock held on entry.
func findPendingBySeq(sess *mqttSession, sseq uint64) (uint16, bool) {
	for pi, ack := range sess.pendingPublish {
		if ack.sseq == sseq {
			return pi, true
		}
	}
	return 0, false
}

func TestMQTTv5ReceiveMaximumQoS2(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// v5 subscriber, Receive Maximum = 1, QoS2 subscription.
	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rm2sub", cleanStart: true, props: mqttV5ConnPropsReceiveMax(1)}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "rm2/t", opts: 2}})

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rm2pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, cp, rp, 2, false, 1, "rm2/t", []byte("m1"), nil)
	testMQTTPubV5Props(t, cp, rp, 2, false, 2, "rm2/t", []byte("m2"), nil)

	// m1 delivered; m2 held at the cap.
	_, pi := testMQTTReadPublishV5(t, rs, "rm2/t", []byte("m1"))
	testMQTTExpectNothing(t, rs)

	// PUBREC moves m1 to the awaiting-PUBCOMP state, which still counts against
	// the Receive Maximum: the server sends PUBREL but must keep m2 held.
	testMQTTSendPIPacket(mqttPacketPubRec, t, cs, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, rs, pi)
	testMQTTExpectNothing(t, rs)

	// PUBCOMP frees the slot; m2 is now delivered.
	testMQTTSendPIPacket(mqttPacketPubComp, t, cs, pi)
	testMQTTReadPublishV5(t, rs, "rm2/t", []byte("m2"))
}

// A withheld QoS1 PUBLISH (outbound flow control at the Receive Maximum) is
// redelivered immediately when the client frees a slot, not only after
// AckWait expires. Mirrors paho test_flow_control1. Spec5 [4.9].
func TestMQTTv5ReceiveMaximumPromptRelease(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.AckWait = 3 * testMQTTTimeout // long enough that only the NAK path can deliver in time
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rmprsub", cleanStart: true, props: mqttV5ConnPropsReceiveMax(2)}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "rmpr/t", opts: 1}})

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rmprpub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, cp, rp, 1, false, 1, "rmpr/t", []byte("m1"), nil)
	testMQTTPubV5Props(t, cp, rp, 1, false, 2, "rmpr/t", []byte("m2"), nil)
	testMQTTPubV5Props(t, cp, rp, 1, false, 3, "rmpr/t", []byte("m3"), nil)

	// m1 and m2 fill the cap; m3 is withheld.
	_, pi1 := testMQTTReadPublishV5(t, rs, "rmpr/t", []byte("m1"))
	testMQTTReadPublishV5(t, rs, "rmpr/t", []byte("m2"))
	testMQTTExpectNothing(t, rs)

	// Ack the first: the withheld message must be redelivered right away, well
	// before AckWait, and as a first transmission (DUP unset).
	pa := [4]byte{mqttPacketPubAck, 0x2, byte(pi1 >> 8), byte(pi1)}
	if _, err := testMQTTWrite(cs, pa[:]); err != nil {
		t.Fatalf("Error writing PUBACK: %v", err)
	}
	flags, _, _ := testMQTTReadPubV5Raw(t, rs, "rmpr/t", []byte("m3"))
	if flags&mqttPubFlagDup != 0 {
		t.Fatal("expected withheld message's first transmission to not be DUP")
	}
}

// A withheld QoS2 PUBLISH is redelivered immediately on PUBCOMP (the PUBREC
// that precedes it is net-zero under a Receive Maximum: the message moves
// from pendingPublish to pendingPubRel, which still counts against the cap),
// not only after AckWait expires. Spec5 [4.9].
func TestMQTTv5ReceiveMaximumPromptReleaseQoS2(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.AckWait = 3 * testMQTTTimeout
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rmpr2sub", cleanStart: true, props: mqttV5ConnPropsReceiveMax(1)}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "rmpr2/t", opts: 2}})

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rmpr2pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, cp, rp, 2, false, 1, "rmpr2/t", []byte("m1"), nil)
	testMQTTPubV5Props(t, cp, rp, 2, false, 2, "rmpr2/t", []byte("m2"), nil)

	_, pi := testMQTTReadPublishV5(t, rs, "rmpr2/t", []byte("m1"))
	testMQTTExpectNothing(t, rs)

	// PUBREC moves m1 to awaiting-PUBCOMP, still counted against the Receive
	// Maximum: m2 stays withheld.
	testMQTTSendPIPacket(mqttPacketPubRec, t, cs, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, rs, pi)
	testMQTTExpectNothing(t, rs)

	// PUBCOMP frees the slot: m2 must be redelivered right away.
	testMQTTSendPIPacket(mqttPacketPubComp, t, cs, pi)
	testMQTTReadPublishV5(t, rs, "rmpr2/t", []byte("m2"))
}

// TestMQTTv5RetainedTransmittedSendSurvivesAResume, REWRITTEN for issue #107 7c with its guarantee kept:
// a transmitted, unanswered retained QoS 2 exchange keeps its identifier across a resume. Since 7c
// the exchange is a durable obligation of its own: the resume REPLAYS it, with DUP, from its own
// copy — the original bytes, even though the retained topic was rewritten meanwhile — and it keeps
// holding the session's only slot, so a fresh delivery waits until the client completes it.
func TestMQTTv5RetainedTransmittedSendSurvivesAResume(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "retpub-f101", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, cp, rp, 2, true, 1, "f101/ret", []byte("r"), nil)

	props := append(mqttV5ConnPropsReceiveMax(1), mqttV5ConnPropsSessionExpiry(30)...)
	ci := &mqttV5ConnInfo{clientID: "retsub-f101", cleanStart: true, props: props}
	cs, rs := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "f101/ret", opts: 2}})
	qos, topic, _ := testMQTTReadAnyPublishV5(t, rs)
	if qos != 2 || topic != "f101/ret" {
		t.Fatalf("expected the retained replay at QoS 2, got qos=%d topic=%q", qos, topic)
	}
	cs.Close()

	// The retained topic is REWRITTEN while the session is away: the replay must not follow it.
	testMQTTPubV5Props(t, cp, rp, 2, true, 2, "f101/ret", []byte("rewritten"), nil)

	ci.cleanStart = false
	cs2, rs2 := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	defer cs2.Close()
	present, rc, _ := testMQTTReadConnAckV5(t, rs2)
	if rc != mqttConnAckRCConnectionAccepted || !present {
		t.Fatalf("the resume must be accepted with the session present, rc=%x present=%v", rc, present)
	}
	flags, pi, _ := testMQTTReadPubV5Raw(t, rs2, "f101/ret", []byte("r"))
	if flags&mqttPubFlagDup == 0 || mqttGetQoS(flags) != 2 {
		t.Fatalf("the resumed replay carried flags %x, want QoS 2 with DUP", flags)
	}
	// It still holds the only slot: the live delivery of the rewrite waits behind it.
	testMQTTExpectNothing(t, rs2)
	testMQTTSendPIPacket(mqttPacketPubRec, t, cs2, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, rs2, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, cs2, pi)
	if qos, topic, payload := testMQTTReadAnyPublishV5(t, rs2); topic != "f101/ret" || string(payload) != "rewritten" || qos != 2 {
		t.Fatalf("after the replay completed, expected the live rewrite at QoS 2, got qos=%d topic=%q payload=%q", qos, topic, payload)
	}
}

// TestMQTTv5RetainedReservationsCanExhaustTheSessionCapacity: THE STARVATION CASE, CLOSED by issue #107
// 7c. Five retained QoS 2 exchanges are transmitted and never acknowledged, and the session's
// Receive Maximum is five. Before 7c every slot stayed held by an exchange nothing could replay, and
// ordinary delivery was withheld for the rest of the session's life. Now each exchange is a durable
// obligation with its own copy: the resume REPLAYS all five, with DUP, they still hold the slots —
// a fresh publication waits — and completing one frees its slot for the waiting delivery.
func TestMQTTv5RetainedReservationsCanExhaustTheSessionCapacity(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "starve-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	const n = 5
	for i := range n {
		testMQTTPubV5Props(t, cp, rp, 2, true, uint16(i+1), fmt.Sprintf("starve/%d", i), []byte("r"), nil)
	}

	props := append(mqttV5ConnPropsReceiveMax(n), mqttV5ConnPropsSessionExpiry(30)...)
	ci := &mqttV5ConnInfo{clientID: "starve-sub", cleanStart: true, props: props}
	cs, rs := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "starve/#", opts: 2}})

	// All five retained replays arrive at QoS 2, and NONE is acknowledged.
	atQoS2 := 0
	for range n {
		qos, _, _ := testMQTTReadAnyPublishV5(t, rs)
		if qos == 2 {
			atQoS2++
		}
	}
	if atQoS2 != n {
		t.Fatalf("the fixture needs all %d retained replays at QoS 2 to hold every slot, got %d", n, atQoS2)
	}
	cs.Close()

	ci.cleanStart = false
	cs2, rs2 := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	defer cs2.Close()
	if present, rc, _ := testMQTTReadConnAckV5(t, rs2); rc != mqttConnAckRCConnectionAccepted || !present {
		t.Fatalf("the resume must be accepted with the session present, rc=%x present=%v", rc, present)
	}
	// The resume REPLAYS every one of them, with DUP.
	var pis []uint16
	for range n {
		b, topic, _, pi, _ := testMQTTReadPubV5Packet(t, rs2)
		if !strings.HasPrefix(topic, "starve/") || b&mqttPubFlagDup == 0 || mqttGetQoS(b&mqttPacketFlagMask) != 2 {
			t.Fatalf("a resumed replay arrived as topic %q flags %x, want a starve/ topic at QoS 2 with DUP", topic, b)
		}
		pis = append(pis, pi)
	}
	// Every slot is still held, so a fresh publication waits...
	testMQTTPubV5Props(t, cp, rp, 2, false, 100, "starve/0", []byte("live"), nil)
	testMQTTExpectNothing(t, rs2)
	// ...until one exchange completes and frees its slot.
	testMQTTSendPIPacket(mqttPacketPubRec, t, cs2, pis[0])
	testMQTTReadPIPacket(mqttPacketPubRel, t, rs2, pis[0])
	testMQTTSendPIPacket(mqttPacketPubComp, t, cs2, pis[0])
	if qos, topic, payload := testMQTTReadAnyPublishV5(t, rs2); topic != "starve/0" || string(payload) != "live" || qos != 2 {
		t.Fatalf("after a slot was freed, expected the live delivery at QoS 2, got qos=%d topic=%q payload=%q", qos, topic, payload)
	}
}

// trackPublish must report started=true for a redelivery (a PI already tracked
// for the stream sequence), reusing the same PI. mqttDeliverMsgCbQoS12 relies on
// this to resend an already-started delivery on Message Expiry rather than
// dropping it. An end-to-end expiry test is not deterministic here: the
// JetStream per-message TTL equals the Message Expiry Interval, so the message
// is reaped from the stream at the same time it logically expires.
func TestMQTTSessionTrackPublishStarted(t *testing.T) {
	t.Parallel()
	sess := &mqttSession{maxp: 10}
	const dur = "S_C"
	// $JS.ACK.<stream>.<consumer>.<deliveries>.<streamseq>.<consumerseq>.<ts>.<pending>
	pi1, isNew1 := sess.trackPublish(dur, "$JS.ACK.S.C.1.100.1.0.0", mqttOfferOrigin{})
	if pi1 == 0 || !isNew1 || sess.pendingPublish[pi1].transmitted {
		t.Fatalf("first delivery: pi=%d isNew=%v transmitted=%v", pi1, isNew1, pi1 != 0 && sess.pendingPublish[pi1].transmitted)
	}
	// A newly allocated identifier is regPending until its in-flight register is
	// confirmed, and nothing may send under it meanwhile (R1,
	// inflight_register.go) — including a redelivery of the very same sequence.
	if !sess.pendingPublish[pi1].regPending {
		t.Fatalf("a newly allocated identifier must be regPending")
	}
	if pi, _ := sess.trackPublish(dur, "$JS.ACK.S.C.2.100.2.0.0", mqttOfferOrigin{}); pi != 0 {
		t.Fatalf("redelivery of an unconfirmed allocation: pi=%d (want 0)", pi)
	}
	// Confirm the register, as storeInflightRegister does, and record the transmission,
	// as endPublishSend does after a write: DUP is the entry's bit, not a delivery count.
	// Confirmation PROMOTES the allocation (mqttPromoteLanded), which is what makes it an entry a
	// redelivery may be tracked onto; planted directly, as this map-only session has no ledger.
	sess.pendingPublish[pi1] = mqttPromoteLanded(sess.pendingPublish[pi1],
		mqttLandedRegister{pi: pi1, jsDur: dur, sseq: 100, regSeq: 1, nonce: sess.pendingPublish[pi1].regNonce, qos: 1},
		0, true, mqttInflightSlotRef{}, false)

	// Redelivery of the same stream sequence (deliveries=2).
	pi2, isNew2 := sess.trackPublish(dur, "$JS.ACK.S.C.2.100.2.0.0", mqttOfferOrigin{})
	if pi2 != pi1 || isNew2 || !sess.pendingPublish[pi2].transmitted {
		t.Fatalf("redelivery: pi=%d (want %d) isNew=%v transmitted=%v", pi2, pi1, isNew2, sess.pendingPublish[pi2].transmitted)
	}
}

// A Receive Maximum of 0 is a protocol error (spec5 [3.1.2.11.3]); the CONNECT
// is rejected with a CONNACK carrying reason 0x82 (Protocol Error).
func TestMQTTv5ReceiveMaximumZeroRejected(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rmzero", cleanStart: true, props: mqttV5ConnPropsReceiveMax(0)}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	_, reason, _ := testMQTTReadConnAckV5(t, r)
	if reason != mqttReasonProtocolError {
		t.Fatalf("Expected reason 0x%x (protocol error), got 0x%x", mqttReasonProtocolError, reason)
	}
}

// testMQTTReadAnyPublishV5 reads one v5 PUBLISH without asserting its topic and
// returns (qos, topic, payload). Does not ack.
func testMQTTReadAnyPublishV5(t testing.TB, r *mqttReader) (byte, string, []byte) {
	t.Helper()
	b, pl := testMQTTReadPacket(t, r)
	if pt := b & mqttPacketMask; pt != mqttPacketPub {
		t.Fatalf("Expected PUBLISH (%x), got %x", mqttPacketPub, pt)
	}
	start := r.pos
	qos := mqttGetQoS(b & mqttPacketFlagMask)
	topic, err := r.readBytes("topic", false)
	if err != nil {
		t.Fatalf("Error reading topic: %v", err)
	}
	if qos > 0 {
		if _, err = r.readUint16("pi"); err != nil {
			t.Fatalf("Error reading pi: %v", err)
		}
	}
	if _, err = r.readProperties(mqttPropsContextPubOut); err != nil {
		t.Fatalf("Error reading PUBLISH properties: %v", err)
	}
	payloadLen := pl - (r.pos - start)
	got := r.buf[r.pos : r.pos+payloadLen]
	r.pos += payloadLen
	return qos, string(topic), append([]byte(nil), got...)
}

// Retained QoS>0 replay is bounded by the effective cap (MaxAckPending capped by
// Receive Maximum): with Receive Maximum=1, only one matching retained message
// is delivered as QoS1; the rest are downgraded to QoS0 (delivered, not counted
// against the in-flight limit).
func TestMQTTv5RetainedReceiveMaximum(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// Publish three retained QoS1 messages under a common prefix.
	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "retpub2", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	topics := []string{"ret/a", "ret/b", "ret/c"}
	for i, tp := range topics {
		testMQTTPubV5Props(t, cp, rp, 1, true, uint16(i+1), tp, []byte("v"), nil)
	}

	// Subscribe QoS1 with Receive Maximum = 1.
	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "retsub2", cleanStart: true, props: mqttV5ConnPropsReceiveMax(1)}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "ret/#", opts: 1}})

	seen := map[string]bool{}
	qos1 := 0
	for range topics {
		qos, tp, _ := testMQTTReadAnyPublishV5(t, rs)
		seen[tp] = true
		if qos > 0 {
			qos1++
		}
	}
	if len(seen) != len(topics) {
		t.Fatalf("Expected all %d retained topics delivered, got %v", len(topics), seen)
	}
	// At most the effective cap (1) may be in flight as QoS>0; the rest are QoS0.
	if qos1 > 1 {
		t.Fatalf("Expected at most 1 retained message as QoS>0 under Receive Maximum=1, got %d", qos1)
	}
}

// With Receive Maximum=1 the server must pace QoS1 delivery without reordering:
// each message arrives only after the previous one is acked, in publish order,
// and without waiting out AckWait (which is left at its 30s default here, so a
// drop-at-cap would make this test time out).
func TestMQTTv5ReceiveMaximumOrdering(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "ordsub", cleanStart: true, props: mqttV5ConnPropsReceiveMax(1)}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "ord/t", opts: 1}})
	testMQTTFlush(t, cs, nil, rs)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "ordpub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	for i := 1; i <= 3; i++ {
		testMQTTPublishV5(t, cp, 1, uint16(i), "ord/t", []byte{byte('0' + i)})
		testMQTTReadPubAck(t, rp, uint16(i))
	}

	for i := 1; i <= 3; i++ {
		_, pi := testMQTTReadPublishV5(t, rs, "ord/t", []byte{byte('0' + i)})
		pa := [4]byte{mqttPacketPubAck, 0x2, byte(pi >> 8), byte(pi)}
		if _, err := testMQTTWrite(cs, pa[:]); err != nil {
			t.Fatalf("Error writing PUBACK: %v", err)
		}
	}
}

// mqttV5ConnPropsMaxPacketSize returns a CONNECT properties body carrying a
// Maximum Packet Size property (0x27).
func mqttV5ConnPropsMaxPacketSize(n uint32) []byte {
	b := newMQTTWriter(0)
	b.WriteByte(mqttPropMaxPacketSize)
	b.WriteUint32(n)
	return b.Bytes()
}

// testMQTTConnMaxPacketSize returns the Maximum Packet Size recorded on the
// connection for clientID (0 when none was advertised).
func testMQTTConnMaxPacketSize(t testing.TB, s *Server, clientID string) uint32 {
	t.Helper()
	c := testMQTTGetClient(t, s, clientID)
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.mqtt.maxPacketSize
}

// testMQTTSessionNumPending returns the number of unacknowledged QoS1/2 PUBLISH
// currently in flight for clientID's session.
func testMQTTSessionNumPending(t testing.TB, s *Server, clientID string) int {
	t.Helper()
	c := testMQTTGetClient(t, s, clientID)
	sess := c.mqtt.sess
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return len(sess.pendingPublish)
}

// The client's Maximum Packet Size is recorded on the connection (0 for a 3.1.1
// client or when not sent). An outbound QoS1 PUBLISH that would exceed it is not
// sent; instead it is discarded and the delivery is completed so it does not
// occupy an in-flight slot forever (the pending set drains back to empty), while
// the connection keeps working for messages within the limit. Spec5 [3.1.2.11.4].
func TestMQTTv5MaximumPacketSize(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// 3.1.1 client imposes no limit.
	c311, r311 := testMQTTConnect(t, &mqttConnInfo{clientID: "mp311", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer c311.Close()
	testMQTTCheckConnAck(t, r311, mqttConnAckRCConnectionAccepted, false)
	if got := testMQTTConnMaxPacketSize(t, s, "mp311"); got != 0 {
		t.Fatalf("expected maxPacketSize=0 for a 3.1.1 client, got %d", got)
	}

	// v5 subscriber with a small Maximum Packet Size.
	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mpsub", cleanStart: true, props: mqttV5ConnPropsMaxPacketSize(50)}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	if got := testMQTTConnMaxPacketSize(t, s, "mpsub"); got != 50 {
		t.Fatalf("expected maxPacketSize=50, got %d", got)
	}
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "mp/t", opts: 1}})

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mppub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)

	// An oversized QoS1 PUBLISH is not delivered...
	large := []byte(strings.Repeat("x", 200))
	testMQTTPubV5Props(t, cp, rp, 1, false, 1, "mp/t", large, nil)
	testMQTTExpectNothing(t, rs)

	// ...and it is completed rather than left occupying an in-flight slot: the
	// subscriber's pending-publish set drains back to empty.
	checkFor(t, 2*time.Second, 15*time.Millisecond, func() error {
		if n := testMQTTSessionNumPending(t, s, "mpsub"); n != 0 {
			return fmt.Errorf("expected 0 pending publishes after discard, got %d", n)
		}
		return nil
	})

	// A PUBLISH within the limit is delivered and ackable.
	small := []byte("ok")
	testMQTTPubV5Props(t, cp, rp, 1, false, 2, "mp/t", small, nil)
	testMQTTReadPubV5Props(t, cs, rs, "mp/t", small) // reads and acks the QoS1 delivery
}

// A QoS0 PUBLISH exceeding the client's Maximum Packet Size is silently dropped
// (there is nothing to ack); one within the limit is delivered.
func TestMQTTv5MaximumPacketSizeQoS0(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mpq0sub", cleanStart: true, props: mqttV5ConnPropsMaxPacketSize(50)}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "mp/q0", opts: 0}})

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mpq0pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)

	testMQTTPubV5Props(t, cp, rp, 0, false, 0, "mp/q0", []byte(strings.Repeat("x", 200)), nil)
	testMQTTExpectNothing(t, rs)

	small := []byte("ok")
	testMQTTPubV5Props(t, cp, rp, 0, false, 0, "mp/q0", small, nil)
	testMQTTReadPubV5Props(t, cs, rs, "mp/q0", small)
}

// A 3.1.1 subscriber advertises no Maximum Packet Size (maxPacketSize == 0), so
// the limit never applies: a large message is delivered unchanged.
func TestMQTTv5MaximumPacketSize311Unaffected(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cs, rs := testMQTTConnect(t, &mqttConnInfo{clientID: "mp311sub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTCheckConnAck(t, rs, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, cs, rs, []*mqttFilter{{filter: "mp/t", qos: 0}}, []byte{0})

	cp, rp := testMQTTConnect(t, &mqttConnInfo{clientID: "mp311pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTCheckConnAck(t, rp, mqttConnAckRCConnectionAccepted, false)

	large := []byte(strings.Repeat("x", 200))
	testMQTTPublish(t, cp, rp, 0, false, false, "mp/t", 0, large)
	testMQTTCheckPubMsg(t, cs, rs, "mp/t", 0, large)
}

// A Maximum Packet Size of 0 is a protocol error (spec5 [3.1.2.11.4]); the
// CONNECT is rejected with a CONNACK carrying reason 0x82 (Protocol Error).
func TestMQTTv5MaximumPacketSizeZeroRejected(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mpzero", cleanStart: true, props: mqttV5ConnPropsMaxPacketSize(0)}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	_, reason, _ := testMQTTReadConnAckV5(t, r)
	if reason != mqttReasonProtocolError {
		t.Fatalf("Expected reason 0x%x (protocol error), got 0x%x", mqttReasonProtocolError, reason)
	}
}

// Retained-message replay on subscribe frames its own PUBLISH and has a guard
// separate from the live-delivery path (serializeRetainedMsgsForSub): a retained
// message exceeding the subscriber's Maximum Packet Size is skipped, while a
// within-limit retained message on the same subscription is delivered.
func TestMQTTv5RetainedMaximumPacketSize(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// Publish two retained QoS1 messages under a common prefix: one oversized,
	// one within the subscriber's future limit.
	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "retmppub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, cp, rp, 1, true, 1, "retmp/big", []byte(strings.Repeat("x", 200)), nil)
	testMQTTPubV5Props(t, cp, rp, 1, true, 2, "retmp/small", []byte("ok"), nil)

	// Subscribe (QoS1) with a small Maximum Packet Size covering both retained
	// topics. Only the within-limit message is replayed; the oversized one is
	// skipped, so exactly one PUBLISH arrives regardless of replay order.
	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "retmpsub", cleanStart: true, props: mqttV5ConnPropsMaxPacketSize(50)}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "retmp/#", opts: 1}})

	testMQTTReadPubV5Props(t, cs, rs, "retmp/small", []byte("ok")) // reads and acks the QoS1 delivery
	testMQTTExpectNothing(t, rs)
}

// mqttV5PropsWithExpiry builds a v5 PUBLISH properties block carrying a Message
// Expiry Interval alongside a few other forwardable properties, so tests can
// assert the interval is adjusted without the rest being disturbed.
func mqttV5PropsWithExpiry(me uint32) []byte {
	body := newMQTTWriter(0)
	body.WriteByte(mqttPropPayloadFormat)
	body.WriteByte(1)
	body.WriteByte(mqttPropMessageExpiry)
	body.WriteUint32(me)
	body.WriteByte(mqttPropContentType)
	body.WriteString("text/plain")
	body.WriteByte(mqttPropUserProperty)
	body.WriteString("mk")
	body.WriteString("mv")
	return mqttMakePropsBlock(body.Bytes())
}

// The Message Expiry Interval can be located and rewritten inside a raw v5
// properties block without disturbing the other properties, and blocks without
// one are left untouched.
func TestMQTTv5MessageExpiryPropsHelpers(t *testing.T) {
	t.Parallel()
	block := mqttV5PropsWithExpiry(100)

	off := mqttPropValueOffset(block, mqttPropMessageExpiry)
	if off < 0 {
		t.Fatal("expected to find the message expiry offset")
	}
	if got := binary.BigEndian.Uint32(block[off:]); got != 100 {
		t.Fatalf("value at offset is %d, want 100", got)
	}
	if got, ok := mqttMessageExpiry(block); !ok || got != 100 {
		t.Fatalf("mqttMessageExpiry: got %d present=%v, want 100/true", got, ok)
	}
	if got := mqttMessageExpiryTTL(block); got != 100 {
		t.Fatalf("mqttMessageExpiryTTL: got %d want 100", got)
	}

	// Rewriting must copy (not mutate the input) and preserve every other prop.
	orig := append([]byte(nil), block...)
	out := mqttSetMessageExpiry(block, 42)
	if string(block) != string(orig) {
		t.Fatal("mqttSetMessageExpiry mutated its input")
	}
	if &out[0] == &block[0] {
		t.Fatal("expected mqttSetMessageExpiry to return a copy")
	}
	r := &mqttReader{}
	r.reset(out)
	p, err := r.readProperties(mqttPacketPub)
	if err != nil || r.hasMore() {
		t.Fatalf("re-parse rewritten block: err=%v hasMore=%v", err, r.hasMore())
	}
	if !p.present[mqttPropMessageExpiry] || p.messageExpiry != 42 {
		t.Fatalf("message expiry not updated: present=%v val=%d", p.present[mqttPropMessageExpiry], p.messageExpiry)
	}
	if !p.present[mqttPropPayloadFormat] || p.payloadFormat != 1 {
		t.Fatal("payload format indicator was lost")
	}
	if p.contentType != "text/plain" {
		t.Fatalf("content type was lost: %q", p.contentType)
	}
	if len(p.user) != 1 || p.user[0].key != "mk" || p.user[0].value != "mv" {
		t.Fatalf("user property was lost: %+v", p.user)
	}

	// A block with no Message Expiry Interval: nothing found, no-op rewrite, and
	// no TTL. Absent must be distinguishable from an explicit 0.
	noexp := testMQTTv5PubPropsBlock()
	if mqttPropValueOffset(noexp, mqttPropMessageExpiry) != -1 {
		t.Fatal("did not expect a message expiry offset")
	}
	if got, ok := mqttMessageExpiry(noexp); ok || got != 0 {
		t.Fatalf("mqttMessageExpiry on absent: got %d present=%v, want 0/false", got, ok)
	}
	if got := mqttMessageExpiryTTL(noexp); got != 0 {
		t.Fatalf("mqttMessageExpiryTTL on absent: got %d want 0 (no TTL)", got)
	}
	if same := mqttSetMessageExpiry(noexp, 5); &same[0] != &noexp[0] {
		t.Fatal("expected the same slice back when there is no expiry to set")
	}

	// An explicit interval of 0 is present (expire immediately) and must map to a
	// 1s storage TTL, never to "no TTL".
	zero := mqttV5PropsWithExpiry(0)
	if got, ok := mqttMessageExpiry(zero); !ok || got != 0 {
		t.Fatalf("mqttMessageExpiry on explicit 0: got %d present=%v, want 0/true", got, ok)
	}
	if got := mqttMessageExpiryTTL(zero); got != 1 {
		t.Fatalf("mqttMessageExpiryTTL on explicit 0: got %d want 1", got)
	}
}

// A retained message published with a Message Expiry Interval round-trips its
// absolute deadline through encode/decode and carries a JetStream per-message
// TTL; a retained message without one carries neither.
func TestMQTTv5RetainedMessageExpiryEncodeDecode(t *testing.T) {
	t.Parallel()
	subj := mqttRetainedMsgsStreamSubject + "a.b"
	props := mqttV5PropsWithExpiry(3600)
	exp := time.Now().Add(time.Hour)

	rm := &mqttRetainedMsg{Topic: "a/b", Flags: mqttPubQos1 | mqttPubFlagRetain, Props: props, Msg: []byte("hi"), expires: exp}
	natsMsg, hlen := mqttEncodeRetainedMessage(rm)
	// The TTL must round up: for a ~3599.99s remainder it must be 3600s, not a
	// truncated 3599s that would delete the copy early.
	if ttl := string(getHeader(JSMessageTTL, natsMsg[:hlen])); ttl != "3600s" {
		t.Fatalf("expected %s header of 3600s (ceiling), got %q", JSMessageTTL, ttl)
	}
	dec, err := mqttDecodeRetainedMessage(subj, natsMsg[:hlen], natsMsg[hlen:])
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if dec.expires.IsZero() {
		t.Fatal("expiry deadline was not preserved")
	}
	if !dec.expires.Equal(time.Unix(0, exp.UnixNano())) {
		t.Fatalf("expiry deadline drift: got %v want %v", dec.expires, exp)
	}

	// No expiry: neither the TTL header nor a decoded deadline.
	rm2 := &mqttRetainedMsg{Topic: "a/b", Flags: mqttPubQos1 | mqttPubFlagRetain, Msg: []byte("x")}
	nm2, hl2 := mqttEncodeRetainedMessage(rm2)
	if strings.Contains(string(nm2[:hl2]), JSMessageTTL+":") {
		t.Fatal("did not expect a TTL header without expiry")
	}
	dec2, err := mqttDecodeRetainedMessage(subj, nm2[:hl2], nm2[hl2:])
	if err != nil {
		t.Fatalf("decode (no expiry): %v", err)
	}
	if !dec2.expires.IsZero() {
		t.Fatal("expected a zero expiry deadline")
	}
}

// A retained message replayed to a late v5 subscriber carries the Message Expiry
// Interval reduced by the time it has been waiting in the server. Spec5 [3.3.2.3.3].
func TestMQTTv5RetainedMessageExpiryDecrement(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rexp-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, cp, rp, 1, true, 21, "rexp/topic", []byte("retained"), mqttV5PropsWithExpiry(1000))

	// Let the message wait in the server for a couple of seconds.
	time.Sleep(2100 * time.Millisecond)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rexp-sub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "rexp/topic", opts: 1}})

	props := testMQTTReadPubV5Props(t, cs, rs, "rexp/topic", []byte("retained"))
	if props == nil || !props.present[mqttPropMessageExpiry] {
		t.Fatalf("expected a message expiry interval, got %+v", props)
	}
	if me := props.messageExpiry; me == 0 || me >= 1000 || me < 990 {
		t.Fatalf("message expiry not decremented as expected: got %d (want ~998)", me)
	}
	// The rest of the forwarded properties must be intact.
	if props.contentType != "text/plain" {
		t.Fatalf("forwarded content type lost: %q", props.contentType)
	}
}

// A retained message whose Message Expiry Interval has elapsed is no longer
// delivered to a new subscriber. Spec5 [3.3.2.3.3].
func TestMQTTv5RetainedMessageExpires(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rexp2-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, cp, rp, 1, true, 22, "rexp2/topic", []byte("gone"), mqttV5PropsWithExpiry(1))

	time.Sleep(2200 * time.Millisecond)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rexp2-sub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "rexp2/topic", opts: 1}})
	testMQTTExpectNothing(t, rs)
}

// A QoS2 PUBLISH carrying a Message Expiry Interval completes its store/PUBREL
// handshake (the dedup hold stream has no per-message TTL, so the interval must
// not be written there) and is forwarded to a v5 subscriber with its properties
// intact. Spec5 [3.3.2.3.3].
func TestMQTTv5QoS2MessageExpiryForwarded(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "q2exp-sub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "q2exp/topic", opts: 2}})

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "q2exp-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	// A successful QoS2 handshake here proves the hold-stream store was not
	// rejected by a stray TTL header.
	testMQTTPubV5Props(t, cp, rp, 2, false, 40, "q2exp/topic", []byte("q2"), mqttV5PropsWithExpiry(3600))

	props := testMQTTReadPubV5Props(t, cs, rs, "q2exp/topic", []byte("q2"))
	if props == nil || !props.present[mqttPropMessageExpiry] {
		t.Fatalf("expected a forwarded message expiry interval, got %+v", props)
	}
	// Delivered promptly, so the interval is essentially unchanged.
	if me := props.messageExpiry; me == 0 || me > 3600 || me < 3590 {
		t.Fatalf("unexpected forwarded message expiry: got %d (want ~3600)", me)
	}
	if props.contentType != "text/plain" {
		t.Fatalf("forwarded content type lost: %q", props.contentType)
	}
}

// A stored QoS1 message whose Message Expiry Interval elapses while its
// subscriber is offline must not be delivered on reconnect. Spec5 [3.3.2.3.3].
func TestMQTTv5QoS1MessageExpires(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// A persistent session subscribes, then goes offline. In MQTT 5.0 a session
	// persists past disconnect only with a non-zero Session Expiry Interval (an
	// absent interval defaults to 0, ending the session at close). Spec5 [3.1.2.11.2].
	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "qexp-sub", cleanStart: false,
		props: mqttV5ConnPropsSessionExpiry(300)}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "qexp/topic", opts: 1}})
	cs.Close()

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "qexp-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, cp, rp, 1, false, 30, "qexp/topic", []byte("gone"), mqttV5PropsWithExpiry(1))

	time.Sleep(2200 * time.Millisecond)

	// Reconnect the persistent session: the expired message must not arrive.
	cs2, rs2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "qexp-sub", cleanStart: false,
		props: mqttV5ConnPropsSessionExpiry(300)}, o.MQTT.Host, o.MQTT.Port)
	defer cs2.Close()
	if sp, _, _ := testMQTTReadConnAckV5(t, rs2); !sp {
		t.Fatal("expected the session to be present on reconnect")
	}
	testMQTTExpectNothing(t, rs2)
}

// A retained message published with an explicit Message Expiry Interval of 0
// expires immediately and must not be delivered to a later subscriber. This
// distinguishes an explicit 0 (expire now) from an absent interval (never
// expires). Spec5 [3.3.2.3.3].
func TestMQTTv5RetainedMessageExpiryZeroImmediate(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "r0-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, cp, rp, 1, true, 23, "r0/topic", []byte("boom"), mqttV5PropsWithExpiry(0))

	time.Sleep(200 * time.Millisecond)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "r0-sub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "r0/topic", opts: 1}})
	testMQTTExpectNothing(t, rs)
}

// A QoS2 PUBLISH ages against its Message Expiry Interval while it waits for the
// PUBREL. If the interval elapses before the sender releases the message, the
// server must not forward it (the clock does not restart at PUBREL). Spec5
// [3.3.2.3.3].
func TestMQTTv5QoS2ExpiryAgesDuringPubRel(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "q2age-sub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "q2age/topic", opts: 2}})

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "q2age-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)

	// Send the QoS2 PUBLISH (expiry 1s) and its PUBREC, then stall before PUBREL
	// so the message expires while held on the server.
	pi := uint16(41)
	vh := newMQTTWriter(0)
	vh.WriteBytes([]byte("q2age/topic"))
	vh.WriteUint16(pi)
	vh.Write(mqttV5PropsWithExpiry(1))
	vh.Write([]byte("stale"))
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketPub | (2 << 1))
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())
	if _, err := testMQTTWrite(cp, w.Bytes()); err != nil {
		t.Fatalf("Error writing PUBLISH: %v", err)
	}
	testMQTTReadPIPacket(mqttPacketPubRec, t, rp, pi)

	time.Sleep(1500 * time.Millisecond)

	pubrel := [4]byte{mqttPacketPubRel | 0x2, 0x2, byte(pi >> 8), byte(pi)}
	if _, err := testMQTTWrite(cp, pubrel[:]); err != nil {
		t.Fatalf("Error writing PUBREL: %v", err)
	}
	testMQTTReadPIPacket(mqttPacketPubComp, t, rp, pi)

	// Expired while awaiting PUBREL: the subscriber must receive nothing.
	testMQTTExpectNothing(t, rs)
}

// A stored (QoS 1/2) message published with an explicit Message Expiry Interval
// of 0 expires immediately and must not be forwarded to a subscriber, even when
// onward delivery would otherwise happen within the same second. Covers the
// QoS1 delivery and QoS2 PUBREL-release paths. Spec5 [3.3.2.3.3].
func TestMQTTv5StoredMessageExpiryZeroNotDelivered(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	for _, qos := range []byte{1, 2} {
		t.Run(fmt.Sprintf("qos%d", qos), func(t *testing.T) {
			topic := fmt.Sprintf("z0/q%d", qos)
			cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: fmt.Sprintf("z0sub%d", qos), cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
			defer cs.Close()
			testMQTTReadConnAckV5(t, rs)
			testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: topic, opts: qos}})

			cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: fmt.Sprintf("z0pub%d", qos), cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
			defer cp.Close()
			testMQTTReadConnAckV5(t, rp)
			// A successful handshake with no onward delivery is the assertion.
			testMQTTPubV5Props(t, cp, rp, qos, false, 50, topic, []byte("x"), mqttV5PropsWithExpiry(0))

			testMQTTExpectNothing(t, rs)
		})
	}
}

// The max_payload preflight must account for the Nats-TTL header a Message
// Expiry Interval adds to the stored message, and must not double-count the QoS2
// hold-stream subject headers together with that TTL header (they never coexist
// on the same stored message). Sizes are derived from the production sizing so
// the boundary is exact. Spec5 [3.3.2.3.3].
func TestMQTTv5MessageExpiryMaxPayload(t *testing.T) {
	t.Parallel()
	props := mqttV5PropsWithExpiry(60)
	payload := bytes.Repeat([]byte("x"), 2000)

	// Build the mqttPublish exactly as the server does for a PUBLISH to "foo".
	subj, err := mqttTopicToNATSPubSubject([]byte("foo"))
	if err != nil {
		t.Fatalf("subject conversion: %v", err)
	}
	pp := &mqttPublish{topic: []byte("foo"), subject: subj, msg: payload, sz: len(payload), props: props}
	// A delivered message carries the Nmqtt-NoLocal stamp only when the publisher has a
	// No Local filter reaching the subject (issue #119); this publisher has none, so neither
	// form carries one. Match production so the boundary is exact.
	origin := _EMPTY_
	// This publish is not retained, so no Nmqtt-Ret header on either form.
	//
	// The QoS 0/1 store form and the QoS 2 release form are no longer the same
	// size: the inbound QoS 2 move protocol adds a Nats-Msg-Id to the release form
	// so a retried PUBREL does not duplicate the stored copy. Compute the three
	// QoS 2 forms separately and exactly as the preflight does, or this test would
	// mask the stuck-loop failure it exists to guard (a PUBLISH accepted at PUBREC
	// time and then permanently rejected by a later, larger form).
	delivery := mqttComputeNatsMsgSize(pp, false, mqttMessageExpiryTTL(props), origin, false, _EMPTY_, _EMPTY_) // QoS0/1 store form
	release := delivery + mqttQoS2MsgIdHeaderMax                                                                // QoS2 release form
	hold := mqttComputeNatsMsgSize(pp, true, 0, _EMPTY_, false, _EMPTY_, _EMPTY_) +
		mqttQoS2GenHeaderMax + mqttQoS2HoldCASHeaderMax // QoS2 dedup-hold form
	terminal := mqttQoS2TerminalRecordMax() // QoS2 terminal tombstone form

	sendPub := func(t *testing.T, c net.Conn, qos byte) {
		vh := newMQTTWriter(0)
		vh.WriteBytes([]byte("foo"))
		vh.WriteUint16(7)
		vh.Write(props)
		vh.Write(payload)
		w := newMQTTWriter(0)
		w.WriteByte(mqttPacketPub | (qos << 1))
		w.WriteVarInt(vh.Len())
		w.Write(vh.Bytes())
		if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
			t.Fatalf("Error writing PUBLISH: %v", err)
		}
	}

	// One byte below the full stored size: accepted only if the TTL header were
	// (wrongly) omitted from the check, so this asserts the TTL is counted. The
	// raw PUBLISH is under the advertised Maximum Packet Size, so it reaches the
	// quota check and gets a non-fatal PUBACK 0x97 rather than a disconnect.
	t.Run("qos1 over quota when TTL header exceeds the limit", func(t *testing.T) {
		o := testMQTTDefaultOptionsV5()
		o.MaxPayload = int32(delivery - 1)
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mp-rej", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		sendPub(t, c, 1)
		if reason, _ := testMQTTReadPubAckV5(t, r, 7); reason != mqttReasonQuotaExceeded {
			t.Fatalf("Expected PUBACK reason 0x%x, got 0x%x", mqttReasonQuotaExceeded, reason)
		}
		// Connection stays alive.
		testMQTTFlush(t, c, nil, r)
	})

	t.Run("qos1 accepted at exactly the full stored size", func(t *testing.T) {
		o := testMQTTDefaultOptionsV5()
		o.MaxPayload = int32(delivery)
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mp-acc", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		testMQTTPubV5Props(t, c, r, 1, false, 7, "foo", payload, props) // completes with PUBACK
	})

	// max_payload set to the largest of the actual QoS2 forms (release, hold,
	// terminal, affine). The message fits; only the old buggy sum (hold headers +
	// TTL header) would reject it.
	t.Run("qos2 not over-rejected", func(t *testing.T) {
		maxp := mqttMaxQoS2FormSize(pp, delivery, false, _EMPTY_)
		if maxp < hold || maxp < release || maxp < terminal {
			t.Fatalf("the admission budget %d does not cover every form (release %d, hold %d, terminal %d)",
				maxp, release, hold, terminal)
		}
		o := testMQTTDefaultOptionsV5()
		o.MaxPayload = int32(maxp)
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mp-q2", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		testMQTTPubV5Props(t, c, r, 2, false, 7, "foo", payload, props) // full QoS2 handshake completes
	})
}

// A message published with Message Expiry Interval = 0 expires immediately and
// must not be delivered to ANY subscriber, whatever its protocol level or QoS.
// Spec5 [3.3.2.3.3].
func TestMQTTv5MessageExpiryZeroAllProtos(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// 3.1.1 subscriber at QoS1 (JetStream-backed delivery path).
	c311, r311 := testMQTTConnect(t, &mqttConnInfo{clientID: "mei311", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer c311.Close()
	testMQTTCheckConnAck(t, r311, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, c311, r311, []*mqttFilter{{filter: "mei/z", qos: 1}}, []byte{1})
	testMQTTFlush(t, c311, nil, r311)

	// v5 subscriber at QoS0 (direct delivery path).
	cs0, rs0 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "meiq0", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cs0.Close()
	testMQTTReadConnAckV5(t, rs0)
	testMQTTSubV5(t, cs0, rs0, 1, []mqttV5SubFilter{{topic: "mei/z", opts: 0}})
	testMQTTFlush(t, cs0, nil, rs0)

	// v5 publisher sends QoS1 with Message Expiry Interval = 0.
	props := newMQTTWriter(0)
	props.WriteByte(mqttPropMessageExpiry)
	props.WriteUint32(0)
	block := newMQTTWriter(0)
	block.WriteVarInt(props.Len())
	block.Write(props.Bytes())
	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "meipub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, cp, rp, 1, false, 1, "mei/z", []byte("x"), block.Bytes())

	testMQTTExpectNothing(t, r311)
	testMQTTExpectNothing(t, rs0)
}

// An expiring retained message is encoded with BOTH the JetStream per-message
// Nats-TTL (so the stored copy is reaped at its deadline — AllowMsgTTL is a
// startup prerequisite of $MQTT_rmsgs, so no stream can reject the header) and
// the absolute expiry deadline header (so delivery-side expiry can recompute
// the remaining interval on replay). Spec5 [3.3.2.3.3].
func TestMQTTv5RetainedMessageEncodeTTL(t *testing.T) {
	t.Parallel()
	rm := &mqttRetainedMsg{Topic: "t", Msg: []byte("m"), expires: time.Now().Add(time.Minute)}
	full, hdr := mqttEncodeRetainedMessage(rm)
	if !bytes.Contains(full, []byte(JSMessageTTL)) {
		t.Fatal("Expected a Nats-TTL header on an expiring retained message")
	}
	if !bytes.Contains(full, []byte(mqttNatsRetainedMessageExpiry)) {
		t.Fatal("Expected the expiry deadline header")
	}
	dec, err := mqttDecodeRetainedMessage(mqttRetainedMsgsStreamSubject+"t", full[:hdr], full[hdr:])
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if dec.expires.IsZero() {
		t.Fatal("Expected the decoded message to keep its expiry deadline")
	}
}

// A delayed Will must carry the Will's own forwardable properties when it
// eventually fires, matching the immediate-publish path. Spec5 [3.1.3.2].
func TestMQTTv5WillDelayForwardsOwnProps(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "wdpsub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "wdp/t", opts: 0}})
	testMQTTFlush(t, cs, nil, rs)

	will := &mqttWill{topic: []byte("wdp/t"), message: []byte("bye"), qos: 0}
	// Will Delay plus the shared forwardable-props block (strip its length varint).
	willProps := append(mqttV5WillDelayProps(1), testMQTTv5PubPropsBlock()[1:]...)
	cw, rw := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "wdppub", cleanStart: true, will: will,
		willProps: willProps, props: mqttV5ConnPropsSessionExpiry(30)}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, rw)
	// Abrupt close: the Will is deferred by the delay, then fires.
	cw.Close()

	props := testMQTTReadPubV5Props(t, cs, rs, "wdp/t", []byte("bye"))
	testMQTTCheckFwdProps(t, props)
}

// A delayed Will pending at shutdown is persisted on the durable outbox and
// fired by the restarted server's claim loop, so it still fires. Spec5
// [3.1.3.2.2] whichever-first. Covered for both a durable session and a
// clean-start one, and with a generated server name (the standalone default),
// which changes across restarts (so the pre-Layer-2 Origin gate would have
// dropped it).
func TestMQTTv5WillDelaySurvivesRestart(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name       string
		cleanStart bool
	}{
		{"durable session", false},
		{"clean start with session expiry", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			o := testMQTTDefaultOptionsV5()
			// Standalone servers may run without an explicit server name; the
			// generated one differs after a restart.
			testSetServerName(o, _EMPTY_)
			s := testMQTTRunServer(t, o)
			defer testMQTTShutdownRestartedServer(&s)

			// Retained Will so the post-restart subscriber gets it even if it
			// fires before the subscription lands.
			will := &mqttWill{topic: []byte("wdr/t"), message: []byte("late-bye"), qos: 0, retain: true}
			cw, rw := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "wdrpub", cleanStart: test.cleanStart, will: will,
				willProps: mqttV5WillDelayProps(3), props: mqttV5ConnPropsSessionExpiry(300)}, o.MQTT.Host, o.MQTT.Port)
			testMQTTReadConnAckV5(t, rw)
			cw.Close()

			// Wait for the pending Will to land on the durable outbox.
			nc, js := jsClientConnect(t, s)
			willFilter := mqttWillQSubjectPrefix + getHash("wdrpub") + ".*"
			checkFor(t, 2*time.Second, 50*time.Millisecond, func() error {
				m, err := js.GetLastMsg(mqttWillQStreamName, willFilter)
				if err != nil {
					return fmt.Errorf("no pending will outbox record yet: %v", err)
				}
				if !bytes.Contains(m.Data, []byte(`"state":"pending"`)) {
					return fmt.Errorf("will outbox record not pending yet: %s", m.Data)
				}
				return nil
			})
			nc.Close()

			// Restart on the same store.
			dir := strings.TrimSuffix(s.JetStreamConfig().StoreDir, JetStreamStoreDir)
			s.Shutdown()
			o.MQTT.Port = -1
			testSetStoreDir(o, dir)
			s = testMQTTRunServer(t, o)

			// Start's initialization created the account session manager and
			// started its Will claim loop, which drives the persisted Will.
			cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "wdrsub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
			defer cs.Close()
			testMQTTReadConnAckV5(t, rs)
			testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "wdr/t", opts: 0}})

			testMQTTReadPublishV5(t, rs, "wdr/t", []byte("late-bye"))

			// Once fired, the native outbox record must be deleted (no longer
			// pending) so it cannot fire again.
			nc2, js2 := jsClientConnect(t, s)
			defer nc2.Close()
			checkFor(t, 3*time.Second, 50*time.Millisecond, func() error {
				m, err := js2.GetLastMsg(mqttWillQStreamName, willFilter)
				if err != nil {
					return nil // record deleted: fine
				}
				if bytes.Contains(m.Data, []byte(`"state":"pending"`)) {
					return fmt.Errorf("will outbox record still pending after fire: %s", m.Data)
				}
				return nil
			})
		})
	}
}

// testMQTTHasPendingExpiry reports whether a session-expiry timer is armed for
// targetClientID on the account session manager (reached via a live client sharing
// the account). Checking a specific client, rather than a total count, keeps the
// assertion robust against sessions left pending by other subtests.
func testMQTTHasPendingExpiry(t testing.TB, s *Server, liveClientID, targetClientID string) bool {
	t.Helper()
	c := testMQTTGetClient(t, s, liveClientID)
	asm := c.mqtt.asm
	asm.mu.Lock()
	defer asm.mu.Unlock()
	_, ok := asm.pendingExpiries[getHash(targetClientID)]
	return ok
}

// testMQTTSessionExpiry returns the effective Session Expiry Interval and the
// derived clean flag recorded on the session of a connected client.
func testMQTTSessionExpiry(t testing.TB, s *Server, clientID string) (uint32, bool) {
	t.Helper()
	c := testMQTTGetClient(t, s, clientID)
	sess := c.mqtt.sess
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return sess.expiryInterval, sess.clean
}

// mqttV5DisconnectSessionExpiry crafts a v5 DISCONNECT carrying a Session Expiry
// Interval property, used to update the session expiry at disconnect time.
func mqttV5DisconnectSessionExpiry(reason byte, secs uint32) []byte {
	props := newMQTTWriter(0)
	props.WriteByte(mqttPropSessionExpiry)
	props.WriteUint32(secs)
	vh := newMQTTWriter(0)
	vh.WriteByte(reason)
	vh.WriteVarInt(props.Len())
	vh.Write(props.Bytes())
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketDisconnect)
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())
	return w.Bytes()
}

// testMQTTSessionRecordExists reports whether a session record for
// targetClientID is present in the sessions stream, via the account session
// manager of a live client sharing the account.
func testMQTTSessionRecordExists(t testing.TB, s *Server, liveClientID, targetClientID string) bool {
	t.Helper()
	c := testMQTTGetClient(t, s, liveClientID)
	asm := c.mqtt.asm
	_, err := asm.jsa.loadSessionMsg(asm.domainTk, getHash(targetClientID))
	if err != nil {
		if isErrorOtherThan(err, JSNoMessageFoundErr) {
			t.Fatalf("Error loading session record for %q: %v", targetClientID, err)
		}
		return false
	}
	return true
}

// A finite Session Expiry Interval must survive a server restart: the disconnect
// time is persisted with the session record and the deadlines are re-armed (or
// executed, if overdue) by a sweep when the account session manager is recreated.
// Sessions that never expire are left untouched. Spec5 [3.1.2.11.2].
func TestMQTTv5SessionExpiryPersistedAcrossRestart(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownRestartedServer(&s)

	connectAndSub := func(id string, props []byte) {
		t.Helper()
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, cleanStart: true, props: props},
			o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "sepr/" + id, opts: 1}})
		c.Close()
	}
	// Long finite interval: must be re-armed after the restart.
	connectAndSub("seprl", mqttV5ConnPropsSessionExpiry(300))
	// Short finite interval: overdue by the time the server is back up.
	connectAndSub("seprs", mqttV5ConnPropsSessionExpiry(2))
	// Never expires: must not be swept.
	connectAndSub("seprn", mqttV5ConnPropsSessionExpiry(mqttSessionNeverExpire))

	// A live probe to reach the account session manager. Confirm both finite
	// timers are armed, which also means the disconnect deadlines were persisted.
	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "seprobe", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, rp)
	checkFor(t, 2*time.Second, 15*time.Millisecond, func() error {
		for _, id := range []string{"seprl", "seprs"} {
			if !testMQTTHasPendingExpiry(t, s, "seprobe", id) {
				return fmt.Errorf("expected a pending expiry for %q", id)
			}
		}
		return nil
	})
	cp.Close()

	// Restart the server on the same store: all in-memory timers are lost.
	dir := strings.TrimSuffix(s.JetStreamConfig().StoreDir, JetStreamStoreDir)
	s.Shutdown()
	o.MQTT.Port = -1
	testSetStoreDir(o, dir)
	s = testMQTTRunServer(t, o)

	// Start's initialization recreated the account session manager and started
	// its sweeper; this connect is a probe.
	cp2, rp2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "seprobe", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp2.Close()
	testMQTTReadConnAckV5(t, rp2)

	// The long session's timer is re-armed; the overdue one is cleaned up (its
	// record deleted); the never-expiring one is left alone.
	checkFor(t, 4*time.Second, 15*time.Millisecond, func() error {
		if !testMQTTHasPendingExpiry(t, s, "seprobe", "seprl") {
			return fmt.Errorf("expected the pending expiry for seprl to be re-armed")
		}
		if testMQTTSessionRecordExists(t, s, "seprobe", "seprs") {
			return fmt.Errorf("expected the overdue seprs session record to be deleted")
		}
		return nil
	})
	if testMQTTHasPendingExpiry(t, s, "seprobe", "seprn") {
		t.Fatal("did not expect a pending expiry for the never-expiring session")
	}
	if !testMQTTSessionRecordExists(t, s, "seprobe", "seprn") {
		t.Fatal("expected the never-expiring session record to be present")
	}

	// And the client-visible outcome: the long and never-expiring sessions resume,
	// the overdue one is gone.
	for _, tc := range []struct {
		id    string
		props []byte
		sp    bool
	}{
		{"seprl", mqttV5ConnPropsSessionExpiry(300), true},
		{"seprs", nil, false},
		{"seprn", mqttV5ConnPropsSessionExpiry(mqttSessionNeverExpire), true},
	} {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: tc.id, props: tc.props}, o.MQTT.Host, o.MQTT.Port)
		sp, _, _ := testMQTTReadConnAckV5(t, r)
		c.Close()
		if sp != tc.sp {
			t.Fatalf("expected session-present=%v for %q, got %v", tc.sp, tc.id, sp)
		}
	}
}

// A stale remote session-persist ack (an older stream sequence than the local
// session's) must not cancel the local expiry timer; a newer one means the subject moved
// past our base and must.
func TestMQTTv5SessionExpiryStalePersistAck(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "seprobe3", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sestale", cleanStart: true,
		props: mqttV5ConnPropsSessionExpiry(30)}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, r)
	c.Close()
	checkFor(t, 2*time.Second, 15*time.Millisecond, func() error {
		if !testMQTTHasPendingExpiry(t, s, "seprobe3", "sestale") {
			return fmt.Errorf("expected a pending expiry for sestale")
		}
		return nil
	})

	asm := testMQTTGetAccountSessionManager(t, s, "seprobe3")
	hash := getHash("sestale")
	asm.mu.RLock()
	sess := asm.sessByHash[hash]
	asm.mu.RUnlock()
	require_NotNil(t, sess)
	sess.mu.Lock()
	seq := sess.seq
	sess.mu.Unlock()

	// Deliver a crafted record observation to the session-record watch, which is
	// where a peer's write is observed now. The sequence rides the $JS.ACK reply
	// subject because that is where the callback reads it from — the stream's own
	// statement about the message, never the record body.
	deliverAck := func(ackSeq uint64) {
		t.Helper()
		body, err := json.Marshal(&mqttPersistedSession{ID: "sestale", Origin: "remoteid"})
		require_NoError(t, err)
		subject := mqttSessStreamSubjectPrefix + asm.domainTk + hash
		reply := fmt.Sprintf("$JS.ACK.%s.watch.1.%d.1.0.0", mqttSessStreamName, ackSeq)
		// pc is only used for msgParts; a fresh client has no header parse state.
		asm.processSessionRecordDelivery(nil, &client{}, nil, subject, reply, append(body, CR_LF...))
	}

	// Stale ack: timer and session must survive. Refused synchronously by the
	// callback's cheap filter, before any eviction worker spawns.
	deliverAck(seq - 1)
	if !testMQTTHasPendingExpiry(t, s, "seprobe3", "sestale") {
		t.Fatal("expected the pending expiry to survive a stale persist ack")
	}

	// Newer ack: the subject moved past our base. The eviction now runs on a classifying
	// worker, so a CHILD-SHAPED record is planted above the session's
	// acknowledged sequence before its observation is delivered — the old
	// synthetic seq+1 with no record behind it would make the worker load the
	// session's own record and correctly refuse on equality. The completion
	// observer is what makes the assertions follow the worker's decision.
	done := make(chan bool, 4)
	asm.mu.Lock()
	asm.testEvictComplete = func(h string, applied bool) {
		if h == hash {
			done <- applied
		}
	}
	asm.mu.Unlock()
	nc, _ := jsClientConnect(t, s)
	defer nc.Close()
	newSeq := testMQTTPlantSessionRecord(t, asm, "sestale",
		&mqttPersistedSession{DisconnectedAt: time.Now().Unix(), ExpiryInterval: 30})
	deliverAck(newSeq)
	select {
	case applied := <-done:
		if !applied {
			t.Fatal("expected the worker to evict on a record that moved past our base")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the eviction worker never completed")
	}
	if testMQTTHasPendingExpiry(t, s, "seprobe3", "sestale") {
		t.Fatal("expected the pending expiry cancelled by a newer persist ack")
	}
	asm.mu.RLock()
	_, still := asm.sessByHash[hash]
	asm.mu.RUnlock()
	if still {
		t.Fatal("expected the session removed by a newer persist ack")
	}
}

// When a stale in-memory expiry timer fires and the persisted record has been
// bumped past our sequence, our copy is stale, so expireSession drops it and lets
// the authoritative record-based path decide: a connected record
// (DisconnectedAt==0, a takeover elsewhere) is left intact; a disconnected but
// not-yet-due record is re-armed rather than cleaned early; a due one is cleaned
// up (using the record's own sequence). Spec5 [3.1.2.11.2].
//
// The record-based decision is made by ONE fresh timer the stale fire hands it to (issue #231),
// so the test joins that timer's fire, by its token, before asserting. Serial: the handoff and
// exit seams are process-global.
func TestMQTTv5SessionExpiryStaleTimerRecordState(t *testing.T) {
	for _, test := range []struct {
		name        string
		disconnAt   func() int64 // newer record's DisconnectedAt (0 == connected)
		wantRecord  bool         // record still present after the timer fired
		wantReArmed bool         // a new expiry timer was armed
	}{
		{"connected takeover keeps state", func() int64 { return 0 }, true, false},
		{"not-yet-due record is re-armed", func() int64 { return time.Now().Unix() }, true, true},
		{"due record is cleaned up", func() int64 { return time.Now().Unix() - 200 }, false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			// A sweep can now pull the resident's timer forward on an overdue record, so the
			// startup sweep is waited out before anything is planted.
			awaitSweep := testStartupExpirySweeps(t)
			o := testMQTTDefaultOptionsV5()
			s := testMQTTRunServer(t, o)
			defer testMQTTShutdownServer(s)

			// Probe keeps the account session manager alive.
			cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "seh4probe", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
			defer cp.Close()
			testMQTTReadConnAckV5(t, rp)
			awaitSweep(t, testMQTTGetAccountSessionManager(t, s, "seh4probe"))

			// Persistent session with a long Session Expiry Interval; subscribe
			// (creates a consumer), then disconnect so an expiry timer is armed and
			// the session is kept with sess.c == nil.
			c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "seh4", cleanStart: false,
				props: mqttV5ConnPropsSessionExpiry(100)}, o.MQTT.Host, o.MQTT.Port)
			testMQTTReadConnAckV5(t, r)
			testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "seh4/t", opts: 1}})
			c.Close()
			checkFor(t, 2*time.Second, 15*time.Millisecond, func() error {
				if !testMQTTHasPendingExpiry(t, s, "seh4probe", "seh4") {
					return fmt.Errorf("expected a pending expiry for seh4")
				}
				return nil
			})

			asm := testMQTTGetAccountSessionManager(t, s, "seh4probe")
			hash := getHash("seh4")
			// The pending expiry was observed above, but the close arms it while still holding
			// the client-ID gate. A fire meeting that gate gives up without deciding anything,
			// so the decision this test is about needs the close to have released it first.
			testMQTTAwaitSessionGateFree(t, asm, "seh4")

			// Rewrite the record (bumping the stream sequence past ours) as another
			// server would, while this server still holds the session and its timer.
			// WID included, as every real save stamps one: a record with no identity
			// cannot be retired by name, so a teardown of it fails closed.
			// The same generation: another server's resume keeps it (issue #133), and a record
			// of a generation the authority does not serve is no broker's.
			served := asm.jsa.loadOutboundAuthority("seh4", asm.sessStreamEpoch)
			if served.rec == nil {
				t.Fatalf("seh4 has no authority: %v", served.status)
			}
			ps := mqttPersistedSession{Origin: "remote", ID: "seh4", Gen: served.rec.Gen,
				WID: mqttNewRecordWID(), ExpiryInterval: 100, DisconnectedAt: test.disconnAt()}
			b, err := json.Marshal(&ps)
			require_NoError(t, err)
			// This broker's watch would observe the planted write and evict the resident (and
			// cancel its timer) on its own; the fire under test is what must decide.
			testHoldResident(t, asm, "seh4")
			_, err = asm.jsa.storeSessionMsg(asm.domainTk, hash, 0, b)
			require_NoError(t, err)

			var handoff atomic.Uint64
			hh := func(h string, tok uint64) {
				if h == hash {
					handoff.Store(tok)
				}
			}
			mqttTestExpiryHandoffHookV.Store(&hh)
			defer mqttTestExpiryHandoffHookV.Store(nil)
			exited := make(chan uint64, 16)
			eh := func(h string, fired uint64) {
				if h == hash {
					exited <- fired
				}
			}
			mqttTestExpiryFireExitHookV.Store(&eh)
			defer mqttTestExpiryFireExitHookV.Store(nil)

			// The stale timer fires, and hands the record decision to its successor.
			asm.expireSession(s, hash)
			succ := handoff.Load()
			if succ == 0 {
				t.Fatal("the stale fire did not hand the superseded record to a timer")
			}
			for joined := false; !joined; {
				select {
				case f := <-exited:
					joined = f == succ
				case <-time.After(testMQTTTimeout):
					t.Fatal("the successor's fire never returned")
				}
			}

			recordPresent := func() bool {
				_, err := asm.jsa.loadSessionMsg(asm.domainTk, hash)
				return err == nil
			}
			if test.wantRecord {
				require_True(t, recordPresent())
			} else {
				// Cleanup deletes the record asynchronously.
				checkFor(t, 2*time.Second, 15*time.Millisecond, func() error {
					if recordPresent() {
						return fmt.Errorf("expected the session record to be deleted")
					}
					return nil
				})
			}
			if got := testMQTTHasPendingExpiry(t, s, "seh4probe", "seh4"); got != test.wantReArmed {
				t.Fatalf("re-armed=%v, want %v", got, test.wantReArmed)
			}
		})
	}
}

// An overdue session must not be resumed even when its own client is the first
// MQTT connect after a restart, i.e. when the reconnect races (and beats) the
// async startup sweep: the restore path checks the deadline synchronously.
func TestMQTTv5SessionExpiryExpiredFirstReconnect(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownRestartedServer(&s)

	// QoS2 subscriber-side receive: PUBLISH -> PUBREC -> PUBREL -> PUBCOMP. The
	// handshake makes the server create the session's PUBREL durable.
	recvQoS2 := func(c net.Conn, r *mqttReader, payload []byte) {
		t.Helper()
		qos, pi := testMQTTReadPublishV5(t, r, "se/first", payload)
		if qos != 2 {
			t.Fatalf("expected QoS2 delivery, got %v", qos)
		}
		testMQTTSendPIPacket(mqttPacketPubRec, t, c, pi)
		testMQTTReadPIPacket(mqttPacketPubRel, t, r, pi)
		testMQTTSendPIPacket(mqttPacketPubComp, t, c, pi)
	}

	cpub, rpub := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sefpub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cpub.Close()
	testMQTTReadConnAckV5(t, rpub)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sefirst", cleanStart: true,
		props: mqttV5ConnPropsSessionExpiry(1)}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, r)
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "se/first", opts: 2}})
	// Receive one QoS2 message so the PUBREL durable exists in the old session.
	testMQTTPubV5Props(t, cpub, rpub, 2, false, 10, "se/first", []byte("m1"), nil)
	recvQoS2(c, r, []byte("m1"))
	c.Close()

	// Wait for the disconnect deadline to be persisted (the timer is armed after
	// the save) before shutting down.
	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "seprobe2", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, rp)
	checkFor(t, 2*time.Second, 15*time.Millisecond, func() error {
		if !testMQTTHasPendingExpiry(t, s, "seprobe2", "sefirst") {
			return fmt.Errorf("expected a pending expiry for sefirst")
		}
		return nil
	})

	// The stamp the close persisted: the restart's restore decision dates the expiry from it.
	asm := testMQTTGetClient(t, s, "sefpub").mqtt.asm
	asm.mu.Lock()
	es := asm.sessByHash[getHash("sefirst")]
	asm.mu.Unlock()
	var stamp int64
	if es != nil {
		es.mu.Lock()
		stamp = es.disconnectedAt
		es.mu.Unlock()
	}
	if stamp == 0 {
		t.Fatal("fixture: the closed session carries no disconnect stamp")
	}
	cp.Close()
	cpub.Close()

	// Restart on the same store, and make sure the session is overdue: past the deadline the
	// restore decision applies to that stamp.
	dir := strings.TrimSuffix(s.JetStreamConfig().StoreDir, JetStreamStoreDir)
	s.Shutdown()
	time.Sleep(time.Until(mqttSessionExpiryDeadline(stamp, 1)) + 100*time.Millisecond)
	o.MQTT.Port = -1
	testSetStoreDir(o, dir)
	s = testMQTTRunServer(t, o)

	// First MQTT connect is the expired client itself: no session present.
	c2, r2 := testMQTTConnectRetryV5(t, &mqttV5ConnInfo{clientID: "sefirst",
		props: mqttV5ConnPropsSessionExpiry(1)}, o.MQTT.Host, o.MQTT.Port, 3)
	defer c2.Close()
	if sp, _, _ := testMQTTReadConnAckV5(t, r2); sp {
		t.Fatal("expected session-present=false for an expired session on first reconnect")
	}

	// Immediately exercise QoS2 again: the fresh session recreates the same
	// deterministic PUBREL durable; the expired cleanup must not delete it.
	testMQTTSubV5(t, c2, r2, 1, []mqttV5SubFilter{{topic: "se/first", opts: 2}})
	cpub2, rpub2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sefpub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cpub2.Close()
	testMQTTReadConnAckV5(t, rpub2)
	testMQTTPubV5Props(t, cpub2, rpub2, 2, false, 11, "se/first", []byte("m2"), nil)
	recvQoS2(c2, r2, []byte("m2"))
}

// The MQTT 5.0 Session Expiry Interval controls how long a session survives after
// the network connection closes: 0 ends it at close, a finite value keeps it for
// that many seconds (then it is cleaned up), and it is orthogonal to Clean Start.
// A DISCONNECT may update the interval. Spec5 [3.1.2.11.2], [3.14.2.2.2].
func TestMQTTv5SessionExpiry(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// A probe client kept connected for the whole test so the account session
	// manager is reachable via testMQTTGetClient after a target disconnects.
	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "seprobe", cleanStart: true,
		props: mqttV5ConnPropsSessionExpiry(0)}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)

	t.Run("zero expiry ends session at close", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sez", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "se/z", opts: 1}})
		if exp, clean := testMQTTSessionExpiry(t, s, "sez"); exp != 0 || !clean {
			t.Fatalf("expected expiry=0 clean=true, got expiry=%d clean=%v", exp, clean)
		}
		c.Close()
		// Reconnect (clean start=0): the session must be gone (session present=0).
		c2, r2 := testMQTTConnectRetryV5(t, &mqttV5ConnInfo{clientID: "sez"}, o.MQTT.Host, o.MQTT.Port, 3)
		defer c2.Close()
		if sp, _, _ := testMQTTReadConnAckV5(t, r2); sp {
			t.Fatal("expected session-present=false after a zero-expiry session closed")
		}
	})

	t.Run("finite expiry survives and reconnect resumes", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sef", cleanStart: true,
			props: mqttV5ConnPropsSessionExpiry(30)}, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "se/f", opts: 0}})
		c.Close()

		// The session outlives the connection: a timer is armed and the session is
		// still tracked.
		checkFor(t, 2*time.Second, 15*time.Millisecond, func() error {
			if !testMQTTHasPendingExpiry(t, s, "seprobe", "sef") {
				return fmt.Errorf("expected a pending expiry for sef")
			}
			return nil
		})

		// Reconnect within the window: session present and the pending expiry
		// cancelled.
		c2, r2 := testMQTTConnectRetryV5(t, &mqttV5ConnInfo{clientID: "sef",
			props: mqttV5ConnPropsSessionExpiry(30)}, o.MQTT.Host, o.MQTT.Port, 3)
		defer c2.Close()
		if sp, _, _ := testMQTTReadConnAckV5(t, r2); !sp {
			t.Fatal("expected session-present=true on reconnect within the expiry window")
		}
		checkFor(t, 2*time.Second, 15*time.Millisecond, func() error {
			if testMQTTHasPendingExpiry(t, s, "seprobe", "sef") {
				return fmt.Errorf("expected pending expiry for sef cancelled")
			}
			return nil
		})
	})

	t.Run("expiry fires and cleans up the session", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "seexp", cleanStart: true,
			props: mqttV5ConnPropsSessionExpiry(1)}, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "se/exp", opts: 1}})
		c.Close()
		checkFor(t, 2*time.Second, 15*time.Millisecond, func() error {
			if !testMQTTHasPendingExpiry(t, s, "seprobe", "seexp") {
				return fmt.Errorf("expected a pending expiry for seexp")
			}
			return nil
		})

		// The 1s timer fires and cleans up the session state: the record is
		// deleted and the pending timer is consumed.
		checkFor(t, 4*time.Second, 50*time.Millisecond, func() error {
			if testMQTTSessionRecordExists(t, s, "seprobe", "seexp") {
				return fmt.Errorf("expected the seexp session record to be deleted")
			}
			return nil
		})
		if testMQTTHasPendingExpiry(t, s, "seprobe", "seexp") {
			t.Fatal("expected pending expiry for seexp removed after firing")
		}

		// The session state is gone: a clean-start=0 reconnect reports no session.
		c2, r2 := testMQTTConnectRetryV5(t, &mqttV5ConnInfo{clientID: "seexp"}, o.MQTT.Host, o.MQTT.Port, 3)
		defer c2.Close()
		if sp, _, _ := testMQTTReadConnAckV5(t, r2); sp {
			t.Fatal("expected session-present=false after the session expired")
		}
	})

	t.Run("clean start with non-zero expiry is durable", func(t *testing.T) {
		// Clean Start=1 (fresh session now) but Session Expiry>0 (keep it after
		// disconnect): the session must be durable, not ephemeral.
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sed", cleanStart: true,
			props: mqttV5ConnPropsSessionExpiry(30)}, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "se/d", opts: 0}})
		if exp, clean := testMQTTSessionExpiry(t, s, "sed"); exp != 30 || clean {
			t.Fatalf("expected expiry=30 clean=false (durable), got expiry=%d clean=%v", exp, clean)
		}
		c.Close()
		// Reconnect with clean start=0 resumes the durable session.
		c2, r2 := testMQTTConnectRetryV5(t, &mqttV5ConnInfo{clientID: "sed",
			props: mqttV5ConnPropsSessionExpiry(30)}, o.MQTT.Host, o.MQTT.Port, 3)
		defer c2.Close()
		if sp, _, _ := testMQTTReadConnAckV5(t, r2); !sp {
			t.Fatal("expected session-present=true resuming a clean-start durable session")
		}
	})

	t.Run("disconnect overrides expiry to zero", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "seo", cleanStart: true,
			props: mqttV5ConnPropsSessionExpiry(30)}, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "se/o", opts: 1}})
		// A DISCONNECT lowering the interval to 0 ends the session at close.
		if _, err := testMQTTWrite(c, mqttV5DisconnectSessionExpiry(mqttReasonSuccess, 0)); err != nil {
			t.Fatalf("Error writing DISCONNECT: %v", err)
		}
		c.Close()
		// The broker must have PROCESSED the DISCONNECT, recording its override, before
		// the reconnect: two connections are read concurrently, and a takeover that samples
		// the session's connection before the override is recorded resumes it, since
		// nothing it can observe says the session ended. Waiting for the client to be gone
		// orders the reconnect after that connection's whole teardown. The takeover's
		// honoring of an override already recorded is
		// TestMQTTv5TakeoverHonorsBoundDisconnectExpiryZero.
		testMQTTExpectSessionClientGone(t, s, "seo")
		c2, r2 := testMQTTConnectRetryV5(t, &mqttV5ConnInfo{clientID: "seo"}, o.MQTT.Host, o.MQTT.Port, 3)
		defer c2.Close()
		if sp, _, _ := testMQTTReadConnAckV5(t, r2); sp {
			t.Fatal("expected session-present=false after DISCONNECT lowered expiry to 0")
		}
	})

	t.Run("disconnect cannot raise expiry from zero", func(t *testing.T) {
		// Spec5 [3.14.2.2.2]: raising a zero CONNECT interval on DISCONNECT is a
		// Protocol Error; we ignore the override and still end the session at close.
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "seg", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "se/g", opts: 1}})
		if _, err := testMQTTWrite(c, mqttV5DisconnectSessionExpiry(mqttReasonSuccess, 30)); err != nil {
			t.Fatalf("Error writing DISCONNECT: %v", err)
		}
		c.Close()
		c2, r2 := testMQTTConnectRetryV5(t, &mqttV5ConnInfo{clientID: "seg"}, o.MQTT.Host, o.MQTT.Port, 3)
		defer c2.Close()
		if sp, _, _ := testMQTTReadConnAckV5(t, r2); sp {
			t.Fatal("expected session-present=false: a 0->non-zero DISCONNECT override must be ignored")
		}
	})

	t.Run("will delay is capped by session expiry", func(t *testing.T) {
		cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sewsub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer cs.Close()
		testMQTTReadConnAckV5(t, rs)
		testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "se/will", opts: 0}})

		// Will Delay Interval 10s but Session Expiry Interval 1s: the Will must fire
		// when the session ends (~1s), not at 10s. Spec5 [3.1.3.2.2].
		will := &mqttWill{topic: []byte("se/will"), message: []byte("bye"), qos: 0}
		cw, rw := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sewill", cleanStart: true, will: will,
			willProps: mqttV5WillDelayProps(10), props: mqttV5ConnPropsSessionExpiry(1)}, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, rw)
		cw.Close()

		// Bound the wait well under the 10s Will Delay so an uncapped delay fails.
		if err := cs.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatalf("arming the read deadline: %v", err)
		}
		testMQTTReadPublishV5(t, rs, "se/will", []byte("bye"))
		if err := cs.SetReadDeadline(time.Time{}); err != nil {
			t.Fatalf("clearing the read deadline: %v", err)
		}
	})
}

// A reconnect that beats a late expiry timer to an overdue in-memory session
// must not resume it: the session is discarded, like on the record-restore
// path. Spec5 [3.1.2.11.2].
func TestMQTTv5SessionExpiryOverdueInMemoryResume(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// Auxiliary connected client to reach the account session manager.
	ca, ra := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "odraux", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer ca.Close()
	testMQTTReadConnAckV5(t, ra)

	// Durable v5 session with a subscription and a finite expiry.
	c1, r1 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "odr", props: mqttV5ConnPropsSessionExpiry(120)}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, r1)
	testMQTTSubV5(t, c1, r1, 1, []mqttV5SubFilter{{topic: "odr/t", opts: 1}})
	c1.Close()

	// Wait for the disconnect to be recorded, then simulate a late expiry
	// timer: backdate the deadline past due and drop the armed timer.
	asm := testMQTTGetAccountSessionManager(t, s, "odraux")
	idHash := getHash("odr")
	var sess *mqttSession
	checkFor(t, 2*time.Second, 15*time.Millisecond, func() error {
		asm.mu.RLock()
		sess = asm.sessByHash[idHash]
		asm.mu.RUnlock()
		if sess == nil {
			return fmt.Errorf("session not in memory")
		}
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if sess.disconnectedAt == 0 {
			return fmt.Errorf("disconnect not recorded yet")
		}
		return nil
	})
	sess.mu.Lock()
	sess.disconnectedAt = time.Now().Unix() - 500
	sess.mu.Unlock()
	asm.cancelSessionExpiry(idHash)

	// The reconnect must get a fresh session, not the overdue one.
	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "odr", props: mqttV5ConnPropsSessionExpiry(120)}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	sp, reason, _ := testMQTTReadConnAckV5(t, r2)
	if reason != mqttReasonSuccess {
		t.Fatalf("Expected successful CONNACK, got reason 0x%x", reason)
	}
	if sp {
		t.Fatal("Expected session-present=0 for an overdue session")
	}
}

// A session record left with DisconnectedAt=0 by an owner that crashed while
// the client was connected is stamped by the periodic sweep and expired, so a
// finite Session Expiry Interval is eventually honored.
func TestMQTTv5SessionExpiryOwnerCrashSweep(t *testing.T) {
	defer setMQTTSessionExpirySweepInterval(250 * time.Millisecond)()

	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// Start's initialization created the account session manager and started its sweeper.
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "crashaux", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	// Plant an orphaned record: finite expiry, never marked disconnected —
	// what a crash mid-connection leaves behind. The Origin deliberately does
	// not match this process: standalone node names are generated, so after a
	// real restart the crashed owner's name never matches, and the sweep must
	// still reclaim the record.
	nc, js := jsClientConnect(t, s)
	defer nc.Close()
	asm := testMQTTGetGlobalASM(t, s)
	testMQTTPlantSessionRecord(t, asm, "ghost", &mqttPersistedSession{Origin: "crashed-node", ExpiryInterval: 1})
	ghostSubj := mqttSessStreamSubjectPrefix + asm.domainTk + getHash("ghost")

	// The periodic sweep stamps the disconnect, arms the 1s deadline, and the
	// expiry deletes the record.
	checkFor(t, 10*time.Second, 100*time.Millisecond, func() error {
		if _, err := js.GetLastMsg(mqttSessStreamName, ghostSubj); err == nil {
			return fmt.Errorf("ghost session record still present")
		}
		return nil
	})
}

// testMQTTLoadSessionRecord loads and decodes the persisted session record for
// targetClientID via the account session manager reachable from liveClientID.
func testMQTTLoadSessionRecord(t testing.TB, s *Server, liveClientID, targetClientID string) (*mqttPersistedSession, uint64, bool) {
	t.Helper()
	c := testMQTTGetClient(t, s, liveClientID)
	asm := c.mqtt.asm
	smsg, err := asm.jsa.loadSessionMsg(asm.domainTk, getHash(targetClientID))
	if err != nil {
		if isErrorOtherThan(err, JSNoMessageFoundErr) {
			t.Fatalf("Error loading session record for %q: %v", targetClientID, err)
		}
		return nil, 0, false
	}
	ps := &mqttPersistedSession{}
	if err := json.Unmarshal(smsg.Data, ps); err != nil {
		t.Fatalf("Error decoding session record for %q: %v", targetClientID, err)
	}
	return ps, smsg.Sequence, true
}

// testMQTTSessionDurables returns the durable consumer names recorded in a
// persisted session's Cons map.
func testMQTTSessionDurables(ps *mqttPersistedSession) []string {
	var out []string
	for _, cc := range ps.Cons {
		if cc != nil && cc.Durable != "" {
			out = append(out, cc.Durable)
		}
	}
	return out
}

// testMQTTConsumerExists reports whether a durable consumer is present on the
// $MQTT_msgs stream, queried via the account session manager reachable from
// liveClientID.
func testMQTTConsumerExists(t testing.TB, s *Server, liveClientID, durable string) bool {
	t.Helper()
	c := testMQTTGetClient(t, s, liveClientID)
	asm := c.mqtt.asm
	cons, err := asm.jsa.consumerList(mqttStreamName)
	if err != nil {
		t.Fatalf("Error listing consumers: %v", err)
	}
	for _, ci := range cons {
		if ci.Name == durable {
			return true
		}
	}
	return false
}

// A surviving replica must clean up a remotely disconnected finite-expiry session
// near its original deadline when the broker that accepted the disconnect exits,
// instead of leaving the record and its durable consumers until the 15-minute
// periodic sweep. The disconnecting broker's session-persist ack is observed by a
// replica that owns no local session, which reconciles a local expiry timer from
// the authoritative persisted deadline. Spec5 [3.1.2.11.2].
func TestMQTTv5SessionExpiryCrossReplicaHandoff(t *testing.T) {
	t.Parallel()
	oA := testMQTTDefaultOptionsV5()
	sA := testMQTTRunServer(t, oA)
	sB, oB := runSharedReplica(t, oA)
	// B owns the shared embedded NATS teardown (deferred first, so LIFO runs it
	// last). A is stopped intentionally mid-test; this defensive defer idempotently
	// drains A on any early failure so it cannot leak, and — deferred after B's —
	// runs before B tears the shared NATS down. Waiting on the channel (not the
	// bounded Shutdown) blocks until A's drain completes.
	defer testMQTTShutdownServer(sB)
	defer func() { <-sA.BeginShutdown() }()

	// A probe on each broker, in the same (default) account, so each account session
	// manager exists and B's session-persist reply subscription is observing before A
	// writes the disconnect record.
	cpA, rpA := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "xraprobe", cleanStart: true}, oA.MQTT.Host, oA.MQTT.Port)
	defer cpA.Close()
	testMQTTReadConnAckV5(t, rpA)
	cpB, rpB := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "xrbprobe", cleanStart: true}, oB.MQTT.Host, oB.MQTT.Port)
	defer cpB.Close()
	testMQTTReadConnAckV5(t, rpB)

	const target = "xrhandoff"
	const expiry = uint32(5) // seconds: long enough to stop A before the deadline

	// Connect the expiring client to A and subscribe at QoS 1 so the session owns a
	// durable consumer whose removal can be asserted independently of the record.
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: target, cleanStart: true,
		props: mqttV5ConnPropsSessionExpiry(expiry)}, oA.MQTT.Host, oA.MQTT.Port)
	testMQTTReadConnAckV5(t, r)
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "xr/handoff", opts: 1}})

	// Capture the connected record's sequence and durable name (read via the shared
	// JetStream through A's probe) before closing the client.
	connPS, connSeq, ok := testMQTTLoadSessionRecord(t, sA, "xraprobe", target)
	if !ok {
		t.Fatalf("expected a connected session record for %q", target)
	}
	durables := testMQTTSessionDurables(connPS)
	if len(durables) != 1 {
		t.Fatalf("expected exactly one QoS1 durable consumer, Cons=%v", connPS.Cons)
	}
	durable := durables[0]
	c.Close()

	// Wait until the authoritative persisted record shows the finite disconnect at a
	// newer sequence than the connected record.
	var deadline time.Time
	checkFor(t, testMQTTTimeout, 15*time.Millisecond, func() error {
		ps, seq, ok := testMQTTLoadSessionRecord(t, sB, "xrbprobe", target)
		if !ok {
			return fmt.Errorf("session record for %q not found yet", target)
		}
		if ps.DisconnectedAt == 0 {
			return fmt.Errorf("record not yet marked disconnected")
		}
		if ps.ExpiryInterval != expiry {
			return fmt.Errorf("expected ExpiryInterval=%d, got %d", expiry, ps.ExpiryInterval)
		}
		if seq <= connSeq {
			return fmt.Errorf("expected a disconnect sequence newer than the connected %d, got %d", connSeq, seq)
		}
		deadline = time.Unix(ps.DisconnectedAt+int64(ps.ExpiryInterval), 0)
		return nil
	})

	// A armed its own timer, and B reconciled and armed its own from the observed
	// remote disconnect. The B-armed checkpoint is part of the regression contract:
	// it proves the handoff happened, not some unrelated cleanup path.
	checkFor(t, testMQTTTimeout, 15*time.Millisecond, func() error {
		if !testMQTTHasPendingExpiry(t, sA, "xraprobe", target) {
			return fmt.Errorf("expected A to arm a pending expiry for %q", target)
		}
		if !testMQTTHasPendingExpiry(t, sB, "xrbprobe", target) {
			return fmt.Errorf("expected B to reconcile and arm a pending expiry for %q", target)
		}
		return nil
	})

	// Before the deadline the record and durable consumer must still exist.
	if time.Now().After(deadline) {
		t.Fatalf("test too slow: deadline %v already passed before stopping A", deadline)
	}
	if !testMQTTSessionRecordExists(t, sB, "xrbprobe", target) {
		t.Fatal("expected the session record to still exist before the deadline")
	}
	if !testMQTTConsumerExists(t, sB, "xrbprobe", durable) {
		t.Fatalf("expected the durable consumer %q to still exist before the deadline", durable)
	}

	// Stop only broker A (its MQTT layer), well before the deadline. Waiting on the
	// channel guarantees A's shutdown lifecycle completed — pendingExpiries nilled and
	// A's timers stopped — so A cannot perform the cleanup. The shared NATS and B stay
	// up.
	<-sA.BeginShutdown()

	// B still holds its own pending expiry after A has fully stopped: the handoff does
	// not depend on A staying up.
	if !testMQTTHasPendingExpiry(t, sB, "xrbprobe", target) {
		t.Fatal("expected B to retain its pending expiry after A stopped")
	}

	// Near the deadline, B deletes the record and the durable consumer, and removes
	// its pending expiry entry after the timer fires. Bound the wait to a few seconds
	// past the finite deadline and far below the 15-minute sweep, so a pass proves the
	// handoff and not a sweep.
	waitBudget := time.Until(deadline) + 3*time.Second
	start := time.Now()
	checkFor(t, waitBudget, 25*time.Millisecond, func() error {
		if testMQTTSessionRecordExists(t, sB, "xrbprobe", target) {
			return fmt.Errorf("session record still present %v after close (deadline %v)", time.Since(start), deadline)
		}
		if testMQTTConsumerExists(t, sB, "xrbprobe", durable) {
			return fmt.Errorf("durable consumer %q still present %v after close (deadline %v)", durable, time.Since(start), deadline)
		}
		if testMQTTHasPendingExpiry(t, sB, "xrbprobe", target) {
			return fmt.Errorf("B still has a pending expiry entry after the timer should have fired")
		}
		return nil
	})
}

// testMQTTPlantSessionRecord stores a persisted session record for id via a raw
// JetStream client and returns its stream sequence, so the reconciliation unit
// tests can drive reconcileRemoteSessionExpiry against known record generations.
func testMQTTPlantSessionRecord(t testing.TB, asm *mqttAccountSessionManager, id string, ps *mqttPersistedSession) uint64 {
	t.Helper()
	ps.ID = id
	// Every record is written by an acceptance, which creates or advances its authority
	// (issue #133): a client this fixture plants for first gets one, so the record's generation
	// is one its lifecycle allocated and serves. A fixture that cares sets its own and keeps it.
	al := asm.jsa.loadOutboundAuthority(id, asm.sessStreamEpoch)
	if al.status == mqttOutboundAbsent {
		txn := mqttNewInflightNonce()
		testAcceptAndBindAs(t, &asm.jsa, asm.domainTk, id, asm.sessStreamEpoch, txn, _EMPTY_, mqttNewInflightNonce(),
			false, mqttClosingTargets{}, false)
		al = asm.jsa.loadOutboundAuthority(id, asm.sessStreamEpoch)
	}
	if ps.Gen == _EMPTY_ && al.rec != nil {
		ps.Gen = al.rec.Gen
	}
	// Same rule for the record's own IDENTITY: every save stamps one at the store
	// boundary, and a teardown of a record that carries none fails closed, because
	// nothing can name the record its deletion would retire. A fixture that cares about
	// lineage sets its own and keeps it.
	if ps.WID == _EMPTY_ {
		ps.WID = mqttNewRecordWID()
	}
	b, err := json.Marshal(ps)
	if err != nil {
		t.Fatalf("marshal session record: %v", err)
	}
	ack, err := asm.jsa.storeMsg(mqttSessStreamSubjectPrefix+asm.domainTk+getHash(id), 0, b)
	if err != nil {
		t.Fatalf("plant session record for %q: %v", id, err)
	}
	return ack.Sequence
}

// testMQTTSuppressRecordWatch stops the session-record watch from observing records
// this test PLANTS.
//
// The watch reads the session stream itself, so unlike the JSA-reply channel it
// replaced it delivers every record a fixture writes — which for a client hash with
// no resident session spawns an expiry-reconcile worker of its own, racing the
// workers these tests start deliberately and sharing their watermark entry. The
// tests below are about what ONE worker decides, so the channel is suppressed and
// every worker they observe is one they started.
func testMQTTSuppressRecordWatch(t testing.TB, asm *mqttAccountSessionManager) {
	t.Helper()
	asm.mu.Lock()
	asm.testSessPersistDrop = func(string) bool { return true }
	asm.mu.Unlock()
}

// testMQTTRunReconcile mirrors deliverSessionRecordObservation's synchronous bookkeeping
// (register/advance the per-client watermark and increment inFlight) and returns
// the shared *sessionReconcileState plus a runner that executes the worker to
// completion. Registering several workers before running any lets a test drive a
// deterministic worker-completion order.
func testMQTTRunReconcile(t testing.TB, asm *mqttAccountSessionManager, s *Server, idHash string, observedSeq uint64) (*sessionReconcileState, func()) {
	t.Helper()
	asm.mu.Lock()
	st := asm.reconcileWM[idHash]
	if st == nil {
		st = &sessionReconcileState{}
		asm.reconcileWM[idHash] = st
	}
	if observedSeq > st.latest {
		st.latest = observedSeq
	}
	st.inFlight++
	asm.mu.Unlock()
	return st, func() { asm.reconcileRemoteSessionExpiry(s, idHash, observedSeq, st) }
}

// testMQTTStartParkedReconcile registers a reconcile worker (mirroring the
// callback's synchronous watermark/inFlight bookkeeping) and starts it on a
// goroutine that parks at the load/decision seam — after it has loaded its
// snapshot of the CURRENT record, before it takes as.mu to decide. This lets a
// test give the stale worker a genuinely older snapshot than a newer worker (or a
// local reconnect) that runs while it is parked. The returned release closes the
// seam; done closes when the worker returns. The pause hook is cleared once this
// worker is parked, so any worker started afterward does not park.
//
// Callers must arm testMQTTSuppressRecordWatch first when they PLANT the record: a
// planted record is a real $MQTT_sess write and the watch spawns a reconcile worker
// of its own for the same client, which would reach this seam too. The park below is
// idempotent so that a caller who forgets fails its own assertions instead of
// panicking the whole binary on a double close — a foreign park is held and released
// with ours, carrying the same observation and therefore the same decision.
func testMQTTStartParkedReconcile(t testing.TB, asm *mqttAccountSessionManager, s *Server, idHash string, observedSeq uint64) (release, done chan struct{}) {
	t.Helper()
	loaded := make(chan struct{})
	release = make(chan struct{})
	done = make(chan struct{})
	var once sync.Once
	asm.mu.Lock()
	asm.testReconcilePause = func(string) {
		once.Do(func() { close(loaded) })
		<-release
	}
	asm.mu.Unlock()
	_, run := testMQTTRunReconcile(t, asm, s, idHash, observedSeq)
	go func() { defer close(done); run() }()
	<-loaded
	// The parked worker already captured its pause closure; clear the hook so the
	// newer worker (or later run) does not park too.
	asm.mu.Lock()
	asm.testReconcilePause = nil
	asm.mu.Unlock()
	return release, done
}

func testMQTTPendingExpiryTimer(asm *mqttAccountSessionManager, idHash string) *time.Timer {
	asm.mu.Lock()
	defer asm.mu.Unlock()
	// The entry carries its install token beside the timer since issue #40 unit 1; what
	// this helper's callers ask about is the timer.
	return asm.pendingExpiries[idHash].timer
}

func testMQTTReconcileEntryPresent(asm *mqttAccountSessionManager, idHash string) bool {
	asm.mu.Lock()
	defer asm.mu.Unlock()
	_, ok := asm.reconcileWM[idHash]
	return ok
}

// A replica observing a remote session persist for a client it does not own
// locally reconciles its local expiry timer from the authoritative record.
func TestMQTTv5RemoteExpiryReconcileDecision(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "recprobe", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	asm := testMQTTGetClient(t, s, "recprobe").mqtt.asm
	testMQTTSuppressRecordWatch(t, asm)

	nc, js := jsClientConnect(t, s)
	defer nc.Close()
	now := time.Now().Unix()

	t.Run("finite arms", func(t *testing.T) {
		id := "recfinite"
		h := getHash(id)
		seq := testMQTTPlantSessionRecord(t, asm, id, &mqttPersistedSession{DisconnectedAt: now, ExpiryInterval: 100})
		_, run := testMQTTRunReconcile(t, asm, s, h, seq)
		run()
		if testMQTTPendingExpiryTimer(asm, h) == nil {
			t.Fatal("expected a pending expiry timer to be armed from the finite record")
		}
		if testMQTTReconcileEntryPresent(asm, h) {
			t.Fatal("expected the reconcile watermark entry to be pruned once the worker completed")
		}
	})

	t.Run("connected cancels", func(t *testing.T) {
		id := "recconn"
		h := getHash(id)
		asm.scheduleSessionExpiry(s, h, time.Hour) // a stale (sweep-armed) timer
		if testMQTTPendingExpiryTimer(asm, h) == nil {
			t.Fatal("precondition: expected a pre-armed timer")
		}
		seq := testMQTTPlantSessionRecord(t, asm, id, &mqttPersistedSession{DisconnectedAt: 0})
		_, run := testMQTTRunReconcile(t, asm, s, h, seq)
		run()
		if testMQTTPendingExpiryTimer(asm, h) != nil {
			t.Fatal("expected the connected record to cancel the stale expiry timer")
		}
	})

	for _, tc := range []struct {
		name   string
		expiry uint32
	}{
		{"zero expiry no arm", 0},
		{"never expire no arm", mqttSessionNeverExpire},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := "rec" + tc.name
			h := getHash(id)
			seq := testMQTTPlantSessionRecord(t, asm, id, &mqttPersistedSession{DisconnectedAt: now, ExpiryInterval: tc.expiry})
			_, run := testMQTTRunReconcile(t, asm, s, h, seq)
			run()
			if testMQTTPendingExpiryTimer(asm, h) != nil {
				t.Fatalf("expected no timer armed for expiry=%d", tc.expiry)
			}
		})
	}

	t.Run("older than observed no-op", func(t *testing.T) {
		id := "recold"
		h := getHash(id)
		seq := testMQTTPlantSessionRecord(t, asm, id, &mqttPersistedSession{DisconnectedAt: now, ExpiryInterval: 100})
		// Observe a sequence newer than the record: the worker must not arm from a
		// snapshot that cannot include the write it observed.
		_, run := testMQTTRunReconcile(t, asm, s, h, seq+50)
		run()
		if testMQTTPendingExpiryTimer(asm, h) != nil {
			t.Fatal("expected no timer armed from a record older than the observed sequence")
		}
		if testMQTTReconcileEntryPresent(asm, h) {
			t.Fatal("expected the watermark entry pruned even on the defensive no-op path")
		}
	})

	t.Run("already due cleans up via record path", func(t *testing.T) {
		id := "recdue"
		h := getHash(id)
		subj := mqttSessStreamSubjectPrefix + asm.domainTk + h
		seq := testMQTTPlantSessionRecord(t, asm, id, &mqttPersistedSession{DisconnectedAt: now - 100, ExpiryInterval: 1})
		_, run := testMQTTRunReconcile(t, asm, s, h, seq)
		run()
		// The already-due path arms a 0-delay timer that fires into the record-based
		// cleanup, deleting the record.
		checkFor(t, testMQTTTimeout, 15*time.Millisecond, func() error {
			if _, err := js.GetLastMsg(mqttSessStreamName, subj); err == nil {
				return fmt.Errorf("expected the overdue record to be deleted")
			}
			return nil
		})
	})
}

// Reconciliation workers for the same client ID must apply in observation order
// even when they complete out of order, and their ordering state must be pruned
// only when no worker is in flight.
func TestMQTTv5RemoteExpiryReconcileOrdering(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "ordprobe", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	asm := testMQTTGetClient(t, s, "ordprobe").mqtt.asm
	testMQTTSuppressRecordWatch(t, asm)

	nc, _ := jsClientConnect(t, s)
	defer nc.Close()
	now := time.Now().Unix()

	// Each reversed sub-case parks a stale worker AFTER it loads a genuinely older
	// snapshot, then plants the newer record and runs the newer worker to install the
	// authoritative timer, then releases the stale worker. Its own inFlight keeps the
	// watermark entry alive while parked, and the watermark rejects its (older)
	// decision on resume, so the newer timer survives unchanged.
	t.Run("stale connected snapshot cannot cancel newer finite timer", func(t *testing.T) {
		id := "ordcancel"
		h := getHash(id)
		// Old snapshot: connected (its decision would be cancel-the-timer).
		seqOld := testMQTTPlantSessionRecord(t, asm, id, &mqttPersistedSession{DisconnectedAt: 0})
		release, done := testMQTTStartParkedReconcile(t, asm, s, h, seqOld)
		if !testMQTTReconcileEntryPresent(asm, h) {
			t.Fatal("expected the parked stale worker's watermark entry to be present (inFlight keeps it alive)")
		}
		// Newer generation: a finite disconnect. Its worker arms the authoritative timer.
		seqNew := testMQTTPlantSessionRecord(t, asm, id, &mqttPersistedSession{DisconnectedAt: now, ExpiryInterval: 100})
		_, runNew := testMQTTRunReconcile(t, asm, s, h, seqNew)
		runNew()
		armed := testMQTTPendingExpiryTimer(asm, h)
		if armed == nil {
			t.Fatal("expected the newer finite worker to arm a timer")
		}
		// Release the stale worker; its connected snapshot must NOT cancel the timer.
		close(release)
		<-done
		if got := testMQTTPendingExpiryTimer(asm, h); got == nil {
			t.Fatal("stale connected snapshot wrongly cancelled the newer finite timer")
		} else if got != armed {
			t.Fatal("stale worker wrongly replaced the newer finite timer")
		}
		if testMQTTReconcileEntryPresent(asm, h) {
			t.Fatal("expected the watermark entry pruned once all workers completed")
		}
	})

	t.Run("stale longer-deadline snapshot cannot replace newer shorter timer", func(t *testing.T) {
		id := "ordreplace"
		h := getHash(id)
		// Old snapshot: a long finite deadline (its decision would re-arm long).
		seqOld := testMQTTPlantSessionRecord(t, asm, id, &mqttPersistedSession{DisconnectedAt: now, ExpiryInterval: 100000})
		release, done := testMQTTStartParkedReconcile(t, asm, s, h, seqOld)
		if !testMQTTReconcileEntryPresent(asm, h) {
			t.Fatal("expected the parked stale worker's watermark entry to be present (inFlight keeps it alive)")
		}
		// Newer generation: a shorter finite deadline. Its worker arms the authoritative timer.
		seqNew := testMQTTPlantSessionRecord(t, asm, id, &mqttPersistedSession{DisconnectedAt: now, ExpiryInterval: 100})
		_, runNew := testMQTTRunReconcile(t, asm, s, h, seqNew)
		runNew()
		armed := testMQTTPendingExpiryTimer(asm, h)
		if armed == nil {
			t.Fatal("expected the newer shorter-deadline worker to arm a timer")
		}
		// Release the stale worker; its longer-deadline snapshot must NOT replace the
		// shorter timer (exact pointer identity proves no replacement).
		close(release)
		<-done
		if got := testMQTTPendingExpiryTimer(asm, h); got != armed {
			t.Fatal("stale longer-deadline snapshot wrongly replaced the newer shorter timer")
		}
		if testMQTTReconcileEntryPresent(asm, h) {
			t.Fatal("expected the watermark entry pruned once all workers completed")
		}
	})

	t.Run("shutdown prevents installing a timer", func(t *testing.T) {
		id := "ordshutdown"
		h := getHash(id)
		seq := testMQTTPlantSessionRecord(t, asm, id, &mqttPersistedSession{DisconnectedAt: now, ExpiryInterval: 100})
		st, run := testMQTTRunReconcile(t, asm, s, h, seq)
		// Simulate the account-manager teardown (nil pendingExpiries) for the duration
		// of this worker, then restore it.
		asm.mu.Lock()
		saved := asm.pendingExpiries
		asm.pendingExpiries = nil
		asm.mu.Unlock()
		run()
		asm.mu.Lock()
		armed := asm.pendingExpiries // still nil: nothing installed
		asm.pendingExpiries = saved
		inFlight := st.inFlight
		asm.mu.Unlock()
		if armed != nil {
			t.Fatal("expected no timer installed during shutdown")
		}
		if inFlight != 0 {
			t.Fatalf("expected inFlight decremented to 0, got %d", inFlight)
		}
	})
}

// A reconciliation worker that loaded an older remote disconnect must not clean up
// a session that a local reconnect + finite re-disconnect subsequently created,
// even though the worker's snapshot is disconnected and its stream sequence equals
// the worker's observation. The in-memory expiry path does not re-validate the
// deadline, so correctness here comes from the ownership guard, not the fire-time
// re-read. The newer local timer must survive unchanged. Spec5 [3.1.2.11.2].
func TestMQTTv5RemoteExpiryReconcileLocalReconnectRace(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "lrprobe", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	asm := testMQTTGetClient(t, s, "lrprobe").mqtt.asm
	testMQTTSuppressRecordWatch(t, asm)

	nc, _ := jsClientConnect(t, s)
	defer nc.Close()
	now := time.Now().Unix()

	id := "lrtarget"
	h := getHash(id)
	// A remote disconnect record this replica does not own locally (finite, not due).
	seqOld := testMQTTPlantSessionRecord(t, asm, id, &mqttPersistedSession{DisconnectedAt: now, ExpiryInterval: 100})

	// Park a stale worker holding that old disconnected snapshot (loaded before the
	// local session appears).
	release, done := testMQTTStartParkedReconcile(t, asm, s, h, seqOld)
	if !testMQTTReconcileEntryPresent(asm, h) {
		t.Fatal("expected the parked worker's watermark entry present (inFlight keeps it alive)")
	}

	// A local session now appears: the client reconnects (resuming the record) and
	// re-disconnects with a finite expiry, arming a NEW local timer that owns the
	// deadline.
	c, r := testMQTTConnectRetryV5(t, &mqttV5ConnInfo{clientID: id, props: mqttV5ConnPropsSessionExpiry(100)}, o.MQTT.Host, o.MQTT.Port, 3)
	testMQTTReadConnAckV5(t, r)
	c.Close()
	var localTimer *time.Timer
	checkFor(t, testMQTTTimeout, 15*time.Millisecond, func() error {
		localTimer = testMQTTPendingExpiryTimer(asm, h)
		if localTimer == nil {
			return fmt.Errorf("expected the local re-disconnect to arm a timer")
		}
		return nil
	})
	asm.mu.RLock()
	_, inMem := asm.sessByHash[h]
	asm.mu.RUnlock()
	if !inMem {
		t.Fatal("precondition: expected the re-disconnected session to remain in memory")
	}

	// Release the stale worker: the ownership guard must leave the newer local timer
	// untouched (pointer identity proves neither cancel nor replace).
	close(release)
	<-done
	if got := testMQTTPendingExpiryTimer(asm, h); got != localTimer {
		t.Fatal("stale worker wrongly cancelled or replaced the newer local session's timer")
	}
	// The entry is RETAINED here, and that is the session-record watch's lifecycle
	// rather than a leak: the local reconnect made this client resident again, and a
	// resident session is exactly who an undecided eviction trigger would be about.
	// Pruning on "no worker in flight" alone is what used to discard a refused
	// eviction's trigger permanently. This test asserted the prune before that
	// change; it now asserts the rule that replaced it — retained while resident,
	// pruned once the session leaves the maps.
	if !testMQTTReconcileEntryPresent(asm, h) {
		t.Fatal("expected the watermark entry to survive while the reconnected session is resident")
	}
	asm.mu.RLock()
	resident := asm.sessByHash[h]
	asm.mu.RUnlock()
	if resident != nil {
		asm.removeSession(resident, true)
	}
	if testMQTTReconcileEntryPresent(asm, h) {
		t.Fatal("expected the watermark entry pruned once the session left the maps")
	}
}

// ---- v5 Subscription Identifier ----

// mqttV5SubIDProps builds a SUBSCRIBE properties block carrying a single
// Subscription Identifier.
func mqttV5SubIDProps(id int) []byte {
	body := newMQTTWriter(0)
	body.WriteByte(mqttPropSubscriptionID)
	body.WriteVarInt(id)
	return mqttMakePropsBlock(body.Bytes())
}

// testMQTTCheckSubID asserts the delivered properties carry exactly the given
// Subscription Identifier; id == 0 asserts none.
func testMQTTCheckSubID(t testing.TB, p *mqttProperties, id int) {
	t.Helper()
	var got []int
	if p != nil {
		got = p.subIDs
	}
	if id == 0 {
		if len(got) != 0 {
			t.Fatalf("Expected no subscription identifier, got %v", got)
		}
		return
	}
	if len(got) != 1 || got[0] != id {
		t.Fatalf("Expected subscription identifier [%d], got %v", id, got)
	}
}

// testMQTTReadPubV5Packet reads a delivered v5 PUBLISH without acknowledging it.
func testMQTTReadPubV5Packet(t testing.TB, r *mqttReader) (byte, string, []byte, uint16, *mqttProperties) {
	t.Helper()
	b, pl := testMQTTReadPacket(t, r)
	if pt := b & mqttPacketMask; pt != mqttPacketPub {
		t.Fatalf("Expected PUBLISH (%x), got %x", mqttPacketPub, pt)
	}
	start := r.pos
	qos := mqttGetQoS(b & mqttPacketFlagMask)
	topic, err := r.readBytes("topic", false)
	if err != nil {
		t.Fatalf("Error reading topic: %v", err)
	}
	var pi uint16
	if qos > 0 {
		if pi, err = r.readUint16("pi"); err != nil {
			t.Fatalf("Error reading pi: %v", err)
		}
	}
	props, err := r.readProperties(mqttPropsContextPubOut)
	if err != nil {
		t.Fatalf("Error reading PUBLISH properties: %v", err)
	}
	payloadLen := pl - (r.pos - start)
	if payloadLen < 0 || r.pos+payloadLen > len(r.buf) {
		t.Fatalf("Invalid payload length %d", payloadLen)
	}
	payload := append([]byte(nil), r.buf[r.pos:r.pos+payloadLen]...)
	r.pos += payloadLen
	return b, string(topic), payload, pi, props
}

// testMQTTReadPubV5Raw reads a delivered v5 PUBLISH, validates topic/payload,
// and returns its first byte (for the DUP/RETAIN flags), packet id, and parsed
// properties without acking (so a QoS1 redelivery can be observed).
func testMQTTReadPubV5Raw(t testing.TB, r *mqttReader, expTopic string, expPayload []byte) (byte, uint16, *mqttProperties) {
	t.Helper()
	b, topic, payload, pi, props := testMQTTReadPubV5Packet(t, r)
	if topic != expTopic {
		t.Fatalf("Expected topic %q, got %q", expTopic, topic)
	}
	if string(payload) != string(expPayload) {
		t.Fatalf("Expected payload %q, got %q", expPayload, payload)
	}
	return b, pi, props
}

// A Subscription Identifier is injected into every PUBLISH delivered because of
// the subscription that carries it, across QoS0 and QoS1 delivery. Spec5
// [3.8.2.1.2].
func TestMQTTv5SubscriptionIdentifier(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	newPub := func(id string) (net.Conn, *mqttReader) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, r)
		return c, r
	}

	t.Run("QoS0", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sid0", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5Props(t, c, r, 1, mqttV5SubIDProps(42), []mqttV5SubFilter{{topic: "sid0/t", opts: 0}})

		// Control subscriber without an identifier gets none.
		cc, rc := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sid0-ctl", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer cc.Close()
		testMQTTReadConnAckV5(t, rc)
		testMQTTSubV5(t, cc, rc, 1, []mqttV5SubFilter{{topic: "sid0/t", opts: 0}})

		p, rp := newPub("sid0-pub")
		defer p.Close()
		testMQTTPubV5Props(t, p, rp, 0, false, 0, "sid0/t", []byte("m"), nil)

		testMQTTCheckSubID(t, testMQTTReadPubV5Props(t, c, r, "sid0/t", []byte("m")), 42)
		testMQTTCheckSubID(t, testMQTTReadPubV5Props(t, cc, rc, "sid0/t", []byte("m")), 0)
	})

	t.Run("QoS1", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sid1", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5Props(t, c, r, 1, mqttV5SubIDProps(7), []mqttV5SubFilter{{topic: "sid1/t", opts: 1}})

		p, rp := newPub("sid1-pub")
		defer p.Close()
		testMQTTPubV5Props(t, p, rp, 1, false, 1, "sid1/t", []byte("m"), nil)

		testMQTTCheckSubID(t, testMQTTReadPubV5Props(t, c, r, "sid1/t", []byte("m")), 7)
	})

	// A single SUBSCRIBE identifier applies to every filter in the packet.
	t.Run("applies to all filters", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sid-multi", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5Props(t, c, r, 1, mqttV5SubIDProps(15),
			[]mqttV5SubFilter{{topic: "sidm/a", opts: 0}, {topic: "sidm/b", opts: 0}})

		p, rp := newPub("sid-multi-pub")
		defer p.Close()
		testMQTTPubV5Props(t, p, rp, 0, false, 0, "sidm/a", []byte("a"), nil)
		testMQTTPubV5Props(t, p, rp, 0, false, 0, "sidm/b", []byte("b"), nil)

		want := map[string]string{"sidm/a": "a", "sidm/b": "b"}
		for i := 0; i < 2; i++ {
			_, topic, payload, _, props := testMQTTReadPubV5Packet(t, r)
			expPayload, ok := want[topic]
			if !ok {
				t.Fatalf("Unexpected topic %q", topic)
			}
			if string(payload) != expPayload {
				t.Fatalf("Topic %q: expected payload %q, got %q", topic, expPayload, payload)
			}
			testMQTTCheckSubID(t, props, 15)
			delete(want, topic)
		}
	})

	// The identifier coexists with properties forwarded from the publisher.
	t.Run("with forwarded props", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sid-fwd", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5Props(t, c, r, 1, mqttV5SubIDProps(11), []mqttV5SubFilter{{topic: "sidf/t", opts: 1}})

		p, rp := newPub("sid-fwd-pub")
		defer p.Close()
		testMQTTPubV5Props(t, p, rp, 1, false, 1, "sidf/t", []byte("m"), testMQTTv5PubPropsBlock())

		props := testMQTTReadPubV5Props(t, c, r, "sidf/t", []byte("m"))
		testMQTTCheckFwdProps(t, props)
		testMQTTCheckSubID(t, props, 11)
	})

	// A '#' subscription delivers at the parent level through a companion sub; the
	// identifier must reach both.
	t.Run("level-up companion sub", func(t *testing.T) {
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sid-lvl", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5Props(t, c, r, 1, mqttV5SubIDProps(33), []mqttV5SubFilter{{topic: "lvl/#", opts: 0}})

		p, rp := newPub("sid-lvl-pub")
		defer p.Close()
		testMQTTPubV5Props(t, p, rp, 0, false, 0, "lvl", []byte("parent"), nil)
		testMQTTPubV5Props(t, p, rp, 0, false, 0, "lvl/child", []byte("child"), nil)

		want := map[string]string{"lvl": "parent", "lvl/child": "child"}
		for i := 0; i < 2; i++ {
			_, topic, payload, _, props := testMQTTReadPubV5Packet(t, r)
			expPayload, ok := want[topic]
			if !ok {
				t.Fatalf("Unexpected topic %q", topic)
			}
			if string(payload) != expPayload {
				t.Fatalf("Topic %q: expected payload %q, got %q", topic, expPayload, payload)
			}
			testMQTTCheckSubID(t, props, 33)
			delete(want, topic)
		}
	})
}

// A retained message replayed to a new subscription carries the subscription's
// identifier, and the Message Expiry rewrite composes with the injection. Spec5
// [3.8.2.1.2], [3.3.2.3.3].
func TestMQTTv5SubscriptionIdentifierRetained(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	t.Run("plain", func(t *testing.T) {
		p, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sidret-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer p.Close()
		testMQTTReadConnAckV5(t, rp)
		testMQTTPubV5Props(t, p, rp, 1, true, 1, "sidret/t", []byte("ret"), nil)

		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sidret-sub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5Props(t, c, r, 1, mqttV5SubIDProps(9), []mqttV5SubFilter{{topic: "sidret/t", opts: 1}})

		b, _, props := testMQTTReadPubV5Raw(t, r, "sidret/t", []byte("ret"))
		if b&mqttPubFlagRetain == 0 {
			t.Fatal("retained replay must set RETAIN")
		}
		testMQTTCheckSubID(t, props, 9)
	})

	// The identifier injection composes with the Message Expiry rewrite the
	// retained path applies (the two touch the same properties block).
	t.Run("with message expiry", func(t *testing.T) {
		expBody := newMQTTWriter(0)
		expBody.WriteByte(mqttPropMessageExpiry)
		expBody.WriteUint32(3600)
		p, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sidrete-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer p.Close()
		testMQTTReadConnAckV5(t, rp)
		testMQTTPubV5Props(t, p, rp, 1, true, 1, "sidrete/t", []byte("ret"), mqttMakePropsBlock(expBody.Bytes()))

		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sidrete-sub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer c.Close()
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5Props(t, c, r, 1, mqttV5SubIDProps(19), []mqttV5SubFilter{{topic: "sidrete/t", opts: 1}})

		_, _, props := testMQTTReadPubV5Raw(t, r, "sidrete/t", []byte("ret"))
		testMQTTCheckSubID(t, props, 19)
		if !props.present[mqttPropMessageExpiry] || props.messageExpiry == 0 || props.messageExpiry > 3600 {
			t.Fatalf("expected a reduced non-zero message expiry, got present=%v val=%d",
				props.present[mqttPropMessageExpiry], props.messageExpiry)
		}
	})
}

// Overlapping subscriptions are not coalesced: a topic matching two filters, each
// with its own identifier, yields one PUBLISH per subscription carrying that
// subscription's identifier. Spec5 [3.8.2.1.2].
func TestMQTTv5SubscriptionIdentifierOverlapping(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sid-ov", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)
	testMQTTSubV5Props(t, c, r, 1, mqttV5SubIDProps(5), []mqttV5SubFilter{{topic: "ov/+", opts: 0}})
	testMQTTSubV5Props(t, c, r, 2, mqttV5SubIDProps(9), []mqttV5SubFilter{{topic: "ov/topic", opts: 0}})

	p, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sid-ov-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer p.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, p, rp, 0, false, 0, "ov/topic", []byte("m"), nil)

	// Two PUBLISHes arrive (one per matching subscription); order is not defined.
	seen := map[int]bool{}
	for i := 0; i < 2; i++ {
		_, _, props := testMQTTReadPubV5Raw(t, r, "ov/topic", []byte("m"))
		if props == nil || len(props.subIDs) != 1 {
			t.Fatalf("Expected exactly one subscription identifier per delivery, got %v", props)
		}
		seen[props.subIDs[0]] = true
	}
	if !seen[5] || !seen[9] {
		t.Fatalf("Expected deliveries carrying identifiers 5 and 9, got %v", seen)
	}
}

// A re-SUBSCRIBE to the same filter replaces its identifier; re-subscribing with
// no identifier clears it. Spec5 [3.8.2.1.2], [MQTT-3.8.4-3].
func TestMQTTv5ResubscribeReplacesSubscriptionID(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sid-re", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	p, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sid-re-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer p.Close()
	testMQTTReadConnAckV5(t, rp)

	pubAndCheck := func(pi uint16, props []byte, expID int) {
		testMQTTSubV5Props(t, c, r, pi, props, []mqttV5SubFilter{{topic: "sidre/t", opts: 0}})
		testMQTTPubV5Props(t, p, rp, 0, false, 0, "sidre/t", []byte("m"), nil)
		testMQTTCheckSubID(t, testMQTTReadPubV5Props(t, c, r, "sidre/t", []byte("m")), expID)
	}

	pubAndCheck(1, mqttV5SubIDProps(1), 1) // initial identifier
	pubAndCheck(2, mqttV5SubIDProps(2), 2) // replaced
	pubAndCheck(3, nil, 0)                 // re-subscribe with no identifier clears it
}

// A Subscription Identifier survives a persistent session's reconnect, for both a
// fresh publish and the redelivery of an unacked QoS1 message. Spec5 [3.8.2.1.2].
func TestMQTTv5SubscriptionIdentifierRestoredOnReconnect(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	t.Run("fresh publish after reconnect", func(t *testing.T) {
		ci := &mqttV5ConnInfo{clientID: "sid-persist", props: mqttV5ConnPropsSessionExpiry(30)}
		c, r := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5Props(t, c, r, 1, mqttV5SubIDProps(77), []mqttV5SubFilter{{topic: "sidp/t", opts: 1}})
		if _, err := testMQTTWrite(c, []byte{mqttPacketDisconnect, 0}); err != nil {
			t.Fatalf("Error writing DISCONNECT: %v", err)
		}
		c.Close()

		c2, r2 := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
		defer c2.Close()
		if sp, _, _ := testMQTTReadConnAckV5(t, r2); !sp {
			t.Fatal("Expected session present on reconnect")
		}

		p, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sidp-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer p.Close()
		testMQTTReadConnAckV5(t, rp)
		testMQTTPubV5Props(t, p, rp, 1, false, 1, "sidp/t", []byte("after"), nil)
		testMQTTCheckSubID(t, testMQTTReadPubV5Props(t, c2, r2, "sidp/t", []byte("after")), 77)
	})

	t.Run("pending redelivery keeps id", func(t *testing.T) {
		ci := &mqttV5ConnInfo{clientID: "sid-pr", props: mqttV5ConnPropsSessionExpiry(30)}
		c, r := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
		testMQTTReadConnAckV5(t, r)
		testMQTTSubV5Props(t, c, r, 1, mqttV5SubIDProps(21), []mqttV5SubFilter{{topic: "sidpr/t", opts: 1}})

		p, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sidpr-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer p.Close()
		testMQTTReadConnAckV5(t, rp)
		testMQTTPubV5Props(t, p, rp, 1, false, 1, "sidpr/t", []byte("m"), nil)

		// Receive but do NOT ack.
		b, _, props := testMQTTReadPubV5Raw(t, r, "sidpr/t", []byte("m"))
		if b&mqttPubFlagDup != 0 {
			t.Fatal("first delivery should not be DUP")
		}
		testMQTTCheckSubID(t, props, 21)
		c.Close()

		// Reconnect: the unacked QoS1 message is redelivered with DUP set and the
		// identifier restored from the persisted session.
		c2, r2 := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
		defer c2.Close()
		if sp, _, _ := testMQTTReadConnAckV5(t, r2); !sp {
			t.Fatal("Expected session present on reconnect")
		}
		b2, pi2, props2 := testMQTTReadPubV5Raw(t, r2, "sidpr/t", []byte("m"))
		if b2&mqttPubFlagDup == 0 {
			t.Fatal("redelivery should be DUP")
		}
		testMQTTCheckSubID(t, props2, 21)
		pa := [4]byte{mqttPacketPubAck, 0x2, byte(pi2 >> 8), byte(pi2)}
		if _, err := testMQTTWrite(c2, pa[:]); err != nil {
			t.Fatalf("Error writing PUBACK: %v", err)
		}
	})
}

// A v5 subscriber with a Subscription Identifier and a 3.1.1 subscriber on the
// same topic: only the v5 delivery carries the identifier; the 3.1.1 delivery has
// no properties section at all.
func TestMQTTv5SubscriptionIdentifier311Unaffected(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c5, r5 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sid-v5", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c5.Close()
	testMQTTReadConnAckV5(t, r5)
	testMQTTSubV5Props(t, c5, r5, 1, mqttV5SubIDProps(8), []mqttV5SubFilter{{topic: "mix/t", opts: 0}})

	c3, r3 := testMQTTConnect(t, &mqttConnInfo{clientID: "sid-311", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer c3.Close()
	testMQTTCheckConnAck(t, r3, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, c3, r3, []*mqttFilter{{filter: "mix/t", qos: 0}}, []byte{0})

	p, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mix-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer p.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, p, rp, 0, false, 0, "mix/t", []byte("m"), nil)

	testMQTTCheckSubID(t, testMQTTReadPubV5Props(t, c5, r5, "mix/t", []byte("m")), 8)
	// The 3.1.1 subscriber gets a plain PUBLISH (no properties section on the wire).
	testMQTTCheckPubMsg(t, c3, r3, "mix/t", 0, []byte("m"))
}

// A SUBSCRIBE carrying more than one Subscription Identifier, or one with value 0,
// is a Protocol Error. Spec5 [MQTT-3.8.2.1.2], [3.3.2.3.8].
func TestMQTTv5SubscribeSubscriptionIDProtocolErrors(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	twoIDs := func() []byte {
		body := newMQTTWriter(0)
		body.WriteByte(mqttPropSubscriptionID)
		body.WriteVarInt(1)
		body.WriteByte(mqttPropSubscriptionID)
		body.WriteVarInt(2)
		return mqttMakePropsBlock(body.Bytes())
	}()

	for _, test := range []struct {
		name  string
		props []byte
	}{
		{"more than one identifier", twoIDs},
		{"identifier of zero", mqttV5SubIDProps(0)},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sid-err", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
			defer c.Close()
			testMQTTReadConnAckV5(t, r)

			vh := newMQTTWriter(0)
			vh.WriteUint16(1)
			vh.Write(test.props)
			vh.WriteBytes([]byte("foo"))
			vh.WriteByte(0x00)
			w := newMQTTWriter(0)
			w.WriteByte(mqttPacketSub | mqttSubscribeFlags)
			w.WriteVarInt(vh.Len())
			w.Write(vh.Bytes())
			if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
				t.Fatalf("Error writing SUBSCRIBE: %v", err)
			}

			b, _ := testMQTTReadPacket(t, r)
			if pt := b & mqttPacketMask; pt != mqttPacketDisconnect {
				t.Fatalf("Expected DISCONNECT (%x), got %x", mqttPacketDisconnect, pt)
			}
			reason, err := r.readByte("disconnect reason")
			if err != nil {
				t.Fatalf("Error reading disconnect reason: %v", err)
			}
			if reason != mqttReasonProtocolError {
				t.Fatalf("Expected protocol error 0x%x, got 0x%x", mqttReasonProtocolError, reason)
			}
		})
	}
}

// A message that fits a client's Maximum Packet Size without the injected
// Subscription Identifier but exceeds it once injected must be discarded; the
// injection therefore has to happen before the size check. Spec5 [3.1.2.11.4].
func TestMQTTv5SubscriptionIdentifierMaxPacketSize(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	maxPktProps := func(sz uint32) []byte {
		body := newMQTTWriter(0)
		body.WriteByte(mqttPropMaxPacketSize)
		body.WriteUint32(sz)
		return body.Bytes()
	}

	topic := "sidmps/t"
	payload := []byte(strings.Repeat("x", 20))
	// QoS0 packet size WITHOUT an injected identifier: fixed header (1) + remaining
	// length varint (1, since rem < 128) + topic (2 + len) + empty props (1) +
	// payload. Injecting a small identifier adds 2 bytes, pushing it over.
	rem := 2 + len(topic) + 1 + len(payload)
	pktNoSubID := uint32(1 + 1 + rem)

	// Subscriber A: identifier + a Maximum Packet Size that exactly fits the
	// un-injected PUBLISH. The injected identifier must push it over the limit.
	ca, ra := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sidmps-a", cleanStart: true, props: maxPktProps(pktNoSubID)}, o.MQTT.Host, o.MQTT.Port)
	defer ca.Close()
	testMQTTReadConnAckV5(t, ra)
	testMQTTSubV5Props(t, ca, ra, 1, mqttV5SubIDProps(3), []mqttV5SubFilter{{topic: topic, opts: 0}})

	// Subscriber B: same limit but no identifier; the PUBLISH fits and is delivered.
	cb, rb := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sidmps-b", cleanStart: true, props: maxPktProps(pktNoSubID)}, o.MQTT.Host, o.MQTT.Port)
	defer cb.Close()
	testMQTTReadConnAckV5(t, rb)
	testMQTTSubV5(t, cb, rb, 1, []mqttV5SubFilter{{topic: topic, opts: 0}})

	p, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sidmps-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer p.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, p, rp, 0, false, 0, topic, payload, nil)

	// B fits without injection and receives it.
	testMQTTReadPubV5Props(t, cb, rb, topic, payload)

	// A must NOT receive it (injection pushes it over the limit). Prove A is alive
	// and the message was dropped, not delayed, by sending a small follow-up that
	// fits even with the identifier: A's next PUBLISH is that follow-up.
	testMQTTPubV5Props(t, p, rp, 0, false, 0, topic, []byte("s"), nil)
	testMQTTCheckSubID(t, testMQTTReadPubV5Props(t, ca, ra, topic, []byte("s")), 3)
}

// Unit test of mqttInjectSubID: the property is appended to (or synthesized as) a
// well-formed block, and out-of-range ids or unsafe/malformed blocks are left
// unchanged. Spec5 [3.8.2.1.2].
func TestMQTTv5InjectSubID(t *testing.T) {
	t.Parallel()
	parse := func(block []byte) *mqttProperties {
		t.Helper()
		r := &mqttReader{}
		r.reset(block)
		p, err := r.readProperties(mqttPropsContextPubOut)
		if err != nil || r.hasMore() {
			t.Fatalf("re-parse injected block: err=%v hasMore=%v", err, r.hasMore())
		}
		return p
	}
	checkOnly := func(block []byte, id int) {
		t.Helper()
		p := parse(block)
		if len(p.subIDs) != 1 || p.subIDs[0] != id {
			t.Fatalf("Expected subscription identifier [%d], got %v", id, p.subIDs)
		}
	}

	// Synthesize a fresh block from nil and from an empty (single 0) block.
	checkOnly(mqttInjectSubID(nil, 5), 5)
	checkOnly(mqttInjectSubID([]byte{0}, 6), 6)
	// Maximum valid identifier (multi-byte varint).
	checkOnly(mqttInjectSubID(nil, mqttMaxVarInt), mqttMaxVarInt)

	// Append to an existing forwardable block: all original props plus the id.
	valid := testMQTTv5PubPropsBlock()
	out := mqttInjectSubID(valid, 7)
	p := parse(out)
	testMQTTCheckFwdProps(t, p)
	if len(p.subIDs) != 1 || p.subIDs[0] != 7 {
		t.Fatalf("Expected subscription identifier [7], got %v", p.subIDs)
	}

	// Unchanged cases: out-of-range id, an unsafe block (Topic Alias), and a block
	// with a valid length prefix but an invalid body.
	topicAlias := mqttMakePropsBlock([]byte{mqttPropTopicAlias, 0x00, 0x01})
	badBody := []byte{0x02, 0x99, 0x99} // length 2, body is not a valid property
	for _, test := range []struct {
		name string
		in   []byte
		id   int
	}{
		{"id zero", valid, 0},
		{"id negative", valid, -1},
		{"id too large", valid, mqttMaxVarInt + 1},
		{"topic alias unsafe", topicAlias, 5},
		{"invalid body", badBody, 5},
	} {
		if got := mqttInjectSubID(test.in, test.id); !bytes.Equal(got, test.in) {
			t.Fatalf("%s: expected props unchanged, got %v (in %v)", test.name, got, test.in)
		}
	}
}

// ---- Topic Alias (Spec5 [3.3.2.3.4]) ----

// mqttTopicAliasProp is the Topic Alias property bytes (id + 2-byte value).
func mqttTopicAliasProp(alias uint16) []byte {
	return []byte{mqttPropTopicAlias, byte(alias >> 8), byte(alias)}
}

// testMQTTSendPubV5Raw writes a v5 PUBLISH with the given raw properties block
// (which must include its length prefix) and does NOT read any acknowledgement.
// Suitable for QoS 0 publishes and for error cases that expect a DISCONNECT.
func testMQTTSendPubV5Raw(t testing.TB, c net.Conn, qos byte, pi uint16, retain bool, topic string, props, payload []byte) {
	t.Helper()
	flags := qos << 1
	if retain {
		flags |= mqttPubFlagRetain
	}
	vh := newMQTTWriter(0)
	vh.WriteBytes([]byte(topic))
	if qos > 0 {
		vh.WriteUint16(pi)
	}
	if len(props) > 0 {
		vh.Write(props)
	} else {
		vh.WriteVarInt(0)
	}
	vh.Write(payload)
	w := newMQTTWriter(0)
	w.WriteByte(mqttPacketPub | flags)
	w.WriteVarInt(vh.Len())
	w.Write(vh.Bytes())
	if _, err := testMQTTWrite(c, w.Bytes()); err != nil {
		t.Fatalf("Error writing PUBLISH: %v", err)
	}
}

// testMQTTReadDisconnectReason reads a v5 DISCONNECT and returns its reason code.
func testMQTTReadDisconnectReason(t testing.TB, r *mqttReader) byte {
	t.Helper()
	reason, _ := testMQTTReadDisconnectV5(t, r)
	return reason
}

// testMQTTReadDisconnectV5 reads a v5 DISCONNECT, returning its reason code and
// (when the packet carries a properties block) the parsed properties.
func testMQTTReadDisconnectV5(t testing.TB, r *mqttReader) (byte, *mqttProperties) {
	t.Helper()
	b, pl := testMQTTReadPacket(t, r)
	if pt := b & mqttPacketMask; pt != mqttPacketDisconnect {
		t.Fatalf("Expected DISCONNECT (%x), got %x", mqttPacketDisconnect, pt)
	}
	start := r.pos
	reason, err := r.readByte("disconnect reason")
	if err != nil {
		t.Fatalf("Error reading disconnect reason: %v", err)
	}
	var props *mqttProperties
	if r.pos-start < pl {
		if props, err = r.readProperties(mqttPacketDisconnect); err != nil {
			t.Fatalf("Error reading DISCONNECT properties: %v", err)
		}
	}
	return reason, props
}

// The advertised Topic Alias Maximum in the CONNACK reflects the configured
// option: default when unset, the explicit value otherwise, and omitted (absent
// => 0) when disabled.
func TestMQTTv5TopicAliasMaxAdvertised(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		opt    int
		expSet bool
		expVal uint16
	}{
		{"default", 0, true, mqttDefaultTopicAliasMax},
		{"explicit", 5, true, 5},
		{"disabled", -1, false, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			o := testMQTTDefaultOptionsV5()
			o.MQTT.TopicAliasMaximum = test.opt
			s := testMQTTRunServer(t, o)
			defer testMQTTShutdownServer(s)

			c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "tam", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
			defer c.Close()
			_, reason, props := testMQTTReadConnAckV5(t, r)
			if reason != mqttReasonSuccess {
				t.Fatalf("Expected success, got 0x%x", reason)
			}
			if props.present[mqttPropTopicAliasMax] != test.expSet {
				t.Fatalf("Topic Alias Maximum present=%v, want %v", props.present[mqttPropTopicAliasMax], test.expSet)
			}
			if test.expSet && props.topicAliasMax != test.expVal {
				t.Fatalf("Topic Alias Maximum=%d, want %d", props.topicAliasMax, test.expVal)
			}
		})
	}
}

// The server advertises Server Keep Alive only when it overrides the client's
// requested keep alive: never when the option is unset, and only when the
// client asked for 0 (none) or a value above the configured maximum.
func TestMQTTv5ServerKeepAliveAdvertised(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name     string
		opt      int
		clientKA uint16
		expSet   bool
		expVal   uint16
	}{
		{"unset with none", 0, 0, false, 0},
		{"unset with value", 0, 30, false, 0},
		{"override none", 10, 0, true, 10},
		{"override above max", 10, 60, true, 10},
		{"at max", 10, 10, false, 0},
		{"below max", 10, 5, false, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			o := testMQTTDefaultOptionsV5()
			o.MQTT.KeepAliveMaximum = test.opt
			s := testMQTTRunServer(t, o)
			defer testMQTTShutdownServer(s)

			ci := &mqttV5ConnInfo{clientID: "ska", cleanStart: true, keepAlive: test.clientKA}
			c, r := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
			defer c.Close()
			_, reason, props := testMQTTReadConnAckV5(t, r)
			if reason != mqttReasonSuccess {
				t.Fatalf("Expected success, got 0x%x", reason)
			}
			if props.present[mqttPropServerKeepAlive] != test.expSet {
				t.Fatalf("Server Keep Alive present=%v, want %v", props.present[mqttPropServerKeepAlive], test.expSet)
			}
			if test.expSet && props.serverKeepAlive != test.expVal {
				t.Fatalf("Server Keep Alive=%d, want %d", props.serverKeepAlive, test.expVal)
			}
		})
	}
}

// With keep_alive_maximum set, a v5 client that requested no keep alive is still
// disconnected once the enforced deadline (1.5x the maximum) elapses, while a
// 3.1.1 client on the same server keeps its (absent) keep alive: the override is
// silently inapplicable to v4, which has no way to be told of it.
func TestMQTTv5ServerKeepAliveEnforced(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.KeepAliveMaximum = 1
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// v5 client requesting no keep alive: server enforces 1s => 1.5s deadline.
	c5, r5 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "v5ka", cleanStart: true, keepAlive: 0}, o.MQTT.Host, o.MQTT.Port)
	defer c5.Close()
	if _, reason, _ := testMQTTReadConnAckV5(t, r5); reason != mqttReasonSuccess {
		t.Fatalf("Expected success, got 0x%x", reason)
	}

	// 3.1.1 control also requesting no keep alive: no override, stays connected.
	c4, r4 := testMQTTConnect(t, &mqttConnInfo{cleanSess: true, keepAlive: 0}, o.MQTT.Host, o.MQTT.Port)
	defer c4.Close()
	testMQTTCheckConnAck(t, r4, mqttConnAckRCConnectionAccepted, false)

	time.Sleep(2 * time.Second)
	testMQTTExpectDisconnect(t, c5)
	// The v4 client is still alive: a PING round-trips.
	testMQTTFlush(t, c4, nil, r4)
}

// A client binds a Topic Alias with a full-topic PUBLISH, then publishes with an
// empty topic + the alias; the server resolves it and delivers on the bound
// topic. Exercised at QoS 0 and QoS 1.
func TestMQTTv5TopicAliasPublish(t *testing.T) {
	t.Parallel()
	for _, qos := range []byte{0, 1} {
		t.Run(fmt.Sprintf("qos%d", qos), func(t *testing.T) {
			o := testMQTTDefaultOptionsV5()
			s := testMQTTRunServer(t, o)
			defer testMQTTShutdownServer(s)

			topic := fmt.Sprintf("ta/q%d", qos)
			cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "tasub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
			defer cs.Close()
			testMQTTReadConnAckV5(t, rs)
			testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: topic, opts: 1}})
			testMQTTFlush(t, cs, nil, rs)

			cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "tapub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
			defer cp.Close()
			testMQTTReadConnAckV5(t, rp)

			// Bind alias 1 -> topic, then publish alias-only with an empty topic.
			alias := mqttMakePropsBlock(mqttTopicAliasProp(1))
			testMQTTPubV5Props(t, cp, rp, qos, false, 1, topic, []byte("first"), alias)
			testMQTTPubV5Props(t, cp, rp, qos, false, 2, "", []byte("second"), alias)

			// Both are delivered on the resolved topic with no alias leaked.
			for _, exp := range []string{"first", "second"} {
				props := testMQTTReadPubV5Props(t, cs, rs, topic, []byte(exp))
				if props != nil && props.present[mqttPropTopicAlias] {
					t.Fatalf("Topic Alias leaked to subscriber for %q", exp)
				}
			}
		})
	}
}

// Invalid Topic Alias values close the connection with the proper reason: 0 or
// above the advertised maximum => 0x94 (Topic Alias invalid); an empty topic
// with an unbound alias => 0x82 (Protocol Error).
func TestMQTTv5TopicAliasErrors(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.TopicAliasMaximum = 5
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	for _, test := range []struct {
		name   string
		topic  string
		alias  uint16
		reason byte
	}{
		{"alias zero", "foo", 0, mqttReasonTopicAliasInvalid},
		{"alias exceeds max", "foo", 6, mqttReasonTopicAliasInvalid},
		{"unknown alias", "", 3, mqttReasonProtocolError},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "tae", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
			defer c.Close()
			testMQTTReadConnAckV5(t, r)

			props := mqttMakePropsBlock(mqttTopicAliasProp(test.alias))
			testMQTTSendPubV5Raw(t, c, 0, 0, false, test.topic, props, []byte("m"))
			if reason := testMQTTReadDisconnectReason(t, r); reason != test.reason {
				t.Fatalf("Expected reason 0x%x, got 0x%x", test.reason, reason)
			}
		})
	}
}

// Re-binding an existing alias to a new topic overwrites the previous binding;
// a subsequent alias-only PUBLISH follows the new topic. Spec5 [3.3.2.3.4].
func TestMQTTv5TopicAliasRemap(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rmsub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "rm/#", opts: 0}})
	testMQTTFlush(t, cs, nil, rs)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rmpub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)

	alias := mqttMakePropsBlock(mqttTopicAliasProp(1))
	testMQTTPubV5Props(t, cp, rp, 0, false, 0, "rm/a", []byte("to-a"), alias)
	testMQTTReadPubV5Props(t, cs, rs, "rm/a", []byte("to-a"))

	// Re-bind alias 1 to rm/b, then publish alias-only.
	testMQTTPubV5Props(t, cp, rp, 0, false, 0, "rm/b", []byte("bind-b"), alias)
	testMQTTReadPubV5Props(t, cs, rs, "rm/b", []byte("bind-b"))
	testMQTTPubV5Props(t, cp, rp, 0, false, 0, "", []byte("to-b"), alias)
	testMQTTReadPubV5Props(t, cs, rs, "rm/b", []byte("to-b"))
}

// The Topic Alias property is stripped before a PUBLISH is forwarded to a
// subscriber: other properties survive, and when the alias was the only property
// the subscriber receives an empty block.
func TestMQTTv5TopicAliasStrippedOnForward(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "stsub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "st/#", opts: 1}})
	testMQTTFlush(t, cs, nil, rs)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "stpub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)

	// Alias interleaved with the standard forwardable properties.
	body := newMQTTWriter(0)
	body.Write(mqttTopicAliasProp(7))
	body.WriteByte(mqttPropPayloadFormat)
	body.WriteByte(1)
	body.WriteByte(mqttPropContentType)
	body.WriteString("application/json")
	body.WriteByte(mqttPropResponseTopic)
	body.WriteString("resp/topic")
	body.WriteByte(mqttPropCorrelationData)
	body.WriteBytes([]byte("corr-1"))
	body.WriteByte(mqttPropUserProperty)
	body.WriteString("k1")
	body.WriteString("v1")
	body.WriteByte(mqttPropUserProperty)
	body.WriteString("k2")
	body.WriteString("v2")
	testMQTTPubV5Props(t, cp, rp, 1, false, 1, "st/a", []byte("payload"), mqttMakePropsBlock(body.Bytes()))

	props := testMQTTReadPubV5Props(t, cs, rs, "st/a", []byte("payload"))
	if props != nil && props.present[mqttPropTopicAlias] {
		t.Fatal("Topic Alias leaked to subscriber")
	}
	testMQTTCheckFwdProps(t, props)

	// Alias-only: the subscriber must receive an empty properties block.
	aliasOnly := mqttMakePropsBlock(mqttTopicAliasProp(7))
	testMQTTPubV5Props(t, cp, rp, 1, false, 2, "st/b", []byte("bare"), aliasOnly)
	if props := testMQTTReadPubV5Props(t, cs, rs, "st/b", []byte("bare")); props != nil {
		t.Fatalf("Expected empty properties, got %+v", props)
	}
}

// A retained PUBLISH carrying a Topic Alias stores the message alias-free: a
// late subscriber gets the retained message with the alias stripped, and an
// alias-only retained PUBLISH retains under the resolved topic.
func TestMQTTv5TopicAliasStrippedInRetained(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rtpub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)

	// Bind alias 1 to rt/a with a retained, property-bearing message.
	body := newMQTTWriter(0)
	body.Write(mqttTopicAliasProp(1))
	body.WriteByte(mqttPropContentType)
	body.WriteString("application/json")
	testMQTTPubV5Props(t, cp, rp, 1, true, 1, "rt/a", []byte("kept"), mqttMakePropsBlock(body.Bytes()))

	// Alias-only retained publish retains under the resolved topic rt/b... first
	// bind alias 2 -> rt/b (non-retained), then retain alias-only.
	alias2 := mqttMakePropsBlock(mqttTopicAliasProp(2))
	testMQTTPubV5Props(t, cp, rp, 1, false, 2, "rt/b", []byte("ignore"), alias2)
	testMQTTPubV5Props(t, cp, rp, 1, true, 3, "", []byte("kept-b"), alias2)

	// A late subscriber receives both retained messages, alias-free.
	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "rtsub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "rt/#", opts: 1}})

	got := map[string]string{}
	for i := 0; i < 2; i++ {
		b, pl := testMQTTReadPacket(t, rs)
		if pt := b & mqttPacketMask; pt != mqttPacketPub {
			t.Fatalf("Expected retained PUBLISH, got %x", pt)
		}
		start := rs.pos
		topic, _ := rs.readBytes("topic", false)
		pi, _ := rs.readUint16("pi")
		props, err := rs.readProperties(mqttPropsContextPubOut)
		if err != nil {
			t.Fatalf("Error reading retained props: %v", err)
		}
		if props != nil && props.present[mqttPropTopicAlias] {
			t.Fatalf("Topic Alias leaked in retained message for %q", topic)
		}
		payload := rs.buf[rs.pos : start+pl]
		got[string(topic)] = string(payload)
		rs.pos = start + pl
		pa := [4]byte{mqttPacketPubAck, 0x2, byte(pi >> 8), byte(pi)}
		if _, err := testMQTTWrite(cs, pa[:]); err != nil {
			t.Fatalf("acknowledging: %v", err)
		}
	}
	if got["rt/a"] != "kept" || got["rt/b"] != "kept-b" {
		t.Fatalf("Unexpected retained delivery: %+v", got)
	}
}

// When topic aliases are disabled (TopicAliasMaximum -1), the CONNACK omits the
// property and any alias-bearing PUBLISH is rejected with 0x94.
func TestMQTTv5TopicAliasDisabled(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.TopicAliasMaximum = -1
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "dis", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	_, _, props := testMQTTReadConnAckV5(t, r)
	if props.present[mqttPropTopicAliasMax] {
		t.Fatal("Topic Alias Maximum must be omitted when disabled")
	}
	testMQTTSendPubV5Raw(t, c, 0, 0, false, "foo", mqttMakePropsBlock(mqttTopicAliasProp(1)), []byte("m"))
	if reason := testMQTTReadDisconnectReason(t, r); reason != mqttReasonTopicAliasInvalid {
		t.Fatalf("Expected 0x%x, got 0x%x", mqttReasonTopicAliasInvalid, reason)
	}
}

// Topic aliases are connection-scoped: after a reconnect (even with the session
// present), a previously bound alias is unknown, so an alias-only PUBLISH is a
// Protocol Error.
func TestMQTTv5TopicAliasConnectionScoped(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	ci := &mqttV5ConnInfo{clientID: "scoped", cleanStart: false}
	c, r := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, r)
	alias := mqttMakePropsBlock(mqttTopicAliasProp(1))
	testMQTTPubV5Props(t, c, r, 1, false, 1, "sc/a", []byte("m"), alias)
	c.Close()

	// Reconnect with the same client ID; the session may be present, but the
	// alias map starts empty.
	c2, r2 := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTReadConnAckV5(t, r2)
	testMQTTSendPubV5Raw(t, c2, 0, 0, false, "", alias, []byte("m"))
	if reason := testMQTTReadDisconnectReason(t, r2); reason != mqttReasonProtocolError {
		t.Fatalf("Expected 0x%x, got 0x%x", mqttReasonProtocolError, reason)
	}
}

// mqttStripTopicAlias removes the Topic Alias property and re-encodes the length
// prefix, including where stripping the 3 alias bytes shrinks the prefix across
// the 127/128-byte varint boundary. Every other property must survive intact.
func TestMQTTv5StripTopicAlias(t *testing.T) {
	t.Parallel()
	// A block with no alias is returned unchanged.
	noAlias := testMQTTv5PubPropsBlock()
	if got := mqttStripTopicAlias(noAlias); &got[0] != &noAlias[0] {
		t.Fatal("Expected the same slice back when there is no alias")
	}
	// A block whose only property is the alias strips to nil.
	if got := mqttStripTopicAlias(mqttMakePropsBlock(mqttTopicAliasProp(1))); got != nil {
		t.Fatalf("Expected nil for an alias-only block, got %v", got)
	}

	// padUserProp appends a User Property "p"/value of valueLen bytes; its total
	// wire size is id(1) + 2 + len("p") + 2 + valueLen = 6 + valueLen bytes.
	padUserProp := func(w *mqttWriter, valueLen int) {
		w.WriteByte(mqttPropUserProperty)
		w.WriteString("p")
		w.WriteString(strings.Repeat("x", valueLen))
	}

	// Build blocks where the alias sits first/middle/last, and where the stripped
	// body length lands on 127/128/129 so the varint prefix must re-encode from 2
	// bytes to 1 at the boundary. In the middle case a 2-byte Payload Format
	// property precedes the alias.
	for _, pos := range []string{"first", "middle", "last"} {
		for _, strippedBodyLen := range []int{127, 128, 129, 200} {
			t.Run(fmt.Sprintf("%s-len%d", pos, strippedBodyLen), func(t *testing.T) {
				// Surviving body is the pad User Property (6+valueLen) plus, for the
				// middle case, a 2-byte Payload Format property. Solve for valueLen.
				valueLen := strippedBodyLen - 6
				if pos == "middle" {
					valueLen -= 2
				}
				if valueLen < 0 {
					t.Skipf("cannot build a body of %d bytes", strippedBodyLen)
				}
				body := newMQTTWriter(0)
				switch pos {
				case "first":
					body.Write(mqttTopicAliasProp(9))
					padUserProp(body, valueLen)
				case "middle":
					body.WriteByte(mqttPropPayloadFormat)
					body.WriteByte(1)
					body.Write(mqttTopicAliasProp(9))
					padUserProp(body, valueLen)
				case "last":
					padUserProp(body, valueLen)
					body.Write(mqttTopicAliasProp(9))
				}
				block := mqttMakePropsBlock(body.Bytes())
				out := mqttStripTopicAlias(block)
				if out == nil {
					t.Fatal("Expected a non-nil stripped block")
				}
				// The stripped block must re-parse cleanly with no alias and the
				// User Property intact.
				r := &mqttReader{}
				r.reset(out)
				p, err := r.readProperties(mqttPacketPub)
				if err != nil || r.hasMore() {
					t.Fatalf("re-parse stripped block: err=%v hasMore=%v", err, r.hasMore())
				}
				if p != nil && p.present[mqttPropTopicAlias] {
					t.Fatal("alias survived stripping")
				}
				if len(p.user) != 1 || p.user[0].key != "p" || p.user[0].value != strings.Repeat("x", valueLen) {
					t.Fatalf("user property not preserved: %+v", p.user)
				}
				if pos == "middle" && (!p.present[mqttPropPayloadFormat] || p.payloadFormat != 1) {
					t.Fatal("payload format lost")
				}
			})
		}
	}
}

// ---- Outbound Topic Alias (server -> client, Spec5 [3.3.2.3.4]) ----

// mqttV5TopicAliasMaxProps builds a CONNECT properties body advertising a Topic
// Alias Maximum, i.e. how many aliases the client will accept from the server.
func mqttV5TopicAliasMaxProps(max uint16) []byte {
	return []byte{mqttPropTopicAliasMax, byte(max >> 8), byte(max)}
}

// testMQTTReadOutPub reads a delivered v5 PUBLISH without acknowledging it and
// returns the raw flags byte, the (possibly empty) wire topic, the Topic Alias
// (0 = none), the packet identifier and the payload.
func testMQTTReadOutPub(t testing.TB, r *mqttReader) (flags byte, wireTopic string, alias, pi uint16, payload []byte) {
	t.Helper()
	b, pl := testMQTTReadPacket(t, r)
	if pt := b & mqttPacketMask; pt != mqttPacketPub {
		t.Fatalf("Expected PUBLISH (%x), got %x", mqttPacketPub, pt)
	}
	flags = b & mqttPacketFlagMask
	start := r.pos
	qos := mqttGetQoS(flags)
	topic, err := r.readBytes("topic", false)
	if err != nil {
		t.Fatalf("Error reading topic: %v", err)
	}
	if qos > 0 {
		if pi, err = r.readUint16("pi"); err != nil {
			t.Fatalf("Error reading pi: %v", err)
		}
	}
	props, err := r.readProperties(mqttPropsContextPubOut)
	if err != nil {
		t.Fatalf("Error reading PUBLISH properties: %v", err)
	}
	if props != nil && props.present[mqttPropTopicAlias] {
		alias = props.topicAlias
	}
	payloadLen := pl - (r.pos - start)
	if payloadLen < 0 || r.pos+payloadLen > len(r.buf) {
		t.Fatalf("Invalid payload length %d", payloadLen)
	}
	payload = append([]byte(nil), r.buf[r.pos:r.pos+payloadLen]...)
	r.pos += payloadLen
	return flags, string(topic), alias, pi, payload
}

// testMQTTSendPubAck sends a v5 PUBACK for the given packet identifier.
func testMQTTSendPubAck(t testing.TB, c net.Conn, pi uint16) {
	t.Helper()
	pa := [4]byte{mqttPacketPubAck, 0x2, byte(pi >> 8), byte(pi)}
	if _, err := testMQTTWrite(c, pa[:]); err != nil {
		t.Fatalf("Error writing PUBACK: %v", err)
	}
}

// The server binds a Topic Alias on the first delivery of a topic (full topic +
// alias) and sends alias-only (empty topic + alias) on subsequent deliveries,
// across QoS 0 and QoS 1. Spec5 [3.3.2.3.4].
func TestMQTTv5OutboundTopicAliasBindReuse(t *testing.T) {
	t.Parallel()
	for _, qos := range []byte{0, 1} {
		t.Run(fmt.Sprintf("qos%d", qos), func(t *testing.T) {
			o := testMQTTDefaultOptionsV5()
			s := testMQTTRunServer(t, o)
			defer testMQTTShutdownServer(s)

			cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otasub", cleanStart: true,
				props: mqttV5TopicAliasMaxProps(5)}, o.MQTT.Host, o.MQTT.Port)
			defer cs.Close()
			testMQTTReadConnAckV5(t, rs)
			testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "ota/#", opts: qos}})
			testMQTTFlush(t, cs, nil, rs)

			cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otapub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
			defer cp.Close()
			testMQTTReadConnAckV5(t, rp)

			testMQTTPubV5Props(t, cp, rp, qos, false, 1, "ota/a", []byte("m1"), nil)
			testMQTTPubV5Props(t, cp, rp, qos, false, 2, "ota/a", []byte("m2"), nil)

			// First delivery binds: full topic + alias 1.
			_, topic, alias, pi, payload := testMQTTReadOutPub(t, rs)
			if topic != "ota/a" || alias != 1 || string(payload) != "m1" {
				t.Fatalf("binding delivery: topic=%q alias=%d payload=%q", topic, alias, payload)
			}
			if qos == 1 {
				testMQTTSendPubAck(t, cs, pi)
			}
			// Second delivery reuses the alias: empty topic + alias 1.
			_, topic, alias, pi, payload = testMQTTReadOutPub(t, rs)
			if topic != "" || alias != 1 || string(payload) != "m2" {
				t.Fatalf("reuse delivery: topic=%q alias=%d payload=%q", topic, alias, payload)
			}
			if qos == 1 {
				testMQTTSendPubAck(t, cs, pi)
			}
		})
	}
}

// The outbound alias table is shared across QoS 0 and QoS 1 delivery paths on
// one connection. Whichever delivery arrives first binds the alias and the
// other reuses it; MQTT does not order delivery across QoS levels.
func TestMQTTv5OutboundTopicAliasMixedQoS(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otmq", cleanStart: true,
		props: mqttV5TopicAliasMaxProps(5)}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "otmq/t", opts: 1}})
	testMQTTFlush(t, cs, nil, rs)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otmqp", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)

	// QoS0 publish -> delivered QoS0 (min with sub QoS1).
	testMQTTPubV5Props(t, cp, rp, 0, false, 0, "otmq/t", []byte("q0"), nil)
	// QoS1 publish -> delivered QoS1 via the other callback.
	testMQTTPubV5Props(t, cp, rp, 1, false, 1, "otmq/t", []byte("q1"), nil)

	wantQoS := map[string]byte{"q0": 0, "q1": 1}
	flags, topic, alias, pi, payload := testMQTTReadOutPub(t, rs)
	if topic != "otmq/t" || alias != 1 {
		t.Fatalf("binding delivery: topic=%q alias=%d payload=%q", topic, alias, payload)
	}
	firstPayload := string(payload)
	if firstPayload != "q0" && firstPayload != "q1" {
		t.Fatalf("binding delivery: unexpected payload %q", payload)
	}
	if gotQoS := mqttGetQoS(flags); gotQoS != wantQoS[firstPayload] {
		t.Fatalf("binding delivery %q: unexpected QoS %d", payload, gotQoS)
	}
	if firstPayload == "q1" {
		testMQTTSendPubAck(t, cs, pi)
	}

	flags, topic, alias, pi, payload = testMQTTReadOutPub(t, rs)
	if topic != "" || alias != 1 {
		t.Fatalf("reuse delivery: topic=%q alias=%d payload=%q", topic, alias, payload)
	}
	secondPayload := string(payload)
	if secondPayload == firstPayload || (secondPayload != "q0" && secondPayload != "q1") {
		t.Fatalf("reuse delivery: expected the other QoS payload, got %q after %q", payload, firstPayload)
	}
	if gotQoS := mqttGetQoS(flags); gotQoS != wantQoS[secondPayload] {
		t.Fatalf("reuse delivery %q: unexpected QoS %d", payload, gotQoS)
	}
	if secondPayload == "q1" {
		testMQTTSendPubAck(t, cs, pi)
	}
}

// Distinct topics receive distinct aliases, first-come-first-served.
func TestMQTTv5OutboundTopicAliasDistinct(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otd", cleanStart: true,
		props: mqttV5TopicAliasMaxProps(5)}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "otd/#", opts: 0}})
	testMQTTFlush(t, cs, nil, rs)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otdp", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)

	testMQTTPubV5Props(t, cp, rp, 0, false, 0, "otd/a", []byte("a"), nil)
	testMQTTPubV5Props(t, cp, rp, 0, false, 0, "otd/b", []byte("b"), nil)
	testMQTTPubV5Props(t, cp, rp, 0, false, 0, "otd/a", []byte("a2"), nil)
	testMQTTPubV5Props(t, cp, rp, 0, false, 0, "otd/b", []byte("b2"), nil)

	for _, exp := range []struct {
		topic   string
		alias   uint16
		payload string
	}{
		{"otd/a", 1, "a"},
		{"otd/b", 2, "b"},
		{"", 1, "a2"},
		{"", 2, "b2"},
	} {
		_, topic, alias, _, payload := testMQTTReadOutPub(t, rs)
		if topic != exp.topic || alias != exp.alias || string(payload) != exp.payload {
			t.Fatalf("got topic=%q alias=%d payload=%q, want topic=%q alias=%d payload=%q",
				topic, alias, payload, exp.topic, exp.alias, exp.payload)
		}
	}
}

// A client that advertises no Topic Alias Maximum (absent, or an explicit 0)
// never receives an alias: every delivery carries the full topic.
func TestMQTTv5OutboundTopicAliasClientMaxZero(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name  string
		props []byte
	}{
		{"absent", nil},
		{"explicit-zero", mqttV5TopicAliasMaxProps(0)},
	} {
		t.Run(test.name, func(t *testing.T) {
			o := testMQTTDefaultOptionsV5()
			s := testMQTTRunServer(t, o)
			defer testMQTTShutdownServer(s)

			cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otz", cleanStart: true, props: test.props},
				o.MQTT.Host, o.MQTT.Port)
			defer cs.Close()
			testMQTTReadConnAckV5(t, rs)
			testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "otz/t", opts: 0}})
			testMQTTFlush(t, cs, nil, rs)

			cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otzp", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
			defer cp.Close()
			testMQTTReadConnAckV5(t, rp)

			testMQTTPubV5Props(t, cp, rp, 0, false, 0, "otz/t", []byte("m1"), nil)
			testMQTTPubV5Props(t, cp, rp, 0, false, 0, "otz/t", []byte("m2"), nil)
			for _, exp := range []string{"m1", "m2"} {
				_, topic, alias, _, payload := testMQTTReadOutPub(t, rs)
				if topic != "otz/t" || alias != 0 || string(payload) != exp {
					t.Fatalf("got topic=%q alias=%d payload=%q, want full topic no alias", topic, alias, payload)
				}
			}
		})
	}
}

// Once the alias table is full, further distinct topics are sent unaliased while
// already-bound topics keep using their alias.
func TestMQTTv5OutboundTopicAliasTableFull(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otf", cleanStart: true,
		props: mqttV5TopicAliasMaxProps(2)}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "otf/#", opts: 0}})
	testMQTTFlush(t, cs, nil, rs)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otfp", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)

	// Bind a (1) and b (2) to fill the table of size 2, then c overflows.
	testMQTTPubV5Props(t, cp, rp, 0, false, 0, "otf/a", []byte("a"), nil)
	testMQTTPubV5Props(t, cp, rp, 0, false, 0, "otf/b", []byte("b"), nil)
	testMQTTPubV5Props(t, cp, rp, 0, false, 0, "otf/c", []byte("c"), nil)
	testMQTTPubV5Props(t, cp, rp, 0, false, 0, "otf/a", []byte("a2"), nil)

	for _, exp := range []struct {
		topic   string
		alias   uint16
		payload string
	}{
		{"otf/a", 1, "a"},
		{"otf/b", 2, "b"},
		{"otf/c", 0, "c"}, // table full: unaliased
		{"", 1, "a2"},     // still aliased
	} {
		_, topic, alias, _, payload := testMQTTReadOutPub(t, rs)
		if topic != exp.topic || alias != exp.alias || string(payload) != exp.payload {
			t.Fatalf("got topic=%q alias=%d payload=%q, want topic=%q alias=%d payload=%q",
				topic, alias, payload, exp.topic, exp.alias, exp.payload)
		}
	}
}

// The effective outbound maximum is min(client's advertised max, server option):
// a small server cap wins over a large client max, and -1 disables aliasing.
func TestMQTTv5OutboundTopicAliasServerCap(t *testing.T) {
	t.Parallel()
	t.Run("server-cap-wins", func(t *testing.T) {
		o := testMQTTDefaultOptionsV5()
		o.MQTT.TopicAliasMaximum = 1
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)

		cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otc", cleanStart: true,
			props: mqttV5TopicAliasMaxProps(10)}, o.MQTT.Host, o.MQTT.Port)
		defer cs.Close()
		testMQTTReadConnAckV5(t, rs)
		testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "otc/#", opts: 0}})
		testMQTTFlush(t, cs, nil, rs)

		cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otcp", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer cp.Close()
		testMQTTReadConnAckV5(t, rp)

		testMQTTPubV5Props(t, cp, rp, 0, false, 0, "otc/a", []byte("a"), nil)
		testMQTTPubV5Props(t, cp, rp, 0, false, 0, "otc/b", []byte("b"), nil)
		for _, exp := range []struct {
			topic string
			alias uint16
		}{{"otc/a", 1}, {"otc/b", 0}} {
			_, topic, alias, _, _ := testMQTTReadOutPub(t, rs)
			if topic != exp.topic || alias != exp.alias {
				t.Fatalf("got topic=%q alias=%d, want topic=%q alias=%d", topic, alias, exp.topic, exp.alias)
			}
		}
	})

	t.Run("disabled", func(t *testing.T) {
		o := testMQTTDefaultOptionsV5()
		o.MQTT.TopicAliasMaximum = -1
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)

		cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otx", cleanStart: true,
			props: mqttV5TopicAliasMaxProps(10)}, o.MQTT.Host, o.MQTT.Port)
		defer cs.Close()
		testMQTTReadConnAckV5(t, rs)
		testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "otx/t", opts: 0}})
		testMQTTFlush(t, cs, nil, rs)

		cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otxp", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer cp.Close()
		testMQTTReadConnAckV5(t, rp)

		testMQTTPubV5Props(t, cp, rp, 0, false, 0, "otx/t", []byte("m1"), nil)
		testMQTTPubV5Props(t, cp, rp, 0, false, 0, "otx/t", []byte("m2"), nil)
		for range []int{0, 1} {
			_, topic, alias, _, _ := testMQTTReadOutPub(t, rs)
			if topic != "otx/t" || alias != 0 {
				t.Fatalf("got topic=%q alias=%d, want full topic no alias", topic, alias)
			}
		}
	})
}

// Aliases are connection-scoped: after a reconnect the unacked QoS1 message is
// redelivered with the full topic (a fresh binding), never alias-only.
func TestMQTTv5OutboundTopicAliasReconnectResets(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	subProps := append(mqttV5ConnPropsSessionExpiry(30), mqttV5TopicAliasMaxProps(5)...)
	ci := &mqttV5ConnInfo{clientID: "otr", props: subProps}
	cs, rs := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "otr/t", opts: 1}})
	testMQTTFlush(t, cs, nil, rs)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otrp", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, cp, rp, 1, false, 1, "otr/t", []byte("m"), nil)

	// First delivery binds an alias; do NOT ack.
	flags, topic, alias, _, _ := testMQTTReadOutPub(t, rs)
	if topic != "otr/t" || alias != 1 || flags&mqttPubFlagDup != 0 {
		t.Fatalf("first delivery: topic=%q alias=%d flags=%x", topic, alias, flags)
	}
	cs.Close()

	// Reconnect: the redelivery is DUP and carries the full topic with a fresh
	// binding, because c.mqtt (and its alias table) is rebuilt per connection.
	cs2, rs2 := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	defer cs2.Close()
	if sp, _, _ := testMQTTReadConnAckV5(t, rs2); !sp {
		t.Fatal("Expected session present on reconnect")
	}
	flags, topic, alias, pi, _ := testMQTTReadOutPub(t, rs2)
	if flags&mqttPubFlagDup == 0 {
		t.Fatal("redelivery should be DUP")
	}
	if topic != "otr/t" || alias != 1 {
		t.Fatalf("redelivery: topic=%q alias=%d, want full topic re-bound", topic, alias)
	}
	testMQTTSendPubAck(t, cs2, pi)
}

// Retained-message deliveries are never aliased; a later live publish on the same
// topic then binds the alias.
func TestMQTTv5OutboundTopicAliasRetainedUnaliased(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otrp", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, cp, rp, 0, true, 0, "otret/t", []byte("ret"), nil)
	testMQTTFlush(t, cp, nil, rp)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otrets", cleanStart: true,
		props: mqttV5TopicAliasMaxProps(5)}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "otret/t", opts: 0}})

	// Retained delivery: full topic, no alias.
	_, topic, alias, _, payload := testMQTTReadOutPub(t, rs)
	if topic != "otret/t" || alias != 0 || string(payload) != "ret" {
		t.Fatalf("retained: topic=%q alias=%d payload=%q, want unaliased", topic, alias, payload)
	}
	// A live publish on the same topic now binds alias 1.
	testMQTTPubV5Props(t, cp, rp, 0, false, 0, "otret/t", []byte("live"), nil)
	_, topic, alias, _, payload = testMQTTReadOutPub(t, rs)
	if topic != "otret/t" || alias != 1 || string(payload) != "live" {
		t.Fatalf("live: topic=%q alias=%d payload=%q, want full topic + alias 1", topic, alias, payload)
	}
}

// A Subscription Identifier and a Topic Alias coexist on a delivered PUBLISH: the
// binding frame carries both, and the alias-only reuse keeps the identifier.
func TestMQTTv5OutboundTopicAliasWithSubID(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otsid", cleanStart: true,
		props: mqttV5TopicAliasMaxProps(5)}, o.MQTT.Host, o.MQTT.Port)
	defer cs.Close()
	testMQTTReadConnAckV5(t, rs)
	testMQTTSubV5Props(t, cs, rs, 1, mqttV5SubIDProps(88), []mqttV5SubFilter{{topic: "otsid/t", opts: 0}})
	testMQTTFlush(t, cs, nil, rs)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otsidp", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, cp, rp, 0, false, 0, "otsid/t", []byte("m1"), nil)
	testMQTTPubV5Props(t, cp, rp, 0, false, 0, "otsid/t", []byte("m2"), nil)

	// Read the binding delivery fully via the props-aware reader to inspect subID.
	assertSubIDAndAlias := func(expTopic string, expAlias uint16, expPayload string) {
		t.Helper()
		b, pl := testMQTTReadPacket(t, rs)
		if pt := b & mqttPacketMask; pt != mqttPacketPub {
			t.Fatalf("Expected PUBLISH, got %x", pt)
		}
		off := rs.pos
		topic, err := rs.readBytes("topic", false)
		if err != nil {
			t.Fatalf("topic: %v", err)
		}
		props, err := rs.readProperties(mqttPropsContextPubOut)
		if err != nil {
			t.Fatalf("props: %v", err)
		}
		payloadLen := pl - (rs.pos - off)
		payload := rs.buf[rs.pos : rs.pos+payloadLen]
		rs.pos += payloadLen
		if string(topic) != expTopic || string(payload) != expPayload {
			t.Fatalf("topic=%q payload=%q, want %q/%q", topic, payload, expTopic, expPayload)
		}
		if props == nil || !props.present[mqttPropTopicAlias] || props.topicAlias != expAlias {
			t.Fatalf("alias missing/wrong: %+v", props)
		}
		if len(props.subIDs) != 1 || props.subIDs[0] != 88 {
			t.Fatalf("subID missing/wrong: %+v", props)
		}
	}
	assertSubIDAndAlias("otsid/t", 1, "m1")
	assertSubIDAndAlias("", 1, "m2")
}

// A 3.1.1 subscriber and a v5 subscriber advertising a Topic Alias Maximum share
// a topic: the 3.1.1 client always gets the full topic and no properties, while
// the v5 client is aliased on reuse.
func TestMQTTv5OutboundTopicAlias311Unaffected(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	c3, r3 := testMQTTConnect(t, &mqttConnInfo{clientID: "ot311", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer c3.Close()
	testMQTTCheckConnAck(t, r3, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, c3, r3, []*mqttFilter{{filter: "otm/t", qos: 0}}, []byte{0})
	testMQTTFlush(t, c3, nil, r3)

	c5, r5 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otm5", cleanStart: true,
		props: mqttV5TopicAliasMaxProps(5)}, o.MQTT.Host, o.MQTT.Port)
	defer c5.Close()
	testMQTTReadConnAckV5(t, r5)
	testMQTTSubV5(t, c5, r5, 1, []mqttV5SubFilter{{topic: "otm/t", opts: 0}})
	testMQTTFlush(t, c5, nil, r5)

	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "otmp", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	testMQTTPubV5Props(t, cp, rp, 0, false, 0, "otm/t", []byte("m1"), nil)
	testMQTTPubV5Props(t, cp, rp, 0, false, 0, "otm/t", []byte("m2"), nil)

	// 3.1.1: full topic both times, no properties section (checked by the 3.1.1
	// reader, which does not expect one).
	testMQTTCheckPubMsg(t, c3, r3, "otm/t", 0, []byte("m1"))
	testMQTTCheckPubMsg(t, c3, r3, "otm/t", 0, []byte("m2"))

	// v5: bind then alias-only.
	_, topic, alias, _, _ := testMQTTReadOutPub(t, r5)
	if topic != "otm/t" || alias != 1 {
		t.Fatalf("v5 binding: topic=%q alias=%d", topic, alias)
	}
	_, topic, alias, _, _ = testMQTTReadOutPub(t, r5)
	if topic != "" || alias != 1 {
		t.Fatalf("v5 reuse: topic=%q alias=%d", topic, alias)
	}
}

// Maximum Packet Size interaction: aliasing never causes an extra drop. The
// binding frame (+3 bytes) and the alias-only frame (which can be larger than the
// plain frame for a short topic) both fall back to the plain full-topic frame
// when they would exceed the client's limit, and a fresh binding is never
// committed when its frame is dropped.
func TestMQTTv5OutboundTopicAliasMaxPacketSize(t *testing.T) {
	t.Parallel()
	// mps builds a CONNECT props body carrying both a Maximum Packet Size and a
	// Topic Alias Maximum.
	mps := func(max uint32) []byte {
		return append(mqttV5MaxPacketSizeProps(max), mqttV5TopicAliasMaxProps(5)...)
	}
	// frameLen returns the wire size the server measures (header + payload) for a
	// delivered v5 PUBLISH with the given topic and properties block.
	aliasProps, _ := mqttInjectTopicAlias(nil, 1)
	frameLen := func(topic []byte, props []byte, payloadLen int) int {
		_, h := mqttMakePublishHeader(0, 0, false, false, true, topic, props, payloadLen)
		return len(h) + payloadLen
	}

	t.Run("binding-frame-too-big", func(t *testing.T) {
		topic := "mpz/aa"
		p1 := strings.Repeat("x", 40)
		// Size the client's max so the plain frame fits exactly but the binding
		// frame (+3) does not.
		maxPkt := frameLen([]byte(topic), nil, len(p1))
		if frameLen([]byte(topic), aliasProps, len(p1)) <= maxPkt {
			t.Fatal("test setup: binding frame should exceed maxPkt")
		}
		o := testMQTTDefaultOptionsV5()
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)

		cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mpzb", cleanStart: true, props: mps(uint32(maxPkt))},
			o.MQTT.Host, o.MQTT.Port)
		defer cs.Close()
		testMQTTReadConnAckV5(t, rs)
		testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "mpz/#", opts: 0}})
		testMQTTFlush(t, cs, nil, rs)

		cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mpzbp", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer cp.Close()
		testMQTTReadConnAckV5(t, rp)

		// msg1: plain fits, binding does not -> delivered unaliased, no binding.
		testMQTTPubV5Props(t, cp, rp, 0, false, 0, topic, []byte(p1), nil)
		// msg2: empty payload, binding frame now fits -> fresh binding alias 1.
		testMQTTPubV5Props(t, cp, rp, 0, false, 0, topic, []byte(""), nil)
		// msg3: alias-only fits -> confirms the binding was committed on msg2.
		testMQTTPubV5Props(t, cp, rp, 0, false, 0, topic, []byte(""), nil)

		_, tp, al, _, _ := testMQTTReadOutPub(t, rs)
		if tp != topic || al != 0 {
			t.Fatalf("msg1: topic=%q alias=%d, want unaliased (no binding)", tp, al)
		}
		_, tp, al, _, _ = testMQTTReadOutPub(t, rs)
		if tp != topic || al != 1 {
			t.Fatalf("msg2: topic=%q alias=%d, want full topic + alias 1", tp, al)
		}
		_, tp, al, _, _ = testMQTTReadOutPub(t, rs)
		if tp != "" || al != 1 {
			t.Fatalf("msg3: topic=%q alias=%d, want alias-only", tp, al)
		}
	})

	t.Run("alias-only-frame-too-big", func(t *testing.T) {
		topic := "z" // 1-byte topic: alias-only frame is larger than plain
		p1 := strings.Repeat("x", 40)
		p2 := strings.Repeat("y", 45)
		// max = plain frame of msg2 (fits exactly). Binding of msg1 must fit; the
		// alias-only frame of msg2 must exceed it.
		maxPkt := frameLen([]byte(topic), nil, len(p2))
		if frameLen([]byte(topic), aliasProps, len(p1)) > maxPkt {
			t.Fatal("test setup: binding frame of msg1 should fit")
		}
		if frameLen(nil, aliasProps, len(p2)) <= maxPkt {
			t.Fatal("test setup: alias-only frame of msg2 should exceed maxPkt")
		}
		o := testMQTTDefaultOptionsV5()
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)

		cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mpza", cleanStart: true, props: mps(uint32(maxPkt))},
			o.MQTT.Host, o.MQTT.Port)
		defer cs.Close()
		testMQTTReadConnAckV5(t, rs)
		testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "z", opts: 0}})
		testMQTTFlush(t, cs, nil, rs)

		cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mpzap", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer cp.Close()
		testMQTTReadConnAckV5(t, rp)

		testMQTTPubV5Props(t, cp, rp, 0, false, 0, topic, []byte(p1), nil) // binds alias 1
		testMQTTPubV5Props(t, cp, rp, 0, false, 0, topic, []byte(p2), nil) // alias-only too big -> full topic
		testMQTTPubV5Props(t, cp, rp, 0, false, 0, topic, []byte(""), nil) // small -> alias-only again

		_, tp, al, _, _ := testMQTTReadOutPub(t, rs)
		if tp != topic || al != 1 {
			t.Fatalf("msg1: topic=%q alias=%d, want binding alias 1", tp, al)
		}
		_, tp, al, _, pl := testMQTTReadOutPub(t, rs)
		if tp != topic || al != 0 || string(pl) != p2 {
			t.Fatalf("msg2: topic=%q alias=%d, want full topic no alias (binding kept)", tp, al)
		}
		_, tp, al, _, _ = testMQTTReadOutPub(t, rs)
		if tp != "" || al != 1 {
			t.Fatalf("msg3: topic=%q alias=%d, want alias-only (binding survived)", tp, al)
		}
	})

	t.Run("plain-frame-exceeds-drops-without-binding", func(t *testing.T) {
		topic := "mpz/cc"
		small := strings.Repeat("s", 40)
		big := strings.Repeat("b", 60)
		// max = binding frame of the small message (fits exactly). The big message's
		// plain fallback must exceed it so it is dropped entirely.
		maxPkt := frameLen([]byte(topic), aliasProps, len(small))
		if frameLen([]byte(topic), nil, len(big)) <= maxPkt {
			t.Fatal("test setup: plain frame of big message should exceed maxPkt")
		}
		o := testMQTTDefaultOptionsV5()
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)

		cs, rs := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mpzc", cleanStart: true, props: mps(uint32(maxPkt))},
			o.MQTT.Host, o.MQTT.Port)
		defer cs.Close()
		testMQTTReadConnAckV5(t, rs)
		testMQTTSubV5(t, cs, rs, 1, []mqttV5SubFilter{{topic: "mpz/#", opts: 0}})
		testMQTTFlush(t, cs, nil, rs)

		cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "mpzcp", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		defer cp.Close()
		testMQTTReadConnAckV5(t, rp)

		// big is dropped (plain fallback exceeds the limit) and must not bind an
		// alias; small then arrives first as a fresh full-topic binding (alias 1).
		testMQTTPubV5Props(t, cp, rp, 0, false, 0, topic, []byte(big), nil)
		testMQTTPubV5Props(t, cp, rp, 0, false, 0, topic, []byte(small), nil)

		_, tp, al, _, pl := testMQTTReadOutPub(t, rs)
		if tp != topic || al != 1 || string(pl) != small {
			t.Fatalf("first delivery: topic=%q alias=%d payload=%q, want the small message re-binding (big dropped, no alias committed)", tp, al, pl)
		}
	})
}

// mqttInjectTopicAlias appends a Topic Alias to a raw properties block, or
// synthesizes one, and reports ok=false on a structurally invalid block.
func TestMQTTInjectTopicAlias(t *testing.T) {
	t.Parallel()
	reparse := func(t *testing.T, block []byte) *mqttProperties {
		t.Helper()
		r := &mqttReader{}
		r.reset(block)
		p, err := r.readProperties(mqttPropsContextPubOut)
		if err != nil || r.hasMore() {
			t.Fatalf("re-parse: err=%v hasMore=%v", err, r.hasMore())
		}
		return p
	}

	// nil/empty input synthesizes a block with just the alias.
	for _, in := range [][]byte{nil, {0}} {
		out, ok := mqttInjectTopicAlias(in, 7)
		if !ok {
			t.Fatalf("expected ok for input %v", in)
		}
		p := reparse(t, out)
		if p == nil || !p.present[mqttPropTopicAlias] || p.topicAlias != 7 {
			t.Fatalf("synthesized block missing alias: %+v", p)
		}
	}

	// An existing block gains the alias while keeping its other properties. Use a
	// block that already carries a Subscription Identifier (as it would after
	// mqttInjectSubID) to prove the helper does not reject it.
	withSubID := mqttInjectSubID(nil, 5)
	out, ok := mqttInjectTopicAlias(withSubID, 3)
	if !ok {
		t.Fatal("expected ok for a block carrying a subID")
	}
	p := reparse(t, out)
	if p == nil || p.topicAlias != 3 || len(p.subIDs) != 1 || p.subIDs[0] != 5 {
		t.Fatalf("expected alias 3 and subID 5, got %+v", p)
	}

	// A block whose length prefix does not match its size is rejected.
	if _, ok := mqttInjectTopicAlias([]byte{0x7f, 0x01}, 1); ok {
		t.Fatal("expected ok=false for a malformed block")
	}
}

// A clean-start contender that meets an incumbent whose incarnation will not drain is
// TOLD 0x89, not just dropped (issue #40 unit 1). The whole disposition of that ceiling is
// "retry": nothing is detached, cleared or disposed, so the contender has to be able to
// tell a retryable refusal from a transport failure, and a bare socket close leaves
// that to the client's own guesswork. docs/CONFORMANCE.md states this reason.
func TestMQTTv5CleanStartDrainCeilingRefusesWithServerBusy(t *testing.T) {
	// The ceiling is restored only AFTER the server has shut down: the incumbent's close is
	// processed by the server after the test body returns, and its discard reads this global.
	// Restored first (defers run last-registered first), the restore raced that read.
	prev := mqttIncarnationDrainTimeout.Get()
	mqttIncarnationDrainTimeout.Set(300 * time.Millisecond)
	defer func() { mqttIncarnationDrainTimeout.Set(prev) }()

	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// The incumbent.
	ci := &mqttV5ConnInfo{clientID: "drainceiling", cleanStart: true}
	c, r := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)

	// An owner of the incumbent's incarnation that will not release: this stands for a
	// route admitted just before the takeover and still in flight.
	asm := testMQTTGetAccountSessionManager(t, s, "drainceiling")
	asm.mu.RLock()
	sess := asm.sessByHash[getHash("drainceiling")]
	asm.mu.RUnlock()
	if sess == nil {
		t.Fatal("the incumbent's session must be resident for this fixture to mean anything")
	}
	sess.mu.Lock()
	tr := sess.leases
	sess.mu.Unlock()
	wedged, ok := tr.acquire()
	if !ok {
		t.Fatal("the incumbent's incarnation must admit an owner")
	}
	defer wedged.release()

	// The contender: same client ID, clean start, so it drives the retirement.
	c2, r2 := testMQTTConnectV5(t, ci, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	_, reason, _ := testMQTTReadConnAckV5(t, r2)
	if reason != mqttReasonServerBusy {
		t.Fatalf("a drain-ceiling refusal must answer 0x%x (server busy, retry), got 0x%x",
			mqttReasonServerBusy, reason)
	}
}
