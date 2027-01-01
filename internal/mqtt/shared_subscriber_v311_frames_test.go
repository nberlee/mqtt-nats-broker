// Copyright 2026 Nico Berlee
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
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
)

// A shared subscription exists in MQTT 5.0 only: to an MQTT 3.1.1 client "$share/g/t" is an ordinary
// filter on a topic of that name. testV311Frames is an MQTT 5.0 connection whose user reads and writes
// MQTT 3.1.1 packets, so a rig written against those can hold a shared subscription. It translates
// framing only. What the versions do differently stays the broker's MQTT 5.0 behavior: nothing is
// transmitted again on the same connection.
type testV311Frames struct {
	net.Conn
	in  []byte // read from the broker, not yet a whole packet
	out []byte // translated, not yet read by the test
}

// testMQTTConnectFor connects ci as MQTT 5.0 behind testV311Frames when filter is a shared one, and as
// MQTT 3.1.1 otherwise. The CONNACK has arrived and is still to be parsed, as after testMQTTConnect.
func testMQTTConnectFor(t testing.TB, filter string, ci *mqttConnInfo, host string, port int) (net.Conn, *mqttReader) {
	t.Helper()
	if !strings.HasPrefix(filter, "$share/") {
		return testMQTTConnect(t, ci, host, port)
	}
	if ci.will != nil || ci.tls {
		t.Fatalf("testMQTTConnectFor carries neither a Will nor TLS")
	}
	v5 := &mqttV5ConnInfo{clientID: ci.clientID, cleanStart: ci.cleanSess, keepAlive: ci.keepAlive, user: ci.user, pass: ci.pass}
	if !ci.cleanSess {
		v5.props = mqttV5PropsSessionExpiryReceiveMax(3600, 0)
	}
	c, _ := testMQTTConnectV5(t, v5, host, port)
	f := &testV311Frames{Conn: c}
	r := &mqttReader{reader: f}
	buf, err := testMQTTRead(f)
	if err != nil {
		t.Fatalf("Error reading: %v", err)
	}
	r.reset(buf)
	return f, r
}

// testV5PacketAt returns the first packet of b, its body, and what follows it; ok is false while b holds
// only a part of it.
func testV5PacketAt(b []byte) (first byte, body, rest []byte, ok bool) {
	if len(b) < 2 {
		return 0, nil, b, false
	}
	n, k := binary.Uvarint(b[1:]) // the Remaining Length's encoding is this one
	if k <= 0 || len(b) < 1+k+int(n) {
		return 0, nil, b, false
	}
	return b[0], b[1+k : 1+k+int(n)], b[1+k+int(n):], true
}

func testV311Packet(first byte, parts ...[]byte) []byte {
	n := 0
	for _, p := range parts {
		n += len(p)
	}
	out := binary.AppendUvarint([]byte{first}, uint64(n))
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

// testPublishHeadLen is the length of a PUBLISH's topic and packet identifier.
func testPublishHeadLen(first byte, body []byte) int {
	n := 2 + int(binary.BigEndian.Uint16(body))
	if mqttGetQoS(first&mqttPacketFlagMask) > 0 {
		n += 2
	}
	return n
}

func (f *testV311Frames) Write(b []byte) (int, error) {
	var out []byte
	for rest := b; len(rest) > 0; {
		first, body, next, ok := testV5PacketAt(rest)
		if !ok {
			return 0, fmt.Errorf("a write holds only a part of packet %x", rest)
		}
		rest = next
		head := -1 // where the property length goes
		switch first & mqttPacketMask {
		case mqttPacketSub, mqttPacketUnsub:
			head = 2
		case mqttPacketPub:
			head = testPublishHeadLen(first, body)
		}
		if head < 0 {
			out = append(out, testV311Packet(first, body)...)
			continue
		}
		out = append(out, testV311Packet(first, body[:head], []byte{0}, body[head:])...)
	}
	if _, err := f.Conn.Write(out); err != nil {
		return 0, err
	}
	return len(b), nil
}

func (f *testV311Frames) Read(p []byte) (int, error) {
	for len(f.out) == 0 {
		if first, body, rest, ok := testV5PacketAt(f.in); ok {
			out, err := testTranslateV5(first, body)
			f.in, f.out = rest, out
			if err != nil {
				return 0, err
			}
			continue
		}
		var buf [4096]byte
		n, err := f.Conn.Read(buf[:])
		if err != nil {
			return 0, err
		}
		f.in = append(f.in, buf[:n]...)
	}
	n := copy(p, f.out)
	f.out = f.out[n:]
	return n, nil
}

// testTranslateV5 is one packet of the broker as MQTT 3.1.1 frames it. An acknowledgement that carries a
// refusal has no MQTT 3.1.1 form, and a DISCONNECT is the connection's end.
func testTranslateV5(first byte, body []byte) ([]byte, error) {
	after := func(at int) []byte { // body behind the properties that begin at at
		n, k := binary.Uvarint(body[at:])
		return body[at+k+int(n):]
	}
	switch first & mqttPacketMask {
	case mqttPacketPub:
		head := testPublishHeadLen(first, body)
		return testV311Packet(first, body[:head], after(head)), nil
	case mqttPacketConnectAck:
		return testV311Packet(first, body[:2]), nil
	case mqttPacketSubAck:
		return testV311Packet(first, body[:2], after(2)), nil
	case mqttPacketUnsubAck:
		return testV311Packet(first, body[:2]), nil
	case mqttPacketPubAck, mqttPacketPubRec, mqttPacketPubRel, mqttPacketPubComp:
		if len(body) > 2 && body[2] >= mqttReasonUnspecifiedError {
			return nil, fmt.Errorf("packet %x refuses identifier %x with reason %#x", first, body[:2], body[2])
		}
		return testV311Packet(first, body[:2]), nil
	case mqttPacketDisconnect:
		return nil, io.EOF
	}
	return testV311Packet(first, body), nil
}
