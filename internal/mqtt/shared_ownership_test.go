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

package mqtt

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"math"
	"strings"
	"testing"
)

func testOwnership(qos byte) *mqttSharedOwnership {
	o := &mqttSharedOwnership{Epoch: "epoch", Group: mqttSharedGroupKey("g", "foo"), Inc: 3, Seq: 17, TS: 99, QoS: qos}
	if qos > 0 {
		o.Owner = &mqttSharedOwner{IDHash: getHash("c"), Gen: mqttNewSessGen(), Nonce: mqttNewInflightNonce()}
	}
	return o
}

// The ownership decoder accepts exactly the shapes this broker writes, on exactly their subject.
func TestSharedOwnershipDecoderIsClosed(t *testing.T) {
	subj := func(o *mqttSharedOwnership) string { return mqttSharedOwnershipSubject(o.Group, o.Inc, o.Seq) }
	for qos := byte(0); qos <= 2; qos++ {
		o := testOwnership(qos)
		b, _ := json.Marshal(o)
		got, err := mqttDecodeSharedOwnership(subj(o), b, "epoch")
		if err != nil || got.QoS != qos || (qos > 0 && !got.owns(o.Owner.IDHash, o.Owner.Gen, o.Owner.Nonce)) {
			t.Fatalf("QoS %d: %+v, %v", qos, got, err)
		}
	}
	for name, edit := range map[string]func(m map[string]any){
		"another epoch":              func(m map[string]any) { m["epoch"] = "other" },
		"another sequence":           func(m map[string]any) { m["seq"] = 18 },
		"no timestamp":               func(m map[string]any) { delete(m, "ts") },
		"timestamp zero":             func(m map[string]any) { m["ts"] = 0 },
		"QoS 3":                      func(m map[string]any) { m["qos"] = 3 },
		"QoS 0 with an owner":        func(m map[string]any) { m["qos"] = 0 },
		"QoS 1 without an owner":     func(m map[string]any) { m["qos"] = 1; delete(m, "owner") },
		"QoS 2 acquired":             func(m map[string]any) { m["acquired"] = true },
		"acquired null":              func(m map[string]any) { m["acquired"] = nil },
		"owner null":                 func(m map[string]any) { m["owner"] = nil },
		"owner without a generation": func(m map[string]any) { delete(m["owner"].(map[string]any), "gen") },
		"owner with another member":  func(m map[string]any) { m["owner"].(map[string]any)["pi"] = 1 },
		"another member":             func(m map[string]any) { m["extra"] = 1 },
	} {
		o := testOwnership(2)
		b, _ := json.Marshal(o)
		var m map[string]any
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatal(err)
		}
		edit(m)
		b, _ = json.Marshal(m)
		if got, err := mqttDecodeSharedOwnership(subj(o), b, "epoch"); err == nil {
			t.Errorf("%s: decoded as %+v", name, got)
		}
	}
}

// A sweep pass probes two incarnations, and every retired one gets its turn although each pass finds one
// more: a cursor that wraps at the changing count would step past the first one for good.
func TestLateOwnershipProbesReachEveryRetiredIncarnation(t *testing.T) {
	as := &mqttAccountSessionManager{}
	g := &mqttSharedGroupRecord{Group: mqttSharedGroupKey("g", "foo"), Next: 4}
	const oldest, passes = 3, 40
	seen := map[uint64]int{}
	for range passes {
		incs := as.lateOwnershipProbes(g)
		if len(incs) == 0 || incs[0] != g.Next-1 {
			t.Fatalf("a pass over %d incarnations probes %v, want the newest first", g.Next-1, incs)
		}
		for _, inc := range incs {
			if g.classifyInc(inc) != mqttSharedIncRetired {
				t.Fatalf("a pass probes incarnation %d, which is not retired", inc)
			}
			seen[inc]++
		}
		g.Next++
	}
	for inc := uint64(1); inc <= oldest; inc++ {
		if seen[inc] < 3 {
			t.Fatalf("incarnation %d was probed %d times in %d passes, want it to come round", inc, seen[inc], passes)
		}
	}
	live := &mqttSharedGroupRecord{Group: "live", Next: 2, Live: &mqttSharedLive{Inc: 1, Holders: 1}}
	if incs := as.lateOwnershipProbes(live); len(incs) != 0 {
		t.Fatalf("a group that never retired an incarnation is probed at %v", incs)
	}
}

func testDeliveryBody(payload []byte) *mqttDeliveryBody {
	return &mqttDeliveryBody{Epoch: mqttNewInflightNonce(), IDHash: getHash("c"), Gen: mqttNewSessGen(),
		Nonce: mqttNewInflightNonce(), PI: 9, Seq: 17, TS: 99, Group: mqttSharedGroupKey("g", "foo"), Inc: 3,
		Subject: []byte("foo.bar"), Bytes: len(payload), Payload: payload}
}

// A body returns exactly the message it was given, and no other bytes pass for it.
func TestDeliveryBodyRoundTripAndDigest(t *testing.T) {
	for _, payload := range [][]byte{nil, []byte("hi"), []byte("\n{\"a\":1}\n\n"), bytes.Repeat([]byte{0xff, '\n', 0}, 50)} {
		b := testDeliveryBody(payload)
		b.Subject = []byte("a.\xff\"\n.b")
		data, digest, err := mqttEncodeDeliveryBody(b)
		if err != nil {
			t.Fatal(err)
		}
		got, err := mqttDecodeDeliveryBody(data, b.Epoch, b.IDHash, b.Gen, b.Nonce, digest)
		if err != nil || !bytes.Equal(got.Payload, payload) || !bytes.Equal(got.Subject, b.Subject) || got.PI != 9 {
			t.Fatalf("%q came back as %+v, %v", payload, got, err)
		}
		for i := range data {
			damaged := bytes.Clone(data)
			damaged[i] ^= 1
			if _, err := mqttDecodeDeliveryBody(damaged, b.Epoch, b.IDHash, b.Gen, b.Nonce, digest); err == nil {
				t.Fatalf("a body damaged at byte %d was accepted", i)
			}
		}
		if _, err := mqttDecodeDeliveryBody(data, b.Epoch, b.IDHash, b.Gen, mqttNewInflightNonce(), digest); err == nil {
			t.Fatal("a body was accepted for another exchange")
		}
	}
	for name, edit := range map[string]func(b *mqttDeliveryBody){
		"no subject":             func(b *mqttDeliveryBody) { b.Subject = nil },
		"no identifier":          func(b *mqttDeliveryBody) { b.PI = 0 },
		"another length":         func(b *mqttDeliveryBody) { b.Bytes++ },
		"no source":              func(b *mqttDeliveryBody) { b.Seq = 0 },
		"forbidden properties":   func(b *mqttDeliveryBody) { b.Props = []byte{2, mqttPropSubscriptionID, 1} },
		"an identifier too wide": func(b *mqttDeliveryBody) { b.SubID = mqttMaxVarInt + 1 },
	} {
		b := testDeliveryBody([]byte("hi"))
		edit(b)
		if _, _, err := mqttEncodeDeliveryBody(b); err == nil {
			t.Errorf("%s: encoded", name)
		}
	}
}

// The metadata bound holds with every fixed member at its widest: the size rules are built on it.
func TestDeliveryBodyMetadataStaysWithinItsBound(t *testing.T) {
	b := testDeliveryBody(nil)
	b.PI, b.Seq, b.TS, b.Inc = math.MaxUint16, math.MaxUint64, math.MaxInt64, math.MaxUint64
	b.SubID, b.Retain, b.Bytes = mqttMaxVarInt, true, 0
	b.Subject = []byte(strings.Repeat("s", 300))
	b.Gen, _ = mqttGenToken(math.MaxUint32, math.MaxUint32)
	if !mqttValidSessGen(b.Gen) {
		b.Gen = mqttNewSessGen()
	}
	data, _, err := mqttEncodeDeliveryBody(b)
	if err != nil {
		t.Fatal(err)
	}
	fixed := len(data) - base64.StdEncoding.EncodedLen(len(b.Subject)) + len(`,"props":""`) + len("2147483647") - 1
	if fixed > mqttBodyFixedMetaMax {
		t.Fatalf("the fixed metadata takes %d bytes, above the bound of %d", fixed, mqttBodyFixedMetaMax)
	}
	t.Logf("fixed metadata: %d of %d bytes", fixed, mqttBodyFixedMetaMax)
}

// What a PUBLISH is accepted within covers what its shared delivery stores, header included.
func TestQoS2PublishBudgetsItsSharedBody(t *testing.T) {
	pp := &mqttPublish{topic: []byte("a/b"), subject: []byte("a.b"), mapped: []byte("tenant.one.a.b"),
		props: []byte{3, mqttPropContentType, 0, 0}, msg: bytes.Repeat([]byte("x"), 700), sz: 700}
	pp.props = mqttValidateForwardProps(pp.props)
	if pp.props == nil {
		t.Fatal("fixture: the properties are not forwardable")
	}
	b := testDeliveryBody(pp.msg)
	b.Subject, b.Props, b.Bytes = pp.mapped, pp.props, len(pp.msg)
	b.PI, b.Seq, b.TS, b.Inc, b.SubID, b.Retain = math.MaxUint16, math.MaxUint64, math.MaxInt64, math.MaxUint64, mqttMaxVarInt, true
	data, _, err := mqttEncodeDeliveryBody(b)
	if err != nil {
		t.Fatal(err)
	}
	member, _ := mqttFrameBatchWrite(0, data, mqttNewInflightNonce(), mqttAtomicBatchMessages-1, false)
	form := mqttQoS2FormCandidates(pp, mqttComputeNatsMsgSize(pp, false, 0, _EMPTY_, false, _EMPTY_, _EMPTY_), false, _EMPTY_)["shared body"]
	if len(member) > form {
		t.Fatalf("the stored message takes %d bytes, above the %d a PUBLISH is accepted within", len(member), form)
	}
}
