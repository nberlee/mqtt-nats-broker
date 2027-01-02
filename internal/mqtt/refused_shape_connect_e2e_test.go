//go:build mqtt_fulltests

package mqtt

import (
	"bytes"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"testing"
	"time"
)

const (
	testRefusedShapePlainTopic  = "rshape/plain"
	testRefusedShapeSharedTopic = "rshape/shared"
)

// testRefusedShapeRig is a broker with one client whose session holds a plain and a shared subscription
// and one unanswered shared QoS 1 delivery, and a publisher that stays connected.
type testRefusedShapeRig struct {
	s      *Server
	o      *Options
	id     string
	c      net.Conn
	r      *mqttReader
	pc     net.Conn
	pr     *mqttReader
	asm    *mqttAccountSessionManager
	gen    string
	plain  string // the plain subscription's consumer, and the shared group's
	shared string
	pi     uint16 // the unanswered delivery's identifier, and the lineage of its register
	lin    string
	puback uint16
}

func newTestRefusedShapeRig(t *testing.T, id string) *testRefusedShapeRig {
	t.Helper()
	o := testMQTTDefaultOptions()
	rig := &testRefusedShapeRig{s: testMQTTRunServer(t, o), o: o, id: id}
	t.Cleanup(func() { testMQTTShutdownServer(rig.s) })
	rig.started(t)
	rig.dial(t)
	rig.accepted(t, false)
	testMQTTSubV5(t, rig.c, rig.r, 1, []mqttV5SubFilter{{topic: testRefusedShapePlainTopic, opts: 1},
		{topic: "$share/g/" + testRefusedShapeSharedTopic, opts: 1}})
	rig.publish(t, testRefusedShapeSharedTopic, "held")
	rig.pi = rig.receive(t, 0, testRefusedShapeSharedTopic, "held")

	sid, err := mqttToNATSSubjectConversion([]byte(testRefusedShapePlainTopic), true)
	if err != nil {
		t.Fatal(err)
	}
	sess := testMQTTResidentSession(t, rig.s, id)
	sess.mu.Lock()
	rig.gen = sess.gen
	if cc := sess.cons[string(sid)]; cc != nil {
		rig.plain = cc.Durable
	}
	sess.mu.Unlock()
	rec, _, err := rig.asm.loadInflightRecord(mqttInflightSubject(getHash(id), rig.gen, rig.pi))
	if err != nil || rec == nil || rig.plain == _EMPTY_ {
		t.Fatalf("fixture: the held delivery's register %+v (%v), the plain consumer %q", rec, err, rig.plain)
	}
	rig.lin, rig.shared = rec.Lin, rec.Dur
	return rig
}

// started connects the publisher to the running broker, whose account manager serves the store reads.
func (rig *testRefusedShapeRig) started(t *testing.T) {
	t.Helper()
	rig.pc, rig.pr = testMQTTConnect(t, &mqttConnInfo{clientID: rig.id + "-pub", cleanSess: true}, rig.o.MQTT.Host, rig.o.MQTT.Port)
	pc := rig.pc
	t.Cleanup(func() { pc.Close() })
	testMQTTCheckConnAck(t, rig.pr, mqttConnAckRCConnectionAccepted, false)
	rig.asm = testMQTTGetAccountSessionManager(t, rig.s, rig.id+"-pub")
}

func (rig *testRefusedShapeRig) dial(t *testing.T) {
	t.Helper()
	rig.c, rig.r = testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: rig.id,
		props: []byte{mqttPropSessionExpiry, 0, 0, 0x0e, 0x10}}, rig.o.MQTT.Host, rig.o.MQTT.Port)
	c := rig.c
	t.Cleanup(func() { c.Close() })
}

// accepted requires the CONNACK of an accepted CONNECT, naming an existing session or a new one.
func (rig *testRefusedShapeRig) accepted(t *testing.T, resumed bool) {
	t.Helper()
	if present, reason, _ := testMQTTReadConnAckV5(t, rig.r); reason != mqttReasonSuccess || present != resumed {
		t.Fatalf("the CONNECT was answered 0x%x with session present %v, want success with %v", reason, present, resumed)
	}
}

func (rig *testRefusedShapeRig) publish(t *testing.T, topic, payload string) {
	t.Helper()
	rig.puback++
	testMQTTPublish(t, rig.pc, rig.pr, 1, false, false, topic, rig.puback, []byte(payload))
}

// receive requires the next packet to be the QoS 1 PUBLISH of payload, with dup as its DUP flag.
func (rig *testRefusedShapeRig) receive(t *testing.T, dup byte, topic, payload string) uint16 {
	t.Helper()
	b, gotTopic, got, pi, _ := testMQTTReadPubV5Packet(t, rig.r)
	flags := b & mqttPacketFlagMask
	if gotTopic != topic || string(got) != payload || flags != mqttPubQos1|dup {
		t.Fatalf("received %q %q with flags 0x%x, want %q %q with 0x%x", gotTopic, got, flags, topic, payload, mqttPubQos1|dup)
	}
	return pi
}

// last is the last record of subject, as it is stored.
func (rig *testRefusedShapeRig) last(t *testing.T, subject string) *StoredMsg {
	t.Helper()
	m, err := rig.asm.jsa.loadLastMsgFor(mqttSessStreamName, subject)
	if err != nil || m == nil {
		t.Fatalf("reading %q: %v", subject, err)
	}
	return m
}

// freshIsWithheld publishes to the plain subscription and requires that the delivery is withheld: its
// source is marked, and the connection's next packet is not it.
func (rig *testRefusedShapeRig) freshIsWithheld(t *testing.T) *mqttSession {
	t.Helper()
	rig.publish(t, testRefusedShapePlainTopic, "fresh")
	sess := testMQTTResidentSession(t, rig.s, rig.id)
	checkFor(t, 10*time.Second, 15*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		for k := range sess.deferred {
			if k.jsDur == rig.plain {
				return nil
			}
		}
		return errors.New("the fresh delivery was not withheld")
	})
	testMQTTFlush(t, rig.c, nil, rig.r)
	return sess
}

// testWithMember is the JSON object body with the member name set to value, or without it for no value.
func testWithMember(t *testing.T, body []byte, name, value string) []byte {
	t.Helper()
	var members map[string]json.RawMessage
	if err := json.Unmarshal(body, &members); err != nil {
		t.Fatalf("fixture: %q is no JSON object: %v", body, err)
	}
	if members[name] = json.RawMessage(value); value == _EMPTY_ {
		delete(members, name)
	}
	out, err := json.Marshal(members)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// TestAConnectOverAStoreWithARefusedShape: the store holds a shape this format does not define when its
// client connects. Each row plants one as raw bytes and restarts the broker, so that the CONNECT reads
// everything from the store. What the client then gets is the disposition of the record's class, and the
// planted record is left as it stands, neither repaired nor removed.
//
// Mutations, one per row: the shape is accepted again (the register's source arm, the drain's started
// key, the exchange's closed members, the resource's role and dependents) -> that row's outcome changes.
func TestAConnectOverAStoreWithARefusedShape(t *testing.T) {
	for _, tc := range []struct {
		name string
		// plant is the record's subject and its body.
		plant func(t *testing.T, rig *testRefusedShapeRig) (subject string, body []byte)
		// outcome is what the CONNECT that follows gets, from its CONNACK on.
		outcome func(t *testing.T, rig *testRefusedShapeRig, subject string)
	}{
		{"a register that names a plain consumer",
			// The held delivery's own register and exchange, as an ordinary delivery would have had them: a
			// broker that took the register's source would find a complete pair and act on it.
			func(t *testing.T, rig *testRefusedShapeRig) (string, []byte) {
				exchange := mqttExchangeSubject(getHash(rig.id), rig.gen, rig.lin)
				if _, err := rig.asm.jsa.storeMsg(exchange, 0, testWithMember(t, rig.last(t, exchange).Data, "shared_acq", "")); err != nil {
					t.Fatalf("planting the exchange: %v", err)
				}
				subject := mqttInflightSubject(getHash(rig.id), rig.gen, rig.pi)
				// Its consumer and the acknowledgement address of its source name the consumer alike.
				return subject, bytes.ReplaceAll(rig.last(t, subject).Data, []byte(rig.shared), []byte(rig.plain))
			},
			// Its identifier is reserved for no source, its delivery is not sent again, and nothing new is
			// allocated.
			func(t *testing.T, rig *testRefusedShapeRig, _ string) {
				rig.accepted(t, true)
				sess := rig.freshIsWithheld(t)
				sess.mu.Lock()
				hold := sess.pendingPublish[rig.pi]
				named := hold != nil && hold.jsDur != _EMPTY_
				sess.mu.Unlock()
				if hold == nil || named {
					t.Fatalf("identifier %d reserved: %v, for a source: %v; want it reserved for none", rig.pi, hold != nil, named)
				}
			}},
		{"a drain that names a started delivery",
			func(t *testing.T, rig *testRefusedShapeRig) (string, []byte) {
				subject := mqttSessStreamSubjectPrefix + rig.asm.domainTk + getHash(rig.id)
				return subject, testWithMember(t, rig.last(t, subject).Data, "drains",
					`{"gone":{"cons":{"durable_name":"gone"},"subject":"gone","qos":1,"started":[{"seq":41,"pi":9}]}}`)
			},
			// The session record is refused as a whole, and the CONNECT with it.
			func(t *testing.T, rig *testRefusedShapeRig, _ string) { testMQTTExpectRefusedResume(t, rig.c) }},
		{"an exchange with an index of holds",
			func(t *testing.T, rig *testRefusedShapeRig) (string, []byte) {
				subject := mqttExchangeSubject(getHash(rig.id), rig.gen, rig.lin)
				return subject, testWithMember(t, rig.last(t, subject).Data, "holds", `[{"inc":"inc-1","role":"source-replay"}]`)
			},
			// Nothing acts on the exchange: its delivery is not sent again and its identifier stays
			// reserved, and nothing new is allocated beside it.
			func(t *testing.T, rig *testRefusedShapeRig, subject string) {
				rig.accepted(t, true)
				sess := rig.freshIsWithheld(t)
				sess.mu.Lock()
				hold, uncertain := sess.pendingPublish[rig.pi], sess.custody.subjectUncertain(rig.gen, subject)
				sess.mu.Unlock()
				if hold == nil || !uncertain {
					t.Fatalf("identifier %d reserved: %v, its exchange recorded as uncertain: %v; want both", rig.pi, hold != nil, uncertain)
				}
			}},
		{"a source consumer with a dependent in a former role",
			func(t *testing.T, rig *testRefusedShapeRig) (string, []byte) {
				own, _, err := rig.asm.jsa.loadNameOwnership(rig.id, rig.asm.sessStreamEpoch, mqttOwnedStreamMsgs, rig.plain)
				if err != nil || own == nil {
					t.Fatalf("fixture: the ownership of %q: %+v, %v", rig.plain, own, err)
				}
				subject := mqttResourceSubject(getHash(rig.id), own.OwnerGen, own.OwnerInc)
				return subject, testWithMember(t, rig.last(t, subject).Data, "deps",
					`[{"nonce":"`+mqttNewInflightNonce()+`","role":"source-replay"}]`)
			},
			// Deliveries do not need the record. The retirement of its consumer does, so an UNSUBSCRIBE
			// succeeds and the consumer stays.
			func(t *testing.T, rig *testRefusedShapeRig, subject string) {
				rig.accepted(t, true)
				rig.receive(t, mqttPubFlagDup, testRefusedShapeSharedTopic, "held")
				testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, rig.pi)
				rig.publish(t, testRefusedShapePlainTopic, "fresh")
				testMQTTSendPIPacket(mqttPacketPubAck, t, rig.c, rig.receive(t, 0, testRefusedShapePlainTopic, "fresh"))

				withheld := make(chan struct{}, 1)
				step := func(k mqttRetainedReclaimKey, s mqttReclaimStep, err error) {
					if strings.HasSuffix(subject, "."+k.inc) && s == mqttReclaimWithheld && err != nil &&
						strings.Contains(err.Error(), "source-replay") {
						select {
						case withheld <- struct{}{}:
						default:
						}
					}
				}
				testMQTTResidentSession(t, rig.s, rig.id).testReclaimAfterStep.Store(&step)
				if codes := testMQTTUnsubV5(t, rig.c, rig.r, 2, []string{testRefusedShapePlainTopic}); len(codes) != 1 || codes[0] != mqttReasonSuccess {
					t.Fatalf("the UNSUBSCRIBE was answered % x", codes)
				}
				select {
				case <-withheld:
				case <-time.After(15 * time.Second):
					t.Fatal("no step of the consumer's retirement was withheld for its record")
				}
				if !testDurableExists(t, rig.s, rig.plain) {
					t.Fatal("the consumer was deleted over a resource record nothing could read")
				}
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newTestRefusedShapeRig(t, "refused-shape")
			rig.c.Close()
			testReconcileClientGone(t, rig.s, rig.id)
			subject, body := tc.plant(t, rig)
			if _, err := rig.asm.jsa.storeMsg(subject, 0, body); err != nil {
				t.Fatalf("planting the record: %v", err)
			}
			planted := rig.last(t, subject)
			if !bytes.Equal(planted.Data, body) {
				t.Fatalf("fixture: %q is not the last record of %q", body, subject)
			}

			rig.s = testRestartPreservingStore(t, rig.s, rig.o)
			rig.started(t)
			rig.dial(t)
			tc.outcome(t, rig, subject)
			if now := rig.last(t, subject); now.Sequence != planted.Sequence || !bytes.Equal(now.Data, planted.Data) {
				t.Fatalf("the planted record of %q was replaced: sequence %d %q, want %d %q", subject, now.Sequence, now.Data,
					planted.Sequence, planted.Data)
			}
		})
	}
}
