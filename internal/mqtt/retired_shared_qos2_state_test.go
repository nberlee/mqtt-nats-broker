package mqtt

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/nats-io/nuid"
)

// The stored state of the removed shared QoS 2 experiment, as the last broker that could write it
// wrote it. Nothing can produce these bytes any more, so they are literals: every decoder refuses
// them, and every row below adds ONE feature to a record that is otherwise admitted, so that a
// refusal is that feature's.

const (
	testRetiredID       = "affine-refusal"
	testRetiredIDHash   = "i2S7wn2l"
	testRetiredGen      = "AAAAAAAAAAAAAAAAAAAAAA"
	testRetiredNonce    = "CCCCCCCCCCCCCCCCCCCCCC"
	testRetiredEpoch    = "EEEEEEEEEEEEEEEEEEEEEE"
	testRetiredDurable  = "$MQTT_Q2AFF_i2S7wn2l_BBBBBBBBBBBBBBBBBBBBBB"
	testOrdinaryDurable = "i2S7wn2l_BBBBBBBBBBBBBBBBBBBBBB"
	testRetiredClaim    = "$MQTT.qos2.assign.$MQTT_SHARED_JAj9Z9wBu7h16hWW_1.7"
	testRetiredCopy     = "$MQTT.out.q2.i2S7wn2l.BBBBBBBBBBBBBBBBBBBBBB.t1pF9D8VJ0wCxJU2.DDDDDDDDDDDDDDDDDDDDDD"
	testRetiredConsumer = `{"durable_name":"$MQTT_Q2AFF_i2S7wn2l_BBBBBBBBBBBBBBBBBBBBBB","deliver_policy":"new",` +
		`"ack_policy":"explicit","ack_wait":30000000000,"filter_subject":"$MQTT.out.q2.i2S7wn2l.BBBBBBBBBBBBBBBBBBBBBB.\u003e",` +
		`"replay_policy":"instant","max_ack_pending":1024,"deliver_subject":"$MQTT.deliver.q2.i2S7wn2l.BBBBBBBBBBBBBBBBBBBBBB",` +
		`"num_replicas":0}`
	testRetiredGuidance = "the session record carries state of the removed shared-subscription QoS 2 experiment, " +
		"which this broker does not support: stop this account's brokers and recreate the broker-owned " +
		"JetStream state (the $MQTT_* streams)"
)

// testRetiredRecordCase is one stored session record: members is what it carries beside its
// identity, and refused is the reason its refusal must give, empty for a record that is admitted.
type testRetiredRecordCase struct {
	name, members, refused string
}

func (tc testRetiredRecordCase) body(id, gen string, expiry uint32, disconnected int64) []byte {
	return []byte(fmt.Sprintf(`{"id":%q,"gen":%q,%s"expiry":%d,"disconnected":%d}`, id, gen, tc.members, expiry, disconnected))
}

// testRetiredRecordCases is the acceptance matrix, shared by every point that enforces it, so the
// refusals and the exemptions cannot drift apart between them.
func testRetiredRecordCases(t *testing.T) []testRetiredRecordCase {
	t.Helper()
	shared := func(qos ...byte) string {
		m := map[string]mqttSharedMembership{}
		for i, q := range qos {
			key := (&mqttFilter{shared: true, group: fmt.Sprintf("g%d", i), filter: "retired.topic"}).sessionKey()
			m[key] = testSharedMembership(key, q)
		}
		return `"shared_subs":` + string(testMustJSON(t, m)) + `,`
	}
	const key0 = "$share/g0/retired.topic"
	return []testRetiredRecordCase{
		{"both members, as they were written",
			shared(2) + `"q2aff":` + testRetiredConsumer + `,"q2affgen":"BBBBBBBBBBBBBBBBBBBBBB",`, "it has a q2aff member"},
		// Presence refuses, whatever the value: null and empty are shapes nothing wrote either.
		{"a consumer alone", `"q2aff":` + testRetiredConsumer + `,`, "it has a q2aff member"},
		{"a null consumer", `"q2aff":null,`, "it has a q2aff member"},
		{"an empty consumer", `"q2aff":{},`, "it has a q2aff member"},
		{"a generation alone", `"q2affgen":"BBBBBBBBBBBBBBBBBBBBBB",`, "it has a q2affgen member"},
		{"a null generation", `"q2affgen":null,`, "it has a q2affgen member"},
		{"an empty generation", `"q2affgen":"",`, "it has a q2affgen member"},
		// A shared grant is at most QoS 1. Above 2 is refused by the same rule: the restore would
		// clamp such a value down to 2.
		{"shared membership at QoS 2", shared(2), `shared subscription "` + key0 + `" has QoS 2`},
		{"shared membership at QoS 3", shared(3), `shared subscription "` + key0 + `" has QoS 3`},
		{"shared membership at QoS 255", shared(255), `shared subscription "` + key0 + `" has QoS 255`},
		{"one shared membership at QoS 2 among QoS 1 and 0", shared(2, 1, 0), `shared subscription "` + key0 + `" has QoS 2`},
		{"the consumer under a plain subscription",
			`"subs":{"retired.plain":2},"cons":{"retired.plain":` + testRetiredConsumer + `},`,
			`subscription "retired.plain" names consumer "` + testRetiredDurable + `"`},
		{"the consumer under a drain",
			`"drains":{"retired.plain":{"cons":` + testRetiredConsumer + `}},`,
			`drain "retired.plain" names consumer "` + testRetiredDurable + `"`},
		// The guard against refusing too much.
		{"shared membership at QoS 0", shared(0), _EMPTY_},
		{"shared membership at QoS 1", shared(1), _EMPTY_},
		{"plain QoS 2 subscription", `"subs":{"retired.plain":2},`, _EMPTY_},
		{"no subscriptions", _EMPTY_, _EMPTY_},
	}
}

func testRetiredRefusal(id, why string) string {
	return fmt.Sprintf("session %q: %s: %s", id, why, testRetiredGuidance)
}

// The one decode every typed reader of a session record passes through refuses the record and
// leaves nothing of it in the receiver.
func TestSessionDecodeRefusesRetiredSharedQoS2State(t *testing.T) {
	t.Parallel()
	for _, tc := range testRetiredRecordCases(t) {
		t.Run(tc.name, func(t *testing.T) {
			body := tc.body(testRetiredID, testRetiredGen, mqttSessionNeverExpire, 0)
			ps := &mqttPersistedSession{}
			err := json.Unmarshal(body, ps)
			if tc.refused == _EMPTY_ {
				if err != nil {
					t.Fatalf("a supported record was refused: %v", err)
				}
				if ps.ID != testRetiredID || ps.Gen != testRetiredGen {
					t.Fatalf("the record decoded to %+v", ps)
				}
				return
			}
			if !errors.Is(err, errMQTTSessRecordRetiredSharedQoS2) {
				t.Fatalf("the decode returned %v, want the refusal", err)
			}
			if want := testRetiredRefusal(testRetiredID, tc.refused); err.Error() != want {
				t.Fatalf("the refusal reads\n got: %v\nwant: %s", err, want)
			}
			if got := string(testMustJSON(t, ps)); got != string(testMustJSON(t, &mqttPersistedSession{})) {
				t.Fatalf("a refused record left content behind: %s", got)
			}
			// What it references is still readable, for the walks that protect resources by it.
			refs, rerr := mqttRetiredSessionReferences(body)
			if rerr != nil || refs.ID != testRetiredID || refs.Gen != testRetiredGen {
				t.Fatalf("the references of a refused record read as %+v (%v)", refs, rerr)
			}
		})
	}
}

// An in-flight register naming the experiment's consumer, or either of its two members, is not
// decoded: a slot this broker cannot read is one it never acts on.
func TestInflightRegisterDecodeRefusesRetiredSharedQoS2State(t *testing.T) {
	t.Parallel()
	register := func(dur, extra string) string {
		return `{"pi":1,"dur":"` + dur + `","seq":9,"qos":2,"nonce":"CCCCCCCCCCCCCCCCCCCCCC","lin":"CCCCCCCCCCCCCCCCCCCCCC",` +
			`"source_ack_reply":"` + testInflightAckSubject(dur, 9, 1) + `","acq":0,"claim":"DDDDDDDDDDDDDDDDDDDDDD","claimseq":3,` +
			extra + `"state":"publish"}`
	}
	claim, cp := `"q2aff":"`+testRetiredClaim+`",`, `"q2affcopy":"`+testRetiredCopy+`",`
	for _, tc := range []struct {
		name, body, refused string
	}{
		{"an ordinary register", register(testOrdinaryDurable, _EMPTY_), _EMPTY_},
		{"as it was written", register(testRetiredDurable, claim+cp), "q2aff"},
		{"the assignment member", register(testOrdinaryDurable, claim), "q2aff"},
		{"the copy member", register(testOrdinaryDurable, cp), "q2affcopy"},
		{"the consumer alone", register(testRetiredDurable, _EMPTY_), "identity"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec, err := mqttDecodeInflightRecord([]byte(tc.body))
			if tc.refused == _EMPTY_ {
				if err != nil || rec == nil {
					t.Fatalf("a supported register was refused: %v", err)
				}
				return
			}
			if err == nil || rec != nil {
				t.Fatalf("the register decoded to %+v", rec)
			}
			if !strings.Contains(err.Error(), tc.refused) {
				t.Fatalf("the refusal %q does not name %q", err, tc.refused)
			}
		})
	}
	// The identity rule itself, on a register that is admissible down to its source ACK reply.
	ok := &mqttInflightRecord{PI: 1, Dur: testOrdinaryDurable, Seq: 9, QoS: 2, Nonce: testRetiredNonce, Lin: testRetiredNonce,
		SourceAckReply: testInflightAckSubject(testOrdinaryDurable, 9, 1), State: mqttInflightPublish}
	if !mqttInflightRecordIdentityOK(ok) {
		t.Fatal("fixture: the ordinary register must have an admissible identity")
	}
	retired := *ok
	retired.Dur, retired.SourceAckReply = testRetiredDurable, testInflightAckSubject(testRetiredDurable, 9, 1)
	if mqttInflightRecordIdentityOK(&retired) {
		t.Fatal("a register whose source is the experiment's consumer was admitted")
	}
}

// A stored PUBREL that names an assignment of the experiment, or its consumer as the source, is
// refused: no code can continue the exchange it belongs to.
func TestStoredPubRelDecodeRefusesRetiredSharedQoS2State(t *testing.T) {
	t.Parallel()
	pubRel := func(dur string, extra ...string) []byte {
		lines := append([]string{"NATS/1.0", "Nmqtt-PubRel:1", "Nmqtt-Q2Owner:" + testRetiredNonce,
			"Nmqtt-Q2SrcDur:" + dur, "Nmqtt-Q2SrcSeq:9"}, extra...)
		return []byte(strings.Join(lines, "\r\n") + "\r\n\r\n")
	}
	claim, cp := "Nmqtt-Q2AffClaim:"+testRetiredClaim, "Nmqtt-Q2AffCopy:"+testRetiredCopy
	for _, tc := range []struct {
		name    string
		hdr     []byte
		refused string
	}{
		{"an ordinary PUBREL", pubRel(testOrdinaryDurable), _EMPTY_},
		{"as it was written", pubRel(testRetiredDurable, claim, cp), "names an assignment"},
		{"the assignment header", pubRel(testOrdinaryDurable, claim), "names an assignment"},
		{"the copy header", pubRel(testOrdinaryDurable, cp), "names an assignment"},
		{"an empty assignment header", pubRel(testOrdinaryDurable, "Nmqtt-Q2AffClaim:"), "names an assignment"},
		{"the consumer alone", pubRel(testRetiredDurable), "names source consumer"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := mqttDecodeStoredPubRel(tc.hdr)
			if tc.refused == _EMPTY_ {
				if err != nil {
					t.Fatalf("a supported PUBREL was refused: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.refused) ||
				!strings.Contains(err.Error(), "shared-subscription QoS 2 experiment") {
				t.Fatalf("the decode returned %v, want the refusal %q", err, tc.refused)
			}
		})
	}
}

// An outbound resource of the experiment's kind, or carrying either of its members, is refused.
func TestOutboundResourceDecodeRefusesRetiredSharedQoS2State(t *testing.T) {
	t.Parallel()
	// The tenure is a source consumer's own: the experiment's resource carried none.
	const tenure = `,"prov_tenure":"FFFFFFFFFFFFFFFFFFFFFF"`
	resource := func(kind, name, extra string) string {
		return `{"id":"affine-refusal","epoch":"EEEEEEEEEEEEEEEEEEEEEE","gen":"AAAAAAAAAAAAAAAAAAAAAA",` +
			`"inc":"CCCCCCCCCCCCCCCCCCCCCC","kind":"` + kind + `","name":"` + name + `","state":1,"prov":1,"deps":[]` + extra + `}`
	}
	affGen, pubRelDur := `,"aff_gen":"BBBBBBBBBBBBBBBBBBBBBB"`, `,"pubrel_dur":"$MQTT_PUBREL_i2S7wn2l_AAAAAAAAAAAAAAAAAAAAAA"`
	source := string(mqttResourceSourceConsumer)
	for _, tc := range []struct {
		name, body, refused string
	}{
		{"a source consumer", resource(source, testOrdinaryDurable, tenure), _EMPTY_},
		{"as it was written", resource("affine", testRetiredDurable, affGen+pubRelDur), "aff_gen"},
		{"the kind alone", resource("affine", testOrdinaryDurable, _EMPTY_), `unsupported kind "affine"`},
		{"the generation member", resource(source, testOrdinaryDurable, tenure+affGen), "aff_gen"},
		{"the PUBREL consumer member", resource(source, testOrdinaryDurable, tenure+pubRelDur), "pubrel_dur"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := mqttDecodeOutboundResource([]byte(tc.body), testRetiredID, testRetiredEpoch, testRetiredGen, testRetiredNonce)
			if tc.refused == _EMPTY_ {
				if err != nil {
					t.Fatalf("a supported resource was refused: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.refused) {
				t.Fatalf("the decode returned %v, want a refusal naming %q", err, tc.refused)
			}
		})
	}
}

// A QoS 1 checkpoint entry never names the experiment's consumer.
func TestQoS1CheckpointRefusesARetiredSharedQoS2Consumer(t *testing.T) {
	t.Parallel()
	body := func(dur string) string {
		return `{"v":1,"t":"` + testQoS1CkNonce('T') + `","c":false,"e":[{"d":"o","p":1,"n":"` + testQoS1CkNonce('a') +
			`","u":"` + dur + `","q":4}]}`
	}
	if _, err := mqttDecodeQoS1Checkpoint([]byte(body(testOrdinaryDurable))); err != nil {
		t.Fatalf("a supported checkpoint was refused: %v", err)
	}
	if _, err := mqttDecodeQoS1Checkpoint([]byte(body(testRetiredDurable))); !errors.Is(err, errMQTTQoS1CheckpointMalformed) {
		t.Fatalf("a checkpoint naming the experiment's consumer decoded: %v", err)
	}
}

// The records this broker writes are byte-identical to those of the previous release of the same
// format, whose brokers read them: removing the experiment removed no field a supported record has.
func TestSupportedRecordBytesAreUnchangedByTheRemoval(t *testing.T) {
	t.Parallel()
	t.Run("register", func(t *testing.T) {
		const want = "NATS/1.0\r\nNats-Expected-Last-Subject-Sequence:0\r\n\r\n" +
			`{"pi":1,"dur":"i2S7wn2l_BBBBBBBBBBBBBBBBBBBBBB","seq":9,"qos":2,"nonce":"CCCCCCCCCCCCCCCCCCCCCC",` +
			`"lin":"CCCCCCCCCCCCCCCCCCCCCC","acq":0,"claim":"DDDDDDDDDDDDDDDDDDDDDD","claimseq":3,"state":"publish"}`
		got, _ := buildInflightRecord(0, &mqttInflightRecord{PI: 1, Dur: testOrdinaryDurable, Seq: 9, QoS: 2,
			Nonce: testRetiredNonce, Lin: testRetiredNonce, Claim: "DDDDDDDDDDDDDDDDDDDDDD", ClaimSeq: 3, State: mqttInflightPublish})
		if string(got) != want {
			t.Fatalf("the register is written as\n got: %q\nwant: %q", got, want)
		}
	})
	t.Run("PUBREL", func(t *testing.T) {
		const want = "NATS/1.0\r\nNmqtt-PubRel:1\r\nNmqtt-Q2Owner:CCCCCCCCCCCCCCCCCCCCCC\r\n" +
			"Nmqtt-Q2SrcDur:i2S7wn2l_BBBBBBBBBBBBBBBBBBBBBB\r\nNmqtt-Q2SrcSeq:9\r\nNats-Msg-Id:msgid\r\n\r\n"
		got, hdrLen := mqttNewCorrelatedPubRel(1, testRetiredNonce, testOrdinaryDurable, 9, "msgid")
		if string(got[:hdrLen]) != want {
			t.Fatalf("the PUBREL is written as\n got: %q\nwant: %q", got[:hdrLen], want)
		}
	})
	t.Run("session", func(t *testing.T) {
		const want = `{"id":"affine-refusal","gen":"AAAAAAAAAAAAAAAAAAAAAA","expiry":4294967295}`
		if got := string(testMustJSON(t, &mqttPersistedSession{ID: testRetiredID, Gen: testRetiredGen,
			ExpiryInterval: mqttSessionNeverExpire})); got != want {
			t.Fatalf("the session record is written as\n got: %s\nwant: %s", got, want)
		}
	})
}

// $MQTT_qos2assign is reserved and empty. Startup refuses a bundle whose stream HOLDS a record, and
// starts on one that was emptied: the count decides, not the last sequence, which an emptied
// stream keeps.
func TestStartupRefusesARecordOnTheAssignmentStream(t *testing.T) {
	_, nc := runNATS(t)
	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	start := func(node string) error {
		s := &Server{nrc: nc, opts: &Options{MQTT: MQTTOpts{StreamReplicas: 1}}, quitCh: make(chan struct{}),
			nodeName: node, willClaimStopCh: make(chan struct{})}
		s.running.Store(true)
		s.mqtt.sessmgr.sessions = make(map[string]*mqttAccountSessionManager)
		t.Cleanup(func() { close(s.quitCh) })
		_, err := s.getOrCreateMQTTAccountSessionManager(s.createInternalAccountClient())
		return err
	}
	if err := start("first"); err != nil {
		t.Fatalf("provisioning the streams: %v", err)
	}
	const claim = `{"winner":"i2S7wn2l","gen":"BBBBBBBBBBBBBBBBBBBBBB","gdur":"","sseq":0,"chash":"",` +
		`"nonce":"DDDDDDDDDDDDDDDDDDDDDD","copy":"","adur":"","phase":""}`
	if _, err := js.Publish(testRetiredClaim, []byte(claim)); err != nil {
		t.Fatalf("storing an assignment record: %v", err)
	}
	err = start("with-a-record")
	if err == nil || !strings.Contains(err.Error(), mqttQoS2AssignStreamName) ||
		!strings.Contains(err.Error(), "holds 1 record(s) of the removed shared-subscription QoS 2 experiment") {
		t.Fatalf("startup over an assignment record = %v, want the refusal", err)
	}
	if err := js.PurgeStream(mqttQoS2AssignStreamName); err != nil {
		t.Fatal(err)
	}
	si, err := js.StreamInfo(mqttQoS2AssignStreamName)
	if err != nil || si.State.Msgs != 0 || si.State.LastSeq == 0 {
		t.Fatalf("fixture: the emptied stream reads %+v (%v)", si, err)
	}
	if err := start("emptied"); err != nil {
		t.Fatalf("startup over an emptied assignment stream was refused: %v", err)
	}
}

// Nothing ever removes a refused record, so a walk of every session record must not end at one. Its
// own generation stays protected, and another session's orphaned inbound hold is still reclaimed.
func TestARefusedRecordDoesNotStopTheOrphanedQoS2Sweep(t *testing.T) {
	refused := testRetiredRecordCase{members: `"q2affgen":"BBBBBBBBBBBBBBBBBBBBBB",`}
	e := testNewOrphanEnv(t, "retired-record-holds")
	e.setGraces(t, 0, 0)
	hold := e.hold(t, 1, nuid.Next(), "payload")
	e.forget(t)
	subject := mqttSessStreamSubjectPrefix + e.asm.domainTk + getHash(testRetiredID)
	body := refused.body(testRetiredID, testRetiredGen, mqttSessionNeverExpire, 0)
	if _, err := e.asm.jsa.storeMsg(subject, 0, body); err != nil {
		t.Fatal(err)
	}
	refs, notServed, err := e.asm.buildSessionRefs()
	if err != nil || refs == nil {
		t.Fatalf("a refused record ended the walk: %v", err)
	}
	if !errors.Is(notServed, errMQTTSessRecordRetiredSharedQoS2) {
		t.Fatalf("the walk reported %v, want the refusal", notServed)
	}
	if _, ok := refs.inbound[mqttSessRefKey(testRetiredIDHash, testRetiredGen)]; !ok {
		t.Fatal("the refused record's own generation is not protected")
	}
	// The inbound half needs its quarantine pass first.
	for i := 0; i < 3; i++ {
		e.asm.sweepOrphanedQoS2State(e.s)
	}
	if e.holdPresent(t, hold) {
		t.Fatal("another session's orphaned hold stopped being reclaimed because of a refused record")
	}
	smsg, err := e.asm.jsa.loadLastMsgFor(mqttSessStreamName, subject)
	if err != nil || smsg == nil || string(smsg.Data) != string(body) {
		t.Fatalf("the sweep changed the refused record: %+v (%v)", smsg, err)
	}
}
