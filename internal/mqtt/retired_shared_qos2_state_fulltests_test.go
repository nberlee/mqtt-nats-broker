//go:build mqtt_fulltests

package mqtt

import (
	"bytes"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nuid"
)

// testStoreRetiredRecord stores the case's record for cid and returns a check that it stands exactly
// as stored.
func testStoreRetiredRecord(t *testing.T, asm *mqttAccountSessionManager, cid string, body []byte) func(what string) {
	t.Helper()
	if _, err := asm.jsa.storeSessionMsg(asm.domainTk, getHash(cid), 0, body); err != nil {
		t.Fatalf("storing the record: %v", err)
	}
	seq, _ := testLoadRawSessionMsg(t, asm, cid)
	return func(what string) {
		t.Helper()
		gotSeq, gotData := testLoadRawSessionMsg(t, asm, cid)
		if gotSeq != seq || !bytes.Equal(gotData, body) {
			t.Errorf("%s: the refused record changed (sequence %d to %d)\nbefore: %s\n after: %s", what, seq, gotSeq, body, gotData)
		}
	}
}

// The CONNECT is refused, with and without Clean Start, and the record stands byte for byte: the
// restore reads it before any clean start could discard it, and a discard would derive what to
// delete from the very content that was refused. A supported record resumes, which is what tells
// the rule from one that refuses too much.
func TestARetiredSharedQoS2RecordRefusesTheConnect(t *testing.T) {
	// Only the STARTUP sweep may run: a periodic pass could act between the write and the CONNECT.
	defer setMQTTSessionExpirySweepInterval(time.Hour)()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	asm := testReservedProbeASM(t, s, o)
	testMQTTSuppressRecordWatch(t, asm)
	connect := func(t *testing.T, cid string, cleanStart bool) (c interface{ Close() error }, r *mqttReader, refused func()) {
		t.Helper()
		conn, rd := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: cleanStart,
			props: mqttV5ConnPropsSessionExpiry(300)}, o.MQTT.Host, o.MQTT.Port)
		return conn, rd, func() { testMQTTExpectDisconnect(t, conn) }
	}
	for _, tc := range testRetiredRecordCases(t) {
		t.Run(tc.name, func(t *testing.T) {
			cid := "retired-connect-" + nuid.Next()
			// The record of a session a client really opened, so that the case's members are all that
			// separates a refused record from an admitted one. Never-expire keeps every expiry
			// mechanism away, so a changed record is the CONNECT's work.
			c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: true,
				props: mqttV5ConnPropsSessionExpiry(mqttSessionNeverExpire)}, o.MQTT.Host, o.MQTT.Port)
			if _, reason, _ := testMQTTReadConnAckV5(t, r); reason != mqttReasonSuccess {
				t.Fatalf("fixture: the session was not opened: reason 0x%02x", reason)
			}
			// An admitted shared membership has an acquisition behind it, which only a SUBSCRIBE
			// makes: its record is stored again exactly as the broker wrote it.
			members := tc.members
			if qos, ok := map[string]byte{"shared membership at QoS 0": 0, "shared membership at QoS 1": 1}[tc.name]; ok {
				members = _EMPTY_
				codes := testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "$share/g0/retired.topic", opts: qos}})
				if len(codes) != 1 || codes[0] != qos {
					t.Fatalf("fixture: SUBACK %v, want [%d]", codes, qos)
				}
			}
			testMQTTDisconnect(t, c, nil)
			c.Close()
			testBackupWaitDetached(t, s, cid)
			_, stored := testLoadRawSessionMsg(t, asm, cid)
			if has := bytes.Contains(stored, []byte("shared_subs")); has != (members == _EMPTY_ && tc.members != _EMPTY_) {
				t.Fatalf("fixture: the stored record's shared memberships are not the case's: %s", stored)
			}
			unchanged := testStoreRetiredRecord(t, asm, cid, append([]byte("{"+members), stored[1:]...))
			if tc.refused == _EMPTY_ {
				c, r, _ := connect(t, cid, false)
				defer c.Close()
				if _, reason, _ := testMQTTReadConnAckV5(t, r); reason != mqttReasonSuccess {
					t.Fatalf("a supported record was refused at CONNECT: reason 0x%02x", reason)
				}
				return
			}
			for _, cleanStart := range []bool{false, true} {
				c, _, refused := connect(t, cid, cleanStart)
				refused()
				c.Close()
				unchanged(fmt.Sprintf("after the refused CONNECT (cleanStart=%v)", cleanStart))
			}
			// Compared in full: a negated instruction contains every fragment of this one.
			seq, _ := testLoadRawSessionMsg(t, asm, cid)
			want := fmt.Sprintf("unmarshal of session record at sequence %d: %s", seq, testRetiredRefusal(cid, tc.refused))
			if _, _, err := asm.createOrRestoreSession(cid, s.getOpts()); err == nil || err.Error() != want {
				t.Fatalf("the restore's error\n got: %v\nwant: %s", err, want)
			}
		})
	}
}

// Both expiry routes leave the refused record alone. The startup sweep would stamp the disconnect
// time of a record whose client it takes for connected, and arm a timer; the timer would claim the
// record and delete it. The control is the same record without the refused member, on which the
// route does act.
func TestExpiryLeavesARetiredSharedQoS2RecordUntouched(t *testing.T) {
	defer setMQTTSessionExpirySweepInterval(time.Hour)()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	asm := testReservedProbeASM(t, s, o)
	testMQTTSuppressRecordWatch(t, asm)

	for _, member := range []string{`"q2affgen":"BBBBBBBBBBBBBBBBBBBBBB",`, _EMPTY_} {
		name := "refused"
		if member == _EMPTY_ {
			name = "control"
		}
		tc := testRetiredRecordCase{members: member}
		t.Run(name+"/startup sweep", func(t *testing.T) {
			cid := "retired-sweep-" + nuid.Next()
			body := tc.body(cid, mqttNewSessGen(), 300, 0)
			unchanged := testStoreRetiredRecord(t, asm, cid, body)
			asm.sweepSessionExpiries(s)
			asm.mu.Lock()
			_, armed := asm.pendingExpiries[getHash(cid)]
			asm.mu.Unlock()
			if member == _EMPTY_ {
				if _, got := testLoadRawSessionMsg(t, asm, cid); bytes.Equal(got, body) && !armed {
					t.Fatal("the sweep did not act on the supported record, so the refused one's survival proves nothing")
				}
				return
			}
			unchanged("after the startup sweep")
			if armed {
				t.Fatal("the sweep armed an expiry timer on a refused record")
			}
		})
		if member == _EMPTY_ {
			continue // TestRecordDrivenExpiryRefusesASharedConsumerRecord holds this route's control
		}
		t.Run(name+"/timer", func(t *testing.T) {
			cid := "retired-expire-" + nuid.Next()
			unchanged := testStoreRetiredRecord(t, asm, cid,
				tc.body(cid, mqttNewSessGen(), 1, time.Now().Add(-time.Hour).Unix()))
			asm.expireSessionFromRecord(s, getHash(cid), 0)
			unchanged("after the expiry timer")
		})
	}
}

// The orphaned-consumer sweep deletes by the ABSENCE of a reference across every session record, so
// it must neither end at a refused record, which nothing ever removes, nor ignore what the record
// references.
func TestARefusedRecordProtectsItsConsumersInTheOrphanSweep(t *testing.T) {
	for i, under := range []string{"cons", "drains"} {
		t.Run(under, func(t *testing.T) {
			e := testNewInflightEnv(t, "retired-record-consumers-"+strconv.Itoa(i))
			// Two plain consumers under RETIRED names: each is an orphan the sweep reclaims unless a
			// record references it.
			orphan := func(topic string) string {
				cl := testClaimedSourceConsumer(t, e, topic)
				if step, err := testStepUntil(t, e.sess, testRetireItem(cl), 10); step != mqttReclaimDone {
					t.Fatalf("the retirement did not finish: %v %v", step, err)
				}
				testRequireSourceRetired(t, e, cl.gen, cl.inc, cl.name)
				if _, err := e.asm.jsa.createDurableConsumer(&CreateConsumerRequest{Stream: mqttStreamName,
					Config: ConsumerConfig{Durable: cl.name, DeliverSubject: mqttSubPrefix + nuid.Next(),
						AckPolicy: AckExplicit, DeliverPolicy: DeliverNew,
						FilterSubject: mqttStreamSubjectPrefix + topic}}); err != nil {
					t.Fatalf("the late CREATE: %v", err)
				}
				return cl.name
			}
			kept, unreferenced := orphan("retired.record.kept"), orphan("retired.record.unreferenced")
			ref := `"cons":{"kept":{"durable_name":"` + kept + `"}},`
			if under == "drains" {
				ref = `"drains":{"kept":{"cons":{"durable_name":"` + kept + `"}}},`
			}
			tc := testRetiredRecordCase{members: ref + `"q2affgen":"BBBBBBBBBBBBBBBBBBBBBB",`}
			unchanged := testStoreRetiredRecord(t, e.asm, "retired-record-owner",
				tc.body("retired-record-owner", mqttNewSessGen(), mqttSessionNeverExpire, 0))

			e.asm.sweepOrphanedConsumersBefore(e.s, time.Now().Add(time.Minute))

			if testConsumerPresent(t, e, unreferenced) {
				t.Fatal("the sweep ended at the refused record: an orphan no record references was left")
			}
			if !testConsumerPresent(t, e, kept) {
				t.Fatal("the sweep deleted a consumer the refused record references")
			}
			unchanged("after the sweep")
		})
	}
}
