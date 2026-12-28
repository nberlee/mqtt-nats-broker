//go:build mqtt_fulltests

package mqtt

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

// Every register body this broker writes names the session object that admitted it (`claim`) and the
// session-record sequence it held (`claimseq`), at every phase of the delivery, and a body with a
// live action repeats both as the action's custodian. A broker of the same format version decides by
// them, so they are written although nothing in this one decides by them.
func TestEveryRegisterPhaseCarriesItsClaim(t *testing.T) {
	for _, tc := range []struct {
		name    string
		id      string
		deliver func(t *testing.T, b *testSharedBroker)
		states  []mqttInflightState
	}{
		{
			name: "QoS 2", id: "claim-fields-qos2",
			deliver: func(t *testing.T, b *testSharedBroker) {
				sub, subr, _, pi, _ := testQoS2Delivered(t, b.o, b.s, "claim-fields-qos2")
				b.completeExchange(t, sub, subr, pi)
			},
			states: []mqttInflightState{mqttInflightPublish, mqttInflightPubRelReady, mqttInflightPubRelTerminal},
		},
		{
			name: "shared QoS 1", id: "claim-fields-shared",
			deliver: func(t *testing.T, b *testSharedBroker) {
				sub, subr := b.member(t, "claim-fields-shared", 300)
				b.publish(t, 1, "payload")
				_, pi := testMQTTReadPublishV5(t, subr, b.topic, []byte("payload"))
				testMQTTSendPIPacket(mqttPacketPubAck, t, sub, pi)
			},
			states: []mqttInflightState{mqttInflightPublish, mqttInflightPublishTerminal},
		},
		{
			name: "retained QoS 1", id: "claim-fields-retained",
			deliver: func(t *testing.T, b *testSharedBroker) {
				pub, pubr := testMQTTConnect(t, &mqttConnInfo{clientID: "claim-fields-retained-pub", cleanSess: true},
					b.o.MQTT.Host, b.o.MQTT.Port)
				defer pub.Close()
				testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)
				testMQTTPublish(t, pub, pubr, 1, false, true, "foo", 1, []byte("payload"))
				sub, subr := testInflightSubscriber(t, b.o, "claim-fields-retained", 1)
				t.Cleanup(func() { sub.Close() })
				pi := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQos1|mqttPubFlagRetain, []byte("payload"))
				testMQTTSendPIPacket(mqttPacketPubAck, t, sub, pi)
			},
			states: []mqttInflightState{mqttInflightPublish, mqttInflightPublishTerminal},
		},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			b := testSharedSetup(t, tc.id+"-setup")
			// The bodies as they were WRITTEN: the stream keeps only each subject's last.
			writes, err := b.s.nrc.SubscribeSync(mqttInflightStreamSubjectPrefix + getHash(tc.id) + ".>")
			if err != nil {
				t.Fatalf("watch the register subjects: %v", err)
			}
			defer func() { _ = writes.Unsubscribe() }()
			if err := b.s.nrc.Flush(); err != nil {
				t.Fatalf("flush the watch: %v", err)
			}
			tc.deliver(t, b)

			seen, tokened := map[mqttInflightState]bool{}, false
			checkFor(t, 10*time.Second, time.Millisecond, func() error {
				m, err := writes.NextMsg(100 * time.Millisecond)
				if err == nil && !strings.HasSuffix(m.Subject, "."+mqttInflightMarkerSuffix) && len(m.Data) > 0 {
					var r mqttInflightRecord
					if jerr := json.Unmarshal(m.Data, &r); jerr != nil {
						t.Fatalf("a register body on %q does not decode: %v", m.Subject, jerr)
					}
					if r.Claim == _EMPTY_ || r.ClaimSeq == 0 {
						t.Fatalf("a register at %q was written without its claim: %s", r.State, m.Data)
					}
					if r.ActionToken != _EMPTY_ {
						tokened = true
						if r.ActionClaim != r.Claim || r.ActionClaimSeq != r.ClaimSeq {
							t.Fatalf("a live action at %q does not repeat the claim: %s", r.State, m.Data)
						}
					}
					seen[r.State] = true
				}
				for _, st := range tc.states {
					if !seen[st] {
						return fmt.Errorf("no register was written at %q yet, saw %v", st, seen)
					}
				}
				if !tokened {
					return fmt.Errorf("no register was written with a live action yet")
				}
				return nil
			})
		})
	}
}
