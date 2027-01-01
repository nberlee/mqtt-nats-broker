//go:build mqtt_fulltests

package mqtt

import (
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// A successor acknowledges a source of the QoS 2 window on the delivery its record names, which can be
// older than the consumer's last one. nats-server settles that message all the same, and no other: its
// NAK half is TestAStaleDeliverySequencesNakRedeliversItsSource.
func TestAnAcknowledgementOnAnOlderDeliverySettlesItsOwnMessage(t *testing.T) {
	t.Parallel()
	_, nc, _ := testBackupNATS(t, testBackupStoreDir(t))
	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := js.AddStream(&nats.StreamConfig{Name: mqttStreamName, Subjects: []string{"older.>"}, Retention: nats.InterestPolicy}); err != nil {
		t.Fatal(err)
	}
	sub, err := nc.SubscribeSync("older-deliveries")
	if err != nil {
		t.Fatal(err)
	}
	const dur = "older"
	if _, err := js.AddConsumer(mqttStreamName, &nats.ConsumerConfig{Durable: dur, DeliverSubject: "older-deliveries",
		AckPolicy: nats.AckExplicitPolicy, AckWait: time.Second, FilterSubject: "older.>"}); err != nil {
		t.Fatal(err)
	}
	const messages = 2 // two pending, so an answer applied to the wrong one shows
	for i := range messages {
		if _, err := js.Publish("older.msg", fmt.Append(nil, i)); err != nil {
			t.Fatal(err)
		}
	}
	latest := map[uint64]uint64{}
	for range 2 * messages { // each offered, and offered again at its AckWait
		m, err := sub.NextMsg(10 * time.Second)
		if err != nil {
			t.Fatal(err)
		}
		sseq, dseq, _, _, _ := ackReplyInfo(m.Reply)
		latest[sseq] = dseq
	}
	if latest[1] <= messages || latest[2] <= messages {
		t.Fatalf("fixture: both messages must have been offered again: %v", latest)
	}

	if _, err := nc.Request(mqttRestoredSourceReply(dur, 1, 1), AckAck, 5*time.Second); err != nil {
		t.Fatalf("the acknowledgement was not confirmed: %v", err)
	}
	checkFor(t, 5*time.Second, 20*time.Millisecond, func() error {
		ci, err := js.ConsumerInfo(mqttStreamName, dur)
		if err != nil {
			return err
		}
		if ci.AckFloor.Stream != 1 || ci.NumAckPending != 1 {
			return fmt.Errorf("the acknowledgement floor is %d with %d pending, want message 1 settled and 2 pending", ci.AckFloor.Stream, ci.NumAckPending)
		}
		return nil
	})
	if _, err := js.GetMsg(mqttStreamName, 2); err != nil {
		t.Fatalf("the acknowledgement of message 1 took message 2: %v", err)
	}
}
