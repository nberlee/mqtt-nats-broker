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

//go:build mqtt_fulltests

package mqtt

import (
	"encoding/binary"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nuid"
)

// An acknowledgement that got no confirmation is begun again only after a pause, which doubles while none is
// confirmed and is the window's own: a refusal that comes at once ends the acknowledger and the observer at
// once, and a pause that one of them kept would start over with each. The consumer here answers every read,
// and nobody listens where the first delivery's acknowledgement goes, so the server refuses it as fast as it
// is sent.
func TestQoS2WindowPausesBeforeItAcknowledgesAgain(t *testing.T) {
	r := newTestOrderRig(t, _EMPTY_, 100)
	js, err := r.s.nrc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	dur, subject := r.sess.idHash+"_"+nuid.Next(), mqttStreamSubjectPrefix+"retry.pace"
	if _, err := js.AddConsumer(mqttStreamName, &nats.ConsumerConfig{Durable: dur, AckPolicy: nats.AckExplicitPolicy,
		DeliverPolicy: nats.DeliverNewPolicy, FilterSubject: subject, AckWait: time.Hour}); err != nil {
		t.Fatal(err)
	}
	// The first message is never acknowledged, and holds the consumer's floor below the two deliveries.
	var replies []string
	for range 3 {
		if _, err := js.Publish(subject, []byte("0")); err != nil {
			t.Fatal(err)
		}
		next, err := r.s.nrc.Request(fmt.Sprintf("$JS.API.CONSUMER.MSG.NEXT.%s.%s", mqttStreamName, dur), []byte("1"), 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		replies = append(replies, next.Reply)
	}
	nowhere := r.sess.idHash + "_" + nuid.Next()
	refused, answered := strings.Replace(replies[1], "."+dur+".", "."+nowhere+".", 1), replies[2]

	conn := &testReplayConn{open: map[uint16]bool{}, packets: make(chan testReplayPacket, 10)}
	cc := testReplayClient(t, r, conn)
	testTakeBackWindow(t, r.sess, mqttNewQoS2Window(r.c.outEntitlement(t).Tenure))
	r.sess.mu.Lock()
	r.sess.c, r.sess.rmax = cc, 0
	testReferenceDurableLocked(r.sess, dur)
	r.sess.cons["withheld."+dur].FilterSubject = subject
	r.sess.mu.Unlock()
	if err := r.sess.restoreWindow(cc); err != nil {
		t.Fatalf("restoring the window: %v", err)
	}
	r.sess.openWindow(cc)
	r.sess.mu.Lock()
	w := r.sess.win
	r.sess.mu.Unlock()

	var begun atomic.Int64
	obs := func(subj string, positive bool) {
		if positive && subj == refused {
			begun.Add(1)
		}
	}
	mqttTestSourceAckObserver.Store(&obs)
	t.Cleanup(func() { mqttTestSourceAckObserver.Store(nil) })

	// complete delivers the message with this acknowledgement subject and answers it to the end.
	sub := &subscription{mqtt: &mqttSub{jsDur: dur, qos: 2}}
	complete := func(reply string) (pi uint16) {
		t.Helper()
		// The first offer is withheld until the session knows that nothing else reaps the durable's messages.
		checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
			r.sess.mu.Lock()
			defer r.sess.mu.Unlock()
			id, isNew := r.sess.trackPublishAs(dur, reply, mqttOfferOrigin{}, mqttRouteWindow)
			if !isNew {
				return fmt.Errorf("fixture: the delivery was not admitted")
			}
			pi = id
			r.sess.admitToWindowLocked(w, pi, dur, reply, mqttOfferedWindowFrame(sub, nil, "model", reply, []byte("0")))
			return nil
		})
		for {
			select {
			case p := <-conn.packets:
				switch p.kind {
				case mqttPacketPub:
					if err := cc.mqttProcessPubRec(p.pi, mqttReasonSuccess); err != nil {
						t.Fatalf("PUBREC: %v", err)
					}
				case mqttPacketPubRel:
					conn.completed(p.pi)
					cc.mqttProcessPubComp(p.pi)
					return pi
				}
			case <-time.After(10 * time.Second):
				t.Fatal("fixture: the exchange did not complete")
			}
		}
	}
	confirmed := func(pi uint16) {
		t.Helper()
		checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
			r.sess.mu.Lock()
			defer r.sess.mu.Unlock()
			if e := w.t.byPI[pi]; e != nil && !e.acked {
				return fmt.Errorf("the acknowledgement of delivery %d is not confirmed", pi)
			}
			return nil
		})
	}
	pause := func() time.Duration {
		r.sess.mu.Lock()
		defer r.sess.mu.Unlock()
		return w.ackRetryWait
	}

	first := complete(refused)
	checkFor(t, 10*time.Second, time.Millisecond, func() error {
		if begun.Load() == 0 {
			return fmt.Errorf("fixture: the source's acknowledgement was not begun")
		}
		return nil
	})
	// Pauses of 20, 40, 80, 160, 320 and 640 ms: the acknowledgement is begun 6 times in the first second.
	time.Sleep(time.Second)
	if n := begun.Load(); n < 3 || n > 7 {
		t.Fatalf("the acknowledgement was begun %d times in a second of refusals, want the 6 that a doubling pause leaves (3 to 7)", n)
	}

	// Another source's confirmation ends no pause: the refused one would be sent at the shortest pause again
	// for as long as the session's other acknowledgements go well.
	before := pause()
	confirmed(complete(answered))
	if now := pause(); now < before {
		t.Fatalf("the pause went from %v to %v at the confirmation of another source", before, now)
	}

	// The confirmations come again: that of an acknowledgement sent again ends the pause, and nothing is
	// acknowledged twice.
	answers, err := r.s.nrc.Subscribe("$JS.ACK."+mqttStreamName+"."+nowhere+".>", func(m *nats.Msg) { _ = m.Respond(nil) })
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = answers.Unsubscribe() }()
	confirmed(first)
	if now := pause(); now != 0 {
		t.Errorf("a pause of %v stands after the confirmation", now)
	}
	at := begun.Load()
	time.Sleep(300 * time.Millisecond)
	if n := begun.Load() - at; n != 0 {
		t.Errorf("a confirmed acknowledgement was begun %d more times", n)
	}
}

// A stopped server's window starts no goroutine. Every request fails at once then, so an acknowledger and an
// observer that each leave the other its work would start one another, without a pause, for as long as the
// process lives: an embedder and a test binary go on after a shutdown, with the session still in memory.
func TestQoS2WindowStartsNothingOnceItsServerStopped(t *testing.T) {
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	stopped := false
	defer func() {
		if !stopped {
			testMQTTShutdownServer(s)
		}
	}()
	const topic = "winstop/t"
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "winstop", props: mqttV5ConnPropsSessionExpiry(300)}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: topic, opts: 2}})
	sess := testMQTTResidentSession(t, s, "winstop")

	// The acknowledgement of this session's source is never sent, so the window owes it when the server stops.
	var begun atomic.Int64
	mqttTestSourceAckDropHook.Set(func(reply string) bool {
		if !strings.Contains(reply, "."+sess.idHash+"_") {
			return false
		}
		begun.Add(1)
		return true
	})
	t.Cleanup(func() { mqttTestSourceAckDropHook.Set(nil) })

	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "winstop-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 2, false, false, topic, 1, []byte("m"))
	for completed := false; !completed; {
		b, pl := testMQTTReadPacket(t, r)
		body := r.buf[r.pos : r.pos+pl]
		r.pos += pl
		switch b & mqttPacketMask {
		case mqttPacketPub:
			body = body[2+int(binary.BigEndian.Uint16(body)):]
			testMQTTSendPIPacket(mqttPacketPubRec, t, c, binary.BigEndian.Uint16(body))
		case mqttPacketPubRel:
			testMQTTSendPIPacket(mqttPacketPubComp, t, c, binary.BigEndian.Uint16(body))
			completed = true
		}
	}
	checkFor(t, 10*time.Second, 5*time.Millisecond, func() error {
		if begun.Load() == 0 {
			return fmt.Errorf("fixture: the window has not begun its source's acknowledgement")
		}
		return nil
	})

	testMQTTShutdownServer(s)
	stopped = true
	idle := func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if w := sess.win; w != nil && (w.writing || w.reading || w.observing || w.acking != 0) {
			return fmt.Errorf("a goroutine of the window runs: writing %v, reading %v, observing %v, %d acknowledging",
				w.writing, w.reading, w.observing, w.acking)
		}
		return nil
	}
	checkFor(t, 10*time.Second, 5*time.Millisecond, idle) // what ran at the stop ends
	at := begun.Load()
	time.Sleep(300 * time.Millisecond)
	if n := begun.Load() - at; n != 0 {
		t.Errorf("the window began %d acknowledgements after its server stopped", n)
	}
	if err := idle(); err != nil {
		t.Error(err)
	}
}
