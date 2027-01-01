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
	"errors"
	"fmt"
	"math/rand"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nuid"
)

// testReplayPacket is a PUBLISH or PUBREL as the client reads it.
type testReplayPacket struct {
	kind    byte
	pi      uint16
	dup     bool
	payload string
}

// testReplayConn is the client's end of an MQTT 5.0 connection. It counts the PUBLISHes the client has not
// completed at the moment each is written.
type testReplayConn struct {
	net.Conn
	mu      sync.Mutex
	buf     []byte
	open    map[uint16]bool
	most    int
	packets chan testReplayPacket
}

func (c *testReplayConn) Close() error                     { return nil }
func (c *testReplayConn) SetWriteDeadline(time.Time) error { return nil }

func (c *testReplayConn) Write(b []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.buf = append(c.buf, b...)
	for len(c.buf) >= 2 {
		size, n := binary.Uvarint(c.buf[1:]) // the same encoding as MQTT's Remaining Length
		if n <= 0 || len(c.buf) < 1+n+int(size) {
			break
		}
		flags, body := c.buf[0], c.buf[1+n:1+n+int(size)]
		c.buf = c.buf[1+n+int(size):]
		p := testReplayPacket{kind: flags & mqttPacketMask, dup: flags&mqttPubFlagDup != 0}
		if p.kind == mqttPacketPub {
			body = body[2+int(binary.BigEndian.Uint16(body)):]
			props, n := binary.Uvarint(body[2:])
			p.payload = string(body[2+n+int(props):])
		}
		p.pi = binary.BigEndian.Uint16(body)
		if p.kind == mqttPacketPub {
			c.open[p.pi] = true
			c.most = max(c.most, len(c.open))
		}
		c.packets <- p
	}
	return len(b), nil
}

func (c *testReplayConn) completed(pi uint16) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.open, pi)
}

// testReplaySource is one message of the model and what happens to it.
type testReplaySource struct {
	dur      string
	seq      uint64
	reply    string // of its first offer
	pi       uint16 // restored under it, 0 for a message the session has not seen
	deleted  string // when the stream loses it: "", "before" the resume, or "during" it
	queued   string // how a copy dispatched before the resume arrives: "", "offer", or "gate" when its callback stops
	answers  bool   // the client completes the exchange
	early    bool   // its PUBREC does not wait for the PUBLISH
	sent     bool
	finished bool
}

// Whatever a resume meets, the client gets every delivery it may hold unanswered again, once and in order, if
// a copy of its message is to be had at all, and never more than its Receive Maximum. Later messages follow
// as far as that allows. Messages expire before or during the resume, copies of them wait in callbacks that
// run late or stop at a gate, reads get no answer, the identifiers in use are not all known at first, nothing
// can tell at first what the client may receive, and some messages are never answered. No consumer is asked
// for a restored delivery: after a power loss it can count the message as acknowledged, and be silent.
func TestQoS2WindowReplaysAllItCanInOrder(t *testing.T) {
	// A read without an answer costs the API timeout.
	r := newTestOrderRig(t, _EMPTY_, 100, func(o *Options) { o.MQTT.JSAPITimeout = 250 * time.Millisecond })
	js, err := r.s.nrc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	// It keeps the messages stored, as another subscriber does, whatever the session's consumers say.
	if _, err := js.AddConsumer(mqttStreamName, &nats.ConsumerConfig{Durable: "keeper", AckPolicy: nats.AckExplicitPolicy}); err != nil {
		t.Fatal(err)
	}
	asked, err := r.s.nrc.SubscribeSync("$JS.ACK." + mqttStreamName + ".>")
	if err != nil {
		t.Fatal(err)
	}
	if err := r.s.nrc.Flush(); err != nil {
		t.Fatal(err)
	}
	seed := time.Now().UnixNano()
	t.Logf("seed %d", seed)
	t.Cleanup(func() { mqttTestDenySubVerdictHook.Set(nil); r.sess.jsa.testDropRequest.Store(nil) })
	for round := range int64(60) {
		if testReplayRound(t, r, js, asked, rand.New(rand.NewSource(seed+round))); t.Failed() {
			t.Fatalf("round %d", round)
		}
	}
}

func testReplayRound(t *testing.T, r *testOrderRig, js nats.JetStreamContext, asked *nats.Subscription, rng *rand.Rand) {
	t.Helper()
	pick := func(of ...string) string { return of[rng.Intn(len(of))] }
	rmax := rng.Intn(4) // 0: none stated
	durs := []string{r.sess.idHash + "_" + nuid.Next(), r.sess.idHash + "_" + nuid.Next()}
	subjects := map[string]string{}
	for i, dur := range durs {
		subjects[dur] = fmt.Sprintf("%smodel.%d", mqttStreamSubjectPrefix, i)
		if _, err := js.AddConsumer(mqttStreamName, &nats.ConsumerConfig{Durable: dur, AckPolicy: nats.AckExplicitPolicy,
			DeliverPolicy: nats.DeliverNewPolicy, FilterSubject: subjects[dur], AckWait: time.Hour}); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = js.DeleteConsumer(mqttStreamName, dur) }()
	}
	restored, all := 1+rng.Intn(5), []*testReplaySource{}
	silent := rng.Intn(max(rmax, 1)) // messages the client never answers leave it room
	body := mqttNewQoS2Window(r.c.outEntitlement(t).Tenure)
	for i := range restored + rng.Intn(4) {
		x := &testReplaySource{dur: durs[rng.Intn(2)], answers: true}
		ack, err := js.Publish(subjects[x.dur], []byte(fmt.Sprint(i)))
		if err != nil {
			t.Fatal(err)
		}
		next, err := r.s.nrc.Request(fmt.Sprintf("$JS.API.CONSUMER.MSG.NEXT.%s.%s", mqttStreamName, x.dur), []byte("1"), 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		x.seq, x.reply = ack.Sequence, next.Reply
		if i < restored {
			x.pi = uint16(x.seq)
			x.deleted, x.queued = pick("", "", "", "before", "during"), pick("", "", "offer")
			_, dseq, _, _, _ := ackReplyInfo(x.reply)
			body.E = append(body.E, mqttQoS2WindowEntry{S: mqttQoS2WinPublish, P: x.pi, N: mqttNewInflightNonce(), U: x.dur, Q: x.seq, D: dseq})
			if rng.Intn(4) == 0 { // the consumer's state is newer than the record
				if _, err := r.s.nrc.Request(x.reply, []byte(AckAck), 5*time.Second); err != nil {
					t.Fatal(err)
				}
			}
			x.early = rng.Intn(6) == 0
		}
		if !x.early && silent > 0 && rng.Intn(2) == 0 {
			x.answers, silent = false, silent-1
		}
		all = append(all, x)
	}
	lose := func(x *testReplaySource) {
		if err := js.DeleteMsg(mqttStreamName, x.seq); err != nil {
			t.Errorf("deleting message %d: %v", x.seq, err)
		}
	}
	for _, x := range all {
		if x.deleted == "before" {
			lose(x)
		}
	}

	conn := &testReplayConn{open: map[uint16]bool{}, packets: make(chan testReplayPacket, 1000)}
	cc := testReplayClient(t, r, conn)
	testTakeBackWindow(t, r.sess, body)
	r.sess.mu.Lock()
	r.sess.c, r.sess.rmax = cc, uint16(rmax)
	r.sess.deferred, r.sess.deferredNaked, r.sess.deferredFast = nil, nil, nil
	for _, dur := range durs {
		testReferenceDurableLocked(r.sess, dur)
		r.sess.cons["withheld."+dur].FilterSubject = subjects[dur]
	}
	r.sess.piSpaceIncomplete = rng.Intn(3) == 0
	r.sess.mu.Unlock()
	var verdicts, reads atomic.Int32
	verdicts.Store(int32(rng.Intn(3)))
	reads.Store(int32(rng.Intn(3)))
	mqttTestDenySubVerdictHook.Set(func(*client, string) (mqttSubDeliveryVerdict, bool) {
		if verdicts.Add(-1) >= 0 {
			return mqttSubDeliverIndeterminate, true
		}
		return mqttSubDeliverAllow, true
	})
	drop := func(subject string, _ []byte) bool {
		return subject == fmt.Sprintf(JSApiMsgGetT, mqttStreamName) && reads.Add(-1) >= 0
	}
	r.sess.jsa.testDropRequest.Store(&drop)

	if err := r.sess.restoreWindow(cc); err != nil {
		t.Fatalf("restoring the window: %v", err)
	}
	w := r.sess.win

	offer := func(x *testReplaySource) {
		sub, reply := &subscription{mqtt: &mqttSub{jsDur: x.dur, qos: 2}}, x.reply
		msg := []byte(fmt.Sprint(x.seq - all[0].seq))
		r.sess.mu.Lock()
		defer r.sess.mu.Unlock()
		frame := func() *mqttQoS2WinFrame { return mqttOfferedWindowFrame(sub, nil, "model", reply, msg) }
		if handled, _ := r.sess.offerToWindowLocked(x.dur, x.seq, reply, frame); handled {
			return
		}
		if pi, isNew := r.sess.trackPublishAs(x.dur, reply, mqttOfferOrigin{}, mqttRouteWindow); isNew {
			r.sess.admitToWindowLocked(r.sess.win, pi, x.dur, reply, frame())
		}
	}
	pubrec := func(pi uint16) (known bool) {
		r.sess.mu.Lock()
		e := w.t.byPI[pi]
		known = e != nil && !e.blocked
		r.sess.mu.Unlock()
		if known {
			if err := cc.mqttProcessPubRec(pi, mqttReasonSuccess); err != nil {
				t.Errorf("PUBREC %d: %v", pi, err)
			}
		}
		return known
	}

	// Everything that happens to the resume, at a time of its own.
	var wg sync.WaitGroup
	at := func(f func()) {
		d := time.Duration(rng.Intn(8)) * time.Millisecond
		wg.Add(1)
		go func() { defer wg.Done(); time.Sleep(d); f() }()
	}
	at(func() { r.sess.openWindow(cc) })
	at(func() {
		r.sess.mu.Lock()
		defer r.sess.mu.Unlock()
		r.sess.piSpaceIncomplete = false
		r.sess.kickWindowLocked(w)
	})
	unknown := make(chan *testReplaySource, len(all))
	for _, x := range all {
		if x.deleted == "during" {
			at(func() { lose(x) })
		}
		if x.queued != "" {
			at(func() { offer(x) })
		}
		if x.early {
			pi := x.pi
			at(func() {
				if !pubrec(pi) { // the identifier is blocked: the broker knows no such exchange yet
					unknown <- x
				}
			})
		}
	}

	pause := rng.Intn(3)
	at(func() { // a consumer offers new messages in order
		for _, x := range all[restored:] {
			offer(x)
			time.Sleep(time.Duration(pause) * time.Millisecond)
		}
	})

	// The client, and the consumers as far as the session asks them.
	var order []*testReplaySource
	var must []string
	done := func() bool {
		must = must[:0]
		held := 0 // units no packet will free
		for _, x := range all {
			if !x.answers || x.pi != 0 && !x.sent && !x.early && x.deleted != "" && x.queued == "" {
				held++
			}
		}
		for i, x := range all {
			switch {
			case x.early || x.sent && x.answers:
				if !x.finished {
					must = append(must, fmt.Sprintf("the end of %d", i))
				}
			case x.sent:
			case x.pi != 0 && (x.deleted == "" || x.queued != ""), x.pi == 0 && (rmax == 0 || held < rmax):
				must = append(must, fmt.Sprintf("the PUBLISH of %d", i))
			}
		}
		return len(must) == 0
	}
	for deadline := time.Now().Add(8 * time.Second); !done() && time.Now().Before(deadline); {
		select {
		case x := <-unknown:
			if x.early = false; x.sent {
				pubrec(x.pi)
			}
		case p := <-conn.packets:
			switch p.kind {
			case mqttPacketPub:
				var i int
				if _, err := fmt.Sscan(p.payload, &i); err != nil || i >= len(all) {
					t.Fatalf("payload %q", p.payload)
				}
				x := all[i]
				if x.sent || p.dup != (x.pi != 0) || x.pi != 0 && p.pi != x.pi {
					t.Errorf("message %d came at %d (DUP %v), want it once, at %d, with DUP if restored", i, p.pi, p.dup, x.pi)
				}
				x.sent, x.pi = true, p.pi
				order = append(order, x)
				if x.answers && !x.early {
					pubrec(p.pi)
				}
			case mqttPacketPubRel:
				conn.completed(p.pi)
				cc.mqttProcessPubComp(p.pi)
				for _, x := range all {
					x.finished = x.finished || x.pi == p.pi
				}
			}
		default:
			if m, err := asked.NextMsg(time.Millisecond); err == nil && string(m.Data) == string(AckNak) {
				seq, _, _, _, _ := ackReplyInfo(m.Subject)
				for i, x := range all {
					if x.seq == seq {
						if i < restored {
							t.Errorf("the consumer was asked for restored delivery %d", i)
						}
						at(func() { offer(x) })
					}
				}
			}
		}
	}
	wg.Wait()
	if !done() {
		t.Errorf("still owed: %s", strings.Join(must, ", "))
	}
	conn.mu.Lock()
	most := conn.most
	conn.mu.Unlock()
	if rmax > 0 && most > rmax {
		t.Errorf("%d PUBLISHes were unanswered at once, above the Receive Maximum of %d", most, rmax)
	}
	for i, x := range order {
		for _, y := range order[:i] {
			if x.dur == y.dur && x.seq < y.seq && x.deleted == "" {
				t.Errorf("message %d went out after message %d of the same subscription", x.seq-all[0].seq, y.seq-all[0].seq)
			}
		}
	}
	if t.Failed() {
		t.Logf("Receive Maximum %d, %d restored", rmax, restored)
		r.sess.mu.Lock()
		t.Logf("withheld %v, asked for %v, by the window %v, occupancy %d, capacity %d", r.sess.deferred, r.sess.deferredNaked,
			r.sess.deferredFast, r.sess.receiveMaxOccupancyLocked(), r.sess.capacityAvailableLocked())
		r.sess.mu.Unlock()
		for i, x := range all {
			t.Logf("  %d: %+v", i, *x)
		}
	}
}

// A restored delivery waits while another owner may hold its identifier, and goes on as soon as none does: no
// other event of the session has to bring it back.
func TestQoS2WindowAFreedIdentifierResumesItsDelivery(t *testing.T) {
	for state, want := range map[string]byte{mqttQoS2WinPublish: mqttPacketPub, mqttQoS2WinReleased: mqttPacketPubRel} {
		t.Run(state, func(t *testing.T) {
			r := newTestOrderRig(t, _EMPTY_, 10)
			js, err := r.s.nrc.JetStream()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := js.AddConsumer(mqttStreamName, &nats.ConsumerConfig{Durable: "keeper", AckPolicy: nats.AckExplicitPolicy}); err != nil {
				t.Fatal(err)
			}
			ack, err := js.Publish(mqttStreamSubjectPrefix+"model", []byte("m"))
			if err != nil {
				t.Fatal(err)
			}
			body := mqttNewQoS2Window(r.c.outEntitlement(t).Tenure)
			e := mqttQoS2WindowEntry{S: state, P: 7, N: mqttNewInflightNonce(), U: r.dur, Q: ack.Sequence, D: 1}
			if state == mqttQoS2WinReleased {
				e.O = 1
			}
			body.E = append(body.E, e)
			testTakeBackWindow(t, r.sess, body)
			conn := &testReplayConn{open: map[uint16]bool{}, packets: make(chan testReplayPacket, 10)}
			cc := testReplayClient(t, r, conn)
			r.sess.mu.Lock()
			r.sess.c, r.sess.piSpaceIncomplete = cc, true
			testReferenceDurableLocked(r.sess, r.dur)
			r.sess.cons["withheld."+r.dur].FilterSubject = mqttStreamSubjectPrefix + "model"
			r.sess.mu.Unlock()
			if err := r.sess.restoreWindow(cc); err != nil {
				t.Fatal(err)
			}
			w := r.sess.win
			r.sess.openWindow(cc)
			checkFor(t, 5*time.Second, time.Millisecond, func() error {
				r.sess.mu.Lock()
				defer r.sess.mu.Unlock()
				if w.writing || w.reading {
					return errors.New("the window is at work")
				}
				return nil
			})
			if len(conn.packets) != 0 {
				t.Fatalf("%+v went out under an identifier another owner may hold", <-conn.packets)
			}
			r.sess.mu.Lock()
			r.sess.piSpaceIncomplete = false
			r.sess.kickWindowLocked(w)
			r.sess.mu.Unlock()
			select {
			case p := <-conn.packets:
				if p.kind != want || p.pi != 7 {
					t.Fatalf("%+v went out, want packet %x for identifier 7", p, want)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the delivery waits for good")
			}
		})
	}
}

// testReplayClient is an MQTT 5.0 connection that r's session accepted, over conn.
func testReplayClient(t *testing.T, r *testOrderRig, conn net.Conn) *client {
	t.Helper()
	cc := testResendClient(uint64(time.Now().UnixNano()), mqttProtoLevel5)
	cc.srv, cc.nc, cc.rawConn = r.s, conn, conn
	cc.mqtt.asm, cc.mqtt.sess = r.asm, r.sess
	cc.outBind = mqttBindConnection(cc.cid)
	cc.setOutboundEntitlement(r.c.outEntitlement(t))
	return cc
}

func (c *client) outEntitlement(t *testing.T) mqttOutboundEntitlement {
	t.Helper()
	ent, ok := c.outboundEntitlement()
	if !ok {
		t.Fatal("fixture: the rig's connection was not accepted")
	}
	return ent
}

// A payload dispatched before the resume can reach its callback after the message went from the stream, and
// JetStream has no other copy then. The restored delivery keeps it whatever its sending still waits for.
func TestARestoredWindowDeliveryKeepsAPayloadThatWasAlreadyQueued(t *testing.T) {
	for name, tc := range map[string]struct {
		open, gone, blocked bool
	}{
		"before the window opens":           {},
		"found gone":                        {open: true, gone: true},
		"its identifier is another owner's": {open: true, blocked: true},
	} {
		t.Run(name, func(t *testing.T) {
			r := newTestOrderRig(t, _EMPTY_, 10)
			w := &mqttQoS2Win{t: mqttNewQoS2WinTable("ten", "gen"), cc: r.c, open: tc.open, writing: true, reading: true} // neither runs
			e := w.t.restore(mqttQoS2WindowEntry{S: mqttQoS2WinPublish, P: 1, N: mqttNewInflightNonce(), U: r.dur, Q: 1, D: 1}, "reply", false)
			e.gone, e.blocked = tc.gone, tc.blocked
			w.t.changed(e)
			r.sess.piSpaceIncomplete = tc.blocked
			r.sess.mu.Lock()
			r.sess.win, r.sess.rmax = w, 1
			r.sess.mu.Unlock()
			sub := &subscription{client: r.c, mqtt: &mqttSub{jsDur: r.dur, qos: 2}}
			hdr := []byte("NATS/1.0\r\n" + mqttNatsHeader + ":2\r\n\r\n")
			pc := &client{kind: JETSTREAM}
			pc.pa.hdr = len(hdr)
			mqttDeliverMsgCbQoS12(sub, pc, nil, mqttStreamSubjectPrefix+"a", testInflightAckSubject(r.dur, 1, 1), append(hdr, "m"...))
			r.sess.mu.Lock()
			defer r.sess.mu.Unlock()
			if e.frame == nil || string(e.frame.msg) != "m" || e.frame.subject != "a" {
				t.Fatalf("the delivery has the payload %+v, want the queued copy", e.frame)
			}
		})
	}
}
