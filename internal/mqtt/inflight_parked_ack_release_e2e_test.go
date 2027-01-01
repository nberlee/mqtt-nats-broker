//go:build mqtt_fulltests

package mqtt

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A PUBACK that lands while its PUBLISH's send section is still draining PARKS, and the
// section's end owes the acknowledgement's terminal release. That release must not run on
// the section's goroutine, which is the subscription's delivery callback: JetStream's
// re-offers of the same source queue behind it there, the release settles the source and
// lifts its suppression first, and the queued re-offer is then admitted as a NEW delivery
// of a message the client already acknowledged — a fresh packet identifier, DUP=0. Handed
// off (handOffAcknowledgedPublish), the re-offer is processed while the release is still
// running and meets the suppression the PUBACK installed.
//
// Made deterministic rather than timed: the section is held open until the PUBACK has
// parked on it, and the release's confirmed source acknowledgement is held until a re-offer
// of that source has REACHED the suppression. Inline, no re-offer can reach it while the
// release occupies the delivery goroutine, so the rendezvous never happens.
//
// Serial: it installs a process-global hook (setMQTTTestPublishDrainedPause).
//
// Mutations: endSendCore's acknowledgement arm calling completeAcknowledgedPublish (inline)
// fails the rendezvous; calling attemptTerminalRegisterRelease directly fails it too.
func TestMQTTInflightParkedAckReleaseLeavesReOffersSuppressed(t *testing.T) {
	const clientID = "inflight-parked-release"
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 500 * time.Millisecond
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// A single-member MQTT 5 shared subscription at QoS 1: the parked PUBACK and its held source
	// acknowledgement are the durable PUBACK's, which an ordinary QoS 1 delivery no longer takes.
	sub, subr := testV5InflightSubscriber(t, o, clientID, "$share/g/foo", 1)
	defer sub.Close()
	asm := testMQTTGetAccountSessionManager(t, s, clientID)
	sess := testInflightSession(t, s, clientID)

	// Hold the section open, after its drain, until the PUBACK has parked on its entry.
	var parkedOnce atomic.Bool
	var parked atomic.Bool
	restorePause := setMQTTTestPublishDrainedPause(func(pi uint16) {
		if !parkedOnce.CompareAndSwap(false, true) {
			return
		}
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
			sess.mu.Lock()
			ack := sess.pendingPublish[pi]
			condemned := ack != nil && ack.sendSettle.kind == mqttSendSettleAckComplete
			sess.mu.Unlock()
			if condemned {
				parked.Store(true)
				return
			}
		}
	})
	defer restorePause()

	// Hold the release's confirmed source acknowledgement until a re-offer of this source has
	// reached the suppression (the owner records the newest re-offer's reply), then land it.
	var reached, hookCalls atomic.Int32
	var landErr atomic.Pointer[error]
	asm.mu.Lock()
	asm.testInflightSourceAck = func(ackSubject string) error {
		hookCalls.Add(1)
		dur, seq := testInflightAckSubjectSource(ackSubject)
		for deadline := time.Now().Add(6 * o.MQTT.AckWait); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
			if testInflightReOfferSuppressed(sess, dur, seq) {
				reached.Add(1)
				break
			}
		}
		r, err := sess.submitSourceAck(ackSubject, true, nil)
		if err == nil && !r.positive() {
			err = fmt.Errorf("the source acknowledgement was not submitted (result %d)", r)
		}
		if err != nil {
			landErr.Store(&err)
		}
		return err
	}
	asm.mu.Unlock()

	pub, pubr := testMQTTConnect(t, &mqttConnInfo{clientID: "pub-parked-release", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pub, pubr, 1, false, false, "foo", 1, []byte("once"))
	flags, pi, _ := testMQTTReadPubV5Raw(t, subr, "foo", []byte("once"))
	if flags&mqttPubFlagDup != 0 || mqttGetQoS(flags&mqttPacketFlagMask) != 1 {
		t.Fatalf("the first delivery's flags are %x, want QoS 1 with DUP=0", flags)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, sub, pi)
	acked := time.Now()

	// Nothing may follow the PUBACK: every later PUBLISH of this source is a duplicate of an
	// acknowledged message.
	for deadline := acked.Add(8 * o.MQTT.AckWait); time.Now().Before(deadline); {
		b, pl, ok := testMQTTReadPacketReady(subr, time.Until(deadline))
		if !ok {
			break
		}
		if b&mqttPacketMask == mqttPacketPub {
			payload, dupPI, _ := testBatchParsePublishV5(t, subr, b, pl)
			flags := b & mqttPacketFlagMask
			t.Fatalf("an acknowledged message was delivered again %v after its PUBACK: flags=%x pi=%d payload=%q",
				time.Since(acked), flags, dupPI, payload)
		}
		subr.pos += pl
	}

	if !parked.Load() {
		t.Fatalf("fixture: the PUBACK never parked on the open section, so the parked release was not exercised")
	}
	if hookCalls.Load() == 0 {
		t.Fatalf("fixture: the release never reached the source acknowledgement")
	}
	if p := landErr.Load(); p != nil {
		t.Fatalf("fixture: the held source acknowledgement did not land: %v", *p)
	}
	if reached.Load() == 0 {
		t.Fatalf("no re-offer reached the source's suppression while its release was held: " +
			"the release is occupying the delivery goroutine the re-offers queue on")
	}

	// And the release still completes: register gone, identifier free, no suppression owner.
	idHash, gen := testInflightIdentity(sess)
	testInflightWaitNoRegisters(t, asm, idHash, gen)
	checkFor(t, 5*time.Second, 10*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if sess.sendReservedLocked(pi) {
			return errors.New("the identifier is still reserved after its terminal cleanup")
		}
		if n := len(sess.terminalSources); n != 0 {
			return fmt.Errorf("%d source suppression owner(s) outlived the completed release", n)
		}
		return nil
	})
}

// The QoS 2 control: a source acknowledgement that is sent only after AckWait (the PUBCOMP's)
// leaves no PUBLISH of the completed message after its PUBCOMP. The session's window keeps the
// exchange until its source is settled and declines its re-offers; it is here so the QoS 1
// test above is read against a protocol that already behaves.
//
// Serial: it installs a process-global hook (mqttTestSourceAckDropHook).
func TestMQTTInflightQoS2SlowSourceAckLeavesNoDuplicate(t *testing.T) {
	const clientID = "inflight-qos2-slow-ack"
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = 500 * time.Millisecond
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	sub, subr := testInflightSubscriber(t, o, clientID, 2)
	defer sub.Close()
	sess := testInflightSession(t, s, clientID)
	// Every acknowledgement is lost until 3*AckWait after the first one; the window sends it again.
	first := make(chan struct{})
	var once sync.Once
	var landing atomic.Bool
	lost, restore := testInflightLoseSourceAcks(sess, func(string) { once.Do(func() { close(first) }) })
	defer restore()
	go func() {
		<-first
		time.Sleep(3 * o.MQTT.AckWait)
		landing.Store(true)
		restore()
	}()
	defer once.Do(func() { close(first) })

	pub, pubr := testMQTTConnect(t, &mqttConnInfo{clientID: "pub-qos2-slow-ack", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pub.Close()
	testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)
	since := time.Now()
	testMQTTPublish(t, pub, pubr, 2, false, false, "foo", 1, []byte("once"))
	pi := testMQTTCheckPubMsgNoAck(t, sub, subr, "foo", mqttPubQoS2, []byte("once"))
	testCompleteQoS2PastRetransmissions(t, sub, subr, sess, &testRetransmitted{qos: 2, pi: pi, topic: "foo",
		payload: "once", since: since, ackWait: o.MQTT.AckWait})
	done := time.Now()

	// A PUBREL retransmitted before the PUBCOMP was processed is legitimate; a PUBLISH is not.
	for deadline := done.Add(8 * o.MQTT.AckWait); time.Now().Before(deadline); {
		b, pl, ok := testMQTTReadPacketReady(subr, time.Until(deadline))
		if !ok {
			break
		}
		if b&mqttPacketMask == mqttPacketPub {
			flags, dupPI, _, payload := testMQTTGetPubMsgExEx(t, nil, subr, b, pl, "foo", nil)
			t.Fatalf("a completed QoS 2 message was delivered again %v after its PUBCOMP: flags=%x pi=%d payload=%q",
				time.Since(done), flags, dupPI, payload)
		}
		subr.pos += pl
	}
	if lost.Load() == 0 || !landing.Load() {
		t.Fatalf("fixture: the source acknowledgement was not held back (%d lost, let through %v)", lost.Load(), landing.Load())
	}
	testInflightWaitWindowEmpty(t, sess)
}

// testInflightAckSubjectSource names the source a JetStream ack subject acknowledges.
func testInflightAckSubjectSource(ackSubject string) (string, uint64) {
	dur, seq, _, _ := mqttSourceAckScope(ackSubject)
	return dur, seq
}

// testInflightReOfferSuppressed reports whether a RE-OFFER (delivery count above one) of
// the source has reached its terminal suppression: the owner records the newest offer's
// reply only when an offer meets it.
func testInflightReOfferSuppressed(sess *mqttSession, dur string, seq uint64) bool {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	for key, w := range sess.terminalSources {
		if key.dur != dur || key.sseq != seq || w.reply == _EMPTY_ {
			continue
		}
		if _, _, dc, _, _ := ackReplyInfo(w.reply); dc > 1 {
			return true
		}
	}
	return false
}

func testInflightIdentity(sess *mqttSession) (string, string) {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return sess.idHash, sess.gen
}
