package mqtt

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nuid"
)

// testDrainWithDeliveries is a drain whose consumer has n deliveries pending and unacknowledged, each
// restored from the checkpoint and not sent on this binding: only the consumer's authoritative
// absence ends them, and the drain with them.
func testDrainWithDeliveries(t *testing.T, sess *mqttSession, nc *nats.Conn, sid string, firstPI uint16, n int) (string, []uint16) {
	t.Helper()
	durable := "dur-" + sid + "-" + nuid.Next()
	filter := "filter" + sid
	inbox := mqttSubPrefix + durable
	if _, err := nc.Subscribe(inbox, func(*nats.Msg) {}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if _, err := sess.jsa.createDurableConsumer(&CreateConsumerRequest{
		Stream: mqttStreamName,
		Config: ConsumerConfig{
			Durable: durable, DeliverSubject: inbox, FilterSubject: mqttStreamSubjectPrefix + filter,
			AckPolicy: AckExplicit, AckWait: time.Minute, MaxAckPending: 1024,
		},
	}); err != nil {
		t.Fatalf("createDurableConsumer: %v", err)
	}
	var pis []uint16
	for i := 0; i < n; i++ {
		resp, err := sess.jsa.storeMsg(mqttStreamSubjectPrefix+filter, 0, []byte("m"))
		if err != nil {
			t.Fatalf("storeMsg: %v", err)
		}
		pi := firstPI + uint16(i)
		testTrackSource(sess, durable, resp.Sequence, pi,
			mqttNewRestoredFastAllocation(durable, resp.Sequence, mqttNewInflightNonce(), sess.gen))
		pis = append(pis, pi)
	}
	drainCheckFor(t, 5*time.Second, 25*time.Millisecond, func() error {
		ci, err := sess.jsa.lookupConsumer(mqttStreamName, durable)
		if err != nil {
			return err
		}
		if ci.NumAckPending != n {
			return errDrainTestNotYet
		}
		return nil
	})
	addTestDrain(sess, sid, durable, filter, 1)
	return durable, pis
}

// testDeliveryStands reports whether the restored delivery at pi still holds its identifier.
func testDeliveryStands(sess *mqttSession, pi uint16) bool {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return sess.pendingPublish[pi] != nil
}

func testConsumerInfoSubject(durable string) string {
	return JSApiPrefix + ".CONSUMER.INFO." + mqttStreamName + "." + durable
}

// A drain whose consumer lookup settled nothing keeps every delivery, and only that drain: another
// drain whose consumer is authoritatively gone is still reconciled.
func TestRecoverDrainsUnsettledLookupSkipsOnlyThatDrain(t *testing.T) {
	_, c, sess, nc := drainTestSession(t, "drain-unsettled")
	durA, pisA := testDrainWithDeliveries(t, sess, nc, "a", 1, 2)
	durB, pisB := testDrainWithDeliveries(t, sess, nc, "b", 11, 2)
	if _, err := sess.jsa.deleteConsumer(mqttStreamName, durB, false, mqttDeleteForeground); err != nil {
		t.Fatalf("deleting drain B's consumer: %v", err)
	}
	drop := func(subject string, _ []byte) bool { return subject == testConsumerInfoSubject(durA) }
	sess.asm.jsa.testDropRequest.Store(&drop)
	t.Cleanup(func() { sess.asm.jsa.testDropRequest.Store(nil) })

	sess.recoverDrains(c)

	for _, pi := range pisA {
		if !testDeliveryStands(sess, pi) {
			t.Fatalf("drain A's delivery %d was ended on a consumer lookup that never answered", pi)
		}
	}
	if !drainRegistered(sess, durA) {
		t.Fatal("drain A was dropped on a consumer lookup that never answered")
	}
	for _, pi := range pisB {
		if testDeliveryStands(sess, pi) {
			t.Fatalf("drain B's delivery %d survived its consumer's authoritative absence", pi)
		}
	}
	if drainRegistered(sess, durB) {
		t.Fatal("drain B survived its consumer's authoritative absence")
	}
}

// A consumer lookup answered with neither information nor an error establishes nothing: the drain
// keeps its deliveries. (It used to read that answer as the consumer gone.)
func TestRecoverDrainsNilConsumerInfoIsIndeterminate(t *testing.T) {
	_, c, sess, nc := drainTestSession(t, "drain-nil-info")
	durA, pisA := testDrainWithDeliveries(t, sess, nc, "a", 1, 2)
	o := testObserveJSA(t, &sess.asm.jsa)
	h := o.hold(testSubjectIs(testConsumerInfoSubject(durA)))
	m := o.mark()
	done := make(chan struct{})
	go func() {
		sess.recoverDrains(c)
		close(done)
	}()
	if !o.waitSends(m, 1, testSubjectIs(testConsumerInfoSubject(durA)), 2*time.Second) {
		t.Fatal("the drain's consumer was never looked up")
	}
	// Wait until the reply is PARKED, not merely sent: a reply that arrived after the release
	// would bypass the transform, and the live consumer's real answer keeps the deliveries too.
	if !h.waitParked(1, 2*time.Second) {
		t.Fatal("the drain's consumer reply was never parked")
	}
	o.release(h, func(r *mqttJSAResponse) { r.value = &JSApiConsumerInfoResponse{} })
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the drain recovery did not complete")
	}
	for _, pi := range pisA {
		if !testDeliveryStands(sess, pi) {
			t.Fatalf("delivery %d was ended on a consumer lookup that answered nothing", pi)
		}
	}
	if !drainRegistered(sess, durA) {
		t.Fatal("the drain was dropped on a consumer lookup that answered nothing")
	}
	if cir := (&JSApiConsumerInfoResponse{}); true {
		if ci, ok := mqttClassifyConsumerInfoResponse(cir); ci != nil || ok {
			t.Fatalf("an answer with no information and no error classifies (%v, %v), want unsettled", ci, ok)
		}
	}
}

// testPendingFixture is a session with three pending ordinary (QoS 2) deliveries, as a same-broker resume
// finds them.
func testPendingFixture(t *testing.T) (*testInflightEnv, string, []uint16, map[mqttPendingRef]struct{}) {
	t.Helper()
	e := testNewInflightEnv(t, "client-redeliver-"+nuid.Next())
	dur := e.sharedDur(t)
	var pis []uint16
	for _, seq := range []uint64{910, 911, 912} {
		pis = append(pis, e.track(t, dur, seq, 1))
	}
	e.sess.mu.Lock()
	snapshot := mqttPendingRefs(e.sess.pendingPublish)
	e.sess.mu.Unlock()
	return e, dur, pis, snapshot
}

// A source read that never answered is not an absence: the delivery is kept, under its identifier
// and its (durable, sequence), where a confirmed absence would have released it. (Whether it is
// re-offered at once depends on the replay allowance, which this rig does not grant.)
func TestRedeliveryIndeterminateLoadKeepsItsDelivery(t *testing.T) {
	e, dur, pis, snapshot := testPendingFixture(t)
	drop := func(subject string, body []byte) bool {
		var req JSApiMsgGetRequest
		return json.Unmarshal(body, &req) == nil && req.LastFor == _EMPTY_ && req.Seq == 911
	}
	e.asm.jsa.testDropRequest.Store(&drop)
	t.Cleanup(func() { e.asm.jsa.testDropRequest.Store(nil) })
	e.sess.resendPendingRedelivery(e.c, snapshot)

	e.sess.mu.Lock()
	ack := e.sess.pendingPublish[pis[1]]
	released := e.sess.pendingPublish[pis[0]] == nil && e.sess.pendingPublish[pis[2]] == nil
	e.sess.mu.Unlock()
	if ack == nil || ack.sseq != 911 || ack.jsDur != dur {
		t.Fatalf("the delivery whose source read went unanswered was not kept under identifier %d: %+v", pis[1], ack)
	}
	if !released {
		t.Fatal("fixture: the two deliveries whose sources read ABSENT must be released, or keeping the third proves nothing")
	}
}
