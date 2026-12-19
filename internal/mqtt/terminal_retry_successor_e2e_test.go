//go:build mqtt_fulltests

package mqtt

import (
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// A restored delivery's acknowledgement leaves its source continuation armed for one reconcile
// delay. The identifier is free again as soon as the acknowledgement's own attempt has deleted the
// register, and a fresh allocation on a resumed session object (whose allocator starts again at 1)
// takes exactly that identifier. The continuation then reads the slot and finds the session's OWN
// successor there (issue #257). Its survivor exclusion still reserves the identifier, and it must
// not keep that successor from being sent: nothing but the successor's completion removes the
// register that keeps the exclusion from lifting.

// testRemintEnv is one session resumed on a restarted broker with two restored, unacknowledged
// deliveries, and the instruments the re-mint witnesses synchronize on.
type testRemintEnv struct {
	t        *testing.T
	o        *Options
	s        *Server
	clientID string
	props    []byte
	a        *testRemintConn
	pis      map[string]uint16
	sess     *mqttSession
}

type testRemintConn struct {
	c net.Conn
	r *mqttReader
}

// testRemintRestored delivers "one" and "two" to clientID's subscription (filter at qos), leaves
// both unacknowledged, restarts the broker on the same store and resumes the session. The
// retransmissions are read and left unanswered; pis maps each payload to its identifier.
func testRemintRestored(t *testing.T, clientID, filter string, qos byte) *testRemintEnv {
	t.Helper()
	o := testMQTTDefaultOptionsV5()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	e := &testRemintEnv{t: t, o: o, s: s, clientID: clientID, props: mqttV5ConnPropsSessionExpiry(60),
		pis: map[string]uint16{}}
	t.Cleanup(func() { testMQTTShutdownServer(e.s) })

	a, ar := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: clientID, cleanStart: true, props: e.props}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, ar)
	testMQTTSubV5(t, a, ar, 1, []mqttV5SubFilter{{topic: filter, opts: qos}})
	pub, pubr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: clientID + "-pub", cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, pubr)
	testMQTTPubV5Props(t, pub, pubr, qos, false, 1, "foo", []byte("one"), nil)
	testMQTTPubV5Props(t, pub, pubr, qos, false, 2, "foo", []byte("two"), nil)
	for i := 0; i < 2; i++ {
		_, payload, _, pi, ok := testMQTTTryReadPublishV5(ar, 5*time.Second)
		if !ok {
			t.Fatalf("delivery %d of the backlog never arrived", i)
		}
		e.pis[string(payload)] = pi
	}
	a.Close()
	pub.Close()
	s.Shutdown()
	s2, err := testMQTTRestartServerSameStore(t, s, o)
	if err != nil {
		t.Fatalf("restart: %v", err)
	}
	e.s = s2
	e.resume()
	return e
}

// resume connects the client again (Clean Start false) and reads the two retransmissions.
func (e *testRemintEnv) resume() {
	t := e.t
	t.Helper()
	a, ar := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: e.clientID, cleanStart: false, props: e.props}, e.o.MQTT.Host, e.o.MQTT.Port)
	t.Cleanup(func() { a.Close() })
	testMQTTReadConnAckV5(t, ar)
	e.a = &testRemintConn{c: a, r: ar}
	for i := 0; i < 2; i++ {
		if _, _, _, _, ok := testMQTTTryReadPublishV5(ar, 5*time.Second); !ok {
			t.Fatalf("retransmission %d after the restart never arrived", i)
		}
	}
	asm := testMQTTGetAccountSessionManager(t, e.s, e.clientID)
	asm.mu.RLock()
	e.sess = asm.sessions[e.clientID]
	asm.mu.RUnlock()
	if e.sess == nil {
		t.Fatal("the resumed session must be resident")
	}
}

func (e *testRemintEnv) subject(pi uint16) string {
	e.sess.mu.Lock()
	defer e.sess.mu.Unlock()
	return e.sess.inflightSubjectLocked(pi)
}

// slotAbsent reports a SUCCESSFUL read of subject that found no message: neither a store error nor
// a present but unreadable record counts as an absence.
func (e *testRemintEnv) slotAbsent(subject string) bool {
	_, smsg, err := e.sess.jsa.loadInflightRecord(subject)
	return err == nil && smsg == nil
}

func (e *testRemintEnv) nonceOf(pi uint16) string {
	e.sess.mu.Lock()
	defer e.sess.mu.Unlock()
	if p := e.sess.pendingPublish[pi]; p != nil {
		return p.regNonce
	}
	return _EMPTY_
}

// waitFree waits until pi's register is gone and nothing in the session holds the identifier.
func (e *testRemintEnv) waitFree(pi uint16) {
	t := e.t
	t.Helper()
	subject := e.subject(pi)
	deadline := time.Now().Add(5 * time.Second)
	for {
		gone := e.slotAbsent(subject)
		e.sess.mu.Lock()
		free := e.sess.pendingPublish[pi] == nil && e.sess.pendingPubRel[pi] == nil && !e.sess.sendReservedLocked(pi)
		e.sess.mu.Unlock()
		if gone && free {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("identifier %d was never freed (register absent=%v)", pi, gone)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// gateSourceWorker holds the acknowledged=false terminal retry worker of allocation nonce at its
// attempt's entry. gated closes when it arrives; closing release lets it attempt; returned closes
// when its attempt has returned.
func (e *testRemintEnv) gateSourceWorker(nonce string) (gated, release, returned chan struct{}) {
	gated, release, returned = make(chan struct{}), make(chan struct{}), make(chan struct{})
	var arrived, done atomic.Bool
	mqttTestTerminalRetryAttemptHook.Set(func(ref mqttInflightSlotRef, acknowledged, ret bool) {
		if acknowledged || ref.nonce != nonce {
			return
		}
		if !ret && arrived.CompareAndSwap(false, true) {
			close(gated)
			select {
			case <-release:
			case <-time.After(20 * time.Second):
			}
			return
		}
		if ret && done.CompareAndSwap(false, true) {
			close(returned)
		}
	})
	e.t.Cleanup(func() {
		mqttTestTerminalRetryAttemptHook.Set(nil)
		select {
		case <-release:
		default:
			close(release)
		}
	})
	return gated, release, returned
}

func testRemintWait(t *testing.T, ch chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("fixture: %s never happened", what)
	}
}

// observedOn reports whether pi's exclusion holds a bind that observed nonce.
func (e *testRemintEnv) observedOn(pi uint16, nonce string) bool {
	e.sess.mu.Lock()
	defer e.sess.mu.Unlock()
	h := e.sess.sendsInFlight[pi]
	if h == nil || h.slotOwed == nil {
		return false
	}
	for _, b := range h.slotOwed.binds {
		if b.nonce == _EMPTY_ && b.observed == nonce {
			return true
		}
	}
	return false
}

func (e *testRemintEnv) publish(payload string, qos byte) {
	t := e.t
	t.Helper()
	pub, pubr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: e.clientID + "-pub2-" + payload, cleanStart: true}, e.o.MQTT.Host, e.o.MQTT.Port)
	t.Cleanup(func() { pub.Close() })
	testMQTTReadConnAckV5(t, pubr)
	testMQTTPubV5Props(t, pub, pubr, qos, false, 1, "foo", []byte(payload), nil)
}

// readPayload reads PUBLISHes until payload arrives, within four AckWait intervals, and returns its
// identifier.
func (e *testRemintEnv) readPayload(payload string) uint16 {
	t := e.t
	t.Helper()
	deadline := time.Now().Add(4 * e.o.MQTT.AckWait)
	for {
		_, got, _, pi, ok := testMQTTTryReadPublishV5(e.a.r, time.Until(deadline))
		if !ok {
			t.Fatalf("%q was never sent", payload)
		}
		if string(got) == payload {
			return pi
		}
	}
}

func testRemintPauseAdmitted(t *testing.T) (armed *atomic.Bool, held chan uint16, release chan struct{}) {
	armed = new(atomic.Bool)
	held, release = make(chan uint16, 1), make(chan struct{})
	pause := func(_ *mqttSession, pi uint16) {
		if armed.CompareAndSwap(true, false) {
			held <- pi
			select {
			case <-release:
			case <-time.After(20 * time.Second):
			}
		}
	}
	mqttTestDeliveryAdmittedPauseV.Store(&pause)
	t.Cleanup(func() {
		mqttTestDeliveryAdmittedPauseV.Store(nil)
		select {
		case <-release:
		default:
			close(release)
		}
	})
	return armed, held, release
}

// The reproduced ordering on a shared QoS 1 subscription: the predecessor's source worker reads the
// successor after its admission, and the successor is still sent on the reused identifier.
func TestReMintedIdentifierOutlivesItsPredecessorsSourceRetry(t *testing.T) {
	e := testRemintRestored(t, "remint-shared", "$share/g/foo", 1)
	acked := e.pis["one"]
	gated, releaseWorker, returned := e.gateSourceWorker(e.nonceOf(acked))
	testMQTTSendPIPacket(mqttPacketPubAck, t, e.a.c, acked)
	testRemintWait(t, gated, "the predecessor's source worker reaching its attempt")
	e.waitFree(acked)

	armed, held, releaseDelivery := testRemintPauseAdmitted(t)
	armed.Store(true)
	e.publish("three", 1)
	var pi uint16
	select {
	case pi = <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("fixture: the fresh delivery was never admitted")
	}
	if pi != acked {
		t.Fatalf("fixture: the fresh delivery took identifier %d, not the freed %d", pi, acked)
	}
	succ := e.nonceOf(pi)
	if r, _, _ := e.sess.jsa.loadInflightRecord(e.subject(pi)); r == nil || r.Nonce != succ {
		t.Fatalf("fixture: the successor's register is not in the store: %+v", r)
	}
	close(releaseWorker)
	testRemintWait(t, returned, "the predecessor's source worker returning")
	// The worker ran over the successor (the ordering this witness exists for): its survivor exclusion
	// stands on the reused identifier before the successor's section opens.
	recorded := e.observedOn(pi, succ)
	close(releaseDelivery)

	if got := e.readPayload("three"); got != acked {
		t.Fatalf("the successor was sent under identifier %d, want the reused %d", got, acked)
	}
	if !recorded {
		t.Fatal("fixture: the predecessor's worker did not record the successor it read, so this run never " +
			"exercised the survivor exclusion over the successor")
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, e.a.c, acked)
	deadline := time.Now().Add(5 * time.Second)
	for !e.slotAbsent(e.subject(acked)) {
		if time.Now().After(deadline) {
			t.Fatal("the successor's acknowledgement never freed its slot")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// testRemintFailedPubRec answers pi's QoS 2 PUBLISH with a refused PUBREC, which ends the exchange
// at its PUBLISH (Rejected) and arms its source continuation exactly as a QoS 1 PUBACK does.
func testRemintFailedPubRec(t *testing.T, c net.Conn, pi uint16) {
	t.Helper()
	if _, err := c.Write([]byte{mqttPacketPubRec, 3, byte(pi >> 8), byte(pi), 0x80}); err != nil {
		t.Fatalf("refused PUBREC: %v", err)
	}
}

// The same ordering on an ordinary QoS 2 subscription: the predecessor ends with a refused PUBREC,
// and the successor completes its whole handshake on the reused identifier.
func TestReMintedQoS2IdentifierOutlivesItsPredecessorsSourceRetry(t *testing.T) {
	e := testRemintRestored(t, "remint-qos2", "foo", 2)
	ended := e.pis["one"]
	gated, releaseWorker, returned := e.gateSourceWorker(e.nonceOf(ended))
	testRemintFailedPubRec(t, e.a.c, ended)
	testRemintWait(t, gated, "the predecessor's source worker reaching its attempt")
	e.waitFree(ended)

	armed, held, releaseDelivery := testRemintPauseAdmitted(t)
	armed.Store(true)
	e.publish("three", 2)
	var pi uint16
	select {
	case pi = <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("fixture: the fresh delivery was never admitted")
	}
	if pi != ended {
		t.Fatalf("fixture: the fresh delivery took identifier %d, not the freed %d", pi, ended)
	}
	succ := e.nonceOf(pi)
	close(releaseWorker)
	testRemintWait(t, returned, "the predecessor's source worker returning")
	recorded := e.observedOn(pi, succ)
	close(releaseDelivery)

	if got := e.readPayload("three"); got != ended {
		t.Fatalf("the successor was sent under identifier %d, want the reused %d", got, ended)
	}
	if !recorded {
		t.Fatal("fixture: the predecessor's worker did not record the successor it read")
	}
	testMQTTSendPIPacket(mqttPacketPubRec, t, e.a.c, ended)
	testMQTTReadPIPacket(mqttPacketPubRel, t, e.a.r, ended)
	testMQTTSendPIPacket(mqttPacketPubComp, t, e.a.c, ended)
	deadline := time.Now().Add(5 * time.Second)
	for !e.slotAbsent(e.subject(ended)) {
		if time.Now().After(deadline) {
			t.Fatal("the successor's PUBCOMP never freed its slot")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// The successor's register can land, and be read by the predecessor's worker, while the successor is
// still an admission in flight (a Hold). The observation is recorded then, and the promoted successor
// is sent through it.
func TestReMintedIdentifierObservedBeforePromotionIsStillSent(t *testing.T) {
	e := testRemintRestored(t, "remint-prepromotion", "foo", 2)
	ended := e.pis["one"]
	gated, releaseWorker, returned := e.gateSourceWorker(e.nonceOf(ended))
	testRemintFailedPubRec(t, e.a.c, ended)
	testRemintWait(t, gated, "the predecessor's source worker reaching its attempt")
	e.waitFree(ended)

	// Hold the successor's admission after its write landed and before it is promoted.
	landed, promote := make(chan struct{}), make(chan struct{})
	var armed atomic.Bool
	armed.Store(true)
	as := e.sess.asm
	as.mu.Lock()
	as.testAdmitWrite = func(sess *mqttSession, _ bool, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		out, err := write()
		if sess == e.sess && err == nil && armed.CompareAndSwap(true, false) {
			close(landed)
			select {
			case <-promote:
			case <-time.After(20 * time.Second):
			}
		}
		return out, err
	}
	as.mu.Unlock()
	t.Cleanup(func() {
		as.mu.Lock()
		as.testAdmitWrite = nil
		as.mu.Unlock()
		select {
		case <-promote:
		default:
			close(promote)
		}
	})
	e.publish("three", 2)
	testRemintWait(t, landed, "the successor's admission write")
	e.sess.mu.Lock()
	b := e.sess.pendingPublish[ended]
	shape := b != nil && b.kind == mqttPendingHold && b.regPending
	succ := _EMPTY_
	if b != nil {
		succ = b.regNonce
	}
	e.sess.mu.Unlock()
	if !shape || succ == _EMPTY_ {
		t.Fatalf("fixture: identifier %d is not the successor's admission in flight: %+v", ended, b)
	}
	if r, _, _ := e.sess.jsa.loadInflightRecord(e.subject(ended)); r == nil || r.Nonce != succ {
		t.Fatalf("fixture: the successor's register has not landed: %+v", r)
	}
	close(releaseWorker)
	testRemintWait(t, returned, "the predecessor's source worker returning")
	recorded := e.observedOn(ended, succ)
	close(promote)

	if got := e.readPayload("three"); got != ended {
		t.Fatalf("the successor was sent under identifier %d, want the reused %d", got, ended)
	}
	if !recorded {
		t.Fatal("fixture: the predecessor's worker did not record the successor while its admission was in flight")
	}
}

// The answer to "would they have been redelivered": a delivery stranded behind a strict exclusion
// is refused for as long as this session object lives, and a restart on the same store delivers the
// same exchange (its register's nonce unchanged) to the resumed session.
func TestStrandedDeliveryIsSentAfterARestart(t *testing.T) {
	e := testRemintRestored(t, "remint-restart", "foo", 2)
	armed, held, releaseDelivery := testRemintPauseAdmitted(t)
	armed.Store(true)
	e.publish("three", 2)
	var pi uint16
	select {
	case pi = <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("fixture: the fresh delivery was never admitted")
	}
	subject := e.subject(pi)
	before, _, _ := e.sess.jsa.loadInflightRecord(subject)
	if before == nil {
		t.Fatal("fixture: the fresh delivery's register is not in the store")
	}
	// The strand, made on purpose: a strict nonce-less exclusion over the admitted delivery.
	e.sess.mu.Lock()
	e.sess.excludeIdentifierLocked(pi, subject, _EMPTY_)
	e.sess.mu.Unlock()
	close(releaseDelivery)
	if _, got, _, _, ok := testMQTTTryReadPublishV5(e.a.r, 3*e.o.MQTT.AckWait); ok {
		t.Fatalf("fixture: the stranded delivery was sent (%q) through a strict exclusion", got)
	}
	e.sess.mu.Lock()
	stranded := e.sess.pendingPublish[pi]
	admits := stranded != nil && e.sess.observedExclusionAdmitsLocked(e.sess.sendsInFlight[pi], stranded)
	opened := stranded != nil && stranded.sendNonce != _EMPTY_
	e.sess.mu.Unlock()
	if stranded == nil || admits || opened {
		t.Fatalf("fixture: the delivery is not refused at its opener (entry %+v, admits=%v, open=%v)", stranded, admits, opened)
	}

	e.a.c.Close()
	e.s.Shutdown()
	s2, err := testMQTTRestartServerSameStore(t, e.s, e.o)
	if err != nil {
		t.Fatalf("restart: %v", err)
	}
	e.s = s2
	a, ar := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: e.clientID, cleanStart: false, props: e.props}, e.o.MQTT.Host, e.o.MQTT.Port)
	t.Cleanup(func() { a.Close() })
	testMQTTReadConnAckV5(t, ar)
	deadline := time.Now().Add(4 * e.o.MQTT.AckWait)
	for {
		_, got, _, gotPI, ok := testMQTTTryReadPublishV5(ar, time.Until(deadline))
		if !ok {
			t.Fatal("the stranded delivery was not sent after the restart")
		}
		if string(got) != "three" {
			continue
		}
		if gotPI != pi {
			t.Fatalf("after the restart the stranded delivery came under identifier %d, want %d", gotPI, pi)
		}
		break
	}
	asm := testMQTTGetAccountSessionManager(t, e.s, e.clientID)
	asm.mu.RLock()
	resumed := asm.sessions[e.clientID]
	asm.mu.RUnlock()
	if resumed == nil {
		t.Fatal("the session resumed after the restart must be resident")
	}
	after, _, _ := resumed.jsa.loadInflightRecord(subject)
	if after == nil || after.Nonce != before.Nonce {
		t.Fatalf("the delivery sent after the restart is not the stranded exchange: before %+v after %+v", before, after)
	}
	// And it completes.
	testMQTTSendPIPacket(mqttPacketPubRec, t, a, pi)
	testMQTTReadPIPacket(mqttPacketPubRel, t, ar, pi)
	testMQTTSendPIPacket(mqttPacketPubComp, t, a, pi)
	deadline = time.Now().Add(5 * time.Second)
	for {
		if _, smsg, err := resumed.jsa.loadInflightRecord(subject); err == nil && smsg == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the restored exchange's PUBCOMP never freed its slot")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
