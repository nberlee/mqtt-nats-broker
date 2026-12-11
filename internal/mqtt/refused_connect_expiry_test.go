//go:build mqtt_fulltests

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

package mqtt

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"
)

// While a CONNECT holds a client ID's gate, the expiry paths that would arm the record's
// deadline defer to it: a no-local reconcile worker returns on the residency the CONNECT
// created, a delivery that meets that residency takes the eviction branch, and a record-driven
// expiry of a due record yields to the gate. A CONNECT that then refuses and removes the session
// owes the record what they deferred, and its gate release hands it to one fresh read (issue
// #234). These tests drive real CONNECTs through that release with the periodic sweep an hour
// away and the record watch silent except for the observations a test delivers itself. They are
// serial: the expiry seams are process-global.

var errTestRefusedConnect = errors.New("test: the CONNECT is refused here")

// testRefusedConnectEnv is one server with the account's session manager up, its startup sweep
// finished, and the record watch and ownership backstop quiet for the client under test.
type testRefusedConnectEnv struct {
	s     *Server
	o     *Options
	asm   *mqttAccountSessionManager
	exits *testExpiryExits
	cid   string
	h     string
}

func testNewRefusedConnectEnv(t *testing.T, cid string) *testRefusedConnectEnv {
	t.Helper()
	t.Cleanup(setMQTTSessionExpirySweepInterval(time.Hour))
	awaitSweep := testStartupExpirySweeps(t)
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	t.Cleanup(func() { testMQTTShutdownServer(s) })
	helper := cid + "helper"
	hc, hr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: helper, cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	t.Cleanup(func() { hc.Close() })
	testMQTTReadConnAckV5(t, hr)
	asm := testMQTTGetClient(t, s, helper).mqtt.asm
	awaitSweep(t, asm)
	h := getHash(cid)
	asm.mu.Lock()
	asm.testSessPersistDrop = func(x string) bool { return x == h }
	asm.testSessRecordBackstopOff = true
	asm.mu.Unlock()
	t.Cleanup(func() {
		asm.mu.Lock()
		asm.testSessPersistDrop = nil
		asm.testSessRecordBackstopOff = false
		asm.testAcceptEntry = nil
		asm.testRestoreEntry = nil
		asm.testReconcilePause = nil
		asm.mu.Unlock()
	})
	return &testRefusedConnectEnv{s: s, o: o, asm: asm, exits: testWatchExpiryExits(t), cid: cid, h: h}
}

// plant writes the client's session record as a peer's save would, on the generation its
// serving authority names (standing one up when none does), and returns its sequence.
func (e *testRefusedConnectEnv) plant(t *testing.T, disconnectedAt int64, interval uint32) uint64 {
	t.Helper()
	al := e.asm.jsa.loadOutboundAuthority(e.cid, e.asm.sessStreamEpoch)
	if al.status == mqttOutboundAbsent {
		testAcceptAndBindAs(t, &e.asm.jsa, e.asm.domainTk, e.cid, e.asm.sessStreamEpoch, mqttNewInflightNonce(),
			_EMPTY_, mqttNewInflightNonce(), false, mqttClosingTargets{}, false)
		al = e.asm.jsa.loadOutboundAuthority(e.cid, e.asm.sessStreamEpoch)
	}
	if al.rec == nil {
		t.Fatalf("fixture: %q has no serving authority: %v", e.cid, al.status)
	}
	b, err := json.Marshal(&mqttPersistedSession{Origin: "remote", ID: e.cid, Gen: al.rec.Gen,
		WID: mqttNewRecordWID(), ExpiryInterval: interval, DisconnectedAt: disconnectedAt})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := e.asm.jsa.storeSessionMsg(e.asm.domainTk, e.h, 0, b)
	if err != nil {
		t.Fatalf("plant the session record: %v", err)
	}
	return resp.Sequence
}

func (e *testRefusedConnectEnv) record(t *testing.T) (*mqttPersistedSession, uint64) {
	t.Helper()
	return testLoadRecordFor(t, e.asm, e.h)
}

// parkEntry installs a one-shot seam that parks the first CONNECT reaching it until finish,
// whose error the seam then returns (nil lets the CONNECT go on).
func testParkConnectSeam(t *testing.T) (seam func() error, parked <-chan struct{}, finish func(error)) {
	t.Helper()
	p, r := make(chan struct{}), make(chan error, 1)
	var first, fin sync.Once
	seam = func() error {
		mine := false
		first.Do(func() { mine = true })
		if !mine {
			return nil
		}
		close(p)
		return <-r
	}
	finish = func(err error) { fin.Do(func() { r <- err }) }
	t.Cleanup(func() { finish(nil) })
	return seam, p, finish
}

// parkAcceptEntry parks the client's CONNECT as it enters its acceptance composition: it holds
// the gate, and the session it restored or published is resident. An error refuses it there,
// before the acceptance writes anything, and the refusal removes that session.
func (e *testRefusedConnectEnv) parkAcceptEntry(t *testing.T) (parked <-chan struct{}, finish func(error)) {
	t.Helper()
	seam, parked, finish := testParkConnectSeam(t)
	e.asm.mu.Lock()
	e.asm.testAcceptEntry = seam
	e.asm.mu.Unlock()
	return parked, finish
}

// parkRestoreEntry parks the client's CONNECT as it enters its restore, holding the gate; an
// error refuses it there, before the restore.
func (e *testRefusedConnectEnv) parkRestoreEntry(t *testing.T) (parked <-chan struct{}, finish func(error)) {
	t.Helper()
	seam, parked, finish := testParkConnectSeam(t)
	cid := e.cid
	e.asm.mu.Lock()
	e.asm.testRestoreEntry = func(id string) error {
		if id != cid {
			return nil
		}
		return seam()
	}
	e.asm.mu.Unlock()
	return parked, finish
}

// connect sends a persistent v5 CONNECT for the client with the given Session Expiry Interval.
func (e *testRefusedConnectEnv) connect(t *testing.T, expiry uint32) (net.Conn, *mqttReader) {
	t.Helper()
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: e.cid, cleanStart: false,
		props: mqttV5ConnPropsSessionExpiry(expiry)}, e.o.MQTT.Host, e.o.MQTT.Port)
	t.Cleanup(func() { c.Close() })
	return c, r
}

// connect311 sends a persistent MQTT 3.1.1 CONNECT for the client without waiting for its answer.
func (e *testRefusedConnectEnv) connect311(t *testing.T) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", net.JoinHostPort(e.o.MQTT.Host, strconv.Itoa(e.o.MQTT.Port)))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	if _, err := testMQTTWrite(c, mqttCreateConnectProto(&mqttConnInfo{clientID: e.cid, cleanSess: false})); err != nil {
		t.Fatalf("write the CONNECT: %v", err)
	}
	return c
}

// awaitGateReleased waits until no CONNECT holds the client's gate: the release and its expiry
// settlement are one critical section, so whatever the release installed is installed now, and
// the hold's owed-expiry key is gone with it.
func (e *testRefusedConnectEnv) awaitGateReleased(t *testing.T) {
	t.Helper()
	for limit := time.Now().Add(testRecordExpiryTimeout); ; time.Sleep(5 * time.Millisecond) {
		e.asm.mu.RLock()
		_, held := e.asm.sessLocked[e.cid]
		_, keyed := e.asm.connectExpiryOwed[e.cid]
		e.asm.mu.RUnlock()
		if !held {
			if keyed {
				t.Fatal("the CONNECT released the gate and kept its owed-expiry key")
			}
			return
		}
		if time.Now().After(limit) {
			t.Fatal("the CONNECT never released the client-ID gate")
		}
	}
}

// awaitEvictionDecision returns a channel closed when the client's next eviction worker
// completes having applied nothing; one that applies an eviction fails the test.
func (e *testRefusedConnectEnv) awaitEvictionDecision(t *testing.T) <-chan struct{} {
	t.Helper()
	done := make(chan struct{})
	var once sync.Once
	h := e.h
	e.asm.mu.Lock()
	e.asm.testEvictComplete = func(x string, applied bool) {
		if x != h {
			return
		}
		if applied {
			t.Errorf("fixture: the eviction applied while the CONNECT held the gate")
		}
		once.Do(func() { close(done) })
	}
	e.asm.mu.Unlock()
	t.Cleanup(func() {
		e.asm.mu.Lock()
		e.asm.testEvictComplete = nil
		e.asm.mu.Unlock()
	})
	return done
}

func (e *testRefusedConnectEnv) resident() *mqttSession {
	e.asm.mu.RLock()
	defer e.asm.mu.RUnlock()
	return e.asm.sessByHash[e.h]
}

func (e *testRefusedConnectEnv) tokensMinted() uint64 {
	e.asm.mu.RLock()
	defer e.asm.mu.RUnlock()
	return e.asm.expiryTokens
}

// armFire installs an immediate record-route fire for the client and returns its token.
func (e *testRefusedConnectEnv) armFire() uint64 {
	e.asm.mu.Lock()
	defer e.asm.mu.Unlock()
	e.asm.scheduleSessionExpiryLocked(e.s, e.h, 0)
	return e.asm.pendingExpiries[e.h].token
}

// runParkedWorker delivers the record observation at seq through the record watch's own handoff
// (the client is not resident, so the delivery dispatches a no-local reconcile worker) and returns
// once that worker has loaded the record, parked before its decision. done closes once the
// worker has finished.
func (e *testRefusedConnectEnv) runParkedWorker(t *testing.T, seq uint64) (release, done chan struct{}) {
	t.Helper()
	if e.resident() != nil {
		t.Fatal("fixture: the observation must be delivered while the client is not resident")
	}
	ps, at := e.record(t)
	if ps == nil || at != seq {
		t.Fatalf("fixture: the record to observe is not at sequence %d", seq)
	}
	loaded := make(chan struct{})
	release, done = make(chan struct{}), make(chan struct{})
	var once sync.Once
	h := e.h
	e.asm.mu.Lock()
	e.asm.testReconcilePause = func(x string) {
		if x != h {
			return
		}
		once.Do(func() { close(loaded) })
		<-release
	}
	e.asm.mu.Unlock()
	e.asm.deliverSessionRecordObservation(h, seq, ps, false)
	testAwaitRecordExpiry(t, loaded, "the reconcile worker's load")
	e.asm.mu.Lock()
	e.asm.testReconcilePause = nil
	e.asm.mu.Unlock()
	go func() {
		defer close(done)
		for {
			e.asm.mu.RLock()
			st := e.asm.reconcileWM[h]
			finished := st == nil || st.inFlight == 0
			e.asm.mu.RUnlock()
			if finished {
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	return release, done
}

// testAwaitConnectRefused waits for the CONNECT on c to be answered with anything but success: a
// transport close before any packet, or a complete CONNACK carrying a failure reason. A success,
// any other packet, a truncated packet or no answer at all fails the test.
func testAwaitConnectRefused(t *testing.T, c net.Conn) {
	t.Helper()
	if err := c.SetReadDeadline(time.Now().Add(testRecordExpiryTimeout)); err != nil {
		t.Fatal(err)
	}
	var first [1]byte
	if _, err := io.ReadFull(c, first[:]); err != nil {
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			t.Fatal("the CONNECT was never answered")
		}
		return
	}
	var length, shift int
	for i := 0; ; i++ {
		var b [1]byte
		if _, err := io.ReadFull(c, b[:]); err != nil || i == 4 {
			t.Fatalf("the CONNECT's answer was truncated in its length: %v", err)
		}
		length |= int(b[0]&0x7f) << shift
		if b[0]&0x80 == 0 {
			break
		}
		shift += 7
	}
	body := make([]byte, length)
	if _, err := io.ReadFull(c, body); err != nil {
		t.Fatalf("the CONNECT's answer was truncated: %v", err)
	}
	if first[0]&mqttPacketMask != mqttPacketConnectAck || len(body) < 2 {
		t.Fatalf("the CONNECT was answered with packet 0x%x, not a CONNACK", first[0])
	}
	if body[1] == mqttConnAckRCConnectionAccepted {
		t.Fatal("the CONNECT under test was accepted")
	}
}

// refuseAndExpectTheRecordRead lets the parked CONNECT on c be refused (refuse), and asserts that
// the refusal left no session resident, that its gate release installed a fresh read, that the
// record that read is about to decide is still the one at seq with the given terms, and that the
// read arms the record's deadline, which deletes it on time (see expectTheDeadlineChain).
func (e *testRefusedConnectEnv) refuseAndExpectTheRecordRead(t *testing.T, refuse func(), c net.Conn,
	seq uint64, stamp int64, interval uint32) {
	t.Helper()
	parked, release := e.exits.parkFirstStart(t, e.h)
	refuse()
	testAwaitConnectRefused(t, c)
	e.awaitGateReleased(t)
	if s := e.resident(); s != nil {
		t.Fatalf("fixture: the refused CONNECT left its session resident")
	}
	_, rel, ok := testExpiryEntry(e.asm, e.h)
	if !ok {
		t.Fatal("the refused CONNECT's gate release handed the record to no fresh read")
	}
	testAwaitRecordExpiry(t, parked, "the release's read")
	e.expectRecord(t, seq, stamp, interval)
	release()
	e.expectTheDeadlineChain(t, rel, mqttSessionExpiryDeadline(stamp, interval))
}

// expectRecord asserts the stored record is still the one at seq, with the given terms.
func (e *testRefusedConnectEnv) expectRecord(t *testing.T, seq uint64, stamp int64, interval uint32) {
	t.Helper()
	rec, at := e.record(t)
	if rec == nil || at != seq || rec.DisconnectedAt != stamp || rec.ExpiryInterval != interval {
		t.Fatalf("fixture: the record moved before the release's read: present=%v sequence %d (want %d)",
			rec != nil, at, seq)
	}
}

// expectTheDeadlineChain asserts that the read of token rel installs the record's deadline under a
// token of its own, and that the record is deleted at that deadline: not before it, not an hour
// later, and by a callback that starts at or after it.
func (e *testRefusedConnectEnv) expectTheDeadlineChain(t *testing.T, rel uint64, deadline time.Time) {
	t.Helper()
	e.exits.mustExit(t, e.h, rel)
	_, dl, ok := testExpiryEntry(e.asm, e.h)
	if !ok || dl == rel {
		t.Fatalf("the release's read armed no deadline for the finite record: present=%v token=%d", ok, dl)
	}
	time.Sleep(time.Until(deadline) - 500*time.Millisecond)
	if rec, _ := e.record(t); rec == nil {
		t.Fatal("the session was expired before the record's deadline")
	}
	for limit := time.Now().Add(time.Until(deadline) + 3*time.Second); ; time.Sleep(20 * time.Millisecond) {
		if rec, _ := e.record(t); rec == nil {
			break
		}
		if time.Now().After(limit) {
			t.Fatal("the finite record was never expired at its deadline")
		}
	}
	if at, ok := e.exits.firstEntry(e.h, dl); !ok || at.Before(deadline) {
		t.Fatalf("the deadline's timer must start at or after it: started=%v at %v, deadline %v", ok, at, deadline)
	}
}

// The issue's ordering. A record-route fire reads the record while the client is connected on a
// peer and parks; the peer then disconnects with a finite interval, and this broker's reconcile
// worker reads that record and parks. The old fire settles on its connected read and consumes
// its entry. A local CONNECT restores the session and, holding the gate, makes the worker return
// on residency. The CONNECT is refused before it commits and removes the session. Its gate
// release hands the record to a fresh read, which arms the finite deadline.
//
// Mutations: the release installing nothing; publication (addSession) not marking the CONNECT;
// the hold's key not created; the release deciding from the CONNECT's own es.c.
func TestRefusedRestoreHandsTheRecordToAFreshRead(t *testing.T) {
	e := testNewRefusedConnectEnv(t, "rcissueorder")
	e.plant(t, 0, 5)
	readParked, readRelease := testParkRecordReadOnce(t, e.h)
	fired := e.armFire()
	testAwaitRecordExpiry(t, readParked, "the connected read")
	stamp := time.Now().Unix()
	seq := e.plant(t, stamp, 5)
	workerRelease, workerDone := e.runParkedWorker(t, seq)
	readRelease()
	e.exits.mustExit(t, e.h, fired)
	if _, _, ok := testExpiryEntry(e.asm, e.h); ok {
		t.Fatal("fixture: the connected read left an entry installed")
	}

	acceptParked, finish := e.parkAcceptEntry(t)
	c, _ := e.connect(t, 5)
	testAwaitRecordExpiry(t, acceptParked, "the CONNECT's acceptance")
	if e.resident() == nil {
		t.Fatal("fixture: the CONNECT's restored session is not resident")
	}
	close(workerRelease)
	testAwaitRecordExpiry(t, workerDone, "the reconcile worker")
	if e.resident() == nil {
		t.Fatal("fixture: the worker must decide while the restored session is resident")
	}
	if _, _, ok := testExpiryEntry(e.asm, e.h); ok {
		t.Fatal("fixture: the worker armed the record although the session was resident")
	}
	e.refuseAndExpectTheRecordRead(t, func() { finish(errTestRefusedConnect) }, c, seq, stamp, 5)
}

// The same ordering with no older reader: the slot was empty because the client was connected on
// the peer. The refusing CONNECT is an MQTT 5.0 one, or an MQTT 3.1.1 one resuming the same
// finite record: the hold's bookkeeping does not depend on the protocol level.
//
// Mutations: the release installing nothing; publication not marking the CONNECT; the hold's
// key registered only for MQTT 5.0 CONNECTs.
func TestRefusedRestoreWithAnEmptySlotHandsTheRecordToAFreshRead(t *testing.T) {
	for _, v5 := range []bool{true, false} {
		name := "mqtt311"
		if v5 {
			name = "mqtt5"
		}
		t.Run(name, func(t *testing.T) {
			e := testNewRefusedConnectEnv(t, "rcemptyslot"+name)
			e.plant(t, 0, 5)
			stamp := time.Now().Unix()
			seq := e.plant(t, stamp, 5)
			workerRelease, workerDone := e.runParkedWorker(t, seq)
			acceptParked, finish := e.parkAcceptEntry(t)
			var c net.Conn
			if v5 {
				c, _ = e.connect(t, 5)
			} else {
				c = e.connect311(t)
			}
			testAwaitRecordExpiry(t, acceptParked, "the CONNECT's acceptance")
			close(workerRelease)
			testAwaitRecordExpiry(t, workerDone, "the reconcile worker")
			if e.resident() == nil {
				t.Fatal("fixture: the worker must decide while the restored session is resident")
			}
			if _, _, ok := testExpiryEntry(e.asm, e.h); ok {
				t.Fatal("fixture: the worker armed the record although the session was resident")
			}
			e.refuseAndExpectTheRecordRead(t, func() { finish(errTestRefusedConnect) }, c, seq, stamp, 5)
		})
	}
}

// The older reader is still holding its entry, dispatched and parked after its connected read,
// when the refused CONNECT releases the gate. The release REPLACES that entry under a fresh
// token: the old reader then settles on a token mismatch and installs nothing, and the fresh read
// arms the finite deadline. Filling only an empty slot would leave the old reader's token, and
// its settlement would consume it on the connected read.
//
// Mutation: the release filling only an absent slot.
func TestRefusedRestoreReplacesAReaderThatReadTheOlderRecord(t *testing.T) {
	e := testNewRefusedConnectEnv(t, "rclatereader")
	e.plant(t, 0, 5)
	readParked, readRelease := testParkRecordReadOnce(t, e.h)
	fired := e.armFire()
	testAwaitRecordExpiry(t, readParked, "the connected read")
	stamp := time.Now().Unix()
	seq := e.plant(t, stamp, 5)
	workerRelease, workerDone := e.runParkedWorker(t, seq)
	acceptParked, finish := e.parkAcceptEntry(t)
	c, _ := e.connect(t, 5)
	testAwaitRecordExpiry(t, acceptParked, "the CONNECT's acceptance")
	close(workerRelease)
	testAwaitRecordExpiry(t, workerDone, "the reconcile worker")
	if e.resident() == nil {
		t.Fatal("fixture: the worker must decide while the restored session is resident")
	}
	if _, tok, ok := testExpiryEntry(e.asm, e.h); !ok || tok != fired {
		t.Fatalf("fixture: the old reader's entry must be installed before the release: present=%v token=%d, want %d",
			ok, tok, fired)
	}

	parked, release := e.exits.parkFirstStart(t, e.h)
	finish(errTestRefusedConnect)
	testAwaitConnectRefused(t, c)
	e.awaitGateReleased(t)
	_, rel, ok := testExpiryEntry(e.asm, e.h)
	if !ok || rel == fired {
		t.Fatalf("the release left the old reader's entry in place: present=%v token=%d", ok, rel)
	}
	testAwaitRecordExpiry(t, parked, "the release's read")
	readRelease()
	e.exits.mustExit(t, e.h, fired)
	if _, tok, ok := testExpiryEntry(e.asm, e.h); !ok || tok != rel {
		t.Fatalf("the old reader's settlement displaced the release's read: present=%v token=%d, want %d", ok, tok, rel)
	}
	e.expectRecord(t, seq, stamp, 5)
	release()
	e.expectTheDeadlineChain(t, rel, mqttSessionExpiryDeadline(stamp, 5))
}

// A session already resident when the CONNECT took the gate (unbound, never expiring, so no
// timer), and a peer's finite disconnect delivered while the CONNECT holds the gate: the delivery
// takes the eviction branch, which needs the gate, and finds nothing once the refusal removed the
// session. The CONNECT was marked at its initial lookup, so its release hands the record to a
// fresh read.
//
// Mutation: the initial lookup not marking the CONNECT.
func TestRefusedConnectOverAResidentSessionHandsTheRecordToAFreshRead(t *testing.T) {
	e := testNewRefusedConnectEnv(t, "rcresident")
	c, r := e.connect(t, mqttSessionNeverExpire)
	if _, rc, _ := testMQTTReadConnAckV5(t, r); rc != mqttConnAckRCConnectionAccepted {
		t.Fatalf("fixture: the first connection was refused: 0x%x", rc)
	}
	c.Close()
	for limit := time.Now().Add(testRecordExpiryTimeout); ; time.Sleep(5 * time.Millisecond) {
		if sess := e.resident(); sess != nil {
			sess.mu.Lock()
			bound := sess.c != nil
			sess.mu.Unlock()
			if !bound {
				break
			}
		}
		if time.Now().After(limit) {
			t.Fatal("fixture: the closed session never became resident and unbound")
		}
	}
	e.awaitGateReleased(t)
	if _, _, ok := testExpiryEntry(e.asm, e.h); ok {
		t.Fatal("fixture: a never-expiring session has a timer")
	}

	acceptParked, finish := e.parkAcceptEntry(t)
	c2, _ := e.connect(t, mqttSessionNeverExpire)
	testAwaitRecordExpiry(t, acceptParked, "the CONNECT's acceptance")
	stamp := time.Now().Unix()
	seq := e.plant(t, stamp, 5)
	ps, _ := e.record(t)
	evicted := e.awaitEvictionDecision(t)
	e.asm.deliverSessionRecordObservation(e.h, seq, ps, false)
	testAwaitRecordExpiry(t, evicted, "the eviction's deferral on the held gate")
	e.refuseAndExpectTheRecordRead(t, func() { finish(errTestRefusedConnect) }, c2, seq, stamp, 5)
}

// A due record, not resident here, whose record-driven expiry reads it while a CONNECT holds the
// gate before its restore: the expiry yields to the gate and consumes its entry. The CONNECT is
// refused before its restore (which would otherwise have discarded the overdue record itself), so
// the record is still there, and the release hands it to a fresh read that expires it.
//
// Mutation: the record route's yield not marking the CONNECT.
func TestRefusedConnectHandsADueRecordItWasYieldedToAFreshRead(t *testing.T) {
	e := testNewRefusedConnectEnv(t, "rcdueyield")
	stamp := time.Now().Unix() - 100
	seq := e.plant(t, stamp, 1)
	restoreParked, finish := e.parkRestoreEntry(t)
	c, _ := e.connect(t, 5)
	testAwaitRecordExpiry(t, restoreParked, "the CONNECT's restore")
	fired := e.armFire()
	e.exits.mustExit(t, e.h, fired)
	if _, _, ok := testExpiryEntry(e.asm, e.h); ok {
		t.Fatal("fixture: the yielding expiry left an entry installed")
	}
	e.expectRecord(t, seq, stamp, 1)
	// Another client's CONNECT holds and releases its own gate meanwhile: its release spends its
	// own owed-expiry key and must leave this CONNECT's mark alone.
	other := e.cid + "other"
	oc, or := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: other, cleanStart: true}, e.o.MQTT.Host, e.o.MQTT.Port)
	t.Cleanup(func() { oc.Close() })
	if _, rc, _ := testMQTTReadConnAckV5(t, or); rc != mqttConnAckRCConnectionAccepted {
		t.Fatalf("fixture: the other client's CONNECT was refused: 0x%x", rc)
	}
	for limit := time.Now().Add(testRecordExpiryTimeout); ; time.Sleep(5 * time.Millisecond) {
		e.asm.mu.RLock()
		_, held := e.asm.sessLocked[other]
		e.asm.mu.RUnlock()
		if !held {
			break
		}
		if time.Now().After(limit) {
			t.Fatal("fixture: the other client's CONNECT never released its gate")
		}
	}

	parked, release := e.exits.parkFirstStart(t, e.h)
	finish(errTestRefusedConnect)
	testAwaitConnectRefused(t, c)
	e.awaitGateReleased(t)
	_, rel, ok := testExpiryEntry(e.asm, e.h)
	if !ok || rel == fired {
		t.Fatalf("the refused CONNECT's release handed the due record to no fresh read: present=%v token=%d", ok, rel)
	}
	testAwaitRecordExpiry(t, parked, "the release's read")
	e.expectRecord(t, seq, stamp, 1)
	release()
	e.exits.mustExit(t, e.h, rel)
	for limit := time.Now().Add(testRecordExpiryTimeout); ; time.Sleep(20 * time.Millisecond) {
		if rec, _ := e.record(t); rec == nil {
			break
		}
		if time.Now().After(limit) {
			t.Fatal("the due record was never expired")
		}
	}
}

// A CONNECT refused before it found or published any session (a client ID with no record,
// refused before its restore) was handed nothing: its release mints no token. Compared on the
// manager's token counter, because a fresh read of an absent record settles at once.
//
// Mutation: the release ignoring whether the hold was owed.
func TestRefusedConnectThatHeldNoSessionStartsNoRead(t *testing.T) {
	e := testNewRefusedConnectEnv(t, "rcnosession")
	restoreParked, finish := e.parkRestoreEntry(t)
	e.connect(t, 5)
	testAwaitRecordExpiry(t, restoreParked, "the CONNECT's restore")
	before := e.tokensMinted()
	finish(errTestRefusedConnect)
	e.awaitGateReleased(t)
	if after := e.tokensMinted(); after != before {
		t.Fatalf("a CONNECT that held no session started %d expiry read(s) at its release", after-before)
	}
}

// A CONNECT that binds leaves its session resident and bound: its release starts nothing, and the
// connection's own close owns the next deadline.
//
// Mutation: the release installing although a session is resident.
func TestSuccessfulConnectStartsNoRead(t *testing.T) {
	e := testNewRefusedConnectEnv(t, "rcsuccess")
	e.plant(t, 0, 3600)
	seq := e.plant(t, time.Now().Unix(), 3600)
	workerRelease, workerDone := e.runParkedWorker(t, seq)
	acceptParked, finish := e.parkAcceptEntry(t)
	_, r := e.connect(t, 3600)
	testAwaitRecordExpiry(t, acceptParked, "the CONNECT's acceptance")
	close(workerRelease)
	testAwaitRecordExpiry(t, workerDone, "the reconcile worker")
	if _, _, ok := testExpiryEntry(e.asm, e.h); ok {
		t.Fatal("fixture: the worker armed the record although the session was resident")
	}
	before := e.tokensMinted()
	finish(nil)
	if _, rc, _ := testMQTTReadConnAckV5(t, r); rc != mqttConnAckRCConnectionAccepted {
		t.Fatalf("fixture: the CONNECT was refused: 0x%x", rc)
	}
	e.awaitGateReleased(t)
	if after := e.tokensMinted(); after != before {
		t.Fatalf("a successful CONNECT started %d expiry read(s) at its release", after-before)
	}
	if _, _, ok := testExpiryEntry(e.asm, e.h); ok {
		t.Fatal("a successful CONNECT left an expiry entry installed")
	}
}

// A refusal that leaves the session resident (a CONNECT refused before its restore over an
// unbound resident with a pending deadline) leaves the resident's own timer exactly as it was.
//
// Mutation: the release installing although a session is resident.
func TestRefusedConnectLeavesAResidentsTimerAlone(t *testing.T) {
	e := testNewRefusedConnectEnv(t, "rcresidenttimer")
	c, r := e.connect(t, 3600)
	if _, rc, _ := testMQTTReadConnAckV5(t, r); rc != mqttConnAckRCConnectionAccepted {
		t.Fatalf("fixture: the first connection was refused: 0x%x", rc)
	}
	c.Close()
	var tok uint64
	for limit := time.Now().Add(testRecordExpiryTimeout); ; time.Sleep(5 * time.Millisecond) {
		if _, x, ok := testExpiryEntry(e.asm, e.h); ok {
			tok = x
			break
		}
		if time.Now().After(limit) {
			t.Fatal("fixture: the close never armed its deadline")
		}
	}
	e.awaitGateReleased(t)
	sess := e.resident()
	if sess == nil {
		t.Fatal("fixture: the closed session is not resident")
	}

	restoreParked, finish := e.parkRestoreEntry(t)
	e.connect(t, 3600)
	testAwaitRecordExpiry(t, restoreParked, "the CONNECT's restore")
	finish(errTestRefusedConnect)
	e.awaitGateReleased(t)
	if got := e.resident(); got != sess {
		t.Fatal("fixture: the refusal did not leave the same session resident")
	}
	tm, x, ok := testExpiryEntry(e.asm, e.h)
	if !ok || x != tok {
		t.Fatalf("the refused CONNECT's release replaced the resident's own timer: present=%v token=%d, want %d", ok, x, tok)
	}
	// Still pending, an hour out: the release must not have stopped it either.
	if !tm.Stop() {
		t.Fatal("the refused CONNECT's release stopped the resident's own timer")
	}
}

// A CONNECT whose restore found no record publishes a fresh object at its provisional bind. A
// peer's finite disconnect read by a reconcile worker before that publication makes the worker
// return on the fresh object's residency; the CONNECT is then refused and removes it. The
// publication marked the CONNECT, so its release hands the record to a fresh read.
//
// The record the worker read is deleted before the CONNECT's restore, so that restore finds none,
// and planted again before the worker decides: what the test drives is the publication, the
// worker's residency return and the refusal, in that order.
//
// Mutation: publication (addSession) not marking the CONNECT.
func TestRefusedFreshSessionHandsAWorkersRecordToAFreshRead(t *testing.T) {
	e := testNewRefusedConnectEnv(t, "rcfreshworker")
	seq := e.plant(t, time.Now().Unix(), 5)
	workerRelease, workerDone := e.runParkedWorker(t, seq)
	if err := e.asm.jsa.deleteMsg(mqttSessStreamName, seq, true); err != nil {
		t.Fatalf("fixture: delete the read record: %v", err)
	}
	acceptParked, finish := e.parkAcceptEntry(t)
	c, _ := e.connect(t, 5)
	testAwaitRecordExpiry(t, acceptParked, "the CONNECT's acceptance")
	if e.resident() == nil {
		t.Fatal("fixture: the CONNECT's fresh session is not resident")
	}
	stamp := time.Now().Unix()
	seq2 := e.plant(t, stamp, 5)
	close(workerRelease)
	testAwaitRecordExpiry(t, workerDone, "the reconcile worker")
	if e.resident() == nil {
		t.Fatal("fixture: the worker must decide while the fresh session is resident")
	}
	if _, _, ok := testExpiryEntry(e.asm, e.h); ok {
		t.Fatal("fixture: the worker armed the record although the session was resident")
	}
	// The acceptance goes on and refuses on its own: the peer's serving authority stands, and
	// this CONNECT's fresh object has no record behind it.
	e.refuseAndExpectTheRecordRead(t, func() { finish(nil) }, c, seq2, stamp, 5)
}

// The same fresh object, with the peer's finite disconnect delivered after the publication: the
// delivery takes the eviction branch, which needs the gate the CONNECT holds. The refusal removes
// the object and the release hands the record to a fresh read.
//
// Mutation: publication (addSession) not marking the CONNECT.
func TestRefusedFreshSessionHandsAnEvictionsRecordToAFreshRead(t *testing.T) {
	e := testNewRefusedConnectEnv(t, "rcfresheviction")
	acceptParked, finish := e.parkAcceptEntry(t)
	c, _ := e.connect(t, 5)
	testAwaitRecordExpiry(t, acceptParked, "the CONNECT's acceptance")
	if e.resident() == nil {
		t.Fatal("fixture: the CONNECT's fresh session is not resident")
	}
	stamp := time.Now().Unix()
	seq := e.plant(t, stamp, 5)
	ps, _ := e.record(t)
	evicted := e.awaitEvictionDecision(t)
	e.asm.deliverSessionRecordObservation(e.h, seq, ps, false)
	testAwaitRecordExpiry(t, evicted, "the eviction's deferral on the held gate")
	e.refuseAndExpectTheRecordRead(t, func() { finish(nil) }, c, seq, stamp, 5)
}

// The release's fresh read starts at once, whatever backoff the entry it replaces had built up
// from failed loads, and carries that backoff: a load that fails again backs off from it rather
// than starting over. A record-route fire whose load failed is re-armed under its token with the
// fire retry as its backoff; a CONNECT restores the session and is refused; the release's fire
// starts long before that retry would have, its load fails, and its retry is the doubled backoff.
//
// Mutation: the release's fire armed with the carried backoff as its delay (and no backoff).
func TestRefusedConnectStartsItsReadAtOnceAndCarriesTheBackoff(t *testing.T) {
	const retry = 4 * time.Second
	testSetExpiryFireRetry(t, retry)
	e := testNewRefusedConnectEnv(t, "rcbackoff")
	stamp := time.Now().Unix()
	e.plant(t, stamp, 3600)
	var mu sync.Mutex
	var loads int
	var delays []time.Duration
	h := e.h
	fail := func(x string) error {
		if x != h {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		loads++
		return errors.New("test: the record load fails")
	}
	mqttTestExpiryRecordLoadHookV.Store(&fail)
	armed := func(x string, d time.Duration) {
		if x == h {
			mu.Lock()
			delays = append(delays, d)
			mu.Unlock()
		}
	}
	mqttTestExpiryRetryArmedHookV.Store(&armed)
	t.Cleanup(func() {
		mqttTestExpiryRecordLoadHookV.Store(nil)
		mqttTestExpiryRetryArmedHookV.Store(nil)
	})
	fired := e.armFire()
	e.exits.mustExit(t, h, fired)
	pending, tok, ok := testExpiryEntry(e.asm, h)
	if !ok || tok != fired {
		t.Fatalf("fixture: the failed load must keep its token: present=%v token=%d", ok, tok)
	}
	acceptParked, finish := e.parkAcceptEntry(t)
	c, _ := e.connect(t, 3600)
	testAwaitRecordExpiry(t, acceptParked, "the CONNECT's acceptance")
	refusedAt := time.Now()
	finish(errTestRefusedConnect)
	testAwaitConnectRefused(t, c)
	e.awaitGateReleased(t)
	_, rel, ok := testExpiryEntry(e.asm, h)
	if !ok || rel == fired {
		t.Fatalf("the release handed the record to no fresh read: present=%v token=%d", ok, rel)
	}
	// The replaced entry's retry, not yet due, was stopped: a live one would hold its callback
	// until its own deadline, one per refusal.
	if pending.Stop() {
		t.Fatal("the release left the replaced entry's timer running")
	}
	e.exits.mustExit(t, h, rel)
	if at, ok := e.exits.firstEntry(h, rel); !ok || at.Sub(refusedAt) >= retry/2 {
		t.Fatalf("the release's read waited for the replaced entry's backoff: started=%v %v after the refusal",
			ok, at.Sub(refusedAt))
	}
	mu.Lock()
	defer mu.Unlock()
	if loads != 2 || len(delays) != 2 {
		t.Fatalf("fixture: want two failed loads and two retries, got %d and %v", loads, delays)
	}
	if delays[0] != retry || delays[1] != 2*retry {
		t.Fatalf("the release's read did not carry the backoff: retries %v, want %v then %v", delays, retry, 2*retry)
	}
}

// A CONNECT owed an expiry read that is refused after the account manager's shutdown tore the
// timer map down installs nothing (no timer is armed on a manager going away) and still releases
// its gate and its owed-expiry key.
//
// Mutation: the release's shutdown guard removed (the install then writes a nil map).
func TestRefusedConnectAfterShutdownInstallsNothing(t *testing.T) {
	e := testNewRefusedConnectEnv(t, "rcshutdown")
	e.plant(t, time.Now().Unix(), 3600)
	acceptParked, finish := e.parkAcceptEntry(t)
	c, _ := e.connect(t, 3600)
	testAwaitRecordExpiry(t, acceptParked, "the CONNECT's acceptance")
	e.asm.mu.Lock()
	for _, p := range e.asm.pendingExpiries {
		p.timer.Stop()
	}
	e.asm.pendingExpiries = nil
	e.asm.mu.Unlock()
	finish(errTestRefusedConnect)
	testAwaitConnectRefused(t, c)
	e.awaitGateReleased(t)
	e.asm.mu.RLock()
	gone := e.asm.pendingExpiries == nil
	e.asm.mu.RUnlock()
	if !gone {
		t.Fatal("the release installed an expiry entry on a manager that was shutting down")
	}
}

// A replaced retry that is already dispatched (its callback is inside its record load) still
// hands its backoff, built up over two failed loads, to the release's read: a store that keeps failing is not retried from the
// start again because a CONNECT refused while a load was in flight.
//
// Mutation: the backoff carried only when the replaced timer was still pending.
func TestRefusedConnectCarriesTheBackoffOfARetryInFlight(t *testing.T) {
	const retry = time.Second
	testSetExpiryFireRetry(t, retry)
	e := testNewRefusedConnectEnv(t, "rcbackoffinflight")
	e.plant(t, time.Now().Unix(), 3600)
	var mu sync.Mutex
	var loads int
	var delays []time.Duration
	inLoad, releaseLoad := make(chan struct{}), make(chan struct{})
	var relOnce sync.Once
	t.Cleanup(func() { relOnce.Do(func() { close(releaseLoad) }) })
	h := e.h
	fail := func(x string) error {
		if x != h {
			return nil
		}
		mu.Lock()
		loads++
		n := loads
		mu.Unlock()
		if n == 3 {
			close(inLoad)
			<-releaseLoad
		}
		return errors.New("test: the record load fails")
	}
	mqttTestExpiryRecordLoadHookV.Store(&fail)
	armed := func(x string, d time.Duration) {
		if x == h {
			mu.Lock()
			delays = append(delays, d)
			mu.Unlock()
		}
	}
	mqttTestExpiryRetryArmedHookV.Store(&armed)
	t.Cleanup(func() {
		mqttTestExpiryRecordLoadHookV.Store(nil)
		mqttTestExpiryRetryArmedHookV.Store(nil)
	})
	fired := e.armFire()
	e.exits.mustExit(t, h, fired)
	testAwaitRecordExpiry(t, inLoad, "the retry's load")
	acceptParked, finish := e.parkAcceptEntry(t)
	c, _ := e.connect(t, 3600)
	testAwaitRecordExpiry(t, acceptParked, "the CONNECT's acceptance")
	finish(errTestRefusedConnect)
	testAwaitConnectRefused(t, c)
	e.awaitGateReleased(t)
	_, rel, ok := testExpiryEntry(e.asm, h)
	if !ok || rel == fired {
		t.Fatalf("the release handed the record to no fresh read: present=%v token=%d", ok, rel)
	}
	e.exits.mustExit(t, h, rel)
	relOnce.Do(func() { close(releaseLoad) })
	e.exits.awaitTokenReturns(t, h, fired, 2)
	if _, tok, ok := testExpiryEntry(e.asm, h); !ok || tok != rel {
		t.Fatalf("the replaced retry's settlement displaced the release's read: present=%v token=%d, want %d", ok, tok, rel)
	}
	mu.Lock()
	defer mu.Unlock()
	if loads != 4 || len(delays) != 3 {
		t.Fatalf("fixture: want four failed loads and three retries, got %d and %v", loads, delays)
	}
	// Two settled failures built the backoff to two steps; the release's read continues from it.
	if delays[0] != retry || delays[1] != 2*retry || delays[2] != 4*retry {
		t.Fatalf("the release's read did not carry the in-flight retry's backoff: retries %v, want %v, %v, %v",
			delays, retry, 2*retry, 4*retry)
	}
}

// A refused CONNECT's release replaces an ordinary pending deadline too, not only a dispatched
// reader or a backing-off retry: the client's timer for an older, later deadline is installed
// and pending, a peer's shorter finite disconnect is written while the CONNECT holds the gate,
// and the release's read arms the shorter deadline, which expires the record on time.
//
// Mutation: the release stopping a pending entry with no backoff and installing nothing.
func TestRefusedRestoreReplacesAPendingDeadline(t *testing.T) {
	e := testNewRefusedConnectEnv(t, "rcpendingdeadline")
	e.plant(t, time.Now().Unix(), 3600)
	e.asm.mu.Lock()
	e.asm.scheduleSessionExpiryLocked(e.s, e.h, time.Hour)
	old := e.asm.pendingExpiries[e.h]
	e.asm.mu.Unlock()
	acceptParked, finish := e.parkAcceptEntry(t)
	c, _ := e.connect(t, 3600)
	testAwaitRecordExpiry(t, acceptParked, "the CONNECT's acceptance")
	stamp := time.Now().Unix()
	seq := e.plant(t, stamp, 5)
	if _, tok, ok := testExpiryEntry(e.asm, e.h); !ok || tok != old.token {
		t.Fatalf("fixture: the pending deadline must be installed before the release: present=%v token=%d", ok, tok)
	}
	e.refuseAndExpectTheRecordRead(t, func() { finish(errTestRefusedConnect) }, c, seq, stamp, 5)
	if old.timer.Stop() {
		t.Fatal("the release left the replaced deadline's timer running")
	}
}

// A session resident when the CONNECT took the gate earns the hold a fresh read even when the
// CONNECT itself removes it before publishing anything: here the resident is stale (a peer's
// clean start serves a newer generation, whose finite record the peer wrote), the CONNECT's
// authority check disposes it, and the CONNECT is then refused before its restore. The release
// hands the peer's record to a fresh read, which arms its deadline.
//
// Mutation: the resident's mark taken only when it survives to the restore.
func TestRefusedConnectThatDisposedAStaleResidentHandsTheRecordToAFreshRead(t *testing.T) {
	e := testNewRefusedConnectEnv(t, "rcstaleresident")
	c, r := e.connect(t, mqttSessionNeverExpire)
	if _, rc, _ := testMQTTReadConnAckV5(t, r); rc != mqttConnAckRCConnectionAccepted {
		t.Fatalf("fixture: the first connection was refused: 0x%x", rc)
	}
	c.Close()
	var stale *mqttSession
	for limit := time.Now().Add(testRecordExpiryTimeout); ; time.Sleep(5 * time.Millisecond) {
		if sess := e.resident(); sess != nil {
			sess.mu.Lock()
			bound := sess.c != nil
			sess.mu.Unlock()
			if !bound {
				stale = sess
				break
			}
		}
		if time.Now().After(limit) {
			t.Fatal("fixture: the closed session never became resident and unbound")
		}
	}
	e.awaitGateReleased(t)

	// A peer's clean start serves a newer generation, and the peer disconnects with a short
	// finite interval.
	testAcceptAndBindAs(t, &e.asm.jsa, e.asm.domainTk, e.cid, e.asm.sessStreamEpoch, mqttNewInflightNonce(),
		_EMPTY_, mqttNewInflightNonce(), true, mqttClosingTargets{}, false)
	stamp := time.Now().Unix()
	seq := e.plant(t, stamp, 5)
	if al := e.asm.jsa.loadOutboundAuthority(e.cid, e.asm.sessStreamEpoch); al.rec == nil || al.rec.Gen == stale.gen {
		t.Fatal("fixture: the peer's acceptance did not move the generation past the resident's")
	}

	restoreParked, finish := e.parkRestoreEntry(t)
	c2, _ := e.connect(t, mqttSessionNeverExpire)
	testAwaitRecordExpiry(t, restoreParked, "the CONNECT's restore")
	if e.resident() != nil {
		t.Fatal("fixture: the CONNECT did not dispose of the stale resident before its restore")
	}
	e.refuseAndExpectTheRecordRead(t, func() { finish(errTestRefusedConnect) }, c2, seq, stamp, 5)
}
