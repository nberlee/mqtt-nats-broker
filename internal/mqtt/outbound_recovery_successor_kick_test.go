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
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// issue #209: a session that ends with its broker's shutdown — a clean session, or a v5 Clean Start
// with no session expiry — is torn down by that broker, which kicks its generation's recovery root
// on a server already stopping. That prompt drive can end with the work outstanding. The client's
// next CONNECT, on another broker, REOPENS the lifecycle under a new generation; before the fix
// nothing there kicked the earlier generation's root, so its source consumers stood LIVE until the
// periodic pass reached them, and $MQTT_msgs retained everything on their filters meanwhile.
//
// The route is made deterministic: the periodic pass cannot run inside the test (the sweep interval
// is set before any account manager exists), and the ending broker's prompt drive is PARKED for
// this client, so whatever the shutdown timing, only the successor's acceptance can retire the
// earlier generation. Every precondition is read through the successor broker before its CONNECT.

// testSuccessorKickPark parks every prompt-drive visit of one client's roots until released.
func testSuccessorKickPark(t *testing.T, cid string) (release func()) {
	t.Helper()
	var mu sync.Mutex
	parked := true
	restore := setMQTTTestRecoveryKickHook(func(id, _ string) bool {
		mu.Lock()
		defer mu.Unlock()
		return id != cid || !parked
	})
	var once sync.Once
	release = func() {
		once.Do(func() {
			mu.Lock()
			parked = false
			mu.Unlock()
		})
	}
	t.Cleanup(func() {
		release()
		restore()
	})
	return release
}

// testSuccessorBroker starts a broker on store, the JetStream every broker of the test shares.
func testSuccessorBroker(t *testing.T, store string) (*Server, *Options) {
	t.Helper()
	o := testMQTTDefaultOptions()
	if store != _EMPTY_ {
		testSetStoreDir(o, store)
	}
	s := testMQTTRunServer(t, o)
	return s, o
}

// testSuccessorStop shuts a broker down completely, as a pod's rollout does.
func testSuccessorStop(s *Server) {
	<-s.BeginShutdown()
	testMQTTShutdownServer(s)
}

// testSuccessorClient is how the client connects and subscribes in one arm.
type testSuccessorClient struct {
	v5 bool
}

var testSuccessorFilters = []string{"succ/a", "succ/b", "succ/c/#"}

func (sc testSuccessorClient) connect(t *testing.T, o *Options, cid string, pi uint16) net.Conn {
	t.Helper()
	if sc.v5 {
		// Clean Start with no Session Expiry: the session ends with the connection.
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
		if _, rc, _ := testMQTTReadConnAckV5(t, r); rc != 0 {
			t.Fatalf("CONNACK reason %#x", rc)
		}
		var fs []mqttV5SubFilter
		for _, f := range testSuccessorFilters {
			fs = append(fs, mqttV5SubFilter{topic: f, opts: 1})
		}
		testMQTTSubV5(t, c, r, pi, fs)
		return c
	}
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	var fs []*mqttFilter
	for _, f := range testSuccessorFilters {
		fs = append(fs, &mqttFilter{filter: f, qos: 1})
	}
	testMQTTSub(t, pi, c, r, fs, []byte{1, 1, 1})
	testMQTTFlush(t, c, nil, r)
	return c
}

// testSuccessorGen is the generation the client's authority names and whether it serves it.
func testSuccessorGen(t *testing.T, asm *mqttAccountSessionManager, cid string) (string, mqttAuthorityState) {
	t.Helper()
	al := asm.jsa.loadOutboundAuthority(cid, asm.sessStreamEpoch)
	if al.status != mqttOutboundValid || al.rec == nil {
		t.Fatalf("the authority of %q reads %v", cid, al.status)
	}
	return al.rec.Gen, al.rec.State
}

// testSuccessorConsumers lists the client's $MQTT_msgs consumers, sorted.
func testSuccessorConsumers(t *testing.T, asm *mqttAccountSessionManager, cid string) []string {
	t.Helper()
	infos, err := asm.jsa.consumerList(mqttStreamName)
	if err != nil {
		t.Fatalf("listing %s: %v", mqttStreamName, err)
	}
	var out []string
	for _, ci := range infos {
		if n := mqttConsumerListEntryName(ci); strings.HasPrefix(n, getHash(cid)+"_") {
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return out
}

// testSuccessorRecordNames is the set of consumers the client's session record names.
func testSuccessorRecordNames(t *testing.T, asm *mqttAccountSessionManager, cid string) map[string]bool {
	t.Helper()
	ps, _ := testReconcileRecord(t, asm, cid)
	out := map[string]bool{}
	for _, cc := range ps.Cons {
		if cc != nil {
			out[cc.Durable] = true
		}
	}
	return out
}

// testSuccessorEnded is one generation a stopped broker ended: its name and its consumers.
type testSuccessorEnded struct {
	gen   string
	names []string
}

// requireStanding proves, through asm, that the ended generation still needs its retirement: its
// discarding closure and recovery root stand, and each of its consumers exists under a LIVE name.
func (e testSuccessorEnded) requireStanding(t *testing.T, s *Server, asm *mqttAccountSessionManager, cid string) {
	t.Helper()
	cl, _, st := asm.jsa.loadGenClosure(cid, asm.sessStreamEpoch, e.gen)
	if st != mqttOutboundValid || cl == nil {
		t.Fatalf("generation %q has no discarding closure (%v): the route under test is not reached", e.gen, st)
	}
	root, _, rerr := asm.jsa.loadRecoveryRoot(cl.RootShard, cl.RootOrd)
	if rerr != nil || root == nil || root.Gen != e.gen {
		t.Fatalf("generation %q's recovery root does not stand: %+v (%v)", e.gen, root, rerr)
	}
	for _, n := range e.names {
		own, _, oerr := asm.jsa.loadNameOwnershipPhysical(asm.sessStreamEpoch, mqttOwnedStreamMsgs, n)
		if oerr != nil || own == nil || own.State != mqttNameOwnLive || own.OwnerGen != e.gen {
			t.Fatalf("consumer %q of the ended generation must stand LIVE before the successor's CONNECT "+
				"(else something other than the acceptance retired it): %+v (%v)", n, own, oerr)
		}
		if !testDurableExists(t, s, n) {
			t.Fatalf("consumer %q of the ended generation is already gone before the successor's CONNECT", n)
		}
	}
}

// awaitRetired waits until each of the ended generation's consumers is deleted under a RETIRED name.
func (e testSuccessorEnded) awaitRetired(t *testing.T, s *Server, asm *mqttAccountSessionManager) {
	t.Helper()
	checkFor(t, 20*time.Second, 50*time.Millisecond, func() error {
		for _, n := range e.names {
			own, _, oerr := asm.jsa.loadNameOwnershipPhysical(asm.sessStreamEpoch, mqttOwnedStreamMsgs, n)
			if oerr != nil || own == nil || own.State != mqttNameOwnRetired {
				return fmt.Errorf("consumer %q of generation %q is not retired: %+v (%v)", n, e.gen, own, oerr)
			}
			if testDurableExists(t, s, n) {
				return fmt.Errorf("consumer %q of generation %q still exists", n, e.gen)
			}
		}
		return nil
	})
}

// testSuccessorEndOn connects and subscribes the client on a broker, then stops that broker with
// the client connected, and returns the generation the stop ended.
func testSuccessorEndOn(t *testing.T, sc testSuccessorClient, s *Server, o *Options, cid string) testSuccessorEnded {
	t.Helper()
	asm := testMQTTGetGlobalASM(t, s)
	c := sc.connect(t, o, cid, 1)
	gen, st := testSuccessorGen(t, asm, cid)
	if st != mqttAuthorityServing {
		t.Fatalf("the connected client's authority is not serving: %v", st)
	}
	// The generation's consumers are the ones its record names; an earlier ended generation's may
	// still be listed beside them.
	present := map[string]bool{}
	for _, n := range testSuccessorConsumers(t, asm, cid) {
		present[n] = true
	}
	var names []string
	for n := range testSuccessorRecordNames(t, asm, cid) {
		if !present[n] {
			t.Fatalf("the connected client's record names consumer %q, which does not exist", n)
		}
		names = append(names, n)
	}
	sort.Strings(names)
	if len(names) < len(testSuccessorFilters) {
		t.Fatalf("the client has %d consumers, want at least %d: %v", len(names), len(testSuccessorFilters), names)
	}
	testSuccessorStop(s)
	c.Close()
	return testSuccessorEnded{gen: gen, names: names}
}

// requireReopenPreconditions proves, through the successor, that its CONNECT can only REOPEN the
// lifecycle: the authority is CLOSED and the session record is positively absent.
func requireReopenPreconditions(t *testing.T, asm *mqttAccountSessionManager, cid string) {
	t.Helper()
	if _, st := testSuccessorGen(t, asm, cid); st != mqttAuthorityClosed {
		t.Fatalf("the ended session's authority must read CLOSED, got %v", st)
	}
	smsg, err := asm.jsa.loadSessionMsg(asm.domainTk, getHash(cid))
	if smsg != nil || err == nil || isErrorOtherThan(err, JSNoMessageFoundErr) {
		t.Fatalf("the ended session's record must be positively absent: %v (%v)", smsg != nil, err)
	}
}

// requireReopenedServes checks the successor's acceptance reopened the lifecycle under a generation
// other than every ended one, and that its record names its own consumers only.
func requireReopenedServes(t *testing.T, asm *mqttAccountSessionManager, cid string, ended ...testSuccessorEnded) {
	t.Helper()
	gen, st := testSuccessorGen(t, asm, cid)
	if st != mqttAuthorityServing {
		t.Fatalf("the reopened authority is not serving: %v", st)
	}
	named := testSuccessorRecordNames(t, asm, cid)
	if len(named) < len(testSuccessorFilters) {
		t.Fatalf("the reopened record names %d consumers, want at least %d", len(named), len(testSuccessorFilters))
	}
	for _, e := range ended {
		if gen == e.gen {
			t.Fatalf("the reopen serves the ended generation %q", gen)
		}
		for _, n := range e.names {
			if named[n] {
				t.Fatalf("the reopened record names the ended generation's consumer %q", n)
			}
		}
	}
}

// requireSuccessorIntact checks, after the ended generations retired, that the cleanup touched
// nothing the successor serves: every consumer its record names exists under a LIVE name of the
// generation it serves.
func requireSuccessorIntact(t *testing.T, s *Server, asm *mqttAccountSessionManager, cid string) {
	t.Helper()
	gen, st := testSuccessorGen(t, asm, cid)
	if st != mqttAuthorityServing {
		t.Fatalf("the successor's authority stopped serving: %v", st)
	}
	for n := range testSuccessorRecordNames(t, asm, cid) {
		own, _, oerr := asm.jsa.loadNameOwnershipPhysical(asm.sessStreamEpoch, mqttOwnedStreamMsgs, n)
		if oerr != nil || own == nil || own.State != mqttNameOwnLive || own.OwnerGen != gen {
			t.Fatalf("the successor's consumer %q lost its LIVE name of generation %q: %+v (%v)", n, gen, own, oerr)
		}
		if !testDurableExists(t, s, n) {
			t.Fatalf("the successor's consumer %q was deleted with the ended generation's", n)
		}
	}
}

func TestAReopenedSessionRetiresTheGenerationAStoppedBrokerEnded(t *testing.T) {
	// NOT parallel: the sweep interval and the prompt-drive park are package-global.
	defer setMQTTSessionExpirySweepInterval(time.Hour)()

	for _, tc := range []struct {
		name    string
		client  testSuccessorClient
		lostAck bool
	}{
		{name: "3.1.1 clean session"},
		{name: "v5 Clean Start without expiry", client: testSuccessorClient{v5: true}},
		{name: "acceptance adopted after a lost acknowledgement", lostAck: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cid := "succkick" + strings.ReplaceAll(strings.ReplaceAll(tc.name, " ", ""), ".", "")
			release := testSuccessorKickPark(t, cid)

			sA, oA := testSuccessorBroker(t, _EMPTY_)
			// B shares A's JetStream and is running before A stops, as the rollout's other pods are.
			sB, oB := testSuccessorBroker(t, testStoreDir(oA))
			defer testMQTTShutdownServer(sB)
			asmB := testMQTTGetGlobalASM(t, sB)

			ended := testSuccessorEndOn(t, tc.client, sA, oA, cid)
			requireReopenPreconditions(t, asmB, cid)
			ended.requireStanding(t, sB, asmB, cid)

			var tornMu sync.Mutex
			torn := false
			if tc.lostAck {
				recSubj := mqttSessSubject(asmB.domainTk, getHash(cid))
				restore := asmB.jsa.setAcceptStoreObserver(func(obs mqttAcceptStoreObs) error {
					if obs.RecSubj != recSubj || obs.Phase != mqttAcceptStoreAcked {
						return nil
					}
					tornMu.Lock()
					defer tornMu.Unlock()
					if torn {
						return nil
					}
					torn = true
					return errors.New("the reopen's acknowledgement is lost")
				})
				defer restore()
			}

			release()
			c := tc.client.connect(t, oB, cid, 2)
			defer c.Close()
			if tc.lostAck {
				tornMu.Lock()
				fired := torn
				tornMu.Unlock()
				if !fired {
					t.Fatal("the acknowledgement was never lost, so the adopted landing was not exercised")
				}
			}
			requireReopenedServes(t, asmB, cid, ended)
			ended.awaitRetired(t, sB, asmB)
			requireSuccessorIntact(t, sB, asmB, cid)
		})
	}

	// A reopen that COMMITS but whose CONNECT is refused, because its acknowledgement was lost and
	// the readback of the authority failed, still drives the earlier generation: a retry is not a
	// dependable driver (a reopen that landed in the lifecycle's last slot leaves a Clean Start
	// retry refused at the cap), so no further CONNECT is made here.
	t.Run("acceptance unresolved after a lost acknowledgement and readback", func(t *testing.T) {
		const cid = "succkickunresolved"
		release := testSuccessorKickPark(t, cid)
		var sc testSuccessorClient

		sA, oA := testSuccessorBroker(t, _EMPTY_)
		sB, oB := testSuccessorBroker(t, testStoreDir(oA))
		defer testMQTTShutdownServer(sB)
		asmB := testMQTTGetGlobalASM(t, sB)

		ended := testSuccessorEndOn(t, sc, sA, oA, cid)
		requireReopenPreconditions(t, asmB, cid)
		ended.requireStanding(t, sB, asmB, cid)

		authSubj := mqttOutboundAuthoritySubject(getHash(cid))
		recSubj := mqttSessSubject(asmB.domainTk, getHash(cid))
		var mu sync.Mutex
		torn, blind, blinded := false, false, 0
		restoreLoad := setMQTTTestLoadLastMsgHook(func(_, subject string) error {
			mu.Lock()
			defer mu.Unlock()
			if blind && subject == authSubj {
				blinded++
				return errors.New("the authority cannot be read back")
			}
			return nil
		})
		defer restoreLoad()
		restoreObs := asmB.jsa.setAcceptStoreObserver(func(obs mqttAcceptStoreObs) error {
			if obs.RecSubj != recSubj || obs.Phase != mqttAcceptStoreAcked {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			if torn {
				return nil
			}
			// The batch has committed; its answer is lost and every readback of the authority
			// fails until the CONNECT has been refused.
			torn, blind = true, true
			return errors.New("the reopen's acknowledgement is lost")
		})
		defer restoreObs()

		release()
		// Dialled and written raw: the connect helpers read the answer and fail on a closed socket,
		// which is one of the two refusals expected here.
		c, err := net.Dial("tcp", net.JoinHostPort(oB.MQTT.Host, fmt.Sprintf("%d", oB.MQTT.Port)))
		if err != nil {
			t.Fatalf("dial the successor: %v", err)
		}
		defer c.Close()
		if _, err := c.Write(mqttCreateConnectProto(&mqttConnInfo{clientID: cid, cleanSess: true})); err != nil {
			t.Fatalf("write CONNECT: %v", err)
		}
		// REFUSED, and seen to be: a complete CONNACK carrying a failure, or the peer closing the
		// connection with nothing sent. The authority stays unreadable until then, so no later
		// resolver can adopt the acceptance and retire the generation through the landed path. A
		// timeout or a partial packet is no refusal and fails the test.
		_ = c.SetReadDeadline(time.Now().Add(15 * time.Second))
		var ack [4]byte
		n, rerr := io.ReadFull(c, ack[:])
		switch {
		case n == len(ack):
			// A complete MQTT 3.1.1 CONNACK: type, remaining length 2, no session present, and a
			// defined failure return code (1 to 5).
			if ack[0] != mqttPacketConnectAck || ack[1] != 2 || ack[2] != 0 {
				t.Fatalf("expected a complete CONNACK, got % x", ack)
			}
			if ack[3] < 1 || ack[3] > 5 {
				t.Fatalf("the CONNACK carries return code %d, not a refusal: the route under test was not reached", ack[3])
			}
		case n == 0 && errors.Is(rerr, io.EOF):
			// Closed by the broker without a CONNACK: the refusal this broker gives a failed accept.
		default:
			t.Fatalf("no refusal was observed: read %d bytes (%v)", n, rerr)
		}
		mu.Lock()
		fired, rejected := torn, blinded
		blind = false
		mu.Unlock()
		if !fired {
			t.Fatal("the acknowledgement was never lost, so the unresolved acceptance was not exercised")
		}
		if rejected == 0 {
			t.Fatal("no readback of the authority was refused, so the acceptance may have been resolved")
		}
		ended.awaitRetired(t, sB, asmB)
	})

	// TWO generations ended by two stopped brokers before the client reopens: the reopen kicks both.
	t.Run("two ended generations", func(t *testing.T) {
		const cid = "succkicktwo"
		release := testSuccessorKickPark(t, cid)
		var sc testSuccessorClient

		sA, oA := testSuccessorBroker(t, _EMPTY_)
		store := testStoreDir(oA)
		sB, oB := testSuccessorBroker(t, store)
		sC, oC := testSuccessorBroker(t, store)
		defer testMQTTShutdownServer(sC)
		asmC := testMQTTGetGlobalASM(t, sC)

		first := testSuccessorEndOn(t, sc, sA, oA, cid)
		// Still parked: B's reopen kicks the first generation, but its drive cannot visit it.
		second := testSuccessorEndOn(t, sc, sB, oB, cid)

		requireReopenPreconditions(t, asmC, cid)
		first.requireStanding(t, sC, asmC, cid)
		second.requireStanding(t, sC, asmC, cid)

		release()
		c := sc.connect(t, oC, cid, 2)
		defer c.Close()
		requireReopenedServes(t, asmC, cid, first, second)
		second.awaitRetired(t, sC, asmC)
		first.awaitRetired(t, sC, asmC)
		requireSuccessorIntact(t, sC, asmC, cid)
	})
}

// testSuccessorKickedGens is the set of this client's generations in the account's kick set,
// read once the parked worker has exited.
func testSuccessorKickedGens(t *testing.T, asm *mqttAccountSessionManager, cid string) map[string]bool {
	t.Helper()
	rk := &asm.recoveryKick
	var out map[string]bool
	checkFor(t, 10*time.Second, 10*time.Millisecond, func() error {
		rk.mu.Lock()
		defer rk.mu.Unlock()
		if rk.running {
			return errors.New("the kick worker has not parked yet")
		}
		out = map[string]bool{}
		for k := range rk.keys {
			if k.id == cid {
				out[k.gen] = true
			}
		}
		return nil
	})
	return out
}

// A Clean Start whose acceptance does not land — refused here before its batch is sent — kicks the
// generations that were already outstanding, and NOT the generation it would have discarded, which
// still serves (issue #209, consult 1). Driven through the production CONNECT path.
func TestAnUnlandedCleanStartLeavesItsServingPredecessorUnkicked(t *testing.T) {
	// NOT parallel: the sweep interval, the prompt-drive park and the store observer are global.
	defer setMQTTSessionExpirySweepInterval(time.Hour)()
	const cid = "succkickunlandedcs"
	testSuccessorKickPark(t, cid) // held for the whole test: kicks stay in the set, unvisited

	s, o := testSuccessorBroker(t, _EMPTY_)
	defer testMQTTShutdownServer(s)
	asm := testMQTTGetGlobalASM(t, s)

	// Generation 0 ends with a clean session's disconnect: outstanding, its closure committed.
	c := testSuccessorClient{}.connect(t, o, cid, 1)
	ended, _ := testSuccessorGen(t, asm, cid)
	c.Close()
	checkFor(t, 10*time.Second, 20*time.Millisecond, func() error {
		if _, st := testSuccessorGen(t, asm, cid); st != mqttAuthorityClosed {
			return fmt.Errorf("the clean session's authority is not closed yet: %v", st)
		}
		return nil
	})
	if cl, _, st := asm.jsa.loadGenClosure(cid, asm.sessStreamEpoch, ended); st != mqttOutboundValid || cl == nil {
		t.Fatalf("the ended generation %q has no closure: %v", ended, st)
	}

	// Generation 1 serves a persistent session that outlives its connection.
	c1, r1 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: true,
		props: mqttV5ConnPropsSessionExpiry(3600)}, o.MQTT.Host, o.MQTT.Port)
	if _, rc, _ := testMQTTReadConnAckV5(t, r1); rc != 0 {
		t.Fatalf("CONNACK reason %#x", rc)
	}
	c1.Close()
	serving, st := testSuccessorGen(t, asm, cid)
	if st != mqttAuthorityServing || serving == ended {
		t.Fatalf("want a serving generation other than %q, got %q (%v)", ended, serving, st)
	}

	// Empty the kick set, so only what the refused CONNECT kicks is read.
	testSuccessorKickedGens(t, asm, cid)
	rk := &asm.recoveryKick
	rk.mu.Lock()
	for k := range rk.keys {
		if k.id == cid {
			delete(rk.keys, k)
		}
	}
	var keep []mqttRecoveryKickKey
	for _, k := range rk.queue {
		if k.id != cid {
			keep = append(keep, k)
		}
	}
	rk.queue = keep
	rk.mu.Unlock()

	// The Clean Start's acceptance is refused before its batch is sent: it does not land.
	recSubj := mqttSessSubject(asm.domainTk, getHash(cid))
	var mu sync.Mutex
	refused := 0
	defer asm.jsa.setAcceptStoreObserver(func(obs mqttAcceptStoreObs) error {
		if obs.RecSubj != recSubj || obs.Phase != mqttAcceptStoreIssuing {
			return nil
		}
		mu.Lock()
		refused++
		mu.Unlock()
		return errors.New("the clean start's acceptance is refused before it is sent")
	})()
	c2, err := net.Dial("tcp", net.JoinHostPort(o.MQTT.Host, fmt.Sprintf("%d", o.MQTT.Port)))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c2.Close()
	if _, err := c2.Write(mqttV5CreateConnect(&mqttV5ConnInfo{clientID: cid, cleanStart: true,
		props: mqttV5ConnPropsSessionExpiry(3600)})); err != nil {
		t.Fatalf("write CONNECT: %v", err)
	}
	_ = c2.SetReadDeadline(time.Now().Add(15 * time.Second))
	var b [1]byte
	_, _ = c2.Read(b[:]) // the refusal: a failure CONNACK or a close; the authority below decides
	mu.Lock()
	n := refused
	mu.Unlock()
	if n == 0 {
		t.Fatal("the Clean Start's acceptance was never refused, so the unlanded path was not reached")
	}
	if gen, st := testSuccessorGen(t, asm, cid); gen != serving || st != mqttAuthorityServing {
		t.Fatalf("the refused Clean Start must leave generation %q serving, got %q (%v)", serving, gen, st)
	}

	kicked := testSuccessorKickedGens(t, asm, cid)
	if kicked[serving] {
		t.Fatalf("the unlanded Clean Start kicked the generation that still serves, %q: %v", serving, kicked)
	}
	if !kicked[ended] || len(kicked) != 1 {
		t.Fatalf("the unlanded Clean Start must kick exactly the generation already outstanding, %q: %v", ended, kicked)
	}
}
