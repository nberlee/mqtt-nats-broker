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
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestMQTTv5StaleExpiryFireDoesNotExpireANeverExpireResume: a session-expiry timer that fires
// while a resuming CONNECT is in flight must not expire the session once that CONNECT has
// resumed it. The CONNECT passed its overdue check before the deadline and cancels the
// pending expiry under its own client-ID gate; that cancel has to reach a callback that has
// already fired, or the callback goes on to decide against terms it was never armed for. With a
// never-expire resume and a later disconnect the gate is free and the client unbound, and the
// stale callback would destroy the session, its subscriptions and queued QoS state on the
// ordinary resume path.
func TestMQTTv5StaleExpiryFireDoesNotExpireANeverExpireResume(t *testing.T) {
	// The startup sweep reads records too and can arm a timer of its own for this client: wait it
	// out, so the only callback for this hash is the session's real timer.
	awaitSweep := testStartupExpirySweeps(t)
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)
	cp, rp := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "sfneprobe", cleanStart: true},
		o.MQTT.Host, o.MQTT.Port)
	defer cp.Close()
	testMQTTReadConnAckV5(t, rp)
	asm := testMQTTGetClient(t, s, "sfneprobe").mqtt.asm
	awaitSweep(t, asm)

	const cid = "sfne"
	hash := getHash(cid)
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: true,
		props: mqttV5ConnPropsSessionExpiry(2)}, o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, r)
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "sfne/t", opts: 1}})
	c.Close()
	es := testClosedSessionArmed(t, s, "sfneprobe", cid)
	testMQTTAwaitSessionGateFree(t, asm, cid)
	asm.mu.Lock()
	armed := asm.pendingExpiries[hash]
	asm.mu.Unlock()
	entryToken := func() (uint64, bool) {
		asm.mu.Lock()
		defer asm.mu.Unlock()
		e, ok := asm.pendingExpiries[hash]
		return e.token, ok
	}
	// Whether the released callback reaches the expiry's record decision for this session at
	// all: the cancel, not the deadline re-read behind it, is what must stop it.
	var decided atomic.Bool
	decisionHook := func(sess *mqttSession, _, _ uint64, _ bool) {
		if sess == es {
			decided.Store(true)
		}
	}
	mqttTestExpireDecisionHookV.Store(&decisionHook)
	defer mqttTestExpireDecisionHookV.Store(nil)

	// The resuming CONNECT parks with the gate held, past its overdue check and before its
	// cancel; the REAL timer then fires at the deadline and parks once it has resolved the
	// session. Both parks are one-shot, so the verification reconnect below runs free, and
	// both are released on any exit, BEFORE the server's deferred shutdown, so a failure never
	// leaves a read loop parked across the shutdown's drain.
	connParked, connRelease := make(chan struct{}), make(chan struct{})
	fireParked, fireRelease, fireReturned := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var connOnce, fireOnce, exitOnce, releaseConn, releaseFire sync.Once
	defer func() {
		releaseConn.Do(func() { close(connRelease) })
		releaseFire.Do(func() { close(fireRelease) })
	}()
	connHook := func(id string) {
		if id != cid {
			return
		}
		parked := false
		connOnce.Do(func() { parked = true })
		if !parked {
			return
		}
		close(connParked)
		<-connRelease
	}
	mqttTestBeforeExpiryCancelHookV.Store(&connHook)
	defer mqttTestBeforeExpiryCancelHookV.Store(nil)
	fireHook := func(h string) {
		if h != hash {
			return
		}
		parked := false
		fireOnce.Do(func() { parked = true })
		if !parked {
			return
		}
		close(fireParked)
		<-fireRelease
	}
	mqttTestExpiryFireResolvedHookV.Store(&fireHook)
	defer mqttTestExpiryFireResolvedHookV.Store(nil)
	exitHook := func(h string, _ uint64) {
		if h == hash {
			exitOnce.Do(func() { close(fireReturned) })
		}
	}
	mqttTestExpiryFireExitHookV.Store(&exitHook)
	defer mqttTestExpiryFireExitHookV.Store(nil)

	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid,
		props: mqttV5ConnPropsSessionExpiry(mqttSessionNeverExpire)}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	select {
	case <-connParked:
	case <-time.After(testMQTTTimeout):
		t.Fatal("fixture: the resuming CONNECT never reached its expiry cancel")
	}
	select {
	case <-fireParked:
	case <-time.After(testMQTTTimeout):
		t.Fatal("fixture: the session's expiry timer never fired while the CONNECT was in flight")
	}
	if tok, ok := entryToken(); !ok || tok != armed.token {
		t.Fatalf("a fired expiry that has not claimed the gate must keep its entry installed, so "+
			"the resume's cancel can reach it: present=%v token=%d, want %d", ok, tok, armed.token)
	}
	releaseConn.Do(func() { close(connRelease) })
	if sp, _, _ := testMQTTReadConnAckV5(t, r2); !sp {
		t.Fatal("fixture: the resume did not find the session")
	}
	if tok, ok := entryToken(); ok {
		t.Fatalf("the resume must cancel the fired expiry's entry, found token %d still installed", tok)
	}
	if _, err := c2.Write([]byte{mqttPacketDisconnect, 0}); err != nil {
		t.Fatal(err)
	}
	c2.Close()
	testMQTTExpectSessionClientGone(t, s, cid)
	testMQTTAwaitSessionGateFree(t, asm, cid)

	// The parked callback decides now, and the assertions wait for it to RETURN.
	releaseFire.Do(func() { close(fireRelease) })
	select {
	case <-fireReturned:
	case <-time.After(testMQTTTimeout):
		t.Fatal("the released expiry fire did not return")
	}

	if decided.Load() {
		t.Fatal("the cancelled expiry still claimed the gate and reached its record decision: " +
			"only the deadline re-read stood between it and the resumed session")
	}
	asm.mu.Lock()
	resident := asm.sessByHash[hash] == es
	asm.mu.Unlock()
	if !resident {
		t.Fatal("a fire whose expiry the resume cancelled expired the resumed session: the " +
			"client asked for a session that never expires, and its subscriptions and queued " +
			"QoS state are gone")
	}
	c3, r3 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid,
		props: mqttV5ConnPropsSessionExpiry(mqttSessionNeverExpire)}, o.MQTT.Host, o.MQTT.Port)
	defer c3.Close()
	if sp, _, _ := testMQTTReadConnAckV5(t, r3); !sp {
		t.Fatal("the never-expire session was discarded by an expiry its resume had cancelled")
	}
}
