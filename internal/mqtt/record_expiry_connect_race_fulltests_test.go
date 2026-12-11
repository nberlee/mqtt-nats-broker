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
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A record-driven expiry samples the client-ID gate and does not hold it through its teardown,
// so a CONNECT on the same broker can start after the expiry decided the record is due and
// before its teardown claim. That interleaving is arbitrated by the claim, exactly as a CONNECT
// on a peer broker is: the CONNECT finds the record overdue, discards it with a claim of its
// own and starts a fresh session (Session Present false), and the expiry's claim, composed
// against the sequence it read, is superseded before it deletes anything, so the fresh session
// survives it.
//
// The expiry is parked at its claim's first send, after its settlement consumed its token, so
// the test exercises the stale claim rather than a cancellation of the timer.
//
// Mutation: a claim whose attempt was rejected treating the moved record as proof that its own
// batch landed (the expiry then goes on to tear down the CONNECT's fresh session).
func TestRecordExpiryRacingALocalConnectLosesItsClaim(t *testing.T) {
	t.Cleanup(setMQTTSessionExpirySweepInterval(time.Hour))
	awaitSweep := testStartupExpirySweeps(t)
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	t.Cleanup(func() { testMQTTShutdownServer(s) })

	// A helper client brings the account's session manager up.
	const helper, cid = "rxracehelper", "rxraceconnect"
	hc, hr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: helper, cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	defer hc.Close()
	testMQTTReadConnAckV5(t, hr)
	asm := testMQTTGetClient(t, s, helper).mqtt.asm
	awaitSweep(t, asm)
	h := getHash(cid)
	// The explicit timer below is the only source of this client's expiry: the startup sweep has
	// completed, the periodic one is an hour away, and the record watch's delivery for this
	// client is dropped, so nothing else installs a timer for the planted record and the claim
	// parked is the one whose timer's exit the test awaits.
	asm.mu.Lock()
	asm.testSessPersistDrop = func(x string) bool { return x == h }
	asm.testSessRecordBackstopOff = true
	asm.mu.Unlock()
	t.Cleanup(func() {
		asm.mu.Lock()
		asm.testSessPersistDrop = nil
		asm.testSessRecordBackstopOff = false
		asm.mu.Unlock()
	})

	// A valid, unmarked, overdue record for a client not resident here, with a serving authority.
	al := asm.jsa.loadOutboundAuthority(cid, asm.sessStreamEpoch)
	if al.status == mqttOutboundAbsent {
		testAcceptAndBindAs(t, &asm.jsa, asm.domainTk, cid, asm.sessStreamEpoch, mqttNewInflightNonce(),
			_EMPTY_, mqttNewInflightNonce(), false, mqttClosingTargets{}, false)
		al = asm.jsa.loadOutboundAuthority(cid, asm.sessStreamEpoch)
	}
	if al.rec == nil {
		t.Fatalf("fixture: %q has no serving authority: %v", cid, al.status)
	}
	b, err := json.Marshal(&mqttPersistedSession{Origin: "remote", ID: cid, Gen: al.rec.Gen,
		WID: mqttNewRecordWID(), ExpiryInterval: 1, DisconnectedAt: time.Now().Unix() - 100})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := asm.jsa.storeSessionMsg(asm.domainTk, h, 0, b); err != nil {
		t.Fatalf("plant the overdue record: %v", err)
	}

	// The expiry parks at its claim's first send; every later claim (the CONNECT's own) passes.
	parked, release := make(chan struct{}), make(chan struct{})
	var first, rel sync.Once
	claimPoint := func(id, point string) {
		if id != cid || point != "before-send" {
			return
		}
		mine := false
		first.Do(func() { mine = true })
		if mine {
			close(parked)
			<-release
		}
	}
	mqttTestTeardownClaimPointV.Store(&claimPoint)
	releaseExpiry := func() { rel.Do(func() { close(release) }) }
	t.Cleanup(func() {
		releaseExpiry()
		mqttTestTeardownClaimPointV.Store(nil)
	})
	exits := testWatchExpiryExits(t)

	planted := al.rec.Gen
	asm.mu.Lock()
	if _, ok := asm.pendingExpiries[h]; ok {
		asm.mu.Unlock()
		t.Fatal("fixture: a timer for the planted record was installed by something other than the test")
	}
	asm.scheduleSessionExpiryLocked(s, h, 0)
	fired := asm.pendingExpiries[h].token
	asm.mu.Unlock()
	select {
	case <-parked:
	case <-time.After(10 * time.Second):
		t.Fatal("the expiry never reached its teardown claim")
	}

	// A CONNECT on this broker, after the expiry's decision and before its claim.
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{
		clientID:   cid,
		cleanStart: false,
		props:      mqttV5ConnPropsSessionExpiry(300),
	}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	sessp, reason, _ := testMQTTReadConnAckV5(t, r)
	if reason != 0 {
		t.Fatalf("the CONNECT racing the expiry was refused: reason 0x%x", reason)
	}
	if sessp {
		t.Fatal("the CONNECT resumed an overdue session")
	}
	fresh, freshSeq := testLoadRecordFor(t, asm, h)
	if fresh == nil || fresh.Teardown != nil {
		t.Fatalf("fixture: the CONNECT left no fresh unmarked record: %+v", fresh)
	}
	if fresh.Gen == planted {
		t.Fatalf("fixture: the CONNECT kept the overdue generation %q instead of starting fresh", planted)
	}

	var expiryClaimed atomic.Bool
	claimed := func(sess *mqttSession, _ string, _ uint64) {
		if sess.id == cid {
			expiryClaimed.Store(true)
		}
	}
	mqttTestTeardownClaimedHookV.Store(&claimed)
	defer mqttTestTeardownClaimedHookV.Store(nil)
	releaseExpiry()
	exits.mustExit(t, h, fired)
	if n := exits.count(h); n != 1 {
		t.Fatalf("fixture: %d expiry fires for the client, want only the test's own", n)
	}

	if expiryClaimed.Load() {
		t.Fatal("the expiry's stale claim was confirmed over the CONNECT's fresh session")
	}
	after, afterSeq := testLoadRecordFor(t, asm, h)
	if after == nil {
		t.Fatal("the expiry deleted the CONNECT's fresh session record")
	}
	if afterSeq != freshSeq || after.Gen != fresh.Gen || after.WID != fresh.WID || after.Teardown != nil {
		t.Fatalf("the expiry changed the fresh record: seq %d -> %d, gen %q -> %q, wid %q -> %q, teardown %v",
			freshSeq, afterSeq, fresh.Gen, after.Gen, fresh.WID, after.WID, after.Teardown)
	}
	if serving := testServingAt(t, asm, cid, asm.sessStreamEpoch); serving.Gen != fresh.Gen {
		t.Fatalf("the authority serves %q, not the fresh generation %q", serving.Gen, fresh.Gen)
	}
}

// testLoadRecordFor decodes the session record on hash's subject, or nil when there is none.
func testLoadRecordFor(t *testing.T, asm *mqttAccountSessionManager, hash string) (*mqttPersistedSession, uint64) {
	t.Helper()
	smsg, err := asm.jsa.loadSessionMsg(asm.domainTk, hash)
	if err != nil {
		if isErrorOtherThan(err, JSNoMessageFoundErr) {
			t.Fatalf("load the session record: %v", err)
		}
		return nil, 0
	}
	ps := &mqttPersistedSession{}
	if err := json.Unmarshal(smsg.Data, ps); err != nil {
		t.Fatalf("decode the session record: %v", err)
	}
	return ps, smsg.Sequence
}
