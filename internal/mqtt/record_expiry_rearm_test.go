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
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A session-expiry deadline is only ever installed by a writer that may decide it: one acting
// under the client-ID gate from resident terms, or one still holding its own install token
// (issue #231). A record read that paused across a newer writer installs nothing, and a later
// sweep can pull a stale pending deadline forward to an immediate re-read. These tests pin each
// writer. They are serial: the expiry seams and knobs are process-global.

// testRecordExpiryTimeout bounds every wait these tests make for something that should happen.
const testRecordExpiryTimeout = 10 * time.Second

// testRecordExpiryEnv is one broker's account session manager with its periodic sweep, its
// record watch and its ownership backstop all quiet, so every timer write a test observes is
// one the test caused. The anchor session is NOT resident.
type testRecordExpiryEnv struct {
	*testInflightEnv
}

func testNewRecordExpiryEnv(t *testing.T) *testRecordExpiryEnv {
	t.Helper()
	t.Cleanup(setMQTTSessionExpirySweepInterval(time.Hour))
	awaitSweep := testStartupExpirySweeps(t)
	e := testNewInflightEnv(t, "rxanchor")
	awaitSweep(t, e.asm)
	e.asm.mu.Lock()
	e.asm.testSessPersistDrop = func(string) bool { return true }
	e.asm.testSessRecordBackstopOff = true
	e.asm.mu.Unlock()
	t.Cleanup(func() {
		e.asm.mu.Lock()
		e.asm.testSessPersistDrop = nil
		e.asm.testSessRecordBackstopOff = false
		for h, p := range e.asm.pendingExpiries {
			p.timer.Stop()
			delete(e.asm.pendingExpiries, h)
		}
		e.asm.mu.Unlock()
	})
	return &testRecordExpiryEnv{e}
}

// plant writes a session record for cid with the given expiry terms, as a peer's save would,
// and returns its stream sequence. The record is one an expiry may act on: its generation is
// the one its client's serving authority allocated (an acceptance stands one up when none
// does), and it carries a write identity, so a due record is really torn down.
func (e *testRecordExpiryEnv) plant(t *testing.T, cid string, disconnectedAt int64, interval uint32) uint64 {
	t.Helper()
	al := e.asm.jsa.loadOutboundAuthority(cid, e.asm.sessStreamEpoch)
	if al.status == mqttOutboundAbsent {
		testAcceptAndBindAs(t, &e.asm.jsa, e.asm.domainTk, cid, e.asm.sessStreamEpoch, mqttNewInflightNonce(),
			_EMPTY_, mqttNewInflightNonce(), false, mqttClosingTargets{}, false)
		al = e.asm.jsa.loadOutboundAuthority(cid, e.asm.sessStreamEpoch)
	}
	if al.rec == nil {
		t.Fatalf("fixture: %q has no serving authority: %v", cid, al.status)
	}
	b, err := json.Marshal(&mqttPersistedSession{Origin: "remote", ID: cid, Gen: al.rec.Gen,
		WID: mqttNewRecordWID(), ExpiryInterval: interval, DisconnectedAt: disconnectedAt})
	if err != nil {
		t.Fatal(err)
	}
	return e.plantRaw(t, cid, b)
}

// recordPresent reports whether cid's session record is still stored.
func (e *testRecordExpiryEnv) recordPresent(t *testing.T, cid string) bool {
	t.Helper()
	_, err := e.asm.jsa.loadSessionMsg(e.asm.domainTk, getHash(cid))
	if err != nil && isErrorOtherThan(err, JSNoMessageFoundErr) {
		t.Fatalf("load the session record of %q: %v", cid, err)
	}
	return err == nil
}

// mustExpire waits for cid's session record to be deleted, by an expiry.
func (e *testRecordExpiryEnv) mustExpire(t *testing.T, cid string, within time.Duration, what string) {
	t.Helper()
	for deadline := time.Now().Add(within); e.recordPresent(t, cid); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%s: the session record of %q was never expired", what, cid)
		}
	}
}

func (e *testRecordExpiryEnv) plantRaw(t *testing.T, cid string, b []byte) uint64 {
	t.Helper()
	resp, err := e.asm.jsa.storeSessionMsg(e.asm.domainTk, getHash(cid), 0, b)
	if err != nil {
		t.Fatalf("plant the session record of %q: %v", cid, err)
	}
	return resp.Sequence
}

// arm installs an entry for hash under a fresh token, as a close does, and returns it.
func (e *testRecordExpiryEnv) arm(hash string, delay time.Duration) (*time.Timer, uint64) {
	e.asm.mu.Lock()
	defer e.asm.mu.Unlock()
	e.asm.scheduleSessionExpiryLocked(e.s, hash, delay)
	p := e.asm.pendingExpiries[hash]
	return p.timer, p.token
}

func (e *testRecordExpiryEnv) holdGate(cid string) {
	e.asm.mu.Lock()
	e.asm.sessLocked[cid] = struct{}{}
	e.asm.mu.Unlock()
}

func (e *testRecordExpiryEnv) releaseGate(cid string) {
	e.asm.mu.Lock()
	e.asm.releaseSessGateLocked(cid)
	e.asm.mu.Unlock()
}

// testExpiryExits records every expiry fire's return, by hash and token, and when each token's
// callback first started.
type testExpiryExits struct {
	mu      sync.Mutex
	seen    []testExpiryExit
	entered map[testExpiryExit][]time.Time
	// park, when set, runs at a callback's start, before it takes any lock.
	park atomic.Pointer[func(idHash string)]
}

type testExpiryExit struct {
	hash  string
	fired uint64
}

func testWatchExpiryExits(t *testing.T) *testExpiryExits {
	t.Helper()
	l := &testExpiryExits{entered: map[testExpiryExit][]time.Time{}}
	h := func(idHash string, fired uint64) {
		l.mu.Lock()
		l.seen = append(l.seen, testExpiryExit{idHash, fired})
		l.mu.Unlock()
	}
	in := func(idHash string, fired uint64) {
		now := time.Now()
		l.mu.Lock()
		k := testExpiryExit{idHash, fired}
		l.entered[k] = append(l.entered[k], now)
		l.mu.Unlock()
		if p := l.park.Load(); p != nil {
			(*p)(idHash)
		}
	}
	mqttTestExpiryFireExitHookV.Store(&h)
	mqttTestExpiryFireEntryHookV.Store(&in)
	t.Cleanup(func() {
		mqttTestExpiryFireExitHookV.Store(nil)
		mqttTestExpiryFireEntryHookV.Store(nil)
	})
	return l
}

// firstEntry reports when the callback of token tok for hash first started.
func (l *testExpiryExits) firstEntry(hash string, tok uint64) (time.Time, bool) {
	return l.nthEntry(hash, tok, 0)
}

// nthEntry reports when the n-th (from zero) callback of token tok for hash started.
func (l *testExpiryExits) nthEntry(hash string, tok uint64, n int) (time.Time, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	at := l.entered[testExpiryExit{hash, tok}]
	if n >= len(at) {
		return time.Time{}, false
	}
	return at[n], true
}

// waitFor waits for a return of a fire for hash whose token satisfies match, and reports the
// token, or zero when none arrives within d.
func (l *testExpiryExits) waitFor(hash string, match func(uint64) bool, d time.Duration) uint64 {
	for deadline := time.Now().Add(d); ; time.Sleep(5 * time.Millisecond) {
		l.mu.Lock()
		for _, x := range l.seen {
			if x.hash == hash && match(x.fired) {
				l.mu.Unlock()
				return x.fired
			}
		}
		l.mu.Unlock()
		if time.Now().After(deadline) {
			return 0
		}
	}
}

// count reports how many fires for hash have returned so far.
func (l *testExpiryExits) count(hash string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, x := range l.seen {
		if x.hash == hash {
			n++
		}
	}
	return n
}

// countToken reports how many fires of token tok for hash have returned so far.
func (l *testExpiryExits) countToken(hash string, tok uint64) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, x := range l.seen {
		if x.hash == hash && x.fired == tok {
			n++
		}
	}
	return n
}

// awaitTokenReturns waits until n callbacks of token tok for hash have returned.
func (l *testExpiryExits) awaitTokenReturns(t *testing.T, hash string, tok uint64, n int) {
	t.Helper()
	for limit := time.Now().Add(testRecordExpiryTimeout); l.countToken(hash, tok) < n; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(limit) {
			t.Fatalf("token %d returned %d time(s), want %d", tok, l.countToken(hash, tok), n)
		}
	}
}

func (l *testExpiryExits) mustExit(t *testing.T, hash string, tok uint64) {
	t.Helper()
	if l.waitFor(hash, func(f uint64) bool { return f == tok }, testRecordExpiryTimeout) == 0 {
		t.Fatalf("the fire of token %d never returned", tok)
	}
}

// parkFirstStart parks the first callback for hash at its start, before it reads residency;
// see testParkOnce.
func (l *testExpiryExits) parkFirstStart(t *testing.T, hash string) (parked <-chan struct{}, release func()) {
	t.Helper()
	var seam atomic.Pointer[func(string)]
	parked, release = testParkOnce(t, &seam, hash)
	l.park.Store(seam.Load())
	t.Cleanup(func() { l.park.Store(nil) })
	return parked, release
}

// testParkOnce parks the first call of a one-hash seam until release; the release also runs at
// cleanup, before the env's servers stop.
func testParkOnce(t *testing.T, seam *atomic.Pointer[func(string)], hash string) (parked <-chan struct{}, release func()) {
	t.Helper()
	p, r := make(chan struct{}), make(chan struct{})
	var first, rel sync.Once
	h := func(x string) {
		if x != hash {
			return
		}
		mine := false
		first.Do(func() { mine = true })
		if !mine {
			return
		}
		close(p)
		<-r
	}
	seam.Store(&h)
	release = func() { rel.Do(func() { close(r) }) }
	t.Cleanup(func() {
		release()
		seam.Store(nil)
	})
	return p, release
}

// testParkSweepReadOnce parks the expiry sweep's first read of hash's record; see testParkOnce.
func testParkSweepReadOnce(t *testing.T, hash string) (parked <-chan struct{}, release func()) {
	t.Helper()
	return testParkOnce(t, &mqttTestSweepRecordReadHookV, hash)
}

// testParkRecordReadOnce parks the record route's first read of hash; see testParkOnce.
func testParkRecordReadOnce(t *testing.T, hash string) (parked <-chan struct{}, release func()) {
	t.Helper()
	return testParkOnce(t, &mqttTestExpiryRecordReadHookV, hash)
}

func testAwaitRecordExpiry(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(testRecordExpiryTimeout):
		t.Fatalf("fixture: %s never happened", what)
	}
}

func testSetExpiryFireRetry(t *testing.T, d time.Duration) {
	t.Helper()
	prev := mqttExpiryFireRetry.Get()
	mqttExpiryFireRetry.Set(d)
	t.Cleanup(func() { mqttExpiryFireRetry.Set(prev) })
}

// A record read that paused while a newer deadline was installed leaves that deadline alone: the
// read's own entry stays installed while it reads (so the install replaced it), and the decision
// is conditional on that entry still being the fire's.
//
// Mutations: the record route re-arms by replacing whatever is installed (the newer timer is
// displaced); the fire consumes its entry before reading (no entry to find while parked).
func TestRecordExpiryReadLeavesANewerDeadlineInstalled(t *testing.T) {
	e := testNewRecordExpiryEnv(t)
	const cid = "rxnewer"
	h := getHash(cid)
	e.plant(t, cid, time.Now().Unix()-10, 3600)
	exits := testWatchExpiryExits(t)
	parked, release := testParkOnce(t, &mqttTestExpiryRecordReadHookV, h)

	_, fired := e.arm(h, 0)
	testAwaitRecordExpiry(t, parked, "the record read")
	if _, tok, ok := testExpiryEntry(e.asm, h); !ok || tok != fired {
		t.Fatalf("a fire reading the record must keep its entry installed: present=%v token=%d, want %d",
			ok, tok, fired)
	}
	newerTimer, newer := e.arm(h, time.Hour)
	release()
	exits.mustExit(t, h, fired)

	tm, tok, ok := testExpiryEntry(e.asm, h)
	if !ok || tok != newer || tm != newerTimer {
		t.Fatalf("the paused read displaced the newer deadline: present=%v token=%d, want %d (same timer: %v)",
			ok, tok, newer, tm == newerTimer)
	}
}

// A record read whose entry was cancelled while it read installs nothing, even into the empty
// slot: an empty slot says nothing about how old the read is. The sweep then recovers the
// record from a fresh read.
//
// Mutation: arm-if-absent instead of the token (the stale read fills the empty slot).
func TestRecordExpiryReadInstallsNothingAfterItsEntryWasCancelled(t *testing.T) {
	e := testNewRecordExpiryEnv(t)
	const cid = "rxcancelled"
	h := getHash(cid)
	e.plant(t, cid, time.Now().Unix()-10, 3600)
	exits := testWatchExpiryExits(t)
	parked, release := testParkOnce(t, &mqttTestExpiryRecordReadHookV, h)

	_, fired := e.arm(h, 0)
	testAwaitRecordExpiry(t, parked, "the record read")
	e.asm.cancelSessionExpiry(h)
	release()
	exits.mustExit(t, h, fired)
	if _, tok, ok := testExpiryEntry(e.asm, h); ok {
		t.Fatalf("a read whose entry was cancelled installed token %d from its stale read", tok)
	}

	// The record is overdue now; a sweep arms it from a fresh read.
	e.plant(t, cid, time.Now().Unix()-100, 1)
	e.asm.sweepSessionExpiries(e.s)
	e.mustExpire(t, cid, testRecordExpiryTimeout, "a sweep after the stale read")
}

// Every record-route outcome that leaves nothing to arm settles the fire's entry: a fired
// entry left installed is an occupied slot every sweep would skip.
//
// Mutation: any one of these exits leaving the entry installed.
func TestRecordExpiryEveryNothingToDoExitSettlesItsEntry(t *testing.T) {
	e := testNewRecordExpiryEnv(t)
	exits := testWatchExpiryExits(t)
	now := time.Now().Unix()
	for _, tc := range []struct {
		name  string
		plant func(cid string)
		park  bool
	}{
		{"connected", func(cid string) { e.plant(t, cid, 0, 60) }, false},
		{"zero interval", func(cid string) { e.plant(t, cid, now-10, 0) }, false},
		{"never expires", func(cid string) { e.plant(t, cid, now-10, mqttSessionNeverExpire) }, false},
		{"not found", func(string) {}, false},
		{"undecodable", func(cid string) { e.plantRaw(t, cid, []byte("{not json")) }, false},
		{"parked by the fire seam", func(cid string) { e.plant(t, cid, now-10, 3600) }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cid := "rxexit" + strings.ReplaceAll(tc.name, " ", "")
			h := getHash(cid)
			tc.plant(cid)
			if tc.park {
				park := func(x string) bool { return x != h }
				mqttTestExpiryFireHookV.Store(&park)
				defer mqttTestExpiryFireHookV.Store(nil)
			}
			_, fired := e.arm(h, 0)
			exits.mustExit(t, h, fired)
			if _, tok, ok := testExpiryEntry(e.asm, h); ok {
				t.Fatalf("the fire left an entry installed (token %d)", tok)
			}
		})
	}
}

// A failed record load keeps the fire's deadline under the same token, backing off: the entry
// may have displaced a correct timer, so consuming it on a store hiccup would drop that deadline
// to the sweep. The backoff doubles to a ceiling, survives a sweep pull-forward, ends with a
// cancel, and settles once a read succeeds.
//
// Mutations: consuming on a failed load; storing the doubled backoff but arming the fixed retry;
// a sweep pull-forward that restarts the backoff.
func TestRecordExpiryFailedLoadBacksOffUnderItsOwnToken(t *testing.T) {
	e := testNewRecordExpiryEnv(t)
	const step = 100 * time.Millisecond
	testSetExpiryFireRetry(t, step)
	const cid = "rxunread"
	h := getHash(cid)
	e.plant(t, cid, time.Now().Unix()-100, 1) // overdue, for the sweep visit
	exits := testWatchExpiryExits(t)

	var failing atomic.Bool
	failing.Store(true)
	var loads atomic.Int64
	load := func(x string) error {
		if x != h {
			return nil
		}
		loads.Add(1)
		if failing.Load() {
			return errors.New("test: the store is unavailable")
		}
		return nil
	}
	mqttTestExpiryRecordLoadHookV.Store(&load)
	defer mqttTestExpiryRecordLoadHookV.Store(nil)
	armed := make(chan time.Duration, 64)
	retry := func(x string, d time.Duration) {
		if x == h {
			armed <- d
		}
	}
	mqttTestExpiryRetryArmedHookV.Store(&retry)
	defer mqttTestExpiryRetryArmedHookV.Store(nil)
	next := func() time.Duration {
		t.Helper()
		select {
		case d := <-armed:
			return d
		case <-time.After(testRecordExpiryTimeout):
			t.Fatal("no retry was armed")
			return 0
		}
	}

	_, fired := e.arm(h, 0)
	for i, want := range []time.Duration{step, 2 * step, 4 * step, 8 * step} {
		if got := next(); got != want {
			t.Fatalf("failure %d armed its retry for %v, want %v", i+1, got, want)
		}
		if _, tok, ok := testExpiryEntry(e.asm, h); !ok || tok != fired {
			t.Fatalf("failure %d: the retry must keep the fire's own token: present=%v token=%d, want %d",
				i+1, ok, tok, fired)
		}
	}
	// The 8-step retry is pending: an overdue sweep visit pulls it forward under a fresh token,
	// and the backoff carries over to that token's next failure.
	e.asm.sweepSessionExpiries(e.s)
	_, pulled, _ := testExpiryEntry(e.asm, h)
	if pulled == fired {
		t.Fatal("fixture: the sweep visit did not pull the pending retry forward")
	}
	if got := next(); got != 16*step {
		t.Fatalf("after a sweep pull-forward the next failure armed %v, want the carried backoff doubled, %v",
			got, 16*step)
	}
	// A successful read settles it: the overdue record is expired.
	failing.Store(false)
	e.mustExpire(t, cid, testRecordExpiryTimeout, "the retry once the store answered")
	_ = exits

	// A cancel ends a backing-off retry: no further load.
	failing.Store(true)
	_, fired2 := e.arm(h, 0)
	next()
	e.asm.cancelSessionExpiry(h)
	n := loads.Load()
	time.Sleep(6 * step)
	if got := loads.Load(); got != n {
		t.Fatalf("a cancelled retry went on loading the record (%d more loads)", got-n)
	}
	_ = fired2
}

// The load backoff is bounded by the sweep interval: a store that stays unreadable costs one
// load per affected client per sweep interval, not an ever-longer silence and not one a second.
//
// Mutation: the backoff doubling without a ceiling.
func TestExpiryLoadBackoffIsCappedAtTheSweepInterval(t *testing.T) {
	const step = 100 * time.Millisecond
	testSetExpiryFireRetry(t, step)
	t.Cleanup(setMQTTSessionExpirySweepInterval(4 * step))
	var got []time.Duration
	d := time.Duration(0)
	for i := 0; i < 6; i++ {
		d = mqttNextExpiryLoadRetry(d)
		got = append(got, d)
	}
	want := []time.Duration{step, 2 * step, 4 * step, 4 * step, 4 * step, 4 * step}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("backoff sequence %v, want %v", got, want)
		}
	}
}

// A resident retry is not the record's: a token that backed off failed loads while its record
// was unreadable retries a held gate after the ordinary fire retry, not after its load backoff.
//
// Mutation: the gate retry arming the token's accumulated load backoff.
func TestRecordExpiryLoadBackoffDoesNotDelayAResidentRetry(t *testing.T) {
	e := testNewRecordExpiryEnv(t)
	const step = 50 * time.Millisecond
	testSetExpiryFireRetry(t, step)
	cid, h := e.sess.id, e.sess.idHash

	var failing atomic.Bool
	failing.Store(true)
	load := func(x string) error {
		if x == h && failing.Load() {
			return errors.New("test: the store is unavailable")
		}
		return nil
	}
	mqttTestExpiryRecordLoadHookV.Store(&load)
	defer mqttTestExpiryRecordLoadHookV.Store(nil)
	armed := make(chan time.Duration, 64)
	retry := func(x string, d time.Duration) {
		if x == h {
			armed <- d
		}
	}
	mqttTestExpiryRetryArmedHookV.Store(&retry)
	defer mqttTestExpiryRetryArmedHookV.Store(nil)

	e.arm(h, 0)
	<-armed // step
	if d := <-armed; d != 2*step {
		t.Fatalf("fixture: the second failed load armed %v, want %v", d, 2*step)
	}
	// Before that retry fires, the session becomes resident with its gate held.
	e.holdGate(cid)
	defer e.releaseGate(cid)
	e.asm.addSession(e.sess, true)
	defer e.asm.removeSession(e.sess, true)
	select {
	case d := <-armed:
		if d != step {
			t.Fatalf("a held gate on the resident route retried after %v, want the fire retry %v", d, step)
		}
	case <-time.After(testRecordExpiryTimeout):
		t.Fatal("the resident fire never met the held gate")
	}
	e.asm.cancelSessionExpiry(h)
}

// A resident whose record moved past it hands the record decision to ONE fresh timer, installed
// with the resident's removal and the gate's release: that fire reads under its own token, so a
// newer install during its read survives, and a held gate makes it yield with nothing armed.
//
// Mutation: the handoff reading the record inline with no token of its own.
func TestSupersededResidentHandsTheRecordToOneTokenedRead(t *testing.T) {
	e := testNewRecordExpiryEnv(t)
	cid, h := e.sess.id, e.sess.idHash
	exits := testWatchExpiryExits(t)
	var handoff atomic.Uint64
	hh := func(x string, tok uint64) {
		if x == h {
			handoff.Store(tok)
		}
	}
	mqttTestExpiryHandoffHookV.Store(&hh)
	defer mqttTestExpiryHandoffHookV.Store(nil)

	e.asm.addSession(e.sess, true)
	// A peer's newer, not-yet-due record moves the subject past the resident's sequence.
	e.plant(t, cid, time.Now().Unix()-10, 3600)
	parked, release := testParkOnce(t, &mqttTestExpiryRecordReadHookV, h)
	_, fired := e.arm(h, 0)
	testAwaitRecordExpiry(t, parked, "the successor's record read")
	exits.mustExit(t, h, fired)
	succ := handoff.Load()
	if succ == 0 {
		t.Fatal("the superseded resident did not hand off to a timer")
	}
	e.asm.mu.Lock()
	_, resident := e.asm.sessByHash[h]
	_, gate := e.asm.sessLocked[cid]
	e.asm.mu.Unlock()
	if resident || gate {
		t.Fatalf("after the handoff the resident must be gone and the gate free: resident=%v gate=%v",
			resident, gate)
	}
	if _, tok, ok := testExpiryEntry(e.asm, h); !ok || tok != succ {
		t.Fatalf("the successor must read holding its own entry: present=%v token=%d, want %d", ok, tok, succ)
	}
	newerTimer, newer := e.arm(h, time.Hour)
	release()
	exits.mustExit(t, h, succ)
	if tm, tok, ok := testExpiryEntry(e.asm, h); !ok || tok != newer || tm != newerTimer {
		t.Fatalf("the handoff's read displaced a newer install: present=%v token=%d, want %d", ok, tok, newer)
	}
}

// A due superseded record whose successor meets a restore holding the gate is left alone, with
// nothing armed, and a later sweep expires it once the gate is free.
//
// Mutation: the successor deciding with the gate held (the handoff's read must yield to it).
func TestSupersededResidentHandoffYieldsToAHeldRestoreGate(t *testing.T) {
	e := testNewRecordExpiryEnv(t)
	cid, h := e.sess.id, e.sess.idHash
	exits := testWatchExpiryExits(t)
	var handoff atomic.Uint64
	hh := func(x string, tok uint64) {
		if x == h {
			handoff.Store(tok)
		}
	}
	mqttTestExpiryHandoffHookV.Store(&hh)
	defer mqttTestExpiryHandoffHookV.Store(nil)

	e.asm.addSession(e.sess, true)
	e.plant(t, cid, time.Now().Unix()-100, 1) // a peer's newer record, due
	parked, release := testParkOnce(t, &mqttTestExpiryRecordReadHookV, h)
	_, fired := e.arm(h, 0)
	testAwaitRecordExpiry(t, parked, "the successor's record read")
	exits.mustExit(t, h, fired)
	succ := handoff.Load()
	e.holdGate(cid) // a restore for the client takes the gate the predecessor released
	release()
	exits.mustExit(t, h, succ)
	if _, tok, ok := testExpiryEntry(e.asm, h); ok {
		t.Fatalf("a successor that yielded to the held gate left token %d armed", tok)
	}
	if !e.recordPresent(t, cid) {
		t.Fatal("the successor tore the record down under a restore's gate")
	}
	// The gate here is held by something other than a CONNECT, so the yield marks no CONNECT
	// and leaves no owed-expiry key behind for a release that will never spend it (issue #234).
	e.asm.mu.RLock()
	_, keyed := e.asm.connectExpiryOwed[cid]
	e.asm.mu.RUnlock()
	if keyed {
		t.Fatal("a yield to a gate holder that is not a CONNECT created an owed-expiry key")
	}
	e.releaseGate(cid)
	e.asm.sweepSessionExpiries(e.s)
	e.mustExpire(t, cid, testRecordExpiryTimeout, "a sweep once the gate was free")
}

// A sweep that armed a stale long deadline from its snapshot does not hide the record from
// later passes: once the record is overdue, a later pass pulls the still-pending timer forward.
//
// Mutation: the sweep never touching an occupied slot.
func TestSweepPullsAStaleSnapshotDeadlineForward(t *testing.T) {
	e := testNewRecordExpiryEnv(t)
	const cid = "rxsweepstale"
	h := getHash(cid)
	exits := testWatchExpiryExits(t)
	e.plant(t, cid, time.Now().Unix()-10, 3600)
	parked, release := testParkSweepReadOnce(t, h)
	done := make(chan struct{})
	go func() { defer close(done); e.asm.sweepSessionExpiries(e.s) }()
	testAwaitRecordExpiry(t, parked, "the sweep's read of the long record")

	// A peer shortens the deadline; its reconciled timer here fires and yields, emptying the slot.
	short := time.Now().Unix()
	e.plant(t, cid, short, 2)
	e.arm(h, time.Hour)
	e.asm.cancelSessionExpiry(h)
	release()
	testAwaitRecordExpiry(t, done, "the first sweep pass")
	staleTimer, stale, ok := testExpiryEntry(e.asm, h)
	if !ok {
		t.Fatal("fixture: the paused sweep did not install its stale snapshot deadline")
	}

	time.Sleep(time.Until(mqttSessionExpiryDeadline(short, 2)) + 100*time.Millisecond)
	if tm, tok, _ := testExpiryEntry(e.asm, h); tok != stale || tm != staleTimer {
		t.Fatal("fixture: the stale snapshot deadline was replaced before the second pass")
	}
	e.asm.sweepSessionExpiries(e.s)
	if _, tok, _ := testExpiryEntry(e.asm, h); tok == stale {
		t.Fatal("a later sweep pass left the overdue record behind the stale pending deadline")
	}
	e.mustExpire(t, cid, testRecordExpiryTimeout, "the pulled-forward fire")
	_ = exits
}

// A sweep leaves a RESIDENT's timer alone, even on an older, overdue copy of its record: the
// resident's own terms are authoritative while its record has not moved, and the resident route
// has exits that would leave nothing armed after a pull-forward. The timer is neither replaced
// nor stopped, and it fires at the resident's deadline without another sweep.
//
// Mutations: the sweep pulling a resident's timer forward; the residency test placed after Stop
// (the entry survives with a dead timer).
func TestSweepLeavesAResidentTimerAlone(t *testing.T) {
	e := testNewRecordExpiryEnv(t)
	cid, h := e.sess.id, e.sess.idHash
	exits := testWatchExpiryExits(t)
	// An older, overdue copy, which the resident wrote itself: it adopts the sequence, so its
	// next save follows it and its fire finds the record current, not superseded.
	older := e.plant(t, cid, time.Now().Unix()-100, 1)
	e.sess.mu.Lock()
	e.sess.seq = older
	e.sess.mu.Unlock()
	parked, release := testParkSweepReadOnce(t, h)
	done := make(chan struct{})
	go func() { defer close(done); e.asm.sweepSessionExpiries(e.s) }()
	testAwaitRecordExpiry(t, parked, "the sweep's read of the older record")

	// The resident's newer terms land: stamped, finite, due in a few seconds, with its timer.
	stamp, interval := time.Now().Unix(), uint32(3)
	e.sess.mu.Lock()
	e.sess.disconnectedAt, e.sess.expiryInterval = stamp, interval
	e.sess.mu.Unlock()
	if err := testSessSave(t, e.sess); err != nil {
		t.Fatalf("persist the resident's terms: %v", err)
	}
	e.asm.addSession(e.sess, true)
	deadline := mqttSessionExpiryDeadline(stamp, interval)
	closeTimer, closeTok := e.arm(h, time.Until(deadline))

	release()
	testAwaitRecordExpiry(t, done, "the sweep pass")
	if tm, tok, ok := testExpiryEntry(e.asm, h); !ok || tok != closeTok || tm != closeTimer {
		t.Fatalf("the sweep replaced a resident's timer: present=%v token=%d, want %d (same timer: %v)",
			ok, tok, closeTok, tm == closeTimer)
	}
	e.mustExpire(t, cid, time.Until(deadline)+3*time.Second, "the resident's own timer")
	if at, ok := exits.firstEntry(h, closeTok); !ok || at.Before(deadline) {
		t.Fatalf("the resident's timer must be the one that expired it, at its deadline: fired=%v at %v, deadline %v",
			ok, at, deadline)
	}
}

// A sweep visit never invalidates a fire that is already reading: its timer has fired, so the
// entry is left as it is.
//
// Mutation: the sweep replacing an occupied slot whatever its timer's state.
func TestSweepLeavesADispatchedFireAlone(t *testing.T) {
	e := testNewRecordExpiryEnv(t)
	const cid = "rxdispatched"
	h := getHash(cid)
	e.plant(t, cid, time.Now().Unix()-100, 1)
	tm := time.NewTimer(0)
	<-tm.C
	e.asm.mu.Lock()
	tok := e.asm.nextExpiryToken()
	e.asm.installExpiryLocked(h, mqttPendingExpiry{timer: tm, token: tok})
	e.asm.mu.Unlock()

	e.asm.sweepSessionExpiries(e.s)
	if got, gotTok, ok := testExpiryEntry(e.asm, h); !ok || gotTok != tok || got != tm {
		t.Fatalf("the sweep replaced a dispatched fire's entry: present=%v token=%d, want %d", ok, gotTok, tok)
	}
}

// A record read that paused across the record's deadline arms what is owed NOW: the delay is
// computed at the install, not before the pause.
//
// Mutation: the remaining time sampled at the read.
func TestRecordExpiryDelayIsComputedAtTheInstall(t *testing.T) {
	e := testNewRecordExpiryEnv(t)
	const cid = "rxlate"
	h := getHash(cid)
	stamp := time.Now().Unix()
	e.plant(t, cid, stamp, 3) // at least three seconds remain at the read
	exits := testWatchExpiryExits(t)
	parked, release := testParkOnce(t, &mqttTestExpiryRecordReadHookV, h)
	_, fired := e.arm(h, 0)
	testAwaitRecordExpiry(t, parked, "the record read")
	time.Sleep(time.Until(mqttSessionExpiryDeadline(stamp, 3)) + 100*time.Millisecond)
	released := time.Now()
	release()
	exits.mustExit(t, h, fired)
	if exits.waitFor(h, func(f uint64) bool { return f > fired }, time.Second) == 0 {
		t.Fatalf("the re-armed fire did not run within a second of the release (released %v ago)",
			time.Since(released))
	}
	e.mustExpire(t, cid, testRecordExpiryTimeout, "the re-armed fire")
}

// testRunReconcile registers a no-local reconcile worker as the watch callback does and returns
// it, parked after its record load until release.
func testRunParkedReconcile(t *testing.T, e *testRecordExpiryEnv, h string, observedSeq uint64) (release, done chan struct{}) {
	t.Helper()
	loaded := make(chan struct{})
	release, done = make(chan struct{}), make(chan struct{})
	var once sync.Once
	e.asm.mu.Lock()
	e.asm.testReconcilePause = func(x string) {
		if x != h {
			return
		}
		once.Do(func() { close(loaded) })
		<-release
	}
	st := e.asm.reconcileWM[h]
	if st == nil {
		st = &sessionReconcileState{}
		e.asm.reconcileWM[h] = st
	}
	if observedSeq > st.latest {
		st.latest = observedSeq
	}
	st.inFlight++
	e.asm.mu.Unlock()
	go func() { defer close(done); e.asm.reconcileRemoteSessionExpiry(e.s, h, observedSeq, st) }()
	testAwaitRecordExpiry(t, loaded, "the reconcile worker's load")
	e.asm.mu.Lock()
	e.asm.testReconcilePause = nil
	e.asm.mu.Unlock()
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	return release, done
}

// A reconcile worker whose observation was overtaken by a local read of a newer record does not
// apply its own: the watch delivery of the newer write can be late or lost, so the watermark
// cannot tell. It hands the decision to a fresh read, which arms the newer record's deadline.
//
// Mutations: the worker ignoring the slot-write count; ignoring a reader in flight.
func TestReconcileYieldsToANewerLocalRead(t *testing.T) {
	for _, tc := range []struct {
		name      string
		connected bool // the worker's snapshot says "connected" (its decision would cancel)
		inFlight  bool // the local reader is still reading when the worker decides
	}{
		{"long snapshot, reader decided", false, false},
		{"connected snapshot, reader decided", true, false},
		{"long snapshot, reader in flight", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewRecordExpiryEnv(t)
			cid := "rxreconcile" + strings.ReplaceAll(tc.name, " ", "")
			h := getHash(cid)
			exits := testWatchExpiryExits(t)
			var n uint64
			if tc.connected {
				n = e.plant(t, cid, 0, 3600)
			} else {
				n = e.plant(t, cid, time.Now().Unix()-10, 3600)
			}
			// In flight: the local reader's timer is installed and DISPATCHED before the worker
			// samples its slot-write count, and held before its load until the newer record
			// exists, so nothing it does writes the slot while the worker is parked: only the
			// dispatched callback can tell the worker its read is not the newest.
			var fired uint64
			loadGate := make(chan struct{})
			var gateOnce sync.Once
			openLoad := func() { gateOnce.Do(func() { close(loadGate) }) }
			t.Cleanup(openLoad)
			if tc.inFlight {
				dispatched := make(chan struct{})
				var once sync.Once
				hold := func(x string) error {
					if x == h {
						once.Do(func() { close(dispatched) })
						<-loadGate
					}
					return nil
				}
				mqttTestExpiryRecordLoadHookV.Store(&hold)
				t.Cleanup(func() { mqttTestExpiryRecordLoadHookV.Store(nil) })
				_, fired = e.arm(h, 0)
				testAwaitRecordExpiry(t, dispatched, "the local reader's dispatch")
			}
			release, done := testRunParkedReconcile(t, e, h, n)

			// The peer's newer write, whose observation never arrives: a short deadline.
			short := time.Now().Unix()
			e.plant(t, cid, short, 2)
			var readerRelease func()
			if tc.inFlight {
				parked, rel := testParkOnce(t, &mqttTestExpiryRecordReadHookV, h)
				readerRelease = rel
				openLoad()
				testAwaitRecordExpiry(t, parked, "the local reader's read")
			} else {
				_, fired = e.arm(h, 0)
				exits.mustExit(t, h, fired)
			}
			_, before, _ := testExpiryEntry(e.asm, h)
			close(release)
			testAwaitRecordExpiry(t, done, "the reconcile worker")
			// The worker handed its decision to a fresh read, under a fresh token: observed while
			// an in-flight reader is still parked, before anything else can write the slot.
			if _, after, ok := testExpiryEntry(e.asm, h); !ok || after == before {
				t.Fatalf("the worker applied its own older read instead of handing off: present=%v token=%d (was %d)",
					ok, after, before)
			}
			if readerRelease != nil {
				readerRelease()
				exits.mustExit(t, h, fired)
			}
			handoff := exits.waitFor(h, func(f uint64) bool { return f > before && f > fired }, testRecordExpiryTimeout)
			if handoff == 0 {
				t.Fatal("the worker's handoff never ran")
			}
			// The handoff's read armed the newer record's deadline under a token of its own.
			_, final, ok := testExpiryEntry(e.asm, h)
			if !ok || final == handoff {
				t.Fatalf("the handoff's read armed nothing for the newer record: present=%v token=%d", ok, final)
			}

			// That deadline is what expires the session: its timer does not start before it,
			// and it does not wait an hour.
			deadline := mqttSessionExpiryDeadline(short, 2)
			time.Sleep(time.Until(deadline) - 500*time.Millisecond)
			if !e.recordPresent(t, cid) {
				t.Fatal("the session was expired before the newer record's deadline")
			}
			e.mustExpire(t, cid, time.Until(deadline)+3*time.Second, "the newer record's deadline")
			if at, ok := exits.firstEntry(h, final); !ok || at.Before(deadline) {
				t.Fatalf("the newer deadline's timer must start at or after it: started=%v at %v, deadline %v",
					ok, at, deadline)
			}
		})
	}
}

// A record reader that finds the session resident again does not decide from the record. The
// resident here is the one a refused discard restored: its expiry removed it, clear() refused on
// an unresolved write, and reparkRefusedDiscard parked the discard and put it back, all while
// this reader was reading the overdue record. A transient object built from that record knows
// nothing of the unresolved write, and the refusal advanced no sequence, so deciding from the
// record would destroy the state only the resident can classify. The reader keeps its token, and
// that token's next callback claims the resident, enters its clear path, refuses again, and
// leaves the same parked discard, the same pending write and the record in place.
//
// Mutation: the record decision ignoring restored residency.
func TestRecordExpiryYieldsToAResidentRestoredByARefusedDiscard(t *testing.T) {
	testSetExpiryFireRetry(t, 200*time.Millisecond)
	e, first := testOwnedExpiringEnv(t, "rxrestored", "rx.restored")
	h := e.sess.idHash
	e.sess.mu.Lock()
	disconnectedAt := e.sess.disconnectedAt
	e.sess.mu.Unlock()
	exits := testWatchExpiryExits(t)
	var handedOff atomic.Bool
	hh := func(x string, _ uint64) {
		if x == h {
			handedOff.Store(true)
		}
	}
	mqttTestExpiryHandoffHookV.Store(&hh)
	defer mqttTestExpiryHandoffHookV.Store(nil)
	recordSeq := func() uint64 {
		t.Helper()
		m, err := e.asm.jsa.loadSessionMsg(e.asm.domainTk, h)
		if err != nil {
			t.Fatalf("load the session record: %v", err)
		}
		return m.Sequence
	}
	seqBefore := recordSeq()

	// In the first expiry's clear window, with the session out of the maps: the write goes
	// unresolved, and a second timer fires and parks after reading the overdue record.
	parked, release := testParkOnce(t, &mqttTestExpiryRecordReadHookV, h)
	var second uint64
	var window sync.Once
	restore := setMQTTTestClearWindowHook(func(sess *mqttSession, w string) {
		if sess != e.sess || w != mqttClearWindowPreFence {
			return
		}
		window.Do(func() {
			sess.mu.Lock()
			testMarkUncertainLocked(sess, sess.seq, testAmbiguousBodyLocked(sess, "ambiguous"))
			sess.mu.Unlock()
			_, second = (&testRecordExpiryEnv{e.testInflightEnv}).arm(h, 0)
			<-parked
		})
	})
	t.Cleanup(restore)
	testFireOwnedExpiry(t, e, first)
	if second == 0 {
		t.Fatal("fixture: the first expiry never reached its clear window")
	}
	action := e.assertRefusedDiscardParked(t, disconnectedAt)
	e.sess.mu.Lock()
	pw := e.sess.pendingWrite
	e.sess.mu.Unlock()
	if pw == nil {
		t.Fatal("fixture: the refused discard left no pending write")
	}
	pwBase, pwDigest := pw.baseSeq, pw.digest

	// The resident claim must enter the clear path, not return early.
	var removals atomic.Int64
	removed := func(sess *mqttSession) {
		if sess == e.sess {
			removals.Add(1)
		}
	}
	mqttTestSessionRemovedV.Store(&removed)
	defer mqttTestSessionRemovedV.Store(nil)
	release()
	exits.mustExit(t, h, second)
	if _, tok, ok := testExpiryEntry(e.asm, h); !ok || tok != second {
		t.Fatalf("the reader must keep its own token for the resident route: present=%v token=%d, want %d",
			ok, tok, second)
	}
	for deadline := time.Now().Add(testRecordExpiryTimeout); exits.countToken(h, second) < 2; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the same token's resident callback never returned")
		}
	}
	if removals.Load() == 0 {
		t.Fatal("the same token's resident callback never entered the clear path")
	}
	if handedOff.Load() {
		t.Fatal("a resident with an unresolved write was handed to a record reader")
	}
	if got := e.assertRefusedDiscardParked(t, disconnectedAt); got != action {
		t.Fatalf("the parked discard must be the same one: got %p, want %p", got, action)
	}
	e.sess.mu.Lock()
	pw = e.sess.pendingWrite
	uncertain := e.sess.seqUncertain
	e.sess.mu.Unlock()
	if !uncertain || pw == nil || pw.baseSeq != pwBase || pw.digest != pwDigest {
		t.Fatalf("the pending write must survive unchanged: uncertain=%v write=%v", uncertain, pw != nil)
	}
	if got := recordSeq(); got != seqBefore {
		t.Fatalf("the record must stay at sequence %d, got %d", seqBefore, got)
	}
}

// A record reader that finds the session resident again does not decide from its read: it
// retries under its own token, and the retry's resident route decides from the resident's own
// terms. A resident that is not yet due gets its own deadline armed under a fresh token, whose
// first callback starts at or after that deadline, and the session expires then with the sweep
// an hour away.
//
// Mutation: the resident-again retry dropped (the token consumed on the read).
func TestRecordExpiryKeepsTheDeadlineForARestoredResident(t *testing.T) {
	e := testNewRecordExpiryEnv(t)
	cid, h := e.sess.id, e.sess.idHash
	exits := testWatchExpiryExits(t)
	stamp, interval := time.Now().Unix(), uint32(3)
	seq := e.plant(t, cid, stamp, interval)
	deadline := mqttSessionExpiryDeadline(stamp, interval)
	parked, release := testParkOnce(t, &mqttTestExpiryRecordReadHookV, h)

	_, fired := e.arm(h, 0)
	testAwaitRecordExpiry(t, parked, "the record read")
	// A CONNECT restores the session from that record and refuses before bind.
	e.sess.mu.Lock()
	e.sess.seq, e.sess.disconnectedAt, e.sess.expiryInterval = seq, stamp, interval
	e.sess.mu.Unlock()
	e.asm.addSession(e.sess, true)
	release()
	exits.mustExit(t, h, fired)
	if _, tok, ok := testExpiryEntry(e.asm, h); !ok || tok != fired {
		t.Fatalf("the reader must keep its own token for the resident route: present=%v token=%d, want %d", ok, tok, fired)
	}
	exits.awaitTokenReturns(t, h, fired, 2)
	e.testFreshTokenAtTheDeadline(t, exits, h, fired, deadline)
}

// A sweep that finds a reader's entry installed leaves it alone, so it does not arm the record it
// observed; the reader, if it read an OLDER record, re-reads under its own token instead of
// consuming its entry on that read. Here the reader read a connected record (nothing to do) and
// a peer then disconnected with a finite interval, its watch delivery lost: the deadline the
// sweep saw is armed by the re-read, with the next sweep an hour away.
//
// Mutations: the settlement consuming on the older read; the sweep not recording what it saw.
func TestRecordExpiryRereadsARecordASweepSawNewer(t *testing.T) {
	e := testNewRecordExpiryEnv(t)
	cid, h := e.sess.id, e.sess.idHash
	exits := testWatchExpiryExits(t)
	e.plant(t, cid, 0, 2)
	parked, release := testParkOnce(t, &mqttTestExpiryRecordReadHookV, h)
	_, fired := e.arm(h, 0)
	testAwaitRecordExpiry(t, parked, "the read of the connected record")

	stamp, interval := time.Now().Unix(), uint32(2)
	e.plant(t, cid, stamp, interval)
	deadline := mqttSessionExpiryDeadline(stamp, interval)
	e.asm.sweepSessionExpiries(e.s)
	if _, tok, ok := testExpiryEntry(e.asm, h); !ok || tok != fired {
		t.Fatalf("fixture: the sweep must leave the reader's entry alone: present=%v token=%d, want %d", ok, tok, fired)
	}
	release()
	exits.mustExit(t, h, fired)
	e.mustExpire(t, cid, time.Until(deadline)+3*time.Second, "the deadline the sweep saw")
}

// A reconcile worker that read an older record than one a sweep observed while leaving a pending
// timer alone does not apply its read: the sweep armed nothing for the newer record, so the
// worker cancelling on its connected read would leave the deadline to the next sweep. It hands
// the decision to a fresh read.
//
// Mutation: the worker ignoring the sweep's observation.
func TestReconcileYieldsToARecordASweepSawNewer(t *testing.T) {
	e := testNewRecordExpiryEnv(t)
	cid, h := e.sess.id, e.sess.idHash
	connected := e.plant(t, cid, 0, 2)
	_, pending := e.arm(h, time.Hour)
	release, done := testRunParkedReconcile(t, e, h, connected)

	stamp, interval := time.Now().Unix(), uint32(2)
	e.plant(t, cid, stamp, interval)
	deadline := mqttSessionExpiryDeadline(stamp, interval)
	e.asm.sweepSessionExpiries(e.s)
	if _, tok, ok := testExpiryEntry(e.asm, h); !ok || tok != pending {
		t.Fatalf("fixture: the sweep must leave the pending timer alone: present=%v token=%d, want %d", ok, tok, pending)
	}
	close(release)
	testAwaitRecordExpiry(t, done, "the reconcile worker")
	e.mustExpire(t, cid, time.Until(deadline)+3*time.Second, "the deadline the sweep saw")
}

// The sweep that stamps an unstamped record (its owner went down with the client connected)
// observes the sequence its stamp landed at: a reader that read the unstamped record re-reads,
// and arms the stamp's deadline, instead of consuming its entry as a connected record.
//
// Mutation: the sweep noting the unstamped record's sequence.
func TestRecordExpiryRereadsARecordTheSweepStamped(t *testing.T) {
	e := testNewRecordExpiryEnv(t)
	cid, h := e.sess.id, e.sess.idHash
	exits := testWatchExpiryExits(t)
	b, err := json.Marshal(&mqttPersistedSession{Origin: e.s.NodeName(), ID: cid, Gen: e.sess.gen,
		WID: mqttNewRecordWID(), ExpiryInterval: 2})
	if err != nil {
		t.Fatal(err)
	}
	unstamped := e.plantRaw(t, cid, b)
	parked, release := testParkRecordReadOnce(t, h)
	_, fired := e.arm(h, 0)
	testAwaitRecordExpiry(t, parked, "the read of the unstamped record")
	// The walk can visit the stamped write again later in the same pass, and that visit would
	// arm an empty slot itself: hold it, and settle the reader before it, so only the stamp's
	// own visit has been seen. That is the pass whose walk is slow or ends on a read error.
	revisit, resume := make(chan struct{}), make(chan struct{})
	var visits atomic.Int32
	hook := func(x string) {
		if x == h && visits.Add(1) == 2 {
			close(revisit)
			<-resume
		}
	}
	mqttTestSweepRecordReadHookV.Store(&hook)
	var resumeOnce sync.Once
	resumeSweep := func() { resumeOnce.Do(func() { close(resume) }) }
	t.Cleanup(func() {
		resumeSweep()
		mqttTestSweepRecordReadHookV.Store(nil)
	})
	swept := make(chan struct{})
	go func() { defer close(swept); e.asm.sweepSessionExpiries(e.s) }()
	select {
	case <-revisit:
	case <-swept:
	}
	smsg, err := e.asm.jsa.loadSessionMsg(e.asm.domainTk, h)
	if err != nil || smsg.Sequence <= unstamped {
		t.Fatalf("fixture: the sweep must stamp the record: err=%v", err)
	}
	ps := &mqttPersistedSession{}
	if err := json.Unmarshal(smsg.Data, ps); err != nil || ps.DisconnectedAt == 0 {
		t.Fatalf("fixture: the stamped record carries no stamp: %v", err)
	}
	release()
	exits.mustExit(t, h, fired)
	if _, _, ok := testExpiryEntry(e.asm, h); !ok {
		t.Fatalf("the reader consumed its entry on the unstamped read: the stamp's deadline is armed by nobody before the walk revisits it")
	}
	resumeSweep()
	testAwaitRecordExpiry(t, swept, "the sweep pass")
	e.mustExpire(t, cid, time.Until(mqttSessionExpiryDeadline(ps.DisconnectedAt, 2))+3*time.Second,
		"the stamp's deadline")
}

// A reader that read a LONG deadline, while a peer shortened it and a CONNECT restored the
// session from the shorter record (refusing before bind), does not re-arm its token at the long
// deadline it read: the retry meets the resident route, which arms the resident's own, shorter
// deadline. Whether a sweep observed the shorter record or a reconcile worker read it (and
// yielded to the resident), it is the resident's deadline that expires the session.
//
// Mutation: the resident-again retry re-armed at the read deadline.
func TestRecordExpiryLetsARestoredResidentShortenItsDeadline(t *testing.T) {
	for _, tc := range []struct {
		name  string
		sweep bool
	}{
		{"a sweep observed the shorter record", true},
		{"a reconcile worker read the shorter record", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewRecordExpiryEnv(t)
			cid, h := e.sess.id, e.sess.idHash
			exits := testWatchExpiryExits(t)
			e.plant(t, cid, time.Now().Unix(), 60)
			parked, release := testParkRecordReadOnce(t, h)
			_, fired := e.arm(h, 0)
			testAwaitRecordExpiry(t, parked, "the read of the long deadline")
			var deadline time.Time
			if tc.sweep {
				deadline = e.testRestingResident(t, time.Now().Unix(), 2)
				e.asm.sweepSessionExpiries(e.s)
			} else {
				stamp := time.Now().Unix()
				shorter := e.plant(t, cid, stamp, 2)
				wrel, wdone := testRunParkedReconcile(t, e, h, shorter)
				e.sess.mu.Lock()
				e.sess.seq, e.sess.disconnectedAt, e.sess.expiryInterval = shorter, stamp, 2
				e.sess.mu.Unlock()
				e.asm.addSession(e.sess, true)
				close(wrel)
				testAwaitRecordExpiry(t, wdone, "the reconcile worker")
				deadline = mqttSessionExpiryDeadline(stamp, 2)
			}
			release()
			exits.mustExit(t, h, fired)
			e.mustExpire(t, cid, time.Until(deadline)+3*time.Second, "the restored resident's shorter deadline")
		})
	}
}

// testRestingResident makes the anchor resident and disconnected on terms (stamp, interval),
// written as its own record, as a close or a restore leaves it, and returns the deadline those
// terms date.
func (e *testRecordExpiryEnv) testRestingResident(t *testing.T, stamp int64, interval uint32) time.Time {
	t.Helper()
	older := e.plant(t, e.sess.id, stamp, interval)
	e.sess.mu.Lock()
	e.sess.seq, e.sess.disconnectedAt, e.sess.expiryInterval = older, stamp, interval
	e.sess.mu.Unlock()
	if err := testSessSave(t, e.sess); err != nil {
		t.Fatalf("persist the resident's terms: %v", err)
	}
	e.asm.addSession(e.sess, true)
	return mqttSessionExpiryDeadline(stamp, interval)
}

// testNotDueSeam runs f once a claimed fire for hash has found the resident not yet due, with the
// gate still held by that fire.
func testNotDueSeam(t *testing.T, hash string, f func()) (hit <-chan struct{}) {
	t.Helper()
	ch := make(chan struct{})
	var once sync.Once
	h := func(x string) {
		if x == hash {
			once.Do(func() {
				f()
				close(ch)
			})
		}
	}
	mqttTestExpiryNotDueHookV.Store(&h)
	t.Cleanup(func() { mqttTestExpiryNotDueHookV.Store(nil) })
	return ch
}

// testFreshTokenAtTheDeadline asserts that a token other than fired is installed for hash, that
// it is the one that expires the record, and that its FIRST callback starts at or after the
// deadline: a fire that comes early and is consumed leaves the resident's own deadline armed.
func (e *testRecordExpiryEnv) testFreshTokenAtTheDeadline(t *testing.T, exits *testExpiryExits,
	hash string, fired uint64, deadline time.Time) {
	t.Helper()
	_, fresh, ok := testExpiryEntry(e.asm, hash)
	if !ok || fresh == fired {
		t.Fatalf("a not-yet-due resident must leave its own deadline armed: present=%v token=%d (the early fire's %d)",
			ok, fresh, fired)
	}
	e.mustExpire(t, e.sess.id, time.Until(deadline)+3*time.Second, "the resident's own deadline")
	if at, ok := exits.firstEntry(hash, fresh); !ok || at.Before(deadline) {
		t.Fatalf("the resident's own timer must start at or after its deadline: started=%v at %v, deadline %v",
			ok, at, deadline)
	}
}

// A record read that re-armed its token at the deadline it READ, while the resident was restored
// from a NEWER record with a later deadline, fires early on that resident. The resident route
// consumes the fire and, not due, arms the resident's own deadline: the session expires then,
// with the periodic sweep an hour away.
//
// Mutations: the not-due exit arming nothing; arming at the fire's (read) deadline instead of
// the resident's.
func TestNotDueResidentKeepsItsOwnDeadline(t *testing.T) {
	e := testNewRecordExpiryEnv(t)
	cid, h := e.sess.id, e.sess.idHash
	exits := testWatchExpiryExits(t)
	readStamp, readInterval := time.Now().Unix(), uint32(1)
	e.plant(t, cid, readStamp, readInterval)
	parked, release := testParkOnce(t, &mqttTestExpiryRecordReadHookV, h)

	_, fired := e.arm(h, 0)
	testAwaitRecordExpiry(t, parked, "the record read")
	// A peer resumed and closed with a longer interval, and a CONNECT here restored the session
	// from that newer record and refused before bind.
	deadline := e.testRestingResident(t, time.Now().Unix(), 4)
	release()
	exits.mustExit(t, h, fired)
	if _, tok, ok := testExpiryEntry(e.asm, h); !ok || tok != fired {
		t.Fatalf("fixture: the reader must re-arm its own token at the read deadline: present=%v token=%d, want %d",
			ok, tok, fired)
	}
	// The read deadline passes first: that callback is the early one.
	readDeadline := mqttSessionExpiryDeadline(readStamp, readInterval)
	for limit := readDeadline.Add(testRecordExpiryTimeout); exits.countToken(h, fired) < 2; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(limit) {
			t.Fatalf("fixture: the reader's re-armed callback never returned")
		}
	}
	e.testFreshTokenAtTheDeadline(t, exits, h, fired, deadline)
}

// An immediate fire installed while the hash was not resident (a sweep pull-forward, a reconcile
// or superseded hand-off) whose callback finds the session resident again, restored by a CONNECT
// that refused before bind, leaves the resident's own deadline armed.
//
// Mutation: the not-due exit arming nothing.
func TestRestoreBeforeAnImmediateFireKeepsTheDeadline(t *testing.T) {
	e := testNewRecordExpiryEnv(t)
	h := e.sess.idHash
	exits := testWatchExpiryExits(t)
	parked, release := exits.parkFirstStart(t, h)
	_, fired := e.arm(h, 0)
	testAwaitRecordExpiry(t, parked, "the immediate callback's start")
	deadline := e.testRestingResident(t, time.Now().Unix(), 3)
	release()
	exits.mustExit(t, h, fired)
	e.testFreshTokenAtTheDeadline(t, exits, h, fired, deadline)
}

// An entry installed after the claim consumed the early fire's (a sweep's arm-if-absent, a
// reconciliation) is its writer's: the not-due exit neither stops nor replaces it, and it fires at
// its own deadline.
//
// Mutation: the not-due exit arming whatever is installed (the newer entry is replaced).
func TestNotDueResidentLeavesANewerEntryAlone(t *testing.T) {
	e := testNewRecordExpiryEnv(t)
	cid, h := e.sess.id, e.sess.idHash
	exits := testWatchExpiryExits(t)
	deadline := e.testRestingResident(t, time.Now().Unix(), 3)
	var newer *time.Timer
	var newerTok uint64
	hit := testNotDueSeam(t, h, func() { newer, newerTok = e.arm(h, time.Until(deadline)) })
	_, fired := e.arm(h, 0)
	testAwaitRecordExpiry(t, hit, "the early fire's not-due exit")
	exits.mustExit(t, h, fired)
	if tm, tok, ok := testExpiryEntry(e.asm, h); !ok || tok != newerTok || tm != newer {
		t.Fatalf("the not-due exit replaced an entry installed after its claim: present=%v token=%d, want %d (same timer: %v)",
			ok, tok, newerTok, tm == newer)
	}
	e.mustExpire(t, cid, time.Until(deadline)+3*time.Second, "the newer entry")
	if at, ok := exits.firstEntry(h, newerTok); !ok || at.Before(deadline) {
		t.Fatalf("the newer entry must fire at its own deadline: fired=%v at %v, deadline %v", ok, at, deadline)
	}
}

// A resident with no deadline owes no timer: a close parked on an unresolved write keeps its
// stamp in the parked action (no stamp on the session), a session that never expires has no
// deadline, and a zero interval ends at its close. An early fire on any of them arms nothing.
//
// Mutations: dropping the stamp test, the never-expire test, or the zero-interval test, each
// alone.
func TestNotDueResidentWithoutADeadlineArmsNothing(t *testing.T) {
	for _, tc := range []struct {
		name     string
		stamp    bool
		interval uint32
	}{
		{"parked close without a stamp", false, 30},
		{"never expires", true, mqttSessionNeverExpire},
		{"zero interval", true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testNewRecordExpiryEnv(t)
			h := e.sess.idHash
			exits := testWatchExpiryExits(t)
			stamp := int64(0)
			if tc.stamp {
				stamp = time.Now().Unix()
			}
			e.testRestingResident(t, stamp, tc.interval)
			hit := testNotDueSeam(t, h, func() {})
			_, fired := e.arm(h, 0)
			testAwaitRecordExpiry(t, hit, "the early fire's not-due exit")
			exits.mustExit(t, h, fired)
			time.Sleep(300 * time.Millisecond)
			if _, tok, ok := testExpiryEntry(e.asm, h); ok {
				t.Fatalf("a resident without a deadline was armed: token %d", tok)
			}
			if n := exits.count(h); n != 1 {
				t.Fatalf("a resident without a deadline must see one fire, saw %d", n)
			}
		})
	}
}

// The deadline the not-due exit arms is installed before the gate is released, so a CONNECT
// waiting on that gate cancels it like any other.
//
// Mutation: releasing the gate before the install (the waiter's cancel can find nothing).
func TestNotDueResidentArmsBeforeReleasingTheGate(t *testing.T) {
	e := testNewRecordExpiryEnv(t)
	h := e.sess.idHash
	exits := testWatchExpiryExits(t)
	e.testRestingResident(t, time.Now().Unix(), 30)
	cancelled := make(chan bool, 1)
	hit := testNotDueSeam(t, h, func() {
		go func() {
			for e.asm.lockSession(e.sess, nil) != nil {
				time.Sleep(50 * time.Microsecond)
			}
			cancelled <- e.asm.cancelSessionExpiry(h)
			e.asm.unlockSession(e.sess)
		}()
	})
	_, fired := e.arm(h, 0)
	testAwaitRecordExpiry(t, hit, "the early fire's not-due exit")
	exits.mustExit(t, h, fired)
	select {
	case ok := <-cancelled:
		if !ok {
			t.Fatalf("the CONNECT that took the released gate found no deadline to cancel")
		}
	case <-time.After(testRecordExpiryTimeout):
		t.Fatalf("fixture: the waiting CONNECT never took the gate")
	}
	if _, tok, ok := testExpiryEntry(e.asm, h); ok {
		t.Fatalf("an entry survived the CONNECT's cancel: token %d", tok)
	}
}

// A shutdown between the claim and the not-due exit (the entry map torn down) installs nothing
// and still releases the gate.
//
// Mutation: returning before the release when the map is gone.
func TestNotDueResidentAfterShutdownReleasesTheGate(t *testing.T) {
	e := testNewRecordExpiryEnv(t)
	cid, h := e.sess.id, e.sess.idHash
	exits := testWatchExpiryExits(t)
	e.testRestingResident(t, time.Now().Unix(), 30)
	var saved map[string]mqttPendingExpiry
	hit := testNotDueSeam(t, h, func() {
		e.asm.mu.Lock()
		saved, e.asm.pendingExpiries = e.asm.pendingExpiries, nil
		e.asm.mu.Unlock()
	})
	t.Cleanup(func() {
		e.asm.mu.Lock()
		if e.asm.pendingExpiries == nil && saved != nil {
			e.asm.pendingExpiries = saved
		}
		e.asm.mu.Unlock()
	})
	_, fired := e.arm(h, 0)
	testAwaitRecordExpiry(t, hit, "the early fire's not-due exit")
	exits.mustExit(t, h, fired)
	e.asm.mu.Lock()
	_, held := e.asm.sessLocked[cid]
	e.asm.mu.Unlock()
	if held {
		t.Fatalf("the not-due exit kept the client-ID gate after a shutdown")
	}
}

// Every write of a pending expiry entry goes through installExpiryLocked or dropExpiryLocked:
// a write elsewhere is one a reconcile worker deciding from an older read cannot see.
func TestPendingExpiryEntriesHaveOneWriterPair(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	isSlot := func(e ast.Expr) bool {
		ix, ok := e.(*ast.IndexExpr)
		if !ok {
			return false
		}
		sel, ok := ix.X.(*ast.SelectorExpr)
		return ok && sel.Sel.Name == "pendingExpiries"
	}
	fset := token.NewFileSet()
	var found []string
	for _, de := range entries {
		name := de.Name()
		if de.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, perr := parser.ParseFile(fset, name, nil, 0)
		if perr != nil {
			t.Fatal(perr)
		}
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			allowed := fn.Name.Name == "installExpiryLocked" || fn.Name.Name == "dropExpiryLocked"
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.AssignStmt:
					for _, l := range x.Lhs {
						if isSlot(l) && !allowed {
							found = append(found, fset.Position(x.Pos()).String())
						}
					}
				case *ast.CallExpr:
					if id, ok := x.Fun.(*ast.Ident); ok && id.Name == "delete" && len(x.Args) == 2 {
						if sel, ok := x.Args[0].(*ast.SelectorExpr); ok && sel.Sel.Name == "pendingExpiries" && !allowed {
							found = append(found, fset.Position(x.Pos()).String())
						}
					}
				}
				return true
			})
		}
	}
	if len(found) > 0 {
		t.Fatalf("pending expiry entries written outside installExpiryLocked/dropExpiryLocked: %v", found)
	}
}
