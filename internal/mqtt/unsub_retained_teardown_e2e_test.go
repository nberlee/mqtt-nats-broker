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
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// An UNSUBSCRIBE that tears down a retained adoption (an unmembered consumer a re-SUBSCRIBE
// adopted from a drain, which the record names in Drains) releases the retention only behind a
// landed record of its own that omits the durable. Before, the release followed a record the
// packet never wrote (no membership changed) or wrote before the teardown (another filter's
// removal), so the stored record kept naming a drain the session had given up.

const (
	testRetainedTeardownSid = "bar"
	testRetainedTeardownMbr = "foo"
)

type testRetainedTeardownRig struct {
	t     *testing.T
	o     *Options
	s     *Server
	c     net.Conn
	r     *mqttReader
	sess  *mqttSession
	dur   string
	d     *mqttDrain
	mu    sync.Mutex
	sites []string
}

// newTestRetainedTeardownRig leaves a v5 session with a QoS 2 membership on foo and a retained
// adoption on bar whose durable the STORED record names in Drains. limited imposes a consumer
// inactivity limit on the messages stream first, so the UNSUBSCRIBE may not drain.
func newTestRetainedTeardownRig(t *testing.T, id string, limited bool) *testRetainedTeardownRig {
	t.Helper()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	t.Cleanup(func() { testMQTTShutdownServer(s) })
	rig := &testRetainedTeardownRig{t: t, o: o, s: s, dur: "dur-" + id}
	rig.c, rig.r = testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, cleanStart: true, props: mqttV5ConnPropsSessionExpiry(3600)}, o.MQTT.Host, o.MQTT.Port)
	t.Cleanup(func() { rig.c.Close() })
	if _, rc, _ := testMQTTReadConnAckV5(t, rig.r); rc != mqttReasonSuccess {
		t.Fatalf("CONNACK reason %#x", rc)
	}
	if codes := testMQTTSubV5(t, rig.c, rig.r, 1, []mqttV5SubFilter{{topic: testRetainedTeardownMbr, opts: 2}}); len(codes) != 1 || codes[0] != 2 {
		t.Fatalf("SUBACK = %v", codes)
	}
	rig.sess = testMQTTResidentSession(t, s, id)
	if limited {
		si, err := rig.sess.jsa.lookupStream(mqttStreamName)
		if err != nil || si == nil {
			t.Fatalf("lookupStream: %v", err)
		}
		cfg := si.Config
		cfg.ConsumerLimits.InactiveThreshold = time.Hour
		if _, err := rig.sess.jsa.updateStream(&cfg); err != nil {
			t.Fatalf("could not impose a consumer inactivity limit: %v", err)
		}
	}
	rig.d = testAdoptedDrain(t, rig.sess, testRetainedTeardownSid, rig.dur, testRetainedTeardownSid)
	if err := testSessSave(t, rig.sess); err != nil {
		t.Fatalf("fixture: saving the adoption window: %v", err)
	}
	site := func(s, name string) {
		if name != rig.dur {
			return
		}
		rig.mu.Lock()
		rig.sites = append(rig.sites, s)
		rig.mu.Unlock()
	}
	rig.sess.testSourceDisposalSite.Store(&site)
	// The adopted consumer is synthetic, so its disposal is observed at the hand-off and goes no
	// further.
	rig.sess.testSourceDisposalDrop.Store(true)
	rig.requireRoute()
	return rig
}

// requireRoute is the state every UNSUBSCRIBE below starts from: the retention names bar's
// consumer, bar has no membership, and the stored record names the durable in Drains.
func (rig *testRetainedTeardownRig) requireRoute() {
	rig.t.Helper()
	rig.sess.mu.Lock()
	held := rig.sess.adoptedDrains[testRetainedTeardownSid] == rig.d
	named := rig.sess.cons[testRetainedTeardownSid] == rig.d.cc
	_, membered := rig.sess.subs[testRetainedTeardownSid]
	rig.sess.mu.Unlock()
	if !held || !named || membered {
		rig.t.Fatalf("fixture: retention held %v, consumer named %v, membered %v", held, named, membered)
	}
	if _, inDrains := testRecordNamesDurable(rig.t, rig.sess, rig.dur); !inDrains {
		rig.t.Fatal("fixture: the stored record must name the retained durable in Drains")
	}
}

func (rig *testRetainedTeardownRig) disposals() []string {
	rig.mu.Lock()
	defer rig.mu.Unlock()
	return append([]string(nil), rig.sites...)
}

// requireOmittedAndReleased: the stored record names the durable nowhere, the retention is gone,
// and the consumer was handed to disposal exactly once.
func (rig *testRetainedTeardownRig) requireOmittedAndReleased() {
	rig.t.Helper()
	checkFor(rig.t, 10*time.Second, 10*time.Millisecond, func() error {
		rig.sess.mu.Lock()
		held := rig.sess.adoptedDrains[testRetainedTeardownSid] != nil
		rig.sess.mu.Unlock()
		if held {
			return errors.New("the retention is still held")
		}
		if n := len(rig.disposals()); n != 1 {
			return fmt.Errorf("the torn-down consumer was handed to disposal %d times: %v", n, rig.disposals())
		}
		return nil
	})
	if inCons, inDrains := testRecordNamesDurable(rig.t, rig.sess, rig.dur); inCons || inDrains {
		rig.t.Fatalf("the stored record still names the released durable (Cons %v, Drains %v)", inCons, inDrains)
	}
}

// TestUnsubscribeOfAnUnmemberedRetainedAdoptionSavesItsOmission: draining is configured off and
// the packet removes no membership, so before the fix it wrote nothing at all.
func TestUnsubscribeOfAnUnmemberedRetainedAdoptionSavesItsOmission(t *testing.T) {
	rig := newTestRetainedTeardownRig(t, "rt-nowrite", true)
	if codes := testMQTTUnsubV5(t, rig.c, rig.r, 2, []string{testRetainedTeardownSid}); len(codes) != 1 || codes[0] >= 0x80 {
		t.Fatalf("UNSUBACK = %v", codes)
	}
	rig.requireOmittedAndReleased()
}

// TestUnsubscribeOfAnIdleRetainedAdoptionSavesItsOmission: draining is allowed but nothing is
// pending on the adopted durable, so no drain is staged and, again, no membership changes.
func TestUnsubscribeOfAnIdleRetainedAdoptionSavesItsOmission(t *testing.T) {
	rig := newTestRetainedTeardownRig(t, "rt-idle", false)
	if codes := testMQTTUnsubV5(t, rig.c, rig.r, 2, []string{testRetainedTeardownSid}); len(codes) != 1 || codes[0] >= 0x80 {
		t.Fatalf("UNSUBACK = %v", codes)
	}
	rig.sess.mu.Lock()
	staged := rig.sess.drains[testRetainedTeardownSid] != nil
	rig.sess.mu.Unlock()
	if staged {
		t.Fatal("fixture: nothing is pending, so nothing may be staged")
	}
	rig.requireOmittedAndReleased()
}

// TestUnsubscribeWithAnotherFilterOmitsTheRetainedAdoption: foo's membership removal writes the
// packet's record, but the record must also omit bar's durable; before, it was built while
// cons[bar] still named the adopted consumer.
func TestUnsubscribeWithAnotherFilterOmitsTheRetainedAdoption(t *testing.T) {
	rig := newTestRetainedTeardownRig(t, "rt-twofilter", true)
	if codes := testMQTTUnsubV5(t, rig.c, rig.r, 2, []string{testRetainedTeardownSid, testRetainedTeardownMbr}); len(codes) != 2 || codes[0] >= 0x80 || codes[1] >= 0x80 {
		t.Fatalf("UNSUBACK = %v", codes)
	}
	rig.requireOmittedAndReleased()
}

// TestUnsubscribeOfARetainedAdoptionKeepsItWhenNothingIsStored: the packet's write fails before
// it is issued, so nothing is stored: the consumer entry and the retention are the same objects
// as before, the stored record still names the durable, and nothing was handed to disposal. A
// later UNSUBSCRIBE then omits it.
func TestUnsubscribeOfARetainedAdoptionKeepsItWhenNothingIsStored(t *testing.T) {
	rig := newTestRetainedTeardownRig(t, "rt-definite", true)
	var refused atomic.Int32
	restore := setMQTTTestSessSaveHook(func(hs *mqttSession) error {
		if hs != rig.sess {
			return nil
		}
		refused.Add(1)
		return errors.New("test: the UNSUBSCRIBE's record write definitely fails")
	})
	codes := testMQTTUnsubV5(t, rig.c, rig.r, 2, []string{testRetainedTeardownSid})
	restore()
	if len(codes) != 1 || codes[0] != mqttReasonImplementationSpecificError {
		t.Fatalf("UNSUBACK = %v, want 0x83 for a write that definitely failed", codes)
	}
	if refused.Load() == 0 {
		t.Fatal("fixture: the packet's write was never attempted, so nothing was refused")
	}
	rig.requireRoute()
	if d := rig.disposals(); len(d) != 0 {
		t.Fatalf("a packet that stored nothing handed the consumer to disposal: %v", d)
	}
	if codes := testMQTTUnsubV5(t, rig.c, rig.r, 3, []string{testRetainedTeardownSid}); len(codes) != 1 || codes[0] >= 0x80 {
		t.Fatalf("retry UNSUBACK = %v", codes)
	}
	rig.requireOmittedAndReleased()
}

// TestUnsubscribeOfARetainedAdoptionFinishesFromItsLandedWrite: the packet's write lands but its
// response is lost. Until the resolver proves it, nothing is disposed of and the retention stands;
// the landed continuation then disposes of the captured consumer and releases the retention.
func TestUnsubscribeOfARetainedAdoptionFinishesFromItsLandedWrite(t *testing.T) {
	rig := newTestRetainedTeardownRig(t, "rt-ambiguous", true)
	var lost atomic.Bool
	var early atomic.Value
	restore := setMQTTTestSessStoreResultHook(func(hs *mqttSession, resp *JSPubAckResponse, err error) (*JSPubAckResponse, error) {
		if hs != rig.sess || err != nil || !lost.CompareAndSwap(false, true) {
			return resp, err
		}
		hs.mu.Lock()
		held := hs.adoptedDrains[testRetainedTeardownSid] != nil
		hs.mu.Unlock()
		if !held || len(rig.disposals()) != 0 {
			early.Store(fmt.Sprintf("before the write was proven: retention held %v, disposals %v", held, rig.disposals()))
		}
		return nil, errors.New("test: the record write's response was lost")
	})
	defer restore()
	testMQTTUnsubV5(t, rig.c, rig.r, 2, []string{testRetainedTeardownSid})
	if !lost.Load() {
		t.Fatal("fixture: the packet's write never reached the store")
	}
	if v := early.Load(); v != nil {
		t.Fatal(v)
	}
	rig.requireOmittedAndReleased()
}

// TestUnsubscribeStagingARetainedAdoptionSavesItsDrain: a delivery started on the adopted
// consumer after the stored record was written, so the UNSUBSCRIBE stages the adoption into a
// drain claiming it. No membership changes, but the record's selection does: the packet's save
// must carry the drain's current claims, not the retained snapshot the store already held.
func TestUnsubscribeStagingARetainedAdoptionSavesItsDrain(t *testing.T) {
	rig := newTestRetainedTeardownRig(t, "rt-staged", false)
	const sseq, pi = 55, 9
	rig.sess.mu.Lock()
	if rig.sess.cpending == nil {
		rig.sess.cpending = make(map[string]map[uint64]uint16)
	}
	rig.sess.cpending[rig.dur] = map[uint64]uint16{sseq: pi}
	if rig.sess.pendingPublish == nil {
		rig.sess.pendingPublish = make(map[uint16]*mqttPending)
	}
	// A transmitted QoS 2 delivery under a confirmed register: the drain enrols it as a claim.
	rig.sess.pendingPublish[pi] = &mqttPending{kind: mqttPendingOrdinary, ev: testPendingEv(rig.sess.gen, "rt-staged"),
		qos: 2, jsDur: rig.dur, sseq: sseq, regSeq: 7, transmitted: true, jsAckSubject: "ack.rt-staged.55"}
	rig.sess.mu.Unlock()
	if testStoredDrainClaims(t, rig.sess, rig.dur)[sseq] {
		t.Fatal("fixture: the stored retained snapshot must not already claim the started delivery")
	}
	if codes := testMQTTUnsubV5(t, rig.c, rig.r, 2, []string{testRetainedTeardownSid}); len(codes) != 1 || codes[0] >= 0x80 {
		t.Fatalf("UNSUBACK = %v", codes)
	}
	rig.sess.mu.Lock()
	d := rig.sess.drains[testRetainedTeardownSid]
	staged := d != nil && d.seqs[sseq] != nil && d.seqs[sseq].claimed
	rig.sess.mu.Unlock()
	if !staged {
		t.Fatal("fixture: the started delivery must stage the adoption into a drain claiming it")
	}
	if !testStoredDrainClaims(t, rig.sess, rig.dur)[sseq] {
		t.Fatal("the stored record does not carry the staged drain's claim on the started delivery")
	}
}

// testStoredDrainClaims is the set of sequences the STORED record's drain on durable claims.
func testStoredDrainClaims(t *testing.T, sess *mqttSession, durable string) map[uint64]bool {
	t.Helper()
	out := map[uint64]bool{}
	for _, pd := range testPersistedRecord(t, sess).Drains {
		if pd == nil || pd.Cons == nil || pd.Cons.Durable != durable {
			continue
		}
		for _, st := range pd.Started {
			out[st.Seq] = true
		}
	}
	return out
}
