//go:build mqtt_fulltests

package mqtt

import (
	"encoding/json"
	"fmt"
	"maps"
	"sync/atomic"
	"testing"
	"time"
)

// A CONNECT reads its session record first and the ownership it will displace after it. A rival
// for the same client ID that lands in between makes the reads contradict each other, in one way per
// row, and the CONNECT must read the record again and decide from what stands rather than refuse.
//
// Mutations: a refused composition not read again (every row is refused); for the rows torn down
// again, the ownership not read again after the record.
func TestAConnectWhoseReadsStraddleARivalDecidesAgain(t *testing.T) {
	for _, tc := range []struct {
		name string
		// stored creates the session before the CONNECT.
		stored bool
		// at is the read the rival lands before.
		at testStraddledRead
		// clean makes the CONNECT and its rival Clean Starts over a session with an affine
		// consumer, whose retirement targets name its generation.
		clean bool
		// tornDown ends the rival's session, record and all, before the CONNECT reads the record
		// again, which then finds it absent as it first did.
		tornDown bool
		// present is the CONNACK's session-present flag once the CONNECT has decided again.
		present bool
	}{
		{name: "a rival creation before the authority read", present: true},
		{name: "a rival creation before the registry read", at: testStraddledRegistry, present: true},
		{name: "a rival teardown before the authority read", stored: true},
		{name: "a rival creation before the authority read, torn down again", tornDown: true},
		{name: "a rival creation before the registry read, torn down again", at: testStraddledRegistry, tornDown: true},
		// The first composition stands, its send is refused, and the recomposition meets the rival.
		{name: "a rival teardown after the authority read", stored: true, at: testStraddledCheckpoint},
		{name: "a rival clean start before the authority read", stored: true, clean: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, done := testNewEnv(t, "reads-straddle")
			defer done()
			const id = "straddled"
			create := func() error {
				tr := testComposeCreation(t, e, id, "txn-"+id)
				if tc.clean {
					tr.Record.body = testRecordWithAffineConsumer(t, id, tr.Auth.Gen)
				}
				_, err := e.asm.jsa.commitAuthorityTransition(tr)
				return err
			}
			cleanStart := func() error { return testCommitCleanStart(e, id) }
			teardown := func() error {
				al := e.asm.jsa.loadOutboundAuthority(id, e.epoch)
				if al.status != mqttOutboundValid {
					return fmt.Errorf("the stored session's authority reads %v", al.status)
				}
				claim, err := testComposeTeardownClaim(e.asm, id, al.rec, al.seq, mqttNewInflightNonce(),
					mqttRetirementRequest{Gen: al.rec.Gen, Tenure: al.rec.Tenure, OwnerTxn: al.rec.OwnerTxn}, nil)
				if err != nil {
					return err
				}
				_, err = e.asm.jsa.commitAuthorityTransition(claim)
				return err
			}
			record := mqttSessSubject(e.asm.domainTk, getHash(id))
			rival := create
			if tc.stored {
				if err := create(); err != nil {
					t.Fatalf("the stored session: %v", err)
				}
				rival = teardown
				if tc.clean {
					rival = cleanStart
				}
			}

			var armed, landed, ended atomic.Bool
			var rivalErr, endErr atomic.Pointer[error]
			var connect atomic.Uint64
			land := func() {
				if armed.CompareAndSwap(true, false) {
					err := rival()
					rivalErr.Store(&err)
					landed.Store(true)
				}
			}
			atAuthority := func(got string) {
				if got != id || landed.Load() {
					return
				}
				connect.Store(testGoroutineID())
				if tc.at == testStraddledAuthority {
					land()
				}
			}
			before := map[testStraddledRead]string{
				testStraddledRegistry:   mqttLifecycleRegistrySubject(mqttLifecycleRegistryShardFor(getHash(id))),
				testStraddledCheckpoint: mqttQoS1CheckpointSubject(getHash(id), testStoredGen(e, id)),
			}[tc.at]
			load := func(_, subject string) error {
				if g := connect.Load(); g == 0 || testGoroutineID() != g {
					return nil
				}
				if before != _EMPTY_ && subject == before {
					land()
				}
				if tc.tornDown && subject == record && landed.Load() && ended.CompareAndSwap(false, true) {
					err := teardown()
					if err == nil {
						err = e.asm.jsa.purgeStream(mqttSessStreamName, record, 0, false)
					}
					endErr.Store(&err)
				}
				return nil
			}
			mqttTestLoadLastMsgHookV.Store(&load)
			defer mqttTestLoadLastMsgHookV.Store(nil)
			mqttTestAcceptAuthorityReadHookV.Store(&atAuthority)
			defer mqttTestAcceptAuthorityReadHookV.Store(nil)
			armed.Store(true)

			o := e.asm.server().getOpts()
			c, r := testMQTTConnect(t, &mqttConnInfo{clientID: id, cleanSess: tc.clean}, o.MQTT.Host, o.MQTT.Port)
			defer c.Close()
			testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, tc.present)
			if p := rivalErr.Load(); p == nil || *p != nil {
				t.Fatalf("fixture: the rival did not land inside the CONNECT's reads (%v)", p)
			}
			if p := endErr.Load(); tc.tornDown && (p == nil || *p != nil) {
				t.Fatalf("fixture: the rival's session was not torn down before the record was read again (%v)", p)
			}
		})
	}
}

// testStraddledRead is the ownership read of a CONNECT a rival lands before.
type testStraddledRead int

const (
	testStraddledAuthority testStraddledRead = iota
	testStraddledRegistry
	testStraddledCheckpoint
)

// testStoredGen is the generation id's authority names, empty while there is none.
func testStoredGen(e *testOutboundEnv, id string) string {
	if al := e.asm.jsa.loadOutboundAuthority(id, e.epoch); al.status == mqttOutboundValid {
		return al.rec.Gen
	}
	return _EMPTY_
}

// testRecordWithAffineConsumer is the record of a session whose generation owns an affine QoS 2
// consumer and the PUBREL consumer that goes with it.
func testRecordWithAffineConsumer(t *testing.T, id, gen string) []byte {
	t.Helper()
	h := getHash(id)
	cfg := func(filter, deliver, durable string) *ConsumerConfig {
		return &ConsumerConfig{FilterSubject: filter, DeliverSubject: deliver, Durable: durable}
	}
	body, err := json.Marshal(&mqttPersistedSession{
		ID: id, Gen: gen, WID: mqttNewRecordWID(),
		PubRel: cfg(mqttPubRelNames(h, gen)), Q2Aff: cfg(mqttQ2AffineNames(h, gen)), Q2AffGen: gen,
	})
	if err != nil {
		t.Fatal(err)
	}
	return body
}

// testCommitCleanStart lands a Clean Start of id over its standing record.
func testCommitCleanStart(e *testOutboundEnv, id string) error {
	jsa := &e.asm.jsa
	record := mqttSessSubject(e.asm.domainTk, getHash(id))
	smsg, err := jsa.loadLastMsgFor(mqttSessStreamName, record)
	if err != nil {
		return err
	}
	txn := mqttNewInflightNonce()
	ca, err := jsa.composeAcceptance(mqttAcceptRequest{
		ID: id, Epoch: e.epoch, Txn: txn, Tenure: mqttNewInflightNonce(), Nonce: "intent-" + txn,
		At: time.Now().UnixNano(), CleanStart: true, RecordExists: true,
	}, jsa.loadOutboundAuthority(id, e.epoch), mqttRegistryLoad{})
	if err != nil {
		return err
	}
	body, err := json.Marshal(&mqttPersistedSession{ID: id, Gen: ca.Gen, WID: mqttNewRecordWID()})
	if err != nil {
		return err
	}
	ca.T.Record = &mqttTransitionMember{subj: record, expect: smsg.Sequence, body: body}
	_, err = jsa.commitAuthorityTransition(ca.T)
	return err
}

// A serving authority with no record that no rival explains stays refused: reading the record
// again finds it exactly where the CONNECT read it. Mutation: the contradiction taken for a moved
// record without the read (the CONNECT spends its re-drive cycles before it is refused).
func TestAConnectOverAServingAuthorityWithNoRecordIsRefused(t *testing.T) {
	e, done := testNewEnv(t, "reads-inconsistent")
	defer done()
	const id = "recordless"
	if _, err := e.asm.jsa.commitAuthorityTransition(testComposeCreation(t, e, id, "txn-"+id)); err != nil {
		t.Fatalf("the creation: %v", err)
	}
	if err := e.asm.jsa.purgeStream(mqttSessStreamName, mqttSessSubject(e.asm.domainTk, getHash(id)), 0, false); err != nil {
		t.Fatalf("removing its record alone: %v", err)
	}
	var reads atomic.Int32
	count := func(got string) {
		if got == id {
			reads.Add(1)
		}
	}
	mqttTestAcceptAuthorityReadHookV.Store(&count)
	defer mqttTestAcceptAuthorityReadHookV.Store(nil)
	o := e.asm.server().getOpts()
	c, _ := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTExpectDisconnect(t, c)
	if n := reads.Load(); n != 1 {
		t.Fatalf("the CONNECT read the authority %d times, want 1: nothing moved, so nothing is decided again", n)
	}
}

// A registry entry whose authority is absent stays refused while OTHER clients move the shard it
// sits in: their creations say nothing about this client. Mutation: the shard's sequence compared
// instead of this client's entry (the CONNECT spends its re-drive cycles before it is refused).
func TestARegistryEntryWithNoAuthorityIsRefusedWhileOthersMoveItsShard(t *testing.T) {
	e, done := testNewEnv(t, "entry-inconsistent")
	defer done()
	const id = "authorityless"
	jsa := &e.asm.jsa
	if _, err := jsa.commitAuthorityTransition(testComposeCreation(t, e, id, "txn-"+id)); err != nil {
		t.Fatalf("the creation: %v", err)
	}
	for _, subject := range []string{mqttSessSubject(e.asm.domainTk, getHash(id)), mqttOutboundAuthoritySubject(getHash(id))} {
		if err := jsa.purgeStream(mqttSessStreamName, subject, 0, false); err != nil {
			t.Fatalf("removing %q: %v", subject, err)
		}
	}
	registry := mqttLifecycleRegistrySubject(mqttLifecycleRegistryShardFor(getHash(id)))
	var reads atomic.Int32
	var connect atomic.Uint64
	var moveErr atomic.Pointer[error]
	atAuthority := func(got string) {
		if got == id {
			reads.Add(1)
			connect.Store(testGoroutineID())
		}
	}
	var shardReads atomic.Int32
	load := func(_, subject string) error {
		if g := connect.Load(); g == 0 || testGoroutineID() != g || subject != registry {
			return nil
		}
		if shardReads.Add(1)%2 == 0 {
			connect.Store(0)
			err := testRestoreAt(jsa, registry)
			moveErr.Store(&err)
		}
		return nil
	}
	mqttTestLoadLastMsgHookV.Store(&load)
	defer mqttTestLoadLastMsgHookV.Store(nil)
	mqttTestAcceptAuthorityReadHookV.Store(&atAuthority)
	defer mqttTestAcceptAuthorityReadHookV.Store(nil)
	o := e.asm.server().getOpts()
	c, _ := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTExpectDisconnect(t, c)
	if p := moveErr.Load(); p == nil || *p != nil {
		t.Fatalf("fixture: the shard was not moved between the CONNECT's two reads of it (%v)", p)
	}
	if n := reads.Load(); n != 1 {
		t.Fatalf("the CONNECT read the authority %d times, want 1: nothing of its own moved", n)
	}
}

// A lifecycle still retiring refuses the CONNECT, and its retirement completing between the
// CONNECT's reads is that client's own movement: the CONNECT decides again and creates the session.
// Mutations: only the active entry compared (the completed row is refused); the entries not read
// again (likewise); a refusal re-driven without them (the standing row reads the authority again).
func TestARetiringLifecycleRefusesUntilItsRetirementCompletes(t *testing.T) {
	for _, completes := range []bool{false, true} {
		t.Run(map[bool]string{false: "still retiring", true: "completed between the reads"}[completes], func(t *testing.T) {
			e, done := testNewEnv(t, "retiring-entry")
			defer done()
			const id = "retiring"
			jsa := &e.asm.jsa
			h := getHash(id)
			shard := mqttLifecycleRegistryShardFor(h)
			registry := mqttLifecycleRegistrySubject(shard)
			seq, err := jsa.commitAuthorityTransition(testComposeCreation(t, e, id, "txn-"+id))
			if err != nil {
				t.Fatalf("the creation: %v", err)
			}
			for _, subject := range []string{mqttSessSubject(e.asm.domainTk, h), mqttOutboundAuthoritySubject(h)} {
				if err := jsa.purgeStream(mqttSessStreamName, subject, 0, false); err != nil {
					t.Fatalf("removing %q: %v", subject, err)
				}
			}
			reg := jsa.loadLifecycleRegistryShard(e.epoch, shard)
			if reg.status != mqttOutboundValid {
				t.Fatalf("fixture: the registry shard reads %v", reg.status)
			}
			body := mqttRegistryWithRetiring(reg.rec, h, mqttRetiringLifecycle{L: reg.rec.Active[h], Phase: mqttLifecycleBounded, Bound: seq})
			body.Active = maps.Clone(reg.rec.Active)
			delete(body.Active, h)
			raw, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			msg, hdr := mqttFrameBatchWrite(reg.seq, raw, _EMPTY_, 0, false)
			if _, err := jsa.storeMsg(registry, hdr, msg); err != nil {
				t.Fatalf("fixture: the retiring entry: %v", err)
			}

			var reads, shardReads atomic.Int32
			var connect atomic.Uint64
			var completeErr atomic.Pointer[error]
			atAuthority := func(got string) {
				if got == id {
					reads.Add(1)
					connect.Store(testGoroutineID())
				}
			}
			load := func(_, subject string) error {
				if g := connect.Load(); g != 0 && testGoroutineID() == g && subject == registry && shardReads.Add(1) == 2 && completes {
					err := jsa.completeLifecycleRetirement(e.epoch, shard, h)
					completeErr.Store(&err)
				}
				return nil
			}
			mqttTestLoadLastMsgHookV.Store(&load)
			defer mqttTestLoadLastMsgHookV.Store(nil)
			mqttTestAcceptAuthorityReadHookV.Store(&atAuthority)
			defer mqttTestAcceptAuthorityReadHookV.Store(nil)
			o := e.asm.server().getOpts()
			c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id}, o.MQTT.Host, o.MQTT.Port)
			defer c.Close()
			if !completes {
				testMQTTExpectDisconnect(t, c)
				if n := reads.Load(); n != 1 {
					t.Fatalf("the CONNECT read the authority %d times, want 1: its entry did not move", n)
				}
				return
			}
			if present, reason, _ := testMQTTReadConnAckV5(t, r); present || reason != 0 {
				t.Fatalf("the CONNECT was answered reason %#x, session present %v, want a new session", reason, present)
			}
			if p := completeErr.Load(); p == nil || *p != nil {
				t.Fatalf("fixture: the retirement did not complete between the CONNECT's two reads of the shard (%v)", p)
			}
		})
	}
}
