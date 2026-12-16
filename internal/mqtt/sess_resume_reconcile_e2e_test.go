//go:build mqtt_fulltests

package mqtt

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// End-to-end tests for the resume reconciliation phase
// (sess_resume_reconcile.go): plain QoS 1/2 durables are verified — or
// recreated under a fresh identity — BEFORE the CONNACK, instead of being
// trusted verbatim from the session record.
//
// Every delivery assertion here is QoS 1/2 WITH a packet identifier: a bare
// "publish arrives" can be served by the raw QoS 0 delivery path and would not
// discriminate a dead JetStream consumer at all.

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// testReconcileSubscribe connects a persistent 3.1.1 session and subscribes one
// filter at the given QoS.
func testReconcileSubscribe(t testing.TB, o *Options, cid, filter string, qos byte) (net.Conn, *mqttReader) {
	t.Helper()
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: filter, qos: qos}}, []byte{qos})
	testMQTTFlush(t, c, nil, r)
	return c, r
}

// testReconcileConsDur returns the durable the resident session currently names
// for sid.
//
// Callers asserting on a just-completed CONNECT must fence first
// (testMQTTFlush). Not because restoration follows the CONNACK — it precedes it
// (issue #54) — but because the CONNACK's arrival at the client says nothing about
// the tail of the resume the broker is still running behind it, so reading the
// session the instant it lands samples work in progress.
func testReconcileConsDur(t testing.TB, s *Server, cid, sid string) string {
	t.Helper()
	sess := testMQTTResidentSession(t, s, cid)
	sess.mu.Lock()
	defer sess.mu.Unlock()
	cc := sess.cons[sid]
	if cc == nil {
		t.Fatalf("session %q has no consumer entry for sid %q", cid, sid)
	}
	return cc.Durable
}

// testReconcileConsumerPresent reports whether the durable exists on the
// messages stream, failing the test on an indeterminate lookup.
func testReconcileConsumerPresent(t testing.TB, asm *mqttAccountSessionManager, dur string) bool {
	t.Helper()
	ci, err := asm.jsa.lookupConsumer(mqttStreamName, dur)
	if err != nil {
		if isErrorOtherThan(err, JSConsumerNotFoundErr) {
			t.Fatalf("lookupConsumer %q: %v", dur, err)
		}
		return false
	}
	return ci != nil
}

// testReconcileDeleteConsumer deletes a durable out of band — the observable
// end state of an inactivity reap.
func testReconcileDeleteConsumer(t testing.TB, asm *mqttAccountSessionManager, dur string) {
	t.Helper()
	if _, err := asm.jsa.deleteConsumer(mqttStreamName, dur, true, mqttDeleteForeground); err != nil {
		t.Fatalf("deleteConsumer %q: %v", dur, err)
	}
}

// testReconcileRecord reads the persisted session record back.
func testReconcileRecord(t testing.TB, asm *mqttAccountSessionManager, cid string) (*mqttPersistedSession, uint64) {
	t.Helper()
	smsg, err := asm.jsa.loadSessionMsg(asm.domainTk, getHash(cid))
	if err != nil {
		t.Fatalf("loadSessionMsg for %q: %v", cid, err)
	}
	ps := &mqttPersistedSession{}
	if err := json.Unmarshal(smsg.Data, ps); err != nil {
		t.Fatalf("unmarshal session record: %v", err)
	}
	return ps, smsg.Sequence
}

// testReconcileQoS1Publish publishes one QoS 1 message from a throwaway
// publisher connection.
func testReconcileQoS1Publish(t testing.TB, o *Options, topic string, payload []byte) {
	t.Helper()
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "reconcile-pub-" + topic, cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 1, false, false, topic, 1, payload)
	testMQTTDisconnectEx(t, pc, nil, false)
}

// testReconcileExpectQoS1 asserts exactly one QoS 1 delivery with a packet
// identifier, acknowledges it, and asserts nothing further arrives.
func testReconcileExpectQoS1(t testing.TB, c net.Conn, r *mqttReader, topic string, payload []byte) uint16 {
	t.Helper()
	pi := testMQTTCheckPubMsgNoAck(t, c, r, topic, mqttPubQos1, payload)
	if pi == 0 {
		t.Fatalf("QoS 1 delivery of %q carried no packet identifier", topic)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, c, pi)
	testMQTTFlush(t, c, nil, r)
	testMQTTExpectNothing(t, r)
	return pi
}

// testReconcileRefusedConnect sends a persistent-session CONNECT for cid and
// asserts the broker REFUSES it: the connection closes without a SUCCESS CONNACK
// and without a DISCONNECT (the pre-CONNACK abort discipline). A v5 connection
// additionally receives a FAILURE CONNACK carrying the reason; this helper is
// used by the 3.1.1 fixtures, which have no reason code above 5 and so still see
// the bare close. testMQTTConnect cannot be used here — it fatals when no
// accepted CONNACK arrives, which is exactly the outcome under test.
func testReconcileRefusedConnect(t testing.TB, o *Options, cid string) {
	t.Helper()
	addr := net.JoinHostPort(o.MQTT.Host, fmt.Sprintf("%d", o.MQTT.Port))
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()
	if _, err := testMQTTWrite(c, mqttCreateConnectProto(&mqttConnInfo{clientID: cid, cleanSess: false})); err != nil {
		t.Fatalf("write CONNECT: %v", err)
	}
	testMQTTExpectDisconnect(t, c)
}

// testReconcileRestart restarts the broker on the same store, so the next
// CONNECT resumes through the restore-from-record path.
func testReconcileRestart(t *testing.T, s *Server, o *Options) *Server {
	t.Helper()
	s.Shutdown()
	s, err := testMQTTRestartServerSameStore(t, s, o)
	if err != nil {
		t.Fatalf("restart the broker: %v", err)
	}
	return s
}

// ---------------------------------------------------------------------------
// T1 — same-broker resume after a reap
// ---------------------------------------------------------------------------

// The core fix, resident-session variant: a durable deleted while the client
// was away (the observable end state of an inactivity reap) is repaired at the
// next CONNECT under a FRESH identity, and QoS 1/2 delivery works again.
//
// Mutation checks: M1 (skip the phase — the delivery assertion fails: the
// restored subscription points at a dead deliver subject) and M2 (recreate
// under the recorded name — the fresh-name assertions fail).
func TestMQTTReconcileResumeAfterReap(t *testing.T) {
	t.Parallel()
	for _, qos := range []byte{1, 2} {
		t.Run(fmt.Sprintf("qos%d", qos), func(t *testing.T) {
			o := testMQTTDefaultOptions()
			s := testMQTTRunServer(t, o)
			defer testMQTTShutdownServer(s)

			cid := fmt.Sprintf("reap-q%d", qos)
			topic := fmt.Sprintf("reap/q%d", qos)
			// The session maps are keyed by the NATS-form subject.
			sid := fmt.Sprintf("reap.q%d", qos)
			c, _ := testReconcileSubscribe(t, o, cid, topic, qos)
			defer c.Close()
			oldDur := testReconcileConsDur(t, s, cid, sid)
			takeovers := testReconcileCountTakeovers(t, s, cid)
			c.Close()
			testReconcileClientGone(t, s, cid)

			asm := testMQTTGetGlobalASM(t, s)
			testReconcileDeleteConsumer(t, asm, oldDur)

			c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
			defer c2.Close()
			testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
			testReconcileExpectNoTakeover(t, takeovers, cid)
			// Fence: the CONNACK's arrival does not order this read against the
			// resume tail still running behind it.
			testMQTTFlush(t, c2, nil, r2)

			// The repair minted a fresh identity: new name in memory AND in the
			// record, the new durable exists, the old name stays absent forever.
			newDur := testReconcileConsDur(t, s, cid, sid)
			if newDur == oldDur {
				t.Fatalf("the replacement reused the reaped durable name %q", oldDur)
			}
			if !testReconcileConsumerPresent(t, asm, newDur) {
				t.Fatalf("replacement durable %q does not exist", newDur)
			}
			if testReconcileConsumerPresent(t, asm, oldDur) {
				t.Fatalf("the reaped durable %q was recreated", oldDur)
			}
			ps, _ := testReconcileRecord(t, asm, cid)
			if cc := ps.Cons[sid]; cc == nil || cc.Durable != newDur {
				t.Fatalf("the record names %+v for %q, want durable %q", cc, sid, newDur)
			}

			// And the subscription is ALIVE again: a QoS message arrives exactly
			// once, with a packet identifier.
			pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "reap-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
			defer pc.Close()
			testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
			testMQTTPublish(t, pc, pr, qos, false, false, topic, 1, []byte("after-repair"))

			expFlags := mqttPubQos1
			if qos == 2 {
				expFlags = mqttPubQoS2
			}
			pi := testMQTTCheckPubMsgNoAck(t, c2, r2, topic, expFlags, []byte("after-repair"))
			if pi == 0 {
				t.Fatal("delivery carried no packet identifier")
			}
			if qos == 1 {
				testMQTTSendPIPacket(mqttPacketPubAck, t, c2, pi)
			} else {
				testMQTTSendPIPacket(mqttPacketPubRec, t, c2, pi)
				testMQTTReadPIPacket(mqttPacketPubRel, t, r2, pi)
				testMQTTSendPIPacket(mqttPacketPubComp, t, c2, pi)
			}
			testMQTTFlush(t, c2, nil, r2)
			testMQTTExpectNothing(t, r2)
		})
	}
}

// ---------------------------------------------------------------------------
// T2 — record-restore resume after a reap
// ---------------------------------------------------------------------------

// The same repair through the restore-from-record path (a broker restart), and
// the record READBACK names the new durable — which is what pins the repair
// save (M3: skip the repair save and the readback still names the reaped one).
func TestMQTTReconcileRecordRestoreAfterReap(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "reap-restore", "reap/restore", "reap.restore"
	c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
	oldDur := testReconcileConsDur(t, s, cid, sid)
	c.Close()

	testReconcileDeleteConsumer(t, testMQTTGetGlobalASM(t, s), oldDur)

	s = testReconcileRestart(t, s, o)
	defer testMQTTShutdownServer(s)

	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	testMQTTFlush(t, c2, nil, r2)

	asm := testMQTTGetGlobalASM(t, s)
	newDur := testReconcileConsDur(t, s, cid, sid)
	if newDur == oldDur {
		t.Fatalf("the replacement reused the reaped durable name %q", oldDur)
	}
	ps, _ := testReconcileRecord(t, asm, cid)
	if cc := ps.Cons[sid]; cc == nil || cc.Durable != newDur {
		t.Fatalf("the record names %+v for %q, want durable %q — the repair save never landed", cc, sid, newDur)
	}

	testReconcileQoS1Publish(t, o, topic, []byte("restored"))
	testReconcileExpectQoS1(t, c2, r2, topic, []byte("restored"))
}

// ---------------------------------------------------------------------------
// T3 — the level-up companion of a multi-level filter
// ---------------------------------------------------------------------------

// A "foo/#" filter carries an independent level-up companion consumer for the
// exact "foo" subject. Reap ONLY the companion: the phase must collect both
// sids (M8: collect only the main sid and the exact-subject delivery stays
// dead).
func TestMQTTReconcileMultiLevelCompanion(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid = "reap-fwc"
	c, _ := testReconcileSubscribe(t, o, cid, "foo/#", 1)
	// The NATS-form sid of the filter is "foo.>", its companion "foo fwc".
	mainSid, fwcSid := "foo.>", "foo"+mqttMultiLevelSidSuffix
	mainDur := testReconcileConsDur(t, s, cid, mainSid)
	fwcDur := testReconcileConsDur(t, s, cid, fwcSid)
	takeovers := testReconcileCountTakeovers(t, s, cid)
	c.Close()
	testReconcileClientGone(t, s, cid)

	asm := testMQTTGetGlobalASM(t, s)
	testReconcileDeleteConsumer(t, asm, fwcDur)

	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	testReconcileExpectNoTakeover(t, takeovers, cid)
	testMQTTFlush(t, c2, nil, r2)

	// Only the companion was repaired; the main consumer was verified in place.
	if got := testReconcileConsDur(t, s, cid, mainSid); got != mainDur {
		t.Fatalf("the intact main consumer was replaced: %q -> %q", mainDur, got)
	}
	newFwcDur := testReconcileConsDur(t, s, cid, fwcSid)
	if newFwcDur == fwcDur {
		t.Fatalf("the companion replacement reused the reaped durable name %q", fwcDur)
	}
	ps, _ := testReconcileRecord(t, asm, cid)
	if cc := ps.Cons[fwcSid]; cc == nil || cc.Durable != newFwcDur {
		t.Fatalf("the record names %+v for the companion, want durable %q", cc, newFwcDur)
	}

	// A publish to the EXACT subject "foo" is the companion's delivery.
	testReconcileQoS1Publish(t, o, "foo", []byte("exact"))
	testReconcileExpectQoS1(t, c2, r2, "foo", []byte("exact"))
}

// ---------------------------------------------------------------------------
// T4 — charge accounting across the repair
// ---------------------------------------------------------------------------

// Exact consCharged keys and tmaxack transitions across verify-absent ->
// refund-old -> charge-new -> UNSUBSCRIBE refund, in both the resident-session
// variant (the stale charge exists and must be retired: M5) and the
// record-restored variant (no charge existed and none may be invented), with
// the replacement charged exactly once (M4). Non-default MaxAckPending, so an
// assertion cannot be satisfied by a default.
func TestMQTTReconcileChargeAccounting(t *testing.T) {
	t.Parallel()
	const cap = 111

	assertCharges := func(t *testing.T, s *Server, cid string, wantDur string, wantAmt int) {
		t.Helper()
		sess := testMQTTResidentSession(t, s, cid)
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if len(sess.consCharged) != 1 {
			t.Fatalf("consCharged = %v, want exactly {%q: %d}", sess.consCharged, wantDur, wantAmt)
		}
		if got := sess.consCharged[wantDur]; got != wantAmt {
			t.Fatalf("consCharged[%q] = %d, want %d (have %v)", wantDur, got, wantAmt, sess.consCharged)
		}
		if sess.tmaxack != wantAmt {
			t.Fatalf("tmaxack = %d, want %d", sess.tmaxack, wantAmt)
		}
	}

	t.Run("resident session retires the stale charge", func(t *testing.T) {
		o := testMQTTDefaultOptions()
		o.MQTT.MaxAckPending = cap
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)

		const cid, topic, sid = "charge-resident", "charge/resident", "charge.resident"
		c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
		oldDur := testReconcileConsDur(t, s, cid, sid)
		assertCharges(t, s, cid, oldDur, cap)
		takeovers := testReconcileCountTakeovers(t, s, cid)
		c.Close()
		testReconcileClientGone(t, s, cid)

		testReconcileDeleteConsumer(t, testMQTTGetGlobalASM(t, s), oldDur)

		c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
		defer c2.Close()
		testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
		testReconcileExpectNoTakeover(t, takeovers, cid)
		testMQTTFlush(t, c2, nil, r2)

		// The stale charge is gone WITH its key; the replacement holds exactly
		// one charge. A skipped refund (M5) doubles tmaxack; a skipped charge
		// (M4) leaves the map empty and tmaxack zero.
		newDur := testReconcileConsDur(t, s, cid, sid)
		assertCharges(t, s, cid, newDur, cap)

		// UNSUBSCRIBE refunds the replacement exactly once.
		testMQTTUnsub(t, 2, c2, r2, []*mqttFilter{{filter: topic}})
		sess := testMQTTResidentSession(t, s, cid)
		sess.mu.Lock()
		charged, tmaxack := len(sess.consCharged), sess.tmaxack
		sess.mu.Unlock()
		if charged != 0 || tmaxack != 0 {
			t.Fatalf("after UNSUBSCRIBE: consCharged has %d entries, tmaxack = %d; want 0/0", charged, tmaxack)
		}
	})

	t.Run("record-restored session was never charged", func(t *testing.T) {
		o := testMQTTDefaultOptions()
		o.MQTT.MaxAckPending = cap
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)

		const cid, topic, sid = "charge-restored", "charge/restored", "charge.restored"
		c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
		oldDur := testReconcileConsDur(t, s, cid, sid)
		c.Close()
		testReconcileDeleteConsumer(t, testMQTTGetGlobalASM(t, s), oldDur)

		s = testReconcileRestart(t, s, o)
		defer testMQTTShutdownServer(s)

		c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
		defer c2.Close()
		testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
		testMQTTFlush(t, c2, nil, r2)

		// No stale charge existed (restored consumers are never charged); the
		// repair charged exactly the replacement.
		newDur := testReconcileConsDur(t, s, cid, sid)
		assertCharges(t, s, cid, newDur, cap)
	})

	t.Run("a failed repair refunds the replacement exactly once", func(t *testing.T) {
		o := testMQTTDefaultOptions()
		o.MQTT.MaxAckPending = cap
		s := testMQTTRunServer(t, o)
		defer testMQTTShutdownServer(s)

		const cid, topic, sid = "charge-undo", "charge/undo", "charge.undo"
		c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
		oldDur := testReconcileConsDur(t, s, cid, sid)
		takeovers := testReconcileCountTakeovers(t, s, cid)
		c.Close()
		testReconcileClientGone(t, s, cid)

		asm := testMQTTGetGlobalASM(t, s)
		testReconcileDeleteConsumer(t, asm, oldDur)

		// Reject the replacement create through the repair-operations seam: the
		// same failure surface as a JetStream rejection, without a JetStream
		// outage bleeding into the rest of the test.
		asm.mu.Lock()
		asm.testResumeReconcilePreCreate = func(sess *mqttSession, deliver string) error {
			return errors.New("simulated consumer create rejection")
		}
		asm.mu.Unlock()
		defer func() {
			asm.mu.Lock()
			asm.testResumeReconcilePreCreate = nil
			asm.mu.Unlock()
		}()

		// The CONNECT is REFUSED: a 3.1.1 connection is closed with no CONNACK.
		testReconcileRefusedConnect(t, o, cid)

		// The undo restored the old (absent) entry UNCHARGED and permanently
		// retired the stale charge: no consumer key is charged and tmaxack is 0 —
		// a double refund would have gone negative and been clamped, so assert
		// the exact map too.
		sess := testMQTTResidentSession(t, s, cid)
		sess.mu.Lock()
		cc := sess.cons[sid]
		charged := len(sess.consCharged)
		tmaxack := sess.tmaxack
		sess.mu.Unlock()
		if cc == nil || cc.Durable != oldDur {
			t.Fatalf("cons[%q] = %+v, want the original (absent) durable %q restored", sid, cc, oldDur)
		}
		if charged != 0 || tmaxack != 0 {
			t.Fatalf("after the undo: consCharged has %d entries, tmaxack = %d; want 0/0", charged, tmaxack)
		}

		// And nothing the phase created survived it.
		ps, _ := testReconcileRecord(t, asm, cid)
		if got := ps.Cons[sid]; got == nil || got.Durable != oldDur {
			t.Fatalf("the record names %+v, want the pre-repair durable %q (nothing may have persisted)", got, oldDur)
		}

		// The next (uninjected) CONNECT repairs and delivers.
		asm.mu.Lock()
		asm.testResumeReconcilePreCreate = nil
		asm.mu.Unlock()
		c3, r3 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
		defer c3.Close()
		testMQTTCheckConnAck(t, r3, mqttConnAckRCConnectionAccepted, true)
		testReconcileExpectNoTakeover(t, takeovers, cid)
		testReconcileQoS1Publish(t, o, topic, []byte("repaired"))
		testReconcileExpectQoS1(t, c3, r3, topic, []byte("repaired"))
	})
}

// ---------------------------------------------------------------------------
// T14 — absent identity: a QoS 1/2 filter with no Cons entry at all
// ---------------------------------------------------------------------------

// A record-restored session whose Subs carries a QoS 1 filter with NO matching
// Cons entry: the phase mints the consumer pre-CONNACK and the repair save
// persists it. Without the minting (M15), the identity created after the
// CONNACK is never persisted — the restore path runs no final subscription
// save — and the next resume starts from nothing again.
func TestMQTTReconcileAbsentIdentityMinted(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "absent-id", "absent/id", "absent.id"
	c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
	oldDur := testReconcileConsDur(t, s, cid, sid)
	c.Close()

	// Doctor the record: keep the subscription, drop its consumer identity (and
	// the consumer itself, so nothing dangles).
	asm := testMQTTGetGlobalASM(t, s)
	ps, _ := testReconcileRecord(t, asm, cid)
	delete(ps.Cons, sid)
	b, err := json.Marshal(ps)
	if err != nil {
		t.Fatalf("marshal doctored record: %v", err)
	}
	if _, err := asm.jsa.storeSessionMsg(asm.domainTk, getHash(cid), 0, b); err != nil {
		t.Fatalf("store doctored record: %v", err)
	}
	testReconcileDeleteConsumer(t, asm, oldDur)

	// Restart so the resume is a pure record restore of the doctored state.
	s = testReconcileRestart(t, s, o)
	defer testMQTTShutdownServer(s)

	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	testMQTTFlush(t, c2, nil, r2)

	// Minted pre-CONNACK and persisted: the readback names it.
	asm = testMQTTGetGlobalASM(t, s)
	mintedDur := testReconcileConsDur(t, s, cid, sid)
	ps2, _ := testReconcileRecord(t, asm, cid)
	if cc := ps2.Cons[sid]; cc == nil || cc.Durable != mintedDur {
		t.Fatalf("the record names %+v for %q, want the minted durable %q", cc, sid, mintedDur)
	}
	if !testReconcileConsumerPresent(t, asm, mintedDur) {
		t.Fatalf("minted durable %q does not exist", mintedDur)
	}

	testReconcileQoS1Publish(t, o, topic, []byte("minted"))
	testReconcileExpectQoS1(t, c2, r2, topic, []byte("minted"))
}

// ---------------------------------------------------------------------------
// T5 — register identity is invariant across the repair
// ---------------------------------------------------------------------------

// A transmitted-unacked QoS 1 delivery holds a register naming (X, N). After X
// is reaped and repaired to Y, deliveries acked through Y push Y's ack floor
// past N — which is exactly the false-Complete precondition a recreation under
// the OLD name would trip (M2): the next resume would read (X, N) against a
// present consumer with AckFloor.Stream >= N, classify Complete, and free an
// identifier the client may still hold. Under the fresh-name rule X stays
// absent forever, so the register classifies Lost and the identifier stays
// reserved.
func TestMQTTReconcileRegisterIdentityInvariant(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "reg-id", "reg/id", "reg.id"
	c, r := testReconcileSubscribe(t, o, cid, topic, 1)
	defer c.Close()
	oldDur := testReconcileConsDur(t, s, cid, sid)

	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "reg-id-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)

	// Burn two identifiers on completed deliveries so the one under test is not
	// what a fresh allocator would mint anyway.
	for _, payload := range []string{"one", "two"} {
		testMQTTPublish(t, pc, pr, 1, false, false, topic, 1, []byte(payload))
		pi := testMQTTCheckPubMsgNoAck(t, c, r, topic, mqttPubQos1, []byte(payload))
		testMQTTSendPIPacket(mqttPacketPubAck, t, c, pi)
		testMQTTFlush(t, c, nil, r)
	}
	// The delivery under test: transmitted, never acked.
	testMQTTPublish(t, pc, pr, 1, false, false, topic, 1, []byte("unacked"))
	heldPI := testMQTTCheckPubMsgNoAck(t, c, r, topic, mqttPubQos1, []byte("unacked"))
	if heldPI <= 1 {
		t.Fatalf("identifier %d is what a fresh allocator would produce; the test would prove nothing", heldPI)
	}
	sess := testMQTTResidentSession(t, s, cid)
	sess.mu.Lock()
	held := sess.pendingPublish[heldPI]
	sess.mu.Unlock()
	if held == nil || held.jsDur != oldDur {
		t.Fatalf("pendingPublish[%d] = %+v, want a delivery on %q", heldPI, held, oldDur)
	}
	// N: the stream sequence the register names.
	regSeq := held.sseq
	takeovers := testReconcileCountTakeovers(t, s, cid)
	c.Close()
	testReconcileClientGone(t, s, cid)

	asm := testMQTTGetGlobalASM(t, s)
	testReconcileDeleteConsumer(t, asm, oldDur)

	// First resume: the register classifies LOST (X absent) and the identifier
	// stays reserved; the filter is repaired to Y.
	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	testMQTTFlush(t, c2, nil, r2)
	newDur := testReconcileConsDur(t, s, cid, sid)
	if newDur == oldDur {
		t.Fatalf("the replacement reused the reaped durable name %q", oldDur)
	}
	// The lost delivery is NOT redelivered (Y is DeliverNew; the payload went
	// with X) — resendPendingRedelivery's NAKs of old-X ack subjects must change
	// nothing on Y.
	testMQTTExpectNothing(t, r2)

	// Drive and ack deliveries through Y until AckFloor.Stream provably passes
	// N, so the false-Complete precondition HOLDS for a same-name mutant.
	for i, payload := range []string{"three", "four", "five"} {
		testMQTTPublish(t, pc, pr, 1, false, false, topic, 1, []byte(payload))
		pi := testMQTTCheckPubMsgNoAck(t, c2, r2, topic, mqttPubQos1, []byte(payload))
		if pi == heldPI {
			t.Fatalf("delivery %d reused the reserved identifier %d", i, heldPI)
		}
		testMQTTSendPIPacket(mqttPacketPubAck, t, c2, pi)
		testMQTTFlush(t, c2, nil, r2)
	}
	checkFor(t, 5*time.Second, 25*time.Millisecond, func() error {
		ci, err := asm.jsa.lookupConsumer(mqttStreamName, newDur)
		if err != nil || ci == nil {
			return fmt.Errorf("lookupConsumer %q: %v", newDur, err)
		}
		if ci.AckFloor.Stream < regSeq {
			return fmt.Errorf("AckFloor.Stream=%d has not passed the register's sequence %d", ci.AckFloor.Stream, regSeq)
		}
		return nil
	})
	c2.Close()
	testReconcileClientGone(t, s, cid)

	// Second resume: the register still names X, X is still absent, so the
	// verdict stays LOST and the identifier stays reserved. A same-name mutant
	// flips it to a false Complete here and frees it.
	c3, r3 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c3.Close()
	testMQTTCheckConnAck(t, r3, mqttConnAckRCConnectionAccepted, true)
	testReconcileExpectNoTakeover(t, takeovers, cid)
	sess = testMQTTResidentSession(t, s, cid)
	sess.mu.Lock()
	_, reserved := sess.pendingPublish[heldPI]
	sess.mu.Unlock()
	if !reserved {
		t.Fatalf("identifier %d was freed; its delivery was lost, not completed", heldPI)
	}
	testMQTTExpectNothing(t, r3)
}

// ---------------------------------------------------------------------------
// T6 — a real inactivity reap, end to end
// ---------------------------------------------------------------------------

// An ENROLLED dependency surviving the client's absence is witnessed by
// TestAdmittedQoS2DependencySurvivesOffline (outbound_w2_inactivity_test.go), which replaced
// TestMQTTReconcileEnrolledSourceSurvivesBrokerThreshold: the broker option that test set was read
// by nothing, so it waited out no timer and admitted no dependency.

// The stream-forced ConsumerLimits.InactiveThreshold variant: the limit reaches
// consumers requesting 0, so the broker's own opt-out does not protect them.
// TestMQTTReconcileStreamForcedThresholdRefusesAdmission: a stream-level
// ConsumerLimits.InactiveThreshold is the unsupported deployment config of
// docs/CONFORMANCE.md's supported-config boundary. Under the issue #107 cutover an
// ordinary QoS 1/2 delivery is admitted through the outbound obligation authority,
// and admission proves the source READY for use first (readyForUse
// -> the stream read). A stream-forced threshold reaches a consumer requesting
// zero, so a started delivery could be reaped out from under the obligation: the
// admission is REFUSED, and the message stays with JetStream rather than going out
// onto a consumer a timer may delete. (This replaces the pre-cutover reap-then-
// repair behaviour, which admitted onto the reapable consumer and re-repaired it.)
func TestMQTTReconcileStreamForcedThresholdRefusesAdmission(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// Impose the limit out of band BEFORE the subscription exists, as an unsupported
	// deployment would.
	boot, bootr := testMQTTConnect(t, &mqttConnInfo{clientID: "sf-boot", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, bootr, mqttConnAckRCConnectionAccepted, false)
	boot.Close()
	asm := testMQTTGetGlobalASM(t, s)
	si, err := asm.jsa.lookupStream(mqttStreamName)
	if err != nil || si == nil {
		t.Fatalf("lookupStream: %v", err)
	}
	cfg := si.Config
	cfg.ConsumerLimits.InactiveThreshold = 300 * time.Millisecond
	if _, err := asm.jsa.updateStream(&cfg); err != nil {
		t.Fatalf("could not impose a consumer inactivity limit on %q: %v", mqttStreamName, err)
	}

	// The refusal is captured so its CAUSE can be read: the stream's limit, found by readiness
	// (readyForUse -> the stream read) BEFORE the physical consumer is looked
	// up. The server substitutes the stream limit into the consumer's effective configuration, so
	// the later consumer-threshold check would refuse too; a refusal for THAT reason means
	// readiness let a stream-imposed timer through and only the snapshot of one consumer caught it.
	l := &captureWarnLogger{warn: make(chan string, 4096)}
	s.SetLogger(l, false, false)

	// The subscription still forms — the source create tolerates the stream limit — but the
	// delivery is refused at ADMISSION and never reaches the client. QoS 2: a register-backed
	// delivery is the one admission readiness decides; an ordinary QoS 1 delivery under the same
	// limit is withheld by its source verdict and never admitted
	// (TestQoS1FastOfferUnderAConsumerInactivityLimitWaitsForItsLift).
	const cid, topic = "sf-reap", "sf/reap"
	c, r := testReconcileSubscribe(t, o, cid, topic, 2)
	defer c.Close()
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "reconcile-pub-" + topic, cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	testMQTTPublish(t, pc, pr, 2, false, false, topic, 1, []byte("stream-forced"))
	testMQTTDisconnectEx(t, pc, nil, false)
	pc.Close()
	testMQTTExpectNothing(t, r)

	var streamRefusals, consumerRefusals int
	// The refusal is logged by the delivery's admission, which can trail the publish under load:
	// wait for the first one, then take everything logged by then.
	first := ""
	deadline := time.After(10 * time.Second)
	for first == "" {
		select {
		case w := <-l.warn:
			if strings.Contains(w, "refusing to admit against") {
				first = w
			}
		case <-deadline:
			t.Fatal("no admission was refused within 10s")
		}
	}
	l.warn <- first
	for drained := false; !drained; {
		select {
		case w := <-l.warn:
			if !strings.Contains(w, "refusing to admit against") {
				continue
			}
			if strings.Contains(w, "the stream imposes a consumer inactivity limit") {
				streamRefusals++
			}
			if strings.Contains(w, "the consumer carries an effective inactivity threshold") {
				consumerRefusals++
			}
		default:
			drained = true
		}
	}
	if streamRefusals == 0 {
		t.Fatal("the admission was not refused for the STREAM's inactivity limit: readiness must " +
			"name the stream limit before any consumer is looked up")
	}
	if consumerRefusals != 0 {
		t.Fatalf("the admission was refused %d time(s) on the consumer's effective threshold: the "+
			"stream limit must be refused by readiness, before the consumer lookup", consumerRefusals)
	}
}

// Subscribe-before-create (M7) and in-place adoption (M11), pinned as ORDERING
// assertions through the repair-operations seam rather than by racing a timer:
// the pre-create hook observes that the flushed delivery subscription already
// exists when createDurableConsumer is about to run, and captures the
// subscription OBJECT so the post-restoration state can be proven to be the
// same object, adopted in place (a processSub re-issue installs a
// new object and fails the pointer assertion).
func TestMQTTReconcileSubscribeBeforeCreateAndInPlaceAdoption(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "order-pin", "order/pin", "order.pin"
	c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
	oldDur := testReconcileConsDur(t, s, cid, sid)
	takeovers := testReconcileCountTakeovers(t, s, cid)
	c.Close()
	testReconcileClientGone(t, s, cid)

	asm := testMQTTGetGlobalASM(t, s)
	testReconcileDeleteConsumer(t, asm, oldDur)

	type observation struct {
		client     *client
		sub        *subscription
		subscribed bool
		closed     bool
		phaseOwned bool
		deliver    string
	}
	var obs atomic.Pointer[observation]
	asm.mu.Lock()
	asm.testResumeReconcilePreCreate = func(sess *mqttSession, deliver string) error {
		sess.mu.Lock()
		cc := sess.c
		sess.mu.Unlock()
		o := &observation{client: cc, deliver: deliver}
		if cc != nil {
			cc.mu.Lock()
			o.sub = cc.subs[deliver]
			cc.mu.Unlock()
			o.subscribed = o.sub != nil
			if o.sub != nil {
				sess.mu.Lock()
				sess.subsMu.Lock()
				if o.sub.mqtt != nil {
					o.closed = o.sub.mqtt.closed
					o.phaseOwned = o.sub.mqtt.phaseOwned
				}
				sess.subsMu.Unlock()
				sess.mu.Unlock()
			}
		}
		obs.Store(o)
		return nil
	}
	asm.mu.Unlock()
	defer func() {
		asm.mu.Lock()
		asm.testResumeReconcilePreCreate = nil
		asm.mu.Unlock()
	}()

	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	testReconcileExpectNoTakeover(t, takeovers, cid)
	testMQTTFlush(t, c2, nil, r2)

	ob := obs.Load()
	if ob == nil {
		t.Fatal("the repair never reached the pre-create seam")
	}
	// M7: at create time, the flushed delivery subscription already exists,
	// closed and phase-owned.
	if !ob.subscribed {
		t.Fatal("createDurableConsumer was about to run with NO delivery subscription installed; the replacement could be reaped in the gap")
	}
	if !ob.closed || !ob.phaseOwned {
		t.Fatalf("the pre-create subscription must be closed (got %v) and phase-owned (got %v)", ob.closed, ob.phaseOwned)
	}

	// Restoration adopted it: delivery works...
	testReconcileQoS1Publish(t, o, topic, []byte("adopted"))
	testReconcileExpectQoS1(t, c2, r2, topic, []byte("adopted"))

	// ...and it is the SAME subscription object, adopted in place (M11).
	ob.client.mu.Lock()
	live := ob.client.subs[ob.deliver]
	ob.client.mu.Unlock()
	if live != ob.sub {
		t.Fatal("restoration re-issued the delivery subscription instead of adopting it in place; interest lapsed in between")
	}
	sess := testMQTTResidentSession(t, s, cid)
	sess.mu.Lock()
	sess.subsMu.Lock()
	closed, owned := live.mqtt.closed, live.mqtt.phaseOwned
	sess.subsMu.Unlock()
	sess.mu.Unlock()
	if closed || owned {
		t.Fatalf("the adopted subscription must be open (closed=%v) and no longer phase-owned (phaseOwned=%v)", closed, owned)
	}
}

// Interest-before-lookup for PRESENT consumers (M14): the reconciliation lookup
// hook sleeps past a stream-forced inactivity threshold before answering
// "present" — an answer computed before the reaper fired. With step 2's order
// (subscribe closed, then look up) the phase's subscription holds interest
// through the sleep, the consumer survives, and the stale "present" is
// harmlessly true. With the lookup first (M14), no interest exists during the
// sleep, the REAL reaper fires, the phase trusts the stale answer, restores a
// dead deliver subject, and the delivery assertion fails — deterministically,
// because the sleep is inside the hook, not a race.
func TestMQTTReconcileInterestHeldBeforeLookup(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	boot, bootr := testMQTTConnect(t, &mqttConnInfo{clientID: "hold-boot", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	testMQTTCheckConnAck(t, bootr, mqttConnAckRCConnectionAccepted, false)
	boot.Close()
	asm := testMQTTGetGlobalASM(t, s)
	si, err := asm.jsa.lookupStream(mqttStreamName)
	if err != nil || si == nil {
		t.Fatalf("lookupStream: %v", err)
	}
	const threshold = 1500 * time.Millisecond
	cfg := si.Config
	cfg.ConsumerLimits.InactiveThreshold = threshold
	if _, err := asm.jsa.updateStream(&cfg); err != nil {
		t.Fatalf("could not impose a consumer inactivity limit on %q: %v", mqttStreamName, err)
	}

	const cid, topic, sid = "hold-lookup", "hold/lookup", "hold.lookup"
	c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
	dur := testReconcileConsDur(t, s, cid, sid)
	takeovers := testReconcileCountTakeovers(t, s, cid)
	c.Close()
	testReconcileClientGone(t, s, cid)

	// The hook: sleep well past the threshold, then answer "present" — the
	// answer a lookup that raced the reaper would have produced.
	asm.mu.Lock()
	asm.testResumeReconcileLookup = func(durables []string) ([]*ConsumerInfo, []bool, error) {
		time.Sleep(threshold + threshold)
		infos := make([]*ConsumerInfo, len(durables))
		oks := make([]bool, len(durables))
		for i, d := range durables {
			infos[i] = &ConsumerInfo{Name: d, Stream: mqttStreamName}
			oks[i] = true
		}
		return infos, oks, nil
	}
	asm.mu.Unlock()
	defer func() {
		asm.mu.Lock()
		asm.testResumeReconcileLookup = nil
		asm.mu.Unlock()
	}()

	// Reconnect immediately, well inside the threshold, so the consumer is
	// still alive when step 2 installs its interest.
	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	testReconcileExpectNoTakeover(t, takeovers, cid)
	testMQTTFlush(t, c2, nil, r2)

	// The phase's interest carried the consumer through the sleep: same durable,
	// still present, still delivering.
	if got := testReconcileConsDur(t, s, cid, sid); got != dur {
		t.Fatalf("the present consumer %q was replaced by %q", dur, got)
	}
	if !testReconcileConsumerPresent(t, asm, dur) {
		t.Fatalf("durable %q was reaped while the phase held its interest", dur)
	}
	// The interest held the consumer through the resume — M14 — so the SAME durable survives.
	// DELIVERY on it, however, is now refused at ADMISSION under the stream-forced threshold
	// (the supported-config boundary, issue #107 step 5): admission proves the source ready for use
	// first, streamInactivitySafe fails, and the message stays with JetStream rather than going
	// out onto a consumer the stream timer could still reap. The M14 ordering keeps the consumer
	// nameable for the eventual supported config; it does not license a delivery onto a reapable
	// one.
	testReconcileQoS1Publish(t, o, topic, []byte("held"))
	testMQTTExpectNothing(t, r2)
}

// ---------------------------------------------------------------------------
// T9 — a re-SUBSCRIBE-adopted drain is repaired at the next CONNECT
// ---------------------------------------------------------------------------

// An UNSUBSCRIBE stages a drain; its durable is deleted out of band; a
// re-SUBSCRIBE adopts the drain and inherits a dead entry (today-behavior, a
// stated residual). The next CONNECT's phase verifies the adopted entry, finds
// it absent, and repairs it — while recoverDrains keeps owning drain-side loss
// reporting for a drain the phase never touched (its sid is not in subs, so it
// is not collected).
func TestMQTTReconcileAdoptedDrainRepairedAtNextConnect(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	// Comfortably longer than the whole test. Both drains hold a started, unacked delivery,
	// and an AckWait that ran out before the out-of-band deletes would have JetStream
	// redeliver it through its drain: a correct DUP delivery that the dead-entry check
	// below would read as a delivery on the adopted entry.
	o.MQTT.AckWait = 30 * time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid = "drain-t9"
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, c, r, []*mqttFilter{{filter: "t9/a", qos: 1}, {filter: "t9/b", qos: 1}}, []byte{1, 1})
	testMQTTFlush(t, c, nil, r)
	durA := testReconcileConsDur(t, s, cid, "t9.a")
	durB := testReconcileConsDur(t, s, cid, "t9.b")

	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "drain-t9-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer pc.Close()
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)

	// A started (transmitted, unacked) delivery on each filter, so both
	// UNSUBSCRIBEs stage drains.
	testMQTTPublish(t, pc, pr, 1, false, false, "t9/a", 1, []byte("started-a"))
	testMQTTCheckPubMsgNoAck(t, c, r, "t9/a", mqttPubQos1, []byte("started-a"))
	testMQTTPublish(t, pc, pr, 1, false, false, "t9/b", 1, []byte("started-b"))
	testMQTTCheckPubMsgNoAck(t, c, r, "t9/b", mqttPubQos1, []byte("started-b"))
	testMQTTUnsub(t, 2, c, r, []*mqttFilter{{filter: "t9/a"}, {filter: "t9/b"}})

	sess := testMQTTResidentSession(t, s, cid)
	sess.mu.Lock()
	_, drainA := sess.drains["t9.a"]
	_, drainB := sess.drains["t9.b"]
	sess.mu.Unlock()
	if !drainA || !drainB {
		t.Fatalf("expected staged drains for both filters (a=%v b=%v)", drainA, drainB)
	}

	// Both drained durables are deleted out of band (the reap).
	asm := testMQTTGetGlobalASM(t, s)
	testReconcileDeleteConsumer(t, asm, durA)
	testReconcileDeleteConsumer(t, asm, durB)

	// The re-SUBSCRIBE adopts filter a's drain: the entry is back in cons,
	// naming the dead durable — and delivery is dead, as documented.
	testMQTTSub(t, 3, c, r, []*mqttFilter{{filter: "t9/a", qos: 1}}, []byte{1})
	testMQTTFlush(t, c, nil, r)
	if got := testReconcileConsDur(t, s, cid, "t9.a"); got != durA {
		t.Fatalf("the adopted entry names %q, want the drained durable %q", got, durA)
	}
	testMQTTPublish(t, pc, pr, 1, false, false, "t9/a", 2, []byte("dead-entry"))
	testMQTTExpectNothing(t, r)
	takeovers := testReconcileCountTakeovers(t, s, cid)
	c.Close()
	testReconcileClientGone(t, s, cid)

	// The next CONNECT repairs the adopted entry...
	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	testReconcileExpectNoTakeover(t, takeovers, cid)
	testMQTTFlush(t, c2, nil, r2)
	newDurA := testReconcileConsDur(t, s, cid, "t9.a")
	if newDurA == durA {
		t.Fatalf("the adopted entry was not repaired under a fresh name (still %q)", durA)
	}
	testReconcileQoS1Publish(t, o, "t9/a", []byte("repaired"))
	testReconcileExpectQoS1(t, c2, r2, "t9/a", []byte("repaired"))

	// ...and filter b's untouched drain was resolved by recoverDrains, which
	// reported its claims LOST (consumer gone, no PUBREL owed) and dropped it —
	// the phase never collected it (its filter is not in subs).
	sess = testMQTTResidentSession(t, s, cid)
	sess.mu.Lock()
	_, drainBStill := sess.drains["t9.b"]
	_, consB := sess.cons["t9.b"]
	sess.mu.Unlock()
	if drainBStill {
		t.Fatal("recoverDrains did not resolve the lost drain; the phase must not have interfered")
	}
	if consB {
		t.Fatalf("the un-resubscribed drained filter t9.b must not have a consumer entry (durB=%q)", durB)
	}
}

// ---------------------------------------------------------------------------
// T10 — the reap gap is not replayed
// ---------------------------------------------------------------------------

// Messages retained by an OVERLAPPING consumer during the reap gap are not
// replayed to the repaired subscription: the replacement is DeliverNew, and no
// cursor proves what the reaped consumer was owed. This documents the
// delivery-start policy (a stated residual), it does not fix it.
func TestMQTTReconcileReapGapNotReplayed(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "gap-a", "gap/t", "gap.t"
	c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
	oldDur := testReconcileConsDur(t, s, cid, sid)
	takeovers := testReconcileCountTakeovers(t, s, cid)
	c.Close()
	testReconcileClientGone(t, s, cid)

	// The overlap: another persistent subscriber holds interest in the same
	// subject, so the gap message is retained by ITS consumer.
	cb, rb := testReconcileSubscribe(t, o, "gap-b", topic, 1)
	defer cb.Close()

	asm := testMQTTGetGlobalASM(t, s)
	testReconcileDeleteConsumer(t, asm, oldDur)

	// Published INSIDE the gap: only the overlapping consumer holds it.
	testReconcileQoS1Publish(t, o, topic, []byte("gap-message"))
	testReconcileExpectQoS1(t, cb, rb, topic, []byte("gap-message"))

	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	testReconcileExpectNoTakeover(t, takeovers, cid)

	// The gap message is NOT replayed to the repaired subscription...
	testMQTTExpectNothing(t, r2)

	// ...but everything from the repair on flows normally, to both.
	testReconcileQoS1Publish(t, o, topic, []byte("after-gap"))
	testReconcileExpectQoS1(t, c2, r2, topic, []byte("after-gap"))
	testReconcileExpectQoS1(t, cb, rb, topic, []byte("after-gap"))
}

// ---------------------------------------------------------------------------
// Failure-injection scaffolding
// ---------------------------------------------------------------------------

// testReconcileIsRepairSave reports whether the save ABOUT to run for sess is
// the reconciliation phase's repair save: the accept save runs before the phase
// replaces anything, so the in-memory cons entry for sid still names oldDur
// there — and no longer does at the repair save.
func testReconcileIsRepairSave(sess *mqttSession, sid, oldDur string) bool {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	cc := sess.cons[sid]
	return cc != nil && cc.Durable != oldDur
}

// testReconcileRawConnect dials and writes a persistent-session 3.1.1 CONNECT
// without reading anything back, so the test can make assertions about what is
// (not) on the wire before the broker answers.
func testReconcileRawConnect(t testing.TB, o *Options, cid string) net.Conn {
	t.Helper()
	addr := net.JoinHostPort(o.MQTT.Host, fmt.Sprintf("%d", o.MQTT.Port))
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if _, err := testMQTTWrite(c, mqttCreateConnectProto(&mqttConnInfo{clientID: cid, cleanSess: false})); err != nil {
		t.Fatalf("write CONNECT: %v", err)
	}
	return c
}

// testReconcileReadConnAck reads the (delayed) CONNACK off a raw connection.
func testReconcileReadConnAck(t testing.TB, c net.Conn, sessp bool) *mqttReader {
	t.Helper()
	buf, err := testMQTTRead(c)
	if err != nil {
		t.Fatalf("read CONNACK: %v", err)
	}
	r := &mqttReader{reader: c}
	r.reset(buf)
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, sessp)
	return r
}

// testReconcileClientGone waits until the server-side client for cid has been
// torn down — the readLoop runs mqttHandleClosedClient BEFORE closeConnection
// deregisters the client, so "gone from s.clients" fences the close
// bookkeeping the assertions are about.
//
// It is also what makes the next CONNECT for cid a RESUME. A client-side Close
// is a FIN the broker has not necessarily read: a CONNECT processed first finds
// the old connection still attached and takes it over [MQTT-3.1.4-2], which is
// a different path from the detached resume these tests exercise, and which
// jails cid for mqttSessJailDur — a further CONNECT inside that window, before
// the taker's own teardown clears the entry, is closed with no CONNACK.
func testReconcileClientGone(t testing.TB, s *Server, cid string) {
	t.Helper()
	checkFor(t, 5*time.Second, 15*time.Millisecond, func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, c := range s.clients {
			c.mu.Lock()
			match := c.isMqtt() && c.mqtt.cid == cid
			c.mu.Unlock()
			if match {
				return fmt.Errorf("client %q is still registered", cid)
			}
		}
		return nil
	})
}

// testReconcileCountTakeovers counts the CONNECTs on s that took over a
// still-attached connection for cid. A test whose reconnects are meant to be
// resumes asserts the count is zero with testReconcileExpectNoTakeover, so a
// missing close fence fails as the false premise it is rather than as a jailed
// CONNECT much later. The seam is instance-scoped, so install it again after a
// restart. The hook only counts: Shutdown can return before the lifecycle
// ends, and a callback that ran after the test must not touch it.
func testReconcileCountTakeovers(t testing.TB, s *Server, cid string) *atomic.Int32 {
	t.Helper()
	n := new(atomic.Int32)
	testMQTTSetTakeoverDiscardSeam(testMQTTGetGlobalASM(t, s), func(clientID string) {
		if clientID == cid {
			n.Add(1)
		}
	})
	return n
}

// testReconcileExpectNoTakeover fails the test if any CONNECT for cid was a
// takeover. Call it after the last CONNACK for cid has been read: the seam runs
// inside CONNECT processing, before the CONNACK, so the count is final there.
func testReconcileExpectNoTakeover(t testing.TB, takeovers *atomic.Int32, cid string) {
	t.Helper()
	if n := takeovers.Load(); n != 0 {
		t.Fatalf("%d CONNECT(s) for %q took over a still-attached connection; the reconnect under test was meant to be a resume", n, cid)
	}
}

// ---------------------------------------------------------------------------
// T7 — nothing on the wire before the repair save is confirmed
// ---------------------------------------------------------------------------

// Park the REPAIR save; while it is parked, a message is stored for the
// repaired filter. NOTHING may be on the wire — not the delivery (the
// replacement's subscription is closed: M6) and not the CONNACK itself (the
// save precedes it). Released, the CONNACK arrives and AckWait redelivers the
// gated message with its packet identifier.
func TestMQTTReconcileNothingBeforeConnAck(t *testing.T) {
	o := testMQTTDefaultOptions()
	// Longer than the parked window below: a delivery waiting on the restore verdict
	// still holds a JetStream delivery attempt, so an AckWait shorter than the
	// park would have the message re-pushed and delivered a second time with DUP
	// — legal, but it would blur what this test is asserting.
	o.MQTT.AckWait = 10 * time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "park7", "park/7", "park.7"
	c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
	oldDur := testReconcileConsDur(t, s, cid, sid)
	takeovers := testReconcileCountTakeovers(t, s, cid)
	c.Close()
	testReconcileClientGone(t, s, cid)
	testReconcileDeleteConsumer(t, testMQTTGetGlobalASM(t, s), oldDur)

	parked := make(chan struct{})
	release := make(chan struct{})
	var parkOnce, releaseOnce sync.Once
	unpark := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unpark) // a Fatal between park and release must not wedge the readLoop
	restoreHook := setMQTTTestSessSaveHook(func(sess *mqttSession) error {
		if sess.id != cid || !testReconcileIsRepairSave(sess, sid, oldDur) {
			return nil
		}
		parkOnce.Do(func() {
			close(parked)
			<-release
		})
		return nil
	})
	defer restoreHook()

	conn := testReconcileRawConnect(t, o, cid)
	defer conn.Close()
	select {
	case <-parked:
	case <-time.After(10 * time.Second):
		t.Fatal("the repair save was never reached")
	}

	// Stored while the save is parked: the replacement consumer exists and its
	// closed subscription holds the interest, so the message is retained and
	// pushed — and gated.
	testReconcileQoS1Publish(t, o, topic, []byte("while-parked"))

	// NO wire output at all while parked: no CONNACK, no delivery.
	if err := conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond)); err != nil {
		t.Fatalf("arming the read deadline: %v", err)
	}
	var buf [64]byte
	if n, rerr := conn.Read(buf[:]); rerr == nil {
		t.Fatalf("read %d bytes before the repair save was confirmed: %v", n, buf[:n])
	} else if ne, ok := rerr.(net.Error); !ok || !ne.Timeout() {
		t.Fatalf("the connection failed while parked: %v", rerr)
	}
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		t.Fatalf("clearing the read deadline: %v", err)
	}

	unpark()
	r := testReconcileReadConnAck(t, conn, true)
	testReconcileExpectNoTakeover(t, takeovers, cid)
	// The delivery pushed while the save was parked WAITED on the restore verdict, so it
	// arrives now rather than after AckWait, and (never transmitted before) at DUP = 0.
	pi := testMQTTCheckPubMsgNoAck(t, conn, r, topic, mqttPubQos1, []byte("while-parked"))
	if pi == 0 {
		t.Fatal("delivery carried no packet identifier")
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, conn, pi)
	testMQTTFlush(t, conn, nil, r)
}

// ---------------------------------------------------------------------------
// T8 — a foreign write between the accept save and the repair save (10071)
// ---------------------------------------------------------------------------

// A foreign write lands on the session record between the accept save and the
// repair save; the repair save CAS-rejects with 10071 (the single-writer
// check), the session is disposed, and the CONNECT is refused — with a v5
// failure CONNACK carrying the reason, and no DISCONNECT.
//
// "Takeover" is deliberately NOT the word for what this fixture stages. It changes
// only Origin and keeps our WID and PWID, so nothing establishes a successor: it is
// the DisposingNonForked case, and the refusal says only that ownership could not be
// confirmed. Reading a 10071 as proof another broker owns the record is the inference
// issue #86 exists to fix.
//
// M9 is pinned by IMMEDIATE-state assertions on a finite-expiry session, not by
// the reconnect (a bare-removeSession mutant's next reconnect also succeeds by
// reloading the record): after the refusal, ordinary close bookkeeping must
// have been suppressed for the conceded session — no expiry timer of its own, no
// disconnect save on top of the foreign record, and the client detached. The mutant
// runs that bookkeeping and produces exactly those. The refused CONNECT's gate
// release does start ONE record read (issue #234): it is the only timer minted, and
// it settles on the foreign record without writing.
//
// The phase's replacement consumer is LIVE and decided by nobody: the disposing arm
// hands nothing to retirement, because the record is not this object's. The orphan
// sweep must leave it alone (it deletes only a RETIRED name, issue #107 §5.1 point 5), and
// what reclaims it is the next ACCEPTED tenure's settlement, which finds it provisioned
// under another tenure and named by nothing and decides it tenure-superseded. So its
// reclamation depends on a successor being accepted, not on any sweep.
func TestMQTTReconcileForeignWriteDuringPhase(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "t8-steal", "t8/steal", "t8.steal"
	hash := getHash(cid)

	// A v5 session with a FINITE expiry, so the mutant's close bookkeeping has
	// observable products (a timer, a disconnect save).
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: true,
		props: mqttV5ConnPropsSessionExpiry(300)}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	if sp, reason, _ := testMQTTReadConnAckV5(t, r); reason != mqttReasonSuccess || sp {
		t.Fatalf("v5 CONNACK: sp=%v reason=%x", sp, reason)
	}
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: topic, opts: 1}})
	testMQTTFlush(t, c, nil, r)
	oldDur := testReconcileConsDur(t, s, cid, sid)
	sessObj := testMQTTResidentSession(t, s, cid)
	c.Close()
	testReconcileClientGone(t, s, cid)

	asm := testMQTTGetGlobalASM(t, s)
	testReconcileDeleteConsumer(t, asm, oldDur)
	// Every expiry timer minted from here on is counted, and the client's first callback is
	// parked at its start, so an install cannot hide behind a callback that already settled.
	exits := testWatchExpiryExits(t)
	fireParked, fireRelease := exits.parkFirstStart(t, hash)
	asm.mu.RLock()
	baseline := asm.expiryTokens
	asm.mu.RUnlock()

	// Interleave the foreign write from INSIDE the save seam, immediately
	// before the repair save issues its CAS — the exact window under test. The
	// write goes through the plain message store, not storeSessionMsg, so no
	// session-persist notification can evict the session before the CAS itself
	// decides. t.Errorf (never Fatalf) off the test goroutine.
	var bumpSeq atomic.Uint64
	var bumpOnce sync.Once
	restoreHook := setMQTTTestSessSaveHook(func(sess *mqttSession) error {
		if sess.id != cid || !testReconcileIsRepairSave(sess, sid, oldDur) {
			return nil
		}
		bumpOnce.Do(func() {
			smsg, err := asm.jsa.loadSessionMsg(asm.domainTk, hash)
			if err != nil {
				t.Errorf("load record for the foreign bump: %v", err)
				return
			}
			ps := &mqttPersistedSession{}
			if err := json.Unmarshal(smsg.Data, ps); err != nil {
				t.Errorf("unmarshal record for the foreign bump: %v", err)
				return
			}
			ps.Origin = "elsewhere"
			b, _ := json.Marshal(ps)
			resp, err := asm.jsa.storeMsg(mqttSessStreamSubjectPrefix+asm.domainTk+hash, -1, b)
			if err != nil {
				t.Errorf("store the foreign bump: %v", err)
				return
			}
			bumpSeq.Store(resp.Sequence)
		})
		return nil
	})
	defer restoreHook()

	// The reconnect is REFUSED: a failure CONNACK, no DISCONNECT, connection closed.
	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: false,
		props: mqttV5ConnPropsSessionExpiry(300)}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	// The reconciliation refusals used to write NO PACKET AT ALL, and this fixture pinned
	// that. The pre-CONNACK-signal item replaced it: a v5 refusal now says WHY. This helper
	// asserts strictly more than the bare close did — a failure reason AND Session Present 0
	// AND the close — so what the fixture is really about is unchanged.
	testMQTTExpectRefusalThenDisconnect(t, c2, r2)
	if bumpSeq.Load() == 0 {
		t.Fatal("the foreign bump never landed; the test proved nothing")
	}
	testReconcileClientGone(t, s, cid)

	// Immediate state (M9): the stolen session is evicted and detached, no
	// expiry timer was armed against it, and the foreign record is untouched —
	// close bookkeeping for it was suppressed, not merely late.
	for limit := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		asm.mu.RLock()
		_, held := asm.sessLocked[cid]
		asm.mu.RUnlock()
		if !held {
			break
		}
		if time.Now().After(limit) {
			t.Fatal("the refused CONNECT never released the client-ID gate")
		}
	}
	asm.mu.RLock()
	_, resident := asm.sessions[cid]
	entry, timer := asm.pendingExpiries[hash]
	minted := asm.expiryTokens - baseline
	asm.mu.RUnlock()
	if resident {
		t.Fatal("the stolen session is still mapped")
	}
	// Exactly one timer was minted since the refused CONNECT began, and it is the one its gate
	// release installed, parked at its start: none was armed against the stolen session.
	if minted != 1 || !timer {
		t.Fatalf("an expiry timer was armed against the stolen session: %d minted, installed=%v", minted, timer)
	}
	select {
	case <-fireParked:
	case <-time.After(10 * time.Second):
		t.Fatal("the release's record read never started")
	}
	if _, ok := exits.firstEntry(hash, entry.token); !ok {
		t.Fatalf("the installed token %d is not the parked release read", entry.token)
	}
	fireRelease()
	exits.mustExit(t, hash, entry.token)
	asm.mu.RLock()
	_, timer = asm.pendingExpiries[hash]
	asm.mu.RUnlock()
	if timer {
		t.Fatal("the release's read of the foreign record left an expiry timer armed")
	}
	sessObj.mu.Lock()
	bound := sessObj.c != nil
	replacementDur := ""
	if cc := sessObj.cons[sid]; cc != nil {
		replacementDur = cc.Durable
	}
	sessObj.mu.Unlock()
	if bound {
		t.Fatal("the stolen session is still bound to the refused client")
	}
	smsg, err := asm.jsa.loadSessionMsg(asm.domainTk, hash)
	if err != nil {
		t.Fatalf("re-read the record: %v", err)
	}
	if smsg.Sequence != bumpSeq.Load() {
		t.Fatalf("the record moved after the foreign bump (seq %d -> %d): local close bookkeeping wrote on a stolen session", bumpSeq.Load(), smsg.Sequence)
	}

	// The phase's replacement consumer is referenced by no record and no live
	// session, but its name is LIVE: nothing decided it. The orphan sweep must
	// withhold it, whatever its age.
	if replacementDur == "" || replacementDur == oldDur {
		t.Fatalf("expected the phase to have minted a replacement (got %q)", replacementDur)
	}
	origGrace := mqttOrphanSweepGrace.Get()
	mqttOrphanSweepGrace.Set(-time.Second)
	defer func() { mqttOrphanSweepGrace.Set(origGrace) }()
	asm.sweepOrphanedConsumers(s)
	if !testReconcileConsumerPresent(t, asm, replacementDur) {
		t.Fatalf("the orphan sweep deleted %q although its name was never retired", replacementDur)
	}
	own, _, oerr := asm.jsa.loadNameOwnershipPhysical(asm.sessStreamEpoch, mqttOwnedStreamMsgs, replacementDur)
	if oerr != nil || own == nil || own.State != mqttNameOwnLive {
		t.Fatalf("the undecided replacement %q must stay LIVE through the sweep: ownership %+v, err %v",
			replacementDur, own, oerr)
	}
	replacementGen, replacementInc := own.OwnerGen, own.OwnerInc

	// The next reconnect loads the (foreign) record fresh and succeeds.
	restoreHook()
	c3, r3 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: false,
		props: mqttV5ConnPropsSessionExpiry(300)}, o.MQTT.Host, o.MQTT.Port)
	defer c3.Close()
	if sp, reason, _ := testMQTTReadConnAckV5(t, r3); reason != mqttReasonSuccess || !sp {
		t.Fatalf("reconnect after the takeover: sp=%v reason=%x", sp, reason)
	}
	testReconcileQoS1Publish(t, o, topic, []byte("fresh"))
	qos, pi := testMQTTReadPublishV5(t, r3, topic, []byte("fresh"))
	if qos != 1 || pi == 0 {
		t.Fatalf("delivery qos=%d pi=%d, want a QoS 1 delivery with a packet identifier", qos, pi)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, c3, pi)
	testMQTTFlush(t, c3, nil, r3)

	// The accepted successor's settlement decides the stranded replacement — the same
	// incarnation the sweep withheld — tenure-superseded, and the retirement owner retires
	// its name and deletes it.
	checkFor(t, 10*time.Second, 50*time.Millisecond, func() error {
		res, _, rerr := asm.jsa.loadOutboundResource(cid, asm.sessStreamEpoch, replacementGen, replacementInc)
		if rerr != nil || res == nil {
			return fmt.Errorf("the replacement's resource could not be read: %v", rerr)
		}
		if res.Disposal == nil || res.Disposal.Reason != mqttDisposalTenureSuperseded {
			return fmt.Errorf("the replacement %q is not decided tenure-superseded: %+v", replacementDur, res.Disposal)
		}
		own, _, oerr := asm.jsa.loadNameOwnershipPhysical(asm.sessStreamEpoch, mqttOwnedStreamMsgs, replacementDur)
		if oerr != nil || own == nil || own.State != mqttNameOwnRetired || own.OwnerInc != replacementInc {
			return fmt.Errorf("the replacement's name is not retired for its incarnation: %+v, err %v", own, oerr)
		}
		if testReconcileConsumerPresent(t, asm, replacementDur) {
			return fmt.Errorf("the retired replacement %q still exists", replacementDur)
		}
		return nil
	})
}

// The 10164 variant: clustered contention is a rejection, never a verdict. The
// injection sits BELOW save()'s formatting boundary (a suppressed store plus a
// one-shot result rewrite producing the production-shaped *ApiError), because
// an error injected above it would bypass exactly the classification under
// test. The oracle REQUIRES the retry: the SAME CONNECT must re-read, re-issue
// the identical write, and send its CONNACK — with exactly one new record
// message (same base), and the landed sequence adopted.
//
// M13 (10164 -> foreign without the re-read) foreign-disposes the session and
// the CONNACK never comes; M17 (10164 -> local-definite without the retry)
// refuses the CONNECT — both fail the same-CONNECT-succeeds assertion.
func TestMQTTReconcileContendedRepairSaveRetries(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "t8-10164", "t8/contend", "t8.contend"
	c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
	oldDur := testReconcileConsDur(t, s, cid, sid)
	takeovers := testReconcileCountTakeovers(t, s, cid)
	c.Close()
	testReconcileClientGone(t, s, cid)
	asm := testMQTTGetGlobalASM(t, s)
	testReconcileDeleteConsumer(t, asm, oldDur)

	// Arm at the save seam, rewrite at the store-result seam. The suppressed
	// attempt never reaches the stream (the record is genuinely unchanged) and
	// surfaces as a production-shaped 10164; the retry then goes through the
	// same seams, observed and untouched.
	var mu sync.Mutex
	var armed, rewritten bool
	var storeSeqs []uint64
	var repairBases []uint64
	restoreSave := setMQTTTestSessSaveHook(func(sess *mqttSession) error {
		if sess.id != cid || !testReconcileIsRepairSave(sess, sid, oldDur) {
			return nil
		}
		mu.Lock()
		repairBases = append(repairBases, sess.seq)
		if !armed {
			armed = true
			mqttTestSessStoreSuppressV.Store(true)
		}
		mu.Unlock()
		return nil
	})
	defer restoreSave()
	restoreResult := setMQTTTestSessStoreResultHook(func(sess *mqttSession, resp *JSPubAckResponse, err error) (*JSPubAckResponse, error) {
		if sess.id != cid {
			return resp, err
		}
		mu.Lock()
		defer mu.Unlock()
		if armed && !rewritten {
			rewritten = true
			mqttTestSessStoreSuppressV.Store(false)
			return nil, ApiErrors[JSStreamWrongLastSequenceConstantErr]
		}
		if resp != nil {
			storeSeqs = append(storeSeqs, resp.Sequence)
		}
		return resp, err
	})
	defer restoreResult()
	defer mqttTestSessStoreSuppressV.Store(false)
	// The CONNECT's accept save IS its acceptance batch (issue #133), which commits through the
	// authority transition rather than storeSessionMsg, so the store-result hook above never
	// sees it — it sees only the repair save. Its landed record sequence is observed on the
	// acceptance store seam instead (the ACKED phase carries the session record's
	// sequence), so the two writes this test counts — the accept and the one repair — are both
	// captured and their consecutiveness still proves the suppressed attempt stored nothing.
	recSubj := mqttSessSubject(asm.domainTk, getHash(cid))
	restoreObs := asm.jsa.setAcceptStoreObserver(func(obs mqttAcceptStoreObs) error {
		if obs.Phase != mqttAcceptStoreAcked || obs.RecSubj != recSubj {
			return nil
		}
		mu.Lock()
		storeSeqs = append(storeSeqs, obs.Seq)
		mu.Unlock()
		return nil
	})
	defer restoreObs()

	// The SAME CONNECT succeeds.
	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	testReconcileExpectNoTakeover(t, takeovers, cid)
	testMQTTFlush(t, c2, nil, r2)

	mu.Lock()
	sawRewrite := rewritten
	seqs := append([]uint64(nil), storeSeqs...)
	bases := append([]uint64(nil), repairBases...)
	mu.Unlock()
	if !sawRewrite {
		t.Fatal("the 10164 injection never fired; the test proved nothing")
	}
	// Exactly two record writes landed for this session across the CONNECT: the
	// accept save and the ONE retried repair save. The suppressed attempt stored
	// nothing: the repair was composed ONCE, conditioned on the accept save's own
	// sequence, and its retry re-sent that frozen write, which landed, so the record
	// subject's last sequence was still the accept save's when it did. The stream
	// sequences are no longer consecutive, since the in-flight records share
	// $MQTT_sess and the CONNECT's authority transitions interleave, so the proof is
	// the landed write's expectation rather than adjacency.
	if len(seqs) != 2 {
		t.Fatalf("observed %d landed record writes (%v), want the accept save and exactly one repair save", len(seqs), seqs)
	}
	if len(bases) != 1 || bases[0] != seqs[0] {
		t.Fatalf("the landed repair save was conditioned on %v, want the accept save's sequence %d: "+
			"something else wrote the record in between", bases, seqs[0])
	}
	// The retried write's sequence was adopted, and the record it stored names
	// the replacement.
	sess := testMQTTResidentSession(t, s, cid)
	sess.mu.Lock()
	adopted := sess.seq
	newDur := sess.cons[sid].Durable
	sess.mu.Unlock()
	if adopted != seqs[1] {
		t.Fatalf("sess.seq = %d, want the landed repair-save sequence %d", adopted, seqs[1])
	}
	ps, recSeq := testReconcileRecord(t, asm, cid)
	if recSeq != seqs[1] {
		t.Fatalf("record head at %d, want %d", recSeq, seqs[1])
	}
	if cc := ps.Cons[sid]; cc == nil || cc.Durable != newDur || newDur == oldDur {
		t.Fatalf("the retried repair save stored %+v, want the fresh durable %q", cc, newDur)
	}

	testReconcileQoS1Publish(t, o, topic, []byte("contended"))
	testReconcileExpectQoS1(t, c2, r2, topic, []byte("contended"))
}

// ---------------------------------------------------------------------------
// T11 — an indeterminate verification refuses the CONNECT
// ---------------------------------------------------------------------------

// A batch verification outage fails CLOSED: the CONNECT is refused with no
// packet, NO repair state lands anywhere (record, consumers, charges), and the
// next uninjected reconnect resumes and repairs normally. M10 (treat
// unresolved durables as present and continue) sends a CONNACK here instead.
func TestMQTTReconcileIndeterminateRefusesConnect(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "t11-outage", "t11/outage", "t11.outage"
	c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
	oldDur := testReconcileConsDur(t, s, cid, sid)
	sess := testMQTTResidentSession(t, s, cid)
	sess.mu.Lock()
	wantCharged := make(map[string]int, len(sess.consCharged))
	for k, v := range sess.consCharged {
		wantCharged[k] = v
	}
	wantTmaxack := sess.tmaxack
	sess.mu.Unlock()
	takeovers := testReconcileCountTakeovers(t, s, cid)
	c.Close()
	testReconcileClientGone(t, s, cid)

	asm := testMQTTGetGlobalASM(t, s)
	// The durable is gone AND unverifiable: exactly the state in which a repair
	// would be wrong (it may exist) and a resume would be wrong (it may not).
	testReconcileDeleteConsumer(t, asm, oldDur)
	asm.mu.Lock()
	asm.testResumeReconcileLookup = func(durables []string) ([]*ConsumerInfo, []bool, error) {
		return nil, nil, errors.New("simulated verification outage")
	}
	asm.mu.Unlock()
	defer func() {
		asm.mu.Lock()
		asm.testResumeReconcileLookup = nil
		asm.mu.Unlock()
	}()

	_, recSeqBefore := testReconcileRecord(t, asm, cid)
	testReconcileRefusedConnect(t, o, cid)
	testReconcileClientGone(t, s, cid)

	// No repair state landed: the record advanced only by the legitimate accept
	// save and still names the old durable; no consumer exists; no charge moved.
	ps, recSeqAfter := testReconcileRecord(t, asm, cid)
	if cc := ps.Cons[sid]; cc == nil || cc.Durable != oldDur {
		t.Fatalf("the record names %+v, want the unverifiable durable %q untouched", cc, oldDur)
	}
	// Exactly one write: the accept save. The CONNECT's requested lifetime is
	// applied only at the grant point, which a refused resume never reaches, so
	// there is nothing else to write and nothing to put back.
	//
	// The CONNECT's accept save IS its acceptance batch (issue #133): the authority
	// carrying the acceptance, then the session record, one atomic batch on consecutive
	// sequences. So the record standing now is the accept save exactly when the message
	// right below it is the client's authority. Raw stream distance does not count record
	// writes: the in-flight records share $MQTT_sess and the CONNECT's other authority
	// transitions land beside the batch.
	below, err := asm.jsa.loadMsg(mqttSessStreamName, recSeqAfter-1)
	if err != nil {
		t.Fatalf("read the message below the record at %d: %v", recSeqAfter, err)
	}
	if recSeqAfter <= recSeqBefore || below.Subject != mqttOutboundAuthoritySubject(getHash(cid)) {
		t.Fatalf("record advanced %d -> %d over %q; want the accept save only, committed with its authority",
			recSeqBefore, recSeqAfter, below.Subject)
	}
	if ps.ExpiryInterval != mqttSessionNeverExpire || ps.Clean {
		t.Fatalf("the restored record carries ExpiryInterval=%d Clean=%v, want the session's own persistent lifetime",
			ps.ExpiryInterval, ps.Clean)
	}
	consumers, err := asm.jsa.consumerList(mqttStreamName)
	if err != nil {
		t.Fatalf("consumerList: %v", err)
	}
	if len(consumers) != 0 {
		t.Fatalf("%d consumers exist after the refusal; the phase must not have created any", len(consumers))
	}
	sess.mu.Lock()
	gotTmaxack := sess.tmaxack
	sameCharges := len(sess.consCharged) == len(wantCharged)
	for k, v := range wantCharged {
		if sess.consCharged[k] != v {
			sameCharges = false
		}
	}
	sess.mu.Unlock()
	if !sameCharges || gotTmaxack != wantTmaxack {
		t.Fatalf("charges moved on a refused CONNECT (tmaxack %d, want %d)", gotTmaxack, wantTmaxack)
	}

	// The next (uninjected) reconnect repairs and delivers.
	asm.mu.Lock()
	asm.testResumeReconcileLookup = nil
	asm.mu.Unlock()
	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	testReconcileExpectNoTakeover(t, takeovers, cid)
	testReconcileQoS1Publish(t, o, topic, []byte("recovered"))
	testReconcileExpectQoS1(t, c2, r2, topic, []byte("recovered"))
}

// ---------------------------------------------------------------------------
// T12 — repair-save ambiguity, both outcomes
// ---------------------------------------------------------------------------

// LANDED, response lost: the store went through and the result was rewritten to
// an unclassifiable error. The CONNECT is refused; the kept state and the
// pending-write identity let the next reconnect's readback classify the write
// as OURS, keep the replacement the record names, verify it present, and
// deliver.
func TestMQTTReconcileAmbiguousRepairSaveLanded(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "t12-landed", "t12/landed", "t12.landed"
	c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
	oldDur := testReconcileConsDur(t, s, cid, sid)
	takeovers := testReconcileCountTakeovers(t, s, cid)
	c.Close()
	testReconcileClientGone(t, s, cid)
	asm := testMQTTGetGlobalASM(t, s)
	testReconcileDeleteConsumer(t, asm, oldDur)

	var mu sync.Mutex
	var lostOnce bool
	restoreResult := setMQTTTestSessStoreResultHook(func(sess *mqttSession, resp *JSPubAckResponse, err error) (*JSPubAckResponse, error) {
		if sess.id != cid || err != nil || resp == nil || !testReconcileIsRepairSave(sess, sid, oldDur) {
			return resp, err
		}
		mu.Lock()
		defer mu.Unlock()
		if lostOnce {
			return resp, err
		}
		lostOnce = true
		return nil, errors.New("simulated lost store response")
	})
	defer restoreResult()

	testReconcileRefusedConnect(t, o, cid)
	testReconcileClientGone(t, s, cid)
	mu.Lock()
	fired := lostOnce
	mu.Unlock()
	if !fired {
		t.Fatal("the lost-response injection never fired; the test proved nothing")
	}

	// The state was KEPT (the write may have landed — here it did): the session
	// still names the replacement, unresolved until a readback.
	sess := testMQTTResidentSession(t, s, cid)
	sess.mu.Lock()
	keptDur := sess.cons[sid].Durable
	unresolved := sess.seqUncertain
	sess.mu.Unlock()
	if keptDur == oldDur {
		t.Fatal("the replacement was rolled back although its write may have landed")
	}
	if !unresolved {
		t.Fatal("the session must be unresolved until a readback classifies the write")
	}

	// The next reconnect resolves LANDED, keeps the replacement, verifies it
	// present, and delivers.
	restoreResult()
	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	testReconcileExpectNoTakeover(t, takeovers, cid)
	testMQTTFlush(t, c2, nil, r2)
	if got := testReconcileConsDur(t, s, cid, sid); got != keptDur {
		t.Fatalf("the landed replacement %q was replaced again by %q", keptDur, got)
	}
	ps, _ := testReconcileRecord(t, asm, cid)
	if cc := ps.Cons[sid]; cc == nil || cc.Durable != keptDur {
		t.Fatalf("the record names %+v, want the landed replacement %q", cc, keptDur)
	}
	testReconcileQoS1Publish(t, o, topic, []byte("landed"))
	testReconcileExpectQoS1(t, c2, r2, topic, []byte("landed"))
}

// The store never reaches the stream: it is suppressed before it is issued. The
// CONNECT is refused with the repaired identity KEPT, and the next reconnect's
// resolution settles the ambiguity by re-attempting that repair record's exact
// bytes — so the SAME replacement becomes durable and is then verified present,
// rather than being rolled back and repaired all over again under a third name.
//
// Mutation M1: revert the at-base arm to clearing the uncertainty and the
// replacement is undone, so the reconnect repairs afresh under a new durable.
func TestMQTTReconcileAmbiguousRepairSaveIsSettledForward(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "t12-lost", "t12/lost", "t12.lost"
	c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
	oldDur := testReconcileConsDur(t, s, cid, sid)
	takeovers := testReconcileCountTakeovers(t, s, cid)
	c.Close()
	testReconcileClientGone(t, s, cid)
	asm := testMQTTGetGlobalASM(t, s)
	testReconcileDeleteConsumer(t, asm, oldDur)

	// Suppress exactly the repair save: armed at the save seam, disarmed at the
	// result seam (which sees the suppressed error pass through unclassified).
	var mu sync.Mutex
	var armed, suppressed bool
	restoreSave := setMQTTTestSessSaveHook(func(sess *mqttSession) error {
		if sess.id != cid || !testReconcileIsRepairSave(sess, sid, oldDur) {
			return nil
		}
		mu.Lock()
		if !armed {
			armed = true
			mqttTestSessStoreSuppressV.Store(true)
		}
		mu.Unlock()
		return nil
	})
	defer restoreSave()
	restoreResult := setMQTTTestSessStoreResultHook(func(sess *mqttSession, resp *JSPubAckResponse, err error) (*JSPubAckResponse, error) {
		if sess.id != cid {
			return resp, err
		}
		mu.Lock()
		defer mu.Unlock()
		if armed && !suppressed {
			suppressed = true
			mqttTestSessStoreSuppressV.Store(false)
		}
		return resp, err
	})
	defer restoreResult()
	defer mqttTestSessStoreSuppressV.Store(false)

	testReconcileRefusedConnect(t, o, cid)
	testReconcileClientGone(t, s, cid)
	mu.Lock()
	fired := suppressed
	mu.Unlock()
	if !fired {
		t.Fatal("the suppression never fired; the test proved nothing")
	}

	// Kept while unresolved — the replacement is still named in memory.
	sess := testMQTTResidentSession(t, s, cid)
	sess.mu.Lock()
	firstReplacement := sess.cons[sid].Durable
	sess.mu.Unlock()
	if firstReplacement == oldDur {
		t.Fatal("the replacement was rolled back before the write was settled either way")
	}

	// The next reconnect: the resolution re-attempts the repair record's own bytes,
	// so the record ends up naming THIS replacement and the resume verifies it
	// present — no second repair.
	restoreSave()
	restoreResult()
	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	testReconcileExpectNoTakeover(t, takeovers, cid)
	testMQTTFlush(t, c2, nil, r2)

	settled := testReconcileConsDur(t, s, cid, sid)
	if settled != firstReplacement {
		t.Fatalf("the settled resume must keep the repaired identity %q, got %q (old %q)",
			firstReplacement, settled, oldDur)
	}
	ps, _ := testReconcileRecord(t, asm, cid)
	if cc := ps.Cons[sid]; cc == nil || cc.Durable != firstReplacement {
		t.Fatalf("the record names %+v, want the settled repair %q", cc, firstReplacement)
	}
	// And it is the durable that actually exists: the ambiguity was settled by making
	// the record match the resources, never by deleting them.
	if !testReconcileConsumerPresent(t, asm, firstReplacement) {
		t.Fatalf("the settled replacement %q must still exist", firstReplacement)
	}
	testReconcileQoS1Publish(t, o, topic, []byte("re-repaired"))
	testReconcileExpectQoS1(t, c2, r2, topic, []byte("re-repaired"))
}

// ---------------------------------------------------------------------------
// T13 — refusal discipline with a Will
// ---------------------------------------------------------------------------

// A v5 CONNECT carrying a Will, refused in each branch. It used to assert that the
// client saw NO PACKET AT ALL, and that is the behaviour the pre-CONNACK-signal item
// replaced: this site was one of the TWO still refusing in silence — the lifetime grant
// was the other, which had wrongly been reported as done — so an automatic
// client could not tell a refusal from a network fault or learn that a clean start is
// the recovery.
//
// The replacement is a semantic one, not a loosening. Each branch now asserts, through
// the FULL v5 CONNACK reader so the properties are actually parsed:
//
//   - the exact reason code for its outcome — 0x83 for a local or unresolved failure,
//     0x83 for a disposing verdict that established no sibling, 0x89 for one that did;
//   - the exact Reason String, which is what tells a 0x83 local failure apart from a
//     0x83 ownership refusal;
//   - Session Present = 0 [MQTT-3.2.2-4];
//   - NO further packet before the close, positively — a pre-CONNACK refusal must not
//     also emit a DISCONNECT, and the CONNACK must not open the connection;
//   - and everything the earlier version pinned: the NEW connection's Will is never
//     published for a session that was never granted, and the local branch still runs
//     ordinary close bookkeeping.
//
// M5 (drop the abort helper's Will/connectReceived clearing) fails the Will half.
// M8a (send the disposal vocabulary's Reason String instead of the projection) fails
// the non-forked disposing rows, which is the whole point of the projection: that
// vocabulary would tell this client "session taken over by a new connection" on
// evidence that established no such thing (issue #86).
func TestMQTTReconcileRefusalDisciplineWithWill(t *testing.T) {
	const willTopic = "will/t13"

	type branch struct {
		name string
		// arm installs the refusal injection; it may use the save seam and must
		// clean up via the returned func.
		arm func(t *testing.T, asm *mqttAccountSessionManager, cid, sid, oldDur string) func()
		// wantReason is the CONNACK reason code, and wantReasonStr is either the exact
		// Reason String or, for the arms that forward the step's own diagnostic, a
		// substring of it.
		wantReason    byte
		wantReasonStr string
		// exactReasonStr distinguishes the two: the ownership projections are FIXED
		// strings and are compared exactly, because their whole job is to say neither
		// more nor less than the evidence supports.
		exactReasonStr bool
	}
	branches := []branch{
		{"indeterminate lookup", func(t *testing.T, asm *mqttAccountSessionManager, _, _, _ string) func() {
			asm.mu.Lock()
			asm.testResumeReconcileLookup = func([]string) ([]*ConsumerInfo, []bool, error) {
				return nil, nil, errors.New("simulated verification outage")
			}
			asm.mu.Unlock()
			return func() {
				asm.mu.Lock()
				asm.testResumeReconcileLookup = nil
				asm.mu.Unlock()
			}
		}, mqttReasonImplementationSpecificError, "simulated verification outage", false},
		{"failed create", func(t *testing.T, asm *mqttAccountSessionManager, _, _, _ string) func() {
			asm.mu.Lock()
			asm.testResumeReconcilePreCreate = func(*mqttSession, string) error {
				return errors.New("simulated consumer create rejection")
			}
			asm.mu.Unlock()
			return func() {
				asm.mu.Lock()
				asm.testResumeReconcilePreCreate = nil
				asm.mu.Unlock()
			}
		}, mqttReasonImplementationSpecificError, "simulated consumer create rejection", false},
		{"definite CAS", func(t *testing.T, asm *mqttAccountSessionManager, cid, sid, oldDur string) func() {
			// A foreign write interleaved immediately before the repair save's
			// CAS, from inside the save seam (the T8 machinery).
			hash := getHash(cid)
			var once sync.Once
			return setMQTTTestSessSaveHook(func(sess *mqttSession) error {
				if sess.id != cid || !testReconcileIsRepairSave(sess, sid, oldDur) {
					return nil
				}
				once.Do(func() {
					smsg, err := asm.jsa.loadSessionMsg(asm.domainTk, hash)
					if err != nil {
						t.Errorf("load record for the foreign bump: %v", err)
						return
					}
					ps := &mqttPersistedSession{}
					if err := json.Unmarshal(smsg.Data, ps); err != nil {
						t.Errorf("unmarshal record for the foreign bump: %v", err)
						return
					}
					ps.Origin = "elsewhere"
					b, _ := json.Marshal(ps)
					if _, err := asm.jsa.storeMsg(mqttSessStreamSubjectPrefix+asm.domainTk+hash, -1, b); err != nil {
						t.Errorf("store the foreign bump: %v", err)
					}
				})
				return nil
			})
		}, mqttReasonImplementationSpecificError, mqttReasonStrOwnershipUnconfirmed, true},
		{"ambiguous save", func(t *testing.T, asm *mqttAccountSessionManager, cid, sid, oldDur string) func() {
			var mu sync.Mutex
			var armed, suppressed bool
			restoreSave := setMQTTTestSessSaveHook(func(sess *mqttSession) error {
				if sess.id != cid || !testReconcileIsRepairSave(sess, sid, oldDur) {
					return nil
				}
				mu.Lock()
				if !armed {
					armed = true
					mqttTestSessStoreSuppressV.Store(true)
				}
				mu.Unlock()
				return nil
			})
			restoreResult := setMQTTTestSessStoreResultHook(func(sess *mqttSession, resp *JSPubAckResponse, err error) (*JSPubAckResponse, error) {
				if sess.id != cid {
					return resp, err
				}
				mu.Lock()
				defer mu.Unlock()
				if armed && !suppressed {
					suppressed = true
					mqttTestSessStoreSuppressV.Store(false)
				}
				return resp, err
			})
			return func() {
				restoreSave()
				restoreResult()
				mqttTestSessStoreSuppressV.Store(false)
			}
		}, mqttReasonImplementationSpecificError, "session record store suppressed", false},
		// The two rows the merged verdict made unreachable end to end. "definite CAS"
		// above lands a body with the SAME WID/PWID and only a different Origin, so
		// nothing establishes a sibling and it takes the non-forked arm; this one lands a
		// body that CLAIMS OUR PARENT, which is the positive fact that licenses 0x89
		// "try again" instead. Without it, an implementation that projects every
		// disposing arm to 0x83 passes.
		{"forked bump", func(t *testing.T, asm *mqttAccountSessionManager, cid, sid, oldDur string) func() {
			hash := getHash(cid)
			var once sync.Once
			return setMQTTTestSessSaveHook(func(sess *mqttSession) error {
				if sess.id != cid || !testReconcileIsRepairSave(sess, sid, oldDur) {
					return nil
				}
				once.Do(func() {
					smsg, err := asm.jsa.loadSessionMsg(asm.domainTk, hash)
					if err != nil {
						t.Errorf("load record for the sibling bump: %v", err)
						return
					}
					ps := &mqttPersistedSession{}
					if err := json.Unmarshal(smsg.Data, ps); err != nil {
						t.Errorf("unmarshal record for the sibling bump: %v", err)
						return
					}
					// A SIBLING, and every part of that is the predicate in
					// classifyRecordLineage: keep the PWID, which is the parent our
					// acknowledged record claims, mint a distinct WID of its own, and give
					// it content so its digest can never match anything we attempted. The
					// "definite CAS" row above changes only Origin and so keeps our WID,
					// which is exactly why it concedes instead.
					ps.WID = mqttNewRecordWID()
					ps.Origin = "sibling"
					b, _ := json.Marshal(ps)
					if _, err := asm.jsa.storeMsg(mqttSessStreamSubjectPrefix+asm.domainTk+hash, -1, b); err != nil {
						t.Errorf("store the sibling bump: %v", err)
					}
				})
				return nil
			})
		}, mqttReasonServerBusy, mqttReasonStrOwnershipUnsettled, true},
	}

	for _, br := range branches {
		t.Run(br.name, func(t *testing.T) {
			o := testMQTTDefaultOptions()
			s := testMQTTRunServer(t, o)
			defer testMQTTShutdownServer(s)

			cid := "t13-" + getHash(br.name)
			const topic, sid = "t13/t", "t13.t"
			hash := getHash(cid)

			// A v5 session with a finite expiry and a QoS 1 subscription.
			c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: true,
				props: mqttV5ConnPropsSessionExpiry(300)}, o.MQTT.Host, o.MQTT.Port)
			defer c.Close()
			if sp, reason, _ := testMQTTReadConnAckV5(t, r); reason != mqttReasonSuccess || sp {
				t.Fatalf("v5 CONNACK: sp=%v reason=%x", sp, reason)
			}
			testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: topic, opts: 1}})
			testMQTTFlush(t, c, nil, r)
			oldDur := testReconcileConsDur(t, s, cid, sid)
			sessObj := testMQTTResidentSession(t, s, cid)
			c.Close()
			testReconcileClientGone(t, s, cid)

			// A watcher for the Will topic: it must never fire.
			wc, wr := testMQTTConnect(t, &mqttConnInfo{clientID: "t13-watch", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
			defer wc.Close()
			testMQTTCheckConnAck(t, wr, mqttConnAckRCConnectionAccepted, false)
			testMQTTSub(t, 1, wc, wr, []*mqttFilter{{filter: willTopic, qos: 1}}, []byte{1})
			testMQTTFlush(t, wc, nil, wr)

			asm := testMQTTGetGlobalASM(t, s)
			// Every branch but the lookup outage needs an absent durable so the
			// refusal fires from the branch under test, not before it.
			if br.name != "indeterminate lookup" {
				testReconcileDeleteConsumer(t, asm, oldDur)
			}
			cleanup := br.arm(t, asm, cid, sid, oldDur)
			defer cleanup()

			// THE ORDER, for the disposing branches: the failure CONNACK must be attempted
			// while the session is still bound and still resident, i.e. BEFORE the
			// disposal. disposeForeignStateLocked clears sess.c and removes residency
			// SYNCHRONOUSLY before it schedules the close, so this is deterministic rather
			// than a timing bet. M1 (signal after dispose) and M6 (dispose inside the phase
			// as well as at the caller) both flip these.
			//
			// Recorded into atomics and asserted in the test body — never t.Errorf from
			// inside a hook, which can outlive its test and panic the whole binary.
			var attempts atomic.Int32
			var boundAtAttempt, residentAtAttempt atomic.Bool
			restoreAck := setMQTTTestConnAckAttemptHook(func(rc byte) {
				if rc == mqttConnAckRCConnectionAccepted {
					return
				}
				attempts.Add(1)
				sessObj.mu.Lock()
				boundAtAttempt.Store(sessObj.c != nil)
				sessObj.mu.Unlock()
				asm.mu.RLock()
				_, resident := asm.sessions[cid]
				asm.mu.RUnlock()
				residentAtAttempt.Store(resident)
			})
			defer restoreAck()

			// The refused CONNECT, carrying a Will: a failure CONNACK that says WHY,
			// then the close, and no Will.
			c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: false,
				props: mqttV5ConnPropsSessionExpiry(300),
				will:  &mqttWill{topic: []byte(willTopic), message: []byte("boom"), qos: 1}},
				o.MQTT.Host, o.MQTT.Port)
			defer c2.Close()

			// The FULL v5 reader, so the properties are parsed rather than skipped: the
			// Reason String is the only thing that tells a 0x83 local failure apart from a
			// 0x83 ownership refusal, and a reader that stops at the reason byte cannot
			// see it.
			sp, reason, props := testMQTTReadConnAckV5(t, r2)
			if reason != br.wantReason {
				t.Fatalf("v5 CONNACK reason = %#x, want %#x", reason, br.wantReason)
			}
			if sp {
				t.Fatal("a failure CONNACK must carry Session Present = 0 [MQTT-3.2.2-4]")
			}
			if props == nil {
				t.Fatal("a failure CONNACK must carry a Reason String property")
			}
			if br.exactReasonStr {
				if props.reasonString != br.wantReasonStr {
					t.Fatalf("Reason String %q, want exactly %q: an ownership refusal says "+
						"neither more nor less than the evidence supports",
						props.reasonString, br.wantReasonStr)
				}
			} else if !strings.Contains(props.reasonString, br.wantReasonStr) {
				t.Fatalf("Reason String %q, want it to carry %q",
					props.reasonString, br.wantReasonStr)
			}
			// NOTHING follows the CONNACK before the close. A pre-CONNACK refusal must not
			// also emit a DISCONNECT, and a failure CONNACK opens the connection for
			// nothing: mqttRecordConnAckWrittenLocked records the [MQTT-3.2.0-1] flag only
			// for an ACCEPTED code, so no takeover notification is unblocked by it.
			testMQTTExpectDisconnect(t, c2)
			testReconcileClientGone(t, s, cid)
			testMQTTExpectNothing(t, wr)

			if got := attempts.Load(); got != 1 {
				t.Fatalf("the refusal attempted %d failure CONNACK(s), want exactly 1", got)
			}
			// Zero on THESE branches, and for a reason narrower than an earlier draft of this
			// comment claimed. A fork capsule's candidate delta is built from acknowledged
			// grant TERMS, each sid's DRAIN presence, in-flight register nonces and a PUBREL
			// consumer the parent lacked (mqttGrantEntriesDiffer, buildForkedGrantLocked).
			// This session owns one plain QoS 1 filter, so the restore provisions no PUBREL
			// consumer and no register, and a CONNECT acknowledges no SUBSCRIBE and no
			// UNSUBSCRIBE — so nothing supplies a delta and the fork is classified without
			// minting. A repair's new consumer identity is invisible to the predicate on
			// purpose.
			//
			// It would be FALSE to generalise that to "no pre-CONNACK write can produce a
			// delta": processSubs runs BEFORE the CONNACK (issue #54 moved it there), so a resume
			// restoring a QoS 2 or shared filter DOES provision grant-tracked state that a
			// later pre-CONNACK save confirms. That route, and the caller-side double-mint
			// mutation it makes detectable, is covered by
			// TestPreConnackForkMintIsExactlyOncePerVerdict.
			if n := asm.forkedGrantStores.Load(); n != 0 {
				t.Fatalf("a refusal after the confirmed accept save minted %d fork capsules; "+
					"none of a capsule's ingredients can change in that window, so this is "+
					"either a new delta source or a mint that should not be here", n)
			}
			// Only the DISPOSING branches order against a disposal; the others never
			// dispose at all, so there is nothing for the signal to precede.
			if br.exactReasonStr {
				if !boundAtAttempt.Load() {
					t.Fatal("the failure CONNACK was attempted AFTER the disposal cleared " +
						"sess.c: it is racing the socket close the disposal schedules")
				}
				if !residentAtAttempt.Load() {
					t.Fatal("the failure CONNACK was attempted AFTER the disposal evicted " +
						"the session")
				}
			}

			// The "failed create" branch is the finite-expiry LOCAL refusal: the
			// resident session must have gone through ORDINARY close bookkeeping —
			// detached, its disconnect recorded, its expiry timer armed. The abort
			// helper suppresses the Will and the parser's DISCONNECT, never this.
			if br.name == "failed create" {
				checkFor(t, 5*time.Second, 20*time.Millisecond, func() error {
					sessObj.mu.Lock()
					bound := sessObj.c != nil
					disconnectedAt := sessObj.disconnectedAt
					sessObj.mu.Unlock()
					if bound {
						return fmt.Errorf("the resident session is still bound to the refused client")
					}
					if disconnectedAt == 0 {
						return fmt.Errorf("the local refusal did not record a disconnect time")
					}
					asm.mu.RLock()
					_, timer := asm.pendingExpiries[hash]
					_, resident := asm.sessions[cid]
					asm.mu.RUnlock()
					if !resident {
						return fmt.Errorf("the resident session was evicted on a LOCAL refusal")
					}
					if !timer {
						return fmt.Errorf("the finite expiry timer was not armed")
					}
					return nil
				})
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Recovered after an editing mistake
// ---------------------------------------------------------------------------
//
// These two tests were deleted by accident while re-aiming the two neighbouring
// fixtures for issue #54, by a block replacement that swallowed them. Neither has
// anything to do with issue #54: the first pins the still-live 3.1.1 forced-leave
// save-failure exit, which issue #54 explicitly leaves out of scope, and the second
// pins the stale-unmatched-Cons residual, which issue #54 does not retire. Restored
// verbatim from the commit the change was written against.

// A post-CONNACK failure exit — the 3.1.1 forced-leave save failure — leaves the
// deferred fallback to reclaim the phase's subscriptions, and the session
// resumable. "Post-CONNACK" is about the forced leave's own position, not about
// processSubs: restoration runs BEFORE the CONNACK (issue #54), so what this exit
// misses is the sweep that follows processSubs, which is why the deferred
// fallback is the thing that has to reclaim.
func TestMQTTReconcileForcedLeaveFailureFallback(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, plainTopic, plainSid = "t15-leave", "t15/plain", "t15.plain"

	// A v5 session carrying BOTH a shared and a plain QoS 1 subscription.
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: true,
		props: mqttV5ConnPropsSessionExpiry(300)}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	if sp, reason, _ := testMQTTReadConnAckV5(t, r); reason != mqttReasonSuccess || sp {
		t.Fatalf("v5 CONNACK: sp=%v reason=%x", sp, reason)
	}
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: plainTopic, opts: 1}, {topic: "$share/g/t15/shared", opts: 1}})
	testMQTTFlush(t, c, nil, r)
	c.Close()
	testReconcileClientGone(t, s, cid)

	// Fail the forced-leave save of the 3.1.1 resume: by then the shared
	// memberships have been removed in memory (the accept save still carried
	// them, and the repair save — if any — never runs here: nothing was reaped).
	var mu sync.Mutex
	var failed bool
	restoreSave := setMQTTTestSessSaveHook(func(sess *mqttSession) error {
		if sess.id != cid {
			return nil
		}
		sess.mu.Lock()
		leave := len(sess.sharedSubs) == 0
		sess.mu.Unlock()
		if !leave {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		if failed {
			return nil
		}
		failed = true
		return errors.New("simulated forced-leave save failure")
	})
	defer restoreSave()

	// The 3.1.1 resume gets its CONNACK (the failure is post-CONNACK), then the
	// connection closes.
	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	testMQTTExpectDisconnect(t, c2)
	testReconcileClientGone(t, s, cid)
	mu.Lock()
	fired := failed
	mu.Unlock()
	if !fired {
		t.Fatal("the forced-leave save failure never fired; the test proved nothing")
	}

	// The undo restored the memberships and the deferred fallback reclaimed the
	// phase's subscriptions; the session resumes cleanly as v5 and the plain
	// filter delivers.
	restoreSave()
	c3, r3 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: false,
		props: mqttV5ConnPropsSessionExpiry(300)}, o.MQTT.Host, o.MQTT.Port)
	defer c3.Close()
	if sp, reason, _ := testMQTTReadConnAckV5(t, r3); reason != mqttReasonSuccess || !sp {
		t.Fatalf("v5 resume after the forced-leave failure: sp=%v reason=%x", sp, reason)
	}
	testReconcileQoS1Publish(t, o, plainTopic, []byte("survived"))
	qos, pi := testMQTTReadPublishV5(t, r3, plainTopic, []byte("survived"))
	if qos != 1 || pi == 0 {
		t.Fatalf("delivery qos=%d pi=%d, want a QoS 1 delivery with a packet identifier", qos, pi)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, c3, pi)
	testMQTTFlush(t, c3, nil, r3)
}

// Residual (h), pinned by a regression test: a live SUBSCRIBE that matches a
// STALE unmatched Cons entry (no corresponding subscription — step 1
// deliberately does not verify those) installs no delivery interest and stays
// unavailable until a subsequent CONNECT reconciles it.
func TestMQTTReconcileStaleUnmatchedConsEntryResidual(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid = "t15-stale"
	const staleTopic, staleSid = "t15/h", "t15.h"
	c, _ := testReconcileSubscribe(t, o, cid, "t15/x", 1)
	c.Close()

	// Doctor the record: a Cons entry with NO matching subscription, naming a
	// durable that does not exist.
	asm := testMQTTGetGlobalASM(t, s)
	sess := testMQTTResidentSession(t, s, cid)
	sess.mu.Lock()
	idHash := sess.idHash
	sess.mu.Unlock()
	ps, _ := testReconcileRecord(t, asm, cid)
	ps.Cons[staleSid] = &ConsumerConfig{
		Durable:        idHash + "_stalenonexistent",
		DeliverSubject: mqttSubPrefix + "stalenonexistent",
		FilterSubject:  mqttStreamSubjectPrefix + staleSid,
		AckPolicy:      AckExplicit,
		DeliverPolicy:  DeliverNew,
	}
	b, err := json.Marshal(ps)
	if err != nil {
		t.Fatalf("marshal doctored record: %v", err)
	}
	if _, err := asm.jsa.storeSessionMsg(asm.domainTk, getHash(cid), 0, b); err != nil {
		t.Fatalf("store doctored record: %v", err)
	}

	s = testReconcileRestart(t, s, o)
	defer testMQTTShutdownServer(s)

	// The resume verifies only ACTIVE delivery entries; the stale unmatched one
	// is left alone (and refuses nothing).
	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)

	// The live SUBSCRIBE matches the stale entry, is GRANTED, and delivers
	// nothing: the exists-branch installs no interest. The residual.
	testMQTTSub(t, 2, c2, r2, []*mqttFilter{{filter: staleTopic, qos: 1}}, []byte{1})
	testMQTTFlush(t, c2, nil, r2)
	testReconcileQoS1Publish(t, o, staleTopic, []byte("dead"))
	testMQTTExpectNothing(t, r2)
	takeovers := testReconcileCountTakeovers(t, s, cid)
	c2.Close()
	testReconcileClientGone(t, s, cid)

	// The next CONNECT reconciles it (the filter is in Subs now): absent ->
	// repaired -> delivering.
	c3, r3 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c3.Close()
	testMQTTCheckConnAck(t, r3, mqttConnAckRCConnectionAccepted, true)
	testReconcileExpectNoTakeover(t, takeovers, cid)
	testMQTTFlush(t, c3, nil, r3)
	newDur := testReconcileConsDur(t, s, cid, staleSid)
	if newDur == idHash+"_stalenonexistent" {
		t.Fatal("the stale entry was not repaired")
	}
	testReconcileQoS1Publish(t, o, staleTopic, []byte("reconciled"))
	testReconcileExpectQoS1(t, c3, r3, staleTopic, []byte("reconciled"))
}

// ---------------------------------------------------------------------------
// T15 — a filter restoration cannot complete: the resume is REFUSED
// ---------------------------------------------------------------------------

// Restoration cannot complete a collected QoS 2 filter (its PUBREL setup fails on
// the exhausted MaxAckPending budget after the PUBREL durable was reaped), so the
// CONNECT is REFUSED under the pre-CONNACK abort discipline, and now with a reason.
//
// **This test was re-aimed by issue #54.** It used to assert the opposite disposition:
// the CONNECT was ACCEPTED with Session Present, the post-processSubs sweep removed
// the phase's closed subscription, and the filter stayed silently dead until the
// next CONNECT while the client held a connection that delivered nothing. That was
// the defect, stated as a residual in docs/CONFORMANCE.md; restoration now runs
// before the CONNACK and a filter it cannot install refuses the resume instead. The
// two properties worth keeping are kept: the sweep owns only the INTEREST, never the
// verified consumer, and the backlog survives to be delivered as a first
// transmission on a resume that completes.
//
// What this test no longer covers, deliberately: "a live re-SUBSCRIBE cannot
// recover a skipped filter". There is no live connection to re-SUBSCRIBE on any
// more. The neighbouring residual it shared that assertion with — a live
// re-SUBSCRIBE matching a stale unmatched Cons entry — is untouched by issue #54 and
// keeps its own statement in docs/CONFORMANCE.md.
func TestMQTTReconcileSkippedFilterRefusesTheResume(t *testing.T) {
	// Not parallel: the restore-gate seam fenced below is package-global.
	o := testMQTTDefaultOptions()
	// Comfortably longer than the whole test: nothing here waits on an AckWait
	// redelivery, and a short one would only add DUP copies of the backlog message
	// while it sits unacked.
	o.MQTT.AckWait = 30 * time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "t15-skip", "t15/a", "t15.a"
	c, _ := testReconcileSubscribe(t, o, cid, topic, 2)
	sess := testMQTTResidentSession(t, s, cid)
	sess.mu.Lock()
	dur := sess.cons[sid].Durable
	pubRelDur := sess.pubRelConsumer.Durable
	sess.mu.Unlock()
	// The client leaves s.clients BEFORE its NATS subscriptions are unsubscribed, and a push
	// still queued on one at that point is discarded without a callback, so it would wait out
	// AckWait. The backlog is published only once JetStream holds no interest for the durable,
	// and "no interest" is read only after JetStream has registered the connection's interest:
	// the consumer's initial unbound state would otherwise satisfy the wait.
	pushBound := func(want bool) {
		t.Helper()
		checkFor(t, 5*time.Second, 15*time.Millisecond, func() error {
			ci, err := testMQTTGetGlobalASM(t, s).jsa.lookupConsumer(mqttStreamName, dur)
			if err != nil || ci == nil {
				return fmt.Errorf("lookupConsumer %q: %v", dur, err)
			}
			if ci.PushBound != want {
				return fmt.Errorf("durable %q PushBound = %v, want %v", dur, ci.PushBound, want)
			}
			return nil
		})
	}
	pushBound(true)
	c.Close()
	testReconcileClientGone(t, s, cid)
	pushBound(false)

	// A message published while the client is away is held by the durable, so the
	// resume that finally completes owes it as a first transmission.
	testReconcileQoS1Publish(t, o, topic, []byte("m1-held"))

	// The PUBREL durable is reaped; its recreation at restore time hits an
	// exhausted MaxAckPending budget and fails the QoS 2 filter — the natural
	// "restoration cannot complete a collected filter" lever.
	asm := testMQTTGetGlobalASM(t, s)
	if _, err := asm.jsa.deleteConsumer(mqttOutStreamName, pubRelDur, true, mqttDeleteForeground); err != nil {
		t.Fatalf("delete the PUBREL durable: %v", err)
	}
	sess.mu.Lock()
	sess.tmaxack = mqttMaxAckTotalLimit
	sess.mu.Unlock()

	// THE HELD DELIVERY IS PARKED AT THE RESTORE GATE BEFORE THE RESTORE FAILS. The verified
	// durable pushes it once reconciliation installs its delivery interest, and the refusal's
	// sweep unsubscribes that interest; a push still queued in the NATS client then is discarded
	// without a callback, so nothing records it and it waits out AckWait (docs/CONFORMANCE.md).
	// So the reconciliation lookup, which runs after the interest is installed and before the
	// PUBREL setup fails, waits bounded until a delivery of this session is about to wait on a gate.
	parked := make(chan struct{})
	var parkOnce sync.Once
	defer setMQTTTestGateAboutToWait(func(gs *mqttSession) {
		if gs.id == cid {
			parkOnce.Do(func() { close(parked) })
		}
	})()
	var sawParked atomic.Bool
	asm.mu.Lock()
	asm.testResumeReconcileLookup = func(durs []string) ([]*ConsumerInfo, []bool, error) {
		select {
		case <-parked:
			sawParked.Store(true)
		case <-time.After(10 * time.Second):
		}
		return asm.jsa.lookupConsumersMulti(mqttStreamName, durs)
	}
	asm.mu.Unlock()

	// REFUSED: no SUCCESS CONNACK and no DISCONNECT. The client is refused rather
	// than told its session is present and then served nothing. (This fixture uses the
	// 3.1.1 helper, which sees the bare close; a v5 client is additionally told why.)
	testReconcileRefusedConnect(t, o, cid)
	testReconcileClientGone(t, s, cid)
	asm.mu.Lock()
	asm.testResumeReconcileLookup = nil
	asm.mu.Unlock()
	if !sawParked.Load() {
		t.Fatal("no delivery was parked at the restore gate before the restore failed")
	}
	// The marker, waited for rather than sampled: the refusal wakes the parked delivery to
	// record itself, and a reconnect that binds before it does leaves the woken callback stale,
	// so nothing records it and the message waits out AckWait (docs/CONFORMANCE.md). The next
	// CONNECT must not race it.
	checkFor(t, 15*time.Second, 25*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		for k := range sess.deferred {
			if k.jsDur == dur {
				return nil
			}
		}
		return fmt.Errorf("the refusal did not record its withheld delivery for %q", dur)
	})

	// The verified consumer is untouched. The sweep withdraws interest; it never
	// owns the durable, and a refusal must not turn into a deletion.
	if !testReconcileConsumerPresent(t, asm, dur) {
		t.Fatalf("the verified consumer %q was removed by a refused resume", dur)
	}
	// The membership is still the record's, so nothing was silently dropped.
	sess.mu.Lock()
	_, stillSubscribed := sess.subs[sid]
	sess.mu.Unlock()
	if !stillSubscribed {
		t.Fatalf("the refused resume dropped the persisted filter %q", sid)
	}

	// With the budget sane the next CONNECT completes the restoration and the held
	// message is delivered as the FIRST transmission it is: it was never put on the
	// wire while the filter could not be restored.
	sess.mu.Lock()
	sess.tmaxack = 0
	sess.mu.Unlock()

	c3, r3 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c3.Close()
	testMQTTCheckConnAck(t, r3, mqttConnAckRCConnectionAccepted, true)
	pi := testMQTTCheckPubMsgNoAck(t, c3, r3, topic, mqttPubQos1, []byte("m1-held"))
	if pi == 0 {
		t.Fatal("delivery carried no packet identifier")
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, c3, pi)
}

// ---------------------------------------------------------------------------
// A refused resume must not apply its own Session Expiry Interval
// ---------------------------------------------------------------------------

// Review finding: the accept save persists the CONNECT's requested Session
// Expiry Interval BEFORE the phase runs, and the abort helper deliberately
// preserves c.mqtt.sess so ordinary close bookkeeping still runs. A reconnect
// asking for interval 0 whose resume is then REFUSED would therefore have that
// bookkeeping discard a persistent session outright (doClean) — the client,
// never told the resume happened, retries and finds Session Present 0 with its
// subscriptions and durables gone.
//
// What actually protects it is ORDERING, not a restore: the requested interval and
// Clean flag are applied at the GRANT point, which runs after this phase, so a resume
// refused here never overwrote the lifetime in the first place and there is nothing
// to put back. (An earlier version of this comment claimed abortAcceptedResume
// restores it, and named a "drop the restore in abortAcceptedResume" mutation. No
// such restore exists in that helper — it abandons the restore gate and clears the
// Will and connectReceived — so that mutation was unwritable and is not claimed.)
//
// The mutation that DOES discriminate is moving the grant before this phase: the
// refusal would then leave interval 0 applied and the retry reports Session Present
// 0 with its subscriptions gone, which is exactly what this test asserts against.
func TestMQTTReconcileRefusedResumeKeepsSessionLifetime(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "keep-life", "keep/life", "keep.life"

	// A persistent v5 session: subscribed, long expiry.
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: true,
		props: mqttV5ConnPropsSessionExpiry(3600)}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	if sp, reason, _ := testMQTTReadConnAckV5(t, r); reason != mqttReasonSuccess || sp {
		t.Fatalf("v5 CONNACK: sp=%v reason=%x", sp, reason)
	}
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: topic, opts: 1}})
	testMQTTFlush(t, c, nil, r)
	oldDur := testReconcileConsDur(t, s, cid, sid)
	c.Close()
	testReconcileClientGone(t, s, cid)

	// Make the verification indeterminate so the resume is refused.
	asm := testMQTTGetGlobalASM(t, s)
	asm.mu.Lock()
	asm.testResumeReconcileLookup = func([]string) ([]*ConsumerInfo, []bool, error) {
		return nil, nil, errors.New("simulated verification outage")
	}
	asm.mu.Unlock()

	// The refused reconnect asks for Session Expiry Interval 0 — "discard my
	// session when this connection ends". It is never granted.
	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: false,
		props: mqttV5ConnPropsSessionExpiry(0)}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	// The reconciliation refusals used to write NO PACKET AT ALL, and this fixture pinned
	// that. The pre-CONNACK-signal item replaced it: a v5 refusal now says WHY. This helper
	// asserts strictly more than the bare close did — a failure reason AND Session Present 0
	// AND the close — so what the fixture is really about is unchanged.
	testMQTTExpectRefusalThenDisconnect(t, c2, r2)
	testReconcileClientGone(t, s, cid)

	// The session survived with the lifetime it had: still resident, still
	// carrying its long interval, its record still naming its consumer.
	asm.mu.RLock()
	sess := asm.sessions[cid]
	asm.mu.RUnlock()
	if sess == nil {
		t.Fatal("the refused resume discarded the session; a CONNECT that was never acknowledged must not apply its Session Expiry Interval")
	}
	sess.mu.Lock()
	gotExpiry, gotClean := sess.expiryInterval, sess.clean
	sess.mu.Unlock()
	if gotExpiry != 3600 || gotClean {
		t.Fatalf("session lifetime after a refused resume: expiry=%d clean=%v, want 3600/false", gotExpiry, gotClean)
	}
	ps, _ := testReconcileRecord(t, asm, cid)
	if cc := ps.Cons[sid]; cc == nil || cc.Durable != oldDur {
		t.Fatalf("the record names %+v, want the pre-CONNECT durable %q", cc, oldDur)
	}

	// And the client's retry resumes normally and delivers.
	asm.mu.Lock()
	asm.testResumeReconcileLookup = nil
	asm.mu.Unlock()
	c3, r3 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: false,
		props: mqttV5ConnPropsSessionExpiry(3600)}, o.MQTT.Host, o.MQTT.Port)
	defer c3.Close()
	sp, reason, _ := testMQTTReadConnAckV5(t, r3)
	if reason != mqttReasonSuccess {
		t.Fatalf("retry CONNACK reason=%x", reason)
	}
	if !sp {
		t.Fatal("the retry reports Session Present 0: the refused resume destroyed the session state")
	}
	testReconcileQoS1Publish(t, o, topic, []byte("survived"))
	qos, pi := testMQTTReadPublishV5(t, r3, topic, []byte("survived"))
	if qos != 1 || pi == 0 {
		t.Fatalf("delivery qos=%d pi=%d, want a QoS 1 delivery with a packet identifier", qos, pi)
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, c3, pi)
	testMQTTFlush(t, c3, nil, r3)
}

// ---------------------------------------------------------------------------
// An untransmitted delivery records its withheld attempt
// ---------------------------------------------------------------------------

// A backlog delivery whose restore-verdict wait runs out is withheld untransmitted, so
// mqttDeliverQoS12Offer records its source and the resume can NAK it forward instead of
// leaving it to AckWait. The oracle is the recording decision itself; DUP=0 discriminates
// nothing since issue #76 (issue #158). This is the timed-out half of the verdict arm;
// TestRefusedRestoreRecordsItsWithheldDelivery is the refused half.
//
// Mutation check: drop the recordWithheldDelivery call on the restore-verdict arm and no
// recording decision is observed.
func TestMQTTReconcileTimedOutRestoreVerdictRecordsItsDelivery(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "gate-first", "gate/first", "gate.first"
	c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
	dur := testReconcileConsDur(t, s, cid, sid)
	c.Close()
	testReconcileClientGone(t, s, cid)

	// A message waiting in the backlog for the resume.
	testReconcileQoS1Publish(t, o, topic, []byte("backlog"))

	restoreWait := mqttPhaseGateWaitMax.Get()
	mqttPhaseGateWaitMax.Set(300 * time.Millisecond)
	defer func() { mqttPhaseGateWaitMax.Set(restoreWait) }()

	// Counted before the arm records, so the mutation leaves this reach signal standing.
	blocked := make(chan struct{})
	var blockOnce sync.Once
	defer setMQTTTestRestoreGateBlocked(func(kind string) {
		if kind == "qos12" {
			blockOnce.Do(func() { close(blocked) })
		}
	})()
	recorded := make(chan bool, 1)
	decided := func(d string, _ uint64, rec bool) {
		if d == dur {
			select {
			case recorded <- rec:
			default:
			}
		}
	}
	mqttTestWithheldDecidedV.Store(&decided)
	defer mqttTestWithheldDecidedV.Store(nil)

	// Hold the reconciliation open until the delivery's verdict wait has run out.
	var reached atomic.Bool
	asm := testMQTTGetGlobalASM(t, s)
	asm.mu.Lock()
	asm.testResumeReconcileLookup = func(durables []string) ([]*ConsumerInfo, []bool, error) {
		select {
		case <-blocked:
			reached.Store(true)
		case <-time.After(3 * time.Second):
		}
		infos := make([]*ConsumerInfo, len(durables))
		oks := make([]bool, len(durables))
		for i, d := range durables {
			if d == dur {
				infos[i] = &ConsumerInfo{Name: d, Stream: mqttStreamName}
			}
			oks[i] = true
		}
		return infos, oks, nil
	}
	asm.mu.Unlock()
	defer func() {
		asm.mu.Lock()
		asm.testResumeReconcileLookup = nil
		asm.mu.Unlock()
	}()

	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	if !reached.Load() {
		t.Fatal("no QoS 1 delivery was withheld by the restore verdict during reconciliation, so this fixture never reached the recording")
	}
	select {
	case rec := <-recorded:
		if !rec {
			t.Fatalf("the withheld delivery of %q was not recorded", dur)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("no recording decision for the withheld delivery of %q", dur)
	}

	// The client's FIRST sight of the message: DUP must be 0 [MQTT-3.3.1-1].
	pi := testMQTTCheckPubMsgNoAck(t, c2, r2, topic, mqttPubQos1, []byte("backlog"))
	if pi == 0 {
		t.Fatal("delivery carried no packet identifier")
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, c2, pi)
	testMQTTFlush(t, c2, nil, r2)
}

// A delivery whose verdict was open, but whose connection detached before it took the
// session lock, was not transmitted: the re-check arm of mqttDeliverQoS12Offer sees
// sess.c != cc and records the attempt, which recordWithheldDeliveryLocked accepts for a
// detached session (sess.c == nil). Socket teardown leaves sub.mqtt.closed unset.
//
// Mutation check: drop the recordWithheldDeliveryLocked call on that arm and no marker is
// left for the durable.
func TestMQTTDetachedDeliveryRecordsItsWithheldAttempt(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "detach-record", "detach/record", "detach.record"
	c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
	dur := testReconcileConsDur(t, s, cid, sid)
	sess := testMQTTResidentSession(t, s, cid)

	parked, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var parkOnce, doneOnce sync.Once
	var held atomic.Pointer[subscription]
	defer setMQTTTestDeliveryPreLockHook(func(sub *subscription) {
		if sub.client == nil || sub.client.mqtt == nil || sub.client.mqtt.sess != sess {
			return
		}
		if !held.CompareAndSwap(nil, sub) {
			return
		}
		parkOnce.Do(func() { close(parked) })
		<-release
	})()
	doneHook := func(sub *subscription) {
		if held.Load() == sub {
			doneOnce.Do(func() { close(done) })
		}
	}
	mqttTestDeliveryDoneHookV.Store(&doneHook)
	defer mqttTestDeliveryDoneHookV.Store(nil)
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })

	testReconcileQoS1Publish(t, o, topic, []byte("detached"))
	select {
	case <-parked:
	case <-time.After(10 * time.Second):
		t.Fatal("fixture: the delivery never reached the session lock")
	}

	c.Close()
	testReconcileClientGone(t, s, cid)
	checkFor(t, 5*time.Second, 15*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if sess.c != nil {
			return errors.New("the session is still attached")
		}
		return nil
	})

	releaseOnce.Do(func() { close(release) })
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("fixture: the released delivery never returned")
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	for k := range sess.deferred {
		if k.jsDur == dur {
			return
		}
	}
	t.Fatalf("the detached delivery left no withheld marker for %q", dur)
}

// A refused resume must leave the RECORD describing the session's own lifetime,
// not the lifetime the refused CONNECT asked for.
//
// Review finding: restoring only memory does not converge. The close path saves
// exclusively for a finite interval, so a session put back to "never expire"
// kept the refused CONNECT's Clean=true / ExpiryInterval=0 in its record — and
// the next restore-from-record discarded it as a clean session, losing
// subscriptions and durables the client still believed it had.
//
// Mutation check: make the refusing phase run AFTER applyRequestedLifetime, so the
// refused CONNECT's Clean=true / ExpiryInterval=0 is applied and persisted before the
// refusal — the restarted broker then reports Session Present 0 here. (An earlier
// version named "skip the save in restoreRefusedResumeLifetime"; no such function
// exists, so that mutation was unwritable and is not claimed.)
func TestMQTTReconcileRefusedResumePersistsRestoredLifetime(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	// A 3.1.1 persistent session: never-expire, which is exactly the case the
	// close path does NOT save for.
	const cid, topic, sid = "life-record", "life/record", "life.record"
	c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
	oldDur := testReconcileConsDur(t, s, cid, sid)
	c.Close()
	testReconcileClientGone(t, s, cid)

	asm := testMQTTGetGlobalASM(t, s)
	asm.mu.Lock()
	asm.testResumeReconcileLookup = func([]string) ([]*ConsumerInfo, []bool, error) {
		return nil, nil, errors.New("simulated verification outage")
	}
	asm.mu.Unlock()

	// A v5 reconnect asking for Session Expiry Interval 0 — refused.
	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: false,
		props: mqttV5ConnPropsSessionExpiry(0)}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	// The reconciliation refusals used to write NO PACKET AT ALL, and this fixture pinned
	// that. The pre-CONNACK-signal item replaced it: a v5 refusal now says WHY. This helper
	// asserts strictly more than the bare close did — a failure reason AND Session Present 0
	// AND the close — so what the fixture is really about is unchanged.
	testMQTTExpectRefusalThenDisconnect(t, c2, r2)
	testReconcileClientGone(t, s, cid)

	// The RECORD describes the session as it was, so a broker that restarts and
	// restores from it does not read a clean, zero-expiry session.
	ps, _ := testReconcileRecord(t, asm, cid)
	if ps.ExpiryInterval != mqttSessionNeverExpire || ps.Clean {
		t.Fatalf("record after a refused resume: ExpiryInterval=%d Clean=%v, want the persistent lifetime restored",
			ps.ExpiryInterval, ps.Clean)
	}
	if cc := ps.Cons[sid]; cc == nil || cc.Durable != oldDur {
		t.Fatalf("the record names %+v, want the pre-CONNECT durable %q", cc, oldDur)
	}

	// Prove it end to end: restart (the only way to force a pure restore from
	// that record) and resume.
	asm.mu.Lock()
	asm.testResumeReconcileLookup = nil
	asm.mu.Unlock()
	s = testReconcileRestart(t, s, o)
	defer testMQTTShutdownServer(s)

	c3, r3 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c3.Close()
	testMQTTCheckConnAck(t, r3, mqttConnAckRCConnectionAccepted, true)
	testMQTTFlush(t, c3, nil, r3)
	testReconcileQoS1Publish(t, o, topic, []byte("still here"))
	testReconcileExpectQoS1(t, c3, r3, topic, []byte("still here"))
}

// A repair that FAILS must leave no withheld marker behind for the
// consumer it deleted.
//
// Review finding: a gated backlog delivery records itself in sess.deferred so
// a freed slot can NAK its redelivery forward. If the repair then fails, undo
// deletes that fresh consumer — and nothing will ever deliver on it again, so
// the marker can never be consumed. Every retried repair mints another
// identity to strand, growing the map for the life of the session.
//
// Mutation check: drop undo's purge (M24) and the marker survives.
func TestMQTTReconcileFailedRepairStrandsNoDeferredMarker(t *testing.T) {
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "strand", "strand/t", "strand.t"
	c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
	oldDur := testReconcileConsDur(t, s, cid, sid)
	c.Close()
	testReconcileClientGone(t, s, cid)

	asm := testMQTTGetGlobalASM(t, s)
	testReconcileDeleteConsumer(t, asm, oldDur)

	// Fail the repair SAVE definitively, after the replacement consumer exists
	// and has had a chance to push a delivery into the closed subscription.
	//
	// The message is published from INSIDE the save hook, which is the only
	// window in which the replacement can receive one: it is created DeliverNew,
	// so anything published before the repair is deliberately not replayed to
	// it (the documented delivery-start policy).
	var mu sync.Mutex
	var failed bool
	restoreSave := setMQTTTestSessSaveHook(func(sess *mqttSession) error {
		if sess.id != cid || !testReconcileIsRepairSave(sess, sid, oldDur) {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		if failed {
			return nil
		}
		failed = true
		// Publish now: the replacement consumer exists and its (closed) delivery
		// subscription holds the interest, so this message is pushed straight
		// into the restore verdict's wait.
		go testReconcileQoS1Publish(t, o, topic, []byte("stranded"))
		// Then hold the repair open LONGER than that wait (the AckWait set above),
		// so the delivery times out and records its never-transmitted marker
		// against the fresh consumer — the only way a marker exists for a durable
		// the undo below then deletes. A shorter pause would leave it parked, and
		// the undo would disown its subscription before the refusal woke it.
		time.Sleep(3 * time.Second)
		return errors.New("simulated definite repair-save failure")
	})
	defer restoreSave()

	testReconcileRefusedConnect(t, o, cid)
	testReconcileClientGone(t, s, cid)
	mu.Lock()
	fired := failed
	mu.Unlock()
	if !fired {
		t.Fatal("the repair-save failure never fired; the test proved nothing")
	}
	restoreSave()

	// No marker may survive for a consumer that no longer exists. Polled: a
	// delivery woken by the refusal's verdict abandon is racing this assertion, and
	// the point of disowning before that wakeup is that it cannot add one.
	sess := testMQTTResidentSession(t, s, cid)
	deadline := time.Now().Add(2 * time.Second)
	for {
		sess.mu.Lock()
		var stranded []string
		for key := range sess.deferred {
			if key.jsDur != oldDur {
				stranded = append(stranded, key.jsDur)
			}
		}
		n := len(sess.deferred)
		sess.mu.Unlock()
		if len(stranded) > 0 {
			t.Fatalf("a never-transmitted marker survives for deleted consumer(s) %v; nothing can ever consume it", stranded)
		}
		if time.Now().After(deadline) {
			if n != 0 {
				t.Fatalf("sess.deferred still holds %d entries after a failed repair", n)
			}
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	// And the session still works: the next resume repairs and delivers the
	// backlog, still as a first transmission.
	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	testMQTTFlush(t, c2, nil, r2)
	testReconcileQoS1Publish(t, o, topic, []byte("after-strand"))
	testReconcileExpectQoS1(t, c2, r2, topic, []byte("after-strand"))
}

// A refused resume whose lifetime write cannot be issued yet still converges
// the record once the earlier write resolves.
//
// Review finding, in the terms the code actually uses: while a session is already
// unresolved, save refuses at entry, so a lifetime write issued then lives only in
// memory while the record still carries the earlier CONNECT's — and the readback's
// continuations reconciled only the consumer replacements, never the lifetime. A
// restart in between would read the wrong one and discard the session. (The finding
// was once written against a "restoreRefusedResumeLifetime" helper, which does not
// exist; what carries the lifetime is applyRequestedLifetime and its landed
// continuation.)
//
// Mutation check: drop the lifetime restore's save and the record still carries the
// refused CONNECT's zero interval after resolution.
func TestMQTTReconcileUncertainRefusalStillRestoresLifetime(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "uncertain-life", "uncertain/life", "uncertain.life"
	c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
	oldDur := testReconcileConsDur(t, s, cid, sid)
	c.Close()
	testReconcileClientGone(t, s, cid)

	asm := testMQTTGetGlobalASM(t, s)
	testReconcileDeleteConsumer(t, asm, oldDur)

	// Make the REPAIR save ambiguous: the session is left unresolved, which is
	// exactly the state in which the lifetime write cannot be issued.
	var mu sync.Mutex
	var armed, suppressed bool
	restoreSave := setMQTTTestSessSaveHook(func(sess *mqttSession) error {
		if sess.id != cid || !testReconcileIsRepairSave(sess, sid, oldDur) {
			return nil
		}
		mu.Lock()
		if !armed {
			armed = true
			mqttTestSessStoreSuppressV.Store(true)
		}
		mu.Unlock()
		return nil
	})
	defer restoreSave()
	restoreResult := setMQTTTestSessStoreResultHook(func(sess *mqttSession, resp *JSPubAckResponse, err error) (*JSPubAckResponse, error) {
		if sess.id != cid {
			return resp, err
		}
		mu.Lock()
		defer mu.Unlock()
		if armed && !suppressed {
			suppressed = true
			mqttTestSessStoreSuppressV.Store(false)
		}
		return resp, err
	})
	defer restoreResult()
	defer mqttTestSessStoreSuppressV.Store(false)

	// The refused reconnect asks for expiry 0 — never granted.
	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: false,
		props: mqttV5ConnPropsSessionExpiry(0)}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	// The reconciliation refusals used to write NO PACKET AT ALL, and this fixture pinned
	// that. The pre-CONNACK-signal item replaced it: a v5 refusal now says WHY. This helper
	// asserts strictly more than the bare close did — a failure reason AND Session Present 0
	// AND the close — so what the fixture is really about is unchanged.
	testMQTTExpectRefusalThenDisconnect(t, c2, r2)
	testReconcileClientGone(t, s, cid)
	mu.Lock()
	fired := suppressed
	mu.Unlock()
	if !fired {
		t.Fatal("the ambiguous repair save never fired; the test proved nothing")
	}
	restoreSave()
	restoreResult()

	sess := testMQTTResidentSession(t, s, cid)
	if !sess.isSeqUncertain() {
		t.Fatal("the session should be unresolved after an ambiguous repair save")
	}

	// Resolve it the way the periodic pass does: the settlement carries the restored
	// lifetime into the record along with everything else those bytes marshalled.
	if err := asm.lockSession(sess, nil); err != nil {
		t.Fatalf("lockSession: %v", err)
	}
	res := s.resolveUncertainSession(asm, sess)
	asm.unlockSession(sess)
	if res != mqttUncertainOurs {
		t.Fatalf("resolution = %v, want ours", res)
	}

	ps, _ := testReconcileRecord(t, asm, cid)
	if ps.ExpiryInterval != mqttSessionNeverExpire || ps.Clean {
		t.Fatalf("record after resolution: ExpiryInterval=%d Clean=%v, want the session's own persistent lifetime restored",
			ps.ExpiryInterval, ps.Clean)
	}
	// The resolution settled the repair forward — it re-attempted the repair
	// record's own bytes — so the record names the REPLACEMENT, and memory names
	// the same one. Record and memory agreeing is the load-bearing half: whichever
	// way the ambiguity settles, this filter must have exactly one durable identity.
	sess.mu.Lock()
	memDur := ""
	if cc := sess.cons[sid]; cc != nil {
		memDur = cc.Durable
	}
	sess.mu.Unlock()
	cc := ps.Cons[sid]
	if cc == nil || cc.Durable == oldDur {
		t.Fatalf("record names %+v after a settled repair, want the replacement (old %q)", cc, oldDur)
	}
	if memDur != cc.Durable {
		t.Fatalf("record names %q but memory names %q: the settlement left them disagreeing", cc.Durable, memDur)
	}
}

// Retry exhaustion is classified by a final re-read, not assumed local.
//
// Review finding: every CAS rejection inside the retry loop continued, and the
// loop then returned local-definite without ever classifying the last one — so a
// 10071 on the final attempt (the subject moved past our base; who moved it is
// issue #86's question) undid our
// work and left a session we no longer own mapped and bound.
//
// Mutation check: return mqttRepairSaveLocalDefinite at the end of the loop
// instead of re-reading, and the session is not foreign-disposed here.
func TestMQTTReconcileContendedRetryExhaustionClassifiesForeign(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "contend-exhaust", "contend/exhaust", "contend.exhaust"
	hash := getHash(cid)
	c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
	oldDur := testReconcileConsDur(t, s, cid, sid)
	c.Close()
	testReconcileClientGone(t, s, cid)

	asm := testMQTTGetGlobalASM(t, s)
	testReconcileDeleteConsumer(t, asm, oldDur)

	// Every repair-save attempt is rejected as clustered contention (10164), and
	// on the LAST one another broker's write lands — so the final re-read finds a
	// record that is not ours.
	var mu sync.Mutex
	var attempts int
	var armed bool
	// Armed only for the REPAIR save (and the retries that follow it, which do
	// not pass through this hook): rewriting the accept save's result too would
	// fail the CONNECT before the phase ever runs.
	restoreSave := setMQTTTestSessSaveHook(func(sess *mqttSession) error {
		if sess.id != cid || !testReconcileIsRepairSave(sess, sid, oldDur) {
			return nil
		}
		mu.Lock()
		armed = true
		mu.Unlock()
		mqttTestSessStoreSuppressV.Store(true)
		return nil
	})
	defer restoreSave()
	restoreResult := setMQTTTestSessStoreResultHook(func(sess *mqttSession, resp *JSPubAckResponse, err error) (*JSPubAckResponse, error) {
		if sess.id != cid {
			return resp, err
		}
		mu.Lock()
		if !armed {
			mu.Unlock()
			return resp, err
		}
		attempts++
		n := attempts
		mu.Unlock()
		mqttTestSessStoreSuppressV.Store(false)
		// One store for the original save plus one per retry: the competing write must
		// land on the LAST retry, so the loop exits with its rejection
		// unclassified and only the post-loop re-read can decide.
		if n >= mqttRepairSaveAttempts+1 {
			smsg, lerr := asm.jsa.loadSessionMsg(asm.domainTk, hash)
			if lerr == nil {
				ps := &mqttPersistedSession{}
				if json.Unmarshal(smsg.Data, ps) == nil {
					ps.Origin = "elsewhere"
					b, _ := json.Marshal(ps)
					_, _ = asm.jsa.storeMsg(mqttSessStreamSubjectPrefix+asm.domainTk+hash, -1, b)
				}
			}
		}
		mqttTestSessStoreSuppressV.Store(true)
		return nil, ApiErrors[JSStreamWrongLastSequenceConstantErr]
	})
	defer restoreResult()
	defer mqttTestSessStoreSuppressV.Store(false)

	testReconcileRefusedConnect(t, o, cid)
	testReconcileClientGone(t, s, cid)
	restoreSave()
	restoreResult()
	mqttTestSessStoreSuppressV.Store(false)
	mu.Lock()
	got := attempts
	mu.Unlock()
	if got < mqttRepairSaveAttempts+1 {
		t.Fatalf("only %d repair-save attempts were made, want the retries exhausted (%d)", got, mqttRepairSaveAttempts+1)
	}

	// Disposing, not local: a session this broker can no longer confirm it owns is
	// evicted rather than left mapped as ours. (What the record establishes about WHO
	// owns it is issue #86's question; the eviction does not depend on answering it.)
	asm.mu.RLock()
	_, resident := asm.sessions[cid]
	asm.mu.RUnlock()
	if resident {
		t.Fatal("a session taken over during the retries stayed mapped: the exhausted retry was classified local, not foreign")
	}
}

// A delivery gated for a SURVIVING consumer is still recorded as never
// transmitted when the resume it was gated by is REFUSED.
//
// Review finding: disowning every gated subscription before waking its deliveries is
// right only for a durable that is being deleted. For a verified consumer that
// survives, the message is still owed, so the woken delivery must record itself as
// withheld or its eventual redelivery waits out AckWait instead of being NAKed
// forward.
//
// **Re-aimed by issue #54**, which moved that property from the swept-but-accepted
// connection to the REFUSED one. The lever is unchanged (a PUBREL setup the budget
// cannot complete), but it now refuses the resume instead of accepting it and
// leaving the filter dead, so the delivery is woken by the refusal's abandon rather
// than by the sweep. The abandon is the harder case and the reason this test earns
// its keep: it wakes every withheld delivery WITHOUT opening it for transmission,
// and the connection-scoped verdict it wakes them from outlives the reconciliation
// phase's own undo — so a recording rule that did not discriminate would either
// lose this marker or strand one for a durable the undo deleted.
//
// Mutation checks: drop the withheld recording on the verdict's arm and the marker
// assertion below fails; record unconditionally (ignoring the
// owed-delivery predicate) and TestMQTTReconcileFailedRepairStrandsNoDeferredMarker
// strands a marker instead.
func TestMQTTReconcileRefusedResumeStillRecordsAGatedDelivery(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	// Comfortably longer than the wait inside the verification below, so the
	// delivery parked on the restore verdict is released by the REFUSAL rather than by its own
	// bound — the timeout path records a marker of its own and would mask what this
	// test is about. It also means the redelivery below can only be prompt if the
	// marker exists: resendPendingRedelivery NAKs recorded withholdings, while an
	// unrecorded one waits out this AckWait.
	o.MQTT.AckWait = 10 * time.Second
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "swept-marker", "swept/marker", "swept.marker"
	c, _ := testReconcileSubscribe(t, o, cid, topic, 2)
	sess := testMQTTResidentSession(t, s, cid)
	sess.mu.Lock()
	pubRelDur := sess.pubRelConsumer.Durable
	dur := sess.cons[sid].Durable
	sess.mu.Unlock()
	c.Close()
	testReconcileClientGone(t, s, cid)

	// The lever that makes restoration fail a collected filter: its PUBREL consumer
	// is gone and the budget cannot recreate it.
	asm := testMQTTGetGlobalASM(t, s)
	if _, err := asm.jsa.deleteConsumer(mqttOutStreamName, pubRelDur, true, mqttDeleteForeground); err != nil {
		t.Fatalf("delete the PUBREL durable: %v", err)
	}
	sess.mu.Lock()
	sess.tmaxack = mqttMaxAckTotalLimit
	sess.mu.Unlock()

	// Publish from inside the verification, so the message is pushed into the
	// phase's still-closed subscription — the gated window this test is about.
	asm.mu.Lock()
	asm.testResumeReconcileLookup = func(durables []string) ([]*ConsumerInfo, []bool, error) {
		testReconcileQoS1Publish(t, o, topic, []byte("gated"))
		// Generous: the delivery must provably reach the gate before the
		// verification returns. Under parallel load a short wait lets the refusal
		// win, and the message is then never gated at all — a test artifact, not the
		// behavior under test.
		time.Sleep(2 * time.Second)
		infos := make([]*ConsumerInfo, len(durables))
		oks := make([]bool, len(durables))
		for i, d := range durables {
			infos[i], oks[i] = &ConsumerInfo{Name: d, Stream: mqttStreamName}, true
		}
		return infos, oks, nil
	}
	asm.mu.Unlock()

	testReconcileRefusedConnect(t, o, cid)
	testReconcileClientGone(t, s, cid)

	// The marker is the property, asserted DIRECTLY rather than inferred from the
	// redelivery alone: the consumer survived the refusal, so the message is still
	// owed, and only a recorded withholding lets a freed slot NAK it forward.
	checkFor(t, 10*time.Second, 25*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		for k := range sess.deferred {
			if k.jsDur == dur {
				return nil
			}
		}
		return fmt.Errorf("no never-transmitted marker for the surviving durable %q", dur)
	})

	// Budget and lookup back to normal; the next CONNECT restores the filter and the
	// message is redelivered — as the client's FIRST sight of it.
	asm.mu.Lock()
	asm.testResumeReconcileLookup = nil
	asm.mu.Unlock()
	sess.mu.Lock()
	sess.tmaxack = 0
	sess.mu.Unlock()

	c3, r3 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c3.Close()
	testMQTTCheckConnAck(t, r3, mqttConnAckRCConnectionAccepted, true)
	// The property under test is the flags on THIS delivery: recorded as withheld,
	// so it is the client's first sight of the message. Nothing is asserted about
	// what follows it — an unacknowledged copy may still be in flight behind it — so
	// the test ends on the acknowledgement rather than on a PING that a second copy
	// could answer first.
	pi := testMQTTCheckPubMsgNoAck(t, c3, r3, topic, mqttPubQos1, []byte("gated"))
	if pi == 0 {
		t.Fatal("delivery carried no packet identifier")
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, c3, pi)
}

// A lifetime restore rejected by clustered contention (10164) is retried, not
// abandoned.
//
// Review finding: the restore save treated both CAS kinds as terminal, so
// transient contention left the record carrying the refused CONNECT's
// Clean=true / zero interval while memory held the restored one — and a restart
// before any later write read the record as disposable and discarded the
// session.
//
// A competing write discovered while a refused resume is being unwound hands the
// session over instead of restoring it locally.
//
// Review finding: the grant's own save can be the thing that shows the record moved
// past our base — and the code merely logged, then detached and armed a local expiry
// timer for a session it could no longer confirm it owned, which is the
// stale-write posture disposeForeignSessionLocked exists to prevent.
//
// A successful repair leaves no never-transmitted marker naming the durable it
// retired.
//
// Review finding: a delivery that ran out its restore-verdict wait while the OLD durable
// was still alive records a marker naming it; the lookup then reports that
// durable absent and the repair retires it. Nothing can ever consume that
// marker — the consumer will never deliver again — and resendPendingRedelivery
// now keeps markers when it NAKs them, so it would NAK a dead ack subject on
// every resume.
//
// Mutation check: drop the purge beside the charge refund and the marker
// survives.
func TestMQTTReconcileRepairPurgesRetiredDurableMarkers(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	o.MQTT.AckWait = time.Second // also the verdict-wait bound
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "retire-marker", "retire/marker", "retire.marker"
	c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
	oldDur := testReconcileConsDur(t, s, cid, sid)
	c.Close()
	testReconcileClientGone(t, s, cid)

	// The old durable is left ALIVE so it can actually push into the gate; the
	// lookup then reports it absent, which is what drives the repair. That is
	// the real race — a durable reaped between the subscribe and the answer.
	asm := testMQTTGetGlobalASM(t, s)
	asm.mu.Lock()
	asm.testResumeReconcileLookup = func(durables []string) ([]*ConsumerInfo, []bool, error) {
		testReconcileQoS1Publish(t, o, topic, []byte("in-flight"))
		time.Sleep(2 * time.Second) // past the gate bound: the delivery records itself
		infos := make([]*ConsumerInfo, len(durables))
		oks := make([]bool, len(durables))
		for i := range durables {
			oks[i] = true // absent
		}
		return infos, oks, nil
	}
	asm.mu.Unlock()
	defer func() {
		asm.mu.Lock()
		asm.testResumeReconcileLookup = nil
		asm.mu.Unlock()
	}()

	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	testMQTTFlush(t, c2, nil, r2)

	sess := testMQTTResidentSession(t, s, cid)
	sess.mu.Lock()
	var stranded []uint64
	for key := range sess.deferred {
		if key.jsDur == oldDur {
			stranded = append(stranded, key.sseq)
		}
	}
	newDur := ""
	if cc := sess.cons[sid]; cc != nil {
		newDur = cc.Durable
	}
	sess.mu.Unlock()
	if newDur == oldDur {
		t.Fatalf("the repair did not run; the test proved nothing (durable still %q)", oldDur)
	}
	if len(stranded) > 0 {
		t.Fatalf("markers %v survive for retired durable %q; nothing can ever consume them", stranded, oldDur)
	}
}

// A GRANTED resume persists the lifetime it was granted, so memory and record
// never disagree about the terms the session is running under.
//
// The requested Session Expiry Interval is deliberately not applied at rebind —
// that is what makes a refused resume harmless — so the grant point owns both
// applying it and writing it. Without that write the record would keep the
// PREVIOUS interval while the session ran under the new one, and a restart (or
// another broker) would resume, or expire, the session on the wrong terms.
//
// Mutation check: skip the grant-point save and the record below still carries
// the old interval.
func TestMQTTReconcileGrantedResumePersistsRequestedLifetime(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic = "grant-life", "grant/life"

	// A v5 session that never expires.
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: true,
		props: mqttV5ConnPropsSessionExpiry(mqttSessionNeverExpire)}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	if sp, reason, _ := testMQTTReadConnAckV5(t, r); reason != mqttReasonSuccess || sp {
		t.Fatalf("v5 CONNACK: sp=%v reason=%x", sp, reason)
	}
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: topic, opts: 1}})
	testMQTTFlush(t, c, nil, r)
	c.Close()
	testReconcileClientGone(t, s, cid)

	asm := testMQTTGetGlobalASM(t, s)
	if ps, _ := testReconcileRecord(t, asm, cid); ps.ExpiryInterval != mqttSessionNeverExpire {
		t.Fatalf("record before the reconnect has ExpiryInterval=%d, want never-expire", ps.ExpiryInterval)
	}

	// Resume asking for a FINITE interval: a real change of terms.
	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: false,
		props: mqttV5ConnPropsSessionExpiry(1800)}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	if sp, reason, _ := testMQTTReadConnAckV5(t, r2); reason != mqttReasonSuccess || !sp {
		t.Fatalf("resume CONNACK: sp=%v reason=%x", sp, reason)
	}
	testMQTTFlush(t, c2, nil, r2)

	sess := testMQTTResidentSession(t, s, cid)
	sess.mu.Lock()
	memExpiry := sess.expiryInterval
	sess.mu.Unlock()
	if memExpiry != 1800 {
		t.Fatalf("session runs under ExpiryInterval=%d, want the granted 1800", memExpiry)
	}
	ps, _ := testReconcileRecord(t, asm, cid)
	if ps.ExpiryInterval != 1800 {
		t.Fatalf("record carries ExpiryInterval=%d while the session runs under %d; a restart would resume it on the wrong terms",
			ps.ExpiryInterval, memExpiry)
	}
}

// A CLEARED session takes the requested lifetime immediately.
//
// Review finding: deferring the lifetime to the grant point was guarded on
// sessp, but a session cleared by Clean Start (or a legacy clean session, or an
// overdue record) is not resumed — and clear() does not reset expiryInterval or
// clean, so it kept the PREVIOUS session's terms. A client that clean-starts
// with Session Expiry Interval 0 would have had its new session outlive the
// connection it asked to end.
//
// Mutation check: drop the !sessp assignment at rebind and the session below
// keeps the old never-expire terms.
func TestMQTTReconcileClearedSessionTakesRequestedLifetime(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic = "cleared-life", "cleared/life"

	// A never-expiring session first.
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: true,
		props: mqttV5ConnPropsSessionExpiry(mqttSessionNeverExpire)}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	if _, reason, _ := testMQTTReadConnAckV5(t, r); reason != mqttReasonSuccess {
		t.Fatalf("v5 CONNACK reason=%x", reason)
	}
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: topic, opts: 1}})
	testMQTTFlush(t, c, nil, r)
	c.Close()
	testReconcileClientGone(t, s, cid)

	// Clean Start discards it and builds a fresh session that must end when this
	// connection does.
	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: true,
		props: mqttV5ConnPropsSessionExpiry(0)}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	if sp, reason, _ := testMQTTReadConnAckV5(t, r2); reason != mqttReasonSuccess || sp {
		t.Fatalf("clean-start CONNACK: sp=%v reason=%x", sp, reason)
	}
	testMQTTFlush(t, c2, nil, r2)

	sess := testMQTTResidentSession(t, s, cid)
	sess.mu.Lock()
	gotExpiry, gotClean := sess.expiryInterval, sess.clean
	sess.mu.Unlock()
	if gotExpiry != 0 || !gotClean {
		t.Fatalf("cleared session runs with expiry=%d clean=%v, want the requested 0/true", gotExpiry, gotClean)
	}
	asm := testMQTTGetGlobalASM(t, s)
	if ps, _ := testReconcileRecord(t, asm, cid); ps.ExpiryInterval != 0 {
		t.Fatalf("record carries ExpiryInterval=%d for a clean-start session, want 0", ps.ExpiryInterval)
	}

	// And it really does end at close: the next connect finds no session.
	c2.Close()
	testReconcileClientGone(t, s, cid)
	c3, r3 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: false,
		props: mqttV5ConnPropsSessionExpiry(3600)}, o.MQTT.Host, o.MQTT.Port)
	defer c3.Close()
	if sp, reason, _ := testMQTTReadConnAckV5(t, r3); reason != mqttReasonSuccess || sp {
		t.Fatalf("after a zero-expiry session closed: sp=%v reason=%x, want Session Present 0", sp, reason)
	}
}

// An ambiguous lifetime grant reaches the teardown decision ONLY on proof, and
// then it reaches it completely.
//
// Review finding: keeping the requested terms in memory while the write was
// unresolved meant the close path snapshotted THEM into the deferred disconnect
// (mqttDeferDisconnectEx), and applyDeferredDisconnect acts on that snapshot — so
// a requested interval of 0 whose outcome was unknown discarded a persistent
// session on nothing but a hopeful write. The parked action therefore carries the
// CONFIRMED lifetime, and only a settlement that proves the grant durable
// retargets it (retargetDeferredLifetime).
//
// Once that proof exists the granted terms DO apply, refused CONNACK or not: the
// lifetime is granted at the grant point, and the resolver settles an ambiguity by
// making exactly those bytes durable rather than by guessing them dead. The record
// then says "ends at disconnect", and the discharge honours it — which is the same
// outcome a landed original with a lost response always had.
//
// Mutation check: drop retargetDeferredLifetime from the grant's landed
// continuation and the parked action keeps a lifetime the record no longer states.
func TestMQTTReconcileAmbiguousGrantAppliesOnlyOnProof(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic = "grant-ambig", "grant/ambig"

	// A never-expiring v5 session with a subscription.
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: true,
		props: mqttV5ConnPropsSessionExpiry(mqttSessionNeverExpire)}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	if _, reason, _ := testMQTTReadConnAckV5(t, r); reason != mqttReasonSuccess {
		t.Fatalf("v5 CONNACK reason=%x", reason)
	}
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: topic, opts: 1}})
	testMQTTFlush(t, c, nil, r)
	c.Close()
	testReconcileClientGone(t, s, cid)

	// The reconnect asks for interval 0 — "end my session at this close" — and
	// its GRANT save is made ambiguous: issued, outcome unknown. The grant save
	// is the one that runs with the requested interval already applied, which is
	// what tells it apart from the accept save.
	var mu sync.Mutex
	var armed, suppressed bool
	restoreSave := setMQTTTestSessSaveHook(func(sess *mqttSession) error {
		if sess.id != cid {
			return nil
		}
		sess.mu.Lock()
		granting := sess.expiryInterval == 0
		sess.mu.Unlock()
		if !granting {
			return nil
		}
		mu.Lock()
		if !armed {
			armed = true
			mqttTestSessStoreSuppressV.Store(true)
		}
		mu.Unlock()
		return nil
	})
	defer restoreSave()
	restoreResult := setMQTTTestSessStoreResultHook(func(sess *mqttSession, resp *JSPubAckResponse, err error) (*JSPubAckResponse, error) {
		if sess.id != cid {
			return resp, err
		}
		mu.Lock()
		defer mu.Unlock()
		if armed && !suppressed {
			suppressed = true
			mqttTestSessStoreSuppressV.Store(false)
		}
		return resp, err
	})
	defer restoreResult()
	defer mqttTestSessStoreSuppressV.Store(false)

	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: false,
		props: mqttV5ConnPropsSessionExpiry(0)}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	// The refused grant now tells the client WHY before closing: generalising the
	// pre-CONNACK refusal signal was a roadmap item and it has landed. This asserts more
	// than the bare close it replaces, not less.
	testMQTTExpectRefusalThenDisconnect(t, c2, r2)
	testReconcileClientGone(t, s, cid)
	restoreSave()
	restoreResult()
	mu.Lock()
	fired := suppressed
	mu.Unlock()
	if !fired {
		t.Fatal("the ambiguous grant save never fired; the test proved nothing")
	}

	sess := testMQTTResidentSession(t, s, cid)
	if !sess.isSeqUncertain() {
		t.Fatal("the session should be unresolved after an ambiguous grant save")
	}
	// BEFORE any proof: the teardown the close path parked was captured against the
	// CONFIRMED lifetime, not the interval this refused CONNECT asked for. This is
	// the half that must never depend on a hopeful write.
	sess.mu.Lock()
	parked := sess.deferredDisconnect
	memExpiry := sess.expiryInterval
	sess.mu.Unlock()
	if parked == nil {
		t.Fatal("the close of an unresolved session must park its teardown")
	}
	if parked.expiryInterval != mqttSessionNeverExpire {
		t.Fatalf("the parked teardown carries ExpiryInterval=%d, want the CONFIRMED %d: an unproven grant reached the teardown decision",
			parked.expiryInterval, mqttSessionNeverExpire)
	}
	if memExpiry != mqttSessionNeverExpire {
		t.Fatalf("memory carries ExpiryInterval=%d while the grant is unresolved, want the confirmed %d",
			memExpiry, mqttSessionNeverExpire)
	}

	asm := testMQTTGetGlobalASM(t, s)
	if err := asm.lockSession(sess, nil); err != nil {
		t.Fatalf("lockSession: %v", err)
	}
	res := s.resolveUncertainSession(asm, sess)
	asm.unlockSession(sess)
	if res != mqttUncertainOurs {
		t.Fatalf("resolution = %v, want ours", res)
	}

	// AFTER the proof: the grant's own bytes are durable, so the record states
	// "ends at disconnect" and the discharge honours it. The session is gone, and a
	// retry gets a clean one — the grant-at-durability outcome, reached because the
	// write is now settled rather than guessed.
	asm.mu.RLock()
	_, resident := asm.sessions[cid]
	asm.mu.RUnlock()
	if resident {
		t.Fatal("a grant PROVEN durable ends the session at its close: the discharge must have discarded it")
	}
	if _, err := asm.jsa.loadSessionMsg(asm.domainTk, getHash(cid)); err == nil {
		t.Fatal("the discarded session must leave no record")
	} else if isErrorOtherThan(err, JSNoMessageFoundErr) {
		t.Fatalf("reading the discarded session's record: %v", err)
	}

	c3, r3 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: false,
		props: mqttV5ConnPropsSessionExpiry(mqttSessionNeverExpire)}, o.MQTT.Host, o.MQTT.Port)
	defer c3.Close()
	if sp, reason, _ := testMQTTReadConnAckV5(t, r3); reason != mqttReasonSuccess || sp {
		t.Fatalf("retry after a granted zero interval: sp=%v reason=%x, want Session Present 0", sp, reason)
	}
}

// The LANDED half of an ambiguous lifetime grant: a grant that really did
// reach the stream must take effect on the teardown the close path parked
// while its outcome was unknown.
//
// Review finding: the not-landed case was fixed by keeping the CONFIRMED terms,
// but that left the landed case inconsistent — mqttDeferDisconnectEx had already
// snapshotted the old interval, and applyDeferredDisconnect decides discard and
// timer behavior from that snapshot rather than from the session, so the
// outcome depended on whether the close or the readback ran first.
//
// Mutation check: drop the retargeting in the landed continuation and the
// session below survives a granted interval of 0.
func TestMQTTReconcileLandedAmbiguousGrantAppliesToTeardown(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic = "grant-landed", "grant/landed"

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: true,
		props: mqttV5ConnPropsSessionExpiry(mqttSessionNeverExpire)}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	if _, reason, _ := testMQTTReadConnAckV5(t, r); reason != mqttReasonSuccess {
		t.Fatalf("v5 CONNACK reason=%x", reason)
	}
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: topic, opts: 1}})
	testMQTTFlush(t, c, nil, r)
	c.Close()
	testReconcileClientGone(t, s, cid)

	// The grant save LANDS, but its response is lost: the store goes through and
	// only its result is rewritten. That is the half the previous test could not
	// produce.
	var mu sync.Mutex
	var lost bool
	restoreResult := setMQTTTestSessStoreResultHook(func(sess *mqttSession, resp *JSPubAckResponse, err error) (*JSPubAckResponse, error) {
		if sess.id != cid || err != nil || resp == nil {
			return resp, err
		}
		sess.mu.Lock()
		granting := sess.expiryInterval == 0
		sess.mu.Unlock()
		mu.Lock()
		defer mu.Unlock()
		if !granting || lost {
			return resp, err
		}
		lost = true
		return nil, errors.New("simulated lost grant-save response")
	})
	defer restoreResult()

	// Requested: "end my session when this connection closes".
	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: false,
		props: mqttV5ConnPropsSessionExpiry(0)}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	// The refused grant now tells the client WHY before closing: generalising the
	// pre-CONNACK refusal signal was a roadmap item and it has landed. This asserts more
	// than the bare close it replaces, not less.
	testMQTTExpectRefusalThenDisconnect(t, c2, r2)
	testReconcileClientGone(t, s, cid)
	restoreResult()
	mu.Lock()
	fired := lost
	mu.Unlock()
	if !fired {
		t.Fatal("the lost-response injection never fired; the test proved nothing")
	}

	sess := testMQTTResidentSession(t, s, cid)
	asm := testMQTTGetGlobalASM(t, s)
	if err := asm.lockSession(sess, nil); err != nil {
		t.Fatalf("lockSession: %v", err)
	}
	res := s.resolveUncertainSession(asm, sess)
	asm.unlockSession(sess)
	if res != mqttUncertainOurs {
		t.Fatalf("resolution = %v, want ours", res)
	}

	// The grant landed, so the session really was granted "ends at close" — and
	// the teardown parked before that was known must honor it.
	checkFor(t, 5*time.Second, 25*time.Millisecond, func() error {
		asm.mu.RLock()
		_, resident := asm.sessions[cid]
		asm.mu.RUnlock()
		if resident {
			return fmt.Errorf("the session is still resident despite a granted interval of 0")
		}
		if _, err := asm.jsa.loadSessionMsg(asm.domainTk, getHash(cid)); err == nil {
			return fmt.Errorf("the session record still exists despite a granted interval of 0")
		}
		return nil
	})
}

// A teardown parked while a write was unresolved is discharged once that write
// resolves, even when the resolution comes from an off-readLoop resolver.
//
// Review finding: resolveUncertainNow acted only on a FOREIGN verdict. After
// "ours" it cleared the uncertainty and left any parked deferred disconnect in
// place — and from that moment nothing would ever discharge it, because the
// periodic pass skips a session that is no longer uncertain and the next
// CONNECT skips resolution for the same reason. The session would never arm its
// expiry and never publish its Will.
//
// Mutation check: drop the dischargeDeferredIfUnbound call and the session below
// still holds its parked action, with no expiry timer, after resolution.
func TestMQTTReconcileResolvedSessionDischargesParkedTeardown(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "park-discharge", "park/discharge", "park.discharge"
	hash := getHash(cid)

	// A finite-expiry v5 session, so the discharge has an observable product:
	// a persisted disconnect time and an armed expiry timer.
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: true,
		props: mqttV5ConnPropsSessionExpiry(3600)}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	if _, reason, _ := testMQTTReadConnAckV5(t, r); reason != mqttReasonSuccess {
		t.Fatalf("v5 CONNACK reason=%x", reason)
	}
	testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: topic, opts: 1}})
	testMQTTFlush(t, c, nil, r)
	oldDur := testReconcileConsDur(t, s, cid, sid)
	c.Close()
	testReconcileClientGone(t, s, cid)

	// Reconnect and make the REPAIR save ambiguous, so the session is unresolved
	// when the refused connection closes and its teardown is parked.
	asm := testMQTTGetGlobalASM(t, s)
	testReconcileDeleteConsumer(t, asm, oldDur)
	var mu sync.Mutex
	var armed, suppressed bool
	restoreSave := setMQTTTestSessSaveHook(func(sess *mqttSession) error {
		if sess.id != cid || !testReconcileIsRepairSave(sess, sid, oldDur) {
			return nil
		}
		mu.Lock()
		if !armed {
			armed = true
			mqttTestSessStoreSuppressV.Store(true)
		}
		mu.Unlock()
		return nil
	})
	defer restoreSave()
	restoreResult := setMQTTTestSessStoreResultHook(func(sess *mqttSession, resp *JSPubAckResponse, err error) (*JSPubAckResponse, error) {
		if sess.id != cid {
			return resp, err
		}
		mu.Lock()
		defer mu.Unlock()
		if armed && !suppressed {
			suppressed = true
			mqttTestSessStoreSuppressV.Store(false)
		}
		return resp, err
	})
	defer restoreResult()
	defer mqttTestSessStoreSuppressV.Store(false)

	c2, r2 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: false,
		props: mqttV5ConnPropsSessionExpiry(3600)}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	// The reconciliation refusals used to write NO PACKET AT ALL, and this fixture pinned
	// that. The pre-CONNACK-signal item replaced it: a v5 refusal now says WHY. This helper
	// asserts strictly more than the bare close did — a failure reason AND Session Present 0
	// AND the close — so what the fixture is really about is unchanged.
	testMQTTExpectRefusalThenDisconnect(t, c2, r2)
	testReconcileClientGone(t, s, cid)
	restoreSave()
	restoreResult()
	mu.Lock()
	fired := suppressed
	mu.Unlock()
	if !fired {
		t.Fatal("the ambiguous repair save never fired; the test proved nothing")
	}

	sess := testMQTTResidentSession(t, s, cid)
	if !sess.isSeqUncertain() {
		t.Fatal("the session should be unresolved after an ambiguous repair save")
	}

	// Resolve the way an off-readLoop writer does — the path that used to leave
	// the parked teardown behind forever.
	sess.resolveUncertainNow(asm.jsa.c)

	checkFor(t, 5*time.Second, 25*time.Millisecond, func() error {
		sess.mu.Lock()
		parked := sess.deferredDisconnect != nil
		disconnectedAt := sess.disconnectedAt
		sess.mu.Unlock()
		if parked {
			return fmt.Errorf("the parked teardown was never discharged; nothing else will ever do it")
		}
		if disconnectedAt == 0 {
			return fmt.Errorf("the discharge did not record the disconnect time")
		}
		asm.mu.RLock()
		_, timer := asm.pendingExpiries[hash]
		asm.mu.RUnlock()
		if !timer {
			return fmt.Errorf("the discharge did not arm the finite expiry")
		}
		return nil
	})
}

// Resolution and discharge are ONE step: an off-readLoop resolver that cannot
// take the ownership gate must leave the session uncertain rather than resolve
// it and hand the parked teardown to nobody.
//
// Review finding: clearing the uncertainty first leaves a window in which a
// reconnect binds — and that reconnect skips resolution precisely because the
// session is no longer uncertain, so the action is stranded permanently. The
// gate is what makes the pair atomic, and losing it means a CONNECT is already
// in flight and will resolve (and discharge) the session itself.
//
// Mutation check: resolve without taking the gate and this test sees the
// session resolved with its teardown still parked.
func TestMQTTReconcileResolveDefersToAnInFlightConnect(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "resolve-gate", "resolve/gate", "resolve.gate"
	c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
	oldDur := testReconcileConsDur(t, s, cid, sid)
	c.Close()
	testReconcileClientGone(t, s, cid)

	// Park a teardown behind an ambiguous repair save, exactly as the previous
	// test does.
	asm := testMQTTGetGlobalASM(t, s)
	testReconcileDeleteConsumer(t, asm, oldDur)
	var mu sync.Mutex
	var armed, suppressed bool
	restoreSave := setMQTTTestSessSaveHook(func(sess *mqttSession) error {
		if sess.id != cid || !testReconcileIsRepairSave(sess, sid, oldDur) {
			return nil
		}
		mu.Lock()
		if !armed {
			armed = true
			mqttTestSessStoreSuppressV.Store(true)
		}
		mu.Unlock()
		return nil
	})
	defer restoreSave()
	restoreResult := setMQTTTestSessStoreResultHook(func(sess *mqttSession, resp *JSPubAckResponse, err error) (*JSPubAckResponse, error) {
		if sess.id != cid {
			return resp, err
		}
		mu.Lock()
		defer mu.Unlock()
		if armed && !suppressed {
			suppressed = true
			mqttTestSessStoreSuppressV.Store(false)
		}
		return resp, err
	})
	defer restoreResult()
	defer mqttTestSessStoreSuppressV.Store(false)

	testReconcileRefusedConnect(t, o, cid)
	testReconcileClientGone(t, s, cid)
	restoreSave()
	restoreResult()
	mu.Lock()
	fired := suppressed
	mu.Unlock()
	if !fired {
		t.Fatal("the ambiguous repair save never fired; the test proved nothing")
	}

	sess := testMQTTResidentSession(t, s, cid)
	sess.mu.Lock()
	parked := sess.deferredDisconnect != nil
	sess.mu.Unlock()
	if !parked {
		t.Fatal("the close should have parked a teardown while the session was unresolved")
	}

	// Hold the ownership gate, standing in for a CONNECT in flight.
	if err := asm.lockSession(sess, nil); err != nil {
		t.Fatalf("lockSession: %v", err)
	}
	res := sess.resolveUncertainNow(asm.jsa.c)
	asm.unlockSession(sess)

	if res != mqttUncertainUnresolved {
		t.Fatalf("resolution = %v while the gate was held, want unresolved: resolving here would strand the parked teardown", res)
	}
	if !sess.isSeqUncertain() {
		t.Fatal("the session was resolved without the gate; a reconnect binding now would never discharge its teardown")
	}
	sess.mu.Lock()
	stillParked := sess.deferredDisconnect != nil
	sess.mu.Unlock()
	if !stillParked {
		t.Fatal("the parked teardown was consumed by a resolver that did not hold the gate")
	}

	// With the gate free, the same call resolves and discharges.
	sess.resolveUncertainNow(asm.jsa.c)
	checkFor(t, 5*time.Second, 25*time.Millisecond, func() error {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if sess.deferredDisconnect != nil {
			return fmt.Errorf("the teardown is still parked after an ungated resolution")
		}
		return nil
	})
}

// The ownership gate is taken UNCONDITIONALLY, not only when a teardown is
// already parked.
//
// Review finding: sampling "is anything parked?" and gating on the answer is a
// check-then-act. A close holding that same gate can park an action and unbind
// the session immediately afterwards, and the ungated resolver then clears the
// uncertainty and discharges (or strands) it with no serialization against a
// reconnect. Whether a discharge will be needed is simply not knowable before
// the resolution.
//
// This pins the case the unbound test cannot: a session that is BOUND when the
// resolver samples it. With the gate held, resolution must defer.
//
// Mutation check: gate only when something is already parked (the sampled
// version) and this test resolves through a held gate.
func TestMQTTReconcileResolveAlwaysTakesTheGate(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic = "gate-always", "gate/always"
	c, r := testReconcileSubscribe(t, o, cid, topic, 1)
	defer c.Close()
	testMQTTFlush(t, c, nil, r)

	sess := testMQTTResidentSession(t, s, cid)
	asm := testMQTTGetGlobalASM(t, s)

	// A BOUND session carrying an unresolved write, and nothing parked: the
	// state in which the sampled version skips the gate entirely.
	sess.mu.Lock()
	bound := sess.c
	testMarkUncertainLocked(sess, sess.seq, []byte("an attempt that did not land"))
	parked := sess.deferredDisconnect
	sess.mu.Unlock()
	if bound == nil || parked != nil {
		t.Fatalf("precondition: want a bound session with nothing parked (bound=%v parked=%v)", bound != nil, parked != nil)
	}

	// Somebody else holds the gate — a CONNECT, a teardown, an expiry pass.
	if err := asm.lockSession(sess, bound); err != nil {
		t.Fatalf("lockSession: %v", err)
	}
	res := sess.resolveUncertainNow(asm.jsa.c)
	asm.unlockSession(sess)

	if res != mqttUncertainUnresolved {
		t.Fatalf("resolution = %v while the gate was held, want unresolved: resolving here is not serialized against a close parking a teardown", res)
	}
	if !sess.isSeqUncertain() {
		t.Fatal("the write was resolved without the ownership gate")
	}

	// With the gate free it resolves normally.
	if res := sess.resolveUncertainNow(asm.jsa.c); res != mqttUncertainOurs {
		t.Fatalf("resolution with a free gate = %v, want ours", res)
	}
	if sess.isSeqUncertain() {
		t.Fatal("the session is still uncertain after an ungated resolution")
	}
}

// A close that loses the ownership gate to an uncertain-write resolver parks
// its teardown instead of abandoning it.
//
// Review finding: the resolver now holds the gate across a JetStream readback
// (up to the request timeout), while the close path retried for only a second
// and read exhaustion as "another client rebound" — silently dropping the whole
// teardown of a session that was still its own: no detach, no persisted
// disconnect time, no expiry timer, no Will. Contention and rebind are
// different verdicts, and only the second forfeits the teardown.
//
// Mutation check: treat exhaustion as rebind again (return after
// mqttPublishOwedWill without the owner check) and the close never parks. And the
// contention is asserted, not assumed: the close must take the ungated park and
// commit its action while the resolver still holds the gate, so a resolver that
// skipped the gate (the close then wins it and parks gated) fails here too.
func TestMQTTReconcileCloseParksTeardownWhenResolverHoldsGate(t *testing.T) {
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid = "gate-close"
	hash := getHash(cid)

	// A BOUND finite-expiry session, so the discharged teardown has observable
	// products: a disconnect time and an armed expiry timer.
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: cid, cleanStart: true,
		props: mqttV5ConnPropsSessionExpiry(300)}, o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	if _, reason, _ := testMQTTReadConnAckV5(t, r); reason != mqttReasonSuccess {
		t.Fatalf("v5 CONNACK reason=%x", reason)
	}
	testMQTTFlush(t, c, nil, r)

	sess := testMQTTResidentSession(t, s, cid)
	asm := testMQTTGetGlobalASM(t, s)

	// An unresolved write whose readback will classify OURS (the base matches
	// the record), so resolution ends in a discharge rather than a disposition.
	sess.mu.Lock()
	testMarkUncertainLocked(sess, sess.seq, []byte("attempt that did not land"))
	sess.mu.Unlock()

	// Hold the resolver inside its readback, so inside the gate, until the close has
	// parked; signal once it is there. Only the resolver's own read of the record: the
	// account's startup sweeps read it too, without the gate, and their read releasing
	// the barrier would let the close run before there is any contention.
	record := mqttSessStreamSubjectPrefix + asm.domainTk + hash
	var resolver atomic.Uint64
	inReadback := make(chan struct{}, 1)
	release := make(chan struct{})
	releaseResolver := sync.OnceFunc(func() { close(release) })
	restoreLoad := setMQTTTestLoadLastMsgHook(func(stream, subject string) error {
		if !testSessionFamily(stream, subject) || subject != record {
			return nil
		}
		if id := resolver.Load(); id == 0 || !testRunningOn(id) {
			return nil
		}
		select {
		case inReadback <- struct{}{}:
		default:
		}
		<-release
		return nil
	})
	defer restoreLoad()

	// The close's UNGATED park, which only a close that lost the gate takes.
	ungatedPark := make(chan struct{}, 1)
	asm.mu.Lock()
	asm.testBeforeUngatedPark = func(clientID string) {
		if clientID != cid {
			return
		}
		select {
		case ungatedPark <- struct{}{}:
		default:
		}
	}
	asm.mu.Unlock()
	defer func() {
		asm.mu.Lock()
		asm.testBeforeUngatedPark = nil
		asm.mu.Unlock()
	}()

	// The resolver's goroutine names itself and waits, so that a foreign read of the
	// record can be made while the barrier is armed for the resolver: it must not reach
	// the barrier.
	done := make(chan mqttUncertainResolution, 1)
	ready := make(chan struct{})
	start := make(chan struct{})
	startResolver := sync.OnceFunc(func() { close(start) })
	resolverDone := make(chan struct{})
	go func() {
		defer close(resolverDone)
		resolver.Store(testGoroutineID())
		close(ready)
		<-start
		done <- sess.resolveUncertainNow(asm.jsa.c)
	}()
	// Released and joined on every path, before the server shuts down.
	defer func() {
		startResolver()
		releaseResolver()
		<-resolverDone
	}()
	<-ready
	foreign := make(chan error, 1)
	go func() {
		_, err := asm.jsa.loadSessionMsg(asm.domainTk, hash)
		foreign <- err
	}()
	select {
	case err := <-foreign:
		if err != nil {
			t.Fatalf("fixture: the foreign read of the record failed: %v", err)
		}
	case <-inReadback:
		t.Fatal("fixture: a read that was not the resolver's reached the barrier")
	case <-time.After(10 * time.Second):
		t.Fatal("fixture: the foreign read of the record never returned")
	}
	select {
	case <-inReadback:
		t.Fatal("fixture: a read that was not the resolver's reached the barrier")
	default:
	}
	startResolver()
	select {
	case <-inReadback:
	case <-time.After(10 * time.Second):
		t.Fatal("the resolver never reached its readback")
	}

	// The connection closes while the resolver holds the gate. The teardown must
	// classify the contention and PARK, not forfeit: it takes the ungated park, and the
	// parked action is committed while the resolver still holds the gate.
	c.Close()

	select {
	case <-ungatedPark:
	case <-time.After(10 * time.Second):
		t.Fatal("the close never took the ungated park: it did not meet the resolver's gate")
	}
	checkFor(t, 10*time.Second, 25*time.Millisecond, func() error {
		sess.mu.Lock()
		parked := sess.deferredDisconnect != nil
		sess.mu.Unlock()
		if !parked {
			return fmt.Errorf("the close has not parked its teardown while the resolver holds the gate")
		}
		return nil
	})
	releaseResolver()

	select {
	case res := <-done:
		if res != mqttUncertainOurs {
			t.Fatalf("resolution = %v, want ours", res)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the resolver never finished")
	}

	// The parked teardown was discharged by the resolver before it released the
	// gate: detached, disconnect time persisted, finite expiry armed.
	checkFor(t, 10*time.Second, 25*time.Millisecond, func() error {
		sess.mu.Lock()
		bound := sess.c != nil
		parked := sess.deferredDisconnect != nil
		disconnectedAt := sess.disconnectedAt
		sess.mu.Unlock()
		if bound {
			return fmt.Errorf("the closed client is still bound: the teardown was read as a rebind and dropped")
		}
		if parked {
			return fmt.Errorf("the parked teardown was never discharged")
		}
		if disconnectedAt == 0 {
			return fmt.Errorf("no disconnect time was persisted")
		}
		asm.mu.RLock()
		_, timer := asm.pendingExpiries[hash]
		asm.mu.RUnlock()
		if !timer {
			return fmt.Errorf("the finite expiry was never armed")
		}
		return nil
	})
	smsg, err := asm.jsa.loadSessionMsg(asm.domainTk, hash)
	if err != nil {
		t.Fatalf("load the session record: %v", err)
	}
	var ps mqttPersistedSession
	if err := json.Unmarshal(smsg.Data, &ps); err != nil {
		t.Fatalf("decode the session record: %v", err)
	}
	if ps.DisconnectedAt == 0 {
		t.Fatal("the stored record carries no disconnect time: the discharge persisted nothing")
	}
}

// A park refused because the session is not uncertain restores the Will it
// consumed, so the ordinary teardown that follows still publishes it.
//
// The refusal path: the close loses the gate to some bounded holder, the
// session is NOT unresolved, so the atomic check declines to park and the close
// goes back to retaking the gate. Building the action consumed the Will
// (mqttTakeWillLocked); without putting it back, the ordinary teardown finds
// the disposition already discharged and the Will silently vanishes.
//
// Mutation checks: drop the restoration (the Will is never published) or park
// unconditionally (the action strands on a resolved session, taking the Will
// with it) — both leave the watcher below empty.
func TestMQTTReconcileRefusedParkRestoresTheWill(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, willTopic = "park-will", "park/will"

	// A watcher for the Will topic.
	wc, wr := testMQTTConnect(t, &mqttConnInfo{clientID: "park-will-watch", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
	defer wc.Close()
	testMQTTCheckConnAck(t, wr, mqttConnAckRCConnectionAccepted, false)
	testMQTTSub(t, 1, wc, wr, []*mqttFilter{{filter: willTopic, qos: 1}}, []byte{1})
	testMQTTFlush(t, wc, nil, wr)

	// A bound session carrying a Will, with NOTHING unresolved about it.
	c, r := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: true,
		will: &mqttWill{topic: []byte(willTopic), message: []byte("boom"), qos: 1}},
		o.MQTT.Host, o.MQTT.Port)
	defer c.Close()
	testMQTTCheckConnAck(t, r, mqttConnAckRCConnectionAccepted, false)
	testMQTTFlush(t, c, nil, r)

	sess := testMQTTResidentSession(t, s, cid)
	asm := testMQTTGetGlobalASM(t, s)
	sess.mu.Lock()
	bound := sess.c
	sess.mu.Unlock()
	if bound == nil {
		t.Fatal("precondition: the session must be bound")
	}

	// Hold the gate as the bound owner — a stand-in for any bounded holder —
	// long enough that the close exhausts at least one retry round, attempts the
	// park, is refused (not uncertain), restores the Will, and loops.
	if err := asm.lockSession(sess, bound); err != nil {
		t.Fatalf("lockSession: %v", err)
	}
	release := time.AfterFunc(2500*time.Millisecond, func() { asm.unlockSession(sess) })
	defer release.Stop()

	// An abrupt close: the Will is owed immediately.
	c.Close()

	// Once the gate frees, the ordinary teardown runs and the Will — restored by
	// every refused park along the way — is published.
	pi := testMQTTCheckPubMsgNoAck(t, wc, wr, willTopic, mqttPubQos1, []byte("boom"))
	if pi == 0 {
		t.Fatal("the Will arrived without a packet identifier")
	}
	testMQTTSendPIPacket(mqttPacketPubAck, t, wc, pi)
	testMQTTFlush(t, wc, nil, wr)

	// And nothing was left parked on the resolved session.
	sess.mu.Lock()
	parked := sess.deferredDisconnect != nil
	sess.mu.Unlock()
	if parked {
		t.Fatal("an action was parked on a session that was never unresolved")
	}
}

// A RESUME REPAIR'S NAME CLAIM SURVIVES CONTENTION. The repair claims its replacement consumer's
// name through an authority batch; a concurrent authority write landing between the claim's read
// and its commit makes that attempt positively stale, and the claim re-attempts from a fresh read
// instead of refusing the CONNECT. The contending write here rewrites the authority record
// unchanged, which moves its sequence exactly as a background writer's commit does.
//
// Mutation: the claim makes one attempt -> the CONNECT is refused.
func TestMQTTReconcileRepairClaimSurvivesContention(t *testing.T) {
	t.Parallel()
	o := testMQTTDefaultOptions()
	s := testMQTTRunServer(t, o)
	defer testMQTTShutdownServer(s)

	const cid, topic, sid = "repair-contended", "repair/contended", "repair.contended"
	c, _ := testReconcileSubscribe(t, o, cid, topic, 1)
	oldDur := testReconcileConsDur(t, s, cid, sid)
	takeovers := testReconcileCountTakeovers(t, s, cid)
	c.Close()
	testReconcileClientGone(t, s, cid)
	asm := testMQTTGetGlobalASM(t, s)
	testReconcileDeleteConsumer(t, asm, oldDur)

	var attempts, contended atomic.Int32
	testArmTransitionSeam(t, &asm.jsa, func(tr *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
		if tr.Attempt.ID != cid || tr.Attempt.Kind != mqttTransitionProvisionResource {
			return send()
		}
		if attempts.Add(1) == 1 {
			subj := mqttOutboundAuthoritySubject(getHash(cid))
			smsg, err := asm.jsa.loadLastMsgFor(mqttSessStreamName, subj)
			if err != nil || smsg == nil {
				t.Errorf("reading the authority to contend on: %v", err)
				return send()
			}
			if _, err := asm.jsa.storeMsg(subj, -1, smsg.Data); err != nil {
				t.Errorf("contending on the authority: %v", err)
				return send()
			}
			contended.Store(1)
		}
		return send()
	})

	c2, r2 := testMQTTConnect(t, &mqttConnInfo{clientID: cid, cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
	defer c2.Close()
	testMQTTCheckConnAck(t, r2, mqttConnAckRCConnectionAccepted, true)
	testReconcileExpectNoTakeover(t, takeovers, cid)
	if contended.Load() != 1 || attempts.Load() < 2 {
		t.Fatalf("fixture: %d claim attempt(s), contended %v: the contention never cost an attempt",
			attempts.Load(), contended.Load() == 1)
	}
	testReconcileQoS1Publish(t, o, topic, []byte("repaired"))
	testReconcileExpectQoS1(t, c2, r2, topic, []byte("repaired"))
}
