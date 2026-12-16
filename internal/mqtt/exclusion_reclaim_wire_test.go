//go:build mqtt_fulltests

// The wire half of the reclamation tests.
//
// It lives behind the full-suite tag because that is where the real broker, the real client
// connection and the real delivery helpers are. The in-memory fixtures beside it can show
// what the pass DECIDES; only these can show what the client actually receives, and the
// licence this change rests on is a claim about the client's socket.

package mqtt

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// THE POST-ABSENCE CREATE, ON THE WIRE, which is the schedule the design's licence rests on.
//
// A DISPLACED writer creates on a subject the current owner just read as empty, with no
// local reassertion, and the pass then lifts and returns the identifier to the allocator.
// The licence says that is safe because neither post-absence creator describes an
// outstanding client exchange: the tombstone is `Cancelled` by construction, and a fresh
// allocation is untransmitted at create time, with `beginSendLocked` requiring local pending
// state and connection ownership before anything reaches the wire.
//
// THE ASSERTION IS ON THE CLIENT'S SOCKET, not on broker state, because that is where the
// harm would be: one packet identifier carrying two exchanges the client has not completed.
//
// The exclusion is installed on an identifier with NO PRIOR EXCHANGE. An earlier revision
// stranded a completed exchange's own identifier instead, and spent three attempts racing
// that exchange's terminal cleanup, which re-created the register under the fixture. The
// schedule under test needs neither a prior exchange nor that race: what it needs is an
// excluded identifier, a real record appearing after an honest empty read, and a real
// delivery contending for it.
func TestMQTTExclusionReclaimWireSafetyUnderADisplacedWriterCreate(t *testing.T) {
	for _, tc := range []struct {
		name      string
		cancelled bool
		delivers  bool
		why       string
	}{
		{
			name:      "a displaced tombstone create",
			cancelled: true,
			delivers:  true,
			why: "a cancelled record describes a delivery that was NEVER transmitted, so the allocation may " +
				"replace the occupant and the exchange goes out normally",
		},
		{
			name:      "a displaced fresh allocation create",
			cancelled: false,
			delivers:  false,
			why: "a live displaced record is durably fenced by the create-only CAS, so the allocation on the " +
				"contested identifier is refused and the delivery goes out under ANOTHER identifier, never " +
				"under the contested one",
		},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			o := testMQTTDefaultOptions()
			s := testMQTTRunServer(t, o)
			defer testMQTTShutdownServer(s)

			sub, subr := testMQTTConnect(t, &mqttConnInfo{clientID: "excl-wire-sub", cleanSess: false}, o.MQTT.Host, o.MQTT.Port)
			defer sub.Close()
			testMQTTCheckConnAck(t, subr, mqttConnAckRCConnectionAccepted, false)
			// QoS 2: what this decides is the allocation's create-only CAS on the register subject,
			// the durable path's fence. A QoS 1 fast allocation writes no register; its contest with a
			// durable record is decided at the next resume, where durable custody keeps the
			// identifier ("The QoS 1 fast path", restore).
			testMQTTSub(t, 1, sub, subr, []*mqttFilter{{filter: "excl/wire", qos: 2}}, []byte{2})
			testMQTTFlush(t, sub, nil, subr)

			pub, pubr := testMQTTConnect(t, &mqttConnInfo{clientID: "excl-wire-pub", cleanSess: true}, o.MQTT.Host, o.MQTT.Port)
			defer pub.Close()
			testMQTTCheckConnAck(t, pubr, mqttConnAckRCConnectionAccepted, false)

			sess := testMQTTGetClient(t, s, "excl-wire-sub").mqtt.sess
			as := sess.asm

			// An identifier with no exchange behind it, so the subject is genuinely empty
			// and nothing else is operating on it.
			const strandedPI = uint16(4242)
			subject := func() string {
				sess.mu.Lock()
				defer sess.mu.Unlock()
				return sess.inflightSubjectLocked(strandedPI)
			}()
			if subject == _EMPTY_ {
				t.Fatal("fixture error: the session could not name a slot subject")
			}
			if _, smsg, lerr := as.loadInflightRecord(subject); lerr != nil || smsg != nil {
				t.Fatalf("fixture error: the subject is not empty: smsg=%v err=%v", smsg, lerr)
			}

			// THE DISCLOSED CLASS: the register is gone, its absence was never proven, and
			// the exclusion stands with nothing left to lift it.
			sess.mu.Lock()
			sess.excludeIdentifierLocked(strandedPI, subject, mqttNewInflightNonce())
			sess.mu.Unlock()

			// THE DISPLACED CREATE IS A REAL WRITE, through the production create-only CAS
			// boundary — the same expectSeq-0 write markInflightRegisterCancelledPending and
			// the allocation pair use — landing from INSIDE the pass's read: after the
			// subject was observed empty and before the lift. A fabricated loader answer
			// would prove nothing, because the question is whether a record that actually
			// PERSISTS can reach the client.
			var once sync.Once
			var reads, created int32
			as.mu.Lock()
			as.testInflightLoad = func(loaded string) (*mqttInflightRecord, *StoredMsg, error) {
				if loaded != subject {
					return nil, nil, nil
				}
				atomic.AddInt32(&reads, 1)
				once.Do(func() {
					displaced := freshRegisterLineage(&mqttInflightRecord{
						State: mqttInflightPublish, PI: strandedPI, Dur: "$MQTT_displaced",
						Seq: 77, QoS: 1, Nonce: mqttNewInflightNonce(), Cancelled: tc.cancelled,
					})
					store := as.storeInflightCAS
					if tc.cancelled {
						// issue #90 (consult C4): the displaced cancellation create is a PENDING
						// FENCE and carries its written provenance. The generic sink refuses
						// that provenance by design, so the create-only write goes to the raw
						// JSA boundary, which validates it as the fence form.
						displaced.CancelOrigin = mqttCancelOriginPendingCreate
						store = as.jsa.storeInflightCAS
					}
					if _, err := store(subject, 0, displaced); err != nil {
						t.Errorf("the displaced create did not land: %v", err)
						return
					}
					atomic.AddInt32(&created, 1)
				})
				// The honest absence the lift acts on: this read observed the subject
				// BEFORE the displaced write above landed.
				return nil, nil, nil
			}
			as.mu.Unlock()

			sess.runExclusionReclaim(mqttExclusionReclaimDelay)

			as.mu.Lock()
			as.testInflightLoad = nil
			as.mu.Unlock()

			// THE FIXTURE MUST REACH ITS ROUTE. Without these the test would pass just as
			// happily against a pass that never ran, which is the vacuity this replaced.
			if atomic.LoadInt32(&reads) == 0 {
				t.Fatal("fixture error: the pass never read the bound subject")
			}
			if atomic.LoadInt32(&created) == 0 {
				t.Fatal("fixture error: the displaced writer created nothing, so no post-absence record was raced")
			}
			if cur, smsg, lerr := as.loadInflightRecord(subject); lerr != nil || smsg == nil || cur == nil {
				t.Fatalf("the displaced record is not on the subject: cur=%v smsg=%v err=%v", cur, smsg, lerr)
			}
			held := func() bool {
				sess.mu.Lock()
				defer sess.mu.Unlock()
				return slotExclusionHeldLocked(sess.sendsInFlight[strandedPI])
			}()
			if held {
				t.Fatal("fixture error: the honest absence did not lift, so the displaced create was never raced")
			}

			// AIM THE ALLOCATOR AT THE RECLAIMED IDENTIFIER, so the next delivery contends
			// for the very subject the displaced writer now occupies.
			//
			// Whether it WINS that identifier is deliberately not asserted: over a cancelled
			// tombstone the allocation may replace the occupant, while over a live displaced
			// record the create-only CAS refuses and the allocator moves on. Both are safe,
			// and the difference is the durable fence showing through. What the licence
			// claims — and all it claims — is that the client is never left holding one
			// identifier for two exchanges.
			sess.mu.Lock()
			sess.last_pi = strandedPI - 1
			sess.mu.Unlock()

			// THE CONTENDED ALLOCATION MUST ACTUALLY BE ATTEMPTED. Silence on the socket is
			// not evidence on its own — it passes just as well if the delivery never got as
			// far as the store — so the withheld arm waits for a real write attempt against
			// the contested subject before concluding anything from the quiet.
			attempted := make(chan struct{})
			var attemptOnce sync.Once
			if !tc.delivers {
				// OBSERVE, do not fabricate: the seam records that an admission batch carrying a
				// member on the contested subject was attempted and then performs the REAL commit,
				// so the refusal below is the production create-only CAS refusing, not the fixture
				// standing in for it. Since issue #107 the register is created only inside the
				// admission's authority batch, so that batch is where the attempt shows. Installed
				// only on this arm, because the delivering arm needs the untouched admission.
				commit := func(at *mqttAuthorityTransition, send func() (uint64, error)) (uint64, error) {
					if at.Attempt != nil && at.Attempt.ID == "excl-wire-sub" {
						for _, m := range at.Extra {
							if m.subj == subject {
								attemptOnce.Do(func() { close(attempted) })
							}
						}
					}
					return send()
				}
				as.jsa.testTransitionCommit.Store(&commit)
				defer as.jsa.testTransitionCommit.Store(nil)
			}

			testMQTTPublish(t, pub, pubr, 2, false, false, "excl/wire", 2, []byte("second"))
			var deliveredPI uint16
			if tc.delivers {
				secondPI := testMQTTCheckPubMsg(t, sub, subr, "excl/wire", mqttPubQoS2, []byte("second"))
				deliveredPI = secondPI
				if secondPI == 0 {
					t.Fatalf("the delivery never reached the client: %s", tc.why)
				}
				// ON THE RECLAIMED IDENTIFIER: accepting any identifier would let the test
				// pass without the contended allocation ever happening.
				if secondPI != strandedPI {
					t.Fatalf("the delivery took identifier %d, not the reclaimed %d, so the contested subject "+
						"was never allocated against: %s", secondPI, strandedPI, tc.why)
				}
			} else {
				select {
				case <-attempted:
				case <-time.After(5 * time.Second):
					t.Fatalf("no allocation was attempted against the contested subject, so what follows "+
						"would prove nothing: %s", tc.why)
				}
				// The refused allocation moves on (issue #107's admission ladder): the delivery arrives
				// once, and NOT under the identifier the displaced record holds.
				otherPI := testMQTTCheckPubMsg(t, sub, subr, "excl/wire", mqttPubQoS2, []byte("second"))
				if otherPI == 0 || otherPI == strandedPI {
					t.Fatalf("the delivery went out under identifier %d, the contested %d is the one the "+
						"displaced record holds: %s", otherPI, strandedPI, tc.why)
				}
				deliveredPI = otherPI
			}
			// The QoS 2 exchange completes (testMQTTCheckPubMsg sent its PUBREC).
			testMQTTReadPIPacket(mqttPacketPubRel, t, subr, deliveredPI)
			testMQTTSendPIPacket(mqttPacketPubComp, t, sub, deliveredPI)
			// EITHER WAY, NOTHING MORE: one exchange, never two under one identifier — that is
			// the entire claim the licence makes. On the fresh-allocation arm the durable fence
			// shows through as the contested identifier being skipped, not shared.
			testMQTTExpectNothing(t, subr)
		})
	}
}
