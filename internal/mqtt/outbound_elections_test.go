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
	"fmt"
	"strings"
	"testing"
)

// testElectionAdmission is one shared delivery's admission, composed by production and not yet sent,
// so a test can send it or damage it first.
type testElectionAdmission struct {
	r     *testSharedAdmitRig
	nonce string
	body  *mqttDeliveryBody
}

const testElectionTS = int64(1_700_000_000_000_000_000)

// reply is the rig's offer: its source, stored at testElectionTS.
func (r *testSharedAdmitRig) reply() string {
	return fmt.Sprintf("$JS.ACK.%s.%s.1.%d.%d.%d.0", mqttStreamName, r.dur, r.sseq, r.sseq, testElectionTS)
}

// compose builds the admission of the rig's source at identifier pi: QoS 2 with a stored body, or
// QoS 1 on the group's durable. pubQoS is what the message was published at.
func (r *testSharedAdmitRig) compose(t *testing.T, pi uint16, qos, pubQoS byte, expect uint64) (*mqttAuthorityTransition, *testElectionAdmission) {
	t.Helper()
	e := r.e
	jsa, id, epoch, gen, idHash := e.sess.jsa, e.sess.id, e.asm.sessStreamEpoch, e.sess.gen, e.sess.idHash
	auth, authSeq, err := jsa.servingAuthority(id, epoch)
	if err != nil {
		t.Fatalf("the serving authority: %v", err)
	}
	seq, ts := r.sseq, testElectionTS
	nonce := mqttNewInflightNonce()
	rec := &mqttInflightRecord{PI: pi, QoS: qos, State: mqttInflightPublish, Nonce: nonce, Lin: nonce,
		Claim: e.sess.regClaim, ClaimSeq: 1}
	dep := r.dep()
	dep.PubQoS = pubQoS
	if pubQoS == 2 {
		dep.Election = &mqttSharedElection{Seq: seq, TS: ts, Expect: expect}
	}
	ad := &testElectionAdmission{r: r, nonce: nonce}
	var stored []byte
	if qos == 2 {
		ad.body = &mqttDeliveryBody{Epoch: epoch, IDHash: idHash, Gen: gen, Nonce: nonce, PI: pi, Seq: seq, TS: ts,
			Group: r.acq.Group, Inc: r.acq.Inc, Subject: []byte("foo.bar"), Bytes: 2, Payload: []byte("hi")}
		if stored, rec.Body, err = mqttEncodeDeliveryBody(ad.body); err != nil {
			t.Fatalf("encoding the body: %v", err)
		}
	} else {
		rec.Dur, rec.Seq, rec.SourceAckReply = r.dur, seq, r.reply()
	}
	txn := mqttNewInflightNonce()
	x := &mqttOutboundExchange{ID: id, Epoch: epoch, Gen: gen, Nonce: nonce, PI: pi, QoS: qos,
		Phase: mqttExchangePublish, AdmitTxn: txn, Tenure: auth.Tenure}
	if err := jsa.admitSharedDependency(id, epoch, gen, rec, dep, x); err != nil {
		t.Fatalf("the shared dependency: %v", err)
	}
	led, ledSeq, err := jsa.loadGenLedger(id, epoch, gen)
	if err != nil {
		t.Fatalf("the generation ledger: %v", err)
	}
	tr, err := mqttAdmitPublishTransition(&mqttPublishAdmission{Auth: auth, AuthSeq: authSeq, Txn: txn, Op: "test",
		Exchange: x, Register: rec, RegSubj: mqttInflightSubject(idHash, gen, pi), Shared: dep, Body: stored,
		Ledger: led, LedgerSeq: ledSeq})
	if err != nil {
		t.Fatalf("composing the admission: %v", err)
	}
	return tr, ad
}

func (r *testSharedAdmitRig) ownership(t *testing.T) (*mqttSharedOwnership, uint64) {
	t.Helper()
	subj := mqttSharedOwnershipSubject(r.acq.Group, r.acq.Inc, r.sseq)
	smsg, err := r.e.sess.jsa.loadLastMsgFor(mqttSessStreamName, subj)
	if mqttReadIsAbsence(err) {
		return nil, 0
	}
	if err != nil {
		t.Fatalf("loading the ownership: %v", err)
	}
	o, err := mqttDecodeSharedOwnership(subj, smsg.Data, r.e.asm.sessStreamEpoch)
	if err != nil {
		t.Fatalf("decoding the ownership: %v", err)
	}
	return o, smsg.Sequence
}

// The election and the delivery it elects are one batch, and the sequence every caller and the receipt
// ledger get is the AUTHORITY's, though the ownership is stored after it and commits.
func TestAnElectionLandsWithItsDeliveryAndReturnsTheAuthoritySequence(t *testing.T) {
	t.Parallel()
	for _, qos := range []byte{1, 2} {
		r := newTestSharedAdmitRig(t, "election-lands-"+string('0'+qos))
		tr, ad := r.compose(t, 41, qos, 2, 0)
		out, err := r.e.sess.jsa.commitOp(tr)
		if err != nil {
			t.Fatalf("QoS %d: the admission was refused: %v", qos, err)
		}
		_, authSeq, err := r.e.sess.jsa.servingAuthority(r.e.sess.id, r.e.asm.sessStreamEpoch)
		if err != nil || out.Seq != authSeq || out.Handle.rec.evidence != authSeq {
			t.Fatalf("QoS %d: the admission returned %d and recorded %d, but the authority stands at %d (%v)",
				qos, out.Seq, out.Handle.rec.evidence, authSeq, err)
		}
		o, oSeq := r.ownership(t)
		if !o.owns(r.e.sess.idHash, r.e.sess.gen, ad.nonce) || o.QoS != qos || o.Acquired || oSeq != authSeq+1 {
			t.Fatalf("QoS %d: ownership %+v at %d, want exchange %q directly after the authority at %d",
				qos, o, oSeq, ad.nonce, authSeq)
		}
		reg, x := r.exchangeOf(t, 41)
		if err := mqttCheckSharedAcqPair(reg, x); err != nil || reg.selfContained() != (qos == 2) {
			t.Fatalf("QoS %d: the stored pair: %v", qos, err)
		}
		if qos == 1 {
			continue
		}
		smsg, err := r.e.sess.jsa.loadLastMsgFor(mqttSessStreamName, mqttBodySubject(r.e.sess.idHash, r.e.sess.gen, ad.nonce))
		if err != nil {
			t.Fatalf("loading the body: %v", err)
		}
		b, err := mqttDecodeDeliveryBody(smsg.Data, r.e.asm.sessStreamEpoch, r.e.sess.idHash, r.e.sess.gen, ad.nonce, x.Body)
		if err != nil || string(b.Payload) != "hi" || string(b.topic()) != "foo/bar" {
			t.Fatalf("the stored body: %+v, %v", b, err)
		}
	}
}

// Each correspondence of an election, its exchange, its register and its body is refused when broken.
func TestTheBoundaryRefusesAnElectionThatDoesNotMatchItsDelivery(t *testing.T) {
	t.Parallel()
	r := newTestSharedAdmitRig(t, "election-mismatch")
	idHash, gen, epoch := r.e.sess.idHash, r.e.sess.gen, r.e.asm.sessStreamEpoch
	bodyAt := func(tr *mqttAuthorityTransition) int {
		for i, e := range tr.Extra {
			if cls, ok := mqttOutboundObligationClass(e.subj); ok && cls == mqttBodyClassTk {
				return i
			}
		}
		t.Fatal("the admission carries no body")
		return -1
	}
	reown := func(tr *mqttAuthorityTransition, edit func(o *mqttSharedOwnership)) {
		o, err := mqttDecodeSharedOwnership(tr.Elections[0].subj, tr.Elections[0].body, epoch)
		if err != nil {
			t.Fatal(err)
		}
		edit(o)
		tr.Elections[0].subj = mqttSharedOwnershipSubject(o.Group, o.Inc, o.Seq)
		tr.Elections[0].body, _ = json.Marshal(o)
	}
	for _, tc := range []struct {
		name        string
		qos, pubQoS byte
		damage      func(tr *mqttAuthorityTransition, ad *testElectionAdmission)
		want        string
	}{
		{"body of another client", 2, 2, func(tr *mqttAuthorityTransition, ad *testElectionAdmission) {
			tr.Extra[bodyAt(tr)].subj = mqttBodySubject(getHash("someone else"), gen, ad.nonce)
		}, "is not of client"},
		{"body of another generation", 2, 2, func(tr *mqttAuthorityTransition, ad *testElectionAdmission) {
			tr.Extra[bodyAt(tr)].subj = mqttBodySubject(idHash, mqttNewSessGen(), ad.nonce)
		}, "is not of client"},
		{"body overwritten", 2, 2, func(tr *mqttAuthorityTransition, _ *testElectionAdmission) {
			tr.Extra[bodyAt(tr)].expect = 7
		}, "a body is created once"},
		{"body without its exchange", 2, 2, func(tr *mqttAuthorityTransition, _ *testElectionAdmission) {
			tr.Extra[bodyAt(tr)].subj = mqttBodySubject(idHash, gen, mqttNewInflightNonce())
		}, "while it stores one is false"},
		{"a second body", 2, 2, func(tr *mqttAuthorityTransition, _ *testElectionAdmission) {
			extra := tr.Extra[bodyAt(tr)]
			extra.subj = mqttBodySubject(idHash, gen, mqttNewInflightNonce())
			tr.Extra = append(tr.Extra, extra)
		}, "which it does not create"},
		{"exchange without its body", 2, 2, func(tr *mqttAuthorityTransition, _ *testElectionAdmission) {
			i := bodyAt(tr)
			tr.Extra = append(tr.Extra[:i:i], tr.Extra[i+1:]...)
		}, "while it stores one is false"},
		{"body of other bytes", 2, 2, func(tr *mqttAuthorityTransition, ad *testElectionAdmission) {
			b := *ad.body
			b.Payload = []byte("ho")
			tr.Extra[bodyAt(tr)].body, _, _ = mqttEncodeDeliveryBody(&b)
		}, "has digest"},
		{"QoS 2 without an election", 2, 2, func(tr *mqttAuthorityTransition, _ *testElectionAdmission) {
			tr.Elections = nil
		}, "with an election false"},
		{"QoS 1 published at 2 without an election", 1, 2, func(tr *mqttAuthorityTransition, _ *testElectionAdmission) {
			tr.Elections = nil
		}, "with an election false"},
		{"an election of a message published at QoS 1", 1, 1, func(tr *mqttAuthorityTransition, ad *testElectionAdmission) {
			dep := r.dep()
			dep.Election = &mqttSharedElection{Seq: r.sseq, TS: testElectionTS}
			m, err := mqttElectionMember(epoch, idHash, dep, &mqttOutboundExchange{Gen: gen, Nonce: ad.nonce, QoS: 1})
			if err != nil {
				t.Fatal(err)
			}
			tr.Elections = []mqttTransitionMember{m}
		}, "with an election true"},
		{"an election at another QoS", 2, 2, func(tr *mqttAuthorityTransition, _ *testElectionAdmission) {
			reown(tr, func(o *mqttSharedOwnership) { o.QoS = 1 })
		}, "elects exchange"},
		{"an election of another message", 2, 2, func(tr *mqttAuthorityTransition, _ *testElectionAdmission) {
			reown(tr, func(o *mqttSharedOwnership) { o.Seq++ })
		}, "its body is"},
		{"an election of the same sequence at another time", 1, 2, func(tr *mqttAuthorityTransition, _ *testElectionAdmission) {
			reown(tr, func(o *mqttSharedOwnership) { o.TS++ })
		}, "its register is"},
		{"an election of an exchange not created", 2, 2, func(tr *mqttAuthorityTransition, _ *testElectionAdmission) {
			reown(tr, func(o *mqttSharedOwnership) { o.Owner.Nonce = mqttNewInflightNonce() })
		}, "it does not create"},
		{"an election for another client", 2, 2, func(tr *mqttAuthorityTransition, _ *testElectionAdmission) {
			reown(tr, func(o *mqttSharedOwnership) { o.Owner.IDHash = getHash("someone else") })
		}, "it does not create"},
		{"an election already acquired", 1, 2, func(tr *mqttAuthorityTransition, _ *testElectionAdmission) {
			reown(tr, func(o *mqttSharedOwnership) { o.Acquired = true })
		}, "as already acquired"},
		{"an election outside its slot", 2, 2, func(tr *mqttAuthorityTransition, _ *testElectionAdmission) {
			tr.Extra, tr.Elections = append(tr.Extra, tr.Elections...), nil
		}, "not an outbound in-flight subject"},
		{"an election beside a session record", 2, 2, func(tr *mqttAuthorityTransition, _ *testElectionAdmission) {
			tr.Record = &mqttTransitionMember{subj: "x"}
		}, "session record"},
		{"an election carried by another kind", 2, 2, func(tr *mqttAuthorityTransition, _ *testElectionAdmission) {
			tr.Attempt.Kind = mqttTransitionWithdrawUnsent
		}, ""},
	} {
		tr, ad := r.compose(t, 43, tc.qos, tc.pubQoS, 0)
		tc.damage(tr, ad)
		_, err := r.e.sess.jsa.commitAuthorityTransition(tr)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: got %v, want a refusal saying %q", tc.name, err, tc.want)
		}
		if o, _ := r.ownership(t); o != nil {
			t.Fatalf("%s: a refused admission left ownership %+v", tc.name, o)
		}
	}
}

// Only a QoS 1 ownership of the same message is ever overwritten.
func TestOnlyAQoS1OwnershipIsHandedOver(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		first  byte
		landed bool
	}{{1, true}, {2, false}} {
		r := newTestSharedAdmitRig(t, "election-handover-"+string('0'+tc.first))
		tr, first := r.compose(t, 51, tc.first, 2, 0)
		if _, err := r.e.sess.jsa.commitOp(tr); err != nil {
			t.Fatalf("the first election: %v", err)
		}
		_, at := r.ownership(t)
		tr, second := r.compose(t, 52, 2, 2, at)
		_, err := r.e.sess.jsa.commitOp(tr)
		if (err == nil) != tc.landed {
			t.Fatalf("overwriting a QoS %d ownership: %v, want landed=%v", tc.first, err, tc.landed)
		}
		want := first.nonce
		if tc.landed {
			want = second.nonce
		}
		if o, _ := r.ownership(t); !o.owns(r.e.sess.idHash, r.e.sess.gen, want) {
			t.Fatalf("after overwriting a QoS %d ownership it names %+v, want exchange %q", tc.first, o.Owner, want)
		}
	}
}

// fresh allocates an elected QoS 1 delivery of source seq the way the delivery callback does.
func (r *testSharedAdmitRig) fresh(t *testing.T, seq, expect uint64) *mqttBatchAdmission {
	t.Helper()
	sess := r.e.sess
	reply := fmt.Sprintf("$JS.ACK.%s.%s.1.%d.%d.%d.0", mqttStreamName, r.dur, seq, seq, testElectionTS)
	sess.mu.Lock()
	pi, isNew := sess.trackPublish(r.dur, reply, mqttOfferOrigin{})
	sess.mu.Unlock()
	if pi == 0 || !isNew {
		t.Fatalf("trackPublish(%d): pi=%d isNew=%v", seq, pi, isNew)
	}
	dep := r.dep()
	dep.PubQoS, dep.Election = 2, &mqttSharedElection{Seq: seq, TS: testElectionTS, Expect: expect}
	return &mqttBatchAdmission{pi: pi, qos: 1, jsDur: r.dur, sseq: seq, nonce: r.e.nonceOf(pi), shared: dep}
}

// elect stores an ownership of source seq for an exchange of another member.
func (r *testSharedAdmitRig) elect(t *testing.T, seq uint64, qos byte) uint64 {
	t.Helper()
	o := &mqttSharedOwnership{Epoch: r.e.asm.sessStreamEpoch, Group: r.acq.Group, Inc: r.acq.Inc, Seq: seq, TS: testElectionTS, QoS: qos,
		Owner: &mqttSharedOwner{IDHash: getHash("another member"), Gen: mqttNewSessGen(), Nonce: mqttNewInflightNonce()}}
	body, err := json.Marshal(o)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := r.e.sess.jsa.storeMsg(mqttSharedOwnershipSubject(o.Group, o.Inc, seq), 0, body)
	if err != nil {
		t.Fatalf("electing another member: %v", err)
	}
	return resp.Sequence
}

func (r *testSharedAdmitRig) ownerOf(t *testing.T, seq uint64) string {
	t.Helper()
	s := mqttElectionSource{group: r.acq.Group, inc: r.acq.Inc, seq: seq, ts: testElectionTS}
	read := r.e.sess.jsa.loadSharedOwnerships(r.e.asm.sessStreamEpoch, []mqttElectionSource{s})[0]
	if read.err != nil {
		t.Fatalf("reading the ownership of %d: %v", seq, read.err)
	}
	if read.o == nil {
		return _EMPTY_
	}
	return read.o.Owner.Nonce
}

// A batch refused because another member was elected in it re-reads who has each message: one handed
// over is taken at the sequence that now stands, one that is final leaves the batch, and the others
// keep their places.
func TestARefusedBatchRereadsWhoHasEachMessage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		qos   byte
		taken bool
	}{{"handed-over", 1, true}, {"final", 2, false}} {
		r := newTestSharedAdmitRig(t, "election-batch-"+tc.name)
		r.elect(t, r.sseq+1, tc.qos)
		items := []*mqttBatchAdmission{r.fresh(t, r.sseq, 0), r.fresh(t, r.sseq+1, 0), r.fresh(t, r.sseq+2, 0)}
		r.e.sess.admitInflightPublishBatch(r.e.c, items, nil)
		for i, want := range []bool{true, tc.taken, true} {
			if items[i].stored != want {
				t.Fatalf("%s: delivery %d admitted=%v, want %v", tc.name, i, items[i].stored, want)
			}
			if owned := r.ownerOf(t, items[i].sseq) == items[i].nonce; owned != want {
				t.Fatalf("%s: delivery %d owns its message=%v, want %v", tc.name, i, owned, want)
			}
		}
	}
}

// A delivery whose election cannot be read stops the ones behind it, in its own flush and no longer.
func TestAnUndecidedElectionStopsWhatIsBehindItForOneFlush(t *testing.T) {
	r := newTestSharedAdmitRig(t, "election-barrier")
	r.elect(t, r.sseq+1, 1)
	bad := mqttSharedOwnershipSubject(r.acq.Group, r.acq.Inc, r.sseq+1)
	mqttTestOwnershipReadHook.Set(func(subj string) bool { return subj == bad })
	defer mqttTestOwnershipReadHook.Set(nil)
	var acked []string
	observe := func(reply string, _ bool) { acked = append(acked, reply) }
	mqttTestSourceAckObserver.Store(&observe)
	defer mqttTestSourceAckObserver.Store(nil)

	items := []*mqttBatchAdmission{r.fresh(t, r.sseq, 0), r.fresh(t, r.sseq+1, 0), r.fresh(t, r.sseq+2, 0)}
	r.e.sess.admitInflightPublishBatch(r.e.c, items, nil)
	if !items[0].stored || items[1].stored || items[2].stored {
		t.Fatalf("admitted %v/%v/%v, want only the delivery ahead of the undecided one",
			items[0].stored, items[1].stored, items[2].stored)
	}
	if n := r.ownerOf(t, r.sseq+2); n != _EMPTY_ {
		t.Fatalf("a delivery behind the undecided one was elected: %q", n)
	}
	if len(acked) != 0 {
		t.Fatalf("sources were acknowledged: %v", acked)
	}
	// The next flush: the undecided offer is set aside before it is allocated, and nothing waits on it.
	again := []*mqttBatchAdmission{r.fresh(t, r.sseq+2, 0), r.fresh(t, r.sseq+3, 0)}
	r.e.sess.admitInflightPublishBatch(r.e.c, again, nil)
	if !again[0].stored || !again[1].stored {
		t.Fatalf("the next flush admitted %v/%v", again[0].stored, again[1].stored)
	}
}

// A replacement of a proven-unsent exchange for the same message moves the ownership to the exchange
// it creates, so that exchange can acquire its first send.
func TestAReplacedUnsentExchangeTakesItsOwnershipAlong(t *testing.T) {
	t.Parallel()
	r := newTestSharedAdmitRig(t, "election-replaced")
	sess := r.e.sess
	it := r.fresh(t, r.sseq, 0)
	if !sess.admitSharedInflightPublish(r.e.c, it.pi, 1, it.jsDur, it.sseq, it.nonce, it.shared, nil) {
		t.Fatal("the first admission was refused")
	}
	subj := mqttInflightSubject(sess.idHash, sess.gen, it.pi)
	cur, smsg, err := r.e.asm.loadInflightRecord(subj)
	if err != nil || cur == nil {
		t.Fatalf("the admitted register: %v", err)
	}
	marker := sess.jsa.loadOccupantMarkerLoad(subj)
	auth, _, err := sess.jsa.servingAuthority(sess.id, r.e.asm.sessStreamEpoch)
	if err != nil {
		t.Fatal(err)
	}
	next := *cur
	next.Nonce = mqttNewInflightNonce()
	next.Lin = next.Nonce
	_, at := r.ownership(t)
	dep := r.dep()
	dep.PubQoS, dep.Election = 2, &mqttSharedElection{Seq: it.sseq, TS: testElectionTS, Expect: at}
	if _, err := sess.jsa.opReplacePublish(&mqttReplacePublishRequest{ID: sess.id, Epoch: r.e.asm.sessStreamEpoch,
		Txn: mqttNewInflightNonce(), Op: "test", Gen: auth.Gen, Tenure: auth.Tenure, Occupant: cur, OccupantSeq: smsg.Sequence,
		MarkerSeq: marker.seq, Register: &next, Shared: dep}); err != nil {
		t.Fatalf("the replacement was refused: %v", err)
	}
	if n := r.ownerOf(t, it.sseq); n != next.Nonce {
		t.Fatalf("the ownership names %q, want the replacing exchange %q", n, next.Nonce)
	}
	x, _, err := sess.jsa.loadOutboundExchange(sess.id, r.e.asm.sessStreamEpoch, sess.gen, next.Nonce)
	if err != nil {
		t.Fatal(err)
	}
	m, err := sess.jsa.acquisitionElection(&mqttAcquireActionRequest{ID: sess.id, Epoch: r.e.asm.sessStreamEpoch,
		Kind: mqttActionPublish, Register: &next}, x)
	if err != nil || m == nil {
		t.Fatalf("the replacing exchange's first send: member %v, %v", m, err)
	}
}

// raiseFloor stores the floor of source seq's shard at through and returns its sequence.
func (r *testSharedAdmitRig) raiseFloor(t *testing.T, seq, through, expect uint64) uint64 {
	t.Helper()
	shard := mqttSharedFloorShardOf(seq)
	body, err := json.Marshal(&mqttSharedFloor{Epoch: r.e.asm.sessStreamEpoch, Group: r.acq.Group, Inc: r.acq.Inc, Shard: shard, Through: through})
	if err != nil {
		t.Fatal(err)
	}
	msg, hdr := mqttFrameRecordWrite(expect, body)
	resp, err := r.e.sess.jsa.storeMsg(mqttSharedFloorSubject(r.acq.Group, r.acq.Inc, shard), hdr, msg)
	if err != nil {
		t.Fatalf("raising a floor: %v", err)
	}
	return resp.Sequence
}

// A first election is fenced on exactly its source's floor, whose value leaves the source open. Nothing
// else is fenced.
func TestTheBoundaryRequiresTheFenceOfAFirstElection(t *testing.T) {
	t.Parallel()
	r := newTestSharedAdmitRig(t, "election-fence")
	at := func(tr *mqttAuthorityTransition) *mqttTransitionMember {
		for i := range tr.Extra {
			if tr.Extra[i].fence.subj != _EMPTY_ {
				return &tr.Extra[i]
			}
		}
		t.Fatal("the composed admission carries no fence")
		return nil
	}
	floor := r.raiseFloor(t, r.sseq, mqttSharedOwnershipWindow-1, 0)
	for _, tc := range []struct {
		name   string
		pubQoS byte
		damage func(tr *mqttAuthorityTransition)
		want   string
	}{
		{"no fence", 2, func(tr *mqttAuthorityTransition) { at(tr).fence = mqttElectionFence{} }, "fenced on"},
		{"the floor of another shard", 2, func(tr *mqttAuthorityTransition) {
			at(tr).fence.subj = mqttSharedFloorSubject(r.acq.Group, r.acq.Inc, mqttSharedFloorShardOf(r.sseq+1))
		}, "fenced on"},
		{"the floor of another incarnation", 2, func(tr *mqttAuthorityTransition) {
			at(tr).fence.subj = mqttSharedFloorSubject(r.acq.Group, r.acq.Inc+1, mqttSharedFloorShardOf(r.sseq))
		}, "fenced on"},
		{"a floor that covers the source", 2, func(tr *mqttAuthorityTransition) { at(tr).fence.seq = floor }, "whose floor stands at"},
		{"a floor at another sequence", 2, func(tr *mqttAuthorityTransition) { at(tr).fence.seq = floor + 1 }, "but it stands at"},
		{"a fence on the register", 2, func(tr *mqttAuthorityTransition) { tr.Extra[0].fence = at(tr).fence }, "only the exchange"},
		{"a fence on the election", 2, func(tr *mqttAuthorityTransition) { tr.Elections[0].fence = at(tr).fence }, "only the exchange"},
		{"a fence without an election", 1, func(tr *mqttAuthorityTransition) {
			for i := range tr.Extra {
				if cls, ok := mqttOutboundObligationClass(tr.Extra[i].subj); ok && cls == mqttExchangeClassTk {
					tr.Extra[i].fence = mqttFirstElectionFence(r.acq.Group, r.acq.Inc, r.sseq, 0)
				}
			}
		}, "elects it for nothing"},
		{"a fence beside a hand-over", 2, func(tr *mqttAuthorityTransition) { tr.Elections[0].expect = r.elect(t, r.sseq, 1) }, "fenced on"},
	} {
		tr, _ := r.compose(t, 61, 1, tc.pubQoS, 0)
		tc.damage(tr)
		_, err := r.e.sess.jsa.commitAuthorityTransition(tr)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: got %v, want a refusal saying %q", tc.name, err, tc.want)
		}
	}
}

// An admission composed before its source was settled is refused by the store once the floor passed it,
// although no ownership stands any more. One whose floor moved and stayed below its source is admitted.
func TestAnElectionOvertakenByItsFloorIsRefused(t *testing.T) {
	t.Parallel()
	for _, open := range []bool{false, true} {
		r := newTestSharedAdmitRig(t, fmt.Sprintf("election-overtaken-%v", open))
		if open {
			r.sseq = mqttSharedOwnershipWindow + 3
		}
		it := r.fresh(t, r.sseq, 0)
		moved := false
		hook := func(tr *mqttAuthorityTransition) {
			if len(tr.Elections) > 0 && !moved {
				moved = true
				r.raiseFloor(t, r.sseq, mqttSharedOwnershipWindow-1, 0)
			}
		}
		r.e.sess.jsa.testTransitionPresend.Store(&hook)
		landed := r.e.sess.admitSharedInflightPublish(r.e.c, it.pi, 1, it.jsDur, it.sseq, it.nonce, it.shared, nil)
		if !moved || landed != open {
			t.Fatalf("the floor moved=%v under source %d and its election landed=%v, want %v", moved, r.sseq, landed, open)
		}
		if owned := r.ownerOf(t, r.sseq) == it.nonce; owned != open {
			t.Fatalf("source %d is owned by the overtaken delivery=%v, want %v", r.sseq, owned, open)
		}
	}
}

// What an offer below its group's floor may do. Without an ownership nothing is known, because it may have
// been removed. One that still stands decides, whatever the floor says.
func TestAFloorWithholdsOnlySourcesWithoutAnOwnership(t *testing.T) {
	t.Parallel()
	r := newTestSharedAdmitRig(t, "election-below-floor")
	r.raiseFloor(t, 1, mqttSharedOwnershipWindow-1, 0)
	r.raiseFloor(t, 2, mqttSharedOwnershipWindow-1, 0)
	r.raiseFloor(t, 3, mqttSharedOwnershipWindow-1, 0)
	r.elect(t, 2, 2)
	r.elect(t, 3, 2)
	read := func(seq uint64, ts int64) mqttElectionVerdict {
		return r.e.sess.jsa.loadSharedElections(r.e.asm.sessStreamEpoch,
			[]mqttElectionSource{{group: r.acq.Group, inc: r.acq.Inc, seq: seq, ts: ts}})[0].verdict()
	}
	for _, tc := range []struct {
		name string
		seq  uint64
		ts   int64
		want mqttElectionVerdict
	}{
		{"no ownership below the floor", 1, testElectionTS, mqttElectionUndecided},
		{"its own ownership below the floor", 2, testElectionTS, mqttElectionFinal},
		{"the ownership of another message at its sequence", 3, testElectionTS + 1, mqttElectionUndecided},
		{"above the floor", mqttSharedOwnershipWindow + 1, testElectionTS, mqttElectionOpen},
		{"no floor", 4, testElectionTS, mqttElectionOpen},
	} {
		if got := read(tc.seq, tc.ts); got != tc.want {
			t.Errorf("%s: verdict %v, want %v", tc.name, got, tc.want)
		}
	}
}
