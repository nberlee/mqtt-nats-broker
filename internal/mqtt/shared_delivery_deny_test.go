//go:build mqtt_fulltests

// Subscribe denies met at delivery: a filter that is admissible overlaps a narrower deny, so the
// member holds the subscription and the delivery guard is what refuses the message. Behind the
// fulltests tag because the raw MQTT 5 helpers it needs are.

package mqtt

import (
	"context"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// authzConfSubscribeDeny gives identities in ONE account DIFFERENT subscribe rights. The security
// principal is account plus client ID, so `bob` may resume a session `alice` created, and what that
// session is still owed is then delivered under `bob`'s stricter ACL.
const authzConfSubscribeDeny = `
port: -1
host: "127.0.0.1"
jetstream: enabled
accounts {
  APP: {
    jetstream: enabled
    users: [
      { user: svc, password: svcpw, permissions: { publish: ">", subscribe: ">" } }
      { user: alice, password: pw, permissions: { publish: ">", subscribe: ">" } }
      { user: bob, password: pw, permissions: {
          publish:   { allow: [">"] }
          subscribe: { allow: [">"], deny: ["deny.topic", "shared.msg"] }
      } }
      # carol's deny is QUEUE-SCOPED: a guard that evaluates it without the group's
      # queue sees nothing to match and lets the message through.
      { user: carol, password: pw, permissions: {
          publish:   { allow: [">"] }
          subscribe: { allow: [">"], deny: ["deny.topic $mqttshare.>"] }
      } }
    ]
  }
}
`

// asmOf returns the broker's account session manager.
func asmOf(t *testing.T, s *Server) *mqttAccountSessionManager {
	t.Helper()
	asm, err := s.getOrCreateMQTTAccountSessionManager(s.createInternalAccountClient())
	if err != nil {
		t.Fatalf("account manager: %v", err)
	}
	return asm
}

// TestSharedDenyDoesNotConsumeForAllowedMembers is round 13's finding: a shared
// subscription whose selected member is denied the subject must not have the
// group's message ACKed away from members who ARE allowed it.
//
// The group consumer picks a member WITHOUT consulting its ACL, so a terminal ACK
// on a per-member deny turns one member's restriction into loss for the whole
// group. To make the offer land on the DENIED member deterministically -- rather
// than hoping the group picks it -- bob is the ONLY member when the message is
// stored; alice joins afterwards. Two observations then each make M35 (terminal ACK
// for shared) die: the consumer still holds the message unacknowledged after bob's
// refusals, and alice, an allowed member, is eventually delivered it.
//
// The second used to be a coin flip, and that is what made this test fail about one
// run in eight. nats-server routes each re-offer to a queue member chosen at random,
// and by the time alice joins the paced refusal backoff has grown to seconds per
// offer, so a fixed window after her join held about three offers, each going to bob
// with probability one half. Nothing was lost in those runs -- the message was still
// owed and reached alice on a later offer -- but the assertion said otherwise. So bob
// now LEAVES after alice has joined: with alice the only member every remaining offer
// is hers, and the receive window has to cover only one pending refusal delay.
func TestSharedDenyDoesNotConsumeForAllowedMembers(t *testing.T) {
	o := testMQTTDefaultOptionsV5()
	o.MQTT.AckWait = 700 * time.Millisecond
	ns, srv := authzBrokerWithOpts(t, authzConfSubscribeDeny, o)
	addr := srv.Addr().(*net.TCPAddr)
	host, port := addr.IP.String(), addr.Port

	group, topic, payload := "sharegrp", "shared/msg", []byte("m")
	sharedFilter := []mqttV5SubFilter{{topic: "$share/" + group + "/shared/#", opts: 1}}

	// bob is the SOLE member when the message is stored, so the group has nobody
	// else to offer it to and the denied path is certain to run. Joining alice
	// first would let the consumer satisfy the group without ever consulting an
	// ACL, which is the shape that let a terminal ACK survive the mutation.
	cb, rb := testMQTTConnectV5(t, &mqttV5ConnInfo{
		clientID: "share-bob", cleanStart: true, user: "bob", pass: "pw",
	}, host, port)
	defer cb.Close()
	testMQTTReadConnAckV5(t, rb)
	if codes := testMQTTSubV5(t, cb, rb, 1, sharedFilter); len(codes) != 1 || codes[0] > 2 {
		t.Fatalf("SUBACK for share-bob: %v", codes)
	}
	testMQTTFlush(t, cb, nil, rb)

	pubc, pubr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: "share-pub", cleanStart: true, user: "alice", pass: "pw"}, host, port)
	defer pubc.Close()
	testMQTTReadConnAckV5(t, pubr)
	testMQTTPublishV5(t, pubc, 1, 1, topic, payload)
	if reason, _ := testMQTTReadPubAckV5(t, pubr, 1); reason != mqttReasonSuccess {
		t.Fatalf("PUBACK reason 0x%x", reason)
	}

	// Nothing reaches bob, and the offer has to have been made to him -- he is the
	// only member -- so the disposition his guard chose is now the message's whole
	// fate. Wait past several AckWait periods so a terminal ACK has every chance to
	// consume it before alice can be offered anything.
	if _, _, _, _, ok := testMQTTTryReadPublishV5(rb, 3*time.Second); ok {
		t.Fatal("the denied member must be delivered nothing")
	}

	// How OFTEN it was re-offered, and this is the half no delivery assertion can
	// see. bob is the sole member, so there is nobody to hand the message to and no
	// event that resolves the refusal; a fixed hand-back delay is therefore not a
	// retry but an unbounded loop against MaxDeliver -1, driven by any client
	// permitted to hold such a subscription. Over the three seconds just spent, an
	// immediate NAK re-offers hundreds of times and the 50ms fixed delay this route
	// originally shipped with re-offers about sixty; the paced backoff re-offers at
	// 100ms, 200ms, 400ms, 800ms, 1600ms and then settles at its cap.
	if n := sharedGroupDeliveryCount(t, srv); n > 8 {
		t.Fatalf("the sole denied member was re-offered the group message %d times in three "+
			"seconds: the hand-back is not paced, so a permitted client can hold this "+
			"subscription and turn one denied subject into a sustained JetStream retry loop", n)
	}

	// The message is still OWED, read from the consumer itself. This is the
	// deterministic half of the M35 kill: an acknowledgement -- the terminal disposal
	// this route must not make -- clears the ack-pending entry and advances the ack
	// floor, and nothing else on this route does either. "shared/#" maps to two NATS
	// subjects ("shared" and "shared.>"), so the group has two durables, and only one
	// of them holds the message.
	consumers := sharedGroupConsumers(t, srv)
	if len(consumers) != 2 {
		t.Fatalf("expected the group's two durables (\"shared\" and \"shared.>\"), found %d", len(consumers))
	}
	var delivered uint64
	var ackPending int
	var deliverSubjects []string
	for _, ci := range consumers {
		delivered += ci.Delivered.Consumer
		ackPending += ci.NumAckPending
		if ci.AckFloor.Stream != 0 {
			t.Fatalf("durable %s advanced its ack floor to %d: the denied member's disposal "+
				"acknowledged the group's message", ci.Name, ci.AckFloor.Stream)
		}
		deliverSubjects = append(deliverSubjects, ci.Config.DeliverSubject)
	}
	if delivered == 0 {
		t.Fatal("the group never offered the message, so nothing below would be about bob's deny")
	}
	if ackPending != 1 {
		t.Fatalf("the group holds %d unacknowledged messages, want 1: the denied member's "+
			"disposal consumed the message instead of handing it back", ackPending)
	}

	// alice joins the SAME group. The SAME filter as bob, which is what puts them in
	// one group: the group durable is derived from the group name AND the filter, so
	// two members subscribing to different filters get two independent consumers and
	// each receives its own copy -- a shape in which bob's disposition could not
	// possibly affect alice, and the reason an earlier form of this test passed
	// against a terminal ACK.
	//
	// A re-offer can reach her before her SUBACK, so the join reads through any
	// PUBLISH and keeps it rather than assuming packet order.
	ca, ra := testMQTTConnectV5(t, &mqttV5ConnInfo{
		clientID: "share-alice", cleanStart: true, user: "alice", pass: "pw",
	}, host, port)
	defer ca.Close()
	testMQTTReadConnAckV5(t, ra)
	testMQTTSubV5NoSubAck(t, ca, 1, 0, sharedFilter)
	received := false
	for subAcked := false; !subAcked; {
		b, pl, ok := testMQTTReadPacketReady(ra, 10*time.Second)
		if !ok {
			t.Fatal("share-alice: no SUBACK")
		}
		switch b & mqttPacketMask {
		case mqttPacketSubAck:
			start := ra.pos
			if pi, err := ra.readUint16("suback pi"); err != nil || pi != 1 {
				t.Fatalf("share-alice: SUBACK pi %d (%v)", pi, err)
			}
			if _, err := ra.readProperties(mqttPacketSubAck); err != nil {
				t.Fatalf("share-alice: SUBACK properties: %v", err)
			}
			if code, err := ra.readByte("suback reason code"); err != nil || code > 2 || ra.pos-start != pl {
				t.Fatalf("share-alice: SUBACK reason 0x%x (%v)", code, err)
			}
			subAcked = true
		case mqttPacketPub:
			ra.pos = ra.pstart
			gotTopic, gotPayload, _, _, ok := testMQTTTryReadPublishV5(ra, time.Second)
			if !ok || gotTopic != topic || string(gotPayload) != string(payload) {
				t.Fatalf("share-alice: unexpected PUBLISH %q %q", gotTopic, gotPayload)
			}
			received = true
		default:
			t.Fatalf("share-alice: unexpected packet 0x%x before SUBACK", b)
		}
	}

	// bob leaves, and the leave has to be a fact on the server, not a closed socket:
	// the broker forgets the client before it unsubscribes its queue members. Two
	// members first, which is what makes the second wait observe a departure rather
	// than an interest that was never there; and alice must be in before bob goes,
	// because the last holder leaving retires the group's consumer -- a different
	// mechanism from the one under test.
	acc, err := ns.LookupAccount("APP")
	if err != nil {
		t.Fatalf("lookup account: %v", err)
	}
	membersAre := func(want int) func() error {
		return func() error {
			for _, deliver := range deliverSubjects {
				if n := acc.Interest(deliver); n != want {
					return fmt.Errorf("%d members on %s, want %d", n, deliver, want)
				}
			}
			return nil
		}
	}
	checkFor(t, 10*time.Second, 20*time.Millisecond, membersAre(2))
	testMQTTDisconnectEx(t, cb, nil, false)
	cb.Close()
	checkFor(t, 10*time.Second, 20*time.Millisecond, membersAre(1))

	// alice is now the only member, so every remaining offer is hers. She can only
	// be offered a message that still exists, so receiving it proves bob's guard
	// handed it back rather than acknowledging it away -- the end-to-end half of the
	// M35 kill. The window has to cover one refusal delay scheduled before bob left,
	// whichever delivery count it was paced at, and that delay is at most the cap.
	if !received {
		if gotTopic, gotPayload, _, _, ok := testMQTTTryReadPublishV5(ra, mqttPacedRefusalMaxDelay+5*time.Second); !ok {
			t.Fatal("an allowed shared member joining after a DENIED member was offered the group " +
				"message must still receive it: a terminal ACK on the deny destroyed it")
		} else if gotTopic != topic || string(gotPayload) != string(payload) {
			t.Fatalf("share-alice: unexpected PUBLISH %q %q", gotTopic, gotPayload)
		}
	}
}

// authzBrokerWithOpts is authzBroker with caller-supplied MQTT options, for the
// few fixtures that need a short AckWait to force a shared-group redelivery. It
// returns the embedded nats-server too, because queue membership lives there: a
// shared member's departure is a fact only once the server's interest drops.
func authzBrokerWithOpts(t *testing.T, conf string, o *Options) (ns *natsserver.Server, s *Server) {
	t.Helper()
	path := t.TempDir() + "/authz.conf"
	if err := os.WriteFile(path, []byte(conf), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	opts, err := natsserver.ProcessConfigFile(path)
	if err != nil {
		t.Fatalf("parse config: %v", err)
	}
	opts.NoSigs = true
	opts.StoreDir = t.TempDir()
	srv, err := natsserver.NewServer(opts)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats not ready")
	}
	t.Cleanup(srv.Shutdown)
	url := srv.ClientURL()
	svc, err := nats.Connect(url, nats.UserInfo("svc", "svcpw"))
	if err != nil {
		t.Fatalf("service connect: %v", err)
	}
	t.Cleanup(svc.Close)
	o.MQTT.Host, o.MQTT.Port = "127.0.0.1", -1
	s = NewServer(svc, o, "authz-opts-node")
	s.SetClientDialer(func(_, user, pass string) (*nats.Conn, error) {
		return nats.Connect(url, nats.UserInfo(user, pass))
	})
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("start broker: %v", err)
	}
	t.Cleanup(s.Shutdown)
	return srv, s
}

// sharedGroupConsumers returns the CONSUMER's own accounting for every shared durable on
// the message stream.
//
// It reads the consumer rather than counting what arrived on a connection, because the
// thing being measured is precisely the traffic that reaches no connection at all: a
// refused offer is re-delivered and re-refused entirely between the broker and JetStream.
// A subscriber-side assertion is blind to it, which is how a retry storm hides behind a
// passing non-delivery test -- and how a terminal ACK hides behind a late delivery.
//
// The listing is the error-reporting one. The legacy ConsumersInfo channel swallows a
// listing failure, which would read as "no shared consumer delivered anything" and pass a
// pacing bound vacuously.
func sharedGroupConsumers(t *testing.T, s *Server) []*jetstream.ConsumerInfo {
	t.Helper()
	js, err := jetstream.New(s.nrc)
	if err != nil {
		t.Fatalf("jetstream.New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := js.Stream(ctx, mqttStreamName)
	if err != nil {
		t.Fatalf("stream %s: %v", mqttStreamName, err)
	}
	lister := stream.ListConsumers(ctx)
	var shared []*jetstream.ConsumerInfo
	for ci := range lister.Info() {
		if strings.HasPrefix(ci.Name, mqttSharedConsumerDurablePrefix) {
			shared = append(shared, ci)
		}
	}
	if err := lister.Err(); err != nil {
		t.Fatalf("list consumers of %s: %v", mqttStreamName, err)
	}
	return shared
}

// sharedGroupDeliveryCount is how many times the shared group's consumers have delivered,
// summed over every shared durable on the message stream.
func sharedGroupDeliveryCount(t *testing.T, s *Server) uint64 {
	t.Helper()
	var total uint64
	for _, ci := range sharedGroupConsumers(t, s) {
		total += ci.Delivered.Consumer
	}
	return total
}

// TestPlainDenyOnResumeFreesTheRestoredIdentifier: a terminal deny frees the identifier the
// resume restored for the message.
//
// The subscribe-deny guard sits before trackPublish, deliberately, so that a
// refusal costs no new packet identifier. That placement says nothing about an
// identifier a PREVIOUS transmission already took: a message sent before a
// disconnect leaves a durable in-flight register, the resume restores it into the
// tracking maps before any guard runs, and a guard that only disposed of the
// message would leave the session counting it against Receive Maximum forever.
func TestPlainDenyOnResumeFreesTheRestoredIdentifier(t *testing.T) {
	// A short AckWait: the resume restores the QoS 1 allocation from its checkpoint and its source
	// is offered again only at AckWait (the fast path), which is when the deny meets it.
	o := testMQTTDefaultOptionsV5()
	o.MQTT.AckWait = time.Second
	_, srv := authzBrokerWithOpts(t, authzConfSubscribeDeny, o)
	addr := srv.Addr().(*net.TCPAddr)
	host, port := addr.IP.String(), addr.Port

	// A PLAIN subscription, no shared group. The wildcard is what makes the deny
	// reachable on resume: bob is denied deny.topic, but "deny/#" is admissible, so
	// his CONNECT and his restored subscription both succeed and the message reaches
	// the delivery guard under his snapshot.
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{
		clientID: "plainwedge", cleanStart: false, user: "alice", pass: "pw",
		props: mqttV5ConnPropsSessionExpiry(300),
	}, host, port)
	testMQTTReadConnAckV5(t, r)
	if codes := testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{{topic: "deny/#", opts: 1}}); len(codes) != 1 || codes[0] > 2 {
		t.Fatalf("SUBACK: %v", codes)
	}
	testMQTTFlush(t, c, nil, r)

	pubc, pubr := testMQTTConnectV5(t, &mqttV5ConnInfo{
		clientID: "plainwedgepub", cleanStart: true, user: "alice", pass: "pw",
	}, host, port)
	defer pubc.Close()
	testMQTTReadConnAckV5(t, pubr)
	testMQTTPublishV5(t, pubc, 1, 1, "deny/topic", []byte("first"))
	if reason, _ := testMQTTReadPubAckV5(t, pubr, 1); reason != mqttReasonSuccess {
		t.Fatalf("PUBACK: 0x%x", reason)
	}

	// Transmitted and NOT acknowledged, which is what leaves the checkpoint entry
	// the resume will restore. A message that never reached the wire proves nothing
	// here: its register carries a cancellation tombstone and recovery frees the
	// identifier outright.
	if _, _, _, _, ok := testMQTTTryReadPublishV5(r, 5*time.Second); !ok {
		t.Fatal("fixture: the allowed identity must receive the message before the disconnect, " +
			"or there is no restored identifier for the deny to strand")
	}
	c.Close()

	props := append(mqttV5ConnPropsReceiveMax(1), mqttV5ConnPropsSessionExpiry(300)...)
	cr, rr := testMQTTConnectV5(t, &mqttV5ConnInfo{
		clientID: "plainwedge", cleanStart: false, user: "bob", pass: "pw", props: props,
	}, host, port)
	defer cr.Close()
	testMQTTReadConnAckV5(t, rr)
	if codes := testMQTTSubV5(t, cr, rr, 9, []mqttV5SubFilter{{topic: "other/#", opts: 1}}); len(codes) != 1 || codes[0] > 2 {
		t.Fatalf("SUBACK for the allowed filter: %v", codes)
	}
	testMQTTFlush(t, cr, nil, rr)

	if _, _, _, _, ok := testMQTTTryReadPublishV5(rr, 3*time.Second); ok {
		t.Fatal("the denied message must not be redelivered to bob")
	}

	testMQTTPublishV5(t, pubc, 1, 2, "other/msg", []byte("allowed"))
	if reason, _ := testMQTTReadPubAckV5(t, pubr, 2); reason != mqttReasonSuccess {
		t.Fatalf("PUBACK for the allowed publish: 0x%x", reason)
	}
	if _, _, _, _, ok := testMQTTTryReadPublishV5(rr, 10*time.Second); !ok {
		t.Fatal("an ALLOWED QoS 1 delivery was withheld from the resumed session: the deny " +
			"acked the message away but kept the packet identifier the resume had restored " +
			"for it, so Receive Maximum stays exhausted and every later delivery is " +
			"silently withheld for the life of the session")
	}
}

// TestDeniedWillNeverReachesTheDurableOutbox covers the delayed discharge site. The captured
// decision is read at four, and a fixture proves only the one it reaches: the immediate site is
// TestDeniedWillIsNotPublishedUnderAuthPassthrough's, and the rebound and parked teardowns are
// TestDeniedWillIsNotPublishedByATeardownThatCannotFinish's.
//
// Its observable is durable rather than delivered: a denied Will must never be written to
// $MQTT_willq at all. Asserting non-delivery instead would pass against a broker that enqueued
// the record and refused it later, which is a different guarantee -- the record is read by every
// replica's claim loop, so a denied Will parked there is a denied Will that any other broker may
// still decide to publish.
func TestDeniedWillNeverReachesTheDurableOutbox(t *testing.T) {
	_, srv := authzBroker(t, authzConfOneAccount)
	addr := srv.Addr().(*net.TCPAddr)
	host, port := addr.IP.String(), addr.Port

	// A live client, purely so the counter can reach the account manager.
	live, liveR := testMQTTConnectV5(t, &mqttV5ConnInfo{
		clientID: "willq-live", cleanStart: true, user: "alice", pass: "pw",
	}, host, port)
	defer live.Close()
	testMQTTReadConnAckV5(t, liveR)

	connectDelayedWill := func(id, topic string) {
		t.Helper()
		will := &mqttWill{topic: []byte(topic), message: []byte("bye"), qos: 0}
		c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{
			clientID: id, cleanStart: false, user: "alice", pass: "pw",
			will: will, willProps: mqttV5WillDelayProps(30),
			props: mqttV5ConnPropsSessionExpiry(120),
		}, host, port)
		testMQTTReadConnAckV5(t, r)
		// Ungraceful: no DISCONNECT, so the Will is owed.
		c.Close()
	}

	// CONTROL first, and it is not optional: the delayed path writes the record from
	// a teardown goroutine, so "no record" is also what a broker that never enqueues
	// anything produces, and what a fixture whose Will was never armed produces.
	connectDelayedWill("willq-allowed", "wq/allowed")
	deadline := time.Now().Add(10 * time.Second)
	for testMQTTNumPendingWills(t, srv, "willq-live") != 1 {
		if time.Now().After(deadline) {
			t.Fatal("control: an AUTHORIZED delayed Will must be recorded in $MQTT_willq; " +
				"without it the absence asserted below has another cause")
		}
		time.Sleep(50 * time.Millisecond)
	}

	// THE DEFECT: same flow, a subject the account denies publish on.
	connectDelayedWill("willq-denied", "denied/will")
	// The would-be write races this check, so the absence has to hold for a settle
	// period rather than at one instant.
	for waitUntil := time.Now().Add(3 * time.Second); time.Now().Before(waitUntil); time.Sleep(100 * time.Millisecond) {
		if n := testMQTTNumPendingWills(t, srv, "willq-live"); n != 1 {
			t.Fatalf("a DENIED delayed Will was written to $MQTT_willq (pending count %d, want the "+
				"control's 1): the outbox record is read by every replica's claim loop, so parking "+
				"a denied Will there hands the publication to whichever broker fires it", n)
		}
	}
}

// TestQueueScopedDenyOnOrdinarySharedDelivery pins the QUEUE argument on ordinary
// shared QoS 1/2 delivery.
//
// A queue-scoped deny is serialised by $SYS.REQ.USER.INFO as "<subject> <queue>",
// so a guard that passes an empty queue silently downgrades it to a subject-only
// check -- and a subject-only check does not match, so the message is DELIVERED to
// a member the account denied. That is an authorization bypass, not a coverage gap.
//
// carol is the identity: her deny is `deny.topic $mqttshare.>`, which is
// queue-scoped, so a subject-only evaluation of it denies nothing at all.
func TestQueueScopedDenyOnOrdinarySharedDelivery(t *testing.T) {
	_, srv := authzBroker(t, authzConfSubscribeDeny)
	addr := srv.Addr().(*net.TCPAddr)
	host, port := addr.IP.String(), addr.Port

	group := "qsgrp"
	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{
		clientID: "qs-carol", cleanStart: true, user: "carol", pass: "pw",
	}, host, port)
	defer c.Close()
	testMQTTReadConnAckV5(t, r)
	if codes := testMQTTSubV5(t, c, r, 1, []mqttV5SubFilter{
		{topic: "$share/" + group + "/deny/#", opts: 1},
	}); len(codes) != 1 || codes[0] > 2 {
		t.Fatalf("SUBACK: %v", codes)
	}
	testMQTTFlush(t, c, nil, r)

	pubc, pubr := testMQTTConnectV5(t, &mqttV5ConnInfo{
		clientID: "qs-pub", cleanStart: true, user: "alice", pass: "pw",
	}, host, port)
	defer pubc.Close()
	testMQTTReadConnAckV5(t, pubr)
	publish := func(pi uint16, topic string) {
		t.Helper()
		testMQTTPublishV5(t, pubc, 1, pi, topic, []byte("m"))
		if reason, _ := testMQTTReadPubAckV5(t, pubr, pi); reason != mqttReasonSuccess {
			t.Fatalf("PUBACK for %s: 0x%x", topic, reason)
		}
	}

	// CONTROL, and it is sent FIRST so a denied message left pending cannot occupy
	// the group consumer ahead of it. carol's deny names deny.topic specifically, so
	// this sibling subject under the same filter and the same group must arrive --
	// which is what proves the group, the membership and the delivery path are live
	// before anything is asserted absent.
	publish(1, "deny/other")
	if topic, _, _, _, ok := testMQTTTryReadPublishV5(r, 10*time.Second); !ok || topic != "deny/other" {
		t.Fatalf("control: an undenied subject on the same shared filter must be delivered "+
			"(ok=%v topic=%q); without it the absence below has another cause", ok, topic)
	}

	// THE DEFECT: the queue-scoped deny must be honoured on this route too.
	publish(2, "deny/topic")
	if topic, _, _, _, ok := testMQTTTryReadPublishV5(r, 3*time.Second); ok {
		t.Fatalf("a QUEUE-SCOPED subscribe deny was not honoured on ordinary shared delivery "+
			"(delivered %q): the guard must pass the subscription's queue, because "+
			"$SYS.REQ.USER.INFO serialises such a deny as \"subject queue\" and a "+
			"subject-only evaluation of it matches nothing and admits the message", topic)
	}
}
