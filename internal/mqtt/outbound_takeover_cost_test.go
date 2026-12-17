//go:build mqtt_fulltests

package mqtt

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nuid"
)

// The cost of taking over an active QoS 1 session, measured on its own.
//
// One MQTT 5 session holds an ordinary QoS 1 subscription with a 2,000-message backlog on broker A.
// The client answers the first 64 deliveries with PUBACK and stops reading; then the same client ID
// connects to broker B (Clean Start false) while A is still connected, and B serves the rest. Two
// rows:
//
//   - controlled: the 64 source confirmations A's broker started for those PUBACKs are held after
//     their enqueue (outbound_takeover_cost_shim_test.go), so 64 confirmation slots are verified
//     occupied for this session at the cut, and released once B's CONNACK proves B owns the session;
//     a tree with no such confirmations runs the same client cut with nothing held;
//   - unheld: the same client cut, the confirmations left to run.
//
// Clocks (all on the client's packet reads): t0 just before B's CONNECT is written (B's TCP
// connection is established before it), tc the CONNACK read, tf the first PUBLISH read on B, tu
// the last first receipt on B of the 1,936 messages not PUBACKed on A, td the consumer verified
// drained (nothing pending, nothing awaiting acknowledgement) with B's session tracking nothing.
// A repeat is any further complete PUBLISH of a logical message already read on either connection,
// whatever its identifier or DUP flag. Requests are counted on both brokers' store clients from
// t0 to td, and separately through an observation tail of two AckWait intervals.
//
// Run: MQTTNB_OUTBOUND_TAKEOVER_BENCH=1 MQTTNB_OUTBOUND_TAKEOVER_BENCH_ROW=controlled|unheld
// go test -tags mqtt_fulltests -run '^TestMQTTOutboundTakeoverCost$' ./internal/mqtt/
const (
	outboundTakeoverBenchEnv      = "MQTTNB_OUTBOUND_TAKEOVER_BENCH"
	outboundTakeoverBenchRowEnv   = "MQTTNB_OUTBOUND_TAKEOVER_BENCH_ROW"
	outboundTakeoverBenchLabelEnv = "MQTTNB_OUTBOUND_TAKEOVER_BENCH_LABEL"

	takeoverMessages    = 2000
	takeoverCut         = 64
	takeoverPayloadSize = 128
	takeoverInflight    = 128
	takeoverAckWait     = 30 * time.Second
	takeoverRemainder   = takeoverMessages - takeoverCut
	takeoverWait        = 5 * time.Minute
	takeoverBarrierCap  = 20 * time.Second
	takeoverPoll        = 20 * time.Millisecond
)

// takeoverReceipt is one complete PUBLISH read by the client.
type takeoverReceipt struct {
	conn  string // "A" or "B"
	seq   int
	pi    uint16
	dup   bool
	at    time.Time
	acked bool // answered with PUBACK on this connection
}

// takeoverLedger is every receipt of every logical message, across both connections.
type takeoverLedger struct {
	run string
	mu  sync.Mutex
	by  map[int][]*takeoverReceipt
	all []*takeoverReceipt
	// B's frames: PUBLISHes read, PUBACKs written, and any other packet types read.
	bPublishes, bPubAcks int
	bOther               map[byte]int
	aDisconnect          string
	aDisconnectAt        time.Time
}

func (l *takeoverLedger) add(r *takeoverReceipt) {
	l.mu.Lock()
	l.by[r.seq] = append(l.by[r.seq], r)
	l.all = append(l.all, r)
	l.mu.Unlock()
}

// takeoverParsePublish decodes an MQTT 5 PUBLISH body into the payload's logical sequence.
func takeoverParsePublish(run string, flags byte, body []byte) (seq int, pi uint16, err error) {
	if len(body) < 2 {
		return 0, 0, fmt.Errorf("short PUBLISH")
	}
	tl := int(binary.BigEndian.Uint16(body))
	rest := body[2+tl:]
	if (flags&mqttPubFlagQoS)>>1 > 0 {
		pi = binary.BigEndian.Uint16(rest)
		rest = rest[2:]
	}
	plen, n := binary.Uvarint(rest) // MQTT's variable byte integer is the same little-endian base-128 form
	if n <= 0 || int(plen)+n > len(rest) {
		return 0, 0, fmt.Errorf("malformed PUBLISH properties")
	}
	payload := string(rest[n+int(plen):])
	parts := strings.SplitN(payload, ":", 3)
	if len(parts) < 3 || parts[0] != run {
		return 0, 0, fmt.Errorf("foreign payload %q", payload)
	}
	seq, err = strconv.Atoi(parts[1])
	return seq, pi, err
}

func takeoverPayload(run string, seq int) []byte {
	p := []byte(fmt.Sprintf("%s:%06d:", run, seq))
	for len(p) < takeoverPayloadSize {
		p = append(p, 'x')
	}
	return p
}

// takeoverConsumerState is the consumer's own accounting at one instant.
type takeoverConsumerState struct {
	numPending, ackPending, redeliveredNow int
	ackFloor, deliveredStream              uint64
	deliveredConsumer                      uint64
}

func takeoverConsumer(js nats.JetStreamContext, durable string) (takeoverConsumerState, error) {
	ci, err := js.ConsumerInfo(mqttStreamName, durable)
	if err != nil {
		return takeoverConsumerState{}, err
	}
	return takeoverConsumerState{numPending: int(ci.NumPending), ackPending: ci.NumAckPending,
		redeliveredNow: ci.NumRedelivered, ackFloor: ci.AckFloor.Stream,
		deliveredStream: ci.Delivered.Stream, deliveredConsumer: ci.Delivered.Consumer}, nil
}

// takeoverCensus counts one broker's store-client requests by class (outboundDeliveryCensusClass).
type takeoverCensus struct {
	jsa *mqttJSA
	mu  sync.Mutex
	n   map[string]int
}

func startTakeoverCensus(t *testing.T, s *Server) *takeoverCensus {
	c := &takeoverCensus{jsa: &asmOf(t, s).jsa, n: map[string]int{}}
	obs := func(ev mqttJSARequestEvent) {
		if ev.Kind != mqttJSARequestSent {
			return
		}
		cls := outboundDeliveryCensusClass(ev.Subject, ev.Body)
		c.mu.Lock()
		c.n[cls]++
		c.mu.Unlock()
	}
	c.jsa.testObserveRequest.Store(&obs)
	return c
}

func (c *takeoverCensus) stop() map[string]int {
	c.jsa.testObserveRequest.Store(nil)
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]int, len(c.n))
	for k, v := range c.n {
		out[k] = v
	}
	return out
}

func takeoverCensusTotal(m map[string]int) int {
	n := 0
	for _, v := range m {
		n += v
	}
	return n
}

func takeoverCensusString(m map[string]int) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, m[k]))
	}
	return "{" + strings.Join(parts, " ") + "}"
}

func TestMQTTOutboundTakeoverCost(t *testing.T) {
	if os.Getenv(outboundTakeoverBenchEnv) != "1" {
		t.Skipf("set %s=1 to run the takeover cost measurement", outboundTakeoverBenchEnv)
	}
	row := os.Getenv(outboundTakeoverBenchRowEnv)
	if row == _EMPTY_ {
		row = "controlled"
	}
	if row != "controlled" && row != "unheld" {
		t.Fatalf("%s=%q: want controlled or unheld", outboundTakeoverBenchRowEnv, row)
	}
	label := os.Getenv(outboundTakeoverBenchLabelEnv)
	controlled := row == "controlled"

	cl := testNewJetStreamCluster(t, 3)
	tweak := func(o *Options) {
		o.MQTT.AckWait = takeoverAckWait
		o.MQTT.MaxAckPending = takeoverInflight
	}
	a := cl.startBroker(t, 0, tweak)
	b := cl.startBroker(t, 1, tweak)
	nc, err := nats.Connect(strings.Join(cl.orderedURLs(2), ","))
	if err != nil {
		t.Fatalf("observer NATS connect: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := nc.JetStream(nats.MaxWait(10 * time.Second))
	if err != nil {
		t.Fatalf("observer JetStream context: %v", err)
	}

	run := nuid.Next()
	id := "otake-" + run
	topic := "otake/" + run
	ledger := &takeoverLedger{run: run, by: map[int][]*takeoverReceipt{}, bOther: map[byte]int{}}
	props := append(mqttV5ConnPropsSessionExpiry(3600), mqttV5ConnPropsReceiveMax(takeoverInflight)...)

	// A: the session, its subscription, and nothing read until the backlog is published.
	ac, amr := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, cleanStart: true, props: props},
		a.opts.MQTT.Host, a.opts.MQTT.Port)
	t.Cleanup(func() { ac.Close() })
	if _, reason, _ := testMQTTReadConnAckV5(t, amr); reason != mqttReasonSuccess {
		t.Fatalf("A CONNECT refused: 0x%x", reason)
	}
	testMQTTSubV5(t, ac, amr, 1, []mqttV5SubFilter{{topic: topic, opts: 1}})
	sessA := testMQTTGetClient(t, a.s, id).mqtt.sess
	var barrier *takeoverConfirmBarrier
	if controlled {
		barrier = takeoverInstallConfirmBarrier(sessA)
		t.Cleanup(barrier.remove)
	}

	// The backlog, published through B and every publish acknowledged before anything is read.
	pc, pr := testMQTTConnect(t, &mqttConnInfo{clientID: "otake-pub-" + run, cleanSess: true}, b.opts.MQTT.Host, b.opts.MQTT.Port)
	testMQTTCheckConnAck(t, pr, mqttConnAckRCConnectionAccepted, false)
	for i := 0; i < takeoverMessages; i++ {
		testMQTTPublish(t, pc, pr, 1, false, false, topic, uint16(i%65535+1), takeoverPayload(run, i))
	}
	pc.Close()

	// A answers the first 64 deliveries and stops reading.
	abr := bufio.NewReader(ac)
	_ = ac.SetReadDeadline(time.Now().Add(takeoverWait))
	var firstARead, lastAck time.Time
	ackedOnA := map[int]bool{}
	for len(ackedOnA) < takeoverCut {
		pt, body, err := inboundAckBenchReadPacket(abr)
		if err != nil {
			t.Fatalf("reading A's deliveries: %v", err)
		}
		if pt&mqttPacketMask != mqttPacketPub {
			continue
		}
		seq, pi, err := takeoverParsePublish(run, pt, body)
		if err != nil {
			t.Fatal(err)
		}
		now := time.Now()
		if firstARead.IsZero() {
			firstARead = now
		}
		ledger.add(&takeoverReceipt{conn: "A", seq: seq, pi: pi, dup: pt&mqttPubFlagDup != 0, at: now, acked: true})
		if _, err := ac.Write([]byte{mqttPacketPubAck, 2, byte(pi >> 8), byte(pi)}); err != nil {
			t.Fatalf("A PUBACK: %v", err)
		}
		lastAck = time.Now()
		ackedOnA[seq] = true
	}
	_ = ac.SetReadDeadline(time.Time{})

	// The cut's confirmation state.
	held := -1
	var slots int
	if controlled && takeoverConfirmBarrierApplicable() {
		deadline := time.Now().Add(20 * time.Second)
		for barrier.heldNow() < takeoverCut {
			if time.Now().After(deadline) {
				t.Fatalf("the controlled cut never held %d confirmations: %d held, %d slots occupied",
					takeoverCut, barrier.heldNow(), takeoverConfirmSlotsOccupied(a.s))
			}
			time.Sleep(5 * time.Millisecond)
		}
		held, slots = barrier.heldNow(), takeoverConfirmSlotsOccupied(a.s)
		if held != takeoverCut || slots != takeoverCut {
			t.Fatalf("controlled cut: %d confirmations held and %d window slots occupied, want %d each",
				held, slots, takeoverCut)
		}
	} else {
		time.Sleep(200 * time.Millisecond) // A's read loop takes the PUBACKs; nothing is held
		slots = takeoverConfirmSlotsOccupied(a.s)
	}
	var durable string
	sessA.mu.Lock()
	aTracked := len(sessA.pendingPublish)
	for _, p := range sessA.pendingPublish {
		if p != nil && p.jsDur != _EMPTY_ {
			durable = p.jsDur
			break
		}
	}
	sessA.mu.Unlock()
	if durable == _EMPTY_ {
		t.Fatal("A's session tracks no delivery to name its consumer by")
	}
	atCut, err := takeoverConsumer(js, durable)
	if err != nil {
		t.Fatalf("consumer at the cut: %v", err)
	}

	// B: transport established outside the clock; the census on both brokers from here.
	bc, err := net.Dial("tcp", net.JoinHostPort(b.opts.MQTT.Host, strconv.Itoa(b.opts.MQTT.Port)))
	if err != nil {
		t.Fatalf("dial B: %v", err)
	}
	t.Cleanup(func() { bc.Close() })
	connect := mqttV5CreateConnect(&mqttV5ConnInfo{clientID: id, cleanStart: false, props: props})
	censusA, censusB := startTakeoverCensus(t, a.s), startTakeoverCensus(t, b.s)

	// A's remaining frames, read (never answered) from the cut on, and its displacement.
	aDone := make(chan struct{})
	go func() {
		defer close(aDone)
		for {
			pt, body, err := inboundAckBenchReadPacket(abr)
			if err != nil {
				ledger.mu.Lock()
				if ledger.aDisconnect == _EMPTY_ {
					ledger.aDisconnect, ledger.aDisconnectAt = "closed: "+err.Error(), time.Now()
				}
				ledger.mu.Unlock()
				return
			}
			switch pt & mqttPacketMask {
			case mqttPacketPub:
				if seq, pi, perr := takeoverParsePublish(run, pt, body); perr == nil {
					ledger.add(&takeoverReceipt{conn: "A", seq: seq, pi: pi, dup: pt&mqttPubFlagDup != 0, at: time.Now()})
				}
			case mqttPacketDisconnect:
				reason := "none"
				if len(body) > 0 {
					reason = fmt.Sprintf("0x%02x", body[0])
				}
				ledger.mu.Lock()
				ledger.aDisconnect, ledger.aDisconnectAt = "DISCONNECT "+reason, time.Now()
				ledger.mu.Unlock()
			}
		}
	}()

	var releasedAt time.Time
	releaseWhy := "n/a"
	if controlled && takeoverConfirmBarrierApplicable() {
		releaseWhy = "pending"
	}
	var releaseMu sync.Mutex
	release := func(why string) {
		releaseMu.Lock()
		defer releaseMu.Unlock()
		if barrier == nil || releaseWhy != "pending" {
			return
		}
		releasedAt, releaseWhy = time.Now(), why
		barrier.release()
	}

	t0 := time.Now()
	if _, err := bc.Write(connect); err != nil {
		t.Fatalf("B CONNECT: %v", err)
	}
	fallback := time.AfterFunc(takeoverBarrierCap, func() { release("cap") })
	bbr := bufio.NewReader(bc)
	_ = bc.SetReadDeadline(time.Now().Add(takeoverWait))
	pt, body, err := inboundAckBenchReadPacket(bbr)
	tc := time.Now()
	if err != nil || pt&mqttPacketMask != mqttPacketConnectAck || len(body) < 2 {
		t.Fatalf("B CONNACK: type 0x%x, %v", pt, err)
	}
	release("connack")
	fallback.Stop()
	if body[1] != mqttReasonSuccess || body[0]&0x01 == 0 {
		t.Fatalf("B CONNACK: reason 0x%x, session present %v; want success with the session present",
			body[1], body[0]&0x01 != 0)
	}

	// B answers every delivery at once.
	var firstB time.Time
	bDone := make(chan struct{})
	bErr := make(chan error, 1)
	go func() {
		defer close(bDone)
		_ = bc.SetReadDeadline(time.Time{})
		for {
			pt, body, err := inboundAckBenchReadPacket(bbr)
			if err != nil {
				bErr <- err
				return
			}
			if pt&mqttPacketMask != mqttPacketPub {
				ledger.mu.Lock()
				ledger.bOther[pt&mqttPacketMask]++
				ledger.mu.Unlock()
				continue
			}
			now := time.Now()
			seq, pi, perr := takeoverParsePublish(run, pt, body)
			if perr != nil {
				bErr <- perr
				return
			}
			ledger.add(&takeoverReceipt{conn: "B", seq: seq, pi: pi, dup: pt&mqttPubFlagDup != 0, at: now, acked: true})
			if _, err := bc.Write([]byte{mqttPacketPubAck, 2, byte(pi >> 8), byte(pi)}); err != nil {
				bErr <- err
				return
			}
			ledger.mu.Lock()
			if firstB.IsZero() {
				firstB = now
			}
			ledger.bPublishes++
			ledger.bPubAcks++
			ledger.mu.Unlock()
		}
	}()

	// tu: every message not PUBACKed on A has been read on B at least once.
	remainderOnB := func() (int, time.Time) {
		ledger.mu.Lock()
		defer ledger.mu.Unlock()
		n, last := 0, time.Time{}
		for seq := 0; seq < takeoverMessages; seq++ {
			if ackedOnA[seq] {
				continue
			}
			for _, r := range ledger.by[seq] {
				if r.conn == "B" {
					n++
					if r.at.After(last) {
						last = r.at
					}
					break
				}
			}
		}
		return n, last
	}
	var tu time.Time
	timedOut := _EMPTY_
	deadline := time.Now().Add(takeoverWait)
	for {
		n, last := remainderOnB()
		if n == takeoverRemainder {
			tu = last
			break
		}
		if time.Now().After(deadline) {
			timedOut = fmt.Sprintf("remainder: %d of %d read on B", n, takeoverRemainder)
			break
		}
		time.Sleep(takeoverPoll)
	}

	// td: the consumer drained and B's session tracking nothing.
	var td time.Time
	var atEnd takeoverConsumerState
	sessB := testMQTTGetClient(t, b.s, id).mqtt.sess
	for {
		st, cerr := takeoverConsumer(js, durable)
		sessB.mu.Lock()
		bTracked := len(sessB.pendingPublish)
		sessB.mu.Unlock()
		if cerr == nil && st.numPending == 0 && st.ackPending == 0 && bTracked == 0 {
			td, atEnd = time.Now(), st
			break
		}
		if time.Now().After(deadline) {
			timedOut += fmt.Sprintf(" drain: consumer %+v err %v, B tracking %d", st, cerr, bTracked)
			td, atEnd = time.Now(), st
			break
		}
		time.Sleep(takeoverPoll)
	}
	reqA, reqB := censusA.stop(), censusB.stop()

	// The observation tail: two AckWait intervals, requests counted separately.
	tailA, tailB := startTakeoverCensus(t, a.s), startTakeoverCensus(t, b.s)
	time.Sleep(2 * takeoverAckWait)
	tailReqA, tailReqB := tailA.stop(), tailB.stop()
	select {
	case err := <-bErr:
		t.Fatalf("B's reader: %v", err)
	default:
	}

	// The ledger: repeats by what the first receipt was, identifier against the previous receipt, DUP.
	type cell struct{ sameDup0, sameDup1, diffDup0, diffDup1 int }
	cats := map[string]*cell{"ackedOnA": {}, "unansweredOnA": {}, "firstOnB": {}}
	late := map[string]*cell{"ackedOnA": {}, "unansweredOnA": {}, "firstOnB": {}}
	missing, missingOnB, inversions := 0, 0, 0
	ledger.mu.Lock()
	for seq := 0; seq < takeoverMessages; seq++ {
		rs := ledger.by[seq]
		if len(rs) == 0 {
			missing++
			continue
		}
		sort.SliceStable(rs, func(i, j int) bool { return rs[i].at.Before(rs[j].at) })
		cat := "firstOnB"
		if rs[0].conn == "A" {
			cat = "unansweredOnA"
			if rs[0].acked {
				cat = "ackedOnA"
			}
		}
		onB := false
		for i, r := range rs {
			if r.conn == "B" {
				onB = true
			}
			if i == 0 {
				continue
			}
			c := cats[cat]
			if r.at.After(td) {
				c = late[cat]
			}
			same := r.pi == rs[i-1].pi
			switch {
			case same && !r.dup:
				c.sameDup0++
			case same && r.dup:
				c.sameDup1++
			case !same && !r.dup:
				c.diffDup0++
			default:
				c.diffDup1++
			}
		}
		if !ackedOnA[seq] && !onB {
			missingOnB++
		}
	}
	// Order of first receipts on B.
	var firstOnB []*takeoverReceipt
	seen := map[int]bool{}
	for _, r := range ledger.all {
		if r.conn == "B" && !seen[r.seq] {
			seen[r.seq] = true
			firstOnB = append(firstOnB, r)
		}
	}
	maxSeq := -1
	for _, r := range firstOnB {
		if r.seq < maxSeq {
			inversions++
		} else {
			maxSeq = r.seq
		}
	}
	aRead := 0
	for _, r := range ledger.all {
		if r.conn == "A" {
			aRead++
		}
	}
	bPublishes, bPubAcks, aDisc, aDiscAt, firstBAt := ledger.bPublishes, ledger.bPubAcks, ledger.aDisconnect, ledger.aDisconnectAt, firstB
	bOther := make(map[byte]int, len(ledger.bOther))
	for k, v := range ledger.bOther {
		bOther[k] = v
	}
	ledger.mu.Unlock()

	ms := func(d time.Duration) string {
		return strconv.FormatFloat(float64(d)/float64(time.Millisecond), 'f', 1, 64)
	}
	since := func(at time.Time) string {
		if at.IsZero() {
			return "never"
		}
		return ms(at.Sub(t0))
	}
	cellStr := func(m map[string]*cell) string {
		var parts []string
		for _, k := range []string{"ackedOnA", "unansweredOnA", "firstOnB"} {
			c := m[k]
			parts = append(parts, fmt.Sprintf("%s[same/dup0=%d same/dup1=%d diff/dup0=%d diff/dup1=%d]",
				k, c.sameDup0, c.sameDup1, c.diffDup0, c.diffDup1))
		}
		return strings.Join(parts, " ")
	}
	totalA, totalB := takeoverCensusTotal(reqA), takeoverCensusTotal(reqB)
	remainderRate := "n/a"
	if !tu.IsZero() {
		remainderRate = strconv.FormatFloat(float64(takeoverRemainder)/tu.Sub(t0).Seconds(), 'f', 1, 64)
	}
	releaseDelay := "n/a"
	if !releasedAt.IsZero() {
		releaseDelay = ms(releasedAt.Sub(t0))
	}
	t.Logf("label=%s row=%s barrier_applicable=%v cut: a_read=%d a_puback=%d held=%d slots=%d a_tracking=%d "+
		"consumer{pending=%d ack_pending=%d ack_floor=%d delivered_stream=%d delivered_consumer=%d redelivered_now=%d} "+
		"age_first_a_read_ms=%s age_last_puback_ms=%s",
		label, row, takeoverConfirmBarrierApplicable(), takeoverCut, takeoverCut, held, slots, aTracked,
		atCut.numPending, atCut.ackPending, atCut.ackFloor, atCut.deliveredStream, atCut.deliveredConsumer, atCut.redeliveredNow,
		ms(t0.Sub(firstARead)), ms(t0.Sub(lastAck)))
	t.Logf("label=%s row=%s clocks_ms: connack=%s first_publish=%s remainder=%s drained=%s connack_to_remainder=%s "+
		"remainder_rate=%s/s release=%s@%s a_displaced=%q@%s poll_ms=%s timeout=%q",
		label, row, ms(tc.Sub(t0)), since(firstBAt), since(tu), ms(td.Sub(t0)), func() string {
			if tu.IsZero() {
				return "never"
			}
			return ms(tu.Sub(tc))
		}(), remainderRate, releaseWhy, releaseDelay, aDisc, since(aDiscAt), ms(takeoverPoll), timedOut)
	t.Logf("label=%s row=%s delivery: missing=%d missing_remainder_on_b=%d b_first_order_inversions=%d a_frames_read=%d "+
		"b_publishes=%d b_pubacks=%d b_other_packets=%v repeats{%s} late_repeats{%s} "+
		"source_redeliveries=%d (consumer delivery delta %d minus stream delta %d) redelivered_now_end=%d",
		label, row, missing, missingOnB, inversions, aRead, bPublishes, bPubAcks, bOther, cellStr(cats), cellStr(late),
		int(atEnd.deliveredConsumer-atCut.deliveredConsumer)-int(atEnd.deliveredStream-atCut.deliveredStream),
		atEnd.deliveredConsumer-atCut.deliveredConsumer, atEnd.deliveredStream-atCut.deliveredStream, atEnd.redeliveredNow)
	t.Logf("label=%s row=%s requests t0->td: a+b=%d (%.2f per remaining delivery) b=%d (%.2f) a=%d; tail a=%d b=%d; "+
		"a_classes=%s b_classes=%s tail_a=%s tail_b=%s",
		label, row, totalA+totalB, float64(totalA+totalB)/takeoverRemainder, totalB, float64(totalB)/takeoverRemainder, totalA,
		takeoverCensusTotal(tailReqA), takeoverCensusTotal(tailReqB),
		takeoverCensusString(reqA), takeoverCensusString(reqB), takeoverCensusString(tailReqA), takeoverCensusString(tailReqB))
	bc.Close()
	<-bDone
	ac.Close()
	<-aDone
}
