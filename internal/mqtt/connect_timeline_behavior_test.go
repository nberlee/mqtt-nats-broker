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
	"errors"
	"io"
	"net"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// A CONNECT's timeline names the step it spent its time in. These tests delay one step through
// an existing seam and read the line the reporter renders at the function's return (the report
// hook), so they wait for the whole CONNECT, cleanup included, not for the CONNACK.

type testConnectReport struct {
	line string
	slow bool
}

// testCaptureConnectReport returns the reports of every CONNECT from clientID. The hook is
// process-wide; other tests' CONNECTs are filtered out by client ID.
func testCaptureConnectReport(t *testing.T, clientID string) <-chan testConnectReport {
	t.Helper()
	got := make(chan testConnectReport, 8)
	h := func(cid, line string, slow bool) {
		if cid == clientID {
			got <- testConnectReport{line, slow}
		}
	}
	prev := mqttTestConnectReportHookV.Load()
	mqttTestConnectReportHookV.Store(&h)
	t.Cleanup(func() { mqttTestConnectReportHookV.Store(prev) })
	return got
}

func testAwaitConnectReport(t *testing.T, got <-chan testConnectReport) testConnectReport {
	t.Helper()
	select {
	case r := <-got:
		return r
	case <-time.After(10 * time.Second):
		t.Fatal("the CONNECT's timeline was never reported")
		return testConnectReport{}
	}
}

var testConnectSpanRE = regexp.MustCompile(`(?:; |, )([a-z#:0-9-]+) ([0-9.]+)ms`)

// testConnectSpans parses a report into its span names, in order, and their durations.
func testConnectSpans(line string) ([]string, map[string]time.Duration) {
	var names []string
	durs := map[string]time.Duration{}
	for _, m := range testConnectSpanRE.FindAllStringSubmatch(line, -1) {
		ms, _ := strconv.ParseFloat(m[2], 64)
		names = append(names, m[1])
		durs[m[1]] = time.Duration(ms * float64(time.Millisecond))
	}
	return names, durs
}

// testConnectJump is a CONNECT timeline clock that runs with the real one, plus the jumps a
// test takes inside the step it pauses. A jump is an hour, so only the step holding it can
// reach that length: a slow store, a contended lock or a descheduled goroutine never come
// near it, and the attribution checks below compare against it without any timing margin.
type testConnectJump struct{ off atomic.Int64 }

func (j *testConnectJump) now() time.Time { return time.Now().Add(time.Duration(j.off.Load())) }

func (j *testConnectJump) by(d time.Duration) { j.off.Add(int64(d)) }

func testJumpConnectClock(t *testing.T) *testConnectJump {
	t.Helper()
	j := &testConnectJump{}
	clock := j.now
	prev := mqttTestConnectClockV.Load()
	mqttTestConnectClockV.Store(&clock)
	t.Cleanup(func() { mqttTestConnectClockV.Store(prev) })
	return j
}

// testTenths reads a report's "123.4" as tenths of a millisecond, exactly.
func testTenths(t *testing.T, v string) int64 {
	t.Helper()
	whole, frac, _ := strings.Cut(v, ".")
	w, err := strconv.ParseInt(whole, 10, 64)
	if err != nil || len(frac) > 1 {
		t.Fatalf("not a report duration: %q", v)
	}
	f := int64(0)
	if frac != "" {
		f = int64(frac[0] - '0')
	}
	return w*10 + f
}

// testReadConnectOutcome reads what a CONNECT got on the wire: a success CONNACK (true), a
// failure CONNACK or a close (false). Anything else, or no answer, fails the test.
func testReadConnectOutcome(t *testing.T, c net.Conn, r *mqttReader) bool {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
	head := make([]byte, 1)
	if _, err := io.ReadFull(r.reader, head); err != nil {
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			t.Fatalf("the CONNECT got no answer: %v", err)
		}
		return false // closed without a CONNACK
	}
	if head[0] != mqttPacketConnectAck {
		t.Fatalf("the CONNECT was answered with packet type %#x, not a CONNACK", head[0])
	}
	// The remaining length is a variable byte integer: a v5 CONNACK's reason string can take
	// it past one byte. Then the acknowledge flags and the reason code.
	b := make([]byte, 1)
	for i := 0; ; i++ {
		if i == 4 {
			t.Fatal("a CONNACK remaining length longer than four bytes")
		}
		if _, err := io.ReadFull(r.reader, b); err != nil {
			t.Fatalf("a truncated CONNACK: %v", err)
		}
		if b[0]&0x80 == 0 {
			break
		}
	}
	flagsAndReason := make([]byte, 2)
	if _, err := io.ReadFull(r.reader, flagsAndReason); err != nil {
		t.Fatalf("a truncated CONNACK: %v", err)
	}
	return flagsAndReason[1] == mqttConnAckRCConnectionAccepted
}

// The outcome reader decodes the CONNACK's variable-length remaining length: a refusal whose
// reason string takes it to two bytes is a refusal, not a success read off the flags byte.
func TestConnectOutcomeReaderDecodesALongRefusal(t *testing.T) {
	c := &client{mqtt: &mqtt{proto: mqttProtoLevel5}}
	for _, tc := range []struct {
		name  string
		frame []byte
		want  bool
	}{
		{"a refusal with a long reason string", c.mqttMakeConnAckV5Frame(mqttConnAckRCNotAuthorized, 0, strings.Repeat("r", 200)), false},
		{"a success", c.mqttMakeConnAckV5Frame(mqttConnAckRCConnectionAccepted, 0, _EMPTY_), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !tc.want && tc.frame[1]&0x80 == 0 {
				t.Fatalf("fixture: the refusal's remaining length fits one byte (%#x), so the two-byte case is not reached", tc.frame[1])
			}
			local, peer := net.Pipe()
			t.Cleanup(func() { local.Close(); peer.Close() })
			go func() { _, _ = peer.Write(tc.frame) }()
			if got := testReadConnectOutcome(t, local, &mqttReader{reader: local}); got != tc.want {
				t.Fatalf("read acknowledged=%v, want %v", got, tc.want)
			}
		})
	}
}

var testConnectTotalRE = regexp.MustCompile(`(?:success CONNACK|returned) after ([0-9.]+)ms;`)

// testRequireSpansTileTheConnect holds a report to the timeline's construction: every step
// opens on the clock read that closes the previous one, and the total starts on admit's, so
// the steps up to the success CONNACK (or, without one, every step) add up to the time the
// report leads with, give or take the one-decimal rounding of each printed value. A duration
// charged to two steps breaks the sum. acked is what the client saw on the wire, not what the
// report claims: the report must agree with it before its steps are summed.
func testRequireSpansTileTheConnect(t *testing.T, line string, acked bool) {
	t.Helper()
	m := testConnectTotalRE.FindStringSubmatch(line)
	if m == nil {
		t.Fatalf("the report leads with no total: %s", line)
	}
	total := testTenths(t, m[1])
	if got := strings.Contains(line, "success CONNACK after"); got != acked {
		t.Fatalf("the client was acknowledged=%v but the report says success CONNACK=%v: %s", acked, got, line)
	}
	// One CONNACK, stamped once: a second stamp would open a numbered after-connack#2 and move
	// the instant the total runs to.
	stamps := 0
	for _, sp := range testConnectSpanRE.FindAllStringSubmatch(line, -1) {
		if sp[1] == "after-connack" || strings.HasPrefix(sp[1], "after-connack#") {
			stamps++
		}
	}
	if want := map[bool]int{true: 1, false: 0}[acked]; stamps != want || strings.Contains(line, "after-connack#") {
		t.Fatalf("the report holds %d CONNACK stamps, want %d: %s", stamps, want, line)
	}
	var sum, n int64
	for _, sp := range testConnectSpanRE.FindAllStringSubmatch(line, -1) {
		if acked && sp[1] == "after-connack" {
			break
		}
		sum += testTenths(t, sp[2])
		n++
	}
	if diff := sum - total; diff > n+1 || diff < -(n+1) {
		t.Fatalf("the steps add up to %d.%dms against a total of %sms: a duration is charged "+
			"twice or lost: %s", sum/10, sum%10, m[1], line)
	}
}

// The steps of an accepted CONNECT that resumes nothing, and the cleanup after it.
var testFreshConnectSpans = []string{"admit", "authorize", "account", "gate", "session", "ownership",
	"tenure", "bind", "resume", "finish", "accept-bind", "after-connack", "cleanup:accept-tx", "cleanup:will",
	"cleanup:gate-release", "cleanup:conn-tail", "cleanup:certify", "cleanup:abandon"}

func TestSlowConnectNamesTheOwnershipStep(t *testing.T) {
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	t.Cleanup(func() { testMQTTShutdownServer(s) })
	asm := testMQTTGetGlobalASM(t, s)
	const id = "timeline-ownership"
	const pause = time.Hour
	got := testCaptureConnectReport(t, id)
	jump := testJumpConnectClock(t)

	var paused bool
	asm.mu.Lock()
	asm.testAcceptEntry = func() error {
		if !paused {
			paused = true
			jump.by(pause)
		}
		return nil
	}
	asm.mu.Unlock()

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	t.Cleanup(func() { c.Close() })
	if _, rc, _ := testMQTTReadConnAckV5(t, r); rc != mqttConnAckRCConnectionAccepted {
		t.Fatalf("CONNECT answered %#x", rc)
	}
	rep := testAwaitConnectReport(t, got)
	if !rep.slow {
		t.Fatalf("a CONNECT paused %v in ownership was not reported slow: %s", pause, rep.line)
	}
	names, durs := testConnectSpans(rep.line)
	if strings.Join(names, ",") != strings.Join(testFreshConnectSpans, ",") {
		t.Fatalf("spans = %v\nwant    %v\nline: %s", names, testFreshConnectSpans, rep.line)
	}
	if durs["ownership"] < pause {
		t.Fatalf("ownership = %v, want at least the %v pause inside it: %s", durs["ownership"], pause, rep.line)
	}
	if !strings.HasPrefix(rep.line, `CONNECT from client "`+id+`": success CONNACK after `) {
		t.Fatalf("report does not lead with the success CONNACK: %s", rep.line)
	}
	// The pause is not JetStream's: the step names its own acceptance batch, and the batch's wait
	// is far below the pause the step took.
	m := regexp.MustCompile(`ownership [0-9.]+ms \[([0-9]+) batches ([0-9.]+)ms max ([0-9.]+)ms`).FindStringSubmatch(rep.line)
	if m == nil || m[1] == "0" {
		t.Fatalf("the ownership step does not report its acceptance batch: %s", rep.line)
	}
	if longest, _ := strconv.ParseFloat(m[3], 64); time.Duration(longest*float64(time.Millisecond)) >= pause {
		t.Fatalf("the acceptance batch is reported as waiting %sms, the pause was not JetStream's: %s", m[3], rep.line)
	}
	// The longest batch is one of the step's batches: never more than their total, and the total
	// itself when there is one.
	if batches, longest := testTenths(t, m[2]), testTenths(t, m[3]); longest > batches || (m[1] == "1" && longest != batches) {
		t.Fatalf("the ownership step's longest batch (%sms) is not one of its %s batches totalling %sms: %s",
			m[3], m[1], m[2], rep.line)
	}
	// And the batch's wait is time the step really spent: no more than the step took besides the
	// jump, give or take rounding. A wait recorded as its allowance rather than as elapsed time
	// would exceed it on a prompt store.
	if batches, rest := testTenths(t, m[2]), durs["ownership"]-pause; batches > rest.Microseconds()/100+2 {
		t.Fatalf("the ownership step's batches report %sms, more than the %v it took besides the pause: %s",
			m[2], rest, rep.line)
	}
	testRequireSpansTileTheConnect(t, rep.line, true)
}

func TestSlowConnectNamesTheTenureStep(t *testing.T) {
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	t.Cleanup(func() { testMQTTShutdownServer(s) })
	const id = "timeline-tenure"
	const pause = time.Hour

	// The predecessor of the handoff case: a persistent session, closed, so the clean-start
	// CONNECT below displaces it through the handoff.
	// Every CONNECT of this client ID reports, the predecessor's too, and its reporter runs
	// after its CONNACK: consume its report before the CONNECT under test, so the one read
	// below is that CONNECT's.
	got := testCaptureConnectReport(t, id)
	c0, r0 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, cleanStart: true, props: mqttV5ConnPropsSessionExpiry(60)},
		o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, r0)
	_, _ = c0.Write([]byte{mqttPacketDisconnect, 0})
	c0.Close()
	time.Sleep(200 * time.Millisecond)
	testAwaitConnectReport(t, got)

	jump := testJumpConnectClock(t)
	pauseOnce := make(chan struct{}, 1)
	pauseOnce <- struct{}{}
	h := func(point string) {
		if point == "resume:after-install" {
			select {
			case <-pauseOnce:
				jump.by(pause)
			default:
			}
		}
	}
	prev := mqttTestSharedPauseHookV.Load()
	mqttTestSharedPauseHookV.Store(&h)
	t.Cleanup(func() { mqttTestSharedPauseHookV.Store(prev) })

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	t.Cleanup(func() { c.Close() })
	if _, rc, _ := testMQTTReadConnAckV5(t, r); rc != mqttConnAckRCConnectionAccepted {
		t.Fatalf("CONNECT answered %#x", rc)
	}
	rep := testAwaitConnectReport(t, got)
	names, durs := testConnectSpans(rep.line)
	if durs["tenure"] < pause {
		t.Fatalf("tenure = %v, want at least the %v pause inside it: %s", durs["tenure"], pause, rep.line)
	}
	for _, other := range []string{"ownership", "predecessor", "bind"} {
		if durs[other] >= pause {
			t.Fatalf("the tenure pause was charged to %s too (%v): %s", other, durs[other], rep.line)
		}
	}
	// The step holds the tenure mint's own authority request, made through the CONNECT's
	// budget, so a tenure boundary opened after the mint is caught on a fast store too.
	if !regexp.MustCompile(`, tenure [0-9.]+ms \[[1-9][0-9]* requests `).MatchString(rep.line) {
		t.Fatalf("the tenure step does not itemize the mint's request: %s", rep.line)
	}
	testRequireSpansTileTheConnect(t, rep.line, true)
	has := map[string]bool{}
	for _, n := range names {
		has[n] = true
	}
	if !has["predecessor"] {
		t.Fatalf("a clean-start handoff over a persistent predecessor shows no predecessor step: %s", rep.line)
	}
}

func TestSlowRefusedConnectNamesTheFailedStepAndItsCleanup(t *testing.T) {
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	t.Cleanup(func() { testMQTTShutdownServer(s) })
	asm := testMQTTGetGlobalASM(t, s)
	const id = "timeline-refused"
	const pause = time.Hour
	got := testCaptureConnectReport(t, id)
	jump := testJumpConnectClock(t)

	refused := errors.New("test: the ownership step is refused")
	asm.mu.Lock()
	asm.testAcceptEntry = func() error { return refused }
	asm.testCertified = func(c *client, _ *mqttCloseCert) {
		if c.mqtt.cid == id {
			jump.by(pause)
		}
	}
	asm.mu.Unlock()

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, cleanStart: true}, o.MQTT.Host, o.MQTT.Port)
	t.Cleanup(func() { c.Close() })
	// The refusal may answer with a failure CONNACK or close without one. Either way the report
	// below decides acceptance: it says whether a success CONNACK was written.
	acked := testReadConnectOutcome(t, c, r)
	rep := testAwaitConnectReport(t, got)
	if !rep.slow {
		t.Fatalf("a refusal whose certification took %v was not reported slow: %s", pause, rep.line)
	}
	if !strings.Contains(rep.line, "no success CONNACK") {
		t.Fatalf("a refused CONNECT is reported as acknowledged: %s", rep.line)
	}
	_, durs := testConnectSpans(rep.line)
	if durs["cleanup:certify"] < pause {
		t.Fatalf("cleanup:certify = %v, want at least the %v pause inside it: %s", durs["cleanup:certify"], pause, rep.line)
	}
	if !strings.Contains(rep.line, "(failed here)") || !regexp.MustCompile(`ownership [0-9.]+ms \(failed here\)`).MatchString(rep.line) {
		t.Fatalf("the ownership step is not named as the one the CONNECT failed in: %s", rep.line)
	}
	if durs["ownership"] >= pause {
		t.Fatalf("the certification's delay was charged to ownership (%v): %s", durs["ownership"], rep.line)
	}
	if acked {
		t.Fatalf("a CONNECT whose ownership step was refused was acknowledged on the wire: %s", rep.line)
	}
	testRequireSpansTileTheConnect(t, rep.line, acked)
	if !strings.Contains(rep.line, refused.Error()) {
		t.Fatalf("the report does not carry the returned error: %s", rep.line)
	}
}

// A resumed session with a subscription runs the phase-subscription sweep as deferred cleanup.
func TestResumedConnectNamesItsPhaseSubscriptionCleanup(t *testing.T) {
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	t.Cleanup(func() { testMQTTShutdownServer(s) })
	const id = "timeline-resume"

	// Every CONNECT of this client ID reports, the predecessor's too, and its reporter runs
	// after its CONNACK: consume its report before the CONNECT under test, so the one read
	// below is that CONNECT's.
	got := testCaptureConnectReport(t, id)
	c0, r0 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, cleanStart: true, props: mqttV5ConnPropsSessionExpiry(60)},
		o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, r0)
	testMQTTSubV5(t, c0, r0, 1, []mqttV5SubFilter{{topic: "timeline/topic", opts: 1}})
	_, _ = c0.Write([]byte{mqttPacketDisconnect, 0})
	c0.Close()
	time.Sleep(200 * time.Millisecond)
	testAwaitConnectReport(t, got)

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, cleanStart: false, props: mqttV5ConnPropsSessionExpiry(60)},
		o.MQTT.Host, o.MQTT.Port)
	t.Cleanup(func() { c.Close() })
	if present, rc, _ := testMQTTReadConnAckV5(t, r); rc != mqttConnAckRCConnectionAccepted || !present {
		t.Fatalf("resume answered rc=%#x present=%v", rc, present)
	}
	rep := testAwaitConnectReport(t, got)
	names, _ := testConnectSpans(rep.line)
	if !strings.Contains(","+strings.Join(names, ",")+",", ",cleanup:phase-subs,") {
		t.Fatalf("a resumed session with a subscription shows no phase-subscription cleanup: %s", rep.line)
	}
}

// The checks and writes after the subscriptions are restored — here a shared group's membership
// ownership CAS — are the finish step, not the resume.
func TestSlowSharedResumeNamesItsFinishStep(t *testing.T) {
	o := testMQTTDefaultOptionsV5()
	s := testMQTTRunServer(t, o)
	t.Cleanup(func() { testMQTTShutdownServer(s) })
	const id = "timeline-shared-finish"
	const pause = time.Hour

	// Every CONNECT of this client ID reports, the predecessor's too, and its reporter runs
	// after its CONNACK: consume its report before the CONNECT under test, so the one read
	// below is that CONNECT's.
	got := testCaptureConnectReport(t, id)
	c0, r0 := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, cleanStart: true, props: mqttV5ConnPropsSessionExpiry(60)},
		o.MQTT.Host, o.MQTT.Port)
	testMQTTReadConnAckV5(t, r0)
	testMQTTSubV5(t, c0, r0, 1, []mqttV5SubFilter{{topic: "$share/g/timeline/shared", opts: 1}})
	_, _ = c0.Write([]byte{mqttPacketDisconnect, 0})
	c0.Close()
	time.Sleep(200 * time.Millisecond)
	testAwaitConnectReport(t, got)

	jump := testJumpConnectClock(t)
	pauseOnce := make(chan struct{}, 1)
	pauseOnce <- struct{}{}
	h := func(boundary string) {
		if boundary == "after-ownership-cas" {
			select {
			case <-pauseOnce:
				jump.by(pause)
			default:
			}
		}
	}
	prev := mqttTestSharedArbitratePauseV.Load()
	mqttTestSharedArbitratePauseV.Store(&h)
	t.Cleanup(func() { mqttTestSharedArbitratePauseV.Store(prev) })

	c, r := testMQTTConnectV5(t, &mqttV5ConnInfo{clientID: id, cleanStart: false, props: mqttV5ConnPropsSessionExpiry(60)},
		o.MQTT.Host, o.MQTT.Port)
	t.Cleanup(func() { c.Close() })
	if present, rc, _ := testMQTTReadConnAckV5(t, r); rc != mqttConnAckRCConnectionAccepted || !present {
		t.Fatalf("resume answered rc=%#x present=%v", rc, present)
	}
	rep := testAwaitConnectReport(t, got)
	names, durs := testConnectSpans(rep.line)
	if durs["finish"] < pause {
		t.Fatalf("finish = %v, want at least the %v pause after the ownership CAS: %s", durs["finish"], pause, rep.line)
	}
	if durs["resume"] >= pause {
		t.Fatalf("the post-restore pause was charged to resume (%v): %s", durs["resume"], rep.line)
	}
	testRequireSpansTileTheConnect(t, rep.line, true)
	n := 0
	for _, name := range names {
		if strings.HasPrefix(name, "finish") {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("%d finish spans, want one: %s", n, rep.line)
	}
}
