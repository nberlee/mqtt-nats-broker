// Copyright 2024 The NATS Authors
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
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// issue #89: every retargeted CAS in the $MQTT.inflight. space rebuilds from the record it just read.
//
// The tests below are organized by what a rebuild PRESERVES — the fact a concurrent
// writer proved between the caller's build and its re-target — because that is the
// property, and a per-site assertion would go stale the moment a sixth writer appears.

// testRegisterAt reads the register on pi and fails the test if it is not there.
func testRegisterAt(t *testing.T, e *testInflightEnv, pi uint16) (*mqttInflightRecord, *StoredMsg) {
	t.Helper()
	rec, smsg := e.loadRegister(t, pi)
	if rec == nil || smsg == nil {
		t.Fatalf("the register on packet identifier %d must exist", pi)
	}
	return rec, smsg
}

func TestMQTTInflightVerdictReapForgetsOnlyOnProof(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "client-verdict-property")
	dur := e.sharedDur(t)
	sseq := e.publishSource(t, dur)
	pi := e.track(t, dur, sseq, 1)
	vrec, smsg := testRegisterAt(t, e, pi)
	nonce := e.nonceOf(pi)

	e.sess.mu.Lock()
	e.sess.voidRegNonceLocked(nonce)
	e.sess.mu.Unlock()

	// A delete that FAILS keeps the register and the verdict: the next scan retries the
	// whole sequence against a verdict that is already durable.
	e.asm.mu.Lock()
	e.asm.testInflightDelete = func(uint64) error { return fmt.Errorf("test: the delete could not be proven") }
	e.asm.mu.Unlock()
	if e.sess.reapRegisterWithVerdict(smsg.Sequence, nonce, false, vrec, smsg.Subject, nil) {
		t.Fatal("an unproven delete must not report the register gone")
	}
	e.sess.mu.Lock()
	_, stillHeld := e.sess.voidedRegNonces[nonce]
	e.sess.mu.Unlock()
	if !stillHeld {
		t.Fatal("the verdict was forgotten against a delete that was never proven")
	}

	e.asm.mu.Lock()
	e.asm.testInflightDelete = nil
	e.asm.mu.Unlock()
	if !e.sess.reapRegisterWithVerdict(smsg.Sequence, nonce, false, vrec, smsg.Subject, nil) {
		t.Fatal("a proven delete must report the register gone")
	}
	e.sess.mu.Lock()
	_, held := e.sess.voidedRegNonces[nonce]
	e.sess.mu.Unlock()
	if held {
		t.Fatal("a verdict whose register was deleted WITH PROOF must be forgotten, or it accumulates for the session's life")
	}
	if rec, _ := e.loadRegister(t, pi); rec != nil {
		t.Fatal("the register must be gone")
	}
}

// The send section holds the identifier for as long as the write does — including
// across a session discard, which resets the identifier counter to zero.
func TestMQTTInflightSendSectionHoldsTheIdentifier(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "client-send-section")
	dur := e.sharedDur(t)
	sseq := e.publishSource(t, dur)
	pi := e.track(t, dur, sseq, 1)

	e.sess.mu.Lock()
	e.sess.c = e.c
	token, ok := e.sess.beginSendLocked(e.c, pi, dur, sseq)
	e.sess.mu.Unlock()
	if !ok || token.token == _EMPTY_ {
		t.Fatal("a confirmed entry on this session's connection must be reservable")
	}

	// A second section for the same identifier is refused while the first is open.
	e.sess.mu.Lock()
	_, twice := e.sess.beginSendLocked(e.c, pi, dur, sseq)
	e.sess.mu.Unlock()
	if twice {
		t.Fatal("two send sections for one identifier would put two PUBLISHes on the wire under it")
	}

	// And refused even when the ENTRY says nothing, which is the case the registry
	// exists for: a successful PUBREC replaces the PUBLISH entry while the write is
	// still out, so a re-installed entry on this identifier carries no section of its
	// own. Only the registry knows the identifier is still being written.
	e.sess.mu.Lock()
	e.sess.pendingPublish[pi] = &mqttPending{jsDur: dur, sseq: sseq}
	_, afterReplace := e.sess.beginSendLocked(e.c, pi, dur, sseq)
	e.sess.mu.Unlock()
	if afterReplace {
		t.Fatal("the REGISTRY, not the entry, is what holds an identifier whose write has not returned")
	}

	// The registry, not the entry, is what bumpPI consults — so the identifier survives
	// a discard that nils every map and resets the counter.
	e.sess.mu.Lock()
	e.sess.pendingPublish = nil
	e.sess.pendingPubRel = nil
	e.sess.cpending = nil
	e.sess.last_pi = 0
	e.sess.pendingPublish = make(map[uint16]*mqttPending)
	e.sess.pendingPubRel = make(map[uint16]*mqttPending)
	e.sess.cpending = make(map[string]map[uint64]uint16)
	minted := make(map[uint16]bool)
	for i := 0; i < int(pi)+2; i++ {
		next := e.sess.bumpPI()
		if next == 0 {
			break
		}
		minted[next] = true
		e.sess.pendingPublish[next] = &mqttPending{}
	}
	e.sess.mu.Unlock()
	if minted[pi] {
		t.Fatalf("packet identifier %d was re-minted while its write was still in flight", pi)
	}

	e.sess.endSend(e.c, pi, token.token)
	e.sess.mu.Lock()
	_, stillReserved := e.sess.sendsInFlight[pi]
	e.sess.mu.Unlock()
	if stillReserved {
		t.Fatal("endSend must release the registry entry, or the identifier is held for the session's life")
	}
}

// A terminal acknowledgement arriving mid-write PARKS its identifier-freeing half. The
// protocol answer is unaffected; the untrack and the register delete wait for the write.
func TestMQTTInflightTerminalAckParksWhileASendIsInFlight(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "client-send-park")
	dur := e.sharedDur(t)
	sseq, reply := e.publishOfferedSource(t, dur)
	pi := e.track(t, dur, sseq, 1, reply)

	e.sess.mu.Lock()
	e.sess.c = e.c
	token, ok := e.sess.beginSendLocked(e.c, pi, dur, sseq)
	parked := ok && e.sess.condemnSendLocked(pi, mqttSendSettleAckComplete)
	entry := e.sess.pendingPublish[pi]
	e.sess.mu.Unlock()
	if !ok || !parked {
		t.Fatal("a removal path meeting an active send section must condemn the entry rather than delete it")
	}
	if entry == nil || entry.sendSettle.kind != mqttSendSettleAckComplete {
		t.Fatalf("the parked disposition must name the continuation it owes: %+v", entry)
	}

	// A SECOND remover does its own durable work but neither replaces the parked
	// disposition nor executes it early.
	e.sess.mu.Lock()
	e.sess.condemnSendLocked(pi, mqttSendSettlePurgeTeardown)
	kind := e.sess.pendingPublish[pi].sendSettle.kind
	resident := e.sess.pendingPublish[pi] != nil
	e.sess.mu.Unlock()
	if kind != mqttSendSettleAckComplete {
		t.Fatalf("the FIRST parked settle wins, got %v", kind)
	}
	if !resident {
		t.Fatal("the identifier must stay resident until the write settles, or bumpPI can re-mint it")
	}

	e.sess.endSend(e.c, pi, token.token)
	e.sess.mu.Lock()
	after := e.sess.pendingPublish[pi]
	e.sess.mu.Unlock()
	if after != nil {
		t.Fatalf("endSend must complete the parked continuation: entry=%+v", after)
	}
	// The identifier is held until the acknowledgement's terminal cleanup is confirmed,
	// and that cleanup is HANDED OFF to the terminal-retry dispatcher rather than run on
	// the section's goroutine (handOffAcknowledgedPublish), so the hold's release and the
	// register delete are observed where they happen: when the worker's attempt confirms.
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		e.sess.mu.Lock()
		_, stillReserved := e.sess.sendsInFlight[pi]
		e.sess.mu.Unlock()
		if !stillReserved {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("endSend must complete the parked continuation: the identifier is still reserved")
		}
	}
	e.waitRegisterCount(t, 0)
}

// The real acknowledgement path parks, not just the primitive: a refused PUBREC arriving while
// this entry's transmission is still out leaves the identifier resident and its register
// standing until the write returns.
func TestMQTTInflightRefusedPubRecParksThroughTheAckPath(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "client-puback-park")
	e.c.mqtt = &mqtt{asm: e.asm, sess: e.sess}
	dur := e.sharedDur(t)
	sseq, reply := e.publishOfferedSource(t, dur)
	pi := e.track(t, dur, sseq, 1, reply)

	e.sess.mu.Lock()
	e.sess.c = e.c
	token, ok := e.sess.beginSendLocked(e.c, pi, dur, sseq)
	e.sess.mu.Unlock()
	if !ok {
		t.Fatal("the entry must be reservable")
	}

	if err := e.c.mqttProcessPubRec(pi, mqttReasonUnspecifiedError); err != nil {
		t.Fatalf("refused PUBREC: %v", err)
	}
	e.sess.mu.Lock()
	entry := e.sess.pendingPublish[pi]
	e.sess.mu.Unlock()
	if entry == nil {
		t.Fatal("a refused PUBREC that freed the identifier mid-write lets bumpPI re-mint it under the blocked PUBLISH")
	}
	// A refused PUBREC parks as its own kind, the failed-PUBREC settlement.
	if entry.sendSettle.kind != mqttSendSettlePubRecFailed {
		t.Fatalf("the acknowledgement must park its freeing half: %+v", entry.sendSettle)
	}
	if rec, _ := e.loadRegister(t, pi); rec == nil {
		t.Fatal("the register delete belongs to the parked continuation, not to the acknowledgement")
	}

	e.sess.endSend(e.c, pi, token.token)
	e.sess.mu.Lock()
	after := e.sess.pendingPublish[pi]
	e.sess.mu.Unlock()
	if after != nil {
		t.Fatal("endSend must complete the acknowledgement's freeing half")
	}
	// The deferred register delete is the terminal continuation's, handed off by endSend
	// rather than run on its goroutine (handOffAcknowledgedPublish), and any attempt that
	// cannot confirm is retried by design — so it is observed when it lands.
	e.waitRegisterCount(t, 0)
}

// The same parking on the delivery a PUBACK still acknowledges: a SHARED QoS 1 delivery (an
// ordinary one is QoS 2, above). A PUBACK arriving while its transmission is still out parks as
// the acknowledgement's own kind and leaves the identifier resident and its register standing
// until the write returns.
func TestMQTTInflightSharedPubAckParksThroughTheAckPath(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "client-shared-puback-park")
	const group, filter = "g", "puback.park"
	_, _, dur := mqttSharedNames(group, filter, 1)
	sseq := e.publishSourceGroup(t, dur, group, filter, filter)
	pi := e.track(t, dur, sseq, 1)
	if rec, _ := e.loadRegister(t, pi); rec == nil || rec.QoS != 1 || !mqttIsSharedDurable(rec.Dur) {
		t.Fatalf("fixture: a shared QoS 1 register is required: %+v", rec)
	}

	e.sess.mu.Lock()
	e.sess.c = e.c
	token, ok := e.sess.beginSendLocked(e.c, pi, dur, sseq)
	e.sess.mu.Unlock()
	if !ok {
		t.Fatal("the entry must be reservable")
	}

	if err := e.c.mqttProcessPubAck(pi); err != nil {
		t.Fatalf("PUBACK: %v", err)
	}
	e.sess.mu.Lock()
	entry := e.sess.pendingPublish[pi]
	e.sess.mu.Unlock()
	if entry == nil {
		t.Fatal("a PUBACK that freed the identifier mid-write lets bumpPI re-mint it under the blocked PUBLISH")
	}
	if entry.sendSettle.kind != mqttSendSettleAckComplete {
		t.Fatalf("the acknowledgement must park its freeing half: %+v", entry.sendSettle)
	}
	if rec, _ := e.loadRegister(t, pi); rec == nil {
		t.Fatal("the register delete belongs to the parked continuation, not to the acknowledgement")
	}

	e.sess.endSend(e.c, pi, token.token)
	e.sess.mu.Lock()
	after := e.sess.pendingPublish[pi]
	e.sess.mu.Unlock()
	if after != nil {
		t.Fatal("endSend must complete the acknowledgement's freeing half")
	}
}

// Every identifier-bearing transmission is inside a send section — asserted
// STRUCTURALLY, over the package's own syntax tree, because the property is about the
// call sites rather than about any one execution.
//
// A behavioral test can only cover the sites it happens to drive, and this is exactly
// the class of defect that reappears at whichever site the last review did not name: a
// new delivery path that enqueues under an allocated identifier without reserving it
// re-opens the stale-send race in full.
//
// WHAT THIS PROVES, and what it does not. It binds every identifier-bearing call to
// mqttPreparePublishMsgTo and to the two PUBREL response helpers to a send section
// whose endSend is deferred BEFORE the call. It does NOT prove that some future code
// path could not frame a packet by hand, and it does not resolve an alias that crosses
// a function boundary; testFramingCloseSet covers hand-built frames, the retained
// snapshot's included.
//
// The QoS 2 window's writer opens no section: the identifier is its entry's, which stays in the
// session's table from before the write until a record without it has landed, whatever is answered
// meanwhile. Its two senders are held to that ownership instead (windowSenders).
//
// The QoS 0 enqueues (a literal 0 identifier) allocate nothing and are excluded. The skip is
// COUNTED and asserted nonzero: a selector that quietly matched nothing would otherwise
// look exactly like a clean pass.
func TestMQTTInflightEveryQoS12SendIsReserved(t *testing.T) {
	t.Parallel()
	type siteClass struct {
		what     string
		callee   string
		piArg    int    // index into call.Args of the packet identifier
		begin    string // the reservation this class must open
		wantSkip bool   // whether a literal-zero identifier is a legitimate skip here
		// written: only a function that also writes the frame is a site. The others ask whether some
		// framing fits the client and drop the frame.
		written bool
	}
	classes := []siteClass{
		// ADMISSION is the identifier-bearing landmark: mqttPreparePublishMsgTo(cc, pi, ...)
		// frames the PUBLISH, and the write that follows it (mqttEnqueuePreparedPublishMsgTo,
		// which carries the identifier inside the prepared frame) is bound to it below. The
		// QoS 0 entry point passes the literal zero and has no identifier parameter at all.
		{"a QoS 1/2 PUBLISH", "mqttPreparePublishMsgTo", 1, "beginSendLocked", true, false},
		// mqttPrepareReplay frames the PUBLISH of a self-contained exchange, for its caller to write.
		{"a self-contained PUBLISH", "mqttPrepareReplay", 0, "beginSendLocked", false, true},
		// Every PUBREL of a register-backed exchange is written by the one authorized writer. The other
		// acknowledgements
		// (PUBACK, PUBREC, PUBCOMP) answer an identifier the CLIENT owns and reserve nothing.
		{"a PUBREL", "mqttWriteAuthorizedPubRel", 0, "beginPubRelSendLocked", false, false},
	}
	found := map[string]int{}
	skipped := 0
	bound := testSectionBoundTransmitters(t)
	// The window's senders, each with the call that writes.
	windowSenders := map[string]string{
		"sendWindowPublish": "mqttEnqueuePreparedPublishMsgTo", "sendWindowPubRel": "writeAuthorizedFrame",
	}

	for _, file := range testMQTTProductionFiles(t) {
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		for _, decl := range f.Decls {
			fn, _ := decl.(*ast.FuncDecl)
			if fn == nil || fn.Body == nil {
				continue
			}
			// Collect the reservation landmarks of this function once, with positions:
			// ordering is the property, not mere presence. A defer placed AFTER the
			// enqueue leaves the window open on an early return or a recovered panic,
			// and a presence-only check passes it.
			beginPos := map[string]token.Pos{}
			var deferEndSend token.Pos
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				switch v := n.(type) {
				case *ast.CallExpr:
					if name := testCalleeName(v); name != _EMPTY_ {
						if _, seen := beginPos[name]; !seen {
							beginPos[name] = v.Pos()
						}
					}
				case *ast.DeferStmt:
					// The PUBLISH section arms `defer func() { endPublishSend(..., intent, wrote) }()`,
					// because what it records is only known after intent and the enqueue
					// return; the PUBREL section arms `defer endSend(...)` directly. Both are
					// the landmark.
					if testDefersSendEnd(v) && deferEndSend == token.NoPos {
						deferEndSend = v.Pos()
					}
				}
				return true
			})
			if write, ok := windowSenders[fn.Name.Name]; ok {
				if owns, sends := beginPos["owns"], beginPos[write]; owns == token.NoPos || sends == token.NoPos || owns > sends {
					t.Errorf("%s: %s must read that the window still owns the entry before it writes", fset.Position(fn.Pos()), fn.Name.Name)
				}
				delete(windowSenders, fn.Name.Name)
				continue
			}

			// Sites are collected ACROSS every class before any pairing decision. Per
			// class is not enough: one PUBLISH and one PUBREL in a single function
			// would each be alone in its own class and would then share the function's
			// one begin/defer landmark, which is exactly the second-unreserved-enqueue
			// evasion this pairing exists to close.
			type enqueueSite struct {
				call *ast.CallExpr
				cl   siteClass
			}
			var sites []enqueueSite
			_, writes := beginPos["mqttEnqueuePreparedPublishMsgTo"]
			if fn.Name.Name == "mqttPrepareReplay" {
				if writes {
					t.Errorf("%s: mqttPrepareReplay writes the frame it builds", fset.Position(fn.Pos()))
				}
				continue // its callers that write are the sites
			}
			for _, cl := range classes {
				if cl.written && !writes {
					continue
				}
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					call, _ := n.(*ast.CallExpr)
					if call == nil || testCalleeName(call) != cl.callee || len(call.Args) <= cl.piArg {
						return true
					}
					if testIsLiteralZero(call.Args[cl.piArg]) {
						if !cl.wantSkip {
							t.Errorf("%s: %s enqueued under a literal zero identifier, which this guard "+
								"does not expect for this class", fset.Position(call.Pos()), cl.what)
						}
						skipped++
						return true
					}
					sites = append(sites, enqueueSite{call, cl})
					return true
				})
			}
			if len(sites) == 0 {
				continue
			}
			// One-to-one, and the landmarks are single: a function holding two
			// identifier-bearing enqueues of ANY class cannot have each bound to its own
			// preceding pair by a guard that records one begin per name and one defer.
			// Fail closed and say what to do rather than silently pairing them.
			if len(sites) > 1 {
				var names []string
				for _, st := range sites {
					names = append(names, fset.Position(st.call.Pos()).String())
				}
				t.Errorf("%s: %d identifier-bearing enqueues share one enclosing function (%s), so this "+
					"guard cannot bind each to its own send section: give the second its own section, "+
					"or extend this guard to pair them",
					fset.Position(sites[0].call.Pos()), len(sites), strings.Join(names, ", "))
				continue
			}
			site, cl := sites[0].call, sites[0].cl
			found[cl.what]++
			// The WRITE consumes the admitted frame and must follow the admission it came
			// from: a transmission positioned before its own admission — or before the
			// section's landmarks, which admission is bound to below — would frame an
			// identifier the reservation does not yet cover.
			if cl.begin == "beginSendLocked" {
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					if call, _ := n.(*ast.CallExpr); call != nil && testCalleeName(call) == "mqttEnqueuePreparedPublishMsgTo" && call.Pos() < site.Pos() {
						t.Errorf("%s: the PUBLISH is transmitted before its admission at %s", fset.Position(call.Pos()), fset.Position(site.Pos()))
					}
					return true
				})
			}
			// A SECTION-BOUND TRANSMITTER takes its opened PUBLISH section as a parameter, and its
			// landmarks are its callers' (testSectionBoundTransmitters checks every one of them):
			// a flush opens every section and arms their end before any is written.
			if cl.begin == "beginSendLocked" && bound[fn.Name.Name] {
				continue
			}
			bp, hasBegin := beginPos[cl.begin]
			if !hasBegin || bp > site.Pos() {
				t.Errorf("%s: %s is enqueued outside a send section (%s before it): the identifier can be "+
					"freed and re-minted while the write is blocked",
					fset.Position(site.Pos()), cl.what, cl.begin)
			}
			if deferEndSend == token.NoPos || deferEndSend > site.Pos() {
				t.Errorf("%s: %s reserves the identifier without arming endSend with defer BEFORE the "+
					"enqueue: an early return or a recovered panic would hold it for the connection's life",
					fset.Position(site.Pos()), cl.what)
			}
		}
	}

	for _, what := range []string{"a QoS 1/2 PUBLISH", "a self-contained PUBLISH", "a PUBREL"} {
		if found[what] == 0 {
			t.Errorf("no identifier-bearing %s enqueue was found, so this guard checks nothing for that class", what)
		}
	}
	for name := range windowSenders {
		t.Errorf("the window's sender %s was not found", name)
	}
	if skipped == 0 {
		t.Error("no QoS 0 enqueue was skipped, so the literal-zero exclusion matched nothing and " +
			"the selector is probably wrong")
	}
	testFramingCloseSet(t)
}

// testFramingCloseSet is the other half of the guarantee above, and it exists because the
// pairing guard can only see the two enqueue helpers.
//
// A hand-built frame escapes it entirely, which is what issue #93 was: the retained path
// framed its own PUBLISH with mqttMakePublishHeader and was flushed by a later
// queueOutbound with no section at all, and this guard's own comment used to record that
// as an accepted exclusion.
//
// So the claim is a CLOSE SET rather than another sample. Every production reference to
// the three framing entry points is matched, and the set of enclosing functions is
// compared for EQUALITY against the list below. A new caller fails; a caller that
// disappears fails too, which is what stops the list rotting into a description of code
// that has moved on.
//
// REFERENCE-based, not call-based. `f := mqttMakePublishHeader; f(...)`, a stored method
// value, or passing the constructor to a higher-order function all frame a PUBLISH while
// never appearing as a CallExpr.Fun, so anything that is not exactly the callee of a
// direct call is rejected outright.
//
// WritePublishHeader is a METHOD, and go/ast alone cannot prove a selector's receiver is a
// *mqttWriter. The name is therefore RESERVED package-wide: every selector with that name
// is matched whatever its receiver. That is broader than strictly necessary and it is the
// deliberate choice — every structural guard in this package is pure go/ast, and a
// go/types dependency for one identifier is disproportionate.
func testFramingCloseSet(t *testing.T) {
	t.Helper()
	const writeHeader = "WritePublishHeader"
	framers := map[string]struct{}{
		"mqttMakePublishHeader": {}, "mqttAliasedPublishFrame": {},
	}
	// Each entry names what reserves the identifier it frames. The comment is
	// documentation; the enforceable part is the membership.
	want := map[string]string{
		// Reserved by beginRetainedSendLocked, in this same function, before the append.
		"mqttAccountSessionManager.serializeRetainedMsgsForSub": "beginRetainedSendLocked",
		// DELEGATED: ADMISSION and TRANSMISSION are the two halves an outbound PUBLISH is
		// split into so a QoS 1/2 sender can record durable intent between them; their
		// identifier-bearing callers open beginSendLocked, which the pairing guard binds.
		"client.mqttPreparePublishMsgTo":         "the caller's beginSendLocked",
		"client.mqttEnqueuePreparedPublishMsgTo": "the caller's beginSendLocked",
		// A RETAINED copy's frame (issue #107 7c): built for the verdict before the section opens and for
		// the write inside it — the caller, transmitRetained, opens beginSendLocked and its written
		// frame goes out through mqttEnqueuePreparedPublishMsgTo, which the pairing guard binds.
		"client.mqttPrepareRetainedPublish": "the caller's beginSendLocked (transmitRetained)",
		// The framing helpers' own bodies. mqttWriter.WritePublishHeader is deliberately
		// NOT here: it is the innermost writer and frames the header inline, so it
		// references none of the three names and never appears as a caller.
		"client.mqttAliasedPublishFrame": "n/a, framing helper",
		"mqttMakePublishHeader":          "n/a, framing constructor",
	}
	got := map[string]struct{}{}

	for _, file := range testMQTTProductionFiles(t) {
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		// Parents, because "is this reference exactly a call's callee" is a question about
		// the node ABOVE it and ast.Inspect only walks downward.
		parent := map[ast.Node]ast.Node{}
		// Over the WHOLE FILE, not only function bodies. A package-level alias —
		// `var framePublish = mqttMakePublishHeader` — is a GenDecl initializer, so a walk
		// restricted to FuncDecl bodies never sees it, and every call through it is then
		// invisible too. That was the second holistic round's finding: the guard's comment
		// claimed "every production reference" while the walk did not.
		ast.Inspect(f, func(n ast.Node) bool {
			if n == nil {
				return false
			}
			ast.Inspect(n, func(ch ast.Node) bool {
				if ch != nil && ch != n {
					if _, seen := parent[ch]; !seen {
						parent[ch] = n
					}
					return false
				}
				return true
			})
			return true
		})
		for _, decl := range f.Decls {
			// The enclosing name a reference is attributed to. A FuncDecl gives its own
			// qualified name; anything else is package scope, which is never an approved
			// member, so a framing reference there fails the membership check as well as
			// the direct-callee check.
			qualified := "package scope"
			var scope ast.Node = decl
			if fn, ok := decl.(*ast.FuncDecl); ok {
				if fn.Body == nil {
					continue
				}
				qualified = testQualifiedFuncName(fn)
				scope = fn.Body
			}
			ast.Inspect(scope, func(n ast.Node) bool {
				// A framing entry point reaches the AST in two shapes and BOTH have to be
				// matched at the outermost node, or the "is this the callee" test asks
				// about the wrong parent. `mqttMakePublishHeader(...)` is a bare Ident
				// whose parent is the CallExpr; `cc.mqttAliasedPublishFrame(...)` is
				// a SelectorExpr whose Sel is that Ident and whose PARENT is the CallExpr.
				// Matching the inner Ident of the second shape reported every ordinary
				// method call as an alias — which this guard did on its first run.
				var ref ast.Node
				switch v := n.(type) {
				case *ast.SelectorExpr:
					if _, ok := framers[v.Sel.Name]; ok || v.Sel.Name == writeHeader {
						ref = v
					}
				case *ast.Ident:
					if _, ok := framers[v.Name]; !ok {
						return true
					}
					if sel, isSel := parent[v].(*ast.SelectorExpr); isSel && sel.Sel == v {
						return true // counted at the SelectorExpr above
					}
					ref = v
				}
				if ref == nil {
					return true
				}
				got[qualified] = struct{}{}
				call, _ := parent[ref].(*ast.CallExpr)
				if call == nil || call.Fun != ref {
					t.Errorf("%s: %s takes a %s framing entry point as a VALUE rather than calling it "+
						"directly; an identifier-bearing PUBLISH framed through an alias escapes every "+
						"reservation guard in this package",
						fset.Position(ref.Pos()), qualified, "PUBLISH")
				}
				return true
			})
		}
	}

	for name := range got {
		if _, ok := want[name]; !ok {
			t.Errorf("%s frames an identifier-bearing PUBLISH and is not in the frozen close set: "+
				"say which reservation covers its identifier and add it here, or route it through "+
				"mqttPreparePublishMsgTo", name)
		}
	}
	for name, reservation := range want {
		if _, ok := got[name]; !ok {
			t.Errorf("%s no longer frames an identifier-bearing PUBLISH (its reservation was %q), so this "+
				"close set describes code that has moved: remove the entry", name, reservation)
		}
	}
}

// A hold's LIVENESS is the only thing that reserves an identifier, and presence in the
// registry is not it: a hold whose write returned and whose acknowledgement debt is owed
// to a connection that is no longer ours reserves nothing. A reader that tested presence
// would strand a re-minted identifier, its register and a Receive Maximum slot for the
// session's life (issue #91).
//
// So the registry is behind an ownership boundary: the predicate and the four helpers
// that MUTATE a hold may touch the field, and every other reader asks
// sendReservedLocked. This guard is about the BOUNDARY — that a new reservation reader
// cannot appear outside the API. Misuse INSIDE a mutation helper is the behavioural
// tests' job, which is why the tombstone case is killed by
// TestMQTTInflightAnInertHoldIsTakenOverNotRefused rather than here.
//
// Every reference is matched, not merely a direct index or range: `holds :=
// sess.sendsInFlight` followed by `holds[pi]` is the same defect one alias away.
func TestMQTTInflightSendHoldsAreReadThroughOneAPI(t *testing.T) {
	t.Parallel()
	// Qualified by RECEIVER, not by bare name: Go lets any other type define a method
	// called endSend or beginSendLocked, and a name-only allow-list would admit a
	// presence reader hidden in one of those.
	owners := map[string]struct{}{
		// The predicate. ONE entry, and the three that used to sit beside it —
		// pubCompHeldLocked, sendHoldLiveLocked, retainedHeldLocked — are gone because
		// they take a *mqttSendHold and never touch the map. They were listed for
		// participating in the predicate rather than for reaching the registry, which is
		// how an exemption list drifts from the access set into a description of a
		// subsystem. Part 3 of the property below is what found them.
		"mqttSession.sendReservedLocked": {},
		// The helpers that mutate a hold.
		"mqttSession.beginSendLocked": {}, "mqttSession.beginPubRelSendLocked": {},
		"mqttSession.endSendCore": {}, "mqttSession.consumePubRelAckLocked": {},
		// A retained snapshot's reservation: one opener, the abandonment and the shared
		// drop (issue #93). abandonRetainedSends is deliberately ABSENT: it only takes the
		// lock and delegates, so the map access stays in these three.
		"mqttSession.beginRetainedSendLocked":            {},
		"mqttSession.releaseRetainedSendAbandonedLocked": {},
		"mqttSession.dropRetainedSendLocked":             {},
		// The retained hold's HANDOVER to the send section that replaces it (issue #107 7c): it ends
		// the snapshot's hold in the section's own critical section, never answering whether the
		// identifier is reserved.
		"mqttSession.handRetainedHoldToSectionLocked": {},
		// The bounded-memory sweep.
		"mqttSession.sweepDeadSendHoldsLocked": {},
		// The PUBREL action claim's two verbs — and note what is NOT here.
		//
		// This list once exempted mergeSendActionLocked, clearSendActionLocked and
		// publishSendIdentLocked, described as the verbs that install and clear the action
		// subterm and the reader of its PUBLISH token. NONE OF THE THREE EXISTED: they were
		// written from the plan rather than from the tree, and each was a standing exemption
		// waiting for whoever next used the name. Part 3 of the property below found the
		// third after the first two were deleted by hand — a hand-audited exemption list
		// containing three phantoms is the argument for having the check.
		//
		// So these two are here because the tree has them, and they are named after what
		// they actually do rather than after what a plan said they would:
		"mqttSession.installTentativeActionLocked": {},
		"mqttSession.retireActionLocked_":          {},
		// The open PUBLISH section's OUTPUT, which only the hold names (pubOut beside pubIdent):
		// the client's acknowledgement marks it answered so the section does not then write
		// (issue #117). It asks no reservation question; it addresses one transmission's output.
		"mqttSession.answerOpenPublishLocked": {},
		// The EXACT live PUBREL action token, for the same reason: delegating a PUBCOMP'd
		// slot's cleanup to a local drain needs the action holding the token finalize saw,
		// which a reservation (an exclusion, an older action) does not establish. It answers
		// which ACTION holds a token, never whether the identifier is reserved.
		// The PUBREL write entry's exact-holder membership: pointer identity, which a token
		// comparison cannot give (issue #107 row 2, holistic review round 1).
		"mqttSession.registeredActionLocked":   {},
		"mqttSession.localActionHoldingLocked": {},
		// Which action's turn a PUBCOMP takes: the live one on its own exchange. It orders two writers
		// and answers nothing about the identifier's reservation.
		"mqttSession.localActionOnExchangeLocked": {},
		// The owner of a live PUBCOMP debt for a PUBREL POSSIBLY EMITTED (issue #118): the lineage
		// release's question, which discounts an open attempt that has not entered its write. It
		// is not "is this identifier reserved" — the open unit still reserves it.
		"mqttSession.pubCompEmittableOwnerLocked": {},
		// The open PUBREL attempt's write-entry fact, set behind the exact token (issue #118).
		"mqttSession.markPubRelEnteredLocked": {},
		// The acknowledged exchange's IDENTIFIER hold (issue #100, holistic review round 1, finding
		// 5): one opener, installed in the untrack's own critical section, and one nonce-guarded
		// release, called when the terminal cleanup is confirmed. Both MUTATE a hold; neither
		// answers "is this identifier reserved", which stays sendReservedLocked's.
		// The TRANSMISSION question (unit C3): is a PUBLISH write still out? Not a reservation
		// reader — a terminal identifier hold reserves without transmitting.
		"mqttSession.sendTransmissionOpenLocked": {},
		// The SECTION question: is the token an entry carries still its open section's?
		"mqttSession.sendSectionOpenLocked":            {},
		"mqttSession.holdTerminalCleanupLocked":        {},
		"mqttSession.releaseTerminalCleanupHoldLocked": {}, // the terminal hold's owner (the unlocked wrapper only locks)
		// The IDENTIFIER EXCLUSION a removal site hands off (issue #100, C-IV's consolidation):
		// an install, a lift bound to the instance it observed, an adoption for a recovered
		// exchange's own exclusion, the restore's discharge of an abandoned admission's own named
		// restriction beside an observation of it (issue #257), and the instance read that pairs an
		// out-of-lock absence observation with the reservation it may clear. All five MUTATE or address a hold
		// by identifier; none of them answers "is this identifier reserved", which stays
		// sendReservedLocked's — the sixth liveness term reads a HOLD it was handed, exactly
		// as actionHeldLocked does, and is deliberately absent from this list.
		"mqttSession.excludeIdentifierObservedLocked":                  {},
		"mqttSession.liftIdentifierExclusionLocked":                    {},
		"mqttSession.adoptIdentifierExclusionLocked":                   {},
		"mqttSession.dischargeAbandonedAdmissionOverObservationLocked": {},
		"mqttSession.slotExclusionInstLocked":                          {},
		// The RECLAMATION pass, which ENUMERATES exclusions rather than asking about any
		// one identifier. "Is this identifier reserved" is still sendReservedLocked's and
		// is a different question from "which restrictions are left to re-test" — the pass
		// has no identifier in hand when it asks, which is precisely why it cannot go
		// through that API.
		//
		// TWO entries, and the second is the reason the first is only one: the re-enrolment
		// on restoration and the re-arm at the end of a pass are the SAME question, so they
		// share anyExclusionHeldLocked instead of walking the map twice.
		"mqttSession.anyExclusionHeldLocked":          {},
		"mqttSession.snapshotExclusionReclaimLocked_": {},
		// issue #90 WP3 rule 6: the reclaim pass's fence-cursor write-back mutates the exclusion
		// object's SCHEDULING state; it answers no reservation question.
		"mqttSession.advanceExclusionFenceCursorLocked": {},
		// actionHeldLocked is deliberately ABSENT. It is the fourth liveness term and it
		// reads a HOLD it was handed, never the registry — the same reason
		// pubCompHeldLocked and retainedHeldLocked are absent. A term that took the map
		// itself would be answering "is this identifier reserved" in a second place, which
		// is exactly what sendReservedLocked exists to prevent.
	}
	// The property is BIDIRECTIONAL, in three parts, and only the first was ever checked:
	//
	//  1. every production access belongs to an allow-listed function;
	//  2. every allow-listed name matches a production declaration;
	//  3. every allow-listed function actually contains an access.
	//
	// Parts 2 and 3 are what make the list the EXACT current access set rather than a
	// wish-list. Part 2 caught three phantoms. Part 3 catches the slower failure: a
	// function that once reached the map, stopped, and left its exemption behind for a
	// later edit to walk into unreviewed.
	declared := map[string]bool{}
	accesses := map[string]int{}
	seen := 0
	for _, file := range testMQTTProductionFiles(t) {
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		for _, decl := range f.Decls {
			fn, _ := decl.(*ast.FuncDecl)
			if fn == nil || fn.Body == nil {
				continue
			}
			qualified := testQualifiedFuncName(fn)
			declared[qualified] = true
			_, owner := owners[qualified]
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				sel, _ := n.(*ast.SelectorExpr)
				if sel == nil || sel.Sel.Name != "sendsInFlight" {
					return true
				}
				seen++
				accesses[qualified]++
				if !owner {
					t.Errorf("%s: %s reaches into sendsInFlight directly; presence in that registry is not a "+
						"reservation, so a reservation reader must ask sendReservedLocked",
						fset.Position(sel.Pos()), qualified)
				}
				return true
			})
		}
	}
	if seen == 0 {
		t.Error("no sendsInFlight reference was found at all, so this guard checks nothing")
	}
	for name := range owners {
		switch {
		case !declared[name]:
			t.Errorf("the owner list exempts %q, which no production declaration matches: delete "+
				"the entry, or the next function to take that name inherits an unreviewed "+
				"exemption to touch sendsInFlight", name)
		case accesses[name] == 0:
			t.Errorf("the owner list exempts %q, which no longer touches sendsInFlight: delete the "+
				"entry, because an exemption nothing uses is one a later edit inherits without "+
				"review", name)
		}
	}
}

// testMQTTProductionFiles lists every non-test Go file in this package, so a guard
// cannot be evaded by putting the new site in a file the guard's list forgot.
func testMQTTProductionFiles(t *testing.T) []string {
	t.Helper()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read package dir: %v", err)
	}
	var out []string
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		out = append(out, name)
	}
	if len(out) == 0 {
		t.Fatal("no production files found, so every AST guard in this file checks nothing")
	}
	return out
}

// testQualifiedFuncName names a declaration as <receiver type>.<method>, or just the
// name for a plain function, so an allow-list cannot be satisfied by a same-named
// method on a different receiver.
func testQualifiedFuncName(fn *ast.FuncDecl) string {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return fn.Name.Name
	}
	t := fn.Recv.List[0].Type
	if star, ok := t.(*ast.StarExpr); ok {
		t = star.X
	}
	if id, ok := t.(*ast.Ident); ok {
		return id.Name + "." + fn.Name.Name
	}
	return fn.Name.Name
}

// testDefersSendEnd reports whether a defer statement ends a send section: a direct
// `defer endSend(...)`, or a deferred function literal whose body calls endPublishSend,
// endPubRelSend (issue #118: the PUBREL end reads its emission flag at exit) or endSend.
func testDefersSendEnd(d *ast.DeferStmt) bool {
	switch testCalleeName(d.Call) {
	case "endSend", "endPublishSend", "endPubRelSend":
		return true
	}
	lit, _ := d.Call.Fun.(*ast.FuncLit)
	if lit == nil {
		return false
	}
	found := false
	ast.Inspect(lit.Body, func(n ast.Node) bool {
		if call, _ := n.(*ast.CallExpr); call != nil {
			switch testCalleeName(call) {
			case "endSend", "endPublishSend", "endPubRelSend":
				found = true
			}
		}
		return !found
	})
	return found
}

// testSectionBoundTransmitters names the functions that frame a PUBLISH under a send section
// handed to them (a parameter of type *mqttPublishSection), and checks the four facts that make
// that section the one the pairing guard demands of an in-function enqueue:
//
//   - the section is constructed only in openPublishSection, which calls beginSendLocked;
//   - its end method calls endPublishSend;
//   - every call of such a transmitter is in a function that obtained the section from
//     openPublishSection, and armed a defer calling the section's end, BEFORE the call;
//   - such a transmitter exists and is called, so the extension checks something.
func testSectionBoundTransmitters(t *testing.T) map[string]bool {
	t.Helper()
	type fnDecl struct {
		fset *token.FileSet
		fn   *ast.FuncDecl
	}
	var all []fnDecl
	for _, file := range testMQTTProductionFiles(t) {
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		for _, decl := range f.Decls {
			if fn, _ := decl.(*ast.FuncDecl); fn != nil && fn.Body != nil {
				all = append(all, fnDecl{fset, fn})
			}
		}
	}
	isSection := func(e ast.Expr) bool {
		st, _ := e.(*ast.StarExpr)
		if st == nil {
			return false
		}
		id, _ := st.X.(*ast.Ident)
		return id != nil && id.Name == "mqttPublishSection"
	}
	calls := func(body ast.Node, name string) (first token.Pos) {
		ast.Inspect(body, func(n ast.Node) bool {
			if c, _ := n.(*ast.CallExpr); c != nil && testCalleeName(c) == name && first == token.NoPos {
				first = c.Pos()
			}
			return true
		})
		return first
	}
	transmitters := map[string]bool{}
	constructors := map[string]bool{}
	for _, d := range all {
		if d.fn.Recv != nil && len(d.fn.Recv.List) == 1 && isSection(d.fn.Recv.List[0].Type) && d.fn.Name.Name == "end" {
			if calls(d.fn.Body, "endPublishSend") == token.NoPos {
				t.Errorf("(*mqttPublishSection).end does not call endPublishSend")
			}
		}
		for _, f := range d.fn.Type.Params.List {
			if isSection(f.Type) && calls(d.fn.Body, "mqttPreparePublishMsgTo") != token.NoPos {
				transmitters[d.fn.Name.Name] = true
			}
		}
		ast.Inspect(d.fn.Body, func(n ast.Node) bool {
			if cl, _ := n.(*ast.CompositeLit); cl != nil {
				if id, _ := cl.Type.(*ast.Ident); id != nil && id.Name == "mqttPublishSection" {
					constructors[d.fn.Name.Name] = true
				}
			}
			return true
		})
	}
	if len(constructors) != 1 || !constructors["openPublishSection"] {
		t.Errorf("a PUBLISH send section is constructed in %v, want only openPublishSection", constructors)
	}
	for _, d := range all {
		if d.fn.Name.Name == "openPublishSection" && calls(d.fn.Body, "beginSendLocked") == token.NoPos {
			t.Errorf("openPublishSection does not call beginSendLocked")
		}
	}
	bound := map[string]bool{}
	for name := range transmitters {
		callers := 0
		ok := true
		for _, d := range all {
			ast.Inspect(d.fn.Body, func(n ast.Node) bool {
				c, _ := n.(*ast.CallExpr)
				if c == nil || testCalleeName(c) != name {
					return true
				}
				callers++
				open := calls(d.fn.Body, "openPublishSection")
				var deferEnd token.Pos
				ast.Inspect(d.fn.Body, func(m ast.Node) bool {
					ds, _ := m.(*ast.DeferStmt)
					if ds == nil || deferEnd != token.NoPos {
						return true
					}
					if calls(ds.Call, "end") != token.NoPos {
						deferEnd = ds.Pos()
					}
					return true
				})
				if open == token.NoPos || open > c.Pos() {
					t.Errorf("%s: %s is called on a section this function did not open first", d.fset.Position(c.Pos()), name)
					ok = false
				}
				if deferEnd == token.NoPos || deferEnd > c.Pos() {
					t.Errorf("%s: %s is called before this function armed a deferred end of its sections",
						d.fset.Position(c.Pos()), name)
					ok = false
				}
				return true
			})
		}
		if callers == 0 {
			t.Errorf("section-bound transmitter %s has no caller", name)
			ok = false
		}
		bound[name] = ok
	}
	if len(bound) == 0 {
		t.Errorf("no section-bound transmitter was found, so the extension checks nothing")
	}
	return bound
}

// testCalleeName reports the called function's own name, for both plain and method
// calls, and empty for anything else.
func testCalleeName(call *ast.CallExpr) string {
	switch fn := call.Fun.(type) {
	case *ast.Ident:
		return fn.Name
	case *ast.SelectorExpr:
		return fn.Sel.Name
	}
	return _EMPTY_
}

// testIsLiteralZero reports whether e is the integer literal 0 — a QoS 0 enqueue, which
// allocates no identifier. An expression that merely evaluates to zero is deliberately
// NOT excluded: this guard reads syntax, and reading it as a skip would let a computed
// identifier slip past.
func testIsLiteralZero(e ast.Expr) bool {
	lit, _ := e.(*ast.BasicLit)
	return lit != nil && lit.Kind == token.INT && lit.Value == "0"
}

// A NAK is withheld from every entry a redelivery could not help, and each state is
// asserted on its own so deleting any one clause fails.
func TestMQTTInflightRedeliveryWithheldFromUnsendableEntries(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		what  string
		entry *mqttPending
		want  bool
	}{
		{"a confirmed, idle entry", &mqttPending{kind: mqttPendingOrdinary, regSeq: 4}, true},
		{"an allocation whose register is not confirmed (R1)", &mqttPending{regPending: true}, false},
		{"a quarantined identifier", &mqttPending{kind: mqttPendingOrdinary, regSeq: 4, regForeign: true}, false},
		{"an entry whose transmission has not returned", &mqttPending{kind: mqttPendingOrdinary, regSeq: 4, sendNonce: "tok"}, false},
		{"a reservation that acts for nothing", &mqttPending{regSeq: 4}, false},
	} {
		if got := mqttPendingRedeliverable(tc.entry); got != tc.want {
			t.Errorf("%s: redeliverable=%v, want %v", tc.what, got, tc.want)
		}
	}
}

// A subscribe denial must not take a quarantined identifier: its register is another
// writer's, so freeing the entry would leave the durable custody unrepresented and let
// the source's next offer mint a second identifier.
func TestMQTTInflightDenialLeavesAQuarantineAlone(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "client-denial-quarantine")
	dur := e.sess.idHash + "_plain"
	sseq := e.publishSource(t, dur)
	e.sess.mu.Lock()
	if e.sess.pendingPublish == nil {
		e.sess.pendingPublish = make(map[uint16]*mqttPending)
	}
	e.sess.pendingPublish[5] = &mqttPending{jsDur: dur, sseq: sseq, regSeq: 3, regForeign: true}
	e.sess.cpending = map[string]map[uint64]uint16{dur: {sseq: 5}}
	e.sess.mu.Unlock()

	e.sess.releaseTransmittedIdentifier(e.c, dur, testInflightAckSubject(dur, sseq, 1))

	e.sess.mu.Lock()
	held := e.sess.pendingPublish[5]
	mapped := e.sess.cpending[dur][sseq]
	e.sess.mu.Unlock()
	if held == nil || !held.regForeign || mapped != 5 {
		t.Fatalf("a terminal denial must leave a quarantine standing: entry=%+v cpending=%d", held, mapped)
	}
}

// A session discard does not release an identifier whose write is still blocked. clear()
// nils every tracking map AND resets the counter to zero, so a reused session object
// would otherwise mint the same identifier for a new incarnation while the displaced
// connection's write is still in the socket.
func TestMQTTInflightSendSectionSurvivesTheDiscard(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "client-send-discard")
	dur := e.sharedDur(t)
	sseq := e.publishSource(t, dur)
	pi := e.track(t, dur, sseq, 1)
	e.sess.mu.Lock()
	e.sess.c = e.c
	token, ok := e.sess.beginSendLocked(e.c, pi, dur, sseq)
	e.sess.mu.Unlock()
	if !ok {
		t.Fatal("the entry must be reservable")
	}

	// A client is BOUND here, so the discard runs the production two-phase
	// retirement (detach before the re-mint) rather than a bare clear().
	if err := mqttTestRetireBound(t, e.asm, e.sess, false); err != nil {
		t.Fatalf("clear: %v", err)
	}

	e.sess.mu.Lock()
	e.sess.maxp = 100
	e.sess.pendingPublish = make(map[uint16]*mqttPending)
	minted := make(map[uint16]bool)
	for i := 0; i < int(pi)+2; i++ {
		next := e.sess.bumpPI()
		if next == 0 {
			break
		}
		minted[next] = true
		e.sess.pendingPublish[next] = &mqttPending{}
	}
	e.sess.mu.Unlock()
	if minted[pi] {
		t.Fatalf("the new incarnation minted packet identifier %d while the displaced connection's write was still out", pi)
	}

	e.sess.endSend(e.c, pi, token.token)
	e.sess.mu.Lock()
	_, stillReserved := e.sess.sendsInFlight[pi]
	e.sess.mu.Unlock()
	if stillReserved {
		t.Fatal("on nilled maps the registry removal IS the whole continuation, and it must still happen")
	}
}

// The verdict property is guarded STRUCTURALLY, over the source of every production file
// in this package: a register delete whose caller can name the exchange nonce AND can
// reach the verdict set must route through reapRegisterWithVerdict, so a NEW delete site
// fails the suite instead of silently rejoining the class that strands verdicts.
//
// The second clause is not decoration. The verdict set lives on a session, so a caller
// with none resident can consult nothing however well it knows the nonce — which is
// issue #92, part of issue #300, and why one allow-list entry below reads as it
// does.
//
// Three separate reviews each found one more stranding delete site — an orphan sweep,
// the store's stale-record reap, recovery's second retirement drop — which is what makes
// a list the wrong shape for this and an enforced boundary the right one. The allow-list
// below is that boundary made explicit: every entry is a site that CANNOT name a nonce
// (or IS the property's own implementation), and adding to it is a deliberate act a
// reviewer can see.
func TestMQTTInflightEveryNonceRecoverableDeleteRoutesThroughTheProperty(t *testing.T) {
	t.Parallel()
	// site -> why it is outside the property. Nonce-UNRECOVERABLE deletes only.
	//
	// THREE shapes are outside it. A site that CANNOT name a nonce. A site that
	// implements the same discipline with a STRONGER ladder of its own — confirmed
	// delete, else a tombstone on the register, else the nonce verdict — which is not a
	// bypass but the full version of what the helper does in one step. And a site that
	// can name the nonce but cannot REACH the verdict set, which lives on a session:
	// the orphan sweep with none resident, which is issue #92.
	allowed := map[string]string{
		"reapRegisterWithVerdict": "the property's own implementation",
		"createOrRestoreSessionWithin": "deletes the obsolete SESSION RECORD of a generation the authority no longer serves " +
			"(the revived-record shape, issue #133), never a register: it names no exchange nonce, and the " +
			"generation's registers are its retirement's",
		"deleteInflightRegister":           "the fire-and-forget transport primitive the property calls",
		"deleteInflightRegisterConfirmed":  "the confirmed transport primitive the property calls",
		"deleteInflightRegistersPipelined": "the pipelined transport primitive over sequences already collected",
		"voidRegistersOnStream":            "the teardown's own three-rung ladder: confirmed delete then tombstone then verdict, forgetting on each proven rung",
		"confirmInflightRegister":          "the cancelled-allocation settle, which runs that same three-rung ladder for one register",
		"reapIncarnationRegisters":         "the generation reap: the whole incarnation goes, verdicts with it",
		"deleteDiscardRecord": "a DISCARDED generation's census delete (issue #107 7d): the same generation-wide " +
			"retirement as the reap, after the closure — no session of that generation serves, so no verdict " +
			"set exists to strand; it takes only a register whose lineage is the discarded obligation's nonce, " +
			"by its exact sequence",
		"reconcileOrphanInflight": "the account-wide sweep's candidate router, which holds no session to consult",
		"deleteRetiredPositionsUpTo": "removes a duty entry the issue #114 floor RETIRED, never a register. A duty subject " +
			"carries the ob class token, which no register parser can place and no void verdict can " +
			"name; the entry is LOADED and decoded before the delete, by the exact sequence read",
		"deleteReclaimedActions": "removes the ACTION records of an exchange the floor RECLAIMED (issue #192), never a " +
			"register. An action subject carries the ob class token, which no register parser can place and no " +
			"void verdict can name; each is read first and deleted by the exact sequence read",
		"deleteReclaimedExchange": "removes an exchange record the issue #114 floor RECLAIMED, never a register. An " +
			"exchange subject carries the ob class token, which no register parser can place and no " +
			"void verdict can name; it is read first and deleted by the exact sequence read, and only " +
			"once the register subject no longer names its lineage (the reclamation predicate)",
		"deleteInflightMarker": "the UNSENT MARKER's exact-sequence delete (issue #76). A marker carries no cancellation " +
			"verdict — a verdict names the REGISTER's nonce, and the register's own delete routes through the " +
			"property — so there is nothing here to strand; the sequence comes only from an observation the " +
			"marker boundary admitted",
		"deleteChunkInterval": "removes issue #107 retained MATERIAL, never a register. A chunk subject carries the " +
			"ob class token, which satisfies neither mqttValidIDHashToken nor mqttValidSessGen, so no " +
			"register parser can place it and no void verdict can name it. The record is LOADED and " +
			"its materialization checked before the delete, so what is taken is identified rather than " +
			"addressed",
		"finishMaterialRemoval": "removes the issue #107 retained MANIFEST, by the EXACT sequence its caller was " +
			"authorized for, and only once every chunk is CONFIRMED removed. Same class as the chunks: not a " +
			"register, so there is no verdict to strand",
		"disposeRetainedRel": "removes a RETAINED exchange's CANONICAL PUBREL record (`rel`, issue #107 7c), never a " +
			"register. A rel subject carries the ob class token, which satisfies neither mqttValidIDHashToken " +
			"nor mqttValidSessGen, so no register parser can place it and no void verdict can name it. " +
			"It is LOADED and its identity (the register's rel_id, the identifier) checked before the delete, " +
			"by the exact sequence read, once its exchange is terminal at PUBCOMP. Same class as the chunks " +
			"and the manifest",
		"retireRecoveryRoot": "removes an issue #107 RECOVERY ROOT, never a register, by the EXACT sequence it was " +
			"read at and only after its completion certificate is CONFIRMED to stand. A root subject carries " +
			"the ob class token, which satisfies neither mqttValidIDHashToken nor mqttValidSessGen, so no " +
			"register parser can place it and no void verdict can name it — there is nothing here to " +
			"strand. Same class as the retained material's chunk and manifest deletes",
		"releaseTeardown": "removes the SESSION RECORD at its marker sequence (the `sess.` subject space), " +
			"never a register. It shares the stream with the registers since the in-flight space moved onto " +
			"$MQTT_sess, so the stream name no longer tells the two apart; the subject it deletes is the " +
			"client's record subject, which no register parser can place and no void verdict can name",
	}
	fset := token.NewFileSet()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read package dir: %v", err)
	}
	checked := 0
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, perr := parser.ParseFile(fset, name, nil, 0)
		if perr != nil {
			t.Fatalf("parse %s: %v", name, perr)
		}
		checked++
		ast.Inspect(f, func(n ast.Node) bool {
			fn, ok := n.(*ast.FuncDecl)
			if !ok {
				return true
			}
			ast.Inspect(fn.Body, func(inner ast.Node) bool {
				call, ok := inner.(*ast.CallExpr)
				if !ok {
					return true
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				switch sel.Sel.Name {
				case "deleteInflightRegister", "deleteInflightRegisterConfirmed":
				case "deleteMsg":
					// Deletes on the stream that holds the registers ($MQTT_sess) are in this
					// class; the session-record delete there is allow-listed by name above.
					if len(call.Args) == 0 {
						return true
					}
					id, ok := call.Args[0].(*ast.Ident)
					if !ok || id.Name != "mqttSessStreamName" {
						return true
					}
				default:
					return true
				}
				if _, ok := allowed[fn.Name.Name]; !ok {
					t.Errorf("%s: %s deletes a register directly. If it can name the exchange nonce it must "+
						"route through reapRegisterWithVerdict, or a void verdict naming that register "+
						"is stranded for the life of the session; if it genuinely cannot, add it to the "+
						"allow-list with the reason", fset.Position(call.Pos()), fn.Name.Name)
				}
				return true
			})
			return false
		})
	}
	if checked < 5 {
		t.Fatalf("only %d production files were parsed; this guard would pass vacuously", checked)
	}
}

// beginSendLocked refuses every entry state that must not be transmitted.
func TestMQTTInflightBeginSendRefusesUnsendableEntries(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "client-send-refuse")
	dur := e.sess.idHash + "_plain"
	e.sess.mu.Lock()
	e.sess.c = e.c
	if e.sess.pendingPublish == nil {
		e.sess.pendingPublish = make(map[uint16]*mqttPending)
	}
	defer e.sess.mu.Unlock()
	for _, tc := range []struct {
		what  string
		entry *mqttPending
	}{
		{"an allocation whose register is not confirmed (R1)", &mqttPending{jsDur: dur, sseq: 1, regPending: true}},
		{"a withdrawn allocation", &mqttPending{jsDur: dur, sseq: 1, regCancelled: true}},
		{"a quarantined identifier", &mqttPending{jsDur: dur, sseq: 1, regForeign: true}},
		{"an entry whose removal is already parked", &mqttPending{
			jsDur: dur, sseq: 1, sendSettle: mqttSendSettle{kind: mqttSendSettleAckComplete},
		}},
	} {
		e.sess.pendingPublish[9] = tc.entry
		if _, ok := e.sess.beginSendLocked(e.c, 9, dur, 1); ok {
			t.Errorf("a send section was granted over %s", tc.what)
		}
		delete(e.sess.sendsInFlight, 9)
	}
}

// ---------------------------------------------------------------------------
// issue #91: a PUBREL transmission holds its identifier until its PUBCOMP
// ---------------------------------------------------------------------------

// testConnIdentity gives a fixture connection a REAL identity, minted the way an
// accepted connection's is. testNewInflightEnv builds its client with
// createInternalAccountClient, which never calls initClient, so its cid is zero — and
// an ownership assertion written against zero compares a default with a default and
// passes whatever the code does.
func testConnIdentity(t *testing.T, e *testInflightEnv, c *client) *client {
	t.Helper()
	c.cid = e.s.gcid.Add(1)
	if c.cid == 0 {
		t.Fatal("a fixture connection must have a nonzero identity, or every ownership assertion is vacuous")
	}
	// AND ITS OUTPUT IDENTITY, assigned beside the cid exactly as a real connection's is: every
	// ordinary acquisition names the connection that will emit it (issue #107 row 2).
	if c.outBind == nil {
		c.outBind = mqttBindConnection(c.cid)
	}
	return c
}

// testInflightWire is a socket that accepts every byte, for a fixture whose PUBRELs must really
// be transmitted. testNewInflightEnv's client has none, so its authorized writes are all
// PREVENTED — and since issue #118 a prevented PUBREL owes no PUBCOMP, so a fixture asserting the debt
// of a "transmitted" copy, or the released delivery that debt makes, must first transmit it.
type testInflightWire struct {
	net.Conn
	mu      sync.Mutex
	written []byte
}

func (w *testInflightWire) Write(b []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.written = append(w.written, b...)
	return len(b), nil
}
func (w *testInflightWire) Close() error                     { return nil }
func (w *testInflightWire) SetWriteDeadline(time.Time) error { return nil }

// testWireInflightEnv gives e's connection its identity and a socket, so its PUBRELs reach the
// wire and incur the PUBCOMP debt the client then answers.
func testWireInflightEnv(t *testing.T, e *testInflightEnv) *testInflightWire {
	t.Helper()
	if e.c.cid == 0 {
		testConnIdentity(t, e, e.c)
	}
	w := &testInflightWire{}
	e.c.mu.Lock()
	e.c.nc, e.c.rawConn = w, w
	e.c.mu.Unlock()
	return w
}

// testPubRelHold reads a hold's raw fields, which several assertions below need at an
// instant rather than through the liveness predicate.
func testPubRelHold(t *testing.T, sess *mqttSession, pi uint16) (token string, owed int, owner uint64, present bool) {
	t.Helper()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	h := sess.sendsInFlight[pi]
	if h == nil {
		return _EMPTY_, 0, 0, false
	}
	return h.token, h.pubCompOwed, h.owner, true
}

// testMintsPI reports whether bumpPI will hand out want, with the maps cleared so the
// registry is the only thing that can refuse it. This is the discard shape: clear()
// resets last_pi to zero, so a reused object walks the space from the bottom.
func testMintsPI(t *testing.T, sess *mqttSession, want uint16) bool {
	t.Helper()
	sess.mu.Lock()
	defer sess.mu.Unlock()
	savedPub, savedRel, savedCp, savedLast := sess.pendingPublish, sess.pendingPubRel, sess.cpending, sess.last_pi
	sess.pendingPublish = make(map[uint16]*mqttPending)
	sess.pendingPubRel = make(map[uint16]*mqttPending)
	sess.cpending = make(map[string]map[uint64]uint16)
	sess.last_pi = 0
	defer func() {
		sess.pendingPublish, sess.pendingPubRel, sess.cpending, sess.last_pi = savedPub, savedRel, savedCp, savedLast
	}()
	for i := 0; i <= int(want)+1; i++ {
		next := sess.bumpPI()
		if next == 0 {
			break
		}
		if next == want {
			return true
		}
		sess.pendingPublish[next] = &mqttPending{}
	}
	return false
}

// A PUBREL transmission reserves its identifier, and the reservation OUTLIVES the
// write: [MQTT-2.3.1-4] frees a PUBREL's identifier when its PUBCOMP is processed, not
// when the bytes leave.
func TestMQTTInflightPubRelSendHoldsTheIdentifier(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "client-pubrel-hold")
	const pi = uint16(7)

	testConnIdentity(t, e, e.c)
	e.sess.mu.Lock()
	e.sess.c = e.c
	token, ok := e.sess.beginPubRelSendLocked(e.c, pi)
	e.sess.mu.Unlock()
	if !ok || token == _EMPTY_ {
		t.Fatal("a PUBREL transmission on this session's connection must be reservable")
	}

	// A second transmission under the same identifier is refused while the first write
	// is out: two PUBRELs in the socket under one identifier is what produces the stray
	// PUBCOMP this mechanism exists to prevent.
	e.sess.mu.Lock()
	_, twice := e.sess.beginPubRelSendLocked(e.c, pi)
	e.sess.mu.Unlock()
	if twice {
		t.Fatal("a second PUBREL section must be refused while the first write has not returned")
	}

	if testMintsPI(t, e.sess, pi) {
		t.Fatalf("packet identifier %d was re-minted while its PUBREL write was still in flight", pi)
	}

	// The write returns. The identifier is STILL held, because the client has not
	// answered — this is the assertion that separates this design from a plain
	// write-return section.
	e.sess.endSend(e.c, pi, token)
	if tok, owed, _, present := testPubRelHold(t, e.sess, pi); !present || tok != _EMPTY_ || owed != 1 {
		t.Fatalf("after endSend the hold must survive with the debt intact: token=%q owed=%d present=%v", tok, owed, present)
	}
	if testMintsPI(t, e.sess, pi) {
		t.Fatalf("packet identifier %d was re-minted while its PUBCOMP was still owed", pi)
	}

	// And the PUBCOMP releases it.
	e.sess.mu.Lock()
	e.sess.consumePubRelAckLocked(e.c, pi)
	e.sess.mu.Unlock()
	if _, _, _, present := testPubRelHold(t, e.sess, pi); present {
		t.Fatal("the PUBCOMP must release the hold, or the identifier is held for the connection's life")
	}
	if !testMintsPI(t, e.sess, pi) {
		t.Fatalf("packet identifier %d must be reusable once its PUBCOMP was processed", pi)
	}
}

// Two transmitted copies owe two PUBCOMPs. The first releases nothing: the client is
// still going to answer the duplicate, and that answer must not land on a re-minted
// exchange.
func TestMQTTInflightPubCompFreesOnlyTheLastOwedPubRel(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "client-pubrel-two-copies")
	const pi = uint16(9)

	testConnIdentity(t, e, e.c)
	e.sess.mu.Lock()
	e.sess.c = e.c
	tok1, ok1 := e.sess.beginPubRelSendLocked(e.c, pi)
	e.sess.mu.Unlock()
	if !ok1 {
		t.Fatal("the first copy must be reservable")
	}
	e.sess.endSend(e.c, pi, tok1)

	e.sess.mu.Lock()
	tok2, ok2 := e.sess.beginPubRelSendLocked(e.c, pi)
	e.sess.mu.Unlock()
	if !ok2 {
		t.Fatal("a redelivery must be transmittable once the previous write has returned")
	}
	e.sess.endSend(e.c, pi, tok2)

	if _, owed, _, _ := testPubRelHold(t, e.sess, pi); owed != 2 {
		t.Fatalf("two transmitted copies owe two PUBCOMPs, got %d", owed)
	}

	e.sess.mu.Lock()
	e.sess.consumePubRelAckLocked(e.c, pi)
	e.sess.mu.Unlock()
	if _, owed, _, present := testPubRelHold(t, e.sess, pi); !present || owed != 1 {
		t.Fatalf("the first PUBCOMP must leave the duplicate's debt standing: owed=%d present=%v", owed, present)
	}
	if testMintsPI(t, e.sess, pi) {
		t.Fatalf("packet identifier %d was re-minted while a second PUBCOMP was still owed", pi)
	}

	e.sess.mu.Lock()
	e.sess.consumePubRelAckLocked(e.c, pi)
	e.sess.mu.Unlock()
	if _, _, _, present := testPubRelHold(t, e.sess, pi); present {
		t.Fatal("the last owed PUBCOMP must release the hold")
	}
}

// A ZERO connection identity is not a connection identity. Every accepted connection
// takes its cid from srv.gcid.Add(1), so zero means uninitialized — and two
// uninitialized connections would be indistinguishable, letting a foreign PUBCOMP
// consume this debt or letting a debt stay live across a rebind. The refusal keeps that
// case out of the predicate entirely, so no hold can ever carry a zero owner.
func TestMQTTInflightAZeroIdentityIsNotAConnectionIdentity(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "client-zero-identity")
	const pi = uint16(14)
	zero := &client{} // cid 0, as createInternalAccountClient leaves it

	e.sess.mu.Lock()
	e.sess.c = zero
	_, ok := e.sess.beginPubRelSendLocked(zero, pi)
	e.sess.mu.Unlock()
	if ok {
		t.Fatal("a connection with no identity must not be recorded as a debt's owner")
	}
	if _, _, _, present := testPubRelHold(t, e.sess, pi); present {
		t.Fatal("the refusal must leave no hold behind")
	}

	// And a hold that somehow carried a zero owner reserves nothing, even while the
	// session's own connection is equally identity-less: the predicate must not read
	// two defaults as a match.
	e.sess.mu.Lock()
	e.sess.sendsInFlight = map[uint16]*mqttSendHold{pi: {pubCompOwed: 1, owner: 0}}
	live := e.sess.sendReservedLocked(pi)
	e.sess.consumePubRelAckLocked(zero, pi)
	owed := e.sess.sendsInFlight[pi].pubCompOwed
	e.sess.mu.Unlock()
	if live {
		t.Fatal("a zero owner must never satisfy the liveness predicate: 0 == 0 is not ownership")
	}
	if owed != 1 {
		t.Fatalf("a zero-identity PUBCOMP must consume nothing, got owed=%d", owed)
	}
}

// A PUBCOMP that is not the hold owner's consumes nothing. It answers a transmission
// this connection never made, and spending the debt on it would release an identifier
// the owning connection's client may still hold.
func TestMQTTInflightAForeignPubCompConsumesNoDebt(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "client-foreign-pubcomp")
	const pi = uint16(4)
	other := testConnIdentity(t, e, &client{})

	testConnIdentity(t, e, e.c)
	e.sess.mu.Lock()
	e.sess.c = e.c
	tok, ok := e.sess.beginPubRelSendLocked(e.c, pi)
	e.sess.mu.Unlock()
	if !ok {
		t.Fatal("the transmission must be reservable")
	}
	e.sess.endSend(e.c, pi, tok)

	e.sess.mu.Lock()
	e.sess.consumePubRelAckLocked(other, pi)
	e.sess.mu.Unlock()

	_, owed, owner, present := testPubRelHold(t, e.sess, pi)
	if !present || owed != 1 || owner != e.c.cid {
		t.Fatalf("a foreign PUBCOMP must consume nothing: owed=%d ownerIsOurs=%v present=%v",
			owed, owner == e.c.cid, present)
	}
}

// A PUBREL may not be transmitted while a PUBLISH write under the same identifier is
// still out — the successful-PUBREC case, where the PUBREL is ready while the PUBLISH
// bytes have not left. And a live PUBREL debt likewise refuses a PUBLISH section.
func TestMQTTInflightPubRelSectionRefusesUnderALivePublishWrite(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "client-pubrel-vs-publish")
	dur := e.sharedDur(t)
	sseq := e.publishSource(t, dur)
	pi := e.track(t, dur, sseq, 1)

	testConnIdentity(t, e, e.c)
	e.sess.mu.Lock()
	e.sess.c = e.c
	pubTok, ok := e.sess.beginSendLocked(e.c, pi, dur, sseq)
	e.sess.mu.Unlock()
	if !ok {
		t.Fatal("the PUBLISH entry must be reservable")
	}
	e.sess.mu.Lock()
	_, relOK := e.sess.beginPubRelSendLocked(e.c, pi)
	e.sess.mu.Unlock()
	if relOK {
		t.Fatal("a PUBREL must not be written under an identifier whose PUBLISH write has not returned")
	}
	e.sess.endSend(e.c, pi, pubTok.token)

	// UNCHANGED by issue #93, and deliberately so: issue #93 leaves ALL PUBREL admission exactly as
	// it was. Three candidate refusals were tried there and all three were deleted (D4), so
	// what this test exercises is the pre-existing rule alone — an active write token refuses,
	// nothing else does. Correlating a stored PUBREL record against the entry that owns its
	// identifier is issue #94's, not this item's.
	e.sess.mu.Lock()
	relTok, ok := e.sess.beginPubRelSendLocked(e.c, pi)
	e.sess.mu.Unlock()
	if !ok {
		t.Fatal("the PUBREL must be reservable once the PUBLISH write returned")
	}
	e.sess.endSend(e.c, pi, relTok)
	e.sess.mu.Lock()
	e.sess.pendingPublish[pi] = &mqttPending{jsDur: dur, sseq: sseq}
	_, pubAgain := e.sess.beginSendLocked(e.c, pi, dur, sseq)
	e.sess.mu.Unlock()
	if pubAgain {
		t.Fatal("a PUBLISH must not be transmitted under an identifier whose PUBCOMP is still owed")
	}
}

// A debt owed to a connection the session no longer has can never be answered, so it
// must stop holding the identifier at once — and the next connection's retransmission
// must RESET it rather than add to it, or one PUBCOMP can never clear a count of two.
//
// This is the persistent-session shape: the close path nils sess.c and calls clear()
// only when the expiry is zero, so a surviving session reaches the next connection with
// the debt still recorded.
func TestMQTTInflightPersistentDisconnectReleasesADeadPubCompDebt(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "client-dead-debt")
	const pi = uint16(3)

	testConnIdentity(t, e, e.c)
	e.sess.mu.Lock()
	e.sess.c = e.c
	tok, ok := e.sess.beginPubRelSendLocked(e.c, pi)
	e.sess.mu.Unlock()
	if !ok {
		t.Fatal("the transmission must be reservable")
	}
	e.sess.endSend(e.c, pi, tok)

	// The connection goes, the session stays. No clear() runs on this path.
	e.sess.mu.Lock()
	e.sess.c = nil
	e.sess.mu.Unlock()
	if !testMintsPI(t, e.sess, pi) {
		t.Fatalf("a debt owed to a departed connection must not hold packet identifier %d", pi)
	}

	// The next connection retransmits the same PUBREL and takes the debt over.
	next := testConnIdentity(t, e, &client{})
	e.sess.mu.Lock()
	e.sess.c = next
	tok2, ok2 := e.sess.beginPubRelSendLocked(next, pi)
	e.sess.mu.Unlock()
	if !ok2 {
		t.Fatal("the resumed connection must be able to retransmit the PUBREL")
	}
	e.sess.endSend(next, pi, tok2)
	if _, owed, owner, _ := testPubRelHold(t, e.sess, pi); owed != 1 || owner != next.cid {
		t.Fatalf("the retransmission must RESET the dead count and take ownership, got owed=%d ownerIsNext=%v",
			owed, owner == next.cid)
	}

	// One PUBCOMP is all the client owes on this connection, and it must be enough.
	e.sess.mu.Lock()
	e.sess.consumePubRelAckLocked(next, pi)
	e.sess.mu.Unlock()
	if _, _, _, present := testPubRelHold(t, e.sess, pi); present {
		t.Fatal("one PUBCOMP must release an identifier the resumed connection transmitted once")
	}
}

// The REBIND retires a debt, not clear(). clear() does not touch sess.c, and on the
// clean-start path it runs while the displaced client is still bound — so a debt
// dropped there would free an identifier that client is still holding.
func TestMQTTInflightRebindNotClearIsWhatRetiresAPubCompDebt(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "client-rebind-retires")
	const pi = uint16(6)

	testConnIdentity(t, e, e.c)
	e.sess.mu.Lock()
	e.sess.c = e.c
	tok, ok := e.sess.beginPubRelSendLocked(e.c, pi)
	e.sess.mu.Unlock()
	if !ok {
		t.Fatal("the transmission must be reservable")
	}
	e.sess.endSend(e.c, pi, tok)

	// A client is BOUND here, so the discard runs the production two-phase
	// retirement (detach before the re-mint) rather than a bare clear().
	if err := mqttTestRetireBound(t, e.asm, e.sess, true); err != nil {
		t.Fatalf("clear: %v", err)
	}
	if _, owed, _, present := testPubRelHold(t, e.sess, pi); !present || owed != 1 {
		t.Fatalf("clear() must not retire a debt of the still-bound connection: owed=%d present=%v", owed, present)
	}
	if testMintsPI(t, e.sess, pi) {
		t.Fatalf("packet identifier %d was freed while the client that owes its PUBCOMP is still bound", pi)
	}

	// The rebind is the event. From here the old client's PUBCOMP can never be
	// processed, so its debt reserves nothing.
	e.sess.mu.Lock()
	e.sess.c = testConnIdentity(t, e, &client{})
	e.sess.mu.Unlock()
	if !testMintsPI(t, e.sess, pi) {
		t.Fatalf("packet identifier %d must be free once the connection that owed its PUBCOMP is gone", pi)
	}
}

// An inert hold is TAKEN OVER by a PUBLISH section, never refused. Refusing it strands
// the identifier: bumpPI hands it out, trackPublish installs the entry and its
// register, and nothing can ever transmit under it.
func TestMQTTInflightAnInertHoldIsTakenOverNotRefused(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "client-inert-takeover")
	dur := e.sharedDur(t)
	sseq := e.publishSource(t, dur)
	pi := e.track(t, dur, sseq, 1)

	// A debt from a connection that is gone: present in the registry, reserving nothing.
	e.sess.mu.Lock()
	e.sess.sendsInFlight = map[uint16]*mqttSendHold{pi: {pubCompOwed: 1, owner: testConnIdentity(t, e, &client{}).cid}}
	e.sess.c = e.c
	e.sess.mu.Unlock()

	e.sess.mu.Lock()
	token, ok := e.sess.beginSendLocked(e.c, pi, dur, sseq)
	e.sess.mu.Unlock()
	if !ok {
		t.Fatal("an inert hold must be taken over, not refused: refusing strands the identifier, " +
			"its register and a Receive Maximum slot for the session's life")
	}
	if tok, owed, _, _ := testPubRelHold(t, e.sess, pi); tok != token.token || owed != 0 {
		t.Fatalf("the takeover must replace the inert hold: token matches=%v owed=%d", tok == token.token, owed)
	}
	e.sess.endSend(e.c, pi, token.token)
	if _, _, _, present := testPubRelHold(t, e.sess, pi); present {
		t.Fatal("the taken-over hold must be released when its own write returns")
	}
}

// clear()'s sweep is hygiene: it drops holds that reserve nothing and leaves every one
// that does. A hold whose write has not returned survives the discard, which is what
// keeps a displaced connection's blocked write from colliding with a re-minted
// identifier.
func TestMQTTInflightClearSweepsOnlyDeadHolds(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "client-clear-sweep")

	gone := testConnIdentity(t, e, &client{}).cid
	testConnIdentity(t, e, e.c)
	e.sess.mu.Lock()
	e.sess.c = e.c
	e.sess.sendsInFlight = map[uint16]*mqttSendHold{
		11: {pubCompOwed: 1, owner: gone},    // inert: a real identity that is not ours
		12: {token: "live-write"},            // write still out
		13: {pubCompOwed: 1, owner: e.c.cid}, // owed by us
	}
	e.sess.mu.Unlock()

	// A client is BOUND here, so the discard runs the production two-phase
	// retirement (detach before the re-mint) rather than a bare clear().
	if err := mqttTestRetireBound(t, e.asm, e.sess, true); err != nil {
		t.Fatalf("clear: %v", err)
	}
	if _, _, _, present := testPubRelHold(t, e.sess, 11); present {
		t.Fatal("a hold reserving nothing must be swept")
	}
	if tok, _, _, present := testPubRelHold(t, e.sess, 12); !present || tok != "live-write" {
		t.Fatal("a hold whose write has not returned must survive the discard (issue #89 WP5 class F2)")
	}
	if _, owed, _, present := testPubRelHold(t, e.sess, 13); !present || owed != 1 {
		t.Fatal("a debt of the still-bound connection must survive clear(): sess.c is untouched here")
	}
}

// testPersistAcceptedRecord gives the fixture the durable precondition PRODUCTION always
// has by the time a stored PUBREL can be delivered: an accepted session record at the head
// of $MQTT_sess, whose stream sequence and write identity are the ones this session object
// carries.
//
// It is not scaffolding for the assertion under test — it is the state an accepted CONNECT
// leaves behind. The accept save runs before recovery and long before any PUBREL consumer
// exists, so a delivery callback in production never runs against a session with no record.
// A fixture that skipped it was exercising a state the broker cannot be in, and the
// acceptance fence (which refuses to transmit unless the head record is this incarnation's
// own acknowledged write) would correctly refuse every transmission in it.
func testPersistAcceptedRecord(t *testing.T, e *testInflightEnv) {
	t.Helper()
	tok := e.sess.beginRecordTx()
	if err := e.sess.save(tok); err != nil {
		t.Fatalf("persisting the fixture's accepted session record: %v", err)
	}
	if err := e.sess.endRecordTx(tok); err != nil {
		t.Fatalf("endRecordTx: %v", err)
	}
}

// testCountPubRelWrites counts the PUBREL transmissions fn causes, inside the send section: it
// observes a write that was entered rather than a decision to write.
func testCountPubRelWrites(t *testing.T, e *testInflightEnv, fn func()) int {
	t.Helper()
	n := 0
	defer testHookPubRelWrite(func(*mqttSendAction) { n++ })()
	fn()
	return n
}

// EXECUTION 1, through the production route, with the duplicate's write GENUINELY
// BLOCKED inside its own send section. A unit call on the primitive cannot see a wiring
// defect in this callback, and a synchronous call cannot see the interleaving at all:
// the whole finding is a PUBCOMP arriving on the read loop while a duplicate PUBREL is
// mid-transmission on the JetStream dispatcher.
func TestMQTTInflightPubCompDuringABlockedPubRelWrite(t *testing.T) {
	// Deliberately NOT t.Parallel(): testHookPubRelWrite assigns a
	// process-global atomic, so a parallel sibling driving any PUBREL delivery would
	// block in this test's hook. TestParallelTestsTouchNoProcessGlobalState enforces
	// exactly that, and it is the reason this seam costs a serial test rather than
	// silently corrupting whatever runs beside it.
	e := testNewInflightEnv(t, "client-pubcomp-blocked")
	testReadyForRealPubRelDelivery(t, e)
	testWireInflightEnv(t, e) // its PUBRELs are transmitted, so their PUBCOMPs are owed (issue #118)
	seed := testSeedRealPubRelReady(t, e)
	pi := seed.pi

	// Copy 1 goes out and its write returns; the client has not answered it yet.
	testEmitPubRel(e, seed)
	if _, owed, _, _ := testPubRelHold(t, e.sess, pi); owed != 1 {
		t.Fatalf("the emission must reserve the identifier: owed=%d", owed)
	}

	// Copy 2 goes through the SAME emission on another goroutine and blocks inside its send
	// section, exactly where the socket write is.
	blocked, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	restore := testHookPubRelWrite(func(*mqttSendAction) {
		close(blocked)
		<-release
	})
	// The seam is torn down LAST and the write is released FIRST, so a t.Fatal below
	// cannot leave the delivery goroutine parked in a hook that outlives this test —
	// a late call from a leaked goroutine would fail some other test's run, not this
	// one.
	defer restore()
	defer func() { unblock(); <-done }()
	go func() {
		defer close(done)
		testEmitPubRel(e, seed)
	}()
	select {
	case <-blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the duplicate never reached its send section, so this fixture never blocked a write")
	}
	// The seam fires INSIDE the section, which is the premise every assertion below
	// rests on. Asserted rather than assumed: a hook that moved above the reservation
	// would leave this test green while proving nothing.
	if tok, _, _, _ := testPubRelHold(t, e.sess, pi); tok == _EMPTY_ {
		t.Fatal("the write must block INSIDE the send section, or the reservation is not under test")
	}

	// The PUBCOMP for copy 1 arrives on the read loop, through the real handler, while
	// the duplicate's write is still out.
	e.c.mqttProcessPubComp(pi)

	// (a) the exchange completed: the entry is gone and nothing was deferred.
	e.sess.mu.Lock()
	_, stillTracked := e.sess.pendingPubRel[pi]
	e.sess.mu.Unlock()
	if stillTracked {
		t.Fatal("the PUBCOMP must complete the delivered entry; the owner slot/action now carries any remaining drain")
	}
	// (b) the identifier is NOT available while the duplicate's bytes are out.
	if testMintsPI(t, e.sess, pi) {
		t.Fatalf("packet identifier %d was re-minted while a duplicate PUBREL write was still in flight", pi)
	}
	// (c) the raw debt is exactly 1 AT THIS INSTANT. This is what distinguishes a debt
	// incurred at the reservation from one incurred after the write returns: a late
	// increment reaches the same final state but leaves this window open.
	if _, owed, _, _ := testPubRelHold(t, e.sess, pi); owed != 1 {
		t.Fatalf("the duplicate's debt must already be recorded while its write is out, got owed=%d", owed)
	}

	unblock()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the blocked delivery never returned")
	}
	if _, owed, _, _ := testPubRelHold(t, e.sess, pi); owed != 1 {
		t.Fatalf("the returned duplicate still owes its PUBCOMP, got owed=%d", owed)
	}
	// With the ended exchange's custody hold gone, only the duplicate's debt holds the identifier.
	// The custody dispatcher releases the identifier after the exchange ends, off this thread.
	waitFor(t, "the custody ledger to release the identifier", func() bool {
		e.sess.mu.Lock()
		defer e.sess.mu.Unlock()
		return !e.sess.custody.holdsPI(pi)
	})
	if testMintsPI(t, e.sess, pi) {
		t.Fatalf("packet identifier %d must stay held until the duplicate's own PUBCOMP arrives", pi)
	}
	e.c.mqttProcessPubComp(pi)
	// The custody dispatcher releases the identifier after the exchange ends, off this thread.
	waitFor(t, "the custody ledger to release the identifier", func() bool {
		e.sess.mu.Lock()
		defer e.sess.mu.Unlock()
		return !e.sess.custody.holdsPI(pi)
	})
	if !testMintsPI(t, e.sess, pi) {
		t.Fatalf("packet identifier %d must be free once every transmitted copy was answered", pi)
	}
}

// testHoldCustodyDispatcher holds every custody dispatcher run of sess that starts from now
// on before its first unit, until the returned release (or the test's cleanup) lets it go, so
// a test can sample what a synchronous route left before the dispatcher applies anything. A
// run already in flight finishes first: it captured the seams before they were installed.
func testHoldCustodyDispatcher(t *testing.T, sess *mqttSession) (release func()) {
	t.Helper()
	var once sync.Once
	gate := make(chan struct{})
	release = func() { once.Do(func() { close(gate) }) }
	holding := false
	sess.mu.Lock()
	prev := sess.testCustodyDriver
	seams := mqttCustodyDriverSeams{}
	if prev != nil {
		seams = *prev
	}
	inner := seams.iteration
	seams.iteration = func(gen string, units []mqttCustodyUnit, census bool) {
		sess.mu.Lock()
		h := holding
		sess.mu.Unlock()
		if h {
			<-gate
		}
		if inner != nil {
			inner(gen, units, census)
		}
	}
	sess.testCustodyDriver = &seams
	sess.mu.Unlock()
	t.Cleanup(func() {
		release()
		sess.mu.Lock()
		sess.testCustodyDriver = prev
		sess.mu.Unlock()
	})
	waitFor(t, "the custody dispatcher to go idle", func() bool {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if sess.custodyObserving {
			return false
		}
		holding = true
		return true
	})
	return release
}

// EXECUTION 2, through the production route. The duplicate's own PUBCOMP must not be
// able to land on a re-minted exchange: the identifier stays held until every
// transmitted copy has been answered. The ended exchange's custody hold is released by
// the custody dispatcher, off the connection's thread, so the duplicate's PUBCOMP can
// arrive on either side of that release, and each ordering must consume its debt.
func TestMQTTInflightStrayPubCompCannotTakeAReMintedIdentifier(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		// heldCustody holds the dispatcher before it releases the ended exchange's
		// identifier, so the duplicate's PUBCOMP arrives while custody still holds it.
		heldCustody bool
	}{
		{name: "the duplicate answers after the custody release"},
		{name: "the duplicate answers while custody still holds the identifier", heldCustody: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := testNewInflightEnv(t, "client-stray-pubcomp")
			testReadyForRealPubRelDelivery(t, e)
			testWireInflightEnv(t, e) // its PUBRELs are transmitted, so their PUBCOMPs are owed (issue #118)
			seed := testSeedRealPubRelReady(t, e)
			pi := seed.pi
			custodyHolds := func() bool {
				e.sess.mu.Lock()
				defer e.sess.mu.Unlock()
				return e.sess.custody.holdsPI(pi)
			}

			releaseCustody := func() {}
			if tc.heldCustody {
				releaseCustody = testHoldCustodyDispatcher(t, e.sess)
			}

			testEmitPubRel(e, seed)
			testEmitPubRel(e, seed)
			if _, owed, _, _ := testPubRelHold(t, e.sess, pi); owed != 2 {
				t.Fatalf("two transmitted copies owe two PUBCOMPs, got %d", owed)
			}

			e.c.mqttProcessPubComp(pi)
			if _, owed, _, _ := testPubRelHold(t, e.sess, pi); owed != 1 {
				t.Fatalf("the duplicate's PUBCOMP is still owed, got owed=%d", owed)
			}
			if tc.heldCustody {
				if !custodyHolds() {
					t.Fatal("fixture: the held dispatcher must leave the ended exchange's identifier in custody")
				}
			} else {
				// With the ended exchange's custody hold gone, only the duplicate's debt holds
				// the identifier.
				waitFor(t, "the custody ledger to release the identifier", func() bool { return !custodyHolds() })
			}
			if testMintsPI(t, e.sess, pi) {
				t.Fatalf("packet identifier %d was freed while the duplicate's PUBCOMP was still to come — "+
					"that stray answer would acknowledge away a new exchange's PUBREL record", pi)
			}

			// The stray arrives. Now, and only now, the identifier is genuinely free.
			e.c.mqttProcessPubComp(pi)
			if _, owed, _, _ := testPubRelHold(t, e.sess, pi); owed != 0 {
				t.Fatalf("the duplicate's PUBCOMP did not consume its debt, owed=%d", owed)
			}
			releaseCustody()
			waitFor(t, "the custody ledger to release the identifier", func() bool { return !custodyHolds() })
			if !testMintsPI(t, e.sess, pi) {
				t.Fatalf("packet identifier %d must be reusable once every transmitted copy was answered", pi)
			}
		})
	}
}

// A PUBCOMP whose completion cannot be recorded still consumes the debt it answers. The wire debt and
// the durable completion are different questions: the client answered the PUBREL, and only the record
// of it is owed, by the completion worker. The exchange stays unfinished and its identifier excluded.
func TestMQTTInflightUnrecordedPubCompStillConsumesItsDebt(t *testing.T) {
	t.Parallel()
	e := testNewInflightEnv(t, "client-withheld-pubcomp")
	testReadyForRealPubRelDelivery(t, e)
	testWireInflightEnv(t, e) // its PUBRELs are transmitted, so their PUBCOMPs are owed (issue #118)
	seed := testSeedRealPubRelReady(t, e)
	pi := seed.pi

	// THE WITHHOLDING CAUSE: the exchange's completion is refused.
	var withheld atomic.Int32
	e.asm.mu.Lock()
	e.asm.testAckAdvance = func(req *mqttAdvanceExchangeAckRequest, write func() (mqttOpOutcome, error)) (mqttOpOutcome, error) {
		if req.Nonce == seed.lin && (req.To == mqttExchangeTerminal || req.To == mqttExchangeTerminalPendingDrain) {
			withheld.Add(1)
			return mqttOpOutcome{}, errors.New("test: the completion is not recorded")
		}
		return write()
	}
	e.asm.mu.Unlock()
	testEmitPubRel(e, seed)
	if _, owed, _, _ := testPubRelHold(t, e.sess, pi); owed != 1 {
		t.Fatalf("the emission must reserve the identifier: owed=%d", owed)
	}

	e.c.mqttProcessPubComp(pi)
	e.sess.mu.Lock()
	_, stillTracked := e.sess.pendingPubRel[pi]
	e.sess.mu.Unlock()
	if !stillTracked || withheld.Load() == 0 {
		t.Fatal("this fixture must reach the withhold: a recorded completion proves nothing about it")
	}
	if _, owed, _, present := testPubRelHold(t, e.sess, pi); present && owed != 0 {
		t.Fatalf("an unrecorded PUBCOMP must still consume its debt: owed=%d", owed)
	}

	// The client answered this PUBREL, so another emission sends nothing and incurs no debt.
	testEmitPubRel(e, seed)
	if _, owed, _, _ := testPubRelHold(t, e.sess, pi); owed != 0 {
		t.Fatalf("an answered exchange's PUBREL was sent again: %d PUBCOMP(s) owed", owed)
	}
	e.c.mqttProcessPubComp(pi)
	// THE ACCOUNTING MUST STAY EXACT, and the identifier must stay EXCLUDED: the slot is still this
	// exchange's with no action token, so a peer may acquire it and transmit a PUBREL under this
	// identifier. The exclusion is what refuses that, and it charges no capacity.
	tok, owed, _, present := testPubRelHold(t, e.sess, pi)
	if !present || tok != _EMPTY_ || owed != 0 {
		t.Fatalf("the unrecorded PUBCOMP must consume all debt while preserving slot exclusion: token=%q owed=%d present=%v",
			tok, owed, present)
	}
	e.sess.mu.Lock()
	relStill := e.sess.pendingPubRel[pi]
	h := e.sess.sendsInFlight[pi]
	var binds int
	var boundSubject string
	if h != nil && h.slotOwed != nil {
		binds = len(h.slotOwed.binds)
		if binds > 0 {
			boundSubject = h.slotOwed.binds[0].subject
		}
	}
	liveAction := h != nil && h.action != nil
	retained := h != nil && h.retainedGen != _EMPTY_
	terminal := h != nil && h.terminalOwed != _EMPTY_
	wantSubject := mqttInflightSubject(e.sess.idHash, e.sess.gen, pi)
	e.sess.mu.Unlock()
	if relStill == nil {
		t.Fatal("the unrecorded completion must still be pending: the exclusion is about its unfinished exchange")
	}
	if binds == 0 || boundSubject != wantSubject {
		t.Fatalf("the hold must carry a slot exclusion for %q, got %d binds naming %q",
			wantSubject, binds, boundSubject)
	}
	if liveAction || retained || terminal {
		// Otherwise another live term could be what refuses allocation below, and this
		// fixture would prove nothing about the exclusion.
		t.Fatalf("no other liveness term may mask the exclusion: action=%v retained=%v terminal=%v",
			liveAction, retained, terminal)
	}
	// Through the production loader, on the real store.
	if rec, _, lerr := e.asm.loadInflightRecord(wantSubject); lerr != nil || rec == nil ||
		rec.State != mqttInflightPubRelReady || rec.ActionToken != _EMPTY_ {
		t.Fatalf("the durable slot must still be this exchange's quiescent pubrel_ready slot: rec=%+v err=%v", rec, lerr)
	}
	if testMintsPI(t, e.sess, pi) {
		t.Fatal("bumpPI must not re-mint an identifier whose exchange is unresolved")
	}
	// AND THE RETAINED ALLOCATOR, which consults no durable state at all and is therefore
	// the route the exclusion exists to refuse. Exercised in isolation, with the tracking
	// maps emptied and capacity available, so a refusal cannot be capacity's doing — and it
	// must hand out a DIFFERENT NONZERO identifier, since demanding only "not pi" would pass
	// on a zero return.
	e.sess.mu.Lock()
	savedPub, savedRel, savedCp, savedLast := e.sess.pendingPublish, e.sess.pendingPubRel, e.sess.cpending, e.sess.last_pi
	e.sess.pendingPublish = make(map[uint16]*mqttPending)
	e.sess.pendingPubRel = make(map[uint16]*mqttPending)
	e.sess.cpending = make(map[string]map[uint64]uint16)
	e.sess.last_pi = pi - 1
	// The EXCHANGE is unfinished (its completion is still owed), so it keeps its Receive Maximum
	// charge (Spec5 [4.9]), held by the custody ledger, not by the maps emptied above. What this
	// fixture measures is the EXCLUSION's charge: everything the ledger does not account for, which
	// with the maps emptied is whatever the exclusion adds. The ledger's own charge is asserted
	// separately, as exactly this one exchange.
	ledgerCharges := e.sess.custody.charges()
	charged := e.sess.receiveMaxOccupancyLocked() - ledgerCharges
	got := e.sess.bumpPI()
	e.sess.pendingPublish, e.sess.pendingPubRel, e.sess.cpending, e.sess.last_pi = savedPub, savedRel, savedCp, savedLast
	e.sess.mu.Unlock()
	if got == 0 || got == pi {
		t.Fatalf("an excluded identifier must be skipped for a NEW allocation, not exhaust it: got %d", got)
	}
	if charged != 0 {
		t.Fatalf("the exclusion must charge no Receive Maximum capacity, got %d", charged)
	}
	if ledgerCharges != 1 {
		t.Fatalf("the unfinished exchange must hold exactly its own custody charge, got %d", ledgerCharges)
	}
}
