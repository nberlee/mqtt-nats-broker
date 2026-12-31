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
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"sort"
	"strings"
	"testing"
)

// THE BOUNDED RE-ATTEMPT FAMILY, classified (issue #116).
//
// mqttInflightStoreAttempts is three attempts with no spacing; mqttForegroundAcquireAttempts and
// mqttSubscribeClaimAttempts are an announced foreground operation's BASE budgets, spaced by the
// authority-contention wait, and every announced loop runs the DERIVED budget
// handle.budget(base) = max(base, allowance + base - mqttBackgroundAuthorityWriters), where the
// allowance is the client's registered background actors at the announcement — the attempts
// admitted before it that can still commit after it (outbound_foreground_priority.go).
// They are not interchangeable retry policies: a register delete, a walk restart or a fence read is
// not helped by more attempts, a background loop gains no priority from a larger budget, and a
// foreground authority transition that announces itself is bounded only against the PRE-admitted
// background attempts. So every loop on either budget is classified here, and this table is the one
// classification: what each row's attempt writes, whether this session's own background writers can
// exhaust it, what exhaustion costs, and what was done about it.
//
// The table pins, per function, how many times the body names each budget, every `for` and range
// header in it, and every binding of a local or parameter named budget, so a second loop inside a listed
// function fails here over any bound, and a new function on either budget fails as unlisted. Before
// re-pinning a row, re-classify it.
//
// Loops on their own named budgets (mqttPubRecAdvanceAttempts, mqttSubscribeClaimAttempts, the
// shared-lifecycle and teardown budgets, ...) are separate policies with their own analysis and are
// not this family.

type reattemptRow struct {
	store, fg int      // body references to mqttInflightStoreAttempts and mqttForegroundAcquireAttempts
	claim     int      // body references to mqttSubscribeClaimAttempts
	fors      []string // every for and range header, rendered
	budgets   []string // every assignment to an identifier named budget, rendered
	class     string
	exhausted string // what exhaustion costs, and whether this session's background writers can cause it
	done      string // CONVERTED, LEFT (why), or OWED (the follow-up issue)
}

var reattemptCensus = map[string]reattemptRow{
	"sess_teardown.go:(mqttSession).claimTeardown": {store: 0, fg: 2, fors: []string{"attempt := 0; attempt < fg.budget(mqttForegroundAcquireAttempts); attempt++"}, budgets: nil,
		class:     "FG-AUTHORITY: the connection's own teardown claim, announced; a recomposition follows authority-only movement (contention), the frozen batch is re-sent while the authority stands",
		exhausted: "the admitted background writers cannot exhaust it; persistent contention from elsewhere returns the claim indeterminate, which its caller handles as any unresolved claim",
		done:      "CONVERTED (issue #133): it was a fixed three attempts with one recomposition"},
	"accept_drive.go:(mqttSession).acceptOwnership": {store: 0, fg: 2, fors: []string{"attempt := 0; attempt < fg.budget(mqttForegroundAcquireAttempts); attempt++"}, budgets: nil,
		class:     "FG-AUTHORITY: the CONNECT's acceptance batch, announced; a recomposition follows only an authority-only stale CAS (contention), charged to the derived budget and the ownership deadline",
		exhausted: "the admitted background writers cannot exhaust it; persistent contention from elsewhere refuses the CONNECT (0x83) and the client reconnects; a re-send of an unchanged batch charges stepAllow, a moved record returns to the CONNECT's restore cycles",
		done:      "CONVERTED (issue #133, consult 15)"},
	"accept_drive.go:(mqttSession).bindAcceptance": {store: 0, fg: 2, fors: []string{"attempt := 0; attempt < fg.budget(mqttForegroundAcquireAttempts); attempt++"}, budgets: nil,
		class:     "FG-AUTHORITY: the CONNECT's bind, announced; a recomposition after the authority moved is contention (derived budget and deadline), a re-send of the unchanged frozen bind charges retryOK",
		exhausted: "the admitted background writers cannot exhaust it; persistent contention from elsewhere refuses the CONNECT before CONNACK and the sweep abandons the acceptance",
		done:      "CONVERTED (issue #133, consult 15)"},
	"inflight_marker.go:(mqttAccountSessionManager).deleteInflightMarker": {store: 1, fg: 0, fors: []string{"attempt := 0; attempt < mqttInflightStoreAttempts; attempt++"}, budgets: nil,
		class:     "REGISTER-DELETE: an exact-sequence cleanup delete of a marker (a reap), re-attempted on a store or transport error only; send intent consumes its marker through consumeInflightMarker instead",
		exhausted: "a gone sequence is success, so no writer causes a re-attempt; a confirmed reap's exhaustion refuses it (mqttMarkerRefuse): the generation teardown counts a failed reap and fails its pass, an admission's store cleanup is re-attempted by its own loop; an unconfirmed reap leaves the marker to the sweep",
		done:      "LEFT: contention cannot cause it, so spacing or budget would buy nothing"},
	"inflight_marker.go:(mqttAccountSessionManager).consumeInflightMarker": {store: 1, fg: 0, claim: 0, fors: []string{"attempt := 0; attempt < mqttInflightStoreAttempts; attempt++"}, budgets: nil,
		class:     "REGISTER-DELETE: an exact-sequence marker consumption (a send intent, or a successor's marker-proven clearance), re-attempted on a store or transport error only",
		exhausted: "a gone sequence ends it at once, so no writer causes a re-attempt; exhaustion licenses nothing either way: every attempt refused before mutation keeps the marker and the holder's prior send classification (a definite intent failure), any ambiguous attempt leaves the consumption ambiguous and the holder's intent unresolved; a successor clears nothing and the token stands",
		done:      "LEFT: contention cannot cause it, so spacing or budget would buy nothing"},
	"inflight_register.go:(mqttAccountSessionManager).deleteInflightRegisterConfirmed": {store: 1, fg: 0, fors: []string{"attempt := 0; attempt < mqttInflightStoreAttempts; attempt++"}, budgets: nil,
		class:     "REGISTER-DELETE: an exact-sequence register delete, re-attempted on a store error only",
		exhausted: "a gone sequence is success, so no writer causes a re-attempt; exhaustion refuses the reap and the caller's door continuation retries",
		done:      "LEFT: contention cannot cause it"},
	"inflight_register.go:(mqttAccountSessionManager).reapIncarnationRegisters": {store: 2, fg: 0, fors: []string{"attempt := 0; attempt < mqttInflightStoreAttempts; attempt++", "subject := range subjects", "start := 0; start < len(names); start += mqttInflightLoadBatch", "i, resp := range resps"}, budgets: nil,
		class:     "READ: re-samples the stream's watermark for a teardown; writes nothing",
		exhausted: "a zero watermark is a store reporting artifact, not contention; exhaustion is a teardown error and the marked record waits for a later pass",
		done:      "LEFT: no write to space"},
	"inflight_register.go:(mqttAccountSessionManager).releaseBoundInflightRegister": {store: 1, fg: 0, fors: []string{"attempt := 1; attempt < mqttInflightStoreAttempts; attempt++"}, budgets: nil,
		class:     "REGISTER-DELETE (foreground drain finalize and its background timer): re-reads after a delete that found the same identity rewritten",
		exhausted: "only a same-identity rewrite of that register re-enters it; exhaustion is Undecided and the drain finalize retries every 2 s without limit",
		done:      "LEFT: not an authority CAS loop; its continuation is unbounded in attempts"},
	"inflight_register.go:(mqttSession).acquirePublishAction": {store: 1, fg: 1, fors: []string{"attempt := 0; ; attempt++"}, budgets: []string{"budget := mqttInflightStoreAttempts", "budget = fg.budget(mqttForegroundAcquireAttempts)"},
		class:     "FG-AUTHORITY (a live delivery's send-section acquisition, announced) and BG-AUTHORITY (the retained driver's own, admitted per attempt)",
		exhausted: "foreground: the admitted background writers cannot exhaust it; a subscription callback's section that lost only to stale expectations is EXTENDED (mqttDeliveryContentionExtension) while the callback's lifecycle lasts, any other exhaustion re-offers at AckWait; that section also gives up at the head of any attempt after the first once the lifecycle ends (mqttDeliveryLifecycle), through the same resolver; background: its outer loop backs off 50 ms<<n eight times, then closes the connection and the resume replays",
		done:      "CONVERTED (foreground arm, 2026-10-16; the delivery entrance's extension); background arm LEFT: a larger budget buys a background attempt no priority"},
	"inflight_register.go:(mqttSession).attemptTerminalRegisterRelease": {store: 0, fg: 1, fors: []string{"attempt := 0; ; attempt++"}, budgets: nil,
		class:     "FG-AUTHORITY: the PUBACK or refused PUBREC terminal advance, announced",
		exhausted: "the admitted background writers cannot exhaust it; other causes fall back to the continuation at mqttActionReconcileDelay",
		done:      "CONVERTED (2026-10-16)"},
	"inflight_register.go:(mqttSession).casInflightSlotIn": {store: 1, fg: 0, fors: []string{"attempt := 0; attempt < mqttInflightStoreAttempts; attempt++"}, budgets: nil,
		class:     "REGISTER-CAS: the shared standalone register CAS primitive, foreground and background callers",
		exhausted: "background authority writers reach it only on a retained delivery's own identifier; exhaustion returns false like a refusal and every caller has its own continuation or recovery owner",
		done:      "LEFT: not an authority transition"},
	"inflight_register.go:(mqttSession).drainPublishAction": {store: 1, fg: 0, fors: []string{"attempt := 0; attempt < mqttInflightStoreAttempts; attempt++"}, budgets: nil,
		class:     "REGISTER-CAS: the send section's drain, through casInflightSlot",
		exhausted: "rarely contended, by writers rewriting a tokened register (mostly acknowledgement advances); exhaustion enrols a 2 s reconcile without limit, the identifier reserved meanwhile",
		done:      "LEFT: register-level, unbounded continuation"},
	"inflight_register.go:(mqttSession).markInflightRegisterCancelled": {store: 1, fg: 1, fors: []string{"attempt := 0; attempt < budget; attempt++"}, budgets: []string{"budget := mqttInflightStoreAttempts", "budget = fg.budget(mqttForegroundAcquireAttempts)"},
		class:     "FG-AUTHORITY, announced unless its licence admits each attempt: withdrawUnsent or the cancellation tombstone from teardown and cancellation paths (CONNECT, SUBSCRIBE, UNSUBSCRIBE, close, the deferred-disconnect discharge, settled uncertain writes, the resident sweep) and inside the announced admission ladder's cleanup",
		exhausted: "the admitted background writers cannot exhaust it; other brokers, the adopted teardown's completion, unadmitted writes, foreground contention and store failures can, and exhaustion leaves the exchange at Publish holding its Receive Maximum unit and its identifier until a later resume honours the nonce verdict (no owed withdrawal is recorded for a never-landed exhaustion)",
		done:      "CONVERTED (foreground: announced, mqttForegroundAcquireAttempts, spaced after a handled write); an admitting licence keeps the plain budget, unannounced"},
	"inflight_register.go:(mqttSession).markInflightRegisterCancelledPending": {store: 1, fg: 0, fors: []string{"attempt := 0; attempt < mqttInflightStoreAttempts; attempt++"}, budgets: nil,
		class:     "FG-AUTHORITY, UNANNOUNCED, cleanup tier: the create-only cancellation tombstone",
		exhausted: "yes; exhaustion leaves the verdict staged and saved on the session record, so the tombstone is promptness only",
		done:      "LEFT: the durable verdict is the guarantee"},
	"inflight_register.go:(mqttSession).recoverInflightRegisters": {store: 1, fg: 0, fors: []string{"attempt := 0; attempt < mqttInflightStoreAttempts; attempt++"}, budgets: nil,
		class:     "WALK-RESTART: the CONNECT resume walk, restarted on a stale snapshot",
		exhausted: "not a lost CAS; exhaustion marks the identifier space incomplete until the next good resume, or refuses the resume before CONNACK",
		done:      "LEFT: a contention wait is a category error for a walk restart"},
	"inflight_register.go:(mqttSession).runInflightAdmission": {store: 0, fg: 0, fors: []string{"attempt := 0; ; attempt++"}, budgets: []string{"budget = attempt + 1"},
		class:     "the shared admission ladder; loops on its entrance's budget (reattemptEntranceBudgets), spaces only an attempt its write reports contended, before the reread, and takes one more attempt past the budget only when its entrance's extension says so (nil for every entrance but the delivery one); the delivery entrance's lifecycle, when supplied, gives up at the head of any attempt after the first exactly as the spent budget does",
		exhausted: "by entrance: see admitThroughAuthority",
		done:      "CONVERTED via its budget parameter"},
	"outbound_admission_batch.go:(mqttSession).attemptAdmissionBatch": {store: 0, fg: 1, fors: []string{"attempt := 0; ; attempt++", "i, it := range items", "_, it := range items", "_, it := range items", "k, it := range items"}, budgets: []string{"budget := fg.budget(mqttForegroundAcquireAttempts)", "budget = attempt + 1"},
		class:     "FG-AUTHORITY: a subscription's batched creates (opAdmitPublishes), announced for the whole batch by admitInflightPublishBatch; spaces only an attempt that reached its commit, before re-reading the batch's register subjects; the range headers build the attempt, locate an occupied slot and abandon an unresolved verdict's participants, they bound nothing",
		exhausted: "as admitThroughAuthority for the same writers; a batch whose every attempt lost to a stale expectation with every slot empty is EXTENDED while its connection serves (mqttDeliveryContentionExtension), an occupied slot splits it in order, an unresolved verdict abandons every participant, a cancelled one queuing the withdrawal it may owe (abandonAdmissionOwingWithdrawal), a spent receipt budget releases every participant unsent under the pressure gate (receipt_pressure.go), any other refusal hands its head to the single ladder; exhaustion, and the delivery callback's lifecycle ending at the head of any attempt after the first (mqttDeliveryLifecycle), abandon every participant and re-offer at AckWait",
		done:      "CONVERTED (mqttForegroundAcquireAttempts, the delivery entrance's extension)"},
	"outbound_body_delivery.go:(mqttSession).admitBodies": {store: 0, fg: 1, fors: []string{"i, d := range open", "_, a := range adms"}, budgets: nil,
		class:     "FG-AUTHORITY: the admission batch of stored shared QoS 2 deliveries, announced; the budget bounds admitInOrder's loop, whose re-attempt follows a stale expectation with every earlier attempt settled, extended by the delivery entrance's contention extension",
		exhausted: "the admitted background writers cannot exhaust it; persistent contention from elsewhere withholds the deliveries unadmitted, their sources unacknowledged, and the group re-offers them",
		done:      "CONVERTED (issue #313): announced and on the derived budget from the start"},
	"outbound_acquisition_batch.go:(mqttSession).acquirePublishActions": {store: 0, fg: 1, fors: []string{"i := range parts", "i, sec := range secs", "_, i := range in", "_, i := range in", "_, i := range in", "attempt := 0; ; attempt++", "_, i := range in", "k, i := range in", "_, i := range in", "k, i := range in", "_, i := range in", "_, i := range in", "_, i := range in", "_, i := range in"}, budgets: []string{"budget := fg.budget(mqttForegroundAcquireAttempts)", "budget = attempt + 2"},
		class:     "FG-AUTHORITY: a flush's batched PUBLISH acquisitions (opAcquireActions), announced once for the whole batch; every submitted attempt is settled by its receipt before the next, and a contended one spaced before its participants' registers are re-read; the range headers build the attempt, adopt or release participants, they bound nothing",
		exhausted: "as attemptAdmissionBatch: an attempt that lost only to stale expectations is EXTENDED (mqttDeliveryContentionExtension) while the delivery callback's lifecycle lasts, which is decided at the head of every attempt after the first, the base budget included (mqttDeliveryLifecycle); exhaustion and that stop release every participant unsent and re-offer at AckWait; a refusal before submission sends every participant to the single acquisition at its turn, except a spent receipt budget, which releases every participant unsent under the pressure gate (receipt_pressure.go); an UNRESOLVED attempt is carried by the custody dispatcher (mqttAcquireSettleOwed)",
		done:      "CONVERTED (mqttForegroundAcquireAttempts, the delivery entrance's extension)"},
	"outbound_admission_batch.go:(mqttSession).settleBatchItemByReRead": {store: 1, fg: 0, fors: []string{"attempt := 0; attempt < mqttInflightStoreAttempts; attempt++"}, budgets: nil,
		class:     "READ-ONLY SETTLEMENT: a landed batch item whose read-back failed re-reads its slot until a read resolves; it writes nothing itself, and the store it counts is the ladder's adopt arm settling what it found (the door, the confirmation)",
		exhausted: "unspaced, three reads, and the delivery callback's lifecycle ending stops it before any read after the first (mqttDeliveryLifecycle); reads that never resolve take the ladder's exhaustion exit (abandonInflightRegister): a live allocation keeps its source under its continuity record, a cancelled hold keeps its verdict",
		done:      "LEFT: read-only, bounded by mqttInflightStoreAttempts"},
	"outbound_admit_orchestrate.go:(mqttSession).admitThroughAuthority": {store: 0, fg: 0, fors: nil, budgets: nil,
		class:     "the delivery admission's custody reservation; the ladder runs in admitUnderReservation",
		exhausted: "see admitUnderReservation",
		done:      "CONVERTED (issue #116), via admitUnderReservation"},
	"outbound_admit_orchestrate.go:(mqttSession).admitUnderReservation": {store: 0, fg: 1, fors: nil, budgets: nil,
		class:     "FG-AUTHORITY: the ordinary and shared delivery admission, announced for the whole ladder, under a reservation its caller holds (admitThroughAuthority, or a batch handing one delivery to the single ladder)",
		exhausted: "the admitted background writers cannot exhaust an admission to an empty identifier; classification and cleanup attempts on an occupied one are not covered, nor are other brokers, the adopted teardown's completion, unadmitted writes, foreground contention or store failures; an admission whose every attempt lost to a stale expectation is EXTENDED while its connection serves (mqttDeliveryContentionExtension), so a re-offer cannot overtake the subscription's order; any other exhaustion re-offers at AckWait",
		done:      "CONVERTED (issue #116)"},
	"outbound_close_cert.go:(mqttSession).clearCertifiedRegister": {store: 1, fg: 0, fors: []string{"attempt := 0; attempt < mqttInflightStoreAttempts; attempt++"}, budgets: nil,
		class:     "REGISTER-CAS, with a rare authority arm (pubrel_terminal, mostly the resume pre-pass)",
		exhausted: "the authority arm can be moved by any same-session writer; exhaustion leaves the token standing, the acquisition refuses and the next redelivery re-attempts (one AckWait), or the pre-pass skips the subject",
		done:      "LEFT: rare post-takeover path, re-attempted per redelivery"},
	"outbound_marker_clearance.go:(mqttSession).clearConsumedHolderToken": {store: 1, fg: 0, claim: 0, fors: []string{"attempt := 0; attempt < mqttInflightStoreAttempts; attempt++"}, budgets: nil,
		class:     "REGISTER-CAS: the marker-proven clearance of a displaced holder's PUBLISH token, re-based only on a re-read of the same nonce, lineage, acquisition and token",
		exhausted: "a same-session writer can move the register; exhaustion is an unconfirmed clearance, not proof the token stands (the last CAS may have landed with its answer lost): the acquisition refuses and the delivery's own continuation retries (a source re-offer at AckWait, or the retained replay); a token that does stand beside no marker is a stated residual with no bound claimed",
		done:      "LEFT: rare post-takeover path, entered only after a Performed consumption"},
	"outbound_disposal.go:(mqttDisposal).step": {store: 1, fg: 0, fors: []string{"attempt := 0; attempt < mqttInflightStoreAttempts; attempt++"}, budgets: nil,
		class:     "FG-AUTHORITY (an ACL-denied delivery's synchronous step) and BG-AUTHORITY UNADMITTED (its 2 s timer and the shutdown pass)",
		exhausted: "yes; exhaustion leaves the disposal pending for the 2 s timer, without limit; the timer step is a same-session background authority writer outside the handshake",
		done:      "LEFT: rare path, unbounded continuation; named in the handshake's not-covered list"},
	"pubrel_action.go:(mqttSession).acquirePubRelThroughAuthority": {store: 1, fg: 1, fors: []string{"attempt := 0; attempt < budget; attempt++"}, budgets: []string{"budget := mqttInflightStoreAttempts", "budget = fg.budget(mqttForegroundAcquireAttempts)"},
		class:     "FG-AUTHORITY, announced (the PUBREL callback; the PUBREC handler's retained PUBREL) and BG-AUTHORITY (retained continuations, admitted per attempt)",
		exhausted: "foreground: the admitted background writers cannot exhaust it (an attempt spent clearing a certified token is not covered), and exhaustion waits out AckWait or hands the retained PUBREL to the continuation; background: the continuation's backoff and then a connection close",
		done:      "CONVERTED (foreground arms); background arm LEFT: a larger budget buys a background attempt no priority"},
	"pubrel_action.go:(mqttSession).admitStoredPubRel": {store: 1, fg: 0, fors: []string{"attempt := 0; attempt < mqttInflightStoreAttempts; attempt++"}, budgets: nil,
		class:     "FG redispatch over FG-AUTHORITY, announced for its whole span: the PUBREL callback re-dispatching into the acquisition, the recovered-PUBREC record and custody transfer",
		exhausted: "each authority write it reaches carries the foreground budget itself, and the span's announcement keeps background writers from admitting fresh attempts between them; iterations spent on the recovered PUBREC or custody transfer are not covered; exhaustion leaves the PUBREL unacknowledged until AckWait",
		done:      "CONVERTED (announced across the redispatch); its own budget LEFT at three, unspaced: each inner write is spaced"},
	"pubrel_action.go:(mqttSession).mqttTerminalizeOnPubComp": {store: 0, fg: 1, fors: []string{"attempt := 0; attempt < fg.budget(mqttForegroundAcquireAttempts); attempt++"}, budgets: nil,
		class:     "FG-AUTHORITY, announced: the PUBCOMP advance (also run by the completion worker)",
		exhausted: "the admitted background writers cannot exhaust it; the other causes enrol the completion worker (2 s), holding the Receive Maximum unit, the terminal reservation and the canonical PUBREL acknowledgement",
		done:      "CONVERTED (mqttForegroundAcquireAttempts, spaced after a handled advance)"},
	"pubrel_action.go:(mqttSession).proveAcceptedIncarnation": {store: 1, fg: 0, fors: []string{"attempt := 0; attempt < mqttInflightStoreAttempts; attempt++"}, budgets: nil,
		class:     "READ: the PUBREL fence's session-record read, re-read on a head/sequence mismatch",
		exhausted: "not an authority CAS and none of the counted writers saves a session record; exhaustion is Indeterminate and the PUBREL waits out AckWait",
		done:      "LEFT: outside the authority-contention question"},
	"pubrel_action.go:(mqttSession).recordRecoveredPubRec": {store: 0, fg: 1, fors: []string{"attempt := 0; attempt < fg.budget(mqttForegroundAcquireAttempts); attempt++"}, budgets: nil,
		class:     "FG-AUTHORITY, announced: the recovered PUBREC arrow, before CONNACK (route B), at the drain resume and from the PUBREL callback",
		exhausted: "the admitted background writers cannot exhaust it; the other causes, on route B, quarantine the slot and mark the identifier space incomplete, so nothing new is allocated session-wide until a later resume completes; at the drain resume the drain is skipped on this resume",
		done:      "CONVERTED (mqttForegroundAcquireAttempts, spaced after a handled advance)"},
	"pubrel_action.go:(mqttSession).startActionDrain": {store: 1, fg: 0, fors: []string{"attempt := 0; attempt < mqttInflightStoreAttempts; attempt++"}, budgets: nil,
		class:     "BG-AUTHORITY UNADMITTED (op-drain-complete, rare) or REGISTER-CAS: the PUBREL action drain's completion",
		exhausted: "yes for the authority arm; exhaustion schedules the 2 s reconcile without limit",
		done:      "LEFT: named in the handshake's not-covered list"},
	"sess_resume_reconcile.go:(mqttAccountSessionManager).reconcileResumedConsumers": {store: 0, fg: 0, claim: 1, fors: []string{"subject, qos := range sess.subs", "deliver := range installed", "_, cc := range created", "_, cc := range created", "key := range sess.deferred", "_, r := range replaced", "_, e := range entries", "_, e := range entries", "_, e := range entries", "key := range sess.deferred", "attempt := 0; attempt < fg.budget(mqttSubscribeClaimAttempts); attempt++", "deliver := range installed", "_, r := range replaced"}, budgets: nil,
		class:     "FG-AUTHORITY, announced: the resume's replacement source-consumer name claim, re-attempted on a stale expectation only, spaced; the range headers walk the session's filters and consumers, they bound nothing",
		exhausted: "the pre-announcement attempts of the client's registered actors (the announcement's allowance) cannot exhaust it; other brokers, the adopted teardown's completion, unadmitted writes, foreground contention and store failures can, and exhaustion refuses the resume before CONNACK with the claim's handles sent to arbitration",
		done:      "CONVERTED (derived: fg.budget(mqttSubscribeClaimAttempts))"},
	"sub_consumer.go:(mqttSession).claimPubRelName": {store: 0, fg: 0, claim: 1, fors: []string{"attempt := 0; attempt < fg.budget(mqttSubscribeClaimAttempts); attempt++", "_, h := range handles"}, budgets: nil,
		class:     "FG-AUTHORITY, announced: a QoS 2 SUBSCRIBE's PUBREL consumer name claim, spaced; the range settles the submitted attempts on exhaustion, it bounds nothing",
		exhausted: "the pre-announcement attempts of the client's registered actors — every session object's workers and every recovery visit of the client — cannot exhaust it; other brokers, the adopted teardown's completion, unadmitted writes, foreground contention and store failures can, and exhaustion settles every submitted attempt and refuses the filter (0x80)",
		done:      "CONVERTED (derived: fg.budget(mqttSubscribeClaimAttempts))"},
	"sub_consumer.go:(mqttSession).claimSourceConsumerName": {store: 0, fg: 0, claim: 1, fors: []string{"attempt := 0; attempt < fg.budget(mqttSubscribeClaimAttempts); attempt++"}, budgets: nil,
		class:     "FG-AUTHORITY, announced: a SUBSCRIBE's source consumer name claim under the pinned entitlement, spaced",
		exhausted: "as claimPubRelName; exhaustion hands every submitted attempt to the retirement owner and refuses the filter",
		done:      "CONVERTED (derived: fg.budget(mqttSubscribeClaimAttempts))"},
}

// reattemptEntranceBudgets pins the budget argument each entrance passes to the shared admission
// ladder, which loops on that parameter and names neither budget itself.
var reattemptEntranceBudgets = map[string]string{
	"outbound_admit_orchestrate.go:(mqttSession).admitUnderReservation": "fg.budget(mqttForegroundAcquireAttempts)",
}

type reattemptObserved struct {
	store, fg int
	claim     int
	fors      []string
	budgets   []string
}

func reattemptObserve(f fgCensusFunc) reattemptObserved {
	var o reattemptObserved
	ast.Inspect(f.fd.Body, func(n ast.Node) bool {
		switch v := n.(type) {
		case *ast.Ident:
			switch v.Name {
			case "mqttInflightStoreAttempts":
				o.store++
			case "mqttForegroundAcquireAttempts":
				o.fg++
			case "mqttSubscribeClaimAttempts":
				o.claim++
			}
		case *ast.ForStmt:
			parts := make([]string, 3)
			for i, p := range []ast.Node{v.Init, v.Cond, v.Post} {
				if p != nil {
					parts[i] = fgCensusRender(f.fset, p)
				}
			}
			o.fors = append(o.fors, strings.Join(parts, "; "))
		case *ast.RangeStmt:
			// A range loop re-attempts as well as a three-clause one does (`for range budget`).
			head := "range " + fgCensusRender(f.fset, v.X)
			if v.Key != nil {
				vars := fgCensusRender(f.fset, v.Key)
				if v.Value != nil {
					vars += ", " + fgCensusRender(f.fset, v.Value)
				}
				head = vars + " " + v.Tok.String() + " " + head
			}
			o.fors = append(o.fors, head)
		case *ast.AssignStmt:
			for _, l := range v.Lhs {
				if id, ok := l.(*ast.Ident); ok && id.Name == "budget" {
					o.budgets = append(o.budgets, fgCensusRender(f.fset, v))
					break
				}
			}
		}
		return true
	})
	return o
}

func reattemptLiteral(key string, o reattemptObserved) string {
	q := func(ss []string) string {
		if len(ss) == 0 {
			return "nil"
		}
		out := make([]string, len(ss))
		for i, s := range ss {
			out[i] = fmt.Sprintf("%q", s)
		}
		return "[]string{" + strings.Join(out, ", ") + "}"
	}
	return fmt.Sprintf("%q: {store: %d, fg: %d, claim: %d, fors: %s, budgets: %s},", key, o.store, o.fg, o.claim, q(o.fors), q(o.budgets))
}

func TestBoundedReattemptLoopsAreClassified(t *testing.T) {
	funcs := fgCensusParse(t)
	var unlisted []string
	for key, f := range funcs {
		o := reattemptObserve(f)
		if _, listed := reattemptCensus[key]; !listed && (o.store > 0 || o.fg > 0 || o.claim > 0) {
			unlisted = append(unlisted, reattemptLiteral(key, o))
		}
	}
	sort.Strings(unlisted)
	for _, u := range unlisted {
		t.Errorf("unclassified bounded re-attempt site; classify it before listing it: %s", u)
	}
	keys := make([]string, 0, len(reattemptCensus))
	for k := range reattemptCensus {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, key := range keys {
		row := reattemptCensus[key]
		f, ok := funcs[key]
		if !ok {
			t.Errorf("%s is classified but no longer exists; re-read the family before removing its row", key)
			continue
		}
		if row.class == "" || row.exhausted == "" || row.done == "" {
			t.Errorf("%s: a row without its class, exhaustion cost and disposition classifies nothing", key)
		}
		o := reattemptObserve(f)
		if o.store != row.store || o.fg != row.fg || o.claim != row.claim || !reattemptSame(o.fors, row.fors) || !reattemptSame(o.budgets, row.budgets) {
			t.Errorf("%s changed shape; re-classify it before re-pinning. Observed:\n\t%s", key, reattemptLiteral(key, o))
		}
	}
	for _, c := range censusScanPackage(t).Calls {
		if c.Callee != "runInflightAdmission" {
			continue
		}
		key, budget := c.Fn.String(), "<missing>"
		if len(c.Args) > 6 {
			budget = c.Args[6]
		}
		want, ok := reattemptEntranceBudgets[key]
		if !ok {
			t.Errorf("unclassified admission ladder entrance %s passes budget %s", key, budget)
			continue
		}
		if budget != want {
			t.Errorf("admission ladder entrance %s passes budget %s, pinned %s; re-classify it", key, budget, want)
		}
	}
}

func reattemptSame(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// TestBoundedReattemptObserverSeesEverySecondLoop is the guard on the observer itself: a second loop
// added to a ladder that loops on a budget parameter names neither budget constant, so it is
// caught only if the observer records its header, whichever loop form it takes.
func TestBoundedReattemptObserverSeesEverySecondLoop(t *testing.T) {
	const base = `package p
func ladder(budget int) {
	for attempt := 0; attempt < budget; attempt++ {
	}
}`
	observe := func(src string) reattemptObserved {
		t.Helper()
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, "p.go", src, 0)
		if err != nil {
			t.Fatalf("parsing the synthetic ladder: %v", err)
		}
		return reattemptObserve(fgCensusFunc{fd: f.Decls[0].(*ast.FuncDecl), fset: fset})
	}
	want := observe(base)
	if len(want.fors) != 1 {
		t.Fatalf("the base ladder's headers were observed as %q, want its one loop", want.fors)
	}
	for _, second := range []string{
		"for i := 0; i < budget; i++ {\n\t}",
		"for range budget {\n\t}",
		"for range 3 {\n\t}",
		"for i := range budget {\n\t\t_ = i\n\t}",
		"for {\n\t\tbreak\n\t}",
	} {
		src := strings.Replace(base, "\n}", "\n\t"+second+"\n}", 1)
		got := observe(src)
		if reattemptSame(got.fors, want.fors) && got.store == want.store && got.fg == want.fg {
			t.Errorf("a second loop %q left the observation unchanged (%q): the census would not fail", second, got.fors)
		}
	}
}

// TestBoundedReattemptForegroundBudgetsAreDerived: no production loop runs a raw foreground base
// budget. Every reference to mqttForegroundAcquireAttempts or mqttSubscribeClaimAttempts inside a
// function body is the sole argument of a handle's budget call, and every handle that call is made
// on was announced in the same function or handed in as a parameter by a caller whose own handle
// is — the propagation of one announcement's allowance to the loop that spends it.
func TestBoundedReattemptForegroundBudgetsAreDerived(t *testing.T) {
	funcs := fgCensusParse(t)
	base := map[string]bool{"mqttForegroundAcquireAttempts": true, "mqttSubscribeClaimAttempts": true}
	// handleParams: function key -> the parameter name of type mqttForegroundHandle.
	handleParams := map[string]string{}
	derivedUses := 0
	for key, f := range funcs {
		if f.fd.Type.Params != nil {
			for _, p := range f.fd.Type.Params.List {
				if id, ok := p.Type.(*ast.Ident); ok && id.Name == "mqttForegroundHandle" {
					for _, n := range p.Names {
						handleParams[key] = n.Name
					}
				}
			}
		}
		derived := map[*ast.Ident]bool{}
		announced := map[string]bool{}
		ast.Inspect(f.fd.Body, func(n ast.Node) bool {
			switch v := n.(type) {
			case *ast.AssignStmt:
				for i, r := range v.Rhs {
					if c, ok := r.(*ast.CallExpr); ok {
						if sel, ok := c.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "announceForegroundAuthority" && i < len(v.Lhs) {
							if id, ok := v.Lhs[i].(*ast.Ident); ok {
								announced[id.Name] = true
							}
						}
					}
				}
			case *ast.CallExpr:
				sel, ok := v.Fun.(*ast.SelectorExpr)
				if !ok || sel.Sel.Name != "budget" || len(v.Args) != 1 {
					return true
				}
				arg, ok := v.Args[0].(*ast.Ident)
				if !ok || !base[arg.Name] {
					return true
				}
				derived[arg] = true
				recv, ok := sel.X.(*ast.Ident)
				switch {
				case !ok:
					t.Errorf("%s derives a budget from a handle expression it cannot name", key)
				case announced[recv.Name] || handleParams[key] == recv.Name:
					derivedUses++
				default:
					t.Errorf("%s derives a budget from %q, which is neither announced there nor its handle parameter", key, recv.Name)
				}
			}
			return true
		})
		ast.Inspect(f.fd.Body, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok && base[id.Name] && !derived[id] {
				t.Errorf("%s runs the raw base budget %s: an announced loop runs handle.budget(base)", key, id.Name)
			}
			return true
		})
	}
	if derivedUses < 10 {
		t.Fatalf("observed only %d derived budgets: the observer is wrong", derivedUses)
	}
	// PROPAGATION: every call of a function taking a handle passes one the caller announced or
	// was itself handed.
	for _, c := range censusScanPackage(t).Calls {
		for key, param := range handleParams {
			if !strings.HasSuffix(key, "."+c.Callee) {
				continue
			}
			f := funcs[key]
			idx := -1
			pos := 0
			for _, p := range f.fd.Type.Params.List {
				for _, n := range p.Names {
					if n.Name == param {
						idx = pos
					}
					pos++
				}
			}
			if idx < 0 || idx >= len(c.Args) {
				t.Errorf("%s calls %s without its handle", c.Fn, c.Callee)
				continue
			}
			arg := c.Args[idx]
			caller := c.Fn.String()
			ok := handleParams[caller] == arg
			if !ok {
				ast.Inspect(funcs[caller].fd.Body, func(n ast.Node) bool {
					if as, isAssign := n.(*ast.AssignStmt); isAssign {
						for i, r := range as.Rhs {
							if cl, isCall := r.(*ast.CallExpr); isCall && i < len(as.Lhs) {
								if sel, isSel := cl.Fun.(*ast.SelectorExpr); isSel && sel.Sel.Name == "announceForegroundAuthority" {
									if id, isID := as.Lhs[i].(*ast.Ident); isID && id.Name == arg {
										ok = true
									}
								}
							}
						}
					}
					return !ok
				})
			}
			if !ok {
				t.Errorf("%s hands %s a handle %q it neither announced nor was handed", caller, c.Callee, arg)
			}
		}
	}
}

// TestForegroundBudgetIsDerivedFromTheAllowance: the derived budget never falls below its base and
// always keeps the base's margin over the allowance, from zero registered actors up.
func TestForegroundBudgetIsDerivedFromTheAllowance(t *testing.T) {
	for _, tc := range []struct {
		base, allowance, want int
	}{
		{mqttForegroundAcquireAttempts, 0, 6},
		{mqttForegroundAcquireAttempts, 5, 6},
		{mqttForegroundAcquireAttempts, 6, 7},
		{mqttForegroundAcquireAttempts, 11, 12},
		{mqttSubscribeClaimAttempts, 0, 8},
		{mqttSubscribeClaimAttempts, 5, 8},
		{mqttSubscribeClaimAttempts, 6, 9},
		{mqttSubscribeClaimAttempts, 12, 15},
	} {
		got := mqttForegroundHandle{allowance: tc.allowance}.budget(tc.base)
		if got != tc.want {
			t.Errorf("budget(%d) with allowance %d = %d, want %d", tc.base, tc.allowance, got, tc.want)
		}
		if got < tc.base || got-tc.allowance < tc.base-mqttBackgroundAuthorityWriters {
			t.Errorf("budget(%d) with allowance %d = %d loses the base or its margin", tc.base, tc.allowance, got)
		}
	}
}
