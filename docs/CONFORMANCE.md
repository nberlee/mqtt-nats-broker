# Conformance status

The broker is tested against the conformance suites named in the project plan.
Results below are from running each suite against the running broker
(`cmd/mqtt-nats-broker`) backed by a JetStream-enabled NATS server.

**No NEW residual may be conditioned on a rollout.** Brokers of different builds share an
account only within one format version, where the predecessor rule makes every change
coexist with the release before it; across versions a broker refuses the other's store
(see "Compatibility boundary" in `docs/ARCHITECTURE.md`, which is normative). So
"protection is per broker until the fleet upgrades" is not a real qualification, and
writing one invites a future change to preserve behavior for a broker that cannot run
beside it. State what a broker running this code does.

The rule applies throughout this document: every residual below states what a broker
running this code does, and a limit that is real is stated as the scope of the
mechanism that enforces it, not as a property of a fleet's version mix.

Since the first release, v0.1.0-alpha.1, the alpha phase applies: no version
compatibility is promised and each break is decided case by case; beta keeps the
contracts and guarantees compatibility within them. See "Release phases" under the
compatibility boundary.

## Supported-alpha boundary for shared subscriptions

The alpha supports shared subscriptions through granted QoS 1. By production default, a
shared filter requesting QoS 2 receives SUBACK Granted QoS 1 (`0x01`) and is persisted as
QoS 1; messages published at QoS 2 may consequently be delivered to that shared
subscription at QoS 1. Non-shared QoS 2 remains supported. MQTT 5 continues to advertise
Shared Subscription Available, because shared QoS 0/1 is supported.

The session-affine shared-QoS-2 implementation remains in the tree behind a programmatic
test option that the production command does not expose. It is **not** part of the alpha
conformance claim. Every affine residual and deviation below is retained as an experimental
implementation record, not as an alpha release gate, unless the same section separately
demonstrates a non-affine route.
Other finding implementations may break an affine-only route without taking that repair
into scope; ROADMAP chapter P gathers the fallout for a future investment decision.

Experimental persisted state has no compatibility promise. Disabling the gate, moving it
across an upgrade or rollback, or restoring it into another build is unsupported. Detection,
automatic QoS-2-to-QoS-1 persisted-state downgrade and migration readers are not provided.
Before leaving the experiment, operators must use the complete seven-stream bundle reset in
`docs/ARCHITECTURE.md`, which also discards supported MQTT state in that account.

## vibesrc/mqttconformance (primary) ✅

Rust CLI mapping tests to OASIS normative statements (e.g. `MQTT-3.1.0-1`).

| Protocol | Result |
|----------|--------|
| MQTT 3.1.1 | **124 / 124 passed** |
| MQTT 5.0   | **106 / 106 passed** |

Reproduce:

```sh
git clone https://github.com/vibesrc/mqttconformance && (cd mqttconformance && cargo build --release)
# broker listening on :1883 (e.g. docker compose -f test/conformance/docker-compose.yml up)
mqttconformance/target/release/mqtt-conformance run -H 127.0.0.1 -p 1883 -v 3
mqttconformance/target/release/mqtt-conformance run -H 127.0.0.1 -p 1883 -v 5
```

`test/conformance/run.sh` automates this and gates CI on a ratcheting
known-failures baseline (`test/conformance/baseline/conformance-v{3,5}.txt`).

## Eclipse Paho interoperability suite ✅ runs; 26/27 pass, 1 baselined

The MQTT 5.0 suite (`client_test5.py`) is cloned at a pinned revision by
`test/conformance/run.sh` and driven by `test/conformance/paho_driver.py`, which
runs **one test method per process** under a `timeout` (several suite tests
busy-wait for their expected messages with no internal timeout and would
otherwise hang). The driver also sets the `host`/`port`/`topic_prefix` module
globals that the suite only assigns in its own `__main__`, not in `setData()`.

Of 27 tests, **26 pass**. The remaining 1 is baselined
(`test/conformance/baseline/paho.txt`) as deliberate, documented divergences —
CI gates on *new* failures only:

| Test | Why baselined |
|------|---------------|
| `test_subscribe_identifiers` | Spec-permitted delivery choice. The suite requires overlapping subscriptions on one client to arrive as a single PUBLISH carrying every matching Subscription Identifier; the broker delivers one PUBLISH per matching subscription (MQTT 5.0 [3.8.4], matching EMQX / Mosquitto 2.1+ / NATS). |

`test_subscribe_options` can fail on slow storage, where a retained message arrives after
the test's 1 s wait (see "The SUBSCRIBE-time replay has no arrival bound" under "Retained
delivery through the manifest";
[issue #156](https://github.com/nberlee/mqtt-nats-broker/issues/156)). It is not
baselined: it has not failed on CI's storage, and a baseline entry would hide a regression
there.

The suite reads every packet with a 0.3 s socket timeout. Our driver
(`test/conformance/paho_driver.py`) widens only the CONNACK read of a `Client.connect`
on a fresh socket, to 5 s: a CONNECT commits durable JetStream batches whose latency
depends on the store (see "CONNECT latency on an R1 file-backed session stream" under
"Known deviations"; [issue #183](https://github.com/nberlee/mqtt-nats-broker/issues/183)),
and 0.3 s is the harness's constant, not a protocol requirement. Every other read keeps
0.3 s, because several tests use it to show that a packet does not arrive, and so does a
CONNECT re-sent on an open socket, which a receiver thread may be reading.
`paho_driver_selftest.py` checks the widening and each of those exclusions against the
pinned revision before the suite runs. CI counts the broker's slow-CONNECT warnings (over
250 ms) as an annotation.

### Broker behavior fixed to pass this suite

- **Outbound flow control** (`test_flow_control1`): QoS 1/2 deliveries are throttled to
  the client's advertised Receive Maximum (JetStream `MaxAckPending` capped by
  `sess.rmax`), and a message withheld at the cap is **released promptly** when the client
  frees an in-flight slot. When a PUBACK / failed-PUBREC / PUBCOMP frees a slot, the
  broker NAKs the oldest withheld delivery on its JetStream ack subject
  (`sess.deferredNaksLocked` → `jsa.sendMsg(subj, AckNak)`), forcing JetStream to
  redeliver within milliseconds instead of after the consumer's AckWait (default 30 s).
  Ordering is preserved on THIS path (ascending stream sequence, Spec5 §4.6); the claim is
  about the withheld-delivery NAK, and it does **not** extend to the experimental affine
  shared-subscription path, where
  [issue #75](https://github.com/nberlee/mqtt-nats-broker/issues/75) records a parked
  same-topic ordering violation (see Known deviations) — and the redelivery is a first
  transmission (DUP=0, [MQTT-3.3.1-1]) since the withheld message was never sent. The same
  NAK path drains deferred deliveries on session resume (`resendPendingRedelivery`). A
  re-offer of a message the client has already been sent is never recorded as withheld,
  so it never takes a freed slot's NAK from a delivery waiting at the cap: that exchange
  is resent by the resume's replay. After a restart or failover a register-backed
  delivery (QoS 2, shared and retained QoS 1) rebuilt from its register is re-offered at
  once too: the resume NAKs the source reply its register recorded
  (`docs/ARCHITECTURE.md`, "A restored register delivery is re-offered at once"); a
  shared one is re-offered to the group, which may hand it to another member. It waits
  for AckWait only when that NAK is lost or the consumer's acknowledgement floor has
  passed the recorded delivery; a retained one is replayed from its verified material.
  A fast-path QoS 1 delivery restored from its checkpoint is replayed at once by any
  resume, after a restart and on another broker too: its checkpoint entry records the
  delivery sequence its frame was first sent under, and the resume NAKs the
  acknowledgement subject rebuilt from it (`docs/ARCHITECTURE.md`, "The QoS 1 fast path",
  Restore). It waits for AckWait only when no sequence was recorded, when the NAK is lost,
  or on a server that stops honouring the v1 acknowledgement layout. A withheld source
  that is already past its exchange (acknowledged, being disposed of, or past PUBREC) can
  still take one NAK, whose re-offer goes to that exchange's owner and transmits nothing
  ([issue #162](https://github.com/nberlee/mqtt-nats-broker/issues/162)). Spec5 [4.9].
  Tests: `TestMQTTv5ReceiveMaximumPromptRelease` /
  `TestMQTTv5ReceiveMaximumPromptReleaseQoS2` (`internal/mqtt/mqtt_v5_test.go`).
- **Zero-payload JetStream ack/management delivery** (uncovered while fixing
  `test_flow_control1`): the JSA transport's payload-trim guard in
  `processInboundClientMsg` (`internal/mqtt/shim_engine.go`) applies to zero-length
  payloads too (`c.pa.size >= 0`), so an empty-payload message (a bare JetStream ack, or a
  `$JS.API.CONSUMER.DELETE` request) is published without the sendq drain loop's trailing
  `"\r\n"`. nats-server's `processAck` matches ack payloads exactly / by prefix with no
  default case, so a 2-byte `"\r\n"` would be silently ignored and the consumer's
  ack-pending slot never freed. This affects every `jsa.sendAck` /
  `jsa.sendMsg(subj, nil)` call site, not just flow control.
- **Deliver-subject interest flushed before SUBACK**: the JetStream consumer for a QoS 1/2
  subscription is created synchronously before SUBACK, and the post-Subscribe `Flush` in
  `processSub` (`internal/mqtt/shim_engine.go`) covers `$MQTT.sub.*` subscriptions on the
  deliver subject (`$MQTT.sub.<nuid>`) too, so SUBACK implies the subscription is
  deliverable; without it a publish arriving between SUBACK and interest registration
  missed the consumer's delivery attempt and waited out AckWait (30 s). (These internal
  delivery subjects live on the service connection rather than the per-client one, and the
  flush follows them — see
  [Reserved `$MQTT.>` namespace](ARCHITECTURE.md#reserved-mqtt-namespace).) Regression
  test: `TestV5SubscribeThenImmediatePublish` (`internal/mqtt/v5_test.go`). The remaining
  pre-SUBACK race is closed by the subs barrier below.
- **QoS 1/2 publishes wait out in-flight SUBSCRIBEs** (`test_request_response`,
  `test_subscribe_options`): both tests race a publish against the second client's
  still-in-flight SUBSCRIBE (a suite bug makes their post-subscribe wait return
  instantly). The messages stream uses interest-based retention, so a message stored
  before the subscription's JetStream consumer registered interest is discarded outright
  by the stream — **permanently lost** to the new subscription (never delivered, not
  merely delayed; the store's PubAck even reports a normal sequence). No consumer
  start-position setting can fix this: the message is never stored. Instead, SUBSCRIBE
  processing (`processSubs`) holds an entry in a per-account barrier and the single QoS
  1/2 store site (`mqttInitiateMsgDeliveryJSA`) waits out every SUBSCRIBE in flight when
  it samples the barrier, before storing (`mqttSubsBarrier`,
  `internal/mqtt/sess_manager.go`), matching the effectively-synchronous subscription
  registration of in-memory brokers. A SUBSCRIBE that enters after the sample is not
  waited for: the publish preceded it, so it may miss this message, and it cannot extend
  the wait. A publish is only delayed while a SUBSCRIBE it sampled is still being
  processed; otherwise the barrier is a single uncontended mutex check. No elapsed-time
  bound is claimed: a wait lasts as long as the slowest sampled SUBSCRIBE's own JetStream
  work. Regression tests: `TestV5SubsBarrierHoldsAPublishUntilInterestExists`,
  `TestV5PublishWaitsOnlyForSubscribesItSampled` and
  `TestMQTTSubsBarrierWaitIgnoresLaterEntrants` (`internal/mqtt/v5_test.go`,
  `internal/mqtt/subs_barrier_test.go`).
- **Payload Format Indicator** (`test_payload_format`): a v5 PUBLISH/Will that
  declares PFI=1 but carries non-UTF-8 bytes is now rejected — PUBACK/PUBREC
  reason **0x99** (QoS 1/2), DISCONNECT 0x99 (QoS 0), CONNACK 0x99 (Will). See
  `mqttProcessPub` / `mqttParseConnect` in `internal/mqtt/publish_inbound.go` and
  `internal/mqtt/connect_process.go`.
- **QoS2 hold purge on session discard** (`test_payload_format`,
  `test_publication_expiry`): a force-disconnected session (e.g. `myclientid` flooded QoS2
  PUBLISHes past Receive Maximum in `test_flow_control2` and was disconnected with reason
  147) must not leave its `$MQTT_qos2in` dedup/hold entries behind (`MaxMsgsPer: 1`,
  `DiscardNew`): a later session for the same client ID would collide by Packet Identifier
  and could have a stale payload resurface on PUBREL. `sess.clear()`
  (`internal/mqtt/sess_clear.go`), the single funnel for every session-discard path, also
  destroys the discarded session's QoS2 hold entries: it enumerates the retiring
  incarnation's generation-scoped hold subjects and arbitrates each one, purging only
  where it wins the release claim. See "Inbound QoS 2 PUBREL is at-least-once across the
  unresolved move interval". Regression test: `TestSessionClearPurgesQoS2Hold`
  (`internal/mqtt/qos2_purge_test.go`).
- **Reconnect after a discard of many held QoS 2 exchanges** (`test_keepalive` after
  `test_flow_control2`, and the `cleanup()` CONNECTs of every test): a Clean Start
  CONNECT for a client ID whose previous connection is closing no longer waits for that
  connection's teardown. The close of a session that ends at close (Session Expiry 0)
  releases the client-ID gate as soon as its retirement is durably owned — Will action,
  drain, and the teardown claim batch with its discarding closure — and the successor
  displaces the marked record instead of finishing the teardown; the inbound QoS 2 hold
  walk and the rest of the reclamation run after the successor's CONNACK
  ([issue #155](https://github.com/nberlee/mqtt-nats-broker/issues/155); see ARCHITECTURE
  "A clean close releases the client-ID gate once its retirement is durably owned").
  **What remains:** the successor still waits for that durable prefix, a handful of
  JetStream writes, and for a finite or never-expiring predecessor's close bookkeeping.
  The wait is for the release and is
  bounded by the CONNECT's ownership deadline; past it a v5 client gets CONNACK 0x89 with
  the Reason String "session is still completing the previous connection's teardown" and
  a 3.1.1 client is closed. A client whose own CONNACK timeout is shorter than that
  prefix on its storage still times out. Regression tests:
  `TestMQTTCleanStartAnsweredDuringPredecessorTeardown`,
  `TestMQTTCleanStartRedrivesWhenPredecessorReleasesFirst`, `TestMQTTLockedSession`
  (`internal/mqtt/sess_teardown_gate_release_test.go`, `internal/mqtt/mqtt_test.go`).
- **Retained replay after acknowledged retained QoS 1** (`test_subscribe_options`, and the
  0.3 s CONNACK timeouts it cascaded into `test_unsubscribe` and `test_user_properties`):
  a retained acknowledgement installs no source owner, and every ordinary-source sink
  refuses empty coordinates in any shape, so a retained QoS 1 PUBACK cannot leave an
  attempt holding foreground authority and stalling the session's retained replay (see
  ARCHITECTURE "Retained delivery through the manifest
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7c)"). No
  residual. Regression tests: `TestRetainedPubAckInstallsNoSourceOwner`
  (`internal/mqtt/outbound_retained_live_test.go`),
  `TestRetainedReplayTooLargeIsAbandonedQoS1`
  (`internal/mqtt/outbound_retained_abandon_test.go`) and
  `TestSourcelessCoordinatesAreRefusedAtEveryOrdinarySink`
  (`internal/mqtt/outbound_retained_sink_guard_test.go`).
- **Server Keep Alive** (`test_server_keep_alive`): configurable cap via
  `MQTTNB_KEEPALIVE_MAX` / `-keepalive-max` (0 = no override), advertised in
  CONNACK. The conformance environment sets it to 60.
- **Subscribe failure** (`test_subscribe_failure`): with auth passthrough, a NATS
  subscribe-permission denial is detected (after a successful `Flush`, a
  `LastError` that differs from a baseline taken before the SUB is issued and is a
  permission violation) and returned as SUBACK **0x80**. The check can misjudge in both
  directions; see "The SUBACK of a SUBSCRIBE can misstate NATS's verdict" below. The
  conformance NATS config (`test/conformance/nats.conf`) denies the `mqtt` user
  subscribe on `test.nosubscribe`. The SUBACK Reason String is kept concise: the interop
  client mis-parses multi-byte property-length varints, and a long reason string
  would trip it (its own bug, but concise reasons are good practice regardless).
- **Response Information**: `MQTTNB_RESPONSE_INFO` / `-response-info` supplies a
  CONNACK Response Information string when a client sets Request Response
  Information = 1 (spec MAY; off by default, not required by the suite).

### Running it locally

```sh
docker compose -f test/conformance/docker-compose.yml up --build -d
SUITES=paho BROKER_HOST=127.0.0.1 BROKER_PORT=1883 ./test/conformance/run.sh
```

The compose file wires auth passthrough + the deny ACL + `MQTTNB_KEEPALIVE_MAX=60`.
Note the service connection uses `MQTTNB_NATS_USER`/`MQTTNB_NATS_PASS` with a
credential-less `MQTTNB_NATS_URLS`: `DialClient` reuses that URL for every
per-client auth-passthrough dial, and a URL-embedded userinfo would override the
per-client credentials (nats.go `connectProto`), so all clients would inherit the
service's rights.

## nats-io/mqtt-test

Not run here — the module was not fetchable in the build environment. It is also
targeted by the upstream external tests (`mqtt_ex_*`), which need the `mqtt-test` /
HiveMQ `mqtt-cli` binaries on `$PATH` and upstream's clustered test harness; they are parked,
unbuilt, under `mqtt_cluster_reference` and do not run here.

## Client-ID handling

The broker accepts **arbitrary valid-UTF-8 client IDs** (spaces, `.`, `*`, `>`,
non-ASCII), matching mainstream brokers and MQTT 5.0 [3.1.3.1]. Only UTF-8
validity and the NUL character are enforced (`mqttValidateString`). Empty client
IDs are accepted only with clean-session/clean-start set (the broker assigns
one, per [MQTT-3.1.3-6/7]).

This is a deliberate divergence from NATS's embedded MQTT, which requires
NATS-safe client IDs. The client ID is only used as a NATS subject token via a
hash (`getHash`) — sessions and the QoS2 dedup subject
(`mqttQoS2InternalSubject`) — so arbitrary characters are safe. See
`internal/mqtt/connect_process.go` (`mqttParseConnect`), `internal/mqtt/publish_inbound.go`
(`mqttQoS2InternalSubject`) and
`internal/mqtt/clientid_test.go`.

## Known deviations

All are tracked in `docs/ROADMAP.md`.

### Enumeration completeness (issue #110) — UPSTREAM DEFECT, filed as nats-server#8632

**This is a defect in the data layer, not in this broker, and the broker does not
compensate for it.** By the boundary ruling of 2026-09-21
(`docs/known-upstream-issues.md`) JetStream is the data layer and a store that misreports
its own contents is never this
broker's issue. The limitation below is real and current; it is recorded so the behaviour
is not mistaken for a broker guarantee, and it closes when upstream corrects it and the
pin moves. It is filed as
[nats-io/nats-server#8632](https://github.com/nats-io/nats-server/issues/8632) with a
real-server reproduction.
[issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110) stays
unchecked until then.

**What is true of this broker today.** No enumeration in this broker has authoritative
evidence that it reached the end of what it was enumerating, and several turn a failed store
read into a positive claim of absence:

- The pinned server maps every error from `LoadMsg`, `LoadNextMsg` and `LoadLastMsg` to
  `NewJSNoMessageFoundError()`, so a disk read failure, a corrupt block or a closing store
  is indistinguishable from an exhausted suffix. - A record whose deferred checksum check
  fails is **silently skipped** by `msgBlock.firstMatching` — and by `firstMatchingMulti`,
  which skips a record whose lookup fails and goes on — which returns a LATER record
  successfully, with no error and no no-message response. Reproduced on 2026-09-21, and
  again against the pinned v2.15.4 on 2026-12-16. A walk can therefore complete, by any
  client-visible measure,
  having never visited a record a healthy replica still retains. - A `STREAM.INFO` horizon
  samples `State` and `Cluster.Leader` independently, so an election between the two
  samples returns a lagging follower's state under the new leader's name. Refusing a
  leaderless answer does not close that, and comparing two unchanged tails does not
  either.

**What that exposes.** Destructive reconciliation can act on a reference set that is short;
a shared-cleanup classifier can reach a deletion verdict from a truncated walk; a
paged collector can skip coverage; a Will can be published despite a qualifying acceptance
the scan never visited; and a source message that is present but unreadable can be reported
authoritatively gone. `docs/known-upstream-issues.md` carries the
[issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110) evidence, the
affected sites found so far, and — because a prose list of sites has no natural end — a
**frozen census** of every load path and every response classifier in `internal/mqtt`,
bounded and counted at `6c85279`. That census is a **preserved record of which broker
decisions rest on the server's answer**, not a repair audit: by the boundary ruling no
broker-side compensation is planned, and the record closes when the upstream correction
lands. The named sites are its output to date, **not a closed set**, and
`mqttClassifyMsgGetResponse` is named there as one function rather than as a list of its
callers. The supported suffix enumerations it reaches since the
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) cutover are listed
by file and line in "The storage this design keeps in `$MQTT.inflight.`"
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) section).

**What a correction must supply.** The requirement is a read contract in which an
unreadable candidate cannot silently disappear from a successful enumeration while genuine
exhaustion stays distinguishable; no mechanism is built on evidence that is not
authoritative. **No client-side protocol satisfying that has been established under the
present constraints, and universal client-side impossibility is NOT claimed**: two
narrower error-reporting paths exist and are recorded in
[issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110), neither yet an
approved primitive.

**[issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111)** covers
the same root cause for per-subject point reads, and
**[issue #109](https://github.com/nberlee/mqtt-nats-broker/issues/109)** — in
chapter P since 2026-09-20, because it is affine-only — covers the
separate admission-closure premise. Neither absorbs this one.

### Per-subject absence (#111) — NOT A BROKER DEFECT, tracked in `docs/known-upstream-issues.md`

Tracked in [issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111).

**The behaviour gap stands, and it is the data layer's.** A failed per-subject store read
still arrives as a 404 and is still classified ABSENT, so release, ownership, teardown and
retained-index decisions rest on the server's answer. By the boundary ruling of 2026-09-21
the broker is entitled to take "no message" at its word: the conflation of a failed read
with absence is the server's defect (the same root as
[issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110) and
[issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112)), and its correction
is what closes this. No broker-side repair is planned, so no enumeration of the decisions
that rest on that answer is maintained. The
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) operations that read
it (the CONNECT ownership reads and the record loads) are named in "The storage this
design keeps in `$MQTT.inflight.`"
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) section), beside the
[issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112) create-only writes.

The shared-group ACQUIRE settlement inherits this. A join's settlement loop
(`abortSharedAcquisition`) reaches its final unresolved exit ONLY when the ledger reads
stay indeterminate, or the fence writes stay ambiguous, through its whole attempt budget —
against a healthy store it always resolves to a definite outcome within the budget (the
acquisition is seen listed and a release verdict is written, or a later write is seen to
have excluded it). Under that persistent store flakiness, an acquire whose J1 landed but
whose landing it could never confirm fails the SUBACK closed and leaves a listed
acquisition with no release verdict. A still-connected session does not reconcile it; the
next teardown seals the ledger and releases everything listed, so it does not survive the
connection. Until then that entry counts as a holder and defers the incarnation's
last-holder retirement. This is a fail-closed consequence of the upstream store defect
class, not a broker-logic gap, and it closes with the same upstream correction.

### Outbound obligations across retirement (issue #107) - integrated and accepted

**Status: integrated, and accepted with
[issue #108](https://github.com/nberlee/mqtt-nats-broker/issues/108) on
2026-10-08 by the integrated gate.** What follows is current behaviour of the converted
broker. Labels such as row 5, 7a-7f
and 8a-8c name units of
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)'s cutover plan
(glossed in `docs/ARCHITECTURE.md`, "The outbound obligation authority"). The record
classes, transitions
and rules described under "The outbound obligation authority" in `docs/ARCHITECTURE.md`
are implemented and tested. The ORDINARY in-flight lifecycle now admits through them — an
ordinary QoS 2 delivery (since format 3 an ordinary QoS 1 one takes the fast path and has
no register) is admitted as an authority-carrying obligation (`admitInflightPublish`),
its SUBSCRIBE claims the source consumer's name through the authority
(`opProvisionResource`), and all three client-acknowledgement arrows that end a
PUBLISH advance the exchange in the same batch that re-phases its slot
(`opAdvanceExchangeAck`): a PUBACK to Terminal, a refused PUBREC to Rejected, and a
successful PUBREC to PUBREC-observed — and PUBCOMP ends the exchange at Terminal (or at
terminal-pending-drain while a PUBREL action is live, which that action's drain then
completes). Output is acquired and executed through the authority too: an ordinary PUBLISH
or PUBREL acquisition installs its token and its action record in one batch under the
connection's own accepted entitlement, and its frame is written through the authorized
boundary, only for its live holder and consumed once. A resume restores ordinary
obligations from the generation's duty inventory under the resuming connection's accepted
entitlement, and every owner-dependent mutation — a withdrawal, a cancellation tombstone,
the disconnect void — is fenced by the deciding connection's entitlement inside its
authority batch (7b). A source consumer's END is arbitrated too since 7c-lc: an
obligation's ending releases its holds on its source and canonical-PUBREL consumers in the
ending's own batch, and every route that ends a subscription records a disposal decision
under its own entitlement and hands the consumer to the session's retirement owner, which
retires the name and deletes it only once nothing holds it. Since 7d a DISCARDED
generation retires through its recovery owner: the teardown transfers its source, drain
and PUBREL consumers instead of deleting them, and the recovery executor ends every
obligation of the generation under the committed discarding closure (`Discarded`, which
releases holds but no identifier), records the closure-licensed disposal, retires the
names and deletes the consumers. Since 7e a shared acquisition is released only when no
exchange still owes delivery through it (the release fence), and a discarded generation's
shared acquisitions are released by its recovery owner. Since 7f a SERVING generation's
next accepted tenure settles what its displaced tenures left undecided or unretired, and
fork repair never reinstates a consumer another broker decided. Since 8a the ownership
deadline caps every request of the protocol and a refused acceptance is certified closed
(`docs/ARCHITECTURE.md`, "A refused acceptance never activates"); since
[issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133) an acceptance and a
teardown are each one atomic batch, so no proposal stands between two writes for a later
CONNECT to settle (`docs/ARCHITECTURE.md`, "Lifecycles and generations"). Since 8c a
connection that
attempted an acquisition persists its closure certificate, and a persisted certificate
ends the live output token its connection's holder left standing (`docs/ARCHITECTURE.md`,
"A closure certificate outlives its process"). A shared-group QoS 1 delivery is admitted
through the authority too since 7a, beside an exchange naming the exact acquisition it
depends on; the experimental affine route alone still uses the
pre-[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) writer (chapter
P).

So an obligation admitted in a live generation keeps its durable representation and
completion route across a teardown. Every teardown route either cleans up under a licence
— a committed discarding closure (the teardown claim's, adopted, or the clean-start
handoff's), an
acquisition ledger already sealed under such a licence, or admission proven fenced (a
closure of the generation, or an authority proving it never served) together with an
absent or empty ledger — or withholds, leaving the session record marked for an adopter
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7d, 7e,
8a, 8b; `docs/ARCHITECTURE.md`, "One tenure and one closing driver"). A
resume that preserves the generation restores its obligations from the inventory (7b, 7f,
8c). The client-visible outcome through the assembled production route is witnessed with
real clients and a peer winning retirement
(`internal/mqtt/outbound_peer_witness_e2e_test.go`): a PRESERVED obligation completes on
the peer (`TestPreservedObligationCompletesOnThePeer`, and
`TestAnUnconfirmedSourceAckStillNeverResendsThePublishOnThePeer`, whose PUBLISH is
never re-sent there); an obligation of a DISCARDED generation is ended only under its
discarding closure (`TestDiscardedObligationEndsUnderTheDiscardingClosure`,
`TestExpiredObligationEndsUnderThePeersDiscardingClosure`); and an overdue session is
not resumed on the peer (`TestAnOverdueSessionIsNotResumedOnThePeer`).

**A durable closure certificate is one attempt, and its absence is never a
licence ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)
8c).** A connection that attempted an acquisition persists its certificate once, off the
certifier's path; a failed or lost write is logged and not retried, and a certificate that
never stood, vanished, or cannot be read leaves every token of that connection standing —
exactly the abandoned-action residual below, never a clearance on no evidence.
Certificates are kept until their generation retires, like closures and outcomes, one per
connection that attempted an acquisition: storage grows with the generation's history of
acquiring connections, not with its in-flight population. EVERY resume lists its
generation's certificates (one request); a non-empty complete listing adds a register
enumeration and, for each register carrying a token, an action read, a certificate read
and a bounded clearance attempt. A listing the server truncates is not complete, and the
resume then clears nothing (the tokens stand until a later resume or acquisition meets
them). A PUBREL slot whose token stands is met again only by the next resume: a stored
PUBREL's admission refuses a standing token before its acquisition runs, so a mid-session
PUBREL redelivery does not clear one. A GRACEFUL shutdown joins every
certificate write claimed before the last step of its Phase 3b, so the connections Phase 1
closes have their certificates written while JetStream still answers rather than failing
under Phase 4. A certificate first claimed after that join is still attempted, unjoined,
and is then usually lost as it would be at a crash; the one-attempt rule above is
otherwise unchanged (a failed write is logged and not retried).

**A discard whose authority read cannot be answered claims nothing.** Every discard reads
the client's authority once at its boundary (`mqttPreparedClear.auth`), and the teardown
claim is composed from that read. A store that cannot answer leaves no claim to compose:
the discard is refused at the boundary, before it resets the object
(`errMQTTClearRefusedBeforeClaim`,
[issue #238](https://github.com/nberlee/mqtt-nats-broker/issues/238)), so the record stays
unmarked, the generation current and the object as it was; nothing is deleted and the
discard's caller decides again (a deferred discard re-parks its action, an expiry restores
the resident and retries). A clean-start
CONNECT
refuses before anything is detached (the client retries), because taking the discard arm
there would mark the record from the object's memory.

**Every CONNECT pays for its acceptance.** The acceptance batch and the bind are two
authority writes on the critical path of every accepted CONNECT, each with a
lifecycle-scoped outcome, and the tenure read (`mintAcceptanceTenure`) is one more
authority read; a generation whose ledger stands adds one installation in
`$MQTT.shared.`. A generation that never acquired a shared subscription has no ledger.
What that leaves in storage, and when it is reclaimed, is "The storage this design keeps
in `$MQTT.inflight.`" below.

**A CONNECT outlasts this broker's background writers, not every contention.** The
acceptance and the bind each outlast every background authority attempt admitted before
their announcement, and every background writer of the client's authority (recovery, the
lifecycle sweep, Will-anchor removals) yields to the announcement per attempt
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)). Three
contentions are bounded rather than outlasted, and a CONNECT that meets them persistently
is refused (0x83, the client reconnects): one unapplied proposal can refuse the
acceptance's same-subject re-sends (10164) for the CONNECT's create-retry allowance; an
authority that moved after fork repair read its consumers sends the CONNECT back through
its bounded restore cycles; and a creation's registry-shard CAS contends with other
clients' lifecycle completions on the same shard, which no client's announcement covers.
The cost on the other side: under sustained foreground load a background abort (avoided
when the authority sequence proves the attempt never landed; written whenever that proof
cannot complete), a generation's reclamation, an anchor's discharge and an abandonment
wait, and what waits on them (the settlement of local resources, the storage, the
lifecycle's retirement) is delayed.

**The ownership deadline caps the protocol's requests, not the whole CONNECT.** The budget
is anchored at
[issue #55](https://github.com/nberlee/mqtt-nats-broker/issues/55)'s stop and
its deadline caps every request of the ownership protocol.
The restore, the uncertain-record resolution and the incarnation retirement before it spend
the budget's wall clock but keep their own bounds, so a CONNECT can overrun the budget by
what those phases take.

**The PUBCOMP release blocker is closed; four limits of what closed it are stated.** A
PUBCOMP now records the completion on the exchange and the slot in one batch, so a
completed ordinary QoS 2 exchange reads a durable ending and never "release owed"; the
canonical PUBREL is not acknowledged until that completion is recorded; and a drained
PUBREC whose intent landed before its exchange advance is recorded on the exchange by
every route that interprets the intent (`docs/ARCHITECTURE.md`, "The recovered PUBREC").
The release conjunction (row 5) is delivered: the custody ledger releases a charge or an
identifier only on an exact read of an ended phase or on a generation discard ("Capacity
and identifier custody belong to the exchange" below).
What remains is accepted as four stated residuals: each is a
narrow case whose fix is costly.

- **A PUBREL holder that dies without draining, with no usable persisted certificate for
  its connection,** leaves its exchange at terminal-pending-drain ("drain owed"), holding
  its identifier and — unless the exchange carries a historical abandonment fact, which
  keeps the charge released — its Receive Maximum charge; at Receive Maximum 1 a
  non-abandoned one stops further QoS 1/2 delivery meanwhile. Since
  [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 8c each resume
  attempts certificate-backed clearance of such a token ("A durable closure certificate is
  one attempt" below); a certificate never written, lost or unreadable, an incomplete
  listing, or a clearance that withholds or exhausts its attempts leaves the hold standing
  until a later clearance succeeds or the generation is discarded.
- **An ordinary `pubrel_ready` slot whose canonical PUBREL vanished for a reason other
  than PUBCOMP** is re-materialised since 7b: the resume enrolls it, and a continuation
  publishes a new canonical record and re-binds the slot to it under the recovering
  connection's entitlement (`docs/ARCHITECTURE.md`, "Resume restores from the inventory").
  Since 7f the continuation RECREATES the PUBREL consumer when it is verified absent under
  its standing LIVE ownership with a LIVE, undecided resource and a stream whose
  inactivity limit cannot reap it. Accepted as a residual, for these not-ready causes only
  (configuration boundaries and indeterminate reads, never the absent-consumer case
  repaired above) — an armed inactivity threshold, a stream limit, a spent or foreign name,
  a decided resource, an indeterminate read — or while the resource does not carry this
  exchange's canonical-pubrel edge, the continuation is WITHHELD and retries, so the
  identifier stays held and, unless the exchange carries a historical abandonment fact
  (which keeps the charge released), so does its charge, so a Receive Maximum 1 client
  receives nothing further meanwhile. The repair is
  scoped to an ENROLLED continuation: a successful rebind ends it, including one whose
  consumer is deleted after the new record was read back and before the rebind, so a later
  deletion of this broker-owned consumer is outside the supported configuration (below)
  and is repaired only at the next resume. The continuation is process-local; a crash
  leaves the durable slot, which the next resume re-enrolls. Recovery still never
  completes such a slot: an absent record is no proof of a PUBCOMP.
- **A PUBREL already on the wire when the client's PUBCOMP is processed reaches it.** From
  the PUBCOMP's conversion onwards a redelivered PUBREL of the exchange is withheld, never
  re-sent ([MQTT-4.3.3]), until the completion is recorded and the record acknowledged. A
  write that had already entered before the conversion cannot be recalled: its frame reaches
  the client after the PUBCOMP it sent, and the client's answering PUBCOMP finds the
  terminal reservation and settles nothing further (any wire debt it answers is consumed).
- **The completion worker is process-local.** It carries withheld acknowledgements and
  unsettled cleanups; a crash loses it, and the durable state carries on without it — an
  unconfirmed completion's PUBREL redelivers after the resume (or, if its batch landed,
  recovery finalizes the terminal slot), and a recorded cleanup's terminal slot is
  finalized by the next recovery. A worker adopts the slot as it reads it, counter included,
  so a later acquisition of the exchange no longer blocks it; a live action token it cannot
  see drain does, and the worker keeps re-checking at the capped delay until that holder's
  drain (or a resume) clears it. Progress after a crash therefore depends on the
  client reconnecting; losing durable evidence, or dropping the retries of a live worker
  that is still authorized, is outside this residual.

**Capacity and identifier custody belong to the exchange
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) row 5).**
An ordinary
obligation's Receive Maximum charge and its packet identifier are held by the custody
ledger from its admission's reservation until the EXCHANGE durably ends, and a
scheduling-map removal — a metadata disposition, an abandonment, a tombstone, a
destruction without evidence — releases neither (`docs/ARCHITECTURE.md`, "Capacity and
identifier custody belong to the exchange"). An unsent obligation is ended durably
(`WithdrawnUnsent`) wherever its whole-exchange evidence stands. What remains, stated as
limits:

- **An ordinary exchange with no ending route holds its charge and identifier until the
  generation is discarded.** Since
  [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90) the gated
  door no longer destroys a register
  without the marker evidence: a cancellation or nonce verdict is not that evidence, and the
  door's no-marker and missing-exchange rows refuse, so the register stays the durable
  carrier of what a late acknowledgement completes. An unacknowledged exchange is held to
  discard now only where nothing can take its acknowledgement: no acting entry, no
  AckRoute or HandBack binding
  ([issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99), "A late
  acknowledgement is bound before it arrives"
  in `docs/ARCHITECTURE.md`), and no resume that restores an acting entry for it (its
  register already gone, or one recovery keeps reserved). There the ledger keeps its charge
  and identifier at `Publish` (nothing is manufactured), and at Receive Maximum 1 that
  session delivers nothing further at QoS 1/2 until a Clean Start or expiry. This is
  [issue #108](https://github.com/nberlee/mqtt-nats-broker/issues/108)'s
  accepted cost: a lost message reported honestly rather than a second PUBLISH
  sent while the client may hold the first. **R-B stays a narrow residual:**
  a crash between receiving an acknowledgement and its durable advance leaves no evidence
  to complete from, and the next resume's recovery treats the exchange like any other
  possibly-attempted one; no completion is inferred.
- **Experimental session-affine deliveries are still counted from the maps** (chapter P);
  their metadata removals still release their charge. A shared-group QoS 1 delivery is
  charged by the ledger since 7a, and a retained QoS 1/2 one from its admission (7c), like
  an
  ordinary one. An affine delivery whose cancellation meets an absent unsent marker is
  kept reserved like any possibly-attempted register (the release authority's marker rule
  is uniform across classes), but it gets no AckRoute binding, since slot-only entries get
  none: its late acknowledgement is served only where the affine route's own
  acknowledgement path reaches it, and otherwise the reservation is held until the
  generation is discarded (chapter P).
- **A PUBACK frees the slot one authority round-trip later than before**: after the
  exchange's advance lands and is observed, not when the scheduling entry is removed. The
  observation is the custody dispatcher's (below): the advance hints it, and an
  indeterminate read is retried on the dispatcher's own cadence rather than waiting for
  another offer or a resume.
- **A resume reads the generation's inventory before CONNACK.** A census that fails, or
  that meets a duty entry below the ledger's high-water mark or an exchange it cannot
  read, withholds new QoS 1/2 delivery (an incomplete census) and identifier allocation
  (either) until a re-observation settles it. It does not lose the deliveries already
  admitted: a validated register whose lineage the inventory could not decide keeps its
  identifier and source mapping under PROVISIONAL custody, and the uncertainty's
  resolution decides its projection (resolved live, it stays and its redelivery reuses the
  identifier; resolved ended, it is removed and the identifier freed). Its PUBLISH is
  still sent only through the durable acquisition, which compares the register it names.
  An unreadable entry or exchange is an unsupported shape and is refused, not interpreted:
  if it never becomes readable, the session withholds allocation until its generation is
  discarded. Two more shapes are refused the same way
  ([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)): an
  ordinary register with no
  exchange that is not a positively identified pending cancellation fence (no
  `cancel_origin: pending-create`, or the sparse form not met) is refused rather than
  interpreted: with a complete census, recovery reserves its identifier like any register
  whose exchange the inventory did not reach, and no cancellation bit exempts it; and a
  register whose
  `cancel_origin` is missing while
  it is `Cancelled`, unknown, or present while it is not `Cancelled` (and a
  `pending-create` body outside the sparse fence form) fails the shape check at decode.
  Development stores holding cancellations written before `cancel_origin` existed read
  those registers as unreadable and reserve them; recreating the streams is the remedy, and
  nothing migrates them.
- **A live generation's history is retired behind a floor; what it does not reclaim
  ([issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114),
  RESIDUAL).** Since
  [issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114) a live
  generation resolves its exchange duties and
  retires them behind a proven contiguous floor (`docs/ARCHITECTURE.md`, "The inventory
  floor"): a resume, a custody census, an admission's identifier-exclusivity check and a
  shared release fence read `[Lo, Hi]`, not the generation's history, and the exchange
  records and duty entries of reclaimed positions are physically deleted. What remains:
  - **A serving generation's outcomes are reclaimed by the run that wrote them, and only
    by it** ([issue #192](https://github.com/nberlee/mqtt-nats-broker/issues/192)). A
    broker run that ends without its graceful shutdown leaves its unpurged receipt batches:
    at most 4096 receipts per client and generation per such run (the open batch, its
    settled neighbours and any attempt left undecided), reclaimed only by the generation's
    purge. Across many unclean exits of one long-lived generation this is unbounded until
    the generation retires; a Clean Start or session expiry ends it. A receipt the store
    returns corrupt or contradictory decides nothing and keeps its batch (up to 256
    receipts) and its share of the budget until the generation's purge. A generation whose
    budget is spent has its fresh source deliveries withheld for an AckWait at a time until
    its settled batches are purged; a retained replay is not withheld: its admission refused
    at the spent budget is retried by the replay step and, once those attempts are spent,
    the snapshot is SKIPPED (the retained loss disposition stated under the retained replay).
  - **The rest of a serving generation's records still wait for its retirement**: every
    resource record, closure and certificate, and every lifecycle-scoped outcome (about
    four per reconnect of one lifecycle)
    ([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133));
    [issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114) and issue #192
    reclaim a live generation's exchanges, duties and actions.
  - **An obligation that never ends in a live generation is carried, not reclaimed**: a
    delivery abandoned on an ACL deny that the client never acknowledges, a shared
    delivery stuck at Publish after another member acknowledged its source, and a
    transmitted delivery cancelled by a downgrade or a refused drain
    ([issue #108](https://github.com/nberlee/mqtt-nats-broker/issues/108)'s accepted
    cost) — each stated elsewhere in this file. So is a completed QoS 1 obligation whose
    deleted register a store recovery REVIVED (upstream MAXMSGSPER-REVIVAL, chapter U,
    measured by
    [issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114)'s own
    fixture after a server restart): the revived register names
    the lineage, so the floor carries its position rather than reclaim it, and the broker
    does not compensate. Their exchanges and duties stay until the generation is
    discarded, bounded by the identifier space, and each time the floor passes them they
    are rewritten to a representative above it — at most half as many writes as positions
    reclaimed, amortized, because a horizon executes only once it reclaims at least
    `max(32, 2 x relocations)`.
  - **The floor trails the history.** It advances only past positions that are provably
    finished, from a horizon each broker measures on its own, a few dozen positions per
    dispatcher unit, when the span exceeds 256 positions, on an ending, a resident ledger
    read or a 30-second periodic re-arm, and every write it makes yields to announced
    foreground operations. A position that cannot be read stops it there until it reads.
    So `[Lo, Hi]` is the outstanding work plus up to a few hundred recently finished
    positions plus what is carried, and resume latency grows with that, not with the
    history.
  - **A discarded generation's exchanges and duties stay** (the 7d residual below): the
    floor moves only in an OPEN ledger; a seal freezes it, though deletions already
    authorized below it finish before the recovery root retires.
  - **The ended-lineage veto keeps one string per ended lineage** whose register still
    stood, or that the session object still projected, at the last floor run; the prune
    runs on the next ending or resident ledger read, so a session with no further traffic
    keeps them.
  - **A delivery admission outlasts the admitted background attempts on an empty
    identifier, and only there
    ([issue #116](https://github.com/nberlee/mqtt-nats-broker/issues/116)).**
    The ordinary and
    shared delivery admission ladder announces itself as a foreground authority operation
    since [issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114),
    so no background attempt admitted after it starts can take its attempts;
    attempts admitted BEFORE the announcement still may, one per background actor of the
    client registered at the announcement (each session object's retained driver,
    continuations, reclaimer, floor unit and exclusion reclaim, and each recovery visit of
    the client's roots). Its budget is one more than
    those actors (and never fewer than six), and an attempt that reached the commit is
    spaced from the next by the shared contention wait, so they alone cannot exhaust an
    admission to an empty identifier. They still can when the ladder has spent attempts on
    its own classification or cleanup of an OCCUPIED identifier: its first create meeting
    a same-delivery occupant, and the marker, cancellation-tombstone and complete-source
    reaps each consume one. Not covered at all: another broker, the adopted teardown's
    completion, same-client writes made without an admission (the retained PUBREL action
    drain's completion, the denied delivery's disposal timer step, among the others the
    bullet on foreground priority lists), foreground operations of the same client
    contending with each other, and store failures. Nothing is stranded or doubled: an
    attempt that may have landed installs admission continuity, and a never-landed one is
    deferred and its source NAKed when the admission's custody reservation is released,
    which is at once when every attempt settled and at AckWait at the latest. The cost is
    latency, with no finite bound under repeated contention, plus the settlement of each
    attempt that reached the commit (up to the derived attempt budget for each
    single-delivery ladder or batch segment, plus extension attempts while every loss
    remains stale and the delivery lifecycle remains live; each subsequent segment or
    fallback single-delivery ladder starts with a fresh budget): a resolution, and for one
    it leaves unresolved a create-only aborted outcome record and a second resolution.
  - **The converted foreground authority loops outlast the admitted background attempts,
    and only them.** The cancellation's withdrawal or tombstone
    (`markInflightRegisterCancelled`), the recovered PUBREC (`recordRecoveredPubRec`), the
    PUBREL acquisition's foreground arms (`acquirePubRelThroughAuthority`) with the PUBREL
    callback's redispatch (`admitStoredPubRel`, announced across its loop) and the PUBCOMP
    terminalization (`mqttTerminalizeOnPubComp`) announce themselves and take one attempt
    more than the client's registered background actors (never fewer than six), each
    re-attempt after a commit-stage loss spaced by the contention wait, so the attempts
    admitted before the announcement cannot exhaust them. Other brokers, the adopted
    teardown's completion, unadmitted background writes, foreground operations of the same
    client and store failures still can, and so can a loop that spends its attempts on its
    own classification or cleanup (a certified-token clearance, the redispatch's recovered
    PUBREC or custody transfer). Exhausted, each costs what it always did: the
    cancellation leaves the exchange at Publish holding its Receive Maximum unit and its
    identifier until a later resume honours the verdict, and a never-landed exhaustion
    records no owed withdrawal (under Receive Maximum 1 the session's QoS 1/2 deliveries
    stall until then); route B's recovered PUBREC quarantines the slot and marks the
    identifier space incomplete, so nothing new is allocated session-wide until a later
    resume completes, and the drain resume skips that drain; the PUBREL callback waits out
    AckWait, and the PUBREC handler's retained PUBREL goes to the continuation; the
    PUBCOMP goes to the completion worker after 2 s, holding the unit, the terminal
    reservation and the canonical PUBREL acknowledgement. Nothing is lost or doubled on
    any of them. The added cost is time with the session's background writers held — at
    most six attempts and five 10-25 ms waits per call, eighteen acquisitions and fifteen
    waits on the PUBREL callback's acquisition path — and for the cancellation up to six
    durable ABORTED outcomes per call where it left three. A caller that admits each
    attempt (exclusion reclaim, the retained withdrawal, the retained continuation) is
    background and keeps the three-attempt budget, unannounced. The classification of
    every loop is `bounded_reattempt_census_test.go`.
  - **The send-section acquisition outlasts the admitted background attempts, and only
    them.** A delivery's acquisition of its output action is foreground too (the retained
    driver's own excepted, which stays background), and its budget is one attempt more
    than the client's registered background actors (never fewer than six), so attempts
    admitted through the handshake cannot exhaust it. The bound does not
    cover writes background code makes without an admission (the retained PUBREL action
    drain's completion, the denied delivery's disposal timer step), foreground operations
    of the same session contending with each other (acknowledgement advances, another
    delivery's admission or acquisition — spaced by the shared contention wait, not
    bounded), another broker, the adopted teardown's completion, or the custody
    dispatcher's other units. Exhausted, the acquisition re-offers at AckWait:
    latency, not loss.
  - **The acknowledgement's terminal release has the same bound.** A PUBACK's or refused
    PUBREC's `publish -> publish_terminal` advance re-runs its whole attempt, from a fresh
    read, up to that budget, so the admitted background writers alone cannot push it to
    the continuation (a resume's source-retirement step had deferred a restored drain's
    claim release by the continuation's 2 s delay). The same writers the bullet above
    excludes can still exhaust it; the continuation then finishes it at
    `mqttActionReconcileDelay`, as a single failure always did: latency, not loss.
  - **The reclamation proof reads absences as facts**: that the register subject no longer
    names the lineage, and that no duty inside the floor names an absent exchange. A store
    read failing as "no message" (upstream
    [issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111),
    chapter U) would be believed here as it
    is at every other point read; the broker does not compensate.
- **The custody dispatcher reconciles without traffic, within stated limits
  ([issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99)).** The
  custody observer is an admitted worker holding the incarnation lease, and it runs as a
  dispatcher of BOUNDED units: at most eight per iteration, scheduled round-robin across
  its queues (hints, a requested pass's targets, due read retries, due owed withdrawals),
  each re-checking its captured generation, epoch and ledger. Nothing retries inline: a
  unit without progress backs off from 100 ms, doubling to `max(100 ms, min(5 s,
  AckWait/4))` with +/-20% jitter, and progress resets it; a tracked timer is armed for the
  earliest eligible item, a latched demand or a throttled census. The census over the
  generation's history is O(H) and is not a unit: it runs at most once per cap interval
  across every trigger (`lastHeavyAt`). A unit makes at most one handoff to an existing
  owner (terminal retry, intent resolution, owed materialization), and that owner's
  execution is not the dispatcher's. No unit has a fixed request ceiling: an ordinary
  withdrawal whose write is ambiguous retries its fenced abort; an admission-settlement
  unit (a requested pass's admission target, or a continuity record's settle step) settles
  every unsettled attempt of its admission, each a resolve, an abort fenced beside the
  authority and a resolve again, so its cost grows with the number of unsettled attempts
  (an authority admission's ladder can make more than six); and a continuity record's
  classification that finds the exchange absent may read the generation's inventory for
  its absence proof. No per-pass request figure is guaranteed, and inherited-owner
  execution is not counted here either. An owed-withdrawal unit whose admission still
  holds an unsettled attempt settles ONE of them instead, rotating, with at most one abort
  attempt, and withdraws nothing in that unit. An admission-continuity unit (below) takes
  ONE step, each within its own row: settle the attempt, OR classify (two reads, and the
  absence proof above when the exchange is gone), OR one withdrawal; a classification that
  finds a withdrawal due re-queues the record so the withdrawal is the next unit's step.
  Nothing here bounds a pass's total cost, the time to completion or the retries until
  convergence, and every inherited-owner request count observed in tests is a measurement,
  not a bound. The deltas this item adds to existing owners: one marker read per
  write-boundary evaluation that must refute a cancellation; at most one whole
  `intendPubRelSlot` per resolver attempt for an AckRoute's owed successful PUBREC; the
  admission classifier's marker probe for a cancelled `publish` occupant, moved before
  classification (an added read where it ends in a reap or an abandon); and the
  exclusion-reclaim pass's pending-fence step, charged to that pass's own 64-request
  budget at no more than six requests per step. Progress depends on storage answering:
  while JetStream cannot, the dispatcher keeps backing off and releases nothing. It never
  reads or clears `piSpaceIncomplete`.
- **An admission that may have landed withholds its source rather than doubling it
  ([issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99) WP5).**
  When the ladder gives up on an admission the custody ledger reports
  landed or unsettled, an admission-continuity record keyed by the source delivery makes
  `trackPublish` refuse that delivery's offers, and the custody dispatcher decides the
  first admission one bounded step at a time: it settles an unsettled attempt; retires the
  record on an exchange that owes no further delivery (ended, its delivery abandoned, or
  its generation discarded); NAKs the source when nothing of the allocation landed; and,
  for a landed never-sent obligation (register at `publish`, no token, exchange at
  `Publish`), withdraws it under the admitting connection's recorded licence (a successor's
  boundary refuses it, and the successor's recovery decides) and then NAKs the source, which
  is re-offered and admitted once (witnessed by W5b). Across a cold peer resume the record
  dies with its broker and the peer's recovery decides by the source: it withdraws the
  obligation over a gone source and restores and continues it over a live one
  ([issue #151](https://github.com/nberlee/mqtt-nats-broker/issues/151)).
  **Residual:** for every other state of that first admission (possibly attempted, past
  PUBREC, an action token, unreadable) no disposition was built, because no
  witness reached one, so the refusal STANDS: the source delivery's offers are withheld
  (never delivered twice) while the record is retried at its backoff. A resume that
  restores this allocation's own entry (same identifier, nonce and source delivery)
  supersedes the record: `trackPublish` or the dispatcher's next unit, whichever runs
  first, retires it, and the restored entry serves the offer (witnessed over a live source
  by W5b's same-object-resume subtest). Otherwise the record is dropped only with its
  generation (a discard or a clean start). Only the ledger-admitted classes (ordinary and
  shared) install one; a retained delivery and an experimental affine one install no
  record (chapter P keeps the affine route's own behaviour).
- **A restored delivery denied on resume is abandoned, not retransmitted, and its
  identifier remains held until valid protocol completion and cleanup or generation
  discard.** Abandoning the retransmission
  §4.4 would require is a deviation; the ordinary delivery's abandonment is durable
  and its IDENTIFIER is held, because §4.3 ties identifier reuse to the
  acknowledgement. Its Receive Maximum charge is released on the resumed connection (Spec5
  §4.9). While the abandonment cannot be made durable — a send section open, the
  connection having itself acquired the delivery, an unresolved write — the source is left
  unacknowledged; installed authorized owners retry without requiring a re-offer.
- **A restored delivery already claimed by an UNSUBSCRIBE or QoS 0 downgrade drain is NOT
  abandoned**. Terminal denial keeps the previous scheduling-entry and
  register disposal and the source acknowledgement, and writes neither
  `delivery_abandoned` nor `DeliveryAbandoned`. Since
  [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90) a POSSIBLY
  ATTEMPTED entry's
  removal there installs an AckRoute binding in the same critical section and the door
  preserves its register (no destruction is licensed), so the client's
  late PUBACK or PUBREC completes the exchange and its custody releases
  (`releaseTransmittedIdentifier`). Where no acknowledgement ever arrives, or the entry
  carried no possible-attempt evidence, the exchange stays at `Publish` with no ending route
  and its Receive Maximum charge and identifier remain held,
  including across same-generation recovery, until generation discard; at Receive Maximum
  1 this can prevent all subsequent QoS 1/2 delivery until Clean Start or expiry. This is
  an explicitly deferred
  [issue #108](https://github.com/nberlee/mqtt-nats-broker/issues/108)
  limitation, and this population receives no durable
  abandonment suppression: the drain's own claim and finalizer are unchanged, and nothing
  here completes the drain claim.
- **A non-abandoned `*PendingDrain` exchange whose PUBREL holder died holds its
  charge** until a certificate-backed settlement or a generation discard. Since
  [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 8c
  a usable persisted certificate of the holder's connection clears its token and, for a
  `pubrel_terminal` slot, completes the drain to Terminal (`op-certified-drain`,
  `outbound_close_cert.go`), which releases the charge and the identifier
  (`mqttExchangeCharge`, `outbound_custody.go`). With no usable certificate it is the
  PUBREL-holder residual above. A historical abandonment fact keeps the charge released,
  but does not release the identifier or the live output hold.

With stable serving authority and eventually successful operations, installed disposal and
cleanup owners converge without incidental traffic while their required actions remain
authorized, including cleanup of durably established abandonment.

A failed or incomplete recovery, cold or same-object, including one that displaced the
tenure of an installed but unlanded disposal, may remain fail-closed until a later
successful resume. Returning storage alone does not guarantee progress for this
population. The durable exchange obligation remains preserved; a retained old-tenure
disposal preserves its evidence, unresolved handles and restrictions but cannot submit its
denial under successor authority. The next successful synchronous recovery reconstructs
the durable obligation and routes it under its own tenure, making any required fresh
authorization decision and completing the existing transactional drain-floor handoff
before activation. Thereafter, owned disposal and cleanup converge under the stated
progress assumptions.

While recovery-dependent disposition remains unresolved, the affected source is not
acknowledged, transmitted or made actionable as a drain claim; its identifier is not
reused, and required custody and suppression evidence is not destroyed. This residual does
not excuse a lost installed obligation, dropped retry after admission failure, unsafe
acknowledgement handling, suppression loss, or failure of an otherwise authorized owner to
retry.

P-12 f6 remains an accepted residual, not fixed or refuted: the original no-reconnect
requirement remains unmet.

"Source acknowledged" refers to JetStream source settlement; valid identity-bound
MQTT ACKs retain their meaning. Local abandonment alone does not release the
identifier; later valid protocol completion can, subject to source and output
holds. The drain-owned limitation and retransmission deviation above remain.

An unpersisted successful PUBREC is not reconstructible from an abandoned pair
after process loss. Live admission-refused work remains owed and must be retained.
ACK-first terminal/rejected cleanup retains durable source identity and
suppression until confirmed source settlement even when abandonment never landed.
Successful recovery reconstructs this cleanup without inventing abandonment or
requiring source redelivery.

**What the output boundary does not cover.**

- **Experimental affine QoS 2 output** (PUBLISH and PUBREL) is still acquired by the slot
  machine's standalone register CAS, writes no action record and is written raw; its
  conversion is chapter P's. Shared-group QoS 1 output is acquired and executed through
  the authority since 7a, like an ordinary delivery's. This is a chapter P boundary, not an
  alpha residual: it is neither repaired nor accepted for supported traffic.
- **Abandonment evidence is process-local (accepted residual).** An ordinary
  acquisition given up before it wrote is recorded ABANDONED on the connection that
  abandoned it, which only stops that connection from executing it; it neither ends the
  durable token nor serves as cross-process completion evidence. A persisted certificate
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 8c) or
  the generation's discard governs the remaining hold. This is distinct from
  the durable `DeliveryAbandoned` fact and the source-suppression obligations above.

**A shared delivery another member consumed while its member was away stays charged
(pre-existing).** A persistent member that disconnects with a
transmitted, unacknowledged shared QoS 1 delivery keeps that exchange, its identifier and
its source mapping, so on its resume the group's redelivery to it is retransmitted under
the same identifier with DUP set. But the group may instead redeliver the source to
another member while this one is away (Spec5 4.8.2 lets the server do either), and once
that member acknowledges it the source is gone: this member's exchange is never resent,
stays at Publish, and holds one Receive Maximum charge and its identifier until the
generation is discarded. Independent replay of a consumed group message is not provided;
complete reconnect conformance for shared deliveries is not claimed.

**The release fence makes that stuck exchange hold its group too (7e, stated cost).** An
acquisition is released only when no exchange naming it is still at Publish, because that
exchange's only retransmission is the group consumer's re-offer of the source. The fence
cannot tell the stuck exchange above from a live one — proving the source gone would rest
on an absence read, which this design never treats as a fact — so an UNSUBSCRIBE (or any
other release) of that acquisition is WITHHELD for the rest of the generation: the
acquisition stays listed and closed, the group incarnation stays held, and the
interest-retained backlog for that group keeps accumulating even if no member serves it,
until the generation is discarded and its recovery owner's closing releases it. Each
re-attempt of a withheld release (the owner's re-trigger, every stable pass of the verdict
sweep) also advances the session's outbound authority once, so a concurrent authority
operation of that session pays one compare-and-swap re-read.

**Shared QoS 0 output can overlap a later hand-back (accepted).** Before
output, a shared QoS 0 offer checks the session's source disposition. An existing HandBack
binding or unresolved disposal prevents output and positive source acknowledgement. The
check does not reserve the source against a disposal or recovery installation that occurs
afterward. Consequently, an offer that passed its authorization and disposition checks may
emit a QoS 0 PUBLISH even though HandBack is installed before its source-ACK submission.
If HandBack remains held at submission, the ACK gate submits a paced NAK instead of a
positive ACK; an unresolved disposal also prevents positive acknowledgement. The source
remains eligible for group redelivery, so recipients may observe duplicate application
messages, including delivery to another group member. This is the duplicate-delivery class
already possible when the JetStream source is redelivered before acknowledgement. It is
not an at-least-once delivery guarantee for MQTT QoS 0, and no duplicate-count or timing
bound is claimed. The overlap does not authorize a denied offer or allow this member to
positively acknowledge a source while HandBack is held.

**An accepted residual: ordinary QoS 1/2 acknowledgement-cleanup latency.** An ordinary
acknowledgement's terminal cleanup now runs `opAdvanceExchangeAck` and THEN deletes the
register (`recoverPublishTerminalSlot`), one authority round-trip more than the
pre-[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) slot-only path. A
packet identifier re-allocated inside that widened interval finds the prior terminal
register still on its subject, classifies `mqttSlotDispTerminalCleanupWithdraw`, and is
withheld to its source consumer's AckWait redelivery (default 30 s) rather than sent
promptly. The interval is a pre-existing one — the slot-only path has the same
terminal-register-on-reused-PI window — that this change widens by one round-trip.
Converting the shared class does not delete the register inside the advance batch — the
advance writes a terminal register and terminal source completion still needs that
register as its durable carrier, and nothing has shown that deleting it inside the batch
is safe. Closing it needs a carrier/settlement design of its own, and the delay is
accepted as a stated residual rather than owed work: the window needs an identifier
re-allocated within one authority round-trip, and no frequency bound is claimed.

**The recovery pass.** A closing
transition allocates a
REACHABLE
RECOVERY ROOT in the same atomic batch that writes the closure, seals the inventory and
enrols the
durables, so a closed generation is discoverable by construction rather than by a later
write that
a crash could lose. An account-manager pass walks the directory on the periodic sweep's
cadence,
within an explicit budget of WORK UNITS rather than store calls — a unit is charged where
work is dispatched, and the helpers it calls carry nested reads it does not itemise — with
capacity reserved for its own progress
writes, and
executes the affine cleanup family end to end: the readiness assertion, the provisioning
seal, the
deletion authorization, the physical delete, the classified outcome and the duty's
resolution —
the last two in ONE batch. One part of that family is deliberately OUTSIDE the
store-operation
budget: the readiness WALK is account-wide and cannot be filtered, so charging it per
record would starve it rather than bound it. It is capped at ONE attempt per pass
instead, and what protects the sweep goroutine is cancellation rather than accounting —
between the enumeration's reads and before each record's processing unit, with a unit
already entered running to its end (nested reads, up to `mqttQ2AffClaimAttempts`
load/CAS rounds, its mutations, and on the discard side one reap that may itself advance
and delete). Shutdown therefore waits for one bounded unit, not for the account. The
pass ENDS after the root that spends the attempt, with that shard's traversal position
advanced past it and persisted, so a root whose resolution fails permanently cannot hold
the attempt against its siblings. That is the same walk the owner's teardown already
performs inline, so it performs comparable work rather than new work — though scheduling
another scan does add work. The walk itself takes an AUTHORITATIVE horizon and re-reads
the stream's end afterwards, asserting completion only when the tail has not moved, in
the same stream incarnation, with at most two fixed-horizon extensions; a fixed horizon
alone would be unsound, because MaxMsgsPer:1 means advancing a claim rewrites it at a
HIGHER sequence and `confirmSourceAckAndRecord` does so with no owner scoping, so a
claim of the discarding generation can be moved above it. **A latency residual is stated
and accepted here**: sustained movement of the assignment stream — a single write inside
every verification interval is enough, the writers need not outpace the reader —
postpones readiness indefinitely, delaying the physical cleanup and retaining the
recovery state. No MQTT client observes an error for it, which is why it is admissible.
The bound applies to the recovery pass's charged walk only; the uncharged callers keep
their behaviour, and the pre-existing unbounded orphan scan on the same goroutine means
this does NOT establish that the maintenance goroutine as a whole cannot hang.

A SECOND and more serious dependency is stated here rather than accepted as a residual:
the walk's completeness proof assumes the closed generation admits no fresh undiscarded
claim, and it can. `beginQ2AffOp` admits a shared QoS 2 move against LOCAL session
state and the claim CAS never contends with the durable closure, so a mover paused before
that CAS can install one after the final verification read. This is NOT admissible as a
residual, because it has not been shown to be harmless — a late undiscarded claim
disproves readiness, and while no redistribution witness has been established, neither has
harmless accumulation. It is open work, filed as
[issue #109](https://github.com/nberlee/mqtt-nats-broker/issues/109) **in
chapter P**, and it makes the
recovery pass a NON-SHIPPING CHECKPOINT whose readiness claim is conditional on that fence
existing. A SECOND and independent dependency stands beside it: the walk has no
authoritative completeness evidence, because a `STREAM.INFO` samples its state and its
leader name SEPARATELY, and because a failed store read is indistinguishable from an empty
suffix — the pinned server maps every error from the store-load calls to
`JSNoMessageFoundErr`. The walk now WITHHOLDS on that response rather than reading it as
an end. The two dependencies are of different kinds.
[issue #109](https://github.com/nberlee/mqtt-nats-broker/issues/109) is open
work in chapter P. [issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110)
is an upstream data-layer defect tracked as nats-server#8632
(`docs/known-upstream-issues.md`): not a residual or blocker this repository carries, and
not an alpha prerequisite under the boundary ruling, but it is NOT confined to this affine
walk; the supported path runs suffix enumerations it reaches too ("The storage this design
keeps in `$MQTT.inflight.`" below names them). For this walk, together they mean what is
demonstrated is execution over the exercised fixture populations, not affine recovery.

A generation whose duties are all terminal is retired: its completion
certificate is written and confirmed first, and only then is its root deleted.

The release gate's third fact asks whether the generation is REACHABLE — a root standing
at the address its own closure records, inside its shard's high-water — not whether that
root's sweep is unfinished. A finished sweep is not a retirement, and the gate does not
make one goroutine's liveness into its safety condition.

**What is transferred, and what is not.** Cleanup ownership is per TARGET, and the
selector is the
closure's own immutable discard disposition. A DISCARDING closure enrols its affine QoS 2
consumer
and that consumer's deletion becomes the recovery pass's; a closure that preserves the
session's
obligations enrols none, and its affine consumer stays the teardown's to delete exactly as
today.
The SHARED group durables are not resources of the authority at all: their release is the
shared-group lifecycle's — a group record arbitrating each logical group's physical
incarnation and holder count, a per-generation acquisition ledger the teardown SEALS before
it releases what the ledger lists, and a closing gate that withholds the record's release
until the sealed ledger is empty (`docs/ARCHITECTURE.md`, "A group durable is held by
arbitration, not counted by a scan").

**Shared release is delivered by that lifecycle rather than by this recovery pass, and
full P3 is not met.** A group durable is held by several sessions, so a name-based delete
racing a join needed a holder-set mapping plus physical-incarnation naming — one mechanism,
and a change to the production shared-subscription lifecycle in its own right, which is
what landed: the crash-left half of a shared release is recovered by the adopted teardown
(seal, release, gate) and by the orphan sweep's verdict and retirement passes, from records
they read, never from an enumeration's exhaustion. The affine recovery EXECUTOR is
demonstrated only CONDITIONALLY — on an admission closure accounting for every previously
admitted producer
([issue #109](https://github.com/nberlee/mqtt-nats-broker/issues/109), which
does not exist yet) and on authoritative enumeration
completeness
([issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110), which
awaits the upstream correction) — and full P3 remains unproved.

**Nothing in this section blocks cutover step 2.** The converted broker handles a reported
failure, an ambiguity, a concurrent change and a GENUINE absence by its own contract (a
genuine absence never establishes completion); a false absence or a false end supplied by
the store is the upstream defect's (`docs/known-upstream-issues.md`), and the broker does
not compensate for it. The affine executor's two conditions block only the EXPERIMENTAL
claim: session-affine shared-subscription QoS 2 is not an alpha release feature, and
[issue #109](https://github.com/nberlee/mqtt-nats-broker/issues/109) and
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)'s affine completion
work are in `docs/ROADMAP.md`'s chapter P. Full P3 stays unproved either way, and
relocation completes nothing.

#### Three populations this change left unresolved (one since closed), none client-visible

Stated together because each is an accumulation rather than a lost message.

**1. Roots that never retire — CLOSED on 2026-09-22.** A shared group durable is no longer
enrolled into a closure, so no root carries an unresolved shared cleanup duty; the affine
populations below still stand.

**2. A delayed affine create that lands after certification.** The readiness assertion
does not
prevent a JetStream create already in flight: a creator that read it as absent and then
paused can
still land afterwards. What that leaves is consumer state, possibly with retained copies,
for an
ENDED affine generation — and nothing reaps it, because
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) course E deliberately
removed the
only route that could. It is the same accumulation that residual already accepts, reached
through
a narrower window.

Its acceptance does NOT follow from being already documented, nor from "it loses no
message".
Incorrect delivery, lost completion evidence and premature identifier or capacity release
would
each violate the rule that a residual is admissible only where no MQTT client experiences
incorrect behaviour, and those remain the obligations of the existing delivery and discard
protections and of
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)'s proof
custody. **A recreated consumer supplies no serving
authority and
no completion evidence.** The certificate and the seal certify THIS authorized cleanup
duty;
neither asserts that no consumer can ever exist at that name again, and no decision may
reinterpret
them that way.

**3. A creation over a CLOSED predecessor, which is PRE-EXISTING.** A generation closes
without
discard, a creation is reserved over it, the metadata write replaces the standing session
record,
and the broker dies before any teardown — leaving that generation's affine consumer with
nothing
naming it. The outcome is identical without this change: the trace writes a closure there
too, what it
does
not do is transfer the target, and nothing reaps an affine consumer either way. This
change
neither creates the window nor widens it, and no certificate is written about that target.

#### The behaviour the mechanism introduces

Stated now because it is a deliberate, permanent consequence of the design rather than a
defect to be removed later:

**A displaced connection may receive a late packet, and it may be that exchange's FIRST
transmission.** Bytes handed to a transport are beyond any durable arbitration. An action
acquired before a retirement is explicitly permitted to execute afterwards, on its original
connection with its original packet-identifier binding, because the alternative — treating
a
retirement as though it stopped a remote process's socket — is the false claim behind
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)'s original
defect. The broker does not describe this as a duplicate: it may be a first
transmission, and a conforming client applies the ordinary QoS 1/2 rules to it.

A connection is treated as unable to emit only on a positive closure certificate, which only
the process owning that connection can produce. A timeout is not closure, and neither is
failing to observe another broker. Where no certificate is obtainable the obligation stays
outstanding — a leak, accepted deliberately against the alternative of destroying a live
exchange. The leak is tied to the GENERATION: an outstanding obligation holds its identifier
(through its exchange's identifier exclusivity) and its Receive Maximum charge (counted over
the generation's exchanges) until its generation is discarded, which is
[issue #108](https://github.com/nberlee/mqtt-nats-broker/issues/108)'s accepted
cost. A same-generation resume preserves the generation, so a resumed connection DOES carry
that identifier and that charge; a clean start or an expiry discards the generation, and the
fresh one carries neither. Since
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 8c a
persisted certificate of the holder's connection
ends the leak earlier ("A closure certificate outlives its process").

**Storage is reclaimed with its scope, not by its readers' silence.** Transition outcomes,
generation closures and the other classes listed in "The storage this design keeps in
`$MQTT.inflight.`" below are never deleted while their scope lives, because no proof exists
that every delayed caller has stopped referring to one; they are purged when their
generation or lifecycle retires
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)). What a generation
that keeps serving accumulates until then is stated below.

**A later acceptance supersedes a pending one, and sustained competition has no starvation
guarantee.** An acceptance over a client whose previous acceptance has not bound yet
installs its own pending acceptance in the same authority CAS, so the earlier CONNECT's
bind loses and it refuses before CONNACK. The earlier CONNECT may be alive and about to
bind; it loses the race and is told so. This is deliberate: the alternative is waiting on
a pending acceptance whose CONNECT may have died, which the authority cannot tell from a
slow one. The winner is decided by the authority CAS and never by elapsed time. Nothing
bounds a client that reconnects repeatedly against a peer doing the same, so under
sustained competition a given acceptance has no guarantee of eventually serving.

Termination is likewise conditional on the STORE ANSWERING. Every step here is a positive
record — a create-only slot taken, a verdict read back — and a read or a write that neither
succeeds nor definitely fails leaves the acceptance UNRESOLVED, which is the honest answer
and not a decision. Such an acceptance refuses the CONNECT rather than guessing, and the client
retries; so an individual CONNECT terminates with a definite answer only while the session
store is answering, and no timeout is substituted for one that is not.

#### The storage this design keeps in `$MQTT.inflight.`

**What is kept, and until when.** The
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) classes in
`$MQTT.inflight.` that carry a generation (closures, generation-scoped outcomes, closure
and completion certificates, readiness, resources, exchanges, actions, generation ledgers
and duty entries) are kept until that generation retires, except the exchanges and duty
entries a live generation retires behind its inventory floor (above).
The per-client authority and the lifecycle-scoped outcomes are kept until the client's
lifecycle retires. Generation and lifecycle retirement purge them below a recorded bound
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133);
`docs/ARCHITECTURE.md`, "Lifecycles and generations"). Before that, the only
`$MQTT.inflight.` deletes are exact-sequence deletes of registers, unsent markers,
retained `rel` records, retained material, recovery roots (after their completion
certificate) and a discarded obligation's register and `rel`.

**What is kept for the recovery epoch.** Name ownership (`own`, one record per physical
consumer name ever claimed), the lifecycle registry shards, the directory shards and the
shared group records (`grp`, one per group ever joined) are keyed by a name or a shard
rather than by a client, so no retirement reaches them. `own` and `grp` therefore grow
with the population of names and groups the account has ever used, not with its live
population, and no fixed bound is claimed for them.

**What a serving generation accumulates.** A generation that keeps serving (a persistent
session resumed again and again) is not retired, so it keeps, until it is: an outcome per
transition, contention losers included; a closure certificate per connection that
attempted an acquisition; an action per acquisition; its resource history; its
outstanding exchanges, duties and retained material under the existing rules; and the
authority's and the ledgers' current state. Its lifecycle keeps its Will anchors (below).
This is accumulated, not a ceiling: no fixed bound is claimed for it.

- **Per accepted CONNECT,** the acceptance batch and the bind each make one authority
  write and leave one lifecycle-scoped outcome; a teardown adds its claim batch's closing
  members and outcome, and the release's outcome. They are reclaimed with
  their scopes. A CONNECT whose acceptance landed and then failed leaves a pending
  acceptance, which the lifecycle sweep abandons.
- **Per admitted obligation,** its exchange, an outcome per transition (the admission and
  each later advance) and its dependency records (its duty entry and resource edges),
  written in the register's own admission batch and so adjacent to it in sequence.

**A delayed close certificate can outlive its generation's purge.** Connection-close
certificates are written create-only without advancing the authority. A delayed certifier
can publish after its generation's or lifecycle's purge bound, leaving a certificate that
the completed purge does not reclaim. The certificate cannot revive retired work or clear
another generation's tokens. At most one record remains per delayed acquiring connection;
this is not a fixed bound on accumulated records. A subsequent lifecycle retirement of the
same client reclaims it if its purge bound covers the write. Without such a retirement,
the record can remain indefinitely. Missing or unusable certificates still grant no
clearance.

**MAXMSGSPER-REVIVAL** (evicted-version revival; "A limit-evicted in-flight register can
revive on a crash recovery" below). Occupancy: the stream is non-empty for an account from
its first accepted CONNECT, so whole-stream emptiness is no longer an escape for any
account, single-session accounts included. Purged records are exposed too: a record a
generation's or a lifecycle's retirement purges after it was rewritten under
`MaxMsgsPer: 1` (an authority, a ledger, the session record) meets the defect's shape, and
for the session record the restore deletes such a revived record of a noncurrent
generation at its exact sequence and reads again (see "Session teardown" below). A
register is revival-ELIGIBLE only once an
obligation was admitted AND its subject meets the defect's conditions: rewritten under
`MaxMsgsPer: 1` (the acknowledgement advance), its survivor explicitly deleted (terminal
cleanup), and a recovery that revives (a crash, an unclean shutdown or a stale or missing
`index.db`; the clean-shutdown witness of 2026-09-24 reproduced it too, and no index or
rebuild cause is inferred from that witness). The permanent neighbours remove whole-stream
emptiness as an escape; they do not establish that any of them shares the register's
storage block, and no universal revival is claimed.

**[issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110)** (false
enumeration exhaustion; a failed read reads as the suffix's end). The
SUFFIX enumerations (`loadNextMsgFromSeq` over a subject filter) the supported path runs:

- `scanPubRelRecordsCharged` (`unsub_drain.go:3227`, on `$MQTT_out`), reached by a
  resume's register recovery (`recoverInflightRegistersOnce`,
  `inflight_register.go:9356`), the owed-PUBREL lookup (`findOwedPubRelRecord`,
  `pubrel_action.go:1596`), the overflow walk of terminal PUBREL disposal
  (`disposeTerminalPubRelRecordsWalked`) and the drain PUBREL recovery
  (`recoverDrainPubRels`, `unsub_drain.go:3311`);
- the PUBREL record index terminal disposal reads (`pubrel_index.go`, on `$MQTT_out`): its
  suffix walk is the same enumeration and can leave a silently skipped record behind its
  cursor, and its point read of a candidate (first for an affine or refused record, after
  a failed delete for an ordinary one) prunes a record a failed read answered as "no
  message". Either persists until the index is rebuilt (past its cap) or its generation
  ends; neither event is guaranteed, and neither restores a slot already deleted;
- the account sweeps over `$MQTT_sess` (`sweepSessionExpiries`,
  `sweepOrphanedConsumersBefore`, `buildSessionRefs`, `adoptAbandonedTeardowns` and
  `sweepAcqReleaseVerdicts`), through `walkSessionRecords` (`sess_record_walk.go`): its
  suffix enumeration above the subject listing's watermark, and the whole-stream one past
  a listing of more than one page. Its loads of the listed subjects take "no message" as a
  record deleted since the listing, so there a failed read skips that one record
  ([issue #179](https://github.com/nberlee/mqtt-nats-broker/issues/179));
- `collectInboundQoS2Candidates` (`orphan_qos2_sweep.go`, `$MQTT_qos2in`),
  `collectInflightCandidates` (`orphan_qos2_sweep.go`, `$MQTT.inflight.`),
  and `scanWillOutbox` (`will_outbox.go`, `$MQTT_willq`).

`sweepSharedGroupRetirements` (`$MQTT.shared.`) is no longer a suffix enumeration
(2026-11-09): it lists the group records by subject (`streamSubjectsComplete`), defers the
whole pass when the listing is incomplete, and loads each listed record by subject, so a
failed point read skips that group, whose retiring entry waits for the next pass.

The affine walks (`qos2_shared_affine.go:3820`, `:4008`, and the affine PUBREL proofs at
`sess_teardown.go:833`) are chapter P's. The duty traversal is NOT a suffix enumeration: it
reads the named ordinals 1..high-water at exact addresses in bounded batches
(`traverseGenerationInventory`), so its exposure is
[issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111)'s. The
subject listings read through
the stream-info API (`streamSubjectsComplete`, `enumerateInflightSubjects`) are a different
enumeration API: whether
[issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110)'s false
exhaustion reaches them is not established, and they
are not claimed covered by this list.

**[issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111)** (false
point-read absence). The CONNECT ownership reads: the authority read
(`loadOutboundAuthority`, where "no message" classifies the authority ABSENT and the
acceptance then composes a creation) and the registry shard a creation reads (an absent
shard is an empty allocator); the generation-standing reads (`mqttGenStanding`), where an
absent authority defers to the registry; and the record loads that classify "no message"
as absent,
among them the transition outcome, the generation closure, the generation ledger (an absent
ledger is an empty inventory), the duty traversal's entries (a missing entry is held
UNCERTAIN, fail-closed), exchanges, resources, name ownership and closure certificates.

**[issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112)** (a
create-only compare-and-swap admitted where the server could not look the subject up; at the
pinned v2.15.4 an occupant still in the store's per-subject state is found even when its
record cannot be read, and a per-subject lookup that fails still reads as an empty subject).
The
create-only writes: every transition outcome (and the ABORTED verdict that competes for
the same subject), each closure, a creation's authority and a
shard's first registry record, a reopen's session record, the first name-ownership claim
at revision 1, and each closure certificate.

The broker adds no compensation: each defect closes with its upstream correction and a
reviewed pin bump (`docs/known-upstream-issues.md`).

### The source consumer's lifecycle (#107 7c-lc): what it costs and what it does not cover

- **The supported-configuration boundary for consumer inactivity.** A depended-on source
  or PUBREL consumer must be deleted by NOBODY while an obligation needs it, JetStream
  included. The broker creates these consumers with no inactivity threshold and its
  admission refuses a consumer whose effective configuration carries one, or whose stream
  imposes one; but that check is a snapshot, not a fence. An administrator who imposes an
  inactivity limit on `$MQTT_msgs` or `$MQTT_out`, or updates one of these consumers to
  carry one, AFTER an obligation was admitted against it can still have JetStream reap it
  under that obligation. Running both streams and their consumers without inactivity
  limits for their whole lifetime — provisioning, readiness, admission and dependence — is
  a deployment requirement; this rests on the existing live configuration-drift residual
  and does not eliminate it. The same boundary covers deleting one of these broker-owned
  consumers by hand: the PUBREL consumer is recreated only by an enrolled re-materialisation
  continuation or the next resume
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7f),
  never by detecting the deletion. The QoS 1 fast path
  ([issue #244](https://github.com/nberlee/mqtt-nats-broker/issues/244)) samples the
  same condition once per consumer per connection, before that consumer's first fresh
  fast allocation, rather than per delivery, so a limit imposed after the sample can
  reach even the next delivery. A fast-path delivery writes no dependency: its consumer
  is held by the session's in-memory record of it (a fast allocation, a Fast Hold or a
  settlement still confirming), and a retirement waits for those, but after a restart a
  Fast Hold, whose checkpoint entry names no source, no longer retains the consumer. A
  consumer whose limit was read delivers nothing fresh while the limit stands (its offers
  are withheld, as durable admission refused them before format 3); once the limit is
  lifted, its next AckWait re-offer finds it Safe and delivers on the fast path.
- **Offline retention cost.** Plain QoS 1/2 consumers no longer expire through JetStream
  inactivity while their session is offline: a consumer lives until a route disposes of it
  and nothing holds it, or until its session ends. A session that subscribes and goes away
  keeps its consumers (and the interest they retain on `$MQTT_msgs`) until its Session
  Expiry Interval ends it. This is the deliberate cost of never deleting a consumer an
  obligation may still need.
- **A cancelled transmitted obligation retains its source consumer.** A downgrade or a
  refused drain purges a started delivery's in-flight entry and cancels its register
  WITHOUT unsent evidence (it was transmitted), so its exchange stays at Publish until the
  generation is discarded —
  [issue #108](https://github.com/nberlee/mqtt-nats-broker/issues/108)'s
  accepted cost — and its hold now retains the source
  consumer for as long. The client-visible outcome is unchanged from before (the started
  delivery is not redelivered; a client that acknowledges the copy it holds ends it, and
  the consumer is then retired); the added cost is the retained consumer. Not
  client-visible.
- **A cancelled, never-transmitted obligation can retain its source consumer too
  ([issue #207](https://github.com/nberlee/mqtt-nats-broker/issues/207)).** When a packet
  cancels an allocation whose admission write is still in flight and its cancellation
  tombstone replaces the landed register after the admission read the register's sequence
  back, the admission's confirmation hands the register to the gated door again at its new
  sequence, which withdraws the exchange on its standing unsent marker and deletes the
  register (`docs/ARCHITECTURE.md`, "A cancelled allocation's own tombstone can move the
  register after the read-back"). That second pass is bounded and can fail: the authority
  read that admits it can be unreadable, or both of its withdrawal attempts can lose to
  other authority commits of the same session. Until a recovery withdrawal succeeds or the
  generation is discarded, the exchange stays at Publish, its hold keeps the downgraded
  subscription's source consumer (the retirement is withheld) and it keeps its Receive
  Maximum charge, which at a small Receive Maximum withholds new QoS 1/2 deliveries; an
  accepted resume attempts the withdrawal while the marker stands. A withdrawal whose
  landing is unknown is retried by the custody dispatcher as on every other route. Nothing
  is sent for the cancelled exchange itself.

  An admission that cannot settle a cancelled allocation's write queues that retry itself
  ([issue #249](https://github.com/nberlee/mqtt-nats-broker/issues/249)). The allocation is
  cancelled while its write is in flight (its cancelled reservation stands, or a drain's
  staging left only its void verdict), and the admission gives up without reading its
  register back: a multi-delivery batch whose write landed but whose item's read-back and
  re-reads fail (up to three, fewer once the delivery callback has ended), or whose write
  cannot be resolved at all; a single admission that gives up at any point after its
  first write, whether its attempts and reads fail until its budget is spent or its
  delivery callback ends, its next attempt is refused at a spent receipt budget, or its
  re-read finds a slot it may not take (an undecodable register, another occupant, a
  terminal register it could not release, a replacement withheld over an unreadable
  marker). The allocation keeps
  its void verdict, register, marker and exchange are left untouched, and when an attempt
  that installs an unsent marker under the allocation's own lineage has committed or is
  still unsettled, a withdrawal is queued for the custody dispatcher under the admitting
  connection's licence while the session is connected. The dispatcher settles such an
  attempt before it withdraws anything, so a write that lands late is withdrawn rather than
  stranded. A landed withdrawal ends the exchange and releases the source-consumer edge,
  and the custody ledger drops the charge once it observes the ending; a staged verdict's
  parked reservation still counts toward Receive Maximum until the verdict is saved, and
  the tombstone, the marker and the identifier's exclusion are left to recovery. The
  dispatcher retires the retry only when it has evidence that this connection no longer
  owes the withdrawal, and keeps it when the evidence remains inconclusive, subject to the
  store's false no-message answer described in
  [issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111) above; once it
  retires (another tenure serves, or another allocation's marker or register stands), the
  exchange waits for recovery as above. The retry is in memory: after
  a crash before it lands, a saved verdict or a landed tombstone lets recovery attempt the
  withdrawal while this allocation's unsent marker stands, but a verdict that was only
  staged can be lost with it, and recovery may then restore the register as an ordinary
  delivery and send it.
- **In a generation that still serves, an unfinished retirement waits for the next accepted
  resume ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)
  7f).** The retirement owner is the session's; it stops when the session
  object is no longer resident (a takeover, a restart, a refused CONNECT). A consumer of a
  still-serving generation whose decision stands but whose retirement did not finish, and
  one whose route crashed or lost its entitlement before its decision was recorded, are
  settled by the generation's next accepted tenure; if the client never resumes, the
  session's expiry discards the generation and the recovery executor finishes it (7d).
  Until then they stand — consumed storage, never a deletion under an obligation. A decided
  consumer already CLEANUP_COMPLETE whose duties are still open is left to the discard's
  census: the consumer is gone, and resolving them at every resume would cost a ledger walk
  per resource.
- **The settlement's cost is per resume and grows with the generation's subscription
  history.** Each accepted resume lists the generation's resource subjects (one stream-info
  request per page) and reads every resource record once; resource records are never
  physically deleted
  ([issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114) reclaims
  exchanges and duties, not resources), so the walk
  covers every consumer the generation ever
  provisioned. It runs in the background after the CONNACK and retries an incomplete visit
  with capped backoff while the session stays resident.
- **A held unnamed source waits on its holds.** A settled consumer still held by an
  obligation stuck at `Publish` (the shared delivery another member consumed while its
  member was away) is decided but not retired until that obligation ends; with the stuck
  exchange, it stays for the generation's life.
- **A late CREATE after a retirement** — a queued create landing once the name is RETIRED
  — leaves an orphan the plain orphan sweep reclaims on a later pass that gets a paced
  delete slot, which a persistently failing delete ahead of it can withhold without bound
  (below, "Background consumer deletes are paced"); nothing can depend on it. It consumes
  storage until then; it is not promised to exist only briefly.

### A discarded generation's retirement (issue #107 7d) — residuals

- **Cleanup after a teardown is eventual, not prompt by promise.** The teardown kicks
  its generation's recovery root at once, and a bounded worker visits it (32 charged
  visits per kick, a bounded set whose overflow is dropped; the first visit waits behind
  any earlier root's wait for a paced delete slot, without a time bound ([issue
  #212](https://github.com/nberlee/mqtt-nats-broker/issues/212)); while the client has a
  foreground authority operation announced, a visit its coordinator refuses is uncharged
  and retried behind a backoff, while a closure or root read that fails before that
  check is charged and can exhaust the allowance). A kick whose 32 charged visits end
  without Gone retries its root behind a backoff of 1 minute doubling to 15 minutes, for
  as long as the broker runs: at most 32 charged visits per 15 minutes once the backoff
  has grown. A fresh kick (a reconnect, a later acceptance) of a root WAITING for its
  retry makes it due at once with a fresh allowance of 32; one that lands while the root
  is mid-allowance adds nothing. A retry being visited holds its slot and the worker as
  any kicked root does. What the drive does not hold (a root dropped or evicted at its
  cap, or not kicked since the broker started) is the periodic pass's, which promises
  eventual visitation and no latency bound. That pass reaches a root only after two
  waits: its shard's turn (a broker opens at most 8 of the 64 shards per sweep tick,
  from shard 0 after a start, so shard 46 opens no earlier than the sixth tick, about 90
  minutes at the default interval), and then one opening per up to 16 ordinals between
  the shard's position and the root, retired ordinals included; scanning a shard's
  cycle, ordinals 1 through its captured horizon, takes at least `ceil(Horizon / 16)`
  openings plus the one that wraps it (`docs/ARCHITECTURE.md`, "What reaching a root
  costs the pass"). A kick whose charged visits end without Gone is reported at Warn on
  the first exhaustion of an admission (later ones at Debug), and a few named stalls (a
  refused periodic visit, a withheld duty, owed work recovery does not perform, dropped
  kicks) at Debug. These diagnostics are not exhaustive, and some stalls stay silent
  ([issue #211](https://github.com/nberlee/mqtt-nats-broker/issues/211); see "What the
  drive and the pass report" in `docs/ARCHITECTURE.md`). A stopping broker's prompt
  drive can end with work outstanding (a session that ends with the shutdown is torn
  down while the server stops). Each landed acceptance of the client is another bounded
  opportunity, not a guarantee: it kicks every outstanding generation's root ([issue
  #209](https://github.com/nberlee/mqtt-nats-broker/issues/209)). A client that never
  returns, a full kick set (a fresh kick dropped, or a waiting retry evicted for one),
  continuous foreground work, a successor that dies before enqueueing, a Clean Start
  whose acceptance could not be resolved (its CONNECT refused; the predecessor it may
  have discarded waits for a later landed acceptance, while the generations already
  outstanding are still kicked), or a closed lifecycle already holding 32 outstanding
  generations (its reopen would need a 33rd slot and is refused before any kick) all
  leave the generation to the periodic pass. An acceptance by an older broker of the
  same format kicks at most a Clean Start handoff's immediate predecessor; the periodic
  pass covers the other outstanding generations and whatever that kick leaves
  unfinished. Until then a torn-down session's source and PUBREL consumers stand,
  retaining their streams' interest-retained traffic. Not client-visible: nothing
  delivers from them.
- **Background consumer deletes are paced, and consumer creates can still time out while a
  backlog drains ([issue #212](https://github.com/nberlee/mqtt-nats-broker/issues/212)).**
  A broker issues one background consumer delete at a time (this executor's
  cleanups, the retirement owner's, the orphan sweeps'), each at least 3 s after the
  previous one returned (`docs/ARCHITECTURE.md`, "Background consumer deletes are paced").
  A backlog therefore retires slowly: 127 deletes on one broker take at least 6 min 18 s,
  and a delete left unanswered holds the slot for its effective JetStream API request
  timeout (5 s by default), followed by the spacing. Until then each superseded consumer
  keeps its stream's interest-retained traffic; nothing delivers from it. **A sweep-only
  orphan can be starved without bound**: a consumer a queued create resurrected under a
  retired name after its cleanup completed has no duty, only the sweeps, and each sweep
  tries each candidate once without waiting. While another paced delete keeps failing
  ahead of it on every sweep (each failure is warned), the orphan is skipped every time
  and keeps its interest-retained traffic indefinitely; fair selection across and within
  the sweeps is not built. The bound covers when this broker issues its requests, not when
  they reach JetStream or how long the cluster takes to apply them; a peer broker's
  deletes and every foreground delete (a teardown's direct deletes, where nothing was
  admitted through the authority, a shared incarnation's retirement, a SUBSCRIBE
  rollback's affine unwind) are unpaced; a plain SUBSCRIBE rollback's source consumer goes
  through the paced retirement owner. In an owner trial on the store where #212 was seen
  (2026-12-08, 152 superseded consumers draining during a rolling update), the owner saw
  one consumer create time out during the paced rollout against many during the unpaced
  one; deletes ran at about one per 3 s across the whole cluster, and the backlog took
  about 16 minutes to drain. 3 s is the value that trial ran with, not a bound derived
  from the store.
- **The root's retirement deletes consumers and the obligation's `rel` and register; the
  [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) records go with the
  generation's own retirement.** Exchanges, duties, resources and closures of a discarded
  generation stay in `$MQTT.inflight.` until its generation retirement purges them
  ([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)), which waits for
  the root to retire and the teardown release to land, and runs from the recovery visit
  or the next lifecycle sweep
  ([issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114)'s
  live-generation reclamation does not reach them).
- **A discarding generation's named consumer that no resource names is left standing and
  reported**, never deleted on the strength of a missing record. Production claims every
  name before its CREATE, so this is a shape it does not write.

### Retained delivery through the manifest (issue #107 7c) — residuals and dispositions

Tracked in [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107).

A retained QoS 1/2 delivery is an admitted exchange with its own copy since 7c
(`docs/ARCHITECTURE.md`, "Retained delivery through the manifest"). What that still
leaves:

- **The dispositions, enumerated.** A landed admission is EMITTED, in order, while its
  entitlement and its subscription remain valid and it is still eligible for transmission.
  Otherwise: the subscription departs (UNSUBSCRIBE, its connection's close, a takeover) ->
  withdrawn unsent; no longer fits the resumed connection's Maximum Packet Size, or its
  topic is no longer authorized -> withdrawn unsent when proven unsent, ABANDONED (the
  retained arm of the abandonment fact, reason `packet-too-large` or `acl-deny`) when
  possibly sent. Spec5 [3.1.2.11.4] directs a packet that does not fit to be discarded "as
  if it had completed sending"; the abandonment releases the charge and holds the
  identifier until a valid completion or the generation's discard, exactly as an ordinary
  abandoned delivery (the deviation stated for the ordinary arm applies).
- **A snapshot whose materialization or admission definitively fails is SKIPPED** (the
  loss disposition): every attempt proven never landed, the identifier collisions
  exhausted, or the copy closed before it was admitted. That subscription does not receive
  that retained message; the allocation is released on proof, and the copy is closed and
  reclaimed.
- **The SUBACK precedes the reservation.** The replay is executed after the SUBACK, so a
  crash between the two loses the replay of a subscription that stands: retained messages
  are sent at SUBSCRIBE, and the resume restores admitted exchanges only.
- **QoS 1/2 live deliveries may overtake the retained replay at SUBSCRIBE.** The gate covers
  the subscription's raw QoS 0 path only; a live QoS 1/2 delivery rides the durable consumer
  and can arrive before that subscription's retained frames. This is the SUBSCRIBE-time
  replay only: on a resume, the owed retained retransmissions are re-sent before the restore
  verdict lets any live delivery out (docs/ARCHITECTURE.md, "The restore gate"). A live
  QoS 0 delivery waits on the gate; its memory is bounded by the NATS pending limits,
  beyond which the client library drops QoS 0 messages, and a departure drops the waiting
  ones.
- **The SUBSCRIBE-time replay has no arrival bound.** A session's replay is serial, and each
  QoS 1/2 item undergoes durable materialization and admission before it is sent, several
  JetStream writes on the client's authority record. The replay yields to the client's
  foreground operations and competes with the session's own retained reclaimer, and a step
  that loses that record is re-run after a growing backoff. On slow storage a client's
  fixed wait can therefore end before the last retained message arrives: Paho
  `test_subscribe_options` (1 s) fails that way on a JetStream store on NFS with
  `sync_interval: always`. The failures classified in
  [issue #156](https://github.com/nberlee/mqtt-nats-broker/issues/156) were late arrivals;
  the existing SKIP and SUBACK-before-reservation loss dispositions still apply.
- **An obligation this connection cannot settle closes the connection**. A
  retained PUBLISH or PUBREL that cannot be acquired, bound or written, a withdrawal whose
  register delete is refused, a PUBREL entry whose installation is refused, and a replay
  whose authorization verdict is INDETERMINATE are each re-attempted with backoff while
  the connection serves; after eight attempts the connection is closed so the reconnect's
  resume replays the exchange from its records. Authorization recovering while the
  connection stays open delivers the replay there. A restored retained PUBLISH on a resume
  is re-attempted before the connection releases any live delivery, so the connection does
  not serve meanwhile: its live deliveries and the CONNECT wait up to the budget's backoff
  (about 6.4 s), and an exhausted budget closes it before any of them goes out. A PUBREC
  whose advance is not recorded closes the connection as an ordinary one does. An
  admission that LANDED but whose register cannot be read back to promote the allocation
  is treated the same way — never as an unadmitted copy — and so is a materialization step
  whose attempt could not be settled, whose copy the next CONNECT's discovery reclaims. An
  abandonment decision that cannot stand within the budget closes its connection too. A
  connection is therefore closed for a sustained store fault, not only for a protocol
  violation.
- **A copy's reclamation is retried, not dropped, on a store failure** while its session
  object is resident; a store that keeps refusing keeps a capped retry running per copy
  for the session's life.
- **A retained exchange whose records the store positively answers as unusable is
  QUARANTINED, unowned** — the one exception to the ownership guarantee. When
  answered reads establish one of the enumerated unusable or contradictory conditions (in
  `docs/ARCHITECTURE.md`, "One exit door"), or the register's own shape is refused, the
  resume may succeed with that exchange owned by nothing and with no delivery progress on
  that connection. Its identifier stays unavailable, and the quarantine gives no authority
  to dispose of its records or material. A later resume classifies it again: evidence that
  was corrected restores it, unchanged corruption withholds it indefinitely. This is a
  fail-closed residual for a data-layer fault, not a settlement or a repair. Unanswered
  reads and refused restorations still refuse the resume.
- **Contradiction detection is not integrity protection**. The broker refuses
  the contradictions its shared consistency checks and the copy's admission address
  establish — at recovery, at the copy's close and at the acknowledgement advance — and
  quarantine grants no authority to act; an explicit generation discard remains
  independent authority. It does not protect against arbitrary rewriting or misreporting by
  the store: mutually consistent forged records, concealed records, and corruption
  introduced outside the supported concurrency model may evade detection.
- **A resume that cannot read a retained exchange is refused**, before CONNACK, rather than
  accepted with that exchange withheld: a failed read of its exchange, copy, chunks, marker
  or canonical PUBREL — first read or consistency re-read — refuses the CONNECT, and so does
  any walk that succeeds without installing anything — its passes exhausted, or a failed
  enumeration, register batch, marker or PUBREL scan withholding the identifier space —
  while its inventory cannot rule a retained exchange out; the client's
  reconnect classifies again. A sustained store fault, or a retained exchange that keeps
  moving under every pass, therefore keeps such a client from resuming at all.
- **Unfinished material without a CONNECT or a closure**: a crash
  can leave the session's single active retained materialization unfinished; without
  another CONNECT or generation closure its material can remain indefinitely; CONNECT
  discovers prior material and schedules reclamation; closure exposes it to recovery.
  Cleanup backlog and repeated reconnect/crash cycles have no fixed total-storage bound.
- **On a Discard, 7c reclaims the MATERIAL only.** The exchange's own records — its
  register, its canonical PUBREL and its exchange duty — are the recovery executor's discard
  census's since 7d: the `rel` is deleted first, then the register, and only then may the
  generation certify past the exchange.
- **The close's producer arm is a trusted-caller obligation.** Within the producing tenure
  the write boundary cannot tell the producer's own disposition from another caller of
  this broker composing from the same standing authority; only the producer's workers
  close an unadmitted copy under that arm.
- **Foreground priority is bounded, not total.** A foreground authority operation on this
  broker (the SUBSCRIBE name claims, the PUBREC, PUBACK and PUBCOMP advances, the delivery
  admission and acquisition) loses at most its announcement's ALLOWANCE of attempts to
  this broker's background writes: one per background actor of the same client
  registered when it announced, which counts the session workers of every session object
  of the client and every recovery visit of its roots, so a reused client identifier's
  claim is covered against the previous object's workers and the previous generation's
  recovery alike. Its budget is derived from that allowance and is never smaller than
  before. Contention from writers outside the handshake can still exhaust it and, for a
  SUBSCRIBE claim, refuse the subscription: another broker, the adopted teardown's
  completion (the one recovery exclusion), background writes made without an admission
  (the retained PUBREL action drain's completion, the denied delivery's disposal timer
  step, `abandonOwnProposal`'s settlement, record-driven expiry's clear, the custody
  dispatcher's units other than the floor unit), foreground operations of the same client
  contending with each other, and store failures; the spacing adds 70-175 ms in that case
  and bounds no latency. Background work waits, and recovery of the client's roots is
  refused, while any foreground operation of that client is announced, so continuous
  foreground traffic on one client delays its background work and the cleanup of its
  previous generations without bound, and a foreground operation that never returns keeps
  them waiting. A refused root of a discarded generation is retried by the prompt drive
  behind a 50 ms to 1 s backoff, uncharged; one of a non-discarded generation waits for
  the periodic pass's next cycle. Nothing is delayed for any other client.
- **The other bounded re-attempt loops are unchanged.** Sixteen further loops
  re-attempt an authority or register write with `mqttInflightStoreAttempts` (3) and no
  spacing; each is classified, with its disposition, in `bounded_reattempt_census_test.go`
  ([issue #116](https://github.com/nberlee/mqtt-nats-broker/issues/116)).

### A limit-evicted in-flight register can revive on a crash recovery — UPSTREAM DEFECT

**This is a defect in the data layer, not in this broker** (tracked in
`docs/known-upstream-issues.md`, MAXMSGSPER-REVIVAL). By the boundary ruling
(`docs/known-upstream-issues.md`) a store that misreports its own contents is
never this broker's issue. The limitation below is real and current; it is recorded so
the behaviour is not mistaken for a broker guarantee, and it closes when upstream corrects
it and the pin moves. It is not yet filed as its own issue — the tracking artifact is the
closed, deferred PR
[nats-io/nats-server#8506](https://github.com/nats-io/nats-server/pull/8506); a minimal
witness is kept with the lane and a report is drafted for filing after alpha.

**What is true of this broker today.** `$MQTT.inflight.` uses a `MaxMsgsPer: 1` subject as
a single-slot register: each rewrite limit-evicts the prior copy, and a terminal ack
deletes the survivor at its exact sequence. On v2.15.1 and the pinned v2.15.4 a recovery
that rebuilds a stream from raw blocks (a crash, an unclean shutdown, or a
stale or missing `index.db`) can REVIVE an evicted copy when a neighbour keeps the
register's storage block non-empty and the survivor carried an explicit-delete tombstone.
A revived register is read back as a live pending delivery and reserves its packet
identifier at the next resume. **Reproduced on a CLEAN shutdown too (2026-09-24,
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) PUBCOMP unit):** a
minimal real-server witness (reproduced on v2.15.1 and on v2.15.4) — a
`MaxMsgsPer: 1` register rewritten once (by a plain CAS, and separately by an atomic
batch), a neighbour record, the survivor exact-deleted, the subject reading empty —
revives the evicted first version after an ordinary `Shutdown()` and restart, in both
modes. No index or rebuild cause is inferred from the witness. The witness is kept with
the lane, outside the tree.

**Scope, and what the broker does about it.**
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) WIDENS the
potential exposure. Since
the cutover every account that accepted a CONNECT keeps `$MQTT.inflight.` non-empty (the
lifecycle registry shard for its recovery epoch, the authority and its outcomes until the
lifecycle retires), single-session accounts included, and each admitted register has
neighbours written in its own admission batch; the population is any account with an
admitted register, no longer only
multi-session accounts. The conditions and what is not claimed (no shared-block placement,
no universal revival) are in "The storage this design keeps in `$MQTT.inflight.`" above.
The shared-group lifecycle records no longer stay off this stream: they had `$MQTT_shared`
to themselves, whose `DenyDelete` left no revival shape, and since 2026-11-09 they are in
the `$MQTT.shared.` space of the same, delete-enabled `$MQTT_sess`
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)). That isolation is
given up; a group record or ledger is rewritten but never deleted, and no group-record
revival has been witnessed (`docs/known-upstream-issues.md`). The
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) authority
classes could never move, because an atomic batch is per
stream and the authority commits with the register it authorizes. The broker does not
compensate for the defect and carries no store-integrity layer.

What the broker concludes from a revived register is unchanged in kind: it reads its own
durable records. One case is decided by them positively — an ORDINARY `pubrel_ready`
slot beside an exchange that durably reads Terminal is a completion this broker already
recorded, and recovery finishes it (`docs/ARCHITECTURE.md`, "Recovery finishes an
ordinary slot only on its exchange's word"). That is not a store repair: every other
revived shape is still restored as what it reads — a PUBLISH-phase register as a live
pending delivery, a slot-only class's register by the
pre-[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) rules —
and holds its
identifier.

### Authorization of the authenticated identity — CLOSED, with residuals

[issue #81](https://github.com/nberlee/mqtt-nats-broker/issues/81),
[issue #82](https://github.com/nberlee/mqtt-nats-broker/issues/82) and
[issue #83](https://github.com/nberlee/mqtt-nats-broker/issues/83) are closed: the broker
asks for the authenticated identity's NATS account and permissions on the client's own
connection, with `$SYS.REQ.USER.INFO`. The mechanism is in `docs/ARCHITECTURE.md`, "Auth
passthrough"; what follows is only what the broker still does not promise.

A publish the account denies is not stored in `$MQTT_msgs`, not retained, not held for QoS
2 and not acknowledged as success; credentials from another NATS account do not
authenticate; and a wildcard subscription overlapping a narrower subscribe deny does not
receive QoS 1/2, retained or affine shared QoS 2 deliveries on the denied subject.

**The identity's publishing limit is read at CONNECT and held on every route for new
publications** ([issue #255](https://github.com/nberlee/mqtt-nats-broker/issues/255);
`docs/ARCHITECTURE.md`, "The identity's publishing limit"). A publication whose live send
would exceed the `max_payload` NATS holds the identity's connection to (a user JWT's, an
account JWT's or the server's) is not stored, retained, held or delivered: MQTT 5 QoS 1/2
get 0x97, MQTT 5 QoS 0 is discarded, MQTT 3.1.1 is disconnected; a Will over it is never
published. Two limits remain. A JWT update that changes the limit while the client is
connected is enforced by NATS on the identity's own connection only, as for permissions
(residual 1). And an exchange or delayed Will already admitted keeps that admission: a QoS
2 PUBLISH retransmitted on a later connection with a smaller limit is answered from its
hold and released, and a delayed Will an earlier broker of this format version enqueued is
published as enqueued.

**Residual 1 — the permission snapshot is taken at CONNECT and never
refreshed.** An ACL changed while a client is connected is enforced immediately
on the routes NATS owns (QoS 0 on a user topic, and SUBSCRIBE admission) and
only after the client reconnects on the service-owned routes (QoS 1/2 delivery,
retained replay, and every durable store). There is no NATS notification for a
permission change, and polling would put a round trip on every delivery while
still not being atomic with a later service publish. Bounded instead by the
connection: the snapshot dies with the per-client NATS connection.

**Residual 2 — an MQTT connection does not survive a per-client NATS
disconnect.** Because the snapshot's validity is the connection's validity, a
disconnect or close on the per-client connection closes the MQTT socket. A
transient NATS outage therefore disconnects MQTT clients that would previously
have stayed connected. This is deliberate and it is the fail-closed direction:
before, such a client stayed connected with its QoS 0 traffic silently broken
and its cached rights still authorizing durable stores.

**Residual 3 — an MQTT 3.1.1 publisher is not told why.** 3.1.1 has no
per-publish refusal code. [3.3.5.2] permits either a positive acknowledgement or
closing the network connection; the broker closes the connection, so the client
learns that something was refused but not which publication or why. MQTT 5
clients get PUBACK/PUBREC reason 0x87 with a reason string. Note this
deliberately differs from the reserved-`$MQTT.>` refusal, which still answers a
3.1.1 client with a success-shaped acknowledgement; both are legal, and matching
that behaviour here would have preserved the very outcome
[issue #81](https://github.com/nberlee/mqtt-nats-broker/issues/81) reported.

**Residual 4 — the security principal is account plus client ID.** Any
credentials valid in the account may resume any session in it by presenting its
client ID, and a QoS 2 exchange held under one identity is completed under
whatever identity presents the PUBREL. MQTT 5 [4.3.3] / [5.4.2] recommends
authorizing access to the Client Identifier itself; doing so would require
persisting the authenticated identity with the session, which the compatibility
boundary in `docs/ARCHITECTURE.md` rules out. Stated rather than enforced.

**Not a residual, two deployment requirements - and the second is UNCHECKABLE.**
The MQTT identity must be able to publish `$SYS.REQ.USER.INFO` (a blanket publish
deny on `$SYS.>` refuses every CONNECT and cannot be carved back with an allow,
because NATS evaluates deny before allow). It must also be **denied publish on
`$MQTT.>`**, and the broker cannot verify that: the identity reply is an unsigned
account subject whose request is observable to an account subscriber, so a
principal able to publish there can answer for any client, and every test of the
claimed permissions is one that forger controls. The deny is therefore a security
prerequisite of auth passthrough, not an enforced invariant. It is the same deny
the reserved namespace has always required, and for a stronger reason: such a
principal can already forge session records directly. See `docs/ARCHITECTURE.md`,
"Auth passthrough".

**A third deployment requirement, corrected 2026-10-24: deny the JetStream API.** The
MQTT identity must also be denied publish and subscribe on `$JS.>` (and, as default
isolation, `$KV.>` and `$O.>`). An MQTT topic maps onto a NATS subject, so an anonymous
client publishing to `$JS/API/STREAM/DELETE/$MQTT_sess` sends a stream DELETE as the
default user; through the previously recommended ACL, which denied only `$MQTT.>`, that
deleted the broker's session stream (witnessed in external and embedded mode). The
recommended ACL (`test/conformance/nats.conf`) and the embedded image's configuration
now deny all four prefixes, and `cmd/mqtt-nats-broker/deployment_acl_test.go` checks
every shipped ACL and the attack itself. A corrected recommendation, not a residual: a
deployment that copied the earlier ACL must add the denies. Administrative services an
operator exposes under other names (imports, subject mappings) are theirs to deny.

**Not a residual, a mode.** With `-auth-passthrough=false` there is no
per-client identity, so no per-client enforcement exists: every client acts as
the service identity. The mode assumes that credential is trusted and suitably
privileged.

**Not a residual since
[issue #65](https://github.com/nberlee/mqtt-nats-broker/issues/65): a refused
CONNECT is told which refusal it was.** Every
refusal above writes a CONNACK before the close, at both protocol versions: 0x05 / 0x86
for a credential the server refused, 0x05 / 0x87 for an identity the broker will not admit
(or a refused default credential when the client sent no user name), and 0x03 / 0x88 when
admission could not be completed (`docs/ARCHITECTURE.md`, "A refused CONNECT is told which
refusal it was"). This discloses the failure stage to a peer that has not authenticated,
which 5.0's non-normative text advises against and both versions permit; it is chosen. Two
limits remain. A per-client connection that dropped during discovery may close the socket
before the CONNACK is written, and the client then sees a bare close. And a client denied
publish on `$SYS.REQ.USER.INFO` gets no answer to its identity request, so a deployment
that denies it is refused as server-unavailable, not as not-authorized: the denial says
the connection may not ask, and supplies no identity to judge. When the broker observes
that NATS denied the pending request on the client's connection, it refuses at once; if
neither a matching denial nor a reply arrives, the 2 s bound still applies, which includes
a denial reported for a subject an account mapping substituted for the identity subject
([issue #191](https://github.com/nberlee/mqtt-nats-broker/issues/191)).

**An ACL reload does not reach a connected client's CONNECT-time snapshot.** A
per-client connection's asynchronous errors are structured records
([issue #191](https://github.com/nberlee/mqtt-nats-broker/issues/191)): the per-client
error handler logs each permission violation NATS reports as the non-alertable debug record
`NATS client connection permission violation`, because a client can provoke one per
operation. A NATS configuration reload that narrows a connected client's grants is enforced
by NATS on the client's connection only, and it is reported only when NATS reports a
violation:

- A subscription the reload removes is dropped by NATS with a violation, so that raw
  subscription stops delivering. A shared QoS 0 member also receives through a
  service-owned JetStream route, which keeps delivering under the permission snapshot
  taken at CONNECT until the client reconnects.
- A narrower deny under a subscription the reload keeps (a wildcard) makes NATS filter the
  matching raw deliveries silently: no violation, no record.
- A revoked publish grant produces nothing at reload. The snapshot still allows the
  publication, so a non-retained QoS 0 publication is sent on the client's connection and
  NATS refuses it asynchronously with a violation: the message is not delivered on its own
  subject and the publisher is not told. What the broker itself derives from the
  publication on the service connection (a Sparkplug birth's certificate subject) still
  follows the snapshot.

The same violation may also appear in other records (a `processSub` check whose flush
window it lands in, or an embedded NATS server's own log). The debug record therefore
confirms neither that a reload took effect nor that it did not.

**The SUBACK of a SUBSCRIBE can misstate NATS's verdict.** Under auth passthrough the
SUBSCRIBE verdict reads the per-client connection's `LastError`, which holds one error and
is compared by identity, not by subject. So a permission violation of another operation on
the same connection (a QoS 0 publish to a denied subject) landing while the SUB is checked
refuses a SUB that NATS accepted: the client gets a failure SUBACK, the raw subscription is
removed, and a message already dispatched to it is dropped. On a QoS 0 re-SUBSCRIBE of a
filter already granted, the earlier raw subscription is removed before the replacement is
checked, so a false refusal leaves the filter recorded as granted while later matching
publications have no raw subscription to reach the client. The baseline is taken before
the SUB is issued, so that a denial recorded before `Subscribe` returns is caught, and that
window is wider than one taken after it; the wider exposure to this false refusal is the
accepted cost. Conversely, two refusals can
still produce a successful SUBACK for a raw subscription NATS did not register. A different
asynchronous error on the same connection (a slow consumer on another subscription) can
overwrite the permission violation before the check reads it. And a refusal for the
server's subscription limit (a user JWT's `max_subscriptions`, an account's, or the
server's) is not a permission violation, so the check does not look for it; nats.go reports
it with one shared error value, so a baseline comparison could not tell a second consecutive
refusal from the first either, and no identity answer carries the limit for the broker to
count against ([issue #255](https://github.com/nberlee/mqtt-nats-broker/issues/255),
witnessed by `TestUserJWTSubscriptionLimitIsNotHeldOnStoredRoutes`). The limit refusal is
logged as the
`NATS client connection error` warning. A raw SUB NATS refused delivers no QoS 0
publication, shared or not; a filter the broker installs as two raw SUBs (`foo/#` is
`foo.>` and `foo`) keeps receiving QoS 0 on the one NATS accepted. The stored QoS 1/2
deliveries and retained messages of a subscription wrongly granted ride the service-owned
routes, which evaluate both sides of the CONNECT-time snapshot's subscribe permissions per
message: a subject outside every allow entry, or one a deny entry names, never reaches the
client, while one inside them is delivered although NATS refused the SUB (a grant a NATS
reload narrowed after CONNECT, the subscription limit, or a queue-scoped allow entry that
does not name the subscription's queue). A retained PUBLISH judged from its stored copy
is judged on the subject-only DENY entries over a subject rebuilt from its topic, as
before, since the topic does not always convert back to the subject the copy was admitted
under. The fix needs refusal evidence held outside `LastError` and is a separate change.

**Residual 6 - a denied QoS 2 PUBLISH costs one JetStream read.** MQTT transfers
ownership of a message at PUBREC, so a later PUBLISH on the same packet
identifier must be answered from the existing exchange whatever subject it names.
The broker therefore cannot refuse a denied QoS 2 subject without first reading
that identifier's hold to see whether an accepted exchange is there. An
authenticated but publish-denied client can drive one bounded read per such
packet. It is one read, no write and no retry, and it requires valid credentials.
A session-scoped occupancy cache would remove it and is deliberately not built:
it would be a second source of truth about which identifiers are occupied.

**Residual 7 - the account check is a check, not a transaction, and this is a
CLASS rather than one window.** Every gate, guard and Will discharge requires the
service connection to be bound to the account the identity was discovered
against, and the check is repeated immediately before each durable write - the
`$MQTT_msgs` store, the retained store, the derived Sparkplug publication and the
QoS 2 hold CAS. None of those checks is atomic with the write it guards, and
there is more than one layer that can hold a write in between:

- nats.go's reconnect buffer on the service connection, which holds a publish
  across a reconnect;
- the JSA send queue (`mqttJSA.sendq`), which is drained later by the internal
  service client and carries no record of the account that authorized each entry;
- the per-client connections' own reconnect buffers, which can hold a live
  fan-out (not durable state) across a reauthentication.

So a write authorized against one account can, in principle, be emitted after the
service connection has come back bound to a different one. Closing that
absolutely needs the authorized account carried through the transport and checked
at the socket, which is a transport change this item did not take. It is filed as
[issue #87](https://github.com/nberlee/mqtt-nats-broker/issues/87) in
`docs/ROADMAP.md` §8, with the stopping rule stated there.

**Residual 8 - a Will can still be lost when its authorized account is
unavailable, but only in the cases named here.** A Will refused because
`deliverWillRecord`'s account fence cannot establish the destination is now
RETAINED in memory and published when that same account returns
(`will_blip_retry.go`), so an ordinary NATS blip does not destroy it: an outage is
an UNKNOWN, and answering it the way a DENY is answered destroys a Will the client
was entitled to.

What remains lost, and each of these is a deliberate bound rather than an
oversight:

- **A broker restart or shutdown.** The retention is in memory, and it cannot be
  otherwise: the only durable park is `$MQTT_willq`, which is exactly what is
  unreachable while the service connection is down. Shutdown reports every Will it
  is still holding at error level rather than publishing it, because the
  destination is still unestablished and publishing into an account nobody has
  re-identified is the failure that would be worse.
- **The capacity bound.** A broker holds at most `mqttOwedWillMaxBytes` of Wills
  across an outage; beyond that the Will is refused and the loss is logged with a
  running count. A byte bound rather than a count, because the cost is the
  payloads.
- **An account that never comes back.** A Will whose account is replaced rather
  than restored stays parked and is never published into the new one. It is
  released at shutdown with a log line.
- **A delayed Will whose enqueue could not reach `$MQTT_willq` at all.** Narrowed:
  an enqueue refused because the service account is unestablished, or is not the
  one the Will was authorized against, is now RETAINED and its ENQUEUE
  re-attempted when that account returns (`will_delayed_retry.go`) — it is not
  published, because publishing a delayed Will skips the anchor's arbitration and
  a still-future one would go out before its deadline. It carries the original
  `FireAt` and an immutable `WillID` (its anchor's token), so every re-attempt is the
  same create-only CAS. What is still lost here: a broker restart or shutdown, its
  own separate capacity bound, and an account that never returns — the same three
  bounds as above, on a separate queue with its own budget so a delayed backlog
  cannot starve the immediate one. A possibly-landed entry so lost keeps its anchor
  (see "A Will anchor whose disposition is lost pins its lifecycle").

Only the fence's own refusal is retried. A generic delivery error is not, because
it can follow a partial effect - a fan-out that reached some subscribers, a store
that landed - and re-attempting it would duplicate that. Such a Will is reported
as lost rather than retried.

**The delayed enqueue classifies by EXIT, not by error value, and that distinction
is what keeps this safe.** An attempt whose store retries are exhausted and whose
immediate-publish fail-safe then refuses the destination returns the SAME sentinel
a pre-effect refusal does - but its create may already have landed, so it is
TERMINAL rather than retainable. Retaining on the error value would re-attempt an
obligation that may already be durable and write a second record for one Will.

**Two exits still publish a delayed Will without arbitration, and both are
pre-existing.** `enqueueDelayedWill`'s fail-safe publishes when the record is
refused by its own writer validation, and when the store attempts are exhausted
without confirming. The Will Delay is sacrificed rather than the Will, deliberately,
because the record is UNCONFIRMED and not proven absent. The cost is four things,
not one: the sacrificed delay, the bypassed suppression arbitration, a possible
DUPLICATE publication where a record did land, and a possible delivery failure.
Anchoring the deadline to the close and routing every parked delayed Will through
the outbox send MORE expired actions down that path, so the population widens even
though the mechanism is untouched. The writer-validation exit is an invariant
assert no production caller can reach - every one supplies valid generated
identities, the startup-validated stream epoch and a nonzero session baseline -
though tests reach it deliberately.

**A degraded suppression boundary when an owed Will has no close observation.** The
Will Delay is measured from the observed close. A Will that reaches a producer OWED
but with no observation recorded is an invariant violation; it is enqueued with its
delay measured from that moment and the violation is logged, rather than being
discarded. Suppression-boundary correctness is then lost both ways (an acceptance in
`[trueFireAt, now)` can wrongly suppress, and one in `[now, trueFireAt)` would
wrongly fail to), and the true boundary
cannot be reconstructed from a state that never recorded it. The producers enqueue such
a Will as **due now** rather than restarting its delay: it is already owed, so a fresh
full delay would hand back a suppression window it has already spent.

**The close-to-observation interval is not bounded.** The Will Delay runs from the
observed close, which removes the teardown gap that used to sit inside the deadline —
the session gate, a clean-session discard and two JetStream round trips. It does **not**
bound how long the close takes to be observed. Closing the socket ends a failed write
but does not bound the read loop's outstanding packet work (it processes packet data
before handling the read error), and it interrupts neither a gate wait nor a JetStream
operation inside packet processing. So **deadline correctness is not delivery
promptness**: this removes a restarted delay and a wrong suppression boundary, and
bounds neither teardown latency before the enqueue nor publisher blocking after it. The
write deadline does not cover this interval.

**Whole-second truncation against the session expiry deadline.** The close stamps that
date session expiry are whole seconds while `FireAt` is nanoseconds. Expiry is dated
conservatively from the stamp (`mqttSessionExpiryDeadline`: stamp + interval + 1 s), so
a deadline derived from it is never before the true close plus the interval and can no
longer precede a capped `FireAt`; what remains is the extra second, stated with session
expiry below.

**A takeover no longer destroys an owed-delayed Will; what it leaves.** The takeover tail
consumes an owed-delayed Will into the outbox (`mqttSettleWillOnTakeover`), so a delay
that had already run out is published and a reconnect within it suppresses through the
Will's anchor. One limit remains, pre-existing in kind:

- *Between the take and a confirmed create the Will is in memory only.* A crash in that
  interval loses it, as it does for every delayed Will between its consumption and its
  enqueue; and the enqueue's two fail-safe exits still publish without the delay, as
  residual 8 states.

A session never carries a parked action while bound: a resuming CONNECT re-drives a
settled one through its owner and refuses one still parked at the bind
([issue #238](https://github.com/nberlee/mqtt-nats-broker/issues/238)), so no close parks
onto an earlier connection's action and no disposal meets both a parked action and
a live client; the occupied park and the two-Will disposal
([issue #127](https://github.com/nberlee/mqtt-nats-broker/issues/127)) have no route.

**Residual 9 - an affine QoS 2 copy whose group cannot be derived is withheld at
a bounded rate, not disposed of.** The affine delivery guard recovers its queue
from the claim's group durable, because its own subscription carries none. A
durable this broker did not generate leaves the guard unable to say whether the
delivery is denied - and an unknown is not a denial, so the copy is refused
WITHOUT being acknowledged rather than consumed on a verdict that was never
reached. A permanently malformed claim therefore redelivers indefinitely, paced
by the existing refusal backoff. Withholding is the fail-closed direction;
acknowledging would destroy a message no one judged.

**Residual 10 - a delayed Will whose account never comes back accumulates.**
`deliverWillRecord` refuses a record whose `Account` is not the one the service
connection is currently bound to, and leaves it in `$MQTT_willq` rather than
finalizing it, so that a broker pointed back at the original account still fires
it. The cost of that choice is the case where it never is: an operator who
permanently repoints the service credential at a different account leaves every
record authorized against the old one retrying for as long as the stream keeps it.
Nothing publishes them and nothing deletes them. Dropping them instead is the
alternative, and it is worse in the direction that matters - it discards a Will
the client was entitled to have published, for what may be a transient
misconfiguration. There is no legacy-record case here: every writer in the tree
stamps the account it was authorized against, so a mismatch is a live operational
change and not a persisted shape from an earlier build. See the compatibility
boundary in `docs/ARCHITECTURE.md`.

**Residual 12 - two of the four Will discharge sites read the authorization
decision without a fixture that proves it.** The decision is captured at CONNECT
and read at four sites: the immediate path, the delayed-outbox gate, the
lost-session-gate route (`mqttPublishOwedWill`), and the uncertainty-parked gate
in `sess_uncertain.go`. A per-site mutation census - forcing each site's verdict
to `true` in turn and running the whole suite, tagged and untagged - establishes
which of those reads are load-bearing in test and which are only asserted in
prose. The immediate site and the delayed-outbox site each fail their paired
fixture under that mutation. **The other two survive it**, so for those two the
claim rests on reading the code, not on a falsifiable test. Both are the same
one-line read of the same captured flag, and reaching them needs a record-derived
eviction or a session-record ambiguity respectively - neither drivable from a
connection. Filed as
[issue #88](https://github.com/nberlee/mqtt-nats-broker/issues/88) in `docs/ROADMAP.md`.

**Residual 11 - a group message offered to a denied member has no delivery deadline
while that member stays in the group.** A group message offered to a member the
account denies (a deny entry, or a subject outside every allow entry) is handed back
paced, on the
delivery-count backoff, because a sole denied member otherwise loops against `MaxDeliver`
of -1. The cost is on the other
side of that trade. Each re-offer selects a queue member without consulting its MQTT
ACL - nats-server starts from a random member - so selecting a denied member again
costs another paced refusal, and the next gap is longer. With one allowed and one
denied member, the number of offers until the allowed member is selected is
geometric: two on average, with no finite guaranteed delivery deadline. The 30s cap
limits each refusal delay, not the total wait. A member who joins after the backoff
has grown is not woken by the join, and waking the consumer would not remove the
wait either, since a woken offer still selects at random. An isolated run observed
an allowed member that joined at about 3s receive the message at 81.1s, on delivery
11; that is an instance, not a bound. Nothing is lost - the message stays
unacknowledged and keeps being offered. Once the denied members have left and an
allowed member remains, the next offer goes to an allowed member, but a refusal delay
already scheduled still runs first, so that offer can itself be up to the cap away.
While a handed-back message is pending it holds one of the group consumer's
`MaxAckPending` slots, so with the window full, later messages the remaining members are
allowed wait behind it, without a deadline while only refusing members are selected.
Upstream NATS avoids this for deny entries by filtering denied queue members before
selection, which this broker cannot do because the selection happens on the service
connection; it applies the allow entries only when it admits a SUB.

**Residual 13 - a starting broker's JetStream account-info reply was observable on
`_INBOX`. CLOSED 2026-10-20.** The service connection carries
`CustomInboxPrefix("$MQTT.inbox")`, so the startup `AccountInfo` probe's reply arrives
under the reserved namespace, which the broker refuses for MQTT subscriptions and
publications and the recommended client ACL denies in both directions; the mechanism is
stated in `docs/ARCHITECTURE.md`.

### A password without a user name

MQTT 5.0 [3.1.2.9] allows a CONNECT with the Password flag set and the User Name flag
clear, which MQTT 3.1.1 [MQTT-3.1.2-22] forbids. The broker refuses it in both
versions: a 3.1.1 client is disconnected, which that version requires, and a 5.0
client gets CONNACK 0x81 (Malformed Packet) before the close, so 5.0 treats a valid
packet form as malformed.

Deliberate. Auth passthrough carries a user name and a password and has no
password-only form; a CONNECT with no user name is an anonymous client and gets the
`-default-user` identity. Admitting this packet would give the default identity to a
client that presented a credential. Pre-existing, inherited from nats-server's MQTT
parser, and recorded when the migration guide met it (`docs/AUTHENTICATION.md`).
Pinned by `TestMQTTV5PasswordWithoutUserNameIsRefused` (`internal/mqtt`, full suite),
whose control is the same packet with a user name.

### Outgoing DUP on a first transmission — CLOSED (issue #76)

The outgoing DUP flag is derived from **durably recorded send intent for this identifier —
the PUBLISH may have been written** — and from nothing else. `trackPublish` does not read
the JetStream delivery count for it (a copy offered and refused
before tracking raises that count without any PUBLISH reaching the client). The durable fact
is the **unsent marker** — a sibling record created with the in-flight register in one
atomic batch and consumed, by a CONFIRMED delete, after the frame is admitted and BEFORE the
first byte is written — so DUP is `mqttPending.transmitted`, set under the session lock by
the section whose intent landed and by a PUBREC rollback, and seeded on resume from the
marker's presence and, since
[issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90), from an
output token the register still carries
beside a standing marker (`inflight_marker.go`, `docs/ARCHITECTURE.md` "Outbound in-flight
registers"). Both acceptance tests hold: a pre-`trackPublish` refusal sends DUP=0
on the next offer although its delivery count is above one, and a broker that dies after
the pair's confirmation and BEFORE intent is recorded re-offers the delivery DUP=0 under the
register's own identifier after recovery.

**Accepted conservative behaviour, stated rather than claimed away.** A broker that dies
AFTER intent is confirmed and before the socket write leaves a durable state identical to
one that wrote and died before the acknowledgement. Recovery therefore answers both the same
way: the same identifier is re-offered with **DUP=1** and is HELD — neither Message Expiry
nor an UNSUBSCRIBE drain's withdrawal nor a Maximum Packet Size refusal may discard it as
never sent; on those three paths only the client's terminal acknowledgement or the
session's destruction releases it. The durable record
proves intent, not a physical write, and this document does not claim otherwise. A spurious
DUP=1 on a PUBLISH the client never saw is not a conformance failure: §3.3.1.1 makes DUP a
"possible redelivery" signal, never a receiver-side dedup instruction, and QoS 2 is
protected by the packet-identifier exchange regardless. DUP=0 on a genuine
retransmission —
the behaviour this replaces — is the wire-visible error.

**Cost accepted with it.** A Maximum Packet Size refusal of a RECOVERED possibly-attempted
exchange retains the exchange whole — entry, register, source, identifier — because
refusing this attempt proves nothing about earlier ones and the receiver may hold the
identifier. The message is re-offered and refused at AckWait cadence until the client
acknowledges it or the session ends; it occupies one in-flight slot for that long. The
same holds across a restart for a possibly-attempted exchange whose source has meanwhile
been acknowledged or reaped by its Message Expiry TTL: recovery reserves the identifier
rather than consuming the register as complete, and nothing can be re-offered for it, so
it too is held until the client acknowledges or the session ends. **And it holds on the
LIVE resume reap** ([issue #102](https://github.com/nberlee/mqtt-nats-broker/issues/102)):
the identifier and its Receive Maximum slot are retained there on the same evidence,
because a message leaving `$MQTT_msgs` says what this broker can no longer do and nothing
about what the client is holding. The cost is one identifier and one slot per such
exchange, in place of a slot freed under a live obligation — and freeing it was the worse
direction, since a later allocation of a *different* identifier then transmits while the
first exchange still stands.

**The same cost now covers a NEVER-WRITTEN message whose holder's output authority was
outstanding at recovery
([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)).** Recovery
classifies an ordinary register whose unsent
marker stands but which still carries an output token as possibly attempted, keeping the
marker as deletion debt (`docs/ARCHITECTURE.md`, "A late acknowledgement is bound before
it arrives"): the token's holder, a displaced tenure among them, may record intent and
write after the read, and at the read the two outcomes are indistinguishable. Where the
holder never writes (its token drains without intent, or its write is prevented, as in
[issue #123](https://github.com/nberlee/mqtt-nats-broker/issues/123)'s B-first
ordering, where the takeover sealed the displaced connection's gate before
its certificate cleared the token), a message the client never received is retained:
its identifier and Receive Maximum slot are held, Message Expiry, a drain's withdrawal, a
teardown's purge and the void staging all refuse to release it as unsent, and a later
send delivers it with DUP=1. Over a source that can never be re-offered (Complete or
Lost) nothing sends it again, so it stays reserved until the client's acknowledgement or
the session's end. This is the price of two repaired failures, not a residual of either:
a PUBLISH a displaced holder legitimately wrote, whose delivery the successor then
cancelled, no longer loses the client's PUBACK (the entry is enrolled or routed rather
than withdrawn as unsent), and a register covered by a void verdict that recovery
restores acting is no longer fenced from every retransmission (the restoration retires
the verdict). Both were witnessed failing before the fix, and the same tests are now
their regressions (`TestCrossTenureLegitimateTransmissionThenCancellation`;
`TestCrossTenureVerdictOverAPossiblyAttemptedRegisterCold`, re-expressed over a
persisted verdict, since the fix removes the producer that made one). Since format 3 both
run over QoS 2: a register and its output token are the durable route's, and an ordinary
QoS 1 delivery takes the fast path, which keeps neither.

**Two qualifications on that hold, neither conditioned on a rollout.** A consumer
teardown's purge no longer ends it: since
[issue #103](https://github.com/nberlee/mqtt-nats-broker/issues/103)
`purgeConsumerPendingLocked` reserves a
possibly-attempted entry rather than deleting it, and the void staging before it records a
never-transmitted verdict only for a register that is actually proven unsent. The
reap's reservation, unlike recovery's, **keeps** its source mapping, so drain enrolment can
claim a vanished source; the claim floor runs before `recoverDrains` and gets a pruning
opportunity in the same resume, but a claim staged by a live UNSUBSCRIBE after the reap has
none before the next resume, and neither is a guarantee. And **cross-broker authority over
a live incarnation's identifiers remains
[issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100)'s**: this
gate reads local cached state, so
it narrows what a single broker releases without establishing what a peer has consumed.

An exchange PROVEN unsent is still discarded and
completed as before. An intent delete whose result is ambiguous writes nothing and releases
nothing; the next offer re-attempts the same exact delete — and "ambiguous" includes a
generic delete failure, since the store may have recorded the deletion before failing.

**Stated residuals.**

- **[issue #103](https://github.com/nberlee/mqtt-nats-broker/issues/103) —
  both routes release only on proof.** A teardown's purge and
  the void staging before it both ask `provenUnsentReleasableLocked`, so a
  possibly-attempted exchange keeps its identifier and its capacity charge, keeps its
  durable owner register — uncollected, so the ladder cannot destroy the slot the exchange
  needs to complete — and gets no never-transmitted verdict. A retained QoS 1/2 delivery
  has a register of its own since 7c and its dispositions are the exchange's ("Retained
  delivery through the manifest" below); only a STAGED retained allocation, never
  admitted, is still released at its ABANDONMENT, the one site that proves no bytes were
  written. A staged verdict also fences its own register in `beginSendLocked`, or a
  callback
  already past the subscription barrier could transmit after the verdict was staged and
  make it false. What each route costs is stated below.
- **[issue #103](https://github.com/nberlee/mqtt-nats-broker/issues/103)'s own
  accepted cost, stated rather than concealed behind
  [issue #104](https://github.com/nberlee/mqtt-nats-broker/issues/104).** When a consumer
  teardown overlaps an OPEN outbound PUBLISH send section, the teardown preserves the entry
  and its durable owner register and schedules no later release — it cannot decide an
  outcome that has not happened yet, and a release it cannot perform under its own lock is
  not performed elsewhere. If first-send intent then fails DEFINITELY before any write,
  this **can** retain one packet identifier and one capacity charge despite proven
  non-transmission, and repeated occurrences **can** exhaust the session's outbound QoS 1/2
  capacity.
  **[issue #104](https://github.com/nberlee/mqtt-nats-broker/issues/104) changes
  what ends it, and not by much.** A fresh recovery over a
  `Lost` source now CONSUMES a surviving marker-present register instead of restoring it,
  so an ELIGIBLE hold of this shape is released at the next resume rather than persisting
  for the session's remaining lifetime. Eligible excludes a drain-owned, unproven-affine,
  cancelled or retired record. The MEMORY release, of the entry and its capacity charge, is
  applied under the session lock and depends on neither the freshness fence nor the pass
  reaching its drop loop; those two govern the DURABLE cleanup only. The identifier itself
  stays excluded from fresh allocation until the register's absence is confirmed
  ("Identifier exclusion outlives the entry" below), so a refused or unreached delete leaves
  the pair for the next resume and keeps the identifier out of allocation while the record
  stands; an entry whose transmission has not returned is condemned instead and keeps its
  charge until that send settles.
  Two further paths can still end it: a later same-object resume can release the surviving
  LIVE entry through
  [issue #102](https://github.com/nberlee/mqtt-nats-broker/issues/102)'s
  proven-unsent reap, which a fresh recovery still cannot,
  because it installs no ack subject; and the Maximum Packet Size callbacks keep their own
  independent proven-unsent disposal. What
  [issue #103](https://github.com/nberlee/mqtt-nats-broker/issues/103) accepts
  is unchanged in kind: there is
  still no **prompt** reclamation for this window, and a possibly-attempted hold over a
  `Lost` source is still held to the session's end.
- **Charging a reservation against a NEW connection's Receive Maximum is conservative
  broker policy, not a spec requirement.** MQTT 5.0 §4.9 states that the send quota and
  Receive Maximum "are not preserved across Network Connections, and are re-initialized
  with each new Network Connection... They are not part of the session state". This broker
  counts every outstanding exchange the custody ledger holds, plus the scheduling entries
  the ledger does not own, which is stricter, and deliberately so
  (`receiveMaxOccupancyLocked`,
  [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) row 5).
- **A STAGED retained allocation whose disposition never runs, or runs after its hold has
  been swept, keeps its identifier.** The release is at the abandonment, and
  `releaseRetainedSendAbandonedLocked` returns early when the hold is gone — rebind sweeps
  a predecessor's owner-scoped inert holds before the displaced connection is closed
  asynchronously, so a late abandonment can find no hold and leave the entry reserved even
  though no bytes were written. Fail-closed and accepted: the alternative is releasing an
  identifier on something other than the proof, which is the defect
  [issue #103](https://github.com/nberlee/mqtt-nats-broker/issues/103) removes.
- **[issue #104](https://github.com/nberlee/mqtt-nats-broker/issues/104) — an
  eligible release with conditional durable cleanup, and what each word
  excludes.** A proven-unsent register whose source can never be re-offered — *Complete* or
  *Lost* — is consumed by recovery: its entry is released and its identifier stays excluded
  until the register's absence is confirmed, on the strength of its unsent MARKER rather
  than of the source classification. That closes the reservation which previously had no
  release edge at all.

  **Eligible** is a real restriction, not a hedge. Only a register that reaches the routing
  site is a candidate, so a drain-owned, unproven-affine, cancelled or retired record is
  excluded from THIS arm — not preserved outright, since other arms may still consume them
  on their own evidence. Those exclusions are what keep ownership where it belongs, and a
  drain-owned register is excluded by nothing else.

  **Conditional** applies to the durable half only. The memory release is applied under the
  session lock; the register delete comes later and can be refused by the freshness fence
  on a same-exchange rewrite, can fail, or can be skipped entirely when an earlier
  unresolved terminal advance ends the pass — no crash required. Each leaves the pair for
  the next resume, and convergence needs storage progress rather than a bounded number of
  retries.

  **A possibly-attempted exchange over a Lost source is still reserved** until the client's
  acknowledgement or the session's end, exactly as over a Complete one. Consumer absence is
  not client completion.

  **A never-sent message can enter that possibly-attempted population
  ([issue #123](https://github.com/nberlee/mqtt-nats-broker/issues/123)).** After a
  takeover certifies the displaced connection, a send section of it still open across the
  certification (parked there by the witness) can still record intent, a confirmed
  delete of the unsent marker, although its sealed gate then prevents
  the write: the durable state reads possibly attempted for a PUBLISH that never left.
  Where the certificate clears the token before the successor's recovery read (the
  A-first ordering), the successor has already classified the delivery proven unsent, its
  UNSUBSCRIBE withdraws the entry and lands the occupant tombstone, and the exchange is
  left at `Publish` with no entry and no AckRoute, its identifier and Receive Maximum
  capacity held by the custody ledger. No legitimate acknowledgement is forthcoming, since
  the client never received the message, so the hold lasts until the generation is
  discarded. In the
  B-first ordering, where the token is still outstanding at the successor's
  read, [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)'s
  classification keeps the delivery and nothing is stranded. The source's state is as
  observed by the witness (its consumer at `NumAckPending` 2, `AckFloor.Stream` 0,
  `NumRedelivered` 0), never inferred from the recovered register carrying no
  `jsAckSubject`. Pinned by
  `TestIntentDeleteAfterCertificationStrandsAWithdrawnExchange`, and filed
  as [issue #123](https://github.com/nberlee/mqtt-nats-broker/issues/123) in
  `docs/ROADMAP.md` §0.3; its fix needs an ordering design. **Accepted as a residual on
  2026-10-12:** no owed delivery is lost, because the message never left and withdrawing
  a never-started delivery after UNSUBSCRIBE is permitted (MQTT 5 §3.10.4). The cost is
  one identifier and one Receive Maximum charge per affected exchange, held with no time
  bound until the generation is discarded; repeated occurrences accumulate, and at a
  Receive Maximum of 1 one occurrence stops further QoS 1/2 delivery to that session. This
  says nothing about genuinely transmitted messages, and the logged consumer counters
  establish neither source deletion nor eventual delivery.
  A flush whose deliveries were acquired together does not widen this: before each of its
  sections the connection's output gate is asked, and once it is sealed that section and
  every later one end without recording intent, so per flush only a section already past
  that check when the seal lands can record intent after it, as one section could before.

  **A displaced subscription churns while its eviction is delayed
  ([issue #124](https://github.com/nberlee/mqtt-nats-broker/issues/124), accepted as a
  residual 2026-10-12).** While a takeover's eviction of the displaced broker's resident
  session is delayed, that session's still-live subscription keeps re-offering, each offer's
  admission is refused against the moved entitlement, and its authority writes can starve
  the successor's authority-CAS advances. Completion stays owed and is retried, so it is
  delayed, not lost. It was shown only under a fixture's artificial eviction hold: the
  observed ~1,750 refused identifiers in ~15 s is neither a production rate nor an
  exhaustion proof, and no production eviction-latency bound is established, so the 15 s
  hold is not one either.

  **Identifier exclusion outlives the entry, and its reclamation is bounded but not
  guaranteed**
  ([issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100)). Every
  route that removes local tracking while the durable slot's release is unconfirmed hands
  the IDENTIFIER's exclusion to the send hold. The exclusion charges **no** Receive Maximum
  capacity, so it never consumes the client's in-flight window — but it does **not** follow
  that it cannot throttle delivery: allocation needs a free packet identifier, and
  accumulated exclusions can exhaust the identifier space and stop allocation outright.

  **What is now promised**: while the session is connected and resident, every held
  exclusion is re-tested on a bounded cycle, and it is lifted as soon as every subject it
  binds is CONFIRMED ABSENT. **What is not promised**: any bound on how long a standing
  durable record holds an identifier, and any convergence guarantee at all. The pass
  polls ordinary subjects and lifts only on a confirmed absence of every subject the
  exclusion binds; the one record it removes is an identified pending cancellation fence,
  disposed of through the gated door. It cannot make any other record go away, so an
  exclusion whose record never disappears is retested forever and never lifts. A pass
  budgets subject reads but processes whole identifiers, so the last identifier's binds can
  take it past the budget, and its cycle length scales with the accumulated distinct
  restrictions, so the capped retry delay is **not** a capped reclamation latency.

  **What does lift one**, so the boundary is not mistaken for "nothing ever lifts": terminal
  cleanup lifts an exclusion whose subject it has proven EMPTY — both the PUBLISH side
  (`recoverPublishTerminalSlot`) and the PUBREL side (`finalizeTerminalSlot`); recovery's
  drop loops and the proven-unsent disposal lift through `settleRecoveryDropExclusion`
  on the same proof; and a RECOVERED exchange adopts its own exclusion back, on a
  unanimous exact subject-and-nonce match. Each capturing route takes the exclusion
  instance BEFORE its confirming read, and a reassertion of an identical bind advances
  that instance, so an absence observed before one cannot discharge it. A successor
  occupying the subject deliberately does not lift: that is the case the
  exclusion exists for. Everything below is what neither route reaches.

  Of the six cases that had no prompt release, **the reclamation pass reaches three**,
  and none of the six needs a crash or a peer:

  - **A landed delete whose confirmation failed.** REACHED. The register is gone but the
    absence was never proven, and recovery reconciles through records it OBSERVES — a
    register that vanished contributes no row — so nothing re-derived the proof. The pass
    re-reads the subject and lifts on the absence.
  - **A handoff installed after its successor already finished.** REACHED. The exclusion is
    correct when taken and no *event* lifts it, but the subject is empty, so the next pass
    confirms it.
  - **A drain that retired from a non-completing phase.** REACHED WHEN THE RECORD GOES. The
    rule installs unless the drain itself completed the exchange, and an ordinary retirement
    leaves an exclusion only a later confirmed absence clears — the pass now supplies that
    confirmation instead of waiting for an unrelated edge to cross it.
  - **A withheld PUBREL record.** NOT REACHED, and correctly so: the record stands, so no
    absence is provable. Continued withholding prevents terminalization entirely,
    so repeated PUBCOMPs consume their debt without ever proving the durable slot released,
    and the identifier stays excluded while the withholding persists. Distinct from the
    pending PUBREL entry beside it, which charges capacity conservatively where the
    exclusion does not. The reachable population here is a persisted affine reference
    this broker does not generate, so this is failure containment rather than a shape
    normal operation produces.

  - **A retired register whose source completed, preserved by recovery.** NOT REACHED, and
    correctly so for the same reason — the record stands. The source's
    completion consumes the source and nothing else: `Retired` is written on the strength
    of the client's own PUBREC, so the PUBLISH provably reached the client and no proof of
    non-transmission can be true of it. Recovery therefore PRESERVES the register and
    excludes its identifier on every pass that finds the record, including a cold resume
    with no in-memory entry to carry the obligation. Nothing lifts it while that record
    stands, which is the correct direction: the client may still be holding the identifier.

  - **A recovery drop of an ordinary record whose delete did not land, or was refused.**
    NOT REACHED while the record stands. Recovery excludes every drop candidate's
    identifier before allocation opens and lifts it only on the subject's confirmed
    absence; the pass deletes no ordinary record, so a surviving tombstone or pair keeps
    the identifier from fresh allocation until a later resume's drop lands, or until a
    later resume installs the surviving exchange, which adopts its own exclusion and keeps
    the identifier occupied by that exchange (the "Second residual" below). A surviving
    pending fence is different: the pass's fence step can delete it and lift the exclusion
    while the session is connected.

  Storage is proportional to the accumulated **distinct** restrictions rather than to the
  65,535 map entries, since differing exchanges and generation-bearing subjects are separate
  constituents and only exact duplicates are suppressed. The asymmetry that ordered this
  work stands: an identifier held too long is an availability cost, where an identifier
  exposed while an exchange still owns it is a lost or duplicated message.

  **The reclamation pass reclaims IDENTIFIERS, not VERDICTS**, with one exception: its
  fence step's confirmed delete forgets a verdict naming that fence once the subject is
  confirmed absent, as every gated delete does. A void verdict
  retained because a foreign shared claim did not provably supersede ours is kept
  indefinitely, and a verdict whose register later disappears is kept too — an absence
  observed at scan time cannot exclude a late CAS, so unseen verdicts are deliberately
  preserved. Storage for those is bounded by the number of such cancellations, not by
  traffic.

  **A cancelled experimental affine delivery can still be served after its pending fence
  is disposed of (chapter P).** For the supported classes (ordinary, supported shared,
  retained, and the recovery paths)
  [issue #121](https://github.com/nberlee/mqtt-nats-broker/issues/121) closed
  this: a pending fence of the serving
  generation is deleted only behind a confirmed, entitlement-fenced authority advance and
  only once no admission ladder of its nonce is still running, so no admission attempt of
  a cancelled allocation can land after its fence is gone. What that costs: one authority
  revision per such disposal (a concurrent operation of the session pays one
  compare-and-swap re-read); and a fence whose advance cannot land, whose ladder has not
  returned, or whose session object has no current connection (it cannot tell whether
  another broker now serves the session) stays standing, with its identifier excluded,
  until a later disposer can. The experimental affine (slot-only) class has no authority
  to advance and keeps the plain disposal: an affine admission paused past its ownership
  check, or an ambiguous affine pair that commits after its placeholder was abandoned, can
  still land after its fence was disposed of, and with no surviving verdict a resume may
  restore it acting. That remainder is tracked in chapter P of `docs/ROADMAP.md`;
  [issue #121](https://github.com/nberlee/mqtt-nats-broker/issues/121)
  records the supported closure.

  **A foreign successor keeps the identifier excluded.** When an acknowledgement's cleanup
  finds a successor at a higher acquisition counter, the successor is preserved and this
  broker's obligation is discharged — but the identifier is not freed, because a drained
  action proves only that the ACTION drained, never that the client exchange completed.

  **A condemned open send keeps its capacity charge.** An entry whose transmission has not
  returned is condemned rather than deleted and still counts against Receive Maximum until
  `endSendWith` settles it, so the memory release and the capacity coming back are not the
  same moment.

  **A marker-proven recovery drop rests on a classified snapshot, not on confirmed durable
  relinquishment.** Recovery classifies the record it read. If the register has since
  been rewritten, the stale delete preserves it; if the delete fails and the record
  stands, the identifier stays excluded from fresh allocation, since recovery excluded it
  before allocation opened and only a confirmed absence lifts that. The allocator skips
  an excluded identifier, so wrapping the identifier space makes no admission attempt
  against that occupant. The next recovery classifies what it finds.
  `condemnSendLocked` protects a LOCAL active section's reservation until it settles; it is
  not cross-broker authority. This window is equally reachable through `Complete` after a
  TTL expiry and is [issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100)'s,
  not [issue #104](https://github.com/nberlee/mqtt-nats-broker/issues/104)'s.

**Residual, not a defect.** When a message that WAS transmitted is redelivered under a
FRESH identifier — the drain re-offering a completion whose acknowledgement save failed,
after the PUBACK already released the original identifier — its first send under the new
identifier carries DUP=0: that identifier's durable pair records no transmission, and
`drainClaimed` no longer forces DUP (the source having been claimed is not the same fact
as this identifier's PUBLISH having been sent). This is honest per identifier and harmless
to a conforming receiver — §3.3.1.1 says DUP is not a receiver-side dedup signal, and
QoS 2 is protected by the packet-identifier exchange regardless.

**Residual: a QoS 1 re-offer dispatched before its acknowledgement landed (2026-10-15).**
A QoS 1 source re-offer that JetStream dispatched before it processed the source's
acknowledgement can reach admission after the terminal-source suppression has been
released; it is then delivered again, after the client's PUBACK, with a fresh packet
identifier and DUP=0 — the at-least-once duplicate a QoS 1 receiver must already tolerate.
An acknowledgement's terminal release is handed to the terminal-retry dispatcher rather
than run on the delivery goroutine, so it does not hold re-offers queued behind it, and
re-offers processed while the suppression is still held meet it (docs/ARCHITECTURE.md, "An
acknowledgement's release never runs on the delivery goroutine";
`TestMQTTInflightParkedAckReleaseLeavesReOffersSuppressed`). It does not guarantee timely
admission: no ordering barrier is established between a delivery callback and the
acknowledgement's confirmation, so a re-offer that came due before the acknowledgement was
processed can still be admitted after settlement. That is reachable in practice whenever
the release (first delivery to confirmed source acknowledgement) outlasts AckWait:
observed 2026-10-15 under CPU starvation at a 500 ms AckWait, where the release took
590-680 ms and the re-offer was admitted 165-222 ms after the confirmation, which is why
`TestMQTTInflightTransmittedRedeliversWithDup` budgets 2 s. **At the 30 s default it needs
only a backlog**, not a slow release: JetStream pushes up to MaxAckPending (1024) offers
to the delivery callback at once, and every offer that waits there longer than AckWait is
re-offered while its first offer is still queued. A re-offer of a source THIS SESSION
acknowledged is declined at the allocation point and its reply re-acknowledged
(docs/ARCHITECTURE.md, "An acknowledged PUBLISH is not sent again"); a burst of 500 then
re-offered 339 times and delivered nothing twice. What remains of this residual: a
re-offer of a source acknowledged by another session or broker (a takeover, another member
of a shared group), or evicted from the session's bounded record (1024 sequences per
durable, 64 durables), or one arriving after a restart (the record is in memory). QoS 2 is
not affected: its retirement suppression carries the exchange past the source
acknowledgement (`TestMQTTInflightQoS2SlowSourceAckLeavesNoDuplicate`).

**Second residual: a recovery drop whose register delete never lands keeps its identifier
from fresh allocation while the record stands.** Recovery drops a cancelled register whose
own unsent marker stands with no recovered output token, a marker-proven register (its own
marker, no recovered output token) over a source nothing can re-offer, and a pending
cancellation fence. Every candidate's identifier is excluded before allocation opens and
lifted only on the subject's confirmed absence, so no drop hands an identifier out before
its record is gone. What a delete that never lands leaves depends on how far the gated door
got:

- **After the withdrawal** (an ordinary register at Publish). The door first ends the
  exchange as `WithdrawnUnsent` and rewrites the register as this allocation's
  cancellation tombstone, then deletes the tombstone: fire-and-forget for an unverdicted
  nonce, confirmed for a verdicted one. A delete that never lands leaves the tombstone
  and its marker over an exchange that owes no further delivery, and recovery sends
  nothing further for the withdrawn exchange under that identifier. The next resume
  finds a cancelled register with its own marker and drops it again; a verdicted one
  keeps its verdict until its delete is proven.
- **Refused, or the withdrawal never landed.** The door refuses when the exchange cannot
  be read or is missing, when the marker no longer reads as this allocation's (absent,
  unreadable, or naming another allocation), or when the register moved, and it returns
  without deleting when both of its withdrawal attempts resolve as never landed. The
  pair stands as it was, its exchange at Publish keeping its Receive Maximum charge (at a
  Receive Maximum of 1 that alone stops new QoS 1/2 admissions), and the next resume
  classifies it afresh. A cancelled or verdicted register with its own marker goes back on
  the drop list whatever its source. An uncancelled, unverdicted register whose source is
  still classified as never re-offered is dropped again. One whose source state cannot be
  read is treated as possibly re-offered: with its own marker standing and no recovered
  output token it is installed as unsent under the same identifier; restoring it emits
  nothing, and a payload that later reaches it is sent with DUP=0, which is correct,
  because the standing marker proves that PUBLISH never went out. Over a source that can
  never be re-offered, the payload that could reach it is one already dispatched to a
  callback, which the consumer's deletion does not retract
  ([issue #104](https://github.com/nberlee/mqtt-nats-broker/issues/104)). A register
  whose marker is gone, or which carries a recovered output token, is reserved as possibly
  attempted and its next send carries DUP=1. An ordinary register without its exchange is
  a shape admission never writes: with a complete inventory that excludes its lineage,
  recovery reserves it opaque; where a surviving duty still names the missing exchange,
  the inventory is unresolved, which is custody uncertainty, and recovery may hold the
  register provisionally with its source mapping. Either way new outbound QoS 1/2
  allocation is withheld for the session.
- **A withdrawal whose landing is unknown.** Its batch writes the tombstone and
  `WithdrawnUnsent` together, so the record is either the tombstone over an ended exchange
  (as after the withdrawal, above) or the pair as it was, with its exchange at Publish
  keeping its Receive Maximum charge. The withdrawal is owed to the custody dispatcher,
  which retries it while the session is connected.
- **A pending fence.** Its delete is always confirmed, and a fence that survives is retried
  by the reclamation pass's fence step while the session is connected.
- **Experimental affine (slot-only, chapter P).** There is no exchange to withdraw, so a
  delete that never lands leaves the pair. The next resume checks the affine copy against
  its source first: a complete source keeps the register a marker-proven drop; a live
  source proving the exact copy goes on to the ordinary cancellation and marker
  classification, so a genuine cancellation is dropped again; a lost or unreadable source,
  or a live one naming another copy, makes the source's group unowned, which is a
  recovery-opaque reservation that removes its source mapping and withholds new outbound
  QoS 1/2 allocation for the session.

A marker-proven drop's delete is also declined outright on a same-exchange rewrite,
deliberately, and it then leaves the marker alone, so the next resume reclassifies the
rewritten record rather than meeting a half-torn pair. The identifier's cost while the
record stands is stated under "Identifier exclusion outlives the entry" above. The
orphan-marker sweep is not a backstop for any of these: it reaps a marker whose register is
absent or belongs to another exchange, and it preserves a same-exchange pair. Terminal
cleanup is the path where a lost delete is NOT tolerated: it confirms the register delete
before reaping, and reaps nothing if that delete cannot be proven.

The experimental affine QoS 2 path shares the one derivation site, so it inherits the fix;
its own parked ordering defect (below) is unrelated. See
[issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76).

### Outbound QoS 1/2 delivery rate per subscriber: a measured ceiling

**Since format 3 an ordinary QoS 1 delivery is not under this ceiling**
([issue #244](https://github.com/nberlee/mqtt-nats-broker/issues/244); `docs/ARCHITECTURE.md`,
"The QoS 1 fast path"). Measured as built on 2026-12-14 with the same harness (two
interleaved runs of each tree against `main` at 7797874, every message delivered once and
in publish order): QoS 1, one subscriber, 500: 2,452-6,153 msg/s standalone and
12,386-12,451 on R3 (`main` 65-66 / 81-114); QoS 1, four subscribers, 200 each:
39,449-39,799 msg/s in aggregate on both rigs (`main` 103-105 / 249-280); 1.1-1.4
JetStream requests per delivery against 61-80. The rate depends on how many offers a
dispatch callback carries: a callback that sent frames writes one checkpoint snapshot at
its end and admits no new fast delivery until that snapshot lands, and the offers withheld
meanwhile are NAKed forward when it does. While a backlog arrives many offers ride one
callback; once offers arrive one per callback (the tail of these bursts) each message
waits for a snapshot write and a NAK round trip, measured at 718-1,964 msg/s standalone
and 2,362-2,596 on R3. The first fresh offers on a consumer of each connection also wait
for its source verdict (a stream and a consumer read), and each PUBACK's source
confirmation is serial for its settlement.

**Residual, stated with its measurement.** Stored QoS 2 messages, and QoS 1 messages off
the fast path (shared subscriptions, retained replay, and the register-backed routes "A
fast-path QoS 1 allocation is sent at most once per connection" names), reach one
subscriber at roughly 25-100 messages per second, against several hundred for stock
nats-server's MQTT listener on the same storage. Shared QoS 1 deliberately stays on this
register-backed route (owner decision, issue #244 stage 2: a fast-path design kept needing
the same durable ownership records); its fresh deliveries are now admitted in batches like
ordinary ones, measured at about 55 messages per second on a serial MQTT 5 backlog. The
cost is the design's: each delivery is admitted through the outbound obligation authority
(docs/ARCHITECTURE.md, "The outbound obligation authority"), which reads and writes
through atomic batches re-checked at the write boundary. A subscription's fresh deliveries
are admitted several per batch and their PUBLISH actions acquired several per batch
(docs/ARCHITECTURE.md, "A subscription's fresh deliveries are admitted in batches"), but
every ordinary QoS 1 delivery still makes one atomic commit of its own, its completion
(one per PUBACK, on the client's read loop), followed by serial reads, the source
settlement and the register reclamation. The same work remains on both rigs with different
measured contributions: standalone (file storage) the completion's store write is a
substantial part (about 7 of the 19 ms a PUBACK held the read loop, and atomic batches of
2, 8 and 16 members measured about 6 ms there against 0.36 ms for a plain store write); on
R3 the write measured 1.3 ms, and the write boundary's sequential member reads, on the
read loop and in the batched admission and acquisition, made up most of the time.

Measured with `make bench-outbound` on 2026-10-28 (one machine, embedded JetStream on local
disk; the burst published and acknowledged before the subscribers read; every message
delivered, first deliveries in publish order, every QoS 2 exchange completed and every
consumer settled, in every row; no row delivered a message twice or retransmitted one;
three interleaved runs of each tree, medians), against the tree before batched admission
(6548ed9), measured the same day:

| Case | Standalone | Three nodes, R3 | 6548ed9 (standalone / R3) |
|---|---|---|---|
| QoS 1, one subscriber, 500 | 60.6 msg/s | 89.5 msg/s | 25.3 / 46.1 |
| QoS 2, one subscriber, 200 | 25.6 msg/s | 33.1 msg/s | 14.1 / 20.9 |
| QoS 1, four subscribers, 200 each | 104.2 msg/s in aggregate | 215.1 msg/s in aggregate | 42.0 / 123.3 |
| QoS 1, one subscriber, 20 at rest after 300 | 41.1 msg/s | 52.1 msg/s | 24.1 / 31.1 |

A QoS 2 delivery's PUBREL acquisition still CASes the authority record a flush's
acquisition also CASes, so the two still contend
([issue #132](https://github.com/nberlee/mqtt-nats-broker/issues/132)).

Measured again on 2026-10-30 after the write boundary began requesting the records it
re-reads in one pipelined request (docs/ARCHITECTURE.md, "The boundary reads what it
re-reads in one request"): QoS 1 burst of 500 at 66.1 msg/s standalone and 109.7 on R3
(same-day 6548ed9: 25.4 / 35.5; three interleaved runs, medians). The rate is still far
below stock nats-server's MQTT listener. What remains per delivery is the completion's
work on the client's read loop (one advance per PUBACK with its reads, the source
settlement and the register reclamation), the commits of the batched admission and
acquisition (about 6 ms each on standalone, where atomic commits serialize), and their
remaining sequential reads.

**A takeover re-offers what the old connection's delivery callback had not started.** A
takeover's retirement waits for the old connection's delivery callbacks, and a callback
stops starting work once its incarnation begins retiring (docs/ARCHITECTURE.md, "A
retiring incarnation stops its delivery callback's work"): offers it held but had not
processed, deliveries not yet admitted and admitted ones not yet acquired or written are
left to JetStream, NAK'd forward when a resumed session frees a slot or re-offered at
AckWait, as a callback refused its lease always left them. Measured with three overlapping
subscriptions and 16 queued messages, a clean-start CONNACK took a median 108 ms, p95 153,
maximum 188 (187 / 274 / 344 with the broker and nats-server pinned to one core). A
takeover still waits for the one step in progress (an admission or acquisition attempt and
its settlement, or a write).

**The identifier walk no longer re-detects a corrupted duty it has validated before.**
Identifier exclusivity caches each duty position's validated identity (kind, reference,
identifier) and does not re-read it (docs/ARCHITECTURE.md, "The walk remembers a
position's identity, never its state"). A duty record rewritten out of protocol or
corrupted after it was cached is not re-detected by that walk; the census still reads every
position. A restore of the stream under running brokers would leave stale identities the
same way, so a restore requires every broker stopped.

**And a subscription can stall.** An admission, or a flush's batched acquisition, that
loses only to stale expectations is re-attempted for its connection's life rather than
abandoned, because an abandoned offer's re-offer arrives behind later messages (next
section). A subscription whose admissions or acquisitions keep losing therefore stops
delivering until they win or the connection closes, and the session's background authority
writers stay yielded meanwhile; a stalled acquisition also keeps its flush's sections open
and their identifiers reserved. A QoS 2 burst stalls delivery this way temporarily: in
the measured workload
([issue #270](https://github.com/nberlee/mqtt-nats-broker/issues/270)) the subscription's
admissions and acquisitions lost to the session's own PUBREL acquisitions, leaving 1-6 s
pauses between bursts of receipts on `main` (docs/ARCHITECTURE.md, "A QoS 2 burst is where
it shows").

### An atomic batch whose request timed out can outlive the broker's shutdown

Shutdown refuses new atomic batches and waits, before it stops the JetStream request path,
until every batch request it admitted has finished (`batch_join.go`). A request finishes
when its COMMIT is answered, when its own request timeout expires, or when a start is
abandoned; the last two stop waiting without cancelling what was queued or what the server
already holds, so such a batch can still be processed after the request path stops. A
nats-server that shuts down while it still holds a batch can create the batch's staging
store after its own Shutdown has returned; that is upstream's shutdown race (the server's
stream loop is not joined by its Shutdown), seen as a test's temporary directory that
cannot be removed, and it is not compensated here.

### A PUBREL record stored after its exchange's terminal cleanup is left behind

The writers of an outbound QoS 2 exchange's PUBREL record check the owner slot's phase and
then store: the PUBREC handler records the slot's intent and stores (`publish_ack.go`),
and the owed-record materialization checks `pubrel_intended`, enumerates and stores
(`attemptOwedMaterialization`, `pubrel_action.go`). No fence joins the check to the store,
so a writer that pauses after its check while another broker completes the exchange,
disposes its records and deletes its terminal slot can then store a same-exchange record
no later terminal disposal finds, because the slot it would dispose for is gone. The
freshness fence before the slot delete does not see it: the record is on `$MQTT_out`, not
on the slot. Terminal disposal is as complete as the store at the moment it reads; it does
not close record creation, and neither did the fresh walk it replaced
(docs/ARCHITECTURE.md, the terminal-cleanup paragraph). What becomes of such a record, and
whether closing the window needs a coordination rule a same-version predecessor would not
follow, is unresolved.

### Per-(Topic, QoS) delivery order: an intended implementation property

MQTT orders delivery only per (Topic, QoS): an *Ordered Topic* server sends PUBLISHes "for
the same Topic and QoS in the order that they were received" (MQTT 5.0 §4.6, whose
normative statements end at MQTT-4.6.0-6). It does **not** order across topics or across
QoS levels. This broker **intends** that per-(Topic, QoS) order on every path: each
topic-filter+QoS stream rides a single ordered carrier (one core-NATS subscription for QoS
0, one JetStream push consumer for QoS 1 and 2) on a single dispatch goroutine. That
carrier is ordered only while no delivery is abandoned and re-offered: a re-offer queues
behind everything already pushed to the subscription, so the message it carries reaches
the client after messages published later. An admission defeated only by stale
expectations is re-attempted for the connection's life instead of abandoned
(docs/ARCHITECTURE.md, "An admission defeated only by contention keeps the subscription's
order"), which removes that route. It is not a universal ordering guarantee: an admission
refused for any other reason (a dependency not ready, a withholding, a closing connection)
still abandons its offer, and that re-offer still arrives late. The order is the intent on
every path, and it is what justified rewriting three inherited upstream tests that
asserted order across topics or QoS levels (`docs/PROVENANCE.md`): two
Subscription-Identifier cases accept either arrival order of their topic/property pairs,
and `TestMQTTv5OutboundTopicAliasMixedQoS` lets whichever QoS path arrives first bind the
alias. The affine shared-subscription QoS 2 path violates it (next section).

### Same-topic ordering on the affine QoS 2 path — PARKED EXPERIMENTAL DEFECT

**This remains a demonstrated defect, not a residual or a fixed item.** It is retained as
the experimental implementation record for
[issue #75](https://github.com/nberlee/mqtt-nats-broker/issues/75). The
2026-09-02 scope decision removed
the affine path from the supported alpha, so this is no longer an alpha blocker; it is
gathered under ROADMAP chapter P and becomes actionable only after a decision to invest in
shared QoS 2.

Same-topic QoS 2 messages delivered to a member of a Shared Subscription through the affine
path can reach the client **out of publication order**. This is **not** a bare MQTT
violation: MQTT-4.6.0-5 is conditional on an *Ordered Topic*, MQTT-4.6.0-6 requires ordered
treatment only for **Non-shared** Subscriptions, and §4.8.2 does not extend it to Shared
Subscriptions. Nor does this file promise ordering globally as a conformance claim — its
only conformance-level ordering statement is scoped to the Receive Maximum prompt-release
path. What exists is the **INTENDED implementation property** of the previous section,
stated for EVERY path: each topic-filter+QoS stream is meant to ride "a single ordered
carrier ... on a single dispatch goroutine". It justifies why three upstream ordering tests
were rewritten, so it is load-bearing for those. The affine path adds a SECOND carrier —
copies through a `$MQTT_Q2AFF_*` consumer on `$MQTT_out` — and so **violates the intention
rather than being excluded from it.** Its parked status is a product-scope decision, not a
claim that the behavior is acceptable or conformant with that intended property.

Reproduced from a **SINGLE publishing Client on one connection**, each QoS 2 handshake
completed before the next was sent — 2 inversions in 120 attempts under concurrent load. In
both, exactly one arbitrary message was transmitted first with DUP=0 while every other
followed in publication order with DUP=1. The evidence is the broker's own packet identifier,
minted immediately before the synchronous register gate and enqueue, on a subscription
`nats.go` dispatches with a single goroutine — so the harness cannot be the source.

Scope, as far as it is established: the affine shared-subscription delivery path. Plain
subscriptions had their own reordering route through admission abandonment (previous section),
a different mechanism; no other claim is made about them. Rate is
load-sensitive — 1 in 240 attempts under concurrent `full-suite` load, 0 in 40 unloaded,
which does not establish that load is necessary.

**Cause untested.** Three candidate mechanisms are already REFUTED — an AckWait
redelivery,
a fixture defect, and a register-store race between sibling callbacks — each by evidence
in
the tree. Since a subscription's callbacks are serialized, the reordering must already
exist
in the order JetStream OFFERS the copies. See
[issue #75](https://github.com/nberlee/mqtt-nats-broker/issues/75) before
proposing a fourth, and do not
weaken the ordering assertion that caught it.

**A passing experimental suite means
[issue #75](https://github.com/nberlee/mqtt-nats-broker/issues/75) did not
trigger in that run**, not that this
parked defect is closed. A failure is accumulated under ROADMAP chapter P and does not
invalidate the supported-alpha conformance result.

### Orphan reconciliation retains session-generation state without retirement proof

**[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) unit 2.**
Every orphan-sweep arm that can still destroy live session-generation
state requires the candidate generation to read NONCURRENT in its client's authority
(outstanding or retired, or of a lifecycle the registry reads RETIRED;
[issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)), and without that
proof it RETAINS. The reason is that the pass's own evidence cannot
support the destruction: a complete `$MQTT_sess` walk plus this broker's residents
establishes that nothing THIS BROKER can see names the generation, which a session live on
ANOTHER broker with no record satisfies equally — and a resume preserves the generation, so
such a session still uses those exact names. Destroying its state is payload LOSS.

**Three resource classes are retained where the proof is not observable:**

- a NONTERMINAL inbound QoS 2 hold on `$MQTT_qos2in`, carrying a full application payload,
  together with the `discarded` fence that is not written for it;
- an absent-generation in-flight register in `$MQTT.inflight.`;
- a `$MQTT_PUBREL_*` consumer on `$MQTT_out`, with every interest-retained PUBREL it
  holds.

**The retention lasts while the generation reads current or its standing cannot be
read.** A noncurrent generation stays provable for as long as its authority stands and,
once its lifecycle retired, from its registry shard, which is never deleted within the
recovery epoch, so a later teardown never makes an earlier generation unprovable. A
restart, or eviction from the bounded positive-only memo, costs only a read.

**Cleanup that does NOT need the proof still runs**, so this is not a blanket retain: once
the payload is authoritatively absent, an unchanged exact-sequence release claim is
deleted, and a terminal tombstone is reaped (confirmed delete, then an authoritative
absence read, then the claim). Neither can destroy a payload, and neither eliminates the
pre-existing post-proof paused-releaser residual recorded elsewhere in this document.

**One arm is deliberately UNGATED and out of scope**: `discardAbsentWinnerClaim`, which
commits `Discarded` for an affine winner whose record is absent. It is affine assignment
mutation, and [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s
supported-scope ruling of 2026-09-02 accumulates affine-only regressions under ROADMAP
chapter P rather than widening this finding. The census of gated arms is today's
enumeration and is **not** claimed to stay complete: no structural inventory guard
enforces it, because a primitive-only AST inventory cannot catch a new unsafe CALLER of an
already-inventoried destructive helper.

**The retained population also costs recurring WORK, and the PUBREL arm's share is
bounded per pass but not per rotation.** The arm takes no `$MQTT_out` listing: it discovers
RETIRED PUBREL names from their ownership records on the in-flight walk, which stops after
handing on 128 of them, so a pass costs at most the walk's 512 record reads and 128
session reads and consumer lookups (plus a delete where a consumer stands). What grows is
the rotation: it covers the whole `$MQTT.inflight.` record population (the outcomes and
closures of every unretired scope, every ownership record, registers, markers), and every
RETIRED `$MQTT_out`
name costs one lookup per rotation for the life of the epoch, almost always NotFound. So
a consumer resurrected under a spent name waits up to one rotation, and a rotation grows
with history. Eventual visitation holds only for an append rate the pass can serve against
BOTH the record budget and the 128-name allowance: the walk samples the stream's last
sequence per pass, so appends that permanently outrun it keep the cursor chasing the tail.
Fairness against such an arrival rate is not claimed. The complete session-record walk the
other arms need is a separate per-pass cost on another population, also unbounded.

**Why this is accepted.** A leak is preferred to a loss, which is the same trade course E
took below. No bounded variant exists from the facts available: a dead generation with an
absent record and a live remote generation with an absent record are observationally
identical to this pass, and waiting longer does not distinguish them; only the authority's
standing does. No stream gains a `MaxAge` or a message limit for
this, because their bound is implemented by deleting the acknowledged payload.

### The orphan sweep no longer reclaims an affine consumer by absence, and the leak is accepted

**[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) course E.**
`deleteOrphanQ2AffConsumers` was removed outright, so the sweep's
candidate-reclamation route no longer deletes a `$MQTT_Q2AFF_*` consumer. What replaced
it is nothing: the route is gone rather than guarded.

**Scope of that statement, precisely.** It is about the reclamation route, not about
reachability from the sweep. Teardown-marker adoption still runs `deleteTeardownTargets`,
which deletes `t.q2AffDur`, so a sweep pass can still cause an affine consumer delete. That
route is pre-existing and unchanged, and it is **not** claimed to be race-free: a won
`claimTeardown` authorizes proceeding with lifecycle teardown relative to the claimed record,
but it does not fence a stale same-affine-generation peer's `beginQ2AffOp` and create-only
claim CAS, so `discardQ2AffClaimsFor`'s scan can be outrun. That window belongs
to **[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)**,
with the proof-to-ack residual below behind its second half.

**Why there is no guarded version.** `$MQTT_out` is interest-retained, so deleting an
affine consumer destroys the acknowledged QoS 2 payloads it holds, and no positive
authorization for that delete is available. A retirement proof is structurally unavailable
— a generation's standing is about the **session** generation while the consumer is keyed
by an **affine** generation that outlives incarnations. Consumer metadata has the same
mismatch. `NumPending == 0` is an instantaneous observation, not a fence.
`discardQ2AffClaimsFor` installs no fence against future claim creation, so a stale owner
can create a fresh nonterminal claim after its verification scan. A record re-read cannot
distinguish "no session" from "a live session whose record is absent", and the
`ConsumerInfo.Created` instance fingerprint cannot see an **adoption**, since provisioning
is a create-or-update that leaves it unchanged.

**What leaks is an unbounded CORRELATED population**, not a consumer alone:

1. the `$MQTT_Q2AFF_*` consumer;
2. its interest-retained copies on `$MQTT_out`;
3. the claims on `$MQTT_qos2assign` whose copies remain present. `reapable` requires
   **both** `SourceAcked` and the copy to be authoritatively absent — "a copy that still
   exists keeps its claim, whatever else is proven" — and the old delete is what used to
   make those copies absent. The surviving `discardAbsentWinnerClaim` keeps **creating**
   this population, so it is not merely a pre-change shape.

There is **no automatic consumer backstop**: the affine consumer's `InactiveThreshold` is
deliberately zero and `$MQTT_out` refuses any `ConsumerLimits.InactiveThreshold`, so
nothing ages it out.

**It is not categorical, and the qualifiers are load-bearing.** Successful teardown
(`deleteTeardownTargets` still deletes `t.q2AffDur`), rollback and a successful unwind
remain authorized deletion routes; a consumer reaching one is still collected, and its
claims become reapable **once `SourceAcked` is also proven** — a consumer delete removes
only the copy-side blocker. **Adoption is not a deletion route**, but it is not inert
either: a completed delivery after it (`mqttFinishQ2AffineDelivery`) records completion,
confirms the copy acknowledgement and reaps the claim, and
`settleRetiredAffineRegister` can do the same on its own retired-register evidence. The
claim sweep also revisits such a claim every pass, though it cannot itself remove a
present copy.

**One class has no backstop at all, and it is stated as a class rather than a list**:
every authorized cleanup route that **fails** after dropping the durable or in-memory
reference, with no retry anchor. Its known members are the unused-path unwind's `dispose`
failure arm, `finishQ2AffineUnwind`'s failed consumer delete, and provisioning rollback's
failed minted-consumer delete. Each logs that the consumer is retained and must be removed
by hand.

**Why this is accepted.** The alternative is an unclosed destruction path for acknowledged
messages, which also manufactured
[issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)'s claim-without-copy
precondition. A leak is preferred to a loss, and
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) takes the same trade
for the general session classes — see "Orphan reconciliation retains session-generation
state without retirement proof" above.

### A retirement refuses rather than disposing under a live owner

The incarnation completion lease ("The incarnation completion lease" in
`docs/ARCHITECTURE.md`,
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)) re-mints the
generation only under a permit proving no client is bound and the incarnation's owners
have drained.

[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s fix (the lease
identity, the two-dimensional PUBREL classifier and sites 1 and 3 on that identity) adds
three new residuals: the no-licence half of the deleted-record shape (in the
deleted-record bullet below), the orphan-reconciliation retention leak with its unbounded
discovery cost (its own section above), and the **take-to-durable-handoff window** on the
licensed retirement's Will — an abnormal exit after `mqttTakeWillLocked` has consumed the
Will but before it is published or durably enqueued loses it. That third one is
deliberate: the Will backstop on that route recovers an exit BEFORE the take and is a
harmless no-op after it, and closing the remainder would need a claimed/completed handoff
with a stable outbox identity, refused as disproportionate for a window no comparable
route survives either — `reparkRefusedDiscard` already documents that a crash there drops
a parked Will, and the eviction worker's guard accepts trigger loss. Production has no
post-take abnormal-exit source on this route, and a real uncaught panic ends the process.
"Three" counts what the fix adds, not the total: several pre-existing residuals in the
same area are unchanged by it, the most important being the **post-proof paused-releaser**
residual on the inbound QoS 2 release path. That one is narrowed but NOT eliminated: the
classifier catches every retirement already durable when it runs, so what survives is the
suffix after it — a releaser that has passed the classifier and then pauses can still fan
out while a peer completes and reaps the same exchange. It is stated where it arises.

Three stated consequences of the mechanism:

- **A clean-start takeover is REFUSED while the incumbent has work outstanding.** A wedged
  owner — a route blocked in a synchronous socket write, or one waiting out a JetStream
  request's own timeout — holds its lease until the drain ceiling, and the ceiling's
  disposition is to reopen admission, leave the incumbent bound with its Will, socket,
  expiry and disconnect state untouched, and refuse the contending CONNECT. A v5 contender
  is TOLD, with a CONNACK carrying reason **0x89** and a Reason String, because the
  disposition is "retry" and a bare socket close would leave that inference to the client;
  3.1.1 has no such code and gets the close. The client retries and succeeds once the work
  completes. Availability degrades; nothing is disposed under a live owner. The displaced
  socket is deliberately NOT closed by that arm: closing it would be a takeover effect
  with no successor established
  ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)).
- **A displaced packet parked at the admission boundary is answered by nothing.** If
  the transition completes, the parked route is cancelled and its connection closed
  without a protocol response — the connection is being displaced, and the client's
  own CONNECT elsewhere is what it is waiting on.
- **A clean session's discard can be DEFERRED past the disconnect.** `[MQTT-3.1.2-6]`
  requires the discard, and it is still performed, but when the incarnation has not
  drained by the ceiling the obligation is parked and completed later — by the drain
  itself or by the next CONNECT for that client ID, which finishes it before doing
  anything else. In that window the session is resident but **non-resumable**: it
  reports no session present and its state is discarded before any reuse. What a
  client observes is a slower CONNECT, never resumed state from a session it asked to
  have discarded.

**A JetStream timeout abandons the WAITER, not necessarily the queued operation.** The
retirement waits for local execution — a route, a delivery callback, a timer fire — and
owes no wait beyond that owner's return. An operation already handed to the transport is
not held back, and what keeps it safe is a property of its target: an incarnation-scoped
or per-consumer-unique name a successor cannot recreate, an exact stream sequence, a
record write whose timeout marks the write uncertain (which refuses the discard until a
readback classifies it), the documented shared-group residual, or ordinary application
semantics for a user subject.

The teardown-owned release of shared group durables is **outside** this boundary: it is
retirement work created after the displaced incarnation has drained, not an effect derived
by an admitted displaced route. Its target is safe by a property of its own — a
`CONSUMER.DELETE` is issued only for an incarnation the group record has moved into
`retiring`, whose incarnation-qualified name no successor reuses.

### Shared-subscription QoS 2: affinity holds, against a non-atomic proof

A QoS 2 message the broker has started sending to a Shared Subscription member
now stays with that member. Ownership is a durable assignment claim on
`$MQTT_qos2assign`, elected by a create-only CAS per
`(group durable, source stream sequence)` and honored by every contender
indefinitely; the message is copied onto the owning session's own
generation-scoped `$MQTT_out` subject and delivered by a durable only that
session generation can read (`internal/mqtt/qos2_shared_affine.go`). So:

- UNSUBSCRIBE, disconnect, or the owner being the last holder of the group
  durable no longer re-offers the message to another member;
- the exchange completes with the client it began with when that client returns;
- if the owner's session ends, the message dies with it — which MQTT 5.0 [4.8.2]
  permits — rather than being redistributed.

One failure mode is outside the protocol's control and is recorded rather than
hidden: if the session's affine JetStream consumer is destroyed out of band,
`$MQTT_out`'s interest retention deletes the copies it still held, and delivery
of those QoS 2 messages can no longer be PROVEN. Because the affine side of an
assignment is recorded **before** its copy is acked, that outcome is
distinguishable from a *proven* delivery in the durable state alone — no broker
has to have witnessed the consumer disappear — and each affected assignment is
marked `Lost`: a terminal state that is deliberately **not** reapable, so the
record survives for an operator to find instead of being written off as a
completed delivery.

**`Lost` is what the broker can prove, not what necessarily happened**, and the difference
matters to anyone acting on the marking. The write order above is sound for the JetStream
copy acknowledgement and **not** for the client's PUBREC, which is answered earlier:
`mqttProcessPublishReceived` stores the correlated PUBREL before it reaches
`mqttFinishQ2AffineDelivery`. So a client may already have received and acknowledged the
PUBLISH while only the copy acknowledgement is unproven. The stored PUBREL names the
assignment it completes, and resolving that reference on resume records `PubRecProven`,
which outranks `Lost`. The five residuals that remain are stated below.

**The marking is not automatic.** `Lost` has exactly one writer in the tree,
`recoverQ2AffClaims`, and it runs on **the owning session's own resume**. While the record
is live and names the same generation, the orphan sweep skips every claim of that
generation by design, so an assignment orphaned by an out-of-band consumer destruction is
marked `Lost` only if that session comes back. A session that never resumes — which a
session expiry interval of `0xFFFFFFFF` permits — leaves it unmarked
([issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)). For an assignment
that never reached `materialized`, a contender taking the group redelivery restores the
destroyed consumer from the winner's record and materializes onto it, so the source is
released without the owner. For an assignment that DID reach `materialized`, nothing is
restored: a replacement copy could become a second PUBLISH for an exchange already past
PUBREC, so its source is still re-offered forever, because the group consumer sets no
`MaxDeliver`. That remainder is
[issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)'s **residual 8**, and
the sentence above still describes the resumed case only.

**[issue #69](https://github.com/nberlee/mqtt-nats-broker/issues/69), closed: a
reaped claim no longer strands its copy — with a re-scoped
guarantee.** What is guaranteed: no reaper deletes a claim on a copy reading older than
its own last write; no actor writes an incarnation-specific fact onto a claim
incarnation it did not observe; and every copy a materialization attempt proves present
is withdrawn once that attempt proves no claim of that copy's own incarnation remains to
authorize it.

What is NOT guaranteed. This is a RE-SCOPE of the same kind
[issue #67](https://github.com/nberlee/mqtt-nats-broker/issues/67)'s re-scope
records. The withdrawal is a **compensation, not an arbitration** — the claim lives on
`$MQTT_qos2assign` and the copy on `$MQTT_out`, and JetStream cannot commit a write to
both together (its atomic batches are per-stream), so no claim-side state can arbitrate a
copy-side store. The compensation can therefore be lost three ways, and in each the copy
is RETAINED rather than collected:

1. the attempt crashes between proving the copy present and withdrawing it;
2. the withdrawing delete is unconfirmed — **whether it failed definitely or
   indeterminately**, because no confirming read follows it;
3. the attempt's final claim observation is itself indeterminate, which retains the copy
   by design rather than guessing at it.

Two later events remove such a copy: the winner's ordinary session teardown, which deletes
the affine consumer and takes its retained copies with it; or, where a LATER incarnation
now holds the claim subject, the delivery gate disposing the superseded copy on its next
redelivery — a positive fact about a record just read, not an inference from an absence.
No orphan-sweep pass deletes that consumer for lack of a session record
([issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) course E). Where
neither of the two occurs — a session that keeps running, never resumes, and whose claim
subject no later incarnation claims — the copy is retained until an operator removes it or
[issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)'s stream-identity
remedy supplies the fact that would license collecting it. A retained copy is invisible to
the client: it is never published, because the delivery gate refuses a copy no live claim
of its own incarnation authorizes.

On the successful-PUBREC path, if the incarnation-fenced `AffineDone` write fails, the
affine copy remains unacknowledged and the register is durably rewritten as retired; the
immediate source-state probe sees the copy still live and removes neither. Orphan
reconciliation collects the resulting triple — the `$MQTT_qos2assign` claim, the retired
`$MQTT.inflight.` register and the copy — even under a live session record: the register is
durable evidence of a successful PUBREC, so under a live reference the sweep records
`AffineDone` from it, deletes the copy at its exact sequence with a confirmed delete,
reaps the claim and deletes the register last. Terminal claims of a live generation are
likewise reaped rather than left to an owner resume that may never come.

**What remains open in that area, stated with its direction.** Two populations:

- **A `materialized` assignment whose copy is gone** still waits for its owner. That is
  [issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)'s residual
  8, unchanged, and re-storing a replacement copy is refuted twice in
  the dossier.
- **A NONTERMINAL claim of a live generation whose source is authoritatively gone** is
  reconciled only by its owner's resume, and that is a proof rather than an omission. No
  fact an owner-independent pass could write there is both true and terminal:
  `AffineDone` would assert a delivery that never happened, `Lost` is unprovable without
  the payload and is never reapable, `SourceAcked` alone leaves the claim nonterminal,
  and `Discarded` is false while the session is live — and committing it makes a
  concurrent materializer withdraw an unpublished copy, because that materializer stores
  the copy BEFORE its own phase CAS, so no phase guard can see the store. So the claim,
  and any copy a late materializer gives it, are retained until the owner returns.

**A residual on the owner's own path, narrowed rather than closed.** `recoverQ2AffClaims`
does settle that nonterminal population, and its window is the final copy read to the
CAS — bounded RETRIES, not one round trip, since the transition may repeat load-and-CAS
up to three times. Within that window a dispatched materializer can store a copy the
transition then discards. The ordering (source read first, copy read LAST) and a
retry-time phase veto narrow it; nothing closes it, because the claim and the copy live
on different streams and JetStream commits to one stream at a time. It is narrowed
further in practice by `moveStartedSharedQoS2` dropping a message whose Message Expiry
Interval has elapsed BEFORE it elects or stores anything, so the actor that could store
the copy refuses to when the source expired.

**And a stated limit on shape refusal, in the direction it actually runs.** Every checked
transition and reap this reconciliation performs refuses a record failing
`q2AffShapePrecheck` — the sweep shape validator, the generation floor and the
direct-decision identity floor — inside the CAS loop, before any mutation. Those reject
the enumerated structural defects; they do NOT reconstruct the order in which this
broker's writers may set these fields. A self-consistent record that no supported writer
emits may therefore pass and be interpreted. Under the compatibility boundary no such
record exists, because no release produced one. The converse is not assertable: an
invariant of the form `AffineDone ⇒ materialized` would refuse a LEGITIMATE record, since
the delivery gate's `Discarded` arm records `AffineDone` before its phase arm is
reached.

**[issue #67](https://github.com/nberlee/mqtt-nats-broker/issues/67): the broker does not
release a source against a store response.** Because `$MQTT_out` is interest-retained, a
copy stored after its consumer is gone succeeds and keeps nothing. Every route to the
group source's acknowledgement therefore proves the copy with a presence check on the copy
subject and authorizes the release from `copyPresent ∨ AffineDone ∨ Discarded ∨ Lost ∨
SourceAcked`, refusing otherwise. A claim left nonterminal by that refusal is
**[issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)**'s to resolve;
refusal preserves the only recoverable asset, which is the unacked group delivery.

**The stated residual: a consumer deleted between the final proof and the ack.** The
guarantee is conditioned on a fresh but **non-atomic** observation, and that wording is
exact rather than cautious. The claim read and the copy read are separate JetStream round
trips, the copy lives on a different stream from the claim, and JetStream's
`CONSUMER.DELETE` carries no precondition field at all — so no finite check binds copy
existence to the acknowledgement that follows it. The interleaving, worked:

1. A broker proves the copy present on `$MQTT.out.q2.<hash>.<gen>.<claim-hash>`.
2. On a claim that was not already `materialized`, the broker then commits the
   `claimed`→`materialized` CAS — a load-and-CAS with a three-attempt retry budget
   (`mqttQ2AffClaimAttempts`), each attempt a further round trip.
3. An operator, or any other client of the JetStream API, deletes
   `$MQTT_Q2AFF_<hash>_<gen>`. Interest retention takes the proven copy with it.
4. The broker's confirmed group ack (`confirmSourceAckAndRecord`) commits, irreversibly
   releasing the group source.

**The window spans step 1 to step 4, and step 2 is part of it.** How much of step 2
depends
on the route, and only ONE route omits it entirely:

- The contender's foreign-materialized arm never enters `materializeQ2AffCopy`, so its
span
  really is the copy lookup and then the ack.
- An owner re-verifying an already-`materialized` claim still calls `advanceQ2AffClaim`,
  which **loads the claim** before finding the phase unchanged and skipping the write. The
  CAS is a no-op; the load is not.
- A fresh or on-behalf materialization pays the full load-and-CAS, retried up to three
  times.

The span is not zero. Such an assignment is left `materialized` with no copy and no
`AffineDone`, which is exactly the state `recoverQ2AffClaims` records as `Lost` on the
owner's next resume — so the outcome is retained as evidence rather than laundered,
subject to the resume caveat above
([issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)).

That discrimination holds **while the owning session record still exists**. If the
record disappears first — the session expired, or a broker died without tearing it
down — a legitimate teardown deleting the consumer and an out-of-band destruction
of it look identical, so orphan reconciliation records `Discarded` (which
MQTT 5.0 [4.8.2] permits) rather than `Lost`. A `Lost` flag already committed is
never automatically removed except by a `PubRecProven` a surviving PUBREL still
licenses (below); what cannot always be recovered afterwards is a loss
that occurred before the record vanished and that no broker had yet recorded. A
discarded assignment is itself retained until the source is proven closed, so
reaping it can never let a redelivery elect a second winner.

**What remains in this section**, therefore: the out-of-band consumer destruction above,
whose `Lost` marking depends on the owner resuming
([issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)'s residuals
1 and 8), and
[issue #67](https://github.com/nberlee/mqtt-nats-broker/issues/67)'s non-atomic
span between the final copy proof and the source ack. Both are stated
with their mechanism rather than a bound they do not have.

`mqttProcessPublishReceived` stores the correlated PUBREL before it records `AffineDone`,
so PUBREC → broker stop → out-of-band consumer destruction leaves
`materialized ∧ ¬AffineDone ∧ copy absent` for a message the client already answered. A
`Lost` recorded for that shape is untruthful but never a deviation: `Lost` releases the
group delivery without re-offering the message, and the handshake completes from the
independently persisted PUBREL. Recording `Discarded` for that shape is not available:
where a correlated PUBREL proves PUBREC it would merely be untruthful, but for the
undifferentiated shape, where nothing proves the client was reached, it would deprive a
client still owed the PUBLISH, and `[MQTT-4.8.2-4]` does bite.

The stored PUBREL now names the assignment it completes, as a bound
`(claim subject, copy subject)` pair, and `reconcileQ2AffPubRelProofs` resolves that
reference on resume before any loss can be inferred. A resolved reference records
`PubRecProven`, which outranks `Lost` in either arrival order, so even a `Lost` that won
a cross-broker race is corrected. PUBCOMP will not acknowledge such a PUBREL away while
its proof is unrecorded, and it keeps the packet identifier reserved while it refuses. A
duplicate PUBREL record under an identifier already tracked by a different record is
discharged before it is acknowledged, for the same reason. The loss diagnostic is emitted
only for a verdict that actually landed, so a proof winning the race no longer produces a
loss report with no loss behind it — and a proof that arrives AFTER a verdict was recorded
and logged retracts that report explicitly, since it also reaps the record that would
otherwise contradict it. The loss report itself is worded as provisional and the two lines
carry no guaranteed order, because the record rather than the log is the authority.

**Five residuals remain, each with its mechanism rather than a bound it does not have.**

- **A whole-bundle reset destroys the proof.** The PUBREL and the copy identity it
  names live on `$MQTT_out`, so a reset takes both, and a surviving `Lost` on the claim
  can no longer be corrected. Recreating `$MQTT_out` ALONE is no longer a supported
  operation and is refused at startup
  ([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)); what
  remains is the accepted-data loss a
  reset causes by construction, which coupling never fixed.
- **The reconciliation is not atomic with the consumer deletion.** Teardown records every
  stored PUBREL's proof before deleting the consumer that retains them, but a broker still
  serving the retiring generation can store a proof-bearing PUBREL AFTER that scan's last
  read and BEFORE the delete. That record dies with the consumer, and a `Lost` already on
  its claim is then uncorrectable. The window is narrow — it needs a stale broker
  completing a PUBREC inside the teardown's own delete interval — but it is real, and it
  is the ordinary late-proof case rather than the malformed-reference one below.
  **Closing it requires a durable mechanism, and a cheap one was refused rather than
  shipped.** A store-then-verify read of the generation's standing is REFUTED and must not
  be re-proposed: the verifying read is not crash-persistent, and the arm it would take
  does not clear an existing `Lost` anyway. Three candidate closures
  remain, each its own piece of work: a stale-serving predicate for the retiring AFFINE
  generation — which
  [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s closure
  does NOT supply, since its licence names the SESSION
  generation and the affine one outlives incarnations — after which the existing
  scan-before-delete suffices; a
  retention handoff that keeps proof records independent of the consumer; or a claim-side
  "PUBREL owed" intent with register-driven recovery.
- **A teardown carrying a MALFORMED carrier still loses it.** Session teardown now
  reconciles every stored PUBREL's PUBREC proof into its assignment BEFORE deleting the
  consumer that retains those records, and fails closed on a walk it could not complete or
  a claim it could not read — so the ordinary late-proof-then-teardown sequence no longer
  strands a `Lost ∧ Discarded` claim. The exception is a reference this broker does not
  write: it names no assignment that can be identified, so nothing can be recorded and no
  retry could ever succeed, and failing closed there would wedge the session's teardown
  forever. Such a record is destroyed with its consumer, with a diagnostic. The claim it
  could not name is `Discarded` regardless, which MQTT 5.0 [4.8.2] permits.
- **A permanently unreadable claim, or a malformed carrier, defers rather than
  resolves.** Recovery writes no loss verdict for that incarnation at all — an inference
  drawn from a search that failed is a guess — and PUBCOMP withholds its acknowledgement,
  holding one packet identifier and one Receive Maximum slot until the record becomes
  readable. Fail-closed, and an availability cost rather than a correctness one. Only
  this broker writes those headers, so a malformed one is corruption or direct backend
  manipulation, never something a client can send.
- **An authoritatively ABSENT claim is acknowledged, not withheld.** That is not
  fail-closed and is not claimed to be: with no record there is nothing for a later
  resume to report untruthfully, and withholding would hold the exchange forever on
  something that can never reappear.

**Residuals of on-behalf restoration itself.** A contender restoring a destroyed
consumer refuses, storing nothing and acking nothing, on: a record whose `Q2Aff` is not
exactly the canonical provisioning shape or whose variable fields are out of bounds; a
record carrying a teardown marker; an indeterminate consumer lookup or stream read; a
nonzero `ConsumerLimits.InactiveThreshold`; an unconvergeable immutable mismatch; and a
second storage conflict after one bounded retry. The owner's own recovery
additionally declines to retry while `$MQTT_out` carries a nonzero
`ConsumerLimits.InactiveThreshold`, because the retry would arm a deletion timer on
a durable the refused create had left untouched — so an operator who mutates that
limit after startup keeps today's inert provisioning failure rather than gaining a
reapable durable.

**That read is not atomic with the retry, and the remaining window is stated here
rather than narrowed again.** It requires all three of:

1. the owner's initial create meets the exact `MemoryStorage` immutable conflict
   against an existing affine durable, so the recovery is entered at all;
2. `$MQTT_out`'s `ConsumerLimits.InactiveThreshold` changes from zero to a
   **positive** value after the recovery has read the stream and before its retry
   is applied — which `validateOutStream` refuses at startup, so it can only be a
   stream mutated afterwards;
3. the retry is applied server-side, arming the durable's deletion timer, but its
   response is lost, so the recovery still reports failure.

If the client then stays disconnected through that threshold, the durable and the
copies it holds are reaped. **This is the same fate an ordinary owner create
already meets under that post-startup mutation** — it is not a new class of
debris. What the window removes is an accidental preservation that the storage
conflict itself was providing, and which came bundled with a session that could
never resume. Closing it is not available: JetStream's consumer create carries no
precondition, so nothing can fence the update against a concurrent stream change.

Three of the contender-side refusals leave debris worth naming. The teardown check
narrows but does not close its race, because consumer
creation has no precondition on the record's sequence, and **nothing reclaims a
recreated affine durable by reference any more**:
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) course E removed
`deleteOrphanQ2AffConsumers`. A stream update landing
between the inactivity pre-check and the create yields a nonzero effective threshold
that the returned-config arm refuses; a positive one leaves a durable carrying a
deletion timer, which that same limit later reaps, while a **negative** one leaves a
timerless durable that nothing reaps on a threshold, since there is none — ordinary
teardown deletes it, and there is **no sweep fallback behind that**: if the session
never reaches an authorized teardown the durable is retained until an operator removes
it, which is the course-E leak stated above. And restoration can still
keep nothing while `$MQTT_out`'s configured duplicate window has an entry for the
copy's stable `Nats-Msg-Id` from an earlier no-interest store; the validator waives
`Duplicates`, so that bound is operator-configured.

Packet-identifier continuity across a broker restart or failover is **not** a deviation,
here or on any other outbound path: a started delivery's identifier is durable and is
restored before the redelivery. See "Outbound in-flight identifiers" below.

**Scope.** Affinity is enforced by the brokers that consult `$MQTT_qos2assign`, which
is every broker serving the account — they all run this tree (see the Compatibility
boundary). It is stated as scope rather than as a rollout condition: a broker that did
not consult the claims could redistribute a started delivery another broker had
claimed, and there is no runtime capability gate that would stop it. That gate is
noted as a possible follow-up, not as a mixed-fleet accommodation.

**A record whose shared QoS 2 membership carries no affine generation is refused,
and nothing reclaims it.** No writer on this tree can produce that pairing, so it
can only have been written by a pre-release development broker. The same applies to
a persisted shared QoS byte outside 0..2, which the resume would otherwise clamp
into a live QoS 2 membership. Both are refused at
CONNECT, in the startup expiry sweep, at a fired expiry timer, and by the sweep's
shared validator (see "Session-affine shared-subscription QoS 2" in
`docs/ARCHITECTURE.md`). The residual is what the refusal costs, and it is wider
than that one session:

- The record is never resumed, never rewritten, never claimed and never deleted, so
  it and any consumers it names persist. Expiring it would destroy the state an
  assignment owed to a started delivery is arbitrated from, so that is the stated
  recovery rather than an oversight.
- **The affine half of the orphan QoS 2 sweep is suspended account-wide while it is
  present, and only that half.** The record carries qos-2 memberships while naming no
  affine generation, so it contributes no affine reference although the session it
  describes may own an affine consumer and outstanding claims; nothing can then prove
  which affine generations are still referenced, and `reconcileOrphanQ2AffClaims` is
  suppressed for every session in the account. (The retired affine **register** arm is not
  behind the gate.) Since nothing removes the record, that is permanent, and it is logged
  as a warning naming the recovery on every pass. **Inbound QoS 2 holds, outbound
  in-flight registers and PUBREL consumers keep being reclaimed**: the record's identity
  and generation are sound, so the references it contributes to the first two classes are
  complete, and the PUBREL class reads no reference at all (its licence is the name's
  RETIRED ownership). A record whose *identity* cannot be established — undecodable,
  unattributable, or carrying a malformed `Gen` — is the stronger case and still aborts
  the whole pass. Either way the recovery is the same: stop the account's brokers and
  reset the broker-owned `$MQTT_*` streams — all seven, which are one recreation unit.

Plain (non-shared) subscriptions no longer drop an unacknowledged QoS 1/2 PUBLISH
on UNSUBSCRIBE — see the next section.

### UNSUBSCRIBE completes what it started

An UNSUBSCRIBE that leaves started QoS 1/2 deliveries behind converts the
consumer into a **drain** rather than tearing it down
(`internal/mqtt/unsub_drain.go`). The durable and its delivery subscription
survive, already-started deliveries keep being redelivered and completed, and
messages published to the filter afterwards are discarded — the client
unsubscribed, so it is not owed them. This is what [MQTT-3.10.4-3] requires, and
it holds across a disconnect, a broker restart and a failover, because the drain
is part of the persisted session.

Only deliveries actually put on the wire are drained. One withheld by the
session's in-flight cap was never sent, so it is discarded rather than kept alive.
A re-SUBSCRIBE to a draining filter reclaims the drain instead of building a
second consumer beside it.

A fast-path QoS 1 delivery
([issue #244](https://github.com/nberlee/mqtt-nats-broker/issues/244)) is never a drain claim:
the QoS 1 checkpoint owns it, and the UNSUBSCRIBE lands a checkpoint naming it before the
subscription stops being stored. The drain stays, restricted, until the client's PUBACK
settles its source, and its packet identifier is held until then; after a crash the
checkpoint restores it at that identifier and the drain resends it with DUP set.

Residuals:

- **Offline backlog.** A drain's durable still holds interest in its filter while
  the session is disconnected, so messages published meanwhile accumulate in
  `$MQTT_msgs` until the next connection discards them or the drain is reaped.
  Bounded by the Session Expiry Interval and by storage capacity — global stream
  limits on `$MQTT_msgs` are refused at startup (they would evict undelivered
  messages), so no stream limit bounds it.
- **Stream-level consumer inactivity limits.** A drain must outlive an offline period, and
  `ConsumerLimits.InactiveThreshold` on `$MQTT_msgs` gives every consumer a deletion timer
  that no consumer config can opt out of. Where that limit is set — or cannot be read —
  the broker **refuses to drain**, and logs a warning naming the limit. The UNSUBSCRIBE
  does not tear the consumer down
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)): a started QoS
  1/2 delivery's obligation holds its source consumer, so the consumer is kept until that
  obligation ends and only then retired. The started delivery is still not RETRANSMITTED
  (its in-flight entry is purged), so [MQTT-3.10.4-3] is honored only where the client
  completes the delivery it already holds; a client that never answers leaves the
  obligation, and the consumer it holds, standing until its generation is discarded (see
  "A cancelled transmitted obligation retains its source consumer" above). Running
  `$MQTT_msgs` without a stream-level consumer inactivity limit is therefore a deployment
  requirement, exactly as it already is for shared subscriptions. The `$MQTT_msgs` startup
  validator deliberately adds no check here: the limit can be imposed *after* startup, so
  these runtime refusals remain the authority (the same field **is** a startup failure on
  `$MQTT_out`, whose affine durables must survive offline sessions — see "Stream
  prerequisites" in `docs/ARCHITECTURE.md`).
- **Per-consumer inactivity timers.** The broker creates every plain QoS 1/2 source
  consumer (and the PUBREL consumer) with NO inactivity threshold
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)), and has no
  option that would request one, so there is no per-consumer timer to clear when a drain
  is committed. Admission verifies the consumer's EFFECTIVE configuration as the server
  reports it and refuses a consumer an administrator armed — see "The
  supported-configuration boundary for consumer inactivity" above for what that snapshot
  cannot cover.
- **Plain QoS 1/2 durables are reconciled at CONNECT, and only there.** A
  resumed session verifies every plain QoS 1/2 consumer its record names —
  and recreates a reaped one under a fresh identity — **before the CONNACK**
  (see "Plain QoS 1/2 consumer reconciliation on resume" in
  `docs/ARCHITECTURE.md`), so an inactivity-reaped durable no longer leaves a
  silently dead subscription for the life of the session. What remains:
  - No backlog is *guaranteed recoverable* across a reap: the replacement is
    `DeliverNew`, the reaped consumer's pending went with it, and while
    messages published after the reap may survive because an overlapping
    consumer retained them, no cursor proves which of them the reaped
    consumer was owed. The gap is logged, not replayed.
  - Deliveries the reap destroyed surface as reserved identifiers or reported
    loss, never as completion.
  - An indeterminate verification **refuses the CONNECT**: the client must
    reconnect. Live re-SUBSCRIBE is not a recovery mechanism.
  - Out-of-band consumer deletion mid-connection is not detected;
    reconciliation happens at CONNECT. The same applies to the narrow window
    in which an inactivity reap has already been decided inside JetStream but
    not yet performed: interest registered after that decision cannot revoke
    it, and the lookup still reports the consumer present, so it is trusted
    for that connection and repaired at the next one.
  - A re-SUBSCRIBE that adopts a drain whose durable was reaped inherits a
    dead entry until the next CONNECT repairs it.
  - A backlog delivery that runs out its restore-verdict wait (reconciliation
    slower than min(AckWait, the wait cap)) is redelivered rather than delivered
    in place:
    it is still marked a first transmission, but it can arrive **after**
    messages that were pushed later. Ordering across a redelivery is not
    preserved — the same residual any AckWait or NAK redelivery carries.
  - A message JetStream pushed into a reconciliation subscription that the
    broker then loses to a crash is redelivered only after AckWait. Its DUP flag
    is the exchange's own recovered transmitted state, never the JetStream
    delivery count
    ([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)): DUP=0
    for a delivery never attempted, DUP=1 for one that was or may have been.
  - A backlog large enough to exhaust the NATS client's per-subscription
    pending-byte limit while deliveries are parked on the restore verdict has its
    excess dropped by the client library before the broker sees it. Nothing is
    lost — the messages were never acknowledged, so JetStream redelivers them
    after AckWait, without the prompt NAK, since the broker never got the chance
    to record them as withheld. DUP follows the exchange's transmitted state as
    above, not the redelivery.
  - A resume refused **before the grant point** leaves the session's Session
    Expiry Interval and Clean flag untouched, in memory and in the record:
    they are applied only once every check that could refuse the CONNECT has
    passed. Its expiry clock does restart from the refused connection's close,
    as it does after any network connection ends, so a client that repeatedly
    fails to complete a resume keeps its session alive for as long as it keeps
    trying.
  - The exception is the last step: once the granted terms are durably
    stored, a **failure to write the CONNACK itself** leaves the session
    running under them even though the client never saw the acknowledgement.
    Undoing them there would mean repairing a record that was correctly
    written, so the session keeps the terms its client asked for and the
    client re-grants them on its next connection — which, for a requested
    interval of 0, means the session ends at that close exactly as the client
    requested.
  - Filter subscription restoration runs before the success CONNACK, and a filter it
    cannot install **refuses the CONNECT**
    ([issue #54](https://github.com/nberlee/mqtt-nats-broker/issues/54), see
    `docs/ARCHITECTURE.md` "The restore gate"); an accepted session never has a
    filter skipped behind it.
  - **A filter that can never be restored refuses every resume.** The reachable
    cause is a subscribe permission revoked since the filter was saved: the raw
    subscription install fails deterministically, so each `Clean Start = 0`
    CONNECT is refused. That is deliberate — the alternative is a Session-Present
    connection that silently never delivers, which is the defect — and it is
    recoverable two ways: the operator restores the permission, or the client
    connects with `Clean Start = 1`, which discards the session and succeeds. A
    v5 client is told the reason (0x83, naming the filter); a 3.1.1 client sees
    only the close. Each refused attempt also restarts the session's expiry clock
    from its own close, as any ended network connection does, so a client that
    keeps retrying keeps the session alive.
  - **A shared QoS 0 message can be swallowed during a resume's restoration.** A
    restored shared subscription holds NATS queue-group interest from the moment
    it is installed, and nothing may be transmitted until the verdict OPENS, so a
    QoS 0 group message selected for that member in the window is dropped where
    another live member would otherwise have received it. QoS 0 only, at-most-once
    and best-effort. The window is the pre-CONNACK restoration — O(filters)
    JetStream round trips and, under auth passthrough, possibly one flush per
    filter — **plus the interval between the CONNACK write and the open**, which is
    a channel close and therefore negligible but not zero. The window ends at the
    open rather than at the CONNACK deliberately: opening first would let a woken
    delivery race the CONNACK write and reach the client ahead of it, violating
    [MQTT-3.2.0-1]. For a **plain** filter the same drop happens, because no raw
    subscription exists in that window at all.
  - **A QoS 1/2 delivery withheld by a REFUSED resume can still wait out AckWait.** The
    refusal wakes every withheld delivery so it can record itself, then releases the
    session's ownership gate, so a reconnect can bind before a woken callback runs. On a
    delivery subscription the refused connection's close DRAINS, such a callback records
    its marker for the successor's resume, or is NAKed by its writer
    ([issue #170](https://github.com/nberlee/mqtt-nats-broker/issues/170)). A
    reconciliation subscription the refusal's own cleanup removes (`unsubscribePhase`,
    `sweepUnadoptedPhaseSubs`) is unsubscribed, never drained: a callback of it woken after
    the successor's resume read the markers records a marker that is neither read by that
    resume nor NAKed by a drain handoff, and it waits for a freed slot, the next resume or
    AckWait.
    DUP is derived from the durable unsent marker at one site, so a stale woken callback
    cannot make a first transmission carry it
    ([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)).
    It still waits for AckWait when the push never reaches a callback:
    the refusal's sweep unsubscribes the reconciliation subscription it did not adopt, and
    the NATS client discards a delivery still queued on that subscription without
    dispatching it. The durable survives and the message stays owed, but nothing was
    withheld to record, so it too waits for AckWait.
    This sweep is an unsubscribe, not a drain, and its AckWait delay is
    [issue #54](https://github.com/nberlee/mqtt-nats-broker/issues/54)'s own residual.
  - **A shared QoS 1/2 delivery loses that marker even without the rebind race.**
    The ordinary close of the refused connection runs `purgeSharedPending`, which
    removes withheld markers for shared durables — deliberate behaviour that stops a
    resume NAK-stealing group messages. It gives up only a shared delivery PROVEN never
    transmitted (withdrawn through the ordinary door); a possibly-transmitted one keeps
    its identifier and custody, since a disconnect is not client completion. It does not
    depend on any interleaving. Fixing it means changing what a disconnect does to
    shared pending state, which is not
    [issue #54](https://github.com/nberlee/mqtt-nats-broker/issues/54)'s.
  - **A timed-out affine gate wait returns its copy unacknowledged.** An affine QoS 2
    copy that reaches its callback before the CONNACK waits, and a wait that runs out
    returns the copy unacknowledged. Its redelivery takes DUP from the durable
    per-identifier send-intent fact, never from the JetStream delivery count
    ([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)).
    Waiting rather than dropping is what keeps the ordinary case out of this population.
  - **A displaced broker can acknowledge and serve, and the window has no upper
    bound.** Nothing at the CONNACK proves this broker still owns the record: the
    accept CAS arbitrated one instant, restoration only aggregates local failures,
    and an unchanged lifetime, an already-recorded affine consumer and ordinary
    shared restoration all write nothing. So a peer can take the record while this
    broker restores, and this broker still sends its CONNACK and serves until the
    eviction closes it; a displaced broker whose restoration fails refuses. Inside
    that window a group message selected for the displaced member is dropped rather
    than transmitted to its stale connection. Convergence rests on the
    session-record watch and the record-state backstop; the backstop's interval
    (15 minutes by default) is the **first opportunity**, not a bound — a busy or
    refused pass defers the decision to a later one.
    [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) owns the consequence
    and its remedy is what would bound it.
  - A live re-SUBSCRIBE that matches a **stale unmatched `Cons` entry** (an
    entry with no corresponding subscription, which the reconciliation
    deliberately does not verify) likewise installs no delivery interest and
    stays unavailable until a subsequent CONNECT reconciles it.
- **A stale source re-offer after an exchange's in-memory PUBREL-phase entry is released
  ([issue #117](https://github.com/nberlee/mqtt-nats-broker/issues/117)).** For
  ordinary source deliveries the broker declines a fresh allocation while the
  source is represented by an in-memory PUBREL-phase entry, and a send section open when the
  client acknowledges its PUBLISH does not write. PUBCOMP carries that representation in a
  terminal reservation until its release: normally after confirmed terminal cleanup, or at
  PUBCOMP in the locally held action and retained-reoffer arms. A stale offer dispatched
  before JetStream processed the source acknowledgement (a dispatched redelivery is not
  recalled), but reaching admission after that representation has been released, can be
  admitted as a fresh delivery if no other existing guard suppresses it, and the client then
  receives the payload a second time. Terminal cleanup may still be owned elsewhere at that
  point. The schedule needs the source durable's delivery callback held across the PUBREL
  delivery and the client's PUBCOMP round trip, through the reservation's release. Closing
  it would need a separate queue-boundary mechanism (declining a source for the offers
  already queued on its subscription when the acknowledgement was confirmed), which is not
  built. The experimental session-affine class keeps its existing order. See "An
  acknowledged PUBLISH is not sent again" in `docs/ARCHITECTURE.md`.
- **A drained QoS 2 source is held until its PUBREL is proven.** An ordinary QoS 2
  PUBREC acknowledges the stored message as soon as the PUBREL is stored. A
  *drained* one does not: on the interest-retained `$MQTT_out` a store with no
  consumer succeeds while keeping nothing, so the claim is released only once the
  PUBREL has been delivered, or found present at its sequence by the resume
  barrier. The cost is one redelivery of the source in the rare case where the
  store landed but its delivery did not; the alternative is losing the message.
- **A drain carrying a past-PUBREC intent holds its filter
  ([issue #96](https://github.com/nberlee/mqtt-nats-broker/issues/96)).** A QoS > 0
  re-SUBSCRIBE to that filter is answered with `0x80` until the drain is retired,
  because adopting it would drop the drain's per-sequence state and let the
  still-unacknowledged source be re-offered as a fresh PUBLISH of an exchange the
  client has already answered. A **QoS 0** re-SUBSCRIBE is unaffected, and a drain
  holding only PUBLISH-phase claims is still adopted normally.
  - **No backlog retention is guaranteed during the refusal.** An unclaimed fresh
    delivery that reaches the drain callback is acknowledged outright and lost; but
    a barrier-skipped drain has no source subscription and a saturated
    `MaxAckPending` can stop messages reaching the callback at all, so stored
    messages may equally accumulate. The broker promises neither outcome.
  - **The release is retirement, not a client action.** A failed PUBREL recreate or
    an incomplete resume scan defers it to another resume, and a client that never
    acknowledges its remaining drained deliveries can hold the filter refused for
    the life of the session — though only where those claims also survive
    reconciliation, since a resume that proves a source absent prunes the claim and
    retires the drain with no client action at all. An **unusable-identity** hold is
    operator-only and no resume repairs it.
  - **At fork repair the refusal is not retried.** A held sid refuses the two
    destructive rows of the transition table, and the merge counts the whole filter
    as a conflict, so the candidate change — including otherwise applicable
    companion and option changes — can remain unapplied once the accept save lands.
    The client must re-issue the operation. Same residual class as the existing
    `draining -> draining, differing` conflict.
- **A drain whose claimed delivery's register release is outstanding holds its filter
  too ([issue #244](https://github.com/nberlee/mqtt-nats-broker/issues/244)).** A QoS 2
  delivery claimed by an UNSUBSCRIBE while its send section was open, and then discarded
  as never sent (Maximum Packet Size, Message Expiry), leaves its register to the drain's
  finalizer. Until the claim's removal lands, a QoS > 0 re-SUBSCRIBE to the filter is
  answered with `0x80` and fork repair refuses the two destructive rows, because adopting
  or dropping the drain would leave the register to no owner. While storage refuses the
  claim-removal save the refusal lasts as long, and re-offers of the claimed source are
  withheld rather than sent under a new identifier. The client must re-issue the
  SUBSCRIBE once the removal lands.
- **Drain retirement proves disposal before releasing the sid, with one stated
  residual.** Retirement releases the sid and closes the delivery path
  under **one** `sess.mu` hold — `sub.mqtt.closed` is set together with the map drop —
  so an already-dispatched delivery callback cannot pass its checks after map removal
  and reach ordinary PUBLISH processing. That closes the disposal route to the same
  duplicate PUBLISH
  [issue #96](https://github.com/nberlee/mqtt-nats-broker/issues/96) closed
  through adoption. The drain object is **terminally**
  marked, so neither a SUBSCRIBE rollback's shallow snapshot, nor the resume's restore,
  nor the two-map re-insertion helper can hand it back to
  this session object. The drain does not delete its consumer: its confirmed omission is
  the disposal decision, handed to the session's retirement owner, which retires the name
  and performs the classified delete once nothing holds the consumer
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7c-lc; see
  "Retirement and disposal" in `docs/ARCHITECTURE.md`). Reconciliation's direct
  consumer-absent removal refunds its local consumer charge on a proven-landed save.

  One residual remains, and it is a real limit rather than a restatement:

  - Terminal retirement is scoped to the retiring **session object**, not to the
    incarnation: a record restore builds a new session object while preserving the
    generation, so a fork sibling's record that still names the drain can rebuild it on a
    fresh `*mqttDrain`, and the disposal the retiring object decided can delete that
    rebuilt consumer. Closing it would need a retirement fact a *sibling's* record could
    see, which no record of ours can supply.
- **A drain whose completion is retried after a failed save keeps its consumer until
  resume settlement or generation disposal
  ([issue #126](https://github.com/nberlee/mqtt-nats-broker/issues/126)).** When
  the save that removes a drain's
  last claim fails, the retry belongs to the terminal-source continuation, which is armed
  with no connection (`holdTerminalSourceLocked` calls `armTerminalRetryLocked(nil, ...)`).
  Its drain finalize therefore reads a zero removal entitlement, the removal mark accepts
  it, and the disposal correctly refuses to record a decision no accepted entitlement made
  and leaves the consumer for recovery, against the drain's own invariant that the
  removal is recorded under the deciding connection's entitlement or not at all. The
  observed exchange completes and releases resources in-session; it does not demonstrate
  false non-transmission, lost completion authority, or conflicting delivery under C1. The
  retained consumer is a supported-feature liveness/storage defect. Under
  `InterestPolicy` the retired drain consumer keeps retaining later publications that
  match its filter until the generation's next accepted resume settles it
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7f) or
  the generation is disposed of; no fixed time or storage bound is claimed while the
  session continues. Characterized by the injected arm of
  `TestRecoveredDrainClaimRetiresDespiteAFailedSave`, which gets no credit for
  in-session disposal after the failure; since format 3 its exchange is an MQTT 5.0 QoS 2
  one ended by a failed PUBREC, the register-backed end of a drained delivery, because an
  ordinary QoS 1 drained delivery takes the fast path, which the QoS 1 checkpoint owns
  rather than a drain claim ("UNSUBSCRIBE completes what it started"). The mechanism is
  in code the
  [issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99)/ [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)
  close-out leaves unchanged against `d784cdb`; it was observed with that change applied
  and not separately reproduced on `d784cdb`. It needs a failed last-claim removal save.
- **A live SUBSCRIBE reclaims a drain that cannot deliver.** A resume can leave a
  drain with no delivery subscription — CONNECT withholds source interest from
  **every** QoS 2 drain when PUBREL subscription setup fails, including drains holding
  only PUBLISH-phase claims that no hold covers, and a restore whose own
  `processQOS12Sub` failed leaves the same shape. A QoS > 0 re-SUBSCRIBE over such a
  drain installs its delivery subscription and adopts it in one step, with the
  terms the client asked for, or answers the filter `0x80`.

  A **barrier-skipped** drain is not in this population: every durable in the PUBREL
  barrier's skip set is intent-bearing by construction, so
  [issue #96](https://github.com/nberlee/mqtt-nats-broker/issues/96)'s hold
  refuses its adoption for as long as the drain object
  exists.

  Two residuals remain:
  - **An already-empty drain reference whose removal write definitely failed is retried
    only by the next resume.** `recoverDrains` revisits it before its no-plans return,
    subject to that pass's own eligibility and skip guards, but there is no periodic pass:
    a connection that never resumes **can** hold that reference, and its consumer, until a
    later adoption or the session's destruction ends it. The failure mode is a retained
    reference, never a lost message.
  - **A closed-but-present delivery subscription under a live `cons[sid]`.** A QoS 0
    downgrade closes the delivery while deliberately keeping the consumer entry until the
    packet's **final-update boundary** — later than any per-filter occurrence — so one
    SUBSCRIBE packet carrying the same filter at QoS 0 and then at QoS 1 reaches the
    existing-consumer arm with a closed subscription and a deferred delete still scheduled.
- **Scope.** A drain survives because the brokers that read the `Drains` record field
  exclude its durable from the orphan sweep's candidates and hand it to teardown as
  this session's own — and that is every broker serving the account, since they all run
  this tree (see the Compatibility boundary). It is scope rather than a rollout
  condition: a broker that did not read `Drains` would let its orphan sweep delete a
  drained durable and lose its started messages, and there is no runtime capability
  gate that would stop it. Same class as the affine scope above.
- An unbounded drain is deliberate: a client that never acknowledges holds one
  durable per drained filter until its session ends.

Shared-subscription QoS 1 redistribution to another member remains permitted. The
QoS 1/2 → QoS 0 re-SUBSCRIBE downgrade replaces a subscription rather than removing
one, and it drains that subscription's started deliveries exactly as a removal does —
see "A QoS 0 re-SUBSCRIBE drains rather than destroys" below.

### A started exchange keeps the QoS it was first transmitted at

A subscription's maximum QoS is an input to a message's **first** transmission and to
nothing else. A re-SUBSCRIBE may replace a filter's maximum QoS at any time
([MQTT-3.8.4-3]) and must not interrupt a publication already in flight, so once
transmitted a message's QoS is a property of that exchange and every retransmission
carries it unchanged. Both directions are honored: a downgrade does not abandon a
QoS 2 handshake, and an upgrade does not drive a PUBREC whose slot transition the
CAS refuses.

**Two limitations are stated rather than implied.**

- **The replacing allocation keeps the inherited exchange but does not serve it on this
  connection.** Where a register for the same delivery already exists, written by
  another broker, an admitted replacement **preserves the occupant's QoS** and a
  successful confirmation threads the QoS the record actually landed holding back onto
  the pending entry. A cancellation before confirmation that meets a landed
  register-only replacement destroys nothing: the cancelled placeholder goes, the
  identifier stays excluded and the custody ledger keeps the exchange's charge. A store
  that fails after adoption with the allocation still uncancelled keeps the identifier
  excluded until a confirmed absence settles it and, when the attempt may have landed,
  withholds the source's offers under admission continuity (the residual "An admission
  that may have landed withholds its source rather than doubling it" above); one
  cancelled while its store was in flight is settled by the cancellation's own durable
  rung. In both cases no live entry is rebuilt for
  the inherited exchange on this connection: it is neither retransmitted nor enrolled in
  a drain there, and the next resume restores the register as a possibly-attempted
  delivery. While the replacement's store is unconfirmed, a client's PUBACK or PUBREC
  for the inherited exchange is declined, and nothing replays it. The closed analysis is
  [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)'s and
  [issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99)'s.
- **Shared-subscription QoS 2 is not covered.** An effective-QoS-2 shared delivery
  branches into the affine move before the identifier is allocated, so that route is
  untouched. Shared subscriptions are capped at granted QoS 1 for the alpha, so the
  route is outside supported scope.

### A QoS 0 re-SUBSCRIBE drains rather than destroys

[MQTT-3.8.4-3] requires a SUBSCRIBE carrying a topic filter identical to an existing
non-shared subscription's to **replace** that subscription, and [MQTT-3.8.4-4] forbids
interrupting the flow of publications. So a re-SUBSCRIBE at QoS 0 over a live QoS 1/2
subscription may neither be refused nor made to wait, and the QoS 1 or QoS 2 exchanges
the broker has already transmitted on that filter must still complete.

The downgrade converts its consumer into a **drain** instead of deleting
it: the durable and its messages survive, the started exchanges are retransmitted and
completed under their original packet identifiers, and the QoS 0 filter is served by the
raw subscription — so a fresh message reaches the client once, at QoS 0, while the drain
discards its own copy. A QoS 2 exchange already past PUBREC completes through the drain's
own PUBREL machinery. The membership at QoS 0 and the drain are written in **one** record.

**What it does not claim, each stated rather than implied.**

- **A stream-imposed consumer inactivity limit disables it.** A drain must outlive an
  offline session, and `ConsumerLimits.InactiveThreshold` on the messages stream gives
  every consumer a delete timer it cannot opt out of — reaping a drained durable takes
  its started deliveries with it, because the stream is interest-retained. Where one is
  set, or cannot be read, the downgrade falls back to the destructive teardown and logs
  what it costs. The identical limitation applies to UNSUBSCRIBE and is stated above.
- **The CONNECT restore path is covered too, by a boundary of its own.** A session can hold
  a QoS 0 membership *and* a live consumer entry for the same filter — what a failed drain
  adoption leaves behind. Resume reconciliation skips QoS 0 memberships, so the restore
  reaches the existing-consumer arm; there it defers the delete, and a restore-side
  boundary converts the consumer into a drain and makes that durable before anything is
  torn down; `restoreDrains` then
  gives the drain source interest as it does for any record-restored one. A
  stream-imposed consumer inactivity limit disables it there exactly as it does for the
  live path, and the destructive teardown stands. The drain keeps QoS 0 — the value its
  membership actually has — and the retransmission takes each exchange's QoS from that
  exchange's own in-flight register, so a QoS 2 exchange completes through PUBCOMP under
  a QoS 0 membership. See "A CONNECT restore is the third entry point" in
  `docs/ARCHITECTURE.md`.
- **Missing exchange-QoS evidence on a QoS 0 drain.** For a claimed drained sequence whose
  drain delivery QoS is zero, if no identity-matched pending PUBLISH entry supplies nonzero
  exchange QoS, the PUBLISH callback withholds before allocating a packet identifier or
  storing a new in-flight register. This refusal does not acknowledge the source, release
  an existing register, or clear the claim. Missing evidence is not treated as proof that
  the exchange completed; existing PUBREL and recovery paths retain their own authority to
  advance it.

  This can retain state indefinitely. In particular, a restore-converted QoS 0 drain can
  complete a QoS 1 exchange with the client, release its register, and then definitely fail
  the save removing its claim. The restored claim, durable consumer and source message can
  remain retained even after storage recovers and across reconnects or restarts. The
  broker provides no automatic repair for that state; clearing the session discards the
  retained session state rather than completing an outstanding exchange. Positive-QoS
  drains retain their existing behavior.
- **A retransmission's Subscription Identifier and Retain As Published come from the
  membership that survives.** A restore-converted drain has no subscription to copy delivery
  options from, so those two are taken from the record's current values for the same filter.
  Where the outstanding exchange was started under a different grant, its retransmission can
  carry a different Subscription Identifier from its first transmission. The exchange's QoS
  is *not* treated this way — it comes from the exchange's own register — and No Local is
  not applied to a claimed drained sequence at all, because that arm acknowledges the source
  and would destroy a message the client is still owed.
- **A send already admitted past the delivery barrier is not retracted.** Cancelling the
  not-yet-transmitted allocations at the filter's staging keeps that window from widening
  across the packet; it does not close it.
- **A withheld marker is not crash-safe.** The record that a cancelled or cap-withheld
  delivery was withheld lives in memory, so a process crash loses it and that delivery is
  re-offered at AckWait rather than by a freed slot's NAK. Its DUP flag does not depend on
  the marker: it is the exchange's transmitted bit
  ([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)).
- **"Transmitted" means what the drain's existing classification means.** Register
  confirmation and actual transmission are not equivalent; the exchanges preserved are
  the ones that classification enrols, and the existing transmission and DUP residuals
  stated elsewhere are retained rather than narrowed.
- **A destroyed downgrade's durable is unnamed but not unowned from the confirmed save.**
  The consumer reference leaves `sess.cons` at the packet's final-update boundary, so that
  the record carrying the QoS 0 membership does not name a durable the packet then deletes.
  Between that save and the teardown the durable is named by neither the record nor the
  session, but its name stands LIVE, and no orphan sweep — a **peer** broker's included,
  whose sparing pass cannot see another broker's resident sessions — deletes a durable whose
  name is not RETIRED
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)). The
  packet's own teardown records the disposal decision and
  the retirement owner retires the name and deletes the durable.
- **On an AMBIGUOUS landed save the durable loses its prompt cleanup path.** The packet
  returns before its deferred-delete loop and a destructive downgrade registers no
  continuation, so the record lands carrying the QoS 0 membership while the durable is still
  alive, named nowhere and LIVE. No orphan sweep reaps it. Convergence is the session's
  **next accepted resume**, on any broker: its tenure settlement decides a source consumer
  provisioned under a tenure that no longer serves and named by nothing the serving tenure
  holds, and the retirement owner retires it. A session that never resumes keeps the durable
  until its end discards the generation; until then the durable keeps its filter's messages
  on the interest-retained stream.
  - **Convergence is demonstrated for a broker that is gone, up to a completed graceful
    shutdown.** The cross-broker fixtures stop the owning broker, await its shutdown
    lifecycle to completion, and resume on the peer — in both orderings, resume before the
    stop and stop before the resume — with the peer's sweep withholding the LIVE name
    throughout. An **abrupt** loss of the process is not exercised, because it is not
    constructible in an in-process harness, so nothing here is claimed about an ordering
    only an abrupt death produces.
  - **The session's `MaxAckPending` charge IS recovered, by the resolution rather than by
    the sweep.** Proving those bytes durable runs a refund-only landed continuation for
    every released durable, so the resident session does not keep a charge no consumer of
    its own can spend — a charge nothing gives back would cost a subscription slot for the
    life of the session, refused at the aggregate ceiling. The continuation gives back the
    charge and nothing else: no `Cons` entry returns, and the **durable** is still the
    retirement owner's. A **forked** or **foreign** verdict discards the continuation,
    which is correct, because the session is then being disposed of rather than kept.

**One deliberate deviation.** When a replacement preserves an occupant's QoS and that
occupant was in fact never transmitted, the resulting first transmission carries a QoS
the current grant no longer matches, deviating from [MQTT-3.8.4-6] / Spec5 [3.8.4-8],
which require the delivered QoS to equal `min(published, granted)`. The replacing writer
cannot prove the occupant was never transmitted — a cancellation may live only as a
nonce in the session record — so the alternative is to destroy the only durable trace of
what the client may already be holding and abandon an exactly-once handshake. A
graded-QoS inaccuracy on one message is preferred to duplication or loss. The trigger is
the replacement uncertainty window. **What is guaranteed is narrower than "for that
exchange's lifetime":** the admitted replacement preserves the occupant's QoS byte, and a
successful confirmation threads the QoS the record landed holding back onto the pending
entry. What happens to the inherited exchange after a cancellation or a failed store
is stated in the replacing-allocation limitation above.

**A cancellation of the replacing allocation does not free the identifier.** A
cancellation is not evidence that a PUBLISH was never sent
([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90): the release authority
admits a never-transmitted release only on the allocation's standing unsent marker), so a
cancelled register is classified by its marker like any `publish` register (and, by
recovery, as possibly attempted when an output token stands beside the marker), and a
register-only replacement, which mints no marker, reads possibly-attempted. A cancellation
that meets a landed register-only replacement leaves the register in place and keeps the
identifier excluded, and the custody ledger holds the identifier until the exchange ends.
The guarantee this section states for the deviation is still confined to the **QoS byte**.

**A delivery carrying no per-exchange QoS evidence is withheld, not guessed at.** The
identifier stays reserved and the source is not acknowledged. An audit of the removal
sites found none that leaves a source mapping behind a missing entry, so the arm is
believed defensive — but that is an audit result, **not a proof of production
unreachability**, and the behaviour is exercised only by an injected fixture. Where it is
reached the delivery stalls rather than going out at a QoS nothing established, and the
stall is not promised to end at the next resume: only a recovery that rebuilds the entry
from the record clears it.

### Outbound in-flight identifiers survive a restart and a failover

An unacknowledged outbound QoS 1/2 delivery is re-offered under its **original**
packet identifier after a broker restart, a failover, or a resume on a different
broker — not only on a same-process reconnect. [MQTT-4.4.0-1] requires exactly that,
for PUBLISH and PUBREL alike, and it now holds on every outbound path: plain
subscriptions, shared-subscription QoS 2, and drained filters.

The identity is durable. A started PUBLISH-phase delivery has an **in-flight
slot** in `$MQTT.inflight.` naming its packet identifier and source delivery, and
the PUBLISH is not transmitted until that record is confirmed. At PUBREC the same
slot is re-phased and remains the identifier's owner through terminal cleanup; the
correlated PUBREL record is durable phase evidence and payload, not a second owner.
On resume both are read back before any source interest exists, so the redelivery
reuses the identifier the client is holding and a fresh allocation cannot collide
with one. See "Outbound in-flight registers" in `docs/ARCHITECTURE.md`.

Residuals:

- **An ordinary QoS 1 delivery keeps its identifier across a crash or a resume elsewhere
  only when its checkpoint carried it** ([issue
  #244](https://github.com/nberlee/mqtt-nats-broker/issues/244); `docs/ARCHITECTURE.md`,
  "The QoS 1 fast path"). Since format 3 an ordinary QoS 1 delivery has no in-flight
  register. Its packet identifier survives a crash or a resume on another broker when the
  delivery is in the QoS 1 checkpoint the resuming broker accepted and no other
  exchange's durable custody holds the identifier; while the durable identifier inventory
  is incomplete, or another owner holds an entry's identifier or source, that entry is not
  restored: the accepted checkpoint stays its owner (each later snapshot carries it), its
  re-offers and later first deliveries of its durable wait, it holds a Receive Maximum unit,
  and it is installed at its identifier once its owner is resolved (a failed register scan,
  on the next resume) or ends on exact proof that its source is settled. A frame the old
  connection was still sending at the resume that no accepted checkpoint names keeps its
  identifier only where nothing about that identifier is unresolved; otherwise it is in the
  fresh-allocation case below. A
  still-redeliverable, unanswered delivery outside that set is offered again under a fresh
  allocation with DUP=0, a departure from [MQTT-4.4.0-1] (the numeric identifier may
  coincide); the client sees a QoS 1 duplicate. That happens after a crash, after a crash
  between a PUBACK and the broker's confirmation of it, and on a cross-broker resume while
  the predecessor was still sending, with both brokers healthy; a same-process resume
  normally carries everything through its final snapshot. A delivery whose message TTL
  removed before the PUBACK is not offered again. A restored identifier is held until the
  client's PUBACK to its resend on this connection, its consumer's ack floor passing the
  sequence or the consumer's deletion (only if this connection never sent a frame under
  it), or the session's end; a pinned floor can keep a Receive Maximum unit for as long as
  it stays pinned. A restored delivery whose message is gone when the session resumes (a
  Message Expiry removed it) is not sent again and keeps its identifier and unit on those
  terms, but later deliveries of its subscription do not wait behind it
  ([issue #260](https://github.com/nberlee/mqtt-nats-broker/issues/260)). A failed store
  read that the server answers as "no message" (`docs/known-upstream-issues.md`,
  [issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111)) is taken the same
  way: that delivery is not sent again on that connection, AckWait re-offers included, and
  later ones may arrive before it; the next resume reads its message again. A PUBACK the
  client sends on the resumed connection BEFORE the resend
  is ignored, since that identifier may have named another delivery on the connection
  that is gone: the resend follows, with DUP set, and the client answers it again. The window
  is one dispatch callback's sends plus what was in flight, and it does not grow while a
  checkpoint write fails: new fast admission stops until a snapshot lands. A restored
  delivery is sent again when its source is offered: at once after a same-process resume,
  which NAKs the old connection's last reply for it, and after the consumer's AckWait after
  a restart or a resume on another broker.
- **An UNSUBSCRIBE or QoS 0 re-SUBSCRIBE over an unacknowledged fast-path QoS 1 delivery
  fails while its drain cannot be staged for a passing reason** ([issue
  #244](https://github.com/nberlee/mqtt-nats-broker/issues/244); `docs/ARCHITECTURE.md`,
  "The QoS 1 fast path", drains). A drain record never names a fast-path delivery; the QoS
  1 checkpoint does, and the packet that drains its subscription first lands a checkpoint
  covering every frame of it. Where that write fails, the messages stream cannot be read,
  or the subscription's identifier is held by an older drain, the packet fails instead of
  tearing the subscription down, and the subscription stays as it was until a later
  attempt drains it: an UNSUBSCRIBE answers MQTT 5 with 0x83 for its filters and closes an
  MQTT 3.1.1 connection; a SUBSCRIBE fails whole through its existing failure path, which
  closes the connection on both protocol versions. A stream configured with a consumer
  inactivity limit keeps the teardown stated below for every started delivery. At a
  resume, a QoS 0 downgrade over a fast-path delivery converts into a drain even when the
  stream cannot be read; only when an older drain holds its identifier does it keep its
  consumer unconverted, with no delivery interest for the restored delivery until a later
  packet converts it.
- **A lowered Receive Maximum can see more restored fast-path resends than it allows**
  ([issue #244](https://github.com/nberlee/mqtt-nats-broker/issues/244)). A restored
  fast-path delivery holds its identifier and its Receive Maximum unit, and its re-offer
  resends it under that identifier without a fresh capacity check, as a register-backed
  redelivery does (`qos_track.go`). A client that resumes with a lower Receive Maximum
  than the connection that left the deliveries in flight can receive up to the earlier
  connection's number of resends before it acknowledges one.
- **A restored fast-path delivery a lowered Maximum Packet Size refuses keeps one slot**
  ([issue #244](https://github.com/nberlee/mqtt-nats-broker/issues/244);
  `docs/ARCHITECTURE.md`, "The QoS 1 fast path", restore). As for a recovered
  possibly-attempted register-backed exchange (above), the client may hold an earlier
  frame of it, so it keeps its identifier, its Receive Maximum unit and its checkpoint
  entry and is refused again at each re-offer until the client acknowledges it, a later
  connection's limit admits it, or the session ends. Later deliveries of the same
  subscription that fit are not held behind it. The same one-slot cost applies to a
  restored delivery whose source is proven settled while its resend's section is open: the
  checkpoint keeps naming it, since the frame may already have reached the client.
- **A fast-path QoS 1 allocation is sent at most once per connection** ([issue
  #244](https://github.com/nberlee/mqtt-nats-broker/issues/244)). It goes out at most once
  per connection, MQTT 3.1.1 included, so a connection sees at most one PUBACK for it; it
  is sent again, with DUP set, after a reconnect, which is the only resend MQTT 3.1.1
  [MQTT-4.4.0-1] and 5.0 require. A register-backed QoS 1 delivery (a shared
  subscription's, a retained replay) follows "MQTT 3.1.1 resends an unacknowledged
  register-backed delivery every AckWait".
- **Publish order across withheld fast-path offers holds for an AckWait** ([issue
  #244](https://github.com/nberlee/mqtt-nats-broker/issues/244); `docs/ARCHITECTURE.md`,
  "The QoS 1 fast path", admission and drains). An offer withheld while a source verdict is
  pending, a checkpoint snapshot is in flight, or a drain or the resume's restore blocks its
  durable is NAKed forward later, and until its re-offer
  reaches a callback no later offer of its durable is allocated ahead of it. An offer
  withheld only at the client's Receive Maximum orders nothing, as before the fast path:
  in a shared group its re-offer may go to another member. That wait is
  bounded by AckWait: a re-offer delayed past it (a loaded server, a short AckWait) no
  longer holds later offers back, and one can then overtake it, as it can for any delivery
  JetStream re-offers after AckWait. A resume's restored delivery asks for its own re-offer
  at once (the redelivery hint), so the later offers of its durable wait an AckWait behind
  it only when its checkpoint entry recorded no delivery sequence or the hint goes
  unanswered.
- **Retained-message deliveries are covered across a restart, and so is the identifier**
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7c). An admitted
  retained QoS 1/2 delivery has a register, an exchange and a copy, so a restart restores
  it like an ordinary one — replayed from its verified bytes under its original identifier
  (DUP when possibly sent), its PUBREL from the canonical record — and the identifier is
  the ledger's, never re-minted while a QoS 2 client holds it. What
  [issue #93](https://github.com/nberlee/mqtt-nats-broker/issues/93) built for the
  in-memory phase covers only the STAGED allocation between the snapshot and the
  admission, which a crash loses together with the replay ("Retained delivery through the
  manifest" below).
- **A stored PUBREL is not transmitted under an identifier another exchange owns**
  ([issue #94](https://github.com/nberlee/mqtt-nats-broker/issues/94),
  [issue #95](https://github.com/nberlee/mqtt-nats-broker/issues/95)). One
  `$MQTT.inflight.` record — the owner slot — owns an exchange for its whole life, so the
  identifier has exactly one durable claimant; and no SLOT-BACKED PUBREL bytes go out
  without first ATOMICALLY ACQUIRING a non-revocable action on that slot. A live retained
  exchange is no exception: it has a register, and its PUBREL is acquired on it and
  written from its canonical record in `$MQTT.inflight.`. A record naming a different
  exchange is refused and, deliberately, **not acknowledged**: AckWait re-offers it, so a
  refusal can never lose a PUBREL the client is owed. A completed exchange leaves no
  `pendingPublish` entry and no `cpending` mapping, so it does not reserve an identifier
  and a Receive Maximum slot for the life of the session.

  **THE RESIDUAL: an abandoned action holds its identifier for an unbounded TIME.** An
  abandoned action is any acquired action whose holder can no longer confirm its durable
  drain.

  **[issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100) WIDENS THIS
  RESIDUAL from the PUBREL path to every outbound QoS 1/2 transmission.** A PUBLISH
  transmission acquires a durable action of its own: two brokers may legitimately serve
  one incarnation, so a process-memory hold would fence no peer. The exclusion is real,
  and so is its cost: **an ordinary QoS 1 delivery, or any QoS 1/2 retransmission, whose
  broker dies mid-send strands its identifier, its Receive Maximum capacity and the drain
  serving that source** until the holder confirms the drain, the generation is discarded,
  or an operator intervenes. The ends listed below are the same; only the population
  reaching them is larger.

  **A graceful shutdown joins every admitted PUBLISH send section**, and re-attempts every
  unresolved drain and terminal cleanup by its holder,
  while JetStream requests still work (see `docs/ARCHITECTURE.md`, "A graceful shutdown
  lets every holder finish its own drain"). What still strands one is a shutdown that
  cannot confirm the drain before the process ends — abrupt termination, a forced kill, or
  storage that stays unavailable through the final pass.

  **An acknowledged exchange whose terminal cleanup cannot be confirmed holds its
  IDENTIFIER, not its capacity.** The client has completed it, so Receive Maximum is freed
  at once; the identifier stays reserved until `publish -> publish_terminal -> delete` is
  confirmed, and while storage is unavailable that can be indefinitely. It is an
  availability cost on one identifier, never a release: nothing re-mints it while the slot
  still names the exchange. A terminal record recovery cannot delete costs the same one
  identifier, and nothing else, until its delete is confirmed. An acknowledgement parked
  on a section whose durable action never resolved holds the same identifier for the same
  reason, and its cleanup stays BOUND TO THE TOKEN rather than to a counter that may
  already be stale: whoever resolves that token — the reconciler, or the shutdown's final
  pass — binds it to the record in hand. Storage that never returns leaves both the token
  and the identifier held, which is the same availability cost stated above.

  Finite failures recover — a validation or opener failure aborts before the write,
  an ambiguous acquisition adopts its own draining successor, a recovered panic runs the
  armed abort, a finite CAS or drain failure retries, and a proven generation discard
  retires the holder. What does NOT recover is process termination, a permanently leaked
  goroutine or blocked socket write, and indefinitely unavailable storage.

  **A batched acquisition no longer strands its unwritten sections** ([issue
  #247](https://github.com/nberlee/mqtt-nats-broker/issues/247)). A subscription's flush
  acquires every admitted delivery's PUBLISH action in one transition before it writes the
  first (`docs/ARCHITECTURE.md`, "A subscription's fresh deliveries are admitted in
  batches": non-shared QoS 2 and shared-group QoS 1), so a process stopped between that
  transition and the writes leaves up to 16 acquired, unwritten sections per subscription
  holding their tokens beside their still-standing unsent markers, normally with no
  certificate. A successor serving the session ends each by consuming its marker (below),
  and resends it with DUP=1 under its own identifier at the resume. A two-broker failover
  test that killed the serving broker reached that state in about one run of three to ten
  before this change, and the stranded deliveries were then never sent to the resumed
  session.

  **The single acquisition still decides a lost response by reading the register.** A
  retransmission's, a retained delivery's or a lone delivery's acquisition whose response
  is lost re-reads its register and adopts its own token when it finds it there; finding
  none, it gives the attempt up. A request that was still in flight then and lands after
  that read leaves a token no holder drains, with the cost and the ends stated above. The
  batched acquisition does not decide that way: it settles every submitted attempt by its
  receipt (the create-only abort makes never-landed permanent), and an attempt it cannot
  settle is carried by the custody dispatcher until it can, so the batch adds no such
  token. Converting the single route the same way is not done here.

  There is deliberately no lease, TTL or steal, and that is not conservatism: a broker can
  pause AFTER its own expiry check and resume into the same stale write, and an MQTT client
  cannot validate a fencing token, so the external effect is not fenceable downstream. An
  abandoned action therefore ends only through its own holder confirming the drain, a
  persisted closure certificate of the connection that acquired it
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 8c), a serving
  successor's consumption of the unsent marker of a PUBLISH action whose holder never recorded
  intent ([issue #247](https://github.com/nberlee/mqtt-nats-broker/issues/247);
  `docs/ARCHITECTURE.md`, "A consumed unsent marker ends a displaced holder's PUBLISH
  action"), an explicit
  whole-generation discard (clean start or session expiry), or destructive operator recovery
  under the existing whole-bundle reset boundary. Since 8c the residual is NARROWED to an
  ordinary action with no confirmed holder drain and no USABLE matching certificate: a crash
  before the certificate was persisted, a write that failed or was lost, a certificate that
  is unreadable or names another connection, or a clearance write the store cannot take. A
  slot-only (experimental affine) acquisition writes no action record, so no certificate can
  end it (chapter P).

  The marker consumption is not a steal: it needs no clock and no guess that the holder is
  dead. The holder writes only after its own consumption of that marker is answered as
  performed, and JetStream answers at most one request so, so a successor whose
  consumption is the performed one has made the holder's write impossible rather than
  predicted its absence. Since issue #247 the residual is therefore narrowed again, for a
  PUBLISH action, to:

  - **a holder that recorded intent first**: the marker is gone by the holder's own
    consumption, it may have written, and its token stands;
  - **a successor whose consumption was answered but whose clearance did not land** (a
    crash between the two, a lost or refused write, or a consumption whose performed
    answer was lost): token beside no marker, the shape a holder past intent leaves, so no
    later reader can clear it. Repeated failures can leave several such registers; no
    per-session or per-resume bound is claimed;
  - **a PUBLISH token past PUBREC and every PUBREL token** (no marker stands beside them),
    a slot-only acquisition, unreadable evidence, and unavailable storage, as before.

  **A send intent whose marker someone else consumed writes nothing.** Since issue #247 a
  section writes only after a marker delete the server answered as performed by its own
  request; an already-gone answer, also after an ambiguous attempt of its own whose delete
  may have landed, writes nothing and leaves the delivery possibly attempted. The cost is
  on the lost-response path only: a delivery that would have gone out once as a first
  transmission goes out on its next offer as a DUP=1 retransmission under the same
  identifier.

  **The bound.** Per session it is the actions admitted under whatever limits were in force
  when each was acquired — ultimately the 65,535 per-session identifier space, and NOT the
  session's *current* effective capacity, because Receive Maximum is re-evaluated on every
  CONNECT and a session may acquire many actions under a high limit and reconnect
  advertising 1. **Across sessions there is no global bound**; the total is the sum over
  affected sessions. CONNECT and QoS 0 continue and other identifiers stay usable, but at
  Receive Maximum 1 a single reserved identifier stalls further QoS 1/2 delivery for that
  session — and a reconnect at Receive Maximum 1 may find several already reserved.

  **A REFUSAL NOW LEAVES A CONTINUATION, with one stated exception.** A stored PUBREL
  refused because a transmission is live on its slot — either half: the durable action
  token, or the local `pubIdent` naming a PUBLISH send section — registers a waiter that
  the transmission's own end NAKs, so the re-offer is immediate instead of an AckWait
  interval. A retained exchange's PUBREL is no stored record since 7c: an emission that
  could not acquire is re-attempted by the session's continuation worker.

  **Custody is restored at recovery.** Before source interest is restored, recovery
  contests every positively eligible publish or past-PUBREC slot and rewrites its custody
  to the current session acceptance. Admission requires that current claim before it can
  acquire an action. The positive set includes a retired `pubrel_ready` slot only when a
  present PUBREL record names its exact source, identifier and exchange nonce: that
  evidence means the client is still waiting for the step admission can acquire. A retired
  flag alone, a cancelled slot, an active action and a terminal slot receive no custody
  rewrite. A slot observed concurrently moving into an action or terminal state is
  withheld rather than overwritten.

  A stored PUBREL with no surviving authority remains a deliberate fail-closed residual:
  it is refused rather than acknowledged, so genuine residue may occupy `$MQTT_out` space
  until generation teardown or operator removal. **One schedule produces such residue on a
  live connection** (pre-existing; stated by
  [issue #118](https://github.com/nberlee/mqtt-nats-broker/issues/118), which
  did not create it). The PUBCOMP
  handler consumes the PUBCOMP's debt first and then releases the session lock for its
  affine and retired-source discharges before it settles through the entry. An accepted
  ending of the exchange's lineage landing in that window finds nothing owed, so it removes
  the entry rather than converting it to a released delivery; the handler then finds no
  entry and returns without acknowledging the stored PUBREL or terminalizing the slot. A
  surviving terminal slot's records are still disposed by terminal cleanup; with the slot
  already gone nothing reaps the record, which stays until generation teardown deletes the
  PUBREL consumer or an operator removes it.
  [issue #118](https://github.com/nberlee/mqtt-nats-broker/issues/118) adds a
  second route into the same
  outcome, no wider: a released delivery retired when a later attempt on the same
  identifier, refused after entering its write, gives back the last owed unit while that
  PUBCOMP is still mid-discharge. The identifier is correctly free in both, since the
  client answered every PUBREL it received. An absent slot alone cannot prove an
  exchange is over; terminal disposal therefore requires the terminal slot, a complete
  same-incarnation scan, matching owner/source/affine identity, and a final freshness
  reread before the slot is deleted. The source must also be provably non-reofferable
  regardless of whether its `Retired` mark landed: a past-PUBREC phase is sufficient for
  recovery to install source suppression and persist the missing mark while the source is
  live or unknown. A positively lost consumer is distinct from a completed source and
  never licenses PUBLISH-phase reaping, but after PUBCOMP both mean the source cannot be
  offered again. Terminal cleanup retains its phase evidence in every other case. PUBCOMP
  replaces its delivered in-memory entry with a nonce-bound terminal reservation under
  the same lock, so
  allocation cannot re-mint the identifier while those storage round trips run. An
  indeterminate cleanup keeps that reservation and retries through the shutdown-aware
  worker gate until the durable consequence is proven.

  **Related, and narrower.** Custody transfer is still withheld for a slot with a
  live action, so a takeover completes for the rest of the session while that one exchange
  stays non-actionable until the action drains; a holder that already acquired an action
  completes it across a later acceptance, so a successor may see one PUBREL written to the
  predecessor's closing socket for a real past-PUBREC exchange, with nothing durable
  landing under the superseded acceptance. The drain then clears the action fields but
  leaves the predecessor's Claim — and the successor REPAIRS that at admission rather
  than waiting for a reconnect: a stored PUBREL that passes every admission condition
  except custody moves custody to the proving incarnation, once per delivery, and the
  consumer's own re-offer is the retry. The transmission fence
  (`action CAS -> acceptance proof -> socket write`) narrows the acquisition-to-write
  window but does not close it, so the predecessor-socket PUBREL above remains possible.
  **Recovery is redelivery-driven, so completion has no fixed wall-clock bound**: a failed
  attempt leaves the record unacknowledged for a further AckWait, and repeated storage
  failure means repeated intervals.

  **A storage-progress dependency, stated because it is a real availability cost.** A
  finished past-PUBREC slot whose required terminal advance cannot be resolved now REFUSES
  the resume instead of accepting a connection whose identifier would stay charged with
  nothing left to retry it. While the store keeps failing that refusal repeats: the three
  attempts and the request timeout bound one attempt, not the number of refused CONNECTs.
  A permanently malformed record does not reach that path — the scan routes it to the
  opaque disposition instead.

  **A record stored AFTER the resume's PUBREL scan is still not seen by it
  ([issue #101](https://github.com/nberlee/mqtt-nats-broker/issues/101)).**
  Recovery now scans the PUBREL records after every batch of its initial register
  enumeration, so an absence can no longer predate the register it is used against. That
  closes the filed interleaving; it does not make the scan atomic, and a peer inside its own
  store-before-phase window can create a record after the scan has passed. The worked
  schedule:

  1. A PUBREC continuation for an identifier is admitted and pauses before its store.
  2. Another continuation stores and proves the canonical record, advances the slot to
     `pubrel_ready`, and completes the source.
  3. PUBCOMP processing hits the indeterminate-before-terminal cut above; its delivery ack
     removes the canonical record, leaving `pubrel_ready` with no record.
  4. The resuming broker loads that ready slot and takes its scan, correctly finding none.
  5. The paused continuation now stores a same-exchange DUPLICATE, after that scan.
  6. The resume infers the exchange finished and advances the slot to terminal; terminal
     disposal's own scan finds and deletes the duplicate.

  **Direction.** The resuming broker destroys a record a peer created for an exchange it had
  INFERRED finished — from an absence plus source completion, which is all it holds; it has
  no evidence of the client's PUBCOMP. Because this schedule does contain a real PUBCOMP it
  does not by itself demonstrate a further uncompleted-client loss. The late record is a
  duplicate, and what establishes that is NOT the peer's failed phase CAS — a live delivery
  can win the direct arrow to `pubrel_ready` before that CAS runs — but the
  pre-existing canonical tuple and phase history: the slot already named an earlier proven
  record and had already left `publish`.

  No scan ordering can close this. The window spans two streams and JetStream atomic
  batches are per stream. It belongs to
  [issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100), which
  owns exclusion across terminal cleanup
  and PUBREC advancement including the store-before-phase window.

  **Scope since the [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)
  PUBCOMP arm: affine slots only** (a shared delivery is QoS 1 and has no PUBCOMP at all).
  For an ORDINARY exchange step 3 no longer happens — PUBCOMP withholds the canonical
  PUBREL's acknowledgement until the completion is recorded on the exchange and the slot —
  and step 6 no longer happens either: recovery finishes an ordinary `pubrel_ready` slot
  only beside a durably Terminal exchange, never on an absence. The schedule above remains
  for the slot-only classes.

  **A past-PUBREC reservation with no record is reaped only on a resume that proves source
  completion
  ([issue #101](https://github.com/nberlee/mqtt-nats-broker/issues/101)).** A
  body a custody contest adopts as `pubrel_ready` takes no
  completion verdict from that pass, because the only evidence available predates its
  adoption; it is reserved as owed. The next resume observes it in its initial register load
  and may reap it — but the verdict requires `mqttInflightSourceComplete`, so a source that
  is LOST or UNKNOWN retains the reservation across every reconnect while it stays so, and
  nothing schedules the resume that would clear it. The cost is one held packet identifier
  and one Receive Maximum slot, not a lost message, and it is the conceding direction.

  **What is NOT repaired, and it predates this mechanism.** There is no general
  successor-side reconciliation of stranded LOCAL PUBREL reservations. If a peer completes
  an exchange and removes the slot and its canonical record before this broker completes
  its own local release path, this broker can retain the identifier and its Receive
  Maximum charge indefinitely — including an empty withheld reservation, and an entry
  whose acknowledgement subject was filled before a transmission that did not happen. A
  same-object reconnect does not guarantee release; rebuilding the session object from
  durable state removes purely local residue, and a whole-generation discard clears it. At
  Receive Maximum 1 one such reservation blocks further outbound QoS 1/2 delivery. It
  requires a completion overlapping a takeover or a recovery, has no trigger in
  single-broker steady state or on a clean takeover, and is not a cost of the inline
  custody repair — the same reservation is reachable without it. A malformed or
  marker-less PUBREL record is never interpreted and costs stream space rather than an
  identifier.
- **What IS enforced today, stated narrowly on purpose.** A stored PUBREL carries a
  mandatory `Nmqtt-Q2Owner` exchange identity, and a record whose identity is absent or
  malformed is **withheld** by the delivery callback — never transmitted and never
  acknowledged away, because acknowledging would destroy the only copy of evidence
  nothing can attribute. It reserves no identifier, so the cost is stream space until
  an operator or a generation teardown removes it. A drained exchange's PUBREL intent
  carries a mandatory owner nonce AND the packet identifier the client is waiting on,
  and a record found for that intent must match **both** exactly before the drain claim
  is finalized; a mismatch is treated as no record and the exchange's own is recreated.
  Every production write of an in-flight register is validated against one legal-shape
  matrix and **refused rather than written** if it does not conform.
- **An in-flight register's schema is CLOSED, and its shape is enforced on both sides of
  the boundary.** Every path that WRITES one is validated at the single write boundary and
  refused rather than written. Every path that READS one decodes through a single decoder
  that rejects **any unrecognised field**, any case variant of a known one and any
  duplicate member, and then applies the same matrix — so an illegal body, or one carrying
  a field this broker does not define, is **unreadable**, exactly as malformed JSON is,
  and may not authorize a mutation, a deletion or an identifier release. The rule is a
  property of the one decoder rather than a check repeated per site, so the destructive
  readers — drain identity release, the gated reap and generation teardown — are bound by
  it too. Recovery restores every valid state according to its phase: publish entries
  return to the publish maps, ready/sending states reserve the PUBREL exchange or its
  action, and terminal states finish only through the terminal disposal gate. An invalid
  or absent state is quarantined and cannot authorize a mutation, deletion or release. An
  absent state is not tolerated as an older writer's shape: the compatibility boundary
  forbids that, a developer stream carrying older records resets, and the seven broker-owned
  streams are one recreation unit
  ([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)).
- **A marker-less drain intent does NOT refuse the session record, contrary to the plan.**
  A past-PUBREC intent that nothing can attribute — no usable exchange identity, or no
  packet identifier — is restored and marked **non-finalizable** — the same treatment a
  duplicate register gets, because which record the client holds is unknowable — so
  nothing finalizes on evidence it cannot attribute. The documented whole-record read-only
  refusal is **not built**: it needs an error propagated through normal restore, expiry,
  teardown and fork-repair. The broker does not write such a record — the intent's
  identity is validated before it is saved — so this is a tolerance for records from
  elsewhere, not a supported shape. The PHASE is read from the `PubRel` flag alone, so a
  past-PUBREC but unattributable intent is never restored as an ordinary claimed source
  whose payload could be redelivered to a client that had already answered it. Whether an
  intent can be acted on is a separate question, and its answer is the quarantine; the
  drain's durable also joins the resume SKIP set, so no source interest is restored for
  it. A **SUBSCRIBE** that names such a drain is refused with a failure code, **fork
  repair refuses the whole filter change**, and each refusal covers **every sid the filter
  owns**: a wildcard's level-up companion is quarantined independently of its main sid, so
  the filter is refused as a whole rather than one sid at a time. The client can restore
  the filter only by removing the record.
- **Adopting a drain does not erase an unfinished past-PUBREC intent
  ([issue #96](https://github.com/nberlee/mqtt-nats-broker/issues/96)).** **Every**
  past-PUBREC intent holds its sid against a re-SUBSCRIBE over the draining filter and
  against fork repair's destructive rows, not just the unattributable subset, so the
  unacknowledged source cannot redeliver as a fresh PUBLISH duplicating an exchange the
  client had already answered. The refusal is protocol-visible: the client sees
  `SUBACK 0x80` for that filter. The hold is released when the drain is RETIRED —
  deliberately not "when the PUBREL completes", which would be wrong for a finalized
  intent held beside another outstanding claim. The costs are stated in the drain-section
  residuals above. Delivery readiness on adoption is covered by the live-SUBSCRIBE
  reclaim, and the disposal route to the same duplicate by retirement's delivery barrier
  and classified delete. What remains open is not a route to a duplicate PUBLISH but the
  three disposal residuals stated above.
- **A retained QoS 2 exchange's PUBREL survives a restart and is TRANSMITTED** from its
  canonical record, acquired on the exchange's own register
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7c). A `$MQTT_out`
  PUBREL that no slot-backed exchange owns is refused.
- **Promptness, not continuity, still depends on the reconnect being same-process.**
  A register-backed identifier is restored either way, and a fast-path QoS 1 one when its
  checkpoint carried it ("An ordinary QoS 1 delivery keeps its
  identifier ..." above), but the immediate NAK-driven redelivery of a register-backed
  delivery needs a JetStream ack subject from before the reconnect, which a recovered
  register does not have, so after a restart its redelivery waits out `AckWait`. A
  fast-path QoS 1 delivery is the exception: its checkpoint entry records the delivery
  sequence its NAK subject is rebuilt from (the redelivery hint above), so it is
  redelivered at once on any resume.
- **An unaccountable identifier space withholds new QoS 1/2 deliveries rather than
  refusing the session.** If the durable identifier space cannot be fully accounted for
  on resume — the walk failed, a register's body is corrupt, two registers name one
  delivery on different identifiers, or a register's affine QoS 2 pair is not PROVEN by
  its
  own source (contradicted by it, or unprovable because the source could not be read or
  its
  consumer is gone) — the session stops allocating identifiers until a
  later resume reads it cleanly: QoS 0 keeps flowing and reserved exchanges complete,
  but new QoS 1/2 deliveries are withheld and redelivered by AckWait. This is a
  deliberate choice over denying the CONNECT, and over letting a redelivery proceed
  under an identifier that cannot be proven to be the one the client holds. A session
  discard lifts it, since the identifier space it protected is retired with the
  incarnation.
  **The same withholding can begin mid-connection**, from a live session's own
  admission, on either of two marker reads. Right after an allocation's register and
  unsent marker land, the marker is read back and anything but this exchange's marker —
  absent, another exchange's, or unresolved — withholds it. Beside a same-delivery
  occupant the allocation would replace, the occupant's marker read as neither the
  occupant's nor authoritatively absent withholds it (an authoritatively absent marker
  there instead permits a register-only replacement). Either way the identifier is
  reserved marker-opaque — nothing is sent or settled under it — and the identifier space
  is marked incomplete, so no new identifier is allocated for the session at all, retained
  deliveries included. An indeterminate read can be an ordinary transient failure, not
  only a misreporting store, so this is a stated availability cost rather than a
  data-layer exclusion. It clears only when a later resume completes its reconstruction
  with no unaccountable record and no incomplete apply — which resolves the marker's
  disposition and need not find both records present — or at a session discard; there is
  no live-session release.
- **A copy whose header names a different assignment than its own subject is refused
  forever, not collected.** Both parts of that pairing are well formed, so nothing can say
  which of the two assignments the message belongs to — and this broker writes no such
  copy, so per the compatibility boundary it is refused rather than interpreted. The copy
  therefore stays on `$MQTT_out`, re-offered on the refusal backoff below, holding one
  `MaxAckPending` slot of the session's affine consumer until the consumer is deleted with
  its generation. Deleting it is the alternative and is worse: the assignment whose copy
  subject it is may be live, and acknowledging the copy away would lose that message and
  leave its claim stranded without `AffineDone`.
- **A copy the broker cannot act on yet is re-offered on a backoff, so a refusal costs
  latency rather than throughput.** Every refusal on the session-affine QoS 2 delivery
  path
  hands the copy back with a NAK carrying a delay that doubles from 100 ms to a 30-second
  cap, derived from JetStream's own delivery count for that message. The first retry is
  therefore prompt, which is what the ordinary case needs (a copy is stored before its
  claim records the phase, so a delivery can legitimately outrun that advance), and a
  refusal that persists — an unreadable or absent claim record, an unavailable backend —
  settles at the cap instead of spinning. The cost is bounded added latency on a claim
  that
  becomes actionable late: up to one cap interval per exchange, once the backoff has
  grown.
- **A source acknowledgement that cannot be confirmed costs one discarded
  redelivery.** On the QoS 2 PUBREC path the source ack is confirmed; if that
  confirmation fails the source is *retired* — left unacknowledged on purpose, so
  JetStream re-offers it once more, and that attempt is acknowledged and discarded rather
  than delivered. The client never sees the payload twice: not before its PUBCOMP, not
  after it, and not after a broker restart, because the retirement is recorded on the
  in-flight register as well as in memory. If that record cannot be written, the
  exchange's PUBREL is **not** acknowledged away — while it survives, recovery reads it as
  proof the exchange is past PUBREC and writes the mark itself — so the protection does
  not degrade to best-effort; the cost is a legitimate PUBREL redelivery until the mark
  lands. The retirement is released when the source's acknowledgement is confirmed, so it
  is bounded by failures rather than by traffic.
- **A delivery lost out of band keeps its identifier reserved.** If the consumer
  behind a started delivery is destroyed externally, the delivery was lost rather than
  completed and the client may still hold its identifier, so the identifier is not
  reclaimed for the life of the session. The same applies to a register whose body
  cannot be read: its subject still names the identifier, so that identifier is
  reserved and the record kept. Either way it costs one reserved identifier and one
  Receive Maximum slot — the safe direction, since reusing it would put a second
  message on an identifier the client still has in use.
- **A PUBREL the client never receives holds its identifier for the rest of the
  connection.** A PUBREL transmission reserves its packet identifier until the client's
  PUBCOMP is processed, which is what [MQTT-2.3.1-4] makes the release event and what
  keeps a delayed PUBCOMP from binding to a re-minted exchange. If the enqueue is
  suppressed instead of written — the only case is a packet exceeding the client's MQTT
  5.0 Maximum Packet Size, which a connected client's own success CONNACK makes
  unreachable in practice — no PUBCOMP will ever arrive and the debt is never answered.
  **The cost:** one packet identifier and one Receive Maximum slot, held until that
  connection ends. The debt stops reserving anything the moment the connection is no
  longer the session's, so it does not survive into the next one, and no manual
  intervention clears it. This is the fail-closed direction: the alternative is releasing
  an identifier the client may still hold.
- **Shared-register takeover arbitration excludes unreadable records.** A resumed
  session CAS-claims every readable live or retired shared register before installing
  it, and every nonce-keyed rewrite honors that object claim, so a stale close cannot
  delete a register the new owner has recovered. An unreadable register cannot be
  rewritten while preserving its allocation identity, however, so it remains
  unarbitrated and a stale writer can still know its sequence. This is bounded to the
  existing corrupt-record state: recovery reserves the identifier, withholds new
  allocation and reports the condition loudly rather than reusing an identity it cannot
  prove free.
- **A crash can lose one surviving disconnect's shared purge.** When a session survives
  its disconnect, the purge frees its pending shared-group deliveries in memory and then
  removes their registers. That pair is not atomic: a crash in between leaves the
  registers intact with no durable verdict, and the next resume can restore those pending
  entries as ordinary live state wherever their sources are still live or unprovable (a
  provably complete source is dropped). Only a tombstone or a persisted nonce verdict
  makes recovery drop a register outright, and since
  [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90) only while
  the allocation's
  unsent marker stands and no output token is outstanding on the register, so what is
  lost is that close's purge and what returns is the pre-purge state — the identifiers
  and Receive Maximum slots it had freed. Bounded to one crash per close and
  self-limiting: the next surviving close purges again. The same window applies to every
  close, not only the record-restored sessions the purge newly reaches — the DEFERRED
  close included, where the linearization points are the cancellation tombstones
  (written first), the exact deletes, and the one classified record save: a crash
  part-way through the rungs leaves some allocations durably tombstoned and others live
  with no verdict, and a crash after the rungs loses a fallback verdict whose nonce
  existed only in memory.
- **A deferred close whose record write DEFINITELY fails loses restart-survival of the
  deadline — unless a later rejection probe lands.** The in-memory purge stands, the timer
  is armed, and the verdicts stay staged for the next convergence point, but nothing
  durable records the disconnect time — so a restart before any later write reads the
  record as connected and the session waits for a reconnect instead of expiring. The same
  posture as the ordinary close's failed disconnect save. **Narrowed** by the
  record-rejection settlement below: when that failure was a definite CAS rejection, the
  probe re-saves current memory, so a LANDED probe makes the deadline durable after all.
  A contended or unreadable one does not, and neither does a failure that was not a CAS
  rejection.
- **A close parked by an uncertain record write is memory-only until it is applied.** The
  parked action carries the ORIGINAL disconnect time and the Will, both captured while the
  client still existed, and neither is reconstructible: a crash before the discharge loses
  the earned deadline and the Will outright, with the record still describing a connected
  session. For a finite session the origin broker's periodic expiry sweep may later stamp
  a disconnect time of its own — a LATER deadline than the client earned — and a clustered
  non-origin broker does not; a never-expiring session is not swept at all. The pending
  shared state is restored by the next resume and purged by a future surviving close.
- **A crash after the deferred save has landed but before the Will is published can lose
  the Will.** The deadline is durable at that point — including when the save landed
  ambiguously and a readback later proved it — but the Will existed only in the action the
  discharge consumed. Pre-existing: making a parked Will durable earlier is Will-outbox
  scope, not purge scope.
- **A refused discard's obligation is memory-only, so a crash in that window drops it.**
  On a broker running this code, no discard runs on an unclassified sequence: `clear`
  refuses unconditionally, at entry and again with the record fence held. FIVE of the
  seven call sites are REFUSAL-AWARE, each acting on the sentinel rather than destroying,
  and what each then does differs: the deferred discharge re-parks its consumed action
  (pre-existing); CONNECT's clean start rejects without evicting; the clean close and
  session expiry park the discard and restore residency only when the shared helper
  ACCEPTS, failing closed to the historical evict-and-log when it declines; and the
  pending-discard finisher, which completes a discard a drain ceiling parked, parks it
  through the same helper on a session that is still resident, logging at error level and
  evicting nothing when the helper declines. The two remaining callers that clear a
  transient object built from a record they just read have an unreachability proof rather
  than a recovery, plus the same fail-closed refusal if that proof were ever wrong; and
  the parking helper itself DECLINES for an already-parked action that is not the
  discard-only shape (below). What remains is that the parked discard exists only in
  session memory, so there are exactly THREE ways to lose it, and every statement below is
  conditional on all three: a crash before the discharge; a remote persist, whose
  classifying eviction worker evicts the re-added object — correctly, since a record this
  broker may no longer write is not its to delete. **Since [issue
  #86](https://github.com/nberlee/mqtt-nats-broker/issues/86) the obligation no longer
  goes with it**: that eviction EXTRACTS the parked action and discharges its Will against
  the original deadline, so what this path loses is the discard obligation, not the Will.
  (The eviction is asynchronous, defers to a held ownership gate or record fence, and can
  be refused outright, which changes when the obligation is lost, not whether.) And the
  helper DECLINING, which needs neither of the other two and is reachable for at least one
  shape (the declined-shape bullet below). Absent all three, the next successful local
  classification retries the discard and completes it. A remote persist has two orderings
  and neither is a guarantee: arriving after the re-add it evicts, and arriving in the
  window between the caller's `removeSession` and the re-add it takes the no-local-session
  branch and starts a reconciliation worker that then finds the object resident and
  deliberately does nothing — so convergence there is eventual, through the uncertainty
  classification calling the object foreign, not immediate.
  - For a v5 DISCONNECT that overrode a non-zero Session Expiry Interval to 0, the
    override is persisted as `Clean = true` with `ExpiryInterval = 0` **before** the
    discard is attempted
    ([issue #45](https://github.com/nberlee/mqtt-nats-broker/issues/45)), so a refused
    discard leaves a record a reconnect declines to resume. What remains on these paths is
    the leak — the record, its consumers and the generation's registers survive with no
    resident object — and not a session that reports Session Present true after the
    DISCONNECT ended it (Spec5 [3.1.2.11]). **That is claimed only for a backstop that was
    successfully persisted.** A definite failure of the lifetime write leaves the
    pre-override terms durable and the Session Present deviation stands for that
    intersection; the close reports it at warning level. And for a FINITE override the
    record instead carries the elapsed lifetime with its disconnect stamp, which both
    resume checks read as overdue — a different route to the same refusal, and the reason
    the stamp is written alongside the pair rather than left to the discard. The reconnect
    race ([issue #44](https://github.com/nberlee/mqtt-nats-broker/issues/44)) reaches the
    same write from the other side: a takeover that holds the gate while the DISCONNECT's
    connection is still bound performs it on the close's behalf before deciding (see "A
    reconnect racing its own DISCONNECT" below), so the definite-write-failure
    intersection above is reachable from that caller too, with the same warning.
  - A crash in the CLEAN close's window leaves an expiry-0, `Clean = true` record with its
    consumers: nothing reaps it autonomously (the retry pass needs residency, the expiry
    sweep skips `ExpiryInterval == 0`, and the consumer sweep reads the record's consumers
    as referenced), so only a later CONNECT on the same client ID discards it.
  - **A clean close whose teardown claim ends Indeterminate reaches the same state**
    ([issue #186](https://github.com/nberlee/mqtt-nats-broker/issues/186)): a store read
    failed, the claim's outcome could not be established, or contention outlasted the claim's
    shared-shard allowance and then its counted budget. Nothing is deleted, and the session
    object was already re-minted for the claim, so nothing parks the discard. If no claim
    committed, the expiry-0 record stands unmarked with its authority SERVING and its
    consumers, and only a later CONNECT on the same client ID discards it; if one did commit
    (its acknowledgement lost and the re-read failed), the record is marked and the orphan
    sweep finishes it. The close logs `could not establish its teardown claim` naming the
    client ID. A directory shard moved by another client's closing or a recovery pass no
    longer leads here: the claim recomposes.
  - **The same crash can lose that close's WILL, because the recovery runs BEFORE the Will
    is published.** The refusal deliberately keeps the Will out of the parked action, so
    the close publishes it by falling through to `mqttHandleWill`, after the recovery has
    parked the obligation and restored residency. The split is kept because an owed-now
    Will must not wait on a teardown the recovery may never complete; since
    [issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86) every
    RECORD-DERIVED disposal discharges a parked action's Will, so only the LICENSED
    takeover drops one, and there by design. A crash in between loses the Will
    permanently: no durable intent exists for an owed-now Will. The window is PRE-EXISTING
    — a failed `clear()` that only logged reached the same `mqttHandleWill` just as late —
    and the recovery keeps that ORDERING, doing a parking call under `sess.mu` and a
    residency insert under the manager lock where the log was. Whether the window is net
    wider is not established here and is not claimed. Closing it properly needs a durable,
    cluster-visible Will intent, which is Will-outbox scope. Recorded as a candidate
    follow-up rather than claimed safe.
  - A crash in the EXPIRY window can leave a finite record still saying
    `DisconnectedAt = 0` when the original disconnect save had failed, since that save is
    best-effort and the timer is armed regardless. An origin or standalone sweep may then
    stamp a new, LATER disconnect time, and a clustered non-origin broker deliberately
    will
    not — so if the origin never returns, the record can read as connected indefinitely.
    Pre-existing (the failed-disconnect-save residual), reachable through this window too.
  - A CONNECT refused this way asks the client to retry, and a crash after that rejection
    still loses the memory-only continuations the rejection preserved. Strictly smaller
    than
    the eviction it replaces, which lost them immediately.
- **For a session whose ambiguity never resolves, the recovery holds the object and the
  record instead of reaping them.** The expiry sweep's fallback — stamp a disconnect time
  and expire — is suppressed for a resident session, and that trade is deliberate: the
  fallback reaps by WRITING a new deadline onto a record nobody has classified, which can
  turn an ambiguous write that landed into a different record the resolver then calls
  foreign, dropping the local obligation during foreign disposal. A resident object means
  a broker is actively retrying, which is the class `reconcileResidentRecordState` already
  holds every other unresolvable session in. The cost, in full: growth is unbounded
  across client IDs (the residency maps have no quota) and each retained object holds
  its subscriptions, consumers, drains, pending deliveries, retained continuations and
  its parked action; both
  the object and the record keep the referenced consumers out of the orphan sweep's reach;
  and `reconcileResidentRecordState` performs a synchronous readback per unresolved
  candidate
  with no budget, ahead of the expiry, orphan-consumer and orphan-QoS2 sweeps on the same
  goroutine, so N unresolved sessions delay those three by roughly N × the JetStream API
  timeout and make shutdown latency linear in the same walk. For a record carrying
  `DisconnectedAt > 0` the recovery is additionally RE-ENTERED about once per sweep interval
  — the sweep's residency guard covers only its `DisconnectedAt == 0` branch — costing one
  record load, a timer, a gate acquisition and one warning line per stuck session per
  interval. A pass budget for that walk is a candidate follow-up, not part of this change.
- **The protection is PER SESSION, not per account.** It adds no stream, subject, record
  field or cross-broker message: the parked obligation is memory-only, so there is
  nothing another broker can adopt and a takeover simply evicts it. The invariant
  therefore holds for a session while the broker that owns it holds it — which is the
  whole account, because every broker runs this tree (see the Compatibility boundary).
  Stated as scope, not as a rollout condition.
- **A parked action that is not the discard-only shape keeps the historical evict-and-log
  outcome, and the finite DISCONNECT override reaches it.** The shared recovery helper
  accepts an existing obligation only when it already ends at disconnect AND carries no
  Will. Anything else — a surviving lifetime, or an expiry-0 action owing a Will —
  declines: the action carries no owner identity, so nothing there can prove whose
  deadline or whose Will a retarget would overwrite. One path is established: a finite
  DISCONNECT override whose deadline passes while its write is unresolved is discharged by
  copying the action's stamp and interval onto the resident session; if that backstop save
  lands with its acknowledgement lost, the action is re-parked and the record carries the
  overdue terms. With the timer slot empty, the expiry sweep arms an immediate fire from
  that stamped record (it skips a resident only when the RECORD reads `DisconnectedAt ==
  0`), and a fire that takes the free gate before the next classification evicts the
  resident: `clear` refuses the unresolved write and the helper declines the finite
  action, so the resolver loses the object carrying the pending write. The action's Will
  is not lost with it: the eviction is the fire's final exit, which takes the action and
  discharges its Will
  ([issue #238](https://github.com/nberlee/mqtt-nats-broker/issues/238)); its lifetime
  terms go with the object. No crash is needed. A fire that met a held gate retries ([issue
  #222](https://github.com/nberlee/mqtt-nats-broker/issues/222)), so it can reach the same
  state just after the gate is released. Whether the other declined shapes can reach a
  discard caller is not established, and the design deliberately does not depend on the
  answer.
- **Recovery's opaque and duplicate-source reservations are never purged.** A register
  whose body cannot be read, and the loser of a duplicate claim on one source, are held
  as identifier reservations that carry no durable name — so no durable-keyed purge can
  reach them, and a surviving disconnect leaves them reserved. Fail-closed by design:
  the identifier stays out of use rather than being handed to a second message, at the
  cost of one reserved identifier and one Receive Maximum slot each.
- **A stale survivor observation beside an earlier-abandoned allocation can refuse that
  allocation for the session object's life.** Custody can release an identifier while a
  peer-ended predecessor's register still stands, and the allocator can then mint the
  identifier again. If that new allocation's admission is already abandoned (its named
  exclusion stands and it has no pending entry) when a stale terminal worker snapshots
  the identifier and reads the predecessor, the worker installs its observation of the
  predecessor beside the named exclusion: nothing it checks moved between its snapshot
  and its install. If the abandoned admission then lands and recovery restores the
  allocation on the same session object before admission continuity withdraws it, the
  two binds can be neither adopted nor discharged, and the allocation cannot send until
  the session object is replaced; its standing register keeps reclamation from lifting
  the exclusion. The order needs a predecessor register outliving its custody, a wrap of
  the allocator back to the same identifier, an abandoned admission and a stale worker on
  that slot inside one window. The same order fails on `main`, where the worker's bind
  refused every allocation; the survivor-install fence narrows the failure to this
  custody-rooted case and does not remove it. Accepted: closing it means changing when
  custody frees an identifier, a separate lifetime contract
  ([issue #257](https://github.com/nberlee/mqtt-nats-broker/issues/257)).
- **Scope.** As with the affine protocol: identifier continuity is enforced by the
  brokers that read and sweep `$MQTT.inflight.`, which is every broker serving the
  account — they all run this tree (see the Compatibility boundary). A broker that did
  not read the stream would re-offer a started delivery under a fresh identifier and
  its orphan sweep would leave the registers behind, and there is no runtime capability
  gate that would stop it.

### issue #128: a recovering session's own admissions can exhaust its PUBREC advance

**Accepted, nonblocking; not fixed.** A successful PUBREC is recorded by one authority
transition (`intendPubRelSlot`), which re-attempts in line up to eight times, spaced
10-25 ms, and on exhaustion rolls the PUBREC back and closes the connection with
DISCONNECT 0x80 (unspecified error). The attempts lose CAS conflicts, and the writers that
win them are the same session's foreground operations: while a resuming session's
redeliveries are admitted and acquired, each rewrites the authority and its registers. The
foreground-priority protocol (`announceForegroundAuthority`) makes the retained background
writers yield to the PUBREC advance; it does not make these yield, so they can defeat all
eight attempts.

What the client sees is the connection close. The exchange keeps its durable phase and its
identifier, and no message loss was observed. Whether the next reconnect then recovers was
**not measured**, so nothing here promises that it does.

The path is an ordinary one: a QoS 2 subscriber reconnecting with redeliveries and
PUBRELs owed. In the JetStream path benchmark's session-recovery load (a subscriber
offline with 8 QoS 1 and 2 QoS 2 messages and 2 owed PUBRELs, reconnecting; 5 warm and 5
cold rounds a trial; pinned standalone), the budget was exhausted on the code before
that item in 4 of 30 trials, and in 6 of 30 on an intermediate version of the item's
changes (one that still carried two optimizations the item then dropped), in randomized
interleaved blocks. The occurrence on the earlier code is confirmed; whether the item's
changes alter its frequency is unresolved, and the proportions are this workload's, not
a production failure rate. Evidence of message loss, corruption or a persistent
inability to recover would reopen the classification. Dossier:
[issue #139](https://github.com/nberlee/mqtt-nats-broker/issues/139), "[issue #128](https://github.com/nberlee/mqtt-nats-broker/issues/128)".

### The DISCONNECT lifetime override is durable, and expiry TIMING is not repaired

[issue #45](https://github.com/nberlee/mqtt-nats-broker/issues/45) makes a v5
DISCONNECT's Session Expiry Interval override durable: `Clean`
and `ExpiryInterval` are written together at the close, carried across every
park, and applied on both discharge branches. Two timing residuals remain, and
neither is the deviation that item closed.

- **This change adds expiry lateness, without a demonstrated sub-second bound.** The
close performs one extra record write on the override path, so every sample taken after
it — the disconnect stamps, the expiry timer — is later than it was. The bound is not
"tens of milliseconds": the record fence's blocking acquisition carries no bounded-wait
guarantee and the JetStream API timeout is five seconds. The close's timer is armed to
the deadline of the stamp it took (`mqttSessionExpiryDeadline`), so the lateness is the
stamp's: **it can be client-visible.** With a one-second interval, a stamp at `t.990`
gives a deadline of `t+2.000` while a delayed stamp at `t+1.010` gives `t+3.000`; a
reconnect at `t+2.500` is overdue under the first and resumable under the second, which
changes Session Present and the restored subscriptions. What holds in the other
direction is only this: **for a fixed interval, delaying these samples cannot make a
computed deadline earlier**, so a Will's `FireAt` — anchored at the untouched close
observation — is never overtaken as a result.
- **Expiry is dated conservatively, a second late at most from the stamp.**
`DisconnectedAt` is a seconds field, so the real disconnect lies in `[stamp, stamp+1)`;
every consumer dates the expiry as stamp + interval + 1 s (`mqttSessionExpiryDeadline`),
the first instant the interval is proven to have elapsed. A session is therefore never
ended early, and it can be resumed with Session Present true up to one second after its
interval elapsed, measured from the sampled stamp; that is the trade, not a claim that
it is harmless. The four consumers that used to derive a deadline able to precede a
capped `FireAt` (the parked action, the resident `overdue` check in
`mqttProcessConnect`, the expiry callback's recheck, and the record-driven sweep) now
derive one that cannot, for the ordinary close whose observation precedes its stamp; the
missing-close- observation fallback is unchanged.
- **A park's disconnect stamp is still dated at the park, not at the close**, so
  a slow ownership-gate spin dates it late. Pre-existing, unchanged, and subsumed
  by the first residual above.
- **A stale timer can delay a session's expiry past its persisted deadline.** A record
  read never replaces a newer deadline: a record-route fire keeps its entry across its
  read and installs only under its own token, and a reconcile worker overtaken by a local
  read hands its decision to a fresh one
  ([issue #231](https://github.com/nberlee/mqtt-nats-broker/issues/231)). What remains is
  a deadline installed from a view a peer has since overtaken: a sweep's walk snapshot or
  a fire's read that predates a peer shortening the deadline (with the watch delivery late
  or lost), or a local close or deferred-disconnect discharge that installs its own
  resident terms after a peer wrote a shorter deadline and a sweep armed it (the client-ID
  gate is local, so it does not order a peer's write). That timer fires late, and the
  expired record and its consumers can linger past the deadline; a reconnect after it
  cannot resume the expired session and can be accepted with Session Present false. A
  later sweep pulls the timer forward to an immediate re-read when it observes the record
  overdue, the hash not resident here, and the timer still pending; a dispatched callback
  proceeds under its token (re-reading when its read is older than the record the sweep
  saw), and a held gate can defer the cleanup again (a CONNECT the expiry yielded to hands
  the record to a fresh read at its release when it leaves no session resident; a refusal
  that leaves one, or a holder that is not a CONNECT, is the refused-restore residual
  below). While the hash remains resident the sweep leaves an
  occupied slot alone. If a peer shortened the deadline and its watch delivery was missed,
  ownership reconciliation can evict the displaced resident and cancel its timer, and a
  subsequent sweep can then arm the empty slot; that path has no one-pass or wall-clock
  bound (an open record transaction, an unresolved write or an eviction deferred on a held
  gate each postpone it). If the record's sequence did not advance, as after a failed
  local save, a stale long timer can survive repeated sweeps until it fires or residency
  changes.
- **A failed verification read can drop a deadline a sweep left to a reader.** A CONNECT
  refused before bind can leave an unbound resident restored from a record with no
  disconnect stamp. If an expiry reader is already in flight and a sweep concurrently
  stamps the persisted record with a finite deadline, the sweep can leave the occupied
  timer to that reader. If the subsequent resident callback claims the timer and its
  verification read fails transiently, it uses the resident's unstamped terms and leaves
  no timer armed. Cleanup can then pass the persisted deadline and wait for a later sweep
  that reaches the record, even if the store recovers immediately
  ([issue #231](https://github.com/nberlee/mqtt-nats-broker/issues/231)).
- **A timer re-armed from a peer's record while this broker still has the displaced client
  bound is dropped.** A fired expiry that finds its entry installed behind a bound client
  and a free gate drops it as installed after that client's CONNECT cancelled it
  ([issue #222](https://github.com/nberlee/mqtt-nats-broker/issues/222)). When the sweep
  armed it from a PEER's newer disconnected record while this broker's displaced connection
  is still bound and its eviction is delayed, that deadline is the peer's and is still owed.
  The eviction cancels this broker's timer anyway; a later sweep re-arms the deadline from
  the record once the slot is empty, not necessarily the next one. The baseline dropped the
  same timer (its gate claim failed on the bound client after the entry was consumed).

### CONNECT latency on an R1 file-backed session stream — UPSTREAM DEFECT

[issue #183](https://github.com/nberlee/mqtt-nats-broker/issues/183), tracked in
`docs/known-upstream-issues.md` (BATCH-SYNC-UNDER-STREAM-LOCK). A CONNECT commits durable
atomic batches on `$MQTT_sess` before its success CONNACK. In nats-server v2.15.4 an R1
batch's staging store is synced while the stream's locks are held, so a CONNECT can wait
for other clients' session-stream commits, background reclamation included, as well as
its own staging sync. Same-ID clean starts right after a cleanup have exceeded the Paho
suite's 0.3 s CONNACK read while their plain requests answered in under a millisecond.
The broker gives no bound on CONNECT latency on such a store. Not an alpha blocker: it
closes when a nats-server release syncs outside the stream-wide locks and CONNECT latency
is re-measured on it.

### A reconnect racing its own DISCONNECT

[issue #44](https://github.com/nberlee/mqtt-nats-broker/issues/44): when a v5 client
ends its session with DISCONNECT (Session Expiry Interval 0) and its reconnect takes the
ownership gate before the old connection's close, a takeover that finds the DISCONNECT's
connection still bound persists the ending on the close's behalf and discards (Spec5
[3.1.2.11], [MQTT-3.2.2-3]); see `docs/ARCHITECTURE.md`, "The DISCONNECT lifetime
override is a connection's OBLIGATION". Three gaps remain.

- **A DISCONNECT recorded after the takeover's sample is a displaced connection's
  DISCONNECT, and does nothing.** The broker observes the override when the packet
  handler records it under the connection's lock, not when its bytes arrive or are
  parsed. A client that writes DISCONNECT and immediately reconnects on another
  socket can therefore still see Session Present 1 when the broker processes the
  new CONNECT first: the two connections carry no order the broker could observe,
  and it serves them in the order it recorded them. Rare in practice, because the
  takeover samples only after its own record round trips; under heavy load it is
  the remaining way `TestMQTTv5SessionExpiry/disconnect_overrides_expiry_to_zero`
  can fail.
- **Across brokers, the record arbitrates.** The override is memory-only and is
  never marshalled, so a CONNECT on another broker sees only the record. If the
  close's [issue #45](https://github.com/nberlee/mqtt-nats-broker/issues/45)
  write lands first, the remote acceptance fails its CAS or
  re-drives onto a Clean record and discards. If the remote acceptance's metadata
  lands first, the close's write takes a disposing verdict and the remote CONNECT
  proceeds to resume, subject to its own later acceptance failures, even though
  the first broker had already recorded the DISCONNECT. Closing that would need a
  remote acceptance to be ordered against a local obligation; nothing here does
  that, and it is not claimed to be impossible.
- **A definite failure of the takeover's ending write** leaves the pre-override
  terms durable, exactly as on the close's own path (the
  [issue #45](https://github.com/nberlee/mqtt-nats-broker/issues/45) residual above). The
  takeover still discards in memory and warns; a retirement that then fails after
  its detach leaves a resumable record.

### A server error DISCONNECT and a client still sending

When the server ends a connection for a protocol or processing error, whether the read
loop found it (Receive Maximum exceeded, a malformed packet, a packet too large) or a
queued publication's backend work failed on the inbound pipeline (a store, retained,
QoS 2 hold or release failure, a service-epoch move), its DISCONNECT is written and the
output gate sealed, and the reader then keeps reading and discarding what the client
still sends, for at most five seconds or 1 MiB of payload, before it closes
(docs/ARCHITECTURE.md, "An error DISCONNECT lingers before the close"). A client still
answering its acknowledgements, or still pipelining publications, therefore reads the
DISCONNECT instead of failing on a TCP reset. The bounds are a resource ceiling, not a
guarantee:

- A client that sends more than 1 MiB, or keeps sending for longer than five seconds,
  after the DISCONNECT may still lose it to a reset at the close.
- On the inbound pipeline's failure position the five seconds run from the DISCONNECT and
  include the reader's join of the pipeline's goroutines, so a join slowed by a submitted
  store awaiting its result leaves less of the bound for the drain.
- A keep-alive deadline that has expired, or expires during the drain, ends it early; a
  WebSocket transport keeps that timeout as its read error, so the drain cannot resume
  past it. A client still sending at that moment may still lose the DISCONNECT to a reset.
- A client that keeps its connection open delays its own teardown, and its Will, by up to
  the bound; the bound limits transport I/O, not the teardown that follows it.
- The one packet the reader had already started when the pipeline failed is processed as
  before; only packets that start after it are discarded.

### A SUBSCRIBE filter refused while JetStream did not answer closes the connection

A live SUBSCRIBE that refuses a filter while JetStream is not answering gets no SUBACK:
the connection closes after the packet's own outcome is settled, and a v5 client is sent
DISCONNECT 0x89 (docs/ARCHITECTURE.md, "A SUBSCRIBE filter refused while JetStream did not
answer closes the connection";
[issue #187](https://github.com/nberlee/mqtt-nats-broker/issues/187)). A refusal JetStream
decided with no unanswered request in its window keeps its per-filter SUBACK 0x80 and the
connection: a subscribe permission denial, the MaxAckPending ceiling, a held drain, a
sealed or superseded shared tenure. What the classification does not establish:

- **It is the account's, not the filter's.** "Not answering" is read from a sequence the
  account's JetStream assistant advances for every unanswered request: every session's and
  the broker's background work's. A refusal JetStream decided, made while any of those
  went unanswered, closes the connection instead of answering 0x80. During a partial or
  lasting backend failure (one offline asset, steady background timeouts) that can repeat
  on every reconnect, and a later attempt answers 0x80 only once its window is clean. It
  departs from 3.1.1 section 4.8's SHOULD NOT (a transient error affecting other clients)
  in that respect.
- **It is temporal, not causal.** An earlier filter's asynchronous cleanup, or a step's
  own cleanup before it refuses, can be observed inside a filter's window.
- **A local refusal counts as silence.** A request the broker's own service connection
  refused to publish (oversized, a bad subject) is never answered, so it counts, and a
  defect of that kind elsewhere on the account can turn a decided refusal into a close
  against a healthy JetStream.
- **A resumed session does not recover a refused new filter.** The packet's successful
  memberships are persisted before the close and resume. A refused filter the session did
  not already hold is not persisted, so a client that resumes with Session Present and does
  not resubscribe it stays deaf on it. A refused re-SUBSCRIBE of a filter the session already
  held keeps its previous membership, which the resume restores.
- **A purely plain packet is not gated.** Its successful filters may deliver between their
  installation and the close, as they would before a SUBACK lost in transit.

### MQTT 3.1.1 resends an unacknowledged register-backed delivery every AckWait

When JetStream re-offers a register-backed delivery (every QoS 2 one; an ordinary QoS 1
delivery is the fast path's, "A fast-path QoS 1 allocation is sent at most once per
connection", and a shared one is MQTT 5.0 only) that was transmitted and is still
unacknowledged (the consumer's AckWait, 30 s by default, passed), or a stored PUBREL
whose PUBCOMP has not arrived, an MQTT 3.1.1
connection receives it again on the SAME connection: the PUBLISH under the same Packet
Identifier with DUP set, the PUBREL as it was. This is a decision, not a gap: 3.1.1 §4.4
requires the resend on a reconnect with a session and does not forbid one at other times,
and it is the inherited nats-server behavior
(`TestReofferOfUnacknowledgedDeliveryIsRetransmitted`, `TestMQTTQoS2RetriesPublish`,
`TestMQTTQoS2RetriesPubRel` pin it). An MQTT 5.0 connection is not resent either packet
while it may already hold it ([MQTT-4.4.0-1]); see docs/ARCHITECTURE.md, "A transmission
is not repeated on the connection that may hold it".

### On MQTT 5.0, an asynchronous PUBREL-intent rollback waits for a reconnect

One path reinstates a PUBLISH after the client's PUBREC on a connection that does not end:
the asynchronous resolver of a PUBREL intent (`pubrel_intent_resolution.go`) rolls the
exchange back to its PUBLISH phase when the intent is classified as never recorded. The
client proved receipt on that connection, so on MQTT 5.0 the reinstated PUBLISH is held by
it and not resent there; the client, which answered PUBREC, receives no PUBREL either, and
the exchange continues only when it reconnects. A 3.1.1 connection still gets
the AckWait resend. The synchronous rollback in the PUBREC handler ends the
connection, so it has no such wait.

### A QoS 1 publish racing its subscriber's detach can still wait for AckWait

[issue #170](https://github.com/nberlee/mqtt-nats-broker/issues/170). A v5 client with a
nonzero Session Expiry Interval holds a QoS 1 subscription and sends DISCONNECT, closing
at once (paho.golang's `Disconnect` does); another client publishes QoS 1 to the topic
immediately; the first resumes with Clean Start 0. The broker's own loss of that offer is
fixed: the ordinary QoS 1/2 delivery subscription is DRAINED at detach rather than
unsubscribed, so every offer the server routed to it before the UNSUB reaches a callback,
and a predecessor's offer is either read by the successor's resume or NAKed by its writer
(`docs/ARCHITECTURE.md`, "Delivery subscriptions are drained at detach"). Measured with
that witness: 6 of 10 rounds waited for AckWait before the change; 7 of 36 still do. In
the failing rounds traced, no offer reached any broker callback. These remain:

- **A push JetStream routes to no subscriber.** nats-server's push consumer learns of lost
  interest asynchronously, so a message selected under stale interest, or routed after the
  UNSUB, reaches no subscriber. Its `didNotDeliver` does not requeue the sequence in push
  mode (the pull branch does), so the message is redelivered only at AckWait although the
  server knows it was not delivered. Pinned v2.15.4 and `main` alike
  (`docs/known-upstream-issues.md`, PUSH-DIDNOTDELIVER). The broker never sees a reply
  subject for it. The remaining failing rounds are consistent with this; they are not
  individually attributed.
- **A late NAK can duplicate.** A NAK decided before the successor mapped the same,
  already routed offer is published after it: on the durable path, one extra copy with the
  same packet identifier and DUP set. A fast-path QoS 1 allocation is written once per
  connection ("The QoS 1 fast path"), so its extra offer is absorbed.
- **An allocation already in flight at the detach** (registration pending, or an open send
  section) is not replayed by the resume and settles on its own path or at AckWait.
- **A marker for a durable the session no longer references** is skipped by every reader
  and stays in memory until the first reader pass at which the absence is settled (no
  record transaction open, no record write unresolved), a purge of that durable or a
  clear.
- **Shared, session-affine QoS 2 and PUBREL deliveries** keep the unsubscribe at detach,
  and a server shutdown unsubscribes every delivery subscription not already being
  drained.
- **An offer the displaced broker still holds after a takeover by another broker**
  ([issue #263](https://github.com/nberlee/mqtt-nats-broker/issues/263)). The abandoned
  object NAKs it (`docs/ARCHITECTURE.md`, "An abandoned session object releases its
  withheld offers"), best effort: it is re-offered at AckWait when that NAK reaches the
  old broker's subscription before the successor's interest is effective, when the old
  broker died, when its source is a shared group's, or when the same source is decided a
  second time after the NAK. Later publications can then overtake it.
- **A rejoined shared group** another member kept alive, rejoined before any settled
  reader pass pruned the old marker, makes it eligible again; its NAK asks the group for
  redelivery (one extra offer at most). After a settled pass the marker is gone and that
  message is re-offered at AckWait.

`TestWSPahoV311` and `TestWSPahoV5Session` still wait for the old connection's
deregistration before publishing, because "published while offline" means after the broker
processed the DISCONNECT.

### No Local is decided when the message is owned

[issue #119](https://github.com/nberlee/mqtt-nats-broker/issues/119): No Local is decided
when the broker takes ownership of a message and carried by the message, rather than
re-judged from the subscription's live option when a re-SUBSCRIBE changed it before the
message's offer reached the subscription ([MQTT-3.8.3-3], [MQTT-3.8.4-4]); see
`docs/ARCHITECTURE.md`, "No Local is decided when the message is owned". Three gaps
remain.

- **Another server run does not enforce it.** The tags are keyed by a per-run
  secret that is neither persisted nor shared, so a self-published message
  forwarded by a run other than the one that owned it (after a restart, a
  takeover to another node, or a QoS 2 hold moved to another broker) does not
  verify and is delivered to its publisher. No Local fails open, never dropping
  a legitimate message.
- **The order is per connection.** A connection's PUBLISH and SUBSCRIBE packets
  are ordered on its read loop. Where a displaced connection keeps serving after
  ownership moved, a message owned through one connection is judged by that
  connection's options, and a re-SUBSCRIBE on the other is not ordered against
  it.
- **The QoS 2 PUBREL window.** QoS 2 onward fan-out and storage occur at PUBREL,
  so matching subscriptions created after PUBREC can receive the message despite
  not existing at ownership ([MQTT-4.5.0-1]). With the ownership-time No Local
  stamp, this also permits self-echo to a publisher's own No Local filter
  created in that interval, which the former live-option check suppressed. That
  self-echo is new behavior from
  [issue #119](https://github.com/nberlee/mqtt-nats-broker/issues/119); the
  window it rides is pre-existing and
  is the defect to repair. `TestPubRelWindowSelfEchoResidual`
  characterizes it and changes when the window is repaired.

### An ambiguous record write COMPLETES rather than aborts, once it is settled

A save whose outcome is unknown is settled by re-attempting its exact bytes at its own CAS
base, never by reading the base sequence and calling the write dead (see
`docs/ARCHITECTURE.md`). That closes the false-foreign disposal for a non-zero base. What
it does *not* promise:

- **A wedged proposal keeps the session unresolved across passes.**
  A proposal genuinely stuck in process upstream
  leaves the session unresolved until the pipeline settles it (apply, or a leader
  transition clearing the in-process entry), bounded by the periodic pass cadence. That is
  an availability cost, not a correctness one: unresolved is the posture every caller
  already handles, and a wrong verdict is not.
- **For operations the client was never positively acknowledged for, the ambiguity now
  COMPLETES.** A SUBSCRIBE with no SUBACK, the 3.1.1 UNSUBSCRIBE (whose error closes the
  connection with no UNSUBACK), and a refused CONNECT's lifetime grant all keep their
  mutation, and once a resolution verdict is obtained that mutation is durable unless a
  competing write intervened. Both outcomes were always legal — the client was told nothing
  and must reconcile on reconnect — and the landed one is
  taken deterministically. A granted Session Expiry Interval of 0 therefore ends
  the session at that close even though the CONNECT was refused, which is the
  grant-at-durability rule.
  **A shared membership can survive a failed SUBSCRIBE on a second route, and it is not a
  resolution verdict.** Its eager per-filter write goes to the record BEFORE its group
  consumer exists, so that write may have succeeded while the packet's final update AND its
  compensation both failed definitely. The rollback then restores the membership rather
  than discarding it, so a resume restores a filter the client was never acknowledged for.
  This does **not** mean every definite failure establishes retained remote membership: the
  restored value is local state as it stood before the compensation, and whether the record
  agrees is the arbitration question. The alternative was worse — dropping the holder while
  its group durable stayed live, which no sweep reclaims.
  The shared QoS 2 affine provisioning is NOT a second acknowledged caller either: its
  save runs BEFORE the loop that persists shared memberships, and that later save is
  refused while the session is unresolved — so the per-filter SUBACK failure it reports
  is truthful, with no membership for that filter becoming durable.
- **What the shared QoS 2 affine provisioning DOES leave durable is the path itself, and
  the settlement removes it when no membership owns it.** The bytes made durable name
  `Q2Aff`/`Q2AffGen` — in the
  fresh-SUBSCRIBE shape for a subscription that never became durable, and in the
  pre-affine RESUME shape for shared memberships the restored record already carried and
  the settlement preserves — and no orphan sweep will touch a consumer the record
  references. A generation MINTED by that save therefore registers a landed continuation
  that unwinds the path under the resolver's token — unless a real membership owns it by
  then, or the generation still owes a STARTED DELIVERY, which a failed packet may not
  discard because `Discarded` means the owning session ended and this one is still live —
  in this order: confirm the record that no longer names the path, discard the
  generation's assignments, release the delivery subscription and the MaxAckPending
  charge, and only then delete the consumer — a delete whose own failure is logged and
  leaves an unreferenced durable with **no retry anchor**: since
  [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) course E the orphan
  sweep does not collect an affine consumer, so it is retained until an authorized lifecycle
  cleanup reaches it or an operator removes it by hand. A generation the save merely
  re-established is deliberately excluded: it may owe assignments to a delivery already
  started to it. If the assignment scan FAILS — it is account-wide and fails closed on any
  claim it cannot read or attribute — the subscription and the charge are still released,
  because once the record stops naming the path nothing else can reach them. The discard
  is a STREAMING one, so its progress is PARTIAL rather than none: the generation's claims
  the scan had already reached are discarded, and a claim that was already proven on both
  sides may also have been reaped, while the malformed record aborts the remainder. Those
  remaining assignments and the consumer stay pending, and they are not deferred to
  the orphan sweep either: **since
  [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) course E
  its candidate-reclamation route no longer
  reclaims an affine consumer by absence**, and even for the CLAIMS it does reconcile the
  same unreadable claim aborts its inventory, deliberately, since an incomplete inventory
  cannot authorize a transition. So
  an unreferenced consumer stays on `$MQTT_out` regardless of this record — that is the
  accepted course-E leak, not a wedge — while what this malformed claim additionally wedges
  is affine CLAIM reconciliation account-wide until the record is repaired or removed.
  That wedge is confined to that class: the sweep's other phases — including PUBREL
  durable reclamation, which needs no assignment inventory — keep running.
  The RESIDUAL is the crash window between the ambiguous
  save and its settlement. After a restart the record names the path and the resume
  re-establishes it — without recharging, and without reclaiming it. From there session
  TEARDOWN is the only thing that removes it: a later shared QoS 2 SUBSCRIBE reuses the
  same generation and consumer, which ends the path's UNUSED status but deletes nothing
  and refunds nothing. So the durable consumer on `$MQTT_out` persists until teardown. Its
  MaxAckPending charge is process-local and lasts the life of the provisioning process —
  the broker's, for a never-expiring session — and a restart drops that charge with the
  process while leaving the durable behind. The reclaim also adds ONE
  more arbitrating CAS site — plus whatever re-attempts and rejection probes its own
  failures invoke — to the exposure of the same-base leader-transition overwrite below;
  the exception's class and window are unchanged, its frequency is not.
- **The packet's two unwinds discard this generation's assignments BEFORE the CAS that
  arbitrates whether they still own them**, so a cleanup save lost to a remote winner that
  PRESERVED the generation leaves that winner's started QoS 2 delivery discarded —
  terminated for a session that is still live, which is the [MQTT-4.8.2-5] outcome applied
  to the wrong owner. `restoreQ2AffineUnwind` cannot undo it: the discard is monotonic by
  design. The settlement reclaim does NOT have this exposure — it prepares its unwind with
  `disposeNow` false and discards only once the cleanup record is confirmed — but the
  defect CLASS predates it and remains in `rollbackSubscribePacket` and the packet's
  unused-path unwind, both filed in `docs/ROADMAP.md`. Session teardown never had it:
  `claimTeardown` wins a durable ownership marker first, and only a WON claim discards.
  Disposing late is recoverable rather than stalling, which is what makes the reclaim's
  order safe: `materializeQ2AffOnBehalf` discards, source-acks and reaps a claim whose
  record no longer names its generation.
- **SEPARATELY, the v5 UNSUBSCRIBE is acknowledged**, and its UNSUBACK is made truthful:
  the packet's true per-filter reasons are restored in place of the 0x83 whenever the
  attempt's own landed continuation has fired by the time the packet tail loads its flag.
  The residual is exactly that scope. Whenever PROOF is unavailable at the flag load — the
  resolution deferred by a busy fence or gate, an unreadable read, an ambiguous
  re-attempt, or a re-attempt rejected while the record reads at-base or is unreadable —
  the unsubscribe may be durably applied (already landed, or landing before or after the
  acknowledgment, including a verdict arriving between the flag load and the enqueue)
  while the 0x83 stands. The guarantee is defined at the flag-load linearization point,
  not at socket write time. It is NOT claimed strictly narrower than before: an
  ambiguously-successful re-attempt can durably apply an unsubscribe whose original
  proposal alone would never have landed, a new execution the forward-resolution posture
  accepts. 3.1.1 is unaffected — no per-filter codes, and the error closes the connection
  with no UNSUBACK.
- **A DISPLACED connection is not acknowledged, with one interleaving left open.** The
  acknowledgment is refused when this connection's one server-initiated DISCONNECT has
  already been ATTEMPTED, read under `c.mu` in the same critical section as the write —
  which is what every displacement reaching that point has done. (The tail also samples
  `sess.c == c` beforehand; that half is defensive and changes no reachable outcome
  today.) What is NOT covered is a displacement that detaches without ever notifying —
  one whose 0x8E the CONNACK gate refuses, or whose claim an earlier writer already
  spent — landing after the ownership sample: such a connection can still receive its
  UNSUBACK. That is the pre-existing "nothing gates non-DISCONNECT traffic" residual of
  the claim mechanism, narrowed here rather than closed.
- **Base 0 is not excluded: the create is conditional
  ([issue #31](https://github.com/nberlee/mqtt-nats-broker/issues/31)).** A first-ever
  record write carries the expected-last-subject-sequence header at 0, where it means "the
  subject must currently be empty". An ambiguous create therefore flows through the
  ordinary arms and is settled by RE-ATTEMPTING it, exactly as any other base is. What
  remains at base 0 is not specific to it: an absent record whose re-attempt is refused
  10071 is still classified foreign fail-safe, for the reason item 7 of "A definite
  record-CAS rejection is settled by a probe, with bounded convergence" states.
- **A record found BELOW the attempt's base is classified foreign fail-safe**, not proven:
  sequences are monotonic within a stream incarnation, so that shape implies a reset or
  re-provisioned store. Nothing is adopted and nothing is written there.
- **A FOREIGN unconditional write can supersede this broker's conditional write, and
  that is not fixed here.** The route is an UNCONDITIONAL foreign write, which carries
  no expectation for any check to compare (a competing CONDITIONAL write off our base is
  excluded — see the same-base boundary below). **The direction matters, because the
  reverse is not reachable.** If the unconditional write is admitted first it is recorded
  in the stream's in-flight state, so our later expected-sequence re-attempt is REFUSED;
  and if it has already applied, the moved subject sequence refuses the re-attempt too.
  What is reachable is the other order: our re-attempt is admitted, and the unconditional
  write lands afterwards and overwrites it — the record then holds a body this broker
  never wrote, while the local session believes its own write settled. This is the
  pinned per-subject-CAS
  linearization contract failing (`docs/ARCHITECTURE.md`, "JetStream behaviors this design
  depends on"), and it fails identically for EVERY arbitrating CAS this broker makes: the
  definite-rejection probe's re-attempt of current memory, the repair retry's exact-byte
  re-send, and any ordinary save. What this change contributes is FREQUENCY, not the
  window — the resolver now writes where it previously only read. Closing the window is out
  of reach (production NATS is external, and the only apply-time-rechecked precondition
  compares a stream-wide value), so what `$MQTT_sess` carries instead is a **parent
  pointer** that makes the outcome recognisable. See the next section for exactly how much
  that buys.
- **This broker's original and its re-attempt cannot both commit, and the design no
  longer rests on tolerating it if they did.** Both are broker-authored conditional
  writes off one base, so the same-base boundary below excludes the second. The
  tolerance described here is RETAINED as ordinary defensive depth, and it is NOT
  coverage of the unconditional route: an external replay supplies no second
  acknowledgement for this broker to adopt, so the reasoning below does not
  transfer to it. Both landings would carry IDENTICAL bytes, log order makes the
  re-attempt's sequence the surviving one, and `$MQTT_sess` is `MaxMsgsPer: 1`, so the
  duplicate is discarded on arrival and the end state is one record with those bytes at the
  adopted sequence. The cost is one consumed stream sequence and one extra (idempotent)
  persist notification. No cluster leader-transition test exercises the double commit
  itself — making an accepted-but-unapplied entry survive an election deterministically is
  not something this harness can do — so what is pinned by test is the CONSEQUENCE: two
  identical framed writes both landing leave exactly one record, with the attempt's bytes,
  at the sequence the broker adopted.
- **An ABSENT record is fail-safe too, and one window stays open.** A clustered stream
  checks the expected sequence only before proposing, so a proposal already accepted into
  the log applies even if an exact-sequence delete removed the record in between — an
  absent subject is therefore not proof that the attempt is dead. The resolver arbitrates:
  a re-attempt refused with **10164** (a write for the subject is in process, possibly that
  proposal) leaves the session UNRESOLVED rather than disposing it. A refusal with
  **10071** is classified foreign, and that is the residual: an unconditional foreign
  write carries no expectation for any check to compare, so a body that lands on the
  subject is still read as not-ours.
  (For a competing CONDITIONAL write the
  route is closed — see the same-base boundary below.) Narrowed from "absence is a
  verdict", not closed.

### A forked session record is RECOGNISED, and its recoverable grant REPAIRED

`$MQTT_sess` records carry `WID`/`PWID`, a parent pointer, so a survivor that provably
**CLAIMS the parent** of the record this broker was acknowledged for is recognised as a
SIBLING — which is what mints the repair grant. No record-derived route reports it as a
takeover ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)).
The client is told **0x89 "server busy, try again later"**
instead of 0x8E, which invites the reconnect 0x8E forbids. Five classified paths consult
it — the definite rejection probe (bound and unbound), the ambiguity resolver, the two
CONNECT-time saves, and the persist observation's eviction worker. See
`docs/ARCHITECTURE.md`, "Recognising a forked session record".

What it does NOT do:

- **The persist-observation route now classifies, asynchronously, and that leaves its own
  residuals.** The eviction runs on a per-client worker that loads and classifies the
  surviving record before acting; on a body claiming our own parent it answers 0x89
  and leaves the
  displaced incarnation's delayed-Will outbox records pending. What that does not close:
  - a **lost observation is no longer lost**, and neither is a refused eviction: the
    observation channel is the session-record watch, and the committed-read backstop
    on the periodic pass re-reads every resident session's record and re-fires any
    trigger no decision consumed (`evictDecided`). What that costs is LATENCY —
    convergence is bounded by the next backstop pass that reaches the session, not by
    a fixed interval, because the pass is serial and does blocking JetStream work. See
    `docs/ARCHITECTURE.md`, "The session-record watch";
  - the watch itself can still **duplicate or drop** deliveries (an ephemeral
    `AckNone` push consumer, no flow control, delivery state not quorum-replicated);
    duplicates are inert (max-watermarks plus coalescing) and drops are the backstop's
    business. Nothing recreates a deleted or inactivity-reaped watch consumer under a
    live manager: the watch stays absent and the backstop alone converges until the
    next manager start;
  - the MOVED-record and lost-observation subcase is closed outright. Every broker is
    built from this tree (see the Compatibility boundary), so there is no older path to
    be asymmetric with. The bound deleted-record case is the next bullet;
  - a record that was **deleted** rather than moved is handed to the ownership marker,
    which converges an UNBOUND session. **Its BOUND outcome is split, and only one half
    converges.** Where the session's generation reads noncurrent in its authority
    (outstanding or retired), that standing plus the record's absence plus a full
    in-fence revalidation is a LICENCE, and the periodic pass retires the bound session
    itself with no traffic from the client, reporting **0x89 "ownership unsettled"**,
    never a takeover, since no record shape demonstrates a successor
    ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)). Where
    there is NO such licence (the authority unreadable or undecided, or still reading
    this generation current), nothing converges: the marker stays armed and a bound Keep
    Alive 0 client that never sends again may strand for the life of the connection,
    until traffic drives the pre-dispatch settlement. That remaining half is a
    **permanent stated residual**, not filed work: the licence is the only positive
    evidence available, and absence alone is exactly the inference
    [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s
    site 3 exists to refuse. Absence is a real ownership fact — only a party that claimed
    the record at our sequence can remove it — but it is **not a successor fact**. No new
    connection need exist, and none is asserted. When the record really was removed, the
    disposal is right and the client's reconnect correctly gets a fresh session. When the
    store only failed to load it, the broker reads the absence the store reported, and the
    fresh session is the
    [issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111) /
    [issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112) exposure, not a
    broker guarantee. **The disposal reports one `0x89` for every route to it**: a vanished
    record, an unreadable one, an undecodable one, a below-base one and a valid-shaped
    stranger all report it. Since
    [issue #190](https://github.com/nberlee/mqtt-nats-broker/issues/190), the deleted-record
    routes log their own observations at Warn (`docs/ARCHITECTURE.md`, "What each step
    logs"). The arming read logs the sequence, the generation and the store's answer, once
    per arm. The licensed retirement logs the standing its proof evaluated, the sequence
    and the absence read before its disposal line; its refusal logs the standing it
    evaluated, at most once per arm and none when it refused before evaluating it. The
    bound probe logs the packet, the base sequence, the CAS rejection and the readback
    before its disposal line, and evaluates no standing. The record-watch eviction logs
    the trigger, what carried it, our acknowledged sequence and what its reload read; the
    uncertain-write resolver logs its base, any re-attempt rejection and its readback. The
    CONNECT and subscription-arbitration routes' own rejection arms still log only the
    vocabulary line; where they resolve an uncertain write, the resolver's line applies.
    **Even on the reporting routes, an operator cannot tell a removed record from one the
    store could not load**: both give `wrong last sequence: 0` and "no message"
    ([issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110) /
    [issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111)). The lines name
    the route and the observations, not the cause;
  - **without that licence, the deleted-record shape does NOT converge a bound session
    that never sends another packet.** Unlike the moved-record shape — where the eviction
    worker disposes a bound session itself — arming the marker hands the case to the
    record rejection settlement, whose unbound half refuses while a client is attached and
    whose bound half runs pre-dispatch on that connection's own readLoop. A
    conformant client sends a PINGREQ within its Keep Alive and therefore converges
    within about 1.5 intervals, but a client that negotiated **Keep Alive 0** and then
    goes silent has no such bound, so it can stay resident indefinitely after a lost
    teardown observation. This is the packet-driven property the bound settlement has
    always had (`docs/ARCHITECTURE.md`, "A definite record-CAS rejection is
    outstanding work"), reached by one more shape
    ([issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40));
  - a **serving window**: between the observation and the worker's decision the
    displaced client keeps being served for the worker's latency (a record read plus
    bounded retries). Any record write it triggers is CAS-rejected; deliveries in the
    window are the same exposure a lost notification always had;
  - a **lost newer observation can leave an older verdict's vocabulary to apply** — the
    worker decides from knowledge at least as new as every observation actually
    delivered before its decision, never newer;
  - a **clean-start** fork sibling CONCEDES here, and the reason is the write-lineage
    audit rather than the generation: the classifier does not consult the generation, and
    a create is parentless, so a clean-start sibling and a parentless create pair both
    concede at arm 2's `ackPWID` conjunct. See R-create below. The one-hop limit applies
    as everywhere — including
    through an UNRESOLVED local attempt: a save whose store landed ambiguously leaves
    the acknowledged pair stale behind a free fence, so a remote sibling of that
    unadopted attempt CONCEDES, while a sibling of the acknowledged record itself still
    classifies forked; a stale pair can only narrow the verdict, never manufacture a
    false forked one. Conceding answers `0x89` ownership-unsettled with the Will taken
    through ordinary handling
    ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86));
  - the **timer-cancel** consequences are unchanged in shape: both verdicts cancel the
    session-expiry timer (this broker may not write the record either way, so its timer
    must not fire against it);
  - on eviction, on both verdicts, the eviction tail discharges a parked deferred action,
    or hands a bound connection's live Will to ordinary handling, before the notification
    and the close ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86));
  - the eviction worker runs no cancel scan on any verdict, the displaced incarnation's
    Wills being the claimant's business at fire time;
  - on the forked verdict the preserved outbox record can **still be cancelled at
    `FireAt`** by its lineage-blind anchor, whose `minAt` any later acceptance lowers
    (filed separately);
  - **shutdown-time observations are dropped** once the dispatch gate closes or the
    watermark map is nilled;
  - **warm-up**: a record left in a developer's JetStream store before the recognition
    work carries no lineage; the first save over it stamps `{WID, PWID: ""}`, which the
    classifier refuses, so only the SECOND save yields a classifiable acknowledged pair.
    This is a property of the stored record, not of the writer — every broker runs this
    tree — and the same two-save warm-up applies after any state reset.
- **The recoverable subset of the erased grant IS repaired**, and the rest is not. What
  the reconnect re-asserts is the DELTA between the record this broker was acknowledged
  for and its parent: plain membership with its v5 options, both consumer identities of a
  multi-level filter, the drains an acknowledged packet staged, the
  void-register verdicts, and the PUBREL consumer where the survivor has none. The
  four recorded rejections of a repair are answered rather than waived: it is
  generation-anchored, so a capsule from an incarnation a teardown retired can never
  match; nothing replays bytes, because the payload is a semantic delta between two
  record-sourced snapshots; there is no worker and no repair write, because the only
  applier is the client's own CONNECT on its readLoop holding `sessLocked` and the accept
  transaction; and the write is the accept-save CAS itself, inheriting its conditional
  arbitration, rejection classification and re-drive. See `docs/ARCHITECTURE.md`,
  "Repairing a recognised fork". What it does NOT repair:
  - only a fork of a record **this broker authored**, and never the first record after a
    teardown re-mint: a restored record has no known parent content here, so no delta is
    computable and nothing is minted. A generationless or parentless record is repaired by
    NOTHING;
  - only on **this broker** and only while the survivor it conceded to is still the
    current record in the same incarnation — the capsule is memory, so a restart forfeits
    the repair, and any write since the verdict makes the anchor refuse permanently;
  - only where the survivor's **recorded grant EQUALS the retained baseline** for that
    filter. A filter whose recorded content differs, and two drains for one sid whose
    persisted content differs, are left to the survivor and never repaired: the record that
    is actually durable wins. Equality is not evidence that the survivor's author decided
    nothing about the filter — only that it recorded nothing this broker can see, which is
    the repair-authorization residual stated below. The non-repair is counted in the merge's
    log line, never guessed at;
  - **one losing branch, not the union of all recognised losses**: the first reconnect
    whose accept CAS lands advances the record identity and invalidates every other
    broker's capsule;
  - reaching the **cardinality bound** (256 capsules per account manager) forfeits the
    oldest client's otherwise repairable state. Two ordinary outcomes leave a capsule
    behind — a client that never reconnects here, and one whose reconnect merged, because
    a merge deliberately does not consume it — so the bound is reached by correct entries,
    not only by stale ones;
  - **two drains for one sid whose persisted content differs are refused, so a
    per-sequence progression is not repaired.** The CLAIMS are safe either way: the base
    was already draining, a committed drain adds no fresh claims and completion only
    removes them, so the survivor still names everything it says is owed. What is not
    repaired is a fact ABOUT one of those claims — a PUBREL intent, a packet identifier
    or a store attempt — that our branch acknowledged and the
    survivor's did not. The visible consequence is the survivor's own: recovery treats a
    delivery whose intent it does not hold as still in the PUBLISH phase and may resend
    the payload, which is the state the survivor's branch would have reached with no fork
    at all. Refused rather than merged because nothing orders the two acknowledgements;
  - a session whose record exceeds **64 KiB** (`mqttGrantBodyMax`) retains no bytes and is
    therefore not repairable at all — and the same bound applied to the SURVIVOR refuses the
    whole merge for that pass, because a survivor whose grant cannot be materialised cannot
    show its conflicts and nothing may be re-asserted over it. The capsule outlives the
    refusal (a re-driven pass against a readable sibling can still merge) and dies through
    the ordinary anchor refusal once a landed save makes the record this broker's own. The
    repair holds two record bodies per resident session, and that is bounded rather than
    trusted: a very large subscription set
    forgoes the repair instead of doubling its footprint. The grant is materialised from
    those bytes only on the fork path, never on a save;
  - a repaired **QoS 2** membership whose PUBREL provisioning then fails is no longer
    accepted-but-dead: `processSubs` runs before the success CONNACK now, and that
    failure refuses the CONNECT ([issue #54](https://github.com/nberlee/mqtt-nats-broker/issues/54));
  - **shared-subscription membership and its acquisition-release verdicts are not
    repaired** ([issue #159](https://github.com/nberlee/mqtt-nats-broker/issues/159)).
    An acknowledged shared SUBSCRIBE or UNSUBSCRIBE on the losing branch is not
    recovered: an addition or a changed grant is lost, and a removed membership may remain
    in the survivor. Where the survivor names an acquisition whose release has already
    completed, every resume is refused before a success CONNACK, because the generation's
    ledger no longer lists that acquisition; repeated resumes do not repair it, and a clean
    start discards the affected session state. This holds for a 3.1.1 client too, since the
    reconciliation precedes its forced leave. The population is foreign-authored session
    records (the same-base boundary below), not competing broker-authored conditional
    writes. Issue #54 prevents an accepted-but-dead restoration; it neither recovers these
    changes nor resolves that refusal;
- **The verdict does not prove the survivor erased us.** A teardown claim is a full-body
  CAS off the same base, so a sibling can merely have become current after `clear()`
  deleted our record. What is established is only that the survivor is not demonstrably
  a successor of ours.
- **The ambiguity path's treatment.**
  `disposeForeignStateLocked` takes the parked deferred
  disconnect and DISCHARGES that action's
  Will against its original deadline
  ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)).
  **What the discharge does NOT carry is the session's expiry**
  ([issue #30](https://github.com/nberlee/mqtt-nats-broker/issues/30), accepted
  as a residual 2026-10-12): the foreign discharge performs no session
  save and no expiry scheduling, so an ambiguously parked close later disposed as foreign
  leaves session expiry to the surviving record and its recovery, with no guarantee
  measured from the original deadline. Retained `uncertainLanded` continuations are also
  not cleared, and stay reachable while the old object is referenced, with no fixed
  reclamation bound. Both are PRE-EXISTING on the foreign path and rare: they need an
  ambiguous write and then a foreign verdict.
- **The bound 0x89 close leaves the session resident with its marker armed.** For a
  never-expiring session the object survives the close and the state terminates after one
  failed pre-CONNACK reconnect (whose accept save CASes against the forked record and is
  rejected, evicting the object), or sooner if the periodic unbound settlement runs first.
  That reconnect is silent: `c.mqtt.sess` is not assigned until after the accept save.
- **The one-hop limit is reached by ordinary operation**, not only by exotic histories.
  Once a landed save advances the acknowledged pair from `{a,p}` to `{c,a}`, a delayed
  sibling `{b,p}` of the PREVIOUS acknowledged record classifies as unrelated and concedes
  — which is precisely the fork this mechanism is about, missed because the base moved
  first.
- **Detection is LIMITED by an unstamped stored record, not disabled by it.** A save over
  a record that carries no lineage still writes a fresh `WID`, so siblings formed from
  that stamped base are detectable. What concedes is a fork based on the unstamped record
  itself, until one save establishes a new base.
- **Takeover versus takeover at one base is arbitrated by the record CAS.**
  [issue #31](https://github.com/nberlee/mqtt-nats-broker/issues/31) made
  every record write conditional, base 0 included, so two frontends writing off one base
  produce exactly one winner and a definitely-rejected loser that re-drives onto the
  winner's record — and the same-base boundary below makes that unqualified for two
  broker-authored conditional writes rather than true only within a term. What is NOT
  recognised is the pair produced by a write no CAS can exclude — an unconditional
  foreign one — where both records exist and the loser's is
  erased: a create is parentless, so that pair concedes. A clean-start side concedes for
  the same reason. A side whose observation
  was lost still decides nothing until the backstop reaches it.

  **A CREATE IS PARENTLESS, and the recognition it would supply is GIVEN UP.** Since the
  write-lineage audit, no create draws a parent from any source: not from the authority,
  an adopted marker's own `PWID`, `clear()`'s stamp of the record its claim held, or any
  session-interval register. Every route by which such
  an inheritance produced a verdict was reachable equally by a FALSE fork, and there was
  no route on which it was reachable only by a true one.

  There are two failure DIRECTIONS. A **missed recognition** concedes. A **false fork**
  reports a fork where none was proven and mints a repair for it; that is the dangerous
  direction. The create side has only the first.

  - **R-create — the parentless create pair is not recognised.** Two records both carry
    no parent — so arm 2's `ackPWID != ""`
    conjunct concedes from either orientation and the erased side concedes about a
    takeover nothing arbitrated. This
    subsumes every create-side sub-route: a creation, a reopen, a genuine first-ever
    interval and a client whose earlier lifecycle retired all reach the same concession by
    the same conjunct, with no interval identity to diverge, replay or regress.

    Pinned in both orientations by
    `TestMQTTParentlessCreateConcedesFromBothOrientations` across all three production
    create paths, and end to end on the wire by
    `TestMQTTCreateForkE2EAnswersUnsettledToTheDisplacedClient`.

    **Its cost is not vocabulary.** The conceding side reports 0x89 exactly as a
    recognised fork does
    ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)),
    and destroys no durable Will state either. What differs is the REPAIR: a
    recognised fork mints a grant anchored to a record proven to claim our parent, and a
    concession mints nothing, because nothing was proven.

    **The residual is conditioned on EVIDENCE, not on a rollout.** It stands unless a
    route is found that produces a true create-pair verdict without also producing the
    false ones. A reserved parent token stamped on the record-absent arm is refused
    ([issue #33](https://github.com/nberlee/mqtt-nats-broker/issues/33)).

  - **R3 — a delayed same-base proposal that outlives an interval. CONDITIONAL: every
    consequence below holds IF this interleaving is reachable, which is not settled —
    see the closing note of this bullet.** Suppose a child write admitted
    against record `P` applies after `P` was properly retired and deleted and a create
    `X` took its place. `X` does not inherit `P`'s identity, so the lineage
    verdict is a CONCESSION rather than a fork, and nothing is repaired. Its other
    costs — all equally conditional on the supposition above, and all PRE-EXISTING: the
    survivor wins the
    single slot either way, so `X`'s granted state is lost and unrecoverable; the
    restore's deletion of the survivor, an unmarked record of a noncurrent generation, is
    destructive where it added state;
    the [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)
    stranded-session route applies; and a delayed STATE-CHANGING save can have its client
    acknowledged for membership the fence subsequently deletes — a conditional false
    acknowledgement that is a property of the delayed-proposal window and the fence.

    **What is and is not settled about R3.** The same-base
    boundary below is about two broker-authored CONDITIONAL writes taken from ONE base.
    R3's interleaving is a different shape — it involves a DELETE and a create at base 0 —
    so the boundary neither states it nor closes it. **Whether R3's interleaving is
    reachable at all is NOT settled**: that it is excluded by proposal ordering and
    the in-process per-subject guard is argued but not verified against the pinned
    server. Both writers reach
    whatever remains identically: the batch's apply-layer behaviour is measured
    (`test/depproof/README.md`, R-batch) and its refusals are the same code —
    `ProposeMulti` carries `proposeLocked`'s captured-term comparison verbatim, and a
    batch commit derives its expectation through the same
    `checkMsgHeadersPreClusteredProposal`.

  - **R4 — out-of-band record deletion.** `$MQTT_sess` must have `DenyDelete == false`
    because the broker's own deleter needs it, so an operator deleting a live record
    leaves the authority untouched. What it produces is a concession. Say the
    interval's create is `C{PWID: ""}` and an acknowledged save made it `S{PWID: C}`. An
    operator deletes `S`; the next create is `N{PWID: ""}`. Against a broker acknowledged
    for `S` that is a CONCESSION — `N` carries no parent, so nothing matches. Against one
    still acknowledged for `C` it is equally a concession. Eliminating either would need
    durable evidence of the record actually
    deleted rather than the last one retired, which no in-broker fence can supply for a
    deletion the broker did not perform.

  - **Not a recognition route: a teardown claim can be regressed by a write it cannot
    exclude.** The teardown claim every `clear()` caller takes is a full-body CAS at the
    record's sequence. Its route is
    an UNCONDITIONAL foreign write, which carries no expectation for the check to compare;
    a competing CONDITIONAL successor off the same base is excluded by the same-base
    boundary below.
    **Only ONE ordering is reachable.** The claim is CONDITIONAL, so it cannot be the one
    that lands
    last: if the unconditional write was admitted first it is in the stream's in-flight
    state and the claim is refused, and if it has already applied its new sequence refuses
    the claim too (the same admission rule stated for the re-attempt above). The reachable
    order is claim-FIRST, then the unconditional write, which evicts the marker and leaves
    the hollow survivor; the claim batch already made the generation noncurrent, so the
    restore deletes the survivor as an obsolete record, and a client whose save succeeded
    can lose its resumable state.
    Parentless creates do not narrow it — the claim
    is a record write of its own, not a create. This is the claim-apply window
    every `clear()` caller carries. Narrowing it means
    durable evidence of the interval a claim overwrote, which is new durable state for
    every caller.

  **What the AUTHORED-RECORD fork retains, and why.** Two CAS writes off a base this
  broker actually held still classify as siblings, and `sess_fork_repair.go` still
  repairs the grant one erased.

  At the pinned nats-server no Raft-level field preserves "these entries came
  from one `ProposeMulti`"; entries are pushed individually, popped as whatever prefix
  exists, regrouped by size thresholds, and each group rechecks leadership on its own.
  Batch identity is carried in the stream
  entry encoding and enforced at apply, so a committed prefix applies **nothing**, and
  the accepted CONNECT's authority and record commit together or not at all. The R-batch row
  is measured (`test/depproof/README.md`), and the broker's own use of the batch is
  asserted at the store boundary by `TestMQTTAcceptBatchReplicatedIndivisible`.

  **The same-base boundary (authoritative; other sections reference this one).** State it
  in three parts, and do not collapse them:

  1. **Closed.** Two BROKER-AUTHORED CONDITIONAL writes on `$MQTT_sess` taken from one
     base cannot both apply. Every broker-authored production writer of the record
     subject sets `Nats-Expected-Last-Subject-Sequence` — the accept batch, the
     non-accept save, the teardown claim and the expiry sweep's stamping — and the
     admission trichotomy then closes it: in the same term the second is refused as
     in-process contention; if its expectation was read in a term that has ended it is
     R-old, closed by the captured-term comparison; if it is read and proposed in the new
     term, the leader admitting it must still expose the earlier applied state, which is
     R-new. [issue #34](https://github.com/nberlee/mqtt-nats-broker/issues/34)
     established that trichotomy. No statement here may explain live behaviour by "two
     writes off one base can both apply".
  2. **Still open.** The same durable END STATE — a foreign body in the one slot, off a
     base this broker held — remains reachable, because an **unconditional** write is not
     a write the trichotomy speaks about at all. `test/depproof/README.md` scopes the
     proof to writes CARRYING a per-subject expectation; a headerless direct publish to
     `$MQTT.sess.<domainTk><cidHash>` carries none. Nothing validates record provenance
     at restore: `createOrRestoreSessionWithin` checks JSON, client ID, reserved membership,
     generation, the affine pair, teardown/retirement and overdue state, then adopts
     `WID`/`PWID` exactly as given. The open route is therefore any **foreign-authored**
     write: an unconditional one, or a conditional one expecting the current sequence,
     which applies as an ordinary successor while carrying lineage fields its author
     chose. Elsewhere this corpus names that class "an unconditional foreign write"; a
     publisher able to write one can write the other, so the shorthand changes no
     conclusion. Only the admission-order claims — a foreign write superseding this
     broker's own in-flight conditional write, and the teardown claim's claim-first
     ordering — depend on the write carrying no expectation. The reserved-namespace
     guards deny `$MQTT.>` to MQTT
     clients; they are not a guard against permitted NATS publication.
  3. **Untouched**, and the reasons differ per stream — do not collapse them.
     **Deletes** carry no per-subject expectation, so no admission closure speaks about
     them. **`$MQTT.inflight.`**
     ([issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38))
     needed no lineage;
     its identity-confusion route is remedied by identity conditioning plus bounded
     destruction. **`$MQTT_qos2assign`**
     ([issue #37](https://github.com/nberlee/mqtt-nats-broker/issues/37)):
     every claim write is funnelled through one CAS helper that always emits its
     expectation, so it needed no lineage;
     [issue #67](https://github.com/nberlee/mqtt-nats-broker/issues/67),
     [issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68),
     [issue #69](https://github.com/nberlee/mqtt-nats-broker/issues/69) and
     [issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)
     are findings this admission closure does not speak to. **`$MQTT_qos2in`**
     ([issue #36](https://github.com/nberlee/mqtt-nats-broker/issues/36)):
     every write there carries its expectation, so it needed no lineage;
     [issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66) and
     [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) are findings
     this admission closure does not speak to.
     **`$MQTT_origin` and `$MQTT_teardown` are not in scope at all**: neither stream's
     records exist and both streams are REFUSED at startup. Nothing above retires a
     statement about any of these.

  **So the classifier is retained, on part 2.** Its predicate
  `found.PWID == ackPWID && found.WID != ackWID` establishes that
  the surviving body CLAIMS the same parent — never that it is provably descended from
  it, which unvalidated restore forbids anyone from concluding. That is still exactly the
  claim needed: a body claiming our parent does not establish a takeover, and classifying
  it foreign would dispose the session (`sess_rejected_write.go`, foreign arm) and skip
  the repair capsule.

  **What the re-founded route costs the REPAIR, stated as a residual.** The repair's
  conflict predicate (`mqttSurvivorDecidedGrant`) re-asserts our delta for a filter only
  where the survivor's grant EQUALS the retained parent's — read as "the survivor made no
  decision about this filter". Under the route this audit retired (two legitimate brokers
  racing off one base) that inference was sound, because the survivor was another broker's
  record. Under the route that remains, the body is whatever an unconditional publisher
  wrote, and equality with the baseline is no longer evidence about intent. Three things
  bound it, and none of them makes it an invariant. The predicate is conservative in the
  only direction that matters: anything the survivor states DIFFERENTLY is left alone and
  the non-repair is counted and logged, so a deliberate divergent grant is never
  overwritten. The re-assertion is applied by the client's own CONNECT under the accept
  save's CAS, not by a background writer. And an actor able to publish an arbitrary body
  to `$MQTT.sess.<domainTk><cidHash>` can already set that session's state directly, so
  the repair grants it no capability it did not have. What is NOT claimed is that the
  survivor made no decision — only that it recorded none this broker can see. Repair
  authorization is therefore weaker than classifier retention, and deliberately so: the
  classifier's conclusion is negative (no takeover is established) and needs no provenance,
  while the repair acts, and acts on an inference from body equality.

  Two tests carry that, and they are not interchangeable.
  `TestMQTTAuthoredForkStillClassifies` pins the classifier's SEMANTICS; it constructs
  lineage values and calls the predicate, so it says nothing about live reachability.
  `TestMQTTForkedRecordE2EAnswers0x89AndPublishesTheWill` is the retention oracle: it
  lands a valid-shaped record with an unconditional store and proves the live connection
  reaches the classifier, is answered 0x89, and publishes its Will.
  `TestMQTTForkedRecordE2EConnectRebuildsFromRecord` proves the capsule restores real
  delivery. Together they are what stops every concession above from being satisfiable by
  a classifier that had simply been removed.

  Both remaining bounds are unchanged. **No false verdict can resurrect state**: a
  capsule minted by the persist-observation route can never be APPLIED to a create,
  because the anchor requires generation equality and a create carries a freshly minted
  generation. And the **surviving record is deleted by the CONNECT restore wherever it
  carries a noncurrent generation** — R3 by construction, R4 only when the survivor
  happens to carry one.

  What remains structurally excluded is narrower than "no missed detection", and after
  this audit it is narrower still: every pair of creates concedes, whether or not they
  belong to one interval, because neither carries a parent. What no interleaving can
  produce is a FALSE fork between two creates, which is the direction the deletion buys
  and the reason it was taken.
- **The Raft window itself is not reproduced by any test.** What the tests stage is the
  DURABLE OUTCOME — two records off one parent, the later surviving under
  `MaxMsgsPer: 1` — with an unconditional store. Not reproduced: pre-proposal
  admission against stale applied state, the cleared in-process map, two success
  PubAcks to distinct brokers, and a second election. The replicated-JetStream tests
  pin that the pair survives Raft, a broker handoff and a node restart, which is a
  different claim and is stated as one.
- **A drain whose consumer another broker decided is NOT reinstated, and what only it
  carried is lost
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)).**
  Fork repair reinstates a consumer of ours
  only while it still serves; a DRAIN of ours whose consumer the survivor's tenure has
  since disposed of (its record did not name it) is omitted, identity and contents. Where
  that drain carried evidence or pending work no independently continuing exchange
  represents — a PUBREL intent persisted before its exchange's PUBREC advance (the
  inventory still reads `Publish` and cannot infer the PUBREC), or an identity-bound
  release request — an owed PUBREL can stay unproduced, or a nonterminal exchange can keep
  its packet identifier, Receive Maximum capacity and resource holds for the generation's
  life (a Receive Maximum 1 client then receives nothing further); a reconnect alone does
  not repair it. Scope: a recognised erased branch carrying a drain the survivor lacks,
  AND a cross-broker settlement deciding its source, AND such drain-only work. Ordinary
  crash and reconnect recovery is not affected; no completion is inferred and no
  identifier released from the omitted drain. A MEMBERSHIP whose consumer was decided
  keeps its grant and gets a fresh consumer from the resume reconcile; what that consumer
  could no longer deliver is the vanished-durable repair's existing loss.
- **Fork repair's fence can refuse a CONNECT under sustained authority writes.** When fork
  repair reinstates a consumer, the accept's handoff preparation must find the outbound
  authority exactly where fork repair read it, and any write since — a disposal, or an
  unrelated write by a still-live predecessor connection — forces a full re-drive. Under a
  sustained stream of such writes the existing bounds (three full re-drives, the ownership
  deadline) end the CONNECT in a retryable refusal rather than a guaranteed acceptance. An
  unreadable fork-repair read also refuses the CONNECT before its accept, the repair kept
  for the retry.

### A definite record-CAS rejection is settled by a probe, with bounded convergence

A rejected session-record CAS says the subject moved, and the only thing that evicts a
displaced session object otherwise is an at-most-once core-NATS persist notification. The
settlement re-attempts the write so a fresh CAS arbitrates ownership (see
`docs/ARCHITECTURE.md`). What it does *not* promise:

- **For an UNBOUND session, convergence is bounded by the pass's SCHEDULING, not by the
  sweep interval alone.** The settlement runs on the next periodic pass that reaches
  the session. That pass is the same serial, unbudgeted walk over every resident session
  that the residency residual above describes: it performs blocking JetStream work per
  candidate that needs it, so a session late in the walk converges after roughly the
  interval PLUS the backlog ahead of it (order N × the JetStream request timeout for N
  candidates doing round trips). A pass budget is a candidate follow-up, the same one the
  residency residual names; until it exists, the honest bound is "the next pass that reaches
  this session", not "one interval".
- **A BOUND session is settled before its next packet is dispatched, and that is narrower
  than "never serves a displaced client".** The gate runs per packet inside `mqttParse`,
  claims the ownership gate as the bound client, and serves only on a landed CAS; every
  other outcome closes the connection — a `0x89` ownership-unsettled ATTEMPT when the
  probe proved the session foreign (it claims no successor, which the probe never
  established; [issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)),
  a `0x89` "server busy" attempt when nothing was established, and
  SILENCE when the session was found REBOUND (the displacement owns the notification and
  makes its own attempt; a courtesy packet here would contradict it on the same socket).
  Each of those is
  an attempt rather than a delivered packet: a connection's one server DISCONNECT is claimed
  once (see (10)), the displacement notification is additionally gated on the CONNACK, and
  a write can lose to a concurrent close. A refused ownership claim is retried while this
  connection is still the owner rather than read as a verdict. What that leaves:
  1. **Outbound deliveries continue** to the displaced client until an inbound packet
     triggers the settlement, the periodic backstop pass reaches the session, or the
     connection ends. Closing that needs a delivery-side gate, which nothing here
     provides.
  2. **A silent client with keepalive 0 is never reached by the pre-dispatch gate.** It
     converges at the periodic backstop pass or at unbind. For the gate, the bound is a
     conformant client's PINGREQ — about 1.5 keepalive intervals — and a client that
     promises nothing is owed nothing.
  3. **The packet that races the marker's arming is served.** A rejection that lands after
     a packet's pre-dispatch check is invisible to it; the NEXT packet gates. This is
     inherent to any check-then-dispatch: a barrier synchronised with the arming would
     deadlock, because arming happens inside the save on the dispatch path itself.
  4. **A no-verdict close may drop a connection whose session was still ours.** That is the
     availability side of failing closed. The Will then follows the ordinary close rules,
     which includes the rejected-close Will publication residual below.
  5. **While suspended by an unresolved write of ours, the connection fails closed
     immediately without probing** — no probe is possible — and the teardown follows the
     courtesy write, which is deadline-bounded rather than able to defer the teardown
     indefinitely
     ([issue #39](https://github.com/nberlee/mqtt-nats-broker/issues/39)). That
     0x89 goes through the shared claim like every other
     server DISCONNECT, so a displacement that already notified this connection suppresses
     it and the close is silent.
  6. **The protection is per OWNING broker** (see the last bullet): a session's bound
     split-brain is closed by whichever broker owns that session, and no broker acts on
     another's residents.
  7. **The AT-BASE false foreign verdict is CLOSED at every CAS base, base 0 included;
     one fail-safe residual remains.** The uncertainty resolver does not clear an
     ambiguity on a plain load at the base sequence: it RE-ATTEMPTS the attempt's exact
     bytes, so a late-committing proposal loses that arbitration instead of being read
     later as another owner's record. Every create is conditional
     ([issue #31](https://github.com/nberlee/mqtt-nats-broker/issues/31)),
     so base 0 is settled the same way as any other, and two brokers creating one
     session from nothing are arbitrated rather than one erasing the other.
     That is unqualified for two broker-authored conditional writes — a create is
     conditional too, base 0 meaning *the subject must currently be empty* — see the
     same-base boundary below. What remains is a parentless record arriving by a route no
     CAS excludes (an unconditional write, or an out-of-band deletion then a create),
     which the loser cannot tell from an ordinary takeover; closing that needs a durable
     identity for the empty-subject interval.
     Still open, and NOT covered by the closure:
     - **an absent record whose re-attempt is refused 10071** (nothing in process for the
       subject). That refusal does not prove the ORIGINAL proposal is dead, and an
       unconditional foreign write is excluded by nothing, so a body landing on the
       subject afterwards is still classified foreign — evicting
       the session and closing a live connection before its own write lands. Narrowed
       (10164 defers instead of disposing) rather than closed; see the settlement
       section below. That close reports `0x89`
       ownership-unsettled rather than `0x8E`, and the connection's Will is CONSUMED rather
       than discarded, so a wrongly-classified live connection does not lose its Will and
       is not told to stop reconnecting
       ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)).
  8. **An ambiguous probe's fail-closed close parks a memory-only teardown**, so a crash
     before resolution loses the parked Will and the original expiry deadline. That is the
     pre-existing parked-teardown exposure, newly reachable from this path.
  9. **The park after an ambiguous probe is not guaranteed.** Between the sentinel return
     and the close bookkeeping, the periodic pass's bound-uncertain resolver can classify
     foreign and dispose first, reaching the owed-Will arm the Will bullet below names.
  10. **At most one server-DISCONNECT ATTEMPT per connection, which is narrower than one
      delivered packet with the right reason.** The second-DISCONNECT class is closed: the
      notification is a per-connection claim (`mqttClaimDisconnectLocked`) shared by all four
      displacement paths, the parse-error footer, the packet-too-large 0x95 and the shutdown
      drain, so no second server DISCONNECT can follow a first on one socket, which is what
      [MQTT-3.14.4-1] forbids. The guarantee is about the COUNT, which is what the claim
      enforces. Every enqueue-path writer consumes it in the
      same `c.mu` critical section as its write; `shutdownDisconnect` is the exception and
      RESERVES it, claiming under the lock and attempting its capped write
      (`writeActionlessFrameBy`) after releasing it.
      What remains:
      - **Zero notifications is a legal outcome.** The displaced arm closes synchronously
        while the displacer notifies asynchronously, so the socket can be gone first; a
        3.1.1 or size-suppressed build never reaches the claim; a connection displaced
        before its own CONNACK is closed silently by design ([MQTT-3.2.0-1]); and the
        shutdown drain can spend its reservation and then write nothing — suppressing a
        competing displacement DISCONNECT — if the process dies or the capped write fails
        after the unlock.
      - **A notification can be dropped for an already-acknowledged client.** The CONNACK
        gate is read under `c.mu` and the flag is stored inside the CONNACK write's own
        critical section, so a notifier entering AFTER that write always sees it. Entering
        BEFORE it, the notifier reads `false` and stays silent, and the client gets a
        success CONNACK followed by a silent close. Nothing can retract bytes or predict a
        future CONNACK, so this ordering is accepted; it is strictly better than the
        pre-CONNACK 0x8E it replaces. Its server-side half — the displaced CONNECT's own
        goroutine continuing until the asynchronous close lands — is unchanged by the claim
        and is arbitrated by the session record's CAS, which rejects every write it still
        attempts once another broker has moved the record.
      - **Which reason wins is race-determined**, so the winning attempt's reason — if it
        is delivered at all — can be stale: a 0x89 "try again later" claimed a moment
        before a real takeover is never corrected to 0x8E: written bytes cannot be retracted.
        A client told 0x89 by mistake reconnects and is handled normally.
      - **Non-DISCONNECT packets can still trail the final DISCONNECT** until the close
        lands — a PINGRESP, or an in-flight PUBLISH from a delivery goroutine — which
        [MQTT-3.14.4-1] also forbids. The reader-owned error DISCONNECTs (the parse-error
        footer and 0x95) seal the output gate in the same write section, so nothing trails
        those; the displacement notifications discussed here are not gated, and closing that
        needs a delivery-side gate, which nothing here provides.
      - **The notification write is deadline-bounded**
        ([issue #39](https://github.com/nberlee/mqtt-nats-broker/issues/39)) and
        the persist
        observation's eviction worker holds no lock across it, but it does still issue
        it inline and it takes `c.mu` to do so, so a stalled client still occupies that
        worker — for a time this design puts **no figure on**, only one a non-reading
        socket can no longer make indefinite. The old overlap with a gate-held probe is
        gone — the worker OBSERVES the gate and defers to a holder — at the price that
        the deferral can lose the eviction (bounded retries, then a refused exit).
      - **In-process, so no wire, stream or record state is involved** (see (6)). Every
        broker is built from this tree (Compatibility boundary), so the claim is not
        qualified by a rollout.
  11. **The gate hold is bounded against non-blocking writers only.** "At most one probe per
      arming, roughly three JetStream timeouts" needs the record fence to reach the waiting
      settlement once its current holder releases. The TRY-BARGE half of that is closed:
      `beginRecordTx` announces itself before it contends on `sess.mu`, and every
      non-blocking acquisition refuses while an announce is outstanding, so sustained
      off-readLoop writer activity can no longer pass the fence between try-callers while
      the settlement starves — at most one already-admitted transaction precedes it.
      What remains open is BLOCKING-vs-BLOCKING: `Cond` gives no FIFO, so a newly arriving
      `beginRecordTx` can win the post-broadcast mutex race against an older waiter, and
      identity churn can starve one waiter indefinitely even at a small constant count. In
      ordinary operation there is at most one blocking caller per session, which is an
      observation about the call sites rather than an enforced invariant; a same-client-ID
      CONNECT can still fail against a starved waiter's gate hold. The remedy also has a
      RECIPROCAL cost, accepted deliberately: while blocking writers keep arriving,
      non-blocking writers can be refused indefinitely, and their retries are event-driven
      (packet tails, redeliveries, later register stores, the periodic pass) rather than
      time-bounded — so a refusal on a session that then goes idle converts an immediate
      persistence into one that waits for the next event. The void-verdict release handoff
      is deferred the same way, which lengthens the memory-only window for a staged
      verdict (the periodic backstop's own attempt defers too; the usual convergence is
      the prioritized transaction's own landed save, since every landed save marshals
      current memory). And the never-expire close stamp, the one non-blocking writer that
      does NOT retry, takes its unordered fallback on more occasions — including with the
      fence FREE but reserved for an announced waiter. Nothing is marshalled at the instant
      of that refusal, but the prioritized writer can open its transaction and marshal
      `DisconnectedAt = 0` before the fallback stamps, so that arm reaches the SAME one-body
      exposure rather than a cost-free state. Waiter priority is a per-broker property of
      an in-process fence, and no wire, stream or record state is involved either way.
  12. **A takeover still mid-flight can have its Will published by this connection's
      close.** The rebound arm applies the takeover's own discard rule as soon as the rebind
      is observable. Before the rebind there is nothing to observe: if the bounded retry
      gives up while the session is still ours (a CONNECT holding the gate for longer than
      the spin, without having rebound yet), the fail-closed close marks the Will owed —
      independently of whether its 0x89 attempt is written at all — and the
      takeover's later discard preserves an owed Will by design. Narrow, and the same
      Will-disposition race
      [issue #42](https://github.com/nberlee/mqtt-nats-broker/issues/42) tracks.
- **Sustained contention holds the object for as long as it lasts.** A readback that finds
  the record at the probe's own base sequence, or that cannot be performed at all,
  establishes nothing, so the marker stays and the object is kept until a later pass — at
  one probe per pass, indefinitely if the contention never clears.
  Reading the base
  sequence as ownership is not available as a shortcut: JetStream returns 10164 while a
  write for the subject is in process, so that read is compatible with the contender
  committing a moment later.
- **A rejected close still publishes its Will, and the settlement cannot retract it.**
  When the ordinary close's disconnect save is CAS-rejected by a remote takeover, the Will
  is published synchronously by that close, before anything has classified the rejection;
  a probe that later proves the session foreign cannot take it back. A CAS rejection is
  contention, not takeover evidence, so discarding the
  Will on one would drop a Will a session that is still ours owes, and parking it is
  memory-only and non-transferable. **Accepted as a residual
  ([issue #42](https://github.com/nberlee/mqtt-nats-broker/issues/42) arm (a), 2026-10-12):**
  a remote takeover racing an ordinary finite close can cause one unwanted immediate Will
  from that close, which subscribers may read as a false offline notification; it is never
  a lost Will, and its scope is that close's publication, not an exactly-once guarantee.
  Retracting it needs a durable Will intent. The periodic pass's bound-foreign disposal
  does not reach the takeover arm
  ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)).
- **A rejected finite close that crashes before settlement loses its deadline
  ([issue #41](https://github.com/nberlee/mqtt-nats-broker/issues/41),
  accepted as a residual 2026-10-12).** The ordinary close's finite disconnect save, when
  rejected, leaves `disconnectedAt` set in memory only; a landed probe re-saves it, but a
  crash before any settlement write lands leaves the record reading as connected. Such a
  persistent session can survive its original expiry deadline and resume later than the
  client asked; recovery may reconstruct a later deadline (the 15-minute sweep stamps it),
  but no bound measured from the original disconnect is guaranteed, and the sweep's origin
  gate can defer it until the originating broker returns. Reached only by a rejected save
  followed by a crash in that window.
- **A takeover with the notification lost and NO local rejection converges at the
  backstop, not at the probe.** The probe runs only where a rejection armed the marker.
  A resident session that never writes again is re-read by the committed-read backstop
  on the periodic pass (see "a lost observation is no longer lost" above), so its
  convergence is bounded by the next pass that reaches the session, not by a fixed
  interval ([issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)).
- **The marker is memory-only.** A crash drops it, which is benign: nothing durable was
  written and the crash removes the object the settlement would have removed.
- **The record arbitrates the last accepted state transition; it is not a liveness
  lease.** A broker that crashes between its accept save and its success CONNACK leaves a
  record that reads as connected with no acknowledged connection behind it, and `Origin`
  is only a configured node name (uniqueness is documented, not enforced). Ownership is
  revalidated by CAS, and no part of this design infers liveness from the record.
- **Protection is PER SESSION, not per account.** No stream, subject, record field,
  header or cross-broker message is added; the probe is an ordinary session save. A
  broker settles the rejections of the sessions IT owns, and the pre-dispatch gate
  protects those sessions — which is the whole account only because every broker runs
  this code (Compatibility boundary). The contender in process is another broker's
  ordinary write either way, which is why the probe retries a CAS instead of trusting a
  read.
- **The never-expire disconnect stamp has outlived its consumer.** It was a Will-fence
  fix: a never-expiring session's close recorded the disconnect time so a later write
  could not read as a live newer connection and cancel an owed delayed Will. That fence
  is GONE — delayed-Will suppression is decided from the Will anchor in the client's
  authority and reads no session record at all — so for a never-expiring session the stamp
  is
  currently inert, every remaining `DisconnectedAt` reader being an expiry path that
  pre-filters on never-expire. The mechanism is retained rather than removed, and this
  entry says so plainly rather than restating a rationale that no longer holds; removing
  it touches the close paths, the rejection probe and waiter priority, and is its own
  change. The description below is of what the code still does. The stamp is taken
  inside a RECORD TRANSACTION when one can be had, which is what orders it: `sess.mu`
  alone leaves a body an off-readLoop writer had already marshalled with
  `DisconnectedAt = 0` free to
  land after the Will's origin sequence is captured, while holding the fence means every
  earlier marshal has completed and advanced the sequence that capture reads. The
  acquisition is NON-BLOCKING, and what a refused acquisition costs is stated exactly: the
  close **still stamps**, unordered, so every marshal from that point on — the rejection probe
  included — carries the disconnect time, and the residual is at most the ONE body already
  marshalled inside an open transaction, which no non-blocking form can order against.
  Refusal has two causes and the same cost. An open (or already-admitted) transaction is
  the case above. WAITER PRIORITY refuses on a FREE fence reserved for an announced
  blocking writer: nothing is open at the refusal, but that writer can take `sess.mu`,
  open its transaction and marshal `DisconnectedAt = 0` before the stamp is taken, so the
  exposure is the same one body rather than none. Because this site does not retry, waiter
  priority gives more occasions of this same residual — not a cost-free arm (residual 11
  above).
  Stamping there is not optional: the probe is a writer this change ADDS, and skipping it
  would leave the probe free to persist current memory with `DisconnectedAt = 0` at a newer
  sequence, which the fence reads as a reconnect. The fence is not WAITED for, because
  waiting bought two defects for one fix — a wait spans the very writer being waited on
  going ambiguous, which makes the close's entry uncertainty check stale, and a park taken
  after a wait timestamps the close up to a JetStream timeout late, re-opening an
  already-elapsed Will Delay for a reconnect to cancel. The in-fence arm additionally
  re-checks that the record state is still resolved and parks the teardown if it is not;
  the refused arm makes no such check, because without the fence there is no sound one
  to make. The field is inert for expiry (every reader pre-filters on never-expire), and
  the pre-existing finite-close window where the purge's own write publishes
  `DisconnectedAt = 0` before the disconnect save corrects it is unchanged — not widened,
  and not bounded in time either, since that corrective save can itself fail and the
  window then lasts until some later settlement succeeds.

### Delayed-Will suppression: the Will anchor, and what still escapes it

A delay-capable CONNECT allocates a Will anchor in its own acceptance batch on
`$MQTT_sess`, and every later acceptance of the same lifecycle lowers the anchor's
`minAt` to its own acceptance time in its batch
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)). A claimant
suppresses a delayed Will only when its anchor's `minAt`, an acceptance of that EXACT
client strictly newer than the connection that created the Will, is BEFORE the Will fell
due. See `docs/ARCHITECTURE.md`, "Takeover suppression (the delayed-Will anchor)". Its
boundary and residuals are:

- **Two same-base claimant writes across a leader transition cannot both apply for a
  conforming `$MQTT_willq`**
  ([issue #34](https://github.com/nberlee/mqtt-nats-broker/issues/34)):
  neither claimant DIVERGENCE (a reclaim overwriting a licensing decision) nor terminal
  REGRESSION (a reclaim overwriting a committed `done`) is reachable
  against the supported server.
- **What is refused.** A write conditioned on base `S` can only reach the stream
  after a committed `done` has replaced `S` by one of two routes. **R-old** — an
  operation whose captured proposing term outlives that term — is refused by Raft's
  comparison of the captured term against the current one (`nats-io/nats-server#8370`,
  in the pinned floor since 2.14.4 and re-verified on each bump by `make depproof`),
  with two discriminating mutations and a control run on the pre-fence generation.
  That route is closed. Seven further shapes are refuted in
  writing in `test/depproof/README.md`; post-start mirror/source drift is classified
  outside [issue #34](https://github.com/nberlee/mqtt-nats-broker/issues/34)
  rather than left unnamed or falsely refuted.
  **R-new** — a newly elected leader admitting a CURRENT-term write — is refused by a
  readiness envelope and then by the per-subject expectation a serving leader
  reconstructs from its own applied state. The local fixtures and discriminating
  mutations exercise those boundaries; the pinned source identifies them; and a NATS
  maintainer independently confirmed that in-flight ownership and
  applied-before-serving guarantee correct header enforcement across elections
  ([`nats-server#8469`](https://github.com/nats-io/nats-server/issues/8469#issuecomment-5304075553)).
  Four repaired false-positive paths mean the harness remains a canary rather than the
  sole proof; the independent layers are why the route is closed.
- **Why the DIVERGENCE class closes with R-new.** Its ordering differs — the
  first write is a licensing decision rather than `done` — but the admission question is
  identical, and it reduces to the same inventory. For a second write taken from the same
  base to be admitted after the first: in the same term it is refused as in-process
  contention; if its expectation was read in a term that has ended it is R-old, which is
  closed; if it is read and proposed in the new term, the leader admitting it must still
  expose the earlier applied state, which is R-new. What the record CARRIES does not
  change the stream-level admission and sequence mechanisms that refuse it.
- **What the closure says nothing about.** `$MQTT_sess`, `$MQTT_qos2in`,
  `$MQTT_qos2assign` and `$MQTT.inflight.`: the server mechanisms are stream-independent,
  but each of those findings owns its own consequence, and **all of them have been
  audited on their own terms**
  ([issue #36](https://github.com/nberlee/mqtt-nats-broker/issues/36),
  [issue #37](https://github.com/nberlee/mqtt-nats-broker/issues/37) and
  [issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38);
  see part 3 of the same-base boundary above). It also
  does not claim the two backstops below
  the proved mechanisms — an entry admitted anyway is discarded by apply-time log order,
  and beneath that by the store's refusal of any sequence that is not the next one — but
  neither is mutation-proved and neither is part of any claim.
- **Post-start source configuration remains outside the closure.** `$MQTT_willq`
  validation rejects sources at manager initialization, but validation is a snapshot. An
  operator can add a source while an initialized manager keeps serving; its foreign
  writes carry no broker CAS expectation and can replace the one-slot subject. The next
  manager initialization refuses that shape, but the live configuration-drift interval
  is not bounded by
  [issue #34](https://github.com/nberlee/mqtt-nats-broker/issues/34)'s
  conditional-write contract.
- **A duplicate is still possible where no terminal evidence exists.** Everything above
  is about a COMMITTED `done` being taken back. It leaves the sanctioned duplicate below
  exactly where it was, and that is the honest boundary: the broker never discards
  completion evidence it holds, and it still republishes when it holds none.
- **The sanctioned at-least-once duplicate, stated by its real boundary.** That
  boundary is **external publication with no durable evidence of completion**. A crash
  is one way to reach it and not the definition, and there are TWO sanctioned triggers,
  each with its own test:

  1. **Lease expiry** with the publish externally done and `done` uncommitted. Recovery
     cannot tell a crash from a pause, a partition, or a live broker stalled inside its
     own process; all four look identical to it.
  2. **Enqueue ambiguity**, with no lease expiry involved at all: retry exhaustion
     leaves an UNCONFIRMED create, `publishWillFailSafe` publishes immediately, and a
     record that did land fires again later
     (`TestMQTTWillOutboxEnqueueExhaustionAfterLandedWriteDuplicates`).

  Republishing is the correct bias in both, because the alternatives are silence about a
  Will that may be owed, or durably cancelling one that may already have gone out.

  **A live broker reaches this without failing.** `mqttInitiateMsgDeliveryJSA` fans the
  Will out to subscribers first — irreversible, external — and then waits on
  `mqttSubsBarrier` before storing the QoS 1/2 copy; that wait is bounded by SHUTDOWN,
  not by the lease. The wait covers the `processSubs` runs in flight when it sampled
  (later SUBSCRIBEs cannot extend it), and each creates a JetStream consumer per
  filter, so one CONNECT session restore with a few dozen subscriptions on a cluster
  timing requests out holds it past the 30s lease. A peer
  reclaims the still-`publishing` record, reuses the persisted decision and publishes
  again. **One stall yields two publications, not unboundedly many.** `mqttSubsBarrier`
  is per account manager, so the stalled broker's `processSubs` does not stall the peer:
  the peer's worker runs through, commits `done` and deletes the record. A third
  publication needs each successive claimant to ALSO outlive its own freshly minted
  lease or fail terminal reconciliation — possible, but a separate condition rather than
  something the first stall causes.
  Bounding the barrier is not the fix — the fan-out precedes it, so abandoning there
  would skip the store that protects the racing subscriber and trade a duplicate for a
  LOSS. **Accepted as a residual (2026-10-12):** subscribers can receive a duplicate Will
  when a claimant stalls past its lease during subscription restoration; do not advertise
  an unconditional maximum of two. End-to-end phase-aware ownership remains the fix if it
  is taken up.

  The anchor did not introduce this: a slow barrier always let a peer reclaim and
  republish. The peer reuses the persisted decision instead of deciding again, which makes
  an already-permitted trace DETERMINISTIC rather than adding a new one. **This is the
  only duplicate class left, now that the
  terminal regression above is retired**, and the line was always evidence rather than
  liveness: here `done` was never committed and the system genuinely lacks proof of
  completion, whereas the retired class had `done` COMMITTED and then taken back —
  evidence it already held, discarded.
- **A Will anchor whose disposition is lost pins its lifecycle.** An anchor leaves only
  through its anchor transition, run by the broker that holds the Will's disposition, and
  a lifecycle retires only with no anchor left. Three routes leave one standing, and each
  is a stated residual rather than something the broker reaps:

  1. *A crash while a broker holds the disposition* (before its anchor transition, or
     with an OWED Will held in memory): the Will is lost as before, and its anchor stays.
  2. *A possibly-landed Will dropped by the retention cap or an orderly shutdown*: a
     create was sent for its `WillID` and never confirmed, so its anchor stays OWED
     rather than being discharged, because discharging would cancel what may be the only
     durable copy. A record that did land still reaches its terminal path and discharges
     the anchor; one that never landed leaves the anchor OWED for good.
  3. *A CONNECT refused before CONNACK whose anchor removal is still owed at an orderly
     shutdown*: the retained removal is dropped with a warning, and the anchor stays
     ARMED.

  Several such anchors accumulate across clients and within one lifecycle. A lifecycle
  holding 32 anchors refuses further delay-capable CONNECTs of that client (a CONNECT
  without such a Will is unaffected), and its authority and outstanding records are not
  reclaimed. That is cumulative retained state and admission pressure, stated as such.
- **An acceptance survives a CONNECT that never receives its CONNACK.** The acceptance
  batch, and with it the lowered `minAt`, commits before the bind and the CONNACK, and
  several exits between them refuse the connection. The lowered `minAt` stays and will
  suppress the prior Will even though the client never learned it was accepted, the
  same family the pre-existing pre-CONNACK disclosure covers. Abandoning the pending
  acceptance removes only the anchors that acceptance allocated, never the `minAt` it
  lowered.
- **`minAt < FireAt` compares two brokers' clocks, in both directions.** A skewed
  accepting broker can date an acceptance before a Will that in truth fell due first
  (suppressing a Will that was owed), or after one that in truth preceded it (firing a
  Will a reconnect was entitled to suppress). No mechanism here bounds skew; the
  comparison is between the accepting broker's acceptance time and the enqueuing broker's
  `FireAt`.
- **An acceptance still UNCOMMITTED when the decision is taken cannot suppress, even
  though it qualifies.** Eligibility is dated by wall clock while evidence arrives in
  durable commit order, and no reader can see an uncommitted write. Worked interleaving,
  needing neither a leader transition nor clock skew: a Will falls due at `FireAt`; a
  CONNECT takes its acceptance time before `FireAt` and begins its accept batch; the
  claimant claims the record, reads the anchor with `minAt` unset, licenses the publish
  and publishes; the accept batch commits afterwards and lowers `minAt`, and nothing will
  ever read it for this Will, because the persisted decision is deliberately never
  re-derived.

  The remainder is irreducible under three premises this design holds: eligibility is
  dated by the acceptance's own clock; a decision must be reached once the Will falls
  due; and an uncommitted write can be neither observed nor prevented from committing
  later. Two executions — one with no qualifying acceptance, one with a qualifying batch
  still uncommitted — are identical in every durable observation through the licensing
  CAS, so the claimant must decide the same way in both, and publishing is right in the
  first and wrong in the second. Closing it means changing a premise: dating eligibility
  by the acceptance's own durable confirmation instead (a specification change, not a
  synchronization fix, since a reconnect that genuinely occurred during the Will Delay
  would then be ineligible for having stored too slowly), blocking a due Will until all
  writers settle, or a cross-subject arbitration JetStream does not offer here. **No
  temporal bound is claimed.** An ambiguous acceptance write re-sends its ORIGINAL
  acceptance time, so settlement can outlive the first request by a wide margin; the
  statement is logical, not a latency budget.
- **Administrative loss withholds or loses a Will; it never fires an obsolete one.** The
  decision reads the Will's anchor through the authority, and the registry when the
  authority is gone ([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)).
  Pruning an authority whose lifecycle the registry still lists as active (or a registry
  shard that cannot be read) leaves the anchor unreadable, and every claim pass defers the
  Will: it is neither published nor cancelled, indefinitely. Removing an anchor from a
  surviving authority reads as discharged, and the Will is cancelled. Both apply to a Will
  not yet decided: one whose publish decision a claimant already persisted (and then
  crashed before publishing) is published by its recovery without reading the anchor
  again. A whole-bundle reset deletes `$MQTT_willq` with the rest, and every queued Will
  goes with it.
- **A slow store defers a Will, never wedges one.** The decision is one authority read;
  a read that cannot be answered defers the Will to lease expiry and a later claimant,
  never publishing or cancelling it. That is a store-availability condition rather than a
  protocol one, and under it the Will is deferred, never lost or spuriously published.
- **Early cancellation is eager, never authoritative.** The claim pass may suppress a
  not-yet-due Will as soon as its anchor shows a qualifying `minAt`, because that half of
  the
  predicate is monotone. The opposite verdict is not: "nothing qualifies" is never
  persisted and never licenses a publication before `FireAt`. The phase is budgeted and
  cursor-fair, so under heavy churn it can fall behind, which delays a suppression that
  the claimant would make anyway at `FireAt` — it cannot change the outcome.

### Session teardown: arbitrated across brokers, and fenced by the authority

Discarding a session (clean start, a v5 DISCONNECT with expiry 0, session expiry,
takeover-discard) runs under a durable **teardown claim** on the session record
and deletes only resources named after the **retiring session incarnation**
(`internal/mqtt/sess_teardown.go`, `sess_incarnation.go`). A broker that loses the
claim deletes nothing; the release is a sequence-targeted delete whose outcome is
classified by re-reading, never assumed; and a CONNECT that can interpret the record
finishes a claim it finds before starting fresh, so a crashed teardown self-heals
rather than leaking. A record the restore boundary refuses is not adopted by the
CONNECT at all: a reserved-namespace record with a valid generation is still finished
by the expiry path and the orphan sweep whenever it passes the checks those paths apply
to any record (it decodes whole, so no null or shared consumer entry anywhere in `Cons`,
and its affine QoS 2 pair validates; one that fails them is adopted by nothing), but one
with no valid generation is adopted by nothing and persists with its consumers until an
operator resets the stream bundle — the pre-existing consequence of the generation
refusal, since a generation-scoped deletion has no name to use.

The claim makes the generation noncurrent in the same atomic batch that marks the record
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133);
`docs/ARCHITECTURE.md`, "A teardown is one batch"), before it deletes anything, so the
fact survives the one thing the record cannot: an unconditional foreign write evicting
the marker off the record's own subject. The authority then says the generation is
outstanding, and later retired, for as long as it or the client's registry shard stands.
The CONNECT restore reads it, and an unmarked record whose generation the authority no
longer serves is **obsolete**: it is not resumed, and not torn down again (that would
author a second discard of one generation); it alone is deleted at its exact sequence,
with a warning, and the restore reads again, so the client gets a fresh session with
Session Present false. No broker writer produces that shape; it arises from an
unconditional foreign write after the claim, or from the store's revival of a
limit-evicted record after a restart (`docs/known-upstream-issues.md`,
MAXMSGSPER-REVIVAL). An authority the restore cannot read refuses the CONNECT.

What the repair is, exactly: **truthful termination, never restoration.** The deleted
consumers, holds and in-flight registers are gone; what the readers guarantee is that
the session is not served as though they existed. A client whose obsolete record was
deleted gets Session Present false on its next connection, and its QoS 1/2 messages held
by the deleted durables are lost — which is what a session discard means, and why the
window mattered.

Residuals and hard requirements:

- **The hollow interval is bounded by observation, not by an instant.** Between the
  foreign write applying and a reader acting on it, the survivor's broker still answers
  for the session: the next CONNECT for the client deletes the obsolete record, and
  nothing reaps it without one (no sweep condemns a survivor). Nothing is lost by the
  delay that was not already destroyed by the deletions.
- **A finish can outrun the survivor's own observation.** Whoever finishes the marker
  deletes the record, and a bound, silent Keep Alive 0 client on the survivor's broker
  that dropped the marker observation then faces an ABSENT record — the
  [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) shape: its licensed
  retirement converges that client where its generation reads noncurrent in the
  authority, and leaves it stranded where the authority cannot be read, which is the
  residual stated with it. The sweep defers its finish by a pass to narrow the case it
  owns; a CONNECT adoption finishes immediately by design.
- **A whole-bundle reset loses every authority and registry**, along with everything else
  the seven streams hold
  ([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)).
- **A PUBREL durable standing under a RETIRED name is reaped, and the PUBRELs it held go
  with it.** The licence is the name's RETIRED ownership record, which only the batch
  authorizing the resource's deletion writes (every hold released, a disposal decision
  standing) and which is never reversed during the epoch; LIVE-owned and ownerless PUBREL
  consumers are never deleted by the sweep. Such a consumer is one a crash left between
  that authorization and the executor's delete, or one a delayed CREATE resurrected under
  the spent name; nothing may adopt it, so the PUBRELs it holds have no session to deliver
  them. **It is eligible for deletion on the first pass that reaches the name**, with no
  stable-observation grace and no instance fingerprint, since a spent name has no
  construction window to protect; the only vetoes are a session record that still names the
  generation or the durable (or cannot be read) and a consumer config that does not match
  its name. The delete itself is paced: a pass that finds no slot skips the consumer, which
  keeps its PUBRELs until a later rotation's pass gets one
  ([issue #212](https://github.com/nberlee/mqtt-nats-broker/issues/212)).
- **A session record without a generation is rejected, not resumed.** Records
  written before generation-scoped naming existed carry no `gen`, and a CONNECT that
  finds one fails with recreate guidance rather than falling back to hash-only
  names. That fallback is not a weaker form of the same safety: such a session has
  no identity to scope an arbitration with, so its inbound QoS 2 release could not
  be arbitrated against a session discard, and the discard would blind-purge a held
  payload whose releaser had already claimed it — silent loss, and strictly worse
  than the ordering deviation the claim exists to fix. No released broker writes
  such a record, and the `$MQTT_*` schemas carry no compatibility contract across
  versions, so the remedy is to recreate the store. A record carrying a subscription in
  the reserved `$MQTT.>` namespace is refused on the same terms and for the same
  reason (see the namespace section of `docs/ARCHITECTURE.md`).
- **A refused restore that leaves the session resident, or a gate holder that is not a
  CONNECT, can defer a record's expiry to a later sweep pass.** A record-driven expiry
  that finds a due record while the client ID's gate is held yields and consumes its timer
  entry, and a reconcile worker or a delivery that meets a resident session leaves the
  record to it. A CONNECT holding the gate is marked for both, and when it releases the
  gate with no session resident it hands the record to a fresh read ([issue
  #234](https://github.com/nberlee/mqtt-nats-broker/issues/234)). A CONNECT that refuses
  while leaving a session resident hands nothing on (that session's own timer, its
  ownership eviction and the sweep decide the record), and neither does a holder that is
  not a CONNECT (a close's teardown, a resolver, a retirement finisher), whose yields mark
  nothing. A deadline that falls inside such a window is therefore not met. It is not
  stranded — the periodic `sweepSessionExpiries` re-arms an absent timer for a due record
  — but the DELAY is not bounded by one sweep interval either:
  `reconcileResidentRecordState` runs ahead of it on the same goroutine and can hold the
  pass up (the unbounded-walk residual above).
- **A refused CONNECT's fresh read can delay a deadline it replaced.** The read a
  CONNECT's release installs replaces whatever entry is installed, under a fresh token
  ([issue #234](https://github.com/nberlee/mqtt-nats-broker/issues/234)). If it replaced a
  correct timer just before that timer's deadline and its record read fails with an error,
  it backs off (with the replaced entry's backoff) and can fire after the deadline the
  original timer would have met; the token keeps the obligation. A failed read that the
  store reports as no record ([issue
  #111](https://github.com/nberlee/mqtt-nats-broker/issues/111)) settles the token
  instead, and the deadline then waits for a later observation or sweep. A client whose
  CONNECTs keep refusing, each holding a session, replaces each read before it settles or
  meets a due read while holding the gate, so it can postpone its own session's expiry for
  as long as it keeps doing so; every such attempt is refused, so it gains nothing by it.

### Inbound QoS 2 PUBREL is at-least-once across the unresolved move interval

The QoS 2 hold record on `$MQTT_qos2in` is a two-state machine
(`internal/mqtt/qos2_move.go`): a create-only CAS writes `held`, PUBREL delivers the
message onward **first**, and only then does a CAS at the held record's exact sequence
replace it with a terminal `delivered` tombstone. A later PUBREL that finds the tombstone
answers `0x00` without re-delivering.

The guarantee, stated exactly:

> No silent loss on any PUBREL path **of a session whose ownership does not move under
> it**. Once the terminal state commits, suppression
> of re-delivery is indefinite and independent of the deduplication window, the
> broker's lifetime, and the nats-server's. Across the *unresolved* interval
> between the onward store and that commit, the durable (QoS 1/2 subscriber) path
> is exactly-once only while deduplication survives; otherwise it is
> at-least-once. The live core-NATS fan-out is at-least-once in that same interval
> and cannot be made otherwise.

**What a teardown of an incarnation a peer is still serving can and cannot do.**
*Derived from
[issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66) (recorded in the
[issue #131](https://github.com/nberlee/mqtt-nats-broker/issues/131) dossier), which is
authoritative for the
mechanisms and their arms; what follows states only what a reader of the guarantee needs.*
It can no longer destroy an acknowledged PUBLISH that no removal was entitled to reach. Every
hold removal carries the highest sequence its remover could prove it was entitled to destroy,
and the `discarded` marker records as its fence the cutoff its writer was entitled to purge
through — an entitlement, not evidence the hold is gone, since the marker is written before
the purge — so a LATER exchange
on the same packet identifier proves the marker is not about it, reaps it and proceeds instead
of being answered `0x92` with its hold released.

**Which cutoff each PURGING arm uses is NOT uniform, and neither is what licenses a
destruction on each.** There are four arms in the analysis and three of them purge: the
arm that waits out a release destroys nothing at all, and re-competes instead. This
document states neither the mapping nor the criterion;
[issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66) carries the
authoritative mapping and the per-arm criterion; read it there. The one consequence a
reader of this guarantee needs, and the only one stated here: **"accepted after some
teardown enumerated" is not by itself a safety property.**

Neither remedy makes the claim exchange-exclusive; it is not, and must not be described that
way.

Four residuals follow from that, and they are three different kinds. **Two are ordinary
in-contract leaks** (the first and second below). **One is loss but requires record
corruption**, so it is outside this finding's condition. **One is not reachable in contract
at all** and is a fail-closed disposition rather than a hazard. None is conditioned on a
rollout:

- **A spared hold above the cutoff.** `STREAM.INFO`'s `State` and `State.Subjects` are two
  separate store reads, so a hold can appear in the enumerated map while its record sits
  above the returned last sequence. It survives the teardown and is left to the orphan
  sweep. Leak, not loss. Note what the pair does not license: the subject map carries
  per-subject counts, not sequences, and is sampled after `State`, so it is not evidence that
  the subjects returned sit below the watermark. The watermark's only use is to bound a
  destructive purge.
- **A stranded post-enumeration tombstone.** An exchange completing between the
  enumeration and the purge leaves its terminal tombstone above the cutoff, so the bounded
  purge spares it. Leak; the orphan sweep's unclaimed-hold arm reaps it, and a next PUBLISH
  on that identifier takes the existing reap-and-retry path.
- **A corrupt but readable fence** can over-purge up to its own value on the arm that
  adopts a pre-existing marker. This one *is* loss, and it requires record corruption,
  which is outside the condition above; nothing here bounds a corrupt readable fence. The
  `MaxUint64` refusal only stops it degenerating into an unbounded purge.
- **A refused watermark leaves a partially torn-down session.** If a walk cannot obtain a
  usable cutoff it fails the clear rather than reporting the session destroyed, which
  leaves the record marked and refuses that client ID's next CONNECT until an adoption
  succeeds. Fail-closed and self-healing, and **not reachable in contract** — the last
  sequence never rewinds under a delete, a replacement, a filtered purge, a compact at or
  below the tail, or expiry — so it is a disposition rather than an operational hazard.

Every sequence identity above, the fence included, is scoped to **one stream
incarnation**; recreating `$MQTT_qos2in` by itself is no longer a SUPPORTED operation —
the seven broker-owned streams are one recreation unit, and an account holding a proper
subset is REFUSED at the next manager initialization — so the supported operation is an
all-brokers-stopped reset of the whole bundle (`docs/ARCHITECTURE.md`, "The seven streams
are one recreation unit"). Refused is not prevented: nothing stops an administrative
deletion, a manual recreation, a partial restore, or a config mutation behind an already
initialized manager. The refusal is what a broker does when it next starts. Two
neighbouring consequences of the same condition (a delivery after discard, and the orphan
sweep condemning a live remote generation whose record is absent) are answered by
**[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)**: its release
classifier refuses the delivery for the first, and its retirement proof gate retains
rather than condemns for the second. A spared hold stays serviceable by that peer, which
is precisely the population the classifier answers.

This is **not** "exactly-once across a nats-server restart", and should not be
described that way.

The deviations that remain:

- **At-least-once live fan-out.** A failure between the core-NATS fan-out and the
  terminal commit re-runs the fan-out on the PUBREL retry, so QoS 0 MQTT
  subscribers, plain NATS subscribers and the retained store may see the message
  twice. "I fanned out" cannot be committed atomically with the fan-out; the
  window is one JetStream round trip wide and cannot be closed.
- **Best-effort suppression of the duplicate stored copy in that same window.**
  Each PUBREL attempt of one generation stores with the same `Nats-Msg-Id`
  (derived from the record's immutable `Nmqtt-Q2Gen`), so JetStream deduplicates
  the retry. That window is authoritative across a broker restart and a
  stream-leader failover, but not across a nats-server process restart in which
  the first copy had already been consumed and acked — `$MQTT_msgs` is
  interest-retention, so the deduplication rebuild cannot see it. QoS 1/2
  subscribers may then receive the message twice.
- **A delivered exchange whose tombstone was already reaped answers a later PUBREL
  `0x92`** rather than `0x00`. Absence is indistinguishable from never-existed,
  and Spec5 sanctions `0x92` during recovery.
- **A release that has already won its claim may still fan out after the discard
  completed.** A PUBREL takes a durable **release claim** before delivering anything
  (`internal/mqtt/qos2_release_claim.go`): a create-only CAS on a sibling of the hold
  subject, which a session discard competes for and which exactly one of them can win
  **while a record occupies that subject**. So a discard that observes no claim is not
  followed by a delivery **of the exchange it enumerated**, and the finalizer can no
  longer read a purge's absence as proof the exchange completed. Two limits on that
  sentence: the enumeration is a one-shot snapshot, so a hold on a subject it never saw is
  never competed for, and
  [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s retirement
  classifier refuses exactly that population (the teardown claim makes the generation
  noncurrent before any deletion, so it is observable there); and the claim subject is
  reused by
  successive exchanges, so exclusivity is per-occupancy rather than per identifier for all
  time. What makes that second limit harmless is not the claim but the fence a `discarded`
  marker records, which lets a later exchange prove the marker is not about it
  ([issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66)). What the claim
  does not order is the wire: a releaser that claimed before the discard observed the
  register is committed, and its live core-NATS fan-out may reach subscribers after the
  discard released the session record and its CONNACK reported Session Present false. The
  delivery *decision* is ordered against the discard; the delivery is not. A discard that
  observes a claim waits briefly for the exchange to terminate, and on the same broker an
  in-process fence closes the window outright — but a broker that dies mid-release cannot
  be waited out.
- **A discarded session leaves one small claim record per inbound QoS 2 exchange
  that was in flight.** The `discarded` marker is the only durable proof that a
  late releaser must lose, so nothing may reap it at teardown time — "no releaser
  is still in flight" is not provable. It is small (roughly 150 bytes, on a subject
  scoped to the retiring incarnation), and its reach is **not confined to the exchange it
  was written for**: a peer still serving that incarnation can accept a LATER exchange on
  the same packet identifier and read the same marker. What bounds that reach is the
  **fence** the marker carries — the highest sequence its writer was entitled to destroy —
  so an exchange whose hold sits above it reaps the marker at its exact sequence and
  proceeds, rather than being answered `0x92`
  ([issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66) mechanism
  2). It is retired by the
  periodic orphan sweep
  once it has been **continuously observed as an orphan**, unchanged, for a
  deliberately long grace (one hour, against five minutes for construction-window
  state) and only **after** the hold record it fences has been destroyed and
  confirmed gone. The grace is a stable-observation span on the sweeping broker's
  monotonic clock, not an age: no two JetStream timestamps are from one clock, so
  none is ever subtracted. This is explicit
  reconciliation, not stream expiry: `$MQTT_qos2in` continues to reject any
  `MaxAge > 0`, because age eviction cannot honour that ordering. A session with no
  exchanges in flight leaves nothing.
- **After an aged `discarded` marker is retired, a releaser that preloaded the hold
  answers `0x00` where it would previously have answered `0x92`.** With the marker
  intact such a releaser observes it and reports the identifier as gone; once the
  sweep has destroyed the hold and removed the marker, it wins a fresh claim,
  re-reads the hold as absent, and reports success. For the exchange the marker was
  written for, nothing is delivered and nothing is lost either way — only the reason
  code is more optimistic than the marker-backed one. A LATER exchange is not reachable
  this way: the sweep's purge is bounded to the exact record it observed and re-confirmed,
  so a hold accepted after that observation is spared rather than destroyed, and its own
  PUBREL reaps the marker because its hold sits above the fence. See [issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66).
- **A `releasing` claim whose broker died is retired the same way**, hold first.
  This does not prove a paused process can never resume; it preserves the ordering
  that already governs one. A releaser that has not passed its authoritative
  re-read delivers nothing, and one already beyond it is inside the post-claim
  delivery-ordering residual above. Age cleanup is not exactly-once coordination.
- **A superseded PUBREL is answered `0x92` after its message was in fact
  delivered.** When a later exchange has taken the same
  `(client, packet identifier)` subject — a client may reuse an identifier as soon as
  its exchange completes, and the subject is generation-scoped so this is never a
  different incarnation — the finalizer abandons without mutating
  anything and reports the identifier as gone. No loss, and the later
  exchange's payload is untouched.

What is handled rather than deviating: a hold lookup that fails for any reason
other than "not found", an unresolved release claim or an unresolved proof of the
hold record, a failed onward store, and an unconfirmed terminal commit all
suppress the PUBCOMP and close the connection instead of reporting a result, so
the client retries against intact session state. A record that cannot be
identified or cannot be parsed, one whose Message Expiry Interval elapsed while it
was held, and one whose release a discard won, are each **released with a
confirmed delete before** the client is answered — an unconfirmed cleanup
withholds the PUBCOMP, because a PUBCOMP frees the packet identifier and the
client's next PUBLISH on it would otherwise be matched against the surviving
record.

A releaser that stalls while a peer completes the same exchange delivers nothing:
after taking its claim it re-reads the hold record and requires both the sequence
and the generation it originally loaded, so an exchange already committed and
reaped is answered `0x00` from the peer's work rather than fanned out a second
time. That check is generation-qualified in every accepting case, including the
tombstone — a later exchange's tombstone on the same packet identifier is
**not** proof that this one completed.

Operational note: `$MQTT_qos2in` requires `DiscardOld` and `MaxMsgsPer: 1` (plus
the write, CAS, subject, acknowledgement, retention, deletion and purge semantics
the protocol depends on). A non-conforming stream fails broker startup with
recreate guidance rather than being mutated in place. Upgrading a pre-existing
development store therefore means stopping **all** brokers for the account and
resetting the whole seven-stream bundle — recreating this stream alone is REFUSED at
the next startup, since the broker-owned streams are one recreation unit; it is not a
rolling upgrade.

### A clustered broker can exit at startup on a just-created stream — UPSTREAM DEFECT

[issue #184](https://github.com/nberlee/mqtt-nats-broker/issues/184), tracked in
`docs/known-upstream-issues.md` (STREAMINFO-NOTFOUND-AFTER-CREATE). At startup the broker
re-reads every `$MQTT_*` stream it created or found created by a peer. On a JetStream
cluster, nats-server v2.15.4 can answer that read "stream not found" for a stream whose
creation it has just acknowledged, and the broker treats "not found" as a refusal: its
startup ends with `lookup stream "<name>" after create: stream not found (10059)` and the
process exits. A supervisor restart (a Kubernetes pod, a container restart policy) brings
it up once all seven streams exist: when another broker completes the bundle, or when the
exit came after the last create. If the exiting broker was the only one provisioning and
left one to six streams, every restart refuses the partial bundle and the documented
whole-bundle reset is required (see "A concurrent first start refuses only when a peer
outlasts the settle budget" under "Broker-owned stream prerequisites", below). Observed
once in CI, when three brokers created their streams at the same moment; not an alpha
blocker.

### Broker-owned stream prerequisites: startup refusal, a snapshot, and dropped fallbacks

Every broker-owned `$MQTT_*` stream is validated at account-manager initialization
against the list its own protocol derives (see "Stream prerequisites" in
`docs/ARCHITECTURE.md`). The startup-refusal surface covers **all seven** — the
provisioning table's closed set, which its own test asserts. Separately, and not as an
eighth member, the retired `$MQTT_origin` is refused by a **lookup-only** preflight run
before the provisioning loop, because a table entry with an always-failing validator would
provision the very stream it refuses; `$MQTT_inflight` and `$MQTT_shared`, whose subject
spaces moved onto `$MQTT_sess` on 2026-11-09, and `$MQTT_teardown`, whose per-client fence
the authority's lifecycle section replaced
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)), are refused by a
second one of the same kind, naming them. The consequences are the ones the `$MQTT_qos2in`
precedent established:

- **A nonconforming stream fails broker startup**, with an error naming the
  stream, the offending setting, and the recovery. Nothing is repaired or
  updated in place.
- **A stream mutated after initialization splits the account's brokers.**
  Nonconformance that is already present when a broker starts is refused by every
  initialization alike, so no broker serves the account. A config mutated *after* a
  manager initialized is the case that splits: that manager is returned to later
  connections on its original validation decision and keeps serving, while any
  initialization afterwards — another broker, or the same one restarted — refuses,
  surfacing as CONNECT failures on the refusing broker only. The recovery for both is
  **stop-all**: stop every broker for the account, delete **all seven** broker-owned
  streams, then restart, which provisions a fresh bundle. The errors offer no in-place
  fix and no partial procedure, because there is none: the seven are one recreation unit
  ([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)).

  **What the enforcement catches, and what it does not.** Two mechanisms, neither
  subsuming the other. A COUNT rule in a lookup-only preflight refuses an account holding
  one to six of the seven — a member ABSENT when a broker starts, which is what a
  deletion nobody replaced or an interrupted first start leaves — and its value is that
  the broker no longer silently recreates it. A per-stream EPOCH stamp, minted by
  `$MQTT_sess` and compared by every validator, refuses a complete bundle assembled from
  different incarnations — a partial restore, or a replacement created without the
  account's stamp. **Neither catches an operator who deletes a member, recreates it by
  hand and copies the surviving epoch onto the replacement**: the count sees seven and the
  epoch sees agreement. That is forgery, outside what this enforcement claims.

  Residuals of that enforcement, stated rather than implied:

  - **A reset discards every client's authority**, with its acceptance history and its
    Will anchors, since they live on `$MQTT_sess`. It does NOT make a pending delayed Will
    fire: the reset takes `$MQTT_willq` too, so the Wills those anchors would have
    suppressed are discarded along with the evidence. Losing `$MQTT_sess` while KEEPING
    `$MQTT_willq` (a partial operation the enforcement refuses, and which an administrative
    deletion or partial restore can still produce) does not make one fire either: with
    neither the authority nor the registry the anchor reads unreadable, and every claim
    pass defers a Will not yet decided (one whose publish decision was already persisted
    is published by its recovery).
  - **Restore skew within ONE incarnation is undetectable.** A common epoch proves the
    seven belong to the same bundle; it does not prove seven independently restored
    snapshots came from one coherent instant. Two backups taken minutes apart carry the
    same epoch and are admitted while being mutually inconsistent.
  - **The preflight is seven independent lookups, not an atomic snapshot.** Under
    create-only concurrency an admission cannot wrongfully succeed. **"Create-only
    concurrency" here means concurrent stream PROVISIONING with nothing deleting** —
    `mqttPreflightBrokerStreamBundle` reads `STREAM.INFO` and `ensureBrokerStream`
    create-or-loses on `STREAM.CREATE` — and it is NOT the per-subject message
    CAS. [issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112)
    faults the zero-expectation MESSAGE admission and does not reach either operation, so
    it leaves this claim standing. Concurrent DELETION
    can defeat it: an operator deleting streams behind the scan, leaving `$MQTT_sess`
    for last, can be observed as seven-present, after which the broker adopts the
    surviving epoch and recreates the other six EMPTY under it — a mixed old/new
    bundle, admitted. This requires violating the all-brokers-stopped precondition the
    procedure states, and it is why that precondition is load-bearing rather than
    advisory.
  - **A concurrent first start refuses only when a peer outlasts the settle budget.**
    A broker whose preflight overlaps a peer's provisioning observes a partial bundle and
    rescans, read-only, for up to 30 s; it admits on a later scan that by itself sees all
    seven. A peer slower than that budget still leaves it refusing, and `Server.Start`
    treats a failed initialization as fatal and offers no retry, so recovery is then a
    **restart** and depends on the supervisor. It applies after every whole-bundle reset,
    not only at first install. If the broker that admitted zero dies after creating one
    to six streams, every peer refuses after its budget and the documented reset is
    required. Concurrent DELETION during the rescans is observable over the whole budget
    instead of one scan; it still requires violating the all-brokers-stopped
    precondition.
  - **A concurrent first start against a replicated cluster can fail a stream lookup.**
    Observed once in four runs of three brokers starting together over TCP against a
    three-node R3 cluster: one broker failed startup with `lookup stream "$MQTT_sess":
    timeout after 5s`; five single-node runs were clean. Unresolved and pre-existing (it
    is not the partial-bundle refusal above and the rescans do not address it), recovery
    is a restart, and no upstream cause is established. The reproducer is a throwaway
    probe recorded with the embedded-NATS item's run record.
  - **The reset recreates streams with broker defaults.** A supported administrative
    variation such as a `Sources` topology on `$MQTT_rmsgs` is not reconstructed and is
    the operator's to reapply.

  `$MQTT_origin` is no longer defined by this broker: an account still holding it is
  REFUSED at startup with delete guidance rather than validated. This is not a rolling
  upgrade. A *conforming* deployment restarts exactly as before — default broker-created
  streams are conforming, and so are supported administrative variations such as a source
  on `$MQTT_rmsgs`.
- **Startup validation is a snapshot.** A stream config mutated *after* initialization is
  not re-checked until the next process start or manager recreation. Runtime guards exist
  exactly where the code already has them: the drain refusal (both entry points) and the
  shared-subscription guard for a stream-forced `ConsumerLimits.InactiveThreshold` on
  `$MQTT_msgs`, and JetStream's own consumer-create rejection for a `MaxAckPending` limit
  below the broker's cap. That list is where the guards are, not where they would all be
  needed: the affine owner's normal create on `$MQTT_out` has none, so a
  post-initialization stream limit is substituted into a durable that requested zero and
  the owner never reads it back. The equivalent refusal exists only in
  `recoverQ2AffineStorageConflict`, which is entered after a create has already failed.
  That is [issue #98](https://github.com/nberlee/mqtt-nats-broker/issues/98), and it is
  affine-only.
  The persisted-format stamp is judged the same way: a stamp edited after a manager
  initialized is seen at the next initialization, and only there (see "The persisted
  format" in `docs/ARCHITECTURE.md`).

- **A server-side consumer cap is invisible to this validation.** Four of the
  validators require their stream to leave `MaxConsumers` unlimited, because each of
  those streams accumulates consumers the broker cannot bound;
  [issue #97](https://github.com/nberlee/mqtt-nats-broker/issues/97)'s dossier holds
  the canonical stream-by-stream inventory. From the nats-server v2.15.0 line that is
  exactly the shape that arms a server-wide `default_max_consumers`, whose own default is
  **1000 per stream**: both create paths apply it whenever the stream's and the account
  tier's `MaxConsumers` are both `<= 0`, and upstream treats `-1` as "not set" so neither
  can opt out of it. The option is carried on neither `STREAM.INFO` nor `$JS.API.INFO`, so
  startup validation cannot see it and does not claim to. The cap is charged on **new
  consumer admission only** — an adopt of an existing name is exempt — so steady state and
  a resume whose durables are all intact are unaffected. What fails is a create of a
  consumer that is not there yet on a stream already at 1000: a SUBSCRIBE refused with
  `JSMaximumConsumersLimitErr` (10026) on `$MQTT_msgs`, and on `$MQTT_out` a new QoS 2
  SUBSCRIBE, a restoration that must create a missing durable for a saved filter, or an
  accepted-but-stalled recovery after CONNACK.
  [issue #97](https://github.com/nberlee/mqtt-nats-broker/issues/97)'s dossier
  holds the full symptom
  list; every case has every stream setting conforming and nothing in the stream shape to
  explain it. Every JetStream peer must be configured
  `jetstream { limits { default_max_consumers: -1 } }`, or the account tier must carry an
  explicit positive `max_consumers` above the deployment's working set — a deployment
  prerequisite beside the cluster-wide version floor, and unenforced. It is stated
  unconditionally because the floor (2.15.4) is above 2.15.0: every supported peer has the
  option.
  Tracked as [issue #97](https://github.com/nberlee/mqtt-nats-broker/issues/97),
  whose decision (2026-10-12) is to keep this a deployment
  prerequisite: the policy choice is closed, the limitation is not, and the broker still
  cannot validate the server setting through its own API access.

- **The NATS dependency floor is checked on two servers, once.** At startup the broker
  refuses a dialed server below the floor or with header support disabled, and a
  JetStream API level below the floor on the server that answers its `$JS.API.INFO`
  probe, which in a cluster is the meta leader (see "Compatibility boundary" in
  `docs/ARCHITECTURE.md`). Any other peer below the floor is not detected: the broker
  cannot enumerate peers without the system account. Neither is a later reconnect of the
  service connection to another server, a meta-leader change, or a peer downgraded while
  the broker runs; nor the server a client's auth-passthrough connection lands on. A
  meta leader from 2.15.0 through 2.15.3 passes, because it reports the same API level as
  2.15.4; a 2.15.3 peer elsewhere in the cluster can then report a committed consumer not
  found while it recovers it (CONSUMERINFO-NONODE-NOTFOUND,
  `docs/known-upstream-issues.md`), which the broker takes as absence and replaces that
  client's durable.
  What such a peer does to the broker is whatever it lacks, surfacing as the request
  that needed it failing. The version on every peer stays a deployment prerequisite.

- **This project's own external conformance environments meet both prerequisites,
  and assert them.** All three launches — the two CI conformance jobs
  (`.github/workflows/ci.yml`) and `test/conformance/docker-compose.yml` — run
  `synadia/nats-server:2.15.4-scratch` *by digest*, at the floor, with
  `default_max_consumers: -1`. The digest rather than a tag is deliberate and stays: a
  floating tag moves the backing server with no repository change and no paired
  configuration edit, which is how two environments come to disagree about the server they
  ran.

  **The image is the upstream publisher's, not the Docker Official Image.**
  `synadia/nats-server` on Docker Hub is where nats-io/nats-docker publishes each release;
  its image configuration (entrypoint `/nats-server`, ports 4222/6222/8222) matches the
  official image's, and `run.sh` reads the version from `/varz`, never from the image tag.

  **The three do not share one configuration file.** The Paho job and the Compose
  environment mount `test/conformance/nats.conf` and read the limit from it. The Rust
  conformance job runs with its own `test/conformance/nats-plain.conf` — unauthenticated,
  because that job's broker runs without auth passthrough and the Paho environment's ACLs
  would break it.

  **An absent limit is indistinguishable from an armed cap, so the check is on the
  effective value, not on the version.** `test/conformance/run.sh` reads `/varz` before
  any suite runs and fails unless the server is at or above the floor **and** reports
  `default_max_consumers: -1`; an unreachable or unresponsive monitoring endpoint is also
  a failure, within a bounded window, because a skipped check reports green from a capped
  server and a hanging one never reports at all. Measured against the 2.15.0 GA binary
  and again against the 2.15.1 image: `-js` with no config file reports `1000`, a config
  with no `limits` block reports `1000`, and only the explicit `-1` reports `-1`. There is
  no opt-out.

  The check **decodes** `/varz` rather than pattern-matching it, and that is a correctness
  requirement rather than a style choice: a text match can accept `-1.5` as `-1`, a
  duplicate key whose second value is malformed, or a duplicate key written with a `\u`
  escape that does not match the literal text but decodes to the same name. Decoding
  rejects a truncated or ambiguous document outright and reads both fields at their exact
  paths. It costs a `python3` dependency, which is why the Rust conformance job sets
  Python up even though it runs no Python suite. The floor also requires a bare `X.Y.Z`:
  prereleases are refused, because `sort -V` orders `2.15.0-RC.1` *above* `2.15.0` and a
  range test alone would admit precisely the population a GA floor excludes.

Two pre-release fallbacks were **removed** rather than validated around, under
the compatibility boundary (no released contract exists for either):

- **The `AllowMsgTTL` degraded mode is gone.** Per-message TTL support on
  `$MQTT_msgs` and `$MQTT_rmsgs` is a startup prerequisite on every broker
  (MQTT 5.0 Message Expiry of stored and retained messages; every broker
  accepts MQTT 5.0); a stream that refuses it fails initialization instead of
  silently not reaping expired messages. Within this build no sequence of
  normal operation can pair a TTL-less stream with persisted expiring MQTT 5
  state (the broker creates its streams TTL-enabled and fails closed on a
  TTL-less one before it can accept a single CONNECT), but administrative
  stream recreation under live state or a post-start config/stream mutation
  can — a persisted expiring v5 Will then
  stalls with logged store rejections and lease retries (never silently lost)
  until the stream is fixed. Fixing it means the whole-bundle reset per the
  compatibility boundary — all seven broker-owned streams are one recreation unit, so
  recreating the offending stream alone is refused. The support floor is nats-server
  2.15.4, which always understands `AllowMsgTTL`, as did every release back to 2.14.5.
- **The two inherited upstream migrations are gone.** Pre-2.10 nats-server
  per-client `$MQTT_sess_<hash>` session streams and pre-2.10.10 single-subject
  retained messages are no longer transferred at startup — and they are no
  longer *detected* either: this broker never wrote those formats (only
  nats-server 2.9-era upstream MQTT did), so a store containing them starts
  with a fresh, empty `$MQTT_sess` as the authority, the legacy streams are
  ignored where they stand, and the orphan reconciliation sweeps — which
  reconcile against that authority — may remove consumers that referenced the
  ignored state. Pointing this build at such a store without recreating it
  first is unsupported; recreate the development store per the compatibility
  boundary. The retained-messages setup no longer rewrites `Subjects` or
  `MaxMsgsPer` in place either — `$MQTT_rmsgs` is create-then-validate like
  every other broker-owned stream.

### Backup and restore: what the procedures leave

The supported procedures (`docs/OPERATIONS.md`, "Backup and restore" and "Upgrades and
rollbacks"; the mechanism in `docs/ARCHITECTURE.md`, "Backing up and restoring the
bundle") restore every state they capture, witnessed in
`bundle_backup_restore_fulltests_test.go`, `bundle_cold_copy_cluster_test.go` and
`bundle_backup_natscli_fulltests_test.go`. What they leave, stated as behavior:

- **A backup needs every broker for the account stopped**, and a cold copy every NATS
  server as well: MQTT service is down for its duration. A broker running during a
  capture is not detected afterwards.
- **A failed restore can be admitted.** A member whose restore failed part-way can stand
  configured and stamped with records missing; the start-time checks pass it
  (`TestFailedRestoreCanBeAdmitted`). The procedure restarts the whole restore on any
  failure.
- **After a network restore from a clustered JetStream, a QoS 1 message a client
  acknowledged above its consumer's acknowledgement floor is delivered to it again**,
  once, as a new delivery: DUP 0, under an identifier allocated afresh, which need not
  be the one it had
  (`TestNetworkRestoreOfAReplicatedBundleReoffersAboveTheAckFloor`). nats-server 2.15.4
  writes a clustered consumer with acknowledgements pending at its floor. Completed QoS 2
  messages are not delivered again; a cold copy delivers neither again.
- **A network backup of a `$MQTT_rmsgs` with `Sources` is not a coherent capture of the
  retained messages**: a sourced replacement arriving during the backup can leave a topic
  with neither message, and after the restore the sourcing resumes from the restored
  messages, so upstream messages may arrive again or be skipped.
- **Across a format change the MQTT state does not carry over**: no release converts
  formats, and the way back is a backup taken before the upgrade, losing everything
  since. An embedded configuration whose NATS servers store anything besides the seven
  streams has no supported reset across a format change: deleting the seven needs the
  server running, and in that topology it runs only inside a broker that refuses them.
- **Two releases of one format serving together is untested** until a second release
  exists; `TestRollingRestartWithinOneBuildKeepsSessions` witnesses a rolling replacement
  within one build only.

### The configuration surface: what startup does not refuse

The settings are read strictly and the chart's values are checked against their schema
(`docs/ARCHITECTURE.md`, "The configuration surface"). What is not checked:

- **An `MQTTNB_` variable the broker does not define** (a misspelled name, a removed
  setting) is not read and draws no message. The prefix is shared: the embedded
  configurations' variables are read by nats-server, an operator's own mounted
  configuration may reference any name, and the repository's test harness uses it.
- **The chart's free-form values** (`broker.env`, every `merge` and `patch`, the maps keyed
  by Kubernetes names, `extraResources`, the `nats` subtree) are passed through unchecked
  by the schema; a misspelled key there is rendered as written.

### The permission contract is witnessed, not enforced

The broker checks no deployment's grants (`docs/ARCHITECTURE.md`, "The permission
contract"); what keeps the contract true is a set of tests, and they reach this far:

- **The runtime witness shows the asserted outcomes, not every write.** It demonstrates
  the asserted scenario outcomes under the specified grants and observes an attributed
  denial when each exercised grant entry is removed. It does not prove that every attempted
  broker operation stays within those grants. The census detects unclassified `$`-prefixed
  literal roots; the trailing violation check detects additional violations on a
  best-effort basis. Unobserved asynchronous operations can escape both, including
  operations outside the grant under an already-classified root, so a change can come to
  need a permission the contract does not name without a test failing.
- **The domain-qualified API grant is not exercised.** The witness's server runs the
  JetStream domain itself and judges the request after mapping it onto `$JS.API.`, so the
  `$JS.<domain>.API.>` entry, needed where the domain is reached over a leaf node, is
  stated from the server's behavior rather than witnessed.
- **A shortfall in a deployment's grants is not reported by the broker.** It shows up as
  the denied operation failing (a startup that does not finish, a delivery that never
  arrives, an acknowledgement that never lands), with the denial in nats-server's log.

### Only the named records are an operational interface

The probes, the exit status and the frozen records are one definition
(`docs/ARCHITECTURE.md`, "The operational interface"). What it does not cover:

- **Every other record's text can change in any release**, the MQTT core's per-connection
  records included: they are printf text with the client label (`cid:N`) inside `msg`,
  and a `text` field's wording (an error, a reason) is not frozen either.
- **`/readyz` reports connectivity and a JetStream observation, not identity.** A service
  connection that reconnected and could not be identified answers `200 ready` again once
  a JetStream observation begun after the reconnect succeeds, while every auth-passthrough
  CONNECT is refused; only the `could not be identified` and `refusing CONNECT: the service
  connection's account is not currently established` records show it.
- **No record reports the service connection's disconnect or reconnect** as such; `/readyz`
  answers `503 nats disconnected` while it is down. The two readiness-probe records report
  the probe's outcomes, not the connection.
- **A blocked stdout write can stall graceful shutdown.** The JSON handler serializes
  writes, so while one record is blocked, later records wait even if they would fit in the
  pipe. The broker logs the receipt of SIGTERM before it begins the MQTT shutdown, and any
  writer can hold the handler at that moment: the NATS error and reconnect callbacks, the
  MQTT connections' records, and the readiness observer's, which can be the one on an
  otherwise idle broker. If the write stays blocked, the orchestrator's SIGKILL at the
  grace deadline ends the process.
- **The JetStream observation behind `/readyz` proves less than "JetStream can serve the
  broker"** ([issue #188](https://github.com/nberlee/mqtt-nats-broker/issues/188)). Account
  info and the session stream's info being answered say nothing about write latency, about
  a consumer create being applied and placed, or about the other streams' leaders. The
  embedded meta check passes a meta replica that is catching up, and the external topology
  has no local meta check at all, since the broker does not own the server. nats-server
  2.15.4 serves info requests behind other API requests, so under heavy API load a probe
  can time out and withdraw a pod whose own requests are being served. The handler's answer
  can wait on nats.go's connection mutex during a reconnect, as the connection check
  already did. Readiness only steers the Service: a client that reaches a withdrawn broker
  directly meets the same timeouts as before.
- **A stop during startup is exit 0 only once a step observes it.** The NATS dial and the
  first service-identity request are bounded but do not observe the signal; a failure of
  their own while it is pending is reported as exit 1.
- **Emission is witnessed for the records the tests drive**, not for every path that
  reaches a producer; the census pins producers by function, not by branch.

### Cross-version coexistence is excluded by procedure, not detected

The broker-to-broker protocol is versioned by the persisted format's key (see "The
broker-to-broker protocol" in `docs/ARCHITECTURE.md`), and the version lives on the store,
not on the brokers. What follows from that, stated rather than implied:

- **A running broker never re-reads the stamp.** The format is checked at account-manager
  initialization, like every stream prerequisite above, so a bundle converted or reset
  beneath a running broker is not detected by that broker. Stopping every broker on the
  account before a conversion or reset is the prerequisite, as it is for any
  post-initialization mutation.
- **No broker is told a peer's version.** Two releases that carry the same version while
  their decision rules or live envelope have diverged are not detected at all: the rule
  that such a change bumps the version is a release discipline. The channel census
  (`broker_protocol_channels_test.go`) proves only that every direct use of a nats.go
  function or method in the default production build is classified and that the header
  and naming vocabulary is the documented one.
- **A live publication carries no version.** A broker refused at initialization serves no
  connection and so publishes nothing, but nothing on the wire says which version wrote a
  live `Nmqtt-*` envelope.

### A resumed shared subscription proves its group durable, repairs it, and arbitrates

A resume verifies the JetStream group durable behind every shared subscription whose
consumer configuration is still resident on this broker, and refuses the CONNECT before
the CONNACK when it cannot prove the durable exists and is usable
([issue #78](https://github.com/nberlee/mqtt-nats-broker/issues/78)). It then proves that
this broker still **owns** the membership it is restoring, through a classified record
write under the accept transaction's CAS
([issue #79](https://github.com/nberlee/mqtt-nats-broker/issues/79)).

**The self-repair residual is closed for one verdict and retained for the others.** An
**authoritatively absent** durable is recreated rather than refused, so a session whose
group consumer was deleted out of band recovers on its next reconnect instead of refusing
forever. The other two verdicts keep their refusals, and the reasons are the ones that made
them distinct in the first place: a **present but non-canonical** durable may be serving
other members, and a configuration this broker would not have built is not one it may
normalize on their behalf; an **indeterminate** reading established nothing at all, and
recreating on it would turn one broker's transient error into a group-wide change. Both
still recover as soon as the condition clears by any means, and a clean start always
recovers at the cost of the session.

**The messages published while the durable was absent are gone, and the repair does not
recover them.** The messages stream is interest-retained: with no consumer there was no
interest, so nothing was kept. What the repair restores is future delivery, not the backlog.

**Ownership is proven at the write's linearization point, not continuously.** A takeover
that lands after a landed ownership write leaves this broker serving a membership it no
longer holds until it learns otherwise, which is the session-record watch's and its
committed-read backstop's convergence window rather than an admission check.

**The proof does not extend to the consumer.** `CONSUMER.CREATE` and `CONSUMER.DELETE` carry
no precondition field, so nothing binds the durable's existence to the record's ownership.
A durable deleted — or altered into a shape this broker would not provision — at any point
after the last verification or write receives no further check on that operation — the
interval between the ownership write and the CONNACK on a resume, and between the ownership
write and the SUBACK on a live SUBSCRIBE. What detects it later is an operation reaching
the create-and-verify arm: a resume, whose pre-pass classifies every resident shared sid,
or a SUBSCRIBE for a filter this session holds no resident entry for, which creates the
durable and thereby proves it. A **re**-SUBSCRIBE on a filter the session already holds
takes the refresh arm and verifies nothing.

**A durable this broker created and then lost the arbitration for is left in place** — on
**either** path. The live SUBSCRIBE's `!exists` create produces the same state as a
resume's repair. Every available deletion is refuted: the acquisition the create
materialized is the RECORD's, and after a takeover the new owner's record names it, so
releasing it here would retire an incarnation the new owner holds. Leaving it is the least
unsafe option and it is not inert — it holds stream interest and it can accumulate pending
messages until the new owner's connection consumes them or the group's last acquisition is
released, at which point the group record retires the incarnation and the orphan sweep or
the leaver deletes it; a later joiner mounts a FRESH incarnation and never attaches to it.

**A refused resume is answered, but never with a DISCONNECT.** The displacement
DISCONNECT is gated on the CONNACK having been written, which is false for every
refusal inside the CONNECT, so no `0x8E` or `0x89` DISCONNECT is ever sent for one.

What the client gets instead is a v5 **failure CONNACK** carrying a legal reason code
and a Reason String — **within the post-accept-save, pre-success-CONNACK window**,
which is the scope of this claim and no more. In that window the sites are the
register recovery, the restore path, the shared-membership ownership write, the plain
QoS 1/2 reconciliation verdicts and the lifetime grant, and the only one still silent
is the **failed success-CONNACK write**, whose channel is the thing that failed.

**Exits EARLIER in the CONNECT stay silent, and that is a stated residual rather than an
oversight.** A CONNECT refused before the accept save — an unresolved record state, or a
post-clear failure that disposes the old client — returns without a CONNACK. One earlier
exit is answered: a CONNECT whose client-ID gate stays held past its ownership deadline
gets v5 CONNACK 0x89
([issue #155](https://github.com/nberlee/mqtt-nats-broker/issues/155)). Those exits
precede the point at which this connection is bound and its session accepted, which is
the boundary the signal is scoped to
([issue #54](https://github.com/nberlee/mqtt-nats-broker/issues/54)).

A **3.1.1** client still gets a bare close wherever it is refused: its CONNACK has no
reason code above 5.

Three residuals attach to that signal.

- **It deliberately UNDER-claims.** A disposing refusal says "session ownership could not
  be confirmed" even where a child-shaped body was observed. Only a body claiming our
  parent gets the more specific "ownership could not be established; try again". **The
  DISCONNECT and log paths do not over-claim in the other direction**: no route that
  cannot hold the successor asserts a takeover
  ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)).
- **The Reason String can be dropped for a client with a tight Maximum Packet Size.**
  `mqttMakeConnAckV5Frame` drops it **wholesale** rather than truncating when the frame would
  exceed the client's limit, and suppresses the frame entirely if it still does not fit. Such
  a client learns the reason code and nothing more, or nothing at all; the refusal proceeds
  either way.
- **The failure CONNACK's write does not defer this frame indefinitely, but the frame is
  not bounded.** `writeActionlessFrameBy` reaches `writeSocket`, which installs
  `mqttWriteDeadline`
  ([issue #39](https://github.com/nberlee/mqtt-nats-broker/issues/39)), so a non-reading
  client cannot stall that write for the life of the connection. The signal precedes the
  disposal by design, so such a client still delays this frame while it holds the session
  gate, the open record transaction and, for the reconciliation and lifetime sites, the
  session's residency and its binding — and a local same-client-ID CONNECT waits behind
  it. **No figure is claimed for that delay.** The deadline starts only once `wmu` has
  been acquired, so it bounds neither the preceding mutex waits nor anything else in the
  frame, and nothing bounds how many bounded writes one critical section may contain. A
  non-reading socket is not an unbounded source of the delay; that is the whole of the
  bound. Remote durable ownership is unaffected either way: it is arbitrated by the record
  CAS, not by the gate.

**A delivery admitted before the operation gate was armed can still escape it.** A live
SUBSCRIBE arms its gate before it installs anything, but a delivery callback that has
already completed its final gate check and is then descheduled before its irreversible
send cannot observe a gate armed in between — there is no further wake, and shared QoS 0
does not wait at all. Worked: a QoS 1/2 callback reads both gates open and is descheduled;
the readLoop begins a shared SUBSCRIBE and arms generation N; the callback resumes and
transmits. **The direction is what bounds it**: because arming precedes every install,
that callback was admitted by interest which *predates* the packet — authorised by
whatever operation installed it, the CONNECT that
[issue #79](https://github.com/nberlee/mqtt-nats-broker/issues/79) arbitrates or an
earlier SUBSCRIBE that this one does — and never by the un-arbitrated interest the packet
is about to install. It therefore belongs to the point-in-time-ownership convergence
window above, not to [issue #80](https://github.com/nberlee/mqtt-nats-broker/issues/80)'s
new-interest guarantee. Closing it entirely needs a real callback-admission boundary.

**The operation gate's collateral cost.** While a shared SUBSCRIBE is unresolved, the
connection's *other* QoS 1/2, PUBREL and affine deliveries wait too, and its shared QoS 0
deliveries are dropped rather than waited on — the gate is packet-scoped, not
subscription-scoped, because a shared QoS 2 SUBSCRIBE installs delivery interest before any
subscription exists to hang a flag on. Plain QoS 0 is ungated throughout. A mixed packet
therefore gates plain QoS 1/2 traffic on a shared filter's arbitration.

**A foreign verdict leaves a brief window before the session is detached.** Between the
verdict and `sess.c` being cleared, the session's other shared subscriptions are still live.

**A quiet packet opens its gate even when it left an ancillary record write ambiguous.** A
live shared SUBSCRIBE whose filters all fail may leave such a write behind without installing
or reviving any shared membership — a shared QoS 2 filter provisions the session-affine
delivery path before the group consumer is created, so a provisioning save whose outcome is
never learnt fails the *filter* and continues. Its operation gate opens, because the packet
created no shared interest for the arbitration to be about. The read loop attempts uncertainty
resolution synchronously before enqueueing the failure SUBACK, but **that attempt can itself
return unresolved**, in which case the session stays uncertain and existing delivery interest
may go on serving until ordinary settlement or an ownership observation converges. That
interest predates the packet and belongs to the point-in-time-ownership convergence window
above; [issue #80](https://github.com/nberlee/mqtt-nats-broker/issues/80) makes
no stronger guarantee for it, and withholding it here would give one packet
type a guarantee this broker provides for no other ambiguous record write — while converting
an ambiguous affine provisioning failure into a connection-level refusal, which is a contract
the affine items own.

**What the verification establishes, and what it does not.** It is evidence about the
durable's *configuration*. Ownership is the ownership write's to establish.

**An unsupported record shape is refused rather than repaired.** A session record whose
`Cons` maps a subscription to `null`, or carries a shared group consumer configuration, is
a format this broker never writes (shared membership is held in `SharedSubs` alone), and
it does not decode at all
([issue #235](https://github.com/nberlee/mqtt-nats-broker/issues/235)). So no reader takes
a teardown target, deletion verdict, release verdict or repair grant from it: the CONNECT
is refused, both expiry paths, the QoS 2 orphan sweep's rereads and the verdict executors
leave it untouched, and the record stays until the streams are recreated. A record whose
`shared_subs` values are the pre-transfer numeric QoS rather than a membership carrying
acquisition references does not decode either. Because the refusal comes first, a shaped
record naming another client ID is refused rather than answered as an identifier
collision. The record watch still counts the write by its stream sequence, so a newer
write can evict a resident session and discharge its Will as any observed remote write
can. No such record authorizes a deletion by absence: the orphan-consumer sweep stops its
plain-consumer deletion, and the QoS 2 orphan sweep stops its reclamation after its
teardown-adoption pass, though shared-consumer cleanup the orphan-consumer pass authorizes
independently, from the group record, may already have run earlier in the same pass. The
recovery is the compatibility boundary's: stop the account's brokers and reset the
broker-owned `$MQTT_*` streams, all seven, which are one recreation unit. This is not a
rolling upgrade.

### The retained index is ordered by stream sequence, and a lost application is repaired

Retained state is durably arbitrated by `$MQTT_rmsgs` (one record per topic, `MaxMsgsPer:
1`, an empty body is the deletion). What every broker SERVES from is a volatile index —
`as.retmsgs` plus the `rmsCache` copy — fed by the retained observer (a per-broker ephemeral
`AckNone` consumer), the publishing broker's local seed and SUBSCRIBE-time authoritative
loads. [issue #63](https://github.com/nberlee/mqtt-nats-broker/issues/63) orders
all of them by stream sequence
and repairs a lost observer application by resuming the observer from the last sequence it
committed; see "The retained index is ordered by stream sequence" in `docs/ARCHITECTURE.md`
for the mechanism. What that does and does not guarantee:

- **An absent entry is repaired, within a bound.** A subject missing from the index because
  an observer delivery was LOST (a slow-subscription drop in nats.go, a reconnect, a
  consumer reaped by `InactiveThreshold` or deleted out of band) is redelivered once the
  loss is detected: at the next delivery for a mid-stream loss, at the next idle heartbeat
  (5 s) for a lost last delivery, after three missed heartbeats plus one reset attempt when
  the consumer is gone, and on the next eligible heartbeat tick after a reset attempt that
  could not complete (an ambiguous delete or a failed create). Until then that broker does
  not replay the subject to a wildcard filter; a literal filter's authoritative load indexes
  it at once. A broker whose JetStream stays unreachable does not converge until it is
  reachable again.
- **Reordering no longer restores, removes or evicts.** A delayed older seed, observer
  application, load result or undecodable record is refused against what the index holds
  and against the observer's watermark; a deletion seen ahead of the observer leaves a
  placeholder that refuses older values until the observer passes it.
- **A superseded value can still be served from the cache, bounded by the cache TTL
  (`mqttRetainedCacheTTL`, 2 minutes), in three interleavings:**
  1. *Between a loss and its detection.* A lost replacement's predecessor stays cached and
     served until the bound above, after which the reset flushes the cache.
  2. *A load in flight across a reset.* A load that read a record before the reset can
     hydrate the cache with it after the flush. It was current when read; it is superseded
     only if a replacement landed, was lost and expired inside that read's round trip.
  3. *A load stalled across an expiry.* A load reads record r for a subject indexed at c,
     with r past c and W below c; a later replacement lands, is lost and TTL-expires; a
     subscription's no-message answer turns the entry at c into a placeholder; the stalled
     load then applies and caches r. No reset is involved.
  Each ends when the cache entry ages out and the next matching SUBSCRIBE reads the stream.
  Closing them would need a fence on cache writes for windows inside one read's round trip
  in already-rare cases, so they are accepted.
- **Index memory for an expired record is reclaimed lazily**, as before: the entry stays
  until a matching SUBSCRIBE's load finds no message, and serving refuses it past its
  expiry meanwhile. JetStream subject delete markers would reclaim it earlier and are
  declined (they require `AllowRollup`; see the architecture section). A placeholder is
  volatile memory bounded by deletions seen ahead of the observer, and is pruned once the
  observer passes it.
- **During a reset** the index keeps serving what it holds; nothing is cleared except the
  cache.
- **A sourced `$MQTT_rmsgs` topology is untested (accepted coverage gap, 2026-10-12).**
  `docs/ARCHITECTURE.md` supports a cross-account sourced retained stream, but no
  executing native test stands one up: the only test of it is in the unbuilt
  `mqtt_cluster_reference` reference file. A record arriving through a source with a
  subject transform, its TTL expiry, and delete-marker propagation through the source are
  therefore not exercised. Arbitration and resume use destination sequences and apply
  unchanged there, but neither can recover an update lost before ingestion into the
  destination and expired upstream. No convergence defect has been reproduced there; this
  states the gap.

Records the broker cannot decode fail closed everywhere — warned with the subject and the
error, and evicted rather than silently ignored; a record carrying a valid `Nmqtt-RFlags`
header from a sourced foreign account is still accepted, and malformed *optional* headers
(properties, expiry) are still ignored rather than rejected. Legacy development records (a
JSON body, or a `-1` marker tombstone) and mixed old/new development fleets deliberately
change behavior per the compatibility boundary and are not supported topologies.

### A retained update the store did not confirm closes the publisher's connection

[issue #64](https://github.com/nberlee/mqtt-nats-broker/issues/64). A
publication whose retained update the store does not confirm is never
given final success: QoS 0 closes the connection, QoS 1 withholds PUBACK and
closes, QoS 2 withholds PUBCOMP and closes, and a delayed Will is left to be
re-fired (`docs/ARCHITECTURE.md`, "A retained update the store did not confirm").
What that contract does not deliver:

- **Recovery needs a surviving session and a client that re-sends.** Closing
  enables a re-send; it does not cause one. A 3.1.1 CleanSession=1 or v5 Session
  Expiry 0 publisher, or one that gives up, leaves the previous retained state in
  place: an old value still served, or a deletion that did not happen.
- **The publisher learns little.** The DISCONNECT (0x80, v5 only) is best effort,
  and a QoS 0 failure carries no packet identifier, so the publisher cannot tell
  which publication failed. PUBREL has no DUP flag.
- **Every re-attempt repeats the live fan-out.** The core-NATS fan-out precedes the
  retained store and cannot be retracted, so QoS 0 and plain NATS subscribers see a
  re-sent publication again. For QoS 1 the stream-backed copy can be delivered twice
  as well; for QoS 2 it is deduplicated only within the Nats-Msg-Id window (see
  "Inbound QoS 2 PUBREL is at-least-once across the unresolved move interval").
- **An ambiguous store is re-stored, and can overwrite a newer value.** A write that
  landed with its reply lost is unconfirmed to the broker, so the publisher is not
  acknowledged and re-sends it at a newer sequence. If another publisher stored a
  value in between, the re-send replaces it. The same holds for a concurrent peer
  QoS 2 releaser that resumes after another broker completed the exchange (the
  release claim is discard-exclusive, not releaser-exclusive), and for a stale
  delayed-Will worker that resumes after its lease was reclaimed. Stream-sequence
  order ([issue #63](https://github.com/nberlee/mqtt-nats-broker/issues/63))
  orders applications; it does not preserve the newer publisher's
  value. Pre-existing for the last two.
- **A delayed retained Will re-fires every lease period** while its retained store
  keeps failing, each time with a duplicate live fan-out, and a persistent QoS 1/2
  publisher whose retained store is permanently refused reconnects and re-sends
  indefinitely. A permanently failing `$MQTT_msgs` store already behaves the same
  way.
- **An immediate Will's retained failure is logged and lost**, as any immediate-Will
  failure after its fan-out already is.

### The inbound acknowledgement pipeline: what a close drops, and what is newly enforced

A connection with work outstanding has its inbound PUBLISH and PUBREL processed by the
inbound acknowledgement pipeline (docs/ARCHITECTURE.md, "The inbound acknowledgement
pipeline"); one that publishes and waits for each answer keeps the serial path. Every
response still follows its durable effect, in receipt order. What the pipeline changes at
the edges:

- **Work read but not started when the transport goes away is dropped.** The pipeline
  reads ahead of the work it has started. When the connection's transport is closed
  underneath it (the peer, a takeover, a failure at an earlier position, shutdown), a
  queued publication whose issuance had not begun has no effect and no answer: exactly
  what the same bytes would have had if still unread. A QoS 1/2 publication is re-sent by
  the client on a resumed session [MQTT-4.4.0-1]; a QoS 0 one is lost, as at-most-once
  permits. A connection the broker ends because of a LATER packet (a protocol violation, a
  refusal that closes) is different: the earlier packets are completed and answered before
  its DISCONNECT, as on the serial path.
- **A publication aborted between its fan-out and its store.** If the connection closes
  while a publication's issuance waits in the subs barrier, its live fan-out and retained
  update have happened and its `$MQTT_msgs` copy is not written, and it is not
  acknowledged. This is the serial path's own exit shape for a moved service epoch at the
  same point; the client re-sends on a resumed session, and the duplicate fan-out and
  retained rewrite are the existing at-least-once residual class.
- **A retained publication's retained store is a round trip on the issuer.** Issuance is
  ordered, so a stream of retained publications on one connection is paced by the retained
  stream's round trip, not pipelined.
- **Interleaving clients gain less.** Every packet other than a PUBLISH or PUBREL waits
  for the pipe to drain, the client's own acknowledgements included, because an outbound
  PUBREC can hold the session record transaction a queued release's classifier needs.
- **Receive Maximum is enforced over unanswered QoS 1 identifiers as well.** The server
  releases an identifier before it writes the answer the client waits for, so a compliant
  client's own outstanding set always contains the server's and is never refused; a client
  exceeding its quota with QoS 1 publications is disconnected with 0x93
  [MQTT-3.3.4-7]. A packet identifier reused while still unanswered ([MQTT-2.2.1-3] makes
  that the client's violation) is processed as a new publication and answered again, in
  order, as the serial path did.

### A client that cannot absorb a write within the deadline is disconnected

Every MQTT application write is bounded by `mqttWriteDeadline` (10s, no operator knob),
installed and cleared in `writeSocket`; see `docs/ARCHITECTURE.md`, "Every MQTT
application write is deadline-bounded".

What the new behaviour costs, stated:

1. **It is a WRITE timeout, triggered by the broker having something to send.** A silent
   idle client is unaffected; a client that negotiated Keep Alive 0 and reads nothing
   is still bounded by nothing until the broker next writes to it.
2. **Session expiry zero** initiates the ordinary session discard on that close. A surviving
   session follows its existing persistence and expiry paths.
3. **Surviving plain QoS 1/2 exchanges** keep their ordinary unacknowledged/recovery
   semantics, subject to expiry and to the existing recovery limitations — not "redelivered
   to the next incarnation".
4. **Shared-group pending work may redistribute** to another member: the ordinary close
   gives up a shared delivery proven never transmitted (its exchange withdrawn) without
   acknowledging the group message and without destroying the group durable, so the group
   may re-offer it. A possibly-transmitted shared QoS 1 delivery keeps its identifier and
   custody like an ordinary obligation. Shared QoS 2 keeps its existing affinity rules.
5. **The Will follows abnormal-close classification**, and the timeout is a NEW producer of
   the documented "early close" that the already-owed-now takeover exception names. A
   delivery can hold `c.mu` while a displacer waits to discard or consume the Will; the
   timeout closes the socket before that Will phase runs, and the readLoop can then race the
   displacer. A peer reset could already produce that schedule — what is new is that a peer
   which is still connected can produce it.
6. **A frame can be truncated before the close** when a write times out mid-frame.
   Pre-existing on a peer reset; newly reachable on a timeout. A PUBLISH header and payload
   are separately bounded, so one frame gets two deadlines rather than one.
7. **No caller learns a new return outcome**, only a new cause of an existing failure. In
   particular a delivery timeout does not make `mqttEnqueuePreparedPublishMsgTo` return
   `false`, which means nothing of the frame was emitted: a timed-out write is recorded as
   written, never as a refusal, so nothing is acknowledged or removed on its account.
8. **No gate-duration bound is claimed.** The deadline removes indefinite blocking caused
   by a non-reading socket; it does not bound how long the gate is held. A `c.mu` section
   can contain more than one bounded write (a PUBLISH's header and payload under one
   hold; retained frames go to the replay driver, one frame per section), and a gate-held
   Will phase can wait on `subsBarrier.wait`, which has no elapsed-time bound: later
   SUBSCRIBEs cannot extend that wait, but it lasts as long as the slowest SUBSCRIBE in
   flight at its sample. Both are stated in `docs/ARCHITECTURE.md`.
9. **Two pre-existing durable-loss exposures become MORE REACHABLE, not new.** A Will
   living only in client or disposition memory when the socket closes, and the
   parked-teardown exposure behind an ambiguous probe, both have timeout-triggered
   schedules. A delayed Will's delay is measured from the observed close, not from its
   consumption. What that does **not** bound is the interval between the close and the
   observation itself, stated above under
   "Authorization of the authenticated identity — CLOSED, with residuals".

### A session object removed without its reset keeps working while its work is unresolved

A takeover through another broker (the session-record watch's eviction), a foreign
disposition, the expiry hand-off to the record path, a re-drive detach and the CONNECT
path's refusal removals take a session object out of the account maps without resetting it:
its generation and its incarnation tracker stand. Its background work therefore continues
on its own conditions: the custody dispatcher and its tick, the floor unit, disposals and
the reconcile retries keep running, each with point reads every 2 to 30 seconds, and the
object stays reachable through them. Some of that work is the displaced holder's alone (an
exact-token action drain its successor cannot clear without a close certificate), the
floor's reclamation needs no entitlement, and a removal does not prove that a successor
exists, so nothing suppresses it.

The end is CONDITIONAL, not bounded. The object is released once its unresolved work
resolves and its generation's ledger is quiescent; retention and the aggregate polling
grow with the number of displacements while those conditions persist, and persist
indefinitely without the required progress: a client that never acknowledges, a ledger
whose span stays above the floor's slack. An object still reachable after its work
completed and its ledger went quiescent exceeds this residual and is a defect; the
failover soak fails on one (`TestResourceChurnFailover`,
`TestResourceDisplacedDisposalCollected`). A displaced disposal whose exchange the serving
broker abandoned under its own tenure ends once its tenure no longer serves and its source
is settled, whether or not the exchange record still exists (`docs/ARCHITECTURE.md`,
"Resource lifetime and shutdown release"). See
[issue #138](https://github.com/nberlee/mqtt-nats-broker/issues/138), D1.

### A slow subscriber can hold the client library's pending buffer per subscription

A delivery is written to the client synchronously under the write deadline, so a client
that reads just fast enough for each write to finish inside it is never disconnected.
Meanwhile the deliveries the broker has not processed yet wait, decoded, in the NATS client
library's pending queue of their subscription.

For QoS 1 and 2 the operator sets the scale of that queue: each JetStream consumer sends at
most its MaxAckPending distinct unacknowledged deliveries, and `-max-ack-pending` /
`MQTTNB_MAX_ACK_PENDING` (1 to 65535, default 1024) is the value consumers are created with
([issue #175](https://github.com/nberlee/mqtt-nats-broker/issues/175)). An existing
non-shared subscription or PUBREL consumer keeps its value across reconnects, takeovers and
restarts; nothing migrates it. A fresh shared-group join creates or updates the group
durable with the joining broker's value, which changes the window for the whole group, so
brokers serving one group should run one setting. Receive Maximum can lower the value a new
non-shared consumer is created with. The 65535 per-session check is an admission check on
the charges the in-memory session object recorded; restored consumers are not counted, so
it does not cap the sum of a persistent session's live windows
(`docs/CONFIGURATION.md`, "The QoS 1/2 push window").

Without redelivery copies, the memory scale is subscriptions x the consumer's MaxAckPending
x decoded message size. That is a scale, not a bound: a delivery still queued when AckWait
expires is redelivered and queued again, so a subscription stalled long enough can hold
more than its window, up to the library's own limits. The broker keeps those limits, 500,000
messages or 64 MiB of accounted payload and encoded headers per subscription; the decoded
objects cost more than that accounting. A subscription that overflows them drops the newest
arrival as a slow consumer: QoS 0 is lost, and a QoS 1 or 2 delivery is redelivered by its
consumer after AckWait and can arrive after later messages. A drop is logged on either
connection: `NATS service connection error` on the service connection, `NATS client
connection error` on a per-client one. QoS 0 has no push window.

A lower pending limit would turn that memory into drops of first deliveries, a
delivery-policy change this residual does not make; a hard backlog budget chosen by the
operator would need flow control or demand-driven fetching on the delivery path.

### A connection that never sends CONNECT is closed; a connected one may still be silent forever

MQTT 3.1.1 / 5.0 [3.1.4]: if the Server does not receive a CONNECT Packet within a
reasonable amount of time after the Network Connection is established, the Server
SHOULD close the connection. The broker's timer implements that SHOULD **for a connection
that stays silent or incomplete** — the qualification matters, and the paragraphs below give
the case it excludes. Such a connection is closed after `-connect-timeout`
(default 5s, `MQTTNB_CONNECT_TIMEOUT`); the window is absolute rather than
restarted per byte received, and the bound is fail-closed — a value of `0` or
below is refused at startup rather than read as "unlimited". See
`docs/ARCHITECTURE.md`, "Connection liveness bounds".

**A CONNECT arriving after the window is refused before any authentication is attempted**,
whether the expiry callback already ran or is late: admission compares the recorded
deadline itself
([issue #77](https://github.com/nberlee/mqtt-nats-broker/issues/77)). So a
connection the deadline condemned never dials a per-client
NATS connection, never binds session state and gets no CONNACK, not even the refusal
CONNACK the parser would send a malformed or unsupported CONNECT. CONNECT authentication
itself is unchanged: credentials are still adjudicated by the configured client dialer.

**What "closed after `-connect-timeout`" promises, both halves.** The bound makes a silent
connection's LIFETIME finite: the timer callback closes the socket whenever it is
scheduled, so no such connection is held indefinitely, and that is the resource guarantee.
And a CONNECT arriving after the configured window is refused, measured at admission
(after the CONNECT was parsed) against the instant the deadline was armed for, not against
whether the callback has run. Nor is the timeout a strict pre-authentication admission
bound, which is the reading to guard against: once admitted, authentication runs on its
own bound.

On [3.1.4]: it is a SHOULD, and the timer implements it — a connection that stays silent is
closed, and one whose CONNECT arrives too late is refused and closed.

**The residual is on the other side of CONNECT**, and it is pre-existing rather
than introduced here: a client that completes CONNECT with **Keep Alive 0** is
bounded by nothing afterwards, because the keep-alive read deadline is armed only
while the negotiated value is nonzero. The consequence for ownership convergence
is stated above ("A silent client with keepalive 0 converges only at unbind"); the
consequence here is simply that this bound covers the pre-CONNECT window and no
other. `-keepalive-max` is the operator surface that caps a v5 client's requested
Keep Alive.

This bound is not a denial-of-service defense and is not documented as one. It makes an
idle connection's lifetime finite; a peer can still hold roughly `accept rate x window`
connections open, and `-max-conns` is the absolute cap. An unset `-max-conns` means no cap
at all ([issue #56](https://github.com/nberlee/mqtt-nats-broker/issues/56)).

### Programmatic AckWait near the duration limit

`MQTT.AckWait` has no command-line flag or environment variable, and the standalone
command leaves it at zero, selecting the broker's default. Programmatic callers can supply
a positive duration, which the broker forwards unchanged to JetStream; `ValidateOptions`
rejects negative values but imposes no upper bound. In the pinned nats-server v2.15.4
source (its handling of `AckWait` is unchanged from v2.15.1), consumer validation accepts
`time.Duration(math.MaxInt64)`, but `consumer.ackWait` adds a 1 ms timer delay without
overflow checking. Source tracing shows that this can produce a negative pending-message
timer interval and repeated immediate timer resets while a delivery remains
unacknowledged. This is an upstream arithmetic defect, not corrected or bounded by this
broker. It is accepted as a non-blocking residual for
[issue #56](https://github.com/nberlee/mqtt-nats-broker/issues/56) because the
standalone command
cannot configure the triggering value. A real-server reproduction, an upstream status
check, and an upstream report remain owed under `CLAUDE.md`; the report wording must be
presented for user approval at the commit gate before posting. Recording this residual
does not close the upstream defect.

### A connected packet's claimed length is bounded at its fixed header

A connected client's claimed Remaining Length is judged before its body is buffered
([issue #122](https://github.com/nberlee/mqtt-nats-broker/issues/122); see
`docs/ARCHITECTURE.md`, "An inbound packet's length is bounded before it is
buffered"). A v5 client is held to the Maximum Packet Size its CONNACK advertised, as
before. What this states for MQTT 3.1.1, which has no Maximum Packet Size:

1. **A 3.1.1 packet over max_payload + 65,544 bytes closes the connection** at its fixed
   header, with no reason (3.1.1 has none to send). No PUBLISH whose payload fits
   max_payload reaches that size. What it does refuse that used to be served: a SUBSCRIBE
   or UNSUBSCRIBE whose total wire size exceeds it (default max_payload 1 MiB, so
   roughly 1.06 MiB of filters), and a PUBLISH to the reserved `$MQTT/` namespace, which
   used to be discarded with the connection kept (an ordinary PUBACK/PUBREC for QoS 1/2)
   because that branch returns before the payload check. A reserved topic earns no
   exemption from the bound.
2. **A fixed-length packet type claiming the wrong length** (a PINGREQ with a body, a
   3.1.1 PUBACK that is not 2 bytes) is refused at its fixed header rather than after
   the claimed body arrives. The disposition is unchanged, only earlier.
3. **The bound is per connection, not a memory budget.** A client that trickles a packet
   within its bound still makes the broker hold up to that bound until the packet
   completes or a liveness bound closes the connection; Keep Alive 0 leaves only the
   bounds stated in the previous entry. A max_payload near or above the variable byte
   maximum (about 256 MiB) leaves that maximum as the effective bound, for either
   protocol level.

### The Go memory limit is a GC target, not an OOM guarantee

Not an MQTT conformance item; an operational limit of the startup derivation in
`docs/ARCHITECTURE.md` "The Go memory limit follows the container limit".

- The derived limit, 90 percent of the effective container limit, is a soft target the
  garbage collector paces against. A live heap larger than it, memory the runtime
  cannot return on demand, or a burst between collections can still reach the cgroup
  ceiling, and the kernel then kills the process as before.
- It is computed once. A limit changed by an in-place pod resize applies from the next
  start.
- On a host with no container limit, or a hierarchy that holds none, the Go limit is
  explicitly unlimited; there is no fallback to host memory.
- A failure to discover or read the limit is logged and leaves the runtime's prior
  limit, normally unlimited, in force; startup is not refused.
- An operator's non-empty `GOMEMLIMIT` disables the derivation entirely, and `AUTOMEMLIMIT`
  replaces the ratio or turns it off; both are read as their owners define them, not
  validated by the broker.

### Embedded NATS: a refused in-process connect waits out the write deadline — UPSTREAM

In embedded mode (`-nats-embedded-config`) the broker's connections to its own server are
in-process. A connect the server REFUSES over that transport is not refused promptly:
nats.go's handshake write deadline is replaced by its `FlusherTimeout` (1 minute by
default) while nats-server writes its `-ERR` on the unbuffered `net.Pipe` from
`InProcessConn`, so both sides block until nats-server's write deadline (10 s by default)
closes the pipe, and the client reports `io: read/write on closed pipe` rather than the
server's error. Witnessed against the pin for a wrong password and for an account
connection limit, each refused over TCP within milliseconds with the real error. Recorded
in `docs/known-upstream-issues.md` (INPROCESS-REFUSAL,
[issue #201](https://github.com/nberlee/mqtt-nats-broker/issues/201)); the nats-server
half is upstream issue #9045, whose fix PR #9046 is open, and this gap stays while the pin
carries the defect. The broker does not work around it.

What it costs here, stated for the observed default configuration, one server with both
sides' default deadlines (not a universal bound: whichever deadline expires first decides
the delay and the error):

- **An MQTT CONNECT with wrong credentials is refused about 10 s late.** The
  auth-passthrough dial is what the server refuses. The broker's CONNECT deadline has
  already stopped by then (it bounds the wait for a CONNECT, not its authentication), so
  for those seconds the attempt holds a goroutine, the pipe pair and a connection slot
  counted against `-max-conns`. It is still refused, but with the server-unavailable
  CONNACK (0x03 / 0x88) rather than the bad-credential one: nats.go reports a closed pipe,
  not the refusal, and the broker reports what the dependency told it ("Authorization of
  the authenticated identity").
- **A wrong service credential fails startup about 10 s late,** with the pipe error
  rather than "Authorization Violation", before the JetStream wait (whose cancellation
  does not interrupt the handshake).

External mode is unaffected.

### Embedded NATS: what the mode does not offer

- **No reload.** The embedded server's configuration changes only on a restart: the
  broker owns the process's signals, refuses nats-server's system-account reload request,
  and does not reload the file itself
  ([issue #196](https://github.com/nberlee/mqtt-nats-broker/issues/196)). The Helm
  chart rolls the pods when its rendered NATS ConfigMap changes; a ConfigMap edited outside
  Helm, and a client credential Secret rotated under the same name (whose values the pods
  read as environment variables at startup), take a `kubectl rollout restart`, and until
  each pod restarts it keeps accepting the old credentials. The route credential cannot
  be rotated by a rolling restart: a restarted pod and its peers would refuse each other's
  routes, so the first new pod never turns ready and the rollout stops. It takes all pods
  down together (the zero-pod hold in `docs/KUBERNETES.md`), an outage for the
  restart's duration.
- **A configuration without client authentication starts as written.** The broker does not
  require the embedded server to authenticate clients: no users, or both single-user
  fields empty (an environment reference set to `""` for each), leave the listener open
  to anyone who reaches it. Only one of the two fields empty is refused.
- **Leaf nodes, gateways, and nats-server's own MQTT and WebSocket listeners are
  refused**, as are `log_file`, `syslog`, `remote_syslog`, `pid_file` and
  `ports_file_dir`.
- **Identities that need a client certificate, a source CIDR or a proxy cannot
  authenticate the broker's own connections**, which are in-process and present
  neither.
- **Neither the JetStream wait nor the MQTT initialization's retries has an overall
  timeout** ([issue #177](https://github.com/nberlee/mqtt-nats-broker/issues/177)). A
  cluster whose routes never connect, or whose assets never elect leaders, keeps the
  broker waiting with `/healthz` answering and `/readyz` 503, logging every 10 s, until a
  signal ends it; no probe bounds it. An error the broker misclassifies as "not answered
  yet" waits the same way instead of exiting.

### The Helm chart: what it leaves to the operator, and what the install does not show

Not an MQTT conformance item; the limits of `docs/ARCHITECTURE.md` "The Helm chart".

- **Shared-pod startup is not ordered.** In the official NATS chart's pods
  (`docs/deploy/nats-chart-shared-pod`) the broker and NATS start together. The
  external-NATS broker fails fast when its server does not accept yet or JetStream does
  not answer, exits, and is restarted by the kubelet with its usual backoff until it does;
  on a clustered cold start that lasts until the JetStream meta leader is elected. The
  same holds for the external topology's broker beside a NATS dependency that is still
  starting. No ordering mechanism is added: a postStart gate on the NATS container would
  block the pod with no bound while a cluster forms.
- **What a customization adds is outside the checks.** `merge`, `patch` and
  `extraResources` can change any field, the security context and the probes included;
  the checks judge what the chart ships.
- **Route credentials must be URL-safe.** They are expanded into route URLs by the
  kubelet, for the embedded cluster and the clustered NATS dependency alike, and the chart
  cannot read the Secret to check them.
- **The NATS dependency's route port has no NetworkPolicy.** Its routes are
  authenticated; limiting who can reach the port is the operator's (`extraResources`).
- **One embedded server has no `server_name`.** It runs the image's baked configuration,
  so its name is the server's generated one, as with the image run directly.
- **The kind install** (`make helm-smoke`) is one node with local-path storage. It does
  not show a cloud load balancer (the tests reach the Service through a port-forward),
  scheduling spread across nodes, NetworkPolicy enforcement (the policy is rendered and
  judged statically, not exercised), `fsGroup` on a storage driver that applies it, or
  endpoint propagation timing during a drain.

### A TLS reload reaches new handshakes only

Not an MQTT conformance item; the operational limits of `docs/ARCHITECTURE.md` "TLS material
reload".

- An established connection keeps the material it was admitted under. A client admitted
  under a client CA that a reload removes stays connected until it disconnects, and a
  server certificate replaced by a reload stays in use on the connections that negotiated
  it. That is what the roadmap required (no client is dropped by a rollover). An operator
  who must evict clients of a revoked CA has to restart the broker or disconnect them.
- A resumed TLS session presents no certificate, so a client resuming a session created
  before a reload does not see the replacement server certificate. A resumed mTLS session
  is re-checked against the current client CAs and refused if its CA was removed.
- Detection is bounded by the poll interval (`-tls-reload-interval`, default 10 s) on top
  of the kubelet's own projection delay. A mount through `subPath` never receives updates
  (kubelet behavior), so it never reloads.
- A restart while the projected material is invalid fails startup, where the running
  process would have kept its last valid configuration. An expired or not-yet-valid
  certificate is refused at startup and at reload alike.
- The active certificate is not withdrawn when it expires with no valid replacement on
  disk. It keeps being served, with one warning logged per material.
- The double read is a stability check, not a transaction. Files projected from different
  Secrets that change independently can be applied as a valid mixed triple (a new pair with
  the old CA) for one interval.

### MQTT over WebSocket: the broker's close, and what is out of scope

`docs/ARCHITECTURE.md` "MQTT over WebSocket" has the mechanism. MQTT 3.1.1 and 5.0 §6
([MQTT-6.0.0-1] to [MQTT-6.0.0-4]) are met: binary frames only, no frame alignment
assumed, `mqtt` required in the offer and selected in the answer.

**The transport residual.** A connection the BROKER ends gets no WebSocket Close frame:
the core tears a connection down by closing the accepted socket, never `c.nc`, so that no
teardown path blocks on a write or touches transport state (the certification and drain
paths depend on that). RFC 6455 §7 expects the closing handshake for a normal closure, so
a browser reports code 1006 (abnormal closure) for every broker-initiated close, including
one that an MQTT DISCONNECT preceded; the DISCONNECT, when one is sent, is where the reason
is. A close the PEER starts is a full closing handshake: its Close is echoed.

**Scope statements, not conformance gaps:**

- No WebSocket extension is negotiated; permessage-deflate is declined by omission, which
  RFC 6455 permits.
- The legacy `mqttv3.1` subprotocol on its own is refused; a client must offer `mqtt`.
- `X-Forwarded-For`, `Forwarded` and the other forwarding headers are ignored, and the
  PROXY protocol is not supported (its preamble fails the handshake). The broker records no
  client address, so nothing would consume them.
- NATS `connection_types` cannot tell a WebSocket client from a TCP one. Under auth
  passthrough NATS sees the broker's per-client NATS connection, a standard client, whatever
  MQTT transport was used, so a NATS user cannot be restricted to or from WebSocket. This
  is the substance of upstream's `TestMQTTWebsocket`, retired with the parked reference file.
- `-ws-no-tls` drops encryption and client-certificate verification for WebSocket clients;
  a TLS-terminating ingress has to provide both.

### The persisted-identity census is complete over a stated span, not over everything

[issue #134](https://github.com/nberlee/mqtt-nats-broker/issues/134) enumerates
what durable state this broker
holds and which of its identities another stream issues, and eight tests enforce that
enumeration rather than leaving it to care. What it claims is bounded, and the bound is
stated here rather than left to be inferred:

- **Mechanically enforced, over a derived type universe:** every field of every
  persisted body type, plus `StreamConfig`, `ConsumerConfig`, `ConsumerInfo`,
  `SequenceInfo` and the configuration types reachable from them — including unexported
  fields, with each field's encoding recorded, and with the type universe DERIVED by a
  recursive walk from the persisted roots rather than hand-listed. A type the walk stops
  at must declare why.
- **A drift GUARD, not a closure proof:** the interpretation surface, 161 sites derived
  by parsing the package with `go/ast` and checked against the manifest in both
  directions. Its root set is hand-maintained and it keys a site by unqualified function
  name, so three kinds of drift still pass — a new branch or call inside an
  already-named function, a new wrapper around the transport primitives, and a same-named
  method on another receiver.
- **Named and NOT enumerated field by field:** message headers and subjects. Three of
  [issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)'s fourteen
  sample rows are deferred to named families, and the test requires a
  deferral to carry its family and reason rather than allowing a row to be silently
  absent.

**So [issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)'s completeness
deferral is NOT discharged**, and the census says so at its head rather than in a
footnote. An unproven closure class means claiming neither completeness nor that
discharge, and the interpretation surface is such a class: a guard that catches real
drift is not a proof that no drift is possible.
[issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)'s remedy is not
bounded by it: the all-seven recreation contract is keyed on the STREAM set rather than on
the identities those streams carry, so an unclosed interpretation surface does not bound
it, and the census's undischarged deferral above stands exactly as written.

### A session teardown fails closed on an unreadable in-flight register

An in-flight register's `Lin` is mandatory and an absent or malformed one is REFUSED
rather than defaulted, so a record from a store written before the exchange lineage
existed loads unreadable and reaches this residual. That is the compatibility boundary
working as specified, not a rollout condition: such a development store must be
recreated. The mechanism is in `docs/ARCHITECTURE.md` under "An exchange's LINEAGE is
carried, where its nonce is deliberately re-minted".

Since [issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38), teardown does
not purge `$MQTT.inflight.` by filter: it enumerates, loads, checks each occupant's
identity, and deletes only at or below the watermark its own enumeration returned. That
pass **cannot** proceed past a register it could not read, and the consequence is a
deliberate liveness cost rather than an oversight.

**What happens.** An unreadable or indeterminate register within the reap's enumeration
bound makes `deleteTeardownTargets` return an error: the reap never deletes past an
occupant it could not read. (A loaded register above that bound is spared before its body
is decoded, and left to a later pass; a failed load refuses whatever the sequence.) The
attempt that refused does not call `releaseTeardown`, so it releases no session record;
every deletion that already landed stays landed, so progress is real. Whether the marked
record then stays is not that attempt's to decide: a concurrent CONNECT may displace it
(below).

**Whether anything retries is ROUTE-SPECIFIC, and the table below is the statement of
record.** On a record-backed teardown the claim batch made the generation outstanding and
the record stays marked unless another actor displaces it, so a later attempt
re-enumerates and finishes the remainder. On the **no-record** branch (`mqttPreparedClear.destroy`,
`sess_clear.go`, `seq == 0`) there is no record and no marker to anchor anything: that
branch returns before the claim, so nothing re-drives it. On the **clean-start
predecessor cleanup** (`connect_process.go`, after a clean-start handoff) the predecessor
record was already displaced and the generation closed discarding by the handoff's batch,
so there is nothing to adopt either; the refusal is logged and does not itself refuse the
CONNECT.

**Who is affected.** Every caller of `deleteTeardownTargets`: the ordinary discard, a
teardown **adopted** from a broker that vanished, session **expiry** (through the discard
and the adoption), and the **clean-start predecessor cleanup**. None of them completes a
teardown reap over an in-bound register it could not read — which is the guarantee. What
reaps such a register without reading it is the **orphan sweep**, under its own licence:
the register's generation referenced by no session record and no local resident in a
complete walk, a stable observation across the construction grace, a retirement proof for
that generation (it reads noncurrent in its authority), and a re-read at the exact
candidate sequence. Which routes can reach that licence is the second table's
question.

**A refused register reap does not withhold a shared release.** On the record-backed
routes the shared closing (seal the generation's acquisition ledger, release every
listed acquisition, gate on the empty seal) runs BEFORE `deleteTeardownTargets`, right
after the teardown claim; a refusal inside the shared closing withholds the record's
release through its own gate instead, and the adoption repeats the closing from the
ledger. The clean-start handoff runs no shared closing of its own: the recovery executor
runs it, asynchronously, for the discarding closure the handoff's batch wrote, so the
predecessor cleanup's refusal says nothing about whether those acquisitions are released
yet, and nothing waits on it.

**What a refused reap leaves**, in the order `deleteTeardownTargets` performs it:

| Step, in order | On a refused reap |
|---|---|
| `$MQTT_msgs` subscription consumers | delete ISSUED, confirmed only when `noWait` is false; in a DISCARDING generation not issued here at all, since they are the recovery executor's |
| the PUBREL consumer on `$MQTT_out` | its PUBREC proofs secured first; delete ISSUED, same caveat, or transferred in a discarding generation |
| affine assignment claims | `discardQ2AffClaimsFor` has marked them DISCARDED; the reap of each is conditional, so a discarded-but-retained claim can remain |
| the affine consumer on `$MQTT_out` | delete ISSUED, same caveat, or deferred to the enrolled cleanup duty in a discarding generation |
| inbound QoS 2 release claims | `arbitrateQoS2ReleaseClaims` has run and may deliberately leave a hold and claim for the orphan sweep |
| **the register reap** | **REFUSES here — this is the abort point**; in a discarding generation a RETAINED register is spared, its exchange's discard cleanup's |
| the shared group durables | not here: released by the shared closing, inline before this on the record-backed routes, by the recovery executor on the clean-start route; the no-record branch has no shared acquisitions |

**What can be retried, and by what.**

| Call site | Marker/record after a refused reap | Who can finish it |
|---|---|---|
| `mqttPreparedClear.destroy` (`sess_clear.go`), no record (`seq == 0`) | none exists — `releaseTeardown` is not part of this branch at all | No adoption anchor. The orphan sweep acts only under a retirement proof for that generation, which this branch does not establish |
| `mqttPreparedClear.destroy` (`sess_clear.go`), ordinary discard | record and marker stand unless another actor displaces them, since this attempt never reached `releaseTeardown` | An adopting CONNECT, expiry or sweep repeats the teardown. A CONNECT that finds the retirement durably owned displaces the record instead, and the orphan sweep then reaps the register under that generation's noncurrent standing |
| `finishAdoptedTeardown` (`sess_teardown.go`), adopted teardown | as above | As above |
| clean-start predecessor cleanup (`connect_process.go`) | none: the handoff's batch displaced the predecessor record and wrote the generation's discarding closure | No adoption. The orphan sweep reaps the generation's registers, an unreadable one included, licensed by its noncurrent standing |

A marked record is **displaced** rather than adopted when a CONNECT finds its retirement
durably owned: valid targets, the authority holding the marker's generation outstanding
with this marker's release pending, a standing closure, and the release gate authorizing
(`mqttMarkedRecordDisplaceable`, `sess_teardown_displace.go`). The successor's batch,
which CASes the record at the marker's sequence and discharges the pending release,
arbitrates it. A displaced generation is referenced by no record,
which is what the sweep's licence starts from.

**A successful attempt is ordered so a crash leaves work, not an orphan.** On the
record-backed routes the order is seal → release every listed acquisition → gate on the
empty seal → `releaseTeardown` deletes the record. A crash anywhere before the record
delete leaves the record MARKED, so the adoption repeats the closing from the ledger,
unless a CONNECT displaced the record first, in which case the recovery executor finishes
the closing for its discarding closure; a crash between an acquisition's
release and its incarnation's consumer delete leaves a `retiring` entry in the group record
that the orphan sweep's retirement pass finishes. On the clean-start route the handoff's
batch displaces the predecessor record and writes its closure together, so no crash
leaves one without the other, and the closure licenses the same convergence. A later
joiner mounts a fresh
incarnation and never adopts a retired one. A durable another member still holds is
retained by the group record's count, never by a scan.

**The cost, stated.** If a register is *permanently* unreadable — a shape no broker in
this tree writes, which is what makes it unreadable — and no CONNECT can ever establish
that its marked record's retirement is durably owned (a durable-ownership fact that is
persistently missing, refused or unreadable), that client ID's teardown never completes on
its own: the record stays marked, a CONNECT is refused rather than resumed hollow, and
**automatic convergence is impossible until an operator removes or repairs what blocks
it**. Where the record is displaced, or where none remains
(the clean-start route), the orphan sweep converges the register without an operator.

**Why this is the right trade.** The alternative is releasing the session record while a
register of unknown status remains, which asserts that nothing is in flight on the
strength of a read that failed, and which can free a packet identifier the client is
still holding. A refusal an operator can see and repair is preferable to a silent loss,
and it is the posture this tree already takes toward a persisted shape it cannot
interpret ([issue #60](https://github.com/nberlee/mqtt-nats-broker/issues/60),
[issue #61](https://github.com/nberlee/mqtt-nats-broker/issues/61), [issue #62](https://github.com/nberlee/mqtt-nats-broker/issues/62)).

### A group durable's release is arbitrated by its group record, and what that leaves

A group consumer's release is arbitrated by a group record per logical group (physical
incarnation, holder count, retiring incarnations), a per-generation acquisition ledger
the teardown seals, and release verdicts in the session record executed against those
two — `docs/ARCHITECTURE.md`, "A group durable is held by arbitration, not counted by a
scan". No record's readability spares another group's durable; a release removes exactly
the acquisition its verdict names rather than deciding about other sessions; and a
delete is issued only for an incarnation the record has moved into `retiring`, while a
join names the incarnation it CASes the record against, so a late delete can never reach
a successor. [issue #84](https://github.com/nberlee/mqtt-nats-broker/issues/84)'s
separation of the local release from the consumer's fate stands (a refusal never strands
this session's own state), and
[issue #85](https://github.com/nberlee/mqtt-nats-broker/issues/85)'s
surviving-membership property still decides the LOCAL half; neither decides an
acquisition, which is released unconditionally.

**What the mechanism leaves, stated.**

1. **A delayed `CONSUMER.CREATE` for a retired incarnation** — a create issued before the
   incarnation retired and delivered after — becomes eligible once the orphan sweep's grace
   window has passed, when the sweep derives its retirement from the group record; it is
   deleted by a sweep that finds it still present and obtains the paced delete slot, so
   while another paced delete keeps failing ahead of it, it can retain messages without
   bound (the starvation residual under "Background consumer deletes are paced")
   ([issue #212](https://github.com/nberlee/mqtt-nats-broker/issues/212)). No member
   attaches to it: a later joiner mounts a fresh incarnation with its own name.
2. **A `retiring` entry whose consumer delete was ambiguous waits for the sweep.** The
   leaver stops at the ambiguity and leaves the entry standing; the sweep's retirement pass
   repeats the delete (a consumer already gone classifies as gone) and clears the entry.
3. **A release verdict left by a crash between its record write and its execution is
   executed by the next resume of that session, or by the orphan sweep's verdict pass once
   the same verdicts have been observed on two consecutive passes** —
   independent of the consumer's age and of the record's connection status, since a hard
   crash leaves `DisconnectedAt == 0` on a record nothing else revisits when the session
   never expires. During that window the consumer stays alive and holds interest; this is
   the same order of window as the orphaned-consumer residual.
4. **ONE client-visible refusal.** A join that must MOUNT a new incarnation while its
   group's `retiring` list is full (sixteen entries) first finishes the entries it can
   inline and otherwise fails that filter with a retryable reason. It is reachable only
   after sixteen consecutive ambiguous retirements of one group's incarnations, each left
   by a leaver whose delete was ambiguous and not yet finished by the sweep.
5. **A group durable is withheld where no readable, valid lifecycle authority licenses its
   deletion.** The orphan sweep deletes a group consumer only under its group record
   (`sweepSharedConsumers`, `shared_lifecycle_sweep.go`): it finishes the retirement of an
   incarnation the record reads `retiring`, and deletes one the record derives retired (a
   delayed create that landed after retirement). Everything else is retained: the live
   incarnation, an ordinal the record never issued, a group record that is absent or will
   not read or validate, and the pre-transfer name with no incarnation (an unsupported
   persisted shape, refused and reported). Such a durable and the interest it retains stay
   until its record licenses a deletion or an operator removes it.

**Storage accepted, stated.** One group record per logical group ever created in the
recovery epoch, never deleted within it: no expiry could tell a dead group from a live
one without rebuilding the inference from absence the mechanism removes. One acquisition
ledger per session generation that acquired, purged when that generation retires
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)); a generation that
never acquired has none. And one `$MQTT.shared.` installation on the critical path of an
accepted CONNECT whose generation's ledger stands.

### What the 3.1.1 forced leave still costs after it stopped being a CONNECT exit

The leave is broker hygiene, so its failure no longer closes an acknowledged connection merely
because a write did not succeed. Seven residuals remain, and the first three are the
exits that
survive on purpose.

1. **A post-CONNACK refusal still closes, and therefore still publishes the Will**
   ([MQTT-3.1.2-8] requires it on a close not preceded by a DISCONNECT, and post-CONNACK
   there is no licence to discard it). Three arms reach it: an **unresolvable**
   ambiguous write, a **10164** outcome that is local-definite or unresolved, and a
   **10071** classified as a fork or as ownership-unsettled. The first two are the right
   trade — a connection serving a session that can persist nothing is worse — and the
   third is an ownership disposition, where stopping is the point. Each abandons the
   restore verdict so withheld deliveries are woken rather than parked.
2. **A leave that never completes leaves the memberships durable and their group durables
   alive** until a later resume re-derives it. This belongs to the refusing arms only:
   on the
   arms that continue, the leave has completed.
3. **The plain QoS 0 drop window is enlarged by the duration of the leave's
   settlement**, for a
   3.1.1 resume carrying shared memberships. The restore verdict now opens after that
   settlement, and QoS 0 has no redelivery to wait for, so it drops while the verdict is
   unopened; QoS 1/2, PUBREL and affine deliveries wait and are unaffected. Serving a message
   under a membership whose ownership is still unproven cannot be undone, and a dropped
   QoS 0
   message is what QoS 0 means.
4. **`resolutionAfterContinuations` considers only uncertainty, not an armed
   rejection.** The
   forced leave samples both itself, so it is covered; the shared helper remains
   incomplete for
   other continuation callers, which have not been analysed for it. A known gap, stated.
5. **A late rejection or ambiguity raised by the commit's register cleanup on the CONTINUATION
   path** — where the connection may already be gone — is logged and left to the marker or
   uncertainty the write itself armed. Nothing is serving there, so there is nothing to gate;
   the asymmetry with the in-connection path is stated rather than implied.
6. **A pre-CONNACK ownership refusal can tell a v5 client why, but not "do not retry".**
   `0x8E` "Session taken over" is not a legal CONNACK Reason Code ([3.2.2.2]) and no legal
   code carries that instruction, so the refusal uses `0x83` with a Reason String. A client
   that reconnects will contend for the session again. A protocol limit, not a gap. The
   refusal does not claim a takeover either, and since
   [issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86) neither
   does the DISCONNECT
   these arms would otherwise have sent: on none of them was a successor established.
7. **Restated for the ordinal rule:** a malformed shared membership key names no
   acquisition, so it protects nothing and releases nothing; the orphaned-consumer sweep no
   longer reads memberships at all for shared consumers — it classifies each by its ordinal
   against the group record — so the consumer such a key was meant to hold is retained while
   its incarnation is live and deleted once the group record retires it. The pre-CONNACK
   preflight refuses the record carrying the malformed key, which makes the condition visible
   to an operator rather than served.

### A takeover this broker cannot hold is reported as unsettled, and its Will is published

[issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86) withdrew the
`0x8E` "session taken over" claim from every route that reaches its
verdict through a **record**, because no persisted shape proves a successor:
`createOrRestoreSessionWithin` adopts `WID`/`PWID` without validating provenance, valid-shaped
bodies arrive through unconditional publication, and acknowledged bytes are replayed
verbatim. Only an in-process same-client-ID replacement this broker holds both ends of
licenses the claim.

Four residuals follow, and the alpha ships with them stated.

1. **A genuine remote takeover is under-reported.** Another broker really does take the
   session, this broker observes its record, and the displaced client is told `0x89`
   "ownership could not be established; try again" rather than `0x8E` "stop reconnecting".
   The client will reconnect, and against permanently unreadable or unclassifiable state it
   will keep reconnecting. **This is an availability cost, not a state-safety failure**, and
   it is preferred to the alternative: telling a live client its session was taken over when
   nothing established that, on evidence a forged, replayed, unrelated or malformed record
   produces identically.

2. **That takeover's Will is published rather than suppressed.** A displacement that
   cannot prove a successor may not suppress a Will — suppressing it would be silent
   loss on evidence that establishes nothing — so the displaced connection's Will takes
   ordinary handling: published immediately, or enqueued on the outbox against its delay
   where a qualifying acceptance may still suppress it through its anchor. For a real
   remote takeover whose client reconnects promptly the acceptance converges it; for one
   whose
   client does not, a Will is delivered. **The specified behavior is the Will.**

3. **The in-memory consume window, newly reachable.** `mqttTakeWillLocked` marks the Will
   discharged and returns it, and the publish or enqueue follows outside `c.mu`. A crash in
   between loses that Will. This is the identical window `mqttPublishOwedWill` and every
   ordinary close already have —
   [issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86) did not
   create it — but it is now reachable on the
   disposal routes as well. Closing it needs a durable intent record written before the
   in-memory consume, which is new durable state the broker does not have. The same
   applies to a parked action consumed into a prepared disposition and lost to a crash
   before its discharge: the discharge deliberately does **not** re-park, because phase 1
   has already deresidented the session and a re-parked action would be unreachable by any
   pass.

4. **An already-due parked Will whose immediate delivery fails is LOST, and only logged.**
   `dischargeDeferredWill` consumes the parked action and, on the already-due branch,
   publishes through the outbox's client-free publisher. If that publish cannot proceed —
   an undeliverable topic, a transport failure — the helper warns and returns. Nothing
   retries it, and nothing puts the action back.

   **The absence of a re-park is deliberate, not an oversight.** Phase 1 has already
   deresidented the session, so an action put back there is unreachable by the periodic
   pass and by the next CONNECT: re-parking would convert a logged loss into a silent one.
   Pinned by `TestDeferredWillImmediatePublishFailureIsLoggedNotReparked`. Closing it
   needs a durable intent record written before the in-memory consume, which is new durable
   state the broker does not have — the same boundary residual 3 sits behind.

Two adjacent outbox behaviors are **pre-existing** and unchanged, and are recorded here
because these routes reach them: an enqueue whose retries are exhausted publishes
immediately as a fail-safe, and because the create is then unconfirmed rather than proven
absent, a record that landed with its ack lost fires later as well and the Will is published
**twice**; actual loss requires that fail-safe publication to fail too.

### A drain interrupted by its own session's clear withholds that completion

The drain's finalizer captures its drain and sequence, then does JetStream work to release
the delivery's in-flight register. A `clear()` landing in that window — a discard, an expiry,
a takeover — retires the incarnation the captured state belongs to, and the finalizer refuses
rather than carrying a retired delivery's decisions forward.

Two refusals, and they are visibly different to an operator:

- **Before the release**, the finalize simply reports the delivery as not its own,
  exactly as it does for a drain it never had. Nothing is logged, because nothing was
  attempted.
- **After the release but before the save**, it logs *"withholding the completion of
  drained sequence N ... the session was cleared while its in-flight register was being
  released"* and leaves the source unacknowledged. The register release already happened
  and is not undone; what is withheld is the claim removal and the acknowledgement.

**The cost** is that the source message stays pending and is redelivered. The retired
incarnation's own claim state is left untouched, so nothing about the fresh session is
disturbed. That is strictly better than the alternative the second refusal exists to prevent:
saving a retired delivery's decisions into a fresh incarnation's record.

**What neither refusal covers** is a genuinely live owner of the same register on another
broker — naming cannot separate that actor from this one, and it stays
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s predicate.

### A drained delivery with duplicate in-flight registers does not complete

When recovery finds MORE THAN ONE `$MQTT.inflight.` register naming one drained delivery on
different packet identifiers, which one the client holds is unknowable — a stream sequence
orders the writes and not the sends. The pre-existing posture is that all such registers are
reserved, none is released, and new outbound QoS 1/2 allocation is withheld for the session.

Since [issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38) the drain does
not **finalize over** that state: the delivery is withheld, rather than removing its
claim and acknowledging the source while both registers survive behind a consumer about
to be deleted, which would strand them and reserve their identifiers for the life of the
session.

**Convergence is at the next resume, not mid-connection.** The ambiguity is an observation
rather than a latch: it is not persisted, and every complete recovery scan recomputes it
over all claimed entries — clearing first, so a pair that has since vanished entirely does
not leave it standing. Nor does it clear on group SIZE: a scan finding exactly one
surviving register clears the ambiguity only when that register is on the identifier this
delivery addresses. A lone survivor on a DIFFERENT identifier leaves the delivery withheld,
because it does not say which identifier the client holds — which is the same fact the
duplicate pair recorded. A session that never resumes stays degraded, which is the same bound
`piSpaceIncomplete` already carries for the same underlying state: that flag too is cleared
only by "the next resume that completes its scans and finds nothing unaccountable". While
allocation is withheld, an exchange already bound to its acknowledgement still completes
and releases its custody ([issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99)).
Every readable register the scan finds naming the delivery counts, whatever recovery then
does with it: still in the PUBLISH phase, quarantined, handed off to its stored PUBREL, or
already past PUBREC, so a pair stays ambiguous on every resume that finds both. Only a
cancellation fence, a retained register and a terminal PUBLISH, whose ended exchange its own
cleanup owns, do not count
([issue #71](https://github.com/nberlee/mqtt-nats-broker/issues/71)).

So the cost is one drained exchange that does not complete until the session resumes, on a
session the broker has already declared unable to allocate. The alternative — completing it
— is a false completion, and it is what
[issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38) removed.

### An in-flight register that names another identifier is refused, never rewritten

`$MQTT.inflight.` addresses a register by the packet identifier its subject names, and
recovery treats a record whose BODY names a different one as unreadable: the identifier is
reserved and the record is kept. Since
[issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38), every path
that reads a register and then
destroys it — by delete OR by overwrite — is at least as strict. That closes a route by
which a record the reader deliberately preserves could be replaced with a valid tombstone
for the subject's own identifier, which a later resume would read as free.

No broker in this tree writes a register of that shape, which is exactly why meeting one
is treated as uninterpretable state rather than repaired. What an operator would see:

- **A QoS 2 retirement cannot be recorded**, so the exchange's PUBREL is kept rather than
  acknowledged away. The exchange stays recoverable and a restart re-reads it as past
  PUBREC — the outcome a lost retirement is already designed for.
- **A cancellation tombstone cannot be written**, so the fact that the delivery was never
  transmitted is recorded on the session record's nonce verdict instead. That rung is
  sufficient: a later resume still knows not to treat the identifier as an owed delivery,
  while the allocation's unsent marker stands and no output token is outstanding on the
  register ([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90):
  otherwise the register is possibly attempted, and its restoration
  retires the verdict as superseded). If neither rung lands, the identifier stays
  reserved for the life of the session, which is the pre-existing cost of an unproven
  cancellation. The same holds for a record that is present but UNREADABLE, and for the
  same reason — a read that failed licenses no conclusion that the register is gone.
- **A resume reserves the identifier rather than claiming or closing it.** The reservation
  is per identifier, not a session-wide withholding: allocation continues around it. What
  is also withheld is the SOURCE — an unclaimed member poisons its whole source group, so
  no member is installed and the source gets no pending mapping, because resolving a
  duplicate by installing its sibling is exactly the guess the grouping refuses to make.
  A later resume that reads the register cleanly settles it.

Each of these is a liveness cost on one identifier or one session, accepted for the same
reason as the teardown refusal above: releasing an identifier on the strength of a record
that could not be read is a silent loss, and a refusal an operator can see is not.

### Startup retries: what they do not decide

Not an MQTT conformance item; the limits of `docs/ARCHITECTURE.md` "Startup retries"
([issue #177](https://github.com/nberlee/mqtt-nats-broker/issues/177)).

- **A permission denial on a publication is caught by a snapshot.** A denied request
  times out; the initialization attempt fails, and startup ends, when the service
  connection's last error is a permission violation newer than the attempt's baseline at
  the attempt's end. A violation that a later error replaced before the check is missed:
  that request keeps timing out and startup keeps retrying, while the backend's error
  handler has logged the violation as it happened. Denied subscriptions of the manager
  itself are checked synchronously and always end startup.
- **A signal ends startup within one subscription flush,** not instantly: a flush in
  progress (nats.go, up to 10 s) does not observe the cancellation.
- **A request already waiting when `Start` succeeds can report the startup cancellation
  once** if `Start`'s context ended at that moment; the manager's callers treat it as any
  failed request.
- **A failed `Start` waits for the server's whole shutdown lifecycle** before it returns,
  with no bound of its own; the orchestrator's SIGKILL is the final one.

### Ephemeral-consumer cleanup is guaranteed per server RUN, and time-based across runs

The broker's two per-account ephemeral consumers — the retained observer on
`$MQTT_rmsgs` and the session-record watch on `$MQTT_sess` — are named from the server
run's own identity rather than freshly per initialization attempt, so a retried
initialization asks for the same consumer instead of stranding one under a name nothing
can compute again. See "Per-run ephemeral consumer identity" in `docs/ARCHITECTURE.md`
for the mechanism. What that does and does not guarantee, stated in full because the
first statement is not usable without the rest:

1. **The guarantee is conditional on a same-server-run retry** — the startup race (the
   listener opens before `Start` initializes the manager, so a CONNECT can drive
   initialization and a failed attempt is retried until one succeeds or `Start`'s own
   failure tears the server down), a direct caller, or any future retry path. There,
   cardinality stays at **at most one** consumer per (server run, account, purpose)
   whatever the attempt count, delivered by two different protocols: the observer proves
   the name ABSENT before creating it, and the watch ADOPTS its own config-identical
   consumer. It is not a claim that every previous stray is deleted — the watch's is
   deliberately adopted, not removed.
2. **A cleanly failed start gets prompt best-effort rollback**, and only for the
   consumers that attempt CONFIRMABLY created. That rollback is best-effort, not part of
   the guarantee: its own delete can be lost and nothing retries it. Nor is a failed
   `Start` always the last attempt of its run: the listener opens first, so a CONNECT can
   be queued on the manager mutex while the eager initialization fails. Such an attempt
   observes the startup cancellation the refusing attempt closed before it released the
   mutex, and
   `getOrCreateMQTTAccountSessionManager` refuses to CREATE a manager once the server is
   marked not-running, which closes that path for every CONNECT that reaches it after
   `BeginShutdown`; a CONNECT attempt that had already finished every request before the
   cancellation closed completes a SUCCESSFUL initialization, and the success path has no
   rollback, so its two consumers wait out `InactiveThreshold`. That window is stated
   rather than closed with a second mechanism, because its cost is exactly the five
   minutes statement 3 already governs.
3. **`InactiveThreshold` (five minutes) still governs everything else** — a consumer
   stranded by a crash, by a replacement, by a lost rollback delete, by an ambiguous
   create that no same-run retry reconciles, or by the **normal shutdown of a
   successfully started broker** (no rollback runs on the success path). No live broker
   can prove another identity's process is dead, and asking one to judge would
   reimplement `InactiveThreshold` inside the broker.
4. **Across rapid process restarts, cardinality is bounded by restart rate × inactivity
   window**, not by one consumer per purpose globally: each run draws a new identity,
   which is what keeps two live brokers from sharing a consumer.
5. **A name collision is a stated residual, not a mechanised one.** Identity rests on
   the run's own nuid draw. Under a collision the two runs also collide their delivery
   subjects; the watch's create is refused (its owner nonce differs), while the
   observer's unconditional pre-create delete would remove the other broker's live
   observer. The consequences are not one endpoint: the replacement observer may
   temporarily feed both brokers, a later rollback may remove it, and either broker's
   next initialization re-derives the same name. Guarding this would need a
   read-before-delete that still could not condition the delete against a collision
   arriving after the read.

### A duplicate plain filter that downgrades then upgrades keeps its consumer

One SUBSCRIBE packet may carry the same plain topic filter twice, first at QoS 0 and then
at QoS > 0. MQTT 5.0 3.8.4 makes that a sequence of subscriptions answered by one SUBACK
[MQTT-3.8.4-4], with the later entry replacing the earlier [MQTT-3.8.4-3], and this broker
already declares duplicate-filter SUBSCRIBE a supported packet (the retained-frame transfer
above). What it does now is end that packet coherently.

**Closed.** The deferred QoS 0 teardown is REVOKED by the later occurrence: the consumer
survives, the record names it, the delivery subscription reopens under the last
occurrence's terms, and the verdicts the staging recorded on transmitted registers are
withdrawn durably in the packet's own write. (Where the downgrade is eligible to become
a drain instead, its staging records no such verdict in the first place, so a revocation
has none to withdraw — see "A QoS 0 re-SUBSCRIBE drains rather than destroys".) Both
halves of a multi-level wildcard are covered. Where delivery readiness cannot be
established the filter is REFUSED `0x80` and the downgrade stands, because granting a
QoS the broker cannot serve is the defect, not a lesser form of it.

**Not claimed: atomicity across duplicate occurrences of one filter in a packet.** The
earlier occurrence's raw subscription is still displaced by the later one's `processSub`,
and a per-filter failure of the later occurrence still leaves the earlier occurrence's
membership standing — the revocation re-stages the downgrade so the *consumer* stays
coherent with the record in that case, but the packet is not transactional across
occurrences.

**A revived consumer's deliveries skipped while the barrier was down are not flagged
`DUP=1` on their first transmission**
([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)): the flag follows
the durable per-identifier send-intent fact at its single derivation site, and no
second, weaker marker is added here.

**A revived consumer's skipped deliveries are NOT NAKed, so each waits out `AckWait`
before it is re-offered — and can be overtaken while it waits.** Stated separately from the
DUP entry because
**[issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76) does not
close it**: [issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)
restores the flag, not the prompt
re-offer. The mechanism is this item's own — the closed arm records nothing, and the
revocation calls no `deferredNaksLocked`, so there is nothing to NAK.

- **Overtaking is real.** Skip A while the barrier is down, revive, publish B: with
  capacity available B reaches the client before A. That is the ordering gap already
  recorded above ("Ordering across a redelivery is not preserved — the same residual any
  AckWait or NAK redelivery carries"), reached by a new route.
- **The delay is not confined to the skipped set.** At `MaxAckPending` the unacknowledged
  skipped messages hold up later messages that never reached the callback at all.
- **Saturation is neither loss nor deadlock**, because the pinned JetStream processes
  eligible redeliveries *before* its pending-cap check. That is an upstream property, cited
  under "JetStream behaviors this design depends on" rather than re-proven here.
- **Delivery is preserved subject to ordinary expiry**, not unconditionally: stream and
  message TTL apply to a message waiting out `AckWait` exactly as to any other.

**A pre-existing staging residual, unwidened.** For a packet like
`[{foo,0}, {$share/g/bar,1}, {foo,1}]` the shared filter's early membership persist
serializes a record MID-LOOP, and that record carries occurrence 1's void verdict on a
TRANSMITTED register beside a still-pre-packet plain membership. A crash in that window
leaves a record saying a delivery the client is holding was never transmitted, which
licenses re-minting its identifier. The broker does not close it — closing it would mean
either withholding the early save's `VoidedRegs`, which the revision-stamping design
deliberately does not do, or making the staging conditional on no later occurrence
existing, which cannot be done without failing the earlier occurrences too. What the
revocation does change is the SUCCESS path, where the packet's own save now withdraws the
verdict rather than leaving it to the next resume. The window is asserted in both
directions, so a future change cannot widen it unnoticed.

### A possibly-transmitted PUBLISH without a deliverable source holds its identifier

[issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100). If a QoS 1
or QoS 2 PUBLISH remains nonterminal after its action drains, and its
source can no longer be delivered, the broker retains its durable slot, packet identifier
and Receive Maximum capacity. Any outstanding drain release request and dependent claim
remain durable; their dependent acknowledgement and drain retirement are withheld. A valid
identity-bound acknowledgement can advance the exchange; otherwise confirmed generation
discard ends the hold. Reconnect alone does not guarantee progress.

The hold itself is the shape the oversize-refusal cost above already reserves; the drain
release request and the claim held with it are added to it, and the withheld
acknowledgement is what keeps the two consistent across a crash.

**A SUBSCRIBE rollback reaches this shape too.** A delivery whose send section is open on
a consumer that a SUBSCRIBE packet created, while that packet's final save fails DEFINITELY
and the packet rolls back, records its intent and so is possibly attempted even when its
write meets the connection the rollback closed. The rolled-back membership installs no
delivery subscription, so nothing re-offers the source: on a Clean Session 0 reconnect the
PUBLISH is not retransmitted ([MQTT-4.4.0-1]), and the exchange stays at Publish with its
identifier. The consumer is decided `rolled-back` and the retirement owner withholds its
deletion while the exchange holds it, so the consumer stays too (observed for 45 s; no
cleanup bound is claimed). It takes a store failure on that save while a delivery on a
consumer the same packet created is mid-send. An admitted delivery whose section never
opened is not in this population: it is proven unsent, and the next accepted resume
withdraws it and the consumer is retired and deleted.
The request's settlement is attempted at every resume, not only on a source delivery, so
what remains held is a register whose release is genuinely refused rather than one nothing
is trying to release.

A supported `publish` retirement carrying contradictory cancellation evidence stays
reserved on the same terms. **`Retired`, or source completion, is never promoted to
terminal authority merely to end that hold**: retirement is backed by the client's own
PUBREC, so the transmission provably happened, and freeing the identifier would be exactly
the premature release the whole item exists to prevent.

## Recovery reservation lifecycle (issue #113)

Tracked in [issue #113](https://github.com/nberlee/mqtt-nats-broker/issues/113).

A complete successful resume transfers absent recovery reservations to
identifier exclusion before removing their scheduling charge. Incomplete
evidence, conflicting identity, or an active send retains the reservation.
A local successful read alone does not authorize absence release.
