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
beside it. Every
residual below states what a broker running this code does, and a real limit is stated as
the scope of the mechanism that enforces it, not as a property of a fleet's version mix.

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
into scope; [issue #300](https://github.com/nberlee/mqtt-nats-broker/issues/300) gathers
the fallout. That implementation is to be replaced, not completed (`docs/ARCHITECTURE.md`,
"Decision: a shared QoS 2 delivery is elected and stored in one batch"); until the
replacement is built, the grant stays at QoS 1.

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
make mqtt-conformance   # builds the commit CI runs into bin/; needs rustup
# broker listening on :1883 (e.g. docker compose -f test/conformance/docker-compose.yml up)
bin/mqtt-conformance run -H 127.0.0.1 -p 1883 -v 3
bin/mqtt-conformance run -H 127.0.0.1 -p 1883 -v 5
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
baselined: it has not failed for this on CI's storage, and a baseline entry would hide a
regression there.

`test_subscribe_options` and `test_request_response` subscribe client b, wait for client
a's SUBACK instead of b's, and publish from client a at once. MQTT orders nothing across
two connections: a PUBLISH the broker reads before the SUBSCRIBE is not owed to client b,
and both tests have failed on CI for that. Our driver makes a wait for a SUBACK cover the
last SUBSCRIBE sent, so they check delivery to a subscription that exists.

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

- **Outbound flow control** (`test_flow_control1`): QoS 1/2 deliveries are capped at the
  client's Receive Maximum, and a delivery withheld at the cap is released promptly: a
  freed slot NAKs the oldest withheld delivery, so JetStream redelivers in milliseconds
  rather than after AckWait (default 30 s); session resume drains deferred deliveries the
  same way. Spec5 [4.9]. Limits:
  - Ordering is preserved on this path (ascending stream sequence, Spec5 §4.6), but not on
    the experimental affine shared-subscription path, where
    [issue #75](https://github.com/nberlee/mqtt-nats-broker/issues/75) records a parked
    same-topic ordering violation (see Known deviations).
  - The released redelivery is a first transmission (DUP=0, [MQTT-3.3.1-1]): the withheld
    message was never sent. A re-offer of a message already sent is never recorded as
    withheld, so it never takes a freed slot's NAK; the resume's replay resends it.
  - After a restart or failover a register-backed delivery (QoS 2, shared and retained
    QoS 1) is re-offered at once by a NAK of its recorded source reply
    (`docs/ARCHITECTURE.md`, "A restored register delivery is re-offered at once"); a
    shared one may go to another member. It waits for AckWait only when that NAK is lost
    or the consumer's acknowledgement floor has passed the recorded delivery; a retained
    one is replayed from its verified material.
  - A fast-path QoS 1 delivery restored from its checkpoint is replayed at once by any
    resume, on this broker or another, by a NAK of the acknowledgement subject rebuilt
    from its recorded delivery sequence (`docs/ARCHITECTURE.md`, "The QoS 1 fast path",
    Restore). It waits for AckWait only when no sequence was recorded, when the NAK is
    lost, or on a server that stops honouring the v1 acknowledgement layout.
  - A withheld source already past its exchange (acknowledged, being disposed of, or past
    PUBREC) can still take one NAK, whose re-offer goes to that exchange's owner and
    transmits nothing
    ([issue #162](https://github.com/nberlee/mqtt-nats-broker/issues/162)).
- **Zero-payload JetStream ack/management delivery**: the JSA transport's payload-trim
  guard in `processInboundClientMsg` (`internal/mqtt/shim_engine.go`) applies to
  zero-length payloads too, so a bare JetStream ack or a `$JS.API.CONSUMER.DELETE` is
  published without a trailing `"\r\n"`, which nats-server's `processAck` would silently
  ignore (the ack-pending slot never freed). Affects every `jsa.sendAck` /
  `jsa.sendMsg(subj, nil)` call site.
- **Deliver-subject interest flushed before SUBACK**: a QoS 1/2 subscription's consumer is
  created before SUBACK and the post-Subscribe `Flush` in `processSub` covers the
  `$MQTT.sub.<nuid>` deliver subject, so SUBACK implies the subscription is deliverable
  (see [Reserved `$MQTT.>` namespace](ARCHITECTURE.md#reserved-mqtt-namespace)). Test:
  `TestV5SubscribeThenImmediatePublish`.
- **QoS 1/2 publishes wait out in-flight SUBSCRIBEs** (`test_request_response`,
  `test_subscribe_options`): with interest-based retention a message stored before a new
  subscription's consumer exists is discarded by the stream, permanently lost to it. So
  each SUBSCRIBE holds an entry in a per-account barrier (`mqttSubsBarrier`,
  `internal/mqtt/sess_manager.go`), and the single QoS 1/2 store site waits out every
  SUBSCRIBE in flight when it samples the barrier. A SUBSCRIBE entering after the sample
  is not waited for and may miss that message. Uncontended, the barrier is one mutex
  check; no elapsed-time bound is claimed: a wait lasts as long as the slowest sampled
  SUBSCRIBE's JetStream work. Test: `TestV5SubsBarrierHoldsAPublishUntilInterestExists`.
- **Payload Format Indicator** (`test_payload_format`): a v5 PUBLISH/Will that declares
  PFI=1 but carries non-UTF-8 bytes is rejected: PUBACK/PUBREC reason **0x99** (QoS 1/2),
  DISCONNECT 0x99 (QoS 0), CONNACK 0x99 (Will).
- **QoS2 hold purge on session discard** (`test_payload_format`,
  `test_publication_expiry`): a force-disconnected session (e.g. `myclientid`,
  disconnected with reason 147 in `test_flow_control2`) must not leave `$MQTT_qos2in` hold
  entries for a later session to collide with. `sess.clear()`, the funnel for every
  session discard, arbitrates each of the retiring incarnation's generation-scoped hold
  subjects and purges only where it wins the release claim (see "Inbound QoS 2 PUBREL is
  at-least-once across the unresolved move interval"). Test:
  `TestSessionClearPurgesQoS2Hold`.
- **Reconnect after a discard of many held QoS 2 exchanges** (`test_keepalive` after
  `test_flow_control2`, and every test's `cleanup()` CONNECT): a Clean Start CONNECT no
  longer waits for the closing predecessor's teardown; the close of a session that ends
  at close (Session Expiry 0) releases the client-ID gate once its retirement is durably
  owned, and the rest runs after the successor's
  CONNACK ([issue #155](https://github.com/nberlee/mqtt-nats-broker/issues/155);
  ARCHITECTURE "A clean close releases the client-ID gate once its retirement is durably
  owned"). **What remains:** the successor still waits for that durable prefix (a handful
  of JetStream writes, plus a finite or never-expiring predecessor's close bookkeeping),
  bounded by the CONNECT's ownership deadline; past it a v5 client gets CONNACK 0x89 with
  the Reason String "session is still completing the previous connection's teardown" and a
  3.1.1 client is closed. A client whose own CONNACK timeout is shorter than that prefix
  on its storage still times out.
- **Retained replay after acknowledged retained QoS 1** (`test_subscribe_options` and the
  CONNACK timeouts it cascaded into): a retained PUBACK installs no source owner and
  cannot stall the session's retained replay (ARCHITECTURE "Retained delivery through the
  manifest ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7c)").
  No residual.
- **Server Keep Alive** (`test_server_keep_alive`): configurable cap via
  `MQTTNB_KEEPALIVE_MAX` / `-keepalive-max` (0 = no override), advertised in
  CONNACK. The conformance environment sets it to 60.
- **Subscribe failure** (`test_subscribe_failure`): with auth passthrough, a NATS
  subscribe-permission denial (a post-`Flush` `LastError` differing from a pre-SUB
  baseline and being a permission violation) is returned as SUBACK **0x80**. The check can
  misjudge in both directions; see "The SUBACK of a SUBSCRIBE can misstate NATS's verdict"
  below. The conformance NATS config (`test/conformance/nats.conf`) denies the `mqtt` user
  subscribe on `test.nosubscribe`. The SUBACK Reason String is kept concise because the
  interop client mis-parses multi-byte property-length varints.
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

A deviation that has a GitHub issue names it.

### Enumeration completeness (issue #110) — UPSTREAM DEFECT, filed as nats-server#8632

**This is a defect in the data layer, not in this broker, and the broker does not
compensate for it** (boundary ruling of 2026-09-21, `docs/known-upstream-issues.md`).
It is filed as
[nats-io/nats-server#8632](https://github.com/nats-io/nats-server/issues/8632) with a
real-server reproduction, and closes when upstream corrects it and the pin moves;
[issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110) stays unchecked
until then.

**What is true of this broker today.** No enumeration has authoritative evidence that it
reached the end, and several turn a failed store read into a positive claim of absence:
the pinned server maps every `LoadMsg`/`LoadNextMsg`/`LoadLastMsg` error to "no message";
a record failing its deferred checksum is silently skipped by `firstMatching` /
`firstMatchingMulti`, which return a later record (reproduced against the pinned v2.15.4
on 2026-12-16); and a `STREAM.INFO` horizon samples `State` and `Cluster.Leader`
independently, so it can return a lagging follower's state under the new leader's name.
Refusing a leaderless answer does not close that, and comparing two unchanged tails does
not either.

**What that exposes.** Destructive reconciliation can act on a short reference set; a
shared-cleanup classifier can reach a deletion verdict from a truncated walk; a paged
collector can skip coverage; a Will can be published despite a qualifying acceptance the
scan never visited; and a present but unreadable source message can be reported gone.
`docs/known-upstream-issues.md` carries the evidence and a **frozen census** (at
`6c85279`) of every load path and response classifier in `internal/mqtt`: a preserved
record of which decisions rest on the server's answer, not a repair audit and **not a
closed set** (`mqttClassifyMsgGetResponse` is named as one function, not by its callers).
The supported suffix enumerations it reaches since the
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) cutover are named in
"The storage this design keeps in `$MQTT.inflight.`"
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) section).

**What a correction must supply.** A read contract in which an unreadable candidate cannot
silently disappear from a successful enumeration while genuine exhaustion stays
distinguishable; no mechanism is built on evidence that is not authoritative. **No
client-side protocol satisfying that has been established under the
present constraints, and universal client-side impossibility is NOT claimed**: two
narrower error-reporting paths are recorded in
[issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110), neither yet an
approved primitive.

**[issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111)** covers
the same root cause for per-subject point reads, and
**[issue #109](https://github.com/nberlee/mqtt-nats-broker/issues/109)**
([issue #300](https://github.com/nberlee/mqtt-nats-broker/issues/300), affine-only) the
separate admission-closure premise. Neither absorbs this one.

### Per-subject absence (#111) — NOT A BROKER DEFECT, tracked in `docs/known-upstream-issues.md`

Tracked in [issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111).

**The behaviour gap stands, and it is the data layer's.** A failed per-subject store read
still arrives as a 404 and is classified ABSENT, so release, ownership, teardown and
retained-index decisions rest on the server's answer. By the boundary ruling of 2026-09-21
the broker takes "no message" at its word: the conflation is the server's defect (the same
root as [issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110) and
[issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112)), and its correction
closes this. No broker-side repair is planned and no enumeration of the affected decisions
is maintained. The
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) operations that read
it (the CONNECT ownership reads and the record loads) are named in "The storage this
design keeps in `$MQTT.inflight.`"
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) section), beside the
[issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112) create-only writes.

The shared-group ACQUIRE settlement inherits this. Against a healthy store a join's
settlement loop (`abortSharedAcquisition`) always resolves within its budget; only when
the ledger reads stay indeterminate, or the fence writes ambiguous, through the whole
budget does an acquire whose J1 landed unconfirmed fail the SUBACK closed and leave a
listed acquisition with no release verdict. A still-connected session does not reconcile
it; the next teardown seals the ledger and releases everything listed. Until then the
entry counts as a holder and defers the incarnation's last-holder retirement. This is a
fail-closed consequence of the upstream store defect class and closes with the same
upstream correction.

### Outbound obligations across retirement (issue #107) - integrated and accepted

**Status: integrated, and accepted with
[issue #108](https://github.com/nberlee/mqtt-nats-broker/issues/108) on
2026-10-08 by the integrated gate.** What follows is current behaviour. Labels such as
row 5, 7a-7f and 8a-8c name units of
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)'s cutover plan; the
mechanism (record classes, transitions, admission, output acquisition, resume, source
consumer arbitration, discard recovery, release fence, tenures, the ownership deadline,
closure certificates) is "The outbound obligation authority" in `docs/ARCHITECTURE.md`.
Since [issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133) an acceptance
and a teardown are each one atomic batch ("Lifecycles and generations"). Ordinary QoS 2
and shared-group QoS 1 (7a) deliveries admit through the authority (since format 3 an
ordinary QoS 1 delivery takes the fast path and has no register); the
experimental affine route alone still uses the
pre-[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) writer
([issue #300](https://github.com/nberlee/mqtt-nats-broker/issues/300)).

An obligation admitted in a live generation keeps its durable representation and
completion route across a teardown: every teardown route either cleans up under a licence
(a committed discarding closure, a ledger sealed under one, or admission proven fenced
with an absent or empty ledger) or withholds, leaving the record marked for an adopter
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7d, 7e, 8a, 8b;
`docs/ARCHITECTURE.md`, "One tenure and one closing driver"), and a resume that preserves
the generation restores its obligations (7b, 7f, 8c). Witnessed with real clients and a
peer winning retirement in `internal/mqtt/outbound_peer_witness_e2e_test.go`.

**A durable closure certificate is one attempt, and its absence is never a
licence ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)
8c).** A connection that attempted an acquisition writes its certificate once, off the
certifier's path; a failed or lost write is logged and not retried, and a certificate that
never stood, vanished or cannot be read leaves every token of that connection standing
(the abandoned-action residual below). Certificates are kept until their generation
retires, one per acquiring connection, so storage grows with the generation's history of
acquiring connections. Every resume lists its generation's certificates (one request); a
non-empty complete listing adds a register enumeration and, per token-carrying register,
an action read, a certificate read and a bounded clearance attempt. A truncated listing
clears nothing (the tokens stand until a later resume or acquisition meets them). A
standing PUBREL token is met again only by the next resume (a
mid-session PUBREL redelivery does not clear one). A graceful shutdown joins every
certificate write claimed before the last step of its Phase 3b; one claimed after that
join is attempted unjoined and is usually lost, as at a crash.

**A discard whose authority read cannot be answered claims nothing.** The discard is
refused at its boundary before it resets the object (`errMQTTClearRefusedBeforeClaim`,
[issue #238](https://github.com/nberlee/mqtt-nats-broker/issues/238)): the record stays
unmarked, the generation current, nothing is deleted, and the caller decides again (a
deferred discard re-parks its action, an expiry restores the resident and retries). A
clean-start CONNECT refuses before anything is detached (the client retries).

**Every CONNECT pays for its acceptance.** The acceptance batch and the bind are two
authority writes on every accepted CONNECT's critical path, each with a lifecycle-scoped
outcome, plus one tenure read (`mintAcceptanceTenure`); a generation whose ledger stands
adds one installation in `$MQTT.shared.`. Storage and reclamation: "The storage this
design keeps in `$MQTT.inflight.`" below.

**A CONNECT outlasts this broker's background writers, not every contention.** The
acceptance and the bind each outlast every background authority attempt admitted before
their announcement, and every background writer of the client's authority yields to the
announcement per attempt
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)). Three contentions
are bounded rather than outlasted, and a CONNECT meeting them persistently is refused
(0x83, the client reconnects): one unapplied proposal refusing the acceptance's re-sends
(10164) for the create-retry allowance; an authority that moved after fork repair read its
consumers (bounded restore cycles); and a creation's registry-shard CAS contending with
other clients' lifecycle completions on that shard. Under sustained foreground load, the
background work (aborts, reclamation, anchor discharge, abandonment waits, and what waits
on them) is delayed.

**The ownership deadline caps the protocol's requests, not the whole CONNECT.** The budget
is anchored at
[issue #55](https://github.com/nberlee/mqtt-nats-broker/issues/55)'s stop; the restore,
the uncertain-record resolution and the incarnation retirement before it keep their own
bounds, so a CONNECT can overrun the budget by what those phases take.

**The PUBCOMP release blocker is closed; four limits of what closed it are stated.** A
PUBCOMP records the completion on exchange and slot in one batch, so a completed ordinary
QoS 2 exchange never reads "release owed" (`docs/ARCHITECTURE.md`, "The recovered
PUBREC"); the release conjunction (row 5) is delivered ("Capacity and identifier custody
belong to the exchange" below). Four stated residuals remain, each narrow and costly to
fix:

- **A PUBREL holder that dies without draining, with no usable persisted certificate for
  its connection,** leaves its exchange at terminal-pending-drain ("drain owed"), holding
  its identifier and (unless a historical abandonment fact keeps it released) its Receive
  Maximum charge; at Receive Maximum 1 that stops further QoS 1/2 delivery. Each resume
  attempts certificate-backed clearance (8c); a certificate never written, lost or
  unreadable, an incomplete listing, or a withheld or exhausted clearance leaves the hold
  until a later clearance succeeds or the generation is discarded.
- **An ordinary `pubrel_ready` slot whose canonical PUBREL vanished for a reason other
  than PUBCOMP** is re-materialised by a resume continuation (7b), which since 7f also
  recreates a PUBREL consumer verified absent under its standing LIVE ownership, with a
  LIVE, undecided resource and a stream whose inactivity limit cannot reap it
  (`docs/ARCHITECTURE.md`, "Resume restores
  from the inventory"). Residual: on an armed inactivity threshold, a stream limit, a
  spent or foreign name, a decided resource, an indeterminate read, or a resource lacking
  this exchange's canonical-pubrel edge, the continuation is WITHHELD and retries, holding
  the identifier and (absent an abandonment fact) the charge, so a Receive Maximum 1
  client receives nothing further meanwhile. The repair covers an ENROLLED continuation
  only: a successful rebind ends it, including one whose consumer is deleted after the new
  record was read back and before the rebind, so a later deletion of this broker-owned
  consumer is outside the supported configuration and repaired only at the next resume;
  the continuation is
  process-local, and a crash leaves the durable slot for the next resume. Recovery never
  completes such a slot: an absent record is no proof of a PUBCOMP.
- **A PUBREL already on the wire when the client's PUBCOMP is processed reaches it.** From
  the PUBCOMP's conversion a redelivered PUBREL is withheld ([MQTT-4.3.3]) until the
  completion is recorded and acknowledged; a write that entered before cannot be
  recalled, and the client's answering PUBCOMP settles nothing further.
- **The completion worker is process-local.** A crash loses its withheld acknowledgements
  and unsettled cleanups; the durable state carries on (an unconfirmed completion's PUBREL
  redelivers after the resume, or recovery finalizes the terminal slot if its batch
  landed; a recorded cleanup's terminal slot is finalized by the next
  recovery), so progress after a crash depends on the client reconnecting. A live action
  token it cannot see drain blocks it until that drain or a resume. Losing durable
  evidence, or dropping a still-authorized live worker's retries, is outside this
  residual.

**Capacity and identifier custody belong to the exchange
([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) row 5).**
An ordinary obligation's Receive Maximum charge and packet identifier are held by the
custody ledger until the EXCHANGE durably ends; a scheduling-map removal releases neither
(`docs/ARCHITECTURE.md`, "Capacity and identifier custody belong to the exchange"). An
unsent obligation is ended durably (`WithdrawnUnsent`) wherever its whole-exchange
evidence stands. Limits:

- **An ordinary exchange with no ending route holds its charge and identifier until the
  generation is discarded.** Since
  [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90) the gated door no
  longer destroys a register without the marker evidence: a cancellation or nonce verdict
  is not that evidence, and the door's no-marker and missing-exchange rows refuse. An
  unacknowledged exchange is held to discard only where nothing can take its
  acknowledgement: no acting entry, no AckRoute or HandBack binding
  ([issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99), "A late
  acknowledgement is bound before it arrives" in `docs/ARCHITECTURE.md`), and no resume
  restoring an acting entry (its register already gone, or one recovery keeps reserved).
  There the charge and identifier stay at `Publish`, and at
  Receive Maximum 1 the session delivers nothing further at QoS 1/2 until a Clean Start
  or expiry: [issue #108](https://github.com/nberlee/mqtt-nats-broker/issues/108)'s
  accepted cost, a lost message reported honestly rather than a second PUBLISH sent while
  the client may hold the first. **R-B stays a narrow residual:** a crash between
  receiving an acknowledgement and its durable advance leaves no evidence to complete
  from; recovery treats the exchange as possibly attempted and infers no completion.
- **Experimental session-affine deliveries are still counted from the maps**
  ([issue #300](https://github.com/nberlee/mqtt-nats-broker/issues/300)); their metadata
  removals still release their charge. Shared-group QoS 1 (7a) and retained QoS 1/2 (7c)
  deliveries are charged by the ledger like ordinary ones. An affine delivery whose
  cancellation meets an absent unsent marker is kept reserved but gets no AckRoute
  binding: its late acknowledgement is served only where the affine route's own path
  reaches it, otherwise the reservation is held until the generation is discarded.
- **A PUBACK frees the slot one authority round-trip later than before**: after the
  exchange's advance lands and the custody dispatcher (below) observes it; an
  indeterminate read is retried on the dispatcher's cadence.
- **A resume reads the generation's inventory before CONNACK.** A census that fails, or
  meets a duty entry below the ledger's high-water mark or an unreadable exchange,
  withholds new QoS 1/2 delivery (an incomplete census) and identifier allocation (either)
  until a re-observation settles it. Already-admitted deliveries are kept: a validated
  register of undecided lineage keeps its identifier under PROVISIONAL custody until
  resolved live (kept, redelivery reuses the identifier) or ended (removed, freed). An
  unreadable entry or exchange is an unsupported shape and is refused, not interpreted;
  if it never becomes readable, allocation is withheld until the generation is discarded.
  Two more shapes are refused the same way
  ([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)): an ordinary
  register with no exchange that is not a positively identified pending cancellation fence
  (with a complete census, recovery reserves its identifier, and no cancellation bit
  exempts it), and a register whose `cancel_origin` is missing while `Cancelled`, unknown,
  or present while not `Cancelled`, or a `pending-create` body outside the sparse fence
  form (fails decode). Development
  stores with cancellations written before `cancel_origin` existed reserve those
  registers; recreating the streams is the remedy, and nothing migrates them.
- **A live generation's history is retired behind a floor; what it does not reclaim
  ([issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114),
  RESIDUAL).** A live generation retires its finished exchange duties behind a proven
  contiguous floor (`docs/ARCHITECTURE.md`, "The inventory floor"): resume, custody
  census, identifier-exclusivity checks and the shared release fence read `[Lo, Hi]`, and
  reclaimed positions' exchange and duty records are deleted. What remains:
  - **A serving generation's outcomes are reclaimed by the run that wrote them, and only
    by it** ([issue #192](https://github.com/nberlee/mqtt-nats-broker/issues/192)). A
    run ending without graceful shutdown leaves up to 4096 receipts per client and
    generation per such run, reclaimed only by the generation's purge; across many
    unclean exits of one long-lived generation this is unbounded until a Clean Start or
    session expiry. A
    corrupt or contradictory receipt decides nothing and keeps its batch (up to 256) and
    its share of the budget until the purge. A
    generation whose budget is spent has fresh source deliveries withheld an AckWait at a
    time until settled batches are purged; a retained replay admission refused there is
    retried and, once attempts are spent, the snapshot is SKIPPED (the retained loss
    disposition stated under the retained replay).
  - **The rest of a serving generation's records still wait for its retirement**: every
    resource record, closure and certificate, and every lifecycle-scoped outcome (about
    four per reconnect of one lifecycle)
    ([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)).
  - **An obligation that never ends in a live generation is carried, not reclaimed**: a
    delivery abandoned on an ACL deny and never acknowledged, a shared delivery stuck at
    Publish after another member acknowledged its source, a transmitted delivery cancelled
    by a downgrade or refused drain
    ([issue #108](https://github.com/nberlee/mqtt-nats-broker/issues/108)'s accepted
    cost), and a completed QoS 1 obligation whose deleted register a store recovery
    REVIVED (MAXMSGSPER-REVIVAL in `docs/known-upstream-issues.md`; the floor carries its
    position, and the broker does not compensate). They stay until the generation is
    discarded, bounded by the identifier space; each floor pass rewrites them above it, at
    most half as many writes as positions reclaimed (a horizon runs only once it reclaims
    at least `max(32, 2 x relocations)`).
  - **The floor trails the history.** It advances only past provably finished positions,
    per broker, a few dozen positions per dispatcher unit once the span exceeds 256, on an
    ending, a resident ledger read or a 30-second re-arm, yielding to foreground work; an
    unreadable position stops it. `[Lo, Hi]` is outstanding work plus up to a few hundred
    finished positions plus what is carried, and resume latency grows with that.
  - **A discarded generation's exchanges and duties stay** (the 7d residual below): the
    floor moves only in an OPEN ledger; a seal freezes it, though deletions already
    authorized below it finish before the recovery root retires.
  - **The ended-lineage veto keeps one string per ended lineage** whose register or
    projection stood at the last floor run, until the next ending or resident ledger read.
  - **A delivery admission outlasts the admitted background attempts on an empty
    identifier, and only there
    ([issue #116](https://github.com/nberlee/mqtt-nats-broker/issues/116)).** The
    admission ladder is a foreground operation; its budget is one more than the client's
    registered background actors (never fewer than six), re-attempts spaced by the
    contention wait. Its own classification or cleanup of an OCCUPIED identifier spends
    attempts, and not covered at all are another broker, the adopted teardown's
    completion, unadmitted same-client writes, contending foreground operations of the
    same client, and store failures. Nothing is stranded or doubled (a maybe-landed
    attempt installs admission continuity; a never-landed one is deferred and its source
    NAKed, at AckWait at the latest); the cost is latency with no finite bound under
    repeated contention, plus per-attempt settlement records (up to the derived attempt
    budget per single-delivery ladder or batch segment, plus extension attempts while
    every loss remains stale and the delivery lifecycle remains live; each later segment
    or fallback ladder starts a fresh budget).
  - **The converted foreground authority loops outlast the admitted background attempts,
    and only them.** The cancellation's withdrawal or cancellation tombstone, the
    recovered PUBREC, the
    PUBREL acquisition and redispatch, and the PUBCOMP terminalization take one attempt
    more than the registered background actors (never fewer than six). Others (other
    brokers, the adopted teardown, unadmitted writes, same-client foreground operations,
    store failures, the loop's own classification or cleanup) can still exhaust them, at
    the old cost: the cancellation holds its unit and identifier until a later resume
    (stalling Receive Maximum 1), and a never-landed exhaustion records no owed
    withdrawal; route B's recovered PUBREC quarantines the slot and marks the identifier
    space incomplete, so nothing new is allocated session-wide until a later resume
    completes, and the drain resume skips that drain; the PUBREL callback waits out
    AckWait and the PUBREC handler's retained PUBREL goes to the continuation; the PUBCOMP
    goes to the completion worker after 2 s, holding the unit, the terminal reservation
    and the canonical PUBREL acknowledgement. Nothing is lost or doubled; the cost is at
    most six attempts and five 10-25 ms waits per call (eighteen and fifteen on the PUBREL
    callback path) and up to six ABORTED outcomes per cancellation. A caller that admits
    each attempt (exclusion reclaim, the retained withdrawal, the retained continuation)
    is background and keeps the three-attempt budget, unannounced. Classification:
    `bounded_reattempt_census_test.go`.
  - **The send-section acquisition outlasts the admitted background attempts, and only
    them** (the retained driver's own stays background): its budget is one attempt more
    than the client's registered background actors (never fewer than six). Unadmitted
    background writes, same-session foreground contention, another broker, the adopted
    teardown and the custody dispatcher's other units can still exhaust it; it then
    re-offers at AckWait: latency, not loss.
  - **The acknowledgement's terminal release has the same bound.** A PUBACK's or refused
    PUBREC's `publish -> publish_terminal` advance re-runs from a fresh read up to that
    budget; when the excluded writers exhaust it, the continuation finishes it at
    `mqttActionReconcileDelay`: latency, not loss.
  - **The reclamation proof reads absences as facts** (the register no longer names the
    lineage; no duty inside the floor names an absent exchange). A failed read answered
    as "no message" (upstream
    [issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111), upstream) is
    believed here too; the broker does not compensate.
- **The custody dispatcher reconciles without traffic, within stated limits
  ([issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99)).** It runs
  bounded units (at most eight per iteration, round-robin, each re-checking its captured
  generation, epoch and ledger), backing off from 100 ms to `max(100 ms, min(5 s,
  AckWait/4))` with jitter; the O(H) census runs at most once per cap interval. No unit
  has a fixed request ceiling (an admission-settlement unit's cost grows with its
  unsettled attempts), and nothing bounds a pass's total cost, time to completion or
  retries until convergence; request counts observed in tests are measurements, not
  bounds. It adds to existing owners one marker read per write-boundary evaluation that
  must refute a cancellation, at most one `intendPubRelSlot` per resolver attempt, the
  admission classifier's moved marker probe, and the exclusion-reclaim pending-fence
  step (at most six requests, within that pass's 64-request budget). While JetStream
  cannot answer it keeps backing off and releases nothing. It never reads or clears
  `piSpaceIncomplete`.
- **An admission that may have landed withholds its source rather than doubling it
  ([issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99) WP5).** An
  admission-continuity record makes `trackPublish` refuse that source delivery's offers
  while the dispatcher decides it: settle, retire on an exchange owing no further
  delivery, NAK the source when nothing landed, or withdraw a landed never-sent obligation
  under the admitting connection's licence (a successor's boundary refuses it, and the
  successor's recovery decides) and then NAK (re-offered and admitted once). Across a cold
  peer resume the record dies with its broker and the peer's recovery decides by the
  source: it withdraws the obligation over a gone source and restores and continues it
  over a live one ([issue #151](https://github.com/nberlee/mqtt-nats-broker/issues/151)).
  **Residual:** for any other state of that first admission (possibly attempted, past
  PUBREC, an action token, unreadable) the refusal STANDS: the source's offers are
  withheld (never delivered twice) while the record retries at its backoff, until a
  resume restores this allocation's own entry or the generation is dropped (discard or
  clean start). Only ordinary and shared admissions install one; retained and affine do
  not ([issue #300](https://github.com/nberlee/mqtt-nats-broker/issues/300)).
- **A restored delivery denied on resume is abandoned, not retransmitted, and its
  identifier remains held until valid protocol completion and cleanup or generation
  discard.** Abandoning the retransmission §4.4 would require is a deviation; the
  abandonment is durable and the IDENTIFIER held (§4.3), while the Receive Maximum charge
  is released (Spec5 §4.9). While the abandonment cannot be made durable (a send section
  open, the connection having acquired the delivery, an unresolved write) the source is
  left unacknowledged; installed authorized owners retry without a re-offer.
- **A restored delivery already claimed by an UNSUBSCRIBE or QoS 0 downgrade drain is NOT
  abandoned**: terminal denial keeps the drain's disposal and source acknowledgement and
  writes no abandonment. Since
  [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90) a POSSIBLY ATTEMPTED
  entry gets an AckRoute binding and keeps its register, so a late PUBACK/PUBREC completes
  it. With no acknowledgement, or no possible-attempt evidence, the exchange stays at
  `Publish` holding its charge and identifier (across same-generation recovery) until
  generation discard; at Receive Maximum 1 this can stop all QoS 1/2 delivery until Clean
  Start or expiry. An explicitly deferred
  [issue #108](https://github.com/nberlee/mqtt-nats-broker/issues/108) limitation; this
  population gets no durable abandonment suppression. The drain's own claim and finalizer
  are unchanged, and nothing here completes the drain claim.
- **A non-abandoned `*PendingDrain` exchange whose PUBREL holder died holds its
  charge** until a certificate-backed settlement (8c: a usable certificate clears the
  token and completes a `pubrel_terminal` drain to Terminal, `op-certified-drain`,
  releasing the charge and the identifier) or a generation
  discard; without one it is the PUBREL-holder residual above. A historical abandonment
  fact keeps the charge released, but not the identifier or the live output hold.

With stable serving authority and eventually successful operations, installed disposal and
cleanup owners converge without incidental traffic while their required actions remain
authorized, including cleanup of durably established abandonment.

A failed or incomplete recovery, cold or same-object (including one that displaced the
tenure of an installed but unlanded disposal), may remain fail-closed until a later
successful resume; returning storage alone does not guarantee progress. The durable
obligation is preserved; a retained old-tenure disposal keeps its evidence but cannot
submit its denial under successor authority. The next successful synchronous recovery
reconstructs and routes it under its own tenure before activation; thereafter owned
disposal and cleanup converge under the stated progress assumptions.

While recovery-dependent disposition remains unresolved, the affected source is not
acknowledged, transmitted or made actionable as a drain claim; its identifier is not
reused, and required custody and suppression evidence is not destroyed. This residual does
not excuse a lost installed obligation, dropped retry after admission failure, unsafe
acknowledgement handling, suppression loss, or failure of an otherwise authorized owner to
retry.

P-12 f6 remains an accepted residual, not fixed or refuted: the original no-reconnect
requirement remains unmet.

"Source acknowledged" refers to JetStream source settlement; valid identity-bound MQTT
ACKs retain their meaning. Local abandonment alone does not release the identifier; later
valid protocol completion can, subject to source and output holds. The drain-owned
limitation and retransmission deviation above remain.

An unpersisted successful PUBREC is not reconstructible from an abandoned pair after
process loss. Live admission-refused work remains owed and must be retained. ACK-first
terminal/rejected cleanup retains durable source identity and suppression until confirmed
source settlement even when abandonment never landed; successful recovery reconstructs it
without inventing abandonment or requiring source redelivery.

**What the output boundary does not cover.**

- **Experimental affine QoS 2 output** (PUBLISH and PUBREL) is still acquired by the slot
  machine's standalone register CAS, writes no action record and is written raw
  ([issue #300](https://github.com/nberlee/mqtt-nats-broker/issues/300)). This is a
  boundary of the experiment, not an alpha residual: neither repaired nor accepted for
  supported traffic.
- **Abandonment evidence is process-local (accepted residual).** An ordinary acquisition
  given up before it wrote is recorded ABANDONED only on its connection; it neither ends
  the durable token nor is cross-process evidence. A persisted certificate
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 8c) or the
  generation's discard governs the remaining hold. Distinct from the durable
  `DeliveryAbandoned` fact.

**A shared delivery another member consumed while its member was away stays charged
(pre-existing).** A persistent member that disconnects with a transmitted, unacknowledged
shared QoS 1 delivery keeps its exchange, identifier and source mapping and, on resume,
gets the group's redelivery retransmitted under the same identifier with DUP set. But the
group may redeliver the source to another member instead (Spec5 4.8.2); once that member
acknowledges it, this member's exchange is never resent, stays at Publish, and holds one
Receive Maximum charge and its identifier until the generation is discarded. Independent
replay of a consumed group message is not provided; complete reconnect conformance for
shared deliveries is not claimed.

**The release fence makes that stuck exchange hold its group too (7e, stated cost).** An
acquisition is released only when no exchange naming it is at Publish, because that
exchange's only retransmission is the group consumer's re-offer of the source, and the
fence cannot tell the stuck exchange from a live one without an absence read. So any
release of
that acquisition is WITHHELD for the rest of the generation: the group incarnation stays
held and its interest-retained backlog keeps accumulating until the generation is
discarded. Each re-attempt of the withheld release also advances the session's outbound
authority once, costing a concurrent authority operation one compare-and-swap re-read.

**Shared QoS 0 output can overlap a later hand-back (accepted).** An existing HandBack
binding or unresolved disposal prevents output and positive source acknowledgement, but
the check does not reserve the source, so a QoS 0 PUBLISH may be emitted even though
HandBack is installed before its source-ACK submission. If HandBack is still held at
submission the ACK gate NAKs instead of acknowledging (as it does on an unresolved
disposal), and the source stays eligible for group redelivery, so recipients, including
another member, may see duplicate application messages. This is not an at-least-once
guarantee for QoS 0, no duplicate-count or timing bound is claimed, and it never
authorizes a denied offer or a positive acknowledgement while HandBack is held.

**An accepted residual: ordinary QoS 1/2 acknowledgement-cleanup latency.** Terminal
cleanup runs `opAdvanceExchangeAck` and THEN deletes the register, one authority
round-trip more than the
pre-[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) path. A packet
identifier re-allocated inside that interval finds the terminal register still there and
is withheld to its source consumer's AckWait redelivery (default 30 s). The slot-only path
has the same window; this widens it by one round-trip. Closing it needs a
carrier/settlement design of its own, and the delay is accepted as a stated residual
rather than owed work: the window needs an identifier re-allocated within one authority
round-trip, and no frequency bound is claimed.

**The recovery pass.** A closing transition allocates a REACHABLE RECOVERY ROOT in the
batch that writes the closure, so a closed generation is discoverable by construction; an
account-manager pass walks the directory on the periodic sweep's cadence within a budget
of work units and executes the affine cleanup family (`docs/ARCHITECTURE.md`). The
account-wide readiness walk is outside that budget, capped at one attempt per pass and
interruptible between records, so shutdown waits for one bounded unit. **A latency
residual is stated and accepted here**: any sustained movement of the assignment stream
(one write per verification interval suffices) postpones readiness indefinitely, delaying
physical cleanup and retaining recovery state; no MQTT client observes an error. The bound
covers the pass's charged walk only (the uncharged callers keep their behaviour); the
pre-existing unbounded orphan scan on the same
goroutine means this does NOT establish that the maintenance goroutine cannot hang.

A SECOND and more serious dependency is stated rather than accepted as a residual: the
walk's completeness proof assumes the closed generation admits no fresh undiscarded claim,
and `beginQ2AffOp` can still install one after the final verification read. It is NOT
admissible as a residual: neither harmlessness nor a redistribution witness has been
established. It is open work,
[issue #109](https://github.com/nberlee/mqtt-nats-broker/issues/109) under
[issue #300](https://github.com/nberlee/mqtt-nats-broker/issues/300), which makes the
recovery pass a NON-SHIPPING CHECKPOINT whose readiness claim is conditional on that
fence. Independently the walk has no authoritative completeness evidence
([issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110), upstream
nats-server#8632, `docs/known-upstream-issues.md`), and withholds on a "no message"
response rather than reading it as an end. That defect is not a residual or blocker this
repository carries and not an alpha prerequisite, but it is NOT confined to this affine
walk ("The storage this design keeps in `$MQTT.inflight.`" names the supported
enumerations). For this walk, what is demonstrated is execution over the exercised fixture
populations, not affine recovery.

A generation whose duties are all terminal is retired: its completion certificate is
written and confirmed first, and only then is its root deleted. The release gate asks
whether the generation is REACHABLE (a root at its closure's address, inside its shard's
high-water), not whether its sweep is unfinished.

**What is transferred, and what is not.** Cleanup ownership is per TARGET, selected by the
closure's discard disposition: a DISCARDING closure transfers its affine QoS 2 consumer's
deletion to the recovery pass; a preserving closure leaves it the teardown's. SHARED group
durables are the shared-group lifecycle's (`docs/ARCHITECTURE.md`, "A group durable is
held by arbitration, not counted by a scan").

**Shared release is delivered by that lifecycle rather than by this recovery pass, and
full P3 is not met.** The crash-left half of a shared release is recovered by the adopted
teardown (seal, release, gate) and by the orphan sweep's verdict and retirement passes,
from records they read, never from an enumeration's exhaustion. The affine recovery
EXECUTOR is demonstrated only CONDITIONALLY: on
an admission closure accounting for every previously admitted producer
([issue #109](https://github.com/nberlee/mqtt-nats-broker/issues/109), which
does not exist yet) and on authoritative enumeration completeness
([issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110), which awaits the
upstream correction); full P3 remains unproved.

**Nothing in this section blocks cutover step 2.** The broker handles a reported failure,
an ambiguity, a concurrent change and a genuine absence by its own contract (a genuine
absence never establishes completion); a false absence or end supplied by the store is
the upstream defect's, and the broker does not compensate for it. The affine executor's
two conditions block only the EXPERIMENTAL claim (session-affine shared QoS 2 is not an
alpha feature;
[issue #109](https://github.com/nberlee/mqtt-nats-broker/issues/109) and
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)'s affine completion
work are in [issue #300](https://github.com/nberlee/mqtt-nats-broker/issues/300)). Full P3
stays unproved, and relocation completes nothing.

#### Three populations this change left unresolved (one since closed), none client-visible

**1. Roots that never retire: CLOSED on 2026-09-22.**

**2. A delayed affine create that lands after certification.** A JetStream create already
in flight can land after the readiness assertion, leaving consumer state (possibly with
retained copies) for an ENDED affine generation that nothing reaps, because
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) course E removed the
only route that could. Its acceptance rests on no MQTT client experiencing incorrect
behaviour; incorrect delivery, lost completion evidence and premature identifier or
capacity release remain the obligations of the delivery and discard protections and of
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)'s proof custody.
**A recreated consumer supplies no serving authority and no completion evidence**, and the
certificate and seal never assert that no consumer can exist at that name again, and no
decision may reinterpret them that way.

**3. A creation over a CLOSED predecessor, which is PRE-EXISTING.** A generation closes
without discard, a creation replaces its record, and the broker dies before any teardown,
leaving that generation's affine consumer unnamed and unreaped. This change neither
creates nor widens the window, and no certificate is written about that target.

#### The behaviour the mechanism introduces

**A displaced connection may receive a late packet, and it may be that exchange's FIRST
transmission.** Bytes handed to a transport are beyond any durable arbitration, so an
action acquired before a retirement may execute afterwards on its original connection with
its original packet-identifier binding; treating a retirement as stopping a remote socket
is the false claim behind
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)'s original defect.
It is not described as a duplicate, and a conforming client applies the ordinary QoS 1/2
rules to it.

A connection is treated as unable to emit only on a positive closure certificate from its
owning process; a timeout or failing to observe another broker is not closure. Without one
the obligation stays outstanding (a deliberate leak), holding its identifier and Receive
Maximum charge until its generation is discarded
([issue #108](https://github.com/nberlee/mqtt-nats-broker/issues/108)'s accepted cost): a
same-generation resume carries them, a clean start or expiry does not. Since
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 8c a persisted
certificate of the holder's connection ends the leak earlier ("A closure certificate
outlives its process").

**Storage is reclaimed with its scope, not by its readers' silence.** Outcomes, closures
and the other classes below are never deleted while their scope lives; they are purged
when their generation or lifecycle retires
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)).

**A later acceptance supersedes a pending one, and sustained competition has no starvation
guarantee.** An acceptance over a client whose previous acceptance has not bound installs
its own pending acceptance in the same authority CAS, so the earlier CONNECT's bind loses
and it refuses before CONNACK, even if it was alive and about to bind. The authority CAS,
never elapsed time, decides; under sustained competition a given acceptance has no
guarantee of eventually serving.

Termination is likewise conditional on the STORE ANSWERING: a read or write that neither
succeeds nor definitely fails leaves the acceptance UNRESOLVED, which refuses the CONNECT
and the client retries; no timeout is substituted for an answer.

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

**A delayed close certificate can outlive its generation's purge.** Close certificates are
written create-only without advancing the authority, so a delayed certifier can publish
after its generation's or lifecycle's purge bound, leaving a certificate the purge does
not reclaim; it cannot revive retired work or clear another generation's tokens. At most
one record remains per delayed acquiring connection (not a fixed bound on accumulated
records); a later lifecycle retirement of the client reclaims it if its purge bound covers
the write, otherwise it can remain indefinitely. Missing or unusable certificates still
grant no clearance.

**MAXMSGSPER-REVIVAL** (evicted-version revival; "A limit-evicted in-flight register can
revive on a crash recovery" below). Occupancy: the stream is non-empty for an account from
its first accepted CONNECT, so whole-stream emptiness is no longer an escape for any
account, single-session accounts included. Purged records are exposed too: a record a
generation's or a lifecycle's retirement purges after it was rewritten under
`MaxMsgsPer: 1` (an authority, a ledger, the session record) meets the defect's shape, and
for the session record the restore deletes such a revived record of a noncurrent
generation at its exact sequence and reads again (see "Session teardown" below). A
register is revival-ELIGIBLE only once an obligation was admitted AND its subject meets
the defect's conditions: rewritten under `MaxMsgsPer: 1` (the acknowledgement advance),
its survivor explicitly deleted (terminal cleanup), and a recovery that revives (a crash,
an unclean shutdown or a stale or missing `index.db`; a clean-shutdown witness of
2026-09-24 reproduced it too, and no index or rebuild cause is inferred from it). The
permanent neighbours remove whole-stream emptiness as an escape; they do not establish
that any of them shares the register's storage block, and no universal revival is claimed.

**[issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110)** (false
enumeration exhaustion; a failed read reads as the suffix's end). The
SUFFIX enumerations (`loadNextMsgFromSeq` over a subject filter) the supported path runs:

- `scanPubRelRecordsCharged` (`unsub_drain.go`, on `$MQTT_out`), reached by a resume's
  register recovery (`recoverInflightRegistersOnce`), the owed-PUBREL lookup
  (`findOwedPubRelRecord`), the overflow walk of terminal PUBREL disposal
  (`disposeTerminalPubRelRecordsWalked`) and the drain PUBREL recovery
  (`recoverDrainPubRels`);
- the PUBREL record index terminal disposal reads (`pubrel_index.go`, on `$MQTT_out`): its
  suffix walk can leave a silently skipped record behind its cursor, and its point read of
  a candidate (first for an affine or refused record, after a failed delete for an
  ordinary one) prunes a record a failed read answered as "no message"; either persists
  until the index is rebuilt (past its cap) or its generation ends (neither guaranteed),
  and neither restores a slot already deleted;
- the account sweeps over `$MQTT_sess` (`sweepSessionExpiries`,
  `sweepOrphanedConsumersBefore`, `buildSessionRefs`, `adoptAbandonedTeardowns` and
  `sweepAcqReleaseVerdicts`), through `walkSessionRecords` (`sess_record_walk.go`): its
  suffix enumeration above the subject listing's watermark, and the whole-stream one past
  a listing of more than one page; a failed load of a listed subject skips that one
  record ([issue #179](https://github.com/nberlee/mqtt-nats-broker/issues/179));
- `collectInboundQoS2Candidates` (`orphan_qos2_sweep.go`, `$MQTT_qos2in`),
  `collectInflightCandidates` (`orphan_qos2_sweep.go`, `$MQTT.inflight.`),
  and `scanWillOutbox` (`will_outbox.go`, `$MQTT_willq`).

`sweepSharedGroupRetirements` (`$MQTT.shared.`) is not a suffix enumeration: it lists the
group records by subject, defers the pass on an incomplete listing, and point-reads each,
so a failed read skips that group until the next pass.

The affine walks (`qos2_shared_affine.go`, `sess_teardown.go`) are
[issue #300](https://github.com/nberlee/mqtt-nats-broker/issues/300)'s. The duty traversal
(`traverseGenerationInventory`) reads named ordinals at exact addresses, so its exposure
is [issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111)'s. The stream-info
subject listings (`streamSubjectsComplete`, `enumerateInflightSubjects`) are a different
API: whether [issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110)'s false
exhaustion reaches them is not established, and they are not claimed covered by this list.

**[issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111)** (false
point-read absence). The CONNECT ownership reads: the authority read
(`loadOutboundAuthority`, where "no message" classifies the authority ABSENT and the
acceptance then composes a creation) and the registry shard a creation reads (an absent
shard is an empty allocator); the generation-standing reads (`mqttGenStanding`), where an
absent authority defers to the registry; and the record loads that classify "no message"
as absent, among them the transition outcome, the generation closure, the generation
ledger (an absent ledger is an empty inventory), the duty traversal's entries (a missing
entry is held UNCERTAIN, fail-closed), exchanges, resources, name ownership and closure
certificates.

**[issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112)** (a create-only
compare-and-swap admitted where the server could not look the subject up; at the pinned
v2.15.4 an occupant still in the store's per-subject state is found even when its record
cannot be read, and a failed per-subject lookup still reads as an empty subject). The
create-only writes named so far (the list is not audited as complete): every transition
outcome (and the ABORTED verdict that competes for the same subject), each closure, a
creation's authority and a shard's first registry record, a reopen's session record, the
first name-ownership claim at revision 1, each closure certificate, and each fenced
generation record (`createFencedGenRecord`): a generation's completion certificate and an
affine readiness record.

The broker adds no compensation: each defect closes with its upstream correction and a
reviewed pin bump (`docs/known-upstream-issues.md`).

### The source consumer's lifecycle (#107 7c-lc): what it costs and what it does not cover

- **The supported-configuration boundary for consumer inactivity.** A depended-on source
  or PUBREL consumer must be deleted by NOBODY while an obligation needs it, JetStream
  included. The broker creates these consumers with no inactivity threshold and admission
  refuses a consumer whose effective configuration, or whose stream, carries one; but that
  check is a snapshot, not a fence. An inactivity limit an administrator imposes on
  `$MQTT_msgs` or `$MQTT_out`, or on one of these consumers, AFTER an obligation was
  admitted can still have JetStream reap it under that obligation. Running both streams
  and their consumers without inactivity limits for their whole lifetime (provisioning,
  readiness, admission and dependence) is a deployment requirement; it rests on the live
  configuration-drift residual and does not eliminate it. Deleting one of these consumers
  by hand is under the same boundary: the PUBREL consumer is recreated only by an enrolled
  re-materialisation continuation or the next resume
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7f), never by
  detecting the deletion. The QoS 1 fast path
  ([issue #244](https://github.com/nberlee/mqtt-nats-broker/issues/244)) samples the
  condition once per consumer per connection, before that consumer's first fresh fast
  allocation, so a limit imposed after the sample can reach even the next delivery. A
  fast-path delivery writes no dependency: its consumer is held by the session's in-memory
  record (a fast allocation, a Fast Hold or a settlement still confirming), which a
  retirement waits for, but after a restart a Fast Hold no longer retains the consumer. A
  consumer whose limit was read delivers nothing fresh while the limit stands; once it is
  lifted, its next AckWait re-offer delivers on the fast path.
- **Offline retention cost.** Plain QoS 1/2 consumers do not expire through JetStream
  inactivity while their session is offline: a consumer lives until a route disposes of it
  and nothing holds it, or its session ends. A session that subscribes and goes away keeps
  its consumers (and their interest on `$MQTT_msgs`) until its Session Expiry Interval
  ends it; the deliberate cost of never deleting a consumer an obligation may still need.
- **A cancelled transmitted obligation retains its source consumer.** A downgrade or a
  refused drain cancels a started delivery's register WITHOUT unsent evidence, so its
  exchange stays at Publish until the generation is discarded
  ([issue #108](https://github.com/nberlee/mqtt-nats-broker/issues/108)'s accepted cost)
  and its hold retains the source consumer as long. The started delivery is not
  redelivered; a client that acknowledges the copy it holds ends it and the consumer is
  then retired. The added cost is the retained consumer; not client-visible.
- **A cancelled, never-transmitted obligation can retain its source consumer too
  ([issue #207](https://github.com/nberlee/mqtt-nats-broker/issues/207)).** When a
  cancelled allocation's cancellation tombstone replaces its landed register after the
  admission read the register back, the confirmation's second, gated pass withdraws the
  exchange and deletes the register (`docs/ARCHITECTURE.md`, "A cancelled allocation's own
  tombstone can move the register after the read-back"). That pass is bounded and can fail
  (an unreadable authority read, or both withdrawal attempts losing to the session's other
  authority commits). Until a recovery withdrawal succeeds or the generation is discarded,
  the exchange stays at Publish, keeps the downgraded subscription's source consumer
  (retirement withheld) and its Receive Maximum charge, which at a small Receive Maximum
  withholds new QoS 1/2 deliveries; an accepted resume attempts the withdrawal while the
  marker stands, and a withdrawal whose landing is unknown is retried by the custody
  dispatcher. Nothing is sent for the cancelled exchange.

  An admission that gives up on a cancelled allocation's write (cancelled while the write
  is in flight: its cancelled reservation stands, or a drain's staging left only its void
  verdict) without reading its register back queues that retry itself
  ([issue #249](https://github.com/nberlee/mqtt-nats-broker/issues/249)): a batch whose
  write landed but whose read-back and re-reads fail, or whose write cannot be resolved; a
  single admission that gives up at any point after its first write. Verdict, register,
  marker and exchange are left untouched, and when an attempt installing an unsent marker
  under the allocation's lineage committed or is unsettled, a withdrawal is queued for the
  custody dispatcher under the admitting connection's licence while the session is
  connected. The dispatcher settles that attempt first, so a late write is withdrawn, not
  stranded. A landed withdrawal ends the exchange and releases the source-consumer edge,
  and the custody ledger drops the charge once it observes the ending; a staged verdict's
  parked reservation still counts toward Receive Maximum until it is saved, and the
  tombstone, marker and identifier exclusion are left to recovery. The retry is retired
  only on evidence that this connection no longer owes it, and kept while that evidence
  is inconclusive, subject to the store's false
  no-message answer
  ([issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111)); once retired,
  the exchange waits for recovery as above. The retry is in memory: after a crash, a saved
  verdict or a landed tombstone lets recovery withdraw while the unsent marker stands, but
  a verdict that was only staged can be lost, and recovery may then restore the register
  as an ordinary delivery and send it.
- **In a generation that still serves, an unfinished retirement waits for the next
  accepted resume ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)
  7f).** The session's retirement owner stops when the session object is no longer
  resident (a takeover, a restart, a refused CONNECT). A decided consumer whose retirement
  did not finish, and one whose route crashed or lost its entitlement before its decision
  was recorded, are settled by the generation's next accepted tenure; if the client never
  resumes, expiry discards the generation and the recovery executor finishes it (7d).
  Until then they stand: consumed storage, never a deletion under an obligation. A decided
  consumer already CLEANUP_COMPLETE whose duties are still open is left to the discard's
  census.
- **The settlement's cost is per resume and grows with the generation's subscription
  history.** Each accepted resume lists the generation's resource subjects (one
  stream-info request per page) and reads every resource record; resource records are
  never deleted ([issue #114](https://github.com/nberlee/mqtt-nats-broker/issues/114)
  reclaims exchanges and duties, not resources), so the walk covers every consumer the
  generation ever provisioned. It runs in the background after the CONNACK and retries an
  incomplete visit with capped backoff while the session stays resident.
- **A held unnamed source waits on its holds.** A settled consumer still held by an
  obligation stuck at `Publish` (the shared delivery another member consumed while its
  member was away) is decided but not retired until that obligation ends; with the stuck
  exchange, it stays for the generation's life.
- **A late CREATE after a retirement** (a queued create landing once the name is RETIRED)
  leaves an orphan the plain orphan sweep reclaims on a later pass that gets a paced
  delete slot, which a persistently failing delete ahead of it can withhold without bound
  (below, "Background consumer deletes are paced"); nothing can depend on it. It consumes
  storage until then; it is not promised to exist only briefly.

### A discarded generation's retirement (issue #107 7d) — residuals

- **Cleanup after a teardown is eventual, not prompt by promise.** The teardown kicks its
  generation's recovery root at once and a bounded worker visits it: 32 charged visits per
  kick, in a bounded set whose overflow is dropped. The first visit waits behind any
  earlier root's wait for a paced delete slot, without a time bound
  ([issue #212](https://github.com/nberlee/mqtt-nats-broker/issues/212)). While the client
  has a foreground authority operation announced, a visit its coordinator refuses is
  uncharged and retried behind a backoff, but a closure or root read that fails before
  that check is charged and can exhaust the allowance. A kick whose 32 charged visits end
  without Gone retries behind a backoff of 1 minute doubling to 15 minutes for as long as
  the broker runs (at most 32 charged visits per 15 minutes); a fresh kick of a root
  WAITING for its retry makes it due at once with a fresh allowance of 32, one landing
  mid-allowance adds nothing, and a retry being visited holds its slot and the worker. A
  root the drive does not hold (dropped or evicted at its cap, or not kicked since the
  broker started) is the periodic pass's: eventual visitation, no latency bound. The pass
  reaches it only after its shard's turn (at most 8 of the 64 shards per sweep tick, from
  shard 0 after a start, so shard 46 no earlier than the sixth tick, about 90 minutes at
  the default interval) and then one opening per up to 16 ordinals between the shard's
  position and the root, retired ordinals included; a shard's whole cycle takes at least
  `ceil(Horizon / 16)` openings plus the one that wraps it (`docs/ARCHITECTURE.md`, "What
  reaching a root costs the pass"). An exhausted kick is reported at Warn on an
  admission's first exhaustion (later at Debug), and a few named stalls (a refused
  periodic visit, a withheld duty, owed work recovery does not perform, dropped kicks) at
  Debug; these diagnostics are not
  exhaustive and some stalls stay silent
  ([issue #211](https://github.com/nberlee/mqtt-nats-broker/issues/211);
  `docs/ARCHITECTURE.md`, "What the drive and the pass report"). A stopping broker's
  prompt drive can end with work outstanding (a session that ends with the shutdown is
  torn down while the server stops). Each landed acceptance of the client kicks
  every outstanding generation's root
  ([issue #209](https://github.com/nberlee/mqtt-nats-broker/issues/209)), a bounded
  opportunity, not a guarantee. Left to the periodic pass: a client that never returns, a
  full kick set (a fresh kick dropped, or a waiting retry evicted for one), continuous
  foreground work, a successor that dies before enqueueing, a Clean Start whose acceptance
  could not be resolved (its CONNECT refused; the predecessor it may have discarded waits
  for a later landed acceptance, while the generations already outstanding are still
  kicked), a closed lifecycle already holding 32 outstanding generations (its reopen is
  refused before any kick), and whatever an acceptance by an older broker of the same
  format leaves (it kicks at most a Clean Start handoff's immediate predecessor). Until
  then a torn-down session's source and PUBREL consumers stand, retaining their streams'
  interest-retained traffic. Not client-visible: nothing delivers from them.
- **Background consumer deletes are paced, and consumer creates can still time out while a
  backlog drains ([issue #212](https://github.com/nberlee/mqtt-nats-broker/issues/212)).**
  A broker issues one background consumer delete at a time (recovery cleanups, the
  retirement owner's, the orphan sweeps'), each at least 3 s after the previous one
  returned (`docs/ARCHITECTURE.md`, "Background consumer deletes are paced"): 127 deletes
  on one broker take at least 6 min 18 s, and an unanswered delete holds the slot for its
  JetStream API request timeout (5 s by default) plus the spacing. Until then each
  superseded consumer keeps its interest-retained traffic; nothing delivers from it. **A
  sweep-only orphan can be starved without bound**: a consumer a queued create resurrected
  under a retired name has only the sweeps, which try each candidate once, so while
  another paced delete keeps failing ahead of it (each failure is warned) the orphan keeps
  its traffic indefinitely; fair selection across and within the sweeps is not built. The
  bound covers when this broker issues its requests, not when JetStream applies them; a
  peer broker's deletes and every foreground delete (a teardown's direct deletes where
  nothing was admitted through the authority, a shared incarnation's retirement, a
  SUBSCRIBE rollback's affine unwind) are unpaced, while a plain SUBSCRIBE rollback's
  source consumer goes through the paced retirement owner. 3 s is the value an owner trial
  ran with (2026-12-08, 152 superseded consumers during a rolling update: one create
  timeout paced against many unpaced, about 16 minutes to drain), not a bound derived from
  the store.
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

Tracked in [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107). A
retained QoS 1/2 delivery is an admitted exchange with its own copy
(`docs/ARCHITECTURE.md`, "Retained delivery through the manifest"). What that still
leaves:

- **The dispositions, enumerated.** A landed admission is EMITTED, in order, while its
  entitlement and its subscription remain valid and it is still eligible for transmission.
  Otherwise: the subscription departs (UNSUBSCRIBE, its connection's close, a takeover) ->
  withdrawn unsent; no longer fits the resumed connection's Maximum Packet Size, or its
  topic is no longer authorized -> withdrawn unsent when proven unsent, ABANDONED (reason
  `packet-too-large` or `acl-deny`) when possibly sent. Spec5 [3.1.2.11.4] directs a
  packet that does not fit to be discarded "as if it had completed sending"; the
  abandonment releases the charge and holds the identifier until a valid completion or the
  generation's discard, as an ordinary abandoned delivery (the deviation stated for that
  arm applies).
- **A snapshot whose materialization or admission definitively fails is SKIPPED** (every
  attempt proven never landed, the identifier collisions exhausted, or the copy closed
  before it was admitted): that subscription does not receive that retained message; the
  allocation is released on proof, and the copy is closed and reclaimed.
- **The SUBACK precedes the reservation.** A crash between the two loses the replay of a
  subscription that stands: retained messages are sent at SUBSCRIBE, and the resume
  restores admitted exchanges only.
- **QoS 1/2 live deliveries may overtake the retained replay at SUBSCRIBE.** The gate
  covers the subscription's raw QoS 0 path only. On a resume, the owed retained
  retransmissions are re-sent before any live delivery (docs/ARCHITECTURE.md, "The restore
  gate"). A live QoS 0 delivery waiting on the gate is bounded by the NATS pending limits,
  beyond which the client library drops QoS 0 messages, and a departure drops the waiting
  ones.
- **The SUBSCRIBE-time replay has no arrival bound.** The replay is serial; each QoS 1/2
  item takes several JetStream writes on the client's authority record before it is sent,
  yields to the client's foreground operations, competes with the retained reclaimer, and
  a lost step re-runs after a growing backoff. On slow storage a client's fixed wait can
  end before the last retained message arrives (Paho `test_subscribe_options`, 1 s, on NFS
  with `sync_interval: always`;
  [issue #156](https://github.com/nberlee/mqtt-nats-broker/issues/156)). The SKIP and
  SUBACK-before-reservation loss dispositions still apply.
- **An obligation this connection cannot settle closes the connection**. A retained
  PUBLISH or PUBREL that cannot be acquired, bound or written, a withdrawal whose register
  delete is refused, a refused PUBREL entry installation, a replay whose authorization
  verdict is INDETERMINATE, a LANDED admission whose register cannot be read back (never
  treated as an unadmitted copy), a materialization step whose attempt could not be
  settled (its copy reclaimed by the next CONNECT's discovery) and an abandonment decision
  that cannot stand are re-attempted with backoff while the connection serves; after eight
  attempts the connection is closed so the reconnect's resume replays the exchange.
  Authorization recovering meanwhile delivers the replay there. A restored retained
  PUBLISH on a resume is re-attempted before any live delivery is released, so live
  deliveries and the CONNECT wait up to the budget's backoff (about 6.4 s), and exhaustion
  closes the connection first. A PUBREC whose advance is not recorded closes the
  connection as an ordinary one does. A connection is therefore closed for a sustained
  store fault, not only for a protocol violation.
- **A copy's reclamation is retried, not dropped, on a store failure** while its session
  object is resident; a store that keeps refusing keeps a capped retry running per copy
  for the session's life.
- **A retained exchange whose records the store positively answers as unusable is
  QUARANTINED, unowned**, the one exception to the ownership guarantee. When answered
  reads establish an enumerated unusable or contradictory condition
  (`docs/ARCHITECTURE.md`, "One exit door"), or the register's own shape is refused, the
  resume may succeed with that exchange owned by nothing and no delivery progress for it
  on that connection. Its identifier stays unavailable, and quarantine gives no authority
  to dispose of its records or material. A later resume classifies it again: corrected
  evidence restores it, unchanged corruption withholds it indefinitely. A fail-closed
  residual for a data-layer fault, not a settlement or a repair. Unanswered reads and
  refused restorations still refuse the resume.
- **Contradiction detection is not integrity protection**. The broker refuses the
  contradictions its shared consistency checks and the copy's admission address establish
  (at recovery, at the copy's close and at the acknowledgement advance); quarantine grants
  no authority to act, and an explicit generation discard remains independent authority.
  Mutually consistent forged records, concealed records, and corruption introduced outside
  the supported concurrency model may evade detection.
- **A resume that cannot read a retained exchange is refused**, before CONNACK, rather
  than accepted with that exchange withheld: a failed read (first or consistency re-read)
  of its exchange, copy, chunks, marker or canonical PUBREL refuses the CONNECT, and so
  does any walk that succeeds without installing anything (its passes exhausted, or a
  failed enumeration, register batch, marker or PUBREL scan withholding the identifier
  space) while its inventory cannot rule a retained exchange out. A sustained store fault,
  or a retained exchange that keeps moving under every pass, keeps such a client from
  resuming at all.
- **Unfinished material without a CONNECT or a closure**: a crash can leave the session's
  single active retained materialization unfinished, and without another CONNECT or
  generation closure its material can remain indefinitely (CONNECT discovers it and
  schedules reclamation; closure exposes it to recovery). Cleanup backlog and repeated
  reconnect/crash cycles have no fixed total-storage bound.
- **On a Discard, 7c reclaims the MATERIAL only.** The exchange's register, canonical
  PUBREL and exchange duty are the recovery executor's discard census's (7d): the `rel`
  first, then the register, and only then may the generation certify past the exchange.
- **The close's producer arm is a trusted-caller obligation.** Within the producing tenure
  the write boundary cannot tell the producer's own disposition from another caller of
  this broker composing from the same standing authority; only the producer's workers
  close an unadmitted copy under that arm.
- **Foreground priority is bounded, not total.** A foreground authority operation on this
  broker (the SUBSCRIBE name claims, the PUBREC, PUBACK and PUBCOMP advances, the delivery
  admission and acquisition) loses at most its announcement's ALLOWANCE of attempts to
  this broker's background writes: one per background actor of the same client registered
  when it announced (the session workers of every session object of the client and every
  recovery visit of its roots), so a reused client identifier's claim is covered against
  the previous object's workers and the previous generation's recovery alike; its budget,
  derived from that allowance, is never smaller than before. Contention from writers
  outside the handshake can still exhaust its budget and, for a SUBSCRIBE claim, refuse
  the subscription: another broker, the adopted teardown's completion (the one recovery
  exclusion), background writes made without an admission (the retained PUBREL action
  drain's completion, the denied delivery's disposal timer step, `abandonOwnProposal`'s
  settlement, record-driven expiry's clear, the custody dispatcher's units other than the
  floor unit), the same client's foreground operations contending with each other, and
  store failures; the spacing adds 70-175 ms then and bounds no latency. Background work
  waits, and recovery of the client's roots is refused, while any foreground operation of
  that client is announced, so continuous foreground traffic on one client, or a
  foreground operation that never returns, delays its background work and its previous
  generations' cleanup without bound. A refused root of a discarded generation is retried
  by the prompt drive behind a 50 ms to 1 s backoff, uncharged; one of a non-discarded
  generation waits for the periodic pass's next cycle. Nothing is delayed for any other
  client.
- **The other bounded re-attempt loops are unchanged.** Sixteen further loops
  re-attempt an authority or register write with `mqttInflightStoreAttempts` (3) and no
  spacing; each is classified, with its disposition, in `bounded_reattempt_census_test.go`
  ([issue #116](https://github.com/nberlee/mqtt-nats-broker/issues/116)).

### A limit-evicted in-flight register can revive on a crash recovery — UPSTREAM DEFECT

**This is a defect in the data layer, not in this broker**
(`docs/known-upstream-issues.md`, MAXMSGSPER-REVIVAL); by that file's boundary ruling a
store that misreports its own contents is never this broker's issue. The limitation is
real and current and closes when upstream corrects it and the pin moves. It is not yet
filed as its own issue: the tracking artifact is the closed, deferred PR
[nats-io/nats-server#8506](https://github.com/nats-io/nats-server/pull/8506); a minimal
witness is kept with the lane and a report is drafted for filing after alpha.

**What is true of this broker today.** `$MQTT.inflight.` uses a `MaxMsgsPer: 1` subject as
a single-slot register: each rewrite limit-evicts the prior copy, and a terminal ack
deletes the survivor at its exact sequence. On v2.15.1 and the pinned v2.15.4 a recovery
that rebuilds a stream from raw blocks (a crash, an unclean shutdown, or a stale or
missing `index.db`) can REVIVE an evicted copy when a neighbour keeps the register's
storage block non-empty and the survivor carried an explicit-delete tombstone. A revived
register is read back as a live pending delivery and reserves its packet identifier at the
next resume. A CLEAN shutdown revives too (witnessed 2026-09-24 on v2.15.1 and v2.15.4,
during the [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) PUBCOMP
unit): a `MaxMsgsPer: 1` register rewritten once (by a plain CAS, and separately by an
atomic batch), a neighbour record, the survivor exact-deleted and the subject reading
empty revives the evicted first version after an ordinary `Shutdown()` and restart; no
index or rebuild cause is inferred from that witness.

**Scope, and what the broker does about it.**
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) WIDENS the exposure:
every account that accepted a CONNECT keeps `$MQTT.inflight.` non-empty (its lifecycle
registry shard, the authority and its outcomes until the lifecycle retires), and each
admitted register has neighbours from its own admission batch, so the population is any
account with an admitted register, single-session accounts included. The conditions and
what is not claimed (no shared-block placement, no universal revival) are in "The storage
this design keeps in `$MQTT.inflight.`" above. Since 2026-11-09 the shared-group lifecycle
records are in the `$MQTT.shared.` space of the same, delete-enabled `$MQTT_sess`
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)), giving up the
`DenyDelete` isolation `$MQTT_shared` had; a group record or ledger is rewritten but never
deleted, and no group-record revival has been witnessed
(`docs/known-upstream-issues.md`). The
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) authority classes
cannot move, since an atomic batch is per stream and the authority commits with the
register it authorizes. The broker does not compensate for the defect and carries no
store-integrity layer.

The broker reads its own durable records. One case is decided by them positively: an
ORDINARY `pubrel_ready` slot beside an exchange that durably reads Terminal is a
completion already recorded, and recovery finishes it (`docs/ARCHITECTURE.md`, "Recovery
finishes an ordinary slot only on its exchange's word"). That is not a store repair: every
other revived shape is restored as what it reads (a PUBLISH-phase register as a live
pending delivery, a slot-only class's register by the
pre-[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) rules) and holds
its identifier.

### Authorization of the authenticated identity — CLOSED, with residuals

[issue #81](https://github.com/nberlee/mqtt-nats-broker/issues/81),
[issue #82](https://github.com/nberlee/mqtt-nats-broker/issues/82) and
[issue #83](https://github.com/nberlee/mqtt-nats-broker/issues/83) are closed: the broker
asks for the authenticated identity's NATS account and permissions on the client's own
connection, with `$SYS.REQ.USER.INFO` (`docs/ARCHITECTURE.md`, "Auth passthrough"). A
publish the account denies is not stored in `$MQTT_msgs`, retained, held for QoS 2 or
acknowledged as success; credentials from another NATS account do not authenticate; and a
wildcard subscription overlapping a narrower subscribe deny receives no QoS 1/2, retained
or affine shared QoS 2 deliveries on the denied subject. What follows is only what the
broker still does not promise.

**The identity's publishing limit is read at CONNECT and held on every route for new
publications** ([issue #255](https://github.com/nberlee/mqtt-nats-broker/issues/255);
`docs/ARCHITECTURE.md`, "The identity's publishing limit"). A publication over the
`max_payload` NATS holds the identity's connection to (a user JWT's, an account JWT's or
the server's) is not stored, retained, held or delivered: MQTT 5 QoS 1/2 get 0x97, MQTT 5
QoS 0 is discarded, MQTT 3.1.1 is disconnected; a Will over it is never published. Two
limits remain. A JWT update changing the limit while the client is connected is enforced
by NATS on the identity's own connection only, as for permissions (residual 1). And an
exchange or delayed Will already admitted keeps that admission: a QoS 2 PUBLISH
retransmitted on a later connection with a smaller limit is answered from its hold and
released, and a delayed Will an earlier broker of this format version enqueued is
published as enqueued.

**Residual 1 — the permission snapshot is taken at CONNECT and never refreshed.** An ACL
changed while a client is connected is enforced immediately on the routes NATS owns (QoS 0
on a user topic, and SUBSCRIBE admission) and only after the client reconnects on the
service-owned routes (QoS 1/2 delivery, retained replay, and every durable store). NATS
sends no notification of a permission change. Bounded by the connection: the snapshot dies
with the per-client NATS connection.

**Residual 2 — an MQTT connection does not survive a per-client NATS disconnect.** A
disconnect or close on the per-client connection closes the MQTT socket, so a transient
NATS outage disconnects MQTT clients. Deliberate, and the fail-closed direction: the
alternative kept a client connected with its QoS 0 traffic silently broken and its cached
rights still authorizing durable stores.

**Residual 3 — an MQTT 3.1.1 publisher is not told why.** 3.1.1 has no per-publish refusal
code; [3.3.5.2] permits a positive acknowledgement or closing the network connection, and
the broker closes it, so the client learns that something was refused but not which
publication or why. MQTT 5 clients get PUBACK/PUBREC reason 0x87 with a reason string.
This deliberately differs from the reserved-`$MQTT.>` refusal, which answers a 3.1.1
client with a success-shaped acknowledgement; both are legal, and matching it here would
preserve the outcome [issue #81](https://github.com/nberlee/mqtt-nats-broker/issues/81)
reported.

**Residual 4 — the security principal is account plus client ID.** Any credentials valid
in the account may resume any session in it by presenting its client ID, and a QoS 2
exchange held under one identity is completed under whatever identity presents the PUBREL.
MQTT 5 [4.3.3] / [5.4.2] recommends authorizing access to the Client Identifier itself,
which would require persisting the authenticated identity with the session; the
compatibility boundary in `docs/ARCHITECTURE.md` rules that out. Stated rather than
enforced.

**Not a residual, two deployment requirements - and the second is UNCHECKABLE.** The MQTT
identity must be able to publish `$SYS.REQ.USER.INFO` (a blanket publish deny on `$SYS.>`
refuses every CONNECT and cannot be carved back with an allow, because NATS evaluates deny
before allow). It must also be **denied publish on `$MQTT.>`**, and the broker cannot
verify that: the identity reply is an unsigned account subject whose request is observable
to an account subscriber, so a principal able to publish there can answer for any client,
and every test of the claimed permissions is one that forger controls. The deny is
therefore a security prerequisite of auth passthrough, not an enforced invariant; such a
principal can already forge session records directly. See `docs/ARCHITECTURE.md`, "Auth
passthrough".

**A third deployment requirement, corrected 2026-10-24: deny the JetStream API.** The MQTT
identity must also be denied publish and subscribe on `$JS.>` (and, as default isolation,
`$KV.>` and `$O.>`): an MQTT topic maps onto a NATS subject, so an anonymous client
publishing to `$JS/API/STREAM/DELETE/$MQTT_sess` sends a stream DELETE as the default
user, which an ACL denying only `$MQTT.>` lets through (witnessed deleting the session
stream in external and embedded mode). The recommended ACL
(`test/conformance/nats.conf`) and the embedded image's configuration deny all four
prefixes, and `cmd/mqtt-nats-broker/deployment_acl_test.go` checks every shipped ACL and
the attack itself. A corrected recommendation, not a residual: a deployment that copied
the earlier ACL must add the denies. Administrative services an operator exposes under
other names (imports, subject mappings) are theirs to deny.

**Not a residual, a mode.** With `-auth-passthrough=false` there is no per-client
identity, so no per-client enforcement exists: every client acts as the service identity.
The mode assumes that credential is trusted and suitably privileged.

**Not a residual since [issue #65](https://github.com/nberlee/mqtt-nats-broker/issues/65):
a refused CONNECT is told which refusal it was.** Every refusal writes a CONNACK before
the close, at both protocol versions: 0x05 / 0x86 for a credential the server refused,
0x05 / 0x87 for an identity the broker will not admit (or a refused default credential
when the client sent no user name), and 0x03 / 0x88 when admission could not be completed
(`docs/ARCHITECTURE.md`, "A refused CONNECT is told which refusal it was"). This discloses
the failure stage to an unauthenticated peer, which 5.0's non-normative text advises
against and both versions permit; it is chosen. Two limits remain. A per-client connection
that dropped during discovery may close the socket before the CONNACK is written (a bare
close). And a client denied publish on `$SYS.REQ.USER.INFO` gets no answer to its identity
request, so it is refused as server-unavailable, not as not-authorized; an observed NATS
denial of the pending request refuses at once, otherwise the 2 s bound applies, including
a denial reported for a subject an account mapping substituted for the identity subject
([issue #191](https://github.com/nberlee/mqtt-nats-broker/issues/191)).

**An ACL reload does not reach a connected client's CONNECT-time snapshot.** The
per-client error handler logs each permission violation NATS reports as the non-alertable
debug record `NATS client connection permission violation`
([issue #191](https://github.com/nberlee/mqtt-nats-broker/issues/191)), because a client
can provoke one per operation. A NATS configuration reload that narrows a connected
client's grants is enforced by NATS on the client's connection only, and reported only
when NATS reports a violation:

- A subscription the reload removes is dropped by NATS with a violation, so that raw
  subscription stops delivering. A shared QoS 0 member also receives through a
  service-owned JetStream route, which keeps delivering under the CONNECT-time snapshot
  until the client reconnects.
- A narrower deny under a subscription the reload keeps (a wildcard) makes NATS filter the
  matching raw deliveries silently: no violation, no record.
- A revoked publish grant produces nothing at reload. The snapshot still allows the
  publication, so a non-retained QoS 0 publication is sent and NATS refuses it
  asynchronously with a violation: not delivered on its own subject, the publisher not
  told. What the broker derives from it on the service connection (a Sparkplug birth's
  certificate subject) still follows the snapshot.

The same violation may also appear in other records (a `processSub` check whose flush
window it lands in, or an embedded NATS server's own log), so the debug record confirms
neither that a reload took effect nor that it did not.

**The SUBACK of a SUBSCRIBE can misstate NATS's verdict.** Under auth passthrough the
SUBSCRIBE verdict reads the per-client connection's `LastError`, which holds one error and
is compared by identity, not by subject:

- A permission violation of another operation on the connection (a QoS 0 publish to a
  denied subject) landing while the SUB is checked refuses a SUB NATS accepted: a failure
  SUBACK, the raw subscription removed, a message already dispatched to it dropped. On a
  QoS 0 re-SUBSCRIBE of a filter already granted, the earlier raw subscription is removed
  first, so a false refusal leaves the filter recorded as granted with no raw
  subscription. The baseline is taken before the SUB is issued, which catches a denial
  recorded before `Subscribe` returns; the wider window for this false refusal is the
  accepted cost.
- Conversely, two refusals can still produce a successful SUBACK for a raw subscription
  NATS did not register:
  - a different asynchronous error on the same connection (a slow consumer on another
    subscription) can overwrite the permission violation before the check reads it;
  - a refusal for the server's subscription limit (a user JWT's `max_subscriptions`, an
    account's, or the server's) is not a permission violation, so the check does not look
    for it: nats.go reports it with one shared error value, and no identity answer carries
    the limit ([issue #255](https://github.com/nberlee/mqtt-nats-broker/issues/255),
    `TestUserJWTSubscriptionLimitIsNotHeldOnStoredRoutes`). It is logged as the
    `NATS client connection error` warning.

A raw SUB NATS refused delivers no QoS 0 publication, shared or not; a filter installed as
two raw SUBs (`foo/#` is `foo.>` and `foo`) keeps receiving QoS 0 on the one NATS
accepted. The stored QoS 1/2 deliveries and retained messages of a wrongly granted
subscription ride the service-owned routes, which evaluate both sides of the CONNECT-time
snapshot's subscribe permissions per message: a subject outside every allow entry, or
named by a deny entry, never reaches the client, while one inside them is delivered
although NATS refused the SUB (a grant a reload narrowed after CONNECT, the subscription
limit, or a queue-scoped allow entry not naming the subscription's queue). A retained
PUBLISH judged from its stored copy is judged on the subject-only DENY entries over a
subject rebuilt from its topic, since the topic does not always convert back to the
subject the copy was admitted under. The fix needs refusal evidence held outside
`LastError` and is a separate change.

**Residual 6 - a denied QoS 2 PUBLISH costs one JetStream read.** A later PUBLISH on a QoS
2 packet identifier must be answered from the existing exchange whatever subject it names
(ownership transfers at PUBREC), so the broker reads that identifier's hold before
refusing a denied QoS 2 subject. An authenticated but publish-denied client can drive one
bounded read per such packet: one read, no write, no retry, valid credentials required. A
session-scoped occupancy cache would remove it and is deliberately not built (a second
source of truth about which identifiers are occupied).

**Residual 7 - what binding each NATS connection to one account does not cover.** A
reconnect into another account is refused before anything is written
(`docs/ARCHITECTURE.md`, "A NATS connection never changes account"). What remains:

- **Accounts are compared by name** (the public key in operator mode). Two NATS systems
  that are not connected and use the same account name are one account to the broker.
- **Every server in `-nats`, and every one the cluster advertises, must put the credential
  in the same account**, with auth passthrough off too. One that does not is refused, and
  the broker moves on to the next.
- **A refused reconnect loses nothing, but nats.go can still lose pending work with an
  admitted server**: it discards its reconnect buffer when flushing it fails part-way. A
  per-client connection's loss also closes its MQTT connection, whose teardown can drop
  that connection's buffered live fan-out. Both lose a write rather than misdirect it, and
  a delayed QoS 0 Will whose fan-out was lost that way can still be finalized.
- **While the account is refused, the reconnect buffer is bounded** (16 MiB on the service
  connection), and a shutdown in that state drops it, as in any outage.

**Residual 8 - a Will can still be lost when its authorized account is
unavailable, but only in the cases named here.** A Will refused because
`deliverWillRecord`'s account fence cannot establish the destination is RETAINED in memory
and published when that same account returns (`will_blip_retry.go`): an outage is an
UNKNOWN, not a DENY. What remains lost, each a deliberate bound:

- **A broker restart or shutdown.** The retention is in memory, because the only durable
  park, `$MQTT_willq`, is what is unreachable while the service connection is down.
  Shutdown reports every Will still held at error level rather than publishing it.
- **The capacity bound.** A broker holds at most `mqttOwedWillMaxBytes` of Wills across an
  outage (a byte bound, since the cost is the payloads); beyond it the Will is refused and
  the loss is logged with a running count.
- **An account that never comes back.** A Will whose account the service credential no
  longer names stays parked, is never published into the new one, and is released at
  shutdown with a log line.
- **A delayed Will whose enqueue could not reach `$MQTT_willq` at all.** Narrowed: an
  enqueue refused because the service account is unestablished, or is not the one the Will
  was authorized against, is RETAINED and its ENQUEUE re-attempted when that account
  returns (`will_delayed_retry.go`), never published (that would skip the anchor's
  arbitration and fire a still-future Will before its deadline). It carries the original
  `FireAt` and an immutable `WillID` (its anchor's token), so every re-attempt is the same
  create-only CAS. Still lost: a broker restart or shutdown, its own separate capacity
  bound (a separate queue and budget, so a delayed backlog cannot starve the immediate
  one), and an account that never returns. A possibly-landed entry so lost keeps its
  anchor (see "A Will anchor whose disposition is lost pins its lifecycle").

Only the fence's own refusal is retried. A generic delivery error can follow a partial
effect (a fan-out that reached some subscribers, a store that landed), so it is reported
as lost rather than retried, which would duplicate that effect.

**The delayed enqueue classifies by EXIT, not by error value, and that distinction
is what keeps this safe.** An attempt whose store retries are exhausted and whose
immediate-publish fail-safe then refuses the destination returns the same sentinel as a
pre-effect refusal, but its create may already have landed, so it is TERMINAL, not
retainable; retaining it could write a second record for one Will.

**Two exits still publish a delayed Will without arbitration, and both are pre-existing.**
`enqueueDelayedWill`'s fail-safe publishes when the record is refused by its own writer
validation, and when the store attempts are exhausted without confirming: the Will Delay
is sacrificed rather than the Will, because the record is UNCONFIRMED, not proven absent.
The cost is the sacrificed delay, the bypassed suppression arbitration, a possible
DUPLICATE publication where a record did land, and a possible delivery failure. Anchoring
the deadline to the close and routing every parked delayed Will through the outbox send
MORE expired actions down that path, so the population widens though the mechanism is
untouched. The writer-validation exit is an invariant assert no production caller can
reach (every caller supplies valid generated identities, the startup-validated stream
epoch and a nonzero session baseline); tests reach it deliberately.

**A degraded suppression boundary when an owed Will has no close observation.** The Will
Delay is measured from the observed close. A Will reaching a producer OWED with no
observation recorded is an invariant violation: it is logged and the Will is enqueued as
**due now** (not discarded, and not given a fresh full delay, whose suppression window it
has already spent). Suppression-boundary correctness is then lost both ways (an acceptance
in `[trueFireAt, now)` can wrongly suppress, one in `[now, trueFireAt)` would wrongly fail
to), and the true boundary cannot be reconstructed.

**The close-to-observation interval is not bounded.** The Will Delay runs from the
observed close, but nothing bounds how long the close takes to be observed: closing the
socket ends a failed write but not the read loop's outstanding packet work, and interrupts
neither a gate wait nor a JetStream operation inside packet processing. So **deadline
correctness is not delivery promptness**: neither teardown latency before the enqueue nor
publisher blocking after it is bounded, and the write deadline does not cover this
interval.

**Whole-second truncation against the session expiry deadline.** The close stamps that
date session expiry are whole seconds while `FireAt` is nanoseconds. Expiry is dated
conservatively from the stamp (`mqttSessionExpiryDeadline`: stamp + interval + 1 s), so it
never precedes a capped `FireAt`; what remains is the extra second, stated with session
expiry below.

**A takeover no longer destroys an owed-delayed Will; what it leaves.** The takeover tail
consumes an owed-delayed Will into the outbox (`mqttSettleWillOnTakeover`), so a delay
that had already run out is published and a reconnect within it suppresses through the
Will's anchor. One limit remains, pre-existing in kind:

- *Between the take and a confirmed create the Will is in memory only.* A crash in that
  interval loses it, as for every delayed Will between its consumption and its enqueue;
  and the enqueue's two fail-safe exits still publish without the delay, as residual 8
  states.

A session never carries a parked action while bound: a resuming CONNECT re-drives a
settled one through its owner and refuses one still parked at the bind
([issue #238](https://github.com/nberlee/mqtt-nats-broker/issues/238)), so no close parks
onto an earlier connection's action and no disposal meets both a parked action and a live
client; the occupied park and the two-Will disposal
([issue #127](https://github.com/nberlee/mqtt-nats-broker/issues/127)) have no route.

**Residual 9 - an affine QoS 2 copy whose group cannot be derived is withheld at
a bounded rate, not disposed of.** The affine delivery guard recovers its queue from the
claim's group durable; a durable this broker did not generate leaves it unable to say
whether the delivery is denied, and an unknown is not a denial, so the copy is refused
WITHOUT being acknowledged. A permanently malformed claim therefore redelivers
indefinitely, paced by the refusal backoff: fail-closed, never destroying a message no one
judged.

**Residual 10 - a delayed Will whose account never comes back accumulates.**
`deliverWillRecord` leaves a record whose `Account` is not the service connection's
current account in `$MQTT_willq` rather than finalizing it, so a broker pointed back at
the original account still fires it. An operator who permanently repoints the service
credential at a different account and restarts the broker (a running one stays
disconnected) leaves every record authorized against the old one
retrying for as long as the stream keeps it: nothing publishes or deletes them. Dropping
them would discard a Will the client was entitled to for what may be a transient
misconfiguration. Every writer stamps its authorizing account, so a mismatch is a live
operational change, not a persisted shape from an earlier build (the compatibility
boundary in `docs/ARCHITECTURE.md`).

**Residual 11 - a group message offered to a denied member has no delivery deadline while
that member stays in the group.** A group message offered to a member the account denies
(a deny entry, or a subject outside every allow entry) is handed back paced on the
delivery-count backoff, since a sole denied member would otherwise loop against
`MaxDeliver` -1. Each re-offer selects a queue member without consulting its MQTT ACL
(nats-server starts from a random member), so with one allowed and one denied member the
offers until the allowed one is selected are geometric: two on average, with no finite
guaranteed deadline. The 30s cap limits each refusal delay, not the total wait; a member
joining after the backoff has grown is not woken, and waking would not help since a woken
offer still selects at random. (An isolated run saw an allowed member joining at about 3s
receive the message at 81.1s, on delivery 11: an instance, not a bound.) Nothing is lost:
the message stays unacknowledged and keeps being offered. Once only allowed members
remain, the next offer goes to one, but an already scheduled refusal delay, up to the cap,
runs first. While pending, a handed-back message holds one of the group consumer's
`MaxAckPending` slots, so with the window full, later messages the remaining members are
allowed wait behind it without a deadline while only refusing members are selected.
Upstream NATS avoids this for deny entries by filtering denied queue members before
selection, which this broker cannot do because the selection happens on the service
connection; upstream NATS applies the allow entries only when it admits a SUB.

**Residual 13 - a starting broker's JetStream account-info reply was observable on
`_INBOX`. CLOSED 2026-10-20.** The service connection's
`CustomInboxPrefix("$MQTT.inbox")` puts the startup `AccountInfo` reply in the reserved
namespace, which the broker refuses for MQTT subscriptions and publications and the
recommended client ACL denies in both directions (`docs/ARCHITECTURE.md`).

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

The outgoing DUP flag is derived only from durably recorded send intent for this
identifier, never from the JetStream delivery count: the **unsent marker**, created with
the in-flight register in one atomic batch and consumed by a CONFIRMED delete after the
frame is admitted and BEFORE the first byte is written, and, since
[issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90), an output token the
register still carries beside a standing marker (`inflight_marker.go`;
`docs/ARCHITECTURE.md`, "Outbound in-flight registers"). A copy refused before tracking is
next offered DUP=0, and a broker that dies before intent is recorded re-offers DUP=0 under
the register's own identifier.

**Accepted conservative behaviour, stated rather than claimed away.** A broker that dies
AFTER intent is confirmed and before the socket write leaves the same durable state as one
that wrote, so recovery re-offers the same identifier with **DUP=1** and HOLDS it: Message
Expiry, an UNSUBSCRIBE drain's withdrawal and a Maximum Packet Size refusal may not
discard it as never sent, and on those three paths only the client's terminal
acknowledgement or the session's destruction releases it. The record proves intent, not
a physical write. A spurious DUP=1 is not a conformance failure: §3.3.1.1 makes DUP a
"possible redelivery" signal, never a receiver-side dedup instruction, and QoS 2 is
protected by the packet-identifier exchange.

**Cost accepted with it.** A Maximum Packet Size refusal of a RECOVERED possibly-attempted
exchange retains it whole (entry, register, source, identifier); it is re-offered and
refused at AckWait cadence, occupying one in-flight slot, until the client acknowledges it
or the session ends. A possibly-attempted exchange whose source was meanwhile acknowledged
or reaped by its Message Expiry TTL is reserved by recovery, cannot be re-offered, and is
held the same way across a restart, **and on the LIVE resume reap**
([issue #102](https://github.com/nberlee/mqtt-nats-broker/issues/102)), which retains the
identifier and its Receive Maximum slot: one identifier and one slot per such exchange.

**The same cost now covers a NEVER-WRITTEN message whose holder's output authority was
outstanding at recovery
([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)).** Recovery
classifies an ordinary register whose unsent marker stands but which still carries an
output token as possibly attempted, keeping the marker as deletion debt
(`docs/ARCHITECTURE.md`, "A late acknowledgement is bound before it arrives"), since the
token's holder, a displaced tenure among them, may still record intent and write. Where
the holder never writes (its token drains without intent, or its write is prevented, as in
[issue #123](https://github.com/nberlee/mqtt-nats-broker/issues/123)'s B-first ordering),
a message the client never received keeps its identifier and Receive Maximum slot; Message
Expiry, a drain's withdrawal, a teardown's purge and the void staging all refuse to
release it as unsent, and a later send delivers it with DUP=1. Over a Complete or Lost
source nothing sends it again, so it stays reserved until the client's acknowledgement or
the session's end. This is the price of two repaired failures, not a residual of either: a
PUBLISH a displaced holder legitimately wrote, whose delivery the successor then
cancelled, no longer loses the client's PUBACK, and a register covered by a void verdict
that recovery restores acting is no longer fenced from every retransmission. Since
format 3 this concerns the durable route (QoS 2): an ordinary QoS 1 delivery takes the
fast path, which keeps no register or output token.

**Two qualifications on that hold, neither conditioned on a rollout.** A consumer
teardown's purge no longer ends it: since
[issue #103](https://github.com/nberlee/mqtt-nats-broker/issues/103)
`purgeConsumerPendingLocked` reserves a possibly-attempted entry, and the void staging
records a never-transmitted verdict only for a register proven unsent. The reap's
reservation, unlike recovery's, **keeps** its source mapping, so drain enrolment can claim
a vanished source; the claim floor gets a pruning opportunity in the same resume, but a
claim staged by a live UNSUBSCRIBE after the reap has none before the next resume, and
neither is a guarantee. And **cross-broker authority over a live incarnation's identifiers
remains [issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100)'s**: this
gate reads local cached state and does not establish what a peer has consumed.

An exchange PROVEN unsent is discarded and completed. An intent delete whose result is
ambiguous (a generic delete failure included) writes and releases nothing; the next offer
re-attempts the same exact delete.

**Stated residuals.**

- **[issue #103](https://github.com/nberlee/mqtt-nats-broker/issues/103) — both routes
  release only on proof.** A teardown's purge and the void staging both ask
  `provenUnsentReleasableLocked`, so a possibly-attempted exchange keeps its identifier,
  its capacity charge and its uncollected durable owner register, and gets no
  never-transmitted verdict. A retained QoS 1/2 delivery's dispositions are its exchange's
  ("Retained delivery through the manifest" above); only a STAGED, never-admitted retained
  allocation is released at its ABANDONMENT, the one site that proves no bytes were
  written. A staged verdict also fences its own register in `beginSendLocked`.
- **[issue #103](https://github.com/nberlee/mqtt-nats-broker/issues/103)'s own accepted
  cost, stated rather than concealed behind
  [issue #104](https://github.com/nberlee/mqtt-nats-broker/issues/104).** When a consumer
  teardown overlaps an OPEN outbound PUBLISH send section, it preserves the entry and its
  owner register and schedules no later release. If first-send intent then fails
  DEFINITELY before any write, one packet identifier and one capacity charge **can** be
  retained despite proven non-transmission, and repeated occurrences **can** exhaust the
  session's outbound QoS 1/2 capacity.
  **[issue #104](https://github.com/nberlee/mqtt-nats-broker/issues/104) changes what ends
  it, and not by much.** A fresh recovery over a `Lost` source CONSUMES an ELIGIBLE
  surviving marker-present register (not drain-owned, unproven-affine, cancelled or
  retired), so the hold is released at the next resume. The memory release of the entry
  and its charge is under the session lock; the freshness fence and the drop loop govern
  only the durable cleanup, and the identifier stays excluded until the register's absence
  is confirmed ("Identifier exclusion outlives the entry" below), so a refused or
  unreached delete leaves the pair for the next resume. An entry whose transmission has
  not returned is condemned instead and keeps its charge until that send settles. A later
  same-object resume can also release the LIVE entry through
  [issue #102](https://github.com/nberlee/mqtt-nats-broker/issues/102)'s proven-unsent
  reap (a fresh recovery cannot: it installs no ack subject), and the Maximum Packet Size
  callbacks keep their own proven-unsent disposal. There is still no **prompt**
  reclamation for this window, and a possibly-attempted hold over a `Lost` source is held
  to the session's end.
- **Charging a reservation against a NEW connection's Receive Maximum is conservative
  broker policy, not a spec requirement.** MQTT 5.0 §4.9 re-initializes the send quota and
  Receive Maximum with each new Network Connection; this broker counts every outstanding
  exchange the custody ledger holds plus the scheduling entries it does not own
  (`receiveMaxOccupancyLocked`,
  [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) row 5).
- **A STAGED retained allocation whose disposition never runs, or runs after its hold has
  been swept, keeps its identifier.** `releaseRetainedSendAbandonedLocked` returns early
  when the hold is gone, and rebind sweeps a predecessor's owner-scoped inert holds before
  the displaced connection is closed asynchronously, so a late abandonment can leave the
  entry reserved though no bytes were written. Fail-closed and accepted: releasing on
  anything but the proof is the defect
  [issue #103](https://github.com/nberlee/mqtt-nats-broker/issues/103) removes.
- **[issue #104](https://github.com/nberlee/mqtt-nats-broker/issues/104) — an
  eligible release with conditional durable cleanup, and what each word
  excludes.** A proven-unsent register (by its unsent MARKER) over a *Complete* or *Lost*
  source is consumed by recovery: its entry is released and its identifier stays excluded
  until the register's absence is confirmed.

  **Eligible**: only a register reaching the routing site is a candidate, so a
  drain-owned, unproven-affine, cancelled or retired record is excluded from THIS arm
  (other arms may consume it on their own evidence; a drain-owned register is excluded by
  nothing else).

  **Conditional** applies to the durable half only: the register delete can be refused by
  the freshness fence on a same-exchange rewrite, can fail, or can be skipped when an
  earlier unresolved terminal advance ends the pass, with no crash required. Each leaves
  the pair for the next resume; convergence needs storage progress, not a bounded number
  of retries.

  **A possibly-attempted exchange over a Lost source is still reserved** until the
  client's acknowledgement or the session's end, as over a Complete one. Consumer absence
  is not client completion.

  **A never-sent message can enter that possibly-attempted population
  ([issue #123](https://github.com/nberlee/mqtt-nats-broker/issues/123)).** A displaced
  connection's send section still open across the takeover's certification can record
  intent (a confirmed delete of the unsent marker) although its sealed gate prevents the
  write. Where the certificate clears the token before the successor's recovery read (the
  A-first ordering), the successor classified the delivery proven unsent, its UNSUBSCRIBE
  withdraws the entry and lands the occupant tombstone, and the exchange is left at
  `Publish` with no entry and no AckRoute, its identifier and Receive Maximum capacity
  held by the custody ledger until the generation is discarded (no acknowledgement is
  forthcoming). In the B-first ordering
  [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)'s classification
  keeps the delivery and nothing is stranded. The source's state is as the witness
  observed it, never inferred from the recovered register carrying no `jsAckSubject`.
  Its fix needs an ordering design.
  **Accepted as a residual on 2026-10-12:** no
  owed delivery is lost (the message never left, and withdrawing a never-started delivery
  after UNSUBSCRIBE is permitted, MQTT 5 §3.10.4). The cost is one identifier and one
  Receive Maximum charge per affected exchange with no time bound; repeated occurrences
  accumulate, and at a Receive Maximum of 1 one occurrence stops further QoS 1/2 delivery
  to that session. This says nothing about genuinely transmitted messages, and the logged
  consumer counters establish neither source deletion nor eventual delivery. A flush of
  deliveries acquired together does not widen it: each section asks the output gate first,
  so per flush only a section already past that check when the seal lands can record
  intent after it.

  **A displaced subscription churns while its eviction is delayed
  ([issue #124](https://github.com/nberlee/mqtt-nats-broker/issues/124), accepted as a
  residual 2026-10-12).** While a takeover's eviction of the displaced broker's resident
  session is delayed, its still-live subscription keeps re-offering, each admission is
  refused against the moved entitlement, and its authority writes can starve the
  successor's authority-CAS advances. Completion stays owed and is retried: delayed, not
  lost. Shown only under a fixture's artificial eviction hold (~1,750 refused identifiers
  in ~15 s): neither a production rate nor an exhaustion proof, and no production
  eviction-latency bound is established.

  **Identifier exclusion outlives the entry, and its reclamation is bounded but not
  guaranteed**
  ([issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100)). Every route that
  removes local tracking while the durable slot's release is unconfirmed hands the
  IDENTIFIER's exclusion to the send hold. It charges **no** Receive Maximum capacity, but
  allocation needs a free identifier, so accumulated exclusions can exhaust the identifier
  space and stop allocation outright.

  **What is now promised**: while the session is connected and resident, every held
  exclusion is re-tested on a bounded cycle and lifted once every subject it binds is
  CONFIRMED ABSENT. **What is not promised**: any bound on how long a standing durable
  record holds an identifier, or convergence at all. The pass removes only an identified
  pending cancellation fence (through the gated door), so an exclusion whose record never
  disappears is retested forever. A pass budgets subject reads but processes whole
  identifiers (the last one's binds can take it past the budget), and its cycle scales
  with the distinct restrictions, so the capped retry delay is **not** a capped
  reclamation latency.

  **What does lift one**: terminal cleanup on a subject proven EMPTY, PUBLISH side
  (`recoverPublishTerminalSlot`) and PUBREL side (`finalizeTerminalSlot`); recovery's drop
  loops and the proven-unsent disposal through `settleRecoveryDropExclusion`; and a
  RECOVERED exchange adopting its own exclusion on a unanimous exact subject-and-nonce
  match. Each route takes the exclusion instance before its confirming read, and a
  reassertion advances it, so an earlier absence cannot discharge it. A successor
  occupying the subject does not lift it: that is the case the exclusion exists for.

  Of the six cases that had no prompt release, **the reclamation pass reaches three**,
  and none of the six needs a crash or a peer:

  - **A landed delete whose confirmation failed.** REACHED: the pass re-reads the subject
    and lifts on the absence recovery never re-derived.
  - **A handoff installed after its successor already finished.** REACHED: the subject is
    empty, so the next pass confirms it.
  - **A drain that retired from a non-completing phase.** REACHED WHEN THE RECORD GOES:
    the pass supplies the confirmed absence.
  - **A withheld PUBREL record.** NOT REACHED, correctly: the record stands, so no absence
    is provable, and repeated PUBCOMPs consume their debt without proving the slot
    released; the identifier stays excluded while the withholding persists (the pending
    PUBREL entry beside it charges capacity, the exclusion does not). Reachable only
    through a persisted affine reference this broker does not generate: failure
    containment.
  - **A retired register whose source completed, preserved by recovery.** NOT REACHED,
    correctly: `Retired` rests on the client's own PUBREC, so recovery preserves the
    register and excludes its identifier on every pass that finds it, cold resume
    included, while the client may still hold the identifier.
  - **A recovery drop of an ordinary record whose delete did not land, or was refused.**
    NOT REACHED while the record stands: the pass deletes no ordinary record, so the
    identifier stays out of fresh allocation until a later resume's drop lands or a later
    resume installs the surviving exchange, which adopts the exclusion (the "Second
    residual" below). A surviving pending fence can be deleted by the pass's fence step,
    lifting the exclusion, while the session is connected.

  Storage is proportional to the accumulated **distinct** restrictions, not to the 65,535
  map entries; only exact duplicates are suppressed. An identifier held too long is an
  availability cost, where one exposed while an exchange still owns it is a lost or
  duplicated message.

  **The reclamation pass reclaims IDENTIFIERS, not VERDICTS**, except that its fence
  step's confirmed delete forgets a verdict naming that fence. A void verdict whose
  register is gone, or never landed, without this broker's proof on the saved record (a
  crash or a takeover between that proof and the next session save) stays until a resume
  of the session lists no in-flight register at all and proves that none can still land
  (`docs/ARCHITECTURE.md`, "The verdict is keyed by nonce"). A session with some
  register standing at every resume therefore keeps such verdicts until its generation
  ends, and their number is not bounded. So does a session whose connections enable
  experimental shared QoS 2
  ([issue #300](https://github.com/nberlee/mqtt-nats-broker/issues/300)). Each costs one
  nonce on the session record, no identifier and no Receive Maximum slot ([issue
  #50](https://github.com/nberlee/mqtt-nats-broker/issues/50)).

  **A cancelled experimental affine delivery can still be served after its pending fence
  is disposed of ([issue #300](https://github.com/nberlee/mqtt-nats-broker/issues/300)).**
  For the supported classes (ordinary, supported shared, retained, and the recovery paths)
  [issue #121](https://github.com/nberlee/mqtt-nats-broker/issues/121) closed this: a
  serving generation's pending fence is deleted only behind a confirmed,
  entitlement-fenced authority advance and once no admission ladder of its nonce is
  running. The cost: one authority revision per such disposal (a concurrent operation pays
  one compare-and-swap re-read), and a fence whose advance cannot land, whose ladder has
  not returned, or whose session object has no current connection stays standing, its
  identifier excluded, until a later disposer can. The experimental affine (slot-only)
  class keeps the plain disposal: an affine admission paused past its ownership check, or
  an ambiguous affine pair committing after its placeholder was abandoned, can still land
  after its fence was disposed of, and with no surviving verdict a resume may restore it
  acting. That remainder is tracked in
  [issue #300](https://github.com/nberlee/mqtt-nats-broker/issues/300).

  **A foreign successor keeps the identifier excluded.** When an acknowledgement's cleanup
  finds a successor at a higher acquisition counter, the successor is preserved and this
  broker's obligation discharged, but the identifier is not freed: a drained action proves
  only that the ACTION drained, never that the client exchange completed.

  **A condemned open send keeps its capacity charge.** An entry whose transmission has not
  returned is condemned and counts against Receive Maximum until `endSendWith` settles it,
  so the memory release and the capacity coming back are not the same moment.

  **A marker-proven recovery drop rests on a classified snapshot, not on confirmed durable
  relinquishment.** If the register has since been rewritten, the stale delete preserves
  it; if the delete fails, the identifier stays excluded (the allocator skips it, so a
  wrap makes no admission attempt against that occupant) and the next recovery classifies
  what it finds. `condemnSendLocked` protects a LOCAL active section's reservation only,
  not cross-broker authority. This window is equally reachable through `Complete` after a
  TTL expiry and is
  [issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100)'s, not
  [issue #104](https://github.com/nberlee/mqtt-nats-broker/issues/104)'s.

**Residual, not a defect.** A message that WAS transmitted and is redelivered under a
FRESH identifier (the drain re-offering a completion whose acknowledgement save failed,
after the PUBACK released the original identifier) carries DUP=0 on its first send under
the new identifier: that identifier's pair records no transmission, and `drainClaimed`
does not force DUP. Honest per identifier and harmless to a conforming receiver
(§3.3.1.1).

**Residual: a QoS 1 re-offer dispatched before its acknowledgement landed (2026-10-15).**
A QoS 1 source re-offer JetStream dispatched before it processed the source's
acknowledgement can reach admission after the terminal-source suppression was released and
is delivered again, after the client's PUBACK, with a fresh packet identifier and DUP=0:
the at-least-once duplicate a QoS 1 receiver must tolerate. The terminal release runs off
the delivery goroutine (docs/ARCHITECTURE.md, "An acknowledgement's release never runs on
the delivery goroutine"), so re-offers processed while the suppression is held meet it,
but no ordering barrier exists between a delivery callback and the acknowledgement's
confirmation. It is reachable whenever the release outlasts AckWait (observed under CPU
starvation at a 500 ms AckWait), and **at the 30 s default it needs only a backlog**:
JetStream pushes up to MaxAckPending (1024) offers at once, and every one waiting longer
than AckWait is re-offered. A re-offer of a source THIS SESSION acknowledged is declined
at allocation and re-acknowledged (docs/ARCHITECTURE.md, "An acknowledged PUBLISH is not
sent again"). What remains: a source acknowledged by another session or broker (a
takeover, another shared-group member), evicted from the session's bounded record (1024
sequences per durable, 64 durables), or re-offered after a restart (the record is in
memory). QoS 2 is not affected: its retirement suppression carries the exchange past the
source acknowledgement.

**Second residual: a recovery drop whose register delete never lands keeps its identifier
from fresh allocation while the record stands.** Recovery drops a cancelled register whose
own unsent marker stands with no recovered output token, a marker-proven register (own
marker, no recovered output token) over a source nothing can re-offer, and a pending
cancellation fence. Every candidate's identifier is excluded before allocation opens and
lifted only on the subject's confirmed absence. What a delete that never lands leaves
depends on how far the gated door got:

- **After the withdrawal** (an ordinary register at Publish). The door ends the exchange
  as `WithdrawnUnsent`, rewrites the register as this allocation's cancellation tombstone,
  then deletes it (fire-and-forget for an unverdicted nonce, confirmed for a verdicted
  one). A lost delete leaves the tombstone and marker over an exchange that owes nothing
  more and sends nothing further; the next resume drops it again, and a verdicted one
  keeps its verdict until its delete is proven.
- **Refused, or the withdrawal never landed.** The door refuses when the exchange cannot
  be read or is missing, when the marker no longer reads as this allocation's, or when the
  register moved, and returns without deleting when both withdrawal attempts resolve as
  never landed. The pair stands, its exchange at Publish keeping its Receive Maximum
  charge (at a Receive Maximum of 1 that alone stops new QoS 1/2 admissions), and the next
  resume classifies it afresh: a cancelled or verdicted register with its own marker is
  dropped again whatever its source, as is an uncancelled, unverdicted one whose source is
  still classified never re-offered. One whose source state cannot be read is treated as
  possibly re-offered: with its own marker and no recovered output token it is installed
  as unsent under the same identifier, restoring it emits nothing, and a payload later
  reaching it is sent with DUP=0,
  correctly, since the marker proves the PUBLISH never went out (over a never-re-offered
  source, only a payload already dispatched to a callback, which the consumer's deletion
  does not retract; [issue #104](https://github.com/nberlee/mqtt-nats-broker/issues/104)).
  A register whose marker is gone, or which carries a recovered output token, is reserved
  as possibly attempted and next sent with DUP=1. An ordinary register without its
  exchange is a shape admission never writes: with a complete inventory excluding its
  lineage recovery reserves it opaque; where a surviving duty still names the missing
  exchange (custody uncertainty) recovery may hold it provisionally with its source
  mapping. Either way new outbound QoS 1/2 allocation is withheld for the session.
- **A withdrawal whose landing is unknown.** Its batch writes the tombstone and
  `WithdrawnUnsent` together, so the record is either the tombstone over an ended exchange
  or the pair as it was, its exchange keeping its Receive Maximum charge; the custody
  dispatcher retries the withdrawal while the session is connected.
- **A pending fence.** Its delete is always confirmed, and a surviving fence is retried by
  the reclamation pass's fence step while the session is connected.
- **Experimental affine (slot-only,
  [issue #300](https://github.com/nberlee/mqtt-nats-broker/issues/300)).** There is no
  exchange to withdraw, so a lost delete leaves the pair. The next resume checks the
  affine copy against its source: a complete source keeps a marker-proven drop; a live
  source proving the exact copy goes on to the ordinary classification, so a genuine
  cancellation is dropped again; a lost or unreadable source, or a live one naming another
  copy, makes the source's group unowned, a recovery-opaque reservation that removes its
  source mapping and withholds new outbound QoS 1/2 allocation for the session.

A marker-proven drop's delete is also declined on a same-exchange rewrite, leaving the
marker, so the next resume reclassifies the rewritten record. The orphan-marker sweep is
not a backstop for any of these: it reaps a marker whose register is absent or belongs to
another exchange and preserves a same-exchange pair. Terminal cleanup does NOT tolerate a
lost delete: it confirms the register delete before reaping, and reaps nothing otherwise.

The experimental affine QoS 2 path shares the one derivation site, so it inherits the fix;
its own parked ordering defect (below) is unrelated. See
[issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76).

### Outbound QoS 1/2 delivery rate per subscriber: a measured ceiling

**Since format 3 an ordinary QoS 1 delivery is not under this ceiling**
([issue #244](https://github.com/nberlee/mqtt-nats-broker/issues/244); `docs/ARCHITECTURE.md`,
"The QoS 1 fast path"). Measured 2026-12-14 against `main` at 7797874 (every message
delivered once, in publish order): QoS 1, one subscriber, 500: 2,452-6,153 msg/s
standalone and 12,386-12,451 on R3; four subscribers, 200 each: about 39,500 msg/s in
aggregate on both rigs; 1.1-1.4 JetStream requests per delivery against 61-80. Its rate
falls when offers arrive one per dispatch callback (each then waits for a checkpoint
snapshot write and a NAK round trip: 718-1,964 msg/s standalone, 2,362-2,596 on R3); the
first fresh offers on a consumer of each connection also wait for its source verdict, and
each PUBACK's source confirmation is serial for its settlement.

**Residual, stated with its measurement.** Stored QoS 2 messages, and QoS 1 messages off
the fast path (shared subscriptions, retained replay, and the register-backed routes "A
fast-path QoS 1 allocation is sent at most once per connection" names), reach one
subscriber at roughly 25-100 messages per second, against several hundred for stock
nats-server's MQTT listener on the same storage. Shared QoS 1 deliberately stays on this
register-backed route (owner decision, issue #244 stage 2), measured at about 55 messages
per second on a serial MQTT 5 backlog. The number of commits is the design's:
each delivery is admitted through the outbound obligation authority (docs/ARCHITECTURE.md,
"The outbound obligation authority"; fresh deliveries are admitted and acquired several
per batch, "A subscription's fresh deliveries are admitted in batches"), and every such
delivery still makes one atomic commit of its own at its completion (one per PUBACK, on
the client's read loop), followed by serial reads, the source settlement and the register
reclamation. Standalone the completion's atomic commit is a substantial part (about 7 of
the 19 ms a PUBACK held the read loop; atomic batches measured about 6 ms against 0.36 ms
for a plain store write); on R3 the write measured 1.3 ms and the write boundary's
sequential member reads made up most of the time.

On an R1 file store without `sync_interval: always`, much of what each commit costs is
nats-server's: v2.15.4 syncs a batch's staging store before the commit ("CONNECT latency on
an R1 file-backed session stream" below). In the owner's comparison on 2026-12-24, on a
local NVMe disk, removing only that sync (the open fix PR
[#9095](https://github.com/nats-io/nats-server/pull/9095)) took QoS 2 to one subscriber
from 47.7 to 212.2 msg/s and shared-subscription QoS 1 from 120.8 to 424.1 msg/s.

Measured with `make bench-outbound` on 2026-10-28 (one machine, embedded JetStream on local
disk; burst published and acknowledged before the subscribers read; every message
delivered, first deliveries in publish order, every QoS 2 exchange completed and every
consumer settled; no row delivered a message twice or retransmitted one; three interleaved
runs, medians), against the tree before batched admission (6548ed9):

| Case | Standalone | Three nodes, R3 | 6548ed9 (standalone / R3) |
|---|---|---|---|
| QoS 1, one subscriber, 500 | 60.6 msg/s | 89.5 msg/s | 25.3 / 46.1 |
| QoS 2, one subscriber, 200 | 25.6 msg/s | 33.1 msg/s | 14.1 / 20.9 |
| QoS 1, four subscribers, 200 each | 104.2 msg/s in aggregate | 215.1 msg/s in aggregate | 42.0 / 123.3 |
| QoS 1, one subscriber, 20 at rest after 300 | 41.1 msg/s | 52.1 msg/s | 24.1 / 31.1 |

Remeasured 2026-10-30 after the write boundary began reading what it re-reads in one
pipelined request (docs/ARCHITECTURE.md, "The boundary reads what it re-reads in one
request"): QoS 1 burst of 500 at 66.1 msg/s standalone and 109.7 on R3, still far below
stock nats-server. A QoS 2 delivery's PUBREL acquisition still CASes the authority record
a flush's acquisition also CASes, so the two still contend
([issue #132](https://github.com/nberlee/mqtt-nats-broker/issues/132)).

**A takeover re-offers what the old connection's delivery callback had not started**
(docs/ARCHITECTURE.md, "A retiring incarnation stops its delivery callback's work"):
offers held but not processed, deliveries not yet admitted, and admitted ones not yet
acquired or written are left to JetStream, NAK'd forward when a resumed session frees a
slot or re-offered at AckWait. A takeover still waits for the one step in progress (an
admission or acquisition attempt and its settlement, or a write); with three overlapping
subscriptions and 16 queued messages a clean-start CONNACK took a median 108 ms, p95 153,
maximum 188 (187 / 274 / 344 pinned to one core).

**The identifier walk no longer re-detects a corrupted duty it has validated before**
(docs/ARCHITECTURE.md, "The walk remembers a position's identity, never its state"). A
duty record rewritten out of protocol or corrupted after it was cached is not re-detected
by that walk; the census still reads every position. A restore of the stream under
running brokers would leave stale identities the same way, so a restore requires every
broker stopped.

**And a subscription can stall.** An admission, or a flush's batched acquisition, that
loses only to stale expectations is re-attempted for its connection's life rather than
abandoned (an abandoned offer's re-offer arrives behind later messages, next section). A
subscription whose admissions or acquisitions keep losing stops delivering until they win
or the connection closes; the session's background authority writers stay yielded
meanwhile, and a stalled acquisition keeps its flush's sections open and their
identifiers reserved. A QoS 2 burst stalls delivery this way temporarily: the
subscription loses to the session's own PUBREL acquisitions, leaving 1-6 s pauses between
bursts of receipts
([issue #270](https://github.com/nberlee/mqtt-nats-broker/issues/270);
docs/ARCHITECTURE.md, "A QoS 2 burst is where it shows").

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

**A demonstrated defect, not a residual or a fixed item**
([issue #75](https://github.com/nberlee/mqtt-nats-broker/issues/75)). The 2026-09-02 scope
decision removed the affine path from the supported alpha, so it is not an alpha blocker;
it is gathered under [issue #300](https://github.com/nberlee/mqtt-nats-broker/issues/300).
The path is to be deleted (`docs/ARCHITECTURE.md`, "Decision: a shared QoS 2 delivery is
elected and stored in one batch"). The cause was never found, so its replacement has to
pass the same ordering assertion.

Same-topic QoS 2 messages delivered to a Shared Subscription member through the affine
path can reach the client **out of publication order**, reproduced from a single
publishing client on one connection; the rate is load-sensitive, which does not establish
that load is necessary. This is not a bare MQTT violation (MQTT-4.6.0-5 is conditional on
an *Ordered Topic*, MQTT-4.6.0-6 covers only Non-shared Subscriptions, and §4.8.2 does not
extend it to Shared Subscriptions), and this file makes no global conformance-level
ordering claim (only the Receive Maximum prompt-release path has one), but the
affine path's second carrier (copies through a `$MQTT_Q2AFF_*` consumer on `$MQTT_out`)
**violates the intended property** of the previous section rather than being excluded
from it. Its parked status is a product-scope decision, not a claim that the behavior is
acceptable. Scope as established: the affine shared-subscription delivery path. Plain
subscriptions' reordering through admission abandonment (previous section) is a different
mechanism, and no other claim is made about them.

**Cause untested**; three candidate mechanisms are refuted in
[issue #75](https://github.com/nberlee/mqtt-nats-broker/issues/75): read it before
proposing a fourth, and do not weaken the ordering assertion that caught it. **A passing
experimental suite means
[issue #75](https://github.com/nberlee/mqtt-nats-broker/issues/75) did not trigger in
that run**, not that the defect is closed; a failure is accumulated under
[issue #300](https://github.com/nberlee/mqtt-nats-broker/issues/300) and does not
invalidate the supported-alpha conformance result.

### Orphan reconciliation retains session-generation state without retirement proof

**[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) unit 2.** Every
orphan-sweep arm that can still destroy live session-generation state requires the
candidate generation to read NONCURRENT in its client's authority (outstanding or
retired, or of a lifecycle the registry reads RETIRED;
[issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)), and without that
proof it RETAINS: nothing this broker can see distinguishes a dead generation from one
live on ANOTHER broker with no record, and destroying the latter is payload loss.

**Three resource classes are retained where the proof is not observable:**

- a NONTERMINAL inbound QoS 2 hold on `$MQTT_qos2in`, carrying a full application payload,
  together with the `discarded` fence that is not written for it;
- an absent-generation in-flight register in `$MQTT.inflight.`;
- a `$MQTT_PUBREL_*` consumer on `$MQTT_out`, with every interest-retained PUBREL it
  holds.

**The retention lasts while the generation reads current or its standing cannot be
read.** A noncurrent generation stays provable while its authority stands and, once its
lifecycle retired, from its registry shard, never deleted within the recovery epoch. A
restart, or eviction from the bounded positive-only memo, costs only a read.

**Cleanup that does NOT need the proof still runs**: once the payload is authoritatively
absent, an unchanged exact-sequence release claim is deleted, and a terminal tombstone is
reaped (confirmed delete, then an authoritative absence read, then the claim). Neither
eliminates the post-proof paused-releaser residual recorded elsewhere in this document.

**One arm is deliberately UNGATED and out of scope**: `discardAbsentWinnerClaim`, which
commits `Discarded` for an affine winner whose record is absent; it is affine assignment
mutation, accumulated under
[issue #300](https://github.com/nberlee/mqtt-nats-broker/issues/300) by
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s 2026-09-02
supported-scope ruling. The census of gated arms is today's enumeration and is **not**
claimed to stay complete: no structural inventory guard enforces it.

**The retained population also costs recurring WORK, bounded per pass but not per
rotation.** The PUBREL arm discovers RETIRED PUBREL names on the in-flight walk, at most
the walk's 512 record reads and 128 session reads and consumer lookups per pass; the
rotation covers the whole `$MQTT.inflight.` record population and every RETIRED
`$MQTT_out` name costs one lookup per rotation for the life of the epoch. So a consumer
resurrected under a spent name waits up to one rotation, and a rotation grows with
history. Eventual visitation holds only for an append rate the pass can serve against
both budgets; fairness against an outrunning arrival rate is not claimed. The complete
session-record walk the other arms need is a separate, also unbounded, per-pass cost.

**Why this is accepted.** A leak is preferred to a loss (as course E below). No bounded
variant exists: waiting longer does not distinguish a dead generation from a live remote
one; only the authority's standing does. No stream gains a `MaxAge` or a message limit
for this, because their bound is implemented by deleting the acknowledged payload.

### The orphan sweep no longer reclaims an affine consumer by absence, and the leak is accepted

**[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) course E.**
`deleteOrphanQ2AffConsumers` was removed outright: the sweep's candidate-reclamation route
no longer deletes a `$MQTT_Q2AFF_*` consumer, and nothing guarded replaced it.

**Scope of that statement.** Teardown-marker adoption still runs `deleteTeardownTargets`,
which deletes `t.q2AffDur`, so a sweep pass can still cause an affine consumer delete.
That route is pre-existing and **not** claimed race-free: a won `claimTeardown` does not
fence a stale same-affine-generation peer's `beginQ2AffOp` and create-only claim CAS, so
`discardQ2AffClaimsFor`'s scan can be outrun. That window belongs to
**[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)**, with the
proof-to-ack residual below behind its second half.

**No guarded version exists**: `$MQTT_out` is interest-retained, so deleting an affine
consumer destroys the acknowledged QoS 2 payloads it holds, and no positive authorization
is available (a record re-read cannot distinguish "no session" from "a live session whose
record is absent"; generation standing is keyed by session, not affine, generation).

**What leaks is an unbounded CORRELATED population:**

1. the `$MQTT_Q2AFF_*` consumer;
2. its interest-retained copies on `$MQTT_out`;
3. the claims on `$MQTT_qos2assign` whose copies remain present (`reapable` requires
   both `SourceAcked` and the copy authoritatively absent). The surviving
   `discardAbsentWinnerClaim` keeps **creating** this population.

There is **no automatic consumer backstop**: the affine consumer's `InactiveThreshold` is
deliberately zero and `$MQTT_out` refuses any `ConsumerLimits.InactiveThreshold`.

**The qualifiers are load-bearing.** Successful teardown (`deleteTeardownTargets` still
deletes `t.q2AffDur`), rollback and a successful unwind remain authorized deletion routes;
their claims become reapable **once `SourceAcked` is also proven**. **Adoption is not a
deletion route** but is not inert: a completed delivery after it
(`mqttFinishQ2AffineDelivery`), or `settleRetiredAffineRegister` on retired-register
evidence, records completion, confirms the copy acknowledgement and reaps the claim. The
claim sweep revisits such a claim every pass but cannot itself remove a present copy.

**One class has no backstop at all**: every authorized cleanup route that **fails** after
dropping the durable or in-memory reference, with no retry anchor (known members: the
unused-path unwind's `dispose` failure arm, `finishQ2AffineUnwind`'s failed consumer
delete, provisioning rollback's failed minted-consumer delete). Each logs that the
consumer is retained and must be removed by hand.

**Why this is accepted.** The alternative is an unclosed destruction path for acknowledged
messages, which also manufactured
[issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)'s claim-without-copy
precondition; [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) takes the
same trade for the session classes (previous section).

### A retirement refuses rather than disposing under a live owner

The incarnation completion lease ("The incarnation completion lease" in
`docs/ARCHITECTURE.md`,
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)) re-mints the
generation only under a permit proving no client is bound and the incarnation's owners
have drained.

[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s fix adds three
residuals: the no-licence half of the deleted-record shape (the deleted-record bullet
below), the orphan-reconciliation
retention leak with its unbounded discovery cost (its own section above), and the
**take-to-durable-handoff window** on the licensed retirement's Will: an abnormal exit
after `mqttTakeWillLocked` has consumed the Will but before it is published or durably
enqueued loses it. That window is deliberate: the Will backstop on that route recovers an
exit BEFORE the take and is a no-op after it, closing the remainder (a claimed/completed
handoff with a stable outbox identity) was refused as disproportionate, and production has
no post-take abnormal-exit source on this route (a real uncaught panic ends the process).
The pre-existing **post-proof paused-releaser** residual on the inbound QoS 2 release path
is narrowed but NOT eliminated: a releaser that has passed the classifier and then pauses
can still fan out while a peer completes and reaps the same exchange.

Three stated consequences of the mechanism:

- **A clean-start takeover is REFUSED while the incumbent has work outstanding.** A wedged
  owner (a route blocked in a synchronous socket write, or one waiting out a JetStream
  request's own timeout) holds its lease until the drain ceiling, which reopens
  admission, leaves the incumbent bound with its Will, socket, expiry and disconnect state
  untouched, and refuses the contending CONNECT: a v5 contender gets a CONNACK with reason
  **0x89** and a Reason String, a 3.1.1 one the close. The client retries and succeeds
  once the work completes. Availability degrades; nothing is disposed under a live owner.
  The displaced socket is deliberately NOT closed by that arm
  ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)).
- **A displaced packet parked at the admission boundary is answered by nothing.** If the
  transition completes, the parked route is cancelled and its connection closed without a
  protocol response.
- **A clean session's discard can be DEFERRED past the disconnect.** `[MQTT-3.1.2-6]`'s
  discard is still performed, but when the incarnation has not drained by the ceiling it
  is parked and completed by the drain or by the next CONNECT for that client ID, before
  anything else. Meanwhile the session is resident but **non-resumable** (no session
  present, state discarded before reuse): a client observes a slower CONNECT, never
  resumed state from a session it asked to have discarded.

**A JetStream timeout abandons the WAITER, not necessarily the queued operation.** The
retirement waits for local execution (a route, a delivery callback, a timer fire) only.
An operation already handed to the transport is not held back; it is safe by its target:
an incarnation-scoped or per-consumer-unique name a successor cannot recreate, an exact
stream sequence, a record write whose timeout marks the write uncertain (refusing the
discard until a readback classifies it), the documented shared-group residual, or
ordinary application semantics for a user subject.

The teardown-owned release of shared group durables is **outside** this boundary: it is
retirement work created after the displaced incarnation has drained, and its
`CONSUMER.DELETE` is issued only for an incarnation the group record has moved into
`retiring`, whose incarnation-qualified name no successor reuses.

### Shared-subscription QoS 2: affinity holds, against a non-atomic proof

A QoS 2 message the broker has started sending to a Shared Subscription member stays with
that member: a durable assignment claim on `$MQTT_qos2assign` (create-only CAS per
`(group durable, source stream sequence)`) elects the owner, and the message is copied
onto the owning session's generation-scoped `$MQTT_out` subject, read by a durable only
that generation can read (`internal/mqtt/qos2_shared_affine.go`). UNSUBSCRIBE,
disconnect, or being the group durable's last holder no longer re-offers it to another
member; the exchange completes with the client it began with; if the owner's session ends
the message dies with it, which MQTT 5.0 [4.8.2] permits.

**Out-of-band consumer destruction is marked `Lost`, not hidden.** If the session's
affine consumer is destroyed out of band, interest retention deletes its copies, and each
affected assignment is marked `Lost`: terminal and deliberately **not** reapable, so the
record survives for an operator. `Lost` is what the broker can prove, not what happened:
the client's PUBREC is answered before the copy acknowledgement is recorded, so a client
may have acknowledged the PUBLISH; the stored PUBREL names its assignment, and resolving
it on resume records `PubRecProven`, which outranks `Lost`.

**The marking is not automatic.** `Lost`'s only writer, `recoverQ2AffClaims`, runs on
**the owning session's own resume**; a session that never resumes (an expiry interval of
`0xFFFFFFFF` permits that) leaves it unmarked
([issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)). For an assignment
that never reached `materialized`, a contender restores the destroyed consumer from the
winner's record and materializes onto it. For one that DID, nothing is restored and its
source is re-offered forever (the group consumer sets no `MaxDeliver`): that is
[issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)'s **residual 8**.

**[issue #69](https://github.com/nberlee/mqtt-nats-broker/issues/69), closed, with a
re-scoped guarantee.** No reaper deletes a claim on a copy reading older than its own last
write; no actor writes an incarnation-specific fact onto a claim incarnation it did not
observe; every copy a materialization attempt proves present is withdrawn once that
attempt proves no claim of its own incarnation remains. The withdrawal is a
**compensation, not an arbitration** (a RE-SCOPE of the same kind as
[issue #67](https://github.com/nberlee/mqtt-nats-broker/issues/67)'s: claim and copy live
on different streams), so the copy is RETAINED when the attempt crashes before
withdrawing, when the delete is unconfirmed (definitely or indeterminately), or when the
final claim observation is indeterminate. Such a copy is removed by the winner's ordinary
teardown, or by the delivery gate disposing it on redelivery once a LATER incarnation
holds the claim subject; no orphan-sweep pass deletes the consumer
([issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) course E). Otherwise
it is retained until an operator removes it or
[issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)'s stream-identity
remedy licenses collecting it. A retained copy is never published.

A failed incarnation-fenced `AffineDone` write after a successful PUBREC leaves a retired
register, the claim and the copy; orphan reconciliation collects that triple even under a
live session record (records `AffineDone`, confirmed-deletes the copy, reaps the claim,
deletes the register last). Terminal claims of a live generation are likewise reaped.

**Open in that area:**

- **A `materialized` assignment whose copy is gone** still waits for its owner
  ([issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)'s residual 8);
  re-storing a replacement copy is refuted.
- **A NONTERMINAL claim of a live generation whose source is authoritatively gone** is
  reconciled only by its owner's resume: no fact an owner-independent pass could write
  is both true and terminal. The claim, and any copy a late materializer gives it, are
  retained until the owner returns.
- **On the owner's own path the window is narrowed, not closed.** In
  `recoverQ2AffClaims`, between the final copy read and the CAS (up to three load-and-CAS
  attempts), a dispatched materializer can store a copy the transition then discards.
  `moveStartedSharedQoS2` dropping an expired message before electing or storing narrows
  it further.
- **Shape refusal runs one way.** Every checked transition and reap refuses a record
  failing `q2AffShapePrecheck` before any mutation, but a self-consistent record no
  supported writer emits may pass and be interpreted (none exists under the compatibility
  boundary); an `AffineDone ⇒ materialized` invariant is not assertable, since the
  delivery gate's `Discarded` arm records `AffineDone` first.

**[issue #67](https://github.com/nberlee/mqtt-nats-broker/issues/67): the broker does not
release a source against a store response.** Every route to the group source's
acknowledgement proves the copy with a presence check and authorizes the release from
`copyPresent ∨ AffineDone ∨ Discarded ∨ Lost ∨ SourceAcked`, refusing otherwise; a claim
left nonterminal by that refusal is
**[issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)**'s to resolve.

**The stated residual: a consumer deleted between the final proof and the ack.** The
proof is a fresh but **non-atomic** observation, and `CONSUMER.DELETE` carries no
precondition. If, after a broker proves the copy present on
`$MQTT.out.q2.<hash>.<gen>.<claim-hash>`, anyone deletes `$MQTT_Q2AFF_<hash>_<gen>` before
the confirmed group ack (`confirmSourceAckAndRecord`) commits, the source is released with
no copy. The window spans the proof, any `claimed`→`materialized` load-and-CAS
(`mqttQ2AffClaimAttempts`, up to three attempts; only the contender's foreign-materialized
arm skips the load entirely) and the ack. Such an assignment is left `materialized` with
no copy and no `AffineDone`, which `recoverQ2AffClaims` records as `Lost` on the owner's
next resume, subject to the resume caveat above
([issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)).

That discrimination holds **while the owning session record still exists**. If the record
disappears first, teardown and out-of-band destruction look identical, so orphan
reconciliation records `Discarded` (permitted by MQTT 5.0 [4.8.2]) rather than `Lost`; a
loss that occurred before the record vanished and that no broker recorded may not be
recoverable. A committed `Lost` is removed only by a `PubRecProven` a surviving PUBREL
licenses. A discarded assignment is retained until the source is proven closed, so a
redelivery can never elect a second winner.

**What remains in this section**: the out-of-band consumer destruction above, whose `Lost`
marking depends on the owner resuming
([issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68)'s residuals 1 and 8),
and [issue #67](https://github.com/nberlee/mqtt-nats-broker/issues/67)'s non-atomic span
between the final copy proof and the source ack, both without a bound.

A `Lost` recorded for `materialized ∧ ¬AffineDone ∧ copy absent` after a PUBREC the client
already answered is untruthful but not a deviation: the handshake completes from the
independently persisted PUBREL. `Discarded` is not recorded for that undifferentiated
shape because it could deprive a client still owed the PUBLISH (`[MQTT-4.8.2-4]`). The
stored PUBREL carries a bound `(claim subject, copy subject)` reference that
`reconcileQ2AffPubRelProofs` resolves on resume before any loss is inferred; the resulting
`PubRecProven` outranks `Lost` in either arrival order. PUBCOMP does not acknowledge such
a PUBREL while its proof is unrecorded and keeps the packet identifier reserved meanwhile;
a duplicate PUBREL record under an identifier tracked by a different record is discharged
first. The loss diagnostic is provisional: emitted only for a verdict that landed, and
explicitly retracted by a later proof; the record, not the log, is the authority.

**Five residuals remain, each with its mechanism rather than a bound it does not have.**

- **A whole-bundle reset destroys the proof.** The PUBREL and the copy identity it names
  live on `$MQTT_out`, so a reset takes both and a surviving `Lost` can no longer be
  corrected. Recreating `$MQTT_out` ALONE is refused at startup
  ([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)); what remains is
  the accepted-data loss a reset causes by construction.
- **The reconciliation is not atomic with the consumer deletion.** A broker still serving
  the retiring generation can store a proof-bearing PUBREL after teardown's proof scan and
  before its consumer delete; that record dies with the consumer and a `Lost` already on
  its claim is uncorrectable. Closing it needs a durable mechanism (a stale-serving
  predicate for the retiring AFFINE generation, which
  [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s closure does NOT
  supply; a retention handoff for proof records; or a claim-side "PUBREL owed" intent).
  A store-then-verify read is refuted and must not be re-proposed.
- **A teardown carrying a MALFORMED carrier still loses it.** Teardown reconciles every
  stored PUBREL's proof before deleting the consumer and fails closed on an incomplete
  walk or unreadable claim, but a reference this broker does not write names no
  assignment; it is destroyed with its consumer, with a diagnostic, and its claim is
  `Discarded`, which MQTT 5.0 [4.8.2] permits.
- **A permanently unreadable claim, or a malformed carrier, defers rather than
  resolves.** Recovery writes no loss verdict for that incarnation and PUBCOMP withholds
  its acknowledgement, holding one packet identifier and one Receive Maximum slot until
  the record is readable: an availability cost. Only this broker writes those headers, so
  a malformed one is corruption or direct backend manipulation.
- **An authoritatively ABSENT claim is acknowledged, not withheld.** That is not
  fail-closed: with no record nothing can be reported untruthfully, and withholding would
  hold the exchange forever.

**Residuals of on-behalf restoration itself.** A contender restoring a destroyed consumer
refuses, storing and acking nothing, on: a record whose `Q2Aff` is not exactly the
canonical provisioning shape or has out-of-bounds variable fields; a teardown marker; an
indeterminate consumer lookup or stream read; a nonzero
`ConsumerLimits.InactiveThreshold`; an unconvergeable immutable mismatch; a second
storage conflict after one bounded retry. The owner's recovery likewise declines to retry
while `$MQTT_out` carries a nonzero `ConsumerLimits.InactiveThreshold`, so a limit an
operator sets after startup keeps an inert provisioning failure, not a reapable durable.

That read is not atomic with the retry. If the owner's create meets the `MemoryStorage`
immutable conflict, `$MQTT_out`'s `ConsumerLimits.InactiveThreshold` is then mutated from
zero to a **positive** value (`validateOutStream` refuses it at startup), and the retry
lands server-side with its response lost, a client that stays disconnected past that
threshold has the durable and its copies reaped: **the same fate an ordinary owner create
already meets under that post-startup mutation**. Closing it is not available: consumer
create carries no precondition.

Contender-side refusals leave debris: the teardown check narrows but does not close its
race, and **nothing reclaims a recreated affine durable by reference any more**
([issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) course E removed
`deleteOrphanQ2AffConsumers`). A stream update between the inactivity pre-check and the
create leaves, when positive, a durable that limit later reaps, and, when **negative**, a
timerless durable that only an authorized teardown deletes, with **no sweep fallback**
(the course-E leak): a session that never reaches an authorized teardown keeps it until
an operator removes it. Restoration can also keep nothing while `$MQTT_out`'s duplicate
window holds the copy's stable `Nats-Msg-Id` from an earlier no-interest store; the
validator waives `Duplicates`, so that bound is operator-configured.

Packet-identifier continuity across a broker restart or failover is **not** a deviation
on any outbound path: a started delivery's identifier is durable and restored before the
redelivery. See "Outbound in-flight identifiers" below.

**Scope.** Affinity is enforced by the brokers that consult `$MQTT_qos2assign`, which is
every broker serving the account, since they all run this tree (see the Compatibility
boundary). A broker that did not consult the claims could redistribute a started delivery,
and no runtime capability gate would stop it (a possible follow-up, not a mixed-fleet
accommodation).

**A record whose shared QoS 2 membership carries no affine generation is refused, and
nothing reclaims it.** Only a pre-release development broker could have written it; a
persisted shared QoS byte outside 0..2 is refused the same way. Both are refused at
CONNECT, in the startup expiry sweep, at a fired expiry timer, and by the sweep's shared
validator (see "Session-affine shared-subscription QoS 2" in `docs/ARCHITECTURE.md`):

- The record is never resumed, rewritten, claimed or deleted, so it and any consumers it
  names persist; that is the stated recovery, not an oversight.
- **The affine half of the orphan QoS 2 sweep is suspended account-wide while it is
  present, and only that half**: `reconcileOrphanQ2AffClaims` is suppressed for every
  session in the account, permanently, with a warning naming the recovery on every pass.
  (The retired affine **register** arm is not behind the gate.) **Inbound QoS 2 holds,
  outbound in-flight registers and PUBREL consumers keep being reclaimed.** A record whose
  *identity* cannot be established (undecodable, unattributable, or a malformed `Gen`)
  still aborts the whole pass. Either way the recovery is: stop the account's brokers and
  reset the broker-owned `$MQTT_*` streams, all seven, which are one recreation unit.

Plain (non-shared) subscriptions no longer drop an unacknowledged QoS 1/2 PUBLISH
on UNSUBSCRIBE — see the next section.

### UNSUBSCRIBE completes what it started

An UNSUBSCRIBE that leaves started QoS 1/2 deliveries behind converts the consumer into a
**drain** (`internal/mqtt/unsub_drain.go`): started deliveries keep being redelivered and
completed, later messages to the filter are discarded, as [MQTT-3.10.4-3] requires, across
a disconnect, a restart and a failover. Only deliveries actually put on the wire are
drained (one withheld by the in-flight cap is discarded); a re-SUBSCRIBE to a draining
filter reclaims the drain. A fast-path QoS 1 delivery
([issue #244](https://github.com/nberlee/mqtt-nats-broker/issues/244)) is owned by the
QoS 1 checkpoint, not a drain claim: the drain stays, restricted, and its packet
identifier is held until the client's PUBACK settles its source; after a crash the
checkpoint restores it at that identifier and the drain resends it with DUP set.

Residuals:

- **Offline backlog.** A drain's durable keeps interest while the session is disconnected,
  so messages accumulate in `$MQTT_msgs` until the next connection discards them or the
  drain is reaped; bounded only by the Session Expiry Interval and storage capacity
  (stream limits on `$MQTT_msgs` are refused at startup).
- **Stream-level consumer inactivity limits.** Where `ConsumerLimits.InactiveThreshold` on
  `$MQTT_msgs` is set, or cannot be read, the broker **refuses to drain** and logs a
  warning naming the limit. The consumer is kept until the started delivery's obligation
  ends ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)), but the
  delivery is not RETRANSMITTED, so [MQTT-3.10.4-3] is honored only where the client
  completes what it holds; a client that never answers holds the obligation and consumer
  until its generation is discarded (see "A cancelled transmitted obligation retains its
  source consumer" above). Running `$MQTT_msgs` without a stream-level consumer
  inactivity limit is therefore a deployment requirement, exactly as it already is for
  shared subscriptions. The startup validator adds no
  check here (the limit can be imposed after startup), so these runtime refusals are the
  authority; on `$MQTT_out` the same field is a startup failure ("Stream prerequisites" in
  `docs/ARCHITECTURE.md`).
- **Per-consumer inactivity timers.** Every plain QoS 1/2 source consumer and the PUBREL
  consumer are created with NO inactivity threshold
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)); admission
  refuses a consumer an administrator armed, within the limits stated in "The
  supported-configuration boundary for consumer inactivity" above.
- **Plain QoS 1/2 durables are reconciled at CONNECT, and only there**, before the
  CONNACK, recreating a reaped one under a fresh identity (see "Plain QoS 1/2 consumer
  reconciliation on resume" in `docs/ARCHITECTURE.md`). What remains:
  - No backlog is *guaranteed recoverable* across a reap: the replacement is
    `DeliverNew`; the gap is logged, not replayed.
  - Deliveries the reap destroyed surface as reserved identifiers or reported loss, never
    as completion.
  - An indeterminate verification **refuses the CONNECT**; live re-SUBSCRIBE is not a
    recovery mechanism.
  - Out-of-band consumer deletion mid-connection is not detected, nor an inactivity reap
    already decided inside JetStream but not yet performed: the consumer is trusted for
    that connection and repaired at the next CONNECT.
  - A re-SUBSCRIBE that adopts a drain whose durable was reaped inherits a dead entry
    until the next CONNECT.
  - A backlog delivery that runs out its restore-verdict wait (min(AckWait, the wait cap))
    is redelivered rather than delivered in place: still marked a first transmission, it
    can arrive **after** messages pushed later (the ordering residual any AckWait or NAK
    redelivery carries).
  - A message pushed into a reconciliation subscription that the broker then loses to a
    crash is redelivered only after AckWait. Its DUP flag is the exchange's own recovered
    transmitted state, never the JetStream delivery count
    ([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)): DUP=0 for a
    delivery never attempted, DUP=1 for one that was or may have been.
  - A backlog exceeding the NATS client's per-subscription pending-byte limit while
    deliveries are parked on the restore verdict has its excess dropped by the client
    library; nothing is lost, but JetStream redelivers it only after AckWait, without the
    prompt NAK. DUP follows the exchange's transmitted state, not the redelivery.
  - A resume refused **before the grant point** leaves the Session Expiry Interval and
    Clean flag untouched; its expiry clock still restarts from the refused connection's
    close, so a client that keeps failing to resume keeps its session alive.
  - Once the granted terms are durably stored, a **failure to write the CONNACK itself**
    leaves the session running under them; the client re-grants them on its next
    connection (for a requested interval of 0 the session ends at that close).
  - Filter subscription restoration runs before the success CONNACK, and a filter it
    cannot install **refuses the CONNECT**
    ([issue #54](https://github.com/nberlee/mqtt-nats-broker/issues/54), see
    `docs/ARCHITECTURE.md` "The restore gate").
  - **A filter that can never be restored refuses every resume** (reachable through a
    subscribe permission revoked since the filter was saved). Recovery: the operator
    restores the permission, or the client connects with `Clean Start = 1`, discarding
    the session. A v5 client is told the reason (0x83, naming the filter); a 3.1.1 client
    sees only the close. Each refused attempt restarts the session's expiry clock.
  - **A shared QoS 0 message can be swallowed during a resume's restoration.** A restored
    shared subscription holds queue-group interest before the verdict OPENS, so a QoS 0
    group message selected for that member is dropped where another member would have
    received it (QoS 0 only, at-most-once and best-effort). The window is the
    pre-CONNACK restoration (O(filters) JetStream round trips, possibly one flush per
    filter under auth passthrough) plus the negligible interval from the CONNACK write to
    the open, which keeps deliveries behind the CONNACK ([MQTT-3.2.0-1]). A **plain**
    filter drops the same way.
  - **A QoS 1/2 delivery withheld by a REFUSED resume can still wait out AckWait.** The
    refusal wakes withheld deliveries and releases the session's ownership gate, so a
    reconnect can bind before a woken callback runs. On a delivery subscription the
    refused connection's close DRAINS, and a woken callback
    records its marker for the successor's resume or is NAKed by its writer
    ([issue #170](https://github.com/nberlee/mqtt-nats-broker/issues/170)). A
    reconciliation subscription removed by the refusal's own cleanup (`unsubscribePhase`,
    `sweepUnadoptedPhaseSubs`) is unsubscribed, not drained: a callback woken after the
    successor's resume read the markers waits for a freed slot, the next resume or
    AckWait, and a delivery still queued on it is discarded undispatched and waits for
    AckWait ([issue #54](https://github.com/nberlee/mqtt-nats-broker/issues/54)'s own
    residual). DUP is derived from the durable unsent marker at one site, so a stale woken
    callback cannot make a first transmission carry it
    ([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)).
  - **A shared QoS 1/2 delivery loses that marker even without the rebind race**: the
    refused connection's close runs `purgeSharedPending`, giving up only a shared delivery
    PROVEN never transmitted; a possibly-transmitted one keeps its identifier and custody.
    Fixing it means changing what a disconnect does to shared pending state, which is not
    [issue #54](https://github.com/nberlee/mqtt-nats-broker/issues/54)'s.
  - **A timed-out affine gate wait returns its copy unacknowledged.** An affine QoS 2 copy
    that waits for the CONNACK and runs out is redelivered with DUP from the durable
    per-identifier send-intent fact, never the JetStream delivery count
    ([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)).
  - **A displaced broker can acknowledge and serve, and the window has no upper bound.**
    Nothing at the CONNACK proves this broker still owns the record, so a peer can take it
    while this broker restores, and this broker still sends its CONNACK and serves until
    the eviction closes it (a displaced broker whose restoration fails refuses). A group
    message selected for the displaced member in that window is dropped. Convergence rests
    on the session-record watch and the record-state backstop, whose interval (15 minutes
    by default) is the **first opportunity**, not a bound: a busy or refused pass defers
    the decision to a later one.
    [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) owns the consequence
    and its remedy is what would bound it.
  - A live re-SUBSCRIBE that matches a **stale unmatched `Cons` entry** (one with no
    subscription, which reconciliation deliberately does not verify) installs no delivery
    interest and stays unavailable until a subsequent CONNECT reconciles it.
- **A stale source re-offer after an exchange's in-memory PUBREL-phase entry is released
  ([issue #117](https://github.com/nberlee/mqtt-nats-broker/issues/117)).** For an
  ordinary source delivery, a stale offer dispatched before JetStream processed the source
  acknowledgement, but reaching admission after PUBCOMP's terminal reservation released
  that representation, can be admitted as a fresh delivery if no other guard suppresses
  it: the client receives the payload a second time. Terminal cleanup may still be owned
  elsewhere at that point. It needs the source durable's delivery callback held across
  the PUBREL delivery and the client's PUBCOMP round trip. Closing it would need a
  queue-boundary mechanism, which is not built. The experimental session-affine class
  keeps its existing order. See "An acknowledged PUBLISH is not sent again" in
  `docs/ARCHITECTURE.md`.
- **A drained QoS 2 source is held until its PUBREL is proven** (delivered, or found at
  its sequence by the resume barrier), because a store on the interest-retained
  `$MQTT_out` with no consumer keeps nothing. The cost is one redelivery of the source
  where the store landed but its delivery did not.
- **A drain carrying a past-PUBREC intent holds its filter
  ([issue #96](https://github.com/nberlee/mqtt-nats-broker/issues/96)).** A QoS > 0
  re-SUBSCRIBE to that filter is answered with `0x80` until the drain is retired; a QoS 0
  re-SUBSCRIBE, or a drain holding only PUBLISH-phase claims, is unaffected.
  - **No backlog retention is guaranteed during the refusal**: fresh deliveries may be
    acknowledged and lost, or accumulate; the broker promises neither.
  - **The release is retirement, not a client action.** A failed PUBREL recreate or an
    incomplete resume scan defers it to another resume, and a client that never
    acknowledges its drained deliveries can hold the filter refused for the session's
    life (unless a resume proves the source absent and retires the drain). An
    **unusable-identity** hold is operator-only.
  - **At fork repair the refusal is not retried**: the held sid refuses the two
    destructive rows, the whole filter counts as a conflict, and the candidate change can
    remain unapplied; the client must re-issue it (same class as `draining -> draining,
    differing`).
- **A drain whose claimed delivery's register release is outstanding holds its filter
  too ([issue #244](https://github.com/nberlee/mqtt-nats-broker/issues/244)).** A QoS 2
  delivery claimed by an UNSUBSCRIBE while its send section was open, and then discarded
  as never sent (Maximum Packet Size, Message Expiry), leaves its register to the drain's
  finalizer. Until the claim's removal lands, a QoS > 0 re-SUBSCRIBE is answered `0x80`,
  fork repair refuses the two destructive rows, and re-offers of the claimed source are
  withheld; while storage refuses the save this lasts as long. The client must re-issue
  the SUBSCRIBE afterwards.
- **Drain retirement proves disposal before releasing the sid, with one stated
  residual.** Retirement releases the sid and closes the delivery path under one
  `sess.mu` hold, and the drain object is terminally marked; disposal goes to the
  session's retirement owner
  ([issue #96](https://github.com/nberlee/mqtt-nats-broker/issues/96);
  [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7c-lc; "Retirement
  and disposal" in `docs/ARCHITECTURE.md`). Reconciliation's direct consumer-absent
  removal refunds its local consumer charge on a proven-landed save.

  - Terminal retirement is scoped to the retiring **session object**, not the
    incarnation: a fork sibling's record that still names the drain can rebuild it on a
    fresh `*mqttDrain`, and the retiring object's disposal can delete that rebuilt
    consumer. Closing it would need a retirement fact a sibling's record could see.
- **A drain whose completion is retried after a failed save keeps its consumer until
  resume settlement or generation disposal
  ([issue #126](https://github.com/nberlee/mqtt-nats-broker/issues/126)).** When the save
  removing a drain's last claim fails, the retry runs with no connection, so the disposal
  refuses and leaves the consumer for recovery. The exchange itself completes in-session
  (no false non-transmission, lost completion authority, or conflicting delivery under C1
  is demonstrated); the retained consumer is a supported-feature liveness/storage defect:
  under
  `InterestPolicy` it keeps retaining matching publications until the generation's next
  accepted resume settles it
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7f) or the
  generation is disposed of, with no time or storage bound. Characterized by the injected
  arm of `TestRecoveredDrainClaimRetiresDespiteAFailedSave` (an MQTT 5.0 QoS 2 exchange
  ended by a failed PUBREC), which gets no credit for in-session disposal after the
  failure. The mechanism is in code the
  [issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99)/ [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90)
  close-out leaves unchanged against `d784cdb`; it was observed with that change applied
  and not separately reproduced on `d784cdb`.
- **A live SUBSCRIBE reclaims a drain that cannot deliver.** A drain left with no
  delivery subscription (failed PUBREL subscription setup at CONNECT, or a failed
  `processQOS12Sub` on restore) is adopted by a QoS > 0 re-SUBSCRIBE that installs its
  delivery subscription, or the filter is answered `0x80`. A barrier-skipped drain is
  intent-bearing, so [issue #96](https://github.com/nberlee/mqtt-nats-broker/issues/96)'s
  hold refuses its adoption. Two residuals remain:
  - **An already-empty drain reference whose removal write definitely failed is retried
    only by the next resume** (`recoverDrains`); with no periodic pass, a connection that
    never resumes can hold the reference and its consumer until a later adoption or the
    session's destruction. Never a lost message.
  - **A closed-but-present delivery subscription under a live `cons[sid]`**: one
    SUBSCRIBE packet carrying the same filter at QoS 0 and then QoS 1 reaches the
    existing-consumer arm with a closed subscription and a deferred delete still
    scheduled.
- **Scope.** A drain survives because every broker serving the account reads the `Drains`
  record field (they all run this tree; see the Compatibility boundary); a broker that did
  not would let its orphan sweep delete a drained durable, and no runtime capability gate
  would stop it. Same class as the affine scope above.
- An unbounded drain is deliberate: a client that never acknowledges holds one durable per
  drained filter until its session ends.

Shared-subscription QoS 1 redistribution to another member remains permitted. The QoS
1/2 → QoS 0 re-SUBSCRIBE downgrade drains its started deliveries exactly as a removal
does: see "A QoS 0 re-SUBSCRIBE drains rather than destroys" below.

### A started exchange keeps the QoS it was first transmitted at

A subscription's maximum QoS is an input to a message's **first** transmission and to
nothing else. A re-SUBSCRIBE may replace a filter's maximum QoS at any time
([MQTT-3.8.4-3]) without interrupting a publication in flight, so once transmitted a
message's QoS belongs to the exchange and every retransmission carries it unchanged: a
downgrade does not abandon a QoS 2 handshake, and an upgrade does not drive a PUBREC the
slot CAS refuses.

**Two limitations are stated rather than implied.**

- **The replacing allocation keeps the inherited exchange but does not serve it on this
  connection.** Where another broker's register already exists for the delivery, an
  admitted replacement **preserves the occupant's QoS**, and a successful confirmation
  threads the landed QoS back onto the pending entry. A cancellation or failed store
  destroys nothing: the identifier stays excluded (until a confirmed absence, for a
  failed store), the custody ledger keeps the charge, and a store that may have landed
  withholds the source's offers ("An admission that may have landed withholds its source
  rather than doubling it" above). No live entry is rebuilt for the inherited exchange on
  this connection: it is neither retransmitted nor drained there, and the next resume
  restores the register as a possibly-attempted delivery. While the replacement's store
  is unconfirmed, a client's PUBACK or PUBREC for the inherited exchange is declined and
  nothing replays it
  ([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90),
  [issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99)).
- **Shared-subscription QoS 2 is not covered**: it branches into the affine move before
  allocation, and shared subscriptions are capped at granted QoS 1 for the alpha, so the
  route is outside supported scope.

### A QoS 0 re-SUBSCRIBE drains rather than destroys

[MQTT-3.8.4-3] requires a re-SUBSCRIBE to **replace** the subscription and [MQTT-3.8.4-4]
forbids interrupting publications, so a QoS 0 re-SUBSCRIBE over a live QoS 1/2
subscription is neither refused nor delayed, and its started exchanges must still
complete. The downgrade converts the consumer into a **drain**: started exchanges are
retransmitted and completed under their original packet identifiers (past-PUBREC ones
through the drain's PUBREL machinery), the QoS 0 filter is served by the raw subscription
while the drain discards its own copy, and the QoS 0 membership and the drain are written
in one record.

**What it does not claim, each stated rather than implied.**

- **A stream-imposed consumer inactivity limit disables it.** Where
  `ConsumerLimits.InactiveThreshold` on the messages stream is set, or cannot be read, the
  downgrade falls back to the destructive teardown and logs what it costs, as UNSUBSCRIBE
  does.
- **The CONNECT restore path is covered too, by a boundary of its own.** A session holding
  a QoS 0 membership and a live consumer entry for the same filter (a failed drain
  adoption) has the consumer converted to a drain at restore, durably, before anything is
  torn down; `restoreDrains` gives it source interest. The same inactivity limit disables
  it there. The drain keeps QoS 0 and each retransmission takes its QoS from the
  exchange's own in-flight register. See "A CONNECT restore is the third entry point" in
  `docs/ARCHITECTURE.md`.
- **Missing exchange-QoS evidence on a QoS 0 drain.** For a claimed drained sequence whose
  drain delivery QoS is zero and no identity-matched pending PUBLISH entry supplies a
  nonzero exchange QoS, the PUBLISH callback withholds before allocating an identifier or
  storing a register; it neither acknowledges the source, releases a register, nor clears
  the claim. Missing evidence is not treated as proof that the exchange completed;
  existing PUBREL and recovery paths keep their own authority to advance it. This can
  retain state indefinitely: a restore-converted QoS 0 drain that completes a QoS 1
  exchange, releases its register and then definitely fails the claim-removal save keeps
  the claim, durable consumer and source message across storage recovery, reconnects and
  restarts. There is no automatic repair; clearing the session discards that state rather
  than completing an exchange. Positive-QoS drains are unaffected.
- **A retransmission's Subscription Identifier and Retain As Published come from the
  membership that survives**, so a restore-converted drain's retransmission can carry a
  different Subscription Identifier from its first transmission. QoS comes from the
  register, and No Local is not applied to a claimed drained sequence.
- **A send already admitted past the delivery barrier is not retracted**; cancelling
  untransmitted allocations at staging keeps the window from widening across the packet,
  but does not close it.
- **A withheld marker is not crash-safe.** It lives in memory, so after a crash a
  cancelled or cap-withheld delivery is re-offered at AckWait rather than by a freed
  slot's NAK. Its DUP flag does not depend on the marker: it is the exchange's
  transmitted bit ([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)).
- **"Transmitted" means what the drain's existing classification means**: register
  confirmation is not transmission, and the existing transmission and DUP residuals
  stated elsewhere are retained.
- **A destroyed downgrade's durable is unnamed but not unowned from the confirmed save.**
  Between that save and the teardown it is named by neither record nor session, but its
  name stands LIVE, and no orphan sweep (a peer broker's included) deletes a durable whose
  name is not RETIRED
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)); the packet's
  teardown hands disposal to the retirement owner.
- **On an AMBIGUOUS landed save the durable loses its prompt cleanup path**: it stays
  alive, named nowhere and LIVE, and no orphan sweep reaps it. It converges at the
  session's **next accepted resume** on any broker (tenure settlement retires it); a
  session that never resumes keeps it, and its filter's messages on the interest-retained
  stream, until its generation is discarded.
  - **Convergence is demonstrated for a broker that is gone, up to a completed graceful
    shutdown**, in both orderings; an **abrupt** process loss is not exercised (not
    constructible in-process), so nothing is claimed about orderings only it produces.
  - **The session's `MaxAckPending` charge IS recovered**, by a refund-only landed
    continuation rather than by the sweep; no `Cons` entry returns, and the durable stays
    the retirement owner's. A **forked** or **foreign** verdict discards the
    continuation, correctly, since the session is then disposed of.

**One deliberate deviation.** When a replacement preserves an occupant's QoS and that
occupant was in fact never transmitted, the first transmission carries a QoS the current
grant no longer matches, deviating from [MQTT-3.8.4-6] / Spec5 [3.8.4-8]
(`min(published, granted)`). The replacing writer cannot prove the occupant was never
transmitted, and a graded-QoS inaccuracy on one message is preferred to duplication or
loss. The trigger is the replacement uncertainty window. What is guaranteed is only that
the admitted replacement preserves the occupant's QoS byte and a successful confirmation
threads the landed QoS back; after a cancellation or failed store, see the
replacing-allocation limitation above.

**A cancellation of the replacing allocation does not free the identifier.** A
cancellation is not evidence that a PUBLISH was never sent
([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90): a never-transmitted
release is admitted only on the allocation's standing unsent marker). A cancelled register
is classified by its marker (possibly attempted when an output token stands beside it), a
register-only replacement reads possibly-attempted, and the custody ledger holds the
identifier until the exchange ends. The deviation's guarantee is still confined to the
**QoS byte**.

**A delivery carrying no per-exchange QoS evidence is withheld, not guessed at.** The
identifier stays reserved and the source is not acknowledged. An audit found no removal
site that leaves a source mapping behind a missing entry, so the arm is believed
defensive, but that is **not a proof of production unreachability**, and the behaviour is
exercised only by an injected fixture. Where reached the delivery stalls, not necessarily
ending at the next resume: only a recovery that rebuilds the entry from the record clears
it.

### Outbound in-flight identifiers survive a restart and a failover

An unacknowledged outbound QoS 1/2 delivery is re-offered under its **original** packet
identifier after a broker restart, a failover, or a resume on a different broker, as
[MQTT-4.4.0-1] requires for PUBLISH and PUBREL alike, on plain subscriptions,
shared-subscription QoS 2 and drained filters. An in-flight slot in `$MQTT.inflight.` owns
the identifier through terminal cleanup and is confirmed before the PUBLISH is
transmitted; see "Outbound in-flight registers" in `docs/ARCHITECTURE.md`.

Residuals:

- **An ordinary QoS 1 delivery keeps its identifier across a crash or a resume elsewhere
  only when its checkpoint carried it**
  ([issue #244](https://github.com/nberlee/mqtt-nats-broker/issues/244);
  `docs/ARCHITECTURE.md`, "The QoS 1 fast path"). It has no in-flight register; its
  identifier survives when it is in the QoS 1 checkpoint the resuming broker accepted and
  no other exchange's durable custody holds the identifier. While the durable identifier
  inventory is incomplete, or another owner holds an entry's identifier or source, that
  entry is not restored: the checkpoint stays its owner, its re-offers and later first
  deliveries of its durable wait, it holds a Receive Maximum unit, and it is installed at
  its identifier once its owner is resolved (a failed register scan, on the next resume)
  or ends on exact proof that its source is settled. A frame the old connection was still
  sending that no accepted checkpoint names keeps its identifier only where nothing about
  that identifier is unresolved. Any other still-redeliverable, unanswered delivery is
  offered again under a fresh allocation with DUP=0, a departure from [MQTT-4.4.0-1] (the
  numeric identifier may coincide): the client sees a QoS 1 duplicate, after a crash,
  after a crash between a PUBACK and its confirmation, and on a cross-broker resume while
  the predecessor was still sending, with both brokers healthy; a same-process resume
  normally carries everything through its final snapshot. A delivery whose message TTL
  removed before the PUBACK is not offered again. A restored identifier is held until the
  client's PUBACK to its resend on this connection, its consumer's ack floor passing the
  sequence or the consumer's deletion (only if this connection never sent a frame under
  it), or the session's end; a pinned floor keeps a Receive Maximum unit while it stays
  pinned. A restored delivery whose message is gone at the resume (Message Expiry) is not
  sent again and keeps its identifier and unit on those terms, but later deliveries of its
  subscription do not wait behind it
  ([issue #260](https://github.com/nberlee/mqtt-nats-broker/issues/260)). A failed store
  read the server answers as "no message" (`docs/known-upstream-issues.md`,
  [issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111)) is taken the same
  way: not sent again on that connection, AckWait re-offers included, later ones may
  arrive before it, and the next resume reads its message again. A PUBACK the client sends
  on the resumed connection BEFORE the resend is ignored (the identifier may have named
  another delivery on the gone connection): the resend follows with DUP set and the client
  answers it again. The window is one dispatch callback's sends plus what was in flight,
  and it does not grow while a checkpoint write fails: new fast admission stops until a
  snapshot lands. A restored delivery is sent again when its source is offered: at once
  after a same-process resume, which NAKs the old connection's last reply for it, and
  after the consumer's AckWait after a restart or a resume on another broker.
- **An UNSUBSCRIBE or QoS 0 re-SUBSCRIBE over an unacknowledged fast-path QoS 1 delivery
  fails while its drain cannot be staged for a passing reason**
  ([issue #244](https://github.com/nberlee/mqtt-nats-broker/issues/244);
  `docs/ARCHITECTURE.md`, "The QoS 1 fast path", drains). The packet first lands a
  checkpoint covering every frame of the subscription; where that write fails, the
  messages stream cannot be read, or an older drain holds the subscription's identifier,
  the packet fails and the subscription stays until a later attempt drains it: an
  UNSUBSCRIBE answers MQTT 5 with 0x83 for its filters and closes an MQTT 3.1.1
  connection; a SUBSCRIBE fails whole and closes the connection on both versions. A stream
  configured with a consumer inactivity limit keeps the teardown stated below for every
  started delivery. At a resume, a QoS 0 downgrade over a fast-path delivery converts into
  a drain even when the stream cannot be read; only when an older drain holds its
  identifier does it keep its consumer unconverted, with no delivery interest for the
  restored delivery until a later packet converts it.
- **A lowered Receive Maximum can see more restored fast-path resends than it allows**
  ([issue #244](https://github.com/nberlee/mqtt-nats-broker/issues/244)). A restored
  delivery's re-offer resends under its held identifier and unit without a fresh capacity
  check (`qos_track.go`), so a client resuming with a lower Receive Maximum can receive up
  to the earlier connection's number of resends before it acknowledges one.
- **A restored fast-path delivery a lowered Maximum Packet Size refuses keeps one slot**
  ([issue #244](https://github.com/nberlee/mqtt-nats-broker/issues/244);
  `docs/ARCHITECTURE.md`, "The QoS 1 fast path", restore). The client may hold an earlier
  frame, so it keeps its identifier, Receive Maximum unit and checkpoint entry and is
  refused at each re-offer until the client acknowledges it, a later connection's limit
  admits it, or the session ends; later deliveries that fit are not held behind it. The
  same one-slot cost applies to a restored delivery whose source is proven settled while
  its resend's section is open.
- **A fast-path QoS 1 allocation is sent at most once per connection**
  ([issue #244](https://github.com/nberlee/mqtt-nats-broker/issues/244)), MQTT 3.1.1
  included, and again with DUP set after a reconnect, the only resend MQTT 3.1.1
  [MQTT-4.4.0-1] and 5.0 require. A register-backed QoS 1 delivery (shared, retained
  replay) follows "MQTT 3.1.1 resends an unacknowledged register-backed delivery every
  AckWait".
- **Publish order across withheld fast-path offers holds for an AckWait**
  ([issue #244](https://github.com/nberlee/mqtt-nats-broker/issues/244);
  `docs/ARCHITECTURE.md`, "The QoS 1 fast path", admission and drains). An offer withheld
  while a source verdict is pending, a checkpoint snapshot is in flight, or a drain or the
  resume's restore blocks its durable is NAKed forward, and until its re-offer reaches a
  callback no later offer of its durable is allocated ahead of it. An offer withheld only
  at the client's Receive Maximum orders nothing; in a shared group its re-offer may go to
  another member. A re-offer delayed past AckWait (a loaded server, a short AckWait) no
  longer holds later offers back and can be overtaken. A resume's restored delivery asks
  for its own re-offer at once (the redelivery hint), so later offers wait an AckWait
  behind it only when its checkpoint entry recorded no delivery sequence or the hint goes
  unanswered.
- **Retained-message deliveries are covered across a restart, and so is the identifier**
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7c): restored like
  an ordinary delivery (DUP when possibly sent) under the ledger's identifier. What
  [issue #93](https://github.com/nberlee/mqtt-nats-broker/issues/93) built covers only the
  STAGED allocation between the snapshot and the admission, which a crash loses together
  with the replay ("Retained delivery through the manifest" below).
- **A stored PUBREL is not transmitted under an identifier another exchange owns**
  ([issue #94](https://github.com/nberlee/mqtt-nats-broker/issues/94),
  [issue #95](https://github.com/nberlee/mqtt-nats-broker/issues/95)). One owner slot owns
  an exchange for its whole life, and no SLOT-BACKED PUBREL bytes go out without first
  atomically acquiring a non-revocable action on it (a live retained exchange included). A
  record naming a different exchange is refused and **not acknowledged**, so AckWait
  re-offers it. A completed exchange reserves no identifier or Receive Maximum slot.

  **THE RESIDUAL: an abandoned action holds its identifier for an unbounded TIME.** An
  abandoned action is any acquired action whose holder can no longer confirm its durable
  drain. [issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100) widens it to
  every outbound QoS 1/2 transmission, since two brokers may legitimately serve one
  incarnation and a process-memory hold would fence no peer: **an ordinary QoS 1 delivery,
  or any QoS 1/2 retransmission, whose broker dies mid-send strands its identifier, its
  Receive Maximum capacity and the drain serving that source** until one of the ends
  listed after the bullets below.

  - **A graceful shutdown joins every admitted PUBLISH send section** and re-attempts
    every unresolved drain and terminal cleanup while JetStream works
    (`docs/ARCHITECTURE.md`, "A graceful shutdown lets every holder finish its own
    drain"). Abrupt termination, a forced kill, or storage unavailable through the final
    pass still strands one.
  - **An acknowledged exchange whose terminal cleanup cannot be confirmed holds its
    IDENTIFIER, not its capacity**, until `publish -> publish_terminal -> delete` is
    confirmed, indefinitely while storage is unavailable; nothing re-mints it meanwhile. A
    terminal record recovery cannot delete costs the same. An acknowledgement parked on a
    section whose action never resolved holds the same identifier, its cleanup bound to
    the token (resolved by the reconciler or the shutdown's final pass); storage that
    never returns leaves both held.
  - Finite failures recover (validation or opener failure, ambiguous acquisition,
    recovered panic, finite CAS or drain failure, proven generation discard). Process
    termination, a permanently leaked goroutine or blocked socket write, and indefinitely
    unavailable storage do not.
  - **A batched acquisition no longer strands its unwritten sections**
    ([issue #247](https://github.com/nberlee/mqtt-nats-broker/issues/247);
    `docs/ARCHITECTURE.md`, "A subscription's fresh deliveries are admitted in batches").
    A process stopped between the batch's acquisition and its writes leaves up to 16
    acquired, unwritten sections per subscription beside their unsent markers; a successor
    serving the session ends each by consuming its marker and resends it with DUP=1 under
    its own identifier at the resume.
  - **The single acquisition still decides a lost response by reading the register.** A
    retransmission's, a retained delivery's or a lone delivery's acquisition whose
    response is lost adopts its own token if the re-read finds it, else gives up; a
    request landing after that read leaves a token no holder drains. The batched
    acquisition settles by receipt and adds no such token; converting the single route the
    same way is not done here.

  There is deliberately no lease, TTL or steal: a broker can pause after its own expiry
  check and an MQTT client cannot validate a fencing token. An abandoned action ends only
  through its holder confirming the drain, a persisted closure certificate of the
  acquiring connection
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 8c), a serving
  successor's consumption of the unsent marker of a PUBLISH action whose holder never
  recorded intent ([issue #247](https://github.com/nberlee/mqtt-nats-broker/issues/247);
  `docs/ARCHITECTURE.md`, "A consumed unsent marker ends a displaced holder's PUBLISH
  action"), a whole-generation discard (clean start or session expiry), or destructive
  operator recovery under the whole-bundle reset boundary. The marker consumption is not a
  steal: JetStream answers at most one delete as performed, and the holder writes only
  after its own was. The residual is therefore narrowed to an ordinary action with no
  confirmed holder drain and no USABLE matching certificate (a crash before it was
  persisted, a failed or lost write, a certificate unreadable or naming another
  connection, a clearance write the store cannot take); a slot-only (experimental affine)
  acquisition writes no action record, so no certificate ends it
  ([issue #300](https://github.com/nberlee/mqtt-nats-broker/issues/300)). For a PUBLISH
  action it is narrowed again, to:

  - **a holder that recorded intent first**: the marker is gone by its own consumption, it
    may have written, and its token stands;
  - **a successor whose consumption was answered but whose clearance did not land** (a
    crash between the two, a lost or refused write, or a lost performed answer): token
    beside no marker, which no later reader can clear; repeated failures can leave
    several, and no per-session or per-resume bound is claimed;
  - **a PUBLISH token past PUBREC and every PUBREL token** (no marker stands beside them),
    a slot-only acquisition, unreadable evidence, and unavailable storage, as before.

  **A send intent whose marker someone else consumed writes nothing.** A section writes
  only after a marker delete answered as performed by its own request; an already-gone
  answer, including after its own ambiguous attempt, leaves the delivery possibly
  attempted. Cost, on the lost-response path only: what would have been a first
  transmission goes out on its next offer as a DUP=1 retransmission under the same
  identifier.

  **The bound.** Per session, the actions admitted under the limits in force when each was
  acquired, ultimately the 65,535 identifier space, NOT the current Receive Maximum (a
  session may acquire many under a high limit and reconnect advertising 1). **Across
  sessions there is no global bound.** CONNECT and QoS 0 continue and other identifiers
  stay usable, but at Receive Maximum 1 a single reserved identifier stalls further QoS
  1/2 delivery for that session, and a reconnect at 1 may find several reserved.

  **A REFUSAL NOW LEAVES A CONTINUATION, with one stated exception.** A stored PUBREL
  refused because a transmission is live on its slot (the durable action token, or the
  local `pubIdent` naming a PUBLISH send section) registers a waiter the transmission's
  end NAKs, so the re-offer is immediate rather than an AckWait later. A retained
  exchange's PUBREL is no stored record: an emission that could not acquire is
  re-attempted by the session's continuation worker.

  **Custody is restored at recovery.** Before source interest is restored, recovery
  rewrites custody of every positively eligible publish or past-PUBREC slot to the current
  acceptance (a retired `pubrel_ready` slot only beside a PUBREL record naming its exact
  source, identifier and nonce); a slot concurrently moving into an action or terminal
  state is withheld.

  A stored PUBREL with no surviving authority remains a deliberate fail-closed residual:
  refused rather than acknowledged, it occupies `$MQTT_out` space until generation
  teardown or operator removal. **One schedule produces such residue on a live
  connection** (pre-existing; stated by
  [issue #118](https://github.com/nberlee/mqtt-nats-broker/issues/118)): an accepted
  ending of the exchange's lineage landing while the PUBCOMP handler has released the
  session lock for its discharges removes the entry, so the handler neither acknowledges
  the stored PUBREL nor terminalizes the slot; with the slot gone nothing reaps the
  record. [issue #118](https://github.com/nberlee/mqtt-nats-broker/issues/118) adds a
  second route to the same outcome, no wider (a released delivery retired by a later
  refused attempt on the same identifier while that PUBCOMP is mid-discharge). The
  identifier is correctly free in both. Terminal disposal requires the terminal slot, a
  complete same-incarnation scan, matching identity and a final reread, and a provably
  non-reofferable source; otherwise terminal cleanup retains its phase evidence. PUBCOMP's
  nonce-bound terminal reservation keeps the identifier from being re-minted, and an
  indeterminate cleanup keeps it and retries until the durable consequence is proven.

  **Related, and narrower.** Custody transfer is withheld for a slot with a live action,
  so that exchange stays non-actionable until the action drains, and a successor may see
  one PUBREL written to the predecessor's closing socket for a real past-PUBREC exchange;
  the transmission fence (`action CAS -> acceptance proof -> socket write`) narrows that
  window but does not close it. The successor repairs the stale custody at admission, once
  per delivery. **Recovery is redelivery-driven, so completion has no fixed wall-clock
  bound**: each failed attempt costs a further AckWait.

  **A storage-progress dependency.** A finished past-PUBREC slot whose terminal advance
  cannot be resolved REFUSES the resume, and while the store keeps failing that refusal
  repeats; the three attempts and the request timeout bound one attempt, not the number of
  refused CONNECTs. A permanently malformed record goes to the opaque disposition instead.

  **A record stored AFTER the resume's PUBREL scan is still not seen by it
  ([issue #101](https://github.com/nberlee/mqtt-nats-broker/issues/101)).** Recovery scans
  the PUBREL records after every batch of its register enumeration, but the scan is not
  atomic: a peer in its store-before-phase window can store a same-exchange duplicate
  after the scan, and a resume that inferred the exchange finished (absence plus source
  completion) terminalizes the slot and deletes the duplicate. The resuming broker holds
  no evidence of the client's PUBCOMP; because this schedule contains a real one, it does
  not by itself demonstrate a further uncompleted-client loss. No scan ordering can close
  this (two streams; atomic batches are per stream); it belongs to
  [issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100). **Scope since the
  [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) PUBCOMP arm: affine
  slots only**; an ordinary exchange's PUBCOMP withholds the canonical PUBREL's
  acknowledgement until completion is recorded, and recovery finishes an ordinary
  `pubrel_ready` slot only beside a durably Terminal exchange.

  **A past-PUBREC reservation with no record is reaped only on a resume that proves source
  completion ([issue #101](https://github.com/nberlee/mqtt-nats-broker/issues/101)).** A
  body a custody contest adopts as `pubrel_ready` is reserved as owed; a later resume
  reaps it only with `mqttInflightSourceComplete`, so a LOST or UNKNOWN source retains the
  reservation across every reconnect while it stays so, and nothing schedules a clearing
  resume. Cost: one held identifier and one Receive Maximum slot, not a lost message.

  **What is NOT repaired, and it predates this mechanism.** There is no general
  successor-side reconciliation of stranded LOCAL PUBREL reservations. If a peer completes
  an exchange and removes its slot and record before this broker completes its local
  release, this broker can retain the identifier and its Receive Maximum charge
  indefinitely (including an empty withheld reservation, or an entry whose acknowledgement
  subject was filled before a transmission that did not happen). A same-object reconnect
  does not guarantee release; rebuilding the session object from durable state, or a
  whole-generation discard, clears it. At Receive Maximum 1 one such reservation blocks
  further outbound QoS 1/2 delivery. It needs a completion overlapping a takeover or a
  recovery (no trigger in single-broker steady state or on a clean takeover), and the
  inline custody repair does not cause it. A malformed or marker-less PUBREL record is
  never interpreted and costs stream space rather than an identifier.
- **What IS enforced today, stated narrowly on purpose.** A stored PUBREL whose mandatory
  `Nmqtt-Q2Owner` exchange identity is absent or malformed is **withheld**: never
  transmitted and never acknowledged away, costing stream space until an operator or a
  generation teardown removes it. A drained exchange's PUBREL intent carries an owner
  nonce and the packet identifier, and a found record must match **both** before the drain
  claim is finalized, else the exchange's own is recreated. Every in-flight register write
  is validated against one legal-shape matrix and **refused rather than written** if it
  does not conform.
- **An in-flight register's schema is CLOSED, and its shape is enforced on both sides of
  the boundary.** One decoder rejects any unrecognised, case-variant or duplicate field
  and applies the same matrix, so such a body is **unreadable** and may not authorize a
  mutation, a deletion or an identifier release, for the destructive readers too. An
  invalid or absent state is quarantined. An absent state is not tolerated as an older
  writer's shape (the compatibility boundary): a developer stream carrying older records
  resets, and the seven broker-owned streams are one recreation unit
  ([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)).
- **A marker-less drain intent does NOT refuse the session record, contrary to the plan.**
  A past-PUBREC intent with no usable exchange identity or packet identifier is restored
  **non-finalizable** (as a duplicate register is); the whole-record read-only refusal is
  **not built**. The broker does not write such a record, so this is a tolerance for
  records from elsewhere, not a supported shape. Its phase comes from the `PubRel` flag
  alone, so it is never redelivered as an ordinary source; its durable joins the resume
  SKIP set. A **SUBSCRIBE** naming such a drain is refused with a failure code and **fork
  repair refuses the whole filter change**, each refusal covering **every sid the filter
  owns** (a wildcard's level-up companion included). The client can restore the filter
  only by removing the record.
- **Adopting a drain does not erase an unfinished past-PUBREC intent
  ([issue #96](https://github.com/nberlee/mqtt-nats-broker/issues/96)).** **Every**
  past-PUBREC intent holds its sid against a re-SUBSCRIBE over the draining filter and
  against fork repair's destructive rows, so the source cannot redeliver as a fresh
  PUBLISH duplicating an answered exchange. The client sees `SUBACK 0x80` for that filter
  until the drain is RETIRED. What remains open is not a route to a duplicate PUBLISH but
  the three disposal residuals of the drain section above.
- **A retained QoS 2 exchange's PUBREL survives a restart and is TRANSMITTED** from its
  canonical record, acquired on the exchange's own register
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) 7c). A `$MQTT_out`
  PUBREL that no slot-backed exchange owns is refused.
- **Promptness, not continuity, still depends on the reconnect being same-process.** A
  register-backed identifier is restored either way, and a fast-path QoS 1 one when its
  checkpoint carried it, but the immediate NAK-driven redelivery of a register-backed
  delivery needs a pre-reconnect JetStream ack subject a recovered register lacks, so
  after a restart its redelivery waits out `AckWait`. A fast-path QoS 1 delivery is
  redelivered at once on any resume (its checkpoint's delivery sequence rebuilds the NAK
  subject).
- **An unaccountable identifier space withholds new QoS 1/2 deliveries rather than
  refusing the session.** If the identifier space cannot be fully accounted for on resume
  (the walk failed, a register body is corrupt, two registers name one delivery on
  different identifiers, or a register's affine QoS 2 pair is not PROVEN by its own
  source), the session allocates no identifier until a later resume reads it cleanly: QoS
  0 flows, reserved exchanges complete, new QoS 1/2 deliveries are withheld and
  redelivered by AckWait. A session discard lifts it. **The same withholding can begin
  mid-connection**: after an allocation's register and unsent marker land, a read-back
  marker that is not this exchange's (absent, another's, unresolved), or beside a
  same-delivery occupant an occupant's marker read as neither the occupant's nor
  authoritatively absent, reserves the identifier marker-opaque and marks the space
  incomplete, retained deliveries included. An indeterminate read can be an ordinary
  transient failure, so this is a stated availability cost. It clears only on a later
  resume that reconstructs with no unaccountable record and no incomplete apply, or a
  session discard; there is no live-session release.
- **A copy whose header names a different assignment than its own subject is refused
  forever, not collected.** Nothing can say which assignment it belongs to, and this
  broker writes no such copy, so it stays on `$MQTT_out`, re-offered on the refusal
  backoff, holding one `MaxAckPending` slot of the session's affine consumer until the
  consumer is deleted with its generation. Acknowledging it away could lose a live
  assignment's message.
- **A copy the broker cannot act on yet is re-offered on a backoff, so a refusal costs
  latency rather than throughput.** Every refusal on the session-affine QoS 2 path NAKs
  with a delay doubling from 100 ms to a 30-second cap, from JetStream's delivery count.
  Cost: up to one cap interval per exchange on a claim that becomes actionable late.
- **A source acknowledgement that cannot be confirmed costs one discarded redelivery.** On
  the QoS 2 PUBREC path a failed source-ack confirmation *retires* the source: JetStream
  re-offers it once more and that attempt is acknowledged and discarded, never shown to
  the client twice, across a restart too (the mark is on the in-flight register). If the
  mark cannot be written, the PUBREL is **not** acknowledged away and recovery writes the
  mark; the cost is a legitimate PUBREL redelivery until it lands, bounded by failures.
- **A delivery lost out of band keeps its identifier reserved.** A started delivery whose
  consumer is destroyed externally, or a register whose body cannot be read, keeps its
  identifier reserved for the life of the session: one identifier and one Receive Maximum
  slot, the safe direction.
- **A PUBREL the client never receives holds its identifier for the rest of the
  connection.** A PUBREL reserves its identifier until the PUBCOMP ([MQTT-2.3.1-4]). If
  the enqueue is suppressed (a packet over the client's MQTT 5.0 Maximum Packet Size,
  unreachable in practice) the debt is never answered: one identifier and one Receive
  Maximum slot until that connection ends, never into the next one.
- **Takeover arbitration of experimental affine registers excludes unreadable records.** A
  resume CAS-claims every readable register of that class
  ([issue #300](https://github.com/nberlee/mqtt-nats-broker/issues/300)); an unreadable
  one stays unarbitrated and a stale writer can still know its sequence. Bounded to the
  corrupt-record state: recovery reserves the identifier, withholds new allocation and
  reports it loudly.
- **A crash can lose one surviving disconnect's shared purge.** The in-memory purge and
  the register removal are not atomic: a crash in between lets the next resume restore
  those pending entries where their sources are live or unprovable, returning the
  identifiers and Receive Maximum slots it had freed (only a tombstone or a persisted
  nonce verdict drops a register, since
  [issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90) only while the unsent
  marker stands and no output token is outstanding). One crash per close, self-limiting.
  The same window applies to every close, the DEFERRED close included (linearized at its
  cancellation tombstones, exact deletes and one classified save): a crash part-way
  through leaves some allocations tombstoned and others live with no verdict, and a crash
  after them loses a fallback verdict whose nonce existed only in memory.
- **A deferred close whose record write DEFINITELY fails loses restart-survival of the
  deadline, unless a later rejection probe lands.** Nothing durable records the disconnect
  time, so a restart before a later write reads the record as connected and the session
  waits for a reconnect instead of expiring. A LANDED rejection probe (after a definite
  CAS rejection) makes the deadline durable; a contended or unreadable one, or a non-CAS
  failure, does not.
- **A close parked by an uncertain record write is memory-only until it is applied.** A
  crash before the discharge loses the earned deadline and the Will, the record still
  describing a connected session. For a finite session the origin's expiry sweep may stamp
  a LATER deadline; a clustered non-origin broker does not, and a never-expiring session
  is not swept. The pending shared state is restored by the next resume and purged by a
  future surviving close.
- **A crash after the deferred save has landed but before the Will is published can lose
  the Will.** Pre-existing; making a parked Will durable earlier is Will-outbox scope.
- **A refused discard's obligation is memory-only, so a crash in that window drops it.**
  `clear` refuses on an unclassified sequence. FIVE of the seven call sites are
  REFUSAL-AWARE: the deferred discharge re-parks its action, CONNECT's clean start rejects
  without evicting, the clean close and session expiry park through the shared helper and
  fail closed to evict-and-log when it declines, and the pending-discard finisher parks
  through the same helper on a still-resident session, logging at error level and
  evicting nothing when it declines. The other two rest on an unreachability proof plus
  the same refusal. The parked discard exists only in session
  memory and is lost in exactly THREE ways: a crash before the discharge; a remote
  persist, whose eviction since
  [issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86) discharges the Will
  and loses only the discard obligation; and the helper DECLINING (below). Absent all
  three, the next local classification completes the discard; a remote persist converges
  eventually, not immediately.
  - A v5 DISCONNECT overriding Session Expiry to 0 is persisted as `Clean = true`,
    `ExpiryInterval = 0` before the discard
    ([issue #45](https://github.com/nberlee/mqtt-nats-broker/issues/45)), so what remains
    is the leak (record, consumers, registers with no resident object), not Session
    Present true after the DISCONNECT (Spec5 [3.1.2.11]), and only for a backstop that
    persisted: a definite failure of that write leaves the pre-override terms durable and
    the deviation stands, logged at warning. A FINITE override carries the elapsed
    lifetime and its stamp, read as overdue. The reconnect race
    ([issue #44](https://github.com/nberlee/mqtt-nats-broker/issues/44)) reaches the same
    write and the same intersection ("A reconnect racing its own DISCONNECT" below).
  - A crash in the CLEAN close's window leaves an expiry-0, `Clean = true` record with its
    consumers that nothing reaps autonomously; only a later CONNECT on the same client ID
    discards it.
  - **A clean close whose teardown claim ends Indeterminate reaches the same state**
    ([issue #186](https://github.com/nberlee/mqtt-nats-broker/issues/186)): a failed read,
    an unestablished outcome, or contention past the claim's budgets. Nothing is deleted
    and nothing parks the discard; with no committed claim only a later CONNECT on the
    client ID discards the record, with a committed one the orphan sweep finishes it.
    Logged as `could not establish its teardown claim`.
  - **The same crash can lose that close's WILL, because the recovery runs BEFORE the Will
    is published.** No durable intent exists for an owed-now Will, so a crash in between
    loses it. PRE-EXISTING; since
    [issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86) every
    disposal discharges a parked Will, the takeover's included. Whether the window is net
    wider is not established. Closing it needs a
    durable, cluster-visible Will intent (Will-outbox scope); recorded as a candidate
    follow-up.
  - A crash in the EXPIRY window, after a failed best-effort disconnect save, can leave a
    finite record with `DisconnectedAt = 0`: an origin or standalone sweep may stamp a
    LATER disconnect time, a clustered non-origin broker will not, so with the origin gone
    the record can read as connected indefinitely.
  - A CONNECT refused this way asks the client to retry; a crash after it still loses the
    memory-only continuations the rejection preserved.
- **For a session whose ambiguity never resolves, the recovery holds the object and the
  record instead of reaping them.** The sweep's stamp-and-expire fallback is suppressed
  for a resident session, deliberately (writing a deadline onto an unclassified record
  could turn a landed write foreign). The cost: unbounded growth across client IDs (no
  quota), each object holding its subscriptions, consumers, drains, pending and retained
  state and parked action, kept out of the orphan sweep; `reconcileResidentRecordState`
  reads back each unresolved candidate with no budget ahead of the expiry, orphan-consumer
  and orphan-QoS2 sweeps, delaying them by about N x the JetStream API timeout and making
  shutdown latency linear in N. A record with `DisconnectedAt > 0` is RE-ENTERED about
  once per sweep interval (one load, timer, gate acquisition and warning per stuck
  session). A pass budget is a candidate follow-up.
- **The protection is PER SESSION, not per account.** The parked obligation is memory-only
  and adds no stream, subject, field or message, so no other broker can adopt it and a
  takeover evicts it. Stated as scope, not as a rollout condition (every broker runs this
  tree; see the Compatibility boundary).
- **A parked action that is not the discard-only shape keeps the historical evict-and-log
  outcome, and the finite DISCONNECT override reaches it.** The helper accepts only an
  action ending at disconnect with no Will. A finite override whose deadline passes with
  its write unresolved, whose backstop save lands with the acknowledgement lost, is
  re-parked; with the timer slot empty the expiry sweep arms an immediate fire from the
  stamped record, and a fire
  taking the free gate evicts the resident: `clear` refuses and the helper declines, so
  the resolver loses the object with the pending write and its lifetime terms. The Will is
  discharged on that exit
  ([issue #238](https://github.com/nberlee/mqtt-nats-broker/issues/238)). No crash is
  needed; a fire that met a held gate retries
  ([issue #222](https://github.com/nberlee/mqtt-nats-broker/issues/222)) and can reach the
  same state after its release. Whether other declined shapes reach a discard caller is
  not established, and the design does not depend on it.
- **Recovery's opaque and duplicate-source reservations are never purged.** An unreadable
  register and a duplicate claim's loser are held as reservations with no durable name, so
  no durable-keyed purge reaches them: one identifier and one Receive Maximum slot each,
  fail-closed by design.
- **A stale survivor observation beside an earlier-abandoned allocation can refuse that
  allocation for the session object's life.** When custody frees an identifier while a
  peer-ended predecessor's register stands, the identifier is re-minted with its admission
  already abandoned, and a stale terminal worker installs its observation of the
  predecessor beside the named exclusion; if the abandoned admission then lands and
  recovery restores the allocation on the same session object before admission
  continuity withdraws it, the two binds can be neither adopted nor discharged: the
  allocation cannot send until the session object is replaced, and its standing register
  keeps reclamation from lifting the exclusion. Needs all of those inside one window.
  Accepted: closing it means changing when custody frees an identifier
  ([issue #257](https://github.com/nberlee/mqtt-nats-broker/issues/257)).
- **Scope.** Identifier continuity is enforced by the brokers that read and sweep
  `$MQTT.inflight.`, which is every broker serving the account (they all run this tree;
  see the Compatibility boundary). A broker that did not read the stream would re-offer a
  started delivery under a fresh identifier and its orphan sweep would leave the registers
  behind, and there is no runtime capability gate that would stop it.

### issue #128: a recovering session's own admissions can exhaust its PUBREC advance

**Accepted, nonblocking; not fixed.** A PUBREC's authority transition (`intendPubRelSlot`)
re-attempts up to eight times, spaced 10-25 ms, and on exhaustion rolls the PUBREC back
and closes the connection with DISCONNECT 0x80. A resuming session's own foreground
admissions win those CAS conflicts; `announceForegroundAuthority` makes background writers
yield, not these. The client sees the connection close; the exchange keeps its phase and
identifier and no message loss was observed. Whether the next reconnect recovers was **not
measured**. The path is ordinary (a QoS 2 subscriber reconnecting with redeliveries and
owed PUBRELs): in the JetStream path benchmark's session-recovery load the budget was
exhausted in 4 of 30 trials on the code before that item and 6 of 30 on an intermediate
version of its changes. The occurrence on the earlier code is confirmed; whether the
item's changes alter its frequency is unresolved, and the proportions are this workload's,
not a production failure rate.
Evidence of loss, corruption or a persistent inability to recover would reopen it.
Dossier: [issue #139](https://github.com/nberlee/mqtt-nats-broker/issues/139),
"[issue #128](https://github.com/nberlee/mqtt-nats-broker/issues/128)".

### The DISCONNECT lifetime override is durable, and expiry TIMING is not repaired

[issue #45](https://github.com/nberlee/mqtt-nats-broker/issues/45) makes a v5 DISCONNECT's
Session Expiry Interval override durable (`Clean` and `ExpiryInterval` written together
and carried across every park). Timing residuals:

- **This change adds expiry lateness, without a demonstrated sub-second bound.** The
  override's extra record write delays the disconnect stamps and the expiry timer, with no
  bounded wait (the record fence's acquisition has none; the JetStream API timeout is five
  seconds), and **it can be client-visible**: a delayed stamp can cross a second boundary
  and turn an overdue reconnect resumable (Session Present, restored subscriptions). **For
  a fixed interval, delaying these samples cannot make a computed deadline earlier**, so a
  Will's `FireAt` is never overtaken.
- **Expiry is dated conservatively, a second late at most from the stamp.** Every consumer
  dates expiry as stamp + interval + 1 s (`mqttSessionExpiryDeadline`), so a session is
  never ended early and can be resumed with Session Present true up to one second after
  its interval elapsed. For the ordinary close, whose observation precedes its stamp, no
  consumer's deadline can precede a capped `FireAt`; the missing-close-observation
  fallback is unchanged.
- **A park's disconnect stamp is still dated at the park, not at the close**, so a slow
  ownership-gate spin dates it late; subsumed by the first residual.
- **A stale timer can delay a session's expiry past its persisted deadline.** A record
  read never replaces a newer deadline
  ([issue #231](https://github.com/nberlee/mqtt-nats-broker/issues/231)), but a deadline
  installed from a view a peer has since shortened (a sweep's snapshot or a fire's read
  with the watch delivery late or lost, or a local close or deferred-disconnect discharge
  after a peer's shorter write) fires late: the expired record and consumers linger, and a
  later reconnect gets Session Present false. A later sweep pulls the timer forward when
  it sees the record overdue, the hash not resident and the timer pending; a held gate can
  defer cleanup again (a CONNECT that leaves no session resident hands the record to a
  fresh read; otherwise the refused-restore residual below applies). While the hash is
  resident the sweep leaves the slot alone, and eviction by ownership reconciliation has
  no one-pass or wall-clock bound. If the record's sequence did not advance (a failed
  local save) a stale long timer can survive repeated sweeps.
- **A failed verification read can drop a deadline a sweep left to a reader.** An unbound
  resident from a CONNECT refused before bind, whose in-flight reader claims the timer and
  fails its verification read while a sweep stamped the record, leaves no timer armed;
  cleanup waits for a later sweep
  ([issue #231](https://github.com/nberlee/mqtt-nats-broker/issues/231)).
- **A timer re-armed from a peer's record while this broker still has the displaced client
  bound is dropped**
  ([issue #222](https://github.com/nberlee/mqtt-nats-broker/issues/222)). That deadline is
  the peer's and still owed; a later sweep re-arms it once the slot is empty, not
  necessarily the next one.

### CONNECT latency on an R1 file-backed session stream — UPSTREAM DEFECT

[issue #183](https://github.com/nberlee/mqtt-nats-broker/issues/183), tracked in
`docs/known-upstream-issues.md` (BATCH-SYNC-UNDER-STREAM-LOCK). A CONNECT commits durable
atomic batches on `$MQTT_sess` before its CONNACK, and nats-server v2.15.4 syncs an R1
batch's staging store under the stream's locks, so a CONNECT can wait for other clients'
session-stream commits, background reclamation included, as well as its own staging
sync. The broker gives no bound on
CONNECT latency on such a store. Not an alpha blocker. The open fix PR
[#9095](https://github.com/nats-io/nats-server/pull/9095) drops that sync unless the
server runs with `sync_interval: always`; with its commit on v2.15.4, on a local NVMe
disk, the median CONNECT with 8 clients fell from 90.8 ms to 11.6 ms. What remains of this
gap is decided by re-measuring on a release that ships it. The same sync limits QoS 2 and
shared-subscription QoS 1 delivery on such a store ("Outbound QoS 1/2 delivery rate per
subscriber: a measured ceiling").

### A power loss can leave an R1 batch partially applied — UPSTREAM

On an R1 file-backed stream without `sync_interval: always`, a power loss or operating
system crash can keep only part of an acknowledged atomic batch. nats-server v2.15.4
deletes a batch's staging copy when the commit returns, before the stream's own file is
synced (`docs/known-upstream-issues.md`, BATCH-SYNC-UNDER-STREAM-LOCK, "Power loss", with
the measurements). The broker writes session, ownership and in-flight records in such
batches, all of them on `$MQTT_sess`, and relies on each being whole; it does not detect
or repair a partial one. A nats-server process that stops while the operating system keeps
running does not lose written data this way. `sync_interval: always` showed no partial
batch in 11 runs, and keeps the CONNECT wait above, with #9095 too. `sync_interval: 1s`
showed none in 20 runs, all cut 1.5 to 5 seconds into the load; it shortens the exposure
and does not end it, and it is no upper limit, because nats-server times the next sync from
the end of the previous one. Replicated streams were not measured. What to set is in
`docs/INSTALLATION.md`, "Prerequisites".

**What a partial batch does to its session**
([issue #299](https://github.com/nberlee/mqtt-nats-broker/issues/299)). The records of a
batch are stored in order, and which of them survive decides the effect. Most batches
begin with their transaction outcome and end with the ownership record, or with the
session record right after it; a client ID's first CONNECT and its retirement begin with
the lifecycle registry entry. In the table a cut is named by the last record that
survived, and "refused" means that the connection closes without a CONNACK.

| Interrupted batch | Harmful cut | What the client meets | What ends it |
|---|---|---|---|
| First CONNECT of a client ID | Any | Every CONNECT is refused, Clean Start included | Nothing the broker does |
| Clean Start over an existing session | From the old generation's closure up to, not including, the ownership record | The old session resumes with Session Present 1 but gets no new QoS 1/2 message, and a Clean Start is refused | Nothing the broker does |
| The same | The ownership record | Every CONNECT is refused, Clean Start included | Nothing the broker does |
| End of a session | From the generation's closure up to, not including, the ownership record | Every CONNECT is refused, Clean Start included | Nothing the broker does |
| First CONNECT after a session ended | The QoS 1 checkpoint | Every CONNECT is refused | The lifecycle sweep, if the ended session had already been cleaned up; otherwise nothing the broker does |
| The same | The ownership record | Every CONNECT is refused, Clean Start included | Nothing the broker does |
| Retirement of an ended client ID's records | Any | A fresh session, on whose first connection a QoS 2 SUBSCRIBE fails | Reconnecting |
| Admission of a QoS 2, shared QoS 1 or retained delivery | From the in-flight register up to, not including, the last duty entry (retained: the payload reference) | The session resumes; new outbound QoS 1/2 messages are withheld, and unless the generation ledger survived the interrupted one too (retained: always) | Clean Start |
| Creation of a subscription's consumer, or reserving the stored copy of a retained message for a delivery | From the generation ledger up to, not including, the last duty entry | The session resumes and SUBSCRIBE is granted, but no QoS 1/2 message arrives | Clean Start |
| Claim to send a PUBLISH or PUBREL | The action record | That packet is not sent; other deliveries continue. Retained PUBLISH: the broker closes the connection because it cannot settle that message, so SUBSCRIBE and new deliveries fail too | Clean Start |
| Recording a PUBREC, or a shared or retained PUBACK | The exchange | QoS 2: no PUBREL, and a new SUBSCRIBE to a filter that was unsubscribed meanwhile gets 0x80. Shared QoS 1: the message is sent again under another identifier, and the old one stays reserved. Retained: new outbound QoS 1/2 messages are withheld | Clean Start |
| Joining a shared group | The group's ledger | The session resumes once, and the next resume is refused | Clean Start |

Clean Start discards the session with its undelivered messages. Where nothing the broker
does ends the state, the repair is the one for the whole unit: recreate the seven streams,
or restore a backup set (`docs/OPERATIONS.md`, "The seven streams" and "Backup and
restore"). Both affect every client: recreating loses all broker state, restoring loses
what was written since the backup.

The lifecycle sweep runs every 15 minutes and not at start, and it leaves a client ID
alone while a CONNECT of that client is in progress, so repeated CONNECTs can postpone it.

No difference was observed at the other cuts of these batches, among them the one that
keeps only the transaction outcome of a batch that begins with it, nor at any cut of the
batches for binding a CONNECT, a takeover without Clean Start, a Will's anchor, the
cleanup of consumers and finished generations, or closing and leaving a shared group.
Whether a Will was then published was not checked. No message was seen at a client it was
not for.

**What this rests on.** A simulation on nats-server v2.15.4: the log of `$MQTT_sess` was
cut after each member of a batch, for one batch of each combination of record kinds the
exercised scenarios wrote, and a client then connected. The refusals nothing ends stood
for 80 seconds of retries across about 16 sweeps, and the source shows no owner that
repairs them. A missing PUBREL alone does not prove a partial batch: one whose claim
survived whole, but which was not yet sent at a crash, is also not sent again
("Outbound in-flight identifiers survive a restart and a failover", the residual on
PUBREL tokens).

Not exercised: abandoning an unfinished resume, withdrawing or cancelling an unsent
delivery, abandoning a denied one, re-binding a PUBREL, retiring inventory positions, and
batches that admit or claim several deliveries at once, where by the source a cut claim
can hold back several packets. Nor was any loss but the end of this one log: a power loss
can also drop whole acknowledged writes, leave the seven streams at different moments, and
leave a hole inside a log, since nats-server recovers each block of a stream on its own.

### A reconnect racing its own DISCONNECT

[issue #44](https://github.com/nberlee/mqtt-nats-broker/issues/44): a takeover that finds
the v5 DISCONNECT's (Session Expiry 0) connection still bound persists the ending on the
close's behalf and discards (Spec5 [3.1.2.11], [MQTT-3.2.2-3]); see
`docs/ARCHITECTURE.md`, "The DISCONNECT lifetime override is a connection's OBLIGATION".
Three gaps remain.

- **A DISCONNECT recorded after the takeover's sample is a displaced connection's
  DISCONNECT, and does nothing.** The override is observed when the handler records it, so
  a client that writes DISCONNECT and reconnects at once on another socket can still see
  Session Present 1 when the new CONNECT is processed first. Rare; under heavy load it can
  fail `TestMQTTv5SessionExpiry/disconnect_overrides_expiry_to_zero`.
- **Across brokers, the record arbitrates.** The override is memory-only. If the close's
  [issue #45](https://github.com/nberlee/mqtt-nats-broker/issues/45) write lands first,
  the remote CONNECT discards; if the remote acceptance lands first, it resumes although
  the first broker recorded the DISCONNECT. Nothing orders the two.
- **A definite failure of the takeover's ending write** leaves the pre-override terms
  durable, as on the close's own path (the
  [issue #45](https://github.com/nberlee/mqtt-nats-broker/issues/45) residual above); a
  retirement that then fails after its detach leaves a resumable record.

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
the connection closes after the packet's outcome is settled, and a v5 client is sent
DISCONNECT 0x89 (docs/ARCHITECTURE.md, "A SUBSCRIBE filter refused while JetStream did not
answer closes the connection";
[issue #187](https://github.com/nberlee/mqtt-nats-broker/issues/187)). A refusal JetStream
decided with no unanswered request in its window keeps its SUBACK 0x80 and the connection:
a subscribe permission denial, the MaxAckPending ceiling, a held drain, a sealed or
superseded shared tenure. What the classification does not establish:

- **It is the account's, not the filter's.** Any unanswered request of the account (every
  session's and the broker's background work) inside the window turns a decided refusal
  into a close; during a partial or lasting backend failure (one offline asset, steady
  background timeouts) that can repeat on every reconnect, and a later attempt answers
  0x80 only once its window is clean. It departs from 3.1.1 section 4.8's SHOULD NOT in
  that respect.
- **It is temporal, not causal.** An earlier filter's asynchronous cleanup, or a step's
  own cleanup, can be observed inside a filter's window.
- **A local refusal counts as silence.** A request the service connection refused to
  publish is never answered, so such a defect elsewhere on the account can turn a decided
  refusal into a close against a healthy JetStream.
- **A resumed session does not recover a refused new filter.** Successful memberships are
  persisted; a refused filter the session did not already hold is not, so a client that
  resumes with Session Present and does not resubscribe it stays deaf on it. A refused
  re-SUBSCRIBE keeps the previous membership.
- **A purely plain packet is not gated.** Its successful filters may deliver between their
  installation and the close.

### MQTT 3.1.1 resends an unacknowledged register-backed delivery every AckWait

When JetStream re-offers a register-backed delivery (every QoS 2 one; an ordinary QoS 1
delivery is the fast path's, "A fast-path QoS 1 allocation is sent at most once per
connection", and a shared one is MQTT 5.0 only) that was transmitted and is still
unacknowledged (the consumer's AckWait, 30 s by default, passed), or a stored PUBREL whose
PUBCOMP has not arrived, an MQTT 3.1.1 connection receives it again on the SAME
connection: the PUBLISH under the same Packet Identifier with DUP set, the PUBREL as it
was. This is a decision, not a gap: 3.1.1 §4.4 requires the resend on a reconnect with a
session and does not forbid one at other times, and it is the inherited nats-server
behavior (`TestReofferOfUnacknowledgedDeliveryIsRetransmitted`,
`TestMQTTQoS2RetriesPublish`, `TestMQTTQoS2RetriesPubRel` pin it). An MQTT 5.0 connection
is not resent either packet while it may already hold it ([MQTT-4.4.0-1]); see
docs/ARCHITECTURE.md, "A transmission is not repeated on the connection that may hold it".

### On MQTT 5.0, an asynchronous PUBREL-intent rollback waits for a reconnect

One path reinstates a PUBLISH after the client's PUBREC on a connection that does not end:
the asynchronous resolver of a PUBREL intent (`pubrel_intent_resolution.go`) rolls the
exchange back to its PUBLISH phase when the intent is classified as never recorded. The
client proved receipt on that connection, so on MQTT 5.0 the reinstated PUBLISH is held by
it and not resent there; the client, which answered PUBREC, receives no PUBREL either, and
the exchange continues only when it reconnects. A 3.1.1 connection still gets the AckWait
resend. The synchronous rollback in the PUBREC handler ends the connection, so it has no
such wait.

### A QoS 1 publish racing its subscriber's detach can still wait for AckWait

[issue #170](https://github.com/nberlee/mqtt-nats-broker/issues/170). A v5 client with a
nonzero Session Expiry Interval sends DISCONNECT and closes at once while another client
publishes QoS 1 to its subscription, then resumes with Clean Start 0. The broker's own
loss of that offer is fixed: the delivery subscription is DRAINED at detach
(`docs/ARCHITECTURE.md`, "Delivery subscriptions are drained at detach"). With that
witness some rounds still wait for AckWait (7 of 36), and in the traced failing rounds no
offer reached any broker callback. These remain:

- **A push JetStream routes to no subscriber.** A message selected under stale interest,
  or routed after the UNSUB, reaches no subscriber, and push-mode `didNotDeliver` does not
  requeue it, so it is redelivered only at AckWait (pinned v2.15.4; corrected on
  nats-server `main`, not in a release; `docs/known-upstream-issues.md`,
  PUSH-DIDNOTDELIVER). The
  remaining failing rounds are consistent with this; they are not individually attributed.
- **A late NAK can duplicate.** A NAK decided before the successor mapped the same routed
  offer is published after it: on the durable path, one extra copy with the same packet
  identifier and DUP set. A fast-path QoS 1 allocation absorbs it ("The QoS 1 fast path").
- **An allocation already in flight at the detach** (registration pending, or an open send
  section) is not replayed by the resume and settles on its own path or at AckWait.
- **A marker for a durable the session no longer references** is skipped by every reader
  and stays in memory until a settled reader pass, a purge of that durable or a clear.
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
- **A rejoined shared group** another member kept alive, rejoined before a settled reader
  pass pruned the old marker, gets one extra offer at most; after a settled pass that
  message is re-offered at AckWait.

`TestWSPahoV311` and `TestWSPahoV5Session` still wait for the old connection's
deregistration before publishing, because "published while offline" means after the broker
processed the DISCONNECT.

### No Local is decided when the message is owned

[issue #119](https://github.com/nberlee/mqtt-nats-broker/issues/119): No Local is decided
when the broker takes ownership of a message and carried by it, not re-judged from a
re-SUBSCRIBE's later option ([MQTT-3.8.3-3], [MQTT-3.8.4-4]); see `docs/ARCHITECTURE.md`,
"No Local is decided when the message is owned". Three gaps remain.

- **Another server run does not enforce it.** The tags are keyed by a per-run secret, so a
  self-published message forwarded by another run (after a restart, a takeover, or a QoS 2
  hold moved to another broker) is delivered to its publisher. No Local fails open, never
  dropping a legitimate message.
- **The order is per connection.** Where a displaced connection keeps serving after
  ownership moved, a re-SUBSCRIBE on the other connection is not ordered against it.
- **The QoS 2 PUBREL window.** Fan-out at PUBREL lets subscriptions created after PUBREC
  receive the message ([MQTT-4.5.0-1]), including self-echo to a No Local filter the
  publisher created in that interval, new behavior from
  [issue #119](https://github.com/nberlee/mqtt-nats-broker/issues/119). The window is
  pre-existing and is the defect to repair; `TestPubRelWindowSelfEchoResidual`
  characterizes it.

### An ambiguous record write COMPLETES rather than aborts, once it is settled

A save whose outcome is unknown is settled by re-attempting its exact bytes at its own CAS
base, never by calling the write dead (see `docs/ARCHITECTURE.md`). What it does *not*
promise:

- **A wedged proposal keeps the session unresolved across passes** until the pipeline
  settles it (apply, or a leader transition), bounded by the pass cadence: an availability
  cost, not a correctness one.
- **For operations the client was never positively acknowledged for, the ambiguity now
  COMPLETES.** A SUBSCRIBE with no SUBACK, the 3.1.1 UNSUBSCRIBE, and a refused CONNECT's
  lifetime grant keep their mutation once a resolution verdict is obtained, unless a
  competing write intervened; a granted Session Expiry Interval of 0 therefore ends the
  session at that close although the CONNECT was refused. **A shared membership can
  survive a failed SUBSCRIBE on a second route, and it is not a resolution verdict**: its
  eager per-filter write may land while the final update and compensation both fail, so a
  resume restores a filter the client was never acknowledged for (local state; whether the
  record agrees is the arbitration question). The shared QoS 2 affine provisioning is not
  a second acknowledged caller: its per-filter SUBACK failure is truthful.
- **What the shared QoS 2 affine provisioning DOES leave durable is the path itself, and
  the settlement removes it when no membership owns it.** A generation MINTED by that save
  is unwound under the resolver's token unless a membership owns it or it owes a STARTED
  DELIVERY; a re-established one is excluded. The unwind's consumer delete, if it fails,
  leaves an unreferenced durable with **no retry anchor**: since
  [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) course E the orphan
  sweep does not collect an affine consumer, so it stays until an authorized lifecycle
  cleanup or an operator removes it. A failed assignment scan still releases the
  subscription and the charge; the streaming discard is PARTIAL (the remaining
  assignments and the consumer stay pending, not deferred to the orphan sweep), and an
  unreadable claim
  wedges affine CLAIM reconciliation account-wide until it is repaired or removed (the
  sweep's other phases, PUBREL durable reclamation included, keep running). The RESIDUAL
  is the crash window between the ambiguous save and its settlement: after a restart the
  resume re-establishes the path and only session TEARDOWN removes the durable consumer;
  a later shared QoS 2 SUBSCRIBE reuses the generation and consumer but deletes and
  refunds nothing. Its MaxAckPending charge is process-local and lasts the life of the
  provisioning process (the broker's, for a never-expiring session); a restart drops it
  while leaving the durable. The reclaim adds one arbitrating CAS site
  (plus retries and probes) to the exposure of the same-base leader-transition overwrite
  below: its frequency, not its class or window.
- **The packet's two unwinds discard this generation's assignments BEFORE the CAS that
  arbitrates whether they still own them**, so a cleanup save lost to a remote winner that
  PRESERVED the generation discards that winner's started QoS 2 delivery ([MQTT-4.8.2-5]
  applied to the wrong owner), monotonically. The settlement reclaim does not have this
  exposure; the class remains in `rollbackSubscribePacket` and the unused-path unwind,
  both tracked in [issue #52](https://github.com/nberlee/mqtt-nats-broker/issues/52).
  Session teardown never had it (`claimTeardown`).
- **SEPARATELY, the v5 UNSUBSCRIBE is acknowledged**, its UNSUBACK carrying the true
  per-filter reasons whenever the attempt's landed continuation has fired by the packet
  tail's flag load. Whenever PROOF is unavailable there (a deferred resolution, an
  unreadable read, an ambiguous or rejected re-attempt), the unsubscribe may be durably
  applied while the 0x83 stands; the guarantee is at the flag-load point, not the socket
  write, and is NOT claimed strictly narrower than before (an ambiguous re-attempt can
  apply an unsubscribe the original alone would not have). 3.1.1 is unaffected.
- **A DISPLACED connection is not acknowledged, with one interleaving left open.** The
  acknowledgment is refused once this connection's server-initiated DISCONNECT was
  ATTEMPTED; a displacement that detaches without notifying (0x8E refused by the CONNACK
  gate, or its claim already spent) after the ownership sample can still receive its
  UNSUBACK, the pre-existing "nothing gates non-DISCONNECT traffic" residual, narrowed.
- **Base 0 is not excluded: the create is conditional
  ([issue #31](https://github.com/nberlee/mqtt-nats-broker/issues/31)).** An ambiguous
  create is settled by RE-ATTEMPTING it like any base; an absent record whose re-attempt
  is refused 10071 is still classified foreign fail-safe, for the reason item 7 of "A
  definite record-CAS rejection is settled by a probe, with bounded convergence" states.
- **A record found BELOW the attempt's base is classified foreign fail-safe**, not proven
  (it implies a reset or re-provisioned store); nothing is adopted or written there.
- **A FOREIGN unconditional write can supersede this broker's conditional write, and that
  is not fixed here.** If our re-attempt is admitted and an unconditional foreign write
  lands afterwards, the record holds a body this broker never wrote while the session
  believes its write settled (the reverse order is refused). This is the pinned
  per-subject-CAS linearization contract failing (`docs/ARCHITECTURE.md`, "JetStream
  behaviors this design depends on") for every arbitrating CAS; the resolver adds
  frequency, not window. Closing it is out of reach, so `$MQTT_sess` carries a **parent
  pointer** that makes the outcome recognisable (next section).
- **This broker's original and its re-attempt cannot both commit**, being conditional
  writes off one base (the same-base boundary below). The retained tolerance (identical
  bytes, `MaxMsgsPer: 1`, one record at the adopted sequence) is defensive depth, not
  coverage of the unconditional route; no cluster test exercises the double commit itself,
  only its consequence.
- **An ABSENT record is fail-safe too, and one window stays open.** An absent subject is
  not proof the attempt is dead: a re-attempt refused **10164** leaves the session
  UNRESOLVED; one refused **10071** is classified foreign, the residual, since an
  unconditional foreign write that lands is still read as not-ours (a competing
  CONDITIONAL write is closed by the same-base boundary below). Narrowed from "absence is
  a verdict", not closed.

### A forked session record is RECOGNISED, and its recoverable grant REPAIRED

`$MQTT_sess` records carry `WID`/`PWID`, a parent pointer, so a survivor that provably
**CLAIMS the parent** of the record this broker was acknowledged for is recognised as a
SIBLING, which mints the repair grant; no record-derived route reports it as a takeover
([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)). The client is told
**0x89 "server busy, try again later"** instead of 0x8E, which invites the reconnect 0x8E
forbids. Five classified paths consult it: the definite rejection probe (bound and
unbound), the ambiguity resolver, the two CONNECT-time saves, and the persist
observation's eviction worker. See `docs/ARCHITECTURE.md`, "Recognising a forked session
record".

What it does NOT do:

- **The persist-observation route now classifies, asynchronously, and that leaves its own
  residuals.** A per-client eviction worker loads and classifies the surviving record; on
  a body claiming our own parent it answers 0x89 and leaves the displaced incarnation's
  delayed-Will outbox records pending. What that does not close:
  - a **lost observation is no longer lost**, and neither is a refused eviction: the
    committed-read backstop on the periodic pass re-reads every resident session's record
    and re-fires any trigger no decision consumed (`evictDecided`). The cost is LATENCY:
    convergence is bounded by the next backstop pass that reaches the session, not by a
    fixed interval, because the pass is serial and does blocking JetStream work
    (`docs/ARCHITECTURE.md`, "The session-record watch");
  - the watch can **duplicate or drop** deliveries (an ephemeral `AckNone` push consumer,
    no flow control, delivery state not quorum-replicated); duplicates are inert and drops
    are the backstop's business. Nothing recreates a deleted or inactivity-reaped watch
    consumer under a live manager: the backstop alone converges until the next manager
    start;
  - the MOVED-record and lost-observation subcase is closed outright (every broker is
    built from this tree; see the Compatibility boundary);
  - a record that was **deleted** rather than moved is handed to the ownership marker,
    which converges an UNBOUND session. **Its BOUND outcome is split, and only one half
    converges.** Where the session's generation reads noncurrent in its authority
    (outstanding or retired), that standing plus the record's absence plus a full in-fence
    revalidation is a LICENCE: the periodic pass retires the bound session with no client
    traffic, reporting **0x89 "ownership unsettled"**, never a takeover
    ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)). **Without that
    licence** (the authority unreadable or undecided, or still reading this generation
    current) **the deleted-record shape does NOT converge a bound session that never sends
    another packet**: the marker stays armed and the bound settlement runs only
    pre-dispatch on that connection's readLoop. A conformant client converges within about
    1.5 Keep Alive intervals; a **Keep Alive 0** client that goes silent may stay resident
    for the life of the connection (`docs/ARCHITECTURE.md`, "A definite record-CAS
    rejection is outstanding work";
    [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)). That half is a
    **permanent stated residual**, not filed work: absence is an ownership fact but not a
    successor fact, and inferring a successor from it is what issue #40's site 3 refuses.
    When the store only failed to load the record, the client's fresh session is the
    [issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111) /
    [issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112) exposure, not a
    broker guarantee. **The disposal reports one `0x89` for every route to it**: a
    vanished, unreadable, undecodable, below-base or valid-shaped stranger record. Since
    [issue #190](https://github.com/nberlee/mqtt-nats-broker/issues/190) the
    deleted-record routes log their observations at Warn (`docs/ARCHITECTURE.md`, "What
    each step logs"); the CONNECT and subscription-arbitration routes' own rejection arms
    still log only the vocabulary line. **Even on the reporting routes, an operator cannot
    tell a removed record from one the store could not load**: both give `wrong last
    sequence: 0` and "no message"
    ([issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110) /
    [issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111));
  - a **serving window**: between the observation and the worker's decision the displaced
    client is still served for the worker's latency (a record read plus bounded retries);
    any record write it triggers is CAS-rejected, and deliveries in the window are the
    exposure a lost notification always had;
  - a **lost newer observation can leave an older verdict's vocabulary to apply**: the
    worker decides from knowledge at least as new as every observation delivered before
    its decision, never newer;
  - a **clean-start** fork sibling CONCEDES: a create is parentless, so a clean-start
    sibling and a parentless create pair both concede at arm 2's `ackPWID` conjunct (see
    R-create below). The one-hop limit applies everywhere, including through an UNRESOLVED
    local attempt: a remote sibling of an ambiguously landed, unadopted save CONCEDES,
    while a sibling of the acknowledged record still classifies forked; a stale pair can
    only narrow the verdict, never manufacture a false forked one. Conceding answers
    `0x89` ownership-unsettled with the Will taken through ordinary handling
    ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86));
  - the **timer-cancel** consequences: both verdicts cancel the session-expiry timer (this
    broker may not write the record either way);
  - on eviction, on both verdicts, the eviction tail discharges a parked deferred action,
    or hands a bound connection's live Will to ordinary handling, before the notification
    and the close ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86));
    the worker runs no cancel scan, the displaced incarnation's Wills being the claimant's
    business at fire time;
  - on the forked verdict the preserved outbox record can **still be cancelled at
    `FireAt`** by its lineage-blind anchor, whose `minAt` any later acceptance lowers
    (filed separately);
  - **shutdown-time observations are dropped** once the dispatch gate closes or the
    watermark map is nilled;
  - **warm-up**: a stored record without lineage gets `{WID, PWID: ""}` on its first save,
    which the classifier refuses, so only the SECOND save yields a classifiable
    acknowledged pair; the same two-save warm-up applies after any state reset.
- **The recoverable subset of the erased grant IS repaired**, and the rest is not. The
  reconnect re-asserts the DELTA between the record this broker was acknowledged for and
  its parent: plain membership with its v5 options, both consumer identities of a
  multi-level filter, the drains an acknowledged packet staged, the void-register
  verdicts, and the PUBREL consumer where the survivor has none. The only applier is the
  client's own CONNECT, under the accept-save CAS (`docs/ARCHITECTURE.md`, "Repairing a
  recognised fork"). What it does NOT repair:
  - it repairs only a fork of a record **this broker authored**, and never the first
    record after a teardown re-mint; a generationless or parentless record is repaired
    by NOTHING;
  - only on **this broker** and only while the survivor it conceded to is still the
    current record in the same incarnation: the capsule is memory, so a restart forfeits
    the repair, and any write since the verdict makes the anchor refuse permanently;
  - only where the survivor's **recorded grant EQUALS the retained baseline**: a
    filter whose recorded content differs is left to the survivor (the durable record
    wins), and the non-repair is counted in the merge's log line. Equality shows only
    that the survivor recorded nothing this broker can see (the repair-authorization
    residual below);
  - **one losing branch, not the union of all recognised losses**: the first reconnect
    whose accept CAS lands invalidates every other broker's capsule;
  - past the **cardinality bound** (256 capsules per account manager) the oldest client's
    repairable state is forfeited; clients that never reconnect here and merged
    reconnects (a merge does not consume its capsule) both leave capsules, so correct
    entries reach the bound, not only stale ones;
  - **two drains for one sid whose persisted content differs are refused, so a
    per-sequence progression is not repaired.** The claims stay safe; what is lost is a
    fact about one of them (a PUBREL intent, a packet identifier or a store attempt) that
    our branch acknowledged and the survivor's did not, so recovery may resend the payload
    of a delivery it still sees in the PUBLISH phase, as the survivor's branch would have
    with no fork;
  - a session whose record exceeds **64 KiB** (`mqttGrantBodyMax`) is not repairable, and
    a SURVIVOR over that bound refuses the whole merge for that pass; the capsule outlives
    the refusal (a re-driven pass against a readable sibling can still merge) and dies
    once a landed save makes the record this broker's own. A very
    large subscription set forgoes the repair rather than doubling its footprint;
  - a repaired **QoS 2** membership whose PUBREL provisioning fails refuses the CONNECT
    (`processSubs` runs before the success CONNACK;
    [issue #54](https://github.com/nberlee/mqtt-nats-broker/issues/54));
  - **shared-subscription membership and its acquisition-release verdicts are not
    repaired** ([issue #159](https://github.com/nberlee/mqtt-nats-broker/issues/159)). An
    acknowledged shared SUBSCRIBE or UNSUBSCRIBE on the losing branch is not recovered: an
    addition or a changed grant is lost, and a removed membership may remain. Where the
    survivor names an acquisition whose release already completed, every resume is
    refused before a success CONNACK, repeated resumes do not repair it, and a clean start
    discards the affected session state; this holds for a 3.1.1 client too. The population
    is foreign-authored session records (the same-base boundary below), not competing
    broker-authored conditional writes. Issue #54 neither recovers these changes nor
    resolves that refusal;
- **The verdict does not prove the survivor erased us.** A teardown claim is a full-body
  CAS off the same base, so a sibling can merely have become current after `clear()`
  deleted our record; only "not demonstrably a successor of ours" is established.
- **The ambiguity path's treatment.** `disposeForeignStateLocked` DISCHARGES the parked
  deferred disconnect's Will against its original deadline
  ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)). **What the
  discharge does NOT carry is the session's expiry**
  ([issue #30](https://github.com/nberlee/mqtt-nats-broker/issues/30), accepted
  as a residual 2026-10-12): no session save and no expiry scheduling, so expiry is left
  to the surviving record and its recovery, with no guarantee measured from the original
  deadline. Retained `uncertainLanded` continuations are not cleared, stay reachable while
  the old object is referenced, and have no fixed reclamation bound. Both are
  PRE-EXISTING and rare: they need an ambiguous write and then a foreign verdict.
- **The bound 0x89 close leaves the session resident with its marker armed.** For a
  never-expiring session the state terminates after one silent, failed pre-CONNACK
  reconnect (its accept save is CAS-rejected, evicting the object), or sooner if the
  periodic unbound settlement runs first.
- **The one-hop limit is reached by ordinary operation.** Once a landed save advances the
  acknowledged pair from `{a,p}` to `{c,a}`, a delayed sibling `{b,p}` of the PREVIOUS
  record classifies as unrelated and concedes.
- **Detection is LIMITED by an unstamped stored record, not disabled by it.** Siblings of
  a stamped base are detectable; a fork based on the unstamped record itself concedes
  until one save establishes a new base.
- **Takeover versus takeover at one base is arbitrated by the record CAS**
  ([issue #31](https://github.com/nberlee/mqtt-nats-broker/issues/31)): two
  broker-authored conditional writes off one base give one winner and a
  definitely-rejected loser that re-drives onto it (the same-base boundary below). NOT
  recognised: the pair produced by an unconditional foreign write, where both records
  exist and the loser's is erased; a create is parentless, so that pair concedes, as does
  a clean-start side. A side whose observation was lost decides nothing until the
  backstop reaches it.

  **A CREATE IS PARENTLESS, and the recognition it would supply is GIVEN UP**: no create
  draws a parent from any source, since every such route was equally reachable by a
  FALSE fork ([issue #33](https://github.com/nberlee/mqtt-nats-broker/issues/33)). The
  create side can only miss a recognition (it concedes), never report a false fork.

  - **R-create: the parentless create pair is not recognised.** Two records without a
    parent concede from either orientation at arm 2's `ackPWID != ""` conjunct, so the
    erased side concedes about a takeover nothing arbitrated. This covers every
    create-side sub-route: a creation, a reopen, a first-ever interval and a client whose
    earlier lifecycle retired. The vocabulary is the same 0x89
    ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)) and no durable
    Will state is destroyed; the cost is the REPAIR, since a concession mints nothing.
    **The residual is conditioned on EVIDENCE, not on a rollout**: it stands until a
    route yields a true create-pair verdict without false ones. A reserved parent token
    on the record-absent arm is refused
    ([issue #33](https://github.com/nberlee/mqtt-nats-broker/issues/33)).

  - **R3: a delayed same-base proposal that outlives an interval. CONDITIONAL: whether
    this interleaving is reachable is NOT settled**; its exclusion by proposal ordering
    and the in-process per-subject guard is argued but not verified against the pinned
    server. If a child write admitted against record `P` applies after `P` was retired and
    deleted and a create `X` took its place, the verdict is a CONCESSION and nothing is
    repaired. Its other costs, all PRE-EXISTING: `X`'s granted state is lost; the
    restore's deletion of the survivor (an unmarked record of a noncurrent generation) is
    destructive where it added state; the
    [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) stranded-session
    route applies; and a delayed STATE-CHANGING save can have its client acknowledged for
    membership the fence then deletes. The same-base boundary below neither states nor
    closes R3 (a DELETE and a create at base 0); both writers' batch behaviour is the same
    code, measured in `test/depproof/README.md` (R-batch).

  - **R4: out-of-band record deletion.** `$MQTT_sess` must have `DenyDelete == false` for
    the broker's own deleter, so an operator deleting a live record leaves the authority
    untouched, and the next parentless create is a CONCESSION against a broker
    acknowledged for either the deleted record or its predecessor. Eliminating it needs
    durable evidence of the record actually deleted, which no in-broker fence can supply
    for a deletion the broker did not perform.

  - **Not a recognition route: a teardown claim can be regressed by a write it cannot
    exclude.** The `clear()` teardown claim is a full-body CAS at the record's sequence;
    an UNCONDITIONAL foreign write is not excluded (a conditional successor off the same
    base is, by the same-base boundary). **Only ONE ordering is reachable**: claim-FIRST,
    then the unconditional write, which evicts the marker and leaves a hollow survivor
    that the restore deletes as obsolete, so a client whose save succeeded can lose its
    resumable state. This is the claim-apply window every `clear()` caller carries;
    narrowing it needs durable evidence of the interval a claim overwrote, new durable
    state for every caller.

  **What the AUTHORED-RECORD fork retains.** Two CAS writes off a base this broker held
  still classify as siblings, and `sess_fork_repair.go` still repairs the grant one
  erased. The accepted CONNECT's authority and record commit together or not at all
  (R-batch, measured in `test/depproof/README.md`).

  **The same-base boundary (authoritative; other sections reference this one).** Three
  parts; do not collapse them:

  1. **Closed.** Two BROKER-AUTHORED CONDITIONAL writes on `$MQTT_sess` taken from one
     base cannot both apply. Every broker-authored writer of the record subject (the
     accept batch, the non-accept save, the teardown claim, the expiry sweep's stamping)
     sets `Nats-Expected-Last-Subject-Sequence`, and the admission trichotomy of
     [issue #34](https://github.com/nberlee/mqtt-nats-broker/issues/34) closes it: in the
     same term the second is refused as in-process contention; an expectation read in an
     ended term is R-old (the captured-term comparison); one read and proposed in the new
     term is R-new. No statement here may explain live behaviour by "two writes off one
     base can both apply".
  2. **Still open.** The same durable END STATE (a foreign body in the one slot, off a
     base this broker held) is reachable by any **foreign-authored** write: an
     unconditional one (a headerless publish to `$MQTT.sess.<domainTk><cidHash>`), or a
     conditional one expecting the current sequence while carrying lineage fields its
     author chose. `test/depproof/README.md` scopes the proof to writes carrying a
     per-subject expectation, and `createOrRestoreSessionWithin` validates no provenance,
     adopting `WID`/`PWID` as given. "An unconditional foreign write" is this corpus's
     shorthand for the class; only the admission-order claims (superseding this broker's
     in-flight conditional write, the teardown claim's claim-first ordering) depend on the
     write carrying no expectation. The reserved-namespace guards deny `$MQTT.>` to MQTT
     clients; they are not a guard against permitted NATS publication.
  3. **Untouched**, for reasons that differ per stream. **Deletes** carry no per-subject
     expectation. **`$MQTT.inflight.`**
     ([issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38)) needed no
     lineage (identity conditioning plus bounded destruction). **`$MQTT_qos2assign`**
     ([issue #37](https://github.com/nberlee/mqtt-nats-broker/issues/37)) funnels every
     claim write through one CAS helper that always emits its expectation;
     [issue #67](https://github.com/nberlee/mqtt-nats-broker/issues/67),
     [issue #68](https://github.com/nberlee/mqtt-nats-broker/issues/68),
     [issue #69](https://github.com/nberlee/mqtt-nats-broker/issues/69) and
     [issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70) are findings this
     closure does not speak to. **`$MQTT_qos2in`**
     ([issue #36](https://github.com/nberlee/mqtt-nats-broker/issues/36)) carries its
     expectation on every write;
     [issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66) and
     [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) are findings it
     does not speak to. **`$MQTT_origin` and `$MQTT_teardown` are not in scope at all**:
     neither stream's records exist and both are REFUSED at startup. Nothing above retires
     a statement about any of these.

  **So the classifier is retained, on part 2.** Its predicate
  `found.PWID == ackPWID && found.WID != ackWID` establishes only that the survivor
  CLAIMS the same parent, never descent; that suffices to withhold a takeover verdict,
  which would dispose the session (`sess_rejected_write.go`, foreign arm) and skip the
  repair capsule.

  **What the re-founded route costs the REPAIR, stated as a residual.** The conflict
  predicate (`mqttSurvivorDecidedGrant`) re-asserts our delta for a filter only where the
  survivor's grant EQUALS the retained parent's, read as "the survivor made no decision
  about this filter"; with a foreign-authored survivor, equality is no evidence about
  intent. It is bounded, not an invariant: anything the survivor states DIFFERENTLY is
  left alone, counted and logged; the re-assertion runs only under the client's own
  CONNECT accept-save CAS; and an actor able to publish an arbitrary body to
  `$MQTT.sess.<domainTk><cidHash>` can already set that session's state. Repair
  authorization is therefore weaker than classifier retention.

  Both remaining bounds hold. **No false verdict can resurrect state**: a capsule minted
  by the persist-observation route is never APPLIED to a create (the anchor requires
  generation equality). The **surviving record is deleted by the CONNECT restore wherever
  it carries a noncurrent generation**: R3 by construction, R4 only when the survivor
  carries one. Every pair of creates concedes, and no interleaving produces a FALSE fork
  between two creates.
- **The cross-election Raft window is not reproduced by any test.** Within one leader's term
  two broker-authored writes are held in the admission window together
  (`TestMQTTTakeoverRecordWritesMeetBeforeApplyReplicated`). For the fork the tests stage
  the DURABLE OUTCOME (two records off one parent, the later surviving under
  `MaxMsgsPer: 1`) with an unconditional store. Not reproduced: a new leader's admission
  against stale applied state, the cleared in-process map, two success PubAcks to distinct
  brokers, and a second election. The replicated fork tests pin only that the pair
  survives Raft, a broker handoff and a node restart.
- **A drain whose consumer another broker decided is NOT reinstated, and what only it
  carried is lost
  ([issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)).** Fork repair
  omits (identity and contents) a DRAIN of ours whose consumer the survivor's tenure
  disposed of. Where that drain carried drain-only work (a PUBREL intent persisted before
  its exchange's PUBREC advance, or an identity-bound release request), an owed PUBREL can
  stay unproduced, or a nonterminal exchange can keep its packet identifier, Receive
  Maximum capacity and resource holds for the generation's life (a Receive Maximum 1
  client then receives nothing further); a reconnect alone does not repair it. Scope: a
  recognised erased branch carrying a drain the survivor lacks, AND a cross-broker
  settlement deciding its source, AND such drain-only work. Ordinary crash and reconnect
  recovery is unaffected; no completion is inferred and no identifier released from the
  omitted drain. A MEMBERSHIP whose consumer was decided keeps its grant and
  gets a fresh consumer from the resume reconcile; what that consumer could no longer
  deliver is the vanished-durable repair's existing loss.
- **Fork repair's fence can refuse a CONNECT under sustained authority writes.** When fork
  repair reinstates a consumer, any outbound-authority write since fork repair read it (a
  disposal, or an unrelated write by a still-live predecessor connection) forces a full
  re-drive; under sustained writes the existing bounds (three full re-drives, the
  ownership deadline) end the CONNECT in a retryable refusal. An unreadable fork-repair
  read also refuses the CONNECT before its accept, the repair kept for the retry.

### A definite record-CAS rejection is settled by a probe, with bounded convergence

A rejected session-record CAS is settled by re-attempting the write so a fresh CAS
arbitrates ownership (see `docs/ARCHITECTURE.md`). What it does *not* promise:

- **For an UNBOUND session, convergence is bounded by the pass's SCHEDULING, not by the
  sweep interval alone.** The settlement runs on the next periodic pass that reaches the
  session, a serial, unbudgeted walk doing blocking JetStream work per candidate, so a
  session late in the walk waits roughly the interval PLUS the backlog (order N x the
  JetStream request timeout). A pass budget is a candidate follow-up, shared with the
  residency residual; until then the bound is "the next pass that reaches this session".
- **A BOUND session is settled before its next packet is dispatched, and that is narrower
  than "never serves a displaced client".** The per-packet gate in `mqttParse` serves only
  on a landed CAS; otherwise it closes the connection with a `0x89` ownership-unsettled
  ATTEMPT when the probe proved the session foreign (no successor claimed;
  [issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)), a `0x89` "server
  busy" attempt when nothing was established, and SILENCE when the session was found
  REBOUND (the displacement owns the notification). Each is an attempt, not a delivered
  packet (see (10)). A refused ownership claim is retried while this connection is still
  the owner. What that leaves:
  1. **Outbound deliveries continue** to the displaced client until an inbound packet
     triggers the settlement, the periodic backstop reaches the session, or the
     connection ends; closing that needs a delivery-side gate, which nothing provides.
  2. **A silent client with keepalive 0 is never reached by the pre-dispatch gate.** It
     converges at the periodic backstop pass or at unbind; for the gate, the bound is a
     conformant client's PINGREQ, about 1.5 keepalive intervals.
  3. **The packet that races the marker's arming is served.** A rejection landing after a
     packet's pre-dispatch check is seen by the NEXT packet; this is inherent to
     check-then-dispatch, since arming happens inside the save on the dispatch path.
  4. **A no-verdict close may drop a connection whose session was still ours**, the
     availability side of failing closed; the Will follows the ordinary close rules,
     including the rejected-close Will publication residual below.
  5. **While suspended by an unresolved write of ours, the connection fails closed
     immediately without probing**, and the teardown follows the deadline-bounded
     courtesy write ([issue #39](https://github.com/nberlee/mqtt-nats-broker/issues/39));
     that 0x89 goes through the shared claim, so a displacement that already notified
     this connection makes the close silent.
  6. **The protection is per OWNING broker** (see the last bullet): no broker acts on
     another's residents.
  7. **The AT-BASE false foreign verdict is CLOSED at every CAS base, base 0 included;
     one fail-safe residual remains.** The uncertainty resolver RE-ATTEMPTS the attempt's
     exact bytes instead of reading the base sequence, and every create is conditional
     ([issue #31](https://github.com/nberlee/mqtt-nats-broker/issues/31)), unqualified
     for two broker-authored conditional writes (the same-base boundary). What remains is
     a parentless record arriving by a route no CAS excludes (an unconditional write, or
     an out-of-band deletion then a create), which the loser cannot tell from a takeover;
     closing it needs a durable identity for the empty-subject interval. Still open, and
     NOT covered by the closure:
     - **an absent record whose re-attempt is refused 10071** (nothing in process for the
       subject). That does not prove the ORIGINAL proposal dead, and a body landing
       afterwards by an unconditional foreign write is still classified foreign, evicting
       the session and closing a live connection before its own write lands. Narrowed
       (10164 defers instead of disposing), not closed; see the settlement section below.
       That close reports `0x89` ownership-unsettled rather than `0x8E`, and the Will is
       CONSUMED rather than discarded
       ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)).
  8. **An ambiguous probe's fail-closed close parks a memory-only teardown**, so a crash
     before resolution loses the parked Will and the original expiry deadline (the
     pre-existing parked-teardown exposure, newly reachable from this path).
  9. **The park after an ambiguous probe is not guaranteed.** The periodic pass's
     bound-uncertain resolver can classify foreign and dispose first, reaching the
     owed-Will arm the Will bullet below names.
  10. **At most one server-DISCONNECT ATTEMPT per connection, which is narrower than one
      delivered packet with the right reason.** The per-connection claim
      (`mqttClaimDisconnectLocked`), shared by the four displacement paths, the
      parse-error footer, the packet-too-large 0x95 and the shutdown drain, bounds the
      COUNT [MQTT-3.14.4-1]; `shutdownDisconnect` reserves it under the lock and writes
      after releasing it. What remains:
      - **Zero notifications is a legal outcome**: the socket can close before the
        asynchronous displacer notifies; a 3.1.1 or size-suppressed build never reaches
        the claim; a connection displaced before its own CONNACK is closed silently by
        design ([MQTT-3.2.0-1]); and the shutdown drain can spend its reservation and
        write nothing (suppressing a competing displacement DISCONNECT) if the process
        dies or the capped write fails.
      - **A notification can be dropped for an already-acknowledged client**: a notifier
        entering before the CONNACK write reads the gate `false`, so the client gets a
        success CONNACK followed by a silent close (accepted). The displaced CONNECT's
        goroutine continues until the close lands, its writes CAS-rejected by the
        session record once another broker moved it.
      - **Which reason wins is race-determined**: a 0x89 claimed just before a real
        takeover is never corrected to 0x8E; a client told 0x89 by mistake reconnects and
        is handled normally.
      - **Non-DISCONNECT packets can still trail the final DISCONNECT** until the close
        lands (a PINGRESP, or an in-flight PUBLISH), which [MQTT-3.14.4-1] also forbids.
        The reader-owned parse-error and 0x95 DISCONNECTs seal the output gate; the
        displacement notifications do not, and closing that needs a delivery-side gate.
      - **The notification write is deadline-bounded**
        ([issue #39](https://github.com/nberlee/mqtt-nats-broker/issues/39)), but the
        persist observation's eviction worker issues it inline under `c.mu`, so a stalled
        client occupies that worker for a time this design puts **no figure on**. The
        worker defers to a gate holder, and that deferral can lose the eviction (bounded
        retries, then a refused exit).
      - **In-process, so no wire, stream or record state is involved** (see (6)).
  11. **The gate hold is bounded against non-blocking writers only.** "At most one probe
      per arming, roughly three JetStream timeouts" needs the record fence to reach the
      waiting settlement once its holder releases. The TRY-BARGE half
      is closed: `beginRecordTx` announces itself before contending on `sess.mu` and
      every NON-BLOCKING acquisition refuses while an announce is outstanding, so at most
      one already-admitted transaction precedes the settlement. Still open is
      BLOCKING-vs-BLOCKING: `Cond` gives no FIFO, so identity churn can starve one waiter
      indefinitely (at most one blocking caller per session is an observation about the
      call sites, not an enforced invariant), and a same-client-ID CONNECT can fail
      against a starved waiter's gate hold. The RECIPROCAL cost is accepted: while
      blocking writers keep arriving, non-blocking writers can be refused indefinitely and
      retry only on events (packet tails, redeliveries, register stores, the periodic
      pass), so a refusal on a session that then goes idle waits for the next event. The
      void-verdict release handoff is deferred the same way, lengthening the memory-only
      window for a staged verdict (usually converged by the prioritized transaction's own
      landed save). The never-expire close stamp, which does not retry, takes its
      unordered fallback more often, reaching the same one-body exposure (the last bullet
      of this section). Per broker, in-process only.
  12. **A takeover still mid-flight can have its Will published by this connection's
      close.** Before the rebind is observable (a CONNECT holding the gate longer than the
      spin without having rebound yet), a bounded retry that gives up while the session is
      still ours marks the Will owed, whether or not its 0x89 attempt is written, and the
      takeover's later discard preserves an owed Will by design; narrow, and the same
      Will-disposition race
      [issue #42](https://github.com/nberlee/mqtt-nats-broker/issues/42) tracks.
- **Sustained contention holds the object for as long as it lasts.** A readback that finds
  the record at the probe's own base sequence, or that cannot be performed, establishes
  nothing, so the object is kept, at one probe per pass, indefinitely if the contention
  never clears (JetStream returns 10164 while a write for the subject is in process, so a
  base-sequence read is not ownership).
- **A rejected close still publishes its Will, and the settlement cannot retract it.**
  When an ordinary close's disconnect save is CAS-rejected by a remote takeover, the Will
  is published by that close before the rejection is classified. **Accepted as a residual
  ([issue #42](https://github.com/nberlee/mqtt-nats-broker/issues/42) arm (a),
  2026-10-12):** a remote takeover racing an ordinary finite close can cause one unwanted
  immediate Will, which subscribers may read as a false offline notification; it is never
  a lost Will, and the scope is that close's publication, not an exactly-once guarantee.
  Retracting it needs a durable Will intent. The periodic pass's bound-foreign disposal
  does not reach the takeover arm
  ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)).
- **A rejected finite close that crashes before settlement loses its deadline
  ([issue #41](https://github.com/nberlee/mqtt-nats-broker/issues/41), accepted as a
  residual 2026-10-12).** A rejected finite disconnect save leaves `disconnectedAt` in
  memory only; a landed probe re-saves it, but a crash before any settlement write lands
  leaves the record reading as
  connected, so the persistent session can outlive its original expiry deadline. The
  15-minute sweep may stamp a later deadline, but no bound from the original disconnect
  is guaranteed, and the sweep's origin gate can defer it until the originating broker
  returns.
- **A takeover with the notification lost and NO local rejection converges at the
  backstop, not at the probe**: bounded by the next pass that reaches the session, not by
  a fixed interval ([issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)).
- **The marker is memory-only.** A crash drops it, benignly: nothing durable was written
  and the crash removes the object.
- **The record arbitrates the last accepted state transition; it is not a liveness
  lease.** A crash between the accept save and the success CONNACK leaves a record
  reading as connected with no connection behind it, and `Origin` is only a configured
  node name (uniqueness documented, not enforced). Ownership is revalidated by CAS.
- **Protection is PER SESSION, not per account.** A broker settles the rejections of the
  sessions IT owns; that covers the whole account only because every broker runs this
  code (Compatibility boundary).
- **The never-expire disconnect stamp has outlived its consumer.** Delayed-Will
  suppression now reads the Will anchor, not the session record, so for a never-expiring
  session the stamp is inert (every `DisconnectedAt` reader is an expiry path that
  pre-filters on never-expire). It is retained, and removing it is its own change. As
  the code stands it stamps inside a record transaction when one can be had; the
  acquisition is NON-BLOCKING, and a refused acquisition (an open or already-admitted
  transaction, or a free fence reserved for an announced waiter, residual 11 above)
  still stamps, unordered, leaving at most ONE body already marshalled with
  `DisconnectedAt = 0` that can land after the stamp. Stamping is not optional: skipping
  it would let the probe persist `DisconnectedAt = 0` at a newer sequence. The fence is
  never waited for, because a wait can span the awaited writer going ambiguous (making
  the close's entry uncertainty check stale) and a park after a wait timestamps the close
  up to a JetStream timeout late, re-opening an elapsed Will Delay. The in-fence arm
  parks the teardown if the record state is no longer resolved, and the refused arm makes
  no such check. The pre-existing finite-close window where the purge's own write
  publishes `DisconnectedAt = 0` before the disconnect save corrects it is unchanged and
  not bounded in time, since that corrective save can fail and the window then lasts
  until a later settlement succeeds.

### Delayed-Will suppression: the Will anchor, and what still escapes it

A delay-capable CONNECT allocates a Will anchor in its own acceptance batch on
`$MQTT_sess`, and every later acceptance of the same lifecycle lowers the anchor's `minAt`
to its acceptance time in its batch
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)). A claimant
suppresses a delayed Will only when `minAt`, an acceptance of that EXACT client strictly
newer than the connection that created the Will, is BEFORE the Will fell due. See
`docs/ARCHITECTURE.md`, "Takeover suppression (the delayed-Will anchor)". Its boundary
and residuals:

- **Two same-base claimant writes across a leader transition cannot both apply for a
  conforming `$MQTT_willq`**
  ([issue #34](https://github.com/nberlee/mqtt-nats-broker/issues/34)): neither claimant
  DIVERGENCE nor terminal REGRESSION (a reclaim overwriting a committed `done`) is
  reachable against the supported server.
- **What is refused.** **R-old** (a captured proposing term that outlives its term) is
  refused by Raft's captured-term comparison (`nats-io/nats-server#8370`, in the pinned
  floor since 2.14.4, re-verified on each bump by `make depproof`; further shapes refuted
  in `test/depproof/README.md`). **R-new** (a new leader admitting a CURRENT-term write)
  is refused by a readiness envelope and then by the per-subject expectation a serving
  leader reconstructs from its applied state, independently confirmed by a NATS
  maintainer
  ([`nats-server#8469`](https://github.com/nats-io/nats-server/issues/8469#issuecomment-5304075553)).
  The harness remains a canary rather than the sole proof. Post-start mirror/source drift
  is classified outside
  [issue #34](https://github.com/nberlee/mqtt-nats-broker/issues/34).
- **The DIVERGENCE class closes with R-new**: its admission question is the same
  trichotomy (in-process contention, R-old, R-new).
- **What the closure says nothing about.** `$MQTT_sess`, `$MQTT_qos2in`,
  `$MQTT_qos2assign` and `$MQTT.inflight.`, each audited on its own terms
  ([issue #36](https://github.com/nberlee/mqtt-nats-broker/issues/36),
  [issue #37](https://github.com/nberlee/mqtt-nats-broker/issues/37) and
  [issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38); see part 3 of the
  same-base boundary above). The apply-time log-order and next-sequence backstops are
  not mutation-proved and part of no claim.
- **Post-start source configuration remains outside the closure.** `$MQTT_willq`
  validation is a snapshot at manager initialization; a source added while a manager
  serves can replace the one-slot subject with foreign writes carrying no CAS
  expectation. The next initialization refuses that shape, but the live drift interval is
  not bounded by [issue #34](https://github.com/nberlee/mqtt-nats-broker/issues/34)'s
  conditional-write contract.
- **A duplicate is still possible where no terminal evidence exists.** The broker never
  discards completion evidence it holds, and still republishes when it holds none.
- **The sanctioned at-least-once duplicate, stated by its real boundary**: external
  publication with no durable evidence of completion. Two sanctioned triggers:

  1. **Lease expiry** with the publish externally done and `done` uncommitted (a crash, a
     pause, a partition or a stalled live broker all look identical).
  2. **Enqueue ambiguity**: retry exhaustion leaves an UNCONFIRMED create,
     `publishWillFailSafe` publishes immediately, and a record that did land fires again.

  **A live broker reaches this without failing.** The Will fans out first, then
  `mqttSubsBarrier` waits (bounded by SHUTDOWN, not the lease) before the QoS 1/2 copy is
  stored, so a CONNECT session restore with a few dozen subscriptions on a slow cluster
  can hold it past the 30s lease and a peer republishes with the persisted decision.
  **One stall yields two publications, not unboundedly many**: a third needs each
  successive claimant to also outlive its own lease or fail terminal reconciliation.
  Bounding the barrier is not the fix (it would trade a duplicate for a LOSS).
  **Accepted as a residual (2026-10-12):** subscribers can receive a duplicate Will when a
  claimant stalls past its lease during subscription restoration; do not advertise an
  unconditional maximum of two. End-to-end phase-aware ownership remains the fix if it is
  taken up. **This is the only duplicate class left.**
- **A Will anchor whose disposition is lost pins its lifecycle.** An anchor leaves only
  through its anchor transition, and a lifecycle retires only with no anchor left. Three
  routes leave one standing, each a stated residual the broker does not reap:

  1. *A crash while a broker holds the disposition* (before its anchor transition, or
     with an OWED Will in memory): the Will is lost, and its anchor stays.
  2. *A possibly-landed Will dropped by the retention cap or an orderly shutdown*: its
     anchor stays OWED; a record that did land still discharges it, one that never landed
     leaves it OWED for good.
  3. *A CONNECT refused before CONNACK whose anchor removal is still owed at an orderly
     shutdown*: the removal is dropped with a warning, and the anchor stays ARMED.

  Such anchors accumulate. A lifecycle holding 32 anchors refuses further delay-capable
  CONNECTs of that client (a CONNECT without such a Will is unaffected), and its authority
  and outstanding records are not reclaimed: cumulative retained state and admission
  pressure.
- **An acceptance survives a CONNECT that never receives its CONNACK.** The lowered
  `minAt` commits before the bind and the CONNACK, stays when a later exit refuses the
  connection, and will suppress the prior Will (the pre-CONNACK disclosure family);
  abandoning the acceptance removes only the anchors it allocated, never the `minAt` it
  lowered.
- **`minAt < FireAt` compares two brokers' clocks, in both directions.** A skewed
  accepting broker can suppress a Will that was owed, or fire one a reconnect was entitled
  to suppress. Nothing bounds skew.
- **An acceptance still UNCOMMITTED when the decision is taken cannot suppress, even
  though it qualifies.** A CONNECT whose acceptance time precedes `FireAt` but whose batch
  commits after the claimant licensed and published loses: the persisted decision is
  never re-derived. Neither a leader transition nor clock skew is needed. This is
  irreducible while eligibility is dated by the acceptance's own clock, a decision must
  be reached once the Will falls due, and an uncommitted write can be neither observed nor
  prevented from committing later; closing it means changing one of those premises
  (dating eligibility by durable confirmation, a specification change; blocking a due
  Will until all writers settle; or a cross-subject arbitration JetStream does not offer
  here). **No
  temporal bound is claimed**: an ambiguous acceptance write re-sends its ORIGINAL
  acceptance time, so the statement is logical, not a latency budget.
- **Administrative loss withholds or loses a Will; it never fires an obsolete one.** The
  decision reads the anchor through the authority, or the registry when the authority is
  gone ([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)). Pruning an
  authority whose lifecycle the registry still lists as active (or an unreadable registry
  shard) defers the Will indefinitely, neither published nor cancelled; removing an anchor
  from a surviving authority reads as discharged and cancels the Will. Both apply only to
  an undecided Will: a persisted publish decision is published by recovery without
  reading the anchor. A whole-bundle reset deletes `$MQTT_willq` and every queued Will.
- **A slow store defers a Will, never wedges one.** An unanswered authority read defers
  the Will to lease expiry and a later claimant; it is never lost or spuriously
  published. It also ends that claim pass, so the due Wills behind it, one already
  licensed to publish included, wait for the next pass (5 s) or for their own broker's
  timer. A terminal record whose anchor cannot be discharged does not end the pass: while
  `$MQTT_sess` does not answer, each one costs the pass up to four request timeouts.
- **Early cancellation is eager, never authoritative.** The claim pass may suppress a
  not-yet-due Will once its anchor shows a qualifying `minAt` (monotone); "nothing
  qualifies" never licenses a publication before `FireAt`. The phase is budgeted and
  cursor-fair, so under heavy churn it can fall behind, delaying but never changing the
  outcome.

### Session teardown: arbitrated across brokers, and fenced by the authority

Discarding a session (clean start, a v5 DISCONNECT with expiry 0, session expiry,
takeover-discard) runs under a durable **teardown claim** on the session record and
deletes only resources named after the **retiring session incarnation**
(`internal/mqtt/sess_teardown.go`, `sess_incarnation.go`). A broker that loses the claim
deletes nothing; the release is a sequence-targeted delete classified by re-reading; and
a CONNECT that can interpret the record finishes a claim it finds, so a crashed teardown
self-heals. A record the restore boundary refuses is not adopted by the CONNECT: a
reserved-namespace record with a valid generation is still finished by the expiry path
and the orphan sweep when it passes their checks (it decodes whole, so no null or shared
consumer entry in `Cons`, and its affine QoS 2 pair validates; one that fails them is
adopted by nothing), but one with no valid generation is adopted by nothing and persists
with its consumers until an operator resets the stream bundle.

The claim makes the generation noncurrent in the same atomic batch that marks the record
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133);
`docs/ARCHITECTURE.md`, "A teardown is one batch"), before it deletes anything, so the
fact survives an unconditional foreign write evicting the marker: the authority says the
generation is outstanding, and later retired, for as long as it or the client's registry
shard stands. The CONNECT restore reads the authority, and an unmarked record whose
generation it no longer serves is **obsolete**: not resumed, not torn down again, but
deleted alone at its exact sequence with a warning, so the client gets a fresh session
with Session Present false.
No broker writer produces that shape; it arises from an unconditional foreign write after
the claim, or from the
store's revival of a limit-evicted record after a restart
(`docs/known-upstream-issues.md`, MAXMSGSPER-REVIVAL). An authority the restore cannot
read refuses the CONNECT.

The repair is **truthful termination, never restoration.** The deleted consumers, holds
and in-flight registers are gone; the readers guarantee only that the session is not
served as though they existed. A client whose obsolete record was deleted gets Session
Present false, and its QoS 1/2 messages held by the deleted durables are lost.

Residuals and hard requirements:

- **The hollow interval is bounded by observation, not by an instant.** Until a reader
  acts on the foreign write, the survivor's broker still answers for the session; the
  next CONNECT for the client deletes the obsolete record, and nothing reaps it without
  one. The delay loses nothing the deletions had not already destroyed.
- **A finish can outrun the survivor's own observation.** A bound, silent Keep Alive 0
  client on the survivor's broker that dropped the marker observation then faces an
  ABSENT record, the
  [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40) shape: converged
  where its generation reads noncurrent in the authority, stranded where the authority
  cannot be read. The sweep defers its finish by a pass; a CONNECT adoption finishes
  immediately by design.
- **A whole-bundle reset loses every authority and registry**, along with everything else
  the seven streams hold
  ([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)).
- **A PUBREL durable standing under a RETIRED name is reaped, and the PUBRELs it held go
  with it.** Licensed by the name's RETIRED ownership record (written only by the batch
  authorizing the resource's deletion, never reversed during the epoch); LIVE-owned and
  ownerless PUBREL consumers are never deleted by the sweep. Such a consumer was left by
  a crash before the executor's delete or resurrected by a delayed CREATE, and nothing may
  adopt it. **It is eligible for deletion on the first pass that reaches the name**, with
  no stable-observation grace or instance fingerprint; the only vetoes are a session
  record that still names the generation or the durable (or cannot be read) and a
  consumer config that does not match its name. The delete is paced: a pass without a
  slot skips it, and it keeps its PUBRELs until a later pass
  ([issue #212](https://github.com/nberlee/mqtt-nats-broker/issues/212)).
- **A session record without a generation is rejected, not resumed.** A CONNECT that
  finds one fails with recreate guidance rather than falling back to hash-only names
  (whose discard could blind-purge a claimed held payload). No released broker writes
  such a record, and the remedy is to recreate the store. A record carrying a
  subscription in the reserved `$MQTT.>` namespace is refused on the same terms (see the
  namespace section of `docs/ARCHITECTURE.md`).
- **A refused restore that leaves the session resident, or a gate holder that is not a
  CONNECT, can defer a record's expiry to a later sweep pass.** A record-driven expiry
  that finds a due record while the client ID's gate is held yields and consumes its
  timer entry, and a reconcile worker or a delivery that meets a resident session leaves
  the record to it. A CONNECT holding the gate hands the record to a fresh read when it
  releases the gate with no session resident
  ([issue #234](https://github.com/nberlee/mqtt-nats-broker/issues/234)); a CONNECT that
  refuses while leaving a session resident hands nothing on (that session's own timer,
  its ownership eviction and the sweep decide the record), and neither does a holder that
  is not a CONNECT (a close's teardown, a resolver, a retirement finisher). A deadline
  inside such a window is not met. It is not stranded (`sweepSessionExpiries` re-arms an
  absent timer for a due record), but the DELAY is not bounded by one sweep interval:
  `reconcileResidentRecordState` runs ahead of it on the same goroutine (the
  unbounded-walk residual above).
- **A refused CONNECT's fresh read can delay a deadline it replaced.** The read replaces
  the installed entry under a fresh token
  ([issue #234](https://github.com/nberlee/mqtt-nats-broker/issues/234)); if it replaced
  a correct timer just before its deadline and its record read errors, it backs off and
  can fire after that deadline (the token keeps the obligation). A failed read the store
  reports as no record
  ([issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111)) settles the
  token, and the deadline waits for a later observation or sweep. A client whose CONNECTs
  keep refusing, each holding a session, can postpone its own session's expiry for as
  long as it does so, gaining nothing since every attempt is refused.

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

**What a teardown of an incarnation a peer is still serving can and cannot do.** It can
no longer destroy an acknowledged PUBLISH that no removal was entitled to reach: every
hold removal carries the highest sequence its remover was entitled to destroy, and the
`discarded` marker records that cutoff as its fence (an entitlement, not evidence the
hold is gone), so a LATER exchange on the same packet identifier reaps the marker and
proceeds instead of being answered `0x92`. Of the four arms, three purge; the arm that
waits out a release destroys nothing and re-competes. The per-arm cutoffs and licensing
criteria are not uniform and are stated only in
[issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66) (recorded in the
[issue #131](https://github.com/nberlee/mqtt-nats-broker/issues/131) dossier). **"Accepted
after some teardown enumerated" is not by itself a safety property**, and the claim is
not exchange-exclusive and must not be described that way.

Four residuals follow, none conditioned on a rollout:

- **A spared hold above the cutoff.** `STREAM.INFO`'s `State` and `State.Subjects` are
  separate store reads, so an enumerated hold can sit above the returned last sequence;
  it survives the teardown and is left to the orphan sweep. Leak, not loss. The subject
  map is not evidence that its subjects sit below the watermark, whose only use is to
  bound a destructive purge.
- **A stranded post-enumeration tombstone.** An exchange completing between enumeration
  and purge leaves its tombstone above the cutoff. Leak; the orphan sweep's
  unclaimed-hold arm reaps it, and a next PUBLISH on that identifier takes the
  reap-and-retry path.
- **A corrupt but readable fence** can over-purge up to its own value on the arm that
  adopts a pre-existing marker. This *is* loss, outside the condition because it requires
  record corruption; nothing bounds it, and the `MaxUint64` refusal only stops an
  unbounded purge.
- **A refused watermark leaves a partially torn-down session.** The clear fails rather
  than reporting the session destroyed, the record stays marked, and that client ID's
  next CONNECT is refused until an adoption succeeds. Fail-closed, self-healing, and
  **not reachable in contract** (the last sequence never rewinds under a delete, a
  replacement, a filtered purge, a compact at or below the tail, or expiry).

Every sequence identity above, the fence included, is scoped to **one stream
incarnation**; recreating `$MQTT_qos2in` alone is not SUPPORTED: the seven broker-owned
streams are one recreation unit, a proper subset is REFUSED at the next manager
initialization, and the supported operation is an all-brokers-stopped reset of the whole
bundle (`docs/ARCHITECTURE.md`, "The seven streams are one recreation unit"). Refused is
not prevented: nothing stops an administrative deletion, a manual recreation, a partial
restore, or a config mutation behind an already initialized manager. Two neighbouring
consequences (a delivery after discard, and the orphan sweep condemning a live remote
generation whose record is absent) are answered by
**[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)**: its release
classifier refuses the first, and its retirement proof gate retains for the second. A
spared hold stays serviceable by that peer, which is the population the classifier
answers.

This is **not** "exactly-once across a nats-server restart", and should not be
described that way.

The deviations that remain:

- **At-least-once live fan-out.** A failure between the core-NATS fan-out and the
  terminal commit re-runs the fan-out on the PUBREL retry, so QoS 0 MQTT subscribers,
  plain NATS subscribers and the retained store may see the message twice; the window is
  one JetStream round trip wide and cannot be closed.
- **Best-effort suppression of the duplicate stored copy in that same window.** Each
  PUBREL attempt of one generation stores with the same `Nats-Msg-Id` (from the record's
  immutable `Nmqtt-Q2Gen`), so JetStream deduplicates the retry across a broker restart
  and a stream-leader failover, but not across a nats-server process restart after the
  first copy was consumed and acked (`$MQTT_msgs` is interest-retention): QoS 1/2
  subscribers may then receive it twice.
- **A delivered exchange whose tombstone was already reaped answers a later PUBREL
  `0x92`** rather than `0x00`; Spec5 sanctions `0x92` during recovery.
- **A release that has already won its claim may still fan out after the discard
  completed.** A PUBREL takes a durable create-only **release claim**
  (`internal/mqtt/qos2_release_claim.go`) that a session discard competes for, exactly
  one winning **while a record occupies that subject**, so a discard that observes no
  claim is not followed by a delivery **of the exchange it enumerated**, and a purge's
  absence is never read as proof the exchange completed. The delivery *decision* is
  ordered against the discard; the delivery is not. A releaser that claimed first may fan
  out after the discard released the record and its CONNACK reported Session Present
  false. The enumeration is a one-shot snapshot (a hold it never saw is answered by
  [issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s retirement
  classifier, observable there because the teardown claim makes the generation
  noncurrent before any deletion), and exclusivity is per-occupancy, made harmless by the
  marker's fence ([issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66)).
  A discard that observes a claim waits briefly, and on the same broker the window does
  not exist (a release holds its incarnation's completion lease until it completes, and
  the teardown runs only over a drained tracker), but a broker that dies mid-release
  cannot be waited out.
- **A discarded session leaves one small claim record per inbound QoS 2 exchange
  that was in flight** (roughly 150 bytes, on a subject scoped to the retiring
  incarnation): the `discarded` marker is the only durable proof a late releaser must
  lose. Its reach extends to a LATER exchange on the same packet identifier served by a
  peer, bounded by its **fence**: an exchange whose hold sits above it reaps the marker
  and proceeds ([issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66)
  mechanism 2). The periodic orphan sweep retires it once **continuously observed as an
  orphan**, unchanged, for one hour (a stable-observation span on the sweeper's monotonic
  clock, not an age), and only **after** the hold it fences is destroyed and confirmed
  gone. `$MQTT_qos2in` therefore rejects any `MaxAge > 0`. A session with no exchanges in
  flight leaves nothing.
- **After an aged `discarded` marker is retired, a releaser that preloaded the hold
  answers `0x00` where it would previously have answered `0x92`.** Nothing is delivered
  or lost either way; only the reason code is more optimistic. A LATER exchange is not
  reachable this way: the sweep's purge is bounded to the record it observed and
  re-confirmed, and a later hold reaps the marker by sitting above the fence. See
  [issue #66](https://github.com/nberlee/mqtt-nats-broker/issues/66).
- **A `releasing` claim whose broker died is retired the same way**, hold first. This
  does not prove a paused process can never resume: a releaser short of its
  authoritative re-read delivers nothing, and one beyond it is inside the post-claim
  delivery-ordering residual above. Age cleanup is not exactly-once coordination.
- **A superseded PUBREL is answered `0x92` after its message was in fact
  delivered**, when a later exchange of the same generation has taken the same
  `(client, packet identifier)` subject; the finalizer abandons without mutating
  anything. No loss, and the later exchange's payload is untouched.

What is handled rather than deviating: a hold lookup failing other than "not found", an
unresolved release claim or proof of the hold record, a failed onward store, and an
unconfirmed terminal commit all suppress the PUBCOMP and close the connection, so the
client retries against intact state. An unidentifiable or unparseable record, one whose
Message Expiry Interval elapsed while held, and one whose release a discard won are each
**released with a confirmed delete before** the client is answered; an unconfirmed
cleanup withholds the PUBCOMP. A releaser that stalls while a peer completes the same
exchange re-reads the hold after its claim, requiring the sequence and generation it
loaded, so it answers `0x00` from the peer's work instead of fanning out again; a later
exchange's tombstone on the same packet identifier is **not** proof that this one
completed.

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
`docs/known-upstream-issues.md` (STREAMINFO-NOTFOUND-AFTER-CREATE). On a JetStream
cluster, nats-server v2.15.4 can answer the broker's startup re-read of a `$MQTT_*` stream
whose creation it has just acknowledged with "stream not found"; the broker treats that as
a refusal and exits (`lookup stream "<name>" after create: stream not found (10059)`). A
supervisor restart brings it up once all seven streams exist (another broker completes the
bundle, or the exit came after the last create). If the exiting broker was the only one
provisioning and left one to six streams, every restart refuses the partial bundle and the
documented whole-bundle reset is required (see "A concurrent first start refuses only when
a peer outlasts the settle budget" under "Broker-owned stream prerequisites", below).
Observed once in CI with three brokers creating their streams at once; not an alpha
blocker.

### Broker-owned stream prerequisites: startup refusal, a snapshot, and dropped fallbacks

Every broker-owned `$MQTT_*` stream is validated at account-manager initialization against
the list its own protocol derives (see "Stream prerequisites" in `docs/ARCHITECTURE.md`):
**all seven**, the provisioning table's closed set. Retired streams are refused, by name,
by lookup-only preflights run before provisioning: `$MQTT_origin`, and `$MQTT_inflight`
and `$MQTT_shared` (moved onto `$MQTT_sess` on 2026-11-09) and `$MQTT_teardown`
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)).

- **A nonconforming stream fails broker startup**, with an error naming the stream, the
  offending setting, and the recovery. Nothing is repaired or updated in place.
- **A stream mutated after initialization splits the account's brokers.** Nonconformance
  present when a broker starts is refused by every initialization alike, so no broker
  serves the account. A config mutated
  *after* a manager initialized leaves that manager serving on its original decision,
  while every later initialization (another broker, or the same one restarted) refuses,
  so that broker's `Start` fails and it does not serve. The recovery for both is
  **stop-all**: stop every broker for the account, delete **all seven** broker-owned
  streams, restart. The seven are one recreation unit; there is no in-place fix and no
  partial procedure ([issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)).

  **What the enforcement catches, and what it does not.** A COUNT rule (lookup-only
  preflight) refuses an account holding one to six of the seven, so an absent member is no
  longer silently recreated. A per-stream EPOCH stamp, minted by `$MQTT_sess` and compared
  by every validator, refuses a complete bundle assembled from different incarnations (a
  partial restore, a replacement without the account's stamp). **Neither catches an
  operator who deletes a member, recreates it by hand and copies the surviving epoch onto
  the replacement**: that is forgery, outside what this enforcement claims.

  Residuals of that enforcement:

  - **A reset discards every client's authority**, with its acceptance history and Will
    anchors (they live on `$MQTT_sess`). It does NOT make a pending delayed Will fire: the
    reset takes `$MQTT_willq` too, so the Wills those anchors would have suppressed are
    discarded with the evidence. Losing `$MQTT_sess` while KEEPING `$MQTT_willq`
    (refused by the enforcement, still producible by an administrative deletion or partial
    restore) does not fire one either: every claim pass defers a Will not yet decided, and
    one whose publish decision was persisted is published by its recovery.
  - **Restore skew within ONE incarnation is undetectable.** A common epoch does not prove
    seven independently restored snapshots came from one coherent instant; two backups
    taken minutes apart are admitted while mutually inconsistent.
  - **The preflight is seven independent lookups, not an atomic snapshot.** Under
    create-only concurrency (concurrent stream provisioning with nothing deleting; not the
    per-subject message CAS that
    [issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112) faults) an
    admission cannot wrongfully succeed. Concurrent DELETION can defeat it: streams
    deleted behind the scan, `$MQTT_sess` last, can be observed as seven-present, and the
    broker then recreates the other six EMPTY under the surviving epoch, a mixed bundle
    admitted. That requires violating the all-brokers-stopped precondition, which is why
    that precondition is load-bearing rather than advisory.
  - **A concurrent first start refuses only when a peer outlasts the settle budget.**
    A broker that observes a partial bundle rescans, read-only, for up to 30 s and admits
    on a scan that sees all seven. A slower peer leaves it refusing; `Server.Start` treats
    that as fatal with no retry, so recovery is a **restart** by the supervisor. This
    applies after every whole-bundle reset, not only at first install. If the broker that
    admitted zero dies after creating one to six streams, every peer refuses after its
    budget and the documented reset is required. Concurrent DELETION during the rescans is
    observable over the whole budget instead of one scan; it still requires violating the
    all-brokers-stopped precondition.
  - **A concurrent first start against a replicated cluster can fail a stream lookup.**
    Observed once in four runs of three brokers starting together over TCP against a
    three-node R3 cluster (`lookup stream "$MQTT_sess": timeout after 5s`); five
    single-node runs were clean. Unresolved and pre-existing, not addressed by the
    rescans, no upstream cause established; recovery is a restart. The reproducer is a
    throwaway probe recorded with the embedded-NATS item's run record.
  - **The reset recreates streams with broker defaults.** A supported administrative
    variation such as a `Sources` topology on `$MQTT_rmsgs` is the operator's to reapply.

  `$MQTT_origin` is REFUSED at startup with delete guidance rather than validated; this is
  not a rolling upgrade. A *conforming* deployment (default broker-created streams, or a
  supported variation such as a source on `$MQTT_rmsgs`) restarts exactly as before.
- **Startup validation is a snapshot.** A stream config mutated after initialization is
  not re-checked until the next process start or manager recreation. Runtime guards exist
  only at the drain refusal (both entry points), the shared-subscription guard for a
  stream-forced `ConsumerLimits.InactiveThreshold` on `$MQTT_msgs`, and JetStream's own
  consumer-create rejection for a `MaxAckPending` limit below the broker's cap. The affine
  owner's normal create on `$MQTT_out` has none: a post-initialization stream limit is
  substituted into a durable that requested zero and is never read back; the equivalent
  refusal exists only in `recoverQ2AffineStorageConflict`, after a create has failed
  ([issue #98](https://github.com/nberlee/mqtt-nats-broker/issues/98), affine-only).
  A persisted-format stamp edited after initialization is seen only at the next
  initialization (see "The persisted format" in `docs/ARCHITECTURE.md`).

- **A server-side consumer cap is invisible to this validation.** Four validators require
  their stream to leave `MaxConsumers` unlimited (stream-by-stream inventory in
  [issue #97](https://github.com/nberlee/mqtt-nats-broker/issues/97)'s dossier). From
  nats-server v2.15.0 that shape arms the server-wide `default_max_consumers` (default
  **1000 per stream**) whenever the stream's and the account tier's `MaxConsumers` are
  both `<= 0`; `-1` cannot opt out. The option is on neither `STREAM.INFO` nor
  `$JS.API.INFO`, so startup validation cannot see it. The cap is charged on **new
  consumer admission only** (an adopt of an existing name is exempt), so steady state and
  an intact resume are unaffected. On a stream already at 1000 a SUBSCRIBE is refused with
  `JSMaximumConsumersLimitErr` (10026) on `$MQTT_msgs`, and on `$MQTT_out` a new QoS 2
  SUBSCRIBE or a restoration that must create a missing durable for a saved filter fails,
  or a recovery accepted with its CONNACK stalls, with every stream setting conforming.
  Every
  JetStream peer must be configured `jetstream { limits { default_max_consumers: -1 } }`,
  or the account tier must carry an explicit positive `max_consumers` above the working
  set: a deployment prerequisite beside the version floor, unenforced, stated
  unconditionally because the floor (2.15.4) is above 2.15.0. The decision (2026-10-12)
  keeps it a prerequisite; the limitation stays open, since the broker cannot validate the
  server setting through its own API access.

- **The NATS dependency floor is checked on two servers, once.** At startup the broker
  refuses a dialed server below the floor or with header support disabled, and a JetStream
  API level below the floor on the server answering its `$JS.API.INFO` probe (the meta
  leader in a cluster; see "Compatibility boundary" in `docs/ARCHITECTURE.md`). Not
  detected: any other peer below the floor (peers cannot be enumerated without the system
  account), a later reconnect of the service connection to another server, a meta-leader
  change, a peer downgraded while the broker runs, the server a client's auth-passthrough
  connection lands on. A 2.15.0-2.15.3 meta leader passes (same API level as 2.15.4); a
  2.15.3 peer can then report a committed consumer not found while recovering it
  (CONSUMERINFO-NONODE-NOTFOUND, `docs/known-upstream-issues.md`), and the broker replaces
  that client's durable. A below-floor peer surfaces as the request that needed what it
  lacks failing. The version on every peer stays a deployment prerequisite.

- **This project's own external conformance environments meet both prerequisites, and
  assert them.** The two CI conformance jobs (`.github/workflows/ci.yml`) and
  `test/conformance/docker-compose.yml` run `synadia/nats-server:2.15.4-scratch` *by
  digest* (a floating tag would move the server with no repository change), at the floor,
  with `default_max_consumers: -1`. The image is the upstream publisher's
  (nats-io/nats-docker), not the Docker Official Image. The Paho job and Compose mount
  `test/conformance/nats.conf`; the Rust job runs the unauthenticated
  `test/conformance/nats-plain.conf`. `test/conformance/run.sh` decodes `/varz` (never the
  image tag) before any suite and fails unless the version is a bare `X.Y.Z` at or above
  the floor (prereleases refused) **and** `default_max_consumers` is `-1`: an absent limit
  reports `1000` and there is no opt-out, so the effective value is checked, not the
  version. An unreachable or
  unresponsive endpoint fails within a bounded window. Decoding rather than pattern
  matching is a correctness requirement, and is why the Rust job sets up Python.

Two pre-release fallbacks were **removed** rather than validated around, under the
compatibility boundary (no released contract exists for either):

- **The `AllowMsgTTL` degraded mode is gone.** Per-message TTL on `$MQTT_msgs` and
  `$MQTT_rmsgs` is a startup prerequisite on every broker (MQTT 5.0 Message Expiry); a
  stream that refuses it fails initialization. Normal operation cannot pair a TTL-less
  stream with persisted expiring MQTT 5 state, but administrative stream recreation under
  live state or a post-start mutation can: a persisted expiring v5 Will then stalls with
  logged store rejections and lease retries (never silently lost) until the whole-bundle
  reset fixes it (recreating the offending stream alone is refused). The floor, 2.15.4,
  always understands `AllowMsgTTL`.
- **The two inherited upstream migrations are gone**, and so is detection of their formats
  (pre-2.10 per-client `$MQTT_sess_<hash>` session streams, pre-2.10.10 single-subject
  retained messages; only nats-server 2.9-era upstream MQTT wrote them). Such a store
  starts with a fresh, empty `$MQTT_sess` authority, the legacy streams are ignored, and
  the orphan reconciliation sweeps may remove consumers that referenced the ignored state.
  Pointing this build at such a store without recreating it is unsupported. `$MQTT_rmsgs`
  is create-then-validate like every other broker-owned stream; `Subjects` and
  `MaxMsgsPer` are not rewritten in place.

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
- **No record reports the service connection's disconnect or reconnect** as such; `/readyz`
  answers `503 nats disconnected` while it is down. Only a reconnect refused for its account
  has a record. The two readiness-probe records report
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
  embedded meta check passes a meta replica that is catching up; the external topology has
  no local meta check. nats-server 2.15.4 serves info requests behind other API requests,
  so under heavy API load a probe can time out and withdraw a pod whose own requests are
  being served. The handler's answer can wait on nats.go's connection mutex during a
  reconnect. Readiness only steers the Service: a client that reaches a withdrawn broker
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
([issue #78](https://github.com/nberlee/mqtt-nats-broker/issues/78)); it then proves this
broker still **owns** the membership through a classified record write under the accept
transaction's CAS ([issue #79](https://github.com/nberlee/mqtt-nats-broker/issues/79)).

- **Repair by verdict.** An **authoritatively absent** durable is recreated, so a group
  consumer deleted out of band recovers on the next reconnect. A **present but
  non-canonical** durable (it may be serving other members) and an **indeterminate**
  reading keep their refusals; both recover once the condition clears by any means, and a
  clean start always recovers at the cost of the session.
- **The messages published while the durable was absent are gone**: the interest-retained
  messages stream kept nothing without a consumer. The repair restores future delivery,
  not the backlog.
- **Ownership is proven at the write's linearization point, not continuously.** A takeover
  landing after the ownership write leaves this broker serving a membership it no longer
  holds until the session-record watch or its committed-read backstop converges.
- **The proof does not extend to the consumer.** `CONSUMER.CREATE` and `CONSUMER.DELETE`
  carry no precondition, so a durable deleted, or altered into a shape this broker would
  not provision, after the last verification or write gets no further check on that
  operation, across the interval from the ownership write to the CONNACK (resume) or the
  SUBACK (live SUBSCRIBE). It is detected later only by a resume or by a
  SUBSCRIBE for a filter the session holds no resident entry for; a **re**-SUBSCRIBE on a
  held filter takes the refresh arm and verifies nothing.
- **A durable this broker created and then lost the arbitration for is left in place**, on
  either path (a resume's repair, a live SUBSCRIBE's `!exists` create): after a takeover
  the new owner's record names that acquisition, so deleting it would retire the new
  owner's incarnation. It holds stream interest and can accumulate pending messages until
  the new owner's connection consumes them or the group's last acquisition is released,
  when the group record retires it and the orphan sweep or the leaver deletes it; a later
  joiner mounts a FRESH incarnation.

**A refused resume is answered, but never with a DISCONNECT**: the displacement DISCONNECT
is gated on a written CONNACK, so no `0x8E` or `0x89` DISCONNECT is sent for a refusal
inside the CONNECT. Within the **window from the connection's bind (`connectReceived` set)
to the success CONNACK**, the whole scope of this claim, a v5 client gets a **failure
CONNACK** with a legal reason code and a Reason String from every site (the register
recovery, the restore path, the shared-membership ownership write, the plain QoS 1/2
reconciliation verdicts, the lifetime grant); only a **failed success-CONNACK write**
stays silent, its channel being what failed.

**Most exits EARLIER in the CONNECT stay silent, a stated residual.** A CONNECT refused
before the accept save for an unresolved record state, or by a post-clear failure that
disposes the old client, gets no CONNACK, and so does one whose tenure is refused after
the accept save but before the bind. Some earlier refusals do answer before the close:
a CONNACK return code from the parser, an authentication or authorization refusal, and a
stored session that does not match its client ID (identifier rejected), at both versions;
and at v5 only, a malformed CONNECT's reason, and 0x89 for a client-ID gate held past its
ownership deadline ([issue #155](https://github.com/nberlee/mqtt-nats-broker/issues/155))
or for a session still completing in-flight work. The signal is scoped to the point where
this connection is bound and its session accepted
([issue #54](https://github.com/nberlee/mqtt-nats-broker/issues/54)). Inside that window
a **3.1.1** client gets a bare close: its CONNACK has no reason code above 5.

Three residuals attach to that signal.

- **It deliberately UNDER-claims.** A disposing refusal says "session ownership could not
  be confirmed" even where a child-shaped body was observed; only a body claiming our
  parent gets "ownership could not be established; try again". No DISCONNECT or log route
  that cannot hold the successor asserts a takeover
  ([issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86)).
- **The Reason String can be dropped for a client with a tight Maximum Packet Size.**
  `mqttMakeConnAckV5Frame` drops it wholesale rather than truncating, and suppresses the
  frame if it still does not fit; the client learns the reason code only, or nothing, and
  the refusal proceeds either way.
- **The failure CONNACK's write does not defer this frame indefinitely, but the frame is
  not bounded.** `writeSocket` installs `mqttWriteDeadline`
  ([issue #39](https://github.com/nberlee/mqtt-nats-broker/issues/39)), so a non-reading
  client cannot stall that write for the life of the connection. The signal precedes the
  disposal, so such a client still delays the frame while it holds the session gate, the
  open record transaction and, for the reconciliation and lifetime sites, the session's
  residency and binding; a local same-client-ID CONNECT waits behind it. **No figure is
  claimed**: the deadline starts only once `wmu` is acquired, so it bounds neither the
  preceding mutex waits nor anything else in the frame, and nothing bounds how many
  bounded writes one critical section may contain. A non-reading socket is not an
  unbounded source of the delay; that is the whole of the bound. Remote durable ownership
  is arbitrated by the record CAS, unaffected.

**A delivery admitted before the operation gate was armed can still escape it.** A
callback that passed its final gate check and is descheduled before its irreversible send
cannot see a gate armed in between, and shared QoS 0 does not wait at all. Because arming
precedes every install, such a delivery was admitted by interest that *predates* the
packet (the CONNECT [issue #79](https://github.com/nberlee/mqtt-nats-broker/issues/79)
arbitrates, or an earlier SUBSCRIBE this one arbitrates), never by the interest the packet
is about to install: it belongs to the point-in-time-ownership convergence window above,
not to [issue #80](https://github.com/nberlee/mqtt-nats-broker/issues/80)'s new-interest
guarantee. Closing it entirely needs a real callback-admission boundary.

**The operation gate's collateral cost.** While a shared SUBSCRIBE is unresolved, the
connection's *other* QoS 1/2, PUBREL and affine deliveries wait too, and its shared QoS 0
deliveries are dropped: the gate is packet-scoped, not subscription-scoped. Plain QoS 0 is
ungated throughout. A mixed packet therefore gates plain QoS 1/2 traffic on a shared
filter's arbitration.

**A foreign verdict leaves a brief window before the session is detached**: until `sess.c`
is cleared, the session's other shared subscriptions are still live.

**A quiet packet opens its gate even when it left an ancillary record write ambiguous.** A
live shared SUBSCRIBE whose filters all fail (e.g. a shared QoS 2 filter's affine
provisioning save whose outcome is never learnt) installs no shared interest, so its gate
opens. The read loop tries to resolve the uncertainty before enqueueing the failure
SUBACK, but **that attempt can itself return unresolved**: the session stays uncertain and
existing delivery interest may go on serving until ordinary settlement or an ownership
observation converges. That interest predates the packet and belongs to the
point-in-time-ownership window above;
[issue #80](https://github.com/nberlee/mqtt-nats-broker/issues/80) makes no stronger
guarantee for it.

**What the verification establishes, and what it does not.** It is evidence about the
durable's *configuration*. Ownership is the ownership write's to establish.

**An unsupported record shape is refused rather than repaired.** A session record whose
`Cons` maps a subscription to `null` or carries a shared group consumer configuration, or
whose `shared_subs` values are the pre-transfer numeric QoS, does not decode
([issue #235](https://github.com/nberlee/mqtt-nats-broker/issues/235)). The CONNECT is
refused (before any identifier-collision answer), both expiry paths, the QoS 2 orphan
sweep's rereads and the verdict executors leave it untouched, and it stays until the
streams are recreated. The record watch still counts the write by its stream sequence, so
a newer write can evict a resident session and discharge its Will. No such record
authorizes a deletion by absence: the orphan-consumer sweep stops its plain-consumer
deletion, and the QoS 2 orphan sweep stops its reclamation after its teardown-adoption
pass (shared-consumer cleanup authorized by the group record may already have run in the
same pass). The recovery is the compatibility boundary's: stop the account's brokers and
reset all seven broker-owned `$MQTT_*` streams, one recreation unit. This is not a rolling
upgrade.

### The retained index is ordered by stream sequence, and a lost application is repaired

Retained state is durably arbitrated by `$MQTT_rmsgs` (one record per topic,
`MaxMsgsPer: 1`, an empty body is the deletion); every broker serves from a volatile index
(`as.retmsgs` plus the `rmsCache` copy) fed by the retained observer, the publishing
broker's local seed and SUBSCRIBE-time loads.
[issue #63](https://github.com/nberlee/mqtt-nats-broker/issues/63) orders all of them by
stream sequence and repairs a lost observer application by resuming from the last
committed sequence (mechanism: "The retained index is ordered by stream sequence" in
`docs/ARCHITECTURE.md`). What that does and does not guarantee:

- **An absent entry is repaired, within a bound.** A subject missing because an observer
  delivery was LOST (a nats.go slow-subscription drop, a reconnect, a consumer reaped by
  `InactiveThreshold` or deleted out of band) is redelivered once the loss is detected: at
  the next delivery (mid-stream loss), at the next idle heartbeat (5 s, lost last
  delivery), after three missed heartbeats plus one reset attempt (consumer gone), and on
  the next eligible heartbeat tick after a reset attempt that could not complete. Until
  then that broker does not replay the subject to a wildcard filter; a literal filter's
  authoritative load indexes it at once. A broker whose JetStream stays unreachable does
  not converge until it is reachable again.
- **Reordering no longer restores, removes or evicts.** An older seed, application, load
  result or undecodable record is refused against the index and the observer's watermark;
  a deletion seen ahead of the observer leaves a placeholder that refuses older values
  until the observer passes it.
- **A superseded value can still be served from the cache, bounded by the cache TTL
  (`mqttRetainedCacheTTL`, 2 minutes), in three interleavings:**
  1. *Between a loss and its detection*, the lost replacement's predecessor stays cached
     and served until the bound above.
  2. *A load in flight across a reset* can hydrate the cache after the flush; superseded
     only if a replacement landed, was lost and expired inside that read's round trip.
  3. *A load stalled across an expiry* (it reads record r past the indexed c, watermark
     below c; a later replacement lands, is lost and TTL-expires; a no-message answer
     turns c into a placeholder) then applies and caches r, with no reset involved.
  Each ends when the cache entry ages out and the next matching SUBSCRIBE reads the
  stream; they are accepted.
- **Index memory for an expired record is reclaimed lazily**: the entry stays until a
  matching SUBSCRIBE's load finds no message, and serving refuses it past its expiry
  meanwhile. Subject delete markers are declined (they require `AllowRollup`). A
  placeholder is bounded by deletions seen ahead of the observer and pruned once the
  observer passes it.
- **During a reset** the index keeps serving what it holds; only the cache is cleared.
- **A sourced `$MQTT_rmsgs` topology is untested (accepted coverage gap, 2026-10-12).**
  It is supported, but its only test is in the unbuilt `mqtt_cluster_reference` reference
  file: a record arriving through a source with a subject transform, its TTL expiry, and
  delete-marker propagation through the source are not exercised. Destination sequences
  apply unchanged, but nothing can recover an update lost before ingestion into the
  destination and expired upstream. No convergence defect has been reproduced; this states
  the gap.

Records the broker cannot decode fail closed everywhere (warned with the subject and the
error, and evicted); a record with a valid `Nmqtt-RFlags` header from a sourced foreign
account is accepted, and malformed *optional* headers (properties, expiry) are ignored.
Legacy development records (a JSON body, a `-1` marker tombstone) and mixed old/new
development fleets are not supported topologies, per the compatibility boundary.

### A retained update the store did not confirm closes the publisher's connection

[issue #64](https://github.com/nberlee/mqtt-nats-broker/issues/64). A publication whose
retained update the store does not confirm is never given final success: QoS 0 closes the
connection, QoS 1 withholds PUBACK and closes, QoS 2 withholds PUBCOMP and closes, and a
delayed Will is left to be re-fired (`docs/ARCHITECTURE.md`, "A retained update the store
did not confirm"). What that contract does not deliver:

- **Recovery needs a surviving session and a client that re-sends.** Closing enables a
  re-send, it does not cause one: a 3.1.1 CleanSession=1 or v5 Session Expiry 0 publisher,
  or one that gives up, leaves the previous retained state in place (an old value still
  served, or a deletion that did not happen).
- **The publisher learns little.** The DISCONNECT (0x80, v5 only) is best effort, a QoS 0
  failure carries no packet identifier, and PUBREL has no DUP flag.
- **Every re-attempt repeats the live fan-out**, which precedes the retained store and
  cannot be retracted: QoS 0 and plain NATS subscribers see a re-sent publication again,
  the QoS 1 stream-backed copy can be delivered twice, and QoS 2 is deduplicated only
  within the Nats-Msg-Id window (see "Inbound QoS 2 PUBREL is at-least-once across the
  unresolved move interval").
- **An ambiguous store is re-stored, and can overwrite a newer value.** A write that
  landed with its reply lost is re-sent at a newer sequence and replaces a value another
  publisher stored in between. The same holds for a concurrent peer QoS 2 releaser
  resuming after another broker completed the exchange (the release claim is
  discard-exclusive, not releaser-exclusive) and for a stale delayed-Will worker resuming
  after its lease was reclaimed; pre-existing for those two. Stream-sequence order
  ([issue #63](https://github.com/nberlee/mqtt-nats-broker/issues/63)) orders
  applications; it does not preserve the newer value.
- **A delayed retained Will re-fires every lease period** while its retained store keeps
  failing, each time with a duplicate live fan-out, and a persistent QoS 1/2 publisher
  whose retained store is permanently refused reconnects and re-sends indefinitely, as
  with a permanently failing `$MQTT_msgs` store.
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

The session-record watch's eviction, a foreign
disposition, the expiry hand-off to the record path, a re-drive detach and the CONNECT
path's refusal removals take a session object out of the account maps without resetting
it: its generation and incarnation tracker stand. Its background work continues on its own
conditions (the custody dispatcher and its tick, the floor unit, disposals and the
reconcile retries, each with point reads every 2 to 30 seconds), keeping the object
reachable. Some of that work is the displaced holder's alone, the floor's reclamation
needs no entitlement, and a removal does not prove a successor exists, so nothing
suppresses it.

The end is CONDITIONAL, not bounded. The object is released once its unresolved work
resolves and its generation's ledger is quiescent; retention and the aggregate polling
grow with the number of displacements while those conditions persist, and persist
indefinitely without the required progress (a client that never acknowledges, a ledger
whose span stays above the floor's slack). An object still reachable after its work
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

MQTT 3.1.1 / 5.0 [3.1.4]: if the Server does not receive a CONNECT within a reasonable
time after the Network Connection is established, it SHOULD close the connection. The
broker implements that SHOULD **for a connection that stays silent or incomplete**: it is
closed after `-connect-timeout` (default 5s, `MQTTNB_CONNECT_TIMEOUT`), an absolute window
not restarted per byte received, and fail-closed (`0` or below is refused at startup
rather than read as "unlimited"). See `docs/ARCHITECTURE.md`, "Connection liveness
bounds".

**A CONNECT arriving after the window is refused before any authentication is attempted**,
whether the expiry callback already ran or is late: admission, after the CONNECT is
parsed, compares the recorded deadline itself
([issue #77](https://github.com/nberlee/mqtt-nats-broker/issues/77)). Such a connection
never dials a per-client NATS connection, never binds session state and gets no CONNACK,
not even the refusal CONNACK the parser would send a malformed or unsupported CONNECT.
The timeout makes
a silent connection's lifetime finite; it is not a strict pre-authentication admission
bound: once admitted, authentication (by the configured client dialer) runs on its own
bound.

**The residual is on the other side of CONNECT**, pre-existing: a client that completes
CONNECT with **Keep Alive 0** is bounded by nothing afterwards, because the keep-alive
read deadline is armed only while the negotiated value is nonzero (the ownership
consequence is stated above, "A silent client with keepalive 0 converges only at unbind").
This bound covers the pre-CONNECT window and no other. `-keepalive-max` caps a v5 client's
requested Keep Alive.

This bound is not a denial-of-service defense and is not documented as one: a peer can
still hold roughly `accept rate x window` connections open, and `-max-conns` is the
absolute cap. An unset `-max-conns` means no cap at all
([issue #56](https://github.com/nberlee/mqtt-nats-broker/issues/56)).

### Programmatic AckWait near the duration limit

`MQTT.AckWait` has no command-line flag or environment variable; the standalone command
leaves it at zero, selecting the broker's default. Programmatic callers can supply any
positive duration, forwarded unchanged to JetStream (`ValidateOptions` rejects negatives,
with no upper bound). In the pinned nats-server v2.15.4 (unchanged from v2.15.1), consumer
validation accepts `time.Duration(math.MaxInt64)`, but `consumer.ackWait` adds a 1 ms
timer delay without overflow checking; source tracing shows this can produce a negative
pending-message timer interval and repeated immediate timer resets while a delivery stays
unacknowledged. This upstream arithmetic defect is not corrected or bounded by this
broker; it is a non-blocking residual for
[issue #56](https://github.com/nberlee/mqtt-nats-broker/issues/56) because the standalone
command cannot configure the triggering value. A real-server reproduction, an upstream
status check and an upstream report remain owed under `CLAUDE.md`; the report wording must
be presented for user approval at the commit gate before posting. Recording this residual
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
   or UNSUBSCRIBE whose total wire size exceeds it (default max_payload 1 MiB, so roughly
   1.06 MiB of filters), and an over-bound PUBLISH to the reserved `$MQTT/` namespace,
   formerly discarded with the connection kept; a reserved topic earns no exemption from
   the bound.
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
half is upstream issue #9045, whose fix PR #9046 is open, the nats.go half has the open fix
PR #2336, and this gap stays while the pins carry the defect. The broker does not work
around it.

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
  it. This is intended: a rollover drops no client. An operator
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

[issue #134](https://github.com/nberlee/mqtt-nats-broker/issues/134) enumerates the
durable state this broker holds and which of its identities another stream issues, and
eight tests enforce that enumeration. What it claims is bounded:

- **Mechanically enforced, over a derived type universe:** every field (unexported
  included, with its encoding) of every persisted body type plus `StreamConfig`,
  `ConsumerConfig`, `ConsumerInfo`, `SequenceInfo` and the configuration types reachable
  from them, the universe DERIVED by a recursive walk from the persisted roots; a type the
  walk stops at must declare why.
- **A drift GUARD, not a closure proof:** the interpretation surface, 161 sites derived by
  parsing the package with `go/ast` and checked against the manifest in both directions.
  Its root set is hand-maintained and it keys a site by unqualified function name, so a
  new branch or call inside an already-named function, a new wrapper around the transport
  primitives, and a same-named method on another receiver still pass.
- **Named and NOT enumerated field by field:** message headers and subjects. Three of
  [issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)'s fourteen sample
  rows are deferred to named families, and each deferral must carry its family and reason.

**So [issue #70](https://github.com/nberlee/mqtt-nats-broker/issues/70)'s completeness
deferral is NOT discharged**, and the census says so at its head: the interpretation
surface is an unproven closure class, so neither completeness nor that discharge is
claimed. That issue's remedy, the all-seven recreation contract, is keyed on the STREAM
set rather than on the identities the streams carry, so the unclosed surface does not
bound it.

### A session teardown fails closed on an unreadable in-flight register

An in-flight register's `Lin` is mandatory and an absent or malformed one is REFUSED
rather than defaulted, so a register from a store written before the exchange lineage
existed loads unreadable and reaches this residual: the compatibility boundary working as
specified, and such a development store must be recreated (mechanism: "An exchange's
LINEAGE is carried, where its nonce is deliberately re-minted" in `docs/ARCHITECTURE.md`).

Since [issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38), teardown does
not purge `$MQTT.inflight.` by filter: it enumerates, loads, checks each occupant's
identity, and deletes only at or below the watermark its own enumeration returned, so it
**cannot** proceed past a register it could not read: a deliberate liveness cost.

**What happens.** An unreadable or indeterminate register within the reap's enumeration
bound makes `deleteTeardownTargets` return an error (a loaded register above that bound is
spared before its body is decoded and left to a later pass; a failed load refuses whatever
the sequence). The refusing attempt does not call `releaseTeardown`, so it releases no
session record; deletions that already landed stay landed. Whether the marked record then
stays is not that attempt's to decide: a concurrent CONNECT may displace it (below).

**Whether anything retries is ROUTE-SPECIFIC, and the table below is the statement of
record.** A record-backed teardown keeps the generation outstanding and the record marked
unless another actor displaces it, so a later attempt re-enumerates and finishes the
remainder. The **no-record** branch (`mqttPreparedClear.destroy`, `sess_clear.go`,
`seq == 0`) returns before the claim, so nothing re-drives it. On the **clean-start
predecessor cleanup** (`connect_process.go`) the handoff's batch already displaced the
predecessor record and closed the generation discarding, so nothing is adopted; the
refusal is logged and does not refuse the CONNECT.

**Who is affected.** Every caller of `deleteTeardownTargets`: the ordinary discard, a
teardown **adopted** from a broker that vanished, session **expiry** (through the discard
and the adoption), and the **clean-start predecessor cleanup**. None completes a teardown
reap over an in-bound register it could not read; that is the guarantee. What reaps such a
register without reading it is the **orphan sweep**, under its own licence: the register's
generation referenced by no session record and no local resident in a complete walk, a
stable observation across the construction grace, a retirement proof for that generation
(noncurrent in its authority), and a re-read at the exact candidate sequence. Which routes
can reach that licence is the second table's question.

**A refused register reap does not withhold a shared release.** On the record-backed
routes the shared closing (seal the generation's acquisition ledger, release every listed
acquisition, gate on the empty seal) runs BEFORE `deleteTeardownTargets`, right after the
teardown claim; a refusal inside it withholds the record's release through its own gate,
and the adoption repeats the closing from the ledger. On the clean-start route the
recovery executor runs it asynchronously for the handoff's discarding closure, so the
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
arbitrates it. A displaced generation is referenced by no record, which is where the
sweep's licence starts.

**A successful attempt is ordered so a crash leaves work, not an orphan**: on the
record-backed routes, seal, release every listed acquisition, gate on the empty seal, then
`releaseTeardown` deletes the record. A crash before the record delete leaves the record
MARKED for the adoption to repeat the closing (or, if a CONNECT displaced it first, for
the recovery executor's discarding closure); a crash between an acquisition's release and
its incarnation's consumer delete leaves a `retiring` group-record entry the orphan
sweep's retirement pass finishes. On the clean-start route the handoff's batch writes the
displacement and the closure together. A later joiner mounts a fresh incarnation; a
durable another member still holds is retained by the group record's count, never by a
scan.

**The cost, stated.** If a register is *permanently* unreadable (a shape no broker in this
tree writes) and no CONNECT can ever establish that its marked record's retirement is
durably owned (that fact persistently missing, refused or unreadable), that client ID's
teardown never completes on its own: the record stays marked, a CONNECT is refused rather
than resumed hollow, and **automatic convergence is impossible until an operator removes
or repairs what blocks it**. Where the record is displaced, or none remains (the
clean-start route), the orphan sweep converges the register without an operator. Releasing
the record over a register of unknown status could free a packet identifier the client
still holds; refusing is this tree's posture toward a persisted shape it cannot interpret
([issue #60](https://github.com/nberlee/mqtt-nats-broker/issues/60),
[issue #61](https://github.com/nberlee/mqtt-nats-broker/issues/61),
[issue #62](https://github.com/nberlee/mqtt-nats-broker/issues/62)).

### A group durable's release is arbitrated by its group record, and what that leaves

A group consumer's release is arbitrated by a group record per logical group (physical
incarnation, holder count, retiring incarnations), a per-generation acquisition ledger the
teardown seals, and release verdicts in the session record (`docs/ARCHITECTURE.md`, "A
group durable is held by arbitration, not counted by a scan"). A delete is issued only for
an incarnation the record has moved into `retiring`, so a late delete never reaches a
successor. [issue #84](https://github.com/nberlee/mqtt-nats-broker/issues/84)'s separation
of the local release from the consumer's fate stands (a refusal never strands this
session's own state), and
[issue #85](https://github.com/nberlee/mqtt-nats-broker/issues/85)'s surviving-membership
property still decides the LOCAL half; neither decides an acquisition, which is released
unconditionally.

**What the mechanism leaves, stated.**

1. **A delayed `CONSUMER.CREATE` for a retired incarnation** (issued before the
   incarnation retired, delivered after) becomes eligible once the orphan sweep's grace
   window has passed, and is deleted by a sweep that finds it still present and obtains
   the paced delete slot; while another paced delete keeps failing ahead of it, it can
   retain messages without bound (the starvation residual under "Background consumer
   deletes are paced")
   ([issue #212](https://github.com/nberlee/mqtt-nats-broker/issues/212)). No member
   attaches to it.
2. **A `retiring` entry whose consumer delete was ambiguous waits for the sweep**, whose
   retirement pass repeats the delete and clears the entry.
3. **A release verdict left by a crash between its record write and its execution is
   executed by the next resume of that session, or by the orphan sweep's verdict pass once
   the same verdicts have been observed on two consecutive passes**, independent of the
   consumer's age and of the record's connection status. Meanwhile the consumer stays
   alive and holds interest, the same order of window as the orphaned-consumer residual.
4. **ONE client-visible refusal.** A join that must MOUNT a new incarnation while its
   group's `retiring` list is full (sixteen entries) finishes the entries it can inline
   and otherwise fails that filter with a retryable reason; reachable only after sixteen
   consecutive ambiguous retirements of one group's incarnations not yet finished by the
   sweep.
5. **A group durable is withheld where no readable, valid lifecycle authority licenses its
   deletion.** The orphan sweep (`sweepSharedConsumers`, `shared_lifecycle_sweep.go`)
   deletes a group consumer only for an incarnation its group record reads `retiring` or
   derives retired. Everything else is retained with its interest: the live incarnation,
   an ordinal the record never issued, a group record that is absent or will not read or
   validate, and the pre-transfer name with no incarnation (an unsupported persisted
   shape, refused and reported), until the record licenses a deletion or an operator
   removes it.

**Storage accepted, stated.** One group record per logical group ever created in the
recovery epoch, never deleted within it; one acquisition ledger per session generation
that acquired, purged when that generation retires
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)); and one
`$MQTT.shared.` installation on the critical path of an accepted CONNECT whose
generation's ledger stands.

### What the 3.1.1 forced leave still costs after it stopped being a CONNECT exit

The leave is broker hygiene, so its failure no longer closes an acknowledged connection
merely because a write did not succeed. Seven residuals remain; the first three are the
exits that survive on purpose.

1. **A post-CONNACK refusal still closes, and therefore still publishes the Will**
   ([MQTT-3.1.2-8]; post-CONNACK there is no licence to discard it). Three arms reach it:
   an **unresolvable** ambiguous write, a **10164** outcome that is local-definite or
   unresolved, and a **10071** classified as a fork or as ownership-unsettled. Each
   abandons the restore verdict so withheld deliveries are woken rather than parked.
2. **A leave that never completes leaves the memberships durable and their group durables
   alive** until a later resume re-derives it (the refusing arms only).
3. **The plain QoS 0 drop window is enlarged by the duration of the leave's settlement**
   for a 3.1.1 resume carrying shared memberships: the restore verdict opens after that
   settlement and QoS 0 drops while it is unopened; QoS 1/2, PUBREL and affine deliveries
   wait and are unaffected.
4. **`resolutionAfterContinuations` considers only uncertainty, not an armed rejection.**
   The forced leave samples both itself; the shared helper remains incomplete for other
   continuation callers, which have not been analysed for it. A known gap.
5. **A late rejection or ambiguity raised by the commit's register cleanup on the
   CONTINUATION path**, where the connection may already be gone, is logged and left to
   the marker or uncertainty the write itself armed; nothing is serving there.
6. **A pre-CONNACK ownership refusal can tell a v5 client why, but not "do not retry".**
   `0x8E` "Session taken over" is not a legal CONNACK Reason Code ([3.2.2.2]) and no legal
   code carries that instruction, so the refusal uses `0x83` with a Reason String, and a
   client that reconnects contends for the session again: a protocol limit. Neither the
   refusal nor, since [issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86),
   the DISCONNECT claims a takeover: on none of these arms was a successor established.
7. **Restated for the ordinal rule:** a malformed shared membership key names no
   acquisition, so it protects and releases nothing; the orphaned-consumer sweep
   classifies each shared consumer by its ordinal against the group record, so the
   consumer such a key was meant to hold is retained while its incarnation is live and
   deleted once the group record retires it. The pre-CONNACK preflight refuses the record
   carrying the key, which makes the condition visible to an operator.

### A takeover this broker cannot hold is reported as unsettled, and its Will is published

[issue #86](https://github.com/nberlee/mqtt-nats-broker/issues/86) withdrew the `0x8E`
"session taken over" claim from every route that reaches its verdict through a **record**,
because no persisted shape proves a successor. Only an in-process same-client-ID
replacement this broker holds both ends of licenses the claim. Four residuals follow, and
the alpha ships with them stated.

1. **A genuine remote takeover is under-reported.** The displaced client is told `0x89`
   "ownership could not be established; try again" rather than `0x8E` "stop reconnecting",
   and reconnects; against permanently unreadable or unclassifiable state it keeps
   reconnecting. **This is an availability cost, not a state-safety failure.**
2. **That takeover's Will is published rather than suppressed.** A displacement that
   cannot prove a successor may not suppress a Will, so it takes ordinary handling:
   published immediately, or enqueued on the outbox against its delay where a qualifying
   acceptance may still suppress it through its anchor. A promptly reconnecting client's
   acceptance converges it; otherwise a Will is delivered. **The specified behavior is the
   Will.**
3. **The in-memory consume window, newly reachable.** `mqttTakeWillLocked` marks the Will
   discharged and returns it, and the publish or enqueue follows outside `c.mu`; a crash
   in between loses that Will. It is the window `mqttPublishOwedWill` and every ordinary
   close already have, now reachable on the disposal routes too, and so is a parked action
   consumed into a prepared disposition and lost to a crash before its discharge (which
   does **not** re-park: phase 1 already deresidented the session). Closing it needs a
   durable intent record written before the in-memory consume, new durable state the
   broker does not have.
4. **An already-due parked Will whose immediate delivery fails is LOST, and only logged.**
   `dischargeDeferredWill` publishes it through the outbox's client-free publisher; if
   that cannot proceed (an undeliverable topic, a transport failure) it warns and returns,
   with no retry. **The absence of a re-park is deliberate**: a re-parked action would be
   unreachable by the periodic pass and the next CONNECT, turning a logged loss into a
   silent one (`TestDeferredWillImmediatePublishFailureIsLoggedNotReparked`). Closing it
   sits behind the same boundary as residual 3.

Two adjacent outbox behaviors are **pre-existing** and reached by these routes: an enqueue
whose retries are exhausted publishes immediately as a fail-safe, and since the create is
then unconfirmed rather than proven absent, a record that landed with its ack lost fires
later as well and the Will is published **twice**; actual loss requires that fail-safe
publication to fail too.

### A drain interrupted by its own session's clear withholds that completion

The drain's finalizer captures its drain and sequence, then does JetStream work to release
the delivery's in-flight register. A `clear()` landing in that window (a discard, an
expiry, a takeover) retires the incarnation the captured state belongs to, and the
finalizer refuses rather than carrying a retired delivery's decisions forward:

- **Before the release**, the finalize reports the delivery as not its own, as for a drain
  it never had; nothing is logged.
- **After the release but before the save**, it logs *"withholding the completion of
  drained sequence N ... the session was cleared while its in-flight register was being
  released"* and leaves the source unacknowledged. The register release is not undone;
  the claim removal and the acknowledgement are withheld.

**The cost** is that the source message stays pending and is redelivered; the retired
incarnation's claim state is left untouched and the fresh session is not disturbed.
**What neither refusal covers** is a genuinely live owner of the same register on another
broker: naming cannot separate that actor from this one, and it stays
[issue #40](https://github.com/nberlee/mqtt-nats-broker/issues/40)'s predicate.

### A drained delivery with duplicate in-flight registers does not complete

When recovery finds MORE THAN ONE `$MQTT.inflight.` register naming one drained delivery on
different packet identifiers, which one the client holds is unknowable: all are reserved,
none is released, and new outbound QoS 1/2 allocation is withheld for the session. Since
[issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38) the drain does not
**finalize over** that state; the delivery is withheld.

**Convergence is at the next resume, not mid-connection.** The ambiguity is not persisted:
every complete recovery scan recomputes it over all claimed entries, clearing first. A
lone surviving register clears it only when it is on the identifier this delivery
addresses. A session that never resumes stays degraded, the same bound `piSpaceIncomplete`
carries (cleared only by "the next resume that completes its scans and finds nothing
unaccountable"). While allocation is withheld, an exchange already bound to its
acknowledgement still completes and releases its custody
([issue #99](https://github.com/nberlee/mqtt-nats-broker/issues/99)). Every readable
register naming the delivery counts (still in the PUBLISH phase, quarantined, handed off
to its stored PUBREL, or past PUBREC), so a pair stays ambiguous on every resume that
finds both; only a cancellation fence, a retained register and a terminal PUBLISH, whose
ended exchange its own cleanup owns, do not
([issue #71](https://github.com/nberlee/mqtt-nats-broker/issues/71)).

So the cost is one drained exchange that does not complete until the session resumes, on a
session already unable to allocate; completing it would be the false completion
[issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38) removed.

### An in-flight register that names another identifier is refused, never rewritten

`$MQTT.inflight.` addresses a register by the packet identifier its subject names, and
recovery treats a record whose BODY names a different one as unreadable: the identifier is
reserved and the record kept. Since
[issue #38](https://github.com/nberlee/mqtt-nats-broker/issues/38), every path that reads
a register and then destroys it, by delete or by overwrite, is at least as strict. No
broker in this tree writes that shape, so meeting one is treated as uninterpretable state
rather than repaired. What an operator would see:

- **A QoS 2 retirement cannot be recorded**, so the exchange's PUBREL is kept rather than
  acknowledged away; a restart re-reads it as past PUBREC.
- **A cancellation tombstone cannot be written**, so the fact that the delivery was never
  transmitted is recorded on the session record's nonce verdict instead, so a later
  resume still does not treat the identifier as an owed delivery while the allocation's
  unsent marker stands and no output token is outstanding on the register
  ([issue #90](https://github.com/nberlee/mqtt-nats-broker/issues/90): otherwise the
  register is possibly attempted, and its restoration retires the verdict as superseded).
  If neither rung lands, the identifier stays reserved for the life of the session. The
  same holds for a record that is present but UNREADABLE.
- **A resume reserves the identifier rather than claiming or closing it.** Allocation
  continues around it, but the SOURCE is withheld: an unclaimed member poisons its whole
  source group, so no member is installed and the source gets no pending mapping. A later
  resume that reads the register cleanly settles it.

Each is a liveness cost on one identifier or one session, accepted for the teardown
refusal's reason above: a refusal an operator can see, not a silent loss.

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
at QoS > 0: MQTT 5.0 3.8.4 makes that a sequence of subscriptions answered by one SUBACK
[MQTT-3.8.4-4], the later entry replacing the earlier [MQTT-3.8.4-3], and this broker
supports duplicate-filter SUBSCRIBE and ends that packet coherently.

**Closed.** The later occurrence REVOKES the deferred QoS 0 teardown: the consumer
survives, the record names it, the delivery subscription reopens under the last
occurrence's terms, and verdicts the staging recorded on transmitted registers are
withdrawn durably in the packet's own write (a downgrade eligible to become a drain
records none; see "A QoS 0 re-SUBSCRIBE drains rather than destroys"). Both halves of a
multi-level wildcard are covered. Where delivery readiness cannot be established the
filter is REFUSED `0x80` and the downgrade stands.

**Not claimed: atomicity across duplicate occurrences of one filter in a packet.** The
later occurrence's `processSub` still displaces the earlier raw subscription, and a
per-filter failure of the later occurrence leaves the earlier membership standing; the
revocation re-stages the downgrade so the *consumer* stays coherent with the record.

**A revived consumer's deliveries skipped while the barrier was down are not flagged
`DUP=1` on their first transmission**
([issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76)): the flag follows
the durable per-identifier send-intent fact at its single derivation site, and no second,
weaker marker is added here.

**A revived consumer's skipped deliveries are NOT NAKed, so each waits out `AckWait`
before it is re-offered, and can be overtaken while it waits.**
[issue #76](https://github.com/nberlee/mqtt-nats-broker/issues/76) does not close this: it
restores the flag, not the prompt re-offer. The closed arm records nothing and the
revocation calls no `deferredNaksLocked`, so there is nothing to NAK.

- **Overtaking is real.** Skip A while the barrier is down, revive, publish B: with
  capacity available B reaches the client before A, the ordering gap already recorded
  above ("Ordering across a redelivery is not preserved — the same residual any AckWait or
  NAK redelivery carries"), reached by a new route.
- **The delay is not confined to the skipped set.** At `MaxAckPending` the unacknowledged
  skipped messages hold up later messages that never reached the callback at all.
- **Saturation is neither loss nor deadlock**, because the pinned JetStream processes
  eligible redeliveries *before* its pending-cap check (cited under "JetStream behaviors
  this design depends on").
- **Delivery is preserved subject to ordinary expiry**: stream and message TTL apply to a
  message waiting out `AckWait` as to any other.

**A pre-existing staging residual, unwidened.** For a packet like
`[{foo,0}, {$share/g/bar,1}, {foo,1}]` the shared filter's early membership persist writes
a record MID-LOOP carrying occurrence 1's void verdict on a TRANSMITTED register beside a
still-pre-packet plain membership. A crash in that window leaves a record saying a
delivery the client holds was never transmitted, which licenses re-minting its identifier.
Not closed: that would need withholding the early save's `VoidedRegs` or making the
staging conditional on no later occurrence. On the success path the packet's own save
withdraws the verdict. The window is asserted in both directions, so a change cannot widen
it unnoticed.

### A possibly-transmitted PUBLISH without a deliverable source holds its identifier

[issue #100](https://github.com/nberlee/mqtt-nats-broker/issues/100). A QoS 1 or QoS 2
PUBLISH still nonterminal after its action drains, whose source can no longer be
delivered, keeps its durable slot, packet identifier and Receive Maximum capacity (the
shape the oversize-refusal cost above reserves). Any outstanding drain release request and
dependent claim remain durable, with their dependent acknowledgement and drain retirement
withheld, which keeps the two consistent across a crash. A valid identity-bound
acknowledgement can advance the exchange; otherwise confirmed generation discard ends the
hold. Reconnect alone does not guarantee progress. The request's settlement is attempted
at every resume, so what stays held is a register whose release is genuinely refused.

**A SUBSCRIBE rollback reaches this shape too.** A delivery whose send section is open on
a consumer a SUBSCRIBE packet created, when that packet's final save fails DEFINITELY and
it rolls back, records its intent and is possibly attempted even if its write meets the
connection the rollback closed. The rolled-back membership installs no delivery
subscription, so nothing re-offers the source: a Clean Session 0 reconnect does not
retransmit the PUBLISH ([MQTT-4.4.0-1]), the exchange stays at Publish with its
identifier, and the consumer, decided `rolled-back`, stays while the exchange holds it
(observed for 45 s; no cleanup bound is claimed). It takes a store failure on that save
while a delivery on a consumer the same packet created is mid-send. An admitted delivery
whose section never opened is proven unsent: the next accepted resume withdraws it and the
consumer is retired and deleted.

A supported `publish` retirement carrying contradictory cancellation evidence stays
reserved on the same terms. **`Retired`, or source completion, is never promoted to
terminal authority merely to end that hold**: retirement is backed by the client's own
PUBREC, so freeing the identifier would be the premature release this item prevents.

## Recovery reservation lifecycle (issue #113)

Tracked in [issue #113](https://github.com/nberlee/mqtt-nats-broker/issues/113).

A complete successful resume transfers absent recovery reservations to
identifier exclusion before removing their scheduling charge. Incomplete
evidence, conflicting identity, or an active send retains the reservation.
A local successful read alone does not authorize absence release.
