# Known upstream issues

Defects that live in `nats-server` (this broker's data layer), not in this
repository. They are recorded here and left blocked. Each closes only when upstream ships
a correction and the pin moves onto it under the ordinary reviewed-bump procedure.

The owner writes and files the upstream reports. This file is the standing record of each
defect's state.

## Boundary ruling (2026-09-21)

JetStream is the data layer. A store that misreports its own contents - a record
silently skipped because its checksum failed, a failed read answered as "no
message", a conditional creation admitted over a record the server could not
read, a limit-evicted record revived on recovery - is the data layer breaking
its own contract. It is never this broker's defect. The broker does not
compensate for it, does not fork or `replace` the dependency, and does not carry
a store-integrity layer of its own. The obligation, per `CLAUDE.md` "An upstream
bug belongs upstream": verify against the pinned version, reproduce with a
real-server witness, file it upstream, record it, and move the pin when the
correction lands.

On the [roadmap](https://github.com/users/nberlee/projects/1) these issues are in the area
"Upstream", from which work is never selected. When a correction ships, the pin and the
documented floor move onto it and the issue is closed.

Pin: `nats-server v2.15.4`, moved from v2.15.2 with the floor on 2026-12-16 (v2.15.3 was
never pinned; `docs/ARCHITECTURE.md`, "The v2.15.2 → v2.15.4 audit"). Every issue below
with a witness was re-run on it that day, beside v2.15.2 (and v2.15.3 where it brackets a
change), and each section names the versions and `main` revision it was tested on.
Corrected and adopted: CALLOUT-CONN-TYPES (v2.15.2), CONSUMERINFO-NONODE-NOTFOUND
(v2.15.4) and DRAIN-ACROSS-RECONNECT (nats.go v1.56.0, the client pin since 2026-11-17).
The witness of issue #112 stops reproducing from v2.15.3 without an upstream correction
(its section); every other issue still reproduces. INPROCESS-REFUSAL was re-run again on
2026-12-22, on the pin and on both projects' `main` (its section). Upstream reports filed
independently by third parties and found on 2026-12-22 are linked from the sections they
extend: nats-server issue #9072 (issue #112) and issue #9062 (issue #110).
ACKSYNC-BEFORE-STATE-WRITE was found on 2026-12-31 and EVICTION-BEFORE-SYNC on 2027-01-01,
both on the pin.

## Index

| ID | One line | Upstream | Blocks | Status |
|---|---|---|---|---|
| MAXMSGSPER-REVIVAL | A `MaxMsgsPer:1` limit-evicted record revives after raw-block recovery when its successor was explicitly deleted | PR [#8506](https://github.com/nats-io/nats-server/pull/8506) (closed unmerged) | every register of a shared or retained QoS 1/2 delivery in the `$MQTT.inflight.` space of `$MQTT_sess` at crash or raw-block recovery; since [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) the stream is non-empty for every account from its first accepted CONNECT; since [issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133) also the session record and every rewritten record a retirement purges | Known upstream, not fixed; not (re)filed; reproduces on v2.15.4 |
| [issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110) | A failed store read and an empty suffix are the same response, so every enumeration reads a read failure as its own end | Issue [#8632](https://github.com/nats-io/nats-server/issues/8632); adjacent: issue [#9062](https://github.com/nats-io/nats-server/issues/9062) (third party, open) | supported suffix enumerations (the account sweeps) | Filed; reproduces on v2.15.4 |
| [issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111) | Point-read store failures are classified as absence, invalidating release and ownership decisions | Same root as #8632 (broker-side face) | supported release/ownership point reads | Tracked, not separately filed; reproduces on v2.15.4 |
| [issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112) | A conditional creation is admitted over a record the server could not read, so a create-only CAS does not prove the subject was empty | Issue [#9072](https://github.com/nats-io/nats-server/issues/9072) (filed by a third party), closed by PR [#9073](https://github.com/nats-io/nats-server/pull/9073), merged to `main` on 2026-12-22, not in a release | [issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) substrate premise (create-only CAS as an absence proof) | Our witness stops reproducing from v2.15.3 (a damaged occupant still in per-subject state is refused); a per-subject lookup that fails still reads as an empty subject, which #9072 witnesses on v2.15.4; the correction is on nats-server `main`, unreleased and not witness-tested here |
| INPROCESS-REFUSAL ([issue #201](https://github.com/nberlee/mqtt-nats-broker/issues/201)) | A connect the server refuses over an in-process connection waits out the server's write deadline and reports a closed pipe instead of the refusal | nats-server: issue [#9045](https://github.com/nats-io/nats-server/issues/9045) (filed by a third party, open) with fix PR [#9046](https://github.com/nats-io/nats-server/pull/9046) (open); nats.go: PR [#2336](https://github.com/nats-io/nats.go/pull/2336) (the owner's, open) | embedded MQTT CONNECT latency when NATS rejects an auth-passthrough dial, and startup latency when NATS rejects the service credential (a stated residual, not a blocker) | Reproduces on v2.15.4 with nats.go v1.56.0 and on both projects' `main` (2026-12-22); neither fix PR is witness-tested here |
| PUSH-DIDNOTDELIVER | A push consumer that fails to route a delivery does not requeue it (the pull branch does), so it waits for AckWait | PR [#8906](https://github.com/nats-io/nats-server/pull/8906) (the owner's), merged to `main` on 2026-12-23, not in a release | a QoS 1/2 offer racing a subscriber's detach ([issue #170](https://github.com/nberlee/mqtt-nats-broker/issues/170)), a stated residual, not a blocker | Reproduced on v2.15.2 and v2.15.4 with an embedded-server witness (16 of 600 rounds wait for AckWait on v2.15.4, and 16 of 600 on #8906's parent commit against 0 of 600 on #8906, 2026-12-23) |
| CONSUMERINFO-NONODE-NOTFOUND | A member holding a committed consumer's assignment, before its Raft node exists, answers consumer info "not found" after 500 ms, and wins when the leader answers slower | PR [#8894](https://github.com/nats-io/nats-server/pull/8894), released in v2.15.4, fixes PR [#8741](https://github.com/nats-io/nats-server/pull/8741) | nothing at the v2.15.4 floor; a v2.15.3 peer is below it | **Fixed in v2.15.4**, closed by the v2.15.4 pin and floor |
| BATCH-SYNC-UNDER-STREAM-LOCK ([issue #183](https://github.com/nberlee/mqtt-nats-broker/issues/183)) | An R1 atomic batch commit syncs its staging store while holding the stream's locks, so every writer of the stream waits for it | PR [#9095](https://github.com/nats-io/nats-server/pull/9095) (the owner's, open): syncs only with `sync_interval: always` | CONNECT latency on an R1 file-backed `$MQTT_sess` (the Paho suite's 0.3 s CONNACK read until CI widened it to 5 s), and QoS 2 and shared-subscription QoS 1 delivery rates there, a stated residual, not a blocker | Reproduced on v2.15.2 with an embedded-server witness; same ordering in v2.15.4 and on `main` (2026-12-23); with #9095's commit on v2.15.4, CONNECT p50 with 8 clients falls from 90.8 to 11.6 ms |
| STREAMINFO-NOTFOUND-AFTER-CREATE ([issue #184](https://github.com/nberlee/mqtt-nats-broker/issues/184)) | STREAM.INFO right after an acknowledged clustered create can answer "stream not found" (10059) | To be reported by the owner | startup of a clustered broker that creates its streams (a stated residual, not a blocker) | Reproduced on v2.15.2 and v2.15.4 with an embedded-cluster witness (6 of 2700 reads on v2.15.4); handler unchanged on `main` |
| ACKSYNC-BEFORE-STATE-WRITE ([issue #335](https://github.com/nberlee/mqtt-nats-broker/issues/335)) | On one replica, an acknowledgement is confirmed before the consumer's state is written, so a killed server offers the confirmed message again | Issue [#8821](https://github.com/nats-io/nats-server/issues/8821) (filed by a third party, open) with fix PR [#8947](https://github.com/nats-io/nats-server/pull/8947) (a contributor's, open) | a finished QoS 2 delivery after a kill of a single nats-server (a stated residual, not a blocker) | The older state reproduces the second delivery on v2.15.4 (3 of 3 restarts); the kill is reproduced in #8821, not here; same code on `main` (2026-12-31); the fix PR is not witness-tested here |
| EVICTION-BEFORE-SYNC ([issue #339](https://github.com/nberlee/mqtt-nats-broker/issues/339)) | On one replica, the removal of an evicted `MaxMsgsPer:1` record reaches the disk before the record that evicted it, so a power loss can take every version of it | To be reported by the owner; adjacent: issue [#7564](https://github.com/nats-io/nats-server/issues/7564) (third party, open) | every rewritten record of a single server after a power loss without `sync_interval: always` (a stated residual, not a blocker) | Reproduced on v2.15.4 by power cuts (16 of 20 at the default interval); same order on `main` (2027-01-01) |

## MAXMSGSPER-REVIVAL: a limit-evicted record revives on raw-block recovery

**What.** On a `MaxMsgsPerSubject:1` file-backed stream, a message removed by
per-subject limit enforcement (which writes no tombstone) reappears after a
recovery that rebuilds from raw blocks (missing or stale `index.db`), when the
message that superseded it was later removed by an explicit delete (which does
write a tombstone). During the rebuild the per-subject index counts every message
present in the blocks including the tombstoned one, so limit enforcement leaves
the older evicted copies in place; the tombstone loop then removes the survivor
and an intermediate evicted copy is left revived.

**Why it matters here.** The `$MQTT.inflight.` space of `$MQTT_sess` uses a
`MaxMsgsPer:1` subject as a single-slot in-flight register, for shared-group deliveries
and retained replays. A register is rewritten via `Nats-Expected-Last-Subject-Sequence`
CAS (each landing limit-evicts the prior copy) and deleted at its exact sequence on ack.
On a crash or stale-index recovery an evicted intermediate copy revives and recovery
restores it as a phantom pending message, which exhausts the `MaxAckPending` window.
`ARCHITECTURE.md` states the broker depends on "a new record evicts the old one"; the
revival violates that across a raw-block recovery.

**Precondition.** Recovery from raw blocks - a crash, an unclean shutdown, or a
stale or missing `index.db`. The second witness below also reproduces the revival after
a clean shutdown, and no index or rebuild cause is inferred from it.

**Exposure.** Present independently of
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107): a clean tree fails
`TestMQTTMaxAckPending` when a single inert permanent record is added to
`$MQTT_inflight` (then a stream of its own), so any account whose in-flight records share
a non-empty stream at a crash restart is exposed. Since
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) that stream
is non-empty for every account from its first accepted CONNECT, so the population is any
account with an admitted register, no longer only multi-session accounts. Not claimed for
every restart, and not claimed universal (below).

**[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) and the stream
merge widen the potential exposure.** Shared-group records live in the `$MQTT.shared.`
space of `$MQTT_sess` since 2026-11-09, a stream that deletes, giving up the no-tombstone
immunity of their former `DenyDelete` stream
([issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)). A group record is
CAS-rewritten under `MaxMsgsPer:1` but never deleted, so the witnessed
rewritten-then-explicitly-deleted shape does not apply to it (a shared ledger is purged
with its generation, below); as a permanent neighbour of records that are, its presence
can keep a block holding an eligible deleted register from collapsing. No group-record
revival is claimed: none has been witnessed. A stored shared QoS 2 message is deleted; a
revived one names an ended exchange, so it delivers nothing, and the generation's purge
removes it. An ownership record is deleted too, and one that a QoS 1 member took is
rewritten before that, by its first send or by another member's election, which is the
witnessed shape. Its revived older copy still says QoS 1, so it can be handed over again,
and that election expects the copy's own sequence, which no floor stops
([issue #314](https://github.com/nberlee/mqtt-nats-broker/issues/314)). It takes a member
that was paused since that copy stood, or a message that the group is offered again after
it was settled. The message then has a second owner, also where the first one received it
at QoS 2. A later pass of the group sweep removes the copy with its window. A QoS 2 or QoS
0 ownership is never rewritten to anything else, so a revived one elects nobody. The
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) cutover keeps
long-lived records in the `$MQTT.inflight.` space too: every accepted CONNECT CASes the
per-client authority and leaves lifecycle-scoped transition outcomes that live until the
client's lifecycle retires, the lifecycle registry shards and name-ownership records are
kept for the recovery epoch, and every admitted register is written in one batch with its
exchange, outcome and dependency records, kept until their generation retires, then
CAS-rewritten by its acknowledgement advance and exact-deleted at terminal cleanup. So the
stream stops being collapsible from an account's first accepted CONNECT, single-session
accounts included; a register is revival-eligible only once an obligation was admitted and
the defect's own conditions hold. The neighbours remove whole-stream emptiness as an
escape but establish no shared-block placement, so the widening is of the POTENTIAL
exposure, not a claim that every restart revives. The disposition and the per-defect
exposure are in `docs/CONFORMANCE.md`, "The storage this design keeps in
`$MQTT.inflight.`".

**The reclamation of [issue #133](https://github.com/nberlee/mqtt-nats-broker/issues/133)
widens it to the session record and to purged records.** A teardown deletes the session
record at its exact sequence, and a generation's or a lifecycle's retirement purges its
records by subject filter below a recorded bound; several of those subjects were
rewritten under `MaxMsgsPer:1` first (the session record by every save and by its
teardown marker, the authority by every transition, the inventory and shared ledgers),
so each meets the witnessed rewritten-then-removed shape. A revived session record names
a generation its authority no longer serves, and it carries no teardown marker when the
version that revived predates the marker. No revival of a purged record has been
witnessed, and no broker disposition is claimed for one; the session-record revival has
been, by `TestMQTTMaxAckPending`. **What the broker does with it:** the CONNECT restore
treats an unmarked session record whose generation the authority does not serve as
obsolete, never
resumes it, deletes it at its exact sequence and reads again; it does not tear the
generation down a second time. That is the broker reading its own authority, not a repair
of the store: the defect stays upstream's, and the delete is again an explicit delete of
a `MaxMsgsPer:1` subject.

**Upstream.** Known as PR
[#8506](https://github.com/nats-io/nats-server/pull/8506) ("Filestore MaxMsgsPer
removed message revived on recovery", MauriceVanVeen), closed unmerged on
2026-09-18 and deferred to the 2.16 line, with the maintainer flagging a deeper
compaction dimension. No open issue exists. The PR's reorder does not fully
address the `MaxMsgsPer:1` shape here, because limit-based removals write no
tombstone, so a raw-block rebuild has no record that the intermediate copies were
evicted.

**Not a client-side fix.** Re-deleting every occupied sequence does not make the
absence durable: `removeMsgFromBlock` returns early for a sequence below the
block's first sequence or already in the deleted map, before the explicit-delete
tombstone is written (`server/filestore.go` near L6097 on v2.15.0). The
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) authority
classes cannot be separated from the registers: an atomic batch is per stream, and the
authority commits with the register it authorizes. The shared-group records share
`$MQTT_sess` since the merge so that the reclamation of issue #133 can fence them in the
same batch. So the single-session
exposure returns by design and is accepted as a disposition, and the register path in the
`$MQTT.inflight.` space remains subject to this defect until upstream corrects it.

**Witness.** Minimal broker-free reproduction kept with the lane scratch
(`minimal-witness-maxmsgsper-revival.go`): a `MaxMsgsPer:1` stream, one
keep-subject, a three-write CAS chain on a second subject, delete the survivor,
remove `index.db`, restart; `GetLastMsg` returns a limit-evicted intermediate.
That witness's clean-shutdown control is clean. Confirmed on `v2.15.0` and
`v2.16.0-dev`. A draft report is prepared but not posted.

**A second witness reproduces it after a CLEAN shutdown (2026-09-24).** Through the
broker's own harness on `v2.15.0` (`revival-witness_test.go.txt`, kept outside the
tree): a `MaxMsgsPer:1` register on `$MQTT_inflight` (then its own stream) beside a
neighbour record,
rewritten once by a plain CAS and separately by an atomic batch, its survivor
exact-deleted, then an ordinary server `Shutdown()` and a restart on the same store
directory: the subject reads the limit-evicted FIRST version again, in both modes. It
contradicts the first witness's clean-shutdown control; no index or rebuild cause is
inferred from it. The draft report is to be amended with it before filing (not posted;
filing needs the user's approval). What the broker does with the revived register is in
`docs/CONFORMANCE.md`.

**Re-run on v2.15.1 (2026-10-11): both witnesses reproduce.** The minimal witness prints
`RESURRECTED seq=3` after dropping `index.db`, and its clean-shutdown control stays clean.
The harness witness runs only at the commit it was recorded on (`1b2a49a`), because the
current write boundary refuses its fixture shape before anything is stored; there, with
only the pin moved to v2.15.1, the limit-evicted first version revives after a clean
restart in both the plain-CAS and atomic-batch modes.

**Re-run on v2.15.4 (2026-12-16): both witnesses reproduce.** The minimal witness prints
`RESURRECTED seq=3` in 3 of 3 runs on v2.15.2 and on v2.15.4, with the control clean; the
harness witness at `1b2a49a`, with only the pin moved, revives in both modes on both. The
v2.15.4 recovery changes (empty blocks kept for their tombstones) leave limit removals
writing no tombstone.

**A third witness, by a power cut (2026-12-31).** nats-server v2.15.4 alone, one
replica, `sync_interval: always`, in a virtual machine whose power is cut: 100 records
written, each rewritten once and then deleted at its exact sequence, every delete
confirmed before the cut. After the restart the first version of all 100 was back, in 24
of 24 cuts. Without the rewrite, 0 of 24 brought one back. So `always` does not protect
a rewritten and deleted record from a power loss.

**What it cannot reach.** The QoS 1 checkpoint and the QoS 2 window
([issue #332](https://github.com/nberlee/mqtt-nats-broker/issues/332)), which carry every
ordinary delivery, are rewritten but never deleted while their generation lives, so a
recovery from blocks that are whole finds their last stored version (after a power loss
they need not be: EVICTION-BEFORE-SYNC); the generation's purge removes them, and nothing
reads a revived one.

**Unblock.** An upstream correction plus a reviewed pin bump closes this defect and
the register path is no longer exposed. Neither
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107) unit waits on it:
the cutover's and the merge's widened potential exposure (above) is a disclosed
disposition, not a repair this repository owes.

## issue #110: a failed read reads as an empty suffix

Tracked in [issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110).

Every error from `LoadMsg`, `LoadNextMsg` and `LoadLastMsg` in the message-GET handler
becomes `NewJSNoMessageFoundError()`, so an enumeration reads a read failure as its own
end. The supported suffix enumerations it reaches are listed by file and line in
`docs/CONFORMANCE.md`, "The storage this design keeps in `$MQTT.inflight.`", beside the
[issue #111](https://github.com/nberlee/mqtt-nats-broker/issues/111) and
[issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112) exposure. Receiver is
`msgBlock`: `firstMatching` returns early only on `errPartialCache`/`errNoCache`, and
`firstMatchingMulti` (rewritten in v2.15.3 around one lookup site) skips a record whose
lookup fails and goes on. Filed as
[nats-server#8632](https://github.com/nats-io/nats-server/issues/8632). Reproduced against
`v2.15.0`; byte-identical on `main` as of the filing date. Unblock: an upstream correction
plus a reviewed pin bump.

**Re-run on v2.15.1 (2026-10-11): reproduces.** Both enumeration witnesses deliver only
the later record and never the damaged one, with no error and no gap; the undamaged
control delivers both. Upstream status on that date: #8632 is open, and the latest
maintainer comment there (2026-09-22) treats a checksum failure as lost data.

**Re-run on v2.15.4 (2026-12-16): reproduces**, although `LoadNextMsg`, `firstMatching` and
`firstMatchingMulti` changed: the enumeration skips the damaged record with no error and no
gap, and the control delivers both.

**An adjacent report: nats-server issue
[#9062](https://github.com/nats-io/nats-server/issues/9062)** (filed by a third party on
2026-12-18 against v2.15.3, open). On a `MaxMsgsPerSubject: 1` stream holding a record that
fails its checksum, with `index.db` trusted, it reports this issue's behaviour (consumers
skip the record, a direct get answers 404) and two more: an explicit delete of the record
fails (500, 10057, because `removeMsgFromBlock` reads it first), and a new publish on the
subject is stored and then fails, because `storeRawMsg` returns the `errBadMsg` of
`removeMsgViaLimits` after the new record is written, leaving the subject counting two. The
write-then-fail order is unchanged in v2.15.4 (`storeRawMsg`, `server/filestore.go`, read
on 2026-12-22); the report's witness has not been run here. That shape is this broker's
`MaxMsgsPer:1` registers in the `$MQTT.inflight.` space: an advance over a damaged register
could land while its publish reports an error, and an exact delete of it would be refused.
The maintainer (MauriceVanVeen) took it up for the 2.16 line on 2026-12-18, pointing at PR
[#8945](https://github.com/nats-io/nats-server/pull/8945) (2.16, open), which verifies
records when a block is loaded instead of on first lookup. A later comment there (another
third party, 2026-12-20) reports that a `jsck: true` stream snapshot on v2.15.4 completes
without error while dropping a record that fails its checksum. This issue's own report
remains #8632; when a correction ships, it is witness-tested before the pin moves.

## issue #111: a point-read failure reads as absence

The broker-side face of the same store conflation: an individual subject's read
failure is classified as "the subject is empty", which is what a release or
ownership decision then acts on. Same root cause as
[issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110), different
question (is
an individual subject empty, versus did an enumeration reach its end) and
different repair. Tracked under #8632 rather than filed separately.

**Re-run on v2.15.1 (2026-10-11): reproduces.** A point read of the damaged sequence still
answers `message not found`.

**Re-run on v2.15.4 (2026-12-16): reproduces.** Both the read by sequence and the
last-for-subject read of the damaged record answer `message not found`.

`internal/mqtt/jsa_msgget_transport_test.go` pins the transport facts (the point-read
absence census was retired on 2026-10-15): every point read enters through the five
`mqttJSA` message-GET methods and one decode arm, with no second decoder and no direct-get
route.

## issue #112: a create-only CAS does not prove the subject was empty

Tracked in [issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112).

A `Nats-Expected-Last-Subject-Sequence: 0` publish is admitted at a new sequence
even when the subject holds a record the server could not read (a damaged occupant
that reads back `message not found`), so a create-only CAS does not establish that
the subject was empty. This refuted
[issue #107](https://github.com/nberlee/mqtt-nats-broker/issues/107)'s original
substrate premise. Reproduced
against `v2.15.0` on 2026-09-21. Reported upstream since as nats-server issue #9072
(below).

**Re-run on v2.15.1 (2026-10-11): reproduces.** The create-only publish is admitted at a new
sequence over the unreadable occupant, which is gone afterwards and stays gone across a
restart; the readable-occupant, empty-subject and nonzero-expectation controls behave as
before. The two witness variants print output identical to a v2.15.0 run of the same
module. On #8632 the maintainer's 2026-09-22 comment says an expectation of zero "still
legitimately passes" over a record that failed its checksum.

**Re-run on v2.15.4 (2026-12-16): the witness no longer reproduces, from v2.15.3.** With a
damaged occupant that is not the stream's last record, the create-only publish and a
one-member atomic batch are both refused (`wrong last sequence: 1`) on v2.15.3 and v2.15.4,
and both admitted on v2.15.2. The change is PR
[#8807](https://github.com/nats-io/nats-server/pull/8807), a performance change: both
admission checks look the subject up with `LoadLastSeq`, which answers from per-subject
state without reading the record, so an occupant still in that state is found. It is not a
correction of the conflation, and the issue stays open:

- `LoadLastSeq` discards the error of its per-subject lookup (`lastSeqLocked`) and reports
  "not found", so a create-only write over a subject whose per-subject state cannot be loaded
  or recalculated is still admitted. This repository has it from source only; no witness of
  ours reaches it, while nats-server issue #9072 (below) reports one.
- The server now answers the damaged subject both ways: the expectation check reports the
  occupant at sequence 1 while every read of it answers `message not found` (issue #110 and
  issue #111, which still reproduce).

**Upstream: nats-server issue
[#9072](https://github.com/nats-io/nats-server/issues/9072)** (filed by a third party on
2026-12-20, closed on 2026-12-22 by PR #9073). It reports the remaining case above with a
witness on v2.15.4 and names the same discarded error (`_, seq, _ :=
fs.lastSeqLocked(subject)` in `LoadLastSeq`, `server/filestore.go`, read again here on
2026-12-22). With a KV history of five, a create-only publish (KV `Create`) is admitted
over an existing key whose block cannot be read: with the block unreadable (`permission
denied`) on one server, and on all three servers of an R3 stream; and with a compressed
block that fails to decompress, on one server. With a history of one and the block
unreadable, the write instead fails: on one server JetStream is disabled and the client
gets no reply; on three servers with the block unreadable only on the leader, the leader
disables JetStream and the client times out, yet both other servers store the new value
and drop the old one, which the new leader then serves.

**Corrected on nats-server `main`, not released (2026-12-22).** PR
[#9073](https://github.com/nats-io/nats-server/pull/9073) was merged to `main` on
2026-12-22 (merge commit `ef851475`) and closed #9072. Its `server/filestore.go` change:
`LoadLastSeq` returns the error of `lastSeqLocked` instead of discarding it, and reads
`""` / `>` through `msgForSeq` rather than `LoadLastMsg`, mapping only a deleted record or
end of store to `ErrStoreMsgNotFound`; `lastSeqLocked` reports `ErrStoreClosed` only for a
closed store, and an open store without blocks as not found. The admission checks are
unchanged and clear only `ErrStoreMsgNotFound` for an expectation of zero, so a lookup
that fails now refuses the create-only write. That is a reading of the merged diff;
neither the witness of #9072 nor ours has been run against it, and the latest release is
still v2.15.4. Issue #9072 took the place of the report this section deferred, so no
report from this broker is owed for it. The item closes when a release carries the
correction, the witnesses are run on it, and the pin moves onto it under the ordinary
reviewed-bump procedure.

## INPROCESS-REFUSAL: a refused in-process connect waits out the write deadline

**What.** A client connecting through `Server.InProcessConn` (nats.go's `InProcessServer`
option) whose connect the server refuses (a wrong password; an account
`max_connections` limit) does not get the refusal. Over TCP the same connect fails in
milliseconds with `nats: Authorization Violation` or `nats: maximum account active
connections exceeded`; in-process it fails after 10 s with `io: read/write on closed
pipe`. A correct connect is unaffected (a few milliseconds).

**Where (nats-server v2.15.4, nats.go v1.56.0), from goroutine stacks taken during the
hang.** nats.go `processConnectInit` sets the connect deadline (`nats.go:2970`, `Timeout`,
2 s by default; the option is documented as the dial timeout), then `sendConnect` writes
CONNECT and PING through `timeoutWriter` (`nats.go:3339` → `2398` → `7212`), which
replaces the write deadline with `FlusherTimeout` (1 minute by default, installed by
`newWriter` at `nats.go:2370`). nats-server refuses the CONNECT while processing it and
queues `-ERR`; its `writeLoop`, seeing the connection closed, flushes it in
`flushAndClose` (`client.go:1460` → `6383` → `1915`) on the unbuffered `net.Pipe` that
`InProcessConn` returns (`server.go:3700`). Neither side reads; nats-server's write
deadline (10 s default) closes the pipe. Two contracts are involved: the deadline
`processConnectInit` sets does not bound the handshake's writes, and the in-process
transport lets the server's refusal block on a client that is itself blocked writing.

**Witness.** A test outside this repository:
one server from a configuration file, a wrong-password connect and an over-limit connect,
each over TCP and in-process; it requires the in-process refusal to match the TCP error
within the 2 s connect timeout, and fails on both cases on v2.15.1, and again on v2.15.4
with nats.go v1.56.0 (both in-process refusals take 10 s and report a closed pipe, while
TCP refuses in under 1 ms; 2026-12-16). Re-run on 2026-12-22 on the pin and on both
projects' `main` (nats-server `99d56b48`, 2026-12-18; nats.go `6149f9dd`, 2026-12-21), it
fails on both cases the same way (10.0 s and the pipe error in-process; 1 to 3 ms and the
server's error over TCP). One deadline at a time, for the wrong password (2026-12-01, on
v2.15.2 and both projects' `main` of that day): a `FlusherTimeout` of 500 ms returns a
write timeout after about 1 s (the PING write, then `connect`'s close flushing through the
same writer); a server `write_deadline` of 500 ms returns the pipe error after 0.5 s;
neither delivers the refusal.

**Upstream.** The nats-server half was filed independently as issue
[#9045](https://github.com/nats-io/nats-server/issues/9045) (2026-12-15, open), with fix
PR [#9046](https://github.com/nats-io/nats-server/pull/9046) (open, under review on
2026-12-22): when an in-process connection is marked closed with a flush pending, the
server keeps reading and discarding what the client sends until the connection closes, so
the client's write completes and it reads the `-ERR`. Its tests cover a wrong password,
missing credentials, a denying auth callout and the server's connection limit
(`max_connections`). Read from the source, the change applies to any such close and so
also to an account's connection limit, the witness's second case, which those tests do not
cover; the witness above has not been run against it. The nats.go half (the handshake's
writes bounded by `FlusherTimeout` rather than by the deadline `processConnectInit` sets)
is the owner's PR [#2336](https://github.com/nats-io/nats.go/pull/2336) (2026-12-23,
open): no write extends the handshake's deadline, and a failed handshake closes the
connection at once instead of flushing first. Read from the source, that alone ends a
refused in-process connect at the connect timeout, still without the server's error, which
needs the nats-server half. The witness has not been run against it either.

**Here.** Embedded mode with auth passthrough refuses a wrong MQTT credential about 10 s
late, and a wrong service credential fails startup after the same delay with the pipe
error: measured with one server and both sides' default deadlines. Which deadline expires
first decides the delay and the error (the witness above shortens each in turn), and
nats.go opens a new in-process pipe for each URL in its pool (`createConn`), so a pool
holding more URLs allows more such waits. `docs/CONFORMANCE.md` states it; the broker does
not work around it (no buffered pipe, no shortened `FlusherTimeout`, no extra reader). It
closes when a released correction is adopted under the ordinary reviewed-bump procedure.

## CALLOUT-CONN-TYPES: an auth callout issued user's connection types are not applied

**Fixed in v2.15.2** (pin and floor since 2026-10-27): the callout's reply handler now
checks an issued user's `allowed_connection_types` with `connectionTypeAllowed`; on
v2.15.1 a user issued `[MQTT]` was admitted on a standard connection. Nothing to file.

**Here.** Nothing in the broker depended on the defect: it reads the issued user's account
and permissions itself. At the 2.15.2 floor a callout that restricts its issued users to
`MQTT` alone refuses them on the standard connection auth passthrough always dials, which
`docs/AUTHENTICATION.md` says.

## PUSH-DIDNOTDELIVER: a push consumer does not requeue a delivery it knows failed

**What.** nats-server `consumer.didNotDeliver` runs when a delivery could not be routed.
In pull mode it puts a still-pending sequence on the redelivery queue ("we know it was not
delivered"); in push mode it only clears `o.active` and rechecks interest, leaving the
sequence pending, so it is redelivered only at AckWait. A push consumer learns of lost
interest asynchronously (`loopAndGatherMsgs` gates on `o.active`, updated from the
interest channel), so a message selected just after the last subscriber's UNSUB is routed
to nobody.

**Where.** `server/consumer.go` `didNotDeliver` and `loopAndGatherMsgs`, v2.15.2 to
v2.15.4. Witness (outside this repository):
a racing publisher, the subscription drained before resubscribing; 6 of 200 rounds are
redelivered only at AckWait. Re-run on 2026-12-16 with the versions interleaved: 24 of 600
rounds on v2.15.2 and 17 of 600 on v2.15.4, every late one at AckWait; `didNotDeliver` is
unchanged in v2.15.4. Run on 2026-12-23 against the correction, two versions side by side:
16 of 600 rounds waited for AckWait on v2.15.4 and none of 600 on `main` at `16441874`;
16 of 600 on #8906's parent commit `a62908a9` and none of 600 on its merge commit
`a4604496`.

**Upstream.** Corrected on `main`, not in a release. The owner's PR
[#8906](https://github.com/nats-io/nats-server/pull/8906) (merged 2026-12-23): when a push
delivery fails and no delivery interest is left, not counting closed subscriptions, a
still-pending message goes on the redelivery queue and is sent once interest returns. A
delivery that fails while interest is left, and a message that has reached `MaxDeliver`,
are left to AckWait. It closes when a release with the correction is adopted under the
ordinary reviewed-bump procedure.

**Here.** The remaining part of a QoS 1/2 offer racing its subscriber's detach
(`docs/CONFORMANCE.md`). The broker never sees a reply subject for such a push and does
not work around it.

## DRAIN-ACROSS-RECONNECT: a drained subscription keeps its server interest across a reconnect

**Fixed in nats.go v1.56.0** (the client pin since 2026-11-17) by
[nats-io/nats.go#2232](https://github.com/nats-io/nats.go/pull/2232): a draining
subscription is no longer re-sent on reconnect, so it leaves no server interest
(`TestDrainedSubscriptionLeavesNoServerInterestAcrossReconnect`). Nothing to file.

**Here.** A delivery subscription drained at detach across a service-connection reconnect
no longer keeps a JetStream push consumer active while its session is offline.

## CONSUMERINFO-NONODE-NOTFOUND: a recovering member reports a committed consumer not found

**Fixed in v2.15.4** (pin and floor since 2026-12-16) by PR
[#8894](https://github.com/nats-io/nats-server/pull/8894): a member holding a committed
consumer assignment without its Raft node no longer answers "consumer not found" (10014)
after 500 ms, a regression from commit
[384ae21b6d4b](https://github.com/nats-io/nats-server/commit/384ae21b6d4bb31ef2d7d8d8b16629f0b8041983),
PR [#8741](https://github.com/nats-io/nats-server/pull/8741), released in v2.15.3. A
3-node witness with injected delays reproduced it on v2.15.3 (2 of 9 runs) and on v2.15.4
with the fix reverted (3 of 9), not on v2.15.4 (0 of 9). Nothing to file.

**Here.** The broker reads a consumer-info "not found" as absence
(`mqttClassifyConsumerInfoResponse`) and would replace the durable with a fresh
`DeliverNew` consumer, skipping its undelivered and unacknowledged messages; nothing is
exposed at the v2.15.4 floor, and a v2.15.3 peer is below it.

## BATCH-SYNC-UNDER-STREAM-LOCK: an R1 batch commit syncs while holding the stream's locks

[issue #183](https://github.com/nberlee/mqtt-nats-broker/issues/183).

**What.** An R1 file-storage atomic batch stages its messages in a store created with
`SyncOnFlush` (`newBatchStore`, `server/jetstream_batching.go`). Its commit takes the
stream's `isolateMu`, `mu` and batch lock (`processJetStreamAtomicBatchMsg`,
`server/stream.go`) and, still holding them, calls `readyForCommit`, whose
`FlushAllPending` syncs the staging store. Every other writer of the stream, a plain
publish included, waits for that sync. The sync itself is purposeful: at restart a
committed batch's unapplied tail is replayed from the staging store. It protects only
until the commit returns, because the staging store is deleted then ("Power loss" below).

**Why it matters here.** A CONNECT commits atomic batches on `$MQTT_sess` (ownership,
acceptance and bind), as do other clients' CONNECTs and background reclamation. In CI a
same-ID clean start spent 231 ms and 332 ms in single batch requests while its plain
requests answered in 0.3-0.5 ms, missing the Paho suite's 0.3 s CONNACK read
(`docs/CONFORMANCE.md`, "CONNECT latency on an R1 file-backed session stream"). Whether
such a wait is one slow sync or a queue of several is not established.

**Witness.** An embedded v2.15.2 server, one R1 file stream with `allow_atomic` and default
sync, local NVMe, 300 samples per condition with every acknowledgement validated: a plain
publish's median goes from 0.34 ms to 20 ms (p99 41 ms) while four other connections
commit batches on the same stream. Local runs did not reproduce a 300 ms tail.

**In CI.** On 2026-12-09 identical broker code, runner image, nats-server digest and Paho
revision gave runs with no slow CONNECT and a green Paho job, and two runs with three and
five slow CONNECTs, each dominated by one 250-580 ms batch request, and two and four new
Paho failures respectively. That is consistent with this issue depending on the runner's
storage, not proof of it: a batch request's time (`docs/ARCHITECTURE.md`, "A slow CONNECT
names its steps") runs from enqueue to reply, so it also covers the broker's send queue,
the transport and the reply's delivery.
A batch that times out says how far the broker's send loop had recorded its commit's
publication at expiry, with the time on each side: a wait that expired before publication
began was the broker's, while the recorded handoff bounds nothing on the store's side.

**Upstream.** The owner's PR [#9095](https://github.com/nats-io/nats-server/pull/9095)
(2026-12-23, open): the staging store syncs before the commit only when the server runs
with `sync_interval: always`; otherwise the commit still writes the staged messages out
but does not sync them. The unconditional sync came with PR
[#8539](https://github.com/nats-io/nats-server/pull/8539) in v2.15.0. The PR's own
benchmark, plain publishes beside four connections committing two-message batches on an R1
file stream, takes the median from 10.6 ms to 0.62 ms and p99 from 22.0 ms to 2.3 ms with
the default sync interval, and leaves both about the same with `sync_interval: always`.
(#8810, group commit for
`sync_interval: always`, is adjacent.) Until it lands the ordering is unchanged:
`readyForCommit`, `newBatchStore` and `FlushAllPending` are the same in v2.15.4 as in
v2.15.2 (a 2026-12-16 run on a memory-backed filesystem shows the waits on both versions
but cannot measure a sync), and `main` at `16441874` still syncs unconditionally.

**Measured through the broker.** The owner compared v2.15.4 with v2.15.4 plus
only #9095's commit, without `sync_interval: always`, R1 file storage on a local NVMe
disk, medians of the runs:

| Case | v2.15.4 | With #9095's commit | Runs per build |
|---|---|---|---|
| CONNECT p50 / p99, 1 client | 12.9 / 17.2 ms | 3.0 / 5.2 ms | 3 |
| CONNECT p50 / p99, 8 clients | 90.8 / 173.9 ms | 11.6 / 15.0 ms | 3 |
| QoS 2 delivery, 1 subscriber | 47.7 msg/s | 212.2 msg/s | 5 |
| QoS 1 delivery, shared subscription | 120.8 msg/s | 424.1 msg/s | 3 |
| QoS 1 delivery, 1 subscriber | 24,599 msg/s | 24,705 msg/s | 5 |
| QoS 1 delivery, 4 subscribers (total) | 39,073 msg/s | 38,867 msg/s | 5 |

The slowest CONNECT with 8 clients fell from 208 ms to 16 ms. Ordinary QoS 1 delivery and
publishing to the broker commit no atomic batches and do not change. The change is R1 only;
one R3 run per build shows nothing either way. #9095's own branch, which is based on
`main`, was not run.

**Power loss.** Without `sync_interval: always`, a power loss can leave an R1 batch
partially applied on v2.15.4 already, after its acknowledgement. The commit deletes the
staging store as soon as the members are applied (`cleanupLocked`), while the stream's own
file waits for the background sync (2 minutes by default); once the delete is on disk and
only part of the batch is, nothing is left to complete it from. The owner measured it in a
VM on ext4, cutting the power so that unsynced data was dropped, with five-message batches
on v2.15.4 and on #9095:

| Setup | Power cut | v2.15.4 | #9095 |
|---|---|---|---|
| Default sync, stream file forced to disk after message 2 of 5 (3 runs per point) | During the commit | recovered | partial |
| The same | 0, 1 or 4 s after the acknowledgement | recovered | partial |
| The same | 8 or 20 s after it | partial | partial |
| The same | 40 s after it | whole | whole |
| Default sync, under load | At 34-44 s | partial in 18 of 30 runs | partial in 3 of 30 |
| Default sync, under load | At 3-8 s | 0 of 20 | 0 of 20 |
| `sync_interval: 1s`, under load | At 1.5-5 s | 0 of 20 | 0 of 20 |
| `sync_interval: always`, all runs | Both kinds | 0 of 11 | 0 of 11 |

So #9095 does not introduce the exposure: it extends it to the commit and the first
seconds after the acknowledgement, where v2.15.4 still completes the batch from the staging
store (on #9095 that file is empty after the reboot). The runs under load show no increase
with it. `docs/CONFORMANCE.md` states the exposure and what a partial batch does to its
session ("A power loss can leave an R1 batch partially applied").

**What adopting it changes.** The commit and the seconds after it join that exposure. With
`sync_interval: always` the sync stays under the stream's locks, so this defect stays open
for that setting.

CONNECT latency is re-measured on the release that ships it, and only that decides what is
left of the residual: that the CI waits are this sync is consistent with the evidence, not
proven, and a correction cannot by itself guarantee that a CONNECT's own batches finish
within 300 ms.

## STREAMINFO-NOTFOUND-AFTER-CREATE: a just-created stream is reported not found

[issue #184](https://github.com/nberlee/mqtt-nats-broker/issues/184).

**What.** On a JetStream cluster, a STREAM.INFO sent right after a stream create was
acknowledged can be answered "stream not found" (10059). Every server receives the
request and the requester takes the first reply. `jsStreamInfoRequest`
(`server/jetstream_api.go`) lets a server that is not the stream leader answer when it is
the new group's preferred peer, or when it holds only the in-flight assignment; it then
looks the stream up locally and answers "not found" if the stream has not been created
there yet. That path is a source reading; the witness shows the reply, not which branch
sent it.

**Why it matters here.** At startup a broker creates each `$MQTT_*` stream (or loses the
create race to a peer) and re-reads it (`ensureBrokerStream`). "Not found" for a stream
the cluster acknowledged is a refusal, not a retryable answer, so startup exits. In CI an
embedded three-node image test lost one broker this way
(`docs/CONFORMANCE.md`, "A clustered broker can exit at startup on a just-created
stream").

**Witness.** An embedded three-node v2.15.2 cluster; each round all three nodes create the
same new R3 stream at once, and each reads it once its own create returns: 6 of 2400 reads
answered 404/10059 across three runs (2 of 600, 0 of 900, 4 of 900), the last four each
right after that client's own create had succeeded. A sequential create-then-read gave 0
of 400.

**Upstream.** To be reported by the owner; no matching issue was found in a search on
2026-11-21. The consumer-info analogue was fixed by PR
[#8894](https://github.com/nats-io/nats-server/pull/8894) (CONSUMERINFO-NONODE-NOTFOUND,
above); the stream-info handler is unchanged on `main` at `a0385c9` and in v2.15.4, where
the
witness gives 6 of 2700 reads "not found", each right after that reader's own create
(4 of 2700 on v2.15.2, 2026-12-16). When a release stops
answering "not found" for an assigned stream, the pin moves onto it.

## ACKSYNC-BEFORE-STATE-WRITE: an R1 acknowledgement is confirmed before it is on disk

[issue #335](https://github.com/nberlee/mqtt-nats-broker/issues/335).

**What.** On one replica, `consumer.updateAcks` (`server/consumer.go`) changes the state
in memory and sends the confirmation. `consumerFileStore.flushLoop`
(`server/filestore.go`) writes the state file afterwards, about ten times a second under
load. A server killed in between comes back with the older state and offers the
confirmed message again. On a replicated consumer the confirmation waits until the
acknowledgement is committed.

**Why it matters here.** The broker drops a finished QoS 2 exchange from its records on
the acknowledgement floor it observed. When the message is still stored for another
session and the broker restarted too, the new offer looks like a message the client
never had (`docs/CONFORMANCE.md`, "A killed nats-server can offer a finished QoS 2
delivery again").

**Witness.** A server and a broker restarted from a copy of the store in which the
consumer's state file has its content from before the acknowledgement: the finished
message was delivered twice in 3 of 3 runs on v2.15.4. A power cut shows it too: 68 cuts
of a virtual machine that runs the server at `sync_interval: always` and a broker under
QoS 2 load repeated 2,862 finished messages in 13 of them (2027-01-01), and each time the
restarted consumer's floor was behind an acknowledgement it had confirmed. #8821 has a
reproduction of the kill.

**Upstream.** Issue [#8821](https://github.com/nats-io/nats-server/issues/8821), filed
by a third party on 2026-11-01, is open and has no answer from a maintainer. PR
[#8947](https://github.com/nats-io/nats-server/pull/8947), a contributor's, is open: the
confirmation waits for the state to be written, one write for all that wait. It was
read, not tested. The code is unchanged on `main` at `16441874`. It closes when a
release with a correction is adopted under the ordinary reviewed-bump procedure.

**Here.** A stated residual. The broker keeps no record of its own against it ("Boundary
ruling").

## EVICTION-BEFORE-SYNC: an evicted record leaves the disk before its replacement is on it

[issue #339](https://github.com/nberlee/mqtt-nats-broker/issues/339).

**What.** In a `MaxMsgsPer:1` stream a new message evicts the previous one. Once that one
lies in an older block, nats-server rewrites the block without it when more than half of
the block is evicted (`removeMsgFromBlock`, `shouldCompactInline`, `compact`,
`server/filestore.go`), or removes the file when nothing in it is left (`removeMsgBlock`).
Both happen at the write. The block that holds the new message is synced at the next
`sync_interval`. A power loss in between can keep the removal and lose the replacement: the
subject has no message, although an older version had been on the disk.

**Why it matters here.** The broker's records are `MaxMsgsPer:1` subjects that are
rewritten: a session's ownership record, its QoS 1 checkpoint, its QoS 2 window, a retained
message. A session whose record is absent is refused, since going on could hand out
identifiers that the client still holds (`docs/CONFORMANCE.md`, "The QoS 2 window: what an
ordinary QoS 2 delivery promises" and "A power loss can leave an R1 batch partially
applied"). Before, a power loss was thought to take only the end of what was written.

**Witness.** nats-server v2.15.4 alone in a virtual machine on ext4 whose power is cut: one
subject written and synced, then rewritten with 20 KB, each write confirmed before the
next, until the cut 2 to 12 seconds later.

| `sync_interval` | Cuts | The subject has no message |
|---|---|---|
| Default (2 minutes) | 20 | 16 |
| `1s` | 8 | 0 |
| `always` | 20 | 0 |

20 subjects that were written once were complete each time. With a broker under QoS 2 load
at `1s`, 2 of 204 cuts left a session without its window.

**Upstream.** Not reported as far as a search shows (2027-01-01); the owner reports it.
Issue [#7564](https://github.com/nats-io/nats-server/issues/7564) is about acknowledged
writes lost before their sync, not about older, synced ones. The order is the same on
`main` at `1644187440`. It closes when a release in which the removal waits for the
replacement's sync is adopted under the ordinary reviewed-bump procedure.

**Here.** A stated residual ("Boundary ruling"). `sync_interval: always` prevents it, and
`1s` makes it rare (`docs/INSTALLATION.md`, "Prerequisites").
