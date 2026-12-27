# Working in this repository

An MQTT 3.1.1 / 5.0 broker over NATS JetStream. The protocols that carry
session, QoS 2, Will and in-flight state across brokers live in per-feature
files under `internal/mqtt/` (`qos2_move.go`, `qos2_shared_affine.go`,
`sess_incarnation.go`, `sess_teardown.go`, `unsub_drain.go`,
`inflight_register.go`, `orphan_qos2_sweep.go`).

## The docs are load-bearing

- The [roadmap](https://github.com/users/nberlee/projects/1) is a GitHub Project:
  the authoritative todo, first item first. Every item is an issue, and the issue
  carries the finding and its analysis: evidence, rejected approaches, rounds and
  dispositions. See "The roadmap" below.
- `docs/ARCHITECTURE.md` documents the mechanism. "JetStream behaviors this
  design depends on" is the section to read before anything touching streams
  or consumers.
- `docs/CONFORMANCE.md` records stated residuals. A residual documented there
  is a constraint on a fix, not a free target.
- `docs/ARCHITECTURE.md`'s "Compatibility boundary" is **normative for every
  plan**: no legacy-format or rolling-upgrade machinery across format versions, no
  residual conditioned on a rollout, and a persisted shape the current format does
  not define is **refused**, never read around; a format break ships a migration
  or a refusal, chosen for that break
  ([issue #60](https://github.com/nberlee/mqtt-nats-broker/issues/60),
  [issue #61](https://github.com/nberlee/mqtt-nats-broker/issues/61),
  [issue #62](https://github.com/nberlee/mqtt-nats-broker/issues/62)). The first
  release, v0.1.0-alpha.1, shipped on 2026-11-22, so the **alpha** phase of that
  section applies: no version compatibility is guaranteed, and each break across
  versions is decided case by case (what compatibility would cost to build against
  how destructive the break is for an operator: a refusal with recreate guidance,
  a purge, a migration); **beta** keeps the contracts and guarantees compatibility
  within them. Within one format version, which is also the broker-to-broker
  protocol's version, a mixed fleet now exists: every change that keeps the version
  owes coexistence with its predecessor, and a change an earlier broker of the same
  version would decode or decide differently bumps the version
  (`docs/ARCHITECTURE.md`, "The broker-to-broker protocol"). Across versions there
  is no mixed fleet: a broker refuses a store of another version, so reasoning
  about one costs review rounds for a population that cannot run. The contracts
  themselves (format and protocol versions, the NATS floor, configuration,
  permissions, operational interface) are in place, each with its rules in
  `docs/ARCHITECTURE.md`.

Any change to a mechanism updates `docs/ARCHITECTURE.md`; any behavior gap it
leaves updates `docs/CONFORMANCE.md`. Both in the same change, not later.

### A finding is a GitHub issue

- **A finding's record is its issue** in `nberlee/mqtt-nats-broker`: what is
  wrong, the evidence, the analysis, the review rounds and the disposition.
- **The docs keep only current statements**, each linking its issue where it
  has one: `docs/ARCHITECTURE.md` the mechanism and its rules,
  `docs/CONFORMANCE.md` a current gap stated as behavior (a residual is a
  current behavior statement, not a finding record),
  and `docs/known-upstream-issues.md` the current upstream exposure. Open work is
  never listed in the docs: it is an issue on the roadmap.
- **Which findings become issues.** A finding against the change under review
  is fixed or refuted in that change and is not filed. A finding about
  something outside the change, or a part of an item deliberately deferred,
  gets an issue: a new one, or a comment on the existing issue it extends. A gap
  accepted as a residual with nothing owed is the exception ("The roadmap").
  Filing never replaces fixing or refuting a finding against the change.
- **Posting is the owner's call.** An issue or comment in this repository is
  drafted, and posted only after the owner approves its exact text; `roadmap-next` has
  the standing exception stated under "The roadmap". A report to
  an upstream project is written by the owner; a run prepares the evidence.
- **Memory keeps working lessons**, with links. It is not where a finding is
  recorded.

### The roadmap

- **Selection.** The next item is the first one in Project order that is open, is not
  blocked by an open issue, has no open sub-issues, and is not in the area Upstream or
  Later. An item is never skipped because it looks hard.
- **Order.** Release blockers first, then correctness, data loss and security, then the
  rest. A new finding is placed by that rule.
- **A pre-existing finding met during other work** normally does not interrupt that work.
  Work still owed becomes an issue on the roadmap. A gap that is accepted, with nothing
  owed, is a stated residual in `docs/CONFORMANCE.md` and needs no issue. Loss of a Will
  or a message on a common path, data corruption and security are the exception: such a
  finding goes to the front of the roadmap. "Pre-existing" says where a finding came
  from, not that it is safe: while a dangerous mechanism is not excluded, it stays an
  open investigation and is neither accepted as a residual nor deferred to Later.
  Accepting a residual never licenses changing a test assertion.
- **A pull request closes its item**: it carries one `Closes #N` for each issue it
  completes, and the merge closes them.
- **What `roadmap-next` may do without asking**: commit, push and open a pull request on a
  branch it created, amend and force-push that branch with `--force-with-lease` while its
  pull request is open, and create, order and close roadmap issues. It never merges, tags,
  pushes to `main`, posts to an upstream project, or publishes anything about an
  exploitable security defect: that is reported to the owner in the session only. The text
  of any other comment stays the owner's call.
- The history up to v0.1.0-alpha.2 is the former
  [`docs/ROADMAP.md`](https://github.com/nberlee/mqtt-nats-broker/blob/v0.1.0-alpha.2/docs/ROADMAP.md).

### Experimental shared QoS 2

The supported boundary and the reset rule are in `docs/ARCHITECTURE.md` and
`docs/CONFORMANCE.md`. The experimental affine code is not a regression gate: a sound
supported-path fix is never rejected or enlarged because an affine test fails. An
affine-only regression is recorded on
[issue #300](https://github.com/nberlee/mqtt-nats-broker/issues/300) with the change and
the failing test, not repaired in passing.

## An upstream bug belongs upstream

Several findings are defects in `nats-server`, not in this broker. **An
upstream bug is an issue upstream, not an item we carry.** JetStream is the
data layer: a store that misreports its own contents — a corrupt record
silently skipped, a failed read answered as "no message" — is never this
broker's defect, and the broker does not compensate for it. Once the root cause
is in the dependency, this repository's deliverable is not a fix and not a
workaround:

1. **Verify it against the pinned version**, reading each function from its
   entry rather than taking a line number on report, and reproduce it with a
   real-server witness. A source-reading claim is the start of the work, not
   the end of it —
   [issue #110](https://github.com/nberlee/mqtt-nats-broker/issues/110) and
   [issue #112](https://github.com/nberlee/mqtt-nats-broker/issues/112) got
   theirs on 2026-09-21, after two runs had
   rested on source reading alone. **Where the witness lives is the plan's
   decision, not this rule's**: a defect in the dependency's
   store is a dependency-level test, and the form its maintainers can act on
   fastest may be a test written against their tree and attached to the issue,
   not one carried here.
2. **Check it is still a bug** before honoring it as a blocker: is the pin
   behind, is it corrected on the dependency's `main`, is it already filed. A
   finding that upstream has fixed is not a blocker, it is a pin bump.
3. **Prepare the upstream report**: the minimal reproduction and the source
   locations, for the owner to file. The owner writes and posts upstream
   reports; a run never posts one. Prefer a comment on an existing upstream
   issue over a duplicate.
4. **Link the upstream issue from this repository's issue** for the finding,
   set the item's area on the roadmap to Upstream, and leave it blocked on the
   correction.

**Never fork, never `replace`, and never patch around it.** The module pin is
evidence about the tested contract, and changing a client build's dependency
does not correct an independently deployed server. Where the broker must fail
closed until the correction lands, that is a stated residual in
`docs/CONFORMANCE.md` describing a gap — never a fix, and never a reason to
close the finding.

**Do not route around the blocker.** Selecting an easier item because this one
is hard leaves the defect exactly where it was and burns a run rediscovering
that it is blocked. Verifying and reporting is the available work inside an
item recorded as blocked; moving elsewhere is the user's explicit call.

## Code and tests

Name things after the protocol fact they encode, and comment the invariant
rather than the mechanics. That is the existing style; match it.

**No issue numbers in Go file names or identifiers, tests included.** A `.go`
file is named for what it contains (`outbound_companion_members_test.go`), and a
function, test, type, constant or persisted subject token for what it does
(`TestDiscardedGenerationRetiresItsPubRelConsumer`), never for the issue or work
unit that produced it (no issue number, former finding ID or unit label in the
name). A reader must be able to tell from the name alone what it is, without
first looking up what an issue was about. Renaming later is costlier than
rewording a comment, so get the name right when it is created.

Never loosen a test assertion to make a change pass. If a test fails, the
default hypothesis is that the broker is wrong. Trace the root cause in
the protocol core (`mqtt.go` and the files split from it, listed in
`internal/mqtt/doc.go`) / `shim_engine.go` rather than adjusting what the test demands.

A test that passes against deliberately broken code proves nothing. For
anything cluster- or race-shaped, name the mutations up front, apply each one,
confirm the paired test fails, and revert it. Report which mutations were run.
`mqtt_cluster_reference` passing is not evidence for a clustered claim; a test
that fails under mutation is.

## Verification

```bash
make test
make vet
make lint          # Go and Markdown; markdownlint covers **/*.md
make full-suite    # mqtt_fulltests: upstream MQTT suite + harness-based broker tests
```

For anything touching sessions, QoS 2, Wills, or cluster handoff, also:

```bash
make cluster-failover-tests
```

If the area has flaked before, `make soak` runs the paired baseline soak
against a clean tree.

## Codex reviews

Codex setup and the stop-time review gate are one-time and already done here;
do not re-run `/codex:setup` unless a call reports the CLI missing or
unauthenticated, in which case stop and ask the user to run it rather than
carrying on with reviews skipped.

The companion's install path is version-pinned, so resolve it at call time.
From the repository root:

```bash
node "$(node -e 'const p=require(process.env.HOME+"/.claude/plugins/installed_plugins.json");console.log(p.plugins["codex@openai-codex"][0].installPath)')/scripts/codex-companion.mjs" <subcommand> ...
```

`<plugin-root>` below means the path that inner `node -e` prints.

`/codex:rescue`, `/codex:review`, `/codex:adversarial-review`, `/codex:status`
and `/codex:result` are slash commands or `disable-model-invocation`; only the
user can type them. The companion script is the same runtime, and for a plan
review inside plan mode the `codex:codex-rescue` subagent is the route, because
a subagent's `Bash` call is not subject to plan mode while this thread's is.

### Retrieving a Codex result without fooling yourself

These rules are the residue of runs that reported a clean review that had never
happened. They apply to every Codex call, not just one workflow.

- **Never wait in the foreground.** `status --wait` blocks its own process for
  up to `--timeout-ms` (default 240000) while the `Bash` tool's ceiling is
  600000 ms and its default is 120 s, so a foreground wait is killed by the
  harness first. Background the launch with `Bash(run_in_background: true)` and
  read its output file when the harness re-invokes you.
- **One output file per round, never reused**, e.g.
  `<scratchpad>/codex-review-round-<N>.log`. Reading a round-1 log after
  launching round 2 is the stale-result failure, and an overwritten name makes
  the two indistinguishable.
- **`status --wait` exits 0 whether or not the job finished.** A timeout is
  reported in the payload as `waitTimedOut: true` with `job.status` still
  `queued` or `running`. Sequence follow-up commands with `;`, never `&&`, and
  never read an exit code as a verdict.
- **Terminal is not the same as reviewed.** Jobs end `completed`, `failed` or
  `cancelled` (`lib/job-control.mjs:172,262`), and any nonzero Codex exit sets
  `failed` (`lib/tracked-jobs.mjs:156`). Only `completed` produces a review; a
  cancelled or failed job's output is an error tail or a partial transcript.
- **The rendered payload is never empty, so its length proves nothing.** The
  renderer substitutes prose for a missing result: `Codex did not return a
  final message.` and `No captured result payload was stored for this job.`
  (`lib/render.mjs:314-322,390-444`), and for reviews `Codex did not return
  valid structured JSON.` / `Codex returned JSON with an unexpected review
  shape.` (`lib/render.mjs:211-240`). Any of those means no review happened.
  A properly rendered review that lists no findings is the opposite: a
  legitimate clean round.
- **Check the machine-readable field.** For a `task` job, `result <job-id>
  --json` and require `storedJob.result.rawOutput` (or
  `storedJob.result.codex.stdout`) to be a non-empty string. For a review job,
  add `--json` to the launch itself; there is no trustworthy way to name a
  review job after it finishes, so do not plan on a second `result` fetch.
- **Identify a job only from `running[]`** in `status --json`, and only when
  you need mid-flight progress. `recent[]` and `latestFinished` accumulate jobs
  of every class — the stop-time gate spawns one at each turn boundary — so a
  recency-based pick returns a previous round's job. A finished job is never in
  `running[]`, which is what makes that field the safe one.
- **`--background` is not honored for review jobs.** `handleReviewCommand`
  parses the flag and always runs `runForegroundCommand`
  (`codex-companion.mjs:729-751`), which is why the payload lands in the launch's
  own log and why its exit status is meaningful: nonzero means the review job
  failed (`codex-companion.mjs:658-668`). For `task` jobs `--background` is real
  and returns a receipt carrying the job id.
- A review whose output you never read has not reviewed anything, and neither
  has one that never ran. Silence is never agreement.

### A holistic review before any commit

Before suggesting a commit, a Codex **holistic review of the whole change**
must have been run and read — not per-file or incremental rounds, and not the
turn-boundary stop gate:

```bash
node "<plugin-root>/scripts/codex-companion.mjs" adversarial-review --scope working-tree <focus>
# or, once the work is committed:
node "<plugin-root>/scripts/codex-companion.mjs" adversarial-review --scope branch --base main <focus>
```

Focus text is positional and goes after the flags; an unrecognized `--flag` is
swallowed into the focus text rather than rejected, so keep to `--base`,
`--scope`, `--model`, `--background`, `--json`.

The review is holistic in the sense of `feedback_delete_redundant_mechanisms`:
one pass over the assembled change against a pre-enumerated scenario matrix,
with a stopping rule naming the release-blocking invariants — not another lap
of the incremental cadence that keeps finding one seam per round.

Assemble the whole change first, documentation included. The doc updates above
are part of the change, so they belong in the tree before the review, not after
it — a review that never saw the `docs/ARCHITECTURE.md` section or the residual
bullet cannot catch one that claims more than the code delivers.

**Any working-tree edit after the review invalidates it**, including a doc
touch-up, a checkbox, or a re-format, and the review is re-run before the
commit is proposed. Files outside the repository — the memory directory — do
not invalidate it.

Recollection is not evidence for that, so fingerprint the tree instead of
remembering it. Take the fingerprint **immediately before launching the
review**, and again immediately before proposing the commit:

```bash
GIT_INDEX_FILE=<scratchpad>/review-tree.idx sh -c \
  'git read-tree HEAD && git add -A && git write-tree'
```

That builds a throwaway index — the real one is untouched — and prints a tree
OID covering tracked edits, staged content, and untracked non-ignored files,
which is the same span `--scope working-tree` reviews. Write it next to the
round's log, e.g. `<scratchpad>/codex-review-round-<N>.tree`.

Identical OIDs mean the reviewed tree is the tree being committed. Different
OIDs mean it is not: re-run the verification and the review under the next
round number. Do not eyeball a `git status` and decide the delta looked
harmless — the two failure modes this catches, a forgotten doc edit and a
reformat, both look harmless. The user can waive a re-review; you cannot waive
it on their behalf, and if they do, say in the commit proposal which OID was
actually reviewed.

Every finding gets one of two outcomes before the commit is proposed: fixed, or
refuted with the code, the spec, or `docs/ARCHITECTURE.md` behind the
refutation. Nothing is dropped silently.

## Commits

`roadmap-next` commits and pushes on its own branch under the exception stated in "The
roadmap"; its pull request is the owner's review. In all other work:

Ask for approval before every commit, every time — including when the work is
finished, the suite is green and every review round is clean. Approval for one
commit does not carry to the next. Show the intended message and the file list,
and wait for an explicit yes. The same applies to `git push`, tags, and
anything else that leaves the working tree.

Commit a checkpoint before a large deletion or refactor. Untracked files have
no HEAD copy and a stray `git checkout` destroys them outright.

## Memory

Durable working lessons live in
`/home/nicob/.claude/projects/-home-nicob-repo-mqtt-nats-bridge/memory/`, with
`MEMORY.md` as the index. Several files encode invariants that reviews have
already caught being broken — generation identity over sequences, durable
arbitration over dedup windows, fence before mutation, naming over re-checking
before a late delete. Read the index before planning work in an area, and add
the item's own file when the work lands.
