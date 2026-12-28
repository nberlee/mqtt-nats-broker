---
name: roadmap-next
description: Take the next item from the GitHub roadmap (the Project "mqtt-nats-broker roadmap") and carry it to a pull request with green CI, without asking the user anything; the pull request is the owner's review. Questions are settled by the advisor and a Codex consult. Use when the user asks for the next roadmap item, the next release blocker, "what's next", or says to continue the roadmap.
---

# Next roadmap item

One item from the [roadmap](https://github.com/users/nberlee/projects/1), planned, built,
reviewed by Codex and delivered as a pull request whose CI is green.

`CLAUDE.md` carries the rules this file does not repeat: the docs map, "The roadmap" (selection,
order, and what this skill may do without asking), the test and mutation policy, how to run Codex
and tell a real result from a stand-in, the holistic review and its tree fingerprint. Read it
first.

## What this skill may do

The owner's standing permission covers exactly this, on a branch the run created: commit, push,
open the pull request, and amend and force-push that branch while its pull request is open. It
also covers creating, ordering and closing roadmap issues.

It never covers a push to `main`, a merge, a tag, a post to an upstream project, or the text of a
comment on an issue (draft it, show it in the final report). **An exploitable security defect is
never published**, not in an issue, commit, pull request or branch name: finish or park the work
locally and report it in the session only.

Ask the user nothing. What would be a question goes through the consult protocol.

## The consult protocol

Two triggers: a real fork (scope, design, a decision item, a deferral), and being stuck (the same
error recurring, a review loop not converging, a suite red after an honest root-cause attempt).
Routine calls are yours.

1. Call `advisor()`. Its answer is a position, not the verdict.
2. Put the question to Codex, with the options, their costs, what each does to the owner's work
   (Phase 2), the advisor's position and where you disagree:

   ```bash
   /usr/local/bin/codex-companion task --background --model gpt-6-astra \
     "Review only, do not edit any file. Do NOT run tests. <question>. Decide which course to take and say why." \
     > <lane>/codex-consult-<N>.launch.log 2>&1
   ```

   "Review only, do not edit any file" is required: without it the runtime may write to the tree.
3. Retrieve it as `CLAUDE.md` describes: a background `status <job-id> --wait`, then `result
   <job-id> --json`; it counts only when `completed` with a non-empty `rawOutput`.
4. **Codex decides.** With primary-source evidence against its verdict (code, spec,
   `docs/ARCHITECTURE.md`), put the evidence to it in one more consult and take what comes back.
   **It cannot decide against the owner's work.** An option that weakens or cancels that work is
   not available to it or to you, however good its other arguments: take a compatible one. If
   none exists, change nothing on that point, state the trade-off without a recommendation, and
   leave the choice to the owner in the report.
5. Append the question, options, both answers, the course and its cost to `<lane>/DECISIONS.md`.

## Phase 1: select and claim

```bash
python3 .claude/skills/roadmap-next/roadmap.py next
```

It needs `api.github.com`. It prints the item and why earlier ones were passed over. Never pass
over an item yourself because it looks hard. If the user named an item, take that one.

- Claim it: `mkdir ~/.claude/lanes/issue-<N>`. The `mkdir` is the claim. If it exists, read its
  `RUN.md`: resume a stopped run whose premise still holds; leave one that is in flight and take
  the next candidate.
- Write `RUN.md` at once: start time, the `HEAD` planned against, the item and why. The lane also
  holds `plan.md`, `DECISIONS.md`, `review-ledger.md` and every Codex log and tree OID. It is
  outside the repository so that it cannot change the reviewed tree.
- `roadmap.py start <N>`, and state the item in one line.
- Fetch, and create a branch from `origin/main` named for what the change does, without an issue
  number. The user's uncommitted work is not yours: if the tree is not clean, stop and say so.
- A decision item ("Decide ...") delivers a decision with its evidence, recorded in the docs, made
  through the consult protocol. If its outcome is new work, create those issues, and block or
  order them.

## Phase 2: research

Read, not grep, in this order: the issue with its comments and every issue it names; the
`docs/ARCHITECTURE.md` sections it touches, plus "JetStream behaviors this design depends on" for
anything touching JetStream; the residuals in `docs/CONFORMANCE.md`; the memory index and the
files that match; the implementation, each function from its entry; the MQTT specification, NATS
documentation and upstream source where the item depends on them. Check `git log` for work already
done. An issue's text can be older than the code: verify its premise at `HEAD` first, and if the
finding no longer exists, prove that and close it instead of building.

Then list **the owner's work the item touches**: their open upstream pull requests, the matching
rows of `docs/known-upstream-issues.md`, and their recent decisions in the memory index. Read
what each one is for, not only its title.

```bash
gh search prs --author=@me --state=open --owner=nats-io
```

## Phase 3: plan

Write `<lane>/plan.md` and keep it current. It states:

- the finding as observable behavior, and why the obvious fix is wrong when it is;
- the owner's work it touches, and for each option whether it helps, weakens or cancels that work;
- the design: files, subjects, streams, and the order of the mutations;
- for a setting the docs will recommend: whether the configurations this project ships set it too,
  and if not, why not;
- races between brokers, what a crash between each pair of steps leaves, and what cleans it up;
- compatibility, against the boundary `CLAUDE.md` makes normative: within one format version the
  change coexists with the previous release or bumps the version; nothing is conditioned on a
  rollout, and an unsupported stored shape is refused;
- the tests, and for cluster or race claims the mutations that must each fail one;
- the docs to update.

Then have Codex review the plan (the consult launch, with the plan's absolute path), asking it to
challenge races, crash windows, arbitration versus deduplication, forbidden compatibility
machinery, and whether each mutation would really fail its test. Fold each finding into the plan
or refute it with evidence. Repeat until a completed round has nothing to fix. A small change with
no protocol, concurrency or stored-state effect (CI, docs, tooling) needs one round.

## Review loops have to converge

Append a row to `review-ledger.md` as each round is read: round, phase, verdict, findings, each
classed new, repeat or caused-by-last-fix, and what changed. From round 4, write "converging" or
"not converging" before launching the next. Not converging is: three rounds in one subsystem with
one seam each, findings mostly caused by the last fix, a count that does not fall over three
rounds, or a diff growing faster than findings close.

Then run the consult protocol with concrete moves. Prefer deleting the redundant mechanism over
patching the seam. A split or a deferral costs a second round of everything and an intermediate
state to document, so put that cost in the prompt.

## Phase 4: implement

Follow the plan and the code and test rules in `CLAUDE.md`. The docs are part of the change and
land now, not at the end. Fix small findings in the same branch. A larger one outside the change
is handled by `CLAUDE.md`'s rule for pre-existing findings: an accepted gap is a stated residual,
and work still owed becomes a roadmap issue, placed by the ordering rule:

```bash
gh issue create ... --label finding
python3 .claude/skills/roadmap-next/roadmap.py add <N> "<Area>" [<after>]
```

## Phase 5: verify locally

CI runs the full suites, so **the last full local run is skipped**. Before the push, run what CI
cannot tell you quickly or at all:

- build, `go vet` for the default and tagged builds, `gofmt`, `make lint-md`, and golangci-lint one
  pass at a time with `GOMEMLIMIT` set (a bare `make lint` has run out of memory here);
- every test the change adds or touches, and the tests of the functions it changes, by name, with
  `-race`, repeated when they are timing-sensitive;
- the plan's mutations, each shown to fail its test, through `-overlay` so the tree stays as it is;
- for sessions, QoS 2, Wills or takeover: the matching tests of `make cluster-failover-tests`.

One `go test` at a time, and none while a Codex review runs. A docs-only change needs only
`make lint-md`.

## Phase 6: Codex reviews the change

The holistic review of `CLAUDE.md`, on the assembled change with its docs. Fingerprint the tree,
then run it in the background, outside the sandbox, one log per round:

```bash
/usr/local/bin/codex-companion adversarial-review --scope working-tree --model gpt-6-astra --json \
  "Do NOT run tests. <item>. The plan is <lane>/plan.md; review the change against it. <scenario matrix and release-blocking invariants>" \
  > <lane>/codex-review-round-<N>.log 2>&1
```

Fix or refute every finding, repeat Phase 5 for what you touched, and review again. Edit nothing
while a round reads the tree. Continue until a completed round leaves nothing to fix.

## Phase 7: pull request

1. The fingerprint now equals the last round's OID. If not, back to Phase 5.
2. Stage the change's files by name, never `git add -A`. Commit in the repository's style: a
   subject naming the behavior, and a body with the root cause and the fix.
3. `git diff --stat HEAD^{tree} <reviewed-OID>` is empty.
4. Push, then `gh pr create --base main`. Pushing and signing need to run outside the sandbox.

The description says what changed and why, with one `Closes #N` for each issue the merge
completes; every entry of `DECISIONS.md` with its biggest cost, a conflict with the owner's work
first; the number of review rounds and the reviewed OID; what was verified locally, which
mutations ran, and that the full suites are left to CI. No drafts in it.

## Phase 8: watch CI and fix it

The run is not finished until CI is green on the pull request's last commit. Watch in the
background (`gh pr checks <PR> --watch --interval 60`); do not poll in the foreground. As soon as
one job fails, read its log while the others continue.

**Whose failure is it?** Read the failing test and the code it reaches. It is this change's until
shown otherwise: the evidence that it is not is the same failure on `main` or before the change, or
a traced cause the change does not touch. "Flaky" is not a cause.

- **This change's fault:** fix the root cause, never the assertion. Amend it into the commit it
  belongs to and force-push.
- **Unrelated:** fix it as a separate commit in the same pull request, naming the cause, and list
  it in the description.
- **No test verdict at all** (a lost runner, a registry or network error): rerun that job once and
  say so in the report. A second failure is a cause to find. A rerun is never the answer to a
  failed test.

Every fix is reviewed before it is committed or amended, as the first commit was:

1. Leave the fix uncommitted, run Phase 5 for what it touches, and fingerprint the tree.
2. Run a new Codex round with `--scope working-tree`, and say in its focus text that the change
   under review is `git diff origin/main` - the branch's commits together with the pending fix.
3. When a completed round leaves nothing to fix and the fingerprint still matches, commit or amend,
   and check that `git diff --stat HEAD^{tree} <reviewed-OID>` is empty.

Before each push, check that the pull request is still open and that nobody else pushed:

```bash
gh pr view <PR> --json state,headRefOid
git push --force-with-lease=<branch>:<the head you last pushed> origin <branch>
```

If the pull request was merged or closed, or its head is not yours, stop and report. If the same
job is red after two real fixes, run the consult protocol.

## Phase 9: close out

- Update `RUN.md` with how it ended, and the item's memory file with its lesson and what a later
  change must not break.
- Report briefly, in this order: the pull request and CI's result; what was decided on the owner's
  behalf, each with its biggest cost and a conflict with the owner's work first; issues created;
  anything still open; every drafted comment in full. A cost that is in `DECISIONS.md` and not in
  the report is a decision the owner has not seen. Stop there. The owner merges.

## Hard stops

Stop with a written account, without asking, when:

- the Codex CLI is missing or not signed in (the user runs `/codex:setup`);
- two launches in a row for one round return nothing or fail;
- a verdict would cross a `CLAUDE.md` rule: loosening an assertion, forbidden compatibility
  machinery, committing an unreviewed tree, patching around an upstream defect. Refuse it and name
  the rule;
- work is still stuck after the course a consult gave;
- the finding is an exploitable security defect whose fix would disclose it.
