---
name: nats-bump
description: Move the nats-server pin and deployment floor (and nats.go, and the Go toolchain when the new server requires it) to a new release - inventory, upstream audit, defect witnesses, docs, verification, Codex review. Use when asked to update, bump or upgrade nats-server or nats.go, or to assess whether a nats-server release can be adopted.
---

# Move nats-server (pin and floor) and nats.go

Argument: the target nats-server version, e.g. `2.15.4`. Below, `OLD` is the current pin in
`go.mod` and `NEW` the target.

The pin (what `go.mod` builds and CI tests) and the floor (what every JetStream peer must
run) move together, flat: `docs/ARCHITECTURE.md` "Compatibility boundary" allows no
version-conditional text and no mixed-version fleet. A bump is also **an assessment**: if
`NEW` breaks a contract this broker rests on, the outcome is "assessed and not adopted"
(as v2.15.3 was, `docs/ROADMAP.md` "NATS platform follow-ups"), not a workaround. CLAUDE.md
"An upstream bug belongs upstream" applies throughout.

Scope is nats-server, nats.go, and whatever `NEW`'s own `go.mod` forces (Go directive or
toolchain, shared modules such as `klauspost/compress`, `golang.org/x/*`, `jwt`, `nkeys`).
Unrelated dependency refreshes are a separate change unless the user asks.

## 1. Gate and inventory (stop on any failure)

- Clean tree, on a branch (`deps/nats-<NEW>`), HEAD recorded as the **pre-bump SHA**.
- `NEW` is a release, not an RC: `curl -s https://proxy.golang.org/github.com/nats-io/nats-server/v2/@v/list`.
  Fetch `.../@v/v<NEW>.mod`: its `go`/`toolchain` lines and required module versions are
  minimums this repo must meet. Latest nats.go: `.../nats.go/@v/list`; take the newest
  release >= what `NEW` requires.
- The release notes (`gh api repos/nats-io/nats-server/releases/tags/v<NEW> --jq .body`):
  confirm every upstream correction the roadmap item is waiting on is listed. A PR merged
  to `main` can be cherry-picked onto the release branch, so `gh api .../compare` showing
  "diverged" proves nothing either way; the notes or the release branch's log do.
- Images, by digest, **before any edit** (no digest: stop and tell the user):
  - `synadia/nats-server:<NEW>-scratch` - conformance jobs (`.github/workflows/ci.yml`),
    `test/conformance/docker-compose.yml`, `test/imagesmoke/docker_test.go`.
  - The alpine tag for the chart override: list
    `https://hub.docker.com/v2/repositories/synadia/nats-server/tags?page_size=50&name=<NEW>`;
    the alpine minor changes between releases, so take what is published.
  - `docker buildx imagetools inspect <ref>` gives the digest.
- NATS helm chart (`https://nats-io.github.io/k8s/helm/charts/index.yaml`): if its newest
  `appVersion` is still below `NEW`, the image override in `charts/mqtt-nats-broker/values.yaml`
  and `docs/deploy/nats-chart-shared-pod/values.yaml` stays and moves to `NEW`; if a chart
  at or above `NEW` exists, moving the chart dependency and dropping the override is a
  decision to put to the user.
- Write `<scratchpad>/inventory.md`: one row per module, action, `FROM`, image and chart
  touched, with current, target, and disposition (bump / keep + why).
- Locate the upstream defect witnesses named in `docs/known-upstream-issues.md` (each
  issue's section says where its witness lives). Several live outside this repository, in
  the owner's work lanes (`~/.claude/lanes/<lane>/` on the machine that ran them) or in an
  issue's comments; copy them to the scratchpad, never into the tree. A missing witness is
  reported, never silently skipped.
- **Baseline**: on the pre-bump SHA run the step 7 chain once and record every failure.
  "No new failures" in step 7 is judged against this, nothing else.

## 2. Modules and toolchain

- `go get github.com/nats-io/nats-server/v2@v<NEW> github.com/nats-io/nats.go@<latest>`,
  then `go mod tidy` and `go mod verify`. Re-read `go.mod`.
- If `NEW` requires a newer Go than `go.mod`'s `go` line, move `go.mod`, the `Dockerfile`
  builder, `ci.yml`, `release.yml` and `CONTRIBUTING.md` together. CI builds golangci-lint
  with the job's Go (`install-mode: goinstall`, `ci.yml` comment near the lint job) because
  release binaries can lag the toolchain; keep that.
- Assert the selected versions equal the inventory targets.

## 3. Pinned versions outside go.mod

Grep `OLD` (`grep -rn '<OLD with dots escaped>' --exclude-dir=.git`) and dispose of every
hit: update it, or keep it as provenance (dated history, an audit heading, a measurement
that was taken on `OLD`). The 2.15.2 bump (`git show 6548ed9 --stat`) is the reference
list. At minimum:

- `test/conformance/run.sh` `NATS_VERSION_FLOOR` default and comment; `test/conformance/nats.conf`
  floor comment; `docker-compose.yml` image.
- `ci.yml` conformance launches (digest) and their comments.
- `test/imagesmoke/docker_test.go` `natsImage`; `test/helmsmoke/cluster_test.go`
  `thirdPartyImages`.
- Chart override (`values.yaml`, its README section) and the shared-pod example.
- Code comments naming the pin (e.g. `internal/mqtt/jsa.go`, `test/depproof/`).
- Startup floor check in the broker, if the floor is encoded there (grep the old version
  in `internal/` and `cmd/`) and its tests.

## 4. Upstream contract audit (bounded, read from entry)

Diff the two module trees (`$(go env GOMODCACHE)/github.com/nats-io/nats-server/v2@v<OLD>`
and `@v<NEW>`) over non-test server files. List the changed files first, then go function
by function over this inventory, built **before** diffing:

- every row of `docs/ARCHITECTURE.md` "JetStream behaviors this design depends on" (that
  section requires re-verifying it on every bump);
- every store site the `docs/known-upstream-issues.md` rows cite;
- every `make depproof` anchor (`test/depproof/run.sh`, `test/depproof/README.md`);
- every symbol aliased in `internal/mqtt/shim_natsalias.go`. A new server-owned consumer
  metadata key fails `TestSharedGroupServerNormalization` on purpose and needs a decision.

Follow a changed function into its changed callees. Then `make depproof`; re-point an
anchor only where the diff shows the code moved. An anchor that now matches MORE often than
`run.sh` expects aborts the run: do not raise the count (`edit` replaces every match, so the
mutation would grow to code it was never meant to reach); scope it with `edit_in_funcs` to
the functions it targets, as `m-term-guard` is (v2.15.3 gave `SendSnapshot` the proposal
term guard).

Every code comment that states upstream behavior "at the pinned vOLD" is re-checked, not
renumbered: run the claim against both module versions where it is observable (a few lines
of `go run` against each pin), and rewrite the comment when the behavior moved.

**MQTT port triage.** `internal/mqtt/mqtt.go` derives from upstream `server/mqtt.go`
(`docs/PROVENANCE.md`); the transport WebSocket layer from `websocket.go`. For each
MQTT/WebSocket entry in the release notes, check whether the defect exists in our copy. An
applicable correctness defect is a **finding outside this change**: draft an issue for the
owner, do not port it here.

## 5. Upstream defect witnesses

- Re-run every located witness against `NEW`, with its control. Record command, expected
  and actual for each.
- A witness that stops reproducing closes its row only together with an identified upstream
  correction in the step 4 diff. Otherwise it is a lead to investigate.
- A correction that ships in `NEW` closes the corresponding ROADMAP item and
  `docs/known-upstream-issues.md` row, and removes any "not OLD" operator guidance
  and the CONFORMANCE residual it justified.
- Re-measure `default_max_consumers` on the `NEW` binary (`-js` alone, `nats.conf`,
  `nats-plain.conf`).

## 6. Docs (same change, before the review)

- `docs/ARCHITECTURE.md`: the floor paragraph (`The floor is **...`) plus a dated
  "Raised from OLD to NEW" paragraph; the pin paragraph under "JetStream behaviors..."
  (nats-server and nats.go versions, the pin history sentence); a new
  `#### The vOLD → vNEW audit` subsection stating **only the upstream delta** and what it
  reaches. A broker consequence is a finding (an issue), not a paragraph.
- `docs/known-upstream-issues.md`: the Pin paragraph and every row's step 5 result.
- `docs/ROADMAP.md`: tick the bump item as one line (what, date, issue), and any item the
  correction closes. CLAUDE.md: a checked item is one line.
- `docs/CONFORMANCE.md`: floor, image text, and any residual the correction removes.
- Operator docs: `README.md`, `CHANGELOG.md` (Unreleased), `docs/INSTALLATION.md`,
  `docs/MIGRATION.md`, `docs/AUTHENTICATION.md`, `docs/TROUBLESHOOTING.md`,
  `charts/mqtt-nats-broker/README.md`.
- Historical provenance stays: older audits and dated measurements are not rewritten.

## 7. Verification (serial, one `go test` at a time, never during a Codex review)

`make lint` needs `golangci-lint` at the CI-pinned version (`ci.yml`, built with the local
Go: `GOBIN=<scratchpad>/tools/bin go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@<version>`)
and `markdownlint` (`markdownlint-cli`; without npm, a wrapper running
`docker run ... node:lts npx --yes markdownlint-cli`). Put them on `PATH` for the run; a
lint that exits 127 has not linted anything.

- `make test`, `make vet`, `make lint`
- `make full-suite`
- `make cluster-failover-tests`
- `make depproof`: every row matches, every mutation kills its paired assertion
- `make backup-cli-test`
- `make image-smoke-external`, `make image-smoke-embedded`
- `make helm-check`, `make kubernetes-render`; `make helm-smoke` if Docker and kind are
  available (it pulls the chart override image)
- Conformance: `docker compose` stack on the new digest, `make conformance`, with a test
  count from each runner (a missing binary or clone failure exits 0); confirm
  `check_nats_floor` rejects `OLD` and an `NEW`-RC version string.
- Cross-compile every GOOS/GOARCH in `release.yml`.
- Hosted GitHub Actions cannot run without a push; say so.

Pass: no failure absent from the step 1 baseline. A baseline failure is reported as such,
never called green. An intermittent failure gets a paired, interleaved comparison against
the pre-bump SHA before it is classified. A new failure is presumed a broker or contract
problem (CLAUDE.md "Never loosen a test assertion").

## 8. Codex holistic review

Per CLAUDE.md "A holistic review before any commit": fingerprint the tree, run
`adversarial-review --scope working-tree --json` in the background into a per-round log,
require `completed` and a real rendered review. Focus text carries the scenario matrix:

- pin == floor == NEW everywhere a current statement names it; every `OLD` hit disposed;
- every inventory row disposed; Go directive and toolchain meet NEW's `.mod`;
- every conformance environment on one NEW digest, and `run.sh`'s floor default agrees;
- every upstream row re-disposed with witness evidence; closed rows have an identified
  correction;
- the audit subsection states only the upstream delta;
- MQTT triage recorded; applicable defects drafted as issues;
- no unexplained new test failure.

Stopping rule: a completed round with no findings against these invariants. Every finding
is
fixed or refuted with evidence. Any edit re-runs the affected verification and the next round.

## 9. Close

- Draft (do not post) any issue or upstream comment for the owner to approve.
- Show the commit message and file list and **ask for approval**. No push, no tag.
- Add a memory file for lessons from the bump that the docs do not already record.
