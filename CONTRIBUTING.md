# Contributing

Thanks for helping build `mqtt-nats-broker`.

## Dev setup

- Go, at least the version of the `go` line in `go.mod`.
- A local NATS with JetStream for integration work:

  ```sh
  docker compose -f test/conformance/docker-compose.yml up nats
  ```

  Unit tests spin up an in-process JetStream server, so Docker is not required
  for `go test`.

## Build, test, lint

```sh
make test        # unit tests (default tree)
make vet lint    # static analysis: go vet, golangci-lint, markdownlint
make build       # host binary
```

`make lint` covers Markdown as well as Go (`make lint-go` / `make lint-md` run them
separately). `make lint-go` runs golangci-lint four times with one configuration:
production only (`--tests=false`, the only pass that reports a declaration nothing but
tests still reaches), the default tests, and both tagged builds (`mqtt_fulltests`, and
with `mqtt_experimental_shared_qos2`); each must be clean. Markdown rules live in
`.markdownlint.jsonc`; vendored third-party docs are excluded via `.markdownlintignore`,
since their style is upstream's decision. `make lint-md` needs npm: it installs the
markdownlint-cli of `.github/markdownlint/package-lock.json` beside that file and runs
that one. CI runs the same linters and configuration: it
builds the pinned golangci-lint with the module's Go and runs `make lint-go`. Build it the
same way locally (`GOTOOLCHAIN=go1.27.5 go install
github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0`): the release binaries are
built with Go 1.27.0 and cannot read the export data Go 1.27.3 and later write, so they report
every import as a typecheck error.

### Known vulnerabilities

`make vulncheck` runs the pinned `govulncheck` over the four platforms a release is built
for, and fails when the broker's code can reach a published vulnerability in a dependency
or in the standard library. CI runs it on every pull request, on `main`, and weekly on
`main`, because a vulnerability can be published without a change here: a pull request can
turn red for a reason it did not cause.

It scans with exactly the Go of `go.mod`'s `go` line. CI, the release and the images build
with that same version, and `TestEveryBuildUsesTheGoModToolchain` keeps them there. When it
is red:

- **The standard library:** raise the `go` line and the `golang` tag and digest in the
  `Dockerfile` together. Dependabot proposes only the `Dockerfile` half, which that test
  refuses alone.
- **A dependency:** move it to the fixed version. For nats-server that also moves the
  deployment floor.
- **No fixed version exists:** the job stays red. Remove the call path or the dependency.
  There is no ignore list; an exception is a reviewed change of its own, with its issue.

If the newest release has the vulnerability too, it needs a new release: the weekly scan
covers `main`, not what is already published.

A pull request also gets a dependency review: it fails when the pull request adds a
version of a Go module or npm package with a published vulnerability, of any severity and
whether or not the broker's code reaches it. It compares what the pull request changes, so
an advisory against a dependency that is already here does not turn it red. Two limits:

- It needs the repository's dependency graph switched on, and fails without it.
- It reads an action's version from a tag, and the actions here are pinned to commits, so
  it does not report a vulnerable action.

It has no ignore list either. Take a version without the vulnerability, with an `overrides`
entry in `package.json` when only an npm package in between holds it back.

### Code scanning

CodeQL scans the workflow files and the Go code on every pull request, on `main` and
weekly, with its `security-extended` queries. It reads the Go files that `go build ./...`
compiles, which is every one in the repository except the tests; shell scripts, Python and
the `Makefile` are not scanned.

The scan's own jobs fail only when the scan cannot run. What it finds is in a separate
check, `CodeQL`, which reports the alerts on lines the pull request changes and fails for
one of severity error, high or critical. The alerts of `main` are in the repository's
Security tab. Fix a finding. If it is not a defect, dismiss that alert with the reason and
the test that shows it; do not exclude the query, which would hide the next one, and do
not reshape code to get past a query.

### Workflow permissions

A workflow's `permissions` give its jobs `contents: read` and nothing else. A job that
needs more has its own `permissions` block; the block replaces the workflow's, so it
lists everything the job uses, `contents: read` for a checkout included. Add the job to
`TestWorkflowJobsHoldOnlyTheirTokenPermissions`, which holds each block to its exact
scopes. Nothing runs `release.yml` before a tag, so a scope missing there shows only as
a release that stops halfway.

### Pinned CI dependencies

CI and the release run with this repository's credentials, and a tag or a branch is
whatever its owner points it at today. So what they run is named by a commit, a digest, a
lock file or a version whose checksum is verified. `TestCIRunsOnlyPinnedThirdPartyCode`
checks the actions, the images the workflows and the `Dockerfile` name, the two
conformance suites' commits and the chart's checksum, and refuses the usual unpinned
installs (`npm install`, `npx`, `pip install`, `git clone`, `@latest`). It catches a slip,
not a command written to get past it: it matches text and does not parse shell. It does not
read the scripts and Go tests the targets run either. Both are for the review to see.

| Pin | Where | Moved by |
|---|---|---|
| Actions: commit, version in the comment | `.github/workflows/` | Dependabot |
| Go builder image: tag and digest | `Dockerfile` | Dependabot, with `go.mod` by hand (above) |
| CodeQL's tools | the commit of `github/codeql-action`, with `tools: linked` | Dependabot, with the action |
| markdownlint-cli and its packages | `.github/markdownlint/` | Dependabot |
| KaTeX, which markdownlint-cli brings in | `overrides` in `.github/markdownlint/package.json` | by hand; remove it when `micromark-extension-math` accepts 0.18.2 or later |
| BuildKit and the SBOM scanner: tag and digest | `env` of `ci.yml`, `release.yml`, `pr-images.yml` | by hand, the same in all three |
| The test registry and `htpasswd` images | `ci.yml`, job `helm-publish` | by hand |
| The NATS images the tests run | `ci.yml`, `test/conformance`, `test/imagesmoke`, `test/helmsmoke` | by hand, with the NATS floor |
| The NATS chart archive: SHA-256 | `Makefile`, `NATS_CHART_SHA256` | by hand, with `Chart.lock` |
| mqttconformance and its Rust | `Makefile` | by hand, re-running the baseline |
| The Paho suite | `test/conformance/run.sh`, `PAHO_REF` | by hand, re-running the baseline |
| Go tools, golangci-lint, kubectl | `Makefile`, `ci.yml` | by hand |

Move the ones moved by hand when preparing a release, BuildKit and the scanner first: they
make every published image. `docker buildx imagetools inspect <image>:<tag>` prints the
digest; use the index's, which covers both architectures. A pull request runs the release's
build, but not `release.yml`, `pr-images.yml` or the publishing jobs of `ci.yml`: check a
new commit of an action only they use against its tag.

Not pinned, because GitHub supplies it: the runner images (`ubuntu-latest`) with the
Docker, Buildx, npm, rustup and `gh` on them, and the Python 3 that `setup-python`
installs. `setup-buildx-action` uses the runner's Buildx and would download the latest one
only on a runner without it.

The documents `docs/WIKI.md` lists are also published as the GitHub Wiki, and
`make test` renders them: a broken link or anchor fails it, and so does Markdown outside
the subset the wiki publishes (no raw HTML, reference-style links or footnotes;
headings of plain text and code spans). `make wiki` renders a local preview. The rules
are in `docs/ARCHITECTURE.md`, "The wiki is generated from docs/".

## Code layout

```text
cmd/mqtt-nats-broker   entrypoint: config, backend connect, health, shutdown
internal/config        flags/env configuration
internal/backend       NATS/JetStream service conn + per-client auth-passthrough dial
internal/conn          (planned) TCP/TLS accept + per-connection read/write loop
internal/mqtt          MQTT protocol core (derived from NATS-server; see below)
test/conformance       compose env + conformance runner + baselines
```

## Planning and compatibility assumptions

This project is in **alpha**: its first release, v0.1.0-alpha.1, shipped on
2026-11-22. Use these defaults in design documents and implementation plans unless
a task explicitly changes them (`docs/ARCHITECTURE.md`, "Compatibility boundary"):

- No version compatibility is promised. A change that an earlier broker of the
  same persisted format would decode or decide differently bumps the format, and
  each such break ships a migration or a refusal with recreate guidance, decided
  case by case. Within one format version, a change coexists with the release
  before it.
- Do not add dual readers/writers, legacy fallbacks, or rolling-upgrade protocols
  across format versions for the internal `$MQTT_*` JetStream streams. Prefer the
  clean current schema and fail fast with an actionable instruction to recreate
  the data when the break ships a refusal.
- Support only the current JetStream behavior and APIs exercised by the latest
  `nats-server/v2` version pinned in `go.mod` and CI. Do not add compatibility
  branches for older JetStream releases.
- These rules concern broker-internal persistence and backend compatibility.
  They do **not** relax MQTT 3.1.1/5.0 wire-protocol conformance.

Call out any proposed exception explicitly, including who needs compatibility,
which released artifact or persisted format establishes the contract, and how
the compatibility path will be tested.

## The MQTT core and its upstream origin

`internal/mqtt` derives from NATS-server's MQTT implementation (`server/mqtt.go`, as
extended for MQTT 5.0); [docs/PROVENANCE.md](docs/PROVENANCE.md) records the source
revision, the license and the intentional divergence. It builds and serves in the
default tree; the behavioral shims that replace NATS-server's runtime live in
`shim_*.go` and the vendored helpers in `compat_*.go` ("The shim surface" in
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)).

- The core is `mqtt.go` plus the files split from it along this broker's
  responsibilities (protocol codec and properties, connection lifecycle,
  sessions, QoS tracking, publish, subscribe, retained messages, the JetStream
  request layer); `internal/mqtt/doc.go` lists them. The layout follows this
  broker, not upstream: maintainability takes precedence over a line-by-line
  upstream diff. Each file keeps the NATS Authors' Apache-2.0 header.
- No file is excluded from lint. A deliberately retained declaration that only
  tests reach gets a `//nolint:unused` directive stating its invariant, on its own
  line, never a path rule.

### Test suites and build tags

| Build tag | What it selects | How it runs |
|---|---|---|
| none | the default tree: transport, session, end-to-end, auth and unit tests | `make test`, CI `build-test` |
| `mqtt_fulltests` | the upstream regression suite (`mqtt_test.go`, `mqtt_v5_test.go`) and the broker's own tests that need its harness | `make full-suite`; CI `fulltests` runs it under `-race` in eight `make test-shard` jobs |
| `mqtt_fulltests mqtt_experimental_shared_qos2` | the parked shared-subscription QoS 2 suite, in place of its disabled twins | `make experimental-shared-qos2-tests`; CI on demand only (run the workflow by hand), non-gating, eight `make test-shard` jobs |
| `mqtt_cluster_reference` | upstream cluster, leafnode and internal-API tests, kept unbuilt as reference | never built |
| `mqtt_tls_reference` | upstream TLS configuration tests, kept unbuilt as reference | never built |

The upstream suite assumes the MQTT server embeds a nats-server (see
`testMQTTRunServer`). `fulltests_harness_test.go` supplies that: an embedded
nats-server provides NATS and JetStream, and upstream's assertion helpers and
`*Server` accessors are mapped onto the shim. The suite runs with no skips. Its
inherited cases were adapted where this broker deliberately differs; the
adaptations and their reasons are in [docs/PROVENANCE.md](docs/PROVENANCE.md).

A restart in that suite (`s.Shutdown()`, then `testMQTTRunServer` on the same store)
cycles the broker only: the harness keeps one embedded nats-server per store, keyed by
the store's clean path, so the restarted broker resumes against the running JetStream
state, as a broker restart in production does. Such a test is a broker-recovery test, not
a JetStream disk-recovery one.

```sh
make full-suite   # go test -tags mqtt_fulltests ./internal/mqtt/
```

The two reference tags park what cannot run against a standalone broker:

- `mqtt_cluster_reference` (`mqtt_cluster_ref_test.go`, `mqtt_v5_cluster_ref_test.go`,
  `mqtt_ex_test_test.go`, `mqtt_ex_bench_test.go`): tests that need upstream's
  clustered test harness (`createJetStreamCluster*`), config reload, leafnodes, or
  upstream's **unexported** JetStream and client APIs (`Account.lookupStream`,
  `Account.addStream`, `stream.lookupConsumer`, the internal leafnode parser), which
  are inaccessible from this package whatever the architecture; and tests whose
  defense boundary is `Options.Users[].Permissions`, which the shim does not enforce
  because authorization is delegated to NATS through auth passthrough
  (`docs/AUTHENTICATION.md`).
- `mqtt_tls_reference` (`mqtt_tls_ref_test.go`): TLS configuration tests needing
  upstream's cert fixtures (`../test/configs/certs/...`), which are not in this
  repository. TLS is covered by the native suite instead.

Coverage for the parked areas comes from tests that drive real MQTT clients against
the standalone broker over TCP and in-process JetStream, mining the same upstream
scenarios: `protocol_test.go` (MQTT 3.1.1 via paho.mqtt.golang: QoS 1 and 2,
wildcards, unsubscribe, fan-out, retained replay, the offline persistent-session
queue), `will_test.go` (ungraceful-disconnect Will), `ha_test.go` (cross-instance
session takeover), `v5_test.go`, `shared_test.go` and `expiry_test.go` (MQTT 5.0 via
paho.golang), and `shim_*_test.go` (transport, session-manager bring-up, auth
passthrough, end to end). Config-based authentication has no harness equivalent:
it would need `Options.Users` translated into embedded-server accounts plus a
per-client dialer, and the production auth-passthrough path is covered by
`shim_auth_test.go` instead.

The delayed-Will outbox, takeover arbitration and shared groups also have **real
replicated-JetStream** tests behind `mqtt_fulltests`. They launch **three embedded
nats-server processes** joined into one cluster so the streams are genuinely `R3`.
The cheap R3 smoke test (`TestMQTTWillOutboxReplicatedStream`) runs in the normal
`make full-suite`; the slow failure-injection tests self-skip unless
`MQTTNB_CLUSTER_FAILOVER_TESTS=1`:

```sh
make cluster-failover-tests   # the set CI's cluster failover job runs
```

One canary sits outside all of these, because its subject is the dependency rather
than the broker: `test/depproof/` (`make depproof`) runs `package server` fixtures
inside isolated nats-server checkouts, which needs upstream's unexported cluster
helpers and Raft internals, the same boundary that parks `mqtt_cluster_reference`.
Its broker-side counterparts are the broker sentinels it runs with
`./test/depproof/run.sh --broker`; see `test/depproof/README.md`.

### Syncing with upstream NATS

The core derives from nats-server but no longer mirrors its layout. When NATS
patches its MQTT behavior, find the changed functions in
`github.com/nats-io/nats-server/v2/server/mqtt.go` and forward-port them by symbol
into the file that now declares each one (`grep -n 'func.*<name>' internal/mqtt/*.go`).
Record the upstream commit you synced to in the PR description.

## Conformance

CI gates on three suites via `test/conformance/run.sh`
(`vibesrc/mqttconformance`, `nats-io/mqtt-test`, Eclipse Paho interop). Each suite
has a **known-failures baseline** under `test/conformance/baseline/`.

- CI fails only on **new** failures (regressions).
- A PR may **only shrink** a baseline, never grow it. If you fix a conformance
  test, remove its ID from the baseline in the same PR.

## Investigating an intermittent test failure

`make soak` runs the same gated selector against the working tree and a clean
baseline worktree, alternating the two arms, and compares failure rates:

```sh
make soak                                    # 20 runs per arm of TestQoS2Move
SOAK_RUNS=40 SOAK_RUN='TestQoS2Move' make soak
SOAK_BASE=HEAD~1 make soak                   # compare against the previous commit
SOAK_BASE_TAGS=<tag> make soak               # baseline built with other tags (before a tag rename)
```

It exists because a single red run proves nothing on its own, and the tempting
conclusion — "that one is a known flake" — is exactly the one that hides a real
regression. A failure rate is only meaningful next to the rate the *same* command
produces on a tree without the change. Two things it enforces that are easy to get
wrong by hand: the arms alternate, so a slow patch of machine time cannot land on
one of them; and every run must execute at least one test, because a gated suite
whose environment variable is missing skips everything and exits 0 — "0 failures"
would then mean "nothing ran".

Note that `git stash` does **not** isolate a baseline: untracked files stay
behind and leak into it. `make soak` uses a detached worktree instead.

## Commit / PR conventions

- Keep the default tree green: `make vet test` must pass.
- Conventional-commit style messages are appreciated (`feat:`, `fix:`, `docs:`…).
- One logical change per PR.
