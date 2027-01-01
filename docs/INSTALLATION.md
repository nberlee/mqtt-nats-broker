# Installation

The broker runs in front of a NATS/JetStream deployment it does not run (the external
topology), or with its own JetStream server in-process (the embedded topology). Every
setting is in [Configuration](CONFIGURATION.md).

## Prerequisites

**nats-server 2.15.4 or newer, on every JetStream peer.** Earlier releases are
unsupported: not degraded, not fallback-handled. The broker's durability guarantees rest
on specific JetStream behaviors (per-subject CAS, interest retention, deduplication,
per-message TTL, double ack); those are asserted against the supported line, and the
streams' prerequisites are validated at startup rather than worked around. The broker
refuses to start when the NATS server it connects to is older, or when the server answering
JetStream (the meta leader in a cluster) reports a JetStream API level below 5; it cannot
see the other peers, so the version on every peer stays the operator's prerequisite, and a
mixed-version cluster is unsupported. `go.mod` pins the exact version tested; "JetStream
behaviors this design depends on" in [Architecture](ARCHITECTURE.md) lists what a
version bump has to re-verify.

**Header support.** Do not set `no_header_support` on any peer; the broker refuses a
connected server that has it.

**One server option.** Configure `jetstream { limits { default_max_consumers: -1 } }` on
every peer, or give the account tier an explicit positive `max_consumers` above your
working set. From 2.15.0 the server otherwise caps each stream at 1000 consumers, and
asking for unlimited arms that cap rather than opting out of it. The broker cannot detect
the setting and cannot refuse early
([issue #97](https://github.com/nberlee/mqtt-nats-broker/issues/97)); the symptom is in
[Troubleshooting](TROUBLESHOOTING.md#subscribe-fails-once-a-stream-has-1000-consumers).
The embedded topology sets it for you.

**Disk sync on a single server.** With one stream replica, set
`jetstream { sync_interval: 1s }`. By default nats-server syncs a stream's file to disk
every 2 minutes, so a power loss or operating system crash can drop messages and session
state the broker already acknowledged, and can keep part of a session's update. In the
worst case that client ID is refused until all broker state is recreated or restored from
a backup
([Conformance](CONFORMANCE.md#a-power-loss-can-leave-an-r1-batch-partially-applied--upstream)).
With `1s` the same can still happen, but normally only to the last second or so of writes.
That is no upper limit: the next sync is timed from the end of the previous one, so a slow
or stalled disk leaves more unsynced. Rarely a record that is often rewritten is lost
whole, its older versions too
([issue #339](https://github.com/nberlee/mqtt-nats-broker/issues/339)); a client whose
session it belongs to is refused then
([Troubleshooting](TROUBLESHOOTING.md#after-a-power-loss-on-a-single-server)). The setting
cost no measurable publishing throughput in one
run. A crash of the NATS server or the broker alone loses nothing this way.

Set `sync_interval: always` instead only where acknowledged state must survive a power
loss, and accept what it costs. Every write then waits for the disk, on every stream of
the server, other applications' included. In the same run, on a slow disk, QoS 1
publishing fell from 1,820 to 221 messages per second with one publisher and from 12,570
to 207 with eight; measure it on your own. It also gives up the open nats-server fix for
slow CONNECT, QoS 2 and shared-subscription delivery with one replica, which helps only
without `always`
([Conformance](CONFORMANCE.md#connect-latency-on-an-r1-file-backed-session-stream--upstream-defect)).

With three replicas, keep the default if the NATS servers cannot lose power together: a
server that loses its last writes gets them back from the others. If they can, consider
`1s`, because the replication log is synced at the same interval and a majority that fails
at once can lose acknowledged state. Neither case was measured.

The embedded image's own single-server configuration sets `1s`; the example for a cluster
of broker pods leaves the default. To change either, mount your own
([below](#the-container-images)).

**NATS permissions.** Every identity an MQTT client authenticates as is denied `$MQTT.>`
and the JetStream API and allowed to ask who it is
([Authentication and authorization](AUTHENTICATION.md#what-every-mqtt-identity-needs));
the broker's own service identity needs the grants in
[Recommended NATS permissions](ARCHITECTURE.md#recommended-nats-permissions).

**Stream replication.** `-stream-replicas` is required: set it to the JetStream cluster
size for HA, `1` for a single server ([Configuration](CONFIGURATION.md#stream-replicas)).

## Run it locally

A broker and a NATS server, from the repository:

```sh
docker compose -f test/conformance/docker-compose.yml up --build
```

## The binary

A release publishes binaries for Linux and macOS on amd64 and arm64
([verify them](#verify-a-release)). From source:

```sh
go build ./cmd/mqtt-nats-broker
./mqtt-nats-broker -nats nats://nats-1:4222,nats://nats-2:4222 -stream-replicas 3 -port 1883
```

`-stream-replicas` is the JetStream cluster size, `3` here; use `1` against a single
server.

The NATS URLs carry no credentials (they are refused); the service identity is given
with `-nats-user`/`-nats-pass` or `-nats-creds`.

## The container images

Both images are multi-arch (amd64 and arm64), `FROM scratch` (the binary and the system
CA bundle only), run as the numeric user `65532:65532`, and support a read-only root
filesystem. Each release is tagged with its version (`0.1.0-alpha.2`, the embedded image
`0.1.0-alpha.2-embedded`); `latest` and `latest-embedded` name the newest release that is
not a pre-release, so an alpha is pulled by its version.

The external-NATS image:

```sh
docker run --rm --read-only --cap-drop ALL -p 1883:1883 -p 8080:8080 \
  -e MQTTNB_NATS_URLS=nats://nats:4222 -e MQTTNB_STREAM_REPLICAS=3 \
  ghcr.io/nberlee/mqtt-nats-broker:0.1.0-alpha.2
```

`MQTTNB_STREAM_REPLICAS` is the JetStream cluster size, as for the binary.

A `tls://` NATS URL is verified against the image's CA bundle. For a NATS server under a
private CA, mount the CA and name it with `SSL_CERT_FILE` (for example
`-e SSL_CERT_FILE=/etc/nats-ca/ca.crt`). The image sets no `HOME`, so `-nats-creds` takes
an absolute path. Log timestamps are UTC because the image has no time zone data
([details](ARCHITECTURE.md#the-runtime-image)).

The embedded-NATS image (tags suffixed `-embedded`) runs its own JetStream in-process, so
no NATS deployment is needed. Its baked configuration takes the credentials from four
variables and refuses to start without them; MQTT clients without credentials connect
as the default user, which is kept out of the broker's reserved namespace and the
JetStream API:

```sh
docker run --rm --read-only --cap-drop ALL -p 1883:1883 -p 8080:8080 \
  -v mqtt-data:/data -e MQTTNB_STREAM_REPLICAS=1 \
  -e MQTTNB_NATS_USER=service -e MQTTNB_NATS_PASS=change-me \
  -e MQTTNB_DEFAULT_USER=mqtt -e MQTTNB_DEFAULT_PASS=change-me-too \
  ghcr.io/nberlee/mqtt-nats-broker:0.1.0-alpha.2-embedded
```

The four values are variables in that configuration, so each must parse as a string
identical to itself ([the rule](AUTHENTICATION.md#credentials-in-nats-configuration-variables)).
The image sets no stream replica count: `1` above is the one server its baked
configuration runs, and a mounted cluster configuration takes the cluster size.

Mount your own nats-server configuration and point `MQTTNB_NATS_EMBEDDED_CONFIG` at it
for other accounts, TLS, or a cluster of broker pods (`embedded/nats-cluster.conf` is
an example) ([details](ARCHITECTURE.md#embedded-nats)).

### Commit images

Every commit on `main` whose CI passes is also published, both images, multi-arch, with
unsigned provenance and an SBOM: `sha-<short commit>` for that commit, the embedded
image suffixed as before (`sha-<short commit>-embedded`). `main` and `main-embedded`
move to the head of `main` once that commit's images are published, so a head whose CI
went red leaves them on an earlier commit. These are builds of an unreleased tree with
no compatibility promise; a commit whose CI went red publishes nothing. `latest` and the
version tags are only ever releases.

A pull request's images (`pr-<number>`, `pr-<number>-<short commit>`, and their
`-embedded` variants) are built from the pull request's head only once its CI has passed
and the repository owner has approved the build, and only while the pull request is still
open at that commit. A pull request's CI runs its own workflow files and tests it merged
with its base, so the owner's approval is the gate; the build stops if the approval
environment is missing or does not require the owner's review.

## Verify a release

Every release after v0.1.0-alpha.2 has signed build provenance for its binaries and their
checksum files, both images and the Helm chart: a GitHub artifact attestation, which the
[GitHub CLI](https://cli.github.com/) checks once you are logged in (`gh auth login`). In
these commands `<version>` has no leading `v`:

```sh
verify() {
  gh attestation verify "$1" --repo nberlee/mqtt-nats-broker \
    --signer-workflow nberlee/mqtt-nats-broker/.github/workflows/release.yml \
    --source-ref "refs/tags/v<version>" --deny-self-hosted-runners
}
verify mqtt-nats-broker_v<version>_linux_amd64
verify oci://ghcr.io/nberlee/mqtt-nats-broker:<version>
verify oci://ghcr.io/nberlee/mqtt-nats-broker:<version>-embedded
verify oci://ghcr.io/nberlee/charts/mqtt-nats-broker:<version>
```

A command that succeeds says that this repository's release workflow, run for that tag on
a GitHub-hosted runner, signed exactly those bytes. It fails for a changed file, for an
artifact of another tag or workflow, and for one that was never signed: v0.1.0-alpha.1,
v0.1.0-alpha.2, [commit images](#commit-images) and pull-request images are not.

For an image or the chart, the command checks what the tag names at that moment. To run
what you verified, deploy it by digest: verify `oci://<repository>@sha256:<digest>` with
the digest from the release page. That is the digest of the multi-arch image, not of one
platform's.

## Kubernetes

A Helm chart, example manifests, and values that run the broker inside the official
NATS chart's pods: see [Kubernetes](KUBERNETES.md).

## Migrating

From nats-server's own MQTT listener: see [Migration](MIGRATION.md).
