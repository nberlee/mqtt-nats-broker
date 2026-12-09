# Changelog

All notable changes to this project are documented in this file. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/). Before 1.0.0, alpha releases promise no
compatibility between versions and decide each break case by case; beta releases keep
the contracts and are compatible within them (`docs/ARCHITECTURE.md`, "Compatibility
boundary").

Each entry names the two facts that decide how to move to a release: the persisted format
it reads and writes, and the nats-server version the embedded image runs
(`docs/OPERATIONS.md`, "Upgrades and rollbacks"). It also names every setting renamed,
removed or given a new default, its replacement if any, and what an operator must do
(`docs/ARCHITECTURE.md`, "The configuration surface").

## [0.1.0-alpha.2] - 2026-12-09

Fixes for what the first production deployment reported, and a persisted-format break.

- **Persisted format:** `2`. A broker of this release refuses a format-1 store, and an
  alpha.1 broker refuses a format-2 store. Moving from 0.1.0-alpha.1 is a format change:
  offline, and the MQTT state does not carry over. Follow `docs/OPERATIONS.md`,
  "Upgrades and rollbacks", and for the embedded chart `docs/KUBERNETES.md`, "Backups and
  upgrades"; a rollback to alpha.1 loses everything written since the upgrade. Format 2
  files a generation's outcomes into receipt batches so they can be reclaimed while it
  serves; format-1 outcomes have no batch.
- **nats-server:** requires 2.15.2 on every JetStream peer, and not 2.15.3; the
  embedded image runs 2.15.2.
- **Settings:** none renamed or removed, and no default changed. Startup now refuses
  three configurations it accepted before; see Changed.

### Changed

- A serving generation's receipts are reclaimed while it serves, by the broker run that
  wrote them, in batches purged once nothing in them can still change; before, they
  waited for the generation to retire. What can still be left until then (a run that
  exits uncleanly, or whose graceful stop runs out of time) and what a spent receipt
  budget does to deliveries (a fresh delivery is withheld, a retained snapshot can be
  skipped) are in `docs/ARCHITECTURE.md`, "Receipt batches", and `docs/CONFORMANCE.md`
  ([#192](https://github.com/nberlee/mqtt-nats-broker/issues/192)).
- A completed exchange's action records are deleted as the generation's inventory floor
  passes it, while the generation serves, at the cost of extra JetStream requests per
  exchange
  ([#208](https://github.com/nberlee/mqtt-nats-broker/issues/208)).
- `/readyz` answers `503 jetstream not answering` while the broker's own JetStream
  observation fails: rounds of account and session-stream info, 2 s after the previous
  round ended, plus the embedded server's own health check
  (`docs/OPERATIONS.md`, "Readiness answers";
  [#188](https://github.com/nberlee/mqtt-nats-broker/issues/188)).
- A SUBSCRIBE whose filter is refused while JetStream was seen not answering closes the
  connection (MQTT 5: DISCONNECT 0x89) instead of leaving it open with SUBACK 0x80.
  "Not answering" is read account-wide, so another request timing out at the same time
  can turn a refusal JetStream decided into a disconnect; a client should resubscribe a
  filter whose SUBACK never arrived (`docs/CONFORMANCE.md`;
  [#187](https://github.com/nberlee/mqtt-nats-broker/issues/187)).
- Startup refuses an argument left once the flags are parsed, with `invalid command
  line: unexpected argument`: `-auth-passthrough false` used to turn passthrough on and
  drop every later flag. Use `-auth-passthrough=false`
  ([#200](https://github.com/nberlee/mqtt-nats-broker/issues/200)).
- The embedded nats-server configuration is never reloaded in place: nats-server's
  reload request is refused, and a change takes a restart (`docs/KUBERNETES.md`,
  "Backups and upgrades", says which changes the chart rolls and how to rotate route
  credentials). Startup also refuses an OCSP responder override that is not an absolute
  http(s) URL with a host name, or that carries user information, a query or a fragment,
  and the single-user authorization form with only one of user and password set
  ([#196](https://github.com/nberlee/mqtt-nats-broker/issues/196)).
- Most of a broker's background consumer deletes are paced, one at a time with at least
  3 s after the previous one returned (`docs/ARCHITECTURE.md`, "Background consumer
  deletes are paced", lists which are and which are not). In the production trial a
  retirement backlog during a rolling update caused one consumer create timeout instead
  of many, and drained more slowly
  ([#212](https://github.com/nberlee/mqtt-nats-broker/issues/212)).
- A per-client NATS connection's asynchronous errors are logged as JSON records (a
  permission violation at DEBUG, anything else as the WARN `NATS client connection
  error`), and log texts no longer name the placeholder account `$G`
  ([#191](https://github.com/nberlee/mqtt-nats-broker/issues/191)).
- Warn diagnostics report what a stalled retirement and a session disposal observed
  (issues [#211](https://github.com/nberlee/mqtt-nats-broker/issues/211) and
  [#190](https://github.com/nberlee/mqtt-nats-broker/issues/190)).

### Fixed

- Under auth passthrough, the broker-owned delivery routes checked only the deny side of
  the CONNECT-time subscribe permissions; they now also check the allow side, so a
  subscription wrongly granted no longer reaches a subject outside every allow entry,
  and a permission subject token is a wildcard only when it is a whole `*` or `>`.
  Retained copies keep their own rules. Which side each route checks, and how, is in
  `docs/ARCHITECTURE.md`, "The identity snapshot".
- Under auth passthrough, the broker reads the per-client connection's last error from
  before it sends a SUB, so a denial NATS reports before the subscribe call returns is
  seen; another asynchronous error can still overwrite it (`docs/CONFORMANCE.md`). A
  QoS 0 delivery already dispatched for a SUB the broker then refused is dropped instead
  of dereferencing a missing subscription. A denied `$SYS.REQ.USER.INFO` request can end
  the identity wait at once instead of after 2 s, when the broker confirms a denial that
  names that subject; under an account mapping that rewrites it, or when the
  confirmation fails, the 2 s wait remains
  ([#191](https://github.com/nberlee/mqtt-nats-broker/issues/191)).
- A session ended by a stopping broker and reopened on another left its earlier
  generation's consumers until the periodic pass reached them; the reopening now
  requests their recovery at once
  ([#209](https://github.com/nberlee/mqtt-nats-broker/issues/209)).
- A closing session or a CONNECT could be stranded when a shared directory or registry
  shard moved under its write; the write is now recomposed
  ([#186](https://github.com/nberlee/mqtt-nats-broker/issues/186)).
- A write refused at the boundary for a ledger that moved inside it could reorder or
  shorten a delivery's admission
  ([#189](https://github.com/nberlee/mqtt-nats-broker/issues/189)).

- nkeys 0.4.18: a curve key that does not decode to 35 bytes is rejected (the embedded
  server's encrypted auth callout), and an Ed25519 key is derived directly from its
  seed (`-nats-creds` signing, which no longer depends on a custom randomness reader,
  so it works under Go's FIPS-only mode).

### Known issues

- A reconnecting client's CONNECT can exceed 300 ms on a slow store, because R1
  atomic batches are synced under the stream's locks in nats-server
  ([#183](https://github.com/nberlee/mqtt-nats-broker/issues/183)).
- A clustered broker can exit at startup when nats-server reports a stream it just
  created as not found. A supervisor restart recovers it once all seven streams exist;
  if the only provisioning broker exited with one to six created, every restart refuses
  the partial bundle and the whole-bundle reset is needed
  ([#184](https://github.com/nberlee/mqtt-nats-broker/issues/184)).
- nats-server 2.15.3 can report a recovering consumer as not found, and the broker
  then replaces that client's durable; stay on 2.15.2
  (`docs/known-upstream-issues.md`, CONSUMERINFO-NONODE-NOTFOUND).
- A consumer create can still time out while a large retirement backlog drains on slow
  storage, and an orphan only the sweep removes can wait without bound behind a paced
  delete that keeps failing
  ([#212](https://github.com/nberlee/mqtt-nats-broker/issues/212)).
- A delivery cancelled by a QoS downgrade while its admission write was in flight can
  keep the subscription's source consumer; how long is not established
  ([#207](https://github.com/nberlee/mqtt-nats-broker/issues/207)).
- Under investigation: sessions disposed with 0x89 "could not be shown to be owned by
  anyone" after a broker's route returned
  ([#190](https://github.com/nberlee/mqtt-nats-broker/issues/190)), and one
  generation's consumers left unbound with live name ownership for about 32 h, gone
  after a restart ([#211](https://github.com/nberlee/mqtt-nats-broker/issues/211)).
- A shared subscription requesting QoS 2 is granted QoS 1.

Every behavior gap is stated in `docs/CONFORMANCE.md`.

## [0.1.0-alpha.1] - 2026-11-22

The first published release.

- **Persisted format:** `1` (`mqtt_nats_broker_format` on every broker-owned stream).
- **nats-server:** requires 2.15.2 on every JetStream peer, and not 2.15.3; the
  embedded image runs 2.15.2.

### Added

- An MQTT 3.1.1 and 5.0 broker whose sessions, subscriptions, retained messages,
  delayed Wills and QoS 1/2 exchanges live in seven replicated JetStream streams;
  broker instances are stateless and scale horizontally, and a client reconnecting to
  another instance takes its session over.
- QoS 0, 1 and 2; retained messages; persistent sessions; Will and Will Delay; MQTT 5
  message and session expiry, reason codes and properties; shared subscriptions at
  QoS 0 and 1.
- TLS and mTLS with certificate rollover without a restart, plaintext beside TLS, and
  MQTT over WebSocket and secure WebSocket.
- Authentication passed through to NATS: each client is held to its own NATS identity's
  publish and subscribe permissions, read at CONNECT.
- Two container images, multi-arch and `FROM scratch`: the broker in front of a NATS
  you run, and the broker with JetStream embedded (`-embedded`).
- A Helm chart for the embedded and the external topology, example Kubernetes
  manifests, and values that run the broker in the official NATS chart's pods.
- `/healthz` and `/readyz`, a drain on SIGTERM, structured logs, and documented backup,
  restore, upgrade and rollback procedures.

### Known issues

- A reconnecting client's CONNECT can exceed 300 ms on a slow store, because R1
  atomic batches are synced under the stream's locks in nats-server
  ([#183](https://github.com/nberlee/mqtt-nats-broker/issues/183)).
- A clustered broker can exit at startup when nats-server reports a stream it just
  created as not found; a supervisor restart recovers it
  ([#184](https://github.com/nberlee/mqtt-nats-broker/issues/184)).
- nats-server 2.15.3 can report a recovering consumer as not found, and the broker
  then replaces that client's durable; stay on 2.15.2
  (`docs/known-upstream-issues.md`, CONSUMERINFO-NONODE-NOTFOUND).
- A shared subscription requesting QoS 2 is granted QoS 1.

Every behavior gap is stated in `docs/CONFORMANCE.md`.

[0.1.0-alpha.2]: https://github.com/nberlee/mqtt-nats-broker/releases/tag/v0.1.0-alpha.2
[0.1.0-alpha.1]: https://github.com/nberlee/mqtt-nats-broker/releases/tag/v0.1.0-alpha.1
