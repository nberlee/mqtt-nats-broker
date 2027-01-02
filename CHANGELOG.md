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

## [Unreleased]

**Moving from 0.1.0-alpha.2 does not keep the MQTT state.**

- **Persisted format:** `7`. A broker of this release refuses a store of format 4
  (0.1.0-alpha.2) or earlier, or of format 5 or 6, which only builds of `main` wrote. An
  alpha.2 broker refuses a format-7 store. The move is offline and starts with empty
  streams. The broker now keeps **five** streams: delete `$MQTT_out` and
  `$MQTT_qos2assign` with the others. An account that still holds either is refused at
  start, with a message that names it.

### Added

- **Shared subscriptions are granted QoS 2.** The broker stores each QoS 2 delivery together
  with the choice of the member it goes to, so the message reaches exactly that member's
  session, also when the member disconnects, unsubscribes or moves to another broker. Before,
  such a subscription was granted QoS 1. A subscriber that asks for QoS 2 must now complete
  the QoS 2 exchange. In a group that mixes grants, a message published at QoS 2 can still
  reach two members (`docs/CONFORMANCE.md`, "Supported-alpha boundary for shared
  subscriptions")
  ([#313](https://github.com/nberlee/mqtt-nats-broker/issues/313)).

### Changed

- **Ordinary QoS 2 delivery is many times faster**: a stored burst of 20,000 messages
  reached one subscriber at about 30,000 messages a second on one server (43 before) and
  28,000 on three (138 before). The broker keeps one small record per session that names
  the QoS 2 deliveries in progress, instead of writing several records per message. A
  killed broker no longer leaves a message undelivered or an exchange unfinished. After a
  power loss on a single server a session's QoS 2 deliveries continue, where they often
  stopped before. A power loss can still repeat messages, with `sync_interval: always` too.
  With a longer interval it can, rarely, lose a message, or the session's record, and then
  the client is refused until it connects with Clean Start. Shared subscriptions and
  retained messages keep the previous route
  (`docs/CONFORMANCE.md`, "The QoS 2 window: what an ordinary QoS 2 delivery promises";
  [#332](https://github.com/nberlee/mqtt-nats-broker/issues/332)).
- Two QoS 2 behaviors change with it. A SUBSCRIBE to a filter that was unsubscribed
  while one of its deliveries waited for PUBCOMP is granted; before, it could be refused
  with 0x80. And a delivery the broker gave up after the client may have received it
  (its permission was withdrawn, or it exceeds the client's new Maximum Packet Size)
  keeps its place in the Receive Maximum until the client answers it or the session ends
  ([#332](https://github.com/nberlee/mqtt-nats-broker/issues/332)).
- A message published at QoS 2 and delivered to a shared subscription at QoS 0 or 1 costs
  one more stored record, which keeps two brokers from delivering it to two members. At
  QoS 0 that record is written twice before the message is sent
  ([#313](https://github.com/nberlee/mqtt-nats-broker/issues/313),
  [#314](https://github.com/nberlee/mqtt-nats-broker/issues/314)).
- A shared group's records of which member took each QoS 2 message no longer accumulate
  while the group has members: those of settled messages are removed every 15 minutes. What
  a group keeps is in `docs/CONFORMANCE.md`, "Supported-alpha boundary for shared
  subscriptions" ([#314](https://github.com/nberlee/mqtt-nats-broker/issues/314)).
- The embedded image's single-server configuration, which the chart's default install also
  runs, syncs to disk every second (`sync_interval: 1s`) instead of every 2 minutes, so a
  power loss normally costs the last second or so of acknowledged state. Nothing to do on
  an upgrade; a mounted configuration of your own keeps what it sets
  ([#299](https://github.com/nberlee/mqtt-nats-broker/issues/299)).
- The largest QoS 2 PUBLISH the broker accepts is about 30 to 110 bytes smaller, depending
  on the topic length, because it has to fit the form in which a shared subscription's
  delivery is stored
  ([#313](https://github.com/nberlee/mqtt-nats-broker/issues/313)).
- With a NATS server whose `max_payload` is below 1 MiB, the broker takes that limit as its
  own: it advertises it, and refuses a larger PUBLISH (QoS 1 and 2: reason 0x97) instead of
  accepting what it cannot store. Every NATS server must have the same `max_payload`
  ([#313](https://github.com/nberlee/mqtt-nats-broker/issues/313)).

### Removed

- The unfinished implementation of QoS 2 for shared subscriptions, which only a test build
  could switch on. A store such a test build wrote is of an earlier persisted format and is
  refused
  ([#312](https://github.com/nberlee/mqtt-nats-broker/issues/312)).

### Fixed

- **Shutdown:** an MQTT 5.0 client whose CONNACK had only just been sent could lose its
  connection without the DISCONNECT 0x8B (server shutting down) it is owed.
- **QoS 2 completion of a retained message:** when a reconnect could not read the record of
  a delivery that waited for PUBCOMP, and a later one could, the broker still did not send
  its PUBREL, and the exchange stayed open until the broker restarted or the session moved.
- **Shared QoS 1 and Message Expiry:** a shared QoS 1 message whose expiry was decided while
  it was being sent could lose its in-flight state. A message the client did not acknowledge
  was then acknowledged to the stream instead of being sent again.

### Documentation

- What a power loss can do to a session on a single server is now stated case by case: in
  the worst one a client ID is refused until the broker state is recreated or restored.
  The documentation recommends `sync_interval: 1s` for a single server you run yourself,
  and says when to choose `always` and what it costs
  ([#299](https://github.com/nberlee/mqtt-nats-broker/issues/299)). It can also take a
  record that is often rewritten whole, its older versions too, because of a nats-server
  defect ([#339](https://github.com/nberlee/mqtt-nats-broker/issues/339)).

## [0.1.0-alpha.2] - 2026-12-27

Ordinary QoS 1 delivery is one to two orders of magnitude faster, a long-lived session
no longer accumulates delivery receipts, and many races around reconnects, takeovers and
expiry are fixed. **Moving from 0.1.0-alpha.1 does not keep the MQTT state.**

- **Persisted format:** `4`. A broker of this release refuses a store of format 1
  (0.1.0-alpha.1), 2 or 3 (commit images of `main`), and an alpha.1 broker refuses a
  format-4 store. The move is offline and starts with empty streams: sessions,
  subscriptions, retained messages, queued messages and delayed Wills do not carry over,
  and a rollback to alpha.1 loses everything written since the upgrade. Follow
  `docs/OPERATIONS.md`, "Upgrades and rollbacks", and for the embedded chart
  `docs/KUBERNETES.md`, "Backups and upgrades".
- **nats-server:** requires 2.15.4 or newer on every JetStream peer; the embedded image
  runs 2.15.4. Upgrade every peer before the broker, which refuses to start against a
  server below the floor. Every peer must also allow a `max_payload` of at least 260 KiB
  (266240 bytes; nats-server's default is 1 MiB). The 2.15.3 consumer-info defect listed
  under 0.1.0-alpha.1 is fixed in 2.15.4.
- **Settings:** no broker setting is renamed or removed, and no broker default changed.
  Startup refuses some values it accepted before; see "Refused at startup". In the Helm
  chart, the bundled NATS server's image (`nats.container.image`) now defaults to
  `nats:2.15.4-alpine` instead of `synadia/nats-server:2.15.2-alpine3.22`.

### Changed

- **Ordinary QoS 1 delivery keeps its in-flight state in memory**, backed by a periodic
  checkpoint, instead of writing several records per message. In one external measurement
  a single subscriber went from about 115 to between 4,100 and 12,400 messages per second
  ([#244](https://github.com/nberlee/mqtt-nats-broker/issues/244)). Shared
  subscriptions, retained messages and QoS 2 keep the durable route and its rate. Two
  behaviors change with it: an unacknowledged ordinary QoS 1 message is sent again only
  after a reconnect, for MQTT 3.1.1 too, and after a crash or a takeover by another
  broker some messages can arrive again as new deliveries, without DUP
  (`docs/CONFORMANCE.md`).
- **A serving session's delivery receipts are reclaimed while it serves.** They used to
  wait until the session ended, about 180,000 records a day for one production
  subscriber. What can still be left is in `docs/CONFORMANCE.md`
  ([#192](https://github.com/nberlee/mqtt-nats-broker/issues/192)).
- **An auth-passthrough client's NATS publishing limit** (`max_payload`) now holds on
  every publication, the stored QoS 1/2, retained and Will routes included. One over it
  gets reason code 0x97 at MQTT 5 QoS 1/2, is discarded at MQTT 5 QoS 0 and disconnects an
  MQTT 3.1.1 client; a Will over it is never published
  ([#255](https://github.com/nberlee/mqtt-nats-broker/issues/255)).
- **`/readyz` answers `503 jetstream not answering`** while the broker's own check of
  JetStream fails (`docs/OPERATIONS.md`, "Health and readiness";
  [#188](https://github.com/nberlee/mqtt-nats-broker/issues/188)).
- A broker whose NATS credential is moved to another account while it runs no longer
  reconnects into that account: it stays disconnected (`/readyz` answers `503 nats
  disconnected`) until the credential is back, or until a restart, which serves the new
  account. Nothing written for the old account reaches the new one
  ([#87](https://github.com/nberlee/mqtt-nats-broker/issues/87)).
- A SUBSCRIBE whose filter is refused while JetStream was seen not answering closes the
  connection (MQTT 5: DISCONNECT 0x89) instead of leaving it open with a failure code in
  the SUBACK. A client should resubscribe a filter whose SUBACK never arrived
  ([#187](https://github.com/nberlee/mqtt-nats-broker/issues/187)).
- The embedded nats-server configuration is never reloaded in place: a change takes a
  restart (`docs/KUBERNETES.md`, "Backups and upgrades";
  [#196](https://github.com/nberlee/mqtt-nats-broker/issues/196)).
- Most background consumer deletes are paced, so a rolling update's cleanup causes fewer
  consumer create timeouts and takes longer
  ([#212](https://github.com/nberlee/mqtt-nats-broker/issues/212)).
- **Log records** (`docs/OPERATIONS.md`, "Logging"). Added: `JetStream readiness probe
  failed`, `JetStream readiness probe succeeded again`, `NATS client connection error` and
  `NATS service connection refused: the server put it in another account or named none`.
  Removed, because the broker no longer reaches these states: `MQTT: the service
  connection reconnected but could not be identified; no CONNECT is accepted`, `MQTT: the
  service connection dropped while it was being re-identified; the account stays unknown`
  and `MQTT: the service connection reconnected into another account; disconnecting every
  auth-passthrough client`. An alert on any of the three moves to the `NATS service
  connection refused` record.

### Refused at startup

- A NATS server whose `max_payload` is below 260 KiB. Startup checks only the server the
  broker connects to, so check every peer before upgrading (`docs/ARCHITECTURE.md`, "The
  NATS dependency contract").
- `ws://` and `wss://` URLs in `-nats` (`MQTTNB_NATS_URLS`). Use the server's `nats://` or
  `tls://` listener. MQTT over WebSocket (`-ws-port`) is unaffected.
- An argument left once the flags are parsed. `-auth-passthrough false` used to turn
  passthrough on and drop every later flag; write `-auth-passthrough=false`
  ([#200](https://github.com/nberlee/mqtt-nats-broker/issues/200)).
- In the embedded nats-server configuration, an OCSP responder override that is not an
  absolute http(s) URL with a host name, or that carries user information, a query or a
  fragment; and the single-user authorization form with only one of user and password set
  ([#196](https://github.com/nberlee/mqtt-nats-broker/issues/196)).

### Fixed

- **Auth passthrough:** the delivery routes the broker owns checked only the deny side of
  a client's subscribe permissions. They now check the allow side too, so a subscription
  wrongly granted no longer reaches a subject outside every allow entry
  (`docs/ARCHITECTURE.md`, "The identity snapshot").
- **Deliveries after a takeover or restart** are offered again at once in most cases; they
  could wait for the consumer's AckWait first
  ([#244](https://github.com/nberlee/mqtt-nats-broker/issues/244),
  [#263](https://github.com/nberlee/mqtt-nats-broker/issues/263)).
- **QoS 2 bursts:** each PUBCOMP read every PUBREL record the session had stored, so a
  burst of 2,000 messages took minutes to settle and could outlast the client's keepalive
  ([#264](https://github.com/nberlee/mqtt-nats-broker/issues/264)).
- **Stranded deliveries:** a broker killed while sending could leave up to 16 deliveries
  per subscription undelivered for the session's life
  ([#247](https://github.com/nberlee/mqtt-nats-broker/issues/247)), and a cancelled
  delivery could keep its subscription's consumer
  ([#207](https://github.com/nberlee/mqtt-nats-broker/issues/207),
  [#249](https://github.com/nberlee/mqtt-nats-broker/issues/249)).
- **Session expiry:** a stale timer could expire a session that had been resumed
  ([#222](https://github.com/nberlee/mqtt-nats-broker/issues/222)) or replace a newer
  deadline ([#231](https://github.com/nberlee/mqtt-nats-broker/issues/231)), and a refused
  CONNECT could leave an expiry to the periodic sweep
  ([#234](https://github.com/nberlee/mqtt-nats-broker/issues/234)).
- **Wills:** a disconnect whose session write was still unresolved could lose its Will
  when the session was resumed, removed or shut down
  ([#238](https://github.com/nberlee/mqtt-nats-broker/issues/238)). While the session
  stream does not answer, one unreadable due Will no longer holds up the others for a
  request timeout each.
- **CONNECT:** of two CONNECTs racing for one client ID, the later one takes the session
  over; it could be refused and its connection closed. A CONNECT or a closing session
  could also be stranded when a shared record moved under its write
  ([#186](https://github.com/nberlee/mqtt-nats-broker/issues/186)).
- **Superseded consumers:** those a rolling restart or an ended session left behind could
  stay, and keep their messages in the stream, until a much later pass or a restart
  ([#209](https://github.com/nberlee/mqtt-nats-broker/issues/209),
  [#211](https://github.com/nberlee/mqtt-nats-broker/issues/211)).

### Known issues

- With one stream replica, a power loss or operating system crash can keep only part of
  an acknowledged write, unless the server runs with `sync_interval: always`. What that
  does to a session has not been analyzed. 0.1.0-alpha.1 has the same gap
  (`docs/CONFORMANCE.md`, "A power loss can leave an R1 batch partially applied").
- With one stream replica, CONNECT can be slow, and QoS 2 and shared QoS 1 delivery are
  limited, because nats-server syncs each atomic batch under the stream's locks
  ([#183](https://github.com/nberlee/mqtt-nats-broker/issues/183)).
- A clustered broker can exit at its first startup when nats-server reports a stream it
  just created as not found. A restart recovers it once all seven streams exist; if the
  only provisioning broker exited with one to six created, the whole-bundle reset is
  needed ([#184](https://github.com/nberlee/mqtt-nats-broker/issues/184)).
- A consumer create can still time out while a large cleanup backlog drains on slow
  storage ([#212](https://github.com/nberlee/mqtt-nats-broker/issues/212)).
- A persistent session keeps about four small records per reconnect until it ends
  ([#133](https://github.com/nberlee/mqtt-nats-broker/issues/133)).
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
