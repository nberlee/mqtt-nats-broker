# Troubleshooting

Symptoms, what causes them, and what to change. Quoted text is what the broker logs or
prints, with the variable parts elided; its records are JSON on stdout
([Operations](OPERATIONS.md#logging)).

## The broker does not start

A startup failure prints `fatal: <reason>` on stderr and exits with status 1; a shutdown
signal during startup exits with status 0 ([Operations](OPERATIONS.md#exit-status)).

**A setting is refused.** The configuration is validated before anything starts, and the
reason names the setting, except where a command-line refusal cannot name a flag the
broker defines:

| Message | Cause |
|---|---|
| `invalid MQTTNB_<NAME>: ...` | an environment variable that does not parse as its setting's kind (an integer, a boolean or a duration); also fatal when the flag is given too |
| `invalid command line: <kind>`, without a flag name | an unknown flag, or an argument that is not a flag's syntax; after an upgrade, compare your flags with the former settings the release's changelog entry names, and use the replacement it gives or follow its instructions for a removal |
| `invalid command line: unexpected argument` | an argument that is not a flag, such as one after `--` or a boolean flag's value given after a space: write `-auth-passthrough=false`, not `-auth-passthrough false` |
| `invalid command line: <kind> (-<flag>)` | a value the named flag does not accept, or none where it needs one |
| `... URL #N (...) carries credentials, which would replace every auth-passthrough client's own; ...` | a NATS URL with a user or password in it; give the service identity with `-nats-user`/`-nats-pass` or `-nats-creds` |
| `nats (MQTTNB_NATS_URLS) does not apply with nats-embedded-config: ...` | `-nats` set together with the embedded topology |
| `tls-cert and tls-key must be set together`, `tls-ca requires tls-cert and tls-key` | an incomplete TLS configuration |
| `plain-port requires tls-cert and tls-key: ...` | `-plain-port` without TLS, where `-port` is already plaintext |
| `ws-host, ws-path, ws-handshake-timeout, ws-no-tls and ws-allowed-origins require ws-port` | a WebSocket setting without the WebSocket listener |
| `invalid js-domain (MQTTNB_JS_DOMAIN) ...: must be a single subject token, ...` | a JetStream domain with a dot, a wildcard or whitespace |
| `stream-replicas (MQTTNB_STREAM_REPLICAS) is required: ...` | no replica count, or one below `1`; set the JetStream cluster size, `1` for a single server |
| `invalid connect-timeout ... (must be > 0)` | the CONNECT deadline cannot be disabled |
| `invalid log level ...` | anything but `debug`, `info`, `warn`, `error` |
| `invalid MQTT configuration: ...` | an option the MQTT core refuses, such as a WebSocket path that is not an escaped absolute path |

**The TLS material is invalid.** `MQTT TLS configuration: ...` names the file and the
problem: an expired or not-yet-valid certificate, a key that does not match the
certificate, a key file without exactly one private key, or text outside the PEM blocks.
The broker never falls back to plaintext ([TLS](TLS.md)).

**NATS or JetStream is not reachable.** `connect to NATS: ...` is the dial;
`JetStream not available on service connection: ...` means the connection works but
JetStream did not answer within 5 s: JetStream is off, the account has none, or
`-js-domain` names a domain the server does not serve.

**The NATS server is unsupported.** Messages start with `unsupported NATS server:`
([details](ARCHITECTURE.md#compatibility-boundary)):

- `nats-server <version> is below this broker's floor <floor>; ...`: the server the broker
  connected to is older than the release the broker was built against. Upgrade every peer.
- `nats-server <version> has header support disabled (no_header_support); ...`: remove
  `no_header_support` from that server's configuration.
- `JetStream API level <n> (reported by the server answering $JS.API.INFO, the meta leader
  in a cluster) is below this broker's floor <m>; ...`: the meta leader runs an older
  release than the server the broker connected to. Upgrade every peer.

**The service identity cannot ask who it is.** With auth passthrough the broker starts by
asking NATS for its own identity: `MQTT auth passthrough: identifying the service
connection: ...` means the service user is missing a permission from
[Recommended NATS permissions](ARCHITECTURE.md#recommended-nats-permissions), typically
the reply subjects under `$MQTT.>`.

**The broker-owned streams do not conform.** The message starts with
`start MQTT listener:` and names the stream and the reason, for example
`replicas is 1 (want 3)`, `storage is memory (want file)` or a `max_consumers` limit. The
streams are one unit and are not repaired in place: stop every broker for the account,
delete all five streams, and start again, which discards the broker state
([Operations](OPERATIONS.md#the-five-streams)). Related refusals:

- `broker-owned streams are in another persisted format (...)`: the streams were written
  by a broker release that uses another format, named in the message. Run a release that
  reads it; deleting the streams discards all the state that release can still read
  ([Upgrades and rollbacks](OPERATIONS.md#upgrades-and-rollbacks)).
- `broker-owned streams carry no "mqtt_nats_broker_format" metadata (...)`: the streams
  were written before the format was versioned, or by something else — nats-server's own
  MQTT listener leaves such streams ([Migration](MIGRATION.md)). They cannot be read:
  with every broker stopped, delete all five.
- `this account holds N of the 5 broker-owned streams ...`: a partial set that stayed
  partial for 30 s. If another broker is starting, wait for it and restart this one;
  only with every broker stopped, delete all five.
- `this account still holds $MQTT_origin, ...`: a stream an earlier build created;
  stop every broker and delete it.
- `this account still holds $MQTT_out, ...` or `... $MQTT_qos2assign, ...`: a stream of an
  earlier persisted format, left behind when the others were recreated; stop every broker
  and delete the streams the message names, no other.

**The embedded configuration is refused.** Messages start with
`embedded NATS configuration`: a variable the configuration references is unset, or
the file enables something the embedded topology does not allow (JetStream off, no
`store_dir`, a `default_max_consumers` other than `-1`, nats-server's own MQTT listener,
leaf nodes, an unauthenticated cluster route, `log_file`, a user with an empty
password) ([details](ARCHITECTURE.md#embedded-nats)).

## A client is refused at CONNECT

The broker answers a refused CONNECT with a CONNACK, then closes the connection:

| Situation | 3.1.1 | 5.0 | Reason String |
|---|---|---|---|
| NATS refused the client's user name and password | 0x05 | 0x86 | `bad user name or password` |
| NATS refused the default credentials of a client that sent no user name | 0x05 | 0x87 | `not authorized` |
| The client's identity is one the broker will not act on (another account, malformed, expired) | 0x05 | 0x87 | `not authorized` |
| Admission could not complete: the broker's own account is not established, the client's NATS connection dropped, or the identity request went unanswered | 0x03 | 0x88 | `server unavailable` |

The log says which: `MQTT: refusing CONNECT`, with the `client_id` and the `reason`, or
`MQTT: refusing CONNECT: the service connection's account is not currently established`.
A refused password is logged only at `debug`, as `MQTT auth passthrough rejected client
...`.

- **0x03 / 0x88 for every client:** the client identities cannot publish to
  `$SYS.REQ.USER.INFO`. A publish deny on `$SYS.>` causes it, and cannot be carved back
  with an allow ([Authentication](AUTHENTICATION.md#what-every-mqtt-identity-needs)).
- **0x03 / 0x88 for some clients:** their identities belong to another NATS account,
  whose identity request goes unanswered. The broker serves one account.
- **A password without a user name** is refused: an MQTT 5.0 client gets 0x81, a 3.1.1
  client is disconnected.
- **0x05 / 0x87 with a Will:** the Will topic is in the reserved `$MQTT/` namespace.
- **No CONNACK at all:** the connection was over `-max-conns`, or it sent no CONNECT
  within `-connect-timeout`.
- **In the embedded topology with auth passthrough, a wrong password** is answered
  0x03 / 0x88 late (about 10 s with one server and default deadlines), a NATS behavior
  (`docs/known-upstream-issues.md`, INPROCESS-REFUSAL,
  [issue #201](https://github.com/nberlee/mqtt-nats-broker/issues/201)).

## A publish or subscription is refused

- **SUBACK 0x80 on a `/#` filter:** in MQTT, `sensors/#` also matches `sensors`, so the
  broker subscribes to both `sensors` and `sensors.>`. An ACL allowing only `sensors.>`
  refuses the whole filter.
- **Topics under `$MQTT/`** are the broker's own. A SUBSCRIBE is refused with 0x80
  (`cannot subscribe to internal server subject`); a PUBLISH is dropped and logged
  (`Rejecting PUBLISH to reserved internal subject ...`), answered 0x87 to an MQTT 5.0
  QoS 1 or 2 publisher.
- **An MQTT 3.1.1 publisher is disconnected** when the client's NATS identity is denied
  the publish; 3.1.1 has no way to say why.

## SUBSCRIBE fails once a stream has 1000 consumers

New subscriptions are refused, a QoS 2 subscription or a session restore fails, while
everything that already exists keeps working. The JetStream error is
`JSMaximumConsumersLimitErr` (10026). nats-server 2.15 caps each stream at 1000
consumers unless every peer sets `jetstream { limits { default_max_consumers: -1 } }`,
or the account sets `max_consumers` above the working set; the stream's own
configuration looks right either way ([Installation](INSTALLATION.md#prerequisites)).

## Nothing is acknowledged

The broker starts and accepts publishes, but no QoS 1 or 2 message is ever
acknowledged: the service identity is allowed `$JS.ACK.<stream>.>` subjects for
particular streams instead of `$JS.ACK.>`. Grant `$JS.ACK.>`
([Recommended NATS permissions](ARCHITECTURE.md#recommended-nats-permissions)).

## Clients are disconnected

- **Reason 0x8E (session taken over):** another connection with the same client
  identifier connected, on this broker or another, over TCP or WebSocket.
- **Reason 0x8B (server shutting down):** the broker is stopping.
- **Without a reason:** the client's own NATS connection dropped (each client has one
  under auth passthrough), or the client could not take a write within 10 s.
- **Publishing clients of a broker that logs** `NATS service connection refused: the server
  put it in another account or named none`: the service credential now names another NATS
  account than the one the broker started in. Put it back, or restart the broker to serve
  the new account, whose broker state is separate.

## Broker state is lost when a NATS server fails

The streams were created with one replica: `-stream-replicas` was set to `1` on a
clustered NATS ([Configuration](CONFIGURATION.md#stream-replicas)). Check with
`nats stream info '$MQTT_sess'`. Moving to three replicas means recreating the five
streams, which discards the broker state.

## After a power loss on a single server

With one stream replica and without `sync_interval: always`, a power loss or operating
system crash can keep only part of a session's last update. nats-server may log this when
it starts:

```text
Failed restoring partial batch write for stream '<account> > $MQTT_sess' at sequence ...
```

The line appears only when the stream ends inside such an update, so its absence does not
prove the store whole. What a client can meet:

- **Every CONNECT of one client ID closes without a CONNACK or is refused**, and the broker
  logs an error, for example `the generation's QoS 2 window is absent`. First try one Clean
  Start (Clean Session in 3.1.1), which discards that session.
  If that is refused too, the error says what to do:
  - `did not land within ... compositions` or `is retiring`: the lifecycle sweep may still
    repair it. Stop the client, because its CONNECTs can postpone the sweep, and leave the
    broker running. The sweep runs every 15 minutes, not at start; try again after a few
    of them. At log level `debug` a sweep that failed says
    `the lifecycle sweep did not complete`.
  - `its authority is absent`, `its record is absent`, `inventory is already sealed`, or
    `the session record moved under this connection` on every attempt with no other client
    using the ID: the broker does not repair this.

  Only when the broker does not repair it, or the sweeps passed without effect, recreate
  the five streams or restore a backup ([Operations](OPERATIONS.md#the-five-streams)).
  **Both affect every client**: recreating discards all broker state, restoring discards
  what was written since the backup. If one client ID is all that is affected, giving that
  client another ID avoids both.
- **A session resumes but gets no new QoS 1 or 2 messages**, sometimes with `withholding
  new outbound QoS 1/2 deliveries` or `unable to record the in-flight register` in the log
  and sometimes with neither. Connect that client once with Clean Start (Clean Session in
  3.1.1), which discards its session. If that is refused, the first case applies.
- **A session resumes and its connection is soon closed**, with `its owed retained replayed
  PUBLISH` ... `could not be settled` in the log. The same Clean Start ends it.
- **One message of a shared subscription reaches nobody**, and the broker logs `withholding
  source $MQTT_SHARED_...` and `settled every source up to` for it again and again. The
  store lost so much that the message has a number the group had already finished with
  ([Conformance](CONFORMANCE.md#supported-alpha-boundary-for-shared-subscriptions)). It is
  dropped when the group's last member unsubscribes or its session ends; the group then
  starts anew, without the other messages it still had waiting.

The cases are in
[Conformance](CONFORMANCE.md#a-power-loss-can-leave-an-r1-batch-partially-applied--upstream),
the setting that makes them unlikely, and the one that prevents them at a cost, in
[Installation](INSTALLATION.md#prerequisites).

## TLS

- `MQTT TLS reload refused; keeping the active configuration`: the files on disk are
  incomplete, malformed, expired, or the key does not match; the last valid material
  stays in use and the files are read again every `-tls-reload-interval`. A restart
  while the files are invalid fails.
- `MQTT TLS certificate has expired and no valid replacement is on disk`: the expired
  certificate is still served. Renew it.
- A renewal never arrives: the Secret is mounted with `subPath`
  ([TLS](TLS.md#kubernetes-secrets)).
- `TLS handshake error on ... connection: ...`: a client failed the handshake, for
  example with an untrusted or missing client certificate under mTLS, or took longer
  than 2 s.

## WebSocket

A refused upgrade is answered with an HTTP status and logged at `error` as
`... MQTT over WebSocket: websocket upgrade refused (<status>): <reason>`:

| Status | Cause |
|---|---|
| 400 | the client did not offer the `mqtt` subprotocol (`mqttv3.1` alone is refused) |
| 403 | the page's origin is not the listener's own and not in `-ws-allowed-origins`; behind a TLS-terminating ingress, list the page origins |
| 404 | the request path is not `-ws-path` |

Browsers report close code 1006 for every close the broker makes.
