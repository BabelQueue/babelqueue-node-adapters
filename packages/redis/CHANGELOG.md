# Changelog

All notable changes to `@babelqueue/redis` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this package adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
The envelope wire format is versioned separately by `meta.schema_version`
(currently **1**) — see the contract at [babelqueue.com](https://babelqueue.com).

## [Unreleased]

## [1.9.2] - 2026-12-29

PATCH. No source, public API or wire change; the envelope stays at `schema_version: 1`.

### Changed

- Metadata only: the package description, keywords and the README introduction use the canonical BabelQueue wording.

## [1.9.1] - 2026-12-09

### Fixed
- **Zset layout: a poison head no longer leaves a stray `:notify` wake-up token behind.** The reserve script `LPOP`ped
  `<queue>:notify` only for a body it could decode and re-encode; a poison body (not JSON, `attempts` missing or not a
  number, or a body that decodes but cannot be re-encoded) was moved to `:reserved` without consuming its token, so the
  list kept a token for a head that no longer existed and a blocking consumer woke up for nothing. The poison branch now
  pops the token exactly like the decodable one (broker-bindings section 1.1, ADR-0033 A1). No wire or envelope change
  (`schema_version` stays 1).

### Changed
- Vendored conformance bumped to 1.14.0: the runner implements the new `retry` op and the `processing_json`, `ready_json`
  and deadline `raw_json` expectations. `redis_layout.legacy_retry_delay` (12 cases) passes unchanged, and the 14
  `pcall_poison` cases now also assert `notify: 0`. Until the conformance 1.14.0 release is tagged, CI's `fetch.sh --check`
  for this package cannot download its asset.

## [1.9.0] - 2026-12-05

Requires `@babelqueue/core` ^1.16.0 (was ^1.14.0), so a body with a lone surrogate escape is poison (ADR-0045).

### Changed
- **A terminal drop with the DLQ off is no longer silent (ADR-0044).** With `deadLetterQueue: null`, an exhausted
  message (a handler that kept failing up to `maxTries`), an unknown URN under `unknownUrn: "fail"` that reached
  `maxTries`, and `unknownUrn: "dead_letter"` were acknowledged and dropped without a trace. Each now writes exactly one
  warning through `onWarn` (default `console.warn`), e.g. `BabelQueue: terminal drop, the dead-letter queue is off:
  reason=exhausted meta_id=... trace_id=... queue=orders attempts=3`: `reason` is `exhausted`, `unknown_urn` or
  `dead_letter_disabled` (the `dead_letter` strategy, which never writes while the DLQ is off); `attempts` is the counted
  attempts and is left out when unknown. The drop itself is unchanged (acknowledged, nothing written, the
  `deadLetterObserver` is not called); an explicit `unknownUrn: "delete"`, `"release"`, a retry below `maxTries` and a
  poison body (always dead-lettered) do not warn. `TerminalDropReason` is exported. No wire or envelope change
  (`schema_version` stays 1).
- **A retry below `maxTries` is no longer immediate on the legacy layout.** A failing handler (or an unknown URN under
  `unknownUrn: "fail"`) used to be pushed straight back on the ready list with `attempts + 1`, so a transient failure
  could burn every try within milliseconds. The legacy layout has no delayed set, so the retry is now **held**: one
  gated script (`legacyRearm`) removes the live reservation, appends the body with `attempts + 1` to `<queue>:processing`
  under a fresh `<token>:<body>` deadline member scored `floor(now) + ceil(delay)` (broker-bindings §1.7 format), and the
  ordinary sweep returns it to `<queue>` when the deadline passes. The delay is, in order of precedence: the new
  `releaseDelay` option (a number, or a function of the delivered `attempts` — 0 on the first delivery, the same argument as
  `@babelqueue/sqs`'s `releaseDelay`); the retry backoff `d(n) = min(retryBackoffMax, retryBackoff *
  retryBackoffMultiplier^(n-1))` (new `retryBackoff*` / `retryJitter` options, ADR-0034 section 9); then `retryAfter`
  (default 90 s), the wait a failed legacy message had before `maxTries` existed, as in the Java and .NET Redis
  consumers. The delay is the **first of these that is greater than 0** (broker-bindings §1.7): a step that is 0, negative,
  unset or throws (a throwing `releaseDelay` function is reported to `onError`) is skipped, so `releaseDelay: 0` falls
  through to the backoff and then to `retryAfter`; it does not switch the delay off. Only with `retryAfter` null or 0 and no
  positive delay from the first two steps is the retry immediate (counted, straight back on the ready list): there is no
  positive wait to hold it for. **Behaviour change:** with the defaults each retry now waits `retryAfter` (the
  three deliveries of `maxTries: 3` take about three minutes instead of milliseconds); to retry at once set
  `retryAfter: null` (or `0`). The re-arm keeps the reservation's token (the deadline member `<token>:<raw>` becomes
  `<token>:<raw'>`, §1.7).
  The zset layout keeps its immediate retry unless `releaseDelay` or a backoff is set (then it is released to `:delayed`
  by that delay). An explicit `unknownUrn: "release"` stays immediate; the retry at the cap is unchanged (DLQ, or the
  logged terminal drop). `RedisQueue.rearm` and the `legacyRearm` script are new.
- Vendored conformance bumped to 1.13.0; the runner implements the new `terminal` op and `expect.logged` and passes
  `redis_layout.dlq_disabled` (zset) and `legacy_dlq_disabled` (legacy), six cases against a live Redis. Until the
  conformance 1.13.0 release is tagged, CI's `fetch.sh --check` for this package cannot download its asset.
- A throwing `onWarn` never reaches the settle path: the warning is written inside a guard, so the delivery is still
  acked / committed / accepted / deleted.

## [1.8.0] - 2026-12-05

### Changed
- **Zset layout: the default dead-letter queue moved from the bare list `<queue>.dlq` to `queues:<queue>.dlq`**, and every
  record also pushes one token onto `queues:<queue>.dlq:notify` (ADR-0043: the DLQ is an
  ordinary queue named `<queue>.dlq`, written with the layout of the queue it belongs to; Go, Python, PHP, Laravel, .NET and
  Rust already did this). It applies to every reason (exhausted, unknown URN, poison, including the poison record that is
  written when `deadLetterQueue: null`). The key honours `keyPrefix` (`<keyPrefix><queue>.dlq`). A worker or redrive
  run pointed at the DLQ queue `<queue>.dlq` through the zset layout now sees these records. **The legacy `:processing`
  layout is unchanged** (bare `<queue>.dlq`, no notify list). The wire envelope is unchanged (`schema_version` stays 1).
- `deadLetterQueue` keeps its meaning: a string is a **raw Redis key** used as given in both layouts (no prefix, no
  `:notify` token); unset selects the default DLQ above; `null` still disables the dead-letter of exhausted / unknown-URN
  messages and sends poison to the default DLQ. `RedisQueue` gains `deadLetterTarget` / `poisonDeadLetterTarget`
  (`{ key, notifyKey }`, exported `DeadLetterTarget`) with the keys actually written; `deadLetterKey` /
  `poisonDeadLetterKey` and the observer's `deadLetterQueue` still report the DLQ **name** (`<queue>.dlq`). In the zset
  layout these two fields are therefore no longer the Redis key that is written (in 1.7.0 they were); to read the DLQ
  use `deadLetterTarget.key` / `poisonDeadLetterTarget.key` (`queues:<queue>.dlq`). The
  `zsetDeadLetter` / `zsetDeadLetterPoison` scripts take an optional third key (the notify list).
- Vendored conformance 1.12.0 re-synced: the new `redis_layout.dlq_key` (zset) and `legacy_dlq_key` blocks pass; the
  runner asserts `dlq_count`, `dlq_notify_count` and `other_layout_dlq_count` per layout and drives `dead_letter`
  with `reason: "failed" | "poison"`.
- Vendored conformance suite 1.8.0 -> 1.12.0. The CI `conformance` job now compares each package's vendored copy with the
  release named by its own `test/conformance/CONFORMANCE_VERSION`.

### Migration
- Records an earlier version wrote in the zset layout sit in the bare `<queue>.dlq` list and are not moved. Move them once,
  e.g. repeat `LMOVE <queue>.dlq queues:<queue>.dlq LEFT RIGHT` (Redis >= 6.2) until it returns nil, plus one
  `RPUSH queues:<queue>.dlq:notify 1` per moved record if a worker blocks on the notify list; or redrive from the bare
  key. Until moved they are invisible to tools that read the new key. To keep the old key explicitly, pass
  `deadLetterQueue: "<queue>.dlq"` (raw key, no notify token).

### Fixed
- A zset-layout body without `meta`, or whose `meta.schema_version` is missing, `null` or not the supported `1`, is now
  classified as poison by `RedisQueue.reserve()` (outcome `poison`, still moved to `:reserved` with `attempts + 1` by the
  reserve script) instead of being reported as `delivered`. The consumer dead-letters it as a poison record
  (`reason: "poison"`, original bytes kept) before any handler runs and regardless of the `deadLetterQueue` setting, per
  `error-handling.md` section 7 and `message-envelope.md` section 8 rule 2. Conformance 1.12.0
  (`redis_layout.reserve`: `schema-version-2-is-poison`, `schema-version-missing-is-poison`,
  `schema-version-null-is-poison`, `meta-missing-is-poison`) passes. No wire or envelope change (`schema_version` stays 1).

## [1.7.0] - 2026-12-03

### Added
- `ioredis` 6 support: the peer range is now `^5.0.0 || ^6.0.0`. The test suite (including the live-Redis
  `redis_layout` conformance run) passes on both majors. ioredis 6 requires Node 20+; on Node 18 keep using
  ioredis 5 — the package's own `engines` (`node >= 18`) is unchanged. No runtime, wire or envelope change
  (`schema_version` stays 1).

## [1.6.0] - 2026-11-11

### Added
- `RedisPublisher.publishEnvelope(envelope, options?)`: sends an already-built envelope exactly as given (`meta.id`, `trace_id` and
  extensions are never rebuilt), with the same out-of-band `headers` handling as `publish`. It is the target for
  `@babelqueue/core/otel`'s `publish` send callback, so the producer span's `messaging.message.id` equals the wire
  `meta.id`. `publish(urn, data, ...)` now builds the envelope and delegates to it — observable behaviour is unchanged.
  Additive; no wire or envelope change (`schema_version` stays 1).

## [1.5.0] - 2026-11-03

### Added
- **Dead-letter observer (ADR-0039 section 5.1).** `RedisConsumerOptions.deadLetterObserver` (the
  `DeadLetterObserver` type from `@babelqueue/core`) is called once per record the consumer actually
  wrote to the dead-letter list: an exhausted message (`failed`), an unknown URN under `dead_letter`
  (`unknown_urn`) and a poison record (`poison`), in both layouts. It is not called when
  `deadLetterQueue` is `null` and the message is acknowledged and dropped (a poison record is still
  written, so it is still reported), when the write did not happen (an expired reservation) or when it
  fails. A throwing or rejecting observer is logged through `onWarn` (default `console.warn`) and never
  changes the settle outcome. Optional: without it nothing changes. This feeds the
  `babelqueue.dlq.messages` counter of `@babelqueue/core/otel` (`createDeadLetterObserver`).

### Changed
- `@babelqueue/core` dependency range raised from `^1.13.0` to `^1.14.0`.

## [1.4.0] - 2026-10-26

### Changed
- **Behaviour change: `deadLetterQueue: null` no longer drops a poison body (ADR-0037 decision 5).** The setting
  now disables the dead-letter of an exhausted message and of an unknown URN only (they are acknowledged and
  dropped; `unknownUrn: "dead_letter"` degrades to `delete`, as before). A poison body (not JSON, not a valid
  envelope, invalid UTF-8, a non-numeric `attempts`) is dead-lettered as the ADR-0035 record in every
  configuration, as broker-bindings §1.1 requires: to the configured name, and with `null` to the default
  `<queue>.dlq`. Anyone who set `null` to keep poison bodies out of Redis must now read or trim `<queue>.dlq`.
- `RedisQueue.deadLetter(reservation, body?, poison?)` takes a third argument that marks a poison record, and
  `RedisQueue.poisonDeadLetterKey` exposes where it goes.
- Conformance v1.8.0 vendored (no Redis section changed).

## [1.3.0] - 2026-10-25

### Changed
- **Behaviour change: `dead_letter.attempts` is the counted attempt (ADR-0036 decision 8).** When retries
  are exhausted (`reason: "failed"`, or `"unknown_urn"` through the bounded `fail` path) the consumer used to
  write the delivered `attempts`; it now writes the delivered value plus one for the current delivery, the
  value already compared against `maxTries`, like Go and Python (with `maxTries` 3 it is `3`; it was `2`).
  The dead-letter record's top-level `attempts` carries the same value. A direct dead-letter that makes
  no retry decision (`unknownUrn: "dead_letter"`) keeps the delivered value, which is informational.
- Conformance v1.7.0 vendored (no Redis section changed).

## [1.2.0] - 2026-10-24

### Added
- **Laravel-compatible `zset` layout (ADR-0033, opt-in via `layout: "zset"`).** Keys
  `queues:<q>`, `:delayed`, `:reserved`, `:notify`; Laravel's reserve Lua (poison-safe, ADR-0033 §3),
  atomic release (ADR-0033 §4), `retry_after` recovery, and native delayed publish (`publish({ delay })`).
  Migrate runs before every pop (`migrationBatchSize`), blocking pop is `BLPOP :notify`.
- **`retryAfter` for the legacy layout.** Reservations carry a deadline in
  `<queue>:processing:deadlines` (`<32 hex token>:<raw>`, `crypto.randomBytes`); a sweep before every
  reserve returns expired entries to the ready list byte-for-byte. `null` disables recovery; a
  negative value throws `BabelQueueError`.
- Conformance v1.6.0 vendored; `redis`, `redis_layout` and `redis_delay` run against a real Redis.
  Exports `RedisQueue`, `zsetKeys`, `ZSET_KEY_PREFIX`, `LUA`, `newReservationToken`.

### Changed
- The Redis poison dead-letter element is now the ADR-0035 record (raw splice, or the `raw`/`raw_encoding` wrapper) carrying a `dead_letter` block, instead of the bare element (broker-bindings section 1). Uses a local `poison-record.ts` copy (KEEP IN SYNC with `@babelqueue/core`) until the dependency is bumped.
- **Poison and non-UTF-8 values are read as bytes.** When the client offers `evalBuffer` (ioredis does), the reserve script reply is read as `Buffer`s, so a stored body that is not valid UTF-8 reaches the ADR-0035 record as the base64 wrapper instead of carrying U+FFFD, and ack / release / dead-letter hand the exact stored bytes back to the settle scripts (the `:processing` LREM and the `:reserved` ZREM match). Valid UTF-8 values keep the previous path. A client without `evalBuffer` can still publish, but `RedisQueue.reserve()` (and so `RedisConsumer`) now throws a `BabelQueueError` before popping anything: a string-only `eval` would turn invalid UTF-8 into U+FFFD and hand a lossy body to a handler, which broker-bindings §1.1 forbids.
- **Behaviour change:** the legacy reserve pops from the head (`LMOVE <q> <q>:processing LEFT RIGHT`)
  instead of the tail (`BRPOPLPUSH`), so the order is FIFO and matches the other SDKs.
- **Breaking (TypeScript):** the `RedisClient` interface drops `brpoplpush` and gains `zadd`,
  `blpop` and `eval`; `RedisConsumer.handle` takes a `Reservation` instead of a raw string. An
  `ioredis` instance still satisfies the interface.
- `blockTimeout` of 0 or less is a single non-blocking attempt.
- Zset layout drops headers: no `__bq_frame`, `traceparent` is not carried (ADR-0033 §5). The legacy layout
  is unchanged and remains the default.

### Fixed
- **Invalid UTF-8 is poison in both Redis layouts (broker-bindings section 1.1).** A stored value (or zset `:reserved` member) that is not valid UTF-8 is dead-lettered on first delivery as the ADR-0035 `raw`/`raw_encoding: "base64"` wrapper, even when the codec or `cjson` could decode it: it is never handed to a handler and never retried, released or re-published, and the exact stored bytes are used for the settle script, so no byte is rewritten.
- **Zset reserve no longer loses a message whose body cannot be re-encoded.** `lua-cjson` decodes
  `1e999` / `NaN` / `Infinity` but refuses to encode them; the unguarded `cjson.encode` raised after
  the `LPOP` and dropped the already-popped message. The encode is now `pcall`-guarded and such a body
  takes the poison path (forwarded byte-identical to the dead-letter list, no `:reserved` residue).
- The reserve script returns an explicit poison flag as a third element; the client no longer infers
  poison from `reserved === job` (a two-element reply from a test double still falls back to that).
- **Zset release keeps every other byte of the body.** The released body is built by splicing only
  the top-level `attempts` value instead of a `JSON.parse` / `JSON.stringify` round trip, so integers
  above 2^53 in unknown keys are no longer rounded (ADR-0031).
- **Zset terminal-failure dead-letter is gated on the `ZREM`**, like the legacy scripts: a late
  dead-letter whose reservation was already recovered writes nothing (and warns) instead of leaving
  the body both ready and in the DLQ. `RedisQueue.deadLetter` returns `false` in that case. This
  deliberately differs from Laravel, whose unconditional `rpush` + `zrem` can duplicate the message.
  Known limit (broker-bindings §1, zset layout: byte-equal copies reserved together share one `:reserved`
  member): of two such copies failing terminally, only the first `ZREM` wins, so they land in the DLQ
  as one record.
- **Zset poison dead-letter is unconditional** (section 1.1: the SDK MUST write the message to the
  DLQ and `ZREM` it). A reservation the reserve script flagged as poison carries `poison: true` and is
  dead-lettered by a script with no `ZREM` gate, so two byte-equal poison bodies reserved together
  both reach the DLQ.
- **Unknown URN with the default `fail` strategy no longer loops forever.** It used to report and throw
  with the reservation left in place, so `retryAfter` recovery returned the message with an unchanged
  `attempts` and the next consumer failed it again. It now reports the `UnknownUrnError` and takes the
  bounded retry path (requeue with `attempts + 1` up to `maxTries`, then `<queue>.dlq` with
  `dead_letter.reason: "unknown_urn"`), matching the Go and Python SDKs. `handle()` no longer throws
  for it.

## [1.1.0] - 2026-06-21

### Added
- **OpenTelemetry v0.2 — `traceparent` transport wiring (ADR-0028).** Carries the out-of-band
  `HeaderCarrier` from `@babelqueue/core@^1.4.0` so a consumer span links as a true child of the
  producer span. Redis lists have no native per-message metadata channel (the `LREM` ack handle
  *is* the stored value), so a non-empty `publish({ headers })` RPUSHes a transport-owned JSON
  **frame** (`{"__bq_frame":1,"headers":…,"body":<raw envelope>}`) that wraps the envelope without
  touching it (GR-1). The consumer `unframe`s it and surfaces the carried headers to the handler's
  third argument; a bare (pre-0028 / cross-version) value consumes with empty headers and
  byte-for-byte the same ack handle. New exports: `frameValue`, `unframe`, `headersOf`, `FRAME_KEY`.
  A header-less publish stays byte-identical. Bumped `@babelqueue/core` to `^1.4.0`.

## [1.0.0] - 2026-06-14

### Added
- Initial release. A Redis adapter on `@babelqueue/core` over the §1 reliable-queue pattern
  (`ioredis`). `RedisPublisher` (`RPUSH` the byte-identical envelope — no wrapping, unlike
  BullMQ's job layout) and `RedisConsumer` (reserve the head into `<queue>:processing` via
  `BRPOPLPUSH` so an in-flight message survives a crash, route by URN, `LREM` on success; a
  throwing handler requeues with `attempts + 1` then dead-letters to `<queue>.dlq`;
  `fail`/`delete`/`release`/`dead_letter` unknown-URN strategies; poison bodies forwarded raw to
  the DLQ). A Node-owned reliable queue — full Laravel reserved-set parity on a shared queue is a
  separate task. Built on `@babelqueue/core`; `ioredis` is an optional peer (the client is
  injected, so the unit tests use a fake — no Redis, no broker). Dual ESM+CJS. The envelope is
  unchanged (`schema_version: 1`).
