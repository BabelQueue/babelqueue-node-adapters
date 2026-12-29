# Changelog

All notable changes to `@babelqueue/rabbitmq` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this package adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
The envelope wire format is versioned separately by `meta.schema_version`
(currently **1**) — see the contract at [babelqueue.com](https://babelqueue.com).

## [Unreleased]

## [1.5.1] - 2026-12-29

PATCH. No source, public API or wire change; the envelope stays at `schema_version: 1`.

### Changed

- Metadata only: the package description, keywords and the README introduction use the canonical BabelQueue wording.
- Vendored conformance suite is now v1.13.0 (was 1.8.0); tests only, no source change.

## [1.5.0] - 2026-12-05

Requires `@babelqueue/core` ^1.16.0 (was ^1.14.0), so a body with a lone surrogate escape is poison (ADR-0045).

### Changed
- **An unknown URN under `fail` no longer loops (ADR-0044).** The consumer used to leave such a delivery unacked and
  throw, so the broker redelivered it without end. It is now counted like a failing handler: `onError` receives the
  `UnknownUrnError`, the envelope is republished with `attempts + 1` and the original acked, until `maxTries`
  (default 3) is reached; then it is dead-lettered to `<queue>.dlq` with `reason: "unknown_urn"` or, with
  `deadLetterQueue: null`, acked and dropped (below). `handle()` / `poll()` no longer throw `UnknownUrnError`.
- **A terminal drop with the DLQ off is no longer silent (ADR-0044).** With `deadLetterQueue: null`, an exhausted handler
  failure, an unknown URN at the cap, `unknownUrn: "dead_letter"` and a body that is not an envelope were acked and
  dropped without a trace. Each now writes exactly one warning through the new `onWarn` option (default
  `console.warn`): `BabelQueue: terminal drop, the dead-letter queue is off: reason=exhausted meta_id=... trace_id=...
  queue=orders attempts=3`, with `reason` `exhausted`, `unknown_urn` or `dead_letter_disabled` (the `dead_letter`
  strategy and a non-envelope body, which never write while the DLQ is off); `meta_id` / `trace_id` are empty for a body
  that is not an envelope and `attempts` is left out when unknown. A retry below the cap, `delete` and `release` do not
  warn. `TerminalDropReason` is exported. No wire or envelope change (`schema_version` stays 1).
- A throwing `onWarn` never reaches the settle path: the warning is written inside a guard, so the delivery is still
  acked / committed / accepted / deleted.

## [1.4.0] - 2026-11-11

### Added
- `RabbitMQPublisher.publishEnvelope(envelope, options?)`: sends an already-built envelope exactly as given (`meta.id`, `trace_id` and
  extensions are never rebuilt), with the same out-of-band `headers` handling as `publish`. It is the target for
  `@babelqueue/core/otel`'s `publish` send callback, so the producer span's `messaging.message.id` equals the wire
  `meta.id`. `publish(urn, data, ...)` now builds the envelope and delegates to it — observable behaviour is unchanged.
  Additive; no wire or envelope change (`schema_version` stays 1).

## [1.3.0] - 2026-11-03

### Added
- **Dead-letter observer (ADR-0039 section 5.1).** `RabbitMQConsumerOptions.deadLetterObserver` (the
  `DeadLetterObserver` type from `@babelqueue/core`) is called once per record the consumer wrote to
  the DLQ, after the write: exhausted retries (`failed`), an unknown URN under `dead_letter`, and a
  non-conformant body forwarded raw (empty `reason`). It is not called for a failed write or when
  `deadLetterQueue` is `null`. A throwing or rejecting observer is logged with `console.warn` and never
  changes the settle outcome. Optional: without it nothing changes. This feeds the
  `babelqueue.dlq.messages` counter of `@babelqueue/core/otel` (`createDeadLetterObserver`).

### Changed
- Conformance v1.8.0 vendored (no section of this package changed).
- `@babelqueue/core` dependency range raised from `^1.8.0` to `^1.14.0`.

## [1.2.0] - 2026-10-03

### Fixed
- **No more busy-loop on an empty queue.** `RabbitMQConsumer.run` now backs off exponentially after
  an empty `basic.get` — `idleBackoffMinMs` (default 50 ms) doubling up to `idleBackoffMaxMs`
  (default 1000 ms) — and resets the backoff as soon as a message is delivered. Both options are
  optional; `idleBackoffMinMs: 0` restores the old tight loop. A non-finite value (`NaN`,
  `Infinity`) is rejected at construction with a `BabelQueueError`.

### Added
- `RabbitMQConsumerOptions.idleBackoffMinMs` / `idleBackoffMaxMs`.

## [1.1.0] - 2026-06-21

### Added
- **OpenTelemetry v0.2 — `traceparent` transport wiring (ADR-0028).** Carries the out-of-band
  `HeaderCarrier` from `@babelqueue/core@^1.4.0` in the native AMQP message **header table**
  (`properties.headers`) beside the contract `x-*` headers — the contract headers win a key
  collision (merge-not-clobber). `publish({ headers })` injects them; the consumer reads the inbound
  header table back and surfaces it to the handler's third argument, so the core's `otel` extract
  links the consumer span as a true child of the producer span. New `headersOf` export; the
  `amqpProperties` projector takes an optional headers carrier. A header-less publish stays
  byte-identical. Bumped `@babelqueue/core` to `^1.4.0`.

## [1.0.0] - 2026-06-14

### Added
- Initial release. A RabbitMQ adapter on `@babelqueue/core` over AMQP 0-9-1 (`amqplib`),
  implementing §2 of the broker-bindings contract. `RabbitMQPublisher` (the §2 projection — body =
  envelope, `type` = URN, `correlation_id` = `trace_id`, `message_id` = `meta.id`, `app_id`,
  persistent delivery, plus the native-typed `x-schema-version` / `x-source-lang` / `x-attempts`
  headers) and `RabbitMQConsumer` (`basic.get` + manual ack; route on `properties.type` falling
  back to the body URN; a throwing handler republishes with `attempts + 1` then dead-letters to
  `<queue>.dlq`; `fail`/`delete`/`release`/`dead_letter` unknown-URN strategies; poison bodies
  forwarded raw to the DLQ). `attempts` lives in the body (the runtime owns retry). Built on
  `@babelqueue/core`; `amqplib` is an optional peer (the channel is injected, so the unit tests
  use a fake — no RabbitMQ, no broker). Dual ESM+CJS. The envelope is unchanged
  (`schema_version: 1`).
