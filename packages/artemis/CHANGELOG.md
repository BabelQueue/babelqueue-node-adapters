# Changelog

All notable changes to `@babelqueue/artemis` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this package adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
The envelope wire format is versioned separately by `meta.schema_version`
(currently **1**) — see the contract at [babelqueue.com](https://babelqueue.com).

## [Unreleased]

## [1.6.1] - 2026-12-29

PATCH. No source, public API or wire change; the envelope stays at `schema_version: 1`.

### Changed

- Metadata only: the package description, keywords and the README introduction use the canonical BabelQueue wording.
- Vendored conformance suite is now v1.13.0 (was 1.8.0); tests only, no source change. The
  `version_gate_artemis` runner follows the 1.13.0 rows (a single `outcome` per row; `outcome_no_writer` is gone).

## [1.6.0] - 2026-12-05

Requires `@babelqueue/core` ^1.16.0 (was ^1.14.0), so a body with a lone surrogate escape is poison (ADR-0045).

### Changed
- **A terminal drop with no DLQ sender is no longer silent (ADR-0044).** Without a `deadLetterSender` the consumer
  accepted and dropped an exhausted handler failure, the `dead_letter` unknown-URN strategy, a poison body and a
  version-gated delivery without a trace. Each now writes exactly one warning through the new `onWarn` option (default
  `console.warn`): `BabelQueue: terminal drop, no dead-letter sender is configured: reason=exhausted meta_id=...
  trace_id=... queue=orders attempts=3`, with `reason` `exhausted` (a failure that reached `maxTries`) or
  `dead_letter_disabled` (the other three, which never write while the DLQ is off); `meta_id` / `trace_id` are empty for a
  body that is not an envelope, `attempts` is left out when unknown. Not written for `unknownUrn: "delete"` (an explicit
  choice), a retry below `maxTries`, a `fail` / `release` unknown URN (the broker's redelivery,
  `max-delivery-attempts` and DLA own it, so it is not a terminal drop), or when a sender is set. `TerminalDropReason`
  is exported. No wire or envelope change (`schema_version` stays 1).
- A throwing `onWarn` never reaches the settle path: the warning is written inside a guard, so the delivery is still
  acked / committed / accepted / deleted.

## [1.5.0] - 2026-11-11

### Added
- `ArtemisPublisher.publishEnvelope(envelope, options?)`: sends an already-built envelope exactly as given (`meta.id`, `trace_id` and
  extensions are never rebuilt), with the same out-of-band `headers` handling as `publish`. It is the target for
  `@babelqueue/core/otel`'s `publish` send callback, so the producer span's `messaging.message.id` equals the wire
  `meta.id`. `publish(urn, data, ...)` now builds the envelope and delegates to it — observable behaviour is unchanged.
  Additive; no wire or envelope change (`schema_version` stays 1).

## [1.4.0] - 2026-11-03

### Added
- **Dead-letter observer (ADR-0039 section 5.1).** `ArtemisConsumerOptions.deadLetterObserver` (the
  `DeadLetterObserver` type from `@babelqueue/core`) is called once per record written through
  `deadLetterSender`, after the broker accepted the DLQ delivery: an exhausted retry (`failed`), an
  unknown URN under `dead_letter` (`unknown_urn`), a poison record (`poison`) and a version-gated raw
  body (empty `reason`). `deadLetterQueue` is the sender's `target.address` (empty when the sender does
  not expose it; `AmqpSender` gains an optional `target`). It is not called for a failed or refused DLQ
  write, when no `deadLetterSender` is set (the message is dropped) or for a release for redelivery. A
  throwing or rejecting observer is logged with `console.warn` and never changes the settle outcome.
  Optional: without it nothing changes. This feeds the `babelqueue.dlq.messages` counter of
  `@babelqueue/core/otel` (`createDeadLetterObserver`).

### Changed
- `@babelqueue/core` dependency range raised from `^1.13.0` to `^1.14.0`.

## [1.3.0] - 2026-10-26

### Changed
- **Behaviour change: a poison body is dead-lettered as the ADR-0035 record (ADR-0037 decision 2).** A body
  that does not decode into a valid envelope used to be forwarded to the DLQ as its raw bytes, with no
  `dead_letter` block. With a `deadLetterSender` the consumer now writes the ADR-0035 record (object body
  spliced byte for byte, anything else wrapped in `raw` / `raw_encoding`, `dead_letter.reason: "poison"`,
  built with the core's `buildPoisonRecord`) and accepts the message only after the broker accepted it. A
  DLQ reader written against the old raw form must handle the new shape. Under `unknownUrn: "delete"` such a
  body is now accepted and dropped without a record; without a `deadLetterSender` it is accepted and dropped
  (reported to `onError`), as before.
- **Behaviour change: the version gate follows ADR-0037 decision 1.** A version-gated delivery under
  `unknownUrn: "delete"` is accepted and dropped; before, its raw body was still written to the DLQ. Every
  other row is unchanged (raw body to the DLQ, accepted after the write; accepted and dropped without a
  DLQ sender; a failed write releases it). Only the configured `unknownUrn` strategy is read.
### Fixed
- The version-gate DLQ copy forwards the body as received (a Buffer / data-section body is no longer decoded to text and back, which corrupted invalid UTF-8).

### Added
- `queue` consumer option and `context.receiver.source.address` / the `source.address` of the receiver given to `listen()`: the queue name written
  to `dead_letter.original_queue` of a poison record.
- `messageBody`-style exact bytes are used for the poison record, so a body that is not valid UTF-8 is not
  corrupted.

### Changed (dependencies and tests)
- `@babelqueue/core` dependency range raised from `^1.4.0` to `^1.13.0` (`buildPoisonRecord`).
- Conformance v1.8.0 vendored; the `poison_dlq` and `version_gate_artemis` sections run.

## [1.2.1] - 2026-10-11

### Fixed
- **The non-gate dead-letter paths no longer lose a message when the DLQ write fails.** The terminal
  handler failure (`MaxTries`), the unknown-URN `dead_letter` strategy and the poison (non-conformant)
  message now follow the version-gate pattern: the source message is `accept`ed only after the broker
  has accepted the DLQ delivery (rhea `accepted` event, bounded by `deadLetterTimeoutMs`). A rejected /
  released / modified disposition, a link close/error, a throwing `send` or a timeout is reported to
  `onError` and the message gets a plain `release()` after `deadLetterRetryDelayMs`, instead of being
  accepted (or left unsettled by a thrown error). Without a `deadLetterSender` behaviour is unchanged.
  **Side effect to know:** on the terminal handler-failure path the message has already been through the
  handler; the plain `release()` does not bump the delivery counter, so the redelivery runs the handler
  again (and reports its failure again via `onError`) every `deadLetterRetryDelayMs` until the DLQ
  write succeeds. For the version gate, poison and unknown-URN paths no handler is involved.

### Changed
- The `AmqpSender.on` / `removeListener` handler parameter is typed `AmqpLinkEventContext`
  (`{ delivery?: unknown }`) instead of `any`. Handlers typed `any`, `unknown` or with rhea's
  `EventContext` still compile; a handler whose parameter type shares no property with it
  (e.g. `(c: { foo: string }) => void`) no longer does. No runtime change.

## [1.2.0] - 2026-10-10

### Fixed
- **The consumer now gates on `bq_schema_version` before decoding the body (contract §7.7).** A
  message whose `bq_schema_version` application property (underscores, ADR-0017) is present,
  non-blank and not exactly the core's supported `"1"` (`"2"`, `"x"`, `"01"`, `" 1"`, ...) is rejected
  undecoded: reported to `onError` (with a `null` envelope), the raw body forwarded to the
  `deadLetterSender` when one is configured, then `accept`ed. A missing or blank value (empty or only
  ASCII whitespace) keeps the existing decode path. The envelope and the producer are unchanged.
- **The gate no longer loses a message when the DLQ write fails.** The source message is `accept`ed
  only after the broker has accepted the DLQ delivery (rhea `accepted` event; new optional
  `deadLetterTimeoutMs`, default 30000). A rejected/released/modified disposition, a link close/error,
  a throwing `send` or a timeout is reported to `onError` and the message gets a **plain**
  `release()` (no `delivery_failed`, so Artemis's delivery counter / `max-delivery-attempts` are not
  consumed) after `deadLetterRetryDelayMs` (default 1000) to avoid a hot loop. `onError` is isolated
  (a throwing callback cannot skip the settlement) and events that are not the confirmation's own are
  re-dispatched to the sender's session. `AmqpSender` gained optional `on`/`removeListener` (a rhea
  sender satisfies them); a sender without them keeps the previous await-`send` behaviour.

### Added
- **`ArtemisConsumerOptions.deadLetterTimeoutMs?` and `deadLetterRetryDelayMs?` (new optional options).**
  They bound the wait for the DLQ delivery confirmation (default 30000 ms) and the pause before a
  failed version-gated message is released for redelivery (default 1000 ms). `AmqpSender` also gained
  optional `on`/`removeListener`. Backward compatible (all optional), but they extend exported
  types, so release it as a MINOR.

## [1.1.0] - 2026-06-21

### Added
- **OpenTelemetry v0.2 — `traceparent` transport wiring (ADR-0028).** Carries the out-of-band
  `HeaderCarrier` from `@babelqueue/core@^1.4.0` as additional AMQP **`application_properties`**
  beside the contract `bq_` properties — the contract properties win a key collision
  (merge-not-clobber). `traceparent`/`tracestate` are W3C keys with no hyphens, so they are already
  JMS-legal (§7 uses underscores). `publish({ headers })` injects them; the consumer reads the
  inbound `application_properties` back and surfaces them to the handler's third argument, so the
  core's `otel` extract links the consumer span as a true child of the producer span. New
  `headersOf` export; `artemisMessage` takes an optional headers carrier. A header-less publish
  stays byte-identical. Bumped `@babelqueue/core` to `^1.4.0`.

## [1.0.0] - 2026-06-13

### Added
- Initial release. An Apache ActiveMQ Artemis adapter on `@babelqueue/core` over **AMQP 1.0**
  (rhea), implementing §7 of the broker-bindings contract. Artemis offers native
  settlement/scheduled-delivery/delivery-counter/dead-letter-address, so the binding maps onto
  them rather than re-implementing: `ArtemisPublisher` (body = canonical envelope,
  `correlation-id` = `trace_id`, `creation-time` = `meta.created_at`, the `x-opt-jms-type`
  annotation = URN — so a Java/JMS or AMQP consumer routes on `JMSType`; a delay uses native
  AMQP scheduled delivery via `x-opt-delivery-time`) and `ArtemisConsumer` (per-message
  settlement — `accept` after success; a throwing handler `release`s the message for broker
  redelivery; **`attempts = max(body, delivery-count)`** with the AMQP counter 0-based, so no
  −1; terminal failures go to `<queue>.dlq` with the additive `dead_letter` block;
  `fail`/`delete`/`release`/`dead_letter` unknown-URN strategies; poison bodies forwarded raw to
  the DLQ). `listen(receiver)` wires the consumer to a rhea receiver's `message` event;
  `handle(context)` is exposed for testing. Built on `@babelqueue/core`; `rhea` is an optional
  peer (the sender/receiver are injected, so the unit tests use fakes — no Artemis, no broker).
  Dual ESM+CJS. The envelope is unchanged (`schema_version: 1`); Apache ActiveMQ Artemis is
  purely additive.
