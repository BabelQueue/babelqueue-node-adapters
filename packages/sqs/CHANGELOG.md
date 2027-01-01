# Changelog

All notable changes to `@babelqueue/sqs` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this package adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
The envelope wire format is versioned separately by `meta.schema_version`
(currently **1**) — see the contract at [babelqueue.com](https://babelqueue.com).

## [Unreleased]

## [1.7.1] - 2026-12-29

PATCH. No source, public API or wire change; the envelope stays at `schema_version: 1`.

### Changed

- Metadata only: the package description, keywords and the README introduction use the canonical BabelQueue wording.
- Vendored conformance suite is now v1.13.0 (was 1.8.0); tests only, no source change. The
  `version_gate_sqs` runner follows the 1.13.0 rows (a single `outcome` per row; `outcome_no_writer` is gone).

## [1.7.0] - 2026-12-05

Requires `@babelqueue/core` ^1.16.0 (was ^1.14.0), so a body with a lone surrogate escape is poison (ADR-0045).

### Changed
- **The `dead_letter` unknown-URN strategy with no DLQ is a logged terminal drop (ADR-0044).** With `unknownUrn:
  "dead_letter"` and no `deadLetterQueueUrl` the consumer deleted the message without a trace. It still never writes and
  still deletes, but now writes exactly one warning through the new `onWarn` option (default `console.warn`):
  `BabelQueue: terminal drop, no dead-letter queue is configured: reason=dead_letter_disabled meta_id=... trace_id=...
  queue=orders attempts=2`. Not written when a `deadLetterQueueUrl` is set, for `unknownUrn: "delete"`, or for the paths
  SQS owns (visibility expiry and `RedrivePolicy` for an exhausted handler, a `fail` unknown URN, and a poison or
  version-gated body with no DLQ), which are not terminal drops. No wire or envelope change (`schema_version` stays 1).
- A throwing `onWarn` never reaches the settle path: the warning is written inside a guard, so the delivery is still
  acked / committed / accepted / deleted.

## [1.6.0] - 2026-11-11

### Added
- `SqsPublisher.publishEnvelope(envelope, options?)`: sends an already-built envelope exactly as given (`meta.id`, `trace_id` and
  extensions are never rebuilt), with the same out-of-band `headers` handling as `publish`. It is the target for
  `@babelqueue/core/otel`'s `publish` send callback, so the producer span's `messaging.message.id` equals the wire
  `meta.id`. `publish(urn, data, ...)` now builds the envelope and delegates to it — observable behaviour is unchanged.
  Additive; no wire or envelope change (`schema_version` stays 1).

## [1.5.0] - 2026-11-03

### Added
- **Dead-letter observer (ADR-0039 section 5.1).** `SqsConsumerOptions.deadLetterObserver` (the
  `DeadLetterObserver` type from `@babelqueue/core`) is called once per record written to
  `deadLetterQueueUrl`, after the `SendMessage` succeeds: the `dead_letter` unknown-URN strategy
  (`unknown_urn`), a poison body (`poison`) and a version-gated raw body (empty `reason`). `queue` and
  `deadLetterQueue` are queue names. It is not called for a failed send, without a DLQ URL (the queue's
  `RedrivePolicy` moves the message outside the SDK), or for a delete or release. A throwing or rejecting
  observer is logged with `console.warn` and never changes the settle outcome. Optional: without it
  nothing changes. This feeds the `babelqueue.dlq.messages` counter of `@babelqueue/core/otel`
  (`createDeadLetterObserver`).

### Changed
- `@babelqueue/core` dependency range raised from `^1.13.0` to `^1.14.0`.

## [1.4.0] - 2026-10-26

### Changed
- **Behaviour change: poison bodies and version-gated deliveries are settled by the SDK when a BabelQueue DLQ is
  configured (ADR-0037 decisions 1 and 2).** Before, both were only reported and left undeleted, so SQS
  redelivered them until the queue's `RedrivePolicy` moved them. With a `deadLetterQueueUrl`: a poison body is
  sent to `<queue>-dlq` as the ADR-0035 record (`reason: "poison"`) and a version-gated delivery as its raw body
  (byte for byte, no `dead_letter` block), and the message is deleted only after the send succeeded, on its
  **first delivery**. A failed send leaves it undeleted (visibility expiry redelivers it, the write is tried
  again). Under `unknownUrn: "delete"` both are deleted without a record. With **no** `deadLetterQueueUrl`
  nothing changes: they are reported and left to the native `RedrivePolicy`. The version gate reads only the
  explicitly configured `unknownUrn` strategy: an `onUnknownUrn` hook (and the `delete` it implies) never
  applies to it.
### Added
- `SqsMessage.MessageId` (optional): the dedup id of a raw/poison record sent to a `.fifo` DLQ.

### Changed (tests)
- Conformance v1.8.0 vendored; the `poison_dlq` and `version_gate_sqs` sections run.

### Docs

- The BabelQueue DLQ on SQS is `<queue>-dlq` (FIFO `<queue>-dlq.fifo`), not `<queue>.dlq`: an SQS queue name cannot contain a dot (ADR-0037 decision 7). README and doc comments only; `deadLetterQueueUrl` is an explicit URL, so no code change.

## [1.3.0] - 2026-10-24

> **Release order:** this version depends on `@babelqueue/core ^1.13.0`. Publish `babelqueue-node`
> v1.13.0 first, then release the adapters; until then a registry install of this package cannot
> resolve the core range.

### Added
- **Retry backoff options** (ADR-0034 §9): `retryBackoff`, `retryBackoffMultiplier`,
  `retryBackoffMax` and `retryJitter` (`none` | `full`) on `SqsConsumerOptions`. A failed handler
  is released with `ChangeMessageVisibility` after `d(n) = min(max, base * multiplier^(n-1))`
  seconds, `n = ApproximateReceiveCount`; the result is still clamped to `0...43200`. Invalid
  values are rejected at construction.
- `releaseDelay` stays as the SQS-specific alias of the same behaviour and **wins** when both are
  set. The default is unchanged (`0` - visible again immediately).

### Changed
- Requires `@babelqueue/core` `^1.13.0` (shared `retryBackoffDelay` / `retryBackoffBound`). Publish
  core 1.13.0 before releasing this package.

## [1.2.1] - 2026-10-10

### Fixed
- **The consumer now gates on `bq-schema-version` before decoding the body (contract §3.7).** A
  message whose `bq-schema-version` message attribute is present, non-blank and not exactly the
  core's supported `"1"` (`"2"`, `"x"`, `"01"`, `" 1"`, ...) is rejected undecoded: it is reported to
  `onError` (with an empty envelope) and left undeleted, so SQS redelivers it and the queue's
  `RedrivePolicy` moves it to the DLQ. A missing or blank value (empty or only ASCII whitespace)
  keeps the existing decode path. The envelope and the producer are unchanged.

## [1.2.0] - 2026-10-03

### Changed
- **A failed handler is now always released via `ChangeMessageVisibility` (contract §3.5).** The
  consumer calls `ChangeMessageVisibility(ReceiptHandle, VisibilityTimeout = releaseDelay)` instead of
  leaving the message to wait out the whole visibility timeout; the message is never deleted. The new
  `releaseDelay` option sets the backoff (seconds, or a function of the reconciled `attempts` for an
  exponential backoff; clamped to `0…43200`). **Default `0`: the message is visible again
  immediately** — the same default as the Java and .NET SDKs.
- **Poison-message risk — configure a `RedrivePolicy`.** With the `0 s` default a handler that
  always fails is retried back-to-back until the queue's native `RedrivePolicy` (`maxReceiveCount`)
  moves the message to its DLQ. Without a `RedrivePolicy` such a message loops forever. Attach a
  `RedrivePolicy` to every consumed queue (e.g. `maxReceiveCount` 3–5, target `<queue>.dlq`), and/or
  pass a `releaseDelay` backoff such as `(attempts) => Math.min(2 ** attempts * 5, 900)`.
- A client without `changeMessageVisibility` keeps the 1.1.0 behaviour for the default release (the
  message is left for visibility-timeout redelivery).

### Fixed
- A failing release or dead-letter send (e.g. `MessageNotInflight` after a handler outlived the
  reservation, a missing `sqs:ChangeMessageVisibility` IAM grant, a throwing `releaseDelay`) is reported
  to `onError` and the message is left for visibility-timeout redelivery; it never rejects `poll()` or
  stops `run()`.
- A `DeleteMessage` failure after a successful handler is no longer treated as a handler failure: it
  is reported to `onError` as the new `SqsDeleteError` (broker error in `cause`) and the message is
  **not** released, so an already-processed message is redelivered only after its visibility timeout
  instead of immediately. The same applies to the delete of the `delete` / `dead_letter` unknown-URN
  strategies (matching the Java `SqsDeleteException` and the .NET SDK).
- Under an `unknownUrn` strategy a throwing `onUnknownUrn` hook or a failing `delete` is reported to
  `onError` and never rejects `poll()` or stops `run()`; the strategy still applies after a throwing hook.

### Added
- `unknownUrn` strategy (`fail` | `delete` | `release` | `dead_letter`) mapped to the §3.5 SQS ops:
  `release` → `ChangeMessageVisibility` with `unknownUrnReleaseDelay` (default 0 s); `dead_letter` →
  annotated envelope `SendMessage` to the opt-in `deadLetterQueueUrl`, then `DeleteMessage`
  (degrades to `delete` without a DLQ). A `.fifo` DLQ (`<queue>.dlq.fifo`) is sent with
  `MessageGroupId` (source queue name) and `MessageDeduplicationId` (`meta.id`). `onUnknownUrn` stays a
  notification hook when a strategy is set. Without `unknownUrn` the unknown-URN path is unchanged.
- `releaseDelay`, `unknownUrnReleaseDelay`, `deadLetterQueueUrl` options and the
  `MAX_VISIBILITY_TIMEOUT` export.
- Optional `SqsApi.changeMessageVisibility` (the AWS `SQS` client provides it); required — checked at
  construction — when `releaseDelay` or the `release` strategy is set explicitly.

## [1.1.0] - 2026-06-21

### Added
- **OpenTelemetry v0.2 — `traceparent` transport wiring (ADR-0028).** Carries the out-of-band
  `HeaderCarrier` from `@babelqueue/core@^1.4.0` as String **`MessageAttributes`** beside the
  contract `bq-*` attributes (where `bq-trace-id` already rides) — the contract attributes win a key
  collision and the merged set is bounded by SQS's 10-attribute limit (contract attributes seeded
  first). `publish({ headers })` injects them; the consumer reads the inbound `MessageAttributes`
  back and surfaces them to the handler's third argument, so the core's `otel` extract links the
  consumer span as a true child of the producer span. New `mergeAttributes` / `headersOf` exports. A
  header-less publish stays byte-identical. Bumped `@babelqueue/core` to `^1.4.0`.

## [1.0.0] - 2026-06-12

### Added
- Initial release. `SqsPublisher` (canonical-envelope `SendMessage` with the §3
  `MessageAttributes` projection — `bq-job`/`bq-trace-id`/`bq-message-id`/
  `bq-schema-version`/`bq-source-lang`/`bq-created-at`; FIFO group/dedup) and
  `SqsConsumer` (long-poll receive → URN-routed handlers → `DeleteMessage`;
  SQS-native visibility-timeout retry; `attempts` reconciled to
  `ApproximateReceiveCount − 1`, never lowering a runtime-incremented count). Built on
  `@babelqueue/core`; `@aws-sdk/client-sqs` is an optional peer (the client is injected,
  so the unit tests use a fake — no AWS, no broker). Dual ESM+CJS. The envelope is
  unchanged (`schema_version: 1`); SQS is purely additive.
