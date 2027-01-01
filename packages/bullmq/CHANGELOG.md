# Changelog

All notable changes to `@babelqueue/bullmq` are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.4.1] - 2026-12-29

PATCH. No source, public API or wire change; the envelope stays at `schema_version: 1`.

### Changed

- Metadata only: the package description, keywords and the README introduction use the canonical BabelQueue wording.
- Vendored conformance suite is now v1.13.0 (was 1.8.0); tests only, no source change.

## [1.4.0] - 2026-11-11

### Added
- `publishEnvelope(queue, envelope, options?)`: sends an already-built envelope exactly as given (`meta.id`, `trace_id` and
  extensions are never rebuilt), with the same out-of-band `headers` handling as `publish`. It is the target for
  `@babelqueue/core/otel`'s `publish` send callback, so the producer span's `messaging.message.id` equals the wire
  `meta.id`. `publish(urn, data, ...)` now builds the envelope and delegates to it — observable behaviour is unchanged.
  Additive; no wire or envelope change (`schema_version` stays 1).

### Changed
- `publish` now names the job after the built envelope's `job` (the URN as `EnvelopeCodec.make` normalises it, i.e.
  trimmed) instead of the raw `urn` argument. Only a URN with leading/trailing whitespace differs.
- `publishEnvelope` rejects an envelope carrying a forbidden key (e.g. `timestamp`) with `InvalidEnvelopeKeyError`,
  matching the other adapters.

## [1.3.0] - 2026-11-03

### Added
- **Dead-letter observer (ADR-0039 section 5.1).** `ProcessorOptions.deadLetterObserver` (the
  `DeadLetterObserver` type from `@babelqueue/core`) is called once per poison record added to
  `deadLetterQueue`, after the `add` succeeded (`reason` `poison`, `queue` the `original_queue`,
  `deadLetterQueue` the DLQ name). It is not called when the add fails or when no `deadLetterQueue` is
  set. A throwing or rejecting observer is logged with `console.warn`; the job still fails with
  `UnrecoverableError`. Optional: without it nothing changes. This feeds the `babelqueue.dlq.messages`
  counter of `@babelqueue/core/otel` (`createDeadLetterObserver`).

### Changed
- `@babelqueue/core` dependency range raised from `^1.13.0` to `^1.14.0`.

## [1.2.0] - 2026-10-26

### Changed
- **Behaviour change: a poison job is no longer retried (ADR-0037 decision 3).** A job whose data does not decode
  into a valid envelope used to throw a `BabelQueueError`, so BullMQ retried it as an ordinary failure up to the
  job's `attempts`. It now fails with BullMQ's `UnrecoverableError`: no retry, straight to the failed set (which
  keeps the job data). Code that caught `BabelQueueError` from the processor for this case must now handle
  `UnrecoverableError`. Unmapped URNs, exhausted handler failures and handler errors are unchanged.
- `@babelqueue/core` dependency range raised from `^1.4.0` to `^1.13.0` (`buildPoisonRecord`). `bullmq` is now
  imported at runtime (`Queue`, `UnrecoverableError`); it was already a required peer dependency.

### Added
- `processor` option **`deadLetterQueue?: Queue | string | true`** (opt-in): the ADR-0035 poison record
  (`reason: "poison"`) is also added to it as a job before the job fails. A `Queue` is used as given, a string
  creates a `Queue` of that name on the worker's connection, `true` one named `<queue>.dlq`. Also the `queue`
  and `onError` options, and `close()` on the returned processor (closes a `Queue` the adapter created).
- Conformance v1.8.0 vendored; the `poison_dlq` section runs (15 of its 43 bodies are delivered as BullMQ job
  data through the processor; the others, which cannot reach the adapter as job data, run through the same core
  record builder).

## [1.1.0] - 2026-06-21

### Added
- **OpenTelemetry v0.2 — `traceparent` transport wiring (ADR-0028).** Carries the out-of-band
  `HeaderCarrier` from `@babelqueue/core@^1.4.0` in BullMQ's native context-propagation slot,
  `JobsOptions.telemetry.metadata` (serialized to JSON; stored compactly as `tm` in Redis), so the
  canonical envelope (`job.data`) stays byte-identical (GR-1). `publish(queue, urn, data, { headers })`
  writes it (without clobbering an explicit `jobsOptions.telemetry.metadata`); the `processor`
  surfaces the carried headers to the handler's third argument and `headersOf(job)` reads them back,
  so the core's `otel` extract links the consumer span as a true child of the producer span. New
  `headersOf` / `encodeMetadata` / `decodeMetadata` exports. A header-less publish leaves the job
  options unchanged. Bumped `@babelqueue/core` to `^1.4.0`.

## [1.0.1] - 2026-06-07

### Changed
- Version-aligned republish in lockstep with `@babelqueue/nestjs 1.0.1` (which
  corrects its dependency on this package). No API or behavior change; the wire
  envelope is unchanged (`schema_version: 1`).

## [1.0.0] - 2026-06-07

**1.0.0 — the public API is now SemVer-stable** (breaking changes require a MAJOR).
Now requires `@babelqueue/core ^1.0.0`; the wire envelope is unchanged
(`schema_version: 1`).

## [0.1.0] - 2026-06-06

### Added
- `publish(queue, urn, data, opts?)` — adds a BullMQ job whose name is the URN and
  whose data is the canonical BabelQueue envelope; returns `meta.id`.
- `processor(handlers, opts?)` — a BullMQ processor that validates each envelope
  (`EnvelopeCodec.accepts`) and routes it by URN; `onUnknownUrn` hook.
- Dual ESM + CommonJS with bundled types. Built on `@babelqueue/core`; `bullmq` is
  a peer dependency.
