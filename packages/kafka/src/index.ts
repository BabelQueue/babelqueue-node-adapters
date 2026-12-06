/**
 * Apache Kafka adapter for BabelQueue.
 *
 * A canonical-envelope **publisher** and a URN-routed, **process-then-commit** consumer over
 * Apache Kafka (KafkaJS), so a Kafka-based Node service speaks the same contract (envelope
 * shape, URN identity, trace propagation) as the .NET, Java, Python and Go SDKs.
 *
 * Kafka has **no native** per-message ack, delayed delivery, dead-letter queue, or delivery
 * counter — this adapter absorbs all four in the binding layer (the envelope stays
 * `schema_version: 1`): the envelope JSON is the record **value**; the contract fields are
 * mirrored onto `bq-` headers (route on `bq-job` without decoding the body) and the record
 * timestamp mirrors `meta.created_at`; **`bq-attempts` is the authoritative retry counter**;
 * consume is process-then-commit (manual commit, at-least-once); retry/delay use SDK-owned
 * tiered retry topics `<topic>.retry.<n>`; terminal failures go to an opt-in `<topic>.dlq`.
 *
 * This implements §6 of the broker-bindings contract. `kafkajs` is an optional peer — you
 * provide the producer/consumer (a KafkaJS `Producer`/`Consumer` satisfies the adapter
 * structurally).
 *
 * **Out-of-band headers (ADR-0028).** A `headers` carrier (e.g. a W3C `traceparent` for cross-hop
 * span linkage) rides as additional Kafka **record headers** beside the contract `bq-*` headers —
 * the contract headers win a key collision (merge-not-clobber), and blanks are dropped. On consume
 * the inbound record headers are surfaced as a `Record<string,string>` so the core's `otel` extract
 * sees the `traceparent` and links the consumer span as a child. A header-less publish is
 * byte-identical. GR-1: the wire envelope (the record value) is never touched.
 *
 * **Version gate (§6.7).** Before decoding the record value the consumer reads the `bq-schema-version`
 * header. A missing or blank value (empty or only ASCII whitespace) follows the normal decode path;
 * any other value is compared, untrimmed, to the supported `"1"`, and a record that does not match is
 * rejected undecoded down the poison path — reported to `onError`, the raw record (value, key and
 * headers) forwarded to the DLQ (when configured) and the offset committed.
 *
 * **Poison bodies (§6.5, ADR-0035).** A body that is not exactly one JSON object, whose typed members have the wrong
 * JSON type, or that fails the conformance check is dead-lettered with a `dead_letter` block (`reason: "poison"`):
 * a body that is a strict JSON object is spliced (every original byte kept, nothing re-encoded); anything else is
 * wrapped as `{"raw": <string>, "raw_encoding"?: "base64", "dead_letter": ...}` — `raw` is the plain text when the
 * bytes are valid UTF-8, otherwise their base64 with `raw_encoding: "base64"` (never U+FFFD substitution). The
 * record key is carried over unchanged. Only the version-gate rejection above still forwards the record raw.
 */

import { annotate, BabelQueueError, EnvelopeCodec, SCHEMA_VERSION, UnknownUrnError, UnknownUrnStrategy } from "@babelqueue/core";
import type { DeadLetterEvent, DeadLetterObserver, Envelope, HeaderCarrier, IncomingEnvelope } from "@babelqueue/core";

import { envelopeViolation, resolveIdentity } from "./envelope-shape.js";
import { mergeInto } from "./headers.js";
import { buildPoisonRecord } from "./poison-record.js";

// --- Minimal Kafka shapes (a structural subset of kafkajs) ---------------------

/** Incoming record headers (KafkaJS decodes header values to Buffers). */
export type IncomingHeaders = { [key: string]: Buffer | string | (Buffer | string)[] | null | undefined };

/** A record to produce (structural subset of a KafkaJS message). */
export interface KafkaProducerMessage {
  key?: Buffer | string | null;
  value: Buffer | string;
  /**
   * Header values are strings for records the adapter builds. Raw DLQ forwarding (the version-gate
   * rejection only; poison records are wrapped and carry string headers) instead passes the inbound values through as
   * `Buffer | Buffer[]` (KafkaJS `IHeaders`); a custom producer wrapper must tolerate both.
   */
  headers?: { [key: string]: string };
  timestamp?: string;
}

/** The subset of the KafkaJS producer this adapter calls. */
export interface KafkaProducerClient {
  send(record: { topic: string; messages: KafkaProducerMessage[] }): Promise<unknown>;
}

/** A received record (structural subset of a KafkaJS message). */
export interface KafkaIncomingMessage {
  value: Buffer | null;
  headers?: IncomingHeaders;
  offset: string;
  timestamp?: string;
  key?: Buffer | null;
}

/** The payload KafkaJS passes to `eachMessage`. */
export interface EachMessagePayload {
  topic: string;
  partition: number;
  message: KafkaIncomingMessage;
}

/** The subset of the KafkaJS consumer this adapter calls (manual commit — `autoCommit: false`). */
export interface KafkaConsumerClient {
  run(config: { autoCommit?: boolean; eachMessage: (payload: EachMessagePayload) => Promise<void> }): Promise<void>;
  commitOffsets(offsets: { topic: string; partition: number; offset: string }[]): Promise<void>;
}

/** The subset of the KafkaJS consumer {@link KafkaRedriveIO} calls to rewind a record (`consumer.seek`). */
export interface KafkaSeekClient {
  seek(position: { topic: string; partition: number; offset: string }): void | Promise<void>;
}

// --- Header projection (contract §6.3) -----------------------------------------

/** Project the envelope's contract fields onto Kafka record headers (UTF-8 string values). */
export function kafkaHeaders(envelope: Envelope): { [key: string]: string } {
  const headers: { [key: string]: string } = {};
  if (envelope.job) headers["bq-job"] = envelope.job;
  if (envelope.trace_id) headers["bq-trace-id"] = envelope.trace_id;
  if (envelope.meta.id) headers["bq-message-id"] = envelope.meta.id;
  if (envelope.meta.schema_version != null) headers["bq-schema-version"] = String(envelope.meta.schema_version);
  if (envelope.meta.lang) headers["bq-source-lang"] = envelope.meta.lang;
  headers["bq-attempts"] = String(envelope.attempts ?? 0);
  return headers;
}

/**
 * Copy inbound record headers for a raw DLQ forward: every value becomes a `Buffer` copy (a string is
 * UTF-8 encoded), array-valued headers keep all their entries, and `undefined` / `null` values are dropped.
 */
function copyHeaders(headers: IncomingHeaders | undefined): { [key: string]: Buffer | Buffer[] } {
  const out: { [key: string]: Buffer | Buffer[] } = {};
  if (!headers) return out;
  const copy = (v: Buffer | string): Buffer => (Buffer.isBuffer(v) ? Buffer.from(v) : Buffer.from(v, "utf8"));
  for (const [name, value] of Object.entries(headers)) {
    if (value === undefined || value === null) continue;
    if (Array.isArray(value)) {
      out[name] = value.filter((v) => v !== undefined && v !== null).map(copy);
    } else {
      out[name] = copy(value);
    }
  }
  return out;
}

function headerString(headers: IncomingHeaders | undefined, key: string): string | undefined {
  const value = headers?.[key];
  // A null header value is "no header" (broker-bindings.md §6.7): never stringified to "null".
  if (value === undefined || value === null) return undefined;
  const v = Array.isArray(value) ? value[0] : value;
  if (v === undefined || v === null) return undefined;
  return Buffer.isBuffer(v) ? v.toString("utf8") : String(v);
}

function headerInt(headers: IncomingHeaders | undefined, key: string, fallback: number): number {
  const s = headerString(headers, key);
  if (s === undefined) return fallback;
  const n = Number.parseInt(s.trim(), 10);
  return Number.isNaN(n) ? fallback : n;
}

function isThenable(value: unknown): value is PromiseLike<unknown> {
  return (
    value !== null &&
    (typeof value === "object" || typeof value === "function") &&
    typeof (value as { then?: unknown }).then === "function"
  );
}

/** Blank = empty or only ASCII whitespace (GR-5: the same set in every SDK, never `String.trim()`). */
const BLANK_ASCII = /^[ \t\n\v\f\r]*$/;

/**
 * The inbound `bq-schema-version` header when it is present, non-blank and not exactly the supported
 * version (compared untrimmed), else `undefined` (the record may be decoded).
 */
function unsupportedSchemaVersion(message: KafkaIncomingMessage): string | undefined {
  const value = headerString(message.headers, "bq-schema-version");
  if (value === undefined || BLANK_ASCII.test(value)) return undefined;
  return value === String(SCHEMA_VERSION) ? undefined : value;
}

/**
 * Map an inbound record's headers onto a flat {@link HeaderCarrier}, stringifying KafkaJS's Buffer
 * values. Returns an empty object when there are none. Both the contract `bq-*` headers and any
 * out-of-band rider (e.g. `traceparent`) surface — the core's `otel` extract reads only the keys it
 * knows.
 */
export function headersOf(message: KafkaIncomingMessage): HeaderCarrier {
  const headers = message.headers;
  const out: HeaderCarrier = {};
  if (!headers) return out;
  for (const key of Object.keys(headers)) {
    const value = headerString(headers, key);
    if (value !== undefined && value !== "") out[key] = value;
  }
  return out;
}

// --- Retry / delay topology (contract §6.4–§6.5) -------------------------------

/**
 * The recommended retry-tier delays in milliseconds (5 s, 30 s, 5 min, 30 min; broker-bindings.md §6.4, ADR-0034
 * §3). Opt-in only: pass it to {@link RetryTopics} to get these tiers. Nothing applies it implicitly, so a
 * {@link RetryTopics} built with no delays still has no tiers (a delay or retry then raises).
 */
export const DEFAULT_RETRY_TIERS_MS: readonly number[] = Object.freeze([5_000, 30_000, 300_000, 1_800_000]);

/** A single delay tier: the `<topic>.retry.<n>` topic and the delay (ms) it holds for. */
export interface Tier {
  topic: string;
  delayMs: number;
}

/**
 * The SDK-owned retry/delay topology for one work topic: tiered delay topics
 * `<topic>.retry.<n>` (ascending) plus an opt-in `<topic>.dlq`. A delay or release with no
 * tiers configured raises rather than silently dropping.
 */
export class RetryTopics {
  readonly tiers: Tier[];
  readonly dlqTopic: string | null;

  constructor(
    readonly workTopic: string,
    delaysMs: readonly number[] = [],
    dlqTopic: string | null | undefined = undefined,
  ) {
    this.tiers = [...delaysMs]
      .sort((a, b) => a - b)
      .map((delayMs, i) => ({ topic: `${workTopic}.retry.${i + 1}`, delayMs }));
    this.dlqTopic = dlqTopic === undefined ? `${workTopic}.dlq` : dlqTopic;
  }

  hasTiers(): boolean {
    return this.tiers.length > 0;
  }

  /** The tier whose topic is `topic`, or `undefined` when it is not one of this topology's retry topics. */
  tierForTopic(topic: string): Tier | undefined {
    return this.tiers.find((tier) => tier.topic === topic);
  }

  /** The smallest tier whose delay ≥ `delayMs`; raises if none configured or the delay is too large. */
  tierForDelay(delayMs: number): Tier {
    this.requireTiers();
    for (const tier of this.tiers) {
      if (tier.delayMs >= delayMs) return tier;
    }
    throw new BabelQueueError(
      `Requested Kafka delay ${delayMs}ms exceeds the largest retry tier (${this.tiers[this.tiers.length - 1]!.delayMs}ms).`,
    );
  }

  /** The tier for a retry at `attempt` (0-based), clamped to the largest; raises if none configured. */
  tierForAttempt(attempt: number): Tier {
    this.requireTiers();
    return this.tiers[Math.min(Math.max(attempt, 0), this.tiers.length - 1)]!;
  }

  private requireTiers(): void {
    if (!this.tiers.length) {
      throw new BabelQueueError(`Kafka retry/delay requires retry topics; none are configured for '${this.workTopic}'.`);
    }
  }
}

// --- Publisher -----------------------------------------------------------------

/** Options for {@link KafkaPublisher.publish}. */
export interface PublishOptions {
  traceId?: string;
  /** Schedule via a retry tier (requires a {@link RetryTopics}); raises on a plain publisher. */
  delayMs?: number;
  /**
   * Out-of-band transport headers carried as Kafka record headers beside the contract `bq-*`
   * headers (ADR-0028) — e.g. a W3C `traceparent` written by `@babelqueue/core/otel`'s `publish`.
   * The contract headers win a key collision; an empty/omitted carrier leaves the record unchanged.
   */
  headers?: HeaderCarrier;
}

/**
 * Options for {@link KafkaPublisher.publishEnvelope}: {@link PublishOptions} minus `traceId`
 * (a ready envelope already carries its own `trace_id`).
 */
export type PublishEnvelopeOptions = Omit<PublishOptions, "traceId">;

/** Sends canonical-envelope messages to one Kafka work topic with the §6 projection. */
export class KafkaPublisher {
  private constructor(
    private readonly producer: KafkaProducerClient,
    private readonly workTopic: string,
    private readonly retryTopics?: RetryTopics,
  ) {}

  /** A publisher onto `topic` with no retry topics (a delay raises). */
  static create(producer: KafkaProducerClient, topic: string): KafkaPublisher {
    return new KafkaPublisher(producer, topic);
  }

  /** A publisher onto the topology's work topic, with delay routed via its retry tiers. */
  static withRetryTopics(producer: KafkaProducerClient, retryTopics: RetryTopics): KafkaPublisher {
    return new KafkaPublisher(producer, retryTopics.workTopic, retryTopics);
  }

  /** Build + send the canonical envelope; returns the message id (`meta.id`). */
  async publish(urn: string, data: Record<string, unknown>, options: PublishOptions = {}): Promise<string> {
    const envelope = EnvelopeCodec.make(urn, data, { queue: this.workTopic, traceId: options.traceId });
    return this.publishEnvelope(envelope, { delayMs: options.delayMs, headers: options.headers });
  }

  /**
   * Send an already-built envelope exactly as given — `meta.id`, `trace_id` and any extension are
   * encoded untouched, never rebuilt — with the §6 projection, the out-of-band `headers` and the
   * optional `delayMs` retry-tier routing of {@link KafkaPublisher.publish}. Returns the message id
   * (`meta.id`). This is the target for `@babelqueue/core/otel`'s `publish` send callback, so the
   * producer span's `messaging.message.id` equals the wire `meta.id`.
   */
  async publishEnvelope(envelope: Envelope, options: PublishEnvelopeOptions = {}): Promise<string> {
    if (options.delayMs != null && options.delayMs > 0) {
      if (!this.retryTopics) {
        throw new BabelQueueError("Kafka has no native delayed delivery; a delay requires retry topics (none configured).");
      }
      const tier = this.retryTopics.tierForDelay(options.delayMs);
      await this.sendRecord(tier.topic, envelope, options.headers, options.delayMs, this.workTopic);
    } else {
      await this.sendRecord(this.workTopic, envelope, options.headers);
    }
    return envelope.meta.id;
  }

  private async sendRecord(
    topic: string,
    envelope: Envelope,
    extra?: HeaderCarrier | null,
    delayMs?: number,
    originalTopic?: string,
  ): Promise<void> {
    // The contract bq-* headers are seeded first, then the out-of-band riders are merged beside
    // them without clobbering (the contract wins a collision).
    const headers = mergeInto(kafkaHeaders(envelope), extra);
    if (delayMs != null) headers["bq-delay"] = String(delayMs);
    if (originalTopic != null) headers["bq-original-topic"] = originalTopic;
    await this.producer.send({
      topic,
      messages: [{ value: EnvelopeCodec.encode(envelope), headers, timestamp: String(envelope.meta.created_at) }],
    });
  }
}

// --- DLQ redrive IO (ADR-0026, §6.5 "Record key on republish") -------------------

/**
 * A DLQ record reserved for {@link KafkaRedriveIO}: the structural shape `@babelqueue/core`'s
 * `RedriveMessage` expects (`body` + `ack`), plus the consumed record's `key` — `null`/absent for a
 * keyless record, a (possibly empty) `Buffer` otherwise.
 */
export interface KafkaRedriveMessage {
  body: string;
  key?: Buffer | null;
  /**
   * The consumed record's value bytes (`null` for a tombstone) and headers. When supplied, a restore write
   * (see {@link KafkaRedriveIO.publishFrom}) re-writes the original record verbatim — value bytes and
   * headers as they were consumed — instead of re-deriving them from `body` (a lossy UTF-8 round trip
   * for a non-UTF-8 value, and a re-projection of the `bq-*` headers).
   */
  value?: Buffer | null;
  headers?: IncomingHeaders;
  /** The record's position, needed by {@link KafkaRedriveIO.rewind}; the offset is a KafkaJS string. */
  topic?: string;
  partition?: number;
  offset?: string;
  ack(): Promise<void>;
}

/** Options for {@link KafkaRedriveIO}. */
export interface KafkaRedriveIOOptions {
  /** The producer used for every write the redrive makes (redrive write + restore to the DLQ). */
  producer: KafkaProducerClient;
  /**
   * Reserve the next record from `queue` (the DLQ topic), or `null` when it is empty. Kafka consumption
   * is push-based in KafkaJS, so the caller supplies the pull (a bounded fetch with manual commit) and
   * its `ack` commits the offset. Return the record's `key` so the redrive can carry it.
   *
   * For a **verbatim restore** (a record written back to the DLQ unchanged: dry run, unselected, undecodable,
   * failed redrive write) also return the consumed record's `topic`, `value` and `headers`: the IO treats a
   * write as a restore only when the reserved message carries `topic` (the queue written to is that topic and
   * the body is unchanged), and then re-writes `value` / `headers` / `key` as they were consumed with a fresh
   * timestamp. A message without `topic` is restored through the republish path (`bq-*` headers re-projected
   * from the body, `meta.created_at` as timestamp); without `value` / `headers` the body / projected headers
   * stand in for them. `topic`, `partition` and `offset` are also what {@link KafkaRedriveIO.rewind} needs.
   */
  pop(queue: string): Promise<KafkaRedriveMessage | null>;
  /**
   * The consumer the DLQ records are fetched with. When given, {@link KafkaRedriveIO.rewind} is offered:
   * when the run stops (a failed restore write, a failed redrive write, a throwing `select` or a failed
   * `ack`) it seeks this consumer back to the first unacknowledged record of every affected partition, so
   * a later (cumulative) offset commit cannot skip a record that was not safely handled. Without it the IO
   * has no `rewind` and a failed restore only leaves the record unacknowledged.
   *
   * The IO only knows the records it handed out. If {@link KafkaRedriveIOOptions.pop} reads ahead (buffers
   * records it has not returned yet), the caller must discard that buffer after a rewind and must not
   * reuse the IO: e.g. `pop` buffered p0@5..7, the run stopped at p0@6 and the seek went back to p0@5; a
   * buffered p0@7 returned and acknowledged afterwards would commit offset 8 and skip 5 and 6.
   */
  consumer?: KafkaSeekClient;
}

/**
 * A `@babelqueue/core` `RedriveIO` over Kafka that carries the DLQ record key byte-for-byte through the
 * redrive (contract §6.5): the redrive write back to the work topic and the restore write back to the
 * DLQ both go through {@link KafkaRedriveIO.publishFrom}, which copies the reserved record's key — a null
 * key stays null (no key on the record), an empty key stays empty — and never synthesises one. Partition
 * equality is not guaranteed (client partitioners differ). The §6.3 header projection is rebuilt from
 * the body being written (`bq-attempts` therefore reads 0 for a reset envelope); a body that is not a
 * canonical envelope (an undecodable record being restored) is written verbatim with no `bq-*` headers.
 *
 * Plain {@link KafkaRedriveIO.publish} writes a keyless record. `publishWithHeaders` is not offered, so
 * `bypass` is a no-op on this transport (as in the Go reference's keyed path).
 *
 * When `options.consumer` is supplied the IO also offers {@link KafkaRedriveIO.rewind} (core's optional
 * `RedriveIO.rewind`): if the restore write of a record back to the DLQ fails, the consumer is sought
 * back, because a Kafka offset commit is cumulative and a later commit would otherwise skip a record
 * for good. Core's `redrive()` pops the whole batch before processing it, so the consumer position is
 * already past every record handed out and not yet acknowledged; the IO tracks those and seeks every
 * affected partition back to its first unacknowledged record, not only the failed one.
 */
export class KafkaRedriveIO {
  /** Seek the consumer back to every unacknowledged record (`from` included unless it was acknowledged already); defined only when a `consumer` was supplied. */
  readonly rewind?: (from: KafkaRedriveMessage) => Promise<void>;

  /** Records handed out by {@link KafkaRedriveIO.pop} that carry a position and are not acknowledged yet. */
  private readonly inFlight = new Set<KafkaRedriveMessage>();

  /** Records handed out by {@link KafkaRedriveIO.pop} that were acknowledged since; a rewind never re-reads them. */
  private readonly acknowledged = new WeakSet<KafkaRedriveMessage>();

  constructor(private readonly options: KafkaRedriveIOOptions) {
    const consumer = options.consumer;
    if (consumer) {
      this.rewind = async (from: KafkaRedriveMessage): Promise<void> => {
        if (from.topic === undefined || from.partition === undefined || from.offset === undefined) {
          throw new Error("kafka redrive: cannot rewind a record without topic, partition and offset");
        }
        // First (lowest) unacknowledged offset per partition: everything still in flight, plus `from` unless it
        // was acknowledged already (a record restored and acked after a failed redrive write is committed past,
        // and seeking back to it would redeliver a copy).
        const pending = new Set<KafkaRedriveMessage>(this.inFlight);
        if (!this.acknowledged.has(from)) pending.add(from);
        const first = new Map<string, { topic: string; partition: number; offset: bigint }>();
        for (const m of pending) {
          if (m.topic === undefined || m.partition === undefined || m.offset === undefined) continue;
          const key = `${m.topic}\u0000${m.partition}`;
          const offset = BigInt(m.offset);
          const seen = first.get(key);
          if (!seen || offset < seen.offset) first.set(key, { topic: m.topic, partition: m.partition, offset });
        }
        this.inFlight.clear();
        const failures: unknown[] = [];
        for (const { topic, partition, offset } of first.values()) {
          try {
            await consumer.seek({ topic, partition, offset: offset.toString() });
          } catch (err) {
            failures.push(err); // keep rewinding the other partitions
          }
        }
        if (failures.length === 1) throw failures[0];
        if (failures.length > 1) throw new AggregateError(failures, "kafka redrive: seeking several partitions back failed");
      };
    }
  }

  async pop(queue: string): Promise<KafkaRedriveMessage | null> {
    const message = await this.options.pop(queue);
    if (message && this.rewind && message.topic !== undefined && message.partition !== undefined && message.offset !== undefined) {
      // Hand out a copy and leave the caller's message untouched (it may be frozen or expose accessors). The
      // fields are read one by one: a spread copies own enumerable properties only, so a class instance with
      // prototype getters (`get body()`) would lose them and its DLQ body would be restored as an empty record.
      // The copy forgets the record once it is acknowledged: a rewind must never re-read a committed record.
      const tracked: KafkaRedriveMessage = {
        body: message.body,
        key: message.key,
        value: message.value,
        headers: message.headers,
        topic: message.topic,
        partition: message.partition,
        offset: message.offset,
        ack: async (): Promise<void> => {
          await message.ack();
          this.inFlight.delete(tracked);
          this.acknowledged.add(tracked);
        },
      };
      this.inFlight.add(tracked);
      return tracked;
    }
    return message;
  }

  /** Append an already-encoded body to `queue` as a keyless record. */
  async publish(queue: string, body: string): Promise<void> {
    await this.send(queue, body, null);
  }

  /**
   * Append `body` to `queue` on behalf of the reserved record `from`. Two modes (Go/Java/.NET parity):
   *
   * - **Restore** — `queue` is the topic `from` was consumed from and `body` is the body `pop` returned for
   *   it (redrive writing an unchanged DLQ record back). The original record is re-written verbatim: its
   *   value bytes (`from.value`), headers (`from.headers`) and key, with a fresh timestamp so the restored
   *   copy does not age out of the DLQ early (never `meta.created_at`). A message that carries no `value`
   *   re-writes `body`; one that carries no `headers` falls back to the `bq-*` projection of a decodable body.
   *   Needs `from.topic` to be set; without it a restore is indistinguishable from a republish.
   *   Header values the consumer decoded as `null` (a header with a -1 length) are not re-written: the
   *   restore copy goes through `copyHeaders`, which drops them (a deliberate bound; the Go reference
   *   writes them as they are).
   * - **Republish** — any other queue/body (a redrive to the work topic): the `bq-*` header projection and
   *   the `meta.created_at` timestamp, plus the key of `from` byte-for-byte (§6.5).
   */
  async publishFrom(queue: string, body: string, from: KafkaRedriveMessage): Promise<void> {
    if (from.topic !== undefined && queue === from.topic && body === from.body) {
      await this.restoreVerbatim(queue, body, from);
      return;
    }
    await this.send(queue, body, from.key ?? null);
  }

  private async restoreVerbatim(queue: string, body: string, from: KafkaRedriveMessage): Promise<void> {
    const record: KafkaProducerMessage = {
      // A tombstone stays a tombstone; KafkaJS accepts a null value although the structural type does not.
      value: from.value === undefined ? body : (from.value as unknown as Buffer),
      timestamp: String(Date.now()),
    };
    if (from.headers !== undefined) {
      // KafkaJS accepts Buffer / array header values; the published structural type stays string-only.
      record.headers = copyHeaders(from.headers) as unknown as KafkaProducerMessage["headers"];
    } else {
      const decoded = EnvelopeCodec.decode(body);
      if (EnvelopeCodec.accepts(decoded)) record.headers = kafkaHeaders(decoded);
    }
    if (from.key !== undefined && from.key !== null) record.key = Buffer.from(from.key);
    await this.options.producer.send({ topic: queue, messages: [record] });
  }

  private async send(queue: string, body: string, key: Buffer | null): Promise<void> {
    const record: KafkaProducerMessage = { value: body };
    const decoded = EnvelopeCodec.decode(body);
    if (EnvelopeCodec.accepts(decoded)) {
      record.headers = kafkaHeaders(decoded);
      record.timestamp = String(decoded.meta.created_at);
    }
    if (key !== null) record.key = Buffer.from(key);
    await this.options.producer.send({ topic: queue, messages: [record] });
  }
}

// --- Consumer ------------------------------------------------------------------

/**
 * A URN handler. Receives the validated envelope, the raw Kafka message, and the out-of-band
 * {@link HeaderCarrier} read from the record headers (empty when there are none). Pass `headers` to
 * `@babelqueue/core/otel`'s `wrapHandler` to link the consumer span as a child of the producer span
 * (ADR-0028).
 */
export type BabelHandler = (envelope: Envelope, message: KafkaIncomingMessage, headers: HeaderCarrier) => unknown | Promise<unknown>;

/** A map of URN → handler. */
export type BabelHandlers = Record<string, BabelHandler>;

/** Options for {@link KafkaConsumer}. */
export interface KafkaConsumerOptions {
  /** The producer used to republish retry/DLQ records (required for retry/DLQ). */
  producer?: KafkaProducerClient;
  /** The retry/DLQ topology; enables per-record retry, delay, and dead-lettering. */
  retryTopics?: RetryTopics;
  /**
   * Attempts before terminal dead-lettering (default 3). It also bounds the in-place redelivery (offset not committed,
   * counted per offset in this process): of an unknown URN under `fail`, and of a failing handler when there are no
   * retry tiers (with or without a DLQ). At the cap the record is dead-lettered or, with no DLQ, committed and dropped
   * with a warning (`reason=unknown_urn` / `exhausted`, ADR-0044). A delay or `release` with no tiers still raises.
   */
  maxTries?: number;
  /** Strategy for a URN with no handler (default `fail`). */
  unknownUrn?: string;
  /**
   * Receives the terminal-drop warning (ADR-0044): with no DLQ topic configured, a record the consumer commits and
   * drops (an exhausted retry, an unknown URN at the cap, the `dead_letter` strategy, a poison or version-gated
   * record) writes exactly one `reason=exhausted|unknown_urn|dead_letter_disabled meta_id=... trace_id=... queue=...
   * attempts=...` record (default `console.warn`).
   */
  onWarn?: (message: string) => void;
  /** Called for a poison record, an unmapped URN, or a throwing handler. */
  onError?: (error: unknown, envelope: IncomingEnvelope | null, payload: EachMessagePayload) => void;
  /**
   * Called once per record this consumer wrote to the DLQ topic (`retryTopics.dlqTopic`), after the produce succeeds
   * (ADR-0039 section 5.1): an exhausted retry (`failed`), an unknown URN under `dead_letter` (`unknown_urn`), a poison
   * record (`poison`) and a version-gated raw record (empty `reason`). `queue` is the original topic. It is NOT called
   * for a failed produce, when no DLQ topic is configured (the record is committed and dropped), or for a retry-tier
   * republish. An error thrown, or a promise rejected, by the observer is logged (`console.warn`) and never changes the
   * settle outcome.
   */
  deadLetterObserver?: DeadLetterObserver;
}

/** Why a record was committed and dropped with no DLQ topic (ADR-0044 decision 2). */
export type TerminalDropReason = "exhausted" | "unknown_urn" | "dead_letter_disabled";

/** The most unknown-URN deliveries remembered at once; the oldest is forgotten first (a restart forgets all of them). */
const MAX_TRACKED_DELIVERIES = 10_000;

/** The `meta.id` / `trace_id` of a body when it is a JSON object carrying them as strings, else empty strings. */
function bodyIdentifiers(value: Uint8Array | null | undefined): { metaId: string; traceId: string } {
  const none = { metaId: "", traceId: "" };
  if (!value) return none;
  try {
    const parsed: unknown = JSON.parse(Buffer.from(value).toString("utf8"));
    if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) return none;
    const record = parsed as { meta?: unknown; trace_id?: unknown };
    const meta = record.meta !== null && typeof record.meta === "object" ? (record.meta as { id?: unknown }) : {};
    return {
      metaId: typeof meta.id === "string" ? meta.id : "",
      traceId: typeof record.trace_id === "string" ? record.trace_id : "",
    };
  } catch {
    return none;
  }
}

// --- Poison handling (contract §6.5) --------------------------------------------

/**
 * Why `raw` is not a decodable BabelQueue body, or `null` when it is: exactly the bodies the Go reference's typed
 * `Decode` rejects (see `envelope-shape.ts`). The core decoder is lenient (it returns `{}` for anything it cannot
 * parse), so the poison condition is explicit here. A well-typed object that merely fails the conformance check
 * is not "undecodable".
 */
function decodeFailure(raw: string): BabelQueueError | null {
  const reason = envelopeViolation(raw);
  if (reason !== null) return new BabelQueueError(`Undecodable BabelQueue body: ${reason}`);
  // ADR-0045: a lone surrogate escape in any JSON string (a member name included) is poison. Decided here, not left to
  // the core decoder (which returns `{}` for it only since core 1.16): the installed core may be older, and a newer one
  // would otherwise hand the handler an envelope stripped of its data.
  if (hasLoneSurrogateEscape(raw)) return new BabelQueueError("Undecodable BabelQueue body: lone surrogate escape in a string.");
  return null;
}

/**
 * Whether the (syntactically valid) JSON text carries a `\uXXXX` escape for a surrogate that is not part of a valid
 * high+low pair (ADR-0045, RFC 7493 section 2.1). Hex digits are case-insensitive; an escaped backslash is not an
 * escape start. In valid JSON a backslash occurs only inside a string, so a left-to-right scan is string-aware.
 */
function hasLoneSurrogateEscape(raw: string): boolean {
  let i = raw.indexOf("\\");
  while (i !== -1) {
    if (raw[i + 1] !== "u") {
      i = raw.indexOf("\\", i + 2);
      continue;
    }
    const unit = parseInt(raw.slice(i + 2, i + 6), 16);
    if (unit >= 0xd800 && unit <= 0xdbff) {
      if (raw[i + 6] !== "\\" || raw[i + 7] !== "u") return true;
      const low = parseInt(raw.slice(i + 8, i + 12), 16);
      if (!(low >= 0xdc00 && low <= 0xdfff)) return true;
      i = raw.indexOf("\\", i + 12);
    } else if (unit >= 0xdc00 && unit <= 0xdfff) {
      return true;
    } else {
      i = raw.indexOf("\\", i + 6);
    }
  }
  return false;
}

/**
 * The poison DLQ record (ADR-0035): a body that is a strict JSON object is spliced (every original byte kept, a
 * `dead_letter` block with reason `poison` appended); anything else is wrapped as `{"raw", "raw_encoding"?,
 * "dead_letter"}` with the exact bytes carried losslessly (see `poison-record.ts`).
 */
function poisonRecord(body: Uint8Array, cause: unknown, originalQueue: string, attempts: number): string {
  const deadLetter = annotate({ attempts } as unknown as Envelope, "poison", originalQueue, {
    attempts,
    error: cause instanceof Error ? cause.message : null,
    exception: cause instanceof Error ? cause.name : null,
  }).dead_letter;
  return buildPoisonRecord(body, JSON.stringify(deadLetter));
}

/** Contract `bq-*` headers for a poison DLQ record, projected from whatever the body carries, plus the origin. */
function poisonHeaders(recordJson: string, originalQueue: string, attempts: number): { [key: string]: string } {
  const headers: { [key: string]: string } = {};
  let record: Record<string, unknown> = {};
  try {
    record = JSON.parse(recordJson) as Record<string, unknown>;
  } catch {
    // a body nested deeper than JSON.parse can recurse (RangeError): only the origin headers are projected
  }
  const str = (v: unknown): string | undefined => (typeof v === "string" && v !== "" ? v : undefined);
  const meta = record.meta !== null && typeof record.meta === "object" ? (record.meta as Record<string, unknown>) : {};
  const job = str(record.job) ?? str(record.urn);
  if (job) headers["bq-job"] = job;
  const trace = str(record.trace_id);
  if (trace) headers["bq-trace-id"] = trace;
  const id = str(meta.id);
  if (id) headers["bq-message-id"] = id;
  if (meta.schema_version != null && typeof meta.schema_version !== "object") {
    headers["bq-schema-version"] = String(meta.schema_version);
  }
  const lang = str(meta.lang);
  if (lang) headers["bq-source-lang"] = lang;
  headers["bq-attempts"] = String(attempts);
  headers["bq-original-topic"] = originalQueue;
  return headers;
}

/**
 * Consumes a Kafka work topic in process-then-commit mode: each record is decoded, validated,
 * routed to the handler for its URN (read from `bq-job`), and its offset committed only after
 * the handler returns. A throwing handler republishes to a `<topic>.retry.<n>` tier with
 * `bq-attempts + 1`, then commits; terminal failures go to `<topic>.dlq` with a `dead_letter`
 * block. The `bq-attempts` header is the authoritative counter (the body is the fallback).
 */
export class KafkaConsumer {
  private readonly maxTries: number;
  private readonly unknownUrn: string;
  private readonly warn: (message: string) => void;
  /** Deliveries of a record this process has redelivered in place (unknown URN under `fail`, or a failing handler with no retry tiers), keyed by topic/partition/offset. */
  private readonly redeliveries = new Map<string, number>();

  constructor(
    private readonly consumer: KafkaConsumerClient,
    private readonly handlers: BabelHandlers,
    private readonly options: KafkaConsumerOptions = {},
  ) {
    this.maxTries = options.maxTries ?? 3;
    this.unknownUrn = options.unknownUrn ?? UnknownUrnStrategy.FAIL;
    this.warn = options.onWarn ?? ((message) => console.warn(message));
  }

  /** Start the manual-commit consume loop (`autoCommit: false`); resolves when the consumer stops. */
  async run(): Promise<void> {
    await this.consumer.run({ autoCommit: false, eachMessage: (payload) => this.handle(payload) });
  }

  /** Route + settle one record (process-then-commit). Exposed for testing. */
  async handle(payload: EachMessagePayload): Promise<void> {
    const { message } = payload;

    // Version gate (§6.7): decided on the header alone, before the value is decoded.
    const unsupported = unsupportedSchemaVersion(message);
    if (unsupported !== undefined) {
      const rejected = new BabelQueueError(
        `Rejected a record from Kafka with unsupported bq-schema-version "${unsupported}" (supported: ${SCHEMA_VERSION}).`,
      );
      try {
        await this.deadLetterRaw(payload);
        await this.commit(payload);
      } finally {
        this.report(rejected, null, payload);
      }
      return;
    }

    const raw = message.value ? message.value.toString("utf8") : "";

    // Undecodable body (§6.5): dead-lettered wrapped (reason "poison"), key preserved.
    const undecodable = decodeFailure(raw);
    if (undecodable) {
      await this.settlePoison(payload, undecodable, null);
      return;
    }

    let envelope: IncomingEnvelope;
    try {
      envelope = this.reconcile(EnvelopeCodec.decode(raw), message);
    } catch (decodeError) {
      await this.settlePoison(payload, decodeError, null);
      return;
    }

    // Identity (ADR-0032 section 6, resolved from the body: the installed core may predate that rule). A body with
    // no valid `job`/`urn` shares the poison fate (broker-bindings.md section 6.5): DLQ, handler never called.
    const bodyIdentity = resolveIdentity(raw);
    const urn = headerString(message.headers, "bq-job") ?? bodyIdentity;
    // The handler and any republish see the resolved identity as `job` (the body may carry it only as `urn`, or
    // with surrounding whitespace), so a re-encoded retry or DLQ copy stays a well-formed envelope.
    if (bodyIdentity !== "" && envelope.job !== bodyIdentity) envelope = { ...envelope, job: bodyIdentity };
    if (urn === "") {
      await this.settlePoison(payload, new BabelQueueError("Undecodable BabelQueue body: no valid job or urn identity."), envelope);
      return;
    }
    const handler = this.handlers[urn];
    if (!handler) {
      await this.onUnknownUrn(payload, envelope, urn);
      return;
    }

    try {
      await handler(envelope as Envelope, message, headersOf(message));
      await this.commit(payload);
    } catch (error) {
      try {
        await this.retryOrDeadLetter(payload, envelope as Envelope, error);
        await this.commit(payload);
      } finally {
        this.report(error, envelope, payload);
      }
    }
  }

  private reconcile(envelope: IncomingEnvelope, message: KafkaIncomingMessage): IncomingEnvelope {
    const body = typeof envelope.attempts === "number" ? envelope.attempts : 0;
    return { ...envelope, attempts: headerInt(message.headers, "bq-attempts", body) };
  }

  private async onUnknownUrn(payload: EachMessagePayload, envelope: IncomingEnvelope, urn: string): Promise<void> {
    switch (this.unknownUrn) {
      case UnknownUrnStrategy.DELETE:
        await this.commit(payload);
        return;
      case UnknownUrnStrategy.DEAD_LETTER:
        await this.deadLetter(envelope as Envelope, payload, "unknown_urn", undefined, "dead_letter_disabled");
        await this.commit(payload);
        return;
      case UnknownUrnStrategy.RELEASE:
        await this.republishRetry(payload, envelope as Envelope);
        await this.commit(payload);
        return;
      default: {
        // FAIL: surface and do NOT commit — the record redelivers on the next poll, but only `maxTries` times
        // (ADR-0044): the deliveries are counted per offset in this process, on top of the attempts the record carries.
        // At the cap the record goes to the DLQ or, with none, is dropped with a warning, and the offset is committed
        // so the partition is never stuck on it.
        const error = new UnknownUrnError(urn);
        const { key, seen, counted } = this.countDelivery(payload, envelope);
        if (counted < this.maxTries) {
          this.rememberDelivery(key, seen);
          this.report(error, envelope, payload);
          throw error;
        }
        this.redeliveries.delete(key);
        try {
          await this.deadLetter(envelope as Envelope, payload, "unknown_urn", error, "unknown_urn", counted);
          await this.commit(payload);
        } finally {
          this.report(error, envelope, payload);
        }
        return;
      }
    }
  }

  /** This delivery of the record: its in-process count and the counted attempts (carried `attempts` + deliveries seen). */
  private countDelivery(payload: EachMessagePayload, envelope: IncomingEnvelope): { key: string; seen: number; counted: number } {
    const key = `${payload.topic}:${payload.partition}:${payload.message.offset}`;
    const seen = (this.redeliveries.get(key) ?? 0) + 1;
    return { key, seen, counted: (typeof envelope.attempts === "number" ? envelope.attempts : 0) + seen };
  }

  private rememberDelivery(key: string, seen: number): void {
    this.redeliveries.delete(key); // re-insert so the Map keeps the most recently seen entry last
    this.redeliveries.set(key, seen);
    if (this.redeliveries.size > MAX_TRACKED_DELIVERIES) {
      const oldest = this.redeliveries.keys().next().value;
      if (oldest !== undefined) this.redeliveries.delete(oldest);
    }
  }

  private async retryOrDeadLetter(payload: EachMessagePayload, envelope: Envelope, error: unknown): Promise<void> {
    const hasTiers = this.options.retryTopics?.hasTiers() ?? false;
    if (!hasTiers) {
      // No tier to republish to (broker-bindings §6.5, ADR-0044): the record is redelivered in place (the offset stays
      // uncommitted and the handler error is rethrown, which makes the consumer redeliver it), but only up to
      // `maxTries` deliveries counted per offset in this process, on top of the attempts it carries. This holds with
      // or without a DLQ: nothing is dead-lettered on the first failure. At the cap the record is dead-lettered
      // (`<topic>.dlq`) or, with no DLQ, dropped with one `exhausted` warning, and the caller commits the offset, so
      // the partition is never stuck. A delay or `release` without tiers still raises (`republishRetry`).
      const { key, seen, counted: deliveries } = this.countDelivery(payload, envelope);
      if (deliveries < this.maxTries) {
        this.rememberDelivery(key, seen);
        throw error;
      }
      this.redeliveries.delete(key);
      await this.deadLetter(envelope, payload, "failed", error, "exhausted", deliveries);
      return;
    }
    const counted = (envelope.attempts ?? 0) + 1;
    if (counted < this.maxTries) {
      await this.republishRetry(payload, envelope);
    } else {
      await this.deadLetter(envelope, payload, "failed", error, "exhausted", counted);
    }
  }

  private async republishRetry(payload: EachMessagePayload, envelope: Envelope): Promise<void> {
    const topics = this.options.retryTopics;
    if (!topics || !topics.hasTiers()) {
      throw new BabelQueueError("Kafka retry/release requires retry topics; none are configured.");
    }
    const tier = topics.tierForAttempt(envelope.attempts ?? 0);
    const bumped: Envelope = { ...envelope, attempts: (envelope.attempts ?? 0) + 1 };
    const headers = kafkaHeaders(bumped);
    headers["bq-delay"] = String(tier.delayMs);
    headers["bq-original-topic"] = this.originalTopic(payload);
    // W3C trace context travels out of band (ADR-0028): keep the inbound one so the re-injected attempt stays on
    // the same trace.
    for (const name of ["traceparent", "tracestate"]) {
      const value = headerString(payload.message.headers, name);
      if (value !== undefined) headers[name] = value;
    }
    await this.produce(tier.topic, bumped, headers, payload.message.key);
  }

  private async deadLetter(
    envelope: Envelope,
    payload: EachMessagePayload,
    reason: string,
    error: unknown,
    dropReason: TerminalDropReason,
    counted?: number,
  ): Promise<void> {
    const dlq = this.options.retryTopics?.dlqTopic ?? null;
    if (!dlq) {
      // dead-lettering disabled → degrade to commit-and-drop, a terminal drop that is never silent (ADR-0044)
      this.warnTerminalDrop(dropReason, payload, envelope, counted ?? envelope.attempts ?? 0);
      return;
    }
    const original = this.originalTopic(payload);
    const annotated = annotate(envelope, reason, original, {
      attempts: envelope.attempts ?? 0,
      error: error instanceof Error ? error.message : null,
      exception: error instanceof Error ? error.name : null,
    });
    const headers = kafkaHeaders(annotated);
    headers["bq-original-topic"] = original;
    await this.produce(dlq, annotated, headers, payload.message.key);
    this.notifyDeadLetter({ queue: original, deadLetterQueue: dlq, reason });
  }

  /** Dead-letter a poison record (wrapped), commit it, then report: settle first so `onError` cannot bypass it. */
  private async settlePoison(
    payload: EachMessagePayload,
    cause: unknown,
    envelope: IncomingEnvelope | null,
  ): Promise<void> {
    try {
      await this.deadLetterPoison(payload, cause);
      await this.commit(payload);
    } finally {
      this.report(cause, envelope, payload);
    }
  }

  private async deadLetterPoison(payload: EachMessagePayload, cause: unknown): Promise<void> {
    const dlq = this.options.retryTopics?.dlqTopic ?? null;
    const original = this.originalTopic(payload);
    const attempts = Math.max(headerInt(payload.message.headers, "bq-attempts", 0), 0);
    if (!dlq) {
      // dead-lettering disabled → degrade to commit-and-drop (logged, ADR-0044)
      this.warnTerminalDrop("dead_letter_disabled", payload, bodyIdentifiers(payload.message.value), attempts);
      return;
    }
    this.requireProducer();
    const record = poisonRecord(payload.message.value ?? Buffer.alloc(0), cause, original, attempts);
    const headers = poisonHeaders(record, original, attempts);
    await this.produceRaw(dlq, record, headers, payload.message.key);
    this.notifyDeadLetter({ queue: original, deadLetterQueue: dlq, reason: "poison" });
  }

  private async deadLetterRaw(payload: EachMessagePayload): Promise<void> {
    const dlq = this.options.retryTopics?.dlqTopic ?? null;
    if (!dlq) {
      // a version-gated record with dead-lettering off: committed and dropped, logged (ADR-0044)
      this.warnTerminalDrop("dead_letter_disabled", payload, bodyIdentifiers(payload.message.value), undefined);
      return;
    }
    this.requireProducer();
    const { message } = payload;
    // Forward the original record verbatim (value, key, headers) so the DLQ copy keeps its provenance
    // (Java reference). Only the timestamp is re-stamped.
    const forwarded: KafkaProducerMessage = {
      value: tombstoneSafe(message.value),
      // KafkaJS accepts Buffer / array header values; the published structural type stays string-only.
      headers: copyHeaders(message.headers) as unknown as KafkaProducerMessage["headers"],
      timestamp: String(Date.now()),
    };
    if (message.key !== undefined && message.key !== null) forwarded.key = Buffer.from(message.key);
    await this.options.producer!.send({ topic: dlq, messages: [forwarded] });
    this.notifyDeadLetter({ queue: this.originalTopic(payload), deadLetterQueue: dlq, reason: "" });
  }

  /**
   * The terminal-drop warning (ADR-0044 decision 2): exactly one record through `onWarn`, as `key=value` pairs;
   * `meta_id` / `trace_id` are empty when the body is not an envelope, `attempts` is left out when unknown.
   */
  private warnTerminalDrop(
    reason: TerminalDropReason,
    payload: EachMessagePayload,
    ids: IncomingEnvelope | { metaId: string; traceId: string },
    attempts: number | undefined,
  ): void {
    let metaId: unknown;
    let traceId: unknown;
    if ("metaId" in ids) {
      ({ metaId, traceId } = ids);
    } else {
      metaId = (ids.meta as { id?: unknown } | null | undefined)?.id;
      traceId = ids.trace_id;
    }
    const fields = [
      `reason=${reason}`,
      `meta_id=${typeof metaId === "string" ? metaId : ""}`,
      `trace_id=${typeof traceId === "string" ? traceId : ""}`,
      `queue=${this.originalTopic(payload)}`,
    ];
    if (attempts !== undefined) fields.push(`attempts=${attempts}`);
    try {
      this.warn(`BabelQueue: terminal drop, no dead-letter topic is configured: ${fields.join(" ")}`);
    } catch {
      // a failing warning sink must never reach the settle path (a throw here would skip or unwind the settlement)
    }
  }

  /** Call the dead-letter observer without letting it affect settlement: a throw or a rejection is logged, not propagated. */
  private notifyDeadLetter(event: DeadLetterEvent): void {
    const observer = this.options.deadLetterObserver;
    if (!observer) return;
    const warn = (error: unknown): void => console.warn(`BabelQueue: dead-letter observer failed: ${String(error)}`);
    try {
      const returned = observer(event);
      if (isThenable(returned)) returned.then(undefined, warn);
    } catch (error) {
      warn(error);
    }
  }

  /**
   * Republish an envelope. The consumed record's key is carried over byte-for-byte (an empty key stays
   * empty); a null/absent key is left off the record, never synthesised. Partition equality is not
   * guaranteed.
   */
  private async produce(
    topic: string,
    envelope: Envelope,
    headers: { [key: string]: string },
    key?: Buffer | null,
  ): Promise<void> {
    await this.produceRaw(topic, EnvelopeCodec.encode(envelope), headers, key);
  }

  private async produceRaw(
    topic: string,
    value: string,
    headers: { [key: string]: string },
    key?: Buffer | null,
  ): Promise<void> {
    this.requireProducer();
    const record: KafkaProducerMessage = { value, headers, timestamp: String(Date.now()) };
    if (key !== undefined && key !== null) record.key = Buffer.from(key);
    await this.options.producer!.send({ topic, messages: [record] });
  }

  private async commit(payload: EachMessagePayload): Promise<void> {
    await this.consumer.commitOffsets([
      { topic: payload.topic, partition: payload.partition, offset: (Number(payload.message.offset) + 1).toString() },
    ]);
  }

  private originalTopic(payload: EachMessagePayload): string {
    return headerString(payload.message.headers, "bq-original-topic") ?? payload.topic;
  }

  private requireProducer(): void {
    if (!this.options.producer) {
      throw new BabelQueueError("This Kafka consumer needs a producer to republish (retry/DLQ).");
    }
  }

  /**
   * Hand a failure to the user's `onError` callback. Callers invoke this only AFTER the record has been
   * settled (dead-lettered / retried and committed). A callback that throws synchronously, or returns a
   * promise that later rejects (an `async` function is assignable to the `void` callback type), is
   * swallowed here so user code can never bypass settlement or stop the consumer.
   */
  private report(error: unknown, envelope: IncomingEnvelope | null, payload: EachMessagePayload): void {
    try {
      const returned: unknown = this.options.onError?.(error, envelope, payload);
      if (isThenable(returned)) {
        // An async callback's rejection would otherwise surface as an unhandled rejection.
        returned.then(undefined, () => undefined);
      }
    } catch {
      // user callback failure must not escape the consume loop
    }
  }
}

/** The partition-flow control of a kafkajs consumer: `pause` / `resume` hold fetching for the given partitions. */
export interface KafkaPauseClient {
  pause(topics: { topic: string; partitions?: number[] }[]): void;
  resume(topics: { topic: string; partitions?: number[] }[]): void;
}

/** What {@link RetryReinjector} needs from a kafkajs consumer: manual commit, `seek`, `pause` and `resume`. */
export type KafkaReinjectClient = KafkaConsumerClient & KafkaSeekClient & KafkaPauseClient;

export interface RetryReinjectorOptions {
  /** Writes the record back to its work topic. */
  producer: KafkaProducerClient;
  /** The topology whose `<topic>.retry.<n>` tiers this process re-injects from. */
  retryTopics: RetryTopics;
  /** Called with a re-inject failure (a broker write that was not acknowledged); the offset stays uncommitted. */
  onError?: (error: unknown, payload: EachMessagePayload) => void;
  /** Current time in epoch milliseconds. Injectable for tests. */
  clock?: () => number;
  /** Runs `fn` after `ms` and returns a cancel function. Injectable for tests; defaults to `setTimeout`. */
  schedule?: (fn: () => void, ms: number) => () => void;
}

/**
 * A forwarded record's value, byte-for-byte. A null value (a tombstone) stays null: kafkajs accepts it,
 * while the published `KafkaProducerMessage.value` type (`Buffer | string`) predates tombstone forwarding and is
 * deliberately not widened (that would break custom producer wrappers at compile time).
 */
function tombstoneSafe(value: Buffer | null | undefined): Buffer {
  return (value ?? null) as unknown as Buffer;
}

const defaultSchedule = (fn: () => void, ms: number): (() => void) => {
  const timer = setTimeout(fn, ms);
  return () => clearTimeout(timer);
};

/**
 * Re-inject consumer for the retry tiers (broker-bindings.md section 6.4, ADR-0034 sections 5-7).
 *
 * A failed record is republished by {@link KafkaConsumer} to `<topic>.retry.<n>` with `bq-delay` and
 * `bq-original-topic`; nothing delivers it back to the work topic by itself. This consumer does: subscribe it to
 * {@link RetryReinjector.topics} (its own consumer group) and `run()` it. For every record it
 *
 *  1. computes the due time `record.timestamp + tier_ms` (the tier comes from the topic, never from `bq-delay`),
 *     clamped to `[now, now + tier_ms]` as of the FIRST time the record is seen, and pins that due time per
 *     (topic, partition, offset) until the record is committed (one pinned record per partition; a record at another
 *     offset replaces a stale pin left behind by a rebalance). A future-dated timestamp therefore holds the
 *     partition for at most one tier in total: re-delivery after the resume does not re-clamp against a fresh `now`;
 *  2. when the record is not yet due, `seek`s back to it and `pause`s that partition until it is, so the poll loop
 *     keeps running (heartbeats, other partitions) instead of being blocked;
 *  3. when due, writes the value and key to `bq-original-topic` byte-for-byte - no decode, no re-encode, no
 *     `attempts` change (an undecodable record is carried as-is) - minus the `bq-delay` / `bq-original-topic`
 *     headers (the others, `traceparent` included, are kept) and commits the offset only after the broker
 *     acknowledged the write. A failed write is not committed (at-least-once).
 *
 * Operational notes (ADR-0034 A6): create the retry topics with `message.timestamp.type=LogAppendTime`
 * (SHOULD), so the due time is the broker's append time and not a producer clock; and give them a retention longer
 * than the largest tier.
 */
export class RetryReinjector {
  private readonly clock: () => number;
  private readonly schedule: (fn: () => void, ms: number) => () => void;
  private readonly timers = new Map<string, () => void>();
  /**
   * First-seen due time (epoch ms) of the record held on each partition, keyed `topic\0partition`;
   * dropped on commit. One entry per partition: a record with a different offset replaces it, so an
   * entry stranded by a rebalance (the partition moved away before the commit) cannot accumulate.
   */
  private readonly dueAt = new Map<string, { offset: string; due: number }>();

  constructor(
    private readonly consumer: KafkaReinjectClient,
    private readonly options: RetryReinjectorOptions,
  ) {
    this.clock = options.clock ?? Date.now;
    this.schedule = options.schedule ?? defaultSchedule;
  }

  /** The retry topics to subscribe this consumer to (`<topic>.retry.1` ... `<topic>.retry.<N>`). */
  get topics(): string[] {
    return this.options.retryTopics.tiers.map((tier) => tier.topic);
  }

  /** Start the manual-commit loop (`autoCommit: false`); resolves when the consumer stops. */
  async run(): Promise<void> {
    await this.consumer.run({ autoCommit: false, eachMessage: (payload) => this.handle(payload) });
  }

  /** Cancel the pending resume timers (partitions stay paused; stop the consumer itself afterwards). */
  stop(): void {
    for (const cancel of this.timers.values()) cancel();
    this.timers.clear();
    this.dueAt.clear();
  }

  /** Hold, or re-inject and commit, one retry-topic record. Exposed for testing. */
  async handle(payload: EachMessagePayload): Promise<void> {
    const tier = this.options.retryTopics.tierForTopic(payload.topic);
    if (!tier) {
      throw new BabelQueueError(`Record from "${payload.topic}", which is not one of this topology's retry topics.`);
    }
    const { message } = payload;
    const now = this.clock();
    const stamped = Number(message.timestamp);
    const timestamp = message.timestamp !== undefined && Number.isFinite(stamped) ? stamped : now;
    const partitionKey = `${payload.topic}\u0000${payload.partition}`;
    const pinned = this.dueAt.get(partitionKey);
    let due: number;
    if (pinned !== undefined && pinned.offset === message.offset) {
      due = pinned.due;
    } else {
      due = Math.min(Math.max(timestamp + tier.delayMs, now), now + tier.delayMs);
      this.dueAt.set(partitionKey, { offset: message.offset, due });
    }
    if (due > now) {
      this.hold(payload, due - now);
      return;
    }

    const headers = copyHeaders(message.headers);
    delete headers["bq-delay"];
    delete headers["bq-original-topic"];
    const target = headerString(message.headers, "bq-original-topic") ?? this.options.retryTopics.workTopic;
    const record: KafkaProducerMessage = {
      value: tombstoneSafe(message.value),
      // kafkajs accepts Buffer / array header values; the published structural type stays string-only.
      headers: headers as unknown as KafkaProducerMessage["headers"],
      timestamp: String(this.clock()),
    };
    if (message.key !== undefined && message.key !== null) record.key = Buffer.from(message.key);
    try {
      await this.options.producer.send({ topic: target, messages: [record] });
    } catch (error) {
      try {
        this.options.onError?.(error, payload);
      } catch {
        // a throwing callback must not replace the write failure
      }
      throw error;
    }
    await this.consumer.commitOffsets([
      { topic: payload.topic, partition: payload.partition, offset: (Number(message.offset) + 1).toString() },
    ]);
    if (this.dueAt.get(partitionKey)?.offset === message.offset) this.dueAt.delete(partitionKey);
  }

  /** Rewind to the held record and pause its partition for `waitMs`, then resume (one timer per partition). */
  private hold(payload: EachMessagePayload, waitMs: number): void {
    const { topic, partition, message } = payload;
    const key = `${topic}\u0000${partition}`;
    this.consumer.seek({ topic, partition, offset: message.offset });
    this.consumer.pause([{ topic, partitions: [partition] }]);
    this.timers.get(key)?.();
    this.timers.set(
      key,
      this.schedule(() => {
        this.timers.delete(key);
        this.consumer.resume([{ topic, partitions: [partition] }]);
      }, waitMs),
    );
  }
}
