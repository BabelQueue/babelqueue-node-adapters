/**
 * Azure Service Bus adapter for BabelQueue.
 *
 * A canonical-envelope **publisher** and a URN-routed **consumer** over Azure Service
 * Bus, so an ASB-based Node service speaks the same contract (envelope shape, URN
 * identity, trace propagation) as the .NET, Java, Python and Go SDKs.
 *
 *     import { ServiceBusClient } from "@azure/service-bus";
 *     import { AsbPublisher, AsbConsumer } from "@babelqueue/azure-service-bus";
 *
 *     const client = new ServiceBusClient(connectionString);
 *     await new AsbPublisher(client.createSender("orders"))
 *       .publish("urn:babel:orders:created", { order_id: 1042 });
 *
 *     const consumer = new AsbConsumer(client.createReceiver("orders"), {
 *       "urn:babel:orders:created": async (env) => { ... },
 *     });
 *     await consumer.run();
 *
 * This implements §4 of the broker-bindings contract: the canonical envelope is the
 * message body, projected onto native Service Bus fields (`subject` = URN,
 * `correlationId` = trace_id, `messageId` = meta.id, plus the `bq-` application
 * properties). The envelope is unchanged (`schema_version` stays 1); ASB is purely
 * additive. Retry is broker-native — a failed handler `abandon`s the message, so it is
 * redelivered and `deliveryCount` is incremented; the authoritative attempt count is the
 * native `deliveryCount`, surfaced to handlers as `attempts = deliveryCount − 1`.
 *
 * **Version gate (§4.7, ADR-0037 decision 1).** Before the body is decoded the consumer reads the `bq-schema-version`
 * application property. A missing or blank value (empty or only ASCII whitespace) changes nothing;
 * the string `"1"` and the integral number `1` (what the producer writes) decode; any other value
 * or type (`"2"`, `"x"`, `"01"`, `2`, `1.5`, ...) rejects the message undecoded (`onError` with an empty
 * envelope) and settles it on its **first delivery**: never decoded, never given to a handler or `onUnknownUrn`,
 * never retried. With a `deadLetterSender` (`<queue>.dlq`) the body, byte for byte and without a `dead_letter`
 * block, is sent there and the message completed only after the send succeeded (a failed send abandons it, so
 * the write is tried again); without one it is left to the **native** mechanism — an explicit `deadLetterMessage`
 * (reason `unsupported schema version`) into `$DeadLetterQueue`, or `abandon` when the receiver cannot dead-letter.
 * This consumer has no unknown-URN strategy option and an `onUnknownUrn` hook never applies here: it behaves as `fail`.
 *
 * **Poison (ADR-0037 decision 2, ADR-0035).** A body that does not decode into a valid envelope is never given
 * to a handler. With a `deadLetterSender` the ADR-0035 record (`reason: "poison"`, built with the core's
 * `buildPoisonRecord`) is sent to `<queue>.dlq` and the message completed only after the send; without one it is
 * abandoned, so `MaxDeliveryCount` moves it to the native dead-letter sub-queue.
 *
 * **Out-of-band headers (ADR-0028).** A `headers` carrier (e.g. a W3C `traceparent` for cross-hop
 * span linkage) rides as additional native `applicationProperties` beside the contract `bq-*`
 * properties — the contract properties win a key collision (merge-not-clobber), blanks dropped. On
 * consume the inbound `applicationProperties` are surfaced as a `Record<string,string>` so the
 * core's `otel` extract sees the `traceparent` and links the consumer span as a child. A
 * header-less publish is byte-identical. GR-1: the wire envelope body is never touched.
 */

import {
  BabelQueueError,
  EnvelopeCodec,
  SCHEMA_VERSION,
  UnknownUrnError,
  annotate,
  buildPoisonRecord,
  hasLoneSurrogateEscape,
} from "@babelqueue/core";
import type { DeadLetterEvent, DeadLetterObserver, Envelope, HeaderCarrier, IncomingEnvelope } from "@babelqueue/core";

import { sanitizeHeaders } from "./headers.js";
import { hasLoneSurrogateUnit } from "./lone-surrogate-unit.js";

// --- Minimal Service Bus shapes (a structural subset of @azure/service-bus) -----

/** A message to send (structural subset of @azure/service-bus `ServiceBusMessage`). */
export interface AsbMessage {
  body: unknown;
  subject?: string;
  correlationId?: string;
  messageId?: string;
  contentType?: string;
  applicationProperties?: { [key: string]: number | boolean | string | Date | null };
  scheduledEnqueueTimeUtc?: Date;
}

/** A received message (structural subset of @azure/service-bus `ServiceBusReceivedMessage`). */
export interface AsbReceivedMessage {
  body: unknown;
  contentType?: string;
  subject?: string;
  correlationId?: string;
  messageId?: string;
  deliveryCount?: number;
  applicationProperties?: { [key: string]: unknown };
  /**
   * Optional (a `ServiceBusReceivedMessage` has it, `readonly _rawAmqpMessage: AmqpAnnotatedMessage`): the raw AMQP
   * message the SDK decoded this one from. Its `body` is rhea's undecoded view: for a data section a
   * `Section { typecode: 0x75, content: Buffer }` (`content` an array of Buffers when there are several sections), for an
   * amqp-value section the plain value itself (rhea does not wrap an amqp-value: a string or a Buffer), whereas {@link body} is the SDK's JSON-parsed view (unless the receiver
   * was created with `skipParsingBodyAsJson: true`). The consumer reads the exact bytes from here.
   */
  _rawAmqpMessage?: { body?: unknown; bodyType?: string };
}

/**
 * The subset of the Service Bus sender this adapter calls. A `ServiceBusSender` from
 * `@azure/service-bus` satisfies it structurally; a fake satisfies it in tests.
 */
export interface AsbSender {
  entityPath: string;
  sendMessages(message: AsbMessage): Promise<void>;
  scheduleMessages(message: AsbMessage, scheduledEnqueueTimeUtc: Date): Promise<bigint[]>;
}

/**
 * The subset of the Service Bus receiver this adapter calls. A `ServiceBusReceiver`
 * from `@azure/service-bus` satisfies it structurally; a fake satisfies it in tests.
 */
export interface AsbReceiver {
  /** Optional (a `ServiceBusReceiver` has it): the entity this receiver reads, the default `original_queue` of a poison record. */
  entityPath?: string;
  receiveMessages(maxMessageCount: number, options?: { maxWaitTimeInMs?: number }): Promise<AsbReceivedMessage[]>;
  completeMessage(message: AsbReceivedMessage): Promise<void>;
  abandonMessage(message: AsbReceivedMessage): Promise<void>;
  /**
   * Move a message to the entity's dead-letter sub-queue. A `ServiceBusReceiver` from
   * `@azure/service-bus` provides it. Optional so existing structural implementations keep
   * compiling; a receiver without it cannot dead-letter, so an unsupported-schema-version
   * message degrades to `abandonMessage` (the broker's `MaxDeliveryCount` then dead-letters it).
   */
  deadLetterMessage?(
    message: AsbReceivedMessage,
    options?: { deadLetterReason?: string; deadLetterErrorDescription?: string },
  ): Promise<void>;
}

/** Blank = empty or only ASCII whitespace (space, \t, \n, \v, \f, \r) — not `String.prototype.trim()`'s wider set. */
const BLANK_ASCII = /^[ \t\n\v\f\r]*$/;

/**
 * Reported (and the message abandoned, never completed) when a DLQ record cannot be written byte-faithfully: the receiver
 * parsed the body and the message exposes no raw AMQP view to recover the bytes from. Only a receiver or SDK build that
 * hides both is affected; `skipParsingBodyAsJson: true` always delivers exact bytes.
 */
const UNKNOWN_BODY_BYTES =
  "The message body was already parsed from JSON by the receiver and the message exposes no raw AMQP body, so its exact bytes are " +
  "unknown and no DLQ record is written. Create the receiver with skipParsingBodyAsJson: true.";

/** Reason recorded on a message dead-lettered by the version gate. */
const UNSUPPORTED_SCHEMA_VERSION_REASON = "unsupported schema version";

/** Longest rejected value echoed into reports; Service Bus caps the dead-letter description at 4096 chars. */
const MAX_REPORTED_SCHEMA_VERSION_LENGTH = 64;

/**
 * The `bq-schema-version` application property rendered for reporting when it is present, non-blank
 * and not the supported version (compared against the core's `SCHEMA_VERSION`). The string must be
 * exactly `"1"` (`"01"`, `" 1"`, `"1.0"` are rejected, never trimmed); blank means the empty string
 * or only ASCII whitespace (the same set in every SDK, GR-5), while NBSP, U+0085, U+FEFF, U+3000
 * and the like are not blank. AMQP-typed numbers are accepted when they are the integer 1 (a JS
 * `number`, or the `bigint` an int64 may surface as); every other number or type is rejected.
 * `undefined` when the message may be decoded.
 */
function unsupportedSchemaVersion(message: AsbReceivedMessage): string | undefined {
  const raw = message.applicationProperties?.["bq-schema-version"];
  if (raw == null) return undefined;
  if (typeof raw === "string") {
    if (BLANK_ASCII.test(raw)) return undefined;
    return raw === String(SCHEMA_VERSION) ? undefined : raw;
  }
  if (typeof raw === "number") return raw === SCHEMA_VERSION ? undefined : String(raw);
  if (typeof raw === "bigint") return raw === BigInt(SCHEMA_VERSION) ? undefined : String(raw);
  return `${typeof raw}:${String(raw)}`;
}

// --- Native projection (contract §4.2–§4.3) ------------------------------------

/**
 * Project the envelope's contract fields onto a native Service Bus message — `subject`
 * = URN, `correlationId` = trace_id, `messageId` = meta.id, plus the `bq-` application
 * properties. The body stays authoritative.
 *
 * When `extra` is given, those out-of-band headers (e.g. a W3C `traceparent`, ADR-0028) are merged
 * into `applicationProperties` **first**, then the contract `bq-*` properties are written so they
 * always win a key collision (merge-not-clobber); blank keys/values are dropped. GR-1: the wire
 * envelope body is never touched.
 */
export function toServiceBusMessage(envelope: Envelope, extra?: HeaderCarrier | null): AsbMessage {
  const applicationProperties: { [key: string]: number | boolean | string } = {};
  // Out-of-band riders go in first so the contract bq-* properties below win any key collision.
  for (const [key, value] of Object.entries(sanitizeHeaders(extra))) applicationProperties[key] = value;
  if (envelope.meta.schema_version != null) {
    applicationProperties["bq-schema-version"] = envelope.meta.schema_version;
  }
  if (envelope.meta.lang) applicationProperties["bq-source-lang"] = envelope.meta.lang;
  if (envelope.meta.created_at != null) {
    applicationProperties["bq-created-at"] = envelope.meta.created_at;
  }

  const message: AsbMessage = {
    // Bytes, never a string: `@azure/service-bus` JSON-encodes every body that is not a Buffer / Uint8Array, so a
    // string would reach the wire as a quoted JSON string literal and the other SDKs would not read an envelope (GR-5).
    body: Buffer.from(EnvelopeCodec.encode(envelope), "utf8"),
    contentType: "application/json",
  };
  if (envelope.job) message.subject = envelope.job;
  if (envelope.trace_id) message.correlationId = envelope.trace_id;
  if (envelope.meta.id) message.messageId = envelope.meta.id;
  if (Object.keys(applicationProperties).length > 0) {
    message.applicationProperties = applicationProperties;
  }
  return message;
}

/**
 * Read a received message's `applicationProperties` back into a flat {@link HeaderCarrier},
 * stringifying values defensively. Returns an empty object when there are none. Both the contract
 * `bq-*` properties and any out-of-band rider (e.g. `traceparent`) surface — the core's `otel`
 * extract reads only the keys it knows.
 */
export function headersOf(message: AsbReceivedMessage): HeaderCarrier {
  const props = message.applicationProperties;
  const out: HeaderCarrier = {};
  if (!props) return out;
  for (const key of Object.keys(props)) {
    const value = props[key];
    if (value == null) continue;
    const s = String(value);
    if (s !== "") out[key] = s;
  }
  return out;
}

// --- Publisher -----------------------------------------------------------------

/** Options for {@link AsbPublisher.publish}. */
export interface PublishOptions {
  /** Reuse an existing trace id (trace continuation). */
  traceId?: string;
  /** Schedule native delayed delivery this many milliseconds from now (`scheduledEnqueueTimeUtc`). */
  delayMs?: number;
  /**
   * Out-of-band transport headers carried as native `applicationProperties` beside the contract
   * `bq-*` properties (ADR-0028) — e.g. a W3C `traceparent` written by `@babelqueue/core/otel`'s
   * `publish`. The contract properties win a key collision; an empty/omitted carrier leaves the
   * message unchanged.
   */
  headers?: HeaderCarrier;
}

/**
 * Options for {@link AsbPublisher.publishEnvelope}: {@link PublishOptions} minus `traceId`
 * (a ready envelope already carries its own `trace_id`).
 */
export type PublishEnvelopeOptions = Omit<PublishOptions, "traceId">;

/** Sends canonical-envelope messages to one Service Bus entity with the §4 native projection. */
export class AsbPublisher {
  constructor(private readonly sender: AsbSender) {}

  /**
   * Build the canonical envelope for `(urn, data)`, send it with the native projection,
   * and return the message id (`meta.id`). A positive `delayMs` schedules native delayed
   * delivery.
   */
  async publish(
    urn: string,
    data: Record<string, unknown>,
    options: PublishOptions = {},
  ): Promise<string> {
    const envelope = EnvelopeCodec.make(urn, data, {
      queue: this.sender.entityPath,
      traceId: options.traceId,
    });
    return this.publishEnvelope(envelope, { delayMs: options.delayMs, headers: options.headers });
  }

  /**
   * Send an already-built envelope exactly as given — `meta.id`, `trace_id` and any extension are
   * encoded untouched, never rebuilt — with the §4 native projection and the out-of-band
   * `headers`. A positive `delayMs` schedules native delayed delivery. Returns the message id
   * (`meta.id`). This is the target for `@babelqueue/core/otel`'s `publish` send callback, so the
   * producer span's `messaging.message.id` equals the wire `meta.id`.
   */
  async publishEnvelope(envelope: Envelope, options: PublishEnvelopeOptions = {}): Promise<string> {
    const message = toServiceBusMessage(envelope, options.headers);

    if (options.delayMs != null && options.delayMs > 0) {
      message.applicationProperties = { ...message.applicationProperties, "bq-delay": options.delayMs };
      await this.sender.scheduleMessages(message, new Date(Date.now() + options.delayMs));
    } else {
      await this.sender.sendMessages(message);
    }
    return envelope.meta.id;
  }
}

// --- Consumer ------------------------------------------------------------------

/**
 * The exact bytes held by the raw AMQP body (`_rawAmqpMessage.body`), or `undefined` when it is absent or has a shape this
 * adapter does not read. rhea hands over a decoded section as `{ typecode, content }`:
 * - `0x75` (data): `content` is the `Buffer` received; several data sections arrive as an array of Buffers, which are
 *   concatenated (the AMQP body is the sequence of the sections' bytes);
 * - an amqp-value is not wrapped by rhea: it arrives as the plain value, a string (its UTF-8 bytes) or a Buffer (its bytes);
 * - `0x77` `{ typecode, content }` (defensive only, not a shape rhea produces): a string or binary `content` is read the same way;
 * - `0x76` (amqp-sequence) and everything else are unknown.
 * Unknown shapes leave the bytes unknown, and
 * the caller falls back to `message.body` (then to the safe path: report and abandon).
 */
function rawAmqpBodyBytes(message: AsbReceivedMessage): Uint8Array | undefined {
  let raw: unknown;
  try {
    raw = message._rawAmqpMessage?.body;
  } catch {
    return undefined;
  }
  return sectionBytes(raw);
}

function sectionBytes(raw: unknown): Uint8Array | undefined {
  if (raw instanceof Uint8Array) return raw;
  if (typeof raw === "string") return Buffer.from(raw, "utf8");
  if (raw === null || typeof raw !== "object") return undefined;
  const { typecode, content } = raw as { typecode?: unknown; content?: unknown };
  if (typecode === 0x75) {
    if (content instanceof Uint8Array) return content;
    if (Array.isArray(content) && content.length > 0 && content.every((part) => part instanceof Uint8Array)) {
      return Buffer.concat(content as Uint8Array[]);
    }
    return undefined;
  }
  if (typecode === 0x77) {
    if (typeof content === "string") return Buffer.from(content, "utf8");
    if (content instanceof Uint8Array) return content;
  }
  return undefined;
}

/**
 * The exact bytes of a received body, or `undefined` when they are not known. `@azure/service-bus` parses a data-section
 * body that holds valid JSON into an object / array / number unless the receiver is created with
 * `skipParsingBodyAsJson: true`, so `message.body` alone may have lost the original bytes (whitespace, number forms,
 * key order). The raw AMQP message the SDK keeps (`_rawAmqpMessage`) still holds them, so it is read first (see
 * {@link rawAmqpBodyBytes} for the rhea section shapes). Otherwise a
 * string `message.body` is its UTF-8 encoding, a `Buffer` / `Uint8Array` (a binary body, or any body with
 * `skipParsingBodyAsJson: true`) is returned as is, and an empty body is no bytes. A body that was parsed and has no raw
 * view has no known bytes.
 */
function bodyBytes(message: AsbReceivedMessage): Uint8Array | undefined {
  const raw = rawAmqpBodyBytes(message);
  if (raw !== undefined) return raw;
  const body = message.body;
  if (body == null) return new Uint8Array(0);
  if (typeof body === "string") {
    // A string holding a lone surrogate code unit has no UTF-8 form: Buffer.from(body) would substitute U+FFFD (lossy).
    // It can only come from a default receiver parsing a legacy quoted literal, so the wire bytes are that literal again:
    // JSON.stringify (what the pre-fix SDK sent) writes the unit as an ASCII `\udXXX` escape. The same bytes as the
    // raw-AMQP path (ADR-0035 wrapper via the core helper; no lone unit inside the record, no splice, no U+FFFD).
    return Buffer.from(hasLoneSurrogateUnit(body) ? JSON.stringify(body) : body, "utf8");
  }
  if (body instanceof Uint8Array) return body;
  return undefined;
}

/**
 * Migration step for the double-encoded body that releases before this fix published: `@azure/service-bus` JSON-encoded
 * the envelope *string*, so the data section held a quoted JSON string literal (`"{\"job\":...}"`). Only a body that is
 * a quoted JSON string **and** whose content decodes into a valid envelope is opened (once); anything else, a quoted
 * string that is not an envelope included, is returned unchanged and takes the normal (poison) path. A literal holding a
 * lone surrogate escape is poison too (ADR-0045): it is checked on the outer text, before the unwrap, because an outer
 * `\ud800` becomes a raw lone code unit in the inner text, where the decoder sees no escape.
 */
function unwrapLegacyQuotedEnvelope(text: string): string {
  if (!text.startsWith('"')) return text;
  if (hasLoneSurrogateEscape(text)) return text;
  try {
    const inner: unknown = JSON.parse(text);
    if (typeof inner === "string" && EnvelopeCodec.accepts(EnvelopeCodec.decode(inner))) return inner;
  } catch {
    // not a JSON string literal
  }
  return text;
}

/**
 * The text an envelope is decoded from: the exact bytes when known (the raw AMQP body, or a `skipParsingBodyAsJson: true`
 * receiver's `Buffer`), the string a default receiver parsed out of a legacy quoted literal, or the JSON of an
 * already-parsed body. A legacy double-encoded body is opened by {@link unwrapLegacyQuotedEnvelope} on every path.
 */
function bodyText(message: AsbReceivedMessage): string {
  // A string body that a default receiver parsed out of a legacy quoted literal can hold a raw lone surrogate code unit
  // (the literal's own `\ud800` escape, resolved). It has no UTF-8 form: encoding it below would make it U+FFFD and the
  // body would be delivered (ADR-0045). "" decodes to nothing, so the body is poison.
  if (typeof message.body === "string" && hasLoneSurrogateUnit(message.body)) return "";
  const bytes = bodyBytes(message);
  if (bytes !== undefined) {
    const text = strictUtf8(bytes);
    // Not valid UTF-8 (ADR-0045): "" decodes to nothing, so the body is poison; the DLQ record keeps the original bytes.
    return text === null ? "" : unwrapLegacyQuotedEnvelope(text);
  }
  return JSON.stringify(message.body) ?? "";
}

/** Decodes `bytes` as strict UTF-8 (no U+FFFD substitution, BOM kept), or returns `null` when they are not valid UTF-8. */
function strictUtf8(bytes: Uint8Array): string | null {
  try {
    return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
  } catch {
    return null;
  }
}

/** `orders.dlq` -> `orders`: the queue a DLQ entity belongs to (a name without the suffix is kept). */
function stripDlqSuffix(entityPath: string): string {
  return entityPath.endsWith(".dlq") && entityPath.length > 4 ? entityPath.slice(0, -4) : entityPath;
}

/**
 * A URN handler. Receives the validated envelope, the raw Service Bus message, and the out-of-band
 * {@link HeaderCarrier} read from the message's `applicationProperties` (empty when there are none).
 * Pass `headers` to `@babelqueue/core/otel`'s `wrapHandler` to link the consumer span as a child of
 * the producer span (ADR-0028).
 */
export type BabelHandler = (envelope: Envelope, message: AsbReceivedMessage, headers: HeaderCarrier) => unknown | Promise<unknown>;

/** A map of URN → handler. */
export type BabelHandlers = Record<string, BabelHandler>;

/** Options for {@link AsbConsumer}. */
export interface AsbConsumerOptions {
  /** Called instead of erroring when a message's URN has no handler (then the message is completed). */
  onUnknownUrn?: (envelope: IncomingEnvelope, message: AsbReceivedMessage) => unknown | Promise<unknown>;
  /** Called for a non-conformant envelope, an unmapped URN (no `onUnknownUrn`), or a throwing handler. The loop never stops. */
  onError?: (error: unknown, envelope: IncomingEnvelope, message: AsbReceivedMessage) => void;
  /** Max messages per receive (default 10). */
  maxMessages?: number;
  /** Max time to wait for a batch, in ms. */
  maxWaitTimeInMs?: number;
  /**
   * A sender on the cross-language `<queue>.dlq` entity (an ordinary Service Bus queue, §4.5); opt-in, default
   * none. With it a poison body (the ADR-0035 record) and a version-gated delivery (the raw body) are written
   * there and the source message is completed only after the send succeeded. Without it they are left to the
   * entity's native mechanism (`MaxDeliveryCount` / `$DeadLetterQueue`).
   */
  deadLetterSender?: AsbSender;
  /**
   * The queue this consumer reads, written to `dead_letter.original_queue` of a poison record. Defaults to the
   * receiver's `entityPath`, else the {@link deadLetterSender} entity path without its `.dlq` suffix.
   */
  queue?: string;
  /**
   * Called once per dead-letter the SDK itself carried out (ADR-0039 section 5.1), after it is confirmed:
   * - a record written through {@link deadLetterSender} (the ADR-0035 poison record, `reason` `poison`; a version-gated
   *   raw body, empty `reason`), after the send succeeded: `deadLetterQueue` is the sender's entity path;
   * - the SDK-initiated native dead-letter of a version-gated delivery (no `deadLetterSender`), when the receiver has
   *   `deadLetterMessage` and the call succeeded: `deadLetterQueue` and `reason` are empty (the broker's own
   *   `$DeadLetterQueue`, no further attribute).
   *
   * It is NOT called for a failed send or a failed `deadLetterMessage`, for the abandon fallback of a receiver without
   * `deadLetterMessage`, for a poison body without a `deadLetterSender` (abandoned; `MaxDeliveryCount` decides), or
   * for a dead-letter the broker performs on its own. An error thrown, or a promise rejected, by the observer is logged
   * (`console.warn`) and never changes the settle outcome.
   */
  deadLetterObserver?: DeadLetterObserver;
}

/**
 * Receives from a Service Bus entity (PeekLock), decodes + validates each message, routes
 * it to the handler for its URN, and completes it on success. A throwing handler abandons
 * the message — the broker redelivers it and increments `deliveryCount` (at-least-once);
 * `attempts` is reconciled to `deliveryCount − 1` for the handler.
 */
export class AsbConsumer {
  constructor(
    private readonly receiver: AsbReceiver,
    private readonly handlers: BabelHandlers,
    private readonly options: AsbConsumerOptions = {},
  ) {}

  /** Receive one batch, route each message, settle each. Returns the batch size. */
  async poll(): Promise<number> {
    const messages = await this.receiver.receiveMessages(
      this.options.maxMessages ?? 10,
      this.options.maxWaitTimeInMs != null ? { maxWaitTimeInMs: this.options.maxWaitTimeInMs } : undefined,
    );
    for (const message of messages) {
      await this.handle(message);
    }
    return messages.length;
  }

  /** Poll until `signal` aborts. */
  async run(signal?: AbortSignal): Promise<void> {
    while (signal?.aborted !== true) {
      await this.poll();
    }
  }

  private async handle(message: AsbReceivedMessage): Promise<void> {
    // §4.7: gate on bq-schema-version before the body is decoded; settled on the first delivery (ADR-0037).
    const rejectedVersion = unsupportedSchemaVersion(message);
    if (rejectedVersion !== undefined) {
      const reported =
        rejectedVersion.length > MAX_REPORTED_SCHEMA_VERSION_LENGTH
          ? `${rejectedVersion.slice(0, MAX_REPORTED_SCHEMA_VERSION_LENGTH)}...`
          : rejectedVersion;
      const description = `Rejected a message from Azure Service Bus with unsupported bq-schema-version "${reported}" (supported: ${SCHEMA_VERSION}).`;
      await this.settleVersionGated(message, description);
      return;
    }

    const envelope = EnvelopeCodec.decode(bodyText(message));

    // attempts = max(current, deliveryCount − 1): deliveryCount (1-based) is the native
    // redelivery floor; the max never lowers a higher body count republished from another SDK.
    const deliveryCount = typeof message.deliveryCount === "number" ? message.deliveryCount : 0;
    const native = deliveryCount - 1;
    const current = typeof envelope.attempts === "number" ? envelope.attempts : 0;
    if (native > current) {
      envelope.attempts = native;
    }

    if (!EnvelopeCodec.accepts(envelope)) {
      await this.settlePoison(
        message,
        envelope,
        new BabelQueueError("Rejected a non-conformant BabelQueue envelope from Azure Service Bus."),
      );
      return;
    }

    const urn = EnvelopeCodec.urn(envelope);
    const handler = this.handlers[urn];
    if (!handler) {
      if (this.options.onUnknownUrn) {
        await this.options.onUnknownUrn(envelope, message);
        await this.receiver.completeMessage(message);
      } else {
        this.options.onError?.(new UnknownUrnError(urn), envelope, message);
        await this.receiver.abandonMessage(message);
      }
      return;
    }

    try {
      await handler(envelope, message, headersOf(message));
      await this.receiver.completeMessage(message);
    } catch (error) {
      // Abandon releases the lock — the broker redelivers and increments deliveryCount.
      this.options.onError?.(error, envelope, message);
      await this.receiver.abandonMessage(message);
    }
  }

  /**
   * Version-gated delivery (ADR-0037 decision 1): with a {@link AsbConsumerOptions.deadLetterSender} the raw body goes
   * to `<queue>.dlq` and the message is completed only after the send (a failed send is reported and the message
   * abandoned); without one it is reported and left to the native mechanism.
   */
  private async settleVersionGated(message: AsbReceivedMessage, description: string): Promise<void> {
    const sender = this.options.deadLetterSender;
    if (sender === undefined) {
      const deadLetter = this.receiver.deadLetterMessage?.bind(this.receiver);
      this.options.onError?.(
        new BabelQueueError(
          deadLetter ? description : `${description} The receiver has no deadLetterMessage; degraded to abandon.`,
        ),
        {},
        message,
      );
      if (deadLetter) {
        await deadLetter(message, {
          deadLetterReason: UNSUPPORTED_SCHEMA_VERSION_REASON,
          deadLetterErrorDescription: description,
        });
        // The SDK-initiated native dead-letter, confirmed: `$DeadLetterQueue` is the broker's own, so no queue name.
        this.notifyDeadLetter({ queue: this.sourceQueue(undefined), deadLetterQueue: "", reason: "" });
      } else {
        await this.receiver.abandonMessage(message);
      }
      return;
    }
    this.options.onError?.(new BabelQueueError(description), {}, message);
    try {
      const bytes = bodyBytes(message);
      if (bytes === undefined) throw new BabelQueueError(UNKNOWN_BODY_BYTES);
      // Bytes, never a string: the SDK would JSON-encode a string into a quoted literal.
      const record: AsbMessage = { body: Buffer.from(bytes) };
      if (message.contentType !== undefined) record.contentType = message.contentType;
      await sender.sendMessages(record);
    } catch (writeError) {
      this.options.onError?.(writeError, {}, message);
      await this.receiver.abandonMessage(message); // unsettled: redelivered, the gate rejects it again, the write is retried
      return;
    }
    this.notifyDeadLetter({ queue: this.sourceQueue(sender), deadLetterQueue: sender.entityPath, reason: "" });
    await this.receiver.completeMessage(message);
  }

  /**
   * Poison body (ADR-0037 decision 2): with a {@link AsbConsumerOptions.deadLetterSender} the ADR-0035 record goes to
   * `<queue>.dlq` and the message is completed only after the send (a failed send is reported and the message
   * abandoned); without one it is reported and abandoned, so `MaxDeliveryCount` moves it to the native sub-queue.
   */
  private async settlePoison(message: AsbReceivedMessage, envelope: IncomingEnvelope, error: BabelQueueError): Promise<void> {
    this.options.onError?.(error, envelope, message);
    const sender = this.options.deadLetterSender;
    if (sender === undefined) {
      await this.receiver.abandonMessage(message);
      return;
    }
    try {
      const delivered = Math.max(0, (typeof message.deliveryCount === "number" ? message.deliveryCount : 1) - 1); // informational
      const original = this.options.queue ?? this.receiver.entityPath ?? stripDlqSuffix(sender.entityPath);
      const deadLetter = annotate({ attempts: delivered } as unknown as Envelope, "poison", original, {
        attempts: delivered,
        error: error.message,
        exception: error.name,
      }).dead_letter;
      const bytes = bodyBytes(message);
      if (bytes === undefined) throw new BabelQueueError(UNKNOWN_BODY_BYTES);
      const record = buildPoisonRecord(bytes, JSON.stringify(deadLetter));
      // Bytes, never a string: the SDK would JSON-encode a string into a quoted literal.
      await sender.sendMessages({ body: Buffer.from(record, "utf8"), contentType: "application/json" });
    } catch (writeError) {
      this.options.onError?.(writeError, envelope, message);
      await this.receiver.abandonMessage(message);
      return;
    }
    this.notifyDeadLetter({ queue: this.sourceQueue(sender), deadLetterQueue: sender.entityPath, reason: "poison" });
    await this.receiver.completeMessage(message);
  }

  /** The source queue of a dead-letter: the configured queue, else the receiver's entity path, else the DLQ entity without `.dlq`. */
  private sourceQueue(sender: AsbSender | undefined): string {
    return this.options.queue ?? this.receiver.entityPath ?? (sender === undefined ? "" : stripDlqSuffix(sender.entityPath));
  }

  /** Call the dead-letter observer without letting it affect settlement: a throw or a rejection is logged, not propagated. */
  private notifyDeadLetter(event: DeadLetterEvent): void {
    const observer = this.options.deadLetterObserver;
    if (!observer) return;
    const warn = (error: unknown): void => console.warn(`BabelQueue: dead-letter observer failed: ${String(error)}`);
    try {
      const returned = observer(event);
      if (returned && typeof returned.then === "function") returned.then(undefined, warn);
    } catch (error) {
      warn(error);
    }
  }
}
