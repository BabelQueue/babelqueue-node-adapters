import assert from "node:assert/strict";
import { test } from "node:test";

import { EnvelopeCodec, UnknownUrnError, UnknownUrnStrategy } from "@babelqueue/core";
import type { DeadLetterEvent, DeadLetterObserver, Envelope } from "@babelqueue/core";

import {
  ArtemisConsumer,
  ArtemisPublisher,
  artemisMessage,
  messageBody,
  JMS_TYPE_KEY,
  SCHEDULED_DELIVERY_KEY,
  type AmqpDelivery,
  type AmqpEventContext,
  type AmqpLinkEventContext,
  type AmqpMessage,
  type AmqpReceiver,
  type AmqpSender,
  type BabelHandlers,
} from "../src/index.js";
import { publish as otelPublish } from "@babelqueue/core/otel";

import { producerMessageId, recordingTracer } from "../../../test-support/otel.js";

const URN = "urn:babel:orders:created";

function envelope(attempts = 0): Envelope {
  return { ...EnvelopeCodec.make(URN, { order_id: 7 }, { queue: "orders", traceId: "trace-1" }), attempts };
}

function incoming(env: Envelope, opts: { jmsType?: string | null; deliveryCount?: number } = {}): AmqpMessage {
  const message: AmqpMessage = { body: EnvelopeCodec.encode(env) };
  if (opts.deliveryCount) message.delivery_count = opts.deliveryCount;
  const jt = opts.jmsType === undefined ? env.job : opts.jmsType;
  if (jt != null) message.message_annotations = { [JMS_TYPE_KEY]: jt };
  return message;
}

class FakeSender implements AmqpSender {
  sent: AmqpMessage[] = [];
  send(message: AmqpMessage): unknown {
    this.sent.push(message);
    return {};
  }
}

class FakeDelivery implements AmqpDelivery {
  accepted = 0;
  released: unknown[] = [];
  accept(): void {
    this.accepted += 1;
  }
  release(params?: { delivery_failed?: boolean }): void {
    this.released.push(params ?? {});
  }
}

class FakeReceiver implements AmqpReceiver {
  handler?: (context: AmqpEventContext) => unknown;
  on(_event: "message", handler: (context: AmqpEventContext) => void): unknown {
    this.handler = handler;
    return this;
  }
}

function context(message: AmqpMessage, delivery = new FakeDelivery()): { context: AmqpEventContext; delivery: FakeDelivery } {
  return { context: { message, delivery }, delivery };
}

/**
 * Run `fn` with a ref'd keep-alive timer. The consumer's `deadLetterRetryDelayMs` backoff timer is unref()'d on
 * purpose (it must not hold a process open on shutdown; in production the AMQP connection keeps the loop alive).
 * Once a test's own short wait fires, that unref()'d timer is the only one left, so Node < 24 resolves the event
 * loop while the awaited promise is still pending ("Promise resolution is still pending but the event loop has
 * already resolved") and cancels the rest of the file. The keep-alive stands in for the connection.
 *
 * Callers must pass a per-test `timeout` and the test's `t.signal`. `node:test` marks a timed-out test as failed but
 * does not cancel its function, so without the abort hook the interval would outlive a regressed (never-resolving)
 * test and keep the file's process alive indefinitely.
 */
async function withKeepAlive<T>(signal: AbortSignal, fn: () => Promise<T>): Promise<T> {
  const keepAlive = setInterval(() => undefined, 1_000);
  const stop = (): void => clearInterval(keepAlive);
  signal.addEventListener("abort", stop, { once: true });
  try {
    return await fn();
  } finally {
    signal.removeEventListener("abort", stop);
    stop();
  }
}

// --- projection ---------------------------------------------------------------

test("artemisMessage projects body, correlation, jms-type annotation and bq_ properties", () => {
  const env = envelope(2);
  const message = artemisMessage(env);

  assert.equal(EnvelopeCodec.decode(messageBody(message)).job, URN);
  assert.equal(message.correlation_id, "trace-1");
  assert.equal(message.creation_time, env.meta.created_at);
  assert.equal(message.message_annotations?.[JMS_TYPE_KEY], URN);
  assert.equal(message.application_properties?.["bq_schema_version"], "1");
  assert.equal(message.application_properties?.["bq_source_lang"], env.meta.lang);
  assert.equal(message.application_properties?.["bq_attempts"], "2");
  assert.equal(message.application_properties?.["bq_app_id"], "babelqueue");
});

test("artemisMessage with a delay sets bq_delay and the scheduled-delivery annotation", () => {
  const message = artemisMessage(envelope(), 30000);
  assert.equal(message.application_properties?.["bq_delay"], "30000");
  assert.ok(SCHEDULED_DELIVERY_KEY in (message.message_annotations ?? {}));
});

test("messageBody decodes string, Buffer, rhea Data section and null", () => {
  assert.equal(messageBody({ body: "hello" }), "hello");
  assert.equal(messageBody({ body: Buffer.from("hi", "utf8") }), "hi");
  assert.equal(messageBody({ body: { content: Buffer.from("data", "utf8") } }), "data");
  assert.equal(messageBody({ body: undefined }), "");
});

// --- publisher ----------------------------------------------------------------

test("publish sends the projected message and returns the message id", async () => {
  const sender = new FakeSender();
  const id = await ArtemisPublisher.create(sender, "orders").publish(URN, { order_id: 7 }, { traceId: "trace-1" });

  assert.equal(sender.sent.length, 1);
  const decoded = EnvelopeCodec.decode(messageBody(sender.sent[0]!)) as Envelope;
  assert.equal(decoded.job, URN);
  assert.equal(decoded.meta.queue, "orders");
  assert.equal(decoded.meta.id, id);
  assert.equal(sender.sent[0]!.message_annotations?.[JMS_TYPE_KEY], URN);
});

test("publish with a delay carries bq_delay", async () => {
  const sender = new FakeSender();
  await ArtemisPublisher.create(sender, "orders").publish(URN, {}, { delayMs: 15000 });
  assert.equal(sender.sent[0]!.application_properties?.["bq_delay"], "15000");
});

// --- consumer: success + routing + reconcile ----------------------------------

test("success accepts and exposes attempts from the delivery-count", async () => {
  const { context: ctx, delivery } = context(incoming(envelope(0), { deliveryCount: 3 }));
  let seen = -1;
  const handlers: BabelHandlers = { [URN]: (env) => { seen = env.attempts ?? -1; } };

  await new ArtemisConsumer(handlers, { maxTries: 99 }).handle(ctx);

  assert.equal(seen, 3); // max(body 0, delivery-count 3) — no −1
  assert.equal(delivery.accepted, 1);
});

test("body attempt count is never lowered by a smaller delivery-count", async () => {
  const { context: ctx } = context(incoming(envelope(5), { deliveryCount: 2 }));
  let seen = -1;
  await new ArtemisConsumer({ [URN]: (env) => { seen = env.attempts ?? -1; } }, { maxTries: 99 }).handle(ctx);
  assert.equal(seen, 5);
});

test("routes by the body URN when the annotation is absent", async () => {
  const { context: ctx, delivery } = context(incoming(envelope(0), { jmsType: null, deliveryCount: 0 }));
  let handled = false;
  await new ArtemisConsumer({ [URN]: () => { handled = true; } }).handle(ctx);
  assert.ok(handled);
  assert.equal(delivery.accepted, 1);
});

// --- consumer: retry / DLQ ----------------------------------------------------

test("a throwing handler releases for redelivery (not accepted)", async () => {
  const { context: ctx, delivery } = context(incoming(envelope(0), { deliveryCount: 0 }));
  let reported: unknown;
  const options = { maxTries: 3, onError: (e: unknown) => { reported = e; } };

  await new ArtemisConsumer({ [URN]: () => { throw new Error("boom"); } }, options).handle(ctx);

  assert.ok(reported instanceof Error);
  assert.equal(delivery.released.length, 1);
  assert.deepEqual(delivery.released[0], { delivery_failed: true });
  assert.equal(delivery.accepted, 0);
});

test("a terminal failure dead-letters with a dead_letter block and accepts", async () => {
  const dlq = new FakeSender();
  const { context: ctx, delivery } = context(incoming(envelope(2), { deliveryCount: 0 })); // attempts 2, next 3 == maxTries
  const options = { maxTries: 3, deadLetterSender: dlq };

  await new ArtemisConsumer({ [URN]: () => { throw new Error("boom"); } }, options).handle(ctx);

  assert.equal(dlq.sent.length, 1);
  assert.equal(delivery.accepted, 1);
  assert.equal((EnvelopeCodec.decode(messageBody(dlq.sent[0]!)) as Envelope).dead_letter!.reason, "failed");
});

test("a terminal failure with no DLQ drops and accepts", async () => {
  const { context: ctx, delivery } = context(incoming(envelope(2), { deliveryCount: 0 }));
  await new ArtemisConsumer({ [URN]: () => { throw new Error("boom"); } }, { maxTries: 3 }).handle(ctx);
  assert.equal(delivery.accepted, 1);
  assert.equal(delivery.released.length, 0);
});

test("a non-conformant message is dead-lettered as an ADR-0035 poison record and accepted after the write", async () => {
  const dlq = new FakeSender();
  const { context: ctx, delivery } = context({ body: "not-json", delivery_count: 2 });
  let reported: unknown;
  const options = { deadLetterSender: dlq, queue: "orders", onError: (e: unknown) => { reported = e; } };

  await new ArtemisConsumer({}, options).handle(ctx);

  assert.equal(dlq.sent.length, 1);
  const record = JSON.parse(messageBody(dlq.sent[0]!)) as { raw: string; raw_encoding?: string; dead_letter: Record<string, unknown> };
  assert.equal(record.raw, "not-json");
  assert.equal(record.raw_encoding, undefined);
  assert.equal(record.dead_letter["reason"], "poison");
  assert.equal(record.dead_letter["original_queue"], "orders");
  assert.equal(record.dead_letter["attempts"], 2);
  assert.equal(delivery.accepted, 1);
  assert.equal(delivery.released.length, 0);
  assert.ok(reported);
});

test("poison: an object body is spliced byte for byte and an invalid UTF-8 body is wrapped as base64", async () => {
  const original = '{"job": 5, "big": 12345678901234567890, "ratio": 1.50}';
  const spliced = new FakeSender();
  await new ArtemisConsumer({}, { deadLetterSender: spliced }).handle(context({ body: original }).context);
  const text = messageBody(spliced.sent[0]!);
  assert.ok(text.startsWith(original.slice(0, -1) + ',"dead_letter":'), text);
  assert.equal((JSON.parse(text) as { dead_letter: { reason: string } }).dead_letter.reason, "poison");

  const bytes = Buffer.from([0xff, 0xfe, 0x00, 0x41]);
  const wrapped = new FakeSender();
  await new ArtemisConsumer({}, { deadLetterSender: wrapped }).handle(context({ body: bytes }).context);
  const record = JSON.parse(messageBody(wrapped.sent[0]!)) as { raw: string; raw_encoding: string };
  assert.equal(record.raw_encoding, "base64");
  assert.deepEqual(Buffer.from(record.raw, "base64"), bytes);
});

test("poison: original_queue falls back to the listened receiver address", async () => {
  const dlq = new FakeSender();
  const receiver = Object.assign(new FakeReceiver(), { source: { address: "billing" } });
  new ArtemisConsumer({}, { deadLetterSender: dlq }).listen(receiver);
  await receiver.handler!(context({ body: "x" }).context);
  assert.equal((JSON.parse(messageBody(dlq.sent[0]!)) as { dead_letter: { original_queue: string } }).dead_letter.original_queue, "billing");
});

test("poison: original_queue follows the receiver the message arrived on when one consumer serves several", async () => {
  const dlq = new FakeSender();
  const consumer = new ArtemisConsumer({}, { deadLetterSender: dlq });
  await consumer.handle({ ...context({ body: "x" }).context, receiver: { source: { address: "billing" } } });
  await consumer.handle({ ...context({ body: "y" }).context, receiver: { source: { address: "orders" } } });
  const queues = dlq.sent.map((m) => (JSON.parse(messageBody(m)) as { dead_letter: { original_queue: string } }).dead_letter.original_queue);
  assert.deepEqual(queues, ["billing", "orders"]);
});

test("gate: a binary or data-section body is forwarded as received (same object), never decoded to text", async () => {
  const bytes = Buffer.from([0xff, 0xfe, 0x41]);
  for (const body of [bytes, { typecode: 0x75, content: bytes }]) {
    const dlq = new FakeSender();
    const message: AmqpMessage = { body, application_properties: { bq_schema_version: "2" } };
    await new ArtemisConsumer({}, { deadLetterSender: dlq }).handle(context(message).context);
    assert.equal(dlq.sent[0]!.body, body);
  }
});

test("poison without a DLQ sender, or under unknownUrn delete, is reported/accepted and dropped (never retried)", async () => {
  for (const options of [{}, { unknownUrn: UnknownUrnStrategy.DELETE, deadLetterSender: new FakeSender() }, { unknownUrn: UnknownUrnStrategy.DEAD_LETTER }]) {
    const { context: ctx, delivery } = context({ body: "not-json" });
    let errors = 0;
    await new ArtemisConsumer({}, { ...options, onError: () => void (errors += 1) }).handle(ctx);
    assert.equal(delivery.accepted, 1);
    assert.equal(delivery.released.length, 0);
    assert.equal(errors, 1);
    const sender = (options as { deadLetterSender?: FakeSender }).deadLetterSender;
    if (sender) assert.equal(sender.sent.length, 0, "delete never writes a record");
  }
});

// Raw DLQ parity: a gated message is forwarded as ONLY its body (`new Message(body)` / `createTextMessage(body)`),
// byte for byte, with no dead_letter block. A poison body is a different record (ADR-0035) and is tested above.
test("raw DLQ (gated): the forwarded message carries only the body", async () => {
  const dlq = new FakeSender();
  const message: AmqpMessage = {
    body: "not-json",
    correlation_id: "corr-1",
    content_type: "application/json",
    message_annotations: { [JMS_TYPE_KEY]: URN },
    application_properties: { custom: "x", bq_schema_version: "2" },
  };
  const { context: ctx } = context(message);
  await new ArtemisConsumer({}, { deadLetterSender: dlq }).handle(ctx);
  assert.equal(dlq.sent.length, 1);
  assert.deepEqual(dlq.sent[0], { body: "not-json" });
});

// --- consumer: schema-version gate (contract §7.7) ---------------------------

function gated(version: unknown, opts: { absent?: boolean } = {}): AmqpMessage {
  const message = incoming(envelope(0));
  if (!opts.absent) message.application_properties = { bq_schema_version: version };
  return message;
}

test("gate: an absent or blank bq_schema_version follows the normal decode path", async () => {
  const cases: AmqpMessage[] = [
    gated(undefined, { absent: true }),
    gated(""),
    gated(" \t"),
    gated("\n\u000b\f\r"),
    gated(null),
  ];
  for (const message of cases) {
    const { context: ctx, delivery } = context(message);
    let calls = 0;
    await new ArtemisConsumer({ [URN]: () => void (calls += 1) }).handle(ctx);
    assert.equal(calls, 1);
    assert.equal(delivery.accepted, 1);
  }
});

test("gate: \"1\" is decoded and the handler runs", async () => {
  const { context: ctx, delivery } = context(gated("1"));
  let calls = 0;
  await new ArtemisConsumer({ [URN]: () => void (calls += 1) }).handle(ctx);
  assert.equal(calls, 1);
  assert.equal(delivery.accepted, 1);
});

test("gate: an unsupported version is forwarded raw to the DLQ and accepted without decoding", async () => {
  for (const version of ["2", "x", "01", " 1", "\u00a0", "\ufeff"]) {
    const dlq = new FakeSender();
    const message = gated(version);
    const { context: ctx, delivery } = context(message);
    let calls = 0;
    const errors: unknown[] = [];
    await new ArtemisConsumer(
      { [URN]: () => void (calls += 1) },
      { deadLetterSender: dlq, onError: (e, env) => void errors.push([e, env]) },
    ).handle(ctx);

    assert.equal(calls, 0, JSON.stringify(version));
    assert.equal(dlq.sent.length, 1);
    assert.equal(messageBody(dlq.sent[0]!), messageBody(message));
    assert.equal(delivery.accepted, 1);
    assert.equal(delivery.released.length, 0);
    assert.equal(errors.length, 1);
    assert.equal((errors[0] as unknown[])[1], null);
  }
});

test("gate: unknownUrn delete accepts without writing a record; release, fail and a hook behave as fail", async () => {
  const del = new FakeSender();
  const deleted = context(gated("2"));
  await new ArtemisConsumer({}, { unknownUrn: UnknownUrnStrategy.DELETE, deadLetterSender: del }).handle(deleted.context);
  assert.equal(del.sent.length, 0);
  assert.equal(deleted.delivery.accepted, 1);

  for (const unknownUrn of [UnknownUrnStrategy.RELEASE, UnknownUrnStrategy.FAIL, UnknownUrnStrategy.DEAD_LETTER, undefined]) {
    const dlq = new FakeSender();
    const c = context(gated("2"));
    await new ArtemisConsumer({}, { deadLetterSender: dlq, ...(unknownUrn ? { unknownUrn } : {}) }).handle(c.context);
    assert.equal(dlq.sent.length, 1, String(unknownUrn));
    assert.equal(c.delivery.accepted, 1);
    assert.equal(c.delivery.released.length, 0, "a version-gated delivery is never released for retry");
  }
});

test("gate: the first delivery settles it whatever the delivery-count says (no retry)", async () => {
  const dlq = new FakeSender();
  const message = gated("2");
  message.delivery_count = 9;
  const c = context(message);
  await new ArtemisConsumer({}, { deadLetterSender: dlq, maxTries: 99 }).handle(c.context);
  assert.equal(dlq.sent.length, 1);
  assert.equal(c.delivery.accepted, 1);
  assert.equal(c.delivery.released.length, 0);
});

test("gate: without a DLQ sender the rejected message is only reported and accepted", async () => {
  const { context: ctx, delivery } = context(gated("2"));
  let calls = 0;
  let errors = 0;
  await new ArtemisConsumer({ [URN]: () => void (calls += 1) }, { onError: () => void (errors += 1) }).handle(ctx);
  assert.equal(calls, 0);
  assert.equal(errors, 1);
  assert.equal(delivery.accepted, 1);
});

/** A rhea-like sender: `send` returns a delivery and the broker's verdict arrives later as a sender event. */
class EventSender implements AmqpSender {
  sent: AmqpMessage[] = [];
  forwarded: [string, AmqpLinkEventContext | undefined][] = [];
  session = { dispatch: (event: string, context?: AmqpLinkEventContext): unknown => void this.forwarded.push([event, context]) };
  private listeners = new Map<string, Set<(context: AmqpLinkEventContext) => void>>();
  constructor(private readonly verdict: string | null, private readonly throwOnSend = false) {}
  on(event: string, handler: (context: AmqpLinkEventContext) => void): unknown {
    if (!this.listeners.has(event)) this.listeners.set(event, new Set());
    this.listeners.get(event)!.add(handler);
    return this;
  }
  removeListener(event: string, handler: (context: AmqpLinkEventContext) => void): unknown {
    this.listeners.get(event)?.delete(handler);
    return this;
  }
  emit(event: string, context: AmqpLinkEventContext & { sender?: string }): void {
    for (const handler of [...(this.listeners.get(event) ?? [])]) handler(context);
  }
  listenerCount(): number {
    let n = 0;
    for (const set of this.listeners.values()) n += set.size;
    return n;
  }
  send(message: AmqpMessage): unknown {
    if (this.throwOnSend) throw new Error("send failed");
    this.sent.push(message);
    const delivery = { settled: false };
    if (this.verdict !== null) {
      setImmediate(() => this.emit(this.verdict!, { delivery }));
    }
    return delivery;
  }
}

test("gate: the source message is accepted only after the broker accepts the DLQ delivery", async () => {
  const dlq = new EventSender("accepted");
  const { context: ctx, delivery } = context(gated("2"));
  let calls = 0;
  await new ArtemisConsumer({ [URN]: () => void (calls += 1) }, { deadLetterSender: dlq }).handle(ctx);
  assert.equal(calls, 0);
  assert.equal(dlq.sent.length, 1);
  assert.equal(delivery.accepted, 1);
  assert.equal(delivery.released.length, 0);
  assert.equal(dlq.listenerCount(), 0);
});

test("gate: a refused DLQ delivery releases the source message, is reported, and never reaches a handler", async () => {
  for (const verdict of ["rejected", "released", "modified", "sender_close", "sender_error"]) {
    const dlq = new EventSender(verdict);
    const { context: ctx, delivery } = context(gated("2"));
    let calls = 0;
    const errors: unknown[] = [];
    await new ArtemisConsumer({ [URN]: () => void (calls += 1) }, { deadLetterSender: dlq, deadLetterRetryDelayMs: 0, onError: (e) => void errors.push(e) }).handle(ctx);
    assert.equal(calls, 0, verdict);
    assert.equal(delivery.accepted, 0, verdict);
    assert.deepEqual(delivery.released, [{}], verdict); // plain release: no delivery_failed
    assert.equal(errors.length, 2, verdict); // the gate report + the DLQ failure
    assert.equal(dlq.listenerCount(), 0, verdict);
  }
});

test("gate: a throwing DLQ send releases the source message instead of accepting it", async () => {
  const { context: ctx, delivery } = context(gated("2"));
  let calls = 0;
  await new ArtemisConsumer({ [URN]: () => void (calls += 1) }, { deadLetterSender: new EventSender(null, true), deadLetterRetryDelayMs: 0 }).handle(ctx);
  assert.equal(calls, 0);
  assert.equal(delivery.accepted, 0);
  assert.deepEqual(delivery.released, [{}]);
});

test("gate: a plain sender whose send throws releases the source message instead of accepting it", async () => {
  const dlq = new FakeSender();
  dlq.send = () => {
    throw new Error("send failed");
  };
  const { context: ctx, delivery } = context(gated("2"));
  await new ArtemisConsumer({}, { deadLetterSender: dlq, deadLetterRetryDelayMs: 0 }).handle(ctx);
  assert.equal(delivery.accepted, 0);
  assert.deepEqual(delivery.released, [{}]);
});

test("gate: no broker verdict before deadLetterTimeoutMs releases the source message", async () => {
  const dlq = new EventSender(null);
  const { context: ctx, delivery } = context(gated("2"));
  let calls = 0;
  await new ArtemisConsumer({ [URN]: () => void (calls += 1) }, { deadLetterSender: dlq, deadLetterTimeoutMs: 20, deadLetterRetryDelayMs: 0 }).handle(ctx);
  assert.equal(calls, 0);
  assert.equal(delivery.accepted, 0);
  assert.deepEqual(delivery.released, [{}]);
  assert.equal(dlq.listenerCount(), 0);
});

test("gate: a failed DLQ write never uses delivery_failed and waits deadLetterRetryDelayMs before releasing", { timeout: 5_000 }, async (t) => {
  const { context: ctx, delivery } = context(gated("2"));
  const pending = new ArtemisConsumer({}, { deadLetterSender: new EventSender("rejected"), deadLetterRetryDelayMs: 60 }).handle(ctx);
  await withKeepAlive(t.signal, async () => {
    await new Promise((resolve) => setTimeout(resolve, 25));
    assert.equal(delivery.released.length, 0, "no hot-loop release before the backoff elapsed");
    assert.equal(delivery.accepted, 0);
    await pending;
  });
  assert.deepEqual(delivery.released, [{}]);
  assert.ok(delivery.released.every((p) => (p as { delivery_failed?: boolean }).delivery_failed === undefined));
});

test("gate: a throwing onError cannot skip the settlement (accept on success, release on DLQ failure)", async () => {
  const boom = (): void => {
    throw new Error("onError exploded");
  };
  const ok = context(gated("2"));
  await new ArtemisConsumer({}, { deadLetterSender: new EventSender("accepted"), onError: boom }).handle(ok.context);
  assert.equal(ok.delivery.accepted, 1);

  const bad = context(gated("2"));
  await new ArtemisConsumer({}, { deadLetterSender: new EventSender("rejected"), deadLetterRetryDelayMs: 0, onError: boom }).handle(bad.context);
  assert.equal(bad.delivery.accepted, 0);
  assert.deepEqual(bad.delivery.released, [{}]);
});

test("gate: events that are not this delivery's verdict are re-dispatched to the session, and link close too", async () => {
  const dlq = new EventSender(null);
  const { context: ctx, delivery } = context(gated("2"));
  const pending = new ArtemisConsumer({}, { deadLetterSender: dlq, deadLetterRetryDelayMs: 0 }).handle(ctx);
  const other = { settled: false };
  dlq.emit("accepted", { delivery: other });
  assert.deepEqual(dlq.forwarded, [["accepted", { delivery: other }]]);
  assert.equal(delivery.accepted, 0, "another delivery's accepted must not confirm ours");
  dlq.emit("sender_close", { sender: "x" });
  await pending;
  assert.deepEqual(dlq.forwarded[1], ["sender_close", { sender: "x" }]);
  assert.deepEqual(delivery.released, [{}]);
  assert.equal(dlq.listenerCount(), 0);
});

// --- consumer: unknown URN ----------------------------------------------------

test("unknown URN with fail throws and does not settle", async () => {
  const { context: ctx, delivery } = context(incoming(envelope(0)));
  await assert.rejects(new ArtemisConsumer({}).handle(ctx), UnknownUrnError);
  assert.equal(delivery.accepted, 0);
  assert.equal(delivery.released.length, 0);
});

test("unknown URN with delete accepts", async () => {
  const { context: ctx, delivery } = context(incoming(envelope(0)));
  await new ArtemisConsumer({}, { unknownUrn: UnknownUrnStrategy.DELETE }).handle(ctx);
  assert.equal(delivery.accepted, 1);
});

test("unknown URN with release releases", async () => {
  const { context: ctx, delivery } = context(incoming(envelope(0)));
  await new ArtemisConsumer({}, { unknownUrn: UnknownUrnStrategy.RELEASE }).handle(ctx);
  assert.equal(delivery.released.length, 1);
});

test("unknown URN with dead_letter dead-letters and accepts", async () => {
  const dlq = new FakeSender();
  const { context: ctx, delivery } = context(incoming(envelope(0)));
  const options = { unknownUrn: UnknownUrnStrategy.DEAD_LETTER, deadLetterSender: dlq };

  await new ArtemisConsumer({}, options).handle(ctx);

  assert.equal(dlq.sent.length, 1);
  assert.equal(delivery.accepted, 1);
  assert.equal((EnvelopeCodec.decode(messageBody(dlq.sent[0]!)) as Envelope).dead_letter!.reason, "unknown_urn");
});

// --- ADR-0044: a terminal drop (no DLQ sender) writes exactly one warning ---------------------------------

function dropFields(message: string): Record<string, string> {
  return Object.fromEntries([...message.matchAll(/(\w+)=(\S*)/g)].map((m) => [m[1]!, m[2]!]));
}

test("no DLQ sender: an exhausted handler failure is accepted and logs reason=exhausted with ids, queue and attempts", async () => {
  const warnings: string[] = [];
  const env = envelope(2);
  const { context: ctx, delivery } = context(incoming(env, { deliveryCount: 0 }));
  await new ArtemisConsumer({ [URN]: () => { throw new Error("boom"); } }, { maxTries: 3, queue: "orders", onWarn: (m) => warnings.push(m), onError: () => undefined }).handle(ctx);
  assert.equal(delivery.accepted, 1);
  assert.equal(warnings.length, 1);
  assert.deepEqual(dropFields(warnings[0]!), { reason: "exhausted", meta_id: env.meta.id, trace_id: "trace-1", queue: "orders", attempts: "3" });
});

test("no DLQ sender: the dead_letter strategy never writes and logs reason=dead_letter_disabled", async () => {
  const warnings: string[] = [];
  const { context: ctx, delivery } = context(incoming(envelope(0)));
  await new ArtemisConsumer({}, { unknownUrn: UnknownUrnStrategy.DEAD_LETTER, queue: "orders", onWarn: (m) => warnings.push(m) }).handle(ctx);
  assert.equal(delivery.accepted, 1);
  assert.equal(warnings.length, 1);
  assert.equal(dropFields(warnings[0]!)["reason"], "dead_letter_disabled");
});

test("no DLQ sender: a poison body is accepted and logged (reason=dead_letter_disabled, empty ids)", async () => {
  const warnings: string[] = [];
  const { context: ctx, delivery } = context({ body: "not-json" });
  await new ArtemisConsumer({}, { queue: "orders", onWarn: (m) => warnings.push(m), onError: () => undefined }).handle(ctx);
  assert.equal(delivery.accepted, 1);
  assert.equal(warnings.length, 1);
  assert.deepEqual(dropFields(warnings[0]!), { reason: "dead_letter_disabled", meta_id: "", trace_id: "", queue: "orders", attempts: "0" });
});

test("no DLQ sender: a version-gated delivery is accepted and logged with the ids of its body", async () => {
  const warnings: string[] = [];
  const env = envelope(0);
  const message = incoming(env);
  message.application_properties = { bq_schema_version: "2" };
  const { context: ctx, delivery } = context(message);
  await new ArtemisConsumer({}, { queue: "orders", onWarn: (m) => warnings.push(m), onError: () => undefined }).handle(ctx);
  assert.equal(delivery.accepted, 1);
  assert.equal(warnings.length, 1);
  assert.deepEqual(dropFields(warnings[0]!), { reason: "dead_letter_disabled", meta_id: env.meta.id, trace_id: "trace-1", queue: "orders" });
});

test("no terminal-drop warning for a delete, a retry below the cap, a fail/release, or when a DLQ sender is set", async () => {
  const warnings: string[] = [];
  const onWarn = (m: string): void => void warnings.push(m);
  const failing: BabelHandlers = { [URN]: () => { throw new Error("x"); } };
  await new ArtemisConsumer({}, { unknownUrn: UnknownUrnStrategy.DELETE, onWarn }).handle(context(incoming(envelope(0))).context);
  await new ArtemisConsumer({}, { unknownUrn: UnknownUrnStrategy.DELETE, onWarn, onError: () => undefined }).handle(context({ body: "not-json" }).context);
  await new ArtemisConsumer({}, { unknownUrn: UnknownUrnStrategy.DELETE, onWarn, onError: () => undefined }).handle(context(gated("2")).context);
  await new ArtemisConsumer(failing, { maxTries: 3, onWarn, onError: () => undefined }).handle(context(incoming(envelope(0))).context);
  await new ArtemisConsumer({}, { unknownUrn: UnknownUrnStrategy.RELEASE, onWarn }).handle(context(incoming(envelope(0))).context);
  await assert.rejects(new ArtemisConsumer({}, { onWarn, onError: () => undefined }).handle(context(incoming(envelope(0))).context));
  await new ArtemisConsumer(failing, { maxTries: 3, deadLetterSender: new FakeSender(), onWarn, onError: () => undefined }).handle(context(incoming(envelope(2))).context);
  assert.deepEqual(warnings, []);
});

// --- consumer: non-gate DLQ paths never lose the message on a failed DLQ write ---

type DlqPath = { name: string; run: (dlq: AmqpSender, onError: (e: unknown) => void, delayMs?: number) => Promise<FakeDelivery>; reason?: string };

const dlqPaths: DlqPath[] = [
  {
    name: "terminal handler failure (max tries)",
    run: async (dlq, onError, delayMs = 0) => {
      const { context: ctx, delivery } = context(incoming(envelope(2)));
      await new ArtemisConsumer({ [URN]: () => { throw new Error("boom"); } }, { maxTries: 3, deadLetterSender: dlq, deadLetterRetryDelayMs: delayMs, onError }).handle(ctx);
      return delivery;
    },
  },
  {
    name: "unknown URN with dead_letter",
    run: async (dlq, onError, delayMs = 0) => {
      const { context: ctx, delivery } = context(incoming(envelope(0)));
      await new ArtemisConsumer({}, { unknownUrn: UnknownUrnStrategy.DEAD_LETTER, deadLetterSender: dlq, deadLetterRetryDelayMs: delayMs, onError }).handle(ctx);
      return delivery;
    },
  },
  {
    name: "poison (non-conformant) message",
    run: async (dlq, onError, delayMs = 0) => {
      const { context: ctx, delivery } = context({ body: "not-json" });
      await new ArtemisConsumer({}, { deadLetterSender: dlq, deadLetterRetryDelayMs: delayMs, onError }).handle(ctx);
      return delivery;
    },
  },
];

test("non-gate DLQ paths: the source message is accepted only after the broker accepts the DLQ delivery", async () => {
  for (const path of dlqPaths) {
    const dlq = new EventSender("accepted");
    const delivery = await path.run(dlq, () => undefined);
    assert.equal(dlq.sent.length, 1, path.name);
    assert.equal(delivery.accepted, 1, path.name);
    assert.equal(delivery.released.length, 0, path.name);
    assert.equal(dlq.listenerCount(), 0, path.name);
  }
});

test("non-gate DLQ paths: a refused DLQ delivery releases (plain) instead of accepting, and is reported", async () => {
  for (const path of dlqPaths) {
    for (const verdict of ["rejected", "released", "modified", "sender_close", "sender_error"]) {
      const errors: unknown[] = [];
      const dlq = new EventSender(verdict);
      const delivery = await path.run(dlq, (e) => void errors.push(e));
      const label = `${path.name} / ${verdict}`;
      assert.equal(delivery.accepted, 0, label);
      assert.deepEqual(delivery.released, [{}], label); // plain release: no delivery_failed
      assert.ok(errors.length >= 1, label);
      assert.equal(dlq.listenerCount(), 0, label);
    }
  }
});

test("non-gate DLQ paths: a throwing DLQ send releases instead of accepting", async () => {
  for (const path of dlqPaths) {
    for (const dlq of [new EventSender(null, true), Object.assign(new FakeSender(), { send: (): never => { throw new Error("send failed"); } })]) {
      const errors: unknown[] = [];
      const delivery = await path.run(dlq, (e) => void errors.push(e));
      assert.equal(delivery.accepted, 0, path.name);
      assert.deepEqual(delivery.released, [{}], path.name);
      assert.equal(errors.length >= 1, true, path.name);
    }
  }
});

test("non-gate DLQ paths: no broker verdict before deadLetterTimeoutMs releases the source message", async () => {
  const cases: [string, () => Promise<FakeDelivery>][] = [
    ["terminal", async () => {
      const { context: ctx, delivery } = context(incoming(envelope(2)));
      await new ArtemisConsumer({ [URN]: () => { throw new Error("boom"); } }, { maxTries: 3, deadLetterSender: new EventSender(null), deadLetterTimeoutMs: 20, deadLetterRetryDelayMs: 0 }).handle(ctx);
      return delivery;
    }],
    ["unknown_urn", async () => {
      const { context: ctx, delivery } = context(incoming(envelope(0)));
      await new ArtemisConsumer({}, { unknownUrn: UnknownUrnStrategy.DEAD_LETTER, deadLetterSender: new EventSender(null), deadLetterTimeoutMs: 20, deadLetterRetryDelayMs: 0 }).handle(ctx);
      return delivery;
    }],
    ["poison", async () => {
      const { context: ctx, delivery } = context({ body: "not-json" });
      await new ArtemisConsumer({}, { deadLetterSender: new EventSender(null), deadLetterTimeoutMs: 20, deadLetterRetryDelayMs: 0 }).handle(ctx);
      return delivery;
    }],
  ];
  for (const [name, run] of cases) {
    const delivery = await run();
    assert.equal(delivery.accepted, 0, name);
    assert.deepEqual(delivery.released, [{}], name);
  }
});

test("non-gate DLQ paths: a failed DLQ write waits deadLetterRetryDelayMs before the plain release", { timeout: 5_000 }, async (t) => {
  for (const path of dlqPaths) {
    let result: FakeDelivery | undefined;
    const pending = path.run(new EventSender("rejected"), () => undefined, 60).then((d) => (result = d));
    const delivery = await withKeepAlive(t.signal, async () => {
      await new Promise((resolve) => setTimeout(resolve, 25));
      assert.equal(result, undefined, `${path.name}: still waiting`);
      return pending;
    });
    assert.equal(delivery.accepted, 0, path.name);
    assert.deepEqual(delivery.released, [{}], path.name);
  }
});

test("non-gate DLQ paths: a throwing onError cannot skip the release", async () => {
  const boom = (): void => {
    throw new Error("onError exploded");
  };
  // The DLQ-failure report is isolated (safeReport): a throwing callback must not leave the delivery unsettled.
  const { context: ctx, delivery } = context(incoming(envelope(0)));
  await new ArtemisConsumer({}, { unknownUrn: UnknownUrnStrategy.DEAD_LETTER, deadLetterSender: new EventSender("rejected"), deadLetterRetryDelayMs: 0, onError: boom }).handle(ctx);
  assert.equal(delivery.accepted, 0);
  assert.deepEqual(delivery.released, [{}]);
});

// --- listen wiring ------------------------------------------------------------

test("listen wires the receiver's message event to handle", async () => {
  const receiver = new FakeReceiver();
  const { context: ctx, delivery } = context(incoming(envelope(0)));
  new ArtemisConsumer({ [URN]: () => {} }).listen(receiver);

  assert.ok(receiver.handler);
  await receiver.handler!(ctx);
  assert.equal(delivery.accepted, 1);
});

test("handle tolerates a context with no delivery", async () => {
  await new ArtemisConsumer({ [URN]: () => {} }).handle({ message: incoming(envelope(0)) }); // no throw
});

test("gate: two concurrent gate rejections on one DLQ sender forward each foreign/close event exactly once", async () => {
  const dlq = new EventSender(null);
  const a = context(gated("2"));
  const b = context(gated("2"));
  const consumer = new ArtemisConsumer({}, { deadLetterSender: dlq, deadLetterRetryDelayMs: 0 });
  const first = consumer.handle(a.context);
  const second = consumer.handle(b.context);
  assert.equal(dlq.sent.length, 2);
  assert.equal(dlq.listenerCount(), 6, "one shared listener per event, not one set per pending confirmation");

  const foreign = { settled: false };
  dlq.emit("accepted", { delivery: foreign });
  assert.equal(dlq.forwarded.length, 1, "a foreign verdict is forwarded once with two confirmations pending");
  assert.equal(a.delivery.accepted + b.delivery.accepted, 0);

  dlq.emit("sender_close", { sender: "x" });
  await Promise.all([first, second]);
  assert.equal(dlq.forwarded.length, 2, "sender_close is forwarded once");
  assert.deepEqual(dlq.forwarded[1], ["sender_close", { sender: "x" }]);
  assert.deepEqual(a.delivery.released, [{}]);
  assert.deepEqual(b.delivery.released, [{}]);
  assert.equal(dlq.listenerCount(), 0);
});

test("gate: concurrent rejections settle independently by delivery", async () => {
  const dlq = new EventSender(null);
  const sentDeliveries: { settled: boolean }[] = [];
  const origSend = dlq.send.bind(dlq);
  dlq.send = ((m: AmqpMessage) => {
    const d = origSend(m) as { settled: boolean };
    sentDeliveries.push(d);
    return d;
  }) as typeof dlq.send;
  const a = context(gated("2"));
  const b = context(gated("2"));
  const consumer = new ArtemisConsumer({}, { deadLetterSender: dlq, deadLetterRetryDelayMs: 0 });
  const first = consumer.handle(a.context);
  const second = consumer.handle(b.context);
  dlq.emit("accepted", { delivery: sentDeliveries[0] });
  dlq.emit("rejected", { delivery: sentDeliveries[1] });
  await Promise.all([first, second]);
  assert.equal(a.delivery.accepted, 1);
  assert.equal(b.delivery.accepted, 0);
  assert.deepEqual(b.delivery.released, [{}]);
  assert.equal(dlq.forwarded.length, 0);
  assert.equal(dlq.listenerCount(), 0);
});

// --- dead-letter observer (ADR-0039 section 5.1) --------------------------------

function recorder(): { events: DeadLetterEvent[]; observer: DeadLetterObserver } {
  const events: DeadLetterEvent[] = [];
  return { events, observer: (event) => { events.push(event); } };
}

const settleTicks = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));

class NamedSender extends FakeSender {
  target = { address: "orders.dlq" };
}

test("observer: an exhausted delivery is reported once with queue, dlq and reason", async () => {
  const dlq = new NamedSender();
  const seen = recorder();
  const { context: ctx, delivery } = context(incoming(envelope(2)));
  await new ArtemisConsumer({ [URN]: () => { throw new Error("boom"); } }, { maxTries: 3, deadLetterSender: dlq, deadLetterObserver: seen.observer, onError: () => undefined }).handle(ctx);
  assert.equal(dlq.sent.length, 1);
  assert.equal(delivery.accepted, 1);
  assert.deepEqual(seen.events, [{ queue: "orders", deadLetterQueue: "orders.dlq", reason: "failed" }]);
});

test("observer: an unknown URN under dead_letter is reported once", async () => {
  const seen = recorder();
  const { context: ctx } = context(incoming(envelope(0)));
  await new ArtemisConsumer({}, { unknownUrn: UnknownUrnStrategy.DEAD_LETTER, deadLetterSender: new NamedSender(), deadLetterObserver: seen.observer }).handle(ctx);
  assert.deepEqual(seen.events, [{ queue: "orders", deadLetterQueue: "orders.dlq", reason: "unknown_urn" }]);
});

test("observer: a poison record is reported once with reason poison and the configured queue", async () => {
  const seen = recorder();
  const { context: ctx } = context({ body: "not-json" });
  await new ArtemisConsumer({}, { queue: "billing", deadLetterSender: new NamedSender(), deadLetterObserver: seen.observer, onError: () => undefined }).handle(ctx);
  assert.deepEqual(seen.events, [{ queue: "billing", deadLetterQueue: "orders.dlq", reason: "poison" }]);
});

test("observer: a version-gated raw body is reported once with an empty reason; a sender without target reports an empty dlq", async () => {
  const seen = recorder();
  const { context: ctx } = context(gated("2"));
  ctx.receiver = { source: { address: "orders" } };
  await new ArtemisConsumer({}, { deadLetterSender: new NamedSender(), deadLetterObserver: seen.observer, onError: () => undefined }).handle(ctx);
  const { context: ctx2 } = context(gated("2"));
  await new ArtemisConsumer({}, { queue: "orders", deadLetterSender: new FakeSender(), deadLetterObserver: seen.observer, onError: () => undefined }).handle(ctx2);
  assert.deepEqual(seen.events, [
    { queue: "orders", deadLetterQueue: "orders.dlq", reason: "" },
    { queue: "orders", deadLetterQueue: "", reason: "" },
  ]);
});

test("observer: reported only after the broker accepted the DLQ delivery", async () => {
  const seen = recorder();
  const dlq = new EventSender("accepted");
  const { context: ctx, delivery } = context(gated("2"));
  await new ArtemisConsumer({}, { queue: "orders", deadLetterSender: dlq, deadLetterObserver: seen.observer }).handle(ctx);
  assert.equal(delivery.accepted, 1);
  assert.equal(seen.events.length, 1);
});

test("observer: a refused or failed DLQ write is not reported (all write paths)", async () => {
  const seen = recorder();
  const options = { deadLetterObserver: seen.observer, deadLetterRetryDelayMs: 0, onError: () => undefined };
  for (const verdict of ["rejected", "released", "sender_close"]) {
    await new ArtemisConsumer({}, { ...options, deadLetterSender: new EventSender(verdict) }).handle(context(gated("2")).context);
    await new ArtemisConsumer({}, { ...options, deadLetterSender: new EventSender(verdict) }).handle(context({ body: "not-json" }).context);
    await new ArtemisConsumer({ [URN]: () => { throw new Error("x"); } }, { ...options, maxTries: 1, deadLetterSender: new EventSender(verdict) }).handle(context(incoming(envelope(0))).context);
  }
  const throwing = new FakeSender();
  throwing.send = () => { throw new Error("send failed"); };
  await new ArtemisConsumer({}, { ...options, deadLetterSender: throwing }).handle(context(gated("2")).context);
  assert.deepEqual(seen.events, []);
});

test("observer: not called on success, release for redelivery, delete, or without a DLQ sender", async () => {
  const seen = recorder();
  const options = { deadLetterObserver: seen.observer, deadLetterRetryDelayMs: 0, onError: () => undefined };
  await new ArtemisConsumer({ [URN]: () => undefined }, options).handle(context(incoming(envelope(0))).context);
  await new ArtemisConsumer({ [URN]: () => { throw new Error("x"); } }, { ...options, maxTries: 3, deadLetterSender: new FakeSender() }).handle(context(incoming(envelope(0))).context);
  await new ArtemisConsumer({}, { ...options, unknownUrn: UnknownUrnStrategy.DELETE, deadLetterSender: new FakeSender() }).handle(context(gated("2")).context);
  await new ArtemisConsumer({}, { ...options, unknownUrn: UnknownUrnStrategy.DELETE, deadLetterSender: new FakeSender() }).handle(context({ body: "not-json" }).context);
  await new ArtemisConsumer({ [URN]: () => { throw new Error("x"); } }, { ...options, maxTries: 1 }).handle(context(incoming(envelope(0))).context);
  await new ArtemisConsumer({}, options).handle(context(gated("2")).context);
  await new ArtemisConsumer({}, options).handle(context({ body: "not-json" }).context);
  assert.deepEqual(seen.events, []);
});

test("observer: a throwing observer does not change the settle outcome", async (t) => {
  const warn = t.mock.method(console, "warn", () => {});
  const dlq = new FakeSender();
  const { context: ctx, delivery } = context({ body: "not-json" });
  await new ArtemisConsumer({}, { deadLetterSender: dlq, onError: () => undefined, deadLetterObserver: () => { throw new Error("observer boom"); } }).handle(ctx);
  assert.equal(dlq.sent.length, 1);
  assert.equal(delivery.accepted, 1);
  assert.equal(delivery.released.length, 0);
  assert.equal(warn.mock.callCount(), 1);
});

test("observer: a rejecting observer does not change the settle outcome", async (t) => {
  const warn = t.mock.method(console, "warn", () => {});
  const dlq = new FakeSender();
  const { context: ctx, delivery } = context(gated("2"));
  await new ArtemisConsumer({}, { deadLetterSender: dlq, onError: () => undefined, deadLetterObserver: () => Promise.reject(new Error("async boom")) }).handle(ctx);
  await settleTicks();
  assert.equal(dlq.sent.length, 1);
  assert.equal(delivery.accepted, 1);
  assert.equal(warn.mock.callCount(), 1);
});

// --- publishEnvelope / otel seam (ADR-0038 messaging.message.id == wire meta.id) ----------

test("publishEnvelope sends the given envelope unchanged: id, trace_id and extensions kept (GR-1/GR-4)", async () => {
  const built = EnvelopeCodec.make("urn:babel:orders:created", { order_id: 7 }, { queue: "orders", traceId: "trace-ext", meta: { tenant: "acme" } });
  const sender = new FakeSender();
  const publisher = ArtemisPublisher.create(sender, "orders");
  const id = await publisher.publishEnvelope(built);
  const wire = EnvelopeCodec.decode(messageBody(sender.sent[0]!)) as Envelope;
  assert.deepEqual(wire, built);
  assert.equal(wire.meta.id, built.meta.id);
  assert.equal(wire.trace_id, "trace-ext");
  assert.equal(wire.meta.schema_version, 1);
  assert.equal(id, built.meta.id);
});

test("otel publish: the producer span's messaging.message.id equals the wire meta.id and traceparent rides out of band", async () => {
  const { tracer, exporter } = recordingTracer();
  const sender = new FakeSender();
  const publisher = ArtemisPublisher.create(sender, "orders");
  const headers: Record<string, string> = {};
  const id = await otelPublish(
    tracer,
    "urn:babel:orders:created",
    { order_id: 7 },
    (env) => publisher.publishEnvelope(env, { headers }),
    { queue: "orders", headers },
  );
  const wire = EnvelopeCodec.decode(messageBody(sender.sent[0]!)) as Envelope;
  assert.equal(producerMessageId(exporter), wire.meta.id);
  assert.equal(id, wire.meta.id);
  assert.equal(wire.trace_id.length > 0, true);
  assert.match(headers["traceparent"] ?? "", /^00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]$/);
  assert.equal(sender.sent[0]!.application_properties!["traceparent"], headers["traceparent"]);
});

test("publishEnvelope with a delay carries bq_delay", async () => {
  const sender = new FakeSender();
  const built = EnvelopeCodec.make(URN, {}, { queue: "orders" });
  await ArtemisPublisher.create(sender, "orders").publishEnvelope(built, { delayMs: 15000 });
  assert.equal(sender.sent[0]!.application_properties?.["bq_delay"], "15000");
});

// --- ADR-0045: core 1.16 `decode` returns `{}` for a lone surrogate escape; the adapter must route it to poison ---

const BACKSLASH = String.fromCharCode(92);

/** The same scan as core 1.16 `EnvelopeCodec.decode` (ADR-0045); the installed core may be older, so the test brings it. */
function coreHasLoneSurrogate(raw: string): boolean {
  for (let i = raw.indexOf(BACKSLASH); i !== -1; i = raw.indexOf(BACKSLASH, i + 1)) {
    if (raw[i + 1] === BACKSLASH) {
      i += 1;
      continue;
    }
    if (raw[i + 1] !== "u") continue;
    const unit = parseInt(raw.slice(i + 2, i + 6), 16);
    if (unit >= 0xd800 && unit <= 0xdbff) {
      const next = raw[i + 6] === BACKSLASH && raw[i + 7] === "u" ? parseInt(raw.slice(i + 8, i + 12), 16) : NaN;
      if (!(next >= 0xdc00 && next <= 0xdfff)) return true;
      i += 11;
    } else if (unit >= 0xdc00 && unit <= 0xdfff) {
      return true;
    }
  }
  return false;
}

/** Replace `EnvelopeCodec.decode` with the core 1.16 behaviour for the rest of the test (restored by the test context). */
function mimicCore116Decode(t: { mock: { method: (object: object, name: "decode", impl: (raw: string) => unknown) => unknown } }): void {
  const original = EnvelopeCodec.decode.bind(EnvelopeCodec) as (raw: string) => unknown;
  t.mock.method(EnvelopeCodec, "decode", (raw: string) => (coreHasLoneSurrogate(raw) ? {} : original(raw)));
}

/** A valid envelope whose `data` carries a valid surrogate pair and then an unpaired one. */
function loneSurrogateBody(env: Envelope): string {
  const raw = EnvelopeCodec.encode(env);
  const marker = "\"order_id\":7";
  assert.ok(raw.includes(marker));
  return raw.replace(marker, `${marker},"note":"${BACKSLASH}ud83d${BACKSLASH}ude00${BACKSLASH}ud800"`);
}

const throwingSink = (): void => {
  throw new Error("warning sink down");
};

// The installed core (1.14) still hands such a body to the handler; core >= 1.16 turns it into poison, which is
// what these adapters rely on (they only call `EnvelopeCodec.accepts` on the decoded envelope).
for (const label of ["core 1.16 decode (mimicked)"]) {
  test(`lone surrogate: written to the DLQ as a poison record and accepted after the write, never handled (${label})`, async (t) => {
    if (label.startsWith("core 1.16")) mimicCore116Decode(t);
    const dlq = new FakeSender();
    const body = loneSurrogateBody(envelope(0));
    const { context: ctx, delivery } = context({ body });
    let handled = 0;
    await new ArtemisConsumer({ [URN]: () => void (handled += 1) }, { deadLetterSender: dlq, queue: "orders", onError: () => undefined }).handle(ctx);
    assert.equal(handled, 0);
    assert.equal(delivery.accepted, 1);
    assert.equal(dlq.sent.length, 1);
    const record = JSON.parse(messageBody(dlq.sent[0]!)) as { raw: string; dead_letter: { reason: string } };
    assert.equal(record.raw, body);
    assert.equal(record.dead_letter.reason, "poison");
  });
}

test("a throwing onWarn does not skip the accept of a dropped delivery", async () => {
  const exhausted = context(incoming(envelope(2), { deliveryCount: 0 }));
  await new ArtemisConsumer({ [URN]: () => { throw new Error("x"); } }, { maxTries: 3, onWarn: throwingSink, onError: () => undefined }).handle(exhausted.context);
  assert.equal(exhausted.delivery.accepted, 1);
  const poison = context({ body: "not-json" });
  await new ArtemisConsumer({}, { onWarn: throwingSink, onError: () => undefined }).handle(poison.context);
  assert.equal(poison.delivery.accepted, 1);
});
