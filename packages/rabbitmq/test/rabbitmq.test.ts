import assert from "node:assert/strict";
import { test } from "node:test";

import { EnvelopeCodec, UnknownUrnError, UnknownUrnStrategy } from "@babelqueue/core";
import type { DeadLetterEvent, DeadLetterObserver, Envelope } from "@babelqueue/core";

import {
  RabbitMQConsumer,
  RabbitMQPublisher,
  amqpProperties,
  type AmqpChannel,
  type AmqpMessage,
  type AmqpProperties,
  type BabelHandlers,
} from "../src/index.js";
import { publish as otelPublish } from "@babelqueue/core/otel";

import { producerMessageId, recordingTracer } from "../../../test-support/otel.js";

const URN = "urn:babel:orders:created";

function envelope(attempts = 0): Envelope {
  return { ...EnvelopeCodec.make(URN, { order_id: 7 }, { queue: "orders", traceId: "trace-1" }), attempts };
}

function incoming(env: Envelope): AmqpMessage {
  return {
    content: Buffer.from(EnvelopeCodec.encode(env), "utf8"),
    properties: amqpProperties(env),
    fields: { deliveryTag: 1 },
  };
}

/** A fake amqplib channel that records sends + acks; `get` serves queued messages. */
class FakeChannel implements AmqpChannel {
  sent: { queue: string; body: string; options?: AmqpProperties }[] = [];
  acked = 0;
  private queued: (AmqpMessage | false)[];

  constructor(queued: (AmqpMessage | false)[] = []) {
    this.queued = [...queued];
  }

  sendToQueue(queue: string, content: Buffer, options?: AmqpProperties): boolean {
    this.sent.push({ queue, body: content.toString("utf8"), options });
    return true;
  }
  async get(): Promise<AmqpMessage | false> {
    return this.queued.length ? this.queued.shift()! : false;
  }
  ack(): void {
    this.acked += 1;
  }
}

// --- publisher ----------------------------------------------------------------

test("publish sends the envelope with the §2 projected properties", async () => {
  const channel = new FakeChannel();
  const id = await RabbitMQPublisher.create(channel, "orders").publish(URN, { order_id: 7 }, { traceId: "trace-1" });

  assert.equal(channel.sent.length, 1);
  const sent = channel.sent[0]!;
  assert.equal(sent.queue, "orders");
  assert.equal(sent.options!.type, URN);
  assert.equal(sent.options!.correlationId, "trace-1");
  assert.equal(sent.options!.appId, "babelqueue");
  const decoded = EnvelopeCodec.decode(sent.body) as Envelope;
  assert.equal(decoded.meta.id, id);
});

// --- consumer -----------------------------------------------------------------

test("poll gets, routes by type and acks on success", async () => {
  const channel = new FakeChannel([incoming(envelope(0))]);
  let seen: Envelope | null = null;
  const handlers: BabelHandlers = { [URN]: (e) => { seen = e; } };

  const handled = await new RabbitMQConsumer(channel, "orders", handlers).poll();

  assert.ok(handled);
  assert.equal(seen!.job, URN);
  assert.equal(channel.acked, 1);
});

test("poll returns false when the queue is empty", async () => {
  assert.equal(await new RabbitMQConsumer(new FakeChannel([]), "orders", {}).poll(), false);
});

test("a throwing handler requeues with attempts + 1 and acks the original", async () => {
  const channel = new FakeChannel();
  let reported: unknown;
  const options = { maxTries: 3, onError: (e: unknown) => { reported = e; } };

  await new RabbitMQConsumer(channel, "orders", { [URN]: () => { throw new Error("boom"); } }, options).handle(
    incoming(envelope(0)),
  );

  assert.ok(reported instanceof Error);
  const requeue = channel.sent.find((s) => s.queue === "orders");
  assert.equal((EnvelopeCodec.decode(requeue!.body) as Envelope).attempts, 1);
  assert.equal(channel.acked, 1);
});

test("a terminal failure dead-letters to <queue>.dlq with a dead_letter block", async () => {
  const channel = new FakeChannel();
  await new RabbitMQConsumer(channel, "orders", { [URN]: () => { throw new Error("boom"); } }, { maxTries: 3 }).handle(
    incoming(envelope(2)),
  );
  const dlq = channel.sent.find((s) => s.queue === "orders.dlq");
  assert.equal((EnvelopeCodec.decode(dlq!.body) as Envelope).dead_letter!.reason, "failed");
  assert.equal(channel.acked, 1);
});

test("a non-conformant message is forwarded raw to the DLQ and acked", async () => {
  const channel = new FakeChannel();
  let reported: unknown;
  await new RabbitMQConsumer(channel, "orders", {}, { onError: (e: unknown) => { reported = e; } }).handle({
    content: Buffer.from("not-json", "utf8"),
  });
  assert.ok(reported);
  const dlq = channel.sent.find((s) => s.queue === "orders.dlq");
  assert.equal(dlq!.body, "not-json");
  assert.equal(channel.acked, 1);
});

test("routes by the body URN when the type property is absent", async () => {
  const channel = new FakeChannel();
  let handled = false;
  await new RabbitMQConsumer(channel, "orders", { [URN]: () => { handled = true; } }).handle({
    content: Buffer.from(EnvelopeCodec.encode(envelope(0)), "utf8"),
  });
  assert.ok(handled);
  assert.equal(channel.acked, 1);
});

// --- unknown URN --------------------------------------------------------------

test("unknown URN with fail reports, requeues with attempts + 1 and acks below the cap (no unbounded redelivery)", async () => {
  const channel = new FakeChannel();
  let reported: unknown;
  await new RabbitMQConsumer(channel, "orders", {}, { maxTries: 3, onError: (e: unknown) => { reported = e; } }).handle(incoming(envelope(0)));
  assert.ok(reported instanceof UnknownUrnError);
  const requeue = channel.sent.find((s) => s.queue === "orders");
  assert.equal((EnvelopeCodec.decode(requeue!.body) as Envelope).attempts, 1);
  assert.equal(channel.sent.filter((s) => s.queue === "orders.dlq").length, 0);
  assert.equal(channel.acked, 1);
});

test("unknown URN with fail dead-letters (reason unknown_urn) when the cap is reached", async () => {
  const channel = new FakeChannel();
  await new RabbitMQConsumer(channel, "orders", {}, { maxTries: 3 }).handle(incoming(envelope(2)));
  const dlq = channel.sent.find((s) => s.queue === "orders.dlq");
  assert.equal((EnvelopeCodec.decode(dlq!.body) as Envelope).dead_letter!.reason, "unknown_urn");
  assert.equal(channel.sent.filter((s) => s.queue === "orders").length, 0);
  assert.equal(channel.acked, 1);
});

test("an unknown URN under fail ends after maxTries deliveries when the redelivered copy is fed back", async () => {
  const channel = new FakeChannel();
  const warnings: string[] = [];
  const consumer = new RabbitMQConsumer(channel, "orders", {}, { maxTries: 3, deadLetterQueue: null, onWarn: (m) => warnings.push(m) });
  let delivered = 0;
  let next: AmqpMessage | undefined = incoming(envelope(0));
  while (next !== undefined && delivered < 10) {
    delivered += 1;
    const before = channel.sent.length;
    await consumer.handle(next);
    const requeued = channel.sent.slice(before).find((s) => s.queue === "orders");
    next = requeued === undefined ? undefined : { content: Buffer.from(requeued.body, "utf8") };
  }
  assert.equal(delivered, 3);
  assert.equal(channel.acked, 3);
  assert.equal(warnings.length, 1);
});

test("unknown URN with delete acks without routing", async () => {
  const channel = new FakeChannel();
  await new RabbitMQConsumer(channel, "orders", {}, { unknownUrn: UnknownUrnStrategy.DELETE }).handle(incoming(envelope()));
  assert.equal(channel.acked, 1);
  assert.equal(channel.sent.length, 0);
});

test("unknown URN with dead_letter dead-letters and acks", async () => {
  const channel = new FakeChannel();
  await new RabbitMQConsumer(channel, "orders", {}, { unknownUrn: UnknownUrnStrategy.DEAD_LETTER }).handle(
    incoming(envelope()),
  );
  const dlq = channel.sent.find((s) => s.queue === "orders.dlq");
  assert.equal((EnvelopeCodec.decode(dlq!.body) as Envelope).dead_letter!.reason, "unknown_urn");
  assert.equal(channel.acked, 1);
});

test("run stops when the supplier returns false", async () => {
  const channel = new FakeChannel();
  await new RabbitMQConsumer(channel, "orders", {}).run(() => false);
  assert.equal(channel.acked, 0);
});

// --- idle backoff (no busy-loop on an empty queue) ----------------------------

/**
 * Hand-rolled fake timers (Node 18 has no `mock.timers`): `setTimeout` resolves on the next
 * microtask and advances a virtual clock by the requested delay, recording each delay.
 */
async function withFakeTimers(fn: (clock: { now: number; delays: number[] }) => Promise<void>): Promise<void> {
  const clock = { now: 0, delays: [] as number[] };
  const real = globalThis.setTimeout;
  globalThis.setTimeout = ((cb: () => void, ms?: number) => {
    clock.delays.push(ms ?? 0);
    clock.now += ms ?? 0;
    queueMicrotask(cb);
    return 0 as unknown as ReturnType<typeof setTimeout>;
  }) as typeof setTimeout;
  try {
    await fn(clock);
  } finally {
    globalThis.setTimeout = real;
  }
}

class CountingChannel extends FakeChannel {
  gets = 0;
  override async get(): Promise<AmqpMessage | false> {
    this.gets += 1;
    return super.get();
  }
}

test("run backs off exponentially on an empty queue (bounded basic.get calls)", async () => {
  await withFakeTimers(async (clock) => {
    const channel = new CountingChannel();
    await new RabbitMQConsumer(channel, "orders", {}).run(() => clock.now < 10_000);
    assert.deepEqual(clock.delays.slice(0, 7), [50, 100, 200, 400, 800, 1000, 1000]);
    assert.ok(clock.delays.every((d) => d <= 1000));
    // 10 s of idle time: 5 ramp-up gets + ~9 capped ones — not thousands.
    assert.ok(channel.gets <= 16, `expected a bounded number of gets, got ${channel.gets}`);
  });
});

test("a delivered message resets the idle backoff; options are honoured", async () => {
  await withFakeTimers(async (clock) => {
    const channel = new CountingChannel([false, false, incoming(envelope(0)), false, false]);
    let polls = 0;
    await new RabbitMQConsumer(channel, "orders", { [URN]: () => {} }, {
      idleBackoffMinMs: 10,
      idleBackoffMaxMs: 25,
    }).run(() => ++polls <= 6);
    assert.deepEqual(clock.delays, [10, 20, 10, 20, 25]);
    assert.equal(channel.acked, 1);
  });
});

test("idleBackoffMinMs = 0 disables the idle sleep", async () => {
  await withFakeTimers(async (clock) => {
    const channel = new CountingChannel();
    let polls = 0;
    await new RabbitMQConsumer(channel, "orders", {}, { idleBackoffMinMs: 0 }).run(() => ++polls <= 3);
    assert.equal(channel.gets, 3);
    assert.equal(clock.delays.length, 0);
  });
});

test("non-finite idle backoff bounds are rejected at construction", () => {
  const channel = new CountingChannel();
  assert.throws(() => new RabbitMQConsumer(channel, "orders", {}, { idleBackoffMinMs: Number.NaN }), /finite/);
  assert.throws(() => new RabbitMQConsumer(channel, "orders", {}, { idleBackoffMaxMs: Number.POSITIVE_INFINITY }), /finite/);
  assert.doesNotThrow(() => new RabbitMQConsumer(channel, "orders", {}, { idleBackoffMinMs: -5 }));
});

// --- dead-letter observer (ADR-0039 section 5.1) -------------------------------

function recorder(): { events: DeadLetterEvent[]; observer: DeadLetterObserver } {
  const events: DeadLetterEvent[] = [];
  return { events, observer: (event) => { events.push(event); } };
}

const throwing = (): void => { throw new Error("observer boom"); };
const settle = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));

test("observer: a terminal failure is reported once with queue, dlq and reason", async () => {
  const channel = new FakeChannel();
  const { events, observer } = recorder();
  await new RabbitMQConsumer(channel, "orders", { [URN]: () => { throw new Error("boom"); } }, { maxTries: 3, deadLetterObserver: observer }).handle(
    incoming(envelope(2)),
  );
  assert.deepEqual(events, [{ queue: "orders", deadLetterQueue: "orders.dlq", reason: "failed" }]);
});

test("observer: an unknown URN under dead_letter is reported once", async () => {
  const channel = new FakeChannel();
  const { events, observer } = recorder();
  await new RabbitMQConsumer(channel, "orders", {}, { unknownUrn: UnknownUrnStrategy.DEAD_LETTER, deadLetterObserver: observer }).handle(
    incoming(envelope()),
  );
  assert.deepEqual(events, [{ queue: "orders", deadLetterQueue: "orders.dlq", reason: "unknown_urn" }]);
});

test("observer: a non-conformant body forwarded raw is reported once with an empty reason", async () => {
  const channel = new FakeChannel();
  const { events, observer } = recorder();
  await new RabbitMQConsumer(channel, "orders", {}, { deadLetterObserver: observer }).handle({ content: Buffer.from("not-json", "utf8") });
  assert.deepEqual(events, [{ queue: "orders", deadLetterQueue: "orders.dlq", reason: "" }]);
});

test("observer: a custom deadLetterQueue is reported", async () => {
  const channel = new FakeChannel();
  const { events, observer } = recorder();
  await new RabbitMQConsumer(channel, "orders", { [URN]: () => { throw new Error("x"); } }, { maxTries: 1, deadLetterQueue: "graveyard", deadLetterObserver: observer }).handle(
    incoming(envelope(0)),
  );
  assert.deepEqual(events, [{ queue: "orders", deadLetterQueue: "graveyard", reason: "failed" }]);
});

// --- ADR-0044: a terminal drop with the DLQ off writes exactly one warning -----------------------------------

function dropFields(message: string): Record<string, string> {
  return Object.fromEntries([...message.matchAll(/(\w+)=(\S*)/g)].map((m) => [m[1]!, m[2]!]));
}

test("DLQ off: an exhausted handler failure is acked, writes nothing and logs reason=exhausted with ids, queue and attempts", async () => {
  const channel = new FakeChannel();
  const warnings: string[] = [];
  const env = envelope(2);
  await new RabbitMQConsumer(channel, "orders", { [URN]: () => { throw new Error("boom"); } }, { maxTries: 3, deadLetterQueue: null, onWarn: (m) => warnings.push(m) }).handle(
    incoming(env),
  );
  assert.equal(channel.sent.length, 0);
  assert.equal(channel.acked, 1);
  assert.equal(warnings.length, 1);
  assert.deepEqual(dropFields(warnings[0]!), { reason: "exhausted", meta_id: env.meta.id, trace_id: "trace-1", queue: "orders", attempts: "3" });
});

test("DLQ off: an unknown URN under fail at the cap logs reason=unknown_urn", async () => {
  const channel = new FakeChannel();
  const warnings: string[] = [];
  await new RabbitMQConsumer(channel, "orders", {}, { maxTries: 3, deadLetterQueue: null, onWarn: (m) => warnings.push(m) }).handle(incoming(envelope(2)));
  assert.equal(channel.sent.length, 0);
  assert.equal(channel.acked, 1);
  assert.equal(warnings.length, 1);
  assert.equal(dropFields(warnings[0]!)["reason"], "unknown_urn");
});

test("DLQ off: the dead_letter strategy never writes and logs reason=dead_letter_disabled", async () => {
  const channel = new FakeChannel();
  const warnings: string[] = [];
  await new RabbitMQConsumer(channel, "orders", {}, { unknownUrn: UnknownUrnStrategy.DEAD_LETTER, deadLetterQueue: null, onWarn: (m) => warnings.push(m) }).handle(
    incoming(envelope()),
  );
  assert.equal(channel.sent.length, 0);
  assert.equal(channel.acked, 1);
  assert.equal(warnings.length, 1);
  assert.equal(dropFields(warnings[0]!)["reason"], "dead_letter_disabled");
});

test("DLQ off: a body that is not an envelope is acked, dropped and logged (reason=dead_letter_disabled, empty ids)", async () => {
  const channel = new FakeChannel();
  const warnings: string[] = [];
  await new RabbitMQConsumer(channel, "orders", {}, { deadLetterQueue: null, onWarn: (m) => warnings.push(m) }).handle({ content: Buffer.from("not-json", "utf8") });
  assert.equal(channel.sent.length, 0);
  assert.equal(channel.acked, 1);
  assert.equal(warnings.length, 1);
  assert.deepEqual(dropFields(warnings[0]!), { reason: "dead_letter_disabled", meta_id: "", trace_id: "", queue: "orders" });
});

test("DLQ off: no warning for a retry below the cap, an explicit delete or a delivery with the DLQ on", async () => {
  const warnings: string[] = [];
  const onWarn = (m: string): void => { warnings.push(m); };
  await new RabbitMQConsumer(new FakeChannel(), "orders", { [URN]: () => { throw new Error("x"); } }, { maxTries: 3, deadLetterQueue: null, onWarn }).handle(incoming(envelope(0)));
  await new RabbitMQConsumer(new FakeChannel(), "orders", {}, { unknownUrn: UnknownUrnStrategy.DELETE, deadLetterQueue: null, onWarn }).handle(incoming(envelope()));
  await new RabbitMQConsumer(new FakeChannel(), "orders", { [URN]: () => { throw new Error("x"); } }, { maxTries: 1, onWarn }).handle(incoming(envelope(0)));
  assert.deepEqual(warnings, []);
});

test("observer: not called on success, retry, drop (dlq null) or delete", async () => {
  const { events, observer } = recorder();
  const ok = new FakeChannel();
  await new RabbitMQConsumer(ok, "orders", { [URN]: () => {} }, { deadLetterObserver: observer }).handle(incoming(envelope()));
  const retry = new FakeChannel();
  await new RabbitMQConsumer(retry, "orders", { [URN]: () => { throw new Error("x"); } }, { maxTries: 3, deadLetterObserver: observer }).handle(incoming(envelope(0)));
  const drop = new FakeChannel();
  await new RabbitMQConsumer(drop, "orders", { [URN]: () => { throw new Error("x"); } }, { maxTries: 1, deadLetterQueue: null, deadLetterObserver: observer, onWarn: () => undefined }).handle(incoming(envelope(0)));
  const dropRaw = new FakeChannel();
  await new RabbitMQConsumer(dropRaw, "orders", {}, { deadLetterQueue: null, deadLetterObserver: observer, onWarn: () => undefined }).handle({ content: Buffer.from("not-json", "utf8") });
  const del = new FakeChannel();
  await new RabbitMQConsumer(del, "orders", {}, { unknownUrn: UnknownUrnStrategy.DELETE, deadLetterObserver: observer }).handle(incoming(envelope()));
  assert.deepEqual(events, []);
});

test("observer: not called when the DLQ write fails", async () => {
  class FailingChannel extends FakeChannel {
    override sendToQueue(queue: string, content: Buffer, options?: AmqpProperties): boolean {
      if (queue === "orders.dlq") throw new Error("broker down");
      return super.sendToQueue(queue, content, options);
    }
  }
  const channel = new FailingChannel();
  const { events, observer } = recorder();
  await assert.rejects(
    new RabbitMQConsumer(channel, "orders", { [URN]: () => { throw new Error("x"); } }, { maxTries: 1, deadLetterObserver: observer }).handle(incoming(envelope(0))),
    /broker down/,
  );
  assert.deepEqual(events, []);
  assert.equal(channel.acked, 0);
});

test("observer: a throwing observer does not change the settle outcome", async (t) => {
  const warn = t.mock.method(console, "warn", () => {});
  const channel = new FakeChannel();
  await new RabbitMQConsumer(channel, "orders", { [URN]: () => { throw new Error("x"); } }, { maxTries: 1, deadLetterObserver: throwing }).handle(incoming(envelope(0)));
  assert.equal(channel.sent.filter((s) => s.queue === "orders.dlq").length, 1);
  assert.equal(channel.acked, 1);
  assert.equal(warn.mock.callCount(), 1);
});

test("observer: a rejecting observer does not change the settle outcome", async (t) => {
  const warn = t.mock.method(console, "warn", () => {});
  const channel = new FakeChannel();
  await new RabbitMQConsumer(channel, "orders", {}, { deadLetterObserver: () => Promise.reject(new Error("async boom")) }).handle({
    content: Buffer.from("not-json", "utf8"),
  });
  await settle();
  assert.equal(channel.sent.filter((s) => s.queue === "orders.dlq").length, 1);
  assert.equal(channel.acked, 1);
  assert.equal(warn.mock.callCount(), 1);
});

// --- publishEnvelope / otel seam (ADR-0038 messaging.message.id == wire meta.id) ----------

test("publishEnvelope sends the given envelope unchanged: id, trace_id and extensions kept (GR-1/GR-4)", async () => {
  const built = EnvelopeCodec.make("urn:babel:orders:created", { order_id: 7 }, { queue: "orders", traceId: "trace-ext", meta: { tenant: "acme" } });
  const channel = new FakeChannel();
  const publisher = RabbitMQPublisher.create(channel, "orders");
  const id = await publisher.publishEnvelope(built);
  const wire = EnvelopeCodec.decode(channel.sent[0]!.body) as Envelope;
  assert.deepEqual(wire, built);
  assert.equal(wire.meta.id, built.meta.id);
  assert.equal(wire.trace_id, "trace-ext");
  assert.equal(wire.meta.schema_version, 1);
  assert.equal(id, built.meta.id);
});

test("otel publish: the producer span's messaging.message.id equals the wire meta.id and traceparent rides out of band", async () => {
  const { tracer, exporter } = recordingTracer();
  const channel = new FakeChannel();
  const publisher = RabbitMQPublisher.create(channel, "orders");
  const headers: Record<string, string> = {};
  const id = await otelPublish(
    tracer,
    "urn:babel:orders:created",
    { order_id: 7 },
    (env) => publisher.publishEnvelope(env, { headers }),
    { queue: "orders", headers },
  );
  const wire = EnvelopeCodec.decode(channel.sent[0]!.body) as Envelope;
  assert.equal(producerMessageId(exporter), wire.meta.id);
  assert.equal(id, wire.meta.id);
  assert.equal(wire.trace_id.length > 0, true);
  assert.match(headers["traceparent"] ?? "", /^00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]$/);
  assert.equal(channel.sent[0]!.options!.headers!["traceparent"], headers["traceparent"]);
});

test("otel publish without options.queue writes meta.queue \"default\" (publishEnvelope does not stamp the publisher's queue)", async () => {
  const { tracer, exporter } = recordingTracer();
  const channel = new FakeChannel();
  const publisher = RabbitMQPublisher.create(channel, "orders");
  await otelPublish(tracer, "urn:babel:orders:created", { order_id: 7 }, (env) => publisher.publishEnvelope(env));
  assert.equal((EnvelopeCodec.decode(channel.sent[0]!.body) as Envelope).meta.queue, "default");
  assert.equal(exporter.getFinishedSpans()[0]!.name, "send default");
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
  test(`lone surrogate: forwarded raw to the DLQ and acked, never handled (${label})`, async (t) => {
    if (label.startsWith("core 1.16")) mimicCore116Decode(t);
    const channel = new FakeChannel();
    const body = loneSurrogateBody(envelope(0));
    let handled = 0;
    let reported: unknown;
    await new RabbitMQConsumer(channel, "orders", { [URN]: () => void (handled += 1) }, { onError: (e: unknown) => { reported = e; } }).handle({
      content: Buffer.from(body, "utf8"),
      properties: amqpProperties(envelope(0)),
    });
    assert.equal(handled, 0);
    assert.ok(reported);
    assert.equal(channel.sent.find((s) => s.queue === "orders.dlq")!.body, body);
    assert.equal(channel.acked, 1);
  });
}

test("a throwing onWarn does not skip the ack of a dropped delivery", async () => {
  const channel = new FakeChannel();
  await new RabbitMQConsumer(channel, "orders", { [URN]: () => { throw new Error("x"); } }, { maxTries: 3, deadLetterQueue: null, onWarn: throwingSink, onError: () => undefined }).handle(
    incoming(envelope(2)),
  );
  assert.equal(channel.acked, 1);
  const unknown = new FakeChannel();
  await new RabbitMQConsumer(unknown, "orders", {}, { maxTries: 1, deadLetterQueue: null, onWarn: throwingSink, onError: () => undefined }).handle(incoming(envelope(0)));
  assert.equal(unknown.acked, 1);
});
