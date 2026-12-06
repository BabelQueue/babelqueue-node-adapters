import assert from "node:assert/strict";
import { mock, test } from "node:test";

import { EnvelopeCodec, UnknownUrnStrategy, annotate, redrive } from "@babelqueue/core";
import type { DeadLetterEvent, DeadLetterObserver, Envelope } from "@babelqueue/core";

import {
  KafkaConsumer,
  KafkaPublisher,
  KafkaRedriveIO,
  RetryTopics,
  kafkaHeaders,
  type BabelHandlers,
  type EachMessagePayload,
  type IncomingHeaders,
  type KafkaConsumerClient,
  type KafkaProducerClient,
  type KafkaProducerMessage,
  type KafkaRedriveMessage,
} from "../src/index.js";
import { publish as otelPublish } from "@babelqueue/core/otel";

import { producerMessageId, recordingTracer } from "../../../test-support/otel.js";

const URN = "urn:babel:orders:created";

function envelope(attempts = 0): Envelope {
  return { ...EnvelopeCodec.make(URN, { order_id: 7 }, { queue: "orders", traceId: "trace-1" }), attempts };
}

function payloadFor(env: Envelope, offset = "10", topic = "orders"): EachMessagePayload {
  const headers: IncomingHeaders = {};
  for (const [k, v] of Object.entries(kafkaHeaders(env))) headers[k] = Buffer.from(v, "utf8");
  return {
    topic,
    partition: 0,
    message: {
      value: Buffer.from(EnvelopeCodec.encode(env), "utf8"),
      headers,
      offset,
      timestamp: String(env.meta.created_at),
    },
  };
}

class FakeProducer implements KafkaProducerClient {
  sent: { topic: string; messages: KafkaProducerMessage[] }[] = [];
  async send(record: { topic: string; messages: KafkaProducerMessage[] }): Promise<unknown> {
    this.sent.push(record);
    return {};
  }
}

class FakeConsumer implements KafkaConsumerClient {
  committed: { topic: string; partition: number; offset: string }[] = [];
  eachMessage?: (payload: EachMessagePayload) => Promise<void>;
  async run(config: { autoCommit?: boolean; eachMessage: (p: EachMessagePayload) => Promise<void> }): Promise<void> {
    this.eachMessage = config.eachMessage;
  }
  async commitOffsets(offsets: { topic: string; partition: number; offset: string }[]): Promise<void> {
    this.committed.push(...offsets);
  }
}

function topology(): RetryTopics {
  return new RetryTopics("orders", [5000, 60000]);
}

// --- projection ---------------------------------------------------------------

test("kafkaHeaders projects the contract fields as strings", () => {
  const env = envelope();
  const h = kafkaHeaders(env);
  assert.equal(h["bq-job"], URN);
  assert.equal(h["bq-trace-id"], env.trace_id);
  assert.equal(h["bq-message-id"], env.meta.id);
  assert.equal(h["bq-schema-version"], "1");
  assert.equal(h["bq-source-lang"], env.meta.lang);
  assert.equal(h["bq-attempts"], "0");
  assert.ok(Object.values(h).every((v) => typeof v === "string"));
});

// --- RetryTopics --------------------------------------------------------------

test("RetryTopics names tiers ascending and maps delay/attempt", () => {
  const rt = new RetryTopics("orders", [60000, 5000]);
  assert.equal(rt.tiers[0]!.topic, "orders.retry.1");
  assert.equal(rt.tiers[0]!.delayMs, 5000);
  assert.equal(rt.tiers[1]!.topic, "orders.retry.2");
  assert.equal(rt.dlqTopic, "orders.dlq");
  assert.equal(rt.tierForDelay(3000).topic, "orders.retry.1");
  assert.equal(rt.tierForDelay(10000).topic, "orders.retry.2");
  assert.equal(rt.tierForAttempt(0).topic, "orders.retry.1");
  assert.equal(rt.tierForAttempt(9).topic, "orders.retry.2");
});

test("RetryTopics raises on too-large delay or no tiers", () => {
  assert.throws(() => new RetryTopics("orders", [5000]).tierForDelay(60000));
  assert.throws(() => new RetryTopics("orders", []).tierForAttempt(0));
  assert.equal(new RetryTopics("orders", [], null).dlqTopic, null);
});

// --- publisher ----------------------------------------------------------------

test("publish projects value, headers and timestamp", async () => {
  const producer = new FakeProducer();
  const id = await KafkaPublisher.create(producer, "orders").publish(URN, { order_id: 7 }, { traceId: "trace-1" });
  assert.equal(producer.sent.length, 1);
  const msg = producer.sent[0]!.messages[0]!;
  assert.equal(producer.sent[0]!.topic, "orders");
  assert.equal(msg.headers!["bq-job"], URN);
  assert.equal(msg.headers!["bq-message-id"], id);
  assert.equal(msg.headers!["bq-attempts"], "0");
  const decoded = EnvelopeCodec.decode(String(msg.value));
  assert.equal(EnvelopeCodec.urn(decoded), URN);
  assert.equal(msg.timestamp, String((decoded as Envelope).meta.created_at));
});

test("publish delay without retry topics raises", async () => {
  const producer = new FakeProducer();
  await assert.rejects(
    KafkaPublisher.create(producer, "orders").publish(URN, {}, { delayMs: 30000 }),
    /retry topics/,
  );
});

test("publish delay routes to the smallest sufficient retry tier", async () => {
  const producer = new FakeProducer();
  await KafkaPublisher.withRetryTopics(producer, topology()).publish(URN, {}, { delayMs: 30000 });
  const msg = producer.sent[0]!;
  assert.equal(msg.topic, "orders.retry.2");
  assert.equal(msg.messages[0]!.headers!["bq-delay"], "30000");
  assert.equal(msg.messages[0]!.headers!["bq-original-topic"], "orders");
});

// --- consumer -----------------------------------------------------------------

test("success processes then commits", async () => {
  const consumer = new FakeConsumer();
  let seen = -1;
  const handlers: BabelHandlers = { [URN]: (env) => void (seen = env.attempts) };
  await new KafkaConsumer(consumer, handlers).handle(payloadFor(envelope(0), "41"));
  assert.equal(seen, 0);
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "42" }]);
});

test("attempts header is authoritative", async () => {
  const consumer = new FakeConsumer();
  let seen = -1;
  await new KafkaConsumer(consumer, { [URN]: (env) => void (seen = env.attempts) }).handle(payloadFor(envelope(2)));
  assert.equal(seen, 2);
});

test("throwing handler republishes to retry with attempts+1", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  let reported: unknown = null;
  const handlers: BabelHandlers = {
    [URN]: () => {
      throw new Error("boom");
    },
  };
  await new KafkaConsumer(consumer, handlers, {
    producer,
    retryTopics: topology(),
    maxTries: 3,
    onError: (e) => void (reported = e),
  }).handle(payloadFor(envelope(0), "10"));

  assert.ok(reported instanceof Error);
  const retry = producer.sent[0]!;
  assert.equal(retry.topic, "orders.retry.1");
  assert.equal(retry.messages[0]!.headers!["bq-attempts"], "1");
  assert.equal(retry.messages[0]!.headers!["bq-delay"], "5000");
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "11" }]);
});

test("terminal failure goes to the DLQ with a dead_letter block", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  const handlers: BabelHandlers = {
    [URN]: () => {
      throw new Error("boom");
    },
  };
  await new KafkaConsumer(consumer, handlers, { producer, retryTopics: topology(), maxTries: 3 }).handle(
    payloadFor(envelope(2), "7"),
  );
  const dlq = producer.sent[0]!;
  assert.equal(dlq.topic, "orders.dlq");
  const dead = EnvelopeCodec.decode(String(dlq.messages[0]!.value)) as Envelope;
  assert.equal(dead.dead_letter!.reason, "failed");
});

test("no tiers and no DLQ: a failing handler is redelivered in place (rethrown, not committed) below the cap", async () => {
  const consumer = new FakeConsumer();
  const handlers: BabelHandlers = {
    [URN]: () => {
      throw new Error("boom");
    },
  };
  const errors: unknown[] = [];
  await assert.rejects(new KafkaConsumer(consumer, handlers, { onError: (e) => void errors.push(e) }).handle(payloadFor(envelope(0))), /boom/);
  assert.equal(consumer.committed.length, 0);
  assert.equal(errors.length, 1, "the failure is reported");
});

test("no tiers and no DLQ: a failing handler is redelivered until maxTries, then committed with one reason=exhausted warning", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  const warnings: string[] = [];
  const errors: unknown[] = [];
  let calls = 0;
  const env = envelope(0);
  const kafka = new KafkaConsumer(consumer, { [URN]: () => { calls += 1; throw new Error("boom"); } }, {
    producer,
    maxTries: 3,
    onWarn: (m) => warnings.push(m),
    onError: (e) => void errors.push(e),
  });
  await assert.rejects(kafka.handle(payloadFor(env, "30")), /boom/);
  await assert.rejects(kafka.handle(payloadFor(env, "30")), /boom/);
  assert.deepEqual(consumer.committed, []);
  assert.deepEqual(warnings, []);

  await kafka.handle(payloadFor(env, "30"));

  assert.equal(calls, 3);
  assert.equal(errors.length, 3, "every delivery is reported");
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "31" }]);
  assert.equal(producer.sent.length, 0, "nothing is republished or dead-lettered");
  assert.equal(warnings.length, 1);
  assert.deepEqual(dropFields(warnings[0]!), { reason: "exhausted", meta_id: env.meta.id, trace_id: "trace-1", queue: "orders", attempts: "3" });
});

test("no tiers and no DLQ: the count is per offset, includes the attempts the record carries, and restarts after the drop", async () => {
  const consumer = new FakeConsumer();
  const warnings: string[] = [];
  const kafka = new KafkaConsumer(consumer, { [URN]: () => { throw new Error("boom"); } }, { maxTries: 3, onWarn: (m) => warnings.push(m), onError: () => undefined });
  await assert.rejects(kafka.handle(payloadFor(envelope(0), "1")));
  await assert.rejects(kafka.handle(payloadFor(envelope(0), "2")));
  assert.deepEqual(warnings, [], "two offsets, one delivery each");
  await kafka.handle(payloadFor(envelope(2), "3")); // carried attempts 2 + this delivery = 3
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "4" }]);
  assert.equal(warnings.length, 1);
  // the dropped offset's counter is gone: a record that comes back at the same offset starts again
  await assert.rejects(kafka.handle(payloadFor(envelope(0), "3")));
  assert.equal(consumer.committed.length, 1);
});

test("no tiers and no DLQ: a delay or release still raises (it needs a tier) and is not counted away", async () => {
  const consumer = new FakeConsumer();
  await assert.rejects(
    new KafkaConsumer(consumer, {}, { unknownUrn: UnknownUrnStrategy.RELEASE, producer: new FakeProducer() }).handle(payloadFor(envelope(0))),
    /retry topics/,
  );
  assert.equal(consumer.committed.length, 0);
});

test("with tiers the handler-failure path is unchanged: retry to the tier, then the DLQ at the cap", async () => {
  const failing: BabelHandlers = { [URN]: () => { throw new Error("boom"); } };
  const producer = new FakeProducer();
  const consumer = new FakeConsumer();
  const kafka = new KafkaConsumer(consumer, failing, { producer, retryTopics: new RetryTopics("orders", [5000]), maxTries: 3, onError: () => undefined });
  await kafka.handle(payloadFor(envelope(0), "1"));
  assert.equal(producer.sent[0]!.topic, "orders.retry.1");
  await kafka.handle(payloadFor(envelope(2), "2"));
  assert.equal(producer.sent[1]!.topic, "orders.dlq");
  assert.equal(consumer.committed.length, 2);
});

test("no tiers but a DLQ: a failing handler is NOT dead-lettered on the first failure; it is redelivered in place up to maxTries", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  const errors: unknown[] = [];
  const warnings: string[] = [];
  let calls = 0;
  const kafka = new KafkaConsumer(consumer, { [URN]: () => { calls += 1; throw new Error("boom"); } }, {
    producer,
    retryTopics: new RetryTopics("orders", []), // no tiers, default DLQ orders.dlq
    maxTries: 3,
    onError: (e) => void errors.push(e),
    onWarn: (m) => warnings.push(m),
  });
  const env = envelope(0);
  await assert.rejects(kafka.handle(payloadFor(env, "20")), /boom/);
  await assert.rejects(kafka.handle(payloadFor(env, "20")), /boom/);
  assert.equal(producer.sent.length, 0, "nothing is written to the DLQ while the retry is in progress");
  assert.deepEqual(consumer.committed, []);

  await kafka.handle(payloadFor(env, "20"));

  assert.equal(calls, 3);
  assert.equal(errors.length, 3);
  assert.equal(producer.sent.length, 1);
  assert.equal(producer.sent[0]!.topic, "orders.dlq");
  const dead = EnvelopeCodec.decode(String(producer.sent[0]!.messages[0]!.value)) as Envelope;
  assert.equal(dead.dead_letter!.reason, "failed");
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "21" }]);
  assert.deepEqual(warnings, [], "the DLQ is on: no terminal-drop warning");
});

test("no tiers but a DLQ: the carried attempts count, so a record already at maxTries - 1 is dead-lettered on its first delivery here", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  await new KafkaConsumer(consumer, { [URN]: () => { throw new Error("boom"); } }, {
    producer,
    retryTopics: new RetryTopics("orders", []),
    maxTries: 3,
    onError: () => undefined,
  }).handle(payloadFor(envelope(2), "4"));
  assert.equal(producer.sent[0]!.topic, "orders.dlq");
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "5" }]);
});

test("unknown URN fail throws and does not commit below the cap", async () => {
  const consumer = new FakeConsumer();
  await assert.rejects(new KafkaConsumer(consumer, {}).handle(payloadFor(envelope(0))));
  assert.equal(consumer.committed.length, 0);
});

// --- ADR-0044: bounded `fail`, and a terminal drop with no DLQ topic writes exactly one warning -------------

function dropFields(message: string): Record<string, string> {
  return Object.fromEntries([...message.matchAll(/(\w+)=(\S*)/g)].map((m) => [m[1]!, m[2]!]));
}

test("unknown URN fail: the same offset is redelivered until maxTries, then dead-lettered and committed (partition not stuck)", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  const errors: unknown[] = [];
  const kafka = new KafkaConsumer(consumer, {}, { producer, retryTopics: topology(), maxTries: 3, onError: (e) => void errors.push(e) });
  const env = envelope(0);
  await assert.rejects(kafka.handle(payloadFor(env, "40")));
  await assert.rejects(kafka.handle(payloadFor(env, "40")));
  assert.equal(consumer.committed.length, 0);
  assert.equal(producer.sent.length, 0);

  await kafka.handle(payloadFor(env, "40"));

  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "41" }]);
  assert.equal(producer.sent.length, 1);
  assert.equal(producer.sent[0]!.topic, "orders.dlq");
  assert.equal((EnvelopeCodec.decode(String(producer.sent[0]!.messages[0]!.value)) as Envelope).dead_letter!.reason, "unknown_urn");
  assert.equal(errors.length, 3, "every delivery is reported");
});

test("unknown URN fail: the delivery count is per offset and the carried attempts count too", async () => {
  const consumer = new FakeConsumer();
  const warnings: string[] = [];
  const kafka = new KafkaConsumer(consumer, {}, { maxTries: 3, onWarn: (m) => warnings.push(m) });
  await assert.rejects(kafka.handle(payloadFor(envelope(0), "1")));
  await assert.rejects(kafka.handle(payloadFor(envelope(0), "2")));
  assert.deepEqual(warnings, [], "two offsets, one delivery each: nothing is at the cap");
  await assert.rejects(kafka.handle(payloadFor(envelope(1), "3")));
  await kafka.handle(payloadFor(envelope(2), "4"));
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "5" }]);
  assert.equal(warnings.length, 1);
});

test("DLQ off: unknown URN under fail at the cap is committed, writes nothing and logs reason=unknown_urn", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  const warnings: string[] = [];
  const env = envelope(0);
  const kafka = new KafkaConsumer(consumer, {}, { producer, retryTopics: new RetryTopics("orders", [5000], null), maxTries: 2, onWarn: (m) => warnings.push(m) });
  await assert.rejects(kafka.handle(payloadFor(env, "9")));
  assert.deepEqual(warnings, []);
  await kafka.handle(payloadFor(env, "9"));
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "10" }]);
  assert.equal(producer.sent.length, 0);
  assert.equal(warnings.length, 1);
  assert.deepEqual(dropFields(warnings[0]!), { reason: "unknown_urn", meta_id: env.meta.id, trace_id: "trace-1", queue: "orders", attempts: "2" });
});

test("DLQ off: an exhausted handler failure is committed and logs reason=exhausted", async () => {
  const consumer = new FakeConsumer();
  const warnings: string[] = [];
  const env = envelope(2);
  await new KafkaConsumer(consumer, { [URN]: () => { throw new Error("boom"); } }, {
    producer: new FakeProducer(),
    retryTopics: new RetryTopics("orders", [5000], null),
    maxTries: 3,
    onWarn: (m) => warnings.push(m),
  }).handle(payloadFor(env, "7"));
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "8" }]);
  assert.equal(warnings.length, 1);
  assert.deepEqual(dropFields(warnings[0]!), { reason: "exhausted", meta_id: env.meta.id, trace_id: "trace-1", queue: "orders", attempts: "3" });
});

test("DLQ off: the dead_letter strategy never writes and logs reason=dead_letter_disabled", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  const warnings: string[] = [];
  await new KafkaConsumer(consumer, {}, {
    producer,
    retryTopics: new RetryTopics("orders", [5000], null),
    unknownUrn: UnknownUrnStrategy.DEAD_LETTER,
    onWarn: (m) => warnings.push(m),
  }).handle(payloadFor(envelope(0), "3"));
  assert.equal(producer.sent.length, 0);
  assert.equal(consumer.committed.length, 1);
  assert.equal(warnings.length, 1);
  assert.equal(dropFields(warnings[0]!)["reason"], "dead_letter_disabled");
});

test("DLQ off: a poison body is committed and logged (reason=dead_letter_disabled), the ids empty when it is not an envelope", async () => {
  const consumer = new FakeConsumer();
  const warnings: string[] = [];
  const payload: EachMessagePayload = { topic: "orders", partition: 0, message: { value: Buffer.from("not-json", "utf8"), headers: {}, offset: "5", timestamp: "0" } };
  await new KafkaConsumer(consumer, {}, { onWarn: (m) => warnings.push(m) }).handle(payload);
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "6" }]);
  assert.equal(warnings.length, 1);
  assert.deepEqual(dropFields(warnings[0]!), { reason: "dead_letter_disabled", meta_id: "", trace_id: "", queue: "orders", attempts: "0" });
});

test("DLQ off: a version-gated record is committed and logged with the ids of its body", async () => {
  const consumer = new FakeConsumer();
  const warnings: string[] = [];
  const env = envelope(0);
  const payload = payloadFor(env, "12");
  payload.message.headers!["bq-schema-version"] = Buffer.from("2", "utf8");
  await new KafkaConsumer(consumer, {}, { onWarn: (m) => warnings.push(m) }).handle(payload);
  assert.equal(consumer.committed.length, 1);
  assert.equal(warnings.length, 1);
  assert.deepEqual(dropFields(warnings[0]!), { reason: "dead_letter_disabled", meta_id: env.meta.id, trace_id: "trace-1", queue: "orders" });
});

test("no terminal-drop warning when the DLQ is on, for delete, or for a retry below the cap", async () => {
  const warnings: string[] = [];
  const onWarn = (m: string): void => void warnings.push(m);
  const failing: BabelHandlers = { [URN]: () => { throw new Error("boom"); } };
  await new KafkaConsumer(new FakeConsumer(), failing, { producer: new FakeProducer(), retryTopics: topology(), maxTries: 3, onWarn }).handle(payloadFor(envelope(2)));
  await new KafkaConsumer(new FakeConsumer(), {}, { unknownUrn: UnknownUrnStrategy.DELETE, onWarn }).handle(payloadFor(envelope(0)));
  await new KafkaConsumer(new FakeConsumer(), failing, { producer: new FakeProducer(), retryTopics: new RetryTopics("orders", [5000], null), maxTries: 3, onWarn }).handle(payloadFor(envelope(0)));
  assert.deepEqual(warnings, []);
});

test("unknown URN delete commits", async () => {
  const consumer = new FakeConsumer();
  await new KafkaConsumer(consumer, {}, { unknownUrn: UnknownUrnStrategy.DELETE }).handle(payloadFor(envelope(0), "8"));
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "9" }]);
});

test("unknown URN dead_letter goes to the DLQ", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  await new KafkaConsumer(consumer, {}, {
    producer,
    retryTopics: topology(),
    unknownUrn: UnknownUrnStrategy.DEAD_LETTER,
  }).handle(payloadFor(envelope(0)));
  const dlq = producer.sent[0]!;
  assert.equal(dlq.topic, "orders.dlq");
  const dead = EnvelopeCodec.decode(String(dlq.messages[0]!.value)) as Envelope;
  assert.equal(dead.dead_letter!.reason, "unknown_urn");
});

test("unknown URN release republishes to retry", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  await new KafkaConsumer(consumer, {}, {
    producer,
    retryTopics: topology(),
    unknownUrn: UnknownUrnStrategy.RELEASE,
  }).handle(payloadFor(envelope(0)));
  assert.equal(producer.sent[0]!.topic, "orders.retry.1");
});

/** The single DLQ record's value parsed as JSON, with the poison `dead_letter` block checked and returned. */
function poisonDlq(
  producer: FakeProducer,
  originalQueue = "orders",
  attempts = 0,
  exception = "BabelQueueError",
): Record<string, unknown> {
  assert.equal(producer.sent.length, 1);
  assert.equal(producer.sent[0]!.topic, "orders.dlq");
  const value = producer.sent[0]!.messages[0]!.value;
  const body = JSON.parse(Buffer.isBuffer(value) ? value.toString("utf8") : value) as Record<string, unknown>;
  const dl = body.dead_letter as Record<string, unknown>;
  assert.deepEqual(Object.keys(dl), ["reason", "error", "exception", "failed_at", "original_queue", "attempts", "lang"]);
  assert.equal(dl.reason, "poison");
  assert.equal(typeof dl.error, "string");
  assert.equal(dl.exception, exception);
  assert.equal(typeof dl.failed_at, "number");
  assert.equal(dl.original_queue, originalQueue);
  assert.equal(dl.attempts, attempts);
  assert.equal(dl.lang, "node");
  return body;
}

test("poison body is wrapped as {raw} with a dead_letter reason=poison and the key is preserved", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  let reported: unknown = null;
  const payload: EachMessagePayload = {
    topic: "orders",
    partition: 0,
    message: { value: Buffer.from("not-json", "utf8"), key: Buffer.from("k-1", "utf8"), headers: {}, offset: "4" },
  };
  await new KafkaConsumer(consumer, {}, { producer, retryTopics: topology(), onError: (e) => void (reported = e) }).handle(
    payload,
  );
  const body = poisonDlq(producer);
  assert.deepEqual(Object.keys(body), ["raw", "dead_letter"]);
  assert.equal(body.raw, "not-json");
  assert.deepEqual(producer.sent[0]!.messages[0]!.key, Buffer.from("k-1", "utf8"));
  assert.deepEqual(producer.sent[0]!.messages[0]!.headers, { "bq-attempts": "0", "bq-original-topic": "orders" });
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "5" }]);
  assert.ok(reported);
});

test("poison: a JSON object body keeps its keys verbatim (splice) and bq-attempts feeds attempts", async () => {
  const producer = new FakeProducer();
  const consumer = new FakeConsumer();
  const value = '{"foo":"bar","n":[1,2],"data":"not-an-object"}';
  const payload = rawPayload(value, { "bq-attempts": Buffer.from("2", "utf8") });
  await new KafkaConsumer(consumer, {}, { producer, retryTopics: topology() }).handle(payload);
  const sent = String(producer.sent[0]!.messages[0]!.value);
  assert.ok(sent.startsWith(value.slice(0, -1) + ',"dead_letter":'), sent);
  const body = poisonDlq(producer, "orders", 2);
  assert.equal(body.foo, "bar");
  assert.deepEqual(body.n, [1, 2]);
  assert.equal(body.data, "not-an-object");
  assert.equal("raw" in body, false);
  assert.equal(producer.sent[0]!.messages[0]!.headers!["bq-attempts"], "2");
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "5" }]);
});

test("poison: an object that already has a top-level dead_letter is wrapped, not spliced (ADR-0035)", async () => {
  const producer = new FakeProducer();
  const value = '{"foo":"bar","dead_letter":{"reason":"failed"},"data":"not-an-object"}';
  await new KafkaConsumer(new FakeConsumer(), {}, { producer, retryTopics: topology() }).handle(rawPayload(value));
  const body = poisonDlq(producer);
  assert.equal(body.raw, value);
  assert.equal("raw_encoding" in body, false);
  assert.equal("foo" in body, false);
});

test("poison: an invalid UTF-8 body is carried as base64 with raw_encoding, never U+FFFD (ADR-0035)", async () => {
  const bytes = Buffer.from([0x7b, 0x22, 0x61, 0x22, 0x3a, 0x22, 0xff, 0xfe, 0x22, 0x7d]); // {"a":"<ff><fe>"}
  for (const value of [bytes, Buffer.from([0xff, 0xfe, 0x00, 0x80])]) {
    const producer = new FakeProducer();
    const payload: EachMessagePayload = { topic: "orders", partition: 0, message: { value, headers: {}, offset: "4" } };
    await new KafkaConsumer(new FakeConsumer(), {}, { producer, retryTopics: topology() }).handle(payload);
    const body = poisonDlq(producer);
    assert.deepEqual(Object.keys(body), ["raw", "raw_encoding", "dead_letter"]);
    assert.equal(body.raw_encoding, "base64");
    assert.deepEqual(Buffer.from(body.raw as string, "base64"), value);
    assert.equal(String(producer.sent[0]!.messages[0]!.value).includes("\ufffd"), false);
  }
});

test("poison: valid UTF-8 raw omits raw_encoding", async () => {
  const producer = new FakeProducer();
  await new KafkaConsumer(new FakeConsumer(), {}, { producer, retryTopics: topology() }).handle(rawPayload("héllo"));
  const body = poisonDlq(producer);
  assert.equal(body.raw, "héllo");
  assert.equal("raw_encoding" in body, false);
});

test("poison: a non-object JSON root, trailing tokens and an empty or absent value are wrapped under raw", async () => {
  for (const value of ["[1,2]", "42", '"str"', '{"a":1} {"b":2}', "", null]) {
    const producer = new FakeProducer();
    const payload: EachMessagePayload = {
      topic: "orders",
      partition: 0,
      message: { value: value === null ? null : Buffer.from(value, "utf8"), headers: {}, offset: "4" },
    };
    await new KafkaConsumer(new FakeConsumer(), {}, { producer, retryTopics: topology() }).handle(payload);
    const body = poisonDlq(producer);
    assert.equal(body.raw, value ?? "", JSON.stringify(value));
  }
});

test("poison: wrong member types are undecodable (data/meta not objects, job/trace_id not strings, attempts not a number)", async () => {
  for (const value of ['{"job":5}', '{"trace_id":1}', '{"data":[]}', '{"meta":"x"}', '{"attempts":"1"}', '{"dead_letter":3}',
    '{"meta":{"created_at":"2026"}}', '{"meta":{"id":5}}', '{"attempts":1.5}', '{"dead_letter":{"attempts":"3"}}',
    '{"meta":{"schema_version":"1"}}']) {
    const producer = new FakeProducer();
    await new KafkaConsumer(new FakeConsumer(), {}, { producer, retryTopics: topology() }).handle(rawPayload(value));
    const body = poisonDlq(producer);
    assert.match(String((body.dead_letter as Record<string, unknown>).error), /Undecodable BabelQueue body/, value);
  }
});

test("poison: numbers a double cannot carry (beyond 2^53, 1e400) and respellings stay verbatim in the spliced record", async () => {
  for (const value of [
    '{"job":"x","data":[1],"id":12345678901234567890}',
    '{"job":"x","data":[1],"ids":[1,-9007199254740993]}',
    '{"job":"x","data":[1],"big":1e400}',
    '{"job":"x","data":[1],"n":9007199254740993.0}',
    '{"job":"x","data":[1],"a":1.0,"b":1e2,"c":10e-1,"s":"99999999999999999999"}',
    '{"job":"x","data":[1],"dup":1,"dup":2}',
  ]) {
    const producer = new FakeProducer();
    await new KafkaConsumer(new FakeConsumer(), {}, { producer, retryTopics: topology() }).handle(rawPayload(value));
    const sent = String(producer.sent[0]!.messages[0]!.value);
    assert.ok(sent.startsWith(value.slice(0, -1) + ',"dead_letter":'), sent);
    assert.equal(sent.includes('"raw"'), false);
  }
});

test("poison: an empty key stays empty and a missing key stays missing", async () => {
  const withEmpty = new FakeProducer();
  const emptyKey = rawPayload("not-json");
  emptyKey.message.key = Buffer.alloc(0);
  await new KafkaConsumer(new FakeConsumer(), {}, { producer: withEmpty, retryTopics: topology() }).handle(emptyKey);
  assert.deepEqual(withEmpty.sent[0]!.messages[0]!.key, Buffer.alloc(0));

  const noKey = new FakeProducer();
  await new KafkaConsumer(new FakeConsumer(), {}, { producer: noKey, retryTopics: topology() }).handle(rawPayload("not-json"));
  assert.equal("key" in noKey.sent[0]!.messages[0]!, false);
});

test("poison: the original topic of a retried record is kept and the contract headers are projected from the body", async () => {
  const producer = new FakeProducer();
  const payload = rawPayload(
    '{"job":"urn:babel:orders:created","trace_id":"t-9","meta":{"id":"m-1","schema_version":1,"lang":"php"},"data":5}',
    { "bq-original-topic": Buffer.from("billing", "utf8") },
  );
  await new KafkaConsumer(new FakeConsumer(), {}, { producer, retryTopics: topology() }).handle(payload);
  const body = poisonDlq(producer, "billing");
  assert.equal(body.job, "urn:babel:orders:created");
  assert.deepEqual(producer.sent[0]!.messages[0]!.headers, {
    "bq-job": "urn:babel:orders:created",
    "bq-trace-id": "t-9",
    "bq-message-id": "m-1",
    "bq-schema-version": "1",
    "bq-source-lang": "php",
    "bq-attempts": "0",
    "bq-original-topic": "billing",
  });
});

test("poison: a failing DLQ write leaves the record uncommitted", async () => {
  const consumer = new FakeConsumer();
  const producer: KafkaProducerClient = {
    send: async () => {
      throw new Error("broker down");
    },
  };
  await assert.rejects(
    new KafkaConsumer(consumer, {}, { producer, retryTopics: topology() }).handle(rawPayload("not-json")),
    /broker down/,
  );
  assert.deepEqual(consumer.committed, []);
});

test("poison: with no DLQ configured the record is just committed", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  await new KafkaConsumer(consumer, {}, { producer, retryTopics: new RetryTopics("orders", [], null) }).handle(rawPayload("not-json"));
  assert.equal(producer.sent.length, 0);
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "5" }]);
});

test("run wires a manual-commit eachMessage loop", async () => {
  const consumer = new FakeConsumer();
  let seen = -1;
  await new KafkaConsumer(consumer, { [URN]: (env) => void (seen = env.attempts) }).run();
  assert.ok(consumer.eachMessage, "run should register eachMessage");
  await consumer.eachMessage!(payloadFor(envelope(0)));
  assert.equal(seen, 0);
});

function richPayload(value: Buffer | null): EachMessagePayload {
  return {
    topic: "orders",
    partition: 2,
    message: {
      value,
      key: Buffer.from("order-7", "utf8"),
      headers: {
        "x-tenant": Buffer.from("acme", "utf8"),
        "x-str": "plain",
        "x-multi": [Buffer.from("a", "utf8"), "b"],
        "x-undef": undefined,
        "bq-original-topic": Buffer.from("orders", "utf8"),
      },
      offset: "20",
    },
  };
}

test("poison DLQ (decode error): wrapped body, the original key is carried, inbound custom headers are not copied", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  const payload = richPayload(Buffer.from("not-json", "utf8"));
  await new KafkaConsumer(consumer, {}, { producer, retryTopics: topology() }).handle(payload);
  const body = poisonDlq(producer);
  assert.equal(body.raw, "not-json");
  const sent = producer.sent[0]!.messages[0]!;
  assert.deepEqual(sent.key, Buffer.from("order-7", "utf8"));
  assert.notEqual(sent.key, payload.message.key);
  assert.deepEqual(sent.headers, { "bq-attempts": "0", "bq-original-topic": "orders" });
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 2, offset: "21" }]);
});

test("poison DLQ (typed-invalid envelope): wrapped with its keys kept, the original key is carried", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  const payload = richPayload(Buffer.from('{"foo":"bar","meta":{"created_at":"2026"}}', "utf8"));
  await new KafkaConsumer(consumer, {}, { producer, retryTopics: topology() }).handle(payload);
  const body = poisonDlq(producer);
  assert.equal(body.foo, "bar");
  assert.equal((body.dead_letter as Record<string, unknown>).error, "Undecodable BabelQueue body: 'meta.created_at' must be an integer.");
  assert.deepEqual(producer.sent[0]!.messages[0]!.key, Buffer.from("order-7", "utf8"));
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 2, offset: "21" }]);
});

test("raw DLQ (version gate): the original key and headers are forwarded", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  const payload = richPayload(payloadFor(envelope(0)).message.value);
  payload.message.headers!["bq-schema-version"] = Buffer.from("2", "utf8");
  await new KafkaConsumer(consumer, { [URN]: () => undefined }, { producer, retryTopics: topology() }).handle(payload);
  const sent = producer.sent[0]!.messages[0]!;
  assert.deepEqual(sent.key, Buffer.from("order-7", "utf8"));
  assert.deepEqual(sent.headers!["x-multi"], [Buffer.from("a", "utf8"), Buffer.from("b", "utf8")]);
  assert.deepEqual(sent.headers!["bq-schema-version"], Buffer.from("2", "utf8"));
  assert.deepEqual(sent.value, payload.message.value);
});

test("raw DLQ (version gate): a record without a key or headers forwards no key and an empty header set", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  const payload: EachMessagePayload = {
    topic: "orders",
    partition: 0,
    message: { value: Buffer.from("not-json", "utf8"), offset: "1", key: null, headers: { "bq-schema-version": "2" } },
  };
  await new KafkaConsumer(consumer, {}, { producer, retryTopics: topology() }).handle(payload);
  const sent = producer.sent[0]!.messages[0]!;
  assert.equal("key" in sent, false);
  assert.deepEqual(sent.headers, { "bq-schema-version": Buffer.from("2", "utf8") });
  assert.deepEqual(sent.value, payload.message.value);
});

test("raw DLQ (version gate): a null-valued header is dropped, the forward succeeds and the offset is committed", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  const payload: EachMessagePayload = {
    topic: "orders",
    partition: 1,
    message: {
      value: Buffer.from("not-json", "utf8"),
      offset: "9",
      // A null array element is not in the declared header type; the cast keeps the runtime case covered.
      headers: {
        "bq-schema-version": Buffer.from("2", "utf8"),
        foo: null,
        "x-keep": Buffer.from("v", "utf8"),
        "x-arr": [null, Buffer.from("a", "utf8")] as unknown as Buffer[],
      },
    },
  };
  await new KafkaConsumer(consumer, {}, { producer, retryTopics: topology() }).handle(payload);
  assert.equal(producer.sent.length, 1);
  const sent = producer.sent[0]!.messages[0]!;
  assert.equal("foo" in sent.headers!, false);
  assert.deepEqual(sent.headers!["x-keep"], Buffer.from("v", "utf8"));
  assert.deepEqual(sent.headers!["x-arr"], [Buffer.from("a", "utf8")]);
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 1, offset: "10" }]);
});

// --- schema-version gate (contract §6.7) ---------------------------------------

function gatePayload(version: string | Buffer | null | undefined, body = payloadFor(envelope(0))): EachMessagePayload {
  const headers: IncomingHeaders = { ...body.message.headers };
  delete headers["bq-schema-version"];
  if (version !== undefined) headers["bq-schema-version"] = version;
  return { ...body, message: { ...body.message, headers } };
}

test("gate: a missing or blank bq-schema-version header follows the normal decode path", async () => {
  for (const version of [undefined, "", " \t", "\n\u000b\f\r", Buffer.from("  ", "utf8")]) {
    const consumer = new FakeConsumer();
    let calls = 0;
    await new KafkaConsumer(consumer, { [URN]: () => void (calls += 1) }).handle(gatePayload(version));
    assert.equal(calls, 1, JSON.stringify(version));
    assert.equal(consumer.committed.length, 1);
  }
});

test("gate: a null bq-schema-version header value is treated as absent and decodes", async () => {
  const consumer = new FakeConsumer();
  let calls = 0;
  const errors: unknown[] = [];
  await new KafkaConsumer(consumer, { [URN]: () => void (calls += 1) }, { onError: (e) => void errors.push(e) }).handle(
    gatePayload(null),
  );
  assert.equal(calls, 1);
  assert.equal(errors.length, 0);
  assert.equal(consumer.committed.length, 1);
});

test("gate: \"1\" (Buffer or string) is decoded and the handler runs", async () => {
  for (const version of ["1", Buffer.from("1", "utf8")]) {
    const consumer = new FakeConsumer();
    let calls = 0;
    await new KafkaConsumer(consumer, { [URN]: () => void (calls += 1) }).handle(gatePayload(version));
    assert.equal(calls, 1);
  }
});

test("gate: an unsupported version is dead-lettered raw as poison and committed without decoding", async () => {
  for (const version of ["2", "x", "01", " 1", "\u00a0", Buffer.from("2", "utf8")]) {
    const consumer = new FakeConsumer();
    const producer = new FakeProducer();
    let calls = 0;
    const errors: unknown[] = [];
    const payload = gatePayload(version);
    await new KafkaConsumer(
      consumer,
      { [URN]: () => void (calls += 1) },
      { producer, retryTopics: topology(), onError: (e, env) => void errors.push([e, env]) },
    ).handle(payload);

    assert.equal(calls, 0, JSON.stringify(version));
    assert.equal(producer.sent.length, 1);
    assert.equal(producer.sent[0]!.topic, "orders.dlq");
    assert.deepEqual(producer.sent[0]!.messages[0]!.value, payload.message.value);
    // Literal expectation (not derived from the implementation): every inbound header is a Buffer
    // except the version under test, which is forwarded as its Buffer-encoded value.
    assert.deepEqual(producer.sent[0]!.messages[0]!.headers, {
      ...payload.message.headers,
      "bq-schema-version": Buffer.from(version),
    });
    assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "11" }]);
    assert.equal(errors.length, 1);
    assert.equal((errors[0] as unknown[])[1], null);
  }
});

test("gate: without a DLQ the rejected record is only reported and committed", async () => {
  const consumer = new FakeConsumer();
  let calls = 0;
  let errors = 0;
  await new KafkaConsumer(consumer, { [URN]: () => void (calls += 1) }, { onError: () => void (errors += 1) }).handle(
    gatePayload("2"),
  );
  assert.equal(calls, 0);
  assert.equal(errors, 1);
  assert.equal(consumer.committed.length, 1);
});

test("gate: a failing DLQ produce does not commit and never reaches the handler", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  producer.send = async () => {
    throw new Error("dlq produce failed");
  };
  let calls = 0;
  await assert.rejects(
    new KafkaConsumer(consumer, { [URN]: () => void (calls += 1) }, {
      producer,
      retryTopics: topology(),
    }).handle(gatePayload("2")),
    /dlq produce failed/,
  );
  assert.equal(calls, 0);
  assert.deepEqual(consumer.committed, []);
});

test("gate: a DLQ configured without a producer does not commit and never reaches the handler", async () => {
  const consumer = new FakeConsumer();
  let calls = 0;
  await assert.rejects(
    new KafkaConsumer(consumer, { [URN]: () => void (calls += 1) }, { retryTopics: topology() }).handle(gatePayload("2")),
  );
  assert.equal(calls, 0);
  assert.deepEqual(consumer.committed, []);
});

// --- record key preservation (retry / release / envelope DLQ / raw DLQ) ---------

const KEY_CASES: { name: string; key: Buffer | null | undefined }[] = [
  { name: "keyed", key: Buffer.from("order-1042", "utf8") },
  { name: "empty key", key: Buffer.alloc(0) },
  { name: "null key", key: null },
  { name: "absent key", key: undefined },
];

function keyedPayload(env: Envelope, key: Buffer | null | undefined): EachMessagePayload {
  const payload = payloadFor(env);
  if (key !== undefined) payload.message.key = key;
  return payload;
}

/** Asserts the single produced record carries `key` as-is (null/absent stays off the record). */
function assertKeyCarried(producer: FakeProducer, topic: string, key: Buffer | null | undefined): void {
  assert.equal(producer.sent.length, 1);
  assert.equal(producer.sent[0]!.topic, topic);
  const sent = producer.sent[0]!.messages[0]!;
  if (key === undefined || key === null) {
    assert.ok(sent.key === undefined || sent.key === null, "a null key must not be synthesised");
  } else {
    assert.ok(Buffer.isBuffer(sent.key), "the key must be carried");
    assert.deepEqual(sent.key, key);
    assert.notEqual(sent.key, key, "the key is a copy, not the inbound instance");
  }
}

for (const { name, key } of KEY_CASES) {
  test(`key: a failing handler's retry republish keeps the key (${name})`, async () => {
    const producer = new FakeProducer();
    const handlers: BabelHandlers = {
      [URN]: () => {
        throw new Error("boom");
      },
    };
    await new KafkaConsumer(new FakeConsumer(), handlers, { producer, retryTopics: topology(), maxTries: 3 }).handle(
      keyedPayload(envelope(0), key),
    );
    assertKeyCarried(producer, "orders.retry.1", key);
  });

  test(`key: the envelope DLQ write keeps the key (${name})`, async () => {
    const producer = new FakeProducer();
    const handlers: BabelHandlers = {
      [URN]: () => {
        throw new Error("boom");
      },
    };
    await new KafkaConsumer(new FakeConsumer(), handlers, { producer, retryTopics: topology(), maxTries: 3 }).handle(
      keyedPayload(envelope(2), key),
    );
    assertKeyCarried(producer, "orders.dlq", key);
  });

  test(`key: unknown-URN release keeps the key (${name})`, async () => {
    const producer = new FakeProducer();
    await new KafkaConsumer(new FakeConsumer(), {}, {
      producer,
      retryTopics: topology(),
      unknownUrn: UnknownUrnStrategy.RELEASE,
    }).handle(keyedPayload(envelope(0), key));
    assertKeyCarried(producer, "orders.retry.1", key);
  });

  test(`key: unknown-URN dead_letter keeps the key (${name})`, async () => {
    const producer = new FakeProducer();
    await new KafkaConsumer(new FakeConsumer(), {}, {
      producer,
      retryTopics: topology(),
      unknownUrn: UnknownUrnStrategy.DEAD_LETTER,
    }).handle(keyedPayload(envelope(0), key));
    assertKeyCarried(producer, "orders.dlq", key);
  });

  test(`key: the raw (poison) DLQ write keeps the key (${name})`, async () => {
    const producer = new FakeProducer();
    const payload: EachMessagePayload = {
      topic: "orders",
      partition: 0,
      message: { value: Buffer.from("not-json", "utf8"), headers: {}, offset: "4" },
    };
    if (key !== undefined) payload.message.key = key;
    await new KafkaConsumer(new FakeConsumer(), {}, { producer, retryTopics: topology(), onError: () => undefined }).handle(
      payload,
    );
    assertKeyCarried(producer, "orders.dlq", key);
  });
}

// --- onError isolation: a throwing callback never bypasses settlement ---------------

const throwingOnError = (): never => {
  throw new Error("onError exploded");
};

function rawPayload(value: string, headers: IncomingHeaders = {}): EachMessagePayload {
  return { topic: "orders", partition: 0, message: { value: Buffer.from(value, "utf8"), headers, offset: "4" } };
}

test("onError isolation: a throwing onError on a non-JSON body (rejected by the conformance check) still dead-letters and commits", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  const payload = rawPayload("not-json");
  await new KafkaConsumer(consumer, {}, { producer, retryTopics: topology(), onError: throwingOnError }).handle(payload);
  assert.equal(producer.sent.length, 1);
  poisonDlq(producer);
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "5" }]);
});

test("onError isolation: a throwing onError when decode itself throws still dead-letters the raw record and commits", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  const payload = rawPayload("{}");
  const decode = mock.method(EnvelopeCodec, "decode", () => {
    throw new Error("decode exploded");
  });
  try {
    await new KafkaConsumer(consumer, {}, { producer, retryTopics: topology(), onError: throwingOnError }).handle(payload);
  } finally {
    decode.mock.restore();
  }
  assert.equal(producer.sent.length, 1);
  poisonDlq(producer, "orders", 0, "Error");
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "5" }]);
});

test("onError isolation: an async onError that rejects neither crashes the process nor bypasses settlement", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  const unhandled: unknown[] = [];
  const onUnhandled = (reason: unknown): void => void unhandled.push(reason);
  process.on("unhandledRejection", onUnhandled);
  try {
    await new KafkaConsumer(consumer, {}, {
      producer,
      retryTopics: topology(),
      onError: async () => {
        throw new Error("async onError exploded");
      },
    }).handle(rawPayload('{"foo":"bar","meta":{"id":5}}'));
    // Let any unhandled rejection surface before asserting.
    await new Promise((resolve) => setImmediate(resolve));
    await new Promise((resolve) => setImmediate(resolve));
  } finally {
    process.off("unhandledRejection", onUnhandled);
  }
  assert.deepEqual(unhandled, []);
  assert.equal(producer.sent[0]!.topic, "orders.dlq");
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "5" }]);
});

test("onError isolation: a throwing onError on a typed-invalid envelope still dead-letters and commits", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  const payload = rawPayload('{"foo":"bar","meta":{"id":5}}');
  await new KafkaConsumer(consumer, {}, { producer, retryTopics: topology(), onError: throwingOnError }).handle(payload);
  assert.equal(producer.sent.length, 1);
  poisonDlq(producer);
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "5" }]);
});

test("onError isolation: a throwing onError on an unsupported schema version still dead-letters and commits", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  let calls = 0;
  await new KafkaConsumer(consumer, { [URN]: () => void (calls += 1) }, {
    producer,
    retryTopics: topology(),
    onError: throwingOnError,
  }).handle(gatePayload("2"));
  assert.equal(calls, 0);
  assert.equal(producer.sent.length, 1);
  assert.equal(producer.sent[0]!.topic, "orders.dlq");
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "11" }]);
});

test("onError isolation: a throwing onError on a handler failure still retries and commits", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  await new KafkaConsumer(
    consumer,
    {
      [URN]: () => {
        throw new Error("boom");
      },
    },
    { producer, retryTopics: topology(), maxTries: 3, onError: throwingOnError },
  ).handle(payloadFor(envelope(0), "10"));
  assert.equal(producer.sent[0]!.topic, "orders.retry.1");
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "11" }]);
});

test("onError isolation: a throwing onError on a terminal handler failure still dead-letters and commits", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  await new KafkaConsumer(
    consumer,
    {
      [URN]: () => {
        throw new Error("boom");
      },
    },
    { producer, retryTopics: topology(), maxTries: 3, onError: throwingOnError },
  ).handle(payloadFor(envelope(2), "10"));
  assert.equal(producer.sent[0]!.topic, "orders.dlq");
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "11" }]);
});

test("onError isolation: the consumer keeps running — the next record is processed after a throwing onError", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  let seen = 0;
  const worker = new KafkaConsumer(consumer, { [URN]: () => void (seen += 1) }, {
    producer,
    retryTopics: topology(),
    onError: throwingOnError,
  });
  await worker.handle(rawPayload("not-json"));
  await worker.handle(payloadFor(envelope(0), "6"));
  assert.equal(seen, 1);
  assert.deepEqual(consumer.committed, [
    { topic: "orders", partition: 0, offset: "5" },
    { topic: "orders", partition: 0, offset: "7" },
  ]);
});

test("onError isolation: a failing DLQ write is not committed and the original error is still reported", async () => {
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  producer.send = async () => {
    throw new Error("dlq produce failed");
  };
  const errors: unknown[] = [];
  await assert.rejects(
    new KafkaConsumer(consumer, {}, { producer, retryTopics: topology(), onError: (e) => void errors.push(e) }).handle(
      rawPayload("not-json"),
    ),
    /dlq produce failed/,
  );
  assert.deepEqual(consumer.committed, []);
  assert.equal(errors.length, 1);
});

test("onError isolation: unknown-URN FAIL still surfaces UnknownUrnError when onError throws", async () => {
  const consumer = new FakeConsumer();
  await assert.rejects(
    new KafkaConsumer(consumer, {}, { onError: throwingOnError }).handle(payloadFor(envelope(0), "10")),
    (e: Error) => e.name === "UnknownUrnError" || /urn/i.test(e.message),
  );
  assert.deepEqual(consumer.committed, []);
});

// --- DLQ redrive: record key preservation (contract §6.5) ---------------------

function redriveIO(producer: FakeProducer): KafkaRedriveIO {
  return new KafkaRedriveIO({ producer, pop: async () => null });
}

function dlqMessage(key: Buffer | null | undefined): KafkaRedriveMessage {
  return { body: EnvelopeCodec.encode(envelope(0)), key, ack: async () => {} };
}

test("redrive publishFrom carries a non-empty key byte-for-byte", async () => {
  const producer = new FakeProducer();
  const key = Buffer.from([0x00, 0xff, 0x10, 0x7f]);
  const from = dlqMessage(key);
  await redriveIO(producer).publishFrom("orders", from.body, from);
  const sent = producer.sent[0]!;
  assert.equal(sent.topic, "orders");
  assert.ok(Buffer.isBuffer(sent.messages[0]!.key));
  assert.deepEqual(sent.messages[0]!.key, key);
});

test("redrive publishFrom keeps an empty key empty", async () => {
  const producer = new FakeProducer();
  const from = dlqMessage(Buffer.alloc(0));
  await redriveIO(producer).publishFrom("orders", from.body, from);
  const key = producer.sent[0]!.messages[0]!.key;
  assert.ok(Buffer.isBuffer(key) && key.length === 0, "empty key must stay empty, not null");
});

test("redrive publishFrom keeps a null / absent key null (never synthesised)", async () => {
  for (const key of [null, undefined]) {
    const producer = new FakeProducer();
    const from = dlqMessage(key);
    await redriveIO(producer).publishFrom("orders", from.body, from);
    assert.ok(!("key" in producer.sent[0]!.messages[0]!), "no key on the record");
  }
});

test("redrive publishFrom projects the contract headers from the body, and restores an undecodable body verbatim", async () => {
  const producer = new FakeProducer();
  const from = dlqMessage(Buffer.from("k"));
  await redriveIO(producer).publishFrom("orders", from.body, from);
  const msg = producer.sent[0]!.messages[0]!;
  assert.equal(msg.headers!["bq-job"], URN);
  assert.equal(msg.headers!["bq-attempts"], "0");

  await redriveIO(producer).publishFrom("orders.dlq", "not-json", from);
  const raw = producer.sent[1]!.messages[0]!;
  assert.equal(raw.value, "not-json");
  assert.equal(raw.headers, undefined);
  assert.deepEqual(raw.key, Buffer.from("k"));
});

test("redrive plain publish stays keyless (non-keyed behaviour unchanged)", async () => {
  const producer = new FakeProducer();
  await redriveIO(producer).publish("orders", EnvelopeCodec.encode(envelope(0)));
  assert.ok(!("key" in producer.sent[0]!.messages[0]!));
});

// --- DLQ redrive: restore writes the consumed record back verbatim -------------

/** A DLQ record as consumed: odd value bytes, custom + stale headers, a key, an old `meta.created_at`. */
function consumedDlqRecord(body: string, value: Buffer | null, ack: () => Promise<void> = async () => {}): KafkaRedriveMessage {
  return {
    body,
    value,
    key: Buffer.from([0x00, 0xff, 0x10]),
    headers: {
      "bq-job": Buffer.from("urn:babel:stale:job"),
      "bq-original-topic": Buffer.from("orders"),
      "x-custom": [Buffer.from("a"), Buffer.from([0xfe, 0xff])],
    },
    topic: "orders.dlq",
    partition: 0,
    offset: "5",
    ack,
  };
}

test("redrive restore re-writes value bytes, headers and key verbatim with a fresh timestamp", async () => {
  const producer = new FakeProducer();
  const env = envelope(2);
  env.meta.created_at = 1_000;
  // Same JSON, different bytes than the re-encoded body: trailing newline + double space.
  const value = Buffer.from(EnvelopeCodec.encode(env) + "\n  ", "utf8");
  const from = consumedDlqRecord(EnvelopeCodec.encode(env), value);
  const before = Date.now();
  await redriveIO(producer).publishFrom("orders.dlq", from.body, from);
  const sent = producer.sent[0]!;
  assert.equal(sent.topic, "orders.dlq");
  const rec = sent.messages[0]!;
  assert.ok(Buffer.isBuffer(rec.value));
  assert.deepEqual(rec.value, value, "value bytes verbatim");
  assert.deepEqual(rec.key, from.key);
  assert.deepEqual(rec.headers, {
    "bq-job": Buffer.from("urn:babel:stale:job"),
    "bq-original-topic": Buffer.from("orders"),
    "x-custom": [Buffer.from("a"), Buffer.from([0xfe, 0xff])],
  }, "headers verbatim, not re-projected from the body");
  assert.notEqual(rec.timestamp, "1000", "timestamp is not meta.created_at");
  assert.ok(Number(rec.timestamp) >= before && Number(rec.timestamp) <= Date.now(), "timestamp is fresh");
});

test("redrive restore keeps a non-UTF-8 value byte-for-byte", async () => {
  const producer = new FakeProducer();
  const value = Buffer.from([0xff, 0xfe, 0x00, 0x80]);
  const from = consumedDlqRecord(value.toString("utf8"), value);
  await redriveIO(producer).publishFrom("orders.dlq", from.body, from);
  assert.deepEqual(producer.sent[0]!.messages[0]!.value, value);
});

test("redrive restore keeps a null value null and an absent key off the record", async () => {
  const producer = new FakeProducer();
  const from = { ...consumedDlqRecord("", null), key: null };
  await redriveIO(producer).publishFrom("orders.dlq", from.body, from);
  const rec = producer.sent[0]!.messages[0]!;
  assert.equal(rec.value, null);
  assert.ok(!("key" in rec));
});

test("redrive republish to the work topic still projects headers and mirrors meta.created_at", async () => {
  const producer = new FakeProducer();
  const env = envelope(0);
  env.meta.created_at = 1_000;
  const from = consumedDlqRecord(EnvelopeCodec.encode(env), Buffer.from(EnvelopeCodec.encode(env)));
  await redriveIO(producer).publishFrom("orders", EnvelopeCodec.encode(env), from);
  const rec = producer.sent[0]!.messages[0]!;
  assert.equal(rec.headers!["bq-job"], URN);
  assert.equal(rec.timestamp, "1000");
  assert.equal(rec.value, EnvelopeCodec.encode(env));
  assert.deepEqual(rec.key, from.key);
});

test("redrive writes to the DLQ topic with a changed body are a republish, not a restore", async () => {
  const producer = new FakeProducer();
  const env = envelope(0);
  const from = consumedDlqRecord("something else", Buffer.from("something else"));
  env.meta.created_at = 1_000;
  const changed = EnvelopeCodec.encode(env);
  await redriveIO(producer).publishFrom("orders.dlq", changed, from);
  const rec = producer.sent[0]!.messages[0]!;
  assert.equal(rec.headers!["bq-job"], URN, "headers projected from the new body, not copied from the record");
  assert.equal(rec.value, changed, "value is the new body, not from.value");
  assert.equal(rec.timestamp, "1000", "timestamp mirrors meta.created_at (republish)");
  assert.deepEqual(rec.key, from.key);
});

test("core redrive() dry run restores the DLQ record verbatim through the tracked copy", async () => {
  const producer = new FakeProducer();
  const env = envelope(1);
  env.meta.created_at = 1_000;
  const value = Buffer.from(EnvelopeCodec.encode(env) + "\n", "utf8");
  let acked = false;
  let pending: KafkaRedriveMessage | null = consumedDlqRecord(EnvelopeCodec.encode(env), value, async () => {
    acked = true;
  });
  const io = new KafkaRedriveIO({
    producer,
    consumer: { seek: () => {} },
    pop: async () => {
      const m = pending;
      pending = null;
      return m;
    },
  });
  const result = await redrive(io, "orders.dlq", { toQueue: "orders", dryRun: true });
  assert.equal(result.skipped, 1);
  assert.equal(acked, true);
  const rec = producer.sent[0]!.messages[0]!;
  assert.equal(producer.sent[0]!.topic, "orders.dlq");
  assert.deepEqual(rec.value, value);
  assert.equal((rec.headers as unknown as Record<string, Buffer>)["bq-job"].toString(), "urn:babel:stale:job");
  assert.notEqual(rec.timestamp, "1000");
});

test("redrive pop delegates to the caller-supplied reserve", async () => {
  const producer = new FakeProducer();
  const msg = dlqMessage(Buffer.from("k"));
  const io = new KafkaRedriveIO({ producer, pop: async (q) => (q === "orders.dlq" ? msg : null) });
  assert.equal(await io.pop("orders.dlq"), msg);
  assert.equal(await io.pop("other"), null);
});

test("core redrive() over KafkaRedriveIO keeps the DLQ record key end to end", async () => {
  for (const key of [Buffer.from("order-42"), Buffer.alloc(0), null]) {
    const producer = new FakeProducer();
    let pending: KafkaRedriveMessage | null = dlqMessage(key);
    const io = new KafkaRedriveIO({
      producer,
      pop: async () => {
        const m = pending;
        pending = null;
        return m;
      },
    });
    const result = await redrive(io, "orders.dlq", { toQueue: "orders" });
    assert.equal(result.redriven, 1);
    const sent = producer.sent[0]!;
    assert.equal(sent.topic, "orders");
    if (key === null) {
      assert.ok(!("key" in sent.messages[0]!), "null key must stay null");
    } else {
      assert.deepEqual(sent.messages[0]!.key, key);
    }
  }
});

// --- DLQ redrive: rewind of a record whose restore write failed ----------------

class FakeSeeker {
  seeks: { topic: string; partition: number; offset: string }[] = [];
  failure?: Error;
  seek(position: { topic: string; partition: number; offset: string }): void {
    this.seeks.push(position);
    if (this.failure) throw this.failure;
  }
}

/** A producer whose every send is refused, so the restore write back to the DLQ fails. */
const refusingProducer: KafkaProducerClient = {
  async send(): Promise<unknown> {
    throw new Error("broker refused the write");
  },
};

function positioned(offset: string, partition = 2, body = "not an envelope"): KafkaRedriveMessage & { acked: boolean } {
  const m = {
    body,
    key: Buffer.from("k"),
    topic: "orders.dlq",
    partition,
    offset,
    acked: false,
    async ack(): Promise<void> {
      m.acked = true;
    },
  };
  return m;
}

test("KafkaRedriveIO offers rewind only when a consumer is supplied", () => {
  assert.equal(new KafkaRedriveIO({ producer: new FakeProducer(), pop: async () => null }).rewind, undefined);
  const io = new KafkaRedriveIO({ producer: new FakeProducer(), pop: async () => null, consumer: new FakeSeeker() });
  assert.equal(typeof io.rewind, "function");
});

test("KafkaRedriveIO rewind seeks the consumer to the record's own offset", async () => {
  const seeker = new FakeSeeker();
  const io = new KafkaRedriveIO({ producer: new FakeProducer(), pop: async () => null, consumer: seeker });
  await io.rewind!(positioned("41"));
  assert.deepEqual(seeker.seeks, [{ topic: "orders.dlq", partition: 2, offset: "41" }]);
});

test("KafkaRedriveIO rewind refuses a record that carries no position", async () => {
  const seeker = new FakeSeeker();
  const io = new KafkaRedriveIO({ producer: new FakeProducer(), pop: async () => null, consumer: seeker });
  await assert.rejects(io.rewind!(dlqMessage(Buffer.from("k"))), /cannot rewind a record without topic, partition and offset/);
  assert.deepEqual(seeker.seeks, []);
});

/** An IO whose `pop` hands out `messages` in order, then `null`. */
function queuedIO(messages: KafkaRedriveMessage[], seeker: FakeSeeker, producer: KafkaProducerClient = new FakeProducer()) {
  const queue = [...messages];
  return new KafkaRedriveIO({ producer, consumer: seeker, pop: async () => queue.shift() ?? null });
}

const sortedSeeks = (seeker: FakeSeeker) =>
  [...seeker.seeks].sort((a, b) => a.partition - b.partition || Number(BigInt(a.offset) - BigInt(b.offset)));

test("KafkaRedriveIO rewind seeks every partition back to its first unacknowledged record", async () => {
  const seeker = new FakeSeeker();
  const batch = [positioned("41", 0), positioned("42", 0), positioned("9", 1)];
  const io = queuedIO(batch, seeker);
  // The whole batch is popped before it is processed, so the consumer is already past all three records.
  const popped: KafkaRedriveMessage[] = [];
  for (let m = await io.pop("orders.dlq"); m; m = await io.pop("orders.dlq")) popped.push(m);
  await io.rewind!(popped[0]!);
  assert.deepEqual(sortedSeeks(seeker), [
    { topic: "orders.dlq", partition: 0, offset: "41" },
    { topic: "orders.dlq", partition: 1, offset: "9" },
  ]);
});

test("KafkaRedriveIO rewind leaves already acknowledged records alone", async () => {
  const seeker = new FakeSeeker();
  const batch = [positioned("41", 0), positioned("42", 0), positioned("9", 1)];
  const io = queuedIO(batch, seeker);
  const popped: KafkaRedriveMessage[] = [];
  for (let m = await io.pop("orders.dlq"); m; m = await io.pop("orders.dlq")) popped.push(m);
  await popped[0]!.ack();
  await io.rewind!(popped[1]!);
  assert.deepEqual(sortedSeeks(seeker), [
    { topic: "orders.dlq", partition: 0, offset: "42" },
    { topic: "orders.dlq", partition: 1, offset: "9" },
  ]);
});

test("KafkaRedriveIO rewind skips an acknowledged `from` and rewinds the rest of the batch", async () => {
  const seeker = new FakeSeeker();
  const io = queuedIO([positioned("41", 0), positioned("42", 0), positioned("9", 1)], seeker);
  const popped: KafkaRedriveMessage[] = [];
  for (let m = await io.pop("orders.dlq"); m; m = await io.pop("orders.dlq")) popped.push(m);
  // Restored and acknowledged after a failed redrive write: committed past, so it must not come back.
  await popped[0]!.ack();
  await io.rewind!(popped[0]!);
  assert.deepEqual(sortedSeeks(seeker), [
    { topic: "orders.dlq", partition: 0, offset: "42" },
    { topic: "orders.dlq", partition: 1, offset: "9" },
  ]);
});

test("KafkaRedriveIO rewind of an acknowledged sole record seeks nothing", async () => {
  const seeker = new FakeSeeker();
  const io = queuedIO([positioned("41", 0)], seeker);
  const only = await io.pop("orders.dlq");
  await only!.ack();
  await io.rewind!(only!);
  assert.deepEqual(seeker.seeks, [], "seeking an acknowledged record back would redeliver a duplicate");
});

test("KafkaRedriveIO pop leaves the caller's message untouched", async () => {
  const seeker = new FakeSeeker();
  let acked = false;
  const ackFn = async (): Promise<void> => {
    acked = true;
  };
  // Frozen: assigning `ack` on it would throw in strict mode, so pop must not mutate it.
  const frozen = Object.freeze({ body: "not an envelope", topic: "orders.dlq", partition: 0, offset: "41", ack: ackFn });
  const io = queuedIO([frozen], seeker);
  const handedOut = await io.pop("orders.dlq");
  assert.notEqual(handedOut, frozen, "a tracked copy is handed out");
  assert.equal(frozen.ack, ackFn, "the caller's own ack is not replaced");
  assert.equal(handedOut!.offset, "41");
  await handedOut!.ack();
  assert.equal(acked, true, "acknowledging the copy acknowledges the original");
  await io.rewind!(handedOut!);
  assert.deepEqual(seeker.seeks, []);
});

test("KafkaRedriveIO pop keeps the fields of a message that exposes them as prototype getters", async () => {
  const seeker = new FakeSeeker();
  class GetterMessage implements KafkaRedriveMessage {
    get body(): string {
      return "not an envelope";
    }
    get key(): Buffer {
      return Buffer.from("order-7");
    }
    get topic(): string {
      return "orders.dlq";
    }
    get partition(): number {
      return 2;
    }
    get offset(): string {
      return "41";
    }
    async ack(): Promise<void> {}
  }
  const io = queuedIO([new GetterMessage()], seeker);
  const handedOut = await io.pop("orders.dlq");
  assert.equal(handedOut!.body, "not an envelope", "a spread copy would have lost the body");
  assert.deepEqual(handedOut!.key, Buffer.from("order-7"));
  assert.equal(handedOut!.topic, "orders.dlq");
  assert.equal(handedOut!.partition, 2);
  assert.equal(handedOut!.offset, "41");
  await io.rewind!(handedOut!);
  assert.deepEqual(seeker.seeks, [{ topic: "orders.dlq", partition: 2, offset: "41" }]);
});

test("KafkaRedriveIO rewind compares offsets numerically, not as strings", async () => {
  const seeker = new FakeSeeker();
  const io = queuedIO([positioned("9"), positioned("10")], seeker);
  const first = await io.pop("orders.dlq");
  await io.pop("orders.dlq");
  await io.rewind!(first!);
  assert.deepEqual(seeker.seeks, [{ topic: "orders.dlq", partition: 2, offset: "9" }]);
});

test("KafkaRedriveIO rewind keeps seeking the other partitions when one seek fails", async () => {
  const seeker = new FakeSeeker();
  const failing = new Error("seek failed");
  const origSeek = seeker.seek.bind(seeker);
  seeker.seek = (position) => {
    origSeek(position);
    if (position.partition === 0) throw failing;
  };
  const io = queuedIO([positioned("41", 0), positioned("9", 1)], seeker);
  const first = await io.pop("orders.dlq");
  await io.pop("orders.dlq");
  await assert.rejects(io.rewind!(first!), (err: unknown) => err === failing);
  assert.equal(seeker.seeks.length, 2);
});

/** True when the installed `@babelqueue/core` calls `RedriveIO.rewind` (added after core 1.9.0). */
async function coreSupportsRewind(): Promise<boolean> {
  let called = false;
  let popped = false;
  const probe = {
    async pop(): Promise<{ body: string; ack(): Promise<void> } | null> {
      if (popped) return null;
      popped = true;
      return { body: "x", ack: async () => {} };
    },
    async publish(): Promise<void> {
      throw new Error("refused");
    },
    async rewind(): Promise<void> {
      called = true;
    },
  };
  await redrive(probe, "q").catch(() => undefined);
  return called;
}

test("core redrive(): a failed restore seeks the consumer back and never acks", async (t) => {
  if (!(await coreSupportsRewind())) {
    t.skip("the installed @babelqueue/core predates RedriveIO.rewind");
    return;
  }
  const seeker = new FakeSeeker();
  const msg = positioned("41");
  let pending: KafkaRedriveMessage | null = msg;
  const io = new KafkaRedriveIO({
    producer: refusingProducer,
    consumer: seeker,
    pop: async () => {
      const m = pending;
      pending = null;
      return m;
    },
  });
  await assert.rejects(redrive(io, "orders.dlq", { toQueue: "orders" }), /broker refused the write/);
  assert.deepEqual(seeker.seeks, [{ topic: "orders.dlq", partition: 2, offset: "41" }]);
  assert.equal(msg.acked, false, "a record whose restore failed must not be committed");
});

test("core redrive(): a failing seek is reported together with the restore error", async (t) => {
  if (!(await coreSupportsRewind())) {
    t.skip("the installed @babelqueue/core predates RedriveIO.rewind");
    return;
  }
  const seeker = new FakeSeeker();
  seeker.failure = new Error("seek failed");
  const msg = positioned("41");
  let pending: KafkaRedriveMessage | null = msg;
  const io = new KafkaRedriveIO({
    producer: refusingProducer,
    consumer: seeker,
    pop: async () => {
      const m = pending;
      pending = null;
      return m;
    },
  });
  await assert.rejects(redrive(io, "orders.dlq", { toQueue: "orders" }), (err: unknown) => {
    assert.ok(err instanceof AggregateError);
    assert.deepEqual(
      err.errors.map((e: Error) => e.message),
      ["broker refused the write", "seek failed"],
    );
    return true;
  });
  assert.equal(msg.acked, false);
});

test("core redrive(): a failed restore in a multi-partition batch seeks every partition back", async (t) => {
  if (!(await coreSupportsRewind())) {
    t.skip("the installed @babelqueue/core predates RedriveIO.rewind");
    return;
  }
  const seeker = new FakeSeeker();
  const first = positioned("41", 0);
  const second = positioned("9", 1);
  const io = queuedIO([first, second], seeker, refusingProducer);
  await assert.rejects(redrive(io, "orders.dlq", { toQueue: "orders" }), /broker refused the write/);
  assert.deepEqual(sortedSeeks(seeker), [
    { topic: "orders.dlq", partition: 0, offset: "41" },
    { topic: "orders.dlq", partition: 1, offset: "9" },
  ]);
  assert.equal(first.acked, false);
  assert.equal(second.acked, false);
});

test("core redrive(): a failed work write with a successful restore rewinds the rest, not the acknowledged record", async (t) => {
  if (!(await coreSupportsRewind())) {
    t.skip("the installed @babelqueue/core predates RedriveIO.rewind");
    return;
  }
  const seeker = new FakeSeeker();
  const body = EnvelopeCodec.encode(annotate(envelope(0), "failed", "orders"));
  const first = positioned("41", 0, body);
  const second = positioned("9", 1, body);
  // The work topic refuses the write, the DLQ restore goes through.
  const workRefused: KafkaProducerClient = {
    async send(record: { topic: string }): Promise<unknown> {
      if (record.topic !== "orders.dlq") throw new Error("work topic refused the write");
      return {};
    },
  };
  const io = queuedIO([first, second], seeker, workRefused);
  await assert.rejects(redrive(io, "orders.dlq"), /work topic refused the write/);
  assert.equal(first.acked, true, "the restored record was acknowledged (committed)");
  assert.equal(second.acked, false);
  // Only the unprocessed record comes back; seeking partition 0 would redeliver the restored copy.
  assert.deepEqual(seeker.seeks, [{ topic: "orders.dlq", partition: 1, offset: "9" }]);
});

// The poison trigger set (formerly poison-trigger-set.json) is the `kafka_poison` conformance section now: see
// kafka-conformance.test.ts.

import { envelopeViolation } from "../src/envelope-shape.js";

test("poison: a typed-valid but non-conformant envelope is routed by URN, not dead-lettered", async () => {
  const producer = new FakeProducer();
  const consumer = new FakeConsumer();
  const calls: string[] = [];
  const value = '{"job":"urn:acme:orders:created","data":{},"trace_id":"","meta":{"schema_version":1}}';
  await new KafkaConsumer(consumer, { "urn:acme:orders:created": () => void calls.push("ran") }, {
    producer,
    retryTopics: topology(),
  }).handle(rawPayload(value));
  assert.deepEqual(calls, ["ran"]);
  assert.equal(producer.sent.length, 0);
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "5" }]);
});

test("poison: a body the core cannot carry never escapes handle() - lone surrogates settle, the partition is not wedged", async () => {
  const bodies = [
    '{"job":"urn:acme:orders:created","data":{"x":"\\ud800"},"meta":{"schema_version":1}}',
    '{"job":"urn:acme:orders:created","data":{"\\udc00":1},"meta":{"schema_version":1}}',
    '{"\\ud800":1,"job":"urn:acme:orders:created","data":{}}',
    '{"job":"\\ud800","data":{},"meta":{"schema_version":1}}',
  ];
  for (const body of bodies) {
    const producer = new FakeProducer();
    const consumer = new FakeConsumer();
    await new KafkaConsumer(consumer, {}, { producer, retryTopics: topology(), unknownUrn: UnknownUrnStrategy.DELETE }).handle(
      rawPayload(body),
    );
    assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "5" }], body);
  }
});

test("poison: nesting is counted over the whole document like Go (max 10000), and a poison body that deep is still parked", async () => {
  const nested = (n: number): string => `{"data":{"x":${"[".repeat(n)}${"]".repeat(n)}}}`;
  assert.equal(envelopeViolation(nested(9998)), null);
  assert.notEqual(envelopeViolation(nested(9999)), null);
  assert.equal(envelopeViolation(`{"zz":${"[".repeat(9999)}${"]".repeat(9999)}}`), null);
  assert.notEqual(envelopeViolation(`{"zz":${"[".repeat(10000)}${"]".repeat(10000)}}`), null);
  for (const n of [9999, 12000, 200000]) {
    const producer = new FakeProducer();
    const consumer = new FakeConsumer();
    await new KafkaConsumer(consumer, {}, { producer, retryTopics: topology() }).handle(rawPayload(nested(n)));
    assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "5" }], String(n));
    assert.equal(producer.sent.length, 1, String(n));
  }
});

test("poison: member names are case-sensitive like the core decoder - a folded or re-cased name is an unknown member", () => {
  assert.equal(envelopeViolation('{"attemptſ":"x"}'), null);
  assert.equal(envelopeViolation('{"meta":{"ſchema_version":"x"}}'), null);
  assert.equal(envelopeViolation('{"ATTEMPTS":"x"}'), null);
  assert.equal(envelopeViolation('{"JOB":5}'), null);
  assert.equal(envelopeViolation('{"meta":{"ıd":5}}'), null);
  assert.equal(envelopeViolation('{"meta":{"İd":5}}'), null);
  assert.equal(envelopeViolation('{"META":{"ID":"x"}}'), null);
  // The exact spelling is still type-checked.
  assert.notEqual(envelopeViolation('{"attempts":"x"}'), null);
  assert.notEqual(envelopeViolation('{"meta":{"schema_version":"x"}}'), null);
  assert.notEqual(envelopeViolation('{"meta":{"id":5}}'), null);
});

// --- dead-letter observer (ADR-0039 section 5.1) --------------------------------

function recorder(): { events: DeadLetterEvent[]; observer: DeadLetterObserver } {
  const events: DeadLetterEvent[] = [];
  return { events, observer: (event) => { events.push(event); } };
}

const settleTicks = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));
const failingHandlers: BabelHandlers = { [URN]: () => { throw new Error("boom"); } };

test("observer: an exhausted record is reported once with queue, dlq and reason, after the produce", async () => {
  const producer = new FakeProducer();
  const seen = recorder();
  await new KafkaConsumer(new FakeConsumer(), failingHandlers, { producer, retryTopics: topology(), maxTries: 3, deadLetterObserver: seen.observer }).handle(
    payloadFor(envelope(2)),
  );
  assert.equal(producer.sent[0]!.topic, "orders.dlq");
  assert.deepEqual(seen.events, [{ queue: "orders", deadLetterQueue: "orders.dlq", reason: "failed" }]);
});

test("observer: an unknown URN under dead_letter is reported once", async () => {
  const seen = recorder();
  await new KafkaConsumer(new FakeConsumer(), {}, {
    producer: new FakeProducer(),
    retryTopics: topology(),
    unknownUrn: UnknownUrnStrategy.DEAD_LETTER,
    deadLetterObserver: seen.observer,
  }).handle(payloadFor(envelope(0)));
  assert.deepEqual(seen.events, [{ queue: "orders", deadLetterQueue: "orders.dlq", reason: "unknown_urn" }]);
});

test("observer: a poison record is reported once with reason poison", async () => {
  const seen = recorder();
  await new KafkaConsumer(new FakeConsumer(), {}, { producer: new FakeProducer(), retryTopics: topology(), deadLetterObserver: seen.observer }).handle(
    rawPayload("not-json"),
  );
  assert.deepEqual(seen.events, [{ queue: "orders", deadLetterQueue: "orders.dlq", reason: "poison" }]);
});

test("observer: a poison record of a retried topic reports the original topic", async () => {
  const seen = recorder();
  const payload = rawPayload("not-json", { "bq-original-topic": Buffer.from("orders") });
  payload.topic = "orders.retry.1";
  await new KafkaConsumer(new FakeConsumer(), {}, { producer: new FakeProducer(), retryTopics: topology(), deadLetterObserver: seen.observer }).handle(payload);
  assert.deepEqual(seen.events, [{ queue: "orders", deadLetterQueue: "orders.dlq", reason: "poison" }]);
});

test("observer: a version-gated raw record is reported once with an empty reason", async () => {
  const seen = recorder();
  await new KafkaConsumer(new FakeConsumer(), { [URN]: () => undefined }, { producer: new FakeProducer(), retryTopics: topology(), deadLetterObserver: seen.observer }).handle(
    gatePayload("2"),
  );
  assert.deepEqual(seen.events, [{ queue: "orders", deadLetterQueue: "orders.dlq", reason: "" }]);
});

test("observer: a failed produce is not reported (all three write points)", async () => {
  const seen = recorder();
  const producer: KafkaProducerClient = { send: async () => { throw new Error("broker down"); } };
  const options = { producer, retryTopics: topology(), maxTries: 3, deadLetterObserver: seen.observer };
  await assert.rejects(new KafkaConsumer(new FakeConsumer(), failingHandlers, options).handle(payloadFor(envelope(2))), /broker down/);
  await assert.rejects(new KafkaConsumer(new FakeConsumer(), {}, options).handle(rawPayload("not-json")), /broker down/);
  await assert.rejects(new KafkaConsumer(new FakeConsumer(), {}, options).handle(gatePayload("2")), /broker down/);
  assert.deepEqual(seen.events, []);
});

test("observer: not called on success, retry-tier republish, delete, release, or with no DLQ topic", async () => {
  const seen = recorder();
  const base = { producer: new FakeProducer(), retryTopics: topology(), deadLetterObserver: seen.observer };
  await new KafkaConsumer(new FakeConsumer(), { [URN]: () => undefined }, base).handle(payloadFor(envelope(0)));
  await new KafkaConsumer(new FakeConsumer(), failingHandlers, base).handle(payloadFor(envelope(0))); // retry tier
  await new KafkaConsumer(new FakeConsumer(), {}, { ...base, unknownUrn: UnknownUrnStrategy.DELETE }).handle(payloadFor(envelope(0)));
  await new KafkaConsumer(new FakeConsumer(), {}, { ...base, unknownUrn: UnknownUrnStrategy.RELEASE }).handle(payloadFor(envelope(0)));
  const noDlq = { producer: new FakeProducer(), retryTopics: new RetryTopics("orders", [], null), deadLetterObserver: seen.observer };
  await new KafkaConsumer(new FakeConsumer(), {}, noDlq).handle(rawPayload("not-json"));
  await new KafkaConsumer(new FakeConsumer(), {}, noDlq).handle(gatePayload("2"));
  await new KafkaConsumer(new FakeConsumer(), {}, { ...noDlq, unknownUrn: UnknownUrnStrategy.DEAD_LETTER }).handle(payloadFor(envelope(0)));
  assert.deepEqual(seen.events, []);
});

test("observer: a throwing observer does not change the settle outcome", async (t) => {
  const warn = t.mock.method(console, "warn", () => {});
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  await new KafkaConsumer(consumer, {}, {
    producer,
    retryTopics: topology(),
    deadLetterObserver: () => { throw new Error("observer boom"); },
  }).handle(rawPayload("not-json"));
  assert.equal(producer.sent.length, 1);
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "5" }]);
  assert.equal(warn.mock.callCount(), 1);
});

test("observer: a rejecting observer does not change the settle outcome", async (t) => {
  const warn = t.mock.method(console, "warn", () => {});
  const consumer = new FakeConsumer();
  const producer = new FakeProducer();
  await new KafkaConsumer(consumer, { [URN]: () => undefined }, {
    producer,
    retryTopics: topology(),
    deadLetterObserver: () => Promise.reject(new Error("async boom")),
  }).handle(gatePayload("2"));
  await settleTicks();
  assert.equal(producer.sent.length, 1);
  assert.equal(consumer.committed.length, 1);
  assert.equal(warn.mock.callCount(), 1);
});

// --- publishEnvelope / otel seam (ADR-0038 messaging.message.id == wire meta.id) ----------

test("publishEnvelope sends the given envelope unchanged: id, trace_id and extensions kept (GR-1/GR-4)", async () => {
  const built = EnvelopeCodec.make("urn:babel:orders:created", { order_id: 7 }, { queue: "orders", traceId: "trace-ext", meta: { tenant: "acme" } });
  const producer = new FakeProducer();
  const publisher = KafkaPublisher.create(producer, "orders");
  const id = await publisher.publishEnvelope(built);
  const wire = EnvelopeCodec.decode(String(producer.sent[0]!.messages[0]!.value)) as Envelope;
  assert.deepEqual(wire, built);
  assert.equal(wire.meta.id, built.meta.id);
  assert.equal(wire.trace_id, "trace-ext");
  assert.equal(wire.meta.schema_version, 1);
  assert.equal(id, built.meta.id);
});

test("otel publish: the producer span's messaging.message.id equals the wire meta.id and traceparent rides out of band", async () => {
  const { tracer, exporter } = recordingTracer();
  const producer = new FakeProducer();
  const publisher = KafkaPublisher.create(producer, "orders");
  const headers: Record<string, string> = {};
  const id = await otelPublish(
    tracer,
    "urn:babel:orders:created",
    { order_id: 7 },
    (env) => publisher.publishEnvelope(env, { headers }),
    { queue: "orders", headers },
  );
  const wire = EnvelopeCodec.decode(String(producer.sent[0]!.messages[0]!.value)) as Envelope;
  assert.equal(producerMessageId(exporter), wire.meta.id);
  assert.equal(id, wire.meta.id);
  assert.equal(wire.trace_id.length > 0, true);
  assert.match(headers["traceparent"] ?? "", /^00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]$/);
  assert.equal(producer.sent[0]!.messages[0]!.headers!["traceparent"], headers["traceparent"]);
});

test("publishEnvelope routes delayMs through the retry tier like publish and raises without retry topics", async () => {
  const built = EnvelopeCodec.make(URN, { order_id: 7 }, { queue: "orders" });
  await assert.rejects(
    KafkaPublisher.create(new FakeProducer(), "orders").publishEnvelope(built, { delayMs: 30000 }),
    /retry topics/,
  );
});

// --- ADR-0045: a lone surrogate escape is poison, whichever core decoder is installed ---------------------------

const BACKSLASH = String.fromCharCode(92);

/** The text of a body with a lone surrogate escape (`\ud800`) in `data`, plus a valid pair that must not matter. */
function loneSurrogateBody(env: Envelope = envelope(0)): string {
  const raw = EnvelopeCodec.encode(env);
  const marker = '"order_id":7';
  assert.ok(raw.includes(marker));
  return raw.replace(marker, `${marker},"note":"${BACKSLASH}ud83d${BACKSLASH}ude00${BACKSLASH}ud800"`);
}

/** Same scan as the core 1.16 `decode` (ADR-0045); the installed core may be older, so the test brings it. */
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

for (const coreBehaviour of ["the installed core", "core 1.16 decode (mimicked: {} for a lone surrogate)"]) {
  test(`lone surrogate: a body with an unpaired surrogate escape is poison, never handled (${coreBehaviour})`, async (t) => {
    if (coreBehaviour.startsWith("core 1.16")) {
      const original = EnvelopeCodec.decode.bind(EnvelopeCodec);
      t.mock.method(EnvelopeCodec, "decode", (raw: string, options?: Parameters<typeof EnvelopeCodec.decode>[1]) =>
        coreHasLoneSurrogate(raw) ? {} : original(raw, options),
      );
    }
    const value = loneSurrogateBody();
    const producer = new FakeProducer();
    const consumer = new FakeConsumer();
    const errors: unknown[] = [];
    let handled = 0;
    await new KafkaConsumer(consumer, { [URN]: () => void (handled += 1) }, { producer, retryTopics: topology(), onError: (e) => void errors.push(e) }).handle(
      rawPayload(value),
    );
    assert.equal(handled, 0, "the handler never sees the body");
    assert.equal(errors.length, 1);
    assert.match((errors[0] as Error).message, /lone surrogate/);
    const body = poisonDlq(producer);
    // ADR-0035 section 1: a body with an unpaired surrogate is wrapped, never spliced; `raw` is the body as received.
    assert.equal(body.raw, value);
    assert.equal("data" in body, false);
    assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "5" }]);
  });
}

test("lone surrogate: in a member name, a known member and an unknown member it is poison; valid pairs and an escaped backslash are not", async () => {
  const bad = [
    `{"job":"${URN}","data":{"${BACKSLASH}ud800":1}}`,
    `{"job":"${URN}","trace_id":"${BACKSLASH}udfff","data":{}}`,
    `{"job":"${URN}","unknown":["${BACKSLASH}ud800${BACKSLASH}ud800"],"data":{}}`,
    `{"job":"${URN}","data":{"a":"${BACKSLASH}ude00${BACKSLASH}ud83d"}}`,
  ];
  for (const value of bad) {
    const producer = new FakeProducer();
    await new KafkaConsumer(new FakeConsumer(), { [URN]: () => undefined }, { producer, retryTopics: topology() }).handle(rawPayload(value));
    assert.equal(producer.sent.length, 1, value);
    poisonDlq(producer);
  }
  const fine = [
    `{"job":"${URN}","data":{"a":"${BACKSLASH}ud83d${BACKSLASH}uDE00"}}`,
    `{"job":"${URN}","data":{"a":"${BACKSLASH}${BACKSLASH}ud800"}}`,
    `{"job":"${URN}","data":{"a":"${BACKSLASH}ud7ff${BACKSLASH}ue000"}}`,
  ];
  for (const value of fine) {
    let handled = 0;
    const producer = new FakeProducer();
    await new KafkaConsumer(new FakeConsumer(), { [URN]: () => void (handled += 1) }, { producer, retryTopics: topology() }).handle(rawPayload(value));
    assert.equal(handled, 1, value);
    assert.equal(producer.sent.length, 0, value);
  }
});

test("lone surrogate with the DLQ off: committed, dropped and logged (reason=dead_letter_disabled), ids read from the body", async () => {
  const env = envelope(0);
  const consumer = new FakeConsumer();
  const warnings: string[] = [];
  let handled = 0;
  await new KafkaConsumer(consumer, { [URN]: () => void (handled += 1) }, { onWarn: (m) => warnings.push(m), onError: () => undefined }).handle(
    rawPayload(loneSurrogateBody(env)),
  );
  assert.equal(handled, 0);
  assert.equal(consumer.committed.length, 1);
  assert.equal(warnings.length, 1);
  assert.match(warnings[0]!, new RegExp(`reason=dead_letter_disabled meta_id=${env.meta.id} trace_id=trace-1 queue=orders`));
});

// --- the warning sink must never reach the settle path ----------------------------------------------------

test("a throwing onWarn does not skip the commit of a dropped record, and the unknown-URN counter still ends", async () => {
  const consumer = new FakeConsumer();
  const throwing = (): void => {
    throw new Error("sink down");
  };
  await new KafkaConsumer(consumer, { [URN]: () => { throw new Error("boom"); } }, {
    producer: new FakeProducer(),
    retryTopics: new RetryTopics("orders", [5000], null),
    maxTries: 3,
    onWarn: throwing,
    onError: () => undefined,
  }).handle(payloadFor(envelope(2), "7"));
  assert.deepEqual(consumer.committed, [{ topic: "orders", partition: 0, offset: "8" }]);

  const unknown = new FakeConsumer();
  const kafka = new KafkaConsumer(unknown, {}, { maxTries: 2, onWarn: throwing, onError: () => undefined });
  await assert.rejects(kafka.handle(payloadFor(envelope(0), "9")));
  await kafka.handle(payloadFor(envelope(0), "9"));
  assert.deepEqual(unknown.committed, [{ topic: "orders", partition: 0, offset: "10" }]);
});
