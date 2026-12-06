import assert from "node:assert/strict";
import { test } from "node:test";

import { EnvelopeCodec, UnknownUrnError, UnknownUrnStrategy } from "@babelqueue/core";
import type { DeadLetterEvent, DeadLetterObserver, Envelope } from "@babelqueue/core";

import {
  RedisConsumer,
  RedisPublisher,
  RedisQueue,
  frameValue,
  redisValue,
  unframe,
  type BabelHandlers,
  type RedisClient,
  type Reservation,
} from "../src/index.js";
import { publish as otelPublish } from "@babelqueue/core/otel";

import { producerMessageId, recordingTracer } from "../../../test-support/otel.js";
import { FakeRedis } from "./fake-redis.js";
import { assertPoisonRecord } from "./poison-assert.js";

const TOKEN = "0123456789abcdef0123456789abcdef";

/** A legacy reservation over `raw`, as the legacy reserve script would have produced. */
function legacy(raw: string): Reservation {
  return { layout: "legacy", raw, token: TOKEN };
}

const URN = "urn:babel:orders:created";

function envelope(attempts = 0): Envelope {
  return { ...EnvelopeCodec.make(URN, { order_id: 7 }, { queue: "orders", traceId: "trace-1" }), attempts };
}

// --- publisher / payload identity ---------------------------------------------

test("publish RPUSHes the byte-identical envelope and returns the message id", async () => {
  const client = new FakeRedis();
  const id = await RedisPublisher.create(client, "orders").publish(URN, { order_id: 7 }, { traceId: "trace-1" });

  assert.equal(client.pushed.length, 1);
  assert.equal(client.pushed[0]!.key, "orders");
  const decoded = EnvelopeCodec.decode(client.pushed[0]!.value) as Envelope;
  assert.equal(decoded.job, URN);
  assert.equal(decoded.meta.queue, "orders");
  assert.equal(decoded.meta.id, id);
});

test("redisValue is the encoded envelope verbatim (no wrapping)", () => {
  const env = envelope();
  assert.equal(redisValue(env), EnvelopeCodec.encode(env));
});

// --- consumer: reserve / route / ack ------------------------------------------

test("poll reserves, routes by URN and acks through the deadline-gated script on success", async () => {
  const env = envelope(0);
  const client = new FakeRedis([EnvelopeCodec.encode(env)]);
  let seen: Envelope | null = null;
  const handlers: BabelHandlers = { [URN]: (e) => { seen = e; } };

  const handled = await new RedisConsumer(client, "orders", handlers).poll();

  assert.ok(handled);
  assert.equal(seen!.job, URN);
  const ack = client.called("legacyAck");
  assert.equal(ack.length, 1);
  assert.deepEqual(ack[0]!.keys, ["orders:processing", "orders:processing:deadlines"]);
  assert.deepEqual(ack[0]!.args, [client.called("legacyReserve")[0]!.args[1], EnvelopeCodec.encode(env)]);
});

test("poll returns false when the reserve times out", async () => {
  const client = new FakeRedis([]);
  assert.equal(await new RedisConsumer(client, "orders", {}, { blockTimeout: 0 }).poll(), false);
});

test("a throwing handler requeues with attempts + 1 and acks the reservation", async () => {
  const env = envelope(0);
  const client = new FakeRedis();
  let reported: unknown;
  const options = { maxTries: 3, onError: (e: unknown) => { reported = e; } };

  await new RedisConsumer(client, "orders", { [URN]: () => { throw new Error("boom"); } }, options).handle(
    legacy(EnvelopeCodec.encode(env)),
  );

  assert.ok(reported instanceof Error);
  // with the default retry_after (90 s) the retry is held: one gated script re-arms the reservation with attempts + 1
  assert.equal(client.called("legacyRelease").length, 0, "not put straight back on the ready list");
  const rearm = client.called("legacyRearm");
  assert.equal(rearm.length, 1);
  assert.deepEqual(rearm[0]!.keys, ["orders:processing", "orders:processing:deadlines"]);
  assert.equal((EnvelopeCodec.decode(rearm[0]!.args[2]!) as Envelope).attempts, 1);
});

test("a terminal failure dead-letters to <queue>.dlq with a dead_letter block", async () => {
  const env = envelope(2); // attempts 2, next 3 == maxTries
  const client = new FakeRedis();

  await new RedisConsumer(client, "orders", { [URN]: () => { throw new Error("boom"); } }, { maxTries: 3 }).handle(
    legacy(EnvelopeCodec.encode(env)),
  );

  const dlq = client.called("legacyDeadLetter");
  assert.equal(dlq.length, 1);
  assert.equal(dlq[0]!.keys[2], "orders.dlq");
  const record = EnvelopeCodec.decode(dlq[0]!.args[2]!) as Envelope;
  assert.equal(record.dead_letter!.reason, "failed");
  // ADR-0036 decision 8: the counted attempt (delivered 2 + 1 for this delivery), like Go and Python
  assert.equal(record.dead_letter!.attempts, 3);
  assert.equal(record.attempts, 3);
});

test("a non-conformant message is dead-lettered as an ADR-0035 poison record and acked", async () => {
  const client = new FakeRedis();
  let reported: unknown;

  await new RedisConsumer(client, "orders", {}, { onError: (e: unknown) => { reported = e; } }).handle(legacy("not-json"));

  assert.ok(reported);
  const dlq = client.called("legacyDeadLetter");
  assert.equal(dlq.length, 1);
  assert.equal(dlq[0]!.args[1], "not-json", "the reservation is still released by its exact raw value");
  assertPoisonRecord(dlq[0]!.args[2]!, "not-json", "orders");
});

test("legacy: a body without meta or with a missing, null or unsupported meta.schema_version is poison, never handled", async () => {
  const bodies = [
    '{"job":"urn:babel:orders:created","trace_id":"t","data":{"order_id":1},"attempts":0}',
    '{"job":"urn:babel:orders:created","trace_id":"t","data":{"order_id":1},"meta":{"id":"i","queue":"orders","lang":"php"},"attempts":0}',
    '{"job":"urn:babel:orders:created","trace_id":"t","data":{"order_id":1},"meta":{"schema_version":null},"attempts":0}',
    '{"job":"urn:babel:orders:created","trace_id":"t","data":{"order_id":1},"meta":{"schema_version":2},"attempts":0}',
  ];
  for (const deadLetterQueue of [undefined, null] as const) {
    for (const body of bodies) {
      const client = new FakeRedis();
      const handled: string[] = [];
      const errors: Error[] = [];
      const consumer = new RedisConsumer(
        client,
        "orders",
        { [URN]: (_envelope, raw) => { handled.push(raw); } },
        { ...(deadLetterQueue === null ? { deadLetterQueue: null } : {}), onError: (e: unknown) => errors.push(e as Error) },
      );

      await consumer.handle(legacy(body));

      assert.deepEqual(handled, [], body);
      assert.equal(errors.length, 1);
      assert.match(errors[0]!.message, /non-conformant BabelQueue envelope/);
      const dlq = client.called("legacyDeadLetter");
      assert.equal(dlq.length, 1, body);
      assert.equal(dlq[0]!.keys[2], "orders.dlq", "poison goes to <queue>.dlq even with the dead-letter list disabled");
      assert.equal(dlq[0]!.args[1], body, "the reservation is released by its exact raw value");
      assertPoisonRecord(dlq[0]!.args[2]!, body, "orders");
    }
  }
});

test("a strict JSON object that is not an envelope is spliced, every original byte kept", async () => {
  const client = new FakeRedis();
  const body = '{"data":{"n":9007199254740993,"big":1e400},"x":1}';

  await new RedisConsumer(client, "orders", {}).handle(legacy(body));

  const record = client.called("legacyDeadLetter")[0]!.args[2]!;
  assertPoisonRecord(record, body, "orders");
  assert.ok(record.startsWith(body.slice(0, -1)), "spliced after the last original byte");
  assert.ok(record.includes("9007199254740993") && record.includes("1e400"));
});

test("a poison body wrapped in a legacy header frame is recorded from the unframed body", async () => {
  const client = new FakeRedis();
  const framed = frameValue("not-json", { traceparent: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01" });
  assert.notEqual(framed, "not-json", "the value is a header frame");

  await new RedisConsumer(client, "orders", {}).handle(legacy(framed));

  const dlq = client.called("legacyDeadLetter");
  assert.equal(dlq[0]!.args[1], framed);
  assertPoisonRecord(dlq[0]!.args[2]!, "not-json", "orders");
});

test("a zset poison outcome is dead-lettered as a poison record through the consumer", async () => {
  const client = new FakeRedis();
  client.zsetReserves.push(["[1,2]", "[1,2]", "1"]);
  let reported = 0;

  const consumer = new RedisConsumer(client, "orders", {}, { layout: "zset", blockTimeout: 0, onError: () => { reported++; } });
  await consumer.poll();

  assert.equal(reported, 1);
  const dlq = client.called("zsetDeadLetterPoison");
  assert.equal(dlq.length, 1);
  assertPoisonRecord(dlq[0]!.args[1]!, "[1,2]", "orders");
});

// --- deadLetterQueue: null disables only exhausted / unknown-URN dead-lettering (ADR-0037 decision 5) ---------

test("deadLetterQueue: null still dead-letters a poison body, to the default <queue>.dlq", async () => {
  const client = new FakeRedis();
  await new RedisConsumer(client, "orders", {}, { deadLetterQueue: null }).handle(legacy("not-json"));

  const dlq = client.called("legacyDeadLetter");
  assert.equal(dlq.length, 1, "the poison record is written, not dropped");
  assert.equal(dlq[0]!.keys[2], "orders.dlq");
  assertPoisonRecord(dlq[0]!.args[2]!, "not-json", "orders");
  assert.equal(client.called("legacyAck").length, 0, "settled by the dead-letter script, not a plain ack");
});

test("deadLetterQueue: null with a zset poison outcome writes the record to queues:<queue>.dlq (+ notify), unconditionally", async () => {
  const client = new FakeRedis();
  client.zsetReserves.push(["[1,2]", "[1,2]", "1"]);
  await new RedisConsumer(client, "orders", {}, { layout: "zset", blockTimeout: 0, deadLetterQueue: null }).poll();

  const dlq = client.called("zsetDeadLetterPoison");
  assert.equal(dlq.length, 1);
  assert.deepEqual(dlq[0]!.keys.slice(1), ["queues:orders.dlq", "queues:orders.dlq:notify"]);
  assertPoisonRecord(dlq[0]!.args[1]!, "[1,2]", "orders");
});

test("a configured deadLetterQueue name still receives poison records", async () => {
  const client = new FakeRedis();
  await new RedisConsumer(client, "orders", {}, { deadLetterQueue: "orders.failed" }).handle(legacy("not-json"));
  assert.equal(client.called("legacyDeadLetter")[0]!.keys[2], "orders.failed");
});

test("deadLetterQueue: null still drops an exhausted message and degrades unknown URN dead_letter to delete", async () => {
  const exhausted = new FakeRedis();
  await new RedisConsumer(exhausted, "orders", { [URN]: () => { throw new Error("boom"); } }, { maxTries: 3, deadLetterQueue: null }).handle(
    legacy(EnvelopeCodec.encode(envelope(2))),
  );
  assert.equal(exhausted.called("legacyDeadLetter").length, 0);
  assert.equal(exhausted.called("legacyAck").length, 1);

  const unknown = new FakeRedis();
  await new RedisConsumer(unknown, "orders", {}, { unknownUrn: UnknownUrnStrategy.DEAD_LETTER, deadLetterQueue: null }).handle(
    legacy(EnvelopeCodec.encode(envelope())),
  );
  assert.equal(unknown.called("legacyDeadLetter").length, 0);
  assert.equal(unknown.called("legacyAck").length, 1);
});

// --- ADR-0044: a terminal drop (DLQ off) writes exactly one warning --------------------------------------

/** The `key=value` fields of a terminal-drop warning. */
function dropFields(message: string): Record<string, string> {
  return Object.fromEntries([...message.matchAll(/(\w+)=(\S*)/g)].map((m) => [m[1]!, m[2]!]));
}

test("deadLetterQueue: null logs one terminal-drop warning for an exhausted message, with reason, ids, queue and attempts", async () => {
  const warnings: string[] = [];
  const env = envelope(2);
  await new RedisConsumer(new FakeRedis(), "orders", failing, { maxTries: 3, deadLetterQueue: null, onWarn: (m) => warnings.push(m) }).handle(
    legacy(EnvelopeCodec.encode(env)),
  );
  assert.equal(warnings.length, 1);
  assert.deepEqual(dropFields(warnings[0]!), {
    reason: "exhausted",
    meta_id: env.meta.id,
    trace_id: "trace-1",
    queue: "orders",
    attempts: "3",
  });
});

test("deadLetterQueue: null logs reason unknown_urn at the cap and dead_letter_disabled for the dead_letter strategy", async () => {
  const atCap: string[] = [];
  await new RedisConsumer(new FakeRedis(), "orders", {}, { maxTries: 3, deadLetterQueue: null, onWarn: (m) => atCap.push(m) }).handle(
    legacy(EnvelopeCodec.encode(envelope(2))),
  );
  assert.equal(atCap.length, 1);
  assert.equal(dropFields(atCap[0]!)["reason"], "unknown_urn");
  assert.equal(dropFields(atCap[0]!)["attempts"], "3");

  const strategy: string[] = [];
  const client = new FakeRedis();
  await new RedisConsumer(client, "orders", {}, { unknownUrn: UnknownUrnStrategy.DEAD_LETTER, deadLetterQueue: null, onWarn: (m) => strategy.push(m) }).handle(
    legacy(EnvelopeCodec.encode(envelope())),
  );
  assert.equal(strategy.length, 1);
  assert.equal(dropFields(strategy[0]!)["reason"], "dead_letter_disabled");
  assert.equal(client.called("legacyAck").length, 1);
});

test("deadLetterQueue: null does not warn for a retry below the cap, an explicit delete, or a poison body", async () => {
  const warnings: string[] = [];
  const options = { deadLetterQueue: null, onWarn: (m: string) => warnings.push(m) };
  await new RedisConsumer(new FakeRedis(), "orders", failing, { ...options, maxTries: 3 }).handle(legacy(EnvelopeCodec.encode(envelope(0))));
  await new RedisConsumer(new FakeRedis(), "orders", {}, { ...options, unknownUrn: UnknownUrnStrategy.DELETE }).handle(legacy(EnvelopeCodec.encode(envelope())));
  await new RedisConsumer(new FakeRedis(), "orders", {}, options).handle(legacy("not-json"));
  assert.deepEqual(warnings, []);
});

test("a dead-letter queue that is on never writes the terminal-drop warning", async () => {
  const warnings: string[] = [];
  await new RedisConsumer(new FakeRedis(), "orders", failing, { maxTries: 3, onWarn: (m) => warnings.push(m) }).handle(legacy(EnvelopeCodec.encode(envelope(2))));
  assert.deepEqual(warnings, []);
});

// --- exact bytes: a body that is not valid UTF-8 (ADR-0035 section 1, no U+FFFD substitution) ----------

const BAD_BYTES = Buffer.from([0x7b, 0xff, 0xfe, 0x20, 0x6e, 0x6f, 0x74, 0x2d, 0x6a, 0x73, 0x6f, 0x6e]); // `{\xff\xfe not-json`

test("legacy: an invalid UTF-8 body is dead-lettered in the base64 wrapper and settled by its exact bytes", async () => {
  const client = new FakeRedis([BAD_BYTES]);
  const queue = new RedisQueue(client, "orders");
  const consumer = new RedisConsumer(client, "orders", {});

  const result = await queue.reserve();
  assert.equal(result.outcome, "delivered");
  assert.ok(client.called("legacyReserve")[0]!.binary, "the reserve reads exact bytes");
  assert.ok(result.reservation!.rawBytes?.equals(BAD_BYTES));

  await consumer.handle(result.reservation!);

  const dlq = client.called("legacyDeadLetter");
  assert.equal(dlq.length, 1);
  const [, stored] = dlq[0]!.rawArgs;
  assert.ok(Buffer.isBuffer(stored) && stored.equals(BAD_BYTES), "the settle script gets the exact stored bytes");
  const parsed = JSON.parse(dlq[0]!.args[2]!) as Record<string, unknown>;
  assert.deepEqual(Object.keys(parsed), ["raw", "raw_encoding", "dead_letter"]);
  assert.equal(parsed.raw_encoding, "base64");
  assert.ok(Buffer.from(parsed.raw as string, "base64").equals(BAD_BYTES), "the original bytes round-trip");
  assert.equal(dlq[0]!.args[2]!.includes("\ufffd"), false);
  assert.equal((parsed.dead_letter as Record<string, unknown>).reason, "poison");
});

test("zset: an invalid UTF-8 poison body is wrapped in base64 and the ZREM member keeps its exact bytes", async () => {
  const client = new FakeRedis();
  client.zsetReserves.push([BAD_BYTES, BAD_BYTES, "1"]);

  await new RedisConsumer(client, "orders", {}, { layout: "zset", blockTimeout: 0 }).poll();

  const dlq = client.called("zsetDeadLetterPoison");
  assert.equal(dlq.length, 1);
  const member = dlq[0]!.rawArgs[0];
  assert.ok(Buffer.isBuffer(member) && member.equals(BAD_BYTES), "the :reserved member is passed as exact bytes");
  const parsed = JSON.parse(dlq[0]!.args[1]!) as Record<string, unknown>;
  assert.equal(parsed.raw_encoding, "base64");
  assert.ok(Buffer.from(parsed.raw as string, "base64").equals(BAD_BYTES));
});

test("a valid UTF-8 body read as bytes behaves exactly like a string reply (no side copy, string arguments)", async () => {
  const client = new FakeRedis([Buffer.from("not-json", "utf8")]);
  const result = await new RedisQueue(client, "orders").reserve();

  assert.equal(result.raw, "not-json");
  assert.equal(result.reservation!.layout === "legacy" && result.reservation!.rawBytes, undefined);

  await new RedisConsumer(client, "orders", {}).handle(result.reservation!);
  const dlq = client.called("legacyDeadLetter")[0]!;
  assert.equal(dlq.rawArgs[1], "not-json");
  assertPoisonRecord(dlq.args[2]!, "not-json", "orders");
});

// A decodable envelope that carries invalid UTF-8 inside a string value: poison in both layouts
// (broker-bindings section 1.1 "Invalid UTF-8"); never handled, retried or re-published.
const BAD_ENVELOPE = Buffer.concat([
  Buffer.from(`{"job":"${URN}","attempts":0,"data":{"n":"`),
  Buffer.from([0xff]),
  Buffer.from('"},"meta":{"id":"1","queue":"orders"}}'),
]);

for (const layout of ["legacy", "zset"] as const) {
  test(`${layout}: an envelope carrying invalid UTF-8 is dead-lettered as a base64 wrapper, never delivered or re-published`, async () => {
    const client = new FakeRedis(layout === "legacy" ? [BAD_ENVELOPE] : []);
    if (layout === "zset") client.zsetReserves.push([BAD_ENVELOPE, BAD_ENVELOPE, "0"]);
    let handled = 0;
    const handlers: BabelHandlers = { [URN]: () => { handled += 1; } };

    const polled = await new RedisConsumer(client, "orders", handlers, { layout, blockTimeout: 0 }).poll();

    assert.equal(polled, true);
    assert.equal(handled, 0, "the handler never sees it");
    const dead = client.called(layout === "legacy" ? "legacyDeadLetter" : "zsetDeadLetter");
    assert.equal(dead.length, 1);
    const record = dead[0]!.args[layout === "legacy" ? 2 : 1]!;
    const parsed = JSON.parse(record) as Record<string, unknown>;
    assert.deepEqual(Object.keys(parsed), ["raw", "raw_encoding", "dead_letter"]);
    assert.equal(parsed.raw_encoding, "base64");
    assert.ok(Buffer.from(parsed.raw as string, "base64").equals(BAD_ENVELOPE));
    assert.equal(record.includes("\ufffd"), false);
    const member = dead[0]!.rawArgs[layout === "legacy" ? 1 : 0];
    assert.ok(Buffer.isBuffer(member) && member.equals(BAD_ENVELOPE), "settled by the exact stored bytes");
    for (const name of ["legacyRelease", "zsetRelease", "legacyAck", "zsetAck"] as const) {
      assert.equal(client.called(name).length, 0, `${name} must not run`);
    }
    assert.equal(client.pushed.length, 0);
  });
}

// --- consumer: unknown URN ----------------------------------------------------

test("unknown URN with fail reports, requeues with attempts + 1 and settles the reservation", async () => {
  const client = new FakeRedis();
  let reported: unknown;
  await new RedisConsumer(client, "orders", {}, { maxTries: 3, onError: (e: unknown) => { reported = e; } }).handle(
    legacy(EnvelopeCodec.encode(envelope(0))),
  );

  assert.ok(reported instanceof UnknownUrnError);
  const rearm = client.called("legacyRearm");
  assert.equal(rearm.length, 1, "the reservation is re-armed through the gated script (held for retry_after)");
  assert.equal(rearm[0]!.keys[0], "orders:processing");
  assert.equal((EnvelopeCodec.decode(rearm[0]!.args[2]!) as Envelope).attempts, 1);
  assert.equal(client.called("legacyDeadLetter").length, 0);
});

test("unknown URN with fail dead-letters (reason unknown_urn) once attempts reach maxTries", async () => {
  const client = new FakeRedis();
  await new RedisConsumer(client, "orders", {}, { maxTries: 3 }).handle(legacy(EnvelopeCodec.encode(envelope(2))));

  assert.equal(client.called("legacyRelease").length, 0);
  const dlq = client.called("legacyDeadLetter");
  assert.equal(dlq.length, 1);
  assert.equal(dlq[0]!.keys[2], "orders.dlq");
  const record = EnvelopeCodec.decode(dlq[0]!.args[2]!) as Envelope;
  assert.equal(record.dead_letter!.reason, "unknown_urn");
  assert.equal(record.dead_letter!.attempts, 3, "bounded fail path: delivered 2 + 1");
  assert.equal(record.attempts, 3);
});

test("unknown URN with delete acks without routing", async () => {
  const client = new FakeRedis();
  await new RedisConsumer(client, "orders", {}, { unknownUrn: UnknownUrnStrategy.DELETE }).handle(
    legacy(EnvelopeCodec.encode(envelope())),
  );
  assert.equal(client.called("legacyAck").length, 1);
  assert.equal(client.pushed.length, 0);
});

test("unknown URN with dead_letter dead-letters and acks", async () => {
  const client = new FakeRedis();
  await new RedisConsumer(client, "orders", {}, { unknownUrn: UnknownUrnStrategy.DEAD_LETTER }).handle(
    legacy(EnvelopeCodec.encode(envelope())),
  );
  const dlq = client.called("legacyDeadLetter");
  const record = EnvelopeCodec.decode(dlq[0]!.args[2]!) as Envelope;
  assert.equal(record.dead_letter!.reason, "unknown_urn");
  // a direct dead-letter makes no retry decision: the delivered value, informational
  assert.equal(record.dead_letter!.attempts, 0);
});

test("dead_letter.attempts is the delivered attempts plus one, whatever maxTries", async () => {
  for (const [delivered, maxTries] of [[0, 1], [4, 5], [6, 3]] as const) {
    const client = new FakeRedis();
    await new RedisConsumer(client, "orders", { [URN]: () => { throw new Error("boom"); } }, { maxTries }).handle(
      legacy(EnvelopeCodec.encode(envelope(delivered))),
    );
    const record = EnvelopeCodec.decode(client.called("legacyDeadLetter")[0]!.args[2]!) as Envelope;
    assert.equal(record.dead_letter!.attempts, delivered + 1, `delivered ${delivered}`);
  }
});

test("run stops when the supplier returns false", async () => {
  const client = new FakeRedis();
  await new RedisConsumer(client, "orders", {}).run(() => false);
  assert.equal(client.pushed.length, 0);
});

// --- zset: lossless release, explicit poison flag, gated dead-letter ----------------

function zset(raw: string): Reservation {
  return { layout: "zset", raw, reserved: raw };
}

test("zset layout: an exhausted failure writes dead_letter.attempts = job.attempts + 1", async () => {
  const client = new FakeRedis();
  const raw = EnvelopeCodec.encode(envelope(2));
  await new RedisConsumer(client, "orders", { [URN]: () => { throw new Error("boom"); } }, { layout: "zset", maxTries: 3 }).handle(
    zset(raw),
  );
  const dlq = client.called("zsetDeadLetter");
  assert.equal(dlq.length, 1);
  const record = EnvelopeCodec.decode(dlq[0]!.args[1]!) as Envelope;
  assert.equal(record.dead_letter!.reason, "failed");
  assert.equal(record.dead_letter!.attempts, 3);
});

test("zset release raises only attempts and keeps every other byte, including integers above 2^53", async () => {
  const client = new FakeRedis();
  const queue = new RedisQueue(client, "orders", { layout: "zset" });
  const raw =
    '{ "job" : "urn:babel:orders:created", "big": 9007199254740993, "attempts" : 2 ,"nested":{"attempts":7,"s":"a\\"}b"},"tail":[1,2,{"x":1}] }';
  await queue.release(zset(raw), 0);
  const sent = client.called("zsetRelease")[0]!.args[2]!;
  assert.equal(
    sent,
    '{ "job" : "urn:babel:orders:created", "big": 9007199254740993, "attempts" : 3 ,"nested":{"attempts":7,"s":"a\\"}b"},"tail":[1,2,{"x":1}] }',
  );
  assert.ok(sent.includes("9007199254740993"));
});

test("zset release of a big attempts literal is exact, a missing attempts is appended as 1", async () => {
  const client = new FakeRedis();
  const queue = new RedisQueue(client, "orders", { layout: "zset" });
  await queue.release(zset('{"a":1,"attempts":9007199254740993}'), 0);
  await queue.release(zset('{"a":1}'), 0);
  await queue.release(zset("{}"), 0);
  await queue.release(zset('{"attempts":1,"attempts":4}'), 0);
  await queue.release(zset("not-json"), 0);
  const sent = client.called("zsetRelease").map((c) => c.args[2]);
  assert.deepEqual(sent, [
    '{"a":1,"attempts":9007199254740994}',
    '{"a":1,"attempts":1}',
    '{"attempts":1}',
    '{"attempts":5,"attempts":5}',
    "not-json",
  ]);
});

test("zset reserve trusts the script's poison flag, and falls back to reserved == job without one", async () => {
  const client = new FakeRedis();
  const queue = new RedisQueue(client, "orders", { layout: "zset" });
  const a = '{"attempts":1e999}';
  const ok = '{"attempts":1,"meta":{"schema_version":1}}';
  // the flag says poison even though reserved differs from the body ...
  client.zsetReserves.push([a, "other", "1"]);
  assert.equal((await queue.reserve()).outcome, "poison");
  // ... and a delivered flag wins even for identical strings
  client.zsetReserves.push([ok, ok, "0"]);
  assert.equal((await queue.reserve()).outcome, "delivered");
  // a two-element reply (older double) keeps the equality signal
  client.zsetReserves.push([a, a]);
  assert.equal((await queue.reserve()).outcome, "poison");
});

test("zset reserve: a body without meta or with a missing, null or unsupported meta.schema_version is poison (error-handling section 7)", async () => {
  const bodies = [
    '{"job":"urn:x","data":{},"attempts":0}',
    '{"job":"urn:x","data":{},"meta":{"id":"i"},"attempts":0}',
    '{"job":"urn:x","data":{},"meta":{"schema_version":null},"attempts":0}',
    '{"job":"urn:x","data":{},"meta":{"schema_version":2},"attempts":0}',
    '{"job":"urn:x","data":{},"meta":{"schema_version":"1"},"attempts":0}',
    '{"job":"urn:x","data":{},"meta":[],"attempts":0}',
    '{"job":"urn:x","data":{},"meta":null,"attempts":0}',
  ];
  for (const body of bodies) {
    const client = new FakeRedis();
    const queue = new RedisQueue(client, "orders", { layout: "zset" });
    client.zsetReserves.push([body, body.replace('"attempts":0', '"attempts":1'), "0"]);
    const result = await queue.reserve();
    assert.equal(result.outcome, "poison", body);
    assert.equal(result.raw, body);
    assert.equal(result.attempts, 1, "attempts is still bumped, as the script moved the member");
    assert.equal((result.reservation as { poison?: boolean }).poison, true, body);
  }
  const client = new FakeRedis();
  const queue = new RedisQueue(client, "orders", { layout: "zset" });
  const ok = '{"job":"urn:x","data":{},"meta":{"schema_version":1},"attempts":0}';
  client.zsetReserves.push([ok, ok.replace('"attempts":0', '"attempts":1'), "0"]);
  assert.equal((await queue.reserve()).outcome, "delivered");
});

test("a zset dead-letter whose reservation was already recovered writes nothing and warns", async () => {
  const warnings: string[] = [];
  const client = new FakeRedis();
  client.gateReply = 0;
  const queue = new RedisQueue(client, "orders", { layout: "zset", onWarn: (m) => warnings.push(m) });
  assert.equal(await queue.deadLetter(zset('{"attempts":1}')), false);
  assert.equal(warnings.length, 1);
  assert.match(warnings[0]!, /reservation expired/);
  client.gateReply = 1;
  assert.equal(await queue.deadLetter(zset('{"attempts":1}')), true);
});

test("a zset poison dead-letter is unconditional: it writes even when a byte-equal twin already removed the shared member", async () => {
  const client = new FakeRedis();
  // the ZREM-gated script would answer 0 here (the twin took the shared `:reserved` member)
  client.gateReply = 0;
  const queue = new RedisQueue(client, "orders", { layout: "zset" });

  client.zsetReserves.push(["not-json", "not-json", "1"]);
  const first = await queue.reserve();
  client.zsetReserves.push(["not-json", "not-json", "1"]);
  const second = await queue.reserve();
  assert.equal(first.outcome, "poison");
  assert.equal(second.outcome, "poison");

  assert.equal(await queue.deadLetter(first.reservation!), true);
  assert.equal(await queue.deadLetter(second.reservation!), true, "the second twin is not dropped");
  assert.equal(client.called("zsetDeadLetterPoison").length, 2);
  assert.equal(client.called("zsetDeadLetter").length, 0);
});

test("a terminal-failure dead-letter of a non-poison reservation keeps the ZREM gate", async () => {
  const client = new FakeRedis();
  client.gateReply = 0;
  const queue = new RedisQueue(client, "orders", { layout: "zset", onWarn: () => undefined });
  client.zsetReserves.push(['{"attempts":1,"meta":{"schema_version":1}}', '{"attempts":2,"meta":{"schema_version":1}}', "0"]);
  const delivered = await queue.reserve();
  assert.equal(delivered.outcome, "delivered");
  assert.equal(await queue.deadLetter(delivered.reservation!), false);
  assert.equal(client.called("zsetDeadLetterPoison").length, 0);
});

test("consuming without evalBuffer throws before anything is popped (invalid UTF-8 would be lossy)", async () => {
  const client = new FakeRedis();
  const stringOnly = { ...client, eval: client.eval.bind(client), evalBuffer: undefined } as unknown as RedisClient;
  const queue = new RedisQueue(stringOnly, "orders");

  await assert.rejects(() => queue.reserve(), /evalBuffer/);
  assert.equal(client.calls.length, 0, "no script ran, nothing was reserved");
});

// --- dead-letter observer (ADR-0039 section 5.1) -------------------------------

function recorder(): { events: DeadLetterEvent[]; observer: DeadLetterObserver } {
  const events: DeadLetterEvent[] = [];
  return { events, observer: (event) => { events.push(event); } };
}

const settleTicks = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));
const failing = { [URN]: () => { throw new Error("boom"); } };

test("observer: an exhausted legacy message is reported once with queue, dlq and reason", async () => {
  const client = new FakeRedis();
  const seen = recorder();
  await new RedisConsumer(client, "orders", failing, { maxTries: 3, deadLetterObserver: seen.observer }).handle(legacy(EnvelopeCodec.encode(envelope(2))));
  assert.equal(client.called("legacyDeadLetter").length, 1);
  assert.deepEqual(seen.events, [{ queue: "orders", deadLetterQueue: "orders.dlq", reason: "failed" }]);
});

test("observer: an exhausted zset message is reported once", async () => {
  const client = new FakeRedis();
  const seen = recorder();
  await new RedisConsumer(client, "orders", failing, { layout: "zset", maxTries: 3, deadLetterObserver: seen.observer }).handle(zset(EnvelopeCodec.encode(envelope(2))));
  assert.deepEqual(seen.events, [{ queue: "orders", deadLetterQueue: "orders.dlq", reason: "failed" }]);
});

test("observer: an unknown URN under dead_letter is reported once", async () => {
  const client = new FakeRedis();
  const seen = recorder();
  await new RedisConsumer(client, "orders", {}, { unknownUrn: UnknownUrnStrategy.DEAD_LETTER, deadLetterObserver: seen.observer }).handle(
    legacy(EnvelopeCodec.encode(envelope())),
  );
  assert.deepEqual(seen.events, [{ queue: "orders", deadLetterQueue: "orders.dlq", reason: "unknown_urn" }]);
});

test("observer: poison records are reported with reason poison (legacy, zset outcome, invalid UTF-8)", async () => {
  const seen = recorder();
  await new RedisConsumer(new FakeRedis(), "orders", {}, { deadLetterObserver: seen.observer }).handle(legacy("not-json"));
  const zsetClient = new FakeRedis();
  zsetClient.zsetReserves.push(["[1,2]", "[1,2]", "1"]);
  await new RedisConsumer(zsetClient, "orders", {}, { layout: "zset", blockTimeout: 0, deadLetterObserver: seen.observer }).poll();
  await new RedisConsumer(new FakeRedis(), "orders", {}, { deadLetterObserver: seen.observer }).handle({
    layout: "legacy",
    raw: BAD_BYTES.toString("utf8"),
    token: TOKEN,
    rawBytes: BAD_BYTES,
  });
  const expected = { queue: "orders", deadLetterQueue: "orders.dlq", reason: "poison" };
  assert.deepEqual(seen.events, [expected, expected, expected]);
});

test("observer: a configured deadLetterQueue name is reported", async () => {
  const seen = recorder();
  await new RedisConsumer(new FakeRedis(), "orders", failing, { maxTries: 1, deadLetterQueue: "orders.failed", deadLetterObserver: seen.observer }).handle(
    legacy(EnvelopeCodec.encode(envelope(0))),
  );
  assert.deepEqual(seen.events, [{ queue: "orders", deadLetterQueue: "orders.failed", reason: "failed" }]);
});

test("observer: deadLetterQueue null is not reported for the ack branches, but a poison record still is", async () => {
  const seen = recorder();
  const options = { deadLetterQueue: null, deadLetterObserver: seen.observer };
  const exhausted = new FakeRedis();
  await new RedisConsumer(exhausted, "orders", failing, { ...options, maxTries: 3 }).handle(legacy(EnvelopeCodec.encode(envelope(2))));
  const unknown = new FakeRedis();
  await new RedisConsumer(unknown, "orders", {}, { ...options, unknownUrn: UnknownUrnStrategy.DEAD_LETTER }).handle(legacy(EnvelopeCodec.encode(envelope())));
  assert.equal(exhausted.called("legacyAck").length, 1);
  assert.equal(unknown.called("legacyAck").length, 1);
  assert.deepEqual(seen.events, [], "the ack-and-drop branches write nothing");

  await new RedisConsumer(new FakeRedis(), "orders", {}, options).handle(legacy("not-json"));
  assert.deepEqual(seen.events, [{ queue: "orders", deadLetterQueue: "orders.dlq", reason: "poison" }]);
});

test("observer: not called on success, retry, delete, or when the reservation expired", async () => {
  const seen = recorder();
  const options = { deadLetterObserver: seen.observer, onWarn: () => undefined };
  await new RedisConsumer(new FakeRedis(), "orders", { [URN]: () => undefined }, options).handle(legacy(EnvelopeCodec.encode(envelope())));
  await new RedisConsumer(new FakeRedis(), "orders", failing, { ...options, maxTries: 3 }).handle(legacy(EnvelopeCodec.encode(envelope(0))));
  await new RedisConsumer(new FakeRedis(), "orders", {}, { ...options, unknownUrn: UnknownUrnStrategy.DELETE }).handle(legacy(EnvelopeCodec.encode(envelope())));

  const expired = new FakeRedis();
  expired.gateReply = 0;
  await new RedisConsumer(expired, "orders", failing, { ...options, layout: "zset", maxTries: 1 }).handle(zset(EnvelopeCodec.encode(envelope(0))));
  await new RedisConsumer(expired, "orders", failing, { ...options, maxTries: 1 }).handle(legacy(EnvelopeCodec.encode(envelope(0))));
  assert.equal(expired.called("zsetDeadLetter").length, 1, "the write was attempted but did not happen");
  assert.deepEqual(seen.events, []);
});

test("observer: a failed write is not reported", async () => {
  class FailingRedis extends FakeRedis {
    override async eval(): Promise<never> {
      throw new Error("redis down");
    }
  }
  const seen = recorder();
  await assert.rejects(
    new RedisConsumer(new FailingRedis(), "orders", failing, { maxTries: 1, deadLetterObserver: seen.observer }).handle(legacy(EnvelopeCodec.encode(envelope(0)))),
    /redis down/,
  );
  assert.deepEqual(seen.events, []);
});

test("observer: a throwing or rejecting observer does not change the settle outcome and is logged through onWarn", async () => {
  const warnings: string[] = [];
  const throwing = new FakeRedis();
  await new RedisConsumer(throwing, "orders", failing, {
    maxTries: 1,
    onWarn: (m) => warnings.push(m),
    deadLetterObserver: () => { throw new Error("observer boom"); },
  }).handle(legacy(EnvelopeCodec.encode(envelope(0))));
  assert.equal(throwing.called("legacyDeadLetter").length, 1);

  const rejecting = new FakeRedis();
  await new RedisConsumer(rejecting, "orders", {}, {
    onWarn: (m) => warnings.push(m),
    deadLetterObserver: () => Promise.reject(new Error("async boom")),
  }).handle(legacy("not-json"));
  await settleTicks();
  assert.equal(rejecting.called("legacyDeadLetter").length, 1);
  assert.equal(warnings.length, 2);
  assert.match(warnings[0]!, /observer boom/);
  assert.match(warnings[1]!, /async boom/);
});

// --- publishEnvelope / otel seam (ADR-0038 messaging.message.id == wire meta.id) ----------

test("publishEnvelope sends the given envelope unchanged: id, trace_id and extensions kept (GR-1/GR-4)", async () => {
  const built = EnvelopeCodec.make("urn:babel:orders:created", { order_id: 7 }, { queue: "orders", traceId: "trace-ext", meta: { tenant: "acme" } });
  const client = new FakeRedis();
  const publisher = RedisPublisher.create(client, "orders");
  const id = await publisher.publishEnvelope(built);
  const wire = EnvelopeCodec.decode(unframe(client.pushed[0]!.value)[0]) as Envelope;
  assert.deepEqual(wire, built);
  assert.equal(wire.meta.id, built.meta.id);
  assert.equal(wire.trace_id, "trace-ext");
  assert.equal(wire.meta.schema_version, 1);
  assert.equal(id, built.meta.id);
});

test("otel publish: the producer span's messaging.message.id equals the wire meta.id and traceparent rides out of band", async () => {
  const { tracer, exporter } = recordingTracer();
  const client = new FakeRedis();
  const publisher = RedisPublisher.create(client, "orders");
  const headers: Record<string, string> = {};
  const id = await otelPublish(
    tracer,
    "urn:babel:orders:created",
    { order_id: 7 },
    (env) => publisher.publishEnvelope(env, { headers }),
    { queue: "orders", headers },
  );
  const wire = EnvelopeCodec.decode(unframe(client.pushed[0]!.value)[0]) as Envelope;
  assert.equal(producerMessageId(exporter), wire.meta.id);
  assert.equal(id, wire.meta.id);
  assert.equal(wire.trace_id.length > 0, true);
  assert.match(headers["traceparent"] ?? "", /^00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]$/);
  assert.equal(unframe(client.pushed[0]!.value)[1]["traceparent"], headers["traceparent"]);
});

test("publishEnvelope honours delay on the zset layout and rejects it on legacy, like publish", async () => {
  const built = EnvelopeCodec.make(URN, { order_id: 7 }, { queue: "orders" });
  const zset = new FakeRedis();
  await RedisPublisher.create(zset, "orders", { layout: "zset" }).publishEnvelope(built, { delay: 30 });
  assert.equal(zset.zadded.length, 1);
  assert.equal(zset.zadded[0]!.key, "queues:orders:delayed");
  assert.equal((EnvelopeCodec.decode(zset.zadded[0]!.member) as Envelope).meta.id, built.meta.id);
  await assert.rejects(RedisPublisher.create(new FakeRedis(), "orders").publishEnvelope(built, { delay: 30 }), /zset/);
});

// --- ADR-0043: the default DLQ is a queue written with the layout ---------------------------------------------

test("default DLQ keys: zset queues:<q>.dlq + :notify (key prefix honoured), legacy the bare <q>.dlq without notify", () => {
  const zset = new RedisQueue(new FakeRedis(), "orders", { layout: "zset" });
  assert.deepEqual(zset.deadLetterTarget, { key: "queues:orders.dlq", notifyKey: "queues:orders.dlq:notify" });
  assert.deepEqual(zset.poisonDeadLetterTarget, zset.deadLetterTarget);
  assert.equal(zset.deadLetterKey, "orders.dlq", "the observer still sees the DLQ queue name");
  const prefixed = new RedisQueue(new FakeRedis(), "orders", { layout: "zset", keyPrefix: "app:" });
  assert.deepEqual(prefixed.deadLetterTarget, { key: "app:orders.dlq", notifyKey: "app:orders.dlq:notify" });
  const legacyQueue = new RedisQueue(new FakeRedis(), "orders", {});
  assert.deepEqual(legacyQueue.deadLetterTarget, { key: "orders.dlq", notifyKey: null });
});

test("a configured deadLetterQueue string is a raw key in both layouts: no prefix, no notify; null keeps the poison default", () => {
  for (const layout of ["legacy", "zset"] as const) {
    const custom = new RedisQueue(new FakeRedis(), "orders", { layout, deadLetterQueue: "orders.failed" });
    assert.deepEqual(custom.deadLetterTarget, { key: "orders.failed", notifyKey: null });
    assert.deepEqual(custom.poisonDeadLetterTarget, { key: "orders.failed", notifyKey: null });
    const disabled = new RedisQueue(new FakeRedis(), "orders", { layout, deadLetterQueue: null });
    assert.equal(disabled.deadLetterTarget, null);
    assert.deepEqual(disabled.poisonDeadLetterTarget, new RedisQueue(new FakeRedis(), "orders", { layout }).deadLetterTarget);
  }
});

test("a zset exhausted message is dead-lettered to queues:<q>.dlq with the notify key", async () => {
  const client = new FakeRedis();
  const queue = new RedisQueue(client, "orders", { layout: "zset" });
  await queue.deadLetter({ layout: "zset", raw: "x", reserved: "x" } as unknown as Reservation, "x");
  const call = client.called("zsetDeadLetter");
  assert.equal(call.length, 1);
  assert.deepEqual(call[0]!.keys, ["queues:orders:reserved", "queues:orders.dlq", "queues:orders.dlq:notify"]);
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
  test(`lone surrogate: dead-lettered as a poison record and never handled, with the DLQ on or off (${label})`, async (t) => {
    if (label.startsWith("core 1.16")) mimicCore116Decode(t);
    const body = loneSurrogateBody(envelope(0));
    for (const deadLetterQueue of [undefined, null]) {
      const client = new FakeRedis();
      let handled = 0;
      await new RedisConsumer(client, "orders", { [URN]: () => void (handled += 1) }, { ...(deadLetterQueue === null ? { deadLetterQueue } : {}), onError: () => undefined }).handle(legacy(body));
      assert.equal(handled, 0);
      const dlq = client.called("legacyDeadLetter");
      assert.equal(dlq.length, 1);
      assert.equal(dlq[0]!.args[1], body, "the reservation is released by its exact raw value");
      assert.equal((JSON.parse(dlq[0]!.args[2]!) as { raw: string }).raw, body);
    }
  });
}

test("a throwing onWarn does not break the settle of a dropped message", async () => {
  const client = new FakeRedis();
  await new RedisConsumer(client, "orders", failing, { maxTries: 3, deadLetterQueue: null, onWarn: throwingSink, onError: () => undefined }).handle(
    legacy(EnvelopeCodec.encode(envelope(2))),
  );
  assert.equal(client.called("legacyAck").length, 1);
});

// --- ADR-0044 / retry delay: a retry below the cap is held, not burned within milliseconds --------------------

const failingHandlers: BabelHandlers = { [URN]: () => { throw new Error("boom"); } };

test("legacy retry below the cap is re-armed under floor(now) + retryAfter with attempts + 1 and a fresh token", async () => {
  const client = new FakeRedis();
  const raw = EnvelopeCodec.encode(envelope(0));
  await new RedisConsumer(client, "orders", failingHandlers, { maxTries: 3, clock: () => 1000.9, retryAfter: 30, onError: () => undefined }).handle(legacy(raw));
  const rearm = client.called("legacyRearm");
  assert.equal(rearm.length, 1);
  assert.equal(rearm[0]!.args[0], TOKEN);
  assert.equal(rearm[0]!.args[1], raw, "the live element is matched by its exact raw value");
  assert.equal(rearm[0]!.args[3], "1030", "deadline = floor(now) + retryAfter");
  assert.equal(rearm[0]!.args.length, 4, "ARGV = [token, raw, raw', deadline]: the reservation's token is kept (section 1.7)");
});

test("legacy retry with retryAfter null and nothing configured goes straight back on the ready list", async () => {
  const client = new FakeRedis();
  await new RedisConsumer(client, "orders", failingHandlers, { maxTries: 3, retryAfter: null, onError: () => undefined }).handle(legacy(EnvelopeCodec.encode(envelope(0))));
  assert.equal(client.called("legacyRearm").length, 0);
  assert.equal(client.called("legacyRelease").length, 1);
});

test("legacy retry: releaseDelay beats the backoff, the backoff beats retryAfter, jitter-free d(n) grows per attempt", async () => {
  const deadlines = async (options: Record<string, unknown>, attempts: number): Promise<string | undefined> => {
    const client = new FakeRedis();
    await new RedisConsumer(client, "orders", failingHandlers, { maxTries: 9, clock: () => 100, retryAfter: 90, onError: () => undefined, ...options }).handle(
      legacy(EnvelopeCodec.encode(envelope(attempts))),
    );
    return client.called("legacyRearm")[0]?.args[3];
  };
  assert.equal(await deadlines({}, 0), "190", "default: retryAfter");
  assert.equal(await deadlines({ retryBackoff: 2, retryBackoffMultiplier: 3 }, 0), "102", "d(1) = 2");
  assert.equal(await deadlines({ retryBackoff: 2, retryBackoffMultiplier: 3 }, 1), "106", "d(2) = 6");
  assert.equal(await deadlines({ retryBackoff: 2, retryBackoffMultiplier: 3, retryBackoffMax: 5 }, 2), "105", "capped at retryBackoffMax");
  assert.equal(await deadlines({ retryBackoff: 2, releaseDelay: 7 }, 0), "107", "releaseDelay wins");
  assert.equal(await deadlines({ releaseDelay: (n: number) => n * 10 }, 1), "110", "a function gets the delivered attempts (as @babelqueue/sqs)");
  assert.equal(await deadlines({ releaseDelay: (n: number) => n + 5 }, 0), "105", "0 on the first delivery");
  assert.equal(await deadlines({ retryBackoff: 1.2 }, 0), "102", "a delay is ceiled to whole seconds");
  assert.equal(await deadlines({ retryAfter: null, retryBackoff: 5 }, 0), "105", "an explicit backoff delays even with recovery disabled");
});

test("releaseDelay: 0 is skipped, never final: the legacy retry falls through to retryAfter (section 1.7)", async () => {
  const client = new FakeRedis();
  await new RedisConsumer(client, "orders", failingHandlers, { maxTries: 3, releaseDelay: 0, clock: () => 100, onError: () => undefined }).handle(legacy(EnvelopeCodec.encode(envelope(0))));
  assert.equal(client.called("legacyRelease").length, 0, "not put back on the ready list at once while a lease exists");
  assert.equal(client.called("legacyRearm")[0]!.args[3], "190", "retryAfter 90 s");
});

test("an unknown URN under fail is retried with the same delay below the cap; the release strategy stays immediate", async () => {
  const fail = new FakeRedis();
  await new RedisConsumer(fail, "orders", {}, { maxTries: 3, onError: () => undefined }).handle(legacy(EnvelopeCodec.encode(envelope(0))));
  assert.equal(fail.called("legacyRearm").length, 1);
  const release = new FakeRedis();
  await new RedisConsumer(release, "orders", {}, { unknownUrn: UnknownUrnStrategy.RELEASE }).handle(legacy(EnvelopeCodec.encode(envelope(0))));
  assert.equal(release.called("legacyRearm").length, 0);
  assert.equal(release.called("legacyRelease").length, 1);
});

test("a retry at the cap is never delayed: it dead-letters", async () => {
  const client = new FakeRedis();
  await new RedisConsumer(client, "orders", failingHandlers, { maxTries: 3, onError: () => undefined }).handle(legacy(EnvelopeCodec.encode(envelope(2))));
  assert.equal(client.called("legacyRearm").length, 0);
  assert.equal(client.called("legacyDeadLetter").length, 1);
});

test("zset keeps an immediate retry by default and delays it only when a backoff or releaseDelay is configured", async () => {
  const zsetReservation = (raw: string): Reservation => ({ layout: "zset", raw, reserved: raw });
  const score = async (options: Record<string, unknown>): Promise<string | undefined> => {
    const client = new FakeRedis();
    await new RedisConsumer(client, "orders", failingHandlers, { layout: "zset", maxTries: 3, clock: () => 500, onError: () => undefined, ...options }).handle(
      zsetReservation(EnvelopeCodec.encode(envelope(0))),
    );
    return client.called("zsetRelease")[0]?.args[1];
  };
  assert.equal(await score({}), "500", "default: due now");
  assert.equal(await score({ retryBackoff: 4 }), "504");
  assert.equal(await score({ releaseDelay: 9 }), "509");
});

test("a re-arm whose reservation already expired warns and writes nothing else", async () => {
  const client = new FakeRedis();
  client.gateReply = 0;
  const warnings: string[] = [];
  await new RedisConsumer(client, "orders", failingHandlers, { maxTries: 3, onWarn: (m) => warnings.push(m), onError: () => undefined }).handle(legacy(EnvelopeCodec.encode(envelope(0))));
  assert.equal(warnings.length, 1);
  assert.match(warnings[0]!, /reservation expired/);
});

test("an invalid backoff parameter is rejected when the consumer is built", () => {
  assert.throws(() => new RedisConsumer(new FakeRedis(), "orders", {}, { retryBackoff: -1 }), /retryBackoff/);
  assert.throws(() => new RedisConsumer(new FakeRedis(), "orders", {}, { retryJitter: "x" as "none" }), /retryJitter/);
});

test("a throwing releaseDelay function is reported and the next step applies: retryAfter, or an immediate counted release without one", async () => {
  const thrower = (): number => { throw new Error("delay down"); };
  const lease = new FakeRedis();
  const errors: unknown[] = [];
  await new RedisConsumer(lease, "orders", failingHandlers, { maxTries: 3, clock: () => 100, releaseDelay: thrower, onError: (e) => void errors.push(e) }).handle(
    legacy(EnvelopeCodec.encode(envelope(0))),
  );
  assert.equal(errors.length, 2, "the handler failure and the delay failure");
  assert.match((errors[1] as Error).message, /delay down/);
  assert.equal(lease.called("legacyRelease").length, 0);
  assert.equal(lease.called("legacyRearm")[0]!.args[3], "190", "falls through to retryAfter");

  const backoff = new FakeRedis();
  await new RedisConsumer(backoff, "orders", failingHandlers, { maxTries: 3, clock: () => 100, releaseDelay: thrower, retryBackoff: 4, onError: () => undefined }).handle(
    legacy(EnvelopeCodec.encode(envelope(0))),
  );
  assert.equal(backoff.called("legacyRearm")[0]!.args[3], "104", "falls through to the backoff");

  const none = new FakeRedis();
  await new RedisConsumer(none, "orders", failingHandlers, { maxTries: 3, retryAfter: null, releaseDelay: thrower, onError: () => undefined }).handle(
    legacy(EnvelopeCodec.encode(envelope(0))),
  );
  assert.equal(none.called("legacyRearm").length, 0);
  assert.equal(none.called("legacyRelease").length, 1, "retryAfter null and nothing positive: released at once, counted");
  assert.equal((EnvelopeCodec.decode(none.called("legacyRelease")[0]!.args[2]!) as Envelope).attempts, 1);
});

test("legacy retry: a zero never wins over a later positive step (0 / () => 0 / backoff 0 fall through)", async () => {
  const deadline = async (options: Record<string, unknown>): Promise<string | undefined> => {
    const client = new FakeRedis();
    await new RedisConsumer(client, "orders", failingHandlers, { maxTries: 9, clock: () => 100, retryAfter: 90, onError: () => undefined, ...options }).handle(
      legacy(EnvelopeCodec.encode(envelope(0))),
    );
    return client.called("legacyRearm")[0]?.args[3];
  };
  assert.equal(await deadline({ releaseDelay: 0, retryBackoff: 2 }), "102", "release 0 -> backoff");
  assert.equal(await deadline({ releaseDelay: () => 0, retryBackoff: 2 }), "102", "a function returning 0 -> backoff");
  assert.equal(await deadline({ releaseDelay: 0, retryBackoff: 0 }), "190", "release 0 and backoff 0 -> retryAfter");
  assert.equal(await deadline({ retryBackoff: 0 }), "190", "a backoff of 0 alone -> retryAfter");
  assert.equal(await deadline({ retryBackoff: 5, retryBackoffMultiplier: 0 }), "105", "n = 1 uses base * 0^0 = base");
  assert.equal(await deadline({ retryBackoff: 0, retryBackoffMultiplier: 3, retryJitter: "full" }), "190", "a zero backoff with jitter or a multiplier still falls through");
  assert.equal(await deadline({ retryBackoffMax: 4 }), "190", "a cap alone gives a 0 backoff -> retryAfter");
  assert.equal(await deadline({ releaseDelay: -3 }), "190", "negative -> retryAfter");
  assert.equal(await deadline({ releaseDelay: Number.NaN }), "190", "NaN -> retryAfter");
  assert.equal(await deadline({ releaseDelay: 5, retryBackoff: 2 }), "105", "a positive explicit delay still wins");
  assert.equal(await deadline({ retryAfter: 0, releaseDelay: 0 }), undefined, "retry_after 0 and no positive delay: nothing to hold, not re-armed");
  assert.equal(await deadline({ retryAfter: 0, releaseDelay: 6 }), "106", "a positive explicit delay still holds with retry_after 0");
});

test("legacy retry with retry_after 0 (or null) and no positive delay is released at once, counted, through the gate", async () => {
  for (const retryAfter of [0, null]) {
    const client = new FakeRedis();
    await new RedisConsumer(client, "orders", failingHandlers, { maxTries: 3, retryAfter, releaseDelay: 0, onError: () => undefined }).handle(
      legacy(EnvelopeCodec.encode(envelope(0))),
    );
    assert.equal(client.called("legacyRearm").length, 0, `retryAfter ${String(retryAfter)}: not held on :processing`);
    const release = client.called("legacyRelease");
    assert.equal(release.length, 1);
    assert.equal(release[0]!.keys[0], "orders", "back on the ready list");
    assert.equal((EnvelopeCodec.decode(release[0]!.args[2]!) as Envelope).attempts, 1, "counted");
  }
});

test("an explicit legacy release(delay = 0) goes straight back on the ready list (never re-armed)", async () => {
  const client = new FakeRedis();
  const queue = new RedisQueue(client, "orders");
  assert.equal(await queue.release(legacy('{"job":"urn:x"}'), 0, '{"job":"urn:x","attempts":1}'), true);
  assert.equal(client.called("legacyRelease").length, 1);
  assert.equal(client.called("legacyRearm").length, 0);
});
