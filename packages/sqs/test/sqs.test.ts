import assert from "node:assert/strict";
import { test } from "node:test";

import { EnvelopeCodec } from "@babelqueue/core";
import type { DeadLetterEvent, DeadLetterObserver, Envelope } from "@babelqueue/core";
import {
  SqsConsumer,
  SqsDeleteError,
  SqsPublisher,
  toMessageAttributes,
  type ChangeMessageVisibilityInput,
  type ReceiveMessageInput,
  type SendMessageInput,
  type SqsApi,
  type SqsMessage,
} from "../src/index.js";
import { publish as otelPublish } from "@babelqueue/core/otel";

import { producerMessageId, recordingTracer } from "../../../test-support/otel.js";

const URL = "https://sqs.eu-central-1.amazonaws.com/123456789012/orders";

// A duck-typed AWS SQS client — no @aws-sdk/client-sqs, no network.
function fakeSqs(err?: Error) {
  const queues = new Map<string, SqsMessage[]>();
  const sent: SendMessageInput[] = [];
  const deleted: string[] = [];
  const visibility: ChangeMessageVisibilityInput[] = [];
  let lastReceive: ReceiveMessageInput | undefined;
  let n = 0;

  const push = (url: string, msg: SqsMessage) => {
    const q = queues.get(url) ?? [];
    q.push(msg);
    queues.set(url, q);
  };

  const api: SqsApi & {
    sent: SendMessageInput[];
    deleted: string[];
    visibility: ChangeMessageVisibilityInput[];
    lastReceive(): ReceiveMessageInput | undefined;
    seed(url: string, body: string, receiveCount: number): void;
  } = {
    sent,
    deleted,
    visibility,
    lastReceive: () => lastReceive,
    async sendMessage(input) {
      if (err) throw err;
      sent.push(input);
      n += 1;
      push(input.QueueUrl, {
        Body: input.MessageBody,
        MessageAttributes: input.MessageAttributes,
        ReceiptHandle: `rh-${n}`,
        Attributes: { ApproximateReceiveCount: "1" },
      });
      return { MessageId: `rh-${n}` };
    },
    async receiveMessage(input) {
      lastReceive = input;
      if (err) throw err;
      const q = queues.get(input.QueueUrl) ?? [];
      const taken = q.splice(0, input.MaxNumberOfMessages ?? 10);
      return { Messages: taken };
    },
    async deleteMessage(input) {
      if (err) throw err;
      deleted.push(input.ReceiptHandle);
      return {};
    },
    async changeMessageVisibility(input) {
      if (err) throw err;
      visibility.push(input);
      return {};
    },
    seed(url, body, receiveCount) {
      n += 1;
      push(url, {
        Body: body,
        ReceiptHandle: `seed-${n}`,
        Attributes: { ApproximateReceiveCount: String(receiveCount) },
      });
    },
  };
  return api;
}

test("publish projects the contract attributes and is byte-identical", async () => {
  const sqs = fakeSqs();
  const env = EnvelopeCodec.make("urn:babel:orders:created", { order_id: 1042 }, { queue: "orders" });
  // re-derive expected body shape independently
  const id = await new SqsPublisher(sqs, URL).publish("urn:babel:orders:created", { order_id: 1042 });

  assert.equal(sqs.sent.length, 1);
  const sent = sqs.sent[0];
  assert.equal(sent.QueueUrl, URL);
  const body = EnvelopeCodec.decode(sent.MessageBody);
  assert.equal(body.job, "urn:babel:orders:created");
  assert.equal((body.meta as { queue: string }).queue, "orders"); // derived from URL
  assert.equal((body.meta as { id: string }).id, id);

  const a = sent.MessageAttributes ?? {};
  assert.equal(a["bq-job"]?.StringValue, "urn:babel:orders:created");
  assert.equal(a["bq-job"]?.DataType, "String");
  assert.equal(a["bq-schema-version"]?.StringValue, "1");
  assert.equal(a["bq-schema-version"]?.DataType, "Number");
  assert.equal(a["bq-source-lang"]?.StringValue, "node");
  assert.ok(a["bq-trace-id"]?.StringValue);
  assert.ok(a["bq-message-id"]?.StringValue);
  assert.ok(a["bq-created-at"]?.StringValue);

  // toMessageAttributes is a pure projection of the envelope
  assert.deepEqual(toMessageAttributes(env)["bq-job"], { DataType: "String", StringValue: env.job });
});

test("publish on a FIFO queue sets group id and dedup id", async () => {
  const sqs = fakeSqs();
  const fifoUrl = URL + ".fifo";
  const id = await new SqsPublisher(sqs, fifoUrl, { fifo: true }).publish("urn:babel:orders:created", { x: 1 });
  const sent = sqs.sent[0];
  assert.equal(sent.MessageGroupId, "orders.fifo");
  assert.equal(sent.MessageDeduplicationId, id);
});

test("publish with content dedup omits the dedup id", async () => {
  const sqs = fakeSqs();
  await new SqsPublisher(sqs, URL + ".fifo", {
    fifo: true,
    contentDedup: true,
    messageGroupId: "grp",
  }).publish("urn:babel:orders:created", { x: 1 });
  const sent = sqs.sent[0];
  assert.equal(sent.MessageGroupId, "grp");
  assert.equal(sent.MessageDeduplicationId, undefined);
});

test("consumer routes a valid message to its handler and deletes it", async () => {
  const sqs = fakeSqs();
  await new SqsPublisher(sqs, URL).publish("urn:babel:orders:created", { order_id: 7 });

  let seen: unknown = null;
  const consumer = new SqsConsumer(sqs, URL, {
    "urn:babel:orders:created": (env) => {
      seen = env.data;
    },
  });
  const n = await consumer.poll();
  assert.equal(n, 1);
  assert.deepEqual(seen, { order_id: 7 });
  assert.equal(sqs.deleted.length, 1);
});

test("consumer reconciles attempts from ApproximateReceiveCount", async () => {
  const sqs = fakeSqs();
  const env = EnvelopeCodec.make("urn:babel:orders:created", { x: 1 }, { queue: "orders" });
  sqs.seed(URL, EnvelopeCodec.encode(env), 3); // 3rd delivery → attempts 2

  let attempts = -1;
  await new SqsConsumer(sqs, URL, { "urn:babel:orders:created": (e) => { attempts = e.attempts; } }).poll();
  assert.equal(attempts, 2);
});

test("consumer never lowers a runtime-incremented attempts", async () => {
  const sqs = fakeSqs();
  const env = EnvelopeCodec.make("urn:babel:orders:created", { x: 1 }, { queue: "orders" });
  env.attempts = 5;
  sqs.seed(URL, EnvelopeCodec.encode(env), 1);

  let attempts = -1;
  await new SqsConsumer(sqs, URL, { "urn:babel:orders:created": (e) => { attempts = e.attempts; } }).poll();
  assert.equal(attempts, 5);
});

test("a throwing handler releases the message (no delete) and reports onError", async () => {
  const sqs = fakeSqs();
  await new SqsPublisher(sqs, URL).publish("urn:babel:orders:created", { x: 1 });
  let captured: unknown = null;
  await new SqsConsumer(
    sqs,
    URL,
    { "urn:babel:orders:created": () => { throw new Error("boom"); } },
    { onError: (e) => { captured = e; } },
  ).poll();
  assert.ok(captured instanceof Error);
  assert.equal(sqs.deleted.length, 0);
  assert.deepEqual(sqs.visibility.map((v) => v.VisibilityTimeout), [0]); // released, visible now
});

test("a non-conformant envelope reports onError and is not deleted", async () => {
  const sqs = fakeSqs();
  sqs.seed(URL, JSON.stringify({ not: "an envelope" }), 1);
  let captured: unknown = null;
  await new SqsConsumer(sqs, URL, {}, { onError: (e) => { captured = e; } }).poll();
  assert.ok(captured instanceof Error);
  assert.equal(sqs.deleted.length, 0);
});

test("an unmapped URN calls onUnknownUrn (then deletes) or reports onError", async () => {
  const env = EnvelopeCodec.make("urn:babel:orders:created", { x: 1 }, { queue: "orders" });

  const sqs1 = fakeSqs();
  sqs1.seed(URL, EnvelopeCodec.encode(env), 1);
  let unknownUrn = "";
  await new SqsConsumer(sqs1, URL, {}, {
    onUnknownUrn: (e) => { unknownUrn = EnvelopeCodec.urn(e); },
  }).poll();
  assert.equal(unknownUrn, "urn:babel:orders:created");
  assert.equal(sqs1.deleted.length, 1);

  const sqs2 = fakeSqs();
  sqs2.seed(URL, EnvelopeCodec.encode(env), 1);
  let captured: unknown = null;
  await new SqsConsumer(sqs2, URL, {}, { onError: (e) => { captured = e; } }).poll();
  assert.ok(captured instanceof Error);
  assert.equal(sqs2.deleted.length, 0);
});

test("poll passes the contract receive options", async () => {
  const sqs = fakeSqs();
  await new SqsConsumer(sqs, URL, {}, { waitTimeSeconds: 5, visibilityTimeout: 45, maxMessages: 3 }).poll();
  const r = sqs.lastReceive();
  assert.equal(r?.WaitTimeSeconds, 5);
  assert.equal(r?.VisibilityTimeout, 45);
  assert.equal(r?.MaxNumberOfMessages, 3);
  assert.deepEqual(r?.MessageAttributeNames, ["All"]);
  assert.deepEqual(r?.AttributeNames, ["ApproximateReceiveCount"]);
});

test("run stops when the AbortSignal is aborted", async () => {
  const sqs = fakeSqs();
  const controller = new AbortController();
  controller.abort();
  await new SqsConsumer(sqs, URL, {}).run(controller.signal); // returns immediately
  assert.equal(sqs.lastReceive(), undefined); // never polled
});

test("errors from the client propagate", async () => {
  const sqs = fakeSqs(new Error("aws down"));
  await assert.rejects(() => new SqsPublisher(sqs, URL).publish("urn:x:y", {}), /aws down/);
  await assert.rejects(() => new SqsConsumer(sqs, URL, {}).poll(), /aws down/);
});

// --- Release via ChangeMessageVisibility (contract §3.5) ------------------------

const DLQ = `${URL}.dlq`;
const unknownEnv = () => EnvelopeCodec.make("urn:babel:orders:created", { x: 1 }, { queue: "orders" });

test("a failing handler is released with ChangeMessageVisibility(backoff), never deleted", async () => {
  const sqs = fakeSqs();
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 3); // attempts reconciled to 2
  const seen: number[] = [];
  let reported: unknown = null;
  await new SqsConsumer(sqs, URL, {
    "urn:babel:orders:created": () => { throw new Error("boom"); },
  }, {
    releaseDelay: (attempts) => { seen.push(attempts); return 2 ** attempts * 5; },
    onError: (e) => { reported = e; },
  }).poll();
  assert.deepEqual(seen, [2]);
  assert.deepEqual(sqs.visibility, [{ QueueUrl: URL, ReceiptHandle: "seed-1", VisibilityTimeout: 20 }]);
  assert.equal(sqs.deleted.length, 0);
  assert.ok(reported instanceof Error);
});

test("releaseDelay is clamped to the SQS 0…43200 range and accepts a fixed number", async () => {
  const sqs = fakeSqs();
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  const failing = { "urn:babel:orders:created": () => { throw new Error("boom"); } };
  await new SqsConsumer(sqs, URL, failing, { releaseDelay: 99_999, maxMessages: 1 }).poll();
  await new SqsConsumer(sqs, URL, failing, { releaseDelay: -3, maxMessages: 1 }).poll();
  assert.deepEqual(sqs.visibility.map((v) => v.VisibilityTimeout), [43_200, 0]);
});

test("without releaseDelay a failing handler is released immediately (VisibilityTimeout 0)", async () => {
  const sqs = fakeSqs();
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  await new SqsConsumer(sqs, URL, {
    "urn:babel:orders:created": () => { throw new Error("boom"); },
  }).poll();
  assert.deepEqual(sqs.visibility, [{ QueueUrl: URL, ReceiptHandle: "seed-1", VisibilityTimeout: 0 }]);
  assert.equal(sqs.deleted.length, 0);
});

test("a client without changeMessageVisibility degrades the default release to visibility expiry", async () => {
  const fake = fakeSqs();
  fake.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  const legacy: SqsApi = { ...fake };
  delete legacy.changeMessageVisibility;
  let reported = 0;
  await new SqsConsumer(legacy, URL, {
    "urn:babel:orders:created": () => { throw new Error("boom"); },
  }, { onError: () => { reported += 1; } }).poll();
  assert.equal(reported, 1);
  assert.equal(fake.visibility.length, 0);
  assert.equal(fake.deleted.length, 0);
});

test("a failing release is reported to onError and the batch keeps going", async () => {
  const sqs = fakeSqs();
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  sqs.changeMessageVisibility = async () => { throw new Error("MessageNotInflight"); };
  const errors: unknown[] = [];
  let calls = 0;
  const consumer = new SqsConsumer(sqs, URL, {
    "urn:babel:orders:created": () => { calls += 1; throw new Error("boom"); },
  }, { onError: (e) => { errors.push(e); } });
  assert.equal(await consumer.poll(), 2);
  assert.equal(calls, 2); // the second message is still handled
  assert.deepEqual(errors.map((e) => (e as Error).message), ["boom", "MessageNotInflight", "boom", "MessageNotInflight"]);
  assert.equal(sqs.deleted.length, 0);
});

test("a throwing releaseDelay function is reported, never rejects the poll", async () => {
  const sqs = fakeSqs();
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  const errors: unknown[] = [];
  await new SqsConsumer(sqs, URL, {
    "urn:babel:orders:created": () => { throw new Error("boom"); },
  }, {
    releaseDelay: () => { throw new Error("bad backoff"); },
    onError: (e) => { errors.push(e); },
  }).poll();
  assert.deepEqual(errors.map((e) => (e as Error).message), ["boom", "bad backoff"]);
  assert.equal(sqs.visibility.length, 0);
});

test("an unknown-URN release failure is reported and the message left", async () => {
  const sqs = fakeSqs();
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  sqs.changeMessageVisibility = async () => { throw new Error("AccessDenied"); };
  const errors: unknown[] = [];
  await new SqsConsumer(sqs, URL, {}, { unknownUrn: "release", onError: (e) => { errors.push(e); } }).poll();
  assert.deepEqual(errors.map((e) => (e as Error).message), ["AccessDenied"]);
  assert.equal(sqs.deleted.length, 0);
});

test("unknownUrn=release uses ChangeMessageVisibility with unknownUrnReleaseDelay (default 0)", async () => {
  const sqs = fakeSqs();
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  let notified = 0;
  await new SqsConsumer(sqs, URL, {}, {
    unknownUrn: "release",
    unknownUrnReleaseDelay: 30,
    onUnknownUrn: () => { notified += 1; },
    maxMessages: 1,
  }).poll();
  await new SqsConsumer(sqs, URL, {}, { unknownUrn: "release", maxMessages: 1 }).poll();
  assert.deepEqual(sqs.visibility, [
    { QueueUrl: URL, ReceiptHandle: "seed-1", VisibilityTimeout: 30 },
    { QueueUrl: URL, ReceiptHandle: "seed-2", VisibilityTimeout: 0 },
  ]);
  assert.equal(notified, 1); // the hook is a notification; the strategy decides
  assert.equal(sqs.deleted.length, 0);
});

test("unknownUrn=delete deletes; unknownUrn=fail reports and leaves the message", async () => {
  const sqs = fakeSqs();
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  await new SqsConsumer(sqs, URL, {}, { unknownUrn: "delete", maxMessages: 1 }).poll();
  let captured: unknown = null;
  await new SqsConsumer(sqs, URL, {}, {
    unknownUrn: "fail",
    onError: (e) => { captured = e; },
    onUnknownUrn: () => {},
    maxMessages: 1,
  }).poll();
  assert.deepEqual(sqs.deleted, ["seed-1"]);
  assert.ok(captured instanceof Error);
  assert.equal(sqs.visibility.length, 0);
});

test("unknownUrn=dead_letter sends the annotated envelope to the DLQ then deletes; degrades to delete", async () => {
  const sqs = fakeSqs();
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  await new SqsConsumer(sqs, URL, {}, { unknownUrn: "dead_letter", deadLetterQueueUrl: DLQ, maxMessages: 1 }).poll();
  assert.equal(sqs.sent.length, 1);
  assert.equal(sqs.sent[0]?.QueueUrl, DLQ);
  const body = JSON.parse(sqs.sent[0]?.MessageBody ?? "{}");
  assert.equal(body.dead_letter.reason, "unknown_urn");
  assert.equal(body.dead_letter.original_queue, "orders");
  assert.equal(sqs.sent[0]?.MessageAttributes?.["bq-job"]?.StringValue, "urn:babel:orders:created");
  assert.deepEqual(sqs.deleted, ["seed-1"]);

  await new SqsConsumer(sqs, URL, {}, { unknownUrn: "dead_letter", maxMessages: 1, onWarn: () => undefined }).poll(); // no DLQ
  assert.equal(sqs.sent.length, 1);
  assert.deepEqual(sqs.deleted, ["seed-1", "seed-2"]);
});

// --- ADR-0044: the dead_letter strategy with no DLQ is a logged terminal drop --------------------------------

function dropFields(message: string): Record<string, string> {
  return Object.fromEntries([...message.matchAll(/(\w+)=(\S*)/g)].map((m) => [m[1]!, m[2]!]));
}

test("unknownUrn=dead_letter with no DLQ deletes, writes nothing and logs one reason=dead_letter_disabled warning", async () => {
  const sqs = fakeSqs();
  const env = unknownEnv();
  sqs.seed(URL, EnvelopeCodec.encode(env), 3);
  const warnings: string[] = [];
  await new SqsConsumer(sqs, URL, {}, { unknownUrn: "dead_letter", onWarn: (m) => warnings.push(m) }).poll();
  assert.equal(sqs.sent.length, 0);
  assert.deepEqual(sqs.deleted, ["seed-1"]);
  assert.equal(warnings.length, 1);
  assert.deepEqual(dropFields(warnings[0]!), {
    reason: "dead_letter_disabled",
    meta_id: env.meta.id,
    trace_id: env.trace_id,
    queue: "orders",
    attempts: "2",
  });
});

test("no terminal-drop warning when a DLQ is set, for delete, for fail/release, or for a poison or exhausted message", async () => {
  const warnings: string[] = [];
  const onWarn = (m: string): void => void warnings.push(m);
  const withDlq = fakeSqs();
  withDlq.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  await new SqsConsumer(withDlq, URL, {}, { unknownUrn: "dead_letter", deadLetterQueueUrl: DLQ, onWarn }).poll();
  for (const unknownUrn of ["delete", "fail", "release"]) {
    const sqs = fakeSqs();
    sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
    await new SqsConsumer(sqs, URL, {}, { unknownUrn, onWarn, onError: () => undefined }).poll();
  }
  const poison = fakeSqs();
  poison.seed(URL, "not-json", 1);
  await new SqsConsumer(poison, URL, {}, { onWarn, onError: () => undefined }).poll();
  assert.deepEqual(warnings, []);
});

test("a failed dead-letter send is reported and the message is NOT deleted", async () => {
  const sqs = fakeSqs();
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  sqs.sendMessage = async () => { throw new Error("dlq down"); };
  const errors: unknown[] = [];
  await new SqsConsumer(sqs, URL, {}, {
    unknownUrn: "dead_letter",
    deadLetterQueueUrl: DLQ,
    onError: (e) => { errors.push(e); },
  }).poll();
  assert.deepEqual(errors.map((e) => (e as Error).message), ["dlq down"]);
  assert.equal(sqs.deleted.length, 0); // left for visibility-timeout redelivery
});

test("a FIFO DLQ send carries MessageGroupId and MessageDeduplicationId", async () => {
  const sqs = fakeSqs();
  const env = unknownEnv();
  sqs.seed(URL, EnvelopeCodec.encode(env), 1);
  const fifoDlq = `${URL}.dlq.fifo`;
  await new SqsConsumer(sqs, URL, {}, { unknownUrn: "dead_letter", deadLetterQueueUrl: fifoDlq }).poll();
  assert.equal(sqs.sent[0]?.QueueUrl, fifoDlq);
  assert.equal(sqs.sent[0]?.MessageGroupId, "orders");
  assert.equal(sqs.sent[0]?.MessageDeduplicationId, env.meta.id);
  assert.deepEqual(sqs.deleted, ["seed-1"]);
});

test("a standard DLQ send carries no FIFO fields", async () => {
  const sqs = fakeSqs();
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  await new SqsConsumer(sqs, URL, {}, { unknownUrn: "dead_letter", deadLetterQueueUrl: DLQ }).poll();
  assert.equal(sqs.sent[0]?.MessageGroupId, undefined);
  assert.equal(sqs.sent[0]?.MessageDeduplicationId, undefined);
});

test("release options require a client with changeMessageVisibility; bad strategies are rejected", () => {
  const legacy: SqsApi = { ...fakeSqs() };
  delete legacy.changeMessageVisibility;
  assert.throws(() => new SqsConsumer(legacy, URL, {}, { releaseDelay: 5 }), /changeMessageVisibility/);
  assert.throws(() => new SqsConsumer(legacy, URL, {}, { unknownUrn: "release" }), /changeMessageVisibility/);
  assert.doesNotThrow(() => new SqsConsumer(legacy, URL, {}, { unknownUrn: "delete" }));
  assert.throws(() => new SqsConsumer(fakeSqs(), URL, {}, { unknownUrn: "nope" }), /nope/);
});

// --- Delete failures after successful processing ----------------------------------

test("a failed delete after a successful handler is reported as SqsDeleteError and NOT released", async () => {
  const sqs = fakeSqs();
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  const throttled = new Error("ThrottlingException");
  sqs.deleteMessage = async () => { throw throttled; };
  let calls = 0;
  const errors: unknown[] = [];
  const count = await new SqsConsumer(sqs, URL, {
    "urn:babel:orders:created": () => { calls += 1; },
  }, { releaseDelay: 30, onError: (e) => { errors.push(e); } }).poll();
  assert.equal(count, 2); // the batch kept going
  assert.equal(calls, 2); // each handler ran exactly once
  assert.equal(sqs.visibility.length, 0); // never released — waits for visibility expiry
  assert.equal(errors.length, 2);
  for (const e of errors) {
    assert.ok(e instanceof SqsDeleteError);
    assert.equal((e as SqsDeleteError).cause, throttled);
  }
});

test("a failed delete under the default (0 s) release is still not released", async () => {
  const sqs = fakeSqs();
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  sqs.deleteMessage = async () => { throw new Error("AccessDenied"); };
  const errors: unknown[] = [];
  await new SqsConsumer(sqs, URL, { "urn:babel:orders:created": () => {} }, {
    onError: (e) => { errors.push(e); },
  }).poll();
  assert.equal(sqs.visibility.length, 0);
  assert.equal(errors.length, 1);
  assert.ok(errors[0] instanceof SqsDeleteError);
});

test("a handler failure is not wrapped as SqsDeleteError", async () => {
  const sqs = fakeSqs();
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  const errors: unknown[] = [];
  await new SqsConsumer(sqs, URL, {
    "urn:babel:orders:created": () => { throw new Error("boom"); },
  }, { onError: (e) => { errors.push(e); } }).poll();
  assert.equal(errors.length, 1);
  assert.ok(!(errors[0] instanceof SqsDeleteError));
  assert.deepEqual(sqs.visibility.map((v) => v.VisibilityTimeout), [0]);
});

test("unknownUrn=delete: a failed delete is reported as SqsDeleteError and never stops the loop", async () => {
  const sqs = fakeSqs();
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  sqs.deleteMessage = async () => { throw new Error("ThrottlingException"); };
  const errors: unknown[] = [];
  await new SqsConsumer(sqs, URL, {}, { unknownUrn: "delete", onError: (e) => { errors.push(e); } }).poll();
  assert.equal(errors.length, 1);
  assert.ok(errors[0] instanceof SqsDeleteError);
  assert.equal(sqs.visibility.length, 0);
});

test("unknownUrn=dead_letter: a delete failing after the DLQ send is reported as SqsDeleteError", async () => {
  const sqs = fakeSqs();
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  sqs.deleteMessage = async () => { throw new Error("ThrottlingException"); };
  const errors: unknown[] = [];
  await new SqsConsumer(sqs, URL, {}, {
    unknownUrn: "dead_letter",
    deadLetterQueueUrl: DLQ,
    onError: (e) => { errors.push(e); },
  }).poll();
  assert.equal(sqs.sent.length, 1);
  assert.equal(errors.length, 1);
  assert.ok(errors[0] instanceof SqsDeleteError);
});

test("a throwing onUnknownUrn under a strategy is reported and the strategy still applies", async () => {
  const sqs = fakeSqs();
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  const errors: unknown[] = [];
  await new SqsConsumer(sqs, URL, {}, {
    unknownUrn: "delete",
    onUnknownUrn: () => { throw new Error("metrics down"); },
    onError: (e) => { errors.push(e); },
  }).poll();
  assert.deepEqual(errors.map((e) => (e as Error).message), ["metrics down"]);
  assert.deepEqual(sqs.deleted, ["seed-1"]);
});

// --- §3.7 schema-version gate (decided before the body is decoded) -------------------------------

function gateApi(message: SqsMessage) {
  const deleted: string[] = [];
  const visibility: ChangeMessageVisibilityInput[] = [];
  const api: SqsApi = {
    async sendMessage() { return {}; },
    async receiveMessage() { return { Messages: [message] }; },
    async deleteMessage(input) { deleted.push(input.ReceiptHandle); return {}; },
    async changeMessageVisibility(input) { visibility.push(input); return {}; },
  };
  return { api, deleted, visibility };
}

function gateMessage(body: string, version?: string): SqsMessage {
  return {
    Body: body,
    ReceiptHandle: "rh-gate",
    MessageAttributes: version === undefined ? undefined : { "bq-schema-version": { DataType: "String", StringValue: version } },
    Attributes: { ApproximateReceiveCount: "1" },
  };
}

test("gate: a missing or blank bq-schema-version decodes and runs the handler", async () => {
  const body = EnvelopeCodec.encode(EnvelopeCodec.make("urn:babel:orders:created", { x: 1 }));
  for (const version of [undefined, "", " \t", "\n\u000b\f\r"]) {
    const { api, deleted } = gateApi(gateMessage(body, version));
    let calls = 0;
    await new SqsConsumer(api, URL, { "urn:babel:orders:created": () => { calls += 1; } }).poll();
    assert.equal(calls, 1, JSON.stringify(version));
    assert.equal(deleted.length, 1, JSON.stringify(version));
  }
});

test("gate: bq-schema-version \"1\" runs the handler", async () => {
  const body = EnvelopeCodec.encode(EnvelopeCodec.make("urn:babel:orders:created", { x: 1 }));
  const { api, deleted } = gateApi(gateMessage(body, "1"));
  let calls = 0;
  await new SqsConsumer(api, URL, { "urn:babel:orders:created": () => { calls += 1; } }).poll();
  assert.equal(calls, 1);
  assert.equal(deleted.length, 1);
});

test("gate: an unsupported bq-schema-version is rejected undecoded, reported and NOT deleted", async () => {
  const body = EnvelopeCodec.encode(EnvelopeCodec.make("urn:babel:orders:created", { x: 1 }));
  for (const version of ["2", "x"]) {
    const { api, deleted, visibility } = gateApi(gateMessage(body, version));
    let calls = 0;
    let captured: unknown = null;
    let seenEnvelope: unknown = null;
    await new SqsConsumer(
      api,
      URL,
      { "urn:babel:orders:created": () => { calls += 1; } },
      { onError: (e, env) => { captured = e; seenEnvelope = env; } },
    ).poll();
    assert.equal(calls, 0, version);
    assert.ok(captured instanceof Error, version);
    assert.match((captured as Error).message, new RegExp(`unsupported bq-schema-version "${version}"`));
    assert.deepEqual(seenEnvelope, {}, version);
    assert.equal(deleted.length, 0, version);
    assert.equal(visibility.length, 0, version);
  }
});

test("gate: the version is decided before decode - an undecodable body with version 2 reports the gate error, not a decode error", async () => {
  const { api } = gateApi(gateMessage("{not json", "2"));
  let captured: unknown = null;
  await new SqsConsumer(api, URL, {}, { onError: (e) => { captured = e; } }).poll();
  assert.match((captured as Error).message, /unsupported bq-schema-version "2"/);
});

// --- ADR-0037: version gate and poison settle (DLQ on = BabelQueue DLQ, off = native) ---------------------

const DLQ_URL = "https://sqs.eu-central-1.amazonaws.com/123456789012/orders.dlq";
const GATE_BODY = '{\n  "job": "urn:babel:orders:created",\n  "data": { "big": 12345678901234567890, "ratio": 1.50 },\n  "meta": {"schema_version": 2}\n}\n';

/** A client that records the order of sends and deletes; `sendFails` makes the DLQ write reject. */
function settleApi(message: SqsMessage, sendFails = false) {
  const events: string[] = [];
  const sent: SendMessageInput[] = [];
  const visibility: ChangeMessageVisibilityInput[] = [];
  const api: SqsApi = {
    async sendMessage(input) {
      if (sendFails) throw new Error("dlq down");
      events.push("send");
      sent.push(input);
      return {};
    },
    async receiveMessage() { return { Messages: [message] }; },
    async deleteMessage() { events.push("delete"); return {}; },
    async changeMessageVisibility(input) { visibility.push(input); return {}; },
  };
  return { api, events, sent, visibility };
}

test("gate: with a DLQ the raw body goes to <queue>.dlq byte for byte and is deleted only after the send", async () => {
  const { api, events, sent, visibility } = settleApi(gateMessage(GATE_BODY, "2"));
  let handled = 0;
  await new SqsConsumer(api, URL, { "urn:babel:orders:created": () => { handled += 1; } }, { deadLetterQueueUrl: DLQ_URL, onError: () => undefined }).poll();
  assert.equal(handled, 0);
  assert.deepEqual(events, ["send", "delete"]);
  assert.equal(sent[0]!.QueueUrl, DLQ_URL);
  assert.equal(sent[0]!.MessageBody, GATE_BODY);
  assert.ok(!sent[0]!.MessageBody.includes("dead_letter"));
  assert.equal(visibility.length, 0);
});

test("gate: a failed DLQ write leaves the message undeleted and unreleased, and reports the failure", async () => {
  const { api, events, visibility } = settleApi(gateMessage(GATE_BODY, "2"), true);
  const errors: unknown[] = [];
  await new SqsConsumer(api, URL, {}, { deadLetterQueueUrl: DLQ_URL, onError: (e) => void errors.push(e) }).poll();
  assert.deepEqual(events, []);
  assert.equal(visibility.length, 0);
  assert.equal(errors.length, 2); // the gate error, then the failed write
  assert.match((errors[1] as Error).message, /dlq down/);
});

test("gate: unknownUrn=delete deletes without a record; release and fail behave as fail", async () => {
  const deleted = settleApi(gateMessage(GATE_BODY, "2"));
  await new SqsConsumer(deleted.api, URL, {}, { unknownUrn: "delete", deadLetterQueueUrl: DLQ_URL, onError: () => undefined }).poll();
  assert.deepEqual(deleted.events, ["delete"]);
  assert.equal(deleted.sent.length, 0);

  for (const unknownUrn of ["fail", "release", "dead_letter"]) {
    const run = settleApi(gateMessage(GATE_BODY, "2"));
    await new SqsConsumer(run.api, URL, {}, { unknownUrn, deadLetterQueueUrl: DLQ_URL, onError: () => undefined }).poll();
    assert.deepEqual(run.events, ["send", "delete"], unknownUrn);
    assert.equal(run.visibility.length, 0, "a version-gated delivery is never released");
  }

  const native = settleApi(gateMessage(GATE_BODY, "2"));
  await new SqsConsumer(native.api, URL, {}, { unknownUrn: "dead_letter", onError: () => undefined }).poll();
  assert.deepEqual(native.events, [], "the dead_letter strategy without a DLQ URL is native");
});

test("gate: a hook-only consumer (onUnknownUrn, no unknownUrn) settles a version-gated delivery as fail, never as delete", async () => {
  // Without a strategy the hook alone implies `delete` for an unknown URN; the version gate must not read that.
  let hook = 0;
  const on = settleApi(gateMessage(GATE_BODY, "2"));
  await new SqsConsumer(on.api, URL, {}, { onUnknownUrn: () => { hook += 1; }, deadLetterQueueUrl: DLQ_URL, onError: () => undefined }).poll();
  assert.deepEqual(on.events, ["send", "delete"], "DLQ on: dlq_raw (the raw record, then delete)");
  assert.equal(on.sent[0]!.MessageBody, GATE_BODY);

  const off = settleApi(gateMessage(GATE_BODY, "2"));
  await new SqsConsumer(off.api, URL, {}, { onUnknownUrn: () => { hook += 1; }, onError: () => undefined }).poll();
  assert.deepEqual(off.events, [], "DLQ off: native (no DeleteMessage, nothing sent)");
  assert.equal(off.visibility.length, 0);
  assert.equal(hook, 0, "the hook is for an unknown URN only");
});

test("gate: a FIFO DLQ record carries the source queue as group and a dedup id", async () => {
  const message = gateMessage(GATE_BODY, "2");
  message.MessageId = "src-msg-1";
  const { api, sent } = settleApi(message);
  await new SqsConsumer(api, URL, {}, { deadLetterQueueUrl: `${DLQ_URL}.fifo`, onError: () => undefined }).poll();
  assert.equal(sent[0]!.MessageGroupId, "orders");
  assert.equal(sent[0]!.MessageDeduplicationId, "src-msg-1");
});

function poisonMessage(body: string, receiveCount = "3"): SqsMessage {
  return { Body: body, ReceiptHandle: "rh-poison", Attributes: { ApproximateReceiveCount: receiveCount } };
}

test("poison: with a DLQ the ADR-0035 record is sent and the message deleted only after the send", async () => {
  const original = '{"job": 5, "big": 12345678901234567890}';
  const { api, events, sent } = settleApi(poisonMessage(original));
  await new SqsConsumer(api, URL, {}, { deadLetterQueueUrl: DLQ_URL, onError: () => undefined }).poll();
  assert.deepEqual(events, ["send", "delete"]);
  const record = sent[0]!.MessageBody;
  assert.ok(record.startsWith(original.slice(0, -1) + ',"dead_letter":'), record);
  const deadLetter = (JSON.parse(record) as { dead_letter: Record<string, unknown> }).dead_letter;
  assert.equal(deadLetter["reason"], "poison");
  assert.equal(deadLetter["original_queue"], "orders");
  assert.equal(deadLetter["attempts"], 2);

  const wrapped = settleApi(poisonMessage("not-json"));
  await new SqsConsumer(wrapped.api, URL, {}, { deadLetterQueueUrl: DLQ_URL, onError: () => undefined }).poll();
  const wrapper = JSON.parse(wrapped.sent[0]!.MessageBody) as { raw: string; dead_letter: { reason: string } };
  assert.equal(wrapper.raw, "not-json");
  assert.equal(wrapper.dead_letter.reason, "poison");
});

test("poison: a failed DLQ write leaves it undeleted (native redrive is the fallback)", async () => {
  const { api, events } = settleApi(poisonMessage("not-json"), true);
  const errors: unknown[] = [];
  await new SqsConsumer(api, URL, {}, { deadLetterQueueUrl: DLQ_URL, onError: (e) => void errors.push(e) }).poll();
  assert.deepEqual(events, []);
  assert.equal(errors.length, 2);
});

test("poison: without a DLQ it is native (not deleted, not sent); unknownUrn=delete drops it; a hook changes nothing", async () => {
  const native = settleApi(poisonMessage("not-json"));
  await new SqsConsumer(native.api, URL, {}, { onUnknownUrn: () => undefined, onError: () => undefined }).poll();
  assert.deepEqual(native.events, []);
  assert.equal(native.visibility.length, 0);

  const dropped = settleApi(poisonMessage("not-json"));
  await new SqsConsumer(dropped.api, URL, {}, { unknownUrn: "delete", deadLetterQueueUrl: DLQ_URL, onError: () => undefined }).poll();
  assert.deepEqual(dropped.events, ["delete"]);
});

test("poison: a hook-only consumer (onUnknownUrn, no unknownUrn) never drops it - the hook's implied delete does not apply", async () => {
  let hook = 0;
  const withDlq = settleApi(poisonMessage("not-json"));
  await new SqsConsumer(withDlq.api, URL, {}, { onUnknownUrn: () => { hook += 1; }, deadLetterQueueUrl: DLQ_URL, onError: () => undefined }).poll();
  assert.deepEqual(withDlq.events, ["send", "delete"], "DLQ on: the ADR-0035 record is written, then deleted");
  assert.equal((JSON.parse(withDlq.sent[0]!.MessageBody) as { dead_letter: { reason: string } }).dead_letter.reason, "poison");

  const noDlq = settleApi(poisonMessage("not-json"));
  await new SqsConsumer(noDlq.api, URL, {}, { onUnknownUrn: () => { hook += 1; }, onError: () => undefined }).poll();
  assert.deepEqual(noDlq.events, [], "DLQ off: native, not deleted");
  assert.equal(hook, 0, "the hook is for an unknown URN only");
});

// --- A9 retry backoff (retryBackoff* options; releaseDelay stays as an alias) ---------------

const failingHandlers = { "urn:babel:orders:created": () => { throw new Error("boom"); } };

async function failedVisibility(receiveCount: number, options: ConstructorParameters<typeof SqsConsumer>[3]): Promise<number> {
  const sqs = fakeSqs();
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), receiveCount);
  await new SqsConsumer(sqs, URL, failingHandlers, options).poll();
  assert.equal(sqs.visibility.length, 1);
  assert.equal(sqs.deleted.length, 0);
  return sqs.visibility[0]!.VisibilityTimeout;
}

test("retryBackoff* computes d(n) = min(max, base * multiplier^(n-1)) with n = attempts + 1", async () => {
  const opts = { retryBackoff: 5, retryBackoffMultiplier: 2, retryBackoffMax: 30 };
  // receive counts 1, 2, 3, 4 reconcile to attempts 0, 1, 2, 3 -> n 1, 2, 3, 4 -> 5, 10, 20, 30 (capped)
  assert.equal(await failedVisibility(1, opts), 5);
  assert.equal(await failedVisibility(2, opts), 10);
  assert.equal(await failedVisibility(3, opts), 20);
  assert.equal(await failedVisibility(4, opts), 30);
});

test("retryBackoff* with a base only is a constant delay; retryBackoffMax 0 means uncapped", async () => {
  assert.equal(await failedVisibility(5, { retryBackoff: 7 }), 7);
  assert.equal(await failedVisibility(4, { retryBackoff: 1, retryBackoffMultiplier: 10, retryBackoffMax: 0 }), 1000);
});

test("retryBackoff* is still clamped to the SQS 12 h visibility ceiling", async () => {
  assert.equal(await failedVisibility(3, { retryBackoff: 40_000, retryBackoffMultiplier: 2 }), 43_200);
});

test("retryJitter full stays within [0, d(n)]", async () => {
  for (let i = 0; i < 20; i += 1) {
    const seconds = await failedVisibility(3, { retryBackoff: 10, retryBackoffMultiplier: 2, retryJitter: "full" });
    assert.ok(seconds >= 0 && seconds <= 40, `jittered delay ${seconds} outside [0, 40]`);
  }
});

test("releaseDelay stays an alias and wins over retryBackoff*", async () => {
  assert.equal(await failedVisibility(2, { releaseDelay: 9, retryBackoff: 100 }), 9);
  assert.equal(await failedVisibility(2, { releaseDelay: (attempts) => attempts + 40, retryBackoff: 100 }), 41);
});

test("an invalid A9 parameter is rejected at construction", () => {
  const sqs = fakeSqs();
  assert.throws(() => new SqsConsumer(sqs, URL, {}, { retryBackoff: -1 }), /retryBackoff/);
  assert.throws(() => new SqsConsumer(sqs, URL, {}, { retryBackoffMultiplier: Number.NaN }), /retryBackoffMultiplier/);
  assert.throws(() => new SqsConsumer(sqs, URL, {}, { retryJitter: "half" as never }), /retryJitter/);
});

test("retryBackoff* needs a client with changeMessageVisibility, like releaseDelay", () => {
  const { changeMessageVisibility: _drop, ...legacy } = fakeSqs();
  void _drop;
  assert.throws(() => new SqsConsumer(legacy as SqsApi, URL, {}, { retryBackoff: 5 }), /changeMessageVisibility/);
});

// --- dead-letter observer (ADR-0039 section 5.1) -------------------------------------------------

function recorder(): { events: DeadLetterEvent[]; observer: DeadLetterObserver } {
  const events: DeadLetterEvent[] = [];
  return { events, observer: (event) => { events.push(event); } };
}

const settleTicks = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));
const unknownMessage = (): SqsMessage => ({
  Body: EnvelopeCodec.encode(unknownEnv()),
  ReceiptHandle: "rh-unknown",
  Attributes: { ApproximateReceiveCount: "1" },
});

test("observer: unknown_urn dead-letter is reported once after the send", async () => {
  const { api, events } = settleApi(unknownMessage());
  const seen = recorder();
  await new SqsConsumer(api, URL, {}, { unknownUrn: "dead_letter", deadLetterQueueUrl: DLQ_URL, deadLetterObserver: seen.observer }).poll();
  assert.deepEqual(events, ["send", "delete"]);
  assert.deepEqual(seen.events, [{ queue: "orders", deadLetterQueue: "orders.dlq", reason: "unknown_urn" }]);
});

test("observer: a version-gated raw body is reported once with an empty reason", async () => {
  const { api } = settleApi(gateMessage(GATE_BODY, "2"));
  const seen = recorder();
  await new SqsConsumer(api, URL, {}, { deadLetterQueueUrl: DLQ_URL, onError: () => undefined, deadLetterObserver: seen.observer }).poll();
  assert.deepEqual(seen.events, [{ queue: "orders", deadLetterQueue: "orders.dlq", reason: "" }]);
});

test("observer: a poison body is reported once with reason poison", async () => {
  const { api } = settleApi(poisonMessage("not-json"));
  const seen = recorder();
  await new SqsConsumer(api, URL, {}, { deadLetterQueueUrl: DLQ_URL, onError: () => undefined, deadLetterObserver: seen.observer }).poll();
  assert.deepEqual(seen.events, [{ queue: "orders", deadLetterQueue: "orders.dlq", reason: "poison" }]);
});

test("observer: a failed DLQ write is not reported", async () => {
  const seen = recorder();
  for (const message of [gateMessage(GATE_BODY, "2"), poisonMessage("not-json"), unknownMessage()]) {
    const { api } = settleApi(message, true);
    await new SqsConsumer(api, URL, {}, { unknownUrn: "dead_letter", deadLetterQueueUrl: DLQ_URL, onError: () => undefined, deadLetterObserver: seen.observer }).poll();
  }
  assert.deepEqual(seen.events, []);
});

test("observer: not called without a DLQ URL (native RedrivePolicy), on delete, release, success", async () => {
  const seen = recorder();
  const options = { onError: () => undefined, deadLetterObserver: seen.observer };
  await new SqsConsumer(settleApi(gateMessage(GATE_BODY, "2")).api, URL, {}, options).poll();
  await new SqsConsumer(settleApi(poisonMessage("not-json")).api, URL, {}, options).poll();
  await new SqsConsumer(settleApi(unknownMessage()).api, URL, {}, { ...options, unknownUrn: "dead_letter" }).poll(); // degrades to delete
  await new SqsConsumer(settleApi(gateMessage(GATE_BODY, "2")).api, URL, {}, { ...options, unknownUrn: "delete", deadLetterQueueUrl: DLQ_URL }).poll();
  await new SqsConsumer(settleApi(unknownMessage()).api, URL, {}, { ...options, unknownUrn: "release", deadLetterQueueUrl: DLQ_URL }).poll();
  await new SqsConsumer(settleApi(unknownMessage()).api, URL, { "urn:babel:orders:created": () => undefined }, { ...options, deadLetterQueueUrl: DLQ_URL }).poll();
  await new SqsConsumer(settleApi(unknownMessage()).api, URL, failingHandlers, { ...options, releaseDelay: 0, deadLetterQueueUrl: DLQ_URL }).poll();
  assert.deepEqual(seen.events, []);
});

test("observer: a throwing observer does not change the settle outcome", async (t) => {
  const warn = t.mock.method(console, "warn", () => {});
  const { api, events } = settleApi(poisonMessage("not-json"));
  await new SqsConsumer(api, URL, {}, {
    deadLetterQueueUrl: DLQ_URL,
    onError: () => undefined,
    deadLetterObserver: () => { throw new Error("observer boom"); },
  }).poll();
  assert.deepEqual(events, ["send", "delete"]);
  assert.equal(warn.mock.callCount(), 1);
});

test("observer: a rejecting observer does not change the settle outcome", async (t) => {
  const warn = t.mock.method(console, "warn", () => {});
  const { api, events } = settleApi(gateMessage(GATE_BODY, "2"));
  await new SqsConsumer(api, URL, {}, {
    deadLetterQueueUrl: DLQ_URL,
    onError: () => undefined,
    deadLetterObserver: () => Promise.reject(new Error("async boom")),
  }).poll();
  await settleTicks();
  assert.deepEqual(events, ["send", "delete"]);
  assert.equal(warn.mock.callCount(), 1);
});

// --- publishEnvelope / otel seam (ADR-0038 messaging.message.id == wire meta.id) ----------

test("publishEnvelope sends the given envelope unchanged: id, trace_id and extensions kept (GR-1/GR-4)", async () => {
  const built = EnvelopeCodec.make("urn:babel:orders:created", { order_id: 7 }, { queue: "orders", traceId: "trace-ext", meta: { tenant: "acme" } });
  const sqs = fakeSqs();
  const publisher = new SqsPublisher(sqs, URL);
  const id = await publisher.publishEnvelope(built);
  const wire = EnvelopeCodec.decode(sqs.sent[0]!.MessageBody) as Envelope;
  assert.deepEqual(wire, built);
  assert.equal(wire.meta.id, built.meta.id);
  assert.equal(wire.trace_id, "trace-ext");
  assert.equal(wire.meta.schema_version, 1);
  assert.equal(id, built.meta.id);
});

test("otel publish: the producer span's messaging.message.id equals the wire meta.id and traceparent rides out of band", async () => {
  const { tracer, exporter } = recordingTracer();
  const sqs = fakeSqs();
  const publisher = new SqsPublisher(sqs, URL);
  const headers: Record<string, string> = {};
  const id = await otelPublish(
    tracer,
    "urn:babel:orders:created",
    { order_id: 7 },
    (env) => publisher.publishEnvelope(env, { headers }),
    { queue: "orders", headers },
  );
  const wire = EnvelopeCodec.decode(sqs.sent[0]!.MessageBody) as Envelope;
  assert.equal(producerMessageId(exporter), wire.meta.id);
  assert.equal(id, wire.meta.id);
  assert.equal(wire.trace_id.length > 0, true);
  assert.match(headers["traceparent"] ?? "", /^00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]$/);
  assert.equal(sqs.sent[0]!.MessageAttributes!["traceparent"]?.StringValue, headers["traceparent"]);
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
  const marker = "\"x\":1";
  assert.ok(raw.includes(marker));
  return raw.replace(marker, `${marker},"note":"${BACKSLASH}ud83d${BACKSLASH}ude00${BACKSLASH}ud800"`);
}

const throwingSink = (): void => {
  throw new Error("warning sink down");
};

// The installed core (1.14) still hands such a body to the handler; core >= 1.16 turns it into poison, which is
// what these adapters rely on (they only call `EnvelopeCodec.accepts` on the decoded envelope).
for (const label of ["core 1.16 decode (mimicked)"]) {
  test(`lone surrogate: a poison record goes to the DLQ and the message is deleted, never handled (${label})`, async (t) => {
    if (label.startsWith("core 1.16")) mimicCore116Decode(t);
    const sqs = fakeSqs();
    const body = loneSurrogateBody(unknownEnv());
    sqs.seed(URL, body, 1);
    let handled = 0;
    await new SqsConsumer(sqs, URL, { "urn:babel:orders:created": () => void (handled += 1) }, { deadLetterQueueUrl: DLQ, onError: () => undefined }).poll();
    assert.equal(handled, 0);
    assert.equal(sqs.sent.length, 1);
    const record = JSON.parse(sqs.sent[0]!.MessageBody) as { raw: string; dead_letter: { reason: string } };
    assert.equal(record.raw, body);
    assert.equal(record.dead_letter.reason, "poison");
    assert.deepEqual(sqs.deleted, ["seed-1"]);
  });
}

test("a throwing onWarn does not skip the delete of a dropped dead_letter delivery", async () => {
  const sqs = fakeSqs();
  sqs.seed(URL, EnvelopeCodec.encode(unknownEnv()), 1);
  await new SqsConsumer(sqs, URL, {}, { unknownUrn: "dead_letter", onWarn: throwingSink, onError: () => undefined }).poll();
  assert.deepEqual(sqs.deleted, ["seed-1"]);
});
