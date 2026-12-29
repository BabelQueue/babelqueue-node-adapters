# @babelqueue/sqs

BabelQueue is an open-source, broker-agnostic message standard and SDK family that lets PHP (Laravel, Symfony), Python, Go, Node.js, Java and .NET services, plus Rust in a 0.x preview, exchange queue jobs over one strict, versioned JSON envelope on brokers you already run, such as Redis, RabbitMQ or Kafka, with no PHP `serialize()` on the wire. Documentation: [babelqueue.com](https://babelqueue.com).

Amazon SQS adapter for [BabelQueue](https://babelqueue.com) — "Polyglot Queues,
Simplified."

A canonical-envelope **publisher** and a URN-routed **consumer** over Amazon SQS, so
an SQS-based Node service speaks the same wire contract as the PHP/Laravel, Python,
Go, Java and .NET SDKs. Implements [§3 of the broker-bindings contract](https://babelqueue.com):
the canonical envelope is the message body, projected onto native SQS
`MessageAttributes`.

## Install

```bash
npm i @babelqueue/sqs @aws-sdk/client-sqs
```

`@aws-sdk/client-sqs` is an (optional) peer — you provide the SQS client.

## Use

```ts
import { SQS } from "@aws-sdk/client-sqs";
import { SqsPublisher, SqsConsumer } from "@babelqueue/sqs";

const sqs = new SQS({ region: "eu-central-1" });
const url = "https://sqs.eu-central-1.amazonaws.com/123456789012/orders";

// produce
await new SqsPublisher(sqs, url).publish("urn:babel:orders:created", { order_id: 1042 });

// consume
const consumer = new SqsConsumer(sqs, url, {
  "urn:babel:orders:created": async (env) => {
    // env.data, env.trace_id, env.attempts ...
  },
});
await consumer.run(); // long-polls until the AbortSignal you pass aborts
```

FIFO queues: `new SqsPublisher(sqs, url, { fifo: true })` (the URL must end in `.fifo`).
For LocalStack/ElasticMQ, point the `SQS` client's `endpoint` there.

## Contract mapping (§3)

| Envelope | SQS |
| :--- | :--- |
| body | `MessageBody` (byte-identical across SDKs) |
| `job` (URN) | `MessageAttributes.bq-job` |
| `trace_id` | `MessageAttributes.bq-trace-id` |
| `meta.id` | `MessageAttributes.bq-message-id` |
| `meta.schema_version` | `MessageAttributes.bq-schema-version` (Number) |
| `meta.lang` | `MessageAttributes.bq-source-lang` |
| `meta.created_at` | `MessageAttributes.bq-created-at` (Number, ms) |
| `attempts` | reconciled to `ApproximateReceiveCount − 1` on receive |
| reserve / ack | visibility timeout → `DeleteMessage` |
| release (nack) | `ChangeMessageVisibility(ReceiptHandle, VisibilityTimeout = releaseDelay)` |

Retry is **SQS-native** (contract §3.5): a throwing handler's message is never deleted;
it is released with `ChangeMessageVisibility`, so SQS redelivers it after
`releaseDelay` seconds (**default `0`** — visible again immediately; a number or a
function of `attempts`, clamped to `0…43200`). If the release call itself fails, the
error goes to `onError` and the message is redelivered after the visibility timeout
(at-least-once). A `DeleteMessage` that fails *after* a successful handler is not a
handler failure: it reaches `onError` as an `SqsDeleteError` (broker error in `cause`)
and the message is **not** released — it returns only after its visibility timeout, so
dedupe on `meta.id` if the side effect must not repeat. The loop never stops on a bad message — use `onError` /
`onUnknownUrn` to observe. The envelope is unchanged (`schema_version` stays `1`); SQS
is purely additive.

**Version gate (§3.7).** Before the body is decoded the consumer reads the `bq-schema-version`
message attribute. A missing or blank value (empty or only ASCII whitespace) changes nothing; any
other value that is not exactly `"1"` (`"2"`, `"x"`, `"01"`, `" 1"` — never trimmed) rejects the
message **undecoded**: it reaches `onError` (with an empty envelope) and is settled on its **first
delivery** (ADR-0037 decision 1) — never decoded, never given to a handler or `onUnknownUrn`, never retried
by the SDK. With a `deadLetterQueueUrl` the body is sent to it exactly as received (no `dead_letter` block)
and the message is deleted only after the send succeeded (a failed send leaves it undeleted, so visibility
expiry redelivers it and the write is tried again). Under `unknownUrn: "delete"` it is deleted. Without a
`deadLetterQueueUrl` it is left to the **native** mechanism: not deleted, so visibility expiry redelivers it
and the `RedrivePolicy` below moves it to the DLQ. Only the explicitly configured `unknownUrn` strategy is
read — an `onUnknownUrn` hook (and the `delete` it implies when no strategy is set) never applies to a
version-gated delivery.

**Poison (ADR-0037 decision 2, ADR-0035).** A body that does not decode into a valid envelope is never given
to a handler and never retried. With a `deadLetterQueueUrl` the **ADR-0035 record** (`reason: "poison"`, built
with the core's `buildPoisonRecord`: an object body spliced byte for byte, anything else wrapped in `raw`) is
sent to the DLQ and the message deleted only after the send; `unknownUrn: "delete"` deletes it; without a DLQ
URL it is left to the native `RedrivePolicy`, as above. Like the version gate, the poison route reads only the explicitly configured `unknownUrn` strategy: an `onUnknownUrn` hook (and the `delete` it implies when no strategy is set) never drops a poison body. A `.fifo` DLQ gets the source queue as
`MessageGroupId` and the source `MessageId` as `MessageDeduplicationId`.

> **Poison messages — configure a `RedrivePolicy`.** With the `0 s` default, a handler
> that always fails is retried back-to-back until the queue's native `RedrivePolicy`
> (`maxReceiveCount`) moves the message to its dead-letter queue. Without one, such a
> message loops forever. Give every consumed queue a `RedrivePolicy` (e.g.
> `maxReceiveCount` 3–5 → `<queue>-dlq`), and/or pass a backoff:
>
> ```ts
> new SqsConsumer(sqs, url, handlers, {
>   retryBackoff: 5, // seconds
>   retryBackoffMultiplier: 2,
>   retryBackoffMax: 900,
>   retryJitter: 'full', // optional: uniform(0, d(n))
> });
> ```
>
> The shared A9 options compute `d(n) = min(max, base * multiplier^(n-1))` with
> `n = ApproximateReceiveCount`. `releaseDelay` (a number or a function of `attempts`) is the
> SQS-specific alias and wins when both are set. Either way the visibility timeout is clamped to
> `0…43200`. Needs `@babelqueue/core` ≥ 1.13.0.

An unmapped URN follows `unknownUrn`: `fail` (report, leave), `delete`, `release`
(`ChangeMessageVisibility` after `unknownUrnReleaseDelay`, default `0`) or
`dead_letter` (annotated envelope to the opt-in `deadLetterQueueUrl`, then delete; a
`.fifo` DLQ gets `MessageGroupId` + `MessageDeduplicationId`). Without `unknownUrn`,
`onUnknownUrn` is called and the message deleted, or — with no hook — reported and left.

## Test

The unit tests inject a fake SQS client (`SqsApi`), so they run without
`@aws-sdk/client-sqs` and without a broker:

```bash
npm test
```

## OpenTelemetry tracing (ADR-0028)

Cross-hop **span** linkage rides on the out-of-band `HeaderCarrier` from
[`@babelqueue/core@^1.4.0`](https://www.npmjs.com/package/@babelqueue/core). Pass the carrier produced by
`@babelqueue/core/otel`'s `publish` to this adapter's `publishEnvelope(envelope, { headers })`; it is carried on
String `MessageAttributes`, beside the contract `bq-*` attributes (the contract wins a key collision; bounded by SQS's 10-attribute cap). On consume, the consumer surfaces a delivered message's headers to the handler's third argument (and a `headersOf(...)` extractor reads them back),
so the core's `otel` `wrapHandler` starts the consumer span as a true **child** of the producer span.

`publishEnvelope(envelope, options?)` sends an already-built envelope **as given** — `meta.id`, `trace_id` and extensions are never
rebuilt (`options` is `publish`'s minus `traceId`) — and returns its `meta.id`. Hand the envelope the traced `publish`
passes to its callback to it, so the producer span's `messaging.message.id` equals the `meta.id` on the wire; calling
`publish(urn, data)` inside the callback would build a second envelope with a different id. `publish(urn, data, ...)`
itself builds the envelope and delegates to `publishEnvelope`.

`publishEnvelope` does **not** stamp `meta.queue` (the envelope is sent as given), so pass `queue` to the traced
`publish` equal to this publisher's destination — the queue **name** at the end of the queue URL (`.../orders` → `"orders"`). Without it `make` writes `meta.queue: "default"`: the span is
named `send default`, and a dead-letter record's `original_queue` (and a redrive) points at the wrong queue.

```ts
import { trace } from "@opentelemetry/api";
import { publish as tracedPublish } from "@babelqueue/core/otel";
import type { HeaderCarrier } from "@babelqueue/core";

const headers: HeaderCarrier = {};
await tracedPublish(trace.getTracer("orders"), urn, data,
  (envelope) => publisher.publishEnvelope(envelope, { headers }), { queue: "orders", headers });
```

## License

MIT
