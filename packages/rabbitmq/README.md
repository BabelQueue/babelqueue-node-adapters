# @babelqueue/rabbitmq

BabelQueue is an open-source, broker-agnostic message standard and SDK family that lets PHP (Laravel, Symfony), Python, Go, Node.js, Java and .NET services, plus Rust in a 0.x preview, exchange queue jobs over one strict, versioned JSON envelope on brokers you already run, such as Redis, RabbitMQ or Kafka, with no PHP `serialize()` on the wire. Documentation: [babelqueue.com](https://babelqueue.com).

RabbitMQ adapter for [BabelQueue](https://babelqueue.com) — a canonical-envelope **publisher** and
a URN-routed **consumer** over RabbitMQ (AMQP 0-9-1, amqplib), so a RabbitMQ-based Node service
speaks the same wire contract as the PHP, Python, Go, Java and .NET SDKs. Implements
[§2 of the broker-bindings contract](https://babelqueue.com/docs/spec/1.x/broker-bindings#rabbitmq-amqp-0-9-1).

The envelope JSON is the message body; the contract fields are projected onto native AMQP 0-9-1
properties so a consumer routes without decoding the body: `type` = URN, `correlation_id` =
`trace_id`, `message_id` = `meta.id`, `app_id` = `babelqueue`, plus the native-typed
`x-schema-version` / `x-source-lang` / `x-attempts` headers (AMQP field-tables carry typed values —
integers stay integers). Consume is `basic.get` + manual ack (at-least-once).

## Install

```bash
npm install @babelqueue/rabbitmq amqplib
```

`amqplib` is an optional peer — you provide the channel; an amqplib `Channel` satisfies the
adapter structurally.

## Produce

```ts
import amqp from "amqplib";
import { RabbitMQPublisher } from "@babelqueue/rabbitmq";

const conn = await amqp.connect("amqp://guest:guest@localhost:5672/");
const channel = await conn.createChannel();
await channel.assertQueue("orders", { durable: true });

const id = await RabbitMQPublisher.create(channel, "orders").publish("urn:babel:orders:created", { order_id: 1042 });
```

`publish(urn, data, { traceId? })` returns the message `meta.id`. Messages are persistent
(`delivery_mode = 2`).

## Consume

```ts
import { RabbitMQConsumer, type BabelHandlers } from "@babelqueue/rabbitmq";

const handlers: BabelHandlers = {
  "urn:babel:orders:created": (envelope, message) => {
    // envelope.data, envelope.trace_id, envelope.attempts ...
  },
};

const consumer = new RabbitMQConsumer(channel, "orders", handlers, {
  maxTries: 3,
  onError: (err) => console.error(err),
});

await consumer.run(() => true); // basic.get → process → ack, until you stop it
```

A successful handler `ack`s the message. A throwing handler republishes the envelope with
`attempts + 1` (at-least-once) up to `maxTries`, then dead-letters to `<queue>.dlq` with a
`dead_letter` block. The consumer routes on `properties.type` (falling back to the body URN).
Unknown-URN strategy is one of `fail` / `delete` / `release` / `dead_letter`; `fail` is counted like a failing
handler (bounded by `maxTries`, never redelivered without end). With `deadLetterQueue: null` an exhausted
delivery, an unknown URN at the cap, the `dead_letter` strategy and a non-envelope body are acked and dropped with
one warning through `onWarn` (`reason=exhausted|unknown_urn|dead_letter_disabled`, ADR-0044). `poll()` and
`handle(message)` are exposed for testing.

## Contract mapping (§2)

| Envelope | RabbitMQ (AMQP 0-9-1) |
| :--- | :--- |
| body | message body (the canonical envelope JSON) |
| `job` (URN) | `properties.type` (consumer routes on this) |
| `trace_id` | `properties.correlation_id` |
| `meta.id` | `properties.message_id` |
| — | `properties.app_id` = `babelqueue`, `content_type` = `application/json`, persistent |
| `meta.schema_version` | header `x-schema-version` (number) |
| `meta.lang` | header `x-source-lang` |
| `attempts` | header `x-attempts` (number; the body owns the count) |
| reserve / ack | `basic.get` → process → **`basic.ack`** |
| retry | republish with `attempts + 1` |
| dead-letter | `<queue>.dlq` + `dead_letter` block |

The envelope is unchanged (`schema_version` stays `1`); the amqplib channel is replaced with a
fake in the unit suite — no RabbitMQ, no network.

## OpenTelemetry tracing (ADR-0028)

Cross-hop **span** linkage rides on the out-of-band `HeaderCarrier` from
[`@babelqueue/core@^1.4.0`](https://www.npmjs.com/package/@babelqueue/core). Pass the carrier produced by
`@babelqueue/core/otel`'s `publish` to this adapter's `publishEnvelope(envelope, { headers })`; it is carried on
the native AMQP message header table (`properties.headers`), beside the contract `x-*` headers (the contract wins a key collision). On consume, the consumer surfaces a delivered message's headers to the handler's third argument (and a `headersOf(...)` extractor reads them back),
so the core's `otel` `wrapHandler` starts the consumer span as a true **child** of the producer span.

`publishEnvelope(envelope, options?)` sends an already-built envelope **as given** — `meta.id`, `trace_id` and extensions are never
rebuilt (`options` is `publish`'s minus `traceId`) — and returns its `meta.id`. Hand the envelope the traced `publish`
passes to its callback to it, so the producer span's `messaging.message.id` equals the `meta.id` on the wire; calling
`publish(urn, data)` inside the callback would build a second envelope with a different id. `publish(urn, data, ...)`
itself builds the envelope and delegates to `publishEnvelope`.

`publishEnvelope` does **not** stamp `meta.queue` (the envelope is sent as given), so pass `queue` to the traced
`publish` equal to this publisher's destination — the queue passed to `RabbitMQPublisher.create`. Without it `make` writes `meta.queue: "default"`: the span is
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
