# BabelQueue — Apache Kafka (.NET)

BabelQueue is an open-source, broker-agnostic message standard and SDK family that lets PHP (Laravel, Symfony), Python, Go, Node.js, Java and .NET services, plus Rust in a 0.x preview, exchange queue jobs over one strict, versioned JSON envelope on brokers you already run, such as Redis, RabbitMQ or Kafka, with no PHP `serialize()` on the wire. Documentation: [babelqueue.com](https://babelqueue.com).

`BabelQueue.Kafka` — an Apache Kafka transport for [BabelQueue](https://babelqueue.com),
built on [Confluent.Kafka](https://github.com/confluentinc/confluent-kafka-dotnet) and the
framework-agnostic [`BabelQueue.Core`](https://github.com/BabelQueue/babelqueue-dotnet).

A canonical-envelope **publisher** and a URN-routed, **process-then-commit** consumer, so a
Kafka-based .NET service speaks the same wire contract (envelope shape, URN identity, trace
propagation) as the Java, Python, Go and Node SDKs. Implements
[§6 of the broker-bindings contract](https://babelqueue.com/docs/spec/1.x/broker-bindings#apache-kafka).

Kafka has **no native** per-message ack, delayed delivery, dead-letter queue, or delivery
counter — this transport absorbs all four in the binding layer (the envelope stays
`schema_version: 1`): the record **value** is the envelope JSON, the contract fields are
mirrored onto `bq-` headers (route on `bq-job` without decoding the body), the record
timestamp mirrors `meta.created_at`, **`bq-attempts` is the authoritative retry counter**,
consume is process-then-commit (manual commit), retry/delay use SDK-owned tiered retry topics
`<topic>.retry.<n>`, and terminal failures go to an opt-in `<topic>.dlq`.

## Install

```bash
dotnet add package BabelQueue.Kafka
```

Requirements: **.NET 8**. It pulls `BabelQueue.Core` and `Confluent.Kafka` transitively.

## Produce

```csharp
using Confluent.Kafka;
using BabelQueue.Kafka;

using var producer = new ProducerBuilder<byte[], byte[]>(
    new ProducerConfig { BootstrapServers = "localhost:9092" }).Build();

var id = await KafkaPublisher.Create(producer, "orders")
    .PublishAsync("urn:babel:orders:created", new Dictionary<string, object?> { ["order_id"] = 1042 });
```

`PublishAsync` returns the message `meta.id`; pass a `traceId` to continue a trace, or a
`delay` (`TimeSpan`) — delays require a retry topology (`KafkaPublisher.Create(producer, retryTopics)`)
and route to the matching tier; on a plain publisher a delay raises `BabelQueueException`.

## Consume

```csharp
using var consumer = new ConsumerBuilder<byte[], byte[]>(new ConsumerConfig
{
    BootstrapServers = "localhost:9092",
    GroupId = "orders-workers",
    EnableAutoCommit = false,            // manual commit is required
    AutoOffsetReset = AutoOffsetReset.Earliest,
}).Build();
consumer.Subscribe("orders");

var retry = RetryTopics.ForTopic("orders")
    .Tier(TimeSpan.FromSeconds(5)).Tier(TimeSpan.FromMinutes(1)).Build(); // .retry.1/.2 + orders.dlq

var worker = new KafkaConsumer(consumer, new Dictionary<string, BabelHandler>
{
    ["urn:babel:orders:created"] = (env, result, ct) =>
    {
        // env.Data, env.TraceId, env.Attempts ...
        return Task.CompletedTask;
    },
}, new KafkaConsumerOptions { Producer = producer, RetryTopics = retry, MaxTries = 3 });

await worker.RunAsync(cancellationToken); // consume → process → commit
```

A throwing handler republishes the envelope to the next `<topic>.retry.<n>` tier with
`bq-attempts + 1`, then commits; once `MaxTries` is reached it goes to `<topic>.dlq` with a
`dead_letter` block. An undecodable / poison body (invalid UTF-8, malformed JSON, not a JSON object, or any typed member the strict decode rejects such as `meta.created_at: "2026"`, with member names matched case-sensitively as the contract spells them, so a re-cased name is an unknown member, not poison; a well-typed but non-conformant envelope is not poison and is routed by URN; the one exception is a body with no identity at all, see below) is dead-lettered **wrapped** with `dead_letter.reason = "poison"` (Go-style wrapping, except that invalid UTF-8 or a lone UTF-16 surrogate escape is poison here; any exception from the decode is also poison, never a stuck partition; a body that is one JSON object keeps its keys, anything else becomes `{"raw": "<body>"}`), key preserved. Poison wrapping copies the body as received and does not go through the encoder, so a poison body's forbidden or `urn` members are kept (ADR-0031's re-emit rules apply to decodable envelopes). Before decoding, the consumer reads the `bq-schema-version` header (UTF-8): absent or blank decodes as usual, any other value must be exactly `"1"`, otherwise the raw record is forwarded to `<topic>.dlq` and committed without being decoded (with no DLQ topic configured nothing is written: the record is committed and dropped with a terminal-drop warning, see below). If the DLQ write itself fails, the record is **not** committed: the consumer seeks back to its offset (so a later record's cumulative commit cannot skip it), reports via `OnError` (after the seek; a throwing `OnError` cannot bypass it), backs off for one `PollTimeout` and the loop keeps running. A header with a null value counts as absent. The consumer routes on the `bq-job` header. Unknown-URN strategy is one
of `fail` / `delete` / `release` / `dead_letter`.

**No DLQ topic: the terminal drop (ADR-0044).** With no `<topic>.dlq` (no `RetryTopics`, or `WithoutDlq()`) a record the consumer
commits without handling and keeps nowhere is never dropped silently: an exhausted handler failure, an unknown URN under `fail`
that reached `MaxTries`, the `dead_letter` strategy (which never writes while the DLQ is off), a poison record and a
version-gated record are committed and **one** `System.Diagnostics.Trace` warning is written, as `key=value` pairs:
`BabelQueue.Kafka: terminal drop, no dead-letter topic is configured: reason=exhausted meta_id=… trace_id=… queue=orders attempts=3`
(`reason` is `exhausted`, `unknown_urn` or `dead_letter_disabled`; `meta_id` / `trace_id` are empty for a body that is not an
envelope; `attempts` is left out when unknown). `delete` and a retry below the cap do not warn. An unknown URN under `fail` is
**bounded** by `MaxTries`: the record is redelivered (not committed) until the `bq-attempts` it carries plus the deliveries
this consumer has seen at that offset reach `MaxTries`, then it goes to `<topic>.dlq` (`reason: unknown_urn`) or, with no DLQ,
is dropped as above, so the partition is never stuck on it. The delivery count lives in the process and resets on restart.

A **handler failure with no retry tiers** (no `RetryTopics`, or `RetryTopics` without tiers) is not raised to the caller, not republished and
not dead-lettered on the first failure: the record is redelivered in place (rewound, not committed) until the deliveries counted at its
offset (`bq-attempts` plus the deliveries this consumer has seen, the first included) reach `MaxTries`; then it is written to
`<topic>.dlq` (`reason: failed`) and committed or, with no DLQ topic, committed and dropped with a `reason=exhausted` warning. `OnError`
sees the error on every delivery. A `release` without tiers still raises.

**No identity is poison (ADR-0034 §10).** A body whose `job` is absent, blank or not a string, with no usable `urn`
alias, **and** no `bq-job` header has no identity and cannot be routed, so it is dead-lettered as poison
(`dead_letter.reason = "poison"`, handler not called) instead of taking the unknown-URN path. `job` itself is not
type-checked by the strict decode (a non-string `job` is ignored; a blank `job` falls back to `urn`, ADR-0032 §6).
Duplicate top-level keys: the last one wins. The cross-SDK `kafka_poison` section of the conformance manifest
(`expect: ok | no_identity | poison`) drives this in the test suite; on Kafka `no_identity` and `poison` are both
dead-lettered.

## Retry tiers and the re-inject consumer

`RetryTopics.ForTopic("orders").RecommendedTiers().Build()` opts in to the ADR-0034 §2 recommended ladder
(5 s, 30 s, 5 min, 30 min; `RetryTopics.RecommendedTierMillis`). It is an explicit opt-in: `Build()` with no tier
still raises. A failure picks tier `n = min(attempts_before, N - 1) + 1`, so a message whose attempts already reach
the tier count lands in the **last** tier rather than overflowing. A delayed publish picks the smallest tier that is
at least the requested delay and raises when none is large enough (it never clamps down to a shorter tier).

Retry topics do not delay by themselves. `KafkaReinjectConsumer` holds each record until `timestamp + tier_ms`
(clamped to `[now, now + tier_ms]`, so a future or missing timestamp never waits longer than one tier), then
re-produces it to the original topic and commits (ADR-0034 §5-§7):

```csharp
using var consumer = new ConsumerBuilder<byte[], byte[]>(new ConsumerConfig
{
    BootstrapServers = "localhost:9092",
    GroupId = "orders-reinject",
    EnableAutoCommit = false,
}).Build();
consumer.Subscribe(retry.Tiers.Select(t => t.Topic).ToList());

var reinject = new KafkaReinjectConsumer(consumer, new KafkaReinjectOptions { Producer = producer, RetryTopics = retry });
await reinject.RunAsync(cancellationToken);
```

The record is carried **byte-for-byte** (key, value and every header) except `bq-delay` and `bq-original-topic`,
which are dropped; `traceparent` and the other headers are kept. The target is the `bq-original-topic` header, or the
topic name with its `.retry.<n>` suffix removed when the header is absent; a record with neither is reported through
`OnError` and not committed. The order is produce, then commit, then resume, so delivery is at-least-once, and a
failed produce is retried after `RetryDelay` without committing. A record being held lives in memory only (the
partition is paused, not committed), so a restart re-reads it from the last committed offset. Configure the
producer with `Acks = All`, give the retry topics `message.timestamp.type=LogAppendTime` (SHOULD) and a retention
longer than the largest tier.

## Redrive (DLQ replay)

`KafkaRedriveTransport` plugs a `<topic>.dlq` topic into the core's `Redrive.RedriveAsync` (ADR-0026):

```csharp
// consumer: subscribed to "orders.dlq", EnableAutoCommit = false
var transport = new KafkaRedriveTransport(consumer, producer);
var result = await Redrive.RedriveAsync(transport, "orders.dlq", new Redrive.Options());
```

The redriven record carries the DLQ record's **key byte-for-byte** (null stays null, empty stays empty, none is
synthesised — contract §6.5), on both the redrive write to the work topic and every restore write back to the DLQ
(dry run, unselected, undecodable body, failed redrive write). A restore re-writes the DLQ record **verbatim**
(original value bytes, headers and key, fresh timestamp); a record that is not valid UTF-8 is restored
byte-for-byte and committed only after that write succeeded. A redrive to the work topic re-projects the `bq-`
headers from the reset envelope; the `bq-replay-bypass` header is not propagated. Offsets are committed only after
the re-publish (at-least-once). Requires `BabelQueue.Core` 1.10.0 or newer (`Redrive.IKeyedRepublisher`,
`Redrive.IRewinder`).

## Contract mapping (§6)

| Envelope | Apache Kafka |
| :--- | :--- |
| body | record `value` (byte-identical across SDKs) |
| `job` (URN) | header `bq-job` (consumer routes on this) |
| `trace_id` | header `bq-trace-id` |
| `meta.id` | header `bq-message-id` |
| `meta.schema_version` | header `bq-schema-version` (`"1"`) |
| `meta.lang` | header `bq-source-lang` |
| `meta.created_at` | record `Timestamp` (Unix ms) |
| `attempts` | header `bq-attempts` (**authoritative**; body is the fallback) |
| reserve / ack | consume → process → **commit offset** (manual) |
| retry / delay | republish to `<topic>.retry.<n>` (`bq-attempts + 1`) |
| dead-letter | `<topic>.dlq` + `dead_letter` block |

The `IProducer` / `IConsumer` interfaces are mockable, so the unit tests use Moq — no Kafka,
no network. The envelope is unchanged (`schema_version` stays `1`); Apache Kafka is purely
additive.

## Tracing a publish (ADR-0028, ADR-0038)

`PublishEnvelopeAsync(envelope, headers, ...)` sends an **already-built** envelope exactly as given (the same
§6 projection, header overlay and delay routing as `PublishWithHeadersAsync`, no rebuild). Use it as the `send` callback of
`BabelQueue.Core`'s `Telemetry.PublishAsync`, so the producer span's `messaging.message.id` is the `meta.id` that
reaches the wire and the span's `traceparent` rides beside the envelope:

```csharp
using BabelQueue.Tracing;

var headers = new Dictionary<string, string>();
await Telemetry.PublishAsync("urn:babel:orders:created", data, headers,
    env => publisher.PublishEnvelopeAsync(env, headers), "orders", Telemetry.Systems.Kafka);
```

The `queue` argument you give `Telemetry.PublishAsync` becomes `meta.queue`; `PublishEnvelopeAsync` does not change
the envelope. The envelope is unchanged (`schema_version` stays `1`). Needs no `BabelQueue.Core` newer than the
one this package already requires.

## Build & test

```bash
dotnet test
```

xUnit; analyzers run as errors; ≥90% line coverage enforced.

## License

MIT
