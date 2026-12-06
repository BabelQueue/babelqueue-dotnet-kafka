using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using BabelQueue;
using BabelQueue.Kafka;
using Confluent.Kafka;
using Moq;
using Xunit;

namespace BabelQueue.Kafka.Tests;

/// <summary>
/// ADR-0044: with no DLQ topic every terminal drop is committed and logged exactly once (<c>reason</c>, <c>meta_id</c>,
/// <c>trace_id</c>, <c>queue</c>, <c>attempts</c>); an unknown URN under <c>fail</c> is bounded by <c>MaxTries</c>; the
/// <c>dead_letter</c> strategy never writes while the DLQ is off.
/// </summary>
public sealed class TerminalDropTests
{
    private const string Urn = "urn:babel:orders:created";
    private const string DropMarker = "terminal drop";

    /// <summary>Captures <see cref="Trace"/> warnings that carry <paramref name="filter"/> (other tests trace in parallel).</summary>
    private sealed class TraceCapture : TraceListener
    {
        private readonly string _filter;
        private readonly object _gate = new();
        private readonly List<string> _messages = new();

        public TraceCapture(string filter)
        {
            _filter = filter;
            Trace.Listeners.Add(this);
        }

        public IReadOnlyList<string> Messages
        {
            get { lock (_gate) { return _messages.ToList(); } }
        }

        public override void Write(string? message) => WriteLine(message);

        public override void WriteLine(string? message)
        {
            if (message is not null && message.Contains(_filter, StringComparison.Ordinal) && message.Contains(DropMarker, StringComparison.Ordinal))
            {
                lock (_gate) { _messages.Add(message); }
            }
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                Trace.Listeners.Remove(this);
            }

            base.Dispose(disposing);
        }
    }

    private static Envelope Envelope(int attempts) =>
        EnvelopeCodec.Make(Urn, new Dictionary<string, object?> { ["order_id"] = 7 }, "orders", "trace-drop")
            with { Attempts = attempts };

    private static ConsumeResult<byte[], byte[]> ResultFor(Envelope env, long offset = 10) => new()
    {
        Topic = "orders",
        Partition = new Partition(0),
        Offset = new Offset(offset),
        Message = new Message<byte[], byte[]>
        {
            Value = Encoding.UTF8.GetBytes(EnvelopeCodec.Encode(env)),
            Headers = KafkaHeaders.Project(env),
        },
    };

    private static ConsumeResult<byte[], byte[]> ResultWithBody(string body, Headers? headers = null) => new()
    {
        Topic = "orders",
        Partition = new Partition(0),
        Offset = new Offset(3),
        Message = new Message<byte[], byte[]> { Value = Encoding.UTF8.GetBytes(body), Headers = headers ?? new Headers() },
    };

    private static Mock<IConsumer<byte[], byte[]>> ConsumerWith(ConsumeResult<byte[], byte[]> result)
    {
        var consumer = new Mock<IConsumer<byte[], byte[]>>();
        consumer.Setup(c => c.Consume(It.IsAny<TimeSpan>())).Returns(result);
        return consumer;
    }

    private static Mock<IProducer<byte[], byte[]>> Producer(List<(string Topic, Message<byte[], byte[]> Message)> captured)
    {
        var producer = new Mock<IProducer<byte[], byte[]>>();
        producer
            .Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<byte[], byte[]>>(), It.IsAny<CancellationToken>()))
            .Callback<string, Message<byte[], byte[]>, CancellationToken>((t, m, _) => captured.Add((t, m)))
            .ReturnsAsync(new DeliveryResult<byte[], byte[]>());
        return producer;
    }

    private static RetryTopics TiersWithoutDlq() =>
        RetryTopics.ForTopic("orders").Tier(TimeSpan.FromSeconds(5)).WithoutDlq().Build();

    private static RetryTopics TiersWithDlq() =>
        RetryTopics.ForTopic("orders").Tier(TimeSpan.FromSeconds(5)).Build();

    private static void AssertDropRecord(string record, string reason, Envelope env, string? attempts)
    {
        Assert.Contains($"reason={reason}", record, StringComparison.Ordinal);
        Assert.Contains($"meta_id={env.Meta!.Id}", record, StringComparison.Ordinal);
        Assert.Contains("trace_id=trace-drop", record, StringComparison.Ordinal);
        Assert.Contains("queue=orders", record, StringComparison.Ordinal);
        if (attempts is null)
        {
            Assert.DoesNotContain("attempts=", record, StringComparison.Ordinal);
        }
        else
        {
            Assert.EndsWith($"attempts={attempts}", record, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task ExhaustedHandlerWithNoDlqCommitsAndLogsOnce()
    {
        var env = Envelope(2);
        var consumer = ConsumerWith(ResultFor(env));
        var handlers = new Dictionary<string, BabelHandler> { [Urn] = (_, _, _) => throw new InvalidOperationException("boom") };
        using var capture = new TraceCapture(env.Meta!.Id!);

        await new KafkaConsumer(consumer.Object, handlers, new KafkaConsumerOptions
        {
            Producer = Producer(new()).Object,
            RetryTopics = TiersWithoutDlq(),
            MaxTries = 3,
        }).PollAsync();

        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Once);
        AssertDropRecord(Assert.Single(capture.Messages), "exhausted", env, "3");
    }

    [Fact]
    public async Task RetryBelowTheCapDoesNotLog()
    {
        var env = Envelope(0);
        var consumer = ConsumerWith(ResultFor(env));
        var handlers = new Dictionary<string, BabelHandler> { [Urn] = (_, _, _) => throw new InvalidOperationException("boom") };
        using var capture = new TraceCapture(env.Meta!.Id!);

        await new KafkaConsumer(consumer.Object, handlers, new KafkaConsumerOptions
        {
            Producer = Producer(new()).Object,
            RetryTopics = TiersWithoutDlq(),
            MaxTries = 3,
        }).PollAsync();

        Assert.Empty(capture.Messages);
    }

    [Fact]
    public async Task ExhaustedHandlerWithADlqWritesTheDlqAndDoesNotLog()
    {
        var env = Envelope(2);
        var captured = new List<(string Topic, Message<byte[], byte[]> Message)>();
        var handlers = new Dictionary<string, BabelHandler> { [Urn] = (_, _, _) => throw new InvalidOperationException("boom") };
        using var capture = new TraceCapture(env.Meta!.Id!);

        await new KafkaConsumer(ConsumerWith(ResultFor(env)).Object, handlers, new KafkaConsumerOptions
        {
            Producer = Producer(captured).Object,
            RetryTopics = TiersWithDlq(),
            MaxTries = 3,
        }).PollAsync();

        Assert.Equal("orders.dlq", Assert.Single(captured).Topic);
        Assert.Empty(capture.Messages);
    }

    [Fact]
    public async Task UnknownUrnDeadLetterStrategyWithNoDlqNeverWritesAndLogsDeadLetterDisabled()
    {
        var env = Envelope(1);
        var consumer = ConsumerWith(ResultFor(env));
        var captured = new List<(string Topic, Message<byte[], byte[]> Message)>();
        using var capture = new TraceCapture(env.Meta!.Id!);

        await new KafkaConsumer(consumer.Object, new Dictionary<string, BabelHandler>(), new KafkaConsumerOptions
        {
            Producer = Producer(captured).Object,
            RetryTopics = TiersWithoutDlq(),
            UnknownUrn = UnknownUrnStrategy.DeadLetter,
        }).PollAsync();

        Assert.Empty(captured);
        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Once);
        AssertDropRecord(Assert.Single(capture.Messages), "dead_letter_disabled", env, "1");
    }

    [Fact]
    public async Task UnknownUrnDeadLetterStrategyWithoutAnyRetryTopicsLogsOnceToo()
    {
        var env = Envelope(0);
        using var capture = new TraceCapture(env.Meta!.Id!);

        await new KafkaConsumer(ConsumerWith(ResultFor(env)).Object, new Dictionary<string, BabelHandler>(), new KafkaConsumerOptions
        {
            UnknownUrn = UnknownUrnStrategy.DeadLetter,
        }).PollAsync();

        AssertDropRecord(Assert.Single(capture.Messages), "dead_letter_disabled", env, "0");
    }

    [Fact]
    public async Task ExplicitDeleteAndReleaseDoNotLog()
    {
        var env = Envelope(0);
        using var capture = new TraceCapture(env.Meta!.Id!);

        await new KafkaConsumer(ConsumerWith(ResultFor(env)).Object, new Dictionary<string, BabelHandler>(), new KafkaConsumerOptions
        {
            UnknownUrn = UnknownUrnStrategy.Delete,
        }).PollAsync();
        await new KafkaConsumer(ConsumerWith(ResultFor(env)).Object, new Dictionary<string, BabelHandler>(), new KafkaConsumerOptions
        {
            Producer = Producer(new()).Object,
            RetryTopics = TiersWithoutDlq(),
            UnknownUrn = UnknownUrnStrategy.Release,
        }).PollAsync();

        Assert.Empty(capture.Messages);
    }

    [Fact]
    public async Task UnknownUrnFailIsRedeliveredUntilMaxTriesThenDroppedAndCommittedWithNoDlq()
    {
        var env = Envelope(0);
        var consumer = ConsumerWith(ResultFor(env));
        var worker = new KafkaConsumer(consumer.Object, new Dictionary<string, BabelHandler>(), new KafkaConsumerOptions { MaxTries = 3 });
        using var capture = new TraceCapture(env.Meta!.Id!);

        await Assert.ThrowsAsync<UnknownUrnException>(() => worker.PollAsync());
        await Assert.ThrowsAsync<UnknownUrnException>(() => worker.PollAsync());
        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Never);
        Assert.Empty(capture.Messages);

        var count = await worker.PollAsync(); // third delivery: the cap

        Assert.Equal(1, count);
        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Once);
        consumer.Verify(c => c.Seek(It.IsAny<TopicPartitionOffset>()), Times.Exactly(2));
        AssertDropRecord(Assert.Single(capture.Messages), "unknown_urn", env, "3");
    }

    [Fact]
    public async Task UnknownUrnFailAtTheCapGoesToTheDlqWithReasonUnknownUrn()
    {
        var env = Envelope(0);
        var consumer = ConsumerWith(ResultFor(env));
        var captured = new List<(string Topic, Message<byte[], byte[]> Message)>();
        var reports = 0;
        var worker = new KafkaConsumer(consumer.Object, new Dictionary<string, BabelHandler>(), new KafkaConsumerOptions
        {
            Producer = Producer(captured).Object,
            RetryTopics = TiersWithDlq(),
            MaxTries = 2,
            OnError = (e, _, _) => { if (e is UnknownUrnException) { reports++; } },
        });
        using var capture = new TraceCapture(env.Meta!.Id!);

        await Assert.ThrowsAsync<UnknownUrnException>(() => worker.PollAsync());
        await worker.PollAsync();

        var dlq = Assert.Single(captured);
        Assert.Equal("orders.dlq", dlq.Topic);
        var dead = EnvelopeCodec.Decode(Encoding.UTF8.GetString(dlq.Message.Value));
        Assert.Equal("unknown_urn", dead.DeadLetter!.Reason);
        Assert.Equal(2, dead.DeadLetter.Attempts); // counted: bq-attempts 0 + 2 deliveries (MaxTries = 2), not the carried 0
        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Once);
        Assert.Equal(2, reports);
        Assert.Empty(capture.Messages);
    }

    [Fact]
    public async Task UnknownUrnFailCountsTheBqAttemptsTheRecordCarries()
    {
        var env = Envelope(2); // a record already redelivered through the retry tiers
        var consumer = ConsumerWith(ResultFor(env));
        using var capture = new TraceCapture(env.Meta!.Id!);

        await new KafkaConsumer(consumer.Object, new Dictionary<string, BabelHandler>(), new KafkaConsumerOptions { MaxTries = 3 })
            .PollAsync();

        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Once);
        AssertDropRecord(Assert.Single(capture.Messages), "unknown_urn", env, "3");
    }

    [Fact]
    public async Task UnknownUrnFailAtTheCapWhoseDlqWriteFailsSeeksBackAndKeepsCounting()
    {
        var env = Envelope(0);
        var consumer = ConsumerWith(ResultFor(env));
        var failing = new Mock<IProducer<byte[], byte[]>>();
        failing
            .Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<byte[], byte[]>>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new ProduceException<byte[], byte[]>(new Error(ErrorCode.TopicAuthorizationFailed), new DeliveryResult<byte[], byte[]>()));
        var worker = new KafkaConsumer(consumer.Object, new Dictionary<string, BabelHandler>(), new KafkaConsumerOptions
        {
            Producer = failing.Object,
            RetryTopics = TiersWithDlq(),
            MaxTries = 1,
        });
        using var capture = new TraceCapture(env.Meta!.Id!);

        await Assert.ThrowsAsync<ProduceException<byte[], byte[]>>(() => worker.PollAsync());

        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Never);
        consumer.Verify(c => c.Seek(It.IsAny<TopicPartitionOffset>()), Times.Once);
        Assert.Empty(capture.Messages);
    }

    private static Dictionary<string, BabelHandler> Failing() => new()
    {
        [Urn] = (_, _, _) => throw new InvalidOperationException("boom"),
    };

    [Fact]
    public async Task HandlerFailureWithNoTiersAndNoDlqIsRedeliveredInPlaceUntilMaxTriesThenCommittedAndLogged()
    {
        var env = Envelope(0);
        var consumer = ConsumerWith(ResultFor(env));
        var producer = Producer(new());
        var reports = 0;
        var worker = new KafkaConsumer(consumer.Object, Failing(), new KafkaConsumerOptions
        {
            Producer = producer.Object,
            MaxTries = 3,
            OnError = (e, _, _) => { if (e is InvalidOperationException) { reports++; } },
        });
        using var capture = new TraceCapture(env.Meta!.Id!);

        Assert.Equal(1, await worker.PollAsync()); // delivery 1: never raised
        Assert.Equal(1, await worker.PollAsync()); // delivery 2
        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Never);
        consumer.Verify(c => c.Seek(It.IsAny<TopicPartitionOffset>()), Times.Exactly(2));
        Assert.Empty(capture.Messages);

        Assert.Equal(1, await worker.PollAsync()); // delivery 3: the cap

        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Once);
        consumer.Verify(c => c.Seek(It.IsAny<TopicPartitionOffset>()), Times.Exactly(2));
        producer.Verify(
            p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<byte[], byte[]>>(), It.IsAny<CancellationToken>()),
            Times.Never); // nothing is republished
        Assert.Equal(3, reports);
        AssertDropRecord(Assert.Single(capture.Messages), "exhausted", env, "3");
    }

    [Fact]
    public async Task HandlerFailureWithNoTiersAndNoDlqCountsTheBqAttemptsTheRecordCarries()
    {
        var env = Envelope(2);
        var consumer = ConsumerWith(ResultFor(env));
        using var capture = new TraceCapture(env.Meta!.Id!);

        await new KafkaConsumer(consumer.Object, Failing(), new KafkaConsumerOptions { MaxTries = 3 }).PollAsync();

        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Once);
        consumer.Verify(c => c.Seek(It.IsAny<TopicPartitionOffset>()), Times.Never);
        AssertDropRecord(Assert.Single(capture.Messages), "exhausted", env, "3");
    }

    [Fact]
    public async Task HandlerFailureWithNoTiersAndNoDlqKeepsEachOffsetsCountSeparate()
    {
        var first = Envelope(0);
        var second = Envelope(0);
        var consumer = new Mock<IConsumer<byte[], byte[]>>();
        var queue = new Queue<ConsumeResult<byte[], byte[]>>(new[] { ResultFor(first, 1), ResultFor(second, 2), ResultFor(first, 1) });
        consumer.Setup(c => c.Consume(It.IsAny<TimeSpan>())).Returns(() => queue.Dequeue());
        var worker = new KafkaConsumer(consumer.Object, Failing(), new KafkaConsumerOptions { MaxTries = 2 });

        await worker.PollAsync(); // offset 1: delivery 1
        await worker.PollAsync(); // offset 2: delivery 1
        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Never);

        await worker.PollAsync(); // offset 1: delivery 2 -> the cap

        consumer.Verify(c => c.Commit(It.Is<ConsumeResult<byte[], byte[]>>(r => r.Offset.Value == 1)), Times.Once);
        consumer.Verify(c => c.Commit(It.Is<ConsumeResult<byte[], byte[]>>(r => r.Offset.Value == 2)), Times.Never);
    }

    private static RetryTopics DlqWithoutTiers() => RetryTopics.ForTopic("orders").Build();

    [Fact]
    public async Task HandlerFailureWithADlqButNoTiersIsRedeliveredInPlaceAndOnlyDeadLetteredAtMaxTries()
    {
        var env = Envelope(0);
        var consumer = ConsumerWith(ResultFor(env));
        var captured = new List<(string Topic, Message<byte[], byte[]> Message)>();
        var worker = new KafkaConsumer(consumer.Object, Failing(), new KafkaConsumerOptions
        {
            Producer = Producer(captured).Object,
            RetryTopics = DlqWithoutTiers(),
            MaxTries = 3,
        });
        using var capture = new TraceCapture(env.Meta!.Id!);

        await worker.PollAsync(); // delivery 1: no longer dead-lettered on the first failure
        await worker.PollAsync(); // delivery 2
        Assert.Empty(captured);
        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Never);
        consumer.Verify(c => c.Seek(It.IsAny<TopicPartitionOffset>()), Times.Exactly(2));

        await worker.PollAsync(); // delivery 3: the cap

        var dlq = Assert.Single(captured);
        Assert.Equal("orders.dlq", dlq.Topic);
        var dead = EnvelopeCodec.Decode(Encoding.UTF8.GetString(dlq.Message.Value));
        Assert.Equal("failed", dead.DeadLetter!.Reason);
        Assert.Equal(env.Meta!.Id, dead.Meta!.Id);
        Assert.Equal(3, dead.DeadLetter.Attempts); // the counted value (what MaxTries was compared with), not counted - 1
        Assert.Equal(0, dead.Attempts); // the body's own attempts is untouched
        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Once);
        consumer.Verify(c => c.Seek(It.IsAny<TopicPartitionOffset>()), Times.Exactly(2));
        Assert.Empty(capture.Messages); // dead-lettered, so not a terminal drop
    }

    [Fact]
    public async Task HandlerFailureWithADlqButNoTiersCountsTheBqAttemptsTheRecordCarries()
    {
        var env = Envelope(2);
        var consumer = ConsumerWith(ResultFor(env));
        var captured = new List<(string Topic, Message<byte[], byte[]> Message)>();

        await new KafkaConsumer(consumer.Object, Failing(), new KafkaConsumerOptions
        {
            Producer = Producer(captured).Object,
            RetryTopics = DlqWithoutTiers(),
            MaxTries = 3,
        }).PollAsync();

        var dlq = Assert.Single(captured);
        Assert.Equal("orders.dlq", dlq.Topic);
        Assert.Equal(3, EnvelopeCodec.Decode(Encoding.UTF8.GetString(dlq.Message.Value)).DeadLetter!.Attempts); // bq-attempts 2 + this delivery
        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Once);
        consumer.Verify(c => c.Seek(It.IsAny<TopicPartitionOffset>()), Times.Never);
    }

    [Fact]
    public async Task HandlerFailureWithADlqButNoTiersWhoseDlqWriteFailsAtTheCapSeeksBackKeepsCountingAndRetriesTheWrite()
    {
        var env = Envelope(0);
        var consumer = ConsumerWith(ResultFor(env));
        var attempts = 0;
        var captured = new List<(string Topic, Message<byte[], byte[]> Message)>();
        var producer = new Mock<IProducer<byte[], byte[]>>();
        producer
            .Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<byte[], byte[]>>(), It.IsAny<CancellationToken>()))
            .Returns<string, Message<byte[], byte[]>, CancellationToken>((t, m, _) =>
            {
                if (++attempts == 1)
                {
                    throw new ProduceException<byte[], byte[]>(new Error(ErrorCode.TopicAuthorizationFailed), new DeliveryResult<byte[], byte[]>());
                }

                captured.Add((t, m));
                return Task.FromResult(new DeliveryResult<byte[], byte[]>());
            });
        var worker = new KafkaConsumer(consumer.Object, Failing(), new KafkaConsumerOptions
        {
            Producer = producer.Object,
            RetryTopics = DlqWithoutTiers(),
            MaxTries = 2,
        });

        await worker.PollAsync(); // delivery 1
        await Assert.ThrowsAsync<ProduceException<byte[], byte[]>>(() => worker.PollAsync()); // delivery 2: the DLQ write fails
        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Never);
        consumer.Verify(c => c.Seek(It.IsAny<TopicPartitionOffset>()), Times.Exactly(2));

        await worker.PollAsync(); // delivery 3: past the cap, the write is retried and succeeds

        Assert.Equal("orders.dlq", Assert.Single(captured).Topic);
        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Once);
    }

    [Fact]
    public void LoneSurrogatesAreReplacedAndValidPairsKept()
    {
        // Built in code, not InlineData: xUnit's theory serialization itself rewrites lone surrogates.
        var cases = new (string? Input, string? Expected)[]
        {
            (null, null),
            ("plain", "plain"),
            ("pair \ud83d\ude00 kept", "pair \ud83d\ude00 kept"),
            ("lone high \ud800 end", "lone high \ufffd end"),
            ("lone low \udc00 end", "lone low \ufffd end"),
            ("trailing high \ud800", "trailing high \ufffd"),
            ("\ud800\ud800\udc00", "\ufffd\ud800\udc00"),
        };
        foreach (var (input, expected) in cases)
        {
            Assert.Equal(expected, KafkaConsumer.ReplaceLoneSurrogates(input));
        }
    }

    [Fact]
    public async Task AHandlerErrorMessageWithALoneSurrogateStillReachesTheDlqAsValidUtf8AndCommits()
    {
        var env = Envelope(0);
        var consumer = ConsumerWith(ResultFor(env));
        var captured = new List<(string Topic, Message<byte[], byte[]> Message)>();
        var handlers = new Dictionary<string, BabelHandler> { [Urn] = (_, _, _) => throw new InvalidOperationException("bad \ud800 text") };

        await new KafkaConsumer(consumer.Object, handlers, new KafkaConsumerOptions
        {
            Producer = Producer(captured).Object,
            RetryTopics = DlqWithoutTiers(),
            MaxTries = 1,
        }).PollAsync();

        var dlq = Assert.Single(captured);
        var text = new UTF8Encoding(false, true).GetString(dlq.Message.Value); // strict: throws on invalid UTF-8
        var dead = EnvelopeCodec.Decode(text);
        Assert.Equal("bad \ufffd text", dead.DeadLetter!.Error);
        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Once);
    }

    [Fact]
    public void APoisonRecordNeverCarriesALoneSurrogateInItsErrorText()
    {
        var record = KafkaConsumer.PoisonBody(Encoding.UTF8.GetBytes("not json"), "bad \ud800 text", "Ex\udc00", 1, "orders", 0);

        var text = new UTF8Encoding(false, true).GetString(record);
        using var document = System.Text.Json.JsonDocument.Parse(text);
        var block = document.RootElement.GetProperty("dead_letter");
        Assert.Equal("bad \ufffd text", block.GetProperty("error").GetString());
        Assert.Equal("Ex\ufffd", block.GetProperty("exception").GetString());
    }

    [Fact]
    public async Task HandlerFailureWithTiersOnlyIsStillRepublishedAndNotRedeliveredInPlace()
    {
        var env = Envelope(0);
        var consumer = ConsumerWith(ResultFor(env));
        var captured = new List<(string Topic, Message<byte[], byte[]> Message)>();
        using var capture = new TraceCapture(env.Meta!.Id!);

        await new KafkaConsumer(consumer.Object, Failing(), new KafkaConsumerOptions
        {
            Producer = Producer(captured).Object,
            RetryTopics = TiersWithoutDlq(),
            MaxTries = 3,
        }).PollAsync();

        Assert.Equal("orders.retry.1", Assert.Single(captured).Topic);
        consumer.Verify(c => c.Seek(It.IsAny<TopicPartitionOffset>()), Times.Never);
        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Once);
        Assert.Empty(capture.Messages);
    }

    [Fact]
    public async Task ReleaseWithoutTiersStillRaises()
    {
        var env = Envelope(0);
        var consumer = ConsumerWith(ResultFor(env));

        await Assert.ThrowsAsync<BabelQueueException>(() => new KafkaConsumer(
            consumer.Object,
            new Dictionary<string, BabelHandler>(),
            new KafkaConsumerOptions { UnknownUrn = UnknownUrnStrategy.Release }).PollAsync());

        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Never);
    }

    [Fact]
    public async Task HandlerFailureAtTheCapWhoseCommitFailsSeeksBackBeforeReportingAndKeepsCounting()
    {
        var env = Envelope(2);
        var consumer = ConsumerWith(ResultFor(env));
        consumer.Setup(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>())).Throws(new InvalidOperationException("commit down"));
        var seekedWhenReported = false;
        var worker = new KafkaConsumer(consumer.Object, Failing(), new KafkaConsumerOptions
        {
            MaxTries = 3,
            OnError = (e, _, _) =>
            {
                if (e is InvalidOperationException { Message: "boom" })
                {
                    seekedWhenReported = Mock.Get(consumer.Object).Invocations.Any(i => i.Method.Name == nameof(IConsumer<byte[], byte[]>.Seek));
                }
            },
        });

        var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => worker.PollAsync());

        Assert.Equal("commit down", thrown.Message);
        consumer.Verify(c => c.Seek(It.IsAny<TopicPartitionOffset>()), Times.Once);
        Assert.True(seekedWhenReported, "OnError must run after the rewind");
    }

    [Fact]
    public async Task ANegativeBqAttemptsHeaderDoesNotLiftTheUnknownUrnFailBound()
    {
        var env = Envelope(0) with { Attempts = -2_000_000_000 };
        var consumer = ConsumerWith(ResultFor(env));
        var worker = new KafkaConsumer(consumer.Object, new Dictionary<string, BabelHandler>(), new KafkaConsumerOptions { MaxTries = 3 });
        using var capture = new TraceCapture(env.Meta!.Id!);

        await Assert.ThrowsAsync<UnknownUrnException>(() => worker.PollAsync());
        await Assert.ThrowsAsync<UnknownUrnException>(() => worker.PollAsync());
        await worker.PollAsync();

        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Once);
        var record = Assert.Single(capture.Messages);
        Assert.Contains("reason=unknown_urn", record, StringComparison.Ordinal);
        Assert.EndsWith("attempts=3", record, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ANegativeBqAttemptsHeaderDoesNotLiftTheHandlerFailureBound()
    {
        var env = Envelope(0) with { Attempts = -5 };
        var consumer = ConsumerWith(ResultFor(env));
        var worker = new KafkaConsumer(consumer.Object, Failing(), new KafkaConsumerOptions { MaxTries = 3 });
        using var capture = new TraceCapture(env.Meta!.Id!);

        await worker.PollAsync();
        await worker.PollAsync();
        await worker.PollAsync();

        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Once);
        Assert.EndsWith("attempts=3", Assert.Single(capture.Messages), StringComparison.Ordinal);
    }

    [Fact]
    public async Task UnknownUrnFailAtTheCapWhoseDlqWriteFailsSeeksBackBeforeReporting()
    {
        var env = Envelope(0);
        var consumer = ConsumerWith(ResultFor(env));
        var failing = new Mock<IProducer<byte[], byte[]>>();
        failing
            .Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<byte[], byte[]>>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new ProduceException<byte[], byte[]>(new Error(ErrorCode.TopicAuthorizationFailed), new DeliveryResult<byte[], byte[]>()));
        var seekedWhenReported = false;
        var worker = new KafkaConsumer(consumer.Object, new Dictionary<string, BabelHandler>(), new KafkaConsumerOptions
        {
            Producer = failing.Object,
            RetryTopics = TiersWithDlq(),
            MaxTries = 1,
            OnError = (e, _, _) =>
            {
                seekedWhenReported = Mock.Get(consumer.Object).Invocations.Any(i => i.Method.Name == nameof(IConsumer<byte[], byte[]>.Seek));
            },
        });

        await Assert.ThrowsAsync<ProduceException<byte[], byte[]>>(() => worker.PollAsync());

        consumer.Verify(c => c.Seek(It.IsAny<TopicPartitionOffset>()), Times.Once);
        Assert.True(seekedWhenReported, "OnError must run after the rewind");
    }

    [Fact]
    public async Task PoisonBodyWithNoDlqIsCommittedAndLogsDeadLetterDisabledWithTheBodyIds()
    {
        const string body = "{\"job\":\"urn:babel:orders:created\",\"data\":7,\"trace_id\":\"trace-poison\",\"meta\":{\"id\":\"poison-meta-1\"}}";
        var consumer = ConsumerWith(ResultWithBody(body));
        using var capture = new TraceCapture("poison-meta-1");

        await new KafkaConsumer(consumer.Object, new Dictionary<string, BabelHandler>()).PollAsync();

        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Once);
        var record = Assert.Single(capture.Messages);
        Assert.Contains("reason=dead_letter_disabled", record, StringComparison.Ordinal);
        Assert.Contains("trace_id=trace-poison", record, StringComparison.Ordinal);
        Assert.Contains("queue=orders", record, StringComparison.Ordinal);
        Assert.EndsWith("attempts=0", record, StringComparison.Ordinal);
    }

    [Fact]
    public async Task NonJsonPoisonBodyWithNoDlqLogsEmptyIds()
    {
        var consumer = ConsumerWith(ResultWithBody("not-json-drop-marker-7f3a"));
        using var capture = new TraceCapture("queue=orders");

        await new KafkaConsumer(consumer.Object, new Dictionary<string, BabelHandler>()).PollAsync();

        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Once);
        var record = capture.Messages.Single(m => m.Contains("meta_id= trace_id= queue=orders attempts=0", StringComparison.Ordinal));
        Assert.Contains("reason=dead_letter_disabled", record, StringComparison.Ordinal);
    }

    [Fact]
    public async Task VersionGatedRecordWithNoDlqIsCommittedAndLogsWithoutAttempts()
    {
        const string body = "{\"job\":\"urn:babel:orders:created\",\"trace_id\":\"trace-gated\",\"meta\":{\"id\":\"gated-meta-1\"}}";
        var headers = new Headers { { KafkaHeaders.SchemaVersion, Encoding.UTF8.GetBytes("2") } };
        var consumer = ConsumerWith(ResultWithBody(body, headers));
        using var capture = new TraceCapture("gated-meta-1");

        await new KafkaConsumer(consumer.Object, new Dictionary<string, BabelHandler>()).PollAsync();

        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Once);
        var record = Assert.Single(capture.Messages);
        Assert.Contains("reason=dead_letter_disabled", record, StringComparison.Ordinal);
        Assert.Contains("trace_id=trace-gated", record, StringComparison.Ordinal);
        Assert.DoesNotContain("attempts=", record, StringComparison.Ordinal);
    }

    [Fact]
    public async Task PoisonBodyWithADlqDoesNotLog()
    {
        const string body = "{\"job\":\"urn:babel:orders:created\",\"data\":7,\"trace_id\":\"t\",\"meta\":{\"id\":\"poison-meta-dlq\"}}";
        var captured = new List<(string Topic, Message<byte[], byte[]> Message)>();
        using var capture = new TraceCapture("poison-meta-dlq");

        await new KafkaConsumer(ConsumerWith(ResultWithBody(body)).Object, new Dictionary<string, BabelHandler>(), new KafkaConsumerOptions
        {
            Producer = Producer(captured).Object,
            RetryTopics = TiersWithDlq(),
        }).PollAsync();

        Assert.Single(captured);
        Assert.Empty(capture.Messages);
    }

    [Fact]
    public async Task AThrowingTraceListenerNeverDisturbsTheCommit()
    {
        var env = Envelope(0);
        var consumer = ConsumerWith(ResultFor(env));
        using var listener = new ThrowingListener(env.Meta!.Id!);

        await new KafkaConsumer(consumer.Object, new Dictionary<string, BabelHandler>(), new KafkaConsumerOptions
        {
            UnknownUrn = UnknownUrnStrategy.DeadLetter,
        }).PollAsync();

        consumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<byte[], byte[]>>()), Times.Once);
    }

    /// <summary>Throws for the records of one test only (<paramref name="filter"/>), so parallel tests are not disturbed.</summary>
    private sealed class ThrowingListener : TraceListener
    {
        private readonly string _filter;

        public ThrowingListener(string filter)
        {
            _filter = filter;
            Trace.Listeners.Add(this);
        }

        public override void Write(string? message)
        {
        }

        public override void WriteLine(string? message)
        {
            if (message is not null && message.Contains(_filter, StringComparison.Ordinal) && message.Contains(DropMarker, StringComparison.Ordinal))
            {
                throw new InvalidOperationException("listener");
            }
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                Trace.Listeners.Remove(this);
            }

            base.Dispose(disposing);
        }
    }
}
