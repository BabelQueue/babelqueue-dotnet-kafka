using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using Confluent.Kafka;

namespace BabelQueue.Kafka;

/// <summary>
/// Consumes a Kafka work topic in <strong>process-then-commit</strong> mode (manual commit,
/// at-least-once): each record is decoded, validated, routed to the handler for its URN (read
/// from the <c>bq-job</c> header), and its offset committed only after the handler returns. A
/// throwing handler routes the envelope to a <c>&lt;topic&gt;.retry.&lt;n&gt;</c> tier with
/// <c>bq-attempts + 1</c> (the SDK-owned retry, §6.5), then commits; once max-tries is reached the
/// envelope goes to <c>&lt;topic&gt;.dlq</c> with a <c>dead_letter</c> block. Kafka exposes no
/// native delivery count, so the <c>bq-attempts</c> header is the authoritative counter (the
/// body's <c>attempts</c> is the fallback for non-BabelQueue records). Before decoding, the
/// <c>bq-schema-version</c> header is checked (§6.7): an absent or blank header decodes normally, any
/// value other than <c>"1"</c> sends the raw record to the DLQ without decoding it, then commits. If that DLQ
/// write fails the record is <b>not</b> committed: the consumer seeks back to its offset (so a later record's
/// cumulative commit cannot skip it), reports via <see cref="KafkaConsumerOptions.OnError"/> and the loop continues.
/// <para>
/// Any <b>other</b> failure that escapes <see cref="PollAsync"/> (a failed poison / retry / DLQ write, an unmapped
/// URN under <c>fail</c>, a cancellation mid-settlement) also leaves the record uncommitted <b>and seeks the consumer
/// back to its offset</b> before the exception is rethrown. <c>Consume</c> has already advanced the in-memory position,
/// and Kafka's commit is a cumulative per-partition position, so without the seek a caller that catches the
/// exception and polls again (or restarts <see cref="RunAsync"/>) would receive the next record, and committing
/// it would skip the unsettled one for good. With the seek, the next poll redelivers the same record. This relies
/// on <c>EnableAutoCommit = false</c> (see the README): an auto-committing consumer stores the offset itself.
/// </para>
/// <para>
/// <b>Terminal drops (ADR-0044).</b> With no DLQ topic (<see cref="RetryTopics.DlqTopic"/> unset, or no
/// <see cref="KafkaConsumerOptions.RetryTopics"/>) a record the consumer commits without handling and keeps nowhere —
/// an exhausted handler failure, an unknown URN under <c>fail</c> that used up <see cref="KafkaConsumerOptions.MaxTries"/>,
/// the <c>dead_letter</c> strategy, a poison record, a version-gated record — is committed and dropped with exactly one
/// <see cref="System.Diagnostics.Trace.TraceWarning(string)"/> record (<c>reason</c>, <c>meta_id</c>, <c>trace_id</c>,
/// <c>queue</c>, <c>attempts</c>); the <c>dead_letter</c> strategy never writes while the DLQ is off. An unknown URN
/// under <c>fail</c> is redelivered (not committed) only until <see cref="KafkaConsumerOptions.MaxTries"/> deliveries are
/// counted (the record's <c>bq-attempts</c> plus the deliveries this consumer has seen at that offset), so the
/// partition is never stuck on it. <c>delete</c> and a retry below the cap do not warn. A handler failure with no retry
/// tiers is redelivered in place (not raised, not republished, not dead-lettered on the first failure) under the same bound and,
/// at <see cref="KafkaConsumerOptions.MaxTries"/>, goes to <c>&lt;topic&gt;.dlq</c> or, with no DLQ, ends in the
/// <c>reason=exhausted</c> drop; a <c>release</c> without tiers still raises.
/// </para>
/// </summary>
public sealed class KafkaConsumer
{
    private readonly IConsumer<byte[], byte[]> _consumer;
    private readonly IReadOnlyDictionary<string, BabelHandler> _handlers;
    private readonly KafkaConsumerOptions _options;

    // Set when a seek-back has been attempted for the record being handled, so the PollAsync safety net does
    // not seek (or wrap a seek failure) a second time. The consumer is single-threaded, like IConsumer itself.
    private bool _seekBackAttempted;

    // Deliveries of a record this consumer redelivers in place (ADR-0044 decision 3): an unknown URN under `fail`, and a
    // handler failure with no retry tiers and no DLQ. Kafka redelivers in place after the seek-back, so the bound is
    // counted per topic/partition/offset. Resets on restart.
    private readonly DeliveryCounter _redeliveries = new();

    public KafkaConsumer(
        IConsumer<byte[], byte[]> consumer,
        IReadOnlyDictionary<string, BabelHandler> handlers,
        KafkaConsumerOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(consumer);
        ArgumentNullException.ThrowIfNull(handlers);
        _consumer = consumer;
        _handlers = handlers;
        _options = options ?? new KafkaConsumerOptions();
    }

    /// <summary>Consume one record (up to the poll timeout), route + settle it. Returns 1, or 0 on timeout.</summary>
    public async Task<int> PollAsync(CancellationToken cancellationToken = default)
    {
        var result = _consumer.Consume(_options.PollTimeout);
        if (result?.Message is null)
        {
            return 0;
        }
        _seekBackAttempted = false;
        try
        {
            await HandleAsync(result, cancellationToken).ConfigureAwait(false);
        }
#pragma warning disable CA1031 // Any settlement failure must rewind the unsettled record, whatever the cause.
        catch (Exception error) when (!_seekBackAttempted)
#pragma warning restore CA1031
        {
            // The record was neither committed nor parked: rewind so a restarted loop resumes at THIS offset
            // instead of at the next record (whose cumulative commit would silently skip it).
            SeekBack(result, error);
            throw;
        }
        return 1;
    }

    /// <summary>Poll until <paramref name="cancellationToken"/> is cancelled.</summary>
    public async Task RunAsync(CancellationToken cancellationToken = default)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            await PollAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// The <c>bq-schema-version</c> header as UTF-8, or null when it is absent <b>or carries a null value</b>
    /// (Kafka allows null header values; a null value counts as "absent" and falls through to the decode path).
    /// </summary>
    private static string? ReadSchemaVersionHeader(Headers? headers)
        => headers is not null && headers.TryGetLastBytes(KafkaHeaders.SchemaVersion, out var bytes) && bytes is not null
            ? Encoding.UTF8.GetString(bytes)
            : null;

    private async Task HandleAsync(ConsumeResult<byte[], byte[]> result, CancellationToken cancellationToken)
    {
        var headers = result.Message.Headers;

        // §6.7: version-gate on the bq-schema-version header before decoding the body. The value is
        // compared exactly as sent (no trimming), like the Pulsar/Go/Python/Node consumers (GR-5).
        var declaredVersion = ReadSchemaVersionHeader(headers);
        if (declaredVersion is not null && !IsBlankSchemaVersion(declaredVersion)
            && !string.Equals(
                declaredVersion,
                EnvelopeCodec.SchemaVersion.ToString(CultureInfo.InvariantCulture),
                StringComparison.Ordinal))
        {
            // The body is deliberately not decoded, so OnError gets an empty envelope. The raw record goes
            // to the DLQ (same path as a poison body) and the offset is committed. Settle FIRST, report
            // afterwards: a throwing OnError must never bypass the commit / seek-back (it is isolated below).
            var rejected = new BabelQueueException(
                $"Rejected a Kafka record: unsupported {KafkaHeaders.SchemaVersion} header '{declaredVersion}' "
                + $"(supported: {EnvelopeCodec.SchemaVersion}); body not decoded.");
            try
            {
                await DeadLetterRawAsync(result, cancellationToken).ConfigureAwait(false);
            }
#pragma warning disable CA1031 // A failed DLQ write must rewind the record, whatever the cause.
            catch (Exception dlqError) when (dlqError is not OperationCanceledException)
#pragma warning restore CA1031
            {
                // The gated record could not be parked. Do NOT commit: Consume() already advanced the
                // in-memory position, and a later record's cumulative commit would skip this one. Seek back
                // to its offset so the next poll redelivers it (it never reaches a handler: the gate rejects
                // it again), report, and back off for one poll interval so a persistent failure doesn't spin.
                await RewindAfterDeadLetterFailureAsync(result, rejected, dlqError, cancellationToken).ConfigureAwait(false);
                return;
            }
            Commit(result);
            SafeReport(rejected, EmptyEnvelope(), result);
            return;
        }

        // Undecodable / poison body (§6.5): dead-letter it WRAPPED (reason "poison"), as the Go reference does, with
        // the record key unchanged. Invalid UTF-8 is poison too (a lenient decoder would hand a corrupted payload
        // to a handler); the wrapper then carries the exact bytes as base64 with "raw_encoding": "base64" (ADR-0035).
        // Settle FIRST, report afterwards (as on the schema-version gate): a throwing OnError must never bypass
        // the DLQ write / commit, or the record would be redelivered and fail forever. A failed write seeks back
        // without committing, like every other poison record.
        var body = StrictBody(result);
        var undecodable = body is null
            ? new BabelQueueException("Rejected a Kafka record: the body is not valid UTF-8.")
            : DecodeFailure(body);
        if (undecodable is not null)
        {
            await SettlePoisonAsync(result, undecodable, EmptyEnvelope(), cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        // The shape scan accepts everything Go's typed Decode accepts, but the core codec is stricter in places
        // (e.g. a lone surrogate escape it cannot carry). Whatever it throws, the record is poison: it must be parked,
        // never allowed to escape PollAsync (a seek-back + redelivery would wedge the partition on it forever).
        Envelope envelope;
        try
        {
            envelope = Reconcile(EnvelopeCodec.Decode(body!), headers);
        }
#pragma warning disable CA1031 // Any decode failure is poison (Go parity), whatever its type.
        catch (Exception decodeError) when (decodeError is not OperationCanceledException)
#pragma warning restore CA1031
        {
            await SettlePoisonAsync(
                result,
                decodeError as BabelQueueException ?? new BabelQueueException("Undecodable BabelQueue body: " + decodeError.Message, decodeError),
                EmptyEnvelope(),
                cancellationToken).ConfigureAwait(false);
            return;
        }

        var urn = KafkaHeaders.GetString(headers, KafkaHeaders.Job) ?? EnvelopeCodec.Urn(envelope);
        if (urn.Length == 0)
        {
            // ADR-0034 §10 / ADR-0032 §6: a body with no valid job/urn identity (and no bq-job header) has the same fate
            // as an undecodable one on Kafka: parked in <topic>.dlq with reason "poison", the handler is never called.
            await SettlePoisonAsync(
                result,
                new BabelQueueException("Undecodable BabelQueue body: neither 'job' nor 'urn' is a valid identity."),
                EmptyEnvelope(),
                cancellationToken).ConfigureAwait(false);
            return;
        }
        if (!_handlers.TryGetValue(urn, out var handler))
        {
            await OnUnknownUrnAsync(result, envelope, urn, cancellationToken).ConfigureAwait(false);
            return;
        }

        try
        {
            await handler(envelope, result, cancellationToken).ConfigureAwait(false);
            Commit(result);
        }
#pragma warning disable CA1031 // The consume loop must survive any handler exception.
        catch (Exception error)
#pragma warning restore CA1031
        {
            if (!(_options.RetryTopics?.HasTiers ?? false))
            {
                await SettleHandlerFailureInPlaceAsync(result, envelope, error, cancellationToken).ConfigureAwait(false);
                return;
            }

            // Settle FIRST (retry republish / DLQ), report afterwards: a throwing OnError must never bypass
            // the settlement, or the record would be redelivered to the failing handler forever.
            try
            {
                await RetryOrDeadLetterAsync(result, envelope, error, cancellationToken).ConfigureAwait(false);
                Commit(result);
            }
#pragma warning disable CA1031 // Seek back, then report the handler failure, whatever the settlement failure was.
            catch (Exception settleError)
#pragma warning restore CA1031
            {
                SeekBackThenReport(result, settleError, error, envelope);
                throw;
            }
            SafeReport(error, envelope, result);
        }
    }

    private async Task RewindAfterDeadLetterFailureAsync(
        ConsumeResult<byte[], byte[]> result, Exception rejected, Exception dlqError, CancellationToken cancellationToken)
    {
        SeekBack(result, dlqError);

        // The rewind is done; only now run the (isolated) callbacks.
        SafeReport(rejected, EmptyEnvelope(), result);
        SafeReport(
            new BabelQueueException(
                $"Failed to dead-letter a schema-version-gated Kafka record {result.Topic}[{result.Partition.Value}]"
                + $"@{result.Offset.Value}; rewound for redelivery, not committed.",
                dlqError),
            EmptyEnvelope(),
            result);
        try
        {
            await Task.Delay(_options.PollTimeout, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Shutting down: the rewind already happened, nothing to commit.
        }
    }

    /// <summary>
    /// Seeks the consumer back to <paramref name="result"/>'s own offset (nothing was committed for it).
    /// If the seek itself fails, throws a <see cref="BabelQueueException"/> carrying both the original
    /// <paramref name="cause"/> and the seek error, naming the record so it can be recovered by hand.
    /// </summary>
    private void SeekBack(ConsumeResult<byte[], byte[]> result, Exception cause)
    {
        _seekBackAttempted = true;
        try
        {
            _consumer.Seek(result.TopicPartitionOffset);
        }
#pragma warning disable CA1031 // Surface the seek failure together with the original failure.
        catch (Exception seekError)
#pragma warning restore CA1031
        {
            throw new BabelQueueException(
                $"Kafka seek back to {result.Topic}[{result.Partition.Value}]@{result.Offset.Value} failed after a "
                + "settlement failure; the unsettled record may be skipped by a later commit on this partition.",
                new AggregateException(cause, seekError));
        }
    }

    /// <summary>
    /// Settlement failed (the DLQ / retry write or the commit): rewind the record first, then hand the original
    /// <paramref name="reported"/> error to <see cref="KafkaConsumerOptions.OnError"/>. The report runs even when the
    /// seek itself fails, and the caller rethrows the settlement failure (or this method throws the seek failure).
    /// </summary>
    private void SeekBackThenReport(
        ConsumeResult<byte[], byte[]> result, Exception settleError, Exception reported, Envelope envelope)
    {
        try
        {
            SeekBack(result, settleError);
        }
        finally
        {
            SafeReport(reported, envelope, result);
        }
    }

    private static Envelope EmptyEnvelope() => new(null, null, null, null, 0, null);

    /// <summary>
    /// Invokes <see cref="KafkaConsumerOptions.OnError"/> on every settlement path (schema-version gate, invalid
    /// UTF-8 body, undecodable body, handler failure, unknown URN), where it must not be able to disturb
    /// settlement: a throwing callback is swallowed (there is no safer sink than the consumer itself) so the
    /// already-performed commit / seek-back stands and the loop keeps running.
    /// </summary>
    private void SafeReport(Exception error, Envelope envelope, ConsumeResult<byte[], byte[]> result)
    {
        try
        {
            _options.OnError?.Invoke(error, envelope, result);
        }
#pragma warning disable CA1031 // A misbehaving observer must not bypass the gate's commit / seek-back.
        catch (Exception)
#pragma warning restore CA1031
        {
        }
    }

    /// <summary>
    /// True when the declared schema version is empty or consists <b>only</b> of ASCII whitespace
    /// (space, <c>\t</c>, <c>\n</c>, U+000B, <c>\f</c>, <c>\r</c>). Anything else (NBSP, U+0085, U+FEFF, …)
    /// is <b>not</b> blank, unlike <see cref="string.IsNullOrWhiteSpace"/>.
    /// </summary>
    private static bool IsBlankSchemaVersion(string value)
    {
        foreach (var c in value)
        {
            if (c != ' ' && (c < '\t' || c > '\r'))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary><c>bq-attempts</c> header is authoritative; the body <c>Attempts</c> is the fallback.</summary>
    private static Envelope Reconcile(Envelope envelope, Headers headers)
    {
        var attempts = KafkaHeaders.GetInt(headers, KafkaHeaders.Attempts, envelope.Attempts);
        return attempts == envelope.Attempts ? envelope : envelope with { Attempts = attempts };
    }

    private async Task OnUnknownUrnAsync(ConsumeResult<byte[], byte[]> result, Envelope envelope, string urn, CancellationToken cancellationToken)
    {
        switch (_options.UnknownUrn)
        {
            case UnknownUrnStrategy.Delete:
                Commit(result);
                return;
            case UnknownUrnStrategy.DeadLetter:
                await DeadLetterAsync(envelope, result, "unknown_urn", null, TerminalDropReason.DeadLetterDisabled, envelope.Attempts, envelope.Attempts, cancellationToken)
                    .ConfigureAwait(false);
                Commit(result);
                return;
            case UnknownUrnStrategy.Release:
                await RepublishRetryAsync(result, envelope, cancellationToken).ConfigureAwait(false);
                Commit(result);
                return;
            default:
                await FailUnknownUrnAsync(result, envelope, urn, cancellationToken).ConfigureAwait(false);
                return;
        }
    }

    /// <summary>
    /// <c>fail</c> (ADR-0044 decision 3): surface and do NOT commit, so PollAsync seeks back and the record redelivers on
    /// the next poll, but only until <see cref="KafkaConsumerOptions.MaxTries"/> deliveries are counted (the
    /// <c>bq-attempts</c> the record carries plus the deliveries seen at this offset by this consumer). At the cap the
    /// record goes to <c>&lt;topic&gt;.dlq</c> (<c>reason: unknown_urn</c>) or, with no DLQ, is dropped with a warning
    /// (<c>reason=unknown_urn</c>), and the offset is committed, so the partition is never stuck on it.
    /// </summary>
    private async Task FailUnknownUrnAsync(ConsumeResult<byte[], byte[]> result, Envelope envelope, string urn, CancellationToken cancellationToken)
    {
        var key = new DeliveryKey(result.Topic, result.Partition.Value, result.Offset.Value);
        var seen = _redeliveries.Increment(key);
        var counted = Math.Max(envelope.Attempts, 0) + seen; // a negative bq-attempts must not lift the bound
        if (counted < _options.MaxTries)
        {
            SafeReport(new UnknownUrnException(urn), envelope, result);
            throw new UnknownUrnException(urn);
        }

        var error = new UnknownUrnException(urn);
        try
        {
            await DeadLetterAsync(envelope, result, "unknown_urn", error, TerminalDropReason.UnknownUrn, counted, counted, cancellationToken)
                .ConfigureAwait(false);
            Commit(result);
            _redeliveries.Remove(key);
        }
#pragma warning disable CA1031 // Seek back, then report the unknown URN, whatever the settlement failure was.
        catch (Exception settleError)
#pragma warning restore CA1031
        {
            SeekBackThenReport(result, settleError, error, envelope);
            throw;
        }

        SafeReport(error, envelope, result);
    }

    /// <summary>
    /// A handler failure with <b>no retry tiers</b> (ADR-0044 decision 3, owner decisions 2026-12-05): nothing is raised
    /// and nothing is republished. The record is redelivered in place (rewound, not committed) until the deliveries
    /// counted at this offset (the <c>bq-attempts</c> it carries plus the deliveries this consumer has seen, the first
    /// included) reach <see cref="KafkaConsumerOptions.MaxTries"/>. At the cap the record is dead-lettered to
    /// <c>&lt;topic&gt;.dlq</c> (<c>reason: failed</c>) and the offset committed or, with no DLQ topic, committed and dropped
    /// with one <c>reason=exhausted</c> warning, so the partition is never stuck on it. A failed DLQ write or commit rewinds
    /// the record and keeps the count. <see cref="KafkaConsumerOptions.OnError"/> receives the handler error on every
    /// delivery, after the rewind / settle.
    /// </summary>
    private async Task SettleHandlerFailureInPlaceAsync(
        ConsumeResult<byte[], byte[]> result, Envelope envelope, Exception error, CancellationToken cancellationToken)
    {
        var key = new DeliveryKey(result.Topic, result.Partition.Value, result.Offset.Value);
        var counted = Math.Max(envelope.Attempts, 0) + _redeliveries.Increment(key);
        if (counted < _options.MaxTries)
        {
            SeekBackThenReport(result, error, error, envelope);
            return;
        }

        try
        {
            // dead_letter.attempts carries the counted value (the attempts the cap was compared with), like the Java consumer.
            await DeadLetterAsync(envelope, result, "failed", error, TerminalDropReason.Exhausted, counted, counted, cancellationToken)
                .ConfigureAwait(false);
            Commit(result);
            _redeliveries.Remove(key);
        }
#pragma warning disable CA1031 // Seek back, then report the handler failure, whatever the settlement failure was.
        catch (Exception settleError)
#pragma warning restore CA1031
        {
            SeekBackThenReport(result, settleError, error, envelope);
            throw;
        }

        SafeReport(error, envelope, result);
    }

    private async Task RetryOrDeadLetterAsync(ConsumeResult<byte[], byte[]> result, Envelope envelope, Exception error, CancellationToken cancellationToken)
    {
        // Called only with retry tiers: without them SettleHandlerFailureInPlaceAsync bounds the retry in place instead.
        var counted = envelope.Attempts + 1;
        if (counted < _options.MaxTries)
        {
            await RepublishRetryAsync(result, envelope, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            await DeadLetterAsync(envelope, result, "failed", error, TerminalDropReason.Exhausted, counted, envelope.Attempts, cancellationToken)
                .ConfigureAwait(false);
        }
    }

    private async Task RepublishRetryAsync(ConsumeResult<byte[], byte[]> result, Envelope envelope, CancellationToken cancellationToken)
    {
        var topics = _options.RetryTopics;
        if (topics is null || !topics.HasTiers)
        {
            throw new BabelQueueException("Kafka retry/release requires retry topics; none are configured.");
        }
        var tier = topics.TierForAttempt(envelope.Attempts);
        var bumped = envelope with { Attempts = envelope.Attempts + 1 };
        var headers = KafkaHeaders.Project(bumped);
        KafkaHeaders.Add(headers, KafkaHeaders.Delay, ((long)tier.Delay.TotalMilliseconds).ToString(System.Globalization.CultureInfo.InvariantCulture));
        KafkaHeaders.Add(headers, KafkaHeaders.OriginalTopic, OriginalTopic(result));
        KafkaHeaders.CarryTrace(headers, result.Message.Headers);
        await ProduceAsync(tier.Topic, result.Message.Key, bumped, headers, cancellationToken).ConfigureAwait(false);
    }

    private async Task DeadLetterAsync(
        Envelope envelope,
        ConsumeResult<byte[], byte[]> result,
        string reason,
        Exception? error,
        string dropReason,
        int attempts,
        int recordedAttempts,
        CancellationToken cancellationToken)
    {
        // `attempts` is the counted value for the terminal-drop log; `recordedAttempts` is what dead_letter.attempts carries.
        var dlq = _options.RetryTopics?.DlqTopic;
        if (dlq is null)
        {
            // Dead-lettering disabled → degrade to commit-and-drop, a terminal drop that is never silent (ADR-0044).
            WarnTerminalDrop(dropReason, result, envelope.Meta?.Id, envelope.TraceId, attempts);
            return;
        }
        var original = OriginalTopic(result);
        var annotated = DeadLetters.Annotate(
            envelope, reason, original, recordedAttempts, ReplaceLoneSurrogates(error?.Message), ReplaceLoneSurrogates(error?.GetType().FullName));
        var headers = KafkaHeaders.Project(annotated);
        KafkaHeaders.Add(headers, KafkaHeaders.OriginalTopic, original);
        KafkaHeaders.CarryTrace(headers, result.Message.Headers);
        await ProduceAsync(dlq, result.Message.Key, annotated, headers, cancellationToken).ConfigureAwait(false);
        NotifyDeadLetter(SourceQueue(envelope, original), dlq, reason);
    }

    private async Task SettlePoisonAsync(
        ConsumeResult<byte[], byte[]> result, Exception cause, Envelope envelope, CancellationToken cancellationToken)
    {
        try
        {
            await DeadLetterPoisonAsync(result, cause, cancellationToken).ConfigureAwait(false);
            Commit(result);
        }
#pragma warning disable CA1031 // Seek back, then report the rejection, whatever the settlement failure was.
        catch (Exception settleError)
#pragma warning restore CA1031
        {
            SeekBackThenReport(result, settleError, cause, envelope);
            throw;
        }
        SafeReport(cause, envelope, result);
    }

    /// <summary>
    /// Why <paramref name="body"/> is not a decodable BabelQueue envelope, or null when it is: exactly the bodies the
    /// Go reference's typed <c>Decode</c> rejects (see <see cref="EnvelopeShape"/>). A well-typed object that merely
    /// fails <see cref="EnvelopeCodec.Accepts"/> is not undecodable.
    /// </summary>
    internal static BabelQueueException? DecodeFailure(string body) => EnvelopeShape.Violation(body);

    private static readonly JsonWriterOptions PoisonWriterOptions = new()
    {
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        Indented = false,
    };

    /// <summary>
    /// The poison DLQ record (ADR-0035): a body that is a strict JSON object without a top-level <c>dead_letter</c>
    /// key is spliced byte for byte (no value is re-encoded); anything else is carried as <c>raw</c> (plain text when
    /// valid UTF-8, otherwise base64 plus <c>raw_encoding: "base64"</c>). The <c>dead_letter</c> block has reason
    /// <c>poison</c>.
    /// </summary>
    internal static byte[] PoisonBody(byte[] body, string? error, string? exception, long failedAt, string originalQueue, int attempts)
    {
        using var stream = new MemoryStream();
        using (var writer = new Utf8JsonWriter(stream, PoisonWriterOptions))
        {
            writer.WriteStartObject();
            writer.WriteString("reason", "poison");
            error = ReplaceLoneSurrogates(error);
            exception = ReplaceLoneSurrogates(exception);
            if (error is null) { writer.WriteNull("error"); } else { writer.WriteString("error", error); }
            if (exception is null) { writer.WriteNull("exception"); } else { writer.WriteString("exception", exception); }
            writer.WriteNumber("failed_at", failedAt);
            writer.WriteString("original_queue", originalQueue);
            writer.WriteNumber("attempts", attempts);
            writer.WriteString("lang", EnvelopeCodec.SourceLang);
            writer.WriteEndObject();
        }
        return PoisonRecord.Build(body, Encoding.UTF8.GetString(stream.ToArray()));
    }

    private async Task DeadLetterPoisonAsync(ConsumeResult<byte[], byte[]> result, Exception cause, CancellationToken cancellationToken)
    {
        var dlq = _options.RetryTopics?.DlqTopic;
        var attempts = Math.Max(KafkaHeaders.GetInt(result.Message.Headers, KafkaHeaders.Attempts, 0), 0);
        if (dlq is null)
        {
            // Dead-lettering disabled → degrade to commit-and-drop, logged (ADR-0044).
            var (metaId, traceId) = BodyIdentifiers(result.Message.Value);
            WarnTerminalDrop(TerminalDropReason.DeadLetterDisabled, result, metaId, traceId, attempts);
            return;
        }
        RequireProducer();
        var original = OriginalTopic(result);
        var record = PoisonBody(result.Message.Value ?? Array.Empty<byte>(), cause.Message, cause.GetType().FullName, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), original, attempts);
        Headers headers;
        try
        {
            headers = KafkaHeaders.Project(EnvelopeCodec.Decode(Encoding.UTF8.GetString(record), static _ => { }));
        }
#pragma warning disable CA1031 // Header projection is best-effort: the poison record must be parked regardless.
        catch (Exception)
#pragma warning restore CA1031
        {
            headers = new Headers();
        }
        KafkaHeaders.Add(headers, KafkaHeaders.OriginalTopic, original);
        KafkaHeaders.CarryTrace(headers, result.Message.Headers);
        var message = new Message<byte[], byte[]>
        {
            Key = result.Message.Key,
            Value = record,
            Headers = headers,
            Timestamp = new Timestamp(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), TimestampType.CreateTime),
        };
        await _options.Producer!.ProduceAsync(dlq, message, cancellationToken).ConfigureAwait(false);
        NotifyDeadLetter(original, dlq, "poison");
    }

    private async Task DeadLetterRawAsync(ConsumeResult<byte[], byte[]> result, CancellationToken cancellationToken)
    {
        var dlq = _options.RetryTopics?.DlqTopic;
        if (dlq is null)
        {
            // A version-gated record with dead-lettering off: committed and dropped, logged (ADR-0044).
            var (metaId, traceId) = BodyIdentifiers(result.Message.Value);
            WarnTerminalDrop(TerminalDropReason.DeadLetterDisabled, result, metaId, traceId, null);
            return;
        }
        RequireProducer();
        var message = new Message<byte[], byte[]>
        {
            Key = result.Message.Key,
            Value = result.Message.Value,
            Headers = result.Message.Headers,
            Timestamp = new Timestamp(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), TimestampType.CreateTime),
        };
        await _options.Producer!.ProduceAsync(dlq, message, cancellationToken).ConfigureAwait(false);
        // A raw body is never decoded: no meta.queue, and no dead_letter.reason was written.
        NotifyDeadLetter(OriginalTopic(result), dlq, string.Empty);
    }

    /// <summary>
    /// The text with every unpaired UTF-16 surrogate replaced by U+FFFD. The error message and exception name of a
    /// dead-letter record come from host strings (a handler exception message can carry one); the DLQ record must never
    /// depend on how the encoder treats them, or an encode failure would leave the record undeliverable (ADR-0045 spirit:
    /// the wire never carries an unpaired surrogate).
    /// </summary>
    internal static string? ReplaceLoneSurrogates(string? value)
    {
        if (value is null)
        {
            return null;
        }

        StringBuilder? scrubbed = null;
        for (var i = 0; i < value.Length; i++)
        {
            var c = value[i];
            if (char.IsHighSurrogate(c) && i + 1 < value.Length && char.IsLowSurrogate(value[i + 1]))
            {
                scrubbed?.Append(c).Append(value[i + 1]);
                i++;
            }
            else if (char.IsSurrogate(c))
            {
                scrubbed ??= new StringBuilder(value, 0, i, value.Length);
                scrubbed.Append('\uFFFD');
            }
            else
            {
                scrubbed?.Append(c);
            }
        }

        return scrubbed?.ToString() ?? value;
    }

    /// <summary>The <c>reason</c> values of the ADR-0044 terminal-drop warning.</summary>
    private static class TerminalDropReason
    {
        public const string Exhausted = "exhausted";
        public const string UnknownUrn = "unknown_urn";
        public const string DeadLetterDisabled = "dead_letter_disabled";
    }

    /// <summary>
    /// The terminal-drop warning (ADR-0044 decision 2): exactly one <see cref="Trace.TraceWarning(string)"/> record of
    /// <c>key=value</c> pairs. <c>meta_id</c> / <c>trace_id</c> are empty when the body is not an envelope, <c>attempts</c>
    /// is left out when unknown. A failing trace listener never reaches the settle path.
    /// </summary>
    private static void WarnTerminalDrop(
        string reason, ConsumeResult<byte[], byte[]> result, string? metaId, string? traceId, int? attempts)
    {
        var message = string.Create(
            CultureInfo.InvariantCulture,
            $"BabelQueue.Kafka: terminal drop, no dead-letter topic is configured: reason={reason} meta_id={metaId} "
            + $"trace_id={traceId} queue={OriginalTopic(result)}");
        if (attempts is int counted)
        {
            message = string.Create(CultureInfo.InvariantCulture, $"{message} attempts={counted}");
        }

        try
        {
            Trace.TraceWarning(message);
        }
#pragma warning disable CA1031 // A failing warning sink must never reach the settle path.
        catch (Exception)
#pragma warning restore CA1031
        {
        }
    }

    /// <summary>
    /// <c>meta.id</c> and <c>trace_id</c> of a body that is a JSON object carrying them as strings, else empty strings
    /// (a poison or version-gated body is not necessarily an envelope).
    /// </summary>
    private static (string MetaId, string TraceId) BodyIdentifiers(byte[]? value)
    {
        if (value is null || value.Length == 0)
        {
            return (string.Empty, string.Empty);
        }

        try
        {
            using var document = JsonDocument.Parse(value);
            var root = document.RootElement;
            if (root.ValueKind != JsonValueKind.Object)
            {
                return (string.Empty, string.Empty);
            }

            var metaId = root.TryGetProperty("meta", out var meta) && meta.ValueKind == JsonValueKind.Object
                && meta.TryGetProperty("id", out var id) && id.ValueKind == JsonValueKind.String
                    ? id.GetString()
                    : null;
            var traceId = root.TryGetProperty("trace_id", out var trace) && trace.ValueKind == JsonValueKind.String
                ? trace.GetString()
                : null;
            return (metaId ?? string.Empty, traceId ?? string.Empty);
        }
#pragma warning disable CA1031 // Best-effort: a body that cannot be read for ids is logged with empty ones.
        catch (Exception)
#pragma warning restore CA1031
        {
            return (string.Empty, string.Empty);
        }
    }

    private readonly record struct DeliveryKey(string Topic, int Partition, long Offset);

    /// <summary>
    /// Per-offset delivery counts, bounded to <see cref="Capacity"/> entries (the oldest is forgotten first). Consumed from
    /// the single consumer thread only.
    /// </summary>
    private sealed class DeliveryCounter
    {
        private const int Capacity = 10_000;
        private readonly Dictionary<DeliveryKey, (int Count, LinkedListNode<DeliveryKey> Node)> _entries = new();
        private readonly LinkedList<DeliveryKey> _order = new(); // most recently seen last

        public int Increment(DeliveryKey key)
        {
            var count = 1;
            if (_entries.TryGetValue(key, out var existing))
            {
                count = existing.Count + 1;
                _order.Remove(existing.Node);
            }

            _entries[key] = (count, _order.AddLast(key));
            if (_entries.Count > Capacity)
            {
                var oldest = _order.First!;
                _order.RemoveFirst();
                _entries.Remove(oldest.Value);
            }

            return count;
        }

        public void Remove(DeliveryKey key)
        {
            if (_entries.Remove(key, out var existing))
            {
                _order.Remove(existing.Node);
            }
        }
    }

    /// <summary>
    /// Reports a DLQ write the broker just confirmed (ADR-0039 section 5.1). Goes through
    /// <see cref="DeadLetterObservers.NotifySafely"/>, so an observer failure can never change the settle outcome.
    /// </summary>
    private void NotifyDeadLetter(string queue, string deadLetterQueue, string reason)
        => _options.DeadLetterObserver.NotifySafely(new DeadLetterEvent(queue, deadLetterQueue, reason));

    /// <summary><c>meta.queue</c> when the envelope carries one, else the topic the record was consumed from.</summary>
    private static string SourceQueue(Envelope envelope, string fallback)
        => string.IsNullOrWhiteSpace(envelope.Meta?.Queue) ? fallback : envelope.Meta!.Queue!;

    // The source record's key is carried unchanged (null stays null, empty stays empty, nothing is synthesised) so a
    // keyed stream keeps its key across retry tiers and the DLQ.
    private async Task ProduceAsync(string topic, byte[]? key, Envelope envelope, Headers headers, CancellationToken cancellationToken)
    {
        RequireProducer();
        var message = new Message<byte[], byte[]>
        {
            Key = key!,
            Value = Encoding.UTF8.GetBytes(EnvelopeCodec.Encode(envelope)),
            Headers = headers,
            Timestamp = new Timestamp(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), TimestampType.CreateTime),
        };
        await _options.Producer!.ProduceAsync(topic, message, cancellationToken).ConfigureAwait(false);
    }

    private void Commit(ConsumeResult<byte[], byte[]> result) => _consumer.Commit(result);

    // Strict UTF-8 (no BOM emission, throws on invalid bytes) instead of Encoding.UTF8's silent U+FFFD replacement.
    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    /// <summary>The record value as a string, "" for a null value, or null when it is not valid UTF-8.</summary>
    private static string? StrictBody(ConsumeResult<byte[], byte[]> result)
    {
        if (result.Message.Value is not { } v)
        {
            return string.Empty;
        }
        try
        {
            return StrictUtf8.GetString(v);
        }
        catch (DecoderFallbackException)
        {
            return null;
        }
    }

    private static string OriginalTopic(ConsumeResult<byte[], byte[]> result) =>
        KafkaHeaders.GetString(result.Message.Headers, KafkaHeaders.OriginalTopic) ?? result.Topic;

    private void RequireProducer()
    {
        if (_options.Producer is null)
        {
            throw new BabelQueueException("This Kafka consumer needs a producer to republish (retry/DLQ).");
        }
    }
}
