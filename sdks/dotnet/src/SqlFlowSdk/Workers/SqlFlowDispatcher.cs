
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

using Microsoft.Extensions.Logging;
using SqlFlowSdk.Core;
using System.Collections.Concurrent;
using System.Threading.Channels;
using System.Threading.RateLimiting;

namespace SqlFlowSdk.Workers;

public sealed class SqlFlowDispatcher : ISqlFlowDispatcher
{
    private readonly ISqlFlow _client;
    private readonly IQueueSignalListener _signals;
    private readonly QueueSignalOptions _signalOptions;
    private readonly ILogger<SqlFlowDispatcher> _logger;

    private readonly ConcurrentDictionary<string, byte> _activeQueues =
        new(StringComparer.Ordinal);

    public SqlFlowDispatcher(
        ISqlFlow client,
        IQueueSignalListener signals,
        QueueSignalOptions signalOptions,
        ILogger<SqlFlowDispatcher> logger)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(signals);
        ArgumentNullException.ThrowIfNull(signalOptions);
        ArgumentNullException.ThrowIfNull(logger);

        signalOptions.Validate();

        _client = client;
        _signals = signals;
        _signalOptions = signalOptions;
        _logger = logger;
    }

    private static string GetActiveKey(WorkerOptions options) => $"{options.TenantId}:{options.Queue}";

    public async Task RunWorkerAsync(
        WorkerOptions options,
        CancellationToken cancellationToken)
    {
        ValidateOptions(options);

        string activeKey = GetActiveKey(options);

        if (!_activeQueues.TryAdd(activeKey, 0))
        {
            throw new InvalidOperationException(
                $"A worker for tenant '{options.TenantId}' and queue '{options.Queue}' is already running.");
        }

        try
        {
            _signals.RegisterQueue(options.TenantId, options.Queue);

            await RunQueueAsync(options, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _activeQueues.TryRemove(activeKey, out _);

            // Best-effort release of remaining claims so runs become available
            // again immediately instead of waiting for the claim lease to expire.
            // Use CancellationToken.None: the worker's token is already cancelled.
            try
            {
                await _client.ReleaseWorkerClaimsAsync(
                        options.TenantId,
                        options.Queue,
                        options.WorkerId,
                        CancellationToken.None)
                    .ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(
                    ex,
                    "Failed to release worker claims for tenant {TenantId}, queue {Queue}, worker {WorkerId}.",
                    options.TenantId,
                    options.Queue,
                    options.WorkerId);
            }
        }
    }

    private async Task RunQueueAsync(
        WorkerOptions options,
        CancellationToken cancellationToken)
    {
        RateLimiter? rateLimiter = CreateRateLimiter(options);

        int capacity = options.Concurrency;

        Channel<ClaimedTask> executionQueue = Channel.CreateBounded<ClaimedTask>(new BoundedChannelOptions(capacity)
        {
            SingleWriter = true,
            SingleReader = capacity == 1,
            FullMode = BoundedChannelFullMode.Wait,
            AllowSynchronousContinuations = false
        });

        using SemaphoreSlim availableCapacity = new(capacity, capacity);

        Task producer = ProduceAsync(
            options,
            rateLimiter,
            executionQueue.Writer,
            availableCapacity,
            cancellationToken);

        Task[] consumers = Enumerable
            .Range(0, capacity)
            .Select(_ => ConsumeAsync(
                options,
                executionQueue.Reader,
                availableCapacity,
                cancellationToken))
            .ToArray();

        try
        {
            await producer.ConfigureAwait(false);
        }
        finally
        {
            executionQueue.Writer.TryComplete();
        }

        await Task.WhenAll(consumers).ConfigureAwait(false);
    }

    private async Task ProduceAsync(
        WorkerOptions options,
        RateLimiter? rateLimiter,
        ChannelWriter<ClaimedTask> writer,
        SemaphoreSlim availableCapacity,
        CancellationToken cancellationToken)
    {
        int maximumBatchSize = Math.Min(
            options.BatchSize ?? options.Concurrency,
            options.Concurrency);

        bool queueMayContainWork = true;

        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                if (!queueMayContainWork)
                {
                    TimeSpan delay = _signalOptions.ReconciliationInterval;
                    bool skipWait = false;

                    try
                    {
                        // Get the next available time for the queue from the database
                        DateTimeOffset? nextAvailableAt = await _client.GetNextAvailableAtAsync(options.TenantId, options.Queue, cancellationToken).ConfigureAwait(false);

                        // Calculate the time until the next job is available
                        if (nextAvailableAt.HasValue)
                        {
                            TimeSpan timeUntilNextJob = nextAvailableAt.Value - DateTimeOffset.UtcNow;
                            if (timeUntilNextJob <= TimeSpan.Zero)
                            {
                                // Work is already available: do not wait at all.
                                skipWait = true;
                            }
                            else if (timeUntilNextJob < delay)
                            {
                                // Use the smaller of the two delays (next job or reconciliation interval)
                                delay = timeUntilNextJob;
                            }
                        }
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        _logger.LogWarning(ex, "Failed to retrieve next available time for queue '{Queue}' on tenant '{Tenant}'. Falling back to default reconciliation interval.", options.Queue, options.TenantId);
                    }

                    // Reseliently wait for either a signal or the calculated delay, whichever comes first
                    if (!skipWait && delay > TimeSpan.Zero)
                    {
                        await _signals.WaitAsync(
                                options.TenantId,
                                options.Queue,
                                delay,
                                cancellationToken)
                            .ConfigureAwait(false);
                    }

                    queueMayContainWork = true;
                }

                await availableCapacity
                    .WaitAsync(cancellationToken)
                    .ConfigureAwait(false);

                int reservedSlots = 1;
                int submittedTasks = 0;

                try
                {
                    while (reservedSlots < maximumBatchSize && availableCapacity.Wait(0))
                    {
                        reservedSlots++;
                    }

                    if (rateLimiter is not null)
                    {
                        RateLimitLease lease = await rateLimiter
                            .AcquireAsync(reservedSlots, cancellationToken)
                            .ConfigureAwait(false);

                        if (!lease.IsAcquired)
                        {
                            availableCapacity.Release(reservedSlots);
                            continue;
                        }
                    }

                    IReadOnlyList<ClaimedTask> tasks =
                        (await _client.ClaimTasksAsync(
                                options.TenantId,
                                options.Queue,
                                options.WorkerId,
                                cancellationToken,
                                options.ClaimTimeout,
                                reservedSlots)
                            .ConfigureAwait(false))
                        .ToList();

                    int unusedSlots = reservedSlots - tasks.Count;

                    if (unusedSlots > 0)
                    {
                        availableCapacity.Release(unusedSlots);
                        reservedSlots -= unusedSlots;
                    }

                    foreach (ClaimedTask task in tasks)
                    {
                        await writer.WriteAsync(
                                task,
                                cancellationToken)
                            .ConfigureAwait(false);

                        submittedTasks++;
                    }

                    // No task was found. Wait for NOTIFY or smart polling reconciliation.
                    if (tasks.Count == 0)
                    {
                        queueMayContainWork = false;
                        continue;
                    }

                    // A full claim result means there may be more database
                    // work. Loop immediately, subject to available capacity.
                    queueMayContainWork = tasks.Count == maximumBatchSize;
                }
                catch
                {
                    int slotsNotSubmitted = reservedSlots - submittedTasks;

                    if (slotsNotSubmitted > 0)
                    {
                        availableCapacity.Release(slotsNotSubmitted);
                    }

                    throw;
                }
            }
            catch (OperationCanceledException)
                when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception exception)
            {
                ReportError(options, exception);
                queueMayContainWork = false;
            }
        }
    }

    private async Task ConsumeAsync(
        WorkerOptions options,
        ChannelReader<ClaimedTask> reader,
        SemaphoreSlim availableCapacity,
        CancellationToken cancellationToken)
    {
        try
        {
            await foreach (
                ClaimedTask task in
                reader.ReadAllAsync(cancellationToken)
                    .ConfigureAwait(false))
            {
                try
                {
                    await _client.ExecuteTaskAsync(
                            task,
                            options.TenantId,
                            options.Queue,
                            options.ClaimTimeout,
                            cancellationToken,
                            options.FatalOnLeaseTimeout)
                        .ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                    when (cancellationToken.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception exception)
                {
                    ReportError(options, exception);
                }
                finally
                {
                    // This wakes the producer if all execution slots
                    // were previously occupied.
                    availableCapacity.Release();
                }
            }
        }
        catch (OperationCanceledException)
            when (cancellationToken.IsCancellationRequested)
        {
            // Normal shutdown.
        }
    }

    private static RateLimiter? CreateRateLimiter(
    WorkerOptions options)
    {
        if (options.MaxTasksPerSecond is not > 0)
        {
            return null;
        }

        int burstSize =
            options.RateLimitBurstSize
            ?? options.MaxTasksPerSecond.Value;

        return new TokenBucketRateLimiter(
            new TokenBucketRateLimiterOptions
            {
                TokenLimit = burstSize,

                TokensPerPeriod =
                    options.MaxTasksPerSecond.Value,

                ReplenishmentPeriod =
                    TimeSpan.FromSeconds(1),

                AutoReplenishment = true,

                QueueProcessingOrder =
                    QueueProcessingOrder.OldestFirst,

                QueueLimit =
                    Math.Max(
                        options.Concurrency * 10,
                        100)
            });
    }

    private void ReportError(
        WorkerOptions options,
        Exception exception)
    {
        if (options.OnError is not null)
        {
            try
            {
                options.OnError(exception);
            }
            catch (Exception callbackException)
            {
                _logger.LogError(
                    callbackException,
                    "The worker error callback failed for tenant {TenantId}, queue {Queue}.",
                    options.TenantId, options.Queue);
            }

            return;
        }

        _logger.LogError(
            exception,
            "Worker error in tenant {TenantId}, queue {Queue}.",
            options.TenantId, options.Queue);
    }

    private static void ValidateOptions(
        WorkerOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.TenantId);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.Queue);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.WorkerId);

        if (options.Concurrency <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options.Concurrency),
                "Concurrency must be greater than zero.");
        }

        if (options.BatchSize is <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options.BatchSize),
                "BatchSize must be greater than zero.");
        }

        if (options.ClaimTimeout <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options.ClaimTimeout),
                "ClaimTimeout must be greater than zero.");
        }

        if (options.MaxTasksPerSecond.HasValue && options.MaxTasksPerSecond is <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options.MaxTasksPerSecond),
                "MaxTasksPerSecond must be greater than zero.");
        }

        if (options.MaxTasksPerSecond.HasValue && options.RateLimitBurstSize is <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options.RateLimitBurstSize),
                "RateLimitBurstSize must be greater than zero.");
        }
    }
}