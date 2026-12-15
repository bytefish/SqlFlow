using System.Collections.Concurrent;

using Microsoft.Extensions.Logging.Abstractions;

using SqlFlowSdk.Core;
using SqlFlowSdk.Workers;

namespace SqlFlowSdk.Tests;

[TestClass]
public class DispatcherAndRegistryTests
{
    private sealed class FakeSqlFlow : ISqlFlow
    {
        public ConcurrentBag<(string TenantId, string Queue, string WorkerId)> ReleasedClaims { get; } = new();

        public void RegisterTask(TaskRegistrationOptions options, TaskHandler handler) { }

        public Task CreateQueueAsync(string tenantId, string queueName, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task DropQueueAsync(string tenantId, string queueName, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task<IEnumerable<string>> ListQueuesAsync(string tenantId, CancellationToken cancellationToken)
            => Task.FromResult<IEnumerable<string>>(Array.Empty<string>());

        public Task<SpawnResult> SpawnAsync<TRequest>(SpawnOptions options, string jobName, TRequest request, CancellationToken cancellationToken)
            => Task.FromResult(new SpawnResult { TenantId = "tenant", TaskId = "t", RunId = "r", Attempt = 1 });

        public Task EmitEventAsync(EmitEventOptions options, string eventName, object? payload, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task CancelTaskAsync(CancelTaskOptions options, string taskId, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task<IEnumerable<ClaimedTask>> ClaimTasksAsync(string tenantId, string queue, string workerId, CancellationToken cancellationToken, int claimTimeout = 120, int batchSize = 1)
            => Task.FromResult<IEnumerable<ClaimedTask>>(Array.Empty<ClaimedTask>());

        public Task WorkBatchAsync(string tenantId, string queue, string workerId, CancellationToken cancellationToken, int claimTimeout = 120, int batchSize = 1) => Task.CompletedTask;

        public Task ExecuteTaskAsync(ClaimedTask task, string tenantId, string queue, int claimTimeout, CancellationToken cancellationToken, bool fatalOnLeaseTimeout = false) => Task.CompletedTask;

        public Task<DateTimeOffset?> GetNextAvailableAtAsync(string tenantId, string queue, CancellationToken cancellationToken)
            => Task.FromResult<DateTimeOffset?>(null);

        public Task ReleaseWorkerClaimsAsync(string tenantId, string queue, string workerId, CancellationToken cancellationToken)
        {
            ReleasedClaims.Add((tenantId, queue, workerId));
            return Task.CompletedTask;
        }
    }

    private sealed class FakeSignals : IQueueSignalListener
    {
        public void RegisterQueue(string tenantId, string queueName) { }

        public async ValueTask<bool> WaitAsync(string tenantId, string queueName, TimeSpan fallbackTimeout, CancellationToken cancellationToken)
        {
            await Task.Delay(fallbackTimeout, cancellationToken).ConfigureAwait(false);
            return false;
        }
    }

    private static WorkerOptions TestOptions(string workerId) => new()
    {
        WorkerId = workerId,
        TenantId = "tenant",
        Queue = "queue",
        Concurrency = 2,
        BatchSize = 1,
        ClaimTimeout = 30
    };

    [TestMethod]
    public async Task RunWorkerAsync_ReleasesWorkerClaimsOnShutdown()
    {
        var client = new FakeSqlFlow();
        var dispatcher = new SqlFlowDispatcher(
            client,
            new FakeSignals(),
            new QueueSignalOptions { ReconciliationInterval = TimeSpan.FromMilliseconds(50) },
            NullLogger<SqlFlowDispatcher>.Instance);

        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(500));

        await dispatcher.RunWorkerAsync(TestOptions("w1"), cts.Token);

        Assert.AreEqual(1, client.ReleasedClaims.Count);
        Assert.AreEqual(("tenant", "queue", "w1"), client.ReleasedClaims.Single());
    }

    [TestMethod]
    public async Task RunWorkerAsync_SecondWorkerForSameQueueThrows()
    {
        var client = new FakeSqlFlow();
        var dispatcher = new SqlFlowDispatcher(
            client,
            new FakeSignals(),
            new QueueSignalOptions { ReconciliationInterval = TimeSpan.FromMilliseconds(50) },
            NullLogger<SqlFlowDispatcher>.Instance);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        var first = dispatcher.RunWorkerAsync(TestOptions("w1"), cts.Token);

        await Assert.ThrowsExactlyAsync<InvalidOperationException>(
            () => dispatcher.RunWorkerAsync(TestOptions("w2"), cts.Token));

        cts.Cancel();
        await first;
    }

    [TestMethod]
    public void SqlFlowRegistry_ConcurrentReadsAndWritesDoNotThrow()
    {
        var registry = new SqlFlowRegistry();

        Parallel.For(0, 500, i =>
        {
            string key = $"tenant{i % 10}:queue{i % 10}";
            registry.Routes.TryAdd($"job{i}", (typeof(object), "queue"));
            registry.JobRegistrationsByQueue
                .GetOrAdd(key, _ => new ConcurrentBag<Func<ISqlFlow, IServiceProvider, Task>>())
                .Add((_, _) => Task.CompletedTask);
            registry.WorkerConfigs.Add(new WorkerConfiguration { TenantId = "tenant", QueueName = "queue" });

            _ = registry.Routes.Count;
            _ = registry.JobRegistrationsByQueue.Count;
            _ = registry.WorkerConfigs.Count;
        });

        Assert.AreEqual(500, registry.Routes.Count);
        Assert.AreEqual(10, registry.JobRegistrationsByQueue.Count);
        Assert.AreEqual(500, registry.WorkerConfigs.Count);
    }
}
