# AGENTS.md — sdks/dotnet (SqlFlowSdk, net10.0)

- **TaskScheduler/async:** In `IJob<TParams,TResult>.ExecuteAsync` never use `.Result`/`.Wait()` (deadlock); always `await`. `Task.Run` only inside `TaskContext.Step`, never uncontrolled on the default scheduler.
- **Determinism:** No `DateTimeOffset.UtcNow`, `Guid.NewGuid`, random or I/O in job code — only inside `TaskContext.Step(...)`; time/waiting via `SleepFor`/`SleepUntil`/`AwaitEvent` (throws `SuspendTaskException`/`CancelledTaskException`).
- **Serialization:** System.Text.Json (`JsonNode`) for params/payloads; DB layer behind `ISqlFlowDatabase` (Postgres/SqlServer/Nats projects). Packages via `SqlFlowSdk.slnx` + `Directory.Packages.props` (CPM), strong-named (`SqlFlowSdk.snk`).
- **Naming:** `PascalCase`, async methods with `Async` suffix (`SpawnAsync`, `ClaimTasksAsync` on `ISqlFlow`).
- **Test/build:** `dotnet test SqlFlowSdk.slnx --nologo --verbosity quiet` (MSTest + Testcontainers → Docker required), `dotnet build SqlFlowSdk.slnx --nologo -v q`.
