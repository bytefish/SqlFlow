# AGENTS.md — sdks/java (de.bytefish.sqlflow, Java 21, Maven)

- **Executor/threads:** `WorkerInstance` uses its own executor (`DefaultSqlFlowDispatcher`); inside jobs do not submit to `ForkJoinPool.commonPool()` or start threads that outlive the run. Blocking only inside `TaskContext.step(...)`.
- **Determinism:** No `System.currentTimeMillis()`, `UUID.randomUUID()`, random or I/O in workflow code — only in `TaskContext.step(name, callable)`; wait via `awaitEvent(...)` (throws `SuspendTaskException`/`TimeoutErrorException`); handle cancellation via `cancelTask` cooperatively.
- **Serialization:** Jackson `ObjectMapper` incl. `jackson-datatype-jsr310` (Java time); models as `record` (`SpawnOptions`, `SpawnResult`, `EmitEventOptions`, `CancelTaskOptions`, `ClaimedTask`, `CheckpointRow`) in `core/models`. DB layer: `SqlFlowDatabase` with modules `sqlflow-postgres`, `sqlflow-sqlserver`, `sqlflow-nats` (HikariCP).
- **Naming:** classes `PascalCase`, methods `camelCase`; jobs as `Job<TParams,TResult>` registered via `SqlFlow.registerTask`/`SqlFlowExtensions.useJob`.
- **Test/build:** `mvn -q test` (Surefire 3.2.5, Testcontainers → Docker required), `mvn -q -DskipTests package`.
