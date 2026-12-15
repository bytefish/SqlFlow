# AGENTS.md — SqlFlowCore (Durable Execution Framework)

SqlFlow is a SQL-based durable execution framework (PostgreSQL & SQL Server) with native SDKs for .NET, Java, Python and Go. The database (schema `ssf`) is the source of truth for workflow state, not process memory.

## 0. Language

- **English only in this repository**: all code, identifiers, comments, commit messages and documentation must be in English. (Conversation/prompts may be German — artifacts may not.)

## 1. Repository Topology (actual paths)

```
SqlFlowCore/
├── AGENTS.md / CLAUDE.md          # these rules
├── README.md, NOTES.md, LICENSE
├── sql/                            # Engine schema & protocol (Postgres + SQL Server)
│   ├── ssf-postgres-minimal.sql    #   tables + stored procedures (ssf.*)
│   ├── ssf-postgres-signaling.sql  #   LISTEN/NOTIFY signaling
│   ├── ssf-sqlserver-minimal.sql
│   └── ssf-sqlserver-signaling.sql #   Service Broker signaling
├── sdks/
│   ├── python/                     # Poetry, package sqlflow-sdk (sqlflow/, drivers/)
│   ├── go/                         # Go module github.com/bytefish/SqlFlow/sdks/go (client.go, worker.go, context.go, models.go, driver.go, drivers/)
│   ├── dotnet/                     # SqlFlowSdk.slnx, net10.0, src/SqlFlowSdk(.Postgres|.SqlServer|.Nats|.Management*|.Monitoring*), tests/, samples/, nuget/
│   └── java/                       # Maven parent de.bytefish.sqlflow:sqlflow-parent, Java 21, src/sqlflow-core|-postgres|-sqlserver|-nats|-example
├── apps/control-panel/             # Angular UI (package.json, angular.json)
├── docs/                           # architecture docs (dotnet.md, go.md, java.md, python.md, nats-signaling.md, ...)
├── requests/                       # HTTP requests for the agent API
└── docker-compose.yaml
```

The engine is the SQL schema in `sql/` (schema `ssf`); the protocol is the set of stored procedures `ssf.spawn_task`, `ssf.claim_task`, `ssf.complete_run`, `ssf.schedule_run`, `ssf.fail_run`, `ssf.await_event`, `ssf.emit_event`, `ssf.cancel_task`, `ssf.set_task_checkpoint_state`, `ssf.get_task_checkpoint_state(s)`, `ssf.extend_claim`, `ssf.create_queue`, `ssf.drop_queue`, `ssf.cleanup_tasks`, `ssf.cleanup_events`, `ssf.get_next_available_at`. Tables: `ssf.queues`, `ssf.tasks`, `ssf.runs`, `ssf.checkpoints`, `ssf.events`, `ssf.waits`.

## 2. Scope Isolation & Ignored Directories

- Always work in only **one** SDK path (`sdks/python` | `sdks/go` | `sdks/dotnet` | `sdks/java`). Never scan the other three SDKs while working on one of them.
- Always ignore: `node_modules`, `.venv`, `venv`, `__pycache__`, `vendor`, `bin`, `obj`, `target`, `.gradle`, `dist`, `build`, `.git`, `.vs`, `.idea`, `.angular`, `nuget`, and lockfiles (`poetry.lock`, `go.sum`, `package-lock.json`).

## 3. Domain Invariants (durable execution)

- **Replay determinism:** Workflow/job code (`TaskContext.step(...)`, Go `Step[T]`, .NET `TaskContext.Step`, Java `TaskContext.step`) is re-executed on replay until every step is committed in `ssf.checkpoints`. Checkpoint results are loaded from the DB, never recomputed.
- **No non-deterministic state in workflow code:** `datetime.now()`/`uuid4()`/`random` (Python), `time.Now()`/`rand` (Go), `DateTimeOffset.UtcNow`/`Guid.NewGuid` (.NET), `System.currentTimeMillis()`/`UUID.randomUUID()` (Java), and any I/O (HTTP, DB, filesystem) must live **only inside a step** or behind `await_event`/`AwaitEvent`. Workflow time only via `ssf.schedule_run` / `SleepUntil` / `await_event` timeouts; tests use the DB clock setting `ssf.fake_now`.
- **Event-history compatibility:** `ssf.events` is the event history (PK `tenant_id, queue_name, event_name`); `ssf.waits` holds the waits. Event names and payload schemas are API — never rename or break them; existing waits must stay resolvable.
- **Idempotency:** `ssf.spawn_task` with an `idempotency_key` (unique index `uq_ssf_tasks_idempotency` on `tenant_id, queue_name, idempotency_key`) must return the same task on retry, never duplicate it.
- **Cancellation:** `ssf.cancel_task` sets tasks to `cancelled`; workers must handle `CancellationToken` (.NET), `ctx` (Go), `SuspendTaskException`/`CancelledTaskException` (Python/Java) cooperatively. Task/run states: `pending, running, sleeping, completed, failed, cancelled`.
- **Suspension instead of polling:** `await_event`/`AwaitEvent` suspends the run (`SuspendTaskException` / Go `ErrSuspendTask`) and persists state in `ssf.checkpoints`/`ssf.waits`. Signaling (LISTEN/NOTIFY, Service Broker, NATS) is only a dataless wake-up ping.

## 4. Quiet Test/Build Commands per SDK

| SDK | Test (quiet) | Build/Lint |
|---|---|---|
| Python (`sdks/python`) | `poetry run pytest -q` | `poetry build` |
| Go (`sdks/go`) | `go test -count=1 ./...` (quiet by default, `-v` only when needed) | `go vet ./...`, `gofmt -l .` |
| .NET (`sdks/dotnet`) | `dotnet test SqlFlowSdk.slnx --nologo --verbosity quiet` (needs Docker/Testcontainers) | `dotnet build SqlFlowSdk.slnx --nologo -v q` |
| Java (`sdks/java`) | `mvn -q test` (Surefire, needs Docker/Testcontainers) | `mvn -q -DskipTests package` |
