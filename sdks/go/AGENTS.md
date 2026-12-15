# AGENTS.md — sdks/go

- **Goroutines/context:** Workflows run on the worker goroutine; propagate and respect `ctx` (`context.Context`). Do not start goroutines inside jobs that outlive the handler — return results via channels before returning.
- **Determinism:** No `time.Now()`, `rand`, UUID generation or I/O in workflow code — only inside `Step[T](ctx, stepName, action)`; wait via `AwaitEvent[T](...)` (returns `ErrSuspendTask` on suspension).
- **Serialization:** `encoding/json` with `json` tags in `models.go` (`SpawnOptions`, `SpawnResult`, `ClaimedTask`, `CheckpointState`, `WorkerOptions`); drivers: `drivers/postgres` (pgx/v5), `drivers/nats` (nats.go).
- **Naming:** exported types/functions `CamelCase`; registration via `RegisterWorkflow[T](client, name, fn)` / `Client.RegisterTask`.
- **Test/lint:** `go test -count=1 ./...` (quiet by default), `go vet ./...`, `gofmt -l .`.
