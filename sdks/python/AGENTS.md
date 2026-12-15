# AGENTS.md — sdks/python (sqlflow-sdk)

- **Async/event loop:** One event loop per worker (`Worker.start()`). Never call `asyncio.run()` or create a new loop inside handlers; blocking calls only via `loop.run_in_executor`. No `asyncio.gather` side effects outside `TaskContext.step`.
- **Determinism:** In workflow code (`SqlFlow.register_task` handlers) no `datetime.now()`, `uuid.uuid4()`, `random`, no I/O — wrap everything in `await ctx.step(step_name, action)`; wait only via `await ctx.await_event(...)` (raises `SuspendTaskException`).
- **Serialization:** pydantic v2 (`BaseModel`) for `SpawnOptions`, `EmitEventOptions`, `CancelTaskOptions`, `WorkerOptions`, `SpawnResult`; payloads as JSON through the `DatabaseDriver` (`drivers/postgres.py`, `drivers/sqlserver.py`, `drivers/nats.py`).
- **Naming:** classes `PascalCase`, functions/variables `snake_case`; export the public API in `sqlflow/__init__.py`.
- **Test/build:** `poetry run pytest -q` (pytest + pytest-asyncio), `poetry build`. Dev deps are only pytest/pytest-asyncio — no linter configured.
