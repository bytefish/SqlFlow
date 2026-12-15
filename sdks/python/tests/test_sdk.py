"""Unit tests for the sqlflow Python SDK (no database required)."""

import asyncio
import time
from typing import Any, Dict, List, Optional
from uuid import UUID, uuid4

import pytest

from sqlflow.sdk import (
    AsyncTokenBucket,
    CancelTaskOptions,
    DatabaseDriver,
    EmitEventOptions,
    QueueSignalListener,
    SpawnOptions,
    SpawnResult,
    SqlFlow,
    SuspendTaskException,
    TaskContext,
    Worker,
    WorkerOptions,
)


class FakeListener(QueueSignalListener):
    async def register_queue(self, tenant_id: str, queue_name: str) -> None:
        pass

    async def wait_for_signal(self, tenant_id: str, queue_name: str, timeout_seconds: float) -> bool:
        await asyncio.sleep(timeout_seconds)
        return False


class FakeDriver(DatabaseDriver):
    def __init__(self) -> None:
        self.checkpoint: Optional[Dict[str, Any]] = None
        self.persisted: List[Dict[str, Any]] = []
        self.await_result: Dict[str, Any] = {"should_suspend": False, "payload": None}
        self.spawn_options: Optional[Any] = None
        self.released_claims: List[tuple] = []
        self.completed: List[UUID] = []
        self.failed: List[UUID] = []

    async def create_queue(self, p_tenant_id: str, p_queue_name: str, p_storage_mode: str) -> None:
        pass

    async def spawn_task(self, p_tenant_id, p_queue_name, p_task_name, p_params, p_options):
        self.spawn_options = p_options
        return SpawnResult(task_id=uuid4(), run_id=uuid4(), attempt=1, created=True)

    async def claim_task(self, p_tenant_id, p_queue_name, p_worker_id, p_claim_timeout, p_qty):
        return []

    async def complete_run(self, p_tenant_id, p_queue_name, p_run_id, p_state) -> None:
        self.completed.append(p_run_id)

    async def schedule_run(self, p_tenant_id, p_queue_name, p_run_id, p_wake_at) -> None:
        pass

    async def fail_run(self, p_tenant_id, p_queue_name, p_run_id, p_reason, p_retry_at) -> None:
        self.failed.append(p_run_id)

    async def set_task_checkpoint_state(self, p_tenant_id, p_queue_name, p_task_id, p_step_name, p_state, p_owner_run, p_extend_claim_by) -> None:
        self.persisted.append({"step": p_step_name, "state": p_state})

    async def get_task_checkpoint_state(self, p_tenant_id, p_queue_name, p_task_id, p_step_name, p_include_pending):
        if self.checkpoint is not None and self.checkpoint.get("step") == p_step_name:
            return self.checkpoint
        return None

    async def await_event(self, p_tenant_id, p_queue_name, p_task_id, p_run_id, p_step_name, p_event_name, p_timeout):
        return self.await_result

    async def emit_event(self, p_tenant_id, p_queue_name, p_event_name, p_payload) -> None:
        pass

    async def cancel_task(self, p_tenant_id, p_queue_name, p_task_id) -> None:
        pass

    async def release_worker_claims(self, p_tenant_id, p_queue_name, p_worker_id) -> None:
        self.released_claims.append((p_tenant_id, p_queue_name, p_worker_id))

    async def get_next_available_at(self, p_tenant_id, p_queue_name):
        return None

    async def create_queue_signal_listener(self) -> QueueSignalListener:
        return FakeListener()


def make_context(db: FakeDriver) -> TaskContext:
    return TaskContext(
        tenant_id="tenant",
        task_id=uuid4(),
        run_id=uuid4(),
        attempt=1,
        queue_name="queue",
        db=db,
    )


def test_step_returns_checkpoint_without_executing():
    async def run():
        db = FakeDriver()
        db.checkpoint = {"step": "step1", "state": {"value": 42}}
        ctx = make_context(db)
        executed = False

        def action():
            nonlocal executed
            executed = True
            return {"value": -1}

        result = await ctx.step("step1", action)
        assert result == {"value": 42}
        assert not executed

    asyncio.run(run())


def test_step_executes_and_persists_result():
    async def run():
        db = FakeDriver()
        ctx = make_context(db)
        result = await ctx.step("step1", lambda: "done")
        assert result == "done"
        assert db.persisted == [{"step": "step1", "state": "done"}]

    asyncio.run(run())


def test_await_event_raises_suspend():
    async def run():
        db = FakeDriver()
        db.await_result = {"should_suspend": True, "payload": None}
        ctx = make_context(db)
        with pytest.raises(SuspendTaskException):
            await ctx.await_event("evt", "step1")

    asyncio.run(run())


def test_await_event_returns_payload():
    async def run():
        db = FakeDriver()
        db.await_result = {"should_suspend": False, "payload": {"ok": True}}
        ctx = make_context(db)
        assert await ctx.await_event("evt", "step1") == {"ok": True}

    asyncio.run(run())


def test_spawn_uses_registered_max_attempts_as_fallback():
    async def run():
        db = FakeDriver()
        flow = SqlFlow(db)
        flow.register_task("job", lambda ctx, params: None, max_attempts=5)

        options = SpawnOptions(tenant_id="tenant", queue_name="queue")
        await flow.spawn(options, "job", {})
        assert db.spawn_options["max_attempts"] == 5

        # Explicit spawn option wins over the registration default.
        options2 = SpawnOptions(tenant_id="tenant", queue_name="queue", max_attempts=9)
        await flow.spawn(options2, "job", {})
        assert db.spawn_options["max_attempts"] == 9

    asyncio.run(run())


def test_token_bucket_limits_rate():
    async def run():
        bucket = AsyncTokenBucket(permits_per_second=10, burst_size=5)
        start = time.monotonic()
        await bucket.acquire(5)  # burst: immediate
        assert time.monotonic() - start < 0.05
        await bucket.acquire(1)  # must wait ~0.1s for a refill
        assert time.monotonic() - start >= 0.09

    asyncio.run(run())


def test_worker_stop_releases_claims():
    async def run():
        db = FakeDriver()
        worker = Worker(
            options=WorkerOptions(
                tenant_id="tenant", worker_id="w1", queue_name="queue",
                poll_interval=0.1, concurrency=2,
            ),
            db=db,
            registry={},
            signals=FakeListener(),
        )
        await worker.stop()
        assert db.released_claims == [("tenant", "queue", "w1")]

    asyncio.run(run())


def test_worker_stop_drains_in_flight_tasks():
    async def run():
        db = FakeDriver()
        started = asyncio.Event()
        release = asyncio.Event()

        async def handler(ctx, params):
            started.set()
            await release.wait()

        worker = Worker(
            options=WorkerOptions(
                tenant_id="tenant", worker_id="w1", queue_name="queue",
                poll_interval=0.1, concurrency=1,
            ),
            db=db,
            registry={"job": (handler, 3)},
            signals=FakeListener(),
        )

        row = {
            "task_id": uuid4(), "run_id": uuid4(), "attempt": 1,
            "task_name": "job", "params": {},
        }
        task = asyncio.create_task(worker._process_task_with_semaphore(row))
        worker._tasks.add(task)
        task.add_done_callback(worker._on_task_done)

        await asyncio.wait_for(started.wait(), timeout=2)

        stop_task = asyncio.create_task(worker.stop())
        await asyncio.sleep(0.1)
        assert not stop_task.done(), "stop() must wait for in-flight tasks"

        release.set()
        await asyncio.wait_for(stop_task, timeout=2)
        assert task.done()
        assert db.released_claims == [("tenant", "queue", "w1")]
        assert len(db.completed) == 1

    asyncio.run(run())


def test_sync_handler_runs_in_executor_and_completes():
    import threading

    async def run():
        db = FakeDriver()
        called = threading.Event()

        def handler(ctx, params):  # sync handler must not block the event loop
            called.set()

        worker = Worker(
            options=WorkerOptions(
                tenant_id="tenant", worker_id="w1", queue_name="queue",
                poll_interval=0.1, concurrency=1,
            ),
            db=db,
            registry={"job": (handler, 3)},
            signals=FakeListener(),
        )

        row = {
            "task_id": uuid4(), "run_id": uuid4(), "attempt": 1,
            "task_name": "job", "params": {},
        }
        await worker._process_task(row)
        assert called.is_set()
        assert len(db.completed) == 1

    asyncio.run(run())
