"""Integration tests for the SQL Server driver (sqlflow.drivers.sqlserver) against
the real schema (sql/ssf-sqlserver-minimal.sql + ssf-sqlserver-signaling.sql with
Service Broker enabled). Requires a running SQL Server; set
SQLFLOW_TEST_SQLSERVER_DSN to override the default DSN."""

import asyncio
import os
import time
from datetime import datetime, timezone
from uuid import uuid4

import aioodbc
import pytest

from sqlflow import (
    CancelTaskOptions,
    EmitEventOptions,
    SpawnOptions,
    SqlFlow,
    WorkerOptions,
)
from sqlflow.drivers.sqlserver import SqlServerDriver

DSN = os.environ.get(
    "SQLFLOW_TEST_SQLSERVER_DSN",
    "DRIVER={ODBC Driver 17 for SQL Server};SERVER=127.0.0.1,1433;"
    "DATABASE=sqlflow_db;UID=sa;PWD=SqlFlow!Passw0rd123;TrustServerCertificate=yes",
)
TENANT = "tenant-mssql"


def queue_name() -> str:
    return f"q{uuid4().hex[:12]}"


async def require_sqlserver() -> None:
    try:
        pool = await aioodbc.create_pool(dsn=DSN, autocommit=True)
        pool.close()
        await pool.wait_closed()
    except Exception as exc:
        pytest.skip(f"SQL Server not available: {exc}")


async def wait_until(pred, timeout: float = 10.0) -> bool:
    import inspect

    start = time.monotonic()
    while time.monotonic() - start < timeout:
        result = pred()
        if inspect.isawaitable(result):
            result = await result
        if result:
            return True
        await asyncio.sleep(0.1)
    return False


async def task_state(pool, queue: str, task_id) -> str | None:
    async with pool.acquire() as conn:
        async with conn.cursor() as cur:
            await cur.execute(
                "SELECT state FROM ssf.tasks WHERE tenant_id=? AND queue_name=? AND task_id=?",
                (TENANT, queue, str(task_id)),
            )
            row = await cur.fetchone()
            return row[0] if row else None


async def wait_for_state(pool, queue: str, task_id, state: str, timeout: float = 10.0) -> bool:
    async def pred():
        return await task_state(pool, queue, task_id) == state

    return await wait_until(pred, timeout)


async def make_flow():
    driver = SqlServerDriver(DSN)
    await driver.connect()
    return SqlFlow(driver), driver


def worker_opts(queue: str) -> WorkerOptions:
    return WorkerOptions(
        tenant_id=TENANT,
        worker_id=f"w-{uuid4().hex[:8]}",
        queue_name=queue,
        poll_interval=0.05,
        concurrency=2,
    )


def test_spawn_step_complete_against_sqlserver():
    async def run():
        await require_sqlserver()
        pool = await aioodbc.create_pool(dsn=DSN, autocommit=True)
        try:
            await _run(pool)
        finally:
            pool.close()
            await pool.wait_closed()

    async def _run(pool):
        flow, driver = await make_flow()
        q = queue_name()
        await flow.create_queue(TENANT, q)

        steps = []

        async def handler(ctx, params):
            steps.append(await ctx.step("charge", lambda: {"ok": True}))

        flow.register_task("charge_job", handler)
        worker = await flow.create_worker(worker_opts(q))
        await worker.start()
        try:
            res = await flow.spawn(SpawnOptions(tenant_id=TENANT, queue_name=q), "charge_job", {})
            assert res.created
            assert await wait_for_state(pool, q, res.task_id, "completed")
            assert steps == [{"ok": True}]
        finally:
            await worker.stop()
            await driver.disconnect()

    asyncio.run(run())


def test_await_event_and_emit_event_against_sqlserver():
    async def run():
        await require_sqlserver()
        pool = await aioodbc.create_pool(dsn=DSN, autocommit=True)
        try:
            await _run(pool)
        finally:
            pool.close()
            await pool.wait_closed()

    async def _run(pool):
        flow, driver = await make_flow()
        q = queue_name()
        await flow.create_queue(TENANT, q)

        async def handler(ctx, params):
            payload = await ctx.await_event("approval", "wait_approval")
            await ctx.step("finish", lambda: {"approved": payload})

        flow.register_task("approval_job", handler)
        worker = await flow.create_worker(worker_opts(q))
        await worker.start()
        try:
            res = await flow.spawn(SpawnOptions(tenant_id=TENANT, queue_name=q), "approval_job", {})

            # Wait until the run is suspended waiting for the event.
            async def waiting():
                async with pool.acquire() as conn:
                    async with conn.cursor() as cur:
                        await cur.execute(
                            "SELECT 1 FROM ssf.waits WHERE tenant_id=? AND queue_name=? AND task_id=?",
                            (TENANT, q, str(res.task_id)),
                        )
                        return (await cur.fetchone()) is not None

            assert await wait_until(waiting)

            await flow.emit_event(
                EmitEventOptions(tenant_id=TENANT, queue_name=q), "approval", {"yes": True}
            )

            assert await wait_for_state(pool, q, res.task_id, "completed")

            cp = await driver.get_task_checkpoint_state(
                p_tenant_id=TENANT, p_queue_name=q, p_task_id=res.task_id,
                p_step_name="finish", p_include_pending=0,
            )
            assert cp is not None and cp["state"] == {"approved": {"yes": True}}
        finally:
            await worker.stop()
            await driver.disconnect()

    asyncio.run(run())


def test_spawn_with_idempotency_key_is_idempotent_sqlserver():
    async def run():
        await require_sqlserver()
        pool = await aioodbc.create_pool(dsn=DSN, autocommit=True)
        try:
            await _run(pool)
        finally:
            pool.close()
            await pool.wait_closed()

    async def _run(pool):
        flow, driver = await make_flow()
        q = queue_name()
        await flow.create_queue(TENANT, q)

        opts = SpawnOptions(tenant_id=TENANT, queue_name=q, idempotency_key="idem-mssql-1")
        first = await flow.spawn(opts, "job", {})
        second = await flow.spawn(opts, "job", {})

        assert first.created
        assert not second.created
        assert first.task_id == second.task_id

        await driver.disconnect()

    asyncio.run(run())


def test_cancel_task_against_sqlserver():
    async def run():
        await require_sqlserver()
        pool = await aioodbc.create_pool(dsn=DSN, autocommit=True)
        try:
            await _run(pool)
        finally:
            pool.close()
            await pool.wait_closed()

    async def _run(pool):
        flow, driver = await make_flow()
        q = queue_name()
        await flow.create_queue(TENANT, q)

        handler_called = []

        async def handler(ctx, params):
            handler_called.append(True)
            await ctx.await_event("never", "wait")

        flow.register_task("cancel_job", handler)

        # Cancel before the worker starts, so the pending task is never claimed.
        res = await flow.spawn(SpawnOptions(tenant_id=TENANT, queue_name=q), "cancel_job", {})
        await flow.cancel_task(CancelTaskOptions(tenant_id=TENANT, queue_name=q), res.task_id)

        worker = await flow.create_worker(worker_opts(q))
        await worker.start()
        try:
            assert await wait_for_state(pool, q, res.task_id, "cancelled")
            await asyncio.sleep(0.5)
            assert handler_called == []
        finally:
            await worker.stop()
            await driver.disconnect()

    asyncio.run(run())


def test_checkpoint_replay_after_fail_run_sqlserver():
    async def run():
        await require_sqlserver()
        pool = await aioodbc.create_pool(dsn=DSN, autocommit=True)
        try:
            await _run(pool)
        finally:
            pool.close()
            await pool.wait_closed()

    async def _run(pool):
        flow, driver = await make_flow()
        q = queue_name()
        await flow.create_queue(TENANT, q)

        action_runs = []

        async def handler(ctx, params):
            def action():
                action_runs.append(1)
                return "work-result"

            result = await ctx.step("work", action)
            assert result == "work-result"
            if ctx.attempt == 1:
                raise RuntimeError("boom")

        flow.register_task("flaky_job", handler)

        res = await flow.spawn(
            SpawnOptions(tenant_id=TENANT, queue_name=q, max_attempts=3), "flaky_job", {}
        )

        claimed = await driver.claim_task(
            p_tenant_id=TENANT, p_queue_name=q, p_worker_id="manual", p_claim_timeout=60, p_qty=1
        )
        assert len(claimed) == 1
        await driver.fail_run(
            p_tenant_id=TENANT, p_queue_name=q, p_run_id=claimed[0]["run_id"],
            p_reason={"error": "simulated"},
            p_retry_at=datetime.now(timezone.utc),
        )

        worker = await flow.create_worker(worker_opts(q))
        await worker.start()
        try:
            assert await wait_for_state(pool, q, res.task_id, "completed")
            # The step action must not run again on replay: result came from ssf.checkpoints.
            assert action_runs == [1]
        finally:
            await worker.stop()
            await driver.disconnect()

    asyncio.run(run())
