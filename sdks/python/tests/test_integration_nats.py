"""Integration tests for NATS JetStream signaling (sqlflow.drivers.nats) against a
real Postgres schema and a real NATS server. Set SQLFLOW_TEST_POSTGRES_DSN and
SQLFLOW_TEST_NATS_URL to override the defaults."""

import asyncio
import os
import time
from uuid import uuid4

import asyncpg
import nats
import pytest

from sqlflow import EmitEventOptions, SpawnOptions, SqlFlow, WorkerOptions
from sqlflow.drivers.nats import NatsDatabaseDriverDecorator
from sqlflow.drivers.postgres import PostgresDriver

DSN = os.environ.get(
    "SQLFLOW_TEST_POSTGRES_DSN",
    "postgres://postgres:password@127.0.0.1:5432/sqlflow_db",
)
NATS_URL = os.environ.get("SQLFLOW_TEST_NATS_URL", "nats://127.0.0.1:4222")
TENANT = "tenant-nats"


def queue_name() -> str:
    return f"q{uuid4().hex[:12]}"


async def require_infra() -> None:
    try:
        conn = await asyncpg.connect(DSN)
        await conn.close()
        nc = await nats.connect(NATS_URL)
        await nc.close()
    except Exception as exc:
        pytest.skip(f"Infra not available: {exc}")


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


async def wait_for_state(queue: str, task_id, state: str, timeout: float = 10.0) -> bool:
    async def pred():
        return await task_state(queue, task_id) == state

    return await wait_until(pred, timeout)


async def task_state(queue: str, task_id) -> str | None:
    conn = await asyncpg.connect(DSN)
    try:
        row = await conn.fetchrow(
            "SELECT state FROM ssf.tasks WHERE tenant_id=$1 AND queue_name=$2 AND task_id=$3",
            TENANT, queue, task_id,
        )
        return row["state"] if row else None
    finally:
        await conn.close()


def test_emit_event_publishes_nats_ping_and_persists_event():
    async def run():
        await require_infra()
        nc = await nats.connect(NATS_URL)
        try:
            js = nc.jetstream()
            inner = PostgresDriver(DSN)
            await inner.connect()
            flow = SqlFlow(NatsDatabaseDriverDecorator(inner, js))

            q = queue_name()
            await flow.create_queue(TENANT, q)

            sub = await nc.subscribe(f"ssf.tenants.{TENANT}.queues.{q}")

            await flow.emit_event(
                EmitEventOptions(tenant_id=TENANT, queue_name=q), "approval", {"yes": True}
            )

            msg = await asyncio.wait_for(sub.next_msg(timeout=5), timeout=6)
            assert msg.data == b"ping"

            conn = await asyncpg.connect(DSN)
            try:
                row = await conn.fetchrow(
                    "SELECT payload FROM ssf.events WHERE tenant_id=$1 AND queue_name=$2 AND event_name=$3",
                    TENANT, q, "approval",
                )
                # Raw asyncpg connections return jsonb as text; decode before comparing.
                import json as _json
                payload = row["payload"]
                if isinstance(payload, str):
                    payload = _json.loads(payload)
                assert row is not None and payload == {"yes": True}
            finally:
                await conn.close()

            await inner.disconnect()
        finally:
            await nc.close()

    asyncio.run(run())


def test_nats_signal_wakes_worker_and_processes_task():
    async def run():
        await require_infra()
        nc = await nats.connect(NATS_URL)
        try:
            js = nc.jetstream()
            inner = PostgresDriver(DSN)
            await inner.connect()
            flow = SqlFlow(NatsDatabaseDriverDecorator(inner, js))

            q = queue_name()
            await flow.create_queue(TENANT, q)

            done = []

            async def handler(ctx, params):
                await ctx.step("work", lambda: "ok")
                done.append(True)

            flow.register_task("nats_job", handler)

            worker = await flow.create_worker(WorkerOptions(
                tenant_id=TENANT,
                worker_id=f"w-{uuid4().hex[:8]}",
                queue_name=q,
                poll_interval=0.05,
                concurrency=1,
            ))
            await worker.start()
            try:
                # Give the JetStream consumer a moment to subscribe before the
                # spawn ping is published (DeliverPolicy.NEW drops earlier messages).
                await asyncio.sleep(1.0)

                res = await flow.spawn(SpawnOptions(tenant_id=TENANT, queue_name=q), "nats_job", {})

                # Belt and braces: kick the worker through an event ping as well.
                await asyncio.sleep(0.5)
                await flow.emit_event(EmitEventOptions(tenant_id=TENANT, queue_name=q), "kick", None)

                assert await wait_for_state(q, res.task_id, "completed")
                assert done == [True]
            finally:
                await worker.stop()
                await inner.disconnect()
        finally:
            await nc.close()

    asyncio.run(run())
