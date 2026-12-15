import json
import logging
from datetime import datetime
from typing import Any, Dict, List, Optional
from uuid import UUID
import asyncio

try:
    import aioodbc
except ImportError:
    raise ImportError("The 'aioodbc' package is required for SQL Server support. Install with: pip install sqlflow-sdk[sqlserver]")

from sqlflow.sdk import DatabaseDriver, SpawnResult, QueueSignalListener, CancelledTaskException


def _reraise_if_cancelled(exc: Exception) -> None:
    # SQL Server raises error 50011 ("Task has been cancelled" / "Task cancelled").
    if "50011" in str(exc) or "cancelled" in str(exc).lower():
        raise CancelledTaskException("Task has been cancelled") from exc

logger = logging.getLogger("sqlflow.sqlserver")

class SqlServerQueueSignalListener(QueueSignalListener):
    def __init__(self, connection_string: str):
        self._connection_string = connection_string
        self._events: Dict[str, asyncio.Event] = {}
        self._listener_task = None
        self._running = False

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._listener_task = asyncio.create_task(self._listen_loop())

    async def stop(self) -> None:
        self._running = False
        if self._listener_task:
            self._listener_task.cancel()
            try:
                await self._listener_task
            except asyncio.CancelledError:
                pass
            self._listener_task = None

    async def register_queue(self, tenant_id: str, queue_name: str) -> None:
        key = f"{tenant_id}:{queue_name}"
        if key in self._events:
            return

        event = asyncio.Event()
        event.set()
        self._events[key] = event

    async def wait_for_signal(self, tenant_id: str, queue_name: str, timeout_seconds: float) -> bool:
        key = f"{tenant_id}:{queue_name}"
        event = self._events[key]
        try:
            await asyncio.wait_for(event.wait(), timeout_seconds)
            event.clear()
            return True
        except asyncio.TimeoutError:
            return False

    async def _listen_loop(self) -> None:
        pool = await aioodbc.create_pool(dsn=self._connection_string, autocommit=True)
        try:
            while self._running:
                try:
                    async with pool.acquire() as conn:
                        async with conn.cursor() as cur:
                            # WAITFOR TIMEOUT requires a literal; keep it short so
                            # listener shutdown does not block on a busy connection.
                            await cur.execute("""
                                WAITFOR (
                                    RECEIVE TOP(1) CONVERT(NVARCHAR(MAX), message_body)
                                    FROM ssf.NotificationQueue
                                ), TIMEOUT 5000
                            """)
                            row = await cur.fetchone()
                            if row is None or row[0] is None:
                                continue

                            message = json.loads(row[0])
                            tenant_id = message.get("tenant_id")
                            queue_name = message.get("queue")

                            if tenant_id and queue_name:
                                key = f"{tenant_id}:{queue_name}"
                                event = self._events.get(key)
                                if event is not None:
                                    event.set()

                except asyncio.CancelledError:
                    raise
                except Exception:
                    await asyncio.sleep(5)
        finally:
            # Do not wait_closed(): a WAITFOR RECEIVE connection can be busy for
            # up to the WAITFOR timeout and would block listener shutdown.
            pool.close()

class SqlServerDriver(DatabaseDriver):
    def __init__(self, dsn: str):
        self.dsn = dsn
        self._pool: Optional[aioodbc.Pool] = None
        self._listener: Optional[SqlServerQueueSignalListener] = None
        
    async def connect(self) -> None:
        if not self._pool:
            self._pool = await aioodbc.create_pool(dsn=self.dsn, autocommit=True)
            logger.info("SQL Server connection pool created.")

    async def disconnect(self) -> None:
        if self._listener:
            await self._listener.stop()
            self._listener = None
        if self._pool:
            self._pool.close()
            await self._pool.wait_closed()
            self._pool = None
        logger.info("SQL Server connection pool closed.")

    def _ensure_pool(self) -> aioodbc.Pool:
        if not self._pool:
            raise RuntimeError("Database connection pool is not initialized. Call connect() first.")
        return self._pool

    async def create_queue(self, p_tenant_id: str, p_queue_name: str, p_storage_mode: str) -> None:
        pool = self._ensure_pool()
        async with pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "{CALL ssf.create_queue (?, ?, ?)}", 
                    (p_tenant_id, p_queue_name, p_storage_mode)
                )

    async def spawn_task(self, p_tenant_id: str, p_queue_name: str, p_task_name: str, p_params: Any, p_options: Any) -> SpawnResult:
        pool = self._ensure_pool()
        params_str = p_params if isinstance(p_params, str) else json.dumps(p_params)
        options_str = p_options if isinstance(p_options, str) else json.dumps(p_options)
        
        async with pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "{CALL ssf.spawn_task (?, ?, ?, ?, ?)}",
                    (p_tenant_id, p_queue_name, p_task_name, params_str, options_str)
                )
                row = await cur.fetchone()
                
                if not row:
                    raise RuntimeError("Failed to spawn task: Database returned no result.")
                    
                return SpawnResult(
                    task_id=row.task_id,
                    run_id=row.run_id,
                    attempt=row.attempt,
                    created=bool(row.created)
                )

    async def claim_task(self, p_tenant_id: str, p_queue_name: str, p_worker_id: str, p_claim_timeout: int, p_qty: int) -> List[Dict[str, Any]]:
        pool = self._ensure_pool()
        async with pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "{CALL ssf.claim_task (?, ?, ?, ?, ?)}",
                    (p_tenant_id, p_queue_name, p_worker_id, p_claim_timeout, p_qty)
                )
                
                rows = await cur.fetchall()
                if not rows:
                    return []

                columns = [column[0] for column in cur.description]
                tasks = []
                for row in rows:
                    task = dict(zip(columns, row))
                    # JSON columns arrive as text via ODBC; decode them.
                    for col in ("params", "retry_strategy", "headers", "event_payload"):
                        if isinstance(task.get(col), str) and task[col]:
                            task[col] = json.loads(task[col])
                    tasks.append(task)
                return tasks

    async def complete_run(self, p_tenant_id: str, p_queue_name: str, p_run_id: UUID, p_state: str) -> None:
        pool = self._ensure_pool()
        async with pool.acquire() as conn:
            async with conn.cursor() as cur:
                state_str = p_state if isinstance(p_state, str) else json.dumps(p_state)
                await cur.execute(
                    "{CALL ssf.complete_run (?, ?, ?, ?)}",
                    (p_tenant_id, p_queue_name, str(p_run_id), state_str)
                )

    async def schedule_run(self, p_tenant_id: str, p_queue_name: str, p_run_id: UUID, p_wake_at: datetime) -> None:
        pool = self._ensure_pool()
        async with pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "{CALL ssf.schedule_run (?, ?, ?, ?)}",
                    (p_tenant_id, p_queue_name, str(p_run_id), p_wake_at)
                )

    async def fail_run(self, p_tenant_id: str, p_queue_name: str, p_run_id: UUID, p_reason: Any, p_retry_at: datetime) -> None:
        pool = self._ensure_pool()
        reason_str = p_reason if isinstance(p_reason, str) else json.dumps(p_reason)
        async with pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "{CALL ssf.fail_run (?, ?, ?, ?, ?)}",
                    (p_tenant_id, p_queue_name, str(p_run_id), reason_str, p_retry_at)
                )

    async def set_task_checkpoint_state(self, p_tenant_id: str, p_queue_name: str, p_task_id: UUID, p_step_name: str, p_state: str, p_owner_run: UUID, p_extend_claim_by: int) -> None:
        pool = self._ensure_pool()
        async with pool.acquire() as conn:
            async with conn.cursor() as cur:
                state_str = p_state if isinstance(p_state, str) else json.dumps(p_state)
                try:
                    await cur.execute(
                        "{CALL ssf.set_task_checkpoint_state (?, ?, ?, ?, ?, ?, ?)}",
                        (p_tenant_id, p_queue_name, str(p_task_id), p_step_name, state_str, str(p_owner_run), p_extend_claim_by)
                    )
                except Exception as exc:
                    _reraise_if_cancelled(exc)
                    raise

    async def get_task_checkpoint_state(self, p_tenant_id: str, p_queue_name: str, p_task_id: UUID, p_step_name: str, p_include_pending: int) -> Optional[Dict[str, Any]]:
        pool = self._ensure_pool()
        async with pool.acquire() as conn:
            async with conn.cursor() as cur:
                # Same query as ssf.get_task_checkpoint_state, but updated_at is projected
                # to a string: pyodbc cannot read DATETIMEOFFSET (ODBC type -155).
                await cur.execute(
                    "SELECT checkpoint_name, state, status, owner_run_id, "
                    "CONVERT(VARCHAR(35), updated_at, 121) AS updated_at "
                    "FROM ssf.checkpoints "
                    "WHERE tenant_id=? AND queue_name=? AND task_id=? AND checkpoint_name=? "
                    "AND (? = 1 OR status = 'committed')",
                    (p_tenant_id, p_queue_name, str(p_task_id), p_step_name, p_include_pending)
                )
                row = await cur.fetchone()
                if not row:
                    return None

                columns = [column[0] for column in cur.description]
                result = dict(zip(columns, row))
                if isinstance(result.get("state"), str):
                    result["state"] = json.loads(result["state"])
                return result

    async def await_event(self, p_tenant_id: str, p_queue_name: str, p_task_id: UUID, p_run_id: UUID, p_step_name: str, p_event_name: str, p_timeout: Optional[int]) -> Dict[str, Any]:
        pool = self._ensure_pool()
        async with pool.acquire() as conn:
            async with conn.cursor() as cur:
                try:
                    await cur.execute(
                        "{CALL ssf.await_event (?, ?, ?, ?, ?, ?, ?)}",
                        (p_tenant_id, p_queue_name, str(p_task_id), str(p_run_id), p_step_name, p_event_name, p_timeout)
                    )
                except Exception as exc:
                    _reraise_if_cancelled(exc)
                    raise
                row = await cur.fetchone()
                if not row:
                    raise RuntimeError("Database error: await_event returned no state.")

                columns = [column[0] for column in cur.description]
                result = dict(zip(columns, row))
                if isinstance(result.get("payload"), str) and result["payload"]:
                    result["payload"] = json.loads(result["payload"])
                return result

    async def emit_event(self, p_tenant_id: str, p_queue_name: str, p_event_name: str, p_payload: str) -> None:
        pool = self._ensure_pool()
        async with pool.acquire() as conn:
            async with conn.cursor() as cur:
                payload_str = p_payload if isinstance(p_payload, str) else json.dumps(p_payload)
                await cur.execute(
                    "{CALL ssf.emit_event (?, ?, ?, ?)}",
                    (p_tenant_id, p_queue_name, p_event_name, payload_str)
                )

    async def cancel_task(self, p_tenant_id: str, p_queue_name: str, p_task_id: UUID) -> None:
        pool = self._ensure_pool()
        async with pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "{CALL ssf.cancel_task (?, ?, ?)}",
                    (p_tenant_id, p_queue_name, str(p_task_id))
                )

    async def release_worker_claims(self, p_tenant_id: str, p_queue_name: str, p_worker_id: str) -> None:
        pool = self._ensure_pool()
        async with pool.acquire() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "{CALL ssf.release_worker_claims (?, ?, ?)}",
                    (p_tenant_id, p_queue_name, p_worker_id)
                )

    async def get_next_available_at(self, p_tenant_id: str, p_queue_name: str) -> Optional[datetime]:
        pool = self._ensure_pool()
        async with pool.acquire() as conn:
            async with conn.cursor() as cur:
                # Same query as ssf.get_next_available_at, but projected to a string:
                # pyodbc cannot read DATETIMEOFFSET (ODBC type -155). Convert to UTC and
                # keep the string form, because the 9999-12-31 sentinel overflows DATETIME.
                await cur.execute(
                    "SELECT TOP 1 CONVERT(VARCHAR(35), available_at AT TIME ZONE 'UTC', 121) "
                    "FROM ssf.runs "
                    "WHERE tenant_id=? AND queue_name=? AND state IN ('pending', 'sleeping') "
                    "ORDER BY available_at ASC",
                    (p_tenant_id, p_queue_name)
                )
                row = await cur.fetchone()
                if not row or row[0] is None:
                    return None
                # Naive UTC datetime ('yyyy-MM-dd HH:mm:ss.mmm'); the worker re-attaches tzinfo=utc.
                return datetime.strptime(row[0][:23], "%Y-%m-%d %H:%M:%S.%f")
                
    async def create_queue_signal_listener(self) -> QueueSignalListener:
        if self._listener is not None:
            return self._listener
        listener = SqlServerQueueSignalListener(self.dsn)
        await listener.start()
        self._listener = listener
        return listener