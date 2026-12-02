"""Lifecycle of the shared SQLite connection behind `Database`.

The suite used to emit `PytestUnhandledThreadExceptionWarning: RuntimeError:
Event loop is closed` about one run in three: a task cancelled inside a query
left an aiosqlite worker thread that later posted its result into a loop
pytest-asyncio had already closed. These tests pin the contract that removed
it — after `Database.close()` (or `Orchestrator.stop()`) returns, no worker
thread is left to report anywhere — and the transactional guarantees the
shared connection has to keep.

The race tests drive their own event loop with `asyncio.run()` so they control
exactly when it closes, and capture thread exceptions directly instead of
relying on pytest noticing them at some later point.
"""

from __future__ import annotations

import asyncio
import contextlib
import sqlite3
import threading
from collections.abc import Iterator
from pathlib import Path
from typing import Any, cast

import pytest

from orchestrator.db import Database
from orchestrator.service import Orchestrator
from tests.conftest import database_threads
from tests.fakes import FakeBroker, FakeGitHub, FakeProxmox
from tests.helpers import settings as make_settings

# Pure CPU inside SQLite, no table needed: roughly 300ms on a fast workstation
# (longer on a CI runner), several times the 50ms after which the tests cancel,
# so the cancel always lands while the statement is on the worker thread. Each
# test asserts that rather than assuming it.
SLOW_QUERY = (
    "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < ?) "
    "SELECT count(*) AS total FROM c"
)
SLOW_ROWS = 3_000_000

# Consecutive runs of each race inside one pytest invocation.
REPEATS = 8


@pytest.fixture
def thread_exceptions(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[BaseException]]:
    """Every exception that escapes a thread while the test runs."""
    captured: list[BaseException] = []

    def hook(args: threading.ExceptHookArgs) -> None:
        captured.append(args.exc_value if args.exc_value is not None else RuntimeError(args))

    monkeypatch.setattr(threading, "excepthook", hook)
    yield captured


async def _wait_until_in_flight(task: asyncio.Task[Any]) -> None:
    """Give the task time to hand its statement to the worker, and prove it did."""
    await asyncio.sleep(0.05)
    assert not task.done(), "the slow statement finished before it could be cancelled"


# --- connection reuse and close ------------------------------------------------


async def test_calls_share_one_connection_and_close_joins_its_thread(tmp_path: Path) -> None:
    before = database_threads()
    database = Database(str(tmp_path / "state.db"))
    await database.initialize()
    await database.record_delivery("d-1", "workflow_job", "queued", True, "accepted")
    await database.list_jobs()
    await database.count_active()

    opened = database_threads() - before
    assert len(opened) == 1, "every call must reuse the same connection"

    await database.close()
    assert not any(thread.is_alive() for thread in opened)
    assert database_threads() - before == set()

    await database.close()  # idempotent

    # Still usable: the next call reopens, and the data survived the close.
    assert not await database.record_delivery("d-1", "workflow_job", "queued", True, "accepted")
    assert len(database_threads() - before) == 1
    await database.close()
    assert database_threads() - before == set()


async def test_database_is_an_async_context_manager(tmp_path: Path) -> None:
    before = database_threads()
    async with Database(str(tmp_path / "state.db")) as database:
        await database.initialize()
        assert len(database_threads() - before) == 1
    assert database_threads() - before == set()


async def test_connection_runs_in_wal_mode_with_a_busy_timeout(db: Database) -> None:
    async with db.connect() as conn:
        async with conn.execute("PRAGMA journal_mode") as cursor:
            journal = await cursor.fetchone()
        async with conn.execute("PRAGMA busy_timeout") as cursor:
            timeout = await cursor.fetchone()
        async with conn.execute("PRAGMA foreign_keys") as cursor:
            foreign_keys = await cursor.fetchone()
    assert journal is not None and str(journal[0]).lower() == "wal"
    assert timeout is not None and int(timeout[0]) == 5000
    assert foreign_keys is not None and int(foreign_keys[0]) == 1


# --- transactional isolation on the shared connection --------------------------


async def test_concurrent_claims_are_serialized(db: Database) -> None:
    """Concurrent BEGIN IMMEDIATE units must not interleave on one connection.

    Interleaving would fail with "cannot start a transaction within a
    transaction", or hand the same job to two claimers.
    """
    for job_id in range(1, 21):
        payload = {
            "repository": {"full_name": "Owner/repo"},
            "workflow_job": {"id": job_id, "run_id": 7, "labels": ["self-hosted"]},
        }
        await db.enqueue_job(f"delivery-{job_id}", payload, "ephemeral")

    claims = await asyncio.gather(*(db.claim_next_job() for _ in range(25)))

    claimed = [claim["job_id"] for claim in claims if claim is not None]
    assert sorted(claimed) == list(range(1, 21))
    assert claims.count(None) == 5


async def test_cancel_inside_a_transaction_rolls_it_back(db: Database) -> None:
    instance_id = await db.create_instance(5000, "192.0.2.10", "warm", "ready", "Owner/repo")
    inside = asyncio.Event()

    async def interrupted_unit() -> None:
        async with db.connect() as conn:
            await conn.execute("BEGIN IMMEDIATE")
            await conn.execute("UPDATE instances SET status='running' WHERE id=?", (instance_id,))
            inside.set()
            await asyncio.sleep(3600)

    task = asyncio.create_task(interrupted_unit())
    await inside.wait()
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task

    row = await db.get_instance(instance_id)
    assert row is not None and row["status"] == "ready", "half a transaction leaked"
    # The next unit can open its own transaction on the same connection.
    assert await db.claim_ready_warm("Owner/repo", job_id=1) is not None


async def test_uncommitted_work_is_discarded_when_the_unit_ends(db: Database) -> None:
    instance_id = await db.create_instance(5000, "192.0.2.10", "warm", "ready", "Owner/repo")
    async with db.connect() as conn:
        await conn.execute("UPDATE instances SET status='running' WHERE id=?", (instance_id,))
        # no commit: a per-call connection would have dropped this on close

    row = await db.get_instance(instance_id)
    assert row is not None and row["status"] == "ready"


async def test_a_failing_unit_does_not_poison_the_connection(db: Database) -> None:
    with pytest.raises(RuntimeError, match="boom"):
        async with db.connect() as conn:
            await conn.execute("BEGIN IMMEDIATE")
            await conn.execute("DELETE FROM jobs")
            raise RuntimeError("boom")

    assert await db.claim_next_job() is None  # BEGIN IMMEDIATE works again


async def test_a_connection_whose_rollback_fails_is_discarded(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If the rollback itself fails, the next unit must not inherit (and commit)
    the half-finished transaction: the connection is thrown away instead."""
    instance_id = await db.create_instance(5000, "192.0.2.10", "warm", "ready", "Owner/repo")
    before = database_threads()

    async def failing_rollback() -> None:
        raise sqlite3.OperationalError("disk I/O error")

    with pytest.raises(RuntimeError, match="boom"):
        async with db.connect() as conn:
            monkeypatch.setattr(conn, "rollback", failing_rollback)
            await conn.execute("BEGIN IMMEDIATE")
            await conn.execute("UPDATE instances SET status='running' WHERE id=?", (instance_id,))
            raise RuntimeError("boom")

    assert not any(thread.is_alive() for thread in before), "old connection must be closed"
    row = await db.get_instance(instance_id)  # reopens a fresh connection
    assert row is not None and row["status"] == "ready"


# --- the teardown race ---------------------------------------------------------


@pytest.mark.parametrize("attempt", range(REPEATS))
def test_cancel_mid_query_then_close_leaves_nothing_to_report(
    tmp_path: Path, thread_exceptions: list[BaseException], attempt: int
) -> None:
    before = database_threads()

    async def scenario() -> None:
        database = Database(str(tmp_path / f"state-{attempt}.db"))
        await database.initialize()
        task = asyncio.create_task(database._fetchone(SLOW_QUERY, (SLOW_ROWS,)))
        await _wait_until_in_flight(task)
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        await database.close()

    asyncio.run(scenario())  # closes the loop as soon as close() returns

    # Checked immediately, with no grace period: a worker still alive here is
    # one that could post into the loop that was just closed.
    assert database_threads() - before == set()
    assert thread_exceptions == []


@pytest.mark.parametrize("attempt", range(REPEATS))
def test_cancel_twice_then_close_still_drains_the_worker(
    tmp_path: Path,
    thread_exceptions: list[BaseException],
    monkeypatch: pytest.MonkeyPatch,
    attempt: int,
) -> None:
    """A second cancel abandons the rollback the first one queued.

    The task then finishes while its statement and its rollback are both still
    queued on the worker — the exact state that used to outlive the loop.
    close() must drain both before it returns.
    """
    before = database_threads()

    async def scenario() -> None:
        database = Database(str(tmp_path / f"state-{attempt}.db"))
        await database.initialize()
        conn = database._conn
        assert conn is not None
        original_rollback = conn.rollback
        rollback_started = asyncio.Event()

        async def spying_rollback() -> None:
            rollback_started.set()
            await original_rollback()

        monkeypatch.setattr(conn, "rollback", spying_rollback)

        task = asyncio.create_task(database._fetchone(SLOW_QUERY, (SLOW_ROWS,)))
        await _wait_until_in_flight(task)
        task.cancel()
        # Second cancel only once the first one is provably inside the
        # shielded rollback, so this always exercises the abandoned-rollback path.
        await rollback_started.wait()
        assert not task.done()
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        await database.close()

    asyncio.run(scenario())

    assert database_threads() - before == set()
    assert thread_exceptions == []


@pytest.mark.parametrize("attempt", range(REPEATS))
def test_immediate_stop_with_queries_in_flight_leaves_nothing_to_report(
    tmp_path: Path, thread_exceptions: list[BaseException], attempt: int
) -> None:
    """`Orchestrator.stop()` with no drain window, while detached work is mid-query."""
    before = database_threads()

    async def scenario() -> None:
        database = Database(str(tmp_path / f"state-{attempt}.db"))
        await database.initialize()
        orch = Orchestrator(
            make_settings(),
            database,
            cast(Any, FakeGitHub()),
            cast(Any, FakeProxmox()),
            cast(Any, FakeBroker()),
        )

        async def slow_reader() -> None:
            while True:
                await database._fetchone(SLOW_QUERY, (SLOW_ROWS,))

        async def busy_writer() -> None:
            n = 0
            while True:
                n += 1
                await database.record_delivery(f"d-{n}", "workflow_job", "queued", True, "ok")
                await database.claim_next_job()

        tasks = [
            asyncio.create_task(slow_reader()),
            asyncio.create_task(busy_writer()),
            asyncio.create_task(busy_writer()),
        ]
        orch._background_tasks.update(tasks)
        await _wait_until_in_flight(tasks[0])

        await orch.stop(drain_seconds=0)

        assert all(task.cancelled() for task in tasks)

    asyncio.run(scenario())

    assert database_threads() - before == set()
    assert thread_exceptions == []
