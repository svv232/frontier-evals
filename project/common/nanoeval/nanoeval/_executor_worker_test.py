from __future__ import annotations

import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Generator

import nanoeval._executor_worker as executor_worker


class _BarrierConnection:
    def __init__(self, connection: sqlite3.Connection, barrier: threading.Barrier):
        self._connection = connection
        self._barrier = barrier

    def execute(self, sql: str, parameters: tuple[object, ...] = ()) -> sqlite3.Cursor:
        if sql.strip().upper().startswith("BEGIN EXCLUSIVE"):
            self._barrier.wait(timeout=5)
        return self._connection.execute(sql, parameters)


class _TestDb:
    def __init__(self, path: Path, barrier: threading.Barrier):
        self._path = path
        self._barrier = barrier

    @contextmanager
    def conn(self) -> Generator[_BarrierConnection, None, None]:
        with sqlite3.connect(self._path, timeout=5) as connection:
            yield _BarrierConnection(connection, self._barrier)


def test_global_concurrency_check_is_atomic(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "run.db"
    with sqlite3.connect(db_path) as connection:
        connection.executescript(
            """
            CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE eval (run_id TEXT PRIMARY KEY, spec BLOB, concurrency INTEGER NOT NULL);
            CREATE TABLE task (
                eval_id TEXT NOT NULL,
                task BLOB NOT NULL,
                result BLOB,
                executor_pid INTEGER,
                start_time TIMESTAMP
            );
            INSERT INTO metadata VALUES ('max_concurrency', '1');
            INSERT INTO eval VALUES ('eval-1', X'00', 2);
            INSERT INTO task (eval_id, task) VALUES ('eval-1', X'00');
            INSERT INTO task (eval_id, task) VALUES ('eval-1', X'00');
            """
        )

    barrier = threading.Barrier(2)
    test_db = _TestDb(db_path, barrier)
    monkeypatch.setattr(executor_worker.db, "conn", test_db.conn)
    monkeypatch.setattr(executor_worker.dill, "loads", lambda _: object())
    monkeypatch.setattr(executor_worker.db, "cached_deserialize", lambda _: object())
    monkeypatch.setattr(
        executor_worker,
        "_get_recorder_cached",
        lambda eval_id: SimpleNamespace(run_spec=SimpleNamespace(run_id=eval_id)),
    )

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: executor_worker._maybe_pull_task_from_queue(), range(2)))

    assert sum(result is not None for result in results) == 1
    with sqlite3.connect(db_path) as connection:
        num_running = connection.execute(
            "SELECT COUNT(*) FROM task WHERE executor_pid IS NOT NULL AND result IS NULL"
        ).fetchone()[0]
    assert num_running == 1
