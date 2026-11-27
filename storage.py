import sqlite3
import threading
import json
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

class StateStore:
    def __init__(self, db_path: str = "chronos_grid.db"):
        self.db_path = db_path
        self._lock = threading.Lock()
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        return conn

    def _init_db(self) -> None:
        with self._lock, self._connect() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS tasks (
                    task_id TEXT PRIMARY KEY,
                    suite_name TEXT NOT NULL,
                    task_type TEXT NOT NULL,
                    target_url TEXT NOT NULL,
                    expected_status INTEGER DEFAULT 200,
                    depends_on TEXT DEFAULT '[]',
                    status TEXT DEFAULT 'PENDING',
                    attempts INTEGER DEFAULT 0,
                    max_retries INTEGER DEFAULT 2,
                    latency_ms REAL DEFAULT 0.0,
                    error_trace TEXT DEFAULT '',
                    triage_bucket TEXT DEFAULT '',
                    updated_at TEXT
                )
            """)

    def upsert_task(
        self,
        task_id: str,
        suite_name: str,
        task_type: str,
        target_url: str,
        expected_status: int = 200,
        depends_on: Optional[List[str]] = None,
        max_retries: int = 2,
    ) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._lock, self._connect() as conn:
            conn.execute("""
                INSERT INTO tasks (task_id, suite_name, task_type, target_url, expected_status, depends_on, status, attempts, max_retries, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, 'PENDING', 0, ?, ?)
                ON CONFLICT(task_id) DO UPDATE SET
                    suite_name=excluded.suite_name,
                    task_type=excluded.task_type,
                    target_url=excluded.target_url,
                    expected_status=excluded.expected_status,
                    depends_on=excluded.depends_on,
                    status='PENDING',
                    attempts=0,
                    max_retries=excluded.max_retries,
                    latency_ms=0.0,
                    error_trace='',
                    triage_bucket='',
                    updated_at=excluded.updated_at
            """, (task_id, suite_name, task_type, target_url, expected_status, json.dumps(depends_on or []), max_retries, now))

    def update_result(
        self,
        task_id: str,
        status: str,
        attempts: int,
        latency_ms: float,
        error_trace: str = "",
        triage_bucket: str = "",
    ) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._lock, self._connect() as conn:
            conn.execute("""
                UPDATE tasks
                SET status=?, attempts=?, latency_ms=?, error_trace=?, triage_bucket=?, updated_at=?
                WHERE task_id=?
            """, (status, attempts, round(latency_ms, 2), error_trace, triage_bucket, now, task_id))

    def get_all_tasks(self) -> List[Dict[str, Any]]:
        with self._lock, self._connect() as conn:
            rows = conn.execute("SELECT * FROM tasks ORDER BY rowid ASC").fetchall()
            result = []
            for r in rows:
                d = dict(r)
                d["depends_on"] = json.loads(d["depends_on"])
                result.append(d)
            return result