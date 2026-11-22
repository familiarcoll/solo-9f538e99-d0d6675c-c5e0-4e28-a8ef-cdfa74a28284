#!/usr/bin/env python3
"""Reproducible API self-check for the retention-rule correction.

It creates a throw-away SQLite volume in the *legacy* schema (no
``rules_version`` column), seeds it with a pending plan whose ceiling was
computed by the old order-dependent rules, starts the API against that volume,
and verifies over HTTP:

1. the old plan is still retrievable by its original id with its original
   ceiling;
2. committing that pending plan is rejected with ``plan_requires_recompute``
   and leaves the boundary, version and commit history untouched;
3. re-submitting the same snapshot (and the same snapshot with records in the
   opposite order) returns one corrected plan under the new rules;
4. committing the corrected plan follows the normal expected-version and
   forward-only boundary rules.

Only the Python standard library is used.  Usage::

    python scripts/legacy_volume_check.py [port]
"""

from __future__ import annotations

import json
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

SIZE = 16 * 1024 * 1024
LEGACY_SCHEMA = """
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE plans (
    plan_id              TEXT PRIMARY KEY,
    snapshot_hash        TEXT NOT NULL UNIQUE,
    snapshot_json        TEXT NOT NULL,
    reclaimable          INTEGER NOT NULL,
    highest_segment_lsn  INTEGER,
    cutoff_lsn           INTEGER NOT NULL,
    protection_points    TEXT NOT NULL,
    blockers             TEXT NOT NULL,
    segment_size         INTEGER NOT NULL,
    created_at           TEXT NOT NULL,
    committed            INTEGER NOT NULL DEFAULT 0,
    commit_version       INTEGER
);
CREATE TABLE boundary_log (
    version      INTEGER PRIMARY KEY AUTOINCREMENT,
    old_lsn      INTEGER NOT NULL,
    new_lsn      INTEGER NOT NULL,
    plan_id      TEXT NOT NULL,
    committed_at TEXT NOT NULL
);
"""

# Same snapshot collection the old engine evaluated last-wins: the fast record
# came last, so the legacy plan proposed ceiling segment 4 while the smallest
# (correct) ceiling is segment 2.
SNAPSHOT = {
    "segment_size": SIZE,
    "current_segment_start_lsn": 5 * SIZE,
    "current_segment_end_lsn": 6 * SIZE,
    "backup_start_lsn": 6 * SIZE,
    "standbys": [
        {"name": "shared", "replayed_lsn": 2 * SIZE + 5},
        {"name": "shared", "replayed_lsn": 6 * SIZE},
    ],
    "slots": [],
}
LEGACY_CEILING = 4 * SIZE
SAFE_CEILING = SIZE

_failures: list[str] = []


def check(name: str, condition: bool, detail: str = "") -> None:
    print(f"[{'PASS' if condition else 'FAIL'}] {name}"
          + (f" -- {detail}" if detail and not condition else ""))
    if not condition:
        _failures.append(name)


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def seed_legacy_db(path: str) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.executescript(LEGACY_SCHEMA)
        conn.executemany(
            "INSERT INTO meta(key, value) VALUES (?, ?)",
            [
                ("boundary_lsn", "0"),
                ("boundary_version", "0"),
                ("boundary_updated_at", "2026-01-01T00:00:00+00:00"),
            ],
        )
        conn.execute(
            """
            INSERT INTO plans(plan_id, snapshot_hash, snapshot_json, reclaimable,
                              highest_segment_lsn, cutoff_lsn, protection_points,
                              blockers, segment_size, created_at, committed,
                              commit_version)
            VALUES (?, ?, ?, 1, ?, ?, ?, ?, ?, ?, 0, NULL)
            """,
            (
                "legacy-unsafe",
                "legacy-hash-unsafe",
                json.dumps(SNAPSHOT, sort_keys=True),
                LEGACY_CEILING,
                5 * SIZE,
                json.dumps(
                    {
                        "current_segment": "0/05000000",
                        "backup": "0/06000000",
                        "standby:shared": "0/05000000",
                    }
                ),
                "[]",
                SIZE,
                "2026-01-01T00:00:00+00:00",
            ),
        )
        conn.commit()
    finally:
        conn.close()


def call(base: str, method: str, path: str, payload: dict | None = None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(
        base + path, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def wait_healthy(base: str, proc: subprocess.Popen, timeout: float = 30.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            raise SystemExit("server exited early; see output above")
        try:
            code, _ = call(base, "GET", "/health")
            if code == 200:
                return
        except OSError:
            pass
        time.sleep(0.2)
    raise SystemExit("server did not become healthy in time")


def main() -> int:
    port = int(sys.argv[1]) if len(sys.argv) > 1 else free_port()
    base = f"http://127.0.0.1:{port}"
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    with tempfile.TemporaryDirectory() as tmp:
        db_path = os.path.join(tmp, "wal_retention.db")
        seed_legacy_db(db_path)
        env = {**os.environ, "WAL_REHEARSAL_DB": db_path}
        proc = subprocess.Popen(
            [
                sys.executable, "-m", "uvicorn", "app.main:app",
                "--host", "127.0.0.1", "--port", str(port), "--log-level", "warning",
            ],
            cwd=root,
            env=env,
        )
        try:
            wait_healthy(base, proc)

            code, legacy = call(base, "GET", "/plans/legacy-unsafe")
            check(
                "legacy plan retrievable by original id with original ceiling",
                code == 200
                and legacy["highest_reclaimable_segment_start_lsn"] == LEGACY_CEILING
                and legacy["rules_version"] == 1
                and legacy["requires_recompute"] is True,
                str(legacy),
            )

            code, rejected = call(
                base, "POST", "/plans/legacy-unsafe/commit", {"expected_version": 0}
            )
            detail = rejected.get("detail", {})
            check(
                "unsafe pending legacy plan is rejected with a redo hint",
                code == 409
                and detail.get("error") == "plan_requires_recompute"
                and detail.get("stored_highest_reclaimable_segment_start_lsn")
                == LEGACY_CEILING
                and detail.get("safe_highest_reclaimable_segment_start_lsn")
                == SAFE_CEILING
                and "reclaim" in detail.get("next_action", ""),
                str(rejected),
            )

            code, boundary = call(base, "GET", "/boundary")
            check(
                "rejection leaves boundary, version and history untouched",
                code == 200
                and boundary["version"] == 0
                and boundary["boundary_lsn"] == 0,
                str(boundary),
            )

            reversed_snapshot = {
                **SNAPSHOT,
                "standbys": list(reversed(SNAPSHOT["standbys"])),
            }
            code, corrected = call(base, "POST", "/reclaim", SNAPSHOT)
            code2, corrected_reversed = call(base, "POST", "/reclaim", reversed_snapshot)
            check(
                "resubmitted snapshot yields the corrected plan",
                code == 201
                and corrected["rules_version"] == 2
                and corrected["requires_recompute"] is False
                and corrected["cutoff_lsn"] == 2 * SIZE + 5
                and corrected["highest_reclaimable_segment_start_lsn"] == SAFE_CEILING,
                str(corrected),
            )
            check(
                "reordered retry returns the same corrected plan",
                code2 == 201
                and corrected_reversed["plan_id"] == corrected["plan_id"]
                and corrected_reversed["snapshot_hash"] == corrected["snapshot_hash"]
                and corrected_reversed["highest_reclaimable_segment_start_lsn"]
                == SAFE_CEILING,
                f"{corrected.get('plan_id')} vs {corrected_reversed.get('plan_id')}",
            )

            code, commit = call(
                base, "POST", f"/plans/{corrected['plan_id']}/commit",
                {"expected_version": 0},
            )
            check(
                "corrected plan commits within the safe range",
                code == 200
                and commit["committed"] is True
                and commit["version"] == 1
                and commit["boundary_lsn"] == SAFE_CEILING,
                str(commit),
            )

            code, legacy_after = call(base, "GET", "/plans/legacy-unsafe")
            check(
                "legacy row still reports its original numbers",
                code == 200
                and legacy_after["highest_reclaimable_segment_start_lsn"]
                == LEGACY_CEILING,
                str(legacy_after),
            )
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()

    print()
    if _failures:
        print(f"{len(_failures)} check(s) FAILED: {', '.join(_failures)}")
        return 1
    print("All legacy-volume checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
