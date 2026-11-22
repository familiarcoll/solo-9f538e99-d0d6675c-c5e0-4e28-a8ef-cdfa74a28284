"""Legacy SQLite volume: pending plans computed by the old rules.

A plan written before the correction may under-count same-named protection
points and therefore propose a reclaim ceiling that is wider than the snapshot
actually allows.  Such a *pending* plan must be rejected at commit time without
touching the boundary, version or commit history, and the caller must resubmit
the snapshot to get a corrected plan.  Legacy plans that are still within the
safe range keep working under the normal expected-version rules.
"""

from __future__ import annotations

import json
import sqlite3

import pytest
from fastapi.testclient import TestClient

import app.main as main
from app.retention import RULES_VERSION

SIZE = 16 * 1024 * 1024

# Schema exactly as shipped before ``rules_version`` was introduced.
_LEGACY_SCHEMA = """
CREATE TABLE meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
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


def _legacy_snapshot(current_seg, backup, standbys=None, slots=None):
    """Snapshot in the legacy canonical form (sorted by name, order preserved)."""
    return {
        "segment_size": SIZE,
        "current_segment_start_lsn": current_seg * SIZE,
        "current_segment_end_lsn": (current_seg + 1) * SIZE,
        "backup_start_lsn": backup * SIZE,
        "standbys": standbys or [],
        "slots": slots or [],
    }


def _write_legacy_db(path, plans, boundary_lsn=0, version=0):
    conn = sqlite3.connect(path)
    try:
        conn.executescript(_LEGACY_SCHEMA)
        conn.executemany(
            "INSERT INTO meta(key, value) VALUES (?, ?)",
            [
                ("boundary_lsn", str(boundary_lsn)),
                ("boundary_version", str(version)),
                ("boundary_updated_at", "2026-01-01T00:00:00+00:00"),
            ],
        )
        for plan in plans:
            conn.execute(
                """
                INSERT INTO plans(plan_id, snapshot_hash, snapshot_json,
                                  reclaimable, highest_segment_lsn, cutoff_lsn,
                                  protection_points, blockers, segment_size,
                                  created_at, committed, commit_version)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    plan["plan_id"],
                    plan["snapshot_hash"],
                    json.dumps(plan["snapshot"], sort_keys=True),
                    int(plan["reclaimable"]),
                    plan["highest_segment_lsn"],
                    plan["cutoff_lsn"],
                    json.dumps(plan["protection_points"], sort_keys=True),
                    json.dumps([]),
                    SIZE,
                    "2026-01-01T00:00:00+00:00",
                    int(plan.get("committed", 0)),
                    plan.get("commit_version"),
                ),
            )
        conn.commit()
    finally:
        conn.close()


@pytest.fixture()
def legacy(tmp_path, monkeypatch):
    """Install a legacy DB and hand back a TestClient plus seed helper."""
    path = str(tmp_path / "legacy.db")
    monkeypatch.setenv("WAL_REHEARSAL_DB", path)
    import importlib

    importlib.reload(main)

    def install(plans, boundary_lsn=0, version=0):
        _write_legacy_db(path, plans, boundary_lsn=boundary_lsn, version=version)
        storage = main.Storage(path)
        main._storage = storage
        client = TestClient(main.app)
        client.storage = storage
        client.db_path = path
        return client

    created: list[TestClient] = []

    def factory(plans, **kwargs):
        client = install(plans, **kwargs)
        created.append(client)
        return client

    yield factory
    for client in created:
        try:
            client.storage.close()
        except Exception:
            pass
    main._storage = None


# The old engine let the *last* same-named standby win.  With the fast record
# last it stored a cutoff at segment 5 (ceiling segment 4), but the snapshot's
# true safe ceiling (slowest record wins, segment 2+5) is segment 1.
_UNSAFE_SNAPSHOT = _legacy_snapshot(
    5,
    6,
    standbys=[
        {"name": "shared", "replayed_lsn": 2 * SIZE + 5},
        {"name": "shared", "replayed_lsn": 6 * SIZE},
    ],
)

_UNSAFE_PLAN = {
    "plan_id": "legacy-unsafe",
    "snapshot_hash": "legacy-hash-unsafe",
    "snapshot": _UNSAFE_SNAPSHOT,
    "reclaimable": True,
    "highest_segment_lsn": 4 * SIZE,
    "cutoff_lsn": 5 * SIZE,
    "protection_points": {
        "current_segment": "0/05000000",
        "backup": "0/06000000",
        "standby:shared": "0/05000000",
    },
}

_SAFE_SNAPSHOT = _legacy_snapshot(3, 4)
_SAFE_PLAN = {
    "plan_id": "legacy-safe",
    "snapshot_hash": "legacy-hash-safe",
    "snapshot": _SAFE_SNAPSHOT,
    "reclaimable": True,
    "highest_segment_lsn": 2 * SIZE,
    "cutoff_lsn": 3 * SIZE,
    "protection_points": {"current_segment": "0/03000000", "backup": "0/04000000"},
}


def test_legacy_volume_is_migrated_and_old_plan_stays_queryable(legacy):
    client = legacy([_UNSAFE_PLAN])
    fetched = client.get("/plans/legacy-unsafe")
    assert fetched.status_code == 200
    body = fetched.json()
    assert body["plan_id"] == "legacy-unsafe"
    # Numbers stay exactly as originally computed.
    assert body["highest_reclaimable_segment_start_lsn"] == 4 * SIZE
    assert body["rules_version"] == 1
    assert body["requires_recompute"] is True
    # Listing also exposes the legacy marking.
    listed = {p["plan_id"]: p for p in client.get("/plans").json()}
    assert listed["legacy-unsafe"]["requires_recompute"] is True


def test_unsafe_legacy_plan_is_rejected_without_state_change(legacy):
    client = legacy(
        [_UNSAFE_PLAN],
        boundary_lsn=SIZE,
        version=7,
    )

    r = client.post(
        "/plans/legacy-unsafe/commit", json={"expected_version": 7}
    )
    assert r.status_code == 409
    detail = r.json()["detail"]
    assert detail["error"] == "plan_requires_recompute"
    assert detail["plan_id"] == "legacy-unsafe"
    assert detail["stored_highest_reclaimable_segment_start_lsn"] == 4 * SIZE
    assert detail["safe_highest_reclaimable_segment_start_lsn"] == SIZE
    assert detail["current_version"] == 7
    assert detail["current_boundary_lsn"] == SIZE
    assert "reclaim" in detail["next_action"]

    # Boundary, version and commit history are untouched.
    boundary = client.get("/boundary").json()
    assert boundary["version"] == 7
    assert boundary["boundary_lsn"] == SIZE
    with sqlite3.connect(client.db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM boundary_log").fetchone()[0] == 0
    # The old plan remains retrievable by its original id.
    assert client.get("/plans/legacy-unsafe").status_code == 200


def test_resubmitting_snapshot_yields_corrected_plan_that_commits(legacy):
    client = legacy([_UNSAFE_PLAN])

    # Re-submit the very same snapshot: the corrected rules apply and the
    # versioned hash keeps it distinct from the legacy row.
    resubmitted = client.post(
        "/reclaim",
        json={
            "current_segment_start_lsn": 5 * SIZE,
            "current_segment_end_lsn": 6 * SIZE,
            "backup_start_lsn": 6 * SIZE,
            "segment_size": SIZE,
            "standbys": list(_UNSAFE_SNAPSHOT["standbys"]),
            "slots": [],
        },
    )
    assert resubmitted.status_code == 201
    corrected = resubmitted.json()
    assert corrected["plan_id"] != "legacy-unsafe"
    assert corrected["rules_version"] == RULES_VERSION
    assert corrected["requires_recompute"] is False
    assert corrected["highest_reclaimable_segment_start_lsn"] == SIZE

    commit = client.post(
        f"/plans/{corrected['plan_id']}/commit", json={"expected_version": 0}
    )
    assert commit.status_code == 200
    body = commit.json()
    # The corrected ceiling advances the boundary by exactly one segment,
    # rather than the over-wide four segments the legacy plan proposed.
    assert body["committed"] is True
    assert body["version"] == 1
    assert body["boundary_lsn"] == SIZE
    assert client.get("/boundary").json()["boundary_lsn"] == SIZE

    # The legacy row still exists with its original numbers.
    legacy_row = client.get("/plans/legacy-unsafe").json()
    assert legacy_row["highest_reclaimable_segment_start_lsn"] == 4 * SIZE


def test_safe_legacy_plan_commits_under_normal_rules(legacy):
    client = legacy([_SAFE_PLAN])
    commit = client.post(
        "/plans/legacy-safe/commit", json={"expected_version": 0}
    )
    assert commit.status_code == 200
    body = commit.json()
    assert body["committed"] is True
    assert body["version"] == 1
    assert body["boundary_lsn"] == 2 * SIZE


def test_safe_legacy_plan_still_honours_stale_version(legacy):
    client = legacy([_SAFE_PLAN], boundary_lsn=SIZE, version=3)
    stale = client.post(
        "/plans/legacy-safe/commit", json={"expected_version": 2}
    )
    assert stale.status_code == 409
    assert stale.json()["detail"]["error"] == "stale_version"
    assert client.get("/boundary").json()["version"] == 3


def test_committed_legacy_plan_recommit_is_plain_noop(legacy):
    plan = dict(_SAFE_PLAN, committed=1, commit_version=1)
    client = legacy([plan], boundary_lsn=2 * SIZE, version=1)
    r = client.post("/plans/legacy-safe/commit", json={"expected_version": 1})
    assert r.status_code == 200
    body = r.json()
    assert body["no_op"] is True
    assert body["version"] == 1
    # A committed legacy row is durable history, never flagged for recompute.
    assert client.get("/plans/legacy-safe").json()["requires_recompute"] is False


def test_unreadable_legacy_snapshot_cannot_commit(legacy):
    plan = dict(_SAFE_PLAN)
    plan["snapshot"] = {"not": "a snapshot"}
    client = legacy([plan])
    r = client.post("/plans/legacy-safe/commit", json={"expected_version": 0})
    assert r.status_code == 409
    assert r.json()["detail"]["error"] == "plan_requires_recompute"
    assert client.get("/boundary").json()["version"] == 0
