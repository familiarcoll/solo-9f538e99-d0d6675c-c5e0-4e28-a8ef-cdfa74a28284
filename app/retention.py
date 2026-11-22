"""Pure retention-boundary calculation.

Given one immutable snapshot of protection points (current WAL segment,
physical standbys, the backup pin and replication slots), compute the highest
*complete* WAL segment that can be safely recycled.

Protection rules implemented here:

1. The segment currently being written is never reclaimable, so the cutoff can
   never pass ``current_segment_start_lsn``.
2. Every physical standby must have replayed past a segment before it may be
   removed: the slowest (lowest replayed LSN) standby is the binding one.
3. The backup task pins WAL from its fixed ``backup_start_lsn``.
4. Active replication slots retain WAL back to their ``restart_lsn``.
5. An invalid/inactive slot can never be ignored: it is reported as a blocker
   and makes the whole snapshot non-reclaimable.

Duplicate records are first-class: several records of the same kind with the
same name are all evaluated, and the *smallest valid LSN* for that name is the
protection point.  Input order therefore can never widen the reclaim range.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field

from .lsn import (
    format_lsn,
    highest_reclaimable_segment_start,
    next_segment_start,
)
from .schemas import ReclaimRequest

# Bumped whenever the safety rules change.  Stored plans carry the version of
# the rules that produced them, so legacy rows keep their original numbers while
# new submissions are keyed under a versioned snapshot hash.
RULES_VERSION = 2


@dataclass
class RetentionPlan:
    reclaimable: bool
    highest_reclaimable_segment_start_lsn: int | None
    cutoff_lsn: int
    protection_points: dict[str, str]
    blockers: list[dict[str, str]] = field(default_factory=list)


def _merge_standbys(standbys) -> list[dict]:
    """One entry per name, holding the smallest (slowest) replayed LSN."""
    merged: dict[str, int] = {}
    for standby in standbys:
        current = merged.get(standby.name)
        if current is None or standby.replayed_lsn < current:
            merged[standby.name] = standby.replayed_lsn
    return [
        {"name": name, "replayed_lsn": merged[name]}
        for name in sorted(merged)
    ]


def _merge_slots(slots) -> list[dict]:
    """One entry per name: inactive if *any* record is inactive, and the
    smallest valid (non-NULL) restart_lsn among the records."""
    merged: dict[str, dict] = {}
    for slot in slots:
        entry = merged.setdefault(
            slot.name, {"name": slot.name, "active": True, "restart_lsn": None}
        )
        entry["active"] = entry["active"] and slot.active
        if slot.restart_lsn is not None:
            current = entry["restart_lsn"]
            if current is None or slot.restart_lsn < current:
                entry["restart_lsn"] = slot.restart_lsn
    return [merged[name] for name in sorted(merged)]


def canonical_snapshot(req: ReclaimRequest) -> dict:
    """Deterministic, order-independent representation of a snapshot.

    Same-kind, same-name records are merged exactly as the rules evaluate them
    (smallest valid LSN; inactive slot wins), so reordering records – or
    resending the same collection twice – cannot change the snapshot identity.
    """
    return {
        "segment_size": req.segment_size,
        "current_segment_start_lsn": req.current_segment_start_lsn,
        "current_segment_end_lsn": req.current_segment_end_lsn,
        "backup_start_lsn": req.backup_start_lsn,
        "standbys": _merge_standbys(req.standbys),
        "slots": _merge_slots(req.slots),
    }


def snapshot_hash(req: ReclaimRequest) -> str:
    """Stable, rules-versioned hash of a snapshot.

    Including ``RULES_VERSION`` keeps corrected plans distinct from legacy rows
    that were written under the old, order-dependent rules.
    """
    blob = json.dumps(
        {"rules_version": RULES_VERSION, "snapshot": canonical_snapshot(req)},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(blob).hexdigest()


def _validate_current_segment(req: ReclaimRequest) -> None:
    start = req.current_segment_start_lsn
    end = req.current_segment_end_lsn
    size = req.segment_size
    if end <= start:
        raise ValueError(
            "current_segment_end_lsn must be greater than current_segment_start_lsn"
        )
    if start % size != 0:
        raise ValueError("current_segment_start_lsn must be aligned to segment_size")
    if end != start + size:
        raise ValueError(
            "current_segment_end_lsn must equal current_segment_start_lsn + segment_size"
        )


def compute_plan(req: ReclaimRequest) -> RetentionPlan:
    """Compute the reclaim plan for a single snapshot.

    Every record is evaluated.  Records of the same kind and name are merged by
    taking the *smallest valid LSN*, so reordering same-named standbys or slots
    can never enlarge the reclaim range.
    """
    _validate_current_segment(req)

    merged_standbys = _merge_standbys(req.standbys)
    merged_slots = _merge_slots(req.slots)

    # Rule 5: invalidated slots block everything and must never be ignored.
    # A name is invalid when *any* record for it is inactive; sorting keeps the
    # response deterministic regardless of input order.
    invalid_slot_names = sorted(
        slot["name"] for slot in merged_slots if not slot["active"]
    )
    if invalid_slot_names:
        blockers = [
            {
                "type": "invalid_slot",
                "name": name,
                "detail": (
                    "replication slot is not active; its restart_lsn cannot "
                    "be trusted to advance, so WAL reclaim is blocked"
                ),
            }
            for name in invalid_slot_names
        ]
        return RetentionPlan(
            reclaimable=False,
            highest_reclaimable_segment_start_lsn=None,
            cutoff_lsn=req.current_segment_start_lsn,
            protection_points={},
            blockers=blockers,
        )

    # Every protection point contributes an LSN that WAL must be retained at.
    points: dict[str, int] = {}

    # Rule 1: the in-use segment. Retain from its start (cutoff <= start).
    points["current_segment"] = req.current_segment_start_lsn

    # Rule 2: every physical standby; duplicates of one name resolve to the
    # slowest (smallest) replayed LSN.
    for standby in merged_standbys:
        points[f"standby:{standby['name']}"] = standby["replayed_lsn"]

    # Rule 3: backup pin.
    points["backup"] = req.backup_start_lsn

    # Rule 4: active replication slots.  A NULL restart_lsn is not a valid
    # LSN and pins nothing, but other records with the same name still count.
    for slot in merged_slots:
        if slot["restart_lsn"] is not None:
            points[f"slot:{slot['name']}"] = slot["restart_lsn"]

    cutoff_lsn = min(points.values())
    highest = highest_reclaimable_segment_start(cutoff_lsn, req.segment_size)

    return RetentionPlan(
        reclaimable=highest is not None,
        highest_reclaimable_segment_start_lsn=highest,
        cutoff_lsn=cutoff_lsn,
        protection_points={name: format_lsn(lsn) for name, lsn in points.items()},
        blockers=[],
    )


def recompute_from_snapshot(snapshot: dict) -> RetentionPlan:
    """Re-evaluate a stored snapshot under the current rules.

    Used to audit plans persisted by an older rules version before they are
    allowed to advance the durable boundary.
    """
    return compute_plan(ReclaimRequest.model_validate(snapshot))


def describe_boundary(lsn: int | None, segment_size: int) -> str | None:
    """Human-readable segment boundary, e.g. '000000010000000000000003'."""
    if lsn is None:
        return None
    # PostgreSQL segment file name: 8 hex timeline + 16 hex logical segment no.
    logical = lsn // segment_size
    return f"00000001{logical:016X}"


def segment_after(lsn: int, segment_size: int) -> int:
    return next_segment_start(lsn, segment_size)
