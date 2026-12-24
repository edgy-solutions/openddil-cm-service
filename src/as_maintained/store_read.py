"""Read-only access to a tier's own asset_cm_state row.

Restate holds an asset's whole record, and the upgrade-time Restate wipe
destroys it. The tier store survives that wipe, and its row carries the same
manual discrepancies, installed parts and mod history this service last
emitted, so the store (not Restate) is where a fault's first-observed time and
the applied mods and replaced parts are kept. It also reads the closes the
service withheld for want of labels or a tier (failure_episodes_withheld), so a
declaration after a wipe can still release them. This is the only module that
talks to postgres, and it only reads: the connection is read-only by
construction and every statement is a SELECT. Manual discrepancies, parts
and mod history are restored; analyzer discrepancies are still recomputed from
the baseline, so they are not custody records. A reset empties the store, so after a reset nothing
is found here and a fault opens a new episode, as intended.
"""

from __future__ import annotations

import json
import logging

import asyncpg

logger = logging.getLogger(__name__)


async def read_manual_discrepancies(
    dsn: str | None, asset_id: str,
) -> list[dict] | None:
    """Return the stored manual discrepancies, or None when there is no row.

    `dsn` None means the standard PG* environment (asyncpg reads it).
    Errors propagate: the caller must not treat an unreachable store as an
    empty one.
    """
    conn = await asyncpg.connect(
        dsn, server_settings={"default_transaction_read_only": "on"}, timeout=5,
    )
    try:
        row = await conn.fetchrow(
            "SELECT manual_discrepancies FROM asset_cm_state WHERE asset_id = $1",
            asset_id,
        )
    finally:
        await conn.close()
    if row is None:
        return None
    value = row["manual_discrepancies"]
    if isinstance(value, (str, bytes)):
        value = json.loads(value)
    return value if isinstance(value, list) else []


async def read_maintained_history(dsn: str | None, asset_id: str) -> dict | None:
    """Return the stored baseline id, installed parts and mod history.

    None when there is no row. The result is
    {"baseline_id": str | None, "installed": list, "mod_status": list}.
    Errors propagate, as in read_manual_discrepancies.
    """
    conn = await asyncpg.connect(
        dsn, server_settings={"default_transaction_read_only": "on"}, timeout=5,
    )
    try:
        row = await conn.fetchrow(
            "SELECT baseline_id, installed, mod_status FROM asset_cm_state "
            "WHERE asset_id = $1",
            asset_id,
        )
    finally:
        await conn.close()
    if row is None:
        return None

    def _as_list(value):
        if isinstance(value, (str, bytes)):
            value = json.loads(value)
        return value if isinstance(value, list) else []

    return {
        "baseline_id": row["baseline_id"],
        "installed": _as_list(row["installed"]),
        "mod_status": _as_list(row["mod_status"]),
    }


async def read_declared_baseline(dsn: str | None, asset_id: str) -> str | None:
    """Return the baseline id the asset's declaration names, or None.

    None covers no declaration row, an empty baseline id, and a store older
    than the declaration schema (the table is absent). `dsn` None means the
    standard PG* environment. Any other error propagates: the caller must not
    treat an unreachable store as "no declaration".
    """
    conn = await asyncpg.connect(
        dsn, server_settings={"default_transaction_read_only": "on"}, timeout=5,
    )
    try:
        row = await conn.fetchrow(
            "SELECT baseline_id FROM asset_declaration WHERE asset_id = $1",
            asset_id,
        )
    except asyncpg.exceptions.UndefinedTableError:
        logger.warning("asset_declaration table is absent; no declared baselines")
        return None
    finally:
        await conn.close()
    if row is None:
        return None
    return row["baseline_id"] or None


_WITHHELD_CLOSES_SQL = (
    "SELECT w.body FROM failure_episodes_withheld w "
    "WHERE w.asset_id = $1 AND w.stage IN ('emit','backfill') "
    "AND w.reason = ANY($2::text[]) "
    "AND w.episode_id <> '' AND w.detected_at IS NOT NULL "
    "AND NOT EXISTS (SELECT 1 FROM failure_episodes f "
    "WHERE f.episode_id = w.episode_id AND f.detected_at = w.detected_at) "
    "ORDER BY w.detected_at, w.episode_id"
)


async def read_withheld_closes(
    dsn: str | None, asset_id: str, reasons: list[str],
) -> list[dict]:
    """Return the withheld wire records of this asset's closes that are not
    yet in failure_episodes and were withheld for one of `reasons`.

    Each item is the withheld record (the closed episode is under
    "episode"). Errors propagate, as in read_manual_discrepancies.
    """
    conn = await asyncpg.connect(
        dsn, server_settings={"default_transaction_read_only": "on"}, timeout=5,
    )
    try:
        rows = await conn.fetch(_WITHHELD_CLOSES_SQL, asset_id, list(reasons))
    finally:
        await conn.close()
    out: list[dict] = []
    for row in rows:
        body = row["body"]
        if isinstance(body, (str, bytes)):
            body = json.loads(body)
        if isinstance(body, dict):
            out.append(body)
    return out
