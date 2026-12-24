"""Read-only access to a tier's own asset_cm_state row.

Restate holds an asset's whole record, and the upgrade-time Restate wipe
destroys it. The tier store survives that wipe, and its row carries the same
manual discrepancies, installed parts and mod history this service last
emitted, so the store (not Restate) is where a fault's first-observed time and
the applied mods and replaced parts are kept. This is the only module that
talks to postgres, and it only reads: the connection is read-only by
construction and every statement is a SELECT. Besides the asset_cm_state row it
reads, read-only, an asset's asset_telemetry_windows and telemetry_latest_state
rows and its effector_launch and tactical_events rows, to freeze the asset's
condition and usage when an episode opens (read_open_context). Manual discrepancies, parts
and mod history are restored; analyzer discrepancies are still recomputed from
the baseline, so they are not custody records. A reset empties the store, so after a reset nothing
is found here and a fault opens a new episode, as intended.
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timedelta, timezone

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


MAX_COPIED_PART_CHARS = 65536
_MAX_LABELS = 4
# The whole read (connect, six statements) gets this long; closing gets a
# little more. An episode's open waits no longer than the two together. The
# read at close (read_usage) uses the same budget.
OPEN_CONTEXT_BUDGET_SECONDS = 10
_CLOSE_SECONDS = 2

SQL_WINDOWS = (
    "SELECT fluid_trends, consumable_trends, component_wear_trends, "
    "window_duration_seconds, computed_at, originator_nation, releasable_to "
    "FROM asset_telemetry_windows WHERE asset_id = $1"
)
SQL_LATEST = (
    "SELECT posture_status, posture_since, power_state, health_state, "
    "last_sample_at, originator_nation, releasable_to "
    "FROM telemetry_latest_state WHERE asset_id = $1"
)
SQL_ROUNDS = (
    "SELECT COALESCE(SUM(quantity), 0)::bigint FROM effector_launch "
    "WHERE launcher_asset_id = $1 AND launched_at <= $2"
)
SQL_ROUNDS_LABELS = (
    "SELECT DISTINCT originator_nation, releasable_to FROM effector_launch "
    "WHERE launcher_asset_id = $1 AND launched_at <= $2 LIMIT 9"
)
SQL_MOVES = (
    "SELECT count(*)::bigint FROM tactical_events WHERE subject = $1 "
    "AND type = 'openddil.posture.transition' AND data->>'to' = 'moving' "
    'AND "time" <= $2'
)
SQL_MOVES_LABELS = (
    "SELECT DISTINCT originator_nation, releasable_to FROM tactical_events "
    "WHERE subject = $1 AND type = 'openddil.posture.transition' "
    "AND data->>'to' = 'moving' AND \"time\" <= $2 LIMIT 9"
)

_METER_SQL = {
    "count:rounds": (SQL_ROUNDS, SQL_ROUNDS_LABELS),
    "count:moves": (SQL_MOVES, SQL_MOVES_LABELS),
}
READABLE_METERS = ("count:rounds", "count:moves")


def _check_meters(meters) -> tuple:
    """The kinds to read, as a tuple; an unknown kind raises before any
    connection is opened."""
    kinds = tuple(meters)
    for kind in kinds:
        if kind not in _METER_SQL:
            raise ValueError("meter kind has no reader")
    return kinds


_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _label(nation, releasable) -> dict:
    """A source row's label columns as stored beside what was read.

    A NULL releasable_to stays None and is never read as the empty list: an
    empty list is a declaration (released to nobody further) and NULL is the
    absence of one. A list holding anything but strings is kept as None too.
    """
    declared = (isinstance(releasable, list)
                and all(isinstance(x, str) for x in releasable))
    return {
        "originator_nation": nation if isinstance(nation, str) else None,
        "releasable_to": sorted(set(releasable)) if declared else None,
    }


def _ts(value) -> str | None:
    if value is None:
        return None
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def _json_col(value):
    if isinstance(value, (str, bytes)):
        return json.loads(value)
    return value


def _copied_part(values: dict, row) -> dict:
    # The label is kept with an over-size part too. That a row is over the
    # cap is itself read from the row, so it leaves under the row's label
    # like any value (failure_episodes._wire_part).
    label = _label(row["originator_nation"], row["releasable_to"])
    if len(json.dumps(values, separators=(",", ":"))) > MAX_COPIED_PART_CHARS:
        return {"status": "not_read", "reason": "too_large",
                "source_label": label}
    return {"status": "copied", "source_label": label, "values": values}


async def _meter(conn, count_sql: str, label_sql: str, asset_id: str, as_of) -> dict:
    value = await conn.fetchval(count_sql, asset_id, as_of)
    rows = await conn.fetch(label_sql, asset_id, as_of)
    labels = {}
    for r in rows:
        lbl = _label(r["originator_nation"], r["releasable_to"])
        rel = lbl["releasable_to"]
        labels[(lbl["originator_nation"],
                None if rel is None else tuple(rel))] = lbl
    ordered = [labels[k] for k in sorted(
        labels, key=lambda k: (k[0] or "", k[0] is None,
                               k[1] is None, list(k[1] or ())))]
    return {
        "status": "read",
        "value": int(value or 0),
        "source_labels": ordered[:_MAX_LABELS],
        "more_labels": len(ordered) > _MAX_LABELS or len(rows) >= 9,
    }


async def read_open_context(
    dsn: str | None, asset_id: str, as_of_ns: int,
    meters: tuple = READABLE_METERS,
) -> dict:
    """Read an asset's condition and usage for an episode that is opening.

    Only the meters are as of as_of_ns, the episode's detection: each
    counts rows up to that time. The windows and latest parts are the rows
    as they stand when this runs. Both tables hold the latest row only, so
    there is no earlier row to read; the caller records the read time
    beside them.

    meters names the kinds to read (default: count:rounds and count:moves),
    in the order wanted; a kind with no reader raises ValueError before any
    connection is opened. Returns {"windows": part, "latest": part,
    "meters": {kind: m, ...}} with exactly the kinds asked for, in that
    order, where a part is copied, no_row or too_large and a meter is read.
    With no kinds, windows and latest are still read and "meters" is {}.
    All statements run in one read-only repeatable-read transaction. Errors
    propagate (connect, timeout, SQL, a JSON column that does not parse):
    the caller turns them into a not-read marker. The whole read is bounded
    by OPEN_CONTEXT_BUDGET_SECONDS, past which it raises a timeout like any
    other error.
    """
    kinds = _check_meters(meters)
    return await asyncio.wait_for(
        _read_open_context(dsn, asset_id, as_of_ns, kinds),
        timeout=OPEN_CONTEXT_BUDGET_SECONDS)


async def _read_open_context(
    dsn: str | None, asset_id: str, as_of_ns: int, kinds: tuple,
) -> dict:
    as_of = _EPOCH + timedelta(microseconds=as_of_ns // 1000)
    conn = await asyncpg.connect(
        dsn, server_settings={"default_transaction_read_only": "on"},
        timeout=5, command_timeout=5,
    )
    try:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            wrow = await conn.fetchrow(SQL_WINDOWS, asset_id)
            lrow = await conn.fetchrow(SQL_LATEST, asset_id)
            read = {}
            for kind in kinds:
                count_sql, label_sql = _METER_SQL[kind]
                read[kind] = await _meter(
                    conn, count_sql, label_sql, asset_id, as_of)
            if wrow is None:
                windows = {"status": "no_row"}
            else:
                windows = _copied_part({
                    "computed_at": _ts(wrow["computed_at"]),
                    "window_duration_seconds": wrow["window_duration_seconds"],
                    "fluid_trends": _json_col(wrow["fluid_trends"]),
                    "consumable_trends": _json_col(wrow["consumable_trends"]),
                    "component_wear_trends": _json_col(
                        wrow["component_wear_trends"]),
                }, wrow)
            if lrow is None:
                latest = {"status": "no_row"}
            else:
                latest = _copied_part({
                    "last_sample_at": _ts(lrow["last_sample_at"]),
                    "posture_status": lrow["posture_status"],
                    "posture_since": _ts(lrow["posture_since"]),
                    "power_state": lrow["power_state"],
                    "health_state": lrow["health_state"],
                }, lrow)
    finally:
        # Bounded: a connection whose statement was cut short is dropped, not
        # waited on.
        try:
            await conn.close(timeout=_CLOSE_SECONDS)
        except Exception:
            conn.terminate()
    return {"windows": windows, "latest": latest, "meters": read}


async def read_usage(
    dsn: str | None, asset_id: str, as_of_ns: int,
    meters: tuple = READABLE_METERS,
) -> dict:
    """Read an asset's usage meters as of as_of_ns (an episode's close).

    meters names the kinds to read (default: count:rounds and count:moves);
    a kind with no reader raises ValueError before any connection is opened.
    Returns {"meters": {kind: m, ...}} with exactly the kinds asked for, in
    that order, each m as in read_open_context. With no kinds nothing is read
    and no connection is opened: {"meters": {}}. Otherwise the meters are
    read in one read-only repeatable-read transaction. Errors propagate: the
    caller turns them into a not-read marker. The whole read is bounded by
    OPEN_CONTEXT_BUDGET_SECONDS, past which it raises a timeout like any
    other error.
    """
    kinds = _check_meters(meters)
    if not kinds:
        return {"meters": {}}
    return await asyncio.wait_for(
        _read_usage(dsn, asset_id, as_of_ns, kinds),
        timeout=OPEN_CONTEXT_BUDGET_SECONDS)


async def _read_usage(
    dsn: str | None, asset_id: str, as_of_ns: int, kinds: tuple,
) -> dict:
    as_of = _EPOCH + timedelta(microseconds=as_of_ns // 1000)
    conn = await asyncpg.connect(
        dsn, server_settings={"default_transaction_read_only": "on"},
        timeout=5, command_timeout=5,
    )
    try:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            read = {}
            for kind in kinds:
                count_sql, label_sql = _METER_SQL[kind]
                read[kind] = await _meter(
                    conn, count_sql, label_sql, asset_id, as_of)
    finally:
        try:
            await conn.close(timeout=_CLOSE_SECONDS)
        except Exception:
            conn.terminate()
    return {"meters": read}
