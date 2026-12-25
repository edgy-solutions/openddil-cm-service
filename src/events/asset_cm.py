"""
AssetCM — the Restate Virtual Object that owns per-asset Configuration
Management state.

ADR-0014: one Virtual Object instance per `asset_id`. State is durable
across restarts. Replaces the three-Faust-agent design from the original
Phase 3 recipe with explicit handlers on a single object plus
Restate-scheduled re-evaluation timers.

Handlers:
  observe(silver_event_dict)        — telemetry arrival from raw-sensor-stream
  apply_cm_event(cm_event_dict)     — explicit CM action from cm-events
  recheck_compliance(_)             — scheduled callback to catch overdue mods
  mark_stale(_)                     — scheduled callback for staleness

Inputs arrive as plain dicts via Kafka subscriptions on the Restate side.
The handler is responsible for projecting that dict into the proto shape the
analyzer wants, calling the analyzer, persisting, and emitting outputs.

Durable state keys on the object (one per asset_id):
  am_state          — dict form of AsMaintainedRecord
  next_recheck_ns   — int, unix ns of the next scheduled recheck (debounce)
"""
from __future__ import annotations

import copy
import dataclasses
import hashlib
import json
import logging
import os
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import restate
# cloudevents 1.x exposes these directly under `cloudevents.http` and
# `cloudevents.conversion`; cloudevents 2.x moved them to `.v1.*`. Our
# pyproject pins <2.0.0, so we use the 1.x layout and let pip's resolver
# pick the latest 1.x release.
from cloudevents.conversion import to_json as cloud_event_to_json
from cloudevents.http import CloudEvent
from google.protobuf.json_format import MessageToDict

from openddil.configuration.v1 import (
    as_maintained_pb2 as am,
    cm_events_pb2 as cme,
    configuration_baseline_pb2 as cb,
    discrepancy_pb2 as disc,
)
from openddil.telemetry.v1 import telemetry_pb2 as tel

from as_maintained.persistence_model import (
    AdvisoryProvenanceRecord,
    AsMaintainedRecord,
    ClosedEpisodeRecord,
    DiscrepancyRecord,
    DiscrepancySourceRecord,
    EpisodeContextRecord,
    InstalledCiRecord,
    ModComplianceRecord,
)
from as_maintained.store_read import (
    READABLE_METERS,
    read_declared_baseline,
    read_maintained_history,
    read_manual_discrepancies,
    read_open_context,
    read_usage,
)
from as_maintained.store import disc_record_to_proto, proto_to_record, record_to_proto
from baselines.loader import BaselineRegistry
from usage_meters.loader import KINDS as _METER_KINDS, UsageMeters
from events import failure_episodes as fe
from metrics import (
    cm_episode_context_read_total,
    cm_episode_usage_close_read_total,
    cm_episode_usage_not_declared_total,
    cm_episode_usage_not_read_total,
    cm_failure_episode_part_withheld_total,
    cm_failure_episode_withheld_total,
)
from discrepancy.analyzer import (
    compute_discrepancies,
    initialize_from_baseline,
    overall_status,
)
from metrics import cm_removal_unknown_asset_dropped_total

logger = logging.getLogger("cm_service.asset_cm")

# Name of the OperationalStatus enum value that marks an entity as removed
# (DIS Remove Entity PDU, ADR-0044 lifecycle slice "A"). Read off the
# generated enum rather than hardcoded so a proto renumber can't silently
# desync this from tel.OPERATIONAL_STATUS_REMOVED.
_OPERATIONAL_STATUS_REMOVED_NAME = tel.OperationalStatus.Name(
    tel.OPERATIONAL_STATUS_REMOVED
)

# Staleness window — if no telemetry arrives within this many seconds the
# asset transitions to LIFECYCLE_STALE.
STALENESS_WINDOW_S = int(os.getenv("CM_STALENESS_WINDOW_S", str(15 * 60)))

# Floor for scheduled rechecks. Don't schedule sooner than this even if a
# due date is immediately past; protects against tight reschedule loops.
RECHECK_MIN_DELAY_S = int(os.getenv("CM_RECHECK_MIN_DELAY_S", "30"))

# Restate state keys (constants to avoid stringly-typed typos).
_KEY_AM_STATE = "am_state"
_KEY_NEXT_RECHECK = "next_recheck_ns"

# Module-level baseline registry — initialized by main.py on app startup and
# referenced from handlers. Tests inject their own via set_baseline_registry().
_baseline_registry: BaselineRegistry | None = None


# Module-level usage-meter declarations -- installed by main.py when a folder
# is named. None means no declarations: both default meters are read for every
# asset. Tests inject their own via set_usage_meters().
_usage_meters: UsageMeters | None = None

_store_dsn: str | None = None


def set_store_dsn(dsn: str | None) -> None:
    """Configure the compose-fallback DSN used to restore manual
    discrepancies. None or empty means no DSN; the store may still be
    configured through the standard PG* environment (see store_configured)."""
    global _store_dsn
    _store_dsn = dsn or None


def store_configured() -> bool:
    """The tier store is configured when a DSN is set (compose fallback) or
    the standard PG* environment names a host (PGHOST non-empty)."""
    return bool(_store_dsn) or bool(os.getenv("PGHOST", ""))


def set_baseline_registry(reg: BaselineRegistry) -> None:
    global _baseline_registry
    _baseline_registry = reg


def set_usage_meters(declarations: UsageMeters | None) -> None:
    global _usage_meters
    _usage_meters = declarations


def _baselines() -> BaselineRegistry:
    if _baseline_registry is None:
        raise RuntimeError(
            "Baseline registry not initialized — call set_baseline_registry() "
            "before serving the AssetCM object"
        )
    return _baseline_registry


def held_baseline_variants() -> list[str]:
    """The platform variants of the baselines held now. Raises when no
    baseline registry is installed, so a caller cannot take "none held"
    from "not asked yet"."""
    return list(_baselines().all_variants())


# ---------------------------------------------------------------------------
# Virtual Object declaration
# ---------------------------------------------------------------------------
asset_cm = restate.VirtualObject("AssetCM")


@asset_cm.handler(
    "observe",
    accept="*/*",
    input_serde=restate.serde.BytesSerde(),
)
async def observe(ctx: restate.ObjectContext, event: bytes) -> None:
    """Process a Silver telemetry event for this asset.

    `BytesSerde` + `accept="*/*"` lets us accept either binary protobuf
    bytes (from raw-sensor-stream via the Kafka subscription) or JSON
    bytes (from direct Restate ingress for testing). `_decode_silver_event`
    handles both shapes — protobuf-binary parses cleanly; JSON falls back
    to dict-shape.

    The Default Serde tries to UTF-8 decode the body before passing to
    the handler, which silently fails on protobuf binary with
    `[500] Unable to parse an input argument. 'utf-8' codec can't decode...`.
    BytesSerde is a pass-through.
    """
    asset_id = ctx.key()
    now_ns = await _now_ns(ctx)
    event = _decode_silver_event(event)

    if _is_removal(event) and await ctx.get(_KEY_AM_STATE, type_hint=dict) is None:
        # The ingress kind gate passes every Remove Entity by PDU type
        # alone; it keeps no record of which asset ids it admitted, so this
        # is where a removal is resolved against the ids that exist.
        # Without this guard, `_load_or_init` below treats a
        # removal for a never-seen asset_id as a first-seen event and
        # registers a minimal visible record for an asset that never
        # existed here — a removal would CREATE an asset. Drop it instead;
        # a removal for an asset we DO have state for still follows the
        # normal path unchanged (its lifecycle handling is unaffected by
        # this change).
        cm_removal_unknown_asset_dropped_total.inc()
        logger.info(
            "Dropping Remove Entity for asset %s: no existing AssetCM state",
            asset_id,
        )
        return

    record = await _load_or_init(ctx, asset_id, event, now_ns)
    if record is None:
        # _load_or_init logged and produced an UNREGISTERED record; nothing
        # more to do.
        return

    # Phase 6b §A: refresh origin-node provenance from the inbound event so
    # subsequent emissions from recheck_compliance / decommission inherit
    # the latest edge attribution.
    edge_id, region_id = _extract_origin(event)
    if edge_id:
        record.edge_id = edge_id
    if region_id:
        record.region_id = region_id

    # ADR-0029 §3: same refresh, same stickiness. Once an asset's nation is
    # known it is not cleared by a later event that omits it — an asset does
    # not change nationality because one message was thin, and clearing on
    # absence would make the §7 gate flicker with feed hiccups. Relabelling
    # requires a positive statement.
    nation, releasable = _extract_releasability(event)
    if nation:
        record.originator_nation = nation
        record.releasable_to = releasable

    record.last_observed_at_ns = now_ns
    if record.lifecycle == am.LIFECYCLE_STALE:
        record.lifecycle = am.LIFECYCLE_ACTIVE  # recovered from stale

    # Re-run analyzer against current baseline (in case baseline rev changed
    # via SIGHUP since first init).
    record = _reanalyze(record, now_ns=now_ns)

    await _persist_and_emit_transitions(ctx, record, now_ns)
    await _schedule_next_recheck(ctx, record, now_ns)


@asset_cm.handler(
    "apply_cm_event",
    accept="*/*",
    input_serde=restate.serde.BytesSerde(),
)
async def apply_cm_event(ctx: restate.ObjectContext, event: bytes) -> None:
    """Apply a discrete CM action recorded externally.

    The Kafka subscription on `cm-events` delivers protobuf-binary `CmEvent`
    payloads (the cli/submit_cm_event.py helper and any future producer
    SHOULD encode as protobuf). We decode locally to a dict so the downstream
    `_apply_event_to_record` logic stays JSON-shape friendly.
    """
    asset_id = ctx.key()
    now_ns = await _now_ns(ctx)
    event = _decode_cm_event(event)

    stored = await ctx.get(_KEY_AM_STATE, type_hint=dict)
    if stored is None:
        # No record yet, so a CM event has nothing to apply to. A raise is
        # kept as a withheld record (the filer was already told 202); other
        # CM events are still dropped and logged, and the cm-events topic
        # retains them for 30 days so an operator can replay.
        if await _withhold_fault_before_telemetry(ctx, asset_id, event, now_ns):
            return
        logger.warning(
            "Dropping CM event for unknown asset %s: %s",
            asset_id, event.get("eventId") or event.get("event_id"),
        )
        return

    record = _dict_to_record(stored)
    closed_before = len(record.closed_episodes)
    context_before = set(record.episode_context)
    _apply_event_to_record(record, event, now_ns)
    for discrepancy_id in sorted(set(record.episode_context) - context_before):
        await _freeze_condition_and_usage(ctx, record, discrepancy_id, now_ns)
    for closed in record.closed_episodes[closed_before:]:
        await _read_usage_at_close(ctx, record, closed, now_ns)
    record = _reanalyze(record, now_ns=now_ns)

    await _persist_and_emit_transitions(ctx, record, now_ns)
    # `closed_episodes` is append-only, so entries past the old length are the
    # closes this event made (the close itself is in _apply_event_to_record,
    # which has no ctx).
    for closed in record.closed_episodes[closed_before:]:
        await _emit_failure_episode(ctx, record, closed)
    await _schedule_next_recheck(ctx, record, now_ns)


@asset_cm.handler("recheck_compliance")
async def recheck_compliance(ctx: restate.ObjectContext, _: dict | None = None) -> None:
    """Scheduled callback. Re-runs the analyzer without any new input —
    used to catch mods that became overdue while no telemetry arrived."""
    asset_id = ctx.key()
    now_ns = await _now_ns(ctx)

    stored = await ctx.get(_KEY_AM_STATE, type_hint=dict)
    if stored is None:
        return  # asset was never registered or was decommissioned

    record = _dict_to_record(stored)

    # If staleness threshold exceeded, transition lifecycle.
    if record.last_observed_at_ns:
        stale_after = record.last_observed_at_ns + STALENESS_WINDOW_S * 1_000_000_000
        if now_ns >= stale_after and record.lifecycle == am.LIFECYCLE_ACTIVE:
            record.lifecycle = am.LIFECYCLE_STALE
            logger.info("Asset %s transitioned to LIFECYCLE_STALE", asset_id)

    record = _reanalyze(record, now_ns=now_ns)

    await _persist_and_emit_transitions(ctx, record, now_ns)
    await _schedule_next_recheck(ctx, record, now_ns)


@asset_cm.handler("decommission")
async def decommission(ctx: restate.ObjectContext, reason: dict) -> None:
    """Explicit retirement. Sets lifecycle to DECOMMISSIONED and stops
    scheduling rechecks. State is preserved for audit; not cleared."""
    asset_id = ctx.key()
    now_ns = await _now_ns(ctx)
    stored = await ctx.get(_KEY_AM_STATE, type_hint=dict)
    if stored is None:
        logger.info("Decommission requested for unknown asset %s", asset_id)
        return
    record = _dict_to_record(stored)
    record.lifecycle = am.LIFECYCLE_DECOMMISSIONED
    ctx.set(_KEY_AM_STATE, _record_to_dict(record))
    await _emit_asset_cm_state(ctx, record)
    logger.info("Asset %s decommissioned (reason=%s)", asset_id, reason)


# ---------------------------------------------------------------------------
# Initialization helpers
# ---------------------------------------------------------------------------

async def _load_or_init(
    ctx: restate.ObjectContext,
    asset_id: str,
    silver_event: dict,
    now_ns: int,
) -> AsMaintainedRecord | None:
    """Load existing record or initialize from baseline on first-seen.

    On first-seen the asset's declaration in the tier store, when it names a
    loaded baseline, wins over the variant default.

    Returns None if no baseline is available (asset registered but UNKNOWN).
    """
    stored = await ctx.get(_KEY_AM_STATE, type_hint=dict)
    if stored is not None:
        return _dict_to_record(stored)

    # First-seen path. Look up baseline by platform_variant from the event.
    asset = (silver_event or {}).get("asset", {}) or {}
    variant = asset.get("platformVariant") or asset.get("platform_variant") or ""
    # Phase 6b §A: origin-node provenance for first-emit so the per-asset
    # row carries real edge attribution from the start.
    edge_id, region_id = _extract_origin(silver_event)

    # The tier store's declaration record may name this asset's baseline. A
    # store error raises, so Restate retries rather than falling back to the
    # variant default.
    declared_id: str | None = None
    if store_configured():
        async def _read_decl() -> str | None:
            return await read_declared_baseline(_store_dsn, asset_id)

        declared_id = await ctx.run("read-declared-baseline", _read_decl)
    declared = _baseline_by_id(declared_id) if declared_id else None
    if declared_id and declared is None:
        logger.warning(
            "Asset %s declared baseline %s is not loaded; using the variant "
            "default", asset_id, declared_id,
        )
    if declared is not None and variant and variant != "UNKNOWN":
        default = _baselines().get(variant)
        if default is None or default.baseline_id != declared_id:
            logger.warning(
                "Asset %s declared baseline %s differs from the variant %r "
                "default %s; using the declaration",
                asset_id, declared_id, variant,
                default.baseline_id if default is not None else None,
            )

    # The two REGISTERED branches below restore nothing: a REGISTERED asset
    # has no episodes to keep.
    if declared is not None:
        baseline = declared
    elif not variant or variant == "UNKNOWN":
        logger.warning(
            "Asset %s first seen with platform_variant=%r — registering "
            "without baseline (lifecycle=REGISTERED)",
            asset_id, variant,
        )
        # Emit a minimal record so the asset is at least visible to the COP.
        record = AsMaintainedRecord(
            asset_id=asset_id,
            lifecycle=am.LIFECYCLE_REGISTERED,
            last_observed_at_ns=now_ns,
            edge_id=edge_id,
            region_id=region_id,
        )
        ctx.set(_KEY_AM_STATE, _record_to_dict(record))
        await _emit_asset_cm_state(ctx, record)
        return None
    else:
        baseline = _baselines().get(variant)
        if baseline is None:
            logger.warning(
                "Asset %s has variant %r but no baseline is loaded — "
                "registering without baseline (lifecycle=REGISTERED)",
                asset_id, variant,
            )
            record = AsMaintainedRecord(
                asset_id=asset_id,
                lifecycle=am.LIFECYCLE_REGISTERED,
                last_observed_at_ns=now_ns,
                edge_id=edge_id,
                region_id=region_id,
            )
            ctx.set(_KEY_AM_STATE, _record_to_dict(record))
            await _emit_asset_cm_state(ctx, record)
            return None

    proto = initialize_from_baseline(asset_id, baseline, ingest_time_ns=now_ns)
    proto.lifecycle = am.LIFECYCLE_ACTIVE
    proto.last_observed_at.FromNanoseconds(now_ns)
    record = proto_to_record(proto)
    if store_configured():
        # dsn is None when the PG* environment is the source: asyncpg then
        # reads PGHOST/PGPORT/PGDATABASE/PGUSER/PGPASSWORD/PGSSLMODE itself.
        dsn = _store_dsn
        # Restate state is empty (first seen, or wiped by an upgrade): the
        # tier store still holds this asset's open faults. A store error
        # raises, so Restate retries rather than minting a new episode.
        async def _restore() -> list[dict] | None:
            return await read_manual_discrepancies(dsn, asset_id)

        stored_manual = await ctx.run("restore-manual-discrepancies", _restore)
        if stored_manual:
            record.manual_discrepancies = [
                _disc_from_restored(x) for x in stored_manual
            ]
            logger.info(
                "Asset %s restored %d manual discrepancy(ies) from the store "
                "(first-observed times kept)",
                asset_id, len(record.manual_discrepancies),
            )

        # Applied mods and replaced parts live in the same row. They are
        # merged over the baseline defaults only when the stored row was
        # written against the baseline this record was just built from;
        # baseline_assigned resets them on a change, so a differing row's
        # history belongs to another baseline.
        async def _restore_history() -> dict | None:
            return await read_maintained_history(dsn, asset_id)

        stored_hist = await ctx.run("restore-maintained-history", _restore_history)
        if stored_hist:
            if stored_hist.get("baseline_id") == record.baseline_id:
                n_parts, n_mods = _merge_restored_history(record, stored_hist)
                logger.info(
                    "Asset %s restored %d installed part(s) and %d mod(s) "
                    "from the store",
                    asset_id, n_parts, n_mods,
                )
            else:
                logger.info(
                    "Asset %s stored baseline %r differs from %r; keeping "
                    "baseline defaults for parts and mods",
                    asset_id, stored_hist.get("baseline_id"), record.baseline_id,
                )
    if declared is not None:
        logger.info(
            "Asset %s initialized against declared baseline %s "
            "(declaration; variant=%s)",
            asset_id, baseline.baseline_id, variant,
        )
    else:
        logger.info(
            "Asset %s initialized against baseline %s (variant=%s)",
            asset_id, baseline.baseline_id, variant,
        )
    return record


# ---------------------------------------------------------------------------
# CM event application
# ---------------------------------------------------------------------------

def _apply_event_to_record(
    record: AsMaintainedRecord,
    event: dict,
    now_ns: int,
) -> None:
    """Mutate `record` in place based on the oneof event variant."""
    # ProtobufToDict (camelCase by default) and our own json-dumps shapes
    # can both appear; accept either.
    def _get(field: str) -> Any:
        for key in (field, _to_camel(field)):
            if key in event:
                return event[key]
        return None

    if _get("part_replaced"):
        pr = _get("part_replaced")
        slot_id = pr.get("slotId") or pr.get("slot_id")
        new_ci_id = pr.get("newCiId") or pr.get("new_ci_id")
        for inst in record.installed:
            if inst.slot_id == slot_id:
                inst.ci_id = new_ci_id
                inst.installed_at_ns = now_ns
                return
        # Slot didn't exist in record — add it
        record.installed.append(InstalledCiRecord(
            slot_id=slot_id, ci_id=new_ci_id, installed_at_ns=now_ns,
        ))
        return

    if _get("mod_applied"):
        ma = _get("mod_applied")
        mod_id = ma.get("modId") or ma.get("mod_id")
        applied_at = ma.get("appliedAt") or ma.get("applied_at")
        applied_ns = _iso_to_ns(applied_at) if applied_at else now_ns
        for comp in record.mod_status:
            if comp.mod_id == mod_id:
                comp.state = am.MOD_STATE_APPLIED
                comp.applied_at_ns = applied_ns
                return
        # Mod not tracked — append as applied
        record.mod_status.append(ModComplianceRecord(
            mod_id=mod_id, state=am.MOD_STATE_APPLIED, applied_at_ns=applied_ns,
        ))
        return

    if _get("inspection_completed"):
        ic = _get("inspection_completed")
        if ic.get("passed"):
            # Treat passing inspection as verifying current install state
            record.last_observed_at_ns = now_ns
        return

    if _get("serial_corrected"):
        # CI serial corrections don't change the analyzer's view of slot/ci_id
        # mapping; the corrected serial is stored on the CI record itself
        # (out of scope for the AsMaintainedRecord which only tracks ci_id).
        return

    if _get("baseline_assigned"):
        ba = _get("baseline_assigned")
        new_baseline_id = ba.get("baselineId") or ba.get("baseline_id")
        if new_baseline_id and new_baseline_id != record.baseline_id:
            record.baseline_id = new_baseline_id
            # Reset installed/mod_status to baseline defaults; preserve
            # discrepancy ids by recomputing in _reanalyze.
            new_bl = _baseline_by_id(new_baseline_id)
            if new_bl is not None:
                fresh = initialize_from_baseline(
                    record.asset_id, new_bl, ingest_time_ns=now_ns,
                )
                refreshed = proto_to_record(fresh)
                record.baseline_id = refreshed.baseline_id
                record.installed = refreshed.installed
                record.mod_status = refreshed.mod_status
        return

    if _get("manual_discrepancy"):
        md = _get("manual_discrepancy")
        severity_str = (md.get("severity") or "MINOR").upper()
        severity = {
            "INFO": disc.SEVERITY_INFO,
            "MINOR": disc.SEVERITY_MINOR,
            "MAJOR": disc.SEVERITY_MAJOR,
            "CRITICAL": disc.SEVERITY_CRITICAL,
        }.get(severity_str, disc.SEVERITY_MINOR)
        description = md.get("description", "manual discrepancy")
        recommended_action = md.get("recommendedAction") \
            or md.get("recommended_action", "")
        fault_code = md.get("faultCode") or md.get("fault_code") or ""

        # Manual discrepancies persist in a dedicated list so reanalysis
        # (which rebuilds `record.discrepancies` from baseline) does not
        # clobber human-raised findings. Merged into the wire form by
        # store.disc_record_to_proto.
        component = md.get("component") or ""

        if not fault_code and not component:
            # fault_code empty AND component empty -> today's legacy path,
            # byte-identical. Same uuid5 input and no sources entry
            # (ADR-0018 §Amendment 2026-08-15 (additive-only) and its
            # amendment 2026-10-05: a report with no fault code keeps its
            # component; only a report with neither code nor component
            # keeps the legacy path).
            record.manual_discrepancies.append(DiscrepancyRecord(
                discrepancy_id=str(uuid.uuid5(
                    uuid.NAMESPACE_URL,
                    f"manual|{record.asset_id}|{md.get('description', '')}",
                )),
                type=disc.DISCREPANCY_UNSPECIFIED,
                description=description,
                severity=severity,
                recommended_action=recommended_action,
                detected_at_ns=now_ns,
            ))
            return

        # Either fault_code is non-empty, or fault_code is empty but a
        # component was given -> the shared episode path. Every report of
        # the same (asset, component, fault_code) is one discrepancy with
        # one source entry per contributing report, not one discrepancy per
        # report. When fault_code is empty this still keys on the
        # component alone (fault_code contributes the empty string to the
        # id), which is exactly what keeps a no-code report tied to the
        # component the maintainer picked.
        discrepancy_id = str(uuid.uuid5(
            uuid.NAMESPACE_URL,
            f"episode|{record.asset_id}|{component}|{fault_code}",
        ))
        source_entry = DiscrepancySourceRecord(
            source=md.get("source") or "",
            reported_by=_get("recorded_by") or "",
            event_id=_get("event_id") or "",
            reported_at_ns=now_ns,
            description=description,
        )

        existing = next(
            (d for d in record.manual_discrepancies
             if d.discrepancy_id == discrepancy_id),
            None,
        )
        if existing is not None:
            # A redelivery (same non-empty event_id already recorded) is a
            # no-op: it must not double-count a source.
            if source_entry.event_id and any(
                s.event_id == source_entry.event_id for s in existing.sources
            ):
                return
            existing.sources.append(source_entry)
            existing.severity = max(existing.severity, severity)
            # description and detected_at_ns stay those of the first report.
            return

        record.manual_discrepancies.append(DiscrepancyRecord(
            discrepancy_id=discrepancy_id,
            type=disc.DISCREPANCY_UNSPECIFIED,
            description=description,
            severity=severity,
            recommended_action=recommended_action,
            detected_at_ns=now_ns,
            component=component,
            fault_code=fault_code,
            sources=[source_entry],
        ))
        # ADR-0051 §2: freeze the asset's configuration as it stands at the
        # moment this episode OPENS. Only this branch writes it: a merge
        # (second source) and the unkeyed branch never do, and neither do
        # baseline_assigned, mod_applied or reanalysis. Frozen means frozen
        # -- a mod applied between the first and second report must not
        # appear. Deep-copied so a later mutation of record.mod_status in
        # place (mod_applied edits entries) cannot reach it. Kept off
        # DiscrepancyRecord, the asset-cm-state wire shape.
        record.episode_context[discrepancy_id] = EpisodeContextRecord(
            detected_at_ns=now_ns,
            baseline_id=record.baseline_id,
            mod_compliance=copy.deepcopy(record.mod_status),
        )
        return

    if _get("manual_discrepancy_resolved"):
        mr = _get("manual_discrepancy_resolved")
        component = mr.get("component") or ""
        fault_code = mr.get("faultCode") or mr.get("fault_code") or ""
        resolved_by = _get("recorded_by") or ""
        resolution = mr.get("resolution") or ""
        if not fault_code:
            # Unkeyed entries are never resolved through this path.
            logger.warning(
                "discrepancy_resolve_ignored_unkeyed asset_id=%s "
                "component=%s resolved_by=%s",
                record.asset_id, component, resolved_by,
            )
            return
        match = next(
            (d for d in record.manual_discrepancies
             if d.fault_code and d.component == component
             and d.fault_code == fault_code),
            None,
        )
        if match is None:
            logger.info(
                "discrepancy_resolve_no_open_episode asset_id=%s "
                "component=%s fault_code=%s resolved_by=%s",
                record.asset_id, component, fault_code, resolved_by,
            )
            return
        record.manual_discrepancies = [
            d for d in record.manual_discrepancies if d is not match
        ]
        # ADR-0051 §1: keep the closed episode. `manual_discrepancies` keeps
        # meaning "open episodes only"; `closed_episodes` is append-only.
        #
        # KEY NOTE: the episode id is uuid5(asset|component|fault_code), so a
        # refile after closure gets the SAME discrepancy_id as the episode it
        # follows, so the closed set cannot be keyed by that id alone. The
        # identity of a closed episode is (discrepancy_id, detected_at_ns),
        # as ADR-0051 §1 states since its 2026-10-30 amendment.
        # The episode key itself is unchanged: the gate and egress depend on
        # it.
        ctx_entry = record.episode_context.pop(match.discrepancy_id, None)
        if ctx_entry is None:
            # Opened before this code, or re-seeded from the store after a
            # state wipe: nothing was frozen, and we do not invent it.
            logger.info(
                "episode_context_missing asset_id=%s discrepancy_id=%s",
                record.asset_id, match.discrepancy_id,
            )
        recorded_at = _get("recorded_at")
        cleared_at_ns = (
            _iso_to_ns(recorded_at) if isinstance(recorded_at, str) and recorded_at
            else now_ns
        )
        record.closed_episodes.append(ClosedEpisodeRecord(
            discrepancy_id=match.discrepancy_id,
            type=match.type,
            description=match.description,
            severity=match.severity,
            recommended_action=match.recommended_action,
            detected_at_ns=match.detected_at_ns,
            component=match.component,
            fault_code=match.fault_code,
            sources=copy.deepcopy(match.sources),
            cleared_at_ns=cleared_at_ns,
            cleared_by=resolved_by,
            resolution=resolution,
            baseline_id=ctx_entry.baseline_id if ctx_entry else "",
            mod_compliance=(
                copy.deepcopy(ctx_entry.mod_compliance) if ctx_entry else []
            ),
            condition_ref=(
                copy.deepcopy(ctx_entry.condition_ref) if ctx_entry else None
            ),
            usage_at_open=(
                copy.deepcopy(ctx_entry.usage_at_open) if ctx_entry else None
            ),
        ))
        logger.info(
            "discrepancy_resolved asset_id=%s component=%s fault_code=%s "
            "resolved_by=%s sources=%d",
            record.asset_id, component, fault_code, resolved_by,
            len(match.sources),
        )
        return


def _baseline_by_id(baseline_id: str) -> cb.ConfigurationBaseline | None:
    for variant in _baselines().all_variants():
        b = _baselines().get(variant)
        if b is not None and b.baseline_id == baseline_id:
            return b
    return None


# ---------------------------------------------------------------------------
# Reanalysis and persistence
# ---------------------------------------------------------------------------

def _reanalyze(record: AsMaintainedRecord, *, now_ns: int) -> AsMaintainedRecord:
    """Recompute analyzer-derived discrepancies + overall_status.

    Manual discrepancies (record.manual_discrepancies) are preserved across
    the recompute and factored into overall_status. Only the analyzer's own
    output lands in record.discrepancies — manual entries stay in their
    dedicated list and only merge into the proto wire form via
    store.record_to_proto.

    Phase 6b §A: edge_id/region_id are dataclass-only fields (not in
    AsMaintainedConfiguration proto), so the proto round-trip below would
    silently drop them. Preserve and reapply, same pattern as
    manual_discrepancies.
    """
    # DATACLASS-ONLY FIELDS SURVIVE THE PROTO ROUND-TRIP ONLY BY BEING
    # LISTED HERE. `record -> proto -> record` drops anything the proto does
    # not carry, so every field added to AsMaintainedRecord that is not in
    # AsMaintainedConfiguration must be preserved explicitly. Forgetting one
    # is SILENT PARTIAL PROPAGATION — the failure this function's own
    # ADR-0038 C4(a) note already describes, arriving from the other
    # direction.
    #
    # For releasability specifically the symptom would be: labels correct
    # until the first recompute, then NULL, and a §7 gate that passes and
    # later fails with no code change in between.
    preserved_manual = list(record.manual_discrepancies)
    preserved_edge = record.edge_id
    preserved_region = record.region_id
    preserved_nation = record.originator_nation
    preserved_releasable = list(record.releasable_to)
    # ADR-0051 slice item 1: closed episodes and the context frozen at open
    # are dataclass-only too. Losing them here would be the same silent
    # partial propagation: the history is there until the next recompute.
    preserved_closed = list(record.closed_episodes)
    preserved_context = dict(record.episode_context)

    if not record.baseline_id:
        record.manual_discrepancies = preserved_manual
        record.closed_episodes = preserved_closed
        record.episode_context = preserved_context
        return record  # registered but no baseline assigned

    baseline = _baseline_by_id(record.baseline_id)
    if baseline is None:
        logger.warning(
            "Asset %s references baseline %s which is no longer loaded",
            record.asset_id, record.baseline_id,
        )
        record.manual_discrepancies = preserved_manual
        record.closed_episodes = preserved_closed
        record.episode_context = preserved_context
        return record

    proto = record_to_proto(record)
    new_discs = compute_discrepancies(proto, baseline, now_override=now_ns)
    proto.ClearField("discrepancies")
    proto.discrepancies.extend(new_discs)

    # Overall status must consider BOTH analyzer-computed and human-raised
    # discrepancies. Merge for the severity reduction only; the analyzer
    # output stays separately addressable on the record.
    manual_protos = [disc_record_to_proto(d) for d in preserved_manual]
    proto.overall_status = overall_status(list(new_discs) + manual_protos)
    proto.as_of.FromNanoseconds(now_ns)

    out = proto_to_record(proto)
    # Carry "first observed" forward on the dataclass side, after the proto
    # round-trip: the analyzer rebuilds every finding with now, but a finding
    # whose id was already open is the same finding, not a new one.
    _carry_detection_times(record.discrepancies, out.discrepancies)
    out.manual_discrepancies = preserved_manual
    out.edge_id = preserved_edge
    out.region_id = preserved_region
    out.originator_nation = preserved_nation
    out.releasable_to = preserved_releasable
    out.closed_episodes = preserved_closed
    out.episode_context = preserved_context
    return out


def _carry_detection_times(
    previous: list[DiscrepancyRecord],
    current: list[DiscrepancyRecord],
) -> None:
    """Keep detected_at_ns (and the advisory's generated_at_ns when the
    advisory content is unchanged) for analyzer findings that were already
    open (matched on discrepancy_id plus advisory inputs, see below). A
    finding with no previous match keeps now, so a finding that
    clears and later returns is a new episode. Mutates `current`."""
    # discrepancy_id alone is not unique within one analysis: the analyzer
    # hashes asset, type and related ci/mod only, so every "unverified slot"
    # finding on an asset shares one id. The advisory's `inputs` carry the
    # slot, so the identity of a finding is (id, inputs). Any residual
    # collision pairs in output order.
    prev_by_key: dict[tuple, list[DiscrepancyRecord]] = {}
    for d in previous:
        prev_by_key.setdefault(
            (d.discrepancy_id, tuple(d.advisory_provenance.inputs)), []
        ).append(d)
    for d in current:
        matches = prev_by_key.get(
            (d.discrepancy_id, tuple(d.advisory_provenance.inputs))
        )
        if not matches:
            continue
        prev = matches.pop(0)
        d.detected_at_ns = prev.detected_at_ns
        same_advisory = (
            prev.recommended_action == d.recommended_action
            and dataclasses.replace(prev.advisory_provenance, generated_at_ns=0)
            == dataclasses.replace(d.advisory_provenance, generated_at_ns=0)
        )
        if same_advisory:
            d.advisory_provenance.generated_at_ns = (
                prev.advisory_provenance.generated_at_ns
            )


# `_disc_record_to_proto_local` lived here and was a hand copy of
# store.disc_record_to_proto, existing only to avoid importing an
# underscore-prefixed name. Deleted in ADR-0038 C4(a): a second converter is a
# second chance to half-apply every future field, and the failure mode is
# SILENT PARTIAL PROPAGATION — manual discrepancies would have lost their
# advisory provenance while analyzer-computed ones kept it, with nothing
# raising. It also contradicted store.py's own docstring claim to be the only
# place crossing the persistence/computation boundary. Call sites now use
# `store.disc_record_to_proto`, which was made public for exactly this.


async def _persist_and_emit_transitions(
    ctx: restate.ObjectContext,
    record: AsMaintainedRecord,
    now_ns: int,
) -> None:
    """Save state and emit a transition CloudEvent if overall_status changed."""
    prev_alerted = record.last_alerted_status

    # Should we alert? Two cases:
    #   - Transition into a worse-than-IN_COMPLIANCE state (worsening alert)
    #   - Transition back to IN_COMPLIANCE from worse (resolved alert)
    current = record.overall_status
    transition_kind: str | None = None
    if current != prev_alerted:
        if current >= am.CONFIG_STATUS_MAJOR_DISCREPANCY \
                and prev_alerted < am.CONFIG_STATUS_MAJOR_DISCREPANCY:
            transition_kind = "detected"
        elif current == am.CONFIG_STATUS_IN_COMPLIANCE \
                and prev_alerted > am.CONFIG_STATUS_IN_COMPLIANCE:
            transition_kind = "resolved"

    if transition_kind:
        record.last_alerted_status = current
        cloud_event_bytes = _build_cloud_event(record, prev_alerted, current,
                                                transition_kind, now_ns)
        logger.info(
            "Alert %s for %s: %s -> %s",
            transition_kind, record.asset_id,
            _status_name(prev_alerted), _status_name(current),
        )
        # Emit to tactical-events via the installed Kafka publisher (main.py
        # wires it up; ctx.run journaling makes the publish idempotent under
        # Restate retries).
        await _emit_tactical_event(ctx, cloud_event_bytes)

    ctx.set(_KEY_AM_STATE, _record_to_dict(record))
    await _emit_asset_cm_state(ctx, record)


_KEY_CM_STATE_EMIT_SIG = "cm_state_emit_sig"


async def _emit_asset_cm_state(
    ctx: restate.ObjectContext,
    record: AsMaintainedRecord,
) -> None:
    """Publish the updated AsMaintainedConfiguration to asset-cm-state.

    Uses the side-effecting producer wired in main.py. ctx.run() ensures the
    publish is journaled, so retries don't double-publish.
    """
    payload = _record_to_dict(record)
    # ADR-0051 slice item 1: durable-state-only fields. `_record_to_dict` is
    # asdict, so it carries them; the wire shape of asset-cm-state must not
    # change. ADR-0051 item 2 (the store table) decides what is projected.
    payload.pop("closed_episodes", None)
    payload.pop("episode_context", None)
    # The asset's observation clock is telemetry_latest_state.last_sample_at,
    # in the asset's reporting row, which every sample already writes. It
    # stays on the record and in Restate state (it drives STALE) but is not
    # part of the wire, so a sample alone does not change the payload.
    payload.pop("last_observed_at_ns", None)
    # Publish only when the wire payload changed. as_of_ns is excluded from
    # the signature, so the published as_of_ns reads as "CM state as of its
    # last change". A missing key (first call, Restate wipe) always publishes.
    sig = hashlib.sha256(
        json.dumps(
            {k: v for k, v in payload.items() if k != "as_of_ns"},
            sort_keys=True,
        ).encode("utf-8")
    ).hexdigest()
    if await ctx.get(_KEY_CM_STATE_EMIT_SIG, type_hint=str) == sig:
        logger.debug(
            "asset-cm-state unchanged for %s; publish suppressed",
            record.asset_id,
        )
        return
    ctx.set(_KEY_CM_STATE_EMIT_SIG, sig)
    await ctx.run(
        "publish-asset-cm-state",
        lambda: _publish_kafka(
            topic="asset-cm-state",
            key=record.asset_id,
            value=json.dumps(payload).encode("utf-8"),
        ),
    )


async def _withhold_fault_before_telemetry(
    ctx: restate.ObjectContext,
    asset_id: str,
    event: dict,
    now_ns: int,
) -> bool:
    """Keep a fault raised before the asset's first telemetry as a refused record.

    Returns True when the record was published, False (nothing published) for
    any event that is not a raise. Sets no Restate state: the asset stays
    unknown, so its first telemetry event still takes the first-seen path.
    """
    if not (event.get("manualDiscrepancy") or event.get("manual_discrepancy")):
        return False

    def _field(camel: str, snake: str) -> str:
        return event.get(camel) or event.get(snake) or ""

    rec = AsMaintainedRecord(asset_id=asset_id)
    _apply_event_to_record(rec, event, now_ns)
    episode = dataclasses.asdict(rec.manual_discrepancies[0])
    episode["event_id"] = _field("eventId", "event_id")
    episode["recorded_by"] = _field("recordedBy", "recorded_by")
    episode["recorded_at"] = _field("recordedAt", "recorded_at")
    refusal = {
        "reason": fe.REFUSAL_BEFORE_FIRST_TELEMETRY,
        "asset_id": asset_id,
        "discrepancy_id": episode["discrepancy_id"],
    }
    logger.warning(
        "failure_episode_refused reason=%s asset_id=%s discrepancy_id=%s",
        refusal["reason"], refusal["asset_id"], refusal["discrepancy_id"],
    )
    value = fe.build_withheld(asset_id, None, {}, episode, refusal, "apply")
    await ctx.run(
        "publish-failure-episode-withheld",
        lambda: _publish_kafka(  # produces: failure-episodes-withheld
            topic=fe.WITHHELD_TOPIC,
            key=asset_id,
            value=value,
        ),
    )
    cm_failure_episode_withheld_total.labels(
        stage="apply", reason=refusal["reason"]).inc()
    return True


_METER_KEYS = ("count:rounds", "count:moves")
_NOT_READ_STORE_ERROR = {"status": "not_read", "reason": "store_error"}
_NOT_READ_NO_READER = {"status": "not_read", "reason": "no_reader"}


def _declared_meters(baseline_id: str) -> tuple[tuple[str, ...], str]:
    """The meter kinds declared for the variant of an episode's frozen
    baseline, and the reason when none is: (kinds, reason). With no
    declarations installed both default meters are read.

    The three reasons are not one case. none_listed is a declaration: the
    variant is listed with no meters. variant_unknown (the baseline is not
    held, so the variant is not known) and variant_not_listed (the file has
    no entry for the variant) say nothing was declared about the variant."""
    if _usage_meters is None:
        return (_METER_KEYS, "")
    baseline = _baseline_by_id(baseline_id) if baseline_id else None
    if baseline is None:
        return ((), "variant_unknown")
    kinds = _usage_meters.meters_for(baseline.platform_variant)
    if kinds is None:
        return ((), "variant_not_listed")
    if not kinds:
        return ((), "none_listed")
    return (kinds, "")


def _usage_status(reason: str) -> str:
    """The status of a usage with no meter. not_declared only for a variant
    listed with no meters; a variant the declarations do not know is
    not_read, so it never reads as a deliberate empty declaration."""
    return "not_declared" if reason == "none_listed" else "not_read"


def _mark_no_meters(result: dict, reason: str, asset_id: str, at: str) -> None:
    status = _usage_status(reason)
    result["usage_status"] = status
    result["usage_reason"] = reason
    logger.warning(
        "episode_usage_%s asset_id=%s at=%s reason=%s",
        status, asset_id, at, reason,
    )


def _count_no_meters(result: dict, at: str) -> None:
    status = result.get("usage_status")
    reason = result.get("usage_reason", "")
    if status == "not_declared":
        cm_episode_usage_not_declared_total.labels(at=at, reason=reason).inc()
    elif status == "not_read":
        cm_episode_usage_not_read_total.labels(at=at, reason=reason).inc()


def _usage_form(now_ns: int, as_of_ns: int, result: dict) -> dict:
    """The stored usage. A not_read usage keeps its reason on the stored
    record; a not_declared one has one reason only and stores none."""
    usage = {"read_at_ns": now_ns, "as_of_ns": as_of_ns,
             "meters": result["meters"]}
    status = result.get("usage_status")
    if status == "not_declared":
        usage["status"] = "not_declared"
    elif status == "not_read":
        usage["status"] = "not_read"
        usage["reason"] = result.get("usage_reason", "")
    return usage


async def _freeze_condition_and_usage(
    ctx: restate.ObjectContext,
    record: AsMaintainedRecord,
    discrepancy_id: str,
    now_ns: int,
) -> None:
    """ADR-0051 §2: freeze the asset's condition and usage as an episode opens.

    One read attempt, journaled, and never a reason to refuse a fault: a
    failure is recorded as not_read and the episode opens anyway. The read
    can delay the open: it is bounded (store_read.OPEN_CONTEXT_BUDGET_SECONDS
    plus the close), about twelve seconds at most. With no store configured
    nothing is frozen and both fields stay None.

    Which meters are read is decided inside the journaled step, from the
    declarations for the variant of the episode's frozen baseline. Only the
    declared kinds are read. A declared kind with no reader is recorded as
    not_read with reason no_reader. A variant listed with no kind is
    recorded with status not_declared and no meter, never a zero. A variant
    the declarations do not know (its baseline is not held, or the file has
    no entry for it) is recorded with status not_read, its reason and no
    meter, never a zero. With no declarations installed, count:rounds and
    count:moves are read.
    """
    entry = record.episode_context[discrepancy_id]
    if not store_configured():
        return
    dsn = _store_dsn
    asset_id = record.asset_id
    as_of_ns = entry.detected_at_ns

    baseline_id = entry.baseline_id

    async def _read() -> dict:
        # Everything that depends on the declarations is decided in here, so
        # the journaled result is all the code after the step uses.
        kinds, reason = _declared_meters(baseline_id)
        readable = tuple(
            k for k in kinds if k in READABLE_METERS)
        try:
            result = await read_open_context(
                dsn, asset_id, as_of_ns, meters=readable)
        except Exception as exc:
            # Class name only: a driver message can carry connection details.
            logger.warning(
                "episode_condition_read_failed asset_id=%s error=%s",
                asset_id, type(exc).__name__,
            )
            result = {
                "windows": dict(_NOT_READ_STORE_ERROR),
                "latest": dict(_NOT_READ_STORE_ERROR),
                "meters": {k: dict(_NOT_READ_STORE_ERROR) for k in readable},
            }
        result["meters"] = {
            k: (result["meters"][k] if k in readable
                else dict(_NOT_READ_NO_READER))
            for k in _METER_KINDS if k in kinds}
        if not kinds:
            _mark_no_meters(result, reason, asset_id, "open")
        return result

    result = await ctx.run("freeze-condition-and-usage-at-open", _read)
    entry.condition_ref = {
        "read_at_ns": now_ns,
        "windows": result["windows"],
        "latest": result["latest"],
    }
    entry.usage_at_open = _usage_form(now_ns, as_of_ns, result)
    parts = [("windows", result["windows"]), ("latest", result["latest"])]
    parts += list(result["meters"].items())
    for part, value in parts:
        cm_episode_context_read_total.labels(
            part=part, status=value.get("status", "")).inc()
    _count_no_meters(result, "open")


async def _read_usage_at_close(
    ctx: restate.ObjectContext,
    record: AsMaintainedRecord,
    closed: ClosedEpisodeRecord,
    now_ns: int,
) -> None:
    """ADR-0051 §3: read the asset's usage as an episode closes.

    The meters declared for the variant of the episode's frozen baseline,
    chosen as at open and inside the journaled step, read once as of the
    close time. When no declared kind has a reader the store is not asked.
    The declarations are read when the step runs, so a set that changed
    between the open and the close gives the two readings different kinds.
    One read attempt, journaled, and never a reason to refuse or fail a
    close: a failure is recorded as not_read and the episode closes anyway.
    The read
    can delay the close: it is bounded (store_read.OPEN_CONTEXT_BUDGET_SECONDS
    plus the close), about twelve seconds at most. With no store configured
    nothing is read and usage_at_close stays None.
    """
    if not store_configured():
        return
    dsn = _store_dsn
    asset_id = record.asset_id
    as_of_ns = closed.cleared_at_ns

    baseline_id = closed.baseline_id

    async def _read() -> dict:
        kinds, reason = _declared_meters(baseline_id)
        readable = tuple(
            k for k in kinds if k in READABLE_METERS)
        result: dict = {"meters": {}}
        if readable:
            try:
                result = await read_usage(
                    dsn, asset_id, as_of_ns, meters=readable)
            except Exception as exc:
                # Class name only: a driver message can carry connection
                # details.
                logger.warning(
                    "episode_usage_close_read_failed asset_id=%s error=%s",
                    asset_id, type(exc).__name__,
                )
                result = {"meters": {
                    k: dict(_NOT_READ_STORE_ERROR) for k in readable}}
        result["meters"] = {
            k: (result["meters"][k] if k in readable
                else dict(_NOT_READ_NO_READER))
            for k in _METER_KINDS if k in kinds}
        if not kinds:
            _mark_no_meters(result, reason, asset_id, "close")
        return result

    result = await ctx.run("read-usage-at-close", _read)
    closed.usage_at_close = _usage_form(now_ns, as_of_ns, result)
    for k, m in result["meters"].items():
        cm_episode_usage_close_read_total.labels(
            meter=k, status=m.get("status", "")).inc()
    _count_no_meters(result, "close")


async def _emit_failure_episode(
    ctx: restate.ObjectContext,
    record: AsMaintainedRecord,
    closed: ClosedEpisodeRecord,
) -> None:
    """Publish one closed episode to failure-episodes, once per close.

    Journaled through ctx.run, so a handler retry does not re-publish. A
    refusal publishes nothing and is logged; the close itself is unchanged.
    """
    value, refusal = fe.build_record(
        record.asset_id,
        {"originator_nation": record.originator_nation,
         "releasable_to": record.releasable_to},
        {"edge_id": record.edge_id, "region_id": record.region_id},
        dataclasses.asdict(closed),
    )
    if refusal is not None:
        logger.warning(
            "failure_episode_refused reason=%s asset_id=%s discrepancy_id=%s",
            refusal["reason"], refusal["asset_id"], refusal["discrepancy_id"],
        )
        withheld = fe.build_withheld(
            record.asset_id,
            {"originator_nation": record.originator_nation,
             "releasable_to": record.releasable_to},
            {"edge_id": record.edge_id, "region_id": record.region_id},
            dataclasses.asdict(closed), refusal, "emit",
        )
        await ctx.run(
            "publish-failure-episode-withheld",
            lambda: _publish_kafka(  # produces: failure-episodes-withheld
                topic=fe.WITHHELD_TOPIC,
                key=record.asset_id,
                value=withheld,
            ),
        )
        cm_failure_episode_withheld_total.labels(
            stage="emit", reason=refusal["reason"]).inc()
        return
    withheld_names = fe.withheld_parts(
        {"originator_nation": record.originator_nation,
         "releasable_to": record.releasable_to},
        dataclasses.asdict(closed),
    )
    for name in withheld_names:
        cm_failure_episode_part_withheld_total.labels(part=name).inc()
    if withheld_names:
        logger.warning(
            "failure_episode_part_withheld asset_id=%s episode_id=%s parts=%s",
            record.asset_id, closed.discrepancy_id, ",".join(withheld_names),
        )
    await ctx.run(
        "publish-failure-episode",
        lambda: _publish_kafka(  # produces: failure-episodes
            topic=fe.TOPIC,
            key=record.asset_id,
            value=value,
        ),
    )


async def _emit_tactical_event(
    ctx: restate.ObjectContext,
    cloud_event_bytes: bytes,
) -> None:
    await ctx.run(
        "publish-tactical-event",
        lambda: _publish_kafka(
            topic="tactical-events",
            key=ctx.key(),
            value=cloud_event_bytes,
        ),
    )


# Producer hook — main.py installs the real Kafka client; tests stub it.
_publish_kafka_fn = None


def set_kafka_publisher(fn) -> None:
    """Install the Kafka publish callable. Signature: fn(topic, key, value)."""
    global _publish_kafka_fn
    _publish_kafka_fn = fn


def _publish_kafka(*, topic: str, key: str, value: bytes) -> None:
    if _publish_kafka_fn is None:
        raise RuntimeError("Kafka publisher not installed; call set_kafka_publisher()")
    _publish_kafka_fn(topic, key, value)


# ---------------------------------------------------------------------------
# Scheduled recheck
# ---------------------------------------------------------------------------

async def _schedule_next_recheck(
    ctx: restate.ObjectContext,
    record: AsMaintainedRecord,
    now_ns: int,
) -> None:
    """Compute the soonest moment we might need to recheck this asset and
    schedule a delayed self-call.

    Two triggers drive future rechecks:
      1. A required mod's due_date passes — we need to fire an overdue alert.
      2. The staleness window expires without new telemetry — transition to
         LIFECYCLE_STALE.

    We pick the soonest of those. To avoid scheduling storms, we debounce
    via `next_recheck_ns`: if a recheck is already scheduled for an earlier
    time we don't schedule another.
    """
    if record.lifecycle == am.LIFECYCLE_DECOMMISSIONED:
        return

    candidates: list[int] = []

    # Next due_date among pending mods
    if record.baseline_id:
        baseline = _baseline_by_id(record.baseline_id)
        if baseline is not None:
            pending_ids = {
                m.mod_id for m in record.mod_status
                if m.state in (am.MOD_STATE_PENDING, am.MOD_STATE_UNSPECIFIED)
            }
            for mod in baseline.required_mods:
                if mod.mod_id in pending_ids \
                        and mod.due_date.seconds > 0:
                    due_ns = mod.due_date.seconds * 1_000_000_000
                    if due_ns > now_ns:
                        candidates.append(due_ns)

    # Staleness check
    if record.last_observed_at_ns and record.lifecycle == am.LIFECYCLE_ACTIVE:
        stale_at = record.last_observed_at_ns + STALENESS_WINDOW_S * 1_000_000_000
        if stale_at > now_ns:
            candidates.append(stale_at)

    if not candidates:
        return

    target_ns = min(candidates)
    # Floor the delay
    delay_s = max(RECHECK_MIN_DELAY_S, (target_ns - now_ns) // 1_000_000_000)

    # Debounce: if we already have a recheck scheduled at <= target, skip
    existing = await ctx.get(_KEY_NEXT_RECHECK, type_hint=int)
    if existing and existing <= target_ns:
        return

    ctx.set(_KEY_NEXT_RECHECK, target_ns)
    ctx.object_send(
        recheck_compliance,
        key=record.asset_id,
        arg={},
        send_delay=timedelta(seconds=int(delay_s)),
    )


# ---------------------------------------------------------------------------
# CloudEvent construction
# ---------------------------------------------------------------------------

def _build_cloud_event(
    record: AsMaintainedRecord,
    prev_status: int,
    current_status: int,
    transition_kind: str,
    now_ns: int,
) -> bytes:
    event_type = (
        "openddil.configuration.discrepancy.detected"
        if transition_kind == "detected"
        else "openddil.configuration.discrepancy.resolved"
    )
    data = {
        "asset_id": record.asset_id,
        "baseline_id": record.baseline_id,
        "lifecycle": _lifecycle_name(record.lifecycle),
        "previous_status": _status_name(prev_status),
        "current_status": _status_name(current_status),
        "discrepancies": [dataclasses.asdict(d) for d in record.discrepancies],
        "transition_at": _ns_to_iso(now_ns),
        # Phase 6b §A: projector's tactical_events handler reads edge_id /
        # region_id from CloudEvent `data` (see resolve_provenance_from_top_level).
        "edge_id": record.edge_id,
        "region_id": record.region_id,
        # ADR-0029 §3: CARRY the labels the record already holds.
        #
        # THEY WERE MISSING HERE AND NOWHERE ELSE. The record has carried
        # originator_nation/releasable_to since ingest, and the rest of this
        # module is careful with them -- they are preserved across a baseline
        # swap (see preserved_nation/preserved_releasable) precisely so a
        # config change cannot silently relabel an asset. This one dict, the
        # only place the labels leave the service, did not include them.
        #
        # The projector is not allowed to help. `releasability_from` has no
        # fallback, no default and no lookup by design (ADR-0029 §3: a second
        # place that can decide a label is a second answer to a question that
        # must have exactly one), so an unstamped event lands with both
        # columns NULL and stays that way.
        #
        # Invisible until 2026-09-17: `tactical_events` was EMPTY for as long
        # as the derive stage was dead, so the completeness gate had never run
        # against a row from this producer. The gate was green over zero rows.
        #
        # Empty list is a real value, not a gap. A declared nation with no
        # additional release is the ordinary coalition posture -- the
        # originator's own access comes from the first clause of the §4
        # disjunction -- so `[]` labels the row on both columns while NULL
        # leaves it unlabelled. Do not "fix" an empty releasable_to into a
        # nation list here.
        "originator_nation": record.originator_nation,
        "releasable_to": list(record.releasable_to),
    }
    ce = CloudEvent(
        attributes={
            "specversion": "1.0",
            "id": str(uuid.uuid4()),
            "source": "/openddil/cm-service",
            "type": event_type,
            "subject": record.asset_id,
            "time": _ns_to_iso(now_ns),
            "datacontenttype": "application/json",
        },
        data=data,
    )
    return cloud_event_to_json(ce)


# ---------------------------------------------------------------------------
# Dict <-> Record bridge (for Restate state serialization)
# ---------------------------------------------------------------------------

def _record_to_dict(rec: AsMaintainedRecord) -> dict:
    return dataclasses.asdict(rec)


def _is_removal(event: dict | None) -> bool:
    """True when the decoded Silver event asserts
    OperationalStatus.OPERATIONAL_STATUS_REMOVED (a DIS Remove Entity PDU
    seen by the upstream kind gate, ADR-0044 lifecycle slice "A").

    `_decode_silver_event` produces different shapes depending on which
    wire format it decoded:
      - protobuf-binary (raw-sensor-stream, the production path):
        MessageToDict(preserving_proto_field_name=False) -> camelCase keys
        ("operationalState" / "operationalStatus"), enum rendered as its
        NAME string ("OPERATIONAL_STATUS_REMOVED").
      - JSON (direct Restate ingress, tests, hand-built fixtures): may be
        snake_case OR camelCase, and the enum may be the NAME string or
        the raw int (4), depending on how the JSON was produced. Accept
        both casings and both enum representations rather than assume one
        — this mirrors the platform_variant / provenance tolerance used
        elsewhere in this module.
    """
    if not event:
        return False
    state = event.get("operationalState") or event.get("operational_state")
    if not isinstance(state, dict):
        return False
    status = state.get("operationalStatus")
    if status is None:
        status = state.get("operational_status")
    return status == _OPERATIONAL_STATUS_REMOVED_NAME or status == tel.OPERATIONAL_STATUS_REMOVED


def _extract_releasability(event: dict | None) -> tuple[str, list[str]]:
    """Pull ADR-0029 releasability labels from a decoded Silver event.

    Sibling of _extract_origin below, with the same camelCase/snake_case
    tolerance and for the same reason. Kept separate rather than folded in,
    because the two have DIFFERENT absence rules: a missing edge_id
    legitimately falls back to the projector's env default, a missing label
    must never fall back to anything.

    Returns ("", []) when absent. An empty releasable_to beside a real
    nation is a legitimate posture (released to nobody further), not an
    absence — only the nation decides labelled vs unlabelled."""
    if not event:
        return "", []
    prov = event.get("provenance") or {}
    nation = prov.get("originatorNation") or prov.get("originator_nation") or ""
    releasable = prov.get("releasableTo") or prov.get("releasable_to") or []
    return nation, list(releasable)


def _extract_origin(event: dict | None) -> tuple[str, str]:
    """Pull origin-node provenance (edge_id, region_id) from a decoded
    Silver event's provenance block. Returns ("", "") when absent; the
    projector falls back to its env default with rate-limited WARN.

    Phase 6b §A: cm-service stamps these into the asset-cm-state JSON
    envelope it emits (top-level edge_id / region_id keys come from
    _record_to_dict). 6b §A precondition: inbound raw-sensor-stream
    events have provenance.edge_id populated (Phase 6a).

    Handles BOTH snake_case ('edge_id') and camelCase ('edgeId') because
    `_decode_silver_event` uses MessageToDict(preserving_proto_field_name=
    False) → camelCase. Same tolerance pattern as the existing
    `platform_variant`/`platformVariant` reads in this module."""
    if not event:
        return "", ""
    prov = event.get("provenance") or {}
    edge = prov.get("edgeId") or prov.get("edge_id") or ""
    region = prov.get("regionId") or prov.get("region_id") or ""
    return edge, region


def _disc_from_dict(x: dict) -> DiscrepancyRecord:
    """Rebuild a DiscrepancyRecord from Restate-durable state.

    `dataclasses.asdict` flattens nested dataclasses to nested DICTS, so a
    bare `DiscrepancyRecord(**x)` would leave `advisory_provenance` as a
    plain dict and the record→proto converter would fail on attribute
    access. The nested field is narrowed explicitly here.

    ADDITIVE-ONLY, and this function is why (ADR-0018 §Amendment
    2026-08-15): rows written before `advisory_provenance` existed simply
    lack the key and take the dataclass default, which decodes as "no
    claim". Removing or renaming a field would instead raise TypeError on
    an unexpected keyword — at replay time, against durable state.
    """
    x = dict(x)
    adv = x.pop("advisory_provenance", None)
    sources = x.pop("sources", None)
    rec = DiscrepancyRecord(**x)
    if isinstance(adv, dict):
        rec.advisory_provenance = AdvisoryProvenanceRecord(**adv)
    elif isinstance(adv, AdvisoryProvenanceRecord):
        rec.advisory_provenance = adv
    if sources is not None:
        # Same narrowing as advisory_provenance above, and for the same
        # reason (ADR-0018 §Amendment 2026-08-15): `dataclasses.asdict`
        # flattens each DiscrepancySourceRecord to a plain dict, so a bare
        # `DiscrepancyRecord(**x)` would leave `sources` as a list of dicts.
        rec.sources = [
            s if isinstance(s, DiscrepancySourceRecord)
            else DiscrepancySourceRecord(**s)
            for s in sources
        ]
    return rec


def _disc_from_restored(x: dict) -> DiscrepancyRecord:
    """Build a DiscrepancyRecord from a stored (store-sourced) dict.

    Keys that are not dataclass fields are dropped, and the nanosecond
    fields are coerced to int. An entry that still cannot be built raises.
    """
    disc_fields = {f.name for f in dataclasses.fields(DiscrepancyRecord)}
    src_fields = {f.name for f in dataclasses.fields(DiscrepancySourceRecord)}
    x = {k: v for k, v in x.items() if k in disc_fields}
    if "detected_at_ns" in x:
        x["detected_at_ns"] = int(x["detected_at_ns"])
    if x.get("sources") is not None:
        srcs = []
        for s in x["sources"]:
            s = {k: v for k, v in s.items() if k in src_fields}
            if "reported_at_ns" in s:
                s["reported_at_ns"] = int(s["reported_at_ns"])
            srcs.append(s)
        x["sources"] = srcs
    return _disc_from_dict(x)


def _merge_restored_history(
    record: AsMaintainedRecord, stored: dict,
) -> tuple[int, int]:
    """Merge stored installed parts and mod history over the record's defaults.

    Keyed by slot_id and mod_id: a stored entry replaces the default with the
    same key or is appended, as the part_replaced and mod_applied handlers do.
    Returns (parts merged, mods merged).
    """
    ci_fields = {f.name for f in dataclasses.fields(InstalledCiRecord)}
    mod_fields = {f.name for f in dataclasses.fields(ModComplianceRecord)}
    n_parts = n_mods = 0
    for x in stored.get("installed") or []:
        x = {k: v for k, v in x.items() if k in ci_fields}
        if not x.get("slot_id"):
            continue
        if "installed_at_ns" in x:
            x["installed_at_ns"] = int(x["installed_at_ns"])
        entry = InstalledCiRecord(**x)
        for i, cur in enumerate(record.installed):
            if cur.slot_id == entry.slot_id:
                record.installed[i] = entry
                break
        else:
            record.installed.append(entry)
        n_parts += 1
    for x in stored.get("mod_status") or []:
        x = {k: v for k, v in x.items() if k in mod_fields}
        if not x.get("mod_id"):
            continue
        for key in ("applied_at_ns", "state"):
            if key in x:
                x[key] = int(x[key])
        entry = ModComplianceRecord(**x)
        for i, cur in enumerate(record.mod_status):
            if cur.mod_id == entry.mod_id:
                record.mod_status[i] = entry
                break
        else:
            record.mod_status.append(entry)
        n_mods += 1
    return n_parts, n_mods


def _mods_from_dicts(items) -> list[ModComplianceRecord]:
    return [
        m if isinstance(m, ModComplianceRecord) else ModComplianceRecord(**m)
        for m in (items or [])
    ]


def _closed_from_dict(x: dict) -> ClosedEpisodeRecord:
    """Rebuild a ClosedEpisodeRecord; nested sources and mods are narrowed
    for the same reason as `_disc_from_dict` (asdict flattens them)."""
    x = dict(x)
    sources = x.pop("sources", None) or []
    mods = x.pop("mod_compliance", None)
    rec = ClosedEpisodeRecord(**x)
    rec.sources = [
        s if isinstance(s, DiscrepancySourceRecord)
        else DiscrepancySourceRecord(**s)
        for s in sources
    ]
    rec.mod_compliance = _mods_from_dicts(mods)
    return rec


def _context_from_dict(x: dict) -> EpisodeContextRecord:
    x = dict(x)
    mods = x.pop("mod_compliance", None)
    rec = EpisodeContextRecord(**x)
    rec.mod_compliance = _mods_from_dicts(mods)
    return rec


def _dict_to_record(d: dict) -> AsMaintainedRecord:
    return AsMaintainedRecord(
        asset_id=d.get("asset_id", ""),
        baseline_id=d.get("baseline_id", ""),
        as_of_ns=d.get("as_of_ns", 0),
        installed=[InstalledCiRecord(**i) for i in d.get("installed", [])],
        mod_status=[ModComplianceRecord(**m) for m in d.get("mod_status", [])],
        discrepancies=[_disc_from_dict(x) for x in d.get("discrepancies", [])],
        overall_status=d.get("overall_status", 0),
        lifecycle=d.get("lifecycle", 0),
        last_observed_at_ns=d.get("last_observed_at_ns", 0),
        last_alerted_status=d.get("last_alerted_status", 0),
        manual_discrepancies=[
            _disc_from_dict(x) for x in d.get("manual_discrepancies", [])
        ],
        edge_id=d.get("edge_id", ""),
        region_id=d.get("region_id", ""),
        originator_nation=d.get("originator_nation", ""),
        releasable_to=list(d.get("releasable_to", [])),
        closed_episodes=[
            _closed_from_dict(x) for x in d.get("closed_episodes", [])
        ],
        episode_context={
            k: _context_from_dict(v)
            for k, v in (d.get("episode_context") or {}).items()
        },
    )


# THE ASYMMETRY ABOVE IS THE HAZARD, AND IT IS WORTH NAMING.
# `_record_to_dict` is `dataclasses.asdict` — automatic, total, and it picks
# up every new field for free. Its inverse is this hand-written constructor,
# which picks up nothing. So a field added to AsMaintainedRecord SERIALISES
# OUT CORRECTLY AND VANISHES ON THE WAY BACK IN, and the round-trip only
# fails on the SECOND event for an asset — the first works because the record
# is still in memory.
#
# Releasability hit this exactly: labels stored, emitted, visible in the
# envelope, and gone after the next observe. Caught by a test, not by
# reading, because reading `_record_to_dict` tells you nothing about its
# inverse.
#
# THREE PLACES now need a new dataclass-only field: the dataclass, this
# function, and the preservation block in `_recompute`. That is a
# coordination hazard, not a design; recorded as a follow-up rather than
# refactored here, because changing state (de)serialisation deserves its own
# change with its own migration reasoning about records already persisted.


# ---------------------------------------------------------------------------
# Bytes -> dict decoders for Kafka-subscription handler inputs
# ---------------------------------------------------------------------------

def _decode_silver_event(raw: bytes | dict | None) -> dict:
    """Restate's Kafka subscription delivers the message value as bytes
    (the body of the Kafka record). raw-sensor-stream carries binary
    protobuf EntityTelemetryEvent; decode to a dict so downstream handler
    code stays simple."""
    if isinstance(raw, dict):
        return raw  # already-decoded (e.g., unit tests)
    if not raw:
        return {}
    try:
        evt = tel.EntityTelemetryEvent()
        evt.ParseFromString(raw if isinstance(raw, (bytes, bytearray)) else bytes(raw))
        # protobuf 6.x renamed `including_default_value_fields` →
        # `always_print_fields_with_no_presence`. We don't want defaults at
        # all here, so omitting the kwarg is correct on both 5.x and 6.x.
        return MessageToDict(evt, preserving_proto_field_name=False)
    except Exception as exc:
        logger.warning("Failed to decode Silver event as protobuf "
                        "(len=%d): %s", len(raw) if raw else 0, exc)
        return {}


def _decode_cm_event(raw: bytes | dict | None) -> dict:
    """Decode a binary CmEvent payload to dict. Producers (the cli helper
    and external systems) emit protobuf binary; handler logic operates on
    dict for ergonomic oneof-variant access."""
    if isinstance(raw, dict):
        return raw
    if not raw:
        return {}
    try:
        evt = cme.CmEvent()
        evt.ParseFromString(raw if isinstance(raw, (bytes, bytearray)) else bytes(raw))
        # protobuf 6.x renamed `including_default_value_fields` →
        # `always_print_fields_with_no_presence`. We don't want defaults at
        # all here, so omitting the kwarg is correct on both 5.x and 6.x.
        return MessageToDict(evt, preserving_proto_field_name=False)
    except Exception as exc:
        logger.warning("Failed to decode CmEvent (len=%d): %s",
                        len(raw) if raw else 0, exc)
        return {}


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

async def _now_ns(ctx: restate.ObjectContext) -> int:
    # Wall-clock reads inside Restate handlers MUST be journaled or replay
    # mismatches with VMException(570). Always go through ctx.run -- it
    # records the first read into the journal and returns the recorded
    # value on every replay, so last_observed_at_ns is identical across
    # replay rounds and the subsequent ctx.set(...) matches its earlier
    # journal entry.
    #
    # NB: an earlier revision of this function tried `hasattr(ctx, "time")`
    # to detect the test StubCtx and skip ctx.run for tests. That broke
    # production because Restate's runtime constructs ObjectContext
    # DIFFERENTLY between initial-execution and replay (the replay
    # context exposes additional attributes including `time`). hasattr
    # returned different answers across attempts within the same
    # invocation -> divergent control flow -> 570. Always-ctx.run is
    # the only safe pattern. Tests that need a deterministic clock
    # mock datetime.now() directly (see src/tests/test_asset_cm.py
    # for the freezegun-style patch).
    return await ctx.run(
        "now_ns",
        lambda: int(datetime.now(timezone.utc).timestamp() * 1_000_000_000),
    )


def _ns_to_iso(ns: int) -> str:
    return datetime.fromtimestamp(ns / 1_000_000_000, tz=timezone.utc).isoformat()


def _iso_to_ns(iso: str) -> int:
    return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()
               * 1_000_000_000)


def _to_camel(snake: str) -> str:
    parts = snake.split("_")
    return parts[0] + "".join(p.capitalize() for p in parts[1:])


def _status_name(s: int) -> str:
    return {
        am.CONFIG_STATUS_UNSPECIFIED:         "CONFIG_STATUS_UNSPECIFIED",
        am.CONFIG_STATUS_IN_COMPLIANCE:       "CONFIG_STATUS_IN_COMPLIANCE",
        am.CONFIG_STATUS_MINOR_DISCREPANCY:   "CONFIG_STATUS_MINOR_DISCREPANCY",
        am.CONFIG_STATUS_MAJOR_DISCREPANCY:   "CONFIG_STATUS_MAJOR_DISCREPANCY",
        am.CONFIG_STATUS_NOT_MISSION_CAPABLE: "CONFIG_STATUS_NOT_MISSION_CAPABLE",
    }.get(s, f"UNKNOWN({s})")


def _lifecycle_name(s: int) -> str:
    return {
        am.LIFECYCLE_UNSPECIFIED:    "UNSPECIFIED",
        am.LIFECYCLE_REGISTERED:     "REGISTERED",
        am.LIFECYCLE_ACTIVE:         "ACTIVE",
        am.LIFECYCLE_STALE:          "STALE",
        am.LIFECYCLE_DECOMMISSIONED: "DECOMMISSIONED",
    }.get(s, f"UNKNOWN({s})")
