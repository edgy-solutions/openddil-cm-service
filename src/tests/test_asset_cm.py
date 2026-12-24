"""
Unit tests for the AssetCM Virtual Object handlers.

Uses a stub ObjectContext so the handler logic can be exercised without
spinning up a Restate runtime. The actual Restate-runtime integration is
covered by Hero Scenario v3 Tests 12-16 against the live stack.

The handlers are async functions that depend on `ctx.get`, `ctx.set`,
`ctx.run`, `ctx.object_send`, `ctx.key`, and `ctx.time`. The stub
implements all of these with predictable behavior.
"""
from __future__ import annotations

import asyncio
import dataclasses
import inspect
import json
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[3]
                        / "openddil-contracts" / "gen" / "python"))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from openddil.configuration.v1 import (
    as_maintained_pb2 as am,
    cm_events_pb2 as cme,
    configuration_baseline_pb2 as cb,
    discrepancy_pb2 as disc,
)
from baselines.loader import make_registry
from events import asset_cm
from events.asset_cm import (
    apply_cm_event,
    decommission,
    observe,
    recheck_compliance,
)
from events.asset_cm import _decode_cm_event


REAL_BASELINES_DIR = (
    Path(__file__).resolve().parents[3]
    / "openddil-contracts" / "baselines"
)


# ---------------------------------------------------------------------------
# Stub Restate ObjectContext
# ---------------------------------------------------------------------------

class StubCtx:
    """A minimal ObjectContext stand-in.

    Records every state mutation, side-effect (`run`), and scheduled send so
    tests can assert on them.
    """

    def __init__(self, key: str, now_ns: int):
        self._key = key
        self._now_ns = now_ns
        self._state: dict[str, object] = {}
        self.runs: list[tuple[str, object]] = []        # (label, result)
        self.scheduled: list[dict] = []                  # delayed sends
        self.published: list[tuple[str, str, bytes]] = []  # via run -> publisher

    def key(self) -> str:
        return self._key

    def time(self):
        return datetime.fromtimestamp(self._now_ns / 1_000_000_000,
                                       tz=timezone.utc)

    async def get(self, name: str, type_hint=None):
        return self._state.get(name)

    def set(self, name: str, value) -> None:
        self._state[name] = value

    def clear(self, name: str) -> None:
        self._state.pop(name, None)

    def clear_all(self) -> None:
        self._state.clear()

    async def run(self, label: str, fn):
        # _now_ns in production goes through ctx.run("now_ns", lambda:
        # int(datetime.now(...).timestamp() * 1e9)). Tests stub the
        # wall clock via StubCtx._now_ns so assertions on
        # last_observed_at_ns can compare exact values; honor that
        # label here so tests stay deterministic without forcing
        # the production code to add a test-friendly side door (which
        # broke replay correctness; see asset_cm.py:_now_ns comment).
        if label == "now_ns":
            result = self._now_ns
        else:
            result = fn()
            if inspect.isawaitable(result):
                result = await result
        self.runs.append((label, result))
        return result

    def object_send(self, handler, *, key, arg, send_delay=None):
        self.scheduled.append({
            "handler": getattr(handler, "__name__", str(handler)),
            "key": key,
            "arg": arg,
            "send_delay_s": send_delay.total_seconds() if send_delay else 0,
        })


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def install_registry_and_publisher():
    """Each test gets the real Phase 1 baselines + a stub Kafka publisher."""
    asset_cm.set_baseline_registry(make_registry(REAL_BASELINES_DIR))
    published: list[tuple[str, str, bytes]] = []

    def stub_publish(topic: str, key: str, value: bytes) -> None:
        published.append((topic, key, value))

    asset_cm.set_kafka_publisher(stub_publish)
    yield published
    asset_cm.set_baseline_registry(None)  # cleanup
    asset_cm.set_kafka_publisher(None)


def _now_ns(iso: str = "2026-05-12T12:00:00Z") -> int:
    return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()
               * 1_000_000_000)


def _silver_event_dict(
    asset_id: str = "dis:1:1:4773",
    platform_variant: str = "M1A2-SEPv3",
) -> dict:
    """ProtobufToDict-shaped Silver event (camelCase per default proto JSON)."""
    return {
        "eventId": "test-evt-1",
        "asset": {
            "assetId": asset_id,
            "platformVariant": platform_variant,
        },
        "kinematics": {},
        "provenance": {
            "producerId": "dis-ingestor-binary",
            "sourceProtocol": "DIS/IEEE-1278.1-binary",
        },
        "schemaRevision": 1,
    }


def _removal_event_dict(asset_id: str = "dis:1:1:4773") -> dict:
    """A DIS Remove Entity PDU decoded to the Silver event shape: no
    kinematics, no platform_variant, operational_state.operational_status
    = OPERATIONAL_STATUS_REMOVED. This is the shape `_decode_silver_event`
    produces for protobuf-binary input (MessageToDict camelCase, enum
    rendered as its NAME string) — see asset_cm._is_removal's docstring
    for the other shapes the guard also has to tolerate."""
    return {
        "eventId": "test-evt-removal",
        "asset": {
            "assetId": asset_id,
        },
        "operationalState": {
            "operationalStatus": "OPERATIONAL_STATUS_REMOVED",
        },
        "provenance": {
            "producerId": "dis-ingestor-binary",
            "sourceProtocol": "DIS/IEEE-1278.1-binary",
        },
        "schemaRevision": 1,
    }


# ---------------------------------------------------------------------------
# observe() — first-seen path
# ---------------------------------------------------------------------------

def test_observe_first_seen_initializes_from_baseline(install_registry_and_publisher):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))

    state = ctx._state["am_state"]
    assert state["asset_id"] == "dis:1:1:4773"
    assert state["baseline_id"] == "M1A2-SEPv3-Baseline-2024.2"
    assert state["lifecycle"] == am.LIFECYCLE_ACTIVE
    # M1A2 baseline has 5 authorized slots but apkws-launcher is optional,
    # so initialize_from_baseline records 4 required slot entries.
    installed_slots = {i["slot_id"] for i in state["installed"]}
    assert installed_slots == {"engine", "transmission", "fcs-computer",
                                "thermal-imager"}
    assert len(state["mod_status"]) == 2
    # baseline has 1 SAFETY_OF_FLIGHT mod with due_date 2025-12-31 (past as of
    # 2026-05-12), so the asset starts NOT_MISSION_CAPABLE
    assert state["overall_status"] == am.CONFIG_STATUS_NOT_MISSION_CAPABLE


def test_observe_first_seen_emits_asset_cm_state(install_registry_and_publisher):
    published = install_registry_and_publisher
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    # One publish to asset-cm-state, one to tactical-events (CRITICAL on first seen)
    topics = [p[0] for p in published]
    assert "asset-cm-state" in topics
    assert "tactical-events" in topics


def test_observe_first_seen_fires_critical_alert(install_registry_and_publisher):
    """First-seen M1A2 starts NOT_MISSION_CAPABLE (overdue safety MWO);
    a tactical-events CloudEvent must be published with severity CRITICAL."""
    published = install_registry_and_publisher
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))

    tactical = [p for p in published if p[0] == "tactical-events"]
    assert len(tactical) == 1
    envelope = json.loads(tactical[0][2])
    assert envelope["type"] == "openddil.configuration.discrepancy.detected"
    assert envelope["subject"] == "dis:1:1:4773"
    assert envelope["data"]["current_status"] == "CONFIG_STATUS_NOT_MISSION_CAPABLE"


def test_observe_unknown_platform_variant_registers_without_baseline(
    install_registry_and_publisher,
):
    ctx = StubCtx(key="dis:9:9:9999", now_ns=_now_ns())
    event = _silver_event_dict(asset_id="dis:9:9:9999", platform_variant="UNKNOWN")
    asyncio.run(observe(ctx, event))

    state = ctx._state["am_state"]
    assert state["lifecycle"] == am.LIFECYCLE_REGISTERED
    assert state["baseline_id"] == ""
    assert state["overall_status"] == am.CONFIG_STATUS_UNSPECIFIED


def test_observe_idempotent_no_extra_alert(install_registry_and_publisher):
    """Second observe() for an already-CRITICAL asset must NOT re-fire the
    alert. This is the ADR-0014 transition-cache replacement."""
    published = install_registry_and_publisher
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())

    asyncio.run(observe(ctx, _silver_event_dict()))
    ctx._now_ns += 10 * 1_000_000_000   # 10 seconds later
    asyncio.run(observe(ctx, _silver_event_dict()))

    tactical = [p for p in published if p[0] == "tactical-events"]
    assert len(tactical) == 1, (
        "Second observe() with no state change must not emit a second alert"
    )


# ---------------------------------------------------------------------------
# observe() — Remove Entity (operational_status = OPERATIONAL_STATUS_REMOVED)
# ---------------------------------------------------------------------------

def test_observe_removal_for_unknown_asset_is_dropped(install_registry_and_publisher):
    """A Remove Entity for an asset_id with no existing AssetCM state must be
    dropped before `_load_or_init` runs, not treated as first-seen
    registration. Without the guard, `_load_or_init` sees no
    platform_variant (removals carry none) and registers a minimal visible
    record — a removal would CREATE an asset."""
    published = install_registry_and_publisher
    from metrics import cm_removal_unknown_asset_dropped_total as counter
    before = counter._value.get()

    ctx = StubCtx(key="dis:9:9:0001", now_ns=_now_ns())
    asyncio.run(observe(ctx, _removal_event_dict(asset_id="dis:9:9:0001")))

    assert "am_state" not in ctx._state, "no state may be set for the dropped removal"
    assert published == [], "no emission for the dropped removal"
    assert counter._value.get() == before + 1


def test_observe_removal_for_existing_asset_follows_existing_path(
    install_registry_and_publisher,
):
    """A Remove Entity for an asset we already have AssetCM state for is
    NOT covered by the new guard — it must still update and persist state
    the same way any other observe() call does today."""
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    first_observed = ctx._state["am_state"]["last_observed_at_ns"]

    ctx._now_ns += 10 * 1_000_000_000   # 10 seconds later
    asyncio.run(observe(ctx, _removal_event_dict(asset_id="dis:1:1:4773")))

    assert ctx._state["am_state"]["last_observed_at_ns"] > first_observed, (
        "existing-key path must still update/persist state as today"
    )


def test_observe_non_removal_first_seen_still_initializes(
    install_registry_and_publisher,
):
    """Sanity check the new guard is removal-specific: an ordinary
    first-seen event (not a removal) must still take the existing
    first-seen registration path unchanged."""
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))

    assert "am_state" in ctx._state
    assert ctx._state["am_state"]["lifecycle"] == am.LIFECYCLE_ACTIVE


# ---------------------------------------------------------------------------
# apply_cm_event()
# ---------------------------------------------------------------------------

def test_mod_applied_resolves_discrepancy_and_emits_resolved_alert(
    install_registry_and_publisher,
):
    published = install_registry_and_publisher
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    # First-seen: lands in NOT_MISSION_CAPABLE
    asyncio.run(observe(ctx, _silver_event_dict()))

    # Apply both overdue mods AND verify the installed CIs (so we move into
    # full compliance). MWO-2024-117 is SAFETY_OF_FLIGHT, MWO-2023-089 is
    # MISSION_CRITICAL — both overdue as of 2026-05-12.
    for mod_id in ("MWO-2024-117", "MWO-2023-089"):
        cm_evt = {
            "eventId": f"test-{mod_id}",
            "assetId": "dis:1:1:4773",
            "modApplied": {"modId": mod_id,
                            "appliedAt": "2026-05-12T11:00:00Z"},
        }
        asyncio.run(apply_cm_event(ctx, cm_evt))

    # We still have unverified CI slots — overall_status improves but won't
    # hit IN_COMPLIANCE until we verify CIs via an InspectionCompleted event.
    # The "resolved" alert only fires when status returns to IN_COMPLIANCE,
    # so this scenario verifies we DON'T spuriously emit resolved alerts.
    state = ctx._state["am_state"]
    assert all(m["state"] == am.MOD_STATE_APPLIED for m in state["mod_status"])

    tactical = [p for p in published if p[0] == "tactical-events"]
    # Exactly one alert (the original NOT_MISSION_CAPABLE detection) —
    # no spurious resolved alerts while CIs remain unverified
    assert len(tactical) == 1


def test_cm_event_for_unknown_asset_is_dropped(install_registry_and_publisher):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    # No prior observe(), so no state exists
    asyncio.run(apply_cm_event(ctx, {
        "modApplied": {"modId": "MWO-2024-117"},
    }))
    # No state was created
    assert "am_state" not in ctx._state


def test_baseline_assigned_switches_baseline(install_registry_and_publisher):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    assert ctx._state["am_state"]["baseline_id"] == "M1A2-SEPv3-Baseline-2024.2"

    asyncio.run(apply_cm_event(ctx, {
        "baselineAssigned": {"baselineId": "UH-60M-Baseline-2024.1"},
    }))
    assert ctx._state["am_state"]["baseline_id"] == "UH-60M-Baseline-2024.1"


def test_manual_discrepancy_survives_reanalysis(install_registry_and_publisher):
    """Manual discrepancies must persist in `manual_discrepancies` across
    every reanalysis cycle. The analyzer rebuilds the `discrepancies` list
    from baseline; manual entries live in their own list and merge into the
    wire form via store.record_to_proto."""
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))

    asyncio.run(apply_cm_event(ctx, {
        "manualDiscrepancy": {
            "description": "Visual: hatch hinge cracked",
            "severity": "MAJOR",
            "recommendedAction": "Replace hatch assembly",
        },
    }))

    # After the first reanalysis the manual entry must be in the dedicated list
    manual = ctx._state["am_state"]["manual_discrepancies"]
    assert len(manual) == 1
    assert "hatch hinge" in manual[0]["description"]

    # Trigger a second reanalysis via another observe(); manual must survive
    ctx._now_ns += 10 * 1_000_000_000
    asyncio.run(observe(ctx, _silver_event_dict()))
    manual_after = ctx._state["am_state"]["manual_discrepancies"]
    assert len(manual_after) == 1, "Manual discrepancy lost on subsequent reanalysis"
    assert manual_after[0]["description"] == manual[0]["description"]


def test_critical_manual_discrepancy_escalates_overall_status(
    install_registry_and_publisher,
):
    """A CRITICAL manual discrepancy on an otherwise-compliant asset must
    drive overall_status to NOT_MISSION_CAPABLE."""
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))

    # Apply all overdue mods so the asset reaches MAJOR_DISCREPANCY (still
    # has unverified CIs but no overdue mods)
    for mod_id in ("MWO-2024-117", "MWO-2023-089"):
        asyncio.run(apply_cm_event(ctx, {
            "modApplied": {"modId": mod_id,
                            "appliedAt": "2026-05-12T11:00:00Z"},
        }))

    pre = ctx._state["am_state"]["overall_status"]
    # Now raise a CRITICAL manual finding — must escalate beyond pre
    asyncio.run(apply_cm_event(ctx, {
        "manualDiscrepancy": {
            "description": "Crew reports loose ammunition retention strap",
            "severity": "CRITICAL",
            "recommendedAction": "Ground until inspected by armorer",
        },
    }))
    post = ctx._state["am_state"]["overall_status"]
    assert post == am.CONFIG_STATUS_NOT_MISSION_CAPABLE, (
        f"Expected escalation to NOT_MISSION_CAPABLE; pre={pre} post={post}"
    )


def test_manual_discrepancy_appears_in_wire_form(install_registry_and_publisher):
    """The wire-form proto (what asset-cm-state consumers see) must include
    manual discrepancies merged into the unified `discrepancies` list."""
    from as_maintained.store import record_to_proto
    from as_maintained.persistence_model import DiscrepancyRecord

    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    asyncio.run(apply_cm_event(ctx, {
        "manualDiscrepancy": {
            "description": "M1 — visual: track tension low",
            "severity": "MINOR",
            "recommendedAction": "Tension to spec at next motorpool",
        },
    }))

    # Reconstruct the record and run it through record_to_proto
    record = asset_cm._dict_to_record(ctx._state["am_state"])
    proto = record_to_proto(record)

    descriptions = [d.description for d in proto.discrepancies]
    assert any("track tension low" in desc for desc in descriptions), (
        "Manual discrepancy missing from wire form"
    )
    # And the analyzer-derived MISSING_CI / MISSING_MOD entries are still
    # present (proves we merged, not replaced)
    assert any("Slot " in desc for desc in descriptions)


# ---------------------------------------------------------------------------
# Scheduled recheck
# ---------------------------------------------------------------------------

def test_recheck_compliance_marks_stale_when_window_expired(
    install_registry_and_publisher,
):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    assert ctx._state["am_state"]["lifecycle"] == am.LIFECYCLE_ACTIVE

    # Jump beyond the staleness window
    ctx._now_ns += (asset_cm.STALENESS_WINDOW_S + 60) * 1_000_000_000
    asyncio.run(recheck_compliance(ctx, {}))
    assert ctx._state["am_state"]["lifecycle"] == am.LIFECYCLE_STALE


def test_recheck_recovers_from_stale_on_next_observe(
    install_registry_and_publisher,
):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    ctx._now_ns += (asset_cm.STALENESS_WINDOW_S + 60) * 1_000_000_000
    asyncio.run(recheck_compliance(ctx, {}))
    assert ctx._state["am_state"]["lifecycle"] == am.LIFECYCLE_STALE

    ctx._now_ns += 60 * 1_000_000_000
    asyncio.run(observe(ctx, _silver_event_dict()))
    assert ctx._state["am_state"]["lifecycle"] == am.LIFECYCLE_ACTIVE


def test_observe_schedules_recheck(install_registry_and_publisher):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    # At least one scheduled recheck (either for staleness window or for the
    # next mod due_date)
    assert any(s["handler"] == "recheck_compliance" for s in ctx.scheduled)


# ---------------------------------------------------------------------------
# Decommission
# ---------------------------------------------------------------------------

def test_decommission_sets_lifecycle(install_registry_and_publisher):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    asyncio.run(decommission(ctx, {"reason": "retired"}))
    assert ctx._state["am_state"]["lifecycle"] == am.LIFECYCLE_DECOMMISSIONED


def test_decommission_stops_recheck_scheduling(install_registry_and_publisher):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    ctx.scheduled.clear()
    asyncio.run(decommission(ctx, {"reason": "retired"}))
    # No new recheck schedules after decommission
    assert ctx.scheduled == []


# ---------------------------------------------------------------------------
# Releasability labels (ADR-0029 §3) — propagated, never derived
# ---------------------------------------------------------------------------

def _labelled_event(nation: str = "ATL", releasable=("BDR",)) -> dict:
    ev = _silver_event_dict()
    ev["provenance"]["originatorNation"] = nation
    ev["provenance"]["releasableTo"] = list(releasable)
    return ev


def test_observe_stores_releasability_labels(install_registry_and_publisher):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _labelled_event()))
    state = ctx._state["am_state"]
    assert state["originator_nation"] == "ATL"
    assert state["releasable_to"] == ["BDR"]


def test_unlabelled_event_leaves_record_unlabelled(install_registry_and_publisher):
    """cm-service must NOT invent a nation for an asset nobody declared. The
    §7 completeness gate is supposed to catch that; a default here would hide
    exactly what the gate exists to surface, and the fix belongs at the
    ingress that failed to declare the asset."""
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    state = ctx._state["am_state"]
    assert state["originator_nation"] == ""
    assert state["releasable_to"] == []


def test_labels_reach_the_emitted_cm_state_envelope(install_registry_and_publisher):
    """asset-cm-state is JSON (ADR-0018) built by dataclasses.asdict, so the
    labels land at the ENVELOPE'S TOP LEVEL — which is the exact shape the
    projector's cm_state handler reads. Pinned here because the two repos
    agree on that shape by convention and nothing else enforces it."""
    published = install_registry_and_publisher
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _labelled_event()))
    payload = next(json.loads(p[2]) for p in published if p[0] == "asset-cm-state")
    assert payload["originator_nation"] == "ATL"
    assert payload["releasable_to"] == ["BDR"]


def test_labels_reach_the_tactical_event(install_registry_and_publisher):
    """THE DEFECT OF 2026-09-17, pinned.

    The record carried originator_nation/releasable_to from ingest, the
    cm-state envelope carried them (test above), the recompute preserved them
    (test below) -- and the ONE dict that builds the tactical-events
    CloudEvent did not include them. Three rows reached `tactical_events`
    with both label columns NULL.

    The projector cannot compensate and must not: `releasability_from` has no
    fallback by design (ADR-0029 §3), so an unstamped event stays unlabelled
    forever.

    WHY NOTHING CAUGHT IT FOR MONTHS: `tactical_events` was EMPTY the whole
    time the derive stage was dead, so the §7 completeness gate -- which does
    check this table -- had never seen a row from this producer. The gate was
    green over zero rows. A table that is empty for the wrong reason is not
    covered by the check that reads it.
    """
    published = install_registry_and_publisher
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _labelled_event()))

    tactical = [p for p in published if p[0] == "tactical-events"]
    assert len(tactical) == 1
    data = json.loads(tactical[0][2])["data"]
    assert data["originator_nation"] == "ATL"
    assert data["releasable_to"] == ["BDR"]


def test_tactical_event_keeps_empty_releasable_to_as_a_value(
    install_registry_and_publisher,
):
    """An empty releasable_to is a REAL LABEL, not a gap.

    A declared nation with no additional release is the ordinary coalition
    posture -- the originator's own access comes from the first clause of the
    ADR-0029 §4 disjunction. The row must be labelled on BOTH columns so the
    completeness gate can tell "releasable to nobody else" from "nobody ever
    said", which are different facts with different remedies.

    Guards against a well-meaning future edit that treats [] as missing and
    substitutes the nation, silently widening an asset's audience.
    """
    published = install_registry_and_publisher
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _labelled_event(nation="ATL", releasable=())))

    data = json.loads(
        next(p[2] for p in published if p[0] == "tactical-events")
    )["data"]
    assert data["originator_nation"] == "ATL"
    assert data["releasable_to"] == []


def test_unlabelled_asset_yields_unlabelled_tactical_event(
    install_registry_and_publisher,
):
    """The must-NOT-fire half. cm-service may not invent a nation for an
    asset nobody declared -- not on the record, and not on the way out.

    Without this, a fix for the defect above could be written as "default the
    nation" and pass, which would hide undeclared assets from the gate that
    exists to find them. The remedy for an unlabelled event is at the ingress
    that failed to declare the asset.
    """
    published = install_registry_and_publisher
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))

    data = json.loads(
        next(p[2] for p in published if p[0] == "tactical-events")
    )["data"]
    assert data["originator_nation"] == ""
    assert data["releasable_to"] == []


def test_labels_survive_recompute(install_registry_and_publisher):
    """THE TRAP. `record -> proto -> record` drops every dataclass-only
    field, so labels survive a recompute only by being named in the
    preservation block. Forgetting one is silent partial propagation: labels
    correct until the first recompute, then NULL, and a §7 gate that passes
    and later fails with no code change in between.

    recheck_compliance is the cheapest path through _recompute; edge_id is
    asserted alongside so a future edit that drops BOTH cannot pass by
    accident."""
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _labelled_event()))
    assert ctx._state["am_state"]["originator_nation"] == "ATL"

    asyncio.run(recheck_compliance(ctx, b""))
    state = ctx._state["am_state"]
    assert state["originator_nation"] == "ATL", "labels dropped by recompute"
    assert state["releasable_to"] == ["BDR"]


def test_labels_are_sticky_across_a_thin_event(install_registry_and_publisher):
    """An asset does not change nationality because one message was thin.
    Clearing on absence would make the §7 gate flicker with feed hiccups."""
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _labelled_event()))
    asyncio.run(observe(ctx, _silver_event_dict()))     # no labels this time
    assert ctx._state["am_state"]["originator_nation"] == "ATL"


# ---------------------------------------------------------------------------
# Episode-keyed manual discrepancies (fault_code groups reports; sources
# counted, not duplicated). ADR-0018 §Amendment 2026-08-15.
# ---------------------------------------------------------------------------

def _episode_cm_event(
    *,
    event_id: str,
    recorded_by: str,
    source: str,
    component: str = "fcs-computer",
    fault_code: str = "F-1234",
    description: str = "FCS computer BIT fault",
    severity: str = "MAJOR",
) -> dict:
    return {
        "eventId": event_id,
        "recordedBy": recorded_by,
        "manualDiscrepancy": {
            "description": description,
            "severity": severity,
            "recommendedAction": "Swap FCS computer",
            "source": source,
            "component": component,
            "faultCode": fault_code,
        },
    }


def test_manual_discrepancy_episode_merges_sources_not_duplicates(
    install_registry_and_publisher,
):
    """Two reports of the same (asset, component, fault_code) episode
    from different sources/event_ids merge into ONE manual discrepancy with
    BOTH sources recorded -- not two separate findings."""
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))

    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="evt-1", recorded_by="operator.atlantia",
        source="operator_report",
    )))
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="evt-2", recorded_by="telemetry-ingest",
        source="telemetry_bit",
    )))

    manual = ctx._state["am_state"]["manual_discrepancies"]
    assert len(manual) == 1
    sources = manual[0]["sources"]
    assert len(sources) == 2
    by_source = {s["source"] for s in sources}
    assert by_source == {"operator_report", "telemetry_bit"}
    operator_entry = next(s for s in sources if s["source"] == "operator_report")
    assert operator_entry["reported_by"] == "operator.atlantia"


def test_manual_discrepancy_episode_redelivery_is_a_no_op(
    install_registry_and_publisher,
):
    """Same key, same event_id twice -> 1 discrepancy, 1 source. A
    redelivery of the identical CM event must not double-count a source."""
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))

    payload = _episode_cm_event(
        event_id="evt-1", recorded_by="operator.atlantia",
        source="operator_report",
    )
    asyncio.run(apply_cm_event(ctx, dict(payload)))
    asyncio.run(apply_cm_event(ctx, dict(payload)))  # redelivery

    manual = ctx._state["am_state"]["manual_discrepancies"]
    assert len(manual) == 1
    assert len(manual[0]["sources"]) == 1


def test_manual_discrepancy_episode_different_fault_code_is_a_separate_discrepancy(
    install_registry_and_publisher,
):
    """Same asset and component, different fault_code -> 2
    discrepancies. fault_code, not just component, keys the episode."""
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))

    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="evt-1", recorded_by="operator.atlantia",
        source="operator_report", fault_code="F-1234",
    )))
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="evt-2", recorded_by="operator.atlantia",
        source="operator_report", fault_code="F-5678",
    )))

    manual = ctx._state["am_state"]["manual_discrepancies"]
    assert len(manual) == 2


def test_manual_discrepancy_without_fault_code_keeps_todays_id_and_no_sources(
    install_registry_and_publisher,
):
    """No fault_code -> today's path, byte-identical: id is
    uuid5(NAMESPACE_URL, "manual|<asset>|<description>") and sources == []."""
    import uuid as uuid_mod

    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))

    description = "Visual: hatch hinge cracked"
    asyncio.run(apply_cm_event(ctx, {
        "eventId": "evt-1",
        "recordedBy": "operator.atlantia",
        "manualDiscrepancy": {
            "description": description,
            "severity": "MAJOR",
            "recommendedAction": "Replace hatch assembly",
        },
    }))

    manual = ctx._state["am_state"]["manual_discrepancies"]
    assert len(manual) == 1
    expected_id = str(uuid_mod.uuid5(
        uuid_mod.NAMESPACE_URL,
        f"manual|dis:1:1:4773|{description}",
    ))
    assert manual[0]["discrepancy_id"] == expected_id
    assert manual[0]["sources"] == []


def test_manual_discrepancy_without_description_keeps_todays_id(
    install_registry_and_publisher,
):
    """The id input for an absent description is the empty string, as it was
    before episode keying, even though the stored description defaults to
    "manual discrepancy". Changing it would re-key existing records."""
    import uuid as uuid_mod

    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))

    asyncio.run(apply_cm_event(ctx, {
        "eventId": "evt-1",
        "manualDiscrepancy": {"severity": "MINOR"},
    }))

    manual = ctx._state["am_state"]["manual_discrepancies"]
    assert len(manual) == 1
    assert manual[0]["discrepancy_id"] == str(uuid_mod.uuid5(
        uuid_mod.NAMESPACE_URL, "manual|dis:1:1:4773|",
    ))
    assert manual[0]["description"] == "manual discrepancy"


def test_manual_discrepancy_episode_survives_reanalysis(install_registry_and_publisher):
    """The episode discrepancy survives a reanalysis with its sources
    intact -- same guarantee as test_manual_discrepancy_survives_reanalysis,
    extended to the new sources list."""
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))

    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="evt-1", recorded_by="operator.atlantia",
        source="operator_report",
    )))

    manual = ctx._state["am_state"]["manual_discrepancies"]
    assert len(manual) == 1
    assert len(manual[0]["sources"]) == 1

    ctx._now_ns += 10 * 1_000_000_000
    asyncio.run(observe(ctx, _silver_event_dict()))

    manual_after = ctx._state["am_state"]["manual_discrepancies"]
    assert len(manual_after) == 1, "Episode discrepancy lost on subsequent reanalysis"
    assert manual_after[0]["sources"] == manual[0]["sources"], (
        "Sources lost on subsequent reanalysis"
    )


def test_decode_cm_event_preserves_manual_discrepancy_episode_fields(
    install_registry_and_publisher,
):
    """The inbound cm-events path is protobuf BINARY
    (`_decode_cm_event`), not a hand-built dict -- tests a-e bypass that
    decode step entirely by calling apply_cm_event with a dict directly.
    If gencode lacks ManualDiscrepancyRaised fields 4-6 (source, component,
    fault_code), protoc still parses the binary payload successfully but
    those fields are silently absent from the decoded dict -- no exception,
    just data loss. This pins that the real wire path carries source,
    component, fault_code and the envelope's recorded_by/event_id through
    `_decode_cm_event`, not just the dict-shortcut path the other tests use."""
    evt = cme.CmEvent()
    evt.event_id = "evt-wire-1"
    evt.recorded_by = "operator.atlantia"
    evt.manual_discrepancy.description = "FCS computer BIT fault"
    evt.manual_discrepancy.severity = "MAJOR"
    evt.manual_discrepancy.source = "operator_report"
    evt.manual_discrepancy.component = "fcs-computer"
    evt.manual_discrepancy.fault_code = "F-1234"

    decoded = _decode_cm_event(evt.SerializeToString())

    assert decoded.get("recordedBy") == "operator.atlantia"
    assert decoded.get("eventId") == "evt-wire-1"
    md = decoded.get("manualDiscrepancy") or {}
    assert md.get("source") == "operator_report"
    assert md.get("component") == "fcs-computer"
    assert md.get("faultCode") == "F-1234"


# ---------------------------------------------------------------------------
# No-fault-code reports keep their component. ADR-0018 §Amendment
# 2026-08-15 (additive-only) and its amendment 2026-10-05: a report with no
# fault code keeps its component; only a report with neither code nor
# component keeps the legacy path.
# ---------------------------------------------------------------------------

def test_manual_discrepancy_no_fault_code_with_component_uses_episode_path(
    install_registry_and_publisher,
):
    """No fault_code but a component -> the episode path, not legacy: one
    discrepancy keyed on (asset, component, ""), component preserved,
    fault_code "", and one source entry for the report."""
    import uuid as uuid_mod

    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))

    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="evt-1", recorded_by="operator.atlantia",
        source="operator_report", component="cooling_fan", fault_code="",
    )))

    manual = ctx._state["am_state"]["manual_discrepancies"]
    assert len(manual) == 1
    entry = manual[0]
    assert entry["component"] == "cooling_fan"
    assert entry["fault_code"] == ""
    expected_id = str(uuid_mod.uuid5(
        uuid_mod.NAMESPACE_URL, "episode|dis:1:1:4773|cooling_fan|",
    ))
    assert entry["discrepancy_id"] == expected_id
    sources = entry["sources"]
    assert len(sources) == 1
    assert sources[0]["source"] == "operator_report"
    assert sources[0]["event_id"] == "evt-1"


def test_manual_discrepancy_no_fault_code_merges_sources_not_duplicates(
    install_registry_and_publisher,
):
    """Two no-code reports on the same component, different event_ids and
    descriptions -> 1 discrepancy, 2 sources, description of the first
    report (merge rules match the coded episode path)."""
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))

    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="evt-1", recorded_by="operator.atlantia",
        source="operator_report", component="cooling_fan", fault_code="",
        description="Cooling fan is making noise",
    )))
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="evt-2", recorded_by="telemetry-ingest",
        source="telemetry_bit", component="cooling_fan", fault_code="",
        description="Cooling fan vibration detected",
    )))

    manual = ctx._state["am_state"]["manual_discrepancies"]
    assert len(manual) == 1
    entry = manual[0]
    assert len(entry["sources"]) == 2
    assert entry["description"] == "Cooling fan is making noise"


def test_manual_discrepancy_no_fault_code_redelivery_is_a_no_op(
    install_registry_and_publisher,
):
    """Redelivery of the same event_id for a no-code report -> still 1
    source, not 2."""
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))

    payload = _episode_cm_event(
        event_id="evt-1", recorded_by="operator.atlantia",
        source="operator_report", component="cooling_fan", fault_code="",
    )
    asyncio.run(apply_cm_event(ctx, dict(payload)))
    asyncio.run(apply_cm_event(ctx, dict(payload)))  # redelivery

    manual = ctx._state["am_state"]["manual_discrepancies"]
    assert len(manual) == 1
    assert len(manual[0]["sources"]) == 1


def test_manual_discrepancy_no_fault_code_different_components_are_separate(
    install_registry_and_publisher,
):
    """No fault_code, different components -> 2 discrepancies; the
    component, not just the asset, keys the episode when there is no fault
    code."""
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))

    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="evt-1", recorded_by="operator.atlantia",
        source="operator_report", component="cooling_fan", fault_code="",
    )))
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="evt-2", recorded_by="operator.atlantia",
        source="operator_report", component="hydraulic_pump", fault_code="",
    )))

    manual = ctx._state["am_state"]["manual_discrepancies"]
    assert len(manual) == 2
    components = {d["component"] for d in manual}
    assert components == {"cooling_fan", "hydraulic_pump"}, (
        "components must be preserved on the episode path, not dropped to "
        "the legacy empty string"
    )


def test_manual_discrepancy_no_fault_code_no_component_keeps_legacy_path(
    install_registry_and_publisher,
):
    """Regression: no fault_code AND no component is the only case that
    still takes the legacy path -- id uuid5("manual|<asset>|<description>"),
    component "", sources []. This may already pass; it pins that the
    legacy path still exists once the no-code+component case is routed
    through the episode path above."""
    import uuid as uuid_mod

    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))

    description = "Visual: hatch hinge cracked"
    asyncio.run(apply_cm_event(ctx, {
        "eventId": "evt-1",
        "recordedBy": "operator.atlantia",
        "manualDiscrepancy": {
            "description": description,
            "severity": "MAJOR",
            "recommendedAction": "Replace hatch assembly",
        },
    }))

    manual = ctx._state["am_state"]["manual_discrepancies"]
    assert len(manual) == 1
    entry = manual[0]
    expected_id = str(uuid_mod.uuid5(
        uuid_mod.NAMESPACE_URL,
        f"manual|dis:1:1:4773|{description}",
    ))
    assert entry["discrepancy_id"] == expected_id
    assert entry["component"] == ""
    assert entry["sources"] == []


def test_manual_discrepancy_coded_and_no_code_same_component_are_separate(
    install_registry_and_publisher,
):
    """A coded report and a no-code report on the same component -> 2
    discrepancies with different ids: fault_code is still part of the
    episode key, so "" and a real code never collide."""
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))

    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="evt-1", recorded_by="operator.atlantia",
        source="operator_report", component="cooling_fan", fault_code="F-9999",
    )))
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="evt-2", recorded_by="operator.atlantia",
        source="operator_report", component="cooling_fan", fault_code="",
    )))

    manual = ctx._state["am_state"]["manual_discrepancies"]
    assert len(manual) == 2
    ids = {d["discrepancy_id"] for d in manual}
    assert len(ids) == 2
    no_code_entry = next(d for d in manual if d["fault_code"] == "")
    assert no_code_entry["component"] == "cooling_fan", (
        "the no-code report must keep its component, not fall back to the "
        "legacy path's empty component"
    )


# ---------------------------------------------------------------------------
# Restoring open faults from the tier store after a Restate state wipe.
# ---------------------------------------------------------------------------

_FAKE_DSN = "postgresql://user:fake@store.invalid:5432/db"


@pytest.fixture(autouse=True)
def no_declaration_by_default(monkeypatch):
    """No test reaches a real store; declaration tests override this."""
    async def none(dsn, asset_id):
        return None

    monkeypatch.setattr(asset_cm, "read_declared_baseline", none, raising=False)


@pytest.fixture(autouse=True)
def no_history_by_default(monkeypatch):
    """No test reaches a real store for parts and mod history either."""
    async def none(dsn, asset_id):
        return None

    monkeypatch.setattr(asset_cm, "read_maintained_history", none, raising=False)


@pytest.fixture
def store_dsn(monkeypatch):
    async def no_open_read(dsn, asset_id, as_of_ns, meters=asset_cm.READABLE_METERS):
        # The fake DSN names no real host. A test that opens an episode with
        # the store on gets a refusal here, which the service records as not
        # read, and never a driver call or a name lookup.
        raise OSError("no store in this test")

    monkeypatch.setattr(asset_cm, "read_open_context", no_open_read)
    monkeypatch.setattr(asset_cm, "read_usage", no_open_read)   # the close read
    asset_cm.set_store_dsn(_FAKE_DSN)
    yield
    asset_cm.set_store_dsn(None)


def _stored_episode(event_id: str = "E", detected_at_ns: int = 111) -> dict:
    return {
        "discrepancy_id": str(uuid.uuid5(
            uuid.NAMESPACE_URL, "episode|dis:1:1:4773|fcs-computer|F-1234",
        )),
        "type": 0,
        "description": "FCS computer BIT fault",
        "severity": 2,
        "recommended_action": "Swap FCS computer",
        "detected_at_ns": detected_at_ns,
        "component": "fcs-computer",
        "fault_code": "F-1234",
        "sources": [{
            "source": "operator_report", "reported_by": "operator.atlantia",
            "event_id": event_id, "reported_at_ns": 111,
            "description": "FCS computer BIT fault",
        }],
    }


def _patch_store(monkeypatch, result):
    calls: list[tuple[str, str]] = []

    async def fake(dsn, asset_id):
        calls.append((dsn, asset_id))
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setattr(asset_cm, "read_manual_discrepancies", fake)
    return calls


def _report(event_id: str) -> dict:
    return _episode_cm_event(
        event_id=event_id, recorded_by="operator.atlantia",
        source="operator_report",
    )


def _emitted_manual(published):
    payloads = [json.loads(v) for t, _, v in published if t == "asset-cm-state"]
    return payloads[-1]["manual_discrepancies"]


def test_restore_after_wipe_same_report_keeps_first_observed(
    install_registry_and_publisher, store_dsn, monkeypatch,
):
    _patch_store(monkeypatch, [_stored_episode("E")])
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    ctx._now_ns = _now_ns("2026-05-12T13:00:00Z")
    asyncio.run(apply_cm_event(ctx, _report("E")))

    for manual in (ctx._state["am_state"]["manual_discrepancies"],
                   _emitted_manual(install_registry_and_publisher)):
        assert len(manual) == 1
        assert manual[0]["detected_at_ns"] == 111
        assert len(manual[0]["sources"]) == 1


def test_restore_after_wipe_new_report_appends_source_keeps_time(
    install_registry_and_publisher, store_dsn, monkeypatch,
):
    _patch_store(monkeypatch, [_stored_episode("E")])
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    ctx._now_ns = _now_ns("2026-05-12T13:00:00Z")
    asyncio.run(apply_cm_event(ctx, _report("E2")))

    manual = ctx._state["am_state"]["manual_discrepancies"]
    assert len(manual) == 1
    assert manual[0]["detected_at_ns"] == 111
    assert len(manual[0]["sources"]) == 2


@pytest.mark.parametrize("stored", [None, []])
def test_reset_no_stored_episode_opens_new_episode(
    install_registry_and_publisher, store_dsn, monkeypatch, stored,
):
    _patch_store(monkeypatch, stored)
    now = _now_ns()
    ctx = StubCtx(key="dis:1:1:4773", now_ns=now)
    asyncio.run(observe(ctx, _silver_event_dict()))
    asyncio.run(apply_cm_event(ctx, _report("E")))

    manual = ctx._state["am_state"]["manual_discrepancies"]
    assert len(manual) == 1
    assert manual[0]["detected_at_ns"] == now


def test_store_error_raises_and_leaves_no_state(
    install_registry_and_publisher, store_dsn, monkeypatch,
):
    _patch_store(monkeypatch, ConnectionError("store down"))
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    with pytest.raises(ConnectionError):
        asyncio.run(observe(ctx, _silver_event_dict()))
    assert "am_state" not in ctx._state


def test_no_dsn_never_calls_the_store(
    install_registry_and_publisher, monkeypatch,
):
    asset_cm.set_store_dsn(None)
    monkeypatch.delenv("PGHOST", raising=False)

    async def sentinel(dsn, asset_id):
        raise AssertionError("store must not be called without a DSN")

    monkeypatch.setattr(asset_cm, "read_manual_discrepancies", sentinel)
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    assert ctx._state["am_state"]["manual_discrepancies"] == []


def test_pghost_only_restores_with_dsn_none(
    install_registry_and_publisher, monkeypatch,
):
    asset_cm.set_store_dsn(None)
    monkeypatch.setenv("PGHOST", "store.invalid")
    calls = _patch_store(monkeypatch, [_stored_episode()])
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    assert calls == [(None, "dis:1:1:4773")]
    assert len(ctx._state["am_state"]["manual_discrepancies"]) == 1


def test_neither_set_is_not_configured(monkeypatch):
    asset_cm.set_store_dsn(None)
    monkeypatch.delenv("PGHOST", raising=False)
    assert asset_cm.store_configured() is False
    monkeypatch.setenv("PGHOST", "store.invalid")
    assert asset_cm.store_configured() is True


def test_store_read_passes_none_dsn_through(monkeypatch):
    from as_maintained import store_read
    seen = []

    async def fake_connect(*args, **kw):
        seen.append((args, kw))
        return _FakeConn(row=None)

    monkeypatch.setattr(store_read.asyncpg, "connect", fake_connect)
    asyncio.run(store_read.read_manual_discrepancies(None, "a1"))
    assert seen[0][0] == (None,)
    assert seen[0][1]["server_settings"] == {"default_transaction_read_only": "on"}


def test_registered_branch_does_not_call_the_store(
    install_registry_and_publisher, store_dsn, monkeypatch,
):
    calls = _patch_store(monkeypatch, [_stored_episode()])
    ctx = StubCtx(key="dis:9:9:9999", now_ns=_now_ns())
    event = _silver_event_dict(asset_id="dis:9:9:9999", platform_variant="UNKNOWN")
    asyncio.run(observe(ctx, event))
    assert calls == []
    assert ctx._state["am_state"]["lifecycle"] == am.LIFECYCLE_REGISTERED


def test_disc_from_restored_drops_unknown_keys_and_coerces_ints():
    x = _stored_episode()
    x["detected_at_ns"] = "111"
    x["not_a_field"] = "dropped"
    x["sources"][0]["reported_at_ns"] = "222"
    x["sources"][0]["not_a_source_field"] = "dropped"
    rec = asset_cm._disc_from_restored(x)
    assert rec.detected_at_ns == 111 and isinstance(rec.detected_at_ns, int)
    assert rec.sources[0].reported_at_ns == 222
    assert not hasattr(rec, "not_a_field")
    assert not hasattr(rec.sources[0], "not_a_source_field")


# store_read.read_manual_discrepancies, against a fake connection.

class _FakeConn:
    def __init__(self, row=None, error=None):
        self.row, self.error, self.closed = row, error, False

    async def fetchrow(self, query, *args):
        if self.error:
            raise self.error
        return self.row

    async def close(self):
        self.closed = True


def _read(monkeypatch, conn):
    from as_maintained import store_read
    seen = {}

    async def fake_connect(dsn, **kw):
        seen.update(kw)
        return conn

    monkeypatch.setattr(store_read.asyncpg, "connect", fake_connect)
    result = asyncio.run(store_read.read_manual_discrepancies(_FAKE_DSN, "a1"))
    return result, seen


def test_store_read_row_absent_is_none(monkeypatch):
    conn = _FakeConn(row=None)
    result, seen = _read(monkeypatch, conn)
    assert result is None
    assert seen["server_settings"] == {"default_transaction_read_only": "on"}
    assert conn.closed


def test_store_read_decodes_jsonb_text(monkeypatch):
    conn = _FakeConn(row={"manual_discrepancies": json.dumps([{"a": 1}])})
    result, _ = _read(monkeypatch, conn)
    assert result == [{"a": 1}]
    assert conn.closed


def test_store_read_sql_null_is_empty_list(monkeypatch):
    conn = _FakeConn(row={"manual_discrepancies": None})
    result, _ = _read(monkeypatch, conn)
    assert result == []


def test_store_read_closes_connection_on_error(monkeypatch):
    conn = _FakeConn(error=RuntimeError("boom"))
    with pytest.raises(RuntimeError):
        _read(monkeypatch, conn)
    assert conn.closed


# ---------------------------------------------------------------------------
# Restoring parts and mod history from the tier store after a state wipe.
# ---------------------------------------------------------------------------

_HIST_BASELINE = "M1A2-SEPv3-Baseline-2024.2"
_HIST_PARTS = [
    {"slot_id": "engine", "ci_id": "AGT-1500-RevD", "installed_at_ns": 1793336552375590912},
    {"slot_id": "transmission", "ci_id": "X-1100-3B", "installed_at_ns": 1793336552375590913},
    {"slot_id": "fcs-computer", "ci_id": "FCS-SEPv3-A", "installed_at_ns": 1793336552375590914},
    {"slot_id": "thermal-imager", "ci_id": "CITV-2A", "installed_at_ns": 1793336552375590915},
]
_HIST_MODS = [
    {"state": am.MOD_STATE_APPLIED, "mod_id": "MWO-2024-117",
     "applied_at_ns": 1793336552139041792, "applied_by_work_order": ""},
    {"state": am.MOD_STATE_APPLIED, "mod_id": "MWO-2023-089",
     "applied_at_ns": 1793336552139041793, "applied_by_work_order": "WO-7"},
]


def _history(baseline_id=_HIST_BASELINE, installed=None, mod_status=None):
    return {
        "baseline_id": baseline_id,
        "installed": [dict(x) for x in (_HIST_PARTS if installed is None else installed)],
        "mod_status": [dict(x) for x in (_HIST_MODS if mod_status is None else mod_status)],
    }


def _patch_history(monkeypatch, result):
    calls: list[tuple[str, str]] = []

    async def fake(dsn, asset_id):
        calls.append((dsn, asset_id))
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setattr(asset_cm, "read_maintained_history", fake)

    async def no_manual(dsn, asset_id):
        return None

    monkeypatch.setattr(asset_cm, "read_manual_discrepancies", no_manual)
    return calls


def _emitted_state(published):
    return [json.loads(v) for t, _, v in published if t == "asset-cm-state"][-1]


def _observe_with_history(monkeypatch, result):
    _patch_history(monkeypatch, result)
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    return ctx._state["am_state"]


def test_history_restored_after_wipe_reaches_state_and_emit(
    install_registry_and_publisher, store_dsn, monkeypatch,
):
    published = install_registry_and_publisher
    state = _observe_with_history(monkeypatch, _history())
    emitted = _emitted_state(published)
    for view in (state, emitted):
        by_slot = {i["slot_id"]: i for i in view["installed"]}
        assert by_slot["engine"]["ci_id"] == "AGT-1500-RevD"
        assert by_slot["engine"]["installed_at_ns"] == 1793336552375590912
        by_mod = {m["mod_id"]: m for m in view["mod_status"]}
        assert by_mod["MWO-2024-117"]["state"] == am.MOD_STATE_APPLIED
        assert by_mod["MWO-2024-117"]["applied_at_ns"] == 1793336552139041792
        assert by_mod["MWO-2023-089"]["applied_by_work_order"] == "WO-7"
    assert emitted["overall_status"] == am.CONFIG_STATUS_IN_COMPLIANCE


def test_without_history_the_same_asset_is_not_in_compliance(
    install_registry_and_publisher, store_dsn, monkeypatch,
):
    published = install_registry_and_publisher
    _observe_with_history(monkeypatch, None)
    assert _emitted_state(published)["overall_status"] != am.CONFIG_STATUS_IN_COMPLIANCE


def test_history_with_other_baseline_is_not_restored(
    install_registry_and_publisher, store_dsn, monkeypatch,
):
    want = _observe_with_history(monkeypatch, None)
    got = _observe_with_history(monkeypatch, _history(baseline_id="Some-Other-Baseline-1.0"))
    assert got["installed"] == want["installed"]
    assert got["mod_status"] == want["mod_status"]
    assert got["overall_status"] != am.CONFIG_STATUS_IN_COMPLIANCE


@pytest.mark.parametrize("result", [None, _history(installed=[], mod_status=[])])
def test_no_row_or_empty_lists_keep_the_defaults(
    install_registry_and_publisher, store_dsn, monkeypatch, result,
):
    want = _observe_with_history(monkeypatch, None)
    got = _observe_with_history(monkeypatch, result)
    assert got["installed"] == want["installed"]
    assert got["mod_status"] == want["mod_status"]


def test_history_store_error_raises_and_leaves_no_state(
    install_registry_and_publisher, store_dsn, monkeypatch,
):
    _patch_history(monkeypatch, RuntimeError("store unreachable"))
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    with pytest.raises(RuntimeError):
        asyncio.run(observe(ctx, _silver_event_dict()))
    assert "am_state" not in ctx._state


def test_history_no_dsn_never_calls_the_store(
    install_registry_and_publisher, monkeypatch,
):
    calls = _patch_history(monkeypatch, _history())
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    assert calls == []
    assert not any(label == "restore-maintained-history" for label, _ in ctx.runs)


def test_history_absent_slot_and_mod_are_appended_unknown_keys_dropped(
    install_registry_and_publisher, store_dsn, monkeypatch,
):
    hist = _history(
        installed=_HIST_PARTS + [
            {"slot_id": "extra-slot", "ci_id": "X-1", "installed_at_ns": "77",
             "not_a_field": "dropped"},
            {"ci_id": "no-slot"},
        ],
        mod_status=_HIST_MODS + [
            {"mod_id": "MWO-EXTRA", "state": "4", "applied_at_ns": "88",
             "not_a_field": "dropped"},
            {"state": 4},
        ],
    )
    got = _observe_with_history(monkeypatch, hist)
    extra = next(i for i in got["installed"] if i["slot_id"] == "extra-slot")
    assert extra == {"slot_id": "extra-slot", "ci_id": "X-1", "installed_at_ns": 77}
    assert not any(i.get("ci_id") == "no-slot" for i in got["installed"])
    mod = next(m for m in got["mod_status"] if m["mod_id"] == "MWO-EXTRA")
    assert mod["state"] == 4 and mod["applied_at_ns"] == 88
    assert "not_a_field" not in mod
    assert len(got["mod_status"]) == 3


def _read_history(monkeypatch, conn):
    from as_maintained import store_read
    seen = {}

    async def fake_connect(dsn, **kw):
        seen.update(kw)
        return conn

    monkeypatch.setattr(store_read.asyncpg, "connect", fake_connect)
    return asyncio.run(store_read.read_maintained_history(_FAKE_DSN, "a1")), seen


def test_read_maintained_history_row_absent_is_none(monkeypatch):
    conn = _FakeConn(row=None)
    result, seen = _read_history(monkeypatch, conn)
    assert result is None
    assert seen["server_settings"] == {"default_transaction_read_only": "on"}
    assert conn.closed


def test_read_maintained_history_decodes_jsonb_text_and_lists(monkeypatch):
    conn = _FakeConn(row={
        "baseline_id": "B-1",
        "installed": json.dumps([{"slot_id": "s"}]),
        "mod_status": [{"mod_id": "m"}],
    })
    result, _ = _read_history(monkeypatch, conn)
    assert result == {
        "baseline_id": "B-1",
        "installed": [{"slot_id": "s"}],
        "mod_status": [{"mod_id": "m"}],
    }
    assert conn.closed


def test_read_maintained_history_non_list_is_empty(monkeypatch):
    conn = _FakeConn(row={"baseline_id": None, "installed": None,
                          "mod_status": json.dumps({"a": 1})})
    result, _ = _read_history(monkeypatch, conn)
    assert result == {"baseline_id": None, "installed": [], "mod_status": []}


def test_read_maintained_history_closes_connection_on_error(monkeypatch):
    conn = _FakeConn(error=RuntimeError("boom"))
    with pytest.raises(RuntimeError):
        _read_history(monkeypatch, conn)
    assert conn.closed


# ---------------------------------------------------------------------------
# Declared baseline on the first-seen path
# ---------------------------------------------------------------------------

_VAR_V, _ID_Y = "M1A2-SEPv3", "M1A2-SEPv3-Baseline-2024.2"
_VAR_W, _ID_X = "UH-60M", "UH-60M-Baseline-2024.1"


def _patch_declared(monkeypatch, result):
    calls: list[tuple[str | None, str]] = []

    async def fake(dsn, asset_id):
        calls.append((dsn, asset_id))
        if isinstance(result, Exception):
            raise result
        return result

    # raising=False: the attribute does not exist before the change
    monkeypatch.setattr(asset_cm, "read_declared_baseline", fake, raising=False)

    async def no_manual(dsn, asset_id):
        return None

    monkeypatch.setattr(asset_cm, "read_manual_discrepancies", no_manual)
    return calls


def _first_seen(variant, key="dis:1:1:4773"):
    ctx = StubCtx(key=key, now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict(asset_id=key, platform_variant=variant)))
    return ctx


def test_declared_baseline_overrides_variant_default(
    install_registry_and_publisher, store_dsn, monkeypatch, caplog,
):
    calls = _patch_declared(monkeypatch, _ID_X)
    with caplog.at_level("INFO", logger=asset_cm.logger.name):
        ctx = _first_seen(_VAR_V)
    rec = ctx._state["am_state"]
    assert rec["baseline_id"] == _ID_X
    assert rec["lifecycle"] == am.LIFECYCLE_ACTIVE
    assert calls == [(_FAKE_DSN, "dis:1:1:4773")]
    assert ("read-declared-baseline", _ID_X) in ctx.runs
    text = caplog.text
    assert (f"initialized against declared baseline {_ID_X} "
            f"(declaration; variant={_VAR_V})") in text
    assert (f"declared baseline {_ID_X} differs from the variant "
            f"'{_VAR_V}' default {_ID_Y}; using the declaration") in text


def test_declared_baseline_rescues_unknown_variant(
    install_registry_and_publisher, store_dsn, monkeypatch,
):
    _patch_declared(monkeypatch, _ID_X)
    ctx = _first_seen("UNKNOWN")
    rec = ctx._state["am_state"]
    assert rec["baseline_id"] == _ID_X
    assert rec["lifecycle"] == am.LIFECYCLE_ACTIVE


def test_declared_baseline_not_loaded_uses_variant_default(
    install_registry_and_publisher, store_dsn, monkeypatch, caplog,
):
    _patch_declared(monkeypatch, "no-such-baseline")
    with caplog.at_level("INFO", logger=asset_cm.logger.name):
        ctx = _first_seen(_VAR_V)
    assert ctx._state["am_state"]["baseline_id"] == _ID_Y
    assert ("declared baseline no-such-baseline is not loaded; "
            "using the variant default") in caplog.text


def test_no_declaration_uses_variant_default(
    install_registry_and_publisher, store_dsn, monkeypatch, caplog,
):
    _patch_declared(monkeypatch, None)
    with caplog.at_level("INFO", logger=asset_cm.logger.name):
        ctx = _first_seen(_VAR_V)
    assert ctx._state["am_state"]["baseline_id"] == _ID_Y
    assert (f"initialized against baseline {_ID_Y} (variant={_VAR_V})"
            in caplog.text)
    assert "declared baseline" not in caplog.text


def test_declared_baseline_not_read_without_store(
    install_registry_and_publisher, monkeypatch,
):
    asset_cm.set_store_dsn(None)
    monkeypatch.delenv("PGHOST", raising=False)
    calls = _patch_declared(monkeypatch, _ID_X)
    ctx = _first_seen(_VAR_V)
    assert calls == []
    assert ctx._state["am_state"]["baseline_id"] == _ID_Y


def test_declared_baseline_store_error_raises_and_leaves_no_state(
    install_registry_and_publisher, store_dsn, monkeypatch,
):
    _patch_declared(monkeypatch, OSError("store down"))
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    with pytest.raises(OSError):
        asyncio.run(observe(ctx, _silver_event_dict()))
    assert "am_state" not in ctx._state


# store_read.read_declared_baseline, against a recording fake connection.

class _RecConn(_FakeConn):
    def __init__(self, row=None, error=None):
        super().__init__(row=row, error=error)
        self.queries: list[tuple[str, tuple]] = []

    async def fetchrow(self, query, *args):
        self.queries.append((query, args))
        return await super().fetchrow(query, *args)


def _read_decl(monkeypatch, conn):
    from as_maintained import store_read

    async def fake_connect(dsn, **kw):
        return conn

    monkeypatch.setattr(store_read.asyncpg, "connect", fake_connect)
    return asyncio.run(store_read.read_declared_baseline(_FAKE_DSN, "a1"))


def test_read_declared_baseline_returns_id_and_keys_on_asset(monkeypatch):
    conn = _RecConn(row={"baseline_id": "X"})
    assert _read_decl(monkeypatch, conn) == "X"
    (query, args), = conn.queries
    assert " ".join(query.split()) == (
        "SELECT baseline_id FROM asset_declaration WHERE asset_id = $1")
    assert args == ("a1",)
    assert conn.closed


@pytest.mark.parametrize("row", [None, {"baseline_id": None}, {"baseline_id": ""}])
def test_read_declared_baseline_absent_or_empty_is_none(monkeypatch, row):
    conn = _RecConn(row=row)
    assert _read_decl(monkeypatch, conn) is None
    assert conn.closed


def test_read_declared_baseline_missing_table_is_none_with_warning(
    monkeypatch, caplog,
):
    import asyncpg
    err = asyncpg.exceptions.UndefinedTableError(
        'relation "asset_declaration" does not exist')
    conn = _RecConn(error=err)
    with caplog.at_level("WARNING"):
        assert _read_decl(monkeypatch, conn) is None
    warnings = [r for r in caplog.records if r.levelname == "WARNING"]
    assert len(warnings) == 1
    assert "asset_declaration table is absent" in warnings[0].getMessage()
    assert conn.closed


def test_read_declared_baseline_other_error_propagates(monkeypatch):
    conn = _RecConn(error=OSError("unreachable"))
    with pytest.raises(OSError):
        _read_decl(monkeypatch, conn)
    assert conn.closed


# ---------------------------------------------------------------------------
# Maintainer resolve: closes an open keyed episode (ManualDiscrepancyResolved).
# ---------------------------------------------------------------------------

def _resolve_cm_event(
    *,
    event_id: str = "res-1",
    recorded_by: str = "maintainer.one",
    component: str = "tr_module",
    fault_code: str = "F-1234",
    key: str = "manualDiscrepancyResolved",
) -> dict:
    return {
        "eventId": event_id,
        "recordedBy": recorded_by,
        key: {
            "component": component,
            "faultCode": fault_code,
            "resolution": "swapped module",
        },
    }


def test_resolve_removes_only_matching_episode(install_registry_and_publisher):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="e1", recorded_by="op", source="operator_report",
        component="tr_module", fault_code="F-1234",
    )))
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="e2", recorded_by="op", source="operator_report",
        component="tr_module", fault_code="F-5678",
    )))
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="e3", recorded_by="op", source="operator_report",
        component="cooling_fan", fault_code="",
    )))
    assert len(ctx._state["am_state"]["manual_discrepancies"]) == 3

    asyncio.run(apply_cm_event(ctx, _resolve_cm_event()))

    manual = ctx._state["am_state"]["manual_discrepancies"]
    assert len(manual) == 2
    assert {(d["component"], d["fault_code"]) for d in manual} == {
        ("tr_module", "F-5678"), ("cooling_fan", ""),
    }


def test_resolve_with_no_open_episode_is_a_no_op(install_registry_and_publisher):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="e1", recorded_by="op", source="operator_report",
        component="tr_module", fault_code="F-5678",
    )))
    asyncio.run(apply_cm_event(ctx, _resolve_cm_event()))
    assert len(ctx._state["am_state"]["manual_discrepancies"]) == 1


def test_raise_resolve_raise_starts_new_episode(install_registry_and_publisher):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="e1", recorded_by="op", source="operator_report",
        component="tr_module",
    )))
    first = ctx._state["am_state"]["manual_discrepancies"][0]

    ctx._now_ns += 60 * 1_000_000_000
    asyncio.run(apply_cm_event(ctx, _resolve_cm_event()))
    assert ctx._state["am_state"]["manual_discrepancies"] == []

    ctx._now_ns += 60 * 1_000_000_000
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="e2", recorded_by="op2", source="operator_report",
        component="tr_module",
    )))
    manual = ctx._state["am_state"]["manual_discrepancies"]
    assert len(manual) == 1
    assert manual[0]["detected_at_ns"] > first["detected_at_ns"]
    assert [s["event_id"] for s in manual[0]["sources"]] == ["e2"]


def test_resolve_with_empty_fault_code_is_ignored(install_registry_and_publisher):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="e1", recorded_by="op", source="operator_report",
        component="cooling_fan", fault_code="",
    )))
    asyncio.run(apply_cm_event(ctx, _resolve_cm_event(
        component="cooling_fan", fault_code="",
    )))
    assert len(ctx._state["am_state"]["manual_discrepancies"]) == 1


def test_resolve_accepts_snake_case_key(install_registry_and_publisher):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="e1", recorded_by="op", source="operator_report",
        component="tr_module",
    )))
    evt = _resolve_cm_event(key="manual_discrepancy_resolved")
    evt["manual_discrepancy_resolved"]["fault_code"] =         evt["manual_discrepancy_resolved"].pop("faultCode")
    asyncio.run(apply_cm_event(ctx, evt))
    assert ctx._state["am_state"]["manual_discrepancies"] == []


# ---------------------------------------------------------------------------
# ADR-0051 slice item 1: closed episodes are kept; the episode freezes its
# baseline and mod list at open.
# ---------------------------------------------------------------------------

def _mod_applied_event(mod_id: str = "MWO-ADR51") -> dict:
    return {"modApplied": {"modId": mod_id}}


def _open_episode(ctx, *, event_id="e1", fault_code="F-1234"):
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id=event_id, recorded_by="op", source="operator_report",
        component="tr_module", fault_code=fault_code,
    )))


def _resolve_with_text(ctx, text="swapped module", by="maintainer.one"):
    ev = _resolve_cm_event(recorded_by=by)
    ev["manualDiscrepancyResolved"]["resolution"] = text
    asyncio.run(apply_cm_event(ctx, ev))


def _copy(x):
    return json.loads(json.dumps(x))


def test_episode_open_freezes_baseline_and_mods_and_merge_leaves_them(
    install_registry_and_publisher,
):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    _open_episode(ctx)
    st = ctx._state["am_state"]
    assert len(st["manual_discrepancies"]) == 1
    did = st["manual_discrepancies"][0]["discrepancy_id"]
    frozen = st["episode_context"][did]
    assert frozen["baseline_id"] == st["baseline_id"] != ""
    assert frozen["mod_compliance"] == st["mod_status"]
    assert frozen["detected_at_ns"] == st["manual_discrepancies"][0]["detected_at_ns"]
    before = _copy(frozen)

    # A mod applied, then a second source merged: neither may touch it.
    asyncio.run(apply_cm_event(ctx, _mod_applied_event()))
    ctx._now_ns += 5 * 1_000_000_000
    _open_episode(ctx, event_id="e2")
    st = ctx._state["am_state"]
    assert len(st["manual_discrepancies"][0]["sources"]) == 2
    assert st["mod_status"] != before["mod_compliance"], "mod did not change"
    assert st["episode_context"][did] == before


def test_resolve_keeps_the_closed_episode(install_registry_and_publisher):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    _open_episode(ctx)
    st = ctx._state["am_state"]
    opened = _copy(st["manual_discrepancies"][0])
    frozen = _copy(st["episode_context"][opened["discrepancy_id"]])

    ctx._now_ns += 60 * 1_000_000_000
    _resolve_with_text(ctx)
    st = ctx._state["am_state"]
    assert st["manual_discrepancies"] == []
    assert opened["discrepancy_id"] not in st["episode_context"]
    assert len(st["closed_episodes"]) == 1
    c = st["closed_episodes"][0]
    assert c["discrepancy_id"] == opened["discrepancy_id"]
    assert c["detected_at_ns"] == opened["detected_at_ns"]
    assert c["sources"] == opened["sources"]
    assert c["cleared_at_ns"] == ctx._now_ns
    assert c["cleared_by"] == "maintainer.one"
    assert c["resolution"] == "swapped module"
    assert c["baseline_id"] == frozen["baseline_id"]
    assert c["mod_compliance"] == frozen["mod_compliance"]


def test_refile_after_close_opens_fresh_episode_same_id(
    install_registry_and_publisher,
):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    _open_episode(ctx, event_id="e1")
    first = _copy(ctx._state["am_state"]["manual_discrepancies"][0])
    ctx._now_ns += 60 * 1_000_000_000
    _resolve_with_text(ctx)
    closed_once = _copy(ctx._state["am_state"]["closed_episodes"])

    asyncio.run(apply_cm_event(ctx, _mod_applied_event()))
    ctx._now_ns += 60 * 1_000_000_000
    _open_episode(ctx, event_id="e2")
    st = ctx._state["am_state"]
    assert len(st["manual_discrepancies"]) == 1
    again = st["manual_discrepancies"][0]
    assert again["discrepancy_id"] == first["discrepancy_id"]
    assert again["detected_at_ns"] > first["detected_at_ns"]
    assert [s["event_id"] for s in again["sources"]] == ["e2"]
    # fresh context reflects the mod applied between close and refile
    ctxt = st["episode_context"][again["discrepancy_id"]]
    assert ctxt["mod_compliance"] == st["mod_status"]
    assert ctxt["mod_compliance"] != closed_once[0]["mod_compliance"]
    assert ctxt["detected_at_ns"] == again["detected_at_ns"]
    assert st["closed_episodes"] == closed_once


def test_resolve_with_nothing_open_keeps_no_closed_entry(
    install_registry_and_publisher,
):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    before = _copy(ctx._state["am_state"])
    _resolve_with_text(ctx)
    after = ctx._state["am_state"]
    assert after["closed_episodes"] == []
    assert after == before


def test_resolve_without_context_entry_closes_with_empty_context(
    install_registry_and_publisher, caplog,
):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    _open_episode(ctx)
    ctx._state["am_state"]["episode_context"] = {}   # as if opened pre-feature
    with caplog.at_level("INFO"):
        _resolve_with_text(ctx)
    c = ctx._state["am_state"]["closed_episodes"][0]
    assert c["baseline_id"] == "" and c["mod_compliance"] == []
    assert "episode_context_missing" in caplog.text


def test_closed_episodes_and_context_round_trip(install_registry_and_publisher):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    _open_episode(ctx, event_id="e1")
    _open_episode(ctx, event_id="e2")      # two sources, nested lists
    ctx._now_ns += 60 * 1_000_000_000
    _resolve_with_text(ctx)
    _open_episode(ctx, event_id="e3", fault_code="F-9")   # open + context

    r = asset_cm._dict_to_record(ctx._state["am_state"])
    assert r.closed_episodes and r.episode_context
    assert isinstance(r.closed_episodes[0].sources[0],
                      asset_cm.DiscrepancySourceRecord)
    assert asset_cm._dict_to_record(asset_cm._record_to_dict(r)) == r

    # A second event after the round trip still sees them.
    ctx._now_ns += 10 * 1_000_000_000
    asyncio.run(observe(ctx, _silver_event_dict()))
    st = ctx._state["am_state"]
    assert len(st["closed_episodes"]) == 1
    assert len(st["episode_context"]) == 1

    # Durable state written before these fields existed decodes to defaults.
    old = {k: v for k, v in st.items()
           if k not in ("closed_episodes", "episode_context")}
    old_r = asset_cm._dict_to_record(old)
    assert old_r.closed_episodes == [] and old_r.episode_context == {}


def test_reanalysis_carries_closed_episodes_and_context(
    install_registry_and_publisher,
):
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    _open_episode(ctx, event_id="e1")
    ctx._now_ns += 60 * 1_000_000_000
    _resolve_with_text(ctx)
    _open_episode(ctx, event_id="e2", fault_code="F-9")
    before = _copy(ctx._state["am_state"])
    assert before["closed_episodes"] and before["episode_context"]

    rec = asset_cm._dict_to_record(before)
    out = asset_cm._reanalyze(rec, now_ns=ctx._now_ns + 1)
    assert out.closed_episodes == rec.closed_episodes != []
    assert out.episode_context == rec.episode_context != {}
    # both early-return branches
    nobase = asset_cm._dict_to_record(before)
    nobase.baseline_id = ""
    o2 = asset_cm._reanalyze(nobase, now_ns=ctx._now_ns + 1)
    assert o2.closed_episodes and o2.episode_context
    gone = asset_cm._dict_to_record(before)
    gone.baseline_id = "no-such-baseline"
    o3 = asset_cm._reanalyze(gone, now_ns=ctx._now_ns + 1)
    assert o3.closed_episodes and o3.episode_context


def test_asset_cm_state_payload_does_not_carry_the_new_fields(
    install_registry_and_publisher,
):
    published = install_registry_and_publisher
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    _open_episode(ctx)
    ctx._now_ns += 60 * 1_000_000_000
    _resolve_with_text(ctx)
    _open_episode(ctx, event_id="e2", fault_code="F-9")
    assert ctx._state["am_state"]["closed_episodes"]

    states = [json.loads(v) for t, _k, v in published if t == "asset-cm-state"]
    assert states
    expected = {
        "asset_id", "baseline_id", "as_of_ns", "installed", "mod_status",
        "discrepancies", "overall_status", "lifecycle",
        "last_alerted_status", "manual_discrepancies",
        "edge_id", "region_id", "originator_nation", "releasable_to",
    }
    for payload in states:
        assert set(payload) == expected


# ---------------------------------------------------------------------------
# CM state is written on CM change only; detection times are never re-stamped
# ---------------------------------------------------------------------------

def _cm_publishes(published):
    return [json.loads(v) for t, _k, v in published if t == "asset-cm-state"]


def _analyzer_times(discs):
    # discrepancy_id is shared by every unverified-slot finding on an asset;
    # the advisory inputs (which name the slot) tell them apart.
    return {
        (d["discrepancy_id"], tuple(d["advisory_provenance"]["inputs"])): (
            d["detected_at_ns"], d["advisory_provenance"]["generated_at_ns"],
        )
        for d in discs
    }


def test_reobserve_keeps_detection_times(install_registry_and_publisher):
    published = install_registry_and_publisher
    t1 = _now_ns()
    ctx = StubCtx(key="dis:1:1:4773", now_ns=t1)
    asyncio.run(observe(ctx, _silver_event_dict()))
    first = _analyzer_times(ctx._state["am_state"]["discrepancies"])
    assert first, "baseline must yield at least one analyzer discrepancy"
    assert all(v == (t1, t1) for v in first.values())

    ctx._now_ns = t2 = t1 + 10 * 1_000_000_000
    asyncio.run(observe(ctx, _silver_event_dict()))
    assert _analyzer_times(ctx._state["am_state"]["discrepancies"]) == first
    last = _cm_publishes(published)[-1]
    assert _analyzer_times(last["discrepancies"]) == first

    ctx._now_ns = t1 + 20 * 1_000_000_000
    asyncio.run(recheck_compliance(ctx, {}))
    assert _analyzer_times(ctx._state["am_state"]["discrepancies"]) == first
    assert _analyzer_times(_cm_publishes(published)[-1]["discrepancies"]) == first
    assert t2 > t1


def test_two_identical_observes_publish_once(install_registry_and_publisher):
    published = install_registry_and_publisher
    t1 = _now_ns()
    ctx = StubCtx(key="dis:1:1:4773", now_ns=t1)
    sets = []
    real_set = ctx.set
    ctx.set = lambda n, v: (sets.append(n), real_set(n, v))[1]
    asyncio.run(observe(ctx, _silver_event_dict()))
    ctx._now_ns = t2 = t1 + 10 * 1_000_000_000
    asyncio.run(observe(ctx, _silver_event_dict()))
    assert len(_cm_publishes(published)) == 1
    assert sets.count("am_state") == 2
    assert ctx._state["am_state"]["last_observed_at_ns"] == t2


def test_real_change_publishes_again(install_registry_and_publisher):
    published = install_registry_and_publisher
    t1 = _now_ns()
    ctx = StubCtx(key="dis:1:1:4773", now_ns=t1)
    asyncio.run(observe(ctx, _silver_event_dict()))
    n = len(_cm_publishes(published))

    ctx._now_ns += 1_000_000_000
    asyncio.run(apply_cm_event(ctx, {
        "eventId": "t-mod",
        "assetId": "dis:1:1:4773",
        "modApplied": {"modId": "MWO-2024-117",
                       "appliedAt": "2026-05-12T11:00:00Z"},
    }))
    assert len(_cm_publishes(published)) == n + 1
    n += 1

    ctx._now_ns += 1_000_000_000
    asyncio.run(apply_cm_event(ctx, {
        "manualDiscrepancy": {
            "description": "Visual: hatch hinge cracked",
            "severity": "MAJOR",
            "recommendedAction": "Replace hatch assembly",
        },
    }))
    assert len(_cm_publishes(published)) == n + 1
    n += 1

    # ACTIVE -> STALE publishes, STALE -> ACTIVE publishes.
    ctx._now_ns += (asset_cm.STALENESS_WINDOW_S + 60) * 1_000_000_000
    asyncio.run(recheck_compliance(ctx, {}))
    assert len(_cm_publishes(published)) == n + 1
    n += 1
    ctx._now_ns += 60 * 1_000_000_000
    asyncio.run(observe(ctx, _silver_event_dict()))
    assert len(_cm_publishes(published)) == n + 1
    assert _cm_publishes(published)[-1]["lifecycle"] == am.LIFECYCLE_ACTIVE


def test_changed_advisory_restamps_only_generated_at(
    install_registry_and_publisher, monkeypatch,
):
    t1 = _now_ns()
    ctx = StubCtx(key="dis:1:1:4773", now_ns=t1)
    asyncio.run(observe(ctx, _silver_event_dict()))
    first = _analyzer_times(ctx._state["am_state"]["discrepancies"])

    real = asset_cm.compute_discrepancies

    def changed(*a, **kw):
        out = real(*a, **kw)
        for d in out:
            d.recommended_action += " (revised)"
        return out

    monkeypatch.setattr(asset_cm, "compute_discrepancies", changed)
    ctx._now_ns = t2 = t1 + 10 * 1_000_000_000
    asyncio.run(observe(ctx, _silver_event_dict()))
    second = _analyzer_times(ctx._state["am_state"]["discrepancies"])
    assert set(second) == set(first)
    for did, (detected, generated) in second.items():
        assert detected == first[did][0] == t1
        assert generated == t2


def test_returning_finding_gets_a_new_detection_time(
    install_registry_and_publisher, monkeypatch,
):
    t1 = _now_ns()
    ctx = StubCtx(key="dis:1:1:4773", now_ns=t1)
    asyncio.run(observe(ctx, _silver_event_dict()))
    first = _analyzer_times(ctx._state["am_state"]["discrepancies"])
    assert first

    real = asset_cm.compute_discrepancies
    monkeypatch.setattr(asset_cm, "compute_discrepancies",
                        lambda *a, **kw: [])
    ctx._now_ns = t2 = t1 + 10 * 1_000_000_000
    asyncio.run(observe(ctx, _silver_event_dict()))
    assert ctx._state["am_state"]["discrepancies"] == []

    monkeypatch.setattr(asset_cm, "compute_discrepancies", real)
    ctx._now_ns = t3 = t2 + 10 * 1_000_000_000
    asyncio.run(observe(ctx, _silver_event_dict()))
    back = _analyzer_times(ctx._state["am_state"]["discrepancies"])
    assert set(back) == set(first)
    assert all(v == (t3, t3) for v in back.values())


def test_observation_clock_is_not_on_the_wire(install_registry_and_publisher):
    published = install_registry_and_publisher
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    payloads = _cm_publishes(published)
    assert payloads
    assert all("last_observed_at_ns" not in p for p in payloads)
    assert "last_observed_at_ns" in ctx._state["am_state"]


# store_read.read_open_context, against a fake connection.

class _OpenCtxConn:
    """Answers the six statements by text; records what was issued."""

    def __init__(self, rows=None, error_on=None, slow_on=None,
                 close_error=None):
        from as_maintained import store_read as sr
        self.sr = sr
        self.rows = rows or {}
        self.error_on = error_on
        self.slow_on = slow_on
        self.close_error = close_error
        self.close_timeout = None
        self.terminated = False
        self.issued: list[tuple] = []
        self.tx_kwargs = None
        self.in_tx = False
        self.closed = False

    def transaction(self, **kw):
        conn = self
        conn.tx_kwargs = kw

        class _Tx:
            async def __aenter__(self_inner):
                conn.in_tx = True

            async def __aexit__(self_inner, *exc):
                conn.in_tx = False
                return False
        return _Tx()

    def _answer(self, query, args):
        assert self.in_tx
        self.issued.append((query, args))
        if self.error_on == query:
            raise RuntimeError("boom")
        return self.rows.get(query)

    async def _slow(self, query):
        if self.slow_on == query:
            await asyncio.sleep(30)

    async def fetchrow(self, query, *args):
        await self._slow(query)
        return self._answer(query, args)

    async def fetchval(self, query, *args):
        await self._slow(query)
        return self._answer(query, args)

    async def fetch(self, query, *args):
        await self._slow(query)
        return self._answer(query, args) or []

    async def close(self, timeout=None):
        self.close_timeout = timeout
        if self.close_error is not None:
            raise self.close_error
        self.closed = True

    def terminate(self):
        self.terminated = True


_UTC = timezone.utc
_WIN_ROW = {
    "fluid_trends": '{"h": 1}', "consumable_trends": b"{}",
    "component_wear_trends": None, "window_duration_seconds": 300,
    "computed_at": datetime(2023, 11, 14, 22, 14, 30, 500, tzinfo=_UTC),
    "originator_nation": "ATL", "releasable_to": ["B", "A", "B"],
}
_LAT_ROW = {
    "posture_status": "emplaced", "posture_since": None, "power_state": "on",
    "health_state": "ok", "last_sample_at": datetime(2023, 1, 2, tzinfo=_UTC),
    "originator_nation": None, "releasable_to": None,
}


def _open_ctx_rows(**over):
    from as_maintained import store_read as sr
    rows = {sr.SQL_WINDOWS: _WIN_ROW, sr.SQL_LATEST: _LAT_ROW,
            sr.SQL_ROUNDS: 12, sr.SQL_MOVES: 3,
            sr.SQL_ROUNDS_LABELS: [], sr.SQL_MOVES_LABELS: []}
    rows.update(over)
    return rows


def _read_open(monkeypatch, conn, as_of_ns=1_700_000_100_123_456_789):
    from as_maintained import store_read
    seen = {}

    async def fake_connect(dsn, **kw):
        seen.update(kw)
        return conn

    monkeypatch.setattr(store_read.asyncpg, "connect", fake_connect)
    return asyncio.run(
        store_read.read_open_context(_FAKE_DSN, "a1", as_of_ns)), seen


def _lbl_row(nation, releasable):
    return {"originator_nation": nation, "releasable_to": releasable}


def test_open_context_statements_transaction_and_decoding(monkeypatch):
    from as_maintained import store_read as sr
    conn = _OpenCtxConn(_open_ctx_rows())
    result, seen = _read_open(monkeypatch, conn)
    assert seen["timeout"] == 5 and seen["command_timeout"] == 5
    assert seen["server_settings"] == {"default_transaction_read_only": "on"}
    assert conn.tx_kwargs == {"isolation": "repeatable_read", "readonly": True}
    assert conn.closed
    as_of = datetime(2023, 11, 14, 22, 15, 0, 123456, tzinfo=_UTC)
    assert [q for q, _ in conn.issued][:2] == [sr.SQL_WINDOWS, sr.SQL_LATEST]
    assert sorted(q for q, _ in conn.issued) == sorted([
        sr.SQL_WINDOWS, sr.SQL_LATEST, sr.SQL_ROUNDS, sr.SQL_ROUNDS_LABELS,
        sr.SQL_MOVES, sr.SQL_MOVES_LABELS])
    for q, args in conn.issued:
        assert args == (("a1",) if q in (sr.SQL_WINDOWS, sr.SQL_LATEST)
                        else ("a1", as_of))
    assert result["windows"] == {
        "status": "copied",
        "source_label": {"originator_nation": "ATL", "releasable_to": ["A", "B"]},
        "values": {"computed_at": "2023-11-14T22:14:30.000500+00:00",
                   "window_duration_seconds": 300, "fluid_trends": {"h": 1},
                   "consumable_trends": {}, "component_wear_trends": None}}
    assert result["latest"]["values"] == {
        "last_sample_at": "2023-01-02T00:00:00.000000+00:00",
        "posture_status": "emplaced", "posture_since": None,
        "power_state": "on", "health_state": "ok"}
    # NULL label columns stay null: never the empty list.
    assert result["latest"]["source_label"] == {
        "originator_nation": None, "releasable_to": None}
    assert result["meters"]["count:rounds"] == {
        "status": "read", "value": 12, "source_labels": [], "more_labels": False}


def test_open_context_no_row(monkeypatch):
    from as_maintained import store_read as sr
    conn = _OpenCtxConn(_open_ctx_rows(**{sr.SQL_WINDOWS: None, sr.SQL_LATEST: None}))
    result, _ = _read_open(monkeypatch, conn)
    assert result["windows"] == {"status": "no_row"}
    assert result["latest"] == {"status": "no_row"}


def test_open_context_too_large(monkeypatch):
    from as_maintained import store_read as sr
    big = dict(_WIN_ROW, fluid_trends=json.dumps({"x": "y" * sr.MAX_COPIED_PART_CHARS}))
    conn = _OpenCtxConn(_open_ctx_rows(**{sr.SQL_WINDOWS: big}))
    result, _ = _read_open(monkeypatch, conn)
    # The label is kept beside the reason: it is compared on the way out,
    # before the size is told. No value of the row is kept.
    assert result["windows"] == {
        "status": "not_read", "reason": "too_large",
        "source_label": {"originator_nation": "ATL", "releasable_to": ["A", "B"]}}
    assert result["latest"]["status"] == "copied"


def test_open_context_label_rows(monkeypatch):
    from as_maintained import store_read as sr
    nine = [_lbl_row("N%d" % i, []) for i in range(9)]
    five = [_lbl_row("N%d" % i, ["Z"]) for i in range(5)]
    collapse = [_lbl_row("ATL", ["B", "A"]), _lbl_row("ATL", ["A", "B"])]
    conn = _OpenCtxConn(_open_ctx_rows(**{
        sr.SQL_ROUNDS_LABELS: nine, sr.SQL_MOVES_LABELS: five}))
    result, _ = _read_open(monkeypatch, conn)
    assert result["meters"]["count:rounds"]["more_labels"] is True
    assert len(result["meters"]["count:rounds"]["source_labels"]) == 4
    moves = result["meters"]["count:moves"]
    assert moves["more_labels"] is True
    assert [l["originator_nation"] for l in moves["source_labels"]] == [
        "N0", "N1", "N2", "N3"]
    conn = _OpenCtxConn(_open_ctx_rows(**{sr.SQL_ROUNDS_LABELS: collapse}))
    result, _ = _read_open(monkeypatch, conn)
    assert result["meters"]["count:rounds"]["source_labels"] == [
        {"originator_nation": "ATL", "releasable_to": ["A", "B"]}]
    assert result["meters"]["count:rounds"]["more_labels"] is False


def test_open_context_null_release_list_is_not_the_empty_list(monkeypatch):
    from as_maintained import store_read as sr
    rows = [_lbl_row("ATL", None), _lbl_row("ATL", []), _lbl_row("ATL", [None]),
            _lbl_row(None, None), _lbl_row("ATL", ["B", "A"])]
    conn = _OpenCtxConn(_open_ctx_rows(**{
        sr.SQL_WINDOWS: dict(_WIN_ROW, releasable_to=None),
        sr.SQL_LATEST: dict(_LAT_ROW, originator_nation="ATL", releasable_to=[]),
        sr.SQL_ROUNDS_LABELS: rows}))
    result, _ = _read_open(monkeypatch, conn)
    assert result["windows"]["source_label"] == {
        "originator_nation": "ATL", "releasable_to": None}
    assert result["latest"]["source_label"] == {
        "originator_nation": "ATL", "releasable_to": []}
    # A declared empty list and an undeclared one stay two labels; the
    # undeclared rows (NULL, or an array holding NULL) are one.
    assert result["meters"]["count:rounds"]["source_labels"] == [
        {"originator_nation": None, "releasable_to": None},
        {"originator_nation": "ATL", "releasable_to": []},
        {"originator_nation": "ATL", "releasable_to": ["A", "B"]},
        {"originator_nation": "ATL", "releasable_to": None}]
    assert result["meters"]["count:rounds"]["more_labels"] is False


def test_open_context_whole_read_is_bounded(monkeypatch):
    from as_maintained import store_read as sr
    assert sr.OPEN_CONTEXT_BUDGET_SECONDS == 10
    monkeypatch.setattr(sr, "OPEN_CONTEXT_BUDGET_SECONDS", 0.05)
    for q in (sr.SQL_WINDOWS, sr.SQL_MOVES_LABELS):
        conn = _OpenCtxConn(_open_ctx_rows(), slow_on=q)
        started = time.monotonic()
        with pytest.raises(asyncio.TimeoutError):
            _read_open(monkeypatch, conn)
        assert time.monotonic() - started < 5
        assert conn.closed and conn.close_timeout == 2


def test_open_context_close_that_fails_drops_the_connection(monkeypatch):
    conn = _OpenCtxConn(_open_ctx_rows(), close_error=RuntimeError("stuck"))
    result, _ = _read_open(monkeypatch, conn)
    assert result["windows"]["status"] == "copied"
    assert conn.terminated and conn.close_timeout == 2


def test_open_context_error_from_any_statement_propagates_and_closes(monkeypatch):
    from as_maintained import store_read as sr
    for q in (sr.SQL_WINDOWS, sr.SQL_LATEST, sr.SQL_ROUNDS, sr.SQL_ROUNDS_LABELS,
              sr.SQL_MOVES, sr.SQL_MOVES_LABELS):
        conn = _OpenCtxConn(_open_ctx_rows(), error_on=q)
        with pytest.raises(RuntimeError):
            _read_open(monkeypatch, conn)
        assert conn.closed


def test_open_context_bad_json_propagates(monkeypatch):
    from as_maintained import store_read as sr
    conn = _OpenCtxConn(_open_ctx_rows(
        **{sr.SQL_WINDOWS: dict(_WIN_ROW, fluid_trends="{nope")}))
    with pytest.raises(ValueError):
        _read_open(monkeypatch, conn)
    assert conn.closed


# ---------------------------------------------------------------------------
# ADR-0051 section 3: usage read as an episode closes.
# ---------------------------------------------------------------------------

_CLOSE_DSN = "postgresql://u:p@store.invalid/db"
_CLOSE_LBL = {"originator_nation": "ATL", "releasable_to": ["BDR"]}
_CLOSE_RESULT = {"meters": {
    "count:rounds": {"status": "read", "value": 52,
                     "source_labels": [dict(_CLOSE_LBL)], "more_labels": False},
    "count:moves": {"status": "read", "value": 5,
                    "source_labels": [dict(_CLOSE_LBL)], "more_labels": False}}}


@pytest.fixture
def close_store(monkeypatch):
    monkeypatch.delenv("PGHOST", raising=False)
    calls: list[tuple] = []
    box = {"error": None}

    async def fake_usage(dsn, asset_id, as_of_ns, meters=asset_cm.READABLE_METERS):
        calls.append((dsn, asset_id, as_of_ns))
        if box["error"] is not None:
            raise box["error"]
        return json.loads(json.dumps(_CLOSE_RESULT))

    async def fake_open(dsn, asset_id, as_of_ns, meters=asset_cm.READABLE_METERS):
        nr = {"status": "not_read", "reason": "store_error"}
        return {"windows": dict(nr), "latest": dict(nr),
                "meters": {"count:rounds": dict(nr), "count:moves": dict(nr)}}

    monkeypatch.setattr(asset_cm, "read_usage", fake_usage)
    monkeypatch.setattr(asset_cm, "read_open_context", fake_open)
    yield calls, box
    asset_cm.set_store_dsn(None)


def _close_ctx(store_on=True):
    asset_cm.set_store_dsn(None)    # observe reads the store when one is set
    ctx = StubCtx(key="asset-c-1", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict(asset_id="asset-c-1")))
    ctx._state["am_state"].update(
        originator_nation="ATL", releasable_to=["BDR"],
        edge_id="edge-a", region_id="region-a")
    if store_on:
        asset_cm.set_store_dsn(_CLOSE_DSN)
    return ctx


def _open_ep(ctx):
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="e1", recorded_by="op", source="operator_report",
        component="tr_module", fault_code="F-1234")))


def _resolve(ctx, **extra):
    ev = _resolve_cm_event()
    ev.update(extra)
    asyncio.run(apply_cm_event(ctx, ev))


def _episodes(published):
    return [p for p in published if p[0] == "failure-episodes"]


def test_resolve_reads_usage_at_close_once(
        close_store, install_registry_and_publisher):
    calls, _ = close_store
    ctx = _close_ctx()
    _open_ep(ctx)
    ctx._now_ns += 60 * 10**9
    _resolve(ctx)
    assert calls == [(_CLOSE_DSN, "asset-c-1", ctx._now_ns)]
    (closed,) = ctx._state["am_state"]["closed_episodes"]
    assert closed["usage_at_close"] == {
        "read_at_ns": ctx._now_ns, "as_of_ns": closed["cleared_at_ns"],
        "meters": _CLOSE_RESULT["meters"]}
    assert closed["cleared_at_ns"] == ctx._now_ns
    assert any(l == "read-usage-at-close" for l, _ in ctx.runs)
    (rec,) = _episodes(install_registry_and_publisher)
    assert json.loads(rec[2])["usage_at_close"]["meters"]["count:rounds"] == {
        "status": "read", "value": 52}


def test_resolve_with_recorded_at_reads_as_of_that_time(close_store):
    calls, _ = close_store
    ctx = _close_ctx()
    _open_ep(ctx)
    ctx._now_ns += 60 * 10**9
    _resolve(ctx, recordedAt="2023-11-14T22:15:00Z")
    as_of = 1_700_000_100_000_000_000
    assert as_of != ctx._now_ns
    assert calls == [(_CLOSE_DSN, "asset-c-1", as_of)]
    (closed,) = ctx._state["am_state"]["closed_episodes"]
    assert closed["usage_at_close"]["as_of_ns"] == as_of
    assert closed["usage_at_close"]["read_at_ns"] == ctx._now_ns


def test_close_recorded_before_the_open_is_read_as_of_the_recorded_time(
        close_store, install_registry_and_publisher):
    # A close event may carry a recorded time earlier than the episode's
    # open. Nothing compares the two times: the meters are read as of the
    # recorded time, and the record goes out with a close reading that is as
    # of a time before its open reading.
    calls, _ = close_store
    ctx = _close_ctx()
    _open_ep(ctx)
    opened_ns = ctx._now_ns
    ctx._now_ns += 60 * 10**9
    _resolve(ctx, recordedAt="2023-11-14T22:15:00Z")
    as_of = 1_700_000_100_000_000_000
    assert as_of < opened_ns
    assert calls == [(_CLOSE_DSN, "asset-c-1", as_of)]
    (closed,) = ctx._state["am_state"]["closed_episodes"]
    assert closed["detected_at_ns"] == opened_ns
    assert closed["cleared_at_ns"] == as_of
    assert closed["usage_at_open"]["as_of_ns"] == opened_ns
    assert closed["usage_at_close"]["as_of_ns"] == as_of
    assert closed["usage_at_close"]["meters"] == _CLOSE_RESULT["meters"]
    (rec,) = _episodes(install_registry_and_publisher)
    wire = json.loads(rec[2])
    assert wire["usage_at_open"]["as_of_ns"] == opened_ns
    assert wire["usage_at_close"]["as_of_ns"] == as_of
    assert wire["usage_at_close"]["meters"]["count:rounds"] == {
        "status": "read", "value": 52}


def test_no_store_never_reads_usage_at_close(
        close_store, install_registry_and_publisher):
    calls, _ = close_store
    ctx = _close_ctx(store_on=False)
    asset_cm.set_store_dsn(None)
    _open_ep(ctx)
    _resolve(ctx)
    assert calls == []
    (closed,) = ctx._state["am_state"]["closed_episodes"]
    assert closed["usage_at_close"] is None
    (rec,) = _episodes(install_registry_and_publisher)
    assert b"usage_at_close" not in rec[2]


def test_failed_usage_read_closes_anyway_and_logs_class_only(
        close_store, install_registry_and_publisher, caplog):
    calls, box = close_store
    box["error"] = RuntimeError("password=hunter2 host=db.internal")
    ctx = _close_ctx()
    _open_ep(ctx)
    with caplog.at_level("WARNING"):
        _resolve(ctx)
    nr = {"status": "not_read", "reason": "store_error"}
    (closed,) = ctx._state["am_state"]["closed_episodes"]
    assert closed["usage_at_close"]["meters"] == {
        "count:rounds": nr, "count:moves": nr}
    assert ctx._state["am_state"]["manual_discrepancies"] == []
    (rec,) = _episodes(install_registry_and_publisher)
    assert json.loads(rec[2])["usage_at_close"]["meters"]["count:moves"] == nr
    assert "episode_usage_close_read_failed" in caplog.text
    assert "RuntimeError" in caplog.text
    assert "hunter2" not in caplog.text and "db.internal" not in caplog.text
    assert len(calls) == 1


def test_resolve_without_context_entry_still_reads_usage_at_close(close_store):
    calls, _ = close_store
    ctx = _close_ctx()
    _open_ep(ctx)
    ctx._state["am_state"]["episode_context"] = {}
    ctx._now_ns += 60 * 10**9
    _resolve(ctx)
    assert len(calls) == 1
    (closed,) = ctx._state["am_state"]["closed_episodes"]
    assert closed["usage_at_open"] is None
    assert closed["usage_at_close"]["meters"] == _CLOSE_RESULT["meters"]


def test_resolve_with_no_open_episode_reads_no_usage(close_store):
    calls, _ = close_store
    ctx = _close_ctx()
    _resolve(ctx)
    assert calls == []
    assert ctx._state["am_state"]["closed_episodes"] == []


def test_usage_at_close_round_trips_and_old_state_decodes_none():
    usage = {"read_at_ns": 5, "as_of_ns": 4, "meters": _CLOSE_RESULT["meters"]}
    closed = asset_cm._closed_from_dict(
        {"discrepancy_id": "d", "usage_at_close": usage})
    assert closed.usage_at_close == usage
    assert dataclasses.asdict(closed)["usage_at_close"] == usage
    old = {k: v for k, v in dataclasses.asdict(closed).items()
           if k != "usage_at_close"}
    assert asset_cm._closed_from_dict(old).usage_at_close is None


def _read_usage_with(monkeypatch, conn, as_of_ns=1_700_000_100_123_456_789):
    from as_maintained import store_read
    seen = {}

    async def fake_connect(dsn, **kw):
        seen.update(kw)
        return conn

    monkeypatch.setattr(store_read.asyncpg, "connect", fake_connect)
    return asyncio.run(
        store_read.read_usage(_FAKE_DSN, "a1", as_of_ns)), seen


def test_read_usage_statements_transaction_and_close(monkeypatch):
    from as_maintained import store_read as sr
    conn = _OpenCtxConn(_open_ctx_rows())
    result, seen = _read_usage_with(monkeypatch, conn)
    assert seen["timeout"] == 5 and seen["command_timeout"] == 5
    assert seen["server_settings"] == {"default_transaction_read_only": "on"}
    assert conn.tx_kwargs == {"isolation": "repeatable_read", "readonly": True}
    as_of = datetime(2023, 11, 14, 22, 15, 0, 123456, tzinfo=_UTC)
    assert conn.issued == [
        (sr.SQL_ROUNDS, ("a1", as_of)), (sr.SQL_ROUNDS_LABELS, ("a1", as_of)),
        (sr.SQL_MOVES, ("a1", as_of)), (sr.SQL_MOVES_LABELS, ("a1", as_of))]
    assert result == {"meters": {
        "count:rounds": {"status": "read", "value": 12,
                         "source_labels": [], "more_labels": False},
        "count:moves": {"status": "read", "value": 3,
                        "source_labels": [], "more_labels": False}}}
    assert conn.closed and conn.close_timeout == 2


def test_read_usage_closes_on_error_and_drops_a_stuck_close(monkeypatch):
    from as_maintained import store_read as sr
    for q in (sr.SQL_ROUNDS, sr.SQL_ROUNDS_LABELS,
              sr.SQL_MOVES, sr.SQL_MOVES_LABELS):
        conn = _OpenCtxConn(_open_ctx_rows(), error_on=q)
        with pytest.raises(RuntimeError):
            _read_usage_with(monkeypatch, conn)
        assert conn.closed
    conn = _OpenCtxConn(_open_ctx_rows(), close_error=RuntimeError("stuck"))
    _read_usage_with(monkeypatch, conn)
    assert conn.terminated and conn.close_timeout == 2


def test_read_usage_whole_read_is_bounded(monkeypatch):
    from as_maintained import store_read as sr
    monkeypatch.setattr(sr, "OPEN_CONTEXT_BUDGET_SECONDS", 0.05)
    for q in (sr.SQL_ROUNDS, sr.SQL_MOVES_LABELS):
        conn = _OpenCtxConn(_open_ctx_rows(), slow_on=q)
        started = time.monotonic()
        with pytest.raises(asyncio.TimeoutError):
            _read_usage_with(monkeypatch, conn)
        assert time.monotonic() - started < 5
        assert conn.closed and conn.close_timeout == 2


def test_usage_close_counter_moves_once_per_meter(close_store):
    from metrics import cm_episode_usage_close_read_total as ctr
    calls, box = close_store

    def val(meter, status):
        return ctr.labels(meter=meter, status=status)._value.get()
    keys = ("count:rounds", "count:moves")
    read0 = {k: val(k, "read") for k in keys}
    nr0 = {k: val(k, "not_read") for k in keys}
    ctx = _close_ctx()
    _open_ep(ctx)
    _resolve(ctx)
    assert {k: val(k, "read") - read0[k] for k in keys} == {k: 1 for k in keys}
    box["error"] = RuntimeError("x")
    ctx2 = _close_ctx()
    _open_ep(ctx2)
    _resolve(ctx2)
    assert {k: val(k, "read") - read0[k] for k in keys} == {k: 1 for k in keys}
    assert {k: val(k, "not_read") - nr0[k] for k in keys} == {k: 1 for k in keys}


# ---------------------------------------------------------------------------
# store_read with a named list of meter kinds.
# ---------------------------------------------------------------------------

def _no_connect(monkeypatch):
    from as_maintained import store_read
    calls = []

    async def fake_connect(dsn, **kw):
        calls.append(dsn)
        raise AssertionError("must not connect")

    monkeypatch.setattr(store_read.asyncpg, "connect", fake_connect)
    return calls


def _read_with(monkeypatch, conn, fn_name, **kw):
    from as_maintained import store_read

    async def fake_connect(dsn, **k):
        return conn

    monkeypatch.setattr(store_read.asyncpg, "connect", fake_connect)
    fn = getattr(store_read, fn_name)
    return asyncio.run(fn(_FAKE_DSN, "a1", 1_700_000_100_123_456_789, **kw))


def test_read_usage_named_kind_runs_only_its_statements(monkeypatch):
    from as_maintained import store_read as sr
    conn = _OpenCtxConn(_open_ctx_rows())
    result = _read_with(monkeypatch, conn, "read_usage", meters=("count:moves",))
    assert [q for q, _ in conn.issued] == [sr.SQL_MOVES, sr.SQL_MOVES_LABELS]
    assert list(result["meters"]) == ["count:moves"]


def test_read_open_context_named_kind_runs_only_its_statements(monkeypatch):
    from as_maintained import store_read as sr
    conn = _OpenCtxConn(_open_ctx_rows())
    result = _read_with(monkeypatch, conn, "read_open_context",
                        meters=("count:moves",))
    assert [q for q, _ in conn.issued] == [
        sr.SQL_WINDOWS, sr.SQL_LATEST, sr.SQL_MOVES, sr.SQL_MOVES_LABELS]
    assert list(result["meters"]) == ["count:moves"]


def test_meters_come_back_in_the_order_given(monkeypatch):
    conn = _OpenCtxConn(_open_ctx_rows())
    result = _read_with(monkeypatch, conn, "read_usage",
                        meters=("count:moves", "count:rounds"))
    assert list(result["meters"]) == ["count:moves", "count:rounds"]


@pytest.mark.parametrize("fn_name", ["read_usage", "read_open_context"])
def test_unknown_meter_kind_raises_before_connecting(monkeypatch, fn_name):
    from as_maintained import store_read
    calls = _no_connect(monkeypatch)
    with pytest.raises(ValueError):
        asyncio.run(getattr(store_read, fn_name)(
            _FAKE_DSN, "a1", 1, meters=("count:rounds", "duration:emitting")))
    assert calls == []


def test_read_usage_with_no_kinds_opens_no_connection(monkeypatch):
    from as_maintained import store_read
    calls = _no_connect(monkeypatch)
    assert asyncio.run(
        store_read.read_usage(_FAKE_DSN, "a1", 1, meters=())) == {"meters": {}}
    assert calls == []


def test_read_open_context_with_no_kinds_reads_parts_only(monkeypatch):
    from as_maintained import store_read as sr
    conn = _OpenCtxConn(_open_ctx_rows())
    result = _read_with(monkeypatch, conn, "read_open_context", meters=())
    assert [q for q, _ in conn.issued] == [sr.SQL_WINDOWS, sr.SQL_LATEST]
    assert result["meters"] == {}
    assert result["windows"]["status"] == "copied"


def test_default_meters_read_both_in_the_old_order(monkeypatch):
    from as_maintained import store_read as sr
    conn = _OpenCtxConn(_open_ctx_rows())
    result = _read_with(monkeypatch, conn, "read_open_context")
    assert [q for q, _ in conn.issued] == [
        sr.SQL_WINDOWS, sr.SQL_LATEST, sr.SQL_ROUNDS, sr.SQL_ROUNDS_LABELS,
        sr.SQL_MOVES, sr.SQL_MOVES_LABELS]
    assert list(result["meters"]) == ["count:rounds", "count:moves"]
    assert sr.READABLE_METERS == ("count:rounds", "count:moves")
