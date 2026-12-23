"""
`_carry_detection_times` keeps a finding's first-detected time across the
change that put the slot into the missing-CI discrepancy id.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3]
                        / "openddil-contracts" / "gen" / "python"))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from openddil.configuration.v1 import discrepancy_pb2 as disc

from as_maintained.persistence_model import (
    AdvisoryProvenanceRecord,
    DiscrepancyRecord,
)
from events.asset_cm import _carry_detection_times


def _rec(disc_id: str, inputs: list[str], detected: int) -> DiscrepancyRecord:
    return DiscrepancyRecord(
        discrepancy_id=disc_id,
        type=disc.DISCREPANCY_MISSING_CI,
        description="slot not verified",
        severity=disc.SEVERITY_MAJOR,
        recommended_action="verify the slot",
        detected_at_ns=detected,
        advisory_provenance=AdvisoryProvenanceRecord(inputs=list(inputs)),
    )


def test_detection_time_survives_the_per_slot_id_change():
    previous = [_rec("old-shared", ["baseline:B1", f"slot:S{n}"], 1000)
                for n in range(1, 5)]
    current = [_rec(f"new-S{n}", ["baseline:B1", f"slot:S{n}"], 9000)
               for n in range(1, 5)]
    _carry_detection_times(previous, current)
    assert [d.detected_at_ns for d in current] == [1000] * 4


def test_primary_match_still_wins():
    inputs = ["baseline:B1", "slot:S1"]
    previous = [_rec("X", inputs, 1000), _rec("Y", inputs, 2000)]
    current = [_rec("Y", inputs, 9000)]
    _carry_detection_times(previous, current)
    assert current[0].detected_at_ns == 2000


def test_unmatched_finding_keeps_now():
    previous = [_rec("old", ["baseline:B1", "slot:S1"], 1000)]
    current = [_rec("new", ["baseline:B1", "slot:S2"], 9000)]
    _carry_detection_times(previous, current)
    assert current[0].detected_at_ns == 9000


# -- the real recompute path, in process ------------------------------------

import asyncio
import copy

import pytest

from baselines.loader import make_registry
from events import asset_cm
from events.asset_cm import _dict_to_record, _reanalyze, observe
from tests.test_asset_cm import (
    REAL_BASELINES_DIR, StubCtx, _now_ns, _silver_event_dict,
)

OLD_SHARED = "old-shared-missing-ci-id"


@pytest.fixture(autouse=True)
def _registry():
    asset_cm.set_baseline_registry(make_registry(REAL_BASELINES_DIR))
    asset_cm.set_kafka_publisher(lambda t, k, v: None)
    yield
    asset_cm.set_baseline_registry(None)
    asset_cm.set_kafka_publisher(None)


def _observed_record():
    ctx = StubCtx(key="dis:1:1:4773", now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict()))
    return _dict_to_record(copy.deepcopy(ctx._state["am_state"]))


def test_recompute_carries_detection_time_across_the_id_change():
    """Previous stored list holds every missing-CI finding under one shared
    id; the recompute gives each its own id and keeps the first-detected time."""
    rec = _observed_record()
    ci = [d for d in rec.discrepancies if d.type == disc.DISCREPANCY_MISSING_CI]
    assert len(ci) >= 2
    fresh_ids = {d.discrepancy_id for d in ci}
    for d in rec.discrepancies:
        d.detected_at_ns = 1000
        if d.type == disc.DISCREPANCY_MISSING_CI:
            d.discrepancy_id = OLD_SHARED
    now = rec.discrepancies[0].detected_at_ns + 5_000_000_000_000

    out = _reanalyze(rec, now_ns=now)

    out_ci = [d for d in out.discrepancies
              if d.type == disc.DISCREPANCY_MISSING_CI]
    assert len(out_ci) == len(ci)
    assert {d.discrepancy_id for d in out_ci} == fresh_ids
    assert OLD_SHARED not in {d.discrepancy_id for d in out.discrepancies}
    assert [d.detected_at_ns for d in out_ci] == [1000] * len(ci)


def test_second_pass_does_not_cross_types():
    """A leftover previous finding of one type is never paired with a current
    finding of another type, even when their advisory inputs are equal."""
    rec = _observed_record()
    mods = [d for d in rec.discrepancies
            if d.type != disc.DISCREPANCY_MISSING_CI]
    assert mods
    target = mods[0]
    stale = _rec("old-shared", list(target.advisory_provenance.inputs), 1000)
    assert stale.type == disc.DISCREPANCY_MISSING_CI != target.type
    # Previous list: only the stale CI-typed finding; every id differs from
    # the current ones, so the first pass matches nothing.
    rec.discrepancies = [stale]
    now = 9_000_000_000_000_000_000

    out = _reanalyze(rec, now_ns=now)

    got = [d for d in out.discrepancies if d.type == target.type
           and list(d.advisory_provenance.inputs)
           == list(target.advisory_provenance.inputs)]
    assert got
    assert all(d.detected_at_ns != 1000 for d in got)
    assert all(d.detected_at_ns == now for d in got)
