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
