"""A close withheld for want of labels or a tier is released when the asset
first has both (ADR-0050 amendment, 2026-12-09)."""
from __future__ import annotations

import asyncio
import copy
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[3]
                        / "openddil-contracts" / "gen" / "python"))
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from events import asset_cm
from events import failure_episodes as fe
from events.asset_cm import apply_cm_event, observe
from tests.test_asset_cm import (
    StubCtx, _episode_cm_event, _now_ns, _resolve_cm_event, _silver_event_dict,
    REAL_BASELINES_DIR,
)
from tests.test_failure_episodes import JournalCtx
from baselines.loader import make_registry

ASSET = "asset-r-0001"
LABELS = {"originator_nation": "ATL", "releasable_to": ["BDR"]}
TIER = {"edge_id": "edge-a", "region_id": "region-a"}
MIN = 60 * 1_000_000_000


@pytest.fixture(autouse=True)
def published():
    asset_cm.set_baseline_registry(make_registry(REAL_BASELINES_DIR))
    out: list[tuple[str, str, bytes]] = []
    asset_cm.set_kafka_publisher(lambda t, k, v: out.append((t, k, v)))
    yield out
    asset_cm.set_baseline_registry(None)
    asset_cm.set_kafka_publisher(None)


def _event(nation=False, tier=False, event_id="evt"):
    ev = _silver_event_dict(asset_id=ASSET)
    ev["eventId"] = event_id
    if nation:
        ev["provenance"].update(originatorNation="ATL", releasableTo=["BDR"])
    if tier:
        ev["provenance"].update(edgeId="edge-a", regionId="region-a")
    return ev


def _observe(ctx, **kw):
    asyncio.run(observe(ctx, _event(**kw)))


def _open_close(ctx, n=0, fault_code="F-1234"):
    ctx._now_ns += MIN
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id=f"open-{n}", recorded_by="operator-a", source="operator_report",
        component="tr_module", fault_code=fault_code)))
    ctx._now_ns += MIN
    asyncio.run(apply_cm_event(ctx, _resolve_cm_event(
        event_id=f"res-{n}", fault_code=fault_code)))


def _topic(published, topic):
    return [p for p in published if p[0] == topic]


def _released(outcome, reason=""):
    from metrics import cm_failure_episode_release_total as c
    return c.labels(outcome=outcome, reason=reason)._value.get()


def _unlabelled_with_closes(n=1, **first):
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    _observe(ctx, **first)
    for i in range(n):
        _open_close(ctx, i, fault_code=f"F-{1000 + i}")
    return ctx


# -- the gate ---------------------------------------------------------------

def test_gate_is_build_records_asset_level_refusal():
    ep = {"discrepancy_id": "ep-1", "detected_at_ns": 1}
    for labels in (None, {"originator_nation": "", "releasable_to": []},
                   {"originator_nation": None}, LABELS,
                   {"originator_nation": "ATL", "releasable_to": []}):
        for tier in (None, {}, {"edge_id": "", "region_id": ""},
                     {"edge_id": "edge-a"}, {"region_id": "region-a"}, TIER):
            _, refusal = fe.build_record(ASSET, labels, tier, ep)
            gate = fe.label_tier_refusal(labels, tier)
            assert (refusal or {}).get("reason") == gate, (labels, tier)
            assert gate is None or gate in fe.RELEASABLE_REASONS


# -- the release ------------------------------------------------------------

def test_unlabelled_close_is_released_once_with_its_own_close_time(published):
    ctx = _unlabelled_with_closes()
    assert _topic(published, fe.TOPIC) == []
    assert len(_topic(published, fe.WITHHELD_TOPIC)) == 1
    closed = ctx._state["am_state"]["closed_episodes"][0]
    before = _released("released")

    ctx._now_ns += 3 * MIN
    _observe(ctx, nation=True, tier=True)
    got = _topic(published, fe.TOPIC)
    want, refusal = fe.build_record(ASSET, LABELS, TIER, closed)
    assert refusal is None
    assert got == [(fe.TOPIC, ASSET, want)]
    rec = json.loads(got[0][2])
    assert rec["cleared_at_ns"] == closed["cleared_at_ns"] < ctx._now_ns
    assert rec["detected_at_ns"] == closed["detected_at_ns"]
    assert [lbl for lbl, _ in ctx.runs].count("publish-failure-episode-release") == 1
    assert _released("released") == before + 1
    # No new withheld record, and the stored close is unchanged.
    assert len(_topic(published, fe.WITHHELD_TOPIC)) == 1
    assert ctx._state["am_state"]["closed_episodes"] == [closed]

    # Repeated labelled events release nothing more.
    for i in range(3):
        ctx._now_ns += MIN
        _observe(ctx, nation=True, tier=True, event_id=f"again-{i}")
    assert len(_topic(published, fe.TOPIC)) == 1


def test_labels_first_then_tier_releases_at_the_tier(published):
    ctx = _unlabelled_with_closes()
    ctx._now_ns += MIN
    _observe(ctx, nation=True)
    assert _topic(published, fe.TOPIC) == []
    ctx._now_ns += MIN
    _observe(ctx, tier=True)
    assert len(_topic(published, fe.TOPIC)) == 1
    assert json.loads(_topic(published, fe.TOPIC)[0][2])["edge_id"] == "edge-a"


def test_tier_first_then_labels_releases_at_the_labels(published):
    ctx = _unlabelled_with_closes(tier=True)
    w = _topic(published, fe.WITHHELD_TOPIC)
    assert len(w) == 1 and json.loads(w[0][2])["reason"] == "unlabelled"
    ctx._now_ns += MIN
    _observe(ctx, nation=True)
    assert len(_topic(published, fe.TOPIC)) == 1


def test_every_withheld_close_is_released_each_once(published):
    ctx = _unlabelled_with_closes(n=3)
    assert len(_topic(published, fe.WITHHELD_TOPIC)) == 3
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True)
    got = _topic(published, fe.TOPIC)
    keys = {(json.loads(v)["episode_id"], json.loads(v)["detected_at_ns"]) for _, _, v in got}
    assert len(got) == 3 and len(keys) == 3


def test_a_duplicate_identity_pair_in_state_is_released_once(published):
    ctx = _unlabelled_with_closes()
    eps = ctx._state["am_state"]["closed_episodes"]
    eps.append(copy.deepcopy(eps[0]))
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True)
    assert len(_topic(published, fe.TOPIC)) == 1


def test_a_close_refused_for_its_own_reason_is_kept_and_publishes_nothing(published):
    ctx = _unlabelled_with_closes()
    ctx._state["am_state"]["closed_episodes"][0]["discrepancy_id"] = ""
    n_withheld = len(_topic(published, fe.WITHHELD_TOPIC))
    kept = _released("kept", "no_discrepancy_id")
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True)
    assert _topic(published, fe.TOPIC) == []
    assert len(_topic(published, fe.WITHHELD_TOPIC)) == n_withheld
    assert _released("kept", "no_discrepancy_id") == kept + 1


def test_replay_of_the_releasing_event_publishes_no_second_record(published):
    ctx = _unlabelled_with_closes()
    before = copy.deepcopy(ctx._state)
    first = JournalCtx(ASSET, ctx._now_ns + MIN)
    first._state = copy.deepcopy(before)
    asyncio.run(observe(first, _event(nation=True, tier=True)))
    assert len(_topic(published, fe.TOPIC)) == 1
    retry = JournalCtx(ASSET, ctx._now_ns + MIN, journal=first.journal)
    retry._state = copy.deepcopy(before)
    asyncio.run(observe(retry, _event(nation=True, tier=True)))
    assert len(_topic(published, fe.TOPIC)) == 1


def test_an_exportable_asset_releases_nothing_on_later_events(published):
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    _observe(ctx, nation=True, tier=True)
    _open_close(ctx)
    assert len(_topic(published, fe.TOPIC)) == 1
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True, event_id="later")
    ctx._now_ns += MIN
    _observe(ctx, event_id="thin")
    assert len(_topic(published, fe.TOPIC)) == 1
    assert not any(lbl == "publish-failure-episode-release" for lbl, _ in ctx.runs)


def test_a_fault_before_first_telemetry_stays_withheld(published):
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="early", recorded_by="operator-a", source="operator_report",
        component="tr_module", fault_code="F-9")))
    w = _topic(published, fe.WITHHELD_TOPIC)
    assert len(w) == 1 and json.loads(w[0][2])["reason"] == "before_first_telemetry"
    ctx._now_ns += MIN
    _observe(ctx, nation=True, tier=True)
    assert _topic(published, fe.TOPIC) == []
    assert len(_topic(published, fe.WITHHELD_TOPIC)) == 1
