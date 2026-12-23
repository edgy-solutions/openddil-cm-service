"""C-3: cm-service carries the stamp's label body beside the nation pair.

The unlabelled paths are covered by the existing goldens, which must not
change: test_asset_cm_state_golden.py::test_asset_cm_state_payload_is_golden,
test_failure_episodes.py::test_golden_wire_record and
::test_golden_withheld_record.
"""
from __future__ import annotations

import asyncio
import base64
import copy
import hashlib
import json
import logging
import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[3]
                        / "openddil-contracts" / "gen" / "python"))
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from events import asset_cm
from events import failure_episodes as fe
from events.asset_cm import (
    _dict_to_record, _extract_label, _record_to_dict, apply_cm_event, observe,
    recheck_compliance,
)
from as_maintained.persistence_model import AsMaintainedRecord
from tests.test_asset_cm import (
    StubCtx, _episode_cm_event, _now_ns, _resolve_cm_event, _silver_event_dict,
    REAL_BASELINES_DIR,
)
from tests.test_asset_cm_state_golden import _record as _golden_record
from baselines.loader import make_registry

GOLDEN_STATE = Path(__file__).parent / "golden" / "asset_cm_state_payload_labelled.json"
GOLDEN_EPISODE = Path(__file__).parent / "golden" / "failure_episode_record_labelled.json"
ASSET = "asset-t-0001"

_BODY = {"policy": "urn:oid:1.3.6.1.4.1.32473.1", "v": 1,
         "dims": {"nation": {"author": "ATL", "release": []},
                  "data_rights_holder": ["H1"]}}
_BODY_B64 = base64.b64encode(
    json.dumps(_BODY, sort_keys=True, separators=(",", ":")).encode()).decode()
_KEY_HEX = "ab" * 32
LABEL = {"policy": "urn:oid:1.3.6.1.4.1.32473.1", "v": 1,
         "key": "lk2:" + _KEY_HEX, "body": _BODY_B64}
REFUSED = {"policy": "urn:oid:1.3.6.1.4.1.32473.1", "v": "1",
           "key": "refused:value_out_of_vocabulary"}


@pytest.fixture(autouse=True)
def published():
    asset_cm.set_baseline_registry(make_registry(REAL_BASELINES_DIR))
    out: list[tuple[str, str, bytes]] = []
    asset_cm.set_kafka_publisher(lambda t, k, v: out.append((t, k, v)))
    yield out
    asset_cm.set_baseline_registry(None)
    asset_cm.set_kafka_publisher(None)


def _event(nation: str = "ATL", label=LABEL) -> dict:
    ev = _silver_event_dict(asset_id=ASSET)
    if nation:
        ev["provenance"]["originatorNation"] = nation
        ev["provenance"]["releasableTo"] = []
    if label is not None:
        ev["provenance"]["label"] = copy.deepcopy(label)
    return ev


def _state_payloads(published):
    return [json.loads(p[2]) for p in published if p[0] == "asset-cm-state"]


def _tactical_data(published):
    return [json.loads(p[2])["data"] for p in published
            if p[0] == "tactical-events"]


def _labelled_ctx(label=LABEL):
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    asyncio.run(observe(ctx, _event(label=label)))
    ctx._state["am_state"].update(edge_id="edge-a", region_id="region-a")
    return ctx


# -- extraction -------------------------------------------------------------

def test_extract_label_present_absent_and_never_raises():
    assert _extract_label(_event()) == LABEL
    assert _extract_label(_event(label=None)) is None
    assert _extract_label(None) is None
    for bad in ("x", 3, [], {}, {"key": ""}, {"key": 5}, {"body": "b"}):
        assert _extract_label({"provenance": {"label": bad}}) is None
    assert _extract_label({"provenance": "oops"}) is None
    got = _extract_label(_event())
    assert got is not LABEL


def test_refused_key_without_body_is_carried_as_is(published):
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    asyncio.run(observe(ctx, _event(label=REFUSED)))
    assert _state_payloads(published)[0]["label"] == REFUSED
    assert _tactical_data(published)[0]["label"] == REFUSED


# -- observe / emit ---------------------------------------------------------

def test_stated_nation_with_label_reaches_state_and_tactical(published):
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    asyncio.run(observe(ctx, _event()))
    assert _state_payloads(published)[0]["label"] == LABEL
    assert _tactical_data(published)[0]["label"] == LABEL


def test_closed_episode_record_carries_label(published):
    ctx = _labelled_ctx()
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="e1", recorded_by="operator-a", source="operator_report",
        component="tr_module", fault_code="F-1234")))
    ctx._now_ns += 60 * 1_000_000_000
    asyncio.run(apply_cm_event(ctx, _resolve_cm_event()))
    got = [p for p in published if p[0] == fe.TOPIC]
    assert len(got) == 1
    assert json.loads(got[0][2])["label"] == LABEL


def test_later_event_without_nation_keeps_label(published):
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    asyncio.run(observe(ctx, _event()))
    asyncio.run(observe(ctx, _event(nation="", label=None)))
    assert ctx._state["am_state"]["label"] == LABEL
    asyncio.run(recheck_compliance(ctx, b""))
    assert ctx._state["am_state"]["label"] == LABEL


def test_same_nation_without_a_label_keeps_it(published):
    # Ruled 5 December: a body is cleared only when the nation changes.
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    asyncio.run(observe(ctx, _event()))
    asyncio.run(observe(ctx, _event(nation="ATL", label=None)))
    assert ctx._state["am_state"]["label"] == LABEL
    assert _state_payloads(published)[-1]["label"] == LABEL


def test_new_nation_without_a_label_clears_it(published):
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    asyncio.run(observe(ctx, _event()))
    asyncio.run(observe(ctx, _event(nation="BDR", label=None)))
    assert ctx._state["am_state"]["originator_nation"] == "BDR"
    assert ctx._state["am_state"]["label"] is None
    assert "label" not in _state_payloads(published)[-1]


def test_new_nation_with_a_label_replaces_it(published):
    other = dict(LABEL, key="lk2:" + "b" * 64)
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    asyncio.run(observe(ctx, _event()))
    asyncio.run(observe(ctx, _event(nation="BDR", label=other)))
    assert ctx._state["am_state"]["label"] == other


def test_same_nation_with_a_new_label_replaces_it(published):
    other = dict(LABEL, key="lk2:" + "c" * 64)
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    asyncio.run(observe(ctx, _event()))
    asyncio.run(observe(ctx, _event(nation="ATL", label=other)))
    assert ctx._state["am_state"]["label"] == other


def test_first_nation_without_a_label_sets_none(published):
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    asyncio.run(observe(ctx, _event(label=None)))
    assert ctx._state["am_state"]["label"] is None
    assert "label" not in _state_payloads(published)[-1]


def test_baseline_swap_keeps_label(published):
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    asyncio.run(observe(ctx, _event()))
    rec = _dict_to_record(ctx._state["am_state"])
    out = asset_cm._reanalyze(rec, now_ns=_now_ns())
    assert out.label == LABEL


def test_record_round_trip_and_old_state_decodes_none():
    r = AsMaintainedRecord(asset_id=ASSET, originator_nation="ATL", label=LABEL)
    assert _dict_to_record(_record_to_dict(r)).label == LABEL
    d = _record_to_dict(AsMaintainedRecord(asset_id=ASSET))
    d.pop("label")
    assert _dict_to_record(d).label is None


# -- unlabelled bytes unchanged --------------------------------------------

def test_unlabelled_payload_data_and_signature_unchanged(published):
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    asyncio.run(observe(ctx, _event(label=None)))
    payload = _state_payloads(published)[0]
    assert "label" not in payload
    assert "label" not in _tactical_data(published)[0]
    # The signature is computed over exactly this payload, so no label key
    # means today's signature.
    sig = hashlib.sha256(json.dumps(
        {k: v for k, v in payload.items() if k != "as_of_ns"},
        sort_keys=True).encode("utf-8")).hexdigest()
    assert ctx._state[asset_cm._KEY_CM_STATE_EMIT_SIG] == sig


def test_build_record_without_label_has_no_label_key():
    labels = {"originator_nation": "ATL", "releasable_to": ["BDR"]}
    tier = {"edge_id": "edge-a", "region_id": "region-a"}
    ep = {"discrepancy_id": "d", "detected_at_ns": 5}
    for lab in (labels, {**labels, "label": None}):
        value, refusal = fe.build_record(ASSET, lab, tier, ep)
        assert refusal is None and "label" not in json.loads(value)
    value, refusal = fe.build_record(ASSET, {**labels, "label": LABEL}, tier, ep)
    assert refusal is None and json.loads(value)["label"] == LABEL


def test_withheld_keeps_label_in_labels():
    ep = {"discrepancy_id": "d", "detected_at_ns": 5}
    raw = fe.build_withheld(
        ASSET, {"originator_nation": "", "releasable_to": [], "label": LABEL},
        {}, ep, {"reason": "unlabelled"}, "emit")
    assert json.loads(raw)["labels"]["label"] == LABEL


# -- goldens ---------------------------------------------------------------

def test_asset_cm_state_payload_labelled_is_golden():
    rec = _golden_record()
    rec.label = copy.deepcopy(LABEL)
    got = []
    asset_cm.set_kafka_publisher(lambda t, k, v: got.append(v))
    ctx = StubCtx(key=ASSET, now_ns=1_700_000_500_000_000_000)
    asyncio.run(asset_cm._emit_asset_cm_state(ctx, rec))
    assert len(got) == 1
    if os.environ.get("REGEN_GOLDEN") == "1":
        GOLDEN_STATE.write_bytes(got[0])
    assert got[0] == GOLDEN_STATE.read_bytes()


def test_failure_episode_record_labelled_is_golden():
    from tests.test_failure_episodes import _episode, TIER
    value, refusal = fe.build_record(
        ASSET, {"originator_nation": "ATL", "releasable_to": ["BDR"],
                "label": LABEL}, TIER, _episode())
    assert refusal is None
    if os.environ.get("REGEN_GOLDEN") == "1":
        GOLDEN_EPISODE.write_bytes(value)
    assert value == GOLDEN_EPISODE.read_bytes()


# -- logging ---------------------------------------------------------------

def test_nothing_logs_the_body_key_or_holder(published, caplog):
    caplog.set_level(logging.DEBUG)
    ctx = _labelled_ctx()
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="e1", recorded_by="operator-a", source="operator_report",
        component="tr_module", fault_code="F-1234")))
    ctx._now_ns += 60 * 1_000_000_000
    asyncio.run(apply_cm_event(ctx, _resolve_cm_event()))
    assert [p for p in published if p[0] == fe.TOPIC]
    text = "\n".join(r.getMessage() for r in caplog.records)
    assert _BODY_B64 not in text
    assert _KEY_HEX not in text
    assert "H1" not in text


# -- a fault that is open when the asset's first label arrives -----------------

def _open_fault(ctx):
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id="e1", recorded_by="operator-a", source="operator_report",
        component="tr_module", fault_code="F-1234")))


def _close_fault(ctx):
    ctx._now_ns += 60 * 1_000_000_000
    asyncio.run(apply_cm_event(ctx, _resolve_cm_event()))


def _episode_topics(published):
    return [p[0] for p in published if p[0] in (fe.TOPIC, fe.WITHHELD_TOPIC)]


def test_fault_opened_unlabelled_then_first_label_then_closed(published):
    """Opened while the asset states no nation; the first nation and label
    arrive while it is open; the close is exported under that first label."""
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    asyncio.run(observe(ctx, _event(nation="", label=None)))
    ctx._state["am_state"].update(edge_id="edge-a", region_id="region-a")
    _open_fault(ctx)
    opened_at = ctx._now_ns
    assert ctx._state["am_state"]["originator_nation"] == ""
    assert ctx._state["am_state"]["label"] is None

    ctx._now_ns += 30 * 1_000_000_000
    asyncio.run(observe(ctx, _event()))
    # Still open: the label arriving neither closes nor exports the fault.
    assert _episode_topics(published) == []
    assert len(ctx._state["am_state"]["manual_discrepancies"]) == 1
    assert _state_payloads(published)[-1]["label"] == LABEL

    _close_fault(ctx)
    assert _episode_topics(published) == [fe.TOPIC]
    rec = json.loads([p for p in published if p[0] == fe.TOPIC][0][2])
    assert rec["originator_nation"] == "ATL"
    assert rec["releasable_to"] == []
    assert rec["label"] == LABEL
    assert rec["fault_code"] == "F-1234"
    # The label's arrival does not move the fault's start.
    assert rec["detected_at_ns"] == opened_at
    assert rec["cleared_at_ns"] == ctx._now_ns


def test_fault_opened_with_nation_only_then_first_label_then_closed(published):
    """Opened under a nation with no label; the same nation's first label
    arrives while it is open; the close carries it."""
    ctx = _labelled_ctx(label=None)
    _open_fault(ctx)
    assert ctx._state["am_state"]["label"] is None

    asyncio.run(observe(ctx, _event()))
    assert _episode_topics(published) == []

    _close_fault(ctx)
    assert _episode_topics(published) == [fe.TOPIC]
    rec = json.loads([p for p in published if p[0] == fe.TOPIC][0][2])
    assert rec["originator_nation"] == "ATL"
    assert rec["label"] == LABEL


def test_fault_closed_before_any_label_is_withheld_not_exported(published):
    """The contrast: with no label by the close, nothing is exported."""
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    asyncio.run(observe(ctx, _event(nation="", label=None)))
    ctx._state["am_state"].update(edge_id="edge-a", region_id="region-a")
    _open_fault(ctx)
    _close_fault(ctx)
    assert _episode_topics(published) == [fe.WITHHELD_TOPIC]


# -- label sequences across an open fault and its close ---------------------

def _exported(published):
    return [json.loads(p[2]) for p in published if p[0] == fe.TOPIC]


def test_label_replaced_under_same_nation_while_open_exports_the_new_one(published):
    other = dict(LABEL, key="lk2:" + "e" * 64)
    ctx = _labelled_ctx()
    _open_fault(ctx)
    asyncio.run(observe(ctx, _event(nation="ATL", label=other)))
    assert _episode_topics(published) == []
    _close_fault(ctx)
    got = _exported(published)
    assert len(got) == 1
    assert got[0]["originator_nation"] == "ATL"
    assert got[0]["label"] == other


def test_later_event_without_a_label_keeps_it_on_the_close(published):
    ctx = _labelled_ctx()
    _open_fault(ctx)
    asyncio.run(observe(ctx, _event(nation="ATL", label=None)))
    asyncio.run(observe(ctx, _event(nation="", label=None)))
    _close_fault(ctx)
    got = _exported(published)
    assert len(got) == 1
    assert got[0]["label"] == LABEL


def test_nation_change_while_open_takes_the_new_nations_label(published):
    other = dict(LABEL, key="lk2:" + "f" * 64)
    ctx = _labelled_ctx()
    _open_fault(ctx)
    asyncio.run(observe(ctx, _event(nation="BDR", label=other)))
    _close_fault(ctx)
    got = _exported(published)
    assert len(got) == 1
    assert got[0]["originator_nation"] == "BDR"
    assert got[0]["label"] == other


def test_nation_change_without_a_label_exports_under_the_new_nation_unlabelled(published):
    # The nation decides export; the body is cleared by the change, so the
    # record carries the new nation and no label key.
    ctx = _labelled_ctx()
    _open_fault(ctx)
    asyncio.run(observe(ctx, _event(nation="BDR", label=None)))
    _close_fault(ctx)
    got = _exported(published)
    assert len(got) == 1
    assert got[0]["originator_nation"] == "BDR"
    assert "label" not in got[0]


def test_close_with_a_refused_key_label_exports_it_as_is(published):
    ctx = _labelled_ctx(label=REFUSED)
    _open_fault(ctx)
    _close_fault(ctx)
    got = _exported(published)
    assert len(got) == 1
    assert got[0]["originator_nation"] == "ATL"
    assert got[0]["label"] == REFUSED
    assert _episode_topics(published) == [fe.TOPIC]
