"""failure-episodes: the wire record and the per-close emit (slice 3a)."""
from __future__ import annotations

import asyncio
import copy
import json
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
from events.asset_cm import apply_cm_event, observe
from tests.test_asset_cm import (
    StubCtx, _episode_cm_event, _now_ns, _resolve_cm_event, _silver_event_dict,
    REAL_BASELINES_DIR,
)
from baselines.loader import make_registry

GOLDEN = Path(__file__).parent / "golden" / "failure_episode_record.json"
ASSET = "asset-t-0001"


@pytest.fixture(autouse=True)
def published():
    asset_cm.set_baseline_registry(make_registry(REAL_BASELINES_DIR))
    out: list[tuple[str, str, bytes]] = []
    asset_cm.set_kafka_publisher(lambda t, k, v: out.append((t, k, v)))
    yield out
    asset_cm.set_baseline_registry(None)
    asset_cm.set_kafka_publisher(None)


def _episode(**over) -> dict:
    ep = {
        "discrepancy_id": "ep-t-0001", "type": 1, "description": "d", "severity": 2,
        "recommended_action": "r", "detected_at_ns": 1_700_000_100_000_000_000,
        "component": "tr_module", "fault_code": "F-1001",
        "sources": [{"source": "operator_report", "reported_by": "operator-a"},
                    {"source": "inspection", "reported_by": "operator-b"}],
        "cleared_at_ns": 1_700_000_200_000_000_000, "cleared_by": "operator-b",
        "resolution": "swapped module", "baseline_id": "BL-T-1",
        "mod_compliance": [{"mod_id": "MWO-T-1", "state": 2,
                            "applied_at_ns": 1_700_000_000_000_000_000,
                            "applied_by_work_order": ""}],
    }
    ep.update(over)
    return ep


LABELS = {"originator_nation": "ATL", "releasable_to": ["BDR"]}
TIER = {"edge_id": "edge-a", "region_id": "region-a"}


# -- the wire record --------------------------------------------------------

def test_golden_wire_record():
    value, refusal = fe.build_record(
        ASSET, {"originator_nation": "ATL", "releasable_to": ["BDR"]}, TIER, _episode())
    assert refusal is None
    if os.environ.get("REGEN_GOLDEN") == "1":
        GOLDEN.write_bytes(value)
    assert value == GOLDEN.read_bytes()
    assert set(json.loads(value)) == {
        "episode_id", "detected_at_ns", "asset_id", "component", "fault_code",
        "cleared_at_ns", "cleared_by", "resolution", "sources", "baseline_id",
        "mod_compliance", "originator_nation", "releasable_to", "edge_id",
        "region_id"}


def test_build_record_is_deterministic():
    a = fe.build_record(ASSET, LABELS, TIER, _episode())
    b = fe.build_record(ASSET, dict(LABELS), dict(TIER), _episode())
    assert a == b


def test_empty_releasable_to_with_a_nation_loads():
    value, refusal = fe.build_record(
        ASSET, {"originator_nation": "ATL", "releasable_to": []}, TIER, _episode())
    assert refusal is None
    assert json.loads(value)["releasable_to"] == []
    assert json.loads(value)["originator_nation"] == "ATL"


def test_refusals():
    no_detected = {k: v for k, v in _episode().items() if k != "detected_at_ns"}
    cases = [
        (LABELS, _episode(detected_at_ns=0), "no_detected_at_ns"),
        (LABELS, no_detected, "no_detected_at_ns"),
        (LABELS, _episode(discrepancy_id=""), "no_discrepancy_id"),
        (None, _episode(), "labels_never_exported"),
        ({"originator_nation": "", "releasable_to": []}, _episode(), "unlabelled"),
    ]
    for labels, ep, reason in cases:
        value, refusal = fe.build_record(ASSET, labels, TIER, ep)
        assert value is None
        assert refusal == {"reason": reason, "asset_id": ASSET,
                           "discrepancy_id": ep.get("discrepancy_id", "")}


# -- the per-close emit -----------------------------------------------------

def _labelled_ctx(now_ns=None):
    ctx = StubCtx(key=ASSET, now_ns=now_ns or _now_ns())
    asyncio.run(observe(ctx, _silver_event_dict(asset_id=ASSET)))
    ctx._state["am_state"].update(
        originator_nation="ATL", releasable_to=["BDR"],
        edge_id="edge-a", region_id="region-a")
    return ctx


def _open(ctx, event_id="e1", fault_code="F-1234"):
    asyncio.run(apply_cm_event(ctx, _episode_cm_event(
        event_id=event_id, recorded_by="operator-a", source="operator_report",
        component="tr_module", fault_code=fault_code)))


def _close(ctx):
    asyncio.run(apply_cm_event(ctx, _resolve_cm_event()))


def _fe(published):
    return [p for p in published if p[0] == fe.TOPIC]


def test_close_publishes_one_record_matching_build_record(published):
    ctx = _labelled_ctx()
    _open(ctx)
    assert _fe(published) == []
    ctx._now_ns += 60 * 1_000_000_000
    _close(ctx)
    got = _fe(published)
    assert len(got) == 1
    st = ctx._state["am_state"]
    want, _ = fe.build_record(ASSET, LABELS, TIER, st["closed_episodes"][0])
    assert got[0] == (fe.TOPIC, ASSET, want)
    assert any(label == "publish-failure-episode" for label, _ in ctx.runs)


class JournalCtx(StubCtx):
    """Replays a recorded ctx.run result instead of running its fn again."""

    def __init__(self, *a, journal=None, **k):
        super().__init__(*a, **k)
        self.journal = journal if journal is not None else {}
        self._n: dict[str, int] = {}

    async def run(self, label, fn):
        n = self._n[label] = self._n.get(label, 0) + 1
        if (label, n) in self.journal:
            self.runs.append((label, self.journal[(label, n)]))
            return self.journal[(label, n)]
        result = await super().run(label, fn)
        self.journal[(label, n)] = result
        return result


def test_replay_of_the_same_close_publishes_no_second_record(published):
    ctx = _labelled_ctx()
    _open(ctx)
    before = copy.deepcopy(ctx._state)
    first = JournalCtx(ASSET, _now_ns() + 10**9)
    first._state = copy.deepcopy(before)
    asyncio.run(apply_cm_event(first, _resolve_cm_event()))
    assert len(_fe(published)) == 1
    # Retry: state as before the attempt, same journal.
    retry = JournalCtx(ASSET, _now_ns() + 10**9, journal=first.journal)
    retry._state = copy.deepcopy(before)
    asyncio.run(apply_cm_event(retry, _resolve_cm_event()))
    assert len(_fe(published)) == 1


def test_1001_closes_publish_1001_distinct_episodes(published):
    ctx = _labelled_ctx()
    for i in range(1001):
        ctx._now_ns += 60 * 1_000_000_000
        _open(ctx, event_id=f"e{i}")
        ctx._now_ns += 60 * 1_000_000_000
        _close(ctx)
    got = _fe(published)
    assert len(got) == 1001
    keys = {(json.loads(v)["episode_id"], json.loads(v)["detected_at_ns"])
            for _, _, v in got}
    assert len(keys) == 1001
    assert {k for _, k, _ in got} == {ASSET}


def test_refused_close_publishes_nothing_and_still_closes(published, caplog):
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())     # no labels declared
    asyncio.run(observe(ctx, _silver_event_dict(asset_id=ASSET)))
    _open(ctx)
    ctx._now_ns += 60 * 1_000_000_000
    with caplog.at_level("WARNING"):
        _close(ctx)
    assert _fe(published) == []
    assert len(ctx._state["am_state"]["closed_episodes"]) == 1
    assert f"failure_episode_refused reason=unlabelled asset_id={ASSET}" in caplog.text


# -- the backfill -----------------------------------------------------------

import backfill_failure_episodes as bf  # noqa: E402


def _state_row(asset, n, nation="ATL", labels=True, start=0):
    st = {"asset_id": asset, "edge_id": "edge-a", "region_id": "region-a",
          "closed_episodes": [
              _episode(discrepancy_id=f"ep-{asset}-{i}",
                       detected_at_ns=1_700_000_000_000_000_000 + (start + i) * 10**9)
              for i in range(n)]}
    if labels:
        st["originator_nation"] = nation
        st["releasable_to"] = []
    return {"service_key": asset, "value_utf8": json.dumps(st)}


def _fetch(rows):
    return lambda admin: rows


def _run(admins=(), files=(), fetch=None, **kw):
    out: list = []
    summary = bf.run(list(admins), list(files), fetch=fetch or _fetch([]),
                     publish=lambda t, k, v: out.append((t, k, v)), **kw)
    return summary, out


def _file_line(asset, i, **over):
    obj = {"admin": "a", "asset": asset,
           "asset_labels": {"originator_nation": "ATL", "releasable_to": ["BDR"]},
           "asset_tier": TIER, "asset_as_of_ns": 1,
           "episode": _episode(discrepancy_id=f"ep-f-{i}",
                               detected_at_ns=1_700_000_000_000_000_000 + i)}
    obj.update(over)
    return json.dumps(obj)


def test_backfill_live_state_emits_n_and_is_repeatable():
    rows = [_state_row("asset-t-0001", 3), _state_row("asset-t-0002", 2)]
    s1, out1 = _run(["http://admin-a:9070"], fetch=_fetch(rows))
    s2, out2 = _run(["http://admin-a:9070"], fetch=_fetch(rows))
    assert s1["emitted"] == 5 and s1["duplicate"] == 0 and s1["refusals"] == []
    assert out1 == out2 and len(out1) == 5
    assert {t for t, _, _ in out1} == {"failure-episodes"}
    assert {k for _, k, _ in out1} == {"asset-t-0001", "asset-t-0002"}
    rec = json.loads(out1[0][2])
    assert rec["releasable_to"] == [] and rec["originator_nation"] == "ATL"
    assert rec["edge_id"] == "edge-a"


def test_backfill_state_and_file_overlap_emits_once(tmp_path):
    rows = [_state_row("asset-t-0001", 2)]
    f = tmp_path / "ep.jsonl"
    ep = rows and json.loads(rows[0]["value_utf8"])["closed_episodes"][0]
    f.write_text(_file_line("asset-t-0001", 0, episode=ep) + "\n")
    s, out = _run(["http://admin-a:9070"], [str(f)], fetch=_fetch(rows))
    assert s["emitted"] == 2 and s["duplicate"] == 1 and len(out) == 2


def test_backfill_same_file_twice_emits_once_per_line(tmp_path):
    f = tmp_path / "ep.jsonl"
    f.write_text("\n".join(_file_line("asset-t-0001", i) for i in range(3)) + "\n")
    s, out = _run(files=[str(f), str(f)])
    assert s["emitted"] == 3 and s["duplicate"] == 3 and len(out) == 3


def test_backfill_export_file_k_lines(tmp_path):
    f = tmp_path / "ep.jsonl"
    lines = [_file_line("asset-t-0001", i) for i in range(7)]
    lines.insert(3, json.dumps({"summary": {"lines": 7}}))
    f.write_text("\n".join(lines) + "\n")
    s, out = _run(files=[str(f)])
    assert s["emitted"] == 7 and len(out) == 7
    assert s["skipped_summary_lines"] == 1 and s["refused"] == {}


def test_backfill_empty_releasable_to_loads(tmp_path):
    f = tmp_path / "ep.jsonl"
    f.write_text(_file_line("asset-t-0001", 0, asset_labels={
        "originator_nation": "ATL", "releasable_to": []}) + "\n")
    s, out = _run(files=[str(f)])
    assert s["emitted"] == 1
    assert json.loads(out[0][2])["releasable_to"] == []


def test_backfill_red_lines_are_refused_counted_named(tmp_path):
    f = tmp_path / "ep.jsonl"
    no_detected = json.loads(_file_line("asset-t-0001", 1))
    del no_detected["episode"]["detected_at_ns"]
    no_labels = json.loads(_file_line("asset-t-0001", 2))
    del no_labels["asset_labels"]
    f.write_text("\n".join([
        json.dumps(no_detected), json.dumps(no_labels),
        _file_line("asset-t-0001", 3, asset_labels={
            "originator_nation": "", "releasable_to": []}),
        "{not json",
        _file_line("asset-t-0001", 4),
    ]) + "\n")
    s, out = _run(files=[str(f)])
    assert s["emitted"] == 1 and len([o for o in out if o[0] == fe.TOPIC]) == 1
    assert s["refused"] == {"no_detected_at_ns": 1, "labels_never_exported": 1,
                            "unlabelled": 1, "unparseable": 1}
    assert [r["source"] for r in s["refusals"]] == [f"{f}:{n}" for n in (1, 2, 3, 4)]
    assert s["refusals"][0]["asset_id"] == "asset-t-0001"
    assert s["refusals"][0]["discrepancy_id"] == "ep-f-1"


def test_backfill_state_row_without_label_key_or_nation_is_refused():
    rows = [_state_row("asset-t-0001", 1, labels=False),
            _state_row("asset-t-0002", 1, nation="")]
    s, out = _run(["http://user:secret@admin-a:9070/x"], fetch=_fetch(rows))
    assert [o for o in out if o[0] == fe.TOPIC] == [] and s["refused"] == {"labels_never_exported": 1, "unlabelled": 1}
    assert s["refusals"][0]["source"] == "state:http://admin-a:9070"
    assert "secret" not in json.dumps(s)


def test_backfill_dry_run_publishes_nothing():
    s, out = _run(["http://admin-a:9070"], fetch=_fetch([_state_row("asset-t-0001", 2)]),
                  dry_run=True)
    assert s["emitted"] == 2 and out == []


# -- the withheld record (S6) -----------------------------------------------

WITHHELD_GOLDEN = Path(__file__).parent / "golden" / "failure_episode_withheld.json"


def _withheld(published):
    return [p for p in published if p[0] == fe.WITHHELD_TOPIC]


def _counter(stage, reason):
    from metrics import cm_failure_episode_withheld_total as c
    return c.labels(stage=stage, reason=reason)._value.get()


def _unlabelled_close():
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    asyncio.run(observe(ctx, _silver_event_dict(asset_id=ASSET)))
    _open(ctx)
    ctx._now_ns += 60 * 1_000_000_000
    return ctx


def test_unlabelled_close_publishes_one_withheld_record(published):
    before = _counter("emit", "unlabelled")
    ctx = _unlabelled_close()
    _close(ctx)
    assert _fe(published) == []
    w = _withheld(published)
    assert len(w) == 1 and w[0][1] == ASSET
    obj = json.loads(w[0][2])
    assert obj["stage"] == "emit" and obj["reason"] == "unlabelled"
    stored = ctx._state["am_state"]["closed_episodes"][0]
    assert json.dumps(obj["episode"], sort_keys=True) == json.dumps(stored, sort_keys=True)
    assert _counter("emit", "unlabelled") == before + 1


def test_withheld_record_is_not_republished_on_replay(published):
    ctx = _unlabelled_close()
    before = copy.deepcopy(ctx._state)
    first = JournalCtx(ASSET, _now_ns() + 10**9)
    first._state = copy.deepcopy(before)
    asyncio.run(apply_cm_event(first, _resolve_cm_event()))
    assert len(_withheld(published)) == 1
    retry = JournalCtx(ASSET, _now_ns() + 10**9, journal=first.journal)
    retry._state = copy.deepcopy(before)
    asyncio.run(apply_cm_event(retry, _resolve_cm_event()))
    assert len(_withheld(published)) == 1


def test_golden_withheld_record():
    refusal = {"reason": "unlabelled", "asset_id": ASSET, "discrepancy_id": "ep-t-0001"}
    value = fe.build_withheld(
        ASSET, {"originator_nation": "", "releasable_to": []}, TIER,
        _episode(), refusal, "emit")
    if os.environ.get("REGEN_GOLDEN") == "1":
        WITHHELD_GOLDEN.write_bytes(value)
    assert value == WITHHELD_GOLDEN.read_bytes()


def test_build_withheld_defaults_and_never_refuses():
    v = fe.build_withheld("a", None, None, {}, {"reason": "unparseable"}, "backfill")
    o = json.loads(v)
    assert o["labels"] is None and o["discrepancy_id"] == "" and o["detected_at_ns"] == 0
    assert o["tier"] == {"edge_id": "", "region_id": ""}


def _wh(out):
    return [o for o in out if o[0] == fe.WITHHELD_TOPIC]


def test_backfill_publishes_refusals_to_withheld(tmp_path):
    f = tmp_path / "ep.jsonl"
    unlabelled = json.loads(_file_line("asset-t-0001", 2))
    unlabelled["asset_labels"] = {"originator_nation": "", "releasable_to": []}
    f.write_text("\n".join([
        _file_line("asset-t-0001", 1), json.dumps(unlabelled), "{not json",
    ]) + "\n")
    b_unl = _counter("backfill", "unlabelled")
    b_unp = _counter("backfill", "unparseable")
    s, out = _run(files=[str(f)])
    assert s["emitted"] == 1 and len([o for o in out if o[0] == fe.TOPIC]) == 1
    assert s["withheld_published"] == 2 and len(_wh(out)) == 2
    objs = [json.loads(o[2]) for o in _wh(out)]
    assert [o["reason"] for o in objs] == ["unlabelled", "unparseable"]
    assert all(o["stage"] == "backfill" for o in objs)
    assert _wh(out)[0][1] == "asset-t-0001" and _wh(out)[1][1] == ""
    assert objs[0]["episode"] == unlabelled["episode"]
    assert objs[1]["episode"]["raw"].strip() == chr(123) + "not json"
    assert objs[1]["discrepancy_id"] == ""
    assert _counter("backfill", "unlabelled") == b_unl + 1
    assert _counter("backfill", "unparseable") == b_unp + 1


def test_backfill_dry_run_publishes_no_withheld(tmp_path):
    f = tmp_path / "ep.jsonl"
    f.write_text("{not json\n")
    s, out = _run(files=[str(f)], dry_run=True)
    assert out == [] and s["withheld_published"] == 0 and s["refused"] == {"unparseable": 1}


def test_backfill_withholds_an_unparseable_state_row():
    good = _state_row("asset-t-0001", 1)
    bad = {"service_key": "asset-t-0002", "value_utf8": chr(123) + "not json"}
    b = _counter("backfill", "unparseable")
    s, out = _run(["http://admin-a:9070"], fetch=_fetch([good, bad]))
    assert s["emitted"] == 1 and len([o for o in out if o[0] == fe.TOPIC]) == 1
    assert s["withheld_published"] == 1 and len(_wh(out)) == 1
    assert _wh(out)[0][1] == "asset-t-0002"
    obj = json.loads(_wh(out)[0][2])
    assert obj["stage"] == "backfill" and obj["reason"] == "unparseable"
    assert obj["asset_id"] == "asset-t-0002"
    assert obj["episode"] == {"raw": chr(123) + "not json"}
    assert _counter("backfill", "unparseable") == b + 1


def test_backfill_dry_run_publishes_no_withheld_state_row():
    bad = {"service_key": "asset-t-0002", "value_utf8": chr(123) + "not json"}
    s, out = _run(["http://admin-a:9070"], fetch=_fetch([_state_row("asset-t-0001", 1), bad]),
                  dry_run=True)
    assert out == [] and s["withheld_published"] == 0
    assert s["refused"] == {"unparseable": 1}


# -- the tier rule (contracts #64 section 3.2) -------------------------------

@pytest.mark.parametrize("tier", [
    None, {}, {"edge_id": "", "region_id": ""}, {"edge_id": None, "region_id": None},
    {"edge_id": 7, "region_id": ["r"]}, "edge-a"])
def test_build_record_refuses_no_tier(tier):
    value, refusal = fe.build_record(ASSET, LABELS, tier, _episode())
    assert value is None
    assert refusal == {"reason": "no_tier", "asset_id": ASSET,
                       "discrepancy_id": "ep-t-0001"}


def test_build_record_accepts_edge_only_and_region_only():
    v, r = fe.build_record(ASSET, LABELS, {"edge_id": "edge-a"}, _episode())
    assert r is None and json.loads(v)["region_id"] == ""
    v, r = fe.build_record(ASSET, LABELS, {"region_id": "region-a"}, _episode())
    assert r is None and json.loads(v)["edge_id"] == ""


def test_no_tier_is_checked_after_the_other_refusals():
    _, r = fe.build_record(ASSET, None, {}, _episode())
    assert r["reason"] == "labels_never_exported"


def test_close_with_no_tier_withholds_and_publishes_no_record(published):
    before = _counter("emit", "no_tier")
    ctx = _labelled_ctx()
    ctx._state["am_state"].update(edge_id="", region_id="")
    _open(ctx)
    ctx._now_ns += 60 * 1_000_000_000
    _close(ctx)
    assert _fe(published) == []
    w = _withheld(published)
    assert len(w) == 1
    obj = json.loads(w[0][2])
    assert obj["stage"] == "emit" and obj["reason"] == "no_tier"
    assert _counter("emit", "no_tier") == before + 1


def _tfile(tmp_path, lines):
    f = tmp_path / "t.jsonl"
    f.write_text("\n".join(lines) + "\n")
    return str(f)


def _notier_ep(i=0, **over):
    return _episode(discrepancy_id=f"ep-f-{i}",
                    detected_at_ns=1_700_000_000_000_000_000 + i, **over)


def test_backfill_file_takes_tier_from_asset_record(tmp_path):
    f = _tfile(tmp_path, [_file_line(
        "asset-t-0001", 0, episode=_notier_ep(),
        asset_tier={"edge_id": "edge-z", "region_id": "region-z"})])
    s, out = _run(files=[f])
    assert s["emitted"] == 1 and len(out) == 1
    rec = json.loads(out[0][2])
    assert (rec["edge_id"], rec["region_id"]) == ("edge-z", "region-z")
    assert s["tier_source"] == {"close_record": 0, "asset_record": 1}


def test_backfill_file_close_record_tier_wins(tmp_path):
    f = _tfile(tmp_path, [_file_line(
        "asset-t-0001", 0, episode=_notier_ep(edge_id="edge-e", region_id="region-e"),
        asset_tier={"edge_id": "edge-z", "region_id": "region-z"})])
    s, out = _run(files=[f])
    rec = json.loads(out[0][2])
    assert (rec["edge_id"], rec["region_id"]) == ("edge-e", "region-e")
    assert s["tier_source"] == {"close_record": 1, "asset_record": 0}


def test_backfill_tier_is_one_whole_block_never_mixed(tmp_path):
    f = _tfile(tmp_path, [_file_line(
        "asset-t-0001", 0, episode=_notier_ep(edge_id="edge-e"),
        asset_tier={"region_id": "region-z"})])
    s, out = _run(files=[f])
    rec = json.loads(out[0][2])
    assert (rec["edge_id"], rec["region_id"]) == ("edge-e", "")
    assert s["tier_source"]["close_record"] == 1


@pytest.mark.parametrize("asset_tier", [
    "ABSENT", {}, {"edge_id": "", "region_id": ""}, "edge-a"])
def test_backfill_file_no_tier_anywhere_is_refused(tmp_path, asset_tier):
    over = {} if asset_tier != "ABSENT" else {}
    line = json.loads(_file_line("asset-t-0001", 0, episode=_notier_ep(), **over))
    if asset_tier == "ABSENT":
        del line["asset_tier"]
    else:
        line["asset_tier"] = asset_tier
    f = _tfile(tmp_path, [json.dumps(line)])
    before = _counter("backfill", "no_tier")
    s, out = _run(files=[f])
    assert s["emitted"] == 0
    assert s["refused"] == {"no_tier": 1}
    assert [t for t, _, _ in out] == [fe.WITHHELD_TOPIC]
    assert s["withheld_published"] == 1
    assert _counter("backfill", "no_tier") == before + 1
    assert s["tier_source"] == {"close_record": 0, "asset_record": 0}


def test_backfill_state_row_without_ids_refused_with_ids_emits():
    row = json.loads(_state_row("asset-t-0001", 2)["value_utf8"])
    for e in row["closed_episodes"]:
        pass
    bare = dict(row, edge_id="", region_id="")
    s, out = _run(["http://a:9070"], fetch=_fetch(
        [{"service_key": "asset-t-0001", "value_utf8": json.dumps(bare)}]))
    assert s["emitted"] == 0 and s["refused"] == {"no_tier": 2}
    s, out = _run(["http://a:9070"], fetch=_fetch([_state_row("asset-t-0001", 2)]))
    assert s["emitted"] == 2
    assert s["tier_source"] == {"close_record": 0, "asset_record": 2}


def test_backfill_dry_run_counts_no_tier_and_publishes_nothing(tmp_path):
    line = json.loads(_file_line("asset-t-0001", 0, episode=_notier_ep()))
    line["asset_tier"] = {}
    f = _tfile(tmp_path, [json.dumps(line)])
    before = _counter("backfill", "no_tier")
    s, out = _run(files=[f], dry_run=True)
    assert s["refused"] == {"no_tier": 1} and out == []
    assert _counter("backfill", "no_tier") == before


# -- a first fault after a state wipe ---------------------------------------
#
# The upgrade-time Restate wipe deletes the AssetCM record; a fresh StubCtx
# is that wiped state. The record is rebuilt by the next telemetry event, and
# its labels come from that event's provenance only (ADR-0029 s3). The ingest
# stamps the provenance from the asset's declaration, which the wipe keeps.
# So the label after a wipe is whatever the feed states now: a declared asset
# is labelled again by its first event, and an asset the feed no longer labels
# stays unlabelled however it was labelled before.

def _feed_event(nation=None, releasable=()):
    ev = _silver_event_dict(asset_id=ASSET)
    ev["provenance"].update(edgeId="edge-a", regionId="region-a")
    if nation:
        ev["provenance"]["originatorNation"] = nation
        ev["provenance"]["releasableTo"] = list(releasable)
    return ev


def _life(ctx, event, fault_code="F-1234", event_id="e1"):
    """One telemetry event, then a fault filed and closed a minute later."""
    asyncio.run(observe(ctx, event))
    _open(ctx, event_id=event_id, fault_code=fault_code)
    ctx._now_ns += 60 * 1_000_000_000
    _close(ctx)


def test_declared_asset_first_fault_after_a_wipe_is_labelled(published):
    before = StubCtx(key=ASSET, now_ns=_now_ns())
    _life(before, _feed_event("ATL"))
    assert len(_fe(published)) == 1

    wiped = StubCtx(key=ASSET, now_ns=_now_ns() + 3600 * 10**9)
    assert wiped._state == {}
    _life(wiped, _feed_event("ATL"), event_id="e2")

    got = _fe(published)
    assert len(got) == 2 and _withheld(published) == []
    rec = json.loads(got[1][2])
    assert rec["originator_nation"] == "ATL" and rec["releasable_to"] == []
    st = wiped._state["am_state"]
    assert st["originator_nation"] == "ATL" and len(st["closed_episodes"]) == 1


def test_label_the_feed_no_longer_states_is_not_carried_across_a_wipe(published):
    """An asset labelled before the wipe whose feed now carries no nation
    (no declaration at its edge, no stamp, no file row) is unlabelled after
    it: its close is withheld as unlabelled, not published under the old
    label. A last-known label left in the tier store is not a source."""
    before = StubCtx(key=ASSET, now_ns=_now_ns())
    _life(before, _feed_event("ATL"))
    assert len(_fe(published)) == 1

    wiped = StubCtx(key=ASSET, now_ns=_now_ns() + 3600 * 10**9)
    _life(wiped, _feed_event(), event_id="e2")

    assert len(_fe(published)) == 1
    w = _withheld(published)
    assert len(w) == 1 and json.loads(w[0][2])["reason"] == "unlabelled"
    assert wiped._state["am_state"]["originator_nation"] == ""


def test_declaration_after_a_refusal_labels_the_next_fault(published):
    """Undeclared: the first close is withheld. Once the declaration reaches
    the feed, the next event labels the record and the next close publishes."""
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    _life(ctx, _feed_event())
    assert _fe(published) == [] and len(_withheld(published)) == 1

    ctx._now_ns += 60 * 1_000_000_000
    _life(ctx, _feed_event("ATL"), event_id="e2")

    got = _fe(published)
    assert len(got) == 1 and len(_withheld(published)) == 1
    assert json.loads(got[0][2])["originator_nation"] == "ATL"


def _fault_wire_event(event_id="wire-1"):
    from openddil.configuration.v1 import cm_events_pb2 as cme
    evt = cme.CmEvent()
    evt.event_id = event_id
    evt.recorded_by = "operator-a"
    evt.manual_discrepancy.description = "module fault"
    evt.manual_discrepancy.severity = "MAJOR"
    evt.manual_discrepancy.source = "operator_report"
    evt.manual_discrepancy.component = "tr_module"
    evt.manual_discrepancy.fault_code = "F-1234"
    return evt.SerializeToString()


def test_fault_before_the_first_event_after_a_wipe_is_withheld(published):
    """The window between a wipe and the asset's first telemetry event: a
    raise finds no record. The filer was told 202, so the fault is kept on
    the withheld topic with its reason, and no state is set."""
    before = _counter("apply", "before_first_telemetry")
    wiped = StubCtx(key=ASSET, now_ns=_now_ns())
    _open(wiped)
    assert wiped._state == {}
    assert _fe(published) == []
    assert [p for p in published if p[0] == "asset-cm-state"] == []
    w = _withheld(published)
    assert len(w) == 1 and w[0][1] == ASSET
    obj = json.loads(w[0][2])
    assert obj["stage"] == "apply" and obj["reason"] == "before_first_telemetry"
    assert obj["labels"] is None
    assert obj["tier"] == {"edge_id": "", "region_id": ""}
    assert obj["detected_at_ns"] == wiped._now_ns
    ep = obj["episode"]
    assert ep["component"] == "tr_module" and ep["fault_code"] == "F-1234"
    assert [s["source"] for s in ep["sources"]] == ["operator_report"]
    assert ep["event_id"] == "e1" and ep["recorded_by"] == "operator-a"
    assert _counter("apply", "before_first_telemetry") == before + 1


def test_withheld_fault_has_the_id_an_accepted_raise_gets(published):
    wiped = StubCtx(key=ASSET, now_ns=_now_ns())
    _open(wiped)
    want = json.loads(_withheld(published)[0][2])["discrepancy_id"]
    known = _labelled_ctx()
    _open(known)
    got = known._state["am_state"]["manual_discrepancies"][0]["discrepancy_id"]
    assert want == got != ""


def test_unkeyed_raise_before_first_telemetry_is_withheld(published):
    wiped = StubCtx(key=ASSET, now_ns=_now_ns())
    asyncio.run(apply_cm_event(wiped, {
        "eventId": "u1", "recordedBy": "operator-a",
        "manualDiscrepancy": {"description": "unkeyed fault"},
    }))
    assert wiped._state == {}
    w = _withheld(published)
    assert len(w) == 1
    ep = json.loads(w[0][2])["episode"]
    assert ep["event_id"] == "u1" and ep["recorded_by"] == "operator-a"
    assert ep["discrepancy_id"] != ""


@pytest.mark.parametrize("make", [
    lambda: _resolve_cm_event(),
    lambda: {"eventId": "p1", "partReplaced": {"slotId": "s1", "newCiId": "c1"}},
])
def test_other_cm_events_before_first_telemetry_are_still_dropped(
        published, caplog, make):
    wiped = StubCtx(key=ASSET, now_ns=_now_ns())
    with caplog.at_level("WARNING"):
        asyncio.run(apply_cm_event(wiped, make()))
    assert wiped._state == {}
    assert published == []
    assert f"Dropping CM event for unknown asset {ASSET}" in caplog.text


def test_withheld_fault_is_not_republished_on_replay(published):
    first = JournalCtx(ASSET, _now_ns())
    _open(first)
    assert len(_withheld(published)) == 1
    retry = JournalCtx(ASSET, _now_ns(), journal=first.journal)
    _open(retry)
    assert len(_withheld(published)) == 1


def test_first_telemetry_after_a_withheld_fault_is_first_seen(published):
    ctx = StubCtx(key=ASSET, now_ns=_now_ns())
    _open(ctx)
    assert ctx._state == {}
    asyncio.run(observe(ctx, _feed_event("ATL")))
    st = ctx._state["am_state"]
    assert st["manual_discrepancies"] == []
    assert st["originator_nation"] == "ATL"
    # A second filing opens the episode normally; its close is published.
    _open(ctx, event_id="e2")
    assert len(ctx._state["am_state"]["manual_discrepancies"]) == 1
    ctx._now_ns += 60 * 1_000_000_000
    _close(ctx)
    assert len(_fe(published)) == 1
    assert len(_withheld(published)) == 1


def test_protobuf_fault_before_first_telemetry_is_withheld(published):
    wiped = StubCtx(key=ASSET, now_ns=_now_ns())
    asyncio.run(apply_cm_event(wiped, _fault_wire_event()))
    assert wiped._state == {}
    w = _withheld(published)
    assert len(w) == 1
    ep = json.loads(w[0][2])["episode"]
    assert ep["event_id"] == "wire-1" and ep["recorded_by"] == "operator-a"
    assert ep["component"] == "tr_module" and ep["fault_code"] == "F-1234"


# -- condition and usage frozen at open (ADR-0051 section 2) ----------------

CONTEXT_GOLDEN = (Path(__file__).parent / "golden"
                  / "failure_episode_record_with_context.json")
_LBL = {"originator_nation": "ATL", "releasable_to": ["BDR"]}
STORED_CONDITION = {
    "read_at_ns": 1700000100000000000,
    "windows": {"status": "copied", "source_label": dict(_LBL), "values": {
        "computed_at": "2023-11-14T22:14:30.000000+00:00",
        "window_duration_seconds": 300,
        "fluid_trends": {"hydraulic": {"slope": -0.5, "last": 81.25}},
        "consumable_trends": {},
        "component_wear_trends": {"tr_module": {"slope": 0.125, "last": 0.75}}}},
    "latest": {"status": "copied", "source_label": dict(_LBL), "values": {
        "last_sample_at": "2023-11-14T22:14:59.500000+00:00",
        "posture_status": "emplaced",
        "posture_since": "2023-11-14T21:00:00.000000+00:00",
        "power_state": "on",
        "health_state": "degraded"}},
}
STORED_USAGE = {
    "read_at_ns": 1700000100000000000,
    "as_of_ns": 1700000100000000000,
    "meters": {
        "count:rounds": {"status": "read", "value": 40,
                         "source_labels": [dict(_LBL)], "more_labels": False},
        "count:moves": {"status": "read", "value": 3,
                        "source_labels": [dict(_LBL)], "more_labels": False}},
}
_BANNED_KEYS = (b"source_label", b"source_labels", b"more_labels")


def _with_context(cond=None, usage=None, **over):
    return _episode(
        condition_ref=copy.deepcopy(STORED_CONDITION if cond is None else cond),
        usage_at_open=copy.deepcopy(STORED_USAGE if usage is None else usage),
        **over)


def _build(ep, labels=LABELS):
    value, refusal = fe.build_record(ASSET, labels, TIER, ep)
    assert refusal is None
    return value


def test_context_contract_file():
    assert _build(_with_context()) == CONTEXT_GOLDEN.read_bytes()


def test_old_golden_unchanged_and_keys_absent_without_context():
    value = _build(_episode())
    assert value == GOLDEN.read_bytes()
    assert b"condition_ref" not in value and b"usage_at_open" not in value
    for key in ("condition_ref", "usage_at_open"):
        assert key not in json.loads(_build(_episode(**{key: None})))


def _mut_cond(**part_over):
    c = copy.deepcopy(STORED_CONDITION)
    c["windows"].update(part_over)
    return c


def _mut_usage(meter="count:rounds", **over):
    u = copy.deepcopy(STORED_USAGE)
    u["meters"][meter].update(over)
    return u


def _assert_clean(value):
    for k in _BANNED_KEYS:
        assert k not in value


def _others_untouched_cond(obj):
    assert obj["condition_ref"]["latest"]["status"] == "copied"
    assert obj["usage_at_open"]["meters"]["count:rounds"]["status"] == "read"
    assert obj["usage_at_open"]["meters"]["count:moves"]["status"] == "read"


def test_label_equal_gives_values_and_no_source_keys():
    value = _build(_with_context())
    _assert_clean(value)
    obj = json.loads(value)
    assert obj["condition_ref"]["windows"] == {
        "status": "copied", "values": STORED_CONDITION["windows"]["values"]}
    assert obj["usage_at_open"]["meters"]["count:rounds"] == {
        "status": "read", "value": 40}


_WITHHELD = {"status": "withheld", "reason": "label_differs"}


@pytest.mark.parametrize("label", [
    {"originator_nation": "CCC", "releasable_to": ["BDR"]},
    {"originator_nation": None, "releasable_to": ["BDR"]},
    {"originator_nation": "ATL", "releasable_to": ["BDR", "DDD"]},
    {"originator_nation": "ATL", "releasable_to": []},
])
def test_window_label_differs_withholds_that_part_only(label):
    value = _build(_with_context(cond=_mut_cond(source_label=label)))
    _assert_clean(value)
    obj = json.loads(value)
    assert obj["condition_ref"]["windows"] == _WITHHELD
    _others_untouched_cond(obj)
    assert fe.withheld_parts(LABELS, _with_context(
        cond=_mut_cond(source_label=label))) == ["condition_ref.windows"]


def test_same_set_other_order_with_repeat_is_equal():
    labels = {"originator_nation": "ATL", "releasable_to": ["DDD", "BDR", "BDR"]}
    src = {"originator_nation": "ATL", "releasable_to": ["BDR", "DDD"]}
    value = _build(_with_context(cond=_mut_cond(source_label=src)), labels)
    _assert_clean(value)
    assert json.loads(value)["condition_ref"]["windows"]["status"] == "copied"


_NO_FURTHER = {"originator_nation": "ATL", "releasable_to": []}


@pytest.mark.parametrize("src", [
    {"originator_nation": "ATL", "releasable_to": None},
    {"originator_nation": "ATL"},
    {"originator_nation": "", "releasable_to": []},
    {"originator_nation": None, "releasable_to": []},
])
def test_source_without_a_declared_release_list_equals_no_record(src):
    # A record released to nobody further carries []. A source row whose
    # release list was never declared is not that: nothing of it leaves.
    cond = _mut_cond(source_label=src)
    value = _build(_with_context(cond=cond), _NO_FURTHER)
    _assert_clean(value)
    obj = json.loads(value)
    assert obj["releasable_to"] == []
    assert obj["condition_ref"]["windows"] == _WITHHELD
    usage = _mut_usage(source_labels=[dict(_NO_FURTHER), src])
    meters = json.loads(_build(_with_context(usage=usage), _NO_FURTHER))[
        "usage_at_open"]["meters"]
    assert meters["count:rounds"] == _WITHHELD


def test_source_declared_empty_equals_a_record_released_no_further():
    cond = copy.deepcopy(STORED_CONDITION)
    cond["windows"]["source_label"] = dict(_NO_FURTHER)
    cond["latest"]["source_label"] = dict(_NO_FURTHER)
    usage = _mut_usage(source_labels=[dict(_NO_FURTHER)])
    usage["meters"]["count:moves"]["source_labels"] = [dict(_NO_FURTHER)]
    obj = json.loads(_build(_with_context(cond=cond, usage=usage), _NO_FURTHER))
    assert obj["condition_ref"]["windows"]["status"] == "copied"
    assert obj["condition_ref"]["latest"]["status"] == "copied"
    assert obj["usage_at_open"]["meters"]["count:rounds"]["status"] == "read"


@pytest.mark.parametrize("rel", [5, True, "BDR", {"BDR": 1}, [1], ["BDR", 1],
                                 [None], [["BDR"]]])
def test_source_release_list_of_another_shape_is_withheld_not_raised(rel):
    src = {"originator_nation": "ATL", "releasable_to": rel}
    for record_rel in (["BDR"], ["1"], ["B", "D", "R"], ["None"], []):
        labels = {"originator_nation": "ATL", "releasable_to": record_rel}
        obj = json.loads(_build(_with_context(
            cond=_mut_cond(source_label=src),
            usage=_mut_usage(source_labels=[src])), labels))
        assert obj["condition_ref"]["windows"] == _WITHHELD
        assert obj["usage_at_open"]["meters"]["count:rounds"] == _WITHHELD
        assert fe.withheld_parts(labels, _with_context(
            cond=_mut_cond(source_label=src)))[0] == "condition_ref.windows"


def test_record_release_list_holding_a_non_string_withholds_every_part():
    labels = {"originator_nation": "ATL", "releasable_to": ["BDR", 7]}
    src = {"originator_nation": "ATL", "releasable_to": ["7", "BDR"]}
    cond = copy.deepcopy(STORED_CONDITION)
    cond["windows"]["source_label"] = dict(src)
    obj = json.loads(_build(_with_context(cond=cond), labels))
    assert obj["condition_ref"]["windows"] == _WITHHELD
    assert obj["condition_ref"]["latest"] == _WITHHELD


def test_meter_one_label_differs_withholds_that_meter_only():
    other = {"originator_nation": "CCC", "releasable_to": ["BDR"]}
    usage = _mut_usage(source_labels=[dict(_LBL), other])
    value = _build(_with_context(usage=usage))
    _assert_clean(value)
    meters = json.loads(value)["usage_at_open"]["meters"]
    assert meters["count:rounds"] == _WITHHELD
    assert meters["count:moves"] == {"status": "read", "value": 3}
    assert json.loads(value)["condition_ref"]["windows"]["status"] == "copied"


def test_meter_more_labels_withholds():
    value = _build(_with_context(usage=_mut_usage("count:moves", more_labels=True)))
    _assert_clean(value)
    meters = json.loads(value)["usage_at_open"]["meters"]
    assert meters["count:moves"] == _WITHHELD
    assert meters["count:rounds"]["status"] == "read"


def test_meter_empty_source_labels_passes():
    value = _build(_with_context(usage=_mut_usage(source_labels=[])))
    _assert_clean(value)
    assert json.loads(value)["usage_at_open"]["meters"]["count:rounds"] == {
        "status": "read", "value": 40}


_MAL = {"status": "not_read", "reason": "malformed"}


@pytest.mark.parametrize("bad", [[], "x", 7, {"status": "weird"},
                                 {"status": "copied", "source_label": dict(_LBL)},
                                 {"status": "not_read", "reason": "other"}])
def test_malformed_part_is_malformed_for_that_part_only(bad):
    cond = copy.deepcopy(STORED_CONDITION)
    cond["windows"] = bad
    obj = json.loads(_build(_with_context(cond=cond)))
    assert obj["condition_ref"]["windows"] == _MAL
    _others_untouched_cond(obj)


@pytest.mark.parametrize("over", [{"value": -1}, {"value": True},
                                  {"value": "4"}, {"status": "weird"},
                                  {"source_labels": "x"}, {"more_labels": 0}])
@pytest.mark.parametrize("key", ["usage_at_open", "usage_at_close"])
def test_malformed_meter_is_malformed_for_that_meter_only(over, key):
    ep = _with_context(usage=_mut_usage(**over))
    ep["usage_at_close"] = copy.deepcopy(ep["usage_at_open"])
    obj = json.loads(_build(ep))
    assert obj[key]["meters"]["count:rounds"] == _MAL
    assert obj[key]["meters"]["count:moves"]["status"] == "read"
    assert obj["condition_ref"]["windows"]["status"] == "copied"


# The comparison is exact: no case folding, no trimming, and an entry that
# is the empty string is an entry. Each of these source labels differs from
# the record's ATL / ["BDR"].
@pytest.mark.parametrize("label", [
    {"originator_nation": "atl", "releasable_to": ["BDR"]},
    {"originator_nation": "ATL", "releasable_to": ["bdr"]},
    {"originator_nation": " ATL", "releasable_to": ["BDR"]},
    {"originator_nation": "ATL ", "releasable_to": ["BDR"]},
    {"originator_nation": "ATL", "releasable_to": ["BDR "]},
    {"originator_nation": "ATL", "releasable_to": [" BDR"]},
    {"originator_nation": "ATL", "releasable_to": ["BDR", ""]},
    {"originator_nation": "ATL", "releasable_to": [""]},
])
def test_label_case_whitespace_and_empty_entry_differ(label):
    obj = json.loads(_build(_with_context(cond=_mut_cond(source_label=label))))
    assert obj["condition_ref"]["windows"] == _WITHHELD
    _others_untouched_cond(obj)
    usage = _mut_usage(source_labels=[dict(label)])
    obj = json.loads(_build(_with_context(usage=usage)))
    assert obj["usage_at_open"]["meters"]["count:rounds"] == _WITHHELD


def test_empty_string_entry_is_not_the_empty_list():
    # A record released to nobody further ([]) against a source row whose
    # list holds one empty string, and the reverse.
    nobody = {"originator_nation": "ATL", "releasable_to": []}
    blank = {"originator_nation": "ATL", "releasable_to": [""]}
    for rec, src in ((nobody, blank), (blank, nobody)):
        obj = json.loads(_build(
            _with_context(cond=_mut_cond(source_label=dict(src))), labels=rec))
        assert obj["condition_ref"]["windows"] == _WITHHELD
    obj = json.loads(_build(
        _with_context(cond=_mut_cond(source_label=dict(nobody))), labels=nobody))
    assert obj["condition_ref"]["windows"]["status"] == "copied"


@pytest.mark.parametrize("rec,src", [
    (["BDR", "DDD"], ["BDR"]),           # source is a subset of the record
    (["BDR"], ["BDR", "DDD"]),           # source is a superset
    (["BDR", "DDD"], ["BDR", "EEE"]),    # they overlap
    (["BDR"], []),
    ([], ["BDR"]),
])
def test_subset_and_superset_release_lists_differ(rec, src):
    labels = {"originator_nation": "ATL", "releasable_to": rec}
    source = {"originator_nation": "ATL", "releasable_to": src}
    obj = json.loads(_build(
        _with_context(cond=_mut_cond(source_label=dict(source)),
                      usage=_mut_usage(source_labels=[dict(source)])),
        labels=labels))
    assert obj["condition_ref"]["windows"] == _WITHHELD
    assert obj["usage_at_open"]["meters"]["count:rounds"] == _WITHHELD


def test_release_list_order_and_repeats_do_not_differ():
    labels = {"originator_nation": "ATL", "releasable_to": ["DDD", "BDR"]}
    source = {"originator_nation": "ATL", "releasable_to": ["BDR", "DDD", "BDR"]}
    obj = json.loads(_build(
        _with_context(cond=_mut_cond(source_label=source)), labels=labels))
    assert obj["condition_ref"]["windows"]["status"] == "copied"


_TOO_LARGE = {"status": "not_read", "reason": "too_large"}


def _over_size(label):
    part = {"status": "not_read", "reason": "too_large"}
    if label is not _ABSENT:
        part["source_label"] = label
    cond = copy.deepcopy(STORED_CONDITION)
    cond["windows"] = part
    return cond


_ABSENT = object()


def test_over_size_part_with_the_records_label_says_too_large():
    value = _build(_with_context(cond=_over_size(dict(_LBL))))
    _assert_clean(value)
    obj = json.loads(value)
    assert obj["condition_ref"]["windows"] == _TOO_LARGE
    _others_untouched_cond(obj)


# That a source row is over the cap is read from that row, so it is told
# only under the row's label. With a differing label, or none to compare,
# the part reads exactly as any other withheld part.
@pytest.mark.parametrize("label", [
    {"originator_nation": "CCC", "releasable_to": ["BDR"]},
    {"originator_nation": "ATL", "releasable_to": ["BDR", "DDD"]},
    {"originator_nation": "ATL", "releasable_to": []},
    {"originator_nation": "ATL", "releasable_to": None},
    {"originator_nation": None, "releasable_to": ["BDR"]},
    {"originator_nation": "atl", "releasable_to": ["BDR"]},
    {},
    None,
    "ATL",
    [dict(_LBL)],
    _ABSENT,
])
def test_over_size_part_with_a_differing_label_is_withheld(label):
    ep = _with_context(cond=_over_size(label))
    value = _build(ep)
    _assert_clean(value)
    obj = json.loads(value)
    assert obj["condition_ref"]["windows"] == _WITHHELD
    assert b"too_large" not in value
    _others_untouched_cond(obj)
    assert fe.withheld_parts(LABELS, ep) == ["condition_ref.windows"]


def test_over_size_and_copied_parts_are_withheld_alike():
    other = {"originator_nation": "CCC", "releasable_to": ["BDR"]}
    big = json.loads(_build(_with_context(cond=_over_size(dict(other)))))
    small = json.loads(_build(_with_context(cond=_mut_cond(source_label=dict(other)))))
    assert big == small


@pytest.mark.parametrize("junk", [[], "s", 5, {}, {"meters": []}])
def test_malformed_whole_values_never_raise(junk):
    obj = json.loads(_build(_episode(condition_ref=junk, usage_at_open=junk)))
    assert obj["condition_ref"]["windows"] == _MAL
    assert obj["usage_at_open"]["meters"]["count:moves"] == _MAL
    assert obj["condition_ref"]["read_at_ns"] == 0
    assert obj["usage_at_open"]["as_of_ns"] == 0


def test_passthrough_forms_and_ns_fallback():
    cond = {"read_at_ns": True,
            "windows": {"status": "no_row"},
            "latest": {"status": "not_read", "reason": "store_error"}}
    usage = {"read_at_ns": -4, "as_of_ns": "9", "meters": {
        "count:rounds": {"status": "not_read", "reason": "store_error"},
        "count:moves": {"status": "not_read", "reason": "too_large"}}}
    obj = json.loads(_build(_episode(condition_ref=cond, usage_at_open=usage)))
    assert obj["condition_ref"] == {
        "read_at_ns": 0, "windows": {"status": "no_row"},
        "latest": {"status": "not_read", "reason": "store_error"}}
    assert obj["usage_at_open"]["read_at_ns"] == 0
    assert obj["usage_at_open"]["as_of_ns"] == 0
    assert obj["usage_at_open"]["meters"]["count:rounds"] == {
        "status": "not_read", "reason": "store_error"}
    assert obj["usage_at_open"]["meters"]["count:moves"] == _MAL


def test_withheld_parts_order_and_counter(published, caplog):
    other = {"originator_nation": "CCC", "releasable_to": []}
    cond = copy.deepcopy(STORED_CONDITION)
    cond["windows"]["source_label"] = dict(other)
    cond["latest"]["source_label"] = dict(other)
    usage = copy.deepcopy(STORED_USAGE)
    usage["meters"]["count:rounds"]["more_labels"] = True
    usage["meters"]["count:moves"]["source_labels"] = [dict(other)]
    ep = _episode(condition_ref=cond, usage_at_open=usage)
    names = ["condition_ref.windows", "condition_ref.latest",
             "usage_at_open.count:rounds", "usage_at_open.count:moves"]
    assert fe.withheld_parts(LABELS, ep) == names
    assert fe.withheld_parts(LABELS, _episode()) == []
    assert fe.withheld_parts(LABELS, _with_context()) == []

    from metrics import cm_failure_episode_part_withheld_total as ctr

    def val(n):
        return ctr.labels(part=n)._value.get()
    before = {n: val(n) for n in names}
    ctx = _labelled_ctx()
    record = asset_cm._dict_to_record(ctx._state["am_state"])
    closed = asset_cm._closed_from_dict(ep)
    with caplog.at_level("WARNING"):
        asyncio.run(asset_cm._emit_failure_episode(ctx, record, closed))
    assert {n: val(n) - before[n] for n in names} == {n: 1 for n in names}
    line = [r.getMessage() for r in caplog.records
            if "failure_episode_part_withheld" in r.getMessage()]
    assert len(line) == 1 and ASSET in line[0] and ep["discrepancy_id"] in line[0]
    assert "CCC" not in line[0]


# -- usage read when the episode closed (ADR-0051 section 3) ---------------

CLOSE_GOLDEN = (Path(__file__).parent / "golden"
                / "failure_episode_record_with_close_usage.json")
STORED_USAGE_CLOSE = {
    "read_at_ns": 1700000200500000000,
    "as_of_ns": 1700000200000000000,
    "meters": {
        "count:rounds": {"status": "read", "value": 52,
                         "source_labels": [dict(_LBL)], "more_labels": False},
        "count:moves": {"status": "read", "value": 5,
                        "source_labels": [dict(_LBL)], "more_labels": False}},
}


def _with_close(close=None, **over):
    return _with_context(
        usage_at_close=copy.deepcopy(
            STORED_USAGE_CLOSE if close is None else close), **over)


def _close_meters(ep, labels=LABELS):
    return json.loads(_build(ep, labels))["usage_at_close"]["meters"]


def _close_usage(**over):
    u = copy.deepcopy(STORED_USAGE_CLOSE)
    u["meters"]["count:rounds"].update(over)
    return u


def test_close_usage_wire_form():
    value = _build(_with_close())
    _assert_clean(value)
    assert json.loads(value)["usage_at_close"] == {
        "read_at_ns": 1700000200500000000, "as_of_ns": 1700000200000000000,
        "meters": {"count:rounds": {"status": "read", "value": 52},
                   "count:moves": {"status": "read", "value": 5}}}


def test_close_usage_contract_file():
    assert _build(_with_close()) == CLOSE_GOLDEN.read_bytes()


def test_no_close_usage_means_no_key_and_the_same_bytes():
    assert b"usage_at_close" not in _build(_with_context())
    assert _build(_with_context(usage_at_close=None)) == CONTEXT_GOLDEN.read_bytes()
    assert _build(_episode(usage_at_close=None)) == GOLDEN.read_bytes()


@pytest.mark.parametrize("label", [
    {"originator_nation": "CCC", "releasable_to": ["BDR"]},
    {"originator_nation": "ATL", "releasable_to": ["BDR", "DDD"]},
    {"originator_nation": "ATL", "releasable_to": []},
    {"originator_nation": "atl", "releasable_to": ["BDR"]},
])
def test_close_meter_label_differs_is_withheld_with_reason(label):
    ep = _with_close(close=_close_usage(source_labels=[dict(label)]))
    value = _build(ep)
    _assert_clean(value)
    meters = _close_meters(ep)
    assert meters["count:rounds"] == _WITHHELD
    assert meters["count:moves"] == {"status": "read", "value": 5}
    assert fe.withheld_parts(LABELS, ep) == ["usage_at_close.count:rounds"]


@pytest.mark.parametrize("src", [
    {"originator_nation": "ATL", "releasable_to": None},
    {"originator_nation": "ATL"},
])
def test_close_undeclared_source_row_is_never_released(src):
    ep = _with_close(close=_close_usage(source_labels=[dict(src)]))
    assert _close_meters(ep, _NO_FURTHER)["count:rounds"] == _WITHHELD


def test_close_not_read_meter_passes_as_not_read():
    close = copy.deepcopy(STORED_USAGE_CLOSE)
    close["meters"]["count:rounds"] = {"status": "not_read",
                                       "reason": "store_error"}
    ep = _with_close(close=close)
    assert _close_meters(ep)["count:rounds"] == {
        "status": "not_read", "reason": "store_error"}
    assert fe.withheld_parts(LABELS, ep) == []


@pytest.mark.parametrize("over", [{"value": -1}, {"value": True},
                                  {"status": "weird"}])
def test_close_bad_meter_is_malformed(over):
    meters = _close_meters(_with_close(close=_close_usage(**over)))
    assert meters["count:rounds"] == _MAL
    assert meters["count:moves"]["status"] == "read"


@pytest.mark.parametrize("junk", [[], "s", 5, {}, {"meters": []}])
def test_close_malformed_whole_value_never_raises(junk):
    obj = json.loads(_build(_episode(usage_at_close=junk)))
    assert obj["usage_at_close"]["meters"]["count:moves"] == _MAL
    assert obj["usage_at_close"]["meters"]["count:rounds"] == _MAL
    assert obj["usage_at_close"]["read_at_ns"] == 0
    assert obj["usage_at_close"]["as_of_ns"] == 0


def test_withheld_parts_names_close_meters_after_the_open_names():
    other = [{"originator_nation": "CCC", "releasable_to": []}]
    usage = _mut_usage(source_labels=other)
    usage["meters"]["count:moves"]["source_labels"] = other
    close = copy.deepcopy(STORED_USAGE_CLOSE)
    close["meters"]["count:rounds"]["source_labels"] = other
    close["meters"]["count:moves"]["source_labels"] = other
    ep = _with_close(close=close, usage=usage)
    assert fe.withheld_parts(LABELS, ep) == [
        "usage_at_open.count:rounds", "usage_at_open.count:moves",
        "usage_at_close.count:rounds", "usage_at_close.count:moves"]


# -- the open path ----------------------------------------------------------

_STORE_RESULT = {
    "windows": {"status": "copied", "source_label": dict(_LBL),
                "values": {"computed_at": None, "window_duration_seconds": 300,
                           "fluid_trends": {}, "consumable_trends": {},
                           "component_wear_trends": {}}},
    "latest": {"status": "no_row"},
    "meters": {
        "count:rounds": {"status": "read", "value": 7,
                         "source_labels": [dict(_LBL)], "more_labels": False},
        "count:moves": {"status": "read", "value": 2,
                        "source_labels": [], "more_labels": False}},
}


@pytest.fixture
def store(monkeypatch):
    monkeypatch.delenv("PGHOST", raising=False)
    calls: list[tuple] = []
    box = {"result": _STORE_RESULT, "error": None}

    async def fake(dsn, asset_id, as_of_ns, meters=asset_cm.READABLE_METERS):
        calls.append((dsn, asset_id, as_of_ns))
        if box["error"] is not None:
            raise box["error"]
        return copy.deepcopy(box["result"])

    async def no_close_read(dsn, asset_id, as_of_ns, meters=asset_cm.READABLE_METERS):
        # These tests are about the open. The close read gets a refusal
        # here, so no test in this file reaches a real driver or a name
        # lookup; test_asset_cm.py covers the close read with its own fake.
        raise OSError("no store in this test")

    monkeypatch.setattr(asset_cm, "read_open_context", fake)
    monkeypatch.setattr(asset_cm, "read_usage", no_close_read)
    yield calls, box
    asset_cm.set_store_dsn(None)


def _store_ctx():
    ctx = _labelled_ctx()          # before the store is on: observe reads it
    asset_cm.set_store_dsn("postgresql://u:p@store.invalid/db")
    return ctx


def _context_entry(ctx):
    (entry,) = ctx._state["am_state"]["episode_context"].values()
    return entry


def test_open_freezes_condition_and_usage(store):
    calls, _ = store
    ctx = _store_ctx()
    _open(ctx)
    entry = _context_entry(ctx)
    now = entry["detected_at_ns"]
    assert calls == [("postgresql://u:p@store.invalid/db", ASSET, now)]
    assert entry["condition_ref"] == {
        "read_at_ns": now, "windows": _STORE_RESULT["windows"],
        "latest": _STORE_RESULT["latest"]}
    assert entry["usage_at_open"] == {
        "read_at_ns": now, "as_of_ns": now, "meters": _STORE_RESULT["meters"]}
    assert any(l == "freeze-condition-and-usage-at-open" for l, _ in ctx.runs)


def test_second_report_and_mod_applied_never_read_again(store):
    calls, _ = store
    ctx = _store_ctx()
    _open(ctx)
    before = copy.deepcopy(_context_entry(ctx))
    ctx._now_ns += 10**9
    _open(ctx, event_id="e2")                      # a second source, same episode
    asyncio.run(apply_cm_event(ctx, {"modApplied": {"modId": "MWO-X"}}))
    assert len(calls) == 1
    assert _context_entry(ctx)["condition_ref"] == before["condition_ref"]
    assert _context_entry(ctx)["usage_at_open"] == before["usage_at_open"]


def test_reader_error_opens_anyway_with_not_read(store, caplog):
    calls, box = store
    box["error"] = RuntimeError("password=hunter2 host=db.internal")
    ctx = _store_ctx()
    with caplog.at_level("WARNING"):
        _open(ctx)
    st = ctx._state["am_state"]
    assert len(st["manual_discrepancies"]) == 1
    nr = {"status": "not_read", "reason": "store_error"}
    entry = _context_entry(ctx)
    assert entry["condition_ref"]["windows"] == nr
    assert entry["condition_ref"]["latest"] == nr
    assert entry["usage_at_open"]["meters"] == {"count:rounds": nr, "count:moves": nr}
    assert "episode_condition_read_failed" in caplog.text
    assert "RuntimeError" in caplog.text
    assert "hunter2" not in caplog.text and "db.internal" not in caplog.text
    assert len(calls) == 1


def test_no_store_reads_nothing_and_record_has_no_keys(published, monkeypatch):
    monkeypatch.delenv("PGHOST", raising=False)
    asset_cm.set_store_dsn(None)
    called = []

    async def fake(*a):
        called.append(a)
        raise AssertionError("must not be read")

    monkeypatch.setattr(asset_cm, "read_open_context", fake)
    ctx = _labelled_ctx()
    _open(ctx)
    entry = _context_entry(ctx)
    assert entry["condition_ref"] is None and entry["usage_at_open"] is None
    ctx._now_ns += 60 * 10**9
    _close(ctx)
    assert called == []
    (rec,) = _fe(published)
    assert b"condition_ref" not in rec[2] and b"usage_at_open" not in rec[2]


def test_close_carries_both_and_round_trips(store, published):
    ctx = _store_ctx()
    _open(ctx)
    d = ctx._state["am_state"]
    want_cond = copy.deepcopy(_context_entry(ctx)["condition_ref"])
    want_use = copy.deepcopy(_context_entry(ctx)["usage_at_open"])
    for _ in range(2):
        d = asset_cm._record_to_dict(asset_cm._dict_to_record(d))
    (entry,) = d["episode_context"].values()
    assert entry["condition_ref"] == want_cond and entry["usage_at_open"] == want_use
    ctx._now_ns += 60 * 10**9
    _close(ctx)
    st = ctx._state["am_state"]
    (closed,) = st["closed_episodes"]
    assert closed["condition_ref"] == want_cond and closed["usage_at_open"] == want_use
    (rec,) = _fe(published)
    want, _ = fe.build_record(ASSET, LABELS, TIER, closed)
    assert rec[2] == want
    obj = json.loads(rec[2])
    assert "condition_ref" in obj and "usage_at_open" in obj
    for _ in range(2):
        st = asset_cm._record_to_dict(asset_cm._dict_to_record(st))
    assert st["closed_episodes"][0]["condition_ref"] == want_cond
    assert st["closed_episodes"][0]["usage_at_open"] == want_use


def test_replaying_the_open_does_not_read_twice(store):
    calls, _ = store
    base = _labelled_ctx()
    asset_cm.set_store_dsn("postgresql://u:p@store.invalid/db")
    before = copy.deepcopy(base._state)
    first = JournalCtx(ASSET, base._now_ns)
    first._state = copy.deepcopy(before)
    asyncio.run(apply_cm_event(first, _episode_cm_event(
        event_id="e1", recorded_by="operator-a", source="operator_report",
        component="tr_module", fault_code="F-1234")))
    retry = JournalCtx(ASSET, base._now_ns, journal=first.journal)
    retry._state = copy.deepcopy(before)
    asyncio.run(apply_cm_event(retry, _episode_cm_event(
        event_id="e1", recorded_by="operator-a", source="operator_report",
        component="tr_module", fault_code="F-1234")))
    assert len(calls) == 1
    assert _context_entry(retry)["condition_ref"] == _context_entry(first)["condition_ref"]


def test_backfill_matches_live_emit_with_context(store, published):
    ctx = _store_ctx()
    _open(ctx)
    ctx._now_ns += 60 * 10**9
    _close(ctx)
    (live,) = _fe(published)
    st = copy.deepcopy(ctx._state["am_state"])
    row = {"service_key": ASSET, "value_utf8": json.dumps(st)}
    _, out = _run(["http://admin-a:9070"], fetch=_fetch([row]))
    (back,) = [o for o in out if o[0] == fe.TOPIC]
    assert back[2] == live[2]
    assert b"condition_ref" in back[2]


# -- usage meters declared per platform variant -----------------------------

from usage_meters.loader import UsageMeters
from metrics import cm_episode_usage_not_declared_total as _nd_counter
from metrics import cm_episode_usage_not_read_total as _nr_counter

_NR_STORE = {"status": "not_read", "reason": "store_error"}
_NR_NO_READER = {"status": "not_read", "reason": "no_reader"}


def _counter_value(at, reason):
    return _nd_counter.labels(at=at, reason=reason)._value.get()


def _nr_value(at, reason):
    return _nr_counter.labels(at=at, reason=reason)._value.get()


@pytest.fixture
def declared(monkeypatch):
    """Records the meters each read is asked for. Both reads are patched, so
    nothing reaches a driver or a name lookup. The fakes answer for the kinds
    asked, from the fixed meter shapes below."""
    monkeypatch.delenv("PGHOST", raising=False)
    box = {"open": [], "close": [], "error": None}
    shapes = {
        "count:rounds": _STORE_RESULT["meters"]["count:rounds"],
        "count:moves": _STORE_RESULT["meters"]["count:moves"]}

    async def open_read(dsn, asset_id, as_of_ns, meters=asset_cm.READABLE_METERS):
        box["open"].append(tuple(meters))
        if box["error"] is not None:
            raise box["error"]
        out = copy.deepcopy(_STORE_RESULT)
        out["meters"] = {k: copy.deepcopy(shapes[k]) for k in meters}
        return out

    async def close_read(dsn, asset_id, as_of_ns, meters=asset_cm.READABLE_METERS):
        box["close"].append(tuple(meters))
        if box["error"] is not None:
            raise box["error"]
        return {"meters": {k: copy.deepcopy(shapes[k]) for k in meters}}

    monkeypatch.setattr(asset_cm, "read_open_context", open_read)
    monkeypatch.setattr(asset_cm, "read_usage", close_read)
    yield box
    asset_cm.set_store_dsn(None)
    asset_cm.set_usage_meters(None)


def _variant_of(ctx):
    bid = ctx._state["am_state"]["baseline_id"]
    return asset_cm._baseline_by_id(bid).platform_variant


def _declare(ctx, kinds, variant=None):
    """Install declarations for the asset's variant (or the named one)."""
    variant = variant or _variant_of(ctx)
    asset_cm.set_usage_meters(UsageMeters({variant: tuple(kinds)}))


def _closed(ctx):
    (closed,) = ctx._state["am_state"]["closed_episodes"]
    return closed


def _open_close(ctx):
    _open(ctx)
    ctx._now_ns += 60 * 10**9
    _close(ctx)
    return _closed(ctx)


def _emitted_usage(published, key):
    (rec,) = _fe(published)
    return json.loads(rec[2])[key]


def test_both_kinds_declared_is_byte_identical_to_no_declarations(
        declared, published):
    ctx = _store_ctx()
    c1 = _open_close(ctx)
    base_state = copy.deepcopy(ctx._state["am_state"])
    base_rec = _fe(published)[0][2]
    published.clear()
    asset_cm.set_store_dsn(None)       # observe reads the store when it is on
    ctx2 = _store_ctx()
    _declare(ctx2, ("count:moves", "count:rounds"))
    c2 = _open_close(ctx2)
    assert c2 == c1
    assert ctx2._state["am_state"] == base_state
    assert _fe(published)[0][2] == base_rec
    assert "status" not in c2["usage_at_open"]
    assert declared["open"] == [("count:rounds", "count:moves")] * 2
    assert declared["close"] == [("count:rounds", "count:moves")] * 2


def test_only_rounds_declared(declared, published):
    ctx = _store_ctx()
    _declare(ctx, ("count:rounds",))
    closed = _open_close(ctx)
    assert declared["open"] == [("count:rounds",)]
    assert declared["close"] == [("count:rounds",)]
    assert list(closed["usage_at_open"]["meters"]) == ["count:rounds"]
    assert list(closed["usage_at_close"]["meters"]) == ["count:rounds"]
    for key in ("usage_at_open", "usage_at_close"):
        assert list(_emitted_usage(published, key)["meters"]) == ["count:rounds"]


def _no_meter_counts():
    """Both counters, every reason, both ends."""
    out = {}
    for at in ("open", "close"):
        for r in ("none_listed", "variant_not_listed", "variant_unknown"):
            out[("not_declared", at, r)] = _counter_value(at, r)
            out[("not_read", at, r)] = _nr_value(at, r)
    return out


def _no_meter_episode(declared, published, ctx, want_status, want_reason):
    """Open and close with no meter kind to read, and check everything the
    three reasons share. Returns the closed episode and the two wire forms."""
    closed = _open_close(ctx)
    now = closed["detected_at_ns"]
    assert closed["usage_at_open"]["read_at_ns"] == now
    assert closed["usage_at_open"]["as_of_ns"] == now
    assert closed["usage_at_close"]["read_at_ns"] == closed["cleared_at_ns"]
    assert closed["usage_at_close"]["as_of_ns"] == closed["cleared_at_ns"]
    # The condition is still read at open; the store is not asked for a meter.
    assert closed["condition_ref"]["windows"] == _STORE_RESULT["windows"]
    assert declared["open"] == [()]
    assert declared["close"] == []
    assert sum(1 for l, _ in ctx.runs
               if l == "freeze-condition-and-usage-at-open") == 1
    assert sum(1 for l, _ in ctx.runs if l == "read-usage-at-close") == 1
    wires = [_emitted_usage(published, k)
             for k in ("usage_at_open", "usage_at_close")]
    for stored, wire in zip(
            (closed["usage_at_open"], closed["usage_at_close"]), wires):
        # No meter key at all: a missing meter is not a zero.
        assert stored["meters"] == {} and wire["meters"] == {}
        assert stored["status"] == want_status
        assert stored.get("reason") == want_reason
        # The status goes out; the reason never does.
        assert sorted(wire) == ["as_of_ns", "meters", "read_at_ns", "status"]
        assert wire["status"] == want_status
    return closed


def test_a_variant_listed_with_no_meters_is_not_declared(declared, published):
    ctx = _store_ctx()
    _declare(ctx, ())
    before = _no_meter_counts()
    closed = _no_meter_episode(declared, published, ctx, "not_declared", None)
    now = closed["detected_at_ns"]
    assert closed["usage_at_open"] == {
        "read_at_ns": now, "as_of_ns": now, "meters": {},
        "status": "not_declared"}
    assert list(closed["usage_at_open"]) == [
        "read_at_ns", "as_of_ns", "meters", "status"]
    assert closed["usage_at_close"] == {
        "read_at_ns": closed["cleared_at_ns"],
        "as_of_ns": closed["cleared_at_ns"], "meters": {},
        "status": "not_declared"}
    want = dict(before)
    want[("not_declared", "open", "none_listed")] += 1
    want[("not_declared", "close", "none_listed")] += 1
    assert _no_meter_counts() == want


def test_a_variant_the_file_does_not_list_is_not_read(declared, published):
    """The file has entries, and none for this asset's variant. Nothing was
    declared about it, so the record must not read as an empty declaration."""
    ctx = _store_ctx()
    _declare(ctx, ("count:rounds",), variant="NO_SUCH_VARIANT")
    before = _no_meter_counts()
    closed = _no_meter_episode(
        declared, published, ctx, "not_read", "variant_not_listed")
    now = closed["detected_at_ns"]
    assert closed["usage_at_open"] == {
        "read_at_ns": now, "as_of_ns": now, "meters": {},
        "status": "not_read", "reason": "variant_not_listed"}
    assert list(closed["usage_at_open"]) == [
        "read_at_ns", "as_of_ns", "meters", "status", "reason"]
    assert closed["usage_at_close"] == {
        "read_at_ns": closed["cleared_at_ns"],
        "as_of_ns": closed["cleared_at_ns"], "meters": {},
        "status": "not_read", "reason": "variant_not_listed"}
    want = dict(before)
    want[("not_read", "open", "variant_not_listed")] += 1
    want[("not_read", "close", "variant_not_listed")] += 1
    assert _no_meter_counts() == want


def test_an_episode_whose_baseline_is_not_held_is_not_read(
        declared, published, monkeypatch):
    """The episode's frozen baseline id matches no loaded baseline, so its
    variant is not known."""
    ctx = _store_ctx()
    asset_cm.set_usage_meters(UsageMeters({"X": ("count:rounds",)}))
    before = _no_meter_counts()
    real = asset_cm._baseline_by_id
    frozen = ctx._state["am_state"]["baseline_id"]
    asked = []

    def by_id(bid):
        asked.append(bid)
        return None

    monkeypatch.setattr(asset_cm, "_declared_meters",
                        _with_lookup(asset_cm._declared_meters, by_id))
    closed = _no_meter_episode(
        declared, published, ctx, "not_read", "variant_unknown")
    assert asked == [frozen, frozen]       # once at open, once at close
    assert real(frozen) is not None        # only the meters lookup missed
    now = closed["detected_at_ns"]
    assert closed["usage_at_open"] == {
        "read_at_ns": now, "as_of_ns": now, "meters": {},
        "status": "not_read", "reason": "variant_unknown"}
    assert closed["usage_at_close"] == {
        "read_at_ns": closed["cleared_at_ns"],
        "as_of_ns": closed["cleared_at_ns"], "meters": {},
        "status": "not_read", "reason": "variant_unknown"}
    want = dict(before)
    want[("not_read", "open", "variant_unknown")] += 1
    want[("not_read", "close", "variant_unknown")] += 1
    assert _no_meter_counts() == want


def _with_lookup(fn, by_id):
    """fn with the module's baseline lookup swapped for by_id while it runs,
    so the rest of the handler keeps the real lookup."""
    def wrapped(baseline_id):
        real = asset_cm._baseline_by_id
        asset_cm._baseline_by_id = by_id
        try:
            return fn(baseline_id)
        finally:
            asset_cm._baseline_by_id = real
    return wrapped


def test_emitting_declared_has_no_reader(declared, published):
    ctx = _store_ctx()
    _declare(ctx, ("duration:emitting", "count:rounds"))
    closed = _open_close(ctx)
    assert declared["open"] == [("count:rounds",)]
    assert declared["close"] == [("count:rounds",)]
    for stored in (closed["usage_at_open"], closed["usage_at_close"]):
        assert list(stored["meters"]) == ["count:rounds", "duration:emitting"]
        assert stored["meters"]["duration:emitting"] == _NR_NO_READER
    for key in ("usage_at_open", "usage_at_close"):
        meters = _emitted_usage(published, key)["meters"]
        assert list(meters) == ["count:rounds", "duration:emitting"]
        assert meters["duration:emitting"] == _NR_NO_READER


def _nd_counts():
    return _no_meter_counts()


def test_only_emitting_declared_reads_no_meter_and_is_not_not_declared(
        declared, published):
    """A variant that declares only a kind nothing here reads has declared
    something: the meter is there, marked no_reader, and the episode is not
    counted or marked as not declared."""
    ctx = _store_ctx()
    _declare(ctx, ("duration:emitting",))
    before = _nd_counts()
    closed = _open_close(ctx)
    assert declared["open"] == [()]        # the condition is still read
    assert declared["close"] == []         # nothing to read at close
    for stored in (closed["usage_at_open"], closed["usage_at_close"]):
        assert stored["meters"] == {"duration:emitting": _NR_NO_READER}
        assert "status" not in stored
    for key in ("usage_at_open", "usage_at_close"):
        wire = _emitted_usage(published, key)
        assert wire["meters"] == {"duration:emitting": _NR_NO_READER}
        assert "status" not in wire
    assert _nd_counts() == before


def _field_is(message, name):
    """True when a whole field of the line is the name: a word on its own, or
    the whole value of a key=value field. A name that is only part of a longer
    word is not a field."""
    for token in message.split():
        token = token.strip(".,;:()[]'\"")
        if token == name or token.partition("=")[2] == name:
            return True
    return False


@pytest.mark.parametrize("message, name, want", [
    ("episode_usage_not_read asset_id=a at=open reason=r", "usage", False),
    ("episode_usage_not_read asset_id=a at=open reason=r", "not", False),
    ("episode_usage_not_read asset_id=a-usage at=open", "usage", False),
    ("episode_usage_not_read variant=usage at=open", "usage", True),
    ("no meters for the variant usage, at open", "usage", True),
    ("no meters for variant 'usage'", "usage", True),
    ("usage", "usage", True),
    ("", "usage", False),
])
def test_a_name_counts_only_as_a_whole_field(message, name, want):
    assert _field_is(message, name) is want


@pytest.mark.parametrize("how, status, reason, in_file", [
    ("none_listed", "not_declared", "none_listed", None),
    ("not_listed", "not_read", "variant_not_listed", "NO_SUCH_VARIANT"),
    # A file variant whose name is part of the lines' fixed text, or is the
    # whole value of one of their fields, is still not named by them.
    ("not_listed", "not_read", "variant_not_listed", "usage"),
    ("not_listed", "not_read", "variant_not_listed", "open"),
    ("unknown", "not_read", "variant_unknown", None),
])
def test_no_meters_warns_once_at_each_end_with_status_and_reason(
        declared, caplog, monkeypatch, how, status, reason, in_file):
    import logging
    ctx = _store_ctx()
    own = _variant_of(ctx)
    if how == "none_listed":
        _declare(ctx, ())
    elif how == "not_listed":
        _declare(ctx, ("count:rounds",), variant=in_file)
    else:
        # The asset's own variant is listed with a meter; only the baseline
        # is not held when the meters are looked up.
        _declare(ctx, ("count:rounds",))
        monkeypatch.setattr(
            asset_cm, "_declared_meters",
            _with_lookup(asset_cm._declared_meters, lambda bid: None))
    with caplog.at_level(logging.WARNING, logger="cm_service.asset_cm"):
        _open_close(ctx)
    records = [r for r in caplog.records
               if r.name == "cm_service.asset_cm"
               and r.getMessage().startswith("episode_usage_not_")]
    assert [r.getMessage() for r in records] == [
        f"episode_usage_{status} asset_id={ASSET} at=open reason={reason}",
        f"episode_usage_{status} asset_id={ASSET} at=close reason={reason}"]
    assert all(r.levelno == logging.WARNING for r in records)
    # The two lines are held whole above, so they name no variant. No other
    # line of the run names one either, the asset's or one from the file, as
    # a whole field.
    others = [r.getMessage() for r in caplog.records if r not in records]
    for name in filter(None, (own, in_file)):
        assert not [m for m in others if _field_is(m, name)]


def test_declared_kinds_do_not_warn(declared, caplog):
    import logging
    ctx = _store_ctx()
    _declare(ctx, ("count:rounds", "duration:emitting"))
    with caplog.at_level(logging.WARNING, logger="cm_service.asset_cm"):
        _open_close(ctx)
    assert not [r for r in caplog.records
                if r.getMessage().startswith("episode_usage_not_")]


@pytest.mark.parametrize("at_close, want", [
    (("count:moves",), ("count:moves",)),
    ((), None),
    ("removed", ("count:rounds", "count:moves")),
])
def test_each_reading_uses_the_declarations_in_force_when_it_is_taken(
        declared, published, at_close, want):
    """The set is read when each step runs, not frozen at open: an episode
    open across a change carries two readings of different kinds."""
    ctx = _store_ctx()
    _declare(ctx, ("count:rounds",))
    _open(ctx)
    if at_close == "removed":
        asset_cm.set_usage_meters(None)
    else:
        _declare(ctx, at_close)
    ctx._now_ns += 60 * 10**9
    _close(ctx)
    closed = _closed(ctx)
    assert declared["open"] == [("count:rounds",)]
    assert list(closed["usage_at_open"]["meters"]) == ["count:rounds"]
    assert "status" not in closed["usage_at_open"]
    wire = _emitted_usage(published, "usage_at_close")
    if want is None:
        assert declared["close"] == []
        assert closed["usage_at_close"]["meters"] == {}
        assert closed["usage_at_close"]["status"] == "not_declared"
        assert wire["meters"] == {} and wire["status"] == "not_declared"
    else:
        assert declared["close"] == [want]
        assert list(closed["usage_at_close"]["meters"]) == list(want)
        assert "status" not in closed["usage_at_close"]
        assert sorted(wire["meters"]) == sorted(want)   # sorted on the wire
    assert list(_emitted_usage(published, "usage_at_open")["meters"]) == [
        "count:rounds"]


def test_store_error_marks_only_the_declared_kind(declared):
    declared["error"] = RuntimeError("boom")
    ctx = _store_ctx()
    _declare(ctx, ("count:moves",))
    closed = _open_close(ctx)
    assert closed["usage_at_open"]["meters"] == {"count:moves": _NR_STORE}
    assert closed["usage_at_close"]["meters"] == {"count:moves": _NR_STORE}


def test_state_follows_the_journaled_value(declared):
    class Fixed(StubCtx):
        async def run(self, label, fn):
            self.runs.append((label, None))
            if label == "freeze-condition-and-usage-at-open":
                return {"windows": {"status": "no_row"},
                        "latest": {"status": "no_row"},
                        "meters": {"count:moves": dict(_NR_STORE)}}
            if label == "read-usage-at-close":
                return {"meters": {}, "usage_status": "not_declared",
                        "usage_reason": "none_listed"}
            return await super().run(label, fn)

    base = _store_ctx()
    ctx = Fixed(key=ASSET, now_ns=base._now_ns)
    ctx._state = copy.deepcopy(base._state)
    asset_cm.set_usage_meters(UsageMeters(
        {_variant_of(base): ("count:rounds",)}))
    closed = _open_close(ctx)
    assert closed["usage_at_open"]["meters"] == {"count:moves": _NR_STORE}
    assert closed["usage_at_close"]["status"] == "not_declared"
    assert declared["open"] == [] and declared["close"] == []


def test_a_journaled_result_from_before_has_no_status(declared):
    class Old(StubCtx):
        async def run(self, label, fn):
            if label == "read-usage-at-close":
                return {"meters": {"count:rounds": dict(_NR_STORE),
                                   "count:moves": dict(_NR_STORE)}}
            return await super().run(label, fn)

    base = _store_ctx()
    ctx = Old(key=ASSET, now_ns=base._now_ns)
    ctx._state = copy.deepcopy(base._state)
    closed = _open_close(ctx)
    assert "status" not in closed["usage_at_close"]


# -- the wire form of declared usage ----------------------------------------

def _stored_usage(**over):
    u = {"read_at_ns": 5, "as_of_ns": 4, "meters": {
        "count:rounds": copy.deepcopy(_STORE_RESULT["meters"]["count:rounds"])}}
    u.update(over)
    return u


def test_wire_not_declared_form():
    u = _stored_usage(status="not_declared")
    w = fe.wire_usage(u, "ATL", ["BDR"])
    assert w == {"read_at_ns": 5, "as_of_ns": 4, "meters": {},
                 "status": "not_declared"}
    assert list(w) == ["read_at_ns", "as_of_ns", "meters", "status"]
    junk = fe.wire_usage({"status": "not_declared", "meters": "x",
                          "read_at_ns": "y"}, "ATL", ["BDR"])
    assert junk == {"read_at_ns": 0, "as_of_ns": 0, "meters": {},
                    "status": "not_declared"}


@pytest.mark.parametrize("reason", [
    "variant_unknown", "variant_not_listed", "", None, 7])
def test_wire_not_read_form_sends_the_status_and_never_the_reason(reason):
    u = _stored_usage(status="not_read", reason=reason)
    w = fe.wire_usage(u, "ATL", ["BDR"])
    assert w == {"read_at_ns": 5, "as_of_ns": 4, "meters": {},
                 "status": "not_read"}
    assert list(w) == ["read_at_ns", "as_of_ns", "meters", "status"]


def test_wire_not_read_usage_is_not_the_malformed_meters():
    """A stored usage with no status and no known meter still goes out as
    two malformed meters; only the stored status makes the difference."""
    with_status = fe.wire_usage(
        {"read_at_ns": 5, "as_of_ns": 4, "meters": {}, "status": "not_read",
         "reason": "variant_unknown"}, "ATL", ["BDR"])
    without = fe.wire_usage(
        {"read_at_ns": 5, "as_of_ns": 4, "meters": {}}, "ATL", ["BDR"])
    assert with_status["meters"] == {} and "status" not in without
    assert sorted(without["meters"]) == ["count:moves", "count:rounds"]


def test_record_with_not_read_usage_is_clean_and_carries_no_reason(published):
    ep = _episode(
        usage_at_open=_stored_usage(status="not_read",
                                    reason="variant_unknown"),
        usage_at_close=_stored_usage(status="not_read",
                                     reason="variant_not_listed"))
    value, refusal = fe.build_record(ASSET, LABELS, TIER, ep)
    assert refusal is None
    obj = json.loads(value)
    for key in ("usage_at_open", "usage_at_close"):
        assert obj[key]["status"] == "not_read" and obj[key]["meters"] == {}
        assert "reason" not in obj[key]
    assert b"variant_" not in value
    assert fe.withheld_parts(LABELS, ep) == []


def test_wire_partial_keys_and_unknown_key_left_out():
    u = _stored_usage()
    u["meters"]["duration:emitting"] = dict(_NR_NO_READER)
    u["meters"]["count:bogus"] = {"status": "read", "value": 1}
    w = fe.wire_usage(u, "ATL", ["BDR"])
    assert list(w["meters"]) == ["count:rounds", "duration:emitting"]
    assert w["meters"]["duration:emitting"] == _NR_NO_READER
    assert w["meters"]["count:rounds"] == {"status": "read", "value": 7}


def test_wire_junk_whole_values_unchanged():
    mal = {"status": "not_read", "reason": "malformed"}
    for junk in (None, "x", 3, [], {}, {"meters": "x"},
                 {"meters": {"count:bogus": {}}}):
        w = fe.wire_usage(junk, "ATL", ["BDR"])
        assert w["meters"] == {"count:rounds": mal, "count:moves": mal}
        assert "status" not in w


def test_withheld_parts_over_the_wire_keys():
    other = [{"originator_nation": "ZZZ", "releasable_to": []}]
    u = _stored_usage()
    u["meters"]["count:rounds"]["source_labels"] = other
    ep = {"usage_at_open": u, "usage_at_close": _stored_usage(
        status="not_declared")}
    assert fe.withheld_parts(LABELS, ep) == ["usage_at_open.count:rounds"]


def test_record_with_not_declared_usage_is_clean(published):
    ep = _episode(usage_at_open=_stored_usage(status="not_declared"),
                  usage_at_close=_stored_usage(status="not_declared"))
    value, refusal = fe.build_record(ASSET, LABELS, TIER, ep)
    assert refusal is None
    obj = json.loads(value)
    assert obj["usage_at_open"]["status"] == "not_declared"
    assert fe.withheld_parts(LABELS, ep) == []
