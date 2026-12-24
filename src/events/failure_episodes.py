"""The `failure-episodes` wire record: one closed manual-discrepancy episode.

Shared by the per-close emit (events/asset_cm.py) and the backfill
(backfill_failure_episodes.py), so both write the same bytes for the same
episode. The projector copies the shape byte-for-byte; the golden file
src/tests/golden/failure_episode_record.json is the contract.

A record may carry three optional keys, condition_ref, usage_at_open and
usage_at_close: the asset's condition and usage frozen when the episode opened
(ADR-0051 section 2), and the usage read when it closed (section 3, under the
same label rule). They appear only when the episode has them, so a record for
an episode with nothing frozen or read is unchanged. A copied value leaves
only when its source label equals the record's label; otherwise that part is
a withheld marker.
The comparison is exact: no case folding, no trimming, and the release
lists must hold the same entries (order and repeats aside). That a source
row was too large to copy is told under the same rule, since it is read
from the row. The golden file
src/tests/golden/failure_episode_record_with_context.json is the contract
for the first two keys; failure_episode_record_with_close_usage.json adds
usage_at_close.

The two sides treat an undeclared release list differently. A source row
with none (missing or null) equals no record, so nothing read from it
leaves. The record's own list, when the asset's label has none, goes out as
the empty list, as it did before the two keys existed; that record
therefore equals a source row declared as the empty list, and no other.

A record is never written without a declared label (ADR-0029 section 7,
ADR-0055 section 1a: a default is not a declaration). A refusal is returned,
never dropped silently.
"""
from __future__ import annotations

import json

TOPIC = "failure-episodes"
WITHHELD_TOPIC = "failure-episodes-withheld"

REFUSAL_NO_DISCREPANCY_ID = "no_discrepancy_id"
REFUSAL_NO_DETECTED_AT_NS = "no_detected_at_ns"
REFUSAL_LABELS_NEVER_EXPORTED = "labels_never_exported"
REFUSAL_UNLABELLED = "unlabelled"
REFUSAL_NO_TIER = "no_tier"
REFUSAL_BEFORE_FIRST_TELEMETRY = "before_first_telemetry"


def has_tier(tier) -> bool:
    """True when edge_id or region_id is a non-empty string."""
    if not isinstance(tier, dict):
        return False
    return any(isinstance(tier.get(k), str) and tier.get(k)
               for k in ("edge_id", "region_id"))


_METERS = ("count:rounds", "count:moves", "duration:emitting")


def _norm_label(nation, releasable) -> tuple | None:
    """A label as a comparable key, or None when it is not a full
    declaration: the nation must be a non-empty string and releasable_to a
    list of strings. A missing or null releasable_to is not the empty list,
    so a source row that never declared one equals no record."""
    if not isinstance(nation, str) or not nation:
        return None
    if not isinstance(releasable, list) or not all(
            isinstance(x, str) for x in releasable):
        return None
    return (nation, frozenset(releasable))


def _labels_equal(source_labels, more, nation, releasable) -> bool:
    if more:
        return False
    want = _norm_label(nation, releasable)
    if want is None:
        return False
    for src in source_labels:
        if not isinstance(src, dict):
            return False
        if _norm_label(src.get("originator_nation"),
                       src.get("releasable_to")) != want:
            return False
    return True


def _malformed() -> dict:
    return {"status": "not_read", "reason": "malformed"}


def _label_differs() -> dict:
    return {"status": "withheld", "reason": "label_differs"}


def _wire_part(part, nation, releasable) -> dict:
    if not isinstance(part, dict):
        return _malformed()
    status = part.get("status")
    if status == "no_row":
        return {"status": "no_row"}
    if status == "not_read" and part.get("reason") == "store_error":
        return {"status": "not_read", "reason": "store_error"}
    if status == "not_read" and part.get("reason") == "too_large":
        # The label is compared before the size is told: that a source row
        # is over the cap is read from that row. A stored part with no
        # label to compare is withheld.
        src = part.get("source_label")
        if isinstance(src, dict) and _labels_equal(
                [src], False, nation, releasable):
            return {"status": "not_read", "reason": "too_large"}
        return _label_differs()
    if (status == "copied" and isinstance(part.get("values"), dict)
            and isinstance(part.get("source_label"), dict)):
        if _labels_equal([part["source_label"]], False, nation, releasable):
            return {"status": "copied", "values": part["values"]}
        return _label_differs()
    return _malformed()


def _wire_meter(meter, nation, releasable) -> dict:
    if not isinstance(meter, dict):
        return _malformed()
    status = meter.get("status")
    if status == "not_read" and meter.get("reason") == "store_error":
        return {"status": "not_read", "reason": "store_error"}
    if status == "not_read" and meter.get("reason") == "no_reader":
        return {"status": "not_read", "reason": "no_reader"}
    value = meter.get("value")
    if (status == "read" and isinstance(value, int)
            and not isinstance(value, bool) and value >= 0
            and isinstance(meter.get("source_labels"), list)
            and isinstance(meter.get("more_labels"), bool)):
        if _labels_equal(meter["source_labels"], meter["more_labels"],
                         nation, releasable):
            return {"status": "read", "value": value}
        return _label_differs()
    return _malformed()


def _wire_ns(x) -> int:
    return x if isinstance(x, int) and not isinstance(x, bool) and x > 0 else 0


def wire_condition(cond, nation, releasable) -> dict:
    """The wire form of a stored condition_ref. Pure; never raises."""
    cond = cond if isinstance(cond, dict) else {}
    return {"read_at_ns": _wire_ns(cond.get("read_at_ns")),
            "windows": _wire_part(cond.get("windows"), nation, releasable),
            "latest": _wire_part(cond.get("latest"), nation, releasable)}


def wire_usage(usage, nation, releasable) -> dict:
    """The wire form of a stored usage_at_open or usage_at_close. Pure; never
    raises. A stored status of not_declared, or of not_read, goes out with no
    meters and that status; a not_read usage's stored reason is not sent. A
    reader must not take a meter key that is absent as a zero. Otherwise the
    meters are the known kinds present in the stored meters, in the fixed
    order; with none present, count:rounds and count:moves go out as
    malformed."""
    usage = usage if isinstance(usage, dict) else {}
    meters = usage.get("meters") if isinstance(usage.get("meters"), dict) else {}
    read_at = _wire_ns(usage.get("read_at_ns"))
    as_of = _wire_ns(usage.get("as_of_ns"))
    if usage.get("status") in ("not_declared", "not_read"):
        return {"read_at_ns": read_at, "as_of_ns": as_of, "meters": {},
                "status": usage["status"]}
    present = [k for k in _METERS if k in meters] or ["count:rounds", "count:moves"]
    return {"read_at_ns": read_at, "as_of_ns": as_of,
            "meters": {k: _wire_meter(meters.get(k), nation, releasable)
                       for k in present}}


def withheld_parts(labels: dict | None, episode: dict) -> list[str]:
    """Names of the parts of the record that went out as withheld, in order:
    condition_ref.windows, condition_ref.latest, the usage_at_open meters
    that are withheld, then the usage_at_close meters that are withheld. The
    meters are those in the wire form of the stored usage, in kind order."""
    ep = episode or {}
    labels = labels or {}
    nation = labels.get("originator_nation") or ""
    releasable = list(labels.get("releasable_to") or [])
    out: list[str] = []
    if ep.get("condition_ref") is not None:
        cond = wire_condition(ep["condition_ref"], nation, releasable)
        out += [f"condition_ref.{k}" for k in ("windows", "latest")
                if cond[k]["status"] == "withheld"]
    if ep.get("usage_at_open") is not None:
        usage = wire_usage(ep["usage_at_open"], nation, releasable)
        out += [f"usage_at_open.{k}" for k, m in usage["meters"].items()
                if m["status"] == "withheld"]
    if ep.get("usage_at_close") is not None:
        usage = wire_usage(ep["usage_at_close"], nation, releasable)
        out += [f"usage_at_close.{k}" for k, m in usage["meters"].items()
                if m["status"] == "withheld"]
    return out


def build_record(
    asset_id: str,
    labels: dict | None,
    tier: dict | None,
    episode: dict,
) -> tuple[bytes | None, dict | None]:
    """Return (bytes, None) or (None, {"reason", "asset_id", "discrepancy_id"}).

    labels: {"originator_nation", "releasable_to"} or None (never exported).
    tier: {"edge_id", "region_id"}. A tier block with neither id (a
    non-empty string) is refused as no_tier; a record is never the hub's for
    lack of one.
    episode: a ClosedEpisodeRecord as a dict (the stored form). Its optional
    condition_ref, usage_at_open and usage_at_close, when not None, are added
    as keys in their wire form (wire_condition, wire_usage); a malformed
    stored value becomes a malformed marker, never a raise.
    """
    ep = episode or {}
    tier = tier or {}
    did = ep.get("discrepancy_id") or ""

    def refuse(reason: str) -> tuple[None, dict]:
        return None, {"reason": reason, "asset_id": asset_id, "discrepancy_id": did}

    if not did:
        return refuse(REFUSAL_NO_DISCREPANCY_ID)
    detected = ep.get("detected_at_ns") or 0
    if not detected:
        return refuse(REFUSAL_NO_DETECTED_AT_NS)
    if labels is None:
        return refuse(REFUSAL_LABELS_NEVER_EXPORTED)
    nation = labels.get("originator_nation") or ""
    if not nation:
        return refuse(REFUSAL_UNLABELLED)
    if not has_tier(tier):
        return refuse(REFUSAL_NO_TIER)

    obj = {
        "episode_id": did,
        "detected_at_ns": int(detected),
        "asset_id": asset_id,
        "component": ep.get("component", ""),
        "fault_code": ep.get("fault_code", ""),
        "cleared_at_ns": int(ep.get("cleared_at_ns", 0) or 0),
        "cleared_by": ep.get("cleared_by", ""),
        "resolution": ep.get("resolution", ""),
        "sources": list(ep.get("sources") or []),
        "baseline_id": ep.get("baseline_id", ""),
        "mod_compliance": list(ep.get("mod_compliance") or []),
        "originator_nation": nation,
        "releasable_to": list(labels.get("releasable_to") or []),
        "edge_id": tier["edge_id"] if isinstance(tier.get("edge_id"), str) else "",
        "region_id": (tier["region_id"]
                      if isinstance(tier.get("region_id"), str) else ""),
    }
    # The same default as the record's own releasable_to above: a label
    # with no release list is compared as the empty list, so the parts are
    # judged against exactly the label the record goes out under.
    releasable = list(labels.get("releasable_to") or [])
    if ep.get("condition_ref") is not None:
        obj["condition_ref"] = wire_condition(ep["condition_ref"], nation, releasable)
    if ep.get("usage_at_open") is not None:
        obj["usage_at_open"] = wire_usage(ep["usage_at_open"], nation, releasable)
    if ep.get("usage_at_close") is not None:
        obj["usage_at_close"] = wire_usage(ep["usage_at_close"], nation, releasable)
    return json.dumps(obj, sort_keys=True).encode("utf-8"), None


def build_withheld(
    asset_id: str,
    labels: dict | None,
    tier: dict | None,
    episode: dict,
    refusal: dict,
    stage: str,
) -> bytes:
    """A refused episode, kept with its reason (ADR-0055: never dropped).

    stage is "emit", "backfill" or "apply" (a raise refused before any
    episode opened). Never refuses: everything is kept.
    """
    ep = episode or {}
    tier = tier or {}
    obj = {
        "stage": stage,
        "reason": refusal["reason"],
        "asset_id": asset_id,
        "discrepancy_id": refusal.get("discrepancy_id") or "",
        "detected_at_ns": int(ep.get("detected_at_ns") or 0),
        "labels": labels,
        "tier": {"edge_id": tier.get("edge_id", "") or "",
                 "region_id": tier.get("region_id", "") or ""},
        "episode": episode,
    }
    return json.dumps(obj, sort_keys=True).encode("utf-8")
