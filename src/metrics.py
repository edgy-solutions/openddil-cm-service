"""
Prometheus metrics for openddil-cm-service.

Exposed on a plain HTTP server (prometheus_client.start_http_server),
started once by main.py at process boot — separate from the Restate
ASGI endpoint on CM_HTTP_PORT. Port is METRICS_PORT (default 9464, the
Prometheus-assigned default exporter port).

Counters here are incremented directly from handler bodies in
events/asset_cm.py, NOT via ctx.run(). Restate's at-least-once delivery
means a crashed-and-retried invocation re-executes the handler function
from the top, including any `.inc()` call that already fired before the
crash point — so these counters count HANDLER INVOCATIONS, not distinct
logical events. A retried invocation for the same inbound message can
increment the same counter twice. Treat these as liveness/volume signals,
not an exact event tally.

The input-handled gauge is different: it is set only after the handler body
has returned, so a crashed or retried invocation does not move it before the
work is done. A retry that then succeeds sets it once more, at its own end.
It is labelled by handler and by the edge that fed the message. A series
appears when its first message from that edge is handled; it is absent before
that, and after a restart until the next message from that edge.

The edge label is bounded. A message with no edge is labelled "unknown". A
malformed edge is also labelled "unknown", and a well-formed edge met after
INPUT_EDGE_LABEL_CAP distinct edges is labelled "other"; each of these two
folds counts once in cm_input_edge_label_folded_total by reason, so an edge
hidden in "unknown" or "other" can still be seen. The cap keeps the first
INPUT_EDGE_LABEL_CAP edges met since the process started and never lets one
go; a restart empties it, and the first edges met after the restart fill it
again.
"""
from __future__ import annotations

import re

from prometheus_client import Counter, Gauge

cm_removal_unknown_asset_dropped_total = Counter(
    "cm_removal_unknown_asset_dropped_total",
    "Remove Entity claims for an asset_id with no AssetCM state, dropped",
)

cm_failure_episode_withheld_total = Counter(
    "cm_failure_episode_withheld_total",
    "Refused failure episodes kept on failure-episodes-withheld",
    ["stage", "reason"],
)

cm_input_last_handled_timestamp_seconds = Gauge(
    "cm_input_last_handled_timestamp_seconds",
    "Wall-clock time (Unix seconds) at which the handler last returned "
    "normally for a message from this edge",
    ["handler", "edge"],
)

cm_input_edge_label_folded_total = Counter(
    "cm_input_edge_label_folded_total",
    "Handled messages whose edge label was folded: bad_shape (labelled "
    "unknown) or over_cap (labelled other)",
    ["reason"],
)
for _reason in ("bad_shape", "over_cap"):
    cm_input_edge_label_folded_total.labels(reason=_reason)

INPUT_EDGE_LABEL_CAP = 64
_EDGE_LABEL_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,62}")
_seen_input_edges: set[str] = set()


def input_edge_label(value) -> str:
    """Bound the `edge` label of the input gauge.

    Returns "unknown" for no edge (None or "") and for a value that is not
    a well-formed edge id, and "other" for a new edge once
    INPUT_EDGE_LABEL_CAP distinct edges have been seen. The malformed and
    over-cap cases are counted by reason; a missing edge hides nothing and
    is not counted.
    """
    if value is None or value == "":
        return "unknown"
    if not isinstance(value, str) or not _EDGE_LABEL_RE.fullmatch(value):
        cm_input_edge_label_folded_total.labels(reason="bad_shape").inc()
        return "unknown"
    if value in _seen_input_edges:
        return value
    if len(_seen_input_edges) >= INPUT_EDGE_LABEL_CAP:
        cm_input_edge_label_folded_total.labels(reason="over_cap").inc()
        return "other"
    _seen_input_edges.add(value)
    return value
