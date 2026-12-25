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
"""
from __future__ import annotations

from prometheus_client import Counter

cm_removal_unknown_asset_dropped_total = Counter(
    "cm_removal_unknown_asset_dropped_total",
    "Remove Entity claims for an asset_id with no AssetCM state, dropped",
)

cm_failure_episode_withheld_total = Counter(
    "cm_failure_episode_withheld_total",
    "Refused failure episodes kept on failure-episodes-withheld",
    ["stage", "reason"],
)

cm_episode_context_read_total = Counter(
    "cm_episode_context_read_total",
    "Parts of an episode's condition and usage read at open, by outcome",
    ["part", "status"],
)

cm_episode_usage_close_read_total = Counter(
    "cm_episode_usage_close_read_total",
    "Usage meters read as an episode closes, by outcome",
    ["meter", "status"],
)

cm_episode_usage_not_declared_total = Counter(
    "cm_episode_usage_not_declared_total",
    "Episode usage reads skipped because the variant is listed with no meter",
    ["at", "reason"],
)

cm_episode_usage_not_read_total = Counter(
    "cm_episode_usage_not_read_total",
    "Episode usage not read because the declarations do not know the "
    "variant, by reason",
    ["at", "reason"],
)

cm_failure_episode_part_withheld_total = Counter(
    "cm_failure_episode_part_withheld_total",
    "Parts of a failure-episode record sent as withheld (label differs)",
    ["part"],
)
