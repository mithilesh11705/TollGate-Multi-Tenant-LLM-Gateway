from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

GATEWAY_OVERHEAD_SECONDS = Histogram(
    "gateway_overhead_seconds",
    "Gateway internal processing overhead excluding upstream wait",
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.015, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5),
)

GATEWAY_TTFT_SECONDS = Histogram(
    "gateway_ttft_seconds",
    "Time to first content token seen by gateway",
    ["provider"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)

GATEWAY_REQUEST_DURATION_SECONDS = Histogram(
    "gateway_request_duration_seconds",
    "Total request duration end-to-end",
    ["provider", "stream"],
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0),
)

GATEWAY_REJECTIONS_TOTAL = Counter(
    "gateway_rejections_total",
    "Total rejected requests by reason",
    ["reason"],
)

GATEWAY_FALLBACKS_TOTAL = Counter(
    "gateway_fallbacks_total",
    "Total provider fallbacks",
    ["from_provider", "to_provider"],
)

GATEWAY_USAGE_TOTAL = Counter(
    "gateway_usage_total",
    "Total settled usage rows by source",
    ["source"],
)

GATEWAY_INFLIGHT_REQUESTS = Gauge(
    "gateway_inflight_requests",
    "Current in-flight requests",
    ["scope"],
)
