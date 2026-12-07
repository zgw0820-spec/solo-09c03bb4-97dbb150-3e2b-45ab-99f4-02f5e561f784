"""Runtime configuration (environment variables with local-dev defaults)."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


def _int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


@dataclass(frozen=True)
class Settings:
    web_port: int = _int("WEB_PORT", 8000)
    k8s_sim_url: str = os.environ.get("K8S_SIM_URL", "http://127.0.0.1:8080").rstrip("/")
    csi_sim_url: str = os.environ.get("CSI_SIM_URL", "http://127.0.0.1:8081").rstrip("/")
    # Generic upstream HTTP timeout for control-plane reads.
    http_timeout: float = _float("HTTP_TIMEOUT", 5.0)
    # Storage confirmation query timeout: shorter than the CSI timeout fault
    # hang (6s) so a timeout is classified instead of hanging the page.
    csi_query_timeout: float = _float("CSI_QUERY_TIMEOUT", 2.5)
    # Deliberate concurrent-change verification window inside each inspection.
    inspect_window_s: float = _float("INSPECT_WINDOW_S", 1.8)
    # When a race/uid scenario arms its script, how long after inspection
    # creation the injected change fires (must land inside the window).
    race_delay_s: float = _float("RACE_DELAY_S", 0.9)
    poll_interval_ms: int = _int("POLL_INTERVAL_MS", 1000)


DEFAULT_SETTINGS = Settings()
