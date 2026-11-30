"""Runtime configuration.

Shard URLs etc. come from the environment. The switchover instant is
mutable at runtime via PUT /config/switchover; query handlers copy it
once at acceptance time, so in-flight queries keep the value they
started with.
"""
from __future__ import annotations

import os
import threading

import core


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return float(raw)


class Settings:
    def __init__(self) -> None:
        self.old_shard_url = os.environ.get("PROM_OLD_URL", "http://localhost:9101")
        self.new_shard_url = os.environ.get("PROM_NEW_URL", "http://localhost:9102")
        self.baseline_lookback = _env_float("BASELINE_LOOKBACK_SECONDS", 300.0)
        self.http_timeout = _env_float("HTTP_TIMEOUT_SECONDS", 5.0)


class SwitchoverStore:
    """Holds the current switchover instant (unix seconds)."""

    def __init__(self, initial: float) -> None:
        self._lock = threading.Lock()
        self._value = float(initial)

    def snapshot(self) -> float:
        with self._lock:
            return self._value

    def update(self, value: float):
        with self._lock:
            old = self._value
            self._value = float(value)
            return old, self._value


def load_initial_switchover() -> float:
    raw = os.environ.get("SWITCHOVER", "0")
    return core.parse_time(raw)
