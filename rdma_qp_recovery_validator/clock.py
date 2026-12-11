"""Deterministic and wall-clock clocks used by scenarios and benchmarks."""

from __future__ import annotations

import time


class Clock:
    def now(self) -> float:
        return time.perf_counter()


class VirtualClock:
    def __init__(self, start: float = 0.0) -> None:
        self._time = float(start)

    def now(self) -> float:
        return self._time

    def advance(self, seconds: float) -> float:
        if seconds < 0:
            raise ValueError("clock cannot move backwards")
        self._time += float(seconds)
        return self._time

    def set(self, seconds: float) -> float:
        if seconds < self._time:
            raise ValueError("virtual clock cannot move backwards")
        self._time = float(seconds)
        return self._time
