from __future__ import annotations

import time
from enum import StrEnum


class BreakerState(StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitBreaker:
    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        recovery_timeout_seconds: float = 15.0,
    ) -> None:
        self.name = name
        self._failure_threshold = failure_threshold
        self._recovery_timeout = recovery_timeout_seconds
        self._state = BreakerState.CLOSED
        self._failures = 0
        self._opened_at = 0.0
        self._half_open_inflight = False

    @property
    def state(self) -> BreakerState:
        if (
            self._state == BreakerState.OPEN
            and (time.monotonic() - self._opened_at) >= self._recovery_timeout
        ):
            self._state = BreakerState.HALF_OPEN
            self._half_open_inflight = False
        return self._state

    def allow_request(self) -> bool:
        st = self.state
        if st == BreakerState.CLOSED:
            return True
        if st == BreakerState.HALF_OPEN:
            if not self._half_open_inflight:
                self._half_open_inflight = True
                return True
            return False
        return False

    def record_success(self) -> None:
        self._state = BreakerState.CLOSED
        self._failures = 0
        self._half_open_inflight = False

    def record_failure(self) -> None:
        self._half_open_inflight = False
        if self._state == BreakerState.HALF_OPEN:
            self._state = BreakerState.OPEN
            self._opened_at = time.monotonic()
            return
        self._failures += 1
        if self._failures >= self._failure_threshold:
            self._state = BreakerState.OPEN
            self._opened_at = time.monotonic()
