"""Token-bucket rate limiter primitives with deterministic clock injection."""

from __future__ import annotations

import math
import time
from collections.abc import Callable
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Decision:
    """Result of checking a single request against a token bucket."""

    allowed: bool
    limit: int
    remaining: int
    retry_after: float
    reset_after: float

    def headers(self) -> dict[str, str]:
        """Return standard HTTP rate-limit headers describing this decision."""
        reset_seconds = max(0, math.ceil(self.reset_after))
        result = {
            "X-RateLimit-Limit": str(self.limit),
            "X-RateLimit-Remaining": str(self.remaining),
            "X-RateLimit-Reset": str(reset_seconds),
        }
        if not self.allowed:
            result["Retry-After"] = str(max(1, math.ceil(self.retry_after)))
        return result


class TokenBucket:
    """Single-client token bucket allowing smooth bursts capped at capacity."""

    def __init__(
        self,
        refill_rate: float,
        capacity: int,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not math.isfinite(refill_rate) or refill_rate <= 0:
            raise ValueError("refill_rate must be a positive finite number")
        if capacity < 1:
            raise ValueError("capacity must be at least 1")

        self.refill_rate = float(refill_rate)
        self.capacity = int(capacity)
        self._clock = clock
        self._tokens = float(capacity)
        self._last_refill = clock()

    def _refill(self, now: float) -> None:
        elapsed = max(0.0, now - self._last_refill)
        if elapsed > 0:
            added = elapsed * self.refill_rate
            self._tokens = min(float(self.capacity), self._tokens + added)
        self._last_refill = now

    def available_tokens(self) -> float:
        """Return current fractional token count after refilling to now."""
        self._refill(self._clock())
        return self._tokens

    def consume(self, cost: float = 1.0) -> Decision:
        """Attempt to spend tokens; never blocks and reports exact wait time when empty."""
        if not math.isfinite(cost) or cost <= 0 or cost > self.capacity:
            raise ValueError(f"cost must be between 0 and {self.capacity}")

        now = self._clock()
        self._refill(now)

        if self._tokens >= cost:
            self._tokens -= cost
            remaining = max(0, math.floor(self._tokens))
            reset_after = (self.capacity - self._tokens) / self.refill_rate
            return Decision(
                allowed=True,
                limit=self.capacity,
                remaining=remaining,
                retry_after=0.0,
                reset_after=reset_after,
            )

        deficit = cost - self._tokens
        retry_after = deficit / self.refill_rate
        reset_after = (self.capacity - self._tokens) / self.refill_rate
        return Decision(
            allowed=False,
            limit=self.capacity,
            remaining=0,
            retry_after=retry_after,
            reset_after=reset_after,
        )


class RateLimiterRegistry:
    """Tracks independent token buckets per client key with idle expiry."""

    def __init__(
        self,
        refill_rate: float,
        capacity: int,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not math.isfinite(refill_rate) or refill_rate <= 0:
            raise ValueError("refill_rate must be a positive finite number")
        if capacity < 1:
            raise ValueError("capacity must be at least 1")

        self.refill_rate = float(refill_rate)
        self.capacity = int(capacity)
        self._clock = clock
        self._buckets: dict[str, TokenBucket] = {}
        self._last_seen: dict[str, float] = {}

    def check(self, client_key: str, cost: float = 1.0) -> Decision:
        """Evaluate a request for client_key against its dedicated bucket."""
        key = client_key.strip() or "unknown"
        now = self._clock()
        bucket = self._buckets.get(key)
        if bucket is None:
            bucket = TokenBucket(self.refill_rate, self.capacity, clock=self._clock)
            self._buckets[key] = bucket
        self._last_seen[key] = now
        return bucket.consume(cost=cost)

    def prune_idle(self, max_idle_seconds: float) -> int:
        """Evict buckets untouched for longer than max_idle_seconds."""
        if max_idle_seconds <= 0:
            raise ValueError("max_idle_seconds must be positive")
        now = self._clock()
        stale = [
            key
            for key, seen_at in self._last_seen.items()
            if (now - seen_at) > max_idle_seconds
        ]
        for key in stale:
            self._buckets.pop(key, None)
            self._last_seen.pop(key, None)
        return len(stale)

    @property
    def active_clients(self) -> int:
        """Return the number of client buckets currently held in memory."""
        return len(self._buckets)
