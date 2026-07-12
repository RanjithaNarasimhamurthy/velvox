"""Adaptive policy monitoring for Velox.

Tracks hits/misses over a sliding window of the last 1000 operations and,
on a fixed interval, checks whether the hit rate has stayed low for too
long. If so, it *logs a recommendation* to switch eviction policy - it
never switches the policy itself; that remains a deliberate operator
action via ``POLICY SET``.

This module only observes; it has no dependency on the socket or
persistence layers and can be driven directly in tests without waiting on
real wall-clock time (by calling :meth:`AdaptiveTracker.evaluate_window`
directly instead of waiting for the background thread).
"""

from __future__ import annotations

import logging
import threading
from collections import deque
from typing import Deque, Dict, List, Optional

from store import VeloxStore

logger = logging.getLogger("velox.adaptive")

#: Order policies are cycled through when recommending an alternative.
_POLICY_ROTATION = ["lru", "lfu", "ttl"]


class AdaptiveTracker:
    """Tracks access patterns and recommends eviction policy switches.

    Args:
        store: The store whose current policy name is reported in
            recommendations (this class does not read or write store data).
        window_size: Number of most recent operations to keep for the hit
            rate calculation (default 1000).
        check_interval: Seconds between periodic hit-rate checks (default 30).
        hit_rate_threshold: Hit rate below which a window is considered
            "low" (default 0.4, i.e. 40%).
        consecutive_windows_required: Number of consecutive low windows
            before a recommendation is logged (default 2).
    """

    def __init__(
        self,
        store: VeloxStore,
        window_size: int = 1000,
        check_interval: float = 30.0,
        hit_rate_threshold: float = 0.4,
        consecutive_windows_required: int = 2,
    ) -> None:
        """Create a tracker bound to ``store`` with the given thresholds."""
        self.store = store
        self.window_size = window_size
        self.check_interval = check_interval
        self.hit_rate_threshold = hit_rate_threshold
        self.consecutive_windows_required = consecutive_windows_required

        self._lock = threading.Lock()
        self._window: Deque[bool] = deque(maxlen=window_size)
        self._low_streak = 0
        self._recommendations: List[str] = []

        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

    # -- recording -----------------------------------------------------------

    def record_hit(self) -> None:
        """Record a cache hit (a GET that found a live value)."""
        with self._lock:
            self._window.append(True)

    def record_miss(self) -> None:
        """Record a cache miss (a GET that found nothing)."""
        with self._lock:
            self._window.append(False)

    def current_hit_rate(self) -> float:
        """Return the hit rate over the current sliding window (0.0 if empty)."""
        with self._lock:
            if not self._window:
                return 0.0
            return sum(self._window) / len(self._window)

    def stats(self) -> Dict[str, object]:
        """Return ``hit_rate`` and ``miss_rate`` for the current sliding window."""
        hit_rate = self.current_hit_rate()
        return {"hit_rate": round(hit_rate, 4), "miss_rate": round(1.0 - hit_rate, 4)}

    # -- periodic evaluation -------------------------------------------------

    def evaluate_window(self) -> Optional[str]:
        """Run one periodic hit-rate check and log a recommendation if warranted.

        Returns the recommended policy name if a recommendation was fired
        on this call, else ``None``. Safe to call directly (e.g. from
        tests) without waiting for the background thread.
        """
        hit_rate = self.current_hit_rate()
        current_policy = self.store.policy_name()

        with self._lock:
            if hit_rate < self.hit_rate_threshold:
                self._low_streak += 1
            else:
                self._low_streak = 0
            should_recommend = self._low_streak >= self.consecutive_windows_required
            if should_recommend:
                self._low_streak = 0  # avoid re-logging every interval thereafter

        if not should_recommend:
            return None

        recommended = _next_policy(current_policy)
        message = (
            f"hit rate {hit_rate:.1%} under '{current_policy}' policy has stayed below "
            f"{self.hit_rate_threshold:.0%} for {self.consecutive_windows_required} consecutive "
            f"{self.check_interval:.0f}s windows - consider 'POLICY SET {recommended}'"
        )
        logger.warning(message)
        with self._lock:
            self._recommendations.append(message)
        return recommended

    def recommendations(self) -> List[str]:
        """Return all recommendation messages logged so far, oldest first."""
        with self._lock:
            return list(self._recommendations)

    # -- background thread ---------------------------------------------------

    def start(self) -> None:
        """Start the background thread that calls :meth:`evaluate_window` periodically."""
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._monitor_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        """Signal the background thread to stop."""
        self._stop_event.set()

    def _monitor_loop(self) -> None:
        """Background loop: evaluate the window every ``check_interval`` seconds."""
        while not self._stop_event.wait(self.check_interval):
            self.evaluate_window()


def _next_policy(current: str) -> str:
    """Return the next policy in the rotation after ``current``."""
    if current not in _POLICY_ROTATION:
        return _POLICY_ROTATION[0]
    idx = _POLICY_ROTATION.index(current)
    return _POLICY_ROTATION[(idx + 1) % len(_POLICY_ROTATION)]
