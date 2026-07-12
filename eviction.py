"""Eviction policy implementations for the Velox key-value store.

Each policy tracks whatever bookkeeping it needs (access order, access
frequency, or nothing at all in the TTL case, since expiration times are
already tracked by the store) and exposes a uniform interface so that
``store.py`` can swap policies at runtime without caring which one is
active.
"""

from __future__ import annotations

import threading
from abc import ABC, abstractmethod
from collections import OrderedDict
from typing import Dict, Iterable, Optional


class EvictionPolicy(ABC):
    """Base class for all eviction policies.

    Subclasses are notified of key inserts, accesses, and removals so they
    can maintain whatever internal bookkeeping their strategy requires.
    ``select_victim`` is called only when the store is over capacity and
    must decide which key to evict next.
    """

    name: str = "base"

    def __init__(self) -> None:
        """Initialize the policy with a re-entrant lock for thread safety."""
        self._lock = threading.RLock()

    @abstractmethod
    def record_insert(self, key: str) -> None:
        """Notify the policy that ``key`` was just inserted."""
        raise NotImplementedError

    @abstractmethod
    def record_access(self, key: str) -> None:
        """Notify the policy that ``key`` was just read or written."""
        raise NotImplementedError

    @abstractmethod
    def record_remove(self, key: str) -> None:
        """Notify the policy that ``key`` was removed from the store."""
        raise NotImplementedError

    @abstractmethod
    def select_victim(
        self, keys: Iterable[str], expirations: Dict[str, float]
    ) -> Optional[str]:
        """Choose which of ``keys`` to evict next.

        ``expirations`` maps keys with a TTL to their absolute expiry
        timestamp; it is only consulted by :class:`TTLEvictionPolicy` but is
        passed to every policy for interface uniformity.
        """
        raise NotImplementedError


class LRUEvictionPolicy(EvictionPolicy):
    """Evicts the Least Recently Used key.

    Maintains an ``OrderedDict`` used purely as an ordered set of keys,
    ordered from least- to most-recently touched.
    """

    name = "lru"

    def __init__(self) -> None:
        """Create an empty LRU tracker."""
        super().__init__()
        self._order: "OrderedDict[str, None]" = OrderedDict()

    def record_insert(self, key: str) -> None:
        """Add ``key`` as the most recently used entry."""
        with self._lock:
            self._order[key] = None
            self._order.move_to_end(key)

    def record_access(self, key: str) -> None:
        """Mark ``key`` as most recently used."""
        with self._lock:
            if key in self._order:
                self._order.move_to_end(key)
            else:
                self._order[key] = None

    def record_remove(self, key: str) -> None:
        """Stop tracking ``key``."""
        with self._lock:
            self._order.pop(key, None)

    def select_victim(
        self, keys: Iterable[str], expirations: Dict[str, float]
    ) -> Optional[str]:
        """Return the least recently used key that is still live in the store."""
        live = set(keys)
        with self._lock:
            for key in self._order:
                if key in live:
                    return key
        return next(iter(live), None)


class LFUEvictionPolicy(EvictionPolicy):
    """Evicts the Least Frequently Used key.

    Maintains a hit counter per key. Ties are broken by insertion order
    (the key seen first among the tied candidates is evicted first).
    """

    name = "lfu"

    def __init__(self) -> None:
        """Create an empty frequency tracker."""
        super().__init__()
        self._counts: "OrderedDict[str, int]" = OrderedDict()

    def record_insert(self, key: str) -> None:
        """Start tracking ``key`` with an initial frequency of one."""
        with self._lock:
            self._counts[key] = self._counts.get(key, 0) + 1

    def record_access(self, key: str) -> None:
        """Increment the access frequency for ``key``."""
        with self._lock:
            self._counts[key] = self._counts.get(key, 0) + 1

    def record_remove(self, key: str) -> None:
        """Stop tracking ``key``."""
        with self._lock:
            self._counts.pop(key, None)

    def select_victim(
        self, keys: Iterable[str], expirations: Dict[str, float]
    ) -> Optional[str]:
        """Return the least frequently accessed key still live in the store."""
        live = list(keys)
        if not live:
            return None
        with self._lock:
            return min(live, key=lambda k: (self._counts.get(k, 0), list(self._counts).index(k) if k in self._counts else 0))


class TTLEvictionPolicy(EvictionPolicy):
    """Evicts the key with the nearest expiration time.

    Keys without a TTL are never chosen unless every live key lacks one, in
    which case the oldest-inserted key is evicted as a fallback so the store
    can still make room.
    """

    name = "ttl"

    def __init__(self) -> None:
        """Create an empty insertion-order fallback tracker."""
        super().__init__()
        self._insert_order: "OrderedDict[str, None]" = OrderedDict()

    def record_insert(self, key: str) -> None:
        """Record ``key``'s insertion order for use as a fallback."""
        with self._lock:
            self._insert_order[key] = None
            self._insert_order.move_to_end(key)

    def record_access(self, key: str) -> None:
        """No-op: TTL eviction does not depend on access patterns."""
        return None

    def record_remove(self, key: str) -> None:
        """Stop tracking ``key``."""
        with self._lock:
            self._insert_order.pop(key, None)

    def select_victim(
        self, keys: Iterable[str], expirations: Dict[str, float]
    ) -> Optional[str]:
        """Return the live key with the nearest expiration, or the oldest key."""
        live = set(keys)
        with_ttl = [k for k in live if k in expirations]
        if with_ttl:
            return min(with_ttl, key=lambda k: expirations[k])
        with self._lock:
            for key in self._insert_order:
                if key in live:
                    return key
        return next(iter(live), None)


_POLICIES: Dict[str, type] = {
    "lru": LRUEvictionPolicy,
    "lfu": LFUEvictionPolicy,
    "ttl": TTLEvictionPolicy,
}


def create_policy(name: str) -> EvictionPolicy:
    """Instantiate the eviction policy registered under ``name``.

    Raises a ``ValueError`` if ``name`` is not one of ``lru``, ``lfu``, or
    ``ttl``.
    """
    key = name.strip().lower()
    if key not in _POLICIES:
        raise ValueError(f"Unknown eviction policy: {name!r}. Choose from {sorted(_POLICIES)}.")
    return _POLICIES[key]()
