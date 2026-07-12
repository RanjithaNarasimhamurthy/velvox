"""Core in-memory data store for Velox.

Holds string, integer, and list values with optional per-key TTLs, enforces
a configurable capacity limit using a pluggable eviction policy, and is
safe to call concurrently from multiple client-handling threads.

This module has no dependency on the networking or persistence layers so it
can be imported and unit tested in isolation.
"""

from __future__ import annotations

import threading
import time
from typing import Callable, Dict, List, Optional, Union

from eviction import EvictionPolicy, create_policy

VeloxValue = Union[str, int, List[Union[str, int]]]

#: Signature for the optional write-through hook used by persistence.py.
#: Called with the command name (e.g. "SET") and its string arguments,
#: for every command that mutates the store.
WriteHook = Callable[[str, List[str]], None]


class VeloxStore:
    """Thread-safe in-memory key-value store with TTLs and eviction.

    Args:
        max_keys: Maximum number of live keys before the eviction policy
            kicks in. Used as a simple stand-in for a byte-based memory
            limit, since tracking exact object sizes in pure Python is
            unreliable and out of scope for this project.
        policy: Name of the initial eviction policy: ``"lru"``, ``"lfu"``,
            or ``"ttl"``.
        on_write: Optional callback invoked for every mutating command so
            the persistence layer can append it to the AOF file.
    """

    def __init__(
        self,
        max_keys: int = 10_000,
        policy: str = "lru",
        on_write: Optional[WriteHook] = None,
    ) -> None:
        """Initialize an empty store with the given capacity and policy."""
        self._lock = threading.RLock()
        self._data: Dict[str, VeloxValue] = {}
        self._expirations: Dict[str, float] = {}
        self.max_keys = max_keys
        self._policy: EvictionPolicy = create_policy(policy)
        self._on_write = on_write
        self.eviction_count = 0
        self.expired_count = 0

    # -- helpers ---------------------------------------------------------

    def _emit(self, command: str, args: List[str]) -> None:
        """Forward a mutating command to the write-through hook, if set."""
        if self._on_write is not None:
            self._on_write(command, args)

    def _is_expired(self, key: str, now: Optional[float] = None) -> bool:
        """Return whether ``key`` has a TTL that has already elapsed.

        Must be called while holding ``self._lock``.
        """
        expiry = self._expirations.get(key)
        if expiry is None:
            return False
        return (now if now is not None else time.time()) >= expiry

    def _drop(self, key: str) -> None:
        """Remove ``key`` and its bookkeeping. Must be called under lock."""
        self._data.pop(key, None)
        self._expirations.pop(key, None)
        self._policy.record_remove(key)

    def _lazy_evict_if_expired(self, key: str) -> bool:
        """Drop ``key`` if expired and report whether it was dropped.

        Must be called while holding ``self._lock``.
        """
        if key in self._data and self._is_expired(key):
            self._drop(key)
            self.expired_count += 1
            return True
        return False

    def _enforce_capacity(self) -> Optional[str]:
        """Evict a key via the active policy if over capacity.

        Must be called while holding ``self._lock``. Returns the evicted
        key, if any.
        """
        if len(self._data) <= self.max_keys:
            return None
        victim = self._policy.select_victim(self._data.keys(), self._expirations)
        if victim is not None and victim in self._data:
            self._drop(victim)
            self.eviction_count += 1
        return victim

    # -- public API --------------------------------------------------------

    def get(self, key: str) -> Optional[VeloxValue]:
        """Return the value for ``key``, or ``None`` if missing/expired."""
        with self._lock:
            if self._lazy_evict_if_expired(key):
                return None
            if key not in self._data:
                return None
            self._policy.record_access(key)
            return self._data[key]

    def set(self, key: str, value: VeloxValue, log: bool = True) -> None:
        """Store ``value`` under ``key``, clearing any existing TTL.

        Args:
            key: The key to write.
            value: A ``str``, ``int``, or list of ``str``/``int``.
            log: When ``True`` (default), forward the command to the
                write-through hook. Set to ``False`` when replaying the AOF
                or a snapshot on startup to avoid re-logging.
        """
        if not isinstance(value, (str, int, list)):
            raise TypeError("Velox values must be str, int, or list")
        with self._lock:
            is_new = key not in self._data
            self._data[key] = value
            self._expirations.pop(key, None)
            if is_new:
                self._policy.record_insert(key)
            else:
                self._policy.record_access(key)
            self._enforce_capacity()
        if log:
            self._emit("SET", [key, _encode_value(value)])

    def delete(self, key: str, log: bool = True) -> bool:
        """Remove ``key``. Returns ``True`` if it existed (and wasn't expired)."""
        with self._lock:
            expired = self._lazy_evict_if_expired(key)
            existed = key in self._data
            if existed:
                self._drop(key)
        if existed and log:
            self._emit("DEL", [key])
        return existed and not expired

    def exists(self, key: str) -> bool:
        """Return whether ``key`` is present and not expired."""
        with self._lock:
            if self._lazy_evict_if_expired(key):
                return False
            return key in self._data

    def keys(self) -> List[str]:
        """Return all live (non-expired) keys, evicting any expired ones found."""
        with self._lock:
            for key in list(self._data.keys()):
                self._lazy_evict_if_expired(key)
            return list(self._data.keys())

    def flush(self, log: bool = True) -> None:
        """Remove all keys from the store."""
        with self._lock:
            for key in list(self._data.keys()):
                self._policy.record_remove(key)
            self._data.clear()
            self._expirations.clear()
        if log:
            self._emit("FLUSH", [])

    def expire(self, key: str, seconds: float, log: bool = True) -> bool:
        """Set a TTL of ``seconds`` on ``key``. Returns ``False`` if missing."""
        with self._lock:
            if self._lazy_evict_if_expired(key) or key not in self._data:
                return False
            expiry = time.time() + seconds
            self._expirations[key] = expiry
        if log:
            # Logged as an absolute timestamp (not the relative "seconds")
            # so AOF replay restores the original expiry instead of
            # extending the TTL from whenever the replay happens to run.
            self._emit("EXPIREAT", [key, repr(expiry)])
        return True

    def ttl(self, key: str) -> int:
        """Return seconds remaining before ``key`` expires.

        Returns ``-2`` if the key does not exist, ``-1`` if it exists but
        has no TTL, otherwise the number of whole seconds remaining.
        """
        with self._lock:
            if self._lazy_evict_if_expired(key):
                return -2
            if key not in self._data:
                return -2
            expiry = self._expirations.get(key)
            if expiry is None:
                return -1
            return max(0, int(expiry - time.time()))

    def persist(self, key: str, log: bool = True) -> bool:
        """Remove any TTL on ``key``. Returns ``False`` if missing or no TTL."""
        with self._lock:
            if self._lazy_evict_if_expired(key) or key not in self._data:
                return False
            had_ttl = self._expirations.pop(key, None) is not None
        if had_ttl and log:
            self._emit("PERSIST", [key])
        return had_ttl

    def set_policy(self, name: str) -> None:
        """Switch the active eviction policy, re-seeding it with live keys."""
        with self._lock:
            new_policy = create_policy(name)
            for key in self._data:
                new_policy.record_insert(key)
            self._policy = new_policy

    def policy_name(self) -> str:
        """Return the name of the currently active eviction policy."""
        return self._policy.name

    def purge_expired(self) -> List[str]:
        """Evict every currently-expired key. Intended for background sweeps."""
        with self._lock:
            now = time.time()
            expired = [k for k in self._data if self._is_expired(k, now)]
            for key in expired:
                self._drop(key)
            self.expired_count += len(expired)
            return expired

    def snapshot(self) -> Dict[str, VeloxValue]:
        """Return a shallow copy of all live key/value pairs."""
        with self._lock:
            for key in list(self._data.keys()):
                self._lazy_evict_if_expired(key)
            return dict(self._data)

    def dump(self) -> Dict[str, Dict[str, object]]:
        """Return a JSON-serializable point-in-time snapshot of data and TTLs.

        Used by persistence.py's BGSAVE to capture consistent state before
        writing it to disk in a background thread.
        """
        with self._lock:
            for key in list(self._data.keys()):
                self._lazy_evict_if_expired(key)
            return {
                "data": dict(self._data),
                "expirations": dict(self._expirations),
            }

    def load(self, state: Dict[str, Dict[str, object]]) -> None:
        """Replace the store's contents with a snapshot produced by :meth:`dump`.

        Does not forward to the write-through hook: restoring from a
        snapshot is not itself logged as a sequence of write commands.
        """
        with self._lock:
            self.flush(log=False)
            for key, value in state.get("data", {}).items():
                self.set(key, value, log=False)
            for key, expiry in state.get("expirations", {}).items():
                if key in self._data:
                    self._expirations[key] = float(expiry)

    def __len__(self) -> int:
        """Return the current number of live keys (without pruning expired ones)."""
        return len(self._data)


def _encode_value(value: VeloxValue) -> str:
    """Encode a store value as a single AOF/log-friendly token.

    Lists are joined with commas; the AOF replay logic in persistence.py
    decodes this back into the appropriate Python type.
    """
    if isinstance(value, list):
        return ",".join(str(v) for v in value)
    return str(value)
