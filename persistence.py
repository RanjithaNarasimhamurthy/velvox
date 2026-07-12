"""Persistence for Velox: append-only file (AOF) logging and JSON snapshots.

Two independent mechanisms are provided:

* **AOF** - every write command is appended to a log file immediately
  (via :meth:`PersistenceManager.log`, wired into ``VeloxStore``'s
  ``on_write`` hook) and replayed in order on startup
  (:meth:`PersistenceManager.replay`) to reconstruct state.
* **Snapshots** - ``BGSAVE`` captures the store's state synchronously (for
  point-in-time consistency) and writes it out as JSON on a background
  thread; ``BGRESTORE`` loads a snapshot back in.

This module only knows how to read/write these two file formats; it does
not know about sockets or the wire protocol.
"""

from __future__ import annotations

import json
import os
import threading
import time
from typing import List

import protocol
from store import VeloxStore


class PersistenceManager:
    """Manages the AOF file and JSON snapshot file for a VeloxStore.

    Args:
        aof_path: Path to the append-only command log.
        snapshot_path: Path to the point-in-time JSON snapshot file.
    """

    def __init__(
        self,
        aof_path: str = "velox.aof",
        snapshot_path: str = "velox.snapshot.json",
    ) -> None:
        """Configure file paths; does not touch disk until a method is called."""
        self.aof_path = aof_path
        self.snapshot_path = snapshot_path
        self._aof_lock = threading.Lock()

    # -- AOF ---------------------------------------------------------------

    def log(self, command: str, args: List[str]) -> None:
        """Append one command to the AOF file, flushing and fsyncing immediately.

        Intended to be passed as ``VeloxStore(on_write=persistence.log)`` so
        every mutation is durable before the client's response is sent.
        """
        line = " ".join([command, *args])
        with self._aof_lock:
            with open(self.aof_path, "a", encoding="utf-8") as f:
                f.write(line + "\n")
                f.flush()
                os.fsync(f.fileno())

    def replay(self, store: VeloxStore) -> None:
        """Replay every command in the AOF file into ``store``, if it exists.

        Replayed commands are applied with logging disabled so they are not
        re-appended to the AOF they were just read from.
        """
        if not os.path.exists(self.aof_path):
            return
        with open(self.aof_path, "r", encoding="utf-8") as f:
            for raw_line in f:
                if not raw_line.strip():
                    continue
                self._apply_line(store, raw_line)

    def _apply_line(self, store: VeloxStore, raw_line: str) -> None:
        """Parse and apply a single AOF line to ``store``. Unknown commands are ignored."""
        try:
            command, args = protocol.parse_line(raw_line)
        except protocol.ProtocolError:
            return
        if command == "SET" and len(args) >= 2:
            value = protocol.parse_value_tokens(args[1:])
            store.set(args[0], value, log=False)
        elif command == "DEL" and len(args) == 1:
            store.delete(args[0], log=False)
        elif command == "EXPIREAT" and len(args) == 2:
            remaining = float(args[1]) - time.time()
            if remaining <= 0:
                store.delete(args[0], log=False)
            else:
                store.expire(args[0], remaining, log=False)
        elif command == "PERSIST" and len(args) == 1:
            store.persist(args[0], log=False)
        elif command == "FLUSH":
            store.flush(log=False)

    # -- snapshots -----------------------------------------------------------

    def bgsave(self, store: VeloxStore) -> None:
        """Capture store state now, then write it to disk on a background thread.

        The snapshot is captured synchronously (under the store's lock) so
        it reflects a true point in time; only the disk write happens off
        the calling thread.
        """
        state = store.dump()

        def _write() -> None:
            tmp_path = f"{self.snapshot_path}.tmp"
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(state, f)
            os.replace(tmp_path, self.snapshot_path)

        threading.Thread(target=_write, daemon=True).start()

    def bgrestore(self, store: VeloxStore) -> None:
        """Load the snapshot file into ``store``, replacing its current contents.

        Runs synchronously (loading JSON from disk is fast and callers need
        to know the restore has completed before issuing further commands).

        Raises:
            FileNotFoundError: If no snapshot file exists yet.
        """
        if not os.path.exists(self.snapshot_path):
            raise FileNotFoundError(f"no snapshot found at {self.snapshot_path}")
        with open(self.snapshot_path, "r", encoding="utf-8") as f:
            state = json.load(f)
        store.load(state)
