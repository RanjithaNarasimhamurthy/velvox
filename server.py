"""TCP server for Velox.

Listens on a configurable host/port, accepts multiple concurrent clients
(one thread per connection), and dispatches each line of the text protocol
(see protocol.py) against a shared VeloxStore. A background thread sweeps
the store for expired keys every 100ms so TTLs are enforced even for keys
nobody touches.

Persistence (AOF replay/BGSAVE/BGRESTORE) and the adaptive policy tracker
are accepted as optional, duck-typed dependencies so this module has no
hard dependency on persistence.py or adaptive.py; main() wires them in once
those modules exist.
"""

from __future__ import annotations

import argparse
import logging
import socket
import threading
from typing import Callable, Dict, List, Optional, Protocol

import protocol
from adaptive import AdaptiveTracker
from persistence import PersistenceManager
from store import VeloxStore


class SupportsPersistence(Protocol):
    """Interface persistence.py must satisfy for BGSAVE/BGRESTORE support."""

    def bgsave(self, store: VeloxStore) -> None:
        """Write a point-in-time snapshot of ``store`` in the background."""
        ...

    def bgrestore(self, store: VeloxStore) -> None:
        """Load a previously saved snapshot into ``store``."""
        ...


class SupportsAdaptive(Protocol):
    """Interface adaptive.py must satisfy for STATS/hit-rate tracking."""

    def record_hit(self) -> None:
        """Record a cache hit (a GET that found a live value)."""
        ...

    def record_miss(self) -> None:
        """Record a cache miss (a GET that found nothing)."""
        ...

    def stats(self) -> Dict[str, object]:
        """Return current hit_rate/miss_rate (and any other) statistics."""
        ...


class CommandDispatcher:
    """Executes parsed protocol commands against a VeloxStore.

    Kept separate from socket handling so command behavior can be unit
    tested by calling :meth:`dispatch` directly with raw protocol lines,
    without opening a real TCP connection.
    """

    def __init__(
        self,
        store: VeloxStore,
        persistence: Optional[SupportsPersistence] = None,
        adaptive: Optional[SupportsAdaptive] = None,
    ) -> None:
        """Bind the dispatcher to a store and its optional collaborators."""
        self.store = store
        self.persistence = persistence
        self.adaptive = adaptive
        self._handlers: Dict[str, Callable[[List[str]], str]] = {
            "GET": self._handle_get,
            "SET": self._handle_set,
            "DEL": self._handle_del,
            "EXISTS": self._handle_exists,
            "KEYS": self._handle_keys,
            "FLUSH": self._handle_flush,
            "EXPIRE": self._handle_expire,
            "TTL": self._handle_ttl,
            "PERSIST": self._handle_persist,
            "POLICY": self._handle_policy,
            "STATS": self._handle_stats,
            "BGSAVE": self._handle_bgsave,
            "BGRESTORE": self._handle_bgrestore,
        }

    def dispatch(self, line: str) -> str:
        """Parse and execute one raw protocol line, returning the response line."""
        try:
            command, args = protocol.parse_line(line)
        except protocol.ProtocolError as exc:
            return protocol.format_error(str(exc))
        handler = self._handlers.get(command)
        if handler is None:
            return protocol.format_error(f"unknown command '{command}'")
        try:
            return handler(args)
        except Exception as exc:  # protocol boundary: never let bad input kill the connection
            return protocol.format_error(str(exc))

    @staticmethod
    def _check_arity(args: List[str], count: int, usage: str) -> None:
        """Raise ``ValueError`` with a usage message if ``args`` has the wrong length."""
        if len(args) != count:
            raise ValueError(f"usage: {usage}")

    def _handle_get(self, args: List[str]) -> str:
        """GET <key> -> VALUE <value> | NULL"""
        self._check_arity(args, 1, "GET <key>")
        value = self.store.get(args[0])
        if self.adaptive is not None:
            self.adaptive.record_hit() if value is not None else self.adaptive.record_miss()
        return protocol.format_null() if value is None else protocol.format_value(value)

    def _handle_set(self, args: List[str]) -> str:
        """SET <key> <value...> -> OK"""
        if len(args) < 2:
            raise ValueError("usage: SET <key> <value...>")
        key, value_tokens = args[0], args[1:]
        value = protocol.parse_value_tokens(value_tokens)
        self.store.set(key, value)
        return protocol.format_ok()

    def _handle_del(self, args: List[str]) -> str:
        """DEL <key> -> VALUE 1|0"""
        self._check_arity(args, 1, "DEL <key>")
        existed = self.store.delete(args[0])
        return protocol.format_value(1 if existed else 0)

    def _handle_exists(self, args: List[str]) -> str:
        """EXISTS <key> -> VALUE 1|0"""
        self._check_arity(args, 1, "EXISTS <key>")
        return protocol.format_value(1 if self.store.exists(args[0]) else 0)

    def _handle_keys(self, args: List[str]) -> str:
        """KEYS -> VALUE <comma-joined keys, possibly empty>"""
        self._check_arity(args, 0, "KEYS")
        return protocol.format_value(self.store.keys())

    def _handle_flush(self, args: List[str]) -> str:
        """FLUSH -> OK"""
        self._check_arity(args, 0, "FLUSH")
        self.store.flush()
        return protocol.format_ok()

    def _handle_expire(self, args: List[str]) -> str:
        """EXPIRE <key> <seconds> -> VALUE 1|0"""
        self._check_arity(args, 2, "EXPIRE <key> <seconds>")
        key, seconds_str = args
        seconds = float(seconds_str)
        ok = self.store.expire(key, seconds)
        return protocol.format_value(1 if ok else 0)

    def _handle_ttl(self, args: List[str]) -> str:
        """TTL <key> -> VALUE <seconds|-1|-2>"""
        self._check_arity(args, 1, "TTL <key>")
        return protocol.format_value(self.store.ttl(args[0]))

    def _handle_persist(self, args: List[str]) -> str:
        """PERSIST <key> -> VALUE 1|0"""
        self._check_arity(args, 1, "PERSIST <key>")
        ok = self.store.persist(args[0])
        return protocol.format_value(1 if ok else 0)

    def _handle_policy(self, args: List[str]) -> str:
        """POLICY SET <lru|lfu|ttl> -> OK"""
        if len(args) != 2 or args[0].upper() != "SET":
            raise ValueError("usage: POLICY SET <lru|lfu|ttl>")
        self.store.set_policy(args[1])
        return protocol.format_ok()

    def _handle_stats(self, args: List[str]) -> str:
        """STATS -> VALUE policy=..,evictions=..,hit_rate=..,miss_rate=.."""
        self._check_arity(args, 0, "STATS")
        fields: Dict[str, object] = {
            "policy": self.store.policy_name(),
            "evictions": self.store.eviction_count,
        }
        if self.adaptive is not None:
            fields.update(self.adaptive.stats())
        else:
            fields["hit_rate"] = "n/a"
            fields["miss_rate"] = "n/a"
        encoded = ",".join(f"{k}={v}" for k, v in fields.items())
        return protocol.format_value(encoded)

    def _handle_bgsave(self, args: List[str]) -> str:
        """BGSAVE -> OK (snapshot write started in background)"""
        self._check_arity(args, 0, "BGSAVE")
        if self.persistence is None:
            raise RuntimeError("persistence not configured")
        self.persistence.bgsave(self.store)
        return protocol.format_ok()

    def _handle_bgrestore(self, args: List[str]) -> str:
        """BGRESTORE -> OK (snapshot loaded)"""
        self._check_arity(args, 0, "BGRESTORE")
        if self.persistence is None:
            raise RuntimeError("persistence not configured")
        self.persistence.bgrestore(self.store)
        return protocol.format_ok()


class VeloxServer:
    """Threaded TCP server exposing a VeloxStore over the Velox protocol.

    Args:
        store: The data store to expose.
        host: Interface to bind to.
        port: TCP port to listen on.
        persistence: Optional AOF/snapshot manager (see persistence.py).
        adaptive: Optional access-pattern tracker (see adaptive.py).
        sweep_interval: Seconds between background TTL sweeps (default 0.1 = 100ms).
    """

    def __init__(
        self,
        store: VeloxStore,
        host: str = "127.0.0.1",
        port: int = 6379,
        persistence: Optional[SupportsPersistence] = None,
        adaptive: Optional[SupportsAdaptive] = None,
        sweep_interval: float = 0.1,
    ) -> None:
        """Configure the server; call :meth:`start` to actually run it."""
        self.store = store
        self.host = host
        self.port = port
        self.dispatcher = CommandDispatcher(store, persistence, adaptive)
        self.sweep_interval = sweep_interval
        self._server_socket: Optional[socket.socket] = None
        self._stop_event = threading.Event()
        self._sweep_thread: Optional[threading.Thread] = None

    def start(self) -> None:
        """Bind the listening socket, start the sweep thread, and accept clients.

        Blocks the calling thread until :meth:`stop` is called (typically
        from a signal handler or another thread) or the process exits.
        """
        self._server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_socket.bind((self.host, self.port))
        self._server_socket.listen()
        self._server_socket.settimeout(0.5)

        self._sweep_thread = threading.Thread(target=self._sweep_loop, daemon=True)
        self._sweep_thread.start()

        print(f"Velox server listening on {self.host}:{self.port} (policy={self.store.policy_name()})")
        try:
            while not self._stop_event.is_set():
                try:
                    conn, addr = self._server_socket.accept()
                except socket.timeout:
                    continue
                thread = threading.Thread(target=self._handle_client, args=(conn, addr), daemon=True)
                thread.start()
        finally:
            self.stop()

    def stop(self) -> None:
        """Signal the sweep loop and accept loop to stop, and close the socket."""
        self._stop_event.set()
        if self._server_socket is not None:
            try:
                self._server_socket.close()
            except OSError:
                pass

    def _sweep_loop(self) -> None:
        """Background loop: actively evict expired keys every ``sweep_interval`` seconds."""
        while not self._stop_event.is_set():
            self.store.purge_expired()
            self._stop_event.wait(self.sweep_interval)

    def _handle_client(self, conn: socket.socket, addr: object) -> None:
        """Read newline-terminated commands from one client until it disconnects."""
        with conn:
            stream = conn.makefile("r", encoding="utf-8", newline="\n")
            for line in stream:
                if not line.strip():
                    continue
                response = self.dispatcher.dispatch(line)
                try:
                    conn.sendall(response.encode("utf-8"))
                except OSError:
                    break


def main() -> None:
    """CLI entry point: parse arguments and run a Velox server until interrupted."""
    parser = argparse.ArgumentParser(description="Velox key-value store server")
    parser.add_argument("--host", default="127.0.0.1", help="Interface to bind to (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=6379, help="TCP port to listen on (default: 6379)")
    parser.add_argument("--policy", default="lru", choices=["lru", "lfu", "ttl"], help="Initial eviction policy")
    parser.add_argument("--max-keys", type=int, default=10_000, help="Key capacity before eviction kicks in")
    parser.add_argument("--aof-path", default="velox.aof", help="Path to the append-only log file")
    parser.add_argument("--snapshot-path", default="velox.snapshot.json", help="Path to the BGSAVE/BGRESTORE snapshot file")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")

    persistence = PersistenceManager(aof_path=args.aof_path, snapshot_path=args.snapshot_path)
    store = VeloxStore(max_keys=args.max_keys, policy=args.policy, on_write=persistence.log)
    persistence.replay(store)
    adaptive = AdaptiveTracker(store)
    adaptive.start()
    server = VeloxServer(store, host=args.host, port=args.port, persistence=persistence, adaptive=adaptive)
    try:
        server.start()
    except KeyboardInterrupt:
        server.stop()
    finally:
        adaptive.stop()


if __name__ == "__main__":
    main()
