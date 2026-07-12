"""Tests for Velox.

Covers the core requirements - GET/SET/DEL, TTL expiry (lazy and active),
and eviction behavior under all three policies - plus the protocol layer,
command dispatcher, persistence round-trips, and the adaptive tracker.
Everything runs against in-process objects (no sockets needed) except the
server integration test at the end, which exercises a real TCP round-trip.

Run with::

    python3 tests.py            # or: python3 -m unittest tests -v
"""

from __future__ import annotations

import os
import socket
import tempfile
import threading
import time
import unittest

import protocol
from adaptive import AdaptiveTracker
from persistence import PersistenceManager
from server import CommandDispatcher, VeloxServer
from store import VeloxStore


class TestStoreBasics(unittest.TestCase):
    """GET, SET, DEL, EXISTS, KEYS, FLUSH on the core store."""

    def setUp(self) -> None:
        """Create a fresh store for each test."""
        self.store = VeloxStore(max_keys=100, policy="lru")

    def test_set_and_get_string(self) -> None:
        """A stored string comes back unchanged."""
        self.store.set("name", "velox")
        self.assertEqual(self.store.get("name"), "velox")

    def test_set_and_get_int(self) -> None:
        """A stored int comes back as an int, not a string."""
        self.store.set("count", 42)
        self.assertEqual(self.store.get("count"), 42)

    def test_set_and_get_list(self) -> None:
        """A stored list comes back with element types preserved."""
        self.store.set("mixed", [1, "two", 3])
        self.assertEqual(self.store.get("mixed"), [1, "two", 3])

    def test_get_missing_returns_none(self) -> None:
        """GET on an absent key returns None rather than raising."""
        self.assertIsNone(self.store.get("nope"))

    def test_set_overwrites(self) -> None:
        """SET on an existing key replaces the value."""
        self.store.set("k", "old")
        self.store.set("k", "new")
        self.assertEqual(self.store.get("k"), "new")

    def test_set_rejects_bad_types(self) -> None:
        """Only str, int, and list values are accepted."""
        with self.assertRaises(TypeError):
            self.store.set("f", 3.14)  # type: ignore[arg-type]

    def test_delete(self) -> None:
        """DEL removes the key and reports whether it existed."""
        self.store.set("k", "v")
        self.assertTrue(self.store.delete("k"))
        self.assertIsNone(self.store.get("k"))
        self.assertFalse(self.store.delete("k"))

    def test_exists(self) -> None:
        """EXISTS reflects presence without modifying anything."""
        self.assertFalse(self.store.exists("k"))
        self.store.set("k", "v")
        self.assertTrue(self.store.exists("k"))

    def test_keys_and_flush(self) -> None:
        """KEYS lists live keys; FLUSH removes everything."""
        self.store.set("a", 1)
        self.store.set("b", 2)
        self.assertEqual(sorted(self.store.keys()), ["a", "b"])
        self.store.flush()
        self.assertEqual(self.store.keys(), [])


class TestTTLExpiry(unittest.TestCase):
    """EXPIRE/TTL/PERSIST and both lazy and active expiry."""

    def setUp(self) -> None:
        """Create a fresh store for each test."""
        self.store = VeloxStore()

    def test_ttl_reporting(self) -> None:
        """TTL returns -2 for missing keys, -1 without TTL, else seconds left."""
        self.assertEqual(self.store.ttl("missing"), -2)
        self.store.set("k", "v")
        self.assertEqual(self.store.ttl("k"), -1)
        self.store.expire("k", 100)
        self.assertTrue(0 < self.store.ttl("k") <= 100)

    def test_lazy_expiry_on_get(self) -> None:
        """An expired key is evicted the moment it is accessed."""
        self.store.set("k", "v")
        self.store.expire("k", 0.1)
        time.sleep(0.2)
        self.assertIsNone(self.store.get("k"))
        self.assertEqual(self.store.ttl("k"), -2)

    def test_lazy_expiry_on_exists_and_keys(self) -> None:
        """EXISTS and KEYS also treat expired keys as gone."""
        self.store.set("k", "v")
        self.store.expire("k", 0.1)
        time.sleep(0.2)
        self.assertFalse(self.store.exists("k"))
        self.assertEqual(self.store.keys(), [])

    def test_active_expiry_via_purge(self) -> None:
        """purge_expired (the background sweep's workhorse) drops expired keys."""
        self.store.set("gone", "v")
        self.store.set("stays", "v")
        self.store.expire("gone", 0.1)
        time.sleep(0.2)
        purged = self.store.purge_expired()
        self.assertEqual(purged, ["gone"])
        self.assertEqual(self.store.keys(), ["stays"])

    def test_persist_removes_ttl(self) -> None:
        """PERSIST clears the TTL so the key no longer expires."""
        self.store.set("k", "v")
        self.store.expire("k", 0.1)
        self.assertTrue(self.store.persist("k"))
        time.sleep(0.2)
        self.assertEqual(self.store.get("k"), "v")
        self.assertEqual(self.store.ttl("k"), -1)

    def test_set_clears_ttl(self) -> None:
        """Overwriting a key with SET removes any previous TTL."""
        self.store.set("k", "v1")
        self.store.expire("k", 0.1)
        self.store.set("k", "v2")
        time.sleep(0.2)
        self.assertEqual(self.store.get("k"), "v2")


class TestEviction(unittest.TestCase):
    """Capacity-limit eviction under each of the three policies."""

    def test_lru_evicts_least_recently_used(self) -> None:
        """The key untouched the longest is the one evicted."""
        store = VeloxStore(max_keys=2, policy="lru")
        store.set("a", 1)
        store.set("b", 2)
        store.get("a")  # b is now least recently used
        store.set("c", 3)
        self.assertTrue(store.exists("a"))
        self.assertFalse(store.exists("b"))
        self.assertTrue(store.exists("c"))
        self.assertEqual(store.eviction_count, 1)

    def test_lfu_evicts_least_frequently_used(self) -> None:
        """The key with the fewest accesses is the one evicted."""
        store = VeloxStore(max_keys=2, policy="lfu")
        store.set("a", 1)
        store.set("b", 2)
        store.get("a")
        store.get("a")
        store.set("c", 3)
        self.assertTrue(store.exists("a"))
        self.assertFalse(store.exists("b"))
        self.assertTrue(store.exists("c"))

    def test_ttl_policy_evicts_nearest_expiration(self) -> None:
        """The key expiring soonest is evicted before longer-lived ones."""
        store = VeloxStore(max_keys=2, policy="ttl")
        store.set("long", 1)
        store.expire("long", 1000)
        store.set("short", 2)
        store.expire("short", 5)
        store.set("new", 3)
        self.assertTrue(store.exists("long"))
        self.assertFalse(store.exists("short"))
        self.assertTrue(store.exists("new"))

    def test_ttl_policy_falls_back_without_ttls(self) -> None:
        """With no TTLs anywhere, the TTL policy still frees a slot."""
        store = VeloxStore(max_keys=2, policy="ttl")
        store.set("a", 1)
        store.set("b", 2)
        store.set("c", 3)
        self.assertEqual(len(store.keys()), 2)

    def test_policy_switch_at_runtime(self) -> None:
        """set_policy swaps strategies and eviction keeps working."""
        store = VeloxStore(max_keys=2, policy="lru")
        store.set("a", 1)
        store.set("b", 2)
        store.set_policy("lfu")
        self.assertEqual(store.policy_name(), "lfu")
        store.set("c", 3)
        self.assertEqual(len(store.keys()), 2)


class TestProtocol(unittest.TestCase):
    """Line parsing and response formatting."""

    def test_parse_line(self) -> None:
        """Commands are uppercased and arguments split on whitespace."""
        self.assertEqual(protocol.parse_line("set foo bar\n"), ("SET", ["foo", "bar"]))

    def test_parse_empty_line_raises(self) -> None:
        """Blank input is a protocol error, not a silent no-op."""
        with self.assertRaises(protocol.ProtocolError):
            protocol.parse_line("   ")

    def test_parse_value_tokens(self) -> None:
        """Value tokens map to int, list, or (joined) string correctly."""
        self.assertEqual(protocol.parse_value_tokens(["42"]), 42)
        self.assertEqual(protocol.parse_value_tokens(["1,2,x"]), [1, 2, "x"])
        self.assertEqual(protocol.parse_value_tokens(["hello", "world"]), "hello world")

    def test_response_formatting(self) -> None:
        """The four response types serialize with trailing newlines."""
        self.assertEqual(protocol.format_ok(), "OK\n")
        self.assertEqual(protocol.format_value([1, 2]), "VALUE 1,2\n")
        self.assertEqual(protocol.format_null(), "NULL\n")
        self.assertEqual(protocol.format_error("boom"), "ERROR boom\n")


class TestDispatcher(unittest.TestCase):
    """Command dispatch without any sockets."""

    def setUp(self) -> None:
        """Create a dispatcher over a small fresh store."""
        self.store = VeloxStore(max_keys=100)
        self.dispatcher = CommandDispatcher(self.store)

    def test_round_trip(self) -> None:
        """A representative command sequence produces the documented responses."""
        self.assertEqual(self.dispatcher.dispatch("SET k v"), "OK\n")
        self.assertEqual(self.dispatcher.dispatch("GET k"), "VALUE v\n")
        self.assertEqual(self.dispatcher.dispatch("DEL k"), "VALUE 1\n")
        self.assertEqual(self.dispatcher.dispatch("GET k"), "NULL\n")

    def test_unknown_command(self) -> None:
        """Unknown commands return ERROR without raising."""
        self.assertTrue(self.dispatcher.dispatch("NOPE").startswith("ERROR"))

    def test_arity_errors(self) -> None:
        """Wrong argument counts return usage errors."""
        self.assertIn("usage", self.dispatcher.dispatch("GET"))
        self.assertIn("usage", self.dispatcher.dispatch("SET onlykey"))

    def test_policy_set(self) -> None:
        """POLICY SET switches the live policy."""
        self.assertEqual(self.dispatcher.dispatch("POLICY SET ttl"), "OK\n")
        self.assertEqual(self.store.policy_name(), "ttl")


class TestPersistence(unittest.TestCase):
    """AOF logging/replay and snapshot save/restore round-trips."""

    def setUp(self) -> None:
        """Point the persistence manager at throwaway temp files."""
        self.tmpdir = tempfile.TemporaryDirectory()
        self.pm = PersistenceManager(
            aof_path=os.path.join(self.tmpdir.name, "t.aof"),
            snapshot_path=os.path.join(self.tmpdir.name, "t.snapshot.json"),
        )

    def tearDown(self) -> None:
        """Remove the temp files."""
        self.tmpdir.cleanup()

    def test_aof_replay_restores_state(self) -> None:
        """A replayed AOF reproduces sets, deletes, and persisted TTLs."""
        original = VeloxStore(on_write=self.pm.log)
        original.set("a", "1")
        original.set("b", [1, 2])
        original.delete("a")
        restored = VeloxStore()
        self.pm.replay(restored)
        self.assertFalse(restored.exists("a"))
        self.assertEqual(restored.get("b"), [1, 2])

    def test_aof_replay_drops_already_expired_keys(self) -> None:
        """Keys whose absolute expiry passed before replay do not come back."""
        original = VeloxStore(on_write=self.pm.log)
        original.set("gone", "v")
        original.expire("gone", 0.1)
        time.sleep(0.2)
        restored = VeloxStore()
        self.pm.replay(restored)
        self.assertFalse(restored.exists("gone"))

    def test_snapshot_round_trip(self) -> None:
        """bgsave then bgrestore reproduces values and remaining TTLs."""
        original = VeloxStore()
        original.set("x", "hello")
        original.set("y", [1, 2, 3])
        original.expire("y", 100)
        self.pm.bgsave(original)
        deadline = time.time() + 2
        while not os.path.exists(self.pm.snapshot_path) and time.time() < deadline:
            time.sleep(0.02)
        restored = VeloxStore()
        self.pm.bgrestore(restored)
        self.assertEqual(restored.get("x"), "hello")
        self.assertEqual(restored.get("y"), [1, 2, 3])
        self.assertTrue(0 < restored.ttl("y") <= 100)

    def test_bgrestore_without_snapshot_raises(self) -> None:
        """Restoring before any snapshot exists is a clear error."""
        with self.assertRaises(FileNotFoundError):
            self.pm.bgrestore(VeloxStore())


class TestAdaptiveTracker(unittest.TestCase):
    """Sliding-window hit rate and recommendation logic."""

    def setUp(self) -> None:
        """Create a tracker with a tiny window and no background thread."""
        self.store = VeloxStore(policy="lru")
        self.tracker = AdaptiveTracker(self.store, window_size=10)

    def test_hit_rate_over_window(self) -> None:
        """Hit rate reflects only the most recent window_size operations."""
        for _ in range(3):
            self.tracker.record_hit()
        for _ in range(7):
            self.tracker.record_miss()
        self.assertAlmostEqual(self.tracker.current_hit_rate(), 0.3)
        stats = self.tracker.stats()
        self.assertAlmostEqual(float(stats["hit_rate"]), 0.3)
        self.assertAlmostEqual(float(stats["miss_rate"]), 0.7)

    def test_recommendation_after_two_low_windows(self) -> None:
        """A recommendation fires only on the second consecutive low window."""
        for _ in range(10):
            self.tracker.record_miss()
        self.assertIsNone(self.tracker.evaluate_window())
        self.assertEqual(self.tracker.evaluate_window(), "lfu")
        self.assertEqual(len(self.tracker.recommendations()), 1)

    def test_healthy_window_resets_streak(self) -> None:
        """One healthy window in between prevents the recommendation."""
        for _ in range(10):
            self.tracker.record_miss()
        self.assertIsNone(self.tracker.evaluate_window())
        for _ in range(10):
            self.tracker.record_hit()
        self.assertIsNone(self.tracker.evaluate_window())
        for _ in range(10):
            self.tracker.record_miss()
        self.assertIsNone(self.tracker.evaluate_window())


class TestServerIntegration(unittest.TestCase):
    """One real TCP round-trip through VeloxServer on an ephemeral port."""

    def test_tcp_round_trip_and_active_expiry(self) -> None:
        """Commands work over a real socket and the sweep evicts expired keys."""
        store = VeloxStore()
        server = VeloxServer(store, host="127.0.0.1", port=0, sweep_interval=0.05)
        # Bind manually on port 0 to grab an ephemeral port, then run start()
        # in a daemon thread.
        thread = threading.Thread(target=server.start, daemon=True)
        thread.start()
        deadline = time.time() + 2
        while server._server_socket is None and time.time() < deadline:
            time.sleep(0.02)
        assert server._server_socket is not None
        port = server._server_socket.getsockname()[1]

        try:
            conn = socket.create_connection(("127.0.0.1", port), timeout=2)
            reader = conn.makefile("r", encoding="utf-8", newline="\n")

            def send(cmd: str) -> str:
                conn.sendall((cmd + "\n").encode())
                return reader.readline().strip()

            self.assertEqual(send("SET k v"), "OK")
            self.assertEqual(send("GET k"), "VALUE v")
            self.assertEqual(send("EXPIRE k 0.1"), "VALUE 1")
            time.sleep(0.3)  # several sweep intervals pass
            # Active (background) expiry: the key is gone from the store
            # itself, without this client ever GETting it again.
            self.assertFalse(store.exists("k"))
            self.assertEqual(send("GET k"), "NULL")
            conn.close()
        finally:
            server.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)
