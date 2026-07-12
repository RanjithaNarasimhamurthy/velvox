# Velox

Velox is a Redis-inspired in-memory key-value store written from scratch in
pure Python (standard library only — no external dependencies). It speaks a
simple line-based text protocol over raw TCP sockets and supports string,
integer, and list values, per-key TTLs, three pluggable eviction policies
switchable at runtime, an adaptive monitor that recommends policy switches
when the hit rate degrades, and two persistence mechanisms (an append-only
command log and point-in-time JSON snapshots).

I built it to explore, end to end, the moving parts that make a real cache
server work: concurrent socket handling, lock discipline in a shared store,
lazy vs. active TTL expiry, eviction strategy trade-offs, and the
correctness subtleties of write-ahead logging (e.g. why TTLs must be logged
as absolute timestamps, not relative seconds).

## Requirements

Python 3.8+ (uses only the standard library).

## Quick start

Start the server (defaults: `127.0.0.1:6379`, LRU policy, 10,000-key capacity):

```console
$ python3 server.py
Velox server listening on 127.0.0.1:6379 (policy=lru)
```

All server flags:

```console
$ python3 server.py --host 0.0.0.0 --port 6380 --policy lfu --max-keys 50000 \
                    --aof-path velox.aof --snapshot-path velox.snapshot.json
```

On startup the server replays `velox.aof` (if present) to restore state.

Connect with the CLI client in another terminal:

```console
$ python3 client.py --host 127.0.0.1 --port 6379
Connected to Velox at 127.0.0.1:6379. Type 'exit' to quit.
velox> SET greeting hello world
OK
velox> GET greeting
VALUE hello world
```

Run the tests and benchmark:

```console
$ python3 tests.py          # 36 tests, no server needed
$ python3 bench.py          # server must be running first
```

## Protocol

One command per line, space-separated arguments, newline-terminated.
Responses are one of:

| Response | Meaning |
|---|---|
| `OK` | Mutation succeeded, nothing to return |
| `VALUE <data>` | A value follows (lists are comma-joined; boolean results are `1`/`0`) |
| `NULL` | Key does not exist (GET miss) |
| `ERROR <message>` | Command failed; the message says why |

Value typing on `SET`: a single token that parses as an integer is stored
as an int (`SET n 42`), a single token containing commas is stored as a
list (`SET l 1,2,3`), and multiple tokens are joined into one string
(`SET s hello world`). Consequently, string values may not contain literal
commas, and keys may not contain spaces — a deliberate simplification of
the text protocol.

## Command reference

| Command | Example | Response |
|---|---|---|
| `SET key value...` | `SET name velox` | `OK` |
| | `SET count 42` (stored as int) | `OK` |
| | `SET tags a,b,c` (stored as list) | `OK` |
| | `SET msg hello world` (stored as one string) | `OK` |
| `GET key` | `GET name` | `VALUE velox` or `NULL` |
| `DEL key` | `DEL name` | `VALUE 1` (existed) / `VALUE 0` |
| `EXISTS key` | `EXISTS name` | `VALUE 1` / `VALUE 0` |
| `KEYS` | `KEYS` | `VALUE k1,k2,k3` (empty: `VALUE `) |
| `FLUSH` | `FLUSH` | `OK` — removes all keys |
| `EXPIRE key seconds` | `EXPIRE session 30` | `VALUE 1` / `VALUE 0` (no such key) |
| `TTL key` | `TTL session` | `VALUE 29` — seconds left; `-1` no TTL; `-2` no key |
| `PERSIST key` | `PERSIST session` | `VALUE 1` (TTL removed) / `VALUE 0` |
| `POLICY SET lru\|lfu\|ttl` | `POLICY SET lfu` | `OK` — switches eviction policy live |
| `STATS` | `STATS` | `VALUE policy=lru,evictions=12,hit_rate=0.83,miss_rate=0.17` |
| `BGSAVE` | `BGSAVE` | `OK` — snapshot written in background |
| `BGRESTORE` | `BGRESTORE` | `OK` — state replaced from snapshot |

## Benchmark results

From `bench.py` (10,000 SETs then 10,000 GETs, 10 concurrent client
threads, each with its own TCP connection), measured on an Apple Silicon
MacBook with AOF persistence *enabled* (every SET is fsynced before the
response is sent):

```
SET: 10000 ops in 0.377s
  throughput: 26,538 ops/sec
  latency p50: 0.366 ms
  latency p95: 0.441 ms
  latency p99: 0.687 ms

GET: 10000 ops in 0.218s
  throughput: 45,885 ops/sec
  latency p50: 0.193 ms
  latency p95: 0.446 ms
  latency p99: 0.600 ms

TOTAL: 20000 ops in 0.595s (33,628 ops/sec overall)
```

GETs run ~1.7× faster than SETs because every SET pays for a durable AOF
append. Run the server with `--max-keys` comfortably above the benchmark
key count (e.g. `--max-keys 20000`) so eviction doesn't turn GETs into
misses mid-benchmark.

## Architecture

```
client.py ── TCP ──> server.py ──────> store.py <────── eviction.py
bench.py                │  │              │  ▲            (lru/lfu/ttl)
                        │  │   on_write   │  │ replay/restore
                        │  └─ adaptive.py └──┴─ persistence.py
                        └──── protocol.py      (velox.aof / velox.snapshot.json)
```

- **protocol.py** knows only the wire format: it parses lines into
  `(command, args)` and formats the four response types. No store access.
- **server.py** owns all networking: a listener thread accepts connections
  and hands each client to its own daemon thread; a `CommandDispatcher`
  maps command names to handlers (and is unit-testable without sockets).
  A background thread calls `store.purge_expired()` every 100 ms.
- **store.py** is the single source of truth: a dict of values plus a dict
  of absolute expiration timestamps, guarded by one `RLock`. Every module
  above or below it talks to this interface only.
- **persistence.py** hooks into the store's `on_write` callback, so the
  store never imports persistence — the dependency points one way.

### TTL expiry: lazy + active

Expired keys die two ways. *Lazily*: every access (`GET`, `EXISTS`, `TTL`,
`KEYS`, ...) first checks the key's expiration timestamp and drops it if
past due. *Actively*: the server's sweep thread purges all expired keys
every 100 ms, so keys nobody touches still get reclaimed. Capacity is
expressed as a max key count (`--max-keys`) rather than bytes, since exact
object sizing in pure Python is unreliable.

### The eviction system

`eviction.py` defines an abstract `EvictionPolicy` with three
implementations behind a uniform interface (`record_insert` /
`record_access` / `record_remove` / `select_victim`):

- **LRU** keeps an `OrderedDict` of keys ordered by recency; the victim is
  the front of the order.
- **LFU** keeps a per-key access counter; the victim is the minimum count
  (ties broken by insertion order).
- **TTL** picks the key with the *nearest* expiration timestamp, falling
  back to oldest-inserted when no live key has a TTL, so the store can
  always make room.

When a `SET` pushes the store over capacity, the active policy's
`select_victim` chooses one key to drop and the eviction counter
increments (visible in `STATS`). `POLICY SET` builds a fresh policy object
and re-seeds it with the live key set, so switching is safe mid-workload —
the new policy just starts with cold bookkeeping.

### The adaptive switcher

`adaptive.py` records every GET as a hit or miss in a sliding window of
the last 1,000 operations (a bounded `deque`). Every 30 seconds a monitor
thread computes the window's hit rate; if it stays below 40% for **two
consecutive** windows, a recommendation is logged, e.g.:

```
hit rate 22.0% under 'lru' policy has stayed below 40% for 2 consecutive
30s windows - consider 'POLICY SET lfu'
```

It deliberately *recommends* rather than auto-switches — changing eviction
policy shifts which keys survive, so it stays an operator decision. One
healthy window resets the streak, and after firing, the streak restarts so
the log isn't spammed every interval. `STATS` exposes the live numbers.

### Persistence

Two complementary mechanisms:

- **AOF (append-only file).** Every mutating command (`SET`, `DEL`,
  `FLUSH`, TTL changes) is appended to `velox.aof` and fsynced before the
  client gets its response. On startup the log is replayed in order.
  Expirations are logged as `EXPIREAT <key> <absolute-timestamp>` rather
  than the relative `EXPIRE` the client sent — replaying a relative TTL
  after a restart would wrongly extend the key's life; the absolute form
  preserves the original deadline (and keys already past it stay dead).
- **Snapshots.** `BGSAVE` captures the store's state synchronously under
  the lock (so the snapshot is a true point in time), then writes the JSON
  to `velox.snapshot.json` on a background thread — via a temp file and
  atomic rename, so a crash mid-write can't corrupt an existing snapshot.
  `BGRESTORE` replaces the store's contents from that file.

## What I would add next

- **Clustering.** Hash-slot partitioning (à la Redis Cluster's 16,384
  slots) across multiple Velox nodes, with a `MOVED`-style redirect
  response so clients can route themselves.
- **Replication.** Leader–follower: since the AOF already serializes every
  write as a protocol command, streaming that log over a socket to
  followers is a natural extension of the existing persistence design.
- **Lua scripting.** An `EVAL` command executing scripts atomically inside
  the store lock. Python has no stdlib Lua, so realistically this becomes
  either a sandboxed mini-expression language or an optional `lupa`
  dependency.
- **Smaller items:** AOF rewrite/compaction (the log currently grows
  forever), byte-accurate memory accounting, pipelining, richer types
  (hashes, sets), authentication, and quoting in the protocol so values
  can contain commas and spaces.
