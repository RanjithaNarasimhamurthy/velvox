# Velox — Complete Project Documentation

This document explains the entire Velox project from first principles: it
assumes you know basic Python but nothing about databases, networking, or
caching. It builds up from "what is a key-value store" to the full system
design, and for every major choice it explains **what** was decided, **what
the alternatives were**, and **why this one won**.

**Contents**

1. [Part 1 — The basics: concepts you need first](#part-1)
2. [Part 2 — The big picture: how the pieces fit together](#part-2)
3. [Part 3 — Life of a command: tracing one request end to end](#part-3)
4. [Part 4 — Subsystem deep dives](#part-4)
   - 4.1 The store (`store.py`)
   - 4.2 TTL expiry: lazy + active
   - 4.3 Eviction (`eviction.py`)
   - 4.4 The wire protocol (`protocol.py`)
   - 4.5 The TCP server (`server.py`)
   - 4.6 Persistence (`persistence.py`)
   - 4.7 The adaptive switcher (`adaptive.py`)
   - 4.8 The client (`client.py`)
   - 4.9 Benchmarking (`bench.py`)
   - 4.10 Testing strategy (`tests.py`)
5. [Part 5 — Design decisions, alternatives, and trade-offs](#part-5)
6. [Part 6 — Known limitations, and how real Redis does it](#part-6)
7. [Glossary](#glossary)

---

<a name="part-1"></a>
## Part 1 — The basics: concepts you need first

### 1.1 What is a key-value store?

The simplest possible database. It stores pairs: a **key** (a name, like
`"user:42:name"`) and a **value** (data, like `"Ranjitha"`). You can only
do a few things: put a value under a key, get the value back by its key,
delete it, and check if it exists. There are no tables, no SQL, no joins.

In Python terms, a key-value store is conceptually just a `dict` — and in
fact, the heart of Velox literally *is* a Python dict. Everything else in
the project exists to solve the problems that appear when you take that
dict and:

1. let **many programs on different machines** talk to it at once,
2. let it **forget things on a schedule** (TTLs),
3. stop it from **growing forever** (eviction),
4. make it **survive a restart** (persistence).

### 1.2 What is Redis, and what does "Redis-inspired" mean?

Redis is the most widely used real-world in-memory key-value store. It's a
C program that keeps all data in RAM, serves requests over TCP, and is
typically used as a **cache**: a fast small store sitting in front of a
slow big one (like a SQL database), holding recently used data so repeat
reads don't hit the slow path.

Velox copies Redis's *shape* — in-memory data, TCP text commands, TTLs,
eviction policies, an append-only file, snapshots, even the default port
6379 — but it is built from scratch in pure Python, simplified everywhere,
as a learning vehicle. Part 6 lists where real Redis differs.

### 1.3 Why keep data in memory (RAM)?

Reading RAM takes ~100 nanoseconds. Reading an SSD takes ~100
microseconds — about **1,000× slower**. A cache's entire job is speed, so
it keeps everything in RAM and accepts the two costs that come with that:

- **RAM is small** → you need *eviction*: a rule for which key to throw
  away when you're full (Part 4.3).
- **RAM is volatile** — power off, data gone → you need *persistence*:
  some record on disk from which you can rebuild (Part 4.6).

These two problems drive roughly half of Velox's code.

### 1.4 What are TCP, sockets, ports, and a "protocol"?

When two programs talk over a network they need:

- **TCP** — the transport. Think of it as a reliable two-way pipe: bytes
  you write on one end come out the other end, in order, or the
  connection errors out. TCP handles retransmission, ordering, etc.
- **A socket** — the programming handle to that pipe. Python's `socket`
  module wraps the operating system's networking API. A *server* socket
  `bind`s to an address, `listen`s, and `accept`s incoming connections;
  each accept gives you a new socket connected to one client.
- **A port** — a number (0–65535) that lets one machine host many network
  services. Velox uses 6379 by default (Redis's port).
- **A protocol** — the *language* both sides agree to speak over the pipe.
  TCP only gives you a byte stream; the protocol defines where one message
  ends and the next begins, and what the bytes mean. Velox's protocol is
  deliberately trivial: **one command per line** (`SET name velox\n`),
  and one response line back (`OK\n`). See Part 4.4.

### 1.5 What are threads, race conditions, and locks?

A **thread** is an independent flow of execution inside one process. Velox
uses threads so that ten connected clients can all be served "at once"
rather than queueing behind each other.

The danger: two threads touching the same data simultaneously. Suppose
thread A runs `if key in data: return data[key]` while thread B deletes
that key between A's check and A's read — A crashes with a `KeyError`.
That's a **race condition**: a bug that only appears under specific,
unlucky timing.

The fix is a **lock** (mutex): an object only one thread can hold at a
time. Every operation that touches shared data does so inside
`with self._lock:` — any other thread that tries must wait. Velox uses one
lock around the whole store (a "coarse-grained" lock — Part 5 discusses
why that's the right call here).

Two lock details that matter in this codebase:

- **`RLock` vs `Lock`**: an `RLock` (re-entrant lock) may be re-acquired
  by the thread that already holds it. Velox's store uses `RLock` because
  some store methods call other store methods (e.g. `load()` calls
  `flush()` and `set()`); with a plain `Lock`, that inner acquisition
  would deadlock against itself.
- **Python's GIL**: CPython has a Global Interpreter Lock — only one
  thread executes Python *bytecode* at a time. This means Velox's threads
  don't give parallel CPU speedup. They still help enormously, because
  threads spend most of their time **blocked on network I/O** (waiting
  for a client's next command), and the GIL is released while blocking.
  Threading here is about *concurrency* (overlapping waits), not
  *parallelism* (using multiple cores). Also note: the GIL does **not**
  make compound operations safe — `check then act` sequences still race —
  so the explicit lock is required regardless.

### 1.6 What is a TTL?

**Time To Live** — an expiry timer on a key. `EXPIRE session:abc 30` means
"delete this key 30 seconds from now." Caches use TTLs constantly:
sessions that log you out, cached API responses that shouldn't be served
stale forever, rate-limit counters that reset each minute.

The design question a TTL raises: *who* deletes the key when its time
comes? Velox answers "two mechanisms, lazy and active" — Part 4.2.

### 1.7 What are cache hits, misses, and hit rate?

When a client asks for a key: found → a **hit**; not found → a **miss**.
The **hit rate** is hits ÷ total lookups over some window. It's *the*
health metric for a cache: a 95% hit rate means the slow backing store is
only bothered 1 time in 20; a 30% hit rate means the cache is barely
helping. Velox tracks this in `adaptive.py` and reports it via `STATS`.

### 1.8 What is durability, and what is fsync?

**Durability** = once the database says "OK" to a write, that write
survives a crash. It's harder than it sounds, because `file.write()` in
Python does **not** put bytes on disk — it puts them in a userspace
buffer; `flush()` moves them to the *operating system's* cache; only
**`os.fsync()`** forces the OS to actually write them to the physical
device. If the machine loses power after `write()` but before `fsync()`,
the data is gone even though your program "wrote" it. Velox fsyncs every
AOF append *before* answering the client — that's what makes its `OK` a
durable promise (and it's exactly why SETs benchmark slower than GETs).

---

<a name="part-2"></a>
## Part 2 — The big picture

### 2.1 The files and what each owns

```
velox/
  store.py         The data itself: values, TTLs, capacity, thread safety
  eviction.py      Three interchangeable "who gets evicted" strategies
  protocol.py      The wire language: parse request lines, format responses
  server.py        Networking: sockets, threads, command dispatch, sweeps
  persistence.py   Disk: append-only log (AOF) + JSON snapshots
  adaptive.py      Observation: hit-rate window, policy recommendations
  client.py        Interactive REPL client + reusable client class
  bench.py         Load generator + latency statistics
  tests.py         36 unit/integration tests
```

### 2.2 The dependency graph

```
            client.py   bench.py          (client side)
                 \        /
                  TCP socket
                      |
                  server.py ——— protocol.py
                   /   |   \
         adaptive.py   |    persistence.py ——— protocol.py
                   \   |   /
                    store.py
                       |
                   eviction.py
```

Arrows point at what a module imports. The rules that keep this clean:

- **`store.py` is the center of gravity** and knows nothing above it: it
  never imports protocol, server, persistence, or adaptive. It exposes
  plain Python methods (`get`, `set`, `expire`, ...) and one generic
  callback (`on_write`) that persistence plugs into.
- **`protocol.py` is pure**: string in, tuple out. No store, no sockets,
  no state. Both the server and the persistence layer reuse it (the AOF
  file happens to use the same format as the wire — a nice consequence).
- **`server.py` is the only module that knows about sockets**, and it
  treats persistence/adaptive as *optional* plug-ins (typed as
  `typing.Protocol` interfaces), so the server runs fine without them.

Why this matters: every module can be imported and tested by itself. The
tests exercise the dispatcher without sockets, persistence without a
server, and the adaptive tracker without waiting 30 real seconds — all
possible only because the dependencies point one way.

### 2.3 The threads at runtime

A running Velox server has these threads:

| Thread | Created by | Job |
|---|---|---|
| Main / accept loop | `server.start()` | `accept()` new client connections |
| One per client | accept loop | Read lines, dispatch, write responses |
| TTL sweeper | `server.start()` | Every 100 ms: purge expired keys |
| Adaptive monitor | `adaptive.start()` | Every 30 s: evaluate the hit-rate window |
| Snapshot writer | `BGSAVE` (transient) | Write captured state to disk, then exit |

All of them ultimately funnel into `store.py`, whose single lock
serializes their access — which is exactly why the store's thread safety
is the one thing the whole design leans on.

---

<a name="part-3"></a>
## Part 3 — Life of a command

The single best way to understand the system is to trace one request all
the way through. Client types: **`SET name velox`**.

1. **Client side (`client.py`).** The REPL reads the line from stdin,
   appends `\n`, and writes the bytes `SET name velox\n` to its TCP
   socket. Then it blocks, waiting to read one response line.

2. **Server, client thread (`server.py`).** The thread dedicated to this
   connection is blocked in a `for line in stream` loop over the socket
   (wrapped in a file object via `conn.makefile()`, which handles the
   "wait until a full `\n`-terminated line arrives" buffering for us). The
   line arrives; the thread calls `dispatcher.dispatch("SET name velox\n")`.

3. **Parsing (`protocol.py`).** `parse_line` strips and splits the line:
   command `"SET"` (uppercased, so `set` works too), args
   `["name", "velox"]`. The dispatcher looks up `"SET"` in its handler
   table and calls `_handle_set`, which calls
   `protocol.parse_value_tokens(["velox"])` → it's one token, not an
   integer, no commas → the string `"velox"`.

4. **The store (`store.py`).** `store.set("name", "velox")`:
   - acquires the lock;
   - notes the key is new, writes `_data["name"] = "velox"`;
   - clears any old TTL for the key;
   - tells the eviction policy `record_insert("name")` so its
     bookkeeping stays in sync;
   - checks capacity — if the store is now over `max_keys`, asks the
     policy for a victim and drops it;
   - releases the lock;
   - calls the `on_write` hook: `("SET", ["name", "velox"])`.

5. **Persistence (`persistence.py`).** The hook is `PersistenceManager.log`:
   it appends the line `SET name velox` to `velox.aof`, then `flush()`,
   then `os.fsync()`. Only when the bytes are durably on disk does the
   call return. (An internal lock makes concurrent appends from multiple
   client threads safe.)

6. **Response.** `_handle_set` returns `protocol.format_ok()` → `"OK\n"`.
   The client thread `sendall`s those bytes back. The client's blocked
   `readline()` completes, prints `OK`, and shows the next prompt.

A `GET name` afterwards takes the same path but: the store records an
access with the eviction policy (this is what makes LRU/LFU work), the
dispatcher tells the adaptive tracker "hit" or "miss", nothing is logged
to the AOF (reads don't change state), and the response is
`VALUE velox\n` — or `NULL\n` if the key is missing or expired.

If the server were restarted in between: on boot, `main()` constructs the
store, then `persistence.replay(store)` re-executes every line of
`velox.aof` in order (with logging disabled, so replay doesn't re-append
what it's reading) — and `name` is back.

---

<a name="part-4"></a>
## Part 4 — Subsystem deep dives

### 4.1 The store (`store.py`)

**The data model is two dicts:**

```python
self._data:        Dict[str, VeloxValue]  # key -> value
self._expirations: Dict[str, float]       # key -> absolute expiry (unix time)
```

`VeloxValue = Union[str, int, List[Union[str, int]]]` — the three
supported types. `set()` type-checks and raises `TypeError` for anything
else, so garbage can't get in at the Python API level either.

**Why a second dict instead of storing `(value, expiry)` tuples?** Most
keys never have a TTL. A separate dict means non-TTL keys pay zero
overhead, "does this key have a TTL?" is one lookup, and the background
sweeper can scan *only* the expirations dict rather than every key.

**Why absolute timestamps instead of "seconds remaining"?** A countdown
would have to be, well, counted down. An absolute deadline
(`time.time() + seconds`, computed once at `EXPIRE` time) makes expiry a
stateless comparison — `now >= deadline` — that any thread can evaluate
any time. This choice also pays off in persistence (see 4.6).

**Thread safety.** Every public method acquires `self._lock` (an
`RLock` — re-entrant, because methods like `load()` call `flush()` and
`set()` internally) around *all* reads and writes. One deliberate subtlety:
the `on_write` persistence hook is invoked **outside** the lock. Two
reasons:

1. *Latency*: the hook does a disk fsync (~hundreds of µs). Holding the
   store lock across it would block every other client thread on every
   write — reads included.
2. *Deadlock hygiene*: calling foreign code (the hook could be anything)
   while holding your lock is how lock-ordering deadlocks happen.

The accepted trade-off: under concurrency, two near-simultaneous writes
could reach the AOF in a slightly different order than they hit memory.
For overlapping writes to *different* keys that's harmless; for the same
key it's a theoretical anomaly a production system would close with a
sequence number. Documented rather than solved — the fix isn't worth the
complexity at this scale.

**Capacity: `max_keys`, not bytes.** Redis limits memory in bytes
(`maxmemory 2gb`). Velox limits the number of keys instead. Why: in
CPython, "how many bytes does this object take" is genuinely hard —
`sys.getsizeof` doesn't follow references (a list's contents aren't
counted), interning and allocator overhead distort things. A byte-based
limit would be precise-looking but wrong. A key count is honest,
predictable, and exercises the exact same eviction machinery.

**Eviction counters.** The store counts `eviction_count` (capacity
evictions) and `expired_count` (TTL removals) separately — they answer
different operational questions ("is my cache too small?" vs "are my TTLs
doing the work?"), and `STATS` exposes the former.

### 4.2 TTL expiry: lazy + active

When a key's deadline passes, *something* has to delete it. There are two
classic strategies, and Velox (like Redis) uses **both**:

**Lazy expiry** — every read path (`get`, `exists`, `ttl`, `keys`,
`snapshot`/`dump`) first checks "is this key expired?" and deletes it
before answering. This guarantees **correctness**: no client can ever
observe an expired value, no matter what the background machinery is
doing. Implemented as `_lazy_evict_if_expired()`, called at the top of
each accessor while the lock is held.

**Active expiry** — a daemon thread in the server calls
`store.purge_expired()` every 100 ms, which scans for and drops every
expired key. This guarantees **resource reclamation**: a key that nobody
ever asks for again would otherwise sit in RAM forever, invisible but
occupying space, and would distort the capacity count.

Why both are needed: lazy alone leaks memory for untouched keys; active
alone has a 100 ms blind window in which a client could read an expired
value. Together, each covers the other's gap.

**Design choice — full scan vs. priority queue:** `purge_expired()` scans
every key with a TTL, which is O(n) per sweep. Redis avoids scanning
(random sampling); a textbook alternative is a min-heap of
(expiry, key) pairs so you only inspect keys that are actually due. Velox
chose the scan because at 10 sweeps/second over ≤10k keys it's a few
milliseconds of work per second, and a heap adds real bookkeeping
complexity (a key's TTL can be overwritten or removed, leaving stale heap
entries that need lazy invalidation). Simplicity won; the trade-off is
documented and the heap is a clean future upgrade if key counts grow 100×.

**Sweep cadence trivia:** the interval is a constructor parameter
(`sweep_interval=0.1`), not a hardcoded constant — which is why tests can
run the sweeper at 50 ms and finish fast, and why the requirement
("every 100 ms") is the *default*, not a magic number buried in a loop.

### 4.3 Eviction (`eviction.py`)

**The problem.** The store is full (`len(data) > max_keys`) and a new key
arrives. Someone must leave. The *policy* decides who — and the right
policy depends on the workload, which is why Velox makes it pluggable and
runtime-switchable.

**The interface.** An abstract base class, `EvictionPolicy`, with four
methods every strategy implements:

```python
record_insert(key)    # a key was added
record_access(key)    # a key was read or overwritten
record_remove(key)    # a key left the store (any reason)
select_victim(keys, expirations) -> key   # who dies
```

This is the **Strategy pattern**: the store calls these hooks at the right
moments and otherwise has no idea which policy is active. Note the
*inversion*: the policy doesn't watch the store; the store *narrates its
own behavior* to the policy. That keeps each policy a small, pure data
structure that's trivially testable with no store at all.

`select_victim` receives the live key set and the expirations map as
arguments (rather than the policy holding a store reference) — policies
stay stateless with respect to the store, and the same policy object could
in principle serve any store.

**LRU (Least Recently Used).** "Evict what you haven't touched longest."
The default, and the right choice for workloads with *temporal locality*
(recently used ⇒ likely used again — most workloads). Implementation: an
`OrderedDict` used as an ordered set; every access `move_to_end(key)`;
the victim is the front. All operations O(1). This is the classic LRU
construction — a hash map fused with an ordering — and `OrderedDict`
(a hash map over a doubly-linked list) is exactly that, built in.

**LFU (Least Frequently Used).** "Evict what you use *rarest*." Better
than LRU when a few keys are perennially hot but a stream of one-off keys
would flush them out of an LRU (a "scan-resistant" workload).
Implementation: a dict of access counts; victim = min count, ties broken
by earliest insertion. Selection is O(n) — see the trade-off note below.
Known classic weakness (kept, for pedagogy): a key that was hot *last
week* keeps its high count forever and becomes unevictable; real systems
age/decay the counters (Redis's LFU does).

**TTL (nearest expiration).** "Evict what was going to die soonest
anyway" — it minimizes information lost, since the victim had the least
remaining useful life. Only sensible when most keys carry TTLs, so:
if no live key has a TTL, it falls back to evicting the oldest-inserted
key rather than failing — the store must *always* be able to make room.

**Trade-off, stated honestly:** LFU's and TTL's `select_victim` are O(n)
scans, versus O(1) for textbook-optimal structures (frequency-bucket
lists for LFU, a min-heap for TTL). Chosen because eviction only runs
when the store is at capacity — once per over-capacity insert — and at
10k keys a `min()` over a dict is microseconds. The optimal structures
are significantly more code (the O(1) LFU is a famous paper in itself)
for no observable gain at this scale.

**Runtime switching.** `POLICY SET lfu` calls `store.set_policy("lfu")`,
which builds a *fresh* policy object and calls `record_insert` for every
live key, then swaps it in under the lock. Design consequence: the new
policy starts with **cold bookkeeping** (no access history — everything
looks equally-recently inserted). The alternative — continuously feeding
all three policies so any switch is warm — was rejected as 3× bookkeeping
on the hot path to optimize an operation that happens approximately never.
Cold-start converges after a brief period of normal traffic.

**Why each policy re-derives liveness in `select_victim`:** the policy's
internal structures can briefly contain keys the store already dropped
(orderings update under the store's lock, but the two structures aren't
one atomic unit). Victim selection therefore intersects its candidate
with the store's actual live key set — a belt-and-suspenders check that
makes the policies robust to any drift.

### 4.4 The wire protocol (`protocol.py`)

**The format.** Request: one line, space-separated —
`COMMAND arg1 arg2 ...\n`. Response: exactly one line, in one of four
shapes:

| Shape | Meaning |
|---|---|
| `OK` | Mutation succeeded, nothing to return |
| `VALUE <data>` | Here's your data (lists comma-joined; booleans as `1`/`0`) |
| `NULL` | GET miss — key absent or expired |
| `ERROR <message>` | Something was wrong with the command |

**Why a text protocol?** The alternative was a binary protocol (length
prefixes, type tags — like Redis's actual RESP protocol). Text won
because: you can debug the server with `telnet`/`nc` and your own eyes;
the parser is ~20 lines; and the AOF file gets to reuse the same format,
making the log *itself* human-readable and hand-editable. The cost is
real and documented: **values can't contain the delimiter characters**.
A space means "next argument," a comma means "list element," a newline
means "end of command." So `SET k hello, world` doesn't store the string
you might expect. Fixing this needs quoting/escaping (or length-prefixed
binary framing) — deliberately out of scope, listed as future work.

**Value typing rules** (`parse_value_tokens`) — the wire carries only
text, so types are inferred:

- `SET n 42` → the single token parses as `int` → stored as `42`
- `SET l 1,2,x` → single token with commas → list `[1, 2, "x"]`
  (each element independently int-or-string)
- `SET s hello world` → multiple tokens → joined string `"hello world"`
- `SET s 42 x` → multiple tokens → the *string* `"42 x"` (join wins)

**Response discipline.** Every command returns **exactly one line**, and
boolean-ish results are `VALUE 1`/`VALUE 0` rather than bare `OK`/`NULL`.
This uniformity is what lets the client be a dumb two-liner: *send one
line, read one line*. If some commands returned multi-line responses, the
client would need per-command knowledge of how much to read — a classic
protocol design smell. (`NULL` is reserved for GET's "no such value"; DEL
on a missing key is not an error, it's `VALUE 0`, matching Redis's
"deleted 0 keys" semantics.)

**What protocol.py is *not*:** it never executes anything. Parsing and
execution are separate layers (dispatch lives in the server), so the
protocol module is pure functions — trivially testable, reusable by the
persistence layer, and impossible to break by changing store behavior.

### 4.5 The TCP server (`server.py`)

**Two classes, deliberately split:**

- **`CommandDispatcher`** — knows *what commands mean*: a dict mapping
  command names to handler methods, each of which validates arity, calls
  the store, and formats a response. Knows nothing about sockets. This is
  the piece the tests drive directly (`dispatch("SET k v")` → `"OK\n"`)
  without any networking.
- **`VeloxServer`** — knows *how bytes move*: bind/listen/accept, one
  thread per client, the sweep thread. Knows nothing about what commands
  mean.

**The concurrency model: thread-per-client.** Each accepted connection
gets a dedicated thread running "read line → dispatch → send response"
until the client disconnects. Alternatives considered:

| Model | Why not |
|---|---|
| Single-threaded event loop (`asyncio`/`selectors`) | This is what Redis actually does, and it's the high-scale answer — but it infects every layer with `async`, and the assignment says threading. At tens of clients, threads are simpler and equivalent. |
| Thread pool (bounded N workers) | Protects against thousands of connections exhausting memory; at this scale, added queueing complexity for no benefit. |
| Process pool | Sidesteps the GIL for CPU parallelism, but then the store isn't shared memory anymore — you'd need IPC. Non-starter. |

Thread-per-client is the simplest model that is *correct*, and the GIL
(see 1.5) doesn't hurt because client threads are I/O-bound: while thread
A waits for its client to type, threads B–J run freely.

**Details that make it robust:**

- **`conn.makefile("r")`** wraps the socket in a buffered file object, so
  the per-client loop is literally `for line in stream:` — the file
  object handles TCP's "bytes arrive in arbitrary chunks" problem
  (a command could arrive in two packets, or three commands in one) and
  hands us whole lines. Hand-rolling that buffering is a classic source
  of subtle bugs; the stdlib already solved it.
- **Error containment at the dispatch boundary.** `dispatch()` wraps
  handlers in `try/except Exception` and converts any failure into an
  `ERROR ...` response line. Rationale: a server must never let one bad
  request kill a connection, let alone the process. The blanket except is
  intentional *at this boundary only* — it's the protocol edge, where
  "anything wrong" has a well-defined answer (tell the client).
- **`accept()` with a 0.5 s timeout** rather than blocking forever, so the
  accept loop wakes periodically to check the stop flag — otherwise
  `stop()` couldn't interrupt a server waiting for its first client.
- **`SO_REUSEADDR`** so a restarted server can rebind immediately instead
  of hitting "address already in use" while the old socket lingers in
  TIME_WAIT.
- **Daemon threads** for clients/sweeper: they die with the process, so
  Ctrl-C doesn't hang waiting for connected clients to leave.
- **Optional collaborators via `typing.Protocol`.** The server declares
  the *shape* it needs (`SupportsPersistence`, `SupportsAdaptive`) rather
  than importing concrete classes for its type hints — persistence and
  adaptive are `Optional`, and the server degrades gracefully (BGSAVE →
  `ERROR persistence not configured`; STATS → `hit_rate=n/a`) when run
  bare. This is dependency injection: `main()` does the wiring, which is
  also exactly what makes the pieces testable in isolation.

**Startup wiring in `main()`** (order matters):

```python
persistence = PersistenceManager(...)
store = VeloxStore(..., on_write=persistence.log)  # 1. hook first
persistence.replay(store)                          # 2. restore state (log=False internally)
adaptive = AdaptiveTracker(store); adaptive.start()# 3. begin observing
server = VeloxServer(store, persistence=..., adaptive=...)
server.start()                                     # 4. open the doors
```

Replay happens *before* the socket opens — clients can never observe a
half-restored store.

### 4.6 Persistence (`persistence.py`)

RAM forgets; two complementary mechanisms remember. This dual design
(log + snapshot) mirrors Redis (AOF + RDB) and, more broadly, write-ahead
logging + checkpointing in classical databases.

**Mechanism 1: the append-only file (AOF).**

*Idea:* don't save the data — save the **commands**. Every mutation
(`SET`, `DEL`, `FLUSH`, TTL changes) is appended, as a line of text in
the same format as the wire protocol, to `velox.aof`. To recover, replay
the file from the top: the store is deterministic, so the same commands
in the same order rebuild the same state.

*Durability decision:* the append does `write` → `flush` → **`os.fsync`**
before returning — and since it's called (via the store's `on_write`
hook) before the client's `OK` is sent, an acknowledged write is on disk,
period. The alternatives form a spectrum (Redis exposes all three):
fsync always (Velox's choice — safest, slowest), fsync every second
(lose ≤1 s on crash), never fsync (OS decides — fastest, riskiest).
Velox picks the safe end deliberately and *measures* the cost instead of
hand-waving it: the benchmark shows SETs at ~26.5k ops/s vs GETs at
~45.9k — the fsync is visibly, honestly, the price of durability.

*The subtlest correctness decision in the project — `EXPIREAT`:* when a
client sends `EXPIRE key 30`, the store does **not** log `EXPIRE key 30`.
It logs `EXPIREAT key <absolute-unix-timestamp>`. Why: suppose the log
recorded "30 seconds" at 10:00:00 and the server crashed at 10:00:29 —
replaying at 10:05 would give the key 30 *fresh* seconds, resurrecting
data that should have died at 10:00:30. Logging the absolute deadline
preserves the original promise: on replay, a deadline already past means
the key is deleted, not restored; a future deadline is re-registered with
exactly the remaining time. (This is a general WAL principle: **log
absolute effects, not relative operations**, whenever "relative" is
relative to a clock that keeps moving.)

*Concurrency:* many client threads write; a dedicated `_aof_lock`
serializes appends so lines never interleave mid-line.

*Replay details:* runs with `log=False` so restoring doesn't re-append
what it's reading (which would double the file on every restart);
malformed/unknown lines are skipped rather than fatal — a corrupted tail
(e.g. a crash mid-append) shouldn't brick the whole restore.

*Known limitation:* the AOF grows forever — a key SET 1,000 times costs
1,000 lines, though only the last matters. Redis solves this with AOF
rewrite (compaction); Velox lists it as future work.

**Mechanism 2: JSON snapshots (`BGSAVE` / `BGRESTORE`).**

*Idea:* periodically write the *entire current state* to one JSON file —
`{"data": {...}, "expirations": {...}}` (expirations as absolute
timestamps, same reasoning as EXPIREAT).

*The "BG" design problem:* a snapshot should not freeze the server while
it writes, but a snapshot written while the data changes under it is
inconsistent (half old state, half new). Velox splits the two halves:

1. **Capture synchronously** — `store.dump()` copies both dicts *under
   the store lock*: a true point-in-time image. This is fast (an
   in-memory dict copy).
2. **Write asynchronously** — a background thread serializes that
   already-frozen copy to disk. The slow part (disk I/O) happens off the
   client's thread; `BGSAVE` returns `OK` immediately.

(Real Redis achieves the same two properties by `fork()`ing and letting
the OS's copy-on-write share pages; a Python thread + explicit copy is
the portable, simple equivalent at this scale.)

*Crash safety — atomic rename:* the writer writes to
`velox.snapshot.json.tmp`, then `os.replace()`s it over the real name.
Rename is atomic at the filesystem level, so at every instant the real
path holds either the complete old snapshot or the complete new one —
never a torn half-file. Writing the target file directly would mean a
crash mid-write destroys your *previous good* snapshot too. This
tmp-then-rename dance is the standard idiom every durable system uses.

*Why `BGRESTORE` is synchronous:* the caller's next command should see
restored data; an async restore would make "BGRESTORE then GET" racy.

**Why have both mechanisms?** They trade off along opposite axes: the AOF
is *fine-grained* (loses nothing, but grows unboundedly and replays
linearly), snapshots are *coarse* (fixed size, instant load, but stale by
whatever happened since the last save). Production Redis restores from
snapshot then replays only the AOF tail; Velox keeps them independent for
clarity but the same composition is possible.

### 4.7 The adaptive switcher (`adaptive.py`)

**Goal:** notice when the current eviction policy is serving the workload
badly, and tell the operator.

**The sliding window.** Every GET outcome is appended, as a boolean, to a
`collections.deque(maxlen=1000)`. A bounded deque automatically discards
its oldest element when full — the stdlib gives the "last 1000
operations" semantics in one constructor argument, O(1) per append. The
window means hit rate reflects *recent* behavior: a cache that was great
an hour ago and is terrible now shows terrible, promptly. (Alternative
considered: time-based windows — "last 5 minutes" — but a count-based
window is simpler and behaves sanely at both high and low traffic.)

**Only GETs count.** A SET is not a cache lookup — hit rate is a property
of reads. The hit/miss classification happens in the server's GET handler
(which knows whether the store returned a value), keeping the tracker a
pure observer with no store-internals knowledge.

**The evaluation rule.** A background thread wakes every 30 s and
computes the window's hit rate:

- below 40% → the "low streak" counter increments;
- at/above 40% → the streak resets to zero;
- streak reaches **2 consecutive windows** → log a recommendation, and
  reset the streak (so a persistently bad cache produces a reminder every
  minute, not a log-spamming alert every 30 s).

Why *two* windows: one bad window can be noise — a deploy, a cold start,
a batch job stampeding the cache. Two consecutive bad windows (a full
minute) is a trend. This is deliberate **hysteresis** — the same reason
thermostats don't flip the furnace on every 0.1° wobble.

**The most important decision: recommend, don't act.** The tracker logs
`... consider 'POLICY SET lfu'` — it never switches the policy itself.
Reasons: (1) a policy switch changes *which keys survive*; an automatic
switch during an anomaly could evict exactly the wrong data at the worst
time. (2) Low hit rate often isn't the policy's fault — a too-small
cache, or a genuinely random access pattern, has a low hit rate under
*every* policy, and auto-switching would just thrash through all three
forever. A human can diagnose that; a threshold can't. (3) Operational
predictability: systems that reconfigure themselves are hard to reason
about at 3 a.m. The recommendation target is simply the next policy in a
fixed rotation (lru → lfu → ttl → lru) — an honest heuristic ("try the
next thing") rather than fake intelligence.

**Testability decision:** the 30 s cadence lives in the background thread
(`_monitor_loop`), but the evaluation logic is a public method
(`evaluate_window()`) callable directly. Tests call it three times in a
row with a 10-element window and verify the streak logic in
milliseconds — no clock mocking, no sleeping. Separating *what happens*
from *when it happens* is the general trick for testing time-based
behavior.

### 4.8 The client (`client.py`)

Two layers, for two audiences:

- **`VeloxClient`** — a reusable class: `connect()`, `execute(line) →
  response`, `close()`, plus context-manager support
  (`with VeloxClient(...) as c:`). Because the protocol guarantees
  one-line-in/one-line-out (4.4), `execute` is trivially: send the line,
  `readline()` the answer. `bench.py` imports and reuses this class —
  the protocol's client-side logic exists in exactly one place.
- **`repl()`** — the human loop: print `velox>`, read stdin, `execute`,
  print. `exit`/`quit`/Ctrl-D/Ctrl-C leave cleanly; empty lines are
  skipped locally; a dead server produces a message and exit code 1, not
  a traceback.

Notable behavior: the client does **no local validation** of commands —
it happily sends `BADCMD` and prints the server's `ERROR unknown command`.
Deliberate: the server is the single source of truth for what's valid, so
the client never drifts out of sync with the command set (add a server
command and the client supports it instantly).

### 4.9 Benchmarking (`bench.py`)

**Workload:** 10,000 SETs (unique keys `bench:key:0..9999`), then 10,000
GETs of those same keys, split across **10 threads, each with its own TCP
connection** — connection setup happens once per thread, outside the
timed loop, so the numbers measure operations, not handshakes. Each
thread gets a contiguous slice of the key range; since SET and GET phases
slice identically, every GET targets a key that exists → misses would
indicate a bug (and error responses are counted and reported on stderr
rather than silently polluting the timings).

**What's measured, and why those metrics:**

- *Throughput* (ops ÷ wall-clock of the whole phase) — the system-level
  number: how much work per second with 10 concurrent clients.
- *Latency percentiles* per operation, timed around each `execute()` with
  `time.perf_counter()` (the high-resolution monotonic clock — never
  `time.time()`, which can step backwards on clock adjustment):
  - **P50** (median) — the typical experience;
  - **P95 / P99** — the tail. Averages hide tails: a benchmark can
    average 0.3 ms while 1% of requests take 50 ms, and in real systems
    (where one page load fans out to many cache calls) the tail is what
    users feel. Reporting P50/P95/P99 and *not* the mean is standard
    practice for exactly this reason.

Percentiles use the nearest-rank method on the sorted latency list —
simple and defensible at n=10,000.

**Representative results** (Apple Silicon Mac, fsync-per-write enabled):
SET ~26.5k ops/s (P50 0.37 ms, P99 0.69 ms); GET ~45.9k ops/s (P50
0.19 ms, P99 0.60 ms). The SET/GET gap *is* the fsync — a measured
durability bill (see 4.6). Run the server with `--max-keys 20000` so
capacity eviction doesn't delete benchmark keys mid-run.

### 4.10 Testing strategy (`tests.py`)

36 tests in 8 suites, ~1.6 s total, stdlib `unittest`. The strategy
follows the architecture — because modules are independent, most tests
need no server:

| Suite | Exercises | Sockets? |
|---|---|---|
| `TestStoreBasics` | GET/SET/DEL/EXISTS/KEYS/FLUSH, types | no |
| `TestTTLExpiry` | lazy + active expiry, PERSIST, TTL codes | no |
| `TestEviction` | victim choice under lru/lfu/ttl, runtime switch | no |
| `TestProtocol` | parsing, typing rules, response formats | no |
| `TestDispatcher` | command semantics via `dispatch()` strings | no |
| `TestPersistence` | AOF replay, EXPIREAT semantics, snapshot round-trip | no |
| `TestAdaptiveTracker` | window math, two-window rule, streak reset | no |
| `TestServerIntegration` | one real TCP round-trip + background sweep | yes |

Principles applied:

- **Fast tests are tests that run.** TTL tests use 0.1 s expiries;
  adaptive tests call `evaluate_window()` directly instead of waiting 30
  real seconds, with a 10-element window instead of 1000 (both are
  constructor parameters *because* the tests needed them to be — test
  pressure improving the design).
- **No flaky ports:** the integration test binds port 0, letting the OS
  assign a free ephemeral port — tests can't collide with a running
  server or each other.
- **No leftover files:** persistence tests write into a
  `tempfile.TemporaryDirectory` cleaned up in `tearDown`.
- **Behavioral assertions, not implementation ones:** e.g. the active
  expiry test asserts the *store no longer contains the key* after the
  sweep interval, without the client ever GETting it — proving the sweep
  thread did it, not lazy expiry.

---

<a name="part-5"></a>
## Part 5 — Design decisions, alternatives, trade-offs (summary table)

| # | Decision | Alternatives | Why this one |
|---|---|---|---|
| 1 | One coarse `RLock` around the whole store | Per-key locks; sharded locks; lock-free | Correctness is trivially auditable; contention is negligible because critical sections are sub-microsecond dict ops and the GIL already serializes bytecode. Fine-grained locking is where deadlocks are born; earn it only when profiling demands it. |
| 2 | Thread-per-client | `asyncio` event loop; thread pool; processes | Simplest correct model at 10s of clients; I/O-bound threads sidestep GIL pain; assignment specifies threading. Event loop is the right answer at 10k connections — noted, not needed. |
| 3 | Capacity in `max_keys`, not bytes | `sys.getsizeof` accounting | Python object sizes are unmeasurable-in-practice (references, interning, allocator). An honest simple limit beats a precise-looking wrong one. |
| 4 | Lazy **and** active TTL expiry | Either alone | Lazy alone leaks untouched keys; active alone has a visibility window. Each covers the other. Same as Redis. |
| 5 | Active sweep = full scan every 100 ms | Min-heap of deadlines; sampling | O(n) at 10k keys is microseconds; heap needs stale-entry invalidation when TTLs are overwritten. Complexity not yet earned. |
| 6 | Eviction policies as Strategy classes, store narrates events to them | Policy logic inlined in store; policies observing store | Swappable at runtime, each testable in isolation, store stays policy-agnostic. |
| 7 | LFU/TTL victim selection O(n) | O(1) frequency buckets / heap | Runs only on over-capacity inserts; `min()` over 10k keys ≈ µs. The O(1) LFU is a research paper's worth of code. |
| 8 | Policy switch starts cold (re-seed inserts only) | Feed all 3 policies continuously | 3× hot-path bookkeeping forever vs. brief convergence after a rare event. |
| 9 | Text protocol, one line each way | Binary/RESP framing | Debuggable with `nc`, ~20-line parser, AOF shares the format. Cost: no commas/spaces in values — documented. |
| 10 | Uniform single-line responses; booleans as `VALUE 1/0` | Per-command response shapes | Client stays "send line, read line" with zero per-command knowledge. |
| 11 | Dispatcher separate from socket layer | Handle commands inline in the client thread loop | Command semantics testable without networking; the two halves change for different reasons. |
| 12 | Blanket `except Exception` at dispatch boundary | Let exceptions propagate | A server must convert bad input to `ERROR`, never die. Blanket catches are wrong *except* at protocol boundaries — this is one. |
| 13 | fsync on every AOF append | fsync each second; never | Acknowledged = durable, and the cost is honestly measured in the benchmark (SET ~26.5k vs GET ~45.9k ops/s). |
| 14 | Log `EXPIREAT <abs-timestamp>`, not `EXPIRE <seconds>` | Log the command verbatim | Replaying a relative TTL later would resurrect/extend dead keys. Log absolute effects, not clock-relative operations. |
| 15 | AOF hook called outside the store lock | Inside the lock | Never hold a hot lock across disk I/O or foreign code. Trade-off: theoretical log-order skew under concurrency — documented. |
| 16 | BGSAVE: capture under lock, write in background thread | Fully sync; fully async; `fork()` CoW like Redis | Point-in-time consistency *and* a non-blocking client, portably. |
| 17 | Snapshot via tmp file + atomic `os.replace` | Write target file directly | A crash mid-write must not destroy the previous good snapshot. |
| 18 | Adaptive: recommend, never auto-switch | Auto-switch on threshold | Wrong-cause switches (small cache, random workload) would thrash; policy changes alter survivor sets; operators want predictability. |
| 19 | Two consecutive low windows before recommending | React to one window | Hysteresis: one window is noise, two is a trend; streak reset prevents log spam. |
| 20 | Hit-rate window = bounded `deque(maxlen=1000)` | Time-based window; counters | Exact "last N ops" semantics in one stdlib argument, O(1) appends. |
| 21 | Client does no local validation | Client-side command table | Server is the single source of truth; client can't drift out of sync. |
| 22 | Bench: per-thread connections opened outside timed region; P50/95/99 not mean; `perf_counter` | Naive timing with means | Measure ops not handshakes; tails are what users feel; monotonic clock. |
| 23 | Intervals/thresholds as constructor params (sweep, window, cadence) | Hardcoded constants | Tests run in milliseconds; requirements become defaults, not magic numbers. |

---

<a name="part-6"></a>
## Part 6 — Known limitations, and how real Redis differs

Honest gaps in Velox (most are conscious scope cuts, several are listed
as future work in the README):

1. **Protocol can't carry commas/spaces/newlines in values** — needs
   quoting or binary framing.
2. **AOF grows forever** — no rewrite/compaction; restart time grows with
   history, not with data size.
3. **`KEYS` returns everything** — O(n) response; fine at 10k keys,
   a famous production foot-gun in real Redis (which offers `SCAN`).
4. **LFU counters never decay** — anciently-hot keys become unevictable.
5. **No authentication, no TLS** — anyone who can reach the port owns the
   data. Bind to 127.0.0.1 (the default) anywhere that matters.
6. **AOF ordering skew** possible under concurrent writes to the same key
   (see decision #15).
7. **Single node** — no replication, no clustering, no failover.

How the real thing differs, for perspective:

| Aspect | Velox | Redis |
|---|---|---|
| Language | Python | C |
| Concurrency | thread per client | single-threaded event loop (+ I/O threads) |
| Protocol | ad-hoc text lines | RESP (length-prefixed, binary-safe) |
| Memory limit | key count | bytes, with several `maxmemory-policy` variants (incl. approximated LRU/LFU via sampling) |
| Active expiry | full scan @100 ms | randomized sampling, adaptive effort |
| AOF | always-fsync | configurable (`always`/`everysec`/`no`) + background rewrite |
| Snapshot | thread + dict copy | `fork()` + OS copy-on-write |
| Throughput | ~30–45k ops/s here | ~100k–1M+ ops/s |
| Data types | str, int, list | strings, lists, hashes, sets, sorted sets, streams, bitmaps, HLL, ... |

The instructive part is that *every row's difference is explainable*:
each Redis choice is what Velox's choice becomes after 100× scale
pressure and 15 years of production hardening.

---

<a name="glossary"></a>
## Glossary

- **AOF (append-only file)** — a log of every write command, replayed on
  startup to rebuild state. Velox: `velox.aof`.
- **Atomic rename** — `os.replace(tmp, real)`; the filesystem guarantees
  readers see the old file or the new file, never a partial one.
- **Cache hit / miss / hit rate** — lookup found / didn't find a key;
  fraction of hits over a window.
- **Daemon thread** — a thread that doesn't block process exit.
- **Durability** — acknowledged writes survive crashes; requires `fsync`.
- **Eviction** — deleting a key to make room when at capacity (distinct
  from *expiry*, which is TTL-driven).
- **fsync** — the syscall that forces buffered file data onto the
  physical disk.
- **GIL** — CPython's Global Interpreter Lock; one thread runs Python
  bytecode at a time. Blocks parallelism, not I/O concurrency.
- **Hysteresis** — requiring a condition to persist before reacting, to
  avoid flapping on noise.
- **Lazy vs. active expiry** — delete-on-access vs. delete-by-background-
  sweep; Velox does both.
- **LRU / LFU** — evict least-*recently* / least-*frequently* used.
- **Mutex / lock / RLock** — mutual exclusion primitive; the re-entrant
  variant may be re-acquired by its holding thread.
- **P50/P95/P99** — latency percentiles: the value that 50/95/99% of
  requests beat. Tails matter more than means.
- **Race condition** — a bug that occurs only under particular thread
  interleavings.
- **REPL** — read-eval-print loop; an interactive prompt.
- **RESP** — Redis's real wire protocol (Velox uses simpler text lines).
- **Snapshot** — a full point-in-time copy of state; coarse-grained
  persistence complementing the AOF.
- **Strategy pattern** — interchangeable algorithm objects behind one
  interface; how eviction policies plug into the store.
- **TTL** — time-to-live; a key's expiry timer. `TTL` codes: `-1` = no
  TTL, `-2` = no such key (Redis convention).
- **WAL (write-ahead log)** — the general database technique the AOF
  embodies: record the change durably before acknowledging it.
