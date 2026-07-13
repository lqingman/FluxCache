# FluxCache

FluxCache is a C++20 concurrent in-memory key-value server built to make synchronization and overload trade-offs measurable. Its production store uses 64 independently locked shards, while global-mutex and shared-mutex implementations provide honest comparison baselines.

## Features

- Boost.Asio asynchronous TCP networking and ordered pipelined responses
- RESP2-inspired array-of-bulk-strings request format
- Fixed worker pool with a bounded queue and `BUSY` overload responses
- Global mutex, shared mutex, and sharded storage engines
- Versioned TTL expiration and sampled approximate LRU eviction
- Checksummed, ordered WAL and fuzzy snapshots
- GoogleTest, Google Benchmark, sanitizers, Docker, and a TCP load generator

The memory budget is partitioned equally across shards. This avoids cross-shard eviction coordination, but a skewed workload can cause early eviction before the process-wide budget is fully used. LRU is sampled and approximate. Operational counters are momentarily inconsistent under concurrent mutation.

## Project status

FluxCache is currently an initial, working implementation rather than a finished production cache. The server, storage engines, protocol, TTL expiration, eviction, WAL recovery, snapshots, tests, benchmarks, Docker image, and CI configuration are all present and build successfully. The current test suite covers store semantics, concurrent access, queue behavior, protocol parsing, TTL behavior, and basic WAL recovery.

The first version deliberately establishes the complete architecture before hardening every failure mode. In particular, it should not yet be treated as a cache for critical production data: WAL lifecycle management, snapshot crash guarantees, graceful shutdown, sanitizer validation, and end-to-end network testing still need further work.

## Roadmap

### v0.1 — Initial implementation (current)

- [x] C++20 and CMake project structure
- [x] Global mutex, shared mutex, and sharded storage engines
- [x] Per-shard memory budgets and sampled approximate LRU eviction
- [x] Versioned TTL events with lazy stale-record removal
- [x] RESP2-inspired `PING`, `GET`, `SET`, `DEL`, `EXPIRE`, `TTL`, and `STATS`
- [x] Boost.Asio TCP server with pipelined response ordering
- [x] Fixed worker pool, bounded queue, and `BUSY` overload responses
- [x] Checksummed ordered WAL with `every-second` and `always` durability modes
- [x] Fuzzy snapshots and basic snapshot-plus-WAL recovery
- [x] Unit and concurrency tests, a microbenchmark target, and a TCP load generator
- [x] Docker and GitHub Actions setup

### v0.2 — Persistence hardening

- [ ] Rotate or compact the active WAL after a snapshot while retaining every record newer than the snapshot boundary
- [ ] Give snapshots a portable, explicitly encoded format with versioning, length validation, and checksums
- [ ] Publish snapshots with temporary-file `fsync`, atomic rename, and parent-directory `fsync` on supported POSIX systems
- [ ] Test torn WAL tails, mid-log corruption, interrupted snapshot publication, expired recovered values, and repeated replay
- [ ] Define and test failure behavior for WAL writes, flushes, `fsync`, and snapshot errors
- [ ] Add a crash/restart test matrix for both durability modes

### v0.3 — Networking and lifecycle hardening

- [ ] Implement a real five-second graceful-drain window before cancelling remaining work
- [ ] Ensure accepted work, pending ordered responses, durability flushes, and background threads stop in a documented order
- [ ] Add end-to-end TCP tests for fragmented frames, pipelining, malformed requests, partial disconnects, overload, and restart recovery
- [ ] Stress the per-connection pending-response bound with deliberately slow and out-of-order commands
- [ ] Make signal-driven shutdown use an async-signal-safe notification path
- [ ] Verify idempotent shutdown with idle clients, a full queue, and in-flight mutations

### v0.4 — Benchmarking and validation

- [ ] Run AddressSanitizer, UndefinedBehaviorSanitizer, and ThreadSanitizer locally and keep them passing in CI
- [ ] Complete apples-to-apples benchmarks for global mutex, shared mutex, and 16/64/256-shard stores
- [ ] Cover 90/10, 50/50, and 10/90 GET/SET workloads with uniform and hot-key distributions
- [ ] Measure scaling across thread counts and document the write-heavy plateau introduced by ordered WAL commits
- [ ] Extend the TCP load generator with pipeline depth and hot-key controls
- [ ] Publish reproducible results with compiler, hardware, workload, latency percentiles, errors, and `BUSY` counts

### v1.0 — Production-grade project milestone

- [ ] Pass all unit, integration, recovery, overload, shutdown, and sanitizer suites deterministically
- [ ] Keep queue and connection memory bounded during sustained overload
- [ ] Demonstrate restart recovery across the documented crash matrix
- [ ] Document exact protocol, persistence, expiry, eviction, and shutdown guarantees
- [ ] Publish final benchmark results without claiming Redis compatibility or distributed durability

The roadmap intentionally avoids exact global LRU, cross-shard memory rebalancing, MVCC snapshots, per-shard WAL streams, generic command frameworks, and other complexity that is not required by FluxCache's concurrency goals.

## Build

Requirements: CMake 3.20+, a C++20 compiler, Boost.System, and optionally GoogleTest and Google Benchmark.

```sh
cmake -S . -B build -DFLUXCACHE_BUILD_TESTS=ON
cmake --build build -j
ctest --test-dir build --output-on-failure
```

Run the server:

```sh
./build/fluxcached --port 6380 --workers 4 --shards 64 \
  --memory-limit 67108864 --durability every-second
```

Send a request using `nc`:

```text
*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n
*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n
```

Only top-level arrays containing non-null bulk strings are accepted. Supported commands are `PING`, `GET`, `SET [EX|PX]`, `DEL`, `EXPIRE`, `TTL`, and `STATS`. FluxCache does not claim Redis compatibility.

## Durability

The WAL stores normalized `UPSERT` and `DELETE` operations in a fixed big-endian envelope with CRC32. `always` flushes and calls `fsync` before acknowledgement; `every-second` acknowledges after enqueue/write and can lose recent acknowledged writes after a crash. Snapshots copy shards independently and replay WAL records after their boundary, deliberately avoiding MVCC.

## Benchmarks

```sh
cmake -S . -B build-bench -DFLUXCACHE_BUILD_TESTS=OFF -DFLUXCACHE_BUILD_BENCHMARKS=ON
cmake --build build-bench -j
./build-bench/fluxcache_bench
./build/fluxcache-load --connections 8 --duration 10 --get-ratio 90 --keyspace 10000
```

Report compiler, hardware, shard count, thread count, workload ratio, and key distribution with results. The load generator is intentionally small and does not correct for coordinated omission.

## Current guarantees and boundaries

FluxCache is single-node software. It does not implement TLS, authentication, clustering, replication, transactions, scripting, pub/sub, or RESP3. Persistence protects restart state; it is not distributed consensus.
