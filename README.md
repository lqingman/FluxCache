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

