# signalrelay

A multithreaded TCP/UDP telemetry ingest gateway in C++20.

Network elements — base stations, probes, OSS collectors — emit counters
continuously. `signalrelay` terminates those connections, parses the records,
and lands them in a store, while staying predictable when the downstream store
is slower than the wire.

```
  sockets (epoll, edge-triggered)  ->  bounded lock-free MPMC ring  ->  worker pool  ->  sink
          producers                            hand-off                  consumers
```

**Measured:** 3.9M samples/s sustained with zero drops on 2 vCPUs, with the load
generator competing for the same two cores. Verified race-free under
ThreadSanitizer (33/33 tests).

## Why it is built this way

**Bounded queue, not unbounded.** An unbounded queue between the sockets and the
store converts a throughput problem into an out-of-memory problem. The ring is
fixed size; when it fills, `push` fails, the drop is counted, and
`signalrelay_samples_dropped_total` rises. Backpressure becomes a number on a
dashboard instead of an OOM kill at 4am.

**Lock-free hand-off.** The ring is Vyukov's bounded MPMC queue: each cell
carries a sequence number encoding whose turn it is, producers and consumers
claim slots with a CAS, and publication is a release store. No mutex sits
between a socket read and a worker, so a slow sink cannot stall socket reads.
The two contended counters are padded onto separate cache lines — sharing one
line costs roughly half the throughput at 2 producers + 2 consumers.

**Edge-triggered epoll, drained properly.** `EPOLLET` reports a readiness
transition once, so every handler loops until `EAGAIN` — including `accept()`.
Missing that is the most common epoll bug and shows up as connections that
silently stall.

**Batch everything downstream.** The sink interface takes a whole batch, never a
single sample. A PostgreSQL `COPY`, a Kafka produce and an `fsync` all amortise
across a batch and all collapse if called per record.

**Stream parsing, because TCP has no record boundaries.** A record can arrive
split across two reads and two records can arrive in one read. `StreamParser`
carries the remainder and only emits complete records. A peer that never
terminates a record loses its connection rather than growing the carry buffer
forever.

## Build

Linux, a C++20 compiler and CMake 3.16+. No external dependencies.

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
```

Under sanitizers:

```bash
cmake -S . -B build-tsan -DSIGNALRELAY_SANITIZE=thread -DCMAKE_BUILD_TYPE=Debug
cmake --build build-tsan -j && ./build-tsan/signalrelay_tests
```

## Run

```bash
./build/signalrelay --tcp-port 9501 --udp-port 9502 \
                    --loops 2 --workers 2 --ring 1048576 --batch 1024 \
                    --sink ndjson:/var/log/telemetry.ndjson:512 \
                    --metrics-port 9090
```

Offer it load:

```bash
./build/loadgen --port 9501 --threads 2 --conns 4 --batch 256 --seconds 30
./build/loadgen --port 9502 --udp --threads 2 --seconds 30
```

`--loops N` runs N independent epoll loops on N threads sharing the listen port
via `SO_REUSEPORT`, so the kernel spreads new connections across them instead of
waking every loop for each one.

## Wire protocol

Line protocol, over TCP or UDP:

```
<element-id> <counter> <value> <epoch-ms>
gnb-00421 prb_util_dl 0.8734 1764590400000
```

Length-prefixed batches, over TCP (`--framing prefixed`): a 4-byte big-endian
length followed by that many bytes of line protocol, for senders that want to
amortise syscalls over hundreds of counters.

Blank lines and `#` comments are skipped without counting as errors. Malformed
records are counted and skipped; one bad record from a probe does not cost the
good records behind it.

## Sinks

`--sink counting` (benchmark, measures the ingest path with no I/O),
`--sink stdout`, `--sink ndjson:<path>[:<MiB>]` (newline-delimited JSON with
size-based rotation).

Adapters needing a client library — PostgreSQL `COPY`, Kafka — implement the
same `Sink` interface; the contract is in [docs/SINKS.md](docs/SINKS.md).

## Observability

`--metrics-port N` serves Prometheus text exposition on `/metrics`: connections
accepted/closed/rejected, bytes per transport, samples parsed/written/dropped,
parse errors, batches flushed, sink errors. `--stats-interval N` logs the same
counters plus current ring occupancy and the parse rate.

The two to watch are `samples_dropped_total` (the ring filled: the sink is
behind) and ring occupancy (how close it is to filling).

## Tests

33 tests, no test framework dependency, run in a few seconds:

- **Ring** — FIFO order, full/empty reporting, wraparound across 1000 laps,
  bulk-drain limits, and the property that matters: with 2 producers and 2
  consumers over 40,000 items, every item is popped exactly once — nothing lost,
  nothing duplicated.
- **Protocol** — scientific notation, whitespace and CR tolerance, six distinct
  malformed shapes, overlong-field truncation without overflow, records split
  across reads, a byte-at-a-time feed, length-prefixed frames split mid-header,
  and an absurd frame length rejected.
- **Integration** — real ephemeral sockets and real clients: TCP and UDP ingest,
  a record straddling two `send()` calls, 16 concurrent connections, a malformed
  record that must not drop the connection, length-prefixed batches, shutdown
  draining the queue rather than discarding it, and a full ring reporting drops
  instead of blocking.

## Layout

```
include/signalrelay/   mpmc_ring.hpp  protocol.hpp  sink.hpp
                       event_loop.hpp worker_pool.hpp metrics.hpp
src/                   protocol.cpp  metrics.cpp  event_loop.cpp
                       worker_pool.cpp  sinks/sinks.cpp  main.cpp
bench/loadgen.cpp      offered-load generator
tests/                 33 tests + a ~70 line harness
docs/                  DESIGN.md  SINKS.md
```

## Status and limitations

Working and benchmarked; not production hardened. Known gaps, in the order they
matter:

- No TLS. Telemetry off-premises needs it.
- No authentication: any peer that can reach the port can inject counters.
- IPv4 only.
- The UDP socket is bound by one loop only. Fanning datagrams across loops needs
  `SO_REUSEPORT` on the datagram socket plus per-flow hashing, which is not worth
  it until the UDP path is actually the bottleneck.
- No on-disk spill when the ring fills; it drops and counts.
- Benchmark numbers are loopback on 2 vCPUs with the generator on the same
  cores. A real NIC and a real store will look different.

## Licence

MIT.
