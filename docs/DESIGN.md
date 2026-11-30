# Design notes

## Thread model

| Threads | Role |
|---|---|
| `--loops N` | Each runs one independent `epoll` loop: accepts connections, reads sockets, parses, pushes to the ring. Never touches a sink. |
| `--workers M` | Each drains the ring in batches and calls `Sink::write`. Never touches a socket. |
| 1 (optional) | Prometheus scrape endpoint, blocking accept, one response per connection. |
| main | Signal handling, periodic stats, orderly shutdown. |

Producers and consumers share exactly one structure: the ring. That is the whole
synchronisation surface.

## Why SO_REUSEPORT instead of one listener

Several loops accepting from one listening socket wake all of them per
connection — a thundering herd, and the accept queue becomes the contention
point. With `SO_REUSEPORT` each loop has its own listening socket on the same
port and the kernel hashes incoming connections across them. Accepts scale with
cores and no loop ever contends with another.

## Shutdown ordering

Shutdown has to stop producing before it stops consuming, or queued samples are
lost:

1. `SIGINT`/`SIGTERM` sets a flag and writes to each loop's `eventfd` — the only
   async-signal-safe work in the handler.
2. Each loop returns from `epoll_wait`, leaves `run()`, and is joined. No new
   samples can enter the ring.
3. `WorkerPool::stop()` sets `draining_`; workers keep draining until the ring
   reports empty twice, then exit.
4. The sink is flushed once more.

`shutdown_drains_queued_samples_into_the_sink` covers this: 700 samples are
pushed with no worker running, and all 700 must reach the sink.

## Backpressure

There are three honest options when the sink is slower than the wire: block the
reader, buffer without bound, or drop and say so. This drops and says so.

Blocking the reader pushes the queue into the kernel's socket buffers and then
into the sender's, which turns one slow store into a stalled collection network.
Buffering without bound ends in an OOM kill, which loses everything rather than
the oldest 0.5%. Dropping with a counter leaves an operator with a number they
can alert on.

`samples_dropped_total` and ring occupancy are the two signals: occupancy
climbing towards capacity is the warning, drops are the symptom.

## Sizing

- **Ring capacity** — must absorb a burst for as long as the sink's worst-case
  latency. At 4M samples/s a 1M-entry ring covers roughly 250ms of stall.
- **Batch size** — larger batches amortise the sink better but raise worst-case
  staleness, bounded by `flush_interval_ms`. 512–1024 is the useful range.
- **Workers** — one or two is enough for a CPU-bound sink; an I/O-bound sink
  wants enough workers to keep its connection pool busy.

## Measurements

On 2 vCPUs, loopback, the load generator sharing the same cores:

| Configuration | Result |
|---|---|
| 1 loop, 1 worker, 64Ki ring, counting sink | 4.73M samples/s, 0.55% dropped (ring undersized on purpose) |
| 1 loop, 2 workers, 1Mi ring, counting sink | 3.91M samples/s, zero drops |
| 1 loop, 1 worker, 64Ki ring, NDJSON sink | 1.06M samples/s, drops counted |

The first two rows are the point: the same code either drops a counted fraction
or drops nothing depending on ring size, and in neither case does it stall the
reader or fall over. The third shows a sink becoming the constraint, which is
what the drop counter is for.

## What a TSan clean run does and does not prove

`-fsanitize=thread` across all 33 tests reports no races, which covers the
memory ordering on the ring's sequence stores and the metrics counters along the
paths the tests exercise. It is not a proof: TSan observes the interleavings it
happens to see. The ring's correctness argument rests on Vyukov's algorithm; the
TSan run is evidence that the implementation of it is faithful.
