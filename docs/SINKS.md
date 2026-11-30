# Writing a sink

A sink is where a drained batch lands. The interface is in
`include/signalrelay/sink.hpp`:

```cpp
class Sink {
 public:
  virtual std::size_t write(std::span<const Sample> batch) = 0;
  virtual void flush() {}
  virtual const char* name() const noexcept = 0;
};
```

## Contract

1. **`write` must be thread safe.** Every worker thread calls it concurrently.
   Either take a lock around the downstream handle or give each worker its own.
2. **Return the number of samples handed downstream.** A short count is recorded
   as a sink error; returning `batch.size()` on a failed write hides data loss.
3. **Never block indefinitely.** A sink that blocks forever stops its worker,
   the ring fills, and the gateway starts dropping. Use a timeout and return
   short instead.
4. **`flush` is called on the flush interval and once on shutdown.** It bounds
   worst-case staleness for a partially filled batch.
5. **Do not retain the span.** It points at a worker-owned buffer that is reused
   on the next pass. Copy anything you keep.

## PostgreSQL

Use `COPY ... FROM STDIN BINARY`, not row-at-a-time `INSERT`. One `COPY` per
batch, with `PQputCopyData` per sample and a single `PQputCopyEnd` to finish:

```
PQexec(conn, "COPY telemetry (element_id, counter, value, ts) FROM STDIN BINARY");
for (const auto& s : batch) PQputCopyData(conn, ...);
PQputCopyEnd(conn, nullptr);
```

Hold one connection per worker — `PGconn` is not thread safe. On
`CONNECTION_BAD`, reconnect with capped backoff and return short so the error is
counted. For time-series volume, partition by time and keep the index set small;
the write path, not the read path, is the constraint here.

## Kafka

With librdkafka, `rd_kafka_producev` per sample into the producer's internal
queue, then one `rd_kafka_poll(0)` per batch to serve delivery reports. Do not
call `rd_kafka_flush` per batch — that defeats the batching librdkafka already
does. Key on `element_id` so all counters for one element land in the same
partition and stay ordered. Treat a full producer queue
(`RD_KAFKA_RESP_ERR__QUEUE_FULL`) as a short return, not an error to retry
in-line.

## Testing a new sink

`CountingSink` in `sink.hpp` is the pattern for a dependency-free sink. The
tests in `tests/test_integration.cpp` construct a sink directly and drive it
through a real `WorkerPool`, so a new sink can be covered without a live server:
fill the ring, `pool.start()`, `pool.stop()`, assert on what the sink received.
