// SPDX-License-Identifier: MIT
//
// Worker threads that drain the ring in batches and hand each batch to the sink.
//
// This is the consumer half of the "multicore server plus a queue, land it in a
// store" shape. Three decisions carry most of the behaviour:
//
//  * Bulk drain. A worker takes up to batch_size samples per pass, so one sink
//    call covers hundreds of records. Per-record sink calls are what make this
//    kind of service fall over.
//
//  * Adaptive backoff. An empty ring is the common case at low load. Spinning
//    on it burns a core per worker; sleeping immediately adds latency under
//    load. So: a short spin, then yield, then a capped exponential sleep,
//    reset the moment work appears.
//
//  * Drain on shutdown. stop() flips the flag and then lets each worker empty
//    the ring before joining, so a clean shutdown does not discard whatever was
//    already parsed and queued.

#ifndef SIGNALRELAY_WORKER_POOL_HPP
#define SIGNALRELAY_WORKER_POOL_HPP

#include <atomic>
#include <cstddef>
#include <thread>
#include <vector>

#include "signalrelay/metrics.hpp"
#include "signalrelay/mpmc_ring.hpp"
#include "signalrelay/protocol.hpp"
#include "signalrelay/sink.hpp"

namespace signalrelay {

struct WorkerPoolConfig {
    int threads = 2;
    std::size_t batch_size = 512;
    int spin_iterations = 64;
    int max_idle_sleep_us = 2000;
    int flush_interval_ms = 250;
};

class WorkerPool {
public:
    WorkerPool(WorkerPoolConfig cfg, MpmcRing<Sample>& ring, Sink& sink, Metrics& metrics);
    ~WorkerPool();

    WorkerPool(const WorkerPool&) = delete;
    WorkerPool& operator=(const WorkerPool&) = delete;

    void start();

    // Signals the workers, lets them drain whatever is still queued, joins them
    // and flushes the sink once.
    void stop();

    bool running() const noexcept { return running_.load(std::memory_order_acquire); }

private:
    void worker_main(int id);
    std::size_t drain_once(std::vector<Sample>& buf);

    WorkerPoolConfig cfg_;
    MpmcRing<Sample>& ring_;
    Sink& sink_;
    Metrics& metrics_;

    std::atomic<bool> running_{false};
    std::atomic<bool> draining_{false};
    std::vector<std::thread> threads_;
};

}  // namespace signalrelay

#endif  // SIGNALRELAY_WORKER_POOL_HPP
