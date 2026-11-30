// SPDX-License-Identifier: MIT
#include "signalrelay/worker_pool.hpp"

#include <algorithm>
#include <chrono>
#include <span>

namespace signalrelay {

WorkerPool::WorkerPool(WorkerPoolConfig cfg, MpmcRing<Sample>& ring, Sink& sink,
                       Metrics& metrics)
    : cfg_(cfg), ring_(ring), sink_(sink), metrics_(metrics) {
    if (cfg_.threads < 1) cfg_.threads = 1;
    if (cfg_.batch_size < 1) cfg_.batch_size = 1;
}

WorkerPool::~WorkerPool() { stop(); }

void WorkerPool::start() {
    bool expected = false;
    if (!running_.compare_exchange_strong(expected, true)) return;  // already started
    draining_.store(false, std::memory_order_release);
    threads_.reserve(static_cast<std::size_t>(cfg_.threads));
    for (int i = 0; i < cfg_.threads; ++i) {
        threads_.emplace_back([this, i] { worker_main(i); });
    }
}

void WorkerPool::stop() {
    bool expected = true;
    if (!running_.compare_exchange_strong(expected, false)) {
        // Not running, but a half-constructed pool can still hold threads.
        for (auto& t : threads_) {
            if (t.joinable()) t.join();
        }
        threads_.clear();
        return;
    }
    // Workers see draining_ and keep going until the ring is empty, so a clean
    // shutdown does not throw away samples already parsed off the wire.
    draining_.store(true, std::memory_order_release);
    for (auto& t : threads_) {
        if (t.joinable()) t.join();
    }
    threads_.clear();
    sink_.flush();
}

std::size_t WorkerPool::drain_once(std::vector<Sample>& buf) {
    buf.clear();
    const std::size_t n = ring_.pop_bulk(std::back_inserter(buf), cfg_.batch_size);
    if (n == 0) return 0;

    const std::size_t written = sink_.write(std::span<const Sample>(buf.data(), n));
    Metrics::bump(metrics_.batches_flushed);
    Metrics::bump(metrics_.samples_written, written);
    if (written < n) Metrics::bump(metrics_.sink_errors);
    return n;
}

void WorkerPool::worker_main(int /*id*/) {
    std::vector<Sample> buf;
    buf.reserve(cfg_.batch_size);

    int idle_spins = 0;
    int sleep_us = 0;
    auto last_flush = std::chrono::steady_clock::now();

    for (;;) {
        const std::size_t n = drain_once(buf);

        if (n > 0) {
            idle_spins = 0;
            sleep_us = 0;
            // A full batch means there is probably more waiting; go straight
            // round again rather than consulting the clock.
            if (n == cfg_.batch_size) continue;
        } else {
            if (draining_.load(std::memory_order_acquire)) {
                // The ring reported empty while shutting down. Producers are
                // already stopped by this point, but another consumer may have
                // been mid-claim, so confirm with a second pass before leaving.
                // drain_once writes through to the sink, so nothing is discarded.
                if (drain_once(buf) == 0) break;
                continue;
            }
            // Adaptive backoff: spin, then yield, then sleep with a cap.
            if (++idle_spins <= cfg_.spin_iterations) {
                std::this_thread::yield();
            } else {
                sleep_us = (sleep_us == 0) ? 50 : std::min(sleep_us * 2, cfg_.max_idle_sleep_us);
                std::this_thread::sleep_for(std::chrono::microseconds(sleep_us));
            }
        }

        const auto now = std::chrono::steady_clock::now();
        if (std::chrono::duration_cast<std::chrono::milliseconds>(now - last_flush).count() >=
            cfg_.flush_interval_ms) {
            // Bounds worst-case staleness for a partially filled batch: without
            // this, a trickle of samples could sit unflushed indefinitely.
            sink_.flush();
            last_flush = now;
        }
    }

    sink_.flush();
}

}  // namespace signalrelay
