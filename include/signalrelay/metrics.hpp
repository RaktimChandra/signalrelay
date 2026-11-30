// SPDX-License-Identifier: MIT
//
// Process-wide counters. Every one of these is incremented on a hot path, so
// they are relaxed atomics: we need them monotonic and race-free, not ordered
// against each other.

#ifndef SIGNALRELAY_METRICS_HPP
#define SIGNALRELAY_METRICS_HPP

#include <atomic>
#include <cstdint>
#include <string>

namespace signalrelay {

struct Metrics {
    std::atomic<std::uint64_t> conns_accepted{0};
    std::atomic<std::uint64_t> conns_closed{0};
    std::atomic<std::uint64_t> conns_rejected{0};
    std::atomic<std::uint64_t> tcp_bytes{0};
    std::atomic<std::uint64_t> udp_bytes{0};
    std::atomic<std::uint64_t> udp_datagrams{0};
    std::atomic<std::uint64_t> samples_parsed{0};
    std::atomic<std::uint64_t> samples_dropped{0};  // ring full: visible backpressure
    std::atomic<std::uint64_t> parse_errors{0};
    std::atomic<std::uint64_t> batches_flushed{0};
    std::atomic<std::uint64_t> samples_written{0};
    std::atomic<std::uint64_t> sink_errors{0};

    static void bump(std::atomic<std::uint64_t>& c, std::uint64_t n = 1) noexcept {
        c.fetch_add(n, std::memory_order_relaxed);
    }

    // Prometheus text exposition format, so this drops straight into a scrape
    // endpoint without a client library.
    std::string to_prometheus() const;

    // One-line human summary for the periodic stats log.
    std::string to_line() const;
};

}  // namespace signalrelay

#endif  // SIGNALRELAY_METRICS_HPP
