// SPDX-License-Identifier: MIT
#include "signalrelay/metrics.hpp"

#include <cstdio>

namespace signalrelay {
namespace {

void append_counter(std::string& out, const char* name, const char* help,
                    std::uint64_t value) {
    char buf[256];
    std::snprintf(buf, sizeof(buf), "# HELP signalrelay_%s %s\n# TYPE signalrelay_%s counter\nsignalrelay_%s %llu\n",
                  name, help, name, name, static_cast<unsigned long long>(value));
    out += buf;
}

}  // namespace

std::string Metrics::to_prometheus() const {
    std::string out;
    out.reserve(2048);
    append_counter(out, "conns_accepted_total", "TCP connections accepted",
                   conns_accepted.load(std::memory_order_relaxed));
    append_counter(out, "conns_closed_total", "TCP connections closed",
                   conns_closed.load(std::memory_order_relaxed));
    append_counter(out, "conns_rejected_total", "TCP connections rejected at the fd cap",
                   conns_rejected.load(std::memory_order_relaxed));
    append_counter(out, "tcp_bytes_total", "Bytes read from TCP sockets",
                   tcp_bytes.load(std::memory_order_relaxed));
    append_counter(out, "udp_bytes_total", "Bytes read from the UDP socket",
                   udp_bytes.load(std::memory_order_relaxed));
    append_counter(out, "udp_datagrams_total", "UDP datagrams received",
                   udp_datagrams.load(std::memory_order_relaxed));
    append_counter(out, "samples_parsed_total", "Samples parsed off the wire",
                   samples_parsed.load(std::memory_order_relaxed));
    append_counter(out, "samples_dropped_total", "Samples dropped because the ring was full",
                   samples_dropped.load(std::memory_order_relaxed));
    append_counter(out, "parse_errors_total", "Malformed records rejected",
                   parse_errors.load(std::memory_order_relaxed));
    append_counter(out, "batches_flushed_total", "Batches handed to the sink",
                   batches_flushed.load(std::memory_order_relaxed));
    append_counter(out, "samples_written_total", "Samples accepted by the sink",
                   samples_written.load(std::memory_order_relaxed));
    append_counter(out, "sink_errors_total", "Batches the sink failed to accept",
                   sink_errors.load(std::memory_order_relaxed));
    return out;
}

std::string Metrics::to_line() const {
    char buf[512];
    std::snprintf(buf, sizeof(buf),
                  "conns=%llu parsed=%llu written=%llu dropped=%llu errors=%llu "
                  "batches=%llu tcp_mib=%.1f udp_mib=%.1f",
                  static_cast<unsigned long long>(conns_accepted.load(std::memory_order_relaxed)),
                  static_cast<unsigned long long>(samples_parsed.load(std::memory_order_relaxed)),
                  static_cast<unsigned long long>(samples_written.load(std::memory_order_relaxed)),
                  static_cast<unsigned long long>(samples_dropped.load(std::memory_order_relaxed)),
                  static_cast<unsigned long long>(parse_errors.load(std::memory_order_relaxed)),
                  static_cast<unsigned long long>(batches_flushed.load(std::memory_order_relaxed)),
                  static_cast<double>(tcp_bytes.load(std::memory_order_relaxed)) / 1048576.0,
                  static_cast<double>(udp_bytes.load(std::memory_order_relaxed)) / 1048576.0);
    return std::string(buf);
}

}  // namespace signalrelay
