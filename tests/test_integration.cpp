// SPDX-License-Identifier: MIT
//
// End to end: a real event loop on real ephemeral sockets, real clients, and
// the full ring -> worker pool -> sink path. Ports are kernel assigned so the
// suite does not fight whatever else is running on the box.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <string>
#include <thread>
#include <vector>

#include "signalrelay/event_loop.hpp"
#include "signalrelay/metrics.hpp"
#include "signalrelay/mpmc_ring.hpp"
#include "signalrelay/sink.hpp"
#include "signalrelay/worker_pool.hpp"
#include "test_harness.hpp"

using namespace signalrelay;

namespace {

int connect_tcp(std::uint16_t port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        ::close(fd);
        return -1;
    }
    return fd;
}

bool send_all(int fd, std::string_view data) {
    std::size_t sent = 0;
    while (sent < data.size()) {
        const ssize_t n = ::send(fd, data.data() + sent, data.size() - sent, 0);
        if (n <= 0) return false;
        sent += static_cast<std::size_t>(n);
    }
    return true;
}

bool send_udp(std::uint16_t port, std::string_view data) {
    const int fd = ::socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) return false;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    const ssize_t n = ::sendto(fd, data.data(), data.size(), 0,
                               reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
    ::close(fd);
    return n == static_cast<ssize_t>(data.size());
}

// Polls a predicate rather than sleeping a fixed amount: keeps the suite fast
// when things are quick and non-flaky when the box is loaded.
template <typename Pred>
bool wait_for(Pred pred, int timeout_ms = 5000) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return pred();
}

// Owns a running gateway on ephemeral ports for the duration of a test.
struct Harness {
    Metrics metrics;
    MpmcRing<Sample> ring{4096};
    CountingSink sink;
    WorkerPool pool;
    EventLoop loop;
    std::thread loop_thread;
    bool started = false;

    explicit Harness(Framing framing = Framing::kLine, int workers = 2)
        : pool(
              [&] {
                  WorkerPoolConfig c;
                  c.threads = workers;
                  c.batch_size = 128;
                  c.flush_interval_ms = 20;
                  return c;
              }(),
              ring, sink, metrics),
          loop(
              [&] {
                  EventLoopConfig c;
                  c.tcp_port = 0;  // kernel assigns
                  c.udp_port = 0;
                  c.udp_enabled = true;
                  c.framing = framing;
                  return c;
              }(),
              ring, metrics) {}

    bool start() {
        if (!loop.start()) return false;
        pool.start();
        loop_thread = std::thread([this] { loop.run(); });
        started = true;
        return true;
    }

    ~Harness() {
        if (!started) return;
        loop.stop();
        if (loop_thread.joinable()) loop_thread.join();
        pool.stop();
    }

    std::uint16_t tcp_port() const { return loop.bound_tcp_port(); }
    std::uint16_t udp_port() const { return loop.bound_udp_port(); }
};

std::string make_records(int count, const char* id = "gnb-test") {
    std::string s;
    s.reserve(static_cast<std::size_t>(count) * 44);
    for (int i = 0; i < count; ++i) {
        s += id;
        s += " prb_util_dl 0.5 176459040";
        s += std::to_string(1000 + i);
        s += "\n";
    }
    return s;
}

}  // namespace

SR_TEST(gateway_binds_ephemeral_tcp_and_udp_ports) {
    Harness h;
    SR_CHECK(h.start());
    SR_CHECK(h.tcp_port() != 0);
    SR_CHECK(h.udp_port() != 0);
    SR_CHECK(h.tcp_port() != h.udp_port());
}

SR_TEST(gateway_ingests_records_over_tcp) {
    Harness h;
    SR_CHECK(h.start());

    const int fd = connect_tcp(h.tcp_port());
    SR_CHECK(fd >= 0);
    if (fd < 0) return;

    SR_CHECK(send_all(fd, make_records(500)));
    SR_CHECK(wait_for([&] { return h.sink.count() >= 500; }));
    SR_CHECK_EQ(h.sink.count(), static_cast<std::uint64_t>(500));
    SR_CHECK_EQ(h.metrics.samples_dropped.load(), static_cast<std::uint64_t>(0));
    SR_CHECK_EQ(h.metrics.conns_accepted.load(), static_cast<std::uint64_t>(1));
    ::close(fd);
}

SR_TEST(gateway_ingests_records_over_udp) {
    Harness h;
    SR_CHECK(h.start());
    SR_CHECK(send_udp(h.udp_port(), make_records(20)));
    SR_CHECK(wait_for([&] { return h.sink.count() >= 20; }));
    SR_CHECK(h.metrics.udp_datagrams.load() >= 1);
}

// A record straddling two sends is the realistic TCP case; prove it survives
// the trip through the socket rather than only through the parser unit test.
SR_TEST(gateway_reassembles_a_record_split_across_two_sends) {
    Harness h;
    SR_CHECK(h.start());
    const int fd = connect_tcp(h.tcp_port());
    SR_CHECK(fd >= 0);
    if (fd < 0) return;

    SR_CHECK(send_all(fd, "gnb-split prb_util_dl 0.7"));
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    SR_CHECK_EQ(h.sink.count(), static_cast<std::uint64_t>(0));

    SR_CHECK(send_all(fd, "5 1764590401234\n"));
    SR_CHECK(wait_for([&] { return h.sink.count() >= 1; }));
    SR_CHECK_EQ(h.sink.count(), static_cast<std::uint64_t>(1));
    ::close(fd);
}

SR_TEST(gateway_serves_many_concurrent_connections) {
    Harness h;
    SR_CHECK(h.start());

    constexpr int kClients = 16;
    constexpr int kPerClient = 200;
    std::vector<std::thread> clients;
    std::atomic<int> failures{0};

    for (int c = 0; c < kClients; ++c) {
        clients.emplace_back([&, c] {
            const int fd = connect_tcp(h.tcp_port());
            if (fd < 0) {
                failures.fetch_add(1);
                return;
            }
            const std::string id = "gnb-" + std::to_string(c);
            if (!send_all(fd, make_records(kPerClient, id.c_str()))) failures.fetch_add(1);
            ::close(fd);
        });
    }
    for (auto& t : clients) t.join();

    SR_CHECK_EQ(failures.load(), 0);
    SR_CHECK(wait_for([&] { return h.sink.count() >= kClients * kPerClient; }));
    SR_CHECK_EQ(h.sink.count(), static_cast<std::uint64_t>(kClients * kPerClient));
    SR_CHECK_EQ(h.metrics.conns_accepted.load(), static_cast<std::uint64_t>(kClients));
    SR_CHECK(wait_for([&] { return h.metrics.conns_closed.load() >= kClients; }));
}

SR_TEST(gateway_counts_malformed_records_without_dropping_the_connection) {
    Harness h;
    SR_CHECK(h.start());
    const int fd = connect_tcp(h.tcp_port());
    SR_CHECK(fd >= 0);
    if (fd < 0) return;

    SR_CHECK(send_all(fd, "garbage with no numbers at all\n"));
    SR_CHECK(wait_for([&] { return h.metrics.parse_errors.load() >= 1; }));
    // The connection must survive: one bad record from a probe is not a reason
    // to lose every good record behind it.
    SR_CHECK(send_all(fd, "gnb-ok c 1.0 1764590400000\n"));
    SR_CHECK(wait_for([&] { return h.sink.count() >= 1; }));
    ::close(fd);
}

SR_TEST(gateway_accepts_length_prefixed_batches) {
    Harness h(Framing::kLengthPrefixed);
    SR_CHECK(h.start());
    const int fd = connect_tcp(h.tcp_port());
    SR_CHECK(fd >= 0);
    if (fd < 0) return;

    const std::string body = make_records(300);
    std::string frame;
    frame.push_back(static_cast<char>((body.size() >> 24) & 0xFF));
    frame.push_back(static_cast<char>((body.size() >> 16) & 0xFF));
    frame.push_back(static_cast<char>((body.size() >> 8) & 0xFF));
    frame.push_back(static_cast<char>(body.size() & 0xFF));
    frame += body;

    SR_CHECK(send_all(fd, frame));
    SR_CHECK(wait_for([&] { return h.sink.count() >= 300; }));
    SR_CHECK_EQ(h.sink.count(), static_cast<std::uint64_t>(300));
    ::close(fd);
}

// Shutdown must not silently bin whatever is already queued.
SR_TEST(shutdown_drains_queued_samples_into_the_sink) {
    Metrics metrics;
    MpmcRing<Sample> ring(1024);
    CountingSink sink;

    WorkerPoolConfig wcfg;
    wcfg.threads = 2;
    wcfg.batch_size = 64;
    WorkerPool pool(wcfg, ring, sink, metrics);

    // Fill the ring before any worker runs, so the only way these reach the
    // sink is the drain-on-stop path.
    Sample s{};
    std::snprintf(s.element_id, Sample::kMaxId, "%s", "gnb-drain");
    std::snprintf(s.counter, Sample::kMaxCounter, "%s", "c");
    s.value = 1.0;
    s.epoch_ms = 1764590400000;
    int pushed = 0;
    while (pushed < 700 && ring.push(s)) ++pushed;
    SR_CHECK_EQ(pushed, 700);

    pool.start();
    pool.stop();

    SR_CHECK_EQ(sink.count(), static_cast<std::uint64_t>(700));
    SR_CHECK_EQ(metrics.samples_written.load(), static_cast<std::uint64_t>(700));
}

// Backpressure must be visible rather than fatal: a tiny ring with no consumer
// has to report drops, not crash or block the producer.
SR_TEST(full_ring_reports_drops_instead_of_blocking) {
    Metrics metrics;
    MpmcRing<Sample> ring(2);
    Sample s{};
    std::snprintf(s.element_id, Sample::kMaxId, "%s", "gnb-x");
    std::snprintf(s.counter, Sample::kMaxCounter, "%s", "c");

    int accepted = 0, refused = 0;
    for (int i = 0; i < 10; ++i) {
        if (ring.push(s)) {
            ++accepted;
        } else {
            ++refused;
        }
    }
    SR_CHECK_EQ(accepted, 2);
    SR_CHECK_EQ(refused, 8);
}
