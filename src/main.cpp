// SPDX-License-Identifier: MIT
//
// signalrelay -- multithreaded TCP/UDP telemetry ingest gateway.
//
// Wiring:
//
//   sockets (epoll, N loops)  ->  bounded MPMC ring  ->  worker pool  ->  sink
//
// Producers and consumers are decoupled by the ring, so a slow sink shows up as
// rising occupancy and then as counted drops, never as stalled socket reads.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <signal.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "signalrelay/event_loop.hpp"
#include "signalrelay/metrics.hpp"
#include "signalrelay/mpmc_ring.hpp"
#include "signalrelay/protocol.hpp"
#include "signalrelay/sink.hpp"
#include "signalrelay/worker_pool.hpp"

using namespace signalrelay;

namespace {

std::atomic<bool> g_stop{false};
std::vector<EventLoop*> g_loops;

void on_signal(int) {
    g_stop.store(true, std::memory_order_release);
    // Only async-signal-safe work here: each stop() is a single write() to an
    // eventfd, which wakes the corresponding loop out of epoll_wait.
    for (EventLoop* loop : g_loops) {
        if (loop) loop->stop();
    }
}

void install_signal_handlers() {
    struct sigaction sa{};
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    sigaction(SIGINT, &sa, nullptr);
    sigaction(SIGTERM, &sa, nullptr);
    // A client vanishing mid-write must not kill the process.
    signal(SIGPIPE, SIG_IGN);
}

struct Options {
    std::uint16_t tcp_port = 9501;
    std::uint16_t udp_port = 9502;
    bool udp_enabled = true;
    int loops = 1;
    int workers = 2;
    std::size_t ring_capacity = 1u << 16;  // power of two
    std::size_t batch_size = 512;
    int max_connections = 4096;
    std::string sink = "counting";
    Framing framing = Framing::kLine;
    int stats_interval_s = 5;
    std::uint16_t metrics_port = 0;  // 0 disables the scrape endpoint
    int run_seconds = 0;             // 0 runs until signalled
};

void usage(const char* argv0) {
    std::fprintf(stderr,
                 "signalrelay -- multithreaded TCP/UDP telemetry ingest gateway\n\n"
                 "usage: %s [options]\n\n"
                 "  --tcp-port N          TCP listen port (default 9501, 0 = ephemeral)\n"
                 "  --udp-port N          UDP listen port (default 9502)\n"
                 "  --no-udp              disable the UDP path\n"
                 "  --loops N             epoll loops, each on its own thread (SO_REUSEPORT)\n"
                 "  --workers N           sink worker threads (default 2)\n"
                 "  --ring N              ring capacity, rounded up to a power of two\n"
                 "  --batch N             max samples per sink call (default 512)\n"
                 "  --max-conns N         per-loop connection cap (default 4096)\n"
                 "  --sink SPEC           counting | stdout | ndjson:<path>[:<MiB>]\n"
                 "  --framing F           line | prefixed (default line)\n"
                 "  --stats-interval N    seconds between stat lines, 0 to silence\n"
                 "  --metrics-port N      serve Prometheus text on this port\n"
                 "  --run-seconds N       exit after N seconds (for benchmarks)\n"
                 "  -h, --help            this text\n",
                 argv0);
}

std::size_t round_up_pow2(std::size_t v) {
    std::size_t p = 2;
    while (p < v && p < (std::size_t{1} << 31)) p <<= 1;
    return p;
}

bool parse_args(int argc, char** argv, Options& o) {
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        auto need = [&](const char* what) -> const char* {
            if (i + 1 >= argc) {
                std::fprintf(stderr, "error: %s needs a value\n", what);
                return nullptr;
            }
            return argv[++i];
        };
        if (a == "-h" || a == "--help") {
            usage(argv[0]);
            return false;
        } else if (a == "--tcp-port") {
            const char* v = need("--tcp-port"); if (!v) return false;
            o.tcp_port = static_cast<std::uint16_t>(std::atoi(v));
        } else if (a == "--udp-port") {
            const char* v = need("--udp-port"); if (!v) return false;
            o.udp_port = static_cast<std::uint16_t>(std::atoi(v));
        } else if (a == "--no-udp") {
            o.udp_enabled = false;
        } else if (a == "--loops") {
            const char* v = need("--loops"); if (!v) return false;
            o.loops = std::max(1, std::atoi(v));
        } else if (a == "--workers") {
            const char* v = need("--workers"); if (!v) return false;
            o.workers = std::max(1, std::atoi(v));
        } else if (a == "--ring") {
            const char* v = need("--ring"); if (!v) return false;
            o.ring_capacity = round_up_pow2(static_cast<std::size_t>(std::atoll(v)));
        } else if (a == "--batch") {
            const char* v = need("--batch"); if (!v) return false;
            o.batch_size = static_cast<std::size_t>(std::max(1, std::atoi(v)));
        } else if (a == "--max-conns") {
            const char* v = need("--max-conns"); if (!v) return false;
            o.max_connections = std::max(1, std::atoi(v));
        } else if (a == "--sink") {
            const char* v = need("--sink"); if (!v) return false;
            o.sink = v;
        } else if (a == "--framing") {
            const char* v = need("--framing"); if (!v) return false;
            if (std::strcmp(v, "line") == 0) {
                o.framing = Framing::kLine;
            } else if (std::strcmp(v, "prefixed") == 0) {
                o.framing = Framing::kLengthPrefixed;
            } else {
                std::fprintf(stderr, "error: --framing must be line or prefixed\n");
                return false;
            }
        } else if (a == "--stats-interval") {
            const char* v = need("--stats-interval"); if (!v) return false;
            o.stats_interval_s = std::atoi(v);
        } else if (a == "--metrics-port") {
            const char* v = need("--metrics-port"); if (!v) return false;
            o.metrics_port = static_cast<std::uint16_t>(std::atoi(v));
        } else if (a == "--run-seconds") {
            const char* v = need("--run-seconds"); if (!v) return false;
            o.run_seconds = std::atoi(v);
        } else {
            std::fprintf(stderr, "error: unknown option %s\n", a.c_str());
            usage(argv[0]);
            return false;
        }
    }
    return true;
}

// Deliberately minimal scrape endpoint: one blocking thread, HTTP/1.0, one
// response per connection. A metrics endpoint that needs its own event loop is
// a metrics endpoint that can take the service down with it.
void serve_metrics(std::uint16_t port, const Metrics& metrics, const std::atomic<bool>& stop) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return;
    int one = 1;
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(port);
    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0 ||
        ::listen(fd, 16) != 0) {
        ::close(fd);
        return;
    }

    timeval tv{};
    tv.tv_sec = 1;  // so the loop can notice stop
    ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    while (!stop.load(std::memory_order_acquire)) {
        const int client = ::accept(fd, nullptr, nullptr);
        if (client < 0) continue;
        char discard[1024];
        [[maybe_unused]] ssize_t ignored = ::recv(client, discard, sizeof(discard), 0);
        const std::string body = metrics.to_prometheus();
        char head[192];
        const int hn = std::snprintf(head, sizeof(head),
                                     "HTTP/1.0 200 OK\r\nContent-Type: text/plain; "
                                     "version=0.0.4\r\nContent-Length: %zu\r\n\r\n",
                                     body.size());
        [[maybe_unused]] ssize_t w1 = ::send(client, head, static_cast<std::size_t>(hn), 0);
        [[maybe_unused]] ssize_t w2 = ::send(client, body.data(), body.size(), 0);
        ::close(client);
    }
    ::close(fd);
}

}  // namespace

int main(int argc, char** argv) {
    Options o;
    if (!parse_args(argc, argv, o)) return argc > 1 ? 2 : 0;

    install_signal_handlers();

    std::unique_ptr<Sink> sink;
    try {
        sink = make_sink(o.sink);
    } catch (const std::exception& e) {
        std::fprintf(stderr, "error: %s\n", e.what());
        return 2;
    }

    Metrics metrics;
    MpmcRing<Sample> ring(o.ring_capacity);

    WorkerPoolConfig wcfg;
    wcfg.threads = o.workers;
    wcfg.batch_size = o.batch_size;
    WorkerPool pool(wcfg, ring, *sink, metrics);
    pool.start();

    // One epoll loop per thread. With more than one they share the listen port
    // via SO_REUSEPORT and the kernel spreads new connections across them,
    // which avoids the thundering herd of several loops on one listener.
    std::vector<std::unique_ptr<EventLoop>> loops;
    std::vector<std::thread> loop_threads;

    for (int i = 0; i < o.loops; ++i) {
        EventLoopConfig cfg;
        cfg.tcp_port = o.tcp_port;
        cfg.udp_port = o.udp_port;
        // Only the first loop takes the UDP socket. A single unconnected
        // datagram socket has no useful way to fan out across loops, and
        // binding it from several would need SO_REUSEPORT on the datagram
        // socket plus per-loop flow hashing -- not worth it until the UDP path
        // is actually the bottleneck.
        cfg.udp_enabled = o.udp_enabled && (i == 0);
        cfg.max_connections = o.max_connections;
        cfg.framing = o.framing;
        cfg.reuse_port = (o.loops > 1);

        auto loop = std::make_unique<EventLoop>(cfg, ring, metrics);
        if (!loop->start()) {
            std::fprintf(stderr, "error: loop %d failed to start: %s\n", i,
                         loop->last_error().c_str());
            g_stop.store(true, std::memory_order_release);
            for (EventLoop* l : g_loops) l->stop();
            for (auto& t : loop_threads) t.join();
            pool.stop();
            return 1;
        }
        if (i == 0) {
            const std::string udp_desc =
                cfg.udp_enabled ? std::to_string(loop->bound_udp_port()) : std::string("off");
            std::fprintf(stderr,
                         "signalrelay listening tcp=%u udp=%s loops=%d workers=%d "
                         "ring=%zu batch=%zu sink=%s framing=%s\n",
                         static_cast<unsigned>(loop->bound_tcp_port()), udp_desc.c_str(),
                         o.loops, o.workers, ring.capacity(), o.batch_size, sink->name(),
                         o.framing == Framing::kLine ? "line" : "prefixed");
        }
        g_loops.push_back(loop.get());
        loops.push_back(std::move(loop));
    }

    for (auto& loop : loops) {
        EventLoop* raw = loop.get();
        loop_threads.emplace_back([raw] { raw->run(); });
    }

    std::thread metrics_thread;
    if (o.metrics_port != 0) {
        metrics_thread = std::thread([&] { serve_metrics(o.metrics_port, metrics, g_stop); });
        std::fprintf(stderr, "metrics on http://0.0.0.0:%u/metrics\n",
                     static_cast<unsigned>(o.metrics_port));
    }

    const auto started = std::chrono::steady_clock::now();
    auto last_stats = started;
    std::uint64_t last_parsed = 0;

    while (!g_stop.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        const auto now = std::chrono::steady_clock::now();

        if (o.run_seconds > 0 &&
            std::chrono::duration_cast<std::chrono::seconds>(now - started).count() >=
                o.run_seconds) {
            break;
        }
        if (o.stats_interval_s > 0 &&
            std::chrono::duration_cast<std::chrono::seconds>(now - last_stats).count() >=
                o.stats_interval_s) {
            const std::uint64_t parsed = metrics.samples_parsed.load(std::memory_order_relaxed);
            const double secs =
                std::chrono::duration<double>(now - last_stats).count();
            std::fprintf(stderr, "[stats] %s ring=%zu rate=%.0f/s\n", metrics.to_line().c_str(),
                         ring.size_approx(),
                         secs > 0 ? static_cast<double>(parsed - last_parsed) / secs : 0.0);
            last_parsed = parsed;
            last_stats = now;
        }
    }

    g_stop.store(true, std::memory_order_release);
    for (EventLoop* l : g_loops) l->stop();
    for (auto& t : loop_threads) {
        if (t.joinable()) t.join();
    }
    pool.stop();  // drains the ring before joining
    if (metrics_thread.joinable()) metrics_thread.join();

    const double elapsed = std::chrono::duration<double>(
                               std::chrono::steady_clock::now() - started).count();
    std::fprintf(stderr, "[final] %s elapsed=%.2fs avg=%.0f samples/s\n",
                 metrics.to_line().c_str(), elapsed,
                 elapsed > 0 ? static_cast<double>(
                                   metrics.samples_parsed.load(std::memory_order_relaxed)) /
                                   elapsed
                             : 0.0);
    return 0;
}
