// SPDX-License-Identifier: MIT
//
// Load generator for signalrelay. Opens N TCP connections (or fires UDP
// datagrams) from M threads and reports achieved send throughput, so the
// gateway's reported ingest rate can be checked against what was actually
// offered. Without a generator, an ingest benchmark measures the client.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

namespace {

std::atomic<bool> g_stop{false};
std::atomic<std::uint64_t> g_records{0};
std::atomic<std::uint64_t> g_bytes{0};
std::atomic<std::uint64_t> g_errors{0};

struct Options {
    std::string host = "127.0.0.1";
    std::uint16_t port = 9501;
    bool udp = false;
    int threads = 2;
    int conns_per_thread = 4;
    int records_per_batch = 256;
    int seconds = 10;
    int elements = 1000;
};

void usage(const char* a0) {
    std::fprintf(stderr,
                 "loadgen -- offered-load generator for signalrelay\n\n"
                 "usage: %s [options]\n"
                 "  --host H            target host (default 127.0.0.1)\n"
                 "  --port N            target port (default 9501)\n"
                 "  --udp               send datagrams instead of a TCP stream\n"
                 "  --threads N         sender threads (default 2)\n"
                 "  --conns N           TCP connections per thread (default 4)\n"
                 "  --batch N           records per write (default 256)\n"
                 "  --seconds N         duration (default 10)\n"
                 "  --elements N        distinct element ids (default 1000)\n",
                 a0);
}

int connect_tcp(const Options& o) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(o.port);
    if (::inet_pton(AF_INET, o.host.c_str(), &addr.sin_addr) != 1) {
        ::close(fd);
        return -1;
    }
    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        ::close(fd);
        return -1;
    }
    int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    return fd;
}

// A small set of counter names, matching what a RAN probe would actually emit.
const char* counter_name(int i) {
    static const char* kNames[] = {"prb_util_dl", "prb_util_ul", "rsrp_avg",
                                   "thp_dl_mbps", "handover_fail_rate", "active_ues"};
    return kNames[static_cast<std::size_t>(i) % 6];
}

std::string build_batch(const Options& o, unsigned& seed, std::int64_t epoch_ms) {
    std::string out;
    out.reserve(static_cast<std::size_t>(o.records_per_batch) * 48);
    char line[128];
    for (int i = 0; i < o.records_per_batch; ++i) {
        seed = seed * 1103515245u + 12345u;  // cheap LCG: the generator must not
        const unsigned r = seed >> 8;        // cost more than the server
        const int n = std::snprintf(line, sizeof(line), "gnb-%05u %s %.4f %lld\n",
                                    r % static_cast<unsigned>(o.elements),
                                    counter_name(static_cast<int>(r % 6)),
                                    static_cast<double>(r % 10000) / 10000.0,
                                    static_cast<long long>(epoch_ms));
        if (n > 0) out.append(line, static_cast<std::size_t>(n));
    }
    return out;
}

bool send_all(int fd, const std::string& data) {
    std::size_t sent = 0;
    while (sent < data.size()) {
        const ssize_t n = ::send(fd, data.data() + sent, data.size() - sent, 0);
        if (n <= 0) return false;
        sent += static_cast<std::size_t>(n);
    }
    return true;
}

void tcp_worker(const Options& o, int tid) {
    std::vector<int> fds;
    for (int i = 0; i < o.conns_per_thread; ++i) {
        const int fd = connect_tcp(o);
        if (fd < 0) {
            g_errors.fetch_add(1, std::memory_order_relaxed);
            continue;
        }
        fds.push_back(fd);
    }
    if (fds.empty()) return;

    unsigned seed = static_cast<unsigned>(tid * 7919 + 13);
    std::size_t idx = 0;
    while (!g_stop.load(std::memory_order_relaxed)) {
        const auto now = std::chrono::system_clock::now().time_since_epoch();
        const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(now).count();
        const std::string batch = build_batch(o, seed, ms);
        const int fd = fds[idx++ % fds.size()];
        if (!send_all(fd, batch)) {
            g_errors.fetch_add(1, std::memory_order_relaxed);
            continue;
        }
        g_records.fetch_add(static_cast<std::uint64_t>(o.records_per_batch),
                            std::memory_order_relaxed);
        g_bytes.fetch_add(batch.size(), std::memory_order_relaxed);
    }
    for (int fd : fds) ::close(fd);
}

void udp_worker(const Options& o, int tid) {
    const int fd = ::socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) {
        g_errors.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(o.port);
    ::inet_pton(AF_INET, o.host.c_str(), &addr.sin_addr);

    // Keep a datagram under the usual 1500 byte MTU so nothing fragments.
    Options local = o;
    local.records_per_batch = o.records_per_batch > 24 ? 24 : o.records_per_batch;

    unsigned seed = static_cast<unsigned>(tid * 104729 + 17);
    while (!g_stop.load(std::memory_order_relaxed)) {
        const auto now = std::chrono::system_clock::now().time_since_epoch();
        const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(now).count();
        const std::string batch = build_batch(local, seed, ms);
        const ssize_t n = ::sendto(fd, batch.data(), batch.size(), 0,
                                   reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
        if (n != static_cast<ssize_t>(batch.size())) {
            g_errors.fetch_add(1, std::memory_order_relaxed);
            continue;
        }
        g_records.fetch_add(static_cast<std::uint64_t>(local.records_per_batch),
                            std::memory_order_relaxed);
        g_bytes.fetch_add(batch.size(), std::memory_order_relaxed);
    }
    ::close(fd);
}

}  // namespace

int main(int argc, char** argv) {
    Options o;
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        auto val = [&]() -> const char* { return (i + 1 < argc) ? argv[++i] : nullptr; };
        if (a == "-h" || a == "--help") {
            usage(argv[0]);
            return 0;
        } else if (a == "--host") {
            if (const char* v = val()) o.host = v;
        } else if (a == "--port") {
            if (const char* v = val()) o.port = static_cast<std::uint16_t>(std::atoi(v));
        } else if (a == "--udp") {
            o.udp = true;
        } else if (a == "--threads") {
            if (const char* v = val()) o.threads = std::atoi(v);
        } else if (a == "--conns") {
            if (const char* v = val()) o.conns_per_thread = std::atoi(v);
        } else if (a == "--batch") {
            if (const char* v = val()) o.records_per_batch = std::atoi(v);
        } else if (a == "--seconds") {
            if (const char* v = val()) o.seconds = std::atoi(v);
        } else if (a == "--elements") {
            if (const char* v = val()) o.elements = std::atoi(v);
        } else {
            std::fprintf(stderr, "unknown option %s\n", a.c_str());
            usage(argv[0]);
            return 2;
        }
    }
    if (o.threads < 1) o.threads = 1;
    if (o.records_per_batch < 1) o.records_per_batch = 1;
    if (o.elements < 1) o.elements = 1;

    signal(SIGPIPE, SIG_IGN);

    std::fprintf(stderr, "loadgen -> %s:%u %s threads=%d conns/thread=%d batch=%d for %ds\n",
                 o.host.c_str(), static_cast<unsigned>(o.port), o.udp ? "udp" : "tcp", o.threads,
                 o.udp ? 0 : o.conns_per_thread, o.records_per_batch, o.seconds);

    const auto start = std::chrono::steady_clock::now();
    std::vector<std::thread> workers;
    for (int t = 0; t < o.threads; ++t) {
        workers.emplace_back(o.udp ? udp_worker : tcp_worker, o, t);
    }

    std::this_thread::sleep_for(std::chrono::seconds(o.seconds));
    g_stop.store(true, std::memory_order_relaxed);
    for (auto& t : workers) t.join();

    const double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - start)
                            .count();
    const std::uint64_t records = g_records.load();
    const std::uint64_t bytes = g_bytes.load();
    std::fprintf(stderr,
                 "offered: %llu records in %.2fs = %.0f records/s, %.1f MiB/s, errors=%llu\n",
                 static_cast<unsigned long long>(records), secs,
                 secs > 0 ? static_cast<double>(records) / secs : 0.0,
                 secs > 0 ? static_cast<double>(bytes) / 1048576.0 / secs : 0.0,
                 static_cast<unsigned long long>(g_errors.load()));
    return 0;
}
