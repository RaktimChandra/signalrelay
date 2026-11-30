// SPDX-License-Identifier: MIT
//
// Single-threaded, edge-triggered epoll loop handling both a TCP listener and
// a UDP socket.
//
// Design notes that matter:
//
//  * Edge-triggered (EPOLLET) means the kernel reports a readiness transition
//    once. Every handler therefore loops until it sees EAGAIN, including
//    accept(). Miss that and connections silently stall, which is the single
//    most common epoll bug.
//
//  * The loop owns no locks. Parsed samples go into the shared MpmcRing and the
//    worker threads take it from there, so a slow sink cannot stall the socket
//    reads -- it shows up as a rising ring occupancy and then as drops.
//
//  * Shutdown goes through an eventfd registered in the same epoll set, so
//    stop() is safe to call from a signal handler context and the loop wakes
//    immediately instead of waiting out its timeout.
//
//  * Several loops can run on their own threads over separate listeners with
//    SO_REUSEPORT, which is how this scales past one core; see docs/DESIGN.md.

#ifndef SIGNALRELAY_EVENT_LOOP_HPP
#define SIGNALRELAY_EVENT_LOOP_HPP

#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "signalrelay/metrics.hpp"
#include "signalrelay/mpmc_ring.hpp"
#include "signalrelay/protocol.hpp"

namespace signalrelay {

struct EventLoopConfig {
    std::uint16_t tcp_port = 9501;
    std::uint16_t udp_port = 9502;
    bool udp_enabled = true;  // with udp_port 0 the kernel picks an ephemeral port
    int max_connections = 4096;
    std::size_t read_buffer_bytes = 64 * 1024;
    std::size_t max_carry_bytes = 1u << 20;
    Framing framing = Framing::kLine;
    bool reuse_port = false;  // set when running several loops over one port
};

class EventLoop {
public:
    EventLoop(EventLoopConfig cfg, MpmcRing<Sample>& ring, Metrics& metrics);
    ~EventLoop();

    EventLoop(const EventLoop&) = delete;
    EventLoop& operator=(const EventLoop&) = delete;

    // Creates the epoll set and binds the sockets. Returns false with a reason
    // in last_error() on failure, rather than throwing from a constructor that
    // owns file descriptors.
    bool start();

    // Runs until stop(). Safe to call once per instance.
    void run();

    // Wakes the loop and asks it to return from run(). Signal-handler safe:
    // a single write() to an eventfd.
    void stop();

    // Ports actually bound. With a configured port of 0 the kernel picks one,
    // which is what the integration tests use to avoid fixed-port flakiness.
    std::uint16_t bound_tcp_port() const noexcept { return bound_tcp_port_; }
    std::uint16_t bound_udp_port() const noexcept { return bound_udp_port_; }

    const std::string& last_error() const noexcept { return last_error_; }

private:
    struct Connection {
        int fd = -1;
        StreamParser parser;
        std::string peer;
        explicit Connection(int f, Framing fr, std::size_t carry, std::string p)
            : fd(f), parser(fr, carry), peer(std::move(p)) {}
    };

    bool setup_epoll();
    bool setup_tcp_listener();
    bool setup_udp_socket();
    bool setup_wakeup();

    void handle_accept();
    void handle_tcp_readable(int fd);
    void handle_udp_readable();
    void drain_wakeup();

    void close_connection(int fd);
    void publish(const std::vector<Sample>& samples);

    EventLoopConfig cfg_;
    MpmcRing<Sample>& ring_;
    Metrics& metrics_;

    int epoll_fd_ = -1;
    int tcp_fd_ = -1;
    int udp_fd_ = -1;
    int wake_fd_ = -1;

    std::uint16_t bound_tcp_port_ = 0;
    std::uint16_t bound_udp_port_ = 0;

    bool running_ = false;
    std::string last_error_;

    std::unordered_map<int, std::unique_ptr<Connection>> conns_;
    std::vector<char> read_buf_;
    std::vector<Sample> scratch_;  // reused per read, never reallocated steadily
    ParseStats parse_stats_{};
};

}  // namespace signalrelay

#endif  // SIGNALRELAY_EVENT_LOOP_HPP
