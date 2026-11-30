// SPDX-License-Identifier: MIT
#include "signalrelay/event_loop.hpp"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstdio>
#include <cstring>

namespace signalrelay {
namespace {

constexpr int kMaxEvents = 256;

bool set_nonblocking(int fd) {
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0) return false;
    return ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

std::string errno_str(const char* what) {
    char buf[256];
    std::snprintf(buf, sizeof(buf), "%s: %s", what, std::strerror(errno));
    return std::string(buf);
}

std::string peer_name(const sockaddr_in& addr) {
    char ip[INET_ADDRSTRLEN]{};
    ::inet_ntop(AF_INET, &addr.sin_addr, ip, sizeof(ip));
    char buf[INET_ADDRSTRLEN + 8];
    std::snprintf(buf, sizeof(buf), "%s:%u", ip, static_cast<unsigned>(ntohs(addr.sin_port)));
    return std::string(buf);
}

std::uint16_t local_port(int fd) {
    sockaddr_in addr{};
    socklen_t len = sizeof(addr);
    if (::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len) != 0) return 0;
    return ntohs(addr.sin_port);
}

}  // namespace

EventLoop::EventLoop(EventLoopConfig cfg, MpmcRing<Sample>& ring, Metrics& metrics)
    : cfg_(cfg), ring_(ring), metrics_(metrics) {
    read_buf_.resize(cfg_.read_buffer_bytes);
    scratch_.reserve(1024);
}

EventLoop::~EventLoop() {
    for (auto& [fd, conn] : conns_) {
        if (fd >= 0) ::close(fd);
    }
    conns_.clear();
    if (tcp_fd_ >= 0) ::close(tcp_fd_);
    if (udp_fd_ >= 0) ::close(udp_fd_);
    if (wake_fd_ >= 0) ::close(wake_fd_);
    if (epoll_fd_ >= 0) ::close(epoll_fd_);
}

bool EventLoop::setup_epoll() {
    epoll_fd_ = ::epoll_create1(EPOLL_CLOEXEC);
    if (epoll_fd_ < 0) {
        last_error_ = errno_str("epoll_create1");
        return false;
    }
    return true;
}

bool EventLoop::setup_tcp_listener() {
    tcp_fd_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (tcp_fd_ < 0) {
        last_error_ = errno_str("socket(tcp)");
        return false;
    }

    int one = 1;
    ::setsockopt(tcp_fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
#ifdef SO_REUSEPORT
    if (cfg_.reuse_port) {
        ::setsockopt(tcp_fd_, SOL_SOCKET, SO_REUSEPORT, &one, sizeof(one));
    }
#endif

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(cfg_.tcp_port);
    if (::bind(tcp_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        last_error_ = errno_str("bind(tcp)");
        return false;
    }
    // A deep backlog matters here: a few thousand probes reconnecting after a
    // restart arrive as one burst, and a short backlog turns that into RSTs.
    if (::listen(tcp_fd_, 1024) != 0) {
        last_error_ = errno_str("listen");
        return false;
    }
    if (!set_nonblocking(tcp_fd_)) {
        last_error_ = errno_str("fcntl(listener)");
        return false;
    }

    bound_tcp_port_ = local_port(tcp_fd_);

    epoll_event ev{};
    ev.events = EPOLLIN | EPOLLET;
    ev.data.fd = tcp_fd_;
    if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, tcp_fd_, &ev) != 0) {
        last_error_ = errno_str("epoll_ctl(listener)");
        return false;
    }
    return true;
}

bool EventLoop::setup_udp_socket() {
    if (!cfg_.udp_enabled) return true;
    udp_fd_ = ::socket(AF_INET, SOCK_DGRAM | SOCK_CLOEXEC, 0);
    if (udp_fd_ < 0) {
        last_error_ = errno_str("socket(udp)");
        return false;
    }
    int one = 1;
    ::setsockopt(udp_fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

    // Telemetry bursts are lumpy; a larger receive buffer absorbs a burst that
    // would otherwise be dropped by the kernel before we ever see it.
    int rcvbuf = 4 * 1024 * 1024;
    ::setsockopt(udp_fd_, SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof(rcvbuf));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(cfg_.udp_port);
    if (::bind(udp_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        last_error_ = errno_str("bind(udp)");
        return false;
    }
    if (!set_nonblocking(udp_fd_)) {
        last_error_ = errno_str("fcntl(udp)");
        return false;
    }

    bound_udp_port_ = local_port(udp_fd_);

    epoll_event ev{};
    ev.events = EPOLLIN | EPOLLET;
    ev.data.fd = udp_fd_;
    if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, udp_fd_, &ev) != 0) {
        last_error_ = errno_str("epoll_ctl(udp)");
        return false;
    }
    return true;
}

bool EventLoop::setup_wakeup() {
    wake_fd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (wake_fd_ < 0) {
        last_error_ = errno_str("eventfd");
        return false;
    }
    epoll_event ev{};
    ev.events = EPOLLIN;  // level-triggered: a pending stop must not be missed
    ev.data.fd = wake_fd_;
    if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, wake_fd_, &ev) != 0) {
        last_error_ = errno_str("epoll_ctl(eventfd)");
        return false;
    }
    return true;
}

bool EventLoop::start() {
    if (!setup_epoll()) return false;
    if (!setup_wakeup()) return false;
    if (!setup_tcp_listener()) return false;
    if (!setup_udp_socket()) return false;
    return true;
}

void EventLoop::stop() {
    if (wake_fd_ < 0) return;
    const std::uint64_t one = 1;
    // Deliberately ignoring the result: if this fails the loop still exits on
    // its next timeout, and there is nothing useful to do from a handler.
    [[maybe_unused]] ssize_t n = ::write(wake_fd_, &one, sizeof(one));
}

void EventLoop::drain_wakeup() {
    std::uint64_t val = 0;
    while (::read(wake_fd_, &val, sizeof(val)) == sizeof(val)) {
        // keep draining
    }
    running_ = false;
}

void EventLoop::publish(const std::vector<Sample>& samples) {
    if (samples.empty()) return;
    std::size_t dropped = 0;
    for (const auto& s : samples) {
        if (!ring_.push(s)) ++dropped;
    }
    Metrics::bump(metrics_.samples_parsed, samples.size() - dropped);
    if (dropped > 0) Metrics::bump(metrics_.samples_dropped, dropped);
}

void EventLoop::handle_accept() {
    // Edge-triggered: drain the whole accept queue or later connections stall.
    for (;;) {
        sockaddr_in peer{};
        socklen_t len = sizeof(peer);
        const int fd = ::accept4(tcp_fd_, reinterpret_cast<sockaddr*>(&peer), &len,
                                 SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            if (errno == EINTR) continue;
            if (errno == EMFILE || errno == ENFILE) {
                // Out of descriptors. Stop accepting this round; the kernel
                // keeps the pending connections queued for the next wakeup.
                Metrics::bump(metrics_.conns_rejected);
                break;
            }
            break;
        }

        if (static_cast<int>(conns_.size()) >= cfg_.max_connections) {
            Metrics::bump(metrics_.conns_rejected);
            ::close(fd);
            continue;
        }

        int one = 1;
        // Counters are small and latency-sensitive; Nagle would batch them into
        // 40ms stalls for no benefit.
        ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

        epoll_event ev{};
        ev.events = EPOLLIN | EPOLLET | EPOLLRDHUP;
        ev.data.fd = fd;
        if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, fd, &ev) != 0) {
            ::close(fd);
            continue;
        }

        conns_.emplace(fd, std::make_unique<Connection>(fd, cfg_.framing, cfg_.max_carry_bytes,
                                                        peer_name(peer)));
        Metrics::bump(metrics_.conns_accepted);
    }
}

void EventLoop::handle_tcp_readable(int fd) {
    auto it = conns_.find(fd);
    if (it == conns_.end()) return;
    Connection& conn = *it->second;

    for (;;) {
        const ssize_t n = ::read(fd, read_buf_.data(), read_buf_.size());
        if (n > 0) {
            Metrics::bump(metrics_.tcp_bytes, static_cast<std::uint64_t>(n));
            scratch_.clear();
            const ParseStats before = parse_stats_;
            const bool ok = conn.parser.feed(std::string_view(read_buf_.data(),
                                                              static_cast<std::size_t>(n)),
                                             scratch_, parse_stats_);
            if (parse_stats_.errors > before.errors) {
                Metrics::bump(metrics_.parse_errors, parse_stats_.errors - before.errors);
            }
            publish(scratch_);
            if (!ok) {
                // Protocol violation: oversized frame or a peer that never
                // terminates a record.
                close_connection(fd);
                return;
            }
            // A short read means the socket buffer is drained for now, but with
            // edge-triggered epoll we still have to see EAGAIN to be sure, so
            // keep looping.
            continue;
        }
        if (n == 0) {  // orderly peer close
            close_connection(fd);
            return;
        }
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) return;  // fully drained
        close_connection(fd);  // ECONNRESET and friends
        return;
    }
}

void EventLoop::handle_udp_readable() {
    if (udp_fd_ < 0) return;
    for (;;) {
        sockaddr_in from{};
        socklen_t len = sizeof(from);
        const ssize_t n = ::recvfrom(udp_fd_, read_buf_.data(), read_buf_.size(), 0,
                                     reinterpret_cast<sockaddr*>(&from), &len);
        if (n > 0) {
            Metrics::bump(metrics_.udp_bytes, static_cast<std::uint64_t>(n));
            Metrics::bump(metrics_.udp_datagrams);
            scratch_.clear();
            const ParseStats before = parse_stats_;
            // Datagrams are self-delimiting, so no carry state and no
            // per-sender bookkeeping: that is the whole appeal of UDP here.
            parse_datagram(std::string_view(read_buf_.data(), static_cast<std::size_t>(n)),
                           scratch_, parse_stats_);
            if (parse_stats_.errors > before.errors) {
                Metrics::bump(metrics_.parse_errors, parse_stats_.errors - before.errors);
            }
            publish(scratch_);
            continue;
        }
        if (n < 0 && errno == EINTR) continue;
        break;  // EAGAIN: drained
    }
}

void EventLoop::close_connection(int fd) {
    ::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr);
    ::close(fd);
    conns_.erase(fd);
    Metrics::bump(metrics_.conns_closed);
}

void EventLoop::run() {
    running_ = true;
    epoll_event events[kMaxEvents];

    while (running_) {
        const int n = ::epoll_wait(epoll_fd_, events, kMaxEvents, 200);
        if (n < 0) {
            if (errno == EINTR) continue;
            last_error_ = errno_str("epoll_wait");
            break;
        }
        for (int i = 0; i < n && running_; ++i) {
            const int fd = events[i].data.fd;
            const std::uint32_t ev = events[i].events;

            if (fd == wake_fd_) {
                drain_wakeup();
                break;
            }
            if (fd == tcp_fd_) {
                handle_accept();
                continue;
            }
            if (fd == udp_fd_) {
                handle_udp_readable();
                continue;
            }
            // Read before acting on a hangup: a peer can shut down the write
            // side with data still queued, and dropping it would lose records.
            if (ev & (EPOLLIN | EPOLLRDHUP)) {
                handle_tcp_readable(fd);
                continue;
            }
            if (ev & (EPOLLERR | EPOLLHUP)) {
                close_connection(fd);
            }
        }
    }
}

}  // namespace signalrelay
