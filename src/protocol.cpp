// SPDX-License-Identifier: MIT
#include "signalrelay/protocol.hpp"

#include <charconv>
#include <cstring>
#include <cstdio>

namespace signalrelay {
namespace {

// Copies src into a fixed char array, NUL terminating and reporting truncation.
bool copy_field(char* dest, std::size_t cap, std::string_view src, ParseStats& stats) {
    if (src.empty()) return false;
    if (src.size() >= cap) {
        std::memcpy(dest, src.data(), cap - 1);
        dest[cap - 1] = '\0';
        ++stats.truncated_fields;
        return true;  // truncated but usable; a long element id is not fatal
    }
    std::memcpy(dest, src.data(), src.size());
    dest[src.size()] = '\0';
    return true;
}

std::string_view trim(std::string_view s) {
    while (!s.empty() && (s.front() == ' ' || s.front() == '\t' || s.front() == '\r')) {
        s.remove_prefix(1);
    }
    while (!s.empty() && (s.back() == ' ' || s.back() == '\t' || s.back() == '\r')) {
        s.remove_suffix(1);
    }
    return s;
}

// Splits on single spaces, tolerating runs of whitespace.
bool next_token(std::string_view& rest, std::string_view& tok) {
    while (!rest.empty() && (rest.front() == ' ' || rest.front() == '\t')) {
        rest.remove_prefix(1);
    }
    if (rest.empty()) return false;
    const std::size_t end = rest.find_first_of(" \t");
    if (end == std::string_view::npos) {
        tok = rest;
        rest = {};
    } else {
        tok = rest.substr(0, end);
        rest.remove_prefix(end);
    }
    return true;
}

}  // namespace

bool parse_line(std::string_view line, Sample& out, ParseStats& stats) {
    line = trim(line);
    if (line.empty() || line.front() == '#') return false;  // blank or comment

    std::string_view rest = line;
    std::string_view id, counter, value_tok, ts_tok;

    if (!next_token(rest, id) || !next_token(rest, counter) ||
        !next_token(rest, value_tok) || !next_token(rest, ts_tok)) {
        ++stats.errors;
        return false;
    }

    Sample s{};
    if (!copy_field(s.element_id, Sample::kMaxId, id, stats) ||
        !copy_field(s.counter, Sample::kMaxCounter, counter, stats)) {
        ++stats.errors;
        return false;
    }

    // from_chars for the double keeps this allocation free and locale
    // independent, which strtod is not.
    double value = 0.0;
    auto vr = std::from_chars(value_tok.data(), value_tok.data() + value_tok.size(), value);
    if (vr.ec != std::errc{} || vr.ptr != value_tok.data() + value_tok.size()) {
        ++stats.errors;
        return false;
    }

    std::int64_t ts = 0;
    auto tr = std::from_chars(ts_tok.data(), ts_tok.data() + ts_tok.size(), ts);
    if (tr.ec != std::errc{} || tr.ptr != ts_tok.data() + ts_tok.size() || ts < 0) {
        ++stats.errors;
        return false;
    }

    s.value = value;
    s.epoch_ms = ts;
    out = s;
    ++stats.records;
    return true;
}

std::size_t parse_datagram(std::string_view datagram, std::vector<Sample>& out,
                           ParseStats& stats) {
    std::size_t appended = 0;
    std::size_t pos = 0;
    while (pos <= datagram.size()) {
        const std::size_t nl = datagram.find('\n', pos);
        const std::string_view line = (nl == std::string_view::npos)
                                          ? datagram.substr(pos)
                                          : datagram.substr(pos, nl - pos);
        Sample s{};
        if (parse_line(line, s, stats)) {
            out.push_back(s);
            ++appended;
        }
        if (nl == std::string_view::npos) break;
        pos = nl + 1;
    }
    return appended;
}

bool StreamParser::feed(std::string_view chunk, std::vector<Sample>& out, ParseStats& stats) {
    carry_.append(chunk.data(), chunk.size());
    const bool ok = (framing_ == Framing::kLine) ? feed_lines(out, stats)
                                                 : feed_length_prefixed(out, stats);
    if (!ok) return false;
    // A peer that never terminates a record would otherwise grow carry_ without
    // bound. Treat that as a protocol violation rather than absorbing it.
    return carry_.size() <= max_carry_;
}

bool StreamParser::feed_lines(std::vector<Sample>& out, ParseStats& stats) {
    std::size_t consumed = 0;
    for (;;) {
        const std::size_t nl = carry_.find('\n', consumed);
        if (nl == std::string::npos) break;
        const std::string_view line(carry_.data() + consumed, nl - consumed);
        Sample s{};
        if (parse_line(line, s, stats)) out.push_back(s);
        consumed = nl + 1;
    }
    if (consumed > 0) carry_.erase(0, consumed);
    return true;
}

bool StreamParser::feed_length_prefixed(std::vector<Sample>& out, ParseStats& stats) {
    std::size_t consumed = 0;
    for (;;) {
        if (carry_.size() - consumed < 4) break;
        const auto* p = reinterpret_cast<const unsigned char*>(carry_.data() + consumed);
        const std::uint32_t len = (static_cast<std::uint32_t>(p[0]) << 24) |
                                  (static_cast<std::uint32_t>(p[1]) << 16) |
                                  (static_cast<std::uint32_t>(p[2]) << 8) |
                                  static_cast<std::uint32_t>(p[3]);
        if (len > max_carry_) {
            ++stats.errors;
            return false;  // absurd frame length: drop the connection
        }
        if (carry_.size() - consumed - 4 < len) break;  // frame still in flight
        const std::string_view body(carry_.data() + consumed + 4, len);
        parse_datagram(body, out, stats);
        consumed += 4 + len;
    }
    if (consumed > 0) carry_.erase(0, consumed);
    return true;
}

std::string to_line(const Sample& s) {
    char buf[192];
    const int n = std::snprintf(buf, sizeof(buf), "%s %s %.6f %lld", s.element_id, s.counter,
                                s.value, static_cast<long long>(s.epoch_ms));
    if (n <= 0) return {};
    return std::string(buf, static_cast<std::size_t>(n < static_cast<int>(sizeof(buf))
                                                         ? n
                                                         : static_cast<int>(sizeof(buf)) - 1));
}

}  // namespace signalrelay
