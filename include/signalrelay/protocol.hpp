// SPDX-License-Identifier: MIT
//
// Wire protocol for telemetry counters arriving from network elements.
//
// Two framings are supported on the same parser, because real ingest paths of
// this kind always end up carrying both:
//
//   1. Line protocol  -- "<element-id> <counter> <value> <epoch-ms>\n"
//      Used over UDP (one datagram, one or more lines) and over TCP. Human
//      readable, which matters when you are debugging a probe at 3am.
//
//   2. Length-prefixed batch -- 4-byte big-endian length, then that many bytes
//      of line protocol. Used over TCP by senders that want to amortise
//      syscalls across hundreds of counters.
//
// The important property is that StreamParser is a *stream* parser: TCP gives
// no record boundaries, so a record can arrive split across two reads, and two
// records can arrive in one read. The parser keeps a carry buffer and only
// emits complete records.

#ifndef SIGNALRELAY_PROTOCOL_HPP
#define SIGNALRELAY_PROTOCOL_HPP

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace signalrelay {

// One telemetry counter reading. Kept to fixed-size fields so it can live in a
// preallocated ring cell without heap churn on the hot path.
struct Sample {
    static constexpr std::size_t kMaxId = 48;
    static constexpr std::size_t kMaxCounter = 48;

    char element_id[kMaxId]{};    // e.g. "gnb-00421" / "cell-00421-3"
    char counter[kMaxCounter]{};  // e.g. "prb_util_dl"
    double value{0.0};
    std::int64_t epoch_ms{0};

    std::string_view id_view() const noexcept { return {element_id}; }
    std::string_view counter_view() const noexcept { return {counter}; }
};

enum class Framing { kLine, kLengthPrefixed };

struct ParseStats {
    std::uint64_t records = 0;
    std::uint64_t errors = 0;
    std::uint64_t truncated_fields = 0;
};

// Parses a single line-protocol record. Returns false on malformed input.
// Exposed separately so it can be unit tested and reused by the UDP path,
// which has no stream state to carry.
bool parse_line(std::string_view line, Sample& out, ParseStats& stats);

// Parses a whole UDP datagram, which may hold several newline-separated
// records. Appends to out. Returns the number of records appended.
std::size_t parse_datagram(std::string_view datagram, std::vector<Sample>& out,
                           ParseStats& stats);

// Stateful parser for one TCP connection.
class StreamParser {
public:
    explicit StreamParser(Framing framing = Framing::kLine, std::size_t max_carry = 1u << 20)
        : framing_(framing), max_carry_(max_carry) {}

    // Feeds a chunk straight off the socket. Appends every complete record to
    // out and carries the remainder. Returns false if the peer has overflowed
    // the carry limit without ever terminating a record, which is a protocol
    // violation and should cost it the connection.
    bool feed(std::string_view chunk, std::vector<Sample>& out, ParseStats& stats);

    std::size_t carried() const noexcept { return carry_.size(); }
    void reset() noexcept { carry_.clear(); }
    Framing framing() const noexcept { return framing_; }

private:
    bool feed_lines(std::vector<Sample>& out, ParseStats& stats);
    bool feed_length_prefixed(std::vector<Sample>& out, ParseStats& stats);

    Framing framing_;
    std::size_t max_carry_;
    std::string carry_;
};

// Serialises a sample back to line protocol. Used by the load generator and
// the NDJSON sink's fallback path.
std::string to_line(const Sample& s);

}  // namespace signalrelay

#endif  // SIGNALRELAY_PROTOCOL_HPP
