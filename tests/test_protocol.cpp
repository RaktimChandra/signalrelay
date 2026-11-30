// SPDX-License-Identifier: MIT
#include "signalrelay/protocol.hpp"

#include <string>
#include <vector>

#include "test_harness.hpp"

using signalrelay::Framing;
using signalrelay::parse_datagram;
using signalrelay::parse_line;
using signalrelay::ParseStats;
using signalrelay::Sample;
using signalrelay::StreamParser;
using signalrelay::to_line;

SR_TEST(parse_line_accepts_a_well_formed_record) {
    ParseStats st{};
    Sample s{};
    SR_CHECK(parse_line("gnb-00421 prb_util_dl 0.8734 1764590400000", s, st));
    SR_CHECK_STREQ(s.element_id, "gnb-00421");
    SR_CHECK_STREQ(s.counter, "prb_util_dl");
    SR_CHECK_NEAR(s.value, 0.8734, 1e-9);
    SR_CHECK_EQ(s.epoch_ms, static_cast<std::int64_t>(1764590400000));
    SR_CHECK_EQ(st.records, static_cast<std::uint64_t>(1));
    SR_CHECK_EQ(st.errors, static_cast<std::uint64_t>(0));
}

SR_TEST(parse_line_tolerates_extra_whitespace_and_cr) {
    ParseStats st{};
    Sample s{};
    SR_CHECK(parse_line("  gnb-1   rsrp_avg   -97.5   1764590400001\r", s, st));
    SR_CHECK_STREQ(s.element_id, "gnb-1");
    SR_CHECK_NEAR(s.value, -97.5, 1e-9);
}

SR_TEST(parse_line_accepts_scientific_notation) {
    ParseStats st{};
    Sample s{};
    SR_CHECK(parse_line("gnb-1 bytes_dl 1.25e6 1764590400000", s, st));
    SR_CHECK_NEAR(s.value, 1250000.0, 1e-6);
}

SR_TEST(parse_line_skips_blanks_and_comments_without_counting_errors) {
    ParseStats st{};
    Sample s{};
    SR_CHECK(!parse_line("", s, st));
    SR_CHECK(!parse_line("   ", s, st));
    SR_CHECK(!parse_line("# a comment", s, st));
    SR_CHECK_EQ(st.errors, static_cast<std::uint64_t>(0));
}

SR_TEST(parse_line_rejects_malformed_records) {
    ParseStats st{};
    Sample s{};
    SR_CHECK(!parse_line("gnb-1 only three fields", s, st));      // value not numeric
    SR_CHECK(!parse_line("gnb-1 counter 0.5", s, st));            // missing timestamp
    SR_CHECK(!parse_line("gnb-1 counter abc 123", s, st));        // value not a number
    SR_CHECK(!parse_line("gnb-1 counter 0.5 notatime", s, st));   // timestamp not a number
    SR_CHECK(!parse_line("gnb-1 counter 0.5 -5", s, st));         // negative timestamp
    SR_CHECK(!parse_line("gnb-1 counter 0.5x 123", s, st));       // trailing junk on value
    SR_CHECK_EQ(st.errors, static_cast<std::uint64_t>(6));
    SR_CHECK_EQ(st.records, static_cast<std::uint64_t>(0));
}

SR_TEST(parse_line_truncates_an_overlong_field_without_overflowing) {
    ParseStats st{};
    Sample s{};
    const std::string long_id(200, 'x');
    SR_CHECK(parse_line(long_id + " c 1 1", s, st));
    SR_CHECK_EQ(std::string(s.element_id).size(), Sample::kMaxId - 1);
    SR_CHECK_EQ(st.truncated_fields, static_cast<std::uint64_t>(1));
}

SR_TEST(parse_datagram_reads_several_records) {
    ParseStats st{};
    std::vector<Sample> out;
    const std::size_t n = parse_datagram(
        "gnb-1 a 1.0 100\ngnb-2 b 2.0 200\ngnb-3 c 3.0 300\n", out, st);
    SR_CHECK_EQ(n, static_cast<std::size_t>(3));
    SR_CHECK_EQ(out.size(), static_cast<std::size_t>(3));
    SR_CHECK_STREQ(out[2].element_id, "gnb-3");
}

SR_TEST(parse_datagram_handles_a_missing_trailing_newline) {
    ParseStats st{};
    std::vector<Sample> out;
    SR_CHECK_EQ(parse_datagram("gnb-1 a 1.0 100\ngnb-2 b 2.0 200", out, st),
                static_cast<std::size_t>(2));
}

// The TCP case that breaks naive parsers: no record boundaries in the stream.
SR_TEST(stream_parser_reassembles_a_record_split_across_reads) {
    StreamParser p;
    ParseStats st{};
    std::vector<Sample> out;

    SR_CHECK(p.feed("gnb-00421 prb_ut", out, st));
    SR_CHECK_EQ(out.size(), static_cast<std::size_t>(0));  // nothing complete yet
    SR_CHECK(p.carried() > 0);

    SR_CHECK(p.feed("il_dl 0.87", out, st));
    SR_CHECK_EQ(out.size(), static_cast<std::size_t>(0));

    SR_CHECK(p.feed("34 1764590400000\n", out, st));
    SR_CHECK_EQ(out.size(), static_cast<std::size_t>(1));
    SR_CHECK_STREQ(out[0].counter, "prb_util_dl");
    SR_CHECK_NEAR(out[0].value, 0.8734, 1e-9);
    SR_CHECK_EQ(p.carried(), static_cast<std::size_t>(0));
}

SR_TEST(stream_parser_splits_one_read_holding_many_records) {
    StreamParser p;
    ParseStats st{};
    std::vector<Sample> out;
    SR_CHECK(p.feed("a x 1 1\nb y 2 2\nc z 3 3\n", out, st));
    SR_CHECK_EQ(out.size(), static_cast<std::size_t>(3));
}

SR_TEST(stream_parser_carries_a_partial_tail_after_complete_records) {
    StreamParser p;
    ParseStats st{};
    std::vector<Sample> out;
    SR_CHECK(p.feed("a x 1 1\nb y 2 2\npartial-el", out, st));
    SR_CHECK_EQ(out.size(), static_cast<std::size_t>(2));
    SR_CHECK_EQ(p.carried(), static_cast<std::size_t>(10));
    SR_CHECK(p.feed("em c 9 9\n", out, st));
    SR_CHECK_EQ(out.size(), static_cast<std::size_t>(3));
    SR_CHECK_STREQ(out[2].element_id, "partial-elem");
}

SR_TEST(stream_parser_survives_a_byte_at_a_time_feed) {
    StreamParser p;
    ParseStats st{};
    std::vector<Sample> out;
    const std::string record = "gnb-7 thp_dl 123.456 1764590400000\n";
    for (char c : record) {
        SR_CHECK(p.feed(std::string_view(&c, 1), out, st));
    }
    SR_CHECK_EQ(out.size(), static_cast<std::size_t>(1));
    SR_CHECK_NEAR(out[0].value, 123.456, 1e-9);
}

SR_TEST(stream_parser_rejects_a_peer_that_never_terminates_a_record) {
    StreamParser p(Framing::kLine, /*max_carry=*/64);
    ParseStats st{};
    std::vector<Sample> out;
    // 128 bytes with no newline: a protocol violation, not a slow sender.
    SR_CHECK(!p.feed(std::string(128, 'z'), out, st));
}

SR_TEST(stream_parser_reads_length_prefixed_frames) {
    StreamParser p(Framing::kLengthPrefixed);
    ParseStats st{};
    std::vector<Sample> out;

    const std::string body = "a x 1 1\nb y 2 2\n";
    std::string frame;
    frame.push_back(static_cast<char>((body.size() >> 24) & 0xFF));
    frame.push_back(static_cast<char>((body.size() >> 16) & 0xFF));
    frame.push_back(static_cast<char>((body.size() >> 8) & 0xFF));
    frame.push_back(static_cast<char>(body.size() & 0xFF));
    frame += body;

    // Split the frame mid-header to prove the length prefix itself is carried.
    SR_CHECK(p.feed(frame.substr(0, 2), out, st));
    SR_CHECK_EQ(out.size(), static_cast<std::size_t>(0));
    SR_CHECK(p.feed(frame.substr(2, 6), out, st));
    SR_CHECK_EQ(out.size(), static_cast<std::size_t>(0));  // body incomplete
    SR_CHECK(p.feed(frame.substr(8), out, st));
    SR_CHECK_EQ(out.size(), static_cast<std::size_t>(2));
}

SR_TEST(stream_parser_rejects_an_absurd_frame_length) {
    StreamParser p(Framing::kLengthPrefixed, /*max_carry=*/1024);
    ParseStats st{};
    std::vector<Sample> out;
    const std::string frame("\x7F\xFF\xFF\xFF", 4);  // ~2 GiB claimed
    SR_CHECK(!p.feed(frame, out, st));
}

SR_TEST(to_line_round_trips_through_the_parser) {
    Sample s{};
    std::snprintf(s.element_id, Sample::kMaxId, "%s", "cell-00421-3");
    std::snprintf(s.counter, Sample::kMaxCounter, "%s", "handover_fail_rate");
    s.value = 0.0421;
    s.epoch_ms = 1764590400123;

    ParseStats st{};
    Sample back{};
    SR_CHECK(parse_line(to_line(s), back, st));
    SR_CHECK_STREQ(back.element_id, s.element_id);
    SR_CHECK_STREQ(back.counter, s.counter);
    SR_CHECK_NEAR(back.value, s.value, 1e-9);
    SR_CHECK_EQ(back.epoch_ms, s.epoch_ms);
}
