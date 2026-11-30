// SPDX-License-Identifier: MIT
#include "signalrelay/mpmc_ring.hpp"

#include <atomic>
#include <numeric>
#include <thread>
#include <unordered_set>
#include <vector>

#include "test_harness.hpp"

using signalrelay::MpmcRing;

SR_TEST(ring_rejects_non_power_of_two) {
    bool threw = false;
    try {
        MpmcRing<int> r(1000);
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    SR_CHECK(threw);
}

SR_TEST(ring_rejects_capacity_below_two) {
    bool threw = false;
    try {
        MpmcRing<int> r(1);
    } catch (const std::invalid_argument&) {
        threw = true;
    }
    SR_CHECK(threw);
}

SR_TEST(ring_is_fifo_single_threaded) {
    MpmcRing<int> r(8);
    for (int i = 0; i < 8; ++i) SR_CHECK(r.push(i));
    int out = -1;
    for (int i = 0; i < 8; ++i) {
        SR_CHECK(r.pop(out));
        SR_CHECK_EQ(out, i);
    }
    SR_CHECK(!r.pop(out));
}

SR_TEST(ring_reports_full_and_empty) {
    MpmcRing<int> r(4);
    SR_CHECK(r.push(1));
    SR_CHECK(r.push(2));
    SR_CHECK(r.push(3));
    SR_CHECK(r.push(4));
    SR_CHECK(!r.push(5));  // full: this is the drop signal the gateway counts
    int out = 0;
    SR_CHECK(r.pop(out));
    SR_CHECK_EQ(out, 1);
    SR_CHECK(r.push(5));  // a slot freed up
}

SR_TEST(ring_wraps_around_many_laps) {
    MpmcRing<int> r(4);
    int out = 0;
    for (int lap = 0; lap < 1000; ++lap) {
        SR_CHECK(r.push(lap));
        SR_CHECK(r.pop(out));
        SR_CHECK_EQ(out, lap);
    }
}

SR_TEST(ring_pop_bulk_respects_limit) {
    MpmcRing<int> r(16);
    for (int i = 0; i < 10; ++i) r.push(i);
    std::vector<int> got;
    const std::size_t n = r.pop_bulk(std::back_inserter(got), 4);
    SR_CHECK_EQ(n, static_cast<std::size_t>(4));
    SR_CHECK_EQ(got.size(), static_cast<std::size_t>(4));
    SR_CHECK_EQ(got[0], 0);
    SR_CHECK_EQ(got[3], 3);
    got.clear();
    SR_CHECK_EQ(r.pop_bulk(std::back_inserter(got), 100), static_cast<std::size_t>(6));
}

// The property that actually matters: under concurrency every pushed item is
// popped exactly once. Nothing lost, nothing duplicated.
SR_TEST(ring_mpmc_loses_nothing_and_duplicates_nothing) {
    constexpr int kProducers = 2;
    constexpr int kConsumers = 2;
    constexpr int kPerProducer = 20000;

    MpmcRing<int> ring(1024);
    std::atomic<bool> producers_done{false};
    std::atomic<int> produced{0};

    std::vector<std::vector<int>> consumed(kConsumers);
    std::vector<std::thread> threads;

    for (int p = 0; p < kProducers; ++p) {
        threads.emplace_back([&, p] {
            for (int i = 0; i < kPerProducer; ++i) {
                // Unique value per (producer, index) so duplicates are visible.
                const int value = p * kPerProducer + i;
                while (!ring.push(value)) std::this_thread::yield();
                produced.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }

    for (int c = 0; c < kConsumers; ++c) {
        threads.emplace_back([&, c] {
            auto& mine = consumed[static_cast<std::size_t>(c)];
            mine.reserve(kPerProducer);
            int value = 0;
            for (;;) {
                if (ring.pop(value)) {
                    mine.push_back(value);
                    continue;
                }
                if (producers_done.load(std::memory_order_acquire)) {
                    // One confirming pass: a producer may have pushed between
                    // our failed pop and reading the flag.
                    if (!ring.pop(value)) break;
                    mine.push_back(value);
                    continue;
                }
                std::this_thread::yield();
            }
        });
    }

    for (int p = 0; p < kProducers; ++p) threads[static_cast<std::size_t>(p)].join();
    producers_done.store(true, std::memory_order_release);
    for (int c = kProducers; c < kProducers + kConsumers; ++c) {
        threads[static_cast<std::size_t>(c)].join();
    }

    std::unordered_set<int> seen;
    std::size_t total = 0;
    bool duplicate = false;
    for (const auto& v : consumed) {
        total += v.size();
        for (int x : v) {
            if (!seen.insert(x).second) duplicate = true;
        }
    }

    SR_CHECK(!duplicate);
    SR_CHECK_EQ(total, static_cast<std::size_t>(kProducers * kPerProducer));
    SR_CHECK_EQ(seen.size(), static_cast<std::size_t>(kProducers * kPerProducer));
    SR_CHECK_EQ(produced.load(), kProducers * kPerProducer);
}

SR_TEST(ring_size_approx_tracks_occupancy) {
    MpmcRing<int> r(64);
    SR_CHECK_EQ(r.size_approx(), static_cast<std::size_t>(0));
    for (int i = 0; i < 10; ++i) r.push(i);
    SR_CHECK_EQ(r.size_approx(), static_cast<std::size_t>(10));
    int out = 0;
    r.pop(out);
    SR_CHECK_EQ(r.size_approx(), static_cast<std::size_t>(9));
    SR_CHECK_EQ(r.capacity(), static_cast<std::size_t>(64));
}
