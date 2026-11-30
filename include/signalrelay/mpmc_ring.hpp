// SPDX-License-Identifier: MIT
//
// Bounded lock-free multi-producer / multi-consumer ring buffer.
//
// This is the hand-off point between the network threads (producers, running
// the epoll event loops) and the worker threads (consumers, draining into a
// sink). It is bounded on purpose: an unbounded queue in an ingest path just
// converts a throughput problem into an out-of-memory problem. When the ring
// is full, push() fails and the caller records a drop, which makes
// backpressure observable instead of fatal.
//
// Algorithm: Dmitry Vyukov's bounded MPMC queue. Each cell carries a sequence
// number that encodes whose turn it is. Producers and consumers claim a slot
// with a CAS on a shared position counter, then publish via a release store on
// the cell's sequence. No mutexes, no allocation after construction.

#ifndef SIGNALRELAY_MPMC_RING_HPP
#define SIGNALRELAY_MPMC_RING_HPP

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <new>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace signalrelay {

// Cache line size used to pad the hot atomics apart. std::hardware_destructive_
// interference_size is not available everywhere, so pin it at 64 bytes, which is
// correct on x86-64 and aarch64.
inline constexpr std::size_t kCacheLine = 64;

template <typename T>
class MpmcRing {
    static_assert(std::is_nothrow_move_assignable_v<T> || std::is_copy_assignable_v<T>,
                  "T must be assignable into a preallocated cell");

public:
    // capacity must be a power of two and at least 2, so that the index mask
    // is a single AND and sequence wraparound stays exact.
    explicit MpmcRing(std::size_t capacity)
        : capacity_(capacity), mask_(capacity - 1), cells_(nullptr) {
        if (capacity < 2 || (capacity & (capacity - 1)) != 0) {
            throw std::invalid_argument("MpmcRing capacity must be a power of two >= 2");
        }
        cells_ = new Cell[capacity];
        for (std::size_t i = 0; i < capacity; ++i) {
            cells_[i].seq.store(i, std::memory_order_relaxed);
        }
        enqueue_pos_.store(0, std::memory_order_relaxed);
        dequeue_pos_.store(0, std::memory_order_relaxed);
    }

    ~MpmcRing() { delete[] cells_; }

    MpmcRing(const MpmcRing&) = delete;
    MpmcRing& operator=(const MpmcRing&) = delete;

    // Returns false if the ring is full. Never blocks.
    bool push(T value) {
        Cell* cell;
        std::size_t pos = enqueue_pos_.load(std::memory_order_relaxed);
        for (;;) {
            cell = &cells_[pos & mask_];
            const std::size_t seq = cell->seq.load(std::memory_order_acquire);
            const std::intptr_t diff =
                static_cast<std::intptr_t>(seq) - static_cast<std::intptr_t>(pos);
            if (diff == 0) {
                // Slot is ours to claim if nobody beats us to the counter.
                if (enqueue_pos_.compare_exchange_weak(pos, pos + 1,
                                                       std::memory_order_relaxed)) {
                    break;
                }
            } else if (diff < 0) {
                return false;  // full: consumer has not caught up to this lap
            } else {
                pos = enqueue_pos_.load(std::memory_order_relaxed);
            }
        }
        cell->data = std::move(value);
        cell->seq.store(pos + 1, std::memory_order_release);
        return true;
    }

    // Returns false if the ring is empty. Never blocks.
    bool pop(T& out) {
        Cell* cell;
        std::size_t pos = dequeue_pos_.load(std::memory_order_relaxed);
        for (;;) {
            cell = &cells_[pos & mask_];
            const std::size_t seq = cell->seq.load(std::memory_order_acquire);
            const std::intptr_t diff = static_cast<std::intptr_t>(seq) -
                                       static_cast<std::intptr_t>(pos + 1);
            if (diff == 0) {
                if (dequeue_pos_.compare_exchange_weak(pos, pos + 1,
                                                       std::memory_order_relaxed)) {
                    break;
                }
            } else if (diff < 0) {
                return false;  // empty
            } else {
                pos = dequeue_pos_.load(std::memory_order_relaxed);
            }
        }
        out = std::move(cell->data);
        cell->seq.store(pos + mask_ + 1, std::memory_order_release);
        return true;
    }

    // Drains up to max_items into a caller-supplied buffer. Batching the drain
    // is what keeps the sink efficient: one flush per batch instead of per
    // sample. Returns the number of items written.
    template <typename OutIt>
    std::size_t pop_bulk(OutIt dest, std::size_t max_items) {
        std::size_t n = 0;
        T item;
        while (n < max_items && pop(item)) {
            *dest++ = std::move(item);
            ++n;
        }
        return n;
    }

    std::size_t capacity() const noexcept { return capacity_; }

    // Approximate occupancy. Both counters move under concurrency, so this is a
    // monitoring aid, never a correctness input.
    std::size_t size_approx() const noexcept {
        const std::size_t enq = enqueue_pos_.load(std::memory_order_relaxed);
        const std::size_t deq = dequeue_pos_.load(std::memory_order_relaxed);
        return enq > deq ? enq - deq : 0;
    }

private:
    struct alignas(kCacheLine) Cell {
        std::atomic<std::size_t> seq{0};
        T data{};
    };

    const std::size_t capacity_;
    const std::size_t mask_;
    Cell* cells_;

    // Keep the two contended counters on separate cache lines; sharing one line
    // here costs roughly half the throughput under 2 producers + 2 consumers.
    alignas(kCacheLine) std::atomic<std::size_t> enqueue_pos_{0};
    alignas(kCacheLine) std::atomic<std::size_t> dequeue_pos_{0};
    char pad_[kCacheLine]{};
};

}  // namespace signalrelay

#endif  // SIGNALRELAY_MPMC_RING_HPP
