// SPDX-License-Identifier: MIT
//
// Sinks are where a drained batch of samples lands.
//
// The interface takes a whole batch, never a single sample. That is the point:
// the expensive downstream operations in this shape of system -- a PostgreSQL
// COPY, a Kafka produce, an fsync -- all amortise across a batch and all fall
// apart if called per record. Worker threads therefore drain the ring in bulk
// and hand the batch over once.
//
// Implementations here are the ones with no external dependency:
//   CountingSink  -- counts only; used by the benchmark to measure the ingest
//                    path in isolation from any I/O
//   StdoutSink    -- line protocol to stdout, for eyeballing a live feed
//   NdjsonSink    -- newline-delimited JSON to a file, with size-based rotation
//
// Adapters that need a client library (PostgreSQL COPY, Kafka) implement this
// same interface; see docs/SINKS.md for the contract they must honour.

#ifndef SIGNALRELAY_SINK_HPP
#define SIGNALRELAY_SINK_HPP

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <mutex>
#include <span>
#include <string>

#include "signalrelay/protocol.hpp"

namespace signalrelay {

class Sink {
public:
    virtual ~Sink() = default;

    // Writes a batch. Must be safe to call from several worker threads at once.
    // Returns the number of samples durably handed downstream; a short count
    // tells the caller to record sink errors.
    virtual std::size_t write(std::span<const Sample> batch) = 0;

    // Called on shutdown and on the flush interval.
    virtual void flush() {}

    virtual const char* name() const noexcept = 0;
};

class CountingSink final : public Sink {
public:
    std::size_t write(std::span<const Sample> batch) override {
        count_.fetch_add(batch.size(), std::memory_order_relaxed);
        // Touch the payload so the optimiser cannot delete the batch entirely,
        // which would make the benchmark measure nothing.
        double acc = 0.0;
        for (const auto& s : batch) acc += s.value;
        checksum_.fetch_add(static_cast<std::uint64_t>(acc), std::memory_order_relaxed);
        return batch.size();
    }
    const char* name() const noexcept override { return "counting"; }
    std::uint64_t count() const noexcept { return count_.load(std::memory_order_relaxed); }

private:
    std::atomic<std::uint64_t> count_{0};
    std::atomic<std::uint64_t> checksum_{0};
};

class StdoutSink final : public Sink {
public:
    std::size_t write(std::span<const Sample> batch) override;
    void flush() override;
    const char* name() const noexcept override { return "stdout"; }

private:
    std::mutex mu_;
};

class NdjsonSink final : public Sink {
public:
    // max_bytes == 0 disables rotation.
    explicit NdjsonSink(std::string path, std::uint64_t max_bytes = 0);
    ~NdjsonSink() override;

    std::size_t write(std::span<const Sample> batch) override;
    void flush() override;
    const char* name() const noexcept override { return "ndjson"; }

    bool ok() const noexcept { return fp_ != nullptr; }

private:
    void rotate_locked();

    std::mutex mu_;
    std::string path_;
    std::uint64_t max_bytes_;
    std::uint64_t written_bytes_{0};
    unsigned rotations_{0};
    std::FILE* fp_{nullptr};
};

std::unique_ptr<Sink> make_sink(const std::string& spec);

}  // namespace signalrelay

#endif  // SIGNALRELAY_SINK_HPP
