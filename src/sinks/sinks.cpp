// SPDX-License-Identifier: MIT
#include "signalrelay/sink.hpp"

#include <cstring>
#include <stdexcept>

namespace signalrelay {

std::size_t StdoutSink::write(std::span<const Sample> batch) {
    // Build the whole batch into one buffer, then one fwrite. Per-sample
    // fprintf under a lock is the classic way to make a fast ingest path slow.
    std::string buf;
    buf.reserve(batch.size() * 72);
    for (const auto& s : batch) {
        buf += to_line(s);
        buf += '\n';
    }
    std::lock_guard<std::mutex> lk(mu_);
    const std::size_t n = std::fwrite(buf.data(), 1, buf.size(), stdout);
    return n == buf.size() ? batch.size() : 0;
}

void StdoutSink::flush() {
    std::lock_guard<std::mutex> lk(mu_);
    std::fflush(stdout);
}

NdjsonSink::NdjsonSink(std::string path, std::uint64_t max_bytes)
    : path_(std::move(path)), max_bytes_(max_bytes) {
    fp_ = std::fopen(path_.c_str(), "ab");
}

NdjsonSink::~NdjsonSink() {
    if (fp_) {
        std::fflush(fp_);
        std::fclose(fp_);
    }
}

void NdjsonSink::rotate_locked() {
    if (!fp_) return;
    std::fflush(fp_);
    std::fclose(fp_);
    const std::string rotated = path_ + "." + std::to_string(++rotations_);
    std::rename(path_.c_str(), rotated.c_str());
    fp_ = std::fopen(path_.c_str(), "ab");
    written_bytes_ = 0;
}

std::size_t NdjsonSink::write(std::span<const Sample> batch) {
    std::string buf;
    buf.reserve(batch.size() * 112);
    char num[40];
    for (const auto& s : batch) {
        buf += "{\"element_id\":\"";
        buf += s.element_id;
        buf += "\",\"counter\":\"";
        buf += s.counter;
        buf += "\",\"value\":";
        std::snprintf(num, sizeof(num), "%.6f", s.value);
        buf += num;
        buf += ",\"epoch_ms\":";
        std::snprintf(num, sizeof(num), "%lld", static_cast<long long>(s.epoch_ms));
        buf += num;
        buf += "}\n";
    }

    std::lock_guard<std::mutex> lk(mu_);
    if (!fp_) return 0;
    const std::size_t n = std::fwrite(buf.data(), 1, buf.size(), fp_);
    written_bytes_ += n;
    if (max_bytes_ > 0 && written_bytes_ >= max_bytes_) rotate_locked();
    return n == buf.size() ? batch.size() : 0;
}

void NdjsonSink::flush() {
    std::lock_guard<std::mutex> lk(mu_);
    if (fp_) std::fflush(fp_);
}

// spec forms:  "counting" | "stdout" | "ndjson:<path>[:<max_mib>]"
std::unique_ptr<Sink> make_sink(const std::string& spec) {
    if (spec == "counting") return std::make_unique<CountingSink>();
    if (spec == "stdout") return std::make_unique<StdoutSink>();
    if (spec.rfind("ndjson:", 0) == 0) {
        const std::string rest = spec.substr(7);
        const std::size_t colon = rest.rfind(':');
        std::string path = rest;
        std::uint64_t max_bytes = 0;
        // Only treat a trailing ":<digits>" as the rotation size, so that a
        // Windows-style path or a colon in a directory name is not eaten.
        if (colon != std::string::npos && colon + 1 < rest.size() &&
            rest.find_first_not_of("0123456789", colon + 1) == std::string::npos) {
            path = rest.substr(0, colon);
            max_bytes = std::stoull(rest.substr(colon + 1)) * 1024ull * 1024ull;
        }
        if (path.empty()) throw std::invalid_argument("ndjson sink needs a path");
        return std::make_unique<NdjsonSink>(path, max_bytes);
    }
    throw std::invalid_argument("unknown sink spec: " + spec);
}

}  // namespace signalrelay
