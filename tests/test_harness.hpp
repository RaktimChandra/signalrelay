// SPDX-License-Identifier: MIT
//
// A ~70 line test harness. GoogleTest would be the obvious choice, but keeping
// the test build dependency free means `cmake && ctest` works on any box with a
// compiler, which is worth more here than fixtures and matchers.

#ifndef SIGNALRELAY_TEST_HARNESS_HPP
#define SIGNALRELAY_TEST_HARNESS_HPP

#include <cstdio>
#include <cstdlib>
#include <functional>
#include <string>
#include <vector>

namespace sr_test {

struct TestCase {
    std::string name;
    std::function<void()> fn;
};

inline std::vector<TestCase>& registry() {
    static std::vector<TestCase> r;
    return r;
}

inline int& failures() {
    static int f = 0;
    return f;
}

inline std::string& current() {
    static std::string c;
    return c;
}

struct Registrar {
    Registrar(const char* name, std::function<void()> fn) {
        registry().push_back({name, std::move(fn)});
    }
};

inline void fail(const char* file, int line, const std::string& msg) {
    ++failures();
    std::fprintf(stderr, "  FAIL %s\n    at %s:%d\n    %s\n", current().c_str(), file, line,
                 msg.c_str());
}

inline int run_all(const char* filter) {
    int passed = 0;
    for (auto& tc : registry()) {
        if (filter && *filter && tc.name.find(filter) == std::string::npos) continue;
        current() = tc.name;
        const int before = failures();
        try {
            tc.fn();
        } catch (const std::exception& e) {
            fail(__FILE__, __LINE__, std::string("threw: ") + e.what());
        } catch (...) {
            fail(__FILE__, __LINE__, "threw a non-exception");
        }
        if (failures() == before) {
            std::fprintf(stderr, "  ok   %s\n", tc.name.c_str());
            ++passed;
        }
    }
    std::fprintf(stderr, "\n%d passed, %d failed\n", passed, failures());
    return failures() == 0 ? 0 : 1;
}

}  // namespace sr_test

#define SR_TEST(name)                                                    \
    static void name();                                                  \
    static ::sr_test::Registrar sr_reg_##name(#name, name);              \
    static void name()

#define SR_CHECK(cond)                                                            \
    do {                                                                          \
        if (!(cond)) ::sr_test::fail(__FILE__, __LINE__, "expected: " #cond);     \
    } while (0)

#define SR_CHECK_EQ(a, b)                                                               \
    do {                                                                                \
        const auto sr_a_ = (a);                                                         \
        const auto sr_b_ = (b);                                                         \
        if (!(sr_a_ == sr_b_)) {                                                        \
            ::sr_test::fail(__FILE__, __LINE__,                                         \
                            std::string(#a " == " #b " -- left=") +                     \
                                std::to_string(sr_a_) + " right=" + std::to_string(sr_b_)); \
        }                                                                               \
    } while (0)

#define SR_CHECK_STREQ(a, b)                                                       \
    do {                                                                           \
        const std::string sr_a_((a));                                              \
        const std::string sr_b_((b));                                              \
        if (sr_a_ != sr_b_) {                                                      \
            ::sr_test::fail(__FILE__, __LINE__, std::string(#a " == " #b " -- left=\"") + \
                                                    sr_a_ + "\" right=\"" + sr_b_ + "\""); \
        }                                                                          \
    } while (0)

#define SR_CHECK_NEAR(a, b, tol)                                                   \
    do {                                                                           \
        const double sr_a_ = static_cast<double>(a);                               \
        const double sr_b_ = static_cast<double>(b);                               \
        const double sr_d_ = sr_a_ > sr_b_ ? sr_a_ - sr_b_ : sr_b_ - sr_a_;        \
        if (sr_d_ > (tol)) {                                                       \
            ::sr_test::fail(__FILE__, __LINE__, std::string(#a " near " #b " -- left=") + \
                                                    std::to_string(sr_a_) + " right=" +   \
                                                    std::to_string(sr_b_));               \
        }                                                                          \
    } while (0)

#endif  // SIGNALRELAY_TEST_HARNESS_HPP
