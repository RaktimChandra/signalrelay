// SPDX-License-Identifier: MIT
#include <cstdio>

#include "test_harness.hpp"

int main(int argc, char** argv) {
    const char* filter = (argc > 1) ? argv[1] : "";
    std::fprintf(stderr, "signalrelay test suite%s%s\n\n", *filter ? " -- filter: " : "",
                 filter);
    return sr_test::run_all(filter);
}
