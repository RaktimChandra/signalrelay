cmake_minimum_required(VERSION 3.16)
project(signalrelay LANGUAGES CXX VERSION 0.1.0)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
endif()

if(NOT UNIX OR APPLE)
  message(WARNING
    "signalrelay uses epoll and eventfd, so it targets Linux. "
    "On other platforms the event loop will not build.")
endif()

find_package(Threads REQUIRED)

add_library(signalrelay_core
  src/protocol.cpp
  src/metrics.cpp
  src/event_loop.cpp
  src/worker_pool.cpp
  src/sinks/sinks.cpp
)
target_include_directories(signalrelay_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(signalrelay_core PUBLIC Threads::Threads)
target_compile_options(signalrelay_core PRIVATE
  -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wsign-conversion
)

add_executable(signalrelay src/main.cpp)
target_link_libraries(signalrelay PRIVATE signalrelay_core)
target_compile_options(signalrelay PRIVATE -Wall -Wextra -Wpedantic)

add_executable(loadgen bench/loadgen.cpp)
target_link_libraries(loadgen PRIVATE Threads::Threads)
target_compile_options(loadgen PRIVATE -Wall -Wextra -Wpedantic)

# --- tests -------------------------------------------------------------------
option(SIGNALRELAY_BUILD_TESTS "Build the test suite" ON)

if(SIGNALRELAY_BUILD_TESTS)
  enable_testing()
  add_executable(signalrelay_tests
    tests/test_main.cpp
    tests/test_mpmc_ring.cpp
    tests/test_protocol.cpp
    tests/test_integration.cpp
  )
  target_include_directories(signalrelay_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/tests)
  target_link_libraries(signalrelay_tests PRIVATE signalrelay_core)
  target_compile_options(signalrelay_tests PRIVATE -Wall -Wextra -Wpedantic)

  add_test(NAME unit_and_integration COMMAND signalrelay_tests)
  set_tests_properties(unit_and_integration PROPERTIES TIMEOUT 120)
endif()

# --- sanitiser build ---------------------------------------------------------
# A lock-free queue that has not been run under TSan is a lock-free queue that
# does not work yet. -DSIGNALRELAY_SANITIZE=thread|address
set(SIGNALRELAY_SANITIZE "" CACHE STRING "thread | address | undefined")
if(SIGNALRELAY_SANITIZE)
  message(STATUS "Building with -fsanitize=${SIGNALRELAY_SANITIZE}")
  foreach(tgt signalrelay_core signalrelay loadgen)
    target_compile_options(${tgt} PRIVATE -fsanitize=${SIGNALRELAY_SANITIZE} -g -O1
                                          -fno-omit-frame-pointer)
    target_link_options(${tgt} PRIVATE -fsanitize=${SIGNALRELAY_SANITIZE})
  endforeach()
  if(SIGNALRELAY_BUILD_TESTS)
    target_compile_options(signalrelay_tests PRIVATE -fsanitize=${SIGNALRELAY_SANITIZE} -g -O1
                                                     -fno-omit-frame-pointer)
    target_link_options(signalrelay_tests PRIVATE -fsanitize=${SIGNALRELAY_SANITIZE})
  endif()
endif()
