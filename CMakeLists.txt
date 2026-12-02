# ==============================================================================
# DeviceHub Build Configuration (CMake)
#
# Targets:
#   1. devicehub_server : Main dual-protocol gateway powered by Sogou Workflow.
#   2. devicehub_bench  : Standalone multi-threaded raw-socket load generator.
#   3. devicehub_tests  : GoogleTest unit test suite (run via `ctest`).
# ==============================================================================

cmake_minimum_required(VERSION 3.10)
project(devicehub LANGUAGES CXX)

# Enforce C++14 (required by GoogleTest 1.14+ and fully compatible with Workflow).
set(CMAKE_CXX_STANDARD 14)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Point to the pre-built Sogou Workflow headers (_include) and libraries (_lib).
set(WORKFLOW_ROOT "/home/yihaowen/projects/workflow")
include_directories("${WORKFLOW_ROOT}/_include")
include_directories("${CMAKE_CURRENT_SOURCE_DIR}/src")
link_directories("${WORKFLOW_ROOT}/_lib")

# Embed runtime shared library search path (RPATH) so binaries run directly.
set(CMAKE_BUILD_RPATH "${WORKFLOW_ROOT}/_lib")

# ------------------------------------------------------------------------------
# Target 1: devicehub_server
# ------------------------------------------------------------------------------
add_executable(devicehub_server
    src/DeviceMessage.h
    src/DeviceMessage.cpp
    src/DeviceManager.h
    src/DeviceManager.cpp
    src/RateLimiter.h
    src/RateLimiter.cpp
    src/TelemetryLogger.h
    src/TelemetryLogger.cpp
    src/HttpAdmin.h
    src/HttpAdmin.cpp
    src/server.cpp
)
target_link_libraries(devicehub_server workflow ssl crypto pthread)

# ------------------------------------------------------------------------------
# Target 2: devicehub_bench
# ------------------------------------------------------------------------------
add_executable(devicehub_bench
    src/DeviceMessage.h
    src/DeviceMessage.cpp
    src/bench.cpp
)
target_link_libraries(devicehub_bench workflow ssl crypto pthread)

# ------------------------------------------------------------------------------
# Target 3: devicehub_tests (GoogleTest + CTest)
# ------------------------------------------------------------------------------
enable_testing()
find_package(GTest REQUIRED)

add_executable(devicehub_tests
    tests/unit_tests.cpp
    src/DeviceMessage.cpp
    src/DeviceManager.cpp
    src/RateLimiter.cpp
)
target_link_libraries(devicehub_tests
    GTest::gtest_main
    workflow ssl crypto pthread
)

include(GoogleTest)
gtest_discover_tests(devicehub_tests)
