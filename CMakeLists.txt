# ==============================================================================
# DeviceHub Build Configuration (CMake)
#
# Targets:
#   1. devicehub_server : Main dual-protocol gateway powered by Sogou Workflow.
#   2. devicehub_bench  : Standalone multi-threaded raw-socket load generator.
#   3. devicehub_tests  : GoogleTest unit test suite (run via `ctest`).
#
# Locating Sogou Workflow (checked in order):
#   1. -DWORKFLOW_ROOT=/path/to/workflow  (CMake cache variable)
#   2. WORKFLOW_ROOT=/path/to/workflow    (environment variable)
#   3. ../workflow                        (sibling checkout next to DeviceHub)
#   4. System-installed headers/libs      (e.g. /usr/local or distro package)
# ==============================================================================

cmake_minimum_required(VERSION 3.10)
project(devicehub LANGUAGES CXX)

# Enforce C++14 (required by GoogleTest 1.14+ and fully compatible with Workflow).
set(CMAKE_CXX_STANDARD 14)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# ------------------------------------------------------------------------------
# Dependencies: Threads, OpenSSL, and Sogou C++ Workflow
# ------------------------------------------------------------------------------
find_package(Threads REQUIRED)
find_package(OpenSSL REQUIRED)

set(WORKFLOW_ROOT "" CACHE PATH "Path to Sogou Workflow root containing _include and _lib")

if(NOT WORKFLOW_ROOT AND DEFINED ENV{WORKFLOW_ROOT} AND NOT "$ENV{WORKFLOW_ROOT}" STREQUAL "")
    set(WORKFLOW_ROOT "$ENV{WORKFLOW_ROOT}")
endif()

if(NOT WORKFLOW_ROOT AND EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/../workflow/_include/workflow/WFServer.h")
    get_filename_component(WORKFLOW_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/../workflow" ABSOLUTE)
endif()

set(WORKFLOW_INCLUDE_HINTS "")
set(WORKFLOW_LIB_HINTS "")
if(WORKFLOW_ROOT)
    list(APPEND WORKFLOW_INCLUDE_HINTS "${WORKFLOW_ROOT}/_include" "${WORKFLOW_ROOT}/include")
    list(APPEND WORKFLOW_LIB_HINTS     "${WORKFLOW_ROOT}/_lib"     "${WORKFLOW_ROOT}/lib")
endif()

find_path(WORKFLOW_INCLUDE_DIR
    NAMES workflow/WFServer.h
    HINTS ${WORKFLOW_INCLUDE_HINTS}
)
find_library(WORKFLOW_LIBRARY
    NAMES workflow
    HINTS ${WORKFLOW_LIB_HINTS}
)

if(NOT WORKFLOW_INCLUDE_DIR OR NOT WORKFLOW_LIBRARY)
    message(FATAL_ERROR
        "Could not locate Sogou C++ Workflow headers or libworkflow.\n"
        "Please build Workflow and pass -DWORKFLOW_ROOT=/path/to/workflow "
        "(or install it into a standard system prefix).")
endif()

get_filename_component(WORKFLOW_LIB_DIR "${WORKFLOW_LIBRARY}" DIRECTORY)
message(STATUS "Found Sogou Workflow include: ${WORKFLOW_INCLUDE_DIR}")
message(STATUS "Found Sogou Workflow library: ${WORKFLOW_LIBRARY}")

# Create an imported interface target for clean target-scoped dependency wiring.
add_library(devicehub_deps INTERFACE)
target_include_directories(devicehub_deps INTERFACE
    "${CMAKE_CURRENT_SOURCE_DIR}/src"
    "${WORKFLOW_INCLUDE_DIR}"
)
target_link_libraries(devicehub_deps INTERFACE
    "${WORKFLOW_LIBRARY}"
    OpenSSL::SSL
    OpenSSL::Crypto
    Threads::Threads
)

# Embed runtime RPATH so local builds execute without manually setting LD_LIBRARY_PATH.
set(CMAKE_BUILD_RPATH "${WORKFLOW_LIB_DIR}")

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
target_link_libraries(devicehub_server PRIVATE devicehub_deps)

# ------------------------------------------------------------------------------
# Target 2: devicehub_bench
# ------------------------------------------------------------------------------
add_executable(devicehub_bench
    src/DeviceMessage.h
    src/DeviceMessage.cpp
    src/bench.cpp
)
target_link_libraries(devicehub_bench PRIVATE devicehub_deps)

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
    src/HttpAdmin.cpp
    src/TelemetryLogger.cpp
)
target_link_libraries(devicehub_tests PRIVATE
    GTest::gtest_main
    devicehub_deps
)

include(GoogleTest)
gtest_discover_tests(devicehub_tests)

# Optional end-to-end regression suite (JSON escaping, /dev/full, RLIMIT_FSIZE
# short writes, restart semantics, and benchmark accounting).
find_package(Python3 COMPONENTS Interpreter QUIET)
if(Python3_FOUND)
    add_test(
        NAME E2ERegressionSuite
        COMMAND "${Python3_EXECUTABLE}"
                "${CMAKE_CURRENT_SOURCE_DIR}/tests/e2e_test.py"
                --server "$<TARGET_FILE:devicehub_server>"
                --bench  "$<TARGET_FILE:devicehub_bench>"
    )
    set_tests_properties(E2ERegressionSuite PROPERTIES TIMEOUT 30)
endif()
