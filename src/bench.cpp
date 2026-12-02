// =============================================================================
// bench.cpp - Standalone Multi-Threaded C++ Benchmark Client (devicehub_bench)
//
// Purpose:
//   This is a SEPARATE executable program from devicehub_server. It does NOT
//   run on Sogou Workflow; instead, it uses standard Linux blocking TCP sockets
//   and C++11 threads to simulate N concurrent hardware devices blasting
//   requests at devicehub_server (127.0.0.1:9000).
//
// Why write a C++ benchmark instead of using Python?
//   Python's interpreter overhead and GIL (Global Interpreter Lock) bottleneck
//   the client before the C++ server reaches saturation. A native multi-threaded
//   C++ client stresses the server accurately and measures true QPS & P99 latency.
//
// Usage:
//   ./devicehub_bench [num_clients] [requests_per_client]
//   Example: ./devicehub_bench 100 1000   (100 devices x 1,000 reqs = 100,000)
// =============================================================================

#include <arpa/inet.h>  // htons(), htonl(), ntohl(), inet_pton()
#include <netinet/in.h> // struct sockaddr_in
#include <stdio.h>
#include <stdlib.h>
#include <string.h>     // memset(), memcpy()
#include <sys/socket.h> // socket(), connect(), send(), recv()
#include <unistd.h>     // close()

#include <algorithm>    // std::sort() for percentile calculation
#include <atomic>       // std::atomic<int> for thread-safe failure counting
#include <chrono>       // High-resolution monotonic clock for latency timing
#include <string>
#include <thread>       // std::thread for concurrent simulated devices
#include <vector>

// Reuse protocol constants (FRAME_MAGIC, HEADER_SIZE, CMD_TELEMETRY) and
// checksum formula so client and server stay 100% wire-compatible.
#include "DeviceMessage.h"

using namespace devicehub;

// steady_clock is guaranteed to move forward monotonically (immune to wall-clock
// jumps such as NTP adjustments), making it the right choice for latency timing.
using Clock = std::chrono::steady_clock;

// -----------------------------------------------------------------------------
// connect_to_server
// Standard 3-step POSIX TCP client connection sequence:
//   1. socket()  -> allocate an IPv4 TCP socket file descriptor (fd)
//   2. sockaddr  -> populate target IPv4 address & big-endian port
//   3. connect() -> perform TCP 3-way handshake with devicehub_server
// Returns the connected socket fd (>= 0), or -1 on failure.
// -----------------------------------------------------------------------------
int connect_to_server(const char* ip, unsigned short port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr)); // Zero-initialize unused padding bytes
    addr.sin_family = AF_INET;      // IPv4
    addr.sin_port   = htons(port);  // Convert port to Network Byte Order
    inet_pton(AF_INET, ip, &addr.sin_addr);

    if (connect(fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

// -----------------------------------------------------------------------------
// send_all
// Loop until all `len` bytes have been handed off to the kernel send buffer,
// handling partial writes cleanly. Returns false if the peer closed / errored.
// -----------------------------------------------------------------------------
bool send_all(int fd, const uint8_t* data, size_t len) {
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = send(fd, data + sent, len - sent, 0);
        if (n <= 0) return false;
        sent += static_cast<size_t>(n);
    }
    return true;
}

// -----------------------------------------------------------------------------
// recv_exact
// Loop until exactly `len` bytes have been read from the TCP stream, handling
// TCP fragmentation cleanly. Returns false on EOF or socket error.
// -----------------------------------------------------------------------------
bool recv_exact(int fd, uint8_t* buf, size_t len) {
    size_t got = 0;
    while (got < len) {
        ssize_t n = recv(fd, buf + got, len - got, 0);
        if (n <= 0) return false;
        got += static_cast<size_t>(n);
    }
    return true;
}

// -----------------------------------------------------------------------------
// build_frame
// Serializes one complete wire frame (12-byte big-endian header + payload)
// into a contiguous byte vector matching DeviceMessage's wire format.
// -----------------------------------------------------------------------------
std::vector<uint8_t> build_frame(uint16_t cmd, const std::string& payload) {
    std::vector<uint8_t> frame(HEADER_SIZE + payload.size());

    uint16_t net_magic = htons(FRAME_MAGIC);
    uint16_t net_cmd   = htons(cmd);
    uint32_t net_len   = htonl(static_cast<uint32_t>(payload.size()));
    uint32_t net_crc   = htonl(DeviceMessage::calc_checksum(cmd, payload.data(), payload.size()));

    memcpy(frame.data() + 0, &net_magic, 2);
    memcpy(frame.data() + 2, &net_cmd,   2);
    memcpy(frame.data() + 4, &net_len,   4);
    memcpy(frame.data() + 8, &net_crc,   4);
    if (!payload.empty()) {
        memcpy(frame.data() + HEADER_SIZE, payload.data(), payload.size());
    }
    return frame;
}

int main(int argc, char* argv[]) {
    // Parse CLI arguments with sensible defaults: 100 clients x 1,000 reqs.
    int clients  = (argc >= 2) ? atoi(argv[1]) : 100;
    int reqs_per = (argc >= 3) ? atoi(argv[2]) : 1000;

    printf("Benchmark starting: %d clients x %d reqs = %d total requests...\n",
           clients, reqs_per, clients * reqs_per);

    std::vector<std::thread> threads;

    // Give each worker thread its own dedicated latency vector (`all_latencies[i]`).
    // This completely eliminates lock contention on the client side during timing.
    std::vector<std::vector<double>> all_latencies(clients);
    std::atomic<int> fail_count(0);

    auto start_all = Clock::now();

    // Spawn `clients` worker threads concurrently.
    for (int i = 0; i < clients; ++i) {
        // Lambda capture list:
        //   - By value     : `i`, `reqs_per` (each thread gets its own copy)
        //   - By reference : `&all_latencies`, `&fail_count` (shared output containers)
        threads.emplace_back([i, reqs_per, &all_latencies, &fail_count]() {
            // 1. Open one persistent TCP connection to devicehub_server:9000.
            int fd = connect_to_server("127.0.0.1", 9000);
            if (fd < 0) {
                fail_count += reqs_per;
                return;
            }

            // 2. Pre-build the binary telemetry frame once outside the hot loop.
            std::string payload = "bench-dev-" + std::to_string(i) + "|temp=36.5,cpu=42%";
            auto frame = build_frame(CMD_TELEMETRY, payload);

            auto& lats = all_latencies[i];
            lats.reserve(reqs_per); // Pre-allocate to avoid timing jitter from reallocation

            uint8_t head[HEADER_SIZE];
            std::vector<uint8_t> body;

            // 3. Send `reqs_per` sequential request-response pairs on this connection.
            for (int r = 0; r < reqs_per; ++r) {
                auto t0 = Clock::now(); // Start per-request stopwatch

                // Transmit request frame and receive 12-byte reply header.
                if (!send_all(fd, frame.data(), frame.size()) || !recv_exact(fd, head, HEADER_SIZE)) {
                    fail_count++;
                    break;
                }

                // Extract reply payload length (bytes 4..7) and receive full reply body.
                uint32_t net_len = 0;
                memcpy(&net_len, head + 4, 4);
                uint32_t body_len = ntohl(net_len);
                body.resize(body_len);
                if (body_len > 0 && !recv_exact(fd, body.data(), body_len)) {
                    fail_count++;
                    break;
                }

                auto t1 = Clock::now(); // Stop per-request stopwatch
                double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
                lats.push_back(ms);
            }

            // 4. Close the TCP connection cleanly when done.
            close(fd);
        });
    }

    // Block main() until all worker threads have finished.
    for (auto& th : threads) th.join();
    auto end_all = Clock::now();

    // Merge all per-thread latency samples into a single sorted vector to compute
    // exact percentiles (P50 median, P95, and P99 tail latency).
    std::vector<double> merged;
    merged.reserve(clients * reqs_per);
    double sum_ms = 0.0;
    for (const auto& v : all_latencies) {
        for (double ms : v) {
            merged.push_back(ms);
            sum_ms += ms;
        }
    }
    std::sort(merged.begin(), merged.end());

    double total_sec = std::chrono::duration<double>(end_all - start_all).count();
    size_t ok = merged.size();
    double qps = (total_sec > 0) ? (ok / total_sec) : 0;

    printf("\n========== DeviceHub Benchmark Result ==========\n");
    printf("Success / Fail : %zu / %d\n", ok, fail_count.load());
    printf("Total Time     : %.3f sec\n", total_sec);
    printf("Throughput QPS : %.1f req/sec\n", qps);
    if (ok > 0) {
        printf("Avg Latency    : %.3f ms\n", sum_ms / ok);
        printf("P50 Latency    : %.3f ms\n", merged[ok * 50 / 100]);
        printf("P95 Latency    : %.3f ms\n", merged[ok * 95 / 100]);
        printf("P99 Latency    : %.3f ms\n", merged[ok * 99 / 100]);
    }
    printf("================================================\n");
    return 0;
}
