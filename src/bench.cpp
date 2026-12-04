// =============================================================================
// bench.cpp - Standalone Multi-Threaded C++ Benchmark Client (devicehub_bench)
//
// Purpose:
//   Uses standard Linux blocking TCP sockets and C++14 threads to simulate N
//   concurrent IoT devices blasting telemetry requests at devicehub_server,
//   strictly validating wire framing (magic, cmd, length cap, checksum) and
//   exact business ACK responses ("ACK:<device_id>") before counting success.
//
// Usage:
//   ./devicehub_bench [clients=100] [reqs_per_client=1000] [host=127.0.0.1] [port=9000] [timeout_ms=5000]
// =============================================================================

#include <arpa/inet.h>  // htons(), htonl(), ntohs(), ntohl(), inet_pton()
#include <errno.h>      // errno, EINTR
#include <netinet/in.h> // struct sockaddr_in
#include <signal.h>     // signal(), SIGPIPE
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>     // memset(), memcpy()
#include <sys/socket.h> // socket(), connect(), send(), recv(), setsockopt()
#include <sys/time.h>   // struct timeval
#include <unistd.h>     // close()

#include <algorithm>    // std::sort()
#include <chrono>       // std::chrono::steady_clock
#include <string>
#include <thread>
#include <vector>

#include "DeviceMessage.h"

using namespace devicehub;
using Clock = std::chrono::steady_clock;

namespace {

// Per-thread counters avoid atomic contention on the hot path and preserve
// exact request conservation:
//   planned == ack_success + rate_limited + disk_error + other_biz_error
//            + protocol_error + network_error + not_executed
struct ThreadStats {
    size_t ack_success     = 0;
    size_t rate_limited    = 0;
    size_t disk_error      = 0;
    size_t other_biz_error = 0;
    size_t protocol_error  = 0;
    size_t network_error   = 0;
    size_t not_executed    = 0;
    size_t connect_failed  = 0;
    std::vector<double> ack_latencies_ms;
};

int connect_to_server(const char* ip, unsigned short port, int timeout_ms) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    struct timeval tv;
    tv.tv_sec  = timeout_ms / 1000;
    tv.tv_usec = (timeout_ms % 1000) * 1000;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1) {
        close(fd);
        return -1;
    }

    if (connect(fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }
    return fd;
}

bool send_all(int fd, const uint8_t* data, size_t len) {
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = send(fd, data + sent, len - sent, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        if (n == 0) return false;
        sent += static_cast<size_t>(n);
    }
    return true;
}

bool recv_exact(int fd, uint8_t* buf, size_t len) {
    size_t got = 0;
    while (got < len) {
        ssize_t n = recv(fd, buf + got, len - got, 0);
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        if (n == 0) return false;
        got += static_cast<size_t>(n);
    }
    return true;
}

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

} // namespace

int main(int argc, char* argv[]) {
    signal(SIGPIPE, SIG_IGN);

    int clients        = (argc >= 2) ? atoi(argv[1]) : 100;
    int reqs_per       = (argc >= 3) ? atoi(argv[2]) : 1000;
    const char* host   = (argc >= 4) ? argv[3]       : "127.0.0.1";
    int port_arg       = (argc >= 5) ? atoi(argv[4]) : 9000;
    int timeout_ms     = (argc >= 6) ? atoi(argv[5]) : 5000;

    if (clients <= 0 || reqs_per <= 0 || port_arg <= 0 || port_arg > 65535 || timeout_ms <= 0) {
        fprintf(stderr,
                "Usage: %s [clients>0] [reqs_per_client>0] [host=127.0.0.1] [port=1..65535] [timeout_ms>0]\n",
                argv[0]);
        return 1;
    }

    const unsigned short port = static_cast<unsigned short>(port_arg);
    const size_t total_planned = static_cast<size_t>(clients) * static_cast<size_t>(reqs_per);

    printf("Benchmark starting: %d clients x %d reqs = %zu planned requests -> %s:%u (timeout %d ms)...\n",
           clients, reqs_per, total_planned, host, port, timeout_ms);

    std::vector<std::thread> threads;
    threads.reserve(clients);
    std::vector<ThreadStats> stats(clients);

    auto start_all = Clock::now();

    for (int i = 0; i < clients; ++i) {
        threads.emplace_back([i, reqs_per, host, port, timeout_ms, &stats]() {
            ThreadStats& st = stats[i];

            int fd = connect_to_server(host, port, timeout_ms);
            if (fd < 0) {
                st.connect_failed = 1;
                st.not_executed   = static_cast<size_t>(reqs_per);
                return;
            }

            const std::string dev_id       = "bench-dev-" + std::to_string(i);
            const std::string payload      = dev_id + "|temp=36.5,cpu=42%";
            const std::string expected_ack = "ACK:" + dev_id;
            const auto frame               = build_frame(CMD_TELEMETRY, payload);

            st.ack_latencies_ms.reserve(static_cast<size_t>(reqs_per));

            uint8_t head[HEADER_SIZE];
            std::string reply_body;

            for (int r = 0; r < reqs_per; ++r) {
                auto t0 = Clock::now();

                if (!send_all(fd, frame.data(), frame.size()) ||
                    !recv_exact(fd, head, HEADER_SIZE)) {
                    st.network_error += 1;
                    st.not_executed  += static_cast<size_t>(reqs_per - r - 1);
                    break;
                }

                uint16_t net_magic = 0, net_cmd = 0;
                uint32_t net_len = 0, net_crc = 0;
                memcpy(&net_magic, head + 0, 2);
                memcpy(&net_cmd,   head + 2, 2);
                memcpy(&net_len,   head + 4, 4);
                memcpy(&net_crc,   head + 8, 4);

                const uint16_t magic    = ntohs(net_magic);
                const uint16_t cmd      = ntohs(net_cmd);
                const uint32_t body_len = ntohl(net_len);
                const uint32_t exp_crc  = ntohl(net_crc);

                // Validate header fields and enforce frame cap BEFORE allocating.
                if (magic != FRAME_MAGIC || cmd != CMD_REPLY || body_len > MAX_PAYLOAD_SIZE) {
                    st.protocol_error += 1;
                    st.not_executed   += static_cast<size_t>(reqs_per - r - 1);
                    break;
                }

                reply_body.resize(body_len);
                if (body_len > 0 &&
                    !recv_exact(fd, reinterpret_cast<uint8_t*>(&reply_body[0]), body_len)) {
                    st.network_error += 1;
                    st.not_executed  += static_cast<size_t>(reqs_per - r - 1);
                    break;
                }

                const uint32_t actual_crc =
                    DeviceMessage::calc_checksum(cmd, reply_body.data(), reply_body.size());
                if (actual_crc != exp_crc) {
                    st.protocol_error += 1;
                    st.not_executed   += static_cast<size_t>(reqs_per - r - 1);
                    break;
                }

                auto t1 = Clock::now();

                // Classify business-level response payload strictly.
                if (reply_body == expected_ack) {
                    st.ack_success += 1;
                    double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
                    st.ack_latencies_ms.push_back(ms);
                } else if (reply_body == "ERR:RATE_LIMIT") {
                    st.rate_limited += 1;
                } else if (reply_body == "ERR:DISK_WRITE") {
                    st.disk_error += 1;
                } else {
                    st.other_biz_error += 1;
                }
            }

            close(fd);
        });
    }

    for (auto& th : threads) th.join();
    auto end_all = Clock::now();

    size_t ack_success     = 0;
    size_t rate_limited    = 0;
    size_t disk_error      = 0;
    size_t other_biz_error = 0;
    size_t protocol_error  = 0;
    size_t network_error   = 0;
    size_t not_executed    = 0;
    size_t connect_failed  = 0;

    std::vector<double> merged_ack_lats;
    merged_ack_lats.reserve(total_planned);
    double sum_ack_ms = 0.0;

    for (const auto& st : stats) {
        ack_success     += st.ack_success;
        rate_limited    += st.rate_limited;
        disk_error      += st.disk_error;
        other_biz_error += st.other_biz_error;
        protocol_error  += st.protocol_error;
        network_error   += st.network_error;
        not_executed    += st.not_executed;
        connect_failed  += st.connect_failed;

        for (double ms : st.ack_latencies_ms) {
            merged_ack_lats.push_back(ms);
            sum_ack_ms += ms;
        }
    }

    std::sort(merged_ack_lats.begin(), merged_ack_lats.end());

    const size_t responded = ack_success + rate_limited + disk_error + other_biz_error;
    const size_t attempted = responded + protocol_error + network_error;
    const size_t total_non_ack = total_planned - ack_success;
    const double error_rate_pct =
        (total_planned > 0) ? (100.0 * static_cast<double>(total_non_ack) / total_planned) : 0.0;

    const double total_sec = std::chrono::duration<double>(end_all - start_all).count();
    const double ack_qps   = (total_sec > 0.0) ? (ack_success / total_sec) : 0.0;
    const double resp_rate = (total_sec > 0.0) ? (responded / total_sec) : 0.0;

    printf("\n========== DeviceHub Benchmark Result ==========\n");
    printf("Target            : %s:%u (timeout %d ms)\n", host, port, timeout_ms);
    printf("Planned Requests  : %zu (Attempted: %zu, Responded: %zu, NotExecuted: %zu)\n",
           total_planned, attempted, responded, not_executed);
    printf("ACK Success       : %zu (Non-ACK / Error Rate: %.2f%%)\n",
           ack_success, error_rate_pct);
    printf("Error Breakdown   : RateLimited=%zu, DiskErr=%zu, OtherBizErr=%zu, ProtoErr=%zu, NetErr=%zu, ConnFail=%zu\n",
           rate_limited, disk_error, other_biz_error, protocol_error, network_error, connect_failed);
    printf("Total Time        : %.3f sec\n", total_sec);
    printf("ACK QPS           : %.1f ack/sec\n", ack_qps);
    printf("Response Rate     : %.1f resp/sec\n", resp_rate);
    if (ack_success > 0) {
        printf("ACK Latency (ms)  : Avg=%.3f  P50=%.3f  P95=%.3f  P99=%.3f  (successful ACKs only)\n",
               sum_ack_ms / ack_success,
               merged_ack_lats[ack_success * 50 / 100],
               merged_ack_lats[ack_success * 95 / 100],
               merged_ack_lats[ack_success * 99 / 100]);
    } else {
        printf("ACK Latency (ms)  : N/A (0 successful ACKs)\n");
    }
    printf("================================================\n");
    return 0;
}
