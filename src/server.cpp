// =============================================================================
// server.cpp - DeviceHub Entry Point & Binary Data Plane Dispatcher
//
// Modular Architecture:
//   - DeviceMessage   : 12-byte binary wire protocol (encode / append / checksum)
//   - DeviceManager   : Thread-safe online device registry (16-shard lock)
//   - RateLimiter     : Per-device Token Bucket rate limiter (16-shard lock)
//   - TelemetryLogger : Async WAL disk persistence (Workflow File I/O)
//   - HttpAdmin       : Port 8080 HTTP/JSON observability API
//   - server.cpp      : Port 9000 binary dispatcher, patrol timer, and main()
// =============================================================================

#include <signal.h> // signal(), SIGINT
#include <stdio.h>
#include <stdlib.h>

#include <string>

#include "workflow/WFFacilities.h"  // WFFacilities::WaitGroup
#include "workflow/WFHttpServer.h"  // WFHttpServer (Control Plane)
#include "workflow/WFServer.h"      // WFServer (Data Plane)
#include "workflow/WFTaskFactory.h" // WFTimerTask & cancel_by_name

#include "DeviceManager.h"
#include "DeviceMessage.h"
#include "HttpAdmin.h"
#include "RateLimiter.h"
#include "TelemetryLogger.h"

using namespace devicehub;

using DeviceTask   = WFNetworkTask<DeviceRequest, DeviceResponse>;
using DeviceServer = WFServer<DeviceRequest, DeviceResponse>;

// =============================================================================
// Shared Gateway Components
// =============================================================================
static DeviceManager   g_manager;
static ServerMetrics   g_metrics;
static TelemetryLogger g_logger;
static RateLimiter     g_limiter(5000.0, 500.0); // Default: 5000 req/s, burst 500

// =============================================================================
// Background Health Check: Periodic Async Timer (No Extra Thread Needed)
// =============================================================================
void cleanup_timer_cb(WFTimerTask* timer) {
    // Stop rescheduling if canceled during graceful shutdown.
    if (timer->get_state() != WFT_STATE_SUCCESS) {
        return;
    }

    // Evict devices idle > 10s and stale rate-limiter buckets idle > 60s.
    g_manager.cleanup_expired(10);
    g_limiter.cleanup_idle(60.0);

    // Reschedule the next 5-second patrol in the same SeriesWork chain.
    WFTimerTask* next = WFTaskFactory::create_timer_task(
        "cleanup_timer", 5, 0, cleanup_timer_cb);
    series_of(timer)->push_back(next);
}

// =============================================================================
// Data Plane Handler (Port 9000 - Custom Binary Protocol)
// =============================================================================
void process(DeviceTask* task) {
    g_metrics.total_requests.fetch_add(1, std::memory_order_relaxed);

    auto* req  = task->get_req();
    auto* resp = task->get_resp();

    uint16_t cmd = req->get_cmd();
    const std::string& data = req->get_payload();

    // Every server response carries CMD_REPLY in its 12-byte header.
    resp->set_cmd(CMD_REPLY);

    if (cmd == CMD_HEARTBEAT) {
        g_metrics.heartbeat_count.fetch_add(1, std::memory_order_relaxed);

        // Expected payload: "<device_id>" -> replies "PONG:<device_id>".
        if (data.empty()) {
            resp->set_payload("ERR:EMPTY_ID");
        } else {
            g_manager.on_heartbeat(data);
            resp->set_payload("PONG:" + data);
        }
    } else if (cmd == CMD_TELEMETRY) {
        g_metrics.telemetry_count.fetch_add(1, std::memory_order_relaxed);

        // Expected payload: "<device_id>|<metrics>", e.g., "sensor-01|temp=36.5".
        size_t pos = data.find('|');
        if (pos == std::string::npos || pos == 0) {
            resp->set_payload("ERR:BAD_FORMAT");
        } else {
            std::string dev_id  = data.substr(0, pos);
            std::string metrics = data.substr(pos + 1);

            // Enforce per-device Token Bucket rate limit before touching state or disk.
            if (!g_limiter.allow(dev_id)) {
                g_metrics.rate_limited_count.fetch_add(1, std::memory_order_relaxed);
                resp->set_payload("ERR:RATE_LIMIT");
                return;
            }

            g_manager.on_telemetry(dev_id, metrics);

            // Append telemetry to WAL asynchronously; Workflow defers sending
            // `resp` until this File I/O task finishes and sets the payload.
            WFFileIOTask* io_task = g_logger.create_write_task(
                dev_id, metrics, [resp, dev_id](bool ok) {
                    resp->set_payload(ok ? ("ACK:" + dev_id) : "ERR:DISK_WRITE");
                });
            series_of(task)->push_back(io_task);
        }
    } else if (cmd == CMD_QUERY) {
        // Expected payload: "<device_id>" -> replies "FOUND:<last_data>" or "NOT_FOUND".
        if (data.empty()) {
            resp->set_payload("ERR:BAD_FORMAT");
        } else {
            DeviceInfo info;
            if (g_manager.get_device(data, info)) {
                resp->set_payload("FOUND:" + info.last_data);
            } else {
                resp->set_payload("NOT_FOUND");
            }
        }
    } else {
        resp->set_payload("UNKNOWN_CMD");
    }
}

// =============================================================================
// Graceful Shutdown & Entry Point
// =============================================================================
static WFFacilities::WaitGroup wait_group(1);

void sig_handler(int signo) {
    (void)signo;
    wait_group.done();
}

int main(int argc, char* argv[]) {
    // Optional CLI args: ./devicehub_server [bin_port] [http_port] [rate_per_sec] [burst]
    unsigned short bin_port  = (argc >= 2) ? atoi(argv[1]) : 9000;
    unsigned short http_port = (argc >= 3) ? atoi(argv[2]) : 8080;
    double rate_per_sec      = (argc >= 4) ? atof(argv[3]) : 5000.0;
    double burst_capacity    = (argc >= 5) ? atof(argv[4]) : 500.0;

    g_limiter.configure(rate_per_sec, burst_capacity);

    signal(SIGINT, sig_handler);

    if (!g_logger.open_file("telemetry.log")) {
        return 1;
    }

    HttpAdmin http_admin(g_manager, g_metrics);
    DeviceServer bin_server(process);
    WFHttpServer http_server([&http_admin](WFHttpTask* task) {
        http_admin.handle(task);
    });

    if (bin_server.start(bin_port) == 0 && http_server.start(http_port) == 0) {
        printf("DeviceHub server started: binary=%u, http_admin=%u, rate=%.1f/s, burst=%.1f\n",
               bin_port, http_port, rate_per_sec, burst_capacity);
        fflush(stdout);

        WFTaskFactory::create_timer_task("cleanup_timer", 5, 0, cleanup_timer_cb)->start();

        // Block main thread until SIGINT (Ctrl+C) arrives.
        wait_group.wait();

        // Drain in-flight requests cleanly before closing the WAL descriptor.
        WFTaskFactory::cancel_by_name("cleanup_timer");
        http_server.stop();
        bin_server.stop();
        g_logger.close_file();
    } else {
        perror("Cannot start DeviceHub servers");
        g_logger.close_file();
        return 1;
    }

    return 0;
}
