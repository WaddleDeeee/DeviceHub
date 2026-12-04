#ifndef DEVICEHUB_HTTP_ADMIN_H
#define DEVICEHUB_HTTP_ADMIN_H

#include <stdint.h>

#include <atomic>
#include <string>

#include "workflow/WFHttpServer.h" // WFHttpTask

#include "DeviceManager.h"

namespace devicehub {

// =============================================================================
// ServerMetrics - Lock-Free Global Observability Counters
// =============================================================================
struct ServerMetrics {
    std::atomic<uint64_t> total_requests;
    std::atomic<uint64_t> heartbeat_count;
    std::atomic<uint64_t> telemetry_count;
    std::atomic<uint64_t> rate_limited_count;
    std::atomic<uint64_t> disk_error_count;

    ServerMetrics()
        : total_requests(0),
          heartbeat_count(0),
          telemetry_count(0),
          rate_limited_count(0),
          disk_error_count(0) {}
};

// =============================================================================
// HttpAdmin - Control Plane HTTP/JSON Handler (Port 8080)
//
// Exposes read-only observability endpoints:
//   - GET /devices : JSON snapshot of all currently online devices
//   - GET /health  : Lightweight liveness probe
//   - GET /metrics : Lock-free request/heartbeat/telemetry/rate-limit counters
// =============================================================================
class HttpAdmin {
public:
    HttpAdmin(const DeviceManager& manager, const ServerMetrics& metrics);

    // Handle an incoming HTTP admin request.
    void handle(WFHttpTask* task) const;

    // Escape an arbitrary byte string for safe embedding inside a JSON string
    // literal (RFC 8259). Replaces malformed UTF-8 bytes with \ufffd.
    static std::string json_escape(const std::string& input);

    // Render JSON response payloads for each read-only endpoint.
    std::string build_devices_json() const;
    std::string build_health_json() const;
    std::string build_metrics_json() const;

private:
    const DeviceManager& manager_;
    const ServerMetrics& metrics_;
};

} // namespace devicehub

#endif // DEVICEHUB_HTTP_ADMIN_H
