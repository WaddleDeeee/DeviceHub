#include "HttpAdmin.h"

#include <time.h>

#include <sstream>
#include <string>

namespace devicehub {

HttpAdmin::HttpAdmin(const DeviceManager& manager, const ServerMetrics& metrics)
    : manager_(manager), metrics_(metrics) {}

void HttpAdmin::handle(WFHttpTask* task) const {
    auto* req  = task->get_req();
    auto* resp = task->get_resp();
    std::string uri = req->get_request_uri();

    resp->set_http_version("HTTP/1.1");
    resp->add_header_pair("Content-Type", "application/json");

    if (uri == "/devices") {
        auto list = manager_.list_devices();
        time_t now = time(nullptr);

        std::ostringstream oss;
        oss << "{\n  \"online_count\": " << list.size() << ",\n  \"devices\": [\n";
        for (size_t i = 0; i < list.size(); ++i) {
            oss << "    {\"id\": \"" << list[i].device_id
                << "\", \"last_data\": \"" << list[i].last_data
                << "\", \"idle_sec\": " << (now - list[i].last_seen)
                << ", \"msg_count\": " << list[i].msg_count << "}";
            if (i + 1 < list.size()) oss << ",";
            oss << "\n";
        }
        oss << "  ]\n}\n";

        resp->set_status_code("200");
        resp->append_output_body(oss.str());
    } else if (uri == "/health") {
        auto list = manager_.list_devices();
        resp->set_status_code("200");
        resp->append_output_body("{\"status\":\"ok\",\"online_count\":"
                                 + std::to_string(list.size()) + "}\n");
    } else if (uri == "/metrics") {
        auto list = manager_.list_devices();
        std::ostringstream oss;
        oss << "{\n"
            << "  \"online_devices\": " << list.size() << ",\n"
            << "  \"total_requests\": " << metrics_.total_requests.load() << ",\n"
            << "  \"heartbeat_count\": " << metrics_.heartbeat_count.load() << ",\n"
            << "  \"telemetry_count\": " << metrics_.telemetry_count.load() << ",\n"
            << "  \"rate_limited_count\": " << metrics_.rate_limited_count.load() << "\n"
            << "}\n";
        resp->set_status_code("200");
        resp->append_output_body(oss.str());
    } else {
        resp->set_status_code("404");
        resp->append_output_body("{\"error\":\"not found\"}\n");
    }
}

} // namespace devicehub
