#include "HttpAdmin.h"

#include <chrono>
#include <sstream>
#include <string>

namespace devicehub {

namespace {

inline bool is_utf8_cont(unsigned char b) {
    return (b & 0xC0) == 0x80;
}

} // namespace

HttpAdmin::HttpAdmin(const DeviceManager& manager, const ServerMetrics& metrics)
    : manager_(manager), metrics_(metrics) {}

std::string HttpAdmin::json_escape(const std::string& input) {
    static const char kHex[] = "0123456789abcdef";
    std::string out;
    out.reserve(input.size() + 8);

    const size_t n = input.size();
    size_t i = 0;
    while (i < n) {
        const unsigned char b0 = static_cast<unsigned char>(input[i]);

        // Fast path: 1-byte ASCII
        if (b0 < 0x80) {
            switch (b0) {
                case '"':  out += "\\\""; break;
                case '\\': out += "\\\\"; break;
                case '\b': out += "\\b";  break;
                case '\f': out += "\\f";  break;
                case '\n': out += "\\n";  break;
                case '\r': out += "\\r";  break;
                case '\t': out += "\\t";  break;
                default:
                    if (b0 < 0x20) {
                        out += "\\u00";
                        out.push_back(kHex[(b0 >> 4) & 0x0F]);
                        out.push_back(kHex[b0 & 0x0F]);
                    } else {
                        out.push_back(static_cast<char>(b0));
                    }
                    break;
            }
            ++i;
            continue;
        }

        // 2-byte UTF-8: C2..DF, 80..BF
        if (b0 >= 0xC2 && b0 <= 0xDF && i + 1 < n) {
            const unsigned char b1 = static_cast<unsigned char>(input[i + 1]);
            if (is_utf8_cont(b1)) {
                out.append(input, i, 2);
                i += 2;
                continue;
            }
        }

        // 3-byte UTF-8: E0..EF (reject overlong & UTF-16 surrogates)
        if (b0 >= 0xE0 && b0 <= 0xEF && i + 2 < n) {
            const unsigned char b1 = static_cast<unsigned char>(input[i + 1]);
            const unsigned char b2 = static_cast<unsigned char>(input[i + 2]);
            bool b1_ok = false;
            if (b0 == 0xE0)      b1_ok = (b1 >= 0xA0 && b1 <= 0xBF);
            else if (b0 == 0xED) b1_ok = (b1 >= 0x80 && b1 <= 0x9F);
            else                 b1_ok = is_utf8_cont(b1);

            if (b1_ok && is_utf8_cont(b2)) {
                out.append(input, i, 3);
                i += 3;
                continue;
            }
        }

        // 4-byte UTF-8: F0..F4 (reject overlong & > U+10FFFF)
        if (b0 >= 0xF0 && b0 <= 0xF4 && i + 3 < n) {
            const unsigned char b1 = static_cast<unsigned char>(input[i + 1]);
            const unsigned char b2 = static_cast<unsigned char>(input[i + 2]);
            const unsigned char b3 = static_cast<unsigned char>(input[i + 3]);
            bool b1_ok = false;
            if (b0 == 0xF0)      b1_ok = (b1 >= 0x90 && b1 <= 0xBF);
            else if (b0 == 0xF4) b1_ok = (b1 >= 0x80 && b1 <= 0x8F);
            else                 b1_ok = is_utf8_cont(b1);

            if (b1_ok && is_utf8_cont(b2) && is_utf8_cont(b3)) {
                out.append(input, i, 4);
                i += 4;
                continue;
            }
        }

        // Malformed UTF-8 byte: replace with Unicode replacement char (\ufffd).
        out += "\\ufffd";
        ++i;
    }

    return out;
}

std::string HttpAdmin::build_devices_json() const {
    auto list = manager_.list_devices();
    auto now  = std::chrono::steady_clock::now();

    std::ostringstream oss;
    oss << "{\n  \"online_count\": " << list.size() << ",\n  \"devices\": [\n";
    for (size_t i = 0; i < list.size(); ++i) {
        auto idle = std::chrono::duration_cast<std::chrono::seconds>(
            now - list[i].last_seen).count();
        if (idle < 0) idle = 0;
        oss << "    {\"id\": \"" << json_escape(list[i].device_id)
            << "\", \"last_data\": \"" << json_escape(list[i].last_data)
            << "\", \"idle_sec\": " << idle
            << ", \"msg_count\": " << list[i].msg_count << "}";
        if (i + 1 < list.size()) oss << ",";
        oss << "\n";
    }
    oss << "  ]\n}\n";
    return oss.str();
}

std::string HttpAdmin::build_health_json() const {
    auto list = manager_.list_devices();
    return "{\"status\":\"ok\",\"online_count\":" + std::to_string(list.size()) + "}\n";
}

std::string HttpAdmin::build_metrics_json() const {
    auto list = manager_.list_devices();
    std::ostringstream oss;
    oss << "{\n"
        << "  \"online_devices\": " << list.size() << ",\n"
        << "  \"total_requests\": " << metrics_.total_requests.load() << ",\n"
        << "  \"heartbeat_count\": " << metrics_.heartbeat_count.load() << ",\n"
        << "  \"telemetry_count\": " << metrics_.telemetry_count.load() << ",\n"
        << "  \"rate_limited_count\": " << metrics_.rate_limited_count.load() << ",\n"
        << "  \"disk_error_count\": " << metrics_.disk_error_count.load() << "\n"
        << "}\n";
    return oss.str();
}

void HttpAdmin::handle(WFHttpTask* task) const {
    auto* req  = task->get_req();
    auto* resp = task->get_resp();
    std::string uri = req->get_request_uri();

    resp->set_http_version("HTTP/1.1");
    resp->add_header_pair("Content-Type", "application/json; charset=utf-8");

    if (uri == "/devices") {
        resp->set_status_code("200");
        resp->append_output_body(build_devices_json());
    } else if (uri == "/health") {
        resp->set_status_code("200");
        resp->append_output_body(build_health_json());
    } else if (uri == "/metrics") {
        resp->set_status_code("200");
        resp->append_output_body(build_metrics_json());
    } else {
        resp->set_status_code("404");
        resp->append_output_body("{\"error\":\"not found\"}\n");
    }
}

} // namespace devicehub
