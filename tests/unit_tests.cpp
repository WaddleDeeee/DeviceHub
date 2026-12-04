// =============================================================================
// unit_tests.cpp - GoogleTest Suite for DeviceHub Core Modules
//
// Covers:
//   1. DeviceMessage : Binary wire framing, byte-by-byte TCP fragmentation,
//                      sticky-packet boundary consumption, bad magic & checksum.
//   2. DeviceManager : Heartbeat/telemetry state, query hit/miss, timeout
//                      eviction, and 8-thread concurrent 16-shard stress test.
//   3. RateLimiter   : Token Bucket burst allowance, rate-limit rejection,
//                      lazy refill over time, and per-device isolation.
// =============================================================================

#include <arpa/inet.h>
#include <errno.h>
#include <sys/uio.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <fstream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "workflow/WFFacilities.h"

#include "DeviceManager.h"
#include "DeviceMessage.h"
#include "HttpAdmin.h"
#include "RateLimiter.h"
#include "TelemetryLogger.h"

using namespace devicehub;

namespace {

// Expose protected Workflow protocol hooks (encode / append) for unit testing
// without weakening encapsulation in production headers.
class TestableDeviceMessage : public DeviceMessage {
public:
    using DeviceMessage::encode;
    using DeviceMessage::append;
};

// Helper: serialize a DeviceMessage into a flat byte buffer via encode().
std::vector<uint8_t> serialize_frame(uint16_t cmd, const std::string& payload) {
    TestableDeviceMessage msg;
    msg.set_cmd(cmd);
    msg.set_payload(payload);

    struct iovec iov[2];
    int cnt = msg.encode(iov, 2);
    EXPECT_GE(cnt, 1);

    std::vector<uint8_t> out;
    for (int i = 0; i < cnt; ++i) {
        const auto* p = static_cast<const uint8_t*>(iov[i].iov_base);
        out.insert(out.end(), p, p + iov[i].iov_len);
    }
    return out;
}

} // namespace

// =============================================================================
// 1. DeviceMessage (Wire Protocol) Tests
// =============================================================================

TEST(DeviceMessageTest, EncodeAndAppendRoundTrip) {
    auto bytes = serialize_frame(CMD_TELEMETRY, "sensor-01|temp=36.5");
    ASSERT_EQ(bytes.size(), HEADER_SIZE + std::strlen("sensor-01|temp=36.5"));

    TestableDeviceMessage decoded;
    size_t sz = bytes.size();
    EXPECT_EQ(decoded.append(bytes.data(), &sz), 1);
    EXPECT_EQ(sz, bytes.size());
    EXPECT_EQ(decoded.get_cmd(), CMD_TELEMETRY);
    EXPECT_EQ(decoded.get_payload(), "sensor-01|temp=36.5");
}

TEST(DeviceMessageTest, ByteByByteFragmentation) {
    auto bytes = serialize_frame(CMD_HEARTBEAT, "sensor-frag-01");
    TestableDeviceMessage decoded;

    for (size_t i = 0; i < bytes.size(); ++i) {
        size_t one = 1;
        int ret = decoded.append(&bytes[i], &one);
        EXPECT_EQ(one, 1u);
        if (i + 1 < bytes.size()) {
            EXPECT_EQ(ret, 0); // Incomplete frame
        } else {
            EXPECT_EQ(ret, 1); // Complete on exact final byte
        }
    }
    EXPECT_EQ(decoded.get_cmd(), CMD_HEARTBEAT);
    EXPECT_EQ(decoded.get_payload(), "sensor-frag-01");
}

TEST(DeviceMessageTest, StickyPacketsExactConsumption) {
    auto frame1 = serialize_frame(CMD_HEARTBEAT, "dev-A");
    auto frame2 = serialize_frame(CMD_TELEMETRY, "dev-B|hum=55%");

    std::vector<uint8_t> combined;
    combined.insert(combined.end(), frame1.begin(), frame1.end());
    combined.insert(combined.end(), frame2.begin(), frame2.end());

    // First message must consume ONLY frame1 bytes.
    TestableDeviceMessage msg1;
    size_t consumed1 = combined.size();
    ASSERT_EQ(msg1.append(combined.data(), &consumed1), 1);
    EXPECT_EQ(consumed1, frame1.size());
    EXPECT_EQ(msg1.get_cmd(), CMD_HEARTBEAT);
    EXPECT_EQ(msg1.get_payload(), "dev-A");

    // Second message parses the remaining trailing bytes cleanly.
    TestableDeviceMessage msg2;
    size_t consumed2 = combined.size() - consumed1;
    ASSERT_EQ(msg2.append(combined.data() + consumed1, &consumed2), 1);
    EXPECT_EQ(consumed2, frame2.size());
    EXPECT_EQ(msg2.get_cmd(), CMD_TELEMETRY);
    EXPECT_EQ(msg2.get_payload(), "dev-B|hum=55%");
}

TEST(DeviceMessageTest, RejectsBadMagicAndCorruptedChecksum) {
    // Case A: Corrupt magic byte
    auto bad_magic = serialize_frame(CMD_HEARTBEAT, "dev-1");
    bad_magic[0] ^= 0xFF;
    {
        TestableDeviceMessage msg;
        size_t sz = bad_magic.size();
        errno = 0;
        EXPECT_EQ(msg.append(bad_magic.data(), &sz), -1);
        EXPECT_EQ(errno, EBADMSG);
    }

    // Case B: Corrupt one payload byte (checksum mismatch)
    auto bad_crc = serialize_frame(CMD_TELEMETRY, "dev-1|temp=36.5");
    bad_crc.back() ^= 0x01;
    {
        TestableDeviceMessage msg;
        size_t sz = bad_crc.size();
        errno = 0;
        EXPECT_EQ(msg.append(bad_crc.data(), &sz), -1);
        EXPECT_EQ(errno, EBADMSG);
    }
}

TEST(DeviceMessageTest, EmptyPayloadAndExactMaxSizeBoundaries) {
    // Case A: Empty payload (0 bytes) round-trips cleanly.
    {
        auto empty_frame = serialize_frame(CMD_HEARTBEAT, "");
        ASSERT_EQ(empty_frame.size(), HEADER_SIZE);

        TestableDeviceMessage decoded;
        size_t sz = empty_frame.size();
        EXPECT_EQ(decoded.append(empty_frame.data(), &sz), 1);
        EXPECT_EQ(sz, HEADER_SIZE);
        EXPECT_EQ(decoded.get_cmd(), CMD_HEARTBEAT);
        EXPECT_TRUE(decoded.get_payload().empty());
    }

    // Case B: Payload exactly at MAX_PAYLOAD_SIZE (64 KiB) succeeds.
    {
        std::string max_body(MAX_PAYLOAD_SIZE, 'x');
        auto max_frame = serialize_frame(CMD_TELEMETRY, max_body);
        ASSERT_EQ(max_frame.size(), MAX_FRAME_SIZE);

        TestableDeviceMessage decoded;
        size_t sz = max_frame.size();
        EXPECT_EQ(decoded.append(max_frame.data(), &sz), 1);
        EXPECT_EQ(sz, MAX_FRAME_SIZE);
        EXPECT_EQ(decoded.get_payload().size(), MAX_PAYLOAD_SIZE);
    }

    // Case C: Outbound encode() also rejects payloads > MAX_PAYLOAD_SIZE.
    {
        TestableDeviceMessage big;
        big.set_cmd(CMD_TELEMETRY);
        big.set_payload(std::string(MAX_PAYLOAD_SIZE + 1, 'y'));
        struct iovec iov[2];
        errno = 0;
        EXPECT_EQ(big.encode(iov, 2), -1);
        EXPECT_EQ(errno, EMSGSIZE);
    }
}

TEST(DeviceMessageTest, RejectsOversizeAndSpoofedHugeHeaderWithoutAllocating) {
    auto make_raw_header = [](uint16_t cmd, uint32_t declared_len) {
        std::vector<uint8_t> hdr(HEADER_SIZE, 0);
        uint16_t net_magic = htons(FRAME_MAGIC);
        uint16_t net_cmd   = htons(cmd);
        uint32_t net_len   = htonl(declared_len);
        uint32_t net_crc   = 0;
        std::memcpy(hdr.data() + 0, &net_magic, 2);
        std::memcpy(hdr.data() + 2, &net_cmd,   2);
        std::memcpy(hdr.data() + 4, &net_len,   4);
        std::memcpy(hdr.data() + 8, &net_crc,   4);
        return hdr;
    };

    // Case A: MAX_PAYLOAD_SIZE + 1 rejected on header alone.
    {
        auto hdr = make_raw_header(CMD_TELEMETRY, MAX_PAYLOAD_SIZE + 1);
        TestableDeviceMessage msg;
        size_t sz = hdr.size();
        errno = 0;
        EXPECT_EQ(msg.append(hdr.data(), &sz), -1);
        EXPECT_EQ(errno, EMSGSIZE);
        EXPECT_LT(msg.get_payload().capacity(), 64u);
    }

    // Case B: Malicious 2 GiB declared length rejected immediately on 12-byte header.
    {
        auto hdr = make_raw_header(CMD_TELEMETRY, 0x7FFFFFFFu);
        TestableDeviceMessage msg;
        size_t sz = hdr.size();
        errno = 0;
        EXPECT_EQ(msg.append(hdr.data(), &sz), -1);
        EXPECT_EQ(errno, EMSGSIZE);
        EXPECT_LT(msg.get_payload().capacity(), 64u);
    }
}

TEST(DeviceMessageTest, MultiFramePlusPartialTailInSingleBuffer) {
    auto f1 = serialize_frame(CMD_HEARTBEAT, "dev-1");
    auto f2 = serialize_frame(CMD_TELEMETRY, "dev-2|t=1");
    auto f3 = serialize_frame(CMD_TELEMETRY, "dev-3|t=2");

    // Combine f1 + f2 + first 5 bytes of f3's header.
    std::vector<uint8_t> buf;
    buf.insert(buf.end(), f1.begin(), f1.end());
    buf.insert(buf.end(), f2.begin(), f2.end());
    buf.insert(buf.end(), f3.begin(), f3.begin() + 5);

    size_t offset = 0;
    TestableDeviceMessage m1;
    size_t c1 = buf.size() - offset;
    ASSERT_EQ(m1.append(buf.data() + offset, &c1), 1);
    EXPECT_EQ(c1, f1.size());
    offset += c1;

    TestableDeviceMessage m2;
    size_t c2 = buf.size() - offset;
    ASSERT_EQ(m2.append(buf.data() + offset, &c2), 1);
    EXPECT_EQ(c2, f2.size());
    offset += c2;

    // Trailing 5 bytes must return 0 (incomplete) and complete once rest arrives.
    TestableDeviceMessage m3;
    size_t c3a = buf.size() - offset;
    ASSERT_EQ(m3.append(buf.data() + offset, &c3a), 0);
    EXPECT_EQ(c3a, 5u);

    size_t c3b = f3.size() - 5;
    ASSERT_EQ(m3.append(f3.data() + 5, &c3b), 1);
    EXPECT_EQ(c3b, f3.size() - 5);
    EXPECT_EQ(m3.get_payload(), "dev-3|t=2");
}

// =============================================================================
// 2. DeviceManager (16-Shard Registry) Tests
// =============================================================================

TEST(DeviceManagerTest, HeartbeatTelemetryAndQuery) {
    DeviceManager mgr;
    mgr.on_heartbeat("sensor-01");
    mgr.on_telemetry("sensor-01", "temp=36.5");

    DeviceInfo info;
    ASSERT_TRUE(mgr.get_device("sensor-01", info));
    EXPECT_EQ(info.device_id, "sensor-01");
    EXPECT_EQ(info.last_data, "temp=36.5");
    EXPECT_EQ(info.msg_count, 2u);

    EXPECT_FALSE(mgr.get_device("non-existent", info));
}

TEST(DeviceManagerTest, CleanupExpiredEvictsIdleDevices) {
    DeviceManager mgr;
    mgr.on_heartbeat("old-device");

    // Wait >1s so `now - last_seen > 0` for old-device while fresh-device stays at 0.
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    mgr.on_heartbeat("fresh-device");

    size_t removed = mgr.cleanup_expired(0);
    EXPECT_EQ(removed, 1u);

    DeviceInfo info;
    EXPECT_FALSE(mgr.get_device("old-device", info));
    EXPECT_TRUE(mgr.get_device("fresh-device", info));
}

TEST(DeviceManagerTest, ConcurrentShardedAccess) {
    DeviceManager mgr;
    constexpr int kThreads = 8;
    constexpr int kUpdatesPerThread = 500;
    constexpr int kDevices = 16;

    std::vector<std::thread> workers;
    for (int t = 0; t < kThreads; ++t) {
        workers.emplace_back([&mgr, t]() {
            for (int i = 0; i < kUpdatesPerThread; ++i) {
                std::string id = "dev-" + std::to_string((t + i) % kDevices);
                mgr.on_telemetry(id, "v=" + std::to_string(i));
                if (i % 50 == 0) {
                    (void)mgr.list_devices();
                }
            }
        });
    }
    for (auto& w : workers) {
        w.join();
    }

    auto list = mgr.list_devices();
    EXPECT_EQ(list.size(), static_cast<size_t>(kDevices));

    uint64_t total_msgs = 0;
    for (const auto& d : list) {
        total_msgs += d.msg_count;
    }
    EXPECT_EQ(total_msgs, static_cast<uint64_t>(kThreads * kUpdatesPerThread));
}

// =============================================================================
// 3. RateLimiter (Token Bucket) Tests
// =============================================================================

TEST(RateLimiterTest, AllowsBurstThenRejects) {
    RateLimiter limiter(2.0, 3.0); // 2 req/s, burst 3
    EXPECT_TRUE(limiter.allow("sensor-01"));
    EXPECT_TRUE(limiter.allow("sensor-01"));
    EXPECT_TRUE(limiter.allow("sensor-01"));
    EXPECT_FALSE(limiter.allow("sensor-01"));
    EXPECT_FALSE(limiter.allow("sensor-01"));
}

TEST(RateLimiterTest, LazyRefillAfterWait) {
    RateLimiter limiter(2.0, 3.0);
    for (int i = 0; i < 3; ++i) {
        ASSERT_TRUE(limiter.allow("sensor-01"));
    }
    ASSERT_FALSE(limiter.allow("sensor-01"));

    // Sleep 600ms -> refills 0.6 * 2.0 = 1.2 tokens -> 1 allowed, next rejected.
    std::this_thread::sleep_for(std::chrono::milliseconds(600));
    EXPECT_TRUE(limiter.allow("sensor-01"));
    EXPECT_FALSE(limiter.allow("sensor-01"));
}

TEST(RateLimiterTest, PerDeviceIsolation) {
    RateLimiter limiter(2.0, 2.0);
    ASSERT_TRUE(limiter.allow("noisy-dev"));
    ASSERT_TRUE(limiter.allow("noisy-dev"));
    EXPECT_FALSE(limiter.allow("noisy-dev"));

    // A separate device must not be affected by noisy-dev hitting the limit.
    EXPECT_TRUE(limiter.allow("healthy-dev"));
}

// =============================================================================
// 4. HttpAdmin (JSON Escaping & Serialization) Tests
// =============================================================================

TEST(HttpAdminTest, JsonEscapeSpecialControlAndUtf8) {
    EXPECT_EQ(HttpAdmin::json_escape(""), "");
    EXPECT_EQ(HttpAdmin::json_escape("sensor\"quoted"), "sensor\\\"quoted");
    EXPECT_EQ(HttpAdmin::json_escape("a\\b\nc\rd\te"), "a\\\\b\\nc\\rd\\te");

    std::string controls;
    controls.push_back('\x00');
    controls.push_back('\b');
    controls.push_back('\f');
    controls.push_back('\x1f');
    EXPECT_EQ(HttpAdmin::json_escape(controls), "\\u0000\\b\\f\\u001f");

    // Valid multi-byte UTF-8 (Chinese + emoji) passes through unchanged.
    EXPECT_EQ(HttpAdmin::json_escape("温度=36.5℃🔥"), "温度=36.5℃🔥");

    // Invalid UTF-8 bytes are safely replaced with \ufffd.
    std::string bad_utf8;
    bad_utf8.push_back(static_cast<char>(0xFF));
    bad_utf8.push_back(static_cast<char>(0xFE));
    EXPECT_EQ(HttpAdmin::json_escape(bad_utf8), "\\ufffd\\ufffd");
}

TEST(HttpAdminTest, DevicesJsonEscapesDeviceIdAndPayload) {
    DeviceManager mgr;
    ServerMetrics metrics;
    mgr.on_telemetry("sensor\"quoted", "temp=\"36.5\"\nline\\2");

    HttpAdmin admin(mgr, metrics);
    std::string body = admin.build_devices_json();

    EXPECT_NE(body.find("\"id\": \"sensor\\\"quoted\""), std::string::npos);
    EXPECT_NE(body.find("\"last_data\": \"temp=\\\"36.5\\\"\\nline\\\\2\""), std::string::npos);
}

// =============================================================================
// 5. TelemetryLogger (Async WAL & Short-Write State Machine) Tests
// =============================================================================

TEST(TelemetryLoggerTest, ShortWriteStateMachineCases) {
    using Action = TelemetryLogger::WriteAction;

    // Case 1: Single full write -> kComplete
    {
        size_t written = 0;
        int retries = 0;
        EXPECT_EQ(TelemetryLogger::advance_write(50, written, retries, true, 50), Action::kComplete);
        EXPECT_EQ(written, 50u);
        EXPECT_EQ(retries, 0);
    }

    // Case 2: Multiple short writes summing to total_len -> kRetry then kComplete
    {
        size_t written = 0;
        int retries = 0;
        EXPECT_EQ(TelemetryLogger::advance_write(50, written, retries, true, 12), Action::kRetry);
        EXPECT_EQ(written, 12u);
        EXPECT_EQ(retries, 1);

        EXPECT_EQ(TelemetryLogger::advance_write(50, written, retries, true, 20), Action::kRetry);
        EXPECT_EQ(written, 32u);
        EXPECT_EQ(retries, 2);

        EXPECT_EQ(TelemetryLogger::advance_write(50, written, retries, true, 18), Action::kComplete);
        EXPECT_EQ(written, 50u);
    }

    // Case 3: Partial write followed by I/O error -> kFail
    {
        size_t written = 0;
        int retries = 0;
        EXPECT_EQ(TelemetryLogger::advance_write(50, written, retries, true, 32), Action::kRetry);
        EXPECT_EQ(TelemetryLogger::advance_write(50, written, retries, false, -1), Action::kFail);
    }

    // Case 4: Zero-byte stall -> kFail immediately (no infinite loop)
    {
        size_t written = 0;
        int retries = 0;
        EXPECT_EQ(TelemetryLogger::advance_write(50, written, retries, true, 0), Action::kFail);
    }

    // Case 5: Exhausting short-write retry budget -> kFail
    {
        size_t written = 0;
        int retries = 0;
        for (int i = 0; i < TelemetryLogger::MAX_SHORT_WRITE_RETRIES; ++i) {
            EXPECT_EQ(TelemetryLogger::advance_write(100, written, retries, true, 1), Action::kRetry);
        }
        EXPECT_EQ(TelemetryLogger::advance_write(100, written, retries, true, 1), Action::kFail);
    }
}

TEST(TelemetryLoggerTest, AsyncConcurrentWritesAndDevFullFailure) {
    // Part A: Concurrent async writes to a real temp file produce non-overlapping lines.
    std::string path = "/tmp/dh_wal_test_" + std::to_string(getpid()) + ".log";
    unlink(path.c_str());

    {
        TelemetryLogger logger;
        ASSERT_TRUE(logger.open_file(path));

        constexpr int kRecords = 32;
        WFFacilities::WaitGroup wg(kRecords);
        std::atomic<int> ok_count(0);

        for (int i = 0; i < kRecords; ++i) {
            auto* task = logger.create_write_task(
                "dev-" + std::to_string(i),
                "temp=" + std::to_string(i) + "\nnext",
                [&ok_count, &wg](bool ok) {
                    if (ok) {
                        ok_count.fetch_add(1, std::memory_order_relaxed);
                    }
                    wg.done();
                });
            task->start();
        }
        wg.wait();
        logger.close_file();
        EXPECT_EQ(ok_count.load(), kRecords);

        // Verify exactly kRecords single-line records with escaped newlines.
        std::ifstream ifs(path);
        std::string line;
        int lines = 0;
        while (std::getline(ifs, line)) {
            EXPECT_NE(line.find("\\nnext"), std::string::npos);
            ++lines;
        }
        EXPECT_EQ(lines, kRecords);
    }
    unlink(path.c_str());

    // Part B: Writing to /dev/full must fail cleanly and invoke callback once with false.
    {
        TelemetryLogger full_logger;
        if (full_logger.open_file("/dev/full")) {
            WFFacilities::WaitGroup wg(1);
            std::atomic<int> calls(0);
            bool result = true;

            auto* task = full_logger.create_write_task(
                "dev-full", "temp=99",
                [&calls, &result, &wg](bool ok) {
                    calls.fetch_add(1);
                    result = ok;
                    wg.done();
                });
            task->start();
            wg.wait();
            full_logger.close_file();

            EXPECT_EQ(calls.load(), 1);
            EXPECT_FALSE(result);
        }
    }
}
