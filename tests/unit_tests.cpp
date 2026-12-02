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

#include <errno.h>
#include <sys/uio.h>

#include <chrono>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "DeviceManager.h"
#include "DeviceMessage.h"
#include "RateLimiter.h"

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
