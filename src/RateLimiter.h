#ifndef DEVICEHUB_RATE_LIMITER_H
#define DEVICEHUB_RATE_LIMITER_H

#include <chrono>
#include <mutex>
#include <string>
#include <unordered_map>

namespace devicehub {

// =============================================================================
// RateLimiter - Per-Device Token Bucket Rate Limiter (16-Shard Lock)
//
// Protects the gateway from misbehaving or flooding devices using lazy-refill
// Token Buckets partitioned across 16 shards for high-concurrency throughput.
// =============================================================================
class RateLimiter {
public:
    // rate_per_sec : Steady refill speed (tokens added per second).
    // capacity     : Maximum burst size (bucket ceiling).
    RateLimiter(double rate_per_sec, double capacity);

    // Update rate and burst capacity before the server starts.
    void configure(double rate_per_sec, double capacity);

    // Check whether `device_id` is allowed to send one request right now.
    // Returns true (and consumes 1 token) if allowed; false if rate-limited.
    bool allow(const std::string& device_id);

    // Evict stale buckets that have been idle longer than `idle_sec` seconds
    // to prevent unbounded memory growth from ephemeral/offline devices.
    void cleanup_idle(double idle_sec);

private:
    static constexpr size_t NUM_SHARDS = 16;

    struct Bucket {
        double tokens;
        std::chrono::steady_clock::time_point last_time;
    };

    struct Shard {
        std::mutex mutex;
        std::unordered_map<std::string, Bucket> buckets;
    };

    Shard& get_shard(const std::string& device_id);

    double rate_;
    double capacity_;
    Shard shards_[NUM_SHARDS];
};

} // namespace devicehub

#endif // DEVICEHUB_RATE_LIMITER_H
