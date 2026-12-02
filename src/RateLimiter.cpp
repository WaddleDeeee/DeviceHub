#include "RateLimiter.h"

#include <algorithm>  // std::min
#include <functional> // std::hash

namespace devicehub {

RateLimiter::RateLimiter(double rate_per_sec, double capacity)
    : rate_(rate_per_sec), capacity_(capacity) {}

void RateLimiter::configure(double rate_per_sec, double capacity) {
    rate_ = rate_per_sec;
    capacity_ = capacity;
}

RateLimiter::Shard& RateLimiter::get_shard(const std::string& device_id) {
    size_t idx = std::hash<std::string>()(device_id) % NUM_SHARDS;
    return shards_[idx];
}

// =============================================================================
// TODO (Your Exercise!): Implement the lazy-refill Token Bucket check below.
//
// Hints:
//   1. Get the shard:    Shard& shard = get_shard(device_id);
//   2. Lock the shard:   std::lock_guard<std::mutex> lock(shard.mutex);
//   3. Current time:     auto now = std::chrono::steady_clock::now();
//   4. Look up device:   auto it = shard.buckets.find(device_id);
//      - If not found (it == shard.buckets.end()):
//          Insert Bucket{capacity_ - 1.0, now} and return true.
//          (If capacity_ < 1.0, return false.)
//   5. Refill tokens lazily:
//        Bucket& bucket = it->second;
//        double elapsed = std::chrono::duration<double>(now - bucket.last_time).count();
//        bucket.tokens = std::min(capacity_, bucket.tokens + elapsed * rate_);
//        bucket.last_time = now;
//   6. Check & consume 1 token:
//        if (bucket.tokens >= 1.0) { bucket.tokens -= 1.0; return true; }
//        return false;
// =============================================================================
bool RateLimiter::allow(const std::string& device_id) {
    Shard& shard = get_shard(device_id);
    std::lock_guard<std::mutex> lock(shard.mutex);
    auto now = std::chrono::steady_clock::now();
    auto it = shard.buckets.find(device_id);
    if (it == shard.buckets.end()) {
        if (capacity_ < 1.0) return false;
        shard.buckets[device_id] = {capacity_-1.0,now};
        return true;
    }else {
        Bucket& bucket = it->second;
        double elapsed = std::chrono::duration<double>(now - bucket.last_time).count();
        bucket.tokens = std::min(bucket.tokens + elapsed * rate_, capacity_);
        bucket.last_time = now;
        if (bucket.tokens >= 1.0) {
            bucket.tokens -= 1.0;
            return true;
        }else
            return false;
    }
}

void RateLimiter::cleanup_idle(double idle_sec) {
    auto now = std::chrono::steady_clock::now();

    for (size_t i = 0; i < NUM_SHARDS; ++i) {
        std::lock_guard<std::mutex> lock(shards_[i].mutex);
        auto& buckets = shards_[i].buckets;

        for (auto it = buckets.begin(); it != buckets.end(); ) {
            double elapsed = std::chrono::duration<double>(now - it->second.last_time).count();
            if (elapsed > idle_sec) {
                it = buckets.erase(it);
            } else {
                ++it;
            }
        }
    }
}

} // namespace devicehub
