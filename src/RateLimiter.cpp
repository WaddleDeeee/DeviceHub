// =============================================================================
// RateLimiter.cpp - 16-Shard Per-Device Lazy-Refill Token Bucket Implementation
// =============================================================================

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

// Deterministically hash `device_id` to one of the 16 shards (0..15).
RateLimiter::Shard& RateLimiter::get_shard(const std::string& device_id) {
    size_t idx = std::hash<std::string>()(device_id) % NUM_SHARDS;
    return shards_[idx];
}

// -----------------------------------------------------------------------------
// allow
// Evaluates the per-device Token Bucket using O(1) lazy replenishment:
//   - No background refill timer is required; elapsed monotonic time since the
//     device's previous request determines how many tokens to add on demand.
//   - Locks ONLY the device's own shard mutex to minimize contention.
// -----------------------------------------------------------------------------
bool RateLimiter::allow(const std::string& device_id) {
    Shard& shard = get_shard(device_id);
    std::lock_guard<std::mutex> lock(shard.mutex);

    auto now = std::chrono::steady_clock::now();
    auto it = shard.buckets.find(device_id);

    if (it == shard.buckets.end()) {
        // First request from this device: initialize a full bucket and consume 1 token.
        if (capacity_ < 1.0) {
            return false;
        }
        shard.buckets[device_id] = {capacity_ - 1.0, now};
        return true;
    }

    // Lazily replenish tokens accumulated since `last_time`, capped at `capacity_`.
    Bucket& bucket = it->second;
    double elapsed = std::chrono::duration<double>(now - bucket.last_time).count();
    bucket.tokens = std::min(bucket.tokens + elapsed * rate_, capacity_);
    bucket.last_time = now;

    // Admit request if at least 1 full token is available; otherwise reject.
    if (bucket.tokens >= 1.0) {
        bucket.tokens -= 1.0;
        return true;
    }
    return false;
}

// -----------------------------------------------------------------------------
// cleanup_idle
// Sweeps all 16 shards one at a time, removing buckets that have been inactive
// longer than `idle_sec` seconds to bound memory usage for ephemeral devices.
// -----------------------------------------------------------------------------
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
