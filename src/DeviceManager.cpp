// =============================================================================
// DeviceManager.cpp - 16-Shard Thread-Safe Online Device Registry Implementation
// =============================================================================

#include "DeviceManager.h"

namespace devicehub {

// -----------------------------------------------------------------------------
// on_heartbeat
// Hashes `device_id` to 1 of 16 shards and locks ONLY that shard's mutex.
// -----------------------------------------------------------------------------
void DeviceManager::on_heartbeat(const std::string& device_id) {
    auto now = std::chrono::steady_clock::now();
    Shard& shard = get_shard(device_id);
    std::lock_guard<std::mutex> lock(shard.mutex);

    auto it = shard.devices.find(device_id);
    if (it == shard.devices.end()) {
        shard.devices[device_id] = {device_id, "", now, 1};
        printf("[Manager] device ONLINE: %s (shard_size=%zu)\n",
               device_id.c_str(), shard.devices.size());
    } else {
        it->second.last_seen = now;
        it->second.msg_count += 1;
    }
}

// -----------------------------------------------------------------------------
// on_telemetry
// Updates latest metrics and heartbeat timestamp in the device's own shard.
// -----------------------------------------------------------------------------
void DeviceManager::on_telemetry(const std::string& device_id, const std::string& data) {
    auto now = std::chrono::steady_clock::now();
    Shard& shard = get_shard(device_id);
    std::lock_guard<std::mutex> lock(shard.mutex);

    auto it = shard.devices.find(device_id);
    if (it == shard.devices.end()) {
        shard.devices[device_id] = {device_id, data, now, 1};
        printf("[Manager] device ONLINE: %s, data=\"%s\" (shard_size=%zu)\n",
               device_id.c_str(), data.c_str(), shard.devices.size());
    } else {
        it->second.last_data = data;
        it->second.last_seen = now;
        it->second.msg_count += 1;
    }
}

// -----------------------------------------------------------------------------
// cleanup_expired
// Visits each of the 16 shards ONE AT A TIME. Each loop iteration locks a single
// shard, evicts timed-out devices in that shard, and immediately releases the
// lock at the end of the iteration so other shards stay completely unblocked.
// Uses steady_clock so system wall-clock / NTP adjustments cannot trigger false
// timeout evictions.
// -----------------------------------------------------------------------------
size_t DeviceManager::cleanup_expired(int timeout_sec) {
    auto now = std::chrono::steady_clock::now();
    size_t removed = 0;

    for (size_t i = 0; i < NUM_SHARDS; ++i) {
        // Lock ONLY shard `i` for the duration of this loop iteration (RAII).
        std::lock_guard<std::mutex> lock(shards_[i].mutex);
        auto& dev_map = shards_[i].devices;

        // Safe erase-while-iterating pattern to avoid iterator invalidation.
        for (auto it = dev_map.begin(); it != dev_map.end(); ) {
            auto idle_sec = std::chrono::duration_cast<std::chrono::seconds>(
                now - it->second.last_seen).count();
            if (idle_sec > timeout_sec) {
                printf("[Manager] device OFFLINE (timeout): %s\n",
                       it->first.c_str());
                it = dev_map.erase(it);
                ++removed;
            } else {
                ++it;
            }
        }
        // `lock` goes out of scope here -> shard `i` is unlocked before moving to `i + 1`.
    }
    return removed;
}

// -----------------------------------------------------------------------------
// list_devices
// Collects a snapshot of all online devices across all 16 shards, locking only
// one shard at a time so concurrent writes to other shards are never blocked.
// -----------------------------------------------------------------------------
std::vector<DeviceInfo> DeviceManager::list_devices() const {
    std::vector<DeviceInfo> result;

    for (size_t i = 0; i < NUM_SHARDS; ++i) {
        std::lock_guard<std::mutex> lock(shards_[i].mutex);
        for (const auto& kv : shards_[i].devices) {
            result.push_back(kv.second);
        }
    }
    return result;
}

// -----------------------------------------------------------------------------
// get_device
// Looks up a single device by hashing straight to its shard (O(1) average).
// -----------------------------------------------------------------------------
bool DeviceManager::get_device(const std::string& device_id, DeviceInfo& out) const {
    const Shard& shard = get_shard(device_id);
    std::lock_guard<std::mutex> lock(shard.mutex);

    auto it = shard.devices.find(device_id);
    if (it == shard.devices.end()) {
        return false;
    }
    out = it->second;
    return true;
}

} // namespace devicehub
