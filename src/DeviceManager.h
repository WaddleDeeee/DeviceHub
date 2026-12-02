// =============================================================================
// DeviceManager.h - Thread-Safe In-Memory Online Device Registry
//
// Architectural Role:
//   Completely decoupled from networking and Sogou Workflow. It acts as the
//   shared state store ("whiteboard") accessed concurrently by three actors
//   inside devicehub_server:
//     1. Port 9000 binary worker threads : write/update device state on arrival
//     2. Background 5-second timer task  : evict stale / timed-out devices
//     3. Port 8080 HTTP admin threads    : read a snapshot of online devices
//
// Concurrency Safety:
//   All public methods synchronize access to `devices_` using `std::mutex`
//   wrapped in RAII `std::lock_guard` to prevent data races and deadlocks.
// =============================================================================

#ifndef DEVICEHUB_DEVICE_MANAGER_H
#define DEVICEHUB_DEVICE_MANAGER_H

#include <stdio.h>
#include <time.h>         // time(), time_t (Unix epoch seconds)
#include <mutex>          // std::mutex, std::lock_guard
#include <string>
#include <unordered_map>  // O(1) average lookup hash table
#include <vector>
#include <stdint.h>
#include <functional>

namespace devicehub {

// Snapshot of a single connected device's latest status.
struct DeviceInfo {
    std::string device_id; // Unique device identifier, e.g., "sensor-01"
    std::string last_data; // Latest telemetry payload, e.g., "temp=36.5"
    time_t      last_seen; // Timestamp (seconds) of the last received packet
    uint64_t    msg_count;
};

class DeviceManager {
public:
    // -------------------------------------------------------------------------
    // on_heartbeat
    // Refreshes the device's `last_seen` timestamp. If the device was not yet
    // registered, creates a new entry and logs an ONLINE event.
    // -------------------------------------------------------------------------
    void on_heartbeat(const std::string& device_id);

    // -------------------------------------------------------------------------
    // on_telemetry
    // Updates both the latest sensor metrics (`last_data`) and `last_seen`.
    // Registers the device automatically if this is its first packet.
    // -------------------------------------------------------------------------
    void on_telemetry(const std::string& device_id, const std::string& data);

    // -------------------------------------------------------------------------
    // cleanup_expired
    // Scans the registry and evicts any device that has been silent for more
    // than `timeout_sec` seconds (detects abrupt power loss / network drops
    // where TCP FIN is never received). Returns the number of evicted devices.
    // -------------------------------------------------------------------------
    size_t cleanup_expired(int timeout_sec);

    // -------------------------------------------------------------------------
    // list_devices
    // Returns a thread-safe value copy (snapshot) of all currently online
    // devices so callers (e.g., the HTTP /devices handler) can format JSON
    // without holding the mutex while doing string formatting or I/O.
    // -------------------------------------------------------------------------
    std::vector<DeviceInfo> list_devices() const;

    bool get_device(const std::string& device_id, DeviceInfo& out) const;

private:
    // Sharded Locking (16 independent shards) to reduce mutex contention
    // across Workflow's handler worker threads.
    static constexpr size_t NUM_SHARDS = 16;

    struct Shard {
        mutable std::mutex mutex;
        std::unordered_map<std::string, DeviceInfo> devices;
    };

    // Deterministically maps a device_id to one of the 16 shards (0..15).
    Shard& get_shard(const std::string& device_id) {
        size_t idx = std::hash<std::string>()(device_id) % NUM_SHARDS;
        return shards_[idx];
    }

    const Shard& get_shard(const std::string& device_id) const {
        size_t idx = std::hash<std::string>()(device_id) % NUM_SHARDS;
        return shards_[idx];
    }

    Shard shards_[NUM_SHARDS];
};

} // namespace devicehub

#endif // DEVICEHUB_DEVICE_MANAGER_H
