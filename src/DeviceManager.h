// =============================================================================
// DeviceManager.h - 16-Shard Thread-Safe In-Memory Online Device Registry
//
// Architectural Role:
//   Completely decoupled from networking and Sogou Workflow. It acts as the
//   shared state store accessed concurrently by three actors inside
//   devicehub_server:
//     1. Port 9000 binary worker threads : write/update device state on arrival
//     2. Background 5-second timer task  : evict stale / timed-out devices
//     3. Port 8080 HTTP admin threads    : read a snapshot of online devices
//
// Concurrency Safety:
//   Device entries are partitioned across 16 independent shards (each guarded
//   by its own RAII std::mutex) to minimize lock contention under concurrent
//   worker traffic, snapshots, and periodic timeout sweeps.
// =============================================================================

#ifndef DEVICEHUB_DEVICE_MANAGER_H
#define DEVICEHUB_DEVICE_MANAGER_H

#include <stdint.h>       // uint64_t
#include <stdio.h>        // printf()

#include <chrono>         // std::chrono::steady_clock (monotonic timeout clock)
#include <functional>     // std::hash
#include <mutex>          // std::mutex, std::lock_guard
#include <string>
#include <unordered_map>  // O(1) average lookup hash table
#include <vector>

namespace devicehub {

// Snapshot of a single connected device's latest status.
struct DeviceInfo {
    std::string device_id;                           // Unique device identifier, e.g., "sensor-01"
    std::string last_data;                           // Latest telemetry payload, e.g., "temp=36.5"
    std::chrono::steady_clock::time_point last_seen; // Monotonic timestamp (immune to NTP jumps)
    uint64_t    msg_count;                           // Cumulative packets received from this device
};

class DeviceManager {
public:
    // -------------------------------------------------------------------------
    // on_heartbeat
    // Refreshes the device's `last_seen` timestamp and increments `msg_count`.
    // Registers a new entry and logs ONLINE if the device is not yet tracked.
    // -------------------------------------------------------------------------
    void on_heartbeat(const std::string& device_id);

    // -------------------------------------------------------------------------
    // on_telemetry
    // Updates latest sensor metrics (`last_data`), `last_seen`, and `msg_count`.
    // Registers the device automatically if this is its first packet.
    // -------------------------------------------------------------------------
    void on_telemetry(const std::string& device_id, const std::string& data);

    // -------------------------------------------------------------------------
    // cleanup_expired
    // Visits each shard one at a time and evicts any device silent for more
    // than `timeout_sec` seconds (detects abrupt power loss / network drops
    // where TCP FIN is never received). Returns the number of evicted devices.
    // -------------------------------------------------------------------------
    size_t cleanup_expired(int timeout_sec);

    // -------------------------------------------------------------------------
    // list_devices
    // Returns a thread-safe value copy (snapshot) of all currently online
    // devices so callers (e.g., the HTTP /devices handler) can format JSON
    // without holding any shard mutex while doing string formatting or I/O.
    // -------------------------------------------------------------------------
    std::vector<DeviceInfo> list_devices() const;

    // -------------------------------------------------------------------------
    // get_device
    // Looks up a single device by `device_id` in its target shard (O(1) avg).
    // Populates `out` and returns true if found; returns false otherwise.
    // -------------------------------------------------------------------------
    bool get_device(const std::string& device_id, DeviceInfo& out) const;

private:
    // Sharded Locking (16 independent shards) to reduce mutex contention
    // across Workflow's handler worker threads.
    static constexpr size_t NUM_SHARDS = 16;

    struct Shard {
        // `mutable` permits locking inside const read methods (list_devices,
        // get_device) without logically mutating the registry state.
        mutable std::mutex mutex;
        std::unordered_map<std::string, DeviceInfo> devices;
    };

    // Deterministically maps a device_id to one of the 16 shards (0..15).
    // Both mutable and const overloads are provided for write vs read paths.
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
