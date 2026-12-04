#ifndef DEVICEHUB_TELEMETRY_LOGGER_H
#define DEVICEHUB_TELEMETRY_LOGGER_H

#include <sys/types.h> // off_t

#include <atomic>
#include <functional>
#include <string>

#include "workflow/WFTaskFactory.h" // WFFileIOTask

namespace devicehub {

// =============================================================================
// TelemetryLogger - Async Append-Only WAL (Write-Ahead Log)
//
// Persists incoming device telemetry records asynchronously via Sogou
// Workflow's Linux File I/O subsystem (create_pwrite_task) without blocking
// network handler threads.
//
// Key design points:
//   - RAII ownership of the Linux file descriptor (auto-closed on destruction).
//   - Lock-free byte-range reservation via std::atomic<off_t>::fetch_add so
//     concurrent pwrite tasks write to non-overlapping regions with zero mutex.
//   - Heap-allocated write buffer freed inside the async completion callback.
// =============================================================================
class TelemetryLogger {
public:
    // Upper bound on consecutive short-write continuations per record so
    // pathological filesystems cannot trigger unbounded retries.
    static constexpr int MAX_SHORT_WRITE_RETRIES = 8;

    enum class WriteAction {
        kComplete, // Full record written; invoke caller callback with true
        kRetry,    // Short write made forward progress; schedule remaining bytes
        kFail      // I/O error, 0-byte stall, or retry budget exhausted
    };

    // Pure state-machine step shared by production pwrite callbacks and unit tests.
    // Updates `written` and `retries` in place and returns the next action.
    static WriteAction advance_write(size_t total_len,
                                     size_t& written,
                                     int& retries,
                                     bool io_success,
                                     long retval,
                                     int max_retries = MAX_SHORT_WRITE_RETRIES);

    TelemetryLogger();
    ~TelemetryLogger();

    // Non-copyable: owns an OS file descriptor.
    TelemetryLogger(const TelemetryLogger&) = delete;
    TelemetryLogger& operator=(const TelemetryLogger&) = delete;

    // Open (or create) the log file and resume writing at the current EOF.
    bool open_file(const std::string& path);

    // Close the file descriptor explicitly (safe to call multiple times).
    void close_file();

    bool is_open() const { return fd_ >= 0; }

    // Build an async WFFileIOTask that appends "<timestamp> <device_id> <metrics>\n"
    // with automatic short-write continuation within its atomically reserved range.
    // The caller attaches the returned task to a SeriesWork via push_back().
    // `on_done(true)` is invoked ONLY after all bytes are written;
    // `on_done(false)` is invoked once on any error, 0-byte stall, or retry exhaustion.
    WFFileIOTask* create_write_task(const std::string& device_id,
                                    const std::string& metrics,
                                    std::function<void(bool)> on_done);

private:
    int fd_;
    std::atomic<off_t> offset_;
};

} // namespace devicehub

#endif // DEVICEHUB_TELEMETRY_LOGGER_H
