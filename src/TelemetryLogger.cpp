#include "TelemetryLogger.h"

#include <fcntl.h>  // open(), O_WRONLY, O_CREAT
#include <stdio.h>  // perror()
#include <time.h>   // time()
#include <unistd.h> // lseek(), close()

namespace devicehub {

TelemetryLogger::TelemetryLogger() : fd_(-1), offset_(0) {}

TelemetryLogger::~TelemetryLogger() {
    close_file();
}

bool TelemetryLogger::open_file(const std::string& path) {
    // Open without O_APPEND: each async pwrite receives an exact atomic offset.
    fd_ = open(path.c_str(), O_WRONLY | O_CREAT, 0644);
    if (fd_ < 0) {
        perror("Failed to open telemetry log");
        return false;
    }

    // Resume at current EOF so server restarts append rather than overwrite.
    off_t end_pos = lseek(fd_, 0, SEEK_END);
    offset_.store(end_pos > 0 ? end_pos : 0, std::memory_order_relaxed);
    return true;
}

void TelemetryLogger::close_file() {
    if (fd_ >= 0) {
        close(fd_);
        fd_ = -1;
    }
}

WFFileIOTask* TelemetryLogger::create_write_task(const std::string& device_id,
                                                 const std::string& metrics,
                                                 std::function<void(bool)> on_done) {
    // 1. Allocate the formatted log line on the heap so the buffer outlives
    //    the caller's stack frame until the async pwrite finishes.
    auto* line = new std::string(
        std::to_string(time(nullptr)) + " " + device_id + " " + metrics + "\n");

    // 2. Atomically reserve [my_offset, my_offset + line->size()) lock-free.
    off_t my_offset = offset_.fetch_add(
        static_cast<off_t>(line->size()), std::memory_order_relaxed);

    // 3. Create the async file write task; free the heap buffer inside the callback.
    return WFTaskFactory::create_pwrite_task(
        fd_, line->data(), line->size(), my_offset,
        [line, on_done](WFFileIOTask* t) {
            bool ok = (t->get_state() == WFT_STATE_SUCCESS && t->get_retval() >= 0);
            delete line;
            if (on_done) {
                on_done(ok);
            }
        });
}

} // namespace devicehub
