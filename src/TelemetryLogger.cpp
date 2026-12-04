#include "TelemetryLogger.h"

#include <fcntl.h>  // open(), O_WRONLY, O_CREAT
#include <stdio.h>  // perror()
#include <time.h>   // time()
#include <unistd.h> // lseek(), close()

#include <utility>

namespace devicehub {

namespace {

// Escape backslashes and CR/LF so every WAL record stays unambiguously on one line.
std::string escape_log_field(const std::string& s) {
    std::string out;
    out.reserve(s.size());
    for (char c : s) {
        if (c == '\\') {
            out += "\\\\";
        } else if (c == '\n') {
            out += "\\n";
        } else if (c == '\r') {
            out += "\\r";
        } else {
            out.push_back(c);
        }
    }
    return out;
}

// Heap-owned state for a single logical WAL record across 1+ async pwrite tasks.
// Ownership transfers cleanly from each WFFileIOTask callback to either the
// next continuation task or deletion upon completion/failure.
struct WriteContext {
    int                       fd;
    std::string               line;
    off_t                     base_offset;
    size_t                    written;
    int                       retries;
    std::function<void(bool)> on_done;
};

WFFileIOTask* schedule_chunk(WriteContext* ctx) {
    const char*  buf       = ctx->line.data() + ctx->written;
    const size_t remaining = ctx->line.size() - ctx->written;
    const off_t  pos       = ctx->base_offset + static_cast<off_t>(ctx->written);

    return WFTaskFactory::create_pwrite_task(
        ctx->fd, buf, remaining, pos,
        [ctx](WFFileIOTask* t) {
            const bool io_ok = (t->get_state() == WFT_STATE_SUCCESS);
            const long n     = t->get_retval();

            auto action = TelemetryLogger::advance_write(
                ctx->line.size(), ctx->written, ctx->retries, io_ok, n);

            if (action == TelemetryLogger::WriteAction::kRetry) {
                SeriesWork* series = series_of(t);
                if (series != nullptr) {
                    // Insert immediately ahead of any subsequent tasks so the
                    // full record finishes before the network reply is sent.
                    series->push_front(schedule_chunk(ctx));
                    return;
                }
                action = TelemetryLogger::WriteAction::kFail;
            }

            const bool ok = (action == TelemetryLogger::WriteAction::kComplete);
            auto cb = std::move(ctx->on_done);
            delete ctx;
            if (cb) {
                cb(ok);
            }
        });
}

} // namespace

TelemetryLogger::WriteAction TelemetryLogger::advance_write(size_t total_len,
                                                            size_t& written,
                                                            int& retries,
                                                            bool io_success,
                                                            long retval,
                                                            int max_retries) {
    // Reject task errors, negative errno returns, and 0-byte stalls (no progress).
    if (!io_success || retval <= 0) {
        return WriteAction::kFail;
    }

    const size_t remaining = (written <= total_len) ? (total_len - written) : 0;
    const size_t n = static_cast<size_t>(retval);
    if (n > remaining) {
        return WriteAction::kFail;
    }

    written += n;
    if (written == total_len) {
        return WriteAction::kComplete;
    }

    // Short write made forward progress: retry the remaining slice up to budget.
    ++retries;
    if (retries > max_retries) {
        return WriteAction::kFail;
    }
    return WriteAction::kRetry;
}

TelemetryLogger::TelemetryLogger() : fd_(-1), offset_(0) {}

TelemetryLogger::~TelemetryLogger() {
    close_file();
}

bool TelemetryLogger::open_file(const std::string& path) {
    close_file();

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
    // 1. Allocate the write context on the heap so both the formatted record
    //    and continuation state outlive the caller's stack frame until all
    //    pwrite chunks complete.
    auto* ctx = new WriteContext();
    ctx->fd   = fd_;
    ctx->line = std::to_string(time(nullptr)) + " "
              + escape_log_field(device_id) + " "
              + escape_log_field(metrics) + "\n";
    ctx->written = 0;
    ctx->retries = 0;
    ctx->on_done = std::move(on_done);

    // 2. Atomically reserve [base_offset, base_offset + line.size()) lock-free.
    //    On partial failure, we intentionally do NOT fetch_sub offset_ because
    //    concurrent writers may already have reserved higher ranges.
    ctx->base_offset = offset_.fetch_add(
        static_cast<off_t>(ctx->line.size()), std::memory_order_relaxed);

    // 3. Kick off the first async pwrite chunk; short writes self-continue.
    return schedule_chunk(ctx);
}

} // namespace devicehub
