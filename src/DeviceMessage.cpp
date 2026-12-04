// =============================================================================
// DeviceMessage.cpp - Binary Frame Serialization (encode) & Deserialization (append)
// =============================================================================

#include "DeviceMessage.h"

#include <arpa/inet.h> // htons(), htonl(), ntohs(), ntohl() for endianness conversion
#include <errno.h>     // POSIX error codes (ENOBUFS, EBADMSG) expected by Workflow
#include <string.h>    // memcpy() for safe unaligned byte copying
#include <sys/uio.h>   // struct iovec for scatter-gather I/O (writev)
#include <algorithm>   // std::min()

namespace devicehub {

// -----------------------------------------------------------------------------
// calc_checksum
// Computes a lightweight rolling hash (base-31 polynomial) over `cmd` and all
// bytes of `data`. Both sender and receiver run the exact same formula; any
// bit flip or truncation during transmission causes a mismatch.
// -----------------------------------------------------------------------------
uint32_t DeviceMessage::calc_checksum(uint16_t cmd, const char* data, size_t len) {
    uint32_t sum = cmd;
    for (size_t i = 0; i < len; ++i) {
        // Cast to uint8_t so negative signed char values do not sign-extend.
        sum = (sum * 31) + static_cast<uint8_t>(data[i]);
    }
    return sum;
}

// -----------------------------------------------------------------------------
// encode (Outbound: C++ Object -> Wire Bytes via Scatter-Gather I/O)
// Called automatically by Workflow when transmitting a response/request frame.
// -----------------------------------------------------------------------------
int DeviceMessage::encode(struct iovec vectors[], int max) {
    // We need at most 2 iovec slots: [0] for the 12-byte header, [1] for payload.
    if (max < 2) {
        errno = ENOBUFS;
        return -1;
    }

    if (payload_.size() > MAX_PAYLOAD_SIZE) {
        errno = EMSGSIZE;
        return -1;
    }

    // Step 1: Convert multi-byte header integers from Host Byte Order (typically
    // little-endian on x86_64) to Network Byte Order (big-endian) so machines
    // with different CPU architectures interpret the header identically.
    uint16_t net_magic = htons(FRAME_MAGIC);
    uint16_t net_cmd   = htons(cmd_);
    uint32_t net_len   = htonl(static_cast<uint32_t>(payload_.size()));
    uint32_t net_crc   = htonl(calc_checksum(cmd_, payload_.data(), payload_.size()));

    // Step 2: Pack the 4 header fields contiguously into send_head_[0..11].
    // Layout: [0..1]=magic, [2..3]=cmd, [4..7]=len, [8..11]=checksum.
    memcpy(send_head_ + 0, &net_magic, 2);
    memcpy(send_head_ + 2, &net_cmd,   2);
    memcpy(send_head_ + 4, &net_len,   4);
    memcpy(send_head_ + 8, &net_crc,   4);

    // Step 3: Populate the scatter-gather list `vectors[]`.
    // Each iovec entry holds ONLY a memory pointer and length (no payload copy).
    // Workflow passes this array to Linux writev() to send both parts in one call.
    vectors[0].iov_base = send_head_;
    vectors[0].iov_len  = HEADER_SIZE;

    if (!payload_.empty()) {
        // iov_base is non-const void* in POSIX, though writev() only reads it.
        vectors[1].iov_base = const_cast<char*>(payload_.data());
        vectors[1].iov_len  = payload_.size();
        return 2; // Tell Workflow to transmit 2 buffers: header + payload.
    }

    // Empty payload (e.g., bare heartbeat): only transmit the 12-byte header.
    return 1;
}

// -----------------------------------------------------------------------------
// append (Inbound: Raw TCP Byte Stream -> Complete DeviceMessage)
// Called automatically by Workflow's epoll poller thread whenever bytes arrive.
// Handles arbitrary TCP fragmentation (partial reads) and boundary isolation.
// -----------------------------------------------------------------------------
int DeviceMessage::append(const void* buf, size_t* size) {
    // Use a byte pointer (`ptr`) as a sliding cursor across the incoming buffer.
    const uint8_t* ptr = static_cast<const uint8_t*>(buf);
    size_t left     = *size; // Unread bytes remaining in `buf` during this call
    size_t consumed = 0;     // Total bytes consumed by THIS message in this call

    // =========================================================================
    // Stage 1: Accumulate the fixed 12-byte header
    // =========================================================================
    if (head_received_ < HEADER_SIZE) {
        size_t need = HEADER_SIZE - head_received_; // Remaining header bytes needed
        size_t take = std::min(need, left);         // Take only what is available

        // Append into recv_head_ starting where the previous call left off.
        memcpy(recv_head_ + head_received_, ptr, take);
        head_received_ += take;
        ptr      += take; // Advance sliding cursor past the bytes we just read
        left     -= take;
        consumed += take;

        // If header is still incomplete (< 12 bytes), wait for the next TCP read.
        if (head_received_ < HEADER_SIZE) {
            *size = consumed;
            return 0; // Incomplete frame
        }

        // All 12 header bytes are now present. Unpack fields safely via memcpy()
        // (avoids strict-aliasing / unaligned-access UB) and convert from
        // Network Byte Order (big-endian) back to Host Byte Order.
        uint16_t net_magic = 0, net_cmd = 0;
        uint32_t net_len = 0, net_crc = 0;
        memcpy(&net_magic, recv_head_ + 0, 2);
        memcpy(&net_cmd,   recv_head_ + 2, 2);
        memcpy(&net_len,   recv_head_ + 4, 4);
        memcpy(&net_crc,   recv_head_ + 8, 4);

        uint16_t magic = ntohs(net_magic);
        cmd_           = ntohs(net_cmd);
        body_size_     = ntohl(net_len);
        expected_crc_  = ntohl(net_crc);

        // Validate magic marker and enforce BOTH our hard protocol ceiling
        // (MAX_PAYLOAD_SIZE) and any tighter Workflow size_limit BEFORE reserve().
        if (magic != FRAME_MAGIC) {
            errno = EBADMSG;
            return -1; // Protocol error -> Workflow drops connection
        }

        const size_t effective_limit =
            std::min<size_t>(MAX_PAYLOAD_SIZE, this->size_limit);
        if (body_size_ > effective_limit) {
            errno = EMSGSIZE;
            return -1; // Oversize frame -> reject immediately without allocating
        }

        // Pre-allocate exact capacity for payload_ to avoid repeated heap
        // reallocations and copies if the body arrives in multiple TCP chunks.
        if (body_size_ > 0) {
            payload_.reserve(body_size_);
        }
    }

    // =========================================================================
    // Stage 2: Accumulate `body_size_` bytes of payload
    // =========================================================================
    size_t body_need = body_size_ - payload_.size(); // Remaining body bytes needed
    size_t body_take = std::min(body_need, left);    // Do not over-read next frame!
    if (body_take > 0) {
        // std::string::append expects const char*; reinterpret raw byte pointer.
        payload_.append(reinterpret_cast<const char*>(ptr), body_take);
        consumed += body_take;
    }

    // Report exact number of bytes consumed back to Workflow via output param.
    *size = consumed;

    // If payload is still incomplete, wait for more TCP data.
    if (payload_.size() < body_size_) {
        return 0; // Incomplete frame
    }

    // =========================================================================
    // Stage 3: Integrity verification
    // =========================================================================
    uint32_t actual_crc = calc_checksum(cmd_, payload_.data(), payload_.size());
    if (actual_crc != expected_crc_) {
        errno = EBADMSG;
        return -1; // Corrupted frame -> reject
    }

    // Full message successfully decoded and verified!
    // Workflow will now dispatch this task to our server's process() callback.
    return 1;
}

} // namespace devicehub
