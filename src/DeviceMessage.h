// =============================================================================
// DeviceMessage.h - Custom Binary Wire Protocol Definition for DeviceHub
//
// Why do we need a custom wire protocol?
//   TCP is a raw byte stream with NO built-in message boundaries. Two messages
//   sent back-to-back may arrive merged ("sticky packets"), or a single message
//   may be split across multiple reads ("partial / fragmented packets").
//
// Wire Frame Format (Fixed 12-byte Header + Variable-Length Payload):
//   +------------+----------+----------+--------------+------------------+
//   | magic (2B) | cmd (2B) | len (4B) | checksum(4B) | payload (len B)  |
//   +------------+----------+----------+--------------+------------------+
//   - All multi-byte integers on the wire use Network Byte Order (Big-Endian).
//   - magic    : Constant 0x5A5A ('Z','Z' in ASCII) to reject invalid traffic.
//   - cmd      : Command ID (heartbeat, telemetry, reply, or status query).
//   - len      : Exact byte length of the payload that follows the header.
//   - checksum : Integrity check over (cmd + payload) to detect corruption.
//   - payload  : Application data (e.g., "sensor-01|temp=36.5").
//
// How does this integrate with Sogou Workflow?
//   By inheriting from protocol::ProtocolMessage and overriding encode() and
//   append(), we can plug DeviceMessage directly into WFServer<Req, Resp>.
//   Workflow's epoll I/O engine will automatically invoke:
//     - append() when raw bytes arrive from the TCP socket (deserialization).
//     - encode() when sending a response back to the client (serialization).
// =============================================================================

#ifndef DEVICEHUB_DEVICE_MESSAGE_H
#define DEVICEHUB_DEVICE_MESSAGE_H

#include <stdint.h> // Fixed-width integer types: uint8_t, uint16_t, uint32_t
#include <string>
#include "workflow/ProtocolMessage.h"

namespace devicehub {

// Fixed protocol constants evaluated at compile time (constexpr).
static constexpr uint16_t FRAME_MAGIC        = 0x5A5A;      // 2-byte frame sync marker ('ZZ')
static constexpr size_t   HEADER_SIZE        = 12;          // 2(magic) + 2(cmd) + 4(len) + 4(checksum)
static constexpr uint32_t MAX_PAYLOAD_SIZE   = 64 * 1024;   // 64 KiB hard payload ceiling (anti-OOM)
static constexpr size_t   MAX_FRAME_SIZE     = HEADER_SIZE + MAX_PAYLOAD_SIZE;
static constexpr size_t   MAX_DEVICE_ID_SIZE = 128;         // Max allowed length for device_id

// Supported command types carried in the 2-byte `cmd` header field.
enum Command : uint16_t {
    CMD_HEARTBEAT = 1, // Keep-alive ping from a device (payload = device_id)
    CMD_TELEMETRY = 2, // Sensor data upload (payload = "device_id|metrics")
    CMD_REPLY     = 3, // Server acknowledgment / response frame
    CMD_QUERY     = 4, // Query latest cached telemetry by device_id
};

class DeviceMessage : public protocol::ProtocolMessage {
public:
    // Use compiler-generated default constructor and destructor.
    // Because payload_ is a std::string, memory is managed automatically (RAII).
    DeviceMessage() = default;
    ~DeviceMessage() override = default;

    // Explicitly default C++11 move constructor and move assignment operator.
    // Declaring a custom destructor suppresses implicit move operations in C++11;
    // restoring them allows Workflow to transfer ownership of payload_ without
    // making expensive deep copies.
    DeviceMessage(DeviceMessage&&) = default;
    DeviceMessage& operator=(DeviceMessage&&) = default;

    // -------------------------------------------------------------------------
    // High-Level Application Getters & Setters
    // Business logic in server.cpp interacts ONLY with these clean accessors
    // and never touches raw byte buffers.
    // -------------------------------------------------------------------------
    void set_cmd(uint16_t cmd) { cmd_ = cmd; }
    uint16_t get_cmd() const { return cmd_; }

    void set_payload(const std::string& data) { payload_ = data; }
    const std::string& get_payload() const { return payload_; }

    // Deterministic checksum shared by both sender (encode / bench) and
    // receiver (append) to verify frame integrity.
    static uint32_t calc_checksum(uint16_t cmd, const char* data, size_t len);

protected:
    // -------------------------------------------------------------------------
    // Workflow Framework Hooks (Invoked automatically by Workflow internals)
    // Application code never calls encode() or append() directly.
    // -------------------------------------------------------------------------

    // Serialization hook (outbound):
    // Populates Linux scatter-gather I/O `vectors[]` with pointers to our
    // 12-byte header and payload so Workflow can transmit them via writev()
    // without copying the payload into a single contiguous buffer.
    // Returns the number of iovec entries populated (1 or 2), or -1 on error.
    int encode(struct iovec vectors[], int max) override;

    // Streaming deserialization hook (inbound):
    // Called incrementally by Workflow's poller thread as raw TCP bytes arrive.
    //   - buf  : Pointer to newly received bytes from the kernel socket buffer.
    //   - size : [in] bytes available in buf; [out] exact bytes consumed by this
    //            message (crucial so trailing bytes of a sticky next frame are
    //            preserved for the next message).
    // Returns:
    //    0 -> Frame incomplete; keep feeding more bytes on subsequent reads.
    //    1 -> Complete, valid frame assembled; ready to dispatch to process().
    //   -1 -> Protocol violation (bad magic, oversize, or checksum mismatch);
    //         Workflow will close the connection.
    int append(const void* buf, size_t* size) override;

private:
    // Decoded / outbound application fields.
    uint16_t    cmd_           = 0;
    std::string payload_;

    // Staging buffer for the serialized 12-byte outbound header.
    // Must stay alive as a member variable until Workflow finishes writev().
    uint8_t     send_head_[HEADER_SIZE] = {0};

    // Incremental parser state for inbound streaming deserialization.
    // Persists across multiple append() calls when TCP fragments a single frame.
    uint8_t     recv_head_[HEADER_SIZE] = {0}; // Partial header accumulator
    size_t      head_received_ = 0;            // Number of header bytes received so far (0..12)
    uint32_t    body_size_     = 0;            // Expected payload length parsed from header
    uint32_t    expected_crc_  = 0;            // Expected checksum parsed from header
};

// Semantic aliases so WFServer<DeviceRequest, DeviceResponse> reads naturally.
using DeviceRequest  = DeviceMessage;
using DeviceResponse = DeviceMessage;

} // namespace devicehub

#endif // DEVICEHUB_DEVICE_MESSAGE_H
