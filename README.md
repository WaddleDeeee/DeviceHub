# DeviceHub

[![CI](https://github.com/WaddleDeeee/DeviceHub/actions/workflows/ci.yml/badge.svg)](https://github.com/WaddleDeeee/DeviceHub/actions/workflows/ci.yml)

A high-concurrency, dual-protocol IoT device telemetry gateway written in C++14 on top of [Sogou C++ Workflow](https://github.com/sogou/workflow).

Sogou Workflow provides the underlying `epoll` reactor event loop, worker thread pool, and asynchronous Linux File I/O scheduler. On top of that runtime, DeviceHub implements a custom 12-byte binary wire protocol with strict frame bounds, a 16-shard thread-safe online device registry, a per-device Token Bucket rate limiter, short-write-safe async WAL orchestration, an RFC 8259 JSON HTTP observability control plane, a GoogleTest regression suite, and a response-validating multi-threaded C++ benchmark client.

---

## Architecture

![DeviceHub System Architecture](docs/architecture.svg)

---

## Key Engineering Highlights

- **Bounded Binary Wire Protocol (`DeviceMessage`)**: Fixed 12-byte big-endian header (`magic`, `cmd`, `len`, `checksum`) + variable-length payload capped at `64 KiB` (`MAX_PAYLOAD_SIZE`) before heap allocation to prevent spoofed-header OOM attacks. Outbound serialization uses POSIX scatter-gather I/O (`writev` via `iovec`) to eliminate user-space header/payload concatenation copies; inbound parsing uses an incremental state machine (`append`) handling arbitrary TCP fragmentation and exact sticky-packet byte consumption.
- **16-Shard Lock Concurrency (`DeviceManager` & `RateLimiter`)**: Partitions device state and per-device Token Buckets across 16 independent mutex-protected hash-map shards (`std::hash<std::string> % 16`), using `std::chrono::steady_clock` for NTP-safe timeout eviction and lazy token replenishment while keeping `/devices` snapshots and periodic sweeps decoupled from hot-path updates.
- **Short-Write-Safe Async WAL (`TelemetryLogger`)**: Attaches Sogou Workflow `WFFileIOTask` (`create_pwrite_task`) onto each telemetry request's `SeriesWork` with lock-free byte-range reservation (`std::atomic<off_t>::fetch_add`). Handles POSIX partial/short writes via bounded continuation tasks (`series->push_front`) within the reserved slice, rejects 0-byte stalls and errors cleanly without rolling back shared offsets, and escapes `\r`/`\n` so every record stays single-line.
- **Per-Device Lazy-Refill Token Bucket (`RateLimiter`)**: Protects memory and disk WAL from flooding devices using `O(1)` lazy token replenishment (`std::chrono::steady_clock`), zero background refill threads, and per-device isolation.
- **RFC 8259 JSON Observability & Graceful Shutdown (`HttpAdmin` & `server.cpp`)**: Escapes special characters, control bytes, and invalid UTF-8 in `/devices` JSON output; exposes lock-free `std::atomic` counters on `/metrics` (including `disk_error_count`); handles `SIGINT` and `SIGTERM` by stopping periodic timers and draining in-flight requests before closing the WAL file descriptor.

---

## Consistency, ACK & Durability Semantics

DeviceHub adopts a clear **async page-cache WAL** contract:

1. **ACK Semantics**: In WAL mode, `ACK:<device_id>` is returned **only** after all bytes of the WAL record complete `pwrite()` into the OS Page Cache (including any short-write continuations) and the in-memory `DeviceManager` is updated. This survives application process crashes, but does **not** guarantee power-loss durability (which would require per-request or group-commit `fdatasync()`).
2. **QUERY & `/devices` Semantics**: Always reflect the latest **committed** state. Because `on_telemetry()` runs inside the WAL success callback, a failed write (e.g., disk full or `RLIMIT_FSIZE` short-write failure) returns `ERR:DISK_WRITE`, increments `disk_error_count`, never pollutes `DeviceManager`, and preserves any prior valid value.
3. **Restart Behavior**: `TelemetryLogger` seeks to `SEEK_END` on startup so new records append without overwriting history. In-memory device presence (`DeviceManager`) starts empty on restart; WAL replay / crash recovery is intentionally out of scope for this gateway layer.

---

## Binary Wire Protocol Specification

All multi-byte header fields use **Network Byte Order (Big-Endian)**.

- `HEADER_SIZE = 12` bytes
- `MAX_PAYLOAD_SIZE = 65,536` bytes (`64 KiB`; frames declaring a larger length are rejected immediately on the header with `EMSGSIZE` before `reserve()`)
- `MAX_DEVICE_ID_SIZE = 128` bytes

| Byte Offset | Field | Type | Description |
| :--- | :--- | :--- | :--- |
| `0..1` | `magic` | `uint16_t` | Frame sync marker (`0x5A5A` / `'ZZ'`) |
| `2..3` | `cmd` | `uint16_t` | `1` = `HEARTBEAT`, `2` = `TELEMETRY`, `3` = `REPLY`, `4` = `QUERY` |
| `4..7` | `len` | `uint32_t` | Exact payload length in bytes (`<= 65,536`) |
| `8..11` | `checksum` | `uint32_t` | Base-31 rolling checksum over `cmd` and `payload` bytes |
| `12..12+len-1` | `payload` | `bytes` | Application payload |

### Supported Commands

| Command | Request Payload | Server Reply (`CMD_REPLY`) |
| :--- | :--- | :--- |
| `CMD_HEARTBEAT` (`1`) | `<device_id>` | `PONG:<device_id>`, `ERR:EMPTY_ID`, or `ERR:ID_TOO_LONG` |
| `CMD_TELEMETRY` (`2`) | `<device_id>\|<metrics>` | `ACK:<device_id>`, `ERR:BAD_FORMAT`, `ERR:ID_TOO_LONG`, `ERR:RATE_LIMIT`, or `ERR:DISK_WRITE` |
| `CMD_QUERY` (`4`) | `<device_id>` | `FOUND:<last_data>`, `NOT_FOUND`, or `ERR:BAD_FORMAT` |

---

## Project Layout

```text
devicehub/
├── .github/workflows/ci.yml      # GitHub Actions CI (Release build, CTest, E2E, ASan/UBSan)
├── CMakeLists.txt                # Portable CMake config (auto-detects Workflow or -DWORKFLOW_ROOT)
├── docs/
│   └── architecture.svg          # System architecture diagram
├── src/
│   ├── DeviceMessage.h / .cpp    # Bounded binary wire framing, scatter-gather encode, streaming append
│   ├── DeviceManager.h / .cpp    # 16-shard thread-safe online device registry (steady_clock TTL)
│   ├── RateLimiter.h / .cpp      # 16-shard per-device lazy-refill Token Bucket
│   ├── TelemetryLogger.h / .cpp  # RAII async WAL writer with short-write continuation & atomic offset
│   ├── HttpAdmin.h / .cpp        # Port 8080 HTTP/JSON control plane with RFC 8259 escaping
│   ├── server.cpp                # Entry point, Port 9000 binary dispatcher, patrol timer, SIGINT/SIGTERM
│   └── bench.cpp                 # Multi-threaded POSIX-socket load generator with full ACK validation
└── tests/
    ├── unit_tests.cpp            # 17 GoogleTest cases (framing, bounds, sharding, rate limit, JSON, WAL)
    └── e2e_test.py               # Live TCP/HTTP regression suite (wired into CTest)
```

---

## Build, Run & Test

### Prerequisites
- Linux (tested on Ubuntu 24.04, `GCC 13.3.0`), CMake >= 3.10
- System packages:
  ```bash
  sudo apt update && sudo apt install -y build-essential cmake libssl-dev libgtest-dev
  ```
- [Sogou C++ Workflow](https://github.com/sogou/workflow) (tested at commit `e10e5df9`):
  ```bash
  git clone https://github.com/sogou/workflow.git ../workflow
  cmake -S ../workflow -B ../workflow/build && cmake --build ../workflow/build -j$(nproc)
  ```

### Build (Release)
`CMakeLists.txt` automatically discovers a sibling `../workflow` build, a system installation, or an explicit `-DWORKFLOW_ROOT=/path/to/workflow`:
```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
# Or if Workflow lives elsewhere:
# cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DWORKFLOW_ROOT=/path/to/workflow
cmake --build build -j$(nproc)
```

### Run Server
```bash
# Usage: ./build/devicehub_server [bin_port=9000] [http_port=8080] [rate_per_sec=5000] [burst=500] [wal_path=telemetry.log|none]
./build/devicehub_server 9000 8080 5000 500 telemetry.log

# In-memory mode (disables WAL for baseline benchmarking):
./build/devicehub_server 9000 8080 1000000 1000000 none
```

Inspect live state via HTTP:
```bash
curl -s http://127.0.0.1:8080/health
curl -s http://127.0.0.1:8080/devices
curl -s http://127.0.0.1:8080/metrics
```

### Run Unit Tests (GoogleTest + CTest & ASan/UBSan)
```bash
ctest --test-dir build --output-on-failure

# Optional AddressSanitizer + UndefinedBehaviorSanitizer check:
cmake -S . -B build-asan -DCMAKE_BUILD_TYPE=Debug -DCMAKE_CXX_FLAGS=-fsanitize=address,undefined
cmake --build build-asan --target devicehub_tests -j$(nproc)
ASAN_OPTIONS=detect_leaks=1 ctest --test-dir build-asan --output-on-failure
```

### Run Benchmark Client
`devicehub_bench` validates response `magic`, `cmd`, length ceiling, checksum, and exact `ACK:<device_id>` payload on every request, categorizing rate limits, disk errors, protocol errors, network timeouts, and unexecuted requests separately:
```bash
# Usage: ./build/devicehub_bench [clients=100] [reqs_per_client=1000] [host=127.0.0.1] [port=9000] [timeout_ms=5000]
./build/devicehub_bench 100 3000 127.0.0.1 9000 10000
```

---

## Benchmark Results

Measured from the same Release binary across **3 runs per mode** (`100` concurrent persistent TCP clients × `3,000` sequential telemetry requests = `300,000` planned requests per run; payload `bench-dev-<i>|temp=36.5,cpu=42%`; rate limiter raised to `1,000,000/s` so zero requests are throttled):

- **Environment**: 4-vCPU Ubuntu 24.04 VM (`Linux 7.0.0-43-generic`), `GCC 13.3.0` (`-O3` Release), Sogou Workflow `e10e5df9`, loopback (`127.0.0.1`, client and server sharing the VM CPU).
- **Success Criterion**: Every request verified for valid wire header, checksum, and exact `ACK:<device_id>` body. Latencies reflect successful ACKs only.

| Mode | Verified ACKs / Run | Non-ACK Error Rate | Median ACK QPS (3-Run Range) | Avg Latency | P50 | P95 | P99 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **In-Memory (`wal=none`)** | 300,000 / 300,000 | 0.00% | **215,236 ack/s** (`212.6k – 215.5k`) | 0.441 ms | 0.371 ms | 0.982 ms | **1.620 ms** |
| **Async WAL (`pwrite` + Deferred ACK)** | 300,000 / 300,000 | 0.00% | **142,082 ack/s** (`136.9k – 145.6k`) | 0.688 ms | 0.603 ms | 1.356 ms | **2.101 ms** |

- **WAL Overhead**: Performing non-blocking async `pwrite()` with full-length verification and updating `DeviceManager` only upon commit retains **~66% of pure in-memory throughput (~142k verified ack/s)** with a `2.10 ms` P99 latency.
- **WAL Content Integrity Verified**: Across all 3 WAL runs, `telemetry.log` contained exact `300,000` regex-validated lines (`12,570,000` bytes), `0` malformed lines, and exact `3,000` records for every single one of the `100 / 100` simulated devices.
- **Test & Sanitizer Verification**: `17 / 17` GoogleTest cases pass under both Release (`1.79s`) and Debug ASan + UBSan + LeakSanitizer (`1.97s`), alongside end-to-end verification of `/dev/full`, `RLIMIT_FSIZE=32` short writes, RFC 8259 JSON escaping, and rate-limited benchmark accounting.
- **Benchmark Caveats**: Loopback tests share 4 vCPUs between client and server and use sequential request-response per connection; these numbers measure single-host loopback overhead and do not represent cross-network capacity or `fdatasync` disk-flush throughput.
