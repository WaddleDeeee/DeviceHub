# DeviceHub

A high-concurrency, dual-protocol IoT device telemetry gateway written in C++14 on top of [Sogou C++ Workflow](https://github.com/sogou/workflow).

DeviceHub handles persistent binary telemetry connections on a custom 12-byte wire protocol while simultaneously exposing an HTTP/JSON observability control plane, per-device Token Bucket rate limiting, and non-blocking async Write-Ahead Log (WAL) disk persistence inside a single multi-reactor process.

---

## Architecture

```text
  [IoT Devices / Bench Clients]                   [Ops / Monitoring / curl]
     | (12-byte Binary TCP)                          | (HTTP/1.1 + JSON)
     v                                               v
  Port 9000: DeviceServer (Data Plane)          Port 8080: WFHttpServer (Control Plane)
     |  1. DeviceMessage::append()                   |  HttpAdmin::handle()
     |     - Fragmentation & sticky framing          |    - GET /devices
     |     - Magic & rolling checksum verify         |    - GET /health
     |  2. RateLimiter::allow(dev_id)                |    - GET /metrics
     |     - 16-shard lazy-refill Token Bucket       |
     |  3. DeviceManager (16-shard registry) <-------+
     |  4. TelemetryLogger (Async WAL)
     |     - Lock-free atomic offset reservation
     |     - Workflow SeriesWork + create_pwrite_task
     |     - Deferred ACK sent only after write completes
     v
  [telemetry.log] (Append-Only WAL)

  Background Patrol: Self-rescheduling named WFTimerTask (every 5s)
    - Evicts devices idle > 10s
    - Cleans up stale rate-limiter buckets idle > 60s
```

---

## Key Engineering Highlights

- **Custom Binary Wire Protocol (`DeviceMessage`)**: Fixed 12-byte big-endian header (`magic`, `cmd`, `len`, `checksum`) + variable-length payload. Uses POSIX scatter-gather I/O (`writev` via `iovec`) for zero-copy payload encoding and an incremental state-machine parser (`append`) that cleanly handles arbitrary TCP fragmentation and sticky packet boundaries.
- **16-Shard Lock Concurrency (`DeviceManager` & `RateLimiter`)**: Partitions device state and per-device Token Buckets across 16 independent mutex-protected hash-map shards (`std::hash<std::string> % 16`), minimizing cross-device contention while keeping `list_devices()` snapshots and periodic timeout sweeps from blocking hot-path updates.
- **Non-Blocking Async WAL Persistence (`TelemetryLogger`)**: Attaches Sogou Workflow `WFFileIOTask` (`create_pwrite_task`) onto each request's `SeriesWork`. Handler threads return immediately without blocking on disk I/O, while Workflow defers sending the client `ACK` until the write callback succeeds. Concurrent writers reserve non-overlapping file byte ranges lock-free via `std::atomic<off_t>::fetch_add`.
- **Per-Device Lazy-Refill Token Bucket (`RateLimiter`)**: Protects memory and disk WAL from flooding or misbehaving devices using `O(1)` lazy token replenishment (`std::chrono::steady_clock`), zero background refill threads, and full per-device isolation.
- **Observability & Graceful Shutdown (`HttpAdmin` & `server.cpp`)**: Lock-free `std::atomic` metrics exposed on `/metrics`, live JSON device inventory on `/devices`, and clean `SIGINT` shutdown draining in-flight requests and canceling named timers.

---

## Binary Wire Protocol Specification

All multi-byte header fields use **Network Byte Order (Big-Endian)**.

| Byte Offset | Field | Type | Description |
| :--- | :--- | :--- | :--- |
| `0..1` | `magic` | `uint16_t` | Frame sync marker (`0x5A5A` / `'ZZ'`) |
| `2..3` | `cmd` | `uint16_t` | `1` = `HEARTBEAT`, `2` = `TELEMETRY`, `3` = `REPLY`, `4` = `QUERY` |
| `4..7` | `len` | `uint32_t` | Exact payload length in bytes |
| `8..11` | `checksum` | `uint32_t` | Base-31 rolling checksum over `cmd` and `payload` bytes |
| `12..12+len-1` | `payload` | `bytes` | UTF-8 application payload |

### Supported Commands

| Command | Request Payload | Server Reply (`CMD_REPLY`) |
| :--- | :--- | :--- |
| `CMD_HEARTBEAT` (`1`) | `<device_id>` | `PONG:<device_id>` |
| `CMD_TELEMETRY` (`2`) | `<device_id>\|<metrics>` | `ACK:<device_id>`, `ERR:RATE_LIMIT`, or `ERR:DISK_WRITE` |
| `CMD_QUERY` (`4`) | `<device_id>` | `FOUND:<last_data>` or `NOT_FOUND` |

---

## Project Layout

```text
devicehub/
├── CMakeLists.txt
├── src/
│   ├── DeviceMessage.h / .cpp    # Binary protocol framing, scatter-gather encode, streaming append
│   ├── DeviceManager.h / .cpp    # 16-shard thread-safe online device registry
│   ├── RateLimiter.h / .cpp      # 16-shard per-device lazy-refill Token Bucket
│   ├── TelemetryLogger.h / .cpp  # RAII async WAL writer (Workflow File I/O + atomic offset)
│   ├── HttpAdmin.h / .cpp        # Port 8080 HTTP/JSON control plane (/devices, /health, /metrics)
│   ├── server.cpp                # Entry point, Port 9000 binary dispatcher, patrol time
│   └── bench.cpp                 # Standalone multi-threaded POSIX-socket load generato
└── tests/
    └── unit_tests.cpp            # GoogleTest suite (protocol, concurrency, rate limiting)
```

---

## Build, Run & Test

### Prerequisites
- Linux (Ubuntu 22.04 / 24.04), GCC / G++ with C++14 support, CMake >= 3.10
- Pre-built [Sogou C++ Workflow](https://github.com/sogou/workflow) (update `WORKFLOW_ROOT` in `CMakeLists.txt` if installed elsewhere)
- GoogleTest (`sudo apt install -y libgtest-dev`)

### Build (Release)
```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j$(nproc)
```

### Run Serve
```bash
# Usage: ./build/devicehub_server [binary_port] [http_port] [rate_per_sec] [burst]
./build/devicehub_server 9000 8080 5000 500
```

Inspect live state via HTTP:
```bash
curl -s http://127.0.0.1:8080/health
curl -s http://127.0.0.1:8080/devices
curl -s http://127.0.0.1:8080/metrics
```

### Run Unit Tests (GoogleTest + CTest)
```bash
ctest --test-dir build --output-on-failure
```

### Run Benchmark Client
```bash
# Usage: ./build/devicehub_bench [num_clients] [requests_per_client]
./build/devicehub_bench 100 1000
```

---

## Benchmark Results

Measured on a 4-vCPU Ubuntu Linux VM (`GCC 13.3.0`, `-O3` Release, loopback) using `devicehub_bench` with 100 concurrent persistent TCP connections:

| Mode | Workload | Fail | Throughput (QPS) | Avg Latency | P50 | P95 | P99 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **In-Memory Only** (16-shard lock) | 100 × 3,000 = 300,000 reqs | 0 | **210,806 req/s** | 0.448 ms | 0.361 ms | 1.016 ms | **1.852 ms** |
| **Per-Request Async WAL** (`pwrite`) | 100 × 1,000 = 100,000 reqs | 0 | **103,408 req/s** | 0.915 ms | 0.812 ms | 1.711 ms | **2.547 ms** |

- **WAL Integrity Verified**: `100,000` concurrent telemetry requests produced exactly `100,000` uncorrupted lines (`4.0 MB`) in `telemetry.log` with zero lost or overlapping writes.
- **Unit Test Suite**: `10 / 10` GoogleTest cases pass (`1.74s`), covering byte-by-byte TCP fragmentation, sticky-packet boundary parsing, checksum rejection, 8-thread concurrent sharded registry access, and Token Bucket refill/isolation.
