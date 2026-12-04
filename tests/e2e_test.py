#!/usr/bin/env python3
"""End-to-end regression test suite for DeviceHub (wired into CTest)."""

import argparse
import json
import os
import re
import resource
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request


def alloc_free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_for_port(port, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"Timed out waiting for port {port}")


def make_frame(cmd, payload_bytes):
    chk = cmd
    for b in payload_bytes:
        chk = (chk * 31 + b) & 0xFFFFFFFF
    return struct.pack("!HHII", 0x5A5A, cmd, len(payload_bytes), chk) + payload_bytes


def recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise RuntimeError("EOF")
        buf.extend(chunk)
    return bytes(buf)


def send_and_recv(port, cmd, payload_bytes):
    with socket.create_connection(("127.0.0.1", port), timeout=5) as s:
        s.sendall(make_frame(cmd, payload_bytes))
        hdr = recv_exact(s, 12)
        magic, rcmd, rlen, rchk = struct.unpack("!HHII", hdr)
        assert magic == 0x5A5A and rcmd == 3
        body = recv_exact(s, rlen)
        chk = rcmd
        for b in body:
            chk = (chk * 31 + b) & 0xFFFFFFFF
        assert chk == rchk, "reply checksum mismatch"
        return body


def start_server(server_bin, workdir, rate=5000, burst=500, wal="telemetry.log", preexec_fn=None):
    bin_port = alloc_free_port()
    http_port = alloc_free_port()
    proc = subprocess.Popen(
        [server_bin, str(bin_port), str(http_port), str(rate), str(burst), wal],
        cwd=workdir,
        preexec_fn=preexec_fn,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    wait_for_port(bin_port)
    wait_for_port(http_port)
    return proc, bin_port, http_port


def stop_server(proc, sig=signal.SIGINT):
    if proc.poll() is None:
        proc.send_signal(sig)
        proc.wait(timeout=10)
    assert proc.returncode == 0, f"server exited with {proc.returncode}"


def test_json_escaping_and_oversize_rejection(server_bin):
    wd = tempfile.mkdtemp(prefix="dh_e2e_json_")
    proc, bin_port, http_port = start_server(server_bin, wd)
    try:
        # 1. Special JSON chars, quotes, backslash, tab, newline, UTF-8 & emoji
        assert send_and_recv(bin_port, 2, b'sensor"quoted|temp="36.5"') == b'ACK:sensor"quoted'
        p2 = 'dev\\2\t测试|val="ok"\nline2🔥'.encode("utf-8")
        assert send_and_recv(bin_port, 2, p2) == 'ACK:dev\\2\t测试'.encode("utf-8")

        for ep in ("/health", "/metrics", "/devices"):
            with urllib.request.urlopen(f"http://127.0.0.1:{http_port}{ep}", timeout=5) as resp:
                assert resp.status == 200
                data = json.loads(resp.read().decode("utf-8"))
                if ep == "/devices":
                    assert data["online_count"] == 2
                    by_id = {d["id"]: d["last_data"] for d in data["devices"]}
                    assert by_id['sensor"quoted'] == 'temp="36.5"'
                    assert by_id['dev\\2\t测试'] == 'val="ok"\nline2🔥'

        # 2. Spoofed 2 GiB header must be rejected without crashing server
        with socket.create_connection(("127.0.0.1", bin_port), timeout=5) as s:
            s.sendall(struct.pack("!HHII", 0x5A5A, 2, 0x7FFFFFFF, 0))
            assert s.recv(64) == b""

        # Server still healthy after rejecting malicious header
        assert send_and_recv(bin_port, 1, b"after-attack") == b"PONG:after-attack"
        print("[PASS] JSON escaping & spoofed 2GiB header rejection")
    finally:
        stop_server(proc)
        shutil.rmtree(wd, ignore_errors=True)


def test_dev_full_and_short_writes(server_bin):
    # 1. /dev/full -> ERR:DISK_WRITE, QUERY=NOT_FOUND, disk_error_count=1
    wd = tempfile.mkdtemp(prefix="dh_e2e_full_")
    os.symlink("/dev/full", os.path.join(wd, "telemetry.log"))
    proc, bin_port, http_port = start_server(server_bin, wd)
    try:
        assert send_and_recv(bin_port, 2, b"sensor-full|temp=99") == b"ERR:DISK_WRITE"
        assert send_and_recv(bin_port, 4, b"sensor-full") == b"NOT_FOUND"
        with urllib.request.urlopen(f"http://127.0.0.1:{http_port}/metrics", timeout=5) as resp:
            metrics = json.loads(resp.read().decode("utf-8"))
            assert metrics["disk_error_count"] == 1
        print("[PASS] /dev/full failure leaves cache clean & increments disk_error_count")
    finally:
        stop_server(proc)
        shutil.rmtree(wd, ignore_errors=True)

    # 2. RLIMIT_FSIZE=32 -> short write fails cleanly, never ACKed
    wd2 = tempfile.mkdtemp(prefix="dh_e2e_fsize32_")

    def limit_32():
        signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
        resource.setrlimit(resource.RLIMIT_FSIZE, (32, 32))

    proc2, bin_port2, _ = start_server(server_bin, wd2, preexec_fn=limit_32)
    try:
        assert send_and_recv(
            bin_port2, 2, b"short-write|payload=0123456789abcdef0123456789abcdef"
        ) == b"ERR:DISK_WRITE"
        assert send_and_recv(bin_port2, 4, b"short-write") == b"NOT_FOUND"
        assert send_and_recv(bin_port2, 1, b"alive") == b"PONG:alive"
        assert os.path.getsize(os.path.join(wd2, "telemetry.log")) == 32
        print("[PASS] RLIMIT_FSIZE=32 short-write rejected with ERR:DISK_WRITE")
    finally:
        stop_server(proc2)
        shutil.rmtree(wd2, ignore_errors=True)

    # 3. Prior committed value preserved after subsequent short-write failure
    wd3 = tempfile.mkdtemp(prefix="dh_e2e_preserve_")

    def limit_48():
        signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
        resource.setrlimit(resource.RLIMIT_FSIZE, (48, 48))

    proc3, bin_port3, _ = start_server(server_bin, wd3, preexec_fn=limit_48)
    try:
        assert send_and_recv(bin_port3, 2, b"dev-keep|v=1") == b"ACK:dev-keep"
        assert send_and_recv(
            bin_port3, 2, b"dev-keep|v=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        ) == b"ERR:DISK_WRITE"
        assert send_and_recv(bin_port3, 4, b"dev-keep") == b"FOUND:v=1"
        print("[PASS] Prior committed value preserved on subsequent disk failure")
    finally:
        stop_server(proc3)
        shutil.rmtree(wd3, ignore_errors=True)


def test_restart_and_in_memory_mode(server_bin):
    wd = tempfile.mkdtemp(prefix="dh_e2e_restart_")
    try:
        # First boot: write record then stop with SIGTERM
        proc1, p1, _ = start_server(server_bin, wd)
        assert send_and_recv(p1, 2, b"dev-r|v=1") == b"ACK:dev-r"
        assert send_and_recv(p1, 4, b"dev-r") == b"FOUND:v=1"
        stop_server(proc1, sig=signal.SIGTERM)
        size_after_first = os.path.getsize(os.path.join(wd, "telemetry.log"))
        assert size_after_first > 0

        # Second boot: QUERY is NOT_FOUND (documented no-replay contract), new write appends to EOF
        proc2, p2, _ = start_server(server_bin, wd)
        assert send_and_recv(p2, 4, b"dev-r") == b"NOT_FOUND"
        assert send_and_recv(p2, 2, b"dev-r|v=2") == b"ACK:dev-r"
        stop_server(proc2, sig=signal.SIGINT)
        with open(os.path.join(wd, "telemetry.log"), "r", encoding="utf-8") as f:
            lines = f.read().splitlines()
        assert len(lines) == 2
        assert "v=1" in lines[0] and "v=2" in lines[1]

        # In-memory mode (wal=none): does not create telemetry.log
        wd_mem = tempfile.mkdtemp(prefix="dh_e2e_mem_")
        try:
            proc3, p3, _ = start_server(server_bin, wd_mem, wal="none")
            assert send_and_recv(p3, 2, b"mem-dev|v=42") == b"ACK:mem-dev"
            assert send_and_recv(p3, 4, b"mem-dev") == b"FOUND:v=42"
            stop_server(proc3)
            assert not os.path.exists(os.path.join(wd_mem, "telemetry.log"))
        finally:
            shutil.rmtree(wd_mem, ignore_errors=True)

        print("[PASS] Restart EOF append, SIGTERM shutdown, and wal=none mode")
    finally:
        shutil.rmtree(wd, ignore_errors=True)


def run_bench(bench_bin, clients, reqs, port, timeout_ms=3000):
    res = subprocess.run(
        [bench_bin, str(clients), str(reqs), "127.0.0.1", str(port), str(timeout_ms)],
        capture_output=True,
        text=True,
        timeout=15,
        check=True,
    )
    return res.stdout


def test_bench_accounting(server_bin, bench_bin):
    # 1. All ACK
    wd = tempfile.mkdtemp(prefix="dh_e2e_b_ack_")
    proc, p, _ = start_server(server_bin, wd, rate=5000, burst=500)
    try:
        out = run_bench(bench_bin, 2, 8, p)
        assert re.search(r"ACK Success\s*:\s*16 \(Non-ACK / Error Rate: 0\.00%\)", out), out
    finally:
        stop_server(proc)
        shutil.rmtree(wd, ignore_errors=True)

    # 2. All rate-limited (rate=0, burst=0)
    wd2 = tempfile.mkdtemp(prefix="dh_e2e_b_rl_")
    proc2, p2, _ = start_server(server_bin, wd2, rate=0, burst=0)
    try:
        out = run_bench(bench_bin, 2, 8, p2)
        assert re.search(r"ACK Success\s*:\s*0 \(Non-ACK / Error Rate: 100\.00%\)", out), out
        assert "RateLimited=16" in out, out
        assert os.path.getsize(os.path.join(wd2, "telemetry.log")) == 0
    finally:
        stop_server(proc2)
        shutil.rmtree(wd2, ignore_errors=True)

    # 3. All disk error (/dev/full)
    wd3 = tempfile.mkdtemp(prefix="dh_e2e_b_disk_")
    os.symlink("/dev/full", os.path.join(wd3, "telemetry.log"))
    proc3, p3, _ = start_server(server_bin, wd3)
    try:
        out = run_bench(bench_bin, 2, 8, p3)
        assert re.search(r"ACK Success\s*:\s*0 ", out), out
        assert "DiskErr=16" in out, out
    finally:
        stop_server(proc3)
        shutil.rmtree(wd3, ignore_errors=True)

    # 4. Connect refused -> 0 Attempted, 10 NotExecuted, 2 ConnFail
    closed_port = alloc_free_port()
    out4 = run_bench(bench_bin, 2, 5, closed_port)
    assert "Attempted: 0, Responded: 0, NotExecuted: 10" in out4 and "ConnFail=2" in out4, out4

    # 5. Silent server timeout -> NetErr=1, NotExecuted=4
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(1)
    stop_evt = threading.Event()

    def hold_open():
        conn, _ = srv.accept()
        stop_evt.wait(3)
        conn.close()

    t = threading.Thread(target=hold_open)
    t.start()
    out5 = run_bench(bench_bin, 1, 5, srv.getsockname()[1], timeout_ms=400)
    stop_evt.set()
    t.join()
    srv.close()
    assert "NetErr=1" in out5 and "NotExecuted: 4" in out5, out5

    # 6. Bad checksum response -> ProtoErr=1, NotExecuted=4
    srv2 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv2.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv2.bind(("127.0.0.1", 0))
    srv2.listen(1)

    def send_bad_crc():
        conn, _ = srv2.accept()
        conn.recv(1024)
        body = b"ACK:bench-dev-0"
        conn.sendall(struct.pack("!HHII", 0x5A5A, 3, len(body), 0xDEADBEEF) + body)
        time.sleep(0.1)
        conn.close()

    t2 = threading.Thread(target=send_bad_crc)
    t2.start()
    out6 = run_bench(bench_bin, 1, 5, srv2.getsockname()[1], timeout_ms=1000)
    t2.join()
    srv2.close()
    assert "ProtoErr=1" in out6 and "NotExecuted: 4" in out6, out6

    print("[PASS] devicehub_bench accounting (ACK, rate-limit, disk-err, conn-refused, timeout, bad-crc)")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", required=True)
    parser.add_argument("--bench", required=True)
    args = parser.parse_args()

    test_json_escaping_and_oversize_rejection(args.server)
    test_dev_full_and_short_writes(args.server)
    test_restart_and_in_memory_mode(args.server)
    test_bench_accounting(args.server, args.bench)
    print("ALL E2E REGRESSION TESTS PASSED!")


if __name__ == "__main__":
    main()
