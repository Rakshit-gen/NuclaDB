"""Sweep local expensive-search limits using the audit's mixed-tenant load."""

import argparse
import concurrent.futures
import contextlib
import http.client
import json
import math
import os
from pathlib import Path
import random
import secrets
import socket
import subprocess
import tempfile
import threading
import time

KEY = secrets.token_hex(24)
DIM = 128
HEAVY_WORKERS = 40
CHURN_WORKERS = 2
PROBE_QPS = 50
SETTINGS = ["2:1", "2:2", "3:1", "3:2", "3:3", "4:2", "4:3"]


def connect(port):
    return http.client.HTTPConnection("127.0.0.1", port, timeout=10)


def call(conn, path, body=None, method=None):
    headers = {"Authorization": f"Bearer {KEY}", "Content-Type": "application/json"}
    payload = json.dumps(body, separators=(",", ":")) if body is not None else None
    conn.request(method or ("GET" if payload is None else "POST"), path, payload, headers)
    response = conn.getresponse()
    data = response.read()
    if response.status >= 400:
        raise RuntimeError(f"{response.status} {data[:280].decode(errors='replace')}")
    return json.loads(data) if data else None


def vector(rng):
    return [round(rng.uniform(-1, 1), 5) for _ in range(DIM)]


def seed(port):
    with contextlib.closing(connect(port)) as conn:
        for tenant, count in [("probe", 3000), ("heavy-a", 10000), ("heavy-b", 10000)]:
            call(conn, "/v1/tenants", {"tenant_id": tenant})
            rng = random.Random(234)
            for start in range(0, count, 128):
                vectors = [
                    {"id": str(i), "values": vector(rng),
                     "metadata": {"bucket": str(i % 10), "broad": "yes"},
                     "text": "common search term " if i % 10 else "rare search term"}
                    for i in range(start, min(start + 128, count))
                ]
                call(conn, "/v1/vectors:batch", {"tenant_id": tenant, "vectors": vectors})


def sample(pid):
    cpu, rss = subprocess.check_output(
        ["ps", "-o", "time=", "-o", "rss=", "-p", str(pid)], text=True
    ).split()
    seconds = 0
    for field in cpu.split(":"):
        seconds = seconds * 60 + float(field)
    return seconds, int(rss) / 1024


def aggregate(workers):
    latencies = sorted(value for times, _, _ in workers for value in times)
    errors = {}
    for _, worker_errors, _ in workers:
        for code, count in worker_errors.items():
            errors[code] = errors.get(code, 0) + count
    percentiles = {
        f"p{p}_ms": round(1000 * latencies[math.ceil(len(latencies) * p / 100) - 1], 3)
        for p in (50, 95, 99) if latencies
    }
    return {
        "successes": len(latencies),
        "completed_in_window": sum(completed for _, _, completed in workers),
        "errors": errors,
        **percentiles,
    }


def measure(port, pid, seconds):
    rng = random.Random(812)
    probe = {"tenant_id": "probe", "query": vector(rng), "top_k": 10,
             "ef_search": 64, "filters": {"bucket": "4"}}
    heavy_vector = vector(rng)
    ready = threading.Event()
    start = end = 0

    def worker(i):
        times, errors, completed_in_window = [], {}, 0
        tenant = "heavy-a" if i % 2 else "heavy-b"
        rng = random.Random(i)
        heavy = {"tenant_id": tenant, "query": heavy_vector, "text_query": "common",
                 "top_k": 80, "ef_search": 1024, "filters": {"broad": "yes"}}
        ingest = i > HEAVY_WORKERS
        n = 0
        with contextlib.closing(connect(port)) as conn:
            ready.wait()
            target = start
            while time.monotonic() < end:
                started = time.monotonic()
                try:
                    if ingest:
                        row_id = f"churn-{i}-{n % 64}"
                        call(conn, "/v1/vectors",
                             {"tenant_id": tenant, "id": row_id, "values": vector(rng),
                              "text": "common change term", "metadata": {"broad": "yes"}})
                        if n > 64 and n % 3 == 0:
                            call(conn, f"/v1/vectors/{row_id}?tenant_id={tenant}", method="DELETE")
                    else:
                        call(conn, "/v1/search", probe if i == 0 else heavy)
                    finished = time.monotonic()
                    # Include time the scheduled probe spent behind earlier requests.
                    times.append(finished - (target if i == 0 else started))
                    if finished <= end:
                        completed_in_window += 1
                except (OSError, RuntimeError) as error:
                    code = str(error).split(" ", 1)[0]
                    errors[code] = errors.get(code, 0) + 1
                n += 1
                if i == 0:
                    target += 1 / PROBE_QPS
                    time.sleep(max(0, target - time.monotonic()))
        return times, errors, completed_in_window

    workers = 1 + HEAVY_WORKERS + CHURN_WORKERS
    cpu_start, peak_rss = sample(pid)
    cpu = cpu_start
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        pending = [pool.submit(worker, i) for i in range(workers)]
        start = time.monotonic()
        end = start + seconds
        ready.set()
        while time.monotonic() < end:
            time.sleep(0.25)
            cpu, rss = sample(pid)
            peak_rss = max(peak_rss, rss)
        results = [future.result() for future in pending]
    return {
        "seconds": seconds,
        "probe": {**aggregate(results[:1]), "scheduled": math.ceil(seconds * PROBE_QPS)},
        "expensive": aggregate(results[1:1 + HEAVY_WORKERS]),
        "churn": aggregate(results[1 + HEAVY_WORKERS:]),
        "rss_peak_mib": peak_rss,
        "process_cpu_pct": 100 * (cpu - cpu_start) / (time.monotonic() - start),
    }


def trial(binary, cpus, limit, seconds):
    with socket.socket() as http, socket.socket() as grpc:
        http.bind(("127.0.0.1", 0))
        grpc.bind(("127.0.0.1", 0))
        port, grpc_port = http.getsockname()[1], grpc.getsockname()[1]
    with tempfile.TemporaryDirectory(prefix="nucladb-search-capacity-") as directory:
        log = Path(directory) / "server.log"
        cmd = [binary, "-data-dir", directory, f"-dim={DIM}",
               f"-http-addr=127.0.0.1:{port}", f"-grpc-addr=127.0.0.1:{grpc_port}",
               f"-expensive-search-limit={limit}"]
        with log.open("wb") as output:
            server = subprocess.Popen(cmd, stdout=output, stderr=output,
                                      env=dict(os.environ, GOMAXPROCS=str(cpus), NUCLADB_API_KEY=KEY))
        try:
            deadline = time.monotonic() + 20
            while True:
                try:
                    with contextlib.closing(connect(port)) as conn:
                        call(conn, "/readyz")
                    break
                except (OSError, RuntimeError):
                    if server.poll() is not None or time.monotonic() >= deadline:
                        raise RuntimeError(log.read_text()) from None
                    time.sleep(0.15)
            seed(port)
            return measure(port, server.pid, seconds)
        finally:
            server.terminate()
            try:
                server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    parser.add_argument("--settings", nargs="+", default=SETTINGS,
                        metavar="CPUS:EXPENSIVE_LIMIT")
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--seconds", type=float, default=8)
    args = parser.parse_args()
    try:
        settings = [tuple(map(int, setting.split(":"))) for setting in args.settings]
    except ValueError:
        parser.error("settings must contain integers separated by a colon")
    if args.repeats < 1 or not math.isfinite(args.seconds) or args.seconds <= 0 or any(
        len(setting) != 2 or min(setting) < 1 or setting[1] > 127 for setting in settings
    ):
        parser.error("use positive duration and repeat counts with CPU:limit settings (limit 1–127)")
    for repeat in range(args.repeats):
        order = settings if repeat % 2 == 0 else reversed(settings)
        for cpus, limit in order:
            row = trial(args.binary, cpus, limit, args.seconds)
            print(json.dumps(dict(row, cpus=cpus, slots=limit, repeat=repeat + 1)), flush=True)


if __name__ == "__main__":
    main()
