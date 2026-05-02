import argparse
import asyncio
import json
import sys
import time
from collections import Counter
from datetime import datetime
from statistics import mean, stdev
from typing import Optional, List, Dict
from urllib.parse import urlparse

import aiohttp
import yaml


class Stats:
    """Collect and analyze request statistics."""
    def __init__(self):
        self.times = []
        self.statuses = Counter()
        self.errors = Counter()
        self.bytes_sent = 0
        self.bytes_recv = 0

    def add(self, elapsed: float, status: str, sent: int = 0, recv: int = 0):
        self.times.append(elapsed)
        self.statuses[str(status)] += 1
        self.bytes_sent += sent
        self.bytes_recv += recv

    def add_error(self, error_type: str):
        self.errors[error_type] += 1

    def percentile(self, p: float) -> float:
        if not self.times:
            return 0.0
        sorted_times = sorted(self.times)
        idx = int(len(sorted_times) * p / 100.0)
        return sorted_times[min(idx, len(sorted_times) - 1)]

    def summary(self) -> Dict:
        total_requests = len(self.times)
        success = sum(1 for s in self.statuses.values() if str(s).startswith('2'))
        return {
            "total_requests": total_requests,
            "success_rate": (success / total_requests * 100) if total_requests > 0 else 0,
            "throughput": total_requests / (sum(self.times) / 1000) if sum(self.times) > 0 else 0,
            "min": min(self.times) if self.times else 0,
            "max": max(self.times) if self.times else 0,
            "mean": mean(self.times) if self.times else 0,
            "p50": self.percentile(50),
            "p95": self.percentile(95),
            "p99": self.percentile(99),
            "stdev": stdev(self.times) if len(self.times) > 1 else 0,
            "bytes_sent": self.bytes_sent,
            "bytes_recv": self.bytes_recv,
        }


async def fetch(session, url, idx, timeout, method="GET", data=None, headers=None, rate_limit_sem=None):
    """Fetch with rate limiting and detailed stats."""
    if rate_limit_sem:
        async with rate_limit_sem:
            return await _do_fetch(session, url, idx, timeout, method, data, headers)
    else:
        return await _do_fetch(session, url, idx, timeout, method, data, headers)


async def _do_fetch(session, url, idx, timeout, method="GET", data=None, headers=None):
    """Internal fetch implementation."""
    start = time.monotonic()
    try:
        method = (method or "GET").upper()
        data_len = len(data) if data else 0
        
        if method == "GET":
            async with session.get(url, timeout=timeout, headers=headers) as resp:
                body = await resp.read()
                elapsed = time.monotonic() - start
                return idx, resp.status, elapsed, data_len, len(body)
        elif method == "POST":
            async with session.post(url, data=data, timeout=timeout, headers=headers) as resp:
                body = await resp.read()
                elapsed = time.monotonic() - start
                return idx, resp.status, elapsed, data_len, len(body)
        else:
            async with session.request(method, url, data=data, timeout=timeout, headers=headers) as resp:
                body = await resp.read()
                elapsed = time.monotonic() - start
                return idx, resp.status, elapsed, data_len, len(body)
    except asyncio.TimeoutError:
        return idx, "error:timeout", time.monotonic() - start, 0, 0
    except Exception as e:
        return idx, f"error:{type(e).__name__}", time.monotonic() - start, 0, 0


async def run(target, instances, timeout, concurrency, log_path=None, method="GET", data_body=None, 
              headers=None, rate_limit=None, ramp_duration=0, endpoints=None, reuse_conn=True):
    """Run load test with all features."""
    if endpoints is None:
        endpoints = [target]
    
    connector_kwargs = {"limit": 0}
    if not reuse_conn:
        connector_kwargs["force_close"] = True
    
    connector = aiohttp.TCPConnector(**connector_kwargs)
    timeout_obj = aiohttp.ClientTimeout(total=timeout) if timeout else None
    async with aiohttp.ClientSession(connector=connector, timeout=timeout_obj) as session:
        stats = Stats()
        completed = 0
        next_idx = 0
        running = set()
        start_time = time.monotonic()
        
        # Rate limiting semaphore
        rate_limit_sem = None
        if rate_limit and rate_limit > 0:
            rate_limit_sem = asyncio.Semaphore(int(rate_limit))
        
        # Background log writer
        log_queue = None
        writer_task = None
        if log_path:
            log_queue = asyncio.Queue()
            
            async def log_writer(q, path):
                with open(path, "w", encoding="utf-8") as f:
                    f.write("timestamp,idx,endpoint,status,elapsed_seconds,bytes_sent,bytes_recv\n")
                    while True:
                        line = await q.get()
                        if line is None:
                            q.task_done()
                            break
                        f.write(line)
                        q.task_done()
            
            writer_task = asyncio.create_task(log_writer(log_queue, log_path))
        
        def make_task(i):
            ep = endpoints[i % len(endpoints)]
            return asyncio.create_task(fetch(session, ep, i + 1, timeout, method=method, 
                                            data=data_body, headers=headers, 
                                            rate_limit_sem=rate_limit_sem))
        
        # Initial batch
        while next_idx < instances and len(running) < concurrency:
            running.add(make_task(next_idx))
            next_idx += 1
        
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Starting load test: {instances} requests, concurrency {concurrency}")
        
        while running:
            done, _ = await asyncio.wait(running, return_when=asyncio.FIRST_COMPLETED)
            for d in done:
                running.remove(d)
                try:
                    idx, status, elapsed, sent, recv = d.result()
                except Exception as e:
                    idx = None
                    status = f"error:{type(e).__name__}"
                    elapsed, sent, recv = 0.0, 0, 0
                
                stats.add(elapsed, status, sent, recv)
                completed += 1
                
                # Determine ramp current concurrency
                if ramp_duration > 0:
                    elapsed_ramp = time.monotonic() - start_time
                    if elapsed_ramp < ramp_duration:
                        target_concurrent = int(concurrency * (elapsed_ramp / ramp_duration))
                        if len(running) < target_concurrent and next_idx < instances:
                            for _ in range(min(3, instances - next_idx, target_concurrent - len(running))):
                                running.add(make_task(next_idx))
                                next_idx += 1
                
                # Terminal per-request log
                post_info = ""
                if data_body:
                    data_str = data_body.decode("utf-8", errors="ignore") if isinstance(data_body, bytes) else str(data_body)
                    if len(data_str) > 100:
                        data_str = data_str[:100] + "..."
                    post_info = f" | POST: {data_str}"
                
                ep_display = endpoints[idx % len(endpoints)] if idx else completed
                print(f"\n[{idx if idx is not None else completed}] {method} {ep_display}{post_info} -> {status} ({elapsed:.3f}s | {sent}↑ {recv}↓)")
                print(f"\rProgress: {completed}/{instances} | p50:{stats.percentile(50):.3f}s p95:{stats.percentile(95):.3f}s", end="", flush=True)
                
                # CSV log
                if log_queue is not None:
                    ts = int(time.time())
                    line = f"{ts},{idx if idx is not None else completed},{ep_display},{status},{elapsed:.6f},{sent},{recv}\n"
                    await log_queue.put(line)
                
                # Schedule next
                if next_idx < instances:
                    running.add(make_task(next_idx))
                    next_idx += 1
        
        print()
        
        # Finish logging
        if log_queue is not None:
            await log_queue.put(None)
            await writer_task
    
    # Final summary with analytics
    summary = stats.summary()
    print("\n" + "=" * 70)
    print("LOAD TEST SUMMARY")
    print("=" * 70)
    print(f"Total Requests: {summary['total_requests']}")
    print(f"Success Rate: {summary['success_rate']:.2f}%")
    print(f"Throughput: {summary['throughput']:.2f} req/sec")
    print(f"\nResponse Time (seconds):")
    print(f"  Min: {summary['min']:.6f}")
    print(f"  Max: {summary['max']:.6f}")
    print(f"  Mean: {summary['mean']:.6f}")
    print(f"  P50: {summary['p50']:.6f}")
    print(f"  P95: {summary['p95']:.6f}")
    print(f"  P99: {summary['p99']:.6f}")
    print(f"  StdDev: {summary['stdev']:.6f}")
    print(f"\nData Transfer:")
    print(f"  Sent: {summary['bytes_sent']} bytes")
    print(f"  Received: {summary['bytes_recv']} bytes")
    print(f"\nStatus Codes:")
    for status, count in sorted(stats.statuses.items()):
        print(f"  {status}: {count}")
    if stats.errors:
        print(f"\nErrors:")
        for error_type, count in sorted(stats.errors.items()):
            print(f"  {error_type}: {count}")
    print("=" * 70)


def validate_instances(value: str) -> int:
    try:
        i = int(value)
    except Exception:
        raise argparse.ArgumentTypeError("instances must be an integer")
    if not (1 <= i <= 100000):
        raise argparse.ArgumentTypeError("instances must be between 1 and 100000")
    return i


def validate_concurrency(value: str) -> int:
    try:
        c = int(value)
    except Exception:
        raise argparse.ArgumentTypeError("concurrency must be an integer")
    if not (1 <= c <= 10000):
        raise argparse.ArgumentTypeError("concurrency must be between 1 and 10000")
    return c


def validate_rate(value: str) -> float:
    try:
        r = float(value)
    except Exception:
        raise argparse.ArgumentTypeError("rate must be a number")
    if r <= 0:
        raise argparse.ArgumentTypeError("rate must be positive")
    return r


def generate_aggressive_payload(preset: str, size: int = None) -> bytes:
    """Generate aggressive/stress-test payloads."""
    if preset == "json":
        payload = '{"data":"' + ("x" * (size or 1000)) + '"}'
        return payload.encode("utf-8")
    elif preset == "xml":
        payload = "<data>" + ("y" * (size or 1000)) + "</data>"
        return payload.encode("utf-8")
    elif preset == "binary":
        return b"\x00\x01" * (size or 1000)
    elif preset == "large":
        return b"A" * (size or 100000)
    else:
        return b"payload"


def ensure_scheme(url: str) -> str:
    parsed = urlparse(url)
    if not parsed.scheme:
        return "http://" + url
    return url


def load_config(path: str) -> dict:
    """Load test config from YAML/JSON."""
    try:
        with open(path, "r") as f:
            if path.endswith(".yaml") or path.endswith(".yml"):
                return yaml.safe_load(f)
            else:
                return json.load(f)
    except Exception as e:
        print(f"Error loading config: {e}")
        sys.exit(1)


def main():
    parser = argparse.ArgumentParser(description="Advanced load testing tool for authorized testing.")
    parser.add_argument("--target", "-t", help="Target URL (include scheme or defaults to http)")
    parser.add_argument("--config", "-C", help="Load config from YAML/JSON file (overrides CLI args)")
    parser.add_argument("--instances", "-i", type=validate_instances, default=1, help="Number of requests (1-100000)")
    parser.add_argument("--timeout", "-T", type=float, default=10.0, help="Per-request timeout in seconds")
    parser.add_argument("--concurrency", "-c", type=validate_concurrency, default=100, help="Max concurrent requests (1-10000)")
    parser.add_argument("--log", "-o", default=None, help="CSV log file path (optional)")
    parser.add_argument("--method", "-m", choices=["GET", "POST"], default="GET", help="HTTP method")
    parser.add_argument("--data", "-d", default=None, help="POST data or @filename")
    parser.add_argument("--payload-preset", choices=["json", "xml", "binary", "large"], help="Preset aggressive payload")
    parser.add_argument("--payload-size", type=int, default=1000, help="Payload size in bytes")
    parser.add_argument("--header", "-H", action="append", help="Custom header (can repeat)")
    parser.add_argument("--rate", type=validate_rate, default=None, help="Rate limit (requests/sec)")
    parser.add_argument("--ramp-duration", type=float, default=0, help="Ramp-up duration in seconds")
    parser.add_argument("--endpoints", nargs="+", help="Multiple endpoints to distribute requests")
    parser.add_argument("--no-reuse-conn", action="store_true", help="Force new connection per request")
    parser.add_argument("--confirm", action="store_true", help="Skip safety prompt for non-local targets")

    args = parser.parse_args()

    # Load from config file if provided
    if args.config:
        config = load_config(args.config)
        # Apply config defaults, CLI overrides config
        args.target = args.target or config.get("target")
        args.instances = args.instances if args.instances != 1 else config.get("instances", 1)
        args.timeout = args.timeout if args.timeout != 10.0 else config.get("timeout", 10.0)
        args.concurrency = args.concurrency if args.concurrency != 100 else config.get("concurrency", 100)
        args.log = args.log or config.get("log")
        args.method = args.method if args.method != "GET" else config.get("method", "GET")
        args.data = args.data or config.get("data")
        args.payload_preset = args.payload_preset or config.get("payload_preset")
        args.payload_size = args.payload_size if args.payload_size != 1000 else config.get("payload_size", 1000)
        args.header = args.header or config.get("headers", [])
        args.rate = args.rate or config.get("rate")
        args.ramp_duration = args.ramp_duration if args.ramp_duration != 0 else config.get("ramp_duration", 0)
        args.endpoints = args.endpoints or config.get("endpoints")
        args.no_reuse_conn = args.no_reuse_conn or config.get("no_reuse_conn", False)

    if not args.target:
        parser.error("--target is required (or provide via config file)")

    target = ensure_scheme(args.target)
    parsed = urlparse(target)
    hostname = parsed.hostname or ""

    allowed_local = {"localhost", "127.0.0.1", "::1"}
    if not args.confirm and hostname not in allowed_local:
        print("Safety check: you are about to run requests against a non-localhost target.")
        ok = input("Type YES to confirm you own or are permitted to test this target: ")
        if ok.strip() != "YES":
            print("Confirmation not provided. Exiting.")
            sys.exit(1)

    try:
        # Parse headers
        headers = {}
        if args.header:
            for h in args.header:
                if ":" in h:
                    k, v = h.split(":", 1)
                    headers[k.strip()] = v.strip()
        
        # Prepare data
        data_body = None
        if args.payload_preset:
            data_body = generate_aggressive_payload(args.payload_preset, args.payload_size)
        elif args.data:
            if args.data.startswith("@"):
                path = args.data[1:]
                with open(path, "rb") as f:
                    data_body = f.read()
            else:
                data_body = args.data.encode("utf-8")
        
        # Prepare endpoints
        endpoints = args.endpoints if args.endpoints else [target]
        endpoints = [ensure_scheme(ep) for ep in endpoints]
        
        asyncio.run(run(target, args.instances, args.timeout, args.concurrency, args.log, 
                       method=args.method, data_body=data_body, headers=headers,
                       rate_limit=args.rate, ramp_duration=args.ramp_duration,
                       endpoints=endpoints, reuse_conn=not args.no_reuse_conn))
    except KeyboardInterrupt:
        print("\n\nInterrupted by user")


if __name__ == "__main__":
    main()
