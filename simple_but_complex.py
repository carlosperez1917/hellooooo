#!/usr/bin/env python3
"""
simple_but_complex.py

A single-file script that is "simple" to run but demonstrates a number of
"complex" patterns: async/sync HTTP fetching with caching, a tiny plugin/command
registry, a streaming pipeline (generators), optional tiny web server, graceful
shutdown, and a small CLI.

Usage examples:
  - Fetch URLs (concurrent):   python simple_but_complex.py fetch https://example.com https://httpbin.org/get
  - Run pipeline on a file:    python simple_but_complex.py pipeline --file data.txt --map upper --filter has_digit
  - Start server on port 8080: python simple_but_complex.py serve --port 8080
  - List plugins/commands:     python simple_but_complex.py list
  - Run a registered command:  python simple_but_complex.py run my_custom_command arg1 arg2

This file tries to avoid non-stdlib deps; if aiohttp is present it's used for
async fetching. Otherwise it falls back to threads + urllib.
"""
from __future__ import annotations
import argparse
import asyncio
import concurrent.futures
import contextlib
import dataclasses
import hashlib
import json
import os
import queue
import signal
import sqlite3
import sys
import threading
import time
import typing as t
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer

# Optional dependency detection
try:
    import aiohttp  # type: ignore
    AIOHTTP_AVAILABLE = True
except Exception:
    AIOHTTP_AVAILABLE = False

# ----------------------
# Simple sqlite-backed cache
# ----------------------
CACHE_DB = os.path.join(os.path.expanduser("~"), ".simple_but_complex_cache.db")

def _ensure_cache_db():
    conn = sqlite3.connect(CACHE_DB)
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS cache (
            key TEXT PRIMARY KEY,
            ts INTEGER,
            value BLOB
        )
    """)
    conn.commit()
    return conn

def cache_get(key: str, max_age: int = 60):
    conn = _ensure_cache_db()
    cur = conn.cursor()
    cur.execute("SELECT ts, value FROM cache WHERE key = ?", (key,))
    row = cur.fetchone()
    conn.close()
    if not row:
        return None
    ts, value = row
    if max_age is not None and (int(time.time()) - ts) > max_age:
        return None
    try:
        return json.loads(value)
    except Exception:
        return None

def cache_set(key: str, value: t.Any):
    conn = _ensure_cache_db()
    cur = conn.cursor()
    cur.execute(
        "INSERT OR REPLACE INTO cache (key, ts, value) VALUES (?,?,?)",
        (key, int(time.time()), json.dumps(value)),
    )
    conn.commit()
    conn.close()

def _make_key(prefix: str, data: str) -> str:
    digest = hashlib.sha256(data.encode("utf-8")).hexdigest()
    return f"{prefix}:{digest}"

# ----------------------
# HTTP fetching (async if possible)
# ----------------------
async def _fetch_async(session, url: str, timeout: int = 10):
    async with session.get(url, timeout=timeout) as resp:
        text = await resp.text()
        return {"url": url, "status": resp.status, "body": text[:2000]}

async def fetch_urls_async(urls: t.List[str], concurrency: int = 5):
    if not AIOHTTP_AVAILABLE:
        raise RuntimeError("aiohttp not available")
    connector = aiohttp.TCPConnector(limit=concurrency, ssl=False)
    timeout = aiohttp.ClientTimeout(total=30)
    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        tasks = [_fetch_with_cache_async(session, url) for url in urls]
        return await asyncio.gather(*tasks, return_exceptions=False)

async def _fetch_with_cache_async(session, url: str):
    key = _make_key("url", url)
    cached = cache_get(key)
    if cached:
        return {"url": url, "status": "cached", "body": cached}
    res = await _fetch_async(session, url)
    cache_set(key, {"status": res["status"], "snippet": res["body"]})
    return res

def fetch_urls_threaded(urls: t.List[str], max_workers: int = 8):
    def _fetch(url: str):
        key = _make_key("url", url)
        cached = cache_get(key)
        if cached:
            return {"url": url, "status": "cached", "body": cached}
        try:
            with urllib.request.urlopen(url, timeout=20) as resp:
                body = resp.read(2048).decode(errors="ignore")
                result = {"url": url, "status": resp.getcode(), "body": body}
                cache_set(key, {"status": resp.getcode(), "snippet": body})
                return result
        except Exception as e:
            return {"url": url, "status": "error", "error": str(e)}
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as ex:
        return list(ex.map(_fetch, urls))

def fetch_urls(urls: t.List[str], concurrency: int = 5):
    if AIOHTTP_AVAILABLE:
        return asyncio.run(fetch_urls_async(urls, concurrency=concurrency))
    else:
        return fetch_urls_threaded(urls, max_workers=concurrency)

# ----------------------
# Tiny plugin/command registry
# ----------------------
_COMMAND_REGISTRY: t.Dict[str, t.Callable[..., t.Any]] = {}

def command(name: t.Optional[str] = None):
    """Decorator to register a function as a CLI/programmable command."""
    def deco(fn):
        cmd_name = name or fn.__name__
        _COMMAND_REGISTRY[cmd_name] = fn
        return fn
    return deco

@command("echo")
def cmd_echo(*args: str):
    "Echo the args joined."
    print(" ".join(args))

@command("sum")
def cmd_sum(*args: str):
    "Sum numbers provided as args."
    nums = [float(x) for x in args]
    print(sum(nums))

# Example of a command that uses the fetcher
@command("fetch")
def cmd_fetch(*urls: str, concurrency: int = 5):
    """Fetch one or more URLs concurrently, print short summary JSON per URL."""
    if not urls:
        print("No URLs provided.")
        return
    results = fetch_urls(list(urls), concurrency=concurrency)
    for r in results:
        print(json.dumps(r, ensure_ascii=False)[:1000])

# ----------------------
# Streaming pipeline
# ----------------------
def read_lines(source: t.Optional[str] = None):
    "Yield lines from a file or stdin."
    if source:
        with open(source, "r", encoding="utf-8") as fh:
            for line in fh:
                yield line.rstrip("\n")
    else:
        for line in sys.stdin:
            yield line.rstrip("\n")

def map_upper(line: str):
    return line.upper()

def filter_has_digit(line: str):
    return any(ch.isdigit() for ch in line)

_PIPE_MAPS = {
    "upper": map_upper,
}

_PIPE_FILTERS = {
    "has_digit": filter_has_digit,
}

def run_pipeline(source: t.Optional[str], map_name: t.Optional[str], filter_name: t.Optional[str], limit: t.Optional[int] = None):
    it = read_lines(source)
    if map_name:
        mapper = _PIPE_MAPS.get(map_name)
        if not mapper:
            raise ValueError("unknown map: " + map_name)
        it = (mapper(x) for x in it)
    if filter_name:
        flt = _PIPE_FILTERS.get(filter_name)
        if not flt:
            raise ValueError("unknown filter: " + filter_name)
        it = (x for x in it if flt(x))
    count = 0
    for line in it:
        print(line)
        count += 1
        if limit and count >= limit:
            break

# ----------------------
# Tiny web server (optional async when aiohttp present)
# ----------------------
class SimpleHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        # Basic dynamic route: /fetch?url=...
        if self.path.startswith("/fetch"):
            q = self.path.split("?", 1)[-1] if "?" in self.path else ""
            params = dict(item.split("=", 1) for item in q.split("&") if "=" in item)
            url = params.get("url")
            if not url:
                self.send_response(400)
                self.end_headers()
                self.wfile.write(b"missing url param")
                return
            res = fetch_urls_threaded([url], max_workers=1)[0]
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.end_headers()
            self.wfile.write(json.dumps(res).encode("utf-8"))
            return
        # default
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.end_headers()
        self.wfile.write(b"simple_but_complex: alive\n")

def run_server_blocking(port: int = 8000):
    httpd = HTTPServer(("0.0.0.0", port), SimpleHandler)
    print(f"[server] listening on 0.0.0.0:{port}")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()

# ----------------------
# Graceful shutdown helper (for potential async servers)
# ----------------------
SHUTDOWN = threading.Event()

def _signal_handler(signum, frame):
    print(f"[signal] received {signum}, shutting down...")
    SHUTDOWN.set()

signal.signal(signal.SIGINT, _signal_handler)
signal.signal(signal.SIGTERM, _signal_handler)

# ----------------------
# CLI wiring
# ----------------------
def list_commands():
    for name, fn in _COMMAND_REGISTRY.items():
        doc = (fn.__doc__ or "").strip().splitlines()[0] if fn.__doc__ else ""
        print(f"{name:15} - {doc}")

def run_registered(name: str, args: t.List[str]):
    fn = _COMMAND_REGISTRY.get(name)
    if not fn:
        print("unknown command:", name)
        return 2
    # Basic invocation: try to pass args, but let functions inspect CLI themselves if needed
    try:
        # attempt to call with plain args
        result = fn(*args)
        if asyncio.iscoroutine(result):
            asyncio.run(result)
    except TypeError:
        # fallback: pass as a joined string
        return fn(" ".join(args))
    return 0

def main(argv: t.Optional[t.List[str]] = None):
    argv = argv if argv is not None else sys.argv[1:]
    parser = argparse.ArgumentParser(prog="simple_but_complex")
    sub = parser.add_subparsers(dest="cmd")

    sub.add_parser("list", help="list registered commands/plugins")

    p_run = sub.add_parser("run", help="run a registered command")
    p_run.add_argument("name")
    p_run.add_argument("args", nargs=argparse.REMAINDER)

    p_fetch = sub.add_parser("fetch", help="fetch URLs concurrently (uses cache)")
    p_fetch.add_argument("urls", nargs="+")
    p_fetch.add_argument("--concurrency", "-c", type=int, default=5)

    p_pipeline = sub.add_parser("pipeline", help="run streaming pipeline over lines")
    p_pipeline.add_argument("--file", "-f", dest="file", help="file path (omits for stdin)")
    p_pipeline.add_argument("--map", dest="map_name", choices=list(_PIPE_MAPS.keys()))
    p_pipeline.add_argument("--filter", dest="filter_name", choices=list(_PIPE_FILTERS.keys()))
    p_pipeline.add_argument("--limit", type=int, default=None)

    p_serve = sub.add_parser("serve", help="start a tiny HTTP server")
    p_serve.add_argument("--port", type=int, default=8000)

    args = parser.parse_args(argv)

    if args.cmd == "list":
        list_commands()
        return 0
    if args.cmd == "run":
        return run_registered(args.name, args.args)
    if args.cmd == "fetch":
        results = fetch_urls(args.urls, concurrency=args.concurrency)
        print(json.dumps(results, ensure_ascii=False, indent=2)[:20000])
        return 0
    if args.cmd == "pipeline":
        run_pipeline(args.file, args.map_name, args.filter_name, limit=args.limit)
        return 0
    if args.cmd == "serve":
        # If aiohttp present, we could run an async server; keep it simple and blocking
        run_server_blocking(port=args.port)
        return 0

    parser.print_help()
    return 1

if __name__ == "__main__":
    raise SystemExit(main())