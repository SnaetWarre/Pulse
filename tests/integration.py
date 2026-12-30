#!/usr/bin/env python3
"""Pulse integration tests.

Run against the real redis-server to prove the suite:
    python3 tests/integration.py --reference
Run against a Pulse binary:
    python3 tests/integration.py --pulse ./pulse
"""

import fcntl
import argparse
import concurrent.futures
import math
import multiprocessing.connection
import os
import random
import re
import resource
import select
import shutil
import signal
import ssl
import hashlib
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time

REDIS_SERVER = None
REDIS_CLI = None
PULSE_BIN = None
# "io_uring" or "epoll": what Pulse must use. None lets it choose.
NETWORK = None
EXCLUDED_PORTS = set(range(6379, 6391))
# Which of how many tests at once this is. Each picks other ports. Linux gives out odd ones, so halve them first.
PORT_SHARE = (0, 1)
RSS_MARGIN = 24 * 1024 * 1024


# ---------------------------------------------------------------------------
# Test registry and checks


class Test:
    def __init__(self, name, fn, checks, pulse_only, timeout, alone):
        self.name = name
        self.fn = fn
        self.checks = tuple(checks)
        self.pulse_only = pulse_only
        self.timeout = timeout
        self.alone = alone


TESTS = []


def test(name, checks, pulse_only=False, timeout=60, alone=False):
    """`alone` is for a test that fails when something takes too long: no other test runs next to it."""
    def deco(fn):
        TESTS.append(Test(name, fn, checks, pulse_only, timeout, alone))
        return fn
    return deco


class Ctx:
    def __init__(self, tmpdir, required_checks):
        self.tmpdir = tmpdir
        self.required = set(required_checks)
        self.marked = set()
        self.servers = []
        self.tls_files = None

    def check(self, name, cond, detail=""):
        if name not in self.required:
            raise AssertionError(f"undeclared check {name!r}")
        self.marked.add(name)
        if not cond:
            raise AssertionError(f"{name}: {detail}" if detail else name)

    def missing_checks(self):
        return sorted(self.required - self.marked)

    def start_redis(self, extra_args=None):
        port = free_port()
        d = os.path.join(self.tmpdir, f"redis-{port}")
        os.makedirs(d, exist_ok=True)
        srv = ServerProc("redis", port, d, extra_args=extra_args)
        self.servers.append(srv)
        srv.start()
        return srv

    def start_pulse(self, aof=None, port=None, extra_args=None, pass_fds=()):
        if PULSE_BIN is None:
            raise AssertionError("pulse binary is not configured")
        if port is None:
            port = free_port()
        d = os.path.join(self.tmpdir, f"pulse-{port}-{len(self.servers)}")
        os.makedirs(d, exist_ok=True)
        srv = ServerProc("pulse", port, d, aof=aof, extra_args=extra_args, pass_fds=pass_fds)
        self.servers.append(srv)
        srv.start()
        return srv

    def start_target(self, extra_args=None):
        if PULSE_BIN is not None:
            return self.start_pulse(extra_args=extra_args)
        return self.start_redis(extra_args)

    def conn(self, srv, timeout=5.0):
        return Conn(srv.host, srv.port, timeout=timeout)


# ---------------------------------------------------------------------------
# Process and socket helpers


_PROCESS_LOCK = threading.Lock()
ACTIVE_SERVERS = []


def register_server(srv):
    with _PROCESS_LOCK:
        ACTIVE_SERVERS.append(srv)


def unregister_server(srv):
    with _PROCESS_LOCK:
        if srv in ACTIVE_SERVERS:
            ACTIVE_SERVERS.remove(srv)


def free_port():
    # Below the ports that the system gives to outgoing connections (from 32768 on Linux). One of those could
    # take the port before the server that it is for listens on it.
    for _ in range(2000):
        port = random.SystemRandom().randrange(10000, 32768)
        if port in EXCLUDED_PORTS or port // 2 % PORT_SHARE[1] != PORT_SHARE[0]:
            continue
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            try:
                s.bind(("127.0.0.1", port))
            except OSError:
                continue
        return port
    raise RuntimeError("could not find a free port")


def make_listener():
    for _ in range(200):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        except OSError:
            s.close()
            raise
        if port not in EXCLUDED_PORTS and port // 2 % PORT_SHARE[1] == PORT_SHARE[0]:
            s.settimeout(1.0)
            s.listen(8)
            return s, port
        s.close()
    raise RuntimeError("could not find a free port")


class ServerProc:
    def __init__(self, kind, port, tmpdir, aof=None, extra_args=None, pass_fds=()):
        self.kind = kind
        self.host = "127.0.0.1"
        self.port = port
        self.tmpdir = tmpdir
        self.aof = aof
        self.extra_args = list(extra_args or [])
        self.pass_fds = tuple(pass_fds)
        self.outpath = os.path.join(tmpdir, "server.out")
        self.errpath = os.path.join(tmpdir, "server.err")
        self.outfh = None
        self.errfh = None
        self.proc = None
        self.ready_line = None
        self._finished = False

    def cmd(self):
        if self.kind == "redis":
            return [
                REDIS_SERVER,
                "--bind", "127.0.0.1",
                "--port", str(self.port),
                "--save", "",
                "--appendonly", "no",
                "--dir", self.tmpdir,
                "--loglevel", "warning",
            ] + self.extra_args
        args = [
            PULSE_BIN,
            "--host", self.host,
            "--port", str(self.port),
            "--save", "",
        ]
        if self.aof is not None:
            args += ["--aof", self.aof]
        if NETWORK == "epoll":
            args.append("--epoll")
        args += self.extra_args
        return args

    def _read_text(self, path):
        try:
            with open(path, "rb") as f:
                return f.read().decode("utf-8", "replace")
        except OSError:
            return ""

    def log_text(self):
        return self._read_text(self.outpath) + self._read_text(self.errpath)

    def stdout_text(self):
        return self._read_text(self.outpath)

    def stderr_text(self):
        return self._read_text(self.errpath)

    def start(self):
        self.outfh = open(self.outpath, "wb")
        self.errfh = open(self.errpath, "wb")
        self.proc = subprocess.Popen(
            self.cmd(),
            stdout=self.outfh,
            stderr=self.errfh,
            stdin=subprocess.DEVNULL,
            cwd=self.tmpdir,
            close_fds=True,
            pass_fds=self.pass_fds,
        )
        register_server(self)
        deadline = time.monotonic() + 10.0
        try:
            if self.kind == "redis":
                while time.monotonic() < deadline:
                    if self.proc.poll() is not None:
                        raise RuntimeError(
                            f"redis-server exited {self.proc.returncode}: {self.log_text()[-2000:]}"
                        )
                    if raw_answers(self.host, self.port):
                        return
                    time.sleep(0.02)
                raise RuntimeError(f"redis-server did not become ready: {self.log_text()[-2000:]}")
            else:
                pattern = re.compile(r"pulse: ready on 127\.0\.0\.1:(\d+)")
                while time.monotonic() < deadline:
                    if self.proc.poll() is not None:
                        raise RuntimeError(
                            f"pulse exited {self.proc.returncode}: {self.log_text()[-2000:]}"
                        )
                    m = pattern.search(self.stderr_text())
                    if m:
                        if NETWORK and f"pulse: using {NETWORK}\n" not in self.stderr_text():
                            raise RuntimeError(f"pulse is not using {NETWORK}: {self.stderr_text()}")
                        self.ready_line = m.group(0)
                        ready_port = int(m.group(1))
                        if self.port == 0:
                            self.port = ready_port
                        if ready_port != self.port:
                            raise RuntimeError(
                                f"pulse ready line port {ready_port} does not match {self.port}"
                            )
                        return
                    time.sleep(0.02)
                raise RuntimeError(f"pulse did not become ready: {self.log_text()[-2000:]}")
        except BaseException:
            self.kill_now()
            raise

    def _finish(self):
        if self._finished:
            return
        self._finished = True
        unregister_server(self)
        for fh in (self.outfh, self.errfh):
            if fh is not None:
                try:
                    fh.close()
                except OSError:
                    pass
        self.outfh = None
        self.errfh = None

    def stop(self, timeout=3.0):
        if self.proc is not None and self.proc.poll() is None:
            try:
                self.proc.terminate()
                self.proc.wait(timeout=timeout)
            except (ProcessLookupError, subprocess.TimeoutExpired):
                pass
        self.kill_now()

    def kill_now(self):
        if self.proc is not None and self.proc.poll() is None:
            try:
                self.proc.kill()
            except ProcessLookupError:
                pass
            try:
                self.proc.wait(timeout=2.0)
            except subprocess.TimeoutExpired:
                pass
        self._finish()

    def signal_and_wait(self, sig, timeout):
        if self.proc is None or self.proc.poll() is not None:
            raise AssertionError("server is not running")
        t0 = time.monotonic()
        os.kill(self.proc.pid, sig)
        try:
            rc = self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.kill_now()
            raise AssertionError(f"server did not exit within {timeout}s after {sig.name}")
        elapsed = time.monotonic() - t0
        self._finish()
        return rc, elapsed


def cleanup_servers():
    with _PROCESS_LOCK:
        servers = list(ACTIVE_SERVERS)
    for srv in servers:
        try:
            srv.kill_now()
        except Exception:
            pass


class ConnClosed(Exception):
    pass


class Conn:
    def __init__(self, host, port, timeout=5.0):
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(timeout)
        try:
            self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        self.buf = bytearray()
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def close(self):
        if not self.closed:
            self.closed = True
            try:
                self.sock.close()
            except OSError:
                pass

    def settimeout(self, timeout):
        self.sock.settimeout(timeout)

    def send(self, data):
        self.sock.sendall(data)

    def _recv(self):
        try:
            chunk = self.sock.recv(65536)
        except socket.timeout:
            raise TimeoutError("timed out reading from server")
        except ConnectionResetError:
            return False
        if not chunk:
            return False
        self.buf.extend(chunk)
        return True

    def read_exact(self, n):
        while len(self.buf) < n:
            if not self._recv():
                raise ConnClosed("connection closed before reply was complete")
        data = bytes(self.buf[:n])
        del self.buf[:n]
        return data

    def _read_line(self, raw):
        while True:
            idx = self.buf.find(b"\r\n")
            if idx != -1:
                line = bytes(self.buf[:idx])
                del self.buf[:idx + 2]
                raw.extend(line + b"\r\n")
                return line
            if not self._recv():
                raise ConnClosed("connection closed inside reply line")

    def read_reply_raw(self):
        raw = bytearray()
        try:
            first = self.read_exact(1)
        except ConnClosed:
            raise ConnClosed("connection closed before reply")
        raw.extend(first)
        if first in (b"+", b"-", b":", b",", b"#", b"("):
            line = self._read_line(raw)
            return bytes(raw), (first, line)
        if first in (b"$", b"="):
            line = self._read_line(raw)
            try:
                n = int(line)
            except ValueError:
                raise AssertionError(f"bad bulk length in reply: {line!r}")
            if n == -1:
                return bytes(raw), (b"$", None)
            if n < -1:
                raise AssertionError(f"bad bulk length in reply: {n}")
            data = self.read_exact(n + 2)
            raw.extend(data)
            if data[-2:] != b"\r\n":
                raise AssertionError("bad bulk terminator in reply")
            return bytes(raw), (b"$", data[:-2])
        if first == b"*":
            line = self._read_line(raw)
            try:
                n = int(line)
            except ValueError:
                raise AssertionError(f"bad array length in reply: {line!r}")
            if n == -1:
                return bytes(raw), (b"*", None)
            if n < 0:
                raise AssertionError(f"bad array length in reply: {n}")
            items = []
            for _ in range(n):
                subraw, subval = self.read_reply_raw()
                raw.extend(subraw)
                items.append(subval)
            return bytes(raw), (b"*", items)
        if first in (b">", b"~", b"%"):
            items = []
            for _ in range(int(self._read_line(raw)) * (2 if first == b"%" else 1)):
                subraw, subval = self.read_reply_raw()
                raw.extend(subraw)
                items.append(subval)
            return bytes(raw), (first, items)
        if first == b"_":
            self._read_line(raw)
            return bytes(raw), (first, None)
        raise AssertionError(f"unexpected reply type byte {first!r}")

    def command(self, *args):
        self.send(resp(*args))
        return self.read_reply_raw()

    def expect_closed(self, timeout=2.0):
        if self.buf:
            return False
        old = self.sock.gettimeout()
        self.sock.settimeout(timeout)
        try:
            data = self.sock.recv(1)
        except socket.timeout:
            return False
        except (ConnectionResetError, OSError):
            return True
        finally:
            try:
                self.sock.settimeout(old)
            except OSError:
                pass
        return data == b""


def resp(*args):
    parts = [b"*%d\r\n" % len(args)]
    for a in args:
        if isinstance(a, str):
            a = a.encode()
        elif isinstance(a, int):
            a = str(a).encode()
        elif not isinstance(a, (bytes, bytearray)):
            a = str(a).encode()
        a = bytes(a)
        parts.append(b"$%d\r\n" % len(a))
        parts.append(a)
        parts.append(b"\r\n")
    return b"".join(parts)


def reply_bulk(data):
    return b"$%d\r\n" % len(data) + data + b"\r\n"


def reply_int(n):
    return b":%d\r\n" % n


def parse_int_reply(raw):
    m = re.fullmatch(rb":(-?\d+)\r\n", raw)
    if not m:
        raise AssertionError(f"not an integer reply: {raw!r}")
    return int(m.group(1))


def hash_set(val):
    kind, items = val
    if kind != b"*" or items is None:
        raise AssertionError("reply is not an array")
    if len(items) % 2 != 0:
        raise AssertionError("hash reply has odd number of items")
    out = set()
    for i in range(0, len(items), 2):
        kk, kv = items[i]
        vk, vv = items[i + 1]
        if kk != b"$" or vk != b"$" or kv is None or vv is None:
            raise AssertionError("hash reply contains non-bulk item")
        out.add((kv, vv))
    return out


def arg_name(args):
    a = args[0]
    if isinstance(a, str):
        a = a.encode()
    elif isinstance(a, int):
        a = str(a).encode()
    return bytes(a)


class Differ:
    def __init__(self, target, reference):
        self.target = target
        self.reference = reference
        self.a = Conn(target.host, target.port, timeout=8.0)
        self.b = Conn(reference.host, reference.port, timeout=8.0)

    def close(self):
        self.a.close()
        self.b.close()

    def compare_raw(self, req, label, hgetall=False):
        self.a.send(req)
        self.b.send(req)
        ra, va = self.a.read_reply_raw()
        rb, vb = self.b.read_reply_raw()
        same = False
        if hgetall and ra.startswith(b"*") and rb.startswith(b"*"):
            try:
                same = hash_set(va) == hash_set(vb)
            except AssertionError:
                same = False
        else:
            same = ra == rb
        if not same:
            raise AssertionError(
                f"differential mismatch for {label}: req={req[:240]!r} "
                f"target={ra[:400]!r} reference={rb[:400]!r}"
            )

    def compare_args(self, args, label=None):
        req = resp(*args)
        name = label or repr(args)
        if len(name) > 240:
            name = name[:240]
        hgetall = arg_name(args).lower() == b"hgetall"
        self.compare_raw(req, name, hgetall=hgetall)


def run_items(ctx, differ, items):
    for check_name, args, mark in items:
        differ.compare_args(args)
        if mark:
            ctx.check(check_name, True)


def expect_raw(conn, args, expected, what=""):
    raw, _ = conn.command(*args)
    if raw != expected:
        raise AssertionError(f"{what or args!r}: expected {expected!r}, got {raw!r}")
    return raw


def ping_ok(host, port, timeout=3.0):
    try:
        with Conn(host, port, timeout=timeout) as c:
            raw, _ = c.command("PING")
            return raw == b"+PONG\r\n"
    except Exception:
        return False


def read_rss_bytes(pid):
    with open(f"/proc/{pid}/status", "r", encoding="ascii") as f:
        for line in f:
            if line.startswith("VmRSS:"):
                parts = line.split()
                return int(parts[1]) * 1024
    raise AssertionError(f"no VmRSS for pid {pid}")


# ---------------------------------------------------------------------------
# Differential tests


@test(
    "differential_commands",
    checks=(
        "success", "missing", "wrongtype", "arity", "bad_option", "integers",
        "lrange", "case", "unknown", "binary", "empty", "hgetall",
        "set_options", "expire_options", "quit",
    ),
    timeout=90,
)
def differential_commands(ctx):
    target = ctx.start_target()
    ref = ctx.start_redis()
    differ = Differ(target, ref)
    try:
        items = []

        def add(check, *args):
            items.append((check, args, True))

        def setup(*args):
            items.append(("", args, False))

        # Success and basic state-changing commands.
        add("success", "FLUSHDB")
        add("success", "PING")
        add("success", "PING", "hello")
        add("success", "ECHO", "hello")
        add("success", "ECHO", "")
        add("success", "SET", "sk", "sv")
        add("success", "GET", "sk")
        add("success", "INCR", "inc")
        add("success", "INCR", "inc")
        add("success", "DECR", "inc")
        add("success", "DECR", "dec")
        add("success", "EXISTS", "sk", "inc", "dec")
        add("success", "EXISTS", "sk", "sk")
        add("success", "DEL", "dec")
        add("success", "DEL", "missingkey")
        add("success", "SET", "setex", "v", "EX", "100000")
        add("success", "GET", "setex")
        add("success", "EXPIRE", "setex", "1000000")
        add("success", "TTL", "setex")
        add("success", "PERSIST", "setex")
        add("success", "TTL", "setex")
        add("success", "DBSIZE")
        add("success", "LPUSH", "l1", "a", "b", "c")
        add("success", "RPUSH", "l1", "d", "e")
        add("success", "LPOP", "l1")
        add("success", "RPOP", "l1")
        add("success", "LPOP", "l1", "2")
        add("success", "RPOP", "l1", "2")
        add("success", "LRANGE", "l1", "0", "-1")
        add("success", "LPOP", "l1", "0")
        add("success", "RPOP", "l1", "0")
        add("success", "HSET", "h1", "f1", "v1", "f2", "v2")
        add("success", "HGET", "h1", "f1")
        add("success", "HSET", "h1", "f1", "new")
        add("success", "HDEL", "h1", "f2")
        add("success", "HSET", "h1", "f3", "v3")
        add("success", "FLUSHDB", "ASYNC")
        add("success", "SET", "a", "1")
        add("success", "FLUSHDB", "SYNC")

        # Missing keys.
        add("missing", "GET", "nokey")
        add("missing", "EXISTS", "nokey")
        add("missing", "TTL", "nokey")
        add("missing", "PERSIST", "nokey")
        add("missing", "DEL", "nokey")
        add("missing", "EXPIRE", "nokey", "10")
        add("missing", "LPOP", "nolist")
        add("missing", "RPOP", "nolist")
        add("missing", "LPOP", "nolist", "2")
        add("missing", "RPOP", "nolist", "2")
        add("missing", "LPOP", "nolist", "0")
        add("missing", "RPOP", "nolist", "0")
        add("missing", "LRANGE", "nolist", "0", "-1")
        add("missing", "HGET", "nohash", "f")
        add("missing", "HDEL", "nohash", "f")
        add("missing", "HGETALL", "nohash")
        add("missing", "DECR", "missingdec")

        # Wrong type.
        add("wrongtype", "FLUSHDB")
        setup("SET", "wt_str", "x")
        setup("LPUSH", "wt_list", "a")
        setup("HSET", "wt_hash", "f", "v")
        add("wrongtype", "LPUSH", "wt_str", "a")
        add("wrongtype", "RPUSH", "wt_str", "a")
        add("wrongtype", "LPOP", "wt_str")
        add("wrongtype", "RPOP", "wt_str")
        add("wrongtype", "LPOP", "wt_str", "1")
        add("wrongtype", "LRANGE", "wt_str", "0", "-1")
        add("wrongtype", "HSET", "wt_str", "f", "v")
        add("wrongtype", "HGET", "wt_str", "f")
        add("wrongtype", "HDEL", "wt_str", "f")
        add("wrongtype", "HGETALL", "wt_str")
        add("wrongtype", "GET", "wt_list")
        add("wrongtype", "INCR", "wt_list")
        add("wrongtype", "INCR", "wt_hash")
        add("wrongtype", "DECR", "wt_list")
        add("wrongtype", "HSET", "wt_list", "f", "v")
        add("wrongtype", "HGET", "wt_list", "f")
        add("wrongtype", "HDEL", "wt_list", "f")
        add("wrongtype", "HGETALL", "wt_list")
        add("wrongtype", "LPUSH", "wt_hash", "x")
        add("wrongtype", "RPUSH", "wt_hash", "x")
        add("wrongtype", "LPOP", "wt_hash")
        add("wrongtype", "RPOP", "wt_hash")
        add("wrongtype", "LRANGE", "wt_hash", "0", "-1")
        add("wrongtype", "INCR", "wt_str")
        add("wrongtype", "DECR", "wt_str")

        # Wrong arity.
        add("arity", "GET")
        add("arity", "GET", "a", "b")
        add("arity", "SET")
        add("arity", "SET", "a")
        add("arity", "SET", "a", "b", "c", "d", "e")
        add("arity", "ECHO")
        add("arity", "ECHO", "a", "b")
        add("arity", "PING", "a", "b")
        add("arity", "INCR")
        add("arity", "INCR", "a", "b")
        add("arity", "DECR")
        add("arity", "DECR", "a", "b")
        add("arity", "DEL")
        add("arity", "EXISTS")
        add("arity", "EXPIRE")
        add("arity", "EXPIRE", "a")
        add("arity", "TTL")
        add("arity", "TTL", "a", "b")
        add("arity", "PERSIST")
        add("arity", "PERSIST", "a", "b")
        add("arity", "DBSIZE", "a")
        add("arity", "LPUSH")
        add("arity", "LPUSH", "k")
        add("arity", "RPUSH")
        add("arity", "RPUSH", "k")
        add("arity", "LPOP")
        add("arity", "LPOP", "k", "1", "2")
        add("arity", "RPOP")
        add("arity", "RPOP", "k", "1", "2")
        add("arity", "LRANGE")
        add("arity", "LRANGE", "k", "0")
        add("arity", "LRANGE", "k", "0", "-1", "extra")
        add("arity", "HSET")
        add("arity", "HSET", "k")
        add("arity", "HSET", "k", "f")
        add("arity", "HSET", "k", "f", "v", "extra")
        add("arity", "HGET")
        add("arity", "HGET", "k")
        add("arity", "HGET", "k", "f", "extra")
        add("arity", "HDEL")
        add("arity", "HDEL", "k")
        add("arity", "HGETALL")
        add("arity", "HGETALL", "k", "extra")

        # Bad options.
        add("bad_option", "FLUSHDB")
        add("bad_option", "SET", "k", "v", "BOGUS")
        add("bad_option", "SET", "k", "v", "EX")
        add("bad_option", "SET", "k", "v", "EX", "abc")
        add("bad_option", "SET", "k", "v", "EX", "0")
        add("bad_option", "SET", "k", "v", "EX", "-1")
        add("bad_option", "SET", "k", "v", "EX", "9999999999999999999")
        add("bad_option", "SET", "k", "v", "EX", "9223372036854775807")
        add("bad_option", "SET", "k", "v", "PX", "0")
        add("bad_option", "SET", "k", "v", "PX", "-1")
        add("bad_option", "SET", "k", "v", "PX", "abc")
        add("bad_option", "SET", "k", "v", "PX", "9999999999999999999")
        add("bad_option", "SET", "k", "v", "PX", "9223372036854775807")
        add("bad_option", "SET", "k", "v", "NX", "XX")
        add("bad_option", "SET", "k", "v", "XX", "NX")
        add("bad_option", "SET", "k", "v", "EX", "10", "PX", "20")
        add("bad_option", "SET", "k", "v", "EX", "10", "NX", "XX")
        add("bad_option", "SET", "k", "v", "EX", "10", "BOGUS")
        setup("SET", "k", "v")
        add("bad_option", "EXPIRE", "k", "10", "BOGUS")
        add("bad_option", "EXPIRE", "k", "10", "NX", "XX")
        add("bad_option", "EXPIRE", "k", "10", "GT", "LT")
        add("bad_option", "EXPIRE", "k", "10", "NX", "GT")
        add("bad_option", "EXPIRE", "k", "10", "NX", "LT")
        add("bad_option", "EXPIRE", "k", "abc")
        add("bad_option", "SET", "k", "v")
        for secs in ("-9223372036854775808", "-9223372036854776", "9223372036854775807", "-9223372036854775"):
            add("bad_option", "EXPIRE", "k", secs)
            add("bad_option", "EXISTS", "k")
        add("bad_option", "EXPIRE", "k", "9999999999999999999")
        add("bad_option", "EXPIRE", "k", "9223372036854775807")
        add("bad_option", "EXPIRE", "k", "10", "1", "2")
        add("bad_option", "FLUSHDB", "BOGUS")
        add("bad_option", "FLUSHDB", "ASYNC", "extra")

        # SET options that succeed, and TTL round trips.
        add("set_options", "FLUSHDB")
        add("set_options", "SET", "o1", "v", "EX", "100000")
        add("set_options", "TTL", "o1")
        add("set_options", "SET", "o2", "v", "PX", "100000000")
        add("set_options", "TTL", "o2")
        add("set_options", "SET", "o3", "v", "NX")
        add("set_options", "SET", "o3", "v2", "NX")
        add("set_options", "GET", "o3")
        add("set_options", "SET", "o3", "v3", "XX")
        add("set_options", "SET", "o4", "v", "XX")
        add("set_options", "SET", "o5", "v", "EX", "100000", "NX")
        add("set_options", "SET", "o5", "v2", "EX", "100000", "NX")
        add("set_options", "SET", "o5", "v3", "PX", "100000000", "XX")
        add("set_options", "TTL", "o5")
        add("set_options", "SET", "o5", "v4")
        add("set_options", "TTL", "o5")
        add("set_options", "SET", "o6", "v", "PX", "100000000", "NX")
        add("set_options", "TTL", "o6")

        # EXPIRE options.
        add("expire_options", "FLUSHDB")
        add("expire_options", "SET", "e1", "v")
        add("expire_options", "EXPIRE", "e1", "100000")
        add("expire_options", "TTL", "e1")
        add("expire_options", "EXPIRE", "e1", "200000", "NX")
        add("expire_options", "TTL", "e1")
        add("expire_options", "SET", "e2", "v")
        add("expire_options", "EXPIRE", "e2", "100000", "NX")
        add("expire_options", "TTL", "e2")
        add("expire_options", "EXPIRE", "e2", "200000", "XX")
        add("expire_options", "TTL", "e2")
        add("expire_options", "SET", "e3", "v")
        add("expire_options", "EXPIRE", "e3", "100000", "XX")
        add("expire_options", "EXPIRE", "e1", "200000", "GT")
        add("expire_options", "TTL", "e1")
        add("expire_options", "EXPIRE", "e1", "100000", "GT")
        add("expire_options", "TTL", "e1")
        add("expire_options", "EXPIRE", "e1", "100000", "LT")
        add("expire_options", "TTL", "e1")
        add("expire_options", "EXPIRE", "e1", "200000", "LT")
        add("expire_options", "TTL", "e1")
        add("expire_options", "SET", "e4", "v")
        add("expire_options", "EXPIRE", "e4", "100000", "GT")
        add("expire_options", "TTL", "e4")
        add("expire_options", "EXPIRE", "e4", "100000", "LT")
        add("expire_options", "TTL", "e4")
        add("expire_options", "SET", "e5", "v")
        add("expire_options", "EXPIRE", "e5", "100000", "XX", "GT")
        add("expire_options", "EXPIRE", "e1", "200000", "XX", "GT")
        add("expire_options", "TTL", "e1")
        add("expire_options", "EXPIRE", "e1", "90000", "XX", "LT")
        add("expire_options", "TTL", "e1")
        add("expire_options", "SET", "e6", "v")
        add("expire_options", "EXPIRE", "e6", "0")
        add("expire_options", "EXISTS", "e6")
        add("expire_options", "SET", "e7", "v")
        add("expire_options", "EXPIRE", "e7", "-5")
        add("expire_options", "EXISTS", "e7")
        add("expire_options", "SET", "e8", "v", "EX", "100000")
        add("expire_options", "PERSIST", "e8")
        add("expire_options", "TTL", "e8")
        add("expire_options", "PERSIST", "e8")
        add("expire_options", "EXPIRE", "missing", "100")

        # Integers, including extremes and overflow.
        add("integers", "FLUSHDB")
        add("integers", "INCR", "i0")
        add("integers", "INCR", "i0")
        add("integers", "DECR", "i0")
        add("integers", "DECR", "i0")
        add("integers", "DECR", "i0")
        add("integers", "SET", "imax", "9223372036854775807")
        add("integers", "INCR", "imax")
        add("integers", "DECR", "imax")
        add("integers", "GET", "imax")
        add("integers", "SET", "imin", "-9223372036854775808")
        add("integers", "DECR", "imin")
        add("integers", "INCR", "imin")
        add("integers", "GET", "imin")
        for idx, bad in enumerate([
            "abc", "1.0", "+1", " 1", "1 ", "01", "-0", "", "-",
            "9223372036854775808", "-9223372036854775809",
            "999999999999999999999999999999", "00", "+0", "1\n", "\x001",
        ]):
            key = f"bad{idx}"
            setup("SET", key, bad)
            add("integers", "INCR", key)
            add("integers", "DECR", key)
            add("integers", "GET", key)
        add("integers", "INCR", "freshinc")
        add("integers", "DECR", "freshdec")
        add("integers", "SET", "istr", "notint")
        add("integers", "INCR", "istr")
        add("integers", "DECR", "istr")
        add("integers", "GET", "istr")

        # LRANGE indexes and LPOP/RPOP counts.
        add("lrange", "FLUSHDB")
        setup("RPUSH", "lr", "a", "b", "c", "d", "e")
        add("lrange", "LRANGE", "lr", "0", "-1")
        add("lrange", "LRANGE", "lr", "0", "0")
        add("lrange", "LRANGE", "lr", "-1", "-1")
        add("lrange", "LRANGE", "lr", "-2", "-1")
        add("lrange", "LRANGE", "lr", "-100", "100")
        add("lrange", "LRANGE", "lr", "1", "3")
        add("lrange", "LRANGE", "lr", "3", "1")
        add("lrange", "LRANGE", "lr", "-1", "-2")
        add("lrange", "LRANGE", "lr", "5", "10")
        add("lrange", "LRANGE", "lr", "-9223372036854775808", "9223372036854775807")
        add("lrange", "LRANGE", "lr", "-9223372036854775808", "-1")
        add("lrange", "LRANGE", "lr", "0", "9223372036854775807")
        add("lrange", "LRANGE", "lr", "9223372036854775807", "9223372036854775807")
        add("lrange", "LRANGE", "lr", "x", "1")
        add("lrange", "LRANGE", "lr", "0", "y")
        add("lrange", "LRANGE", "lr", "01", "1")
        add("lrange", "LRANGE", "lr", "-0", "1")
        add("lrange", "LPOP", "lr", "-1")
        add("lrange", "LPOP", "lr", "-9223372036854775808")
        add("lrange", "LPOP", "lr", "0")
        add("lrange", "RPOP", "lr", "-1")
        add("lrange", "LRANGE", "lr", "0", "-1")
        setup("RPUSH", "lrc", "a", "b")
        add("lrange", "LPOP", "lrc", "9223372036854775807")
        add("lrange", "EXISTS", "lrc")
        setup("RPUSH", "lrc2", "a", "b")
        add("lrange", "RPOP", "lrc2", "100")

        # Mixed-case command and option names.
        add("case", "FLUSHDB")
        add("case", "PiNg")
        add("case", "EcHo", "Hi")
        add("case", "SeT", "CaseKey", "CaseVal", "Ex", "100000")
        add("case", "GeT", "casekey")
        add("case", "ExIsTs", "CASEKEY")
        add("case", "TtL", "casekey")
        add("case", "PeRsIsT", "casekey")
        add("case", "LpUsH", "CaseList", "A", "B")
        add("case", "RpUsH", "caselist", "C")
        add("case", "LrAnGe", "CASELIST", "0", "-1")
        add("case", "LpOp", "CaseList")
        add("case", "HsEt", "CaseHash", "F", "V")
        add("case", "HgEt", "casehash", "f")
        add("case", "HgEtAlL", "casehash")
        add("case", "HdEl", "CASEHASH", "f")
        add("case", "ExPiRe", "casekey", "100000")
        add("case", "TtL", "casekey")
        add("case", "InCr", "CaseInt")
        add("case", "DeCr", "caseint")
        add("case", "DeL", "CASELIST")
        add("case", "FlUsHdB")

        # Unknown commands, including long names, long arguments and CR/LF.
        add("unknown", "FLUSHDB")
        add("unknown", "FOO")
        add("unknown", "FOO", "a", "b")
        add("unknown", "nonexistent", "a", "b", "c")
        add("unknown", "", "")
        add("unknown", "x" * 127)
        add("unknown", "x" * 128)
        add("unknown", "x" * 129)
        add("unknown", "x" * 300)
        add("unknown", "x" * 300, "y" * 300)
        add("unknown", "foo", *(["a" * 50] * 12))
        add("unknown", "FOO", "a\r\nb", "c\nd")
        add("unknown", "bad\r\nname", "arg\r\n")
        add("unknown", "FOO", "\x00\xff\x01")
        add("unknown", "SETX", "k", "v")
        add("unknown", "GETX")
        add("unknown", "DELX", "a")

        # Binary data and empty keys/values.
        add("binary", "FLUSHDB")
        allbytes = bytes(range(256))
        bkey = b"\x00\xff\r\nkey"
        bval = b"\xff\x00\r\n\xfe value \x7f"
        add("binary", "SET", bkey, bval)
        add("binary", "GET", bkey)
        add("binary", "EXISTS", bkey)
        add("binary", "ECHO", bval)
        add("binary", "PING", allbytes)
        add("binary", "SET", "allbytes", allbytes)
        add("binary", "GET", "allbytes")
        add("binary", "LPUSH", "binlist", b"a\x00b", b"\r\n", b"\xff")
        add("binary", "LRANGE", "binlist", "0", "-1")
        add("binary", "RPUSH", "binlist", b"")
        add("binary", "LPOP", "binlist")
        add("binary", "RPOP", "binlist")
        add("binary", "HSET", "binhash", b"f\x00\xff", b"v\r\n\x00")
        add("binary", "HGET", "binhash", b"f\x00\xff")
        add("binary", "HGETALL", "binhash")
        add("binary", "HDEL", "binhash", b"f\x00\xff")
        add("binary", "EXISTS", "binhash")
        add("binary", "DEL", bkey)

        add("empty", "FLUSHDB")
        add("empty", "SET", "", "")
        add("empty", "GET", "")
        add("empty", "EXISTS", "", "")
        add("empty", "TTL", "")
        add("empty", "PERSIST", "")
        add("empty", "DEL", "")
        add("empty", "FLUSHDB")
        add("empty", "LPUSH", "", "")
        add("empty", "LRANGE", "", "0", "-1")
        add("empty", "LPOP", "")
        add("empty", "FLUSHDB")
        add("empty", "HSET", "", "", "")
        add("empty", "HGET", "", "")
        add("empty", "HGETALL", "")
        add("empty", "HDEL", "", "")
        add("empty", "HGETALL", "")
        add("empty", "FLUSHDB")

        # HGETALL as sets of pairs.
        add("hgetall", "HSET", "gh", "b", "2", "a", "1", "c", "3")
        add("hgetall", "HGETALL", "gh")
        add("hgetall", "HDEL", "gh", "a")
        add("hgetall", "HGETALL", "gh")
        add("hgetall", "HSET", "gh", "b", "22")
        add("hgetall", "HGETALL", "gh")
        add("hgetall", "HGETALL", "no_such_hash")

        run_items(ctx, differ, items)

        # QUIT replies and closes both connections.
        qa = Conn(target.host, target.port, timeout=5.0)
        qb = Conn(ref.host, ref.port, timeout=5.0)
        try:
            req = resp("QUIT")
            qa.send(req)
            qb.send(req)
            ra, _ = qa.read_reply_raw()
            rb, _ = qb.read_reply_raw()
            if ra != rb:
                raise AssertionError(f"QUIT reply differs: {ra!r} vs {rb!r}")
            if not qa.expect_closed(2.0) or not qb.expect_closed(2.0):
                raise AssertionError("QUIT did not close both connections")
        finally:
            qa.close()
            qb.close()
        ctx.check("quit", True)
    finally:
        differ.close()


def random_value(rng):
    kind = rng.randrange(12)
    if kind < 4:
        choice = rng.choice([
            b"0", b"1", b"-1", b"2", b"100", b"-100",
            b"9223372036854775807", b"-9223372036854775808",
            str(rng.randint(-1000, 1000)).encode(),
        ])
        return choice
    if kind < 6:
        return b""
    if kind == 6:
        alphabet = b"abcXYZ0123"
        return bytes(rng.choice(alphabet) for _ in range(rng.randrange(0, 12)))
    alphabet = b"ab\x00\r\n\xff 12"
    return bytes(rng.choice(alphabet) for _ in range(rng.randrange(0, 16)))


def build_random_commands(seed=20261223, count=20000):
    rng = random.Random(seed)
    keys = [f"k{i}".encode() for i in range(6)]
    field_set = [b"f0", b"f1", b"f2", b"f3", b"f4", b"", b"\x00\xff"]
    maybe_expiring = set()
    commands = []
    cmds = [
        "PING", "ECHO", "SET", "GET", "INCR", "DECR", "DEL", "EXISTS",
        "EXPIRE", "TTL", "PERSIST", "DBSIZE", "FLUSHDB", "LPUSH", "RPUSH",
        "LPOP", "RPOP", "LRANGE", "HSET", "HGET", "HDEL", "HGETALL",
    ]
    weights = [30, 30, 90, 70, 60, 60, 50, 50, 60, 50, 40, 12, 4,
               60, 60, 50, 50, 60, 60, 50, 50, 50]
    seen = set()
    while len(commands) < count:
        cmd = rng.choices(cmds, weights=weights, k=1)[0]
        seen.add(cmd.encode())
        key = rng.choice(keys)
        if cmd == "PING":
            if rng.randrange(5) == 0:
                commands.append([b"PING", random_value(rng)])
            else:
                commands.append([b"PING"])
        elif cmd == "ECHO":
            commands.append([b"ECHO", random_value(rng)])
        elif cmd == "SET":
            k = rng.choice(keys)
            val = random_value(rng)
            mode = rng.randrange(100)
            if mode < 55:
                commands.append([b"SET", k, val])
                maybe_expiring.discard(k)
            elif mode < 70:
                commands.append([b"SET", k, val, b"EX", b"1000000"])
                maybe_expiring.add(k)
            elif mode < 80:
                commands.append([b"SET", k, val, b"PX", b"1000000000"])
                maybe_expiring.add(k)
            elif mode < 85:
                commands.append([b"SET", k, val, b"NX"])
            elif mode < 90:
                commands.append([b"SET", k, val, b"XX"])
                maybe_expiring.discard(k)
            elif mode < 94:
                commands.append([b"SET", k, val, b"EX", b"1000000", b"NX"])
                maybe_expiring.add(k)
            elif mode < 98:
                commands.append([b"SET", k, val, b"PX", b"1000000000", b"XX"])
                maybe_expiring.add(k)
            else:
                commands.append([b"SET", k, val, b"NX", b"EX", b"1000000"])
                maybe_expiring.add(k)
        elif cmd in ("GET", "INCR", "DECR"):
            commands.append([cmd.encode(), key])
        elif cmd == "DEL":
            ks = [rng.choice(keys) for _ in range(rng.randint(1, 3))]
            commands.append([b"DEL"] + ks)
            for k in ks:
                maybe_expiring.discard(k)
        elif cmd == "EXISTS":
            ks = [rng.choice(keys) for _ in range(rng.randint(1, 3))]
            commands.append([b"EXISTS"] + ks)
        elif cmd == "EXPIRE":
            secs = rng.choice([b"-100", b"-1", b"0", b"100000", b"1000000"])
            arg = [b"EXPIRE", key, secs]
            opt = rng.randrange(3)
            if opt == 1:
                arg.append(b"NX")
            elif opt == 2:
                arg.append(b"XX")
            commands.append(arg)
            if secs in (b"-100", b"-1", b"0"):
                maybe_expiring.discard(key)
            else:
                maybe_expiring.add(key)
        elif cmd == "TTL":
            candidates = [k for k in keys if k not in maybe_expiring]
            if not candidates:
                k = rng.choice(keys)
                commands.append([b"PERSIST", k])
                maybe_expiring.discard(k)
                candidates = [k]
            commands.append([b"TTL", rng.choice(candidates)])
        elif cmd == "PERSIST":
            commands.append([b"PERSIST", key])
            maybe_expiring.discard(key)
        elif cmd == "DBSIZE":
            commands.append([b"DBSIZE"])
        elif cmd == "FLUSHDB":
            if rng.randrange(3) == 0:
                commands.append([b"FLUSHDB", rng.choice([b"ASYNC", b"SYNC"])])
            else:
                commands.append([b"FLUSHDB"])
            maybe_expiring.clear()
        elif cmd in ("LPUSH", "RPUSH"):
            vals = [random_value(rng) for _ in range(rng.randint(1, 3))]
            commands.append([cmd.encode(), key] + vals)
        elif cmd in ("LPOP", "RPOP"):
            if rng.randrange(10) < 7:
                commands.append([cmd.encode(), key])
            else:
                cnt = rng.choice([b"0", b"1", b"2", b"10", b"100", b"-1"])
                commands.append([cmd.encode(), key, cnt])
        elif cmd == "LRANGE":
            a = rng.choice([b"-1000", b"-3", b"-1", b"0", b"1", b"3", b"100000",
                            b"-9223372036854775808"])
            b = rng.choice([b"-1000", b"-1", b"0", b"1", b"5", b"100000",
                            b"9223372036854775807"])
            commands.append([b"LRANGE", key, a, b])
        elif cmd == "HSET":
            args = [b"HSET", key]
            for _ in range(rng.randint(1, 3)):
                args.append(rng.choice(field_set))
                args.append(random_value(rng))
            commands.append(args)
        elif cmd == "HGET":
            commands.append([b"HGET", key, rng.choice(field_set)])
        elif cmd == "HDEL":
            args = [b"HDEL", key]
            for _ in range(rng.randint(1, 2)):
                args.append(rng.choice(field_set))
            commands.append(args)
        elif cmd == "HGETALL":
            commands.append([b"HGETALL", key])
    return commands, seen


@test(
    "differential_random",
    checks=("random_20000", "command_coverage", "hgetall_set"),
    timeout=240,
)
def differential_random(ctx):
    target = ctx.start_target()
    ref = ctx.start_redis()
    commands, seen = build_random_commands()
    expected_cmds = {
        b"PING", b"ECHO", b"SET", b"GET", b"INCR", b"DECR", b"DEL",
        b"EXISTS", b"EXPIRE", b"TTL", b"PERSIST", b"DBSIZE", b"FLUSHDB",
        b"LPUSH", b"RPUSH", b"LPOP", b"RPOP", b"LRANGE", b"HSET", b"HGET",
        b"HDEL", b"HGETALL",
    }
    differ = Differ(target, ref)
    try:
        differ.compare_args([b"FLUSHDB"])
        hgetall_count = 0
        for i, args in enumerate(commands):
            differ.compare_args(args, label=f"random #{i} {args!r}"[:240])
            if arg_name(args).lower() == b"hgetall":
                hgetall_count += 1
        ctx.check("random_20000", len(commands) >= 20000, f"ran {len(commands)}")
        missing = expected_cmds - seen
        ctx.check("command_coverage", not missing, f"missing {sorted(missing)}")
        ctx.check("hgetall_set", hgetall_count > 0, f"hgetall count {hgetall_count}")
    finally:
        differ.close()


# ---------------------------------------------------------------------------
# redis-cli tests


@test(
    "redis_cli_session",
    checks=("exit_code", "session_output"),
    timeout=30,
)
def redis_cli_session(ctx):
    srv = ctx.start_target()
    script = (
        "PING\n"
        "SET k v\n"
        "GET k\n"
        "ECHO hi\n"
        "INCR n\n"
        "INCR n\n"
        "LPUSH l a b\n"
        "LRANGE l 0 -1\n"
        "HSET h f1 v1 f2 v2\n"
        "HGETALL h\n"
        "HSET h f1 v2\n"
        "HGET h f1\n"
        "HDEL h f2\n"
        "EXPIRE k 100\n"
        "TTL k\n"
        "PERSIST k\n"
        "TTL k\n"
        "DBSIZE\n"
    )
    try:
        p = subprocess.run(
            [REDIS_CLI, "-h", srv.host, "-p", str(srv.port)],
            input=script.encode(),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=15,
        )
    except subprocess.TimeoutExpired:
        raise AssertionError("redis-cli session timed out")
    out = p.stdout.decode("utf-8", "replace").replace("\r\n", "\n")
    expected = (
        "PONG\nOK\nv\nhi\n1\n2\n2\nb\na\n"
        "2\nf1\nv1\nf2\nv2\n0\nv2\n1\n1\n100\n1\n-1\n4\n"
    )
    ctx.check("exit_code", p.returncode == 0, f"rc={p.returncode} stderr={p.stderr!r}")
    ctx.check("session_output", out == expected, f"got {out!r}")


@test(
    "redis_cli_pipe",
    checks=("pipe_summary", "pipe_data"),
    timeout=40,
)
def redis_cli_pipe(ctx):
    srv = ctx.start_target()
    count = 200
    payload = b"".join(
        resp(b"SET", f"pipe_{i}".encode(), f"value_{i}".encode())
        for i in range(count)
    )
    try:
        p = subprocess.run(
            [REDIS_CLI, "-h", srv.host, "-p", str(srv.port), "--pipe"],
            input=payload,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=20,
        )
    except subprocess.TimeoutExpired:
        raise AssertionError("redis-cli --pipe timed out")
    out = p.stdout.decode("utf-8", "replace")
    summary = f"errors: 0, replies: {count}"
    ctx.check(
        "pipe_summary",
        p.returncode == 0 and summary in out,
        f"rc={p.returncode} out={out!r} err={p.stderr!r}",
    )
    with ctx.conn(srv) as c:
        raw, _ = c.command("DBSIZE")
        raw2, _ = c.command("GET", "pipe_123")
        raw3, _ = c.command("GET", "pipe_0")
        ok = raw == reply_int(count) and raw2 == reply_bulk(b"value_123") and raw3 == reply_bulk(b"value_0")
    ctx.check("pipe_data", ok, f"dbsize={raw!r} get123={raw2!r} get0={raw3!r}")


# ---------------------------------------------------------------------------
# Protocol tests


@test(
    "protocol_split_every_byte",
    checks=("all_splits", "stored"),
    timeout=40,
)
def protocol_split_every_byte(ctx):
    srv = ctx.start_target()
    req = resp("SET", "split-key", "split-value-123")
    with ctx.conn(srv) as c:
        for i in range(len(req) + 1):
            c.send(req[:i])
            if 0 < i < len(req):
                time.sleep(0.002)
            c.send(req[i:])
            raw, _ = c.read_reply_raw()
            if raw != b"+OK\r\n":
                raise AssertionError(f"split at {i}: reply {raw!r}")
        raw, _ = c.command("GET", "split-key")
        if raw != reply_bulk(b"split-value-123"):
            raise AssertionError(f"stored value wrong: {raw!r}")
    ctx.check("all_splits", True)
    ctx.check("stored", True)


@test(
    "protocol_byte_by_byte",
    checks=("reply_bytes",),
    timeout=40,
)
def protocol_byte_by_byte(ctx):
    srv = ctx.start_target()
    val = b"\x00\r\n\xff"
    payload = (
        resp("SET", "bb", val)
        + resp("GET", "bb")
        + resp("ECHO", "hi")
        + resp("INCR", "bbn")
    )
    expected = (
        b"+OK\r\n"
        + reply_bulk(val)
        + reply_bulk(b"hi")
        + reply_int(1)
    )
    with ctx.conn(srv) as c:
        for b in payload:
            c.send(bytes([b]))
            time.sleep(0.0005)
        data = bytearray()
        c.settimeout(10)
        while len(data) < len(expected):
            chunk = c.sock.recv(4096)
            if not chunk:
                break
            data.extend(chunk)
        got = bytes(data)
    ctx.check("reply_bytes", got == expected, f"expected {expected!r}, got {got[:200]!r}")


@test(
    "protocol_10000_one_write",
    checks=("replies",),
    timeout=40,
)
def protocol_10000_one_write(ctx):
    srv = ctx.start_target()
    n = 10000
    req = resp("INCR", "counter") * n
    expected = b"".join(reply_int(i) for i in range(1, n + 1))
    s = socket.create_connection((srv.host, srv.port), timeout=10)
    s.settimeout(15)
    try:
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        s.sendall(req)
        data = bytearray()
        while len(data) < len(expected):
            chunk = s.recv(65536)
            if not chunk:
                break
            data.extend(chunk)
    finally:
        s.close()
    got = bytes(data)
    ctx.check(
        "replies",
        got == expected,
        f"got {len(got)} bytes of expected {len(expected)}; head={got[:120]!r} tail={got[-120:]!r}",
    )


# Each command changes, or depends on, a state that the server checks before it runs the next one.
STATE_SCRIPT = [line.split() for line in """
SET k 1 / MULTI / INCR k / GET k / EXEC / GET k / MULTI / SET k 5 / DISCARD / GET k
CLIENT REPLY SKIP / GET k / GET k / CLIENT REPLY OFF / GET k / SET k 7 / CLIENT REPLY ON / GET k
SUBSCRIBE a b / GET k / PSUBSCRIBE a* / UNSUBSCRIBE a / GET k / UNSUBSCRIBE b / PUNSUBSCRIBE a* / GET k
WATCH k / SET k 8 / MULTI / GET k / EXEC / GET k / WATCH k / MULTI / GET k / EXEC
CONFIG SET requirepass pw / GET k / PING / AUTH pw / GET k / CONFIG SET requirepass "" / GET k
SELECT 3 / GET k / SET k x / SELECT 0 / GET k / SUBSCRIBE c / RESET / GET k
MULTI / GET / GET k / EXEC / GET k
""".replace("\n", " / ").split(" / ") if line.strip()]


@test("protocol_state_in_pipeline", checks=("same",))
def protocol_state_in_pipeline(ctx):
    data = b"".join(resp(*("" if w == '""' else w for w in cmd)) for cmd in STATE_SCRIPT) + resp("QUIT")
    replies = []
    for srv in (ctx.start_target(), ctx.start_redis()):
        with socket.create_connection((srv.host, srv.port), timeout=10) as s:
            s.sendall(data)
            got = b""
            while chunk := s.recv(65536):
                got += chunk
        replies.append(got)
    ours, theirs = replies
    at = next((i for i, (a, b) in enumerate(zip(ours, theirs)) if a != b), min(len(ours), len(theirs)))
    ctx.check("same", ours == theirs, f"at byte {at}: pulse {ours[at - 60:at + 60]!r} redis {theirs[at - 60:at + 60]!r}")


def run_client_script(srv, lines, wait):
    """Runs one script of clients.txt. Returns what each client was sent after each step."""
    clients = {}
    numbers = {}
    out = []

    def open_client(name):
        if name in clients:
            return
        clients[name] = socket.create_connection((srv.host, srv.port), timeout=5)
        if any("@id" + name in line for line in lines):
            clients[name].sendall(resp("CLIENT", "ID"))
            numbers["@id" + name] = clients[name].recv(100)[1:].strip().decode()

    def words(text):
        for w in re.findall(r"@id\w", text):
            open_client(w[3:])
        return ["" if w == '""' else numbers.get(w, w) for w in text.split()]

    def received():
        got = {}
        for name, sock in sorted(clients.items()):
            data = b""
            sock.setblocking(False)
            try:
                while chunk := sock.recv(1 << 20):
                    data += chunk
                else:
                    data += b"<closed>"
            except BlockingIOError:
                pass
            if data:
                # Client numbers differ, and so do idle times by some milliseconds.
                data = re.sub(rb"(\r\nid\r\n):\d+", rb"\1:N", data)
                for number in numbers.values() if re.search(rb"redirect|redir-broken", data) or "GETREDIR" in line else ():
                    data = data.replace(b":%s\r\n" % number.encode(), b":N\r\n")
                got[name] = re.sub(rb":[3-9]\d\d\r\n:1\r\n$", rb":IDLE\r\n:1\r\n", data)
        return got

    with Conn(srv.host, srv.port) as c:
        for args in (("CONFIG", "SET", "requirepass", ""), ("FLUSHALL",), ("CONFIG", "SET", "notify-keyspace-events", ""),
                     ("ACL", "DELUSER", "u", "v")):
            c.command(*args)
    for line in lines:
        if line.startswith("="):
            wait = int(line[1:]) / 1000
            continue
        first, _, rest = line.partition(" ")
        if first == "sleep":
            time.sleep(int(rest) / 1000)
        elif first == "close":
            clients.pop(rest).close()
            time.sleep(wait)
        else:
            name = first.rstrip("<")
            open_client(name)
            parts = rest.split(";") if first.endswith("<") else [rest]
            clients[name].setblocking(True)
            clients[name].sendall(b"".join(resp(*words(part)) for part in parts))
            time.sleep(wait)
        out.append((line, received()))
    for sock in clients.values():
        sock.close()
    return out


@test("several_clients", checks=("same",), timeout=180)
def several_clients(ctx):
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "clients.txt")) as f:
        blocks = [[l for l in b.splitlines() if l and not l.startswith("#")] for b in f.read().split("\n\n")]
    # Most of the time goes to waiting, so four pairs of servers each run a quarter of the scripts.
    pairs = [(ctx.start_target(), ctx.start_redis()) for _ in range(4)]

    def run(pair, scripts):
        def both(lines, wait):
            with concurrent.futures.ThreadPoolExecutor(2) as pool:
                return list(pool.map(lambda srv: run_client_script(srv, lines, wait), pair))

        for lines in scripts:
            ours, theirs = both(lines, 0.03)
            # A busy machine can delay a reply past its step, so a difference has to show again.
            if ours != theirs:
                ours, theirs = both(lines, 0.15)
            for a, b in zip(ours, theirs):
                ctx.check("same", a == b, f"script {lines[0]!r}: pulse {a!r} redis {b!r}")

    scripts = list(filter(None, blocks))
    with concurrent.futures.ThreadPoolExecutor(len(pairs)) as pool:
        list(pool.map(run, pairs, (scripts[i::len(pairs)] for i in range(len(pairs)))))


def client_fields(conn, *args):
    """The lines of CLIENT LIST as dictionaries."""
    _, (_, body) = conn.command("CLIENT", *(args or ("LIST",)))
    return [dict(f.split("=", 1) for f in line.split(" ")) for line in body.decode().splitlines() if line]


def wait_until(cond, timeout=5.0):
    end = time.time() + timeout
    while not cond():
        if time.time() > end:
            raise AssertionError("waited too long")
        time.sleep(0.01)
    return True


def plain(value):
    """A reply without its types, and with None for an entry's id, time and address in SLOWLOG GET."""
    kind, body = value
    if kind == b"*" and body is not None:
        body = [plain(v) for v in body]
        return [None, None, None, body[3], None, *body[5:7]] if len(body) == 8 and isinstance(body[0], str) and isinstance(body[3], list) else body
    return body.decode() if isinstance(body, bytes) else body


@test("command_stats", checks=("slowlog", "secrets", "counts", "errors", "percentiles", "histogram", "together", "blocked", "doctor", "large", "reset", "refused"), timeout=60)
def command_stats(ctx):
    """SLOWLOG, LATENCY HISTOGRAM and what INFO says of commands, compared with Redis but for the times."""
    servers = [ctx.start_target(), ctx.start_redis()]
    conns = [ctx.conn(srv) for srv in servers]
    others = [ctx.conn(srv) for srv in servers]

    def both(check, *args, sort=False):
        ours, theirs = (plain(c.command(*args)[1]) for c in conns)
        if args[0] == "INFO":
            ours, theirs = (re.sub(r"=[\d.]+(?=,p|\r)", "=N", re.sub(r"(usec|per_call|_sum|_max)=[\d.]+", r"\1=N", v)).split("\r\n") for v in (ours, theirs))
        if sort:
            ours, theirs = sorted(ours), sorted(theirs)
        ctx.check(check, ours == theirs, f"{args}: pulse {ours} redis {theirs}")
        return ours

    def run(*commands):
        """Sends them in one write."""
        for c in conns:
            c.send(b"".join(resp(*cmd.split(" ")) for cmd in commands))
            for _ in commands:
                c.read_reply_raw()

    try:
        run("CONFIG SET slowlog-log-slower-than 0", "CONFIG RESETSTAT", "SLOWLOG RESET")
        run("SET a 1", "LPUSH a 1", "GET", "NOPE", "MULTI", "INCR a", "GET a", "EXEC", "OBJECT ENCODING a", "CLIENT SETNAME me")
        both("slowlog", "SLOWLOG", "GET", "-1")
        both("slowlog", "SLOWLOG", "GET", "2")
        both("slowlog", "SLOWLOG", "GET", "-2")
        both("counts", "INFO", "commandstats", sort=True)
        both("errors", "INFO", "errorstats")
        both("percentiles", "INFO", "latencystats", sort=True)
        run("CONFIG SET slowlog-entry-max-argc 4 slowlog-entry-max-string-len 5", "SET long-key long-value EX 100", "MGET a b c d e")
        both("slowlog", "SLOWLOG", "GET", "2")
        run("CONFIG SET slowlog-max-len 3", "PING", "PING")
        both("slowlog", "SLOWLOG", "LEN")
        run("CONFIG SET slowlog-max-len 128 slowlog-entry-max-argc 32 slowlog-entry-max-string-len 128", "SLOWLOG RESET")
        run("CONFIG SET masterauth one maxmemory 0", "HELLO 2 AUTH default two SETNAME me", "CONFIG SET requirepass three", "AUTH three",
            "AUTH default three", "CONFIG SET requirepass %s" % "x", "AUTH x")
        log = both("secrets", "SLOWLOG", "GET")
        ctx.check("secrets", not {"one", "two", "three", "x"} & {word for entry in log for word in entry[3]}, f"{log}")
        for c in conns:
            c.command("CONFIG", "SET", "requirepass", "")

        # A wait counts once, when it ends.
        run("CONFIG RESETSTAT", "SLOWLOG RESET", "DEL q")
        for c, other in zip(conns, others):
            other.send(resp("BLPOP", "q", "0"))
            wait_until(lambda: b"blocked_clients:1" in c.command("INFO", "clients")[1][1])
            c.command("RPUSH", "q", "1")
            other.read_reply_raw()
            other.command("BLPOP", "q", "0.01")
        for c in conns:
            info = c.command("INFO", "commandstats")[1][1].decode()
            ctx.check("blocked", "cmdstat_blpop:calls=2," in info, info)
            log = [e[3] for e in plain(c.command("SLOWLOG", "GET")[1]) if e[3][0] == "BLPOP"]
            ctx.check("blocked", log == [["BLPOP", "q", "0.01"], ["BLPOP", "q", "0"]], f"{log}")

        # Without a low threshold, equal commands in a row are timed together. The counts are exact all the same.
        run("CONFIG SET slowlog-log-slower-than 10000", "SET a 1", "CONFIG RESETSTAT")
        run(*["SET a 1"] * 100, *["GET a"] * 50, "LPUSH a 1", *["GET a"] * 50, "SET a", *["SET a 1", "GET a"] * 20)
        info = both("together", "INFO", "commandstats", sort=True)
        ctx.check("together", {line.split(",")[0] for line in info if "cmdstat_get" in line or "cmdstat_set" in line}
                  == {"cmdstat_get:calls=120", "cmdstat_set:calls=120"}, f"{info}")
        both("together", "INFO", "errorstats")
        for c in conns:
            _, (_, both_commands) = c.command("LATENCY", "HISTOGRAM", "get", "nope", "config|resetstat")
            _, get = both_commands[1]
            steps = [v for _, v in get[3][1]]
            ctx.check("histogram", both_commands[0][1] == b"get" and get[1][1] == b"120" and steps[-1] == b"120"
                      and {int(us) for us in steps[::2]} <= {((1032 << i) - 1) // 1000 for i in range(20)}, f"{both_commands}")

        # Which words are secret depends on what stands before them.
        run("CONFIG SET slowlog-log-slower-than 0", "SLOWLOG RESET", "HELLO 2 SETNAME auth AUTH default one", "HELLO 2 SETNAME AUTH2 AUTH default two",
            "HELLO 2 AUTH default one AUTH default two", "MIGRATE 127.0.0.1 1 AUTH 0 10 AUTH one AUTH2 u two KEYS a AUTH")
        both("secrets", "SLOWLOG", "GET", "4")

        # `$` stays as the client wrote it, however the wait ends.
        run("DEL s1 s2", "XREAD BLOCK 10 STREAMS s1 s2 $ $", "XREAD BLOCK 10 STREAMS s1 s2 0 $")
        both("blocked", "SLOWLOG", "GET", "2")
        for c, other in zip(conns, others):
            other.send(resp("XREAD", "BLOCK", "0", "STREAMS", "s1", "s2", "$", "$"))
            wait_until(lambda: b"blocked_clients:1" in c.command("INFO", "clients")[1][1])
            c.command("XADD", "s2", "1-1", "f", "v")
            other.read_reply_raw()
            other.command("XREAD", "STREAMS", "s1", "s2", "0", "0")
            log = [e[3] for e in plain(c.command("SLOWLOG", "GET", "3")[1]) if e[3][0] == "XREAD"]
            ctx.check("blocked", log == [["XREAD", "STREAMS", "s1", "s2", "0", "0"], ["XREAD", "BLOCK", "0", "STREAMS", "s1", "s2", "$", "$"]], f"{log}")

        # A CONFIG RESETSTAT forgets what came before it in the same write.
        run(*["GET s"] * 100, "CONFIG RESETSTAT", "PING")
        for c in conns:
            info = c.command("INFO", "stats")[1][1]
            ctx.check("reset", b"total_commands_processed:2\r" in info, f"{info}")

        # Errors that no command gives, and one that the client doesn't get.
        run("CONFIG RESETSTAT")
        for c, srv, other in zip(conns, servers, others):
            for bad in (b"*1\r\nabc\r\n", b'SET a "b\r\n'):
                with ctx.conn(srv) as broken:
                    broken.send(bad)
                    broken.read_reply_raw()
            number = other.command("CLIENT", "ID")[0][1:].strip().decode()
            other.send(resp("CLIENT", "REPLY", "OFF") + resp("BLPOP", "none", "0"))
            wait_until(lambda: b"blocked_clients:1" in c.command("INFO", "clients")[1][1])
            c.command("CLIENT", "UNBLOCK", number, "ERROR")
            other.send(resp("CLIENT", "REPLY", "ON"))
            ctx.check("refused", other.read_reply_raw()[0] == b"+OK\r\n", "the client got what CLIENT REPLY OFF hides")
        both("refused", "INFO", "errorstats")

        both("percentiles", "CONFIG", "SET", "latency-tracking-info-percentiles", "33.333333333333333 1e-300 50.10 0.0000004 99.9999999")
        both("percentiles", "CONFIG", "GET", "latency-tracking-info-percentiles")
        both("percentiles", "INFO", "latencystats", sort=True)
        for bad in ("maxmemory 1 maxmemory 2", "maxmemory bad maxmemory 1", "maxmemory 1 nosuch 2 maxmemory 2"):
            both("refused", "CONFIG", "SET", *bad.split(" "))

        # A large command behind a small one of the same kind has its own time.
        many = " ".join(f"m{i}" for i in range(200_000))
        run("CONFIG SET latency-monitor-threshold 1 slowlog-log-slower-than 1000", "SLOWLOG RESET")
        for c in conns:
            c.send(resp("BLPOP", "none", "0.1") + resp("SADD", "big", "a") + resp("SADD", "big", *many.split(" ")))
            for _ in range(3):
                c.read_reply_raw()
            log = [e[6] for e in plain(c.command("SLOWLOG", "GET")[1]) if e[3][0] == "SADD"]
            events = [e[0] for e in plain(c.command("LATENCY", "LATEST")[1])]
            ctx.check("large", log == ["200002"] and "fast-command" in events, f"{log} {events}")

        # What the doctor says depends on the events, and no threshold is too high for it.
        # On a busy machine the reset itself can take over 1 ms and count as an event.
        run("CONFIG SET latency-monitor-threshold 9223372036854775807")
        for c in conns:
            c.command("LATENCY", "RESET", "command", "module-acquire-GIL")
        for limits in ("40 slowlog-log-slower-than -1", "40 slowlog-log-slower-than 100000", "9223372036854775807 slowlog-log-slower-than 1000"):
            run("CONFIG SET latency-monitor-threshold " + limits)
            ours, theirs = (c.command("LATENCY", "DOCTOR")[1][1].partition(b"advices")[2] for c in conns)
            ctx.check("doctor", ours == theirs and len(ours) > 100, f"{limits}: pulse {ours} redis {theirs}")
    finally:
        for c in conns + others:
            c.close()


def shown(conn, n):
    """The next `n` lines of MONITOR, without the time and the port of the client."""
    return [re.sub(rb"^\+\d+\.\d{6} \[(\S+) (127\.0\.0\.1:\d+|lua)\]", rb"\1", conn.read_reply_raw()[0]).strip().decode() for _ in range(n)]


@test("monitor", checks=("lines", "blocked", "own", "limits", "end"), timeout=60)
def monitor(ctx):
    """What MONITOR sends, compared with Redis."""
    servers = [ctx.start_target(), ctx.start_redis()]
    monitors = [ctx.conn(srv) for srv in servers]
    conns = [ctx.conn(srv) for srv in servers]
    others = [ctx.conn(srv) for srv in servers]

    def both(check, n, *commands, who=conns):
        """Runs the commands in one write and compares the `n` lines they make."""
        got = []
        for c, m in zip(who, monitors):
            c.send(b"".join(resp(*cmd) for cmd in commands))
            for _ in commands:
                c.read_reply_raw()
            # The last one shows that there was nothing more.
            c.command("ECHO", "last")
            got.append(shown(m, n + 1))
        ctx.check(check, got[0] == got[1] and got[0][-1].endswith('"ECHO" "last"'), f"{commands}: {got}")

    try:
        for m in monitors:
            ctx.check("lines", m.command("MONITOR")[0] == b"+OK\r\n", "MONITOR")
        both("lines", 3, ["SET", "k", b"a \"b\" \\ \r\n\t\a\b\x00\x7f\xff"], ["get", "k"], ["SELECT", "3"])
        both("lines", 2, ["NOPE"], ["GET"], ["CONFIG", "SET", "maxmemory", "0"], ["SLOWLOG", "LEN"], ["GET", "k"], ["HELLO", "2", "AUTH", "default", "pw"])
        both("lines", 4, ["MULTI"], ["SET", "a", "1"], ["GET", "a"], ["EXEC"])
        both("lines", 3, ["MULTI"], ["GET", "a"], ["DISCARD"], ["SELECT", "0"])
        # A command that waits is shown when it begins to wait, and not again.
        for m, c, other in zip(monitors, conns, others):
            other.send(resp("BLPOP", "q", "0"))
            ctx.check("blocked", shown(m, 1) == ['0 "BLPOP" "q" "0"'], "a wait")
            c.command("RPUSH", "q", "1")
            other.read_reply_raw()
            c.command("PING")
            ctx.check("blocked", shown(m, 2) == ['0 "RPUSH" "q" "1"', '0 "PING"'], "after the wait")
        for m in monitors:
            m.send(resp("PING"))
            ctx.check("own", m.read_reply_raw()[0] == b"+PONG\r\n" and shown(m, 1) == ['0 "PING"'], "the reply comes first")
            for command in (["GET", "k"], ["PUBLISH", "c", "1"], ["FLUSHALL"]):
                ctx.check("limits", m.command(*command)[0] == b"-ERR Replica can't interact with the keyspace\r\n", f"{command}")
        for c in conns:
            info = c.command("CLIENT", "LIST")[1][1]
            ctx.check("limits", info.count(b" flags=O ") == 1, f"{info}")
        for m in monitors:
            ctx.check("end", m.command("RESET")[0] == b"+RESET\r\n", "RESET")
            m.command("SET", "x", "1")
            ctx.check("end", m.command("GET", "x")[1][1] == b"1", "no lines after RESET")
    finally:
        for c in monitors + conns + others:
            c.close()


@test("hotkeys", checks=("start", "bytes", "time", "end"), timeout=30)
def hotkeys(ctx):
    """HOTKEYS, compared with Redis but for the times."""
    conns = [ctx.conn(ctx.start_target()), ctx.conn(ctx.start_redis())]

    def both(check, *args):
        ours, theirs = (c.command(*args)[0] for c in conns)
        ctx.check(check, ours == theirs, f"{args}: pulse {ours} redis {theirs}")

    def report(c):
        flat = plain(c.command("HOTKEYS", "GET")[1])[0]
        return dict(zip(flat[::2], flat[1::2]))

    try:
        for args in ("GET", "STOP", "HELP", "START", "START METRICS 3 CPU", "START METRICS 2 CPU CPU", "START METRICS 1 X", "START METRICS 1 CPU COUNT 65",
                     "START METRICS 1 CPU SAMPLE 0", "START METRICS 1 CPU DURATION -1", "START METRICS 1 CPU SLOTS 1 5", "START METRICS 1 CPU X",
                     "START METRICS 2 net CPU COUNT 3", "START", "RESET"):
            both("start", "HOTKEYS", *args.split(" "))
        for c in conns:
            with Conn(*c.sock.getpeername()) as waiting:
                waiting.send(resp("BLPOP", "waited", "0"))
                wait_until(lambda: b"blocked_clients:1" in c.command("INFO", "clients")[1][1])
                c.command("RPUSH", "waited", "1")
                waiting.read_reply_raw()
            for command in ("SET a 1", "GET a", "MSET a 1 b 22 c 333", "MGET a a b", "LPUSH l 1 2 3", "LPUSH a 1", "GET", "PING", "DEL c nokey", "SET big " + "x" * 200):
                c.command(*command.split(" "))
        ours, theirs = (report(c) for c in conns)
        same = ("tracking-active", "sample-ratio", "selected-slots", "net-bytes-all-commands-all-slots", "total-net-bytes", "by-net-bytes")
        ctx.check("bytes", list(ours) == list(theirs) and all(ours[k] == theirs[k] for k in same) and ours["by-net-bytes"][0] == "big", f"pulse {ours} redis {theirs}")
        both("end", "HOTKEYS", "STOP")
        for c in conns:
            c.command("SET", "after", "1")
            got = report(c)
            ctx.check("end", got["tracking-active"] == "0" and "after" not in got["by-net-bytes"], f"{got}")
        both("end", "HOTKEYS", "RESET")
        both("end", "HOTKEYS", "GET")
        for c in conns:
            c.command("HOTKEYS", "START", "METRICS", "1", "CPU", "DURATION", "1")
            c.command("SADD", "slow", *range(20_000))
            c.command("GET", "a")
            got = report(c)
            ctx.check("time", got["by-cpu-time-us"][0] == "slow" and int(got["by-cpu-time-us"][1]) <= int(got["all-commands-all-slots-us"]), f"{got}")
            wait_until(lambda: b"hotkeys-tracking-active:0" in c.command("INFO", "hotkeys")[1][1])
    finally:
        for c in conns:
            c.close()


@test("ways_in", checks=("steps", "socket file"), timeout=60)
def ways_in(ctx):
    """Unix sockets, IPv6, several addresses, and CONFIG SET of port and bind, compared with Redis."""
    def run(binary, home, extra):
        os.mkdir(home)
        path = os.path.join(home, "s")
        with open(path, "w") as f:
            f.write("left over")
        ports = []
        while len(ports) < 3:
            port = free_port()
            if port not in ports:
                ports.append(port)
        got = []

        def tidy(x):
            text = x.decode("latin1") if isinstance(x, bytes) else str(x)
            for i, port in enumerate(ports):
                text = text.replace(str(port), f"P{i}")
            return re.sub(r"id=\d+|\bfd=\d+", "", text.replace(path, "PATH").replace(str(taken), "TAKEN"))

        def ask(*args):
            got.append((tidy(args), tidy(admin.command(*args))))

        def reach():
            r = []
            for port in ports:
                for host, family in (("127.0.0.1", socket.AF_INET), ("127.0.0.2", socket.AF_INET), ("::1", socket.AF_INET6)):
                    with socket.socket(family, socket.SOCK_STREAM) as c:
                        c.settimeout(5)
                        try:
                            c.connect((host, port))
                            c.sendall(b"CLIENT INFO\r\n")
                            text = c.recv(4096).decode()
                            r.append((tidy(port), host, re.search(r" laddr=\S+", tidy(text))[0], " flags=N " in text))
                        except OSError:
                            pass
            got.append(r)
            info = admin.command("INFO", "server")[0]
            text = info.decode() if isinstance(info, bytes) else str(info)
            got.append([tidy(line) for line in text.replace("\\r\\n", "\n").splitlines() if line.startswith(("listener", "tcp_port"))])
            # Redis counts differently when it's built without TLS.
            got[-1] = [line.replace("listener1", "listener2") for line in got[-1]]

        def refused(*args):
            r = subprocess.run([binary, "--port", str(ports[2]), "--bind", "127.0.0.1", "--save", "", *args], capture_output=True, cwd=home, timeout=5)
            got.append((args[-1].replace(home, "HOME"), r.returncode))

        conf = os.path.join(home, "r.conf")
        open(conf, "w").close()
        proc = subprocess.Popen([binary, conf, "--port", str(ports[0]), "--bind", "127.0.0.1", "--unixsocket", path, "--unixsocketperm", "750", "--save", "", *extra],
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=home)
        try:
            wait_until(lambda: raw_answers("127.0.0.1", ports[0]))
            got.append(oct(os.stat(path).st_mode))
            admin = Conn("127.0.0.1", ports[0])
            admin.sock.close()
            admin.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            admin.sock.settimeout(5)
            admin.sock.connect(path)
            info = tidy(admin.command("CLIENT", "INFO")[0])
            got.append([word for word in info.split() if word.startswith(("addr", "laddr", "flags"))])
            # A start that fails leaves the files of others alone.
            refused("--unixsocket", path, "--aclfile", "/nope")
            os.mkdir(os.path.join(home, "dir"))
            refused("--unixsocket", os.path.join(home, "dir"))
            refused("--unixsocketperm", "1777")
            got.append([os.path.exists(os.path.join(home, "dir")), os.path.exists(path)])
            admin.command("CLIENT", "NO-EVICT", "ON")
            admin.command("CLIENT", "TRACKING", "ON")
            got.append([word for word in tidy(admin.command("CLIENT", "INFO")[0]).split() if word.startswith("flags")])
            reach()
            old = socket.create_connection(("127.0.0.1", ports[0]))
            old.settimeout(5)
            # A connection that Redis hasn't accepted yet ends when `bind` changes.
            old.sendall(b"PING\r\n")
            got.append(old.recv(100))
            for args in (("bind", "127.0.0.1 ::1"), ("bind", "127.0.0.1"), ("port", ports[1]), ("port", taken), ("port", ports[2], "timeout", "7", "bind", "1.2.3.4"),
                         ("bind", "::1 127.0.0.1 -1.2.3.4"), ("bind", "nowhere.invalid"), ("bind", "127.0.0.1 127.0.0.1"), ("port", ports[2], "bind", "127.0.0.2"), ("bind", "*"),
                         ("bind", "* -::*"), ("bind", "127.0.0.1"), ("port", 0), ("port", ports[0], "timeout", 9), ("bind", ""), ("bind", "localhost"), ("unixsocket", "x"), ("port", 70000)):
                ask("CONFIG", "SET", *args)
                for name in ("bind", "port", "timeout"):
                    ask("CONFIG", "GET", name)
                reach()
            old.sendall(b"PING\r\n")
            got.append(old.recv(100))
            old.close()
            # Each command of a MULTI stands or falls alone.
            for first, second in ((("port", ports[1], "timeout", 5), ("port", taken)), (("port", taken, "timeout", 6), ("port", ports[2])),
                                  (("port", taken, "timeout", 7), ("port", taken, "timeout", 8)), (("port", taken), ("bind", "127.0.0.1 ::1"))):
                for args in (("MULTI",), ("CONFIG", "SET", *first), ("CONFIG", "SET", *second), ("EXEC",), ("CONFIG", "GET", "port"), ("CONFIG", "GET", "bind"), ("CONFIG", "GET", "timeout")):
                    ask(*args)
                reach()
            ask("CONFIG", "SET", "bind", " ".join(f"127.0.0.{i}" for i in range(1, 18)))
            # Changes don't run out of files, even without a pause between them.
            resource.prlimit(proc.pid, resource.RLIMIT_NOFILE, (64, 64))
            admin.send(b"".join(resp("CONFIG", "SET", "port", str(ports[i % 2])) for i in range(300)))
            got.append([admin.read_reply_raw()[0] for _ in range(300)].count(b"+OK\r\n"))
            crowd = [socket.create_connection(("127.0.0.1", ports[1])) for _ in range(80)]
            time.sleep(0.1)
            ask("CONFIG", "SET", "port", ports[2])
            for c in crowd:
                c.close()
            wait_until(lambda: raw_answers("127.0.0.1", ports[2]))
            reach()
            ask("CONFIG", "SET", "bind", "")
            ask("CONFIG", "REWRITE")
            got.append([line for line in open(conf) if line.startswith("bind")])
            got.append(tidy(admin.command("CLIENT", "KILL", "ADDR", path + ":0")))
            proc.send_signal(signal.SIGTERM)
            proc.wait(10)
            ctx.check("socket file", not os.path.exists(path))
        finally:
            proc.kill()
            proc.wait()
        return got

    with socket.create_server(("127.0.0.1", 0)) as busy:
        taken = busy.getsockname()[1]
        extra = ["--epoll"] if PULSE_BIN and NETWORK == "epoll" else []
        ours = run(PULSE_BIN or REDIS_SERVER, os.path.join(ctx.tmpdir, "ours"), extra)
        theirs = run(REDIS_SERVER, os.path.join(ctx.tmpdir, "theirs"), [])
    wrong = [f"pulse {a} redis {b}" for a, b in zip(ours, theirs) if a != b]
    assert not wrong, "\n".join(wrong)
    ctx.check("steps", len(ours) == len(theirs))


@test("client_limits", checks=("steps",), timeout=60)
def client_limits(ctx):
    """timeout, buffer limits, maxmemory-clients and tcp-keepalive, compared with Redis."""
    def run(srv):
        got = []

        def client(*args):
            s = socket.create_connection((srv.host, srv.port))
            s.settimeout(5)
            if args:
                s.sendall(resp(*args))
                got.append((args[0], s.recv(4096)[:1]))
            return s

        def ended(s, wait=0.2):
            s.settimeout(wait)
            try:
                while s.recv(1 << 20):
                    pass
                return True
            except socket.timeout:
                return False
            except OSError:
                return True

        def count(name):
            info = admin.command("INFO", "stats")[1][1]
            return int(re.search(rb"(?m)^%s:(\d+)" % name, info)[1])

        def config(name, value):
            got.append((name, value, admin.command("CONFIG", "SET", name, value)[0]))

        def wait_closed(s):
            start = time.monotonic()
            while time.monotonic() - start < 6:
                if ended(s, 0.05):
                    return True
                # `timeout` must not close this one.
                admin.command("PING")
            return False

        with ctx.conn(srv) as admin:
            # The controller must stay through the timeout and maxmemory-clients tests.
            admin.command("CLIENT", "NO-EVICT", "ON")
            idle, multi, sub, monitor = client("PING"), client("MULTI"), client("SUBSCRIBE", "x"), client("MONITOR")
            blocked = client()
            blocked.sendall(resp("BLPOP", "none", "0"))
            config("timeout", "1")
            got.append((wait_closed(idle), wait_closed(multi)))
            config("timeout", "0")
            got.append([ended(s) for s in (sub, monitor, blocked)])

            admin.command("SET", "big", b"x" * 3000000)
            before = count(b"client_output_buffer_limit_disconnections")
            config("client-output-buffer-limit", "normal 1000000 0 0")
            s = client()
            s.sendall(resp("GET", "big"))
            got.append(("hard", wait_closed(s)))
            config("client-output-buffer-limit", "normal 0 0 0 pubsub 0 1000000 3")
            for seconds in (0, 4):
                s = client("SUBSCRIBE", "c")
                # Four big messages fill the socket buffers many times over in a few commands, so the
                # short soft limit cannot run out while publishing even on a loaded machine.
                for _ in range(4):
                    admin.command("PUBLISH", "c", b"y" * 3000000)
                time.sleep(seconds)
                # One that reads in time stays; one that waits past the soft limit is gone.
                gone = admin.command("PUBSUB", "NUMSUB", "c")[0]
                got.append(("soft", seconds, gone))
                s.close()
                wait_until(lambda: b":0" in admin.command("PUBSUB", "NUMSUB", "c")[0])
            got.append(count(b"client_output_buffer_limit_disconnections") > before)

            config("client-query-buffer-limit", "1mb")
            for parts in ([resp("SET", "q", b"z" * 3000000)], [resp("MULTI")] + [resp("SET", "q", b"m" * 400000)] * 4, [resp("SET", "q", b"z" * 900000)]):
                s = client()
                try:
                    for part in parts:
                        s.sendall(part)
                except OSError:
                    pass
                got.append(("query", ended(s)))
            got.append(count(b"client_query_buffer_limit_disconnections"))
            config("client-query-buffer-limit", "1gb")

            large, kept, victim = client(), client(), client()
            for s in (large, kept, victim):
                if s is kept:
                    s.sendall(resp("CLIENT", "NO-EVICT", "ON"))
                    s.recv(100)
                s.sendall(b"*3\r\n$3\r\nSET\r\n$1\r\nq\r\n$9000000\r\n" + b"z" * (3000000 if s is not victim else 200000))
            time.sleep(0.3)
            config("maxmemory-clients", "2mb")
            # A no-evict client stays, but still counts, so the small normal one goes too.
            got.append((wait_closed(large), wait_closed(victim), ended(kept), count(b"evicted_clients") > 0))
            config("maxmemory-clients", "0")

            for value in ("300", "60", "0"):
                config("tcp-keepalive", value)
                s = client("PING")
                line = subprocess.run(["ss", "-tnoH", "state", "established", f"( sport = :{srv.port} and dport = :{s.getsockname()[1]} )"], capture_output=True, text=True).stdout
                found = re.search(r"keepalive,(?:(\d+)min)?(?:(\d+)sec)?", line)
                left = int(found[1] or 0) * 60 + int(found[2] or 0) if found else None
                got.append(("keepalive", left and 0 <= int(value) - left < 5))
                s.close()
        return got

    ours, theirs = run(ctx.start_target()), run(ctx.start_redis())
    wrong = [f"pulse {a} redis {b}" for a, b in zip(ours, theirs) if a != b]
    assert not wrong, "\n".join(wrong)
    ctx.check("steps", len(ours) == len(theirs))


@test(
    "large_request_limits",
    checks=("proto_over", "proto_at_limit", "query_over", "query_at_limit", "many_total", "pipeline", "multi_over", "multi_large", "resp3", "guest"),
    timeout=90,
)
def large_request_limits(ctx):
    """Large arguments and query buffers follow proto-max-bulk-len and client-query-buffer-limit."""
    def run(srv):
        got = {}

        def raw(payload, timeout=0.35, ping=False):
            s = socket.create_connection((srv.host, srv.port), timeout=5.0)
            s.settimeout(timeout)
            try:
                s.sendall(payload)
            except OSError:
                pass
            if ping:
                try:
                    s.sendall(resp("PING"))
                except OSError:
                    pass
            data = b""
            closed = False
            deadline = time.monotonic() + 4.0
            while time.monotonic() < deadline:
                try:
                    part = s.recv(65536)
                    if not part:
                        closed = True
                        break
                    data += part
                except socket.timeout:
                    break
                except (ConnectionResetError, OSError):
                    closed = True
                    break
            s.close()
            return data, closed

        def raw_resp3(payload, timeout=0.35):
            s = socket.create_connection((srv.host, srv.port), timeout=5.0)
            s.settimeout(timeout)
            try:
                s.sendall(resp("HELLO", "3"))
                got_hello = False
                deadline = time.monotonic() + 2.0
                while not got_hello and time.monotonic() < deadline:
                    try:
                        hello = s.recv(65536)
                        if not hello:
                            break
                        if b"8.12.2" in hello or b"server" in hello:
                            got_hello = True
                    except socket.timeout:
                        break
                try:
                    s.sendall(payload)
                except OSError:
                    pass
                data = b""
                closed = False
                deadline = time.monotonic() + 4.0
                while time.monotonic() < deadline:
                    try:
                        part = s.recv(65536)
                        if not part:
                            closed = True
                            break
                        data += part
                    except socket.timeout:
                        break
                    except (ConnectionResetError, OSError):
                        closed = True
                        break
                return data, closed
            finally:
                s.close()

        with ctx.conn(srv) as admin:
            admin.command("CONFIG", "SET", "proto-max-bulk-len", "1048576")
            admin.command("CONFIG", "SET", "client-query-buffer-limit", "1048576")
            got["proto_over"] = raw(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1048577\r\n")
            got["query_at_limit"] = raw(resp("SET", "k", b"a" * 1048574) + resp("PING"))
            got["query_over"] = raw(resp("SET", "k", b"a" * 1048575))
            admin.command("CONFIG", "SET", "proto-max-bulk-len", "2097152")
            admin.command("CONFIG", "SET", "client-query-buffer-limit", "2097152")
            got["proto_at_limit"] = raw(resp("SET", "k", b"a" * 1048576) + resp("PING"))
            admin.command("CONFIG", "SET", "proto-max-bulk-len", "1048576")
            admin.command("CONFIG", "SET", "client-query-buffer-limit", "1048576")
            many = [b"k" * 9997 + b"%03d" % i for i in range(120)]
            got["many_total"] = raw(resp("DEL", *many) + resp("PING"))
            pipe = resp("SET", "p1", b"x" * 600000) * 3
            got["pipeline"] = raw(pipe + resp("PING"))
            got["multi_over"] = raw(resp("MULTI") + b"".join(resp("SET", "q", b"m" * 500000) for _ in range(3)))
            got["multi_large"] = raw(resp("MULTI") + resp("SET", "m", b"x" * 900000) + resp("EXEC") + resp("PING"))
            got["resp3"] = (
                raw_resp3(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1048577\r\n"),
                raw_resp3(resp("DEL", *many) + b"*1\r\n$4\r\nPING\r\n"),
            )
            admin.command("CONFIG", "SET", "requirepass", "pw")
            got["guest"] = (
                raw(b"*2\r\n$3\r\nGET\r\n$2000000\r\n"),
                raw(b"*2\r\n$3\r\nGET\r\n$16385\r\n"),
                raw(b"*11\r\n"),
                raw(resp("AUTH", "pw") + resp("SET", "k", b"x" * 900000) + resp("PING")),
                raw(resp("AUTH", "pw") + resp("DEL", *many) + resp("PING")),
            )
        return got

    ours = run(ctx.start_target())
    theirs = run(ctx.start_redis())
    for name in ("proto_over", "proto_at_limit", "query_over", "query_at_limit", "many_total", "pipeline", "multi_over", "multi_large", "resp3", "guest"):
        ctx.check(name, ours[name] == theirs[name], f"pulse {ours[name]!r} redis {theirs[name]!r}")


@test(
    "large_request_buffers",
    checks=("shrink", "evicted", "alive"),
    pulse_only=True,
    timeout=60,
)
def large_request_buffers(ctx):
    """A large request gives its buffer back, and maxmemory-clients counts it while it is held."""
    srv = ctx.start_target()
    with ctx.conn(srv) as admin:
        admin.command("CLIENT", "NO-EVICT", "ON")
        admin.command("CONFIG", "SET", "proto-max-bulk-len", "4mb")
        admin.command("CONFIG", "SET", "client-query-buffer-limit", "8mb")
        c = ctx.conn(srv, timeout=20)
        payload = resp("SET", "big", b"x" * 3_000_000)
        raw, _ = c.command("SET", "big", b"x" * 3_000_000)
        if raw != b"+OK\r\n":
            raise AssertionError(f"SET failed: {raw!r}")
        time.sleep(0.05)
        lines = admin.command("CLIENT", "LIST")[0].split(b"\n")
        line = next((x for x in lines if f"tot-net-in={len(payload)}".encode() in x), b"")
        ctx.check("shrink", b"qbuf=0 qbuf-free=0 " in line, f"{line[:300]!r}")
        c.close()
        admin.command("CONFIG", "SET", "maxmemory-clients", "2mb")
        s = socket.create_connection((srv.host, srv.port), timeout=5.0)
        s.settimeout(0.2)
        header = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$4000000\r\n"
        try:
            s.sendall(header + b"y" * 3_000_000)
        except OSError:
            pass
        closed = False
        deadline = time.monotonic() + 4.0
        while time.monotonic() < deadline:
            try:
                part = s.recv(1)
                if not part:
                    closed = True
                    break
            except socket.timeout:
                continue
            except (ConnectionResetError, OSError):
                closed = True
                break
        s.close()
        stats = admin.command("INFO", "stats")[1][1]
        evicted = int(re.search(rb"(?m)^evicted_clients:(\d+)", stats)[1])
        ctx.check("evicted", closed and evicted > 0, f"closed={closed} evicted={evicted}")
        ctx.check("alive", admin.command("PING")[0] == b"+PONG\r\n")


@test(
    "large_request_capture",
    checks=("disconnect", "limit_change", "multi", "script", "maxmemory", "alive"),
    pulse_only=True,
    timeout=90,
)
def large_request_capture(ctx):
    """Large SET capture: disconnect, changing limits, MULTI, scripts and maxmemory."""
    srv = ctx.start_target()
    size = 2 * 1024 * 1024
    value = bytes(range(256)) * (size // 256)
    with ctx.conn(srv, timeout=20) as admin:
        # A client that goes away halfway leaves no key and no buffer behind.
        s = socket.create_connection((srv.host, srv.port), timeout=5.0)
        s.sendall(b"*3\r\n$3\r\nSET\r\n$1\r\nd\r\n$4194304\r\n" + b"x" * (512 * 1024))
        s.close()
        time.sleep(0.1)
        expect_raw(admin, ("EXISTS", "d"), b":0\r\n")
        ctx.check("disconnect", True)

        # Lowering client-query-buffer-limit while the value arrives closes that client silently.
        s = socket.create_connection((srv.host, srv.port), timeout=5.0)
        s.settimeout(0.2)
        s.sendall(b"*3\r\n$3\r\nSET\r\n$1\r\nq\r\n$4194304\r\n" + b"y" * (512 * 1024))
        expect_raw(admin, ("CONFIG", "SET", "client-query-buffer-limit", "1mb"), b"+OK\r\n")
        closed = False
        try:
            for _ in range(64):
                s.sendall(b"y" * 65536)
                time.sleep(0.002)
        except OSError:
            closed = True
        if not closed:
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline:
                try:
                    if not s.recv(1):
                        closed = True
                        break
                except socket.timeout:
                    continue
                except OSError:
                    closed = True
                    break
        s.close()
        expect_raw(admin, ("CONFIG", "SET", "client-query-buffer-limit", "1gb"), b"+OK\r\n")
        ctx.check("limit_change", closed and admin.command("EXISTS", "q")[0] == b":0\r\n", f"closed={closed}")

        expect_raw(admin, ("SET", "big", value), b"+OK\r\n")
        expect_raw(admin, ("MULTI",), b"+OK\r\n")
        expect_raw(admin, ("GET", "big"), b"+QUEUED\r\n")
        raw, _ = admin.command("EXEC")
        ctx.check("multi", raw == b"*1\r\n" + reply_bulk(value), f"len={len(raw)}")
        raw, _ = admin.command("EVAL", "return redis.call('GET', KEYS[1])", "1", "big")
        ctx.check("script", raw == reply_bulk(value), f"len={len(raw)}")

        expect_raw(admin, ("CONFIG", "SET", "maxmemory-policy", "noeviction"), b"+OK\r\n")
        expect_raw(admin, ("CONFIG", "SET", "maxmemory", "1mb"), b"+OK\r\n")
        raw, _ = admin.command("SET", "over", value)
        ctx.check("maxmemory", raw.startswith(b"-OOM"), repr(raw[:120]))
        expect_raw(admin, ("CONFIG", "SET", "maxmemory", "0"), b"+OK\r\n")
        expect_raw(admin, ("SET", "over", value), b"+OK\r\n")
        ctx.check("alive", admin.command("PING")[0] == b"+PONG\r\n")


@test(
    "large_get_while_changed",
    checks=("set", "append", "delete", "flushall", "pipeline", "alive"),
    pulse_only=True,
    timeout=90,
)
def large_get_while_changed(ctx):
    """A large GET sends the value it started with while the key changes or goes away."""
    srv = ctx.start_target()
    size = 4 * 1024 * 1024
    value = bytes(range(256)) * (size // 256)
    with ctx.conn(srv, timeout=20) as admin:
        def start_slow():
            s = socket.create_connection((srv.host, srv.port), timeout=10.0)
            s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)
            s.settimeout(20.0)
            s.sendall(resp("GET", "big"))
            line = b""
            while not line.endswith(b"\r\n"):
                line += s.recv(1)
            n = int(line[1:-2])
            return s, n

        def finish(s, n):
            got = b""
            while len(got) < n:
                chunk = s.recv(min(1 << 20, n - len(got)))
                if not chunk:
                    raise AssertionError("connection closed mid reply")
                got += chunk
            if s.recv(2) != b"\r\n":
                raise AssertionError("missing reply CRLF")
            s.close()
            return got

        def changed(name, action, check):
            expect_raw(admin, ("SET", "big", value), b"+OK\r\n")
            s, n = start_slow()
            if n != size:
                raise AssertionError(f"header length {n}")
            head = b""
            while len(head) < 65536:
                head += s.recv(65536 - len(head))
            action()
            got = head + finish(s, n - len(head))
            ctx.check(name, got == value and check(), f"got len {len(got)}")

        def set_new():
            expect_raw(admin, ("SET", "big", b"new"), b"+OK\r\n")
        changed("set", set_new, lambda: admin.command("GET", "big")[0] == b"$3\r\nnew\r\n")

        def append_it():
            expect_raw(admin, ("APPEND", "big", b"TAIL"), b":%d\r\n" % (size + 4))
        changed("append", append_it, lambda: admin.command("STRLEN", "big")[0] == b":%d\r\n" % (size + 4))

        def delete_it():
            expect_raw(admin, ("DEL", "big"), b":1\r\n")
        changed("delete", delete_it, lambda: admin.command("EXISTS", "big")[0] == b":0\r\n")

        def flush_it():
            expect_raw(admin, ("FLUSHALL",), b"+OK\r\n")
        changed("flushall", flush_it, lambda: admin.command("DBSIZE")[0] == b":0\r\n")

        # Replies after a streamed GET keep their order.
        v2 = b"z" * size
        expect_raw(admin, ("SET", "p", v2), b"+OK\r\n")
        with ctx.conn(srv, timeout=20) as c:
            c.send(resp("GET", "p") + resp("PING"))
            raw1, _ = c.read_reply_raw()
            raw2, _ = c.read_reply_raw()
            ctx.check("pipeline", raw1 == reply_bulk(v2) and raw2 == b"+PONG\r\n", f"lens {len(raw1)} {raw2!r}")
        ctx.check("alive", admin.command("PING")[0] == b"+PONG\r\n")



@test(
    "large_get_mutations",
    checks=("swapdb_both", "swapdb_empty", "flushdb_async", "flushall_async", "move", "rename",
            "copy_replace", "restore_replace", "packed_list", "packed_set", "unlink", "eviction", "debug_reload"),
    pulse_only=True,
    timeout=120,
)
def large_get_mutations(ctx):
    """A streamed GET keeps sending its value through every way a key or database can change."""
    size = 2 * 1024 * 1024
    a = bytes(range(256)) * (size // 256)
    b = bytes(reversed(range(256))) * (size // 256)
    srv = ctx.start_pulse(extra_args=["--enable-debug-command", "yes"])
    with ctx.conn(srv, timeout=20) as admin:
        def start():
            s = socket.create_connection((srv.host, srv.port), timeout=10.0)
            s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)
            s.settimeout(20.0)
            s.sendall(resp("GET", "big"))
            line = b""
            while not line.endswith(b"\r\n"):
                line += s.recv(1)
            if int(line[1:-2]) != size:
                raise AssertionError(f"header {line!r}")
            head = b""
            while len(head) < 65536:
                head += s.recv(65536 - len(head))
            return s, head

        def finish(s, head):
            got = head
            while len(got) < size:
                chunk = s.recv(min(1 << 20, size - len(got)))
                if not chunk:
                    raise AssertionError(f"closed at {len(got)}")
                got += chunk
            if s.recv(2) != b"\r\n":
                raise AssertionError("missing CRLF")
            s.close()
            return got

        def fresh():
            admin.command("FLUSHALL")
            expect_raw(admin, ("SET", "big", a), b"+OK\r\n")

        def check(name, action, after=None):
            fresh()
            s, head = start()
            action()
            got = finish(s, head)
            ctx.check(name, got == a and (after is None or after()), f"got {len(got)} mismatch")

        check("swapdb_empty", lambda: expect_raw(admin, ("SWAPDB", "0", "1"), b"+OK\r\n"))

        fresh()
        admin.command("SELECT", 1)
        expect_raw(admin, ("SET", "big", b), b"+OK\r\n")
        admin.command("SELECT", 0)
        s, head = start()
        expect_raw(admin, ("SWAPDB", "0", "1"), b"+OK\r\n")
        got = finish(s, head)
        ctx.check("swapdb_both", got == a and admin.command("GET", "big")[1][1] == b, f"got {len(got)}")

        check("flushdb_async", lambda: expect_raw(admin, ("FLUSHDB", "ASYNC"), b"+OK\r\n"))
        check("flushall_async", lambda: expect_raw(admin, ("FLUSHALL", "ASYNC"), b"+OK\r\n"))
        check("move", lambda: expect_raw(admin, ("MOVE", "big", "1"), b":1\r\n"))
        check("rename", lambda: expect_raw(admin, ("RENAME", "big", "renamed"), b"+OK\r\n"),
              lambda: admin.command("GET", "renamed")[1][1] == a)

        def copy_replace():
            admin.command("SET", "other", "replacement")
            expect_raw(admin, ("COPY", "other", "big", "REPLACE"), b":1\r\n")
        check("copy_replace", copy_replace, lambda: admin.command("GET", "big")[1][1] == b"replacement")

        def restore_replace():
            admin.command("SET", "other", "replacement")
            payload = admin.command("DUMP", "other")[1][1]
            expect_raw(admin, ("RESTORE", "big", "0", payload, "REPLACE"), b"+OK\r\n")
        check("restore_replace", restore_replace, lambda: admin.command("GET", "big")[1][1] == b"replacement")

        def packed_list():
            expect_raw(admin, ("RPUSH", "smalllist", "a", "b"), b":2\r\n")
            expect_raw(admin, ("COPY", "smalllist", "big", "REPLACE"), b":1\r\n")
        check("packed_list", packed_list, lambda: admin.command("TYPE", "big")[1][1] == b"list")

        def packed_set():
            expect_raw(admin, ("SADD", "smallset", "1", "2"), b":2\r\n")
            expect_raw(admin, ("COPY", "smallset", "big", "REPLACE"), b":1\r\n")
        check("packed_set", packed_set, lambda: admin.command("TYPE", "big")[1][1] == b"set")

        check("unlink", lambda: expect_raw(admin, ("UNLINK", "big"), b":1\r\n"),
              lambda: admin.command("EXISTS", "big")[0] == b":0\r\n")

        def evict():
            expect_raw(admin, ("CONFIG", "SET", "maxmemory-policy", "allkeys-lru"), b"+OK\r\n")
            expect_raw(admin, ("CONFIG", "SET", "maxmemory", "1mb"), b"+OK\r\n")
            ctx.check("eviction", wait_until(lambda: admin.command("DBSIZE")[0] == b":0\r\n", 5.0))
            expect_raw(admin, ("CONFIG", "SET", "maxmemory", "0"), b"+OK\r\n")
            expect_raw(admin, ("CONFIG", "SET", "maxmemory-policy", "noeviction"), b"+OK\r\n")
        check("eviction", evict)

        admin.command("CONFIG", "SET", "maxmemory", "0")
        admin.command("CONFIG", "SET", "maxmemory-policy", "noeviction")
        admin.command("FLUSHALL")
        expect_raw(admin, ("SET", "big", a), b"+OK\r\n")
        expect_raw(admin, ("SAVE",), b"+OK\r\n")
        expect_raw(admin, ("SET", "big", b), b"+OK\r\n")
        s, head = start()
        expect_raw(admin, ("DEBUG", "RELOAD", "NOSAVE"), b"+OK\r\n")
        got = finish(s, head)
        ctx.check("debug_reload", got == b and admin.command("GET", "big")[1][1] == a, f"got {len(got)}")


@test("large_get_half_closed", checks=("complete",), pulse_only=True, timeout=60)
def large_get_half_closed(ctx):
    """A half-closed client gets every queued reply, including a streamed GET."""
    srv = ctx.start_target()
    small = b"S" * 4096
    big = b"B" * (2 * 1024 * 1024)
    with ctx.conn(srv) as admin:
        expect_raw(admin, ("SET", "s", small), b"+OK\r\n")
        expect_raw(admin, ("SET", "big", big), b"+OK\r\n")
    expected = reply_bulk(small) * 2000 + reply_bulk(big) + b"+PONG\r\n"
    s = socket.create_connection((srv.host, srv.port), timeout=10.0)
    s.settimeout(10.0)
    s.sendall(b"".join(resp("GET", "s") for _ in range(2000)) + resp("GET", "big") + resp("PING"))
    s.shutdown(socket.SHUT_WR)
    got = b""
    while True:
        part = s.recv(1 << 20)
        if not part:
            break
        got += part
    s.close()
    ctx.check("complete", got == expected, f"got {len(got)} want {len(expected)}")


@test("large_get_hits_once", checks=("multi",), timeout=60)
def large_get_hits_once(ctx):
    """A large GET that does not stream still counts one keyspace hit."""
    value = b"h" * (2 * 1024 * 1024)
    servers = [ctx.start_target(), ctx.start_redis()]
    conns = [ctx.conn(srv) for srv in servers]
    got = []
    for c in conns:
        expect_raw(c, ("SET", "big", value), b"+OK\r\n")
        expect_raw(c, ("CONFIG", "RESETSTAT"), b"+OK\r\n")
        expect_raw(c, ("MULTI",), b"+OK\r\n")
        expect_raw(c, ("GET", "big"), b"+QUEUED\r\n")
        raw, _ = c.command("EXEC")
        if len(raw) < len(value):
            raise AssertionError("EXEC reply too short")
        info = c.command("INFO", "stats")[1][1]
        got.append(int(re.search(rb"keyspace_hits:(\d+)", info)[1]))
    for c in conns:
        c.close()
    ctx.check("multi", got[0] == got[1] == 1, repr(got))


@test("large_get_output_limit", checks=("at_limit", "above_limit"), timeout=60)
def large_get_output_limit(ctx):
    """Streamed GET output limits cut before any byte, including at the exact size."""
    size = 1 * 1024 * 1024
    value = b"o" * size
    expected = reply_bulk(value)
    servers = [ctx.start_target(), ctx.start_redis()]
    conns = [ctx.conn(srv) for srv in servers]

    def cuts(c):
        info = c.command("INFO", "stats")[1][1]
        return int(re.search(rb"client_output_buffer_limit_disconnections:(\d+)", info)[1])

    got = {}
    for name, limit in (("at_limit", size), ("above_limit", size + 1)):
        row = []
        for srv, c in zip(servers, conns):
            expect_raw(c, ("FLUSHALL",), b"+OK\r\n")
            expect_raw(c, ("SET", "big", value), b"+OK\r\n")
            expect_raw(c, ("CONFIG", "RESETSTAT"), b"+OK\r\n")
            expect_raw(c, ("CONFIG", "SET", "client-output-buffer-limit", f"normal {limit} 0 0"), b"+OK\r\n")
            s = socket.create_connection((srv.host, srv.port), timeout=5.0)
            s.settimeout(0.5)
            s.sendall(resp("GET", "big"))
            data = b""
            closed = False
            while True:
                try:
                    part = s.recv(65536)
                except socket.timeout:
                    break
                except OSError:
                    closed = True
                    break
                if not part:
                    closed = True
                    break
                data += part
            s.close()
            row.append((data == expected, data == b"", closed, cuts(c)))
            expect_raw(c, ("CONFIG", "SET", "client-output-buffer-limit", "normal 0 0 0"), b"+OK\r\n")
        got[name] = row
    for c in conns:
        c.close()
    ctx.check("at_limit", got["at_limit"] == [(False, True, True, 1), (False, True, True, 1)], repr(got))
    ctx.check("above_limit", got["above_limit"] == [(True, False, False, 0), (True, False, False, 0)], repr(got))


@test("blocked_query_limit_count", checks=("count",), timeout=60)
def blocked_query_limit_count(ctx):
    """Cutting a blocked client for its query buffer is counted."""
    servers = [ctx.start_target(), ctx.start_redis()]
    admins = [ctx.conn(srv) for srv in servers]
    got = []
    payload = resp("SET", "k", b"y" * 1_000_000)
    for srv, admin in zip(servers, admins):
        expect_raw(admin, ("CONFIG", "SET", "client-query-buffer-limit", "1048576"), b"+OK\r\n")
        expect_raw(admin, ("CONFIG", "RESETSTAT"), b"+OK\r\n")
        s = socket.create_connection((srv.host, srv.port), timeout=5.0)
        s.settimeout(2.0)
        s.sendall(resp("BLPOP", "nothing", "0"))
        closed = False
        try:
            for _ in range(4):
                s.sendall(payload)
        except OSError:
            closed = True
        try:
            while s.recv(65536):
                pass
            closed = True
        except socket.timeout:
            pass
        except OSError:
            closed = True
        s.close()
        info = admin.command("INFO", "stats")[1][1]
        cuts = int(re.search(rb"client_query_buffer_limit_disconnections:(\d+)", info)[1])
        got.append((closed, cuts))
    for admin in admins:
        admin.close()
    ctx.check("count", got == [(True, 1), (True, 1)], repr(got))


@test("large_set_full_disk_everysec", checks=("set", "exists", "later", "status"), pulse_only=True, timeout=60)
def large_set_full_disk_everysec(ctx):
    """A full disk under everysec does not reject a captured SET it applied."""
    d = os.path.join(ctx.tmpdir, "large-disk-everysec")
    os.mkdir(d)
    aof = os.path.join(d, "a.aof")
    port = free_port()
    script = "trap '' XFSZ; ulimit -f 1; exec \"$0\" --host 127.0.0.1 --port \"$1\" --dir \"$2\" --save '' --aof \"$3\" --appendfsync everysec"
    if NETWORK == "epoll":
        script += " --epoll"
    proc = subprocess.Popen(["/bin/sh", "-c", script, PULSE_BIN, str(port), d, aof],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=d)
    try:
        wait_until(lambda: ping_ok("127.0.0.1", port), 10.0)
        with Conn("127.0.0.1", port, timeout=30.0) as c:
            expect_raw(c, ("SET", "small", "ok"), b"+OK\r\n")
            big = b"E" * (8 * 1024 * 1024)
            raw, _ = c.command("SET", "big", big)
            ctx.check("set", raw == b"+OK\r\n", repr(raw[:120]))
            ctx.check("exists", c.command("EXISTS", "big")[0] == b":1\r\n")
            raw, _ = c.command("PING")
            ctx.check("later", raw == b"-MISCONF Errors writing to the AOF file: No space left on device\r\n", repr(raw[:160]))
            info = c.command("INFO", "persistence")[0]
            ctx.check("status", b"aof_last_write_status:err\r\n" in info, info[:200].decode(errors="replace"))
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5.0)


@test("large_request_log_restart", checks=("value",), pulse_only=True, timeout=60)
def large_request_log_restart(ctx):
    """A large SET and GET survive the append-only file and a restart."""
    path = os.path.join(ctx.tmpdir, "large.aof")
    size = 2 * 1024 * 1024
    value = bytes(range(256)) * (size // 256)
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv, timeout=20) as c:
        expect_raw(c, ("SET", "big", value), b"+OK\r\n")
    srv.signal_and_wait(signal.SIGINT, 3.0)
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv, timeout=20) as c:
        raw, _ = c.command("GET", "big")
        ctx.check("value", raw == reply_bulk(value), f"len={len(raw)}")


@test(
    "large_request_log_markers",
    checks=("multi_markers", "script_markers", "multi", "script", "always"),
    pulse_only=True,
    timeout=60,
)
def large_request_log_markers(ctx):
    """Large SETs in MULTI and scripts are logged with their markers and replay."""
    path = os.path.join(ctx.tmpdir, "large-markers.aof")
    size = 2 * 1024 * 1024
    value = bytes(range(256)) * (size // 256)
    srv = ctx.start_pulse(aof=path, extra_args=["--appendfsync", "always"])
    with ctx.conn(srv, timeout=20) as c:
        expect_raw(c, ("MULTI",), b"+OK\r\n")
        c.send(resp("SET", "txbig", value) + resp("SET", "tx2", "v2"))
        got = [c.read_reply_raw()[0] for _ in range(2)]
        ctx.check("multi", got == [b"+QUEUED\r\n", b"+QUEUED\r\n"], repr(got))
        raw, _ = c.command("EXEC")
        ctx.check("multi", raw == b"*2\r\n+OK\r\n+OK\r\n", repr(raw[:80]))
        script = "redis.call('SET', KEYS[1], ARGV[1]); redis.call('SET', KEYS[2], 'sc2'); return 'done'"
        raw, _ = c.command("EVAL", script, "2", "scbig", "sc2", value)
        ctx.check("script", raw == b"$4\r\ndone\r\n", repr(raw[:80]))
        ctx.check("always", persistence_info(c)["aof_last_write_status"] == "ok")
    srv.signal_and_wait(signal.SIGINT, 3.0)
    with open(path, "rb") as f:
        log = f.read()
    ctx.check("multi_markers", log.count(b"*1\r\n$5\r\nMULTI\r\n") >= 2 and log.count(b"*1\r\n$4\r\nEXEC\r\n") >= 2, repr(log[:80]))
    ctx.check("script_markers", log.count(b"MULTI") == log.count(b"EXEC"), "markers differ")
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv, timeout=20) as c:
        for key in ("txbig", "scbig"):
            raw, _ = c.command("GET", key)
            ctx.check("multi", raw == reply_bulk(value), f"{key}: len={len(raw)}")
        expect_raw(c, ("GET", "tx2"), reply_bulk(b"v2"))
        expect_raw(c, ("GET", "sc2"), reply_bulk(b"sc2"))


@test(
    "large_request_persistence",
    checks=("snapshot_set", "snapshot_restore", "backup_set", "backup_restore"),
    pulse_only=True,
    timeout=90,
)
def large_request_persistence(ctx):
    """BGSAVE and BACKUP started while a large SET arrives keep the right values."""
    size = 2 * 1024 * 1024
    value = bytes(range(256)) * (size // 256)
    header = b"*3\r\n$3\r\nSET\r\n$3\r\nnew\r\n$%d\r\n" % size
    d = os.path.join(ctx.tmpdir, "large-snap")
    os.mkdir(d)
    srv = ctx.start_pulse(extra_args=in_dir(d, "--save", ""))
    with ctx.conn(srv, timeout=20) as admin:
        expect_raw(admin, ("SET", "old", value), b"+OK\r\n")
        s = socket.create_connection((srv.host, srv.port), timeout=10.0)
        s.settimeout(20.0)
        s.sendall(header + value[: size // 2])
        expect_raw(admin, ("BGSAVE",), b"+Background saving started\r\n")
        ctx.check("snapshot_set", wait_until(lambda: persistence_info(admin)["rdb_bgsave_in_progress"] == "0", 10.0))
        s.sendall(value[size // 2 :] + b"\r\n")
        reply = b""
        while not reply.endswith(b"\r\n"):
            reply += s.recv(1)
        s.close()
        ctx.check("snapshot_set", reply == b"+OK\r\n", repr(reply))
    srv.signal_and_wait(signal.SIGTERM, 3.0)
    with ctx.conn(ctx.start_pulse(extra_args=in_dir(d, "--save", ""))) as c:
        old_raw, _ = c.command("GET", "old")
        new_raw, _ = c.command("GET", "new")
        ctx.check("snapshot_restore", old_raw == reply_bulk(value) and new_raw == b"$-1\r\n", f"old={len(old_raw)} new={new_raw!r}")
    d2 = os.path.join(ctx.tmpdir, "large-backup")
    os.mkdir(d2)
    srv = ctx.start_pulse(extra_args=in_dir(d2, "--save", ""))
    with ctx.conn(srv, timeout=20) as admin:
        expect_raw(admin, ("SET", "old", value), b"+OK\r\n")
        s = socket.create_connection((srv.host, srv.port), timeout=10.0)
        s.settimeout(20.0)
        s.sendall(header + value[: size // 2])
        expect_raw(admin, ("BACKUP", "START"), b"+OK\r\n")
        ctx.check("backup_set", wait_until(lambda: b"incrementing" in admin.command("BACKUP", "STATUS")[0], 10.0))
        s.sendall(value[size // 2 :] + b"\r\n")
        reply = b""
        while not reply.endswith(b"\r\n"):
            reply += s.recv(1)
        s.close()
        ctx.check("backup_set", reply == b"+OK\r\n", repr(reply))
        expect_raw(admin, ("BACKUP", "SEAL"), b"+OK\r\n")
        raw, parsed = admin.command("BACKUP", "LIST")
        files = [p[1].decode() if isinstance(p, tuple) else p.decode() for p in (parsed[1] or [])]
        ctx.check("backup_set", len(files) == 3 and all(os.path.isfile(p) for p in files), repr(files))
        combined = os.path.join(ctx.tmpdir, "large-backup.aof")
        with open(combined, "wb") as out:
            for path in files[:2]:
                with open(path, "rb") as f:
                    out.write(f.read())
    d3 = os.path.join(ctx.tmpdir, "large-backup-load")
    os.mkdir(d3)
    with ctx.conn(ctx.start_pulse(aof=combined, extra_args=in_dir(d3, "--save", ""))) as c:
        old_raw, _ = c.command("GET", "old")
        new_raw, _ = c.command("GET", "new")
        ctx.check("backup_restore", old_raw == reply_bulk(value) and new_raw == reply_bulk(value), f"old={len(old_raw)} new={len(new_raw)}")


@test(
    "large_request_disk_full",
    checks=("small", "no_ok", "exited"),
    pulse_only=True,
    timeout=60,
)
def large_request_disk_full(ctx):
    """A full disk during a 200 MiB SET never confirms a write missing from the log."""
    d = os.path.join(ctx.tmpdir, "large-disk-full")
    os.mkdir(d)
    aof = os.path.join(d, "a.aof")
    port = free_port()
    script = "trap '' XFSZ; ulimit -f 1; exec \"$0\" --host 127.0.0.1 --port \"$1\" --dir \"$2\" --save '' --aof \"$3\" --appendfsync always"
    if NETWORK == "epoll":
        script += " --epoll"
    proc = subprocess.Popen(["/bin/sh", "-c", script, PULSE_BIN, str(port), d, aof],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=d)
    try:
        wait_until(lambda: ping_ok("127.0.0.1", port), 10.0)
        with Conn("127.0.0.1", port, timeout=30.0) as c:
            expect_raw(c, ("SET", "small", "ok"), b"+OK\r\n")
            ctx.check("small", True)
            size = 200 * 1024 * 1024
            c.send(b"*3\r\n$3\r\nSET\r\n$3\r\nbig\r\n$%d\r\n" % size)
            block = b"Q" * (1 << 20)
            sent = 0
            try:
                while sent < size:
                    n = min(len(block), size - sent)
                    c.send(block[:n])
                    sent += n
                c.send(b"\r\n")
            except (OSError, ConnClosed):
                pass
            reply = b""
            c.settimeout(5.0)
            try:
                reply, _ = c.read_reply_raw()
            except (OSError, ConnClosed, TimeoutError):
                pass
            ctx.check("no_ok", not reply.startswith(b"+OK"), repr(reply[:120]))
        wait_until(lambda: proc.poll() is not None, 5.0)
        ctx.check("exited", proc.poll() is not None and proc.returncode != 0, f"rc={proc.poll()}")
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5.0)


@test(
    "large_request_many_clients",
    checks=("alive", "bounded"),
    pulse_only=True,
    timeout=60,
)
def large_request_many_clients(ctx):
    """Many clients announcing or sending large values stay within the configured bounds."""
    d = os.path.join(ctx.tmpdir, "large-many")
    os.mkdir(d)
    srv = ctx.start_pulse(extra_args=in_dir(d, "--save", ""))
    with ctx.conn(srv) as admin:
        expect_raw(admin, ("CONFIG", "SET", "maxmemory", "64mb"), b"+OK\r\n")
        expect_raw(admin, ("CONFIG", "SET", "maxmemory-policy", "allkeys-lru"), b"+OK\r\n")
        expect_raw(admin, ("CONFIG", "SET", "maxmemory-clients", "16mb"), b"+OK\r\n")
        def rss():
            with open(f"/proc/{srv.proc.pid}/status") as f:
                return int(re.search(r"^VmRSS:\s+(\d+)", f.read(), re.M)[1]) / 1024.0
        before = rss()
        clients = []
        try:
            for i in range(10):
                c = socket.create_connection((srv.host, srv.port), timeout=5.0)
                c.settimeout(5.0)
                c.sendall(b"*3\r\n$3\r\nSET\r\n$%d\r\nk%d\r\n$%d\r\n" % (len(f"k{i}"), i, 64 * 1024 * 1024))
                clients.append(c)
            time.sleep(0.25)
            ctx.check("bounded", rss() - before < 128.0 and rss() < before + 128.0, f"rss {before:.1f} -> {rss():.1f}")
            for c in clients:
                try:
                    c.sendall(b"z" * 65536)
                except OSError:
                    pass
            time.sleep(0.25)
            ctx.check("alive", admin.command("PING")[0] == b"+PONG\r\n", "server not alive")
            ctx.check("bounded", rss() - before < 160.0, f"rss {before:.1f} -> {rss():.1f}")
        finally:
            for c in clients:
                try:
                    c.close()
                except OSError:
                    pass


@test("files_of_commands", checks=("steps",) + tuple(f"step {i}" for i in range(25)), timeout=60)
def files_of_commands(ctx):
    """ACL SAVE, ACL LOAD and CONFIG REWRITE, compared with Redis."""
    def run(binary, home):
        os.mkdir(home)
        acl, conf = os.path.join(home, "u.acl"), os.path.join(home, "r.conf")
        port, got = free_port(), []

        def write(path, text):
            with open(path, "w") as f:
                f.write(text)

        def load(text):
            write(acl, text)
            got.append(admin.command("ACL", "LOAD"))

        def whoami(c):
            try:
                return c.command("ACL", "WHOAMI")
            except (OSError, ConnClosed):
                return "gone"

        write(acl, "user default on nopass ~* &* +@all\n\nuser bob on >pw ~a* +@connection +acl\nuser al on >pw +@all &*\n")
        write(conf, f"# mine\nport {port}\nbind 127.0.0.1\naclfile u.acl\ntimeout 5\ntimeout 6\nsave 1 2\n")
        proc = subprocess.Popen([binary, "r.conf"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=home)
        try:
            wait_until(lambda: raw_answers("127.0.0.1", port))
            admin, bob, al, plain_one = (Conn("127.0.0.1", port) for _ in range(4))
            bob.command("AUTH", "bob", "pw")
            al.command("AUTH", "al", "pw")
            al.command("SUBSCRIBE", "x")
            got.append(admin.command("ACL", "SAVE"))
            got.append(open(acl).read())
            load("user default on nopass ~* &* +@all\nuser bob on >new +@connection +acl\nuser al on >pw +@all &x\n")
            got.append([whoami(bob), al.command("PING")[0]])
            load("user default on nopass ~* &* +@all\nuser bob on\nuser bob off\nfoo\n")
            load("user x on\nuser y (~a +get)\n")
            got.append([whoami(bob), whoami(plain_one), whoami(admin), admin.command("ACL", "LIST")])
            admin.command("ACL", "SETUSER", "z", "on", ">p")
            for args in (("MULTI",), ("ACL", "SAVE"), ("CONFIG", "SET", "maxmemory", "3mb", "requirepass", "a b", "timeout", "9"), ("CONFIG", "REWRITE"), ("PING",), ("EXEC",)):
                got.append(admin.command(*args))
            got.append(open(acl).read())
            lines = open(conf).read().replace(str(port), "PORT").replace(home, "HOME").split("\n")
            got.append(lines[:7])
            # Redis also writes down some defaults.
            got.append(sorted(line for line in lines[7:] if line and line.split()[0] not in ("save", "latency-tracking-info-percentiles")))
            got.append(admin.command("ACL", "SETUSER", "z", '(~a"b +get)', "(~'c' +get)"))
            # The replies of commands that fail later stand where they should, or nowhere.
            write(acl, "foo\n")
            for lines in ("ECHO hello|MULTI|CLIENT REPLY OFF|ACL LOAD|EXEC", "CLIENT REPLY OFF|MULTI|CLIENT REPLY ON|ACL LOAD|ECHO abcdefgh|ACL LOAD|EXEC|PING",
                          "ECHO hello|CLIENT REPLY SKIP|ACL LOAD|PING", "MULTI|ACL LOAD|PING|ACL LOAD|EXEC", "CLIENT REPLY OFF|ACL LOAD|CLIENT REPLY ON|ACL LOAD"):
                with socket.create_connection(("127.0.0.1", port)) as s:
                    s.settimeout(5)
                    s.sendall(lines.replace("|", "\r\n").encode() + b"\r\n")
                    s.shutdown(socket.SHUT_WR)
                    said = b""
                    while chunk := s.recv(4096):
                        said += chunk
                    got.append(said)
            os.remove(acl)
            got.append(admin.command("ACL", "LOAD"))
            os.chmod(home, 0o500)
            got.append([admin.command("ACL", "SAVE"), admin.command("CONFIG", "REWRITE"), admin.command("PING")])
            got.append(sorted(os.listdir(home)))
        finally:
            os.chmod(home, 0o700)
            proc.kill()
            proc.wait()
        return got

    ours = run(PULSE_BIN or REDIS_SERVER, os.path.join(ctx.tmpdir, "ours"))
    theirs = run(REDIS_SERVER, os.path.join(ctx.tmpdir, "theirs"))
    for i, (a, b) in enumerate(zip(ours, theirs)):
        ctx.check(f"step {i}", a == b or os.geteuid() == 0 and i > 22, f"{a!r} instead of {b!r}")
    ctx.check("steps", len(ours) == len(theirs))


@test("quoted_inline", checks=("replies",))
def quoted_inline(ctx):
    """Requests without a RESP header can have quotes."""
    srv = ctx.start_target()
    s = socket.create_connection((srv.host, srv.port))
    s.settimeout(5)
    s.sendall(b"SET 'a key' \"x\\x41\\n\"\r\nGET \"a key\"\nDEL 'a key'\nECHO \"a\"b\r\nPING\r\n")
    got = b""
    while chunk := s.recv(4096):
        got += chunk
    ctx.check("replies", got == b"+OK\r\n$3\r\nxA\n\r\n:1\r\n-ERR Protocol error: unbalanced quotes in request\r\n", repr(got))
@test("keyspace_looks", checks=("counts", "events", "idle"), timeout=60)
def keyspace_looks(ctx):
    """keyspace_hits and keyspace_misses, the event keymiss, and which commands count as a use of a key, compared with Redis."""
    servers = [ctx.start_target(), ctx.start_redis()]
    conns, listeners = ([ctx.conn(srv) for srv in servers] for _ in range(2))

    def setup(c):
        c.command("FLUSHALL")
        for line in ("SET s foobar", "RPUSH l a b", "HSET h f v", "SADD t a b", "ZADD z 1 a 2 b", "XADD x 1-1 f v", "PFADD p a", "SET s2 abc"):
            c.command(*line.split(" "))

    def counts(c):
        body = c.command("INFO", "stats")[1][1]
        return [int(re.search(rb"keyspace_%s:(\d+)" % n, body)[1]) for n in (b"hits", b"misses")]

    lines = """GET s|GET no|GET l|MGET s no l|STRLEN s|STRLEN no|GETBIT s 0|EXISTS s no|TYPE s|TYPE no|GETEX s|GETEX no|GETDEL s|BITCOUNT s|DIGEST s|TTL s|TTL no
SET s x GET|SET no x GET|SET s x|SET s x NX|GETSET s x|APPEND s x|INCR n|LRANGE l 0 -1|LLEN l|LLEN no|LPUSH l x|LPOP no|HGET h f|HGET h no|HGET no f|HGETALL h|HSET h f w
SISMEMBER t a|SINTER t no|SUNION t no|SDIFFSTORE d t no|SMOVE t d a|ZSCORE z a|ZSCORE no a|ZRANGE z 0 -1|ZUNIONSTORE d 2 z no|XRANGE x - +|XLEN no|XREAD STREAMS x no 0 0
PFCOUNT p no|PFMERGE d p no|BITOP AND d s no|COPY s d|COPY no d|SORT l ALPHA STORE d|DUMP s|DUMP no|OBJECT ENCODING s|OBJECT ENCODING no|OBJECT IDLETIME no|PERSIST s|EXPIRE s 100
EXPIRE no 100|DEL s no|UNLINK no|TOUCH s no|RENAME s d|LCS s s2|LCS s no|SUBSTR s 0 1|RANDOMKEY""".replace("\n", "|").split("|")
    for line in lines:
        got = []
        for c in conns:
            setup(c)
            c.command("CONFIG", "RESETSTAT")
            c.command(*line.split(" "))
            got.append(counts(c))
        ctx.check("counts", got[0] == got[1], f"{line}: pulse {got[0]} redis {got[1]}")

    for c, l in zip(conns, listeners):
        setup(c)
        c.command("CONFIG", "SET", "notify-keyspace-events", "KE$m")
        l.command("PSUBSCRIBE", "__key*")
    for line in ("GET no", "GET s", "MGET no s no2", "HGET no f", "TTL no", "SET no x", "EXISTS no", "TYPE no3", "OBJECT ENCODING no3", "GETDEL no3", "DEL no3", "EXPIRE no3 1", "SUNION no3 t", "INCREX f BYFLOAT 1.5", "INCREX n", "SELECT 1", "GET s"):
        for c in conns:
            c.command(*line.split(" "))
    got = []
    for c, l in zip(conns, listeners):
        c.command("PUBLISH", "__key_end", "x")
        seen = []
        while not seen or b"__key_end" not in seen[-1]:
            seen.append(bytes(l.read_reply_raw()[0]))
        got.append(seen)
    ctx.check("events", got[0] == got[1] and len(got[0]) > 10, f"pulse {got[0]} redis {got[1]}")

    for line in ("PERSIST i", "EXPIRE i 100", "PEXPIREAT i 99999999999999", "BLESS SET i NO-EVICT", "BLESS CLEAR i NO-EVICT", "COPY i i2", "COPY other i", "RENAMENX i other", "RENAMENX other i",
                 "RENAME i i", "SETNX i 1", "SET i 1 NX", "MSETNX i 1 b 2", "GET i", "TTL i", "TYPE i", "EXISTS i", "OBJECT ENCODING i", "DUMP i", "LPUSH i x", "HGET i f", "MGET i", "STRLEN i", "TOUCH i"):
        got = []
        for c in conns:
            c.command("FLUSHALL")
            c.command("SET", "src", "v")
            c.command("SET", "other", "v")
            c.command("RESTORE", "i", "50000" if line.startswith("PERSIST") else "0", c.command("DUMP", "src")[1][1], "IDLETIME", "1000")
            c.command(*line.split(" "))
            idle = plain(c.command("OBJECT", "IDLETIME", "i")[1])
            got.append(idle > 900 if isinstance(idle, int) else idle)
        ctx.check("idle", got[0] == got[1], f"{line}: is old: pulse {got[0]} redis {got[1]}")
    for c in conns + listeners:
        c.close()


@test("events_of_keys", checks=("same",), timeout=60)
def events_of_keys(ctx):
    """The keyspace events of many commands, with those for new and replaced keys and for fields, compared with Redis."""
    lines = """SET q 1|SET q 2|DEL q|SET q 1 GET|SET q 3 KEEPTTL|LPUSH q2 1|SET q2 x|COPY q2 q3|COPY q q3 REPLACE|RENAME q3 q2|RENAME q2 q9|SADD s1 a|SUNIONSTORE q9 s1|SUNIONSTORE q9 s1
SUNIONSTORE q9 none|SUNIONSTORE q9 none|FLUSHALL|SET a 1|LPUSH b 1|COPY a b REPLACE|LPUSH c 1|RENAME c a|SADD d 1|SORT d STORE a|SORT d STORE d|SORT none STORE d
ZADD z 1 a|ZUNIONSTORE z 1 z|ZUNIONSTORE a 1 z|ZRANGESTORE a z 0 -1|ZRANGESTORE d z 5 9|MSET a 1 zz 2 b 3|MSETNX a 1 n1 2|MSETNX n1 1 n2 2|GETSET a 5|GETSET z 5
SETEX a 100 5|PSETEX b1 100000 5|SETNX a 1|SETNX sn 1|INCR a|APPEND a 5|APPEND a2 1|INCRBYFLOAT a 1|INCRBYFLOAT f 1|SETRANGE a 0 b|SETRANGE sr 1 a|SETBIT a 1 1
SETBIT sb 1 1|FLUSHALL|HSET h a 1|HSET h b 1|HSETNX h2 a 1|HINCRBY h3 a 1|HINCRBYFLOAT h4 a 1|HSETEX h5 EX 100 FIELDS 1 a b|HDEL h a b|HGETDEL h2 FIELDS 1 a
HEXPIRE h3 100 FIELDS 1 a|HGETEX h3 PERSIST FIELDS 1 a|HEXPIRE h3 0 FIELDS 1 a|FLUSHALL|SADD s 1 2 3|SMOVE s t 1|SMOVE s t 2|SMOVE t s 1|SPOP t 9|SREM s 1 3|SADD i 1
SINTERSTORE i i|SDIFFSTORE i i i|SET x 1|SADD i 1|SINTERSTORE x i|SMOVE i x 1|FLUSHALL|RPUSH l 1 2 3|LPUSHX no 1|LMOVE l m LEFT LEFT|RPOPLPUSH l l|LPOP m|LTRIM l 5 6
RPUSH l 1|BLMOVE l k LEFT LEFT 1|LINSERT k BEFORE 1 0|LSET k 0 5|LREM k 0 5|LMPOP 1 k LEFT|FLUSHALL|ZADD z 1 a 2 b|ZINCRBY z2 1 a|ZADD z3 INCR 1 a|ZADD z4 XX 1 a
GEOADD g 1 1 a|GEOSEARCHSTORE g g FROMMEMBER a BYRADIUS 1 m|GEOSEARCHSTORE g2 g FROMMEMBER a BYRADIUS 1 m|GEORADIUS g 1 1 10 km STORE g3|ZINTERSTORE z 1 z
ZINTERSTORE nn 1 none|ZPOPMIN z 9|ZREM z2 a|ZREMRANGEBYRANK g 0 -1|FLUSHALL|XADD x 1-1 a 1|XADD x NOMKSTREAM 2-1 a 1|XADD y NOMKSTREAM 2-1 a 1
XGROUP CREATE xg g $ MKSTREAM|XGROUP CREATE x g 0|XREADGROUP GROUP g c STREAMS x >|XACK x g 1-1|XDEL x 1-1|XTRIM x MAXLEN 0|XGROUP DESTROY x g|XSETID x 5-5|FLUSHALL
PFADD p 1|PFADD p 1|PFADD p 2|PFMERGE q p|PFMERGE q p|BITOP NOT b p|BITOP NOT b p|BITOP OR b none|BITFIELD f SET u8 0 1|BITFIELD f GET u8 0|BITFIELD f2 GET u8 0
BITFIELD f INCRBY u8 0 1|FLUSHALL|SET a 1|MOVE a 2|SET a 1|MOVE a 2|SELECT 2|SET b 1|COPY b a DB 0 REPLACE|COPY b zz DB 0|SELECT 0|RENAMENX a a5|EXPIRE a5 100|PERSIST a5
EXPIRE a5 -1|GETDEL a5|SET a 1|GETEX a EX 100|GETEX a PERSIST|GETDEL a|SET a 5|SET a 1|SET b 2|DEL a|SET a 2|LPUSH c 1|FLUSHDB|SELECT 1|UNLINK a b|SELECT 0
FLUSHALL|SET k 1|SET k v IFEQ 1|DELEX k IFEQ v|INCREX n BYINT 5 EX 100|MSETEX 2 e1 1 e2 2 EX 10|MSETEX 2 e1 1 e2 2 EX 10|BLESS SET e1 NO-EVICT|SADD ss a|FLUSHALL|SET n 5
INCREX n BYINT 5|INCREX n BYFLOAT 1.5|INCREX n BYINT 5 EX 5|INCR n|SET e 1|INCRBYFLOAT e 1|GETSET e 3|SETRANGE e 0 1|PFADD p a|SET p x|LPUSH l 1|SET l 1|SETEX l 5 1
SET l 2 KEEPTTL|SET l 2 EX 5 GET|FLUSHALL|HSET h a 1 b 2|HEXPIRE h 100 FIELDS 2 a a|HPERSIST h FIELDS 2 a a|HGETDEL h FIELDS 2 a a|HEXPIRE h 0 FIELDS 2 b b|HSET h a 1 b 2
HDEL h a a b|HIMPORT PREPARE fs z y x|HIMPORT SET h fs 1 2 3|HIMPORT SET h fs 1 2 3|SET hh 1|HGETEX h PXAT 1 FIELDS 1 z|FLUSHALL|SADDEX s EX 100 MEMBERS 2 a b
SADDEX s EX 200 MEMBERS 2 a c|SADDEX s PXAT 9999999999999 MEMBERS 2 a b|SADDEX s PXAT 9999999999999 MEMBERS 3 a b x|SADDEX s KEEPTTL MEMBERS 2 b e|SADDEX s PXAT 1 MEMBERS 3 a c zz|SADDEX s KEEPTTL MEMBERS 1 q|SMOVE s t b|SADD s b|SADD t b|SMOVE s t b|SADD s z|SMOVE s t z
SEXPIRE t 0 MEMBERS 1 z|SREM t b|SADD t 1 2 3|SEXPIRE t 100 MEMBERS 2 1 2|SMOVE t u 1|SMOVE t u 2|SMOVE t u 3|FLUSHALL|RPUSH a 2 1|RPUSH b 1|SORT a STORE b|RPUSH a 5
LMOVE a b LEFT RIGHT|SET x 1|GEOADD g 1 1 a|GEORADIUS g 1 1 10 km STORE x|GEORADIUS g 9 1 10 km STORE x|XADD st 1-1 a 1|SET st 1|COPY st x REPLACE|RENAME st st|RENAME x st
COPY st y|RENAME y y2|SET d2 1|SET d2 2 PXAT 1|SET d3 1 PXAT 1|SET d2 1|EXPIRE d2 0|SETNX d2 5|MSET d2 1 d2 2 d9 1 d9 2|MSETEX 2 d2 1 d2 2 KEEPTTL|SET q 1|SET q 2 NX
SET q 2 XX|SET q2 1 XX|DELEX q|SETBIT bb 1 0|BITFIELD bf SET u8 0 0|HSETEX hx FNX FIELDS 1 a 1|HSETEX hx FNX FIELDS 1 a 1|SET r 1|XGROUP CREATE xs g 0 MKSTREAM
XGROUP CREATECONSUMER xs g c|ZADD z1 1 a|ZUNIONSTORE z2 1 z1|ZDIFFSTORE z2 1 z1|ZINCRBY z3 1 a|ZADD z1 GT CH 5 a|ZADD z9 NX 1 a|ZRANGESTORE zz z1 0 -1|SDIFFSTORE zz none
FLUSHALL|HSET h a 1 b 2 a 3|HSET h a 3|HMSET h a 1 c 2|HSETNX h a 1|HDEL h a zz c a|HSET h x 1 y 2 z 3 w 4 v 5|HEXPIRE h 100 FIELDS 3 x nope y
HEXPIRE h 100 NX FIELDS 2 x z|HPERSIST h FIELDS 3 x w nope|HGETEX h EX 50 FIELDS 2 x nope|HGETEX h PERSIST FIELDS 2 x w|HGETEX h FIELDS 1 x|HGETDEL h FIELDS 2 x nope
HSETEX h EX 10 FIELDS 2 y 1 n 2|HSETEX h KEEPTTL FIELDS 1 y 1|HSETEX h PXAT 1 FIELDS 2 y 1 n 2|HEXPIREAT h 1 FIELDS 2 z w|HSET h a 1 b 2 c 3|HSET k~nl f 1
HSET k~nl g~nh 1 i 2|HINCRBY h c 1|HINCRBYFLOAT h c 1|HGETALL h|DEL h|SADD s a b a|SADD s a c|SREM s a z|SEXPIRE s 100 MEMBERS 1 b|SPERSIST s MEMBERS 1 b|SADD t 1
SMOVE t s 1|SREM s b c|SPOP s 9|ZADD z 1 a|RPUSH l 1|HSET h a 1|HSET h b 1|FLUSHALL""".replace("\n", "|").split("|")
    got = []
    for srv in (ctx.start_target(), ctx.start_redis()):
        with ctx.conn(srv) as c, ctx.conn(srv) as l:
            expect_raw(c, ("CONFIG", "SET", "notify-keyspace-events", "KEAnocmSTIV"), b"+OK\r\n")
            l.command("PSUBSCRIBE", "__*")
            # The last command finds a key that expired, whether or not a sweep came first.
            for line in lines + ["SET late 1 PX 1", "SET late 2"]:
                raw, _ = c.command(*[w.replace("~n", "\n") for w in line.split(" ")])
                if line == "SET late 1 PX 1":
                    time.sleep(0.02)
                c.command("PUBLISH", "__end", "x")
                seen = []
                while not seen or b"__end" not in seen[-1]:
                    seen.append(bytes(l.read_reply_raw()[0]))
                if line == "SET late 2":
                    seen = got.pop()[2] + seen
                got.append((line, raw, seen[:-1]))
    half = len(got) // 2
    for mine, theirs in zip(got[:half], got[half:]):
        ctx.check("same", mine == theirs, f"pulse {mine} redis {theirs}")
    ctx.check("same", sum(len(seen) for _, _, seen in got[:half]) > 500, "too few events")


@test("blocking_timeouts", checks=("same",), timeout=60)
def blocking_timeouts(ctx):
    """Which timeouts the blocking commands take, refuse, or end after a moment, compared with Redis."""
    servers = [ctx.start_target(), ctx.start_redis()]
    values = """9000000001 1e10 9e15 9.22e15 9.23e15 1e19 inf -inf 1e400 1e4000 1e5000 1e-400 1e-5000 0x1 0x1p-7 0x 0x0 -0x1p-10 0 -0 -0.0001 -0.001 -0.0011 -0.00100000000000000001
        -0.001000000000000000000001 -0.002 -1 -1e19 1a 1e nan 0.00001 .02 9223372036854775""".split()
    commands = [("BLPOP", "no", v) for v in values + ["", " 1", "1 ", "1\0"]]
    commands += [c for v in ("1e10", "0x1p-7", "-0.0001", "1e19", "x") for c in (("BRPOP", "no", v), ("BLMOVE", "a", "b", "LEFT", "RIGHT", v), ("BRPOPLPUSH", "a", "b", v), ("BLMPOP", v, "1", "a", "LEFT"),
                                                                              ("BZPOPMIN", "a", v), ("BZPOPMAX", "a", v), ("BZMPOP", v, "1", "a", "MIN"))]

    def ask(srv):
        socks = []
        for command in commands:
            s = socket.create_connection((srv.host, srv.port), timeout=5.0)
            s.sendall(resp(*command))
            socks.append(s)
        time.sleep(0.5)
        got = []
        for s in socks:
            s.setblocking(False)
            try:
                got.append(s.recv(1000))
            except BlockingIOError:
                got.append("waits")
            s.close()
        return got

    for command, ours, theirs in zip(commands, *map(ask, servers)):
        ctx.check("same", ours == theirs, f"{command}: pulse {ours!r} redis {theirs!r}")


@test("lcs_memory", checks=("bounded", "refused", "alive", "close"), pulse_only=True, timeout=60)
def lcs_memory(ctx):
    """LCS takes little for a short string and a long one, and refuses what can't be allocated."""
    srv = ctx.start_target()
    c = ctx.conn(srv, timeout=30.0)
    c.command("SET", "one", "x")
    c.command("SET", "big", bytes(random.Random(1).randbytes(20_000_000)))
    before = read_rss_bytes(srv.proc.pid)
    peak = lambda: int(re.search(r"VmHWM:\s+(\d+)", open(f"/proc/{srv.proc.pid}/status").read())[1]) * 1024
    r = c.command("LCS", "one", "big", "LEN")[0]
    # Up to one bit a byte for each row, and there are three. The string is copied too.
    ctx.check("bounded", r == b":1\r\n" and peak() - before < 100_000_000, f"{r!r}, from {before} to {peak()}")
    c.close()

    srv = ctx.start_target()
    resource.prlimit(srv.proc.pid, resource.RLIMIT_AS, (40_000_000_000, 40_000_000_000))
    c = ctx.conn(srv, timeout=30.0)
    c.command("CONFIG", "SET", "proto-max-bulk-len", str(2**63 - 1))
    c.command("SET", "a", "x" * 3_000_000)
    c.command("SET", "b", "y" * 3_000_000)
    r = c.command("LCS", "a", "b")[0]
    ctx.check("refused", r == b"-ERR Insufficient memory, failed allocating transient memory for LCS\r\n", repr(r)[:200])
    ctx.check("alive", c.command("PING")[0] == b"+PONG\r\n")
    c.close()

    # Around the limit it answers or refuses, but it goes on. All 256 bytes are in both strings.
    srv = ctx.start_target()
    c = ctx.conn(srv, timeout=30.0)
    size = lambda: int(re.search(r"VmSize:\s+(\d+)", open(f"/proc/{srv.proc.pid}/status").read())[1]) * 1024
    n, table, start = 8_000_000, 258 * 1_000_000, size()
    c.command("CONFIG", "SET", "proto-max-bulk-len", str(2**40))
    c.command("SET", "a", bytes(range(256)))
    c.command("SET", "b", random.Random(1).randbytes(n))
    got = []
    for factor in (0.5, 1.0, 1.05, 1.1, 1.2, 1.4, 2.0):
        resource.prlimit(srv.proc.pid, resource.RLIMIT_AS, (int(start + 2 * n + factor * table), resource.RLIM_INFINITY))
        time.sleep(0.3)
        got.append(c.command("LCS", "a", "b", "LEN")[0])
    ctx.check("close", got[0].startswith(b"-ERR Insufficient") and got[-1] == b":256\r\n" and c.command("PING")[0] == b"+PONG\r\n", repr(got))
    c.close()


@test("startup_settings", checks=("file", "errors", "names", "debug", "users"), timeout=60)
def startup_settings(ctx):
    """A configuration file and options, compared with Redis."""
    path = os.path.join(ctx.tmpdir, "redis.conf")

    def write(name, text):
        with open(os.path.join(ctx.tmpdir, name), "w") as f:
            f.write(text)
        return os.path.join(ctx.tmpdir, name)

    more = write("more.conf", "save 7 8\nsave 9 10\nslowlog-max-len 5\nmaxmemory 7mb")
    write("redis.conf", f"# a comment\n\nMAXMEMORY 5mb\nrequirepass 'a \\' b'\ninclude {more}\nsave 1 2\nsave 3 4\nsave 5 6\nhash-max-ziplist-entries 7\n"
          'proc-title-template "\\x41\\n\\"q"\nclient-output-buffer-limit replica 1k 2 3\n')
    program = [PULSE_BIN] if PULSE_BIN else [REDIS_SERVER]
    got = []
    for binary in (program[0], REDIS_SERVER):
        port = free_port()
        proc = subprocess.Popen([binary, path, "--port", str(port), "--bind", "127.0.0.1", "--slowlog-max-len", "9", "--notify-keyspace-events", "KEA", "--dir", "./", "--hz", "0", "--replicaof", "no", "one"],
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=ctx.tmpdir)
        try:
            wait_until(lambda: raw_answers("127.0.0.1", port))
            c = Conn("127.0.0.1", port)
            c.command("AUTH", "a ' b")
            flat = plain(c.command("CONFIG", "GET", "*")[1])
            values = dict(zip(flat[::2], flat[1::2]))
            values.pop("port")
            values["file"] = re.search(rb"config_file:(.*)\r", c.command("INFO", "server")[1][1])[1].decode()
            got.append(values)
            c.close()
        finally:
            proc.kill()
            proc.wait()
    # Whether Redis has these depends on how it was built.
    for name in ("repl-compression", "repl-compression-max-latency"):
        for values in got:
            values.pop(name, None)
    ctx.check("file", got[0] == got[1] and got[0]["slowlog-max-len"] == "9" and got[0]["maxmemory"] == "7340032" and got[0]["save"] == "5 6",
              f"{set(got[0].items()) ^ set(got[1].items())}")

    for text in ("save 1 2\nsave 3 4", "save 1 2\nsave ''\nsave 3 4", f"save 1 2\ninclude {more}", f"include {more}"):
        r = []
        for binary in (program[0], REDIS_SERVER):
            port = free_port()
            proc = subprocess.Popen([binary, write("save.conf", text), "--port", str(port)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=ctx.tmpdir)
            try:
                wait_until(lambda: raw_answers("127.0.0.1", port))
                c = Conn("127.0.0.1", port)
                r.append(plain(c.command("CONFIG", "GET", "save")[1]))
                c.close()
            finally:
                proc.kill()
                proc.wait()
        ctx.check("file", r[0] == r[1], f"{text}: {r}")

    # Users, before and after the setting that says which channels a new one may use.
    users = write("users.conf", "user a on >p ~a* +get (+set ~b)\nacl-pubsub-default allchannels\nuser b on nopass allkeys +@all -@admin\nuser default on >q +@all ~* &*\n")
    r = []
    for binary in (program[0], REDIS_SERVER):
        port = free_port()
        proc = subprocess.Popen([binary, users, "--port", str(port)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=ctx.tmpdir)
        try:
            wait_until(lambda: raw_answers("127.0.0.1", port))
            c = Conn("127.0.0.1", port)
            r.append([c.command(*args.split(" "))[0] for args in ("PING", "AUTH q", "ACL LIST", "CONFIG GET requirepass", "AUTH a p", "GET a", "GET b", "SET b 1", "PING", "AUTH b x", "ACL WHOAMI", "FLUSHALL")])
            c.close()
        finally:
            proc.kill()
            proc.wait()
    ctx.check("users", r[0] == r[1], f"{r}")

    def refusal(*command):
        p = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, cwd=ctx.tmpdir, timeout=10)
        found = re.search(rb"at line \d+\n>>> .*\n.*|Can't open .*|can't open .*", p.stdout)
        return p.returncode, found and found[0]

    for args in (["--port", "x"], ["--port", "65536"], ["--port"], ["--databases", "0"], ["--maxmemory", "1x"], ["--appendfsync", "never"], ["--save", "1"], ["--requirepass"],
                 ["--maxmemory", "1", "2"], [write("bad1", "port 0\nmaxmemory 'a'b\n")], [write("bad2", "port 0 # comment\n")], [write("bad3", "port 0\ninclude /nope\n")],
                 [write("bad6", "port 0\nuser a on\nuser a off\n")], [write("bad7", "port 0\nuser\n")]):
        ours, theirs = refusal(program[0], *args), refusal(REDIS_SERVER, *args)
        ctx.check("errors", ours == theirs and ours[0] == 1 and ours[1], f"{args}: {ours} {theirs}")

    # Redis words these two differently, one of them in its log.
    for text, why in (("user a +nope", b"Unknown command or category name in ACL"), ("user a (+get", b"Unmatched parenthesis in selector definition")):
        p = subprocess.run([program[0], write("bad4", f"port 0\n{text}\n")], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, timeout=10)
        ctx.check("users", p.returncode == 1 and (why in p.stdout or not PULSE_BIN), f"{text}: {p.returncode} {p.stdout}")

    # Two names for one setting, and what only the start can set.
    conns = [ctx.conn(ctx.start_target(["--enable-debug-command", "yes"])), ctx.conn(ctx.start_redis(["--enable-debug-command", "yes"]))]
    try:
        for args in ("CONFIG SET hash-max-ziplist-entries 9", "CONFIG GET hash-max-listpack-entries", "CONFIG SET slave-read-only yes replica-read-only yes",
                     "CONFIG SET enable-debug-command no", "CONFIG SET client-output-buffer-limit normal", "CONFIG SET notify-keyspace-events xKEg", "CONFIG GET notify-keyspace-events"):
            ours, theirs = (c.command(*args.split(" "))[0] for c in conns)
            ctx.check("names", ours == theirs, f"{args}: {ours} {theirs}")
        for args in ("DEBUG", "DEBUG X", "DEBUG SLEEP 0.001", "DEBUG ERROR hi", "DEBUG POPULATE 3 p 10", "GET p:2", "DEBUG PROTOCOL map", "DEBUG QUICKLIST-PACKED-THRESHOLD 4gb", "DEBUG REPLYBUFFER PEAK-RESET-TIME 1", "WATCH w:0", "DEBUG POPULATE 1 w", "MULTI", "EXEC", "CONFIG SET hz 1000", "CONFIG GET hz", "DEBUG SET-ACTIVE-EXPIRE 0"):
            ours, theirs = (c.command(*args.split(" "))[0] for c in conns)
            ctx.check("debug", ours == theirs, f"{args}: {ours} {theirs}")
    finally:
        for c in conns:
            c.close()


@test("memory", checks=("limit", "evicted", "replies", "stats", "aof"), timeout=60)
def memory(ctx):
    """maxmemory, eviction and MEMORY, compared with Redis but for the numbers."""
    with_aof = ["--aof", os.path.join(ctx.tmpdir, "memory.aof")] if PULSE_BIN else ["--appendonly", "yes", "--dir", ctx.tmpdir]
    servers = [ctx.start_target(with_aof), ctx.start_redis()]
    conns = [ctx.conn(srv) for srv in servers]
    others = [ctx.conn(srv) for srv in servers]
    lines = [ctx.conn(srv) for srv in servers]

    def both(check, *args, who=conns):
        ours, theirs = (c.command(*args)[0] for c in who)
        ctx.check(check, ours == theirs, f"{args}: pulse {ours} redis {theirs}")
        return ours

    def info(c, field):
        return int(re.search(rb"\n" + field.encode() + rb":(\d+)", c.command("INFO", "everything")[1][1])[1])

    try:
        # At the limit without a policy, what needs memory is refused and the rest works.
        both("limit", "SET", "k", "v")
        both("limit", "MULTI")
        both("limit", "SET", "x", "1")
        both("limit", "CONFIG", "SET", "maxmemory", "1", who=others)
        for command in ("EXEC", "SET a 1", "GET k", "APPEND k v", "LPUSH l 1", "DEL nokey", "EXPIRE k 100", "PERSIST k", "MULTI", "SET a 1", "EXEC", "MULTI", "GET k", "DEL a", "EXEC",
                        "CONFIG SET maxmemory-policy volatile-lru", "SET a 1", "DBSIZE", "PUBLISH c x"):
            both("limit", *command.split(" "))
        # With one, keys go before the next command runs: events, transactions and the log know.
        both("evicted", "CONFIG", "SET", "maxmemory", "0")
        both("evicted", "SET", "stays", "1")
        both("evicted", "BLESS", "SET", "stays", "NO-EVICT")
        both("evicted", "WATCH", "k")
        both("evicted", "MULTI")
        both("evicted", "PING")
        both("evicted", "CONFIG", "SET", "notify-keyspace-events", "KEA", "maxmemory-policy", "allkeys-lru", who=others)
        both("evicted", "SUBSCRIBE", "__keyevent@0__:evicted", who=lines)
        both("evicted", "CONFIG", "SET", "maxmemory", "1", who=others)
        both("evicted", "DBSIZE", who=others)
        both("evicted", "EXEC")
        ours, theirs = (c.read_reply_raw()[0] for c in lines)
        ctx.check("evicted", ours == theirs and ours.endswith(b"$1\r\nk\r\n"), f"{ours} {theirs}")
        for field in ("evicted_keys", "blessed_keys"):
            ctx.check("evicted", info(conns[0], field) == info(conns[1], field) == 1, field)
        both("evicted", "SET", "a", "1")
        both("evicted", "CONFIG", "SET", "maxmemory", "0")
        # A client that tracks the key it reads hears that it went before it gets the reply.
        for mode in ("", "BCAST", "NOLOOP"):
            both("evicted", "SET", "t", "1")
            for c in others:
                c.command("HELLO", "3")
                c.command("CLIENT", "TRACKING", "ON", *mode.split())
            both("evicted", "GET", "t", who=others)
            both("evicted", "CONFIG", "SET", "maxmemory", "1")
            for c in others:
                c.send(resp("GET", "t"))
            for _ in range(2):
                ours, theirs = (c.read_reply_raw()[0] for c in others)
                ctx.check("evicted", ours == theirs, f"tracking {mode}: {ours} {theirs}")
            both("evicted", "CLIENT", "TRACKING", "OFF", who=others)
            both("evicted", "CONFIG", "SET", "maxmemory", "")
        # The same for CLIENT REPLY, which has a way of its own, and for one that hears for two others.
        both("evicted", "SET", "t", "1")
        both("evicted", "CLIENT", "TRACKING", "ON", who=others)
        both("evicted", "GET", "t", who=others)
        both("evicted", "CONFIG", "SET", "maxmemory", "1")
        for c in others:
            c.send(resp("CLIENT", "REPLY", "ON"))
        for _ in range(2):
            ours, theirs = (c.read_reply_raw()[0] for c in others)
            ctx.check("evicted", ours == theirs, f"CLIENT REPLY: {ours} {theirs}")
        both("evicted", "PING")
        both("evicted", "CONFIG", "SET", "maxmemory", "0")
        both("evicted", "SET", "t", "1")
        for srv, c in zip(servers, others):
            to = c.command("CLIENT", "ID")[1][1].decode()
            readers = [ctx.conn(srv) for _ in range(2)]
            for r in readers:
                r.command("CLIENT", "TRACKING", "ON", "REDIRECT", str(to))
                r.command("GET", "t")
            lines += readers
        both("evicted", "CONFIG", "SET", "maxmemory", "1")
        for c in others:
            c.send(resp("PING"))
        for _ in range(3):
            ours, theirs = (c.read_reply_raw()[0] for c in others)
            ctx.check("evicted", ours == theirs, f"REDIRECT: {ours} {theirs}")
        both("evicted", "CONFIG", "SET", "maxmemory", "0")
        # Nothing goes during a pause.
        both("evicted", "SET", "p", "1")
        both("evicted", "CLIENT", "PAUSE", "60000", "WRITE")
        both("evicted", "CONFIG", "SET", "maxmemory", "1")
        both("evicted", "GET", "p")
        both("evicted", "CONFIG", "SET", "maxmemory", "0")
        both("evicted", "CLIENT", "UNPAUSE")
        for command in ("MEMORY", "MEMORY X", "MEMORY HELP", "MEMORY PURGE", "MEMORY USAGE", "MEMORY USAGE nokey", "MEMORY USAGE stays SAMPLES", "MEMORY USAGE stays SAMPLES -1",
                        "MEMORY USAGE stays SAMPLES x", "MEMORY USAGE stays X 1", "MEMORY USAGE stays SAMPLES 0 X", "MEMORY STATS x", "MEMORY DOCTOR"):
            both("replies", *command.split(" "))
        names = []
        for c in conns:
            c.command("SELECT", "3")
            c.command("SET", "b", "1")
            names.append(plain(c.command("MEMORY", "STATS")[1])[::2])
        ctx.check("stats", names[0] == names[1] and "db.3" in names[0], f"{names}")
        # Many keys at a small limit: it holds, and nothing is refused.
        for c in conns:
            c.command("FLUSHALL")
            limit = info(c, "used_memory") + 3_000_000
            c.command("CONFIG", "SET", "maxmemory", str(limit))
            for start in range(0, 20_000, 500):
                c.send(b"".join(resp("SET", f"key:{i}", "x" * 500) for i in range(start, start + 500)))
                ctx.check("limit", all(c.read_reply_raw()[0] == b"+OK\r\n" for _ in range(500)), "SET")
            # The buffers of this connection count too, and shrink later.
            size, used = c.command("DBSIZE")[1], info(c, "used_memory") - info(c, "mem_not_counted_for_evict")
            ctx.check("limit", used < limit + 200_000 and info(c, "evicted_keys") > 10_000, f"used {used} of {limit}, keys {size}")
        # With less room keys go without any command, and about the right number of them.
        for c in conns:
            size = int(c.command("DBSIZE")[1][1])
            c.command("CONFIG", "SET", "maxmemory", str(info(c, "used_memory_startup") + 2_000_000))
        time.sleep(1.5)
        for c in conns:
            left = int(c.command("DBSIZE")[1][1])
            ctx.check("limit", size / 4 < left < size, f"{left} keys left of {size}")
            ctx.check("limit", c.command("SET", "one", "more")[0] == b"+OK\r\n", "SET after that")
        conns[0].command("CONFIG", "SET", "maxmemory", "0")
        keys = sorted(conns[0].command("KEYS", "*")[0].split(b"\r\n"))
        used = info(conns[0], "used_memory")
        servers[0].stop()
        again = ctx.conn(ctx.start_target(with_aof))
        # Loading allocates more than the keys take, as the log has those that went.
        after = info(again, "used_memory")
        ctx.check("aof", after < used + 500_000, f"used {after} after a restart, {used} before")
        again.command("SELECT", "3")
        ctx.check("aof", sorted(again.command("KEYS", "*")[0].split(b"\r\n")) == keys, "the same keys after a restart")
        again.close()
    finally:
        for c in conns + others + lines:
            c.close()


def own_address():
    """An address of this machine that is not the loopback one, or None."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as u:
        try:
            u.connect(("192.0.2.1", 9))  # Sends nothing.
            address = u.getsockname()[0]
        except OSError:
            return None
    return None if address.startswith("127.") else address


@test("protected_mode", checks=("option_wins", "denied", "allowed", "counted"), timeout=30)
def protected_mode(ctx):
    """Without a password only clients of this machine get in, compared with Redis."""
    address = own_address()
    conf = os.path.join(ctx.tmpdir, "bind.conf")
    with open(conf, "w") as f:
        f.write("bind 0.0.0.0\n")
    ours = PULSE_BIN or REDIS_SERVER
    for binary in (ours, REDIS_SERVER):
        host = "--host" if binary == PULSE_BIN else "--bind"
        for extra in ([], [host, "127.0.0.1"]):
            port = free_port()
            proc = subprocess.Popen([binary, conf, "--port", str(port), "--maxclients", "2", "--dir", ctx.tmpdir] + extra,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=ctx.tmpdir)
            c = None
            try:
                wait_until(lambda: raw_answers("127.0.0.1", port))
                c = Conn("127.0.0.1", port)
                if extra:
                    ctx.check("option_wins", not (address and raw_answers(address, port)), "listens on 127.0.0.1 only")
                    continue
                if address:
                    with Conn(address, port) as far:
                        ctx.check("denied", far.read_reply_raw()[0].startswith(b"-DENIED Redis is running in protected mode"), "no password")
                    # One that hung up before it was accepted has no address any more. What it sent must not run.
                    proc.send_signal(signal.SIGSTOP)
                    for i in range(5):
                        gone = socket.create_connection((address, port))
                        gone.sendall(resp("SET", f"sneaked:{i}", "1"))
                        gone.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                        gone.close()
                    proc.send_signal(signal.SIGCONT)
                    time.sleep(0.2)
                    ctx.check("denied", c.command("DBSIZE")[0] == b":0\r\n", "nothing written")
                    c.command("CONFIG", "RESETSTAT")
                    c.command("CONFIG", "SET", "protected-mode", "no")
                    with Conn(address, port) as far:
                        ctx.check("allowed", far.command("PING")[0] == b"+PONG\r\n", "protected-mode no")
                    c.command("CONFIG", "SET", "protected-mode", "yes", "requirepass", "x")
                    with Conn(address, port) as far:
                        ctx.check("allowed", far.command("PING")[0].startswith(b"-NOAUTH"), "a password")
                    c.command("CONFIG", "SET", "requirepass", "")
                refused = lambda: int(re.search(rb"rejected_connections:(\d+)", c.command("INFO", "stats")[1][1])[1])
                wait_until(lambda: c.command("INFO", "clients")[1][1].count(b"connected_clients:1\r") == 1)
                before = refused()
                ctx.check("counted", before == 0, f"{before}")
                with Conn("127.0.0.1", port) as second, Conn("127.0.0.1", port) as third:
                    ctx.check("counted", third.read_reply_raw()[0] == b"-ERR max number of clients reached\r\n" and refused() == before + 1, "maxclients")
                c.command("CONFIG", "RESETSTAT")
                ctx.check("counted", refused() == 0, "RESETSTAT")
            finally:
                if c:
                    c.close()
                proc.kill()
                proc.wait()


def raw_answers(host, port):
    """Whether a ready server listens there, also one that wants a password."""
    try:
        with socket.create_connection((host, port), timeout=0.3) as s:
            s.settimeout(0.3)
            s.sendall(resp("DBSIZE"))
            data = s.recv(64)
            return len(data) > 0 and not data.startswith(b"-LOADING")
    except OSError:
        return False


@test("info_fields", checks=("sections", "fields", "values"), timeout=30)
def info_fields(ctx):
    """INFO has the fields of Redis, in its order."""
    conns = [ctx.conn(ctx.start_target()), ctx.conn(ctx.start_redis())]
    try:
        for args in ("INFO", "INFO all", "INFO everything", "INFO server nope CPU", "INFO nope"):
            ours, theirs = ([line for line in c.command(*args.split(" "))[1][1].split(b"\r\n") if line[:1] == b"#"] for c in conns)
            ctx.check("sections", ours == theirs, f"{args}: {ours} {theirs}")
        for section in ("server", "clients", "persistence", "threads", "stats", "replication", "cpu", "modules", "cluster", "keyspace"):
            ours, theirs = ([line.split(b":")[0] for line in c.command("INFO", section)[1][1].split(b"\r\n")] for c in conns)
            ctx.check("fields", ours == theirs, f"{section}: {set(ours) ^ set(theirs)}")
        for c in conns:
            for _ in range(50):
                c.command("PING")
            fields = dict(line.split(b":", 1) for line in c.command("INFO", "everything")[1][1].split(b"\r\n") if b":" in line)
            ctx.check("values", int(fields[b"total_net_input_bytes"]) >= 700 and int(fields[b"total_reads_processed"]) >= 50
                      and int(fields[b"process_id"]) > 1 and len(fields[b"run_id"]) == 40 and float(fields[b"used_cpu_user"]) >= 0, f"{fields}")
    finally:
        for c in conns:
            c.close()


def client_id(conn):
    raw, _ = conn.command("CLIENT", "ID")
    return int(raw[1:])


@test("client_no_touch", checks=("idle",), timeout=20)
def client_no_touch(ctx):
    """Commands of a client with NO-TOUCH don't count as a use of a key, but for TOUCH."""
    with ctx.conn(ctx.start_target()) as c:
        def idle():
            return int(c.command("OBJECT", "IDLETIME", "k")[0][1:])

        def in_exec(*args):
            c.command("MULTI")
            c.command(*args)
            c.command("EXEC")

        c.command("SET", "k", "1")
        time.sleep(2.1)
        c.command("CLIENT", "NO-TOUCH", "ON")
        c.command("GET", "k")
        in_exec("GET", "k")
        got = [idle()]
        in_exec("TOUCH", "k")
        got.append(idle())
        time.sleep(2.1)
        got.append(idle())
        c.command("TOUCH", "k")
        got.append(idle())
        c.command("CLIENT", "NO-TOUCH", "OFF")
        # Redis counts in whole seconds.
        ctx.check("idle", got[0] >= 1 and got[1] <= 1 and got[2] >= 1 and got[3] <= 1 and got[1] < got[0] and got[3] < got[2], f"{got}")


def tracking_stats(conn):
    """How many keys, readers of keys and prefixes CLIENT TRACKING remembers."""
    info = conn.command("INFO", "stats")[1][1].decode()
    return [int(re.search(rf"tracking_total_{name}:(\d+)", info)[1]) for name in ("keys", "items", "prefixes")]


@test("client_tracking", checks=("stats", "limit", "flags", "together"), timeout=30)
def client_tracking(ctx):
    """What clients.txt can't show of CLIENT TRACKING: what it remembers, and who hears of a hot key."""
    srv = ctx.start_target()
    with ctx.conn(srv) as a, ctx.conn(srv) as b, ctx.conn(srv) as c:
        for x in (a, b):
            x.command("HELLO", "3")
            x.command("CLIENT", "TRACKING", "ON")
        for k in ("k1", "k2", "k3"):
            a.command("GET", k)
        b.command("MGET", "k1", "k4", "k1")
        a.command("GET", "k1")
        ctx.check("stats", tracking_stats(c) == [4, 5, 0], f"{tracking_stats(c)}")
        b.command("CLIENT", "TRACKING", "OFF")
        b.command("CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "x", "PREFIX", "yy")
        ctx.check("stats", tracking_stats(c) == [4, 5, 2], f"{tracking_stats(c)}")
        b.command("CLIENT", "TRACKING", "OFF")
        c.command("SET", "k1", "1")
        ctx.check("stats", tracking_stats(c) == [3, 3, 0], f"{tracking_stats(c)}")
        want = b">2\r\n$10\r\ninvalidate\r\n*1\r\n$2\r\n"
        ctx.check("stats", a.read_exact(len(want) + 4) == want + b"k1\r\n")
        # k4 has no reader left, so whether that or k2 and k3 go, one message at least comes.
        c.command("CONFIG", "SET", "tracking-table-max-keys", "1")
        c.command("PING")
        ctx.check("limit", tracking_stats(c)[0] == 1, f"{tracking_stats(c)}")
        got = a.read_exact(len(want) + 4)
        ctx.check("limit", got[:-4] == want and got[-4:] in (b"k2\r\n", b"k3\r\n"), f"{got}")
        c.command("CONFIG", "SET", "tracking-table-max-keys", "1000000")
        number = client_id(b)
        b.command("CLIENT", "TRACKING", "ON", "BCAST", "REDIRECT", client_id(c))
        b.command("CLIENT", "NO-TOUCH", "ON")
        b.command("SUBSCRIBE", "x")
        entry = client_fields(c, "LIST", "ID", number)[0]
        ctx.check("flags", (entry["flags"], entry["redir"]) == ("PtBT", str(client_id(c))), f"{entry}")
        c.command("FLUSHALL")
    # Many readers of one key hear of it once each, whatever order they came and went in.
    conns = [ctx.conn(srv) for _ in range(120)]
    try:
        for i, x in enumerate(conns):
            x.command("HELLO", "3")
            x.command("CLIENT", "TRACKING", "ON")
        order = conns * 2
        random.Random(5).shuffle(order)
        for x in order:
            x.command("GET", "hot")
        for x in conns[::3]:
            x.close()
        rest = [x for i, x in enumerate(conns) if i % 3]
        with ctx.conn(srv) as c:
            c.command("SET", "hot", "1")
            c.command("SET", "hot", "2")
            ctx.check("together", tracking_stats(c)[:2] == [0, 0], f"{tracking_stats(c)}")
        want = b">2\r\n$10\r\ninvalidate\r\n*1\r\n$3\r\nhot\r\n+PONG\r\n"
        for x in rest:
            x.send(resp("PING"))
            got = x.read_exact(len(want))
            ctx.check("together", got == want, f"{got}")
    finally:
        for x in conns:
            x.close()


@test("client_registry", checks=("fields", "order", "unblock", "postponed", "killed", "empty"))
def client_registry(ctx):
    srv = ctx.start_target()
    with ctx.conn(srv) as a, ctx.conn(srv) as b, ctx.conn(srv) as c:
        b.command("CLIENT", "SETNAME", "bee")
        b.command("CLIENT", "SETINFO", "LIB-NAME", "lib")
        b.command("SELECT", "3")
        b.command("WATCH", "k", "l")
        b.command("MULTI")
        b.command("GET", "k")
        ids = [client_id(a), client_id(c)]
        entry = next(e for e in client_fields(a) if e["name"] == "bee")
        want = {"addr": "%s:%d" % b.sock.getsockname(), "laddr": "%s:%d" % b.sock.getpeername(), "db": "3", "multi": "1",
                "watch": "2", "flags": "x", "cmd": "get", "lib-name": "lib", "resp": "2", "tot-cmds": "5", "age": "0"}
        got = {k: entry[k] for k in want}
        ctx.check("fields", got == want, f"{got} instead of {want}")
        a.command("SELECT", "3")
        a.command("SET", "k", "1")
        flags = client_fields(a, "LIST", "ID", entry["id"])[0]
        ctx.check("fields", (flags["flags"], flags["watch"]) == ("xd", "0"), f"after a watched key changed: {flags}")
        order = [e["id"] for e in client_fields(a, "LIST", "ID", ids[1], ids[0], 999999, ids[1])]
        ctx.check("order", order == [str(ids[1]), str(ids[0]), str(ids[1])], f"{order}")
        for how, reply in (("TIMEOUT", b"*-1\r\n"), ("ERROR", b"-UNBLOCKED client unblocked via CLIENT UNBLOCK\r\n")):
            c.send(resp("BLPOP", "none", "0") + resp("ECHO", "next"))
            wait_until(lambda: client_fields(a, "LIST", "ID", ids[1])[0]["flags"] == "b")
            replies = [a.command("CLIENT", "UNBLOCK", ids[1], how)[0] for _ in range(2)]
            ctx.check("unblock", replies == [b":1\r\n", b":0\r\n"], f"{replies}")
            ctx.check("unblock", c.read_exact(len(reply) + 10) == reply + b"$4\r\nnext\r\n", how)
        # That works after a pause held it back, and without a reply when it asked for none.
        a.command("CLIENT", "PAUSE", "60000", "WRITE")
        c.send(resp("DEL", "none"))
        wait_until(lambda: client_fields(a, "LIST", "ID", ids[1])[0]["flags"] == "b")
        a.command("CLIENT", "UNPAUSE")
        ctx.check("unblock", c.read_exact(4) == b":0\r\n")
        c.send(resp("BLPOP", "none", "0") + resp("CLIENT", "REPLY", "SKIP") + resp("BLPOP", "none", "0") + resp("ECHO", "next"))
        for reply in (b"*-1\r\n", b"$4\r\nnext\r\n"):
            wait_until(lambda: client_fields(a, "LIST", "ID", ids[1])[0]["flags"] == "b")
            got = a.command("CLIENT", "UNBLOCK", ids[1])[0]
            ctx.check("unblock", got == b":1\r\n", f"{got} before {reply}")
            ctx.check("unblock", c.read_exact(len(reply)) == reply, f"{reply}")
        # One whose key came during a pause only waits for the end of that.
        a.command("SELECT", "0")
        c.send(resp("BLPOP", "q", "0"))
        wait_until(lambda: client_fields(a, "LIST", "ID", ids[1])[0]["flags"] == "b")
        a.send(resp("MULTI") + resp("RPUSH", "q", "1") + resp("CLIENT", "PAUSE", "60000", "WRITE") + resp("EXEC"))
        a.read_exact(len(b"+OK\r\n+QUEUED\r\n+QUEUED\r\n*2\r\n:1\r\n+OK\r\n"))
        ctx.check("unblock", a.command("CLIENT", "UNBLOCK", ids[1])[0] == b":0\r\n", "its key was there")
        a.command("CLIENT", "UNPAUSE")
        ctx.check("unblock", c.read_exact(18) == b"*2\r\n$1\r\nq\r\n$1\r\n1\r\n", "the value after the pause")
        # A client whose command a pause holds back is not blocked, and the command dies with it.
        a.command("CLIENT", "PAUSE", "60000", "WRITE")
        c.send(resp("SET", "late", "1"))
        wait_until(lambda: client_fields(a, "LIST", "ID", ids[1])[0]["flags"] == "b")
        ctx.check("postponed", a.command("CLIENT", "UNBLOCK", ids[1])[0] == b":0\r\n")
        ctx.check("killed", a.command("CLIENT", "KILL", "ADDR", "%s:%d" % c.sock.getsockname())[0] == b":1\r\n")
        a.command("CLIENT", "UNPAUSE")
        ctx.check("killed", a.command("EXISTS", "late")[0] == b":0\r\n")
        try:
            c.read_exact(1)
            ctx.check("killed", False, "the connection is still open")
        except ConnClosed:
            pass
    # Clients that come, go, wait and kill each other at random leave nothing behind.
    end = time.time() + 4

    def visitor(seed):
        rng = random.Random(seed)
        while time.time() < end:
            with socket.create_connection((srv.host, srv.port), timeout=5) as s:
                s.settimeout(0.01)
                for _ in range(rng.randrange(12)):
                    name = rng.choice("abc")
                    args = rng.choice((
                        ("CLIENT", "KILL", "ID", rng.randrange(1, 3000)), ("CLIENT", "KILL", "TYPE", "pubsub"),
                        ("CLIENT", "UNBLOCK", rng.randrange(1, 3000)), ("CLIENT", "PAUSE", 3, rng.choice(("ALL", "WRITE"))),
                        ("CLIENT", "LIST"), ("SUBSCRIBE", name), ("PSUBSCRIBE", name + "*"), ("SSUBSCRIBE", name),
                        ("UNSUBSCRIBE",), ("SUNSUBSCRIBE", name), ("PUBLISH", name, "x"), ("SPUBLISH", name, "x"),
                        ("BLPOP", name, "0"), ("LPUSH", name, "x"), ("DEL", name), ("WATCH", name), ("MULTI",), ("EXEC",),
                        ("RESET",), ("CLIENT", "REPLY", "SKIP"), ("HELLO", rng.choice("23")), ("GET", name), ("FLUSHALL",),
                        ("CLIENT", "TRACKING", "ON"), ("CLIENT", "TRACKING", "ON", "REDIRECT", rng.randrange(1, 3000)),
                        ("CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", name), ("CLIENT", "TRACKING", "OFF")))
                    try:
                        s.sendall(resp(*args))
                        s.recv(1 << 20)
                    except socket.timeout:
                        pass
                    except OSError:
                        break

    threads = [threading.Thread(target=visitor, args=(i,)) for i in range(24)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    with ctx.conn(srv) as a:
        a.command("CLIENT", "UNPAUSE")
        a.command("CLIENT", "KILL", "TYPE", "normal")
        wait_until(lambda: len(client_fields(a)) == 1)
        info = a.command("INFO", "clients")[1][1].decode()
        left = [int(re.search(name + r":(\d+)", info)[1]) for name in ("connected_clients", "blocked_clients", "pubsub_clients", "watching_clients", "tracking_clients")]
        left.append(tracking_stats(a)[2])
        topics = [a.command("PUBSUB", *q)[0] for q in (("CHANNELS",), ("SHARDCHANNELS",), ("NUMPAT",))]
        ctx.check("empty", left == [1, 0, 0, 0, 0, 0] and topics == [b"*0\r\n", b"*0\r\n", b":0\r\n"], f"{left} {topics}")


@test("waiting_counts", checks=("wait", "watch", "changed", "flushed", "expired", "order", "left"), timeout=30)
def waiting_counts(ctx):
    """What INFO says of clients that watch keys and wait for them, and that they are served in turn."""
    srv = ctx.start_target()

    def counts(c):
        info = c.command("INFO", "clients")[1][1].decode()
        return [int(re.search(rf"\b{name}:(\d+)", info)[1]) for name in (
            "blocked_clients", "total_blocking_keys", "total_blocking_keys_on_nokey", "clients_in_timeout_table",
            "watching_clients", "total_watched_keys")]

    def expect(check, c, want):
        wait_until(lambda: counts(c) == want)
        ctx.check(check, counts(c) == want, f"{counts(c)}, not {want}")

    with ctx.conn(srv) as a, ctx.conn(srv) as b, ctx.conn(srv) as c, ctx.conn(srv) as d:
        a.command("XGROUP", "CREATE", "s", "g", "$", "MKSTREAM")
        for conn, args in ((b, ("BLPOP", "q", "r", "0")), (c, ("BZPOPMIN", "q", "5000")),
                           (d, ("XREADGROUP", "GROUP", "g", "c", "BLOCK", "0", "STREAMS", "s", ">"))):
            conn.send(resp(*args))
        expect("wait", a, [3, 3, 1, 1, 0, 0])
        a.command("CLIENT", "KILL", "TYPE", "normal", "SKIPME", "yes")
        expect("wait", a, [0, 0, 0, 0, 0, 0])

    with ctx.conn(srv) as a, ctx.conn(srv) as b, ctx.conn(srv) as c:
        b.command("WATCH", "x", "y", "x")
        c.command("WATCH", "x")
        c.command("SELECT", "1")
        c.command("WATCH", "x")
        expect("watch", a, [0, 0, 0, 0, 2, 3])
        # The first change ends all watches of a client. EXEC fails all the same.
        a.command("SET", "y", "1")
        expect("changed", a, [0, 0, 0, 0, 1, 2])
        b.command("MULTI")
        ctx.check("changed", b.command("EXEC")[0] == b"*-1\r\n", "EXEC ran")
        a.command("SET", "x", "1")
        expect("changed", a, [0, 0, 0, 0, 0, 0])
        # Watches of a database that is flushed stay, but what they stand for is lost.
        b.command("WATCH", "x", "z")
        a.command("FLUSHALL")
        expect("flushed", a, [0, 0, 0, 0, 1, 2])
        b.command("MULTI")
        ctx.check("flushed", b.command("EXEC")[0] == b"*-1\r\n", "EXEC ran")
        a.command("SET", "x", "1", "PX", "50")
        b.command("WATCH", "x", "z")
        expect("expired", a, [0, 0, 0, 0, 0, 0])
        b.command("MULTI")
        ctx.check("expired", b.command("EXEC")[0] == b"*-1\r\n", "EXEC ran")

    with ctx.conn(srv) as a:
        waiters = [ctx.conn(srv) for _ in range(200)]
        try:
            for i, w in enumerate(waiters):
                w.send(resp("BLPOP", f"own{i}", "same", "0"))
                wait_until(lambda: counts(a)[0] == i + 1)
            # Every fourth gets its own key, and the others stand in line for the same one.
            for i in range(0, 200, 4):
                a.command("RPUSH", f"own{i}", "own")
            a.command("RPUSH", "same", *range(150))
            line = iter(range(150))
            for i, w in enumerate(waiters):
                key, value = (f"own{i}", "own") if i % 4 == 0 else ("same", str(next(line)))
                want = f"*2\r\n${len(key)}\r\n{key}\r\n${len(value)}\r\n{value}\r\n".encode()
                got = w.read_exact(len(want))
                ctx.check("order", got == want, f"client {i}: {got!r}")
        finally:
            for w in waiters:
                w.close()
        expect("left", a, [0, 0, 0, 0, 0, 0])

    # Two may claim the same entry at the same time. The one that has waited longest gets it.
    with ctx.conn(srv) as a:
        for _ in range(8):
            early = ctx.conn(srv)
            early.command("PING")
            with ctx.conn(srv) as first:
                first.command("PING")
                early.close()
                wait_until(lambda: len(client_fields(a)) == 2)
                with ctx.conn(srv) as second:
                    second.command("PING")
                    a.command("DEL", "claim")
                    a.command("XADD", "claim", "1-1", "f", "v")
                    a.command("XGROUP", "CREATE", "claim", "g", "0")
                    a.command("XREADGROUP", "GROUP", "g", "z", "STREAMS", "claim", ">")
                    for name, conn in (("first", first), ("second", second)):
                        conn.send(resp("XREADGROUP", "GROUP", "g", name, "BLOCK", "0", "CLAIM", "150", "STREAMS", "claim", ">"))
                    holder = lambda: [x for x in ("z", "first", "second") if a.command("XPENDING", "claim", "g", "-", "+", "1", x)[0] != b"*0\r\n"]
                    wait_until(lambda: holder() != ["z"])
                    ctx.check("order", holder() == ["first"], f"{holder()}")
            wait_until(lambda: len(client_fields(a)) == 1)


@test("tracker_behind", checks=("whole", "after"), timeout=60)
def tracker_behind(ctx):
    """A client that reads a large reply slowly keeps its connection when a key it tracks changes."""
    srv = ctx.start_target()
    size = 40 << 20
    for mode in ((), ("BCAST",)):
        with ctx.conn(srv) as a, ctx.conn(srv, timeout=20) as slow:
            a.command("SET", "large", b"x" * size)
            slow.command("HELLO", "3")
            slow.command("CLIENT", "TRACKING", "ON", *mode)
            slow.command("GET", "k")
            slow.send(resp("GET", "large"))
            time.sleep(0.3)
            a.command("SET", "k", "1")
            head = b"$%d\r\n" % size
            got = slow.read_exact(len(head) + size + 2)
            ctx.check("whole", got == head + b"x" * size + b"\r\n", f"{mode} {got[:40]!r}")
            want = b">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n"
            got = slow.read_exact(len(want))
            ctx.check("after", got == want, f"{mode} {got!r}")


@test("subscriber_behind", checks=("in_order", "dropped", "alive"), pulse_only=True, timeout=60)
def subscriber_behind(ctx):
    srv = ctx.start_pulse()
    size = 100_000
    with ctx.conn(srv) as pub, ctx.conn(srv, timeout=20) as sub:
        sub.command("SUBSCRIBE", "c")
        # More than the socket buffers hold, sent while the subscriber reads nothing.
        for i in range(200):
            pub.command("PUBLISH", "c", b"%06d" % i + b"x" * size)
        for i in range(200):
            want = b"*3\r\n$7\r\nmessage\r\n$1\r\nc\r\n$%d\r\n%06d" % (size + 6, i) + b"x" * size + b"\r\n"
            got = sub.read_exact(len(want))
            ctx.check("in_order", got == want, f"message {i}: {got[:60]!r}")
        # One that never catches up is dropped at 32 MB.
        gone = False
        for i in range(600):
            raw, _ = pub.command("PUBLISH", "c", b"x" * size)
            if raw == b":0\r\n":
                gone = True
                break
        ctx.check("dropped", gone, "still subscribed with 60 MB waiting")
        ctx.check("alive", ping_ok(srv.host, srv.port))


@test("blocked_client_input", checks=("closed", "alive"), pulse_only=True, timeout=60)
def blocked_client_input(ctx):
    srv = ctx.start_pulse()
    with ctx.conn(srv) as admin:
        expect_raw(admin, ("CONFIG", "SET", "client-query-buffer-limit", "4mb"), b"+OK\r\n")
        with socket.create_connection((srv.host, srv.port), timeout=5) as s:
            s.sendall(resp("BLPOP", "nothing", "0"))
            sent = 0
            chunk = resp("SET", "k", b"x" * 1_000_000)
            try:
                while sent < 20_000_000:
                    s.sendall(chunk)
                    sent += len(chunk)
                closed = False
            except OSError:
                closed = not isinstance(sys.exc_info()[1], socket.timeout)
            ctx.check("closed", closed, f"sent {sent} bytes")
    ctx.check("alive", ping_ok(srv.host, srv.port))


@test("blocked_claim", checks=("claimed", "nacked"), pulse_only=True, timeout=60)
def blocked_claim(ctx):
    srv = ctx.start_pulse()
    with ctx.conn(srv) as a, ctx.conn(srv) as b:
        for key, idle in (("s", "300"), ("t", "60000")):
            b.command("XADD", key, "1", "f", "v")
            b.command("XGROUP", "CREATE", key, "g", "$")
            a.send(resp("XREADGROUP", "GROUP", "g", "a", "BLOCK", "5000", "CLAIM", idle, "STREAMS", key, ">"))
            time.sleep(0.1)
            # The entry becomes pending while the reader waits, so there was no time to wake it at.
            b.command("XCLAIM", key, "g", "b", "0", "1", "FORCE", "JUSTID")
            if key == "t":
                b.command("XNACK", key, "g", "FAIL", "IDS", "1", "1")
            raw, _ = a.read_reply_raw()
            ctx.check("claimed" if key == "s" else "nacked", b"$3\r\n1-0\r\n" in raw, repr(raw))


@test("replies_off", checks=("done",), pulse_only=True, timeout=60)
def replies_off(ctx):
    srv = ctx.start_pulse()
    n = 20
    with ctx.conn(srv, timeout=20) as c:
        # Far more than one turn of a client, without a reply to wait for.
        c.send(resp("CLIENT", "REPLY", "OFF") + resp("RPUSH", "k", b"x" * 300_000) * n + resp("CLIENT", "REPLY", "ON") + resp("LLEN", "k"))
        raw, _ = c.read_reply_raw()
        assert raw == b"+OK\r\n", raw
        raw, _ = c.read_reply_raw()
        ctx.check("done", raw == b":%d\r\n" % n, repr(raw))


@test("unread_replies_with_events", checks=("memory", "replies"), pulse_only=True, timeout=60)
def unread_replies_with_events(ctx):
    srv = ctx.start_pulse()
    value = b"x" * 1_000_000
    n = 500
    with ctx.conn(srv) as sub, ctx.conn(srv, timeout=20) as c:
        expect_raw(c, ("CONFIG", "SET", "notify-keyspace-events", "Eg"), b"+OK\r\n")
        sub.command("SUBSCRIBE", "__keyevent@0__:expire")
        expect_raw(c, ("SET", "k", value), b"+OK\r\n")
        # Each one publishes an event. The replies nobody reads yet may not pile up.
        c.send(resp("GETEX", "k", "EX", "100") * n)
        time.sleep(1.0)
        used = read_rss_bytes(srv.proc.pid)
        ctx.check("memory", used < 150_000_000, f"{used} bytes in use")
        want = reply_bulk(value)
        ctx.check("replies", all(c.read_reply_raw()[0] == want for _ in range(n)))


# Some answers of scripts are arrays in arrays, 8000 deep.
sys.setrecursionlimit(50_000)


def script_words(text):
    """The words of a line of scripts.txt, where quotes hold words with spaces together."""
    escapes = {"n": b"\n", "r": b"\r", "t": b"\t"}
    out = []
    for m in re.finditer(r'"((?:[^"\\]|\\.)*)"|\'([^\']*)\'|(\S+)', text):
        if m[1] is None:
            out.append((m[2] if m[2] is not None else m[3]).encode())
            continue
        out.append(b"".join(
            bytes([int(x[1], 16)]) if x[1] else escapes.get(x[2], x[2].encode()) if x[2] else x[0].encode()
            for x in re.finditer(r"\\x([0-9a-f]{2})|\\(.)|[^\\]+", m[1])))
    return out


def resp_items(raw):
    """Splits a RESP array reply into the raw bytes of its items."""
    def span(at):
        tag = raw[at:at + 1]
        end = raw.index(b"\r\n", at) + 2
        if tag in (b"*", b"~", b">", b"%"):
            n = int(raw[at + 1:end - 2])
            if n < 0:
                return end
            for _ in range(n * (2 if tag == b"%" else 1)):
                end = span(end)
            return end
        if tag in (b"$", b"!", b"="):
            n = int(raw[at + 1:end - 2])
            return end if n < 0 else end + n + 2
        return end
    if not raw.startswith(b"*"):
        return None
    end = raw.index(b"\r\n") + 2
    n = int(raw[1:end - 2])
    if n < 0:
        return None
    items = []
    for _ in range(n):
        nxt = span(end)
        items.append(raw[end:nxt])
        end = nxt
    return items


def run_script_lines(ctx, srv, lines):
    """Runs a block of scripts.txt. Returns each line with its answer."""
    clients = {}
    out = []
    for line in lines:
        m = re.match(r"(\w+): ?(.*)", line)
        name, text = m.groups() if m else ("", line)
        if text.startswith("sleep "):
            time.sleep(float(text[6:]))
            continue
        if name not in clients:
            clients[name] = Conn(srv.host, srv.port, timeout=10)
        c = clients[name]
        if text == "close":
            clients.pop(name).close()
        elif text == "??":
            c.settimeout(0.5)
            got = b""
            try:
                while True:
                    got += c.read_reply_raw()[0]
            except TimeoutError:
                c.settimeout(10)
            out.append((line, got))
        else:
            if text != "?":
                c.send(resp(*script_words(text.removeprefix("! "))))
            if text.startswith("! "):
                time.sleep(0.05)
            else:
                try:
                    raw = c.read_reply_raw()[0]
                except TimeoutError:
                    raise AssertionError(f"no answer to {line} on port {srv.port}")
                # Client numbers differ.
                raw = re.sub(rb"(\r\nid\r\n):\d+", rb"\1:N", raw)
                # The order of libraries that FUNCTION LIST returns is unspecified.
                words = script_words(text)
                if len(words) >= 2 and words[0].upper() == b"FUNCTION" and words[1].upper() == b"LIST":
                    items = resp_items(raw)
                    if items is not None:
                        head_end = raw.index(b"\r\n") + 2
                        raw = raw[:head_end] + b"".join(sorted(items))
                out.append((line, raw))
    for c in clients.values():
        c.close()
    return out


@test("script_answers", checks=("same",), timeout=120)
def script_answers(ctx):
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "scripts.txt")) as f:
        blocks = [[l for l in b.splitlines() if not l.startswith("#")] for b in f.read().split("\n\n")]
    blocks = list(filter(None, blocks))
    pairs = [(ctx.start_target(), ctx.start_redis()) for _ in blocks]

    def run(job):
        pair, lines = job
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            ours, theirs = pool.map(lambda srv: run_script_lines(ctx, srv, lines), pair)
        for a, b in zip(ours, theirs):
            ctx.check("same", a == b, f"pulse {a!r} redis {b!r}")

    with concurrent.futures.ThreadPoolExecutor(4) as pool:
        list(pool.map(run, zip(pairs, blocks)))


@test("script_limit_fixes", checks=("clock", "dump", "compile", "sort", "memory"), pulse_only=True, timeout=60)
def script_limit_fixes(ctx):
    srv = ctx.start_pulse(extra_args=["--busy-reply-threshold", "50"])
    base = read_rss_bytes(srv.proc.pid)
    with ctx.conn(srv, timeout=20) as c:
        raw = c.command("EVAL", "local a=os.clock() local s=0 for i=1,100000 do s=s+i end return {a>0,a<60,os.clock()>=a}", "0")[0]
        ctx.check("clock", raw == b"*3\r\n:1\r\n:1\r\n:1\r\n", repr(raw))
        raw = c.command("EVAL", "local ok,r=pcall(string.dump,function() return 1 end) return {ok,tostring(r)}", "0")[0]
        ctx.check("dump", b"unable to dump given function" in raw and raw.startswith(b"*2\r\n$-1\r\n"), repr(raw))
        t0 = time.monotonic()
        raw = c.command("EVAL", "local s=string.rep('do end ',11000000) local f,e=loadstring(s) return {type(f),tostring(e)}", "0")[0]
        ctx.check("compile", time.monotonic() - t0 < 3 and b"not enough memory" in raw and raw.startswith(b"*2\r\n$3\r\nnil"), repr(raw))
        grown = read_rss_bytes(srv.proc.pid) - base
        ctx.check("memory", grown < 450 << 20, f"grew {grown} bytes")
        raw = c.command("EVAL", "local t={} for i=1,400000 do t[i]=400000-i end local d=0 local function cmp(a,b) d=d+1 if d<199 then table.sort(t,cmp) else error('stop') end return a<b end local ok,e=pcall(table.sort,t,cmp) return {ok,tostring(e)}", "0")[0]
        ctx.check("sort", b"C stack overflow" in raw, repr(raw))
        grown = read_rss_bytes(srv.proc.pid) - base
        ctx.check("memory", grown < 450 << 20, f"grew {grown} bytes")


@test("script_takes_long", checks=("busy", "kill", "orphan", "waits", "stop"), pulse_only=True)
def script_takes_long(ctx):
    path = os.path.join(ctx.tmpdir, "long.aof")
    srv = ctx.start_pulse(aof=path, extra_args=["--busy-reply-threshold", "30"])
    forever = "redis.call('get','x') while true do end"
    with ctx.conn(srv) as a, ctx.conn(srv) as b, ctx.conn(srv) as w:
        # What was sent behind the script waits for it, and the others hear at once that they can't have anything.
        a.send(resp("EVAL", forever, "0") + resp("PING"))
        time.sleep(0.15)
        for _ in range(50):
            t0 = time.monotonic()
            raw = b.command("GET", "x")[0]
            ctx.check("busy", raw.startswith(b"-BUSY ") and time.monotonic() - t0 < 1, repr(raw))
        ctx.check("kill", b.command("SCRIPT", "KILL")[0] == b"+OK\r\n")
        raw = a.read_reply_raw()[0]
        ctx.check("kill", raw.startswith(b"-ERR Script killed by user"), repr(raw))
        ctx.check("kill", a.read_reply_raw()[0] == b"+PONG\r\n")
        # A script goes on without its client.
        gone = Conn(srv.host, srv.port)
        gone.send(resp("EVAL", forever, "0"))
        time.sleep(0.15)
        gone.close()
        time.sleep(0.1)
        ctx.check("orphan", b.command("PING")[0].startswith(b"-BUSY "))
        ctx.check("orphan", b.command("SCRIPT", "KILL")[0] == b"+OK\r\n")
        wait_until(lambda: b.command("PING")[0] == b"+PONG\r\n")
        # A client that waits for a key gets it only after the script, and an EXEC goes on behind one.
        w.send(resp("BLPOP", "list", "0"))
        time.sleep(0.05)
        slow = "redis.call('rpush','list','a') for i=1,20000000 do end redis.call('rpush','list','b') return redis.call('llen','list')"
        a.send(b"".join(resp(*x) for x in (("MULTI",), ("SET", "x", "1"), ("EVAL", slow, "0"), ("INCR", "x"), ("EXEC",))))
        for _ in range(4):
            a.read_reply_raw()
        raw = a.read_reply_raw()[0]
        ctx.check("waits", raw == b"*3\r\n+OK\r\n:2\r\n:2\r\n", repr(raw))
        ctx.check("waits", w.read_reply_raw()[1][1][1] == (b"$", b"a"))
        # What a script did before the server stopped is not in the log, because it was not done.
        a.send(resp("EVAL", "redis.call('set','half',1) while true do end", "0"))
        time.sleep(0.15)
        ctx.check("stop", b.command("SCRIPT", "KILL")[0].startswith(b"-UNKILLABLE "))
        ctx.check("stop", b.command("SHUTDOWN")[0].startswith(b"-BUSY "))
        b.send(resp("SHUTDOWN", "NOSAVE"))
        wait_until(lambda: srv.proc.poll() is not None)
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        ctx.check("stop", c.command("MGET", "x", "half")[1][1] == [(b"$", b"2"), (b"$", None)])


@test("script_log", checks=("whole", "single", "functions", "cut", "damaged"), pulse_only=True)
def script_log(ctx):
    path = os.path.join(ctx.tmpdir, "script.aof")
    library = "#!lua name=lib\nredis.register_function('both',function(k) redis.call('set',k[1],1) return redis.call('set',k[2],1) end)"
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        c.command("EVAL", "redis.call('set','a',1) redis.call('incr','a')", "0")
        c.command("EVAL", "redis.call('set','b',1)", "0")
        c.command("EVAL", "redis.set_repl(redis.REPL_NONE) redis.call('set','quiet',1)", "0")
        c.command("FUNCTION", "LOAD", library)
        c.command("FCALL", "both", "2", "c", "d")
    srv.signal_and_wait(signal.SIGKILL, 3.0)
    with open(path, "rb") as f:
        log = f.read()
    multi, end = resp("MULTI"), resp("EXEC")
    ctx.check("whole", multi in log and multi + resp("set", "a", "1") not in b"" and resp("set", "a", "1") + resp("incr", "a") + end in log, repr(log))
    ctx.check("single", end + resp("set", "b", "1") + resp("FUNCTION", "LOAD", library) + multi in log, repr(log))
    ctx.check("single", b"quiet" not in log and b"EVAL" not in log)
    ctx.check("whole", log.endswith(resp("set", "c", "1") + resp("set", "d", "1") + end), repr(log))

    def start_with(data):
        with open(path, "wb") as f:
            f.write(data)
        return ctx.start_pulse(aof=path)

    srv = start_with(log)
    with ctx.conn(srv) as c:
        ctx.check("functions", c.command("FCALL", "both", "2", "e", "f")[0] == b"+OK\r\n")
        ctx.check("functions", c.command("DBSIZE")[0] == b":6\r\n")
    srv.stop()
    # Without its end nothing of a transaction counts, wherever the file stops.
    last = log.rindex(multi)
    for cut in (len(log) - 1, len(log) - len(end), len(log) - len(end) - 5, last + len(multi) + 3, last + len(multi), last + 4):
        srv = start_with(log[:cut])
        with ctx.conn(srv) as c:
            raw = c.command("MGET", "a", "b", "c", "d")[1][1]
            ctx.check("cut", raw == [(b"$", b"2"), (b"$", b"1"), (b"$", None), (b"$", None)], f"{cut}: {raw!r}")
            ctx.check("cut", c.command("FCALL", "both", "2", "e", "f")[0] == b"+OK\r\n")
        srv.stop()
        with open(path, "rb") as f:
            ctx.check("cut", f.read() == log[:last] + multi + resp("set", "e", "1") + resp("set", "f", "1") + end)
    # Damage anywhere else is not something to guess about.
    for bad in (multi + multi + end, end, log[:last] + multi + multi + end + log):
        with open(path, "wb") as f:
            f.write(bad)
        failed = False
        try:
            ctx.start_pulse(aof=path).stop()
        except RuntimeError as e:
            failed = "exited" in str(e)
        ctx.check("damaged", failed, repr(bad[:80]))


@test("script_aof_restart", checks=("error", "data", "libs", "gone"), pulse_only=True, timeout=60)
def script_aof_restart(ctx):
    """A script that fails keeps its writes, and function changes come back with the log."""
    path = os.path.join(ctx.tmpdir, "script_restart.aof")
    lib1 = "#!lua name=one\nredis.register_function('g',function() return 2 end)\nredis.register_function('f',function(k) redis.call('set',k[1],'v') return 1 end)"
    lib2 = "#!lua name=two\nredis.register_function('h',function() return 3 end)"
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        raw = c.command("EVAL", "redis.call('set','a',1) redis.call('incr','a') error('boom')", "0")[0]
        ctx.check("error", raw.startswith(b"-ERR ") and b"boom" in raw, repr(raw))
        c.command("EVAL", "redis.call('select',1) redis.call('set','b',2) redis.call('set','c',3)", "0")
        c.command("SELECT", "0")
        c.command("FUNCTION", "LOAD", lib1)
        c.command("FUNCTION", "LOAD", lib2)
        payload = c.command("FUNCTION", "DUMP")[1][1]
        c.command("FCALL", "f", "1", "k1")
        c.command("FUNCTION", "DELETE", "one")
        c.command("FUNCTION", "FLUSH")
        c.command("FUNCTION", "RESTORE", payload)
    srv.signal_and_wait(signal.SIGKILL, 3.0)
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        ctx.check("data", c.command("GET", "a")[0] == b"$1\r\n2\r\n")
        ctx.check("data", c.command("SELECT", "1")[0] == b"+OK\r\n" and c.command("GET", "b")[0] == b"$1\r\n2\r\n"
                  and c.command("GET", "c")[0] == b"$1\r\n3\r\n")
        c.command("SELECT", "0")
        ctx.check("libs", c.command("FCALL", "g", "0")[0] == b":2\r\n" and c.command("FCALL", "h", "0")[0] == b":3\r\n")
        ctx.check("data", c.command("GET", "k1")[0] == b"$1\r\nv\r\n")
        ctx.check("libs", c.command("FUNCTION", "LIST", "LIBRARYNAME", "missing")[0] == b"*0\r\n")
        c.command("FUNCTION", "DELETE", "one")
        c.command("FUNCTION", "DELETE", "two")
    srv.signal_and_wait(signal.SIGTERM, 3.0)
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        ctx.check("gone", c.command("FCALL", "g", "0")[0].startswith(b"-ERR Function not found"))
        ctx.check("data", c.command("GET", "a")[0] == b"$1\r\n2\r\n")


@test(
    "journal_markers",
    checks=("empty", "single", "multi", "select", "exec", "script", "restart"),
    pulse_only=True,
    timeout=60,
)
def journal_markers(ctx):
    """Empty groups and one-write scripts add no bytes, and multi-write groups are atomic."""
    path = os.path.join(ctx.tmpdir, "markers.aof")
    srv = ctx.start_pulse(aof=path, extra_args=["--appendfsync", "always"])
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "base", "1"), b"+OK\r\n")

        def grown(*args):
            before = os.path.getsize(path)
            raw = c.command(*args)[0]
            with open(path, "rb") as f:
                f.seek(before)
                return f.read(), raw

        # Nothing that writes adds a marker around nothing.
        delta, raw = grown("MULTI")
        expect_raw(c, ("GET", "base"), b"+QUEUED\r\n")
        expect_raw(c, ("EXEC",), b"*1\r\n" + reply_bulk(b"1"))
        ctx.check("empty", raw == b"+OK\r\n" and delta == b"", repr(delta))
        delta, raw = grown("EVAL", "return redis.call('get',KEYS[1])", "1", "base")
        ctx.check("empty", raw == reply_bulk(b"1") and delta == b"", repr(delta))

        # One write is logged as just that request, without MULTI or EXEC.
        direct = resp("set", "same", "1")
        delta, raw = grown("set", "same", "1")
        ctx.check("single", raw == b"+OK\r\n" and delta == direct, f"{delta!r} {direct!r}")
        delta, raw = grown("MULTI")
        expect_raw(c, ("set", "single", "1"), b"+QUEUED\r\n")
        expect_raw(c, ("EXEC",), b"*1\r\n+OK\r\n")
        single = resp("set", "single", "1")
        with open(path, "rb") as f:
            data = f.read()
        ctx.check("single", single in data and data.count(single) == 1, repr(data[-200:]))
        delta, raw = grown("EVAL", "redis.call('set','s1',1) return 1", "0")
        ctx.check("script", raw == b":1\r\n" and delta == resp("set", "s1", "1"), repr((raw, delta)))

        # Two or more writes are wrapped once.
        delta, raw = grown("EVAL", "redis.call('set','m1',1) redis.call('set','m2',2) return 2", "0")
        want = resp("MULTI") + resp("set", "m1", "1") + resp("set", "m2", "2") + resp("EXEC")
        ctx.check("multi", raw == b":2\r\n" and delta == want, f"{delta!r} want {want!r}")

        # SELECT stays outside the transaction so replay starts in the selected database.
        delta, raw = grown("EVAL", "redis.call('select',1) redis.call('set','d1',1) redis.call('set','d2',2) return 3", "0")
        want = resp("SELECT", "1") + resp("MULTI") + resp("set", "d1", "1") + resp("set", "d2", "2") + resp("EXEC")
        ctx.check("select", raw == b":3\r\n" and delta == want, f"{delta!r} want {want!r}")
        c.command("SELECT", "0")
        grew = grown("set", "back", "0")[0]
        ctx.check("select", grew == resp("SELECT", "0") + resp("set", "back", "0"), repr(grew))
        delta, raw = grown("EVAL", "redis.call('select',1) redis.call('set','d3',3) return 4", "0")
        want = resp("SELECT", "1") + resp("set", "d3", "3")
        ctx.check("select", raw == b":4\r\n" and delta == want, f"{delta!r} want {want!r}")
        c.command("SELECT", "0")
        grown("set", "back0", "0")

        # A script inside MULTI joins the transaction around it rather than nesting markers.
        before = os.path.getsize(path)
        expect_raw(c, ("MULTI",), b"+OK\r\n")
        expect_raw(c, ("set", "tx0", "1"), b"+QUEUED\r\n")
        expect_raw(c, ("EVAL", "redis.call('set','tx1',1) redis.call('set','tx2',2) return 5", "0"), b"+QUEUED\r\n")
        expect_raw(c, ("set", "tx3", "3"), b"+QUEUED\r\n")
        raw = c.command("EXEC")[0]
        ctx.check("exec", raw == b"*3\r\n+OK\r\n:5\r\n+OK\r\n", repr(raw))
        with open(path, "rb") as f:
            f.seek(before)
            delta = f.read()
        want = (resp("MULTI") + resp("set", "tx0", "1") + resp("set", "tx1", "1") + resp("set", "tx2", "2")
                + resp("set", "tx3", "3") + resp("EXEC"))
        ctx.check("exec", delta == want, f"{delta!r} want {want!r}")
    srv.signal_and_wait(signal.SIGKILL, 3.0)
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        ctx.check("restart", c.command("MGET", "base", "same", "single", "s1", "m1", "m2", "tx0", "tx1", "tx2", "tx3")[1][1] == [
            (b"$", b"1"), (b"$", b"1"), (b"$", b"1"), (b"$", b"1"), (b"$", b"1"), (b"$", b"2"),
            (b"$", b"1"), (b"$", b"1"), (b"$", b"2"), (b"$", b"3")])
        expect_raw(c, ("SELECT", "1"), b"+OK\r\n")
        ctx.check("restart", c.command("MGET", "d1", "d2", "d3")[1][1] == [(b"$", b"1"), (b"$", b"2"), (b"$", b"3")])


@test(
    "script_crash_combos",
    checks=("kill", "multi_crash", "multi_done", "bgsave_busy", "bgsave_child", "rewrite_busy", "rewrite_crash", "shutdown_exec"),
    pulse_only=True,
    timeout=150,
)
def script_crash_combos(ctx):
    """Scripts that yield or crash with saves, rewrites, transactions and shutdown stay whole or vanish."""
    # A crash while a wrote-into script yields keeps none of its writes.
    d = os.path.join(ctx.tmpdir, "script-crash")
    os.mkdir(d)
    aof = os.path.join(d, "crash.aof")
    flags = in_dir(d, "--busy-reply-threshold", "20", "--appendfsync", "always")
    srv = ctx.start_pulse(aof=aof, extra_args=flags)
    with ctx.conn(srv) as a, ctx.conn(srv) as b:
        expect_raw(a, ("SET", "base", "1"), b"+OK\r\n")
        with open(aof, "rb") as f:
            before = f.read()
        a.send(resp("EVAL", "redis.call('set','a',1) redis.call('set','b',2) while true do end", "0"))
        ctx.check("kill", wait_until(lambda: b.command("PING")[0].startswith(b"-BUSY "), 5.0))
        srv.signal_and_wait(signal.SIGKILL, 3.0)
    with open(aof, "rb") as f:
        ctx.check("kill", f.read() == before)
    srv = ctx.start_pulse(aof=aof, extra_args=in_dir(d))
    with ctx.conn(srv) as c:
        ctx.check("kill", c.command("MGET", "base", "a", "b")[1][1] == [(b"$", b"1"), (b"$", None), (b"$", None)])
        expect_raw(c, ("EVAL", "return 7", "0"), b":7\r\n")
    srv.signal_and_wait(signal.SIGTERM, 3.0)

    # A script that yields inside EXEC loses the whole transaction on a crash, or keeps it all.
    d2 = os.path.join(ctx.tmpdir, "script-multi-crash")
    os.mkdir(d2)
    aof2 = os.path.join(d2, "multi.aof")
    flags2 = in_dir(d2, "--busy-reply-threshold", "20", "--appendfsync", "always")
    srv = ctx.start_pulse(aof=aof2, extra_args=flags2)
    with ctx.conn(srv) as a, ctx.conn(srv) as b:
        expect_raw(a, ("SET", "base", "0"), b"+OK\r\n")
        with open(aof2, "rb") as f:
            before = f.read()
        a.send(resp("MULTI") + resp("SET", "pre", "1")
               + resp("EVAL", "redis.call('set','a',1) redis.call('set','b',2) while true do end", "0")
               + resp("SET", "post", "2") + resp("EXEC"))
        ctx.check("multi_crash", wait_until(lambda: b.command("PING")[0].startswith(b"-BUSY "), 5.0))
        srv.signal_and_wait(signal.SIGKILL, 3.0)
    with open(aof2, "rb") as f:
        ctx.check("multi_crash", f.read() == before)
    srv = ctx.start_pulse(aof=aof2, extra_args=in_dir(d2))
    with ctx.conn(srv) as c:
        ctx.check("multi_crash", c.command("MGET", "base", "pre", "a", "b", "post")[1][1] == [(b"$", b"0"), (b"$", None), (b"$", None), (b"$", None), (b"$", None)])
        with open(aof2, "rb") as f:
            before = f.read()
        expect_raw(c, ("MULTI",), b"+OK\r\n")
        expect_raw(c, ("SET", "pre", "1"), b"+QUEUED\r\n")
        expect_raw(c, ("EVAL", "redis.call('set','a',1) redis.call('set','b',2) return 7", "0"), b"+QUEUED\r\n")
        expect_raw(c, ("SET", "post", "2"), b"+QUEUED\r\n")
        raw = c.command("EXEC")[0]
        ctx.check("multi_done", raw == b"*3\r\n+OK\r\n:7\r\n+OK\r\n", repr(raw))
        with open(aof2, "rb") as f:
            f.seek(len(before))
            delta = f.read()
        want = (resp("MULTI") + resp("SET", "pre", "1") + resp("set", "a", "1") + resp("set", "b", "2")
                + resp("SET", "post", "2") + resp("EXEC"))
        ctx.check("multi_done", delta == want, f"{delta!r} want {want!r}")
    srv.signal_and_wait(signal.SIGKILL, 3.0)
    srv = ctx.start_pulse(aof=aof2, extra_args=in_dir(d2))
    with ctx.conn(srv) as c:
        ctx.check("multi_done", c.command("MGET", "base", "pre", "a", "b", "post")[1][1] == [
            (b"$", b"0"), (b"$", b"1"), (b"$", b"1"), (b"$", b"2"), (b"$", b"2")])
    srv.signal_and_wait(signal.SIGTERM, 3.0)

    # A snapshot child started before a script sees none of its writes, and save commands wait.
    d3 = os.path.join(ctx.tmpdir, "script-bgsave")
    os.mkdir(d3)
    srv = ctx.start_pulse(extra_args=in_dir(d3, "--busy-reply-threshold", "20"))
    dump = os.path.join(d3, "dump.rdb")
    with ctx.conn(srv) as a, ctx.conn(srv) as b:
        expect_raw(a, ("DEBUG", "POPULATE", "30000"), b"+OK\r\n")
        expect_raw(a, ("SET", "base", "1"), b"+OK\r\n")
        expect_raw(a, ("BGSAVE",), b"+Background saving started\r\n")
        a.send(resp("EVAL", "redis.call('set','a',1) redis.call('set','b',2) while true do end", "0"))
        ctx.check("bgsave_busy", wait_until(lambda: b.command("PING")[0].startswith(b"-BUSY "), 5.0))
        ctx.check("bgsave_busy", b.command("BGSAVE")[0].startswith(b"-BUSY ") and b.command("SAVE")[0].startswith(b"-BUSY "))
        ctx.check("bgsave_child", wait_until(lambda: os.path.exists(dump), 10.0))
        ctx.check("bgsave_child", b.command("PING")[0].startswith(b"-BUSY "))
        srv.signal_and_wait(signal.SIGKILL, 3.0)
    srv = ctx.start_pulse(extra_args=in_dir(d3))
    with ctx.conn(srv) as c:
        ctx.check("bgsave_child", c.command("MGET", "base", "a", "b")[1][1] == [(b"$", b"1"), (b"$", None), (b"$", None)])
        ctx.check("bgsave_child", c.command("DBSIZE")[0] == b":30001\r\n")
    srv.signal_and_wait(signal.SIGTERM, 3.0)

    # A rewrite that ends while a script yields keeps the script's writes for after it finishes.
    d4 = os.path.join(ctx.tmpdir, "script-rewrite")
    os.mkdir(d4)
    aof4 = os.path.join(d4, "rewrite.aof")
    flags4 = in_dir(d4, "--busy-reply-threshold", "20", "--appendfsync", "always")
    srv = ctx.start_pulse(aof=aof4, extra_args=flags4)
    script = "redis.call('set','a',1) redis.call('set','b',2) local x=0 for i=1,30000000 do x=x+i end return 42"
    with ctx.conn(srv) as a, ctx.conn(srv) as b:
        expect_raw(a, ("DEBUG", "POPULATE", "30000"), b"+OK\r\n")
        expect_raw(a, ("BGREWRITEAOF",), b"+Background append only file rewriting started\r\n")
        a.send(resp("EVAL", script, "0"))
        ctx.check("rewrite_busy", wait_until(lambda: b.command("PING")[0].startswith(b"-BUSY "), 10.0))
        ctx.check("rewrite_busy", wait_until(lambda: open(aof4, "rb").read(5) == b"REDIS", 10.0))
        ctx.check("rewrite_busy", b.command("PING")[0].startswith(b"-BUSY "))
        a.settimeout(15.0)
        raw = a.read_reply_raw()[0]
        ctx.check("rewrite_busy", raw == b":42\r\n", repr(raw))
        with open(aof4, "rb") as f:
            data = f.read()
        tail = resp("MULTI") + resp("set", "a", "1") + resp("set", "b", "2") + resp("EXEC")
        ctx.check("rewrite_busy", data.startswith(b"REDIS") and data.endswith(tail), repr(data[-120:]))
        # Another rewrite finishing while a new script yields, and then a crash: its writes vanish.
        ino = os.stat(aof4).st_ino
        expect_raw(b, ("BGREWRITEAOF",), b"+Background append only file rewriting started\r\n")
        a.send(resp("EVAL", "redis.call('set','c',1) redis.call('set','d',2) while true do end", "0"))
        ctx.check("rewrite_crash", wait_until(lambda: b.command("PING")[0].startswith(b"-BUSY "), 5.0))
        ctx.check("rewrite_crash", wait_until(lambda: os.stat(aof4).st_ino != ino, 10.0))
        ctx.check("rewrite_crash", b.command("PING")[0].startswith(b"-BUSY "))
        srv.signal_and_wait(signal.SIGKILL, 3.0)
    srv = ctx.start_pulse(aof=aof4, extra_args=in_dir(d4))
    with ctx.conn(srv) as c:
        ctx.check("rewrite_crash", c.command("MGET", "a", "b", "c", "d")[1][1] == [
            (b"$", b"1"), (b"$", b"2"), (b"$", None), (b"$", None)])
        ctx.check("rewrite_crash", c.command("DBSIZE")[0] == b":30002\r\n")
    srv.signal_and_wait(signal.SIGTERM, 3.0)

    # SHUTDOWN NOSAVE while a script yields inside EXEC keeps none of the transaction.
    d5 = os.path.join(ctx.tmpdir, "script-shutdown")
    os.mkdir(d5)
    aof5 = os.path.join(d5, "shutdown.aof")
    srv = ctx.start_pulse(aof=aof5, extra_args=in_dir(d5, "--busy-reply-threshold", "20"))
    with ctx.conn(srv) as a, ctx.conn(srv) as b:
        expect_raw(a, ("SET", "base", "1"), b"+OK\r\n")
        a.send(resp("MULTI") + resp("SET", "pre", "1")
               + resp("EVAL", "redis.call('set','a',1) redis.call('set','b',2) while true do end", "0")
               + resp("SET", "post", "2") + resp("EXEC"))
        ctx.check("shutdown_exec", wait_until(lambda: b.command("PING")[0].startswith(b"-BUSY "), 5.0))
        b.send(resp("SHUTDOWN", "NOSAVE"))
        ctx.check("shutdown_exec", wait_until(lambda: srv.proc.poll() is not None, 5.0))
    srv = ctx.start_pulse(aof=aof5, extra_args=in_dir(d5))
    with ctx.conn(srv) as c:
        ctx.check("shutdown_exec", c.command("MGET", "base", "pre", "a", "b", "post")[1][1] == [
            (b"$", b"1"), (b"$", None), (b"$", None), (b"$", None), (b"$", None)])
    srv.signal_and_wait(signal.SIGTERM, 3.0)


@test("script_limits", checks=("answers", "alive", "memory", "hidden"), pulse_only=True, timeout=120)
def script_limits(ctx):
    hostile = [
        "local t={} while true do t[#t+1]=('x'):rep(100000)..#t end",
        "local s='x' while true do s=s..s end",
        "local t={} for i=1,1e9 do t[i]={i} end",
        "local function f() return f()+1 end return f()",
        "local function f(...) return f(1,...) end return f()",
        "return ('x'):rep(1e10)",
        "return ('x'):rep(1000):rep(1000):rep(1000)",
        "local s=('x'):rep(1e6) local t={} for i=1,1000 do t[i]=s end return t",
        "local s=('x'):rep(1e6) local t={} for i=1,1000 do t[i]=s end return #table.concat(t)",
        "local s=('x'):rep(1e8) return redis.call('mset',s,s,s,s,s,s,s,s)",
        "local t={} t[1]=t return t",
        "local t={} for i=1,1e5 do t={t} end return t",
        "local t={} for i=1,1e5 do t={t} end return cjson.encode(t)",
        "return cjson.decode(('['):rep(1e6))",
        "return cmsgpack.unpack(('\\145'):rep(1e6))",
        "return string.format('%'..('0'):rep(1000)..'d',1)",
        "return table.concat({},'x',1,1e9)",
        "return {unpack({},1,1e8)}",
        "return loadstring(('('):rep(1e5)..'1'..(')'):rep(1e5))()",
        "return loadstring('return '..('-'):rep(1e5)..'1')",
        "local c c=coroutine.wrap(function() return coroutine.wrap(c)() end) return c()",
        "local t=setmetatable({},{__index=function(t,k) return t[k] end}) return t.x",
        "local t={} setmetatable(t,{__index=t}) return t.x",
        "return string.rep('a',1e6):find(('a*'):rep(100)..'b')",
    ]

    def end(srv, src):
        with Conn(srv.host, srv.port, timeout=60) as c, Conn(srv.host, srv.port, timeout=60) as other:
            c.send(resp("EVAL", src, "0"))
            # Anything that takes long can be ended.
            if not select.select([c.sock], [], [], 3)[0]:
                other.command("SCRIPT", "KILL")
            return c.read_reply_raw()[0]

    def run(part):
        srv = ctx.start_pulse(extra_args=["--busy-reply-threshold", "100"])
        before = read_rss_bytes(srv.proc.pid)
        for src in hostile[part::4]:
            raw = end(srv, src)
            ctx.check("answers", raw[:1] in (b"-", b"$", b":", b"*"), f"{src}: {raw[:200]!r}")
            with ctx.conn(srv) as c:
                raw = c.command("EVAL", "return 1", "0")[0]
                ctx.check("alive", raw == b":1\r\n", f"{src}: {raw!r}")
        after = read_rss_bytes(srv.proc.pid)
        ctx.check("memory", after < before + 200_000_000, f"{before} {after}")

    with concurrent.futures.ThreadPoolExecutor(4) as pool:
        list(pool.map(run, range(4)))
    srv = ctx.start_pulse()
    # A script keeps nothing for the next one, and reaches nothing outside.
    with ctx.conn(srv) as c:
        for src in ("x=1", "string.x=1", "redis.call=nil", "_G.x=1", "getmetatable('').__index=nil", "setmetatable(_G,{})", "rawset(_G,'x',1)", "rawset(string,'x',1)", "table.insert(redis,1)"):
            raw = c.command("EVAL", src, "0")[0]
            ctx.check("hidden", raw.startswith(b"-ERR "), f"{src}: {raw!r}")
        for name in ("io", "require", "dofile", "loadfile", "package", "debug", "print", "os.execute", "os.getenv", "getfenv", "setfenv", "newproxy", "module"):
            raw = c.command("EVAL", f"return type({name})", "0")[0]
            ctx.check("hidden", raw.startswith(b"-ERR ") or raw == b"$3\r\nnil\r\n", f"{name}: {raw!r}")


@test("aof_wait_for_disk", checks=("reply", "timeout", "synced"), pulse_only=True, timeout=60)
def aof_wait_for_disk(ctx):
    srv = ctx.start_pulse(aof=os.path.join(ctx.tmpdir, "wait.aof"))
    done = b"*2\r\n:1\r\n:0\r\n"
    with ctx.conn(srv) as c:
        c.command("SET", "k", "v")
        replies = [c.command(*args)[0] for _ in range(20) for args in (("SET", "k", "v"), ("WAITAOF", "1", "0", "0"))]
        ctx.check("reply", replies == [b"+OK\r\n", done] * 20, repr(replies))
        c.send(resp("MULTI") + resp("SET", "k", "w") + resp("WAITAOF", "1", "1", "0") + resp("EXEC"))
        raw = [c.read_reply_raw()[0] for _ in range(4)][3]
        ctx.check("reply", raw == b"*2\r\n+OK\r\n" + done, repr(raw))
        expect_raw(c, ("CONFIG", "SET", "appendfsync", "no"), b"+OK\r\n")
        start = time.time()
        raw = c.command("WAITAOF", "1", "1", "200")[0]
        ctx.check("timeout", raw == b"*2\r\n:0\r\n:0\r\n" and time.time() - start >= 0.19,
                  f"{raw!r} after {time.time() - start}")
    # Syncing /dev/null fails, and Pulse stops then. So a reply here was sent before the sync.
    # A server locks its file, so runs of this test on the same machine take turns.
    with open(os.path.join(tempfile.gettempdir(), "pulse-dev-null.lock"), "a") as turn:
        fcntl.flock(turn, fcntl.LOCK_EX)
        for what in ("direct", "timeout", "exec"):
            srv = ctx.start_pulse(aof="/dev/null")
            with ctx.conn(srv) as c:
                requests = {"direct": resp("WAITAOF", "1", "0", "0"), "timeout": resp("WAITAOF", "1", "1", "20"),
                            "exec": resp("MULTI") + resp("WAITAOF", "1", "0", "0") + resp("EXEC")}[what]
                c.send(resp("SET", "k", "v") + requests)
                got = b""
                try:
                    while chunk := c.sock.recv(1000):
                        got += chunk
                except ConnectionError:
                    pass
                ctx.check("synced", b":1\r\n" not in got, f"{what}: {got!r}")
            srv.proc.wait(timeout=10)


@test("aof_databases_and_fields", checks=("database", "fields", "expiry"), pulse_only=True, timeout=60)
def aof_databases_and_fields(ctx):
    path = os.path.join(ctx.tmpdir, "dbs.aof")
    flags = ["--databases", "40"]
    srv = ctx.start_pulse(aof=path, extra_args=flags)
    names = [f"f{i}" for i in range(5000)]
    with ctx.conn(srv) as c:
        expect_raw(c, ("SELECT", "39"), b"+OK\r\n")
        expect_raw(c, ("SET", "k", "v"), b"+OK\r\n")
        expect_raw(c, ("HSET", "h", "stays", "1", *(x for n in names for x in (n, "v"))), b":5001\r\n")
        c.command("HPEXPIRE", "h", "50", "FIELDS", "5000", *names)
        time.sleep(0.3)
        expect_raw(c, ("HLEN", "h"), b":1\r\n")
        payload = c.command("DUMP", "k")[1][1]
        for args in (("until", "4102444800000", payload, "ABSTTL"), ("for", "5000000", payload)):
            expect_raw(c, ("RESTORE", *args), b"+OK\r\n")
    srv.signal_and_wait(signal.SIGINT, 3.0)
    srv = ctx.start_pulse(aof=path, extra_args=flags)
    with ctx.conn(srv) as c:
        expect_raw(c, ("SELECT", "39"), b"+OK\r\n")
        raw, _ = c.command("GET", "k")
        ctx.check("database", raw == b"$1\r\nv\r\n", repr(raw))
        ctx.check("expiry", c.command("PEXPIRETIME", "until")[0] == b":4102444800000\r\n")
        # Another server can read the log too, so it says that the times are absolute.
        with open(path, "rb") as f:
            log = f.read()
        ctx.check("expiry", log.count(b"RESTORE") == log.count(b"ABSTTL") == 2)
        raw, _ = c.command("HGETALL", "h")
        ctx.check("fields", raw == b"*2\r\n$5\r\nstays\r\n$1\r\n1\r\n", repr(raw[:200]))


@test("folded_small_collections", checks=("reads", "writes", "watch", "restart"), pulse_only=True, timeout=60)
def folded_small_collections(ctx):
    path = os.path.join(ctx.tmpdir, "folded.aof")
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        for i in range(200):
            c.command("HSET", f"h{i}", "f0", "v0", "f1", "v1", "f2", "v2")
            c.command("SADD", f"s{i}", str(i), str(i + 1), str(i + 2))
            c.command("ZADD", f"z{i}", "1.5", "a", "2", "b", "-0", "c")
            c.command("RPUSH", f"l{i}", "a", "", "7")
        # Older values are folded now; reads and writes must act on the same data.
        expect_raw(c, ("HGET", "h0", "f1"), b"$2\r\nv1\r\n")
        expect_raw(c, ("HLEN", "h0"), b":3\r\n")
        expect_raw(c, ("HGETALL", "h0"), b"*6\r\n$2\r\nf0\r\n$2\r\nv0\r\n$2\r\nf1\r\n$2\r\nv1\r\n$2\r\nf2\r\n$2\r\nv2\r\n")
        expect_raw(c, ("SMEMBERS", "s0"), b"*3\r\n$1\r\n0\r\n$1\r\n1\r\n$1\r\n2\r\n")
        expect_raw(c, ("SISMEMBER", "s0", "1"), b":1\r\n")
        expect_raw(c, ("SISMEMBER", "s0", "9"), b":0\r\n")
        expect_raw(c, ("SCARD", "s0"), b":3\r\n")
        expect_raw(c, ("ZSCORE", "z0", "a"), b"$3\r\n1.5\r\n")
        expect_raw(c, ("ZSCORE", "z0", "b"), b"$1\r\n2\r\n")
        expect_raw(c, ("ZCARD", "z0"), b":3\r\n")
        expect_raw(c, ("SADD", "s0", "5"), b":1\r\n")
        expect_raw(c, ("SREM", "s0", "5"), b":1\r\n")
        expect_raw(c, ("HDEL", "h0", "f0"), b":1\r\n")
        expect_raw(c, ("HGET", "h0", "f0"), b"$-1\r\n")
        expect_raw(c, ("ZADD", "z0", "3", "c"), b":0\r\n")
        expect_raw(c, ("ZSCORE", "z0", "c"), b"$1\r\n3\r\n")
        expect_raw(c, ("RENAME", "s1", "s1new"), b"+OK\r\n")
        expect_raw(c, ("SMEMBERS", "s1new"), b"*3\r\n$1\r\n1\r\n$1\r\n2\r\n$1\r\n3\r\n")
        expect_raw(c, ("COPY", "s0", "s0copy"), b":1\r\n")
        expect_raw(c, ("SMEMBERS", "s0copy"), b"*3\r\n$1\r\n0\r\n$1\r\n1\r\n$1\r\n2\r\n")
        abc = b"*3\r\n$1\r\na\r\n$0\r\n\r\n$1\r\n7\r\n"
        expect_raw(c, ("LRANGE", "l0", "0", "-1"), abc)
        expect_raw(c, ("LRANGE", "l0", "1", "-2"), b"*1\r\n$0\r\n\r\n")
        expect_raw(c, ("LLEN", "l0"), b":3\r\n")
        expect_raw(c, ("LINDEX", "l0", "-1"), b"$1\r\n7\r\n")
        expect_raw(c, ("LINDEX", "l0", "3"), b"$-1\r\n")
        ld = c.command("DUMP", "l0")[1][1]
        expect_raw(c, ("RESTORE", "l0", "0", ld, "REPLACE"), b"+OK\r\n")
        expect_raw(c, ("COPY", "l0", "l0copy"), b":1\r\n")
        expect_raw(c, ("RENAME", "l1", "l1new"), b"+OK\r\n")
        expect_raw(c, ("LRANGE", "l1new", "0", "-1"), abc)
        expect_raw(c, ("EVAL", "return redis.call('lindex', KEYS[1], 0)", "1", "l2"), b"$1\r\na\r\n")
        expect_raw(c, ("LMOVE", "l3", "l4", "LEFT", "RIGHT"), b"$1\r\na\r\n")
        expect_raw(c, ("BLPOP", "nothing", "l5", "0"), b"*2\r\n$2\r\nl5\r\n$1\r\na\r\n")
        expect_raw(c, ("RPUSH", "l0copy", "9"), b":4\r\n")
        expect_raw(c, ("DBSIZE",), b":802\r\n")
        # DUMP reads folded values, and RESTORE gives the same value back.
        hd = c.command("DUMP", "h0")[1][1]
        expect_raw(c, ("RESTORE", "h0copy", "0", hd), b"+OK\r\n")
        expect_raw(c, ("HGETALL", "h0copy"), c.command("HGETALL", "h0")[0])
        zd = c.command("DUMP", "z0")[1][1]
        expect_raw(c, ("RESTORE", "z0copy", "0", zd), b"+OK\r\n")
        expect_raw(c, ("ZRANGE", "z0copy", "0", "-1", "WITHSCORES"), c.command("ZRANGE", "z0", "0", "-1", "WITHSCORES")[0])
        sd = c.command("DUMP", "s0")[1][1]
        expect_raw(c, ("RESTORE", "s0dump", "0", sd), b"+OK\r\n")
        expect_raw(c, ("SMEMBERS", "s0dump"), b"*3\r\n$1\r\n0\r\n$1\r\n1\r\n$1\r\n2\r\n")
        # Scripts read folded values through the normal commands.
        expect_raw(c, ("EVAL", "return redis.call('hget', KEYS[1], 'f1')", "1", "h0"), b"$2\r\nv1\r\n")
        expect_raw(c, ("EVAL", "return redis.call('zscore', KEYS[1], 'a')", "1", "z0"), b"$3\r\n1.5\r\n")
        expect_raw(c, ("EVAL", "return redis.call('sismember', KEYS[1], 1)", "1", "s0"), b":1\r\n")
    with ctx.conn(srv) as watcher:
        with ctx.conn(srv) as other:
            expect_raw(watcher, ("WATCH", "h0"), b"+OK\r\n")
            expect_raw(other, ("HSET", "h0", "f9", "9"), b":1\r\n")
            expect_raw(watcher, ("MULTI",), b"+OK\r\n")
            expect_raw(watcher, ("PING",), b"+QUEUED\r\n")
            expect_raw(watcher, ("EXEC",), b"*-1\r\n")
    def state(c):
        return (
            c.command("HGETALL", "h0")[0],
            c.command("SMEMBERS", "s0")[0],
            c.command("SMEMBERS", "s1new")[0],
            c.command("SMEMBERS", "s0copy")[0],
            c.command("HGETALL", "h0copy")[0],
            c.command("ZRANGE", "z0copy", "0", "-1", "WITHSCORES")[0],
            c.command("SMEMBERS", "s0dump")[0],
            c.command("ZRANGE", "z0", "0", "-1", "WITHSCORES")[0],
            c.command("HGETALL", "h199")[0],
            c.command("SMEMBERS", "s199")[0],
            c.command("ZRANGE", "z199", "0", "-1", "WITHSCORES")[0],
            *(c.command("LRANGE", k, "0", "-1")[0] for k in ("l0", "l0copy", "l1new", "l3", "l4", "l5", "l199")),
        )
    with ctx.conn(srv) as c:
        before = state(c)
    srv.signal_and_wait(signal.SIGKILL, 3.0)
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        after = state(c)
        ctx.check("reads", c.command("HGET", "h0", "f1")[0] == b"$2\r\nv1\r\n")
        ctx.check("writes", c.command("SREM", "s0", "0")[0] == b":1\r\n")
        ctx.check("watch", c.command("HGET", "h0", "f9")[0] == b"$1\r\n9\r\n")
        ctx.check("restart", after == before, f"differ: {[i for i in range(len(after)) if after[i] != before[i]]}")


@test("arrays", checks=("restart", "restore", "memory", "gaps"), pulse_only=True)
def arrays(ctx):
    """Arrays after a restart, damaged payloads, and the memory of large and of sparse ones."""
    path = os.path.join(ctx.tmpdir, "arrays.aof")
    srv = ctx.start_pulse(aof=path)
    rng = random.Random(7)
    top = 2 ** 64 - 2

    def used(c):
        return int(re.search(rb"used_memory:(\d+)", c.command("INFO", "memory")[1][1])[1])

    def state(c):
        return [c.command(*q)[0] for k in "abc" for q in (("DUMP", k), ("ARINFO", k, "FULL"), ("ARNEXT", k))]

    with ctx.conn(srv) as c:
        for _ in range(3000):
            k = rng.choice("abc")
            i = rng.choice([rng.randrange(3000), rng.randrange(10 ** 6), rng.randrange(top)])
            values = [rng.choice(["1", "-2.5", "text", "x" * 300, str(rng.randrange(10 ** 18))]) for _ in range(rng.randint(1, 9))]
            c.command(*rng.choice([("ARSET", k, i, *values), ("ARINSERT", k, *values), ("ARRING", k, 500, *values), ("ARDEL", k, rng.randrange(3000)),
                                   ("ARDELRANGE", k, i, i + 500), ("ARSEEK", k, rng.randrange(5000))]))
        before = state(c)
        payload = c.command("DUMP", "c")[1][1]
        # Whatever is cut off or changed, the server answers and goes on.
        for _ in range(2000):
            bad = bytearray(payload)
            if rng.random() < 0.3:
                del bad[rng.randrange(len(bad)):]
            else:
                bad[rng.randrange(len(bad))] ^= 1 << rng.randrange(8)
            raw = c.command("RESTORE", "z", "0", bytes(bad), "REPLACE")[0]
            ctx.check("restore", raw.startswith(b"-ERR"), repr(raw))
    srv.signal_and_wait(signal.SIGINT, 3.0)
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        ctx.check("restart", state(c) == before, "the arrays differ after a restart")
        c.command("FLUSHALL")
        start = used(c)
        for _ in range(200):
            c.command("ARINSERT", "big", *("value %d" % i for i in range(1000)))
        full = used(c)
        size = int(c.command("MEMORY", "USAGE", "big")[1][1])
        ctx.check("memory", 200_000 * 8 < size < 200_000 * 40 and abs(full - start - size) < 200_000, f"{start} {full} {size}")
        c.command("UNLINK", "big")
        wait_until(lambda: used(c) < start + 100_000)
        ctx.check("memory", used(c) < start + 100_000, f"{start} {used(c)}")
        # One value in every slice, and none of the places between them take memory.
        c.command("ARMSET", "gaps", *(x for i in range(1000) for x in (i * 2 ** 50, "v")))
        size = int(c.command("MEMORY", "USAGE", "gaps")[1][1])
        ctx.check("gaps", size < 1000 * 400, f"{size}")
        for q, want in ((("ARDELRANGE", "gaps", "1", str(top)), b":999\r\n"), (("ARCOUNT", "gaps"), b":1\r\n"),
                        (("ARSET", "gaps", str(top), "v"), b":1\r\n"), (("AROP", "gaps", "0", str(top), "USED"), b":2\r\n"),
                        (("ARLASTITEMS", "gaps", "9000000000"), b"-ERR count exceeds maximum of 1000000 items\r\n"),
                        (("ARGETRANGE", "gaps", "0", "1000000"), b"-ERR range exceeds maximum of 1000000 items\r\n")):
            raw = c.command(*q)[0]
            ctx.check("gaps", raw == want, f"{q}: {raw}")


@test("folded_snapshots", checks=("save", "reload", "redis", "bgsave", "rewrite", "backup"), pulse_only=True, timeout=90)
def folded_snapshots(ctx):
    """Snapshots, log rewrites and backups write folded collections, and Redis reads them."""
    d = os.path.join(ctx.tmpdir, "fold-snap")
    os.makedirs(d)
    aof = os.path.join(d, "appendonly.aof")
    flags = in_dir(d, "--save", "")
    srv = ctx.start_pulse(aof=aof, extra_args=flags)
    with ctx.conn(srv) as c:
        for i in range(200):
            c.command("HSET", f"h{i}", "f0", "1", "f1", "2", "f2", "3")
            c.command("SADD", f"s{i}", str(i), str(i + 1), str(i + 2))
            c.command("ZADD", f"z{i}", "1.5", "a", "2", "b", "-0", "c")
            c.command("RPUSH", f"l{i}", "a", "", "7")
        def state(conn):
            return (
                conn.command("HGETALL", "h0")[0],
                conn.command("SMEMBERS", "s0")[0],
                conn.command("ZRANGE", "z0", "0", "-1", "WITHSCORES")[0],
                conn.command("HGETALL", "h199")[0],
                conn.command("LRANGE", "l0", "0", "-1")[0],
                conn.command("LRANGE", "l199", "0", "-1")[0],
                conn.command("DBSIZE")[0],
            )
        want = state(c)
        expect_raw(c, ("SAVE",), b"+OK\r\n")
        expect_raw(c, ("DEBUG", "RELOAD", "NOSAVE"), b"+OK\r\n")
        ctx.check("save", state(c) == want)
        # Redis reads the snapshot that Pulse wrote.
        rd = os.path.join(ctx.tmpdir, "fold-snap-redis")
        os.makedirs(rd)
        with open(os.path.join(d, "dump.rdb"), "rb") as f, open(os.path.join(rd, "dump.rdb"), "wb") as g:
            g.write(f.read())
        redis = ctx.start_redis(in_dir(rd, "--save", ""))
        with ctx.conn(redis) as r:
            ctx.check("redis", state(r) == want, f"redis sees {state(r)!r}")
        redis.signal_and_wait(signal.SIGKILL, 3.0)
        expect_raw(c, ("BGSAVE",), b"+Background saving started\r\n")
        ctx.check("bgsave", wait_until(lambda: persistence_info(c)["rdb_bgsave_in_progress"] == "0", 10.0))
        ctx.check("bgsave", persistence_info(c)["rdb_last_bgsave_status"] == "ok")
        expect_raw(c, ("BGREWRITEAOF",), b"+Background append only file rewriting started\r\n")
        ctx.check("rewrite", wait_until(lambda: persistence_info(c)["aof_rewrite_in_progress"] == "0", 10.0))
        ctx.check("rewrite", persistence_info(c)["aof_last_bgrewrite_status"] == "ok")
        ctx.check("rewrite", state(c) == want)
    srv.signal_and_wait(signal.SIGKILL, 3.0)
    with open(aof, "rb") as f:
        ctx.check("rewrite", f.read(5) == b"REDIS")
    srv = ctx.start_pulse(aof=aof, extra_args=flags)
    with ctx.conn(srv) as c:
        ctx.check("reload", state(c) == want)
        expect_raw(c, ("BACKUP", "START"), b"+OK\r\n")
        ctx.check("backup", wait_until(lambda: b"incrementing" in c.command("BACKUP", "STATUS")[0], 10.0))
        expect_raw(c, ("SADD", "s0", "9"), b":1\r\n")
        expect_raw(c, ("ZADD", "z0", "4", "d"), b":1\r\n")
        expect_raw(c, ("HSET", "h0", "f3", "4"), b":1\r\n")
        expect_raw(c, ("RPUSH", "l0", "b"), b":4\r\n")
        expect_raw(c, ("BACKUP", "SEAL"), b"+OK\r\n")
        raw, _ = c.command("BACKUP", "LIST")
        sealed = [x.decode() for x in re.findall(rb"\$\d+\r\n(/[^\r\n]+)\r\n", raw)]
        ctx.check("backup", len(sealed) == 3)
        after = state(c)
    srv.signal_and_wait(signal.SIGKILL, 3.0)
    combined = os.path.join(ctx.tmpdir, "fold-backup.aof")
    with open(combined, "wb") as f:
        for path in sealed[:2]:
            with open(path, "rb") as g:
                f.write(g.read())
    d2 = os.path.join(ctx.tmpdir, "fold-backup-load")
    os.makedirs(d2)
    srv = ctx.start_pulse(aof=combined, extra_args=in_dir(d2, "--save", ""))
    with ctx.conn(srv) as c:
        ctx.check("backup", state(c) == after)
    srv.signal_and_wait(signal.SIGTERM, 3.0)


@test("time_is_wall_clock", checks=("close",))
def time_is_wall_clock(ctx):
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        _, (_, items) = c.command("TIME")
    secs = int(items[0][1] if isinstance(items[0], tuple) else items[0])
    ctx.check("close", abs(secs - time.time()) < 5, f"TIME says {secs}")


@test(
    "protocol_2000_get_64k",
    checks=("all_2000",),
    timeout=180,
)
def protocol_2000_get_64k(ctx):
    srv = ctx.start_target()
    value = b"\x00\xff\r\n" * (65536 // 4)
    assert len(value) == 65536
    with ctx.conn(srv, timeout=20) as setup:
        raw, _ = setup.command("SET", "big64k", value)
        if raw != b"+OK\r\n":
            raise AssertionError(f"SET failed: {raw!r}")
    reqs = resp("GET", "big64k") * 2000
    expected_reply = reply_bulk(value)
    with ctx.conn(srv, timeout=30) as c:
        c.send(reqs)
        for i in range(2000):
            raw, _ = c.read_reply_raw()
            if raw != expected_reply:
                raise AssertionError(
                    f"reply {i} wrong: len={len(raw)} head={raw[:80]!r}"
                )
    ctx.check("all_2000", True)


@test(
    "protocol_large_values",
    checks=("value_1m", "value_20m"),
    timeout=90,
)
def protocol_large_values(ctx):
    srv = ctx.start_target()
    v1 = bytes(range(256)) * 4096
    v20 = (bytes(range(256)) * 81920)
    assert len(v1) == 1024 * 1024
    assert len(v20) == 20 * 1024 * 1024
    with ctx.conn(srv, timeout=30) as c:
        raw, _ = c.command("SET", "large1m", v1)
        if raw != b"+OK\r\n":
            raise AssertionError(f"SET 1MiB failed: {raw!r}")
        raw, val = c.command("GET", "large1m")
        if val != (b"$", v1):
            raise AssertionError(f"GET 1MiB mismatch: lens={len(raw)} parsed={len(val[1]) if val[1] else None}")
        ctx.check("value_1m", True)

        raw, _ = c.command("SET", "large20m", v20)
        if raw != b"+OK\r\n":
            raise AssertionError(f"SET 20MiB failed: {raw!r}")
        raw, val = c.command("GET", "large20m")
        if val != (b"$", v20):
            raise AssertionError(f"GET 20MiB mismatch: lens={len(raw)} parsed={len(val[1]) if val[1] else None}")
        ctx.check("value_20m", True)


@test(
    "protocol_inline_ping",
    checks=("inline_ping", "inline_lf", "inline_arg"),
    timeout=30,
)
def protocol_inline_ping(ctx):
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        c.send(b"PING\r\n")
        raw, _ = c.read_reply_raw()
        ctx.check("inline_ping", raw == b"+PONG\r\n", f"got {raw!r}")
        c.send(b"ping\n")
        raw, _ = c.read_reply_raw()
        ctx.check("inline_lf", raw == b"+PONG\r\n", f"got {raw!r}")
        c.send(b"PING hello\r\n")
        raw, _ = c.read_reply_raw()
        ctx.check("inline_arg", raw == reply_bulk(b"hello"), f"got {raw!r}")


@test(
    "protocol_interleaved_clients",
    checks=("interleaved",),
    timeout=30,
)
def protocol_interleaved_clients(ctx):
    srv = ctx.start_target()
    with ctx.conn(srv) as a, ctx.conn(srv) as b:
        req_a = resp("SET", "ia", "first")
        split = len(req_a) // 2
        a.send(req_a[:split])
        raw, _ = b.command("SET", "ib", "second")
        if raw != b"+OK\r\n":
            raise AssertionError(f"B SET failed: {raw!r}")
        b.send(resp("GET", "ib") + resp("GET", "missing-ib"))
        a.send(req_a[split:])
        raw, _ = a.read_reply_raw()
        if raw != b"+OK\r\n":
            raise AssertionError(f"A SET reply: {raw!r}")
        raw_b1, _ = b.read_reply_raw()
        raw_b2, _ = b.read_reply_raw()
        if raw_b1 != reply_bulk(b"second") or raw_b2 != b"$-1\r\n":
            raise AssertionError(f"B pipeline replies: {raw_b1!r} {raw_b2!r}")
        raw, _ = a.command("GET", "ia")
        if raw != reply_bulk(b"first"):
            raise AssertionError(f"A GET: {raw!r}")

        pipe_a = resp("SET", "ia2", "x") + resp("GET", "ia2")
        pipe_b = resp("SET", "ib2", "y") + resp("GET", "ib2")
        a.send(pipe_a[:1])
        b.send(pipe_b[:5])
        a.send(pipe_a[1:9])
        b.send(pipe_b[5:])
        a.send(pipe_a[9:])
        ra1, _ = a.read_reply_raw()
        ra2, _ = a.read_reply_raw()
        rb1, _ = b.read_reply_raw()
        rb2, _ = b.read_reply_raw()
        if (ra1, ra2) != (b"+OK\r\n", reply_bulk(b"x")):
            raise AssertionError(f"A pipe replies: {ra1!r} {ra2!r}")
        if (rb1, rb2) != (b"+OK\r\n", reply_bulk(b"y")):
            raise AssertionError(f"B pipe replies: {rb1!r} {rb2!r}")
    ctx.check("interleaved", True)


# ---------------------------------------------------------------------------
# Malformed input tests


def malformed_status(sock, sock_timeout=2.0):
    sock.settimeout(sock_timeout)
    buf = b""
    try:
        while True:
            chunk = sock.recv(4096)
            if not chunk:
                return "closed", buf
            buf += chunk
            if buf.startswith(b"-") and b"\r\n" in buf:
                return "error", buf
            if b"\r\n" in buf and not buf.startswith(b"-"):
                return "unexpected", buf
            if len(buf) > 65536:
                return "unexpected", buf
    except (socket.timeout, TimeoutError):
        return "timeout", buf
    except (ConnectionResetError, OSError):
        return "closed", buf


def malformed_case(host, port, payload, timeout=2.0, shutdown_write=False):
    s = socket.create_connection((host, port), timeout=timeout)
    try:
        try:
            s.sendall(payload)
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        if shutdown_write:
            try:
                s.shutdown(socket.SHUT_WR)
            except OSError:
                pass
        return malformed_status(s, timeout)
    finally:
        s.close()


@test(
    "malformed_bad_lengths",
    checks=(
        "nonint_multibulk", "nonint_multibulk_suffix", "nonint_bulk",
        "negative_bulk", "empty_multibulk", "empty_bulk_line", "ping_after",
    ),
    timeout=40,
)
def malformed_bad_lengths(ctx):
    srv = ctx.start_target()
    cases = [
        ("nonint_multibulk", b"*abc\r\n", False),
        ("nonint_multibulk_suffix", b"*1x\r\n", False),
        ("nonint_bulk", b"*1\r\n$abc\r\n", False),
        ("negative_bulk", b"*1\r\n$-1\r\n", False),
        ("empty_multibulk", b"*\r\n", False),
        ("empty_bulk_line", b"*1\r\n$\r\n", False),
    ]
    for name, payload, shut in cases:
        status, data = malformed_case(srv.host, srv.port, payload, shutdown_write=shut)
        ctx.check(name, status in ("error", "closed"), f"status={status} data={data[:160]!r}")
        if not ping_ok(srv.host, srv.port):
            raise AssertionError(f"PING failed after {name}")
    ctx.check("ping_after", ping_ok(srv.host, srv.port), "PING failed after malformed cases")


@test(
    "malformed_huge_multibulk",
    checks=("overflow_digits", "over_int32", "over_pulse_limit", "ping_after"),
    timeout=40,
)
def malformed_huge_multibulk(ctx):
    srv = ctx.start_target()
    cases = [
        ("overflow_digits", b"*999999999999999999999999999999\r\n", False),
        ("over_int32", b"*2147483648\r\n", False),
        ("over_pulse_limit", b"*1048577\r\n", True),
    ]
    for name, payload, shut in cases:
        status, data = malformed_case(srv.host, srv.port, payload, shutdown_write=shut)
        # A count under INT_MAX is accepted; the connection closes when the rest never comes.
        if name == "over_pulse_limit":
            ctx.check(name, status == "closed", f"status={status} data={data[:160]!r}")
        else:
            ctx.check(name, status in ("error", "closed"), f"status={status} data={data[:160]!r}")
        if not ping_ok(srv.host, srv.port):
            raise AssertionError(f"PING failed after {name}")
    ctx.check("ping_after", ping_ok(srv.host, srv.port), "PING failed after huge multibulk")


@test(
    "malformed_wrong_type_byte",
    checks=("plus", "colon", "hash", "nonprintable", "second_arg", "ping_after"),
    timeout=40,
)
def malformed_wrong_type_byte(ctx):
    srv = ctx.start_target()
    cases = [
        ("plus", b"*1\r\n+x\r\n"),
        ("colon", b"*1\r\n:1\r\n"),
        ("hash", b"*1\r\n#x\r\n"),
        ("nonprintable", b"*1\r\n\xff\r\n"),
        ("second_arg", b"*2\r\n$4\r\nPING\r\n$x\r\n"),
    ]
    for name, payload in cases:
        status, data = malformed_case(srv.host, srv.port, payload)
        ctx.check(name, status in ("error", "closed"), f"status={status} data={data[:160]!r}")
        if not ping_ok(srv.host, srv.port):
            raise AssertionError(f"PING failed after {name}")
    ctx.check("ping_after", ping_ok(srv.host, srv.port), "PING failed after wrong type bytes")


@test(
    "malformed_missing_crlf",
    checks=("header_lenline", "header_lfonly", "truncated_after_bulk", "ping_after"),
    timeout=40,
)
def malformed_missing_crlf(ctx):
    srv = ctx.start_target()
    cases = [
        ("header_lenline", b"*1\r\n$4\nPING\r\n", False),
        ("header_lfonly", b"*1\n$4\r\nPING\r\n", False),
        ("truncated_after_bulk", b"*1\r\n$4\r\nPING", True),
    ]
    for name, payload, shut in cases:
        status, data = malformed_case(srv.host, srv.port, payload, shutdown_write=shut)
        ctx.check(name, status in ("error", "closed"), f"status={status} data={data[:160]!r}")
        if not ping_ok(srv.host, srv.port):
            raise AssertionError(f"PING failed after {name}")
    ctx.check("ping_after", ping_ok(srv.host, srv.port), "PING failed after missing CRLF")


@test(
    "malformed_oversized_bulk",
    checks=("over_redis_max", "overflow_bulk_len", "over_pulse_limit", "ping_after"),
    timeout=40,
)
def malformed_oversized_bulk(ctx):
    srv = ctx.start_target()
    cases = [
        ("over_redis_max", b"*1\r\n$536870913\r\n", False),
        ("overflow_bulk_len", b"*1\r\n$99999999999999999999\r\n", False),
        ("over_pulse_limit", b"*1\r\n$67108865\r\n", True),
    ]
    for name, payload, shut in cases:
        status, data = malformed_case(srv.host, srv.port, payload, shutdown_write=shut)
        # A bulk up to proto-max-bulk-len is accepted; the connection closes when the rest never comes.
        if name == "over_pulse_limit":
            ctx.check(name, status == "closed", f"status={status} data={data[:160]!r}")
        else:
            ctx.check(name, status in ("error", "closed"), f"status={status} data={data[:160]!r}")
        if not ping_ok(srv.host, srv.port):
            raise AssertionError(f"PING failed after {name}")
    ctx.check("ping_after", ping_ok(srv.host, srv.port), "PING failed after oversized bulk")


@test(
    "malformed_70k_line",
    checks=("inline_70k", "multibulk_70k", "ping_after"),
    timeout=40,
)
def malformed_70k_line(ctx):
    srv = ctx.start_target()
    cases = [
        ("inline_70k", b"PING " + b"A" * 70000),
        ("multibulk_70k", b"*" + b"1" * 70000),
    ]
    for name, payload in cases:
        status, data = malformed_case(srv.host, srv.port, payload, timeout=3.0)
        ctx.check(name, status in ("error", "closed"), f"status={status} data={data[:160]!r}")
        if not ping_ok(srv.host, srv.port):
            raise AssertionError(f"PING failed after {name}")
    ctx.check("ping_after", ping_ok(srv.host, srv.port), "PING failed after 70k line")


@test(
    "malformed_garbage_200_connections",
    checks=("all_200", "ping_after"),
    timeout=60,
)
def malformed_garbage_200_connections(ctx):
    srv = ctx.start_target()
    rng = random.Random(0x5EED)
    socks = []
    try:
        for i in range(200):
            n = rng.randint(1, 180)
            payload = bytes(rng.randrange(256) for _ in range(n))
            try:
                s = socket.create_connection((srv.host, srv.port), timeout=3.0)
            except OSError as e:
                raise AssertionError(f"connect {i} failed: {e}")
            s.settimeout(3.0)
            socks.append((s, payload))
        for i, (s, payload) in enumerate(socks):
            try:
                s.sendall(payload)
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            try:
                s.shutdown(socket.SHUT_WR)
            except OSError:
                pass
        bad = []
        for i, (s, _) in enumerate(socks):
            status, data = malformed_status(s, 3.0)
            if status not in ("error", "closed"):
                bad.append((i, status, data[:80]))
                if len(bad) >= 3:
                    break
        ctx.check("all_200", not bad, f"bad connections: {bad}")
    finally:
        for s, _ in socks:
            try:
                s.close()
            except OSError:
                pass
    ctx.check("ping_after", ping_ok(srv.host, srv.port), "PING failed after garbage connections")


@test(
    "malformed_disconnect_mid_request",
    checks=(
        "partial_set_value", "partial_bulk_data", "partial_arg",
        "partial_header", "partial_trailer", "partial_inline", "ping_after",
    ),
    timeout=40,
)
def malformed_disconnect_mid_request(ctx):
    srv = ctx.start_target()
    cases = [
        ("partial_set_value", b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$5\r\nab"),
        ("partial_bulk_data", b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$5\r\n"),
        ("partial_arg", b"*3\r\n$3\r\nSE"),
        ("partial_header", b"*"),
        ("partial_trailer", b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$5\r\nabcde"),
        ("partial_inline", b"SET foo bar"),
    ]
    for name, payload in cases:
        s = socket.create_connection((srv.host, srv.port), timeout=3.0)
        try:
            try:
                s.sendall(payload)
            except OSError:
                pass
        finally:
            s.close()
        if not ping_ok(srv.host, srv.port):
            raise AssertionError(f"PING failed after {name}")
        ctx.check(name, True)
    ctx.check("ping_after", True)


@test(
    "malformed_huge_bulk_rss",
    checks=("rss_bounded", "ping_after"),
    timeout=60,
)
def malformed_huge_bulk_rss(ctx):
    srv = ctx.start_target()
    pid = srv.proc.pid
    baseline = read_rss_bytes(pid)
    max_rss = baseline
    s = socket.create_connection((srv.host, srv.port), timeout=5.0)
    s.settimeout(2.0)
    try:
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        header = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$100000000\r\n"
        if PULSE_BIN:
            # A valid header under proto-max-bulk-len waits for its data without reserving it.
            status, data = malformed_case(srv.host, srv.port, header)
            ctx.check("rss_bounded", status == "timeout", f"status={status} data={data[:160]!r}")
        try:
            s.sendall(header)
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass
        chunk = b"x" * 65536
        for i in range(128):
            try:
                s.sendall(chunk)
            except (BrokenPipeError, ConnectionResetError, OSError):
                break
            if i % 8 == 7:
                try:
                    rss = read_rss_bytes(pid)
                except OSError:
                    break
                max_rss = max(max_rss, rss)
                time.sleep(0.002)
        try:
            max_rss = max(max_rss, read_rss_bytes(pid))
        except OSError:
            pass
    finally:
        s.close()
    limit = 128 * 65536 + RSS_MARGIN
    ctx.check(
        "rss_bounded",
        max_rss <= limit,
        f"max RSS {max_rss} > limit {limit} (baseline {baseline})",
    )
    ctx.check("ping_after", ping_ok(srv.host, srv.port), "PING failed after huge bulk dribble")


@test("guest_can_not_fill_memory", checks=("limits", "rss_bounded", "after_login"), timeout=60)
def guest_can_not_fill_memory(ctx):
    """With a password set, a client that hasn't logged in can't make the server keep much."""
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        expect_raw(c, ("CONFIG", "SET", "requirepass", "pw"), b"+OK\r\n")
    login = b"*2\r\n$4\r\nAUTH\r\n$2\r\npw\r\n"
    long = b"*2\r\n$3\r\nGET\r\n$16385\r\n" + b"x" * 16385 + b"\r\n"
    for payload, want in (
        (b"*11\r\n", b"-ERR Protocol error: unauthenticated multibulk length\r\n"),
        (long, b"-ERR Protocol error: unauthenticated bulk length\r\n"),
        (login + b"*1\r\n$5\r\nRESET\r\n" + long, b"+OK\r\n+RESET\r\n-ERR Protocol error: unauthenticated bulk length\r\n"),
    ):
        with socket.create_connection((srv.host, srv.port), timeout=5.0) as s:
            s.sendall(payload)
            got = b""
            try:
                while chunk := s.recv(4096):
                    got += chunk
            except ConnectionResetError:
                pass
        ctx.check("limits", got == want, f"{payload[:40]!r}: {got!r}")
    with socket.create_connection((srv.host, srv.port), timeout=5.0) as s:
        s.sendall(login + long)
        got = b""
        while len(got) < 10:
            got += s.recv(100)
        ctx.check("after_login", got == b"+OK\r\n$-1\r\n", f"got {got!r}")

    before = read_rss_bytes(srv.proc.pid)
    socks = []
    try:
        # One announces a long argument, the other sends short commands and reads no reply.
        for payload in (b"*2\r\n$3\r\nGET\r\n$60000000\r\n" + b"x" * 50_000_000, b"*1\r\n$4\r\nQUIP\r\n" * 3_000_000):
            s = socket.create_connection((srv.host, srv.port), timeout=1.0)
            socks.append(s)
            try:
                s.sendall(payload)
            except OSError:
                pass
        grown = read_rss_bytes(srv.proc.pid) - before
        ctx.check("rss_bounded", grown < 10_000_000, f"grew by {grown} bytes")
    finally:
        for s in socks:
            s.close()


@test("malformed_http_post", checks=("closed", "body_not_run"))
def malformed_http_post(ctx):
    """A web page can POST to localhost. The body must not run as commands."""
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "k", "v"), b"+OK\r\n")
    for head in (b"POST / HTTP/1.1\r\nHost: x\r\n\r\n", b"PUT / HTTP/1.1\r\nHost: x\r\n\r\n"):
        with socket.create_connection((srv.host, srv.port), timeout=5.0) as s:
            s.sendall(head + b"FLUSHDB\r\n")
            got = b""
            try:
                while chunk := s.recv(4096):
                    got += chunk
            except ConnectionResetError:
                pass
            except socket.timeout:
                raise AssertionError("connection stayed open")
            ctx.check("closed", b"+OK" not in got, f"got {got!r}")
    with ctx.conn(srv) as c:
        raw, _ = c.command("GET", "k")
        ctx.check("body_not_run", raw == reply_bulk(b"v"), f"got {raw!r}")


@test("protocol_pipeline_before_reading", checks=("sent", "replies"))
def protocol_pipeline_before_reading(ctx):
    """Many clients write the whole pipeline before they read any reply."""
    srv = ctx.start_target()
    n = 1_000_000
    value = b"m" * 100
    want = reply_bulk(value)
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "m", value), b"+OK\r\n")
    with socket.create_connection((srv.host, srv.port), timeout=10.0) as s:
        try:
            s.sendall(resp("GET", "m") * n)
        except socket.timeout:
            raise AssertionError("the server stopped reading")
        ctx.check("sent", True)
        left = n * len(want)
        tail = b""
        while left:
            chunk = s.recv(min(left, 1 << 20))
            if not chunk:
                break
            got = tail + chunk
            whole = len(got) // len(want)
            if got[:whole * len(want)] != want * whole:
                raise AssertionError("wrong reply")
            tail = got[whole * len(want):]
            left -= len(chunk)
        ctx.check("replies", left == 0, f"{left} bytes missing")


@test("memory_slow_reader", checks=("enough_replies", "rss_bounded"), pulse_only=True)
def memory_slow_reader(ctx):
    """Replies already sent must not pile up behind a backlog that never drains."""
    srv = ctx.start_target()
    value = b"x" * 10_000
    size = len(reply_bulk(value))
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "k", value), b"+OK\r\n")
    base = read_rss_bytes(srv.proc.pid)
    with socket.socket() as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)
        s.settimeout(10.0)
        s.connect((srv.host, srv.port))
        get = resp("GET", "k")
        s.sendall(get * 300)
        got = asked = 0
        end = time.monotonic() + 4
        while time.monotonic() < end:
            chunk = s.recv(size)
            if not chunk:
                raise AssertionError("the server closed the connection")
            got += len(chunk)
            due = got // size - asked
            if due > 0:
                s.sendall(get * due)
                asked += due
        grown = read_rss_bytes(srv.proc.pid) - base
    ctx.check("enough_replies", asked > 10_000, f"only {asked}")
    ctx.check("rss_bounded", grown < 16 << 20, f"grew {grown} bytes after {asked} replies")


@test("protocol_half_close", checks=("replies", "all_ran"), pulse_only=True)
def protocol_half_close(ctx):
    """A client may stop sending and still read. Every reply must arrive."""
    srv = ctx.start_target()
    value = b"x" * 10_000
    want = reply_bulk(value)
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "k", value), b"+OK\r\n")
    # 250 replies leave under 1 MiB unsent. 880 make the server pause the client.
    for gets in (200, 250, 880):
        with socket.socket() as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            s.settimeout(10.0)
            s.connect((srv.host, srv.port))
            for _ in range(gets):
                s.sendall(resp("GET", "k"))
            s.sendall(resp("INCR", f"n{gets}"))
            time.sleep(0.1)
            s.shutdown(socket.SHUT_WR)
            got = bytearray()
            while chunk := s.recv(1 << 16):
                got += chunk
        ctx.check("replies", bytes(got) == want * gets + b":1\r\n", f"{gets} GETs: got {len(got)} bytes")
        with ctx.conn(srv) as c:
            raw, _ = c.command("GET", f"n{gets}")
        ctx.check("all_ran", raw == reply_bulk(b"1"), f"got {raw!r}")


@test("protocol_read_ahead", checks=("load", "replies"))
def protocol_read_ahead(ctx):
    """Above 4096 keys, Pulse looks ahead in a pipeline. Requests it can't look into must still work."""
    srv = ctx.start_target()
    n = 6000
    with ctx.conn(srv) as c:
        c.send(b"".join(resp("SET", f"k{i}", f"v{i}") for i in range(n)))
        raw = c.read_exact(5 * n)
        ctx.check("load", raw == b"+OK\r\n" * n)
        reqs, want = [], []
        for i in range(0, 3000, 5):
            many = [f"f{i}-{j}" for j in range(12)]
            reqs += [
                resp("GET", f"k{i}"), resp("GET", f"none{i}"), f"GET k{i + 1}\r\n".encode(), b"*0\r\n",
                resp("PING"), resp("ECHO", "e" * 5000), resp("RPUSH", f"list{i}", *many), resp("DEL", f"k{i + 2}"),
                resp("GET", f"k{i + 2}"), resp("SET", f"k{i + 3}", "new"), resp("GET", f"k{i + 3}"), resp("GET", ""),
            ]
            want += [
                reply_bulk(f"v{i}".encode()), b"$-1\r\n", reply_bulk(f"v{i + 1}".encode()),
                b"+PONG\r\n", reply_bulk(b"e" * 5000), b":12\r\n", b":1\r\n",
                b"$-1\r\n", b"+OK\r\n", reply_bulk(b"new"), b"$-1\r\n",
            ]
        data, expect = b"".join(reqs), b"".join(want)
        sender = threading.Thread(target=lambda: [c.send(data[i:i + 7001]) for i in range(0, len(data), 7001)])
        sender.start()
        got = c.read_exact(len(expect))
        sender.join()
        ctx.check("replies", got == expect)


@test("memory_partial_request_after_pipeline", checks=("rss_bounded",), pulse_only=True)
def memory_partial_request_after_pipeline(ctx):
    """The start of an unfinished request must not keep a large input buffer alive."""
    srv = ctx.start_target()
    n = 1_000_000
    value = b"m" * 100
    size = len(reply_bulk(value))
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "m", value), b"+OK\r\n")
    payload = resp("GET", "m") * n + b"*1\r\n"
    socks = []
    base = read_rss_bytes(srv.proc.pid)
    try:
        for _ in range(4):
            s = socket.socket()
            socks.append(s)
            # A small window makes the replies back up, so the server buffers the pipeline.
            s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)
            s.settimeout(10.0)
            s.connect((srv.host, srv.port))
            s.sendall(payload)
            left = size * n
            while left:
                chunk = s.recv(min(left, 1 << 20))
                if not chunk:
                    raise AssertionError("the server closed the connection")
                left -= len(chunk)
        with ctx.conn(srv) as c:
            c.command("PING")
        grown = read_rss_bytes(srv.proc.pid) - base
    finally:
        for s in socks:
            s.close()
    ctx.check("rss_bounded", grown < 32 << 20, f"grew {grown} bytes")


@test("memory_many_arguments", checks=("rss_bounded",), pulse_only=True)
def memory_many_arguments(ctx):
    """An idle client must not keep the memory of a request with many arguments."""
    srv = ctx.start_target()
    base = read_rss_bytes(srv.proc.pid)
    payload = b"*1048576\r\n" + b"$0\r\n\r\n" * 1048576
    socks = []
    try:
        for _ in range(12):
            s = socket.create_connection((srv.host, srv.port), timeout=10.0)
            socks.append(s)
            s.sendall(payload)
            s.recv(1024)
        grown = read_rss_bytes(srv.proc.pid) - base
    finally:
        for s in socks:
            s.close()
    ctx.check("rss_bounded", grown < 48 << 20, f"grew {grown} bytes")


# ---------------------------------------------------------------------------
# Expiry tests


@test(
    "expiry_on_access",
    checks=("list_expire", "hash_expire"),
    timeout=20,
)
def expiry_on_access(ctx):
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "ex1", "v", "EX", "1"), b"+OK\r\n")
        expect_raw(c, ("SET", "px1", "v", "PX", "150"), b"+OK\r\n")
        expect_raw(c, ("SET", "exp1", "v"), b"+OK\r\n")
        expect_raw(c, ("EXPIRE", "exp1", "1"), b":1\r\n")
        expect_raw(c, ("LPUSH", "el1", "x"), b":1\r\n")
        expect_raw(c, ("EXPIRE", "el1", "1"), b":1\r\n")
        expect_raw(c, ("HSET", "eh1", "f", "v"), b":1\r\n")
        expect_raw(c, ("EXPIRE", "eh1", "1"), b":1\r\n")
        expect_raw(c, ("GET", "ex1"), reply_bulk(b"v"))
        expect_raw(c, ("GET", "exp1"), reply_bulk(b"v"))
        expect_raw(c, ("GET", "px1"), reply_bulk(b"v"))

        time.sleep(0.3)
        expect_raw(c, ("GET", "px1"), b"$-1\r\n")
        expect_raw(c, ("EXISTS", "px1"), b":0\r\n")
        expect_raw(c, ("TTL", "px1"), b":-2\r\n")

        time.sleep(1.2)
        expect_raw(c, ("GET", "ex1"), b"$-1\r\n")
        expect_raw(c, ("EXISTS", "ex1"), b":0\r\n")
        expect_raw(c, ("TTL", "ex1"), b":-2\r\n")
        expect_raw(c, ("GET", "exp1"), b"$-1\r\n")
        expect_raw(c, ("EXISTS", "exp1"), b":0\r\n")
        expect_raw(c, ("TTL", "exp1"), b":-2\r\n")

        raw = expect_raw(c, ("LPUSH", "el1", "y"), b":1\r\n")
        raw2 = expect_raw(c, ("LRANGE", "el1", "0", "-1"), b"*1\r\n$1\r\ny\r\n")
        ctx.check("list_expire", raw == b":1\r\n" and raw2 == b"*1\r\n$1\r\ny\r\n")
        raw = expect_raw(c, ("HSET", "eh1", "f2", "v2"), b":1\r\n")
        raw2 = expect_raw(c, ("HGET", "eh1", "f"), b"$-1\r\n")
        _, val = c.command("HGETALL", "eh1")
        ctx.check(
            "hash_expire",
            raw == b":1\r\n" and raw2 == b"$-1\r\n" and hash_set(val) == {(b"f2", b"v2")},
            f"hgetall={val!r}",
        )


@test(
    "expiry_sweep",
    checks=("dbsize_zero", "within_deadline"),
    timeout=20,
    alone=True,
)
def expiry_sweep(ctx):
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "sv1", "v", "PX", "100"), b"+OK\r\n")
        expect_raw(c, ("SET", "sv2", "v", "PX", "150"), b"+OK\r\n")
        expect_raw(c, ("SET", "sv3", "v", "PX", "250"), b"+OK\r\n")
        expect_raw(c, ("LPUSH", "sl1", "a"), b":1\r\n")
        expect_raw(c, ("EXPIRE", "sl1", "1"), b":1\r\n")
        expect_raw(c, ("HSET", "sh1", "f", "v"), b":1\r\n")
        expect_raw(c, ("EXPIRE", "sh1", "1"), b":1\r\n")
        expect_raw(c, ("DBSIZE",), reply_int(5))
        deadline = 5.0
        t0 = time.monotonic()
        last = reply_int(5)
        while time.monotonic() - t0 < deadline:
            raw, _ = c.command("DBSIZE")
            last = raw
            if raw == b":0\r\n":
                break
            time.sleep(0.05)
        elapsed = time.monotonic() - t0
        ctx.check("dbsize_zero", last == b":0\r\n", f"last DBSIZE {last!r} after {elapsed:.2f}s")
        ctx.check("within_deadline", elapsed < deadline, f"took {elapsed:.2f}s")


@test(
    "expiry_cancel",
    checks=(),
    timeout=20,
)
def expiry_cancel(ctx):
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "cp", "v", "EX", "1"), b"+OK\r\n")
        expect_raw(c, ("SET", "cs", "v", "PX", "150"), b"+OK\r\n")
        expect_raw(c, ("SET", "cx", "v", "PX", "150"), b"+OK\r\n")
        expect_raw(c, ("PERSIST", "cp"), b":1\r\n")
        expect_raw(c, ("TTL", "cp"), b":-1\r\n")
        expect_raw(c, ("SET", "cs", "v2"), b"+OK\r\n")
        expect_raw(c, ("TTL", "cs"), b":-1\r\n")
        expect_raw(c, ("SET", "cx", "v3", "XX"), b"+OK\r\n")
        expect_raw(c, ("TTL", "cx"), b":-1\r\n")
        time.sleep(1.2)
        expect_raw(c, ("GET", "cp"), reply_bulk(b"v"))
        expect_raw(c, ("GET", "cs"), reply_bulk(b"v2"))
        expect_raw(c, ("GET", "cx"), reply_bulk(b"v3"))


# ---------------------------------------------------------------------------
# Concurrency test


@test(
    "concurrency_100_clients",
    checks=("all_finished", "all_replies", "incr_sequences", "final_counters", "dbsize"),
    timeout=150,
)
def concurrency_100_clients(ctx):
    srv = ctx.start_target()
    clients = 100
    rounds = 50
    errors = [None] * clients
    incr_results = [[[] for _ in range(clients)] for _ in range(4)]
    barrier = threading.Barrier(clients)

    def worker(i):
        try:
            c = Conn(srv.host, srv.port, timeout=30.0)
            cmds = []
            expected = []
            own_str = f"own_str_{i}".encode()
            own_list = f"own_list_{i}".encode()
            own_hash = f"own_hash_{i}".encode()
            for r in range(rounds):
                sval = f"v{i}_{r}".encode()
                cmds.append(("SET", own_str, sval))
                expected.append(("raw", b"+OK\r\n"))
                cmds.append(("GET", own_str))
                expected.append(("raw", reply_bulk(sval)))
                cmds.append(("LPUSH", own_list, f"item_{r}".encode()))
                expected.append(("raw", reply_int(r + 1)))
                cmds.append(("HSET", own_hash, f"f{r}".encode(), f"hv{i}_{r}".encode()))
                expected.append(("raw", reply_int(1)))
                ctr = r % 4
                cmds.append(("INCR", f"shared_{ctr}".encode()))
                expected.append(("incr", ctr))
            payload = b"".join(resp(*args) for args in cmds)
            try:
                barrier.wait(timeout=20)
            except threading.BrokenBarrierError:
                raise AssertionError("barrier broken before start")
            c.send(payload)
            for kind, val in expected:
                raw, parsed = c.read_reply_raw()
                if kind == "raw":
                    if raw != val:
                        raise AssertionError(f"client {i}: expected {val!r}, got {raw!r}")
                else:
                    pkind, pval = parsed
                    if pkind != b":" or pval is None:
                        raise AssertionError(f"client {i}: bad INCR reply {raw!r}")
                    try:
                        n = int(pval)
                    except ValueError:
                        raise AssertionError(f"client {i}: INCR reply not int {raw!r}")
                    incr_results[val][i].append(n)
            c.close()
        except BaseException as e:
            errors[i] = repr(e)
            barrier.abort()

    threads = []
    for i in range(clients):
        t = threading.Thread(target=worker, args=(i,), name=f"client-{i}", daemon=True)
        threads.append(t)
        t.start()
    for t in threads:
        t.join(timeout=45)
    alive = [t.name for t in threads if t.is_alive()]
    ctx.check("all_finished", not alive, f"unfinished threads: {alive[:10]}")
    first_err = next((e for e in errors if e is not None), None)
    ctx.check("all_replies", first_err is None, f"first error: {first_err}")

    per_counter_totals = [0] * 4
    seq_ok = True
    seq_detail = ""
    for ctr in range(4):
        values = []
        for i in range(clients):
            values.extend(incr_results[ctr][i])
        values.sort()
        total = len(values)
        per_counter_totals[ctr] = total
        expected_values = list(range(1, total + 1))
        if values != expected_values:
            seq_ok = False
            seq_detail = f"counter {ctr}: got {len(values)} values, sorted head={values[:5]} tail={values[-5:]}"
            break
    ctx.check("incr_sequences", seq_ok, seq_detail)

    with ctx.conn(srv) as c:
        finals = {}
        for ctr in range(4):
            raw, _ = c.command("GET", f"shared_{ctr}")
            finals[ctr] = raw
        dbsize_raw, _ = c.command("DBSIZE")
    counters_ok = all(
        finals[ctr] == reply_bulk(str(per_counter_totals[ctr]).encode())
        for ctr in range(4)
    )
    ctx.check(
        "final_counters",
        counters_ok,
        f"finals={finals!r} totals={per_counter_totals!r}",
    )
    ctx.check("dbsize", dbsize_raw == reply_int(clients * 3 + 4), f"got {dbsize_raw!r}")


# ---------------------------------------------------------------------------
# AOF tests (Pulse only)


def split_resp_requests(data):
    spans = []
    pos = 0
    n = len(data)
    while pos < n:
        if data[pos:pos + 1] != b"*":
            raise AssertionError(f"non-multibulk AOF byte at {pos}: {data[pos:pos+20]!r}")
        start = pos
        nl = data.find(b"\r\n", pos)
        if nl == -1:
            raise AssertionError("truncated multibulk header")
        try:
            argc = int(data[pos + 1:nl])
        except ValueError:
            raise AssertionError(f"bad multibulk header at {pos}")
        pos = nl + 2
        for _ in range(argc):
            if data[pos:pos + 1] != b"$":
                raise AssertionError(f"expected bulk at {pos}: {data[pos:pos+20]!r}")
            nl = data.find(b"\r\n", pos)
            if nl == -1:
                raise AssertionError("truncated bulk header")
            try:
                blen = int(data[pos + 1:nl])
            except ValueError:
                raise AssertionError(f"bad bulk header at {pos}")
            pos = nl + 2 + blen + 2
            if pos > n:
                raise AssertionError("truncated bulk body")
        spans.append((start, pos))
    return spans


def pulse_expect_exit(ctx, args, timeout=5.0):
    try:
        p = subprocess.run(
            [PULSE_BIN] + args,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            stdin=subprocess.DEVNULL,
            cwd=ctx.tmpdir,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired:
        raise AssertionError(f"pulse {' '.join(args)} did not exit within {timeout}s")
    return p.returncode, p.stdout, p.stderr


def _c_ttl(conn, key):
    raw, _ = conn.command("TTL", key)
    return parse_int_reply(raw)


@test(
    "aof_sigint_restart",
    checks=("sigint_exit", "expiry", "hashes"),
    pulse_only=True,
    timeout=40,
)
def aof_sigint_restart(ctx):
    path = os.path.join(ctx.tmpdir, "sigint.aof")
    srv = ctx.start_pulse(aof=path)
    bval = b"\xff\x00\r\nbinary"
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "s", "hello"), b"+OK\r\n")
        expect_raw(c, ("SET", "bin", bval), b"+OK\r\n")
        expect_raw(c, ("SET", "exp", "v", "PX", "600000"), b"+OK\r\n")
        expect_raw(c, ("RPUSH", "list", "a", "b", "c"), b":3\r\n")
        expect_raw(c, ("LPUSH", "elist", "x"), b":1\r\n")
        expect_raw(c, ("EXPIRE", "elist", "100000"), b":1\r\n")
        expect_raw(c, ("HSET", "hash", "f1", "v1", "f2", "v2"), b":2\r\n")
        expect_raw(c, ("HSET", "hash", "f3", "v3"), b":1\r\n")
        expect_raw(c, ("HSET", "ehash", "f", "v"), b":1\r\n")
        expect_raw(c, ("EXPIRE", "ehash", "100000"), b":1\r\n")
        expect_raw(c, ("SET", "gone", "v"), b"+OK\r\n")
        expect_raw(c, ("DEL", "gone"), b":1\r\n")
        expect_raw(c, ("SET", "overwrite", "old"), b"+OK\r\n")
        expect_raw(c, ("SET", "overwrite", "new"), b"+OK\r\n")
    rc, elapsed = srv.signal_and_wait(signal.SIGINT, 3.0)
    ctx.check("sigint_exit", rc == 0, f"rc={rc} elapsed={elapsed:.2f}")

    srv2 = ctx.start_pulse(aof=path)
    with ctx.conn(srv2) as c:
        expect_raw(c, ("GET", "s"), reply_bulk(b"hello"))
        expect_raw(c, ("GET", "bin"), reply_bulk(bval))
        expect_raw(c, ("GET", "overwrite"), reply_bulk(b"new"))
        expect_raw(c, ("EXISTS", "gone"), b":0\r\n")
        end = _c_ttl(c, "exp")
        elist_ttl = _c_ttl(c, "elist")
        ehash_ttl = _c_ttl(c, "ehash")
        s_ttl = _c_ttl(c, "s")
        ctx.check(
            "expiry",
            (580 <= end <= 600) and (95000 <= elist_ttl <= 100000)
            and (95000 <= ehash_ttl <= 100000) and s_ttl == -1,
            f"exp={end} elist={elist_ttl} ehash={ehash_ttl} s={s_ttl}",
        )
        expect_raw(c, ("LRANGE", "list", "0", "-1"), b"*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n")
        expect_raw(c, ("LRANGE", "elist", "0", "-1"), b"*1\r\n$1\r\nx\r\n")
        _, hv = c.command("HGETALL", "hash")
        _, ehv = c.command("HGETALL", "ehash")
        ctx.check(
            "hashes",
            hash_set(hv) == {(b"f1", b"v1"), (b"f2", b"v2"), (b"f3", b"v3")}
            and hash_set(ehv) == {(b"f", b"v")},
            f"hash={hv!r} ehash={ehv!r}",
        )
        expect_raw(c, ("DBSIZE",), b":8\r\n")


@test(
    "aof_sigkill_restart",
    checks=("killed", "hash", "expiry"),
    pulse_only=True,
    timeout=40,
)
def aof_sigkill_restart(ctx):
    path = os.path.join(ctx.tmpdir, "sigkill.aof")
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "s1", "v1"), b"+OK\r\n")
        expect_raw(c, ("SET", "s2", "v2", "PX", "600000"), b"+OK\r\n")
        expect_raw(c, ("INCR", "counter"), b":1\r\n")
        expect_raw(c, ("INCR", "counter"), b":2\r\n")
        expect_raw(c, ("LPUSH", "list", "a"), b":1\r\n")
        expect_raw(c, ("RPUSH", "list", "b"), b":2\r\n")
        expect_raw(c, ("HSET", "hash", "f", "v"), b":1\r\n")
        expect_raw(c, ("SET", "delme", "v"), b"+OK\r\n")
        expect_raw(c, ("DEL", "delme"), b":1\r\n")
        expect_raw(c, ("LPUSH", "elist", "x"), b":1\r\n")
        expect_raw(c, ("EXPIRE", "elist", "100000"), b":1\r\n")
    rc, _ = srv.signal_and_wait(signal.SIGKILL, 3.0)
    ctx.check("killed", rc == -signal.SIGKILL, f"rc={rc}")

    srv2 = ctx.start_pulse(aof=path)
    with ctx.conn(srv2) as c:
        expect_raw(c, ("GET", "s1"), reply_bulk(b"v1"))
        expect_raw(c, ("GET", "s2"), reply_bulk(b"v2"))
        expect_raw(c, ("EXISTS", "delme"), b":0\r\n")
        expect_raw(c, ("GET", "counter"), reply_bulk(b"2"))
        expect_raw(c, ("LRANGE", "list", "0", "-1"), b"*2\r\n$1\r\na\r\n$1\r\nb\r\n")
        _, hv = c.command("HGETALL", "hash")
        ctx.check("hash", hash_set(hv) == {(b"f", b"v")}, f"got {hv!r}")
        t2 = _c_ttl(c, "s2")
        te = _c_ttl(c, "elist")
        ctx.check("expiry", 580 <= t2 <= 600 and 95000 <= te <= 100000, f"s2={t2} elist={te}")


@test(
    "aof_expire_while_down",
    checks=("dbsize_one",),
    pulse_only=True,
    timeout=40,
    alone=True,
)
def aof_expire_while_down(ctx):
    path = os.path.join(ctx.tmpdir, "expire-down.aof")
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "alive", "v"), b"+OK\r\n")
        expect_raw(c, ("SET", "soon", "v", "PX", "300"), b"+OK\r\n")
        expect_raw(c, ("SET", "soon2", "v", "EX", "1"), b"+OK\r\n")
        expect_raw(c, ("LPUSH", "elist", "x"), b":1\r\n")
        expect_raw(c, ("EXPIRE", "elist", "1"), b":1\r\n")
        expect_raw(c, ("HSET", "ehash", "f", "v"), b":1\r\n")
        expect_raw(c, ("EXPIRE", "ehash", "1"), b":1\r\n")
    srv.stop(timeout=3)
    time.sleep(1.4)
    srv2 = ctx.start_pulse(aof=path)
    with ctx.conn(srv2) as c:
        expect_raw(c, ("GET", "soon"), b"$-1\r\n")
        expect_raw(c, ("GET", "soon2"), b"$-1\r\n")
        expect_raw(c, ("LRANGE", "elist", "0", "-1"), b"*0\r\n")
        expect_raw(c, ("HGETALL", "ehash"), b"*0\r\n")
        expect_raw(c, ("GET", "alive"), reply_bulk(b"v"))
        deadline = 4.0
        t0 = time.monotonic()
        last = b""
        while time.monotonic() - t0 < deadline:
            last, _ = c.command("DBSIZE")
            if last == b":1\r\n":
                break
            time.sleep(0.05)
        ctx.check("dbsize_one", last == b":1\r\n", f"last={last!r}")


@test(
    "aof_cut_short_tail",
    checks=("file_truncated",),
    pulse_only=True,
    timeout=40,
)
def aof_cut_short_tail(ctx):
    path = os.path.join(ctx.tmpdir, "cut.aof")
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "a", "1"), b"+OK\r\n")
        expect_raw(c, ("SET", "b", "2"), b"+OK\r\n")
        expect_raw(c, ("LPUSH", "l", "x"), b":1\r\n")
    rc, _ = srv.signal_and_wait(signal.SIGINT, 3.0)
    if rc != 0:
        raise AssertionError(f"initial SIGINT rc={rc}")
    with open(path, "rb") as f:
        orig = f.read()
    spans = split_resp_requests(orig)
    if len(spans) < 3:
        raise AssertionError(f"expected 3 AOF requests, got {len(spans)} in {orig!r}")
    last_start = spans[-1][0]
    cut_at = last_start + max(1, (spans[-1][1] - last_start) // 2)
    with open(path, "r+b") as f:
        f.truncate(cut_at)
    expected_prefix = orig[:last_start]

    srv2 = ctx.start_pulse(aof=path)
    with ctx.conn(srv2) as c:
        expect_raw(c, ("GET", "a"), reply_bulk(b"1"))
        expect_raw(c, ("GET", "b"), reply_bulk(b"2"))
        expect_raw(c, ("LRANGE", "l", "0", "-1"), b"*0\r\n")
        expect_raw(c, ("LPOP", "l"), b"$-1\r\n")
    with open(path, "rb") as f:
        now = f.read()
    ctx.check(
        "file_truncated",
        now == expected_prefix,
        f"file is {len(now)} bytes, expected {len(expected_prefix)}",
    )
    with ctx.conn(srv2) as c:
        expect_raw(c, ("SET", "c", "3"), b"+OK\r\n")
    rc, _ = srv2.signal_and_wait(signal.SIGINT, 3.0)
    if rc != 0:
        raise AssertionError(f"second SIGINT rc={rc}")
    srv3 = ctx.start_pulse(aof=path)
    with ctx.conn(srv3) as c:
        expect_raw(c, ("GET", "a"), reply_bulk(b"1"))
        expect_raw(c, ("GET", "b"), reply_bulk(b"2"))
        expect_raw(c, ("GET", "c"), reply_bulk(b"3"))


@test(
    "aof_corrupt_middle",
    checks=("nonzero_exit", "message", "file_unchanged"),
    pulse_only=True,
    timeout=30,
)
def aof_corrupt_middle(ctx):
    path = os.path.join(ctx.tmpdir, "corrupt.aof")
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "a", "1"), b"+OK\r\n")
        expect_raw(c, ("SET", "b", "2"), b"+OK\r\n")
        expect_raw(c, ("SET", "c", "3"), b"+OK\r\n")
    srv.stop(timeout=3)
    with open(path, "rb") as f:
        orig = f.read()
    spans = split_resp_requests(orig)
    if len(spans) < 3:
        raise AssertionError(f"expected 3 AOF requests, got {len(spans)}")
    corrupted = bytearray(orig)
    corrupt_at = spans[1][0] + 1
    corrupted[corrupt_at] = ord("x")
    corrupted = bytes(corrupted)
    with open(path, "wb") as f:
        f.write(corrupted)
    rc, out, err = pulse_expect_exit(
        ctx,
        ["--host", "127.0.0.1", "--port", str(free_port()), "--aof", path],
        timeout=5.0,
    )
    ctx.check("nonzero_exit", rc != 0, f"rc={rc} stderr={err!r}")
    ctx.check("message", bool(err.strip()), f"stderr empty, stdout={out!r}")
    with open(path, "rb") as f:
        after = f.read()
    ctx.check("file_unchanged", after == corrupted, f"{len(after)} bytes vs {len(corrupted)}")


@test("aof_unreadable_directory", checks=("starts",), pulse_only=True)
def aof_unreadable_directory(ctx):
    """Appending needs no permission to list the directory."""
    d = os.path.join(ctx.tmpdir, "noread")
    os.mkdir(d)
    os.chmod(d, 0o300)
    try:
        srv = ctx.start_pulse(aof=os.path.join(d, "a.aof"))
        ctx.check("starts", ping_ok(srv.host, srv.port))
    finally:
        os.chmod(d, 0o700)


@test("aof_locked", checks=("refused", "waits"), pulse_only=True, timeout=60)
def aof_locked(ctx):
    """A log that another process has locked is refused, unless that process lets go of it soon."""
    path = os.path.join(ctx.tmpdir, "locked.aof")
    with open(path, "wb") as f:
        f.write(resp("SET", "k", "v"))
        f.flush()
        fcntl.flock(f, fcntl.LOCK_EX)
        rc, _, err = pulse_expect_exit(ctx, ["--port", str(free_port()), "--aof", path], timeout=10.0)
        ctx.check("refused", rc == 1 and "Resource temporarily unavailable" in str(err), f"rc={rc} {err!r}")
        release = threading.Timer(0.3, fcntl.flock, (f, fcntl.LOCK_UN))
        release.start()
        srv = ctx.start_pulse(aof=path)
        release.join()
        with ctx.conn(srv) as c:
            ctx.check("waits", c.command("GET", "k")[0] == b"$1\r\nv\r\n", "not loaded")


@test("aof_of_redis", checks=("refused", "untouched", "moved"), pulse_only=True, timeout=60)
def aof_of_redis(ctx):
    """Pulse doesn't start empty next to Redis's append-only files, and takes the data over from a snapshot."""
    d = os.path.join(ctx.tmpdir, "fromredis")
    os.mkdir(d)
    port = free_port()
    redis = subprocess.Popen([REDIS_SERVER, "--port", str(port), "--dir", d, "--appendonly", "yes", "--save", ""],
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        wait_until(lambda: raw_answers("127.0.0.1", port))
        with Conn("127.0.0.1", port) as c:
            expect_raw(c, ("SET", "k", "v"), b"+OK\r\n")
            expect_raw(c, ("SAVE",), b"+OK\r\n")
    finally:
        redis.terminate()
        redis.wait()
    files = sorted(os.listdir(os.path.join(d, "appendonlydir")))
    args = ["--port", str(free_port()), "--dir", d, "--appendonly", "yes"]
    rc, _, err = pulse_expect_exit(ctx, args, timeout=5.0)
    ctx.check("refused", rc == 1 and "appendonly.aof.manifest belongs to an append-only file of Redis" in str(err), f"rc={rc} {err!r}")
    ctx.check("untouched", sorted(os.listdir(os.path.join(d, "appendonlydir"))) == files, "files changed")
    srv = ctx.start_pulse(extra_args=["--dir", d, "--appendonly", "yes", "--appenddirname", "pulselog"])
    with ctx.conn(srv) as c:
        expect_raw(c, ("GET", "k"), b"$1\r\nv\r\n", "not taken over from dump.rdb")
        ctx.check("moved", os.path.getsize(os.path.join(d, "pulselog", "appendonly.aof")) > 0)


@test(
    "aof_second_server_fails",
    checks=("second_fails", "first_alive"),
    pulse_only=True,
    timeout=40,
)
def aof_second_server_fails(ctx):
    path = os.path.join(ctx.tmpdir, "locked.aof")
    first = ctx.start_pulse(aof=path)
    with ctx.conn(first) as c:
        expect_raw(c, ("SET", "k", "v"), b"+OK\r\n")
    rc, out, err = pulse_expect_exit(
        ctx,
        ["--host", "127.0.0.1", "--port", str(free_port()), "--aof", path],
        timeout=5.0,
    )
    ctx.check("second_fails", rc != 0, f"rc={rc} stderr={err!r}")
    ctx.check("first_alive", ping_ok(first.host, first.port), "first server stopped answering")
    rc1, _ = first.signal_and_wait(signal.SIGINT, 3.0)
    if rc1 != 0:
        raise AssertionError(f"first SIGINT rc={rc1}")
    again = ctx.start_pulse(aof=path)
    with ctx.conn(again) as c:
        expect_raw(c, ("GET", "k"), reply_bulk(b"v"))


@test(
    "aof_runtime_and_settings",
    checks=("off", "on", "file", "restart", "custom", "rewrite"),
    pulse_only=True,
    timeout=60,
)
def aof_runtime_and_settings(ctx):
    """appendonly, appendfilename and appenddirname work from settings, and at runtime."""
    d = os.path.join(ctx.tmpdir, "runtime-aof")
    os.mkdir(d)
    srv = ctx.start_pulse(extra_args=in_dir(d))
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "a", "1"), b"+OK\r\n")
        ctx.check("off", persistence_info(c)["aof_enabled"] == "0")
        expect_raw(c, ("CONFIG", "SET", "appendonly", "yes"), b"+OK\r\n")
        path = os.path.join(d, "appendonlydir", "appendonly.aof")
        ctx.check("on", persistence_info(c)["aof_enabled"] == "1")
        ctx.check("file", os.path.isfile(path), repr(os.listdir(d)))
        expect_raw(c, ("SET", "b", "2"), b"+OK\r\n")
        expect_raw(c, ("CONFIG", "SET", "appendonly", "no"), b"+OK\r\n")
        ctx.check("on", persistence_info(c)["aof_enabled"] == "0")
        expect_raw(c, ("SET", "c", "3"), b"+OK\r\n")
        expect_raw(c, ("CONFIG", "SET", "appendonly", "yes"), b"+OK\r\n")
        expect_raw(c, ("SET", "dd", "4"), b"+OK\r\n")
    srv.signal_and_wait(signal.SIGTERM, 3.0)
    srv2 = ctx.start_pulse(extra_args=in_dir(d, "--appendonly", "yes"))
    with ctx.conn(srv2) as c:
        for key, val in ((b"a", b"1"), (b"b", b"2"), (b"c", b"3"), (b"dd", b"4")):
            expect_raw(c, ("GET", key), reply_bulk(val))
        ctx.check("restart", persistence_info(c)["aof_enabled"] == "1")
    srv2.signal_and_wait(signal.SIGTERM, 3.0)

    d2 = os.path.join(ctx.tmpdir, "named-aof")
    os.mkdir(d2)
    flags = in_dir(d2, "--appendonly", "yes", "--appendfilename", "custom.log", "--appenddirname", "logs")
    srv = ctx.start_pulse(extra_args=flags)
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "k", "v"), b"+OK\r\n")
    srv.signal_and_wait(signal.SIGTERM, 3.0)
    ctx.check("custom", os.path.isfile(os.path.join(d2, "logs", "custom.log")), repr(os.listdir(d2)))
    srv = ctx.start_pulse(extra_args=flags)
    with ctx.conn(srv) as c:
        expect_raw(c, ("GET", "k"), reply_bulk(b"v"))
    srv.signal_and_wait(signal.SIGTERM, 3.0)

    d3 = os.path.join(ctx.tmpdir, "rewrite-no-aof")
    os.mkdir(d3)
    srv = ctx.start_pulse(extra_args=in_dir(d3))
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "k", "v"), b"+OK\r\n")
        expect_raw(c, ("BGREWRITEAOF",), b"+Background append only file rewriting started\r\n")
        target = os.path.join(d3, "appendonlydir", "appendonly.aof")
        ctx.check("rewrite", wait_until(lambda: os.path.exists(target) and persistence_info(c)["aof_rewrite_in_progress"] == "0", 10.0))
    srv.signal_and_wait(signal.SIGTERM, 3.0)
    srv = ctx.start_pulse(extra_args=in_dir(d3, "--appendonly", "yes"))
    with ctx.conn(srv) as c:
        expect_raw(c, ("GET", "k"), reply_bulk(b"v"))
    srv.signal_and_wait(signal.SIGTERM, 3.0)


@test(
    "aof_transaction_atomic",
    checks=("marked", "complete", "cut_mid", "cut_exec"),
    pulse_only=True,
    timeout=60,
)
def aof_transaction_atomic(ctx):
    """A transaction in the log is replayed whole, or dropped whole when a crash cuts its end."""
    d = os.path.join(ctx.tmpdir, "tx-aof")
    os.mkdir(d)
    path = os.path.join(d, "a.aof")
    srv = ctx.start_pulse(aof=path, extra_args=in_dir(d))
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "pre", "yes"), b"+OK\r\n")
        expect_raw(c, ("MULTI",), b"+OK\r\n")
        expect_raw(c, ("SET", "tx", "value"), b"+QUEUED\r\n")
        expect_raw(c, ("INCR", "count"), b"+QUEUED\r\n")
        expect_raw(c, ("EXEC",), b"*2\r\n+OK\r\n:1\r\n")
    srv.signal_and_wait(signal.SIGTERM, 3.0)
    with open(path, "rb") as f:
        orig = f.read()
    spans = split_resp_requests(orig)
    multi = [i for i, (a, b) in enumerate(spans) if orig[a:b].startswith(b"*1\r\n$5\r\nMULTI\r\n")]
    ctx.check("marked", len(multi) == 1 and multi[0] + 3 < len(spans))
    i = multi[0]
    ctx.check("marked", orig[spans[i + 1][0]:spans[i + 1][1]].startswith(b"*3\r\n$3\r\nSET\r\n"))
    ctx.check("marked", orig[spans[i + 3][0]:spans[i + 3][1]].startswith(b"*1\r\n$4\r\nEXEC\r\n"))

    # A complete file has the whole transaction.
    full = os.path.join(d, "full.aof")
    with open(full, "wb") as f:
        f.write(orig)
    srv = ctx.start_pulse(aof=full, extra_args=in_dir(d))
    with ctx.conn(srv) as c:
        expect_raw(c, ("GET", "pre"), reply_bulk(b"yes"))
        expect_raw(c, ("GET", "tx"), reply_bulk(b"value"))
        ctx.check("complete", c.command("GET", "count")[0] == b"$1\r\n1\r\n")
    srv.signal_and_wait(signal.SIGTERM, 3.0)

    # Cut after the first command of the transaction, and in the middle of EXEC.
    for check, cut in (("cut_mid", spans[i + 2][0]), ("cut_exec", spans[i + 3][0] + 3)):
        cut_path = os.path.join(d, f"{check}.aof")
        with open(cut_path, "wb") as f:
            f.write(orig[:cut])
        srv = ctx.start_pulse(aof=cut_path, extra_args=in_dir(d))
        with ctx.conn(srv) as c:
            expect_raw(c, ("GET", "pre"), reply_bulk(b"yes"))
            expect_raw(c, ("GET", "tx"), b"$-1\r\n")
            expect_raw(c, ("GET", "count"), b"$-1\r\n")
            expect_raw(c, ("SET", "after", "ok"), b"+OK\r\n")
            ctx.check(check, os.path.getsize(cut_path) > spans[i][0])
        srv.signal_and_wait(signal.SIGTERM, 3.0)
        with open(cut_path, "rb") as f:
            data = f.read()
        ctx.check(check, data.startswith(orig[:spans[i][0]]), f"transaction start at {spans[i][0]}")
        ctx.check(check, not any(b"SET\r\nafter" in data[a:b] for a, b in split_resp_requests(data)[len(split_resp_requests(orig[:spans[i][0]])):]))
        srv = ctx.start_pulse(aof=cut_path, extra_args=in_dir(d))
        with ctx.conn(srv) as c:
            expect_raw(c, ("GET", "pre"), reply_bulk(b"yes"))
            expect_raw(c, ("GET", "tx"), b"$-1\r\n")
            expect_raw(c, ("GET", "after"), reply_bulk(b"ok"))
        srv.signal_and_wait(signal.SIGTERM, 3.0)


@test(
    "backup_online",
    checks=("idle", "incrementing", "sealed", "restore", "redis_reads", "redis_makes", "cleanup", "aborted", "ttl", "errors"),
    pulse_only=True,
    timeout=90,
)
def backup_online(ctx):
    """BACKUP makes a restorable base plus increment, seals it, and cleans up."""
    d = os.path.join(ctx.tmpdir, "backup-test")
    os.mkdir(d)

    def state_of(c):
        raw, _ = c.command("BACKUP", "STATUS")
        for name in (b"idle", b"pending", b"snapshotting", b"incrementing", b"sealed", b"failed"):
            if b"$%d\r\n%s\r\n" % (len(name), name) in raw:
                return name.decode()
        raise AssertionError(f"no state in {raw!r}")

    def paths_of(c):
        _, parsed = c.command("BACKUP", "LIST")
        return [p[1].decode() if isinstance(p, tuple) else p.decode() for p in (parsed[1] or [])]

    srv = ctx.start_pulse(extra_args=in_dir(d))
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "k0", "v0"), b"+OK\r\n")
        expect_raw(c, ("ARSET", "arr", "0", "one", "two", "3.5"), b":3\r\n")
        ctx.check("idle", state_of(c) == "idle" and paths_of(c) == [])
        ctx.check("errors", c.command("BACKUP", "SEAL")[0] == b"-ERR No backup ready to seal (must be in the incrementing state)\r\n")
        ctx.check("errors", c.command("BACKUP", "ABORT")[0] == b"-ERR No backup in progress\r\n")
        expect_raw(c, ("BACKUP", "START"), b"+OK\r\n")
        ctx.check("errors", c.command("BACKUP", "START")[0] == b"-ERR A backup is already in progress, ABORT it first\r\n")
        ctx.check("incrementing", wait_until(lambda: state_of(c) == "incrementing", 10.0))
        ctx.check("incrementing", persistence_info(c)["backup_in_progress"] == "1")
        base_paths = paths_of(c)
        ctx.check("incrementing", len(base_paths) == 1 and os.path.isabs(base_paths[0]) and os.path.isfile(base_paths[0]), repr(base_paths))
        ctx.check("errors", c.command("BACKUP", "CLEANUP")[0] == b"-ERR Backup is in progress\r\n")
        expect_raw(c, ("SET", "k1", "v1"), b"+OK\r\n")
        expect_raw(c, ("ARMSET", "arr", "10", "ten"), b":1\r\n")
        expect_raw(c, ("MULTI",), b"+OK\r\n")
        expect_raw(c, ("SET", "k2", "v2"), b"+QUEUED\r\n")
        expect_raw(c, ("INCR", "n"), b"+QUEUED\r\n")
        expect_raw(c, ("EXEC",), b"*2\r\n+OK\r\n:1\r\n")
        expect_raw(c, ("BACKUP", "SEAL"), b"+OK\r\n")
        ctx.check("sealed", state_of(c) == "sealed" and persistence_info(c)["backup_in_progress"] == "0")
        sealed = paths_of(c)
        ctx.check("sealed", len(sealed) == 3 and all(os.path.isfile(p) for p in sealed), repr(sealed))
        with open(sealed[0], "rb") as f:
            base = f.read()
        with open(sealed[1], "rb") as f:
            incr = f.read()
        with open(sealed[2], "r") as f:
            manifest = f.read()
        ctx.check("sealed", base.startswith(b"REDIS") and b"SET" in incr and b"MULTI" in incr and b"EXEC" in incr, repr(incr[:120]))
        ctx.check("sealed", os.path.basename(sealed[0]) in manifest and os.path.basename(sealed[1]) in manifest, repr(manifest))
        ctx.check("errors", c.command("BACKUP", "START")[0] == b"-ERR A sealed backup exists, CLEANUP it first\r\n")
    # Restore the sealed base and increment as one AOF.
    combined = os.path.join(ctx.tmpdir, "restored.aof")
    with open(combined, "wb") as f:
        f.write(base)
        f.write(incr)
    srv2 = ctx.start_pulse(aof=combined, extra_args=in_dir(d))
    with ctx.conn(srv2) as c:
        expect_raw(c, ("GET", "k0"), reply_bulk(b"v0"))
        expect_raw(c, ("GET", "k1"), reply_bulk(b"v1"))
        expect_raw(c, ("GET", "k2"), reply_bulk(b"v2"))
        expect_raw(c, ("GET", "n"), reply_bulk(b"1"))
        expect_raw(c, ("ARGET", "arr", "0"), reply_bulk(b"one"))
        expect_raw(c, ("ARGET", "arr", "2"), reply_bulk(b"3.5"))
        expect_raw(c, ("ARGET", "arr", "10"), reply_bulk(b"ten"))
        expect_raw(c, ("ARCOUNT", "arr"), b":4\r\n")
        ctx.check("restore", True)
    srv2.signal_and_wait(signal.SIGTERM, 3.0)
    # Redis loads the sealed Pulse manifest, arrays included.
    rdir = os.path.join(ctx.tmpdir, "redis-preload")
    os.mkdir(rdir)
    rsrv = ctx.start_redis(["--dir", rdir, "--preload-file", "aof:" + sealed[2]])
    with ctx.conn(rsrv) as c:
        expect_raw(c, ("GET", "k0"), reply_bulk(b"v0"))
        expect_raw(c, ("GET", "n"), reply_bulk(b"1"))
        expect_raw(c, ("ARGET", "arr", "2"), reply_bulk(b"3.5"))
        expect_raw(c, ("ARGET", "arr", "10"), reply_bulk(b"ten"))
        ctx.check("redis_reads", True)
    rsrv.stop(timeout=3)
    # Redis's own BACKUP, with an array in its base and increment, loads in Pulse.
    rdir2 = os.path.join(ctx.tmpdir, "redis-backup")
    os.mkdir(rdir2)
    rsrv = ctx.start_redis(["--dir", rdir2])
    with ctx.conn(rsrv) as c:
        expect_raw(c, ("ARSET", "arr", "0", "a", "b"), b":2\r\n")
        expect_raw(c, ("BACKUP", "START"), b"+OK\r\n")
        ctx.check("redis_makes", wait_until(lambda: b"incrementing" in c.command("BACKUP", "STATUS")[0], 10.0))
        expect_raw(c, ("ARMSET", "arr", "5", "five"), b":1\r\n")
        expect_raw(c, ("BACKUP", "SEAL"), b"+OK\r\n")
    rsrv.stop(timeout=3)
    rbdir = os.path.join(rdir2, "backupdir")
    rb = next(os.path.join(rbdir, f) for f in os.listdir(rbdir) if f.endswith(".base.rdb"))
    ri = next(os.path.join(rbdir, f) for f in os.listdir(rbdir) if f.endswith(".incr.aof"))
    combined2 = os.path.join(ctx.tmpdir, "restored-redis.aof")
    with open(combined2, "wb") as f:
        for part in (rb, ri):
            with open(part, "rb") as g:
                f.write(g.read())
    d2 = os.path.join(ctx.tmpdir, "redis-backup-restore")
    os.mkdir(d2)
    srv3 = ctx.start_pulse(aof=combined2, extra_args=in_dir(d2))
    with ctx.conn(srv3) as c:
        expect_raw(c, ("ARGET", "arr", "0"), reply_bulk(b"a"))
        expect_raw(c, ("ARGET", "arr", "5"), reply_bulk(b"five"))
        expect_raw(c, ("ARCOUNT", "arr"), b":3\r\n")
        ctx.check("redis_makes", True)
    srv3.signal_and_wait(signal.SIGTERM, 3.0)
    with ctx.conn(srv) as c:
        expect_raw(c, ("BACKUP", "CLEANUP"), b"+OK\r\n")
        ctx.check("cleanup", state_of(c) == "idle" and paths_of(c) == [] and not any(os.path.exists(p) for p in sealed))
        expect_raw(c, ("BACKUP", "START"), b"+OK\r\n")
        ctx.check("aborted", wait_until(lambda: state_of(c) == "incrementing", 10.0))
        expect_raw(c, ("SET", "later", "x"), b"+OK\r\n")
        expect_raw(c, ("BACKUP", "ABORT"), b"+OK\r\n")
        raw, _ = c.command("BACKUP", "STATUS")
        ctx.check("aborted", state_of(c) == "failed" and b"aborted by user" in raw and paths_of(c) == [])
        expect_raw(c, ("BACKUP", "CLEANUP"), b"+OK\r\n")
        ctx.check("aborted", state_of(c) == "idle")
        expect_raw(c, ("CONFIG", "SET", "backup-sealed-ttl", "1"), b"+OK\r\n")
        expect_raw(c, ("BACKUP", "START"), b"+OK\r\n")
        ctx.check("ttl", wait_until(lambda: state_of(c) == "incrementing", 10.0))
        expect_raw(c, ("BACKUP", "SEAL"), b"+OK\r\n")
        sealed = paths_of(c)
        ctx.check("ttl", len(sealed) == 3)
        ctx.check("ttl", wait_until(lambda: state_of(c) == "idle" and paths_of(c) == [] and not any(os.path.exists(p) for p in sealed), 5.0))
        expect_raw(c, ("CONFIG", "SET", "backup-sealed-ttl", "0"), b"+OK\r\n")
        bdir = os.path.join(d, "backupdir")
        os.makedirs(bdir, exist_ok=True)
        with open(os.path.join(bdir, "junk"), "w") as f:
            f.write("x")
        raw, _ = c.command("BACKUP", "START")
        ctx.check("errors", raw == b"-ERR Backup directory backupdir is not empty, CLEANUP it first\r\n", repr(raw))
        expect_raw(c, ("BACKUP", "CLEANUP"), b"+OK\r\n")
        ctx.check("errors", os.path.exists(os.path.join(bdir, "junk")))
    srv.signal_and_wait(signal.SIGTERM, 3.0)


@test(
    "backup_hardening",
    checks=("names", "cleanup", "custom", "temps", "ttl"),
    pulse_only=True,
    timeout=90,
)
def backup_hardening(ctx):
    """Backup names are validated, cleanup only removes Pulse's own files and huge ttls are safe."""
    d0 = os.path.join(ctx.tmpdir, "backup-names")
    os.mkdir(d0)
    for value, why in (("", "backupdirname can't be empty"), ("a/b", "backupdirname can't be a path, just a dirname")):
        rc, out, err = pulse_expect_exit(
            ctx,
            ["--host", "127.0.0.1", "--port", str(free_port()), "--save", "", "--dir", d0, "--backupdirname", value],
            timeout=5.0,
        )
        text = (out + err).decode("utf-8", "replace")
        ctx.check("names", rc != 0 and why in text, f"{value!r}: rc={rc} {text[-300:]!r}")

    d = os.path.join(ctx.tmpdir, "backup-safety")
    os.mkdir(d)
    bdir = os.path.join(d, "backupdir")
    os.mkdir(bdir)
    keep = os.path.join(bdir, "keep.txt")
    with open(keep, "w") as f:
        f.write("mine")
    victim = os.path.join(ctx.tmpdir, "symlink-victim")
    with open(victim, "w") as f:
        f.write("safe")
    os.symlink(victim, os.path.join(bdir, "appendonly.aof.1.base.rdb"))
    stale = os.path.join(bdir, "appendonly.aof.1.base.rdb.tmp")
    stale2 = os.path.join(bdir, "appendonly.aof.manifest.tmp")
    for path in (stale, stale2):
        with open(path, "w") as f:
            f.write("temp")
    srv = ctx.start_pulse(extra_args=in_dir(d))
    with ctx.conn(srv) as c:
        expect_raw(c, ("BACKUP", "CLEANUP"), b"+OK\r\n")
    ctx.check("cleanup", os.path.exists(keep) and os.path.exists(victim)
              and os.path.islink(os.path.join(bdir, "appendonly.aof.1.base.rdb"))
              and not os.path.exists(stale) and not os.path.exists(stale2), repr(os.listdir(bdir)))
    srv.signal_and_wait(signal.SIGTERM, 3.0)

    d2 = os.path.join(ctx.tmpdir, "backup-custom")
    os.mkdir(d2)
    cdir = os.path.join(d2, "mybacks")
    os.mkdir(cdir)
    with open(os.path.join(cdir, "appendonly.aof.1.base.rdb.tmp"), "w") as f:
        f.write("stale")
    srv = ctx.start_pulse(extra_args=in_dir(d2, "--backupdirname", "mybacks"))
    ctx.check("custom", "no effect yet" not in srv.stderr_text(), srv.stderr_text())

    def state(name):
        raw, _ = c.command("BACKUP", "STATUS")
        return b"$%d\r\n%s\r\n" % (len(name), name) in raw

    with ctx.conn(srv) as c:
        expect_raw(c, ("BACKUP", "START"), b"+OK\r\n")
        ctx.check("temps", wait_until(lambda: state(b"incrementing"), 10.0)
                  and not os.path.exists(os.path.join(cdir, "appendonly.aof.1.base.rdb.tmp")))
        ctx.check("custom", os.path.isfile(os.path.join(cdir, "appendonly.aof.1.base.rdb")))
        expect_raw(c, ("BACKUP", "ABORT"), b"+OK\r\n")
        expect_raw(c, ("BACKUP", "CLEANUP"), b"+OK\r\n")
        expect_raw(c, ("CONFIG", "SET", "backup-sealed-ttl", "9223372036854775807"), b"+OK\r\n")
        expect_raw(c, ("BACKUP", "START"), b"+OK\r\n")
        ctx.check("ttl", wait_until(lambda: state(b"incrementing"), 10.0))
        expect_raw(c, ("BACKUP", "SEAL"), b"+OK\r\n")
        time.sleep(0.35)
        ctx.check("ttl", ping_ok("127.0.0.1", srv.port) and state(b"sealed"))
        expect_raw(c, ("CONFIG", "SET", "backup-sealed-ttl", "0"), b"+OK\r\n")
        expect_raw(c, ("BACKUP", "CLEANUP"), b"+OK\r\n")
    srv.signal_and_wait(signal.SIGTERM, 3.0)


@test(
    "debug_reload_leaves_aof",
    checks=("reloaded", "failed_load", "restarted"),
    pulse_only=True,
    timeout=60,
)
def debug_reload_leaves_aof(ctx):
    """DEBUG RELOAD NOSAVE changes memory but leaves the append-only file alone."""
    d = os.path.join(ctx.tmpdir, "reload-aof")
    os.mkdir(d)
    srv = ctx.start_pulse(extra_args=in_dir(d))
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "old", "1"), b"+OK\r\n")
        expect_raw(c, ("SAVE",), b"+OK\r\n")
    srv.signal_and_wait(signal.SIGTERM, 3.0)
    aof = os.path.join(d, "a.aof")
    flags = in_dir(d, "--enable-debug-command", "yes", "--appendfsync", "always")
    srv = ctx.start_pulse(aof=aof, extra_args=flags)
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "k", "1"), b"+OK\r\n")
        expect_raw(c, ("GET", "k"), reply_bulk(b"1"))
        expect_raw(c, ("DEBUG", "RELOAD", "NOSAVE"), b"+OK\r\n")
        expect_raw(c, ("GET", "k"), b"$-1\r\n")
        expect_raw(c, ("GET", "old"), reply_bulk(b"1"))
        expect_raw(c, ("SET", "last", "yes"), b"+OK\r\n")
        with open(os.path.join(d, "dump.rdb"), "wb") as f:
            f.write(b"broken")
        raw = c.command("DEBUG", "RELOAD", "NOSAVE")[0]
        ctx.check("failed_load", raw.startswith(b"-ERR Error trying to load"), repr(raw))
        time.sleep(0.35)
        with open(aof, "rb") as f:
            data = f.read()
        ctx.check("failed_load", b"last" in data and b"yes" in data, repr(data[-200:]))
    srv.signal_and_wait(signal.SIGKILL, 3.0)
    srv = ctx.start_pulse(aof=aof, extra_args=flags)
    with ctx.conn(srv) as c:
        expect_raw(c, ("GET", "old"), reply_bulk(b"1"))
        expect_raw(c, ("GET", "k"), reply_bulk(b"1"))
        expect_raw(c, ("GET", "last"), reply_bulk(b"yes"))
        ctx.check("restarted", c.command("DBSIZE")[0] == b":3\r\n")
        ctx.check("reloaded", True)
    srv.signal_and_wait(signal.SIGTERM, 3.0)


@test(
    "config_set_atomic_effects",
    checks=("aof_failure", "port_failure"),
    pulse_only=True,
    timeout=60,
)
def config_set_atomic_effects(ctx):
    """A failed CONFIG SET puts listeners and append-only mode back as they were."""
    d = os.path.join(ctx.tmpdir, "config-rollback")
    os.mkdir(d)
    with open(os.path.join(d, "appendonlydir"), "w") as f:
        f.write("not a dir")
    srv = ctx.start_pulse(extra_args=in_dir(d, "--enable-protected-configs", "yes"))
    oldport = srv.port
    newport = free_port()
    with ctx.conn(srv) as c:
        raw, _ = c.command("CONFIG", "SET", "bind", "127.0.0.1", "port", str(newport), "appendonly", "yes")
        ctx.check("aof_failure", b"appendonly" in raw and raw.startswith(b"-ERR"), repr(raw))
        ctx.check("aof_failure", persistence_info(c)["aof_enabled"] == "0")
        expect_raw(c, ("PING",), b"+PONG\r\n")
    ctx.check("aof_failure", ping_ok("127.0.0.1", oldport))
    try:
        with socket.create_connection(("127.0.0.1", newport), timeout=0.5):
            moved = True
    except OSError:
        moved = False
    ctx.check("aof_failure", not moved, f"old listener still moved to {newport}")
    srv.signal_and_wait(signal.SIGTERM, 3.0)

    d2 = os.path.join(ctx.tmpdir, "config-rollback-port")
    os.mkdir(d2)
    srv = ctx.start_pulse(extra_args=in_dir(d2, "--enable-protected-configs", "yes"))
    oldport = srv.port
    hold, taken = socket.socket(), free_port()
    try:
        hold.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        hold.bind(("127.0.0.1", taken))
        hold.listen(1)
        with ctx.conn(srv) as c:
            raw, _ = c.command("CONFIG", "SET", "port", str(taken), "appendonly", "yes")
            ctx.check("port_failure", raw.startswith(b"-ERR CONFIG SET failed"), repr(raw))
            ctx.check("port_failure", persistence_info(c)["aof_enabled"] == "0")
            expect_raw(c, ("PING",), b"+PONG\r\n")
        ctx.check("port_failure", ping_ok("127.0.0.1", oldport))
    finally:
        hold.close()
    srv.signal_and_wait(signal.SIGTERM, 3.0)


@test(
    "persistence_file_modes",
    checks=("save", "appendonly", "backup"),
    pulse_only=True,
    timeout=60,
)
def persistence_file_modes(ctx):
    """New RDB and backup base files follow the umask, like Redis."""
    d = os.path.join(ctx.tmpdir, "file-modes")
    os.mkdir(d)
    port = free_port()
    script = 'umask 0002; exec "$0" --host 127.0.0.1 --port "$1" --dir "$2" --save "" --enable-protected-configs yes --enable-debug-command yes'
    if NETWORK == "epoll":
        script += " --epoll"
    proc = subprocess.Popen(["/bin/sh", "-c", script, PULSE_BIN, str(port), d], cwd=d,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        wait_until(lambda: ping_ok("127.0.0.1", port), 10.0)
        with Conn("127.0.0.1", port, timeout=5.0) as c:
            c.command("SET", "a", "b")
            c.command("SAVE")
            ctx.check("save", os.stat(os.path.join(d, "dump.rdb")).st_mode & 0o777 == 0o664)
            expect_raw(c, ("CONFIG", "SET", "appendonly", "yes"), b"+OK\r\n")
            ctx.check("appendonly", os.stat(os.path.join(d, "appendonlydir", "appendonly.aof")).st_mode & 0o777 == 0o664)
            expect_raw(c, ("BACKUP", "START"), b"+OK\r\n")
            ctx.check("backup", wait_until(lambda: b"incrementing" in c.command("BACKUP", "STATUS")[0], 10.0))
            expect_raw(c, ("BACKUP", "SEAL"), b"+OK\r\n")
            rb = os.path.join(d, "backupdir")
            mode = lambda suffix: os.stat(next(os.path.join(rb, f) for f in os.listdir(rb) if f.endswith(suffix))).st_mode & 0o777
            ctx.check("backup", mode(".base.rdb") == 0o664 and mode(".incr.aof") == 0o644 and mode(".manifest") == 0o644,
                      f"{mode('.base.rdb'):o} {mode('.incr.aof'):o} {mode('.manifest'):o}")
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5.0)


@test(
    "aof_always_write_error",
    checks=("closed", "exited", "not_confirmed"),
    pulse_only=True,
    timeout=30,
)
def aof_always_write_error(ctx):
    """With appendfsync always a command whose log write fails is never confirmed."""
    d = os.path.join(ctx.tmpdir, "always-error")
    os.mkdir(d)
    aof = os.path.join(d, "a.aof")
    port = free_port()
    script = "trap '' XFSZ; ulimit -f 1; exec \"$0\" --host 127.0.0.1 --port \"$1\" --dir \"$2\" --save '' --aof \"$3\" --appendfsync always"
    if NETWORK == "epoll":
        script += " --epoll"
    proc = subprocess.Popen(["/bin/sh", "-c", script, PULSE_BIN, str(port), d, aof],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=d)
    try:
        wait_until(lambda: ping_ok("127.0.0.1", port), 10.0)
        c = Conn("127.0.0.1", port, timeout=5.0)
        closed = False
        error = None
        try:
            for i in range(200):
                raw, _ = c.command("SET", f"k{i}", "x" * 100)
                if raw != b"+OK\r\n":
                    error = raw
                    break
        except (ConnClosed, OSError, socket.timeout):
            closed = True
        finally:
            c.close()
        ctx.check("not_confirmed", error is None, repr(error))
        ctx.check("closed", closed or proc.poll() is not None)
        wait_until(lambda: proc.poll() is not None, 5.0)
        ctx.check("exited", proc.returncode != 0, f"rc={proc.returncode}")
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5.0)


# ---------------------------------------------------------------------------
# Snapshots and log rewrites


def snapshot_fill(rng, count):
    """Commands that make keys of every type, with expiries and in several databases."""
    now = int(time.time() * 1000)

    def text():
        kind = rng.randrange(7)
        if kind == 0:
            return str(rng.randrange(-5, 70000))
        if kind == 1:
            return str(rng.randrange(-2**63, 2**63))
        if kind == 2:
            return "abc%d" % rng.randrange(9) * rng.randrange(1, 60)
        if kind == 3:
            return bytes(rng.randrange(256) for _ in range(rng.randrange(40)))
        if kind == 4 and rng.random() < 0.05:
            return "z" * rng.randrange(16000, 20000)
        return "m%d" % rng.randrange(2000)

    for i in range(count):
        if i % (count // 4 + 1) == 0:
            yield ("SELECT", i * 12 // count)
        key = "k%d" % i
        many = rng.choice([1, 3, 20, 130, 600]) if rng.random() < 0.3 else rng.randrange(1, 12)
        kind = i % 8
        if kind == 0:
            yield ("SET", key, text())
        elif kind == 1:
            yield ("RPUSH", key, *(text() for _ in range(many)))
        elif kind == 2:
            yield ("SADD", key, *(rng.randrange(-70000, 70000) for _ in range(many)))
        elif kind == 3:
            yield ("SADD", key, *(text() for _ in range(many)))
        elif kind == 4:
            yield ("ZADD", key, *(x for _ in range(many) for x in (rng.choice([rng.randrange(9), rng.uniform(-1e6, 1e6), "inf", "-inf"]), text())))
        elif kind == 5:
            yield ("HSET", key, "f", "v", *(x for _ in range(many) for x in (text(), text())))
            if rng.random() < 0.5:
                yield ("HPEXPIREAT", key, now + rng.randrange(10**6, 10**9), "FIELDS", 1, "f")
        elif kind == 6:
            for j in range(min(many, 140)):
                yield ("XADD", key, f"{j + 1}-{rng.randrange(9)}", rng.choice("abc"), text(), "n", text())
            yield ("XGROUP", "CREATE", key, "g", 0)
            yield ("XREADGROUP", "GROUP", "g", "c", "COUNT", 4, "STREAMS", key, ">")
            yield ("XDEL", key, "2-1")
        else:
            yield ("ARSET", key, "0", *(text() for _ in range(min(many, 24))))
            yield ("ARMSET", key, str(rng.randrange(30, 900)), text())
        if rng.random() < 0.3:
            yield ("PEXPIREAT", key, now + rng.randrange(10**6, 10**10))


def pipe_all(conn, commands):
    commands = list(commands)
    for i in range(0, len(commands), 200):
        part = commands[i:i + 200]
        conn.send(b"".join(resp(*c) for c in part))
        for c in part:
            raw = conn.read_reply_raw()[0]
            if raw[:1] == b"-":
                raise AssertionError(f"{c[:3]}: {raw!r}")


def everything(conn, encodings=True):
    """All the data as one value. Replies whose order means nothing are sorted."""
    all_keys = {}
    wait_until(lambda: not conn.command("DBSIZE")[0].startswith(b"-LOADING"), 10.0)
    for db in range(16):
        conn.command("SELECT", db)
        for _, key in conn.command("KEYS", "*")[1][1]:
            kind = conn.command("TYPE", key)[1][1].decode()
            asks = {
                "string": [("GET", key)], "list": [("LRANGE", key, 0, -1)], "set": [("SMEMBERS", key)], "hash": [("HGETALL", key)],
                "zset": [("ZRANGE", key, 0, -1, "WITHSCORES")], "stream": [("XRANGE", key, "-", "+"), ("XINFO", "GROUPS", key), ("XPENDING", key, "g")],
                "array": [("ARINFO", key), ("ARNEXT", key), ("ARGETRANGE", key, 0, 1000)],
            }[kind]
            got = [conn.command(*a)[1][1] for a in asks]
            if kind == "set":
                got[0] = sorted(got[0])
            if kind == "hash":
                got[0] = sorted(zip(got[0][::2], got[0][1::2]))
                got.append(conn.command("HPEXPIRETIME", key, "FIELDS", len(got[0]), *(f[1] for f, _ in got[0]))[1])
            if encodings:
                got.append(conn.command("OBJECT", "ENCODING", key)[1])
            all_keys[db, key] = (kind, conn.command("PEXPIRETIME", key)[1], got)
    return all_keys


def check_same(ctx, name, ours, theirs):
    wrong = [k for k in sorted(set(ours) | set(theirs)) if ours.get(k) != theirs.get(k)]
    ctx.check(name, theirs and not wrong, f"{len(wrong)} keys differ, such as {wrong[:1]}: {repr([(ours.get(k), theirs.get(k)) for k in wrong[:1]])[:600]}")


def persistence_info(conn):
    text = conn.command("INFO", "persistence")[1][1].decode()
    return dict(line.split(":", 1) for line in text.split("\r\n") if ":" in line)


def in_dir(d, *args):
    return ["--dir", d, "--enable-debug-command", "yes", *args]


def random_seed():
    return int(os.environ.get("PULSE_SEED", "20261225"))


@test("snapshot_both_ways", checks=("from_redis", "reload", "to_redis", "plain"), pulse_only=True, timeout=90)
def snapshot_both_ways(ctx):
    """Pulse loads what Redis saved, and Redis loads what Pulse saved, with nothing lost."""
    rng = random.Random(random_seed())
    d = os.path.join(ctx.tmpdir, "both")
    os.mkdir(d)
    redis = ctx.start_redis(in_dir(d))
    with ctx.conn(redis) as c:
        pipe_all(c, snapshot_fill(rng, 1400))
        c.command("DEBUG", "RELOAD")
        want = everything(c)
    redis.signal_and_wait(signal.SIGKILL, 3.0)
    for name, flags in (("to_redis", []), ("plain", ["--rdbcompression", "no", "--rdbchecksum", "no"])):
        pulse = ctx.start_pulse(extra_args=in_dir(d, *flags))
        with ctx.conn(pulse) as c:
            check_same(ctx, "from_redis", everything(c), want)
            raw = c.command("DEBUG", "RELOAD")[0]
            ctx.check("reload", raw == b"+OK\r\n", repr(raw))
            check_same(ctx, "reload", everything(c), want)
            # Nobody hears of the keys as if they were new.
            c.command("CONFIG", "SET", "notify-keyspace-events", "KEAn")
            with ctx.conn(pulse) as sub:
                sub.command("PSUBSCRIBE", "*")
                c.command("DEBUG", "RELOAD")
                c.command("PUBLISH", "end", "x")
                first = sub.read_reply_raw()[0]
            ctx.check("reload", b"end" in first, repr(first))
            os.remove(os.path.join(d, "dump.rdb"))
            c.send(resp("SHUTDOWN", "SAVE"))
            c.expect_closed(5.0)
        redis = ctx.start_redis(in_dir(d))
        with ctx.conn(redis) as c:
            check_same(ctx, name, everything(c), want)
        redis.signal_and_wait(signal.SIGKILL, 3.0)


@test(
    "rdb_functions",
    checks=("redis_to_pulse", "pulse_to_redis", "reload", "old_functions_cleared", "hostile", "oversized", "old_format", "startup"),
    pulse_only=True,
    timeout=120,
)
def rdb_functions(ctx):
    """Libraries travel in RDB files both ways, and damaged ones fail cleanly."""
    lib1 = "#!lua name=alpha\nredis.register_function{function_name='add', callback=function(keys,args) return tonumber(args[1])+tonumber(args[2]) end, flags={'no-writes'}, description='adds'}\n"
    lib2 = "#!lua name=beta\nredis.register_function('put', function(keys,args) redis.call('set', keys[1], args[1]) return redis.call('get', keys[1]) end)\n"
    d = os.path.join(ctx.tmpdir, "function-rdb")
    os.mkdir(d)
    redis = ctx.start_redis(in_dir(d))
    with ctx.conn(redis) as c:
        expect_raw(c, ("SET", "k", "v"), b"+OK\r\n")
        expect_raw(c, ("FUNCTION", "LOAD", lib1), b"$5\r\nalpha\r\n")
        expect_raw(c, ("FUNCTION", "LOAD", lib2), b"$4\r\nbeta\r\n")
        expect_raw(c, ("FCALL", "add", "0", "2", "3"), b":5\r\n")
        expect_raw(c, ("SAVE",), b"+OK\r\n")
    redis.signal_and_wait(signal.SIGKILL, 3.0)
    srv = ctx.start_pulse(extra_args=in_dir(d))
    with ctx.conn(srv) as c:
        expect_raw(c, ("GET", "k"), reply_bulk(b"v"))
        expect_raw(c, ("FCALL", "add", "0", "4", "5"), b":9\r\n")
        expect_raw(c, ("FCALL", "put", "1", "p", "x"), reply_bulk(b"x"))
        listing = c.command("FUNCTION", "LIST")[0]
        ctx.check("redis_to_pulse", b"alpha" in listing and b"beta" in listing and b"no-writes" in listing and b"adds" in listing, repr(listing))
        expect_raw(c, ("DEBUG", "RELOAD"), b"+OK\r\n")
        expect_raw(c, ("GET", "k"), reply_bulk(b"v"))
        expect_raw(c, ("FCALL", "add", "0", "1", "1"), b":2\r\n")
        listing = c.command("FUNCTION", "LIST")[0]
        ctx.check("reload", b"alpha" in listing and b"beta" in listing and listing.count(b"library_name") == 2, repr(listing))
        # Reloading a file without libraries forgets the old ones, as Redis does.
        expect_raw(c, ("FUNCTION", "FLUSH"), b"+OK\r\n")
        expect_raw(c, ("SAVE",), b"+OK\r\n")
        expect_raw(c, ("FUNCTION", "LOAD", lib1), b"$5\r\nalpha\r\n")
        expect_raw(c, ("DEBUG", "RELOAD", "NOSAVE"), b"+OK\r\n")
        ctx.check("old_functions_cleared", c.command("FUNCTION", "LIST")[0] == b"*0\r\n", repr(c.command("FUNCTION", "LIST")[0]))
        expect_raw(c, ("FUNCTION", "LOAD", lib1), b"$5\r\nalpha\r\n")
        expect_raw(c, ("FUNCTION", "LOAD", lib2), b"$4\r\nbeta\r\n")
        expect_raw(c, ("FCALL", "put", "1", "q", "y"), reply_bulk(b"y"))
        expect_raw(c, ("SAVE",), b"+OK\r\n")
    srv.signal_and_wait(signal.SIGTERM, 3.0)
    redis = ctx.start_redis(in_dir(d))
    with ctx.conn(redis) as c:
        expect_raw(c, ("GET", "k"), reply_bulk(b"v"))
        expect_raw(c, ("GET", "p"), reply_bulk(b"x"))
        expect_raw(c, ("GET", "q"), reply_bulk(b"y"))
        expect_raw(c, ("FCALL", "add", "0", "6", "7"), b":13\r\n")
        listing = c.command("FUNCTION", "LIST")[0]
        ctx.check("pulse_to_redis", b"alpha" in listing and b"beta" in listing and b"adds" in listing, repr(listing))
    redis.signal_and_wait(signal.SIGKILL, 3.0)

    # Damaged, hostile and oversized libraries are refused without taking the server down.
    d2 = os.path.join(ctx.tmpdir, "bad-function-rdb")
    os.mkdir(d2)
    srv = ctx.start_pulse(extra_args=in_dir(d2))

    def sized(v):
        if v < 64:
            return bytes([v])
        if v < 16384:
            return bytes([0x40 | (v >> 8), v & 255])
        return b"\x81" + struct.pack(">Q", v)

    def rdb(body):
        head = b"REDIS0017" + body + b"\xff"
        return head + crc64_jones(head).to_bytes(8, "little")

    def lib(code):
        return b"\xf5" + sized(len(code)) + code

    hostile = {
        "no_name": lib(b"#!lua\nredis.register_function('f', function() return 1 end)"),
        "bad_head": lib(b"#!\nredis.register_function('f', function() return 1 end)"),
        "bad_engine": lib(b"#!python name=x\nreturn 1"),
        "compile": lib(b"#!lua name=bad\nthis is not lua !!"),
        "runtime": lib(b"#!lua name=bad\nerror('boom')"),
        "loop": lib(b"#!lua name=bad\nwhile true do end"),
        "empty": lib(b""),
    }
    with ctx.conn(srv) as c:
        for name, body in hostile.items():
            with open(os.path.join(d2, "dump.rdb"), "wb") as f:
                f.write(rdb(body))
            raw, _ = c.command("DEBUG", "RELOAD", "NOSAVE")
            ctx.check("hostile", raw.startswith(b"-ERR Error trying to load"), f"{name}: {raw!r}")
            ctx.check("hostile", c.command("PING")[0] == b"+PONG\r\n", name)
            ctx.check("hostile", c.command("FUNCTION", "LIST")[0] == b"*0\r\n", name)
        for name, body in (
            ("declared_huge", b"\xf5\x81" + struct.pack(">Q", 67_108_865)),
            ("compressed_huge", b"\xf5\xc3" + sized(0) + sized(67_108_865)),
            ("bad_lzf", b"\xf5\xc3" + sized(4) + sized(16) + b"nope"),
        ):
            with open(os.path.join(d2, "dump.rdb"), "wb") as f:
                f.write(rdb(body))
            raw, _ = c.command("DEBUG", "RELOAD", "NOSAVE")
            ctx.check("oversized", raw.startswith(b"-ERR Error trying to load"), f"{name}: {raw!r}")
            ctx.check("oversized", c.command("PING")[0] == b"+PONG\r\n", name)
        with open(os.path.join(d2, "dump.rdb"), "wb") as f:
            f.write(rdb(b"\xf6" + sized(4) + b"x\ny\n"))
        raw, _ = c.command("DEBUG", "RELOAD", "NOSAVE")
        ctx.check("old_format", raw.startswith(b"-ERR Error trying to load"), repr(raw))
        ctx.check("old_format", c.command("PING")[0] == b"+PONG\r\n")
    srv.signal_and_wait(signal.SIGTERM, 3.0)
    # Startup also refuses one cleanly rather than trapping.
    with open(os.path.join(d2, "dump.rdb"), "wb") as f:
        f.write(rdb(lib(b"#!lua name=bad\nwhile true do end")))
    rc, out, err = pulse_expect_exit(ctx, ["--host", "127.0.0.1", "--port", str(free_port()), "--dir", d2, "--save", ""], timeout=10.0)
    ctx.check("startup", rc == 1 and b"function library" in err, f"rc={rc} {err!r}")


@test(
    "script_functions_rewrite_backup",
    checks=("rewrite", "rewrite_redis", "backup_restore", "backup_redis", "redis_backup"),
    pulse_only=True,
    timeout=150,
)
def script_functions_rewrite_backup(ctx):
    """Functions stay through a log rewrite and through backups, in both directions."""
    one = "#!lua name=one\nredis.register_function('g', function() return 'g' end)\nredis.register_function('f', function(keys,args) redis.call('set',keys[1],args[1]) return 1 end)"
    two = "#!lua name=two\nredis.register_function('h', function() return 42 end)"
    aof = os.path.join(ctx.tmpdir, "functions-rewrite.aof")
    flags = ["--enable-debug-command", "yes", "--appendfsync", "always"]
    srv = ctx.start_pulse(aof=aof, extra_args=flags)
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "base", "1"), b"+OK\r\n")
        expect_raw(c, ("FUNCTION", "LOAD", one), b"$3\r\none\r\n")
        expect_raw(c, ("FUNCTION", "LOAD", two), b"$3\r\ntwo\r\n")
        expect_raw(c, ("FCALL", "f", "1", "k", "v"), b":1\r\n")
        expect_raw(c, ("BGREWRITEAOF",), b"+Background append only file rewriting started\r\n")
        ctx.check("rewrite", wait_until(lambda: persistence_info(c)["aof_rewrite_in_progress"] == "0", 20.0))
        c.command("SAVE")
    srv.signal_and_wait(signal.SIGKILL, 3.0)
    with open(aof, "rb") as f:
        data = f.read()
    ctx.check("rewrite", data.startswith(b"REDIS0017") and b"#!lua name=one" in data and b"#!lua name=two" in data, repr(data[:120]))
    # Redis reads the rewritten log as an RDB file.
    rd = os.path.join(ctx.tmpdir, "redis-reads-rewrite")
    os.mkdir(rd)
    with open(aof, "rb") as f, open(os.path.join(rd, "dump.rdb"), "wb") as g:
        g.write(f.read())
    redis = ctx.start_redis(in_dir(rd))
    with ctx.conn(redis) as c:
        expect_raw(c, ("GET", "base"), reply_bulk(b"1"))
        expect_raw(c, ("FCALL", "g", "0"), reply_bulk(b"g"))
        expect_raw(c, ("FCALL", "f", "1", "rk", "rv"), b":1\r\n")
        ctx.check("rewrite_redis", True)
    redis.signal_and_wait(signal.SIGKILL, 3.0)
    srv = ctx.start_pulse(aof=aof, extra_args=flags)
    with ctx.conn(srv) as c:
        expect_raw(c, ("GET", "base"), reply_bulk(b"1"))
        expect_raw(c, ("GET", "k"), reply_bulk(b"v"))
        expect_raw(c, ("FCALL", "g", "0"), reply_bulk(b"g"))
        expect_raw(c, ("FCALL", "h", "0"), b":42\r\n")
        expect_raw(c, ("FCALL", "f", "1", "k2", "v2"), b":1\r\n")
    srv.signal_and_wait(signal.SIGTERM, 3.0)

    # A sealed Pulse backup keeps functions in its base and increment.
    d = os.path.join(ctx.tmpdir, "functions-backup")
    os.mkdir(d)
    srv = ctx.start_pulse(extra_args=in_dir(d))
    with ctx.conn(srv) as c:
        expect_raw(c, ("SET", "b0", "0"), b"+OK\r\n")
        expect_raw(c, ("FUNCTION", "LOAD", one), b"$3\r\none\r\n")
        expect_raw(c, ("BACKUP", "START"), b"+OK\r\n")
        raw, _ = c.command("BACKUP", "STATUS")
        ctx.check("backup_restore", wait_until(lambda: b"$12\r\nincrementing\r\n" in c.command("BACKUP", "STATUS")[0], 10.0))
        expect_raw(c, ("FUNCTION", "LOAD", two), b"$3\r\ntwo\r\n")
        expect_raw(c, ("FCALL", "f", "1", "bk", "bv"), b":1\r\n")
        expect_raw(c, ("BACKUP", "SEAL"), b"+OK\r\n")
        raw, _ = c.command("BACKUP", "LIST")
        sealed = [p.decode() for p in re.findall(rb"\$\d+\r\n(/[^\r\n]+)\r\n", raw)]
        ctx.check("backup_restore", len(sealed) == 3, repr(sealed))
    srv.signal_and_wait(signal.SIGTERM, 3.0)
    combined = os.path.join(ctx.tmpdir, "functions-restored.aof")
    with open(combined, "wb") as f:
        for p in (sealed[0], sealed[1]):
            with open(p, "rb") as g:
                f.write(g.read())
    srv = ctx.start_pulse(aof=combined, extra_args=in_dir(d))
    with ctx.conn(srv) as c:
        expect_raw(c, ("GET", "b0"), reply_bulk(b"0"))
        expect_raw(c, ("GET", "bk"), reply_bulk(b"bv"))
        expect_raw(c, ("FCALL", "g", "0"), reply_bulk(b"g"))
        expect_raw(c, ("FCALL", "h", "0"), b":42\r\n")
    srv.signal_and_wait(signal.SIGTERM, 3.0)
    # Redis preloads the sealed manifest with its functions.
    rd2 = os.path.join(ctx.tmpdir, "redis-preload-functions")
    os.mkdir(rd2)
    redis = ctx.start_redis(["--dir", rd2, "--preload-file", "aof:" + sealed[2]])
    with ctx.conn(redis) as c:
        expect_raw(c, ("GET", "b0"), reply_bulk(b"0"))
        expect_raw(c, ("GET", "bk"), reply_bulk(b"bv"))
        expect_raw(c, ("FCALL", "g", "0"), reply_bulk(b"g"))
        expect_raw(c, ("FCALL", "h", "0"), b":42\r\n")
        ctx.check("backup_redis", True)
    redis.signal_and_wait(signal.SIGKILL, 3.0)

    # Redis's own backup with functions loads in Pulse.
    rd3 = os.path.join(ctx.tmpdir, "redis-backup-functions")
    os.mkdir(rd3)
    redis = ctx.start_redis(in_dir(rd3))
    with ctx.conn(redis) as c:
        expect_raw(c, ("SET", "r0", "0"), b"+OK\r\n")
        expect_raw(c, ("FUNCTION", "LOAD", one), b"$3\r\none\r\n")
        expect_raw(c, ("BACKUP", "START"), b"+OK\r\n")
        ctx.check("redis_backup", wait_until(lambda: b"$12\r\nincrementing\r\n" in c.command("BACKUP", "STATUS")[0], 10.0))
        expect_raw(c, ("FUNCTION", "LOAD", two), b"$3\r\ntwo\r\n")
        expect_raw(c, ("FCALL", "f", "1", "rk2", "rv2"), b":1\r\n")
        expect_raw(c, ("BACKUP", "SEAL"), b"+OK\r\n")
        raw, _ = c.command("BACKUP", "LIST")
        rsealed = [p.decode() for p in re.findall(rb"\$\d+\r\n(/[^\r\n]+)\r\n", raw)]
        ctx.check("redis_backup", len(rsealed) == 3, repr(rsealed))
    redis.signal_and_wait(signal.SIGKILL, 3.0)
    combined2 = os.path.join(ctx.tmpdir, "redis-functions-restored.aof")
    with open(combined2, "wb") as f:
        for p in (rsealed[0], rsealed[1]):
            with open(p, "rb") as g:
                f.write(g.read())
    d3 = os.path.join(ctx.tmpdir, "redis-functions-restore")
    os.mkdir(d3)
    srv = ctx.start_pulse(aof=combined2, extra_args=in_dir(d3))
    with ctx.conn(srv) as c:
        expect_raw(c, ("GET", "r0"), reply_bulk(b"0"))
        expect_raw(c, ("GET", "rk2"), reply_bulk(b"rv2"))
        expect_raw(c, ("FCALL", "g", "0"), reply_bulk(b"g"))
        expect_raw(c, ("FCALL", "h", "0"), b":42\r\n")
    srv.signal_and_wait(signal.SIGTERM, 3.0)


@test("snapshot_background", checks=("replies", "saved", "rule", "clients", "schedule", "flushall", "restart"), pulse_only=True, timeout=60)
def snapshot_background(ctx):
    d = os.path.join(ctx.tmpdir, "bg")
    os.mkdir(d)
    dump = os.path.join(d, "dump.rdb")
    srv = ctx.start_pulse(extra_args=in_dir(d))
    with ctx.conn(srv) as c, ctx.conn(srv) as other:
        c.command("DEBUG", "POPULATE", 300000)
        c.send(resp("BGSAVE") + resp("BGSAVE") + resp("SAVE") + resp("BGSAVE", "SCHEDULE") + resp("SET", "after", 1))
        got = [c.read_reply_raw()[0] for _ in range(5)]
        busy = b"-ERR Background save already in progress\r\n"
        ctx.check("replies", got == [b"+Background saving started\r\n", busy, busy, busy, b"+OK\r\n"], repr(got))
        # A client that hangs up meanwhile isn't kept by the child.
        other.send(resp("QUIT"))
        ctx.check("clients", other.read_reply_raw()[0] == b"+OK\r\n" and other.expect_closed(1.0))
        ctx.check("saved", wait_until(lambda: persistence_info(c)["rdb_bgsave_in_progress"] == "0", 20.0))
        info = persistence_info(c)
        ctx.check("saved", info["rdb_last_bgsave_status"] == "ok" and info["rdb_changes_since_last_save"] == "1" and info["rdb_saves"] == "1", repr(info))
        ctx.check("saved", os.listdir(d) == ["dump.rdb"], repr(os.listdir(d)))
        c.send(resp("MULTI") + resp("BGSAVE") + resp("EXEC"))
        got = [c.read_reply_raw()[0] for _ in range(3)][2]
        ctx.check("schedule", got == b"*1\r\n+Background saving scheduled\r\n", repr(got))
        ctx.check("schedule", wait_until(lambda: persistence_info(c)["rdb_saves"] == "2" and persistence_info(c)["rdb_bgsave_in_progress"] == "0", 20.0))
        os.remove(dump)
        c.command("CONFIG", "SET", "save", "1 2")
        c.command("MSET", "a", 1)
        c.command("MSET", "b", 1)
        ctx.check("rule", wait_until(lambda: os.path.exists(dump), 20.0))
        # The empty data set is on disk before FLUSHALL answers, also while a child has the old keys.
        c.send(resp("BGSAVE") + resp("FLUSHALL"))
        got = [c.read_reply_raw()[0] for _ in range(2)][1]
        ctx.check("flushall", got == b"+OK\r\n" and os.path.getsize(dump) < 200, f"{got!r} {os.path.getsize(dump)}")
        time.sleep(0.3)
        ctx.check("flushall", os.path.getsize(dump) < 200)
        c.command("SET", "last", 1)
    srv.signal_and_wait(signal.SIGTERM, 5.0)
    with ctx.conn(ctx.start_pulse(extra_args=in_dir(d))) as c:
        ctx.check("restart", c.command("KEYS", "*")[0] == b"*1\r\n$4\r\nlast\r\n")


@test("snapshot_failures", checks=("replies", "refused", "stays", "unchanged", "forced", "kept", "off"), pulse_only=True, timeout=60)
def snapshot_failures(ctx):
    """Without a place to save, Pulse says so, keeps running and keeps the old file."""
    d = os.path.join(ctx.tmpdir, "ro")
    os.mkdir(d)
    dump = os.path.join(d, "dump.rdb")
    srv = ctx.start_pulse(extra_args=in_dir(d, "--save", "100 1"))
    os.mkdir(d + "2")
    other = ctx.start_redis(in_dir(d + "2", "--save", "100 1"))
    with ctx.conn(srv) as c, ctx.conn(other) as r:
        for conn in (c, r):
            conn.command("SET", "a", 1)
            conn.command("SAVE")
            conn.command("SET", "b", 1)
        with open(dump, "rb") as f:
            old = f.read()
        os.chmod(d, 0o500)
        os.chmod(d + "2", 0o500)
        try:
            def both(check, *args):
                ours, theirs = (conn.command(*args)[0] for conn in (c, r))
                ctx.check(check, ours == theirs, f"{args}: {ours} {theirs}")
                return ours
            both("replies", "SAVE")
            both("replies", "PING")
            both("replies", "BGSAVE")
            for conn in (c, r):
                wait_until(lambda: persistence_info(conn)["rdb_last_bgsave_status"] == "err", 10.0)
            for name in ("rdb_last_bgsave_status", "rdb_changes_since_last_save", "rdb_saves", "rdb_saves_consecutive_failures"):
                ours, theirs = persistence_info(c)[name], persistence_info(r)[name]
                ctx.check("replies", ours == theirs, f"{name}: {ours} {theirs}")
            ctx.check("refused", both("refused", "SET", "x", 1).startswith(b"-MISCONF"))
            for args in (("PING",), ("GET", "a"), ("MULTI",), ("GET", "a"), ("SET", "x", 1), ("EXEC",), ("PUBLISH", "a", "b"), ("SHUTDOWN",), ("DEBUG", "RELOAD"), ("GET", "b")):
                both("refused", *args)
            both("off", "CONFIG", "SET", "stop-writes-on-bgsave-error", "no")
            both("off", "SET", "x", 1)
            os.kill(srv.proc.pid, signal.SIGTERM)
            time.sleep(0.3)
            ctx.check("stays", srv.proc.poll() is None and ping_ok(srv.host, srv.port))
            c.send(resp("SHUTDOWN", "FORCE"))
            ctx.check("forced", c.expect_closed(3.0) and srv.proc.wait(3.0) == 0)
            with open(dump, "rb") as f:
                ctx.check("unchanged", f.read() == old)
        finally:
            os.chmod(d, 0o700)
            os.chmod(d + "2", 0o700)
    # A server that never had keys doesn't replace the file that someone puts there.
    os.remove(dump)
    srv = ctx.start_pulse(extra_args=in_dir(d, "--save", "100 1"))
    with open(dump, "wb") as f:
        f.write(old)
    srv.signal_and_wait(signal.SIGTERM, 3.0)
    with open(dump, "rb") as f:
        ctx.check("kept", f.read() == old)


@test("snapshot_refused", checks=("damaged", "unsupported", "unchanged"), pulse_only=True, timeout=60)
def snapshot_refused(ctx):
    """Pulse doesn't start with a snapshot it can't load whole, and says why."""
    d = os.path.join(ctx.tmpdir, "bad")
    os.mkdir(d)
    dump = os.path.join(d, "dump.rdb")

    def refused(check, data, why):
        with open(dump, "wb") as f:
            f.write(data)
        rc, _, err = pulse_expect_exit(ctx, ["--port", str(free_port()), "--dir", d])
        ctx.check(check, rc == 1 and why in err, f"{why}: rc={rc} {err!r}")
        with open(dump, "rb") as f:
            ctx.check("unchanged", f.read() == data)

    def from_redis(*commands):
        if os.path.exists(dump):
            os.remove(dump)
        srv = ctx.start_redis(in_dir(d, "--databases", "20"))
        with ctx.conn(srv) as c:
            pipe_all(c, commands)
            c.command("SAVE")
        srv.signal_and_wait(signal.SIGKILL, 3.0)
        with open(dump, "rb") as f:
            return f.read()

    good = from_redis(("SET", "a", "b"), ("RPUSH", "l", 1, 2, 3))
    refused("damaged", b"", b"not an RDB file")
    refused("damaged", b"REDIS0099" + good[9:], b"version 99")
    refused("damaged", good[:-12], b"cut short")
    refused("damaged", good[:-1] + bytes([good[-1] ^ 1]), b"checksum")
    refused("unsupported", from_redis(("SELECT", 18), ("SET", "a", 1)), b"--databases")
    body = b"REDIS0017\xfe\x00\x06\x01a\xff"
    refused("unsupported", body + crc64_jones(body).to_bytes(8, "little"), b"a value of a module")


@test("snapshot_kill", checks=("old_or_new", "log"), pulse_only=True, timeout=120)
def snapshot_kill(ctx):
    """Killed at any moment of a save or a rewrite, Pulse starts again with the old data or the new."""
    rng = random.Random(random_seed())
    for logged in (False, True):
        d = os.path.join(ctx.tmpdir, f"kill{logged}")
        os.mkdir(d)
        log = os.path.join(d, "a.aof") if logged else None
        srv = ctx.start_pulse(aof=log, extra_args=in_dir(d))
        with ctx.conn(srv) as c:
            c.command("DEBUG", "POPULATE", 30000)
            c.command("SET", "v", 0)
            if not logged:
                c.command("SAVE")
        seen = 0
        for turn in range(1, 21):
            with ctx.conn(srv) as c:
                expect_raw(c, ("SET", "v", turn), b"+OK\r\n")
                c.send(resp("BGREWRITEAOF" if logged else rng.choice(["SAVE", "BGSAVE"])))
                time.sleep(rng.random() * 0.06)
                srv.signal_and_wait(signal.SIGKILL, 3.0)
            srv = ctx.start_pulse(aof=log, extra_args=in_dir(d))
            with ctx.conn(srv) as c:
                got = int(c.command("GET", "v")[1][1] or -1)
                size = c.command("DBSIZE")[0]
            ctx.check("log" if logged else "old_or_new", size == b":30001\r\n" and got in ((turn,) if logged else (seen, turn)), f"turn {turn}: {got}, last seen {seen}, {size}")
            seen = got


@test("log_rewrite", checks=("same", "smaller", "automatic", "switch", "mode", "running", "replies", "failed"), pulse_only=True, timeout=90)
def log_rewrite(ctx):
    """Rewriting the log loses no change that comes meanwhile."""
    rng = random.Random(random_seed())
    d = os.path.join(ctx.tmpdir, "log")
    os.mkdir(d)
    log = os.path.join(d, "a.aof")
    flags = in_dir(d, "--auto-aof-rewrite-min-size", "200000")
    srv = ctx.start_pulse(aof=log, extra_args=flags)
    os.chmod(log, 0o600)
    for turn in range(3):
        with ctx.conn(srv) as c, ctx.conn(srv) as other:
            stop = threading.Event()

            def ask():
                while not stop.is_set():
                    other.command("BGREWRITEAOF")
                    stop.wait(random.random() * 0.05)
            asking = threading.Thread(target=ask)
            asking.start()
            try:
                pipe_all(c, (args for a in snapshot_fill(rng, 700) for args in ([a] if a[0] in ("SELECT", "XADD", "XGROUP", "XREADGROUP", "XDEL") or "EXPIREAT" in a[0] else [("DEL", a[1]), a])) if turn == 0 else (("SET", f"n{i % 500}", "x" * 300) for i in range(20000)))
            finally:
                stop.set()
                asking.join()
            want = everything(c, encodings=False)
            ctx.check("running", int(persistence_info(c)["aof_rewrites"]) > 0, repr(persistence_info(c)))
        srv.signal_and_wait(signal.SIGKILL if turn % 2 else signal.SIGTERM, 5.0)
        srv = ctx.start_pulse(aof=log, extra_args=flags)
        with ctx.conn(srv) as c:
            check_same(ctx, "same", everything(c, encodings=False), want)
    with ctx.conn(srv) as c:
        c.command("BGREWRITEAOF")
        ctx.check("smaller", wait_until(lambda: persistence_info(c)["aof_last_rewrite_time_sec"] != "-1" and persistence_info(c)["aof_rewrite_in_progress"] == "0", 10.0))
        before = persistence_info(c)
        for i in range(8000):
            c.send(resp("SET", "again", "y" * 100))
        for i in range(8000):
            c.read_reply_raw()
        ctx.check("automatic", wait_until(lambda: int(persistence_info(c)["aof_rewrites"]) > int(before["aof_rewrites"]), 10.0), repr(persistence_info(c)))
        wait_until(lambda: persistence_info(c)["aof_rewrite_in_progress"] == "0", 10.0)
        # It starts once the log has doubled, and what came before that is gone. The rest can still be there.
        most = int(before["aof_current_size"]) + 8000 * len(resp("SET", "again", "y" * 100)) - int(before["aof_base_size"]) + 1000
        ctx.check("smaller", os.path.getsize(log) <= most and os.listdir(d) == ["a.aof"], f"{os.path.getsize(log)} {most} {os.listdir(d)} {before}")
        # A rewrite that fails leaves the log as it is.
        os.mkdir(log + ".rewrite")
        c.command("BGREWRITEAOF")
        ctx.check("failed", wait_until(lambda: persistence_info(c)["aof_last_bgrewrite_status"] == "err", 10.0))
        c.command("SET", "still", "here")
        srv.signal_and_wait(signal.SIGKILL, 3.0)
    srv = ctx.start_pulse(aof=log, extra_args=flags)
    with ctx.conn(srv) as c:
        got = c.command("GET", "still")[0]
        ctx.check("failed", got == b"$4\r\nhere\r\n", repr(got))
    ctx.check("mode", os.stat(log).st_mode & 0o777 == 0o600, oct(os.stat(log).st_mode))
    srv.signal_and_wait(signal.SIGTERM, 5.0)

    # Someone who comes from a snapshot keeps the data, and from then on it is in the log.
    d2 = os.path.join(ctx.tmpdir, "switch")
    os.mkdir(d2)
    srv = ctx.start_redis(in_dir(d2))
    with ctx.conn(srv) as c:
        c.command("SET", "from", "redis")
        c.command("SAVE")
    srv.signal_and_wait(signal.SIGKILL, 3.0)
    log = os.path.join(d2, "b.aof")
    srv = ctx.start_pulse(aof=log, extra_args=in_dir(d2))
    with ctx.conn(srv) as c:
        c.command("SET", "more", 1)
    srv.signal_and_wait(signal.SIGKILL, 3.0)
    os.remove(os.path.join(d2, "dump.rdb"))
    with ctx.conn(ctx.start_pulse(aof=log, extra_args=in_dir(d2))) as c:
        got = c.command("MGET", "from", "more")[0]
        ctx.check("switch", got == b"*2\r\n$5\r\nredis\r\n$1\r\n1\r\n", repr(got))
    with ctx.conn(ctx.start_pulse()) as c:
        got = c.command("BGREWRITEAOF")[0]
        ctx.check("replies", got == b"+Background append only file rewriting started\r\n", repr(got))
        wait_until(lambda: persistence_info(c)["aof_rewrite_in_progress"] == "0" and persistence_info(c)["aof_rewrites"] != "0", 10.0)


@test("snapshot_child_fds", checks=("closed", "files"), pulse_only=True, timeout=60)
def snapshot_child_fds(ctx):
    """A save child inherits no socket, ring or extra pipe, even with high descriptors."""
    d = os.path.join(ctx.tmpdir, "fds")
    os.mkdir(d)
    dummy = []
    try:
        for _ in range(1100):
            dummy.append(os.open("/dev/null", os.O_RDONLY))
        srv = ctx.start_pulse(extra_args=in_dir(d), pass_fds=tuple(dummy))
    finally:
        for fd in dummy:
            os.close(fd)
    with ctx.conn(srv) as c:
        c.command("DEBUG", "POPULATE", 400000)
        expect_raw(c, ("BGSAVE",), b"+Background saving started\r\n")
        child = None
        end = time.time() + 5.0
        while time.time() < end:
            try:
                with open(f"/proc/{srv.proc.pid}/task/{srv.proc.pid}/children") as f:
                    kids = f.read().split()
            except OSError:
                kids = []
            if kids:
                child = int(kids[0])
                break
            time.sleep(0.005)
        ctx.check("files", child is not None, "no child process")
        targets = {}
        if child is not None:
            end = time.time() + 3.0
            while time.time() < end:
                targets = {}
                try:
                    names = sorted(os.listdir(f"/proc/{child}/fd"), key=int)
                except OSError:
                    names = []
                for fd in names:
                    try:
                        targets[int(fd)] = os.readlink(f"/proc/{child}/fd/{fd}")
                    except OSError:
                        pass
                if any("/temp-" in t and t.endswith(".rdb") for t in targets.values()):
                    break
                time.sleep(0.01)
        ctx.check("closed", not any("socket:" in t or "anon_inode:" in t for fd, t in targets.items() if fd > 2), repr(targets))
        ctx.check("files", sum(1 for fd, t in targets.items() if fd > 2 and "pipe:" in t) == 1, repr(targets))
        ctx.check("files", any("/temp-" in t and t.endswith(".rdb") for t in targets.values()), repr(targets))
        wait_until(lambda: persistence_info(c)["rdb_bgsave_in_progress"] == "0", 20.0)


@test("snapshot_child_killed", checks=("failed", "cleaned", "refused"), pulse_only=True, timeout=60)
def snapshot_child_killed(ctx):
    """A save child killed by a signal counts as a failed save and its temp file goes."""
    d = os.path.join(ctx.tmpdir, "killed")
    os.mkdir(d)
    srv = ctx.start_pulse(extra_args=in_dir(d, "--save", "100 1"))
    with ctx.conn(srv) as c:
        c.command("DEBUG", "POPULATE", 400000)
        expect_raw(c, ("BGSAVE",), b"+Background saving started\r\n")
        child = None
        end = time.time() + 5.0
        while time.time() < end:
            try:
                with open(f"/proc/{srv.proc.pid}/task/{srv.proc.pid}/children") as f:
                    kids = f.read().split()
            except OSError:
                kids = []
            if kids:
                child = int(kids[0])
                break
            time.sleep(0.005)
        ctx.check("cleaned", child is not None, "no child process")
        os.kill(child, signal.SIGKILL)
        wait_until(lambda: persistence_info(c)["rdb_last_bgsave_status"] == "err", 10.0)
        info = persistence_info(c)
        ctx.check("failed", info["rdb_saves_consecutive_failures"] == "1", repr(info))
        ctx.check("cleaned", os.listdir(d) == [], repr(os.listdir(d)))
        raw = c.command("SET", "x", "1")[0]
        ctx.check("refused", raw.startswith(b"-MISCONF "), repr(raw))
        wait_until(lambda: not os.path.exists(f"/proc/{child}"), 5.0)


@test("aof_write_error", checks=("first", "refused", "reads", "info", "alive"), pulse_only=True, timeout=30)
def aof_write_error(ctx):
    """A full disk leaves the server up and refuses writes with MISCONF, as Redis does."""
    d = os.path.join(ctx.tmpdir, "fsize")
    os.mkdir(d)
    aof = os.path.join(d, "a.aof")
    port = free_port()
    # A small file-size limit makes writes to the log fail with EFBIG, as on a full disk.
    script = "trap '' XFSZ; ulimit -f 1; exec \"$0\" --port \"$1\" --dir \"$2\" --save '' --aof \"$3\""
    if NETWORK == "epoll":
        script += " --epoll"
    proc = subprocess.Popen(["/bin/sh", "-c", script, PULSE_BIN, str(port), d, aof],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=d)
    try:
        wait_until(lambda: ping_ok("127.0.0.1", port), 10.0)
        with Conn("127.0.0.1", port, timeout=5.0) as c:
            failed = None
            first = None
            for i in range(60):
                raw = c.command("SET", f"k{i}", "x" * 100)[0]
                if first is None:
                    first = raw
                if raw.startswith(b"-"):
                    failed = raw
                    break
            ctx.check("first", first == b"+OK\r\n", repr(first))
            ctx.check("refused", failed == b"-MISCONF Errors writing to the AOF file: No space left on device\r\n", repr(failed))
            expect_raw(c, ("PING",), failed)
            ctx.check("reads", c.command("GET", "k0")[1][1] == b"x" * 100)
            ctx.check("info", persistence_info(c)["aof_last_write_status"] == "err")
            ctx.check("alive", proc.poll() is None)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5.0)


@test("config_dir_and_dbfilename", checks=("dir", "error", "filename", "save"), pulse_only=True, timeout=30)
def config_dir_and_dbfilename(ctx):
    """CONFIG SET dir and dbfilename choose where the next SAVE writes."""
    srv = ctx.start_pulse(extra_args=["--enable-protected-configs", "yes"])
    other = os.path.join(ctx.tmpdir, "elsewhere")
    os.mkdir(other)
    missing = os.path.join(ctx.tmpdir, "missing-dir")
    with ctx.conn(srv) as c:
        expect_raw(c, ("CONFIG", "SET", "dir", other), b"+OK\r\n")
        ctx.check("dir", c.command("CONFIG", "GET", "dir")[1][1] == [(b"$", b"dir"), (b"$", other.encode())])
        bad = b"-ERR CONFIG SET failed (possibly related to argument 'dir') - No such file or directory\r\n"
        ctx.check("error", c.command("CONFIG", "SET", "dir", missing)[0] == bad)
        ctx.check("dir", c.command("CONFIG", "GET", "dir")[1][1] == [(b"$", b"dir"), (b"$", other.encode())])
        ctx.check("error", c.command("CONFIG", "SET", "maxmemory", "12345", "dir", missing)[0] == bad)
        ctx.check("error", c.command("CONFIG", "GET", "maxmemory")[1][1] == [(b"$", b"maxmemory"), (b"$", b"0")])
        expect_raw(c, ("CONFIG", "SET", "dbfilename", "x.rdb"), b"+OK\r\n")
        expect_raw(c, ("SET", "k", "v"), b"+OK\r\n")
        expect_raw(c, ("SAVE",), b"+OK\r\n")
        ctx.check("save", sorted(os.listdir(other)) == ["x.rdb"], repr(os.listdir(other)))
        expect_raw(c, ("CONFIG", "SET", "dbfilename", "y.rdb"), b"+OK\r\n")
        expect_raw(c, ("SAVE",), b"+OK\r\n")
        ctx.check("filename", sorted(os.listdir(other)) == ["x.rdb", "y.rdb"], repr(os.listdir(other)))


@test("appendfsync_modes", checks=("always", "never", "config"), pulse_only=True, timeout=60)
def appendfsync_modes(ctx):
    """appendfsync always syncs the log before replies; no doesn't sync it by itself."""
    strace = shutil.which("strace")
    ctx.check("always", strace is not None, "strace is needed to see fsync calls")

    def syncs(mode, set_always=False, pause=0.1):
        d = tempfile.mkdtemp(dir=ctx.tmpdir, prefix="fsync-")
        aof = os.path.join(d, "a.aof")
        trace = os.path.join(d, "trace")
        port = free_port()
        args = [strace, "-f", "-yy", "-e", "trace=fsync,fdatasync", "-o", trace, PULSE_BIN,
                "--host", "127.0.0.1", "--port", str(port), "--dir", d, "--save", "",
                "--aof", aof, "--appendfsync", mode]
        if NETWORK == "epoll":
            args.append("--epoll")
        proc = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=d)
        try:
            wait_until(lambda: ping_ok("127.0.0.1", port), 10.0)
            with Conn("127.0.0.1", port, timeout=5.0) as c:
                if set_always:
                    expect_raw(c, ("CONFIG", "SET", "appendfsync", "always"), b"+OK\r\n")
                expect_raw(c, ("SET", "k", "v"), b"+OK\r\n")
                time.sleep(pause)
            try:
                with open(f"/proc/{proc.pid}/task/{proc.pid}/children") as f:
                    for kid in f.read().split():
                        os.kill(int(kid), signal.SIGKILL)
            except OSError:
                pass
            proc.wait(timeout=5.0)
            with open(trace) as f:
                lines = f.read().splitlines()
            return sum(1 for line in lines if ("fsync(" in line or "fdatasync(" in line) and aof in line)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5.0)

    ctx.check("always", syncs("always") >= 1)
    ctx.check("never", syncs("no", pause=1.2) == 0)
    ctx.check("config", syncs("everysec", set_always=True) >= 1)


# ---------------------------------------------------------------------------
# Lifecycle tests (Pulse only)


@test(
    "lifecycle_sigint",
    checks=("exit_zero", "within_two_seconds", "clients_closed"),
    pulse_only=True,
    timeout=20,
    alone=True,
)
def lifecycle_sigint(ctx):
    srv = ctx.start_pulse()
    conns = [ctx.conn(srv) for _ in range(2)]
    try:
        conns[0].command("PING")
        conns[1].send(b"*1\r\n$4\r\nPI")
        rc, elapsed = srv.signal_and_wait(signal.SIGINT, 2.0)
        ctx.check("exit_zero", rc == 0, f"rc={rc}")
        ctx.check("within_two_seconds", elapsed <= 2.0, f"elapsed={elapsed:.3f}s")
        ctx.check(
            "clients_closed",
            conns[0].expect_closed(1.0) and conns[1].expect_closed(1.0),
            "clients were not closed",
        )
    finally:
        for c in conns:
            c.close()


@test(
    "lifecycle_sigterm",
    checks=("exit_zero", "within_two_seconds", "clients_closed"),
    pulse_only=True,
    timeout=20,
    alone=True,
)
def lifecycle_sigterm(ctx):
    srv = ctx.start_pulse()
    conns = [ctx.conn(srv) for _ in range(2)]
    try:
        conns[0].command("PING")
        conns[1].send(b"*1\r\n$4\r\nPI")
        rc, elapsed = srv.signal_and_wait(signal.SIGTERM, 2.0)
        ctx.check("exit_zero", rc == 0, f"rc={rc}")
        ctx.check("within_two_seconds", elapsed <= 2.0, f"elapsed={elapsed:.3f}s")
        ctx.check(
            "clients_closed",
            conns[0].expect_closed(1.0) and conns[1].expect_closed(1.0),
            "clients were not closed",
        )
    finally:
        for c in conns:
            c.close()


@test(
    "lifecycle_port_in_use",
    checks=("exit_code", "message"),
    pulse_only=True,
    timeout=20,
)
def lifecycle_port_in_use(ctx):
    listener, port = make_listener()
    try:
        rc, out, err = pulse_expect_exit(
            ctx,
            ["--host", "127.0.0.1", "--port", str(port)],
            timeout=5.0,
        )
    finally:
        listener.close()
    ctx.check("exit_code", rc == 1, f"rc={rc} stderr={err!r}")
    text = err.decode("utf-8", "replace")
    ctx.check(
        "message",
        bool(text.strip()) and "pulse:" in text and "listen" in text and str(port) in text,
        f"stderr={text!r}",
    )


@test(
    "lifecycle_bad_flags",
    checks=(
        "unknown_flag", "missing_flag_value", "bad_port_text",
        "port_too_high", "port_negative", "missing_host_value",
        "missing_port_value", "extra_positional", "stderr_message",
    ),
    pulse_only=True,
    timeout=40,
)
def lifecycle_bad_flags(ctx):
    cases = [
        ("unknown_flag", ["--host", "127.0.0.1", "--port", "0", "--bogus"]),
        ("missing_flag_value", ["--host", "127.0.0.1", "--port", "0", "--aof"]),
        ("bad_port_text", ["--port", "0", "--host", "127.0.0.1", "--port", "abc"]),
        ("port_too_high", ["--port", "0", "--host", "127.0.0.1", "--port", "65536"]),
        ("port_negative", ["--port", "0", "--host", "127.0.0.1", "--port", "-1"]),
        ("missing_host_value", ["--host", "127.0.0.1", "--port", "0", "--host"]),
        ("missing_port_value", ["--host", "127.0.0.1", "--port", "0", "--port"]),
        ("extra_positional", ["--host", "127.0.0.1", "--port", "0", "extra"]),
    ]
    all_messages = True
    for name, args in cases:
        rc, out, err = pulse_expect_exit(ctx, args, timeout=3.0)
        ctx.check(name, rc == 1, f"args={args} rc={rc} stderr={err!r}")
        if not err.strip():
            all_messages = False
    ctx.check("stderr_message", all_messages, "some bad flag case had empty stderr")


@test(
    "lifecycle_port_zero",
    checks=("ready_line", "real_port", "ping_works"),
    pulse_only=True,
    timeout=20,
)
def lifecycle_port_zero(ctx):
    srv = ctx.start_pulse(port=0)
    err_log = srv.stderr_text()
    out_log = srv.stdout_text()
    m = re.search(r"(?m)^(pulse: ready on 127\.0\.0\.1:(\d+))\r?$", err_log)
    ctx.check(
        "ready_line",
        m is not None and srv.ready_line == m.group(1),
        f"stderr={err_log[-500:]!r} stdout={out_log[-200:]!r}",
    )
    port = int(m.group(2)) if m else 0
    ctx.check(
        "real_port",
        0 < port <= 65535 and port == srv.port and port != 0,
        f"port={port} srv.port={srv.port}",
    )
    ctx.check("ping_works", ping_ok(srv.host, srv.port), "PING on port 0 server failed")


@test(
    "lifecycle_idle_cpu",
    checks=("cpu_under_limit", "alive"),
    pulse_only=True,
    timeout=20,
    alone=True,
)
def lifecycle_idle_cpu(ctx):
    srv = ctx.start_pulse()
    socks = []
    try:
        for _ in range(50):
            s = socket.create_connection((srv.host, srv.port), timeout=3.0)
            s.settimeout(10.0)
            socks.append(s)
        time.sleep(0.3)

        def cpu_seconds(pid):
            with open(f"/proc/{pid}/stat", "r", encoding="ascii") as f:
                data = f.read()
            rp = data.rfind(")")
            fields = data[rp + 2:].split()
            utime = int(fields[11])
            stime = int(fields[12])
            ticks = os.sysconf("SC_CLK_TCK")
            return (utime + stime) / ticks

        c0 = cpu_seconds(srv.proc.pid)
        time.sleep(2.0)
        c1 = cpu_seconds(srv.proc.pid)
        delta = c1 - c0
        ctx.check("cpu_under_limit", delta < 0.1, f"CPU delta {delta:.3f}s over 2s")
        alive = srv.proc.poll() is None and ping_ok(srv.host, srv.port)
        ctx.check("alive", alive, "server died or stopped answering during idle test")
    finally:
        for s in socks:
            try:
                s.close()
            except OSError:
                pass


# ---------------------------------------------------------------------------
# Runner


def run_one(test_obj):
    tmpdir = tempfile.mkdtemp(prefix="pulse-it-")
    ctx = Ctx(tmpdir, test_obj.checks)
    result = {"error": None}

    def target():
        try:
            test_obj.fn(ctx)
            missing = ctx.missing_checks()
            if missing:
                raise AssertionError(f"checks did not run: {missing}")
        except BaseException as e:
            result["error"] = f"{type(e).__name__}: {e}"

    worker = threading.Thread(target=target, name=f"test-{test_obj.name}", daemon=True)
    worker.start()
    worker.join(timeout=test_obj.timeout)
    if worker.is_alive():
        err = f"timed out after {test_obj.timeout}s"
        cleanup_servers()
        cleanup_tmp(tmpdir, ctx)
        return False, err
    if result["error"] is not None:
        err = result["error"]
        stray = [
            t.name for t in threading.enumerate()
            if t is not threading.main_thread() and t is not worker and t.is_alive()
        ]
        cleanup_servers()
        cleanup_tmp(tmpdir, ctx)
        if stray:
            err += f"; unfinished threads {stray}"
        return False, err
    stray = [
        t.name for t in threading.enumerate()
        if t is not threading.main_thread() and t is not worker and t.is_alive()
    ]
    cleanup_servers()
    cleanup_tmp(tmpdir, ctx)
    if stray:
        return False, f"unfinished threads: {stray}"
    return True, ""


def run_tests(tests, jobs):
    """Yields the result of each test, in order. Up to `jobs` run at once.

    Each has a process of its own, because run_one stops every server and looks at every thread in its process.
    """
    global PORT_SHARE
    fork = multiprocessing.get_context("fork")
    running, results, started = {}, {}, 0

    def child(test, pipe):
        os.setpgid(0, 0)
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        pipe.send(run_one(test))

    try:
        for i in range(len(tests)):
            while i not in results:
                while started < len(tests) and len(running) < (1 if tests[started].alone else jobs):
                    PORT_SHARE = (min(set(range(jobs)) - {share for _, _, share in running.values()}), jobs)
                    ours, theirs = fork.Pipe(duplex=False)
                    process = fork.Process(target=child, args=(tests[started], theirs))
                    process.start()
                    theirs.close()
                    running[ours] = (started, process, PORT_SHARE[0])
                    started += 1
                for pipe in multiprocessing.connection.wait(running):
                    number, process, _ = running[pipe]
                    try:
                        results[number] = pipe.recv()
                    except EOFError:
                        results[number] = (False, "the process of the test ended early")
                    process.join()
                    pipe.close()
                    del running[pipe]
            yield results.pop(i)
    finally:
        for _, process, _ in running.values():
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                process.kill()
            process.join()


def cleanup_tmp(tmpdir, ctx):
    for srv in list(ctx.servers):
        try:
            srv.stop(timeout=1.0)
        except Exception:
            pass
    try:
        shutil.rmtree(tmpdir, ignore_errors=True)
    except Exception:
        pass


def check_tools(pulse_path):
    global REDIS_SERVER, REDIS_CLI, PULSE_BIN
    missing = []
    REDIS_SERVER = shutil.which("redis-server")
    if not REDIS_SERVER:
        missing.append("redis-server")
    REDIS_CLI = shutil.which("redis-cli")
    if not REDIS_CLI:
        missing.append("redis-cli")
    if missing:
        print(
            "integration.py: missing on PATH: " + ", ".join(missing) +
            " (install the redis-server and redis-tools packages, or brew install redis)",
            file=sys.stderr,
        )
        sys.exit(2)
    if pulse_path is not None:
        p = os.path.abspath(pulse_path)
        if not (os.path.isfile(p) and os.access(p, os.X_OK)):
            print(f"integration.py: pulse binary not found or not executable: {pulse_path}", file=sys.stderr)
            sys.exit(2)
        PULSE_BIN = p



@test(
    "set_smove_expired_destination",
    checks=("moves", "fillers", "alive"),
    timeout=30,
)
def set_smove_expired_destination(ctx):
    srv = ctx.start_target()
    moves_ok = True
    fillers_ok = True
    with ctx.conn(srv) as c:
        for order in (0, 1):
            for fillers in (0, 1, 2):
                expect_raw(c, ("FLUSHDB",), b"+OK\r\n")
                if order == 0:
                    expect_raw(c, ("SADDEX", "dst", "PX", "40", "MEMBERS", "1", "e"), b":1\r\n")
                    for j in range(fillers):
                        expect_raw(c, ("SET", f"f{j}", "v"), b"+OK\r\n")
                    expect_raw(c, ("SADD", "src", "only"), b":1\r\n")
                else:
                    expect_raw(c, ("SADD", "src", "only"), b":1\r\n")
                    for j in range(fillers):
                        expect_raw(c, ("SET", f"f{j}", "v"), b"+OK\r\n")
                    expect_raw(c, ("SADDEX", "dst", "PX", "40", "MEMBERS", "1", "e"), b":1\r\n")
                time.sleep(0.08)
                raw, _ = c.command("SMOVE", "src", "dst", "only")
                if raw != b":1\r\n":
                    moves_ok = False
                _, sm = c.command("SMEMBERS", "dst")
                if sm != (b"*", [(b"$", b"only")]):
                    fillers_ok = False
                expect_raw(c, ("EXISTS", "src"), b":0\r\n")
                for j in range(fillers):
                    raw, _ = c.command("GET", f"f{j}")
                    if raw != reply_bulk(b"v"):
                        fillers_ok = False
                expect_raw(c, ("DBSIZE",), reply_int(fillers + 1))
    ctx.check("moves", moves_ok, "SMOVE into an expired destination did not move")
    ctx.check("fillers", fillers_ok, "keys around the expired destination changed")
    ctx.check("alive", srv.proc.poll() is None and ping_ok(srv.host, srv.port), "server died")


@test(
    "set_member_expiry_aof_replay",
    checks=("read_purge", "readd", "diffstore", "unionstore", "multi_db"),
    pulse_only=True,
    timeout=40,
)
def set_member_expiry_aof_replay(ctx):
    path = os.path.join(ctx.tmpdir, "set-members.aof")
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        c.command("SADDEX", "k", "PX", "60", "MEMBERS", "1", "m")
        c.command("SADD", "k", "stay")
        c.command("SADDEX", "r", "PX", "60", "MEMBERS", "1", "e")
        c.command("SADD", "da", "x", "y")
        c.command("SADD", "db", "z")
        c.command("SADDEX", "db", "PX", "60", "MEMBERS", "1", "x")
        c.command("SADDEX", "ua", "PX", "60", "MEMBERS", "1", "q")
        c.command("SADD", "ua", "w")
        c.command("SADD", "ub", "q")
        c.command("SELECT", "1")
        c.command("SADDEX", "m1", "PX", "60", "MEMBERS", "1", "old")
        c.command("SADD", "m1", "stay")
        c.command("SELECT", "0")
        time.sleep(0.14)
        c.command("SISMEMBER", "k", "m")
        c.command("SADD", "k", "m")
        c.command("SISMEMBER", "r", "e")
        c.command("SDIFFSTORE", "dd", "da", "db")
        c.command("SUNIONSTORE", "ud", "ua", "ub")
        c.command("SELECT", "1")
        c.command("MULTI")
        c.command("SISMEMBER", "m1", "old")
        c.command("SADD", "m1", "new")
        c.command("EXEC")
        time.sleep(0.05)
    srv.signal_and_wait(signal.SIGINT, 3.0)
    srv2 = ctx.start_pulse(aof=path)
    with ctx.conn(srv2) as c:
        def smembers(key):
            raw, parsed = c.command("SMEMBERS", key)
            if parsed[0] != b"*" or parsed[1] is None:
                raise AssertionError(f"SMEMBERS {key} reply {raw!r}")
            return sorted(x[1] for x in parsed[1])

        ctx.check("read_purge", smembers("r") == [], f"r={smembers('r')!r}")
        ctx.check("readd", smembers("k") == [b"m", b"stay"], f"k={smembers('k')!r}")
        ctx.check("diffstore", smembers("dd") == [b"x", b"y"], f"dd={smembers('dd')!r}")
        raw, _ = c.command("STTL", "ud", "MEMBERS", "1", "q")
        ctx.check("unionstore", smembers("ud") == [b"q", b"w"] and raw == b"*1\r\n:-1\r\n", f"ud={smembers('ud')!r} sttl={raw!r}")
        expect_raw(c, ("SELECT", "1"), b"+OK\r\n")
        ctx.check("multi_db", smembers("m1") == [b"new", b"stay"], f"m1={smembers('m1')!r}")


@test(
    "set_union_many_keys",
    checks=("union", "card", "store", "expiry", "many keys"),
    timeout=30,
    alone=True,
)
def set_union_many_keys(ctx):
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        expected = set()
        for i in range(8):
            members = [f"m{(i + j) % 20}" for j in range(5)]
            expect_raw(c, ("SADD", f"u{i}", *members), b":5\r\n")
            if i not in (3, 7):
                expected.update(m.encode() for m in members)
        c.command("DEL", "u3", "u7")
        expect_raw(c, ("SADDEX", "e0", "EX", "100", "MEMBERS", "1", "m"), b":1\r\n")
        expect_raw(c, ("SADDEX", "e1", "EX", "200", "MEMBERS", "1", "m"), b":1\r\n")
        expected.add(b"m")
        keys = [f"u{i}" for i in range(10)] + ["e0", "e1"]
        _, got = c.command("SUNION", *keys)
        got_set = set(x[1] for x in got[1])
        ctx.check("union", got[0] == b"*" and got_set == expected, f"got={sorted(got_set)!r} want={sorted(expected)!r}")
        raw, _ = c.command("SUNIONCARD", str(len(keys)), *keys)
        raw3, _ = c.command("SUNIONCARD", str(len(keys)), *keys, "LIMIT", "3")
        ctx.check("card", raw == reply_int(len(expected)) and raw3 == b":3\r\n", f"card={raw!r} limit3={raw3!r}")
        raw, _ = c.command("SUNIONSTORE", "out", *keys)
        _, sm = c.command("SMEMBERS", "out")
        sttl, _ = c.command("STTL", "out", "MEMBERS", "1", "m")
        ctx.check("store", raw == reply_int(len(expected)) and set(x[1] for x in sm[1]) == expected, f"store={raw!r} sm={sm!r}")
        m = re.fullmatch(rb"\*1\r\n:(\d+)\r\n", sttl)
        ctx.check("expiry", m is not None and 199 <= int(m.group(1)) <= 200, f"sttl={sttl!r}")
        # One member with an expiry doesn't make the work members times keys.
        for i in range(1000):
            c.command("SADD", f"w{i}", *(f"w{i}:{j}" for j in range(100)))
        c.command("SADDEX", "w0", "EX", "100", "MEMBERS", "1", "timed")
        began = time.monotonic()
        raw, _ = c.command("SUNIONSTORE", "out", *(f"w{i}" for i in range(1000)))
        took = time.monotonic() - began
        ctx.check("many keys", raw == b":100001\r\n" and took < 1.5, f"got={raw!r} took={took:.2f}")


@test(
    "sort_repeated_long_weight",
    checks=("reply", "memory"),
    timeout=30,
)
def sort_repeated_long_weight(ctx):
    srv = ctx.start_target()

    def peak_kb():
        with open(f"/proc/{srv.proc.pid}/status", "r", encoding="ascii") as f:
            return next(int(line.split()[1]) for line in f if line.startswith("VmHWM"))

    with ctx.conn(srv) as c:
        c.command("SET", "w_1", "x" * 1_000_000)
        c.command("SET", "w_2", "x" * 999_999 + "a")
        c.command("RPUSH", "l", *["1", "2"] * 200)
        before = peak_kb()
        _, got = c.command("SORT", "l", "BY", "w_*", "ALPHA")
        ctx.check("reply", [x[1] for x in got[1]] == [b"2"] * 200 + [b"1"] * 200, f"got={got!r}"[:300])
        grown = peak_kb() - before
        ctx.check("memory", grown < 60_000, f"the peak grew by {grown} kB")


@test(
    "set_expiry_cost_growth",
    checks=("sismember", "sadd", "scard"),
    pulse_only=True,
    timeout=60,
)
def set_expiry_cost_growth(ctx):
    srv = ctx.start_pulse()
    pid = srv.proc.pid

    def cpu_ns():
        with open(f"/proc/{pid}/schedstat", "r", encoding="ascii") as f:
            return int(f.read().split()[0])

    def batch_cost(c, args):
        payload = resp(*args) * 1000
        best = None
        for _ in range(3):
            before = cpu_ns()
            c.send(payload)
            for _ in range(1000):
                c.read_reply_raw()
            delta = cpu_ns() - before
            if best is None or delta < best:
                best = delta
        if best < 1:
            best = 1
        return best

    def measure(size):
        key = f"e{size}"
        with ctx.conn(srv) as c:
            for start in range(0, size, 1000):
                args = ["SADD", key] + [f"{key}:{j}" for j in range(start, start + 1000)]
                c.command(*args)
            args = ["SADDEX", key, "EX", "10000", "MEMBERS", "1000"]
            args += [f"{key}:{j}" for j in range(1000)]
            c.command(*args)
            # Warm up this connection and the key.
            c.command("SISMEMBER", key, f"{key}:5")
            return {
                "sismember": batch_cost(c, ["SISMEMBER", key, f"{key}:5"]),
                "sadd": batch_cost(c, ["SADD", key, f"{key}:5"]),
                "scard": batch_cost(c, ["SCARD", key]),
            }

    small = measure(10000)
    large = measure(100000)
    for op in ("sismember", "sadd", "scard"):
        ratio = large[op] / small[op]
        ctx.check(op, ratio < 3.0, f"{op} grew {ratio:.2f}x ({small[op]}ns -> {large[op]}ns)")


@test(
    "geo_search_finds_every_place",
    checks=("radius", "box", "order", "store"),
    pulse_only=True,
    timeout=60,
)
def geo_search_finds_every_place(ctx):
    """Compares searches with the distance to every place, also around the poles and over 180 degrees."""
    earth = 6372797.560856
    rng = random.Random(8)

    def dist(a, b):
        u = math.sin((math.radians(b[1]) - math.radians(a[1])) / 2)
        v = math.sin((math.radians(b[0]) - math.radians(a[0])) / 2)
        return 2 * earth * math.asin(math.sqrt(u * u + math.cos(math.radians(a[1])) * math.cos(math.radians(b[1])) * v * v))

    def in_box(c, p, width, height):
        if earth * abs(math.radians(p[1]) - math.radians(c[1])) > height / 2:
            return False
        return dist((c[0], p[1]), p) <= width / 2

    srv = ctx.start_pulse()
    with ctx.conn(srv) as c:
        spots = [(rng.uniform(-180, 180), rng.uniform(-85, 85)) for _ in range(1500)]
        spots += [((rng.uniform(178, 182) + 180) % 360 - 180, rng.uniform(-20, 20)) for _ in range(500)]
        spots += [(rng.uniform(-180, 180), rng.uniform(80, 85)) for _ in range(500)]
        args = ["GEOADD", "g"]
        for i, (lon, lat) in enumerate(spots):
            args += [repr(lon), repr(lat), f"p{i}"]
        c.command(*args)
        names = [f"p{i}".encode() for i in range(len(spots))]
        _, got = c.command("GEOPOS", "g", *names)
        at = {n: (float(p[1][0][1]), float(p[1][1][1])) for n, p in zip(names, got[1])}
        bad = {"radius": [], "box": [], "order": [], "store": []}
        for i in range(300):
            lon, lat = rng.choice(spots) if i % 2 else (rng.uniform(-180, 180), rng.uniform(-85, 85))
            center = (lon, lat)
            size = 10 ** rng.uniform(3.5, 7.2)
            where = ("FROMLONLAT", repr(lon), repr(lat))
            want = {n for n, p in at.items() if dist(center, p) <= size}
            _, got = c.command("GEOSEARCH", "g", *where, "BYRADIUS", repr(size), "m", "ASC")
            found = [x[1] for x in got[1]]
            if set(found) != want or len(found) != len(want):
                bad["radius"].append((center, size, len(found), len(want)))
            far = [dist(center, at[n]) for n in found]
            if any(b < a - 1e-3 for a, b in zip(far, far[1:])):
                bad["order"].append((center, size))
            _, got = c.command("GEOSEARCH", "g", *where, "BYRADIUS", repr(size), "m", "ASC", "COUNT", "7")
            if [dist(center, at[x[1]]) for x in got[1]] != far[:7]:
                bad["order"].append((center, size, "count"))
            raw, _ = c.command("GEOSEARCHSTORE", "out", "g", *where, "BYRADIUS", repr(size), "m")
            if raw != reply_int(len(want)) or c.command("ZCARD", "out")[0] != raw:
                bad["store"].append((center, size, raw))
            high = min(size, 1.5e7)
            want = {n for n, p in at.items() if in_box(center, p, size, high)}
            _, got = c.command("GEOSEARCH", "g", *where, "BYBOX", repr(size), repr(high), "m")
            if {x[1] for x in got[1]} != want:
                bad["box"].append((center, size, high, len(got[1]), len(want)))
        for name, wrong in bad.items():
            ctx.check(name, not wrong, f"{len(wrong)} of 300 searches: {wrong[:3]!r}")


@test(
    "geo_edges",
    checks=("on_the_edge", "opposite_side", "any_far_cells"),
    timeout=20,
)
def geo_edges(ctx):
    """Expected replies are those of Redis 8.12.2."""
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        c.command("GEOADD", "q", "-3.3703110399192564", "-54.728284083250905", "a", "-3.349735933258266", "-7.281122150092472", "b")
        _, got = c.command("GEORADIUSBYMEMBER", "q", "a", "5277372.537782358", "m")
        ctx.check("on_the_edge", [x[1] for x in got[1]] == [b"a", b"b"], f"got {got!r}")
        # Due south, and far away.
        for lon, lat, to_lon, to_lat, radius in (
            ("79.82759134822481", "3.4637116173230993", "79.82759134822481", "-74.70956215385436", "8694923.793125596"),
            ("3.66", "79.79", "62.46", "-50.91", "1.5005288780241814e+7"),
        ):
            c.command("DEL", "k")
            c.command("GEOADD", "k", lon, lat, "a", to_lon, to_lat, "b")
            _, got = c.command("GEORADIUSBYMEMBER", "k", "a", radius, "m", "ASC")
            ctx.check("on_the_edge", [x[1] for x in got[1]] == [b"a", b"b"], f"{radius}: got {got!r}")
        c.command("DEL", "k")
        c.command("GEOADD", "k", "133.20841566161772", "3.8629153719042506", "a", "133.32943638367072", "3.335162186134375", "b")
        _, got = c.command("GEOSEARCH", "k", "FROMMEMBER", "a", "BYBOX", "50000000", "117400.31454690702", "m", "ASC")
        ctx.check("on_the_edge", [x[1] for x in got[1]] == [b"a", b"b"], f"height: got {got!r}")
        c.command("GEOADD", "n", "57.6762136", "41.7394320", "a", "-122.3237916", "-41.7394294", "b")
        _, got = c.command("GEODIST", "n", "a", "b")
        ctx.check("opposite_side", got[1] == b"20020733.4628", f"got {got!r}")
        c.command("DEL", "k")
        c.command("GEOADD", "k", "76.00966812957226", "48.84122272029475", "o", "-103.9903182", "-48.8412336", "x", "-103.9903409", "-48.8412145", "y")
        _, got = c.command("GEORADIUSBYMEMBER", "k", "o", "30000000", "m", "ASC")
        ctx.check("opposite_side", [x[1] for x in got[1]] == [b"o", b"y", b"x"], f"got {got!r}")
        # Every place is far from the center, in cells on all sides of it.
        spots = [(lon, lat) for lon in (4.0, 6.0) for lat in (50.0, 52.0)]
        for i, (lon, lat) in enumerate(spots):
            c.command("GEOADD", "z", str(lon), str(lat), f"p{i}")
        bad = []
        for lon, lat in [(5.0, 51.0)] + spots:
            for count in range(1, 5):
                _, got = c.command("GEOSEARCH", "z", "FROMLONLAT", str(lon), str(lat), "BYRADIUS", "400", "km", "COUNT", str(count), "ANY")
                if len({x[1] for x in got[1]}) != count:
                    bad.append((lon, lat, count, got))
        ctx.check("any_far_cells", not bad, f"{bad[:3]!r}")


@test(
    "hyperloglog_odd_values",
    checks=("large_value", "cut_value", "infinite_count"),
    timeout=30,
    alone=True,
)
def hyperloglog_odd_values(ctx):
    head = b"HYLL\x01" + bytes(10) + b"\x80"
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        # Runs far past the last register. An add must not copy all of them for every element.
        c.command("SET", "large", head + bytes(10_000_000))
        began = time.monotonic()
        c.command("PFADD", "large", *(f"e{i}" for i in range(1000)))
        took = time.monotonic() - began
        ctx.check("large_value", took < 1.0, f"1000 adds took {took:.2f}s")
        # The last run misses its second byte.
        for i in range(200):
            c.command("SET", "cut", head + b"q\xa6\x84M")
            c.command("PFADD", "cut", f"e{i}", f"f{i}", f"g{i}")
        raw, _ = c.command("PING")
        ctx.check("cut_value", raw == b"+PONG\r\n", f"got {raw!r}")
        c.command("SET", "full", b"HYLL\x00" + bytes(10) + b"\x80" + b"\xff" * 12288)
        raw, _ = c.command("PFCOUNT", "full")
        ctx.check("infinite_count", raw == b":-9223372036854775808\r\n", f"got {raw!r}")


@test(
    "aof_hyperloglog_restart",
    checks=("counts", "same_bytes"),
    pulse_only=True,
    timeout=40,
)
def aof_hyperloglog_restart(ctx):
    path = os.path.join(ctx.tmpdir, "hll.aof")
    srv = ctx.start_pulse(aof=path)
    keys = ("small", "large", "both", "copy")
    with ctx.conn(srv) as c:
        for i in range(0, 20000, 500):
            c.command("PFADD", "large", *(f"e{j}" for j in range(i, i + 500)))
        c.command("PFADD", "small", *(f"s{j}" for j in range(100)))
        c.command("PFMERGE", "both", "small", "large")
        c.command("PFMERGE", "copy", "small")
        counts = [int(c.command("PFCOUNT", k)[1][1]) for k in keys]
        close = [abs(n - want) <= want * 0.03 for n, want in zip(counts, (100, 20000, 20100, 100))]
        union = int(c.command("PFCOUNT", "small", "large")[1][1])
        ctx.check("counts", all(close) and union == counts[2], f"counts={counts} union={union}")
        before = [c.command("GET", k)[0] for k in keys]
    srv.signal_and_wait(signal.SIGKILL, 3.0)
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        after = [c.command("GET", k)[0] for k in keys]
        ctx.check("same_bytes", after == before, f"differs: {[k for k, a, b in zip(keys, after, before) if a != b]}")


@test(
    "dump_restore_all_types",
    checks=("restored", "expiry", "bad_payload_keeps_key", "restart"),
    pulse_only=True,
    timeout=40,
)
def dump_restore_all_types(ctx):
    path = os.path.join(ctx.tmpdir, "restore.aof")
    srv = ctx.start_pulse(aof=path)
    far = "4102444800000"
    look = {
        "str": ("GET",), "num": ("GET",), "list": ("LRANGE", "0", "-1"), "long": ("LRANGE", "0", "-1"),
        "ints": ("SMEMBERS",), "set": ("SMEMBERS",), "timed": ("SPEXPIRETIME", "MEMBERS", "2", "m", "p"),
        "hash": ("HGETALL",), "big": ("HGETALL",), "hx": ("HPEXPIRETIME", "FIELDS", "2", "f", "g"),
        "z": ("ZRANGE", "0", "-1", "WITHSCORES"), "zbig": ("ZRANGE", "0", "-1", "WITHSCORES"),
        "x": ("XRANGE", "-", "+"),
    }

    def state(c, prefix):
        out = {}
        for k, (cmd, *rest) in look.items():
            v = c.command(cmd, prefix + k, *rest)[0]
            out[k] = (v, c.command("OBJECT", "ENCODING", prefix + k)[0])
        out["groups"] = c.command("XINFO", "GROUPS", prefix + "x")[0]
        # How long the consumer had the entry changes between two calls.
        out["pending"] = re.sub(rb"(\r\nc\r\n):\d+", rb"\1:n", c.command("XPENDING", prefix + "x", "g", "-", "+", "10")[0])
        return out

    with ctx.conn(srv) as c:
        c.command("SET", "str", "ab" * 500)
        c.command("SET", "num", "-70000")
        c.command("RPUSH", "list", "a", "-1", "4095", "-4097", "40000", "9000000", "3000000000", "-9223372036854775808", "")
        c.command("RPUSH", "long", "z" * 9000, *(f"item{i}" for i in range(3000)))
        c.command("SADD", "ints", "3", "70000", "-1")
        c.command("SADD", "set", "a", "b", "1")
        c.command("SADDEX", "timed", "PXAT", far, "MEMBERS", "1", "m")
        c.command("SADD", "timed", "p")
        c.command("HSET", "hash", "f", "v", "n", "12")
        c.command("HSET", "big", "f", "v" * 100, "g", "1")
        c.command("HSET", "hx", "f", "v", "g", "w")
        c.command("HPEXPIREAT", "hx", far, "FIELDS", "1", "f")
        c.command("ZADD", "z", "1", "a", "2.5", "b", "inf", "c", "-0", "d")
        c.command("ZADD", "zbig", *(x for i in range(200) for x in (str(i / 3), f"m{i}")))
        for i in ("1-1", "1-2", "5-0"):
            c.command("XADD", "x", i, "f", i, "g", "7")
        c.command("XADD", "x", "6-0", "other", "v")
        c.command("XGROUP", "CREATE", "x", "g", "0")
        c.command("XREADGROUP", "GROUP", "g", "c", "COUNT", "2", "STREAMS", "x", ">")
        c.command("XNACK", "x", "g", "FAIL", "IDS", "1", "1-2")
        c.command("XDEL", "x", "5-0")
        for k in look:
            payload = c.command("DUMP", k)[1][1]
            expect_raw(c, ("RESTORE", "r:" + k, "0", payload), b"+OK\r\n")
        want = state(c, "")
        got = state(c, "r:")
        ctx.check("restored", got == want, f"differ: {[(k, want[k], got[k]) for k in want if want[k] != got[k]]!r}"[:600])
        payload = c.command("DUMP", "str")[1][1]
        expect_raw(c, ("RESTORE", "r:str", "100000", payload, "REPLACE"), b"+OK\r\n")
        ttl = _c_ttl(c, "r:str")
        ctx.check("expiry", 95 <= ttl <= 100, f"ttl={ttl}")
        # The checksum is right, but the set has the same member twice.
        twice = b"\x02\x02\x01a\x01a\x11\x00"
        twice += crc64_jones(twice).to_bytes(8, "little")
        raw = c.command("RESTORE", "r:list", "0", twice, "REPLACE")[0]
        kept = c.command("LLEN", "r:list")[0]
        ctx.check("bad_payload_keeps_key", raw == b"-ERR Bad data format\r\n" and kept == b":9\r\n", f"{raw!r} {kept!r}")
        before = state(c, "r:")
    srv.signal_and_wait(signal.SIGKILL, 3.0)
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        after = state(c, "r:")
        ctx.check("restart", after == before and 90 <= _c_ttl(c, "r:str") <= 100, f"differ: {[k for k in after if after[k] != before[k]]}")


@test(
    "dump_restore_hostile",
    checks=("nothing", "added", "length", "only_deleted", "read", "duration", "version_16_only", "version_17_only", "counters", "deleted", "huge_list", "name_kept_once", "name_compared_once", "one_block", "memory", "same_node_id", "trim", "ziplist", "idle", "still_there"),
    pulse_only=True,
    timeout=40,
    alone=True,
)
def dump_restore_hostile(ctx):
    top = 2**64 - 1

    def size(v):
        return bytes([v]) if v < 64 else b"\x81" + struct.pack(">Q", v)

    def pack(items):
        """A listpack of small numbers and short strings."""
        out = []
        for x in items:
            if isinstance(x, bytes):
                one = bytes([0x80 | len(x)]) + x
            elif 0 <= x < 128:
                one = bytes([x])
            else:
                one = b"\xf4" + struct.pack("<q", x)
            out.append(one + bytes([len(one)]))
        out = b"".join(out)
        return struct.pack("<IH", len(out) + 7, min(len(items), 65535)) + out + b"\xff"

    def stream(entries, length, last, added, groups=b"\x00", duration=100, counters=(0, 0)):
        """Entries are (sequence, deleted) and all belong to millisecond 1."""
        dead = sum(d for _, d in entries)
        items = [len(entries) - dead, dead, 1, b"f", 0]
        for seq, gone in entries:
            items += [2 | gone, 0, seq - entries[0][0], b"v", 4]
        node = pack(items)
        body = b"\x1b\x01\x10" + struct.pack(">QQ", 1, entries[0][0]) + size(len(node)) + node
        body += size(length) + size(1) + size(last) + size(1) + size(1) + b"\x00\x00" + size(added) + groups
        return body + size(duration) + size(100) + b"\x00" + size(counters[0]) + size(counters[1])

    def seal(body):
        body += b"\x11\x00"
        return body + crc64_jones(body).to_bytes(8, "little")

    refused = {
        "nothing": b"",
        "added": stream([(1, 0), (2, 0)], 2, 2, 1),
        "length": stream([(1, 0)], 2, 1, 5),
        "only_deleted": stream([(1, 1)], 0, 1, 1),
        "read": stream([(1, 0)], 1, 1, 1, groups=b"\x01\x01g\x01\x01\x02\x00\x00\x00"),
        "duration": stream([(1, 0)], 1, 1, 1, duration=2**63 - 1),
    }
    srv = ctx.start_pulse()
    with ctx.conn(srv) as c:
        for name, body in refused.items():
            raw = c.command("RESTORE", "k", "0", seal(body))[0]
            ctx.check(name, raw == b"-ERR Bad data format\r\n", repr(raw))
        # Versions 16 and 17 with nothing else, whose first byte reads as the type of a hash or sorted set.
        for version in (16, 17):
            raw = c.command("RESTORE", "k", "0", bytes([version]) + bytes(9))[0]
            ctx.check(f"version_{version}_only", raw == b"-ERR Bad data format\r\n", repr(raw))
        # Counters at their end go round.
        expect_raw(c, ("RESTORE", "c", "0", seal(stream([(1, 0)], 1, 1, 1, counters=(top, top)))), b"+OK\r\n")
        first = c.command("XADD", "c", "IDMP", "p", "i", "*", "f", "v")[0]
        again = c.command("XADD", "c", "IDMP", "p", "i", "*", "f", "v")[0]
        info = c.command("XINFO", "STREAM", "c")[0]
        ok = first == again and b"$10\r\niids-added\r\n:0\r\n$15\r\niids-duplicates\r\n:0\r\n" in info
        ctx.check("counters", ok, repr((first, again, info)))
        # One live entry and many deleted ones took time that grew with the square of their number.
        many = [(1, 0)] + [(i, 1) for i in range(2, 100_002)]
        dump = stream(many, 1, 100_001, 100_001) + b"\x11\x00" + bytes(8)
        start = time.monotonic()
        expect_raw(c, ("RESTORE", "d", "0", dump), b"+OK\r\n")
        took = time.monotonic() - start
        ctx.check("deleted", took < 1.5, f"took {took:.2f} s")
        # 450 kB that would become a list of 20 million items.
        run = 150_000
        total = 8 + 264 * run + 1
        packed = b"\x07" + struct.pack("<IH", total, 65535) + b"\x00\x01" + b"\xe0\xff\x01" * run + b"\x00\xff"
        body = b"\x12\x01\x02\xc3" + size(len(packed)) + size(total) + packed
        raw = c.command("RESTORE", "l", "0", body + b"\x11\x00" + bytes(8))[0]
        ctx.check("huge_list", raw == b"-ERR Bad data format\r\n", repr(raw))
        # 1,000 entries with one name of 1 MB, which compresses to 4 kB. The name was copied for each
        # entry when the first entry has names of its own, and for each block when deleted entries
        # with higher IDs start new ones. When the first entry spells the name out, each one compared it.
        long = 1_000_000

        def named(first, rest, count, dead):
            name_head, name_tail = b"\xf0" + struct.pack("<I", long), bytes([0x3D, 0x84, 0xC5])
            start = pack([count, dead, 1])[6:-1] + name_head
            parts = [start, None, name_tail + pack([0])[6:-1]]
            if first == "same":
                parts += [pack([0, 0, 0, 1])[6:-1] + name_head, None, name_tail + pack([5, 6])[6:-1]]
            else:
                parts[-1] += pack(first)[6:-1]
            parts[-1] += pack(rest)[6:-1] + b"\xff"
            total = 6 + sum(long if x is None else len(x) for x in parts)
            parts[0] = struct.pack("<IH", total, 65535) + parts[0]
            lzf = b""
            for x in parts:
                if x is None:
                    left = long - 1
                    lzf += b"\x00n" + b"\xe0\xff\x00" * (left // 264)
                    left %= 264
                    while left:
                        lzf += bytes([min(left, 32) - 1]) + b"n" * min(left, 32)
                        left -= min(left, 32)
                else:
                    lzf += b"".join(bytes([len(x[i : i + 32]) - 1]) + x[i : i + 32] for i in range(0, len(x), 32))
            body = b"\x1b\x01\x10" + struct.pack(">QQ", 1, 0) + b"\xc3" + size(len(lzf)) + size(total) + lzf
            return body + size(count) + size(1) + size(99_999) + bytes(4) + size(count + dead) + b"\x00" + size(100) + size(100) + bytes(3) + b"\x11\x00" + bytes(8)

        same = [x for i in range(1, 1001) for x in (2, 0, i, 5, 4)]
        apart = [x for i in range(1, 1001) for x in (2, 0, i, 5, 4, 3, 0, i + 5000, 5, 4)]
        own = [0, 0, 0, 33] + [x for i in range(33) for x in (b"k%d" % i, 5)] + [70]
        # Forget the peak that the list above left.
        with open(f"/proc/{srv.proc.pid}/clear_refs", "w") as f:
            f.write("5")
        for check, payload in (
            ("name_kept_once", named(own, same, 1001, 0)),
            ("name_compared_once", named("same", same, 1001, 0)),
            ("one_block", named([], apart, 1000, 1000)),
        ):
            start = time.monotonic()
            raw = c.command("RESTORE", check, "0", payload)[0]
            took = time.monotonic() - start
            last = c.command("XREVRANGE", check, "+", "-", "COUNT", "1")[0]
            ok = raw == b"+OK\r\n" and b"$6\r\n1-1000\r\n" in last and b"n" * long in last and took < 0.5
            ctx.check(check, ok, f"{raw!r} {len(last)} took {took:.2f} s")
        with open(f"/proc/{srv.proc.pid}/status") as f:
            peak = next(int(x.split()[1]) for x in f if x.startswith("VmHWM"))
        ctx.check("memory", peak < 200_000, f"peak {peak} kB")
        # Two nodes with the first ID 5-0 made XINFO STREAM end the server.
        nodes = b""
        for ms in (1, 2):
            node = pack([1, 0, 1, b"f", 0, 2, ms, 0, b"v", 4])
            nodes += b"\x10" + struct.pack(">QQ", 5, 0) + size(len(node)) + node
        twins = b"\x1b\x02" + nodes + bytes([2, 7, 0, 6, 0, 0, 0, 2, 0]) + size(100) + size(100) + bytes(3)
        raw = c.command("RESTORE", "twins", "0", seal(twins))[0]
        ctx.check("same_node_id", raw == b"-ERR Bad data format\r\n", repr(raw))
        # Each entry that XTRIM removes looked at all those removed before it.
        whole = stream([(i, 0) for i in range(1, 200_001)], 200_000, 200_000, 200_000)
        expect_raw(c, ("RESTORE", "whole", "0", whole + b"\x11\x00" + bytes(8)), b"+OK\r\n")
        start = time.monotonic()
        raw = c.command("XTRIM", "whole", "MAXLEN", "101000")[0]
        took = time.monotonic() - start
        first = c.command("XRANGE", "whole", "-", "+", "COUNT", "1")[0]
        ctx.check("trim", raw == b":99000\r\n" and b"1-99001\r\n" in first and took < 0.7, f"{raw!r} {first!r} took {took:.2f} s")
        # The header of a ziplist says where the last item is and how many there are, and each item
        # how long the one before it was.
        good = struct.pack("<IIH", 17, 13, 2) + b"\x00\x01a\x03\x01b\xff"
        good = struct.pack("<I", len(good)) + good[4:]
        replies = []
        for at, value in ((None, 0), (4, 10), (8, 3), (13, 2)):
            z = bytearray(good)
            if at is not None:
                z[at] = value
            replies.append(c.command("RESTORE", "zl", "0", seal(b"\x0a" + size(len(z)) + bytes(z)), "REPLACE")[0])
        ctx.check("ziplist", replies == [b"+OK\r\n"] + [b"-ERR Bad data format\r\n"] * 3, repr(replies))
        # The clock for idle times has 24 bits.
        expect_raw(c, ("RESTORE", "zl", "0", seal(b"\x00\x01a"), "REPLACE", "IDLETIME", "20000000"), b"+OK\r\n")
        idle = c.command("OBJECT", "IDLETIME", "zl")[0]
        ctx.check("idle", idle in (b":3222784\r\n", b":3222785\r\n"), repr(idle))
        ctx.check("still_there", c.command("PING")[0] == b"+PONG\r\n", "no reply")



@test("replication_pair", checks=("sync", "write", "wait", "readonly", "reconnect"), timeout=60)
def replication_pair(ctx):
    """A master and its replica sync, stream, wait for ACKs and reconnect after a cut."""
    master = ctx.start_target()
    replica = ctx.start_target()
    m = ctx.conn(master)
    r = ctx.conn(replica)
    try:
        expect_raw(m, ("SET", "pre", "value"), b"+OK\r\n")
        expect_raw(r, ("REPLICAOF", "127.0.0.1", master.port), b"+OK\r\n")
        deadline = time.monotonic() + 8.0
        synced = False
        while time.monotonic() < deadline:
            if r.command("GET", "pre")[0] == b"$5\r\nvalue\r\n":
                synced = True
                break
            time.sleep(0.03)
        ctx.check("sync", synced, "initial data did not arrive")
        expect_raw(m, ("SET", "streamed", "1"), b"+OK\r\n")
        ctx.check("wait", m.command("WAIT", "1", "3000")[0] == b":1\r\n", "WAIT did not see the replica")
        ctx.check("write", r.command("GET", "streamed")[0] == b"$1\r\n1\r\n", "streamed write missing")
        expect_raw(r, ("SET", "local", "x"), b"-READONLY You can't write against a read only replica.\r\n")
        ctx.check("readonly", True)
        m.command("CLIENT", "KILL", "TYPE", "replica")
        time.sleep(0.15)
        expect_raw(m, ("SET", "after", "2"), b"+OK\r\n")
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline:
            if r.command("GET", "after")[0] == b"$1\r\n2\r\n":
                ctx.check("reconnect", True)
                break
            time.sleep(0.05)
        else:
            ctx.check("reconnect", False, "write after the cut did not arrive")
    finally:
        m.close()
        r.close()


@test("script_replication", checks=("eval", "fcall", "rdb", "readonly"), timeout=60)
def script_replication(ctx):
    """Script and function writes stream to replicas and functions travel in the snapshot."""
    master = ctx.start_target()
    replica = ctx.start_target()
    fresh = ctx.start_target()
    m = ctx.conn(master)
    r = ctx.conn(replica)
    f = ctx.conn(fresh)
    try:
        expect_raw(m, ("SET", "pre", "value"), b"+OK\r\n")
        expect_raw(r, ("REPLICAOF", "127.0.0.1", master.port), b"+OK\r\n")
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline and r.command("GET", "pre")[0] != b"$5\r\nvalue\r\n":
            time.sleep(0.03)
        script = "redis.call('SET', KEYS[1], ARGV[1]); redis.call('SET', KEYS[2], ARGV[2]); return 1"
        expect_raw(m, ("EVAL", script, "2", "e1", "e2", "a", "b"), b":1\r\n")
        expect_raw(m, ("WAIT", "1", "3000"), b":1\r\n")
        ctx.check("eval", r.command("GET", "e1")[0] == b"$1\r\na\r\n" and r.command("GET", "e2")[0] == b"$1\r\nb\r\n",
                  "EVAL writes did not replicate")
        lib = ("#!lua name=replscript\n"
               "redis.register_function('setpair', function(keys, args) "
               "redis.call('SET', keys[1], args[1]); redis.call('SET', keys[2], args[2]); return 1 end)")
        expect_raw(m, ("FUNCTION", "LOAD", "REPLACE", lib), b"$10\r\nreplscript\r\n")
        expect_raw(m, ("FCALL", "setpair", "2", "f1", "f2", "u", "v"), b":1\r\n")
        expect_raw(m, ("WAIT", "1", "3000"), b":1\r\n")
        ctx.check("fcall", r.command("GET", "f1")[0] == b"$1\r\nu\r\n" and r.command("GET", "f2")[0] == b"$1\r\nv\r\n",
                  "FCALL writes did not replicate")
        expect_raw(f, ("REPLICAOF", "127.0.0.1", master.port), b"+OK\r\n")
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline and f.command("GET", "pre")[0] != b"$5\r\nvalue\r\n":
            time.sleep(0.03)
        listed = f.command("FUNCTION", "LIST")[0]
        ctx.check("rdb", b"replscript" in listed and f.command("GET", "f2")[0] == b"$1\r\nv\r\n",
                  "snapshot did not carry functions or data")
        expect_raw(f, ("FCALL", "setpair", "2", "x", "y", "1", "2"),
                   b"-READONLY You can't write against a read only replica.\r\n")
        ctx.check("readonly", f.command("FCALL", "setpair", "2", "x", "y", "1", "2")[0] ==
                  b"-READONLY You can't write against a read only replica.\r\n", "FCALL write gate differs")
    finally:
        m.close()
        r.close()
        f.close()


@test("migrate_pair", checks=("move", "delete", "ttl", "busy", "nokey"), timeout=60)
def migrate_pair(ctx):
    """MIGRATE moves values, TTLs and deletes the source keys."""
    source = ctx.start_target()
    dest = ctx.start_target()
    s = ctx.conn(source)
    d = ctx.conn(dest)
    try:
        expect_raw(s, ("SET", "one", "1"), b"+OK\r\n")
        expect_raw(s, ("RPUSH", "list", "a", "b"), b":2\r\n")
        expect_raw(s, ("PEXPIRE", "one", "60000"), b":1\r\n")
        expect_raw(s, ("MIGRATE", "127.0.0.1", dest.port, "one", "0", "2000"), b"+OK\r\n")
        ctx.check("move", d.command("GET", "one")[0] == b"$1\r\n1\r\n", "value did not arrive")
        ctx.check("delete", s.command("GET", "one")[0] == b"$-1\r\n", "source key stayed")
        ttl = d.command("PTTL", "one")[0]
        ctx.check("ttl", ttl.startswith(b":") and int(ttl[1:-2]) > 1000, f"bad TTL {ttl!r}")
        expect_raw(s, ("MIGRATE", "127.0.0.1", dest.port, "list", "0", "2000", "REPLACE"), b"+OK\r\n")
        ctx.check("busy", d.command("LRANGE", "list", "0", "-1")[0] == b"*2\r\n$1\r\na\r\n$1\r\nb\r\n", "list did not move")
        expect_raw(s, ("MIGRATE", "127.0.0.1", dest.port, "missing", "0", "2000"), b"+NOKEY\r\n")
        ctx.check("nokey", True)
    finally:
        s.close()
        d.close()


@test("vector_replication", checks=("p_sync", "p_stream", "redis_sync", "redis_stream", "redis_to_pulse", "migrate"),
      pulse_only=True, timeout=90)
def vector_replication(ctx):
    """Vector sets replicate, full sync and MIGRATE between Pulse and Redis."""
    def vcheck(c, key, want):
        for name, attr in want.items():
            if c.command("VISMEMBER", key, name)[0] != b":1\r\n":
                return False
            if attr is not None and c.command("VGETATTR", key, name)[0] != b"$" + str(len(attr)).encode() + b"\r\n" + attr.encode() + b"\r\n":
                return False
            if attr is None and c.command("VGETATTR", key, name)[0] not in (b"$-1\r\n", b"_\r\n"):
                return False
        return c.command("VCARD", key)[0] == b":" + str(len(want)).encode() + b"\r\n"
    def waitv(c, key, want, timeout=10.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                if vcheck(c, key, want):
                    return True
            except Exception:
                pass
            time.sleep(0.03)
        return False
    master = ctx.start_target()
    replica = ctx.start_target()
    redis_replica = ctx.start_redis(["--repl-diskless-sync", "no"])
    m = ctx.conn(master)
    r = ctx.conn(replica)
    rr = ctx.conn(redis_replica)
    try:
        expect_raw(m, ("VADD", "v", "REDUCE", "2", "VALUES", "4", "1", "2", "3", "4", "a", "NOQUANT", "SETATTR", '{"tag":"a"}'), b":1\r\n")
        expect_raw(m, ("VADD", "v", "REDUCE", "2", "VALUES", "4", "0", "1", "0", "1", "b", "NOQUANT"), b":1\r\n")
        expect_raw(r, ("REPLICAOF", "127.0.0.1", master.port), b"+OK\r\n")
        ctx.check("p_sync", waitv(r, "v", {"a": '{"tag":"a"}', "b": None}), "vector snapshot did not reach Pulse replica")
        expect_raw(m, ("VADD", "v", "REDUCE", "2", "VALUES", "4", "1", "0", "1", "0", "c", "NOQUANT", "SETATTR", '{"tag":"c"}'), b":1\r\n")
        expect_raw(m, ("VREM", "v", "a"), b":1\r\n")
        expect_raw(m, ("WAIT", "1", "3000"), b":1\r\n")
        ctx.check("p_stream", vcheck(r, "v", {"b": None, "c": '{"tag":"c"}'}), "vector stream write missing on Pulse replica")
        expect_raw(rr, ("REPLICAOF", "127.0.0.1", master.port), b"+OK\r\n")
        ctx.check("redis_sync", waitv(rr, "v", {"b": None, "c": '{"tag":"c"}'}), "vector snapshot did not reach Redis replica")
        expect_raw(m, ("VADD", "v", "REDUCE", "2", "VALUES", "4", "0", "0", "1", "1", "d", "NOQUANT"), b":1\r\n")
        expect_raw(m, ("VSETATTR", "v", "b", '{"n":2}'), b":1\r\n")
        expect_raw(m, ("VREM", "v", "b"), b":1\r\n")
        expect_raw(m, ("WAIT", "2", "4000"), b":2\r\n")
        ctx.check("redis_stream", vcheck(rr, "v", {"c": '{"tag":"c"}', "d": None}), "vector stream write missing on Redis replica")
        # Redis as master, Pulse as replica.
        rmaster = ctx.start_redis()
        ps = ctx.start_target()
        rm = ctx.conn(rmaster)
        ps_c = ctx.conn(ps)
        try:
            expect_raw(rm, ("VADD", "rv", "REDUCE", "2", "VALUES", "4", "1", "2", "3", "4", "x", "NOQUANT", "SETATTR", '{"r":1}'), b":1\r\n")
            expect_raw(rm, ("VADD", "rv", "REDUCE", "2", "VALUES", "4", "0", "1", "0", "1", "y", "NOQUANT"), b":1\r\n")
            expect_raw(ps_c, ("REPLICAOF", "127.0.0.1", rmaster.port), b"+OK\r\n")
            ok = waitv(ps_c, "rv", {"x": '{"r":1}', "y": None})
            expect_raw(rm, ("VADD", "rv", "REDUCE", "2", "VALUES", "4", "1", "0", "1", "0", "z", "NOQUANT"), b":1\r\n")
            expect_raw(rm, ("WAIT", "1", "3000"), b":1\r\n")
            ctx.check("redis_to_pulse", ok and vcheck(ps_c, "rv", {"x": '{"r":1}', "y": None, "z": None}),
                      "Redis vector replication to Pulse failed")
        finally:
            rm.close()
            ps_c.close()
        # MIGRATE vectors Pulse -> Pulse, Pulse -> Redis and Redis -> Pulse.
        src = ctx.start_target()
        pdest = ctx.start_target()
        rdest = ctx.start_redis()
        sc = ctx.conn(src)
        pc = ctx.conn(pdest)
        rc = ctx.conn(rdest)
        try:
            for key, target, conn_t in (("mv1", pdest, pc), ("mv2", rdest, rc)):
                expect_raw(sc, ("VADD", key, "REDUCE", "2", "VALUES", "4", "1", "2", "3", "4", "a", "NOQUANT", "SETATTR", '{"m":1}'), b":1\r\n")
                expect_raw(sc, ("VADD", key, "REDUCE", "2", "VALUES", "4", "0", "1", "0", "1", "b", "NOQUANT"), b":1\r\n")
                expect_raw(sc, ("MIGRATE", "127.0.0.1", target.port, key, "0", "3000"), b"+OK\r\n")
                ctx.check("migrate", sc.command("EXISTS", key)[0] == b":0\r\n" and
                          vcheck(conn_t, key, {"a": '{"m":1}', "b": None}), f"vector MIGRATE to {target.port} failed")
            rsrc = ctx.start_redis()
            rsc = ctx.conn(rsrc)
            try:
                expect_raw(rsc, ("VADD", "mv3", "REDUCE", "2", "VALUES", "4", "1", "2", "3", "4", "a", "NOQUANT", "SETATTR", '{"m":3}'), b":1\r\n")
                expect_raw(rsc, ("MIGRATE", "127.0.0.1", pdest.port, "mv3", "0", "3000"), b"+OK\r\n")
                ctx.check("migrate", rsc.command("EXISTS", "mv3")[0] == b":0\r\n" and
                          vcheck(pc, "mv3", {"a": '{"m":3}'}), "Redis to Pulse vector MIGRATE failed")
            finally:
                rsc.close()
        finally:
            sc.close()
            pc.close()
            rc.close()
    finally:
        m.close()
        r.close()
        rr.close()


@test("tls_replication", checks=("sync", "stream", "announce", "override", "wrong_ca", "wrong_name"),
      pulse_only=True, timeout=90)
def tls_replication(ctx):
    """Pulse to Pulse replication over TLS, announced ports, and bad certificates refused."""
    files = tls_files(ctx)
    ports = []
    while len(ports) < 8:
        p = free_port()
        if p not in ports:
            ports.append(p)
    mport, mtls, rport, rtls, badport, badtls, badname_port, badname_tls = ports
    m = ctx.start_pulse(port=mport, extra_args=tls_server_args(ctx, mtls, auth="no") + ["--tls-replication", "yes"])
    mc = ctx.conn(m)
    big = "x" * 200000
    expect_raw(mc, ("SET", "pre", "v"), b"+OK\r\n")
    expect_raw(mc, ("SET", "big", big), b"+OK\r\n")
    r = ctx.start_pulse(port=rport, extra_args=tls_server_args(ctx, rtls, auth="no") + ["--tls-replication", "yes"])
    rc = ctx.conn(r)
    try:
        expect_raw(rc, ("REPLICAOF", "127.0.0.1", str(mtls)), b"+OK\r\n")
        deadline = time.monotonic() + 10.0
        synced = False
        while time.monotonic() < deadline:
            try:
                info = rc.command("INFO", "replication")[0]
                if b"master_link_status:up" in info and rc.command("GET", "pre")[0] == b"$1\r\nv\r\n":
                    synced = rc.command("STRLEN", "big")[0] == b":200000\r\n"
                    if synced:
                        break
            except Exception:
                pass
            time.sleep(0.05)
        ctx.check("sync", synced, "initial snapshot did not arrive over TLS")
        info = rc.command("INFO", "replication")[0]
        ctx.check("sync", b"master_port:" + str(mtls).encode() in info, info[:200])
        expect_raw(mc, ("SET", "streamed", "1"), b"+OK\r\n")
        expect_raw(mc, ("WAIT", "1", "3000"), b":1\r\n")
        ctx.check("stream", rc.command("GET", "streamed")[0] == b"$1\r\n1\r\n", "streamed write missing over TLS")
        minfo = mc.command("INFO", "replication")[0].decode()
        slave = [l for l in minfo.splitlines() if l.startswith("slave0:")]
        ctx.check("announce", any(f"port={rtls}," in l and "state=online" in l for l in slave), slave)
        expect_raw(rc, ("CONFIG", "SET", "replica-announce-port", "22222"), b"+OK\r\n")
        mc.command("CLIENT", "KILL", "TYPE", "replica")
        deadline = time.monotonic() + 8.0
        seen = False
        while time.monotonic() < deadline:
            minfo = mc.command("INFO", "replication")[0].decode()
            slave = [l for l in minfo.splitlines() if l.startswith("slave0:")]
            if any("port=22222," in l and "state=online" in l for l in slave):
                seen = True
                break
            time.sleep(0.05)
        ctx.check("override", seen, "replica-announce-port was not used")
        # Wrong CA: the server certificate is signed by root.pem, not other.pem.
        bad = ctx.start_pulse(port=badport, extra_args=tls_server_args(ctx, badtls, ca="other.pem", auth="no") +
                              ["--tls-replication", "yes"])
        bc = ctx.conn(bad)
        try:
            expect_raw(bc, ("REPLICAOF", "127.0.0.1", str(mtls)), b"+OK\r\n")
            time.sleep(0.8)
            binfo = bc.command("INFO", "replication")[0]
            ctx.check("wrong_ca", bc.command("PING")[0] == b"+PONG\r\n" and b"master_link_status:up" not in binfo
                      and bc.command("GET", "pre")[0] == b"$-1\r\n", "wrong CA was accepted")
        finally:
            bc.close()
        # Wrong host name passed by tls-expected-peer-name.
        named = ctx.start_pulse(port=badname_port, extra_args=tls_server_args(ctx, badname_tls, auth="no") +
                                ["--tls-replication", "yes", "--tls-expected-peer-name", "wrong.example"])
        nc = ctx.conn(named)
        try:
            expect_raw(nc, ("REPLICAOF", "127.0.0.1", str(mtls)), b"+OK\r\n")
            time.sleep(0.8)
            ninfo = nc.command("INFO", "replication")[0]
            ctx.check("wrong_name", nc.command("PING")[0] == b"+PONG\r\n" and b"master_link_status:up" not in ninfo
                      and nc.command("GET", "pre")[0] == b"$-1\r\n", "wrong peer name was accepted")
        finally:
            nc.close()
    finally:
        mc.close()
        rc.close()


def enc(*args):
    out = b"*%d\r\n" % len(args)
    for a in args:
        b = a if isinstance(a, bytes) else str(a).encode()
        out += b"$%d\r\n" % len(b) + b + b"\r\n"
    return out


@test("journal_consumers", checks=("aof", "backup", "offsets"), pulse_only=True, timeout=60)
def journal_consumers(ctx):
    """Pipelined writes before the journal owner changes are not dropped for replicas."""
    master = ctx.start_pulse()
    replica = ctx.start_pulse()
    m = ctx.conn(master)
    r = ctx.conn(replica)
    try:
        expect_raw(m, ("SET", "pre", "v"), b"+OK\r\n")
        expect_raw(r, ("REPLICAOF", "127.0.0.1", str(master.port)), b"+OK\r\n")
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline and r.command("GET", "pre")[0] != b"$1\r\nv\r\n":
            time.sleep(0.03)
        m.send(enc("SET", "racekey", "raceval") + enc("CONFIG", "SET", "appendonly", "yes"))
        assert m.read_reply_raw()[0].startswith(b"+OK")
        assert m.read_reply_raw()[0].startswith(b"+OK")
        expect_raw(m, ("WAIT", "1", "2000"), b":1\r\n")
        ctx.check("aof", r.command("GET", "racekey")[0] == b"$7\r\nraceval\r\n", "AOF switch dropped a pipelined write")
        expect_raw(m, ("CONFIG", "SET", "appendonly", "no"), b"+OK\r\n")
        expect_raw(m, ("BACKUP", "START"), b"+OK\r\n")
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline:
            if b"incrementing" in m.command("BACKUP", "INFO")[0]:
                break
            time.sleep(0.03)
        m.send(enc("SET", "racebackup", "vb") + enc("BACKUP", "SEAL"))
        assert m.read_reply_raw()[0].startswith(b"+OK")
        assert m.read_reply_raw()[0].startswith(b"+OK")
        expect_raw(m, ("WAIT", "1", "2000"), b":1\r\n")
        ctx.check("backup", r.command("GET", "racebackup")[0] == b"$2\r\nvb\r\n", "BACKUP seal dropped a pipelined write")
        expect_raw(m, ("SET", "last", "1"), b"+OK\r\n")
        expect_raw(m, ("WAIT", "1", "2000"), b":1\r\n")
        mi = m.command("INFO", "replication")[0].decode()
        ri = r.command("INFO", "replication")[0].decode()
        mo = re.search(r"master_repl_offset:(\d+)", mi).group(1)
        ro = re.search(r"slave_repl_offset:(\d+)", ri).group(1)
        ctx.check("offsets", mo == ro, f"{mo} != {ro}")
    finally:
        m.close()
        r.close()


@test("wait_aof_sync", checks=("everysec", "no", "always"), pulse_only=True, timeout=60)
def wait_aof_sync(ctx):
    """WAITAOF local counts only fsynced bytes for every appendfsync mode."""
    def two(reply, a, b):
        return reply == f"*2\r\n:{a}\r\n:{b}\r\n".encode()
    for mode, key in (("everysec", "everysec"), ("no", "no"), ("always", "always")):
        d = os.path.join(ctx.tmpdir, "aof-" + mode)
        os.makedirs(d, exist_ok=True)
        path = os.path.join(d, "appendonly.aof")
        srv = ctx.start_pulse(aof=path, extra_args=["--appendfsync", mode])
        c = ctx.conn(srv)
        try:
            before = c.command("WAITAOF", "0", "0", "0")[0]
            assert two(before, 1, 0), (mode, before)
            expect_raw(c, ("SET", "a", "1"), b"+OK\r\n")
            imm = c.command("WAITAOF", "0", "0", "0")[0]
            if mode == "always":
                ctx.check(key, two(imm, 1, 0), imm)
            else:
                ctx.check(key, two(imm, 0, 0), imm)
                waited = c.command("WAITAOF", "1", "0", "100")[0]
                ctx.check(key, two(waited, 0, 0), waited)
                time.sleep(1.15)
                later = c.command("WAITAOF", "0", "0", "0")[0]
                if mode == "everysec":
                    ctx.check(key, two(later, 1, 0), later)
                else:
                    ctx.check(key, two(later, 0, 0), later)
        finally:
            c.close()


@test("migrate_edges", checks=("huge", "port", "partial"), pulse_only=True, timeout=40)
def migrate_edges(ctx):
    """MIGRATE rejects huge port numbers, accepts huge timeouts, and deletes keys only once confirmed."""
    source = ctx.start_pulse()
    dest = ctx.start_pulse()
    s = ctx.conn(source)
    d = ctx.conn(dest)
    try:
        expect_raw(s, ("SET", "k", "v"), b"+OK\r\n")
        expect_raw(s, ("MIGRATE", "127.0.0.1", str(dest.port), "k", "0", str(2**63 - 1)), b"+OK\r\n")
        ctx.check("huge", d.command("GET", "k")[0] == b"$1\r\nv\r\n" and s.command("GET", "k")[0] == b"$-1\r\n",
                  "huge timeout migration failed")
        expect_raw(s, ("SET", "wrap", "v"), b"+OK\r\n")
        raw = s.command("MIGRATE", "127.0.0.1", str(65536 + dest.port), "wrap", "0", "1000")[0]
        ctx.check("port", raw.startswith(b"-IOERR error or timeout writing to target instance") and
                  d.command("GET", "wrap")[0] == b"$-1\r\n" and s.command("GET", "wrap")[0] == b"$1\r\nv\r\n", raw)
        ls = socket.socket()
        ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        ls.bind(("127.0.0.1", 0))
        ls.listen(1)
        fake_port = ls.getsockname()[1]
        def fake():
            try:
                cs, _ = ls.accept()
                time.sleep(0.05)
                try:
                    while True:
                        got = cs.recv(65536)
                        if not got or b"RESTORE" in got:
                            break
                except Exception:
                    pass
                cs.sendall(b"+OK\r\n+OK\r\n")
                time.sleep(0.05)
                cs.close()
            finally:
                ls.close()
        t = threading.Thread(target=fake, daemon=True)
        t.start()
        expect_raw(s, ("SET", "a", "va"), b"+OK\r\n")
        expect_raw(s, ("SET", "b", "vb"), b"+OK\r\n")
        raw = s.command("MIGRATE", "127.0.0.1", str(fake_port), "", "0", "800", "KEYS", "a", "b")[0]
        ctx.check("partial", raw == b"-IOERR error or timeout reading to target instance\r\n" and
                  s.command("GET", "a")[0] == b"$-1\r\n" and s.command("GET", "b")[0] == b"$2\r\nvb\r\n", raw)
        t.join(1)
    finally:
        s.close()
        d.close()


def _fake_master_once(ready, reply_bytes, stop):
    s = socket.socket()
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind(("127.0.0.1", 0))
    s.listen(8)
    s.settimeout(0.05)
    ready.append(s.getsockname()[1])
    try:
        while not stop.is_set():
            try:
                c, _ = s.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                c.settimeout(0.05)
                buf = b""
                deadline = time.monotonic() + 1.0
                while time.monotonic() < deadline and b"PSYNC" not in buf and not stop.is_set():
                    try:
                        got = c.recv(4096)
                    except socket.timeout:
                        got = b""
                    if got:
                        buf += got
                if b"PSYNC" in buf:
                    c.sendall(b"+PONG\r\n+OK\r\n+OK\r\n" + reply_bytes)
            except Exception:
                pass
            finally:
                c.close()
    finally:
        s.close()


@test("full_sync_edges", checks=("flushdb", "truncated", "temp", "buffer_limit"), pulse_only=True, timeout=60)
def full_sync_edges(ctx):
    """Failed full syncs keep old data and remove temp files; buffer limit falls back to disk."""
    stop = threading.Event()
    threads = []
    try:
        for mode, frame in (("flushdb", b"$EOF:" + b"a" * 40 + b"\r\nREDIS0017" + b"x" * 40),
                            ("disabled", b"$200\r\nREDIS0017" + b"x" * 40)):
            ready = []
            t = threading.Thread(target=_fake_master_once, args=(ready, frame, stop), daemon=True)
            threads.append(t)
            t.start()
            while not ready:
                time.sleep(0.02)
            srv = ctx.start_pulse(extra_args=["--repl-diskless-load", mode])
            c = ctx.conn(srv)
            try:
                expect_raw(c, ("SET", "old", "keep"), b"+OK\r\n")
                expect_raw(c, ("REPLICAOF", "127.0.0.1", str(ready[0])), b"+OK\r\n")
                time.sleep(0.6)
                ctx.check("flushdb" if mode == "flushdb" else "truncated",
                          c.command("GET", "old")[0] == b"$4\r\nkeep\r\n" and c.command("PING")[0] == b"+PONG\r\n",
                          "truncated full sync destroyed old data")
            finally:
                c.close()
            left = [n for n in os.listdir(srv.tmpdir) if n.startswith("temp-")]
            ctx.check("temp", len(left) == 0, left)
        stop.set()
        for t in threads:
            t.join(1.0)
        # Buffer limit spills to disk instead of failing the sync.
        master = ctx.start_pulse()
        mc = ctx.conn(master)
        val = "".join(random.choice("0123456789abcdef") for _ in range(4000))
        for i in range(80):
            mc.command("SET", f"big{i}", val)
        replica = ctx.start_pulse(extra_args=["--repl-diskless-load", "swapdb", "--replica-full-sync-buffer-limit", "64kb"])
        rc = ctx.conn(replica)
        try:
            expect_raw(rc, ("REPLICAOF", "127.0.0.1", str(master.port)), b"+OK\r\n")
            deadline = time.monotonic() + 10.0
            synced = False
            while time.monotonic() < deadline:
                if rc.command("GET", "big79")[0] == f"$4000\r\n{val}\r\n".encode() and rc.command("DBSIZE")[0] == b":80\r\n":
                    synced = True
                    break
                time.sleep(0.05)
            ctx.check("buffer_limit", synced, "buffer limit blocked the full sync")
        finally:
            mc.close()
            rc.close()
    finally:
        stop.set()


def _start_same_pulse(ctx, port, d, extra_args=None):
    srv = ServerProc("pulse", port, d, extra_args=extra_args)
    ctx.servers.append(srv)
    srv.start()
    return srv


def _fake_handshake_to_psync(c):
    buf = b""
    while True:
        while b"\r\n" not in buf:
            got = c.recv(4096)
            if not got:
                raise EOFError
            buf += got
        line, buf = buf.split(b"\r\n", 1)
        if not line.startswith(b"*"):
            continue
        n = int(line[1:])
        args = []
        for _ in range(n):
            while b"\r\n" not in buf:
                got = c.recv(4096)
                if not got:
                    raise EOFError
                buf += got
            h, buf = buf.split(b"\r\n", 1)
            ln = int(h[1:])
            while len(buf) < ln + 2:
                got = c.recv(4096)
                if not got:
                    raise EOFError
                buf += got
            args.append(buf[:ln])
            buf = buf[ln + 2:]
        name = args[0].upper()
        if name == b"PSYNC":
            return
        c.sendall(b"+PONG\r\n" if name == b"PING" else b"+OK\r\n")


def _wait_get(conn, key, value, timeout=8.0):
    want = value if isinstance(value, bytes) else str(value).encode()
    return wait_until(lambda: conn.command("GET", key)[0] == reply_bulk(want), timeout)


@test(
    "full_sync_aof_durability",
    checks=("old_data", "restart", "load_kill", "rewrite_kill", "disk_full", "backup", "modes", "subreplica", "switch_on"),
    pulse_only=True,
    timeout=150,
    alone=True,
)
def full_sync_aof_durability(ctx):
    """A replica with AOF starts its log from the full-sync snapshot, atomically and for every consumer."""
    dbg = ["--enable-debug-command", "yes"]
    master = ctx.start_pulse(extra_args=dbg)
    mc = ctx.conn(master, timeout=30)
    try:
        for i in range(100):
            expect_raw(mc, ("SET", f"k{i}", f"v{i}"), b"+OK\r\n")
        expect_raw(mc, ("HSET", "h", "a", "1"), b":1\r\n")
        # Old AOF data is removed by a full sync and the new snapshot survives SIGKILL.
        d = os.path.join(ctx.tmpdir, "fsobj")
        os.mkdir(d)
        port = free_port()
        srv = _start_same_pulse(ctx, port, d, ["--appendonly", "yes"] + dbg)
        rc = ctx.conn(srv, timeout=30)
        expect_raw(rc, ("SET", "old0", "x"), b"+OK\r\n")
        expect_raw(rc, ("REPLICAOF", "127.0.0.1", str(master.port)), b"+OK\r\n")
        ctx.check("old_data", _wait_get(rc, "k99", "v99", 12.0), "full sync did not arrive")
        expect_raw(rc, ("DEBUG", "JOURNAL"), b"+OK\r\n")
        expect_raw(mc, ("SET", "after", "yes"), b"+OK\r\n")
        expect_raw(mc, ("WAIT", "1", "3000"), b":1\r\n")
        ctx.check("old_data", _wait_get(rc, "after", "yes", 5.0) and
                  rc.command("EXISTS", "old0")[0] == b":0\r\n" and
                  rc.command("HGET", "h", "a")[0] == b"$1\r\n1\r\n",
                  "live replica kept old data or lost the snapshot")
        rc.close()
        srv.signal_and_wait(signal.SIGKILL, 3.0)
        srv = _start_same_pulse(ctx, port, d, ["--appendonly", "yes"] + dbg)
        rc = ctx.conn(srv, timeout=30)
        ctx.check("restart", rc.command("GET", "k99")[0] == b"$3\r\nv99\r\n" and
                  rc.command("GET", "after")[0] == b"$3\r\nyes\r\n" and
                  rc.command("HGET", "h", "a")[0] == b"$1\r\n1\r\n" and
                  rc.command("EXISTS", "old0")[0] == b":0\r\n",
                  "restarted replica lost synced keys or resurrected old ones")
        expect_raw(rc, ("DEBUG", "JOURNAL"), b"+OK\r\n")
        rc.close()
        srv.kill_now()

        # SIGKILL while the RDB is still arriving leaves the old log whole.
        ls = socket.socket()
        ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        ls.bind(("127.0.0.1", 0))
        ls.listen(2)
        fport = ls.getsockname()[1]
        sent = threading.Event()
        hold = threading.Event()
        def partial_master():
            try:
                c, _ = ls.accept()
                c.settimeout(2.0)
                _fake_handshake_to_psync(c)
                c.sendall(b"+FULLRESYNC " + b"a" * 40 + b" 0\r\n$100000\r\nREDIS0017" + b"x" * 50)
                sent.set()
                hold.wait(5.0)
                c.close()
            except Exception:
                pass
            finally:
                ls.close()
        t = threading.Thread(target=partial_master, daemon=True)
        t.start()
        dl = os.path.join(ctx.tmpdir, "fsload")
        os.mkdir(dl)
        lport = free_port()
        srv = _start_same_pulse(ctx, lport, dl, ["--appendonly", "yes"] + dbg)
        rc = ctx.conn(srv, timeout=30)
        expect_raw(rc, ("SET", "old0", "x"), b"+OK\r\n")
        expect_raw(rc, ("REPLICAOF", "127.0.0.1", str(fport)), b"+OK\r\n")
        ctx.check("load_kill", sent.wait(3.0) and wait_until(lambda: info_of(rc).get("master_sync_in_progress") == "1", 3.0),
                  "partial snapshot did not start")
        rc.close()
        srv.signal_and_wait(signal.SIGKILL, 3.0)
        hold.set()
        t.join(2.0)
        srv = _start_same_pulse(ctx, lport, dl, ["--appendonly", "yes"] + dbg)
        rc = ctx.conn(srv, timeout=30)
        ctx.check("load_kill", rc.command("GET", "old0")[0] == b"$1\r\nx\r\n" and
                  rc.command("GET", "k99")[0] == b"$-1\r\n", "kill during load mixed or lost the log")
        rc.close()
        srv.kill_now()

        # SIGKILL while the new base is being written leaves the old log whole.
        big = b"R" * (32 * 1024 * 1024)
        expect_raw(mc, ("SET", "big", big), b"+OK\r\n", "big master value")
        dw = os.path.join(ctx.tmpdir, "fsrewrite")
        os.mkdir(dw)
        wport = free_port()
        srv = _start_same_pulse(ctx, wport, dw, ["--appendonly", "yes"] + dbg)
        rc = ctx.conn(srv, timeout=30)
        expect_raw(rc, ("SET", "old0", "x"), b"+OK\r\n")
        expect_raw(rc, ("REPLICAOF", "127.0.0.1", str(master.port)), b"+OK\r\n")
        saw_temp = False
        deadline = time.monotonic() + 20.0
        ad = os.path.join(dw, "appendonlydir")
        while time.monotonic() < deadline:
            try:
                if any(n.endswith(".rewrite") for n in os.listdir(ad)):
                    saw_temp = True
                    break
            except OSError:
                pass
            time.sleep(0.001)
        rc.close()
        srv.signal_and_wait(signal.SIGKILL, 3.0)
        ctx.check("rewrite_kill", saw_temp, "rewrite temp was not observed")
        srv = _start_same_pulse(ctx, wport, dw, ["--appendonly", "yes"] + dbg)
        rc = ctx.conn(srv, timeout=30)
        ctx.check("rewrite_kill", rc.command("GET", "old0")[0] == b"$1\r\nx\r\n" and
                  rc.command("EXISTS", "big")[0] == b":0\r\n", "kill during rewrite mixed or lost the log")
        rc.close()
        srv.kill_now()
        expect_raw(mc, ("DEL", "big"), b":1\r\n")

        # A full disk during the snapshot rewrite keeps the old data whole live and after restart.
        dfbig = b"Q" * 2_000_000
        expect_raw(mc, ("SET", "dfbig", dfbig), b"+OK\r\n")
        dd = os.path.join(ctx.tmpdir, "fsdisk")
        os.mkdir(dd)
        dport = free_port()
        script = "trap '' XFSZ; ulimit -f 100; exec \"$0\" --host 127.0.0.1 --port \"$1\" --dir \"$2\" --save '' --appendonly yes --appendfsync always --repl-diskless-load swapdb --enable-debug-command yes"
        if NETWORK == "epoll":
            script += " --epoll"
        procs = []
        def limited_start():
            p = subprocess.Popen(["/bin/sh", "-c", script, PULSE_BIN, str(dport), dd],
                                 stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd=dd)
            procs.append(p)
            assert wait_until(lambda: ping_ok("127.0.0.1", dport), 10.0), "limited replica did not start"
            return p
        p = limited_start()
        try:
            with Conn("127.0.0.1", dport, timeout=30.0) as c:
                expect_raw(c, ("SET", "old0", "x"), b"+OK\r\n")
                expect_raw(c, ("REPLICAOF", "127.0.0.1", str(master.port)), b"+OK\r\n")
                assert wait_until(lambda: info_of(c).get("master_total_sync_attempts", "0") >= "2", 8.0)
                ctx.check("disk_full", c.command("GET", "old0")[0] == b"$1\r\nx\r\n" and
                          c.command("EXISTS", "dfbig")[0] == b":0\r\n" and
                          info_of(c).get("master_link_status") == "down",
                          "full disk mixed old and new data")
            p.kill()
            p.wait(timeout=5.0)
            p = limited_start()
            with Conn("127.0.0.1", dport, timeout=30.0) as c:
                ctx.check("disk_full", c.command("GET", "old0")[0] == b"$1\r\nx\r\n" and
                          c.command("EXISTS", "dfbig")[0] == b":0\r\n", "restart after full disk lost old data")
                try:
                    c.command("SHUTDOWN", "NOSAVE")
                except Exception:
                    pass
            p.wait(timeout=5.0)
        finally:
            for q in procs:
                if q.poll() is None:
                    q.kill()
                    q.wait(timeout=5.0)
        expect_raw(mc, ("DEL", "dfbig"), b":1\r\n")

        # Every repl-diskless-load mode starts the AOF from the new data.
        for mode in ("disabled", "on-empty-db", "swapdb", "flushdb"):
            dm = os.path.join(ctx.tmpdir, "fsmode-" + mode)
            os.mkdir(dm)
            mp = free_port()
            srv = _start_same_pulse(ctx, mp, dm, ["--appendonly", "yes", "--repl-diskless-load", mode] + dbg)
            rc = ctx.conn(srv, timeout=30)
            expect_raw(rc, ("SET", "old0", "x"), b"+OK\r\n")
            expect_raw(rc, ("REPLICAOF", "127.0.0.1", str(master.port)), b"+OK\r\n")
            assert _wait_get(rc, "k99", "v99", 12.0), mode
            expect_raw(mc, ("SET", "late_" + mode, mode), b"+OK\r\n")
            expect_raw(mc, ("WAIT", "1", "3000"), b":1\r\n")
            assert _wait_get(rc, "late_" + mode, mode, 5.0), mode
            expect_raw(rc, ("DEBUG", "JOURNAL"), b"+OK\r\n")
            rc.close()
            srv.signal_and_wait(signal.SIGKILL, 3.0)
            srv = _start_same_pulse(ctx, mp, dm, ["--appendonly", "yes"] + dbg)
            rc = ctx.conn(srv, timeout=30)
            ctx.check("modes", rc.command("GET", "k99")[0] == b"$3\r\nv99\r\n" and
                      rc.command("GET", "late_" + mode)[0] == reply_bulk(mode.encode()) and
                      rc.command("EXISTS", "old0")[0] == b":0\r\n", mode)
            rc.close()
            srv.kill_now()

        # BACKUP running on the replica restarts over the new snapshot and restores it.
        dbk = os.path.join(ctx.tmpdir, "fsbackup")
        os.mkdir(dbk)
        bp = free_port()
        srv = _start_same_pulse(ctx, bp, dbk, ["--appendonly", "yes"] + dbg)
        rc = ctx.conn(srv, timeout=30)
        expect_raw(rc, ("SET", "old0", "x"), b"+OK\r\n")
        expect_raw(rc, ("BACKUP", "START"), b"+OK\r\n")
        assert wait_until(lambda: b"incrementing" in rc.command("BACKUP", "STATUS")[0], 8.0)
        expect_raw(rc, ("REPLICAOF", "127.0.0.1", str(master.port)), b"+OK\r\n")
        assert _wait_get(rc, "k99", "v99", 12.0)
        expect_raw(mc, ("SET", "back_after", "yes"), b"+OK\r\n")
        expect_raw(mc, ("WAIT", "1", "3000"), b":1\r\n")
        assert _wait_get(rc, "back_after", "yes", 5.0)
        assert wait_until(lambda: b"incrementing" in rc.command("BACKUP", "STATUS")[0], 10.0)
        expect_raw(rc, ("BACKUP", "SEAL"), b"+OK\r\n")
        rc.close()
        srv.kill_now()
        bdir = os.path.join(dbk, "backupdir")
        names = os.listdir(bdir)
        base_files = sorted(n for n in names if n.endswith(".rdb"))
        incr_files = sorted(n for n in names if n.endswith(".incr.aof"))
        ctx.check("backup", len(base_files) == 1 and len(incr_files) == 1 and
                  any(n.endswith(".manifest") for n in names), repr(names))
        combined = os.path.join(dbk, "combined.aof")
        with open(combined, "wb") as f:
            f.write(open(os.path.join(bdir, base_files[0]), "rb").read())
            f.write(open(os.path.join(bdir, incr_files[0]), "rb").read())
        rest = ctx.start_pulse(aof=combined, extra_args=dbg)
        rc = ctx.conn(rest, timeout=30)
        ctx.check("backup", rc.command("GET", "k99")[0] == b"$3\r\nv99\r\n" and
                  rc.command("GET", "back_after")[0] == b"$3\r\nyes\r\n" and
                  rc.command("EXISTS", "old0")[0] == b":0\r\n", "backup over full sync does not restore")
        rc.close()
        rest.kill_now()

        # A replica of a replica restarts both copies from their own logs.
        dm = os.path.join(ctx.tmpdir, "fsmid")
        dlf = os.path.join(ctx.tmpdir, "fsleaf")
        os.mkdir(dm)
        os.mkdir(dlf)
        mp = free_port()
        lp = free_port()
        mid = _start_same_pulse(ctx, mp, dm, ["--appendonly", "yes"] + dbg)
        leaf = _start_same_pulse(ctx, lp, dlf, ["--appendonly", "yes"] + dbg)
        rm = ctx.conn(mid, timeout=30)
        rl = ctx.conn(leaf, timeout=30)
        expect_raw(rm, ("REPLICAOF", "127.0.0.1", str(master.port)), b"+OK\r\n")
        assert _wait_get(rm, "k99", "v99", 12.0)
        expect_raw(rl, ("REPLICAOF", "127.0.0.1", str(mp)), b"+OK\r\n")
        assert _wait_get(rl, "k99", "v99", 12.0)
        expect_raw(mc, ("SET", "sub_after", "yes"), b"+OK\r\n")
        expect_raw(mc, ("WAIT", "1", "3000"), b":1\r\n")
        assert _wait_get(rl, "sub_after", "yes", 8.0)
        expect_raw(rm, ("DEBUG", "JOURNAL"), b"+OK\r\n")
        expect_raw(rl, ("DEBUG", "JOURNAL"), b"+OK\r\n")
        rm.close()
        rl.close()
        mid.signal_and_wait(signal.SIGKILL, 3.0)
        leaf.signal_and_wait(signal.SIGKILL, 3.0)
        mid = _start_same_pulse(ctx, mp, dm, ["--appendonly", "yes"] + dbg)
        leaf = _start_same_pulse(ctx, lp, dlf, ["--appendonly", "yes"] + dbg)
        rm = ctx.conn(mid, timeout=30)
        rl = ctx.conn(leaf, timeout=30)
        ctx.check("subreplica", rm.command("GET", "k99")[0] == b"$3\r\nv99\r\n" and
                  rm.command("GET", "sub_after")[0] == b"$3\r\nyes\r\n" and
                  rl.command("GET", "k99")[0] == b"$3\r\nv99\r\n" and
                  rl.command("GET", "sub_after")[0] == b"$3\r\nyes\r\n" and
                  rl.command("HGET", "h", "a")[0] == b"$1\r\n1\r\n", "replica chain restart lost data")
        rm.close()
        rl.close()
        mid.kill_now()
        leaf.kill_now()

        # appendonly enabled while the snapshot is still arriving still starts the log from it.
        rdb = _save_test_rdb(ctx)
        ls = socket.socket()
        ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        ls.bind(("127.0.0.1", 0))
        ls.listen(2)
        sport = ls.getsockname()[1]
        half = len(rdb) // 2
        split = rdb[:half]
        rest_bytes = rdb[half:]
        partial = threading.Event()
        release = threading.Event()
        marker = b"m" * 40
        def staged():
            try:
                c, _ = ls.accept()
                c.settimeout(2.0)
                _fake_handshake_to_psync(c)
                c.sendall(b"+FULLRESYNC " + b"a" * 40 + b" 0\r\n$EOF:" + marker + b"\r\n" + split)
                partial.set()
                release.wait(5.0)
                c.sendall(rest_bytes + marker)
                time.sleep(2.0)
                c.close()
            except Exception:
                pass
            finally:
                ls.close()
        t = threading.Thread(target=staged, daemon=True)
        t.start()
        ds = os.path.join(ctx.tmpdir, "fsswitch")
        os.mkdir(ds)
        sp = free_port()
        srv = _start_same_pulse(ctx, sp, ds, dbg)
        rc = ctx.conn(srv, timeout=30)
        expect_raw(rc, ("REPLICAOF", "127.0.0.1", str(sport)), b"+OK\r\n")
        assert partial.wait(3.0) and wait_until(lambda: info_of(rc).get("master_sync_in_progress") == "1", 3.0)
        expect_raw(rc, ("CONFIG", "SET", "appendonly", "yes"), b"+OK\r\n")
        release.set()
        assert _wait_get(rc, "old", "keep", 8.0), "switched-on log missed the snapshot"
        expect_raw(rc, ("DEBUG", "JOURNAL"), b"+OK\r\n")
        rc.close()
        srv.signal_and_wait(signal.SIGKILL, 3.0)
        t.join(3.0)
        srv = _start_same_pulse(ctx, sp, ds, ["--appendonly", "yes"] + dbg)
        rc = ctx.conn(srv, timeout=30)
        ctx.check("switch_on", rc.command("GET", "old")[0] == b"$4\r\nkeep\r\n",
                  "appendonly switched on during sync did not persist the snapshot")
        rc.close()
        srv.kill_now()
    finally:
        mc.close()


@test("repl_offsets_from_master", checks=("refused", "largest"), pulse_only=True, timeout=30)
def repl_offsets_from_master(ctx):
    """A master's offset near 2^63, below zero or with a short ID is refused. It once overflowed and stopped the replica."""
    srv = ctx.start_pulse()
    c = ctx.conn(srv)
    rdb = b"REDIS0011\xff" + b"\0" * 8
    big = 1 << 62
    for name, line in (("refused", b"a" * 40 + b" 9223372036854775807"), ("refused", b"a" * 40 + b" %d" % (big + 1)),
                       ("refused", b"a" * 40 + b" -5"), ("refused", b"abc 5"), ("largest", b"a" * 40 + b" %d" % big)):
        with socket.socket() as ls:
            ls.bind(("127.0.0.1", 0))
            ls.listen(2)
            ls.settimeout(3.0)
            expect_raw(c, ("REPLICAOF", "127.0.0.1", str(ls.getsockname()[1])), b"+OK\r\n")
            m, _ = ls.accept()
            with m:
                m.settimeout(3.0)
                _fake_handshake_to_psync(m)
                m.sendall(b"+FULLRESYNC " + line + b"\r\n$%d\r\n" % len(rdb) + rdb)
                if name == "largest":
                    m.sendall(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n")
                    ctx.check(name, wait_until(lambda: c.command("GET", "k")[0] == b"$1\r\nv\r\n", 3.0), "stream not applied")
                    ctx.check(name, info_of(c).get("slave_repl_offset") == str(big + 27), info_of(c).get("slave_repl_offset"))
                else:
                    closed = b"x"
                    while closed:
                        closed = m.recv(100)
                    ctx.check(name, info_of(c).get("master_link_status") == "down", line)
        expect_raw(c, ("REPLICAOF", "NO", "ONE"), b"+OK\r\n")
    c.close()


@test("repl_timeout_states", checks=("silent", "slow_rdb", "trickle"), pulse_only=True, timeout=50, alone=True)
def repl_timeout_states(ctx):
    """repl-timeout covers handshake and snapshot states, with received bytes counting as progress."""
    def silent():
        ls, port = make_listener()
        stop = threading.Event()
        conns = []
        def accept_loop():
            ls.settimeout(0.05)
            while not stop.is_set():
                try:
                    c, _ = ls.accept()
                    c.settimeout(0.05)
                    conns.append(c)
                except socket.timeout:
                    pass
                except OSError:
                    break
            for c in conns:
                try:
                    c.close()
                except OSError:
                    pass
            try:
                ls.close()
            except OSError:
                pass
        t = threading.Thread(target=accept_loop, daemon=True)
        t.start()
        srv = ctx.start_pulse(extra_args=["--repl-timeout", "1"])
        c = ctx.conn(srv)
        try:
            expect_raw(c, ("REPLICAOF", "127.0.0.1", str(port)), b"+OK\r\n")
            ctx.check("silent", wait_until(lambda: int(info_of(c).get("master_total_sync_attempts", "0")) >= 2, 4.5) and
                      info_of(c).get("master_link_status") == "down" and
                      info_of(c).get("master_sync_in_progress") == "0", "stalled handshake did not time out")
        finally:
            c.close()
            stop.set()
            t.join(2.0)
            srv.kill_now()

    def slow_rdb():
        ls, port = make_listener()
        stop = threading.Event()
        conns = []
        def accept_loop():
            while not stop.is_set():
                try:
                    c, _ = ls.accept()
                except socket.timeout:
                    continue
                except OSError:
                    break
                try:
                    c.settimeout(0.2)
                    try:
                        _fake_handshake_to_psync(c)
                        c.sendall(b"+FULLRESYNC " + b"a" * 40 + b" 0\r\n$100000\r\nREDIS0017" + b"x" * 100)
                        conns.append(c)
                        try:
                            ls.close()
                        except OSError:
                            pass
                        break
                    except (EOFError, OSError, socket.timeout):
                        pass
                except Exception:
                    pass
                try:
                    c.close()
                except OSError:
                    pass
            stop.wait(5.0)
            for c in conns:
                try:
                    c.close()
                except OSError:
                    pass
            try:
                ls.close()
            except OSError:
                pass
        t = threading.Thread(target=accept_loop, daemon=True)
        t.start()
        srv = ctx.start_pulse(extra_args=["--repl-timeout", "1"])
        c = ctx.conn(srv)
        try:
            expect_raw(c, ("REPLICAOF", "127.0.0.1", str(port)), b"+OK\r\n")
            ctx.check("slow_rdb", wait_until(lambda: int(info_of(c).get("master_total_sync_attempts", "0")) >= 2, 4.5) and
                      info_of(c).get("master_link_status") == "down" and
                      info_of(c).get("master_sync_in_progress") == "0", "stalled snapshot did not time out")
            left = [n for n in os.listdir(srv.tmpdir) if n.startswith("temp-")]
            ctx.check("slow_rdb", len(left) == 0, repr(left))
        finally:
            c.close()
            stop.set()
            t.join(2.0)
            srv.kill_now()

    def trickle():
        ls, port = make_listener()
        stop_send = threading.Event()
        close_all = threading.Event()
        started = threading.Event()
        marker = b"m" * 40
        body = b"REDIS0017" + b"x" * 16
        def sender():
            try:
                c, _ = ls.accept()
                c.settimeout(2.0)
                _fake_handshake_to_psync(c)
                c.sendall(b"+FULLRESYNC " + b"a" * 40 + b" 0\r\n$EOF:" + marker + b"\r\n")
                started.set()
                for b in body:
                    if stop_send.wait(0.35):
                        break
                    c.sendall(bytes([b]))
                close_all.wait(5.0)
                try:
                    c.close()
                except OSError:
                    pass
            except Exception:
                pass
            finally:
                try:
                    ls.close()
                except OSError:
                    pass
        t = threading.Thread(target=sender, daemon=True)
        t.start()
        srv = ctx.start_pulse(extra_args=["--repl-timeout", "1"])
        c = ctx.conn(srv)
        try:
            expect_raw(c, ("REPLICAOF", "127.0.0.1", str(port)), b"+OK\r\n")
            assert started.wait(3.0) and wait_until(lambda: info_of(c).get("master_sync_in_progress") == "1", 3.0)
            time.sleep(1.5)
            before = int(info_of(c).get("master_total_sync_attempts", "0"))
            stop_send.set()
            ctx.check("trickle", before == 1, f"trickled snapshot was timed out: attempts={before}")
            ctx.check("trickle", wait_until(lambda: int(info_of(c).get("master_total_sync_attempts", "0")) >= 2 and
                                            info_of(c).get("master_sync_in_progress") == "0", 3.0),
                      "stalled snapshot after trickle did not time out")
        finally:
            c.close()
            stop_send.set()
            close_all.set()
            t.join(2.0)
            srv.kill_now()

    silent()
    slow_rdb()
    trickle()


@test("expired_hidden_on_replica", checks=("hash", "set", "meta", "snapshot"), pulse_only=True, timeout=40)
def expired_hidden_on_replica(ctx):
    """Reading expired hash fields or set members on a replica hides them without deleting."""
    master = ctx.start_pulse()
    replica = ctx.start_pulse()
    m = ctx.conn(master)
    r = ctx.conn(replica)
    try:
        expect_raw(m, ("HSET", "h1", "f", "v"), b":1\r\n")
        expect_raw(m, ("HPEXPIRE", "h1", "60", "FIELDS", "1", "f"), b"*1\r\n:1\r\n")
        expect_raw(m, ("SADD", "s1", "a"), b":1\r\n")
        expect_raw(m, ("SPEXPIRE", "s1", "60", "MEMBERS", "1", "a"), b"*1\r\n:1\r\n")
        expect_raw(m, ("HSET", "h2", "f", "v", "g", "w"), b":2\r\n")
        expect_raw(m, ("HPEXPIRE", "h2", "60", "FIELDS", "1", "g"), b"*1\r\n:1\r\n")
        expect_raw(r, ("REPLICAOF", "127.0.0.1", str(master.port)), b"+OK\r\n")
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline:
            if r.command("DBSIZE")[0] == b":3\r\n":
                break
            time.sleep(0.03)
        expect_raw(m, ("WAIT", "1", "3000"), b":1\r\n")
        os.kill(master.proc.pid, signal.SIGSTOP)
        try:
            time.sleep(0.35)
            info1 = r.command("INFO", "keyspace")[0]
            before = r.command("DBSIZE")[0]
            ctx.check("hash", r.command("HGETALL", "h1")[0] in (b"*0\r\n", b"%0\r\n") and
                      r.command("HGET", "h1", "f")[0] in (b"$-1\r\n", b"_\r\n"), "expired hash field visible")
            ctx.check("set", r.command("SMEMBERS", "s1")[0] in (b"*0\r\n", b"~0\r\n") and
                      r.command("SISMEMBER", "s1", "a")[0] == b":0\r\n", "expired set member visible")
            ctx.check("meta", r.command("DBSIZE")[0] == before and before == b":3\r\n" and
                      r.command("EXISTS", "h1", "s1")[0] == b":2\r\n" and
                      b"keys=3" in info1 and b"subexpiry=3" in info1 and
                      r.command("INFO", "keyspace")[0] == info1, "expired fields deleted or hidden wrong")
            ctx.check("hash", r.command("HGETALL", "h2")[0] == b"*2\r\n$1\r\nf\r\n$1\r\nv\r\n" or
                      r.command("HGETALL", "h2")[0] == b"%1\r\n$1\r\nf\r\n$1\r\nv\r\n", "partial hash read wrong")
            expect_raw(r, ("SAVE",), b"+OK\r\n")
            ctx.check("snapshot", r.command("DBSIZE")[0] == before and r.command("INFO", "keyspace")[0] == info1,
                      "snapshot mutated expired fields")
        finally:
            os.kill(master.proc.pid, signal.SIGCONT)
    finally:
        m.close()
        r.close()


@test("psync_storm", checks=("latency", "alive"), pulse_only=True, timeout=40, alone=True)
def psync_storm(ctx):
    """A burst of simultaneous PSYNCs shares one snapshot and does not stall PING."""
    master = ctx.start_pulse()
    mc = ctx.conn(master)
    for i in range(20):
        mc.command("SET", f"k{i}", "v")
    socks = []
    try:
        for i in range(200):
            s = socket.create_connection(("127.0.0.1", master.port), timeout=3)
            s.settimeout(0.5)
            s.sendall(enc("PING") + enc("REPLCONF", "listening-port", str(40000 + i)) +
                      enc("REPLCONF", "capa", "eof", "capa", "psync2") + enc("PSYNC", "?", "-1"))
            socks.append(s)
        c = ctx.conn(master)
        worst = 0.0
        for _ in range(60):
            t = time.monotonic()
            if c.command("PING")[0] != b"+PONG\r\n":
                raise AssertionError("PING failed")
            worst = max(worst, time.monotonic() - t)
            time.sleep(0.01)
        ctx.check("latency", worst < 0.5, f"worst PING {worst:.3f}s")
        ctx.check("alive", c.command("SET", "after", "1")[0] == b"+OK\r\n")
        c.close()
    finally:
        for s in socks:
            try:
                s.close()
            except Exception:
                pass
        mc.close()


@test("stream_large_tx", checks=("large", "redis_master", "bigtx", "restart", "proto"), pulse_only=True, timeout=90)
def stream_large_tx(ctx):
    """Large streamed transactions apply whole, survive AOF restart and ignore replica bulk limits."""
    master = ctx.start_target()
    replica = ctx.start_target()
    m = ctx.conn(master)
    r = ctx.conn(replica)
    try:
        expect_raw(r, ("REPLICAOF", "127.0.0.1", master.port), b"+OK\r\n")
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline and not (info_of(r).get("master_link_status") == "up"):
            time.sleep(0.03)
        big = enc("MULTI") + b"".join(enc("SET", f"t{i}", str(i)) for i in range(5000)) + enc("EXEC")
        m.send(big)
        for _ in range(5002):
            m.read_reply_raw()
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if info_of(r).get("slave_repl_offset") == info_of(m).get("master_repl_offset") and r.command("GET", "t4999")[0] == b"$4\r\n4999\r\n":
                break
            time.sleep(0.05)
        ctx.check("large", m.command("DBSIZE")[0] == b":5000\r\n" and r.command("DBSIZE")[0] == b":5000\r\n" and
                  r.command("GET", "t4096")[0] == b"$4\r\n4096\r\n" and r.command("GET", "t4999")[0] == b"$4\r\n4999\r\n",
                  "large transaction was cut off on the replica")
    finally:
        m.close()
        r.close()
    # Redis master, Pulse replica.
    rmaster = ctx.start_redis()
    pr = ctx.start_target()
    rm = ctx.conn(rmaster)
    pc = ctx.conn(pr)
    try:
        expect_raw(pc, ("REPLICAOF", "127.0.0.1", rmaster.port), b"+OK\r\n")
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline and info_of(pc).get("master_link_status") != "up":
            time.sleep(0.03)
        rm.send(enc("MULTI") + b"".join(enc("SET", f"u{i}", str(i)) for i in range(5000)) + enc("EXEC"))
        for _ in range(5002):
            rm.read_reply_raw()
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if info_of(pc).get("slave_repl_offset") == info_of(rm).get("master_repl_offset") and pc.command("GET", "u4999")[0] == b"$4\r\n4999\r\n":
                break
            time.sleep(0.05)
        ctx.check("redis_master", rm.command("DBSIZE")[0] == b":5000\r\n" and pc.command("DBSIZE")[0] == b":5000\r\n" and
                  pc.command("GET", "u4096")[0] == b"$4\r\n4096\r\n", "Redis master large transaction was cut off")
    finally:
        rm.close()
        pc.close()
    # 17 MB transaction with AOF on the replica, then restart from that AOF.
    aof = os.path.join(ctx.tmpdir, "bigtx.aof")
    m2s = ctx.start_target()
    r2s = ctx.start_pulse(aof=aof)
    m2 = ctx.conn(m2s)
    r2 = ctx.conn(r2s)
    try:
        expect_raw(r2, ("REPLICAOF", "127.0.0.1", m2s.port), b"+OK\r\n")
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline and info_of(r2).get("master_link_status") != "up":
            time.sleep(0.03)
        bigval = "x" * 17_000_000
        m2.send(enc("MULTI") + enc("SET", "bigk", bigval) + enc("SET", "afterbig", "yes") + enc("EXEC"))
        for _ in range(4):
            m2.read_reply_raw()
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            if info_of(r2).get("slave_repl_offset") == info_of(m2).get("master_repl_offset") and r2.command("GET", "afterbig")[0] == b"$3\r\nyes\r\n":
                break
            time.sleep(0.05)
        ctx.check("bigtx", r2.command("STRLEN", "bigk")[0] == b":17000000\r\n" and r2.command("GET", "afterbig")[0] == b"$3\r\nyes\r\n",
                  "large value transaction missing on replica")
        try:
            r2s.proc.send_signal(signal.SIGTERM)
            r2s.proc.wait(timeout=5)
        except Exception:
            r2s.kill_now()
    finally:
        m2.close()
        r2.close()
    again = ctx.start_pulse(aof=aof)
    ac = ctx.conn(again)
    try:
        ctx.check("restart", ac.command("STRLEN", "bigk")[0] == b":17000000\r\n" and ac.command("GET", "afterbig")[0] == b"$3\r\nyes\r\n",
                  "AOF restart cut the large transaction")
    finally:
        ac.close()
    # A replica's proto-max-bulk-len must not make it drop streamed writes.
    ms = ctx.start_target()
    rs = ctx.start_pulse(extra_args=["--proto-max-bulk-len", "1048576"])
    mc = ctx.conn(ms)
    rc = ctx.conn(rs)
    try:
        expect_raw(rc, ("REPLICAOF", "127.0.0.1", ms.port), b"+OK\r\n")
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline and info_of(rc).get("master_link_status") != "up":
            time.sleep(0.03)
        expect_raw(mc, ("APPEND", "k", "y" * 2_000_000), b":2000000\r\n")
        expect_raw(mc, ("SET", "c", "3"), b"+OK\r\n")
        expect_raw(mc, ("WAIT", "1", "5000"), b":1\r\n")
        ctx.check("proto", rc.command("STRLEN", "k")[0] == b":2000000\r\n" and rc.command("GET", "c")[0] == b"$1\r\n3\r\n",
                  "stream was rejected by the replica's proto-max-bulk-len")
    finally:
        mc.close()
        rc.close()


def info_of(conn):
    raw = conn.command("INFO", "replication")[0]
    out = {}
    for line in raw.decode().splitlines():
        if ":" in line and not line.startswith("#"):
            k, v = line.split(":", 1)
            out[k] = v
    return out


def _save_test_rdb(ctx):
    srv = ctx.start_pulse(extra_args=["--enable-debug-command", "yes"])
    c = ctx.conn(srv)
    expect_raw(c, ("SET", "old", "keep"), b"+OK\r\n")
    c.command("SAVE")
    path = os.path.join(srv.tmpdir, "dump.rdb")
    with open(path, "rb") as f:
        rdb = f.read()
    c.close()
    srv.stop()
    return rdb


def _staged_master(rdb, port, stage_events, stream=None):
    ready = threading.Event()
    error = []
    def run():
        ls = socket.socket()
        ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            ls.bind(("127.0.0.1", port))
            ls.listen(2)
            ls.settimeout(5)
            ready.set()
            c, _ = ls.accept()
            c.settimeout(5)
            def next_cmd():
                hdr = b""
                while not hdr.endswith(b"\r\n"):
                    hdr += c.recv(1)
                if not hdr.startswith(b"*"):
                    return [hdr.strip()]
                args = []
                for _ in range(int(hdr[1:-2])):
                    h = b""
                    while not h.endswith(b"\r\n"):
                        h += c.recv(1)
                    n = int(h[1:-2])
                    data = b""
                    while len(data) < n + 2:
                        data += c.recv(n + 2 - len(data))
                    args.append(data[:-2])
                return args
            while True:
                args = next_cmd()
                name = args[0].upper() if args else b""
                if name == b"PSYNC":
                    break
                c.sendall(b"+PONG\r\n" if name == b"PING" else b"+OK\r\n")
            c.sendall(b"+FULLRESYNC " + b"a" * 40 + b" 0\r\n$EOF:" + b"m" * 40 + b"\r\n" + rdb + b"m" * 40)
            if stream is not None:
                time.sleep(0.2)
                c.sendall(stream)
                time.sleep(0.8)
                return
            c.sendall(enc("MULTI"))
            stage_events["saw_multi"].set()
            if not stage_events["send_tx"].wait(5):
                return
            c.sendall(enc("SET", "txa", "1") + enc("SET", "txb", "2") + enc("EXEC"))
            if stage_events.get("saw_data"):
                pass
            time.sleep(1.0)
            c.close()
        except Exception as e:
            error.append(e)
        finally:
            try:
                ls.close()
            except Exception:
                pass
    t = threading.Thread(target=run, daemon=True)
    t.start()
    ready.wait(3)
    return t, error


@test("stream_group_boundaries", checks=("aof_mid_tx", "backup_mid_tx", "aof_script", "backup_script", "skipped"), pulse_only=True, timeout=90)
def stream_group_boundaries(ctx):
    """Consumers start at whole-group boundaries and suspended scripts journal each byte once."""
    rdb = _save_test_rdb(ctx)
    # AOF starts between a streamed MULTI and EXEC.
    port = free_port()
    ev = {"saw_multi": threading.Event(), "send_tx": threading.Event()}
    t, errs = _staged_master(rdb, port, ev)
    rd = os.path.join(ctx.tmpdir, "midtx-aof")
    os.makedirs(rd, exist_ok=True)
    aof_path = os.path.join(rd, "appendonlydir", "appendonly.aof")
    rsrv = ctx.start_pulse(extra_args=in_dir(rd))
    rc = ctx.conn(rsrv)
    try:
        expect_raw(rc, ("REPLICAOF", "127.0.0.1", port), b"+OK\r\n")
        deadline = time.monotonic() + 6.0
        while time.monotonic() < deadline and rc.command("GET", "old")[0] != b"$4\r\nkeep\r\n":
            time.sleep(0.03)
        ctx.check("aof_mid_tx", ev["saw_multi"].wait(3), "streamed MULTI did not start")
        expect_raw(rc, ("CONFIG", "SET", "appendonly", "yes"), b"+OK\r\n")
        ev["send_tx"].set()
        deadline = time.monotonic() + 6.0
        while time.monotonic() < deadline and rc.command("GET", "txb")[0] != b"$1\r\n2\r\n":
            time.sleep(0.03)
        expect_raw(rc, ("DEBUG", "JOURNAL"), b"+OK\r\n")
        ctx.check("aof_mid_tx", rc.command("GET", "txa")[0] == b"$1\r\n1\r\n" and rc.command("GET", "txb")[0] == b"$1\r\n2\r\n",
                  "transaction not applied")
        try:
            rc.command("SHUTDOWN", "NOSAVE")
        except Exception:
            pass
        rsrv.proc.wait(timeout=5)
    finally:
        rc.close()
    again = ctx.start_pulse(aof=aof_path)
    ac = ctx.conn(again)
    try:
        ctx.check("aof_mid_tx", ac.command("GET", "old")[0] == b"$4\r\nkeep\r\n" and
                  ac.command("GET", "txa")[0] == b"$1\r\n1\r\n" and ac.command("GET", "txb")[0] == b"$1\r\n2\r\n",
                  "AOF started mid transaction is corrupt or missing keys")
    finally:
        ac.close()
    # BACKUP starts between a streamed MULTI and EXEC.
    port = free_port()
    ev = {"saw_multi": threading.Event(), "send_tx": threading.Event()}
    t, errs = _staged_master(rdb, port, ev)
    bd = os.path.join(ctx.tmpdir, "midtx-backup")
    os.makedirs(bd, exist_ok=True)
    bsrv = ctx.start_pulse(extra_args=in_dir(bd))
    bc = ctx.conn(bsrv)
    try:
        expect_raw(bc, ("REPLICAOF", "127.0.0.1", port), b"+OK\r\n")
        deadline = time.monotonic() + 6.0
        while time.monotonic() < deadline and bc.command("GET", "old")[0] != b"$4\r\nkeep\r\n":
            time.sleep(0.03)
        ctx.check("backup_mid_tx", ev["saw_multi"].wait(3), "streamed MULTI did not start")
        expect_raw(bc, ("BACKUP", "START"), b"+OK\r\n")
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline and b"incrementing" not in bc.command("BACKUP", "STATUS")[0]:
            time.sleep(0.03)
        ev["send_tx"].set()
        deadline = time.monotonic() + 6.0
        while time.monotonic() < deadline and bc.command("GET", "txb")[0] != b"$1\r\n2\r\n":
            time.sleep(0.03)
        expect_raw(bc, ("DEBUG", "JOURNAL"), b"+OK\r\n")
        expect_raw(bc, ("BACKUP", "SEAL"), b"+OK\r\n")
        bdir = os.path.join(bd, "backupdir")
        names = os.listdir(bdir)
        base = [n for n in names if n.endswith(".rdb")][0]
        incr = [n for n in names if n.endswith(".incr.aof")][0]
        combined = os.path.join(bd, "combined.aof")
        with open(combined, "wb") as f:
            f.write(open(os.path.join(bdir, base), "rb").read())
            f.write(open(os.path.join(bdir, incr), "rb").read())
        try:
            bc.command("SHUTDOWN", "NOSAVE")
        except Exception:
            pass
        bsrv.proc.wait(timeout=5)
    finally:
        bc.close()
    brestore = ctx.start_pulse(aof=combined)
    brc = ctx.conn(brestore)
    try:
        ctx.check("backup_mid_tx", brc.command("GET", "old")[0] == b"$4\r\nkeep\r\n" and
                  brc.command("GET", "txa")[0] == b"$1\r\n1\r\n" and brc.command("GET", "txb")[0] == b"$1\r\n2\r\n",
                  "backup started mid transaction is corrupt or missing keys")
    finally:
        brc.close()
    # Suspended script with WAIT writes its bytes once for AOF and for BACKUP.
    script = "redis.call('INCR',KEYS[1]); redis.call('WAIT','0','0'); local x=0; for i=1,3000000 do x=x+i end; redis.call('SET',KEYS[2],'end'); return x"
    for mode in ("aof", "backup"):
        sdir = os.path.join(ctx.tmpdir, "script-" + mode)
        os.makedirs(sdir, exist_ok=True)
        aof = os.path.join(sdir, "appendonly.aof") if mode == "aof" else None
        args = ["--busy-reply-threshold", "10", "--enable-debug-command", "yes"]
        if aof:
            args += ["--appendfsync", "always"]
        msrv = ctx.start_pulse(aof=aof, extra_args=in_dir(sdir, *args))
        rsrv = ctx.start_pulse()
        mc = ctx.conn(msrv)
        rc = ctx.conn(rsrv)
        try:
            expect_raw(rc, ("REPLICAOF", "127.0.0.1", msrv.port), b"+OK\r\n")
            deadline = time.monotonic() + 8.0
            while time.monotonic() < deadline and info_of(rc).get("master_link_status") != "up":
                time.sleep(0.03)
            if mode == "backup":
                expect_raw(mc, ("BACKUP", "START"), b"+OK\r\n")
                deadline = time.monotonic() + 8.0
                while time.monotonic() < deadline and b"incrementing" not in mc.command("BACKUP", "STATUS")[0]:
                    time.sleep(0.03)
            mc.command("EVAL", script, "2", "sc", "sk")
            deadline = time.monotonic() + 8.0
            while time.monotonic() < deadline and mc.command("GET", "sk")[0] != b"$3\r\nend\r\n":
                time.sleep(0.05)
            expect_raw(mc, ("WAIT", "1", "5000"), b":1\r\n")
            expect_raw(mc, ("DEBUG", "JOURNAL"), b"+OK\r\n")
            key = "aof_script" if mode == "aof" else "backup_script"
            ctx.check(key, mc.command("GET", "sc")[0] == b"$1\r\n1\r\n" and
                      rc.command("GET", "sc")[0] == b"$1\r\n1\r\n" and
                      rc.command("GET", "sk")[0] == b"$3\r\nend\r\n",
                      "suspended script duplicated or lost writes")
            if mode == "backup":
                expect_raw(mc, ("BACKUP", "SEAL"), b"+OK\r\n")
                bdir = os.path.join(sdir, "backupdir")
                names = os.listdir(bdir)
                base = [n for n in names if n.endswith(".rdb")][0]
                incr = [n for n in names if n.endswith(".incr.aof")][0]
                combined = os.path.join(sdir, "combined.aof")
                with open(combined, "wb") as f:
                    f.write(open(os.path.join(bdir, base), "rb").read())
                    f.write(open(os.path.join(bdir, incr), "rb").read())
                restore_aof = combined
            else:
                restore_aof = aof
            try:
                mc.command("SHUTDOWN", "NOSAVE")
            except Exception:
                pass
            msrv.proc.wait(timeout=5)
        finally:
            mc.close()
            rc.close()
        rest = ctx.start_pulse(aof=restore_aof)
        rcc = ctx.conn(rest)
        try:
            ctx.check(key, rcc.command("GET", "sc")[0] == b"$1\r\n1\r\n" and
                      rcc.command("GET", "sk")[0] == b"$3\r\nend\r\n",
                      "restored log duplicated suspended script writes")
        finally:
            rcc.close()
    # A skipped stream command drops the link instead of moving the offset past it.
    bad_port = free_port()
    t2, errs2 = _staged_master(rdb, bad_port, {}, stream=enc("FOO", "bar") + enc("SET", "a", "1"))
    srv = ctx.start_pulse(extra_args=["--enable-debug-command", "yes"])
    c = ctx.conn(srv)
    try:
        expect_raw(c, ("REPLICAOF", "127.0.0.1", str(bad_port)), b"+OK\r\n")
        time.sleep(0.5)
        expect_raw(c, ("DEBUG", "JOURNAL"), b"+OK\r\n")
        oldv = c.command("GET", "old")[0]
        av = c.command("GET", "a")[0]
        st = info_of(c)
        ctx.check("skipped", oldv == b"$4\r\nkeep\r\n" and av in (b"$-1\r\n", b"_\r\n") and
                  st.get("slave_repl_offset") == "0",
                  f"bytes were skipped while advancing the offset old={oldv!r} a={av!r} off={st.get('slave_repl_offset')} link={st.get('master_link_status')}")
    finally:
        c.close()
        t2.join(2)


@test("connect_edges", checks=("closed", "unresolved", "unreachable", "vanish", "migrate", "tls"), pulse_only=True, timeout=90)
def connect_edges(ctx):
    """Unavailable masters, MIGRATE targets and TLS dials fail cleanly and retry without spinning."""
    def ticks(proc):
        with open(f"/proc/{proc.pid}/stat") as f:
            parts = f.read().split()
        return int(parts[13]) + int(parts[14])
    # Closed port, then the master starts later.
    port = free_port()
    r = ctx.start_pulse()
    c = ctx.conn(r)
    try:
        expect_raw(c, ("REPLICAOF", "127.0.0.1", str(port)), b"+OK\r\n")
        time.sleep(0.15)
        t0 = ticks(r.proc)
        time.sleep(0.4)
        used = ticks(r.proc) - t0
        ctx.check("closed", used < 15 and c.command("PING")[0] == b"+PONG\r\n", f"closed port used {used} ticks")
        m = ctx.start_pulse(port=port)
        mc = ctx.conn(m)
        mc.command("SET", "late", "yes")
        deadline = time.monotonic() + 8.0
        up = False
        while time.monotonic() < deadline:
            if info_of(c).get("master_link_status") == "up" and c.command("GET", "late")[0] == b"$3\r\nyes\r\n":
                up = True
                break
            time.sleep(0.05)
        ctx.check("closed", up, "replica did not connect after the master started")
        mc.close()
    finally:
        c.close()
    # A name that does not resolve.
    r2 = ctx.start_pulse()
    c2 = ctx.conn(r2)
    try:
        expect_raw(c2, ("REPLICAOF", "no-such-master.invalid", "6379"), b"+OK\r\n")
        time.sleep(0.15)
        t0 = ticks(r2.proc)
        time.sleep(0.4)
        used = ticks(r2.proc) - t0
        ctx.check("unresolved", used < 15 and c2.command("PING")[0] == b"+PONG\r\n" and
                  info_of(c2).get("master_link_status") != "up", f"unresolved name used {used} ticks")
    finally:
        c2.close()
    # Unreachable address with a short timeout.
    r3 = ctx.start_pulse(extra_args=["--repl-timeout", "1"])
    c3 = ctx.conn(r3)
    try:
        expect_raw(c3, ("REPLICAOF", "203.0.113.1", "6379"), b"+OK\r\n")
        time.sleep(0.2)
        t0 = ticks(r3.proc)
        time.sleep(0.4)
        used = ticks(r3.proc) - t0
        ctx.check("unreachable", used < 15 and c3.command("PING")[0] == b"+PONG\r\n", f"unreachable address used {used} ticks")
    finally:
        c3.close()
    # A listener that accepts and closes during the dial.
    ls = socket.socket()
    ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    ls.bind(("127.0.0.1", 0))
    ls.listen(8)
    ls.settimeout(0.1)
    bad_port = ls.getsockname()[1]
    stop = threading.Event()
    def vanish():
        while not stop.is_set():
            try:
                cs, _ = ls.accept()
                cs.close()
            except Exception:
                pass
    vt = threading.Thread(target=vanish, daemon=True)
    vt.start()
    r4 = ctx.start_pulse()
    c4 = ctx.conn(r4)
    try:
        expect_raw(c4, ("REPLICAOF", "127.0.0.1", str(bad_port)), b"+OK\r\n")
        time.sleep(0.2)
        t0 = ticks(r4.proc)
        time.sleep(0.4)
        used = ticks(r4.proc) - t0
        ctx.check("vanish", used < 15 and c4.command("PING")[0] == b"+PONG\r\n" and
                  info_of(c4).get("master_link_status") != "up", f"vanishing master used {used} ticks")
    finally:
        c4.close()
        stop.set()
        vt.join(1)
        ls.close()
    # MIGRATE to closed, unresolved and unreachable targets returns promptly and leaves the key.
    srv = ctx.start_pulse()
    sc = ctx.conn(srv)
    try:
        expect_raw(sc, ("SET", "mk", "v"), b"+OK\r\n")
        dead = free_port()
        start = time.monotonic()
        raw = sc.command("MIGRATE", "127.0.0.1", str(dead), "mk", "0", "1000")[0]
        ctx.check("migrate", raw.startswith(b"-IOERR") and time.monotonic() - start < 3.0 and
                  sc.command("GET", "mk")[0] == b"$1\r\nv\r\n" and sc.command("PING")[0] == b"+PONG\r\n", raw)
        raw = sc.command("MIGRATE", "no-such-target.invalid", "6379", "mk", "0", "1000")[0]
        ctx.check("migrate", raw.startswith(b"-IOERR") and sc.command("GET", "mk")[0] == b"$1\r\nv\r\n", raw)
        raw = sc.command("MIGRATE", "203.0.113.1", "6379", "mk", "0", "100")[0]
        ctx.check("migrate", raw.startswith(b"-IOERR") and sc.command("GET", "mk")[0] == b"$1\r\nv\r\n" and
                  sc.command("PING")[0] == b"+PONG\r\n", raw)
    finally:
        sc.close()
    # TLS replication to a closed port, then to a master that starts later.
    files = tls_files(ctx)
    tick = 0
    ports = [0, 0, 0]
    while 0 in ports:
        p = free_port()
        if p not in ports:
            ports[ports.index(0)] = p
    rport, rtls, mtls = ports
    tr = ctx.start_pulse(port=rport, extra_args=tls_server_args(ctx, rtls, auth="no") + ["--tls-replication", "yes", "--repl-timeout", "1"])
    tc = ctx.conn(tr)
    try:
        expect_raw(tc, ("REPLICAOF", "127.0.0.1", str(mtls)), b"+OK\r\n")
        time.sleep(0.15)
        t0 = ticks(tr.proc)
        time.sleep(0.4)
        used = ticks(tr.proc) - t0
        ctx.check("tls", used < 15 and tc.command("PING")[0] == b"+PONG\r\n", f"TLS closed port used {used} ticks")
        expect_raw(tc, ("REPLICAOF", "no-such-tls-master.invalid", str(mtls)), b"+OK\r\n")
        time.sleep(0.15)
        t0 = ticks(tr.proc)
        time.sleep(0.4)
        used = ticks(tr.proc) - t0
        ctx.check("tls", used < 15 and tc.command("PING")[0] == b"+PONG\r\n", f"TLS unresolved name used {used} ticks")
        expect_raw(tc, ("REPLICAOF", "203.0.113.1", str(mtls)), b"+OK\r\n")
        time.sleep(0.2)
        t0 = ticks(tr.proc)
        time.sleep(0.4)
        used = ticks(tr.proc) - t0
        ctx.check("tls", used < 15 and tc.command("PING")[0] == b"+PONG\r\n", f"TLS unreachable address used {used} ticks")
        expect_raw(tc, ("REPLICAOF", "127.0.0.1", str(mtls)), b"+OK\r\n")
        tm = ctx.start_pulse(extra_args=tls_server_args(ctx, mtls, auth="no") + ["--tls-replication", "yes"])
        tmc = ctx.conn(tm)
        tmc.command("SET", "tlsdone", "1")
        deadline = time.monotonic() + 10.0
        ok = False
        while time.monotonic() < deadline:
            if info_of(tc).get("master_link_status") == "up" and tc.command("GET", "tlsdone")[0] == b"$1\r\n1\r\n":
                ok = True
                break
            time.sleep(0.05)
        ctx.check("tls", ok, "TLS replica did not connect after the master started")
        tmc.close()
    finally:
        tc.close()


@test("streamed_rdb_waits_ack", checks=("marker", "paused", "stream"), pulse_only=True, timeout=40, alone=True)
def streamed_rdb_waits_ack(ctx):
    """A streamed RDB is followed by no command bytes until the replica's first ACK, as Redis expects."""
    master = ctx.start_pulse()
    mc = ctx.conn(master)
    s = socket.create_connection(("127.0.0.1", master.port), timeout=3)
    s.settimeout(0.25)
    try:
        expect_raw(mc, ("SET", "pre", "v"), b"+OK\r\n")
        s.sendall(enc("PING") + enc("REPLCONF", "listening-port", "43210") +
                  enc("REPLCONF", "capa", "eof", "capa", "psync2") + enc("PSYNC", "?", "-1"))
        buf = b""
        deadline = time.monotonic() + 5.0
        marker = None
        offset = None
        while time.monotonic() < deadline:
            try:
                chunk = s.recv(65536)
            except socket.timeout:
                continue
            if not chunk:
                break
            buf += chunk
            if marker is None and b"$EOF:" in buf:
                h = buf.index(b"$EOF:")
                e = buf.find(b"\r\n", h)
                if e >= 0:
                    marker = buf[h + 5:e]
                    fr = buf.index(b"+FULLRESYNC ")
                    offset = int(buf[fr:buf.index(b"\r\n", fr)].split()[-1])
            if marker is not None:
                h = buf.index(b"$EOF:")
                e = buf.find(b"\r\n", h)
                if e >= 0 and buf.find(marker, e + 2) >= 0:
                    break
        ctx.check("marker", marker is not None and len(marker) == 40 and offset is not None, repr(buf[:200]))
        expect_raw(mc, ("SET", "streamed", "1"), b"+OK\r\n")
        paused = True
        try:
            extra = s.recv(65536)
            if extra:
                paused = False
        except socket.timeout:
            pass
        ctx.check("paused", paused, "command stream arrived before the replica ACK")
        s.sendall(enc("REPLCONF", "ACK", str(offset)))
        got = b""
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and b"streamed" not in got:
            try:
                got += s.recv(65536)
            except socket.timeout:
                pass
        ctx.check("stream", b"SET" in got and b"streamed" in got, repr(got[:200]))
    finally:
        try:
            s.close()
        except Exception:
            pass
        mc.close()


@test("full_sync_child_dies", checks=("early", "marker", "cut", "alive", "freed", "again"), pulse_only=True, timeout=50, alone=True)
def full_sync_child_dies(ctx):
    """The snapshot goes out while it is being written. When that stops halfway, the replica never sees the end."""
    master = ctx.start_pulse(extra_args=["--enable-debug-command", "yes"])
    mc = ctx.conn(master)
    s = None
    try:
        for i in range(40):
            mc.command("SET", f"big{i}", os.urandom(3_000_000))
        s = socket.create_connection((master.host, master.port), timeout=5)
        s.sendall(enc("REPLCONF", "capa", "eof", "capa", "psync2") + enc("PSYNC", "?", "-1"))
        pid = master.proc.pid
        kids = []

        def child():
            with open(f"/proc/{pid}/task/{pid}/children") as f:
                kids[:] = f.read().split()
            return kids

        wait_until(child)
        time.sleep(0.05)
        os.kill(int(kids[0]), signal.SIGSTOP)
        got = b""
        s.settimeout(1.0)
        try:
            while True:
                chunk = s.recv(1 << 20)
                if not chunk:
                    break
                got += chunk
        except socket.timeout:
            pass
        ctx.check("early", b"$EOF:" in got and b"REDIS00" in got, "nothing was sent before the snapshot was complete")
        marker = got[got.index(b"$EOF:") + 5:][:40]
        ctx.check("marker", got.count(marker) == 1, "the marker came before the end")
        expect_raw(mc, ("SET", "during", "1"), b"+OK\r\n")
        os.kill(int(kids[0]), signal.SIGKILL)
        s.settimeout(5.0)
        tail = b""
        try:
            while chunk := s.recv(1 << 20):
                tail += chunk
        except ConnectionResetError:
            pass
        ctx.check("cut", marker not in tail, "the marker was sent for a broken snapshot")
        ctx.check("alive", mc.command("PING")[0] == b"+PONG\r\n" and mc.command("DEBUG", "JOURNAL")[0] == b"+OK\r\n")
        replica = ctx.start_pulse(extra_args=["--enable-debug-command", "yes"])
        with ctx.conn(replica) as rc:
            rc.command("REPLICAOF", master.host, str(master.port))
            _wait_get(rc, "during", "1", 20.0)
            expect_raw(mc, ("SET", "after", "1"), b"+OK\r\n")
            _wait_get(rc, "after", "1")
            ctx.check("again", rc.command("DEBUG", "DIGEST")[0] == mc.command("DEBUG", "DIGEST")[0])

            def held(srv):
                links = [os.path.join(f"/proc/{srv.proc.pid}/fd", n) for n in os.listdir(f"/proc/{srv.proc.pid}/fd")]
                return [t for t in (os.readlink(x) for x in links if os.path.islink(x)) if "temp-" in t]

            wait_until(lambda: not held(master) and not held(replica))
            left = [n for x in (master, replica) for n in os.listdir(x.tmpdir) if n.startswith("temp-")]
            ctx.check("freed", not left, left)
    finally:
        if s is not None:
            s.close()
        mc.close()


@test(
    "vector_sets",
    checks=("vadd", "card", "dim", "mem", "scores", "attrs", "filter", "range", "dump", "expire", "copy"),
    timeout=40,
)
def vector_sets(ctx):
    srv = ctx.start_target()
    with ctx.conn(srv) as c:
        raw, _ = c.command("VADD", "v", "VALUES", "3", "1", "0", "0", "a", "SETATTR", '{"tag":"x","n":2}')
        ctx.check("vadd", raw == b":1\r\n")
        c.command("VADD", "v", "VALUES", "3", "0", "1", "0", "b", "SETATTR", '{"tag":"y","n":1}')
        c.command("VADD", "v", "VALUES", "3", "0", "0", "1", "c")
        raw, _ = c.command("VCARD", "v")
        ctx.check("card", raw == b":3\r\n")
        raw, _ = c.command("VDIM", "v")
        ctx.check("dim", raw == b":3\r\n")
        raw, _ = c.command("VISMEMBER", "v", "a")
        ctx.check("mem", raw == b":1\r\n")
        raw, _ = c.command("VSIM", "v", "ELE", "a", "WITHSCORES", "TRUTH", "COUNT", "2")
        ctx.check("scores", raw == b"*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$3\r\n0.5\r\n", repr(raw))
        raw, _ = c.command("VGETATTR", "v", "b")
        ctx.check("attrs", raw == b"$17\r\n{\"tag\":\"y\",\"n\":1}\r\n", repr(raw))
        raw, _ = c.command("VSIM", "v", "ELE", "a", "FILTER", ".n >= 2", "TRUTH", "COUNT", "10")
        ctx.check("filter", raw == b"*1\r\n$1\r\na\r\n", repr(raw))
        raw, _ = c.command("VRANGE", "v", "(a", "[c")
        ctx.check("range", raw == b"*2\r\n$1\r\nb\r\n$1\r\nc\r\n", repr(raw))
        raw, _ = c.command("COPY", "v", "v2")
        ctx.check("copy", raw == b"-ERR not supported for this module key\r\n", repr(raw))
        payload = c.command("DUMP", "v")[1][1]
        raw, _ = c.command("RESTORE", "w", "0", payload)
        same = raw == b"+OK\r\n" and c.command("VRANGE", "w", "-", "+")[0] == c.command("VRANGE", "v", "-", "+")[0]
        same = same and c.command("VEMB", "w", "a")[0] == c.command("VEMB", "v", "a")[0]
        same = same and c.command("VGETATTR", "w", "a")[0] == c.command("VGETATTR", "v", "a")[0]
        ctx.check("dump", same)
        c.command("PEXPIRE", "w", "50000")
        ttl = c.command("PTTL", "w")[0]
        ctx.check("expire", ttl.startswith(b":") and 40000 <= int(ttl[1:].strip()) <= 50000, repr(ttl))


@test(
    "vector_aof",
    checks=("added", "restored"),
    pulse_only=True,
    timeout=40,
)
def vector_aof(ctx):
    path = os.path.join(ctx.tmpdir, "vector.aof")
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        c.command("VADD", "v", "VALUES", "2", "1", "2", "a", "SETATTR", '{"k":1}')
        c.command("VADD", "v", "VALUES", "2", "3", "4", "b")
        c.command("VSETATTR", "v", "b", '{"k":2}')
        c.command("VREM", "v", "a")
        before = (
            c.command("VRANGE", "v", "-", "+")[0],
            c.command("VEMB", "v", "b")[0],
            c.command("VGETATTR", "v", "b")[0],
        )
    ctx.check("added", before[0] == b"*1\r\n$1\r\nb\r\n", repr(before))
    srv.signal_and_wait(signal.SIGKILL, 3.0)
    srv = ctx.start_pulse(aof=path)
    with ctx.conn(srv) as c:
        after = (
            c.command("VRANGE", "v", "-", "+")[0],
            c.command("VEMB", "v", "b")[0],
            c.command("VGETATTR", "v", "b")[0],
        )
    ctx.check("restored", before == after, f"{before!r} != {after!r}")


@test(
    "vector_persistence",
    checks=("snapshot_r2p", "snapshot_reload", "snapshot_p2r", "aof_rewrite", "aof_redis", "backup_p2p", "backup_p2r", "backup_r2p"),
    pulse_only=True,
    timeout=90,
)
def vector_persistence(ctx):
    """Vector sets keep links through snapshots, log rewrites and backups in both directions."""
    rng = random.Random(77)
    blobs = [struct.pack("<4f", *(rng.uniform(-1.0, 1.0) for _ in range(4))) for _ in range(40)]
    names = ["n%d" % i for i in range(40)]

    def fill(c, start, stop):
        for i in range(start, stop):
            r, _ = c.command("VADD", "v", "FP32", blobs[i], names[i], "Q8", "M", "4", "EF", "64")
            if not r.startswith(b":"):
                raise AssertionError(f"VADD n{i}: {r!r}")
            if i % 5 == 0:
                c.command("VSETATTR", "v", names[i], '{"i":%d}' % i)

    def vlinks(c):
        out = {}
        for name in names:
            _, (_, layers) = c.command("VLINKS", "v", name)
            out[name] = [sorted(x[1] for x in layer[1]) for layer in layers]
        return out

    def data(c):
        wait_until(lambda: not c.command("DBSIZE")[0].startswith(b"-LOADING"), 10.0)
        _, vr = c.command("VRANGE", "v", "-", "+")
        attrs = [c.command("VGETATTR", "v", name)[1][1] for name in (names[0], names[5], names[25])]
        emb = [c.command("VEMB", "v", name, "RAW")[0] for name in (names[0], names[21])]
        return (c.command("VCARD", "v")[0], vr[1], attrs, emb)

    # Snapshots: Redis saves, Pulse loads and saves, Redis loads again.
    dr = os.path.join(ctx.tmpdir, "vec-snap-redis")
    os.mkdir(dr)
    rsrv = ctx.start_redis(in_dir(dr))
    with ctx.conn(rsrv) as c:
        fill(c, 0, 40)
        rlinks = vlinks(c)
        rdata = data(c)
        expect_raw(c, ("SAVE",), b"+OK\r\n")
    rsrv.signal_and_wait(signal.SIGKILL, 3.0)
    dp = os.path.join(ctx.tmpdir, "vec-snap-pulse")
    os.mkdir(dp)
    shutil.copyfile(os.path.join(dr, "dump.rdb"), os.path.join(dp, "dump.rdb"))
    srv = ctx.start_pulse(extra_args=in_dir(dp))
    with ctx.conn(srv) as c:
        plinks = vlinks(c)
        ctx.check("snapshot_r2p", plinks == rlinks and data(c) == rdata, "links or data differ after Redis snapshot")
        expect_raw(c, ("DEBUG", "RELOAD"), b"+OK\r\n")
        ctx.check("snapshot_reload", vlinks(c) == rlinks, "links differ after DEBUG RELOAD")
        expect_raw(c, ("SAVE",), b"+OK\r\n")
    srv.signal_and_wait(signal.SIGKILL, 3.0)
    rsrv = ctx.start_redis(in_dir(dp))
    with ctx.conn(rsrv) as c:
        ctx.check("snapshot_p2r", vlinks(c) == rlinks and data(c) == rdata, "links or data differ after Pulse snapshot")
    rsrv.stop(timeout=3)

    # AOF rewrite: Pulse rewrites its log with a vector base, reloads it, and Redis preloads it.
    da = os.path.join(ctx.tmpdir, "vec-aof")
    os.mkdir(da)
    srv = ctx.start_pulse(extra_args=in_dir(da, "--appendonly", "yes"))
    with ctx.conn(srv) as c:
        fill(c, 0, 40)
        alinks = vlinks(c)
        adata = data(c)
        expect_raw(c, ("BGREWRITEAOF",), b"+Background append only file rewriting started\r\n")
        aof = os.path.join(da, "appendonlydir", "appendonly.aof")
        ctx.check("aof_rewrite", wait_until(lambda: os.path.isfile(aof) and persistence_info(c)["aof_rewrite_in_progress"] == "0", 10.0))
    srv.signal_and_wait(signal.SIGKILL, 3.0)
    srv = ctx.start_pulse(extra_args=in_dir(da, "--appendonly", "yes"))
    with ctx.conn(srv) as c:
        ctx.check("aof_rewrite", vlinks(c) == alinks and data(c) == adata, "links or data differ after rewrite and restart")
    srv.signal_and_wait(signal.SIGTERM, 3.0)
    ra = os.path.join(ctx.tmpdir, "vec-aof-redis")
    os.mkdir(ra)
    rsrv = ctx.start_redis(["--dir", ra, "--preload-file", "aof:" + aof])
    with ctx.conn(rsrv) as c:
        ctx.check("aof_redis", vlinks(c) == alinks and data(c) == adata, "Redis differs on Pulse rewritten log")
    rsrv.stop(timeout=3)

    # Backups from Pulse restore in Pulse and preload in Redis.
    db = os.path.join(ctx.tmpdir, "vec-backup")
    os.mkdir(db)
    srv = ctx.start_pulse(extra_args=in_dir(db))
    with ctx.conn(srv) as c:
        fill(c, 0, 20)
        expect_raw(c, ("BACKUP", "START"), b"+OK\r\n")
        ctx.check("backup_p2p", wait_until(lambda: b"incrementing" in c.command("BACKUP", "STATUS")[0], 10.0))
        fill(c, 20, 40)
        expect_raw(c, ("BACKUP", "SEAL"), b"+OK\r\n")
        raw, _ = c.command("BACKUP", "LIST")
        sealed = [p.decode() for p in re.findall(rb"\$\d+\r\n(/[^\r\n]+)\r\n", raw)]
        ctx.check("backup_p2p", len(sealed) == 3, repr(sealed))
        bdata = data(c)
    srv.signal_and_wait(signal.SIGKILL, 3.0)
    combined = os.path.join(ctx.tmpdir, "vec-restored.aof")
    with open(combined, "wb") as f:
        for path in sealed[:2]:
            with open(path, "rb") as g:
                f.write(g.read())
    d2 = os.path.join(ctx.tmpdir, "vec-restored")
    os.mkdir(d2)
    srv = ctx.start_pulse(aof=combined, extra_args=in_dir(d2))
    with ctx.conn(srv) as c:
        ctx.check("backup_p2p", data(c) == bdata, "Pulse restore from backup differs")
    srv.signal_and_wait(signal.SIGTERM, 3.0)
    manifest = next(p for p in sealed if p.endswith(".manifest"))
    rd = os.path.join(ctx.tmpdir, "vec-backup-redis")
    os.mkdir(rd)
    rsrv = ctx.start_redis(["--dir", rd, "--preload-file", "aof:" + manifest])
    with ctx.conn(rsrv) as c:
        ctx.check("backup_p2r", data(c) == bdata, "Redis preload of Pulse backup differs")
    rsrv.stop(timeout=3)

    # A backup from Redis with a vector set loads in Pulse.
    dr2 = os.path.join(ctx.tmpdir, "vec-redis-backup")
    os.mkdir(dr2)
    rsrv = ctx.start_redis(in_dir(dr2))
    with ctx.conn(rsrv) as c:
        fill(c, 0, 20)
        expect_raw(c, ("BACKUP", "START"), b"+OK\r\n")
        ctx.check("backup_r2p", wait_until(lambda: b"incrementing" in c.command("BACKUP", "STATUS")[0], 10.0))
        fill(c, 20, 40)
        expect_raw(c, ("BACKUP", "SEAL"), b"+OK\r\n")
        raw, _ = c.command("BACKUP", "LIST")
        rsealed = [p.decode() for p in re.findall(rb"\$\d+\r\n(/[^\r\n]+)\r\n", raw)]
        rdata2 = data(c)
    rsrv.stop(timeout=3)
    rbase = next(p for p in rsealed if p.endswith(".base.rdb"))
    rinc = next(p for p in rsealed if p.endswith(".incr.aof"))
    combined2 = os.path.join(ctx.tmpdir, "vec-redis-restored.aof")
    with open(combined2, "wb") as f:
        for path in (rbase, rinc):
            with open(path, "rb") as g:
                f.write(g.read())
    d3 = os.path.join(ctx.tmpdir, "vec-redis-restored")
    os.mkdir(d3)
    srv = ctx.start_pulse(aof=combined2, extra_args=in_dir(d3))
    with ctx.conn(srv) as c:
        ctx.check("backup_r2p", data(c) == rdata2, "Pulse restore of Redis backup differs")
    srv.signal_and_wait(signal.SIGTERM, 3.0)



def crc64_jones(data):
    crc = 0
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = crc >> 1 ^ (0x95AC9329AC4BC9B5 if crc & 1 else 0)
    return crc



# ---------------------------------------------------------------------------
# TLS helpers and tests


def tls_files(ctx):
    """Makes the test certificates in the test's temporary directory with the openssl tool."""
    if ctx.tls_files is not None:
        return ctx.tls_files
    d = os.path.join(ctx.tmpdir, "tls")
    os.makedirs(d, exist_ok=True)
    openssl = shutil.which("openssl")
    if not openssl:
        raise AssertionError("openssl command is needed for TLS tests")

    def run(*args):
        r = subprocess.run([openssl, *args], cwd=d, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        if r.returncode != 0:
            raise AssertionError(f"openssl {' '.join(args)} failed: {r.stderr.decode(errors='replace')}")

    run("req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
        "-keyout", "root.key", "-out", "root.pem", "-days", "2", "-subj", "/CN=Test Root",
        "-addext", "basicConstraints=critical,CA:TRUE")
    run("req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
        "-keyout", "other.key", "-out", "other.pem", "-days", "2", "-subj", "/CN=Other CA",
        "-addext", "basicConstraints=critical,CA:TRUE")

    def leaf(prefix, cn, ext_text, ca="root", key_kind="ec", days="2", extra=()):
        with open(os.path.join(d, f"{prefix}.ext"), "w") as f:
            f.write(ext_text)
        if key_kind == "rsa":
            run("req", "-newkey", "rsa:2048", "-nodes", "-keyout", f"{prefix}.key", "-out", f"{prefix}.csr",
                "-subj", f"/CN={cn}")
        else:
            run("req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
                "-keyout", f"{prefix}.key", "-out", f"{prefix}.csr", "-subj", f"/CN={cn}")
        run("x509", "-req", "-in", f"{prefix}.csr", "-CA", f"{ca}.pem", "-CAkey", f"{ca}.key",
            "-CAcreateserial", "-out", f"{prefix}.pem", "-days", days, "-extfile", f"{prefix}.ext", *extra)

    server_ext = "subjectAltName=DNS:localhost,IP:127.0.0.1\nbasicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n"
    client_ext = "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature\nextendedKeyUsage=clientAuth\n"
    leaf("server", "localhost", server_ext)
    leaf("server2", "localhost", server_ext)
    leaf("server_rsa", "localhost", server_ext, key_kind="rsa")
    leaf("client", "testclient", client_ext)
    leaf("client_other", "otherclient", client_ext, ca="other")
    with open(os.path.join(d, "server.chain.pem"), "wb") as f:
        for name in ("server.pem", "root.pem"):
            with open(os.path.join(d, name), "rb") as g:
                f.write(g.read())
    run("pkey", "-in", "server.key", "-aes-256-cbc", "-passout", "pass:secret", "-out", "server_enc.key")
    run("pkey", "-in", "client.key", "-aes-256-cbc", "-passout", "pass:secret", "-out", "client_enc.key")
    ctx.tls_files = {name: os.path.join(d, name) for name in (
        "root.pem", "root.key", "other.pem", "other.key", "server.pem", "server.key",
        "server2.pem", "server2.key", "server_rsa.pem", "server_rsa.key", "server.chain.pem",
        "server_enc.key", "client.pem", "client.key", "client_other.pem", "client_other.key",
        "client_enc.key",
    )}
    return ctx.tls_files


def tls_context(ctx, cert=None, key=None, ca_file="root.pem", verify=True,
                minimum=None, maximum=None, ciphers=None):
    files = tls_files(ctx)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    if verify:
        context.verify_mode = ssl.CERT_REQUIRED
        context.check_hostname = True
        context.load_verify_locations(cafile=files[ca_file])
    else:
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
    if cert is not None:
        certfile = files[cert] if cert in files else cert
        keyfile = files[key] if key is not None and key in files else (key if key is not None else (files.get(cert.replace(".pem", ".key")) or cert.replace(".pem", ".key")))
        context.load_cert_chain(certfile=certfile, keyfile=keyfile)
    if minimum is not None:
        context.minimum_version = minimum
    if maximum is not None:
        context.maximum_version = maximum
    if ciphers is not None:
        context.set_ciphers(ciphers)
    return context


class TLSConn(Conn):
    def __init__(self, port, context, server_hostname="localhost", host="127.0.0.1", timeout=5.0, session=None):
        raw = socket.create_connection((host, port), timeout=timeout)
        raw.settimeout(timeout)
        try:
            raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        self.sock = context.wrap_socket(raw, server_hostname=server_hostname, session=session)
        self.buf = bytearray()
        self.closed = False

    def close_clean(self):
        try:
            self.sock.unwrap()
        except (ssl.SSLError, OSError):
            pass
        self.close()


def tls_ping(ctx, port, context=None, **kwargs):
    try:
        if context is None:
            context = tls_context(ctx, **kwargs)
        with TLSConn(port, context, timeout=3.0) as c:
            raw, _ = c.command("PING")
            return raw == b"+PONG\r\n"
    except Exception:
        return False


def _der_len(n):
    if n < 128:
        return bytes([n])
    out = []
    while n:
        out.insert(0, n & 255)
        n >>= 8
    return bytes([0x80 | len(out)]) + bytes(out)


def _der_tlv(tag, content):
    return bytes([tag]) + _der_len(len(content)) + content


def _der_read(buf, pos):
    tag = buf[pos]
    p = pos + 1
    length = buf[p]
    p += 1
    if length & 0x80:
        n = length & 0x7F
        length = 0
        for _ in range(n):
            length = (length << 8) | buf[p]
            p += 1
    return tag, pos, p, p + length


def _der_children(buf):
    tag, _, start, end = _der_read(buf, 0)
    out = []
    pos = start
    while pos < end:
        child = _der_read(buf, pos)
        out.append(child)
        pos = child[3]
    return out


def tls_cn_cert(ctx, name, subject=None, cn_bytes=None, value_tag=0x0C):
    """Makes a client certificate whose subject CN has the given bytes, signed by the test CA.

    OpenSSL's req refuses some CNs and limits CN length, so a placeholder CSR is patched in DER
    and signed again with openssl dgst and openssl x509.
    """
    files = tls_files(ctx)
    d = os.path.dirname(files["root.pem"])
    openssl = shutil.which("openssl")
    if not openssl:
        raise AssertionError("openssl command is needed for TLS tests")
    csr_path = os.path.join(d, name + ".csr")
    if cn_bytes is not None:
        subject = "/CN=PLACEHOLDER"
    r = subprocess.run([openssl, "req", "-new", "-key", files["client.key"], "-outform", "DER",
                        "-out", csr_path, "-subj", subject], capture_output=True)
    if r.returncode != 0:
        raise AssertionError(f"openssl req failed: {r.stderr.decode(errors='replace')}")
    csr = open(csr_path, "rb").read()
    if cn_bytes is not None:
        outer = _der_children(csr)
        tbs_raw = csr[outer[0][1]:outer[0][3]]
        alg_raw = csr[outer[1][1]:outer[1][3]]
        tbs_children = _der_children(tbs_raw)
        subject_raw = tbs_raw[tbs_children[1][1]:tbs_children[1][3]]
        sets = _der_children(subject_raw)
        set_raw = subject_raw[sets[0][1]:sets[0][3]]
        atvs = _der_children(set_raw)
        atv_raw = set_raw[atvs[0][1]:atvs[0][3]]
        atv_children = _der_children(atv_raw)
        oid_raw = atv_raw[atv_children[0][1]:atv_children[0][3]]
        new_atv = _der_tlv(0x30, oid_raw + _der_tlv(value_tag, cn_bytes))
        new_set = _der_tlv(0x31, new_atv)
        new_subject = _der_tlv(0x30, new_set)
        parts = []
        for i, child in enumerate(tbs_children):
            parts.append(new_subject if i == 1 else tbs_raw[child[1]:child[3]])
        new_tbs = _der_tlv(0x30, b"".join(parts))
        tbs_path = os.path.join(d, name + ".tbs")
        sig_path = os.path.join(d, name + ".sig")
        with open(tbs_path, "wb") as f:
            f.write(new_tbs)
        r = subprocess.run([openssl, "dgst", "-sha256", "-sign", files["client.key"],
                            "-out", sig_path, tbs_path], capture_output=True)
        if r.returncode != 0:
            raise AssertionError(f"openssl dgst failed: {r.stderr.decode(errors='replace')}")
        sig = open(sig_path, "rb").read()
        csr = _der_tlv(0x30, new_tbs + alg_raw + _der_tlv(0x03, b"\x00" + sig))
        with open(csr_path, "wb") as f:
            f.write(csr)
    pem_path = os.path.join(d, name + ".pem")
    r = subprocess.run([openssl, "x509", "-req", "-inform", "DER", "-in", csr_path,
                        "-CA", files["root.pem"], "-CAkey", files["root.key"], "-CAcreateserial",
                        "-out", pem_path, "-days", "2", "-extfile", os.path.join(d, "client.ext")],
                       capture_output=True)
    if r.returncode != 0:
        raise AssertionError(f"openssl x509 failed: {r.stderr.decode(errors='replace')}")
    return pem_path


def tls_server_args(ctx, tls_port, *, cert="server.pem", key="server.key",
                    ca="root.pem", auth="optional", passphrase=None):
    files = tls_files(ctx)
    args = ["--tls-port", str(tls_port), "--tls-cert-file", files[cert],
            "--tls-key-file", files[key], "--tls-auth-clients", auth]
    if ca is not None:
        args += ["--tls-ca-cert-file", files[ca]]
    if passphrase is not None:
        args += ["--tls-key-file-pass", passphrase]
    return args


def two_ports():
    a = free_port()
    b = free_port()
    while b == a:
        b = free_port()
    return a, b


def cert_der_hash(path):
    with open(path, "r") as f:
        der = ssl.PEM_cert_to_DER_cert(f.read())
    return hashlib.sha256(der).hexdigest()


@test(
    "tls_server",
    checks=("plain", "listeners", "tls13", "tls12", "certs", "client_list", "info",
            "pipeline", "large", "optional", "cn_user", "required", "clean_close"),
    pulse_only=True, timeout=60,
)
def tls_server(ctx):
    files = tls_files(ctx)
    port, tls_port = two_ports()
    srv = ctx.start_pulse(port=port, extra_args=tls_server_args(ctx, tls_port, auth="optional"))
    plain = ctx.conn(srv)
    expect_raw(plain, ("PING",), b"+PONG\r\n")
    ctx.check("plain", True)
    info = plain.command("INFO", "server")[0]
    ctx.check("listeners",
              f"listener1:name=tls,bind=127.0.0.1,port={tls_port}\r\n".encode() in info
              and f"listener0:name=tcp,bind=127.0.0.1,port={port}\r\n".encode() in info
              and f"tcp_port:{port}\r\n".encode() in info, info[:500])

    c = TLSConn(tls_port, tls_context(ctx))
    expect_raw(c, ("PING",), b"+PONG\r\n")
    expect_raw(c, ("SET", "tls_key", "value"), b"+OK\r\n")
    expect_raw(c, ("GET", "tls_key"), reply_bulk(b"value"))
    ctx.check("tls13", c.sock.version() == "TLSv1.3", c.sock.version())

    c12 = TLSConn(tls_port, tls_context(ctx, maximum=ssl.TLSVersion.TLSv1_2))
    expect_raw(c12, ("PING",), b"+PONG\r\n")
    ctx.check("tls12", c12.sock.version() == "TLSv1.2", c12.sock.version())
    c12.close()

    # The certificate and CA checks reject wrong names and untrusted roots.
    ok_cert = True
    for kwargs, hostname in (
        (dict(), "wrong.example"),
        (dict(ca_file="other.pem"), "localhost"),
    ):
        try:
            context = tls_context(ctx, **kwargs)
            bad = TLSConn(tls_port, context, server_hostname=hostname)
            bad.command("PING")
            bad.close()
            ok_cert = False
        except (ssl.SSLError, OSError):
            pass
    ctx.check("certs", ok_cert)

    rows = [r for r in client_fields(c) if r.get("laddr", "").endswith(f":{tls_port}")]
    ctx.check("client_list", len(rows) >= 1 and int(rows[0]["qbuf"]) >= 0, rows)
    clients_info = plain.command("INFO", "clients")[0]
    ctx.check("info", b"connected_clients:" in clients_info and b"blocked_clients:0\r\n" in clients_info)

    # Pipelines and large values.
    n = 500
    c.send(resp("PING") * n)
    for i in range(n):
        raw, _ = c.read_reply_raw()
        if raw != b"+PONG\r\n":
            raise AssertionError(f"pipeline reply {i}: {raw!r}")
    big = bytes((i * 37 + 11) & 255 for i in range(600_000))
    expect_raw(c, ("SET", "tls_big", big), b"+OK\r\n")
    expect_raw(c, ("GET", "tls_big"), reply_bulk(big))
    c.send(resp("SET", "p1", "a") + resp("GET", "p1") + resp("PING"))
    raw, _ = c.read_reply_raw()
    assert raw == b"+OK\r\n"
    raw, _ = c.read_reply_raw()
    assert raw == reply_bulk(b"a")
    raw, _ = c.read_reply_raw()
    assert raw == b"+PONG\r\n"
    ctx.check("pipeline", True)
    ctx.check("large", True)

    # auth-clients optional accepts with and without a client certificate, rejects an untrusted one.
    ok = tls_ping(ctx, tls_port)
    ok = ok and tls_ping(ctx, tls_port, cert="client.pem")
    rejected = not tls_ping(ctx, tls_port, cert="client_other.pem")
    ctx.check("optional", ok and rejected, (ok, rejected))

    # tls-auth-clients-user CN picks the ACL user with the client certificate's common name.
    expect_raw(plain, ("ACL", "SETUSER", "testclient", "on", "+@all"), b"+OK\r\n")
    expect_raw(plain, ("CONFIG", "SET", "tls-auth-clients-user", "CN"), b"+OK\r\n")
    who = TLSConn(tls_port, tls_context(ctx, cert="client.pem"))
    expect_raw(who, ("ACL", "WHOAMI"), reply_bulk(b"testclient"))
    who.close()
    expect_raw(plain, ("CONFIG", "SET", "tls-auth-clients-user", "off"), b"+OK\r\n")
    ctx.check("cn_user", True)

    # auth-clients yes requires a trusted client certificate.
    plain.command("CONFIG", "SET", "tls-auth-clients", "yes")
    ok_req = tls_ping(ctx, tls_port, cert="client.pem")
    no_cert_fails = not tls_ping(ctx, tls_port)
    ctx.check("required", ok_req and no_cert_fails, (ok_req, no_cert_fails))

    c.close_clean()
    # After a clean TLS close the client is gone and the server stays usable.
    wait_until(lambda: b"connected_clients:1\r\n" in plain.command("INFO", "clients")[0])
    ctx.check("clean_close", tls_ping(ctx, tls_port, cert="client.pem"))
    plain.close()


@test("tls_large_request", checks=("set", "get", "memory"), pulse_only=True, timeout=60)
def tls_large_request(ctx):
    """Large SET and streamed GET work over TLS without a whole value copy."""
    port, tls_port = two_ports()
    srv = ctx.start_pulse(port=port, extra_args=tls_server_args(ctx, tls_port, auth="no"))
    size = 16 * 1024 * 1024
    value = bytes(range(256)) * (size // 256)
    c = TLSConn(tls_port, tls_context(ctx), timeout=60.0)
    try:
        expect_raw(c, ("PING",), b"+PONG\r\n")
        def status_key(key):
            with open(f"/proc/{srv.proc.pid}/status") as f:
                return int(re.search(rf"^{key}:\s+(\d+)", f.read(), re.M)[1]) * 1024
        base = status_key("VmRSS")
        try:
            with open(f"/proc/{srv.proc.pid}/clear_refs", "w") as f:
                f.write("5")
        except OSError:
            pass
        expect_raw(c, ("SET", "big", value), b"+OK\r\n")
        ctx.check("set", True)
        peak = status_key("VmHWM")
        ctx.check("memory", peak - base <= size * 1.2, f"{(peak - base) / 1048576:.1f} MiB for {size / 1048576:.0f} MiB")
        raw, _ = c.command("GET", "big")
        ctx.check("get", raw == reply_bulk(value), f"len={len(raw)}")
    finally:
        c.close()


@test("tls_certificates", checks=("rsa", "chain", "encrypted_key", "client_encrypted_key"), pulse_only=True, timeout=40)
def tls_certificates(ctx):
    files = tls_files(ctx)
    for check, cert, key, passphrase in (
        ("rsa", "server_rsa.pem", "server_rsa.key", None),
        ("chain", "server.chain.pem", "server.key", None),
        ("encrypted_key", "server.pem", "server_enc.key", "secret"),
    ):
        port, tls_port = two_ports()
        srv = ctx.start_pulse(port=port, extra_args=tls_server_args(ctx, tls_port, cert=cert, key=key, passphrase=passphrase, auth="no"))
        c = TLSConn(tls_port, tls_context(ctx))
        expect_raw(c, ("PING",), b"+PONG\r\n")
        c.close_clean()
        ctx.check(check, True)
        srv.stop()
    # A client certificate encrypted with a passphrase is accepted by a required server.
    port, tls_port = two_ports()
    srv = ctx.start_pulse(port=port, extra_args=tls_server_args(ctx, tls_port, auth="yes"))
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.verify_mode = ssl.CERT_REQUIRED
    context.check_hostname = True
    context.load_verify_locations(cafile=files["root.pem"])
    context.load_cert_chain(files["client.pem"], files["client_enc.key"], password="secret")
    c = TLSConn(tls_port, context)
    expect_raw(c, ("PING",), b"+PONG\r\n")
    c.close_clean()
    ctx.check("client_encrypted_key", True)
    srv.stop()


@test("tls_100_clients", checks=("all", "listed", "alive"), pulse_only=True, timeout=60)
def tls_100_clients(ctx):
    port, tls_port = two_ports()
    srv = ctx.start_pulse(port=port, extra_args=tls_server_args(ctx, tls_port, auth="no"))
    context = tls_context(ctx)
    conns = []
    try:
        for i in range(100):
            c = TLSConn(tls_port, context, timeout=10.0)
            conns.append(c)
            expect_raw(c, ("PING",), b"+PONG\r\n")
            expect_raw(c, ("SET", f"tls_c{i}", f"v{i}"), b"+OK\r\n")
        plain = ctx.conn(srv)
        info = plain.command("INFO", "clients")[0]
        ctx.check("listed", b"connected_clients:101\r\n" in info, info[:300])
        # Concurrent pipelines on all 100 connections.
        for i, c in enumerate(conns):
            c.send(resp("GET", f"tls_c{i}") + resp("PING") * 5)
        for i, c in enumerate(conns):
            raw, _ = c.read_reply_raw()
            assert raw == reply_bulk(f"v{i}".encode()), (i, raw)
            for _ in range(5):
                raw, _ = c.read_reply_raw()
                assert raw == b"+PONG\r\n"
        ctx.check("all", True)
        for c in conns:
            c.close()
        conns.clear()
        wait_until(lambda: tls_ping(ctx, tls_port))
        ctx.check("alive", True)
        plain.close()
    finally:
        for c in conns:
            c.close()


@test("tls_pubsub_blocking", checks=("subscribe", "psubscribe", "blpop", "unblocked"), pulse_only=True, timeout=40)
def tls_pubsub_blocking(ctx):
    port, tls_port = two_ports()
    srv = ctx.start_pulse(port=port, extra_args=tls_server_args(ctx, tls_port, auth="no"))
    context = tls_context(ctx)
    sub = TLSConn(tls_port, context)
    sub.send(resp("SUBSCRIBE", "tlschan"))
    raw, val = sub.read_reply_raw()
    assert b"subscribe" in raw
    pub = TLSConn(tls_port, context)
    _, (_, count) = pub.command("PUBLISH", "tlschan", "hello")
    assert int(count) == 1
    raw, val = sub.read_reply_raw()
    assert raw == b"*3\r\n$7\r\nmessage\r\n$7\r\ntlschan\r\n$5\r\nhello\r\n", raw
    ctx.check("subscribe", True)
    psub = TLSConn(tls_port, context)
    psub.send(resp("PSUBSCRIBE", "tls*"))
    r, _ = psub.read_reply_raw()
    assert b"psubscribe" in r
    _, (_, count) = pub.command("PUBLISH", "tlschan", "pat")
    assert int(count) == 2
    r, _ = psub.read_reply_raw()
    assert b"pmessage" in r and b"pat" in r
    ctx.check("psubscribe", True)

    blocker = TLSConn(tls_port, context, timeout=10.0)
    blocker.send(resp("BLPOP", "tlslist", "5"))
    time.sleep(0.1)
    _, (_, pushed) = pub.command("LPUSH", "tlslist", "item")
    assert int(pushed) == 1
    r, _ = blocker.read_reply_raw()
    assert r.startswith(b"*2\r\n") and b"tlslist" in r and b"item" in r, r
    ctx.check("blpop", True)

    # CLIENT UNBLOCK on a waiting TLS client.
    blocker.send(resp("BLPOP", "tlslist2", "0"))
    time.sleep(0.1)
    rows = client_fields(pub, "LIST")
    ids = [r["id"] for r in rows if r.get("flags", "").find("b") >= 0]
    assert ids, rows
    _, (_, n) = pub.command("CLIENT", "UNBLOCK", ids[0], "ERROR")
    assert int(n) == 1
    r, _ = blocker.read_reply_raw()
    assert b"UNBLOCKED" in r, r
    ctx.check("unblocked", True)
    for c in (sub, psub, blocker, pub):
        c.close()


@test(
    "tls_settings",
    checks=("get", "protocols", "protocol_spaces", "client_key_setting", "ciphers", "sessions", "reload", "bad_reload",
            "port_move", "listener_zero", "ca_reload", "encrypted"),
    pulse_only=True, timeout=60,
)
def tls_settings(ctx):
    files = tls_files(ctx)
    port, tls_port = two_ports()
    other_port = free_port()
    while other_port in (port, tls_port):
        other_port = free_port()
    srv = ctx.start_pulse(port=port, extra_args=tls_server_args(ctx, tls_port, auth="optional"))
    admin = ctx.conn(srv)

    _, (_, body) = admin.command("CONFIG", "GET", "tls-*")
    cfg = {}
    for i in range(0, len(body), 2):
        cfg[body[i][1]] = body[i + 1][1]
    expected = {
        b"tls-port", b"tls-cert-file", b"tls-key-file", b"tls-key-file-pass",
        b"tls-client-cert-file", b"tls-client-key-file", b"tls-client-key-file-pass",
        b"tls-dh-params-file", b"tls-ca-cert-file", b"tls-ca-cert-dir",
        b"tls-auth-clients", b"tls-auth-clients-user", b"tls-protocols", b"tls-ciphers",
        b"tls-ciphersuites", b"tls-prefer-server-ciphers", b"tls-session-caching",
        b"tls-session-cache-size", b"tls-session-cache-timeout", b"tls-groups",
        b"tls-replication", b"tls-cluster", b"tls-expected-peer-name",
    }
    ctx.check("get", expected.issubset(set(cfg.keys())) and cfg[b"tls-port"] == str(tls_port).encode(), sorted(cfg.keys()))

    # Protocols.
    expect_raw(admin, ("CONFIG", "SET", "tls-protocols", "TLSv1.2"), b"+OK\r\n")
    ctx.check("protocols",
              tls_ping(ctx, tls_port, minimum=ssl.TLSVersion.TLSv1_2, maximum=ssl.TLSVersion.TLSv1_2)
              and not tls_ping(ctx, tls_port, minimum=ssl.TLSVersion.TLSv1_3, maximum=ssl.TLSVersion.TLSv1_3))
    expect_raw(admin, ("CONFIG", "SET", "tls-protocols", "TLSv1.2 TLSv1.3"), b"+OK\r\n")
    assert tls_ping(ctx, tls_port, minimum=ssl.TLSVersion.TLSv1_3, maximum=ssl.TLSVersion.TLSv1_3)
    raw, _ = admin.command("CONFIG", "SET", "tls-protocols", "TLSv1.9")
    assert raw.startswith(b"-ERR CONFIG SET failed (possibly related to argument 'tls-protocols')"), raw
    raw_get = admin.command("CONFIG", "GET", "tls-protocols")[0]
    assert b"TLSv1.2 TLSv1.3" in raw_get, raw_get
    for bad in ("TLSv1.2  TLSv1.3", " TLSv1.2 TLSv1.3", "TLSv1.2 TLSv1.3 ", "TLSv1.2\tTLSv1.3"):
        raw, _ = admin.command("CONFIG", "SET", "tls-protocols", bad)
        assert raw.startswith(b"-ERR CONFIG SET failed (possibly related to argument 'tls-protocols')"), (bad, raw)
    raw_get = admin.command("CONFIG", "GET", "tls-protocols")[0]
    assert b"TLSv1.2 TLSv1.3" in raw_get, raw_get
    ctx.check("protocol_spaces", True)

    # Redis accepts either client setting alone and stores it without building a client context.
    missing_client = os.path.join(os.path.dirname(files["root.pem"]), "missing-client.pem")
    expect_raw(admin, ("CONFIG", "SET", "tls-client-key-file", missing_client), b"+OK\r\n")
    assert missing_client.encode() in admin.command("CONFIG", "GET", "tls-client-key-file")[0]
    expect_raw(admin, ("CONFIG", "SET", "tls-client-key-file", ""), b"+OK\r\n")
    expect_raw(admin, ("CONFIG", "SET", "tls-client-cert-file", missing_client), b"+OK\r\n")
    assert missing_client.encode() in admin.command("CONFIG", "GET", "tls-client-cert-file")[0]
    expect_raw(admin, ("CONFIG", "SET", "tls-client-cert-file", ""), b"+OK\r\n")
    ctx.check("client_key_setting", True)

    # Cipher lists and ciphersuites.
    expect_raw(admin, ("CONFIG", "SET", "tls-ciphersuites", "TLS_AES_128_GCM_SHA256"), b"+OK\r\n")
    c = TLSConn(tls_port, tls_context(ctx, minimum=ssl.TLSVersion.TLSv1_3, maximum=ssl.TLSVersion.TLSv1_3))
    assert c.sock.cipher()[0] == "TLS_AES_128_GCM_SHA256", c.sock.cipher()
    c.close()
    expect_raw(admin, ("CONFIG", "SET", "tls-ciphersuites", ""), b"+OK\r\n")
    expect_raw(admin, ("CONFIG", "SET", "tls-protocols", "TLSv1.2"), b"+OK\r\n")
    expect_raw(admin, ("CONFIG", "SET", "tls-ciphers", "ECDHE-ECDSA-AES128-GCM-SHA256"), b"+OK\r\n")
    c = TLSConn(tls_port, tls_context(ctx, maximum=ssl.TLSVersion.TLSv1_2))
    assert c.sock.cipher()[0] == "ECDHE-ECDSA-AES128-GCM-SHA256", c.sock.cipher()
    c.close()
    expect_raw(admin, ("CONFIG", "SET", "tls-ciphers", ""), b"+OK\r\n")
    expect_raw(admin, ("CONFIG", "SET", "tls-protocols", ""), b"+OK\r\n")
    raw, _ = admin.command("CONFIG", "SET", "tls-ciphers", "NOPE")
    assert b"Unable to update TLS configuration" in raw, raw
    raw, _ = admin.command("CONFIG", "SET", "tls-groups", "NOPE")
    assert b"Unable to update TLS configuration" in raw, raw
    expect_raw(admin, ("CONFIG", "SET", "tls-prefer-server-ciphers", "yes"), b"+OK\r\n")
    assert tls_ping(ctx, tls_port)
    expect_raw(admin, ("CONFIG", "SET", "tls-prefer-server-ciphers", "no"), b"+OK\r\n")
    assert tls_ping(ctx, tls_port)
    ctx.check("ciphers", True)

    # Session resumption follows tls-session-caching.
    expect_raw(admin, ("CONFIG", "SET", "tls-session-caching", "yes"), b"+OK\r\n")
    context = tls_context(ctx)
    first = TLSConn(tls_port, context)
    first.command("PING")
    session = first.sock.session
    first.close_clean()
    time.sleep(0.05)
    second = TLSConn(tls_port, context, session=session)
    reused = second.sock.session_reused
    second.close()
    expect_raw(admin, ("CONFIG", "SET", "tls-session-caching", "no"), b"+OK\r\n")
    assert tls_ping(ctx, tls_port)
    context2 = tls_context(ctx)
    third = TLSConn(tls_port, context2)
    third.command("PING")
    session2 = third.sock.session
    third.close_clean()
    time.sleep(0.05)
    fourth = TLSConn(tls_port, context2, session=session2)
    reused_off = fourth.sock.session_reused
    fourth.close()
    expect_raw(admin, ("CONFIG", "SET", "tls-session-caching", "yes"), b"+OK\r\n")
    ctx.check("sessions", reused and not reused_off, (reused, reused_off))

    # Certificate/key reload: single fails, pair in one CONFIG SET switches.
    old_hash = cert_der_hash(files["server.pem"])
    new_hash = cert_der_hash(files["server2.pem"])
    c = TLSConn(tls_port, tls_context(ctx))
    c.command("PING")
    h0 = hashlib.sha256(c.sock.getpeercert(binary_form=True)).hexdigest()
    c.close()
    assert h0 == old_hash
    raw, _ = admin.command("CONFIG", "SET", "tls-cert-file", files["server2.pem"])
    assert raw.startswith(b"-ERR CONFIG SET failed"), raw
    expect_raw(admin, ("CONFIG", "SET", "tls-cert-file", files["server2.pem"],
                       "tls-key-file", files["server2.key"]), b"+OK\r\n")
    c = TLSConn(tls_port, tls_context(ctx))
    c.command("PING")
    h1 = hashlib.sha256(c.sock.getpeercert(binary_form=True)).hexdigest()
    c.close()
    assert h1 == new_hash, (h1, new_hash)
    ctx.check("reload", True)
    missing = os.path.join(os.path.dirname(files["root.pem"]), "nope.pem")
    raw, _ = admin.command("CONFIG", "SET", "tls-cert-file", missing)
    assert raw.startswith(b"-ERR CONFIG SET failed (possibly related to argument 'tls-cert-file')"), raw
    raw_get = admin.command("CONFIG", "GET", "tls-cert-file")[0]
    assert files["server2.pem"].encode() in raw_get, raw_get
    c = TLSConn(tls_port, tls_context(ctx))
    c.command("PING")
    c.close()
    ctx.check("bad_reload", True)

    # TLS port moves at runtime.
    expect_raw(admin, ("CONFIG", "SET", "tls-port", str(other_port)), b"+OK\r\n")
    time.sleep(0.1)
    old_refused = False
    try:
        with TLSConn(tls_port, tls_context(ctx)):
            pass
    except OSError:
        old_refused = True
    assert old_refused
    assert tls_ping(ctx, other_port)
    info = admin.command("INFO", "server")[0]
    assert f"listener1:name=tls,bind=127.0.0.1,port={other_port}\r\n".encode() in info, info
    ctx.check("port_move", True)
    tls_port = other_port

    # A port set to 0 leaves its listener line without bind or port, like Redis.
    expect_raw(admin, ("CONFIG", "SET", "tls-port", "0"), b"+OK\r\n")
    time.sleep(0.05)
    info = admin.command("INFO", "server")[0]
    assert b"listener1:name=tls\r\n" in info and b"listener1:name=tls," not in info, info
    expect_raw(admin, ("CONFIG", "SET", "tls-port", str(other_port)), b"+OK\r\n")
    expect_raw(admin, ("CONFIG", "SET", "port", "0"), b"+OK\r\n")
    time.sleep(0.05)
    info = admin.command("INFO", "server")[0]
    assert b"listener0:name=tcp\r\n" in info and b"listener0:name=tcp," not in info, info
    assert f"listener1:name=tls,bind=127.0.0.1,port={other_port}\r\n".encode() in info, info
    assert f"tcp_port:{other_port}\r\n".encode() in info, info
    expect_raw(admin, ("CONFIG", "SET", "port", str(port)), b"+OK\r\n")
    time.sleep(0.05)
    ctx.check("listener_zero", True)

    # A bad CA path fails and leaves the old trust store working.
    raw, _ = admin.command("CONFIG", "SET", "tls-ca-cert-file", os.path.join(os.path.dirname(files["root.pem"]), "nope.pem"))
    assert raw.startswith(b"-ERR CONFIG SET failed"), raw
    assert tls_ping(ctx, tls_port)
    expect_raw(admin, ("CONFIG", "SET", "tls-ca-cert-file", files["root.pem"]), b"+OK\r\n")
    ctx.check("ca_reload", True)

    # Encrypted private key via runtime settings.
    expect_raw(admin, ("CONFIG", "SET", "tls-cert-file", files["server.pem"],
                       "tls-key-file", files["server_enc.key"],
                       "tls-key-file-pass", "secret"), b"+OK\r\n")
    assert tls_ping(ctx, tls_port)
    assert not tls_ping(ctx, tls_port, ca_file="other.pem")
    ctx.check("encrypted", True)
    admin.close()


@test(
    "tls_startup_and_restart",
    checks=("missing_cert", "missing_key", "bad_cert", "no_ca", "client_key_only", "bad_protocol", "bad_ciphers",
            "bad_groups", "bad_ca", "same_port", "encrypted_key", "config_file", "restart"),
    pulse_only=True, timeout=60,
)
def tls_startup_and_restart(ctx):
    files = tls_files(ctx)
    base = [PULSE_BIN, "--host", "127.0.0.1", "--save", "", "--dir", ctx.tmpdir]

    def fails(extra, contains):
        p = subprocess.Popen(base + extra, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        try:
            out, _ = p.communicate(timeout=4)
        except subprocess.TimeoutExpired:
            p.kill()
            out, _ = p.communicate()
            return False
        text = out.decode(errors="replace")
        return p.returncode != 0 and contains in text

    port, tls_port = two_ports()
    ctx.check("missing_cert", fails(["--port", str(port), "--tls-port", str(tls_port)], "No tls-cert-file configured!"))
    ctx.check("missing_key", fails(["--port", str(port), "--tls-port", str(tls_port), "--tls-cert-file", files["server.pem"]], "No tls-key-file configured!"))
    ctx.check("bad_cert", fails(["--port", str(port), "--tls-port", str(tls_port), "--tls-cert-file", files["server.key"], "--tls-key-file", files["server.key"], "--tls-auth-clients", "no"], "Failed to load certificate"))
    ctx.check("no_ca", fails(["--port", str(port), "--tls-port", str(tls_port), "--tls-cert-file", files["server.pem"], "--tls-key-file", files["server.key"]], "Either tls-ca-cert-file or tls-ca-cert-dir"))
    ok_args = ["--port", str(port), "--tls-port", str(tls_port), "--tls-cert-file", files["server.pem"], "--tls-key-file", files["server.key"], "--tls-auth-clients", "no"]
    ctx.check("bad_protocol", fails(ok_args + ["--tls-protocols", "TLSv1.9"], "Invalid tls-protocols"))
    ctx.check("bad_ciphers", fails(ok_args + ["--tls-ciphers", "NOPE"], "Failed to configure ciphers"))
    ctx.check("bad_groups", fails(ok_args + ["--tls-groups", "NOPE"], "Failed to configure TLS groups"))
    missing = os.path.join(os.path.dirname(files["root.pem"]), "nope.pem")
    ctx.check("bad_ca", fails(ok_args + ["--tls-ca-cert-file", missing], "Failed to configure CA"))
    key_port, key_tls = two_ports()
    key_srv = ctx.start_pulse(port=key_port, extra_args=[
        "--tls-port", str(key_tls), "--tls-cert-file", files["server.pem"], "--tls-key-file", files["server.key"],
        "--tls-ca-cert-file", files["root.pem"], "--tls-auth-clients", "no",
        "--tls-client-key-file", os.path.join(ctx.tmpdir, "no-such-key.pem"),
    ])
    assert tls_ping(ctx, key_tls)
    key_srv.stop()
    ctx.check("client_key_only", True)
    p_same = subprocess.Popen(base + ["--port", str(port), "--tls-port", str(port), "--tls-cert-file", files["server.pem"], "--tls-key-file", files["server.key"], "--tls-auth-clients", "no"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    try:
        out_same, _ = p_same.communicate(timeout=4)
        same_ok = p_same.returncode != 0
    except subprocess.TimeoutExpired:
        p_same.kill()
        p_same.communicate()
        same_ok = False
    ctx.check("same_port", same_ok)
    ctx.check("encrypted_key", fails(ok_args + ["--tls-key-file", files["server_enc.key"], "--tls-key-file-pass", "wrong"], "Failed to load private key"))

    # A configuration file loads TLS settings.
    conf_port, conf_tls = two_ports()
    conf = os.path.join(ctx.tmpdir, "tls.conf")
    with open(conf, "w") as f:
        f.write(
            "bind 127.0.0.1\n"
            f"port {conf_port}\n"
            f"tls-port {conf_tls}\n"
            f"tls-cert-file {files['server.pem']}\n"
            f"tls-key-file {files['server.key']}\n"
            f"tls-ca-cert-file {files['root.pem']}\n"
            "tls-auth-clients optional\n"
            "save \"\"\n"
            "appendonly no\n"
            f"dir {ctx.tmpdir}\n"
        )
    p = subprocess.Popen([PULSE_BIN, conf], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    try:
        wait_until(lambda: tls_ping(ctx, conf_tls), timeout=5.0)
        ctx.check("config_file", True)
    finally:
        p.terminate()
        try:
            p.wait(timeout=3)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()

    # Stop and start again on the same TLS port with the same AOF.
    aof = os.path.join(ctx.tmpdir, "restart.aof")
    port2, tls2 = two_ports()
    srv = ctx.start_pulse(aof=aof, port=port2, extra_args=tls_server_args(ctx, tls2, auth="no"))
    c = TLSConn(tls2, tls_context(ctx))
    expect_raw(c, ("SET", "persisted", "yes"), b"+OK\r\n")
    c.close_clean()
    srv.stop()
    srv2 = ctx.start_pulse(aof=aof, port=port2, extra_args=tls_server_args(ctx, tls2, auth="no"))
    c = TLSConn(tls2, tls_context(ctx))
    expect_raw(c, ("GET", "persisted"), reply_bulk(b"yes"))
    c.close_clean()
    assert tls_ping(ctx, tls2)
    ctx.check("restart", True)
    srv2.stop()


@test("tls_cn_safety", checks=("nul", "invalid_utf8", "multiple", "long"), pulse_only=True, timeout=40)
def tls_cn_safety(ctx):
    files = tls_files(ctx)
    certs = {
        "nul": tls_cn_cert(ctx, "cn_nul", cn_bytes=b"admin\x00tail"),
        "invalid_utf8": tls_cn_cert(ctx, "cn_badutf", cn_bytes=b"bad\xff\xfe", value_tag=0x16),
        "long": tls_cn_cert(ctx, "cn_long", cn_bytes=b"a" * 300),
        "multiple": tls_cn_cert(ctx, "cn_multi", subject="/CN=first/CN=second"),
    }
    port, tls_port = two_ports()
    srv = ctx.start_pulse(port=port, extra_args=tls_server_args(ctx, tls_port, auth="yes"))
    admin = ctx.conn(srv)
    expect_raw(admin, ("CONFIG", "SET", "tls-auth-clients-user", "CN"), b"+OK\r\n")
    # Users whose names a truncating or naive CN reader could pick.
    for user in ("admin", "first", "a" * 255):
        expect_raw(admin, ("ACL", "SETUSER", user, "on", "+@all"), b"+OK\r\n")
    for check, path in certs.items():
        context = tls_context(ctx, cert=path, key=files["client.key"])
        c = TLSConn(tls_port, context)
        expect_raw(c, ("ACL", "WHOAMI"), reply_bulk(b"default"))
        c.close()
        ctx.check(check, True)
    admin.close()


@test(
    "tls_cn_acl",
    checks=("disabled_default_on", "disabled_default_off", "off_after", "changed_after", "deleted_after"),
    pulse_only=True, timeout=40,
)
def tls_cn_acl(ctx):
    files = tls_files(ctx)
    disabled_cert = tls_cn_cert(ctx, "cn_disabled", subject="/CN=disabled")
    default_cert = tls_cn_cert(ctx, "cn_default", subject="/CN=default")
    port, tls_port = two_ports()
    srv = ctx.start_pulse(port=port, extra_args=tls_server_args(ctx, tls_port, auth="yes"))
    admin = ctx.conn(srv)
    expect_raw(admin, ("CONFIG", "SET", "tls-auth-clients-user", "CN"), b"+OK\r\n")
    expect_raw(admin, ("ACL", "SETUSER", "disabled", "off", ">pw", "~*", "+@all"), b"+OK\r\n")
    expect_raw(admin, ("ACL", "SETUSER", "testclient", "reset", "on", ">pw", "+@all", "~x*"), b"+OK\r\n")
    expect_raw(admin, ("SET", "secret:x", "TOPSECRET"), b"+OK\r\n")

    # A certificate for a disabled user stays whatever the session already was.
    c = TLSConn(tls_port, tls_context(ctx, cert=disabled_cert, key="client.key"))
    expect_raw(c, ("ACL", "WHOAMI"), reply_bulk(b"default"))
    expect_raw(c, ("GET", "secret:x"), reply_bulk(b"TOPSECRET"))
    c.close()
    ctx.check("disabled_default_on", True)

    expect_raw(admin, ("ACL", "SETUSER", "default", "off"), b"+OK\r\n")
    for cert in (disabled_cert, default_cert):
        c = TLSConn(tls_port, tls_context(ctx, cert=cert, key="client.key"))
        raw, _ = c.command("GET", "secret:x")
        assert raw.startswith(b"-NOAUTH Authentication required."), (cert, raw)
        c.close()
    ctx.check("disabled_default_off", True)
    expect_raw(admin, ("ACL", "SETUSER", "default", "on"), b"+OK\r\n")

    # A logged-in certificate client follows later ACL changes: off keeps the session,
    # changed rules apply at once, and deletion closes it.
    c = TLSConn(tls_port, tls_context(ctx, cert="client.pem"))
    expect_raw(c, ("ACL", "WHOAMI"), reply_bulk(b"testclient"))
    expect_raw(c, ("SET", "x1", "v"), b"+OK\r\n")
    expect_raw(c, ("GET", "x1"), reply_bulk(b"v"))
    expect_raw(admin, ("ACL", "SETUSER", "testclient", "off"), b"+OK\r\n")
    expect_raw(c, ("PING",), b"+PONG\r\n")
    expect_raw(c, ("GET", "x1"), reply_bulk(b"v"))
    expect_raw(c, ("ACL", "WHOAMI"), reply_bulk(b"testclient"))
    ctx.check("off_after", True)
    expect_raw(admin, ("ACL", "SETUSER", "testclient", "reset", "on", ">pw", "+get", "~x*"), b"+OK\r\n")
    raw, _ = c.command("SET", "x2", "v")
    assert raw.startswith(b"-NOPERM"), raw
    raw, _ = c.command("ACL", "WHOAMI")
    assert raw.startswith(b"-NOPERM"), raw
    expect_raw(c, ("GET", "x1"), reply_bulk(b"v"))
    ctx.check("changed_after", True)
    expect_raw(admin, ("ACL", "DELUSER", "testclient"), b":1\r\n")
    assert c.expect_closed(2.0)
    c.close()
    ctx.check("deleted_after", True)
    admin.close()


@test("tls_failed_config_no_leak", checks=("bounded", "still_works"), pulse_only=True, timeout=60)
def tls_failed_config_no_leak(ctx):
    files = tls_files(ctx)
    port, tls_port = two_ports()
    srv = ctx.start_pulse(port=port, extra_args=tls_server_args(ctx, tls_port, auth="no"))
    admin = ctx.conn(srv)
    missing_dir = os.path.dirname(files["root.pem"])
    cases = (
        ("cert", ("CONFIG", "SET", "tls-cert-file", os.path.join(missing_dir, "missing-cert.pem"))),
        ("client", ("CONFIG", "SET", "tls-client-cert-file", files["client.pem"],
                    "tls-client-key-file", os.path.join(missing_dir, "missing-key.pem"))),
    )
    ok = True
    detail = []
    for label, args in cases:
        raw, _ = admin.command(*args)
        assert raw.startswith(b"-ERR CONFIG SET failed"), raw
        # Warm one stretch, then compare the next stretch with it. A CStr arena slot leaked
        # per path string would add about 4 KiB per call, or 4 MiB over 1000 calls.
        for _ in range(1000):
            raw, _ = admin.command(*args)
            if not raw.startswith(b"-ERR CONFIG SET failed"):
                raise AssertionError(f"unexpected reply: {raw!r}")
        time.sleep(0.05)
        before = read_rss_bytes(srv.proc.pid)
        for _ in range(1000):
            raw, _ = admin.command(*args)
            if not raw.startswith(b"-ERR CONFIG SET failed"):
                raise AssertionError(f"unexpected reply: {raw!r}")
        time.sleep(0.05)
        after = read_rss_bytes(srv.proc.pid)
        detail.append(f"{label} grew {after - before} bytes (before {before}, after {after})")
        if after - before >= 1024 * 1024:
            ok = False
    ctx.check("bounded", ok, "; ".join(detail))
    assert tls_ping(ctx, tls_port)
    ctx.check("still_works", True)
    admin.close()


@test(
    "tls_config_atomic",
    checks=("tls_port_atomic", "cert_atomic", "plain_port_atomic"),
    pulse_only=True, timeout=60,
)
def tls_config_atomic(ctx):
    files = tls_files(ctx)
    port, tls_port = two_ports()
    srv = ctx.start_pulse(port=port, extra_args=tls_server_args(ctx, tls_port, auth="no"))
    admin = ctx.conn(srv)
    old_hash = cert_der_hash(files["server.pem"])

    def cget(name):
        _, (_, items) = admin.command("CONFIG", "GET", name)
        for i in range(0, len(items), 2):
            if items[i][1] == name.encode():
                return items[i + 1][1]
        return None

    def assert_old():
        assert cget("tls-port") == str(tls_port).encode()
        assert cget("tls-cert-file") == files["server.pem"].encode()
        assert cget("tls-key-file") == files["server.key"].encode()

    def assert_old_tls():
        c = TLSConn(tls_port, tls_context(ctx))
        expect_raw(c, ("PING",), b"+PONG\r\n")
        h = hashlib.sha256(c.sock.getpeercert(binary_form=True)).hexdigest()
        c.close()
        assert h == old_hash

    busy = free_port()
    hold = socket.socket()
    hold.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    hold.bind(("127.0.0.1", busy))
    hold.listen(1)
    try:
        # A busy TLS port plus a new certificate leaves both settings and both effects old.
        raw, _ = admin.command("CONFIG", "SET", "tls-port", str(busy),
                               "tls-cert-file", files["server2.pem"], "tls-key-file", files["server2.key"])
        assert raw.startswith(b"-ERR CONFIG SET failed (possibly related to argument 'tls-port')"), raw
        assert_old()
        assert_old_tls()
        ctx.check("tls_port_atomic", True)

        # A bad certificate plus a free new TLS port leaves the old listener and certificate.
        fresh = free_port()
        missing = os.path.join(os.path.dirname(files["root.pem"]), "missing-atomic.pem")
        raw, _ = admin.command("CONFIG", "SET", "tls-cert-file", missing, "tls-key-file", missing,
                               "tls-port", str(fresh))
        assert raw.startswith(b"-ERR CONFIG SET failed (possibly related to argument 'tls-cert-file')"), raw
        assert_old()
        assert not ping_ok("127.0.0.1", fresh)
        assert_old_tls()
        ctx.check("cert_atomic", True)

        # A busy plain port plus a new certificate rolls both back too.
        raw, _ = admin.command("CONFIG", "SET", "port", str(busy),
                               "tls-cert-file", files["server2.pem"], "tls-key-file", files["server2.key"])
        assert raw.startswith(b"-ERR CONFIG SET failed (possibly related to argument 'port')"), raw
        assert cget("port") == str(port).encode()
        assert_old()
        assert ping_ok("127.0.0.1", port)
        assert_old_tls()
        ctx.check("plain_port_atomic", True)
    finally:
        hold.close()
        admin.close()


@test(
    "tls_fork_children_quiet",
    checks=("save_child", "rewrite_child", "quiet", "listener"),
    pulse_only=True, timeout=60,
)
def tls_fork_children_quiet(ctx):
    files = tls_files(ctx)
    port, tls_port = two_ports()
    srv = ctx.start_pulse(port=port, extra_args=tls_server_args(ctx, tls_port, auth="no"))
    admin = ctx.conn(srv)
    val = "x" * 300
    for start in range(0, 40000, 1000):
        admin.send(b"".join(resp("SET", f"fork{k}", val) for k in range(start, start + 1000)))
        for _ in range(1000):
            admin.read_reply_raw()
    tls = TLSConn(tls_port, tls_context(ctx))
    expect_raw(tls, ("PING",), b"+PONG\r\n")

    def children():
        try:
            with open(f"/proc/{srv.proc.pid}/task/{srv.proc.pid}/children") as f:
                return [int(x) for x in f.read().split()]
        except (OSError, ValueError):
            return []

    def run_child(command, reply, check, key):
        stop = threading.Event()
        ready = threading.Event()
        seen = {}

        def scan():
            first = True
            while not stop.is_set():
                for child in children():
                    try:
                        seen[child] = [os.readlink(f"/proc/{child}/fd/{fd}") for fd in os.listdir(f"/proc/{child}/fd")]
                    except OSError:
                        continue
                if first:
                    ready.set()
                    first = False
                time.sleep(0.0002)

        th = threading.Thread(target=scan)
        th.start()
        try:
            assert ready.wait(2.0)
            expect_raw(admin, (command,), reply)
            wait_until(lambda: any(seen.values()) and not children(), 15.0)
            time.sleep(0.2)
            assert not select.select([tls.sock], [], [], 0.05)[0], f"{command} child sent data to the TLS peer"
        finally:
            stop.set()
            th.join()
        assert seen, f"no {command} child was observed"
        for child, fds in seen.items():
            assert fds and not any(target.startswith("socket:[") for target in fds), (command, child, fds)
        expect_raw(tls, ("PING",), b"+PONG\r\n")
        ctx.check(check, True)
        ctx.check(key, True)

    run_child("BGSAVE", b"+Background saving started\r\n", "save_child", "quiet")
    run_child("BGREWRITEAOF", b"+Background append only file rewriting started\r\n", "rewrite_child", "quiet")
    assert tls_ping(ctx, tls_port)
    ctx.check("listener", True)
    tls.close()
    admin.close()


@test(
    "tls_hostile",
    checks=("plaintext", "truncated", "partial", "timeout", "maxclients", "flood", "output_limit"),
    pulse_only=True, timeout=60,
)
def tls_hostile(ctx):
    port, tls_port = two_ports()
    srv = ctx.start_pulse(port=port, extra_args=tls_server_args(ctx, tls_port, auth="no"))
    admin = ctx.conn(srv)

    def raw_close(data, wait=1.0):
        s = socket.create_connection(("127.0.0.1", tls_port), timeout=2)
        s.settimeout(wait)
        if data:
            s.sendall(data)
        try:
            while True:
                chunk = s.recv(4096)
                if not chunk:
                    break
        except (socket.timeout, ConnectionResetError, OSError):
            pass
        s.close()

    raw_close(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
    ctx.check("plaintext", tls_ping(ctx, tls_port))
    raw_close(b"\x16\x03\x01\x00\x05abcde")
    ctx.check("truncated", tls_ping(ctx, tls_port))
    raw_close(b"\x16\x03\x01\x01\x00" + b"x" * 10)
    ctx.check("partial", tls_ping(ctx, tls_port))

    # An unfinished handshake is closed after the deadline.
    s = socket.create_connection(("127.0.0.1", tls_port), timeout=2)
    s.settimeout(8)
    t0 = time.monotonic()
    try:
        data = s.recv(10)
    except (socket.timeout, ConnectionResetError, OSError):
        data = b"timeout"
    elapsed = time.monotonic() - t0
    s.close()
    ctx.check("timeout", data == b"" and 3.0 < elapsed < 7.5, (data, elapsed))
    assert tls_ping(ctx, tls_port)

    # A handshake flood closes and leaves little memory behind.
    rss_before = read_rss_bytes(srv.proc.pid)
    s = socket.create_connection(("127.0.0.1", tls_port), timeout=2)
    s.settimeout(1)
    sent = 0
    try:
        while sent < 2_000_000:
            s.sendall(b"\x16\x03\x01\x40\x00" + b"x" * 16384)
            sent += 16389
    except (ConnectionResetError, BrokenPipeError, socket.timeout, OSError):
        pass
    try:
        s.recv(100)
    except (socket.timeout, ConnectionResetError, OSError):
        pass
    s.close()
    time.sleep(0.1)
    rss_after = read_rss_bytes(srv.proc.pid)
    ctx.check("flood", tls_ping(ctx, tls_port) and rss_after - rss_before < 64 * 1024 * 1024, (sent, rss_before, rss_after))
    admin.close()
    srv.stop()

    # Incomplete handshakes count toward maxclients; a full TLS port closes new ones.
    port2, tls2 = two_ports()
    srv2 = ctx.start_pulse(port=port2, extra_args=["--maxclients", "3"] + tls_server_args(ctx, tls2, auth="no"))
    admin = ctx.conn(srv2)
    raw1 = socket.create_connection(("127.0.0.1", tls2), timeout=2)
    raw2 = socket.create_connection(("127.0.0.1", tls2), timeout=2)
    try:
        wait_until(lambda: b"connected_clients:3\r\n" in admin.command("INFO", "clients")[0], timeout=3.0)
        raw3 = socket.create_connection(("127.0.0.1", tls2), timeout=2)
        raw3.settimeout(1)
        try:
            closed = raw3.recv(10) == b""
        except (ConnectionResetError, OSError):
            closed = True
        raw3.close()
        stats = admin.command("INFO", "stats")[0]
        ctx.check("maxclients", closed and b"rejected_connections:1\r\n" in stats, stats[:500])
    finally:
        raw1.close()
        raw2.close()
    wait_until(lambda: b"connected_clients:1\r\n" in admin.command("INFO", "clients")[0], timeout=3.0)
    assert tls_ping(ctx, tls2)
    admin.close()
    srv2.stop()

    # Output limits count ciphertext that waits for a slow TLS reader.
    port3, tls3 = two_ports()
    srv3 = ctx.start_pulse(port=port3, extra_args=["--client-output-buffer-limit", "normal 65536 0 0"] + tls_server_args(ctx, tls3, auth="no"))
    admin = ctx.conn(srv3)
    c = TLSConn(tls3, tls_context(ctx), timeout=10.0)
    expect_raw(c, ("SET", "big", b"y" * 200_000), b"+OK\r\n")
    dropped = False
    try:
        for _ in range(30):
            c.send(resp("GET", "big"))
        time.sleep(0.3)
        try:
            c.sock.settimeout(0.5)
            while c.sock.recv(65536):
                pass
        except (ssl.SSLError, OSError):
            dropped = True
    except (ssl.SSLError, OSError):
        dropped = True
    if not dropped:
        dropped = c.expect_closed(timeout=1.0)
    wait_until(lambda: b"client_output_buffer_limit_disconnections:" in admin.command("INFO", "stats")[0]
               and int(re.search(rb"client_output_buffer_limit_disconnections:(\d+)", admin.command("INFO", "stats")[0]).group(1)) >= 1, timeout=3.0)
    ctx.check("output_limit", dropped and tls_ping(ctx, tls3))
    c.close()
    admin.close()
    srv3.stop()


@test("tls_protected_mode", checks=("local", "denied", "allowed"), pulse_only=True, timeout=30)
def tls_protected_mode(ctx):
    files = tls_files(ctx)
    port, tls_port = two_ports()
    conf = os.path.join(ctx.tmpdir, "tls-protected.conf")
    with open(conf, "w") as f:
        f.write(
            "bind 0.0.0.0\n"
            f"port {port}\n"
            f"tls-port {tls_port}\n"
            f"tls-cert-file {files['server.pem']}\n"
            f"tls-key-file {files['server.key']}\n"
            f"tls-ca-cert-file {files['root.pem']}\n"
            "tls-auth-clients no\n"
            "save \"\"\n"
            "appendonly no\n"
            f"dir {ctx.tmpdir}\n"
        )
    p = subprocess.Popen([PULSE_BIN, conf], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    try:
        wait_until(lambda: tls_ping(ctx, tls_port), timeout=5.0)
        ctx.check("local", True)
        admin = TLSConn(tls_port, tls_context(ctx))
        address = own_address()
        if address is not None:
            far = TLSConn(tls_port, tls_context(ctx), host=address)
            raw, _ = far.read_reply_raw()
            ctx.check("denied", raw.startswith(b"-DENIED Redis is running in protected mode"), raw[:120])
            far.close()
        expect_raw(admin, ("CONFIG", "SET", "protected-mode", "no"), b"+OK\r\n")
        if address is not None:
            far = TLSConn(tls_port, tls_context(ctx), host=address)
            expect_raw(far, ("PING",), b"+PONG\r\n")
            far.close()
        else:
            assert tls_ping(ctx, tls_port)
        ctx.check("allowed", True)
        admin.close()
    finally:
        p.terminate()
        try:
            p.wait(timeout=3)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()


@test("tls_without_openssl", checks=("needed", "plain", "blocked"), pulse_only=True, timeout=40)
def tls_without_openssl(ctx):
    files = tls_files(ctx)
    out = subprocess.run(["readelf", "-d", PULSE_BIN], capture_output=True)
    dyn = out.stdout.decode(errors="replace")
    ctx.check("needed", "libssl" not in dyn and "libcrypto" not in dyn, dyn[:300])

    src = os.path.join(ctx.tmpdir, "blockdl.c")
    so = os.path.join(ctx.tmpdir, "blockdl.so")
    with open(src, "w") as f:
        f.write(
            "#include <dlfcn.h>\n#include <stdio.h>\n#include <string.h>\n"
            "void *dlopen(const char *filename, int flags) {\n"
            "  static void *(*real)(const char *, int) = 0;\n"
            "  if (!real) real = dlsym(RTLD_NEXT, \"dlopen\");\n"
            "  if (filename && (strstr(filename, \"libssl\") || strstr(filename, \"libcrypto\"))) {\n"
            "    fprintf(stderr, \"BLOCKED_DLOPEN %s\\n\", filename);\n"
            "    return 0;\n"
            "  }\n"
            "  return real(filename, flags);\n"
            "}\n"
        )
    cc = shutil.which("cc") or shutil.which("gcc")
    if not cc:
        raise AssertionError("a C compiler is needed to test running without libssl")
    r = subprocess.run([cc, "-shared", "-fPIC", "-o", so, src, "-ldl"], capture_output=True)
    if r.returncode != 0:
        raise AssertionError(f"cc failed: {r.stderr.decode(errors='replace')}")
    env = dict(os.environ)
    env["LD_PRELOAD"] = so

    port = free_port()
    p = subprocess.Popen([PULSE_BIN, "--host", "127.0.0.1", "--port", str(port), "--save", "", "--dir", ctx.tmpdir],
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env)
    try:
        wait_until(lambda: ping_ok("127.0.0.1", port), timeout=5.0)
    finally:
        p.terminate()
        try:
            out_plain, _ = p.communicate(timeout=3)
        except subprocess.TimeoutExpired:
            p.kill()
            out_plain, _ = p.communicate()
    text = out_plain.decode(errors="replace")
    ctx.check("plain", ping_ok("127.0.0.1", port) is False and "BLOCKED_DLOPEN" not in text, text[-500:])

    port2, tls2 = two_ports()
    args = [PULSE_BIN, "--host", "127.0.0.1", "--port", str(port2), "--save", "", "--dir", ctx.tmpdir] + tls_server_args(ctx, tls2, auth="no")
    p = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env)
    try:
        out_blocked, _ = p.communicate(timeout=5)
    except subprocess.TimeoutExpired:
        p.kill()
        out_blocked, _ = p.communicate()
    text = out_blocked.decode(errors="replace")
    ctx.check("blocked", p.returncode != 0 and "libssl" in text and "BLOCKED_DLOPEN" in text, (p.returncode, text[-500:]))


def cluster_node_line(node_id, port, bus, flags, master, epoch, slots, shard, hostname=""):
    return f"{node_id} 127.0.0.1:{port}@{bus},{hostname},tls-port=0,shard-id={shard} {flags} {master} 0 0 {epoch} connected {slots}".rstrip()

def _cluster_bus_frame(kind, sender, port, bus_port, cepoch=0, epoch=0, slots=None,
                       flags=1, payload=b"", slaveof=b"\x00" * 40):
    slots = slots if slots is not None else b"\xff" * 2048
    head = bytearray()
    head += b"RCmb" + struct.pack(">IHHHH", 2256 + len(payload), 1, port, kind, 0)
    head += struct.pack(">QQQ", cepoch, epoch, 0)
    head += sender.encode()[:40].ljust(40, b"\x00")
    head += slots[:2048].ljust(2048, b"\x00")
    head += slaveof[:40].ljust(40, b"\x00")
    head += b"127.0.0.1".ljust(46, b"\x00")
    head += struct.pack(">H", 0) + b"\x00" * 32
    head += struct.pack(">HHHH", bus_port, flags, 0x0104, 0)
    return bytes(head) + payload


def _cluster_ports(n):
    ports = []
    while len(ports) < n:
        p = free_port()
        if p not in ports and p not in EXCLUDED_PORTS:
            ports.append(p)
    return ports


@test("cluster_stage1_routing", checks=("replies", "redirects", "ask", "readonly", "multi", "scripts", "stats", "persist"), pulse_only=True, timeout=40)
def cluster_stage1_routing(ctx):
    ids = ["a" * 40, "b" * 40, "c" * 40, "d" * 40]
    shards = ["1" * 40, "2" * 40, "3" * 40, "1" * 40]
    ports = _cluster_ports(8)
    cports = ports[:4]
    bports = ports[4:]
    ranges = ["0-5460", "5461-10922", "10923-16383"]
    roots = []
    srvs = []
    for i in range(4):
        d = os.path.join(ctx.tmpdir, f"cluster-{i}")
        os.makedirs(d, exist_ok=True)
        roots.append(d)
        lines = []
        for j in range(3):
            flags = "myself,master" if i == j else "master"
            lines.append(cluster_node_line(ids[j], cports[j], bports[j], flags, "-", j + 1, ranges[j], shards[j]))
        if i == 3:
            lines.append(cluster_node_line(ids[3], cports[3], bports[3], "myself,slave", ids[0], 1, "", shards[0]))
        else:
            lines.append(cluster_node_line(ids[3], cports[3], bports[3], "slave", ids[0], 1, "", shards[0]))
        lines.append("vars currentEpoch 3 lastVoteEpoch 0")
        with open(os.path.join(d, "nodes.conf"), "w") as f:
            f.write("\n".join(lines) + "\n")
        args = [
            "--cluster-enabled", "yes", "--cluster-config-file", "nodes.conf",
            "--cluster-announce-ip", "127.0.0.1", "--cluster-port", str(bports[i]),
            "--cluster-node-timeout", "3000", "--cluster-bus-port-protected-mode", "no",
        ]
        if i == 0:
            args += ["--cluster-slot-stats-enabled", "yes"]
        srv = ServerProc("pulse", cports[i], d, extra_args=args)
        ctx.servers.append(srv)
        srv.start()
        srvs.append(srv)
    a, b, c, d = (ctx.conn(s) for s in srvs)
    raw, _ = a.command("CLUSTER", "INFO")
    ctx.check("replies",
              b"cluster_state:ok\r\n" in raw and b"cluster_slots_assigned:16384\r\n" in raw
              and b"cluster_known_nodes:4\r\n" in raw and b"cluster_size:3\r\n" in raw, raw[:200])
    raw, _ = a.command("INFO", "server")
    assert b"redis_mode:cluster\r\n" in raw, raw[:200]
    raw, _ = a.command("INFO", "cluster")
    assert b"cluster_enabled:1\r\n" in raw, raw[-200:]
    raw, _ = a.command("CLUSTER", "NODES")
    ctx.check("replies", ids[0].encode() in raw and b"myself,master" in raw and b"0-5460" in raw, raw[:300])
    # Redirects, cross-slot and command limits.
    raw, _ = a.command("GET", "foo")
    ctx.check("redirects", raw == f"-MOVED 12182 127.0.0.1:{cports[2]}\r\n".encode(), raw)
    raw, _ = a.command("MGET", "foo", "bar")
    assert raw == b"-CROSSSLOT Keys in request don't hash to the same slot\r\n", raw
    raw, _ = a.command("SET", "bar", "v1")
    assert raw == b"+OK\r\n", raw
    raw, _ = a.command("SELECT", "1")
    assert raw == b"-ERR SELECT is not allowed in cluster mode\r\n", raw
    raw, _ = a.command("SWAPDB", "0", "1")
    assert raw == b"-ERR SWAPDB is not allowed in cluster mode\r\n", raw
    raw, _ = a.command("MOVE", "bar", "1")
    assert raw == b"-ERR MOVE is not allowed in cluster mode\r\n", raw
    raw, _ = a.command("MOVE", "foo", "1")
    assert raw.startswith(b"-MOVED 12182 "), raw
    raw, _ = b.command("SET", "bar", "v1")
    assert raw == f"-MOVED 5061 127.0.0.1:{cports[0]}\r\n".encode(), raw
    # MULTI/EXEC queue checks and cross-slot at EXEC.
    a.command("MULTI")
    assert a.command("SET", "bar", "1")[0] == b"+QUEUED\r\n"
    assert a.command("SET", "baz", "2")[0] == b"+QUEUED\r\n"
    raw, _ = a.command("EXEC")
    assert raw == b"-CROSSSLOT Keys in request don't hash to the same slot\r\n", raw
    a.command("MULTI")
    assert a.command("GET", "bar")[0] == b"+QUEUED\r\n"
    raw, _ = a.command("GET", "foo")
    assert raw.startswith(b"-MOVED 12182 "), raw
    raw, _ = a.command("EXEC")
    assert raw.startswith(b"-EXECABORT Transaction discarded because of previous errors."), raw
    ctx.check("multi", True)
    # Scripts: local keys work, non-local keys and cross-slot calls are refused.
    raw, _ = a.command("EVAL", "return redis.call('set','bar','9')", "0")
    assert raw == b"+OK\r\n", raw
    raw, _ = a.command("EVAL", "return redis.call('set','foo','9')", "0")
    assert raw.startswith(b"-ERR Script attempted to access a non local key in a cluster node script: "), raw
    raw, _ = a.command("EVAL", "return redis.call('mget','bar','baz')", "0")
    assert raw.startswith(b"-ERR Command 'mget' in script attempted to access keys that don't hash to the same slot script: "), raw
    raw, _ = a.command("EVAL", "return 1", "0")
    assert raw == b":1\r\n", raw
    raw, _ = a.command("EVAL", "return redis.call('mget','foo','bar')", "2", "foo", "bar")
    assert raw == b"-CROSSSLOT Keys in request don't hash to the same slot\r\n", raw
    lib = "#!lua name=libnc\nredis.register_function{function_name='nc',callback=function() return 1 end,flags={'no-cluster'}}"
    assert a.command("FUNCTION", "LOAD", lib)[0].startswith(b"$5\r\nlibnc")
    raw, _ = a.command("FCALL", "nc", "0")
    assert raw == b"-ERR Can not run script on cluster, 'no-cluster' flag is set.\r\n", raw
    ctx.check("scripts", True)
    # Sharded pub/sub is slot-addressed.
    raw, _ = a.command("SPUBLISH", "foo", "x")
    assert raw.startswith(b"-MOVED 12182 "), raw
    raw, _ = a.command("SSUBSCRIBE", "foo")
    assert raw.startswith(b"-MOVED 12182 "), raw
    # ASK migration: MIGRATING on the owner, IMPORTING on the destination.
    a.command("SET", "bar", "v1")
    assert a.command("CLUSTER", "SETSLOT", "5061", "MIGRATING", ids[2])[0] == b"+OK\r\n"
    assert c.command("CLUSTER", "SETSLOT", "5061", "IMPORTING", ids[0])[0] == b"+OK\r\n"
    raw, _ = a.command("GET", "bar")
    assert raw == b"$2\r\nv1\r\n", raw
    raw, _ = a.command("GET", "{bar}missing")
    assert raw == f"-ASK 5061 127.0.0.1:{cports[2]}\r\n".encode(), raw
    raw, _ = a.command("MGET", "bar", "{bar}m2")
    assert raw == b"-TRYAGAIN Multiple keys request during rehashing of slot\r\n", raw
    raw, _ = c.command("GET", "bar")
    assert raw.startswith(b"-MOVED 5061 "), raw
    assert c.command("ASKING")[0] == b"+OK\r\n"
    raw, _ = c.command("GET", "bar")
    assert raw == b"$-1\r\n", raw
    raw, _ = c.command("GET", "bar")
    assert raw.startswith(b"-MOVED 5061 "), raw
    ctx.check("ask", True)
    # ASKING is consumed by the next command, even one without keys.
    c.command("ASKING")
    c.command("PING")
    raw, _ = c.command("GET", "bar")
    assert raw.startswith(b"-MOVED 5061 "), raw
    a.command("CLUSTER", "SETSLOT", "5061", "STABLE")
    c.command("CLUSTER", "SETSLOT", "5061", "STABLE")
    # A replica only serves reads of its master's slots after READONLY.
    raw, _ = d.command("GET", "bar")
    assert raw == f"-MOVED 5061 127.0.0.1:{cports[0]}\r\n".encode(), raw
    assert d.command("READONLY")[0] == b"+OK\r\n"
    _cluster2_wait(lambda: d.command("GET", "bar")[0] == reply_bulk(b"v1"), 5, "replica read after READONLY")
    raw, _ = d.command("GET", "bar")
    assert raw == reply_bulk(b"v1"), raw
    raw, _ = d.command("SET", "bar", "x")
    assert raw == f"-MOVED 5061 127.0.0.1:{cports[0]}\r\n".encode(), raw
    assert d.command("READWRITE")[0] == b"+OK\r\n"
    raw, _ = d.command("GET", "bar")
    assert raw.startswith(b"-MOVED 5061 "), raw
    ctx.check("readonly", True)
    # Slot statistics and per-slot key lists.
    raw, _ = a.command("CLUSTER", "COUNTKEYSINSLOT", "5061")
    assert raw == b":1\r\n", raw
    raw, _ = a.command("CLUSTER", "GETKEYSINSLOT", "5061", "10")
    assert b"bar" in raw, raw
    raw, _ = a.command("CLUSTER", "SLOT-STATS", "SLOTSRANGE", "5061", "5061")
    assert b"key-count" in raw and b"memory-bytes" in raw and b"cpu-usec" in raw and b"network-bytes-in" in raw, raw
    stats = bytes(raw)
    metrics = {}
    parts = stats.split(b"\r\n")
    for i in range(len(parts) - 1):
        if parts[i] in (b"key-count", b"memory-bytes", b"cpu-usec", b"network-bytes-in", b"network-bytes-out"):
            metrics[parts[i]] = int(parts[i + 1][1:])
    ctx.check("stats",
              metrics.get(b"key-count") == 1 and metrics.get(b"memory-bytes", 0) > 0
              and metrics.get(b"cpu-usec", 1) >= 0 and metrics.get(b"network-bytes-in", 0) > 0,
              metrics)
    # nodes.conf is saved before the reply and survives a crash.
    myid, _ = a.command("CLUSTER", "MYID")
    myid = myid.split(b"\r\n")[1]
    raw, _ = a.command("CLUSTER", "DELSLOTS", "0")
    assert raw == b"+OK\r\n", raw
    with open(os.path.join(roots[0], "nodes.conf")) as f:
        conf = f.read()
    assert myid.decode() in conf and " 1-5460" in conf, conf
    old = srvs[0]
    old.kill_now()
    srv2 = ServerProc("pulse", cports[0], roots[0], extra_args=args_of(srvs[0]))
    ctx.servers.append(srv2)
    srv2.start()
    a2 = ctx.conn(srv2)
    raw, _ = a2.command("CLUSTER", "MYID")
    assert raw.split(b"\r\n")[1] == myid, raw
    raw, _ = a2.command("CLUSTER", "NODES")
    assert b"1-5460" in raw and myid in raw, raw
    ctx.check("persist", True)


def args_of(srv):
    # Extra args after the fixed --save "" prefix that ServerProc builds.
    fixed = [PULSE_BIN, "--host", srv.host, "--port", str(srv.port), "--save", ""]
    return srv.extra_args



# ---------------------------------------------------------------------------
# Cluster bus and membership helpers

def _cluster2_text(raw):
    if raw[:1] in (b"$", b"="):
        body = raw.split(b"\r\n", 1)[1]
        if body.endswith(b"\r\n"):
            body = body[:-2]
        return body
    return raw


def _cluster2_myid(conn):
    raw, _ = conn.command("CLUSTER", "MYID")
    return _cluster2_text(raw).decode("ascii")


def _cluster2_view(conn):
    raw, _ = conn.command("CLUSTER", "NODES")
    text = _cluster2_text(raw).decode("utf-8", "replace")
    out = {}
    for line in text.splitlines():
        p = line.split()
        if len(p) >= 8:
            out[p[0]] = {
                "addr": p[1], "flags": p[2].split(","), "master": p[3],
                "link": p[7], "slots": " ".join(p[8:]),
            }
    return out


def _cluster2_info(conn):
    raw, _ = conn.command("CLUSTER", "INFO")
    text = _cluster2_text(raw).decode("utf-8", "replace")
    out = {}
    for line in text.splitlines():
        if ":" in line:
            k, v = line.split(":", 1)
            if v.isdigit():
                out[k] = int(v)
            else:
                out[k] = v
    return out


def _cluster2_wait(cond, timeout, what):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            v = cond()
            if v:
                return v
            last = v
        except Exception as e:
            last = repr(e)
        time.sleep(0.02)
    raise AssertionError(f"timed out waiting for {what}: {last!r}")


def _cluster2_wait_known(conns, ids, timeout=8):
    wanted = set(ids)
    def ok():
        for c in conns:
            v = _cluster2_view(c)
            if set(v) != wanted:
                return False
            for node in v.values():
                if node["link"] != "connected":
                    return False
        return True
    _cluster2_wait(ok, timeout, f"{len(ids)} connected nodes")


def _cluster2_wait_state(conns, state="ok", timeout=8):
    def ok():
        for c in conns:
            inf = _cluster2_info(c)
            if inf.get("cluster_state") != state:
                return False
            if state == "ok" and (inf.get("cluster_slots_ok") != 16384 or inf.get("cluster_slots_assigned") != 16384):
                return False
        return True
    _cluster2_wait(ok, timeout, f"cluster state {state}")


def _cluster2_node_args(cport, bport, timeout_ms=1000, extra=()):
    return [
        "--cluster-enabled", "yes", "--cluster-config-file", "nodes.conf",
        "--cluster-announce-ip", "127.0.0.1", "--cluster-port", str(bport),
        "--cluster-node-timeout", str(timeout_ms),
    ] + list(extra)


def _cluster2_bus_args(cport, bport, timeout_ms=1000):
    return _cluster2_node_args(cport, bport, timeout_ms, ["--cluster-bus-port-protected-mode", "no"])


def _cluster_start_group(ctx, n, name, timeout_ms=1000):
    ports = _cluster_ports(2 * n)
    cports, bports = ports[:n], ports[n:]
    srvs, conns, ids = [], [], []
    for i in range(n):
        d = os.path.join(ctx.tmpdir, f"{name}-{i}")
        os.makedirs(d, exist_ok=True)
        a = _cluster2_bus_args(cports[i], bports[i], timeout_ms)
        s = ServerProc("pulse", cports[i], d, extra_args=a)
        ctx.servers.append(s)
        s.start()
        srvs.append(s)
        c = ctx.conn(s, timeout=3.0)
        conns.append(c)
        ids.append(_cluster2_myid(c))
    return cports, bports, srvs, conns, ids


def _cluster_slot_in(view_node, slot):
    for part in view_node["slots"].split():
        if part.startswith("["):
            continue
        if "-" in part:
            a, b = map(int, part.split("-"))
            if a <= slot <= b:
                return True
        elif part.isdigit() and int(part) == slot:
            return True
    return False


class _BusPauseProxy:
    """TCP forwarder for the cluster bus that can drop whole frames while keeping sockets open."""
    def __init__(self, target_port):
        self.target = target_port
        self.paused = False
        self.stop = False
        self.lock = threading.Lock()
        self.socks = []
        self.ls = socket.socket()
        self.ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.ls.bind(("127.0.0.1", 0))
        self.ls.listen(32)
        self.ls.settimeout(0.2)
        self.port = self.ls.getsockname()[1]
        self.threads = [threading.Thread(target=self._accept, daemon=True)]
        self.threads[0].start()

    def _accept(self):
        while not self.stop:
            try:
                c, _ = self.ls.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                u = socket.create_connection(("127.0.0.1", self.target), timeout=1.0)
                u.settimeout(0.2)
                c.settimeout(0.2)
            except OSError:
                c.close()
                continue
            with self.lock:
                self.socks += [c, u]
            for a, b in ((c, u), (u, c)):
                t = threading.Thread(target=self._pipe, args=(a, b), daemon=True)
                self.threads.append(t)
                t.start()

    def _pipe(self, src, dst):
        buf = bytearray()
        try:
            while not self.stop:
                try:
                    data = src.recv(65536)
                except socket.timeout:
                    continue
                except OSError:
                    break
                if not data:
                    break
                buf.extend(data)
                while len(buf) >= 8 and buf[:4] == b"RCmb":
                    total = struct.unpack(">I", buf[4:8])[0]
                    if len(buf) < total:
                        break
                    frame = bytes(buf[:total])
                    del buf[:total]
                    if not self.paused:
                        dst.sendall(frame)
            # A non-RCmb frame boundary means a broken connection; drop it.
        except OSError:
            pass
        finally:
            for x in (src, dst):
                try:
                    x.close()
                except OSError:
                    pass

    def close(self):
        self.stop = True
        try:
            self.ls.close()
        except OSError:
            pass
        with self.lock:
            xs = list(self.socks)
        for x in xs:
            try:
                x.close()
            except OSError:
                pass
        for t in self.threads:
            if t is not threading.current_thread():
                t.join(timeout=0.3)


@test("cluster_bus_reconnect", checks=("links", "converge"), pulse_only=True, timeout=35, alone=True)
def cluster_bus_reconnect(ctx):
    cp0, cp1, br0, br1 = _cluster_ports(4)
    p0 = _BusPauseProxy(br0)
    p1 = _BusPauseProxy(br1)
    try:
        srvs = []
        for i, (cp, br, pr) in enumerate(((cp0, br0, p0), (cp1, br1, p1))):
            d = os.path.join(ctx.tmpdir, f"bus-reconnect-{i}")
            os.makedirs(d, exist_ok=True)
            args = [
                "--cluster-enabled", "yes", "--cluster-config-file", "nodes.conf",
                "--cluster-announce-ip", "127.0.0.1", "--cluster-announce-port", str(cp),
                "--cluster-port", str(br), "--cluster-announce-bus-port", str(pr.port),
                "--cluster-node-timeout", "1000", "--cluster-bus-port-protected-mode", "no",
            ]
            srv = ServerProc("pulse", cp, d, extra_args=args)
            ctx.servers.append(srv)
            srv.start()
            srvs.append(srv)
        c0 = ctx.conn(srvs[0], timeout=3.0)
        c1 = ctx.conn(srvs[1], timeout=3.0)
        try:
            id0 = _cluster2_myid(c0)
            id1 = _cluster2_myid(c1)
            assert c0.command("CLUSTER", "MEET", "127.0.0.1", str(cp1), str(p1.port))[0] == b"+OK\r\n"
            _cluster2_wait_known([c0, c1], [id0, id1], 8)
            assert c0.command("CLUSTER", "ADDSLOTSRANGE", "0", "8191")[0] == b"+OK\r\n"
            assert c1.command("CLUSTER", "ADDSLOTSRANGE", "8192", "16383")[0] == b"+OK\r\n"
            _cluster2_wait_state([c0, c1], "ok", 8)
            p0.paused = True
            p1.paused = True
            time.sleep(2.4)
            p0.paused = False
            p1.paused = False
            def both_ok():
                for c in (c0, c1):
                    inf = _cluster2_info(c)
                    if inf.get("cluster_state") != "ok" or inf.get("cluster_known_nodes") != 2:
                        return False
                    v = _cluster2_view(c)
                    for nid in (id0, id1):
                        if v[nid]["link"] != "connected" or "fail" in v[nid]["flags"] or "fail?" in v[nid]["flags"]:
                            return False
                return True
            ok = False
            deadline = time.monotonic() + 7.0
            while time.monotonic() < deadline:
                if both_ok():
                    ok = True
                    break
                time.sleep(0.1)
            ctx.check("converge", ok, (_cluster2_info(c0), _cluster2_view(c0)))
            kr = c0.command("CLUSTER", "KEYSLOT", "after:reconnect")[0]
            kslot = int(kr[1:-2])
            wc = c0 if kslot < 8192 else c1
            w = wc.command("SET", "after:reconnect", "yes")
            ctx.check("links", w[0] == b"+OK\r\n", w)
        finally:
            c0.close()
            c1.close()
    finally:
        p0.close()
        p1.close()


@test("cluster_slot_moves", checks=(
    "exec", "keys", "asking", "nokey", "sort", "replica", "restart", "local", "down",
), pulse_only=True, timeout=60, alone=True)
def cluster_slot_moves(ctx):
    """What a client and an operator see while slots move, checked against Redis 8.12.2."""
    import binascii
    cports, bports, srvs, conns, ids = _cluster_start_group(ctx, 2, "cmv")
    a, b = conns
    extra = []
    tags = {}
    for j in range(200000):
        tags.setdefault(binascii.crc_hqx(b"%d" % j, 0) & 16383, "{%d}" % j)
        if len(tags) == 16384:
            break
    def ok(c, *cmd):
        got = c.command(*cmd)[0]
        assert got == b"+OK\r\n", (cmd, got)
    def asking(*cmd):
        ok(b, "ASKING")
        return b.command(*cmd)[0]
    moved = lambda slot, i: f"-MOVED {slot} 127.0.0.1:{cports[i]}\r\n".encode()
    tryagain = b"-TRYAGAIN Multiple keys request during rehashing of slot\r\n"
    try:
        ok(a, "CLUSTER", "MEET", "127.0.0.1", str(cports[1]), str(bports[1]))
        _cluster2_wait_known(conns, ids)
        ok(a, "CLUSTER", "ADDSLOTSRANGE", "0", "8191")
        ok(b, "CLUSTER", "ADDSLOTSRANGE", "8192", "16383")
        _cluster2_wait_state(conns, "ok")

        # A transaction that was queued before its slot moved must not write here.
        tx = ctx.conn(srvs[0], timeout=3.0)
        extra.append(tx)
        ok(tx, "MULTI")
        tx.command("SET", tags[10] + "k", "1")
        ok(a, "CLUSTER", "SETSLOT", "10", "NODE", ids[1])
        got = tx.command("EXEC")[0], tx.command("EXEC")[0], a.command("DBSIZE")[0]
        ctx.check("exec", got == (moved(10, 1), b"-ERR EXEC without MULTI\r\n", b":0\r\n"), got)

        ok(a, "SET", tags[20] + "k", "1")
        got = a.command("CLUSTER", "SETSLOT", "20", "NODE", ids[1])[0]
        ctx.check("keys", got.startswith(b"-ERR Can't assign hashslot 20 to a different node") and
                  a.command("GET", tags[20] + "k")[0] == reply_bulk(b"1"), got)

        k = tags[30]
        ok(a, "SET", k + "old", "v")
        ok(b, "CLUSTER", "SETSLOT", "30", "IMPORTING", ids[0])
        ok(a, "CLUSTER", "SETSLOT", "30", "MIGRATING", ids[1])
        first = asking("MGET", k + "a", k + "b"), asking("MGET", k + "a", k + "a")
        ok(b, "ASKING")
        ok(b, "MULTI")
        queued = [b.command("SET", k + x, x)[0] for x in "aa"]
        done = b.command("EXEC")[0]
        after = asking("MGET", k + "a", k + "a"), b.command("GET", k + "a")[0]
        ctx.check("asking", first == (tryagain, b"*2\r\n$-1\r\n$-1\r\n") and queued == [b"+QUEUED\r\n"] * 2
                  and done == b"*2\r\n+OK\r\n+OK\r\n" and after == (b"*2\r\n$1\r\na\r\n$1\r\na\r\n", moved(30, 0)),
                  (first, queued, done, after))
        # A key that expired since it was listed is not an error.
        got = [a.command("MIGRATE", "127.0.0.1", str(cports[1]), k + x, "0", "2000")[0] for x in ("gone", "old")]
        ctx.check("nokey", got == [b"+NOKEY\r\n", b"+OK\r\n"], got)
        b.command("RPUSH", tags[9000] + "l", "x")
        got = b.command("SORT", tags[9000] + "l", "BY", "*" + tags[9000])[0]
        ctx.check("sort", got.startswith(b"-ERR BY option of SORT denied in Cluster mode"), got)

        # DELSLOTS and FLUSHSLOTS change the view of one node only.
        ok(a, "CLUSTER", "DELSLOTS", "40")
        time.sleep(0.8)
        there = _cluster2_info(b)
        ctx.check("local", there["cluster_slots_assigned"] == 16384 and there["cluster_state"] == "ok", there)
        ok(a, "CLUSTER", "ADDSLOTS", "40")
        _cluster2_wait_state(conns, "ok")

        # A replica knows the keys of each slot too, or a move after its promotion would leave them behind.
        rport, rbus = _cluster_ports(2)
        rdir = os.path.join(ctx.tmpdir, "cmv-replica")
        os.makedirs(rdir, exist_ok=True)
        rep = ServerProc("pulse", rport, rdir, extra_args=_cluster2_bus_args(rport, rbus, 1000))
        ctx.servers.append(rep)
        rep.start()
        r = ctx.conn(rep, timeout=3.0)
        extra.append(r)
        ok(a, "SET", tags[60] + "synced", "1")
        ok(r, "CLUSTER", "MEET", "127.0.0.1", str(cports[0]), str(bports[0]))
        _cluster2_wait(lambda: ids[0].encode() in r.command("CLUSTER", "NODES")[0]
                       and b"handshake" not in r.command("CLUSTER", "NODES")[0], 8, "replica knows its master")
        ok(r, "CLUSTER", "REPLICATE", ids[0])
        _cluster2_wait(lambda: b"master_link_status:up" in r.command("INFO", "replication")[0], 8, "replica in sync")
        ok(a, "SET", tags[60] + "streamed", "1")
        _cluster2_wait(lambda: r.command("CLUSTER", "COUNTKEYSINSLOT", "60")[0] == b":2\r\n", 5, "replica slot index")
        ctx.check("replica", r.command("CLUSTER", "GETKEYSINSLOT", "60", "9")[0].startswith(b"*2\r\n"))
        rep.stop()

        # Without its peer this node can't serve keys, and a client that waits for one hears it.
        bl = ctx.conn(srvs[0], timeout=8.0)
        extra.append(bl)
        bl.send(resp("BLPOP", tags[50] + "q", "0"))
        time.sleep(0.2)
        srvs[1].proc.kill()
        srvs[1].proc.wait()
        got = bl.read_reply_raw()[0]
        ctx.check("down", got == b"-CLUSTERDOWN The cluster is down\r\n", got)
        # The import goes on after a restart, with the keys that already came over.
        again = ServerProc("pulse", cports[1], srvs[1].tmpdir, extra_args=srvs[1].extra_args)
        ctx.servers.append(again)
        again.start()
        c = ctx.conn(again, timeout=3.0)
        extra.append(c)
        view = c.command("CLUSTER", "NODES")[0]
        ctx.check("restart", f"[30-<-{ids[0]}]".encode() in view, view)
    finally:
        for c in conns + extra:
            try:
                c.close()
            except OSError:
                pass


@test("cluster_stale_claim", checks=("kept",), pulse_only=True, timeout=25, alone=True)
def cluster_stale_claim(ctx):
    """A frame that the old master sent before it lost to its replica arrives late. It once made the two
    nodes replicas of each other."""
    cports, bports, srvs, conns, ids = _cluster_start_group(ctx, 2, "csc")
    try:
        assert conns[0].command("CLUSTER", "MEET", "127.0.0.1", str(cports[1]), str(bports[1]))[0] == b"+OK\r\n"
        _cluster2_wait_known(conns, ids)
        old = ids.index(min(ids))
        new = 1 - old
        assert conns[new].command("CLUSTER", "ADDSLOTSRANGE", "0", "16383")[0] == b"+OK\r\n"
        for _ in range(3):
            conns[new].command("CLUSTER", "BUMPEPOCH")
        _cluster2_wait_state(conns, "ok")
        assert conns[old].command("CLUSTER", "REPLICATE", ids[new])[0] == b"+OK\r\n"
        _cluster2_wait(lambda: "slave" in _cluster2_view(conns[new])[ids[old]]["flags"], 5, "replica")
        time.sleep(0.5)
        with socket.create_connection(("127.0.0.1", bports[new]), timeout=2) as s:
            s.sendall(_cluster_bus_frame(0, ids[old], cports[old], bports[old], cepoch=1, epoch=1))
            time.sleep(0.3)
        view = _cluster2_view(conns[new])[ids[new]]
        got = conns[new].command("SET", "a", "b")[0]
        ctx.check("kept", "master" in view["flags"] and got == b"+OK\r\n", (view, got))
    finally:
        for c in conns:
            try:
                c.close()
            except OSError:
                pass


# nodes.conf files that Redis 8.12.2 wrote, one per state of a node. <A> and so on stand for ids, <host> for 60 times h.
REDIS_NODES_CONF = {
    "healthy": """<A> 127.0.0.1:20604@30604,,tls-port=0,nodename=é`/x,shard-id=<B> slave,nofailover <C> 0 1798642529153 1 connected
<D> 127.0.0.1:20602@30602,,tls-port=0,shard-id=<E> master - 0 1798642529153 3 connected 8192-12287
<F> 127.0.0.1:20601@31999,<host>,tls-port=0,shard-id=<G> master - 0 1798642529153 2 connected 4096-8191
<C> 127.0.0.1:20600@30600,node-a.example.com,tls-port=0,nodename=first_node,shard-id=<B> myself,master - 0 0 1 connected 0-4095
<H> 127.0.0.1:1@30603,,tls-port=65535,shard-id=<I> master - 0 1798642529254 4 connected 12288-16383
vars currentEpoch 4 lastVoteEpoch 0
""",
    "moving": """<A> 127.0.0.1:20604@30604,,tls-port=0,nodename=é`/x,shard-id=<B> slave,nofailover <C> 0 1798642529153 1 connected
<D> 127.0.0.1:20602@30602,,tls-port=0,shard-id=<E> master - 0 1798642529153 3 connected 8192-12287
<F> 127.0.0.1:20601@31999,<host>,tls-port=0,shard-id=<G> master - 0 1798642529153 2 connected 4096-8191
<C> 127.0.0.1:20600@30600,node-a.example.com,tls-port=0,nodename=first_node,shard-id=<B> myself,master - 0 0 1 connected 0-8 10 12-4095 [5->-<F>] [7->-<D>] [5000-<-<F>]
<H> 127.0.0.1:1@30603,,tls-port=65535,shard-id=<I> master - 0 1798642529254 4 connected 12288-16383
vars currentEpoch 4 lastVoteEpoch 0
""",
    "suspect": """<A> 127.0.0.1:20604@30604,,tls-port=0,nodename=é`/x,shard-id=<B> slave,nofailover <C> 0 1798642531770 1 connected
<D> 127.0.0.1:20602@30602,,tls-port=0,shard-id=<E> master,fail? - 1798642529656 1798642529153 3 connected 8192-12287
<F> 127.0.0.1:20601@31999,<host>,tls-port=0,shard-id=<G> master - 0 1798642531770 2 connected 4096-8191
<C> 127.0.0.1:20600@30600,node-a.example.com,tls-port=0,nodename=first_node,shard-id=<B> myself,master - 0 0 1 connected 0-8 10 12-4095 [5->-<F>] [7->-<D>] [5000-<-<F>]
<H> 127.0.0.1:1@30603,,tls-port=65535,shard-id=<I> master,fail? - 1798642529757 1798642529254 4 connected 12288-16383
vars currentEpoch 4 lastVoteEpoch 0
""",
    "suspect-replica": """<D> 127.0.0.1:20602@30602,,tls-port=0,shard-id=<E> master,fail? - 1798642529577 1798642529073 3 connected 8192-12287
<H> 127.0.0.1:1@30603,,tls-port=65535,shard-id=<I> master,fail? - 1798642529879 1798642529376 4 connected 12288-16383
<A> 127.0.0.1:20604@30604,,tls-port=0,nodename=é`/x,shard-id=<B> myself,slave,nofailover <C> 0 0 1 connected
<C> 127.0.0.1:20600@30600,node-a.example.com,tls-port=0,nodename=first_node,shard-id=<B> master - 0 1798642531692 1 connected 0-4095
<F> 127.0.0.1:20601@31999,<host>,tls-port=0,shard-id=<G> master - 0 1798642531893 2 connected 4096-8191
vars currentEpoch 4 lastVoteEpoch 0
""",
    "failed": """<A> 127.0.0.1:20604@30604,,tls-port=0,nodename=é`/x,shard-id=<B> slave,nofailover <C> 0 1798642533792 1 connected
<D> 127.0.0.1:20602@30602,,tls-port=0,shard-id=<E> master,fail - 1798642529656 1798642529153 3 connected 8192-12287
<F> 127.0.0.1:20601@31999,<host>,tls-port=0,shard-id=<G> master - 0 1798642533792 2 connected 4096-8191
<C> 127.0.0.1:20600@30600,node-a.example.com,tls-port=0,nodename=first_node,shard-id=<B> myself,master - 0 0 1 connected 0-8 10 12-4095 [5->-<F>] [7->-<D>] [5000-<-<F>]
<H> 127.0.0.1:1@30603,,tls-port=65535,shard-id=<I> master - 0 1798642533792 4 connected 12288-16383
vars currentEpoch 4 lastVoteEpoch 0
""",
    "noaddr": """<A> 127.0.0.1:20604@30604,,tls-port=0,nodename=é`/x,shard-id=<B> slave,nofailover <C> 0 1798642536813 1 connected
<D> :0@0,,tls-port=0,shard-id=<E> master,fail,noaddr - 1798642529656 1798642529153 3 disconnected 8192-12287
<F> 127.0.0.1:20601@31999,<host>,tls-port=0,shard-id=<G> master - 0 1798642536813 2 connected 4096-8191
<C> 127.0.0.1:20600@30600,node-a.example.com,tls-port=0,nodename=first_node,shard-id=<B> myself,master - 0 0 1 connected 0-8 10 12-4095 [5->-<F>] [7->-<D>] [5000-<-<F>]
<H> 127.0.0.1:1@30603,,tls-port=65535,shard-id=<I> master - 0 1798642536813 4 connected 12288-16383
vars currentEpoch 4 lastVoteEpoch 0
""",
    "forgotten": """<D> :0@0,,tls-port=0,shard-id=<E> master,fail,noaddr - 1798642529656 1798642529153 3 disconnected 8192-12287
<F> 127.0.0.1:20601@31999,<host>,tls-port=0,shard-id=<G> master - 0 1798642536813 2 connected 4096-8191
<C> 127.0.0.1:20600@30600,node-a.example.com,tls-port=0,nodename=first_node,shard-id=<B> myself,master - 0 0 1 connected 0-8 10 12-4095 [5->-<F>] [7->-<D>] [5000-<-<F>]
<H> 127.0.0.1:1@30603,,tls-port=65535,shard-id=<I> master - 0 1798642536813 4 connected 12288-16383
vars currentEpoch 4 lastVoteEpoch 0
""",
    "forgot-owner": """<D> :0@0,,tls-port=0,shard-id=<E> master,fail,noaddr - 1798642529656 1798642529153 3 disconnected 8192-12287
<C> 127.0.0.1:20600@30600,node-a.example.com,tls-port=0,nodename=first_node,shard-id=<B> myself,master - 0 0 1 connected 0-8 10 12-4095 [7->-<D>]
<H> 127.0.0.1:1@30603,,tls-port=65535,shard-id=<I> master - 0 1798642536813 4 connected 12288-16383
vars currentEpoch 4 lastVoteEpoch 0
""",
}


def _cluster_restart(ctx, srv, conns):
    """Starts a node again that was killed, on the same files and ports."""
    again = ServerProc("pulse", srv.port, srv.tmpdir, extra_args=srv.extra_args)
    ctx.servers.append(again)
    again.start()
    c = ctx.conn(again, timeout=3.0)
    conns.append(c)
    return again, c


def _bus_send(port, data):
    with socket.create_connection(("127.0.0.1", port), timeout=2) as s:
        s.sendall(data)
        time.sleep(0.15)


@test("cluster_nodes_conf_states", checks=("redis-files", "suspect", "names", "refused-names"), pulse_only=True, timeout=45, alone=True)
def cluster_nodes_conf_states(ctx):
    """A node starts again whatever state nodes.conf was written in."""
    fields = lambda text: sorted(" ".join(w for i, w in enumerate(l.split(" ")) if i not in (1, 4, 5, 7))
                                 for l in text.strip().split("\n") if "myself" not in l)
    mine = lambda text: [l.split(" ")[2:4] + l.split(" ")[6:7] + l.split(" ")[8:] for l in text.split("\n") if "myself" in l]
    wrong = []
    for name, text in REDIS_NODES_CONF.items():
        for i, letter in enumerate("ABCDEFGHIJKLMNOP"):
            text = text.replace(f"<{letter}>", f"{i:x}" * 40)
        text = text.replace("<host>", "h" * 60)
        d = os.path.join(ctx.tmpdir, "conf-" + name)
        os.makedirs(d, exist_ok=True)
        path = os.path.join(d, "nodes.conf")
        with open(path, "w") as f:
            f.write(text)
        cp, bp = _cluster_ports(2)
        srv = ServerProc("pulse", cp, d, extra_args=_cluster2_bus_args(cp, bp, 60000)
                         + (["--cluster-replica-no-failover", "yes"] if "replica" in name else []))
        ctx.servers.append(srv)
        try:
            srv.start()
        except RuntimeError as e:
            wrong.append((name, str(e)[-200:]))
            continue
        with open(path) as f:
            back = f.read()
        if fields(back) != fields(text) or mine(back) != mine(text):
            wrong.append((name, back))
        srv.kill_now()
    ctx.check("redis-files", not wrong, wrong)

    cports, bports, srvs, conns, ids = _cluster_start_group(ctx, 3, "cnc")
    try:
        for j in (1, 2):
            assert conns[0].command("CLUSTER", "MEET", "127.0.0.1", str(cports[j]), str(bports[j]))[0] == b"+OK\r\n"
        _cluster2_wait_known(conns, ids)
        for j, r in enumerate((("0", "5000"), ("5001", "10000"), ("10001", "16383"))):
            assert conns[j].command("CLUSTER", "ADDSLOTSRANGE", *r)[0] == b"+OK\r\n"
        _cluster2_wait_state(conns, "ok")
        # The longest host name, whole at the other nodes, and nothing that nodes.conf can't hold.
        host, name = "h" * 255, "n" * 200
        assert conns[1].command("CONFIG", "SET", "cluster-announce-hostname", host)[0] == b"+OK\r\n"
        assert conns[1].command("CONFIG", "SET", "cluster-announce-human-nodename", name)[0] == b"+OK\r\n"
        conf = os.path.join(srvs[0].tmpdir, "nodes.conf")
        def told():
            with open(conf) as f:
                return f",{host},tls-port=0,nodename={name}," in f.read()
        _cluster2_wait(told, 5, "names at the other node")
        ctx.check("names", True)
        got = [conns[0].command("CONFIG", "SET", "cluster-announce-" + k, v)[0]
               for k in ("ip", "hostname", "human-nodename") for v in ("a b", "a\nb", "a,b", "a=b", "x" * 1025)]
        ctx.check("refused-names", all(g.startswith(b"-ERR CONFIG SET failed") for g in got), got)

        for how in (signal.SIGTERM, signal.SIGKILL):
            for j in (1, 2):
                srvs[j].proc.kill()
                srvs[j].proc.wait()
            _cluster2_wait(lambda: conns[-1 if how == signal.SIGKILL else 0].command("CLUSTER", "NODES")[0].count(b"fail?") == 2,
                           5, "both suspected")
            srvs[0].signal_and_wait(how, 5)
            with open(conf) as f:
                assert f.read().count("fail?") == 2
            srvs[0], c = _cluster_restart(ctx, srvs[0], conns)
            alive = c.command("PING")[0]
        ctx.check("suspect", alive == b"+PONG\r\n", alive)
    finally:
        for c in conns:
            c.close()


@test("cluster_empty_masters", checks=("no-fail", "no-election", "minority", "elected"), pulse_only=True, timeout=60, alone=True)
def cluster_empty_masters(ctx):
    """Only masters with slots vote, report failures and count for the majority."""
    cports, bports, srvs, conns, ids = _cluster_start_group(ctx, 6, "cem")
    a, b, c, d, e, r = range(6)
    try:
        for conn in conns:
            assert conn.command("CONFIG", "SET", "cluster-require-full-coverage", "no")[0] == b"+OK\r\n"
        for j in range(1, 6):
            assert conns[0].command("CLUSTER", "MEET", "127.0.0.1", str(cports[j]), str(bports[j]))[0] == b"+OK\r\n"
        _cluster2_wait_known(conns, ids)
        for j, rng in enumerate((("0", "5000"), ("5001", "10000"), ("10001", "16383"))):
            assert conns[j].command("CLUSTER", "ADDSLOTSRANGE", *rng)[0] == b"+OK\r\n"
        _cluster2_wait_state(conns, "ok")
        assert conns[r].command("CLUSTER", "REPLICATE", ids[a])[0] == b"+OK\r\n"
        _cluster2_wait(lambda: b"master_link_status:up" in conns[r].command("INFO", "replication")[0]
                       and all("slave" in _cluster2_view(x)[ids[r]]["flags"] for x in conns), 8, "replica in sync")
        time.sleep(0.6)
        for j in (a, b):
            srvs[j].proc.kill()
            srvs[j].proc.wait()
        # One voter of three is left, next to two empty masters.
        time.sleep(5)
        views = [_cluster2_view(conns[j])[ids[a]]["flags"] for j in (c, d, e, r)]
        ctx.check("no-fail", all("fail?" in f for f in views), views)
        role = _cluster2_view(conns[r])[ids[r]]["flags"]
        ctx.check("no-election", "slave" in role, role)
        assert conns[r].command("READONLY")[0] == b"+OK\r\n"
        # bar is in slot 5061, foo in 12182, b in 3300.
        down = b"-CLUSTERDOWN The cluster is down\r\n"
        got = conns[c].command("SET", "foo", "1")[0], conns[r].command("GET", "b")[0], conns[d].command("GET", "foo")[0]
        states = [_cluster2_info(conns[j])["cluster_state"] for j in (c, d, e, r)]
        ctx.check("minority", got == (down,) * 3 and states == ["fail"] * 4, (got, states))
        # With a second voter there is a majority.
        _cluster_restart(ctx, srvs[b], conns)
        _cluster2_wait(lambda: "master" in _cluster2_view(conns[r])[ids[r]]["flags"], 15, "replica elected")
        _cluster2_wait(lambda: conns[r].command("SET", "b", "1")[0] == b"+OK\r\n", 5, "write at the new master")
        ctx.check("elected", True)
    finally:
        for x in conns:
            x.close()


@test("cluster_claims_keep_keys", checks=("part", "restart", "again", "update", "stranger"), pulse_only=True, timeout=60, alone=True)
def cluster_claims_keep_keys(ctx):
    """Whoever claims our slots on the bus, our keys stay, and they are there when the slot comes back."""
    cports, bports, srvs, conns, ids = _cluster_start_group(ctx, 2, "ckk")
    try:
        for x in conns:
            assert x.command("CONFIG", "SET", "cluster-require-full-coverage", "no")[0] == b"+OK\r\n"
        srvs[0].extra_args += ["--cluster-require-full-coverage", "no", "--appendonly", "yes"]
        assert conns[0].command("CONFIG", "SET", "appendonly", "yes")[0] == b"+OK\r\n"
        assert conns[0].command("CLUSTER", "MEET", "127.0.0.1", str(cports[1]), str(bports[1]))[0] == b"+OK\r\n"
        _cluster2_wait_known(conns, ids)
        assert conns[0].command("CLUSTER", "ADDSLOTSRANGE", "0", "8191")[0] == b"+OK\r\n"
        assert conns[1].command("CLUSTER", "ADDSLOTSRANGE", "8192", "16383")[0] == b"+OK\r\n"
        _cluster2_wait_state(conns, "ok")
        a = conns[0]
        # b is in slot 3300, bar in slot 5061.
        assert a.command("MSET", "{b}1", "one", "{b}2", "two")[0] == b"+OK\r\n"
        assert a.command("SET", "bar", "x")[0] == b"+OK\r\n"
        bits = bytearray(2048)
        for s in list(range(3000, 4000)) + list(range(8192, 16384)):
            bits[s // 8] |= 1 << (s % 8)
        moved = f"-MOVED 3300 127.0.0.1:{cports[1]}\r\n".encode()
        def claimed(conn, epoch):
            _bus_send(bports[0], _cluster_bus_frame(0, ids[1], cports[1], bports[1], cepoch=epoch, epoch=epoch, slots=bytes(bits)))
            return conn.command("GET", "{b}1")[0], conn.command("CLUSTER", "COUNTKEYSINSLOT", "3300")[0], conn.command("DBSIZE")[0]
        kept = (moved, b":2\r\n", b":3\r\n")
        got = claimed(a, 50)
        ctx.check("part", got == kept, got)
        srvs[0].signal_and_wait(signal.SIGKILL, 5)
        srvs[0], a = _cluster_restart(ctx, srvs[0], conns)
        def back():
            assert a.command("CLUSTER", "SETSLOT", "3300", "NODE", ids[0])[0] == b"+OK\r\n"
            a.command("CLUSTER", "BUMPEPOCH")
            _cluster2_wait(lambda: _cluster2_info(a)["cluster_state"] == "ok", 5, "majority")
            return a.command("MGET", "{b}1", "{b}2")[0]
        got = a.command("GET", "{b}1")[0], a.command("DBSIZE")[0], back()
        both = b"*2\r\n$3\r\none\r\n$3\r\ntwo\r\n"
        ctx.check("restart", got[1:] == (b":3\r\n", both) and got[0][:6] in (b"-MOVED", b"-CLUST"), got)
        got = claimed(a, 90), back()
        ctx.check("again", got == (kept, both), got)
        # An UPDATE about another node takes the last slot: we follow that node, as Redis does.
        payload = struct.pack(">Q", 200) + ids[1].encode() + b"\xff" * 2048
        own = bytearray(2048)
        for s in range(8192, 16384):
            own[s // 8] |= 1 << (s % 8)
        _bus_send(bports[0], _cluster_bus_frame(7, ids[1], cports[1], bports[1], cepoch=1, epoch=1, slots=bytes(own), payload=payload))
        got = _cluster2_view(a)[ids[0]]
        ctx.check("update", "slave" in got["flags"] and got["master"] == ids[1], got)
    finally:
        for x in conns:
            x.close()

    # A stranger introduces itself, answers our call and claims everything.
    cports, bports, srvs, conns, ids = _cluster_start_group(ctx, 1, "cks", timeout_ms=2000)
    thief, seen = "e" * 40, []
    with socket.socket() as ls:
        ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        ls.bind(("127.0.0.1", 0))
        ls.listen(8)
        ls.settimeout(5)
        port = ls.getsockname()[1]
        def answer():
            try:
                while True:
                    s, _ = ls.accept()
                    s.settimeout(3)
                    while s.recv(65536):
                        s.sendall(_cluster_bus_frame(1, thief, port, port, cepoch=99, epoch=99))
                        seen.append(1)
            except OSError:
                pass
        t = threading.Thread(target=answer, daemon=True)
        t.start()
        try:
            c = conns[0]
            assert c.command("CLUSTER", "ADDSLOTSRANGE", "0", "16383")[0] == b"+OK\r\n"
            _cluster2_wait_state([c], "ok")
            for i in range(50):
                assert c.command("SET", f"k{i}", "v")[0] == b"+OK\r\n"
            _bus_send(bports[0], _cluster_bus_frame(2, thief, port, port, cepoch=99, epoch=99))
            _cluster2_wait(lambda: _cluster_slot_in(_cluster2_view(c).get(thief, {"slots": ""}), 3300), 6, "the stranger has the slots")
            time.sleep(1)
            got = c.command("DBSIZE")[0]
            ctx.check("stranger", bool(seen) and got == b":50\r\n", (len(seen), got))
        finally:
            conns[0].close()
            ls.shutdown(socket.SHUT_RDWR)
            srvs[0].kill_now()
            t.join(5)


@test("cluster_bus_text", checks=("kept", "restart"), pulse_only=True, timeout=30, alone=True)
def cluster_bus_text(ctx):
    """Text in a frame that nodes.conf can't hold: the frame is refused and the node starts again."""
    cports, bports, srvs, conns, ids = _cluster_start_group(ctx, 2, "cbt")
    try:
        assert conns[0].command("CLUSTER", "MEET", "127.0.0.1", str(cports[1]), str(bports[1]))[0] == b"+OK\r\n"
        _cluster2_wait_known(conns, ids)
        time.sleep(0.5)
        srvs[1].proc.kill()
        srvs[1].proc.wait()
        def frame(ip=b"127.0.0.1", exts=(), gossip=b""):
            f = bytearray(_cluster_bus_frame(0, ids[1], cports[1], bports[1], cepoch=1, epoch=1, slots=bytes(2048)))
            f[2168:2214] = ip.ljust(46, b"\0")
            f += gossip + b"".join(struct.pack(">IHH", 8 + len(x), k, 0) + x for k, x in exts)
            f[2214:2216] = struct.pack(">H", len(exts))
            f[14:16] = struct.pack(">H", len(gossip) // 104)
            f[4:8] = struct.pack(">I", len(f))
            return bytes(f)
        entry = lambda who, ip: who.encode() + bytes(8) + ip.ljust(46, b"\0") + struct.pack(">HHBBI", 77, 78, 4, 1, 0)
        # The same frame with good text is taken, so the bad ones are refused for their text.
        _bus_send(bports[0], frame(exts=[(0, b"good.example".ljust(16, b"\0"))]))
        text = conns[0].command("CLUSTER", "NODES")[0]
        assert b",good.example" in text, text
        bad = [frame(ip=b"127.0.0.1 x"), frame(ip=b"127.0.0.1\nx"), frame(ip=b"\xff\xfe1"),
               frame(exts=[(3, b"z" * 40)]), frame(exts=[(0, b"a b\nc".ljust(16, b"\0"))]), frame(exts=[(0, b"a,b,c".ljust(16, b"\0"))]),
               frame(exts=[(1, b"a\nb".ljust(8, b"\0"))]), frame(gossip=entry(ids[1], b"1 2\n3")), frame(gossip=entry("e" * 40, b"9 9\n9"))]
        for f in bad:
            _bus_send(bports[0], f)
        words = lambda raw: sorted(l.split()[1].split(b"@")[0] + b"," + l.split()[1].partition(b",")[2] for l in raw.split(b"\n") if b"@" in l)
        after = conns[0].command("CLUSTER", "NODES")[0]
        ctx.check("kept", words(after) == words(text), after)
        srvs[0].signal_and_wait(signal.SIGKILL, 5)
        srvs[0], c = _cluster_restart(ctx, srvs[0], conns)
        ctx.check("restart", b",good.example" in c.command("CLUSTER", "NODES")[0])
    finally:
        for x in conns:
            x.close()


@test("cluster_demote_last_slot", checks=("demoted",), pulse_only=True, timeout=25, alone=True)
def cluster_demote_last_slot(ctx):
    cports, bports, srvs, conns, ids = _cluster_start_group(ctx, 3, "cdl", timeout_ms=1000)
    try:
        for j in (1, 2):
            assert conns[0].command("CLUSTER", "MEET", "127.0.0.1", str(cports[j]), str(bports[j]))[0] == b"+OK\r\n"
        _cluster2_wait_known(conns, ids)
        # Node 0 owns only slot 0; node 1 owns 1-8192; node 2 owns 8193-16383.
        assert conns[0].command("CLUSTER", "ADDSLOTSRANGE", "0", "0")[0] == b"+OK\r\n"
        assert conns[1].command("CLUSTER", "ADDSLOTSRANGE", "1", "8192")[0] == b"+OK\r\n"
        assert conns[2].command("CLUSTER", "ADDSLOTSRANGE", "8193", "16383")[0] == b"+OK\r\n"
        _cluster2_wait_state(conns, "ok")
        assert conns[0].command("CLUSTER", "SETSLOT", "0", "NODE", ids[1])[0] == b"+OK\r\n"
        def demoted():
            v = _cluster2_view(conns[0])[ids[0]]
            return "slave" in v["flags"] and v["master"] == ids[1]
        _cluster2_wait(demoted, 5, "source demoted after last slot")
        ctx.check("demoted", True)
    finally:
        for c in conns:
            try:
                c.close()
            except OSError:
                pass


@test("cluster_bus_security", checks=(
    "auth", "unknown", "meet", "overflow", "nodesconf", "requirepass", "maxepoch",
), pulse_only=True, timeout=45, alone=True)
def cluster_bus_security(ctx):
    cp, bp = _cluster_ports(2)
    d = os.path.join(ctx.tmpdir, "bus-sec")
    os.makedirs(d, exist_ok=True)
    srv = ServerProc("pulse", cp, d, extra_args=_cluster2_bus_args(cp, bp, 1000))
    ctx.servers.append(srv)
    srv.start()
    c = ctx.conn(srv, timeout=3.0)
    try:
        assert c.command("CLUSTER", "ADDSLOTSRANGE", "0", "16383")[0] == b"+OK\r\n"
        _cluster2_wait_state([c], "ok")
        assert c.command("SET", "key:000000000001", "value")[0] == b"+OK\r\n"
        auth_bad, _ = c.command("AUTH", "internal connection", "A" * 40)
        sync_bad, _ = c.command("CLUSTER", "SYNCSLOTS", "FETCH", "0", "16383")
        mig_bad, _ = c.command("CLUSTER", "MIGRATION", "IMPORT", "100", "100")
        ctx.check("auth", auth_bad.startswith(b"-WRONGPASS")
                  and sync_bad.startswith(b"-ERR CLUSTER SYNCSLOTS")
                  and mig_bad.startswith(b"-ERR CLUSTER MIGRATION is not supported"),
                  (auth_bad, sync_bad, mig_bad))

        def send_bus(data):
            s = socket.create_connection(("127.0.0.1", bp), timeout=2)
            try:
                s.sendall(data)
                time.sleep(0.04)
            finally:
                s.close()

        maxe = (1 << 64) - 1
        send_bus(_cluster_bus_frame(0, "f" * 40, cp + 500, bp, cepoch=maxe, slots=b"\xff" * 2048))
        time.sleep(0.15)
        known = _cluster2_info(c)
        unknown_ok = (b"f" * 40 not in c.command("CLUSTER", "NODES")[0]
                      and known.get("cluster_known_nodes") == 1
                      and known.get("cluster_slots_assigned") == 16384
                      and c.command("GET", "key:000000000001")[0] == reply_bulk(b"value"))
        bump, _ = c.command("CLUSTER", "BUMPEPOCH")
        ctx.check("overflow", unknown_ok and bump.startswith(b"+BUMPED"),
                  (unknown_ok, bump, known))

        senders = []
        for k in range(11):
            sender = f"{k:02x}" + "b" * 38
            senders.append(sender)
            payload = b""
            if k == 3:
                payload = ("c" * 40).encode()
            elif k == 4 or k == 10:
                payload = struct.pack(">II", 2, 3) + b"ch" + b"msg"
            elif k == 7:
                payload = struct.pack(">Q", maxe) + sender.encode() + b"\xff" * 2048
            send_bus(_cluster_bus_frame(k, sender, cp + 500, bp, cepoch=maxe, epoch=maxe,
                                        slots=b"\xff" * 2048, payload=payload))
        time.sleep(0.25)
        nodes_raw, _ = c.command("CLUSTER", "NODES")
        info = _cluster2_info(c)
        unknown_ok = (b"f" * 40 not in nodes_raw and info.get("cluster_slots_assigned") == 16384
                      and c.command("GET", "key:000000000001")[0] == reply_bulk(b"value")
                      and info.get("cluster_current_epoch") == 1)
        for k in range(11):
            if k == 2:
                continue
            if senders[k].encode() in nodes_raw:
                unknown_ok = False
        ctx.check("unknown", unknown_ok, (info, nodes_raw[:400]))
        meet_ok = senders[2].encode() in nodes_raw and b"handshake" in nodes_raw
        # What it sends next changes nothing either, because it never answered at its own address.
        send_bus(b"".join(_cluster_bus_frame(k, senders[2], cp + 500, bp, cepoch=maxe, epoch=maxe) for k in (2, 0, 1)))
        time.sleep(0.1)
        info = _cluster2_info(c)
        meet_ok = (meet_ok and info.get("cluster_slots_assigned") == 16384 and info.get("cluster_current_epoch") == 1
                   and c.command("GET", "key:000000000001")[0] == reply_bulk(b"value"))
        ctx.check("meet", meet_ok, nodes_raw[:400])
    finally:
        c.close()
        srv.stop()

    # Broken nodes.conf files are refused at startup instead of being rewritten.
    cp2, bp2 = _cluster_ports(2)
    line = cluster_node_line("a" * 40, cp2, bp2, "myself,master", "-", 5, "0-16383", "a" * 40)
    valid = line + "\nvars currentEpoch 5 lastVoteEpoch 5\n"
    bads = [
        line + "\n",
        valid[:valid.index("lastVoteEpoch") + 5],
        valid.replace("a" * 40, "zzzz", 1),
        line + "\n" + line + "\nvars currentEpoch 5 lastVoteEpoch 5\n",
    ]
    refused = True
    details = []
    for i, text in enumerate(bads):
        bcp, bbp = _cluster_ports(2)
        bd = os.path.join(ctx.tmpdir, f"bad-conf-{i}")
        os.makedirs(bd, exist_ok=True)
        with open(os.path.join(bd, "nodes.conf"), "w") as f:
            f.write(text)
        args = [PULSE_BIN, "--port", str(bcp), "--bind", "127.0.0.1",
                "--dir", bd, "--save", "", "--cluster-enabled", "yes",
                "--cluster-config-file", "nodes.conf", "--cluster-node-timeout", "1000",
                "--cluster-port", str(bbp), "--cluster-bus-port-protected-mode", "no"]
        r = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=4)
        details.append((i, r.returncode, r.stdout[-120:]))
        if r.returncode == 0:
            refused = False
    ctx.check("nodesconf", refused, details)

    # An internal AUTH attempt does not bypass requirepass.
    cp3, bp3 = _cluster_ports(2)
    rd = os.path.join(ctx.tmpdir, "bus-sec-pass")
    os.makedirs(rd, exist_ok=True)
    rsrv = ServerProc("pulse", cp3, rd, extra_args=_cluster2_bus_args(cp3, bp3, 1000) + ["--requirepass", "secret"])
    ctx.servers.append(rsrv)
    rsrv.start()
    rc = ctx.conn(rsrv, timeout=3.0)
    try:
        bad, _ = rc.command("AUTH", "internal connection", "B" * 40)
        noauth, _ = rc.command("PING")
        good, _ = rc.command("AUTH", "secret")
        pong, _ = rc.command("PING")
        ctx.check("requirepass", bad.startswith(b"-WRONGPASS") and noauth.startswith(b"-NOAUTH")
                  and good == b"+OK\r\n" and pong == b"+PONG\r\n", (bad, noauth, good, pong))
    finally:
        rc.close()
        rsrv.stop()

    # Max epoch on disk must not crash BUMPEPOCH.
    cp4, bp4 = _cluster_ports(2)
    md = os.path.join(ctx.tmpdir, "bus-sec-max")
    os.makedirs(md, exist_ok=True)
    maxs = str((1 << 64) - 1)
    mline = cluster_node_line("a" * 40, cp4, bp4, "myself,master", "-", int(maxs), "0-16383", "a" * 40)
    with open(os.path.join(md, "nodes.conf"), "w") as f:
        f.write(mline + f"\nvars currentEpoch {maxs} lastVoteEpoch {maxs}\n")
    msrv = ServerProc("pulse", cp4, md, extra_args=_cluster2_bus_args(cp4, bp4, 1000))
    ctx.servers.append(msrv)
    msrv.start()
    mc = ctx.conn(msrv, timeout=3.0)
    try:
        r, _ = mc.command("CLUSTER", "BUMPEPOCH")
        alive = mc.command("PING")[0] == b"+PONG\r\n"
        ctx.check("maxepoch", (r.startswith(b"-ERR") or r.startswith(b"+STILL")) and alive, (r, alive))
    finally:
        mc.close()
        msrv.stop()


@test("cluster_bus_membership", checks=(
    "protected", "meet", "gossip", "links", "topology", "replicate", "readonly", "publish",
    "shard", "failure", "reports", "coverage", "recover", "address", "forget", "hostile", "memory",
), pulse_only=True, timeout=75, alone=True)
def cluster_bus_membership(ctx):
    # cluster-bus-port-protected-mode defaults to refusing a plain cluster bus.
    pd = os.path.join(ctx.tmpdir, "cluster-protected")
    os.makedirs(pd, exist_ok=True)
    p = subprocess.run(
        [PULSE_BIN, "--port", str(free_port()), "--dir", pd, "--save", "",
         "--cluster-enabled", "yes", "--cluster-config-file", "nodes.conf"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=5,
    )
    ctx.check("protected",
              p.returncode != 0 and b"cluster-bus-port-protected-mode is enabled but tls-cluster is disabled" in p.stdout
              and not os.path.exists(os.path.join(pd, "nodes.conf")),
              (p.returncode, p.stdout[-300:]))

    ports = _cluster_ports(10)
    cports, bports = ports[:5], ports[5:]
    dirs = []
    args = []
    srvs = []
    for i in range(5):
        d = os.path.join(ctx.tmpdir, f"cluster-bus-{i}")
        os.makedirs(d, exist_ok=True)
        dirs.append(d)
        a = _cluster2_bus_args(cports[i], bports[i], 1000)
        args.append(a)
        s = ServerProc("pulse", cports[i], d, extra_args=a)
        ctx.servers.append(s)
        s.start()
        srvs.append(s)
    conns = [ctx.conn(s, timeout=3.0) for s in srvs]
    try:
        ids = [_cluster2_myid(c) for c in conns]
        for j in (1, 2):
            raw, _ = conns[0].command("CLUSTER", "MEET", "127.0.0.1", str(cports[j]), str(bports[j]))
            assert raw == b"+OK\r\n", raw
        _cluster2_wait_known(conns[:3], ids[:3])
        inf0 = _cluster2_info(conns[0])
        inf1 = _cluster2_info(conns[1])
        ctx.check("meet", inf0.get("cluster_known_nodes") == 3 and inf1.get("cluster_known_nodes") == 3,
                  (inf0, inf1))
        ctx.check("gossip",
                  inf0.get("cluster_stats_messages_meet_sent", 0) > 0
                  and inf0.get("cluster_stats_messages_pong_received", 0) > 0
                  and inf1.get("cluster_stats_messages_meet_received", 0) > 0
                  and (inf1.get("cluster_stats_messages_ping_sent", 0) > 0
                       or inf0.get("cluster_stats_messages_ping_sent", 0) > 0),
                  (inf0, inf1))
        raw, _ = conns[0].command("CLUSTER", "LINKS")
        ctx.check("links", b"direction" in raw and b"send-buffer-used" in raw
                  and ids[1].encode() in raw and ids[2].encode() in raw, raw[:500])

        for i, (lo, hi) in enumerate(((0, 5460), (5461, 10922), (10923, 16383))):
            raw, _ = conns[i].command("CLUSTER", "ADDSLOTSRANGE", str(lo), str(hi))
            assert raw == b"+OK\r\n", raw
        _cluster2_wait_state(conns[:3], "ok")

        for a, b in ((0, 3), (1, 4)):
            raw, _ = conns[a].command("CLUSTER", "MEET", "127.0.0.1", str(cports[b]), str(bports[b]))
            assert raw == b"+OK\r\n", raw
        _cluster2_wait_known(conns, ids)

        for i, master in ((3, ids[0]), (4, ids[1])):
            raw, _ = conns[i].command("CLUSTER", "REPLICATE", master)
            assert raw == b"+OK\r\n", raw
        def roles_ok():
            for c in conns:
                v = _cluster2_view(c)
                if v[ids[3]]["master"] != ids[0] or "slave" not in v[ids[3]]["flags"]: return False
                if v[ids[4]]["master"] != ids[1] or "slave" not in v[ids[4]]["flags"]: return False
            for c in (conns[3], conns[4]):
                raw, _ = c.command("INFO", "replication")
                if b"master_link_status:up" not in raw: return False
            return True
        _cluster2_wait(roles_ok, 8, "replication links up")
        _cluster2_wait_state(conns, "ok")
        for i in (3, 4):
            assert conns[i].command("CONFIG", "SET", "cluster-replica-no-failover", "yes")[0] == b"+OK\r\n"
        _, slots_val = conns[0].command("CLUSTER", "SLOTS")
        slots_ok = slots_val[0] == b"*" and slots_val[1] is not None and len(slots_val[1]) == 3
        if slots_ok:
            for rng in slots_val[1]:
                elems = rng[1]
                if rng[0] != b"*" or len(elems) not in (3, 4):
                    slots_ok = False
                    break
                for node in elems[2:]:
                    if node[0] != b"*" or node[1] is None or len(node[1]) != 4:
                        slots_ok = False
                        break
        _, shards_val = conns[0].command("CLUSTER", "SHARDS")
        shards_ok = shards_val[0] == b"*" and shards_val[1] is not None and len(shards_val[1]) == 3
        if shards_ok:
            for shard in shards_val[1]:
                elems = shard[1]
                if shard[0] != b"*" or len(elems) != 4 or elems[0] != (b"$", b"slots") or elems[2] != (b"$", b"nodes"):
                    shards_ok = False
                    break
                nodes = elems[3][1]
                if elems[3][0] != b"*" or nodes is None or len(nodes) not in (1, 2):
                    shards_ok = False
                    break
                for nd in nodes:
                    fields = nd[1]
                    keys = {fields[j][1] for j in range(0, len(fields), 2)}
                    if nd[0] != b"*" or len(fields) != 14 or keys != {
                        b"id", b"port", b"ip", b"endpoint", b"role", b"replication-offset", b"health"}:
                        shards_ok = False
                        break
        ctx.check("topology", slots_ok and shards_ok, (slots_ok, shards_ok))
        shard0 = _cluster2_text(conns[0].command("CLUSTER", "MYSHARDID")[0])
        shard3 = _cluster2_text(conns[3].command("CLUSTER", "MYSHARDID")[0])
        shard1 = _cluster2_text(conns[1].command("CLUSTER", "MYSHARDID")[0])
        shard4 = _cluster2_text(conns[4].command("CLUSTER", "MYSHARDID")[0])
        ctx.check("replicate", _cluster2_info(conns[0]).get("cluster_size") == 3
                  and shard0 == shard3 and shard1 == shard4, (shard0, shard3, shard1, shard4))

        assert conns[0].command("SET", "alpha", "v0")[0] == b"+OK\r\n"
        assert conns[1].command("SET", "c", "v1")[0] == b"+OK\r\n"
        assert conns[3].command("READONLY")[0] == b"+OK\r\n"
        assert conns[4].command("READONLY")[0] == b"+OK\r\n"
        _cluster2_wait(lambda: conns[3].command("GET", "alpha")[0] == reply_bulk(b"v0"), 5, "replica alpha")
        _cluster2_wait(lambda: conns[4].command("GET", "c")[0] == reply_bulk(b"v1"), 5, "replica c")
        moved_write, _ = conns[4].command("SET", "c", "x")
        ctx.check("readonly", moved_write == f"-MOVED 7365 127.0.0.1:{cports[1]}\r\n".encode(), moved_write)

        sub = ctx.conn(srvs[2], timeout=3.0)
        try:
            sub.command("SUBSCRIBE", "chan")
            pub_reply, _ = conns[0].command("PUBLISH", "chan", "hi")
            msg, _ = sub.read_reply_raw()
            ctx.check("publish",
                      pub_reply == b":0\r\n"
                      and msg == b"*3\r\n$7\r\nmessage\r\n$4\r\nchan\r\n$2\r\nhi\r\n",
                      (pub_reply, msg))
        finally:
            sub.close()

        sub = ctx.conn(srvs[3], timeout=3.0)
        try:
            sub.command("SSUBSCRIBE", "alpha")
            sm_reply, _ = conns[0].command("SPUBLISH", "alpha", "sm")
            msg, _ = sub.read_reply_raw()
            ctx.check("shard",
                      sm_reply == b":0\r\n"
                      and msg == b"*3\r\n$8\r\nsmessage\r\n$5\r\nalpha\r\n$2\r\nsm\r\n",
                      (sm_reply, msg))
        finally:
            sub.close()

        # Freeze two of the three masters: the remaining master sees PFAIL but no majority.
        os.kill(srvs[1].proc.pid, signal.SIGSTOP)
        os.kill(srvs[2].proc.pid, signal.SIGSTOP)
        def pfail_ok():
            v = _cluster2_view(conns[0])
            for who in (ids[1], ids[2]):
                fl = v[who]["flags"]
                if "fail?" not in fl or "fail" in fl:
                    return False
            inf = _cluster2_info(conns[0])
            return inf.get("cluster_state") == "fail" and inf.get("cluster_slots_pfail", 0) > 0
        _cluster2_wait(pfail_ok, 6, "PFAIL on frozen masters")
        rep, _ = conns[0].command("CLUSTER", "COUNT-FAILURE-REPORTS", ids[1])
        ctx.check("reports", rep.startswith(b":") and int(rep[1:-2]) >= 1, rep)

        # Resume one master: quorum reports the other frozen master as FAIL.
        os.kill(srvs[2].proc.pid, signal.SIGCONT)
        def failed_ok():
            v = _cluster2_view(conns[0])
            fl = v[ids[1]]["flags"]
            inf = _cluster2_info(conns[0])
            return "fail" in fl and inf.get("cluster_state") == "fail" and inf.get("cluster_slots_fail", 0) > 0
        _cluster2_wait(failed_ok, 6, "FAIL of frozen master")
        ctx.check("failure", True)

        assert conns[0].command("CONFIG", "SET", "cluster-require-full-coverage", "no")[0] == b"+OK\r\n"
        with_coverage_off = conns[0].command("GET", "alpha")[0] == reply_bulk(b"v0")
        moved_failed = conns[0].command("GET", "c")[0] == f"-MOVED 7365 127.0.0.1:{cports[1]}\r\n".encode()
        assert conns[0].command("CONFIG", "SET", "cluster-require-full-coverage", "yes")[0] == b"+OK\r\n"
        down_alpha = conns[0].command("GET", "alpha")[0] == b"-CLUSTERDOWN The cluster is down\r\n"
        down_replica = conns[4].command("GET", "c")[0] == b"-CLUSTERDOWN The cluster is down\r\n"
        assert conns[4].command("CONFIG", "SET", "cluster-allow-reads-when-down", "yes")[0] == b"+OK\r\n"
        stale_read = conns[4].command("GET", "c")[0] == reply_bulk(b"v1")
        down_write = conns[4].command("SET", "c", "x")[0] == b"-CLUSTERDOWN The cluster is down and only accepts read commands\r\n"
        ctx.check("coverage", with_coverage_off and moved_failed and down_alpha and down_replica
                  and stale_read and down_write,
                  (with_coverage_off, moved_failed, down_alpha, down_replica, stale_read, down_write))

        os.kill(srvs[1].proc.pid, signal.SIGCONT)
        _cluster2_wait_known(conns, ids, 8)
        _cluster2_wait_state(conns, "ok", 8)
        rec_alpha = conns[1].command("GET", "c")[0] == reply_bulk(b"v1")

        # Kill and restart a master at new client and bus ports with its saved nodes.conf.
        conns[2].close()
        srvs[2].kill_now()
        _cluster2_wait(lambda: "fail" in _cluster2_view(conns[0])[ids[2]]["flags"], 5, "FAIL after kill")
        new_cp, new_bp = _cluster_ports(2)
        new_args = _cluster2_bus_args(new_cp, new_bp, 1000)
        new_srv = ServerProc("pulse", new_cp, dirs[2], extra_args=new_args)
        ctx.servers.append(new_srv)
        new_srv.start()
        srvs[2] = new_srv
        cports[2], bports[2], args[2] = new_cp, new_bp, new_args
        conns[2] = ctx.conn(new_srv, timeout=3.0)
        _cluster2_wait_known(conns, ids, 8)
        _cluster2_wait_state(conns, "ok", 8)
        new_addr = f"127.0.0.1:{new_cp}@{new_bp}"
        def address_ok():
            for c in conns:
                v = _cluster2_view(c)
                if v[ids[2]]["addr"] != new_addr: return False
            return True
        _cluster2_wait(address_ok, 6, "changed node address")
        v2 = _cluster2_view(conns[0])
        rec = rec_alpha and _cluster2_myid(conns[2]) == ids[2] and "10923-16383" in v2[ids[2]]["slots"]
        ctx.check("recover", rec, (rec_alpha, _cluster2_myid(conns[2]), v2[ids[2]]))
        ctx.check("address", v2[ids[2]]["addr"] == new_addr, v2[ids[2]]["addr"])

        # FORGET removes a replica from every remaining node.
        for i in (0, 1, 2, 4):
            raw, _ = conns[i].command("CLUSTER", "FORGET", ids[3])
            assert raw == b"+OK\r\n", raw
        conns[3].close()
        conns[3] = None
        srvs[3].kill_now()
        keep = [0, 1, 2, 4]
        def forgot_ok():
            for i in keep:
                v = _cluster2_view(conns[i])
                if len(v) != 4 or ids[3] in v: return False
            return _cluster2_info(conns[0]).get("cluster_state") == "ok"
        _cluster2_wait(forgot_ok, 6, "FORGET convergence")
        ctx.check("forget", True)

        # Hostile bytes and many idle bus connections must not crash or grow memory.
        rss_before = read_rss_bytes(srvs[0].proc.pid)
        socks = []
        for _ in range(260):
            try:
                socks.append(socket.create_connection(("127.0.0.1", bports[0]), timeout=0.3))
            except OSError:
                break
        hdr = b"RCmb" + struct.pack(">I", 2256) + struct.pack(">HHHH", 1, 0, 0, 1200) + b"\x00" * (2256 - 12)
        bad_frames = [
            os.urandom(257),
            b"RCmb" + struct.pack(">I", 0xffffffff),
            b"RCmb" + struct.pack(">I", 262145) + b"x" * 8,
            hdr,
            b"RCmb" + struct.pack(">I", 2256) + b"\x00" * (2256 - 8),
        ]
        for i, s in enumerate(socks):
            try:
                if i < 12:
                    s.sendall(b"RCmb" + struct.pack(">I", 262144) + b"\x00" * 199900)
                elif i < 60:
                    s.sendall(bad_frames[i % len(bad_frames)])
                elif i < 65:
                    s.sendall(b"R")
            except OSError:
                pass
        time.sleep(0.15)
        for s in socks:
            try: s.close()
            except OSError: pass
        time.sleep(1.6)
        ping_ok_now = conns[0].command("PING")[0] == b"+PONG\r\n"
        stable = _cluster2_view(conns[0]) if _cluster2_info(conns[0]).get("cluster_state") == "ok" else {}
        rss_after = read_rss_bytes(srvs[0].proc.pid)
        ctx.check("hostile", ping_ok_now and len(stable) == 4, (ping_ok_now, list(stable)))
        ctx.check("memory", rss_after - rss_before < RSS_MARGIN, (rss_before, rss_after))
    finally:
        for c in conns:
            if c is not None:
                try: c.close()
                except OSError: pass


@test("cluster_failover_actions", checks=(
    "auto", "old_replica", "manual_default", "takeover", "force",
), pulse_only=True, timeout=55, alone=True)
def cluster_failover_actions(ctx):
    cports, bports, srvs, conns, ids = _cluster_start_group(ctx, 6, "cf")
    try:
        for j in (1, 2):
            assert conns[0].command("CLUSTER", "MEET", "127.0.0.1", str(cports[j]), str(bports[j]))[0] == b"+OK\r\n"
        _cluster2_wait_known(conns[:3], ids[:3])
        for i, (lo, hi) in enumerate(((0, 5460), (5461, 10922), (10923, 16383))):
            assert conns[i].command("CLUSTER", "ADDSLOTSRANGE", str(lo), str(hi))[0] == b"+OK\r\n"
        _cluster2_wait_state(conns[:3], "ok")
        for i in range(3, 6):
            assert conns[0].command("CLUSTER", "MEET", "127.0.0.1", str(cports[i]), str(bports[i]))[0] == b"+OK\r\n"
        _cluster2_wait_known(conns, ids)
        for i, m in ((3, 0), (4, 1), (5, 2)):
            assert conns[i].command("CLUSTER", "REPLICATE", ids[m])[0] == b"+OK\r\n"
        def links_up():
            for i in (3, 4, 5):
                raw, _ = conns[i].command("INFO", "replication")
                if b"master_link_status:up" not in raw:
                    return False
            return True
        _cluster2_wait(links_up, 8, "replication links")
        _cluster2_wait_state(conns, "ok")

        # Automatic election after the master is frozen.
        os.kill(srvs[1].proc.pid, signal.SIGSTOP)
        _cluster2_wait(lambda: "fail" in _cluster2_view(conns[0])[ids[1]]["flags"], 6, "FAIL of frozen master")
        _cluster2_wait(lambda: ("master" in _cluster2_view(conns[2])[ids[4]]["flags"]
                               and "slave" not in _cluster2_view(conns[2])[ids[4]]["flags"]
                               and _cluster_slot_in(_cluster2_view(conns[2])[ids[4]], 6500)),
                       8, "replica promotion")
        master_now = _cluster2_view(conns[2])[ids[4]]["master"]
        ctx.check("auto", master_now == "-" and _cluster_slot_in(_cluster2_view(conns[2])[ids[4]], 6500),
                  _cluster2_view(conns[2])[ids[4]])

        os.kill(srvs[1].proc.pid, signal.SIGCONT)
        def old_demoted():
            v = _cluster2_view(conns[2])[ids[1]]
            return "slave" in v["flags"] and v["master"] == ids[4]
        _cluster2_wait(old_demoted, 8, "old master demotion")
        _cluster2_wait_state(conns, "ok")
        old_set, _ = conns[1].command("SET", "c", "old")
        new_set, _ = conns[4].command("SET", "c", "new")
        ctx.check("old_replica", old_set.startswith(b"-MOVED") and new_set == b"+OK\r\n",
                  (old_set, new_set))

        # Manual default failover on the replica of master 0.
        assert conns[3].command("CLUSTER", "FAILOVER")[0] == b"+OK\r\n"
        _cluster2_wait(lambda: ("master" in _cluster2_view(conns[2])[ids[3]]["flags"]
                               and _cluster_slot_in(_cluster2_view(conns[2])[ids[3]], 10)),
                       8, "manual default failover")
        ctx.check("manual_default", _cluster2_view(conns[2])[ids[3]]["master"] == "-", _cluster2_view(conns[2])[ids[3]])

        # TAKEOVER on the replica of master 2, then FORCE on the demoted master.
        assert conns[5].command("CLUSTER", "FAILOVER", "TAKEOVER")[0] == b"+OK\r\n"
        _cluster2_wait(lambda: ("master" in _cluster2_view(conns[2])[ids[5]]["flags"]
                               and _cluster_slot_in(_cluster2_view(conns[2])[ids[5]], 12000)),
                       6, "TAKEOVER promotion")
        ctx.check("takeover", _cluster2_view(conns[2])[ids[2]]["master"] == ids[5], _cluster2_view(conns[2])[ids[2]])
        _cluster2_wait(lambda: "slave" in _cluster2_view(conns[0])[ids[2]]["flags"], 6, "demoted master 2")
        assert conns[2].command("CLUSTER", "FAILOVER", "FORCE")[0] == b"+OK\r\n"
        _cluster2_wait(lambda: ("master" in _cluster2_view(conns[2])[ids[2]]["flags"]
                               and _cluster_slot_in(_cluster2_view(conns[2])[ids[2]], 12000)),
                       8, "FORCE promotion")
        def old_master_demoted():
            v = _cluster2_view(conns[2])[ids[5]]
            return "slave" in v["flags"] and v["master"] == ids[2]
        _cluster2_wait(old_master_demoted, 8, "old master becomes replica after FORCE")
        ctx.check("force", _cluster2_view(conns[2])[ids[5]]["master"] == ids[2], _cluster2_view(conns[2])[ids[5]])
    finally:
        for c in conns:
            try: c.close()
            except OSError: pass


@test("cluster_slot_migration", checks=("old", "atomic", "clients"), pulse_only=True, timeout=45, alone=True)
def cluster_slot_migration(ctx):
    cports, bports, srvs, conns, ids = _cluster_start_group(ctx, 3, "cm")
    try:
        for j in (1, 2):
            assert conns[0].command("CLUSTER", "MEET", "127.0.0.1", str(cports[j]), str(bports[j]))[0] == b"+OK\r\n"
        _cluster2_wait_known(conns, ids)
        for i, (lo, hi) in enumerate(((0, 5460), (5461, 10922), (10923, 16383))):
            assert conns[i].command("CLUSTER", "ADDSLOTSRANGE", str(lo), str(hi))[0] == b"+OK\r\n"
        _cluster2_wait_state(conns, "ok")
        import binascii
        def key_for(slot, prefix):
            for j in range(200000):
                k = f"{prefix}{j}"
                if (binascii.crc_hqx(k.encode(), 0) & 16383) == slot:
                    return k
            raise AssertionError("no key")
        k1, k2, k3 = key_for(100, "a"), key_for(100, "b"), key_for(200, "c")
        assert conns[0].command("SET", k1, "v1")[0] == b"+OK\r\n"
        assert conns[0].command("SET", k2, "v2")[0] == b"+OK\r\n"
        tag100 = next(f"t{j}" for j in range(200000) if (binascii.crc_hqx(f"t{j}".encode(), 0) & 16383) == 100)
        sortkey = f"{{{tag100}}}list"
        sort_get, _ = conns[0].command("SORT", sortkey, "GET", "foo_*")
        sort_by, _ = conns[0].command("SORT", sortkey, "BY", "foo_*")
        sort_ok, _ = conns[0].command("SORT", sortkey, "BY", f"{{{tag100}}}*", "GET", f"{{{tag100}}}*")
        sort_restricted = (
            sort_get == b"-ERR GET option of SORT denied in Cluster mode when keys formed by the pattern may be in different slots.\r\n"
            and sort_by == b"-ERR BY option of SORT denied in Cluster mode when keys formed by the pattern may be in different slots.\r\n"
            and sort_ok == b"*0\r\n")
        assert conns[0].command("CLUSTER", "SETSLOT", "100", "MIGRATING", ids[1])[0] == b"+OK\r\n"
        assert conns[1].command("CLUSTER", "SETSLOT", "100", "IMPORTING", ids[0])[0] == b"+OK\r\n"
        assert conns[1].command("ASKING")[0] == b"+OK\r\n"
        ask_multi, _ = conns[1].command("MGET", k1, k2)
        ask_tryagain = ask_multi == b"-TRYAGAIN Multiple keys request during rehashing of slot\r\n"
        assert conns[0].command("GET", k1)[0] == reply_bulk(b"v1")
        ask_reply, _ = conns[0].command("GET", k3 if False else key_for(100, "z"))
        early = ask_reply == f"-ASK 100 127.0.0.1:{cports[1]}\r\n".encode()
        mig, _ = conns[0].command("MIGRATE", "127.0.0.1", str(cports[1]), "", "0", "5000", "KEYS", k1, k2)
        asked_after = conns[0].command("GET", k1)[0] == f"-ASK 100 127.0.0.1:{cports[1]}\r\n".encode()
        assert conns[1].command("ASKING")[0] == b"+OK\r\n"
        got_imported = conns[1].command("GET", k1)[0] == reply_bulk(b"v1")
        for c in conns:
            assert c.command("CLUSTER", "SETSLOT", "100", "NODE", ids[1])[0] == b"+OK\r\n"
        def slot_on_dest():
            for c in conns:
                v = _cluster2_view(c)[ids[1]]
                if not _cluster_slot_in(v, 100):
                    return False
            return True
        _cluster2_wait(slot_on_dest, 5, "SETSLOT NODE convergence")
        moved = conns[0].command("GET", k1)[0] == f"-MOVED 100 127.0.0.1:{cports[1]}\r\n".encode()
        dest_val = conns[1].command("GET", k1)[0] == reply_bulk(b"v1")
        ctx.check("old", early and mig == b"+OK\r\n" and asked_after and got_imported and moved and dest_val
                  and sort_restricted and ask_tryagain,
                  (early, mig, asked_after, got_imported, moved, dest_val, sort_restricted, ask_tryagain))

        assert conns[0].command("SET", k3, "v3")[0] == b"+OK\r\n"
        moved_expected = [(k3, b"v3")]
        for j in range(12):
            k = key_for(200, f"m{j}x")
            assert conns[0].command("SET", k, f"mv{j}")[0] == b"+OK\r\n"
            moved_expected.append((k, f"mv{j}".encode()))
        keep_expected = []
        for j in range(12):
            k = key_for(210, f"keep{j}x")
            assert conns[0].command("SET", k, f"kv{j}")[0] == b"+OK\r\n"
            keep_expected.append((k, f"kv{j}".encode()))
        task_raw, _ = conns[1].command("CLUSTER", "MIGRATION", "IMPORT", "200", "200")
        sync_raw, _ = conns[1].command("CLUSTER", "SYNCSLOTS", "FETCH", "0", "16383")
        refused = (task_raw.startswith(b"-ERR CLUSTER MIGRATION is not supported")
                   and sync_raw == b"-ERR CLUSTER SYNCSLOTS subcommands are only allowed for internal clients\r\n")
        kept = all(conns[0].command("GET", k)[0] == reply_bulk(v)
                   for k, v in moved_expected + keep_expected)
        ctx.check("atomic", refused and kept, (task_raw[:100], sync_raw[:100], kept))

        # Blocked clients on a slot moved away get -MOVED.
        kbl = key_for(400, "blk")
        bl = ctx.conn(srvs[0], timeout=3.0)
        try:
            bl.send(resp("BLPOP", kbl, "0"))
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                raw, _ = conns[0].command("CLIENT", "LIST")
                if b"cmd=blpop" in raw:
                    break
                time.sleep(0.02)
            assert conns[0].command("CLUSTER", "SETSLOT", "400", "NODE", ids[1])[0] == b"+OK\r\n"
            bl_raw, _ = bl.read_reply_raw()
            bl_moved = bl_raw == f"-MOVED 400 127.0.0.1:{cports[1]}\r\n".encode()
        finally:
            bl.close()

        # Sharded subscribers of a slot moved away are unsubscribed.
        kch = key_for(500, "ch")
        sub = ctx.conn(srvs[0], timeout=3.0)
        try:
            sub.send(resp("SSUBSCRIBE", kch))
            sub.read_reply_raw()
            assert conns[0].command("CLUSTER", "SETSLOT", "500", "NODE", ids[1])[0] == b"+OK\r\n"
            sun_raw, sun = sub.read_reply_raw()
            sun_ok = (sun[0] == b"*" and len(sun[1]) == 3 and sun[1][0] == (b"$", b"sunsubscribe")
                      and sun[1][1] == (b"$", kch.encode()) and sun[1][2] == (b":", b"0"))
        finally:
            sub.close()
        ctx.check("clients", bl_moved and sun_ok, (bl_moved, sun_raw[:200], sun_ok))
    finally:
        for c in conns:
            try: c.close()
            except OSError: pass


@test("cluster_folded_lists", checks=("folded", "index", "replica", "moved", "takeover", "back"), pulse_only=True, timeout=60, alone=True)
def cluster_folded_lists(ctx):
    """Small lists that are packed beside their keys move with their slot, and live on in a replica that takes over."""
    import binascii
    cports, bports, srvs, conns, ids = _cluster_start_group(ctx, 3, "cfl")
    a, b, r = conns
    slot = 30
    tag = next(t for t in ("{%d}" % j for j in range(200000)) if binascii.crc_hqx(t[1:-1].encode(), 0) & 16383 == slot)
    names = [f"{tag}l{i}" for i in range(300)]
    want = {n: [b"a%d" % i, b"", b"7"] for i, n in enumerate(names)}

    def ok(c, *cmd):
        got = c.command(*cmd)[0]
        assert got == b"+OK\r\n", (cmd, got)

    def items(c, n):
        return [v for _, v in c.command("LRANGE", n, "0", "-1")[1][1]]

    def listed(c):
        return sorted(v.decode() for _, v in c.command("CLUSTER", "GETKEYSINSLOT", str(slot), "1000")[1][1])

    def count(c):
        return parse_int_reply(c.command("CLUSTER", "COUNTKEYSINSLOT", str(slot))[0])

    def move(src, dst, to):
        ok(dst, "CLUSTER", "SETSLOT", str(slot), "IMPORTING", _cluster2_myid(src))
        ok(src, "CLUSTER", "SETSLOT", str(slot), "MIGRATING", _cluster2_myid(dst))
        while keys := [v.decode() for _, v in src.command("CLUSTER", "GETKEYSINSLOT", str(slot), "37")[1][1]]:
            ok(src, "MIGRATE", "127.0.0.1", str(cports[to]), "", "0", "5000", "KEYS", *keys)
        for c in (dst, src):
            ok(c, "CLUSTER", "SETSLOT", str(slot), "NODE", _cluster2_myid(dst))

    try:
        ok(a, "CLUSTER", "MEET", "127.0.0.1", str(cports[1]), str(bports[1]))
        ok(a, "CLUSTER", "MEET", "127.0.0.1", str(cports[2]), str(bports[2]))
        _cluster2_wait_known(conns, ids)
        ok(a, "CLUSTER", "ADDSLOTSRANGE", "0", "8191")
        ok(b, "CLUSTER", "ADDSLOTSRANGE", "8192", "16383")
        _cluster2_wait_state([a, b], "ok")
        for n in names:
            a.command("RPUSH", n, *want[n])
        size = [parse_int_reply(a.command("MEMORY", "USAGE", n)[0]) for n in (names[0], names[-1])]
        ctx.check("folded", size[0] < size[1], size)
        ctx.check("index", listed(a) == sorted(names) and count(a) == 300)
        ok(r, "CLUSTER", "REPLICATE", ids[1])
        _cluster2_wait(lambda: b"master_link_status:up" in r.command("INFO", "replication")[0], 8, "replica in sync")
        move(a, b, 1)
        # One is opened, one goes, and one is new.
        b.command("LPUSH", names[0], "new")
        want[names[0]].insert(0, b"new")
        b.command("LPOP", names[1], "3")
        del want[names[1]]
        b.command("RPUSH", f"{tag}more", "x")
        want[f"{tag}more"] = [b"x"]
        got = {n: items(b, n) for n in listed(b)}
        ctx.check("moved", got == want and count(b) == 300 and count(a) == 0 and listed(a) == [], (count(a), count(b)))
        ok(r, "READONLY")
        _cluster2_wait(lambda: listed(r) == sorted(want), 8, "replica slot index")
        ctx.check("replica", {n: items(r, n) for n in listed(r)} == want and count(r) == 300)
        ok(r, "CLUSTER", "FAILOVER", "TAKEOVER")
        _cluster2_wait(lambda: _cluster_slot_in(_cluster2_view(a)[ids[2]], slot), 8, "takeover")
        r.command("RPUSH", names[2], "z")
        want[names[2]].append(b"z")
        ctx.check("takeover", {n: items(r, n) for n in listed(r)} == want and count(r) == 300)
        move(r, a, 0)
        ctx.check("back", {n: items(a, n) for n in listed(a)} == want and count(a) == 300 and count(r) == 0, (count(a), count(r)))
    finally:
        for c in conns:
            try:
                c.close()
            except OSError:
                pass


@test("cluster_replica_migration", checks=("disabled", "barrier", "migrated"), pulse_only=True, timeout=40, alone=True)
def cluster_replica_migration(ctx):
    cports, bports, srvs, conns, ids = _cluster_start_group(ctx, 6, "crm")
    try:
        for j in (1, 2):
            assert conns[0].command("CLUSTER", "MEET", "127.0.0.1", str(cports[j]), str(bports[j]))[0] == b"+OK\r\n"
        _cluster2_wait_known(conns[:3], ids[:3])
        for i, (lo, hi) in enumerate(((0, 5460), (5461, 10922), (10923, 16383))):
            assert conns[i].command("CLUSTER", "ADDSLOTSRANGE", str(lo), str(hi))[0] == b"+OK\r\n"
        _cluster2_wait_state(conns[:3], "ok")
        for i in range(3, 6):
            assert conns[0].command("CLUSTER", "MEET", "127.0.0.1", str(cports[i]), str(bports[i]))[0] == b"+OK\r\n"
        _cluster2_wait_known(conns, ids)
        for i in (3, 4, 5):
            assert conns[i].command("CONFIG", "SET", "cluster-allow-replica-migration", "no")[0] == b"+OK\r\n"
        for i, m in ((3, 0), (4, 0), (5, 2)):
            assert conns[i].command("CLUSTER", "REPLICATE", ids[m])[0] == b"+OK\r\n"
        def links_up():
            for i in (3, 4, 5):
                raw, _ = conns[i].command("INFO", "replication")
                if b"master_link_status:up" not in raw: return False
            return True
        _cluster2_wait(links_up, 8, "replication links")
        _cluster2_wait_state(conns, "ok")
        time.sleep(1.5)
        def moved_ids():
            v = _cluster2_view(conns[2])
            return [i for i in (3, 4) if v[ids[i]]["master"] == ids[1]]
        ctx.check("disabled", moved_ids() == [], moved_ids())
        for i in (3, 4, 5):
            assert conns[i].command("CONFIG", "SET", "cluster-allow-replica-migration", "yes")[0] == b"+OK\r\n"
            assert conns[i].command("CONFIG", "SET", "cluster-migration-barrier", "2")[0] == b"+OK\r\n"
        time.sleep(1.5)
        ctx.check("barrier", moved_ids() == [], moved_ids())
        for i in (3, 4, 5):
            assert conns[i].command("CONFIG", "SET", "cluster-migration-barrier", "1")[0] == b"+OK\r\n"
        _cluster2_wait(lambda: len(moved_ids()) == 1, 8, "replica migration")
        chosen = min(ids[3], ids[4])
        v = _cluster2_view(conns[2])
        ctx.check("migrated", v[chosen]["master"] == ids[1]
                  and v[ids[5]]["master"] == ids[2], (chosen[:8], v[ids[3]]["master"][:8], v[ids[4]]["master"][:8]))
    finally:
        for c in conns:
            try: c.close()
            except OSError: pass


@test("cluster_bus_tls", checks=(
    "meet", "links", "replicate", "readonly", "publish", "shard", "wrong_ca", "plain",
), pulse_only=True, timeout=50, alone=True)
def cluster_bus_tls(ctx):
    files = tls_files(ctx)
    ports = _cluster_ports(8)
    cports, bports = ports[:4], ports[4:]
    def tls_args(i, ca):
        return [
            "--cluster-enabled", "yes", "--cluster-config-file", "nodes.conf",
            "--cluster-announce-ip", "127.0.0.1", "--cluster-port", str(bports[i]),
            "--cluster-node-timeout", "3000", "--tls-cluster", "yes",
            "--tls-cert-file", files["server.pem"], "--tls-key-file", files["server.key"],
            "--tls-ca-cert-file", ca,
            "--tls-client-cert-file", files["client.pem"], "--tls-client-key-file", files["client.key"],
            "--tls-auth-clients", "yes",
        ]
    dirs = []
    srvs = []
    for i in range(4):
        d = os.path.join(ctx.tmpdir, f"cluster-tls-{i}")
        os.makedirs(d, exist_ok=True)
        dirs.append(d)
        ca = files["root.pem"] if i < 3 else files["other.pem"]
        s = ServerProc("pulse", cports[i], d, extra_args=tls_args(i, ca))
        ctx.servers.append(s)
        s.start()
        srvs.append(s)
    conns = [ctx.conn(s, timeout=3.0) for s in srvs]
    try:
        ids = [_cluster2_myid(c) for c in conns]
        for j in (1, 2):
            raw, _ = conns[0].command("CLUSTER", "MEET", "127.0.0.1", str(cports[j]), str(bports[j]))
            assert raw == b"+OK\r\n", raw
        _cluster2_wait_known(conns[:3], ids[:3], 10)
        ctx.check("meet", all(_cluster2_info(c).get("cluster_known_nodes") == 3 for c in conns[:3]))

        assert conns[0].command("CLUSTER", "ADDSLOTSRANGE", "0", "8191")[0] == b"+OK\r\n"
        assert conns[1].command("CLUSTER", "ADDSLOTSRANGE", "8192", "16383")[0] == b"+OK\r\n"
        _cluster2_wait_state(conns[:3], "ok", 10)
        assert conns[2].command("CLUSTER", "REPLICATE", ids[0])[0] == b"+OK\r\n"
        def tls_roles():
            for c in conns[:3]:
                v = _cluster2_view(c)
                if v[ids[2]]["master"] != ids[0] or "slave" not in v[ids[2]]["flags"]: return False
            raw, _ = conns[2].command("INFO", "replication")
            return b"master_link_status:up" in raw
        _cluster2_wait(tls_roles, 10, "TLS cluster replication")
        _cluster2_wait_state(conns[:3], "ok", 10)
        raw, _ = conns[0].command("CLUSTER", "LINKS")
        ctx.check("links", b"send-buffer-used" in raw and ids[1].encode() in raw and ids[2].encode() in raw, raw[:500])

        assert conns[0].command("SET", "alpha", "v0")[0] == b"+OK\r\n"
        assert conns[2].command("READONLY")[0] == b"+OK\r\n"
        _cluster2_wait(lambda: conns[2].command("GET", "alpha")[0] == reply_bulk(b"v0"), 6, "TLS replica read")
        ctx.check("replicate", True)
        ctx.check("readonly", True)

        sub = ctx.conn(srvs[1], timeout=3.0)
        try:
            sub.command("SUBSCRIBE", "chan")
            pub_reply, _ = conns[0].command("PUBLISH", "chan", "hi")
            msg, _ = sub.read_reply_raw()
            ctx.check("publish",
                      pub_reply == b":0\r\n"
                      and msg == b"*3\r\n$7\r\nmessage\r\n$4\r\nchan\r\n$2\r\nhi\r\n",
                      (pub_reply, msg))
        finally:
            sub.close()

        sub = ctx.conn(srvs[2], timeout=3.0)
        try:
            sub.command("SSUBSCRIBE", "alpha")
            sm_reply, _ = conns[0].command("SPUBLISH", "alpha", "sm")
            msg, _ = sub.read_reply_raw()
            ctx.check("shard",
                      sm_reply == b":0\r\n"
                      and msg == b"*3\r\n$8\r\nsmessage\r\n$5\r\nalpha\r\n$2\r\nsm\r\n",
                      (sm_reply, msg))
        finally:
            sub.close()

        # A node whose CA does not trust the cluster cannot join over the TLS bus.
        wrong_id = ids[3]
        raw, _ = conns[3].command("CLUSTER", "MEET", "127.0.0.1", str(cports[0]), str(bports[0]))
        assert raw == b"+OK\r\n", raw
        time.sleep(1.0)
        v0 = _cluster2_view(conns[0])
        ctx.check("wrong_ca", wrong_id not in v0 and len(v0) == 3 and conns[3].command("PING")[0] == b"+PONG\r\n",
                  (wrong_id, list(v0), len(v0)))

        s = socket.create_connection(("127.0.0.1", bports[0]), timeout=1.0)
        try:
            s.sendall(b"RCmb" + struct.pack(">I", 2256) + b"\x00" * 2248)
        except OSError:
            pass
        finally:
            s.close()
        time.sleep(0.2)
        ctx.check("plain", conns[0].command("PING")[0] == b"+PONG\r\n"
                  and _cluster2_info(conns[0]).get("cluster_state") == "ok")
    finally:
        for c in conns:
            try: c.close()
            except OSError: pass


def main():
    ap = argparse.ArgumentParser(description="Pulse integration tests")
    group = ap.add_mutually_exclusive_group(required=True)
    group.add_argument("--reference", action="store_true", help="run portable tests against redis-server")
    group.add_argument("--pulse", metavar="BINARY", help="run against this Pulse binary")
    ap.add_argument("--network", choices=("io_uring", "epoll"), help="fail unless Pulse uses this")
    ap.add_argument("--only", metavar="TEXT", help="run only tests whose name contains this")
    ap.add_argument("--shard", metavar="I/N", default="1/1", help="run only part I of N, counted from 1")
    ap.add_argument("--jobs", type=int, default=min(8, len(os.sched_getaffinity(0))), help="how many tests run at once (default: %(default)s)")
    ns = ap.parse_args()
    shard, shards = map(int, ns.shard.split("/"))
    if not 1 <= shard <= shards:
        ap.error("--shard needs 1 <= I <= N")
    if ns.jobs < 1:
        ap.error("--jobs must be at least 1")

    global NETWORK
    NETWORK = ns.network
    check_tools(None if ns.reference else ns.pulse)
    # Sanity check the test registry.
    names = [t.name for t in TESTS]
    if len(names) != len(set(names)):
        print("integration.py: duplicate test names", file=sys.stderr)
        sys.exit(2)

    if ns.only and not any(ns.only in n for n in names):
        print(f"integration.py: no test name contains {ns.only!r}", file=sys.stderr)
        sys.exit(2)

    passed = failed = skipped = 0
    # Split tests by an estimated cost so a shard doesn't get all the long or all the alone tests.
    # Timeout is a cheap, stable stand-in for how long a test takes; registration order clusters
    # related tests. Alone tests run one at a time, so spread those first.
    if shards == 1:
        chosen = list(TESTS)
    else:
        bins = [[] for _ in range(shards)]
        loads = [0] * shards
        alone = sorted((t for t in TESTS if t.alone), key=lambda t: (-t.timeout, t.name))
        for i, t in enumerate(alone):
            bins[i % shards].append(t)
            loads[i % shards] += t.timeout * 4
        rest = sorted((t for t in TESTS if not t.alone), key=lambda t: (-t.timeout, t.name))
        for t in rest:
            at = min(range(shards), key=lambda i: (loads[i], len(bins[i]), i))
            bins[at].append(t)
            loads[at] += t.timeout
        chosen = bins[shard - 1]
    tests = sorted((t for t in chosen if not ns.only or ns.only in t.name), key=lambda t: t.alone)
    results = run_tests([t for t in tests if PULSE_BIN or not t.pulse_only], ns.jobs)
    # A plain kill has to end the servers too.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    try:
        for t in tests:
            if t.pulse_only and PULSE_BIN is None:
                print(f"SKIP {t.name} (pulse only)")
                skipped += 1
                continue
            ok, msg = next(results)
            if ok:
                print(f"PASS {t.name}")
                passed += 1
            else:
                one_line = " ".join(str(msg).splitlines())
                if len(one_line) > 1000:
                    one_line = one_line[:1000] + "..."
                print(f"FAIL {t.name}: {one_line}")
                failed += 1
    finally:
        results.close()
    print(f"{passed + failed + skipped} tests: {passed} passed, {failed} failed, {skipped} skipped")
    if failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
