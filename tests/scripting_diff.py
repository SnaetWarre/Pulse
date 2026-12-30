#!/usr/bin/env python3
"""Random differential test of server-side Lua against Redis 8.

Sends the same generated EVAL calls to Pulse and the reference server, in RESP2
and RESP3, and compares the raw replies. The calls mix redis.call, patterns,
string.format, number conversions and the Lua libraries.
"""
import argparse
import json
import os
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import time


def ls(text):
    return json.dumps(text, ensure_ascii=True)


def gen_script(rng, n):
    key = f"k{rng.randrange(8)}"
    val = rng.choice(["a", "xyz", "hello", "", str(rng.randrange(-20, 100)), "1", "0"])
    kind = rng.randrange(12)
    if kind == 0:
        cmd = rng.choice([
            "SET", "GET", "APPEND", "STRLEN", "GETRANGE", "SETRANGE", "DEL", "EXISTS", "TYPE",
            "HSET", "HGET", "HDEL", "HLEN", "LPUSH", "RPUSH", "LPOP", "RPOP", "LLEN", "LINDEX",
            "LRANGE", "SADD", "SREM", "SISMEMBER", "SCARD", "ZADD", "ZSCORE", "ZCARD", "ZRANGE",
            "ZRANK", "SETBIT", "GETBIT"])
        if cmd == "SET":
            args = [cmd, key, val]
        elif cmd == "GET":
            args = [cmd, key]
        elif cmd == "APPEND":
            args = [cmd, key, val]
        elif cmd == "STRLEN":
            args = [cmd, key]
        elif cmd == "GETRANGE":
            args = [cmd, key, str(rng.randrange(-5, 5)), str(rng.randrange(-5, 5))]
        elif cmd == "SETRANGE":
            args = [cmd, key, str(rng.randrange(0, 8)), val]
        elif cmd in ("DEL", "EXISTS", "TYPE"):
            args = [cmd, key]
        elif cmd == "HSET":
            args = [cmd, "h" + key[-1], "f" + str(rng.randrange(4)), val]
        elif cmd == "HGET":
            args = [cmd, "h" + key[-1], "f" + str(rng.randrange(4))]
        elif cmd == "HDEL":
            args = [cmd, "h" + key[-1], "f" + str(rng.randrange(4))]
        elif cmd == "HLEN":
            args = [cmd, "h" + key[-1]]
        elif cmd in ("LPUSH", "RPUSH"):
            args = [cmd, "l" + key[-1], val]
        elif cmd in ("LPOP", "RPOP"):
            args = [cmd, "l" + key[-1]]
        elif cmd == "LLEN":
            args = [cmd, "l" + key[-1]]
        elif cmd == "LINDEX":
            args = [cmd, "l" + key[-1], str(rng.randrange(-5, 5))]
        elif cmd == "LRANGE":
            args = [cmd, "l" + key[-1], str(rng.randrange(-5, 5)), str(rng.randrange(-5, 5))]
        elif cmd in ("SADD", "SREM", "SISMEMBER"):
            args = [cmd, "s" + key[-1], val]
        elif cmd == "SCARD":
            args = [cmd, "s" + key[-1]]
        elif cmd == "ZADD":
            args = [cmd, "z" + key[-1], str(rng.randrange(-5, 5)), val]
        elif cmd == "ZSCORE":
            args = [cmd, "z" + key[-1], val]
        elif cmd == "ZCARD":
            args = [cmd, "z" + key[-1]]
        elif cmd == "ZRANGE":
            args = [cmd, "z" + key[-1], "0", "-1"]
        elif cmd == "ZRANK":
            args = [cmd, "z" + key[-1], val]
        elif cmd == "SETBIT":
            args = [cmd, key, str(rng.randrange(0, 16)), str(rng.randrange(0, 2))]
        else:
            args = [cmd, key, str(rng.randrange(0, 16))]
        form = rng.randrange(4)
        call = ("redis.pcall" if form == 1 else "redis.call") + "(" + ",".join(ls(a) for a in args) + ")"
        pre = rng.choice(["", "", "redis.setresp(3) ", "redis.setresp(2) "])
        if form == 1:
            return pre + "local ok,r=pcall(function() return " + call + " end) return {ok,type(r),tostring(r)}"
        if form == 3:
            return pre + "local r=" + call + " return {type(r),r}"
        return pre + "return " + call
    if kind == 1:
        spec = rng.choice([
            "%d", "%i", "%u", "%x", "%X", "%o", "%c", "%s", "%q", "%f", "%.2f", "%8.3f",
            "%e", "%.4g", "%5s", "%-5s", "%05d", "%+d", "% d", "%#x"])
        arg = rng.choice([
            rng.randrange(-1000, 1000), rng.randrange(-2**32, 2**32),
            rng.choice([1.5, -2.25, 0.0, 1e10, 1e-5, 0.1, 123.456]),
            rng.choice(["abc", "", "x y", "12", "-3.5"]), rng.choice([True, False, None])])
        if arg is True:
            value = "true"
        elif arg is False:
            value = "false"
        elif arg is None:
            value = "nil"
        elif isinstance(arg, str):
            value = ls(arg)
        else:
            value = repr(arg)
        return f"local ok,r=pcall(string.format,{ls(spec)},{value}) if ok then return r else return {{err=r}} end"
    if kind == 2:
        op = rng.choice(["find", "match", "gsub", "gsubfunc", "gmatch"])
        s = rng.choice(["abc123def", "hello world", "aaaaab", "x,y;z", "foo=bar,baz=qux", "",
                        "a.b*c", "line1\nline2", "12345"])
        pat = rng.choice(["%a+", "%d+", "(%a)(%d)", "[a-z]+", "a*", "^%a+", "%w+", "[^,]+",
                          "(%w+)=(%w+)", ".", "%bxy", "(%a*)"])
        if op == "find":
            init = rng.choice([None, 1, 2, -1, 0, 5, -5])
            args = f"{ls(s)},{ls(pat)}" + (f",{init}" if init is not None else "")
            return f"local ok,r=pcall(string.find,{args}) if ok then if r then return r else return false end else return {{err=r}} end"
        if op == "match":
            return f"local ok,r=pcall(string.match,{ls(s)},{ls(pat)}) if ok then if r then return r else return false end else return {{err=r}} end"
        if op == "gsub":
            rep = rng.choice(["X", "%0-%1", "", "[%1]"])
            limit = rng.choice([None, 0, 1, 2, -1, 10])
            args = f"{ls(s)},{ls(pat)},{ls(rep)}" + (f",{limit}" if limit is not None else "")
            return f"local ok,a,b=pcall(string.gsub,{args}) if ok then return {{a,b}} else return {{err=a}} end"
        if op == "gsubfunc":
            ret = rng.choice(["'R'", "'%1'", "1", "true", "false", "nil"])
            return f"local ok,a,b=pcall(string.gsub,{ls(s)},{ls(pat)},function(x) return {ret} end) if ok then return {{a,b}} else return {{err=a}} end"
        return f"local t={{}} for a,b in string.gmatch({ls(s)},{ls(pat)}) do t[#t+1]={{a,b}} end return t"
    if kind == 3:
        x = rng.choice([rng.randrange(-100000, 100000), rng.uniform(-1000, 1000),
                        rng.choice([0.0, 1e15, 1e-7, 2**53, 2**63, -2**63])])
        y = rng.choice([rng.randrange(-10, 10), 0, 1, 2, rng.uniform(-5, 5)])
        op = rng.choice(["+", "-", "*", "/", "%", "^"])
        expr = f"({repr(x)}) {op} ({repr(y)})"
        form = rng.randrange(3)
        if form == 0:
            return f"local ok,r=pcall(function() return {expr} end) if ok then return {{tostring(r),string.format('%.12g',r)}} else return {{err=r}} end"
        if form == 1:
            base = rng.choice([2, 8, 10, 16, 36])
            return f"local ok,r=pcall(tonumber,{ls(str(abs(x)))},{base}) return {{ok,tostring(r)}}"
        return f"local ok,r=pcall(math.floor,({repr(x)})/7) if ok then return tostring(r) else return {{err=r}} end"
    if kind == 4:
        vals = [rng.randrange(-100, 100) for _ in range(rng.randrange(1, 6))]
        op = rng.randrange(4)
        arr = "{" + ",".join(str(v) for v in vals) + "}"
        if op == 0:
            return f"local t={arr} table.insert(t,{rng.randrange(1,len(vals)+2)},{rng.randrange(-9,9)}) return t"
        if op == 1:
            return f"local t={arr} local a=table.remove(t,{rng.randrange(1,len(vals)+1)}) return {{a,t}}"
        if op == 2:
            return f"return table.concat({arr},{ls(rng.choice(['',',','-']))})"
        return f"return select('#',unpack({arr}))"
    if kind == 5:
        bitop = rng.choice(["band", "bor", "bxor", "bnot", "lshift", "rshift", "arshift", "rol", "ror", "bswap", "tobit", "tohex"])
        a = rng.randrange(-2**32, 2**32)
        if bitop in ("bnot", "bswap", "tobit"):
            return f"return bit.{bitop}({a})"
        if bitop == "tohex":
            return f"return bit.tohex({a},{rng.choice([0, 1, 4, 8, -8, -4, 16])})"
        return f"return bit.{bitop}({a},{rng.randrange(-40, 40)})"
    if kind == 6:
        obj = rng.choice(['[1,2,3]', '{"a":1}', '"hello\\nworld"', '123', '-1.5e2', '[]', '{}',
                          '{"k":{"k":2}}', '[1,null,3]', '[true,false,"x"]'])
        if rng.randrange(2):
            return f"local ok,r=pcall(cjson.decode,{ls(obj)}) if ok then return cjson.encode(r) else return {{err=r}} end"
        value = rng.choice(["{1,2,3}", "{a=1}", "{1,'a',true}", "{['x']=1}", "{['x']={2,3}}"])
        return f"local ok,r=pcall(cjson.encode,{value}) if ok then return r else return {{err=r}} end"
    if kind == 7:
        value = rng.choice([1, 0, -1, 127, -32, -33, 255, 256, -128, -129, 1.5, 0.1, True, False, "abc", ""])
        if value is True:
            lv = "true"
        elif value is False:
            lv = "false"
        elif isinstance(value, str):
            lv = ls(value)
        else:
            lv = repr(value)
        if rng.randrange(2):
            return f"local ok,p=pcall(cmsgpack.pack,{lv}) if ok then return p else return {{err=p}} end"
        data = rng.choice(["\\1", "\\192", "\\195", "\\161a", "\\145\\1", "\\129\\161a\\1", "bad", "\\204\\255"])
        return f"local ok,r=pcall(cmsgpack.unpack,{ls(data)}) if ok then return r else return {{err=r}} end"
    if kind == 8:
        fmt = rng.choice(["<i4", "<I2", ">h", ">H", "<f", "<d", "<b", "<B", "c2", "<i2", ">i4"])
        if fmt == "c2":
            return f"local ok,p=pcall(struct.pack,{ls(fmt)},'ab') return {{ok,p and p:len(),ok and p}}"
        if rng.randrange(2):
            x = rng.choice([rng.randrange(-1000, 1000), 1.5, -2.25])
            return f"local ok,p=pcall(struct.pack,{ls(fmt)},{repr(x)}) if ok then return p else return {{err=p}} end"
        return f"return struct.size({ls(fmt)})"
    if kind == 9:
        expr = rng.choice(["band(15,6)", "bor(8,3)", "bxor(12,5)", "lshift(1,3)", "rshift(-8,2)",
                           "arshift(-8,2)", "tohex(255,4)", "tobit(4294967295)"])
        return f"local ok,r=pcall(function() return bit.{expr} end) if ok then return tostring(r) else return {{err=r}} end"
    if kind == 10:
        number = rng.choice(["0", "-0.0", "1.5", "-2.5", "1e20", "1e-7", "2^53", "2^63",
                             "-2^63", "0/0", "1/0", "-1/0", "123456789012345"])
        return f"local ok,r=pcall(redis.call,'set',{ls('n'+key[-1])},{number}) if ok then return redis.call('get',{ls('n'+key[-1])}) else return {{err=r}} end"
    bad = rng.choice(["NaN", "inf", "+1", "01", "0x10", "-x", "1x", "tru", "[1,]", '{"a":1,}',
                      '"\\q"', '"\\ud800"', '"abc'])
    flag = rng.choice(["true", "false"])
    return f"cjson.decode_invalid_numbers({flag}) local ok,r=pcall(cjson.decode,{ls(bad)}) if ok then return r else return {{err=r}} end"


class Client:
    def __init__(self, host, port, timeout=10.0):
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.buf = bytearray()

    def send_all(self, data):
        self.sock.sendall(data)

    def close(self):
        self.sock.close()

    def _span(self, at):
        raw = self.buf
        tag = raw[at:at + 1]
        end = raw.index(b"\r\n", at) + 2
        if tag in (b"*", b"~", b">", b"%"):
            n = int(raw[at + 1:end - 2])
            if n < 0:
                return end
            for _ in range(n * (2 if tag == b"%" else 1)):
                end = self._span(end)
            return end
        if tag in (b"$", b"!", b"="):
            n = int(raw[at + 1:end - 2])
            return end if n < 0 else end + n + 2
        return end

    def read_reply(self):
        while True:
            try:
                end = self._span(0)
                out = bytes(self.buf[:end])
                del self.buf[:end]
                return out
            except (IndexError, ValueError):
                chunk = self.sock.recv(65536)
                if not chunk:
                    raise EOFError
                self.buf.extend(chunk)


def resp(*args):
    out = [f"*{len(args)}\r\n".encode()]
    for a in args:
        if isinstance(a, str):
            a = a.encode()
        out.append(f"${len(a)}\r\n".encode() + a + b"\r\n")
    return b"".join(out)


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_server(port, proc):
    deadline = time.time() + 10
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"server exited {proc.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.02)
    raise RuntimeError("server did not start")


def run_pair(pulse, redis, resp_ver, calls, seed):
    tmp = tempfile.mkdtemp(prefix="scripting-diff-")
    wd = os.path.join(tmp, "redis")
    os.makedirs(wd)
    procs = []
    try:
        pp = free_port()
        rp = free_port()
        procs.append(subprocess.Popen([pulse, "--host", "127.0.0.1", "--port", str(pp)],
                                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        procs.append(subprocess.Popen([redis, "--bind", "127.0.0.1", "--port", str(rp), "--save", "",
                                       "--appendonly", "no", "--dir", wd, "--loglevel", "warning"],
                                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        wait_server(pp, procs[0])
        wait_server(rp, procs[1])
        pc, rc = Client("127.0.0.1", pp), Client("127.0.0.1", rp)
        if resp_ver == 3:
            for c in (pc, rc):
                c.send_all(resp("HELLO", "3"))
                if not c.read_reply().startswith(b"%"):
                    raise RuntimeError("HELLO 3 failed")
        rng = random.Random(seed)
        diffs = 0
        for i in range(calls):
            src = gen_script(rng, i)
            req = resp("EVAL", src, "0")
            pc.send_all(req)
            rc.send_all(req)
            a, b = pc.read_reply(), rc.read_reply()
            if a != b:
                diffs += 1
                print(f"DIFF resp{resp_ver} #{i}: {src}")
                print(f"  pulse: {a[:300]!r}")
                print(f"  redis: {b[:300]!r}")
                if diffs >= 20:
                    break
        pc.close()
        rc.close()
        return diffs
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=2)
            except Exception:
                p.kill()
        shutil.rmtree(tmp, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--pulse", default="./pulse")
    ap.add_argument("--calls", type=int, default=20000)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--resp", choices=["2", "3", "both"], default="both")
    args = ap.parse_args()
    redis8 = os.environ.get("REDIS8") or os.path.expanduser("~/.local/opt/pulse-tools/redis-8.12.2")
    redis = os.path.join(redis8, "redis-server")
    pulse = os.path.abspath(args.pulse)
    versions = [2, 3] if args.resp == "both" else [int(args.resp)]
    total = 0
    for v in versions:
        diffs = run_pair(pulse, redis, v, args.calls, args.seed)
        print(f"scripting_diff RESP{v}: {args.calls - diffs}/{args.calls} same", flush=True)
        total += diffs
    return 0 if total == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
