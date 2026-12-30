#!/usr/bin/env python3
"""Compare the whole public surface of Pulse with Redis 8.12.2.

Checks every command and subcommand in COMMAND DOCS and COMMAND INFO (arity,
flags, ACL categories, key specs, arguments), every CONFIG parameter, every
INFO field, and every ACL category and its command members.

Usage: python3 tests/surface.py --pulse ./pulse [--verbose]
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
COMPAT = os.path.join(HERE, "compat")
if COMPAT not in sys.path:
    sys.path.insert(0, COMPAT)

import harness  # noqa: E402
from harness import Client, ServerProc, parse_resp, resp  # noqa: E402


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--pulse", required=True, metavar="BINARY")
    p.add_argument("--redis", default=None, metavar="BINARY",
                   help="redis-server 8.12.2 (default: $REDIS8/redis-server)")
    p.add_argument("--verbose", action="store_true",
                   help="print every difference, not only the counts")
    return p.parse_args(argv)


def find_redis(binary):
    if binary:
        return binary
    root = os.environ.get("REDIS8")
    if not root:
        for d in ("~/.local/opt/pulse-tools/redis-8.12.2-jemalloc",
                  "~/.local/opt/pulse-tools/redis-8.12.2"):
            root = os.path.expanduser(d)
            if os.path.isdir(root):
                break
    path = os.path.join(root or "", "redis-server")
    if not os.path.isfile(path):
        raise SystemExit("redis-server 8.12.2 not found; set $REDIS8 or --redis")
    return path


def to_py(node):
    tag, val = node
    if tag == b"%":
        out = {}
        for k, v in (val or []):
            k = to_py(k)
            if isinstance(k, bytes):
                k = text(k)
            out[k] = to_py(v)
        return out
    if tag in (b"*", b"~", b">"):
        return [to_py(x) for x in (val or [])]
    if tag in (b"$", b"!", b"=", b"+", b"-", b"(", b"#"):
        return val
    if tag == b",":
        return val
    if tag == b":":
        return val
    if tag == b"_":
        return None
    return val


def text(value):
    if isinstance(value, bytes):
        return value.decode("utf-8", "replace")
    return str(value)


def command(conn, *args):
    conn.send_raw(resp(*args))
    return to_py(parse_resp(conn.read_reply(timeout=3.0)))


class SurfaceServer:
    def __init__(self, kind, binary, directory, extra_args=()):
        self.proc = ServerProc(kind, binary, directory, extra_args=list(extra_args))
        self.proc.start()

    @property
    def host(self):
        return self.proc.host

    @property
    def port(self):
        return self.proc.port

    def close(self):
        self.proc.stop()


def flatten_docs(docs):
    out = {}
    for top, doc in docs.items():
        out[top] = doc
        for sub, sdoc in (doc.get("subcommands") or {}).items():
            out[sub] = sdoc
    return out


def canon_value(v):
    if isinstance(v, dict):
        return {k: canon_value(x) for k, x in sorted(v.items(), key=lambda p: repr(p[0]))}
    if isinstance(v, list):
        return [canon_value(x) for x in v]
    if isinstance(v, bytes):
        return v
    return v


def canon_info_entry(entry):
    if entry is None:
        return None
    e = [canon_value(x) for x in entry]
    if len(e) > 9 and isinstance(e[9], list):
        # Subcommand order in COMMAND INFO is not specified.
        e[9] = sorted(e[9], key=lambda x: repr(x[0]).lower() if x else "")
    return e


def config_dict(conn):
    raw = to_py(parse_resp(command_raw(conn, "CONFIG", "GET", "*")))
    if isinstance(raw, dict):
        return {text(k): text(v) for k, v in raw.items()}
    out = {}
    if isinstance(raw, list):
        for i in range(0, len(raw), 2):
            if i + 1 < len(raw):
                out[text(raw[i])] = text(raw[i + 1])
    return out


def command_raw(conn, *args):
    conn.send_raw(resp(*args))
    return conn.read_reply(timeout=3.0)


def parse_info(raw):
    body = raw[0][1] if isinstance(raw, tuple) else raw
    if isinstance(body, bytes):
        body = body.decode("utf-8", "replace")
    sections = {}
    sec = ""
    for line in body.splitlines():
        if line.startswith("#"):
            sec = line.lstrip("# ").strip().lower()
            sections.setdefault(sec, {})
        elif ":" in line:
            k, v = line.split(":", 1)
            sections.setdefault(sec, {})[k] = v
    return sections


def acl_categories(conn):
    raw = command_raw(conn, "ACL", "CAT")
    parsed = to_py(parse_resp(raw))
    return [text(x) for x in (parsed or [])]


def acl_category(conn, cat):
    parsed = to_py(parse_resp(command_raw(conn, "ACL", "CAT", cat)))
    return {text(x) for x in (parsed or [])}


def main(argv=None):
    args = parse_args(argv)
    args.pulse = os.path.abspath(args.pulse)  # servers start in their own directory
    redis_bin = find_redis(args.redis)
    root = tempfile.mkdtemp(prefix="pulse-surface-")
    target = reference = None
    tc3 = rc3 = tc = rc = None
    rows = []
    problems = []

    def add_area(name, total_ref, same, different, missing, extra=0, detail=None):
        rows.append((name, total_ref, same, different, missing, extra))
        if different or missing or extra:
            if args.verbose and detail:
                for line in detail[:40]:
                    print(line)
            # port and dir are per-instance and expected to differ.
            problems.append((name, different, missing, extra))

    try:
        target = SurfaceServer("pulse", args.pulse, os.path.join(root, "target"))
        reference = SurfaceServer("redis", redis_bin, os.path.join(root, "reference"),
                                 extra_args=["--loglevel", "notice"])
        tc3 = harness.open_client(target.host, target.port, 3, timeout=3.0, side="target")
        rc3 = harness.open_client(reference.host, reference.port, 3, timeout=3.0, side="reference")
        tc = Client(target.host, target.port, timeout=3.0)
        rc = Client(reference.host, reference.port, timeout=3.0)

        # ---- COMMAND DOCS -------------------------------------------------
        tdocs = to_py(parse_resp(command_raw(tc3, "COMMAND", "DOCS")))
        rdocs = to_py(parse_resp(command_raw(rc3, "COMMAND", "DOCS")))
        tdocs = {text(k): v for k, v in tdocs.items()}
        rdocs = {text(k): v for k, v in rdocs.items()}
        tflat = flatten_docs(tdocs)
        rflat = flatten_docs(rdocs)
        only_ref = sorted(set(rflat) - set(tflat))
        only_tgt = sorted(set(tflat) - set(rflat))
        same = 0
        diff = []
        for name in sorted(set(tflat) & set(rflat)):
            if canon_value(tflat[name]) == canon_value(rflat[name]):
                same += 1
            else:
                diff.append(f"COMMAND DOCS differs: {name}")
        add_area("COMMAND DOCS entries", len(rflat), same, len(diff), len(only_ref),
                 len(only_tgt), diff + [f"missing command docs: {x}" for x in only_ref] +
                 [f"extra command docs: {x}" for x in only_tgt])

        # ---- COMMAND INFO: arity, flags, ACL categories, key specs ---------
        names = sorted(set(rflat) | set(tflat))
        tinfo_raw = to_py(parse_resp(command_raw(tc3, "COMMAND", "INFO", *names)))
        rinfo_raw = to_py(parse_resp(command_raw(rc3, "COMMAND", "INFO", *names)))
        tinfo = {text(e[0]): canon_info_entry(e) for e in tinfo_raw if e is not None}
        rinfo = {text(e[0]): canon_info_entry(e) for e in rinfo_raw if e is not None}
        info_same = 0
        info_diff = []
        for name in names:
            te = tinfo.get(name)
            re = rinfo.get(name)
            if te is None and re is not None:
                continue
            if te is not None and re is None:
                info_diff.append(f"extra command info: {name}")
                continue
            if te == re:
                info_same += 1
            else:
                info_diff.append(f"COMMAND INFO differs: {name}")
        add_area("COMMAND INFO entries", len(names), info_same, len(info_diff),
                 len([n for n in names if n not in tinfo and n in rinfo]), 0, info_diff)

        def field_area(label, index, names):
            same = 0
            d = []
            miss = extra = 0
            for name in names:
                te = tinfo.get(name)
                re = rinfo.get(name)
                if te is None or re is None:
                    if re is not None:
                        miss += 1
                    else:
                        extra += 1
                    continue
                if te[index] == re[index]:
                    same += 1
                else:
                    d.append(f"{label} differs: {name}: {re[index]!r} vs {te[index]!r}")
            add_area(label, len(names), same, len(d), miss, extra, d)

        field_area("COMMAND flags", 2, names)
        field_area("COMMAND ACL categories", 6, names)

        # ---- CONFIG --------------------------------------------------------
        tconf = config_dict(tc3)
        rconf = config_dict(rc3)
        # Whether the reference has these two depends on how it was built.
        if "repl-compression" not in rconf:
            for name in ("repl-compression", "repl-compression-max-latency"):
                tconf.pop(name, None)
        only_ref = sorted(set(rconf) - set(tconf))
        only_tgt = sorted(set(tconf) - set(rconf))
        same = []
        diff = []
        instance = {"port", "dir"}
        for k in sorted(set(tconf) & set(rconf)):
            if tconf[k] == rconf[k]:
                same.append(k)
            elif k in instance:
                diff.append(f"CONFIG differs (instance-specific): {k}: {rconf[k]} vs {tconf[k]}")
            else:
                diff.append(f"CONFIG differs: {k}: {rconf[k]!r} vs {tconf[k]!r}")
        real_diff = [x for x in diff if "(instance-specific)" not in x]
        add_area("CONFIG parameters", len(rconf | tconf), len(same), len(real_diff),
                 len(only_ref), len(only_tgt),
                 [x for x in diff if "(instance-specific)" in x] +
                 [f"missing config: {x}" for x in only_ref] +
                 [f"extra config: {x}" for x in only_tgt])

        # ---- INFO fields ---------------------------------------------------
        for conn in (rc, tc):
            command_raw(conn, "CONFIG", "RESETSTAT")
            command_raw(conn, "PING")
            command_raw(conn, "SET", "surface-key", "surface-value")
            command_raw(conn, "GET", "surface-key")
        tinfo_fields = parse_info(command_raw(tc, "INFO", "ALL"))
        rinfo_fields = parse_info(command_raw(rc, "INFO", "ALL"))
        # commandstats/errorstats/latencystats entries depend on the commands
        # just run, including INFO itself; compare their field names too, but
        # ignore the INFO command's own stat entry if the two servers record
        # it at different moments.
        flat_t = {}
        flat_r = {}
        for sec in set(tinfo_fields) | set(rinfo_fields):
            for k in tinfo_fields.get(sec, {}):
                flat_t[f"{sec}:{k}"] = sec
            for k in rinfo_fields.get(sec, {}):
                flat_r[f"{sec}:{k}"] = sec
        ignore_prefix = ("commandstats:cmdstat_info", "latencystats:latency_percentiles_usec_info")
        for pre in ignore_prefix:
            flat_t.pop(pre, None)
            flat_r.pop(pre, None)
        only_ref = sorted(set(flat_r) - set(flat_t))
        only_tgt = sorted(set(flat_t) - set(flat_r))
        same_fields = sorted(set(flat_r) & set(flat_t))
        add_area("INFO fields", len(flat_r), len(same_fields), 0,
                 len(only_ref), len(only_tgt),
                 [f"missing INFO field: {x}" for x in only_ref] +
                 [f"extra INFO field: {x}" for x in only_tgt])

        # ---- ACL categories and their command members ----------------------
        tcats = acl_categories(tc3)
        rcats = acl_categories(rc3)
        only_ref = sorted(set(rcats) - set(tcats))
        only_tgt = sorted(set(tcats) - set(rcats))
        same_cats = sorted(set(rcats) & set(tcats))
        add_area("ACL categories", len(rcats), len(same_cats), 0,
                 len(only_ref), len(only_tgt),
                 [f"missing ACL category: {x}" for x in only_ref] +
                 [f"extra ACL category: {x}" for x in only_tgt])
        member_same = 0
        member_diff = []
        member_count = 0
        for cat in same_cats:
            tm = acl_category(tc3, cat)
            rm = acl_category(rc3, cat)
            member_count += len(rm)
            if tm == rm:
                member_same += 1
            else:
                member_diff.append(f"ACL CAT {cat} differs: missing {sorted(rm - tm)} extra {sorted(tm - rm)}")
        add_area("ACL category memberships", len(same_cats), member_same,
                 len(member_diff), 0, 0, member_diff)

    finally:
        for conn in (tc3, rc3, tc, rc):
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
        for srv in (target, reference):
            if srv is not None:
                try:
                    srv.close()
                except Exception:
                    pass
        shutil.rmtree(root, ignore_errors=True)

    print(f"{'Area':<30} {'ref':>6} {'same':>6} {'diff':>6} {'miss':>6} {'extra':>6}")
    for name, total, same, different, missing, extra in rows:
        print(f"{name:<30} {total:>6} {same:>6} {different:>6} {missing:>6} {extra:>6}")
    # ACL CAT order is unspecified, so only its membership was compared.
    if problems:
        for name, diff, miss, extra in problems:
            print(f"FAIL {name}: {diff} different, {miss} missing, {extra} extra")
        return 1
    print("SURFACE PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
