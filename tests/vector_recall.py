#!/usr/bin/env python3
"""Recall and speed of Pulse vector sets next to Redis on the same data.

Covers uniform, 100-cluster, near-duplicate and remove/reinsert data, 128 and
768 dimensions, Q8/NOQUANT/BIN, EF 16..512.  Run with:
  python3 tests/vector_recall.py --pulse ./pulse --cpu 6 --client-cpu 7
"""
import argparse, json, math, os, random, shutil, socket, struct, subprocess, sys, tempfile, time

def resp(*args):
    out = [b"*%d\r\n" % len(args)]
    for a in args:
        if isinstance(a, str): a = a.encode()
        elif not isinstance(a, bytes): a = str(a).encode()
        out.append(b"$%d\r\n" % len(a)); out.append(a); out.append(b"\r\n")
    return b"".join(out)

class Conn:
    def __init__(self, port, timeout=120):
        self.s = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.buf = bytearray()
    def send(self, data): self.s.sendall(data)
    def line(self):
        while b"\r\n" not in self.buf:
            d = self.s.recv(65536)
            if not d: raise EOFError
            self.buf += d
        i = self.buf.index(b"\r\n"); line = bytes(self.buf[:i]); del self.buf[:i+2]
        return line
    def readn(self, n):
        while len(self.buf) < n + 2:
            d = self.s.recv(65536)
            if not d: raise EOFError
            self.buf += d
        out = bytes(self.buf[:n]); del self.buf[:n+2]
        return out
    def read(self):
        l = self.line(); t = l[:1]; p = l[1:]
        if t in b"+-:":
            if t == b"-": raise RuntimeError(l.decode("latin1"))
            return l
        if t == b"$":
            n = int(p)
            if n < 0: return None
            return self.readn(n)
        if t in b"*~>":
            n = int(p)
            if n < 0: return None
            return [self.read() for _ in range(n)]
        if t == b"%":
            n = int(p); return [self.read() for _ in range(2 * n)]
        if t == b"_": return None
        if t in b",#": return l
        raise RuntimeError("bad reply " + repr(l))
    def cmd(self, *args):
        self.send(resp(*args)); return self.read()
    def close(self): self.s.close()

def wait_ready(port, proc):
    end = time.monotonic() + 10
    while time.monotonic() < end:
        if proc.poll() is not None: raise RuntimeError("server exited")
        try:
            c = Conn(port); c.cmd("PING"); return c
        except Exception:
            time.sleep(0.03)
    raise RuntimeError("server did not start")

def gauss_vec(rng, dim):
    return [rng.gauss(0.0, 1.0) for _ in range(dim)]

def blobs(vs):
    dim = len(vs[0])
    return [struct.pack("<%df" % dim, *v) for v in vs]

def make_data(kind, dim, n, nq, seed):
    rng = random.Random(seed * 100003 + dim * 7 + len(kind))
    if kind == "uniform":
        pts = [gauss_vec(rng, dim) for _ in range(n)]
        q = [gauss_vec(rng, dim) for _ in range(nq)]
        ops = []
    elif kind == "clustered":
        centers = [gauss_vec(rng, dim) for _ in range(100)]
        def around(c, noise):
            return [c[j] + rng.gauss(0.0, noise) for j in range(dim)]
        pts = [around(centers[i % 100], 0.2) for i in range(n)]
        q = [around(centers[rng.randrange(100)], 0.2) for _ in range(nq)]
        ops = []
    elif kind == "neardup":
        bases = [gauss_vec(rng, dim) for _ in range(max(10, n // 25))]
        def near(b):
            return [b[j] + rng.gauss(0.0, 0.01) for j in range(dim)]
        pts = []
        for i in range(n):
            if rng.random() < 0.8: pts.append(near(bases[i % len(bases)]))
            else: pts.append(gauss_vec(rng, dim))
        q = []
        for _ in range(nq):
            if rng.random() < 0.8: q.append(near(bases[rng.randrange(len(bases))]))
            else: q.append(gauss_vec(rng, dim))
        ops = []
    elif kind == "removals":
        pts = [gauss_vec(rng, dim) for _ in range(n)]
        q = [gauss_vec(rng, dim) for _ in range(nq)]
        drop = sorted(rng.sample(range(n), n // 2))
        add = blobs([gauss_vec(rng, dim) for _ in range(n // 4)])
        ops = [drop, add]
    else:
        raise ValueError(kind)
    return blobs(pts), blobs(q), ops

def split_blobs(bl):
    dim = len(bl[0]) // 4
    return [list(struct.unpack("<%df" % dim, b)) for b in bl]

def build(c, key, data, blob_list, quant, m, ef):
    # data: point blobs; ops: [[drop indices],[add blobs]]
    n = len(blob_list)
    t0 = time.perf_counter()
    for start in range(0, n, 100):
        part = [resp("VADD", key, "FP32", blob_list[i], "e%d" % i, quant, "M", str(m), "EF", str(ef))
                for i in range(start, min(n, start + 100))]
        c.send(b"".join(part))
        for _ in part:
            r = c.read()
            if not isinstance(r, bytes) or r[:1] == b"-": raise RuntimeError("VADD failed: %r" % (r,))
    if data:
        drop, add = data
        for start in range(0, len(drop), 100):
            part = [resp("VREM", key, "e%d" % i) for i in drop[start:start + 100]]
            c.send(b"".join(part))
            for _ in part: c.read()
        for i, b in enumerate(add):
            r = c.cmd("VADD", key, "FP32", b, "r%d" % i, quant, "M", str(m), "EF", str(ef))
            if not isinstance(r, bytes) or r[:1] == b"-": raise RuntimeError("VADD failed")
    return time.perf_counter() - t0

def recall_and_times(c, key, truth_names, qblobs, ef):
    hit = 0
    t0 = time.perf_counter()
    for q in qblobs:
        r = c.cmd("VSIM", key, "FP32", q, "COUNT", "10", "EF", str(ef), "NOTHREAD")
        hit += len(set(r) & truth_names) if isinstance(r, list) else 0
    return hit / (10.0 * len(qblobs)), time.perf_counter() - t0

def truth_names(c, key, qblobs):
    out = []   # per query set
    scores = []
    t0 = time.perf_counter()
    for q in qblobs:
        r = c.cmd("VSIM", key, "FP32", q, "TRUTH", "COUNT", "10", "WITHSCORES", "NOTHREAD")
        if isinstance(r, list):
            out.append(set(r[0::2]))
            scores.append(tuple(round(float(v), 5) for v in r[1::2]))
        else:
            out.append(set())
            scores.append(())
    return out, scores, time.perf_counter() - t0

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pulse", default="./pulse")
    ap.add_argument("--redis", default=os.environ.get("REDIS_SERVER", ""))
    ap.add_argument("--datasets", default="uniform,clustered,neardup,removals")
    ap.add_argument("--dims", default="128,768")
    ap.add_argument("--quants", default="Q8,NOQUANT,BIN")
    ap.add_argument("--efs", default="16,32,64,128,256,512")
    ap.add_argument("--n", type=int, default=0, help="points per set (default: 1000 for 128, 500 for 768)")
    ap.add_argument("--queries", type=int, default=30)
    ap.add_argument("--seed", type=int, default=20261230)
    ap.add_argument("--m", type=int, default=16)
    ap.add_argument("--build-ef", type=int, default=200)
    ap.add_argument("--cpu", type=int, default=-1)
    ap.add_argument("--client-cpu", type=int, default=-1)
    ap.add_argument("--base-port", type=int, default=18800)
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--keep", action="store_true", help="keep server files")
    args = ap.parse_args()
    redis = args.redis or shutil.which("redis-server") or os.path.expanduser("~/.local/opt/pulse-tools/redis-8.12.2-jemalloc/redis-server")
    pulse = os.path.abspath(args.pulse)
    if args.client_cpu >= 0:
        try: os.sched_setaffinity(0, {args.client_cpu})
        except Exception: pass
    root = tempfile.mkdtemp(prefix="vec-rec-")
    procs = []
    try:
        def launch(binp, port, name, extra):
            d = os.path.join(root, name); os.makedirs(d, exist_ok=True)
            cmd = ["taskset", "-c", str(args.cpu), binp, "--port", str(port), "--save", "", "--dir", d] + extra if args.cpu >= 0 else [binp, "--port", str(port), "--save", "", "--dir", d] + extra
            out = open(os.path.join(d, "out"), "w")
            p = subprocess.Popen(cmd, stdout=out, stderr=out); procs.append((p, out))
            return wait_ready(port, p)
        rport = args.base_port; pport = args.base_port + 1
        R = launch(redis, rport, "redis", ["--appendonly", "no"])
        P = launch(pulse, pport, "pulse", [])
        dims = [int(x) for x in args.dims.split(",")]
        quants = args.quants.split(",")
        datasets = args.datasets.split(",")
        efs = [int(x) for x in args.efs.split(",")]
        rows = []
        for dim in dims:
            n = args.n or (1000 if dim <= 128 else 500)
            for kind in datasets:
                pts, qs, ops = make_data(kind, dim, n, args.queries, args.seed)
                for quant in quants:
                    R.cmd("DEL", "v"); P.cmd("DEL", "v")
                    bR = build(R, "v", ops, pts, quant, args.m, args.build_ef)
                    bP = build(P, "v", ops, pts, quant, args.m, args.build_ef)
                    truth, truth_scores, tR_truth = truth_names(R, "v", qs)
                    ptruth, ptruth_scores, _ = truth_names(P, "v", qs)
                    truth_scores_agree = sum(1 for a, b in zip(truth_scores, ptruth_scores) if a == b) / max(1, len(truth))
                    truth_ids_agree = sum(1 for a, b in zip(truth, ptruth) if a == b) / max(1, len(truth))
                    for ef in efs:
                        recR = 0.0; recP = 0.0
                        tR = 0.0; tP = 0.0
                        for qi, q in enumerate(qs):
                            t0 = time.perf_counter()
                            rr = R.cmd("VSIM", "v", "FP32", q, "COUNT", "10", "EF", str(ef), "NOTHREAD")
                            tR += time.perf_counter() - t0
                            t0 = time.perf_counter()
                            rp = P.cmd("VSIM", "v", "FP32", q, "COUNT", "10", "EF", str(ef), "NOTHREAD")
                            tP += time.perf_counter() - t0
                            recR += len(set(rr) & truth[qi]) if isinstance(rr, list) else 0
                            recP += len(set(rp) & ptruth[qi]) if isinstance(rp, list) else 0
                        recR /= 10.0 * len(qs); recP /= 10.0 * len(qs)
                        row = {"dataset": kind, "dim": dim, "quant": quant, "ef": ef, "n": n,
                               "recall_redis": round(recR, 4), "recall_pulse": round(recP, 4),
                               "vadd_redis_s": round(bR, 4), "vadd_pulse_s": round(bP, 4),
                               "vsim_redis_ms": round(tR * 1000.0 / len(qs), 3),
                               "vsim_pulse_ms": round(tP * 1000.0 / len(qs), 3),
                               "truth_redis_ms": round(tR_truth * 1000.0 / len(qs), 3),
                               "truth_agree": round(truth_scores_agree, 3),
                               "truth_ids": round(truth_ids_agree, 3)}
                        rows.append(row)
                        print(" ".join(f"{k}={row[k]}" for k in ("dataset", "dim", "quant", "ef", "recall_redis", "recall_pulse", "vadd_redis_s", "vadd_pulse_s", "vsim_redis_ms", "vsim_pulse_ms", "truth_redis_ms", "truth_agree", "truth_ids")), flush=True)
        if args.json:
            path = os.path.join(root, "results.json")
            with open(path, "w") as f: json.dump(rows, f)
            dest = os.path.join(os.getcwd(), "vector_recall_results.json")
            if args.keep: shutil.copy(path, dest); print("wrote", dest)
    finally:
        for p, out in procs:
            p.terminate()
            try: p.wait(timeout=2)
            except Exception: p.kill()
            out.close()
        if not args.keep: shutil.rmtree(root, ignore_errors=True)

if __name__ == "__main__":
    main()
