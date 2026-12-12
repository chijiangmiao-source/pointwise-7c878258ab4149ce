"""End-to-end constraint verification at the problem's required scale.

Builds 1.5M samples (>=250k of one kind, coordinates up to +-1e9) covering
both a dense cluster and a sparse wide field, runs 100k scattered
move/take/return operations, then in fresh processes verifies:
  * 100 cold nearest queries, each an independent open->result, reading
    <= 1 MiB of data files per query (measured via pagemap page faults)
  * peak RSS <= 96 MiB
  * two workstations take samples concurrently with no double-allocation
  * a hard kill mid-work and mid-compact both reopen to a consistent store
  * token lookups preserve verdicts; idempotency and conflicts hold
"""
import json
import os
import random
import resource
import shutil
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)

N_SAMPLES = 1_500_000
BIG_KIND = 1
BIG_KIND_TARGET = 300_000
N_OPS = 100_000
RSS_LIMIT = 96 * 1024 * 1024
IO_LIMIT = 1024 * 1024
COLD_QUERIES = 100


def rss_now():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024


def build_store(path, rng):
    from sample_walk import open_store
    t0 = time.time()
    st = open_store(path)
    ids = list(range(N_SAMPLES))
    rng.shuffle(ids)
    batch = {}
    BATCH = 25_000
    for i, sid in enumerate(ids):
        if i < BIG_KIND_TARGET:
            # dense distribution: tight 2 km box, all the same kind
            batch[sid] = (BIG_KIND, rng.randint(-1000, 1000),
                          rng.randint(-1000, 1000))
        else:
            # sparse distribution: full +-1e9 field, several kinds
            batch[sid] = (rng.randrange(2, 12),
                          rng.randint(-10**9, 10**9),
                          rng.randint(-10**9, 10**9))
        if len(batch) >= BATCH:
            st.apply(batch)
            batch = {}
    if batch:
        st.apply(batch)
    st.compact()
    st.close()
    print(f"[build] {N_SAMPLES} samples ({BIG_KIND_TARGET} dense kind "
          f"{BIG_KIND}, rest sparse) in {time.time()-t0:.1f}s, peak RSS "
          f"{rss_now()/1048576:.1f} MiB", flush=True)


def run_ops(path, rng, n_ops=N_OPS, kill_at=None, compact_at=None,
            token_prefix="req"):
    """Scattered move/take/return.  Hard-exits at kill_at (power loss)."""
    from sample_walk import open_store
    st = open_store(path)
    t0 = time.time()
    token_seq = 0
    active = []
    returns = takes = moves = 0
    for step in range(n_ops):
        r = rng.random()
        if r < 0.5 and active:
            tok = active.pop(rng.randrange(len(active)))
            st.return_sample(tok)
            returns += 1
        elif r < 0.8:
            token_seq += 1
            tok = f"{token_prefix}-{token_seq}"
            if rng.random() < 0.5:
                kind, x, y = BIG_KIND, rng.randint(-1000, 1000), rng.randint(-1000, 1000)
            else:
                kind = rng.randrange(2, 12)
                x = rng.randint(-10**9, 10**9)
                y = rng.randint(-10**9, 10**9)
            sid = st.take(tok, kind, x, y)
            if sid is not None:
                active.append(tok)
            takes += 1
        else:
            ch = {}
            for _ in range(rng.randint(1, 3)):
                sid = rng.randrange(N_SAMPLES)
                if rng.random() < 0.1:
                    ch[sid] = None
                else:
                    ch[sid] = (rng.randrange(1, 12),
                               rng.randint(-10**9, 10**9),
                               rng.randint(-10**9, 10**9))
            try:
                st.apply(ch)
                moves += 1
            except ValueError:
                pass
        if compact_at is not None and step == compact_at:
            print("[ops] hard-killing during compact()", flush=True)
            # run compact in this process then kill without close: the kill
            # is driven by the helper via os._exit right after
            st.compact()
            os._exit(7)
        if kill_at is not None and step == kill_at:
            print("[ops] hard-killing mid writes", flush=True)
            os._exit(7)
    st.compact()
    with open(os.path.join(path, "ops_summary.json"), "w") as f:
        json.dump({"takes": takes, "returns": returns, "moves": moves,
                   "active": len(active), "tokens": token_seq}, f)
    st.close()
    print(f"[ops] {n_ops} ops in {time.time()-t0:.1f}s, peak RSS "
          f"{rss_now()/1048576:.1f} MiB; takes={takes} returns={returns} "
          f"moves={moves} active={len(active)}", flush=True)


def cold_queries(path, rng):
    """100 independent open->result processes; assert <=1 MiB data reads."""
    helper = os.path.join(HERE, "_cold_helper.py")
    worst = 0
    max_rss = 0
    sids = []
    for i in range(COLD_QUERIES):
        if i % 2 == 0:
            spec = {"path": path, "kind": BIG_KIND,
                    "x": rng.randint(-1000, 1000),
                    "y": rng.randint(-1000, 1000)}
            dist = "dense"
        else:
            spec = {"path": path, "kind": rng.randrange(2, 12),
                    "x": rng.randint(-10**9, 10**9),
                    "y": rng.randint(-10**9, 10**9)}
            dist = "sparse"
        spec_file = os.path.join(os.path.dirname(path), f"cold_{i}.json")
        with open(spec_file, "w") as f:
            json.dump(spec, f)
        proc = subprocess.run([sys.executable, "-B", helper, spec_file],
                              capture_output=True, text=True)
        if proc.returncode != 0:
            print(proc.stdout, proc.stderr)
            raise SystemExit("cold helper failed")
        res = json.loads(proc.stdout)
        worst = max(worst, res["open_to_result_bytes"])
        max_rss = max(max_rss, res["peak_rss"])
        sids.append((dist, res["sid"], res["open_to_result_bytes"]))
        os.unlink(spec_file)
    dense = [s for s in sids if s[0] == "dense"]
    sparse = [s for s in sids if s[0] == "sparse"]
    print(f"[cold] {COLD_QUERIES} independent open->result queries; "
          f"worst data read {worst/1024:.1f} KiB ({worst} B), peak RSS "
          f"{max_rss/1048576:.1f} MiB", flush=True)
    print(f"       dense returned {sum(1 for d in dense if d[1] is not None)} "
          f"non-null, sparse {sum(1 for s in sparse if s[1] is not None)} non-null",
          flush=True)
    assert worst <= IO_LIMIT, f"cold read {worst} > 1 MiB"
    assert max_rss <= RSS_LIMIT, f"RSS {max_rss} > 96 MiB"


def concurrency(path):
    helper = os.path.join(HERE, "_concurrent_helper.py")
    proc = subprocess.run([sys.executable, "-B", helper, path],
                          capture_output=True, text=True)
    if proc.returncode != 0:
        print(proc.stdout, proc.stderr)
        raise SystemExit("concurrency helper failed")
    res = json.loads(proc.stdout)
    a, b = set(res["a"]), set(res["b"])
    assert not (a & b), "same sample allocated to both workstations"
    assert len(a) == res["n"] and len(b) == res["n"], "a station lost allocations"
    print(f"[concurrent] two independent processes each took {res['n']} "
          f"samples, zero overlap", flush=True)


def recovery(path, label):
    helper = os.path.join(HERE, "_recovery_helper.py")
    proc = subprocess.run([sys.executable, "-B", helper, path],
                          capture_output=True, text=True)
    if proc.returncode != 0:
        print(proc.stdout, proc.stderr)
        raise SystemExit(f"recovery ({label}) failed")
    res = json.loads(proc.stdout)
    assert res["ok"] is True
    print(f"[recovery:{label}] {res['held']} held stay unavailable, "
          f"{res['verified_tokens']} token records intact, torn WAL discarded",
          flush=True)


def hard_kill_demo(base_path, rng, compact=False):
    kill_path = base_path + ("-killcompact" if compact else "-killwrite")
    shutil.copytree(base_path, kill_path)
    if compact:
        # true mid-compact SIGKILL via a watchdog thread inside the helper
        args = [sys.executable, "-B",
                os.path.join(HERE, "_crash_compact.py"), kill_path]
    else:
        args = [sys.executable, "-B", os.path.abspath(__file__),
                "--kill-worker", kill_path]
    p = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    out, err = p.communicate()
    # SIGKILL -> -9, os._exit(7) for the write-phase kill; both are hard stops
    assert p.returncode in (7, -9), (p.returncode, err.decode()[:500])
    recovery(kill_path, "compact" if compact else "writes")
    shutil.rmtree(kill_path, ignore_errors=True)


def main():
    rng = random.Random(20261212)
    root = tempfile.mkdtemp(prefix="sw_scale_")
    path = os.path.join(root, "store")
    try:
        build_store(path, rng)
        run_ops(path, rng)
        cold_queries(path, random.Random(424242))
        concurrency(path)
        hard_kill_demo(path, rng, compact=False)
        hard_kill_demo(path, rng, compact=True)
        print("\nALL SCALE CHECKS PASSED", flush=True)
    finally:
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--kill-worker":
        run_ops(sys.argv[2], random.Random(777), n_ops=N_OPS // 2,
                kill_at=N_OPS // 4, token_prefix="killwrite")
    elif len(sys.argv) == 3 and sys.argv[1] == "--kill-compact":
        run_ops(sys.argv[2], random.Random(777), n_ops=N_OPS // 2,
                compact_at=N_OPS // 4, token_prefix="killcompact")
    else:
        main()
