"""Full-scale build + steady-state memory/latency probe (not a correctness test)."""
import os
import random
import resource
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sample_walk import open_store
from sample_walk._iometer import mapping_bases, resident_pages


def rss_mib():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024 / 1048576


def main(n_samples=1_500_000, dense_n=300_000):
    rng = random.Random(20261212)
    d = tempfile.mkdtemp(prefix="sw_probe_")
    st = open_store(d)
    t0 = time.time()
    last = t0
    BATCH = 25_000
    batch = {}
    for sid in range(n_samples):
        if sid < dense_n:
            batch[sid] = (1, rng.randint(-1000, 1000), rng.randint(-1000, 1000))
        else:
            batch[sid] = (rng.randrange(2, 12),
                          rng.randint(-10**9, 10**9),
                          rng.randint(-10**9, 10**9))
        if len(batch) >= BATCH:
            st.apply(batch)
            batch = {}
            if sid % 250_000 < BATCH:
                now = time.time()
                print(f"  loaded {sid+1:>9,}  t={now-t0:6.1f}s  "
                      f"(+{now-last:5.1f}s)  RSS={rss_mib():5.1f} MiB", flush=True)
                last = now
    if batch:
        st.apply(batch)
    t1 = time.time()
    print(f"all applied in {t1-t0:.1f}s, RSS {rss_mib():.1f} MiB; compacting...",
          flush=True)
    st.compact()
    t2 = time.time()
    print(f"compact in {t2-t1:.1f}s, RSS {rss_mib():.1f} MiB", flush=True)

    bases = mapping_bases()
    for key, path, mm in (("snap", st.snap_file, st.snap_mm),
                          ("idx", st.idx_file, st.idx_mm)):
        va = bases[os.path.abspath(path)]
        print(f"  {key}: file {os.path.getsize(path)/1048576:6.1f} MiB, "
              f"resident {resident_pages(va, len(mm))*4096/1048576:6.1f} MiB",
              flush=True)

    # query latency: dense and sparse
    for label, kind, span in (("dense", 1, 1000), ("sparse", 5, 10**9)):
        t = time.time()
        for _ in range(3000):
            st.nearest(kind, rng.randint(-span, span), rng.randint(-span, span))
        dt = time.time() - t
        print(f"  nearest {label}: {dt/3000*1000:.3f} ms/query", flush=True)

    # mixed op latency (take/return), fsync grouped
    t = time.time()
    m = 3000
    for i in range(m):
        tok = f"p-{i}"
        st.take(tok, 1, rng.randint(-1000, 1000), rng.randint(-1000, 1000))
    dt = time.time() - t
    print(f"  take: {dt/m*1000:.3f} ms/op", flush=True)
    t = time.time()
    for i in range(m):
        st.return_sample(f"p-{i}")
    dt = time.time() - t
    print(f"  return: {dt/m*1000:.3f} ms/op, RSS {rss_mib():.1f} MiB", flush=True)
    st.close()
    print("DONE", d, flush=True)


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 1_500_000,
         int(sys.argv[2]) if len(sys.argv) > 2 else 300_000)
