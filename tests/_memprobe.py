"""Attribute build-time RSS growth: mmap resident pages vs Python heap."""
import gc
import os
import random
import resource
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sample_walk import open_store
from sample_walk._iometer import mapping_bases, resident_pages


def rss_mib():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024 / 1048576


def data_resident(st):
    bases = mapping_bases()
    total = 0
    for path, mm in ((st.snap_file, st.snap_mm), (st.idx_file, st.idx_mm)):
        if mm is not None and path:
            va = bases.get(os.path.abspath(path))
            if va is not None:
                total += resident_pages(va, len(mm)) * 4096
    return total / 1048576


def main(limit=400_000):
    rng = random.Random(1)
    d = tempfile.mkdtemp(prefix="sw_mem_")
    st = open_store(d)
    batch = {}
    for sid in range(limit):
        if sid < 80_000:
            batch[sid] = (1, rng.randint(-1000, 1000), rng.randint(-1000, 1000))
        else:
            batch[sid] = (rng.randrange(2, 12),
                          rng.randint(-10**9, 10**9),
                          rng.randint(-10**9, 10**9))
        if len(batch) >= 25_000:
            st.apply(batch)
            batch = {}
            if sid % 100_000 < 25_000:
                gc.collect()
                print(f"n={sid+1:>7,} RSS={rss_mib():6.1f} MiB  "
                      f"mmap-resident={data_resident(st):6.1f} MiB  "
                      f"epoch={st.epoch} overlay={len(st.overlay)} "
                      f"tokens={len(st.tokens)}", flush=True)
    st.apply(batch)
    gc.collect()
    print(f"pre-compact RSS={rss_mib():.1f} mmap={data_resident(st):.1f}", flush=True)
    st.compact()
    gc.collect()
    print(f"post-compact RSS={rss_mib():.1f} mmap={data_resident(st):.1f} "
          f"snap_count={st.snap_count}", flush=True)
    st.close()


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 400_000)
