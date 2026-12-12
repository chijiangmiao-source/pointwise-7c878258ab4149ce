"""Cold-query helper: one fresh open -> one nearest(), then report I/O.

Intended to be launched once per cold query so the measurement matches
"from open to result".  Only the store's data files (samples / index / held
bitmap / token sidecar / WAL) are counted via /proc/self/pagemap; the Python
interpreter and its libraries are not data files and are excluded.
"""
import json
import os
import resource
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sample_walk import open_store
from sample_walk._iometer import mapping_bases, resident_pages


def data_file_bytes(store):
    """Resident bytes across the store's file-backed mappings."""
    bases = mapping_bases()
    total = 0
    for path, mm in ((store.snap_file, store.snap_mm),
                     (store.idx_file, store.idx_mm),
                     (store.tok_path, store.tok_mm)):
        if mm is None or not path:
            continue
        vaddr = bases.get(os.path.abspath(path))
        if vaddr is not None:
            total += resident_pages(vaddr, len(mm)) * 4096
    bm = store.held_bm
    if bm is not None:
        total += len(bm._cache) * 4096
    return total


def _peak_rss_bytes():
    """Real peak RSS of *this* process.

    getrusage(RUSAGE_SELF).ru_maxrss can inherit the parent's high-water
    mark across fork; VmHWM in /proc/self/status is reset on execve and so
    reflects only this process, which is what the cold-query budget covers.
    """
    for line in open("/proc/self/status"):
        if line.startswith("VmHWM"):
            return int(line.split()[1]) * 1024
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024


def main(spec):
    cfg = json.load(open(spec))
    # baseline taken on the fresh process before the store touches any data
    # file pages (no store mapping exists yet -> resident data bytes == 0)
    st = open_store(cfg["path"])
    baseline = data_file_bytes(st)
    kind, x, y = cfg["kind"], cfg["x"], cfg["y"]
    sid = st.nearest(kind, x, y)
    after = data_file_bytes(st)
    peak = _peak_rss_bytes()
    st.close()
    print(json.dumps({
        "bytes": max(0, after - baseline),
        "open_to_result_bytes": after,  # full cold cost incl. header pages
        "sid": sid,
        "peak_rss": peak,
    }))


if __name__ == "__main__":
    main(sys.argv[1])
