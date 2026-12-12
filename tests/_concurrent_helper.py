"""Concurrency helper: two independent workstations (separate processes).

Each process opens the same data directory on its own and takes samples
concurrently.  flock serialises the writes, so the same sample can never be
allocated to both workstations.
"""
import json
import os
import resource
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sample_walk import open_store


def station(path, prefix, n, out_file):
    st = open_store(path)
    got = []
    for i in range(n):
        tok = f"{prefix}-{i}"
        sid = st.take(tok, 1, (i * 37) % 2000 - 1000,
                      (i * 53) % 2000 - 1000)
        if sid is not None:
            got.append(sid)
    # idempotent re-issue of the first request keeps the verdict
    if n:
        again = st.take(f"{prefix}-0", 1, -1000, -1000)
        assert again == got[0]
    st.close()
    with open(out_file, "w") as f:
        json.dump(got, f)


def main(path):
    import multiprocessing as mp
    n = 2000
    d = os.path.dirname(path)
    out_a = os.path.join(d, "station_a.json")
    out_b = os.path.join(d, "station_b.json")
    pa = mp.Process(target=station, args=(path, "station-A", n, out_a))
    pb = mp.Process(target=station, args=(path, "station-B", n, out_b))
    pa.start()
    pb.start()
    pa.join()
    pb.join()
    assert pa.exitcode == 0 and pb.exitcode == 0, (pa.exitcode, pb.exitcode)
    a = json.load(open(out_a))
    b = json.load(open(out_b))
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
    os.unlink(out_a)
    os.unlink(out_b)
    print(json.dumps({"a": a, "b": b, "n": n, "peak_rss": peak}))


if __name__ == "__main__":
    main(sys.argv[1])
