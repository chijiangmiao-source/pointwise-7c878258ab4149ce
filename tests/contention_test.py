"""Adversarial concurrency: many processes take at identical parameters.

The hardest allocation race: every workstation issues takes against the same
kind and query point, so they all race for the same nearest samples.  No
sample may be allocated twice and the total unique allocations must equal the
number of successful takes.
"""
import json
import multiprocessing as mp
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sample_walk import open_store

N_STATIONS = 6
TAKES_EACH = 1500


def station(path, idx, out_file):
    st = open_store(path)
    got = []
    for i in range(TAKES_EACH):
        # identical query across stations -> maximal contention on same stock
        tok = f"s{idx}-{i}"
        sid = st.take(tok, 1, 0, 0)
        if sid is not None:
            got.append(sid)
    st.close()
    with open(out_file, "w") as f:
        json.dump(got, f)


def main():
    d = tempfile.mkdtemp(prefix="sw_contend_")
    path = os.path.join(d, "store")
    try:
        st = open_store(path)
        # plenty of kind-1 stock, fewer than total takes to force exhaustion
        st.apply({sid: (1, sid % 50, (sid // 50) % 50)
                  for sid in range(4000)})
        st.compact()
        st.close()

        outs = [os.path.join(d, f"out_{i}.json") for i in range(N_STATIONS)]
        procs = [mp.Process(target=station, args=(path, i, outs[i]))
                 for i in range(N_STATIONS)]
        for p in procs:
            p.start()
        for p in procs:
            p.join()
        assert all(p.exitcode == 0 for p in procs)

        all_got = []
        for f in outs:
            all_got.extend(json.load(open(f)))
        unique = set(all_got)
        # core invariant: no double allocation
        assert len(unique) == len(all_got), (
            f"double allocation: {len(all_got)} takes but only "
            f"{len(unique)} unique samples")
        # cannot take more than the available stock
        assert len(unique) <= 4000
        print(f"contention test: {N_STATIONS} stations x {TAKES_EACH} takes, "
              f"{len(unique)} unique samples allocated, zero duplicates")

        # after the run, a fresh process sees all allocated samples as held
        st2 = open_store(path)
        still_free = 0
        for sid in list(unique)[:200]:
            # held samples must not be re-taken by a new token
            if st2.take(f"check-{sid}", 1, 0, 0) == sid:
                still_free += 1
        assert still_free == 0, f"{still_free} held samples were re-allocatable"
        st2.close()
        print("all allocated samples remain held to fresh processes")
    finally:
        shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
    main()
