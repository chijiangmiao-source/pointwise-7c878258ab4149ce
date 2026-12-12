"""Two-process visibility: a long-lived store sees the other's compact."""
import multiprocessing as mp
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sample_walk import open_store


def other_writer(path, q):
    st = open_store(path)
    st.apply({9001: (5, 10, 10), 9002: (5, 20, 20)})
    st.take("remote-1", 5, 10, 10)       # holds 9001
    st.compact()                          # new epoch, truncated WAL
    st.apply({9003: (5, 30, 30)})
    q.put(st.nearest(5, 30, 30))
    st.close()


def main():
    d = tempfile.mkdtemp(prefix="sw_proc_")
    path = os.path.join(d, "store")
    try:
        st = open_store(path)
        st.apply({1: (5, 0, 0)})
        q = mp.Queue()
        p = mp.Process(target=other_writer, args=(path, q))
        p.start()
        p.join()
        assert p.exitcode == 0
        remote_answer = q.get()

        # this store was opened before the other process compacted; it must
        # transparently refresh to the new epoch and observe all effects
        assert st.nearest(5, 30, 30) == remote_answer == 9003
        # 9001 is held by remote-1, so it stays unavailable
        assert st.nearest(5, 10, 10) != 9001
        rec = st.lookup("remote-1")
        assert rec is not None and rec["sample"] == 9001 and rec["status"] == "taken"
        # idempotent verdict from the long-lived process
        assert st.take("remote-1", 5, 10, 10) == 9001
        # the pre-compact local sample is still present via the new snapshot
        assert st.nearest(5, 0, 0) == 1
        st.close()

        # a fully fresh open agrees
        st2 = open_store(path)
        assert st2.lookup("remote-1")["sample"] == 9001
        assert st2.nearest(5, 30, 30) == 9003
        st2.close()
        print("multi-process epoch refresh test passed")
    finally:
        shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
    main()
