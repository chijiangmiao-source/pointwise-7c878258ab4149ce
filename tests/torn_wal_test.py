"""WAL torn-tail handling: corrupt bytes after a valid prefix get truncated."""
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sample_walk import open_store


def main():
    d = tempfile.mkdtemp(prefix="sw_torn_")
    path = os.path.join(d, "store")
    try:
        st = open_store(path)
        st.apply({1: (1, 0, 0), 2: (1, 10, 10)})
        st.take("t1", 1, 0, 0)
        st.compact()
        # post-compact WAL restarts; add committed frames then a torn tail
        st.apply({3: (1, 5, 5)})
        st.take("t2", 1, 10, 10)
        st.close()

        wal = os.path.join(path, "wal.log")
        good_size = os.path.getsize(wal)
        with open(wal, "ab") as f:
            f.write(b"\x57\x53\x01\x00")      # plausible frame header start
            f.write(b"\xff" * 37)             # garbage payload + fake crc tail
        assert os.path.getsize(wal) > good_size

        # reopen must discard the torn tail and keep all committed state
        st2 = open_store(path)
        assert st2.nearest(1, 0, 0) is not None
        assert st2.lookup("t1")["status"] == "taken"
        assert st2.lookup("t2") is not None
        # WAL was physically truncated back to the valid prefix
        assert os.path.getsize(wal) == good_size, os.path.getsize(wal)
        st2.close()

        # reopen again: stable, no drift
        st3 = open_store(path)
        assert os.path.getsize(wal) == good_size
        assert st3.lookup("t2") is not None
        st3.close()
        print("torn-tail WAL test passed")
    finally:
        shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
    main()
