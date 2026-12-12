"""Crash-injection: SIGKILL the process while compact() is in progress.

A watchdog thread sends SIGKILL after a short delay while the main thread is
inside compact(), so the process dies at an arbitrary point of the rebuild
(writing tmp files, fsync, atomic replace, ...).  Reopening must either keep
the previous, fully consistent epoch or finish the new one — never a torn mix.
"""
import os
import signal
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sample_walk import open_store


def main(path):
    st = open_store(path)
    # add some live WAL mutations so there is real work during compact
    for i in range(200):
        st.apply({10_000_000 + i: (3, i, -i)})

    def kill_soon():
        time.sleep(0.05)
        os.kill(os.getpid(), signal.SIGKILL)

    threading.Thread(target=kill_soon, daemon=True).start()
    # compact is long enough (large on-disk tree) that the timer fires mid-run
    st.compact()
    # if compact somehow beats the timer, still exit hard without close
    os._exit(7)


if __name__ == "__main__":
    main(sys.argv[1])
