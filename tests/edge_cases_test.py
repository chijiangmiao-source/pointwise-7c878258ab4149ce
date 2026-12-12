"""Edge cases called out explicitly by the problem statement."""
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sample_walk import open_store

fail = []


def check(name, cond, extra=""):
    print(("  ok  " if cond else "FAIL ") + name + ("" if cond else f"  {extra}"))
    if not cond:
        fail.append(name)


d = tempfile.mkdtemp(prefix="sw_edge_")
try:
    st = open_store(d)
    # equal distance, different directions, tie broken by smaller id
    st.apply({100: (7, 5, 0),     # distance 5, east
              50: (7, 0, 5),      # distance 5, north
              200: (7, -5, 0),    # distance 5, west
              75: (7, 0, -5)})    # distance 5, south
    check("tie across 4 directions -> smallest id", st.nearest(7, 0, 0) == 50,
          st.nearest(7, 0, 0))

    # symmetric points again with ids reversed in another direction
    st.apply({300: (8, 3, 4),   # distance 7
              301: (8, 4, -3)})  # distance 7
    check("tie different direction id order", st.nearest(8, 0, 0) == 300)

    # alien token cannot return a sample held under another token
    sid = st.take("owner-1", 7, 0, 0)
    check("owner takes 50", sid == 50, sid)
    for alien in ("thief", 12345, "owner-1x"):
        try:
            st.return_sample(alien)
            check(f"alien token {alien!r} rejected", False)
        except ValueError:
            check(f"alien token {alien!r} rejected", True)
    # the real owner still can
    check("legit return works", st.return_sample("owner-1") is None)
    check("returned sample available again", st.nearest(7, 0, 0) == 50)

    # whole-batch rejection when any target is held; no partial application
    held = st.take("owner-2", 8, 0, 0)
    before_nearest = st.nearest(8, 0, 0)
    batch = {held: (8, 99, 99), 999: (8, 1, 1), 1000: None}
    try:
        st.apply(batch)
        check("batch with held sample rejected", False)
    except ValueError:
        check("batch with held sample rejected", True)
    # the non-held changes in the same batch must NOT have landed
    check("no partial apply: 999 absent", st.nearest(8, 1, 1) != 999)
    check("held sample unchanged coordinate", st.lookup("owner-2")["sample"] == held)
    check("nearest result unchanged after rejected batch",
          st.nearest(8, 0, 0) == before_nearest)

    # held sample cannot change kind either
    try:
        st.apply({held: (999, 0, 0)})
        check("held kind change rejected", False)
    except ValueError:
        check("held kind change rejected", True)

    # idempotent no-answer verdict stays None even after stock appears
    check("empty kind take -> None", st.take("empty-x", 4242, 0, 0) is None)
    st.apply({5000: (4242, 0, 0)})
    check("unfulfilled verdict preserved", st.take("empty-x", 4242, 0, 0) is None)
    check("but a fresh token can take the new stock",
          st.take("fresh-y", 4242, 0, 0) == 5000)

    # integer tokens are supported too
    check("integer token take", st.take(777, 4242, 0, 0) is None)
    check("integer token conflict", end := True)
    try:
        st.take(777, 4242, 1, 0)
        check("int token param conflict", False)
    except ValueError:
        check("int token param conflict", True)

    # coordinate boundary acceptance and out-of-range rejection
    st.apply({6000: (1, 1_000_000_000, -1_000_000_000)})
    check("boundary coords accepted", st.nearest(1, 1_000_000_000, -1_000_000_000) == 6000)
    for bad in (1_000_000_001, -1_000_000_001):
        try:
            st.nearest(1, bad, 0)
            check(f"coord {bad} rejected", False)
        except ValueError:
            check(f"coord {bad} rejected", True)

    st.close()
    # reopen and confirm durable edge outcomes
    st = open_store(d)
    check("durable: 50 back to available", st.nearest(7, 0, 0) == 50)
    check("durable: owner-2 verdict retained",
          st.take("owner-2", 8, 0, 0) == held)
    check("durable: unfulfilled int token", st.take(777, 4242, 0, 0) is None)
    st.close()

    print()
    if fail:
        print(f"{len(fail)} FAILURES: {fail}")
        sys.exit(1)
    print("all edge-case tests passed")
finally:
    shutil.rmtree(d, ignore_errors=True)
