"""Fast functional smoke test for sample_walk (not the full performance suite)."""
import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from sample_walk import open_store

failures = []


def check(name, cond, extra=""):
    if cond:
        print(f"  ok  {name}")
    else:
        failures.append(name)
        print(f"FAIL  {name} {extra}")


d = tempfile.mkdtemp(prefix="sw_smoke_")
try:
    st = open_store(d)

    # basic nearest + tie by id
    st.apply({10: (1, 0, 3), 7: (1, 3, 0), 5: (1, 1, 1), 9: (2, 0, 0)})
    check("nearest basic", st.nearest(1, 0, 0) == 5, st.nearest(1, 0, 0))
    # 10 at (0,3) and 7 at (3,0): both distance 3 -> smaller id
    st.apply({5: None})
    check("tie -> smaller id", st.nearest(1, 0, 0) == 7, st.nearest(1, 0, 0))
    check("kind isolation", st.nearest(2, 0, 0) == 9)
    check("missing kind", st.nearest(3, 0, 0) is None)

    # take / hold / return
    sid = st.take("req-1", 1, 0, 0)
    check("take nearest", sid == 7)
    check("held excluded", st.nearest(1, 0, 0) == 10)
    check("idempotent same params", st.take("req-1", 1, 0, 0) == 7)
    try:
        st.take("req-1", 1, 9, 9)
        check("conflict params raises", False)
    except ValueError:
        check("conflict params raises", True)

    # alien token cannot return; proper token can
    try:
        st.return_sample("req-other")
        check("alien return raises", False)
    except ValueError:
        check("alien return raises", True)
    rec = st.lookup("req-1")
    check("lookup taken", rec == {"token": "req-1", "kind": 1, "x": 0, "y": 0,
                                  "sample": 7, "status": "taken"})
    check("return", st.return_sample("req-1") is None)
    check("available again", st.nearest(1, 0, 0) == 7)
    check("double return noop", st.return_sample("req-1") is None)
    check("lookup returned", st.lookup("req-1")["status"] == "returned")
    check("lookup unknown", st.lookup("nope") is None)

    # unfulfilled take stays unfulfilled even after new samples arrive
    check("unfulfilled take", st.take("empty-1", 99, 0, 0) is None)
    check("unfulfilled persists", st.take("empty-1", 99, 0, 0) is None)
    st.apply({100: (99, 0, 0)})
    check("unfulfilled verdict kept", st.take("empty-1", 99, 0, 0) is None)

    # held sample cannot be modified: whole batch rejected
    st.take("req-2", 2, 0, 0)
    before = st.lookup("req-2")["sample"]
    try:
        st.apply({9: (2, 5, 5), 100: None})
        check("held modify whole-batch reject", False)
    except ValueError:
        check("held modify whole-batch reject", True)
    check("batch fully rolled back", st.nearest(99, 0, 0) == 100)
    check("sample still held", st.lookup("req-2")["sample"] == before)

    # invalid inputs
    for bad in [("x", lambda: st.nearest(1, 10**10, 0)),
                ("kind", lambda: st.nearest("k", 0, 0)),
                ("token", lambda: st.take(None, 1, 0, 0)),
                ("changes", lambda: st.apply({1.5: (1, 0, 0)})),
                ("tuple", lambda: st.apply({2: (1, 0)})),
                ("coord", lambda: st.apply({2: (1, 0, "z")})),
                ("id neg", lambda: st.apply({-1: (1, 0, 0)}))]:
        name, fn = bad
        try:
            fn()
            check(f"invalid {name} raises", False)
        except ValueError:
            check(f"invalid {name} raises", True)

    st.compact()
    check("post-compact nearest", st.nearest(1, 0, 0) == 7)
    check("post-compact held", st.nearest(2, 0, 0) is None)
    check("post-compact lookup", st.lookup("req-2")["status"] == "taken")
    st.return_sample("req-2")
    st.close()

    # reopen: durability
    st = open_store(d)
    check("reopen nearest", st.nearest(1, 0, 0) == 7)
    check("reopen token verdict", st.take("req-1", 1, 0, 0) == 7)
    check("reopen returned status", st.lookup("req-1")["status"] == "returned")
    check("reopen unfulfilled", st.take("empty-1", 99, 0, 0) is None)
    check("reopen held sample free", st.nearest(2, 0, 0) == 9)
    st.close()

    # reopen with fresh WAL mutations after compact
    st = open_store(d)
    st.apply({200: (1, 0, 1)})
    st.close()
    st = open_store(d)
    check("wal after compact", st.nearest(1, 0, 0) == 200)
    st.close()

    print()
    if failures:
        print(f"{len(failures)} FAILURES: {failures}")
        sys.exit(1)
    print("all smoke tests passed")
finally:
    shutil.rmtree(d, ignore_errors=True)
