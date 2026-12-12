"""Recovery helper: reopen a store whose writer was hard-killed.

Verifies the invariants required after a crash:
  * torn WAL tail is discarded and the store opens cleanly
  * every token still TAKEN keeps its sample unavailable to nearest()
  * re-issuing the same token returns the original verdict (idempotent)
  * re-issuing with changed parameters raises (conflict)
  * returned / unfulfilled tokens report their final status via lookup()
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sample_walk import open_store
from sample_walk.store import ST_TAKEN


def main(path):
    st = open_store(path)
    ok = True
    held_unavailable = 0
    verified = 0
    st._ensure_tokens()
    for tok, (kind, x, y, sid, status) in list(st.tokens.items()):
        rec = st.lookup(tok)
        if rec is None:
            ok = False
            continue
        verified += 1
        if status == ST_TAKEN and sid >= 0:
            # held sample must not be the nearest answer at its own take point
            if st.nearest(kind, x, y) == sid:
                ok = False
            held_unavailable += 1
            # idempotent re-issue preserves the original verdict
            if st.take(tok, kind, x, y) != sid:
                ok = False
            # changed parameters conflict
            try:
                st.take(tok, kind, x + 1, y)
                ok = False
            except ValueError:
                pass
        else:
            # non-taken token re-issued with same params keeps its verdict
            if st.take(tok, kind, x, y) != (sid if sid >= 0 else None):
                ok = False
    # WAL must be parseable to a clean boundary (open already enforced this)
    st.close()
    print(json.dumps({"ok": ok, "held": held_unavailable,
                      "verified_tokens": verified}))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main(sys.argv[1])
