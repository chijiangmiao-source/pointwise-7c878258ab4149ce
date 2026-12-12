"""Randomized correctness test with a pre-generated deterministic op log.

The store is checked against a brute-force reference.  All randomness is
consumed up-front so control-flow differences between the two models can
never desynchronize the operation sequence.
"""
import os
import random
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from sample_walk import open_store


class Ref:
    def __init__(self):
        self.samples = {}      # id -> (kind, x, y)
        self.held = {}         # id -> token
        self.tokens = {}       # token -> (kind, x, y, sid|None, status)

    def apply(self, changes):
        for sid, val in changes.items():
            if sid in self.held:
                raise ValueError("held")
        for sid, val in changes.items():
            if val is None:
                self.samples.pop(sid, None)
            else:
                self.samples[sid] = val

    def nearest(self, kind, x, y):
        best = None
        for sid, (k, sx, sy) in self.samples.items():
            if k != kind or sid in self.held:
                continue
            d = abs(sx - x) + abs(sy - y)
            if best is None or d < best[0] or (d == best[0] and sid < best[1]):
                best = (d, sid)
        return None if best is None else best[1]

    def take(self, tok, kind, x, y):
        if tok in self.tokens:
            k, x2, y2, sid, st = self.tokens[tok]
            if (k, x2, y2) != (kind, x, y):
                raise ValueError("conflict")
            return sid
        sid = self.nearest(kind, x, y)
        st = "taken" if sid is not None else "unfulfilled"
        self.tokens[tok] = (kind, x, y, sid, st)
        if sid is not None:
            self.held[sid] = tok
        return sid

    def ret(self, tok):
        if tok not in self.tokens:
            raise ValueError("unknown")
        k, x, y, sid, st = self.tokens[tok]
        if st == "taken":
            self.tokens[tok] = (k, x, y, sid, "returned")
            self.held.pop(sid, None)


def gen_ops(seed, n=4000, nids=400, kinds=4):
    rng = random.Random(seed)
    ops = []
    for _ in range(n):
        r = rng.random()
        if r < 0.45:
            ch = {}
            for _ in range(rng.randint(1, 6)):
                sid = rng.randrange(nids)
                if rng.random() < 0.15:
                    ch[sid] = None
                else:
                    ch[sid] = (rng.randrange(kinds),
                               rng.randint(-1000, 1000),
                               rng.randint(-1000, 1000))
            ops.append(("apply", ch))
        elif r < 0.7:
            ops.append(("nearest", rng.randrange(kinds + 1),
                        rng.randint(-1000, 1000), rng.randint(-1000, 1000)))
        elif r < 0.85:
            ops.append(("take", f"t{rng.randrange(300)}", rng.randrange(kinds),
                        rng.randint(-1000, 1000), rng.randint(-1000, 1000)))
        else:
            ops.append(("return", f"t{rng.randrange(300)}"))
    return ops


def run(seed):
    rng = random.Random(seed * 7919 + 13)
    ops = gen_ops(seed)
    d = tempfile.mkdtemp(prefix="sw_rand_")
    ref = Ref()
    try:
        st = open_store(d)
        for step, op in enumerate(ops):
            kind0 = op[0]
            if kind0 == "apply":
                ch = op[1]
                blocked = any(s in ref.held for s in ch)
                if blocked:
                    try:
                        st.apply(ch)
                        raise AssertionError("expected ValueError for held sample")
                    except ValueError:
                        pass
                else:
                    ref.apply(ch)
                    st.apply(ch)
            elif kind0 == "nearest":
                _, k, x, y = op
                assert st.nearest(k, x, y) == ref.nearest(k, x, y), step
            elif kind0 == "take":
                _, tok, k, x, y = op
                if tok in ref.tokens and ref.tokens[tok][:3] != (k, x, y):
                    try:
                        st.take(tok, k, x, y)
                        raise AssertionError("expected conflict")
                    except ValueError:
                        pass
                else:
                    assert st.take(tok, k, x, y) == ref.take(tok, k, x, y), step
            else:
                _, tok = op
                if tok not in ref.tokens:
                    try:
                        st.return_sample(tok)
                        raise AssertionError("expected unknown token error")
                    except ValueError:
                        pass
                else:
                    st.return_sample(tok)
                    ref.ret(tok)

            if step % 900 == 899:
                st.compact()
            if step % 1300 == 1299:
                st.close()
                st = open_store(d)

        # exhaustive final verification
        st.compact()
        st.close()
        st = open_store(d)
        for _ in range(500):
            k = rng.randrange(5)
            x = rng.randint(-1000, 1000)
            y = rng.randint(-1000, 1000)
            assert st.nearest(k, x, y) == ref.nearest(k, x, y)
        for tok, (k, x, y, sid, status) in ref.tokens.items():
            rec = st.lookup(tok)
            assert rec is not None
            assert rec["sample"] == sid and rec["status"] == status
            assert st.take(tok, k, x, y) == sid
        st.close()
        print(f"seed {seed}: OK ({len(ref.samples)} live, {len(ref.held)} held)")
    finally:
        shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
    seeds = [int(a) for a in sys.argv[1:]] or [1, 2, 3, 4, 5, 6, 7, 8]
    for s in seeds:
        run(s)
    print("all randomized tests passed")
