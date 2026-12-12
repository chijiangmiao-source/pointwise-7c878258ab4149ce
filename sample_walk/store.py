"""Local ledger for the sample library.

Persistent store with:
  * fixed-width sample records (mmap, paged on demand)
  * a paged BVH per kind over (u=x+y, v=x-y); Manhattan nearest neighbour
    becomes a Chebyshev branch-and-bound search with id tie breaking
  * CRC protected write-ahead log for moves / takes / returns
  * idempotent request tokens and crash-safe compaction

Only the Python standard library is used.
"""

from __future__ import annotations

import array
import fcntl
import gc
import heapq
import json
import mmap
import os
import shutil
import struct
import sys

# ---------------------------------------------------------------------------
# constants / structs
# ---------------------------------------------------------------------------

COORD_LIMIT = 1_000_000_000
PAGE = 4096
MAGIC_IDX = b"SWIDX001"
MAGIC_SMP = b"SWSMPL01"
MAGIC_TOK = b"SWTOK001"
MAGIC_HELD = b"SWHLD001"
WAL_MAGIC = 0x5753  # 'SW'

WAL_APPLY = 1
WAL_TAKE = 2
WAL_RETURN = 3

# overlay / pending flags
ALIVE = 0
TOMB = 1
HELD = 2

# token status
ST_TAKEN = 1
ST_RETURNED = 2
ST_UNFULFILLED = 3
_STATUS_NAME = {ST_TAKEN: "taken", ST_RETURNED: "returned", ST_UNFULFILLED: "unfulfilled"}

NODE_LEAF = 1
NODE_INTERNAL = 2

LEAF_CAP = (PAGE - 8) // 20          # entry "<qiii" (id, u, v, flags) = 20B -> 204
INTERNAL_FANOUT = 8                  # low fanout -> tight pruning in NN search

SAMPLE_STRUCT = struct.Struct("<qqiiii")          # id, kind, x, y, flags, pad = 32B
LEAF_STRUCT = struct.Struct("<qiii")
INTERNAL_STRUCT = struct.Struct("<iiiiQ")
NODE_HEAD = struct.Struct("<II")
DIR_ENTRY = struct.Struct("<qQIiiiiI")            # kind, root_off, count, bbox(4), pad = 40B
FILE_HEAD = struct.Struct("<8sIIQQII")            # magic, ver, page, dir_off, size, nkinds, epoch
WAL_HEAD = struct.Struct("<HBB I")
WAL_CRC = struct.Struct("<I")
TOK_HEAD = struct.Struct("<8sII")                 # magic, version, count

# auto-checkpoint thresholds
PENDING_CP_FIRST = 25_000
PENDING_CP_GROW = 1.5
OVERLAY_CP_SLOTS = 15_000

# group-commit threshold: fsync the WAL once per ~64 KiB of frames
WAL_SYNC_BYTES = 64 * 1024


def _is_int(v):
    return isinstance(v, int) and not isinstance(v, bool)


def _check_coord(v, name):
    if not _is_int(v) or not (-COORD_LIMIT <= v <= COORD_LIMIT):
        raise ValueError(f"invalid {name}: {v!r}")


def _morton_key(u, v):
    """Morton code of two signed coords (shifted to unsigned). 32-bit parts."""
    x = u + (1 << 31)
    y = v + (1 << 31)

    def spread(w):
        w &= 0xFFFFFFFF
        w = (w | (w << 16)) & 0x0000FFFF0000FFFF
        w = (w | (w << 8)) & 0x00FF00FF00FF00FF
        w = (w | (w << 4)) & 0x0F0F0F0F0F0F0F0F
        w = (w | (w << 2)) & 0x3333333333333333
        w = (w | (w << 1)) & 0x5555555555555555
        return w

    return spread(x) | (spread(y) << 1)


# ---------------------------------------------------------------------------
# held bitmap: compact, page-on-demand view of which sample ids are on loan.
# Layout: HELD_HEAD on the first page, then full 4 KiB pages of 512 uint64
# words each (no per-page header), so index math is a simple divide/modulo.
# ---------------------------------------------------------------------------

HELD_HEAD = struct.Struct("<8sIIQ")          # magic, ver, page_size, max_id
HELD_WORDS_PER_PAGE = PAGE // 8              # 512 uint64 words = 32768 bits


class HeldBitmap:
    """File-backed bitmap; only touched 4 KiB pages are pulled into memory."""

    def __init__(self, path, max_id):
        self.path = path
        self.max_id = max_id
        self._f = open(path, "rb")
        self._cache = {}

    def close(self):
        if self._f is not None:
            self._f.close()
            self._f = None
        self._cache.clear()

    def _word(self, sid):
        bit_page = sid // (HELD_WORDS_PER_PAGE * 64)
        word_idx = (sid // 64) % HELD_WORDS_PER_PAGE
        page = self._cache.get(bit_page)
        if page is None:
            # page 0 of the region sits right after the HELD_HEAD page
            self._f.seek(PAGE + bit_page * PAGE)
            page = self._f.read(PAGE)
            if len(page) < PAGE:
                page = page + b"\0" * (PAGE - len(page))
            self._cache[bit_page] = page
        (word,) = struct.unpack_from("<Q", page, word_idx * 8)
        return word

    def __contains__(self, sid):
        if sid < 0 or sid > self.max_id:
            return False
        return bool(self._word(sid) & (1 << (sid % 64)))


# ---------------------------------------------------------------------------
# WAL framing
# ---------------------------------------------------------------------------

def _enc_token(tok):
    if isinstance(tok, bool) or tok is None:
        raise ValueError("invalid token")
    if _is_int(tok):
        b = b"i" + struct.pack("<q", tok)
    elif isinstance(tok, str):
        raw = tok.encode("utf-8")
        if len(raw) == 0 or len(raw) > 1024:
            raise ValueError("invalid token length")
        b = b"s" + struct.pack("<H", len(raw)) + raw
    else:
        raise ValueError("invalid token")
    return b


def _dec_token(buf, pos):
    tag = buf[pos]
    pos += 1
    if tag == 0x69:  # 'i'
        (val,) = struct.unpack_from("<q", buf, pos)
        return val, pos + 8
    if tag == 0x73:  # 's'
        (ln,) = struct.unpack_from("<H", buf, pos)
        pos += 2
        val = buf[pos:pos + ln].decode("utf-8")
        return val, pos + ln
    raise ValueError("bad token encoding")


# ---------------------------------------------------------------------------
# store
# ---------------------------------------------------------------------------

class Store:
    def __init__(self, path):
        self.path = os.path.abspath(path)
        os.makedirs(self.path, exist_ok=True)
        self._lock_f = open(os.path.join(self.path, "lock"), "a+b")
        fcntl.flock(self._lock_f.fileno(), fcntl.LOCK_EX)
        try:
            self._open_locked()
        except BaseException:
            fcntl.flock(self._lock_f.fileno(), fcntl.LOCK_UN)
            self._lock_f.close()
            raise

    # ------------------------------------------------------------------ open
    def _open_locked(self):
        self.epoch = 0
        self.snap_mm = None
        self.idx_mm = None
        self.tok_mm = None
        self.snap_file = None
        self.idx_file = None
        self.held_bm = None
        self.held_path = None
        self.tok_path = None
        self.snap_count = 0
        self.kind_dir = {}          # kind -> (root_off, count, bbox)
        self.dir_loaded = False
        self.overlay = {}           # id -> (kind, x, y, flags)
        self.overlay_kinds = {}     # kind -> list[ids]
        self.tokens = {}
        self._tokens_loaded = False
        self.held_by_id = {}        # id -> token
        # sids whose hold state was changed by WAL frames newer than the
        # token sidecar; protects lazy sidecar loading from stale holds
        self._stale_holds = set()
        self.lsn = 0
        self._last_cp = 0

        # pre-snapshot compact storage
        self.p_ids = array.array("q")
        self.p_kind = array.array("q")
        self.p_x = array.array("i")
        self.p_y = array.array("i")
        self.p_flags = array.array("b")
        self.p_id2slot = {}
        self.p_kind_slots = {}

        self._clean_orphans()

        man_path = os.path.join(self.path, "manifest.json")
        if os.path.exists(man_path):
            with open(man_path, "r", encoding="utf-8") as f:
                man = json.load(f)
            self.epoch = man["epoch"]
            self.lsn = man.get("wal_lsn", 0)
            self._last_cp = self.lsn
            smp = os.path.join(self.path, man["samples"])
            idx = os.path.join(self.path, man["index"])
            self.snap_file = smp
            self.idx_file = idx
            self.tok_path = os.path.join(self.path, man.get("tokens", f"tokens.{self.epoch}.dat"))
            self.snap_mm = self._map(smp)
            self.idx_mm = self._map(idx)
            self._read_header()
            self.snap_count = man.get("count", 0)
            if os.path.exists(self.tok_path):
                self.tok_mm = self._map(self.tok_path)
            held_name = man.get("held")
            if isinstance(held_name, str) and os.path.exists(os.path.join(self.path, held_name)):
                self.held_path = os.path.join(self.path, held_name)
                max_id = man.get("max_id", 0)
                self.held_bm = HeldBitmap(self.held_path, max_id)
            self._gc_old_epochs(man)

        self.wal_path = os.path.join(self.path, "wal.log")
        good = self._replay_wal()
        self._wal_pos = good
        self._wal_unflushed = 0
        self.wal_f = open(self.wal_path, "a+b")
        self.wal_f.seek(0, os.SEEK_END)
        if good < self.wal_f.tell():
            # torn tail discarded at replay; physically truncate it
            self.wal_f.truncate(good)
            self.wal_f.flush()
            os.fsync(self.wal_f.fileno())

    def _gc_old_epochs(self, man):
        keep = {os.path.basename(man["samples"]),
                os.path.basename(man["index"])}
        for key in ("tokens", "held"):
            val = man.get(key)
            if isinstance(val, str):
                keep.add(os.path.basename(val))
        for name in os.listdir(self.path):
            if name in keep or name in ("lock", "wal.log", "manifest.json"):
                continue
            if name.startswith(("samples.", "index.", "tokens.")) and name.endswith(".dat"):
                try:
                    os.unlink(os.path.join(self.path, name))
                except OSError:
                    pass

    def _clean_orphans(self):
        for name in os.listdir(self.path):
            full = os.path.join(self.path, name)
            if name.startswith("tmp.shards.") and os.path.isdir(full):
                shutil.rmtree(full, ignore_errors=True)
            elif name.endswith(".tmp") or name.startswith("tmp."):
                try:
                    os.unlink(full)
                except OSError:
                    pass

    @staticmethod
    def _map(fname):
        f = open(fname, "rb")
        try:
            # read-only shared mapping: no copy-on-write private pages, and the
            # kernel can reclaim resident pages under memory pressure
            return mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ)
        finally:
            f.close()

    def _read_header(self):
        magic, ver, page, dir_off, fsize, nkinds, epoch = FILE_HEAD.unpack_from(self.idx_mm, 0)
        if magic != MAGIC_IDX:
            raise ValueError("corrupt index header")
        return dir_off, nkinds, fsize

    # ------------------------------------------------------------------- wal
    def _write_frame(self, ftype, payload):
        import zlib

        frame = WAL_HEAD.pack(WAL_MAGIC, ftype, 0, len(payload)) + payload
        frame += WAL_CRC.pack(zlib.crc32(frame) & 0xFFFFFFFF)
        self.wal_f.write(frame)
        self._wal_pos += len(frame)
        self._wal_unflushed += len(frame)

    def _sync_wal(self):
        self.wal_f.flush()
        os.fsync(self.wal_f.fileno())
        self._wal_unflushed = 0

    def _publish_wal(self):
        """Make buffered frames visible to other processes.

        flush() pushes bytes to the kernel page cache (readable by every
        process) without the cost of fsync; fsync durability is still driven
        by the group-commit threshold and by close().  Without this, frames
        sitting in userspace buffers are invisible to another workstation,
        which would otherwise double-allocate the same sample.
        """
        if self._wal_unflushed and self.wal_f is not None:
            self.wal_f.flush()
            if self._wal_unflushed >= WAL_SYNC_BYTES:
                os.fsync(self.wal_f.fileno())
            self._wal_unflushed = 0

    def _unlock(self):
        # frames must reach the page cache while we still hold the lock, so a
        # workstation acquiring the lock next can replay them
        self._publish_wal()
        fcntl.flock(self._lock_f.fileno(), fcntl.LOCK_UN)

    def _replay_wal(self, start=0):
        """Scan the WAL from byte offset `start`; apply good frames in order.

        Returns the offset of the first bad/torn byte (i.e. the end of the
        valid prefix).  Each frame is applied exactly once because the cursor
        is a byte offset; frame LSNs are not globally unique across processes
        and are therefore not used for de-duplication.
        """
        import zlib

        if not os.path.exists(self.wal_path):
            return start
        size = os.path.getsize(self.wal_path)
        if size <= start:
            return start
        with open(self.wal_path, "rb") as f:
            f.seek(start)
            pos = start
            while pos < size:
                head = f.read(8)
                if len(head) < 8:
                    break
                magic, ftype, _flags, ln = WAL_HEAD.unpack(head)
                if magic != WAL_MAGIC or ln > 64 * 1024 * 1024:
                    break
                payload = f.read(ln)
                crc_b = f.read(4)
                if len(payload) < ln or len(crc_b) < 4:
                    break
                (crc,) = WAL_CRC.unpack(crc_b)
                if crc != (zlib.crc32(head + payload) & 0xFFFFFFFF):
                    break
                end = pos + 8 + ln + 4
                try:
                    self._apply_frame(ftype, payload)
                except Exception:
                    break
                pos = end
            return pos

    def _apply_frame(self, ftype, p):
        # Frames are applied in file order, each exactly once: the replay
        # cursor is a byte offset, not the frame's (non-global) LSN, so frames
        # written by different processes never get skipped as duplicates.
        if ftype == WAL_APPLY:
            (lsn,) = struct.unpack_from("<Q", p, 0)
            self.lsn = max(self.lsn, lsn)
            (cnt,) = struct.unpack_from("<I", p, 8)
            off = 12
            for _ in range(cnt):
                sid, kind, x, y, op = struct.unpack_from("<qqiib", p, off)
                off += 25
                if op == 0:
                    self._state_delete(sid)
                else:
                    self._state_upsert(sid, kind, x, y, ALIVE)
        elif ftype == WAL_TAKE:
            (lsn,) = struct.unpack_from("<Q", p, 0)
            self.lsn = max(self.lsn, lsn)
            off = 8
            tok, off = _dec_token(p, off)
            kind, x, y, sid, status = struct.unpack_from("<qiiqB", p, off)
            self.tokens[tok] = (kind, x, y, sid, status)
            if status == ST_TAKEN and sid >= 0:
                self._stale_holds.discard(sid)
                if sid not in self.held_by_id:
                    self._state_mark_held(sid, tok)
        elif ftype == WAL_RETURN:
            (lsn,) = struct.unpack_from("<Q", p, 0)
            self.lsn = max(self.lsn, lsn)
            tok, off = _dec_token(p, 8)
            kind, x, y, sid = struct.unpack_from("<qiiq", p, off)
            self.tokens[tok] = (kind, x, y, sid, ST_RETURNED)
            if sid >= 0:
                self._stale_holds.add(sid)
                self._state_free(sid)

    # ------------------------------------------------- state mutation helpers
    def _state_upsert(self, sid, kind, x, y, flags):
        if self.snap_mm is None:
            slot = self.p_id2slot.get(sid)
            if slot is None:
                slot = len(self.p_ids)
                self.p_ids.append(sid)
                self.p_kind.append(kind)
                self.p_x.append(x)
                self.p_y.append(y)
                self.p_flags.append(flags)
                self.p_id2slot[sid] = slot
                self.p_kind_slots.setdefault(kind, []).append(slot)
            else:
                old_kind = self.p_kind[slot]
                self.p_kind[slot] = kind
                self.p_x[slot] = x
                self.p_y[slot] = y
                self.p_flags[slot] = flags
                if old_kind != kind:
                    old_list = self.p_kind_slots.get(old_kind)
                    if old_list is not None:
                        try:
                            old_list.remove(slot)
                        except ValueError:
                            pass
                    self.p_kind_slots.setdefault(kind, []).append(slot)
        else:
            old = self.overlay.get(sid)
            self.overlay[sid] = (kind, x, y, flags)
            if old is None or old[0] != kind:
                self.overlay_kinds.setdefault(kind, []).append(sid)

    def _state_delete(self, sid):
        if self.snap_mm is None:
            slot = self.p_id2slot.pop(sid, None)
            if slot is not None:
                self.p_flags[slot] = TOMB
        else:
            if self._snap_find(sid) is not None:
                old = self.overlay.get(sid)
                self.overlay[sid] = (0, 0, 0, TOMB)
                if old is not None and old[3] != TOMB:
                    self.overlay_kinds.setdefault(old[0], []).append(sid)
            else:
                self.overlay.pop(sid, None)

    def _state_mark_held(self, sid, tok):
        self.held_by_id[sid] = tok
        if self.snap_mm is None:
            slot = self.p_id2slot.get(sid)
            if slot is not None:
                self.p_flags[slot] = HELD
            return
        old = self.overlay.get(sid)
        if old is not None:
            # the overlay may hold a record newer than the snapshot leaf:
            # keep it and only flip the flag
            kind, x, y, _f = old
            self.overlay[sid] = (kind, x, y, HELD)
            return
        rec = self._snap_get(sid)
        if rec is not None:
            kind, x, y, _fl = rec
            self.overlay[sid] = (kind, x, y, HELD)
            self.overlay_kinds.setdefault(kind, []).append(sid)

    def _state_free(self, sid):
        self.held_by_id.pop(sid, None)
        if self.snap_mm is None:
            slot = self.p_id2slot.get(sid)
            if slot is not None:
                self.p_flags[slot] = ALIVE
            return
        old = self.overlay.get(sid)
        if old is None:
            snap = self._snap_get(sid)
            if snap is None:
                return
            kind, x, y, _fl = snap
        else:
            kind, x, y, _f = old
        # explicit ALIVE overlay: makes a stale HELD leaf be skipped and
        # exposes the sample through the live overlay scan
        if old is None or old[0] != kind:
            self.overlay_kinds.setdefault(kind, []).append(sid)
        self.overlay[sid] = (kind, x, y, ALIVE)

    # ------------------------------------------------------------ snapshot io
    def _snap_find(self, sid):
        """Binary search the sorted sample file. Return record offset or None."""
        n = self.snap_count
        if n == 0:
            return None
        lo, hi = PAGE, PAGE + n * 32
        while lo < hi:
            mid = lo + ((hi - lo) // 64) * 32
            (mid_id,) = struct.unpack_from("<q", self.snap_mm, mid)
            if mid_id < sid:
                lo = mid + 32
            else:
                hi = mid
        if lo < PAGE + n * 32:
            (got,) = struct.unpack_from("<q", self.snap_mm, lo)
            if got == sid:
                return lo
        return None

    def _snap_get(self, sid):
        off = self._snap_find(sid)
        if off is None:
            return None
        _id, kind, x, y, flags, _pad = SAMPLE_STRUCT.unpack_from(self.snap_mm, off)
        return kind, x, y, flags

    def _ensure_dir(self):
        if self.dir_loaded or self.idx_mm is None:
            return
        dir_off, nkinds, _fsize = self._read_header()
        self.dir_loaded = True
        seen = 0
        while dir_off and seen < nkinds:
            (link,) = struct.unpack_from("<I", self.idx_mm, dir_off)
            pos = dir_off + 8
            while pos + DIR_ENTRY.size <= dir_off + PAGE and seen < nkinds:
                (kind, root_off, cnt, a, b, c, d, _pad) = DIR_ENTRY.unpack_from(
                    self.idx_mm, pos)
                self.kind_dir[kind] = (root_off, cnt, (a, b, c, d))
                pos += DIR_ENTRY.size
                seen += 1
            dir_off = link

    # ------------------------------------------------------------- public API
    def apply(self, changes):
        if not isinstance(changes, dict):
            raise ValueError("changes must be a dict")
        norm = []
        seen = set()
        for sid, val in changes.items():
            if not _is_int(sid) or sid < 0:
                raise ValueError(f"invalid sample id: {sid!r}")
            if sid in seen:
                raise ValueError(f"duplicate sample id: {sid}")
            seen.add(sid)
            if val is None:
                norm.append((sid, 0, 0, 0, 0))
                continue
            if not isinstance(val, (tuple, list)) or len(val) != 3:
                raise ValueError(f"invalid change for {sid}: {val!r}")
            kind, x, y = val
            if not _is_int(kind):
                raise ValueError(f"invalid kind for {sid}: {kind!r}")
            _check_coord(x, "x")
            _check_coord(y, "y")
            norm.append((sid, kind, x, y, 1))

        fcntl.flock(self._lock_f.fileno(), fcntl.LOCK_EX)
        try:
            # pick up frames (and any compaction epoch) committed by other
            # workstations before deciding what is held or available
            self._refresh_if_remapped()
            # whole-batch conflict check: held samples cannot change at all.
            # the held bitmap + overlay + WAL-replayed holds are sufficient,
            # so the full token ledger need not be loaded here
            for sid, _k, _x, _y, _op in norm:
                if self._leaf_is_held(sid):
                    raise ValueError(f"sample {sid} is currently held")
            payload = struct.pack("<QI", self._next_lsn(), len(norm))
            for sid, kind, x, y, op in norm:
                payload += struct.pack("<qqiib", sid, kind, x, y, op)
                if op == 0:
                    self._state_delete(sid)
                else:
                    self._state_upsert(sid, kind, x, y, ALIVE)
            self._write_frame(WAL_APPLY, payload)
            self._maybe_checkpoint(len(norm))
        finally:
            self._unlock()

    def nearest(self, kind, x, y):
        if not _is_int(kind):
            raise ValueError("invalid kind")
        _check_coord(x, "x")
        _check_coord(y, "y")

        # Exclusive lock for every operation: flock is per open-file-description,
        # so two workstations (threads or processes) serialise cleanly and there
        # is no shared->exclusive upgrade race.  Queries do no I/O beyond mmap
        # page faults and never fsync, so this stays fast.
        fcntl.flock(self._lock_f.fileno(), fcntl.LOCK_EX)
        try:
            self._refresh_if_remapped()
            # no full token ledger load: held bitmap + overlay decide holds
            return self._nearest_locked(kind, x, y)
        finally:
            fcntl.flock(self._lock_f.fileno(), fcntl.LOCK_UN)

    def take(self, token, kind, x, y):
        self._validate_take_args(token, kind, x, y)
        fcntl.flock(self._lock_f.fileno(), fcntl.LOCK_EX)
        try:
            self._refresh_if_remapped()
            self._ensure_tokens()
            if token in self.tokens:
                rec = self.tokens[token]
                if rec[0] != kind or rec[1] != x or rec[2] != y:
                    raise ValueError("token reused with different parameters")
                return rec[3] if rec[3] >= 0 else None

            sid = self._nearest_locked(kind, x, y)
            status = ST_TAKEN if sid is not None else ST_UNFULFILLED
            self.tokens[token] = (kind, x, y, sid if sid is not None else -1, status)
            if sid is not None:
                self._stale_holds.discard(sid)
                self._state_mark_held(sid, token)
            payload = struct.pack("<Q", self._next_lsn()) + _enc_token(token)
            payload += struct.pack("<qiiqB", kind, x, y,
                                   sid if sid is not None else -1, status)
            self._write_frame(WAL_TAKE, payload)
            return sid
        finally:
            self._unlock()

    def return_sample(self, token):
        if isinstance(token, bool) or token is None:
            raise ValueError("invalid token")
        if not (_is_int(token) or isinstance(token, str)):
            raise ValueError("invalid token")
        fcntl.flock(self._lock_f.fileno(), fcntl.LOCK_EX)
        try:
            self._refresh_if_remapped()
            self._ensure_tokens()
            rec = self.tokens.get(token)
            if rec is None:
                raise ValueError("unknown token")
            if rec[4] != ST_TAKEN:
                return None  # already returned / unfulfilled: idempotent no-op
            kind, x, y, sid, _st = rec
            self.tokens[token] = (kind, x, y, sid, ST_RETURNED)
            if sid >= 0:
                self._state_free(sid)
            payload = struct.pack("<Q", self._next_lsn()) + _enc_token(token)
            payload += struct.pack("<qiiq", kind, x, y, sid)
            self._write_frame(WAL_RETURN, payload)
            return None
        finally:
            self._unlock()

    def lookup(self, token):
        if isinstance(token, bool) or token is None:
            raise ValueError("invalid token")
        if not (_is_int(token) or isinstance(token, str)):
            raise ValueError("invalid token")
        fcntl.flock(self._lock_f.fileno(), fcntl.LOCK_EX)
        try:
            self._refresh_if_remapped()
            self._ensure_tokens()
            rec = self.tokens.get(token)
            if rec is None:
                return None
            kind, x, y, sid, status = rec
            return {
                "token": token,
                "kind": kind,
                "x": x,
                "y": y,
                "sample": sid if sid >= 0 else None,
                "status": _STATUS_NAME[status],
            }
        finally:
            fcntl.flock(self._lock_f.fileno(), fcntl.LOCK_UN)

    def compact(self):
        fcntl.flock(self._lock_f.fileno(), fcntl.LOCK_EX)
        try:
            # fold in everything other workstations committed before rebuild
            self._refresh_if_remapped()
            self._ensure_tokens()
            self._checkpoint()
        finally:
            self._unlock()

    def close(self):
        if getattr(self, "_lock_f", None) is None:
            return
        try:
            if self.wal_f is not None:
                self._sync_wal()
                self.wal_f.close()
                self.wal_f = None
            for mm in (self.snap_mm, self.idx_mm, self.tok_mm):
                if mm is not None:
                    mm.close()
            if self.held_bm is not None:
                self.held_bm.close()
        finally:
            self.snap_mm = self.idx_mm = self.tok_mm = None
            self.held_bm = None
            fcntl.flock(self._lock_f.fileno(), fcntl.LOCK_UN)
            self._lock_f.close()
            self._lock_f = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    # --------------------------------------------------------------- validate
    def _validate_take_args(self, token, kind, x, y):
        if isinstance(token, bool) or token is None or not (
            _is_int(token) or isinstance(token, str)
        ):
            raise ValueError("invalid token")
        if isinstance(token, str) and (len(token) == 0 or len(token.encode("utf-8")) > 1024):
            raise ValueError("invalid token length")
        if not _is_int(kind):
            raise ValueError("invalid kind")
        _check_coord(x, "x")
        _check_coord(y, "y")

    # ------------------------------------------------------------- locking io
    def _manifest_epoch(self):
        try:
            with open(os.path.join(self.path, "manifest.json"),
                      "r", encoding="utf-8") as f:
                return json.load(f).get("epoch", 0)
        except OSError:
            return self.epoch

    def _refresh_if_remapped(self):
        """Another process may have compacted: pick up the new epoch files.

        Must be called while holding the exclusive lock.  A changed epoch
        means new snapshot/index/sidecar/bitmap files plus a truncated WAL,
        so the in-memory mmap/overlay state is rebuilt from scratch.
        """
        if self._manifest_epoch() == self.epoch:
            if self._wal_grew():
                self._catchup()
            return
        # tear down current mappings and reload like a fresh open
        for mm in (self.snap_mm, self.idx_mm, self.tok_mm):
            if mm is not None:
                mm.close()
        if self.held_bm is not None:
            self.held_bm.close()
        if self.wal_f is not None:
            self.wal_f.close()
            self.wal_f = None
        self.snap_mm = self.idx_mm = self.tok_mm = None
        self.held_bm = None
        self.overlay.clear()
        self.overlay_kinds.clear()
        self.tokens.clear()
        self.held_by_id.clear()
        self._stale_holds.clear()
        self._tokens_loaded = False
        self.dir_loaded = False
        self.kind_dir = {}
        self.lsn = 0
        self._last_cp = 0
        self._open_locked()

    def _wal_grew(self):
        try:
            return os.path.getsize(self.wal_path) > self._wal_pos
        except OSError:
            return False

    def _catchup(self):
        if not self._wal_grew():
            return
        # continue from the last applied byte; never re-apply old frames
        self._wal_pos = self._replay_wal(self._wal_pos)

    def _next_lsn(self):
        self.lsn += 1
        return self.lsn

    def _ensure_tokens(self):
        if self._tokens_loaded:
            return
        self._tokens_loaded = True
        if self.tok_mm is not None:
            magic, _ver, cnt = TOK_HEAD.unpack_from(self.tok_mm, 0)
            if magic != MAGIC_TOK:
                raise ValueError("corrupt token file")
            pos = TOK_HEAD.size
            for _ in range(cnt):
                tok, pos = _dec_token(self.tok_mm, pos)
                kind, x, y, sid, status = struct.unpack_from("<qiiqB", self.tok_mm, pos)
                pos += 25
                if tok not in self.tokens:  # WAL frames are newer
                    self.tokens[tok] = (kind, x, y, sid, status)
                if status == ST_TAKEN and sid >= 0 and sid not in self._stale_holds:
                    self.held_by_id.setdefault(sid, tok)

    # ------------------------------------------------------------- nearest NN
    def _leaf_is_held(self, sid):
        """Authoritative hold test usable before the token ledger is loaded.

        Precedence: live overlay (newest WAL state) > in-memory holds from
        WAL replay > checkpoint-held bitmap (older on-disk state).
        """
        ov = self.overlay.get(sid)
        if ov is not None:
            return ov[3] == HELD
        if sid in self.held_by_id:
            return True
        if self.held_bm is not None and sid in self.held_bm:
            return True
        return False

    def _nearest_locked(self, kind, x, y):
        qu, qv = x + y, x - y
        best_d = None
        best_id = None

        def consider(sid, d):
            nonlocal best_d, best_id
            if best_d is None or d < best_d or (d == best_d and sid < best_id):
                best_d = d
                best_id = sid

        # 1) spatial index over the snapshot
        if self.idx_mm is not None:
            self._ensure_dir()
            entry = self.kind_dir.get(kind)
            if entry is not None:
                root_off, _cnt, _bbox = entry
                heap = [(0, root_off)]
                while heap:
                    _d0, off = heapq.heappop(heap)
                    ntype, count = NODE_HEAD.unpack_from(self.idx_mm, off)
                    base = off + 8
                    if ntype == NODE_LEAF:
                        for i in range(count):
                            p = base + i * 20
                            sid, u, v, flags = LEAF_STRUCT.unpack_from(self.idx_mm, p)
                            if sid in self.overlay or self._leaf_is_held(sid):
                                continue
                            du = abs(u - qu)
                            dv = abs(v - qv)
                            consider(sid, du if du >= dv else dv)
                    else:
                        children = []
                        for i in range(count):
                            p = base + i * 24
                            a, b, c, d, child = INTERNAL_STRUCT.unpack_from(self.idx_mm, p)
                            du = 0
                            if qu < a:
                                du = a - qu
                            elif qu > b:
                                du = qu - b
                            dv = 0
                            if qv < c:
                                dv = c - qv
                            elif qv > d:
                                dv = qv - d
                            md = du if du >= dv else dv
                            if best_d is None or md <= best_d:
                                children.append((md, child))
                        children.sort(reverse=True)
                        for md, child in children:
                            heapq.heappush(heap, (md, child))

        # 2) live overlay / pending entries
        if self.snap_mm is None:
            for slot in self.p_kind_slots.get(kind, ()):  # tuple() default for empty
                if self.p_id2slot.get(self.p_ids[slot]) != slot:
                    continue
                if self.p_flags[slot] != ALIVE or self.p_kind[slot] != kind:
                    continue
                sid = self.p_ids[slot]
                d = abs(self.p_x[slot] - x) + abs(self.p_y[slot] - y)
                consider(sid, d)
        else:
            # scan the live overlay directly; it is bounded by the checkpoint
            # threshold so a separate per-kind index cannot drift out of sync
            for sid, rec in self.overlay.items():
                k2, sx, sy, flags = rec
                if k2 != kind or flags != ALIVE:
                    continue
                d = abs(sx - x) + abs(sy - y)
                consider(sid, d)

        return best_id

    # ------------------------------------------------------------ checkpoint
    def _maybe_checkpoint(self, batch_size=1):
        if self.snap_mm is None:
            total = len(self.p_ids)
            if total >= PENDING_CP_FIRST and total >= self._last_cp * PENDING_CP_GROW:
                self._checkpoint()
                self._last_cp = total
            return
        # steady state: keep the WAL (and cold replay) small; bulk calls use
        # geometric growth so loading N records costs only O(N) total rebuild work
        if len(self.overlay) >= OVERLAY_CP_SLOTS and (
            batch_size >= 1000 or len(self.overlay) >= self._last_cp * PENDING_CP_GROW
        ):
            self._checkpoint()
            self._last_cp = max(1, self._logical_total())

    def _logical_total(self):
        if self.snap_mm is None:
            return len(self.p_ids)
        return self.snap_count + sum(
            1 for sid, rec in self.overlay.items()
            if rec[3] != TOMB and self._snap_find(sid) is None
        ) - sum(1 for rec in self.overlay.values() if rec[3] == TOMB)

    def _iter_logical(self):
        """Yield (id, kind, x, y, flags) for every live record, id sorted.

        Streaming two-way merge between the id-sorted snapshot and the small
        live overlay, so memory stays O(overlay) rather than O(total records).
        """
        if self.snap_mm is None:
            order = sorted(range(len(self.p_ids)), key=lambda s: self.p_ids[s])
            for slot in order:
                if self.p_flags[slot] == TOMB:
                    continue
                yield (self.p_ids[slot], self.p_kind[slot],
                       self.p_x[slot], self.p_y[slot], self.p_flags[slot])
            return

        overlay_sorted = sorted(self.overlay.items())  # [(sid,(k,x,y,f)), ...]
        n = self.snap_count
        oi = 0
        for i in range(n):
            off = PAGE + i * 32
            sid, kind, x, y, flags, _pad = SAMPLE_STRUCT.unpack_from(
                self.snap_mm, off)
            # drain overlay ids that sort before this snapshot id (inserts)
            while oi < len(overlay_sorted) and overlay_sorted[oi][0] < sid:
                osid, rec = overlay_sorted[oi]
                oi += 1
                if rec[3] != TOMB:
                    yield (osid,) + rec
            # apply overlay entry for this snapshot id, if present
            if oi < len(overlay_sorted) and overlay_sorted[oi][0] == sid:
                _osid, rec = overlay_sorted[oi]
                oi += 1
                if rec[3] != TOMB:
                    yield (sid,) + rec
            else:
                yield sid, kind, x, y, flags
        # remaining overlay-only inserts
        while oi < len(overlay_sorted):
            osid, rec = overlay_sorted[oi]
            oi += 1
            if rec[3] != TOMB:
                yield (osid,) + rec

    def _checkpoint(self):
        new_epoch = self.epoch + 1
        tmp_smp = os.path.join(self.path, f"tmp.samples.{new_epoch}.dat")
        tmp_idx = os.path.join(self.path, f"tmp.index.{new_epoch}.dat")
        tmp_tok = os.path.join(self.path, f"tmp.tokens.{new_epoch}.dat")
        tmp_held = os.path.join(self.path, f"tmp.held.{new_epoch}.dat")
        # the token ledger (and hence authoritative held set) must be current
        self._ensure_tokens()

        # ---- pass 1: write id-sorted samples; append index records to
        # per-kind shard files so memory stays bounded by one kind at a time
        shard_dir = os.path.join(self.path, f"tmp.shards.{new_epoch}")
        os.makedirs(shard_dir, exist_ok=True)
        shard_handles = {}
        kind_counts = {}
        total = 0
        held = 0
        try:
            with open(tmp_smp, "wb") as sf:
                sf.write(b"\0" * PAGE)
                for sid, kind, x, y, _flags in self._iter_logical():
                    # held_by_id is the authoritative hold state; overlay
                    # flags can lag behind WAL returns replayed before the
                    # lazy token sidecar was loaded
                    flags = HELD if sid in self.held_by_id else ALIVE
                    sf.write(SAMPLE_STRUCT.pack(sid, kind, x, y, flags, 0))
                    total += 1
                    if flags == HELD:
                        held += 1
                    hf = shard_handles.get(kind)
                    if hf is None:
                        hf = open(os.path.join(shard_dir, f"k{kind}.bin"), "wb")
                        shard_handles[kind] = hf
                        kind_counts[kind] = 0
                    hf.write(LEAF_STRUCT.pack(sid, x + y, x - y, flags))
                    kind_counts[kind] += 1
                sf.flush()
                os.fsync(sf.fileno())

            # pad/fill sample header
            with open(tmp_smp, "r+b") as sf:
                sf.seek(0)
                sf.write(FILE_HEAD.pack(MAGIC_SMP, 1, PAGE, 0, 0, total, new_epoch))
                sf.flush()
                os.fsync(sf.fileno())

            for hf in shard_handles.values():
                hf.flush()
                os.fsync(hf.fileno())
                hf.close()
            shard_handles = {}

            # ---- build the BVH index, one kind at a time
            with open(tmp_idx, "wb") as idx_f:
                idx_f.write(b"\0" * PAGE)      # placeholder file header
                dir_pages = [bytearray(PAGE)]
                dir_used = [0]

                def write_node(buf):
                    off = idx_f.tell()
                    idx_f.write(buf)
                    return off

                def write_leaf(chunk):
                    buf = bytearray(PAGE)
                    NODE_HEAD.pack_into(buf, 0, NODE_LEAF, len(chunk))
                    au = bu = chunk[0][1]
                    av = bv = chunk[0][2]
                    p = 8
                    for sid, u, v, flags in chunk:
                        LEAF_STRUCT.pack_into(buf, p, sid, u, v, flags)
                        p += 20
                        if u < au:
                            au = u
                        if u > bu:
                            bu = u
                        if v < av:
                            av = v
                        if v > bv:
                            bv = v
                    return write_node(buf), (au, bu, av, bv)

                def write_internal(children):
                    # children: list of (offset, bbox)
                    buf = bytearray(PAGE)
                    NODE_HEAD.pack_into(buf, 0, NODE_INTERNAL, len(children))
                    au = min(b[0] for _, b in children)
                    bu = max(b[1] for _, b in children)
                    av = min(b[2] for _, b in children)
                    bv = max(b[3] for _, b in children)
                    p = 8
                    for child, (a, b, c, dd) in children:
                        INTERNAL_STRUCT.pack_into(buf, p, a, b, c, dd, child)
                        p += 24
                    return write_node(buf), (au, bu, av, bv)

                def build(items):
                    # Morton order keeps spatially nearby points together;
                    # fill leaves to capacity, then group nodes bottom-up with
                    # a fixed fanout so leaves are dense and the tree is a
                    # balanced low-overlap BVH.
                    items.sort(key=lambda t: _morton_key(t[1], t[2]))
                    level = []
                    for i in range(0, len(items), LEAF_CAP):
                        level.append(write_leaf(items[i:i + LEAF_CAP]))
                    while len(level) > 1:
                        nxt = []
                        for i in range(0, len(level), INTERNAL_FANOUT):
                            nxt.append(write_internal(level[i:i + INTERNAL_FANOUT]))
                        level = nxt
                    return level[0]

                dir_entries = []
                for kind in sorted(kind_counts):
                    n = kind_counts[kind]
                    raw = open(os.path.join(shard_dir, f"k{kind}.bin"), "rb").read()
                    items = list(LEAF_STRUCT.iter_unpack(raw))
                    root_off, (a, b, c, d) = build(items)
                    ent = DIR_ENTRY.pack(kind, root_off, n, a, b, c, d, 0)
                    if dir_used[0] >= (PAGE - 8) // DIR_ENTRY.size:
                        dir_pages.append(bytearray(PAGE))
                        dir_used[0] = 0
                    page = dir_pages[-1]
                    pos = 8 + dir_used[0] * DIR_ENTRY.size
                    page[pos:pos + DIR_ENTRY.size] = ent
                    dir_used[0] += 1
                    dir_entries.append(kind)

                # write kind directory pages, chained
                dir_start = idx_f.tell()
                link = 0
                for i, page in enumerate(dir_pages):
                    if i + 1 < len(dir_pages):
                        link = idx_f.tell() + PAGE
                    NODE_HEAD.pack_into(page, 0, link, 0)
                    idx_f.write(page)
                idx_f.flush()
                os.fsync(idx_f.fileno())
                fsize = idx_f.tell()

                idx_f.seek(0)
                idx_f.write(FILE_HEAD.pack(MAGIC_IDX, 1, PAGE, dir_start, fsize,
                                           len(dir_entries), new_epoch))
                idx_f.flush()
                os.fsync(idx_f.fileno())
        finally:
            for hf in shard_handles.values():
                hf.close()
            shutil.rmtree(shard_dir, ignore_errors=True)

        # ---- token sidecar
        with open(tmp_tok, "wb") as tf:
            tf.write(b"\0" * TOK_HEAD.size)
            cnt = 0
            for tok in sorted(self.tokens, key=lambda t: (type(t).__name__, str(t))):
                kind, x, y, sid, status = self.tokens[tok]
                tf.write(_enc_token(tok))
                tf.write(struct.pack("<qiiqB", kind, x, y, sid, status))
                cnt += 1
            tf.flush()
            os.fsync(tf.fileno())
            tf.seek(0)
            tf.write(TOK_HEAD.pack(MAGIC_TOK, 1, cnt))
            tf.flush()
            os.fsync(tf.fileno())

        # ---- held bitmap (page-on-demand, keeps cold queries under budget)
        max_id = max(self.held_by_id, default=0)
        n_pages = max(1, (max_id // (HELD_WORDS_PER_PAGE * 64)) + 1)
        with open(tmp_held, "wb") as hf:
            head = HELD_HEAD.pack(MAGIC_HELD, 1, PAGE, max_id)
            hf.write(head + b"\0" * (PAGE - len(head)))  # pad head to a full page
            words = [0] * (n_pages * HELD_WORDS_PER_PAGE)
            for sid in self.held_by_id:
                words[sid // 64] |= 1 << (sid % 64)
            page = bytearray(PAGE)
            for pi in range(n_pages):
                for wi in range(HELD_WORDS_PER_PAGE):
                    struct.pack_into("<Q", page, wi * 8,
                                     words[pi * HELD_WORDS_PER_PAGE + wi])
                hf.write(page)
            hf.flush()
            os.fsync(hf.fileno())

        # ---- atomic manifest swap.  Restart the WAL sequence first: the new
        # snapshot/sidecar already contain every committed frame, so the WAL
        # starts fresh at lsn 1 and the manifest records wal_lsn 0.
        self.wal_f.seek(0)
        self.wal_f.truncate()
        self.wal_f.flush()
        os.fsync(self.wal_f.fileno())
        self.wal_f.seek(0, os.SEEK_END)
        self._wal_pos = 0
        self._wal_unflushed = 0
        self.lsn = 0
        self._last_cp = 0

        smp_name = f"samples.{new_epoch}.dat"
        idx_name = f"index.{new_epoch}.dat"
        tok_name = f"tokens.{new_epoch}.dat"
        held_name = f"held.{new_epoch}.dat"
        os.replace(tmp_smp, os.path.join(self.path, smp_name))
        os.replace(tmp_idx, os.path.join(self.path, idx_name))
        os.replace(tmp_tok, os.path.join(self.path, tok_name))
        os.replace(tmp_held, os.path.join(self.path, held_name))
        man = {
            "epoch": new_epoch,
            "samples": smp_name,
            "index": idx_name,
            "tokens": tok_name,
            "held": held_name,
            "max_id": max_id,
            "wal_lsn": self.lsn,
            "count": total,
            "held_count": held,
        }
        man_tmp = os.path.join(self.path, "manifest.tmp")
        with open(man_tmp, "w", encoding="utf-8") as f:
            json.dump(man, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(man_tmp, os.path.join(self.path, "manifest.json"))
        self._fsync_dir()

        # ---- switch runtime state
        old_files = []
        if self.snap_mm is not None:
            old_files += [
                os.path.join(self.path, f"samples.{self.epoch}.dat"),
                os.path.join(self.path, f"index.{self.epoch}.dat"),
            ]
            if self.tok_path:
                old_files.append(self.tok_path)
            if self.held_path:
                old_files.append(self.held_path)
        for mm in (self.snap_mm, self.idx_mm, self.tok_mm):
            if mm is not None:
                mm.close()
        if self.held_bm is not None:
            self.held_bm.close()
        self.snap_mm = self._map(os.path.join(self.path, smp_name))
        self.idx_mm = self._map(os.path.join(self.path, idx_name))
        self.snap_file = os.path.join(self.path, smp_name)
        self.idx_file = os.path.join(self.path, idx_name)
        self.tok_mm = self._map(os.path.join(self.path, tok_name))
        self.tok_path = os.path.join(self.path, tok_name)
        self.held_path = os.path.join(self.path, held_name)
        self.held_bm = HeldBitmap(self.held_path, max_id)
        self.epoch = new_epoch
        self.snap_count = total
        self.kind_dir = {}
        self.dir_loaded = False
        self._tokens_loaded = False

        self.overlay.clear()
        self.overlay_kinds.clear()
        self.p_ids = array.array("q")
        self.p_kind = array.array("q")
        self.p_x = array.array("i")
        self.p_y = array.array("i")
        self.p_flags = array.array("b")
        self.p_id2slot = {}
        self.p_kind_slots = {}
        self.held_by_id = {}
        # the freshly written sidecar/bitmap now reflect the authoritative
        # held state, so stale WAL shadows are no longer needed
        self._stale_holds.clear()
        self._ensure_tokens()  # rebuild held set from sidecar

        for of in old_files:
            try:
                os.unlink(of)
            except OSError:
                pass

        # reclaim the large per-kind build lists / shard tuples so pymalloc
        # returns free arenas instead of holding the build peak as RSS
        gc.collect()

    def _fsync_dir(self):
        fd = os.open(self.path, os.O_RDONLY)
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)


def open_store(path):
    return Store(path)
