"""Measure bytes actually paged in from data files via /proc/self/pagemap.

mmap reads do not pass through read(), so counting read() calls understates
cold-query I/O.  On Linux, /proc/self/maps gives the virtual address of each
file mapping and /proc/self/pagemap reports which pages are resident.  A page
that becomes resident between two snapshots was faulted in (including kernel
readahead), which is exactly the data pulled from the file.
"""
import os

PAGE_SIZE = 4096
_PAGEMAP_FD = None


def _pagemap_fd():
    global _PAGEMAP_FD
    if _PAGEMAP_FD is None:
        _PAGEMAP_FD = os.open("/proc/self/pagemap", os.O_RDONLY)
    return _PAGEMAP_FD


def mapping_bases():
    """Map absolute file path -> lowest mapped virtual address."""
    bases = {}
    with open("/proc/self/maps") as f:
        for line in f:
            parts = line.split()
            if len(parts) < 6:
                continue
            path = parts[-1]
            if not path.startswith("/"):
                continue
            start = int(parts[0].split("-")[0], 16)
            old = bases.get(path)
            if old is None or start < old:
                bases[path] = start
    return bases


def resident_pages(vaddr, length):
    n = length // PAGE_SIZE
    if n <= 0:
        return 0
    fd = _pagemap_fd()
    os.lseek(fd, (vaddr // PAGE_SIZE) * 8, os.SEEK_SET)
    data = os.read(fd, n * 8)
    return sum(1 for i in range(n) if data[i * 8 + 7] & 0x80)


class IoMeter:
    """Resident-page delta for a store's file-backed mappings."""

    def __init__(self, store):
        self.store = store
        self._before = {}
        self._bm_before = 0

    def _files(self):
        out = []
        if self.store.snap_mm is not None:
            out.append(("snap", self.store.snap_file, self.store.snap_mm))
        if self.store.idx_mm is not None:
            out.append(("idx", self.store.idx_file, self.store.idx_mm))
        if self.store.tok_mm is not None:
            out.append(("tok", self.store.tok_path, self.store.tok_mm))
        return out

    def snapshot(self):
        bases = mapping_bases()
        self._before = {}
        for key, path, mm in self._files():
            vaddr = bases.get(os.path.abspath(path))
            self._before[key] = (
                resident_pages(vaddr, len(mm)) if vaddr is not None else 0)
        bm = self.store.held_bm
        self._bm_before = len(bm._cache) if bm is not None else 0
        return self

    def delta_bytes(self):
        if not self._before:
            raise RuntimeError("call snapshot() first")
        bases = mapping_bases()
        pages = 0
        for key, path, mm in self._files():
            vaddr = bases.get(os.path.abspath(path))
            if vaddr is None:
                continue
            now = resident_pages(vaddr, len(mm))
            pages += max(0, now - self._before.get(key, 0))
        bm = self.store.held_bm
        if bm is not None:
            pages += max(0, len(bm._cache) - self._bm_before)
        return pages * PAGE_SIZE

    def __enter__(self):
        return self.snapshot()

    def __exit__(self, *exc):
        return False
