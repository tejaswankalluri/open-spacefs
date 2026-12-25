"""Writes golden_v1.hex: a checkpoint in format v1, encoded from the package docs alone.

Shares no code with the Go encoder. Run: python3 golden_v1.py > golden_v1.hex
The first line has offset, length and SHA-256 of the top page; then comes the pack.
Never change the output; a new format version gets a new file.
"""

import hashlib
import struct


def uv(n):
    out = b""
    while n >= 0x80:
        out += bytes([n & 0x7F | 0x80])
        n >>= 7
    return out + bytes([n])


def u64(n):
    return struct.pack("<Q", n & (1 << 64) - 1)


def be(n):
    return struct.pack(">Q", n)


def bid(x):
    return bytes([x]) * 16


def sha(b):
    return hashlib.sha256(b).digest()


SELF, OTHER = bid(0x5E), bid(0x0F)
DATA, OLD, NEW = bid(0xD1), bid(0xD0), bid(0xD3)
A, B, C = bid(0xA1), bid(0xB2), bid(0xC3)

# --- The pack -------------------------------------------------------------

chunks = []  # (offset, bytes)
end = 16


def ref(off, n, h):
    return b"\0\0" + uv(off) + uv(n) + uv(n) + h


def store(page):
    """Adds a page and returns its ref."""
    global end
    off = end
    chunks.append((off, page))
    end += len(page)
    return ref(off, len(page), sha(page))


# --- Pages ----------------------------------------------------------------


def header(kind, table, run):
    return b"OSFSPAGE" + struct.pack("<HBBBBH", 1, kind, table, run, 0, 0)


def key(before, k):
    n = 0
    while n < min(len(before), len(k)) and before[n] == k[n]:
        n += 1
    return uv(n) + uv(len(k) - n) + k[n:]


def leaf(table, run, rows):
    out, before = header(3, table, run) + uv(len(rows)), b""
    for k, v in rows:
        out += key(before, k) + uv(len(v)) + v
        before = k
    return out


def pmap(table, run, leaves):
    """leaves: (first key, rows, pack id, ref)"""
    ids = []
    for _, _, p, _ in leaves:
        if p not in ids:
            ids.append(p)
    out, before = header(2, table, run) + uv(len(ids)) + b"".join(ids) + uv(len(leaves)), b""
    for first, n, p, r in leaves:
        out += key(before, first) + uv(n) + uv(ids.index(p)) + r
        before = first
    return out


# --- The state ------------------------------------------------------------


def packed(names, p, off, n, seed):
    """A chunk of a content. A pack is named by its number, and at first by its id."""
    out = b"\x01"
    if p in names:
        out += uv(names.index(p))
    else:
        out += uv(len(names)) + p
        names.append(p)
    return out + ref(off, n, sha(seed))


names = []
short = b"\x01\0" + uv(3) + packed(names, DATA, 16, 1000, b"one") + b"\x02" + uv(5) + b"hello" + (
    b"\x03" + uv(4194304) + sha(b"legacy"))
short_size = 1000 + 5 + 4194304
names = []
long = b"\x01\0" + uv(20) + b"".join(packed(names, DATA, 2000 + 100 * i, 100, b"p%d" % i) for i in range(20))
assert len(long) > 512
empty = b"\x01\0" + uv(0)

MTIME = 1766620800123456789
CAFE = "caf\u00e9.txt".encode()

entries = {
    be(0): u64(1) + b"\x02" + uv(0o755) + u64(0),
    be(1) + b"big": u64(102) + b"\x01" + uv(0o644) + u64(7) + u64(0x2222) + b"\x02" + uv(2000) + uv(len(long)) + sha(long),
    be(1) + b"docs": u64(100) + b"\x02" + uv(0o700) + u64(-1),
    be(1) + b"link": u64(103) + b"\x03" + uv(0o777) + u64(5) + b"../x",
    be(100) + CAFE: u64(101) + b"\x01" + uv(0o600) + u64(MTIME) + u64(0x1111) + b"\0" + uv(short_size) + short,
    be(100) + b"copy": u64(104) + b"\x01" + uv(0) + u64(0) + u64(0x3333) + b"\x01" + u64(55) + uv(0) + empty,
}


def place(k):
    return be(struct.unpack("<Q", entries[k][:8])[0]), k


tables = {
    1: entries,
    2: {be(1) + be(102) + b"\0\0": long},
    3: dict(place(k) for k in entries),
    4: {be(200): u64(100)},
    5: {be(55) + be(0x3333): u64(104)},
    6: {DATA: uv(16777216) + b"\x01\x01", OLD: uv(5000) + b"\x01\x02", NEW: uv(4096) + b"\x02\x01"},
    7: {OLD + sha(b"one"): DATA + ref(16, 1000, sha(b"one"))},
    8: {A: uv(7), B: uv(300)},
    9: {A + be(9): uv(2) + uv(41), B + be((1 << 64) - 1): uv(0) + uv(42)},
    10: {be(101): uv(5)},
}

# What the first run of table 1 and 3 has instead: an old mode, a file that is gone,
# and not yet the copy. Table 1 has two leaves there.
old_entries = dict(entries)
old_entries[be(1) + b"docs"] = u64(100) + b"\x02" + uv(0o755) + u64(-1)
old_entries[be(1) + b"gone"] = u64(105) + b"\x02" + uv(0) + u64(0)
del old_entries[be(100) + b"copy"]
second = {
    be(1) + b"docs": entries[be(1) + b"docs"],
    be(1) + b"gone": b"",
    be(100) + b"copy": entries[be(100) + b"copy"],
}

runs = {t: ([sorted(rows.items())], []) for t, rows in tables.items()}
x = sorted(old_entries.items())
runs[1] = ([x[:3], x[3:]], [sorted(second.items())])

maps = {}
for t, (first, changes) in runs.items():
    maps[t] = []
    for r, leaves in enumerate((first, changes)):
        stored = [(rows[0][0], len(rows), SELF, store(leaf(t, r, rows))) for rows in leaves]
        maps[t].append(stored)

out = b""
for t in range(1, 11):
    rows = tables[t]
    total = 0
    if t != 2:
        for k, v in rows.items():
            h = sha(bytes([t]) + struct.pack("<I", len(k)) + k + v)
            total = (total + int.from_bytes(h, "little")) % (1 << 256)
    out += bytes([t]) + uv(len(rows)) + total.to_bytes(32, "little")
    for r in (0, 1):
        leaves = maps[t][r]
        if not leaves:
            out += uv(0)
            continue
        out += uv(1) + key(b"", leaves[0][0]) + uv(len(leaves)) + uv(sum(x[1] for x in leaves)) + (
            SELF + store(pmap(t, r, leaves)))

top = header(1, 0, 0) + bid(0x77) + u64(42) + bid(0x99) + u64(1766620800000) + bid(0x88) + b"\x0a" + out
top += uv(0)
top += uv(1) + OTHER + uv(123456) + uv(40) + bid(0x5D)
top_off = end
store(top)

# --- Footer and trailer, from the doc of package pack ---------------------

footer = b"\x02\0\0\0" + struct.pack("<I", len(chunks)) + SELF
for off, c in chunks:
    footer += sha(c) + struct.pack("<IIIBBH", off, len(c), len(c), 0, 0, 0)
body = b"OSFSPACK" + struct.pack("<HB5x", 1, 2) + b"".join(c for _, c in chunks) + footer
tail = struct.pack("<IHH", len(footer), 1, 0) + b"OSFSPEND"
print("top", top_off, len(top), sha(top).hex())
body += sha(footer + tail) + tail
h = body.hex()
for i in range(0, len(h), 96):
    print(h[i:i + 96])
