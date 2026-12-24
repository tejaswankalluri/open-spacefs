"""Writes golden_v1.hex: segment format v1, encoded from the package doc alone.

Shares no code with the Go encoder. Run: python3 golden_v1.py > golden_v1.hex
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


def s(b):
    return uv(len(b)) + b


def bid(x):
    return bytes([x]) * 16


def sha(b):
    return hashlib.sha256(b).digest()


STREAM_A, STREAM_B = bid(0xA1), bid(0xB2)
DATA, META, NEW = bid(0xD1), bid(0xE2), bid(0xD3)

last_dir = 1


def folder(ino):
    """0 if it is the directory written last (at first the top one), else 1 and the number."""
    global last_dir
    if ino == last_dir:
        return b"\0"
    last_dir = ino
    return b"\x01" + u64(ino)


def place(d, name):
    """Where an inode is before the change."""
    return folder(d) + s(name.encode())


COPY, CAFE = "empty (conflict h 2026-12-25)", "caf\u00e9.txt"
lines = []


def out(b, comment):
    lines.append((b, comment))


def ref(pack, off, n, seed):
    # pack | codec | cipher | offset | stored length | length | hash
    return pack + b"\0\0" + uv(off) + uv(n) + uv(n) + sha(seed)


# Floors
out(uv(1), "one floor")
out(uv(0) + STREAM_B + uv(300), "stream 0 = B, below 300")

# Transaction 1: packs
out(uv(1) + STREAM_A + uv(7) + uv(3), "txn: stream 1 = A, n 7, 3 records")
out(b"\x07" + uv(0) + DATA + uv(16777216) + b"\x01", "pack add: pack 0, data")
out(b"\x07" + uv(1) + META + uv(4096) + b"\x02", "pack add: pack 1, meta")
out(b"\x07" + uv(2) + NEW + uv(5000) + b"\x01", "pack add: pack 2, data")

# Transaction 2: namespace
out(uv(0) + uv(300) + uv(11), "txn: stream 0, n 300, 11 records")
out(b"\x01" + folder(1) + s(b"docs") + u64(100) + b"\x02" + uv(0o755) + u64(-1),
    "create dir docs (100) in the top directory")
out(b"\x01" + folder(100) + s("caf\u00e9.txt".encode()) + u64(101) + b"\x01" + uv(0o644)
    + u64(1766620800123456789) + u64(0x1111) + b"\0" + b"\0" + uv(3),
    "create file 101 in 100, version 0x1111, 3 chunks")
out(b"\x01" + ref(uv(0), 16, 1048576, b"one"), "chunk: packed")
out(b"\x02" + s(b"hello"), "chunk: inline")
out(b"\x03" + uv(4194304) + sha(b"legacy"), "chunk: legacy")
out(b"\x01" + folder(1) + s(b"empty (conflict h 2026-12-25)") + u64(102) + b"\x01" + uv(0) + u64(0)
    + u64(0x2222) + b"\x01" + u64(55) + b"\0" + uv(0), "create empty file 102, a copy of 55")
out(b"\x01" + folder(1) + s(b"link") + u64(103) + b"\x03" + uv(0o777) + u64(5) + s(b"../x"),
    "create symlink 103")
out(b"\x02" + u64(102) + place(1, COPY) + u64(0x2222) + u64(0x3333) + u64(9) + b"\x01" + uv(70000000000)
    + uv(2) + ref(uv(1), 16, 1000, b"p0") + uv(34359738368)
    + ref(uv(1), 1016, 900, b"p1") + uv(35640261632)
    + uv(2) + DATA + NEW, "write 102: paged content, 2 pages, 2 packs")
out(b"\x03" + u64(101) + place(100, CAFE) + b"\x03" + uv(0o600) + u64(12), "attr 101: mode and mtime")
out(b"\x03" + u64(1) + b"\x01" + uv(0o700), "attr of the top directory: mode")
out(b"\x04" + u64(103) + place(1, "link") + folder(1) + s(b"new") + b"\0", "rename 103 to new")
out(b"\x04" + u64(103) + place(1, "new") + folder(100) + s("caf\u00e9.txt".encode()) + b"\x01" + u64(101),
    "rename 103 over 101")
out(b"\x05" + u64(103) + place(100, CAFE), "remove 103")
out(b"\x06" + u64(200) + u64(100), "alias 200 to 100")

# Transaction 3: pack life cycle
out(uv(0) + uv(301) + uv(2), "txn: stream 0, n 301, 2 records")
out(b"\x08" + uv(0) + b"\x02", "pack 0 is retiring")
out(b"\x09" + uv(0) + ref(uv(2), 16, 1048576, b"one"), "remap chunk one from pack 0 to 2")

# Transaction 4: nothing to do
out(uv(1) + uv(8) + uv(0), "txn: stream 1, n 8, no records")

# Transaction 5: forgetting. These types were added before any release.
out(uv(0) + uv(302) + uv(7), "txn: stream 0, n 302, 7 records")
out(b"\x0a" + u64(101) + place(100, CAFE) + u64(0x1111) + b"\0" + uv(2), "relocate 101 at version 0x1111, 2 chunks")
out(b"\x01" + ref(uv(2), 16, 1048576, b"one"), "chunk: packed")
out(b"\x02" + s(b"hello"), "chunk: inline")
out(b"\x08" + uv(0) + b"\x03", "pack 0 is deleted")
out(b"\x0b" + uv(0), "forget pack 0")
out(b"\x08" + uv(1) + b"\x04", "pack 1 is barred")
out(b"\x0c" + u64(200), "drop alias 200")
out(b"\x0d" + uv(2) + bid(0xC3), "drop stream 2 = C")
out(b"\x0d" + uv(1), "drop stream 1")

body = b"".join(b for b, _ in lines)
head = (b"OSFSMLOG" + struct.pack("<HBBI", 1, 0, 0, len(body)) + u64(0x1122334455)
        + u64(1766620800000) + bid(0x77) + bid(0x88) + bid(0x99))
assert len(head) == 80
lines.insert(0, (head, "header"))
lines.append((sha(head + body), "SHA-256 of everything before"))
for b, comment in lines:
    print("#", comment)
    h = b.hex()
    for i in range(0, len(h), 96):
        print(h[i:i + 96])
