"""Writes records_v1.golden: the WAL payloads of internal/ingest, encoded from the
package doc alone.

Shares no code with the Go encoder. Run: python3 records_v1.py > records_v1.golden
Never change the output: a WAL that an old build left must stay readable. A new
layout gets a new version byte (or type) and a new file.

Each line is a name, the record type, Header.File and Header.Offset, and the
payload.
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


def s(text):
    return uv(len(text)) + text.encode()


def seqs(*numbers):
    out, last = uv(len(numbers)), 0
    for n in numbers:
        out += uv(n - last)
        last = n
    return out


NO, YES = b"\0", b"\1"
FILE, SYMLINK = b"\1", b"\3"
VERSION = b"\1"
STREAM = bytes([1, 2, 3]) + bytes(13)
PACK = bytes([9, 8, 7]) + bytes(13)
CREDIT = 1234567890123
WAL = u64(0xA1B2C3D4E5F60718)

# metalog.AppendContent: version 1, no pages, 2 chunks. The first use of a pack
# (number 0) is followed by its id.
content = (b"\1" + b"\0" + uv(2)
           + b"\1" + uv(0) + PACK + b"\0\0" + uv(16) + uv(700) + uv(700) + hashlib.sha256(b"x").digest()
           + b"\2" + uv(6) + b"inline")
content = uv(len(content)) + content


def record(name, typ, file, offset, payload):
    print(name, typ, file.hex(), offset, (VERSION + payload).hex())


def about(ino, other=0):
    return u64(ino) + u64(other)


info = (uv(77) + FILE + uv(1) + s("a.txt") + s("docs") + uv(0o644) + u64(123456789) + uv(706)
        + uv(78) + uv(5) + YES + YES + content)
bare = (uv(6) + b"\2" + uv(1) + s("d") + s("") + uv(0) + u64(0) + uv(0) + uv(6) + uv(0) + NO + NO)

record("stream", 1, bytes(16), 0, STREAM)
record("base", 2, about(77), 0, info)
record("base-without-content", 2, about(6), 0, bare)
record("data", 3, about(77, 123), 4096, b"some bytes")
record("truncate", 4, about(77, -5), 1 << 40, b"")
record("create", 5, about(300), 0,
       uv(300) + SYMLINK + uv(1) + s("l") + s("top") + uv(0o777) + u64(9) + s("to"))
record("setattr", 6, about(300), 0, uv(300) + YES + uv(0o640) + YES + u64(-5))
record("rename", 7, about(300, 77), 0,
       uv(300) + uv(4) + s("l") + uv(2) + s("m") + s("docs") + uv(77))
record("remove", 8, about(300), 0, uv(300) + uv(2) + s("m"))
record("intent", 9, bytes(16), 0,
       WAL + STREAM + uv(12) + u64(CREDIT) + seqs(3, 9, 200) + uv(7)
       + b"\1" + uv(300) + FILE + uv(1) + s("f") + s("top") + uv(0o600) + u64(4) + uv(8) + s("") + content
       + b"\2" + uv(300) + uv(8) + uv(9) + u64(5) + uv(1) + s("f") + s("top") + uv(0o600) + content
       + b"\3" + uv(300) + uv(9) + NO + YES + uv(0o640) + NO
       + b"\3" + uv(300) + uv(9) + YES + NO + YES + u64(-5)
       + b"\4" + uv(300) + uv(9) + YES + uv(2) + s("g") + s("docs") + uv(77) + uv(5)
       + b"\5" + uv(300) + uv(9)
       + b"\6" + PACK + uv(1000) + b"\1")
record("done", 10, bytes(16), 0,
       WAL + u64(CREDIT) + uv(400) + seqs(1, 2, 500) + seqs(2) + uv(2) + uv(300) + uv(301) + uv(0) + uv(301) + uv(302) + uv(77))
record("next", 11, about(77), 0, info)
record("lost", 12, about(77), 0, b"")
