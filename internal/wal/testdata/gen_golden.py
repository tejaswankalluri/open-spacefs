"""Writes testdata/golden, a log directory for TestGolden.

This follows the layout in doc.go and shares no code with the package, so that a
mistake made in both the encoder and the decoder still shows. The format is
frozen: if the output has to change, that needs a new format version.
"""
import pathlib
import struct


def crc32c(data):
    c = 0xFFFFFFFF
    for byte in data:
        c ^= byte
        for _ in range(8):
            c = c >> 1 ^ (0x82F63B78 if c & 1 else 0)
    return c ^ 0xFFFFFFFF


LOG = 0x1122334455667789


def header(magic, seg, first, prev_last, oldest, gaps=()):
    rest = struct.pack("<IQQQQQII", 1, LOG, seg, first, prev_last, oldest, len(gaps), 0)
    for gap in gaps:
        rest += struct.pack("<QQQ", *gap)
    return magic + struct.pack("<I", crc32c(rest)) + rest


def frame(lsn, seq, synced, typ, file, offset, payload):
    rest = struct.pack("<QQQIIH6x16sqQ", lsn, seq, synced, len(payload), crc32c(payload),
                       typ, file, offset, LOG)
    return b"WREC" + struct.pack("<I", crc32c(rest)) + rest + payload


def slot(kind, first, count, seg):
    rest = struct.pack("<IQQQ", kind, first, count, seg)
    return struct.pack("<I", crc32c(rest)) + rest


def rel(head, dead, *marks):
    return (head + (dead or bytes(32)) + b"".join(marks)).ljust(4096, b"\0")


A, B = bytes(range(16)), b"\xff" * 16
files = {
    # Record 1 has been relocated into segment 4; record 2 is live.
    "0000000000000001.wal": header(b"OSPWAL01", 1, 1, 0, 1)
    + frame(1, 1, 0, 1, A, 0, b"alpha")
    + frame(2, 2, 1, 0xFFFE, B, -5, b"bravo bravo"),
    "0000000000000001.rel": rel(header(b"OSPREL01", 1, 1, 0, 1), None, slot(2, 1, 1, 1)),
    # Segment 2 held LSN 3. It was deleted before segment 4 was created, whose
    # header explains the gap. Segment 3 held LSNs 4 and 5 and was deleted later.
    "0000000000000003.rel": rel(header(b"OSPREL01", 3, 4, 3, 1), slot(3, 0, 0, 3), slot(1, 4, 2, 3)),
    # Record 8 is released, 6 and 9 are live.
    "0000000000000004.wal": header(b"OSPWAL01", 4, 6, 5, 1, [(2, 1, 2)])
    + frame(6, 6, 5, 2, A, 1 << 40, b"charlie")
    + frame(7, 1, 6, 1, A, 0, b"alpha")
    + frame(8, 8, 7, 3, B, 7, b"released")
    + frame(9, 9, 8, 0, bytes(16), 0, b""),
    "0000000000000004.rel": rel(header(b"OSPREL01", 4, 6, 5, 1), None, slot(1, 8, 1, 4)),
}
rest = struct.pack("<IQQ", 1, LOG, 8)
files["synced"] = b"OSPSYN01" + struct.pack("<I", crc32c(rest)) + rest

out = pathlib.Path(__file__).parent / "golden"
out.mkdir(exist_ok=True)
for name, content in files.items():
    (out / name).write_bytes(content)
