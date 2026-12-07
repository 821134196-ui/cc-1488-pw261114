import os
import struct
import tempfile
import unittest

import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from objectcatalog import framing  # noqa: E402
from objectcatalog.model import OP_DEL, OP_PUT, CorruptFrame, TornTail  # noqa: E402


class FramingTests(unittest.TestCase):
    def test_frame_roundtrip(self):
        for key, value, op in [
            ("k", b"", OP_DEL),
            ("obj-0001", b"\x00\x01\x02\xff" * 100, OP_PUT),
            ("ünïcode-键", "值".encode() * 5, OP_PUT),
        ]:
            frame = framing.encode_frame(42, key, op, value)
            rec = framing.decode_frame_bytes(frame)
            self.assertEqual(rec.seq, 42)
            self.assertEqual(rec.key, key)
            self.assertEqual(rec.op, op)
            self.assertEqual(rec.value, b"" if op == OP_DEL else value)
            self.assertEqual(rec.frame_len, len(frame))

    def test_crc_detects_corruption(self):
        frame = bytearray(framing.encode_frame(1, "k", OP_PUT, b"hello"))
        frame[29] ^= 0xFF  # flip a payload byte (key starts at 27, value at 28)
        with self.assertRaises(CorruptFrame):
            framing.decode_frame_bytes(bytes(frame))

    def test_scan_offsets_and_torn_tail(self):
        d = tempfile.mkdtemp(prefix="ocat-frame-")
        path = os.path.join(d, "h.log")
        frames = [
            framing.encode_frame(1, "a", OP_PUT, b"x" * 10),
            framing.encode_frame(2, "b", OP_DEL),
            framing.encode_frame(3, "c", OP_PUT, b"y" * 20),
        ]
        with open(path, "wb") as f:
            for fr in frames:
                f.write(fr)
        recs = framing.scan_frames(path)
        self.assertEqual([r.seq for r in recs], [1, 2, 3])
        self.assertEqual(recs[1].op, OP_DEL)
        self.assertEqual(recs[2].offset, len(frames[0]) + len(frames[1]))

        # Append a partial frame (crash mid-append): scan reports the good end.
        good_len = sum(len(x) for x in frames)
        with open(path, "ab") as f:
            f.write(frames[0][:13])
        with self.assertRaises(TornTail) as cm:
            framing.scan_frames(path)
        self.assertEqual(cm.exception.valid_end, good_len)

        # A complete frame with a flipped CRC byte is corruption, not a tail.
        with open(path, "rb") as f:
            bad = bytearray(f.read())
        bad[good_len - 1] ^= 0xFF  # corrupt CRC of the last good frame
        with open(path, "wb") as f:
            f.write(bytes(bad))
        with self.assertRaises(CorruptFrame):
            framing.scan_frames(path)

    def test_cold_file_index_and_random_read(self):
        d = tempfile.mkdtemp(prefix="ocat-cold-")
        path = os.path.join(d, "c.cold")
        recs = [
            framing.Record(seq=3, key="b", op=OP_PUT, value=b"B" * 50,
                           offset=0, frame_len=0),
            framing.Record(seq=1, key="a", op=OP_PUT, value=b"A" * 10,
                           offset=0, frame_len=0),
            framing.Record(seq=4, key="a", op=OP_DEL, value=b"",
                           offset=0, frame_len=0),
        ]
        recs.sort(key=lambda r: (r.key, r.seq))
        meta = framing.build_cold_file(path, recs)
        self.assertEqual(meta["records"], 3)
        self.assertEqual(meta["size"], meta["data_bytes"] + meta["index_bytes"]
                         + meta["footer_bytes"])
        entries, footer = framing.read_cold_index(path)
        self.assertEqual([e["key"] for e in entries], ["a", "a", "b"])
        self.assertEqual([e["seq"] for e in entries], [1, 4, 3])
        # Random read through the index offset lands on the right frame.
        with open(path, "rb") as f:
            for e in entries:
                rec = framing.read_frame_at_handle(f, e["offset"])
                self.assertEqual(rec.seq, e["seq"])
                self.assertEqual(rec.key, e["key"])
        # Data-region scan stops before the index block.
        data_recs = framing.scan_frames(path, end=footer["data_bytes"])
        self.assertEqual(len(data_recs), 3)


if __name__ == "__main__":
    unittest.main()
