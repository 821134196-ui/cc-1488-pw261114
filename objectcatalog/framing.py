"""Binary framing for hot logs and cold files.

Data frame (big-endian)::

    magic(4)=OCAT ver(1)=1 flags(1) seq(u64) key_len(u32) val_len(u64) op(u8)
    key(utf-8) value(raw bytes) crc32(u32 over everything before the crc)

The same frame encoding is used inside hot WAL segments and cold merged files,
so a record can be moved tier-to-tier without re-encoding semantics (seq and
op are preserved).
"""
from __future__ import annotations

import os
import struct
import zlib
from typing import BinaryIO, Iterator, Optional

from .model import (
    COLD_MAGIC,
    FOOTER_SIZE,
    FOOTER_STRUCT,
    HEADER_SIZE,
    HEADER_STRUCT,
    INDEX_ENTRY_FIXED,
    INDEX_ENTRY_STRUCT,
    MAGIC,
    OP_DEL,
    OP_PUT,
    FRAME_VERSION,
    CorruptFrame,
    Record,
    TornTail,
)


def encode_frame(seq: int, key: str, op: int, value: bytes = b"", flags: int = 0) -> bytes:
    key_b = key.encode("utf-8")
    if op == OP_DEL:
        value = b""
    head = struct.pack(
        HEADER_STRUCT,
        MAGIC, FRAME_VERSION, flags, seq, len(key_b), len(value), op,
    )
    body = head + key_b + value
    crc = zlib.crc32(body) & 0xFFFFFFFF
    return body + struct.pack(">I", crc)


def frame_length(key_len: int, val_len: int) -> int:
    return HEADER_SIZE + key_len + val_len + 4


def decode_frame_bytes(buf: bytes, offset: int = 0) -> Record:
    """Decode one complete frame from ``buf`` starting at ``offset``."""
    if len(buf) - offset < HEADER_SIZE + 4:
        raise CorruptFrame(f"frame header too short at offset {offset}")
    magic, version, flags, seq, key_len, val_len, op = struct.unpack_from(
        HEADER_STRUCT, buf, offset
    )
    if magic != MAGIC:
        raise CorruptFrame(f"bad magic at offset {offset}: {magic!r}")
    if version != FRAME_VERSION:
        raise CorruptFrame(f"unsupported frame version {version}")
    total = frame_length(key_len, val_len)
    if len(buf) - offset < total:
        raise CorruptFrame(f"frame extends past buffer at offset {offset}")
    crc_stored = struct.unpack_from(">I", buf, offset + total - 4)[0]
    crc_calc = zlib.crc32(buf[offset:offset + total - 4]) & 0xFFFFFFFF
    if crc_stored != crc_calc:
        raise CorruptFrame(f"crc mismatch at offset {offset} key-seq {seq}")
    key = buf[offset + HEADER_SIZE: offset + HEADER_SIZE + key_len].decode("utf-8")
    vstart = offset + HEADER_SIZE + key_len
    value = buf[vstart: vstart + val_len]
    return Record(
        seq=seq, key=key, op=op, value=value,
        offset=offset, frame_len=total,
    )


def read_frame_at(path: str, offset: int) -> Record:
    """Random-read one frame from a file (used for point lookups)."""
    with open(path, "rb") as f:
        return read_frame_at_handle(f, offset)


def read_frame_at_handle(f: BinaryIO, offset: int) -> Record:
    """Random-read one frame from an already-open binary file handle."""
    f.seek(offset)
    head = f.read(HEADER_SIZE)
    if len(head) < HEADER_SIZE:
        raise CorruptFrame(f"short header at offset {offset}")
    magic, version, flags, seq, key_len, val_len, op = struct.unpack(
        HEADER_STRUCT, head
    )
    if magic != MAGIC:
        raise CorruptFrame(f"bad magic at offset {offset}")
    rest = f.read(key_len + val_len + 4)
    if len(rest) < key_len + val_len + 4:
        raise CorruptFrame(f"truncated frame at offset {offset}")
    rec = decode_frame_bytes(head + rest, 0)
    return Record(
        seq=rec.seq, key=rec.key, op=rec.op, value=rec.value,
        offset=offset, frame_len=rec.frame_len,
    )


def scan_frames(path: str, end: Optional[int] = None) -> list[Record]:
    """Scan a pure frame stream (hot log or the data region of a cold file).

    A truncated final frame (crash mid-append) raises :class:`TornTail` with
    ``valid_end`` set; a complete frame with a bad CRC raises CorruptFrame.
    """
    records: list[Record] = []
    size = os.path.getsize(path)
    limit = size if end is None else min(end, size)
    with open(path, "rb") as f:
        pos = 0
        while pos < limit:
            f.seek(pos)
            head = f.read(HEADER_SIZE)
            if len(head) < HEADER_SIZE:
                raise TornTail(
                    f"torn header at {path}:{pos} ({len(head)} bytes)", pos,
                )
            magic, version, flags, seq, key_len, val_len, op = struct.unpack(
                HEADER_STRUCT, head
            )
            if magic != MAGIC or version != FRAME_VERSION:
                # A bad magic at a frame boundary means corruption, not a tail.
                raise CorruptFrame(f"bad frame header at {path}:{pos}")
            total = frame_length(key_len, val_len)
            if pos + total > limit:
                raise TornTail(
                    f"torn frame at {path}:{pos} declares {total} bytes, "
                    f"only {limit - pos} available",
                    pos,
                )
            payload = f.read(total - HEADER_SIZE)
            if len(payload) < total - HEADER_SIZE:
                raise TornTail(f"torn payload at {path}:{pos}", pos)
            crc_stored = struct.unpack(">I", payload[-4:])[0]
            crc_calc = zlib.crc32(head + payload[:-4]) & 0xFFFFFFFF
            if crc_stored != crc_calc:
                raise CorruptFrame(f"crc mismatch at {path}:{pos} seq={seq}")
            key = payload[:key_len].decode("utf-8")
            value = payload[key_len: key_len + val_len]
            records.append(Record(
                seq=seq, key=key, op=op, value=value,
                offset=pos, frame_len=total,
            ))
            pos += total
    return records


# ------------------------------------------------------------ cold index
def encode_index_entry(key: str, seq: int, op: int, offset: int, frame_len: int) -> bytes:
    kb = key.encode("utf-8")
    return struct.pack(
        INDEX_ENTRY_STRUCT, len(kb), seq, op, offset, frame_len
    ) + kb


def decode_index_block(block: bytes) -> list[dict]:
    entries: list[dict] = []
    pos = 0
    while pos < len(block):
        (key_len, seq, op, offset, frame_len) = struct.unpack_from(
            INDEX_ENTRY_STRUCT, block, pos
        )
        pos += INDEX_ENTRY_FIXED
        key = block[pos: pos + key_len].decode("utf-8")
        pos += key_len
        entries.append({
            "key": key, "seq": seq, "op": op,
            "offset": offset, "frame_len": frame_len,
        })
    return entries


def build_cold_file(
    path: str,
    ordered_records: list[Record],
    fault_writer=None,
) -> dict:
    """Write an immutable cold file: sorted data frames + index block + footer.

    ``ordered_records`` must already be sorted by (key, seq). Returns file meta
    with exact sizes. ``fault_writer(n_bytes)`` is called as bytes are flushed
    so the demo can inject ENOSPC mid-write.
    """
    index_parts: list[bytes] = []
    data_len = 0
    with open(path, "wb") as f:
        for rec in ordered_records:
            frame = encode_frame(rec.seq, rec.key, rec.op, rec.value)
            if len(frame) != rec.frame_len:
                # Re-encoding must reproduce the exact frame length.
                rec = Record(rec.seq, rec.key, rec.op, rec.value,
                             rec.offset, len(frame))
            offset = data_len
            f.write(frame)
            if fault_writer is not None:
                fault_writer(len(frame))
            data_len += len(frame)
            index_parts.append(encode_index_entry(
                rec.key, rec.seq, rec.op, offset, len(frame)
            ))
        f.flush()
        os.fsync(f.fileno())
        index_block = b"".join(index_parts)
        index_offset = data_len
        f.write(index_block)
        if fault_writer is not None:
            fault_writer(len(index_block))
        f.flush()
        os.fsync(f.fileno())
        index_crc = zlib.crc32(index_block) & 0xFFFFFFFF
        footer = struct.pack(
            FOOTER_STRUCT, index_offset, len(index_block), index_crc, COLD_MAGIC
        )
        f.write(footer)
        f.flush()
        os.fsync(f.fileno())
    size = os.path.getsize(path)
    return {
        "size": size,
        "data_bytes": data_len,
        "index_bytes": len(index_block),
        "footer_bytes": FOOTER_SIZE,
        "records": len(ordered_records),
        "index_entries": decode_index_block(index_block),
    }


def read_cold_index(path: str) -> tuple[list[dict], dict]:
    """Read and validate the trailer index of a cold file."""
    size = os.path.getsize(path)
    if size < FOOTER_SIZE:
        raise CorruptFrame(f"cold file too small: {path}")
    with open(path, "rb") as f:
        f.seek(size - FOOTER_SIZE)
        footer = f.read(FOOTER_SIZE)
        index_offset, index_len, index_crc, magic = struct.unpack(
            FOOTER_STRUCT, footer
        )
        if magic != COLD_MAGIC:
            raise CorruptFrame(f"bad cold footer magic in {path}")
        if index_offset + index_len + FOOTER_SIZE != size:
            raise CorruptFrame(f"cold footer geometry mismatch in {path}")
        f.seek(index_offset)
        block = f.read(index_len)
    if len(block) != index_len or (zlib.crc32(block) & 0xFFFFFFFF) != index_crc:
        raise CorruptFrame(f"cold index crc mismatch in {path}")
    return decode_index_block(block), {
        "index_offset": index_offset,
        "index_len": index_len,
        "data_bytes": index_offset,
    }


def append_frame_to_file(f: BinaryIO, frame: bytes) -> int:
    offset = f.tell()
    f.write(frame)
    f.flush()
    os.fsync(f.fileno())
    return offset
