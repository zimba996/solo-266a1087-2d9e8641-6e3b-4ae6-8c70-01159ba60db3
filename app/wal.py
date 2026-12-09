"""Append-only WAL for torque calibration curve pairs.

Record layout (all integers big-endian)::

    magic        4 bytes   b"TWAL"
    version      8 bytes   uint64, per-station monotonic
    ts_ns        8 bytes   uint64, commit timestamp (time.time_ns())
    payload_len  4 bytes   uint32
    payload      payload_len bytes (UTF-8 JSON)
    crc32        4 bytes   uint32 over version|ts_ns|payload_len|payload

A record is valid only when it is fully present on disk and its CRC
matches. A torn tail (partial header/payload, bad magic, bad CRC)
invalidates everything from that point on; recovery truncates the file
at the end of the last valid record before accepting new appends.
"""
from __future__ import annotations

import os
import struct
import time
import zlib
from dataclasses import dataclass, field

MAGIC = b"TWAL"
HEADER = struct.Struct(">4sQQI")  # magic, version, ts_ns, payload_len
CRC = struct.Struct(">I")
MAX_PAYLOAD_BYTES = 16 * 1024 * 1024


@dataclass
class WalRecord:
    version: int
    ts_ns: int
    payload: bytes
    offset: int  # offset of the record header in the file
    length: int  # total record length in bytes


def encode_record(version: int, ts_ns: int, payload: bytes) -> bytes:
    header = HEADER.pack(MAGIC, version, ts_ns, len(payload))
    crc = zlib.crc32(header[4:] + payload) & 0xFFFFFFFF
    return header + payload + CRC.pack(crc)


def _fsync_dir(dirpath: str) -> None:
    fd = os.open(dirpath or ".", os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def append_record(
    path: str,
    version: int,
    payload: bytes,
    *,
    chunk_bytes: int = 0,
    chunk_delay_s: float = 0.0,
) -> int:
    """Append one record and fsync it. Returns the record length in bytes.

    chunk_bytes/chunk_delay_s exist only to slow the write down for the
    kill-mid-write demo (fault injection); both are 0 in normal operation.
    """
    data = encode_record(version, time.time_ns(), payload)
    with open(path, "ab") as f:
        if chunk_bytes > 0 and len(data) > chunk_bytes:
            for i in range(0, len(data), chunk_bytes):
                f.write(data[i : i + chunk_bytes])
                f.flush()
                if chunk_delay_s:
                    time.sleep(chunk_delay_s)
        else:
            f.write(data)
        f.flush()
        os.fsync(f.fileno())
    _fsync_dir(os.path.dirname(path))
    return len(data)


def truncate(path: str, size: int) -> None:
    """Drop a torn tail: truncate the WAL to ``size`` bytes and fsync."""
    with open(path, "r+b") as f:
        f.truncate(size)
        f.flush()
        os.fsync(f.fileno())
    _fsync_dir(os.path.dirname(path))


@dataclass
class ScanResult:
    records: list[WalRecord] = field(default_factory=list)
    file_size: int = 0
    bytes_read: int = 0       # actual bytes read from disk, incl. torn tail
    valid_bytes: int = 0      # offset just past the last valid record
    torn_tail_bytes: int = 0  # bytes after valid_bytes that failed validation
    max_version: int = 0


def scan(path: str) -> ScanResult:
    """Read [0, size_at_start) and collect every fully valid record.

    Stops at the first invalid or incomplete record. ``bytes_read`` counts
    every byte actually read from disk, including the unusable torn tail.
    """
    result = ScanResult()
    size = os.path.getsize(path)
    result.file_size = size
    offset = 0
    torn = False
    with open(path, "rb") as f:
        while offset < size:
            header = f.read(min(HEADER.size, size - offset))
            result.bytes_read += len(header)
            if len(header) < HEADER.size:
                torn = True
                break
            magic, version, ts_ns, payload_len = HEADER.unpack(header)
            if magic != MAGIC or payload_len > MAX_PAYLOAD_BYTES:
                torn = True
                break
            body = f.read(min(payload_len + CRC.size, size - offset - HEADER.size))
            result.bytes_read += len(body)
            if len(body) < payload_len + CRC.size:
                torn = True
                break
            payload, crc_raw = body[:payload_len], body[payload_len:]
            (crc_expected,) = CRC.unpack(crc_raw)
            crc_actual = zlib.crc32(header[4:] + payload) & 0xFFFFFFFF
            if crc_actual != crc_expected:
                torn = True
                break
            result.records.append(
                WalRecord(
                    version=version,
                    ts_ns=ts_ns,
                    payload=payload,
                    offset=offset,
                    length=HEADER.size + payload_len + CRC.size,
                )
            )
            offset += HEADER.size + payload_len + CRC.size
    if result.records:
        result.valid_bytes = result.records[-1].offset + result.records[-1].length
        result.max_version = max(r.version for r in result.records)
    if torn:
        result.torn_tail_bytes = size - result.valid_bytes
    return result
