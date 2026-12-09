"""Per-station state, WAL recovery and pausable replay.

Recovery runs in two phases:

1. ``startup_scan`` (synchronous, before the API serves traffic): every
   WAL file is scanned once, the actual bytes read are counted, a torn
   tail (half-written record) is detected and truncated so future
   appends never land behind garbage. Parsed records are kept in memory.

2. ``_replay`` (async, per station, pausable): the parsed records are
   applied to in-memory state one by one. A record is applied only if
   its version is newer than the currently visible version, so a curve
   committed *during* replay is never rolled back by replayed history.

Because phase 2 works from memory, ``bytes_read`` reported for recovery
is exactly what phase 1 read from disk.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone

from . import wal

log = logging.getLogger("dyno.store")

STATION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")

STATE_READY = "ready"
STATE_RECOVERING = "recovering"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass
class RecoveryInfo:
    state: str = STATE_READY
    paused: bool = False
    file_size_bytes: int = 0
    bytes_read: int = 0  # actual disk bytes read during the startup scan
    valid_bytes: int = 0
    torn_tail_bytes: int = 0
    records_found: int = 0
    records_applied: int = 0
    records_skipped: int = 0  # valid records not applied (older than visible)
    wal_max_version: int = 0
    started_at: str | None = None
    finished_at: str | None = None

    def as_dict(self) -> dict:
        return {
            "state": self.state,
            "paused": self.paused,
            "file_size_bytes": self.file_size_bytes,
            "bytes_read": self.bytes_read,
            "valid_bytes": self.valid_bytes,
            "torn_tail_bytes": self.torn_tail_bytes,
            "records_found": self.records_found,
            "records_applied": self.records_applied,
            "records_skipped": self.records_skipped,
            "records_remaining": max(
                0, self.records_found - self.records_applied - self.records_skipped
            ),
            "wal_max_version": self.wal_max_version,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
        }


@dataclass
class StationState:
    station_id: str
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    pause_gate: asyncio.Event = field(default_factory=asyncio.Event)
    version_counter: int = 0  # source of next version: max(WAL, assigned)
    version: int = 0  # newest version visible to readers
    curves: dict | None = None  # {"loading": [...], "unloading": [...]}
    updated_at: str | None = None
    recovery: RecoveryInfo = field(default_factory=RecoveryInfo)
    pending: list = field(default_factory=list)  # wal.WalRecord to replay
    replay_task: asyncio.Task | None = None

    def __post_init__(self) -> None:
        self.pause_gate.set()  # not paused


class Store:
    def __init__(
        self,
        data_dir: str,
        *,
        replay_start_delay_s: float = 0.0,
        replay_record_delay_s: float = 0.0,
        write_chunk_bytes: int = 0,
        write_chunk_delay_s: float = 0.0,
    ) -> None:
        self.wal_dir = os.path.join(data_dir, "wal")
        os.makedirs(self.wal_dir, exist_ok=True)
        self.replay_start_delay_s = replay_start_delay_s
        self.replay_record_delay_s = replay_record_delay_s
        self.write_chunk_bytes = write_chunk_bytes
        self.write_chunk_delay_s = write_chunk_delay_s
        self._stations: dict[str, StationState] = {}

    # ---------------------------------------------------------- helpers
    def wal_path(self, station_id: str) -> str:
        return os.path.join(self.wal_dir, f"{station_id}.wal")

    def get_or_create(self, station_id: str) -> StationState:
        st = self._stations.get(station_id)
        if st is None:
            st = StationState(station_id=station_id)
            self._stations[station_id] = st
        return st

    def get(self, station_id: str) -> StationState | None:
        return self._stations.get(station_id)

    def stations(self) -> dict[str, StationState]:
        return dict(self._stations)

    # --------------------------------------------------------- recovery
    def startup_scan(self) -> None:
        """Scan every WAL once, truncate torn tails, queue replay records."""
        for name in sorted(os.listdir(self.wal_dir)):
            if not name.endswith(".wal"):
                continue
            station_id = name[: -len(".wal")]
            st = self.get_or_create(station_id)
            result = wal.scan(self.wal_path(station_id))
            rec = st.recovery
            rec.state = STATE_RECOVERING
            rec.paused = False
            rec.file_size_bytes = result.file_size
            rec.bytes_read = result.bytes_read
            rec.valid_bytes = result.valid_bytes
            rec.torn_tail_bytes = result.torn_tail_bytes
            rec.records_found = len(result.records)
            rec.wal_max_version = result.max_version
            rec.started_at = _now_iso()
            st.version_counter = result.max_version
            st.pending = list(result.records)
            if result.torn_tail_bytes:
                wal.truncate(self.wal_path(station_id), result.valid_bytes)
            log.info(
                "recovery scan station=%s file_size=%d bytes_read=%d "
                "valid_bytes=%d torn_tail_bytes=%d records=%d wal_max_version=%d",
                station_id,
                result.file_size,
                result.bytes_read,
                result.valid_bytes,
                result.torn_tail_bytes,
                len(result.records),
                result.max_version,
            )

    def start_replay_tasks(self) -> None:
        for st in self._stations.values():
            if st.recovery.state == STATE_RECOVERING:
                st.replay_task = asyncio.create_task(self._replay(st))

    async def _replay(self, st: StationState) -> None:
        sid = st.station_id
        try:
            if self.replay_start_delay_s:
                await asyncio.sleep(self.replay_start_delay_s)
            for record in st.pending:
                await st.pause_gate.wait()  # blocks while replay is paused
                if self.replay_record_delay_s:
                    await asyncio.sleep(self.replay_record_delay_s)
                async with st.lock:
                    if record.version > st.version:
                        payload = json.loads(record.payload)
                        st.curves = payload["curves"]
                        st.version = record.version
                        st.updated_at = payload["committed_at"]
                        st.recovery.records_applied += 1
                    else:
                        # A curve committed during replay is newer; never
                        # roll back to a replayed older version.
                        st.recovery.records_skipped += 1
            st.pending = []
            st.recovery.state = STATE_READY
            st.recovery.paused = False
            st.recovery.finished_at = _now_iso()
            log.info(
                "replay done station=%s applied=%d skipped=%d version=%d",
                sid,
                st.recovery.records_applied,
                st.recovery.records_skipped,
                st.version,
            )
        except Exception:
            log.exception("replay failed station=%s", sid)
            raise

    # ----------------------------------------------------------- writes
    async def submit(self, station_id: str, curves: dict) -> dict:
        """Append the whole curve pair to the WAL, fsync, then publish.

        The version is assigned and the in-memory state updated only
        after the record is durably on disk.
        """
        st = self.get_or_create(station_id)
        async with st.lock:
            st.version_counter += 1
            version = st.version_counter
            committed_at = _now_iso()
            payload = json.dumps(
                {"curves": curves, "committed_at": committed_at},
                separators=(",", ":"),
            ).encode("utf-8")
            nbytes = await asyncio.to_thread(
                wal.append_record,
                self.wal_path(station_id),
                version,
                payload,
                chunk_bytes=self.write_chunk_bytes,
                chunk_delay_s=self.write_chunk_delay_s,
            )
            st.version = version
            st.curves = curves
            st.updated_at = committed_at
            log.info(
                "commit station=%s version=%d record_bytes=%d state=%s",
                station_id,
                version,
                nbytes,
                st.recovery.state,
            )
        return {
            "version": version,
            "wal_record_bytes": nbytes,
            "committed_at": committed_at,
            "state": st.recovery.state,
        }

    # ------------------------------------------------------ pause/resume
    def pause_replay(self, station_id: str) -> StationState:
        st = self._stations.get(station_id)
        if st is None:
            raise KeyError(station_id)
        if st.recovery.state != STATE_RECOVERING:
            raise RuntimeError("replay not in progress")
        st.pause_gate.clear()
        st.recovery.paused = True
        log.info("replay paused station=%s", station_id)
        return st

    def resume_replay(self, station_id: str) -> StationState:
        st = self._stations.get(station_id)
        if st is None:
            raise KeyError(station_id)
        if st.recovery.state != STATE_RECOVERING:
            raise RuntimeError("replay not in progress")
        st.pause_gate.set()
        st.recovery.paused = False
        log.info("replay resumed station=%s", station_id)
        return st
