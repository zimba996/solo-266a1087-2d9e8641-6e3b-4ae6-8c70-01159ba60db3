"""Per-station state, WAL recovery and pausable replay.

Recovery runs in two phases:

1. ``startup_scan`` (synchronous, before the API serves traffic): every
   WAL file is scanned once, the actual bytes read are counted, a torn
   tail (half-written record) is detected and truncated so future
   appends never land behind garbage. Parsed records are kept in memory.
   The scan also determines the *final* part-replacement state (current
   work order, receipt, history) so a station with a confirmed
   replacement never serves pre-replacement curves — not even while
   replay is still running.

2. ``_replay`` (async, per station, pausable): the parsed curve records
   are applied to in-memory state one by one. A record is applied only
   if its version is newer than the currently visible version *and* its
   work order matches the station's current work order, so a curve
   committed *during* replay is never rolled back by replayed history
   and a curve written under a superseded work order never comes back.

Because phase 2 works from memory, ``bytes_read`` reported for recovery
is exactly what phase 1 read from disk.

Part replacement
----------------
A maintenance registration is itself a WAL record (``type=replacement``)
and takes effect only after it is fsync'd; a half-written registration
is dropped by the scan like any other torn record. Once active, the
station accepts only curve submissions carrying the current work order,
and parameter reads report ``pending_calibration`` until the current
work order's loading+unloading pair is durably committed.

Concurrency: ``StationState.lock`` guards versions/state, ``append_lock``
serializes WAL appends. A registration bumps ``epoch`` as soon as it is
accepted; a curve submission that started writing before that finds the
epoch changed after its fsync and is refused (409) instead of being
published — its durable WAL record stays on disk but is skipped forever
because its work order no longer matches.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

from . import wal

log = logging.getLogger("dyno.store")

STATION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")

STATE_READY = "ready"
STATE_RECOVERING = "recovering"

RECORD_TYPE_CURVES = "curves"
RECORD_TYPE_REPLACEMENT = "replacement"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class ConflictError(RuntimeError):
    """A request that conflicts with the station's replacement state.

    ``detail`` is the HTTP 409 body (a dict with an ``error`` code).
    """

    def __init__(self, code: str, **detail) -> None:
        super().__init__(code)
        self.code = code
        self.detail = {"error": code, **detail}


@dataclass
class RecoveryInfo:
    state: str = STATE_READY
    paused: bool = False
    file_size_bytes: int = 0
    bytes_read: int = 0  # actual disk bytes read during the startup scan
    valid_bytes: int = 0
    torn_tail_bytes: int = 0
    records_found: int = 0
    replacement_records: int = 0  # valid part-replacement records found
    records_applied: int = 0
    records_skipped: int = 0  # valid records not applied (older than visible)
    records_skipped_superseded: int = 0  # curves of a non-current work order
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
            "replacement_records": self.replacement_records,
            "records_applied": self.records_applied,
            "records_skipped": self.records_skipped,
            "records_skipped_superseded": self.records_skipped_superseded,
            "records_remaining": max(
                0,
                self.records_found
                - self.replacement_records
                - self.records_applied
                - self.records_skipped
                - self.records_skipped_superseded,
            ),
            "wal_max_version": self.wal_max_version,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
        }


@dataclass
class ReplacementInfo:
    """Part-replacement state of one station.

    ``active`` is true once a registration record is durably committed.
    ``history`` holds every confirmed work order, oldest first, including
    the current one; past work orders can never be re-enabled.
    """

    active: bool = False
    work_order: str | None = None
    receipt: str | None = None
    registered_at: str | None = None
    record_version: int = 0
    supersedes: str | None = None  # work order this registration replaced
    history: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return {
            "active": self.active,
            "work_order": self.work_order,
            "receipt": self.receipt,
            "registered_at": self.registered_at,
            "record_version": self.record_version,
            "supersedes": self.supersedes,
            "history": list(self.history),
        }


@dataclass
class StationState:
    station_id: str
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    append_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    pause_gate: asyncio.Event = field(default_factory=asyncio.Event)
    version_counter: int = 0  # source of next version: max(WAL, assigned)
    version: int = 0  # newest curve version visible to readers
    curves: dict | None = None  # {"loading": [...], "unloading": [...]}
    curves_work_order: str | None = None  # work order of the visible curves
    updated_at: str | None = None
    epoch: int = 0  # bumped when a replacement registration is accepted
    registration_in_flight: str | None = None  # work order being registered
    replacement: ReplacementInfo = field(default_factory=ReplacementInfo)
    recovery: RecoveryInfo = field(default_factory=RecoveryInfo)
    pending: list = field(default_factory=list)  # wal.WalRecord to replay
    replay_task: asyncio.Task | None = None

    def __post_init__(self) -> None:
        self.pause_gate.set()  # not paused

    def current_work_order(self) -> str | None:
        return self.replacement.work_order if self.replacement.active else None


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
        """Scan every WAL once, truncate torn tails, queue replay records.

        Replacement records are applied to in-memory replacement state
        here (synchronously): the final valid registration determines the
        current work order before the API serves any request. A torn
        (half-written) registration is discarded with the torn tail and
        never takes effect.
        """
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
            st.pending = []
            for record in result.records:
                payload = _parse_payload(record)
                if payload.get("type") == RECORD_TYPE_REPLACEMENT:
                    self._apply_replacement_record(st, record, payload)
                    rec.replacement_records += 1
                else:
                    # Curve records (incl. legacy ones without a type) are
                    # replayed asynchronously, filtered by work order.
                    st.pending.append(record)
            if result.torn_tail_bytes:
                wal.truncate(self.wal_path(station_id), result.valid_bytes)
            log.info(
                "recovery scan station=%s file_size=%d bytes_read=%d "
                "valid_bytes=%d torn_tail_bytes=%d records=%d replacements=%d "
                "wal_max_version=%d current_work_order=%s",
                station_id,
                result.file_size,
                result.bytes_read,
                result.valid_bytes,
                result.torn_tail_bytes,
                len(result.records),
                rec.replacement_records,
                result.max_version,
                st.current_work_order(),
            )

    @staticmethod
    def _apply_replacement_record(
        st: StationState, record: "wal.WalRecord", payload: dict
    ) -> None:
        rep = st.replacement
        rep.active = True
        rep.work_order = payload.get("work_order")
        rep.receipt = payload.get("receipt")
        rep.registered_at = payload.get("registered_at")
        rep.record_version = record.version
        rep.supersedes = payload.get("supersedes")
        rep.history.append(rep.work_order)
        # A confirmed replacement invalidates every older curve.
        st.curves = None
        st.curves_work_order = None
        st.updated_at = None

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
                    payload = json.loads(record.payload)
                    rec_wo = payload.get("work_order")  # None for legacy records
                    if rec_wo != st.current_work_order():
                        # Written under a superseded (or not yet existing)
                        # work order: never becomes visible again.
                        st.recovery.records_skipped_superseded += 1
                    elif record.version > st.version:
                        st.curves = payload["curves"]
                        st.curves_work_order = rec_wo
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
                "replay done station=%s applied=%d skipped=%d superseded=%d "
                "version=%d work_order=%s",
                sid,
                st.recovery.records_applied,
                st.recovery.records_skipped,
                st.recovery.records_skipped_superseded,
                st.version,
                st.current_work_order(),
            )
        except Exception:
            log.exception("replay failed station=%s", sid)
            raise

    # ----------------------------------------------------------- writes
    async def submit(
        self, station_id: str, curves: dict, work_order: str | None
    ) -> dict:
        """Append the whole curve pair to the WAL, fsync, then publish.

        The version is assigned up front; the in-memory state is updated
        only after the record is durably on disk *and* no part
        replacement was accepted while the write was in flight (epoch
        check). A superseded submission keeps its durable WAL record but
        is never published and never replayed.
        """
        st = self.get_or_create(station_id)
        async with st.lock:
            rep = st.replacement
            if rep.active:
                if work_order is None:
                    raise ConflictError(
                        "work_order_required",
                        message="part replacement registered; submit curves "
                        "with the current work order",
                        current_work_order=rep.work_order,
                    )
                if work_order != rep.work_order:
                    raise ConflictError(
                        "work_order_mismatch",
                        message="station only accepts curves for the current "
                        "work order",
                        current_work_order=rep.work_order,
                    )
            elif work_order is not None:
                raise ConflictError(
                    "no_active_replacement",
                    message="no part replacement registered for this station; "
                    "submit without a work order",
                )
            st.version_counter += 1
            version = st.version_counter
            epoch = st.epoch
            committed_at = _now_iso()
            payload = json.dumps(
                {
                    "type": RECORD_TYPE_CURVES,
                    "work_order": work_order,
                    "curves": curves,
                    "committed_at": committed_at,
                },
                separators=(",", ":"),
            ).encode("utf-8")
        async with st.append_lock:
            nbytes = await asyncio.to_thread(
                wal.append_record,
                self.wal_path(station_id),
                version,
                payload,
                chunk_bytes=self.write_chunk_bytes,
                chunk_delay_s=self.write_chunk_delay_s,
            )
        async with st.lock:
            if st.epoch != epoch:
                # A part replacement was accepted while this record was
                # being written. The record is durable but must never
                # become visible again; replay skips it by work order.
                log.info(
                    "commit superseded station=%s version=%d "
                    "current_work_order=%s",
                    station_id,
                    version,
                    st.current_work_order(),
                )
                raise ConflictError(
                    "superseded_by_replacement",
                    message="a part replacement was registered while this "
                    "submission was being written; the curve was not "
                    "published and will not take effect",
                    version=version,
                    record_durable=True,
                    current_work_order=(
                        st.current_work_order() or st.registration_in_flight
                    ),
                )
            if version > st.version:
                st.version = version
                st.curves = curves
                st.curves_work_order = work_order
                st.updated_at = committed_at
            log.info(
                "commit station=%s version=%d work_order=%s record_bytes=%d "
                "state=%s",
                station_id,
                version,
                work_order,
                nbytes,
                st.recovery.state,
            )
        return {
            "version": version,
            "work_order": work_order,
            "wal_record_bytes": nbytes,
            "committed_at": committed_at,
            "state": st.recovery.state,
        }

    async def register_replacement(self, station_id: str, work_order: str) -> dict:
        """Register a torque-sensor replacement for a station.

        The receipt is returned only after the registration record is
        fsync'd to the WAL. Re-reporting the current work order returns
        the original receipt without writing again; a work order that was
        confirmed before (and later superseded) is rejected.
        """
        st = self.get_or_create(station_id)
        async with st.lock:
            rep = st.replacement
            if rep.active and rep.work_order == work_order:
                # Idempotent re-report of the current work order.
                return {
                    "deduplicated": True,
                    "work_order": rep.work_order,
                    "receipt": rep.receipt,
                    "registered_at": rep.registered_at,
                    "record_version": rep.record_version,
                    "supersedes": rep.supersedes,
                    "state": st.recovery.state,
                }
            if work_order in rep.history:
                raise ConflictError(
                    "work_order_already_used",
                    message="work order was registered before and cannot be "
                    "re-enabled",
                    current_work_order=rep.work_order,
                )
            # Invalidate in-flight curve submissions immediately: any
            # submission that started writing before this point fails its
            # epoch check after fsync and is never published.
            st.epoch += 1
            st.registration_in_flight = work_order
            st.version_counter += 1
            version = st.version_counter
            registered_at = _now_iso()
            receipt = uuid.uuid4().hex
            supersedes = rep.work_order if rep.active else None
            payload = json.dumps(
                {
                    "type": RECORD_TYPE_REPLACEMENT,
                    "work_order": work_order,
                    "receipt": receipt,
                    "registered_at": registered_at,
                    "supersedes": supersedes,
                },
                separators=(",", ":"),
            ).encode("utf-8")
        # Activate while still holding the append lock so the in-memory
        # activation order always matches the on-disk record order.
        async with st.append_lock:
            async with st.lock:
                rep = st.replacement
                if rep.active and rep.work_order == work_order:
                    # A concurrent registration of the same work order won
                    # the append race; report its receipt instead of writing
                    # a duplicate record.
                    return {
                        "deduplicated": True,
                        "work_order": rep.work_order,
                        "receipt": rep.receipt,
                        "registered_at": rep.registered_at,
                        "record_version": rep.record_version,
                        "supersedes": rep.supersedes,
                        "state": st.recovery.state,
                    }
            try:
                nbytes = await asyncio.to_thread(
                    wal.append_record,
                    self.wal_path(station_id),
                    version,
                    payload,
                    chunk_bytes=self.write_chunk_bytes,
                    chunk_delay_s=self.write_chunk_delay_s,
                )
            except Exception:
                async with st.lock:
                    if st.registration_in_flight == work_order:
                        st.registration_in_flight = None
                raise
            async with st.lock:
                rep = st.replacement
                rep.active = True
                rep.work_order = work_order
                rep.receipt = receipt
                rep.registered_at = registered_at
                rep.record_version = version
                rep.supersedes = supersedes
                rep.history.append(work_order)
                st.registration_in_flight = None
                # Old curves stop being servable the moment the
                # registration is confirmed.
                st.curves = None
                st.curves_work_order = None
                st.updated_at = None
                log.info(
                    "replacement registered station=%s work_order=%s "
                    "record_version=%d record_bytes=%d supersedes=%s",
                    station_id,
                    work_order,
                    version,
                    nbytes,
                    supersedes,
                )
        return {
            "deduplicated": False,
            "work_order": work_order,
            "receipt": receipt,
            "registered_at": registered_at,
            "record_version": version,
            "wal_record_bytes": nbytes,
            "supersedes": supersedes,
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


def _parse_payload(record: "wal.WalRecord") -> dict:
    try:
        return json.loads(record.payload)
    except Exception:  # CRC already validated; be defensive anyway
        log.warning("unparseable payload at offset %d", record.offset)
        return {}
