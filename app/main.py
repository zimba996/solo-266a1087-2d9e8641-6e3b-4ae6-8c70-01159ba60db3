"""FastAPI surface for the dynamometer torque-calibration parameter API.

Run with a single worker (the WAL and in-memory state are per-process):

    uvicorn app.main:app --host 0.0.0.0 --port 8000

Configuration via environment variables:
    DYNO_DATA_DIR                  data directory (default /data)
    DYNO_REPLAY_START_DELAY_MS     demo hook: delay before replay starts
    DYNO_REPLAY_RECORD_DELAY_MS    demo hook: delay per replayed record
    DYNO_WAL_WRITE_CHUNK_BYTES     demo hook: chunk size for WAL writes
    DYNO_WAL_WRITE_CHUNK_DELAY_MS  demo hook: delay per written chunk
    DYNO_TEST_HOOKS                "1" enables /admin/debug/* endpoints
"""
from __future__ import annotations

import json
import logging
import os
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Response, status

from . import wal
from .models import CurveSubmission, PartReplacementRequest
from .store import (
    STATE_READY,
    STATE_RECOVERING,
    STATION_RE,
    ConflictError,
    Store,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger("dyno.main")


def _ms(name: str, default: int = 0) -> float:
    return int(os.environ.get(name, str(default))) / 1000.0


store = Store(
    os.environ.get("DYNO_DATA_DIR", "/data"),
    replay_start_delay_s=_ms("DYNO_REPLAY_START_DELAY_MS"),
    replay_record_delay_s=_ms("DYNO_REPLAY_RECORD_DELAY_MS"),
    write_chunk_bytes=int(os.environ.get("DYNO_WAL_WRITE_CHUNK_BYTES", "0")),
    write_chunk_delay_s=_ms("DYNO_WAL_WRITE_CHUNK_DELAY_MS"),
)
TEST_HOOKS = os.environ.get("DYNO_TEST_HOOKS", "0") == "1"


@asynccontextmanager
async def lifespan(app: FastAPI):
    store.startup_scan()  # fast: validates WALs, counts bytes, drops torn tails
    store.start_replay_tasks()  # slow part: async, pausable, per station
    yield


app = FastAPI(title="dyno-calib-api", version="1.1.0", lifespan=lifespan)


# --------------------------------------------------------------- helpers
def _check_station_id(station_id: str) -> None:
    if not STATION_RE.match(station_id):
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            detail="station_id must match ^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$",
        )


def _conflict(exc: ConflictError) -> HTTPException:
    return HTTPException(status.HTTP_409_CONFLICT, detail=exc.detail)


def _status_body(st) -> dict:
    rep = st.replacement
    return {
        "station_id": st.station_id,
        "state": st.recovery.state,
        "paused": st.recovery.paused,
        "current_version": st.version,
        "updated_at": st.updated_at,
        "replacement": {
            **rep.as_dict(),
            # current work order has its loading+unloading pair on disk
            "calibrated": rep.active and st.curves is not None,
        },
        "recovery": st.recovery.as_dict(),
    }


# ------------------------------------------------------------- endpoints
@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.post("/stations/{station_id}/curves", status_code=status.HTTP_200_OK)
async def submit_curves(station_id: str, pair: CurveSubmission) -> dict:
    """Commit a loading+unloading curve pair.

    The whole pair is appended to the station WAL and fsync'd before the
    version receipt is returned. Accepted even while the station is still
    recovering; a committed version is immediately visible and is never
    rolled back by replay.

    Once a part replacement is registered for the station, the pair is
    accepted only with the current ``work_order``. A submission that was
    still being written when a replacement registration was confirmed is
    refused with 409 ``superseded_by_replacement`` — its WAL record stays
    on disk but never becomes visible again.
    """
    _check_station_id(station_id)
    curves = pair.model_dump(exclude={"work_order"})
    try:
        result = await store.submit(station_id, curves, pair.work_order)
    except ConflictError as exc:
        raise _conflict(exc)
    return {"station_id": station_id, "committed": True, **result}


@app.post("/stations/{station_id}/part-replacements")
async def register_part_replacement(
    station_id: str, req: PartReplacementRequest, response: Response
) -> dict:
    """Register a torque-sensor replacement for a station.

    The receipt is returned only after the registration record is fsync'd
    to the WAL. Re-reporting the current work order returns the original
    receipt without writing again (idempotent); a work order that was
    replaced before cannot be re-enabled (409 ``work_order_already_used``).
    """
    _check_station_id(station_id)
    try:
        result = await store.register_replacement(station_id, req.work_order)
    except ConflictError as exc:
        raise _conflict(exc)
    if not result["deduplicated"]:
        response.status_code = status.HTTP_201_CREATED
    return {"station_id": station_id, "registered": True, **result}


@app.get("/stations/{station_id}/curves")
def get_curves(station_id: str, response: Response) -> dict:
    """Return the newest fully committed curve pair and its version.

    A station with a confirmed part replacement reports
    ``pending_calibration`` (409) until the current work order's
    loading+unloading pair is durably committed — during replay as well.
    """
    _check_station_id(station_id)
    st = store.get(station_id)
    if st is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            detail={"error": "no committed curves for station", "state": "unknown"},
        )
    rep = st.replacement
    if rep.active and st.curves is None:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            detail={
                "error": "pending_calibration",
                "work_order": rep.work_order,
                "registered_at": rep.registered_at,
                "state": st.recovery.state,
            },
        )
    if st.curves is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            detail={
                "error": "no committed curves for station",
                "state": st.recovery.state,
            },
        )
    return {
        "station_id": station_id,
        "version": st.version,
        "state": st.recovery.state,
        "updated_at": st.updated_at,
        "work_order": st.curves_work_order,
        "loading": st.curves["loading"],
        "unloading": st.curves["unloading"],
    }


@app.get("/stations/{station_id}/status")
def station_status(station_id: str) -> dict:
    _check_station_id(station_id)
    st = store.get(station_id)
    if st is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail="unknown station")
    return _status_body(st)


@app.get("/admin/recovery")
def recovery_report() -> dict:
    """Per-station startup-recovery report, incl. actual bytes read."""
    return {
        "stations": {
            sid: _status_body(st) for sid, st in sorted(store.stations().items())
        }
    }


@app.post("/admin/stations/{station_id}/replay/pause")
def pause_replay(station_id: str) -> dict:
    _check_station_id(station_id)
    try:
        st = store.pause_replay(station_id)
    except KeyError:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail="unknown station")
    except RuntimeError as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, detail=str(exc))
    return {"station_id": station_id, "state": st.recovery.state, "paused": True}


@app.post("/admin/stations/{station_id}/replay/resume")
def resume_replay(station_id: str) -> dict:
    _check_station_id(station_id)
    try:
        st = store.resume_replay(station_id)
    except KeyError:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail="unknown station")
    except RuntimeError as exc:
        raise HTTPException(status.HTTP_409_CONFLICT, detail=str(exc))
    return {"station_id": station_id, "state": st.recovery.state, "paused": False}


@app.post("/admin/debug/torn-write")
def torn_write(station_id: str, fraction: float = 0.5) -> dict:
    """TEST HOOK: append only part of a record (no fsync of the rest).

    Simulates a record that was only half flushed to disk. The API keeps
    running; on the next restart recovery must discard the torn tail.
    """
    if not TEST_HOOKS:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail="not found")
    _check_station_id(station_id)
    st = store.get_or_create(station_id)
    payload = json.dumps(
        {"curves": {"loading": [], "unloading": []}, "committed_at": "torn"}
    ).encode()
    return _write_partial_record(station_id, st.version_counter + 1, payload, fraction)


@app.post("/admin/debug/torn-replacement")
def torn_replacement(
    station_id: str, work_order: str = "WO-TORN", fraction: float = 0.5
) -> dict:
    """TEST HOOK: append only part of a replacement registration record.

    Simulates a registration interrupted mid-write (e.g. power loss while
    flushing). On the next restart the half-written registration must be
    invalid: the station keeps serving its pre-registration state.
    """
    if not TEST_HOOKS:
        raise HTTPException(status.HTTP_404_NOT_FOUND, detail="not found")
    _check_station_id(station_id)
    st = store.get_or_create(station_id)
    payload = json.dumps(
        {
            "type": "replacement",
            "work_order": work_order,
            "receipt": "torn",
            "registered_at": "torn",
            "supersedes": None,
        }
    ).encode()
    return _write_partial_record(station_id, st.version_counter + 1, payload, fraction)


def _write_partial_record(
    station_id: str, version: int, payload: bytes, fraction: float
) -> dict:
    data = wal.encode_record(version, time.time_ns(), payload)
    fraction = min(max(fraction, 0.05), 0.95)
    partial = data[: int(len(data) * fraction)]
    with open(store.wal_path(station_id), "ab") as f:
        f.write(partial)
        f.flush()
    return {
        "station_id": station_id,
        "partial_bytes_written": len(partial),
        "full_record_bytes": len(data),
    }
