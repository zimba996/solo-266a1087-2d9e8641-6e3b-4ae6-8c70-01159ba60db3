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
from .models import CurvePair
from .store import STATE_READY, STATE_RECOVERING, STATION_RE, Store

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


app = FastAPI(title="dyno-calib-api", version="1.0.0", lifespan=lifespan)


# --------------------------------------------------------------- helpers
def _check_station_id(station_id: str) -> None:
    if not STATION_RE.match(station_id):
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            detail="station_id must match ^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$",
        )


def _status_body(st) -> dict:
    return {
        "station_id": st.station_id,
        "state": st.recovery.state,
        "paused": st.recovery.paused,
        "current_version": st.version,
        "updated_at": st.updated_at,
        "recovery": st.recovery.as_dict(),
    }


# ------------------------------------------------------------- endpoints
@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.post("/stations/{station_id}/curves", status_code=status.HTTP_200_OK)
async def submit_curves(station_id: str, pair: CurvePair) -> dict:
    """Commit a loading+unloading curve pair.

    The whole pair is appended to the station WAL and fsync'd before the
    version receipt is returned. Accepted even while the station is still
    recovering; a committed version is immediately visible and is never
    rolled back by replay.
    """
    _check_station_id(station_id)
    curves = pair.model_dump()
    result = await store.submit(station_id, curves)
    return {"station_id": station_id, "committed": True, **result}


@app.get("/stations/{station_id}/curves")
def get_curves(station_id: str, response: Response) -> dict:
    """Return the newest fully committed curve pair and its version."""
    _check_station_id(station_id)
    st = store.get(station_id)
    if st is None or st.curves is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            detail={
                "error": "no committed curves for station",
                "state": st.recovery.state if st else "unknown",
            },
        )
    return {
        "station_id": station_id,
        "version": st.version,
        "state": st.recovery.state,
        "updated_at": st.updated_at,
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
    data = wal.encode_record(st.version_counter + 1, time.time_ns(), payload)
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
