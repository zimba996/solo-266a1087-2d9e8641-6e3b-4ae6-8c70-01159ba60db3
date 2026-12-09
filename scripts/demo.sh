#!/usr/bin/env bash
# End-to-end demo for the dynamometer calibration parameter API.
#
#   MODE=compose ./scripts/demo.sh all      # docker compose (default)
#   MODE=local   ./scripts/demo.sh all      # plain uvicorn, same API calls
#
# Phases: load | restart | pause | kill | all
set -euo pipefail

MODE="${MODE:-compose}"
BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYBIN="${PYBIN:-python3}"
PORT="${PORT:-8000}"
DATA_DIR="${DATA_DIR:-/tmp/dyno-data}"
PID_FILE="${PID_FILE:-/tmp/dyno-api.pid}"
LOG_FILE="${LOG_FILE:-/tmp/dyno-api.log}"

# Demo/fault-injection knobs (must match docker-compose.yml in compose mode).
export DYNO_DATA_DIR="$DATA_DIR"
export DYNO_REPLAY_START_DELAY_MS="${DYNO_REPLAY_START_DELAY_MS:-2000}"
export DYNO_REPLAY_RECORD_DELAY_MS="${DYNO_REPLAY_RECORD_DELAY_MS:-300}"
export DYNO_WAL_WRITE_CHUNK_BYTES="${DYNO_WAL_WRITE_CHUNK_BYTES:-1024}"
export DYNO_WAL_WRITE_CHUNK_DELAY_MS="${DYNO_WAL_WRITE_CHUNK_DELAY_MS:-50}"
export DYNO_TEST_HOOKS=1

say()  { printf '\n\033[1m== %s ==\033[0m\n' "$*"; }
info() { printf '   %s\n' "$*"; }
die()  { printf '\033[31mFAIL: %s\033[0m\n' "$*" >&2; exit 1; }

# ---------------------------------------------------------------- server
api_up() {
  if [ "$MODE" = compose ]; then
    (cd "$ROOT" && docker compose up -d --build)
  else
    mkdir -p "$DATA_DIR"
    if [ -f "$PID_FILE" ] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
      return 0
    fi
    # exec so $! is the uvicorn pid itself, not a wrapper subshell.
    (
      cd "$ROOT" || exit 1
      exec nohup "$PYBIN" -m uvicorn app.main:app \
        --host 127.0.0.1 --port "$PORT" >"$LOG_FILE" 2>&1
    ) &
    echo $! >"$PID_FILE"
  fi
  wait_health
}

api_restart() {  # restart, keeping the existing data volume/directory
  say "restart API (data kept)"
  if [ "$MODE" = compose ]; then
    (cd "$ROOT" && docker compose restart api)
  else
    kill "$(cat "$PID_FILE")" 2>/dev/null || true
    for _ in $(seq 1 40); do
      kill -0 "$(cat "$PID_FILE")" 2>/dev/null || break
      sleep 0.25
    done
    rm -f "$PID_FILE"
    api_up
    return 0
  fi
  wait_health
}

api_kill9() {  # hard kill, then bring the service back (same data)
  say "kill -9 API mid-write, then restart (data kept)"
  if [ "$MODE" = compose ]; then
    (cd "$ROOT" && docker compose kill -s SIGKILL api && docker compose up -d)
  else
    kill -9 "$(cat "$PID_FILE")" 2>/dev/null || true
    sleep 0.5
    rm -f "$PID_FILE"
    api_up
    return 0
  fi
  wait_health
}

# ----------------------------------------------------------------- http
wait_health() {
  for _ in $(seq 1 120); do
    if curl -fsS --max-time 2 "$BASE_URL/health" >/dev/null 2>&1; then
      return 0
    fi
    if [ "$MODE" != compose ] && [ -f "$PID_FILE" ] \
       && ! kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
      tail -20 "$LOG_FILE" >&2 || true
      die "local API process exited; log tail above"
    fi
    sleep 0.5
  done
  die "API did not become healthy"
}

state_of() { curl -fsS "$BASE_URL/stations/$1/status" 2>/dev/null | jq -r .state; }

wait_ready() {  # wait_ready <station> [tries]
  local sid="$1" tries="${2:-90}" st=""
  for _ in $(seq 1 "$tries"); do
    st="$(state_of "$sid" || true)"
    [ "$st" = "ready" ] && return 0
    sleep 0.5
  done
  die "timeout waiting for $sid to become ready (last state: $st)"
}

post_curves() {  # post_curves <station> <file> -> version
  curl -fsS -X POST "$BASE_URL/stations/$1/curves" \
    -H 'Content-Type: application/json' --data-binary "@$2"
}

version_of() { curl -fsS "$BASE_URL/stations/$1/curves" | jq -r .version; }

expect_version() {  # expect_version <station> <version> <context>
  local got
  got="$(version_of "$1")"
  [ "$got" = "$2" ] || die "$3: expected $1 version $2, got $got"
  info "OK: $1 version == $got ($3)"
}

show_recovery() {
  say "startup recovery report (actual bytes read per station)"
  curl -fsS "$BASE_URL/admin/recovery" | jq -c \
    '.stations | to_entries[] | {station: .key,
        state: .value.state,
        current_version: .value.current_version,
        bytes_read: .value.recovery.bytes_read,
        file_size_bytes: .value.recovery.file_size_bytes,
        torn_tail_bytes: .value.recovery.torn_tail_bytes,
        records_found: .value.recovery.records_found,
        records_applied: .value.recovery.records_applied,
        records_skipped: .value.recovery.records_skipped}'
}

# ---------------------------------------------------------------- phases
phase_load() {
  say "load sample curves: st-1 v1..v3, st-2 v1..v2"
  api_up
  local v
  for f in st-1-v1 st-1-v2 st-1-v3; do
    v=$(post_curves st-1 "$ROOT/samples/$f.json" | jq -r .version)
    info "POST st-1 $f -> version $v"
  done
  for f in st-2-v1 st-2-v2; do
    v=$(post_curves st-2 "$ROOT/samples/$f.json" | jq -r .version)
    info "POST st-2 $f -> version $v"
  done
  # A confirmed curve must be queryable immediately.
  expect_version st-1 3 "immediately after commit"
  expect_version st-2 2 "immediately after commit"
}

phase_restart() {
  api_restart
  wait_ready st-1
  wait_ready st-2
  expect_version st-1 3 "after restart with original data"
  expect_version st-2 2 "after restart with original data"
  show_recovery
}

phase_pause() {
  api_restart
  # Pause st-1 replay while it is still in its start-delay window.
  curl -fsS -X POST "$BASE_URL/admin/stations/st-1/replay/pause" | jq -c .
  wait_ready st-2

  say "st-1 replay paused: st-2 still serves parameters"
  curl -fsS "$BASE_URL/stations/st-1/status" \
    | jq -c '{station_id, state, paused, current_version}'
  expect_version st-2 2 "st-2 unaffected by st-1 pause"

  say "st-1 still accepts new curves while recovering"
  local v
  v=$(post_curves st-1 "$ROOT/samples/st-1-v4.json" | jq -r .version)
  [ "$v" = "4" ] || die "expected new version 4, got $v"
  info "OK: committed during paused replay -> version $v"
  local got
  got=$(curl -fsS "$BASE_URL/stations/st-1/curves" | jq -c '{version, state}')
  info "GET st-1 during replay: $got"
  [ "$(echo "$got" | jq -r .version)" = "4" ] || die "new curve not visible during replay"

  say "resume st-1 replay: must not roll back to an old version"
  curl -fsS -X POST "$BASE_URL/admin/stations/st-1/replay/resume" | jq -c .
  wait_ready st-1
  expect_version st-1 4 "after replay finished (no rollback)"
  curl -fsS "$BASE_URL/stations/st-1/status" | jq -c \
    '{state, current_version, applied: .recovery.records_applied,
      skipped: .recovery.records_skipped}'
}

phase_kill() {
  api_up
  say "st-3 baseline curve"
  local v
  v=$(post_curves st-3 "$ROOT/samples/st-3-v1.json" | jq -r .version)
  info "POST st-3 v1 -> version $v"

  say "start a big slow commit, then kill -9 mid-write"
  "$PYBIN" "$ROOT/scripts/make_big_curve.py" 3000 > /tmp/dyno-big-curve.json
  info "big curve payload: $(wc -c < /tmp/dyno-big-curve.json) bytes"
  curl -sS -X POST "$BASE_URL/stations/st-3/curves" \
    -H 'Content-Type: application/json' \
    --data-binary @/tmp/dyno-big-curve.json > /tmp/dyno-kill-resp.json 2>&1 &
  local curl_pid=$!
  sleep 2
  api_kill9
  wait "$curl_pid" 2>/dev/null || true
  info "interrupted client saw: $(cat /tmp/dyno-kill-resp.json 2>/dev/null || echo '<connection reset>')"

  wait_ready st-3
  say "half-written record must be invalid; last good version survives"
  expect_version st-3 1 "after kill -9 mid-write"
  local torn
  torn=$(curl -fsS "$BASE_URL/stations/st-3/status" | jq -r .recovery.torn_tail_bytes)
  [ "$torn" -gt 0 ] || die "expected a torn tail to be detected and reported"
  info "OK: torn tail detected, $torn bytes discarded"
  show_recovery

  say "WAL still accepts new commits after torn-tail truncation"
  v=$(post_curves st-3 "$ROOT/samples/st-3-v1.json" | jq -r .version)
  [ "$v" = "2" ] || die "expected version 2 after torn tail, got $v"
  info "OK: new commit after torn tail -> version $v"
  api_restart
  wait_ready st-3
  expect_version st-3 2 "persists after another restart"
}

main() {
  local phase="${1:-all}"
  case "$phase" in
    load)    phase_load ;;
    restart) phase_restart ;;
    pause)   phase_pause ;;
    kill)    phase_kill ;;
    all)
      phase_load
      phase_restart
      phase_pause
      phase_kill
      say "all demo phases passed"
      ;;
    *) die "unknown phase '$phase' (load|restart|pause|kill|all)" ;;
  esac
}

main "$@"
