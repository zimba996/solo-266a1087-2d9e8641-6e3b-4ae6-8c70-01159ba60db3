#!/usr/bin/env bash
# End-to-end demo for the dynamometer calibration parameter API.
#
#   MODE=compose ./scripts/demo.sh all      # docker compose (default)
#   MODE=local   ./scripts/demo.sh all      # plain uvicorn, same API calls
#
# Phases: load | restart | pause | kill | replace | all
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

# http_call <method> <path> [json-data] -> sets BODY, CODE, TIME (seconds)
http_call() {
  local method="$1" path="$2" data="${3:-}" out last
  if [ -n "$data" ]; then
    out=$(curl -sS -X "$method" "$BASE_URL$path" \
      -H 'Content-Type: application/json' -d "$data" \
      -w $'\n%{http_code} %{time_total}')
  else
    out=$(curl -sS -X "$method" "$BASE_URL$path" \
      -w $'\n%{http_code} %{time_total}')
  fi
  BODY=$(printf '%s\n' "$out" | sed '$d')
  last=$(printf '%s\n' "$out" | tail -n 1)
  CODE="${last%% *}"
  TIME="${last##* }"
}

expect_code() {  # expect_code <http-code> <context>
  [ "$CODE" = "$1" ] || die "$2: expected HTTP $1, got $CODE (body: $BODY)"
  info "OK: $2 -> HTTP $CODE (${TIME}s)"
}

expect_field() {  # expect_field <jq-filter> <expected> <context>
  local got
  got=$(printf '%s' "$BODY" | jq -r "$1")
  [ "$got" = "$2" ] || die "$3: expected $1 == '$2', got '$got' (body: $BODY)"
  info "OK: $3 ($1 == $2)"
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

# With-work-order variant of a sample curve pair.
with_wo() {  # with_wo <sample-file> <work-order>
  jq -c --arg wo "$2" '. + {work_order: $wo}' "$ROOT/samples/$1.json"
}

phase_replace() {
  say "part replacement: registration, pending calibration, work-order scoping"
  api_up
  local v rcpt1 rcpt2

  info "st-4 baseline via the original interface (no work order)"
  v=$(post_curves st-4 "$ROOT/samples/st-1-v1.json" | jq -r .version)
  [ "$v" = "1" ] || die "st-4 baseline v1 failed, got $v"
  v=$(post_curves st-4 "$ROOT/samples/st-1-v2.json" | jq -r .version)
  [ "$v" = "2" ] || die "st-4 baseline v2 failed, got $v"
  expect_version st-4 2 "before replacement"

  say "register replacement WO-2001 on st-4 (receipt only after durable write)"
  http_call POST /stations/st-4/part-replacements '{"work_order":"WO-2001"}'
  expect_code 201 "register WO-2001"
  expect_field .registered true "register WO-2001"
  expect_field .deduplicated false "register WO-2001"
  expect_field .record_version 3 "registration shares the station version sequence"
  rcpt1=$(printf '%s' "$BODY" | jq -r .receipt)
  info "receipt $rcpt1 returned after ${TIME}s (record fsync'd first)"

  say "after registration, parameter reads report pending calibration"
  http_call GET /stations/st-4/curves
  expect_code 409 "GET st-4 while pending calibration"
  expect_field .detail.error pending_calibration "GET st-4 while pending"
  expect_field .detail.work_order WO-2001 "GET st-4 while pending"

  say "replaced station only accepts curves for the current work order"
  http_call POST /stations/st-4/curves "$(cat "$ROOT/samples/st-1-v3.json")"
  expect_code 409 "submit without work order"
  expect_field .detail.error work_order_required "submit without work order"
  http_call POST /stations/st-4/curves "$(with_wo st-1-v3 WO-9999)"
  expect_code 409 "submit with wrong work order"
  expect_field .detail.error work_order_mismatch "submit with wrong work order"

  say "current work order's curve pair commits; version keeps incrementing"
  http_call POST /stations/st-4/curves "$(with_wo st-1-v3 WO-2001)"
  expect_code 200 "submit with current work order"
  expect_field .version 4 "version continues to increment across replacement"
  expect_field .work_order WO-2001 "submit with current work order"
  http_call GET /stations/st-4/curves
  expect_code 200 "GET after calibration"
  expect_field .version 4 "GET after calibration"
  expect_field .work_order WO-2001 "GET after calibration"

  say "re-reporting the current work order returns the original receipt"
  http_call POST /stations/st-4/part-replacements '{"work_order":"WO-2001"}'
  expect_code 200 "re-report WO-2001"
  expect_field .deduplicated true "re-report WO-2001"
  expect_field .receipt "$rcpt1" "re-report returns original receipt"

  say "a newer work order supersedes; past work orders cannot be re-enabled"
  http_call POST /stations/st-4/part-replacements '{"work_order":"WO-2002"}'
  expect_code 201 "register WO-2002"
  expect_field .supersedes WO-2001 "WO-2002 supersedes WO-2001"
  expect_field .record_version 5 "second registration takes the next version"
  rcpt2=$(printf '%s' "$BODY" | jq -r .receipt)
  [ "$rcpt2" != "$rcpt1" ] || die "WO-2002 must get a new receipt"
  http_call GET /stations/st-4/curves
  expect_code 409 "pending again after superseding replacement"
  expect_field .detail.work_order WO-2002 "pending again after superseding"
  http_call POST /stations/st-4/part-replacements '{"work_order":"WO-2001"}'
  expect_code 409 "re-enable past work order"
  expect_field .detail.error work_order_already_used "re-enable past work order"
  http_call POST /stations/st-4/curves "$(with_wo st-1-v4 WO-2002)"
  expect_code 200 "submit WO-2002 curves"
  expect_field .version 6 "version continues after superseding"

  say "restart: old curves stay unserved during replay; current curve recovers"
  api_restart
  http_call GET /stations/st-4/curves
  expect_code 409 "old curves not served while replaying"
  expect_field .detail.error pending_calibration "old curves not served while replaying"
  wait_ready st-4
  http_call GET /stations/st-4/curves
  expect_code 200 "GET st-4 after restart"
  expect_field .version 6 "current work order curve recovered"
  expect_field .work_order WO-2002 "current work order curve recovered"
  http_call POST /stations/st-4/part-replacements '{"work_order":"WO-2002"}'
  expect_code 200 "re-report WO-2002 after restart"
  expect_field .deduplicated true "re-report WO-2002 after restart"
  expect_field .receipt "$rcpt2" "receipt survives restart"

  say "station without replacement keeps the original interface"
  v=$(post_curves st-6 "$ROOT/samples/st-2-v1.json" | jq -r .version)
  [ "$v" = "1" ] || die "st-6 v1 failed, got $v"
  v=$(post_curves st-6 "$ROOT/samples/st-2-v2.json" | jq -r .version)
  [ "$v" = "2" ] || die "st-6 version must keep incrementing, got $v"
  expect_version st-6 2 "unaffected station"
  http_call GET /stations/st-6/status
  expect_field .replacement.active false "st-6 has no replacement"

  say "interrupted registration: half-written record is invalid after restart"
  v=$(post_curves st-7 "$ROOT/samples/st-3-v1.json" | jq -r .version)
  [ "$v" = "1" ] || die "st-7 baseline failed, got $v"
  curl -fsS -X POST \
    "$BASE_URL/admin/debug/torn-replacement?station_id=st-7&work_order=WO-7001" \
    | jq -c .
  api_restart
  wait_ready st-7
  http_call GET /stations/st-7/curves
  expect_code 200 "torn registration must not take effect"
  expect_field .version 1 "torn registration must not take effect"
  http_call GET /stations/st-7/status
  expect_field .replacement.active false "torn registration discarded"
  info "torn tail discarded: $(printf '%s' "$BODY" | jq -r .recovery.torn_tail_bytes) bytes"
  http_call POST /stations/st-7/part-replacements '{"work_order":"WO-7001"}'
  expect_code 201 "WO-7001 not burned by the torn write"

  say "concurrency: slow old submission vs replacement registration (st-5)"
  v=$(post_curves st-5 "$ROOT/samples/st-3-v1.json" | jq -r .version)
  [ "$v" = "1" ] || die "st-5 baseline failed, got $v"
  "$PYBIN" "$ROOT/scripts/make_big_curve.py" 800 > /tmp/dyno-race-curve.json
  info "old submission starts ($(wc -c < /tmp/dyno-race-curve.json) bytes on a slow chunked disk)"
  ( curl -sS -X POST "$BASE_URL/stations/st-5/curves" \
      -H 'Content-Type: application/json' \
      --data-binary @/tmp/dyno-race-curve.json \
      -w $'\n%{http_code} %{time_total}' \
      > /tmp/dyno-race-submit.out 2>&1 ) &
  local sub_pid=$!
  sleep 1
  info "maintenance registers WO-3001 while the old submission is still writing"
  http_call POST /stations/st-5/part-replacements '{"work_order":"WO-3001"}'
  expect_code 201 "register WO-3001 during slow old write"
  info "registration receipt $(printf '%s' "$BODY" | jq -r .receipt) after ${TIME}s"
  wait "$sub_pid" 2>/dev/null || true
  local sub_out sub_body sub_code sub_time last
  sub_out=$(cat /tmp/dyno-race-submit.out)
  sub_body=$(printf '%s\n' "$sub_out" | sed '$d')
  last=$(printf '%s\n' "$sub_out" | tail -n 1)
  sub_code="${last%% *}"
  sub_time="${last##* }"
  info "old submission finished after ${sub_time}s: HTTP $sub_code"
  info "old submission body: $sub_body"
  [ "$sub_code" = "409" ] || die "old submission must be refused, got $sub_code"
  [ "$(printf '%s' "$sub_body" | jq -r .detail.error)" = "superseded_by_replacement" ] \
    || die "old submission must be superseded_by_replacement: $sub_body"
  info "OK: old curve fully on disk but never took effect after the registration"

  say "old curve stays ineffective after restart (replay skips it by work order)"
  http_call GET /stations/st-5/curves
  expect_code 409 "pending after race"
  api_restart
  http_call GET /stations/st-5/curves
  expect_code 409 "pending even while replaying"
  expect_field .detail.error pending_calibration "pending even while replaying"
  wait_ready st-5
  http_call GET /stations/st-5/curves
  expect_code 409 "still pending after restart"
  http_call GET /stations/st-5/status
  expect_field .replacement.active true "replacement recovered"
  expect_field .replacement.work_order WO-3001 "replacement recovered"
  local skipped
  skipped=$(printf '%s' "$BODY" | jq -r .recovery.records_skipped_superseded)
  [ "$skipped" -ge 2 ] || die "expected >=2 superseded records skipped, got $skipped"
  info "OK: replay skipped $skipped old-work-order records (old curve not served)"

  say "current work order's curve pair commits and survives another restart"
  http_call POST /stations/st-5/curves "$(with_wo st-1-v1 WO-3001)"
  expect_code 200 "submit WO-3001 curves"
  expect_field .version 4 "version continues (old v1 + superseded v2 + registration v3)"
  api_restart
  wait_ready st-5
  expect_version st-5 4 "current work order curve recovered"
}

main() {
  local phase="${1:-all}"
  case "$phase" in
    load)    phase_load ;;
    restart) phase_restart ;;
    pause)   phase_pause ;;
    kill)    phase_kill ;;
    replace) phase_replace ;;
    all)
      phase_load
      phase_restart
      phase_pause
      phase_kill
      phase_replace
      say "all demo phases passed"
      ;;
    *) die "unknown phase '$phase' (load|restart|pause|kill|replace|all)" ;;
  esac
}

main "$@"
