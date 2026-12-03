#!/usr/bin/env bash
# Release-flow incident demo: release timeout, coalesced duplicate requests,
# CI retry after the port becomes bindable, and idempotent release of an old
# job whose port has since been reassigned to a new job.
#
# Primary path (Docker Compose, builds and starts the service itself):
#   ./scripts/release-timeout-demo.sh
#   TEARDOWN=1 ./scripts/release-timeout-demo.sh   # also `docker compose down`
#
# Against a locally running uvicorn (same host network namespace; used by the
# project's own self-test):
#   PORT_RANGE=19000-19003 RELEASE_TIMEOUT=3 RELEASE_SIGTERM_GRACE=0.5 \
#     python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000 &
#   MODE=local ./scripts/release-timeout-demo.sh
#
# Tunables: BASE_URL, MODE=docker|local, BLOCK_HOLD (seconds, default 10),
# DUP_COUNT (default 3), SKIP_COMPOSE_UP=1, TEARDOWN=1.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODE="${MODE:-docker}"
BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
BLOCK_HOLD="${BLOCK_HOLD:-10}"
DUP_COUNT="${DUP_COUNT:-3}"
PYTHON_BIN="${PYTHON:-python3}"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/release-demo.XXXXXX")"
BLOCK_LOG="$TMP/blocker.log"
BLOCK_PID=""

C_OK=$'\033[1;32m'; C_BAD=$'\033[1;31m'; C_CYAN=$'\033[1;36m'; C_DIM=$'\033[2m'; C_RST=$'\033[0m'
pass() { printf '%sPASS%s %s\n' "$C_OK" "$C_RST" "$*"; }
fail() { printf '%sFAIL%s %s\n' "$C_BAD" "$C_RST" "$*" >&2; exit 1; }
step() { printf '\n%s== %s ==%s\n' "$C_CYAN" "$*" "$C_RST"; }
cmd_echo() { printf '%s$ %s%s\n' "$C_DIM" "$*" "$C_RST"; }

for bin in curl jq; do
  command -v "$bin" >/dev/null 2>&1 || fail "required tool not found: $bin"
done

COMPOSE_CMD=(docker compose
  -f "$ROOT/docker-compose.yml"
  -f "$ROOT/docker-compose.release-demo.yml")

cleanup() {
  if [ -n "$BLOCK_PID" ] && kill -0 "$BLOCK_PID" 2>/dev/null; then
    kill "$BLOCK_PID" 2>/dev/null || true
    wait "$BLOCK_PID" 2>/dev/null || true
  fi
  rm -rf "$TMP"
  if [ "${TEARDOWN:-0}" = "1" ] && [ "$MODE" = "docker" ]; then
    "${COMPOSE_CMD[@]}" down --remove-orphans >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

# --------------------------------------------------------------- service up
if [ "$MODE" = "docker" ]; then
  command -v docker >/dev/null 2>&1 || fail "docker CLI not found; use MODE=local against a running uvicorn"
  if [ "${SKIP_COMPOSE_UP:-0}" != "1" ]; then
    step "0) docker compose build + start (release-demo override: RELEASE_TIMEOUT=3s)"
    cmd_echo "docker compose -f docker-compose.yml -f docker-compose.release-demo.yml up -d --build"
    "${COMPOSE_CMD[@]}" up -d --build
  fi
else
  step "0) local mode: expecting uvicorn at $BASE_URL (blocker runs on this host)"
fi

step "1) wait for /healthz and show pool"
for i in $(seq 1 120); do
  if curl -fsS --max-time 2 "$BASE_URL/healthz" >/dev/null 2>&1; then break; fi
  sleep 0.5
  [ "$i" = 120 ] && fail "service did not become healthy at $BASE_URL"
done
cmd_echo "curl -s $BASE_URL/healthz"
curl -sS "$BASE_URL/healthz"; echo
cmd_echo "curl -s $BASE_URL/ports | jq"
curl -sS "$BASE_URL/ports" | jq

# ------------------------------------------------------------ fault fixture
step "2) allocate job J1 and start a worker that exits BEFORE listening"
cmd_echo "curl -s -X POST $BASE_URL/jobs/allocate"
J1=$(curl -sS -X POST "$BASE_URL/jobs/allocate")
echo "$J1" | jq .
J1_ID=$(echo "$J1" | jq -r .job_id)
P=$(echo "$J1" | jq -r .port)
[ -n "$J1_ID" ] && [ "$P" != "null" ] || fail "allocate failed: $J1"
pass "J1=$J1_ID on port $P (worker will exit before bind: the CI-wrap-up case)"

cmd_echo "curl -s -X POST $BASE_URL/jobs/$J1_ID/start -d '{\"fail_before_listen\":true,\"wait\":true}'"
START_BODY="$TMP/j1-start.body"; START_CODE="$TMP/j1-start.code"
curl -sS -o "$START_BODY" -w '%{http_code}' -X POST "$BASE_URL/jobs/$J1_ID/start" \
  -H 'Content-Type: application/json' \
  -d '{"fail_before_listen": true, "wait": true, "wait_timeout": 10}' >"$START_CODE"
echo "HTTP $(cat "$START_CODE"): $(jq -c . "$START_BODY" 2>/dev/null || cat "$START_BODY")"
[ "$(cat "$START_CODE")" = "502" ] || fail "expected 502 for pre-listen failure, got $(cat "$START_CODE")"
J1_STATE=$(curl -sS "$BASE_URL/jobs/$J1_ID" | jq -r .state)
[ "$J1_STATE" = "FAILED" ] || fail "J1 should be FAILED, got $J1_STATE"
pass "worker process has exited; J1=FAILED and still owns port $P"

step "3) start external port blocker on $P for ${BLOCK_HOLD}s (simulates port temporarily un-bindable)"
if [ "$MODE" = "docker" ]; then
  cmd_echo "docker compose exec -T allocator python -I /srv/app/port_blocker.py --port $P --hold $BLOCK_HOLD"
  "${COMPOSE_CMD[@]}" exec -T allocator python -I /srv/app/port_blocker.py \
    --host 127.0.0.1 --port "$P" --hold "$BLOCK_HOLD" >"$BLOCK_LOG" 2>&1 &
else
  cmd_echo "$PYTHON_BIN -I app/port_blocker.py --port $P --hold $BLOCK_HOLD"
  ( cd "$ROOT" && "$PYTHON_BIN" -I "$ROOT/app/port_blocker.py" \
      --host 127.0.0.1 --port "$P" --hold "$BLOCK_HOLD" ) >"$BLOCK_LOG" 2>&1 &
fi
BLOCK_PID=$!
for i in $(seq 1 100); do
  grep -q BLOCKER_LISTENING "$BLOCK_LOG" 2>/dev/null && break
  if ! kill -0 "$BLOCK_PID" 2>/dev/null; then fail "blocker exited early:\n$(cat "$BLOCK_LOG")"; fi
  sleep 0.1
done
grep BLOCKER_LISTENING "$BLOCK_LOG" | sed 's/^/  /' || fail "blocker never started: $(cat "$BLOCK_LOG")"
pass "port $P is now held by a second listener; rebind probes will get EADDRINUSE"

# --------------------------------------------- concurrent duplicate releases
step "4) fire $DUP_COUNT CONCURRENT POST /jobs/$J1_ID/release requests (same job)"
cmd_echo "for i in 1..$DUP_COUNT: curl -s -X POST $BASE_URL/jobs/$J1_ID/release  (in parallel)"
for i in $(seq 1 "$DUP_COUNT"); do
  (
    code=$(curl -sS -o "$TMP/rel-$i.body" -w '%{http_code} %{time_total}' \
      -X POST "$BASE_URL/jobs/$J1_ID/release")
    echo "$code" > "$TMP/rel-$i.meta"
  ) &
done
wait
SAME_CODE=1; SAME_MSG=1; FIRST_MSG=""
for i in $(seq 1 "$DUP_COUNT"); do
  read -r HTTP_CODE TIME_TOTAL < "$TMP/rel-$i.meta"
  MSG=$(jq -r 'if (.detail | type)=="object" then .detail.message else .detail end // .state // "?"' "$TMP/rel-$i.body" 2>/dev/null || true)
  printf '  request #%s -> HTTP %s in %ss  %s\n' "$i" "$HTTP_CODE" "$TIME_TOTAL" "$MSG"
  [ "$HTTP_CODE" = "500" ] || { SAME_CODE=0; }
  if [ -z "$FIRST_MSG" ]; then FIRST_MSG="$MSG"; elif [ "$MSG" != "$FIRST_MSG" ]; then SAME_MSG=0; fi
done
[ "$SAME_CODE" = "1" ] || fail "concurrent releases did not all return the timeout error"
[ "$SAME_MSG" = "1" ] || fail "concurrent releases returned divergent error messages"
pass "all $DUP_COUNT duplicate requests got the SAME rebind-timeout error (coalesced onto one release task)"
case "$FIRST_MSG" in *"not re-bindable"*) pass "error message is the rebind timeout: $FIRST_MSG" ;;
  *) fail "unexpected error message: $FIRST_MSG" ;; esac

step "5) timeout aftermath: $P stays non-allocatable; OTHER ports keep working"
curl -sS "$BASE_URL/ports" | jq
P_ROW=$(curl -sS "$BASE_URL/ports" | jq -r ".ports[] | select(.port==$P) | .state")
[ "$P_ROW" = "leased" ] || fail "blocked port $P should still be leased, got $P_ROW"
pass "port $P is still marked leased and was never returned to the free list"

J2=$(curl -sS -X POST "$BASE_URL/jobs/allocate")
J2_ID=$(echo "$J2" | jq -r .job_id); Q=$(echo "$J2" | jq -r .port)
echo "  other job J2=$J2_ID got port $Q (must differ from blocked $P)"
[ "$Q" != "$P" ] || fail "allocator handed out the blocked port $P"
cmd_echo "curl -s -X POST $BASE_URL/jobs/$J2_ID/start -d '{\"wait\":true}'"
J2_READY=$(curl -sS -X POST "$BASE_URL/jobs/$J2_ID/start" -H 'Content-Type: application/json' \
  -d '{"wait": true, "wait_timeout": 10}')
echo "$J2_READY" | jq -c '{job_id,port,state,instance_id}'
[ "$(echo "$J2_READY" | jq -r .state)" = "READY" ] || fail "other-port worker did not become READY"
J2_REL=$(curl -sS -X POST "$BASE_URL/jobs/$J2_ID/release")
echo "$J2_REL" | jq -c '{job_id,port,state}'
[ "$(echo "$J2_REL" | jq -r .state)" = "RELEASED" ] || fail "other-port release failed"
pass "other port $Q: allocate -> start READY -> release RELEASED normally while $P is blocked"

# ------------------------------------------------------------- recovery retry
step "6) wait for the external blocker to release $P, then CI retries /release"
for i in $(seq 1 150); do
  grep -q BLOCKER_STOPPED "$BLOCK_LOG" 2>/dev/null && break
  kill -0 "$BLOCK_PID" 2>/dev/null || true
  sleep 0.2
done
grep -E 'BLOCKER_LISTENING|BLOCKER_STOPPED' "$BLOCK_LOG" | sed 's/^/  /' || true
cmd_echo "curl -s -X POST $BASE_URL/jobs/$J1_ID/release   # retry after recovery"
T0=$(date +%s.%N)
J1_RETRY=$(curl -sS -o "$TMP/j1-retry.body" -w '%{http_code}' -X POST "$BASE_URL/jobs/$J1_ID/release")
T1=$(date +%s.%N)
echo "  retry HTTP $J1_RETRY in $(awk "BEGIN{printf \"%.2f\", $T1-$T0}")s; body:"
jq . "$TMP/j1-retry.body"
[ "$J1_RETRY" = "200" ] || fail "retry release did not succeed (HTTP $J1_RETRY): $(cat "$TMP/j1-retry.body")"
[ "$(jq -r .state "$TMP/j1-retry.body")" = "RELEASED" ] || fail "retry release state not RELEASED"
pass "CI retry after the port became bindable confirmed RELEASED (process exit + holder rebind)"

P_ROW=$(curl -sS "$BASE_URL/ports" | jq -r ".ports[] | select(.port==$P) | .state")
[ "$P_ROW" = "free" ] || fail "port $P should be free after successful retry, got $P_ROW"
pass "port $P is free and physically re-held again"

# ----------------------------- old job vs new tenant on the same recycled port
step "7) re-allocate until the recycled port $P goes to a NEW job, start it"
NEW_ID=""; NEW_PORT=""
for i in $(seq 1 8); do
  ALLOC=$(curl -sS -X POST "$BASE_URL/jobs/allocate")
  A_ID=$(echo "$ALLOC" | jq -r .job_id); A_PORT=$(echo "$ALLOC" | jq -r .port)
  if [ "$A_PORT" = "$P" ]; then NEW_ID="$A_ID"; NEW_PORT="$A_PORT"; break; fi
  echo "  cycle: job $A_ID took port $A_PORT (!= $P); releasing it to rotate the free list"
  curl -sS -X POST "$BASE_URL/jobs/$A_ID/release" | jq -c '{job_id,port,state}' >/dev/null
done
[ -n "$NEW_ID" ] || fail "could not rotate the pool to re-allocate target port $P"
pass "port $P assigned to NEW job $NEW_ID"
cmd_echo "curl -s -X POST $BASE_URL/jobs/$NEW_ID/start -d '{\"wait\":true}'"
NEW_READY=$(curl -sS -X POST "$BASE_URL/jobs/$NEW_ID/start" -H 'Content-Type: application/json' \
  -d '{"wait": true, "wait_timeout": 10}')
echo "$NEW_READY" | jq -c '{job_id,port,state,instance_id}'
[ "$(echo "$NEW_READY" | jq -r .state)" = "READY" ] || fail "new job on recycled port did not become READY"
NEW_INST=$(echo "$NEW_READY" | jq -r .instance_id)
pass "NEW job $NEW_ID (instance $NEW_INST) runs normally on $P"

step "8) release the OLD job J1 again now that $P belongs to the NEW job"
cmd_echo "curl -s -X POST $BASE_URL/jobs/$J1_ID/release   # stale/duplicate old-job release"
T0=$(date +%s.%N)
OLD_AGAIN=$(curl -sS -X POST "$BASE_URL/jobs/$J1_ID/release")
T1=$(date +%s.%N)
echo "$OLD_AGAIN" | jq '{job_id, port, state}'
OLD_STATE=$(echo "$OLD_AGAIN" | jq -r .state)
[ "$OLD_STATE" = "RELEASED" ] || fail "old job should answer RELEASED idempotently, got $OLD_STATE"
ELAPSED=$(awk "BEGIN{printf \"%.3f\", $T1-$T0}")
awk "BEGIN{exit !($ELAPSED < 1.0)}" || fail "idempotent old-job release took ${ELAPSED}s (should be an immediate state short-circuit)"
pass "old job J1 returns RELEASED (already released) in ${ELAPSED}s without touching the new tenant"

NEW_VIEW=$(curl -sS "$BASE_URL/jobs/$NEW_ID")
[ "$(echo "$NEW_VIEW" | jq -r .state)" = "READY" ] || fail "new job disturbed by old-job release"
pass "new job $NEW_ID is still READY after the old job's release"
if [ "$MODE" = "docker" ]; then
  cmd_echo "docker compose exec -T allocator python -I -c 'urllib GET http://127.0.0.1:$P/health'"
  "${COMPOSE_CMD[@]}" exec -T allocator python -I -c \
    "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:$P/health', timeout=3).read().decode())" \
    | jq -c '{status:"http-ok", body: .}' 2>/dev/null || \
    "${COMPOSE_CMD[@]}" exec -T allocator python -I -c \
      "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:$P/health', timeout=3).read().decode())"
else
  cmd_echo "curl -s http://127.0.0.1:$P/health"
  curl -fsS --max-time 3 "http://127.0.0.1:$P/health" | jq -c .
fi

step "9) cleanup: release the NEW job and show the restored pool"
curl -sS -X POST "$BASE_URL/jobs/$NEW_ID/release" | jq -c '{job_id,port,state}'
curl -sS "$BASE_URL/ports" | jq
LEFT_LEASED=$(curl -sS "$BASE_URL/ports" | jq -r '[.ports[] | select(.state!="free")] | length')
[ "$LEFT_LEASED" = "0" ] || fail "pool not pristine: $LEFT_LEASED ports still leased"

printf '\n%s==== demo completed: timeout coalescing + retry + idempotent old release all verified ====%s\n' "$C_OK" "$C_RST"
echo "  service remains running at $BASE_URL (docker mode: 'docker compose -f docker-compose.yml -f docker-compose.release-demo.yml down')"
