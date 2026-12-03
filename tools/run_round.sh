#!/bin/bash
# Usage: tools/run_round.sh <round-name> <file-with-item-keys (libid_itemid per line)> [record|replay]
# One throwaway container (name abs_ratings_test_<round>, --rm, hard timeout), fake ABS inside, DRY_RUN only.
# Data goes to /mnt/user/appdata/abs_scripts_test/<round>; recordings to tests/private/recordings (git-ignored).
set -e
R="$1"; KEYS="$2"; MODE="${3:-record}"
# loop 2026-11-15: two test runs on one fake-ABS port talk to each other's fake ABS (a regress check failed); RECORD_NO_LIVE=1 matched every
# URL containing a '1' (web pages went live and were recorded). Both are refused now.
port_used() { (echo > /dev/tcp/127.0.0.1/$1) >/dev/null 2>&1; }
if [ -z "$FAKE_PORT" ]; then FAKE_PORT=18999; while port_used $FAKE_PORT; do FAKE_PORT=$((FAKE_PORT - 1)); done
elif port_used "$FAKE_PORT"; then echo "run_round: port $FAKE_PORT is in use (another test run?) - choose another FAKE_PORT" >&2; exit 2; fi
case "${RECORD_NO_LIVE:-}" in 1|true|yes|TRUE|True) echo "run_round: RECORD_NO_LIVE is a host list (e.g. audible,api.hardcover.app,www.goodreads.com), not a flag" >&2; exit 2;; esac
DEV=/mnt/user/appdata/abs_ratings_dev
DATA=/mnt/user/appdata/abs_scripts_test/$R
SET=/mnt/user/appdata/audiobookshelf/abs_scripts/settings.json     # read only
mkdir -p "$DATA/logs" "$DEV/tests/private/recordings"
[ -f /mnt/user/appdata/abs_scripts_test/series_index.json ] && cp -n /mnt/user/appdata/abs_scripts_test/series_index.json "$DATA/" || true
[ -f "$DEV/tests/private/audible_series.json" ] && cp -n "$DEV/tests/private/audible_series.json" "$DATA/" || true
[ -f /mnt/user/appdata/audiobookshelf/abs_scripts/role_credits.json ] && cp -n /mnt/user/appdata/audiobookshelf/abs_scripts/role_credits.json "$DATA/" || true  # known role names (illustrators ...), read only
ONLY=$(paste -sd, "$KEYS")
if [ -n "$SYNTH" ]; then  # SYNTH=<seed>: add 30 synthetic books that are not in the library (generated once per seed, public data)
  SF="$DEV/tests/synthetic/batch_${SYNTH}.json"
  [ -f "$SF" ] || docker run --rm --cpuset-cpus=${ABS_CPUS:-0-9,12-31} --name "abs_ratings_test_synth_${R}" -e PYTHONDONTWRITEBYTECODE=1 -v "$DEV":/src -w /src ghcr.io/xroguel1ke/abs_ratings:web-ui python -I tools/synth_make.py --seed "$SYNTH" --n "${SYNTH_EN:-60}" --n-de "${SYNTH_DE:-20}" --out "/src/tests/synthetic/batch_${SYNTH}.json"
  ONLY="$(printf '%s\n' $(echo "$ONLY,$(jq -r '.expected|keys|join(",")' "$SF")" | tr ',' ' ') | sort -u | paste -sd,)"
  SYNTH_ENV=(-e SYNTH_FILE=/src/tests/synthetic/batch_${SYNTH}.json)
fi
LIB=$(jq -r '.LIBRARY_IDS' "$SET")
HCT=$(jq -r '.HARDCOVER_TOKEN' "$SET")
HC_ON=true; [ "$HARDCOVER_OFF" = "1" ] && HC_ON=false
EXTRA=(-e RECORD_DIR=/src/tests/private/recordings -e RECORD_REUSE=${REUSE:-0} -e RECORD_ALLOW_LIVE=${RECORD_ALLOW_LIVE:-${LIVE:-0}})  # F350: a live batch sets LIVE=1 (F345 blocks everything else)
[ "$MODE" = "replay" ] && EXTRA=(-e REPLAY_DIR=/src/tests/private/recordings)
timeout 14400 docker run --rm --cpuset-cpus=${ABS_CPUS:-0-9,12-31} --name "abs_ratings_test_${R}" --network host -e PYTHONDONTWRITEBYTECODE=1 -e WORKERS="${WORKERS:-3}" \
  -v "$DEV":/src -v "$DATA":/data \
  -e FAKE_PORT="${FAKE_PORT:-18999}" -e DATA_DIR=/data -e ONLY_ITEMS="$ONLY" -e LIBRARY_IDS="$LIB" -e HARDCOVER_TOKEN="$HCT" -e HARDCOVER_ENABLED=$HC_ON \
  -e FOLLOW_UP_TASKS="${FOLLOW_UP_TASKS:-false}" -e FAKE_WRITE="${FAKE_WRITE:-0}" -e RECORD_NO_LIVE="${RECORD_NO_LIVE:-}" -e SOURCE_CANARY=${SOURCE_CANARY:-false} -e MISSING_SERIES=${MISSING_SERIES:-false} -e GOODREADS_ENABLED=${GOODREADS:-false} -e GOODREADS_SAMPLE=${GR_SAMPLE:-1} -e GR_ID_TRIES=${GR_TRIES:-2} -e GOODREADS_INTERVAL=${GR_INTERVAL:-10} -e SLEEP_TIMER=0 -e AUDIBLE_API_INTERVAL=0.5 -e REFRESH_DAYS=0 -e BATCH_SIZE=2500 -e ABS_BACKUP=false \
  -e GR_IMPERSONATE=${GR_IMPERSONATE:-false} -e GOODREADS_PAGES_PER_RUN=${GR_PAGES:-3} ${SNAPSHOT:+-e SNAPSHOT=$SNAPSHOT} \
  "${EXTRA[@]}" "${SYNTH_ENV[@]}" ${IMG:-ghcr.io/xroguel1ke/abs_ratings:web-ui} sh /src/tools/round_entry.sh
