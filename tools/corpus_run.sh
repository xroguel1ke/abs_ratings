#!/bin/bash
# Offline corpus replay: fake chain imports (tools/corpus_items.py) through abs_ratings in DRY_RUN, as NEW books, in test containers.
# Usage: tools/corpus_run.sh <corpus_dir> <split> <run_name> [chunk_size=500] [jobs=8] [limit=0]
#   corpus_dir  e.g. /mnt/dl_cache/abs_corpus/full (holds corpus_<split>.json + recordings/ from tools/corpus_fetch.py)
#   -> <corpus_dir>/runs/<run_name>/chunk_NNN/  (abs_ratings DATA_DIR of each chunk: reports/planned_changes_*.jsonl, results.json, logs/)
# Safety: every container runs with --network none (nothing can leave the machine), REPLAY_DIR (recorder.py answers only from the
# corpus recordings, a missing one = HTTP 599 + _misses.jsonl), ABS_URL = the fake ABS inside the container, DRY_RUN forced by
# tools/round_entry.sh. The repo and the recordings are mounted read-only. No live config, no ABS, no Hardcover / Goodreads.
# EMBED_SIM=true (default, F644): the file-tag subtitle guard decides like a live quick run with EMBED_NEW_BOOKS on (nothing is embedded).
# FAKE_WRITE=1 (recommended): DRY_RUN off, but ABS_URL is still the in-container fake ABS (snapshot in memory, writes -> chunk/patches.jsonl):
#   only then does the library task (FOLLOW_UP=true, default) see the per-book changes ('Audiobook' genre removed, series merge ...).
#   DRY_RUN (default, FAKE_WRITE=0) shows each step's PLANNED values only.
# Parallel containers: JOBS (default 8; ~0.6-0.8 GB RAM each: fake ABS + script both hold the library snapshot; user limit 25).
# After a run: missed Audible requests -> python -I tools/corpus_fetch.py --out <corpus> --fill-misses <corpus>/runs/<run>, then a new run.
set -e
CORPUS="$1"; SPLIT="$2"; RUN="$3"; CHUNK="${4:-500}"; JOBS="${5:-8}"; LIMIT="${6:-0}"
[ -n "$RUN" ] && [ -f "$CORPUS/corpus_$SPLIT.json" ] || { echo "usage: $0 <corpus_dir> <split: train|holdout|<name> of corpus_<name>.json> <run_name> [chunk] [jobs] [limit]" >&2; exit 2; }
[[ "$RUN" =~ ^[A-Za-z0-9_.-]+$ ]] || { echo "run name: letters, digits, _ . - only" >&2; exit 2; }
[ "$JOBS" -le 25 ] || { echo "jobs > 25 not allowed" >&2; exit 2; }
DEV=/mnt/user/appdata/abs_ratings_dev
IMG=${IMG:-ghcr.io/xroguel1ke/abs_ratings:latest}
OUT="$CORPUS/runs/$RUN"
[ -e "$OUT" ] && { echo "$OUT exists - choose a new run name" >&2; exit 2; }
mkdir -p "$OUT"; touch "$CORPUS/recordings/_misses.jsonl"
SNAP=$DEV/tests/private/abs_snapshot.json
docker run --rm --network none --name "abs_ratings_test_corpus_${RUN}_items" -e PYTHONDONTWRITEBYTECODE=1 -v $DEV:/src:ro -v "$CORPUS":/corpus -w /src $IMG \
  python -I tools/corpus_items.py --corpus /corpus/corpus_$SPLIT.json --out /corpus/runs/$RUN --chunk "$CHUNK" --limit "$LIMIT" --recordings /corpus/recordings
echo "$SPLIT" > "$CORPUS/runs/$RUN/split"  # corpus_eval.py reads it (2026-12-11: its glob guess picked holdout)
LIB=$(jq -r '.library' "$OUT/chunk_000.json")
echo "$(date '+%F %T') start: $(ls $OUT/chunk_*_keys.txt | wc -l) chunk(s), $JOBS parallel" | tee "$OUT/run.log"
t0=$(date +%s)
run_chunk() {
  local c=$1 d="$OUT/$1"; mkdir -p "$d/logs"; : > "$d/_misses.jsonl"
  [ -f /mnt/user/appdata/abs_scripts_test/series_index.json ] && cp /mnt/user/appdata/abs_scripts_test/series_index.json "$d/"
  [ -f $DEV/tests/private/audible_series.json ] && cp $DEV/tests/private/audible_series.json "$d/"
  # settings: the live web UI values that shape metadata (2026-12-11), Hardcover/Goodreads/chapters off (offline)
  timeout 7200 docker run --rm --network none --memory 3g --cpuset-cpus=${ABS_CPUS:-0-9,12-31} --name "abs_ratings_test_corpus_${RUN}_$c" \
    -e PYTHONDONTWRITEBYTECODE=1 -v $DEV:/src:ro -v "$CORPUS/recordings":/rec:ro -v "$d/_misses.jsonl":/rec/_misses.jsonl -v "$d":/data \
    -v "$SNAP":/snap/snapshot.json:ro -v "$OUT/$c.json":/snap/extra.json:ro \
    -e SNAPSHOT=/snap/snapshot.json -e SYNTH_FILE=/snap/extra.json -e FAKE_PORT=18999 -e DATA_DIR=/data -e REPLAY_DIR=/rec \
    -e ONLY_ITEMS="$(paste -sd, "$OUT/${c}_keys.txt")" -e LIBRARY_IDS="$LIB" -e WORKERS=${WORKERS:-4} \
    -e HARDCOVER_ENABLED=false -e GOODREADS_ENABLED=false -e MISSING_SERIES=false -e SOURCE_CANARY=false -e FOLLOW_UP_TASKS=${FOLLOW_UP:-true} -e FAKE_WRITE=${FAKE_WRITE:-0} \
    -e MATCH_CHAPTERS=false -e CHAPTER_AUDIO=false -e EMBED_NEW_BOOKS=false -e EMBED_SIM=${EMBED_SIM:-true} -e ABS_BACKUP=false -e LIBRARY_REPORT=false -e NET_WAIT_MINUTES=0 \
    -e REFRESH_DAYS=0 -e BATCH_SIZE=100000 -e SLEEP_TIMER=0 -e NEW_BOOK_DAYS=30 \
    -e AUDIBLE_MARKETPLACES=com,co.uk,ca,com.au,de -e BOOK_LANGUAGES="English, German" -e RUNTIME_TOLERANCE_PCT=15 -e RUNTIME_TOLERANCE_MIN=20 \
    -e FILL_COVERS=true -e UPDATE_COVERS=true -e COVERS_TO_METADATA=true -e GENRE_LANGUAGE=en -e GENRE_MAX=6 -e GENRE_CLEANUP=true \
    -e SERIES_MERGE=true -e AUTHOR_NORMALIZE=true -e REMOVE_ROLE_CREDITS=true \
    $IMG sh /src/tools/round_entry.sh > "$d/console.log" 2>&1 && rc=0 || rc=$?
  echo "$(date '+%F %T') $c done (exit $rc), misses $(wc -l < "$d/_misses.jsonl")" >> "$OUT/run.log"
}
for k in "$OUT"/chunk_*_keys.txt; do
  c=$(basename "$k" _keys.txt)
  while [ "$(jobs -rp | wc -l)" -ge "$JOBS" ]; do sleep 2; done
  run_chunk "$c" &
done
wait
echo "$(date '+%F %T') all chunks done in $(( $(date +%s) - t0 )) s" | tee -a "$OUT/run.log"
