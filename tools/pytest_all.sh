#!/bin/bash
. /mnt/user/appdata/abs_ratings_dev/tools/backup_window_wait.sh  # weekly appdata.backup: no test containers
# All unit tests under pytest, one process per file (the web UI tests set their own config folder at import time), PYTEST_JOBS files at
# the same time (default 10). A file that fails in parallel is run once more alone: only that second result counts as a failure.
# Usage: tools/pytest_all.sh   (inside the image: pip installs pytest + the live image's Pillow, else the picture tests are skipped)
# /config is read-only here: on 2026-12-23 a test wrote to it, green here and red on GitHub (no image for package F1111)
DEV=/mnt/user/appdata/abs_ratings_dev
timeout 900 docker run --rm --tmpfs /config:ro --cpuset-cpus=${ABS_CPUS:-0-9,12-31} --name abs_ratings_test_pytest -e PYTHONPYCACHEPREFIX=/tmp/pc -e J=${PYTEST_JOBS:-10} -v $DEV:/src -w /src ghcr.io/xroguel1ke/abs_ratings:web-ui sh -c '
# the program is compiled once for all files (own folder in the container), not once per file: about 30 % less CPU
unset CONFIG_DIR DATA_DIR; pip install -q pytest Pillow==11.0.0 >/dev/null 2>&1; fail=0; n=$(ls tests/test_*.py | wc -l); mkdir -p /tmp/r
ls tests/test_*.py | xargs -P $J -I{} sh -c "python -m pytest -p no:cacheprovider {} >/tmp/r/\$(basename {}).out 2>&1; echo \$? >/tmp/r/\$(basename {}).rc"
[ "$(ls /tmp/r/*.rc | wc -l)" = "$n" ] || { echo "FAILED: only $(ls /tmp/r/*.rc | wc -l) of $n test files ran"; exit 1; }
for f in tests/test_*.py; do [ "$(cat /tmp/r/$(basename $f).rc)" = 0 ] && continue
  out=$(python -m pytest -p no:cacheprovider $f 2>&1) && { echo "note: $f failed only next to other files"; continue; }
  echo "FAILED: $f"; echo "$out" | tail -15; fail=1; done
[ $fail = 0 ] && echo "pytest: all $n test files passed"; exit $fail'
