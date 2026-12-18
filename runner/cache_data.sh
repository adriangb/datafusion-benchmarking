#!/usr/bin/env bash
# Cache-aware benchmark data generation wrapper.
# Falls back to bench.sh data generation if no cache bucket is configured.
#
# Exits non-zero when data generation fails, so the runner stops before it
# runs any query on missing data. A suite that `bench.sh data` does not know
# is not a failure: see generate_data.
set -euo pipefail

BENCH=$1
BENCH_DIR=$2
BUCKET="${DATA_CACHE_BUCKET:-}"

# Run `bench.sh data $BENCH`. Returns:
#   0  data generated (or the suite's branch says there is nothing to generate)
#   2  bench.sh has no data step for $BENCH
#   1  generation failed
#
# Some suites accepted by `bench.sh run` have no `bench.sh data` branch (e.g.
# array_agg_distinct builds its data inline from range()). For those, bench.sh
# prints the exact line below and exits 1. That means "no data step", not a
# failed generation, so the run goes ahead. If the name is unknown to
# `bench.sh run` as well, the run step fails and reports it.
#
# This matches bench.sh's message text, so it is a stopgap: once
# apache/datafusion#28441 gives every `bench.sh run` suite a `data` branch,
# delete status 2 and the test
# `cache_data_script_treats_missing_data_step_as_nothing_to_generate`.
generate_data() {
  local out status
  out=$(mktemp)
  # tee only stdout, where bench.sh prints the error; stderr passes through.
  # pipefail makes the pipeline's status bench.sh's.
  if (cd "$BENCH_DIR" && ./bench.sh data "$BENCH") | tee "$out"; then
    status=0
  elif grep -qxF "Error: unknown benchmark '$BENCH' for data generation" "$out"; then
    echo "No data step for $BENCH in bench.sh; nothing to generate"
    status=2
  else
    status=1
  fi
  rm -f "$out"
  return "$status"
}

if [ -z "$BUCKET" ]; then
  status=0
  generate_data || status=$?
  if [ "$status" -eq 1 ]; then
    echo "Data generation failed for $BENCH" >&2
    exit 1
  fi
  exit 0
fi

if bench-cache download "$BENCH" --bucket "$BUCKET" --data-dir "$BENCH_DIR/data"; then
  echo "Cache HIT: $BENCH"
else
  echo "Cache MISS: $BENCH"
  status=0
  generate_data || status=$?
  case "$status" in
    0)
      bench-cache upload "$BENCH" --bucket "$BUCKET" --data-dir "$BENCH_DIR/data" || true
      ;;
    2)
      # Nothing was generated, so there is nothing to cache.
      ;;
    *)
      # Upload only complete data. A failed generation must not leave a cache
      # marker, or every later run would get a "hit" on incomplete data.
      echo "Data generation failed for $BENCH; skipping cache upload" >&2
      exit 1
      ;;
  esac
fi
