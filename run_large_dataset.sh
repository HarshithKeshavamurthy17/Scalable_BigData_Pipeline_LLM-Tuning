#!/bin/bash
set -euo pipefail

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_ROOT"

# Configurable via environment variables
ROWS="${ROWS:-1100000}"
PROFILE="${PROFILE:-large_final}"
RESULTS_ROOT="${RESULTS_ROOT:-results}"
DATASET="${DATASET:-data/dataset_large_final_1p1m.jsonl}"
SKIP_GENERATE="${SKIP_GENERATE:-0}"
MAX_ROWS="${MAX_ROWS:-}"
WORKERS="${WORKERS:-}"
ACTORS="${ACTORS:-8}"
CHUNK_SIZE="${CHUNK_SIZE:-2000}"
BATCH_SIZE="${BATCH_SIZE:-2000}"

if [ -z "$WORKERS" ]; then
  WORKERS=$(python - <<'PY'
import multiprocessing
print(max(2, multiprocessing.cpu_count() - 1))
PY
)
fi

ARGS=(
  --results_profile "$PROFILE"
  --results_root "$RESULTS_ROOT"
  --actors "$ACTORS"
  --workers "$WORKERS"
  --chunk_size "$CHUNK_SIZE"
  --batch_size "$BATCH_SIZE"
  --dataset "$DATASET"
)

if [ "$SKIP_GENERATE" = "1" ]; then
  ARGS+=("--skip_generate")
else
  ARGS+=("--rows" "$ROWS")
fi

if [ -n "$MAX_ROWS" ]; then
  ARGS+=("--max_rows" "$MAX_ROWS")
fi

echo "============================================================"
echo "Running large dataset benchmark"
echo "  Profile:          $PROFILE"
echo "  Dataset:          $DATASET"
echo "  Rows (generate):  $ROWS"
echo "  Max rows (limit): ${MAX_ROWS:-All}"
echo "  Workers:          $WORKERS"
echo "  Actors:           $ACTORS"
echo "  Chunk size:       $CHUNK_SIZE"
echo "  Batch size:       $BATCH_SIZE"
echo "============================================================"
echo ""

python run_all.py "${ARGS[@]}"

echo ""
echo "Large dataset benchmark complete. Results stored under"
echo "  $(python - <<PY
import os
project_root = r"$PROJECT_ROOT"
print(os.path.join(project_root, "$RESULTS_ROOT", "$PROFILE"))
PY
)"



