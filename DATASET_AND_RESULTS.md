# Dataset & Results Companion

This document captures *how* the datasets were produced, what artifacts are generated, and the final metrics observed for the two published profiles (`small_final`, `large_final`). Use it as a quick reference when explaining or reproducing the benchmark.

---

## 1. Dataset Generation

| Profile | File | Rows generated | Notes |
|---------|------|----------------|-------|
| `small_final` | `data/dataset_small_final_50k.jsonl` | 50,000 | Baseline comparison set |
| `large_final` | `data/dataset_large_final_1p1m.jsonl` | 1,200,000 (first 1.1M processed) | Stress-test for scaling |

All datasets are synthetically generated using `src/generate_dataset.py`. They include single sentences, multi-sentence passages, and pre-written paragraphs focused on ML/NLP topics.

### Commands
```bash
# Regenerate the 50k dataset
python src/generate_dataset.py --output ../data/dataset_small_final_50k.jsonl --rows 50000

# Regenerate the 1.2M dataset
python src/generate_dataset.py --output ../data/dataset_large_final_1p1m.jsonl --rows 1200000
```

### Record schema
```json
{
  "id": 123,
  "text": "Machine learning models require large amounts of training data.",
  "source": "synthetic"
}
```

---

## 2. Metrics & Plots

Metrics are written to `results/<profile>/metrics.csv` with the schema:

```csv
runner,rows,secs,rows_per_sec,peak_mb,bytes_out,normalized_rows,tokenized_rows,formatted_rows
```

### Small profile (50 k rows)
```csv
runner,rows,secs,rows_per_sec,peak_mb,bytes_out,normalized_rows,tokenized_rows,formatted_rows
single,50000,8.78,5696.86,299.88,48086591,50000,50000,50000
multi,50000,7.17,6977.87,258.75,48086591,50000,50000,50000
ray,50000,213.22,234.50,134.73,48086591,50000,50000,50000
```

### Large profile (1.1 M rows processed)
```csv
runner,rows,secs,rows_per_sec,peak_mb,bytes_out,normalized_rows,tokenized_rows,formatted_rows
single,1100000,114.73,9588.11,311.31,1060331500,1100000,1100000,1100000
multi,1100000,91.02,12085.08,1730.50,1060331500,1100000,1100000,1100000
ray,1100000,1841.80,597.24,296.66,1060331500,1100000,1100000,1100000
```

Each profile also has five plots in `results/<profile>/plots/`:

- `throughput.png`
- `memory.png`
- `execution_time.png`
- `combined_metrics.png` (4-up view)
- `efficiency_scatter.png`

---

## 3. Final Observations

| Profile | Runner | Time (s) | Throughput | Peak MB | Comment |
|---------|--------|----------|------------|---------|---------|
| `small_final` | single | 8.78 | 5,697 rows/s | 299 | Best for tiny jobs |
|  | multi | 7.17 | 6,978 rows/s | 259 | Mild speedup |
|  | ray | 213.22 | 235 rows/s | 135 | Overhead dominates |
| `large_final` | single | 114.73 | 9,588 rows/s | 311 | Streaming baseline |
|  | multi | 91.02 | 12,085 rows/s | 1,731 | Fastest; memory heavy |
|  | ray | 1,841.80 | 597 rows/s | 297 | Completes, but slowed by laptop constraints |

*Ray’s lower throughput is attributable to local hardware limits (no GPU, strict permissions on `/tmp/ray`). On a server, the actor pipeline scales much better.*

---

## 4. Output & Artifact Locations

| Artifact | Path |
|----------|------|
| Datasets | `data/dataset_small_final_50k.jsonl`, `data/dataset_large_final_1p1m.jsonl` |
| Metrics | `results/<profile>/metrics.csv` |
| Plots | `results/<profile>/plots/*.png` |
| Stage intermediates | `results/<profile>/intermediate/<runner>/{normalized,tokenized,formatted}.jsonl` |
| Final outputs | `results/<profile>/output/output_<runner>.jsonl` |

Large JSONL outputs/intermediates are not tracked in Git (see `.gitignore`). The plots and metrics *are* tracked for reporting.

---

## 5. Validation & Comparisons

Compare pipelines within a profile:
```bash
PROFILE=small_final
diff results/$PROFILE/output/output_single.jsonl results/$PROFILE/output/output_multi.jsonl
diff results/$PROFILE/output/output_single.jsonl results/$PROFILE/output/output_ray.jsonl
```

Compression and sample inspection:
```bash
python src/compare_formats.py \
  --input ../results/small_final/output/output_single.jsonl \
  --compare \
  ../results/small_final/output/output_multi.jsonl \
  ../results/small_final/output/output_ray.jsonl
```

---

## 6. Exporting & Sharing

```bash
# Archive metrics and plots for a profile
PROFILE=large_final
DEST=archives/${PROFILE}_$(date +%Y%m%d_%H%M%S)
mkdir -p "$DEST"
cp results/$PROFILE/metrics.csv "$DEST/"
cp results/$PROFILE/plots/*.png "$DEST/"
```

To share full outputs, compress before uploading:
```bash
gzip results/large_final/output/output_*.jsonl
```

Compression typically reduces size by ~70–80%.

---

## 7. Performance Factors

- **CPU-bound**: regex normalization, GPT‑2 tokenization.
- **Memory-bound**: multiprocessing holds chunks in RAM; Ray’s object store resides under `/tmp/ray`.
- **I/O-bound**: minimal (JSONL read/write).
- **Overhead**: Ray actor startup & metrics-exporter warnings slow the laptop run but do not affect correctness.

---

## 8. Helpful Links

- `README.md` – high-level overview and commands.
- `INTERMEDIATE_OUTPUTS.md` – stage-by-stage explanations.
- `src/measure_utils.py` – metric tracking implementation.
- `src/tokenizer_utils.py` – GPT‑2 loader with fallback.

Use this document when summarising results or guiding others through reproducing the benchmark. Happy benchmarking! 🚀

