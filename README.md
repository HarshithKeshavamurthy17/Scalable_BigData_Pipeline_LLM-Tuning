# LLM Pipeline Benchmark

> Benchmarking single-core, multiprocessing, and Ray-distributed preprocessing pipelines for LLM fine-tuning data.

<p align="center">
  <img src="results/large_final/plots/combined_metrics.png" width="650" alt="Combined metrics plot">
</p>

---

## 🧭 Table of Contents
1. [Project Snapshot](#-project-snapshot)
2. [Repository Layout](#-repository-layout)
3. [Quick Start](#-quick-start)
4. [Reproducing the Published Runs](#-reproducing-the-published-runs)
5. [Implementation Notes](#-implementation-notes)
6. [Troubleshooting & Tips](#-troubleshooting--tips)
7. [References](#-references)

---

## 📊 Project Snapshot

| Dataset | Rows processed | Single (rows/s) | Multi (rows/s) | Ray (rows/s) | Peak Memory |
|---------|----------------|-----------------|----------------|--------------|-------------|
| **small_final** | 50,000 | 5,697 | 6,978 | 235 | 300 MB / 259 MB / 135 MB |
| **large_final** | 1,100,000 | 9,588 | 12,085 | 597 | 311 MB / 1.73 GB / 297 MB |

*Multiprocessing delivers the best throughput on both profiles, but the Ray runner (while functional) is limited by laptop hardware constraints.*

---

## 📁 Repository Layout

```text
data/
  dataset_small_final_50k.jsonl
  dataset_large_final_1p1m.jsonl
results/
  small_final/
    metrics.csv
    plots/
      throughput.png
      memory.png
      execution_time.png
      combined_metrics.png
      efficiency_scatter.png
  large_final/
    metrics.csv
    plots/…
src/
  generate_dataset.py
  single_process.py
  multi_process.py
  ray_runner.py
  tokenizer_utils.py
  measure_utils.py
  plot_results.py
  compare_formats.py
run_all.py
run_large_dataset.sh
README.md
DATASET_AND_RESULTS.md
```

---

## ⚙️ Recreate This Project on a Fresh Machine

1. **Clone the repository**
   ```bash
   git clone https://github.com/HarshithKeshavamurthy17/Scalable_BigData_Pipeline_LLM-Tuning.git
   cd Scalable_BigData_Pipeline_LLM-Tuning
   ```

2. **Create (optional) and activate a virtual environment**
   ```bash
   python -m venv .venv
   source .venv/bin/activate        # Windows: .venv\Scripts\activate
   ```

3. **Install dependencies** (Python 3.10+ recommended)
```bash
   pip install --upgrade pip
pip install -r requirements.txt
```

4. **Pre-download the GPT‑2 tokenizer** to avoid the SimpleTokenizer fallback
```bash
   python -c "from transformers import GPT2TokenizerFast; GPT2TokenizerFast.from_pretrained('gpt2')"
   ```

5. **Run the provided benchmarks**
```bash
   # 50k profile
   python run_all.py \
     --rows 50000 \
     --max_rows 50000 \
     --dataset data/dataset_small_final_50k.jsonl \
     --results_profile small_final \
     --actors 2 \
     --workers 2 \
     --chunk_size 500 \
     --batch_size 500

   # 1.1M profile
   python run_all.py \
     --rows 1200000 \
     --max_rows 1100000 \
     --dataset data/dataset_large_final_1p1m.jsonl \
     --results_profile large_final \
     --actors 4 \
     --workers 4 \
     --chunk_size 2000 \
     --batch_size 2000
   ```

6. **Inspect results**
```bash
   cat results/small_final/metrics.csv
   cat results/large_final/metrics.csv
   ls results/small_final/plots
   ls results/large_final/plots
   ```

7. **(Optional) regenerate datasets**
```bash
   python src/generate_dataset.py --output data/dataset_small_final_50k.jsonl --rows 50000
   python src/generate_dataset.py --output data/dataset_large_final_1p1m.jsonl --rows 1200000
   ```

8. **(Optional) run smoke tests**
```bash
python quick_test.py
```

---

## 🚀 Reproducing the Published Runs

### Small profile (50 k rows)
```bash
python run_all.py \
  --rows 50000 \
  --max_rows 50000 \
  --dataset data/dataset_small_final_50k.jsonl \
  --results_profile small_final \
  --actors 2 \
  --workers 2 \
  --chunk_size 500 \
  --batch_size 500
```

### Large profile (1.1 M rows processed)
```bash
python run_all.py \
  --rows 1200000 \
  --max_rows 1100000 \
  --dataset data/dataset_large_final_1p1m.jsonl \
  --results_profile large_final \
  --actors 4 \
  --workers 4 \
  --chunk_size 2000 \
  --batch_size 2000
```

Each command:
1. Generates the dataset (unless `--skip_generate` is used).
2. Runs single, multiprocessing, and Ray pipelines.
3. Writes metrics, plots, stage intermediates, and outputs to `results/<profile>/`.

---

## 🛠 Implementation Notes

### Pipelines
1. **single_process.py** – fully streaming; writes normalized/tokenized/formatted stages to disk.
2. **multi_process.py** – uses `multiprocessing.Pool.imap` with configurable chunk size; streams intermediates.
3. **ray_runner.py** – actor-based; throttles outstanding tasks via `batch_size`. Falls back to a local loop if Ray cannot initialize.

All stages normalise text, tokenize with GPT‑2, then emit metadata (token IDs, counts). Metrics are captured via `PipelineMetrics` in `measure_utils.py`.

### Orchestration
`run_all.py` exposes a CLI to generate datasets, execute pipelines, and render plots. Key flags:

- `--rows`, `--max_rows`
- `--dataset`, `--results_profile`
- `--workers`, `--actors`, `--chunk_size`, `--batch_size`
- `--skip_generate`, `--skip_single`, `--skip_multi`, `--skip_ray`, `--skip_plots`
- `--append_metrics`, `--keep_intermediate`

`run_large_dataset.sh` wraps the large profile with environment overrides.

### Artifacts
| Artifact | Location |
|----------|----------|
| Datasets | `data/dataset_small_final_50k.jsonl`, `data/dataset_large_final_1p1m.jsonl` |
| Metrics | `results/<profile>/metrics.csv` |
| Plots | `results/<profile>/plots/*.png` |
| Stage outputs | `results/<profile>/intermediate/<runner>/*.jsonl` |
| Final outputs | `results/<profile>/output/output_<runner>.jsonl` |

*(Large JSONL outputs/intermediates are ignored in Git to keep the repo lean.)*

---

## 🧪 Optional: Run Pipelines Individually

```bash
# Single-process baseline (small dataset)
python src/single_process.py --input ../data/dataset_small_final_50k.jsonl --max_rows 50000

# Multiprocessing
python src/multi_process.py --input ../data/dataset_small_final_50k.jsonl --max_rows 50000 --workers 2 --chunk_size 500

# Ray distributed
python src/ray_runner.py --input ../data/dataset_small_final_50k.jsonl --max_rows 50000 --actors 2 --batch_size 500
```

To regenerate visualisations alone:

```bash
python src/plot_results.py --metrics ../results/small_final/metrics.csv --output_dir ../results/small_final/plots
python src/plot_results.py --metrics ../results/large_final/metrics.csv --output_dir ../results/large_final/plots
```

---

## 🛎 Troubleshooting & Tips

| Issue | Fix |
|-------|-----|
| Ray prints “Failed to establish connection to metrics exporter agent” | Usually harmless on laptops; decrease `--actors`/`--batch_size`, or run `ray stop && rm -rf /tmp/ray`. |
| Out-of-memory during multiprocessing | Lower `--chunk_size`/`--max_rows`, or reduce `--workers`. |
| Tokenizer fallback warning | Run the pre-download snippet so GPT‑2 weights are cached locally. |
| Compare output files | `python src/compare_formats.py --input ../results/<profile>/output/output_single.jsonl --compare …` |

---

## 📚 References

- [Ray Documentation](https://docs.ray.io/)
- [Transformers (Hugging Face)](https://huggingface.co/docs/transformers/)
- [Python multiprocessing](https://docs.python.org/3/library/multiprocessing.html)

---

## 👤 Author
Dirgh Jivani – METCS777 Term Project

For reproducibility and additional details, see `DATASET_AND_RESULTS.md` and `INTERMEDIATE_OUTPUTS.md`.

Enjoy benchmarking! 🚀

