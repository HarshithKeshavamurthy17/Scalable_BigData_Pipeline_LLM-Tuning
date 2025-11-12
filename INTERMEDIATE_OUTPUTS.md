# Intermediate Outputs Documentation

## Overview

Each pipeline generates intermediate outputs at three processing stages. These outputs enable:

* **Debugging**: Verify correctness at each stage
* **Analysis**: Understand transformation effects
* **Validation**: Compare outputs across pipelines
* **Optimization**: Identify bottlenecks

## Directory Structure

```
results/<profile>/intermediate/
├── single/
│   ├── normalized.jsonl
│   ├── tokenized.jsonl
│   └── formatted.jsonl
├── multi/
│   ├── normalized.jsonl
│   ├── tokenized.jsonl
│   └── formatted.jsonl
└── ray/
    ├── normalized.jsonl
    ├── tokenized.jsonl
    └── formatted.jsonl
```

## Processing Stages

### Stage 1: Normalization

**Purpose**: Clean and standardize text

**Operations**:
1. Convert to lowercase
2. Remove punctuation
3. Collapse multiple spaces
4. Trim whitespace

**Input Example**:
```json
{
  "id": 0,
  "text": "Machine learning models require LARGE amounts of training data!",
  "source": "synthetic"
}
```

**Output Format** (`normalized.jsonl`):
```json
{
  "id": 0,
  "original_text": "Machine learning models require LARGE amounts of training data!",
  "normalized_text": "machine learning models require large amounts of training data"
}
```

**File Characteristics**:
* Slightly larger than input (includes both original and normalized)
* Row count: Same as input
* Purpose: Quality control and debugging

### Stage 2: Tokenization

**Purpose**: Convert text to tokens using GPT-2 tokenizer

**Operations**:
1. Apply BPE (Byte Pair Encoding) tokenization
2. Generate token list
3. Preserve normalized text for reference

**Input**: Output from Stage 1

**Output Format** (`tokenized.jsonl`):
```json
{
  "id": 0,
  "normalized_text": "machine learning models require large amounts of training data",
  "tokens": [
    "machine",
    "Ġlearning",
    "Ġmodels",
    "Ġrequire",
    "Ġlarge",
    "Ġamounts",
    "Ġof",
    "Ġtraining",
    "Ġdata"
  ]
}
```

**Token Format Notes**:
* `Ġ` prefix indicates a space before the token
* This is GPT-2's internal representation
* Tokens can be single characters or multi-character sequences

**File Characteristics**:
* Largest intermediate file (includes text + token list)
* Row count: Same as input
* Most verbose for debugging tokenization issues

### Stage 3: Formatting

**Purpose**: Add metadata and prepare final output

**Operations**:
1. Convert tokens to token IDs
2. Count tokens and characters
3. Remove intermediate fields
4. Format for final output

**Input**: Output from Stage 2

**Output Format** (`formatted.jsonl`):
```json
{
  "id": 0,
  "text": "machine learning models require large amounts of training data",
  "tokens": ["machine", "Ġlearning", "Ġmodels", ...],
  "token_ids": [30728, 4673, 4981, 2421, 1588, 13375, 286, 3047, 1366],
  "num_tokens": 9,
  "num_chars": 62
}
```

**Token IDs**:
* Integer representation of tokens
* Used by ML models for processing
* Vocabulary size for GPT-2: 50,257 tokens

**File Characteristics**:
* Similar size to tokenized output
* Row count: Same as input
* This is the final output format (also saved as `output_<runner>.jsonl`)

## File Sizes

For a 50,000 row dataset:

| Stage       | File Size | Per Record | Description                    |
| ----------- | --------- | ---------- | ------------------------------ |
| Input       | 3-5 MB    | ~70 bytes  | Original text only             |
| Normalized  | 6-10 MB   | ~140 bytes | Original + normalized text     |
| Tokenized   | 10-15 MB  | ~220 bytes | Text + token lists             |
| Formatted   | 8-12 MB   | ~180 bytes | Final output with all metadata |

## Usage Examples

### Inspect Intermediate Outputs

```bash
PROFILE=small  # or large
# View first 5 records from each stage
head -n 5 results/$PROFILE/intermediate/single/normalized.jsonl
head -n 5 results/$PROFILE/intermediate/single/tokenized.jsonl
head -n 5 results/$PROFILE/intermediate/single/formatted.jsonl
```

### Compare Stages Across Pipelines

```bash
# Compare normalization across runners
PROFILE=small
diff results/$PROFILE/intermediate/single/normalized.jsonl results/$PROFILE/intermediate/multi/normalized.jsonl
diff results/$PROFILE/intermediate/single/normalized.jsonl results/$PROFILE/intermediate/ray/normalized.jsonl
```

**Expected**: Should be identical (or reordered)

### Extract Statistics

```bash
# Count rows at each stage
PROFILE=small
wc -l results/$PROFILE/intermediate/single/*.jsonl

# Check file sizes
PROFILE=small
ls -lh results/$PROFILE/intermediate/single/
```

### Analyze Token Distribution

```python
import json
from collections import Counter

# Load tokenized output
PROFILE = "small"
tokens = []
with open(f'results/{PROFILE}/intermediate/single/tokenized.jsonl', 'r') as f:
    for line in f:
        data = json.loads(line)
        tokens.extend(data['tokens'])

# Top 20 most common tokens
print(Counter(tokens).most_common(20))
```

### Validate Processing

```python
import json

# Check that all stages have same row count
PROFILE = "small"
stages = ['normalized.jsonl', 'tokenized.jsonl', 'formatted.jsonl']
for stage in stages:
    with open(f'results/{PROFILE}/intermediate/single/{stage}', 'r') as f:
        count = sum(1 for _ in f)
    print(f"{stage}: {count:,} rows")
```

## Debugging Use Cases

### 1. Normalization Issues

**Problem**: Text not normalized correctly

**Solution**:
```bash
# Check specific record
PROFILE=small
grep '"id": 123' results/$PROFILE/intermediate/single/normalized.jsonl | python -m json.tool
```

### 2. Tokenization Errors

**Problem**: Unexpected tokens or token counts

**Solution**:
```python
# Find records with many tokens
import json
PROFILE = "small"

with open(f'results/{PROFILE}/intermediate/single/tokenized.jsonl', 'r') as f:
    for line in f:
        data = json.loads(line)
        if len(data['tokens']) > 100:  # Threshold
            print(f"ID {data['id']}: {len(data['tokens'])} tokens")
            print(f"Text: {data['normalized_text'][:100]}...")
```

### 3. Token ID Mismatches

**Problem**: Token IDs don't match tokens

**Solution**:
```python
from transformers import GPT2TokenizerFast

tokenizer = GPT2TokenizerFast.from_pretrained('gpt2')

# Verify token ID conversion
tokens = ["machine", "Ġlearning"]
token_ids = tokenizer.convert_tokens_to_ids(tokens)
print(f"Tokens: {tokens}")
print(f"Token IDs: {token_ids}")
```

### 4. Row Count Discrepancies

**Problem**: Different row counts across stages

**Solution**:
```bash
# Count rows at each stage
PROFILE=small
for file in results/$PROFILE/intermediate/single/*.jsonl; do
    echo "$file: $(wc -l < $file)"
done
```

## Performance Analysis

### Stage Timing

To measure individual stage performance, modify the pipeline scripts to add timing:

```python
import time

# Stage 1
start = time.time()
# ... normalization code ...
print(f"Normalization: {time.time() - start:.2f}s")

# Stage 2
start = time.time()
# ... tokenization code ...
print(f"Tokenization: {time.time() - start:.2f}s")

# Stage 3
start = time.time()
# ... formatting code ...
print(f"Formatting: {time.time() - start:.2f}s")
```

### Expected Stage Distribution

For typical workloads:
* Normalization: 10-20% of total time (regex operations)
* Tokenization: 60-70% of total time (BPE algorithm)
* Formatting: 10-20% of total time (simple operations)

### Bottleneck Identification

**Tokenization is usually the bottleneck** because:
1. BPE algorithm is computationally intensive
2. Requires vocabulary lookups
3. Produces variable-length output

**Optimization strategies**:
* Increase parallelization for tokenization stage
* Use batch processing
* Cache tokenizer instance (already done)

## Cleanup

### Remove Intermediate Files

```bash
# Remove all intermediate outputs for a profile
PROFILE=small
rm -rf results/$PROFILE/intermediate/

# Remove for specific runner
rm -rf results/$PROFILE/intermediate/single/
```

### Disk Space Management

For large datasets, intermediate files can be substantial:

```bash
# Check space usage
PROFILE=small
du -sh results/$PROFILE/intermediate/*

# Compress intermediate outputs
gzip results/$PROFILE/intermediate/*/*.jsonl
```

**Note**: Intermediate files are regenerated on each run, so safe to delete after validation.

## Troubleshooting

### Missing Intermediate Files

**Cause**: Pipeline failed before writing files

**Solution**: Check error logs, verify input file exists

### Corrupted JSONL

**Cause**: Pipeline interrupted mid-write

**Solution**: Re-run pipeline, ensure sufficient disk space

### Size Mismatches

**Cause**: Different ordering in parallel pipelines

**Solution**: Sort files before comparison:

```bash
PROFILE=small
sort results/$PROFILE/intermediate/single/normalized.jsonl > single_sorted.jsonl
sort results/$PROFILE/intermediate/multi/normalized.jsonl > multi_sorted.jsonl
diff single_sorted.jsonl multi_sorted.jsonl
```

## Best Practices

1. **Keep intermediates for validation**: Don't delete until final output verified
2. **Compare across pipelines**: Ensure consistency
3. **Archive for debugging**: Save intermediates if troubleshooting needed
4. **Monitor disk space**: Large datasets generate large intermediate files
5. **Use for optimization**: Profile stage timings to identify bottlenecks

