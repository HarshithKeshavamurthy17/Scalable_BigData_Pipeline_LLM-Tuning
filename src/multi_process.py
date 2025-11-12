"""
Multiprocessing pipeline for text preprocessing.
Parallel processing using Python's multiprocessing module.
"""
import json
import argparse
import os
import re
from multiprocessing import Pool, cpu_count
from tqdm import tqdm
from measure_utils import PipelineMetrics, save_metrics_to_csv
from tokenizer_utils import load_tokenizer_for_worker


# Initialize tokenizer at module level for worker processes
tokenizer = None


def init_worker():
    """Initialize worker process with tokenizer."""
    global tokenizer
    tokenizer = load_tokenizer_for_worker()


def normalize_text_worker(data: dict) -> dict:
    """Worker function for text normalization."""
    text = data['text']
    text = text.lower()
    text = re.sub(r'[^\w\s]', '', text)
    text = re.sub(r'\s+', ' ', text)
    return {
        'id': data.get('id', 0),
        'original_text': data['text'],
        'normalized_text': text.strip()
    }


def tokenize_text_worker(item: dict) -> dict:
    """Worker function for tokenization."""
    global tokenizer
    tokens = tokenizer.tokenize(item['normalized_text'])
    return {
        'id': item['id'],
        'normalized_text': item['normalized_text'],
        'tokens': tokens
    }


def format_output_worker(item: dict) -> dict:
    """Worker function for output formatting."""
    global tokenizer
    token_ids = tokenizer.convert_tokens_to_ids(item['tokens'])
    return {
        'id': item['id'],
        'text': item['normalized_text'],
        'tokens': item['tokens'],
        'token_ids': token_ids,
        'num_tokens': len(item['tokens']),
        'num_chars': len(item['normalized_text']),
    }


def process_multi(input_path: str, output_path: str, 
                  intermediate_dir: str, workers: int = None,
                  max_rows: int = None, chunk_size: int = 1000):
    """
    Process text data using multiprocessing pipeline.
    
    Args:
        input_path: Input JSONL file
        output_path: Output JSONL file
        intermediate_dir: Directory for intermediate outputs
        workers: Number of worker processes (None for CPU count)
        max_rows: Maximum rows to process (None for all)
    """
    if workers is None:
        workers = cpu_count()
    
    metrics = PipelineMetrics("multi")
    metrics.start()
    
    print(f"\n{'='*60}")
    print(f"Multiprocessing Pipeline")
    print(f"{'='*60}")
    print(f"Input: {input_path}")
    print(f"Output: {output_path}")
    print(f"Workers: {workers}")
    print(f"Max rows: {max_rows if max_rows else 'All'}")
    
    # Create intermediate output paths
    os.makedirs(intermediate_dir, exist_ok=True)
    output_dir = os.path.dirname(output_path)
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)
    normalized_path = os.path.join(intermediate_dir, 'normalized.jsonl')
    tokenized_path = os.path.join(intermediate_dir, 'tokenized.jsonl')
    formatted_path = os.path.join(intermediate_dir, 'formatted.jsonl')
    
    # Helper generators
    def iter_input():
        with open(input_path, 'r') as f:
            for i, line in enumerate(f):
                if max_rows and i >= max_rows:
                    break
                yield json.loads(line)
    
    def iter_jsonl(path: str):
        with open(path, 'r') as f:
            for line in f:
                yield json.loads(line)
    
    # Stage 1: Normalization
    print(f"\nStage 1: Normalizing text with {workers} workers...")
    normalized_count = 0
    with Pool(processes=workers) as pool, open(normalized_path, 'w') as f_out:
        iterator = pool.imap(
            normalize_text_worker,
            iter_input(),
            chunksize=max(1, chunk_size)
        )
        for item in tqdm(
            iterator,
            total=max_rows if max_rows else None,
            desc="Normalizing",
        ):
            f_out.write(json.dumps(item) + '\n')
            normalized_count += 1
            if normalized_count % 1000 == 0:
                metrics.update_memory()
        metrics.update_memory()
    metrics.set_stage_rows('normalized', normalized_count)
    print(f"✓ Normalized {normalized_count:,} rows")
    
    # Stage 2: Tokenization
    print(f"\nStage 2: Tokenizing text with {workers} workers...")
    tokenized_count = 0
    with Pool(processes=workers, initializer=init_worker) as pool, \
         open(tokenized_path, 'w') as f_out:
        iterator = pool.imap(
            tokenize_text_worker,
            iter_jsonl(normalized_path),
            chunksize=max(1, chunk_size)
        )
        for item in tqdm(
            iterator,
            total=normalized_count if normalized_count else None,
            desc="Tokenizing"
        ):
            f_out.write(json.dumps(item) + '\n')
            tokenized_count += 1
            if tokenized_count % 1000 == 0:
                metrics.update_memory()
        metrics.update_memory()
    metrics.set_stage_rows('tokenized', tokenized_count)
    print(f"✓ Tokenized {tokenized_count:,} rows")
    
    # Stage 3: Formatting
    print(f"\nStage 3: Formatting output with {workers} workers...")
    formatted_count = 0
    with Pool(processes=workers, initializer=init_worker) as pool, \
         open(formatted_path, 'w') as formatted_out, \
         open(output_path, 'w') as final_out:
        iterator = pool.imap(
            format_output_worker,
            iter_jsonl(tokenized_path),
            chunksize=max(1, chunk_size)
        )
        for item in tqdm(
            iterator,
            total=tokenized_count if tokenized_count else None,
            desc="Formatting"
        ):
            json_line = json.dumps(item) + '\n'
            formatted_out.write(json_line)
            final_out.write(json_line)
            formatted_count += 1
            if formatted_count % 1000 == 0:
                metrics.update_memory()
        metrics.update_memory()
    metrics.set_stage_rows('formatted', formatted_count)
    print(f"✓ Formatted {formatted_count:,} rows")
    
    # Finalize metrics
    metrics.rows_processed = formatted_count
    metrics.output_bytes = os.path.getsize(output_path)
    metrics.stop()
    
    # Print and save metrics
    metrics.print_summary()
    
    return metrics


def main():
    parser = argparse.ArgumentParser(description="Multiprocessing text preprocessing pipeline")
    parser.add_argument('--input', type=str, default='../data/sample_text.jsonl',
                        help='Input JSONL file')
    parser.add_argument('--output', type=str, default='../results/small/output/output_multi.jsonl',
                        help='Output JSONL file')
    parser.add_argument('--intermediate', type=str, default='../results/small/intermediate/multi',
                        help='Intermediate output directory')
    parser.add_argument('--metrics', type=str, default='../results/small/metrics.csv',
                        help='Metrics CSV file')
    parser.add_argument('--workers', type=int, default=None,
                        help='Number of worker processes')
    parser.add_argument('--max_rows', type=int, default=None,
                        help='Maximum rows to process')
    parser.add_argument('--chunk_size', type=int, default=1000,
                        help='Chunk size for multiprocessing pool')
    
    args = parser.parse_args()
    
    # Process data
    metrics_dir = os.path.dirname(args.metrics)
    if metrics_dir:
        os.makedirs(metrics_dir, exist_ok=True)
    
    metrics = process_multi(
        args.input,
        args.output,
        args.intermediate,
        args.workers,
        args.max_rows,
        args.chunk_size
    )
    
    # Save metrics
    save_metrics_to_csv(metrics, args.metrics)


if __name__ == '__main__':
    main()

