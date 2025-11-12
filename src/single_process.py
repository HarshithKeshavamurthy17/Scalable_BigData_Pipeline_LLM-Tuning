"""
Single-process baseline pipeline for text preprocessing.
Sequential processing on a single CPU core.
"""
import json
import argparse
import os
import re
from tqdm import tqdm
from measure_utils import PipelineMetrics, save_metrics_to_csv
from tokenizer_utils import load_tokenizer


def normalize_text(text: str) -> str:
    """
    Stage 1: Normalize text.
    - Convert to lowercase
    - Remove punctuation
    - Collapse multiple spaces
    """
    text = text.lower()
    text = re.sub(r'[^\w\s]', '', text)
    text = re.sub(r'\s+', ' ', text)
    return text.strip()


def tokenize_text(text: str, tokenizer) -> list:
    """
    Stage 2: Tokenize text using GPT-2 tokenizer.
    """
    tokens = tokenizer.tokenize(text)
    return tokens


def format_output(text: str, tokens: list, tokenizer) -> dict:
    """
    Stage 3: Format output with metadata.
    """
    token_ids = tokenizer.convert_tokens_to_ids(tokens)
    return {
        'text': text,
        'tokens': tokens,
        'token_ids': token_ids,
        'num_tokens': len(tokens),
        'num_chars': len(text),
    }


def process_single(input_path: str, output_path: str, 
                   intermediate_dir: str, max_rows: int = None):
    """
    Process text data using single-process pipeline.
    
    Args:
        input_path: Input JSONL file
        output_path: Output JSONL file
        intermediate_dir: Directory for intermediate outputs
        max_rows: Maximum rows to process (None for all)
    """
    metrics = PipelineMetrics("single")
    metrics.start()
    
    print(f"\n{'='*60}")
    print(f"Single-Process Pipeline")
    print(f"{'='*60}")
    print(f"Input: {input_path}")
    print(f"Output: {output_path}")
    print(f"Max rows: {max_rows if max_rows else 'All'}")
    
    # Load tokenizer
    print("\nLoading tokenizer...")
    tokenizer = load_tokenizer()
    
    # Create intermediate output paths
    os.makedirs(intermediate_dir, exist_ok=True)
    output_dir = os.path.dirname(output_path)
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)
    normalized_path = os.path.join(intermediate_dir, 'normalized.jsonl')
    tokenized_path = os.path.join(intermediate_dir, 'tokenized.jsonl')
    formatted_path = os.path.join(intermediate_dir, 'formatted.jsonl')
    
    # Stage 1: Normalization
    print("\nStage 1: Normalizing text...")
    normalized_count = 0
    with open(input_path, 'r') as f_in, open(normalized_path, 'w') as f_out:
        for i, line in enumerate(tqdm(f_in, desc="Normalizing")):
            if max_rows and i >= max_rows:
                break
            data = json.loads(line)
            normalized = normalize_text(data['text'])
            record = {
                'id': data.get('id', i),
                'original_text': data['text'],
                'normalized_text': normalized
            }
            f_out.write(json.dumps(record) + '\n')
            normalized_count += 1
            if normalized_count % 1000 == 0:
                metrics.update_memory()
    
    metrics.update_memory()
    metrics.set_stage_rows('normalized', normalized_count)
    print(f"✓ Normalized {normalized_count:,} rows")
    
    # Stage 2: Tokenization
    print("\nStage 2: Tokenizing text...")
    tokenized_count = 0
    with open(normalized_path, 'r') as f_in, open(tokenized_path, 'w') as f_out:
        for line in tqdm(f_in, desc="Tokenizing"):
            item = json.loads(line)
            tokens = tokenize_text(item['normalized_text'], tokenizer)
            record = {
                'id': item['id'],
                'normalized_text': item['normalized_text'],
                'tokens': tokens
            }
            f_out.write(json.dumps(record) + '\n')
            tokenized_count += 1
            if tokenized_count % 1000 == 0:
                metrics.update_memory()
    
    metrics.update_memory()
    metrics.set_stage_rows('tokenized', tokenized_count)
    print(f"✓ Tokenized {tokenized_count:,} rows")
    
    # Stage 3: Formatting
    print("\nStage 3: Formatting output...")
    formatted_count = 0
    with open(tokenized_path, 'r') as f_in, \
         open(formatted_path, 'w') as formatted_out, \
         open(output_path, 'w') as final_out:
        for line in tqdm(f_in, desc="Formatting"):
            item = json.loads(line)
            formatted = format_output(item['normalized_text'], item['tokens'], tokenizer)
            formatted['id'] = item['id']
            json_line = json.dumps(formatted) + '\n'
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
    parser = argparse.ArgumentParser(description="Single-process text preprocessing pipeline")
    parser.add_argument('--input', type=str, default='../data/sample_text.jsonl',
                        help='Input JSONL file')
    parser.add_argument('--output', type=str, default='../results/small/output/output_single.jsonl',
                        help='Output JSONL file')
    parser.add_argument('--intermediate', type=str, default='../results/small/intermediate/single',
                        help='Intermediate output directory')
    parser.add_argument('--metrics', type=str, default='../results/small/metrics.csv',
                        help='Metrics CSV file')
    parser.add_argument('--max_rows', type=int, default=None,
                        help='Maximum rows to process')
    
    args = parser.parse_args()
    
    metrics_dir = os.path.dirname(args.metrics)
    if metrics_dir:
        os.makedirs(metrics_dir, exist_ok=True)
    
    # Process data
    metrics = process_single(args.input, args.output, args.intermediate, args.max_rows)
    
    # Save metrics
    save_metrics_to_csv(metrics, args.metrics)


if __name__ == '__main__':
    main()

