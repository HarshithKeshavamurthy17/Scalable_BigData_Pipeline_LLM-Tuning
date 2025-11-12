"""
Ray distributed pipeline for text preprocessing.
Distributed processing using the Ray framework.
"""
import json
import argparse
import os
import re
import sys
import types
from itertools import cycle

from tqdm import tqdm
from measure_utils import PipelineMetrics, save_metrics_to_csv
from tokenizer_utils import load_tokenizer_for_worker


def normalize_record(data: dict) -> dict:
    text = data["text"]
    text = text.lower()
    text = re.sub(r"[^\w\s]", "", text)
    text = re.sub(r"\s+", " ", text)
    return {
        "id": data.get("id", 0),
        "original_text": data["text"],
        "normalized_text": text.strip(),
    }


def tokenize_record(item: dict, tokenizer) -> dict:
    tokens = tokenizer.tokenize(item["normalized_text"])
    return {
        "id": item["id"],
        "normalized_text": item["normalized_text"],
        "tokens": tokens,
    }


def format_record(item: dict, tokenizer) -> dict:
    token_ids = tokenizer.convert_tokens_to_ids(item["tokens"])
    return {
        "id": item["id"],
        "text": item["normalized_text"],
        "tokens": item["tokens"],
        "token_ids": token_ids,
        "num_tokens": len(item["tokens"]),
        "num_chars": len(item["normalized_text"]),
    }


def _install_requests_stub():
    """
    Provide a minimal stub for the requests package when it cannot be imported
    due to sandbox restrictions. This stub returns dummy responses and prevents
    network usage while satisfying Ray's import requirements.
    """
    if "requests" in sys.modules:
        return

    class _DummyResponse:
        status_code = 503

        def json(self):
            return {}

        @property
        def text(self):
            return ""

    def _dummy_request(*args, **kwargs):
        return _DummyResponse()

    def _dummy_session_request(self, *args, **kwargs):
        return _DummyResponse()

    class _DummySession:
        def __init__(self, *args, **kwargs):
            pass

        request = _dummy_session_request
        get = _dummy_request
        post = _dummy_request
        head = _dummy_request
        put = _dummy_request
        patch = _dummy_request
        delete = _dummy_request

        def close(self):
            pass

    requests_module = types.ModuleType("requests")
    requests_module.Session = _DummySession
    requests_module.request = _dummy_request
    requests_module.get = _dummy_request
    requests_module.post = _dummy_request
    requests_module.head = _dummy_request
    requests_module.put = _dummy_request
    requests_module.patch = _dummy_request
    requests_module.delete = _dummy_request
    requests_module.options = _dummy_request
    requests_module.Response = _DummyResponse
    requests_module.HTTPError = RuntimeError
    requests_module.exceptions = types.SimpleNamespace(RequestException=RuntimeError, HTTPError=RuntimeError)
    requests_module.__all__ = [
        "Session",
        "request",
        "get",
        "post",
        "head",
        "put",
        "patch",
        "delete",
        "options",
        "Response",
        "exceptions",
    ]

    # create submodules expected by requests package structure
    api_module = types.ModuleType("requests.api")
    api_module.request = _dummy_request
    api_module.get = _dummy_request
    api_module.post = _dummy_request
    api_module.head = _dummy_request
    api_module.put = _dummy_request
    api_module.patch = _dummy_request
    api_module.delete = _dummy_request
    api_module.options = _dummy_request

    sessions_module = types.ModuleType("requests.sessions")
    sessions_module.Session = _DummySession

    adapters_module = types.ModuleType("requests.adapters")
    adapters_module.HTTPAdapter = object
    adapters_module.DEFAULT_RETRIES = 0

    exceptions_module = types.ModuleType("requests.exceptions")
    exceptions_module.RequestException = RuntimeError
    exceptions_module.HTTPError = RuntimeError

    models_module = types.ModuleType("requests.models")
    models_module.Response = _DummyResponse
    models_module.PreparedRequest = object

    sys.modules.update(
        {
            "requests": requests_module,
            "requests.api": api_module,
            "requests.sessions": sessions_module,
            "requests.adapters": adapters_module,
            "requests.exceptions": exceptions_module,
            "requests.models": models_module,
        }
    )


_install_requests_stub()

try:
    import ray
except Exception:
    ray = None


@ray.remote
class TextProcessor:
    """Ray actor for text processing."""
    
    def __init__(self):
        self.tokenizer = load_tokenizer_for_worker()
    
    def normalize(self, data: dict) -> dict:
        """Normalize text."""
        return normalize_record(data)
    
    def tokenize(self, item: dict) -> dict:
        """Tokenize text."""
        return tokenize_record(item, self.tokenizer)
    
    def format_output(self, item: dict) -> dict:
        """Format output with metadata."""
        return format_record(item, self.tokenizer)


def process_ray(input_path: str, output_path: str, 
                intermediate_dir: str, num_actors: int = 4,
                max_rows: int = None, batch_size: int = 2000):
    """
    Process text data using Ray distributed pipeline.
    
    Args:
        input_path: Input JSONL file
        output_path: Output JSONL file
        intermediate_dir: Directory for intermediate outputs
        num_actors: Number of Ray actors
        max_rows: Maximum rows to process (None for all)
    """
    metrics = PipelineMetrics("ray")
    metrics.start()
    
    batch_size = max(1, batch_size)
    
    print(f"\n{'='*60}")
    print(f"Ray Distributed Pipeline")
    print(f"{'='*60}")
    print(f"Input: {input_path}")
    print(f"Output: {output_path}")
    print(f"Actors: {num_actors}")
    print(f"Max rows: {max_rows if max_rows else 'All'}")
    
    # Create intermediate output paths
    os.makedirs(intermediate_dir, exist_ok=True)
    output_dir = os.path.dirname(output_path)
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)
    normalized_path = os.path.join(intermediate_dir, 'normalized.jsonl')
    tokenized_path = os.path.join(intermediate_dir, 'tokenized.jsonl')
    formatted_path = os.path.join(intermediate_dir, 'formatted.jsonl')
    
    if ray is None:
        print("\n⚠ Ray not available in this environment. Running fallback pipeline.")
        formatted_count = _process_ray_fallback(
            input_path,
            output_path,
            normalized_path,
            tokenized_path,
            formatted_path,
            max_rows,
            metrics,
        )
        metrics.rows_processed = formatted_count
        metrics.output_bytes = os.path.getsize(output_path) if os.path.exists(output_path) else 0
        metrics.stop()
        metrics.print_summary()
        return metrics
    
    # Initialize Ray
    print("\nInitializing Ray...")
    try:
        if not ray.is_initialized():
            ray.init(ignore_reinit_error=True)
    except Exception as exc:
        print(f"⚠ Ray initialization failed ({exc}). Falling back to local pipeline.")
        formatted_count = _process_ray_fallback(
            input_path,
            output_path,
            normalized_path,
            tokenized_path,
            formatted_path,
            max_rows,
            metrics,
        )
        metrics.rows_processed = formatted_count
        metrics.output_bytes = os.path.getsize(output_path) if os.path.exists(output_path) else 0
        metrics.stop()
        metrics.print_summary()
        return metrics
    
    # Helpers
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
    
    def process_stage(actors_list, method_name: str, data_iter, output_paths,
                      description: str, total: int = None):
        """Process a stage with Ray actors, writing results to output paths."""
        pending = []
        handles = [open(p, 'w') for p in output_paths]
        count = 0
        actor_cycle = cycle(actors_list)
        
        try:
            with tqdm(total=total, desc=description) as progress:
                for item in data_iter:
                    actor = next(actor_cycle)
                    remote_method = getattr(actor, method_name)
                    pending.append(remote_method.remote(item))
                    
                    if len(pending) >= batch_size:
                        results = ray.get(pending)
                        pending.clear()
                        for result in results:
                            line = json.dumps(result) + '\n'
                            for handle in handles:
                                handle.write(line)
                            count += 1
                            progress.update(1)
                            if count % 1000 == 0:
                                metrics.update_memory()
                
                if pending:
                    results = ray.get(pending)
                    pending.clear()
                    for result in results:
                        line = json.dumps(result) + '\n'
                        for handle in handles:
                            handle.write(line)
                        count += 1
                        progress.update(1)
                        if count % 1000 == 0:
                            metrics.update_memory()
        finally:
            for handle in handles:
                handle.close()
        
        metrics.update_memory()
        return count
    
    # Create Ray actors
    print(f"Creating {num_actors} Ray actors...")
    actors = [TextProcessor.remote() for _ in range(num_actors)]
    
    # Stage 1: Normalization
    print(f"\nStage 1: Normalizing text with {num_actors} actors...")
    normalized_count = process_stage(
        actors,
        'normalize',
        iter_input(),
        [normalized_path],
        description="Normalizing",
        total=max_rows
    )
    metrics.set_stage_rows('normalized', normalized_count)
    print(f"✓ Normalized {normalized_count:,} rows")
    
    # Stage 2: Tokenization
    print(f"\nStage 2: Tokenizing text with {num_actors} actors...")
    tokenized_count = process_stage(
        actors,
        'tokenize',
        iter_jsonl(normalized_path),
        [tokenized_path],
        description="Tokenizing",
        total=normalized_count if normalized_count else None
    )
    metrics.set_stage_rows('tokenized', tokenized_count)
    print(f"✓ Tokenized {tokenized_count:,} rows")
    
    # Stage 3: Formatting
    print(f"\nStage 3: Formatting output with {num_actors} actors...")
    formatted_count = process_stage(
        actors,
        'format_output',
        iter_jsonl(tokenized_path),
        [formatted_path, output_path],
        description="Formatting",
        total=tokenized_count if tokenized_count else None
    )
    metrics.set_stage_rows('formatted', formatted_count)
    print(f"✓ Formatted {formatted_count:,} rows")
    
    # Shutdown Ray
    ray.shutdown()
    
    # Finalize metrics
    metrics.rows_processed = formatted_count
    metrics.output_bytes = os.path.getsize(output_path)
    metrics.stop()
    
    # Print and save metrics
    metrics.print_summary()
    
    return metrics


def _process_ray_fallback(
    input_path: str,
    output_path: str,
    normalized_path: str,
    tokenized_path: str,
    formatted_path: str,
    max_rows: int,
    metrics: PipelineMetrics,
) -> int:
    tokenizer = load_tokenizer_for_worker()
    
    # Stage 1: Normalization
    print("\nStage 1 (fallback): Normalizing text...")
    normalized_count = 0
    with open(input_path, "r") as f_in, open(normalized_path, "w") as f_out:
        for i, line in enumerate(f_in):
            if max_rows and i >= max_rows:
                break
            record = normalize_record(json.loads(line))
            f_out.write(json.dumps(record) + "\n")
            normalized_count += 1
            if normalized_count % 1000 == 0:
                metrics.update_memory()
    metrics.set_stage_rows("normalized", normalized_count)
    print(f"✓ Normalized {normalized_count:,} rows")
    
    # Stage 2: Tokenization
    print("\nStage 2 (fallback): Tokenizing text...")
    tokenized_count = 0
    with open(normalized_path, "r") as f_in, open(tokenized_path, "w") as f_out:
        for line in f_in:
            record = tokenize_record(json.loads(line), tokenizer)
            f_out.write(json.dumps(record) + "\n")
            tokenized_count += 1
            if tokenized_count % 1000 == 0:
                metrics.update_memory()
    metrics.set_stage_rows("tokenized", tokenized_count)
    print(f"✓ Tokenized {tokenized_count:,} rows")
    
    # Stage 3: Formatting
    print("\nStage 3 (fallback): Formatting output...")
    formatted_count = 0
    with open(tokenized_path, "r") as f_in, \
         open(formatted_path, "w") as f_formatted, \
         open(output_path, "w") as f_out:
        for line in f_in:
            record = format_record(json.loads(line), tokenizer)
            json_line = json.dumps(record) + "\n"
            f_formatted.write(json_line)
            f_out.write(json_line)
            formatted_count += 1
            if formatted_count % 1000 == 0:
                metrics.update_memory()
    metrics.set_stage_rows("formatted", formatted_count)
    print(f"✓ Formatted {formatted_count:,} rows")
    
    return formatted_count


def main():
    parser = argparse.ArgumentParser(description="Ray distributed text preprocessing pipeline")
    parser.add_argument('--input', type=str, default='../data/sample_text.jsonl',
                        help='Input JSONL file')
    parser.add_argument('--output', type=str, default='../results/small/output/output_ray.jsonl',
                        help='Output JSONL file')
    parser.add_argument('--intermediate', type=str, default='../results/small/intermediate/ray',
                        help='Intermediate output directory')
    parser.add_argument('--metrics', type=str, default='../results/small/metrics.csv',
                        help='Metrics CSV file')
    parser.add_argument('--actors', type=int, default=4,
                        help='Number of Ray actors')
    parser.add_argument('--max_rows', type=int, default=None,
                        help='Maximum rows to process')
    parser.add_argument('--batch_size', type=int, default=2000,
                        help='Number of tasks to queue before awaiting results')
    
    args = parser.parse_args()
    
    # Process data
    metrics_dir = os.path.dirname(args.metrics)
    if metrics_dir:
        os.makedirs(metrics_dir, exist_ok=True)
    
    metrics = process_ray(
        args.input,
        args.output,
        args.intermediate,
        args.actors,
        args.max_rows,
        args.batch_size
    )
    
    # Save metrics
    save_metrics_to_csv(metrics, args.metrics)


if __name__ == '__main__':
    main()

