"""
Utility functions for measuring performance metrics across pipeline runners.
"""
import time
import psutil
import os
from typing import Dict, Any


class PipelineMetrics:
    """Track performance metrics for a pipeline run."""
    
    def __init__(self, runner_name: str):
        self.runner_name = runner_name
        self.start_time = None
        self.end_time = None
        self.peak_memory = 0
        self.rows_processed = 0
        self.output_bytes = 0
        self.process = psutil.Process(os.getpid())
        self.stage_rows = {}
        
    def start(self):
        """Start timing and memory tracking."""
        self.start_time = time.time()
        self.peak_memory = self.process.memory_info().rss / (1024 * 1024)  # MB
        
    def update_memory(self):
        """Update peak memory if current usage is higher."""
        current_memory = self.process.memory_info().rss / (1024 * 1024)  # MB
        if current_memory > self.peak_memory:
            self.peak_memory = current_memory
            
    def stop(self):
        """Stop timing and finalize metrics."""
        self.end_time = time.time()
        self.update_memory()
        
    def elapsed_time(self) -> float:
        """Get elapsed time in seconds."""
        if self.start_time and self.end_time:
            return self.end_time - self.start_time
        return 0.0
        
    def throughput(self) -> float:
        """Get throughput in rows per second."""
        elapsed = self.elapsed_time()
        if elapsed > 0:
            return self.rows_processed / elapsed
        return 0.0
        
    def set_stage_rows(self, stage_name: str, count: int):
        """Record the number of rows after a stage."""
        self.stage_rows[stage_name] = count
        
    def to_dict(self) -> Dict[str, Any]:
        """Convert metrics to dictionary."""
        return {
            'runner': self.runner_name,
            'rows': self.rows_processed,
            'secs': round(self.elapsed_time(), 2),
            'rows_per_sec': round(self.throughput(), 2),
            'peak_mb': round(self.peak_memory, 2),
            'bytes_out': self.output_bytes,
            'normalized_rows': self.stage_rows.get('normalized', 0),
            'tokenized_rows': self.stage_rows.get('tokenized', 0),
            'formatted_rows': self.stage_rows.get('formatted', 0),
        }
        
    def print_summary(self):
        """Print metrics summary."""
        print(f"\n{'='*60}")
        print(f"Pipeline: {self.runner_name}")
        print(f"{'='*60}")
        print(f"Rows processed:    {self.rows_processed:,}")
        print(f"Elapsed time:      {self.elapsed_time():.2f} seconds")
        print(f"Throughput:        {self.throughput():.2f} rows/sec")
        print(f"Peak memory:       {self.peak_memory:.2f} MB")
        print(f"Output size:       {self.output_bytes:,} bytes")
        print(f"{'='*60}\n")


def save_metrics_to_csv(metrics: PipelineMetrics, csv_path: str):
    """Append metrics to CSV file."""
    import csv
    
    file_exists = os.path.exists(csv_path)
    
    with open(csv_path, 'a', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=[
            'runner', 'rows', 'secs', 'rows_per_sec', 'peak_mb', 
            'bytes_out', 'normalized_rows', 'tokenized_rows', 'formatted_rows'
        ])
        
        if not file_exists:
            writer.writeheader()
            
        writer.writerow(metrics.to_dict())
        
    print(f"✓ Metrics saved to {csv_path}")

