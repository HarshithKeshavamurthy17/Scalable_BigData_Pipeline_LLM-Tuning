"""
Quick test script to verify the pipeline works with a small dataset.
"""
import subprocess
import os


def run_quick_test():
    """Run a quick test with minimal data."""
    print("""
╔═══════════════════════════════════════════════════════════╗
║  Quick Test - LLM Pipeline Benchmark                      ║
╚═══════════════════════════════════════════════════════════╝
    """)
    
    if not os.path.exists('src'):
        print("✗ Error: 'src' directory not found. Please run from project root.")
        return
    
    # Generate small dataset
    print("\n[1/4] Generating test dataset (1000 rows)...")
    subprocess.run([
        'python', 'src/generate_dataset.py',
        '--output', 'data/test.jsonl',
        '--rows', '1000'
    ])
    
    # Run single-process
    print("\n[2/4] Testing single-process pipeline...")
    subprocess.run([
        'python', 'src/single_process.py',
        '--input', 'data/test.jsonl',
        '--output', 'results/test_single.jsonl',
        '--intermediate', 'results/intermediate/test_single',
        '--metrics', 'results/test_metrics.csv'
    ])
    
    # Run multiprocessing
    print("\n[3/4] Testing multiprocessing pipeline...")
    subprocess.run([
        'python', 'src/multi_process.py',
        '--input', 'data/test.jsonl',
        '--output', 'results/test_multi.jsonl',
        '--intermediate', 'results/intermediate/test_multi',
        '--metrics', 'results/test_metrics.csv',
        '--workers', '2'
    ])
    
    # Run Ray
    print("\n[4/4] Testing Ray pipeline...")
    subprocess.run([
        'python', 'src/ray_runner.py',
        '--input', 'data/test.jsonl',
        '--output', 'results/test_ray.jsonl',
        '--intermediate', 'results/intermediate/test_ray',
        '--metrics', 'results/test_metrics.csv',
        '--actors', '2'
    ])
    
    print("\n" + "="*60)
    print("✓ Quick test complete!")
    print("Check results/test_metrics.csv for results")
    print("="*60 + "\n")


if __name__ == '__main__':
    run_quick_test()

