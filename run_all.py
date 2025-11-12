"""
Master runner script to execute the complete benchmark pipeline.
Runs dataset generation, all three pipelines, and generates visualizations.
"""
import subprocess
import os
import argparse
import sys
import shutil


def run_command(cmd: list, description: str):
    """Run a command and handle errors."""
    print(f"\n{'='*60}")
    print(f"{description}")
    print(f"{'='*60}")
    print(f"Command: {' '.join(cmd)}\n")
    
    try:
        result = subprocess.run(cmd, check=True, cwd='src')
        return True
    except subprocess.CalledProcessError as e:
        print(f"\n✗ Error running {description}: {e}")
        return False
    except FileNotFoundError:
        print(f"\n✗ Command not found. Make sure you're in the project root directory.")
        return False


def main():
    parser = argparse.ArgumentParser(description="Run complete LLM pipeline benchmark")
    parser.add_argument('--rows', type=int, default=50000,
                        help='Number of rows to generate')
    parser.add_argument('--max_rows', type=int, default=None,
                        help='Maximum rows to process in each pipeline')
    parser.add_argument('--skip_generate', action='store_true',
                        help='Skip dataset generation')
    parser.add_argument('--skip_single', action='store_true',
                        help='Skip single-process pipeline')
    parser.add_argument('--skip_multi', action='store_true',
                        help='Skip multiprocessing pipeline')
    parser.add_argument('--skip_ray', action='store_true',
                        help='Skip Ray pipeline')
    parser.add_argument('--skip_plots', action='store_true',
                        help='Skip plot generation')
    parser.add_argument('--compare_formats', action='store_true',
                        help='Run format comparison')
    parser.add_argument('--workers', type=int, default=None,
                        help='Number of workers for multiprocessing')
    parser.add_argument('--actors', type=int, default=4,
                        help='Number of Ray actors')
    parser.add_argument('--chunk_size', type=int, default=1000,
                        help='Chunk size for multiprocessing pipeline')
    parser.add_argument('--batch_size', type=int, default=2000,
                        help='Batch size for Ray pipeline')
    parser.add_argument('--results_profile', type=str, default='small',
                        help='Results subdirectory name (e.g., small, large, custom)')
    parser.add_argument('--results_root', type=str, default='results',
                        help='Base directory for benchmark outputs')
    parser.add_argument('--dataset', type=str, default=None,
                        help='Existing dataset JSONL path (relative to project root)')
    parser.add_argument('--append_metrics', action='store_true',
                        help='Append to metrics file instead of resetting it')
    parser.add_argument('--keep_intermediate', action='store_true',
                        help='Keep existing intermediate outputs instead of resetting')
    
    args = parser.parse_args()
    
    print(f"""
╔═══════════════════════════════════════════════════════════╗
║  LLM Pipeline Benchmark - Master Runner                   ║
╚═══════════════════════════════════════════════════════════╝
    """)
    
    # Check if we're in the right directory
    if not os.path.exists('src'):
        print("✗ Error: 'src' directory not found. Please run from project root.")
        sys.exit(1)
    
    project_root = os.path.abspath(os.getcwd())
    src_dir = os.path.join(project_root, 'src')
    
    def rel_to_src(path: str) -> str:
        return os.path.relpath(path, src_dir)
    
    # Determine dataset path
    default_datasets = {
        'small': os.path.join(project_root, 'data', 'sample_text.jsonl'),
        'small_final': os.path.join(project_root, 'data', 'dataset_small_final_50k.jsonl'),
        'large': os.path.join(project_root, 'data', 'large_dataset.jsonl'),
        'large_final': os.path.join(project_root, 'data', 'dataset_large_final_1p1m.jsonl'),
    }
    
    if args.dataset:
        dataset_path = args.dataset if os.path.isabs(args.dataset) else os.path.join(project_root, args.dataset)
    else:
        dataset_path = default_datasets.get(
            args.results_profile,
            os.path.join(project_root, 'data', f'{args.results_profile}_dataset.jsonl')
        )
    
    if args.skip_generate and not os.path.exists(dataset_path):
        print(f"✗ Error: Dataset not found at {dataset_path}. Remove --skip_generate or provide --dataset.")
        sys.exit(1)
    
    # Prepare results directories
    results_root = os.path.join(project_root, args.results_root)
    profile_root = os.path.join(results_root, args.results_profile)
    output_dir = os.path.join(profile_root, 'output')
    intermediate_root = os.path.join(profile_root, 'intermediate')
    plots_dir = os.path.join(profile_root, 'plots')
    metrics_path = os.path.join(profile_root, 'metrics.csv')
    
    os.makedirs(output_dir, exist_ok=True)
    os.makedirs(intermediate_root, exist_ok=True)
    os.makedirs(plots_dir, exist_ok=True)
    
    # Clean intermediate directories if requested
    if not args.keep_intermediate:
        for runner in ['single', 'multi', 'ray']:
            runner_dir = os.path.join(intermediate_root, runner)
            if os.path.exists(runner_dir):
                shutil.rmtree(runner_dir)
            os.makedirs(runner_dir, exist_ok=True)
    else:
        for runner in ['single', 'multi', 'ray']:
            os.makedirs(os.path.join(intermediate_root, runner), exist_ok=True)
    
    # Reset metrics unless appending
    if not args.append_metrics and os.path.exists(metrics_path):
        os.remove(metrics_path)
    
    # Ensure dataset directory exists
    os.makedirs(os.path.dirname(dataset_path), exist_ok=True)
    
    # Track success
    all_success = True
    
    # Step 1: Generate dataset
    if not args.skip_generate:
        cmd = [
            'python', 'generate_dataset.py',
            '--output', rel_to_src(dataset_path),
            '--rows', str(args.rows)
        ]
        if not run_command(cmd, "Step 1: Generate Dataset"):
            all_success = False
    else:
        print("\n⊘ Skipping dataset generation")
    
    # Step 2: Run single-process pipeline
    if not args.skip_single:
        cmd = [
            'python', 'single_process.py',
            '--input', rel_to_src(dataset_path),
            '--output', rel_to_src(os.path.join(output_dir, 'output_single.jsonl')),
            '--intermediate', rel_to_src(os.path.join(intermediate_root, 'single')),
            '--metrics', rel_to_src(metrics_path)
        ]
        if args.max_rows:
            cmd.extend(['--max_rows', str(args.max_rows)])
        if not run_command(cmd, "Step 2: Single-Process Pipeline"):
            all_success = False
    else:
        print("\n⊘ Skipping single-process pipeline")
    
    # Step 3: Run multiprocessing pipeline
    if not args.skip_multi:
        cmd = [
            'python', 'multi_process.py',
            '--input', rel_to_src(dataset_path),
            '--output', rel_to_src(os.path.join(output_dir, 'output_multi.jsonl')),
            '--intermediate', rel_to_src(os.path.join(intermediate_root, 'multi')),
            '--metrics', rel_to_src(metrics_path)
        ]
        if args.max_rows:
            cmd.extend(['--max_rows', str(args.max_rows)])
        if args.workers:
            cmd.extend(['--workers', str(args.workers)])
        if args.chunk_size:
            cmd.extend(['--chunk_size', str(args.chunk_size)])
        if not run_command(cmd, "Step 3: Multiprocessing Pipeline"):
            all_success = False
    else:
        print("\n⊘ Skipping multiprocessing pipeline")
    
    # Step 4: Run Ray pipeline
    if not args.skip_ray:
        cmd = [
            'python', 'ray_runner.py',
            '--input', rel_to_src(dataset_path),
            '--output', rel_to_src(os.path.join(output_dir, 'output_ray.jsonl')),
            '--intermediate', rel_to_src(os.path.join(intermediate_root, 'ray')),
            '--metrics', rel_to_src(metrics_path),
            '--actors', str(args.actors),
            '--batch_size', str(args.batch_size)
        ]
        if args.max_rows:
            cmd.extend(['--max_rows', str(args.max_rows)])
        if not run_command(cmd, "Step 4: Ray Distributed Pipeline"):
            all_success = False
    else:
        print("\n⊘ Skipping Ray pipeline")
    
    # Step 5: Generate plots
    if not args.skip_plots:
        cmd = [
            'python', 'plot_results.py',
            '--metrics', rel_to_src(metrics_path),
            '--output_dir', rel_to_src(plots_dir)
        ]
        if not run_command(cmd, "Step 5: Generate Visualizations"):
            all_success = False
    else:
        print("\n⊘ Skipping plot generation")
    
    # Step 6: Compare formats (optional)
    if args.compare_formats:
        cmd = [
            'python', 'compare_formats.py',
            '--input', rel_to_src(os.path.join(output_dir, 'output_single.jsonl')),
            '--compare', 
            rel_to_src(os.path.join(output_dir, 'output_multi.jsonl')),
            rel_to_src(os.path.join(output_dir, 'output_ray.jsonl'))
        ]
        run_command(cmd, "Step 6: Compare Output Formats")
    
    # Final summary
    print(f"\n{'='*60}")
    print("BENCHMARK COMPLETE")
    print(f"{'='*60}")
    
    if all_success:
        print("✓ All steps completed successfully!")
        print("\nResults available in:")
        print(f"  - {rel_to_src(metrics_path)}")
        print(f"  - {rel_to_src(os.path.join(output_dir, 'output_*.jsonl'))}")
        print(f"  - {rel_to_src(os.path.join(plots_dir, '*.png'))}")
        print(f"  - {rel_to_src(intermediate_root)}")
    else:
        print("⚠ Some steps failed. Check the output above for details.")
    
    print(f"{'='*60}\n")


if __name__ == '__main__':
    main()

