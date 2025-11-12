"""
Generate visualizations from benchmark metrics.
"""
import pandas as pd
import matplotlib.pyplot as plt
import argparse
import os


def plot_throughput(df: pd.DataFrame, output_dir: str):
    """Plot throughput comparison."""
    plt.figure(figsize=(10, 6))
    
    runners = df['runner'].tolist()
    throughput = df['rows_per_sec'].tolist()
    
    colors = ['#3498db', '#e74c3c', '#2ecc71']
    bars = plt.bar(runners, throughput, color=colors[:len(runners)])
    
    plt.title('Throughput Comparison', fontsize=16, fontweight='bold')
    plt.xlabel('Pipeline', fontsize=12)
    plt.ylabel('Throughput (rows/sec)', fontsize=12)
    plt.grid(axis='y', alpha=0.3)
    
    # Add value labels on bars
    for bar in bars:
        height = bar.get_height()
        plt.text(
            bar.get_x() + bar.get_width() / 2.0,
            height,
            f'{height:,.0f}',
            ha='center',
            va='bottom',
            fontsize=10
        )
    
    plt.tight_layout()
    output_path = os.path.join(output_dir, 'throughput.png')
    plt.savefig(output_path, dpi=300, bbox_inches='tight')
    print(f"✓ Saved {output_path}")
    plt.close()


def plot_memory(df: pd.DataFrame, output_dir: str):
    """Plot memory usage comparison."""
    plt.figure(figsize=(10, 6))
    
    runners = df['runner'].tolist()
    memory = df['peak_mb'].tolist()
    
    colors = ['#3498db', '#e74c3c', '#2ecc71']
    bars = plt.bar(runners, memory, color=colors[:len(runners)])
    
    plt.title('Peak Memory Usage', fontsize=16, fontweight='bold')
    plt.xlabel('Pipeline', fontsize=12)
    plt.ylabel('Memory (MB)', fontsize=12)
    plt.grid(axis='y', alpha=0.3)
    
    # Add value labels on bars
    for bar in bars:
        height = bar.get_height()
        plt.text(
            bar.get_x() + bar.get_width() / 2.0,
            height,
            f'{height:,.0f} MB',
            ha='center',
            va='bottom',
            fontsize=10
        )
    
    plt.tight_layout()
    output_path = os.path.join(output_dir, 'memory.png')
    plt.savefig(output_path, dpi=300, bbox_inches='tight')
    print(f"✓ Saved {output_path}")
    plt.close()


def plot_execution_time(df: pd.DataFrame, output_dir: str):
    """Plot execution time comparison."""
    plt.figure(figsize=(10, 6))
    
    runners = df['runner'].tolist()
    times = df['secs'].tolist()
    
    colors = ['#3498db', '#e74c3c', '#2ecc71']
    bars = plt.bar(runners, times, color=colors[:len(runners)])
    
    plt.title('Execution Time', fontsize=16, fontweight='bold')
    plt.xlabel('Pipeline', fontsize=12)
    plt.ylabel('Time (seconds)', fontsize=12)
    plt.grid(axis='y', alpha=0.3)
    
    # Add value labels on bars
    for bar in bars:
        height = bar.get_height()
        plt.text(
            bar.get_x() + bar.get_width() / 2.0,
            height,
            f'{height:,.1f}s',
            ha='center',
            va='bottom',
            fontsize=10
        )
    
    plt.tight_layout()
    output_path = os.path.join(output_dir, 'execution_time.png')
    plt.savefig(output_path, dpi=300, bbox_inches='tight')
    print(f"✓ Saved {output_path}")
    plt.close()


def plot_combined_metrics(df: pd.DataFrame, output_dir: str):
    """Plot combined metrics in subplots."""
    fig, axes = plt.subplots(2, 2, figsize=(14, 10))
    
    runners = df['runner'].tolist()
    colors = ['#3498db', '#e74c3c', '#2ecc71']
    
    # Throughput
    axes[0, 0].bar(runners, df['rows_per_sec'], color=colors[:len(runners)])
    axes[0, 0].set_title('Throughput (rows/sec)', fontweight='bold')
    axes[0, 0].set_ylabel('Rows/sec')
    axes[0, 0].grid(axis='y', alpha=0.3)
    
    # Memory
    axes[0, 1].bar(runners, df['peak_mb'], color=colors[:len(runners)])
    axes[0, 1].set_title('Peak Memory (MB)', fontweight='bold')
    axes[0, 1].set_ylabel('Memory (MB)')
    axes[0, 1].grid(axis='y', alpha=0.3)
    
    # Execution Time
    axes[1, 0].bar(runners, df['secs'], color=colors[:len(runners)])
    axes[1, 0].set_title('Execution Time (seconds)', fontweight='bold')
    axes[1, 0].set_ylabel('Time (s)')
    axes[1, 0].grid(axis='y', alpha=0.3)
    
    # Speedup (relative to single)
    if 'single' in runners:
        single_time = df[df['runner'] == 'single']['secs'].values[0]
        speedup = [single_time / t for t in df['secs']]
        axes[1, 1].bar(runners, speedup, color=colors[:len(runners)])
        axes[1, 1].axhline(y=1.0, color='gray', linestyle='--', alpha=0.5)
        axes[1, 1].set_title('Speedup vs Single-Process', fontweight='bold')
        axes[1, 1].set_ylabel('Speedup (x)')
        axes[1, 1].grid(axis='y', alpha=0.3)
    else:
        axes[1, 1].text(0.5, 0.5, 'No single-process baseline',
                       ha='center', va='center', transform=axes[1, 1].transAxes)
    
    plt.suptitle('LLM Pipeline Benchmark Results', fontsize=16, fontweight='bold', y=1.00)
    plt.tight_layout()
    
    output_path = os.path.join(output_dir, 'combined_metrics.png')
    plt.savefig(output_path, dpi=300, bbox_inches='tight')
    print(f"✓ Saved {output_path}")
    plt.close()


def plot_efficiency_scatter(df: pd.DataFrame, output_dir: str):
    """Plot efficiency scatter (throughput vs memory)."""
    plt.figure(figsize=(10, 8))
    
    runners = df['runner'].tolist()
    throughput = df['rows_per_sec'].tolist()
    memory = df['peak_mb'].tolist()
    
    colors = ['#3498db', '#e74c3c', '#2ecc71']
    
    for i, runner in enumerate(runners):
        plt.scatter(memory[i], throughput[i], 
                   s=500, alpha=0.6, 
                   color=colors[i % len(colors)],
                   label=runner, edgecolors='black', linewidth=2)
        
        # Add label
        plt.annotate(runner, 
                    (memory[i], throughput[i]),
                    xytext=(10, 10), textcoords='offset points',
                    fontsize=12, fontweight='bold')
    
    plt.title('Efficiency Analysis: Throughput vs Memory', 
             fontsize=16, fontweight='bold')
    plt.xlabel('Peak Memory (MB)', fontsize=12)
    plt.ylabel('Throughput (rows/sec)', fontsize=12)
    plt.grid(True, alpha=0.3)
    plt.legend(fontsize=10)
    
    plt.tight_layout()
    output_path = os.path.join(output_dir, 'efficiency_scatter.png')
    plt.savefig(output_path, dpi=300, bbox_inches='tight')
    print(f"✓ Saved {output_path}")
    plt.close()


def main():
    parser = argparse.ArgumentParser(description="Generate benchmark visualization plots")
    parser.add_argument('--metrics', type=str, default='../results/small_final/metrics.csv',
                        help='Path to metrics CSV file')
    parser.add_argument('--output_dir', type=str, default='../results/small_final/plots',
                        help='Output directory for plots')
    
    args = parser.parse_args()
    
    # Load metrics
    print(f"Loading metrics from {args.metrics}...")
    df = pd.read_csv(args.metrics)
    
    print(f"\nLoaded {len(df)} benchmark results:")
    print(df[['runner', 'rows', 'secs', 'rows_per_sec', 'peak_mb']])
    
    # Generate plots
    print("\nGenerating visualizations...")
    os.makedirs(args.output_dir, exist_ok=True)
    
    plot_throughput(df, args.output_dir)
    plot_memory(df, args.output_dir)
    plot_execution_time(df, args.output_dir)
    plot_combined_metrics(df, args.output_dir)
    plot_efficiency_scatter(df, args.output_dir)
    
    print("\n✓ All visualizations generated successfully!")


if __name__ == '__main__':
    main()

