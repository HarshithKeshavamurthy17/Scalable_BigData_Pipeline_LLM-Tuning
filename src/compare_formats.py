"""
Compare different output formats and their characteristics.
"""
import json
import argparse
import os
import gzip


def analyze_jsonl(file_path: str):
    """Analyze JSONL file characteristics."""
    print(f"\n{'='*60}")
    print(f"Analyzing: {file_path}")
    print(f"{'='*60}")
    
    if not os.path.exists(file_path):
        print(f"✗ File not found: {file_path}")
        return
    
    file_size = os.path.getsize(file_path)
    print(f"File size: {file_size:,} bytes ({file_size / (1024*1024):.2f} MB)")
    
    # Read and analyze contents
    num_lines = 0
    total_tokens = 0
    total_chars = 0
    sample_items = []
    
    with open(file_path, 'r') as f:
        for i, line in enumerate(f):
            num_lines += 1
            data = json.loads(line)
            
            if 'num_tokens' in data:
                total_tokens += data['num_tokens']
            if 'num_chars' in data:
                total_chars += data['num_chars']
            
            # Collect samples
            if i < 3:
                sample_items.append(data)
    
    print(f"Number of records: {num_lines:,}")
    if total_tokens > 0:
        print(f"Total tokens: {total_tokens:,}")
        print(f"Average tokens per record: {total_tokens / num_lines:.1f}")
    if total_chars > 0:
        print(f"Total characters: {total_chars:,}")
        print(f"Average characters per record: {total_chars / num_lines:.1f}")
    
    print(f"Average bytes per record: {file_size / num_lines:.1f}")
    
    # Show samples
    print(f"\nSample records (first 3):")
    for i, item in enumerate(sample_items):
        print(f"\n--- Record {i+1} ---")
        # Show abbreviated version
        if 'text' in item:
            text = item['text'][:100] + '...' if len(item['text']) > 100 else item['text']
            print(f"Text: {text}")
        if 'num_tokens' in item:
            print(f"Tokens: {item['num_tokens']}")
        if 'num_chars' in item:
            print(f"Characters: {item['num_chars']}")


def compare_compression(file_path: str):
    """Compare original vs gzip compressed size."""
    if not os.path.exists(file_path):
        return
    
    original_size = os.path.getsize(file_path)
    
    # Create compressed version
    compressed_path = file_path + '.gz'
    with open(file_path, 'rb') as f_in:
        with gzip.open(compressed_path, 'wb') as f_out:
            f_out.writelines(f_in)
    
    compressed_size = os.path.getsize(compressed_path)
    ratio = (1 - compressed_size / original_size) * 100
    
    print(f"\nCompression Analysis:")
    print(f"Original size:    {original_size:,} bytes ({original_size / (1024*1024):.2f} MB)")
    print(f"Compressed size:  {compressed_size:,} bytes ({compressed_size / (1024*1024):.2f} MB)")
    print(f"Compression ratio: {ratio:.1f}% reduction")
    
    # Clean up
    os.remove(compressed_path)


def main():
    parser = argparse.ArgumentParser(description="Compare output formats and characteristics")
    parser.add_argument('--input', type=str, default='../results/small_final/output/output_single.jsonl',
                        help='Input JSONL file to analyze')
    parser.add_argument('--compare', type=str, nargs='+',
                        help='Additional files to compare')
    
    args = parser.parse_args()
    
    # Analyze main file
    analyze_jsonl(args.input)
    compare_compression(args.input)
    
    # Compare with other files if provided
    if args.compare:
        for file_path in args.compare:
            analyze_jsonl(file_path)
            compare_compression(file_path)
    
    print(f"\n{'='*60}")
    print("Analysis complete!")
    print(f"{'='*60}\n")


if __name__ == '__main__':
    main()

