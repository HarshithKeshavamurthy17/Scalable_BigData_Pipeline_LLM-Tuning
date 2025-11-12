"""
Generate synthetic text dataset for benchmarking LLM preprocessing pipelines.
"""
import json
import argparse
import random
from tqdm import tqdm


def generate_text_samples(num_rows: int, source: str = "synthetic") -> list:
    """
    Generate synthetic text samples for benchmarking.
    
    Args:
        num_rows: Number of text samples to generate
        source: Source type (synthetic, wikitext, openwebtext)
        
    Returns:
        List of text samples
    """
    samples = []
    
    # Sample sentences for variety
    sentence_templates = [
        "The quick brown fox jumps over the lazy dog.",
        "Machine learning models require large amounts of training data.",
        "Natural language processing has advanced significantly in recent years.",
        "Deep learning architectures like transformers have revolutionized AI.",
        "Large language models can generate human-like text.",
        "Data preprocessing is a critical step in machine learning pipelines.",
        "Distributed computing enables processing of massive datasets.",
        "Python is widely used for data science and machine learning.",
        "Tokenization breaks text into smaller units for processing.",
        "Neural networks learn patterns from training data.",
    ]
    
    paragraphs = [
        "In the field of artificial intelligence, machine learning has emerged as a dominant paradigm. "
        "Researchers are constantly developing new algorithms and techniques to improve model performance. "
        "The availability of large datasets and powerful computing resources has accelerated progress.",
        
        "Natural language processing enables computers to understand and generate human language. "
        "Applications range from chatbots to machine translation. "
        "Recent advances in transformer architectures have led to impressive results.",
        
        "Data preprocessing involves cleaning, normalizing, and transforming raw data. "
        "This step is crucial for training effective machine learning models. "
        "Common techniques include tokenization, stemming, and removing stop words.",
        
        "Distributed computing frameworks like Ray and Spark enable parallel processing. "
        "They allow data scientists to scale their pipelines to handle massive datasets. "
        "This is particularly important for training large language models.",
        
        "Deep learning models have millions or billions of parameters. "
        "Training them requires substantial computational resources and time. "
        "Optimization techniques like gradient descent are used to update model weights.",
    ]
    
    print(f"Generating {num_rows:,} text samples...")
    
    for i in tqdm(range(num_rows)):
        # Vary the length and complexity
        if i % 5 == 0:
            # Longer text with multiple sentences
            num_sentences = random.randint(5, 15)
            text = " ".join(random.choices(sentence_templates, k=num_sentences))
        elif i % 3 == 0:
            # Use a paragraph
            text = random.choice(paragraphs)
        else:
            # Single sentence
            text = random.choice(sentence_templates)
        
        samples.append({
            "id": i,
            "text": text,
            "source": source,
        })
    
    return samples


def save_to_jsonl(samples: list, output_path: str):
    """Save samples to JSONL format."""
    print(f"Writing to {output_path}...")
    
    with open(output_path, 'w') as f:
        for sample in samples:
            f.write(json.dumps(sample) + '\n')
    
    print(f"✓ Generated {len(samples):,} samples")
    print(f"✓ Output: {output_path}")


def main():
    parser = argparse.ArgumentParser(description="Generate dataset for LLM pipeline benchmarking")
    parser.add_argument('--output', type=str, default='../data/sample_text.jsonl',
                        help='Output JSONL file path')
    parser.add_argument('--rows', type=int, default=50000,
                        help='Number of rows to generate')
    parser.add_argument('--source', type=str, default='synthetic',
                        choices=['synthetic', 'wikitext', 'openwebtext'],
                        help='Source dataset type')
    
    args = parser.parse_args()
    
    # Generate samples
    samples = generate_text_samples(args.rows, args.source)
    
    # Save to file
    save_to_jsonl(samples, args.output)


if __name__ == '__main__':
    main()

