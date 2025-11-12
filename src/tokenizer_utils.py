"""
Utility helpers for loading text tokenizers with graceful fallbacks.
"""
from __future__ import annotations

import hashlib
import threading
from typing import Any

_tokenizer_lock = threading.Lock()
_cached_tokenizer: Any = None


class SimpleTokenizer:
    """
    Lightweight fallback tokenizer that mimics the interface of GPT2TokenizerFast.
    - Tokenization: whitespace split after normalization stage.
    - Token IDs: stable hash mapped into GPT-2 vocab range (0-50256).
    """

    VOCAB_SIZE = 50257

    def tokenize(self, text: str) -> list[str]:
        return text.split()

    def convert_tokens_to_ids(self, tokens: list[str]) -> list[int]:
        return [self._token_to_id(token) for token in tokens]

    @classmethod
    def _token_to_id(cls, token: str) -> int:
        digest = hashlib.sha256(token.encode("utf-8")).digest()
        value = int.from_bytes(digest[:4], "big")  # use first 32 bits for stability
        return value % cls.VOCAB_SIZE


def _load_transformers_tokenizer():
    try:
        from transformers import GPT2TokenizerFast

        try:
            return GPT2TokenizerFast.from_pretrained("gpt2", local_files_only=True)
        except Exception:
            # Either model not cached or huggingface hub unavailable.
            return None
    except Exception:
        return None


def load_tokenizer():
    """
    Attempt to load GPT-2 tokenizer. If that fails (e.g., offline environment),
    fall back to SimpleTokenizer.
    """
    global _cached_tokenizer

    with _tokenizer_lock:
        if _cached_tokenizer is not None:
            return _cached_tokenizer

        tokenizer = _load_transformers_tokenizer()
        if tokenizer is None:
            print(
                "⚠ transformers GPT-2 tokenizer unavailable; using SimpleTokenizer fallback.\n"
                "   Tip: pre-download with "
                "\"python -c 'from transformers import GPT2TokenizerFast; "
                "GPT2TokenizerFast.from_pretrained(\"gpt2\")'\"."
            )
            tokenizer = SimpleTokenizer()

        _cached_tokenizer = tokenizer
        return _cached_tokenizer


def load_tokenizer_for_worker():
    """
    Load fresh tokenizer instance for worker processes/actors.
    SimpleTokenizer is stateless so the same instance is safe to reuse.
    """
    tokenizer = _load_transformers_tokenizer()
    if tokenizer is None:
        print(
            "⚠ transformers GPT-2 tokenizer unavailable inside worker; "
            "falling back to SimpleTokenizer."
        )
        tokenizer = SimpleTokenizer()
    return tokenizer




