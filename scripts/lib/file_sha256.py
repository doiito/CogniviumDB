"""Bounded-memory SHA-256 hashing of binary streams on Python 3.10 and later."""

import hashlib


def sha256_stream(stream):
    """Hash bytes from the stream's current position through EOF."""
    digest = hashlib.sha256()
    for chunk in iter(lambda: stream.read(256 * 1024), b""):
        digest.update(chunk)
    return digest
