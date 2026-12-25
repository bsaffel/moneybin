"""The one file digest every import path keys on."""

import hashlib
from pathlib import Path

_HASH_CHUNK_BYTES = 1024 * 1024


def file_sha256(path: Path) -> str:
    """SHA-256 over a file's bytes, read in chunks (statements can be large).

    The one file digest in the codebase — re-import detection and
    preview trust-binding both key on it, so they must agree character for
    character.
    """
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(_HASH_CHUNK_BYTES), b""):
            digest.update(chunk)
    return digest.hexdigest()


def source_sha256(path: Path, source_bytes: bytes | None) -> str:
    """Digest of the bytes an import actually parsed.

    Callers pass ``source_bytes`` whenever they already hold the buffer they
    parsed — an immutable preview snapshot, or a read the channel had to do
    anyway. Re-reading the path instead would tag the batch with whatever
    happens to be on disk at write time, which is precisely what a content
    identity exists to rule out. Chunked and whole-buffer hashing agree, so
    identical content yields one digest through either branch.
    """
    if source_bytes is not None:
        return hashlib.sha256(source_bytes).hexdigest()
    return file_sha256(path)
