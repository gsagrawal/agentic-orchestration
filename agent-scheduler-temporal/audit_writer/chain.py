"""The per-tenant hash chain: each stored event's hash covers the previous event's hash, so editing or removing a stored
row (without rewriting everything after it) is detectable. Only the writer extends a chain."""
import hashlib

GENESIS = bytes(32)  # the "previous hash" of a tenant's first event


def link(prev_hash: bytes, body: str) -> bytes:
    """The hash of one event: SHA-256 over the previous hash and the event's canonical JSON text."""
    return hashlib.sha256(prev_hash + body.encode()).digest()
