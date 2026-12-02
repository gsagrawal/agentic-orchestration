"""Encryption of entry bodies in the application, so the database and the object store only see ciphertext.

TODO(common-lib): this module (and shared/ids.py, shared/scrub.py from the audit trail) is not specific to the session log. Once a
second service needs it, move it into a common library; until then it stays here, in the one service that uses it.

The MVP uses one shared key; the target is a key per tenant. Every ciphertext records the `key_id` it was made
with, and the tenant id is bound into it (as associated data), so moving to per-tenant keys changes only the
KeyProvider, and a row copied under another tenant, session or position will not decrypt.
"""
import os
from typing import Protocol

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

NONCE_BYTES = 12


def _aad(tenant: str, context: str) -> bytes:
    return f"{tenant}\x00{context}".encode()


class KeyProvider(Protocol):
    def current(self, tenant: str) -> tuple[str, bytes]:
        """(key_id, 32-byte key) to encrypt new data for this tenant."""

    def get(self, tenant: str, key_id: str) -> bytes:
        """The key an earlier entry was encrypted with."""


class SharedKeyProvider:
    """One key for every tenant (the MVP). Per-tenant keys replace this class, not its callers."""

    KEY_ID = "shared-1"

    def __init__(self, key: bytes):
        if len(key) != 32:
            raise ValueError("the key must be 32 bytes")
        self._key = key

    def current(self, tenant: str) -> tuple[str, bytes]:
        """(key_id, 32-byte key) to encrypt new data for this tenant."""

    def get(self, tenant: str, key_id: str) -> bytes:
        """The key an earlier entry was encrypted with."""


class SharedKeyProvider:
    """One key for every tenant (the MVP). Per-tenant keys replace this class, not its callers."""

    KEY_ID = "shared-1"

    def __init__(self, key: bytes):
        if len(key) != 32:
            raise ValueError("the key must be 32 bytes")
        self._key = key

    @classmethod
    def from_env(cls, var: str = "SESSION_LOG_KEY") -> "SharedKeyProvider":
        """The key is base64 in an environment variable (never in the config file)."""
        raw = os.environ.get(var)
        if not raw:
            raise RuntimeError(f"{var} is not set (base64 of 32 random bytes)")
        return cls(base64.b64decode(raw))

    def current(self, tenant: str) -> tuple[str, bytes]:
        return self.KEY_ID, self._key

    def get(self, tenant: str, key_id: str) -> bytes:
        if key_id != self.KEY_ID:
            raise KeyError(f"unknown key id {key_id!r}")
        return self._key


class Cipher:
    def __init__(self, keys: KeyProvider):
        self._keys = keys

    def encrypt(self, tenant: str, plaintext: bytes, context: str = "") -> tuple[str, bytes]:
        """`context` (for example "session/seq") is bound into the ciphertext too, so a row moved to another
        place in the same tenant does not decrypt either."""
        key_id, key = self._keys.current(tenant)
        nonce = os.urandom(NONCE_BYTES)
        return key_id, nonce + AESGCM(key).encrypt(nonce, plaintext, _aad(tenant, context))

    def decrypt(self, tenant: str, key_id: str, blob: bytes, context: str = "") -> bytes:
        key = self._keys.get(tenant, key_id)
        try:
            return AESGCM(key).decrypt(blob[:NONCE_BYTES], blob[NONCE_BYTES:], _aad(tenant, context))
        except InvalidTag:
            raise ValueError("the entry cannot be decrypted for this tenant") from None
