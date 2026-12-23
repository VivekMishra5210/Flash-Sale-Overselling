"""Credential helpers."""

import hashlib
import hmac


def hash_api_key(api_key: str) -> str:
    """SHA-256 hex. A fast hash is fine here because API keys are long random strings, so there is
    nothing to guess; slow hashes (bcrypt, argon2) protect low-entropy human passwords."""
    return hashlib.sha256(api_key.encode()).hexdigest()


def tokens_match(provided: str, expected: str) -> bool:
    """Constant-time comparison: response time does not reveal how many characters matched."""
    return hmac.compare_digest(provided.encode(), expected.encode())


def hmac_sha256_hex(secret: str, message: bytes) -> str:
    return hmac.new(secret.encode(), message, hashlib.sha256).hexdigest()
