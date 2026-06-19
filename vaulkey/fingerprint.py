from __future__ import annotations

import hashlib


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def compute_fingerprint(key: str, method: str, path: str, body: bytes) -> tuple[str, str]:
    body_hash = sha256_hex(body)
    material = f"{key}:{method.upper()}:{path}:{body_hash}".encode("utf-8")
    return sha256_hex(material), body_hash
