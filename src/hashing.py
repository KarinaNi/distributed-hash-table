# hashing.py
from hashlib import sha1

def _sha1_int(data: bytes) -> int:
    return int.from_bytes(sha1(data).digest(), "big")

def get_node_id(ip: str, port: int, m: int) -> int:
    """Return an m-bit ID in [0, 2^m)."""
    full = _sha1_int(f"{ip}:{port}".encode("utf-8"))
    return full & ((1 << m) - 1)       

def get_key_id(key: str | bytes, m: int) -> int:
    if isinstance(key, str):
        key = key.encode("utf-8")
    full = _sha1_int(key)
    return full & ((1 << m) - 1)
