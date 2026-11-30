import hashlib


def key_digest(key: str) -> str:
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def expires_at(completed: float, ttl: int) -> float:
    return completed + min(ttl, 10**20)


def is_fresh(completed: float, expires: float, requested_ttl: int, now: float) -> bool:
    return now < expires and 0 <= now - completed < requested_ttl
