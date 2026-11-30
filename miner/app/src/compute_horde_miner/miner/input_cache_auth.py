import secrets

from compute_horde.executor_class import MAX_EXECUTOR_TIMEOUT
from django.core.signing import BadSignature, TimestampSigner
from django.http import HttpRequest

TOKEN_SALT = "compute-horde.miner.input-cache"


def issue_cache_token() -> str:
    return TimestampSigner(salt=TOKEN_SALT).sign(secrets.token_urlsafe(24))


def authenticated(request: HttpRequest) -> bool:
    scheme, _, token = request.headers.get("Authorization", "").partition(" ")
    if scheme.lower() != "bearer" or not token:
        return False
    try:
        TimestampSigner(salt=TOKEN_SALT).unsign(token, max_age=int(MAX_EXECUTOR_TIMEOUT))
    except BadSignature:
        return False
    return True
