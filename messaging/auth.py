import json
import os
import re
from hashlib import sha256
from hmac import compare_digest
from typing import Annotated

from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from messaging.events import TENANT_PATTERN

bearer = HTTPBearer(auto_error=False)


def load_credentials():
    raw = os.environ.get("TENANT_TOKEN_HASHES")
    if raw is None:
        return None
    try:
        credentials = json.loads(raw)
    except ValueError:
        raise ValueError("TENANT_TOKEN_HASHES must contain a JSON object") from None
    if (
        not isinstance(credentials, dict)
        or not credentials
        or any(
            not re.fullmatch(r"[0-9a-f]{64}", digest)
            or not isinstance(tenant, str)
            or not re.fullmatch(TENANT_PATTERN, tenant)
            for digest, tenant in credentials.items()
        )
    ):
        raise ValueError("TENANT_TOKEN_HASHES must map lowercase SHA-256 digests to tenant names")
    return credentials


def tenant_identity(
    request: Request,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
) -> str | None:
    configured = request.app.state.credentials
    if configured is None:
        return None
    if credentials is not None:
        supplied = sha256(credentials.credentials.encode()).hexdigest()
        for digest, tenant in configured.items():
            if compare_digest(supplied, digest):
                return tenant
    raise HTTPException(401, "Valid bearer credentials required", headers={"WWW-Authenticate": "Bearer"})
