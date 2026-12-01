"""What the HTTP API accepts: request bodies and the shape of the tenant and user headers.

Ingress and auth are FAKED: the caller's tenant and user arrive in the X-Tenant and X-User headers and are
trusted. A real ingress would set them after authenticating.
"""
from fastapi import Header
from pydantic import BaseModel

from session_manager.service.engine import IDENTIFIER_PATTERN

# Tenant and user ids are used in queries and ids, so a malformed one is refused (422) before anything runs.
TENANT = Header(pattern=IDENTIFIER_PATTERN)
USER = Header(pattern=IDENTIFIER_PATTERN)


class StartRequest(BaseModel):
    agent_id: str
    version: int = 1
    message: str


class ReplyRequest(BaseModel):
    step: int
    text: str


class RejectRequest(BaseModel):
    step: int
    reason: str = ""


class MessageRequest(BaseModel):
    message_id: str  # the client picks it; a repeated id is dropped by the workflow
    text: str
