"""session-manager HTTP API (FastAPI).

Ingress and auth are FAKED: the caller's tenant and user arrive in the X-Tenant and X-User
headers, and are trusted. A real ingress would set them after authenticating.
"""
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from agent_scheduler_temporal.agent_store import UnknownAgent
from agent_scheduler_temporal.engine import (
    IDENTIFIER_PATTERN, EngineUnavailable, NotOpenStep, SessionEnded, SessionStatus, StartOutcomeUnknown,
)
from agent_scheduler_temporal.session_manager import NotResponder, QuotaExceeded, SessionManager, UnknownSession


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


def create_app(manager: SessionManager) -> FastAPI:
    app = FastAPI(title="agent session manager")

    @app.post("/sessions", status_code=201)
    async def start_session(
        body: StartRequest,
        x_tenant: str = TENANT,
        x_user: str = USER,
    ):
        try:
            session_id = await manager.start(x_tenant, x_user, body.agent_id, body.version, body.message)
        except QuotaExceeded as e:
            raise HTTPException(status_code=429, detail=str(e))
        except UnknownAgent:
            raise HTTPException(status_code=404, detail="unknown agent or version")
        except StartOutcomeUnknown as e:
            # The session may exist. Say so and give its id: GET /sessions/{id} answers 404 if it never
            # started. Nothing is cleaned up on our side, because nothing is kept on our side.
            return JSONResponse(status_code=202, content={
                "session_id": e.session_id, "status": "unknown",
                "detail": "could not tell whether the session started; GET /sessions/{id} to check (404: it did not)",
            })
        return {"session_id": session_id}

    # Error mapping: unknown/other tenant -> 404, wrong user -> 403, ended -> 410, wrong step -> 409,
    # session did not answer in time -> 503.
    async def call(coro):
        try:
            await coro
        except UnknownSession:
            raise HTTPException(status_code=404, detail="no such session")
        except NotResponder:
            raise HTTPException(status_code=403, detail="not the user who started this session")
        except SessionEnded:
            raise HTTPException(status_code=410, detail="session has ended")
        except NotOpenStep as e:
            raise HTTPException(status_code=409, detail=str(e))
        except EngineUnavailable as e:
            raise HTTPException(status_code=503, detail=str(e))
        return {"accepted": True}

    @app.get("/sessions/{session_id}")
    async def get_session(session_id: str, x_tenant: str = TENANT, x_user: str = USER):
        try:
            status, counters = await manager.status(x_tenant, session_id)
        except UnknownSession:
            raise HTTPException(status_code=404, detail="no such session")
        if status == SessionStatus.NOT_FOUND:  # it vanished between the ownership check and now
            raise HTTPException(status_code=404, detail="no such session")
        return {"session_id": session_id, "status": status.value, "counters": counters}

    @app.post("/sessions/{session_id}/replies", status_code=202)
    async def post_reply(session_id: str, body: ReplyRequest, x_tenant: str = TENANT, x_user: str = USER):
        return await call(manager.reply(x_tenant, x_user, session_id, body.step, body.text))

    @app.post("/sessions/{session_id}/rejections", status_code=202)
    async def post_rejection(session_id: str, body: RejectRequest, x_tenant: str = TENANT, x_user: str = USER):
        return await call(manager.reject(x_tenant, x_user, session_id, body.step, body.reason))

    @app.post("/sessions/{session_id}/messages", status_code=202)
    async def post_message(session_id: str, body: MessageRequest, x_tenant: str = TENANT, x_user: str = USER):
        return await call(manager.message(x_tenant, x_user, session_id, body.message_id, body.text))

    @app.post("/sessions/{session_id}/stop", status_code=202)
    async def post_stop(session_id: str, x_tenant: str = TENANT, x_user: str = USER):
        return await call(manager.stop(x_tenant, x_user, session_id))

    return app
