"""The session manager's HTTP routes (FastAPI). This layer only turns HTTP into calls on the service
layer and the service's errors into HTTP status codes; it holds no rules of its own."""
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse

from session_manager.handler.schemas import (
    TENANT, USER, MessageRequest, RejectRequest, ReplyRequest, StartRequest,
)
from session_manager.service.engine import EngineUnavailable, NotOpenStep, SessionEnded, SessionStatus, StartOutcomeUnknown
from session_manager.service.manager import NotResponder, QuotaExceeded, SessionManager, UnknownAgent, UnknownSession



def create_app(manager: SessionManager) -> FastAPI:
    app = FastAPI(title="agent session manager", docs_url="/docs", redoc_url="/redoc", openapi_url="/openapi.json")  # API docs: /docs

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

    @app.get("/sessions")
    async def list_sessions(limit: int = Query(1000, ge=1, le=1000), x_tenant: str = TENANT, x_user: str = USER):
        """All of this tenant's sessions (up to `limit`, at most 1000), newest first. Id, who started it and status only; GET one for its counters."""
        sessions = await manager.list_sessions(x_tenant, limit)
        return {"sessions": [{"session_id": s.session_id, "started_by": s.started_by, "status": s.status.value} for s in sessions]}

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
