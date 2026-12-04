"""session-manager: admission, per-tenant quotas, and who may talk to which session.

The manager keeps no state of its own. Which sessions exist, who owns them and how many a tenant has
running are all asked of the engine (engine.py), which is where the sessions live. So a manager can
restart, or fail halfway through a start, without leaving anything behind to disagree with the
engine. It knows nothing about Temporal; see temporal_engine.py.
"""
import asyncio
import uuid
from dataclasses import dataclass

from session_manager.repo.agent_repo import AgentRepo, UnknownAgent  # UnknownAgent is re-exported for the handler
from session_manager.service.engine import SessionEngine, SessionEnded, SessionStatus, SessionSummary, check_identifier


__all__ = ["NotResponder", "QuotaExceeded", "Quotas", "SessionManager", "UnknownAgent", "UnknownSession"]


class QuotaExceeded(Exception):
    pass


class UnknownSession(Exception):
    """No such session for this tenant. Also used for another tenant's session: do not leak it."""


class NotResponder(Exception):
    """The caller is in the right tenant but is not the user who started the session."""


@dataclass
class Quotas:
    default_max_active: int = 5
    per_tenant: dict[str, int] | None = None

    def limit(self, tenant: str) -> int:
        return (self.per_tenant or {}).get(tenant, self.default_max_active)


class SessionManager:
    def __init__(self, engine: SessionEngine, quotas: Quotas, agents: AgentRepo | None = None):
        self._engine = engine
        self._quotas = quotas
        self._agents = agents or AgentRepo()
        # One lock per tenant, so within this process "count, then start" is one step: two requests
        # for the same tenant cannot both see room for the last slot. Across processes (or on an engine
        # whose count lags) a few extra sessions can still slip in; that is a limit of counting in the
        # engine instead of in a store with a transaction, and it is written down in the README.
        #TODO: with multiple processes, the lock should be in a store (Redis, etc.) so that it is cross-process. For now, the lock is only in-process, so if there are multiple processes, they can exceed the quota
        self._tenant_locks: dict[str, asyncio.Lock] = {}

    async def start(self, tenant: str, user: str, agent_id: str, version: int, message: str) -> str:
        check_identifier(tenant, "tenant")
        check_identifier(user, "user")
        agent = self._agents.get(agent_id, version)  # pinned: copied into the input
        session_id = f"{tenant}-{uuid.uuid4().hex}"  # the whole uuid: ids are never chosen by a client and must not repeat, even past Temporal's retention
        async with self._tenant_locks.setdefault(tenant, asyncio.Lock()):
            running = await self._engine.count_running(tenant)
            if running >= self._quotas.limit(tenant):
                raise QuotaExceeded(f"tenant {tenant} has {running} running sessions (limit {self._quotas.limit(tenant)})")
            await self._engine.start(session_id, tenant, user, agent, message)
        return session_id

    async def status(self, tenant: str, session_id: str) -> tuple[SessionStatus, dict | None]:
        """Status and call counters (None when the session cannot answer right now). Any user of the
        session's tenant may look at it (ASSUMPTION); another tenant's session does not exist as far as
        the caller can tell."""
        await self._owner_in_tenant(tenant, session_id)
        status = await self._engine.status(session_id)
        if status == SessionStatus.NOT_FOUND:
            return status, None
        return status, await self._engine.counters(session_id)

    async def list_sessions(self, tenant: str, limit: int) -> list[SessionSummary]:
        """The tenant's sessions, newest first. Any user of the tenant may list them (ASSUMPTION, the same
        as reading one). Another tenant's sessions are never in the list."""
        check_identifier(tenant, "tenant")
        return await self._engine.list_sessions(tenant, limit)

    # ---- interaction with a running session ----

    async def reply(self, tenant: str, user: str, session_id: str, step: int, text: str) -> None:
        await self._authorize(tenant, user, session_id)
        await self._engine.reply(session_id, step, text)  # the session's own validator checks the step

    async def reject(self, tenant: str, user: str, session_id: str, step: int, reason: str) -> None:
        """The human says no: the session ends as rejected. Same checks and same guarantees as reply."""
        await self._authorize(tenant, user, session_id)
        await self._engine.reject(session_id, step, reason)

    async def message(self, tenant: str, user: str, session_id: str, message_id: str, text: str) -> None:
        await self._authorize(tenant, user, session_id, must_be_running=True)
        await self._engine.message(session_id, message_id, text)

    async def stop(self, tenant: str, user: str, session_id: str) -> None:
        await self._authorize(tenant, user, session_id, must_be_running=True)
        await self._engine.stop(session_id)

    async def _owner_in_tenant(self, tenant: str, session_id: str) -> str:
        """The session's owner, if it belongs to this tenant; otherwise it does not exist."""
        owner = await self._engine.owner(session_id)
        if owner is None or owner[0] != tenant:
            raise UnknownSession(session_id)
        return owner[1]

    async def _authorize(self, tenant: str, user: str, session_id: str, must_be_running: bool = False) -> None:
        """Tenant check, then responder check, then (for fire-and-forget calls) 'is it still running'.
        Order matters: another tenant's session must look like it does not exist. reply and reject do
        not need the last check: the engine says SessionEnded itself."""
        if await self._owner_in_tenant(tenant, session_id) != user:
            raise NotResponder(session_id)
        if must_be_running and await self._engine.status(session_id) != SessionStatus.RUNNING:
            raise SessionEnded(session_id)
