"""Run the session-manager HTTP API.

    python -m session_manager.main --address localhost:7233

Ingress and auth are faked: the API trusts the X-Tenant and X-User headers (see handler/schemas.py).
"""
import argparse
import asyncio

import uvicorn
from temporalio.client import Client

from session_manager.client.temporal_client import TemporalClient, register_search_attributes
from session_manager.handler.routes import create_app
from session_manager.service.manager import Quotas, SessionManager
from shared.contract import TASK_QUEUE


async def serve(address: str, host: str, port: int, max_active: int, task_queue: str, continue_after_steps: int) -> None:
    client = await Client.connect(address)
    await register_search_attributes(client)  # TenantId and StartedBy; a no-op if they exist
    manager = SessionManager(TemporalClient(client, task_queue, continue_after_steps=continue_after_steps), Quotas(default_max_active=max_active))
    await uvicorn.Server(uvicorn.Config(create_app(manager), host=host, port=port)).serve()


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--address", default="localhost:7233")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8000)
    p.add_argument("--max-active", type=int, default=5, help="default per-tenant limit on running sessions")
    p.add_argument("--task-queue", default=TASK_QUEUE)
    p.add_argument("--continue-after-steps", type=int, default=0, help="executor setting; 0 = only when Temporal suggests it")
    a = p.parse_args()
    asyncio.run(serve(a.address, a.host, a.port, a.max_active, a.task_queue, a.continue_after_steps))
