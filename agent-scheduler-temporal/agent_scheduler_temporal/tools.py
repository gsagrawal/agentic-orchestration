"""The FAKED tools and their metadata (ToolSpec, defined in agent.py).

Tool metadata is data, not code: adding a tool means adding a ToolSpec; the loop and the tool
service never branch on a tool's name. Component: tool service.
"""
import time

from agent_scheduler_temporal.agent import ToolSpec


class ToolFailure(Exception):
    """The tool refused or failed: bad arguments, or the tool itself broke. A definite answer about this
    call, not a problem with the infrastructure, so it is given to the model and never retried. Any other
    exception out of a tool is treated as infrastructure and retried (a bounded number of times)."""


class FakeTools:
    """FAKED tools. `delay_s` is slept *before* the effect so a test can land a
    kill mid-call; it is slept in the tool service, never in workflow code.

    Failures on purpose: args {"fail": "args"} or {"fail": "tool"} raise ToolFailure (a tool error);
    `infra_failures=n` makes the first n runs of every key raise ConnectionError (infrastructure)."""

    SPECS = {
        "lookup": ToolSpec("lookup", "api", idempotent=True, timeout_s=10, grant="read"),
        "set_value": ToolSpec("set_value", "api", idempotent=True, timeout_s=10, grant="write"),
        "send_email": ToolSpec("send_email", "api", idempotent=False, timeout_s=10, grant="email"),
        "run_code": ToolSpec("run_code", "code", idempotent=False, timeout_s=30, grant="code"),
    }

    def __init__(self, delay_s: float = 0.0, infra_failures: int = 0):
        self.delay_s = delay_s
        self.infra_failures = infra_failures
        self._infra_seen: dict[str, int] = {}

    def run(self, ledger, spec: ToolSpec, key: str, attempt: int, args: dict) -> dict:
        time.sleep(self.delay_s)
        if args.get("fail") == "args":
            raise ToolFailure(f"invalid arguments for {spec.name}: {args}")
        if args.get("fail") == "tool":
            raise ToolFailure(f"the tool failed: {spec.name} could not complete")
        if self._infra_seen.get(key, 0) < self.infra_failures:
            self._infra_seen[key] = self._infra_seen.get(key, 0) + 1
            raise ConnectionError("tool backend unreachable")
        if spec.idempotent:
            # Models a backend that dedupes on the idempotency key.
            ledger.record_once(key, attempt, spec.name)
        else:
            ledger.record(key, attempt, spec.name)
        return {"tool": spec.name, "ok": True, "args": args}
