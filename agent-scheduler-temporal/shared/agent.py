"""The agent definition and tool metadata: what the session manager knows about an agent.

Manager-facing and engine-neutral: nothing here mentions workflows, activities, signals or
Temporal. The session manager loads an AgentVersion, checks admission against it, and hands it
to the engine, which pins it for the session. How an engine runs the session (for example
continue-as-new thresholds) is the engine's own setting, not part of the agent.
"""
from dataclasses import dataclass


@dataclass(frozen=True)
class ToolSpec:
    name: str
    type: str  # "api" or "code"
    idempotent: bool  # True: the backend dedupes on the key, so re-running is safe
    timeout_s: float
    grant: str  # the permission an agent version must hold to call this tool


@dataclass
class AgentVersion:
    """Pinned for the whole session: the engine receives a copy at start, so later edits cannot reach it."""

    agent_id: str
    version: int
    tools: list[ToolSpec]  # the tools this version may use, with their metadata
    grants: list[str]  # a tool is allowed only if its spec.grant is in here
    # Limits set at admission (the architecture doc has the manager set the deadline and step cap).
    step_cap: int
    # The agent's model definition. FAKED: a script of steps (see scripted_model.py) and whether it
    # repeats forever (the "poison" agent). A real definition holds the model name and instructions.
    script: list[dict]
    loop: bool = False
    # The model's name, which picks its context window and budget (agent_executor/context/context.toml); a name the executor
    # does not know gets the default limits. FAKED here, like the rest of the model definition.
    model: str = "default"
    # Timers (defaults are ASSUMPTIONS, chosen so a multi-day human wait works; not tuned):
    # - wait_expiry_s: how long one wait for a human may last before the session expires.
    # - active_limit_s: the active-run limit. The session counts it from its start, waiting included
    #   (so it is a lifetime limit: a session with several waits can reach it), checks it at each
    #   step boundary, and caps every wait at the time left. A session that reaches it ends as
    #   timed out and still cleans up. An engine may add a longer hard backstop of its own.
    # A wait longer than the whole session could never expire (the limit would always come first),
    # so the pair is refused below.
    wait_expiry_s: float = 3 * 24 * 3600.0
    active_limit_s: float = 7 * 24 * 3600.0

    def __post_init__(self) -> None:
        if self.active_limit_s <= self.wait_expiry_s:
            raise ValueError(
                f"wait_expiry_s ({self.wait_expiry_s}) must be shorter than active_limit_s "
                f"({self.active_limit_s}): the limit counts waiting time, so a longer wait could never expire"
            )
