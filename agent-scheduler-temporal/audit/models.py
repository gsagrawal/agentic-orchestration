"""One audit event. Plain data, no I/O. It carries metadata about a call (who, what, allowed or not), never a
response body and never a credential value. "Allowed" means the call was granted and recorded before it was made, not that
it ran: whether it ran is the outcome entry of the proxy or the sandbox ([log 2], [log 3])."""
import json
import re
from dataclasses import asdict, dataclass, field

from shared.ids import SAFE_ID, check_id
from shared.scrub import scrub, scrub_text

_EVENT_ID = re.compile(SAFE_ID.pattern.replace("{1,200}", "{1,400}"))
# The arguments come from the model and can be huge (a whole script). A real broker refuses a message over its size limit,
# and that would wedge the session, so what is stored is bounded: past this many bytes of JSON the event keeps a preview.
MAX_ARGS_BYTES = 16_000
PREVIEW_CHARS = 2_000
LOG_POINT_AUTHORIZE = "executor.authorize"  # [log 1] in DESIGN.pdf: the executor's grant check, before dispatch
DECISION_ALLOWED = "allowed"
DECISION_DENIED = "denied"


@dataclass(frozen=True)
class AuditEvent:
    event_id: str  # deterministic for a call (a retry publishes the same id), so the writer can drop duplicates
    ts: str  # ISO 8601, UTC
    tenant: str
    user: str  # the user who started the session
    agent_id: str
    agent_version: int
    session_id: str
    step: int
    log_point: str
    tool: str
    decision: str
    reason: str = ""  # why a call was denied
    args: dict = field(default_factory=dict)  # scrubbed; for a command tool this is the command

    def __post_init__(self):
        for name in ("tenant", "session_id"):
            check_id(name, getattr(self, name))
        if not _EVENT_ID.fullmatch(self.event_id):  # composed from the session id and more, so it may be longer than an id
            raise ValueError(f"audit event event_id {self.event_id!r} is empty or has characters that are not allowed")
        if self.decision not in (DECISION_ALLOWED, DECISION_DENIED):
            raise ValueError(f"unknown decision {self.decision!r}")

    @property
    def key(self) -> str:
        """The stream's ordering key: one session's events stay in order, and a tenant's stay together."""
        return f"{self.tenant}/{self.session_id}"

    def to_json(self) -> str:
        return json.dumps(asdict(self), separators=(",", ":"), sort_keys=True)

    @classmethod
    def from_json(cls, text: str) -> "AuditEvent":
        return cls(**json.loads(text))


def make_event(*, event_id, ts, tenant, user, agent_id, agent_version, session_id, step, log_point, tool, decision,
               reason="", args=None) -> AuditEvent:
    """Builds an event, scrubbing the arguments (credential names are fine, values never)."""
    # The tool name of a denied call comes from the model, so it is stored as text (cut to a sane length), not trusted.
    if not isinstance(args, dict):  # the arguments come from the model: wrap anything that is not an object
        args = {} if args is None else {"value": args}
    args = clean(args)
    return AuditEvent(event_id, str(ts)[:64], tenant, clean(str(user))[:200], clean(str(agent_id))[:200], agent_version, session_id, step,
                      log_point, clean(scrub_text(str(tool)))[:300], decision, clean(scrub_text(str(reason)))[:300], bound_args(scrub(args)))


def clean(value):
    """Text that every store can keep: a NUL character becomes U+FFFD and a lone surrogate (not valid text) becomes "?". Model-supplied
    strings can contain either, and Postgres refuses both, so they are fixed here, where the event is made."""
    if isinstance(value, str):
        return value.replace("\x00", "\ufffd").encode("utf-8", "replace").decode("utf-8")
    if isinstance(value, dict):
        return {clean(k) if isinstance(k, str) else k: clean(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [clean(v) for v in value]
    return value


def bound_args(args: dict) -> dict:
    """The arguments as they are, or, if their JSON is over MAX_ARGS_BYTES, a marker with the size and a preview."""
    text = json.dumps(args, separators=(",", ":"), sort_keys=True, default=str)
    if len(text.encode()) <= MAX_ARGS_BYTES:
        return args
    return {"_truncated": True, "_original_bytes": len(text.encode()), "_preview": text[:PREVIEW_CHARS]}
