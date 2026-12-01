"""Settings from config/session_log.toml. Secrets (the database passwords, the encryption key) are never in the
file; they come from the environment."""
import tomllib
from dataclasses import dataclass, field
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_PATH = PROJECT_ROOT / "config" / "session_log.toml"


@dataclass(frozen=True)
class SessionLogConfig:
    payload_threshold_bytes: int = 64 * 1024  # bodies larger than this go to the object store
    default_retention_days: int = 30  # after the session ends
    # A session that never closed (its workflow was terminated or failed hard) is purged this many days later still,
    # counted from its start, and only if nothing was written for that long either. Must be longer than the longest
    # session (the agent's active limit, 7 days by default).
    unclosed_grace_days: int = 14
    tenant_retention_days: dict[str, int] = field(default_factory=dict)
    blob_dir: str = ".run/blobs"

    def retention_days(self, tenant: str) -> int:
        return self.tenant_retention_days.get(tenant, self.default_retention_days)


def load_config(path: str | Path = DEFAULT_PATH) -> SessionLogConfig:
    data = tomllib.loads(Path(path).read_text())
    cfg = SessionLogConfig(
        payload_threshold_bytes=int(data.get("payload", {}).get("threshold_bytes", 64 * 1024)),
        default_retention_days=int(data.get("retention", {}).get("default_days", 30)),
        unclosed_grace_days=int(data.get("retention", {}).get("unclosed_session_grace_days", 14)),
        tenant_retention_days={k: int(v) for k, v in data.get("retention", {}).get("tenants", {}).items()},
        # Relative paths are from the project root, so the executor and the purge job find the same folder
        # wherever they are started from.
        blob_dir=str(PROJECT_ROOT / data.get("blobs", {}).get("dir", ".run/blobs")),
    )
    if cfg.payload_threshold_bytes < 1 or cfg.default_retention_days < 1 or cfg.unclosed_grace_days < 1 or any(d < 1 for d in cfg.tenant_retention_days.values()):
        raise ValueError("the threshold and every retention period must be at least 1")
    return cfg
