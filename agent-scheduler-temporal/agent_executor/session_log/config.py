"""The session log's own settings, from agent_executor/session_log/session_log.toml (retention, the large-body threshold, where
blobs go). Secrets and connection strings are not here: they are the executor's environment settings (agent_executor/config.py)."""
import tomllib
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_PATH = Path(__file__).resolve().parent / "session_log.toml"


class SessionLogConfig(BaseModel):
    model_config = ConfigDict(frozen=True)

    payload_threshold_bytes: int = Field(default=64 * 1024, ge=1)  # bodies larger than this go to the object store
    default_retention_days: int = Field(default=30, ge=1)  # after the session ends
    # A session that never closed (its workflow was terminated or failed hard) is purged this many days later still,
    # counted from its start, and only if nothing was written for that long either. Must be longer than the longest
    # session (the agent's active limit, 7 days by default).
    unclosed_grace_days: int = Field(default=14, ge=1)
    tenant_retention_days: dict[str, int] = Field(default_factory=dict)
    # A relative folder is from the project root, so the executor and the purge job find the same folder wherever they start.
    blob_dir: str = ".run/blobs"

    def retention_days(self, tenant: str) -> int:
        return self.tenant_retention_days.get(tenant, self.default_retention_days)

    @classmethod
    def load(cls, path: str | Path = DEFAULT_PATH) -> "SessionLogConfig":
        data = tomllib.loads(Path(path).read_text())
        retention = data.get("retention", {})
        config = cls(
            payload_threshold_bytes=data.get("payload", {}).get("threshold_bytes", 64 * 1024),
            default_retention_days=retention.get("default_days", 30),
            unclosed_grace_days=retention.get("unclosed_session_grace_days", 14),
            tenant_retention_days=retention.get("tenants", {}),
            blob_dir=data.get("blobs", {}).get("dir", ".run/blobs"),
        )
        if any(days < 1 for days in config.tenant_retention_days.values()):
            raise ValueError("every retention period must be at least 1 day")
        return config.model_copy(update={"blob_dir": str(PROJECT_ROOT / config.blob_dir)})
