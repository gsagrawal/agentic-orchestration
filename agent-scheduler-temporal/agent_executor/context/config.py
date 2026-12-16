"""The context budget per model, from agent_executor/context/context.toml. Plain data: no I/O after loading."""
import tomllib
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field

DEFAULT_PATH = Path(__file__).resolve().parent / "context.toml"


class ModelLimits(BaseModel):
    model_config = ConfigDict(frozen=True)

    window_tokens: int = Field(default=128_000, ge=1)
    reserve_tokens: int = Field(default=8_000, ge=0)
    safety_margin: float = Field(default=0.15, ge=0, lt=1)

    def budget(self) -> int:
        """The tokens a conversation may use: the window, less the reply's room, less the safety margin."""
        usable = self.window_tokens - self.reserve_tokens
        if usable < 1:
            raise ValueError(f"reserve_tokens ({self.reserve_tokens}) leaves nothing of a window of {self.window_tokens}")
        return max(1, int(usable * (1 - self.safety_margin)))


class ContextConfig(BaseModel):
    model_config = ConfigDict(frozen=True)

    default: ModelLimits = ModelLimits()
    models: dict[str, ModelLimits] = Field(default_factory=dict)

    def limits_for(self, model: str) -> ModelLimits:
        return self.models.get(model, self.default)

    @classmethod
    def load(cls, path: str | Path = DEFAULT_PATH) -> "ContextConfig":
        data = tomllib.loads(Path(path).read_text())
        default = ModelLimits(**data.get("default", {}))
        # A model's table only has to name what differs from the default.
        models = {name: ModelLimits(**{**default.model_dump(), **table}) for name, table in data.get("models", {}).items()}
        config = cls(default=default, models=models)
        for limits in (config.default, *config.models.values()):
            limits.budget()  # refuses a window the reserve swallows
        return config
