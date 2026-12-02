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


class Stubbing(BaseModel):
    """When a large result is replaced by a stub, and how much one `read_result` call returns. Only for an agent that holds the
    `read_result` tool: without it a stub would promise a way back that the agent does not have."""

    model_config = ConfigDict(frozen=True)

    stub_over_tokens: int = Field(default=1_500, ge=1)  # a result larger than this is stubbed once it is old
    keep_full_steps: int = Field(default=2, ge=0)  # results of this many newest steps are shown in full whatever their size
    preview_chars: int = Field(default=300, ge=0)  # how much of the start of a stubbed result the stub carries
    fetch_chars: int = Field(default=8_000, ge=1)  # most characters one read_result call returns (it can be asked for the next part)


class Summaries(BaseModel):
    """When the early conversation is summarised, and by which model. The summary is a model call, so it is made rarely: when the
    context reaches `trigger_fraction` of the budget, everything older than the newest `keep_recent_fraction` of the budget is
    summarised in one go, which brings the context well below the trigger and leaves room to grow for many steps."""

    model_config = ConfigDict(frozen=True)

    enabled: bool = True
    trigger_fraction: float = Field(default=0.8, gt=0, le=1)
    keep_recent_fraction: float = Field(default=0.4, gt=0, lt=1)
    model: str = ""  # the model that writes summaries (often a cheaper one); empty: the agent's own model
    max_summary_tokens: int = Field(default=1_000, ge=1)  # asked of the summarising model

    def model_post_init(self, _) -> None:
        if self.keep_recent_fraction >= self.trigger_fraction:
            raise ValueError("keep_recent_fraction must be less than trigger_fraction, or a summary would not make room")


class ContextConfig(BaseModel):
    model_config = ConfigDict(frozen=True)

    default: ModelLimits = ModelLimits()
    stubbing: Stubbing = Stubbing()
    summaries: Summaries = Summaries()
    models: dict[str, ModelLimits] = Field(default_factory=dict)

    def limits_for(self, model: str) -> ModelLimits:
        return self.models.get(model, self.default)

    @classmethod
    def load(cls, path: str | Path = DEFAULT_PATH) -> "ContextConfig":
        data = tomllib.loads(Path(path).read_text())
        default = ModelLimits(**data.get("default", {}))
        # A model's table only has to name what differs from the default.
        models = {name: ModelLimits(**{**default.model_dump(), **table}) for name, table in data.get("models", {}).items()}
        config = cls(default=default, models=models, stubbing=Stubbing(**data.get("stubbing", {})),
                     summaries=Summaries(**data.get("summaries", {})))
        for limits in (config.default, *config.models.values()):
            limits.budget()  # refuses a window the reserve swallows
        return config
