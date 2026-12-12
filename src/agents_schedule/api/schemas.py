"""Request and response models of the schedules api."""

from __future__ import annotations

import re
import uuid
from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

_MCP_NAME = r"^[A-Za-z0-9_-]{1,64}$"
_RESERVED_MCP_NAMES = {"any-mcp", "ccw"}


class UsageQuotaOverride(BaseModel):
    model_config = ConfigDict(extra="forbid")

    five_hour_pct: int | None = Field(default=None, ge=1, le=100)
    seven_day_pct: int | None = Field(default=None, ge=1, le=100)
    seven_day_soft_pct: int | None = Field(default=None, ge=1, le=100)


class ResourcesOverride(BaseModel):
    model_config = ConfigDict(extra="forbid")

    requests: dict[Literal["cpu", "memory"], str] = {}
    limits: dict[Literal["cpu", "memory"], str] = {}


class McpStdioServer(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Literal["stdio"]
    command: str = Field(min_length=1)
    args: list[str] | None = None
    env: dict[str, str] | None = None


class McpRemoteServer(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Literal["http", "sse"]
    url: str = Field(min_length=1)
    headers: dict[str, str] | None = None


McpServer = Annotated[McpStdioServer | McpRemoteServer, Field(discriminator="type")]


class SessionOverrides(BaseModel):
    """Per-schedule overrides of the preset's session (the entrypoint overrides of S-128): exactly
    the orchestrator's whitelist; any other key is refused, never dropped. The orchestrator judges
    the values against the preset (`check_overrides`)."""

    model_config = ConfigDict(extra="forbid")

    replicas: int | None = Field(default=None, ge=1)
    max_replicas: int | None = Field(default=None, ge=1)
    start_prompt: str | None = Field(default=None, max_length=16384)
    start_prompt_append: str | None = Field(default=None, max_length=16384)
    model: str | None = Field(default=None, min_length=1, max_length=200)
    effort: str | None = Field(default=None, min_length=1, max_length=50)
    usage_quota: UsageQuotaOverride | None = None
    resources: ResourcesOverride | None = None
    # Adds MCP servers to the started sessions; values may hold ${NAME} refs that the
    # orchestrator resolves and validates.
    mcp_servers: dict[str, McpServer] | None = Field(default=None, max_length=8)

    @field_validator("mcp_servers")
    @classmethod
    def _mcp_names(cls, value: dict[str, Any] | None) -> dict[str, Any] | None:
        for name in value or {}:
            if not re.fullmatch(_MCP_NAME, name) or name in _RESERVED_MCP_NAMES:
                raise ValueError(f"invalid mcp server name: {name!r}")
        return value


class ScheduleIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=100)
    cron: str
    timezone: str | None = None  # None means SCHED_DEFAULT_TIMEZONE
    preset_id: uuid.UUID
    prompt: str = Field(min_length=1, max_length=16384)
    enabled: bool = True
    session_overrides: SessionOverrides | None = None
    then_schedule_ids: list[uuid.UUID] = Field(default_factory=list, max_length=10)

    @field_validator("then_schedule_ids")
    @classmethod
    def _no_duplicates(cls, value: list[uuid.UUID]) -> list[uuid.UUID]:
        if len(set(value)) != len(value):
            raise ValueError("then_schedule_ids must not contain duplicates")
        return value


class SchedulePatch(BaseModel):
    """RFC 7396 merge patch of a schedule: every write field optional; null removes a key."""

    model_config = ConfigDict(extra="forbid")

    name: str | None = None
    cron: str | None = None
    timezone: str | None = None
    preset_id: uuid.UUID | None = None
    prompt: str | None = None
    enabled: bool | None = None
    session_overrides: dict[str, Any] | None = None
    then_schedule_ids: list[uuid.UUID] | None = None


class PreviewIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    cron: str
    timezone: str | None = None
    prompt: str | None = Field(default=None, max_length=16384)
    schedule_name: str | None = None
    preset_id: str | None = None


class PreviewView(BaseModel):
    next_fires: list[datetime]
    rendered: str | None = None
    variables: list[str] = []


class RunView(BaseModel):
    id: uuid.UUID
    schedule_id: uuid.UUID
    trigger: str
    fire_time: datetime
    status: str
    reason: str | None
    session_id: uuid.UUID | None
    session_slug: str | None
    message_id: str | None
    reuse: str | None
    not_before: datetime | None = None
    created_at: datetime
    updated_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    then_schedule_ids: list[uuid.UUID] | None
    chain_status: str | None
    chained_from: uuid.UUID | None
    chain_source: str | None
    chain_ref: str | None
    chain_depth: int
    previous_name: str | None
    previous_status: str | None


class ScheduleView(BaseModel):
    id: uuid.UUID
    name: str
    cron: str
    timezone: str
    preset_id: uuid.UUID
    prompt: str
    enabled: bool
    session_overrides: SessionOverrides | None
    then_schedule_ids: list[uuid.UUID]
    next_fires: list[datetime]
    last_run: RunView | None
    created_at: datetime
    updated_at: datetime
