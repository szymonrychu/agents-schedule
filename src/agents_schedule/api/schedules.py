"""Schedule routes under /schedules/api/v1. The api is the only writer of `schedules`."""

from __future__ import annotations

import asyncio
import logging
import uuid
from datetime import UTC, datetime
from typing import Annotated, Any, Literal
from zoneinfo import ZoneInfo

import psycopg
from agents_common import templating
from agents_common.db import notify
from agents_common.orchestrator import (
    NotFound,
    OrchestratorClient,
    OrchestratorError,
    OrchestratorUnavailable,
    OverridesRefused,
)
from fastapi import APIRouter, Header, Request, Response
from fastapi.exceptions import RequestValidationError
from pydantic import ValidationError

from agents_schedule import cron, scheduler
from agents_schedule.api.errors import ApiError
from agents_schedule.api.schemas import (
    PreviewIn,
    PreviewView,
    RunView,
    ScheduleIn,
    SchedulePatch,
    ScheduleView,
    SessionOverrides,
)
from agents_schedule.db import runs, schedules
from agents_schedule.prompt import prompt_context
from agents_schedule.settings import Settings

log = logging.getLogger(__name__)
router = APIRouter()


def _parse_id(raw: str) -> uuid.UUID:
    try:
        return uuid.UUID(raw)
    except ValueError:
        raise ApiError(404, "not_found", "schedule not found") from None


def _validate_cron(
    expr: str, timezone: str | None, settings: Settings
) -> tuple[str, str, ZoneInfo]:
    try:
        normalised = cron.validate_cron(expr)
        name = timezone if timezone is not None else settings.default_timezone
        tz = cron.validate_timezone(name)
    except cron.CronError as exc:
        raise ApiError(422, exc.code, exc.message) from exc
    return normalised, name, tz


async def _check_preset(
    client: OrchestratorClient,
    preset_id: uuid.UUID,
    overrides: dict[str, Any] | None,
    written_by: Literal["user", "agent"],
) -> None:
    """The preset exists and, when given, the overrides pass the orchestrator's check for this
    writer (an agent write may only tighten limits): a bad binding fails at save, not at fire."""
    try:
        if overrides is None:
            await client.get_preset(preset_id)
        else:  # the check also answers NotFound for an unknown preset
            await client.check_overrides(preset_id, overrides, written_by)
    except OverridesRefused as exc:
        raise ApiError(exc.status, exc.code, exc.message) from exc
    except NotFound as exc:
        raise ApiError(422, "unknown_preset", f"preset {preset_id} does not exist") from exc
    except OrchestratorUnavailable as exc:
        log.warning("orchestrator unreachable during preset check: %s", exc)
        raise ApiError(
            503, "orchestrator_unavailable", "the orchestrator could not be reached"
        ) from exc
    except OrchestratorError as exc:
        log.error(
            "orchestrator refused the preset check: status=%s code=%s message=%s",
            exc.status,
            exc.code,
            exc.message,
        )
        if exc.status in (401, 403):
            raise ApiError(
                503,
                "orchestrator_auth_failed",
                "the orchestrator rejected the service token (SCHED_ORCHESTRATOR_TOKEN)",
            ) from exc
        raise ApiError(
            503, "orchestrator_unavailable", "the orchestrator could not be reached"
        ) from exc


def _drop_empty(value: dict[str, Any]) -> dict[str, Any]:
    out = {k: _drop_empty(v) if isinstance(v, dict) else v for k, v in value.items()}
    return {k: v for k, v in out.items() if v != {}}


def _normalise(overrides: SessionOverrides | None) -> dict[str, Any] | None:
    """The stored shape: unset keys and empty sub-objects dropped, nothing left means None."""
    if overrides is None:
        return None
    return _drop_empty(overrides.model_dump(exclude_none=True)) or None


def _view(sched: schedules.Schedule, last: runs.Run | None, now: datetime) -> ScheduleView:
    fires = cron.next_fires(sched.cron, ZoneInfo(sched.timezone), now, 3) if sched.enabled else []
    return ScheduleView(
        id=sched.id,
        name=sched.name,
        cron=sched.cron,
        timezone=sched.timezone,
        preset_id=sched.preset_id,
        prompt=sched.prompt,
        enabled=sched.enabled,
        session_overrides=sched.session_overrides,
        then_schedule_ids=sched.then_schedule_ids,
        next_fires=fires,
        last_run=RunView(**vars(last).copy()) if last else None,
        created_at=sched.created_at,
        updated_at=sched.updated_at,
    )


async def _view_of(conn: psycopg.AsyncConnection, sched: schedules.Schedule) -> ScheduleView:
    last = await runs.list_for_schedule(conn, sched.id, 1)
    return _view(sched, last[0] if last else None, datetime.now(UTC))


def _parse_if_match(raw: str) -> datetime:
    """`If-Match: "<updated_at>"`: the schedule view's `updated_at` (RFC 3339) in double quotes."""
    value = raw.strip()
    try:
        if len(value) < 2 or value[0] != '"' or value[-1] != '"':
            raise ValueError("not quoted")
        stamp = datetime.fromisoformat(value[1:-1])
        if stamp.tzinfo is None:
            raise ValueError("no UTC offset")
    except ValueError:
        raise ApiError(
            400, "bad_request", "If-Match must be the schedule's updated_at in double quotes"
        ) from None
    return stamp


async def _set_chain(
    conn: psycopg.AsyncConnection, schedule_id: uuid.UUID, targets: list[uuid.UUID]
) -> None:
    """Validate and store the links; the caller's transaction rolls back on an ApiError."""
    await schedules.chain_lock(conn)
    for target in targets:
        if target == schedule_id:
            raise ApiError(422, "chain_self", "a schedule cannot chain into itself")
        if await schedules.get(conn, target) is None:
            raise ApiError(422, "chain_target_unknown", f"schedule {target} does not exist")
    if await schedules.chain_cycle(conn, schedule_id, targets):
        raise ApiError(409, "chain_cycle", "these links would form a cycle")
    await schedules.set_chain(conn, schedule_id, targets)


# Sent by the orchestrator only on an owner-approved schedule proposal's PUT, which counts as a
# human write (S-366 D3, D-1596). Its relay never forwards an inbound header, so an agent cannot
# set it; on the ui listener every write is the user's anyway. The proposal is a merge patch, so
# the header counts only over human-written or empty stored overrides (see `_write`): otherwise
# the owner never saw the agent-written fields in the merged object.
WRITTEN_BY_HEADER = "X-Orch-Written-By"


def _writer(request: Request) -> Literal["user", "agent"]:
    """Who writes: the listener's writer, or the user for an approved proposal's write."""
    if request.headers.get(WRITTEN_BY_HEADER) == "user":
        return "user"
    return request.app.state.written_by


def _effective_writer(
    request: Request, stored: schedules.Schedule | None
) -> Literal["user", "agent"]:
    """The header's user claim holds only over empty or human-written stored overrides."""
    writer = _writer(request)
    if (
        writer == "user"
        and request.app.state.written_by != "user"
        and stored is not None
        and stored.session_overrides
        and stored.session_overrides_by != "user"
    ):
        return "agent"
    return writer


async def _write(
    request: Request,
    data: ScheduleIn,
    schedule_id: uuid.UUID | None,
    expected_updated_at: datetime | None = None,
    skip_unchanged_preset: bool = False,
    stored: schedules.Schedule | None = None,
) -> ScheduleView:
    settings: Settings = request.app.state.settings
    expr, tz_name, _ = _validate_cron(data.cron, data.timezone, settings)
    try:
        templating.validate(data.prompt)
    except templating.TemplateError as exc:
        raise ApiError(422, "invalid_prompt", _prompt_error(vars(exc))) from exc
    overrides = _normalise(data.session_overrides)
    writer = _writer(request)
    to_check, written_by = overrides, writer
    unchanged = False
    if schedule_id is not None:
        if stored is None:
            async with request.app.state.pool.connection() as conn:
                stored = await schedules.get(conn, schedule_id)
        writer = written_by = _effective_writer(request, stored)
        unchanged = (
            stored is not None
            and stored.session_overrides == overrides
            and stored.preset_id == data.preset_id
        )
        if unchanged and overrides is not None:  # keep the stored writer, skip the check
            to_check, written_by = None, stored.session_overrides_by or writer
    if not (unchanged and skip_unchanged_preset):
        await _check_preset(request.app.state.client, data.preset_id, to_check, writer)
    fields = {
        "name": data.name,
        "cron": expr,
        "timezone": tz_name,
        "preset_id": data.preset_id,
        "prompt": data.prompt,
        "enabled": data.enabled,
        "session_overrides": overrides,
        "session_overrides_by": written_by if overrides is not None else None,
    }
    try:
        async with request.app.state.pool.connection() as conn, conn.transaction():
            if schedule_id is None:
                sched = await schedules.create(conn, **fields)
            else:
                sched = await schedules.update(
                    conn, schedule_id, expected_updated_at=expected_updated_at, **fields
                )
            await _set_chain(conn, sched.id, data.then_schedule_ids)
            sched = await schedules.get(conn, sched.id) or sched
            await notify(conn, scheduler.CHANNEL)
            return await _view_of(conn, sched)
    except schedules.ScheduleConflict as exc:
        raise ApiError(409, "conflict", "a schedule with this name already exists") from exc
    except schedules.ScheduleNotFound as exc:
        raise ApiError(404, "not_found", "schedule not found") from exc
    except schedules.SchedulePreconditionFailed as exc:
        raise ApiError(
            412, "precondition_failed", "the schedule changed since If-Match was read"
        ) from exc


@router.get("/schedules", response_model=list[ScheduleView])
async def list_schedules(request: Request) -> list[ScheduleView]:
    async with request.app.state.pool.connection() as conn:
        return [await _view_of(conn, s) for s in await schedules.list_all(conn)]


@router.post("/schedules", status_code=201, response_model=ScheduleView)
async def create_schedule(request: Request, data: ScheduleIn) -> ScheduleView:
    return await _write(request, data, None)


def _prompt_error(error: dict) -> str:
    line = error["line"]
    return f"line {line}: {error['message']}" if line else error["message"]


@router.post("/schedules/preview", response_model=PreviewView)
async def preview(request: Request, data: PreviewIn) -> PreviewView:
    expr, _, tz = _validate_cron(data.cron, data.timezone, request.app.state.settings)
    now = datetime.now(UTC)
    fires = cron.next_fires(expr, tz, now, 3)
    if data.prompt is None:
        return PreviewView(next_fires=fires)
    context = prompt_context(
        data.schedule_name or "schedule", fires[0], data.preset_id or "preset", now
    )
    result = await asyncio.to_thread(templating.preview, data.prompt, context)
    if result["error"] is not None:
        raise ApiError(422, "invalid_prompt", _prompt_error(result["error"]))
    return PreviewView(next_fires=fires, rendered=result["rendered"], variables=result["variables"])


@router.get("/schedules/{schedule_id}", response_model=ScheduleView)
async def get_schedule(request: Request, schedule_id: str) -> ScheduleView:
    async with request.app.state.pool.connection() as conn:
        sched = await schedules.get(conn, _parse_id(schedule_id))
        if sched is None:
            raise ApiError(404, "not_found", "schedule not found")
        return await _view_of(conn, sched)


@router.put("/schedules/{schedule_id}", response_model=ScheduleView)
async def replace_schedule(
    request: Request,
    schedule_id: str,
    data: ScheduleIn,
    if_match: Annotated[str | None, Header(alias="If-Match")] = None,
) -> ScheduleView:
    """Optional `If-Match: "<updated_at>"`: replace only if the schedule is unchanged, else 412."""
    sid = _parse_id(schedule_id)
    expected = None if if_match is None else _parse_if_match(if_match)
    return await _write(request, data, sid, expected)


_NULLABLE = {"timezone", "session_overrides"}  # the only fields null may clear


def _merge_patch(base: Any, patch: Any) -> Any:
    """RFC 7396: objects merge key by key, null removes a key, anything else replaces."""
    if not isinstance(patch, dict):
        return patch
    out = dict(base) if isinstance(base, dict) else {}
    for key, value in patch.items():
        if value is None:
            out.pop(key, None)
        else:
            out[key] = _merge_patch(out.get(key), value)
    return out


@router.patch("/schedules/{schedule_id}", response_model=ScheduleView)
async def patch_schedule(
    request: Request,
    schedule_id: str,
    patch: SchedulePatch,
    if_match: Annotated[str | None, Header(alias="If-Match")] = None,
) -> ScheduleView:
    """RFC 7396 merge patch onto the stored schedule, written like a PUT (same `If-Match`,
    validation and errors). The preset is not re-checked when preset_id and session_overrides are
    unchanged, so a schedule whose preset is gone can still be disabled. Without `If-Match` the
    stored `updated_at` is the expected version, so a lost race answers 412."""
    sid = _parse_id(schedule_id)
    expected = None if if_match is None else _parse_if_match(if_match)
    nulls = [k for k, v in patch.model_dump(exclude_unset=True).items() if v is None]
    bad = [k for k in nulls if k not in _NULLABLE]
    if bad:
        raise RequestValidationError(
            [
                {"type": "none_not_allowed", "loc": ("body", k), "msg": "null is not allowed"}
                for k in bad
            ]
        )
    async with request.app.state.pool.connection() as conn:
        stored = await schedules.get(conn, sid)
        if stored is None:
            raise ApiError(404, "not_found", "schedule not found")
        base = ScheduleIn(
            name=stored.name,
            cron=stored.cron,
            timezone=stored.timezone,
            preset_id=stored.preset_id,
            prompt=stored.prompt,
            enabled=stored.enabled,
            session_overrides=stored.session_overrides,
            then_schedule_ids=stored.then_schedule_ids,
        ).model_dump(mode="json")
    merged = _merge_patch(base, patch.model_dump(mode="json", exclude_unset=True))
    try:
        data = ScheduleIn.model_validate(merged)
    except ValidationError as exc:
        raise RequestValidationError(exc.errors()) from exc
    if expected is None:  # no If-Match: guard the read-merge-write against a concurrent writer
        expected = stored.updated_at
    return await _write(request, data, sid, expected, skip_unchanged_preset=True, stored=stored)


@router.delete("/schedules/{schedule_id}", status_code=204)
async def delete_schedule(request: Request, schedule_id: str) -> Response:
    try:
        async with request.app.state.pool.connection() as conn, conn.transaction():
            await schedules.delete(conn, _parse_id(schedule_id))
            await notify(conn, scheduler.CHANNEL)
    except schedules.ScheduleNotFound as exc:
        raise ApiError(404, "not_found", "schedule not found") from exc
    return Response(status_code=204)
