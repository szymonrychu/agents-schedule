"""The schedules table (design D3; approval A2).

Only the api process calls the write functions (one writer per table). `armed_at` is the moment
a schedule started counting fires: it is set on create and moved on update only when the schedule
is enabled again or its cron or timezone changes, so editing the prompt never causes a catch-up.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any, LiteralString, cast

import psycopg
from psycopg import errors
from psycopg.rows import class_row
from psycopg.types.json import Jsonb

_COLUMNS = (
    "id, name, cron, timezone, preset_id, prompt, enabled, armed_at, created_at, updated_at, "
    "session_overrides, session_overrides_by, "
    "COALESCE((SELECT array_agg(c.next_schedule_id ORDER BY c.position) FROM schedule_chains c "
    "WHERE c.schedule_id = schedules.id), '{}') AS then_schedule_ids"
)
# Serialises writes of chain links, so two concurrent writers cannot together build a cycle.
_CHAIN_LOCK = 0x7363636E  # "sccn"
_UPDATABLE = frozenset({"name", "cron", "timezone", "preset_id", "prompt", "enabled"})


class ScheduleConflict(Exception):
    """A schedule with this name already exists."""


class ScheduleNotFound(Exception):
    """No schedule has this id."""


class SchedulePreconditionFailed(Exception):
    """The schedule's `updated_at` is not the one the caller expected (If-Match)."""


@dataclass(frozen=True)
class Schedule:
    id: uuid.UUID
    name: str
    cron: str
    timezone: str
    preset_id: uuid.UUID
    prompt: str
    enabled: bool
    armed_at: datetime
    created_at: datetime
    updated_at: datetime
    session_overrides: dict[str, Any] | None
    session_overrides_by: str | None
    then_schedule_ids: list[uuid.UUID]

    def __hash__(self) -> int:  # the list field makes the generated hash fail
        return hash(self.id)


async def _fetch(conn: psycopg.AsyncConnection, query: str, params: Any = None) -> list[Schedule]:
    async with conn.cursor(row_factory=class_row(Schedule)) as cur:
        try:
            await cur.execute(cast(LiteralString, query), params)  # built from constants
        except errors.UniqueViolation as exc:
            raise ScheduleConflict("a schedule with this name already exists") from exc
        return await cur.fetchall()


async def create(
    conn: psycopg.AsyncConnection,
    *,
    name: str,
    cron: str,
    timezone: str,
    preset_id: uuid.UUID,
    prompt: str,
    enabled: bool,
    session_overrides: dict[str, Any] | None = None,
    session_overrides_by: str | None = None,
) -> Schedule:
    rows = await _fetch(
        conn,
        "INSERT INTO schedules "
        "(id, name, cron, timezone, preset_id, prompt, enabled, session_overrides, "
        "session_overrides_by, armed_at) "
        f"VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, now()) RETURNING {_COLUMNS}",
        (
            uuid.uuid4(),
            name,
            cron,
            timezone,
            preset_id,
            prompt,
            enabled,
            None if session_overrides is None else Jsonb(session_overrides),
            session_overrides_by,
        ),
    )
    return rows[0]


async def get(conn: psycopg.AsyncConnection, schedule_id: uuid.UUID) -> Schedule | None:
    rows = await _fetch(conn, f"SELECT {_COLUMNS} FROM schedules WHERE id = %s", (schedule_id,))
    return rows[0] if rows else None


async def list_all(conn: psycopg.AsyncConnection) -> list[Schedule]:
    return await _fetch(conn, f"SELECT {_COLUMNS} FROM schedules ORDER BY name")


async def list_enabled(conn: psycopg.AsyncConnection) -> list[Schedule]:
    return await _fetch(conn, f"SELECT {_COLUMNS} FROM schedules WHERE enabled ORDER BY name")


async def update(
    conn: psycopg.AsyncConnection,
    schedule_id: uuid.UUID,
    *,
    expected_updated_at: datetime | None = None,
    session_overrides: dict[str, Any] | None = None,
    session_overrides_by: str | None = None,
    **fields: Any,
) -> Schedule:
    """Full replace of name, cron, timezone, preset_id, prompt, enabled and session_overrides.

    With `expected_updated_at` the row is locked (`FOR UPDATE`) and compared first, in the same
    transaction as the write, so of two writers holding the same value only one succeeds.
    """
    if fields.keys() != _UPDATABLE:
        raise TypeError(f"update needs exactly {sorted(_UPDATABLE)}, got {sorted(fields)}")
    async with conn.transaction():
        if expected_updated_at is not None:
            cur = await conn.execute(
                "SELECT updated_at FROM schedules WHERE id = %s FOR UPDATE", (schedule_id,)
            )
            row = await cur.fetchone()
            if row is None:
                raise ScheduleNotFound(str(schedule_id))
            if row[0] != expected_updated_at:
                raise SchedulePreconditionFailed(str(schedule_id))
        rows = await _fetch(
            conn,
            """
            UPDATE schedules SET
                name = %(name)s, cron = %(cron)s, timezone = %(timezone)s,
                preset_id = %(preset_id)s, prompt = %(prompt)s, enabled = %(enabled)s,
                session_overrides = %(session_overrides)s,
                session_overrides_by = %(session_overrides_by)s,
                armed_at = CASE
                    WHEN (%(enabled)s AND NOT enabled)
                      OR %(cron)s <> cron OR %(timezone)s <> timezone THEN now()
                    ELSE armed_at END,
                updated_at = now()
            WHERE id = %(id)s
            RETURNING """
            + _COLUMNS,
            {
                **fields,
                "session_overrides": None
                if session_overrides is None
                else Jsonb(session_overrides),
                "session_overrides_by": session_overrides_by,
                "id": schedule_id,
            },
        )
        if not rows:
            raise ScheduleNotFound(str(schedule_id))
        return rows[0]


async def chain_lock(conn: psycopg.AsyncConnection) -> None:
    """Take the transaction-scoped lock that serialises chain link writes."""
    await conn.execute("SELECT pg_advisory_xact_lock(%s)", (_CHAIN_LOCK,))


async def set_chain(
    conn: psycopg.AsyncConnection, schedule_id: uuid.UUID, targets: list[uuid.UUID]
) -> None:
    """Replace the schedule's links with `targets`, in order (position = index)."""
    async with conn.transaction():
        await chain_lock(conn)
        await conn.execute("DELETE FROM schedule_chains WHERE schedule_id = %s", (schedule_id,))
        for position, target in enumerate(targets):
            await conn.execute(
                "INSERT INTO schedule_chains (schedule_id, next_schedule_id, position) "
                "VALUES (%s, %s, %s)",
                (schedule_id, target, position),
            )


async def chain_cycle(
    conn: psycopg.AsyncConnection, schedule_id: uuid.UUID, targets: list[uuid.UUID]
) -> bool:
    """True when `schedule_id` is reachable from `targets`, taking `targets` as its new links."""
    cur = await conn.execute(
        """
        WITH RECURSIVE reach(id) AS (
            SELECT unnest(%(targets)s::uuid[])
            UNION
            SELECT c.next_schedule_id FROM schedule_chains c JOIN reach r ON c.schedule_id = r.id
            WHERE c.schedule_id <> %(sid)s
        )
        SELECT EXISTS (SELECT 1 FROM reach WHERE id = %(sid)s)
        """,
        {"targets": targets, "sid": schedule_id},
    )
    row = await cur.fetchone()
    assert row is not None
    return bool(row[0])


async def delete(conn: psycopg.AsyncConnection, schedule_id: uuid.UUID) -> None:
    cur = await conn.execute("DELETE FROM schedules WHERE id = %s", (schedule_id,))
    if cur.rowcount == 0:
        raise ScheduleNotFound(str(schedule_id))
