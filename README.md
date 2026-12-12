# agents-schedule

Part of the claude-code-tatara workbench (python).

## What this is

A Python microservice with its own Postgres database that maps 5-field cron schedules with an IANA timezone to orchestrator presets and a prompt. On each fire it starts a cluster from the preset through the orchestrator API and sends the prompt.

## Development

Run `pre-commit install` once per clone to enable the gitleaks hook.

Run from this directory with mise:

- `mise run test` - unit tests
- `mise run lint` - ruff check and format check
- `mise run fmt` - ruff format
- `mise run test:e2e` - kind end-to-end test (`scripts/e2e.sh`)
- `mise run test:critical` - the critical fast lane
- `mise run lint:chart` - `helm lint` of the chart

## Commands

The `sched` entry point (`uv run sched <command>`):

- `sched migrate` - apply the schema migrations to the service's own database and exit.
- `sched api` - serve the HTTP api (schedule management, run history, probes).
- `sched worker` - run the scheduler, dispatcher, tracker and chain watcher loops.

## Configuration

Every process reads one validated `SCHED_*` environment. A bad or missing variable makes the process exit at startup with one error naming each of them. The token is never logged.

| Variable | Default | Meaning |
|---|---|---|
| `SCHED_DATABASE_URL` | required | Postgres DSN of the service's own database |
| `SCHED_ORCHESTRATOR_URL` | required | orchestrator service port, e.g. `http://agents-orchestrator-services:8002` |
| `SCHED_ORCHESTRATOR_TOKEN` | - | orchestrator service token; exactly one of this and the `_FILE` variable is required |
| `SCHED_ORCHESTRATOR_TOKEN_FILE` | - | path of a file holding the token |
| `SCHED_ALLOWED_CIDRS` | `127.0.0.1/32` | comma-separated CIDRs allowed to reach the api (the oauth2-proxy sidecar or a port-forward) |
| `SCHED_HTTP_HOST` | `0.0.0.0` | api bind address (from agents-common) |
| `SCHED_HTTP_PORT` | `8000` | api port (from agents-common) |
| `SCHED_LOG_LEVEL` | `INFO` | log level (from agents-common) |
| `SCHED_SHUTDOWN_GRACE_SECONDS` | `20` | graceful shutdown wait (from agents-common) |
| `SCHED_MAX_IN_PROGRESS` | `3` | clusters running at once across all schedules (1..50) |
| `SCHED_MAX_PER_SCHEDULE` | `1` | clusters running at once per schedule (1..10) |
| `SCHED_DEFAULT_TIMEZONE` | `Europe/Warsaw` | IANA zone for schedules that name none |
| `SCHED_TICK_SECONDS` | `15` | scheduler loop interval (1..300) |
| `SCHED_POLL_SECONDS` | `10` | interval for polling running sessions (1..300) |
| `SCHED_DISPATCH_MAX_ATTEMPTS` | `5` | dispatch attempts before a run fails (1..20) |
| `SCHED_RUN_TIMEOUT_SECONDS` | `3600` | a run still going after this is failed so a stuck turn cannot hold a slot (60..86400) |
| `SCHED_CHAIN_MAX_WAIT_SECONDS` | `86400` | a run's pending chain expires when its session has not finished this long after the run was created (60..604800) |
| `SCHED_ADMIN_TOKENS_FILE` | - | file of bearer tokens, one per line; setting it starts the token-gated admin listener |
| `SCHED_ADMIN_PORT` | `8001` | admin listener port (1..65535, must differ from `SCHED_HTTP_PORT`) |

## API

Base path `/schedules/api/v1`. JSON in and out. The api is meant for the oauth2-proxy sidecar or a port-forward: it refuses any socket peer outside `SCHED_ALLOWED_CIDRS` with `403 forbidden` (forwarding headers are never read). `GET /healthz` and `GET /readyz` (`503 not_ready` when the database is unreachable) are outside the base path and exempt from the allowlist. The machine-readable contract is `openapi.json`, regenerated with `uv run python -m agents_schedule.api.openapi > openapi.json`; a test fails when it drifts from the app or when a route is missing from this section.

Admin listener: when `SCHED_ADMIN_TOKENS_FILE` is set the api process also serves the same schedule and run routes (same base path, including run now) on `SCHED_ADMIN_PORT`, guarded by `agents_common.service_gate.ServiceTokenGate` instead of the source allowlist: `401 unauthorized` unless `Authorization: Bearer <token>` matches a token of the file (constant-time compare; `GET /healthz` and `GET /readyz` are exempt). It serves no OpenAPI. The UI port is unchanged. The chart turns it on with `admin.enabled` and `admin.tokensSecret.name`.

Admin-only route (registered on the admin listener only, never on the ui port and not in the orchestrator relay): `POST /schedules/api/v1/schedules/{id}/chain`, used by agents-webhook to start a chained run of a schedule after a handled webhook event. Body (extra fields refused with 422): `source` (`webhook`), `source_ref` (the event id, 1..100), `previous_name` (1..200), `previous_status` (`handled`), `previous_session_slug` (nullable) and `previous_result` (nullable, max 8000 chars). It inserts one `chained` run (`chain_source` `webhook`, `chain_ref` the `source_ref`, depth 1) like run now and answers `202` with the run; a target at its in-flight cap gets an `ignored` run with reason `previous_running`. A repeat call for the same schedule and `source_ref` answers `200` with the existing run (idempotent retry, one row). `404 not_found` for an unknown schedule.

Every error has the shape `{"error": {"code": "<code>", "message": "<text>"}}`. Codes: `bad_request` (400; a malformed `If-Match`), `forbidden` (403), `not_found` (404; also a malformed id), `method_not_allowed` (405), `conflict` (409), `precondition_failed` (412; `If-Match` no longer matches), `invalid_request` (422; body or query fails validation, unknown body fields included), `invalid_cron` and `invalid_timezone` (422), `unknown_preset` (422; the orchestrator has no such preset), `orchestrator_unavailable` (503; the orchestrator cannot be reached) and `orchestrator_auth_failed` (503; it rejected `SCHED_ORCHESTRATOR_TOKEN`), `chain_self` and `chain_target_unknown` (422; a `then_schedule_ids` entry is the schedule itself or does not exist) and `chain_cycle` (409; the links would form a cycle).

A schedule is `{id, name, cron, timezone, preset_id, prompt, enabled, then_schedule_ids, next_fires, last_run, created_at, updated_at}`. `next_fires` holds the next three fire times (UTC, ISO 8601), empty when disabled; `last_run` is the newest run or `null`. `cron` is a 5-field expression (macros such as `@daily` are refused). A write body is `{name (1..100), cron, timezone (IANA, optional, default SCHED_DEFAULT_TIMEZONE), preset_id (uuid), prompt (1..16384), enabled (default true), then_schedule_ids (list of schedule uuids, default empty, at most 10, no duplicates)}`; unknown fields are refused. Writes check the preset against the orchestrator.

`session_overrides` (optional, `null` by default; extra keys refused with 422) overrides the preset's session for every run of the schedule. Fields: `replicas`, `max_replicas` (integers, at least 1), `start_prompt` (`""` means no start prompt), `start_prompt_append` (joined after the prompt), `model`, `effort`, `usage_quota` (`five_hour_pct`, `seven_day_pct`, `seven_day_soft_pct`) and `resources` (`requests` and `limits`, `cpu` and `memory` only) and `mcp_servers` (adds MCP servers to the started sessions, merged by name over the preset's; at most 8 entries named `^[A-Za-z0-9_-]{1,64}$` except `any-mcp` and `ccw`; each is `{type: stdio, command, args?, env?}` or `{type: http|sse, url, headers?}`; `${NAME}` refs are resolved and validated by the orchestrator). Anything else, such as `wrapper`, `env` or `image`, is refused. On save the orchestrator checks the overrides against the preset (`POST /api/v1/presets/{id}/overrides/check`) and its refusal (for example 422 `overrides_replicas_above_max`, 403 `override_not_tighter`) is returned as is. The writer is stored as `session_overrides_by`: `agent` for a write on the admin listener (the orchestrator relay), where limits may only tighten, `user` on the ui listener, or on the admin listener when the request carries `X-Orch-Written-By: user` (the orchestrator sends it only on an owner-approved schedule proposal's PUT; its relay never forwards inbound headers); the last writer wins. Only a user write may set `mcp_servers` (the orchestrator refuses an agent-written one with 403 `override_field_not_allowed`, on save and on fire). Runs send the overrides as the create call's `entrypoint` block (`kind` cron, `ref` the schedule id); a fire the orchestrator refuses finishes failed with that code and is not retried. An empty object is stored as `null`; a PUT that omits it clears it. A schedule with `session_overrides` always starts a fresh session: the preset's `reuse_running_agent` is ignored for it, because an override only applies to a new session.

`then_schedule_ids` chains schedules: the listed schedules run after this one (fan-out, kept in order). A PUT is a full replace, so omitting the field clears the links. A target must exist and must not be the schedule itself (`422 chain_self`, `422 chain_target_unknown`), and the links must not form a cycle (`409 chain_cycle`); link writes are serialised by a database lock. Deleting a schedule drops the links to and from it. Each run snapshots the links when it is inserted (`then_schedule_ids`) and carries `chain_status` (`pending` for a new run with links, else `null`; later `fired`, `skipped` or `expired`), `chained_from`, `chain_source`, `chain_ref`, `chain_depth`, `previous_name` and `previous_status`. A run with `trigger` `chained` is one started by a source run (see Chains below).

### `GET /schedules/api/v1/schedules`

All schedules. Response `200`: list of schedules. Errors: `403`.

### `POST /schedules/api/v1/schedules`

Create a schedule from the write body. Response `201`: the schedule. Errors: `403`, `409 conflict` (name taken), `422 invalid_request|invalid_cron|invalid_timezone|unknown_preset`, `503 orchestrator_unavailable|orchestrator_auth_failed`.

### `POST /schedules/api/v1/schedules/preview`

Body `{cron, timezone?}`. Response `200`: `{"next_fires": [three ISO 8601 times]}`. Errors: `403`, `422 invalid_request|invalid_cron|invalid_timezone`.

### `GET /schedules/api/v1/schedules/{schedule_id}`

One schedule. Response `200`: the schedule. Errors: `403`, `404 not_found`.

### `PUT /schedules/api/v1/schedules/{schedule_id}`

Replace a schedule with the write body (set `enabled` to pause or resume it). Optional header `If-Match: "<updated_at>"`, the schedule's `updated_at` exactly as a view returned it (RFC 3339) in double quotes: the row is locked and compared in the write's transaction, and the replace happens only if it is unchanged, so of two writers holding the same value one wins and the other gets `412`. Without the header the last write wins. Weak tags and `*` are refused. Response `200`: the schedule. Errors: `400 bad_request` (malformed `If-Match`), `403`, `404 not_found`, `409 conflict`, `412 precondition_failed`, `422 invalid_request|invalid_cron|invalid_timezone|unknown_preset`, `503 orchestrator_unavailable|orchestrator_auth_failed`.

### `PATCH /schedules/api/v1/schedules/{schedule_id}`

Partial update, RFC 7396 merge patch: send only the fields to change (any write field; `null` removes a key, so `session_overrides: null` clears the overrides, nested overrides merge, `null` on any field but `timezone` and `session_overrides` is `422`). Same `If-Match`, validation and errors as `PUT`; without `If-Match` the version read for the merge is the expected one, so a concurrent write in between answers `412 precondition_failed` (retry). The preset is not re-checked when `preset_id` and `session_overrides` are unchanged, so a schedule whose preset is gone can still be disabled with `{"enabled": false}`. Response `200`: the schedule.

### `DELETE /schedules/api/v1/schedules/{schedule_id}`

Delete a schedule and its runs. Response `204`, no body. Errors: `403`, `404 not_found`.

### `POST /schedules/api/v1/schedules/{schedule_id}/run`

Run now, with no body. Allowed on a disabled schedule. Response `202`: the run, `new` (picked up by the dispatcher) or already `ignored` with reason `previous_running` when the schedule already has `SCHED_MAX_PER_SCHEDULE` runs in flight. Errors: `403`, `404 not_found`.

### `GET /schedules/api/v1/schedules/{schedule_id}/runs`

Runs of one schedule, newest first. Query `limit` (1..100, default 20). Response `200`: list of runs. Errors: `403`, `404 not_found`, `422 invalid_request`.

### `GET /schedules/api/v1/runs`

Runs of all schedules, newest first. Query `status` (one of the run statuses below) and `limit` (1..200, default 50). Response `200`: list of runs. Errors: `403`, `422 invalid_request`.

### `GET /schedules/api/v1/runs/{run_id}`

One run. Response `200`: the run. Errors: `403`, `404 not_found`.

### Runs

A run is `{id, schedule_id, trigger, fire_time, status, reason, session_id, session_slug, message_id, reuse, created_at, updated_at, started_at, finished_at, not_before}`. `not_before` is the earliest claim time a usage hold set (null otherwise); it is kept after the run is claimed. `trigger` is `scheduled`, `manual` or `chained`; `fire_time` is the cron time (scheduled), the request time (manual) or the time the chain fired (chained).

Statuses: `new` (waiting for a slot under `SCHED_MAX_IN_PROGRESS` and `SCHED_MAX_PER_SCHEDULE`, or held for the Claude usage quota, see below), `in-progress` (session created or prompt delivered, turn running), `handled` (the turn completed), `failed` (see reason) and `ignored` (never sent). `reason` is null unless the run is `failed`, `ignored` or held (`new` with reason `usage_quota` or `usage_soft_quota`):

| Status | Reason | Meaning |
|---|---|---|
| `new` | `usage_quota` | the orchestrator refused to create the session because the Claude usage gate is closed (409 `usage_quota`); the run waits, see below |
| `new` | `usage_soft_quota` | the same, for the soft usage limit (409 `usage_soft_quota`); the run waits, see below |
| `ignored` | `previous_running` | the schedule already had the maximum runs in flight when this one fired |
| `ignored` | `schedule_disabled` | a scheduled run was claimed while its schedule was disabled (a manual run on a disabled schedule is sent) |
| `failed` | `preset_not_found` | the orchestrator has no such preset any more |
| `failed` | `session_not_found` | the run's session disappeared before the turn ended |
| `failed` | `orchestrator_refused: <code>` | the orchestrator answered a request with a refusal, `<code>` is its error code |
| `failed` | `orchestrator_unavailable` | the orchestrator stayed unreachable for `SCHED_DISPATCH_MAX_ATTEMPTS` attempts |
| `failed` | `message_failed` | the orchestrator marked the prompt message failed |
| `failed` | `message_cancelled` | the prompt message was cancelled |
| `failed` | `turn_failed` | the agent's turn failed |
| `failed` | `timeout` | the run was still going after `SCHED_RUN_TIMEOUT_SECONDS` |

Usage quota hold: when the orchestrator answers the session create with 409 `usage_quota` or `usage_soft_quota`, the run goes back from `in-progress` to `new` with the refusal code as its reason, attempts 0 and no session, and is not claimed before `not_before` (shown on the run) and resumes on its own after it: the refusal's window reset plus 60 s, at least a minute from now, 5 minutes when the refusal names no reset. The dispatcher picks it up on its next poll after that. A held run keeps the newer runs of its schedule waiting behind it (oldest first), so a fire meanwhile is recorded `ignored` with reason `previous_running` when the schedule is at `SCHED_MAX_PER_SCHEDULE`. A refusal is not a transient error: it never counts towards `SCHED_DISPATCH_MAX_ATTEMPTS` and never fails the run; every further refusal holds it again until the gate opens.

`session_slug` is the slug the run's session is created with (`<schedule name slug>-<8 hex of the run id>`), fixed at first send. `session_id` and `message_id` are set as the run progresses.

Reuse: when the preset sets `reuse_running_agent` and the schedule's previous run has a session that is still running, the run posts its prompt to that session instead of creating one, and `reuse` is `delivered`. When the preset opts in but that session is gone, not running or refuses the prompt, `reuse` is `fallback` and the run creates a new session as usual. `reuse` is null when the preset does not opt in or no earlier run has a session.

Chains: the worker's chain watcher polls every `SCHED_POLL_SECONDS` the runs whose `chain_status` is `pending`. Only a `handled` run chains: a run that ends `failed` (timeout included) or `ignored` gets `chain_status` `skipped`. A handled run's chain fires when its session has finished: the session asked to close, is no longer desired `active` (being deleted) or is gone, whichever comes first; a session that closes inside its first turn chains once the run is handled. A run delivered into a reused session (`reuse` `delivered`) does not own that session, so it chains as soon as it is handled. Firing sets `chain_status` `fired` and gives every schedule of the run's `then_schedule_ids` snapshot exactly one run with `trigger` `chained` (a unique index on source and target guards against a double fire); a target already at `SCHED_MAX_PER_SCHEDULE` runs in flight gets an `ignored` `previous_running` chained run instead, a deleted target is skipped, and a chain deeper than 10 links stops. A chained run is sent like a manual one, so a disabled target still runs, and it snapshots the target's own links, so chains continue (A to B to C). A chain still pending `SCHED_CHAIN_MAX_WAIT_SECONDS` after its run was created becomes `expired`. An orchestrator error keeps it pending. The text a handled run's turn ended with is stored on the run (`result_text`, at most 8000 characters, not part of the api views) when the run is handled, so a chained run gets it even after the source session is purged.

Prompts are sandboxed Jinja templates rendered when the run is sent. Variables: `{{ schedule_name }}`, `{{ fired_at }}` (ISO 8601, in the schedule's timezone), `{{ preset }}` (the preset id), `{{ now }}` (ISO 8601, UTC) and, for a chained run, `{{ previous_schedule }}` (the source schedule's name), `{{ previous_status }}` (`handled`), `{{ previous_session_slug }}` (the source run's session slug) and `{{ previous_result }}` (the source turn's final text, at most 8000 characters); the `previous_*` variables are empty strings for any other run. An undefined variable or a syntax error fails the run with reason `prompt_invalid`; `POST /schedules/preview` with a `prompt` returns `rendered` and `variables`, or 422 `invalid_prompt` with the line.

### Versioning

`/schedules/api/v1` is additive-only: new routes, fields, query parameters and error codes may appear, and existing ones are never removed, renamed or retyped. A breaking change would be a new `/schedules/api/v2`. Clients must ignore fields they do not know. agents-web vendors `openapi.json`.

## Releases

Every green push to `main` ends with the `release` job in `.github/workflows/ci.yaml`, which needs every other job of the run, so releases after v0.1.0 are automatic:

- The agents-common `next-version` CLI computes the version from the conventional commits since the last `vX.Y.Z` git tag (every commit, branch commits behind merge commits included): a `type!:` subject or a `BREAKING CHANGE:` footer bumps major (also on 0.x), `feat` bumps minor, anything else bumps patch. It bumps from v0.1.0 below and never restarts at 0.1.0.
- The job copies the run's image `harbor.szymonrichert.pl/containers/agents-schedule:<sha7>` to the tags `X.Y.Z`, `X.Y` and `X` with `regctl image copy` (manifest only, no layer upload), then pushes git tag `vX.Y.Z` with the job token.
- When `HEAD` is already in a `vX.Y.Z` tag (a re-run, or a newer commit already released) the job skips everything after the version step. Release jobs run one at a time (concurrency group `release`); retry a failed one with "Re-run failed jobs".
- agents-helmfile must pin `X.Y.Z`, never `<sha7>`: Harbor retention prunes `<sha7>` tags within hours, semver tags survive it.
- The chart is published only from `main`, as `<version>-main.<sha7>` (`scripts/chart-version.sh`); a tag publishes no chart.

History:

- v0.1.0 (2026-10-25): tag v0.1.0 on commit 6cfa955; image `harbor.szymonrichert.pl/containers/agents-schedule:6cfa955` (sha7 6cfa955); chart `oci://harbor.szymonrichert.pl/charts/agents-schedule` version 0.1.0. Published chart versions are immutable.
