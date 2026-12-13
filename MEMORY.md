# agents-schedule memory

Lessons that outlive a session. Newest first.

## 2026-11-14 - chain watcher (tatara-trigger-chain, step 3)

- `chain.py` runs as a fourth worker task. Order in `_advance`: `ignored`/`failed` source first
  (`skipped`, even past the max wait), then expiry (`SCHED_CHAIN_MAX_WAIT_SECONDS` from the run's
  `created_at`, checked before any session read), then wait while `new`/`in-progress`, then poll.
  Why the status gate before the session read: a session that self-closes inside its first turn
  must not chain before the run is handled, and a failed or timed-out run never chains.
- Double fire has two guards in one transaction: the guarded `pending -> fired` update comes
  first (a losing concurrent pass blocks on the row lock, re-checks and updates 0 rows), then the
  inserts with `ON CONFLICT (chain_source, chain_ref, schedule_id) WHERE trigger = 'chained' DO
  NOTHING`. Postgres `ON CONFLICT ON CONSTRAINT` does not accept a unique index, so the
  inference form names the partial index's columns and predicate. A failure mid fan-out rolls
  back the status too, so the next pass retries the whole fan-out.
- A delivered run (`reuse = delivered`) chains at handled without a session read: it posted into
  a session it does not own, so that session's lifetime says nothing about the run.
- `fire_chain` checks depth once before the loop (all targets share the source's depth) and only
  NOTIFYs when a `new` run was really inserted. `_insert` takes `extra` columns (module
  constants) so chained inserts share the link snapshot SQL with scheduled and manual ones.
- The tracker now uses agents-common `RecordingClient`; `_TrackStore.finish` writes
  `result_text` (agents-common `result_text`, cap 8000) in the guarded handled update for both
  tracked and delivered runs. `TransientLog` (tracker) is the once-per-minute warning shared by
  the tracker and the chain watcher.
- The preview needs no change: `prompt_context` always fills the `previous_*` keys (empty
  strings unless the run is chained), so a template using them previews and renders.

## 2026-11-08 - If-Match on schedule PUT (preset-change-proposals B1)

- `PUT /schedules/{id}` takes an optional `If-Match: "<updated_at>"` so the orchestrator can apply schedule proposals without lost updates (plan Q15 A). The tag is the view's `updated_at` (RFC 3339, double quotes), parsed with `datetime.fromisoformat` and compared as a datetime, so `Z` and `+00:00` spellings of the same instant match. Unquoted, naive, weak (`W/`) and `*` values are 400 `bad_request`; `*` is refused because no caller needs it.
- `schedules.update(..., expected_updated_at=)` runs `SELECT updated_at ... FOR UPDATE` in the same transaction as the UPDATE (`update` opens its own transaction, a savepoint inside the route's), so a second writer with the same tag blocks on the lock, then reads the new `updated_at` and gets 412 `precondition_failed`; a plain SELECT would let both pass. A mismatch writes nothing and sends no NOTIFY. Without the header the last write wins, as before.
- The concurrency test holds the row lock from a third connection and waits on `pg_stat_activity` until both PUTs queue on it, so the race is deterministic.

## 2026-11-01 - usage quota hold (claude-usage-monitor E3)

- A 409 `usage_quota` on session create (agents-common v0.7.0 `UsageQuotaRefused`) puts the run back to `new` through `RunsStore.hold`: guarded `in-progress -> new` with `not_before = exc.retry_at(now)`, reason `usage_quota`, `attempts=0`, and `started_at`, `session_id`, `reuse` cleared (the run is unsent again; `session_slug` stays, it is fixed at first send). Why `new` and not a new status: the CHECK on `runs.status` and the api contract stay unchanged, and `in_flight` already counts `new`, so a fire during the hold is `ignored previous_running` with no extra code.
- `_PICK` skips `not_before > now` but its NOT EXISTS subquery deliberately does not look at `not_before`: a held run still blocks the newer `new` runs of its schedule (FIFO per schedule), other schedules go on. The catch sits before `OrchestratorError` and never touches `attempts`, so a refusal can neither fail the run `orchestrator_refused` nor reach `orchestrator_unavailable`.
- No timer: the dispatcher already wakes every `SCHED_POLL_SECONDS`, so a run is retried within one poll after `not_before`. `not_before` is not in the api views or `openapi.json`.

## 2026-10-31 - token-gated admin listener (superleader-crud SC1)

- The api process serves a second uvicorn app on `SCHED_ADMIN_PORT` when `SCHED_ADMIN_TOKENS_FILE` is set: the same routers as the ui app (one `_build_app`), wrapped in agents-common v0.6.0 `ServiceTokenGate` instead of `SourceAllowlist`. Off by default, so the ui deploy is unchanged. Why a second port, not a header on the first: the ui port is protected by peer CIDR behind oauth2-proxy and must keep that contract; the orchestrator relay needs bearer auth from other pods.
- Chart: `admin.enabled` mounts the tokens Secret into the api pod only and adds an `admin` container and Service port; enabling it without `admin.tokensSecret.name` fails the render.

## 2026-11-14 - in-progress cap raised to 8 in prod, cap hold logged

- The default `SCHED_MAX_IN_PROGRESS` of 3 made runs queue as `new` behind a few long in-progress
  runs. Prod (agents-helmfile `values/agents-schedule/common.yaml`) now sets 8; the code default
  stays 3.
- The dispatcher logs at INFO once per poll (`log_cap_hold`) when `new` runs wait while
  in-progress >= cap: `in_progress`, `cap`, `waiting`. Only the global cap is reported, not the
  per-schedule cap.

## 2026-11-14 - chain links (tatara-trigger-chain, step 2)

- Migration 0004 is additive: `schedule_chains` (fan-out links, cascade on both ends) and the
  runs chain columns. Nothing fires chains yet; the worker pass comes in the next step.
- Links are snapshotted into `runs.then_schedule_ids` inside the `_insert` statement itself
  (INSERT ... SELECT from `schedule_chains`), so a run's chain never changes after insert, and
  `chain_status` is `pending` only for a `new` run with links (an `ignored` run never chains).
- Cycle safety: every link write takes the advisory lock `_CHAIN_LOCK` (`chain_lock`) before
  `chain_cycle` and `set_chain`, in the PUT's own transaction, so two concurrent PUTs cannot
  each pass the check and then close a cycle together. `chain_cycle` treats the schedule's own
  stored links as replaced by the new targets.
- `Schedule.then_schedule_ids` comes from a correlated subquery in `_COLUMNS`, so `_write`
  re-reads the schedule after `set_chain` (the RETURNING of create/update predates it).
- `Run` and `Schedule` define `__hash__` on `id`: the list field breaks the generated hash and
  tests use runs as dict keys.
- RunView omits `result_text` and `previous_result` (they can be long).

## 2026-10-28 - release job (semver-image-tags-at-the-end)

- Every green main build ends with `release` (needs every other job, `contents: write`,
  concurrency group `release`, full history and tags). Why: Harbor retention pruned the deployed
  sha7 tags within hours (incident 2026-10-28; this repo's `6cfa955` among them); semver tags
  survive it. `scripts/next_version.py` and `tests/test_next_version.py` are byte-identical
  copies of agents-orchestrator's: never edit them here, change them there and copy.
- Versions bump from the hand-made v0.1.0 (on 6cfa955), never restart at 0.1.0: the base is the
  numerically highest `vX.Y.Z` reachable from HEAD. `!` or a BREAKING CHANGE footer is major
  (also on 0.x), `feat` minor, else patch, over every commit since the base (not first-parent).
  Nothing is printed when HEAD is already contained in a release tag, because concurrency
  serializes release jobs but not their order.
- Retag with `regctl image copy` (manifest only) first, lightweight git tag (checkout token,
  never `secrets.GITHUB_TOKEN`) last, so a failed run leaves no tag and a re-run repeats the
  idempotent copies.
- Retired: the `push: tags: [v*]` trigger, `chart-publish-tag` and chart-version.sh's tag mode.
  The release job owns `v*` tags, a GITHUB_TOKEN tag push starts no workflow, and the tag job's
  Chart.yaml equality check would have refused every release. Main `chart-publish` stays.

## 2026-10-25 - kind e2e two-worker failure on 814ba20 (e2e-two-worker-failure)

- Root cause: a race in the test, present since 5653502, not a product regression. The
  dispatcher claims a run (`new -> in-progress`) and only then fetches the preset, creates the
  session and posts the prompt, so an in-progress run has `message_id` null for a few ms. The
  two-worker probe completed every in-progress run, so a poll landing in that window posted
  `/_messages/None/complete` (fake log: preset GET, then the None complete, then the session
  POST of the same worker). fc99d8c passed by timing. d4f6a92 (fault isolation, proxy_headers)
  did not change the order or the api; the api log shows only 200s.
- The follow-on `Server disconnected` in the next test was the fake, not the api: control.py
  raised on `int("None")`, and uvicorn closes the connection after an exception once the 500 has
  started, so the test's next request on that keep-alive connection (port-forward 18091) got EOF.
- Rule: a test completes a turn only once the run has a `message_id`
  (`complete_sent_turns`, pinned by tests/test_e2e_helpers.py). The e2e diagnostics print every
  worker pod by label; `kubectl logs deployment/x` shows one pod only.

## 2026-10-25 - dispatcher rules (run-dispatcher)

- `schedule_disabled` ignores only `trigger = 'scheduled'` runs claimed while their schedule is
  disabled. A manual run on a disabled schedule dispatches, because design D11 allows run-now
  on a disabled schedule; ignoring it would make that call pointless (coordinator ruling).
- The dispatcher wakes on NOTIFY channel `runs_new` (`dispatcher.CHANNEL`), besides its
  `SCHED_POLL_SECONDS` sleep. The task named no channel; whoever inserts a `new` run (scheduler,
  run-now route) should notify it, else the run waits up to one poll interval.
- `session_slug`: a name with no usable `[a-z0-9]` character gets the base `schedule`, and a
  base of `orchestrator` or `orchestrator-*` is prefixed `s-`, because the orchestrator's
  `validate_slug` rejects those slugs (mirrors its `generated_slug` `p-` prefix). The slug is
  stored on the run at first send, so renaming the schedule never changes it.

## 2026-10-25 - why this component exists

agents-schedule is the time-driven sibling of agents-webhook: it turns cron schedules into agent cluster runs through the orchestrator API, keeping its own database. It consumes the agents-common library (settings, Postgres pool, migrator, guarded queue transitions, orchestrator client, run tracker) and the orchestrator service tokens issued by agents-webhook-microservice.

## 2026-10-25 - released v0.1.0

Tagged merged main commit 6cfa955 as annotated tag v0.1.0 (design D14, approval A6). CI run 40234530135: `chart-publish-tag` published chart 0.1.0 (appVersion 6cfa955); the main `images` job had published image `containers/agents-schedule:6cfa955`. Both verified from the registry. The deployment pins chart 0.1.0 and image 6cfa955.

## 2026-10-31 - prompts are Jinja templates (agents-ui-improvements B2)

- Prompts render through `agents_common.templating` (v0.5.0, sandbox, StrictUndefined). Context: `schedule_name`, `fired_at` (ISO, schedule tz), `preset` (the preset id; the dispatcher knows no preset name), `now` (ISO, UTC). No `{x}` compatibility: migration `0002_prompt_jinja.sql` rewrites stored `{schedule_name}`/`{fired_at}` to the `{{ }}` form, skipping already doubled braces so a rerun changes nothing.
- A prompt that does not render at dispatch fails the run `prompt_invalid: <message>` (no retry: it would never succeed). Create/PUT do not validate the prompt; preview does (422 `invalid_prompt`, message prefixed `line N:`).
- `POST /schedules/preview` takes optional `prompt`, `schedule_name`, `preset_id` and returns `rendered` and `variables` besides `next_fires`; render runs in a thread because common renders in a child process.
- 2026-10-31 fix: create/PUT validate the prompt (syntax and size) and answer 422 `invalid_prompt`, as agents-webhook does; undefined variables still only fail at fire time. Migration 0002 first escapes stored literal `{{`, `{%`, `{#` as `{{ '{{' }}` etc. (skipping already escaped tokens and converted placeholders, so it is idempotent), then converts the old placeholders. Escaping lengthens a prompt, so a stored prompt within a few characters of 16384 could trip the length CHECK.

## 2026-11-14 - admin-only chain route (tatara-trigger-chain step 4)

- `POST /schedules/{id}/chain` lives in `api/chain.py` and is included only by `create_admin_app`, so the ui app answers 404/405 and the orchestrator relay never lists it. It is absent from the README `### ` API headings on purpose: `test_every_route_documented` walks the ui app, and the route is documented in the admin listener paragraph instead.
- Idempotency: `fire_chain` returns nothing when `runs_chain_once` already holds, so the route then reads the existing run (`runs.get_chained`) and answers 200 instead of 202. This also covers an `ignored` `previous_running` run, which uses up the source's slot. The webhook source has no source run, so `chained_from` is NULL and depth starts at 0 (the chained run is depth 1).

## 2026-11-22 - session_overrides on schedules (S-83 step 3)

- `schedules.session_overrides jsonb NULL` (migration 0005) holds `{replicas?, start_prompt?}`; the api stores only the keys that were set (`start_prompt: ""` is kept, an empty object becomes NULL). A PUT is a full replace, so omitting it clears it. `_send` passes it as `PresetBinding.overrides` and `common_runs.dispatch(..., overrides=...)`.
- A schedule with overrides skips `_decide_reuse` and always creates a session: overrides only apply at creation, and the dream schedules need a fresh pod. agents-common's 409 adopt-by-slug path is not a gap here: the run slug embeds the run id, so it only re-finds that run's own session after a restart, never another run's running session. Pin is agents-common v0.21.0.

## 2026-11-23 - final review of session_overrides (S-83)

- PUT stays a full replace: omitting `session_overrides` clears them, like every other field; `test_schedule_overrides_round_trip` pins it. Not changed.
- Create and PUT refuse `session_overrides.replicas` above the preset's ceiling (`spec.max_replicas`, else `spec.replicas`) with 422 `replicas_over_max`. A preset spec naming neither is not checked (the orchestrator defaults apply and judge at fire time). The preset is read once at write time; a later preset edit can still fail at fire time.

## 2026-11-28 - S-99 tests, markers, complexity lint, next-version CLI

- Deleted B3 tests (53 tests): test_settings, test_chart, test_chart_ingress, test_next_version, and the config/structure parts of test_ci_workflow and test_readme_api. Kept the chart-version.sh script test (now tests/test_chart_version_script.py) and the openapi snapshot test (tests/test_openapi.py).
- Markers unit, integration, e2e, live, critical registered with `--strict-markers`. Critical: dispatcher, scheduler, tracker, migrations (cron firing, run tracking, orchestrator dispatch, schema). `mise run test:critical` and CI job `test-critical` run them.
- Ruff adds C90, PLR0911/0912/0915, RET, ERA (max-complexity 10); baseline is one noqa on `dispatcher._send`.
- The release job calls the `next-version` console script of agents-common v0.23.0 through pipx; scripts/next_version.py is gone. The chart render task test:chart is gone, lint:chart stays.

## 2026-11-30 - full entrypoint overrides on schedules (S-128 step 4)

- `session_overrides` keeps its name but takes the orchestrator's whole whitelist (replicas, max_replicas, start_prompt, start_prompt_append, model, effort, usage_quota, resources) with extra forbid at every level, so smuggled keys are a 422 here, never dropped. The values are judged by the orchestrator, not duplicated here: `_check_replicas` is gone, save calls `check_overrides` with the writer and maps `OverridesRefused` to the same status and code.
- Writer comes from the listener, not the request: `create_admin_app` (bearer tokens, reached only through the orchestrator relay) is `agent`, `create_app` (ui allowlist) is `user`; stored in `schedules.session_overrides_by` (migration 0006, NULL when no overrides). Every PUT re-checks and rewrites it, so an agent's full-replace PUT is an agent write and the last writer wins. The view does not expose it.
- A fire builds `Entrypoint(cron, schedule id, overrides, written_by)`. A refused create (preset tightened after save) is finished failed by agents-common `dispatch` with "<code>: <message>"; the dispatcher only logs it, so it is neither finished twice nor retried.
- Pin is the agents-common branch feat/s128-entrypoint-overrides until v1.0.0 is released (swap before merge).
- 2026-11-30 (S-128 review fixes): migration 0006 backfills `session_overrides_by='user'` for legacy
  overrides (they were sent as manual overrides, judged as user; 'agent' would 403 privileged
  presets) and adds a CHECK that overrides and writer are both NULL or both set, so the dispatcher
  has no silent drop path. PUT re-checks overrides (as the current writer, which is then stamped)
  only when overrides or preset_id changed; unchanged keeps the stored writer and skips the check,
  so disable/rename works after a preset is tightened and an agent's unrelated edit cannot take over
  user-written overrides. Nested empties (usage_quota {}, empty resources maps) are dropped; nothing
  left stores NULL/NULL. With overrides set only check_overrides is called (its NotFound is
  unknown_preset); get_preset runs only when there are none.

## 2026-12-06 - not_before in RunView, PATCH /schedules/{id} (S-179 step 2)

- `not_before` is exposed on RunView under the column name; it is never cleared on claim, so a held-then-run run keeps a past value (documented). Callers read it to know a held run resumes by itself.
- PATCH is an RFC 7396 merge onto the stored schedule (SchedulePatch model, every field optional, extra forbid), validated as ScheduleIn and written through `_write`, so If-Match and errors match PUT. `_write(skip_unchanged_preset=True)` skips the preset check when preset_id and session_overrides equal the stored ones, so an orphaned schedule can be disabled. PUT keeps the check (noted, not changed).

## 2026-12-12 - mcp_servers session override (S-366 D3)

- `SessionOverrides.mcp_servers` mirrors the orchestrator contract (max 8, name pattern, `any-mcp` and `ccw` reserved, stdio or http/sse union, extra forbid). Values (`${NAME}` refs) are judged by the orchestrator, not here. The dispatcher passes the stored dict through as the entrypoint overrides unchanged.
- 2026-12-12 (S-366 D3, D-1596 "Only humans add MCP servers; an owner-approved proposal counts as human"): the admin listener stamps a write `user` when it carries `X-Orch-Written-By: user`. Why: the orchestrator applies an approved schedule proposal through this listener as the proposer session, so without a marker its `mcp_servers` would be judged agent-written and refused. Safe because the admin listener is service-token gated and the orchestrator relay never forwards inbound headers, so an agent cannot set it; the orchestrator sends it only on the review PUT. The refusal itself lives in the orchestrator (overrides check on save, entrypoint merge on fire).
- 2026-12-13 (S-366 review): the `X-Orch-Written-By: user` header counts as user only when the stored overrides are empty or user-written. Why: the approved proposal is a merge patch and the PUT carries the full merged overrides, so stamping all of it user would launder fields an agent wrote earlier that the owner never saw past the privileged/tighter checks. Otherwise the write is judged as agent (an mcp_servers patch over agent-written overrides is refused).
