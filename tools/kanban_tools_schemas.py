"""Tool schemas for tools.kanban_tools (model-facing; strings are byte-frozen)."""
from __future__ import annotations

from typing import Any

from hermes_cli.kanban_workflow import ARCHIVED, DEFAULT_WORKFLOW

KANBAN_LIST_DEFAULT_LIMIT = 50
KANBAN_LIST_MAX_LIMIT = 200

_DESC_TASK_ID_DEFAULT = (
    "Task id. If omitted, defaults to HERMES_KANBAN_TASK from the env — the "
    "task the dispatcher spawned you to work on. That default only exists for "
    "a dispatcher-spawned worker; any other caller has no default and must "
    "pass an explicit task_id (use kanban_list to discover ids)."
)

_DESC_BOARD = (
    "Kanban board slug to target. When omitted, the call resolves the "
    "active board the usual way: HERMES_KANBAN_DB env → "
    "HERMES_KANBAN_BOARD env → the 'current' symlink under the kanban "
    "home → 'default'. Pass an explicit slug only when the caller (e.g. "
    "a Telegram routing layer) needs to override the env-pinned active "
    "board for this one call."
)


def _prop(type_: str, description: str) -> dict[str, str]:
    return {"type": type_, "description": description}


def _board_schema_prop() -> dict[str, str]:
    """Schema fragment for the optional ``board`` parameter (one place to tweak)."""
    return _prop("string", _DESC_BOARD)

_LIFECYCLE_CONTRACT_SCHEMA = {
    "oneOf": [
        {
            "type": "object",
            "additionalProperties": False,
            "properties": {"kind": {"type": "string", "enum": ["general"]}},
            "required": ["kind"],
        },
        {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "kind": {"type": "string", "enum": ["code"]},
                "review_mode": {"type": "string", "enum": ["same_card", "separate_card"]},
                "reviewer": {"type": "string"},
                "validation_required": {"type": "boolean"},
            },
            "required": ["kind", "review_mode", "reviewer", "validation_required"],
        },
        {
            "type": "object",
            "additionalProperties": False,
            "properties": {
                "kind": {"type": "string", "enum": ["review", "validation"]},
                "candidate_task_id": {"type": "string"},
            },
            "required": ["kind", "candidate_task_id"],
        },
    ],
}


def _schema(name: str, description: str, properties: dict[str, Any], required: list[str]) -> dict[str, Any]:
    """Build a tool schema; every kanban tool takes an optional trailing ``board``."""
    return {
        "name": name,
        "description": description,
        "parameters": {
            "type": "object",
            "properties": {**properties, "board": _board_schema_prop()},
            "required": required,
        },
    }


KANBAN_SHOW_SCHEMA = _schema(
    "kanban_show",
    (
        "Read a task's full state: body, assignee, parent handoffs, attempts, comments. "
        "It also carries the title and recent events. Use this to (re)orient yourself before "
        "starting work, especially on retries. The response includes a "
        "pre-formatted ``worker_context`` string suitable for inclusion "
        "verbatim in your reasoning. Outside a dispatcher-spawned worker "
        "there is no default task: a bare call returns a pointer to "
        "``kanban_list`` instead of task state. These legacy promises apply "
        "when section is omitted. Opt in with section for read-only structured "
        "evidence pages (at most 32768 UTF-8 bytes), without worker_context. "
        "Follow every continuation object as kanban_show arguments, including "
        "deferred entries/rows, until next_offset/next_after is null. Keep one "
        "snapshot across sections of this task; stale_snapshot means restart "
        "the evidence set. Tokens establish consistency, not permission. "
        "dispatch_guard is evaluated_at reporting, not claim-time authorization."
    ),
    {
        "task_id": _prop("string", _DESC_TASK_ID_DEFAULT),
        "section": {
            "type": "string",
            "enum": [
                "task", "lifecycle", "effective_goal", "provenance", "dependencies",
                "dispatch_guard", "parents", "children", "comments", "events",
                "runs", "active_handoff",
            ],
            "description": "Select bounded mode. All other pagination arguments require section.",
        },
        "after": {
            "type": "integer", "minimum": 0, "default": 0,
            "description": "Exclusive stable row-id cursor for comments/events/runs only; mutually exclusive with item.",
        },
        "item": {
            "type": "integer", "minimum": 1,
            "description": "Drill into this task's comment/event/run id. Requires snapshot; cannot accompany after.",
        },
        "pointer": {
            "type": "string", "default": "",
            "description": "RFC 6901 pointer relative to the section or selected item (max 64 segments); nonempty requires snapshot.",
        },
        "offset": {
            "type": "integer", "minimum": 0, "default": 0,
            "description": "Raw stored Unicode-codepoint offset in strings, entry offset in objects/arrays; positive requires snapshot. Secret boundaries can move the reported string start backwards.",
        },
        "limit": {
            "type": "integer", "minimum": 1, "maximum": 200, "default": 20,
            "description": "Maximum rows or entries per page.",
        },
        "chars": {
            "type": "integer", "minimum": 1, "maximum": 8192, "default": 4096,
            "description": "Requested raw string codepoints per chunk; whole-secret boundaries may expand the slice, while the JSON envelope bound may reduce it. Follow next_offset, not rendered text length.",
        },
        "snapshot": {
            "type": "string",
            "description": "Opaque token from an earlier bounded call for this task/board. Required for after>0, offset>0, nonempty pointer, or item; reuse across sections.",
        },
    },
    [],
)

KANBAN_LIST_SCHEMA = _schema(
    "kanban_list",
    (
        "List Kanban task summaries so an orchestrator can discover work to route. Supports the same core filters as the CLI: assignee, "
        "status, tenant, include_archived, and limit. Returns compact rows "
        "with ids, title, status, assignee, priority, parent/child ids, and "
        "counts. Bounded, with truncation "
        "metadata. Also recomputes ready tasks before listing, matching the "
        "CLI. Orchestrator-only — dispatcher-spawned task workers never see "
        "this tool."
    ),
    {
        "assignee": _prop("string", "Optional assignee/profile filter."),
        "status": {
            "type": "string",
            "enum": [*DEFAULT_WORKFLOW.keys(), ARCHIVED],
            "description": "Optional task status filter.",
        },
        "tenant": _prop("string", "Optional tenant/project namespace filter."),
        "include_archived": {**_prop("boolean", "Include archived tasks."), "default": False},
        "limit": {**_prop("integer", "Optional maximum rows to return."),
                  "default": KANBAN_LIST_DEFAULT_LIMIT, "maximum": KANBAN_LIST_MAX_LIMIT},
    },
    [],
)

KANBAN_COMPLETE_SCHEMA = _schema(
    "kanban_complete",
    (
        "Mark your current task done with a structured handoff for others. Prefer ``summary`` for a "
        "human-readable 1-3 sentence description of what you did; put "
        "machine-readable facts in ``metadata`` (changed_files, "
        "tests_run, decisions, findings, etc). For a ``kind=code`` "
        "implementation task, ``metadata`` MUST contain direct string "
        "fields ``base_sha`` and ``head_sha`` for the immutable base and "
        "resulting commits; the completion contract verifies them against "
        "the assigned workspace. Include ``changed_files`` and other "
        "machine-readable facts in the same metadata object. At least one "
        "of ``summary`` or ``result`` is required. If you created new "
        "tasks via ``kanban_create`` during this run, list their ids "
        "in ``created_cards`` — the kernel verifies them so phantom "
        "references are caught before they leak into downstream "
        "automation. If you produced deliverable files (charts, PDFs, "
        "spreadsheets, generated images), list their absolute paths "
        "in ``artifacts`` — the gateway notifier will upload them as "
        "native attachments to the human who subscribed to the task, "
        "so the deliverable lands in their chat alongside the summary "
        "instead of being a path they have to fetch by hand."
    ),
    {
        "task_id": _prop("string", _DESC_TASK_ID_DEFAULT),
        "summary": _prop("string", (
                "Human-readable handoff, 1-3 sentences. Appears in "
                "Run History on the dashboard and in downstream "
                "workers' context."
        )),
        "metadata": {
            "type": "object",
            "description": (
                "Structured facts about this attempt, surfaced to "
                "downstream workers alongside ``summary``. For code "
                "implementation completion, put the immutable ``base_sha`` "
                "and ``head_sha`` directly in this object; both are "
                "required."
            ),
            "properties": {
                "base_sha": {
                    "type": "string",
                    "description": "Immutable base commit for the implementation handoff.",
                },
                "head_sha": {
                    "type": "string",
                    "description": "Resulting commit at the assigned workspace branch tip.",
                },
                "changed_files": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Files changed between base_sha and head_sha.",
                },
            },
            "additionalProperties": True,
        },
        "result": _prop("string", (
                "Short result log line (legacy field, maps to "
                "task.result). Use ``summary`` instead when "
                "possible; this exists for compatibility with "
                "callers that still set --result on the CLI."
        )),
        "verdict": {
            "type": "string",
            "enum": ["APPROVE", "REQUEST_CHANGES", "PASS", "FAIL"],
            "description": (
                "Typed lifecycle verdict. Review cards accept APPROVE or "
                "REQUEST_CHANGES; validation cards accept PASS or FAIL. "
                "Omit for implementation/general completion."
            ),
        },
        "created_cards": {
            "type": "array",
            "items": {"type": "string"},
            "description": (
                "Optional structured manifest of task ids you "
                "created via ``kanban_create`` during this run. "
                "The kernel verifies each id exists and was "
                "created by this worker's profile; any phantom "
                "id blocks the completion with an error listing "
                "what went wrong (auditable in the task's events). "
                "Only list ids you got back from a successful "
                "``kanban_create`` call — do not invent or "
                "remember ids from prose. Omit the field if you "
                "did not create any cards."
            ),
        },
        "artifacts": {
            "type": "array",
            "items": {"type": "string"},
            "description": (
                "Optional list of absolute paths to deliverable "
                "files you produced during this run — generated "
                "charts, PDFs, spreadsheets, images, archives. "
                "Examples: [\"~/.hermes/cache/scratch/q3-revenue.png\", "
                "\"~/.hermes/cache/scratch/report.pdf\"]. The gateway notifier "
                "uploads each path as a native attachment to the "
                "subscribed chat (images embed inline, everything "
                "else uploads as a file) so the deliverable "
                "lands with the completion notification. Skip "
                "intermediate scratch files and references that "
                "are not the deliverable. The path must exist "
                "on disk at completion. Files inside a managed scratch "
                "workspace are copied to durable task attachments before "
                "cleanup; a missing declared scratch artifact keeps the "
                "task in-flight so you can fix the path and retry."
            ),
        },
    },
    [],
)

KANBAN_BLOCK_SCHEMA = _schema(
    "kanban_block",
    (
        "Stop work on this task and route it according to WHY you're stuck. "
        "Set ``kind`` to say which: 'dependency' (waiting on another task — "
        "goes to todo and auto-resumes when that task finishes, no human "
        "needed), 'needs_input' (you need a human decision/answer), "
        "'capability' (a hard wall: no access, missing credentials, an action "
        "no agent can do), or 'transient' (a flaky failure that may clear). "
        "``reason`` is shown to the human on the board. If a task keeps "
        "getting unblocked and re-blocked for the same reason, it is "
        "auto-escalated to triage, except explicit review quarantine stays blocked. "
        "Use quarantine_review with expected_version to park one unclaimed REVIEW "
        "whose immutable parent handoff cannot start, with kind='capability'. "
        "Quarantine creates no run or verdict, authorizes no new candidate, and "
        "does not release validation. Use for genuine blockers only — don't "
        "block on things you can resolve yourself."
    ),
    {
        "task_id": _prop("string", _DESC_TASK_ID_DEFAULT),
        "reason": _prop("string", (
                "What you need answered or what stopped you, in one or "
                "two sentences. Don't paste the whole conversation; the "
                "human has the board and can ask follow-ups via comments."
        )),
        "kind": {
            "type": "string",
            "enum": ["dependency", "needs_input", "capability", "transient"],
            "description": (
                "Why you're blocked. 'dependency' waits in todo and "
                "resumes automatically when an incomplete parent finishes; "
                "if no parent is open it is recorded as needs_input instead. "
                "The others surface to a human. Omit only if none apply."
            ),
        },
        "quarantine_review": _prop("boolean", (
            "Explicitly quarantine one unclaimed REVIEW with a current handoff refusal. "
            "Requires kind='capability', a nonempty reason, and expected_version."
        )),
        "expected_version": {
            "type": "integer",
            "minimum": 1,
            "description": "Observed task version, required only with quarantine_review=true.",
        },
    },
    ["reason"],
)

KANBAN_SCHEDULE_SCHEMA = _schema(
    "kanban_schedule",
    (
        "Park your task as 'scheduled' while it waits for a time or external event. This ends the current run and makes the "
        "task non-dispatchable. With an ``until`` deadline (or a "
        "``SCHEDULED_UNTIL=<ISO8601>`` marker in ``reason``) the dispatcher "
        "wakes it automatically once the deadline passes; without one "
        "(an event-park) an orchestrator must unblock it. A marker or "
        "``until`` that cannot be read is refused instead of parked."
    ),
    {
        "task_id": _prop("string", _DESC_TASK_ID_DEFAULT),
        "reason": _prop("string", (
            "Optional reason or machine-readable wake-up marker recorded on "
            "the completed run and scheduled event."
        )),
        "until": _prop("string", (
            "Optional ISO8601 wake deadline, e.g. 2026-10-14T09:30:00+03:00; "
            "a stamp without an offset is in the configured Hermes timezone."
        )),
    },
    [],
)


KANBAN_REQUEST_REVIEW_SCHEMA = _schema(
    "kanban_request_review",
    (
        "Hand a finished, self-verified task to a human or reviewer before it is done. Moves the task to the 'review' "
        "column and notifies the subscriber. Unlike ``kanban_block`` this is "
        "NOT a blocker — it never counts toward unblock-loop detection, so a "
        "task can cycle through review across follow-ups without ever being "
        "falsely escalated to triage. Use this instead of blocking with a "
        "free-form 'review-required:' reason."
    ),
    {
        "task_id": _prop("string", _DESC_TASK_ID_DEFAULT),
        "summary": _prop("string", (
                "What was implemented and how it was verified, in one or "
                "two sentences — shown to the reviewer. Don't paste "
                "the whole diff; the reviewer has the board and the PR."
        )),
        "reviewer": _prop("string", (
                "Optional reviewer profile. When provided, the task is "
                "reassigned to that profile before review dispatch."
        )),
        "metadata": {
            "type": "object",
            "description": (
                "Optional structured handoff facts for the reviewer, such "
                "as changed_files, tests_run, commit, or decisions. For "
                "``kind=code`` implementation work, put the immutable "
                "``base_sha`` and ``head_sha`` directly in this object."
            ),
            "properties": {
                "base_sha": {
                    "type": "string",
                    "description": "Immutable base commit for the implementation handoff.",
                },
                "head_sha": {
                    "type": "string",
                    "description": "Resulting commit at the assigned workspace branch tip.",
                },
            },
            "additionalProperties": True,
        },
        "artifacts": {
            "type": "array",
            "items": {"type": "string"},
            "description": (
                "Optional list of absolute paths to deliverable "
                "files this handoff names — generated charts, "
                "PDFs, spreadsheets, images, archives. Examples: "
                "['~/.hermes/cache/scratch/q3-revenue.png', '~/.hermes/cache/scratch/report.pdf']. "
                "A review handoff is the last implementer "
                "transition, so the kernel copies these into the "
                "task's durable attachments before the reviewer's "
                "completion cleans the scratch workspace up, and "
                "the gateway notifier uploads them as native "
                "attachments to the subscribed chat. A missing "
                "declared scratch artifact keeps the task in place "
                "so you can fix the path and retry."
            ),
        },
    },
    ["summary"],
)

KANBAN_REQUEST_CHANGES_SCHEMA = _schema(
    "kanban_request_changes",
    (
        "Reviewer verdict: send the task back to its implementer with required changes. This closes the review "
        "run, reapplies parent dependency gating, and requeues the task without "
        "using block-loop accounting. Only use from a task claimed from the "
        "review column; use kanban_block only for a genuine external blocker."
    ),
    {
        "task_id": _prop("string", _DESC_TASK_ID_DEFAULT),
        "reason": _prop("string", (
                "Specific, actionable changes the implementer must make "
                "before requesting another review."
        )),
        "metadata": _prop(
            "object",
            "Optional structured evidence for the REQUEST_CHANGES verdict.",
        ),
    },
    ["reason"],
)

KANBAN_HEARTBEAT_SCHEMA = _schema(
    "kanban_heartbeat",
    (
        "Signal you're still alive during a long operation (training, encoding, crawls). Call every few minutes so "
        "humans see liveness separately from PID checks. Pure side "
        "effect — no work changes."
    ),
    {
        "task_id": _prop("string", _DESC_TASK_ID_DEFAULT),
        "note": _prop("string", (
                "Optional short note describing current progress. "
                "Shown in the event log."
        )),
    },
    [],
)

KANBAN_COMMENT_SCHEMA = _schema(
    "kanban_comment",
    (
        "Append a comment to a task's thread. Use for durable notes "
        "that should outlive this run (questions for the next worker, "
        "partial findings, rationale). Ephemeral reasoning doesn't "
        "belong here — use your normal response instead."
    ),
    {
        "task_id": _prop("string", (
                "Task id. Required (may be your own task or "
                "another's — comment threads are per-task). Outside a "
                "dispatcher-spawned worker there is no default; use "
                "kanban_list to discover ids."
        )),
        "body": _prop("string", "Markdown-supported comment body."),
    },
    ["task_id", "body"],
)

KANBAN_ATTACH_SCHEMA = _schema(
    "kanban_attach",
    (
        "Attach a file to a task by passing its bytes inline (base64). "
        "Use for genuine file artifacts the next worker or a human should "
        "be able to download — generated reports, images, exports. The "
        "file is stored as a real attachment (not a comment link) under "
        "the task's attachments dir, capped at 25 MB. Prefer "
        "kanban_attach_url when you only have a URL."
    ),
    {
        "task_id": _prop("string", _DESC_TASK_ID_DEFAULT),
        "filename": _prop("string", (
                "File name to store it under (e.g. 'report.pdf'). "
                "Directory components are stripped; only the leaf is kept."
        )),
        "content_base64": {
            "type": "string",
            "description": "The file contents, base64-encoded. Max 25 MB decoded.",
        },
        "content_type": _prop("string", "Optional MIME type (e.g. 'application/pdf')."),
    },
    ["filename", "content_base64"],
)

KANBAN_ATTACH_URL_SCHEMA = _schema(
    "kanban_attach_url",
    (
        "Attach a file to a task by URL (Hermes downloads it server-side, max 25 MB). Use when "
        "you have a link rather than the bytes. Only http/https URLs are "
        "accepted."
    ),
    {
        "task_id": _prop("string", _DESC_TASK_ID_DEFAULT),
        "url": _prop("string", "http(s) URL to fetch and store."),
        "filename": _prop("string", (
                "Optional name to store it under. Defaults to the URL "
                "path's leaf component."
        )),
        "content_type": _prop("string", (
                "Optional MIME type override. Defaults to the "
                "Content-Type the server returns."
        )),
    },
    ["url"],
)

KANBAN_ATTACHMENTS_SCHEMA = _schema(
    "kanban_attachments",
    (
        "List a task's attached files, with the absolute on-disk path you can read. "
        "Rows carry id, filename, content_type, size and uploader."
    ),
    {
        "task_id": _prop("string", _DESC_TASK_ID_DEFAULT),
    },
    [],
)

KANBAN_CREATE_SCHEMA = _schema(
    "kanban_create",
    (
        "Create a kanban task, optionally a child of the current one (via ``parents``). Used by "
        "orchestrator workers to fan out — decompose work into child "
        "tasks with specific assignees, link them into a pipeline, "
        "then complete your own task. The dispatcher picks up the new "
        "tasks on its next tick and spawns the assigned profiles."
    ),
    {
        "title": _prop("string", "Short task title (required)."),
        "assignee": _prop("string", (
                "Profile name that should execute this task "
                "(e.g. 'researcher-a', 'reviewer', 'writer'). "
                "Required — tasks without an assignee are never "
                "dispatched."
        )),
        "body": _prop("string", (
                "Opening post: full spec, acceptance criteria, "
                "links. The assigned worker reads this as part of "
                "its context."
        )),
        "parents": {
            "type": "array",
            "items": {"type": "string"},
            "description": (
                "Parent task ids. The new task stays in 'todo' "
                "until every parent reaches 'done'; then it "
                "auto-promotes to 'ready'. Typical fan-in: list "
                "all the researcher task ids when creating a "
                "synthesizer task."
            ),
        },
        "tenant": _prop("string", (
                "Optional namespace for multi-project isolation. "
                "Defaults to HERMES_TENANT env if set."
        )),
        "priority": _prop("integer", (
                "Dispatcher tiebreaker. Higher = picked sooner "
                "when multiple ready tasks share an assignee."
        )),
        "workspace_kind": {
            "type": "string",
            "enum": ["scratch", "dir", "worktree"],
            "description": (
                "Workspace flavor: 'scratch' (fresh tmp dir, "
                "default), 'dir' (shared directory, requires "
                "absolute workspace_path), 'worktree' (git worktree)."
            ),
        },
        "workspace_path": _prop("string", (
                "Absolute path for 'dir' or 'worktree' workspace. "
                "Relative paths are rejected at dispatch."
        )),
        "project": _prop("string", (
                "Optional project id or slug to link the task to. When "
                "set, the task becomes a git worktree under the project's "
                "primary repo with a deterministic branch (project slug + "
                "task id), instead of a random branch."
        )),
        "triage": _prop("boolean", (
                "If true, task lands in 'triage' instead of 'todo' "
                "— a specifier profile is expected to flesh out "
                "the body before work starts."
        )),
        "idempotency_key": _prop("string", (
                "If a non-archived task with this key already "
                "exists, return that task's id instead of creating "
                "a duplicate. Useful for retry-safe automation."
        )),
        "max_runtime_seconds": _prop("integer", (
                "Per-task runtime cap. When exceeded, the "
                "dispatcher SIGTERMs the worker and re-queues the "
                "task with outcome='timed_out'."
        )),
        "initial_status": {
            "type": "string",
            "enum": ["running", "blocked"],
            "description": (
                "Initial card status. Use 'blocked' for tasks that "
                "require immediate human ops (R3 gate) to skip the "
                "brief running-to-blocked transition. 'running' "
                "preserves the usual dispatch path."
            ),
            "default": "running",
        },
        "skills": {
            "type": "array",
            "items": {"type": "string"},
            "description": (
                "Skill names to force-load into the dispatched "
                "worker. The kanban lifecycle is already injected "
                "automatically; use this to pin a task to a specialist "
                "context — e.g. ['translation'] for a translation "
                "task, ['github-code-review'] for a reviewer task. "
                "The names must match skills installed on the "
                "assignee's profile."
            ),
        },
        "goal_mode": {**_prop("boolean", (
                "Run the dispatched worker in a goal loop. When true, "
                "after each turn an auxiliary judge checks the worker's "
                "response against this card's title/body; if the work "
                "isn't done and budget remains, the worker keeps going "
                "in the same session until the judge agrees it's "
                "complete (or the goal-turn budget is exhausted, which "
                "blocks the task for human review). Use this for "
                "open-ended cards where one shot rarely finishes the "
                "work. When false, the worker is a classic single-shot worker."
        )), "default": False},
        "completion_contract": {**_prop("string", (
            "Declare at creation: local-only, OWNER/REPO for PR publication, or an exact GitHub PR URL. "
            "PR tasks cannot complete until repository-required exact-head CI passes. On publication pass metadata.published_pr."
        )), "default": "local-only"},
        "goal_max_turns": _prop("integer", (
                "Turn budget for goal_mode workers. Caps how many "
                "continuation turns the worker may take before the task "
                "is blocked for review. Ignored unless goal_mode is "
                "true. Defaults to the goal-engine default (250)."
        )),
        "model": _prop("string", (
                "Pin the dispatched worker to this model instead of "
                "the assignee profile's configured model. Use the "
                "exact model name the target provider expects. Omit "
                "to use the profile default."
        )),
        "provider": _prop("string", (
                "Provider the 'model' belongs to (e.g. 'openrouter', "
                "'anthropic', 'nous'). Set this whenever the model "
                "is not from the assignee profile's configured "
                "provider — a model name alone is resolved against "
                "the profile's provider and will fail if it belongs "
                "to a different one. Requires 'model'."
        )),
        "reasoning_effort": _prop("string", (
                "Pin the dispatched worker's reasoning depth instead of the "
                "assignee profile's (or the model's) own setting: 'none' "
                "(thinking off), 'minimal', 'low', 'medium', 'high', 'xhigh', "
                "'max' or 'ultra', case-insensitive. Independent of "
                "'model'/'provider'. Omit to inherit the profile's effort."
        )),
        "lifecycle_contract": {
            **_LIFECYCLE_CONTRACT_SCHEMA,
            "description": (
                "Explicit lifecycle classification. New tasks default to "
                "{\"kind\":\"general\"}; review and validation cards must "
                "name their candidate task."
            ),
        },
    },
    ["title", "assignee"],
)

KANBAN_UPDATE_SCHEMA = _schema(
    "kanban_update",
    (
        "Atomically revise an existing task with optimistic concurrency. "
        "Requires the current expected_version and a reason; stale versions "
        "are rejected without mutation. Title, body, or goal_mode changes "
        "create an immutable effective-goal revision. Supported transitions: "
        "'triage_to_ready' lands in 'todo' while parents remain open and "
        "'ready' once parent gating is satisfied; 'continue_existing_pr' is the "
        "explicit operator authorization to keep repairing/reviewing the GitHub "
        "PR URLs already recorded on the card instead of opening a replacement, "
        "and accepts only an unclaimed triage/todo/ready card. Orchestrator-only; "
        "a claimed worker is never silently cancelled."
    ),
    {
        "task_id": _prop("string", "Task to revise."),
        "title": _prop("string", "Replacement title; omit to leave unchanged."),
        "body": _prop("string", "Replacement goal/spec body; omit to leave unchanged."),
        "assignee": _prop("string", "Replacement profile; empty clears the assignee."),
        "model": _prop("string", "Replacement model override; empty clears it."),
        "provider": _prop("string", "Provider for the model; empty clears it."),
        "reasoning_effort": _prop("string", (
            "Replacement reasoning depth for the next dispatch: 'none' "
            "(thinking off), 'minimal', 'low', 'medium', 'high', 'xhigh', "
            "'max' or 'ultra'. This is a real level, not a clear; use "
            "'clear_reasoning_effort' to drop the pin. Omit to leave it "
            "unchanged."
        )),
        "clear_reasoning_effort": _prop("boolean", (
            "Drop the task's reasoning-effort pin so the worker inherits the "
            "assignee profile's effort. Takes precedence over "
            "'reasoning_effort'."
        )),
        "goal_mode": _prop("boolean", "Enable or disable goal-mode execution."),
        "lifecycle_contract": {
            **_LIFECYCLE_CONTRACT_SCHEMA,
            "description": (
                "Bind a lifecycle contract only on a historical unclassified "
                "task; classification is immutable after binding. New tasks "
                "must receive their lifecycle classification at creation."
            ),
        },
        "expected_version": _prop(
            "integer", "Current task version required for the CAS update."
        ),
        "reason": _prop("string", "Human-readable reason for the correction."),
        "authorized_pr_urls": {
            "type": "array",
            "items": {"type": "string"},
            "description": (
                "The GitHub PR URLs this update authorizes, exactly as recorded "
                "on the task. Required with transition 'continue_existing_pr' so "
                "a URL added after the operator read the card cannot be "
                "authorized silently; the transition refuses a set that no "
                "longer matches the task's recorded URLs."
            ),
        },
        "transition": {
            "type": "string",
            "enum": ["triage_to_ready", "continue_existing_pr"],
            "description": (
                "Optional requeue transition. 'triage_to_ready' promotes a "
                "triage card. 'continue_existing_pr' acknowledges the PR URLs "
                "already recorded on the card as operator-authorized work to "
                "continue, granting dispatch past the active_pr respawn guard; "
                "it requires the user's explicit authorization and never opens "
                "a replacement PR."
            ),
        },
    },
    ["task_id", "expected_version", "reason"],
)
KANBAN_UNBLOCK_SCHEMA = _schema(
    "kanban_unblock",
    (
        "Unblock a Kanban task. It moves to ready when all parents are done, "
        "or todo while any parent remains open. Orchestrator-only — only "
        "profiles with the kanban toolset can unblock routed work; "
        "dispatcher-spawned task workers never see this tool."
    ),
    {
        "task_id": _prop("string", "Blocked task id to move to ready or parent-gated todo."),
        "expected_version": _prop(
            "integer",
            "Recovery fence: require this current task version. The call refuses a "
            "stale version or any surviving claim instead of reclaiming ownership, "
            "and changes nothing when it refuses. Omit for the ordinary unblock.",
        ),
        "reason": _prop(
            "string",
            "Why this fenced recovery is happening. Recorded as an `UNBLOCK: <reason>` "
            "comment under your persisted identity, and only once the transition lands. "
            "Requires expected_version; the ordinary unblock writes no comment.",
        ),
    },
    ["task_id"],
)

KANBAN_LINK_SCHEMA = _schema(
    "kanban_link",
    (
        "Add a parent→child dependency edge after both tasks already "
        "exist. The child cannot promote until its typed requirement is "
        "satisfied; cycles, self-links, and weakened lifecycle edges are rejected. "
        "A running child is rejected unless the active owning worker is linking "
        "its own card for a dependency handoff."
    ),
    {
        "parent_id": {"type": "string", "description": "Parent task id."},
        "child_id": {"type": "string", "description": "Child task id."},
        "requirement": {
            "type": "string",
            "enum": ["phase_finished", "review_approved", "validation_passed"],
            "description": "Typed edge requirement; omit to infer the only legal requirement.",
        },
        "expected_parent_version": _prop(
            "integer", "Required with expected_child_version when rebinding an edge."
        ),
        "expected_child_version": _prop(
            "integer", "Required with expected_parent_version when rebinding an edge."
        ),
        "reason": _prop("string", "Required when rebinding an existing edge."),
    },
    ["parent_id", "child_id"],
)


KANBAN_UNLINK_SCHEMA = _schema(
    "kanban_unlink",
    (
        "Repair an existing board by removing one invalid dependency edge. "
        "Orchestrator-only; requires explicit board scope, current versions, and an audit reason."
    ),
    {
        "board": _prop("string", "Explicit board slug."),
        "parent_id": _prop("string", "Parent task id."),
        "child_id": _prop("string", "Child task id."),
        "expected_parent_version": _prop("integer", "Current parent version."),
        "expected_child_version": _prop("integer", "Current child version."),
        "reason": _prop("string", "Why this graph repair is required."),
    },
    [
        "board",
        "parent_id",
        "child_id",
        "expected_parent_version",
        "expected_child_version",
        "reason",
    ],
)

KANBAN_ARCHIVE_SCHEMA = _schema(
    "kanban_archive",
    (
        "Archive one detached invalid task without falsely completing it. "
        "Orchestrator-only; requires explicit board scope, current version, and an audit reason."
    ),
    {
        "board": _prop("string", "Explicit board slug."),
        "task_id": _prop("string", "Detached task id."),
        "expected_version": _prop("integer", "Current task version."),
        "reason": _prop("string", "Why the task is being retired."),
    },
    ["board", "task_id", "expected_version", "reason"],
)

KANBAN_REQUEUE_HANDOFF_SCHEMA = _schema(
    "kanban_requeue_handoff",
    (
        "Requeue a completed legacy implementation that lacks an immutable head_sha. "
        "Preserves history and gates dependents until evidence-complete recompletion."
    ),
    {
        "board": _prop("string", "Explicit board slug."),
        "task_id": _prop("string", "Completed legacy task id."),
        "expected_version": _prop("integer", "Current task version."),
        "reason": _prop("string", "Why legacy recovery is required."),
        "base_sha": _prop(
            "string", "Historical base commit when not already recorded."
        ),
        "branch_name": _prop(
            "string", "Historical task branch when not already recorded."
        ),
        "workspace_path": _prop(
            "string", "Historical task worktree when not already recorded."
        ),
        "patch_artifact": _prop("string", "Historical patch path when available."),
        "patch_sha256": _prop("string", "Expected SHA-256 for the historical patch."),
    },
    ["board", "task_id", "expected_version", "reason"],
)


KANBAN_REWORK_REVIEW_SCHEMA = _schema(
    "kanban_rework_review",
    (
        "Reopen a typed implementation after REQUEST_CHANGES or FAIL. "
        "Rework is atomic. Same-card review uses the implementation "
        "card; separate-card review requires explicit reviewer/tester cards. "
        "Preserves cards, edges, runs, comments, goal history, and old "
        "handoffs while invalidating stale scheduling. Orchestrator-only."
    ),
    {
        "board": _prop("string", "Explicit board slug."),
        "implementation_id": _prop("string", "Implementation code task id."),
        "reviewer_id": _prop(
            "string",
            "Separate reviewer card id; omit for same-card review, or pass "
            "the implementation id together with tester_id.",
        ),
        "tester_id": _prop(
            "string",
            "Separate validation card id; required for separate-card "
            "validation and optional when the kernel can derive the same-card child.",
        ),
        "expected_implementation_version": _prop(
            "integer", "Current implementation task version."
        ),
        "expected_reviewer_version": _prop(
            "integer", "Current separate reviewer task version."
        ),
        "expected_tester_version": _prop(
            "integer", "Current validation task version."
        ),
        "reason": _prop("string", "Concrete rework reason and verdict provenance."),
    },
    [
        "board",
        "implementation_id",
        "expected_implementation_version",
        "reason",
    ],
)

KANBAN_SUPERSEDE_CANDIDATE_SCHEMA = _schema(
    "kanban_supersede_candidate",
    (
        "Supersede a typed code candidate whose head moved before review. "
        "Atomically retire only the matching moved-head "
        "review quarantine and reopen the same implementation for a fresh "
        "handoff. Refuses when a role already started, when the graph/versions "
        "changed, or when the replacement is not a clean descendant of the "
        "recorded head. Creates no run or verdict; preserves cards, edges, runs and "
        "old handoffs as history. Orchestrator-only."
    ),
    {
        "implementation_id": _prop("string", "Typed code implementation task id."),
        "expected_versions": {
            "type": "object",
            "description": (
                "Exact current version of the implementation and every descendant "
                "card (reviewer, tester, and any other descendant), keyed by task id. "
                "A missing, extra, or stale entry refuses without writes."
            ),
            "additionalProperties": {"type": "integer", "minimum": 1},
        },
        "expected_candidate_run_id": {
            "type": "integer",
            "minimum": 1,
            "description": "Current immutable implementation candidate run id.",
        },
        "expected_head_sha": _prop(
            "string",
            "Recorded candidate head commit; must match the immutable handoff and quarantine.",
        ),
        "replacement_head_sha": _prop(
            "string",
            "Observed newer commit that is a descendant of the recorded head and the workspace HEAD.",
        ),
        "reason": _prop("string", "Why the unreviewed moved candidate is being superseded."),
    },
    [
        "board",
        "implementation_id",
        "expected_versions",
        "expected_candidate_run_id",
        "expected_head_sha",
        "replacement_head_sha",
        "reason",
    ],
)
