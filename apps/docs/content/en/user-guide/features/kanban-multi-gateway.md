---
title: "Kanban Multi-Gateway Deployment"
description: "How one dispatcher serves a shared Kanban board and which gateway sends notifications"
---

# Multi-gateway deployment

By default, **one gateway serves all agents on a machine**. If you have a writer and a reviewer, you do not need two services or separate dispatcher settings. The shared gateway dispatches work and delivers notifications for the agents it serves. See [multi-agent setup](../multi-profile-gateways.md).

The separate-process instructions below apply only if you already operate independent gateways against the same board, for example with a legacy standalone agent. Do not disable dispatch for the agents on a shared gateway just because there are several of them.

Task subscriptions also cover review feedback. A `changes_requested` review
event is delivered as an actionable review-BLOCK notification. Subscriptions
using `notify+wake` additionally wake the exact originating chat/thread/session
so the controller inspects the existing card and current run; `notify` remains
passive-only and `wake` remains wake-only. Review feedback never creates,
unblocks, requeues, or otherwise mutates a task.

In a multiplex gateway, task mutation events and goal revisions identify the
profile serving the turn, not the gateway's launch profile. Worker mutations
retain their verified task/run identity; callers cannot supply an author override.

## Single-dispatcher posture

Only one gateway owns the kanban dispatcher. The owning gateway keeps
`kanban.dispatch_in_gateway: true` (the default); every other gateway sets it
to `false`.

**Why this matters:** dispatching is single-owner so multiple gateways do not
race to spawn the same work. Notification delivery is agent-owned instead:
each gateway polls only subscriptions for agents whose platform adapters it
hosts. The atomic event claim prevents duplicate delivery across watcher
processes.

The embedded dispatcher visits each resolved database only once per dispatch,
pending-work probe, or auto-decomposition pass. If `HERMES_KANBAN_DB` pins
several enumerated board names to one database, work retains the canonical
active board name rather than the first enumerated name. Without a database
pin, distinct boards still dispatch independently; `kanban.max_spawn` remains
per-board, and the auto-decomposition attempt budget is shared across boards.
Auto-decomposition selects each board only within the tick's execution context;
concurrent CLI or gateway writes retain their own selected board.

## Worker runtime generations

Before granting a worker claim, the dispatcher prepares an immutable generation
containing Hermes, installed dependencies and package resources, and the Python
interpreter and standard library. The worker starts inside that generation before
importing Hermes. Its identity records both source provenance and the captured
dependency content. Source-checkout captures omit `node_modules` in the repository
root and first-party frontend/tooling workspaces; plugin- and skill-owned
dependencies, bundled resources, and built frontend assets remain captured.
Directory symlinks are materialized and cycles are rejected; on POSIX, ordinary
directories avoid repeated ancestor resolution during these scans. Every worker
still validates the full sealed payload before imports and at bootstrap handshakes.

Managed updates, dependency installation, and recovery coordinate with generation
preparation. Existing workers retain their captured runtime across updates and
gateway restarts; new workers use the current installation. Install missing
features in the mutable installation, then start a new worker: sealed workers
cannot lazy-install dependencies.

Published generations and worker leases share the platform's persistent cache
(`$XDG_CACHE_HOME/hermes/kanban-runtime`, or `~/.cache/hermes/kanban-runtime`, on
Linux). Obsolete publications can be removed without removing surviving worker
leases. Lease cleanup checks the actual worker PID and process start time; do not
manually delete runtime storage while workers are alive.

An explicit `HERMES_BIN` must identify this installation's canonical entrypoint.
Arbitrary wrappers and other installations are rejected rather than executed
outside the generation. Runtime generations are not an OS sandbox: task
workspaces and operating-system libraries remain external.

How a worker behaves when the gateway or the host goes away — gateway-restart
survival, host-restart pauses, shutdown cancellation, failure accounting, and
the shared slice budget — is documented in
[worker interruption](worker-interruption.md).

## Configuration

On the dispatch-owning gateway (typically the `default` agent), no change is
needed. For each other independent gateway, add this to its own `config.yaml`:

```yaml
kanban:
  dispatch_in_gateway: false
```

Or set the env var: `HERMES_KANBAN_DISPATCH_IN_GATEWAY=false`

## What each gateway does

| Gateway role | dispatch_in_gateway | Opens subscribed board DBs? | Dispatcher | Notifier |
|---|---|---|---|---|
| default (confirmed dispatch-lock owner) | true (default) | yes | yes | owned agents + legacy unstamped subscriptions |
| writer, admin, coder, etc. | false | yes, when the agent has subscriptions | no | that gateway's owned agents |

Non-dispatch gateways still deliver messages for their own platform adapters
(Telegram, Discord, etc.). They do not dispatch tasks, and they skip boards
that have no subscriptions owned by their agents.
