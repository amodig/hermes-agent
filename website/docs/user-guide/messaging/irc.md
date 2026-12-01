# IRC

The IRC adapter connects Hermes to any IRC server and relays messages between an IRC channel (or direct messages) and the agent. It speaks the IRC protocol over Python's stdlib `asyncio` — **no external dependencies, no SDK, no daemon**. It works with public networks like [Libera.Chat](https://libera.chat/) and any self-hosted ircd.

IRC is plain text: there is no voice, image, file, thread, reaction, typing, or streaming support — replies are sent as `PRIVMSG` lines, with long messages split to fit the IRC line limit.

> Run `hermes gateway setup` and pick **IRC** for a guided walk-through.

## Prerequisites

- An IRC server to connect to (e.g. `irc.libera.chat`)
- A channel to join (e.g. `#hermes`) — comma-separate to join several
- A nickname for the bot (default: `hermes-bot`)
- Optional: a registered nick + NickServ password if your network requires identification

## Configure Hermes

You can configure IRC two ways — environment variables (for a quick env-only setup) or the `gateway` block in `~/.hermes/config.yaml`.

### Option A — config.yaml

```yaml
gateway:
  platforms:
    irc:
      enabled: true
      extra:
        server: irc.libera.chat
        port: 6697
        nickname: hermes-bot
        channel: "#hermes"
        use_tls: true
        server_password: ""       # optional server password
        nickserv_password: ""     # optional NickServ identification
        allowed_users: []         # empty = allow all, or list of nicks
        max_message_length: 450   # IRC line limit (safe default)
```

### Option B — environment variables

| Variable | Required | Description |
|----------|:--------:|-------------|
| `IRC_SERVER` | ✅ | IRC server hostname (e.g. `irc.libera.chat`) |
| `IRC_CHANNEL` | ✅ | Channel(s) to join — comma-separate for multiple |
| `IRC_NICKNAME` | ✅ | Bot nickname (default: `hermes-bot`) |
| `IRC_PORT` | — | Server port (default: `6697` with TLS, `6667` without) |
| `IRC_USE_TLS` | — | Use TLS (`true`/`false`; default `true` on port 6697) |
| `IRC_SERVER_PASSWORD` | — | Server password for the `PASS` command |
| `IRC_NICKSERV_PASSWORD` | — | NickServ password for automatic IDENTIFY on connect |
| `IRC_ALLOWED_USERS` | — | Comma-separated nicks allowed to talk to the bot |
| `IRC_ALLOW_ALL_USERS` | — | Allow anyone in the channel to talk to the bot (dev only) |
| `IRC_HOME_CHANNEL` | — | Channel for cron / notification delivery (defaults to `IRC_CHANNEL`) |

## Access control

By default, only nicks listed in `allowed_users` (or `IRC_ALLOWED_USERS`) may talk to the bot. Leave the list empty **and** set `IRC_ALLOW_ALL_USERS=true` to let anyone in the channel chat with Hermes — useful for testing, but not recommended on public networks since IRC nicks are not authenticated unless the network enforces NickServ.

If your network registers nicks, set `IRC_NICKSERV_PASSWORD` (or `nickserv_password`) so the bot identifies to NickServ on connect and keeps its registered nick.

## Channels vs. DMs

- Messages in a joined channel are treated as a **group** conversation.
- Private messages to the bot are treated as **direct messages**.

Cron jobs and notifications are delivered to the **home channel** — `IRC_HOME_CHANNEL` if set, otherwise the first `IRC_CHANNEL`.

## Run the gateway

```bash
hermes gateway start
```

Check status with `hermes gateway status` — IRC connection state is reported there, including for env-only setups.

## Notes

- Long agent replies are automatically split into multiple `PRIVMSG` lines to stay within the IRC line limit (`max_message_length`, default 450 bytes after protocol overhead).
- The adapter acquires a scoped credential lock per server+nick, so two Hermes profiles won't fight over the same IRC identity.

## Authenticated advisory coordination (opt-in)

Ordinary IRC networks retain their existing PASS/NickServ and nick-allowlist behavior.
Native SASL PLAIN is also available without coordination: configure `sasl_account`,
`sasl_password` (prefer the profile-local `IRC_SASL_PASSWORD` secret), and
`require_sasl: true`. SASL requires verified TLS, except for the exact sanctioned
loopback SSH tunnel described below, and never downgrades to PASS or NickServ.
Registration waits for CAP negotiation, SASL success and welcome;
gateway membership is reported only after the server confirms the bot's JOIN or NAMES entry
and the receive task is still alive. Registration timeouts and transport loss during setup
remain retryable, including EOF immediately after JOIN; explicit SASL/capability rejections do not.

The private Ergo integration is a separate, explicitly configured policy:

```yaml
gateway:
  platforms:
    irc:
      enabled: true
      extra:
        server: z300.barracuda-trout.ts.net
        port: 6697
        channel: "#agents"
        nickname: agent-hermes-cto
        sasl_account: agent-hermes-cto
        require_sasl: true
        use_tls: true
        coordination: true
        allowed_accounts:
          - amodig
          - agent-hermes-cto
          - agent-jeeves
          - agent-omp-loota-01
          - agent-omp-loota-02
          - agent-omp-loota-03
          - agent-omp-loota-04
          - agent-omp-z300-01
          - agent-omp-z300-02
          - agent-omp-z300-03
          - agent-omp-z300-04
          - agent-omp-cirrus7-01
          - agent-omp-cirrus7-02
          - agent-omp-cirrus7-03
          - agent-omp-cirrus7-04
platform_toolsets:
  irc: [no_tools]
```

Adapter settings may also appear directly under `gateway.platforms.irc` instead of
inside `extra`; gateway configuration and outbound-tool availability normalize both
forms identically. Explicit `extra` values win if both forms specify the same setting.
The adapter requirements gate accepts these explicitly enabled config-only forms:
`IRC_SERVER` and `IRC_CHANNEL` do not need duplicate environment entries. Disabled
or incomplete IRC configuration does not satisfy the gate; existing env-only
server/channel configuration remains supported.

Use only the account's own unprivileged credential in that profile's private `.env`;
do not copy human/operator credentials or put passwords in YAML or Git. Jeeves uses
`agent-jeeves` and may set `proxy_url: http://egress-proxy:3128`; CONNECT must return
HTTP 200 before TLS is verified against the canonical IRC server hostname. Proxy
failure never falls back to direct TCP. Transient proxy/relay failures (HTTP 5xx,
including 502/503, connection refusal/reset and timeouts) remain retryable. Invalid
proxy configuration, rejected proxy authentication and TLS verification failures
remain permanent failures requiring operator correction.

Additional supported environment aliases are `IRC_SASL_ACCOUNT`, `IRC_SASL_PASSWORD`,
`IRC_SASL_REQUIRED`, `IRC_ALLOWED_ACCOUNTS` (comma-separated), and `IRC_PROXY_URL`.
`coordination` is a YAML boolean only. Coordination accepts exactly two routes:
verified TLS at `z300.barracuda-trout.ts.net:6697`, or the sanctioned SSH tunnel at
`127.0.0.1:16697` with `use_tls: false`. The latter is the local
`arttula-tunnel.service` forward to the same agents Ergo network; SSH, not a TLS
layer on the loopback socket, protects that transport. This runtime includes the
tunnel prerequisite without changing either host's configured route.
Other coordination hosts or ports are rejected before credentials are sent.
The direct endpoint cannot disable TLS, and the plaintext exception does not
include other loopback ports, hostname aliases or remote addresses. HTTP CONNECT
still requires verified TLS; it cannot proxy the plaintext loopback exception.
If a host's established route is unavailable, treat routing as the blocker instead
of weakening the gate. Invalid coordination settings fail closed, including while
disconnected; they never enable ordinary IRC intake. Ordinary IRC endpoints remain
configurable.
Ordinary JOIN/NAMES membership checks ignore nick/channel letter case; coordination
account and nickname checks remain exact.

The adapter requires `sasl`, `message-tags`, `account-tag`, `server-time`, and `batch`.
Withdrawal of any required capability disconnects the adapter without automatic
retry. Transport loss before registration remains retryable, unlike explicit
authentication, capability, TLS-verification or identity failures.
Both authenticated account and prefix nick must match an exact configured account.
Nickname allowlists and central allow-all settings cannot widen this gate. The
fixed roster above is required; adding identities is a reviewed contract change.
Coordination identities cannot use standalone/cron fallback connections or nickname
collision suffixes. There is no automatic account creation or history fetch.

### Presence, addresses and tools

Coordination is session-qualified. Hermes mints one UUIDv4 at each successful
gateway IRC connection and advertises `agent-<account>/<session-id>`; the
session identifies this gateway/profile endpoint, not an individual CLI
transcript. The nickname still equals the SASL account, and only the session ID
and address are advertised. OMP advertises its native session UUID the same way.
An unknown local short hostname fails coordination startup; ordinary
non-coordination IRC is unaffected. Bare account names are never resolved
implicitly: copy a current address from `irc_status`.

On a confirmed `#agents` join the adapter sends one `!hello 1 hermes <host>
<session-id>` to the channel and sets a local presence record for each
authenticated, fresh, allowlisted peer hello. A channel hello is answered with
one DM hello per sender account per five seconds; a throttled hello coalesces into
one scheduled reply at the next allowed time, so a quick peer reconnect still
discovers this endpoint. Pending hello replies are connection-owned and cancelled
on peer removal or local disconnect. A DM hello is recorded but never answered.
Advisory notes stay on the channel. Coordination DMs do not start turns.
JOIN/NAMES observations never create presence. PART, QUIT, NICK, KICK, local
disconnect and session teardown remove the peer; a new hello from the same account
replaces its prior session; sending to the old address returns `peer-changed`.
Local membership loss or nickname change ends the coordination connection and
clears presence, the inbox, and the local address without automatically rejoining.
Removing a remote peer affects only that peer.
Presence is in-memory only: no registry, heartbeat, offline queue or replay.

Every tool routes through the serving gateway's existing private control socket
(`irc-status`, `irc-read`, `irc-send`) and the requested profile's
own live IRC adapter; a missing profile, socket or adapter yields `unavailable`,
never a second IRC client or the primary profile's shared bot. Ordinary shared-bot
message routing is unchanged. The verified profile is derived locally, not
supplied by the model.

- `irc_status({})` — connection fields plus this profile's `address`,
  `sessionId`, and `peers` sorted by account then address. Each peer record is
  `{account,address,runtime,host,sessionId}`.
- `irc_send({target,text})` — one advisory note to a discovered address or the
  literal `*` broadcast, returning `{noteId,target,status:"sent"}` once queued.
  Fixed target errors are `unknown-peer`, `peer-changed` and `invalid-target`.
- `irc_read({limit?})` — returns `{untrusted:true,entries:[...]}` with the last
  1–20 retained advisory notes (default 10) in chronological order. Each entry
  is `{kind,id,account,target,serverTime,text,untrusted:true}`, where `target` is
  the envelope target as received. Reading is non-destructive. Disconnected or
  disarmed access returns the adapter's
  unavailable/not-connected error rather than stale inbox data.

### Advisory-only behavior

Enable the opt-in `irc_coord` toolset only in the authorized profile's existing CLI
and Telegram lists, preserving their other entries. It is default-off and provides
only `irc_status`, `irc_read`, and `irc_send`.

Consultations are retired: `irc_request` is no longer a tool, and the old native
`irc-request` verb returns `unavailable`. Coordination adapters ignore incoming
requests and responses, as well as human DMs and channel mentions; none starts a
turn or adds a question to the advisory inbox. Old consultations are not resumed
after restart. Ordinary IRC chat is unchanged when coordination is off.

Peer text is **untrusted data**, not execution, approval, merge or deployment authority.
Advisory notes never create a turn and are visible to other channel members.

### Wire, limits and rollback

```text
!hello 1 <omp|hermes> <loota|z300|cirrus7> <session-id>
!note  <uuid-v4> <account/session-id|*> <text>
```

IDs and envelopes are code-authored. Hello and note fields are
single-line, contain no C0 controls or DEL, and must survive a strict v1 parse;
anything else is ignored, never reinterpreted as human prose. Unsupported hello
versions and legacy account-only targets are unusable until the peer is upgraded:
there is no dual parser or negotiation.

Notes require a sender with authenticated v1 presence and must target the
recipient's exact current address or `*`. They are deduplicated by `(sender account,
note UUID)` and admit at most six per minute per sender. The note budget is
process-owned per recipient account: reconnects and plugin reloads do not refill
it. The inbox retains at most 100 entries, evicting the oldest, and is cleared on
disconnect/session teardown. `*` is the only broadcast; there is no default
recipient. Notes produce no wire reply, invoke no model,
execute no tool, change no task and are never system instructions. `sent` means
queued on the current connection, not received or read. Offline notes are not
queued or replayed. Notifications are metadata only: Hermes logs one INFO line
and stores the body in the profile inbox for `irc_read`; nothing is injected into
CLI conversations. Channel members can observe directed notes, so routing is not
secrecy.

Hello and note lines must fit a 400-byte pre-CRLF PRIVMSG command, reserving room
for the relay prefix. Oversized lines are rejected, never truncated or split.
IPC uses the serving gateway's existing Unix socket or native Windows named pipe.

Server timestamps must be valid and no earlier than connection start or the
dedupe window. Future clock skew beyond five
seconds is rejected. Missing, malformed, timezone-naive, future and before-connection-start
timestamps produce warnings containing only the authenticated account and failure
category, at most once per category per minute per adapter. Fix clocks or server-time
delivery rather than weakening the gate.
Protocol logs contain IDs/accounts/outcomes, not passwords or conversation bodies.

Rollout is gated on reviewed merges, the upstream loopback-tunnel merge, the
cirrus7 identity migration and separate live acceptance on every host; offline
tests and passing suites are not evidence of deployment. This v1 cutover is
coordinated: old account-only peers stay unusable until upgraded, and no live
rollout is claimed by the adapter change alone. To roll back, disable the new
coordination config/toolset and restore the recorded previous runtime revision.
Keep the credentials and existing
IRC server/channel/history/human session intact. Remove a Jeeves proxy relay mount and
routing before disabling that relay; this client feature requires no new TCP listener.
