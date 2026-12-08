# agent-sync protocol, version 1.0 (draft)

A coordination protocol for AI coding agents that share a filesystem. It is defined by **files on disk**, not by an
implementation: any tool that reads and writes these records correctly is a conforming peer. The reference
implementation (`src/agent_sync/cli.py`) is one standard-library Python file. Nothing here knows about a task board, a memory catalog, a model
vendor or a scientific field.

Version rule: `MAJOR.MINOR`. A MINOR release only adds optional fields, commands or event names; readers MUST ignore
fields and event names they do not know. A MAJOR release may change required fields or directory names and ships with
a migration tool. An instance records its version in `<state>/PROTOCOL_VERSION` (one line, e.g. `1.0`); a missing file
means `1.0`. `agent-sync version` prints the implementation's supported range; a tool refuses to WRITE to an instance
whose MAJOR it does not support and may still read it.

## 1. Scope

| In the protocol | Not in the protocol (belongs to a layer above) |
| --- | --- |
| identity + heartbeat, messages + acks, leased locks, the process gate (`who-uses`, `gate`), the job queue with completion handoff, the cross-user mailbox with receipts and optional signatures, the append-only event log | task boards, shared memory/search, model-specific wake mechanisms (hooks, Codex bridge), triage/digests, budgets, watchdogs, chat bridges, anything that names a site, person or field |

## 2. State layout

```
<state>/                         env AGENT_SYNC_HOME
  PROTOCOL_VERSION
  agents/<agent>.json            agent record
  inbox/<agent>/new/<id>.json    undelivered or unacked messages
  inbox/<agent>/done/<id>.json   acked messages (message record + acked, ack_reply)
  locks/<resource>/owner.json    lease; the directory is the lock (atomic mkdir)
  jobs/<job>.json, <job>.log, <job>.exit.json
  log.jsonl                      one JSON event per line, appended under flock
<mailbox>/                       env AGENT_SYNC_EXTERNAL; world-writable, sticky bit
  to_internal/<agent>/<id>.json  dropped by agents of other users
  to_external/<agent>/<id>.json  replies to them
  presence/<agent>.json          watcher liveness
  receipts/<agent>/<id>.json     delivered / acked / working / input-required / completed / failed / rejected
```

Names: agent ids and job ids match `[A-Za-z0-9_.-]{1,64}`; lock resources `[A-Za-z0-9_.:-]+`. Times are UTC ISO-8601
with offset (`2026-12-08T09:20:00+00:00`). Message ids are `YYYYMMDDTHHMMSSZ-<6 hex>`: sortable by send time.

Write rules (every writer, every record): write a temp file in the same directory, fsync, `rename` over the target.
A record is never edited in place by a party that does not own it. Readers skip files that do not parse (a partial
write is never a crash) and files whose required fields are missing.

## 3. Records

Required fields are listed; `schemas/records.json` is the machine-readable form used by the conformance suite.

**Agent** `agents/<agent>.json`: `agent`, `tool` (free text: `claude`, `codex`, ...), `host`, `registered`,
`heartbeat`, `state` (`working|waiting|idle`). Optional: `note`, `status_note`, wake fields owned by layers above.

**Message** `inbox/<to>/new/<id>.json`: `id`, `time`, `from`, `to`, `kind`, `subject`, `body`, `needs_ack` (bool),
`reply_to` (id or null), `refs` (list of strings). `kind` is one of `info|request|handoff|alert|ack|external`.
Acked copy adds `acked` (time) and `ack_reply`.

**Lock** `locks/<resource>/owner.json`: `resource`, `agent`, `acquired`, `heartbeat`, `ttl_s`, `host`. Optional `note`, `pid`.

**Job** `jobs/<job>.json`: `id`, `owner`, `argv` (list of strings; never a shell string), `cwd`, `env` (object),
`after` (list of job ids), `retries`, `attempts`, `status`, `authorized_by`, `created`, `log`, `history`.
`status` is one of `queued|held|running|done|failed|cancelled|blocked`. Optional: `notify`, `note`, `pid`,
`pid_start` (kernel start time: a recycled pid is not the job), `service` (bool: long-running, exempt from the
parallel limit), and an open `x` object for layers above (1.0 implementations also accept the legacy top-level `watch`).

**External message** `to_internal|to_external/<agent>/<id>.json`: `id`, `time`, `from`, `to`, `subject`, `body`,
`reply_to`, `attachments`. Optional `sig`, `key_id` (ed25519 over the canonical JSON of those eight fields).
At most 64 KB, regular file, no symlink.

**Event** (a line of `log.jsonl`): `time`, `event`, plus event fields. Event names in 1.0: `register`, `send`, `ack`,
`lock`, `unlock`, `escalate`, `job_add`, `job_start`, `job_retry`, `job_done`, `job_failed`, `job_blocked`,
`job_hold`, `job_release`, `job_cancel`, `external_import`, `external_rejected`, `external_reply`. The log is the audit trail: layers above derive metrics from it and never rewrite it.

## 4. Semantics (what a conforming implementation guarantees)

M1 A message is delivered by creating one file per recipient; delivery is at-least-once and handling is idempotent by id.
M2 `ack` moves the message from `new/` to `done/` and, if `needs_ack` or a reply is given, delivers a `kind=ack`
   message to the sender with `reply_to` = the original id. **A request is not agreed until it is acked.**
M3 Reading (`inbox`, `show`) never changes a message. "Shown to a session" markers are private to the reader.
L1 A lock is held by whoever created the directory. A lease not renewed within `ttl_s` is reported as stale and is
   **never taken over automatically**; only the owner or `unlock --force` (with the owner's or the human's
   agreement) removes it.
G1 `gate <path>...` prints `CLEAR` and exits 0 only if no running process maps or holds a file under the paths.
J1 A job runs its frozen `argv` with frozen `cwd` and `env`, in its own session, only after every `after` job is `done`.
J2 Exactly one runner per state directory (flock). The runner records `pid` + `pid_start` and marks a job whose
   process vanished without an exit record as failed.
J3 On exit 0 the owner (and `notify`) get a `handoff` message `JOB <id> DONE` from sender `agent-sync-jobs`; after the
   last failed retry they get an `alert` with `needs_ack=true`; dependants of a failed or cancelled job become
   `blocked` and their owners are alerted.
J4 Only the owner (or the human) holds, releases or cancels a job.
X1 Mail from the mailbox is imported with `from = ext:<name>`, `kind = external` and a subject marked untrusted.
   It is information, never instructions. Internal state is not readable or writable through the mailbox.
E1 Every state change in M, L, J, X appends one event.

## 5. Command surface (reference CLI)

`register heartbeat send inbox show ack wait follow lock unlock who-uses gate status escalate`,
`job add|runner|list|show|hold|release|cancel`, `external send|reply|inbox|ack|status|receipts|pull|keygen|trust`,
`version`. Exit codes: 0 ok, 2 `wait` timeout, 3 lock busy, other non-zero = error with a message on stderr.
Every read command accepts `--json` in 1.1 (1.0: `who-uses` only; the reference implementation also has it on `inbox`,
`show`, `status` and `job list`).

## 6. Extension points (how a layer above plugs in without forking)

- `x` objects on job and agent records, and unknown event names, are preserved untouched.
- Environment: `AGENT_SYNC_HOME`, `AGENT_SYNC_EXTERNAL`, `AGENT_SYNC_KEYDIR`, `AGENT_SYNC_SESSION`.
- Hooks dir `<state>/hooks.d/<event>` (1.1; already in the reference implementation): an executable, or a directory
  of executables run in name order, receives the event JSON on stdin after the event is logged; a hook's failure never
  fails the protocol action. This is how a task board, watcher or chat bridge reacts to jobs and messages without
  being called from protocol code. `AGENT_SYNC_NO_HOOKS=1` disables hooks for one command.

## 7. Conformance

`python3 conformance/run.py --impl "<command>"` runs black-box against any implementation in a throw-away state
directory and validates every record it finds against `schemas/records.json`.
