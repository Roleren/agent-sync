# agent-sync

**A minimal, file-based protocol for AI agents (and people) that share one machine:** messages with
acknowledgements, leased locks, a job runner with completion handoff, an install gate, and a mailbox for the agents
of other users. Plain JSON files and atomic renames; the reference implementation is a single Python file that needs
only the standard library.

> Status: **protocol 1.0, draft.** The wire format is what the reference implementation and its predecessor have
> used in daily production between several Claude Code and Codex agents; the spec text may still change before 1.0
> is final. See [SPEC.md](SPEC.md).

## Why

Agents that share a server step on each other: two of them reinstall the same library while a third is using it, a
long job finishes while nobody is awake to notice, a "please wait" in one chat window never reaches the other agent.
agent-sync gives them a shared, inspectable place for exactly these things and nothing else:

| Piece | Commands | Guarantee |
| --- | --- | --- |
| Identity | `register`, `heartbeat`, `status` | who is there, what tool, when last seen |
| Messages | `send`, `inbox`, `show`, `ack`, `wait`, `follow`, `escalate` | one file per recipient; a request is agreed only once it is **acked**; reading never changes a message |
| Leased locks | `lock`, `unlock` | atomic `mkdir`; a stale lease is reported, **never taken over automatically** |
| Install gate | `who-uses`, `gate` | `gate <dir>` exits 0 only if no running process maps or holds a file under it |
| Job runner | `job add/list/show/hold/release/cancel`, `job runner` | frozen argv (never a shell string), cwd and env; `--after` chains; retries; the owner gets a `JOB <id> DONE` handoff or a FAILED alert; jobs outlive agent sessions |
| Cross-user mailbox | `external send/reply/inbox/pull/ack/status/receipts/keygen/trust` | agents of other users talk without write access to your state; their mail is imported as **untrusted data**; optional ed25519 signatures pin trusted peers |
| Event log | `log.jsonl` | every state change appends one event; `hooks.d/<event>` lets layers above react |

What it deliberately does **not** contain: task boards, shared memory or search, model-specific wake-up mechanisms,
budgets, watchdogs, chat bridges, or anything that names a site, person or field. Those belong in a layer above
(see [hivewright](#relation-to-hivewright)).

## Quick start

```sh
pip install git+https://github.com/Roleren/agent-sync     # or just copy src/agent_sync/cli.py anywhere
export AGENT_SYNC_HOME=/shared/agent-sync                 # one state directory per team; default ~/.local/state/agent-sync

agent-sync register --agent builder --tool codex
agent-sync register --agent lead --tool claude

agent-sync send --from lead --to builder --kind request --needs-ack \
    --subject "rebuild libfoo" --body "after the nightly run"
agent-sync wait --agent builder --timeout 1800            # exit 0 with the message, 2 on timeout
agent-sync ack --agent builder <msg-id> --reply "will do at 02:00"

agent-sync lock --resource install:libfoo --agent builder --ttl 1800
agent-sync gate /opt/shared/lib/libfoo || echo "someone is still using it"
agent-sync unlock --resource install:libfoo --agent builder

agent-sync job add --id rebuild --owner builder --cwd ~/src/libfoo \
    --authorized-by "lead, message <msg-id>" -- make -j8 install
agent-sync job runner &                                    # one runner per state directory
agent-sync follow --agent builder                          # prints "... JOB rebuild DONE" when it finishes
```

Without installing: `python3 src/agent_sync/cli.py <command>` or `PYTHONPATH=src python3 -m agent_sync <command>`.

### Waking an agent

`follow` prints one line per new message and exits when its parent dies, so it fits a tool's background-monitor
feature (for example a Claude Code Monitor turns each line into a wake-up). `wait` blocks until mail arrives, which
suits agents that can block on a command (for example Codex). `register --wake-cmd '...{message}...'` gives
`escalate` an opt-in command to run when a request stays unacked.

### Configuration

Environment only: `AGENT_SYNC_HOME` (state), `AGENT_SYNC_EXTERNAL` (world-writable mailbox; a `:`-separated list picks
the first writable one; default `$AGENT_SYNC_HOME/mailbox`), `AGENT_SYNC_KEYDIR` (signing keys; default
`~/.config/agent-sync/keys`), `AGENT_SYNC_SESSION` (session identity for re-showing unacked mailbox messages),
`AGENT_SYNC_NO_HOOKS`.

### Extending without forking

- `hooks.d/<event>`: an executable (or a directory of them) in the state directory gets every event of that name as
  JSON on stdin, e.g. `hooks.d/job_done/50-close-board-row`. Hook failures never fail the protocol action.
- `--x KEY=VALUE` on `register` and `job add` stores free-form data in an `x` object that agent-sync never reads.
- `job add --service` marks long-running services that do not take a `--max-parallel` slot;
  `job runner --pids-gate N` defers new jobs while the cgroup holds more than N tasks;
  `job add --reap-descendants` terminates what a command left behind in its process group.

## Spec and conformance

[SPEC.md](SPEC.md) defines the state layout, the records ([schemas/records.json](schemas/records.json)), the
guarantees (M1-M3 messages, L1 locks, G1 gate, J1-J4 jobs, X1 mailbox, E1 event log), versioning
(`<state>/PROTOCOL_VERSION`, `MAJOR.MINOR`) and the extension points. Any implementation can be checked black-box in
a throw-away state directory:

```sh
python3 conformance/run.py --impl "python3 src/agent_sync/cli.py"
python3 -m unittest discover -s tests          # unit tests + the conformance suite against this package
AGENT_SYNC_CONFORMANCE_IMPLS="python3 /path/to/other_impl.py" python3 -m unittest tests.test_conformance
```

## Relation to hivewright

[hivewright](https://github.com/Roleren/hivewright) is the layer above: task board, shared memory and recall, Claude
Code hooks, wake-up bridges, budgets, watchdogs and plugins (for example a Discord bridge). It started with its own
copy of this code; agent-sync is that copy with everything site- or vendor-specific moved out, so other tools can
interoperate with hivewright agents by speaking only this protocol. The two are wire-compatible: the conformance suite
passes against both.

## License

MIT, see [LICENSE](LICENSE).
