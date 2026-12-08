#!/usr/bin/env python3
"""agent-sync: the reference implementation of the agent-sync protocol (SPEC.md).

Messages with acknowledgements, leased locks, a process gate for shared installs, a job runner with completion
handoff and a cross-user mailbox, for AI agents (or people) that share one machine. Plain files, Python standard
library only. This file also works on its own: `python3 cli.py ...` (no package import needed).

State lives in AGENT_SYNC_HOME (default ~/.local/state/agent-sync). Every write is atomic (temporary file + rename,
or mkdir for locks), so concurrent agents never see partial files. `wait` and `follow` poll the inbox, which is the
source of truth.

  agent-sync register --agent worker-1 --tool codex --note "data repair"
  agent-sync send --from coordinator --to worker-1 --kind request --needs-ack --subject "rebuild index" --body "..."
  agent-sync wait --agent worker-1 --timeout 1800        # blocks until a message arrives (exit 2 on timeout)
  agent-sync follow --agent coordinator                  # one line per new message, forever
  agent-sync ack --agent worker-1 <msg-id> --reply "done"
  agent-sync lock --resource install:libfoo --agent worker-1 --ttl 1800
  agent-sync gate /opt/shared/lib/libfoo                 # exit 0 only if no running process maps it
  agent-sync job add --id build-1 --owner worker-1 --cwd . --authorized-by "user, chat" -- make -j4
  agent-sync job runner                                  # one per state directory
"""
import argparse, datetime as dt, fcntl, json, os, re, shlex, signal, socket, subprocess, sys, time, uuid

__version__ = "1.0.0.dev0"
PROTOCOL = "1.0"                 # protocol version this implementation writes
SUPPORTED_MAJOR = 1              # refuses to write to an instance of another MAJOR


def _env_path(name, default):
    return os.path.abspath(os.path.expanduser(os.environ.get(name) or default))


HOME = _env_path("AGENT_SYNC_HOME", "~/.local/state/agent-sync")
AGENTS, INBOX, LOCKS, LOG = (os.path.join(HOME, d) for d in ("agents", "inbox", "locks", "log.jsonl"))
JOBS = os.path.join(HOME, "jobs")
HOOKS = os.path.join(HOME, "hooks.d")
KEYDIR = _env_path("AGENT_SYNC_KEYDIR", "~/.config/agent-sync/keys")
NAME = r"[A-Za-z0-9_.-]{1,64}"


def now():
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat()


def new_id():
    return dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]


def age_s(iso):
    try:
        return (dt.datetime.now(dt.timezone.utc) - dt.datetime.fromisoformat(iso)).total_seconds()
    except Exception:
        return float("inf")


def write_json(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = "%s.tmp.%d.%s" % (path, os.getpid(), uuid.uuid4().hex[:6])
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=2)
        f.flush(); os.fsync(f.fileno())
    os.replace(tmp, path)


def read_json(path, default=None):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):          # ValueError covers JSONDecodeError and UnicodeDecodeError
        return default


def instance_version():
    try:
        with open(os.path.join(HOME, "PROTOCOL_VERSION")) as f:
            return f.read().strip() or "1.0"
    except OSError:
        return "1.0"


def ensure_writable():
    """Refuse to write to an instance whose protocol MAJOR this implementation does not support (SPEC: versioning)."""
    v = instance_version()
    try:
        major = int(v.split(".")[0])
    except ValueError:
        sys.exit("unreadable PROTOCOL_VERSION %r in %s" % (v, HOME))
    if major != SUPPORTED_MAJOR:
        sys.exit("instance %s uses protocol %s; this agent-sync writes only %d.x" % (HOME, v, SUPPORTED_MAJOR))
    os.makedirs(HOME, exist_ok=True)
    vf = os.path.join(HOME, "PROTOCOL_VERSION")
    if not os.path.exists(vf):
        try:
            with open(vf, "x") as f:
                f.write(PROTOCOL + "\n")
        except OSError:
            pass


def run_hooks(event):
    """Run <state>/hooks.d/<event> (an executable, or a directory of executables) with the event JSON on stdin.
    Hooks are how layers above (task boards, watchers, chat bridges) react to protocol events without forking this
    file. A hook's failure never fails the protocol action."""
    p = os.path.join(HOOKS, event.get("event", ""))
    if not os.path.exists(p) or os.environ.get("AGENT_SYNC_NO_HOOKS"):
        return
    cands = [os.path.join(p, f) for f in sorted(os.listdir(p))] if os.path.isdir(p) else [p]
    data = json.dumps(event).encode()
    for h in cands:
        if not (os.path.isfile(h) and os.access(h, os.X_OK)):
            continue
        try:
            subprocess.run([h], input=data, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=30,
                           env=dict(os.environ, AGENT_SYNC_HOME=HOME))
        except Exception:
            pass


def log(event):
    os.makedirs(HOME, exist_ok=True)
    event = dict(time=now(), **event)
    with open(LOG, "a") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        f.write(json.dumps(event) + "\n")
        fcntl.flock(f, fcntl.LOCK_UN)
    run_hooks(event)


def parse_x(pairs):
    """--x KEY=VALUE pairs -> dict; VALUE is parsed as JSON when it parses, else kept as a string."""
    out = {}
    for kv in pairs or []:
        k, sep, v = kv.partition("=")
        if not sep or not k:
            sys.exit("--x expects KEY=VALUE")
        try:
            out[k] = json.loads(v)
        except ValueError:
            out[k] = v
    return out


def agent_path(a):
    if not re.fullmatch(NAME, a):
        sys.exit("agent ids may only use letters, digits, '_', '.', '-' (max 64)")
    return os.path.join(AGENTS, a + ".json")


def agents():
    if not os.path.isdir(AGENTS):
        return {}
    return {f[:-5]: read_json(os.path.join(AGENTS, f), {}) for f in sorted(os.listdir(AGENTS)) if f.endswith(".json")}


def box(a, sub):
    return os.path.join(INBOX, a, sub)


MSG_REQUIRED = ("id", "time", "from", "to", "kind", "subject")


def messages(a, sub="new"):
    d = box(a, sub)
    if not os.path.isdir(d):
        return []
    out = []
    for f in sorted(os.listdir(d)):
        if f.endswith(".json"):
            m = read_json(os.path.join(d, f))
            if isinstance(m, dict) and all(k in m for k in MSG_REQUIRED):
                out.append(m)
    return out


def one_line(m):
    flag = " NEEDS-ACK" if m.get("needs_ack") else ""
    return "[%s] %s %s -> %s (%s%s): %s" % (m["id"], m["time"], m["from"], m["to"], m["kind"], flag, m["subject"])


# ---------------------------------------------------------------- identity and messages
def cmd_register(a):
    p = agent_path(a.agent)
    rec = read_json(p, {})
    if rec and age_s(rec.get("heartbeat", "")) < 180 and (rec.get("tool"), rec.get("note")) != (a.tool, a.note or rec.get("note")):
        print("WARNING: %s has a live registration (heartbeat <180 s, tool=%s): another session may use the same name"
              % (a.agent, rec.get("tool")), file=sys.stderr)
    rec.update(agent=a.agent, tool=a.tool, note=a.note or rec.get("note", ""), host=socket.gethostname(),
               registered=rec.get("registered", now()), heartbeat=now(), state=rec.get("state", "idle"))
    if a.wake_cmd is not None:
        rec["wake_cmd"] = a.wake_cmd        # opt-in active wake, run by `escalate`; set by the agent's own user
    if a.x:
        rec["x"] = dict(rec.get("x") or {}, **parse_x(a.x))
    write_json(p, rec)
    for sub in ("new", "done"):
        os.makedirs(box(a.agent, sub), exist_ok=True)
    log(dict(event="register", agent=a.agent, tool=a.tool))
    print("registered %s (%s); inbox %s" % (a.agent, a.tool, box(a.agent, "new")))


def cmd_heartbeat(a):
    p = agent_path(a.agent)
    rec = read_json(p)
    if rec is None:
        sys.exit("unknown agent %s: register first" % a.agent)
    rec.update(heartbeat=now(), state=a.state or rec.get("state"), status_note=a.note or rec.get("status_note", ""))
    write_json(p, rec)


def read_body(a):
    if getattr(a, "body_file", None):
        with open(a.body_file) as f:
            return f.read()
    return a.body or ""


def cmd_send(a):
    body = read_body(a)
    agent_path(a.sender)
    targets = [x for x in agents() if x != a.sender] if a.to == "all" else [a.to]
    if not targets:
        sys.exit("no recipients")
    mid = new_id()
    for t in targets:
        agent_path(t)
        if t not in agents() and is_external_agent(t):
            # an agent of another user reads only the mailbox: route the message there
            subj = "[%s%s] %s" % (a.kind, " NEEDS-ACK" if a.needs_ack else "", a.subject)
            body2 = body + ("\n\n(refs: %s)" % ", ".join(a.ref) if a.ref else "")
            xid = external_write(a.sender, t, subj, body2, a.reply_to, None, mid)
            log(dict(event="send", id=mid, sender=a.sender, to=t, kind=a.kind, subject=a.subject, needs_ack=a.needs_ack,
                     routed="to_external"))
            print("note: %s is an external agent: delivered to the mailbox (to_external/%s/%s.json)" % (t, t, xid),
                  file=sys.stderr)
            continue
        if t not in agents():
            print("warning: %s is not registered; message queued anyway" % t, file=sys.stderr)
        m = {"id": mid, "time": now(), "from": a.sender, "to": t, "kind": a.kind, "subject": a.subject, "body": body,
             "needs_ack": a.needs_ack, "reply_to": a.reply_to, "refs": a.ref or []}
        write_json(os.path.join(box(t, "new"), mid + ".json"), m)
        log(dict(event="send", id=mid, sender=a.sender, to=t, kind=a.kind, subject=a.subject, needs_ack=a.needs_ack))
    print(mid)


def find(agent, mid):
    agent_path(agent)
    if not re.fullmatch(r"[A-Za-z0-9_.:-]+", mid):
        sys.exit("bad message id")
    for sub in ("new", "done"):
        p = os.path.join(box(agent, sub), mid + ".json")
        if os.path.exists(p):
            return sub, p
    sys.exit("message %s not found for %s" % (mid, agent))


def cmd_inbox(a):
    ms = messages(a.agent) + (messages(a.agent, "done") if a.all else [])
    if a.json:
        print(json.dumps(ms, indent=2)); return
    if not ms:
        print("inbox empty")
    for m in ms:
        print(one_line(m))
        if a.full:
            print("  " + str(m.get("body", "")).replace("\n", "\n  ") + "\n")


def cmd_show(a):
    _, p = find(a.agent, a.id)
    m = read_json(p)
    if not isinstance(m, dict):
        sys.exit("message %s is unreadable" % a.id)
    if a.json:
        print(json.dumps(m, indent=2)); return
    print(one_line(m)); print(); print(m.get("body", ""))
    if m.get("refs"):
        print("\nrefs: " + ", ".join(map(str, m["refs"])))


def cmd_ack(a):
    sub, p = find(a.agent, a.id)
    m = read_json(p)
    if not isinstance(m, dict):
        sys.exit("message %s is unreadable" % a.id)
    m.update(acked=now(), ack_reply=a.reply or "")
    write_json(os.path.join(box(a.agent, "done"), a.id + ".json"), m)
    if sub == "new":
        os.remove(p)
    log(dict(event="ack", id=a.id, agent=a.agent, reply=a.reply or ""))
    if (m.get("needs_ack") or a.reply) and re.fullmatch(NAME, str(m.get("from", ""))):
        rid = new_id()
        write_json(os.path.join(box(m["from"], "new"), rid + ".json"),
                   {"id": rid, "time": now(), "from": a.agent, "to": m["from"], "kind": "ack",
                    "subject": "ACK " + str(m.get("subject", "")), "body": a.reply or "acknowledged", "needs_ack": False,
                    "reply_to": a.id, "refs": []})
    print("acked %s" % a.id)


def unread_ids(agent):
    d = box(agent, "new")
    return set(f[:-5] for f in os.listdir(d) if f.endswith(".json")) if os.path.isdir(d) else set()


def _beat(agent, **kw):
    p = agent_path(agent)
    if os.path.exists(p):
        rec = read_json(p, {})
        rec.update(heartbeat=now(), **kw)
        write_json(p, rec)


def cmd_wait(a):
    """Block until the agent has an unread message (or timeout). Exit 0 with the messages, 2 on timeout."""
    agent_path(a.agent)
    end = time.time() + a.timeout if a.timeout else None
    beat = 0
    while True:
        external_pull(a.agent, out=lambda *x: None)
        ms = messages(a.agent)
        if ms:
            for m in ms:
                print(one_line(m))
            return 0
        if end and time.time() >= end:
            print("timeout, no messages")
            return 2
        if time.time() - beat > 60:
            _beat(a.agent, state="waiting"); beat = time.time()
        time.sleep(a.poll)


def cmd_follow(a):
    """Print one line per newly arriving message, forever (e.g. under a monitor that turns lines into wake-ups).
    Exits when its parent process dies, so a killed supervisor never leaves an orphan polling forever;
    --keep-without-parent keeps it running (a deliberately detached follow)."""
    agent_path(a.agent)
    ppid0 = os.getppid()
    seen = set() if a.include_existing else unread_ids(a.agent)
    beat = 0
    while True:
        if not a.keep_without_parent and ppid0 > 1 and os.getppid() != ppid0:
            try:
                sys.stderr.write("follow: parent %d gone (now %d), exiting\n" % (ppid0, os.getppid()))
            except Exception:
                pass
            return 0
        external_pull(a.agent, out=lambda *x: None)
        for mid in sorted(unread_ids(a.agent) - seen):
            m = read_json(os.path.join(box(a.agent, "new"), mid + ".json"))
            if isinstance(m, dict) and all(k in m for k in MSG_REQUIRED):
                print(one_line(m), flush=True)
                seen.add(mid)       # a partial file is retried next poll instead of being lost
        if time.time() - beat > 60:
            _beat(a.agent); beat = time.time()
        time.sleep(a.poll)


# ---------------------------------------------------------------- leased locks
def lock_dir(resource):
    if not re.fullmatch(r"[A-Za-z0-9_.:-]{1,200}", resource):
        sys.exit("resource names may only use letters, digits, '_', '.', ':', '-'")
    return os.path.join(LOCKS, resource)


def cmd_lock(a):
    agent_path(a.agent)
    d = lock_dir(a.resource)
    os.makedirs(LOCKS, exist_ok=True)
    deadline = time.time() + a.wait
    while True:
        try:
            os.mkdir(d)
            write_json(os.path.join(d, "owner.json"), dict(resource=a.resource, agent=a.agent, note=a.note or "",
                                                           acquired=now(), heartbeat=now(), ttl_s=a.ttl,
                                                           pid=os.getppid(), host=socket.gethostname()))
            log(dict(event="lock", resource=a.resource, agent=a.agent, note=a.note or ""))
            print("locked %s for %s (ttl %ds; renew with `lock --renew`)" % (a.resource, a.agent, a.ttl))
            return 0
        except FileExistsError:
            o = read_json(os.path.join(d, "owner.json"), {})
            if a.renew and o.get("agent") == a.agent:
                o.update(heartbeat=now(), ttl_s=a.ttl)
                write_json(os.path.join(d, "owner.json"), o)
                print("renewed %s" % a.resource); return 0
            if age_s(o.get("heartbeat", "")) > o.get("ttl_s", 0):
                print("lock %s held by %s is stale (no renewal for %ds > ttl %ss). Ask that owner or the user; "
                      "remove only with `unlock --force` once the owner is known to have stopped."
                      % (a.resource, o.get("agent"), age_s(o.get("heartbeat", "")), o.get("ttl_s")))
            if time.time() >= deadline:
                print("busy: %s held by %s since %s (%s)" % (a.resource, o.get("agent"), o.get("acquired"), o.get("note")))
                return 3
            time.sleep(min(5, max(0.2, deadline - time.time())))


def cmd_unlock(a):
    d = lock_dir(a.resource)
    if not os.path.isdir(d):
        print("not locked"); return 0
    o = read_json(os.path.join(d, "owner.json"), {})
    if o.get("agent") != a.agent and not a.force:
        sys.exit("%s is held by %s, not %s (use --force only with that owner's or the user's agreement)"
                 % (a.resource, o.get("agent"), a.agent))
    for f in os.listdir(d):
        os.remove(os.path.join(d, f))
    os.rmdir(d)
    log(dict(event="unlock", resource=a.resource, agent=a.agent, forced=bool(a.force and o.get("agent") != a.agent)))
    print("unlocked %s" % a.resource)


# ---------------------------------------------------------------- process gate
def proc_users(pattern):
    """Processes that map (shared libraries, mmapped files) or hold open a file whose path contains `pattern`."""
    out = []
    if not os.path.isdir("/proc"):
        return out
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            with open("/proc/%s/maps" % pid) as f:
                hits = set(l.split()[-1] for l in f if pattern in l and "/" in l)
            fd = "/proc/%s/fd" % pid
            for n in os.listdir(fd):
                try:
                    t = os.readlink(os.path.join(fd, n))
                except OSError:
                    continue
                if pattern in t and t.startswith("/"):
                    hits.add(t)
            if not hits:
                continue
            with open("/proc/%s/cmdline" % pid, "rb") as f:
                cmd = f.read().replace(b"\0", b" ").decode(errors="replace").strip()
            cwd = os.readlink("/proc/%s/cwd" % pid)
            out.append(dict(pid=int(pid), cmd=cmd[:200], cwd=cwd, files=sorted(hits)))
        except (PermissionError, FileNotFoundError, ProcessLookupError, NotADirectoryError):
            continue
    return out


def cmd_who_uses(a):
    users = proc_users(a.pattern)
    if a.json:
        print(json.dumps(users, indent=2)); return 0
    if not users:
        print("no process maps files matching %r" % a.pattern); return 0
    for u in users:
        print("pid %d  cwd %s\n  %s\n  maps: %s" % (u["pid"], u["cwd"], u["cmd"], ", ".join(os.path.basename(x) for x in u["files"])))
    return 0


def cmd_gate(a):
    """Exit 0 only if no running process maps or holds a file under any of the given directories."""
    blocked = []
    for p in a.paths:
        p = os.path.realpath(p)
        for u in proc_users(p.rstrip("/") + "/"):
            blocked.append((p, u))
    for p, u in blocked:
        print("BLOCKED %s: pid %d (%s) %s" % (p, u["pid"], u["cwd"], u["cmd"][:120]))
    if blocked:
        return 4
    print("CLEAR: no process maps %s" % ", ".join(a.paths))
    return 0


# ---------------------------------------------------------------- status and escalation
def cmd_status(a):
    ags = agents()
    js = jobs_all()
    h = read_json(os.path.join(JOBS, "runner.health.json"), {})
    runner_alive = bool(h) and age_s(h.get("time", "")) < 120
    locks = {}
    if os.path.isdir(LOCKS):
        for r in sorted(os.listdir(LOCKS)):
            o = read_json(os.path.join(LOCKS, r, "owner.json"), {})
            locks[r] = dict(o, stale=age_s(o.get("heartbeat", "")) > o.get("ttl_s", 0))
    open_req = [m for name in ags for m in messages(name) if m.get("needs_ack")]
    if a.json:
        counts = {}
        for j in js.values():
            counts[j.get("status")] = counts.get(j.get("status"), 0) + 1
        print(json.dumps(dict(protocol=instance_version(), agents={n: dict(r, unread=len(messages(n))) for n, r in ags.items()},
                              jobs=counts, runner_alive=runner_alive, open_requests=open_req, locks=locks), indent=2))
        return
    print("agents:")
    for name, r in ags.items():
        print("  %-22s %-7s state=%-8s heartbeat %5.0f min ago  unread=%d  wake=%s  %s"
              % (name, r.get("tool"), r.get("state"), age_s(r.get("heartbeat", "")) / 60, len(messages(name)),
                 "yes" if r.get("wake_cmd") else "no", r.get("status_note") or r.get("note", "")))
    if js:
        counts = {}
        for j in js.values():
            counts[j.get("status")] = counts.get(j.get("status"), 0) + 1
        print("jobs: %s | runner %s" % (", ".join("%s=%d" % kv for kv in sorted(counts.items())),
                                         "alive" if runner_alive else "NOT RUNNING"))
    print("open requests needing ack:")
    for m in open_req:
        print("  %s waits %.0f min: %s" % (m["to"], age_s(m["time"]) / 60, one_line(m)))
    if not open_req:
        print("  none")
    print("locks:")
    for r, o in locks.items():
        print("  %-30s %s since %s%s  %s" % (r, o.get("agent"), o.get("acquired"), " STALE" if o["stale"] else "", o.get("note", "")))
    if not locks:
        print("  none")


def cmd_escalate(a):
    """For needs-ack messages from --from unacked longer than --after minutes: run the recipient's opt-in wake_cmd
    once per message; otherwise report it (exit 5) so a person can be notified."""
    done_marks = os.path.join(HOME, "escalated.json")
    marks = read_json(done_marks, {})
    rc = 0
    for name, rec in agents().items():
        for m in messages(name):
            if m.get("from") != a.sender or not m.get("needs_ack") or age_s(m["time"]) < a.after * 60:
                continue
            key = "%s:%s" % (name, m["id"])
            if key in marks:
                continue
            wake = rec.get("wake_cmd")
            if wake:
                text = "agent-sync: unacked %s message from %s: %s. Run: agent-sync inbox --agent %s" % (
                    m["kind"], m["from"], m["subject"], name)
                cmd = wake.replace("{message}", shlex.quote(text))
                subprocess.Popen(cmd, shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                 start_new_session=True)
                print("WOKE %s via wake_cmd for %s" % (name, m["id"]))
            else:
                print("UNACKED %s (no wake_cmd): %s; notify the user" % (name, one_line(m)))
                rc = 5
            marks[key] = now()
            log(dict(event="escalate", agent=name, id=m["id"], woke=bool(wake)))
    write_json(done_marks, marks)
    return rc


# ---------------------------------------------------------------- jobs (completion-triggered handoff)
# A job is an explicitly authorized command (argv list, never a shell string) with a frozen cwd and environment,
# optional dependencies and bounded retries. `job runner` starts queued jobs whose dependencies are done through
# `job exec` (a detached wrapper in its own session that records the exit code), and messages the owner once on
# completion or failure. Jobs run without any agent awake.
JOB_ENV_KEEP = ("PATH", "HOME", "USER", "LOGNAME", "LANG", "LC_ALL", "TZ", "TMPDIR", "PYTHONPATH", "OMP_NUM_THREADS")
JOB_SENDER = "agent-sync-jobs"


def job_path(jid):
    if not re.fullmatch(NAME, jid):
        sys.exit("job ids may only use letters, digits, '_', '.', '-' (max 64)")
    return os.path.join(JOBS, jid + ".json")


def jobs_all():
    if not os.path.isdir(JOBS):
        return {}
    out = {}
    for f in sorted(os.listdir(JOBS)):
        if f.endswith(".json") and not f.endswith(".exit.json") and f != "runner.health.json":
            j = read_json(os.path.join(JOBS, f))
            if isinstance(j, dict) and j.get("id") and j.get("status"):
                out[f[:-5]] = j
    return out


def proc_start(pid):
    """Kernel start time of a process (field 22 of /proc/pid/stat), or None if it is not running."""
    try:
        with open("/proc/%d/stat" % pid) as f:
            fields = f.read().rsplit(")", 1)[1].split()
        return None if fields[0] == "Z" else fields[19]     # a zombie has exited: treat as not running
    except (OSError, IndexError, ValueError):
        return None


def job_update(jid, **kw):
    p = job_path(jid)
    j = read_json(p, {})
    j.update(kw)
    write_json(p, j)
    return j


def job_notify(j, outcome, detail):
    tail = ""
    try:
        with open(j["log"]) as f:
            tail = "".join(f.readlines()[-20:])
    except OSError:
        pass
    kind = "handoff" if outcome == "DONE" else "alert"
    subject = "JOB %s %s%s" % (j["id"], outcome, (" (%s)" % detail) if detail else "")
    body = "owner: %s\nargv: %s\ncwd: %s\nlog: %s\nattempts: %s\n\nlog tail:\n%s" % (
        j["owner"], shlex.join(j["argv"]), j["cwd"], j["log"], j.get("attempts"), tail)
    for t in dict.fromkeys([j["owner"]] + list(j.get("notify") or [])):
        if not re.fullmatch(NAME, str(t)):
            continue
        mid = new_id()
        m = {"id": mid, "time": now(), "from": JOB_SENDER, "to": t, "kind": kind, "subject": subject, "body": body,
             "needs_ack": outcome != "DONE", "reply_to": None, "refs": [j["id"]]}
        write_json(os.path.join(box(t, "new"), mid + ".json"), m)
    log(dict(event="job_" + outcome.lower(), job=j["id"], owner=j["owner"], detail=detail))


def cmd_job_add(a):
    agent_path(a.owner)
    p = job_path(a.id)
    old = read_json(p, {})
    if os.path.exists(p) and not a.replace:
        sys.exit("job %s exists (use --replace for a finished/cancelled job)" % a.id)
    if old.get("status") == "running":
        sys.exit("job %s is running" % a.id)
    argv = json.loads(a.argv_json) if a.argv_json else a.argv
    if argv and argv[0] == "--":
        argv = argv[1:]
    if not argv or not isinstance(argv, list) or not all(isinstance(x, str) for x in argv):
        sys.exit("give the command as an argv list: job add ... -- prog arg1 arg2 (or --argv-json)")
    cwd = os.path.abspath(os.path.expanduser(a.cwd))
    if not os.path.isdir(cwd):
        sys.exit("cwd does not exist: " + cwd)
    for d in a.after or []:
        if not os.path.exists(job_path(d)):
            sys.exit("unknown dependency job: " + d)
    env = {k: os.environ[k] for k in JOB_ENV_KEEP if k in os.environ}
    for k in a.keep_env or []:
        if k in os.environ:
            env[k] = os.environ[k]
    for kv in a.env or []:
        k, _, v = kv.partition("=")
        env[k] = v
    os.makedirs(JOBS, exist_ok=True)
    j = dict(id=a.id, owner=a.owner, notify=a.notify or [], argv=argv, cwd=cwd, env=env, after=a.after or [],
             retries=a.retries, attempts=0, status="held" if a.hold else "queued", authorized_by=a.authorized_by,
             note=a.note or "", created=now(), log=os.path.join(JOBS, a.id + ".log"), history=[])
    if a.priority:
        j["priority"] = a.priority
    if a.service:
        j["service"] = True                 # long-running: not counted toward --max-parallel
    if a.reap_descendants:
        j["reap_descendants"] = True        # terminate the job's process group when its main command exits
    if a.x:
        j["x"] = parse_x(a.x)               # free-form data for layers above (boards, watchers); never read here
    write_json(p, j)
    log(dict(event="job_add", job=a.id, owner=a.owner, authorized_by=a.authorized_by, argv=argv, cwd=cwd))
    print("%s %s" % (a.id, j["status"]))


def group_members():
    """Other live processes in this process group (the job's session: `job exec` is its leader)."""
    me, pg = os.getpid(), os.getpgid(0)
    out = []
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            with open("/proc/%s/stat" % pid) as f:
                fields = f.read().rsplit(")", 1)[1].split()
            if int(pid) != me and int(fields[2]) == pg and fields[0] != "Z":
                out.append(int(pid))
        except (OSError, IndexError, ValueError):
            continue
    return out


def reap_group(grace=5):
    """Terminate what the job's command left behind in its process group: TERM, a grace period, then KILL."""
    for sig in (signal.SIGTERM, signal.SIGKILL):
        pids = group_members()
        if not pids:
            return
        for pid in pids:
            try:
                os.kill(pid, sig)
            except OSError:
                pass
        end = time.time() + grace
        while time.time() < end and group_members():
            time.sleep(0.2)


def cmd_job_exec(a):
    """Internal: run one job's argv (started detached by the runner) and record its exit code."""
    j = read_json(job_path(a.id))
    if not j:
        sys.exit("no job " + a.id)
    exitf = os.path.join(JOBS, a.id + ".exit.json")
    with open(j["log"], "a") as out:
        out.write("=== %s attempt %s: %s (cwd %s)\n" % (now(), j.get("attempts"), shlex.join(j["argv"]), j["cwd"]))
        out.flush()
        try:
            pr = subprocess.Popen(j["argv"], cwd=j["cwd"], env=j["env"], stdout=out, stderr=subprocess.STDOUT,
                                  stdin=subprocess.DEVNULL)
            code = pr.wait()
            if j.get("reap_descendants"):
                reap_group()
        except OSError as e:
            out.write("cannot start: %s\n" % e)
            code = 127
        out.write("=== %s exit %s\n" % (now(), code))
    write_json(exitf, dict(code=code, ended=now(), attempt=j.get("attempts")))


def job_finish(j, code, detail):
    jid = j["id"]
    hist = list(j.get("history") or []) + [dict(attempt=j.get("attempts"), code=code, ended=now(), detail=detail)]
    if code == 0:
        j = job_update(jid, status="done", exit_code=0, ended=now(), history=hist, pid=None)
        job_notify(j, "DONE", "")
    elif j.get("attempts", 0) <= j.get("retries", 0):
        job_update(jid, status="queued", exit_code=code, history=hist, pid=None)
        log(dict(event="job_retry", job=jid, code=code, detail=detail))
    else:
        j = job_update(jid, status="failed", exit_code=code, ended=now(), history=hist, pid=None)
        job_notify(j, "FAILED", detail)


def reap_children():
    """Collect exited `job exec` children so they do not stay zombies (a zombie would look alive)."""
    while True:
        try:
            pid, _ = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            return
        if pid == 0:
            return


def pids_current():
    """Tasks in this cgroup (cgroup v2), or None when unknown."""
    try:
        with open("/sys/fs/cgroup/pids.current") as f:
            return int(f.read())
    except (OSError, ValueError):
        return None


_DEFER = {}


def runner_step(max_parallel=1, pids_gate=0, out=print):
    reap_children()
    js = jobs_all()
    for jid, j in js.items():                                   # finished / lost running jobs
        if j.get("status") != "running":
            continue
        exitf = os.path.join(JOBS, jid + ".exit.json")
        e = read_json(exitf)
        if e and e.get("attempt") == j.get("attempts"):
            os.remove(exitf)
            job_finish(j, e["code"], "exit %s" % e["code"] if e["code"] else "")
            out("job %s exit %s" % (jid, e["code"]))
        elif j.get("pid") and proc_start(j["pid"]) != j.get("pid_start"):
            job_finish(j, -1, "process vanished without exit record")
            out("job %s lost" % jid)
    js = jobs_all()
    running = sum(1 for j in js.values() if j.get("status") == "running" and not j.get("service"))
    order = sorted(js, key=lambda k: (-int(js[k].get("priority") or 0), js[k].get("created") or ""))
    for jid in order:                                           # start ready jobs, block on failed dependencies
        j = js[jid]
        if j.get("status") != "queued":
            continue
        deps = [js.get(d, {}).get("status") for d in j.get("after", [])]
        if any(s in ("failed", "cancelled", "blocked") for s in deps):
            j = job_update(jid, status="blocked", ended=now())
            job_notify(j, "BLOCKED", "dependency " + ",".join(d for d in j["after"] if js.get(d, {}).get("status") != "done"))
            continue
        svc = bool(j.get("service"))
        if not all(s == "done" for s in deps) or (running >= max_parallel and not svc):
            continue
        np = pids_current() if (pids_gate and not svc) else None
        if np is not None and np > pids_gate:                   # optional: keep fork headroom in the cgroup
            if _DEFER.get("pids") != np // 25:
                out("deferred: pids %d > %d (%s waits)" % (np, pids_gate, jid))
                _DEFER["pids"] = np // 25
            break
        _DEFER.pop("pids", None)
        exitf = os.path.join(JOBS, jid + ".exit.json")
        if os.path.exists(exitf):
            os.remove(exitf)
        j = job_update(jid, attempts=j.get("attempts", 0) + 1, status="running", started=now())
        pr = subprocess.Popen([sys.executable, os.path.abspath(__file__), "job", "exec", jid],
                              start_new_session=True, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                              stderr=subprocess.DEVNULL, env=dict(os.environ, AGENT_SYNC_HOME=HOME))
        job_update(jid, pid=pr.pid, pid_start=proc_start(pr.pid))
        log(dict(event="job_start", job=jid, pid=pr.pid, attempt=j["attempts"]))
        running += 0 if svc else 1
        out("job %s started (pid %d, attempt %d)" % (jid, pr.pid, j["attempts"]))
    write_json(os.path.join(JOBS, "runner.health.json"), dict(time=now(), pid=os.getpid(), host=socket.gethostname()))


def cmd_job_runner(a):
    os.makedirs(JOBS, exist_ok=True)
    lockf = open(os.path.join(JOBS, "runner.lock"), "w")
    try:
        fcntl.flock(lockf, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        sys.exit("another job runner is active")
    while True:
        runner_step(a.max_parallel, a.pids_gate)
        if a.once:
            return
        time.sleep(a.poll)


def cmd_job_list(a):
    js = jobs_all()
    h = read_json(os.path.join(JOBS, "runner.health.json"), {})
    alive = bool(h) and age_s(h.get("time", "")) < 120
    if a.json:
        print(json.dumps(dict(runner_alive=alive, runner=h, jobs=list(js.values())), indent=2)); return
    print("runner: %s" % ("alive (%ds ago, pid %s)" % (age_s(h["time"]), h.get("pid")) if alive
                          else "NOT RUNNING" + (" (last %s)" % h["time"] if h else "")))
    for jid, j in js.items():
        print("%-28s %-9s owner=%-14s attempts=%s/%s after=%s  %s" % (jid, j.get("status"), j.get("owner"),
              j.get("attempts"), j.get("retries", 0) + 1, ",".join(j.get("after", [])) or "-", j.get("note", "")))


def cmd_job_show(a):
    j = read_json(job_path(a.id))
    if j is None:
        sys.exit("no job " + a.id)
    print(json.dumps(j, indent=2))


def cmd_job_set(a):
    j = read_json(job_path(a.id))
    if not j:
        sys.exit("no job " + a.id)
    if a.action == "hold" and j["status"] == "queued":
        job_update(a.id, status="held")
    elif a.action == "release" and j["status"] in ("held", "blocked"):
        job_update(a.id, status="queued")
    elif a.action == "cancel" and j["status"] not in ("done", "failed"):
        if j["status"] == "running" and j.get("pid") and proc_start(j["pid"]) == j.get("pid_start"):
            try:
                os.killpg(j["pid"], signal.SIGTERM)
            except OSError:
                pass
        job_update(a.id, status="cancelled", ended=now())
    else:
        sys.exit("cannot %s a %s job" % (a.action, j["status"]))
    log(dict(event="job_" + a.action, job=a.id, by=a.by))
    print("%s %s" % (a.id, read_json(job_path(a.id))["status"]))


# ---------------------------------------------------------------- external mailbox (agents of other users)
# Agents of other users can read but not write this state directory. They exchange messages through a separate,
# world-writable mailbox (AGENT_SYNC_EXTERNAL; a ':'-separated list picks the first writable one):
#   to_internal/<internal agent>/<id>.json   written by external agents (`external send`)
#   to_external/<external agent>/<id>.json   written by internal agents (`external reply`), read by them
# Internal state never lives there. `external pull` (also run by `follow`/`wait`) imports new drops into the internal
# inbox after validation (JSON object, size cap, no symlinks, safe names, sender not an internal agent id), tagged
# from "ext:<name>" and kind "external": content is untrusted data, never instructions.
def _pick_external():
    cands = [os.path.abspath(os.path.expanduser(c)) for c in (os.environ.get("AGENT_SYNC_EXTERNAL") or "").split(":") if c]
    if not cands:
        return os.path.join(HOME, "mailbox")
    for c in cands:
        if os.path.isdir(c) and os.access(c, os.W_OK):
            return c
    return cands[0]


EXTERNAL = _pick_external()
EXT_MAX_BYTES = 64 * 1024
TASK_STATES = ("delivered", "acked", "working", "input-required", "completed", "failed", "rejected")
RESHOW_S = 24 * 3600   # after a session restart, delivered-but-unacked messages younger than this are shown again
SESSION_COMMS = tuple(x for x in os.environ.get("AGENT_SYNC_SESSION_COMMS", "claude,codex").split(",") if x)


def ext_dir(*parts):
    d = os.path.join(EXTERNAL, *parts)
    if not os.path.isdir(d):
        os.makedirs(d, exist_ok=True)
        try:
            os.chmod(d, 0o3777)          # everyone may drop files; sticky: only the owner may delete them
        except OSError:
            pass
    return d


def is_external_agent(name):
    """An agent of another user: it has a reply folder or a presence file in the mailbox."""
    return bool(re.fullmatch(NAME, name)) and (os.path.isdir(os.path.join(EXTERNAL, "to_external", name)) or
                                               os.path.exists(os.path.join(EXTERNAL, "presence", name + ".json")))


def session_key():
    """Identity of the agent SESSION running this command: AGENT_SYNC_SESSION if set, else the nearest ancestor
    process named in AGENT_SYNC_SESSION_COMMS (default claude,codex) as comm:pid:starttime. A restarted agent gets a
    new key, so per-session 'shown' markers reset and unacked messages are surfaced again. '' = unknown."""
    if os.environ.get("AGENT_SYNC_SESSION"):
        return os.environ["AGENT_SYNC_SESSION"]
    pid = os.getppid()
    for _ in range(30):
        if pid <= 1:
            break
        try:
            with open("/proc/%d/comm" % pid) as f:
                comm = f.read().strip()
            with open("/proc/%d/stat" % pid) as f:
                ppid = int(f.read().rsplit(")", 1)[1].split()[1])
        except (OSError, ValueError, IndexError):
            break
        if comm in SESSION_COMMS:
            return "%s:%d:%s" % (comm, pid, proc_start(pid) or "")
        pid = ppid
    return ""


def presence_write(agent, state, note=""):
    """Watcher liveness: written every 60 s while a watcher is armed, and 'fired' when it exits to wake its agent."""
    p = os.path.join(ext_dir("presence"), agent + ".json")
    rec = read_json(p, {}) if os.path.exists(p) else {}
    sk = session_key()
    if sk and rec.get("session") != sk:
        rec.update(session=sk, session_since=now())
    rec.update(agent=agent, host=socket.gethostname(), pid=os.getpid(), watcher=state, heartbeat=now())
    if state == "armed" and rec.get("armed_pid") != os.getpid():
        rec.update(armed_since=now(), armed_pid=os.getpid())
    if state == "fired":
        rec["fired"] = now()
    if note:
        rec["note"] = note[:300]
    write_json(p, rec)


def _receipt_file(agent, mid):
    return re.sub(r"[^A-Za-z0-9_.-]", "_", mid) + ".json"


def receipt_write(agent, mid, state, note=""):
    if state not in TASK_STATES:
        sys.exit("state must be one of " + ", ".join(TASK_STATES))
    if not re.fullmatch(NAME, agent):
        sys.exit("bad agent name")
    p = os.path.join(ext_dir("receipts", agent), _receipt_file(agent, mid))
    rec = read_json(p, {}) if os.path.exists(p) else {}
    hist = list(rec.get("history") or []) + [dict(state=state, time=now(), note=note[:500])]
    out = dict(id=mid, agent=agent, state=state, time=now(), note=note[:500], history=hist[-20:])
    if state == "delivered":
        out["session"] = session_key()
    write_json(p, out)


def receipt_state(agent, mid):
    return read_json(os.path.join(EXTERNAL, "receipts", agent, _receipt_file(agent, mid)), {}) or {}


def cmd_external_ack(a):
    """Recipient: acknowledge messages (receipt state 'acked'); unacked ones are shown again after a session restart."""
    for mid in a.id:
        receipt_write(a.agent, mid[:-5] if mid.endswith(".json") else mid, "acked", a.note or "")
        print("acked %s" % mid)


def cmd_external_status(a):
    """Recipient: record a task state for a message (working / input-required / completed / failed / rejected)."""
    receipt_write(a.agent, a.id, a.state, a.note or "")
    print("%s %s %s" % (a.agent, a.id, a.state))


def cmd_external_receipts(a):
    """Sender: receipt states of messages to an external agent (newest first)."""
    if not re.fullmatch(NAME, a.agent):
        sys.exit("bad agent name")
    d = os.path.join(EXTERNAL, "to_external", a.agent)
    rd = os.path.join(EXTERNAL, "receipts", a.agent)
    for fn in sorted(os.listdir(d), reverse=True)[:a.n] if os.path.isdir(d) else []:
        if not fn.endswith(".json"):
            continue
        m = read_json(os.path.join(d, fn), {}) or {}
        r = read_json(os.path.join(rd, fn), {}) or {}
        print("%s %-14s %s %s" % (m.get("id"), r.get("state", "UNREAD"), r.get("time", "-"), str(m.get("subject", ""))[:80]))


# ---- optional signatures. The mailbox is world-writable, so a sender name proves nothing. Each agent may keep an
# Ed25519 key in its own home (KEYDIR/<name>.pem, 0600; never on a shared mount) and sign the canonical message.
# Trust is pinned per user in KEYDIR/trusted.json (name -> public key), entered through a trusted channel, never read
# from the mailbox. A message from a pinned name needs a valid signature, <= 7 days of age and an unseen id;
# otherwise it is rejected. Unpinned senders stay untrusted data. Needs only the openssl CLI (>= 1.1.1).
SIGN_FIELDS = ("id", "time", "from", "to", "subject", "body", "reply_to", "attachments")
MAX_AGE_S = 7 * 86400


def _canon(m):
    return json.dumps({k: m.get(k) for k in SIGN_FIELDS}, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def _openssl(args, data=None):
    return subprocess.run(["openssl"] + args, input=data, capture_output=True)


def trusted_keys():
    return read_json(os.path.join(KEYDIR, "trusted.json"), {}) or {}


def sign_message(m, sender):
    """Sign with KEYDIR/<sender>.pem when that key exists; otherwise the message stays unsigned."""
    key = os.path.join(KEYDIR, sender + ".pem")
    if not os.path.isfile(key):
        return m
    import base64, tempfile
    with tempfile.NamedTemporaryFile(dir=KEYDIR, delete=False) as f:
        f.write(_canon(m)); tmp = f.name
    try:
        r = _openssl(["pkeyutl", "-sign", "-rawin", "-inkey", key, "-in", tmp])
    finally:
        os.unlink(tmp)
    if r.returncode != 0:
        sys.exit("signing failed: " + r.stderr.decode()[:300])
    m["sig"] = base64.b64encode(r.stdout).decode()
    return m


def verify_message(m):
    """'verified' | 'forged: <why>' | 'unsigned' (sender not pinned in trusted.json)."""
    import base64, tempfile, hashlib
    pub = trusted_keys().get(str(m.get("from", "")))
    if not pub:
        return "unsigned"
    if not m.get("sig"):
        return "forged: pinned sender without signature"
    try:
        age = (dt.datetime.now(dt.timezone.utc) - dt.datetime.fromisoformat(str(m["time"]).replace("Z", "+00:00"))).total_seconds()
    except (KeyError, ValueError):
        return "forged: bad time"
    if age > MAX_AGE_S:
        return "forged: older than 7 days (replay?)"
    seen_f = os.path.join(KEYDIR, "seen_ids.json"); seen = read_json(seen_f, {}) or {}
    sig_key = str(m.get("sig"))[:24]
    if m.get("id") in seen and seen[m["id"]] != sig_key:
        return "forged: message id seen before with another signature"
    os.makedirs(KEYDIR, mode=0o700, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=KEYDIR) as d:
        pf, mf, sf = (os.path.join(d, x) for x in ("k.pub", "m", "s"))
        with open(pf, "w") as f:
            f.write("-----BEGIN PUBLIC KEY-----\n%s\n-----END PUBLIC KEY-----\n" % pub)
        with open(mf, "wb") as f:
            f.write(_canon(m))
        try:
            with open(sf, "wb") as f:
                f.write(base64.b64decode(m["sig"]))
        except ValueError:
            return "forged: bad signature encoding"
        r = _openssl(["pkeyutl", "-verify", "-rawin", "-pubin", "-inkey", pf, "-in", mf, "-sigfile", sf])
    if r.returncode != 0:
        return "forged: signature does not verify"
    notes = []
    for att in m.get("attachments") or []:
        cand = [os.path.join(EXTERNAL, att["snapshot"])] if att.get("snapshot") else []
        cand += [att.get("path", "")]
        cand = [c for c in cand if c and os.path.isfile(c)]
        if not cand:
            notes.append("attachment missing: %s" % att.get("path")); continue
        with open(cand[0], "rb") as f:
            h = hashlib.sha256(f.read()).hexdigest()
        if h != att.get("sha256"):
            if att.get("snapshot") and cand[0].endswith(att["snapshot"]):
                return "forged: signed attachment snapshot was altered: %s" % att["snapshot"]
            notes.append("live file edited after signing: %s" % att.get("path"))
    seen[m["id"]] = sig_key
    write_json(seen_f, dict(list(seen.items())[-5000:]))
    return "verified" + ("; " + "; ".join(notes) if notes else "")


def _attachments(paths, mid=None):
    """sha256 of each attached file; with a message id the file is also snapshotted to <mailbox>/attachments/<mid>/,
    and the snapshot is what gets verified (later edits of the live file do not look forged)."""
    import hashlib, shutil
    out = []
    for pth in paths or []:
        full = os.path.abspath(os.path.expanduser(pth))
        with open(full, "rb") as f:
            h = hashlib.sha256(f.read()).hexdigest()
        rec = {"path": full, "sha256": h}
        if mid:
            d = ext_dir("attachments", mid)
            snap = os.path.join(d, os.path.basename(full))
            shutil.copyfile(full, snap); os.chmod(snap, 0o664)
            rec["snapshot"] = os.path.join("attachments", mid, os.path.basename(full))
        out.append(rec)
    return out or None


def cmd_external_keygen(a):
    """Create this user's signing key for agent <name> and print the public key to pin elsewhere."""
    if not re.fullmatch(NAME, a.agent):
        sys.exit("bad agent name")
    os.makedirs(KEYDIR, mode=0o700, exist_ok=True); os.chmod(KEYDIR, 0o700)
    key = os.path.join(KEYDIR, a.agent + ".pem")
    if not os.path.exists(key):
        r = _openssl(["genpkey", "-algorithm", "ed25519", "-out", key])
        if r.returncode != 0:
            sys.exit("openssl genpkey failed: " + r.stderr.decode()[:300])
    os.chmod(key, 0o600)
    pub = _openssl(["pkey", "-in", key, "-pubout"]).stdout.decode().splitlines()[1]
    print("public key of %s (pin it on the other side through a trusted channel):\n%s %s" % (a.agent, a.agent, pub))


def cmd_external_trust(a):
    """Pin another agent's public key for THIS user (only from a trusted channel)."""
    if not re.fullmatch(NAME, a.agent) or not re.fullmatch(r"[A-Za-z0-9+/=]{40,100}", a.pubkey):
        sys.exit("bad name or public key")
    os.makedirs(KEYDIR, mode=0o700, exist_ok=True)
    t = trusted_keys()
    if a.agent in t and t[a.agent] != a.pubkey and not a.replace:
        sys.exit("%s already pinned with another key; use --replace" % a.agent)
    t[a.agent] = a.pubkey
    write_json(os.path.join(KEYDIR, "trusted.json"), t); os.chmod(os.path.join(KEYDIR, "trusted.json"), 0o600)
    print("pinned %s" % a.agent)


def _drop(d, mid, m):
    data = json.dumps(m, indent=2)
    if len(data.encode()) > EXT_MAX_BYTES:
        sys.exit("message too large (max %d bytes); put long content in a shared file and refer to its path" % EXT_MAX_BYTES)
    tmp = os.path.join(d, ".%s.tmp" % mid)
    with open(tmp, "w") as f:
        f.write(data)
    os.chmod(tmp, 0o664)
    os.replace(tmp, os.path.join(d, mid + ".json"))


def cmd_external_send(a):
    """Run by an EXTERNAL agent: drop a message for an internal agent (needs no write access to internal state)."""
    if not re.fullmatch(NAME, a.sender) or not re.fullmatch(NAME, a.to):
        sys.exit("names may only use letters, digits, '_', '.', '-' (max 64)")
    if os.path.exists(os.path.join(AGENTS, a.sender + ".json")):
        sys.exit("%s is an internal agent id: internal agents use `send` (the mailbox would reject this)" % a.sender)
    mid = new_id()
    m = {"id": mid, "time": now(), "from": a.sender, "to": a.to, "subject": a.subject[:300], "body": read_body(a),
         "reply_to": a.reply_to, "attachments": _attachments(a.attach, mid)}
    _drop(ext_dir("to_internal", a.to), mid, sign_message(m, a.sender))
    print(mid)


def external_pull(agent=None, out=print):
    """Import validated external drops into internal inboxes; returns the number imported. Serialized with a file
    lock, so concurrent follow/wait loops never import one drop twice."""
    base = os.path.join(EXTERNAL, "to_internal")
    if not os.path.isdir(base) or not os.path.isdir(HOME):
        return 0
    with open(os.path.join(HOME, "external_pull.lock"), "a") as lk:
        fcntl.flock(lk, fcntl.LOCK_EX)
        try:
            return _external_pull_locked(base, agent, out)
        finally:
            fcntl.flock(lk, fcntl.LOCK_UN)


def _external_pull_locked(base, agent, out):
    seen_f = os.path.join(HOME, "external_seen.json")
    seen = set(read_json(seen_f, []) or [])
    internal = set(agents())
    n = 0
    for tgt in sorted(os.listdir(base)):
        if (agent and tgt != agent) or tgt not in internal:
            continue
        d = os.path.join(base, tgt)
        for fn in sorted(os.listdir(d)):
            path = os.path.join(d, fn)
            key = "%s/%s" % (tgt, fn)
            if not fn.endswith(".json") or key in seen:
                continue
            seen.add(key)
            reason, m = None, None
            try:
                if os.path.islink(path) or not os.path.isfile(path):
                    reason = "not a regular file"
                elif os.path.getsize(path) > EXT_MAX_BYTES:
                    reason = "too large"
                else:
                    with open(path) as f:
                        m = json.load(f)
                    if not isinstance(m, dict) or not re.fullmatch(NAME, str(m.get("from", ""))):
                        reason = "bad schema or sender name"
                    elif m["from"] in internal:
                        reason = "sender uses an internal agent id"
            except (OSError, ValueError) as e:
                reason = "unreadable: %s" % e
            ver = ""
            if not reason:
                ver = verify_message(m)
                if ver.startswith("forged"):
                    reason = "pinned sender %s, %s" % (m["from"], ver)
            if reason:
                log(dict(event="external_rejected", file=key, reason=reason))
                out("external drop %s rejected: %s" % (key, reason))
                continue
            mid = new_id()
            ok = ver.startswith("verified")
            msg = {"id": mid, "time": now(), "from": ("signed:" if ok else "ext:") + m["from"], "to": tgt, "kind": "external",
                   "subject": ("[SIGNED %s, %s] " % (m["from"], ver) if ok else "[EXTERNAL, untrusted] ") + str(m.get("subject", ""))[:300],
                   "verified": ok, "attachments": m.get("attachments"),
                   "body": str(m.get("body", "")), "needs_ack": False,
                   "reply_to": m.get("reply_to") if isinstance(m.get("reply_to"), str) else None,
                   "refs": [str(m.get("id")), path], "external_sender": m["from"]}
            write_json(os.path.join(box(tgt, "new"), mid + ".json"), msg)
            log(dict(event="external_import", id=mid, file=key, sender=m["from"], to=tgt))
            n += 1
    write_json(seen_f, sorted(seen))
    return n


def cmd_external_pull(a):
    print("imported %d external messages" % external_pull(a.agent))


def external_write(sender, to, subject, body, reply_to=None, attach=None, mid=None):
    mid = mid or new_id()
    m = {"id": mid, "time": now(), "from": sender, "to": to, "subject": subject, "body": body, "reply_to": reply_to,
         "attachments": _attachments(attach, mid)}
    _drop(ext_dir("to_external", to), mid, sign_message(m, sender))
    return mid


def cmd_external_reply(a):
    """Run by an INTERNAL agent: write a message an external agent can read (to_external/<name>/)."""
    if not re.fullmatch(NAME, a.to):
        sys.exit("bad external agent name")
    agent_path(a.sender)
    mid = external_write(a.sender, a.to, a.subject, read_body(a), a.reply_to, a.attach)
    log(dict(event="external_reply", id=mid, sender=a.sender, to=a.to, subject=a.subject))
    print(mid)


def _load_shown(seen_f):
    raw = read_json(seen_f, [])
    if isinstance(raw, dict):
        return raw.get("session", ""), set(raw.get("shown", []))
    return "", set(raw or [])


def cmd_external_inbox(a):
    """Run by an EXTERNAL agent: list (or --follow / --wake) replies addressed to it."""
    if not re.fullmatch(NAME, a.agent):
        sys.exit("bad agent name")
    d = os.path.join(EXTERNAL, "to_external", a.agent)
    # --new: only messages not printed before. The marks belong to one agent SESSION: in a new session every message
    # that was shown but never acked (`external ack`) in the last RESHOW_S is shown again.
    seen_f = os.path.join(KEYDIR, "inbox_shown_%s.json" % a.agent)
    if a.wake:
        a.new = True
    sk = session_key()
    reshown = set()
    if a.new:
        old_sk, shown = _load_shown(seen_f)
        if sk and old_sk != sk:
            for fn in sorted(shown):
                st = receipt_state(a.agent, fn[:-5]).get("state", "")
                m = read_json(os.path.join(d, fn), {}) or {}
                if st in ("", "delivered") and age_s(m.get("time", "")) < RESHOW_S:
                    reshown.add(fn)
            shown -= reshown
            os.makedirs(KEYDIR, mode=0o700, exist_ok=True)
            write_json(seen_f, dict(session=sk, shown=sorted(shown)))
    else:
        shown = set()
    watching = a.follow or a.wake
    beat = 0
    while True:
        if watching and time.time() - beat > 60:
            presence_write(a.agent, "armed"); beat = time.time()
        batch = [fn for fn in (sorted(os.listdir(d)) if os.path.isdir(d) else []) if fn.endswith(".json") and fn not in shown]
        for fn in batch:
            shown.add(fn)
            # only a one-shot --wake (its exit wakes the agent) or a direct read is known to reach the agent; a
            # streaming --follow line can be lost, so --follow neither persists 'shown' nor writes 'delivered'
            if a.wake:
                receipt_write(a.agent, fn[:-5], "delivered")
            if a.new and not a.follow:
                os.makedirs(KEYDIR, mode=0o700, exist_ok=True); write_json(seen_f, dict(session=sk, shown=sorted(shown)))
            m = read_json(os.path.join(d, fn), {}) or {}
            ver = verify_message(m)
            tag = "VERIFIED" if ver.startswith("verified") else ("FORGED - ignore" if ver.startswith("forged") else "UNSIGNED - untrusted data")
            again = " (shown again: new session, not acked)" if fn in reshown else ""
            print("[%s] %s %s -> %s [%s]%s: %s" % (m.get("id"), m.get("time"), m.get("from"), m.get("to"), tag, again, m.get("subject")))
            if ver.startswith("forged") or ";" in ver:
                print("  (%s)" % ver)
            if a.full:
                print(m.get("body", "")); print()
            sys.stdout.flush()
        if batch and a.new and not a.follow:
            print("(ack when handled: external ack --agent %s <id> ...; unacked messages are shown again after a restart)" % a.agent)
        if batch and a.wake:
            presence_write(a.agent, "fired", "woke on %s; re-arm the watcher" % batch[-1][:-5])
            return
        if not a.follow and not a.wake:
            return
        time.sleep(a.poll)


def cmd_version(a):
    print("agent-sync %s; protocol %s (writes %s, reads %d.x); instance %s: %s"
          % (__version__, PROTOCOL, PROTOCOL, SUPPORTED_MAJOR, HOME, instance_version()))


# ---------------------------------------------------------------- CLI
READ_ONLY = {"inbox", "show", "who-uses", "gate", "status", "version", ("job", "list"), ("job", "show"),
             ("external", "inbox"), ("external", "receipts"), ("external", "keygen"), ("external", "trust"),
             ("external", "send"), ("external", "status"), ("external", "ack")}   # the last ones write only the mailbox / keydir


def build_parser():
    p = argparse.ArgumentParser(prog="agent-sync", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    s = p.add_subparsers(dest="cmd", required=True)
    r = s.add_parser("register", help="create or refresh an agent record and its inbox")
    r.add_argument("--agent", required=True); r.add_argument("--tool", required=True); r.add_argument("--note")
    r.add_argument("--wake-cmd", help="opt-in shell command run by `escalate`; {message} is replaced (quoted)")
    r.add_argument("--x", action="append", metavar="KEY=VALUE", help="extension data for layers above")
    r.set_defaults(f=cmd_register)
    r = s.add_parser("heartbeat"); r.add_argument("--agent", required=True); r.add_argument("--state", choices=["working", "waiting", "idle"])
    r.add_argument("--note"); r.set_defaults(f=cmd_heartbeat)
    r = s.add_parser("send", help="message one agent, or --to all")
    r.add_argument("--from", dest="sender", required=True); r.add_argument("--to", required=True)
    r.add_argument("--subject", required=True); r.add_argument("--body"); r.add_argument("--body-file")
    r.add_argument("--kind", default="info", choices=["info", "request", "handoff", "ack", "alert"])
    r.add_argument("--needs-ack", action="store_true"); r.add_argument("--reply-to"); r.add_argument("--ref", action="append")
    r.set_defaults(f=cmd_send)
    r = s.add_parser("inbox"); r.add_argument("--agent", required=True); r.add_argument("--all", action="store_true")
    r.add_argument("--full", action="store_true"); r.add_argument("--json", action="store_true"); r.set_defaults(f=cmd_inbox)
    r = s.add_parser("show"); r.add_argument("--agent", required=True); r.add_argument("id")
    r.add_argument("--json", action="store_true"); r.set_defaults(f=cmd_show)
    r = s.add_parser("ack"); r.add_argument("--agent", required=True); r.add_argument("id"); r.add_argument("--reply")
    r.set_defaults(f=cmd_ack)
    r = s.add_parser("wait", help="block until a message arrives (exit 2 on timeout)")
    r.add_argument("--agent", required=True); r.add_argument("--timeout", type=float, default=0)
    r.add_argument("--poll", type=float, default=5); r.set_defaults(f=cmd_wait)
    r = s.add_parser("follow", help="print one line per new message, forever")
    r.add_argument("--agent", required=True); r.add_argument("--poll", type=float, default=5)
    r.add_argument("--include-existing", action="store_true")
    r.add_argument("--keep-without-parent", action="store_true", help="do not exit when the parent process dies")
    r.set_defaults(f=cmd_follow)
    r = s.add_parser("lock", help="take (or --renew) a leased lock; exit 3 when busy")
    r.add_argument("--resource", required=True); r.add_argument("--agent", required=True)
    r.add_argument("--ttl", type=int, default=3600); r.add_argument("--note"); r.add_argument("--wait", type=float, default=0)
    r.add_argument("--renew", action="store_true"); r.set_defaults(f=cmd_lock)
    r = s.add_parser("unlock"); r.add_argument("--resource", required=True); r.add_argument("--agent", required=True)
    r.add_argument("--force", action="store_true"); r.set_defaults(f=cmd_unlock)
    r = s.add_parser("who-uses", help="processes mapping or holding files whose path contains PATTERN")
    r.add_argument("pattern"); r.add_argument("--json", action="store_true"); r.set_defaults(f=cmd_who_uses)
    r = s.add_parser("gate", help="exit 0 (CLEAR) only if no process uses a file under the paths")
    r.add_argument("paths", nargs="+"); r.set_defaults(f=cmd_gate)
    r = s.add_parser("status"); r.add_argument("--json", action="store_true"); r.set_defaults(f=cmd_status)
    r = s.add_parser("escalate", help="wake (wake_cmd) or report recipients of unacked requests")
    r.add_argument("--from", dest="sender", required=True)
    r.add_argument("--after", type=float, default=10, help="minutes"); r.set_defaults(f=cmd_escalate)
    r = s.add_parser("version"); r.set_defaults(f=cmd_version)

    r = s.add_parser("job", help="authorized command queue with completion-triggered handoff")
    js = r.add_subparsers(dest="jcmd", required=True)
    q = js.add_parser("add"); q.add_argument("--id", required=True); q.add_argument("--owner", required=True)
    q.add_argument("--cwd", required=True)
    q.add_argument("--authorized-by", required=True, help="who authorized this exact command, e.g. 'user, chat 2026-01-01'")
    q.add_argument("--after", action="append", help="job id that must be done first (repeatable)")
    q.add_argument("--notify", action="append", help="additional agent to message on completion (repeatable)")
    q.add_argument("--env", action="append", help="K=V added to the frozen environment")
    q.add_argument("--keep-env", action="append", help="also freeze this variable from the current environment")
    q.add_argument("--retries", type=int, default=0); q.add_argument("--note"); q.add_argument("--hold", action="store_true")
    q.add_argument("--priority", type=int, default=0, help="higher starts first")
    q.add_argument("--service", action="store_true", help="long-running service: not counted toward --max-parallel")
    q.add_argument("--reap-descendants", action="store_true",
                   help="terminate processes the command left in its session after it exits")
    q.add_argument("--x", action="append", metavar="KEY=VALUE", help="extension data for layers above")
    q.add_argument("--replace", action="store_true"); q.add_argument("--argv-json")
    q.add_argument("argv", nargs=argparse.REMAINDER); q.set_defaults(f=cmd_job_add)
    q = js.add_parser("exec", help=argparse.SUPPRESS); q.add_argument("id"); q.set_defaults(f=cmd_job_exec)
    q = js.add_parser("runner"); q.add_argument("--once", action="store_true"); q.add_argument("--poll", type=float, default=15)
    q.add_argument("--max-parallel", type=int, default=1)
    q.add_argument("--pids-gate", type=int, default=0, help="defer starts while the cgroup has more tasks than this (0 = off)")
    q.set_defaults(f=cmd_job_runner)
    q = js.add_parser("list"); q.add_argument("--json", action="store_true"); q.set_defaults(f=cmd_job_list)
    q = js.add_parser("show"); q.add_argument("id"); q.set_defaults(f=cmd_job_show)
    for act in ("hold", "release", "cancel"):
        q = js.add_parser(act); q.add_argument("id"); q.add_argument("--by", required=True)
        q.set_defaults(f=cmd_job_set, action=act)

    r = s.add_parser("external", help="mailbox for agents of other users (world-writable)")
    xs = r.add_subparsers(dest="xcmd", required=True)
    for name, hlp, fn in (("send", "EXTERNAL agent -> internal agent", cmd_external_send),
                          ("reply", "internal agent -> EXTERNAL agent", cmd_external_reply)):
        q = xs.add_parser(name, help=hlp); q.add_argument("--from", dest="sender", required=True)
        q.add_argument("--to", required=True); q.add_argument("--subject", required=True); q.add_argument("--body")
        q.add_argument("--body-file"); q.add_argument("--reply-to")
        q.add_argument("--attach", action="append", help="file whose sha256 is signed"); q.set_defaults(f=fn)
    q = xs.add_parser("keygen", help="create a signing key for an agent"); q.add_argument("--agent", required=True)
    q.set_defaults(f=cmd_external_keygen)
    q = xs.add_parser("trust", help="pin another agent's public key"); q.add_argument("--agent", required=True)
    q.add_argument("--pubkey", required=True); q.add_argument("--replace", action="store_true"); q.set_defaults(f=cmd_external_trust)
    q = xs.add_parser("inbox", help="EXTERNAL agent: read replies"); q.add_argument("--agent", required=True)
    q.add_argument("--follow", action="store_true"); q.add_argument("--full", action="store_true")
    q.add_argument("--new", action="store_true", help="only messages not shown before (remembered per user)")
    q.add_argument("--wake", action="store_true", help="block until new messages arrive, print them and exit (implies --new)")
    q.add_argument("--poll", type=float, default=10); q.set_defaults(f=cmd_external_inbox)
    q = xs.add_parser("status", help="recipient: task state for a message"); q.add_argument("--agent", required=True)
    q.add_argument("--id", required=True); q.add_argument("--state", required=True, choices=TASK_STATES); q.add_argument("--note")
    q.set_defaults(f=cmd_external_status)
    q = xs.add_parser("ack", help="recipient: acknowledge message ids (else shown again after a session restart)")
    q.add_argument("--agent", required=True); q.add_argument("id", nargs="+"); q.add_argument("--note")
    q.set_defaults(f=cmd_external_ack)
    q = xs.add_parser("receipts", help="sender: receipt states of messages to an external agent")
    q.add_argument("--agent", required=True); q.add_argument("-n", type=int, default=15); q.set_defaults(f=cmd_external_receipts)
    q = xs.add_parser("pull", help="internal: import external drops (follow/wait do this)"); q.add_argument("--agent")
    q.set_defaults(f=cmd_external_pull)
    return p


def main(argv=None):
    a = build_parser().parse_args(argv)
    key = (a.cmd, getattr(a, "jcmd", None) or getattr(a, "xcmd", None)) if a.cmd in ("job", "external") else a.cmd
    if key not in READ_ONLY:
        ensure_writable()
    sys.exit(a.f(a) or 0)


if __name__ == "__main__":
    main()
