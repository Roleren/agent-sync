#!/usr/bin/env python3
"""Black-box conformance suite for the agent-sync protocol 1.0 (SPEC.md).

  python3 conformance/run.py --impl "python3 /path/to/agent_sync.py"

Runs the implementation in a throw-away state directory and mailbox (never a live instance) and validates the files
it writes against schemas/records.json. Standard library only."""
import argparse, datetime as dt, glob, json, os, re, shlex, shutil, subprocess, sys, tempfile, time, unittest

HERE = os.path.dirname(os.path.abspath(__file__))
with open(os.path.join(os.path.dirname(HERE), "schemas", "records.json")) as _f:
    SCHEMA = json.load(_f)
IMPL = None


def _is_time(v):
    try:
        return isinstance(v, str) and dt.datetime.fromisoformat(v).tzinfo is not None
    except ValueError:
        return False


CHECK = {
    "str": lambda v: isinstance(v, str), "bool": lambda v: isinstance(v, bool),
    "num": lambda v: isinstance(v, (int, float)) and not isinstance(v, bool),
    "list": lambda v: isinstance(v, list), "dict": lambda v: isinstance(v, dict),
    "str|null": lambda v: v is None or isinstance(v, str), "time": _is_time,
    "msgid": lambda v: isinstance(v, str) and re.fullmatch(r"\d{8}T\d{6}Z-[0-9a-f]{6}", v) is not None,
    "kind": lambda v: v in SCHEMA["enums"]["kind"], "jobstatus": lambda v: v in SCHEMA["enums"]["jobstatus"],
}


def jload(path):
    with open(path) as f:
        return json.load(f)


def rtext(path):
    with open(path) as f:
        return f.read()


def violations(kind, rec):
    """List of schema violations of one record (empty = valid). Unknown extra fields are allowed by design."""
    if not isinstance(rec, dict):
        return ["not a JSON object"]
    return ["%s: %s %r" % (k, "missing" if k not in rec else "not " + t, rec.get(k))
            for k, t in SCHEMA[kind]["required"].items() if k not in rec or not CHECK[t](rec[k])]


class Conformance(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="agent-sync-conf-")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.state = os.path.join(self.tmp, "state"); self.work = os.path.join(self.tmp, "work"); os.makedirs(self.work)
        self.env = dict(os.environ, AGENT_SYNC_HOME=self.state, AGENT_SYNC_EXTERNAL=os.path.join(self.tmp, "mailbox"),
                        AGENT_SYNC_KEYDIR=os.path.join(self.tmp, "keys"), AGENT_SYNC_SESSION="conformance",
                        # the reference implementation inside hivewright also reads these: keep it off any real instance
                        HIVEWRIGHT_CONFIG=os.path.join(self.tmp, "none.toml"), HIVEWRIGHT_HOME=os.path.join(self.tmp, "inst"))

    def run_impl(self, *args, ok=True):
        cp = subprocess.run(IMPL + list(args), env=self.env, capture_output=True, text=True, timeout=120)
        if ok and cp.returncode:
            self.fail("%s -> exit %s\n%s%s" % (args, cp.returncode, cp.stdout, cp.stderr))
        return cp

    def recs(self, pattern):
        return [jload(f) for f in sorted(glob.glob(os.path.join(self.state, pattern)))]

    def valid(self, kind, rec):
        self.assertEqual(violations(kind, rec), [], "%s record: %s" % (kind, json.dumps(rec)[:300]))

    def reg(self, *names):
        for n in names:
            self.run_impl("register", "--agent", n, "--tool", "test")

    # ---- identity
    def test_agent_record(self):
        self.reg("a1")
        self.run_impl("heartbeat", "--agent", "a1", "--state", "working", "--note", "x")
        (rec,) = self.recs("agents/a1.json")
        self.valid("agent", rec); self.assertEqual(rec["state"], "working")
        self.assertTrue(os.path.isdir(os.path.join(self.state, "inbox", "a1", "new")))

    def test_bad_agent_id_refused(self):
        self.assertNotEqual(self.run_impl("register", "--agent", "../x", "--tool", "t", ok=False).returncode, 0)
        self.assertFalse(os.path.exists(os.path.join(self.tmp, "x.json")))

    # ---- M1-M3 messages
    def test_send_ack_roundtrip(self):
        self.reg("a1", "a2")
        mid = self.run_impl("send", "--from", "a1", "--to", "a2", "--kind", "request", "--subject", "s", "--body", "b",
                            "--needs-ack").stdout.strip().splitlines()[-1]
        (m,) = self.recs("inbox/a2/new/*.json")
        self.valid("message", m)
        self.assertEqual((m["id"], m["from"], m["to"], m["kind"], m["needs_ack"]), (mid, "a1", "a2", "request", True))
        before = rtext(os.path.join(self.state, "inbox", "a2", "new", mid + ".json"))
        self.run_impl("inbox", "--agent", "a2"); self.run_impl("show", "--agent", "a2", mid)
        self.assertEqual(before, rtext(os.path.join(self.state, "inbox", "a2", "new", mid + ".json")), "M3: reading changed the message")
        self.run_impl("ack", "--agent", "a2", mid, "--reply", "ok")
        self.assertEqual(self.recs("inbox/a2/new/*.json"), [])                                   # M2: moved
        (d,) = self.recs("inbox/a2/done/*.json")
        self.assertTrue(_is_time(d.get("acked"))); self.assertEqual(d.get("ack_reply"), "ok")
        (r,) = self.recs("inbox/a1/new/*.json")
        self.valid("message", r)
        self.assertEqual((r["kind"], r["reply_to"], r["from"], r["body"]), ("ack", mid, "a2", "ok"))

    def test_broadcast_one_file_per_recipient(self):
        self.reg("a1", "a2", "a3")
        self.run_impl("send", "--from", "a1", "--to", "all", "--kind", "info", "--subject", "s", "--body", "b")
        self.assertEqual([len(self.recs("inbox/%s/new/*.json" % a)) for a in ("a1", "a2", "a3")], [0, 1, 1])

    def test_partial_file_is_skipped_not_fatal(self):
        self.reg("a1", "a2")
        with open(os.path.join(self.state, "inbox", "a2", "new", "20260101T000000Z-aaaaaa.json"), "w") as f:
            f.write('{"id": "trunc')
        self.run_impl("send", "--from", "a1", "--to", "a2", "--kind", "info", "--subject", "real", "--body", "b")
        self.assertIn("real", self.run_impl("inbox", "--agent", "a2").stdout)

    # ---- L1 locks
    def test_lock_lease(self):
        self.reg("a1", "a2")
        self.run_impl("lock", "--resource", "res:1", "--agent", "a1", "--ttl", "60")
        (o,) = self.recs("locks/res:1/owner.json")
        self.valid("lock", o); self.assertEqual(o["agent"], "a1")
        self.assertEqual(self.run_impl("lock", "--resource", "res:1", "--agent", "a2", "--ttl", "60", ok=False).returncode, 3)
        self.assertNotEqual(self.run_impl("unlock", "--resource", "res:1", "--agent", "a2", ok=False).returncode, 0)
        self.assertEqual(self.recs("locks/res:1/owner.json")[0]["agent"], "a1")
        self.run_impl("unlock", "--resource", "res:1", "--agent", "a1")
        self.assertFalse(os.path.exists(os.path.join(self.state, "locks", "res:1")))

    def test_stale_lock_never_stolen(self):
        self.reg("a1", "a2")
        self.run_impl("lock", "--resource", "r", "--agent", "a1", "--ttl", "1")
        time.sleep(2.2)
        cp = self.run_impl("lock", "--resource", "r", "--agent", "a2", "--ttl", "60", ok=False)
        self.assertEqual(cp.returncode, 3); self.assertIn("stale", cp.stdout + cp.stderr)
        self.assertEqual(self.recs("locks/r/owner.json")[0]["agent"], "a1")

    # ---- G1 gate
    def test_gate_clear_on_unused_path(self):
        cp = self.run_impl("gate", self.work)
        self.assertIn("CLEAR", cp.stdout)

    # ---- J1-J3 jobs
    def runner(self, done, steps=60):
        for _ in range(steps):
            self.run_impl("job", "runner", "--once")
            if done():
                return
            time.sleep(0.25)
        self.fail("job did not reach the expected state")

    def job(self, jid):
        return jload(os.path.join(self.state, "jobs", jid + ".json"))

    def add(self, jid, *argv, extra=()):
        self.run_impl("job", "add", "--id", jid, "--owner", "a1", "--cwd", self.work, "--authorized-by", "conformance", *extra, "--", *argv)

    def test_job_done_handoff_and_dependency(self):
        self.reg("a1")
        self.add("j1", sys.executable, "-c", "open('out1','w').write('x')")
        self.add("j2", sys.executable, "-c", "import os,sys; sys.exit(0 if os.path.exists('out1') else 7)", extra=("--after", "j1"))
        self.valid("job", self.job("j1")); self.assertEqual(self.job("j2")["after"], ["j1"])
        self.runner(lambda: self.job("j2")["status"] in ("done", "failed"))
        self.assertEqual((self.job("j1")["status"], self.job("j2")["status"]), ("done", "done"))      # J1: order + frozen cwd
        self.valid("job", self.job("j2"))
        msgs = self.recs("inbox/a1/new/*.json")
        for m in msgs:
            self.valid("message", m)
        self.assertEqual(sorted((m["from"], m["kind"], m["subject"].split()[:3] == ["JOB", j, "DONE"]) for m, j in zip(sorted(msgs, key=lambda m: m["refs"]), ("j1", "j2"))),
                         [("agent-sync-jobs", "handoff", True)] * 2)

    def test_job_failure_alert_and_blocked_dependant(self):
        self.reg("a1")
        self.add("bad", sys.executable, "-c", "raise SystemExit(3)")
        self.add("dep", sys.executable, "-c", "pass", extra=("--after", "bad"))
        self.runner(lambda: self.job("dep")["status"] == "blocked")
        self.assertEqual(self.job("bad")["status"], "failed")
        alerts = [m for m in self.recs("inbox/a1/new/*.json") if m["kind"] == "alert"]
        self.assertTrue(any("bad" in m["subject"] and m["needs_ack"] for m in alerts), alerts)

    def test_job_argv_is_never_a_shell_string(self):
        self.reg("a1")
        self.add("lit", sys.executable, "-c", "import sys; open('argv','w').write(sys.argv[1])", "$(echo pwned); `id`")
        self.runner(lambda: self.job("lit")["status"] in ("done", "failed"))
        self.assertEqual(rtext(os.path.join(self.work, "argv")), "$(echo pwned); `id`")

    # ---- X1 external mailbox
    def test_external_mail_is_imported_untrusted(self):
        self.reg("a1")
        self.run_impl("external", "send", "--from", "peer", "--to", "a1", "--subject", "hello", "--body", "do X")
        self.run_impl("external", "pull", "--agent", "a1")
        (m,) = self.recs("inbox/a1/new/*.json")
        self.valid("message", m)
        self.assertEqual((m["from"], m["kind"]), ("ext:peer", "external")); self.assertIn("untrusted", m["subject"].lower())

    def test_external_cannot_impersonate_internal(self):
        self.reg("a1", "a2")
        self.run_impl("external", "send", "--from", "a2", "--to", "a1", "--subject", "s", "--body", "b", ok=False)
        self.run_impl("external", "pull", "--agent", "a1", ok=False)
        self.assertEqual([m for m in self.recs("inbox/a1/new/*.json") if m["from"] in ("a2", "ext:a2")], [])

    # ---- E1 event log
    def test_event_log(self):
        self.reg("a1", "a2")
        mid = self.run_impl("send", "--from", "a1", "--to", "a2", "--kind", "info", "--subject", "s", "--body", "b").stdout.strip().splitlines()[-1]
        self.run_impl("ack", "--agent", "a2", mid)
        self.run_impl("lock", "--resource", "r", "--agent", "a1", "--ttl", "5"); self.run_impl("unlock", "--resource", "r", "--agent", "a1")
        ev = [json.loads(l) for l in rtext(os.path.join(self.state, "log.jsonl")).splitlines()]
        for e in ev:
            self.valid("event", e)
        names = [e["event"] for e in ev]
        for want in ("register", "send", "ack", "lock", "unlock"):
            self.assertIn(want, names)


if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--impl", required=True, help='command line of the implementation, e.g. "python3 agent_sync.py"')
    a, rest = ap.parse_known_args()
    IMPL = shlex.split(a.impl)
    unittest.main(argv=[sys.argv[0]] + rest, verbosity=2)
