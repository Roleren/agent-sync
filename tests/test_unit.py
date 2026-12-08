"""Unit tests of the reference implementation beyond the black-box conformance suite."""
import glob, json, os, shutil, subprocess, sys, time, unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from helpers import Instance  # noqa: E402


class Versioning(Instance):
    def test_version_file_written_and_foreign_major_refused(self):
        self.sync("register", "--agent", "a1", "--tool", "t")
        with open(os.path.join(self.state, "PROTOCOL_VERSION")) as f:
            self.assertEqual(f.read().strip(), "1.0")
        self.assertIn("protocol 1.0", self.sync("version").stdout)
        with open(os.path.join(self.state, "PROTOCOL_VERSION"), "w") as f:
            f.write("2.0\n")
        cp = self.sync("send", "--from", "a1", "--to", "a1", "--subject", "s", "--body", "b", ok=False)
        self.assertNotEqual(cp.returncode, 0)
        self.assertIn("2.0", cp.stderr)
        self.sync("inbox", "--agent", "a1")                      # reading a 2.x instance is still allowed


class Messages(Instance):
    def test_json_outputs(self):
        self.sync("register", "--agent", "a1", "--tool", "t"); self.sync("register", "--agent", "a2", "--tool", "t")
        mid = self.sync("send", "--from", "a1", "--to", "a2", "--kind", "request", "--needs-ack",
                        "--subject", "s", "--body", "b").stdout.strip()
        ms = json.loads(self.sync("inbox", "--agent", "a2", "--json").stdout)
        self.assertEqual([m["id"] for m in ms], [mid])
        self.assertEqual(json.loads(self.sync("show", "--agent", "a2", mid, "--json").stdout)["body"], "b")
        st = json.loads(self.sync("status", "--json").stdout)
        self.assertEqual([m["id"] for m in st["open_requests"]], [mid])
        self.assertEqual(st["agents"]["a2"]["unread"], 1)

    def test_wait_times_out_with_exit_2_and_returns_on_mail(self):
        self.sync("register", "--agent", "a1", "--tool", "t")
        self.assertEqual(self.sync("wait", "--agent", "a1", "--timeout", "0.5", "--poll", "0.1", ok=False).returncode, 2)
        self.sync("send", "--from", "x", "--to", "a1", "--subject", "hello", "--body", "b")
        self.assertIn("hello", self.sync("wait", "--agent", "a1", "--timeout", "5", "--poll", "0.1").stdout)

    def test_register_extension_object_is_kept(self):
        self.sync("register", "--agent", "a1", "--tool", "t", "--x", "board=ops", "--x", "n=3")
        self.sync("heartbeat", "--agent", "a1", "--state", "working")
        with open(os.path.join(self.state, "agents", "a1.json")) as f:
            self.assertEqual(json.load(f)["x"], {"board": "ops", "n": 3})

    def test_send_to_external_agent_is_routed_to_mailbox(self):
        self.sync("register", "--agent", "a1", "--tool", "t")
        os.makedirs(os.path.join(self.mailbox, "to_external", "peer"))
        self.sync("send", "--from", "a1", "--to", "peer", "--subject", "hi", "--body", "b")
        self.assertEqual(len(glob.glob(os.path.join(self.mailbox, "to_external", "peer", "*.json"))), 1)
        self.assertFalse(os.path.exists(os.path.join(self.state, "inbox", "peer")))


class Hooks(Instance):
    def test_hook_gets_event_and_failure_does_not_fail_action(self):
        d = os.path.join(self.state, "hooks.d", "job_add"); os.makedirs(d)
        out = os.path.join(self.tmp, "hook.json")
        for name, body in (("10-record", "cat > %s\n" % out), ("20-fail", "exit 9\n")):
            p = os.path.join(d, name)
            with open(p, "w") as f:
                f.write("#!/bin/sh\n" + body)
            os.chmod(p, 0o755)
        self.sync("register", "--agent", "a1", "--tool", "t")
        self.add("j1", sys.executable, "-c", "pass", extra=("--x", "task=T-1"))
        with open(out) as f:
            ev = json.load(f)
        self.assertEqual((ev["event"], ev["job"]), ("job_add", "j1"))
        self.assertEqual(self.job("j1")["x"], {"task": "T-1"})


class Jobs(Instance):
    def setUp(self):
        super().setUp()
        self.sync("register", "--agent", "a1", "--tool", "t")

    def test_retry_then_success(self):
        code = "import os; n=os.path.exists('tried'); open('tried','w').close(); raise SystemExit(0 if n else 1)"
        self.add("r", sys.executable, "-c", code, extra=("--retries", "1"))
        self.run_until(lambda: self.job("r")["status"] in ("done", "failed"))
        j = self.job("r")
        self.assertEqual((j["status"], j["attempts"], [h["code"] for h in j["history"]]), ("done", 2, [1, 0]))

    def test_hold_release_and_owner_only_fields(self):
        self.add("h", sys.executable, "-c", "pass", extra=("--hold",))
        self.sync("job", "runner", "--once")
        self.assertEqual(self.job("h")["status"], "held")
        self.sync("job", "release", "h", "--by", "a1")
        self.run_until(lambda: self.job("h")["status"] == "done")
        self.assertNotEqual(self.sync("job", "hold", "h", "--by", "a1", ok=False).returncode, 0)

    def test_service_job_does_not_take_a_slot(self):
        self.add("svc", sys.executable, "-c", "import time; time.sleep(30)", extra=("--service",))
        self.add("work", sys.executable, "-c", "pass")
        self.run_until(lambda: self.job("work")["status"] == "done", args=("--max-parallel", "1"))
        self.assertEqual(self.job("svc")["status"], "running")
        self.sync("job", "cancel", "svc", "--by", "a1")
        self.assertEqual(self.job("svc")["status"], "cancelled")

    def test_cancel_kills_running_job(self):
        self.add("long", sys.executable, "-c", "import time; open('started','w').close(); time.sleep(60)")
        self.run_until(lambda: os.path.exists(os.path.join(self.work, "started")))
        pid = self.job("long")["pid"]
        self.sync("job", "cancel", "long", "--by", "a1")
        for _ in range(40):
            self.sync("job", "runner", "--once")
            try:
                os.kill(pid, 0)
            except OSError:
                break
            time.sleep(0.25)
        else:
            self.fail("job process still alive")
        self.assertEqual(self.job("long")["status"], "cancelled")

    def test_reap_descendants(self):
        code = ("import subprocess, sys; p = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(120)']);"
                "open('child','w').write(str(p.pid))")
        self.add("reap", sys.executable, "-c", code, extra=("--reap-descendants",))
        self.run_until(lambda: self.job("reap")["status"] in ("done", "failed"))
        self.assertEqual(self.job("reap")["status"], "done")
        with open(os.path.join(self.work, "child")) as f:
            child = int(f.read())
        time.sleep(0.5)
        try:
            with open("/proc/%d/stat" % child) as f:
                alive = f.read().rsplit(")", 1)[1].split()[0] != "Z"
        except OSError:
            alive = False
        self.assertFalse(alive, "left-behind child was not reaped")

    def test_bad_ids_and_shell_string_refused(self):
        self.assertNotEqual(self.sync("job", "add", "--id", "../x", "--owner", "a1", "--cwd", self.work,
                                      "--authorized-by", "t", "--", "true", ok=False).returncode, 0)
        self.assertNotEqual(self.sync("job", "add", "--id", "j", "--owner", "a1", "--cwd", self.work,
                                      "--authorized-by", "t", "--argv-json", '"echo hi"', ok=False).returncode, 0)


@unittest.skipUnless(shutil.which("openssl") and subprocess.run(["openssl", "genpkey", "-algorithm", "ed25519"],
                     capture_output=True).returncode == 0, "openssl with ed25519 not available")
class Signatures(Instance):
    def test_signed_pinned_sender_verified_and_forgery_rejected(self):
        self.sync("register", "--agent", "a1", "--tool", "t")
        peer_env = dict(self.env, AGENT_SYNC_KEYDIR=os.path.join(self.tmp, "peerkeys"))
        pub = self.sync("external", "keygen", "--agent", "peer", env=peer_env).stdout.strip().splitlines()[-1].split()[1]
        self.sync("external", "trust", "--agent", "peer", "--pubkey", pub)
        self.sync("external", "send", "--from", "peer", "--to", "a1", "--subject", "signed", "--body", "b", env=peer_env)
        self.sync("external", "send", "--from", "peer", "--to", "a1", "--subject", "forged", "--body", "b")   # no key
        self.sync("external", "pull", "--agent", "a1")
        ms = json.loads(self.sync("inbox", "--agent", "a1", "--json").stdout)
        self.assertEqual([(m["from"], m["verified"]) for m in ms], [("signed:peer", True)])
        with open(os.path.join(self.state, "log.jsonl")) as f:
            self.assertIn("external_rejected", f.read())


if __name__ == "__main__":
    unittest.main(verbosity=2)
