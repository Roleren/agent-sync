import json, os, shutil, subprocess, sys, tempfile, time, unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CLI = os.path.join(ROOT, "src", "agent_sync", "cli.py")


class Instance(unittest.TestCase):
    """A throw-away state dir, mailbox and key dir per test; never a live instance."""

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="agent-sync-test-")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.state = os.path.join(self.tmp, "state")
        self.mailbox = os.path.join(self.tmp, "mailbox")
        self.work = os.path.join(self.tmp, "work"); os.makedirs(self.work)
        self.env = dict(os.environ, AGENT_SYNC_HOME=self.state, AGENT_SYNC_EXTERNAL=self.mailbox,
                        AGENT_SYNC_KEYDIR=os.path.join(self.tmp, "keys"), AGENT_SYNC_SESSION="unit")

    def sync(self, *args, ok=True, env=None):
        cp = subprocess.run([sys.executable, CLI] + list(args), env=env or self.env, capture_output=True, text=True, timeout=120)
        if ok and cp.returncode:
            self.fail("%s -> exit %s\n%s%s" % (args, cp.returncode, cp.stdout, cp.stderr))
        return cp

    def job(self, jid):
        with open(os.path.join(self.state, "jobs", jid + ".json")) as f:
            return json.load(f)

    def run_until(self, cond, steps=80, args=()):
        for _ in range(steps):
            self.sync("job", "runner", "--once", *args)
            if cond():
                return
            time.sleep(0.25)
        self.fail("condition not reached")

    def add(self, jid, *argv, extra=()):
        return self.sync("job", "add", "--id", jid, "--owner", "a1", "--cwd", self.work, "--authorized-by", "test",
                         *extra, "--", *argv)
