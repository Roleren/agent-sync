"""Runs the black-box conformance suite against this package (and against any implementation listed in
AGENT_SYNC_CONFORMANCE_IMPLS, one command line per ';')."""
import os, subprocess, sys, unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SUITE = os.path.join(ROOT, "conformance", "run.py")


class ConformanceSuite(unittest.TestCase):
    def check(self, impl):
        cp = subprocess.run([sys.executable, SUITE, "--impl", impl], capture_output=True, text=True, timeout=900)
        self.assertEqual(cp.returncode, 0, "%s\n%s" % (impl, cp.stderr[-4000:]))

    def test_reference_implementation(self):
        self.check("%s %s" % (sys.executable, os.path.join(ROOT, "src", "agent_sync", "cli.py")))

    def test_other_implementations(self):
        for impl in filter(None, (x.strip() for x in os.environ.get("AGENT_SYNC_CONFORMANCE_IMPLS", "").split(";"))):
            with self.subTest(impl=impl):
                self.check(impl)


if __name__ == "__main__":
    unittest.main(verbosity=2)
