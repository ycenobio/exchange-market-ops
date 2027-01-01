import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

PROJECT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_DIR))

import chaosctl

WORKER = PROJECT_DIR / "remediation_worker.py"


class TestChaosAndSelfHeal(unittest.TestCase):
    def test_chaosctl_inject_status_and_clear(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            fake_state = tmp_path / "chaos_state.json"
            fake_flag = tmp_path / "inject_fault.flag"
            fake_faults = {
                "vix-drift": {
                    "flag_file": fake_flag,
                    "payload_fn": lambda _d: "VIX_DRIFT: unittest simulated drift",
                    "description": "test",
                }
            }
            with (
                patch.object(chaosctl, "STATE_FILE", fake_state),
                patch.object(chaosctl, "MARKET_FLAG", fake_flag),
                patch.object(chaosctl, "FAULTS", fake_faults),
                patch.object(chaosctl, "spawn_watchdog"),
                patch.object(chaosctl, "emit_syslog"),
            ):
                parser = chaosctl.build_parser()
                rc_inj = chaosctl.cmd_inject(parser.parse_args(["inject", "vix-drift", "--ttl", "30"]))
                self.assertEqual(rc_inj, 0)
                self.assertTrue(fake_flag.exists())
                self.assertIn("VIX_DRIFT", fake_flag.read_text(encoding="utf-8"))

                rc_clr = chaosctl.cmd_clear(parser.parse_args(["clear", "vix-drift"]))
                self.assertEqual(rc_clr, 0)
                self.assertFalse(fake_flag.exists())
                self.assertFalse(fake_state.exists())

    def test_remediation_worker_rejects_unapproved_runbook(self):
        res = subprocess.run(
            [sys.executable, str(WORKER), "DROP_PRODUCTION_DB", "INC-TEST-001"],
            capture_output=True,
            text=True,
        )
        self.assertEqual(res.returncode, 1)
        payload = json.loads(res.stdout.strip())
        self.assertEqual(payload["status"], "DENIED")


if __name__ == "__main__":
    unittest.main()
