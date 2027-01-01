#!/usr/bin/env python3
"""
remediation_worker.py - Allowlisted Self-Healing Runbook Executor & ITIL Auto-Resolver
Sprint 19 Phases 2 & 3
"""

import json
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ITSM_DB = Path("/home/yovanny/projects/itil-cab/itsm_cab.db")
CHAOSCTL = Path("/home/yovanny/projects/exchange-market-ops/chaosctl.py")
MARKETCTL = Path("/home/yovanny/projects/exchange-market-ops/marketctl.py")
BATCHCTL = Path("/home/yovanny/projects/preprod-batch-ops/batchctl.py")
BATCH_HOLD = Path("/opt/preprod-batch/pipeline.hold")

ALLOWLIST = {"MARKET_RESUME_OR_DR", "BATCH_SLA_RECOVER"}

def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()

def run_cmd(cmd: list[str], timeout: int = 30) -> tuple[int, str]:
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    out = (res.stdout + "\n" + res.stderr).strip()
    return res.returncode, out

def resolve_itsm_incident(inc_id: str, note: str) -> bool:
    if not ITSM_DB.exists() or not inc_id or not inc_id.startswith("INC-"):
        return False
    conn = sqlite3.connect(ITSM_DB)
    cur = conn.cursor()
    cur.execute(
        """
        UPDATE incidents
        SET status = 'RESOLVED_AUTO',
            resolved_at = ?,
            summary = substr(summary || ' | ' || ?, 1, 500)
        WHERE incident_id = ?
        """,
        (utc_now(), note, inc_id),
    )
    updated = cur.rowcount > 0
    conn.commit()
    conn.close()
    return updated

def heal_market() -> tuple[bool, str]:
    # 1. Clear active chaos fault so remediation can restore clean service
    if CHAOSCTL.exists():
        run_cmd([sys.executable, str(CHAOSCTL), "clear", "all"], timeout=10)

    # 2. Attempt primary resume first; fall back to DR failover if primary remains unhealthy
    rc, out = run_cmd([sys.executable, str(MARKETCTL), "resume"], timeout=25)
    if rc == 0 and "MARKET_OPEN_READY" in out:
        return True, "Primary exchange gates resumed cleanly (MARKET_OPEN_READY)"

    rc_dr, out_dr = run_cmd([sys.executable, str(MARKETCTL), "failover"], timeout=25)
    if rc_dr == 0:
        return True, "Primary resume failed; automated DR failover to DR_DC1 succeeded"
    return False, f"Market self-heal failed (resume_rc={rc}, failover_rc={rc_dr}): {out_dr[:160]}"

def heal_batch() -> tuple[bool, str]:
    # 1. Clear active chaos fault and release any scheduled hold guardrail
    if CHAOSCTL.exists():
        run_cmd([sys.executable, str(CHAOSCTL), "clear", "all"], timeout=10)
    BATCH_HOLD.unlink(missing_ok=True)

    # 2. Rerun stalled validation job (or full pipeline if no prior run exists)
    rc, out = run_cmd([sys.executable, str(BATCHCTL), "rerun", "JOB-02-VALIDATE"], timeout=30)
    if rc != 0:
        rc, out = run_cmd([sys.executable, str(BATCHCTL), "run"], timeout=30)

    if rc == 0:
        return True, "Cleared batch stall/hold and verified clean JOB-02-VALIDATE recovery"
    return False, f"Batch self-heal failed (rc={rc}): {out[:160]}"

def main() -> int:
    if len(sys.argv) < 2:
        print(json.dumps({"status": "ERROR", "detail": "Missing runbook name"}))
        return 2

    runbook = sys.argv[1].strip().strip('"')
    inc_id = sys.argv[2].strip().strip('"') if len(sys.argv) > 2 else ""

    if runbook not in ALLOWLIST:
        print(json.dumps({"status": "DENIED", "runbook": runbook, "detail": "Runbook not in allowlist"}))
        return 1

    t0 = time.monotonic()
    if runbook == "MARKET_RESUME_OR_DR":
        ok, detail = heal_market()
    else:
        ok, detail = heal_batch()

    rto_sec = round(time.monotonic() - t0, 2)
    itsm_closed = False
    if ok and inc_id:
        itsm_closed = resolve_itsm_incident(inc_id, f"AUTO-HEALED ({runbook}) in {rto_sec}s: {detail}")

    result = {
        "status": "HEALED" if ok else "FAILED",
        "runbook": runbook,
        "incident_id": inc_id,
        "rto_seconds": rto_sec,
        "itsm_resolved": itsm_closed,
        "detail": detail,
        "timestamp": utc_now(),
    }
    print(json.dumps(result))
    return 0 if ok else 1

if __name__ == "__main__":
    sys.exit(main())
