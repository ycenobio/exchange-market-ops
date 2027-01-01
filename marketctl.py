#!/usr/bin/env python3
import json
import sqlite3
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
import shutil
import subprocess
import sys as _sys
_sys.path.append("/usr/local/lib")
from market_telemetry import emit_market_event

BASE_DIR = Path("/opt/exchange-market-ops")
DB_PATH = BASE_DIR / "market_ops.db"
FAULT_FLAG = BASE_DIR / "inject_fault.flag"
DR_HOST = "192.168.50.10"
DR_DB_REMOTE = "/opt/exchange-market-ops-dr/market_ops_dr.db" 

# Pre-market Exchange OSC startup sequence: (step_id, step_name, depends_on, sla_target_ms)
STARTUP_STEPS = [
    ("STEP-01-CLOCK", "PTP/NTP Clock & Kernel Socket Check", None, 800),
    ("STEP-02-REFDATA", "Ingest Big-Cap Corporate & Index Reference Data", "STEP-01-CLOCK", 1200),
    ("STEP-03-FEEDS", "Synchronize VIX Volatility & OPRA Options Feeds", "STEP-02-REFDATA", 1500),
    ("STEP-04-GATEWAY", "Arm FIX/BOE Order Entry & Matching Engine", "STEP-03-FEEDS", 1000),
    ("STEP-05-CANARY", "Execute Pre-Market Canary Test Trades (35=D -> 35=8)", "STEP-04-GATEWAY", 1200),
    ("STEP-06-OPEN", "Pre-Open Auction & Market Readiness Sign-Off", "STEP-05-CANARY", 800),
]

CORP_REFDATA = [
    ("AAPL", "Apple Inc.", "EQUITY_OPTION", 0.01, 5.0, "ACTIVE"),
    ("MSFT", "Microsoft Corp.", "EQUITY_OPTION", 0.01, 5.0, "ACTIVE"),
    ("NVDA", "NVIDIA Corp.", "EQUITY_OPTION", 0.01, 5.0, "ACTIVE"),
    ("AMZN", "Amazon.com Inc.", "EQUITY_OPTION", 0.01, 5.0, "ACTIVE"),
    ("JPM", "JPMorgan Chase & Co.", "EQUITY_OPTION", 0.01, 5.0, "ACTIVE"),
    ("SPX", "S&P 500 Index Options", "INDEX_OPTION", 0.05, 7.0, "ACTIVE"),
    ("VIX", "Cboe Volatility Index", "VOLATILITY_INDEX", 0.05, 10.0, "ACTIVE"),
    ("ZVZZT", "Cboe Canary Test Symbol", "TEST_PARTITION", 0.01, 20.0, "TEST_ONLY"),
]

def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def init_db() -> sqlite3.Connection:
    BASE_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS market_runs (
            run_id TEXT PRIMARY KEY,
            started_at TEXT NOT NULL,
            active_site TEXT NOT NULL DEFAULT 'PRIMARY_DEBIAN',
            status TEXT NOT NULL
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS startup_steps (
            run_id TEXT NOT NULL,
            step_id TEXT NOT NULL,
            step_name TEXT NOT NULL,
            depends_on TEXT,
            status TEXT NOT NULL,
            rc INTEGER,
            duration_ms INTEGER,
            sla_target_ms INTEGER,
            updated_at TEXT NOT NULL,
            detail TEXT DEFAULT '',
            PRIMARY KEY (run_id, step_id)
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS ref_symbols (
            symbol TEXT PRIMARY KEY,
            company_name TEXT NOT NULL,
            asset_class TEXT NOT NULL,
            tick_size REAL NOT NULL,
            luld_band_pct REAL NOT NULL,
            state TEXT NOT NULL,
            synced_at TEXT NOT NULL
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS feed_sync_state (
            feed_name TEXT PRIMARY KEY,
            primary_seq INTEGER NOT NULL,
            dr_seq INTEGER NOT NULL,
            drift_ms REAL NOT NULL,
            sync_status TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS canary_trades (
            cl_ord_id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL,
            symbol TEXT NOT NULL,
            side TEXT NOT NULL,
            qty INTEGER NOT NULL,
            limit_price REAL NOT NULL,
            exec_status TEXT NOT NULL,
            fill_latency_ms INTEGER NOT NULL,
            created_at TEXT NOT NULL
        )
    """)
    conn.commit()
    return conn

def read_fault() -> str:
    return FAULT_FLAG.read_text(encoding="utf-8").strip() if FAULT_FLAG.exists() else ""

def execute_step(conn: sqlite3.Connection, run_id: str, step_id: str) -> tuple[bool, int, str]:
    fault = read_fault()
    time.sleep(0.2)

    if step_id == "STEP-01-CLOCK":
        return True, 0, "PTP/NTP clock offset +0.42ms (< 1.0ms threshold)"

    if step_id == "STEP-02-REFDATA":
        if fault.startswith("REFDATA"):
            return False, 10, f"Corporate reference feed stale: {fault}"
        now = utc_now()
        for sym, name, cls, tick, band, st in CORP_REFDATA:
            conn.execute(
                "INSERT OR REPLACE INTO ref_symbols VALUES (?, ?, ?, ?, ?, ?, ?)",
                (sym, name, cls, tick, band, st, now),
            )
        conn.commit()
        return True, 0, f"Synced {len(CORP_REFDATA)} symbols (AAPL, MSFT, NVDA, SPX, VIX, ZVZZT)"

    if step_id == "STEP-03-FEEDS":
        if fault.startswith("VIX_DRIFT"):
            conn.execute(
                "INSERT OR REPLACE INTO feed_sync_state VALUES ('VIX_FEED', 482910, 482895, 42.5, 'DRIFT_ALERT', ?)",
                (utc_now(),),
            )
            conn.commit()
            return False, 14, "VIX <-> OPRA watermark drift 42.5ms (15 seq gap > 5.0ms SLA)"
        now = utc_now()
        conn.execute(
            "INSERT OR REPLACE INTO feed_sync_state VALUES ('VIX_FEED', 482910, 482910, 1.2, 'IN_SYNC', ?)",
            (now,),
        )
        conn.execute(
            "INSERT OR REPLACE INTO feed_sync_state VALUES ('OPRA_OPRA', 9914205, 9914205, 1.8, 'IN_SYNC', ?)",
            (now,),
        )
        conn.commit()
        return True, 0, "VIX (seq 482910) & OPRA (seq 9914205) synchronized (drift 1.2ms / 1.8ms)"

    if step_id == "STEP-04-GATEWAY":
        if fault.startswith("GATEWAY"):
            return False, 12, f"FIX/BOE session handshake rejected: {fault}"
        return True, 0, "FIX 4.2/5.0 & BOE order gateways bound; matching engine warm"

    if step_id == "STEP-05-CANARY":
        if fault.startswith("CANARY"):
            return False, 16, f"Canary test order rejected by matching engine: {fault}"
        orders = [
            (f"{run_id}-ORD1", run_id, "ZVZZT", "BUY", 100, 100.00, "FILLED (35=8)", 4),
            (f"{run_id}-ORD2", run_id, "ZVZZT", "SELL", 100, 100.00, "FILLED (35=8)", 3),
        ]
        now = utc_now()
        for cl_id, rid, sym, side, qty, px, st, lat in orders:
            conn.execute(
                "INSERT OR REPLACE INTO canary_trades VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (cl_id, rid, sym, side, qty, px, st, lat, now),
            )
        conn.commit()
        return True, 0, "2/2 FIX canary orders (BUY/SELL 100 ZVZZT @ 100.00) filled in <=4ms; book flat"

    if step_id == "STEP-06-OPEN":
        return True, 0, "All pre-market Exchange OSC gates passed -> MARKET READY FOR BELL"

    return False, 1, "Unknown step"

def get_latest_run_id(conn: sqlite3.Connection) -> str | None:
    row = conn.execute("SELECT run_id FROM market_runs ORDER BY started_at DESC LIMIT 1").fetchone()
    return row[0] if row else None

def run_sequence(conn: sqlite3.Connection, run_id: str) -> int:
    blocked = False
    for step_id, step_name, dep, sla_ms in STARTUP_STEPS:
        row = conn.execute(
            "SELECT status FROM startup_steps WHERE run_id=? AND step_id=?",
            (run_id, step_id),
        ).fetchone()
        if row and row[0] == "ENDED_OK":
            continue
        if blocked:
            conn.execute(
                "UPDATE startup_steps SET status='BLOCKED_UPSTREAM', updated_at=? WHERE run_id=? AND step_id=?",
                (utc_now(), run_id, step_id),
            )
            continue

        t0 = time.monotonic()
        ok, rc, detail = execute_step(conn, run_id, step_id)
        dur_ms = int((time.monotonic() - t0) * 1000)
        new_status = "ENDED_OK" if ok else "ENDED_NOT_OK"
        conn.execute(
            """
            UPDATE startup_steps
            SET status=?, rc=?, duration_ms=?, updated_at=?, detail=?
            WHERE run_id=? AND step_id=?
            """,
            (new_status, rc, dur_ms, utc_now(), detail, run_id, step_id),
        )
        if not ok:
            blocked = True
            emit_market_event(
                "MARKET_GATE_HOLD",
                run_id,
                "PRIMARY_DEBIAN",
                f"Pre-market gate {step_id} failed (RC={rc}): {detail}",
                severity="HIGH",
                extra={"step_id": step_id, "rc": rc},
            )

    overall = "PREOPEN_HOLD" if blocked else "MARKET_OPEN_READY"
    conn.execute("UPDATE market_runs SET status=? WHERE run_id=?", (overall, run_id))
    conn.commit()
    return 1 if blocked else 0

def cmd_startup(conn: sqlite3.Connection) -> int:
    run_id = f"MKT-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}"
    now = utc_now()
    conn.execute("INSERT INTO market_runs VALUES (?, ?, 'PRIMARY_DEBIAN', 'STARTING')", (run_id, now))
    for step_id, step_name, dep, sla_ms in STARTUP_STEPS:
        conn.execute(
            "INSERT INTO startup_steps VALUES (?, ?, ?, ?, 'PENDING', NULL, NULL, ?, ?, '')",
            (run_id, step_id, step_name, dep, sla_ms, now),
        )
    conn.commit()
    rc = run_sequence(conn, run_id)
    cmd_status(conn, run_id)
    return rc

def cmd_resume(conn: sqlite3.Connection) -> int:
    run_id = get_latest_run_id(conn)
    if not run_id:
        print("No market runs found. Run: marketctl startup")
        return 1
    conn.execute(
        "UPDATE startup_steps SET status='PENDING' WHERE run_id=? AND status IN ('ENDED_NOT_OK', 'BLOCKED_UPSTREAM')",
        (run_id,),
    )
    conn.commit()
    rc = run_sequence(conn, run_id)
    cmd_status(conn, run_id)
    return rc

def cmd_status(conn: sqlite3.Connection, run_id: str | None = None) -> int:
    target = run_id or get_latest_run_id(conn)
    if not target:
        print("No market runs recorded yet. Run: marketctl startup")
        return 0
    r = conn.execute(
        "SELECT run_id, started_at, active_site, status FROM market_runs WHERE run_id=?",
        (target,),
    ).fetchone()
    print(f"\n=== Exchange OSC Market Run: {r[0]} | Site: {r[2]} | State: {r[3]} ===")
    print(f"{'STEP ID':<17} {'STATUS':<18} {'RC':<4} {'DUR/SLA':<13} {'DETAIL'}")
    print("-" * 105)
    for row in conn.execute(
        "SELECT step_id, status, rc, duration_ms, sla_target_ms, detail FROM startup_steps WHERE run_id=? ORDER BY rowid",
        (target,),
    ):
        rc_s = str(row[2]) if row[2] is not None else "-"
        dur_s = f"{row[3]}/{row[4]}ms" if row[3] is not None else f"-/{row[4]}ms"
        print(f"{row[0]:<17} {row[1]:<18} {rc_s:<4} {dur_s:<13} {row[5]}")
    return 0

def cmd_refdata(conn: sqlite3.Connection) -> int:
    print(f"\n{'SYMBOL':<8} {'COMPANY / INDEX':<28} {'CLASS':<18} {'TICK':<7} {'LULD%':<7} {'STATE'}")
    print("-" * 82)
    for row in conn.execute("SELECT symbol, company_name, asset_class, tick_size, luld_band_pct, state FROM ref_symbols ORDER BY rowid"):
        print(f"{row[0]:<8} {row[1]:<28} {row[2]:<18} {row[3]:<7.2f} {row[4]:<7.1f} {row[5]}")
    return 0

def cmd_feeds(conn: sqlite3.Connection) -> int:
    print(f"\n{'FEED':<15} {'PRIMARY_SEQ':<14} {'DR_SEQ':<14} {'DRIFT_MS':<10} {'STATUS':<14} {'UPDATED (UTC)'}")
    print("-" * 92)
    for row in conn.execute("SELECT feed_name, primary_seq, dr_seq, drift_ms, sync_status, updated_at FROM feed_sync_state"):
        print(f"{row[0]:<15} {row[1]:<14} {row[2]:<14} {row[3]:<10.1f} {row[4]:<14} {row[5]}")
    return 0

def cmd_canary(conn: sqlite3.Connection) -> int:
    print(f"\n{'CL_ORD_ID':<25} {'SYM':<7} {'SIDE':<6} {'QTY':<6} {'PRICE':<9} {'EXEC_STATUS':<15} {'LAT(ms)'}")
    print("-" * 82)
    for row in conn.execute(
        "SELECT cl_ord_id, symbol, side, qty, limit_price, exec_status, fill_latency_ms FROM canary_trades ORDER BY created_at DESC LIMIT 6"
    ):
        print(f"{row[0]:<25} {row[1]:<7} {row[2]:<6} {row[3]:<6} {row[4]:<9.2f} {row[5]:<15} {row[6]}")
    return 0

def cmd_replicate(conn: sqlite3.Connection) -> int:
    run_id = get_latest_run_id(conn) or "NO_RUN"
    snap = BASE_DIR / "market_ops_sync.snap"
    bconn = sqlite3.connect(snap)
    conn.backup(bconn)
    bconn.close()
    t0 = time.monotonic()
    res = subprocess.run(
        ["scp", "-q", "-o", "ConnectTimeout=5", str(snap), f"yovanny@{DR_HOST}:{DR_DB_REMOTE}"],
        capture_output=True, text=True
    )
    snap.unlink(missing_ok=True)
    lag_ms = int((time.monotonic() - t0) * 1000)
    if res.returncode != 0:
        print(f"[!] DR replication failed: {res.stderr.strip()}")
        return 1
    now = utc_now()
    conn.execute("UPDATE feed_sync_state SET dr_seq=primary_seq, drift_ms=?, sync_status='IN_SYNC', updated_at=?", (round(lag_ms / 10.0, 1), now))
    conn.commit()
    emit_market_event(
        "MARKET_DR_SYNC",
        run_id,
        "PRIMARY_DEBIAN",
        f"Replicated VIX/OPRA & refdata snapshot to DR_DC1 ({DR_HOST}) in {lag_ms}ms",
        severity="INFO",
        extra={"replication_ms": lag_ms},
    )
    print(f"[+] DR Replication OK -> {DR_HOST}:{DR_DB_REMOTE} (transfer={lag_ms}ms)")
    cmd_feeds(conn)
    return 0

def cmd_failover(conn: sqlite3.Connection) -> int:
    run_id = get_latest_run_id(conn)
    if not run_id:
        print("No active market run. Run: marketctl startup")
        return 1
    t0 = time.monotonic()
    if cmd_replicate(conn) != 0:
        return 1
    now = utc_now()
    conn.execute("UPDATE market_runs SET active_site='DR_DC1', status='DR_ACTIVE' WHERE run_id=?", (run_id,))
    conn.execute(
        "INSERT OR REPLACE INTO canary_trades VALUES (?, ?, 'ZVZZT', 'BUY', 100, 100.00, 'FILLED_DR (35=8)', 5, ?)",
        (f"{run_id}-DR-ORD1", run_id, now),
    )
    conn.commit()
    # Stamp DR_ACTIVE directly into the DR database on dc1
    subprocess.run(
        ["ssh", f"yovanny@{DR_HOST}", f"python3 -c \"import sqlite3; c=sqlite3.connect('{DR_DB_REMOTE}'); c.execute('UPDATE market_runs SET active_site=\\'DR_DC1\\', status=\\'DR_ACTIVE\\' WHERE run_id=?', ('{run_id}',)); c.commit()\""],
        check=True
    )
    failover_sec = round(time.monotonic() - t0, 2)
    detail = f"Primary-to-DR failover completed in {failover_sec}s (<45s RTO); DR_DC1 ({DR_HOST}) active & canary verified"
    emit_market_event(
        "MARKET_DR_FAILOVER",
        run_id,
        "DR_DC1",
        detail,
        severity="CRITICAL",
        extra={"failover_seconds": failover_sec},
    )
    print(f"[!] {detail}")
    cmd_status(conn, run_id)
    return 0

def cmd_failback(conn: sqlite3.Connection) -> int:
    run_id = get_latest_run_id(conn)
    if not run_id:
        print("No active market run.")
        return 1
    conn.execute("UPDATE market_runs SET active_site='PRIMARY_DEBIAN', status='MARKET_OPEN_READY' WHERE run_id=?", (run_id,))
    conn.commit()
    cmd_replicate(conn)
    detail = f"Market control failed back to PRIMARY_DEBIAN for {run_id}; DR_DC1 returned to warm standby"
    emit_market_event("MARKET_DR_FAILBACK", run_id, "PRIMARY_DEBIAN", detail, severity="INFO")
    print(f"[+] {detail}")
    cmd_status(conn, run_id)
    return 0

def main() -> int:
    conn = init_db()
    args = sys.argv[1:]
    if not args or args[0] == "status":
        return cmd_status(conn)
    if args[0] == "startup":
        return cmd_startup(conn)
    if args[0] == "resume":
        return cmd_resume(conn)
    if args[0] == "refdata":
        return cmd_refdata(conn)
    if args[0] == "feeds":
        return cmd_feeds(conn)
    if args[0] == "canary":
        return cmd_canary(conn)
    if args[0] == "replicate":
        return cmd_replicate(conn)
    if args[0] == "failover":
        return cmd_failover(conn)
    if args[0] == "failback":
        return cmd_failback(conn)
    if args[0] == "fault":
        if len(args) >= 2 and args[1] == "clear":
            FAULT_FLAG.unlink(missing_ok=True)
            print("[+] Fault flag cleared.")
            return 0
        msg = " ".join(args[1:]).upper() if len(args) > 1 else "VIX_DRIFT"
        FAULT_FLAG.write_text(msg, encoding="utf-8")
        print(f"[!] Armed market fault: {msg}")
        return 0
    print("Usage: marketctl [startup | resume | status | refdata | feeds | canary | replicate | failover --dr | failback | fault <REFDATA|VIX_DRIFT|GATEWAY|CANARY|clear>]")
    return 1

if __name__ == "__main__":
    sys.exit(main())
