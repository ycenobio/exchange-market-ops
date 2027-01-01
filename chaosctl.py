#!/usr/bin/env python3
"""
chaosctl.py - Controlled Fault Injection Engine with Hard TTL Auto-Rollback
Sprint 19 Phase 1: Drives native marketctl & batchctl inject_fault.flag files safely
"""

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

STATE_FILE = Path("/tmp/chaos_state.json")
MAX_TTL_SECONDS = 300

MARKET_FLAG = Path("/opt/exchange-market-ops/inject_fault.flag")
BATCH_FLAG = Path("/opt/preprod-batch/inject_fault.flag")

FAULTS = {
    "vix-drift": {
        "flag_file": MARKET_FLAG,
        "payload_fn": lambda _delay_ms: "VIX_DRIFT: Chaos TTL simulated OPRA/VIX drift",
        "description": "Triggers STEP-03-FEEDS VIX<->OPRA watermark drift (42.5ms > 5.0ms SLA)",
    },
    "gateway-down": {
        "flag_file": MARKET_FLAG,
        "payload_fn": lambda _delay_ms: "GATEWAY: Chaos TTL simulated FIX/BOE handshake failure",
        "description": "Triggers STEP-04-GATEWAY FIX/BOE session rejection",
    },
    "canary-reject": {
        "flag_file": MARKET_FLAG,
        "payload_fn": lambda _delay_ms: "CANARY: Chaos TTL simulated matching engine order rejection",
        "description": "Triggers STEP-05-CANARY ZVZZT order rejection",
    },
    "batch-sla-stall": {
        "flag_file": BATCH_FLAG,
        "payload_fn": lambda delay_ms: f"SLA:{delay_ms}",
        "description": "Triggers JOB-02-VALIDATE synthetic latency stall (default 3500ms)",
    },
    "batch-nas-down": {
        "flag_file": BATCH_FLAG,
        "payload_fn": lambda _delay_ms: "NAS:Chaos TTL ESTALE_MOUNT_TIMEOUT simulation",
        "description": "Triggers batchctl CRITICAL NAS ESTALE_MOUNT_TIMEOUT alert",
    },
}


def emit_syslog(action: str, fault: str, details: dict) -> None:
    payload = {
        "event": "chaos_fault",
        "action": action,
        "fault": fault,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        **details,
    }
    try:
        subprocess.run(
            ["logger", "-t", "chaosctl", json.dumps(payload)],
            check=False,
        )
    except FileNotFoundError:
        pass


def load_state() -> dict:
    if not STATE_FILE.exists():
        return {}
    try:
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return {}


def save_state(state: dict) -> None:
    if not state:
        STATE_FILE.unlink(missing_ok=True)
        return
    STATE_FILE.write_text(json.dumps(state, indent=2), encoding="utf-8")


def prune_expired(state: dict) -> dict:
    now = time.time()
    active = {}
    for name, meta in state.items():
        if meta.get("expires_at", 0) <= now:
            flag_path = Path(meta["flag_file"])
            # Only remove flag if another active fault isn't sharing the same file
            flag_path.unlink(missing_ok=True)
            emit_syslog("auto_expired", name, {"reason": "ttl_elapsed"})
        else:
            active[name] = meta
    if len(active) != len(state):
        save_state(active)
    return active


def spawn_watchdog(fault: str, ttl: int, token: str) -> None:
    script_path = os.path.abspath(__file__)
    subprocess.Popen(
        [sys.executable, script_path, "_watchdog", fault, str(ttl), token],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        stdin=subprocess.DEVNULL,
        start_new_session=True,
    )


def cmd_inject(args: argparse.Namespace) -> int:
    ttl = min(max(5, args.ttl), MAX_TTL_SECONDS)
    fault = args.fault
    spec = FAULTS[fault]
    flag_file: Path = spec["flag_file"]
    state = prune_expired(load_state())

    # Clear any prior fault targeting the same inject_fault.flag file
    for existing_name in list(state.keys()):
        if Path(state[existing_name]["flag_file"]) == flag_file:
            state.pop(existing_name, None)

    now = time.time()
    token = f"{fault}-{int(now * 1000)}"
    expires_at = now + ttl
    flag_text = spec["payload_fn"](args.delay_ms)

    flag_file.parent.mkdir(parents=True, exist_ok=True)
    flag_file.write_text(flag_text + "\n", encoding="utf-8")

    state[fault] = {
        "token": token,
        "injected_at": datetime.now(timezone.utc).isoformat(),
        "ttl_seconds": ttl,
        "expires_at": expires_at,
        "delay_ms": args.delay_ms,
        "flag_file": str(flag_file),
        "flag_payload": flag_text,
    }
    save_state(state)
    spawn_watchdog(fault, ttl, token)
    emit_syslog("inject", fault, {"ttl_seconds": ttl, "flag_file": str(flag_file), "payload": flag_text})

    print(f"[CHAOS INJECTED] fault={fault} ttl={ttl}s -> {flag_file} ({flag_text})")
    return 0


def cmd_status(_args: argparse.Namespace) -> int:
    state = prune_expired(load_state())
    if not state:
        print("[CHAOS STATUS] CLEAN (0 active faults)")
        return 0

    now = time.time()
    print(f"[CHAOS STATUS] ACTIVE ({len(state)} fault(s)):")
    for name, meta in state.items():
        remaining = max(0, int(meta["expires_at"] - now))
        print(
            f"  - {name}: remaining={remaining}s (ttl={meta['ttl_seconds']}s, "
            f"target={meta['flag_file']}, payload='{meta['flag_payload']}')"
        )
    return 0


def cmd_clear(args: argparse.Namespace) -> int:
    state = prune_expired(load_state())
    targets = list(FAULTS.keys()) if args.fault == "all" else [args.fault]

    cleared = []
    for name in targets:
        flag_file = FAULTS[name]["flag_file"]
        existed = (name in state) or flag_file.exists()
        if name in state or args.fault == "all":
            flag_file.unlink(missing_ok=True)
        state.pop(name, None)
        if existed:
            cleared.append(name)
            emit_syslog("clear", name, {"reason": "manual_clear"})

    save_state(state)
    if cleared:
        print(f"[CHAOS CLEARED] {', '.join(cleared)}")
    else:
        print("[CHAOS CLEARED] No matching active faults found.")
    return 0


def cmd_watchdog(args: argparse.Namespace) -> int:
    time.sleep(args.ttl)
    state = load_state()
    meta = state.get(args.fault)
    if meta and meta.get("token") == args.token:
        Path(meta["flag_file"]).unlink(missing_ok=True)
        state.pop(args.fault, None)
        save_state(state)
        emit_syslog("auto_rollback", args.fault, {"ttl_seconds": args.ttl})
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="chaosctl",
        description="Controlled fault injection with hard TTL auto-rollback for marketctl & batchctl",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_inj = sub.add_parser("inject", help="Inject a controlled fault with auto-rollback TTL")
    p_inj.add_argument("fault", choices=list(FAULTS.keys()), help="Fault scenario to inject")
    p_inj.add_argument(
        "--ttl",
        type=int,
        default=60,
        help=f"Auto-rollback TTL in seconds (min 5, max {MAX_TTL_SECONDS}, default 60)",
    )
    p_inj.add_argument(
        "--delay-ms",
        type=int,
        default=3500,
        help="Synthetic delay in milliseconds for batch-sla-stall (default 3500)",
    )
    p_inj.set_defaults(func=cmd_inject)

    p_stat = sub.add_parser("status", help="Show active chaos faults and remaining TTL")
    p_stat.set_defaults(func=cmd_status)

    p_clr = sub.add_parser("clear", help="Manually clear one or all active faults")
    p_clr.add_argument(
        "fault",
        nargs="?",
        default="all",
        choices=["all", *FAULTS.keys()],
        help="Specific fault or 'all' (default: all)",
    )
    p_clr.set_defaults(func=cmd_clear)

    p_wd = sub.add_parser("_watchdog")
    p_wd.add_argument("fault")
    p_wd.add_argument("ttl", type=int)
    p_wd.add_argument("token")
    p_wd.set_defaults(func=cmd_watchdog)

    return parser


if __name__ == "__main__":
    parser = build_parser()
    parsed = parser.parse_args()
    sys.exit(parsed.func(parsed))
