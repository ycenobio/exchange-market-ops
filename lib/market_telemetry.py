#!/usr/bin/env python3
import json
import socket
from datetime import datetime, timezone

SIEM_HOST = "192.168.50.10"
SIEM_PORT = 5514

def get_local_ip() -> str:
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect((SIEM_HOST, SIEM_PORT))
            return s.getsockname()[0]
    except Exception:
        return "192.168.50.2"

def emit_market_event(
    event_type: str,
    run_id: str,
    active_site: str,
    detail: str,
    severity: str = "INFO",
    extra: dict | None = None,
) -> None:
    payload = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "app": "exchange_market_ops",
        "event_type": event_type,
        "host": socket.gethostname(),
        "src_ip": get_local_ip(),
        "username": "marketctl_osc",
        "run_id": run_id,
        "endpoint": f"exchange://{active_site.lower()}",
        "active_site": active_site,
        "severity": severity,
        "detail": detail,
    }
    if extra:
        payload.update(extra)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.sendto((json.dumps(payload) + "\n").encode("utf-8"), (SIEM_HOST, SIEM_PORT))
