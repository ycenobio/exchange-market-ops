# Exchange Operations & DR Control Plane (`marketctl`)

**Author:** Yovanny Cenobio  
**Methodology:** ITIL 4 Continual Improvement & Scrum (Sprint 18)

## Overview
A Python 3 + SQLite + UDP/5514 exchange operations control plane inspired by real-world Operations Support Center (OSC) workflows. Coordinates gated pre-market startup checks on Primary (`debian` / `192.168.50.2`), replicates state to a warm DR site (`dc1` / `192.168.50.10`), executes `<45s` DR failover/failback drills, and streams telemetry to a custom SIEM + ITIL incident pipeline.

## Key Capabilities
- **Pre-Market Startup State Machine (`marketctl startup`):** 6 gated steps (`PTP/NTP Clock` -> `Corporate/Index Refdata` -> `VIX & OPRA Feed Sync` -> `FIX/BOE Gateway` -> `FIX Canary Test Trades` -> `Pre-Open Sign-Off`).
- **Big-Cap & Index Reference Data (`marketctl refdata`):** Syncs symbol, tick-size, and LULD circuit-breaker bands (`AAPL`, `MSFT`, `NVDA`, `AMZN`, `JPM`, `SPX`, `VIX`, `ZVZZT`).
- **Volatility & Options Feed Synchronization (`marketctl feeds`):** Tracks sequence watermarks and millisecond drift between `VIX` and `OPRA` feeds across Primary and DR.
- **FIX Canary Verification (`marketctl canary`):** Executes synthetic `35=D -> 35=8` buy/sell test orders on `ZVZZT` (`<=4ms`) and verifies flat net position prior to the opening bell.
- **Primary-to-DR Replication & Failover (`marketctl replicate` / `failover --dr` / `failback`):** Replicates `market_ops.db` to `dc1`, promotes `DR_DC1` in `<2s` (`<45s` RTO), and emits `MARKET_DR_FAILOVER` (`CRITICAL`) to `siem_detector.py` for L2 report generation and ITIL incident creation.

---

## Sprint 19: Automated Chaos Engineering & Self-Healing Orchestration
- **Chaos Engine (`chaosctl.py`):** Injects controlled faults (`vix-drift`, `gateway-down`, `canary-reject`, `batch-sla-stall`, `batch-nas-down`) with a detached background watchdog enforcing a hard auto-rollback `--ttl` (max 300s).
- **Closed-Loop SOAR Remediation (`remediation_worker.py` + `dc1` `siem_detector.py`):**
  1. `marketctl.py` emits `MARKET_GATE_HOLD` (`HIGH`) upon pre-market gate failure (`STEP-03-FEEDS`).
  2. `dc1` SIEM creates an ITIL incident (`itsm_cab.db`), generates an L2 report, and invokes `SELF_HEAL MARKET_RESUME_OR_DR` over forced-command SSH (`SOAR_KEY`).
  3. `remediation_worker.py` clears the fault, resumes Primary gates (`MARKET_OPEN_READY`), records RTO (`1.02s` verified in drill `INC-20270101-105516`), and transitions the incident to `RESOLVED_AUTO`.
