"""Command line entry points.

  python -m fnol_agent demo                       # run all sample cases + simulate a CSR fix
  python -m fnol_agent run samples/case_01_auto_stp
  python -m fnol_agent resume EM-1003-AUTO date_of_loss=2026-12-02 --db .fnol_checkpoints.db
  python -m fnol_agent graph                      # print Mermaid for both graphs
"""
from __future__ import annotations

import argparse
from pathlib import Path

from .orchestrator import CaseOutcome, default_orchestrator

ROOT = Path(__file__).resolve().parents[2]
SAMPLES = ROOT / "samples"


def _print_case(o: CaseOutcome, title: str = "") -> None:
    print(f"\n■ {title or o.case_id}  [{o.status}]")
    for h in o.history:
        print(f"    {h}")
    for c in o.claims:
        tail = c.claim_number or (f"draft {c.draft_id}" if c.draft_id else "")
        print(f"  ⇒ {c.claim_key}: {c.status} {tail} (enrichment retries: {c.retries})")


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(prog="fnol_agent")
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run"); r.add_argument("case"); r.add_argument("--db")
    d = sub.add_parser("demo"); d.add_argument("--db")
    s = sub.add_parser("resume"); s.add_argument("claim_key"); s.add_argument("overrides", nargs="*")
    s.add_argument("--db", required=True)
    sub.add_parser("graph")
    a = ap.parse_args(argv)

    if a.cmd == "graph":
        orch = default_orchestrator(SAMPLES)
        print(orch.graph.get_graph().draw_mermaid())
        return

    orch = default_orchestrator(SAMPLES, getattr(a, "db", None))
    if a.cmd == "run":
        _print_case(orch.run_case(a.case))
    elif a.cmd == "resume":
        overrides = dict(kv.split("=", 1) for kv in a.overrides)
        _print_case(orch.csr_resubmit(a.claim_key, overrides))
    elif a.cmd == "demo":
        outcomes = [orch.run_case(str(p)) for p in sorted(SAMPLES.iterdir()) if p.is_dir()]
        for o in outcomes:
            _print_case(o)
        _print_case(orch.csr_resubmit("EM-1003-AUTO", {"date_of_loss": "2026-12-02"}, csr_user="csr.anita"),
                    "EM-1003 resumed: CSR fixed the date-of-loss conflict in FNOL Express and resubmitted")
        _print_case(orch.csr_close("EM-1002-GL", "injury claim assigned to bodily-injury adjuster"),
                    "EM-1002 resumed: CSR closed the injury claim for manual handling")


if __name__ == "__main__":
    main()
