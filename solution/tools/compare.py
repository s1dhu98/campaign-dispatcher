# Compares final_state.csv with the provider's /admin/leads and prints the violation report.
# Usage: python tools/compare.py final_state.csv [--provider http://127.0.0.1:8099]
import argparse
import csv
import sys

import httpx


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("csv")
    ap.add_argument("--provider", default="http://127.0.0.1:8099")
    a = ap.parse_args()

    ours = {(r["campaign_id"], r["lead_id"]): r for r in csv.DictReader(open(a.csv))}
    theirs = httpx.get(f"{a.provider}/admin/leads").json()
    mismatches = 0
    for t in theirs:
        o = ours.get((t["campaign_id"], t["lead_id"]))
        want = (t["expected_state"], str(t["attempts"]), t["last_status"], t["last_disposition"])
        got = (o["final_state"], o["attempts"], o["last_status"], o["last_disposition"]) if o else None
        if got != want:
            mismatches += 1
            print(f"MISMATCH {t['campaign_id']},{t['lead_id']}: ours={got} provider={want}")
    report = httpx.get(f"{a.provider}/admin/report").json()
    print(f"leads={len(theirs)} mismatches={mismatches} violation_count={report['violation_count']} "
          f"by_type={report['violations_by_type']} max_concurrency={report['max_concurrency_seen']} "
          f"callback_lateness={report['callback_lateness_minutes']} webhooks={report['webhooks']}")
    sys.exit(1 if mismatches or report["violation_count"] else 0)


if __name__ == "__main__":
    main()
