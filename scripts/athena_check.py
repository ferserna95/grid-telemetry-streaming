"""Query the run's Iceberg tables with Amazon Athena and check them against what the pipeline reported.

    python scripts/athena_check.py run/run.json --workgroup grid-telemetry --database grid_telemetry

Athena is a different engine from Spark, reading the same Iceberg tables through the Glue catalog: if the
counts agree, the tables in S3 are complete and readable by other tools. Writes a Markdown summary
(GITHUB_STEP_SUMMARY when set) and exits non-zero on any mismatch.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time

import boto3


def query(athena, sql: str, workgroup: str, database: str) -> list[list[str]]:
    qid = athena.start_query_execution(QueryString=sql, WorkGroup=workgroup,
                                       QueryExecutionContext={"Database": database})["QueryExecutionId"]
    while True:
        q = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
        state = q["Status"]["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(1)
    if state != "SUCCEEDED":
        raise RuntimeError(f"{sql!r}: {state} {q['Status'].get('StateChangeReason', '')}")
    rows = athena.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"][1:]
    scanned = q["Statistics"].get("DataScannedInBytes", 0)
    print(f"{scanned / 1e6:7.2f} MB scanned  {sql}")
    return [[c.get("VarCharValue") for c in r["Data"]] for r in rows]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("run")
    ap.add_argument("--workgroup", default="grid-telemetry")
    ap.add_argument("--database", default="grid_telemetry")
    ap.add_argument("--region", default=os.environ.get("AWS_REGION", "us-east-1"))
    a = ap.parse_args()
    run = json.load(open(a.run, encoding="utf-8"))
    rid = run["run_id"]
    athena = boto3.client("athena", region_name=a.region)

    def one(sql):
        return int(query(athena, sql, a.workgroup, a.database)[0][0])

    checks = [
        ("readings in telemetry_raw", one(f"SELECT count(*) FROM telemetry_raw WHERE run_id = '{rid}'"),
         run["readings"]),
        ("alerts", one(f"SELECT count(*) FROM alerts WHERE run_id = '{rid}'"), run["summary"]["alerts"]),
        ("injected events in ground_truth", one(f"SELECT count(*) FROM ground_truth WHERE run_id = '{rid}'"),
         run["summary"]["events"]),
        ("substations in telemetry_1min",
         one(f"SELECT count(DISTINCT substation) FROM telemetry_1min WHERE run_id = '{rid}'"), len(run["substations"])),
    ]
    by_type = query(athena, f"SELECT alert_type, count(*) FROM alerts WHERE run_id = '{rid}' GROUP BY 1 ORDER BY 1",
                    a.workgroup, a.database)
    low = query(athena, f"SELECT round(min(freq_hz_min), 3) FROM telemetry_1min WHERE run_id = '{rid}'",
                a.workgroup, a.database)[0][0]

    ok = all(got == want for _, got, want in checks)
    lines = ["## Athena reads the Iceberg tables in S3", "",
             f"Run `{rid}`, Glue database `{a.database}`, workgroup `{a.workgroup}`.", "",
             "| Check | Athena | Pipeline | |", "|---|---:|---:|---|"]
    lines += [f"| {name} | {got:,} | {want:,} | {'✅' if got == want else '❌'} |" for name, got, want in checks]
    lines += ["", "Alerts by type: " + ", ".join(f"{t} {n}" for t, n in by_type) + f". Lowest frequency: {low} Hz."]
    text = "\n".join(lines) + "\n"
    print(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as f:
            f.write(text)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
