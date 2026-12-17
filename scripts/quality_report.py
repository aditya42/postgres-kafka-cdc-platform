"""Compare independent PostgreSQL and MongoDB snapshots and persist evidence."""
from __future__ import annotations

import html
import json
from datetime import UTC, datetime
from pathlib import Path

from pymongo import MongoClient

from cdc_platform.quality import compare, referential_integrity
from scripts.common import bucket, s3_client
from scripts.mongo_projection import MONGO_DB, MONGO_URI
from scripts.reconcile import TOPICS, cdc_state, postgres_state

PREFIX = "quality/reconciliation/"


def build_report(source, target, raw):
    tables = {name: compare(name, source[name], target[name]) for name in source}
    transforms = {name: compare(name, raw[name], target[name]) for name in raw}
    integrity = {side: referential_integrity(data)
                 for side, data in (("source", source), ("target", target))}
    count = (sum(len(t["issues"]) for t in tables.values())
             + sum(len(t["issues"]) for t in transforms.values())
             + sum(map(len, integrity.values())))
    return {"generated_at": datetime.now(UTC).isoformat(), "tables": tables,
            "cdc_to_mongo": transforms, "referential_integrity": integrity,
            "discrepancy_count": count, "passed": count == 0}


def dashboard(history):
    rows = []
    for run in history:
        stamp = html.escape(run["generated_at"])
        status = "PASS" if run["passed"] else "FAIL"
        rows.append(f"<tr><td>{stamp}</td><td>{status}</td>"
                    f"<td>{run['discrepancy_count']}</td></tr>")
    latest = history[-1]
    detail = html.escape(json.dumps(latest, indent=2))
    return ("<!doctype html><html lang='en'><meta charset='utf-8'>"
            "<title>CDC Data Quality</title><style>body{font:16px system-ui;margin:3rem;"
            "background:#f4f7fa;color:#162b3a}table{border-collapse:collapse;background:white;"
            "width:100%}th,td{padding:12px;text-align:left;border-bottom:1px solid #ccd6df}"
            "pre{background:white;padding:20px;overflow:auto}</style>"
            "<h1>CDC Data Quality — run history</h1><table><thead><tr>"
            "<th>UTC run</th><th>Quality gate</th><th>Discrepancies</th></tr></thead><tbody>"
            + "".join(rows) + "</tbody></table><h2>Latest discrepancy details</h2>"
            + f"<pre>{detail}</pre></html>")


def main():
    source = {table: postgres_state(table) for table in TOPICS.values()}
    raw = {table: cdc_state(topic, table) for topic, table in TOPICS.items()}
    with MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000) as client:
        db = client[MONGO_DB]
        target = {table: list(db[table].find({}, {"_id": 0})) for table in TOPICS.values()}
    report = build_report(source, target, raw)
    output = Path("reports")
    output.mkdir(exist_ok=True)
    body = json.dumps(report, indent=2, default=str)
    (output / "cdc-quality.json").write_text(body)
    s3 = s3_client()
    key = f"{PREFIX}{datetime.now(UTC).strftime('%Y%m%dT%H%M%S%fZ')}.json"
    s3.put_object(Bucket=bucket(), Key=key, Body=body, ContentType="application/json")
    history = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket(), Prefix=PREFIX):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".json"):
                content = s3.get_object(Bucket=bucket(), Key=obj["Key"])["Body"].read()
                history.append(json.loads(content))
    history.sort(key=lambda run: run["generated_at"])
    (output / "cdc-quality-dashboard.html").write_text(dashboard(history))
    print(body)
    if not report["passed"]:
        raise SystemExit(2)


if __name__ == "__main__":
    main()
