# /// script
# requires-python = ">=3.12"
# ///
"""Phase 1 demo: 100 Python and Java jobs are accepted while Kafka is down, then all finish."""

import json
import subprocess
import sys
import time
import urllib.request
import uuid

API, JOBS = "http://127.0.0.1:8080", 100


def compose(*args):
    r = subprocess.run(["docker", "compose", *args], capture_output=True, text=True)
    if r.returncode:
        sys.exit(f"docker compose {' '.join(args)} failed:\n{r.stderr}")
    return r.stdout.strip()


def sql(query):
    return compose("exec", "-T", "postgres", "psql", "-U", "djs", "-Atc", query)


def submit(run, i):
    body = (
        {"job_type": "ledger.credit", "payload": {"account": f"demo-{run}", "amount": i + 1}}
        if i % 2
        else {"job_type": "invoice.settle", "payload": {"invoice": f"{run}-{i}", "amount": i + 1}}
    )
    request = urllib.request.Request(
        f"{API}/v1/jobs",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json", "Idempotency-Key": f"{run}-{i}"},
    )
    with urllib.request.urlopen(request, timeout=10) as r:
        return json.load(r)["id"]


def main():
    run = uuid.uuid4().hex[:8]
    print("1. Stopping Kafka")
    compose("stop", "kafka")
    try:
        ids = [submit(run, i) for i in range(JOBS)]
        # Checked against the IDs the API gave us, not the database's own list.
        mine = "id IN (" + ",".join(f"'{i}'" for i in ids) + ")"
        theirs = mine.replace("id IN", "job_id IN")
        print(f"2. API accepted {len(set(ids))} jobs with Kafka down")
        time.sleep(3)
        queued = int(sql(f"SELECT count(*) FROM jobs WHERE status = 'QUEUED' AND {mine}"))
        print(f"3. Waiting in Postgres: {queued} queued, 0 expected to have run")
    finally:
        print("4. Starting Kafka")
        compose("start", "kafka")
    started, done = time.time(), 0
    while done < JOBS and time.time() - started < 90:
        done = int(sql(f"SELECT count(*) FROM jobs WHERE status = 'SUCCEEDED' AND {mine}"))
        time.sleep(0.5)
    effects, total = sql(
        f"SELECT count(*), coalesce(sum(amount), 0) FROM job_effects WHERE {theirs}"
    ).split("|")
    print(f"5. Finished {done}/{JOBS}, {time.time() - started:.1f}s after Kafka started")
    print(f"6. Effects: {effects} rows, total {total} (expected {JOBS * (JOBS + 1) // 2})")
    ok = (
        len(set(ids)) == queued == done == int(effects) == JOBS
        and int(total) == JOBS * (JOBS + 1) // 2
    )
    print("PASS" if ok else "FAIL")
    sys.exit(not ok)


if __name__ == "__main__":
    main()
