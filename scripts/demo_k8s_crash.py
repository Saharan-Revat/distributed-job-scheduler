# /// script
# requires-python = ">=3.12"
# ///
"""Kill Python and Java workers on kind under steady load, then reconcile every job.

The client keeps its own record of every job the API acknowledged, in a file outside the
system, and the check starts from that record. This is a functional check, not the phase 6
benchmark: the load is low and the number of kills is small.
"""

import argparse
import collections
import datetime
import json
import random
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "faults"))
from inject import call, kill_worker, sql

RECORDS = Path(__file__).parents[1] / "results"


def load(run: str, rate: float, seconds: float, rng: random.Random, record) -> list[str]:
    """Submit jobs at a steady rate, half Python and half Java. Return the acknowledged IDs."""
    acked, lock, errors = [], threading.Lock(), collections.Counter()
    plan = [
        (f"{run}-{i}", f"bench.{('python', 'java')[i % 2]}", rng.randint(50, 500))
        for i in range(int(rate * seconds))
    ]

    def one(item):
        key, job_type, work_ms = item
        try:
            job_id = call("/v1/jobs", {"job_type": job_type, "payload": {"work_ms": work_ms}}, key)
        except Exception as e:  # not acknowledged, so not counted
            errors[type(e).__name__] += 1
            return
        with lock:
            acked.append(job_id["id"])
            record.write(json.dumps({"key": key, "job_id": job_id["id"]}) + "\n")

    start = time.monotonic()
    with ThreadPoolExecutor(8) as pool:
        for i, item in enumerate(plan):
            time.sleep(max(0.0, start + i / rate - time.monotonic()))
            pool.submit(one, item)
    if errors:
        print(f"   submissions not acknowledged: {dict(errors)}")
    return acked


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, default=30, help="jobs per second")
    ap.add_argument("--seconds", type=float, default=120)
    ap.add_argument("--kills", type=int, default=4)
    ap.add_argument("--seed", type=int, default=1)
    a = ap.parse_args()
    rng, run = random.Random(a.seed), f"k8s-{uuid.uuid4().hex[:8]}"
    RECORDS.mkdir(exist_ok=True)
    record_path = RECORDS / f".trial-{run}.jsonl"
    print(
        f"1. {a.rate:g} jobs/s for {a.seconds:g} s, 50 to 500 ms each; client record {record_path}"
    )

    acked = []
    with record_path.open("w") as record:
        loader = threading.Thread(
            target=lambda: acked.extend(load(run, a.rate, a.seconds, rng, record))
        )
        loader.start()
        kills, attempts_left = [], a.kills * 3
        time.sleep(10)
        while len(kills) < a.kills and attempts_left and loader.is_alive():
            attempts_left -= 1
            runtime = ("python", "java")[len(kills) % 2]
            try:
                hit = kill_worker(runtime, rng, skip={k["worker_id"] for k in kills})
            except LookupError:
                time.sleep(1)
                continue
            # PLAN.md 6.4: a kill counts only if the worker was running a job and exited 137.
            valid = hit["exit_code"] == 137 and bool(hit["job_ids"])
            print(
                f"2. kill -9 {hit['worker_id']} with {len(hit['job_ids'])} jobs running:"
                f" exit {hit['exit_code']}{'' if valid else ', not counted'}"
            )
            if valid:
                kills.append(hit)
            time.sleep(rng.uniform(15, 25))
        loader.join()

    print(f"3. {len(acked)} jobs acknowledged; waiting for them to finish")
    mine = f"idempotency_key LIKE '{run}-%'"
    deadline, states = time.time() + 300, {}
    while time.time() < deadline:
        states = dict(sql(f"SELECT status, count(*) FROM jobs WHERE {mine} GROUP BY 1"))
        if sum(int(states.get(s, 0)) for s in ("SUCCEEDED", "DEAD", "CANCELLED")) >= len(acked):
            break
        time.sleep(2)

    rows = sql(
        f"""SELECT j.id, j.status, j.attempt,
                   (SELECT count(*) FROM job_effects e WHERE e.job_id = j.id)
            FROM jobs j WHERE {mine}"""
    )
    by_id = {r[0]: r for r in rows}
    lost = [i for i in acked if i not in by_id or by_id[i][1] != "SUCCEEDED"]
    effects = collections.Counter(int(by_id[i][3]) for i in acked if i in by_id)
    rerun = sum(int(by_id[i][2]) > 1 for i in acked if i in by_id)

    waits = []
    for kill in kills:
        killed = datetime.datetime.fromisoformat(kill["killed_at"])
        for (claimed,) in sql(
            f"""SELECT b.claimed_at FROM job_attempts a
                JOIN job_attempts b ON b.job_id = a.job_id AND b.attempt = a.attempt + 1
                WHERE a.worker_id = '{kill["worker_id"]}' AND a.outcome = 'ABANDONED'"""
        ):
            at = datetime.datetime.fromisoformat(claimed.replace(" ", "T"))
            waits.append((at - killed).total_seconds())
    waits.sort()

    print("4. Reconciliation against the client record")
    print(f"   acknowledged          {len(acked)}")
    print(f"   succeeded             {len(acked) - len(lost)}")
    print(f"   lost or not finished  {len(lost)} {lost[:5] if lost else ''}")
    print(f"   effects per job       {dict(sorted(effects.items()))}")
    print(f"   ran more than once    {rerun}")
    print(f"   valid kills           {len(kills)} of {a.kills}")
    if waits:
        print(
            f"   kill to next attempt  median {waits[len(waits) // 2]:.1f} s,"
            f" slowest {waits[-1]:.1f} s, over {len(waits)} jobs"
        )
    ok = not lost and set(effects) == {1} and len(kills) == a.kills and acked
    print("PASS" if ok else "FAIL")
    sys.exit(not ok)


if __name__ == "__main__":
    main()
