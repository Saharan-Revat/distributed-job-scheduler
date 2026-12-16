# /// script
# requires-python = ">=3.12"
# ///
"""Kill -9 Python and Java workers in turn while they run jobs, then check every job.

This is a functional check, not the phase 6 reliability benchmark.
"""

import argparse
import collections
import json
import random
import subprocess
import sys
import time
import urllib.request
import uuid

API = "http://127.0.0.1:8080"


def docker(*args, check=True):
    r = subprocess.run(["docker", *args], capture_output=True, text=True)
    if check and r.returncode:
        sys.exit(f"docker {' '.join(args)} failed:\n{r.stderr}")
    return r.stdout.strip()


def sql(query):
    out = docker("compose", "exec", "-T", "postgres", "psql", "-U", "djs", "-Atc", query)
    return [line.split("|") for line in out.splitlines()]


def call(path, body=None, key=None):
    headers = {"Content-Type": "application/json"} | ({"Idempotency-Key": key} if key else {})
    data = json.dumps(body).encode() if body is not None else None
    with urllib.request.urlopen(
        urllib.request.Request(API + path, data=data, headers=headers), timeout=10
    ) as r:
        return json.load(r)


def kill_busy_worker(runtime, mine, rng, killed):
    """SIGKILL a worker that is running some of our jobs; return it and how many it had."""
    busy = {
        w: int(n)
        for w, n in sql(
            f"SELECT lease_owner, count(*) FROM jobs WHERE status = 'RUNNING' AND {mine} GROUP BY 1"
        )
    }
    # Worker IDs look like python-<container id>-<pid>-<random>.
    alive = docker("compose", "ps", "-q", f"worker-{runtime}").split()
    choices = [
        (w, c) for w in busy for c in alive if c.startswith(w.split("-")[1]) and w not in killed
    ]
    if not choices:
        return None
    worker, container = rng.choice(choices)
    pid = worker.split("-")[2]
    started = docker("inspect", "-f", "{{.RestartCount}}", container)
    docker("exec", container, "kill", "-9", pid, check=False)
    for _ in range(50):
        if docker("inspect", "-f", "{{.RestartCount}}", container) != started:
            return worker, busy[worker]
        time.sleep(0.1)
    return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=40)
    ap.add_argument("--kills", type=int, default=2)
    ap.add_argument("--work-ms", type=int, default=12_000)
    ap.add_argument("--seed", type=int, default=1)
    a = ap.parse_args()
    rng, run = random.Random(a.seed), uuid.uuid4().hex[:8]

    print(f"1. Submitting {a.jobs} jobs of {a.work_ms} ms, half Python and half Java")
    runtimes, payload = ("python", "java"), {"work_ms": a.work_ms}
    ids = [
        call(
            "/v1/jobs",
            {
                "job_type": f"bench.{runtimes[i % 2]}",
                "payload": payload,
                "priority": rng.choice(["high", "normal", "low"]),
            },
            f"{run}-{i}",
        )["id"]
        for i in range(a.jobs)
    ]
    mine = "id IN (" + ",".join(f"'{i}'" for i in ids) + ")"
    theirs = mine.replace("id IN", "job_id IN", 1)

    killed = set()  # a dead worker still owns jobs until they are recovered
    kills, deadline = 0, time.time() + 60 + 30 * a.kills
    while kills < a.kills and time.time() < deadline:
        time.sleep(rng.uniform(1, 3))
        if hit := kill_busy_worker(runtimes[kills % 2], mine, rng, killed):
            kills += 1
            killed.add(hit[0])
            print(f"2. kill -9 {hit[0]} while it ran {hit[1]} jobs ({kills}/{a.kills})")

    final, deadline = {}, time.time() + 180
    while time.time() < deadline:
        final = {
            s: int(n) for s, n in sql(f"SELECT status, count(*) FROM jobs WHERE {mine} GROUP BY 1")
        }
        if sum(final.get(s, 0) for s in ("SUCCEEDED", "DEAD", "CANCELLED")) == a.jobs:
            break
        time.sleep(0.5)

    outcomes = dict(
        sql(
            f"SELECT coalesce(outcome, 'open'), count(*) FROM job_attempts"
            f" WHERE {theirs} GROUP BY 1"
        )
    )
    effects = [
        int(n)
        for _, n in sql(f"SELECT job_id, count(*) FROM job_effects WHERE {theirs} GROUP BY 1")
    ]
    waits = sorted(
        float(r[0])
        for r in sql(
            f"""SELECT extract(epoch FROM b.claimed_at - a.finished_at) FROM job_attempts a
            JOIN job_attempts b ON b.job_id = a.job_id AND b.attempt = a.attempt + 1
            WHERE a.outcome = 'ABANDONED' AND a.{theirs}"""
        )
    )
    print(f"3. Final states: {final}; attempts: {outcomes}")
    print(f"4. Jobs with exactly one effect: {effects.count(1)}/{a.jobs}")
    if waits:
        print(
            f"5. From detection to the next attempt: median {waits[len(waits) // 2]:.1f}s,"
            f" slowest {waits[-1]:.1f}s"
        )
    example = sql(
        f"SELECT job_id FROM job_attempts WHERE outcome = 'ABANDONED' AND {theirs} LIMIT 1"
    )
    if example:
        print(f"6. One recovered job, {example[0][0]}:")
        for t in call(f"/v1/jobs/{example[0][0]}")["attempts"]:
            print(f"     attempt {t['attempt']}: {t['outcome']:<10} {t['worker_id']}")
    ok = (
        kills == a.kills
        and final == {"SUCCEEDED": a.jobs}
        and collections.Counter(effects) == {1: a.jobs}
        and bool(example)
    )
    print("PASS" if ok else "FAIL")
    sys.exit(not ok)


if __name__ == "__main__":
    main()
