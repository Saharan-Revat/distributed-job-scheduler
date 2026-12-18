# /// script
# requires-python = ">=3.12"
# ///
"""Inject one fault into the system on kind, then undo it.

    faults/inject.py <fault> [--target python|java] [--duration SECONDS] [--seed N]

The true cause of each fault goes to faults/answers/, never into logs, traces or metrics,
so that a diagnosis (by a person or the second project's agent) cannot read the answer.
This script prints only where the answer was saved.

Faults (PLAN.md section 6.1):
  worker-kill      SIGKILL a worker that is running jobs; check it exited with 137
  worker-oom       submit a job that uses more memory than a worker has
  worker-freeze    SIGSTOP a busy worker, SIGCONT after the duration
  downstream-slow  the outside service answers after 3 s, beyond the 2 s timeout
  downstream-fail  the outside service answers 503
  bad-payload      submit jobs whose payload their handler rejects
  broken-deploy    roll out a Python worker release that fails every job, then roll back
  db-lock          hold a lock that blocks every job's completion
  kafka-down       stop Kafka
  relay-down       stop the dispatchers (relay, retries and recovery)
  redis-down       stop Redis
"""

import argparse
import datetime
import getpass
import json
import os
import random
import subprocess
import sys
import time
import urllib.request
import uuid
from pathlib import Path

API = "http://127.0.0.1:8080"
ANSWERS = Path(__file__).parent / "answers"


def now() -> str:
    return datetime.datetime.now(datetime.UTC).isoformat(timespec="milliseconds")


def kubectl(*args: str, check: bool = True) -> str:
    r = subprocess.run(
        ["kubectl", "--context", "kind-djs", "-n", "djs", *args], capture_output=True, text=True
    )
    if check and r.returncode:
        sys.exit(f"kubectl {' '.join(args)} failed:\n{r.stderr}")
    return r.stdout.strip()


def sql(query: str) -> list[list[str]]:
    out = kubectl("exec", "statefulset/postgres", "-c", "postgres", "--", "psql", "-U", "djs",
                  "-v", "ON_ERROR_STOP=1", "-Atc", query)  # fmt: skip
    return [line.split("|") for line in out.splitlines()]


def call(path: str, body=None, key: str | None = None):
    headers = {"Content-Type": "application/json"} | ({"Idempotency-Key": key} if key else {})
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(API + path, data=data, headers=headers)
    with urllib.request.urlopen(request, timeout=10) as r:
        return json.load(r)


def submit(job_type: str, payload: dict, **extra) -> str:
    body = {"job_type": job_type, "payload": payload} | extra
    return call("/v1/jobs", body, f"fault-{uuid.uuid4().hex}")["id"]


def split_worker_id(worker_id: str) -> tuple[str, str]:
    """Worker IDs look like python-<pod name>-<pid>-<random>. Return (pod, pid)."""
    host, pid, _ = worker_id.split("-", 1)[1].rsplit("-", 2)
    return host, pid


def busy_worker(
    runtime: str, rng: random.Random, skip=(), job: str | None = None
) -> tuple[str, str, str, int]:
    """A live worker of this runtime that is running jobs: (worker ID, pod, pid, job count).
    With `job`, the worker running that job, waiting up to 30 s for it to be claimed."""
    pods = set(kubectl("get", "pods", "-l", f"app=worker-{runtime}", "-o", "name").split())
    only = f" AND id = '{job}'" if job else ""
    for _ in range(60):
        rows = sql(
            f"SELECT lease_owner, count(*) FROM jobs WHERE status = 'RUNNING'"
            f" AND runtime = '{runtime}'{only} GROUP BY 1 ORDER BY 1"
        )
        if rows or not job:
            break
        time.sleep(0.5)
    choices = []
    for worker_id, count in rows:
        pod, pid = split_worker_id(worker_id)
        # A dead worker still owns its jobs until they are recovered, and the container that
        # replaced it can have the same process ID. Only a live heartbeat proves it is this one.
        if f"pod/{pod}" in pods and worker_id not in skip and alive(worker_id):
            choices.append((worker_id, pod, pid, int(count)))
    if not choices:
        raise LookupError(f"no {runtime} worker is running jobs")
    return rng.choice(choices)


def held_by(worker_id: str) -> list[str]:
    """Jobs the worker owns right now. Asked just after a kill or freeze, these are the jobs
    it was really running: a stopped process cannot finish one, and recovery takes seconds."""
    rows = sql(f"SELECT id FROM jobs WHERE status = 'RUNNING' AND lease_owner = '{worker_id}'")
    return [r[0] for r in rows]


def alive(worker_id: str) -> bool:
    return (
        kubectl("exec", "deploy/redis", "--", "redis-cli", "exists", f"djs:hb:{worker_id}") == "1"
    )


def restarts(pod: str) -> tuple[int, int | None]:
    """The container's restart count, and the exit code of its last run."""
    status = json.loads(kubectl("get", "pod", pod, "-o", "json"))["status"]
    container = status["containerStatuses"][0]
    last = container.get("lastState", {}).get("terminated") or {}
    return container["restartCount"], last.get("exitCode")


def kill_worker(runtime: str, rng: random.Random, skip=(), job: str | None = None) -> dict:
    """SIGKILL the worker process, not PID 1: tini is PID 1, and PID 1 ignores the signal.

    After the exit is confirmed, the pod is deleted so that repeated kills do not wait for
    Kubernetes' growing restart delay (PLAN.md section 6.1).
    """
    worker_id, pod, pid, _ = busy_worker(runtime, rng, skip, job)
    before, _ = restarts(pod)
    killed_at = now()
    kubectl("exec", pod, "--", "kill", "-9", pid, check=False)
    held = held_by(worker_id)
    exit_code = None
    for _ in range(100):
        count_now, exit_code = restarts(pod)
        if count_now > before:
            break
        time.sleep(0.1)
    kubectl("delete", "pod", pod, "--wait=false")
    return {"worker_id": worker_id, "pod": pod, "job_ids": held,
            "killed_at": killed_at, "exit_code": exit_code}  # fmt: skip


def wait(seconds: float) -> None:
    print(f"Fault active for {seconds:.0f} s (Ctrl-C ends it early)")
    try:
        time.sleep(seconds)
    except KeyboardInterrupt:
        pass


def scale(kind: str, name: str, replicas: int) -> None:
    kubectl("scale", f"{kind}/{name}", f"--replicas={replicas}")


def outage(kind: str, name: str, normal: int, seconds: float) -> dict:
    scale(kind, name, 0)
    try:
        wait(seconds)
    finally:
        scale(kind, name, normal)
    return {"stopped": f"{kind}/{name}"}


def victim(runtime: str) -> str:
    """A long job, so the fault surely hits one, and a trial has a job ID to start from."""
    return submit(f"bench.{runtime}", {"work_ms": 20_000})


def worker_kill(a, rng):
    return kill_worker(a.target, rng, job=victim(a.target)) | {"victim": True}


def worker_oom(a, rng):
    # Python workers have 384 MiB; Java workers stop when their heap is full.
    job_id = submit(f"bench.{a.target}", {"work_ms": 2000, "alloc_mb": 1024}, max_attempts=3)
    return {"job_id": job_id, "alloc_mb": 1024, "max_attempts": 3}


def worker_freeze(a, rng):
    worker_id, pod, pid, _ = busy_worker(a.target, rng, job=victim(a.target))
    kubectl("exec", pod, "--", "kill", "-STOP", pid)
    held = held_by(worker_id)
    try:
        wait(a.duration)
    finally:
        kubectl("exec", pod, "--", "kill", "-CONT", pid, check=False)
    return {"worker_id": worker_id, "pod": pod, "job_ids": held,
            "note": "the liveness probe restarts it after about 30 s"}  # fmt: skip


def downstream(status: int, delay_ms: int):
    def fault(a, rng):
        pod = kubectl("get", "pods", "-l", "app=stub-downstream", "-o", "name")
        control = {"delay_ms": delay_ms, "status": status}
        script = (
            "import json,sys,urllib.request as u;"
            "u.urlopen(u.Request('http://127.0.0.1:8090/control', data=sys.argv[1].encode(),"
            "headers={'Content-Type': 'application/json'}))"
        )
        kubectl("exec", pod, "--", "python", "-c", script, json.dumps(control))
        jobs = [submit("http.call", {"data": {"n": i}}) for i in range(a.jobs)]
        try:
            wait(a.duration)
        finally:
            kubectl("exec", pod, "--", "python", "-c", script, json.dumps({}))
        return {"control": control, "job_ids": jobs}

    return fault


def bad_payload(a, rng):
    jobs = [submit("ledger.credit", {"account": f"a{i}", "amount": -rng.randint(1, 99)})
            for i in range(a.jobs)]  # fmt: skip
    return {"job_ids": jobs}


# The same actor as scripts/deploy.sh, so that a fault's release looks like any other.
ACTOR = os.environ.get("DJS_ACTOR") or getpass.getuser()


def record_deployment(service: str, version: str, started: str, status: str) -> None:
    sql(
        "INSERT INTO deployments (service, version, environment, status, started_at,"
        f" finished_at, actor) VALUES ('{service}', '{version}', 'kind', '{status}',"
        f" '{started}', now(), '{ACTOR}')"
    )


def broken_deploy(a, rng):
    """Looks like an ordinary release: a new version in the deployment history."""
    spec = json.loads(kubectl("get", "deployment/worker-python", "-o", "json"))
    env = spec["spec"]["template"]["spec"]["containers"][0]["env"]
    old = next(e["value"] for e in env if e["name"] == "DJS_SERVICE_VERSION")
    new = f"{old.split('-r')[0]}-r{rng.randint(2, 99)}"
    started = now()
    kubectl("set", "env", "deployment/worker-python",
            f"DJS_SERVICE_VERSION={new}", "DJS_SIMULATED_DEFECT=true")  # fmt: skip
    kubectl("rollout", "status", "deployment/worker-python", "--timeout=180s")
    record_deployment("worker-python", new, started, "SUCCEEDED")
    jobs = [submit("ledger.credit", {"account": f"a{i}", "amount": 5}) for i in range(a.jobs)]
    try:
        wait(a.duration)
    finally:
        started = now()
        kubectl("set", "env", "deployment/worker-python",
                f"DJS_SERVICE_VERSION={old}", "DJS_SIMULATED_DEFECT-")  # fmt: skip
        kubectl("rollout", "status", "deployment/worker-python", "--timeout=180s")
        record_deployment("worker-python", old, started, "SUCCEEDED")
    return {"bad_version": new, "restored_version": old, "job_ids": jobs,
            "defect": "every Python job fails with KeyError('currency')"}  # fmt: skip


def db_lock(a, rng):
    # Completions insert into job_effects, so every finishing job waits behind this lock.
    hold = (
        f"BEGIN; LOCK TABLE job_effects IN ACCESS EXCLUSIVE MODE;"
        f" SELECT pg_sleep({a.duration}); COMMIT;"
    )
    print(f"Fault active for {a.duration:.0f} s")
    sql(hold)
    return {"locked": "job_effects", "mode": "ACCESS EXCLUSIVE"}


FAULTS = {
    "worker-kill": worker_kill,
    "worker-oom": worker_oom,
    "worker-freeze": worker_freeze,
    "downstream-slow": downstream(200, 3000),
    "downstream-fail": downstream(503, 0),
    "bad-payload": bad_payload,
    "broken-deploy": broken_deploy,
    "db-lock": db_lock,
    "kafka-down": lambda a, rng: outage("statefulset", "kafka", 1, a.duration),
    "relay-down": lambda a, rng: outage("deployment", "dispatcher", 2, a.duration),
    "redis-down": lambda a, rng: outage("deployment", "redis", 1, a.duration),
}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("fault", choices=FAULTS)
    ap.add_argument("--target", choices=["python", "java"], default="python")
    ap.add_argument("--duration", type=float, default=60)
    ap.add_argument("--jobs", type=int, default=5, help="jobs to submit, for faults that do")
    ap.add_argument("--seed", type=int, default=1)
    a = ap.parse_args()
    started = now()
    details = FAULTS[a.fault](a, random.Random(a.seed))
    answer = {"fault": a.fault, "target": a.target, "seed": a.seed, "started_at": started,
              "ended_at": now(), "details": details}  # fmt: skip
    ANSWERS.mkdir(exist_ok=True)
    path = ANSWERS / f"{started.replace(':', '')}-{a.fault}.json"
    path.write_text(json.dumps(answer, indent=2) + "\n")
    print(f"Done. Answer saved to {path}")


if __name__ == "__main__":
    main()
