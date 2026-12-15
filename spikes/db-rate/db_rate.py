# /// script
# requires-python = ">=3.12"
# dependencies = ["asyncpg==0.30.0"]
# ///
"""Find the job rate Postgres can sustain for insert -> relay -> claim -> finish.

Each process owns one outbox topic and acts as API, relay and worker for it, so
an in-process queue can stand in for Kafka. Arrivals follow a fixed clock and do
not slow down when the database does. Latency starts at the scheduled arrival.
This measures Postgres only: no HTTP, Kafka, Redis, tracing or handler work.
"""
import argparse, asyncio, csv, gzip, json, multiprocessing as mp, os, time, uuid
from datetime import datetime, timezone

import asyncpg

PAYLOAD = json.dumps({"data": "x" * 240})
TRACE = json.dumps({"traceparent": "00-" + "a" * 32 + "-" + "b" * 16 + "-01"})
PUBLISH_DELAY_S = 0.005  # assumed Kafka ack time; rows stay locked while waiting

SUBMIT = """
WITH j AS (
  INSERT INTO jobs (id, client_id, idempotency_key, request_hash, job_type, runtime,
                    priority, payload, status, trace_context, received_at)
  VALUES ($1, 'bench', $2, $3, 'bench.python', 'python', 'normal', $4, 'QUEUED', $5, $6)
  RETURNING id)
INSERT INTO outbox (job_id, topic, message_key, body, headers)
SELECT id, $7, id::text, jsonb_build_object('job_id', id, 'schema_version', 1), $5 FROM j
"""
RELAY = """
DELETE FROM outbox WHERE id = ANY(ARRAY(
  SELECT id FROM outbox WHERE topic = $1 ORDER BY id LIMIT 500 FOR UPDATE SKIP LOCKED))
RETURNING job_id
"""
# `status || ''` stops the planner from using the partial status indexes here. They
# fill with dead entries, and scanning them made one lookup read ~18,000 entries.
# The job ID is known, so the primary key is always the right path.
CLAIM = """
WITH c AS (
  UPDATE jobs SET status = 'RUNNING', attempt = attempt + 1, lease_owner = $2,
         lease_expires_at = now() + interval '30 seconds', updated_at = now()
  WHERE id = ANY($1::uuid[]) AND status || '' = 'QUEUED'
  RETURNING id, attempt, payload),
a AS (
  INSERT INTO job_attempts (job_id, attempt, worker_id, service_version, claimed_at)
  SELECT id, attempt, $2, 'spike', clock_timestamp() FROM c)
SELECT id, attempt, payload FROM c
"""
# Effect and completion commit together, and only for the attempt that owns the job.
FINISH = """
WITH d AS (
  UPDATE jobs j SET status = 'SUCCEEDED', lease_owner = NULL, lease_expires_at = NULL,
         finished_at = now(), updated_at = now()
  FROM unnest($1::uuid[], $2::int[]) AS t(id, attempt)
  WHERE j.id = t.id AND j.attempt = t.attempt AND j.status || '' = 'RUNNING' AND j.lease_owner = $3
  RETURNING j.id, j.attempt),
e AS (
  INSERT INTO job_effects (job_id, effect_name, attempt, amount)
  SELECT id, 'bench', attempt, 1 FROM d),
u AS (
  UPDATE job_attempts a SET outcome = 'SUCCEEDED', started_at = $4, finished_at = now()
  FROM d WHERE a.job_id = d.id AND a.attempt = d.attempt)
SELECT id FROM d
"""


async def shard(n, a, rate, t0, out):
    topic, worker = f"shard-{n}", f"w-{n}-{uuid.uuid4().hex[:8]}"
    pool = await asyncpg.create_pool(a.dsn, min_size=a.conns, max_size=a.conns)
    relay_conn = await asyncpg.connect(a.dsn)
    arrivals, ready = asyncio.Queue(), asyncio.Queue()
    sched, claimed, done, errors = {}, {}, {}, []
    batch = 1 if a.mode == "single" else a.batch
    submitting = True

    def guard(coro):
        async def inner():
            try:
                await coro
            except asyncio.CancelledError:
                raise
            except Exception as e:  # fail the step instead of hiding the error
                errors.append(repr(e))
        return asyncio.create_task(inner())

    async def arrive():
        nonlocal submitting
        await asyncio.sleep(max(0, t0 - time.time()))
        total = int(rate * a.seconds)
        i = 0
        while i < total:
            due = min(total, int((time.time() - t0) * rate) + 1)
            for k in range(i, due):
                arrivals.put_nowait(t0 + k / rate)
            i = max(i, due)
            await asyncio.sleep(0.002)
        submitting = False

    async def submitter():
        while True:
            at = await arrivals.get()
            jid = uuid.UUID(bytes=int(at * 1000).to_bytes(6, "big") + os.urandom(10))
            sched[jid] = at
            await pool.execute(SUBMIT, jid, jid.hex, b"h" * 32, PAYLOAD, TRACE,
                               datetime.fromtimestamp(at, timezone.utc), topic)

    async def relay():
        while True:
            async with relay_conn.transaction():
                rows = await relay_conn.fetch(RELAY, topic)
                if rows:
                    await asyncio.sleep(PUBLISH_DELAY_S)
            for r in rows:
                ready.put_nowait(r["job_id"])
            if not rows:
                await asyncio.sleep(0.01)

    async def work():
        while True:
            ids = [await ready.get()]
            while len(ids) < batch and not ready.empty():
                ids.append(ready.get_nowait())
            rows = await pool.fetch(CLAIM, ids, worker)
            now = time.time()
            for r in rows:
                claimed[r["id"]] = now
            fin = await pool.fetch(FINISH, [r["id"] for r in rows],
                                   [r["attempt"] for r in rows], worker,
                                   datetime.fromtimestamp(now, timezone.utc))
            now = time.time()
            for r in fin:
                done[r["id"]] = now

    tasks = [guard(relay())]
    tasks += [guard(submitter()) for _ in range(a.conns // 2)]
    tasks += [guard(work()) for _ in range(a.conns // 2)]
    await guard(arrive())
    expected, deadline = int(rate * a.seconds), time.time() + 60
    while len(done) < expected and time.time() < deadline and not errors:
        await asyncio.sleep(0.05)
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await pool.close()
    await relay_conn.close()
    out.put({"errors": errors, "jobs": [
        (s - t0, claimed.get(j, 0) - t0 if j in claimed else None,
         done.get(j, 0) - t0 if j in done else None) for j, s in sched.items()]})


def pct(v, p):
    v = sorted(v)
    return round(v[min(len(v) - 1, int(len(v) * p))] * 1000, 1) if v else None


async def admin(dsn, sql, fetch=False):
    c = await asyncpg.connect(dsn)
    try:
        return await (c.fetch(sql) if fetch else c.execute(sql))
    finally:
        await c.close()


def run_step(a, rate, outdir):
    with open(os.path.join(os.path.dirname(__file__), "schema.sql")) as f:
        asyncio.run(admin(a.dsn, f.read()))
    asyncio.run(admin(a.dsn, "CHECKPOINT"))
    out, t0 = mp.Queue(), time.time() + 3
    ps = [mp.Process(target=lambda n=n: asyncio.run(shard(n, a, rate / a.procs, t0, out)))
          for n in range(a.procs)]
    for p in ps:
        p.start()
    parts = [out.get(timeout=a.seconds + 120) for _ in ps]
    for p in ps:
        p.join()
    jobs = [j for p in parts for j in p["jobs"]]
    errors = [e for p in parts for e in p["errors"]]
    expected = int(rate / a.procs * a.seconds) * a.procs
    warm, end = a.warmup, a.seconds
    finished = sum(1 for j in jobs if j[2] is not None and warm <= j[2] < end)
    lat = [j[1] - j[0] for j in jobs if j[1] is not None and j[0] >= warm]
    backlog = sum(1 for j in jobs if j[2] is None or j[2] >= end) + expected - len(jobs)
    db = asyncio.run(admin(a.dsn, """SELECT
        (SELECT count(*) FROM jobs WHERE status = 'SUCCEEDED') AS succeeded,
        (SELECT count(*) FROM job_effects) AS effects,
        (SELECT count(*) FROM outbox) AS outbox_left""", True))[0]
    tables = asyncio.run(admin(a.dsn, """SELECT relname, seq_scan, seq_tup_read, idx_scan,
        n_dead_tup, autovacuum_count, autoanalyze_count FROM pg_stat_user_tables""", True))
    got = finished / (end - warm)
    per_sec = [0] * end
    for j in jobs:
        if j[2] is not None and j[2] < end:
            per_sec[int(j[2])] += 1
    worst = min(per_sec[warm:end])
    p95 = pct(lat, .95)
    res = {"mode": a.mode, "target_rate": rate, "completed_per_sec": round(got, 1),
           "worst_second": worst, "backlog_at_end": backlog, "expected_jobs": expected, **dict(db),
           "arrival_to_claim_ms": {k: pct(lat, p) for k, p in
                                   (("p50", .5), ("p95", .95), ("p99", .99))},
           "errors": errors[:5], "tables": [dict(t) for t in tables]}
    # Sustained: keeps up in every second, with low latency and no growing backlog.
    # An average alone is not enough: catching up after a stall can hide the stall.
    res["sustained"] = (not errors and got >= rate * 0.98 and worst >= rate * 0.9
                        and p95 is not None and p95 < 100 and backlog <= rate * 0.5
                        and db["succeeded"] == db["effects"] == expected)
    with gzip.open(f"{outdir}/{a.mode}-{rate}.csv.gz", "wt", newline="") as f:
        w = csv.writer(f)
        w.writerow(["arrival_s", "claimed_s", "finished_s"])
        w.writerows([None if x is None else round(x, 4) for x in j] for j in sorted(jobs))
    return res


if __name__ == "__main__":
    mp.set_start_method("fork")
    ap = argparse.ArgumentParser()
    ap.add_argument("--dsn", default=os.environ.get("DSN"))
    ap.add_argument("--rates", default="500,1000,1500,2000,3000,4000,6000")
    ap.add_argument("--seconds", type=int, default=40)
    ap.add_argument("--warmup", type=int, default=10)
    ap.add_argument("--procs", type=int, default=4)
    ap.add_argument("--conns", type=int, default=16, help="connections per process")
    ap.add_argument("--batch", type=int, default=32)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    results = []
    for mode in ("single", "batched"):
        a.mode, misses = mode, 0
        for rate in map(int, a.rates.split(",")):
            r = run_step(a, rate, a.out)
            results.append(r)
            print(json.dumps(r), flush=True)
            with open(f"{a.out}/summary.json", "w") as f:
                json.dump({"args": {k: v for k, v in vars(a).items() if k not in ("dsn", "mode")},
                           "steps": results}, f, indent=2)
            misses = 0 if r["sustained"] else misses + 1
            if misses == 2:  # two misses in a row: past the limit
                break
