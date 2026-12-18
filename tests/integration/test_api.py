import asyncio
from uuid import uuid4

import httpx
import pytest
from djs_api.app import create_app
from djs_common.cache import IdempotencyCache, create_redis

from tests.contracts import check_contract

BODY = {"job_type": "ledger.credit", "payload": {"account": "a1", "amount": 5}}


@pytest.fixture
async def client(settings, pool, redis_client):
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            yield c


async def post(client, key="k1", body=BODY, **headers):
    return await client.post("/v1/jobs", json=body, headers={"Idempotency-Key": key, **headers})


async def test_submit_saves_job_and_outbox_row(client, pool):
    r = await post(client)
    assert r.status_code == 202 and r.json()["status"] == "QUEUED"
    row = await pool.fetchrow("SELECT * FROM outbox")
    assert str(row["job_id"]) == r.json()["id"] == row["body"]["job_id"]
    assert row["topic"] == "jobs.python.normal"
    assert await pool.fetchval("SELECT received_at <= created_at FROM jobs")

    view = (await client.get(r.headers["Location"])).json()
    assert view["status"] == "QUEUED" and view["attempts"] == []


async def test_same_key_returns_the_same_job(client, pool):
    first, second = await post(client), await post(client)
    assert second.status_code == 202 and second.json()["id"] == first.json()["id"]
    assert second.headers["Idempotent-Replay"] == "true"
    assert await pool.fetchval("SELECT count(*) FROM outbox") == 1


async def test_concurrent_submits_with_one_key_create_one_job(client, pool):
    responses = await asyncio.gather(*(post(client) for _ in range(30)))
    assert {r.status_code for r in responses} == {202}
    assert len({r.json()["id"] for r in responses}) == 1
    assert await pool.fetchval("SELECT count(*) FROM jobs") == 1
    assert await pool.fetchval("SELECT count(*) FROM outbox") == 1


async def test_same_key_different_body_is_a_conflict(client):
    await post(client)
    other = {**BODY, "payload": {"account": "a1", "amount": 6}}
    assert (await post(client, body=other)).status_code == 409


async def test_clients_do_not_share_keys_or_jobs(client):
    a = await post(client, **{"X-Client-Id": "a"})
    b = await post(client, **{"X-Client-Id": "b"})
    assert a.json()["id"] != b.json()["id"]
    r = await client.get(f"/v1/jobs/{a.json()['id']}", headers={"X-Client-Id": "b"})
    assert r.status_code == 404


@pytest.mark.parametrize(
    "content",
    [
        b'{"job_type": "bench.python", "payload": {"x": NaN}}',
        b'{"job_type": "bench.python", "payload": {"x": "\\u0000"}}',
        b'{"job_type": "bench.python", "payload": {"x": "\\ud800"}}',
        b'{"job_type": "nope"}',
        b"not json",
    ],
)
async def test_bad_bodies_are_422_not_500(client, content):
    headers = {"Idempotency-Key": "k", "Content-Type": "application/json"}
    r = await client.post("/v1/jobs", content=content, headers=headers)
    assert r.status_code == 422


async def test_idempotency_key_is_required(client):
    assert (await client.post("/v1/jobs", json=BODY)).status_code == 422


async def test_ready(client):
    assert (await client.get("/readyz")).status_code == 200


async def test_cancel_waiting_job_and_repeat(client, pool):
    job = (await post(client)).json()["id"]
    for _ in range(2):
        r = await client.post(f"/v1/jobs/{job}/cancel")
        assert (r.status_code, r.json()["status"]) == (202, "CANCELLED")
    assert (await client.post(f"/v1/jobs/{uuid4()}/cancel")).status_code == 404


async def test_cancel_running_job_only_requests_it(client, pool):
    job = (await post(client)).json()["id"]
    await pool.execute(
        "UPDATE jobs SET status = 'RUNNING', lease_owner = 'w', lease_expires_at = now()"
    )
    r = await client.post(f"/v1/jobs/{job}/cancel")
    assert (r.status_code, r.json()["status"]) == (202, "RUNNING")
    assert await pool.fetchval("SELECT cancel_requested FROM jobs")


async def kill_jobs(pool):
    await pool.execute(
        "UPDATE jobs SET status = 'DEAD', attempt = 5, finished_at = now(), last_error = 'x'"
    )


async def test_finished_job_cannot_be_cancelled(client, pool):
    job = (await post(client)).json()["id"]
    await kill_jobs(pool)
    assert (await client.post(f"/v1/jobs/{job}/cancel")).status_code == 409


async def test_list_failed_jobs_in_pages(client, pool):
    for i in range(5):
        await post(client, key=f"k{i}")
    await post(client, **{"X-Client-Id": "someone-else"})
    await kill_jobs(pool)  # all share one finish time, the hard case for paging
    seen, cursor = [], None
    while True:
        params = {"status": "DEAD", "limit": 2} | ({"cursor": cursor} if cursor else {})
        page = (await client.get("/v1/jobs", params=params)).json()
        seen += [j["id"] for j in page["jobs"]]
        if not (cursor := page["next_cursor"]):
            break
    assert len(seen) == len(set(seen)) == 5
    for bad in ("zzz", "AAAA"):
        r = await client.get("/v1/jobs", params={"status": "DEAD", "cursor": bad})
        assert r.status_code == 422


async def test_requeue_gives_a_dead_job_more_attempts(client, pool):
    job = (await post(client)).json()["id"]
    assert (await client.post(f"/v1/jobs/{job}/requeue")).status_code == 409
    await pool.execute("DELETE FROM outbox")
    await kill_jobs(pool)
    assert (await client.post(f"/v1/jobs/{job}/requeue")).status_code == 202
    view = (await client.get(f"/v1/jobs/{job}")).json()
    assert (view["status"], view["attempt"], view["max_attempts"]) == ("QUEUED", 5, 10)
    row = await pool.fetchrow("SELECT topic, body FROM outbox")
    assert row["topic"] == "jobs.python.retry" and row["body"]["reason"] == "REQUEUE"
    check_contract("job-message.v1", row["body"])


async def test_submit_works_when_the_cache_is_down_or_wrong(client, pool, redis_client):
    first = await post(client)
    key = IdempotencyCache._key("default", "never-seen")
    await redis_client.set(key, "wrong")
    assert (await post(client, key="never-seen")).headers.get("Idempotent-Replay") is None
    client._transport.app.state.cache = IdempotencyCache(create_redis("redis://127.0.0.1:1/0"))
    again = await post(client)
    assert again.json()["id"] == first.json()["id"]


async def test_deployments_are_listed_newest_first(client, pool):
    for service, minutes in (("api", 30), ("worker-java", 20), ("api", 10)):
        await pool.execute(
            """INSERT INTO deployments (service, version, environment, status, started_at, actor)
               VALUES ($1, $2, 'test', 'SUCCEEDED', now() - make_interval(mins => $3), 'me')""",
            service,
            f"v{minutes}",
            minutes,
        )
    rows = (await client.get("/v1/deployments")).json()
    assert [r["version"] for r in rows] == ["v10", "v20", "v30"]
    rows = (await client.get("/v1/deployments", params={"service": "api", "limit": 1})).json()
    assert [r["version"] for r in rows] == ["v10"]
    since = (await client.get("/v1/deployments")).json()[1]["started_at"]
    assert len((await client.get("/v1/deployments", params={"since": since})).json()) == 2
    assert (await client.get("/v1/deployments", params={"since": "2026-01-01"})).status_code == 422
