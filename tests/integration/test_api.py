import asyncio

import httpx
import pytest
from djs_api.app import create_app

BODY = {"job_type": "ledger.credit", "payload": {"account": "a1", "amount": 5}}


@pytest.fixture
async def client(settings, pool):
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
