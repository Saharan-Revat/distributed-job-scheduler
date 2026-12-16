"""A stand-in for an outside service that honors idempotency keys.

Tests and demos can slow it down or make it fail through /control.
"""

import asyncio
import os
from collections import Counter

import uvicorn
from fastapi import FastAPI, Header, Response
from pydantic import BaseModel, Field


class Control(BaseModel):
    delay_ms: int = Field(default=0, ge=0)
    status: int = Field(default=200, ge=200, le=599)


app = FastAPI(title="Stub downstream")
app.state.control = Control()
received: Counter[str] = Counter()


@app.post("/calls")
async def call(response: Response, idempotency_key: str = Header()):
    control = app.state.control
    await asyncio.sleep(control.delay_ms / 1000)
    response.status_code = control.status
    if control.status >= 400:
        return {"error": "failing on request"}
    received[idempotency_key] += 1
    return {"applied": received[idempotency_key] == 1}


@app.post("/control")
async def control(body: Control):
    app.state.control = body
    return body


@app.get("/stats")
async def stats():
    return {"requests": received.total(), "applied": len(received), "by_key": received}


def main() -> None:
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8090")), access_log=False)


if __name__ == "__main__":
    main()
