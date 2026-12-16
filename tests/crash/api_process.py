"""The API on a port chosen by the test."""

import os

import uvicorn

if __name__ == "__main__":
    uvicorn.run(
        "djs_api.app:create_app", factory=True, port=int(os.environ["PORT"]), log_config=None
    )
