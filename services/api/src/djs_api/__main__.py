import os

import uvicorn


def main() -> None:
    uvicorn.run(
        "djs_api.app:create_app",
        factory=True,
        host="0.0.0.0",
        port=8080,
        workers=int(os.environ.get("DJS_API_WORKERS", "1")),
        log_config=None,
        access_log=False,
    )


if __name__ == "__main__":
    main()
