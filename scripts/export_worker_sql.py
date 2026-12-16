"""Write the Python worker's SQL to files the Java worker loads.

Run `make worker-sql` after changing djs_worker/store.py. A unit test fails if the
files are out of date, so the two workers can never follow different rules.
"""

from pathlib import Path

from djs_worker import store

TARGET = Path(__file__).parents[1] / "services/worker-java/src/main/resources/sql"
NAMES = ["CLAIM", "SUCCEED", "FAIL", "CANCELLED", "RENEW", "CHECK"]


def expected() -> dict[Path, str]:
    return {TARGET / f"{name.lower()}.sql": getattr(store, name).strip() + "\n" for name in NAMES}


if __name__ == "__main__":
    for path, text in expected().items():
        path.write_text(text)
        print(path.relative_to(Path.cwd()))
