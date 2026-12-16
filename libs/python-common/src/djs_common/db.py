import json

import asyncpg


def _dumps(value) -> str:
    return json.dumps(value, allow_nan=False)


async def _init(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec("jsonb", encoder=_dumps, decoder=json.loads, schema="pg_catalog")


async def create_pool(url: str, size: int) -> asyncpg.Pool:
    return await asyncpg.create_pool(
        url, min_size=min(2, size), max_size=size, init=_init, command_timeout=30
    )


# Errors that mean "the database is unreachable or restarting; try again".
TRANSIENT_ERRORS = (
    OSError,
    TimeoutError,
    asyncpg.InterfaceError,
    # asyncpg can raise this when the server closes a connection just as it is used.
    asyncpg.InternalClientError,
    asyncpg.PostgresConnectionError,
    asyncpg.OperatorInterventionError,
    asyncpg.InsufficientResourcesError,
    asyncpg.TransactionRollbackError,
)
