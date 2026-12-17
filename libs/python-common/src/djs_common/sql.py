"""SQL pieces used by more than one service. Each expects a jobs row named in `t`."""


def _headers(t: str) -> str:
    return f"""coalesce({t}.trace_context, '{{}}') || '{{"schema-version": "1"}}'"""


def enqueue_values(t: str, reason: str) -> str:
    """Columns for an outbox row that sends a job to its retry lane."""
    return f"""{t}.id, 'jobs.' || {t}.runtime || '.retry', {t}.id::text,
       jsonb_build_object('schema_version', 1, 'message_id', gen_random_uuid(),
         'job_id', {t}.id, 'job_type', {t}.job_type, 'runtime', {t}.runtime,
         'priority', {t}.priority, 'reason', {reason}, 'enqueued_at', clock_timestamp()),
       {_headers(t)}"""


def dead_letter_values(t: str) -> str:
    """Columns for an outbox row that announces a dead job."""
    return f"""{t}.id, 'jobs.dlq', {t}.id::text,
       jsonb_build_object('schema_version', 1, 'message_id', gen_random_uuid(),
         'kind', 'JOB_DEAD', 'job_id', {t}.id, 'job_type', {t}.job_type,
         'runtime', {t}.runtime, 'priority', {t}.priority, 'attempt', {t}.attempt,
         'error_class', {t}.last_error_class, 'error', {t}.last_error,
         'failed_at', clock_timestamp()),
       {_headers(t)}"""


OUTBOX = "INSERT INTO outbox (job_id, topic, message_key, body, headers)"


def end_attempt(retryable: str, base: str, cap: str) -> str:
    """SET clause for an attempt that did not succeed.

    Retries wait a random time up to min(cap, base * 2^(attempt-1)) seconds, so that
    jobs that failed together do not all come back together.
    """
    retry = f"({retryable}) AND attempt < max_attempts"
    return f"""
         status = CASE WHEN cancel_requested THEN 'CANCELLED'
                       WHEN {retry} THEN 'RETRY_WAIT' ELSE 'DEAD' END,
         next_run_at = CASE WHEN NOT cancel_requested AND {retry} THEN now() + make_interval(
           secs => random() * least({cap}::float8,
                                    {base}::float8 * power(2, least(attempt - 1, 30))))
           END,
         finished_at = CASE WHEN cancel_requested OR NOT ({retry}) THEN now() END,
         lease_owner = NULL, lease_expires_at = NULL, updated_at = now()"""
