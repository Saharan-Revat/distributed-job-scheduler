WITH d AS (
  UPDATE jobs SET last_error_class = $5, last_error = $6,
         
         status = CASE WHEN cancel_requested THEN 'CANCELLED'
                       WHEN ($7::boolean) AND attempt < max_attempts THEN 'RETRY_WAIT' ELSE 'DEAD' END,
         next_run_at = CASE WHEN NOT cancel_requested AND ($7::boolean) AND attempt < max_attempts THEN now() + make_interval(
           secs => random() * least($9::float8,
                                    $8::float8 * power(2, least(attempt - 1, 30))))
           END,
         finished_at = CASE WHEN cancel_requested OR NOT (($7::boolean) AND attempt < max_attempts) THEN now() END,
         lease_owner = NULL, lease_expires_at = NULL, updated_at = now()
  WHERE id = $1 AND attempt = $2 AND status || '' = 'RUNNING' AND lease_owner = $3
  RETURNING *),
u AS (
  UPDATE job_attempts a SET outcome = 'FAILED', started_at = $4, finished_at = now(),
         error_class = $5, error = $6
  FROM d WHERE a.job_id = d.id AND a.attempt = d.attempt),
o AS (
  INSERT INTO outbox (job_id, topic, message_key, body, headers)
  SELECT d.id, 'jobs.dlq', d.id::text,
       jsonb_build_object('schema_version', 1, 'message_id', gen_random_uuid(),
         'kind', 'JOB_DEAD', 'job_id', d.id, 'job_type', d.job_type,
         'runtime', d.runtime, 'priority', d.priority, 'attempt', d.attempt,
         'error_class', d.last_error_class, 'error', d.last_error,
         'failed_at', clock_timestamp()),
       coalesce(d.trace_context, '{}') || '{"schema-version": "1"}' FROM d WHERE d.status = 'DEAD')
SELECT status FROM d
