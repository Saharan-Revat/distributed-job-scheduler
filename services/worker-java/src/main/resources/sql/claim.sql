WITH c AS (
  UPDATE jobs SET status = 'RUNNING', attempt = attempt + 1, lease_owner = $2,
         lease_expires_at = now() + make_interval(secs => $3), updated_at = now()
  WHERE id = ANY($1::uuid[]) AND status || '' = 'QUEUED'
  RETURNING id, attempt, job_type, payload),
a AS (
  INSERT INTO job_attempts (job_id, attempt, worker_id, service_version, claimed_at)
  SELECT id, attempt, $2, $4, clock_timestamp() FROM c)
SELECT id, attempt, job_type, payload FROM c
