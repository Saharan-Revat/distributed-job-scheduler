WITH d AS (
  UPDATE jobs SET status = 'CANCELLED', lease_owner = NULL, lease_expires_at = NULL,
         finished_at = now(), updated_at = now()
  WHERE id = $1 AND attempt = $2 AND status || '' = 'RUNNING' AND lease_owner = $3
    AND cancel_requested
  RETURNING id, attempt),
u AS (
  UPDATE job_attempts a SET outcome = 'CANCELLED', started_at = $4, finished_at = now()
  FROM d WHERE a.job_id = d.id AND a.attempt = d.attempt)
SELECT id FROM d
