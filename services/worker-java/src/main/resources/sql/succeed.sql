WITH d AS (
  UPDATE jobs SET status = 'SUCCEEDED', lease_owner = NULL, lease_expires_at = NULL,
         last_error_class = NULL, last_error = NULL,
         finished_at = now(), updated_at = now()
  WHERE id = $1 AND attempt = $2 AND status || '' = 'RUNNING' AND lease_owner = $3
  RETURNING id, attempt),
e AS (
  INSERT INTO job_effects (job_id, effect_name, attempt, amount)
  SELECT d.id, x.name, d.attempt, x.amount
  FROM d, unnest($5::text[], $6::bigint[]) AS x(name, amount)),
u AS (
  UPDATE job_attempts a SET outcome = 'SUCCEEDED', started_at = $4, finished_at = now()
  FROM d WHERE a.job_id = d.id AND a.attempt = d.attempt)
SELECT id FROM d
