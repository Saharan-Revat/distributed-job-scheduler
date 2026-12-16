UPDATE jobs SET lease_expires_at = now() + make_interval(secs => $3)
WHERE id = ANY($1::uuid[]) AND status || '' = 'RUNNING' AND lease_owner = $2
RETURNING id, attempt, cancel_requested
