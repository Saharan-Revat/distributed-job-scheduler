SELECT id, attempt, cancel_requested FROM jobs
WHERE id = ANY($1::uuid[]) AND status || '' = 'RUNNING' AND lease_owner = $2
