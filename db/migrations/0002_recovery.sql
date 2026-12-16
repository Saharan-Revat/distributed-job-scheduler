-- Requeueing a dead job grants more attempts, so the total has no fixed upper limit.
-- The API still limits what a client can ask for.
ALTER TABLE jobs DROP CONSTRAINT jobs_max_attempts_check;
ALTER TABLE jobs ADD CONSTRAINT jobs_max_attempts_check CHECK (max_attempts >= 1);

-- Failed jobs are listed per client, newest first.
DROP INDEX jobs_dead;
CREATE INDEX jobs_dead ON jobs (client_id, finished_at, id) WHERE status = 'DEAD';
