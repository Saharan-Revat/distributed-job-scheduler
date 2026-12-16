CREATE TABLE jobs (
  id                uuid PRIMARY KEY,
  client_id         text NOT NULL,
  idempotency_key   text NOT NULL,
  request_hash      bytea NOT NULL,
  job_type          text NOT NULL,
  runtime           text NOT NULL CHECK (runtime IN ('python', 'java')),
  priority          text NOT NULL CHECK (priority IN ('high', 'normal', 'low')),
  payload           jsonb NOT NULL,
  status            text NOT NULL CHECK (status IN
                      ('QUEUED', 'RUNNING', 'RETRY_WAIT', 'SUCCEEDED', 'DEAD', 'CANCELLED')),
  attempt           int NOT NULL DEFAULT 0,  -- also the fencing token
  max_attempts      int NOT NULL DEFAULT 5 CHECK (max_attempts BETWEEN 1 AND 100),
  lease_owner       text,
  lease_expires_at  timestamptz,
  next_run_at       timestamptz,
  cancel_requested  boolean NOT NULL DEFAULT false,
  last_error_class  text,
  last_error        text,
  trace_context     jsonb,
  received_at       timestamptz NOT NULL,
  created_at        timestamptz NOT NULL DEFAULT now(),
  updated_at        timestamptz NOT NULL DEFAULT now(),
  finished_at       timestamptz,
  UNIQUE (client_id, idempotency_key),
  CHECK ((status = 'RUNNING') = (lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL)),
  CHECK ((status = 'RETRY_WAIT') = (next_run_at IS NOT NULL)),
  CHECK ((status IN ('SUCCEEDED', 'DEAD', 'CANCELLED')) = (finished_at IS NOT NULL))
);

-- For background scans only. Claim and finish queries must use the primary key:
-- these fill with dead entries as jobs change state (PLAN.md section 2.1).
CREATE INDEX jobs_lease  ON jobs (lease_expires_at) WHERE status = 'RUNNING';
CREATE INDEX jobs_retry  ON jobs (next_run_at)      WHERE status = 'RETRY_WAIT';
CREATE INDEX jobs_queued ON jobs (updated_at)       WHERE status = 'QUEUED';
CREATE INDEX jobs_dead   ON jobs (finished_at, id)  WHERE status = 'DEAD';

CREATE TABLE job_attempts (
  job_id           uuid NOT NULL REFERENCES jobs (id),
  attempt          int NOT NULL,
  worker_id        text NOT NULL,
  service_version  text NOT NULL,
  claimed_at       timestamptz NOT NULL,
  started_at       timestamptz,
  finished_at      timestamptz,
  outcome          text CHECK (outcome IN ('SUCCEEDED', 'FAILED', 'ABANDONED', 'CANCELLED')),
  error_class      text,
  error            text,
  PRIMARY KEY (job_id, attempt)
);

CREATE TABLE outbox (
  id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  job_id       uuid NOT NULL,
  topic        text NOT NULL,
  message_key  text NOT NULL,
  body         jsonb NOT NULL,
  headers      jsonb NOT NULL DEFAULT '{}',
  created_at   timestamptz NOT NULL DEFAULT now()
) WITH (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 5000);

CREATE TABLE job_effects (
  job_id       uuid NOT NULL REFERENCES jobs (id),
  effect_name  text NOT NULL,
  attempt      int NOT NULL,
  amount       bigint NOT NULL,
  applied_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (job_id, effect_name)
);
