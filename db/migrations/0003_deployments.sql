-- Written by scripts/deploy.sh and read through GET /v1/deployments.
CREATE TABLE deployments (
  id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  service       text NOT NULL,
  version       text NOT NULL,
  image_digest  text,
  environment   text NOT NULL,
  status        text NOT NULL CHECK (status IN ('IN_PROGRESS', 'SUCCEEDED', 'FAILED')),
  started_at    timestamptz NOT NULL,
  finished_at   timestamptz,
  actor         text NOT NULL
);
CREATE INDEX deployments_started ON deployments (started_at DESC, id DESC);
