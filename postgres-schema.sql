CREATE TABLE IF NOT EXISTS forge_schema_version (
  version INTEGER PRIMARY KEY
);
CREATE TABLE IF NOT EXISTS jobs (
  cursor BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
  id TEXT PRIMARY KEY, spec JSONB NOT NULL, state TEXT NOT NULL,
  attempt INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL,
  created_at BIGINT NOT NULL, available_at BIGINT NOT NULL,
  worker TEXT, lease_token TEXT, lease_until BIGINT,
  result JSONB, checkpoint JSONB, error TEXT,
  submission_key TEXT UNIQUE, submission_hash TEXT
);
CREATE INDEX IF NOT EXISTS job_queue ON jobs
  (((COALESCE((spec->>'priority')::integer,0))) DESC,available_at,created_at,cursor)
  WHERE state='queued';
CREATE INDEX IF NOT EXISTS job_lease_expiry ON jobs(lease_until) WHERE state='running';
CREATE INDEX IF NOT EXISTS job_experiment ON jobs((COALESCE(spec->>'experiment','default')),cursor DESC);
CREATE TABLE IF NOT EXISTS job_events (
  seq BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  job_id TEXT NOT NULL REFERENCES jobs(id), state TEXT NOT NULL,
  attempt INTEGER NOT NULL, detail TEXT, at BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS job_event_lookup ON job_events(job_id,seq);
CREATE FUNCTION forge_job_event() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'INSERT' THEN
    INSERT INTO job_events(job_id,state,attempt,at)
    VALUES (NEW.id,NEW.state,NEW.attempt,NEW.created_at);
  ELSIF NEW.state <> OLD.state THEN
    INSERT INTO job_events(job_id,state,attempt,detail,at)
    VALUES (NEW.id,NEW.state,NEW.attempt,NEW.error,(extract(epoch FROM clock_timestamp())*1000)::bigint);
  END IF;
  RETURN NEW;
END;
$$;
CREATE TRIGGER forge_job_event AFTER INSERT OR UPDATE OF state ON jobs
FOR EACH ROW EXECUTE FUNCTION forge_job_event();
CREATE TABLE IF NOT EXISTS deployments (
  revision BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  name TEXT NOT NULL, job_id TEXT NOT NULL REFERENCES jobs(id), created_at BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS deployment_lookup ON deployments(name,revision DESC);
CREATE TABLE IF NOT EXISTS inference_stats (
  revision BIGINT PRIMARY KEY REFERENCES deployments(revision),
  requests BIGINT NOT NULL, samples BIGINT NOT NULL, feature_sums DOUBLE PRECISION[] NOT NULL, last_seen BIGINT NOT NULL
);
INSERT INTO forge_schema_version VALUES (1);
