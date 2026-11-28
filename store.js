import { randomUUID } from 'node:crypto';
import { DatabaseSync } from 'node:sqlite';
import { predict, validModel } from './model.js';
import { IdempotencyConflict, submissionHash } from './submission.js';
import { schedulerOrder } from './scheduler-strategy.js';

export function openStore(path, { leaseMs, now = Date.now, strategy = 'priority' }) {
  const order = schedulerOrder(strategy, {
    priority: "COALESCE(json_extract(spec,'$.priority'),0)",
    size: "COALESCE(json_extract(spec,'$.cpuUnits'),1)",
    sequence: 'rowid',
    waiting: ':eligible-created_at'
  });
  const db = new DatabaseSync(path);
  db.exec(`
    PRAGMA journal_mode = WAL;
    PRAGMA busy_timeout = 5000;
    CREATE TABLE IF NOT EXISTS jobs (
      id TEXT PRIMARY KEY, spec TEXT NOT NULL, state TEXT NOT NULL,
      attempt INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL,
      created_at INTEGER NOT NULL, available_at INTEGER NOT NULL,
      worker TEXT, lease_token TEXT, lease_until INTEGER, result TEXT, error TEXT
    );
    CREATE INDEX IF NOT EXISTS job_queue ON jobs(state, available_at, created_at);
    CREATE TABLE IF NOT EXISTS job_events (
      seq INTEGER PRIMARY KEY, job_id TEXT NOT NULL, state TEXT NOT NULL,
      attempt INTEGER NOT NULL, detail TEXT, at INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS job_event_lookup ON job_events(job_id,seq);
    CREATE TRIGGER IF NOT EXISTS job_submitted AFTER INSERT ON jobs BEGIN
      INSERT INTO job_events(job_id,state,attempt,at)
        VALUES (NEW.id, NEW.state, NEW.attempt, NEW.created_at);
    END;
    CREATE TRIGGER IF NOT EXISTS job_transition AFTER UPDATE OF state ON jobs
      WHEN NEW.state <> OLD.state BEGIN
        INSERT INTO job_events(job_id,state,attempt,detail,at)
          VALUES (NEW.id, NEW.state, NEW.attempt, NEW.error,
            CAST(unixepoch('subsec') * 1000 AS INTEGER));
    END;
    CREATE TABLE IF NOT EXISTS deployments (
      revision INTEGER PRIMARY KEY, name TEXT NOT NULL, job_id TEXT NOT NULL, created_at INTEGER NOT NULL
    );
    CREATE INDEX IF NOT EXISTS deployment_lookup ON deployments(name,revision DESC);
    CREATE TABLE IF NOT EXISTS inference_stats (
      revision INTEGER PRIMARY KEY, requests INTEGER NOT NULL,
      samples INTEGER NOT NULL, feature_sums TEXT NOT NULL, last_seen INTEGER NOT NULL
    );
  `);
  db.exec('BEGIN IMMEDIATE');
  try {
    const columns = new Set(db.prepare("SELECT name FROM pragma_table_info('jobs')").all().map(row => row.name));
    for (const column of ['checkpoint', 'submission_key', 'submission_hash']) {
      if (!columns.has(column)) db.exec('ALTER TABLE jobs ADD COLUMN ' + column + ' TEXT');
    }
    db.exec('CREATE UNIQUE INDEX IF NOT EXISTS job_submission_key ON jobs(submission_key); COMMIT');
  } catch (error) {
    db.exec('ROLLBACK');
    db.close();
    throw error;
  }

  function publicJob(row) {
    if (!row) return null;
    const { lease_token, spec, result, checkpoint, submission_key, submission_hash, ...job } = row;
    const { dataset, ...config } = JSON.parse(spec);
    return {
      ...job, spec: config, datasetRows: dataset?.length ?? null,
      checkpointEpoch: JSON.parse(checkpoint)?.epoch ?? null, result: JSON.parse(result)
    };
  }

  function inspect(id) {
    return publicJob(db.prepare('SELECT * FROM jobs WHERE id = ?').get(id));
  }

  function deployment(name) {
    return db.prepare('SELECT * FROM deployments WHERE name=? ORDER BY revision DESC LIMIT 1').get(name);
  }

  return {
    close: () => db.close(),
    inspect,
    list(experiment, before) {
      return db.prepare(`SELECT rowid AS cursor,* FROM jobs WHERE rowid<?
        AND (? IS NULL OR COALESCE(json_extract(spec,'$.experiment'),'default')=?)
        ORDER BY rowid DESC LIMIT 50`)
        .all(before, experiment, experiment).map(publicJob);
    },
    events(id) {
      return db.prepare('SELECT * FROM job_events WHERE job_id=? ORDER BY seq').all(id);
    },
    cancel(id) {
      return db.prepare(`UPDATE jobs SET state='cancelled', worker=NULL, lease_token=NULL, lease_until=NULL
        WHERE id=? AND state IN ('queued','running')`).run(id).changes === 1;
    },
    submit(spec, key = null) {
      const id = randomUUID();
      const time = now();
      const hash = key === null ? null : submissionHash(spec);
      const inserted = db.prepare(`INSERT INTO jobs(id,spec,state,max_attempts,created_at,available_at,submission_key,submission_hash)
        VALUES (?,?,'queued',?,?,?,?,?) ON CONFLICT(submission_key) DO NOTHING RETURNING *`)
        .get(id, JSON.stringify(spec), spec.maxAttempts, time, time, key, hash);
      if (inserted) return publicJob(inserted);
      const existing = db.prepare('SELECT * FROM jobs WHERE submission_key=?').get(key);
      if (existing.submission_hash !== hash) throw new IdempotencyConflict('Idempotency key already used for a different job');
      return publicJob(existing);
    },
    recover() {
      const time = now();
      db.prepare(`UPDATE jobs SET
        state=CASE WHEN attempt < max_attempts THEN 'queued' ELSE 'failed' END,
        available_at=?, error='Worker lease expired', worker=NULL, lease_token=NULL, lease_until=NULL
        WHERE state='running' AND lease_until<=?`).run(time, time);
    },
    claim(worker, capacity = 1, runtimes = ['builtin'], recipes = []) {
      const time = now();
      const token = randomUUID();
      const row = db.prepare(`UPDATE jobs SET state='running', worker=?, attempt=attempt+1,
        lease_token=?, lease_until=?, error=NULL
        WHERE id=(SELECT id FROM jobs WHERE state='queued' AND available_at<=:eligible
          AND COALESCE(json_extract(spec,'$.cpuUnits'),1)<=?
          AND COALESCE(json_extract(spec,'$.runtime'),'builtin') IN (SELECT value FROM json_each(?))
          AND (COALESCE(json_extract(spec,'$.runtime'),'builtin') <> 'python-custom'
               OR json_extract(spec,'$.recipe') IN (SELECT value FROM json_each(?)))
          ORDER BY ${order} LIMIT 1)
        RETURNING id,spec,attempt,checkpoint`)
        .get({ ':eligible': time }, worker, token, time + leaseMs, capacity, JSON.stringify(runtimes), JSON.stringify(recipes));
      if (!row) return null;
      return { ...row, spec: JSON.parse(row.spec), checkpoint: JSON.parse(row.checkpoint), token, leaseMs };
    },
    heartbeat(id, token) {
      const time = now();
      return db.prepare(`UPDATE jobs SET lease_until=? WHERE id=? AND state='running'
        AND lease_token=? AND lease_until>?`).run(time + leaseMs, id, token, time).changes === 1;
    },
    finish(id, token, { result, error }) {
      const time = now();
      return db.prepare(`UPDATE jobs SET
        state=CASE WHEN ? IS NULL THEN 'succeeded'
                   WHEN attempt < max_attempts THEN 'queued' ELSE 'failed' END,
        available_at=? + 250 * (1 << (attempt-1)), result=?, error=?,
        worker=NULL, lease_token=NULL, lease_until=NULL,
        checkpoint=CASE WHEN ? IS NULL THEN NULL ELSE checkpoint END
        WHERE id=? AND state='running' AND lease_token=? AND lease_until>?`)
        .run(error ?? null, time, result ? JSON.stringify(result) : null, error ?? null, error ?? null, id, token, time)
        .changes === 1;
    },
    checkpoint(id, token, checkpoint) {
      return db.prepare(`UPDATE jobs SET checkpoint=? WHERE id=? AND state='running'
        AND lease_token=? AND lease_until>?
        AND COALESCE(json_extract(checkpoint,'$.epoch'),0)< ?`)
        .run(JSON.stringify(checkpoint), id, token, now(), checkpoint.epoch).changes === 1;
    },
    rawSpec(id) {
      const row = db.prepare('SELECT spec FROM jobs WHERE id=?').get(id);
      return row ? JSON.parse(row.spec) : null;
    },
    models() {
      return db.prepare(`SELECT * FROM jobs WHERE state='succeeded' ORDER BY rowid DESC LIMIT 50`)
        .all().map(publicJob);
    },
    deployments() {
      return db.prepare(`SELECT * FROM deployments WHERE revision IN
        (SELECT MAX(revision) FROM deployments GROUP BY name) ORDER BY name`).all();
    },
    revisions(name) {
      return db.prepare('SELECT * FROM deployments WHERE name=? ORDER BY revision DESC LIMIT 50').all(name);
    },
    deploy(name, id) {
      const job = inspect(id);
      if (job?.state !== 'succeeded' || !validModel({ ...job, spec: this.rawSpec(id) })) return null;
      if (deployment(name)?.job_id === id) return deployment(name);
      return db.prepare(`INSERT INTO deployments(name,job_id,created_at) VALUES (?,?,?)
        RETURNING *`).get(name, id, now());
    },
    deployment,
    infer(active, features) {
      const job = inspect(active.job_id);
      const predictions = features.map(row => predict(job.spec.workload, job.result.model, row));
      const sums = Array(features[0].length).fill(0);
      for (const row of features) {
        for (let i = 0; i < row.length; i++) sums[i] += row[i];
      }
      db.prepare(`INSERT INTO inference_stats VALUES (?,1,?,?,?) ON CONFLICT(revision)
        DO UPDATE SET requests=requests+1,samples=samples+excluded.samples,
          feature_sums=(SELECT json_group_array(total) FROM (
            SELECT previous.value+incoming.value AS total
            FROM json_each(inference_stats.feature_sums) AS previous
            JOIN json_each(excluded.feature_sums) AS incoming ON previous.key=incoming.key
            ORDER BY previous.key
          )),last_seen=MAX(inference_stats.last_seen,excluded.last_seen)`)
        .run(active.revision, features.length, JSON.stringify(sums), now());
      return predictions;
    },
    monitor(active) {
      const stats = db.prepare('SELECT * FROM inference_stats WHERE revision=?').get(active.revision);
      const baseline = inspect(active.job_id).result.baseline;
      const means = stats ? JSON.parse(stats.feature_sums).map(sum => sum / stats.samples) : null;
      const drift = baseline && means
        ? means.map((mean, i) => baseline.stds[i] > 0
          ? Math.abs(mean - baseline.means[i]) / baseline.stds[i] : null)
        : null;
      return {
        ...active, requests: stats?.requests ?? 0, samples: stats?.samples ?? 0,
        lastSeen: stats?.last_seen ?? null, trainingBaseline: baseline ?? null,
        servingMeans: means, standardizedMeanShift: drift,
        alert: (stats?.samples ?? 0) >= 30 && (drift?.some(value => value !== null && value > 1) ?? false)
      };
    },
    counts() {
      return db.prepare('SELECT state, count(*) AS count FROM jobs GROUP BY state').all();
    }
  };
}
