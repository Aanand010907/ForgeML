import { randomUUID } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { predict, validModel } from './model.js';
import { IdempotencyConflict, submissionHash } from './submission.js';
import { schedulerOrder } from './scheduler-strategy.js';

function publicJob(row) {
  if (!row) return null;
  const { lease_token, checkpoint, submission_key, submission_hash, spec, ...job } = row;
  const { dataset, ...config } = spec;
  return { ...job, spec: config, datasetRows: dataset?.length ?? null, checkpointEpoch: checkpoint?.epoch ?? null };
}

export async function openPostgres(connectionString, { leaseMs, now, strategy = 'priority' }) {
  const timestamp = "(COALESCE($1::bigint,(extract(epoch FROM clock_timestamp())*1000)::bigint))";
  const order = schedulerOrder(strategy, {
    priority: "COALESCE((spec->>'priority')::integer,0)",
    size: "COALESCE((spec->>'cpuUnits')::integer,1)",
    sequence: 'cursor',
    waiting: timestamp + '-created_at'
  });
  const { default: pg } = await import('pg');
  const pool = new pg.Pool({
    connectionString,
    max: 10,
    connectionTimeoutMillis: 5000,
    types: { getTypeParser: (oid, format) => oid === 20 ? Number : pg.types.getTypeParser(oid, format) }
  });
  pool.on('error', error => console.error('Idle PostgreSQL connection failed:', error.message));
  async function transaction(callback) {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      const result = await callback(client);
      await client.query('COMMIT');
      return result;
    } catch (error) {
      await client.query('ROLLBACK').catch(() => {});
      throw error;
    } finally {
      client.release();
    }
  }
  try {
    await transaction(async client => {
      await client.query('SELECT pg_advisory_xact_lock(841204051)');
      await client.query('CREATE TABLE IF NOT EXISTS forge_schema_version (version INTEGER PRIMARY KEY)');
      const version = await client.query('SELECT version FROM forge_schema_version WHERE version=1');
      if (!version.rowCount) await client.query(await readFile(new URL('./postgres-schema.sql', import.meta.url), 'utf8'));
    });
  } catch (error) {
    await pool.end();
    throw error;
  }

  const rows = async (sql, params = [], db = pool) => (await db.query(sql, params)).rows;
  const one = async (...args) => (await rows(...args))[0];
  const change = async (sql, params) => (await pool.query(sql, params)).rowCount === 1;
  const job = id => one('SELECT * FROM jobs WHERE id=$1', [id]);
  const active = (name, db) => one('SELECT * FROM deployments WHERE name=$1 ORDER BY revision DESC LIMIT 1', [name], db);
  const clock = now
    ? () => Number(now())
    : null;
  const time = () => clock ? clock() : null;
  const fence = "id=$2 AND lease_token=$3 AND state='running' AND lease_until>" + timestamp;
  return {
    close: () => pool.end(),
    async inspect(id) { return publicJob(await job(id)); },
    async list(experiment, before) {
      return (await rows("SELECT * FROM jobs WHERE cursor<$1 AND ($2::text IS NULL OR COALESCE(spec->>'experiment','default')=$2) ORDER BY cursor DESC LIMIT 50",
        [before, experiment])).map(publicJob);
    },
    events: id => rows('SELECT * FROM job_events WHERE job_id=$1 ORDER BY seq', [id]),
    cancel: id => change(`UPDATE jobs SET state='cancelled',worker=NULL,lease_token=NULL,lease_until=NULL
      WHERE id=$1 AND state IN ('queued','running')`, [id]),
    submit(spec, key = null) {
      return transaction(async client => {
        const hash = key === null ? null : submissionHash(spec);
        const inserted = await one(`INSERT INTO jobs(id,spec,state,max_attempts,created_at,available_at,submission_key,submission_hash)
          VALUES ($2,$3,'queued',$4,${timestamp},${timestamp},$5,$6)
          ON CONFLICT(submission_key) DO NOTHING RETURNING *`,
        [time(), randomUUID(), JSON.stringify(spec), spec.maxAttempts, key, hash], client);
        if (inserted) return publicJob(inserted);
        const existing = await one('SELECT * FROM jobs WHERE submission_key=$1', [key], client);
        if (existing.submission_hash !== hash) throw new IdempotencyConflict('Idempotency key already used for a different job');
        return publicJob(existing);
      });
    },
    async recover() {
      await pool.query(`WITH expired AS (
        SELECT id FROM jobs WHERE state='running' AND lease_until<=${timestamp}
        ORDER BY lease_until LIMIT 100 FOR UPDATE SKIP LOCKED
      ) UPDATE jobs SET state=CASE WHEN attempt<max_attempts THEN 'queued' ELSE 'failed' END,
        available_at=${timestamp},error='Worker lease expired',worker=NULL,lease_token=NULL,lease_until=NULL
        WHERE id IN (SELECT id FROM expired)`, [time()]);
    },
    async claim(worker, capacity = 1, runtimes = ['builtin'], recipes = []) {
      const token = randomUUID();
      const claimed = await one(`WITH candidate AS (
        SELECT id FROM jobs WHERE state='queued' AND available_at<=${timestamp}
          AND COALESCE((spec->>'cpuUnits')::integer,1)<=$5
          AND COALESCE(spec->>'runtime','builtin')=ANY($6::text[])
          AND (COALESCE(spec->>'runtime','builtin')<>'python-custom' OR spec->>'recipe'=ANY($7::text[]))
        ORDER BY ${order}
        LIMIT 1 FOR UPDATE SKIP LOCKED
      ) UPDATE jobs SET state='running',worker=$2,lease_token=$3,lease_until=${timestamp}+$4::bigint,
        attempt=attempt+1,error=NULL WHERE id IN (SELECT id FROM candidate)
        RETURNING id,spec,attempt,checkpoint`, [time(), worker, token, leaseMs, capacity, runtimes, recipes]);
      return claimed ? { ...claimed, token, leaseMs } : null;
    },
    heartbeat: (id, token) => change(`UPDATE jobs SET lease_until=${timestamp}+$4::bigint WHERE ${fence}`,
      [time(), id, token, leaseMs]),
    finish: (id, token, { result, error }) => change(`UPDATE jobs SET
      state=CASE WHEN $4::text IS NULL THEN 'succeeded' WHEN attempt<max_attempts THEN 'queued' ELSE 'failed' END,
      available_at=${timestamp}+250*(1::bigint << (attempt-1)),result=$5,error=$4,
      worker=NULL,lease_token=NULL,lease_until=NULL,
      checkpoint=CASE WHEN $4 IS NULL THEN NULL ELSE checkpoint END WHERE ${fence}`,
    [time(), id, token, error ?? null, result ? JSON.stringify(result) : null]),
    checkpoint: (id, token, point) => change(`UPDATE jobs SET checkpoint=$4 WHERE ${fence}
      AND COALESCE((checkpoint->>'epoch')::integer,0)<$5`, [time(), id, token, JSON.stringify(point), point.epoch]),
    async rawSpec(id) { return (await job(id))?.spec ?? null; },
    async models() {
      return (await rows("SELECT * FROM jobs WHERE state='succeeded' ORDER BY cursor DESC LIMIT 50")).map(publicJob);
    },
    deployments: () => rows('SELECT DISTINCT ON (name) * FROM deployments ORDER BY name,revision DESC'),
    revisions: name => rows('SELECT * FROM deployments WHERE name=$1 ORDER BY revision DESC LIMIT 50', [name]),
    deployment: name => active(name),
    deploy(name, id) {
      return transaction(async client => {
        await client.query('SELECT pg_advisory_xact_lock(841204052,hashtext($1))', [name]);
        const run = await one('SELECT * FROM jobs WHERE id=$1', [id], client);
        if (run?.state !== 'succeeded' || !validModel(run)) return null;
        const previous = await active(name, client);
        if (previous?.job_id === id) return previous;
        return one(`INSERT INTO deployments(name,job_id,created_at) VALUES ($2,$3,${timestamp}) RETURNING *`,
          [time(), name, id], client);
      });
    },
    async infer(deployment, features) {
      const run = await job(deployment.job_id);
      const predictions = features.map(row => predict(run.spec.workload, run.result.model, row));
      const sums = features[0].map((_, index) => features.reduce((sum, row) => sum + row[index], 0));
      await pool.query(`INSERT INTO inference_stats VALUES ($2,1,$3,$4,${timestamp})
        ON CONFLICT(revision) DO UPDATE SET requests=inference_stats.requests+1,
          samples=inference_stats.samples+excluded.samples,
          feature_sums=ARRAY(SELECT entry.value+(excluded.feature_sums)[entry.i::integer]
            FROM unnest(inference_stats.feature_sums) WITH ORDINALITY AS entry(value,i) ORDER BY entry.i),
          last_seen=GREATEST(inference_stats.last_seen,excluded.last_seen)`,
      [time(), deployment.revision, features.length, sums]);
      return predictions;
    },
    async monitor(deployment) {
      const [run, stats] = await Promise.all([job(deployment.job_id),
        one('SELECT * FROM inference_stats WHERE revision=$1', [deployment.revision])]);
      const baseline = run.result.baseline;
      const means = stats ? stats.feature_sums.map(sum => sum / stats.samples) : null;
      const drift = baseline && means ? means.map((mean, i) => baseline.stds[i] > 0
        ? Math.abs(mean - baseline.means[i]) / baseline.stds[i] : null) : null;
      return { ...deployment, requests: stats?.requests ?? 0, samples: stats?.samples ?? 0,
        lastSeen: stats?.last_seen ?? null, trainingBaseline: baseline ?? null,
        servingMeans: means, standardizedMeanShift: drift,
        alert: (stats?.samples ?? 0) >= 30 && (drift?.some(value => value !== null && value > 1) ?? false) };
    },
    counts: () => rows('SELECT state,count(*) FROM jobs GROUP BY state')
  };
}
