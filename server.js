import { createServer } from 'node:http';
import { openRepository } from './repository.js';
import { IdempotencyConflict } from './submission.js';
import { ArtifactError, isDigest, openArtifactStore } from './artifact-store.js';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { featureCount, validModel, workloads } from './model.js';
import { readFileSync } from 'node:fs';
import { runtimeNames, recipeName, validPythonResult } from './python-spec.js';

const dashboard = readFileSync(new URL('./dashboard.html', import.meta.url));

const host = process.env.FORGE_HOST || '127.0.0.1';
const port = Number(process.env.FORGE_PORT ?? 8787);
const leaseMs = Number(process.env.FORGE_LEASE_MS ?? 15000);
const apiToken = process.env.FORGE_TOKEN;
const socketPath = process.env.FORGE_SOCKET;
if (!socketPath && !apiToken && !['127.0.0.1', '::1'].includes(host)) {
  throw new Error('FORGE_TOKEN is required when listening on a non-loopback address');
}
if (!Number.isInteger(leaseMs) || leaseMs < 300 || leaseMs > 3600000) {
  throw new Error('FORGE_LEASE_MS must be an integer from 300 to 3600000');
}
const store = await openRepository({
  path: process.env.FORGE_DB || 'forgeml.sqlite', databaseUrl: process.env.FORGE_DATABASE_URL,
  leaseMs, strategy: process.env.FORGE_SCHEDULER_STRATEGY
});
const artifactLimit = Number(process.env.FORGE_UPLOAD_LIMIT ?? 268435456);
if (!Number.isSafeInteger(artifactLimit) || artifactLimit < 1) throw new Error('Invalid FORGE_UPLOAD_LIMIT');
const artifacts = process.env.FORGE_ARTIFACT_DIR ? await openArtifactStore({
  directory: process.env.FORGE_ARTIFACT_DIR, maxBytes: artifactLimit,
  s3Url: process.env.FORGE_S3_URL, bucket: process.env.FORGE_S3_BUCKET
}) : null;
let recovering;
const recovery = setInterval(() => {
  recovering ??= store.recover().catch(error => console.error('Lease recovery failed:', error.message))
    .finally(() => { recovering = undefined; });
}, Math.min(leaseMs / 2, 1000));

class RequestError extends Error {}

async function readBody(request) {
  let size = 0;
  const chunks = [];
  for await (const chunk of request.iterator({ destroyOnReturn: false })) {
    size += chunk.length;
    if (size > 262144) {
      request.resume();
      throw new RequestError('Request body exceeds 256 KiB');
    }
    chunks.push(chunk);
  }
  try {
    const body = JSON.parse(Buffer.concat(chunks));
    if (body && typeof body === 'object' && !Array.isArray(body)) return body;
  } catch {}
  throw new RequestError('Expected a JSON object');
}

function integer(body, key, fallback, min, max) {
  const value = Object.hasOwn(body, key) ? body[key] : fallback;
  if (!Number.isInteger(value) || value < min || value > max) {
    throw new RequestError(`${key} must be an integer from ${min} to ${max}`);
  }
  return value;
}

function validateSpec(body) {
  const runtime = body.runtime ?? 'builtin';
  if (!runtimeNames.includes(runtime)) throw new RequestError('Unsupported runtime');
  const custom = runtime === 'python-custom';
  if (custom ? !recipeName(body.recipe) : !workloads.includes(body.workload)) {
    throw new RequestError('Unsupported workload or invalid recipe name');
  }
  const experiment = body.experiment ?? 'default';
  if (!validName(experiment)) throw new RequestError('Invalid experiment name');
  const { dataset } = body;
  if (dataset !== undefined) {
    if (!Array.isArray(dataset) || dataset.length < 20 || dataset.length > 1000) {
      throw new RequestError('Dataset must contain 20–1000 rows');
    }
    const width = dataset[0]?.features?.length;
    if (!Number.isInteger(width) || width < 1 || width > 8 || dataset.some(row =>
      !validFeatures(row?.features, width, 1) ||
      (body.workload === 'linear-regression' ? !within(row.target, 1000) : ![0, 1].includes(row.target)))) {
      throw new RequestError('Invalid dataset. Use 1–8 features in [-1,1] and valid numeric targets');
    }
  }
  return {
    runtime, workload: custom ? 'custom' : body.workload, experiment, dataset,
    ...(custom ? { recipe: body.recipe, parameters: body.parameters ?? {} } : {}),
    ...(runtime !== 'builtin' ? {
      timeoutSeconds: integer(body, 'timeoutSeconds', 300, 1, 3600),
      memoryMiB: integer(body, 'memoryMiB', 1024, 128, 16384)
    } : {}),
    priority: integer(body, 'priority', 0, 0, 9),
    cpuUnits: integer(body, 'cpuUnits', 1, 1, 32),
    seed: integer(body, 'seed', 42, 0, 4294967295),
    samples: integer(body, 'samples', 1000, 20, 10000),
    epochs: integer(body, 'epochs', 100, 1, 20000),
    maxAttempts: integer(body, 'maxAttempts', 3, 1, 10)
  };
}

const validName = value => typeof value === 'string' && /^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$/.test(value);
const within = (value, limit) => Number.isFinite(value) && Math.abs(value) <= limit;
const validFeatures = (row, width, limit) =>
  Array.isArray(row) && row.length === width && row.every(value => within(value, limit));

const server = createServer(async (request, response) => {
  function send(status, body) {
    response.writeHead(status, { 'Content-Type': 'application/json' });
    response.end(JSON.stringify(body));
  }

  const [path, query] = (request.url ?? '/').split('?', 2);
  const search = new URLSearchParams(query);
  const method = request.method;
  if (method === 'GET' && path === '/health') return send(200, { status: 'ok' });
  if (method === 'GET' && path === '/') {
    response.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Referrer-Policy': 'no-referrer' });
    return response.end(dashboard);
  }
  if (apiToken && request.headers.authorization !== `Bearer ${apiToken}`) {
    return send(401, { error: 'Unauthorized' });
  }
  try {
    if (artifacts && method === 'POST' && path === '/artifacts') {
      if (Number(request.headers['content-length']) > artifactLimit) {
        request.resume();
        return send(413, { error: 'Artifact exceeds the configured size limit' });
      }
      const source = Readable.from(request.iterator({ destroyOnReturn: false }));
      try {
        return send(201, await artifacts.put(source, request.headers['x-content-sha256']));
      } finally {
        request.resume();
      }
    }
    const object = path.match(/^\/artifacts\/([a-f0-9]{64})$/);
    if (artifacts && method === 'GET' && object) {
      const stream = await artifacts.open(object[1]);
      response.writeHead(200, { 'Content-Type': 'application/octet-stream', 'X-Content-SHA256': object[1] });
      await pipeline(stream, response);
      return;
    }
    if (artifacts && method === 'POST' && path === '/dataset-versions') {
      const { name, artifact, format, schema } = await readBody(request);
      if (!validName(name) || !isDigest(artifact) || !['csv', 'jsonl'].includes(format) ||
          !Array.isArray(schema) || schema.length < 1 || schema.length > 256 ||
          schema.some(column => !validName(column?.name) ||
            !['number', 'string', 'boolean'].includes(column?.type)) ||
          new Set(schema.map(column => column.name)).size !== schema.length) {
        throw new RequestError('Invalid dataset version metadata or schema');
      }
      const data = await artifacts.describe(artifact);
      const manifest = { kind: 'dataset-version-v1', name, artifact, format, bytes: data.bytes,
        schema: schema.map(({ name, type }) => ({ name, type })) };
      const { digest } = await artifacts.put(Readable.from([Buffer.from(JSON.stringify(manifest))]));
      return send(201, { version: digest, ...manifest });
    }
    if (method === 'GET' && path === '/jobs') {
      const experiment = search.get('experiment');
      const before = Number(search.get('before') ?? Number.MAX_SAFE_INTEGER);
      if ((experiment !== null && !validName(experiment)) || !Number.isSafeInteger(before) || before < 1) {
        throw new RequestError('Invalid experiment or cursor');
      }
      return send(200, await store.list(experiment, before));
    }
    if (method === 'GET' && path === '/stats') return send(200, await store.counts());
    if (method === 'GET' && path === '/models') return send(200, await store.models());
    if (method === 'GET' && path === '/deployments') return send(200, await store.deployments());
    const serving = path.match(/^\/deployments\/([a-zA-Z0-9][a-zA-Z0-9_-]{0,63})(?:\/(predict|monitor|revisions))?$/);
    if (serving) {
      const [, name, action] = serving;
      if (method === 'PUT' && !action) {
        const { jobId } = await readBody(request);
        if (typeof jobId !== 'string') throw new RequestError('jobId must be a string');
        const revision = await store.deploy(name, jobId);
        return revision ? send(200, revision) : send(409, { error: 'A successful compatible training run is required' });
      }
      if (method === 'GET' && action === 'revisions') return send(200, await store.revisions(name));
      if ((method === 'GET' && action === 'monitor') || (method === 'POST' && action === 'predict')) {
        // Read the body before resolving the active revision so promotion cannot split a request.
        const body = action === 'predict' ? await readBody(request) : null;
        const active = await store.deployment(name);
        if (!active) return send(404, { error: 'Deployment not found' });
        if (!body) return send(200, await store.monitor(active));
        const width = featureCount(await store.rawSpec(active.job_id));
        const { features } = body;
        if (!Array.isArray(features) || features.length < 1 || features.length > 500 ||
            !features.every(row => validFeatures(row, width, 1000))) {
          throw new RequestError(`Expected 1–500 rows, each with ${width} finite features in [-1000,1000]`);
        }
        return send(200, { revision: active.revision, predictions: await store.infer(active, features) });
      }
    }
    if (method === 'POST' && path === '/jobs') {
      const key = request.headers['idempotency-key'] ?? null;
      if (key !== null && (typeof key !== 'string' || !/^[a-zA-Z0-9._:-]{1,128}$/.test(key))) {
        throw new RequestError('Invalid Idempotency-Key header');
      }
      return send(201, await store.submit(validateSpec(await readBody(request)), key));
    }
    if (method === 'POST' && path === '/workers/claim') {
      const body = await readBody(request);
      const { worker } = body;
      if (typeof worker !== 'string' || !worker.trim() || worker.length > 128) {
        throw new RequestError('worker must be a nonempty string up to 128 characters');
      }
      const runtimes = body.runtimes ?? ['builtin'];
      const recipes = body.recipes ?? [];
      if (!Array.isArray(runtimes) || runtimes.length > runtimeNames.length ||
          runtimes.some(name => !runtimeNames.includes(name)) || !Array.isArray(recipes) ||
          recipes.length > 100 || !recipes.every(recipeName)) throw new RequestError('Invalid worker capabilities');
      await store.recover();
      return send(200, await store.claim(worker, integer(body, 'capacity', 1, 1, 32), runtimes, recipes));
    }
    const match = path.match(/^\/jobs\/([a-f0-9-]{36})(?:\/(heartbeat|finish|checkpoint|events|cancel))?$/);
    if (match) {
      const [, id, action] = match;
      if (method === 'GET' && !action) {
        const job = await store.inspect(id);
        return job ? send(200, job) : send(404, { error: 'Job not found' });
      }
      if (method === 'GET' && action === 'events') {
        return await store.inspect(id) ? send(200, await store.events(id)) : send(404, { error: 'Job not found' });
      }
      if (method === 'POST' && action === 'cancel') {
        return await store.cancel(id) ? send(200, { cancelled: true }) : send(409, { error: 'Job cannot be cancelled' });
      }
      if (method === 'POST' && ['heartbeat', 'finish', 'checkpoint'].includes(action)) {
        const body = await readBody(request);
        if (typeof body.token !== 'string') throw new RequestError('Missing lease token');
        if (action === 'finish') {
          const spec = await store.rawSpec(id);
          const baseline = body.result?.baseline;
          const width = spec ? featureCount(spec) : 0;
          const validBaseline = baseline === undefined ||
            (validFeatures(baseline?.means, width, 1) && validFeatures(baseline?.stds, width, 2) &&
              baseline.stds.every(value => value >= 0));
          const success = spec && (spec.runtime && spec.runtime !== 'builtin'
            ? validPythonResult(body.result)
            : validBaseline && validModel({ spec, result: body.result }));
          const failure = typeof body.error === 'string' && body.error.length > 0;
          if (!(success && !Object.hasOwn(body, 'error')) && !(failure && !Object.hasOwn(body, 'result'))) {
            throw new RequestError('Expected exactly one result object or error string');
          }
        }
        if (action === 'checkpoint') {
          const spec = await store.rawSpec(id);
          const point = body.checkpoint;
          const width = spec ? featureCount(spec) : 0;
          if (!spec || (spec.runtime && !['builtin', 'pytorch'].includes(spec.runtime)) ||
              !Number.isInteger(point?.epoch) || point.epoch < 1 || point.epoch >= spec.epochs ||
              !validFeatures(point.weights, width, 1000000) || !within(point.intercept, 1000000)) {
            throw new RequestError('Invalid checkpoint');
          }
          return await store.checkpoint(id, body.token, point)
            ? send(200, { accepted: true }) : send(409, { error: 'Checkpoint or lease is stale' });
        }
        const accepted = action === 'heartbeat'
          ? await store.heartbeat(id, body.token)
          : await store.finish(id, body.token, body);
        return accepted ? send(200, { accepted }) : send(409, { error: 'Lease is no longer active' });
      }
    }
    return send(404, { error: 'Route not found' });
  } catch (error) {
    if (response.headersSent || response.destroyed) {
      response.destroy();
      return;
    }
    if (error instanceof ArtifactError) return send(error.status, { error: error.message });
    if (error instanceof IdempotencyConflict) return send(409, { error: error.message });
    if (error instanceof RequestError) return send(400, { error: error.message });
    console.error(error);
    return send(500, { error: 'Internal error' });
  }
});

if (socketPath) {
  server.listen(socketPath, () => console.log('ForgeML listening on local socket'));
} else {
  server.listen(port, host, () => console.log(`ForgeML listening on port ${server.address().port}`));
}
function shutdown() {
  clearInterval(recovery);
  server.close(() => void Promise.resolve(recovering).then(() => store.close()).catch(console.error));
}
process.once('SIGTERM', shutdown);
process.once('SIGINT', shutdown);
