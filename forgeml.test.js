import assert from 'node:assert/strict';
import { spawn, execFileSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, readdir, readFile, rm, rmdir, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import { Worker } from 'node:worker_threads';
import { openStore } from './store.js';
import { socketRequest } from './client.js';
import { runPython } from './python-runner.js';

const spec = { workload: 'linear-regression', seed: 42, samples: 1000, epochs: 100, maxAttempts: 3 };

test('leases fence stale completions and failures exhaust the retry budget', () => {
  let time = 1000;
  const store = openStore(':memory:', { leaseMs: 900, now: () => time });
  try {
    const { id } = store.submit({ ...spec, maxAttempts: 2 });
    const first = store.claim('first');
    assert.equal(store.claim('second'), null);
    time += 600;
    assert.equal(store.heartbeat(id, first.token), true);
    time += 400;
    store.recover();
    assert.equal(store.inspect(id).state, 'running');
    assert.equal(store.finish(id, first.token, { error: 'failed attempt' }), true);
    assert.equal(store.claim('second'), null);
    time += 250;
    const second = store.claim('second');
    assert.equal(second.attempt, 2);
    assert.equal(store.finish(id, first.token, { result: {} }), false);
    assert.equal(store.finish(id, second.token, { error: 'failed again' }), true);
    assert.equal(store.inspect(id).state, 'failed');
    assert.equal(store.claim('third'), null);
  } finally {
    store.close();
  }
});

test('expired final attempt is terminal even if recovery has not run yet', () => {
  let time = 1000;
  const store = openStore(':memory:', { leaseMs: 900, now: () => time });
  try {
    const { id } = store.submit({ ...spec, maxAttempts: 1 });
    const job = store.claim('worker');
    time += 900;
    assert.equal(store.heartbeat(id, job.token), false);
    assert.equal(store.finish(id, job.token, { result: {} }), false);
    store.recover();
    assert.equal(store.inspect(id).state, 'failed');
  } finally {
    store.close();
  }
});

test('resource matching, priority, checkpoint fencing and cancellation', () => {
  let time = 1000;
  const store = openStore(':memory:', { leaseMs: 900, now: () => time });
  try {
    const normal = store.submit({ ...spec, priority: 1 });
    const large = store.submit({ ...spec, priority: 9, cpuUnits: 4 });
    const urgent = store.submit({ ...spec, priority: 5, epochs: 500 });
    const claimed = store.claim('small', 1);
    assert.equal(claimed.id, urgent.id);
    const point = { epoch: 250, weights: [1], intercept: 0 };
    assert.equal(store.checkpoint(urgent.id, claimed.token, point), true);
    assert.equal(store.checkpoint(urgent.id, claimed.token, point), false);
    assert.equal(store.claim('large', 4).id, large.id);
    time += 900;
    store.recover();
    const replacement = store.claim('replacement', 1);
    assert.equal(replacement.id, urgent.id);
    assert.deepEqual(replacement.checkpoint, point);
    assert.equal(store.checkpoint(urgent.id, claimed.token, { ...point, epoch: 251 }), false);
    assert.equal(store.cancel(urgent.id), true);
    assert.equal(store.heartbeat(urgent.id, replacement.token), false);
    assert.equal(store.claim('next', 1).id, normal.id);
    assert.deepEqual(store.events(urgent.id).map(event => event.state),
      ['queued','running','queued','running','cancelled']);
  } finally {
    store.close();
  }
});

test('training resumed from epoch 250 matches uninterrupted training', { timeout: 5000 }, async () => {
  function train(checkpoint) {
    return new Promise((resolve, reject) => {
      const thread = new Worker(new URL('./train.js', import.meta.url), {
        workerData: { spec: { ...spec, epochs: 300 }, checkpoint }
      });
      let point;
      thread.on('message', message => {
        if (message.checkpoint) point = message.checkpoint;
        if (message.result) resolve({ point, result: message.result });
      });
      thread.on('error', reject);
      thread.on('exit', () => reject(new Error('Training exited without a result')));
    });
  }
  const uninterrupted = await train();
  assert.equal(uninterrupted.point.epoch, 250);
  assert.deepEqual((await train(uninterrupted.point)).result, uninterrupted.result);
});

test('Python runner terminates an overdue native child', {
  skip: !process.env.FORGE_TEST_PYTHON, timeout: 5000
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'forgeml-python-'));
  const script = join(directory, 'sleep.py');
  try {
    await writeFile(script, 'import time\ntime.sleep(60)\n');
    const training = runPython({ runtime: 'python-custom', recipe: 'slow', timeoutSeconds: 1 },
      { executable: process.env.FORGE_TEST_PYTHON, recipes: { slow: script } });
    await assert.rejects(training.result, /Python job timed out/);
  } finally {
    await rm(script, { force: true });
    await rmdir(directory);
  }
});

test('Python runtime streams events, hides credentials, and rejects malformed output', {
  skip: !process.env.FORGE_TEST_PYTHON, timeout: 7000
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'forgeml-python-'));
  const script = join(directory, 'recipe.py');
  const config = { executable: process.env.FORGE_TEST_PYTHON, recipes: { recipe: script } };
  const spec = { runtime: 'python-custom', recipe: 'recipe', timeoutSeconds: 5 };
  const secret = process.env.FORGE_TOKEN;
  process.env.FORGE_TOKEN = 'must-not-reach-the-recipe';
  try {
    await writeFile(script, [
      'import os, sys, time',
      'assert "FORGE_TOKEN" not in os.environ',
      'print("started", file=sys.stderr, flush=True)',
      'time.sleep(60)'
    ].join('\n'));
    const job = runPython(spec, config, null, event => {
      if (event.type === 'log' && event.data.message === 'started') void job.terminate();
    });
    await assert.rejects(job.result, /cancelled/);
    await writeFile(script, 'print("not a result")');
    await assert.rejects(runPython(spec, config).result, /malformed JSON/);
  } finally {
    if (secret === undefined) delete process.env.FORGE_TOKEN;
    else process.env.FORGE_TOKEN = secret;
    await rm(script, { force: true });
    await rmdir(directory);
  }
});

for (const runtime of ['scikit-learn', 'pytorch', 'xgboost']) {
  test(runtime + ' binary classification', {
    skip: !process.env.FORGE_TEST_IMAGE && !(process.env.FORGE_TEST_PYTHON && process.env.FORGE_TEST_FRAMEWORKS === '1'),
    timeout: 30000
  }, async () => {
    const spec = { runtime, workload: 'logistic-regression', epochs: 60, samples: 600, seed: 71,
      timeoutSeconds: 25, cpuUnits: 1, memoryMiB: 2048 };
    const config = { executable: process.env.FORGE_TEST_PYTHON, image: process.env.FORGE_TEST_IMAGE, recipes: {} };
    let checkpoint;
    const result = await runPython(spec, config, null, event => {
      if (event.type === 'checkpoint') checkpoint = event.data;
    }).result;
    assert.ok(result.metrics.accuracy > 0.85);
    assert.ok(Number.isFinite(result.metrics.logLoss));
    if (runtime === 'pytorch') {
      assert.equal(checkpoint.epoch, 50);
      const resumed = await runPython(spec, config, checkpoint).result;
      assert.deepEqual(resumed, result);
    }
  });
}

test('CLI, HTTP API and workers recover an abandoned job across server restart', { timeout: 20000 }, async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'forgeml-'));
  const children = [];
  const usePipe = process.platform === 'win32' && process.env.FORGE_TEST_TCP !== '1';
  const socketPath = usePipe ? '\\\\.\\pipe\\forgeml-' + randomUUID() : '';
  const env = {
    ...process.env, FORGE_DB: join(directory, 'jobs.sqlite'), FORGE_LEASE_MS: '1500',
    FORGE_PORT: '0', FORGE_HOST: '127.0.0.1', FORGE_TOKEN: 'integration-token',
    FORGE_SOCKET: socketPath, FORGE_ARTIFACT_DIR: join(directory, 'artifacts')
  };
  function launch(script, overrides = {}) {
    const child = spawn(process.execPath, [script], { env: { ...env, ...overrides } });
    children.push(child);
    child.stdout.resume();
    child.stderr.resume();
    return child;
  }
  async function stop(child) {
    if (child.exitCode !== null || child.signalCode !== null) return;
    const exited = once(child, 'exit');
    child.kill();
    await exited;
  }
  t.after(async () => {
    await Promise.all(children.map(stop));
    const artifacts = env.FORGE_ARTIFACT_DIR;
    for (const name of ['staging', 'sha256']) {
      const subdirectory = join(artifacts, name);
      for (const file of await readdir(subdirectory)) await rm(join(subdirectory, file));
      await rmdir(subdirectory);
    }
    await rmdir(artifacts);
    for (const name of await readdir(directory)) await rm(join(directory, name));
    await rmdir(directory);
  });
  async function startServer() {
    const child = launch('server.js');
    const [line] = await Promise.race([
      once(child.stdout, 'data', { signal: AbortSignal.timeout(5000) }),
      once(child, 'exit', { signal: AbortSignal.timeout(5000) }).then(() => {
        throw new Error('Server exited during startup');
      })
    ]);
    if (socketPath) return { child };
    const port = String(line).match(/port (\d+)/)[1];
    return { child, url: `http://127.0.0.1:${port}` };
  }
  let server = await startServer();
  async function http(path, body, authenticated = true, method = body === undefined ? 'GET' : 'POST') {
    const headers = { 'Content-Type': 'application/json' };
    if (authenticated) headers.Authorization = 'Bearer integration-token';
    const options = {
      method, headers, body: JSON.stringify(body),
      signal: AbortSignal.timeout(3000)
    };
    if (socketPath) {
      const { status, payload } = await socketRequest(socketPath, path, options);
      return { status, json: async () => JSON.parse(payload), text: async () => payload };
    }
    return fetch(server.url + path, options);
  }
  function cli(...args) {
    return JSON.parse(execFileSync(process.execPath, ['cli.js', ...args], {
      env: { ...env, FORGE_URL: server.url ?? '' }, encoding: 'utf8', timeout: 5000
    }));
  }

  assert.equal((await http('/health')).status, 200);
  assert.match(await (await http('/')).text(), /<title>ForgeML Console<\/title>/);
  assert.equal((await http('/jobs', spec, false)).status, 401);
  assert.equal((await http('/jobs', { ...spec, epochs: -1 })).status, 400);
  assert.equal((await http('/jobs', { padding: 'x'.repeat(270000) })).status, 400);
  const datasetPayload = 'x,y\n1,2\n'.repeat(40000);
  const artifactDigest = createHash('sha256').update(datasetPayload).digest('hex');
  const artifactHeaders = { Authorization: 'Bearer integration-token', 'X-Content-SHA256': artifactDigest };
  const uploaded = socketPath
    ? await socketRequest(socketPath, '/artifacts', { method: 'POST', body: datasetPayload, headers: artifactHeaders })
    : await fetch(server.url + '/artifacts', { method: 'POST', body: datasetPayload, headers: artifactHeaders })
      .then(async response => ({ status: response.status, payload: await response.text() }));
  assert.equal(uploaded.status, 201);
  assert.equal(JSON.parse(uploaded.payload).digest, artifactDigest);
  assert.equal((await http('/artifacts/' + artifactDigest, undefined, false)).status, 401);
  assert.equal(await (await http('/artifacts/' + artifactDigest)).text(), datasetPayload);
  const manifest = await (await http('/dataset-versions', { name: 'example', artifact: artifactDigest,
    format: 'csv', schema: [{ name: 'x', type: 'number' }, { name: 'y', type: 'number' }] })).json();
  assert.equal(manifest.kind, 'dataset-version-v1');
  assert.equal(JSON.parse(await (await http('/artifacts/' + manifest.version)).text()).artifact, artifactDigest);
  const queued = cli('submit', JSON.stringify(spec));
  assert.equal(queued.state, 'queued');
  const claims = await Promise.all(['lost-worker', 'other-worker'].map(async (worker) =>
    (await http('/workers/claim', { worker })).json()));
  assert.equal(claims.filter(Boolean).length, 1);
  const abandoned = claims.find(Boolean);
  assert.equal(abandoned.id, queued.id);
  await stop(server.child);
  server = await startServer();
  launch('worker.js', { FORGE_URL: server.url, FORGE_WORKER: 'replacement-a' });
  launch('worker.js', { FORGE_URL: server.url, FORGE_WORKER: 'replacement-b' });

  const path = `/jobs/${queued.id}`;
  let finished;
  for (let poll = 0; poll < 60; poll++) {
    finished = await (await http(path)).json();
    if (finished.state === 'succeeded') break;
    await delay(100);
  }
  assert.equal(finished.state, 'succeeded');
  assert.equal(finished.attempt, 2);
  assert.ok(Math.abs(finished.result.model.slope - 3) < 0.05);
  assert.ok(Math.abs(finished.result.model.intercept - 2) < 0.05);
  assert.ok(finished.result.metrics.validationMse < 0.01);
  assert.equal(cli('status', queued.id).state, 'succeeded');
  assert.equal((await http(path + '/finish', { token: abandoned.token, result: finished.result })).status, 409);
  assert.deepEqual(cli('events', queued.id).map(event => event.state), ['queued','running','queued','running','succeeded']);

  const original = cli('deploy', 'portfolio', queued.id);
  const predicted = cli('predict', 'portfolio', JSON.stringify(Array.from({ length: 32 }, () => [5])));
  assert.ok(predicted.predictions.every(value => Math.abs(value - 17) < 0.1));
  const metrics = cli('monitor', 'portfolio');
  assert.equal(metrics.samples, 32);
  assert.equal(metrics.alert, true);
  assert.equal((await http('/deployments/portfolio/predict', { features: [[0, 1]] })).status, 400);

  const dataset = Array.from({ length: 120 }, (_, i) => {
    const x = (i - 60) / 60;
    const z = i % 2 ? 0.4 : -0.4;
    return { features: [x, z], target: Number(x + z > 0) };
  });
  const response = await http('/jobs', { workload: 'logistic-regression', experiment: 'classification', dataset });
  assert.equal(response.status, 201);
  const classification = await response.json();
  let trained;
  for (let poll = 0; poll < 60; poll++) {
    trained = await (await http('/jobs/' + classification.id)).json();
    if (trained.state === 'succeeded') break;
    await delay(100);
  }
  assert.equal(trained.state, 'succeeded');
  assert.ok(trained.result.metrics.accuracy >= 0.85);
  assert.equal(trained.spec.dataset, undefined);
  assert.equal(cli('list', 'classification')[0].id, classification.id);
  assert.equal(cli('models').length, 2);
  const promoted = cli('deploy', 'portfolio', classification.id);
  const scores = cli('predict', 'portfolio', '[[-1,-0.4],[1,0.4]]');
  assert.equal(scores.revision, promoted.revision);
  assert.ok(scores.predictions[0] < 0.5 && scores.predictions[1] > 0.5);
  assert.equal(cli('monitor', 'portfolio').samples, 2);
  const rollback = cli('deploy', 'portfolio', queued.id);
  assert.ok(rollback.revision > original.revision);
  assert.equal(cli('deploy', 'portfolio', queued.id).revision, rollback.revision);
  assert.equal(cli('revisions', 'portfolio').length, 3);
  assert.equal(cli('monitor', 'portfolio').samples, 0);

  if (process.env.FORGE_TEST_PYTHON || process.env.FORGE_TEST_IMAGE) {
    const image = process.env.FORGE_TEST_IMAGE;
    const frameworks = image || process.env.FORGE_TEST_FRAMEWORKS === '1'
      ? ['scikit-learn', 'pytorch', 'xgboost'] : [];
    const script = join(directory, 'recipe.py');
    await writeFile(script, [
      'import json, sys',
      'job = json.load(sys.stdin)',
      'print(json.dumps({"model":{"format":"custom-v1"},"metrics":{"value":job["parameters"]["value"]}}))'
    ].join('\n'));
    const runtimes = image ? frameworks : ['python-custom', ...frameworks];
    launch('worker.js', {
      FORGE_URL: server.url, FORGE_PYTHON_IMAGE: image ?? '',
      FORGE_PYTHON: process.env.FORGE_TEST_PYTHON ?? '',
      FORGE_PYTHON_RUNTIMES: runtimes.join(','),
      FORGE_PYTHON_RECIPES: image ? '{}' : JSON.stringify({ example: script })
    });
    for (const runtime of runtimes) {
      const started = cli('submit', JSON.stringify({
        runtime, recipe: 'example', parameters: { value: 42 }, epochs: 30, memoryMiB: 2048
      }));
      let complete;
      for (let poll = 0; poll < 80; poll++) {
        complete = await (await http('/jobs/' + started.id)).json();
        if (['failed', 'succeeded'].includes(complete.state)) break;
        await delay(100);
      }
      assert.equal(complete.state, 'succeeded', complete.error);
      assert.ok(Object.values(complete.result.metrics).every(Number.isFinite));
      if (runtime === 'python-custom') assert.equal(complete.result.metrics.value, 42);
      else assert.ok(complete.result.metrics.validationMse < 0.25);
    }
  }
});
