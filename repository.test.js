import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm, rmdir } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { test } from 'node:test';
import { openRepository } from './repository.js';
import { IdempotencyConflict } from './submission.js';

test('FIFO, priority, aging and best-fit select different eligible candidates', async () => {
  for (const [strategy, expected] of Object.entries({
    fifo: 'old', priority: 'urgent', aging: 'old', 'best-fit': 'large'
  })) {
    let time = 0;
    const store = await openRepository({ path: ':memory:', leaseMs: 1000, now: () => time, strategy });
    try {
      await store.submit({ experiment: 'old', priority: 0, cpuUnits: 1, maxAttempts: 1 });
      time += 10 * 60000;
      await store.submit({ experiment: 'urgent', priority: 9, cpuUnits: 1, maxAttempts: 1 });
      await store.submit({ experiment: 'large', priority: 1, cpuUnits: 4, maxAttempts: 1 });
      await store.submit({ experiment: 'ineligible', priority: 9, cpuUnits: 5, maxAttempts: 1 });
      assert.equal((await store.claim('worker', 4)).spec.experiment, expected);
    } finally {
      await store.close();
    }
  }
});

for (const dialect of ['sqlite', 'postgres']) {
  const databaseUrl = dialect === 'postgres' ? process.env.FORGE_TEST_DATABASE_URL : undefined;
  test(dialect + ' repository contract', { skip: dialect === 'postgres' && !databaseUrl }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'forgeml-repo-'));
    const path = join(directory, 'jobs.db');
    let time = Date.now();
    const options = { path, databaseUrl, leaseMs: 1000, now: () => time };
    const first = await openRepository(options);
    let second;
    try {
      second = await openRepository(options);
      const key = randomUUID();
      const experiment = randomUUID();
      const spec = { workload: 'linear-regression', experiment, maxAttempts: 3, runtime: 'pytorch' };
      const [a, b] = await Promise.all([first.submit(spec, key), second.submit({ maxAttempts: 3, ...spec }, key)]);
      assert.equal(a.id, b.id);
      await assert.rejects(first.submit({ ...spec, maxAttempts: 2 }, key), IdempotencyConflict);
      assert.equal((await first.list(experiment, Number.MAX_SAFE_INTEGER)).length, 1);
      const claims = await Promise.all([first.claim('first', 1, ['pytorch']),
        second.claim('second', 1, ['pytorch'])]);
      assert.equal(claims.filter(Boolean).length, 1);
      const initial = claims.find(Boolean);
      assert.equal(initial.id, a.id);
      const point = { epoch: 25, weights: [1], intercept: 0 };
      assert.equal(await first.checkpoint(a.id, initial.token, point), true);
      assert.equal(await second.heartbeat(a.id, initial.token), true);
      time += 1001;
      await second.recover();
      await second.close();
      second = undefined;
      second = await openRepository(options);
      const replacement = await second.claim('restart', 1, ['pytorch']);
      assert.equal(replacement.attempt, 2);
      assert.deepEqual(replacement.checkpoint, point);
      assert.equal(await first.finish(a.id, initial.token, { result: {} }), false);
      assert.equal(await second.cancel(a.id), true);
      assert.equal(await first.heartbeat(a.id, replacement.token), false);
      assert.deepEqual((await first.events(a.id)).map(item => item.state),
        ['queued', 'running', 'queued', 'running', 'cancelled']);
      const serving = await first.submit({ workload: 'linear-regression', maxAttempts: 1, experiment });
      const servingClaim = await second.claim('serving');
      assert.equal(servingClaim.id, serving.id);
      await first.finish(serving.id, servingClaim.token, {
        result: { model: { weights: [3], intercept: 2 }, baseline: { means: [0], stds: [1] } }
      });
      const active = await first.deploy(experiment, serving.id);
      assert.deepEqual(await Promise.all([first.infer(active, [[1]]), second.infer(active, [[2]])]), [[5], [8]]);
      const monitor = await second.monitor(active);
      assert.equal(monitor.samples, 2);
      assert.deepEqual(monitor.servingMeans, [1.5]);
    } finally {
      await second?.close();
      await first.close();
      for (const suffix of ['', '-wal', '-shm']) await rm(path + suffix, { force: true });
      await rmdir(directory);
    }
  });
}
