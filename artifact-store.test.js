import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { mkdtemp, readdir, rm, rmdir, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import { test } from 'node:test';
import { openArtifactStore } from './artifact-store.js';

for (const backend of ['local', 's3']) {
  const s3Url = backend === 's3' ? process.env.FORGE_TEST_S3_URL : undefined;
  test(backend + ' artifact streaming and integrity contract', { skip: backend === 's3' && !s3Url }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'forge-artifacts-'));
    try {
      const store = await openArtifactStore({ directory, maxBytes: 10000, s3Url, bucket: process.env.FORGE_S3_BUCKET });
      const payload = Buffer.alloc(8192, 0x61);
      const digest = createHash('sha256').update(payload).digest('hex');
      const source = () => Readable.from([payload.subarray(0, 3000), payload.subarray(3000)]);
      const uploads = await Promise.all([store.put(source(), digest), store.put(source(), digest)]);
      assert.deepEqual(uploads, Array(2).fill({ digest, bytes: payload.length }));
      const chunks = [];
      for await (const chunk of await store.open(digest)) chunks.push(chunk);
      assert.deepEqual(Buffer.concat(chunks), payload);
      await assert.rejects(store.put(source(), '0'.repeat(64)), { status: 422 });
      await assert.rejects(store.put(Readable.from([Buffer.alloc(11000)])), { status: 413 });
      await assert.rejects(store.open('0'.repeat(64)), { status: 404 });
      await assert.rejects(store.put(Readable.from((async function* () {
        yield Buffer.from('part');
        throw new Error('Upload interrupted');
      })())), /Upload interrupted/);
      assert.deepEqual(await readdir(join(directory, 'staging')), []);
      if (!s3Url) {
        await writeFile(join(directory, 'sha256', digest), 'corrupt');
        await assert.rejects(async () => {
          for await (const chunk of await store.open(digest)) void chunk;
        }, { status: 422 });
      }
    } finally {
      for (const name of ['staging', 'sha256']) {
        const child = join(directory, name);
        for (const file of await readdir(child)) await rm(join(child, file));
        await rmdir(child);
      }
      await rmdir(directory);
    }
  });
}
