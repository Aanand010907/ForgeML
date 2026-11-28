import { createHash, randomUUID } from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import { link, mkdir, rm, stat } from 'node:fs/promises';
import { resolve, join } from 'node:path';
import { Transform } from 'node:stream';
import { pipeline } from 'node:stream/promises';

export const isDigest = value => typeof value === 'string' && /^[a-f0-9]{64}$/.test(value);

export class ArtifactError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

function checkedDigest(digest) {
  if (!isDigest(digest)) throw new ArtifactError(400, 'Expected a lowercase SHA-256 digest');
  return digest;
}

/** ArtifactStore: put(readable, expectedDigest?) and open(digest) => a verified byte stream. */
export async function openArtifactStore({ directory, maxBytes, s3Url, bucket }) {
  const root = resolve(directory);
  const staging = join(root, 'staging');
  const objects = join(root, 'sha256');
  await mkdir(staging, { recursive: true });
  await mkdir(objects, { recursive: true });

  let s3;
  if (s3Url) {
    const url = new URL(s3Url);
    if (!bucket || !['http:', 'https:'].includes(url.protocol) || url.pathname !== '/' ||
        !process.env.FORGE_S3_ACCESS_KEY || !process.env.FORGE_S3_SECRET_KEY) {
      throw new Error('Configure the S3 endpoint, bucket and access credentials');
    }
    const { Client } = await import('minio');
    s3 = new Client({
      endPoint: url.hostname,
      ...(url.port ? { port: Number(url.port) } : {}),
      useSSL: url.protocol === 'https:',
      accessKey: process.env.FORGE_S3_ACCESS_KEY,
      secretKey: process.env.FORGE_S3_SECRET_KEY
    });
  }

  function meter(expected) {
    const hash = createHash('sha256');
    let bytes = 0;
    let digest;
    const stream = new Transform({
      transform(chunk, _, callback) {
        bytes += chunk.length;
        if (bytes > maxBytes) return callback(new ArtifactError(413, 'Artifact exceeds the configured size limit'));
        hash.update(chunk);
        callback(null, chunk);
      },
      flush(callback) {
        digest = hash.digest('hex');
        if (expected && digest !== expected) return callback(new ArtifactError(422, 'SHA-256 mismatch'));
        callback();
      }
    });
    return { stream, info: () => ({ digest, bytes }) };
  }

  return {
    async describe(digest) {
      checkedDigest(digest);
      try {
        const info = s3 ? await s3.statObject(bucket, 'sha256/' + digest) : await stat(join(objects, digest));
        return { digest, bytes: info.size };
      } catch (error) {
        if (['ENOENT', 'NoSuchKey', 'NotFound'].includes(error.code)) throw new ArtifactError(404, 'Artifact not found');
        throw error;
      }
    },
    async put(source, expected) {
      if (expected !== undefined) checkedDigest(expected);
      const tmp = join(staging, randomUUID());
      const measurement = meter(expected);
      try {
        await pipeline(source, measurement.stream, createWriteStream(tmp, { flags: 'wx', mode: 0o600 }));
        const { digest, bytes } = measurement.info();
        if (s3) {
          const input = createReadStream(tmp);
          try {
            await s3.putObject(bucket, 'sha256/' + digest, input, bytes, { 'Content-Type': 'application/octet-stream' });
          } finally {
            input.destroy();
          }
        } else {
          try { await link(tmp, join(objects, digest)); } catch (error) {
            if (error.code !== 'EEXIST') throw error;
          }
        }
        return { digest, bytes };
      } finally {
        await rm(tmp, { force: true });
      }
    },
    async open(digest) {
      checkedDigest(digest);
      const path = join(objects, digest);
      let source;
      try {
        if (s3) source = await s3.getObject(bucket, 'sha256/' + digest);
        else {
          await stat(path);
          source = createReadStream(path);
        }
      } catch (error) {
        if (['ENOENT', 'NoSuchKey', 'NotFound'].includes(error.code)) throw new ArtifactError(404, 'Artifact not found');
        throw error;
      }
      const measurement = meter(digest);
      source.on('error', error => measurement.stream.destroy(error));
      measurement.stream.on('close', () => source.destroy());
      return source.pipe(measurement.stream);
    }
  };
}
