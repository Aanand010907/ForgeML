import { randomUUID } from 'node:crypto';
import { hostname } from 'node:os';
import { setTimeout as delay } from 'node:timers/promises';
import { request } from './client.js';
import { pythonConfig } from './python-runner.js';
import { javascriptRuntime, nativePythonRuntime, containerRuntime } from './execution-runtime.js';

const worker = process.env.FORGE_WORKER || `${hostname()}-${randomUUID()}`;
const capacity = Number(process.env.FORGE_CPU_UNITS ?? 1);
const python = pythonConfig();
const pythonRuntime = python.image ? containerRuntime(python) : nativePythonRuntime(python);
if (!Number.isInteger(capacity) || capacity < 1 || capacity > 32) {
  throw new Error('FORGE_CPU_UNITS must be an integer from 1 to 32');
}
let stopping = false;
let running;
function stop() {
  stopping = true;
  if (running) void running.terminate();
}
process.once('SIGINT', stop);
process.once('SIGTERM', stop);

async function run(job) {
  const { id, token, leaseMs, spec } = job;
  const path = `/jobs/${id}`;
  const external = spec.runtime && spec.runtime !== 'builtin';
  let renewal;
  let compromised = false;
  let pendingCheckpoint;
  let checkpointWrite;
  async function flushCheckpoint() {
    try {
      while (pendingCheckpoint && !compromised && !stopping) {
        const checkpoint = pendingCheckpoint;
        pendingCheckpoint = undefined;
        await request(path + '/checkpoint', { token, checkpoint });
      }
    } catch (error) {
      console.error(`Could not save checkpoint for ${id}: ${error.message}`);
      if (error.status === 409) {
        compromised = true;
        await training.terminate();
      }
    }
  }
  const training = (external ? pythonRuntime : javascriptRuntime).start(job, event => {
    if (event.type === 'checkpoint') {
      pendingCheckpoint = event.data;
      checkpointWrite ??= flushCheckpoint().finally(() => { checkpointWrite = undefined; });
    } else {
      console.log(JSON.stringify({ jobId: id, attempt: job.attempt, ...event }));
    }
  });
  running = training;
  const timer = setInterval(() => {
    if (renewal) return;
    renewal = request(path + '/heartbeat', { token }).catch((error) => {
      compromised = true;
      console.error(`Could not renew ${id}: ${error.message}`);
      return training.terminate();
    }).finally(() => { renewal = undefined; });
  }, Math.floor(leaseMs / 3));

  let completion;
  try {
    const result = await training.result;
    completion = { token, result };
  } catch (error) {
    completion = { token, error: error.message || 'Training failed' };
  } finally {
    await checkpointWrite;
    clearInterval(timer);
    await renewal;
    running = undefined;
  }
  if (!stopping && !compromised) await request(path + '/finish', completion);
}

console.log(`ForgeML worker ${worker}`);
while (!stopping) {
  try {
    const job = await request('/workers/claim', {
      worker, capacity, runtimes: ['builtin', ...python.available], recipes: Object.keys(python.recipes)
    });
    if (job && !stopping) await run(job);
    else await delay(200);
  } catch (error) {
    console.error(error.message);
    if (error.status === 401) {
      process.exitCode = 1;
      break;
    }
    if (!stopping) await delay(1000);
  }
}
