import { Worker } from 'node:worker_threads';
import { runPython } from './python-runner.js';

/**
 * @typedef {{type: 'checkpoint'|'log'|'metrics'|'execution', data: object}} ExecutionEvent
 * @typedef {{result: Promise<object>, terminate: () => Promise<unknown>|void}} ExecutionHandle
 * @typedef {{start: (job: object, emit: (event: ExecutionEvent) => void) => ExecutionHandle}} ExecutionRuntime
 */

/** @type {ExecutionRuntime} */
export const javascriptRuntime = {
  start(job, emit) {
    const thread = new Worker(new URL('./train.js', import.meta.url), {
      workerData: { spec: job.spec, checkpoint: job.checkpoint },
      env: {}
    });
    const result = new Promise((resolve, reject) => {
      thread.on('message', message => {
        if (message.checkpoint) emit({ type: 'checkpoint', data: message.checkpoint });
        if (message.result) resolve(message.result);
      });
      thread.once('error', reject);
      thread.once('exit', () => reject(new Error('Training exited without a result')));
    });
    return { result, terminate: () => thread.terminate() };
  }
};

/** @returns {ExecutionRuntime} */
export function nativePythonRuntime(config) {
  return { start: (job, emit) => runPython(job.spec, { ...config, image: undefined }, job.checkpoint, emit) };
}

/** @returns {ExecutionRuntime} */
export function containerRuntime(config) {
  if (!config.image) throw new Error('Container execution requires an operator-configured image');
  return { start: (job, emit) => runPython(job.spec, config, job.checkpoint, emit) };
}
