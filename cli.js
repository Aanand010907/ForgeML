import { readFile } from 'node:fs/promises';
import { request } from './client.js';

const [command, argument, extra] = process.argv.slice(2);
const encode = encodeURIComponent;
const jobPath = () => '/jobs/' + encode(argument);
const deploymentPath = () => '/deployments/' + encode(argument);
const commands = {
  submit: () => request('/jobs', { workload: 'linear-regression', ...JSON.parse(argument ?? '{}') }),
  'submit-file': async () => request('/jobs', {
    workload: 'linear-regression', ...JSON.parse(await readFile(argument, 'utf8'))
  }),
  list: () => request('/jobs' + (argument ? '?experiment=' + encode(argument) : '')),
  status: () => request(jobPath()),
  events: () => request(jobPath() + '/events'),
  cancel: () => request(jobPath() + '/cancel', {}),
  models: () => request('/models'),
  deploy: () => request(deploymentPath(), { jobId: extra }, 'PUT'),
  deployments: () => request('/deployments'),
  revisions: () => request(deploymentPath() + '/revisions'),
  predict: () => request(deploymentPath() + '/predict', { features: JSON.parse(extra) }),
  monitor: () => request(deploymentPath() + '/monitor'),
  stats: () => request('/stats')
};
try {
  if (!Object.hasOwn(commands, command)) {
    throw new Error('Usage: node cli.js <submit|submit-file|list|status|events|cancel|models|deploy|deployments|revisions|predict|monitor|stats>');
  }
  console.log(JSON.stringify(await commands[command](), null, 2));
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
