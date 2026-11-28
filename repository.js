import { openStore } from './store.js';

const operations = [
  'close', 'inspect', 'list', 'events', 'cancel', 'submit', 'recover', 'claim',
  'heartbeat', 'finish', 'checkpoint', 'rawSpec', 'models', 'deployments',
  'revisions', 'deploy', 'deployment', 'infer', 'monitor', 'counts'
];

/** Open the coordinator's asynchronous repository. Each mutation is atomic. */
export async function openRepository({ path, databaseUrl, ...options }) {
  if (databaseUrl) {
    const { openPostgres } = await import('./postgres-store.js');
    return openPostgres(databaseUrl, options);
  }
  const sqlite = openStore(path, options);
  return Object.fromEntries(operations.map(name => [name, async (...args) => sqlite[name](...args)]));
}
