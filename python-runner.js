import { execFile, spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { isAbsolute } from 'node:path';
import { pythonRuntimes, recipeName, validPythonResult } from './python-spec.js';

const bundledRecipe = fileURLToPath(new URL('./python_recipe.py', import.meta.url));
const limit = 196608;
const nativeEnvironment = new Set(['PATH', 'SYSTEMROOT', 'WINDIR', 'TEMP', 'TMP', 'TMPDIR', 'LANG', 'LC_ALL']);

export function pythonConfig(env = process.env) {
  const available = (env.FORGE_PYTHON_RUNTIMES ?? '').split(',').filter(Boolean);
  if (available.some(name => !pythonRuntimes.includes(name))) throw new Error('Invalid FORGE_PYTHON_RUNTIMES');
  const recipes = JSON.parse(env.FORGE_PYTHON_RECIPES ?? '{}');
  if (!recipes || typeof recipes !== 'object' || Array.isArray(recipes) ||
      Object.entries(recipes).some(([name, path]) => !recipeName(name) || typeof path !== 'string' || !isAbsolute(path))) {
    throw new Error('FORGE_PYTHON_RECIPES must map recipe names to absolute script paths');
  }
  if (available.includes('python-custom') && Object.keys(recipes).length === 0) {
    throw new Error('python-custom requires registered recipes');
  }
  const image = env.FORGE_PYTHON_IMAGE;
  if (image && (!/^[a-z0-9][a-zA-Z0-9./_:@-]*$/.test(image) || Object.keys(recipes).length > 0)) {
    throw new Error('Container execution requires a valid image name and no host recipe mappings');
  }
  return { available, recipes, image, executable: env.FORGE_PYTHON || 'python' };
}

export function runPython(spec, config, checkpoint = null, emit = () => {}) {
  const script = spec.runtime === 'python-custom' && Object.hasOwn(config.recipes, spec.recipe)
    ? config.recipes[spec.recipe] : bundledRecipe;
  const name = config.image ? 'forgeml-' + randomUUID() : null;
  const args = name ? [
    'run', '--pull=never', '--rm', '--interactive', '--name', name,
    '--network=none', '--read-only', '--tmpfs', '/tmp:rw,noexec,nosuid,size=64m',
    '--cap-drop=ALL', '--security-opt=no-new-privileges', '--pids-limit=64',
    '--cpus', String(spec.cpuUnits), '--memory', spec.memoryMiB + 'm',
    '--memory-swap', spec.memoryMiB + 'm', '--user', '10001:10001', '--init', config.image
  ] : ['-u', script];
  const environment = Object.fromEntries(Object.entries(process.env).filter(([key]) =>
    nativeEnvironment.has(key.toUpperCase()) || (name && ['HOME', 'USERPROFILE', 'DOCKER_HOST',
      'DOCKER_CONTEXT', 'DOCKER_CONFIG', 'DOCKER_CERT_PATH', 'DOCKER_TLS_VERIFY'].includes(key.toUpperCase()))));
  environment.PYTHONIOENCODING = 'utf-8';
  const processGroup = !name && process.platform !== 'win32';
  const child = spawn(name ? 'docker' : config.executable, args, {
    stdio: ['pipe', 'pipe', 'pipe'],
    windowsHide: true,
    env: environment,
    detached: processGroup
  });
  let cleanup;
  let failure;
  function terminate(reason = 'Python job cancelled') {
    failure ??= reason;
    if (!child.pid) return;
    if (!name) {
      if (processGroup) {
        try { process.kill(-child.pid, 'SIGKILL'); } catch (error) {
          if (error.code !== 'ESRCH') child.kill('SIGKILL');
        }
        return;
      }
      cleanup ??= new Promise(resolve => {
        execFile('taskkill.exe', ['/PID', String(child.pid), '/T', '/F'],
          { env: environment, timeout: 1500, windowsHide: true }, () => {
            if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
            resolve();
          });
      });
      return cleanup;
    }
    cleanup ??= new Promise(resolve => {
      child.kill();
      execFile('docker', ['rm', '--force', name], { env: environment, timeout: 10000, windowsHide: true }, () => {
        resolve();
      });
    });
    return cleanup;
  }
  const result = new Promise((resolve, reject) => {
    const chunks = [];
    let length = 0;
    let line = '';
    let dropping = false;
    function emitLine(message) {
      const prefix = 'FORGEML_EVENT ';
      if (message.startsWith(prefix)) {
        try {
          const event = JSON.parse(message.slice(prefix.length));
          if (['checkpoint', 'metrics', 'execution'].includes(event.type) &&
              event.data && typeof event.data === 'object' && !Array.isArray(event.data)) {
            emit({ type: event.type, data: event.data });
            return;
          }
        } catch {}
      }
      if (message) emit({ type: 'log', data: { stream: 'stderr', message } });
    }
    const timeout = setTimeout(() => terminate('Python job timed out'), spec.timeoutSeconds * 1000);
    child.stdout.on('data', chunk => {
      length += chunk.length;
      if (length > limit) {
        terminate('Python result exceeds 192 KiB');
      } else chunks.push(chunk);
    });
    child.stderr.setEncoding('utf8').on('data', chunk => {
      const parts = chunk.split('\n');
      for (const [index, part] of parts.entries()) {
        if (!dropping) {
          line += part;
          if (line.length > 32768) {
            emitLine(line.slice(0, 32768));
            line = '';
            dropping = true;
          }
        }
        if (index < parts.length - 1) {
          emitLine(line.trimEnd());
          line = '';
          dropping = false;
        }
      }
    });
    child.stdin.on('error', () => {});
    child.on('error', error => { failure = error.message; });
    child.on('close', async (code, signal) => {
      clearTimeout(timeout);
      await cleanup;
      emitLine(line.trimEnd());
      if (failure || code !== 0) {
        reject(new Error(failure ?? ('Python exited with ' + (signal ?? code))));
        return;
      }
      try {
        let value;
        try { value = JSON.parse(Buffer.concat(chunks)); } catch {
          throw new Error('Python returned malformed JSON');
        }
        if (!validPythonResult(value)) throw new Error('Python must return finite metrics and a model object');
        resolve(value);
      } catch (error) {
        reject(error);
      }
    });
    child.stdin.end(JSON.stringify(checkpoint ? { ...spec, checkpoint } : spec));
  });
  return { result, terminate };
}
