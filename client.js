import { request as httpRequest } from 'node:http';

export function socketRequest(socketPath, path, options) {
  return new Promise((resolve, reject) => {
    const outgoing = httpRequest({ socketPath, path, ...options }, (incoming) => {
      const chunks = [];
      incoming.on('data', (chunk) => chunks.push(chunk));
      incoming.on('error', reject);
      incoming.on('end', () => resolve({
        status: incoming.statusCode,
        payload: Buffer.concat(chunks).toString()
      }));
    });
    outgoing.on('error', reject);
    outgoing.end(options.body);
  });
}

export async function request(path, body, method = body === undefined ? 'GET' : 'POST') {
  const base = process.env.FORGE_URL || 'http://127.0.0.1:8787';
  const headers = {};
  if (process.env.FORGE_TOKEN) headers.Authorization = `Bearer ${process.env.FORGE_TOKEN}`;
  if (body !== undefined) headers['Content-Type'] = 'application/json';
  const options = {
    method,
    headers,
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(5000)
  };
  let status;
  let payload;
  if (process.env.FORGE_SOCKET) {
    ({ status, payload } = await socketRequest(process.env.FORGE_SOCKET, path, options));
  } else {
    const response = await fetch(new URL(path, base), options);
    status = response.status;
    payload = await response.text();
  }
  const result = JSON.parse(payload);
  if (status < 200 || status >= 300) {
    const error = new Error(result.error);
    error.status = status;
    throw error;
  }
  return result;
}
