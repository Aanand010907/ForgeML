import { createHash } from 'node:crypto';

export class IdempotencyConflict extends Error {}

export function submissionHash(spec) {
  const canonical = value => {
    if (Array.isArray(value)) return value.map(canonical);
    if (!value || typeof value !== 'object') return value;
    return Object.fromEntries(Object.keys(value).sort().map(key => [key, canonical(value[key])]));
  };
  return createHash('sha256').update(JSON.stringify(canonical(spec))).digest('hex');
}
