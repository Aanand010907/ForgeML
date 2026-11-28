export const workloads = ['linear-regression', 'logistic-regression'];

export function predict(workload, model, features) {
  const { weights = [model.slope], intercept } = model;
  const score = weights.reduce((sum, weight, i) => sum + weight * features[i], intercept);
  if (workload === 'linear-regression') return score;
  const exp = Math.exp(-Math.abs(score));
  return score >= 0 ? 1 / (1 + exp) : exp / (1 + exp);
}

export function featureCount(spec) {
  return spec.dataset?.[0].features.length ?? 1;
}

export function validModel(job) {
  if (!workloads.includes(job?.spec?.workload)) return false;
  const model = job?.result?.model;
  if (!model || !Number.isFinite(model.intercept) || Math.abs(model.intercept) > 1000000) return false;
  const weights = model.weights ?? [model.slope];
  return Array.isArray(weights) && weights.length === featureCount(job.spec) &&
    weights.every(value => Number.isFinite(value) && Math.abs(value) <= 1000000);
}
