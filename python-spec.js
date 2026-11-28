export const pythonRuntimes = ['scikit-learn', 'pytorch', 'xgboost', 'python-custom'];
export const runtimeNames = ['builtin', ...pythonRuntimes];
export const recipeName = value => typeof value === 'string' && /^[a-z][a-z0-9_-]{0,63}$/.test(value);

export function validPythonResult(value) {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false;
  const { metrics, model } = value;
  return metrics && typeof metrics === 'object' && !Array.isArray(metrics) &&
    Object.keys(metrics).length > 0 && Object.keys(metrics).length <= 100 &&
    Object.values(metrics).every(Number.isFinite) &&
    model && typeof model === 'object' && !Array.isArray(model);
}
