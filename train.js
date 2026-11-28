import { parentPort, workerData } from 'node:worker_threads';
import { featureCount, predict } from './model.js';

const { spec, checkpoint } = workerData;
const { workload, seed, samples, epochs } = spec;
const classification = workload === 'logistic-regression';
let randomState = seed;
function random() {
  randomState = (Math.imul(1664525, randomState) + 1013904223) >>> 0;
  return randomState / 4294967296;
}

const data = spec.dataset?.slice() ?? Array.from({ length: samples }, () => {
  const x = 2 * random() - 1;
  const noise = 0.2 * (random() - 0.5);
  return { features: [x], target: classification ? Number(x + noise > 0) : 3 * x + 2 + noise };
});
if (spec.dataset) {
  for (let i = data.length - 1; i > 0; i--) {
    const j = Math.floor(random() * (i + 1));
    [data[i], data[j]] = [data[j], data[i]];
  }
}

const split = Math.floor(data.length * 0.8);
const training = data.slice(0, split);
const validation = data.slice(split);
const width = featureCount(spec);
const model = checkpoint
  ? { weights: checkpoint.weights, intercept: checkpoint.intercept }
  : { weights: Array(width).fill(0), intercept: 0 };

for (let epoch = checkpoint?.epoch ?? 0; epoch < epochs; epoch++) {
  const gradient = Array(width).fill(0);
  let bias = 0;
  for (const { features, target } of training) {
    const error = predict(workload, model, features) - target;
    bias += error;
    for (let i = 0; i < width; i++) gradient[i] += error * features[i];
  }
  const step = (classification ? 0.5 : 0.2) / training.length;
  model.intercept -= step * bias;
  for (let i = 0; i < width; i++) model.weights[i] -= step * gradient[i];
  if ((epoch + 1) % 250 === 0 && epoch + 1 < epochs) {
    parentPort.postMessage({ checkpoint: { epoch: epoch + 1, ...model } });
  }
}

let squaredError = 0;
let correct = 0;
let logLoss = 0;
for (const { features, target } of validation) {
  const prediction = predict(workload, model, features);
  squaredError += (prediction - target) ** 2;
  if (classification) {
    correct += Number(Number(prediction >= 0.5) === target);
    logLoss -= Math.log(Math.max(1e-15, target ? prediction : 1 - prediction));
  }
}

const featureMeans = Array(width).fill(0);
const featureStds = Array(width).fill(0);
for (const { features } of training) {
  for (let i = 0; i < width; i++) featureMeans[i] += features[i] / training.length;
}
for (const { features } of training) {
  for (let i = 0; i < width; i++) featureStds[i] += (features[i] - featureMeans[i]) ** 2 / training.length;
}
if (width === 1) model.slope = model.weights[0];
const metrics = classification
  ? { accuracy: correct / validation.length, logLoss: logLoss / validation.length }
  : { validationMse: squaredError / validation.length };
parentPort.postMessage({ result: {
  model,
  metrics: { ...metrics, validationSamples: validation.length },
  baseline: { means: featureMeans, stds: featureStds.map(Math.sqrt) }
} });
