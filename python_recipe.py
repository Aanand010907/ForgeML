"""CPU training recipes. Read one job from stdin and write one JSON result to stdout."""
import json
import os
import sys

for variable in ("OMP_NUM_THREADS", "MKL_NUM_THREADS", "OPENBLAS_NUM_THREADS"):
    os.environ.setdefault(variable, "1")


def emit(kind, data):
    print("FORGEML_EVENT " + json.dumps({"type": kind, "data": data}, allow_nan=False),
          file=sys.stderr, flush=True)


def train(spec):
    import numpy as np

    runtime = spec["runtime"]
    classification = spec["workload"] == "logistic-regression"
    seed = spec["seed"]
    rng = np.random.default_rng(seed)
    rows = spec.get("dataset")
    if rows:
        x = np.asarray([row["features"] for row in rows], dtype=np.float32)
        y = np.asarray([row["target"] for row in rows], dtype=np.float32)
    else:
        x = rng.uniform(-1, 1, (spec["samples"], 1)).astype(np.float32)
        noise = rng.uniform(-0.1, 0.1, len(x))
        y = ((x[:, 0] + noise > 0) if classification else
             (3 * x[:, 0] + 2 + noise)).astype(np.float32)
    order = rng.permutation(len(x))
    split = len(x) * 4 // 5
    features, labels = x[order[:split]], y[order[:split]]
    held_out, expected = x[order[split:]], y[order[split:]]
    if classification and len(np.unique(labels)) < 2:
        raise ValueError("Training split needs examples from both classes")
    epochs = spec["epochs"]

    if runtime == "scikit-learn":
        from sklearn.linear_model import LinearRegression, LogisticRegression

        estimator = LogisticRegression(max_iter=epochs, random_state=seed) if classification else LinearRegression()
        estimator.fit(features, labels)
        predictions = estimator.predict_proba(held_out)[:, 1] if classification else estimator.predict(held_out)
        artifact = {"format": "linear-coefficients-v1", "weights": np.asarray(estimator.coef_).flatten().tolist(),
                    "intercept": float(np.asarray(estimator.intercept_).flatten()[0])}
    elif runtime == "pytorch":
        import torch

        torch.set_num_threads(1)
        torch.manual_seed(seed)
        estimator = torch.nn.Linear(x.shape[1], 1)
        optimizer = torch.optim.SGD(estimator.parameters(), lr=0.2)
        loss = torch.nn.BCEWithLogitsLoss() if classification else torch.nn.MSELoss()
        inputs = torch.from_numpy(features)
        targets = torch.from_numpy(labels)
        checkpoint = spec.get("checkpoint")
        if checkpoint:
            with torch.no_grad():
                estimator.weight.copy_(torch.tensor([checkpoint["weights"]]))
                estimator.bias.copy_(torch.tensor([checkpoint["intercept"]]))
            emit("execution", {"phase": "resumed", "epoch": checkpoint["epoch"]})
        for epoch in range(checkpoint["epoch"] if checkpoint else 0, epochs):
            optimizer.zero_grad()
            objective = loss(estimator(inputs).flatten(), targets)
            objective.backward()
            optimizer.step()
            if (epoch + 1) % 25 == 0:
                emit("metrics", {"epoch": epoch + 1, "trainingLoss": float(objective.detach())})
                if epoch + 1 < epochs:
                    emit("checkpoint", {"epoch": epoch + 1,
                                        "weights": estimator.weight.detach().flatten().tolist(),
                                        "intercept": float(estimator.bias.detach().item())})
        with torch.no_grad():
            scores = estimator(torch.from_numpy(held_out)).flatten()
            predictions = (scores.sigmoid() if classification else scores).numpy()
        artifact = {"format": "linear-coefficients-v1", "weights": estimator.weight.detach().flatten().tolist(),
                    "intercept": float(estimator.bias.detach().item())}
    elif runtime == "xgboost":
        from xgboost import XGBClassifier, XGBRegressor

        options = dict(n_estimators=epochs, max_depth=3, n_jobs=1, random_state=seed)
        estimator = XGBClassifier(**options) if classification else XGBRegressor(**options)
        estimator.fit(features, labels)
        predictions = estimator.predict_proba(held_out)[:, 1] if classification else estimator.predict(held_out)
        artifact = {"format": "xgboost-json-v1",
                    "booster": json.loads(estimator.get_booster().save_raw(raw_format="json"))}
    else:
        raise ValueError("Unknown Python runtime")

    if classification:
        probabilities = np.clip(predictions.astype(np.float64), 1e-15, 1 - 1e-15)
        metrics = {"accuracy": float(np.mean((predictions >= 0.5) == expected)),
                   "logLoss": float(-np.mean(expected * np.log(probabilities)
                                            + (1 - expected) * np.log1p(-probabilities)))}
    else:
        metrics = {"validationMse": float(np.mean((predictions - expected) ** 2))}
    return {"metrics": {**metrics, "validationSamples": len(expected)}, "model": artifact}


if __name__ == "__main__":
    emit("execution", {"phase": "started"})
    print(json.dumps(train(json.load(sys.stdin)), allow_nan=False, separators=(",", ":")))
