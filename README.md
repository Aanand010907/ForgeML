# ForgeML

ForgeML is a self-hosted platform for running small training experiments on
distributed CPU workers and serving the resulting models. It ships a
coordinator, independent workers, a CLI, a web console, and a container stack.
The native runtime has no npm dependencies.

## Run locally

Requires Node.js 24 or newer. Open three terminals in the project directory.

```sh
# Terminal 1
node server.js

# Terminal 2
node worker.js

# Terminal 3
node cli.js submit
node cli.js status JOB_ID
node cli.js deploy demo JOB_ID
node cli.js predict demo '[[0.5],[-0.25]]'
node cli.js monitor demo
```

Replace JOB_ID with the ID returned by submit. Wait for status to show
`succeeded` before deploying. On a normal TCP setup the console is at
[localhost:8787](http://localhost:8787).

If Windows loopback TCP is unavailable, run
`$env:FORGE_SOCKET = '\\.\pipe\forgeml'` in all three PowerShell terminals.
The API and CLI work over the named pipe. The console requires TCP.

### Train on your own data

Save a JSON job spec and run `node cli.js submit-file experiment.json`.
Supply 20–1,000 rows and a consistent feature width of 1–8. Scale feature values
to [-1, 1]. For logistic regression use numeric labels 0 or 1. For linear
regression use numeric targets between -1,000 and 1,000.

```json
{
  "workload": "logistic-regression",
  "experiment": "purchase-intent",
  "epochs": 400,
  "seed": 42,
  "priority": 3,
  "cpuUnits": 1
}
```

This config uses generated training data. For your own data, add a `dataset`
array with entries like `{"features":[0.6,-0.25],"target":1}`.
Use `list EXPERIMENT` to compare runs and `events JOB_ID` to inspect attempts.
`models` lists completed model versions. A job ID is the immutable model
version. Promote a different successful run to update an endpoint. To roll
back, use `revisions NAME` to find a previous job ID and deploy it again.
Clients should check the revision in prediction responses, especially if the
replacement model changes input width or output semantics.

### Run in containers

Set a long random `FORGE_TOKEN` in your terminal environment and run
`docker compose up --build --scale worker=3 -d`. Open the console locally
and enter the token. Export the same token in any terminal running the CLI.
SQLite persists in the `forge-data` volume. You can run the Compose stack on
one cloud VM or run workers separately against the coordinator's HTTPS
address. The Compose port is bound to the host loopback interface. Use an
authenticated TLS reverse proxy or an SSH tunnel for remote access.
Keep the database on local durable storage and use SQLite-aware backups.

### Python training workers

Install `requirements-python.txt` into a dedicated Python environment. Set
`FORGE_PYTHON` to that interpreter and `FORGE_PYTHON_RUNTIMES` to a
comma-separated list such as `scikit-learn,pytorch,xgboost` before starting
the worker. Submit a job by including a matching `runtime` in its JSON spec.
The default runtime is `builtin`.

For trusted custom code, set `FORGE_PYTHON_RECIPES` to a JSON object mapping
recipe names to absolute script paths and enable the `python-custom` runtime.
Submit `runtime: python-custom` with a registered `recipe` and optional
`parameters`. Scripts read one job object from stdin and write one JSON object
with a `model` object and finite numeric `metrics` to stdout. Keep stdout below
192 KiB. Native scripts run with the worker user's privileges.

To use container execution, run
`docker build -f Dockerfile.python -t forgeml-python:local .`
and set `FORGE_PYTHON_IMAGE=forgeml-python:local` in the worker environment.
Enable the same framework runtime names. Use a Docker engine configured for
Linux containers and run the worker with access to that engine. The executor
does not accept per-job image names or mount host recipe scripts. Python job
settings include `timeoutSeconds` (default 300), `cpuUnits` (default 1)
and `memoryMiB` (default 1024). Docker enforces the CPU and memory limits
in container mode. Python results are inline and checkpoints remain available
for the built-in JavaScript workload and the bundled PyTorch recipe. Python
recipes can write newline-delimited events to stderr using the prefix
`FORGEML_EVENT ` followed by JSON with `type` and `data` fields. Worker stdout
streams job-tagged logs and metrics. Native recipes run as trusted code.

### PostgreSQL and object storage

Install optional npm dependencies and set `FORGE_DATABASE_URL` to enable
PostgreSQL. Without it, ForgeML opens SQLite. Send an `Idempotency-Key` header
to deduplicate retries of the same job submission. Configure
`FORGE_SCHEDULER_STRATEGY` as `priority` (default), `fifo`, `best-fit` or
`aging`.

Enable artifact routes with `FORGE_ARTIFACT_DIR`. Send raw bytes to
`POST /artifacts` with optional `X-Content-SHA256`, and retrieve by SHA-256 at
`GET /artifacts/DIGEST`. The default upload limit is 256 MiB and can be changed
with `FORGE_UPLOAD_LIMIT`. Submit a dataset manifest to
`POST /dataset-versions` with `name`, an existing `artifact` digest,
`format` (csv or jsonl), and a `schema` array of name/type pairs. Its returned
version is also an artifact digest. The upload API and dataset manifests are
available independently of training, which still accepts inline data.

Set `FORGE_POSTGRES_PASSWORD`, `FORGE_S3_ACCESS_KEY`, `FORGE_S3_SECRET_KEY`
and `FORGE_TOKEN` then run
`docker compose -f compose.yaml -f compose.distributed.yaml up --build -d`
for the PostgreSQL and MinIO stack. Build the Python workload image separately
with `docker compose -f compose.yaml -f compose.distributed.yaml build python-image`.
Point a host Python worker that can access the Docker engine at the coordinator
and select `forgeml-python:local` as its execution image.
See [the development state](DEVELOPMENT_STATE.md) for verification status.

### Configuration

| Environment variable | Default | Purpose |
| --- | --- | --- |
| FORGE_HOST | 127.0.0.1 | Coordinator listen address |
| FORGE_PORT | 8787 | Coordinator TCP port |
| FORGE_DB | forgeml.sqlite | SQLite database path |
| FORGE_LEASE_MS | 15000 | Lease lifetime in milliseconds |
| FORGE_TOKEN | Unset on loopback | Shared API bearer token |
| FORGE_URL | http://127.0.0.1:8787 | Coordinator address for CLI and workers |
| FORGE_SOCKET | Unset | Local IPC path instead of TCP |
| FORGE_WORKER | Generated ID | Worker display identity |
| FORGE_CPU_UNITS | 1 | Worker scheduling capacity |

## Architecture

```mermaid
flowchart LR
  UI["Web console and CLI"] --> API["HTTP coordinator"]
  W["Worker processes"] --> API
  API --> DB[("SQLite")]
  W --> T["Training thread"]
  API --> I["Model inference"]
```

The coordinator owns all writes. The worker polls the coordinator and trains
one job at a time on a dedicated thread. Its main thread renews the lease and
saves checkpoints. Inference runs inside the coordinator and uses the active
deployment revision. Each revision holds its own serving statistics.

| Component | Responsibility |
| --- | --- |
| server.js | HTTP contracts, validation, authentication, dashboard |
| store.js | Durable scheduling, leases, checkpoints, state history, revisions |
| worker.js | Claim loop, heartbeat, checkpoint delivery, result reporting |
| train.js | Data split, gradient descent, validation metrics, training baseline |
| model.js | Model validation and shared scoring |
| client.js and cli.js | API transport and operator commands |

Eligible jobs are ordered by priority, availability, and creation order.
CPU units are declared matching constraints. They do not reserve CPU
cores. An atomic SQL update claims one eligible job and issues a fresh token.
Only the current unexpired token can renew, save a checkpoint, or finish.
Recoverable failures retry with exponential backoff or after lease expiration.
Cancellation invalidates the lease immediately. The worker stops on its next
failed heartbeat or checkpoint write.

Transitions are recorded by database triggers in the same statement that
changes job state. A crashed run can restart from the latest acknowledged
checkpoint. Execution is at-least-once, and stale attempts cannot commit
results. The model version becomes deployable after its job succeeds.
Deployments are append-only revisions, and rollback creates a new revision.

Monitoring reports request and row counts, last activity, and cumulative
per-feature mean shift relative to the training standard deviation. The alert
fires after at least 30 serving rows when any standardized shift exceeds one.
Zero-variance features have no standardized score. Input drift can occur
without loss of model quality, and this monitor does not estimate accuracy.

### HTTP interface

| Method and path | Purpose |
| --- | --- |
| GET / | Web console |
| GET /health | Liveness |
| POST /jobs | Submit a job spec |
| GET /jobs?experiment=NAME&before=CURSOR | List up to 50 job records |
| GET /jobs/ID | Read job state, checkpoint progress, and result |
| GET /jobs/ID/events | Read state transitions |
| POST /jobs/ID/cancel | Cancel a queued or running job |
| POST /workers/claim | Claim with worker identity and optional capacity |
| POST /jobs/ID/heartbeat | Renew an active token |
| POST /jobs/ID/checkpoint | Save training state using an active token |
| POST /jobs/ID/finish | Commit a result or report an error |
| GET /stats | Count jobs by state |
| GET /models | List the latest completed models |
| GET /deployments | List active deployments |
| PUT /deployments/NAME | Deploy a successful run with a jobId |
| GET /deployments/NAME/revisions | List deployment revision history |
| POST /deployments/NAME/predict | Score a batch of feature rows |
| GET /deployments/NAME/monitor | Read serving metrics and the drift alert |

## Verification

Run `npm test`. The suite verifies lease expiry, retry limits, CPU matching,
priority, cancellation, checkpoint recovery, and deterministic resume.
The end-to-end test uses the CLI and real worker processes to recover a job
after a coordinator restart, fit both workloads, promote and roll back an
endpoint, serve predictions, and raise a drift alert. Windows uses a named
pipe by default. Set `FORGE_TEST_TCP=1` to exercise the TCP path on Windows.

ForgeML targets a trusted team with one coordinator and multiple CPU workers.
It currently supports only the two built-in training algorithms and a shared
API token. GPU training, arbitrary user code, tenant isolation, and
high-availability coordination are outside this release's scope.
