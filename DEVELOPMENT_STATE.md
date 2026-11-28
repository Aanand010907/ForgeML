# ForgeML development state

## Verification record

- GitHub authenticated as the project owner, but the ForgeML repository lookup
  returned 404 and the browser required GitHub sign-in to create it. Local
  Git could not resolve github.com. A local development baseline was prepared
  with the intended origin. Remote CI, pull requests and release publication
  are pending repository creation and the first verified push.
- Repository templates, contribution and security policies, roadmap, example
  environment, dashboard browser test, audit and tag release workflow are
  present. Local tests and source syntax checks ran. Hosted jobs and TypeScript
  checks remain pending. The current dashboard uses JavaScript.
- SQLite serving telemetry now accumulates vector sums inside a single
  atomic upsert. The shared SQLite storage contract checks that two
  connections retain both updates.

- Previous release, independent Linux audit reported by the user:
  `FORGE_TEST_PYTHON=$(which python) FORGE_TEST_FRAMEWORKS=1 npm test`,
  6 passed, 0 failed, 0 skipped. Node 22.16.0, Python 3.13.5, NumPy 2.3.5,
  scikit-learn 1.8.0, PyTorch 2.10.0 CPU and XGBoost 3.1.3. This verifies the
  prior archive's native framework execution and custom recipe flow.
- This workspace uses Node 26.13.0, Python 3.11.17 and Windows named pipes.
  The revised suite passed 10 tests and skipped 5 conditional cases.
  PostgreSQL, S3 and three framework classification tests were skipped.
  Local coverage includes live Python logs, timeout, cancellation, malformed
  output, credential filtering, SQLite storage contract, scheduler ordering,
  artifact corruption and partial transfers, and authenticated artifact upload
  and manifest creation beyond the JSON request limit.
- Docker and PostgreSQL executables are unavailable here. npm registry DNS
  resolution is blocked. The revised framework paths, real Docker limits and
  cleanup, PostgreSQL transactions, and MinIO operations remain unverified
  locally. CI definitions are provided. No CI run is claimed.

## Implementation status

| Task | Status |
| --- | --- |
| 1. Execution runtime | Common runtime contract, three adapters, bounded Python protocol, streamed worker telemetry, filtered child environment, POSIX group and Windows tree termination paths. Incremental checkpoints for the bundled PyTorch linear classifier/regressor use stateless SGD and deterministic data splits. Revised framework classification and PyTorch resume tests need execution with dependencies. Actual descendant cleanup, escaped process handling, and container enforcement still need independent verification. Logs and metrics are streamed to worker output, not persisted in the job history. |
| 2. PostgreSQL | Async coordinator boundary, SQLite adapter, PostgreSQL adapter, schema migration, pool, transactional submission, idempotency, SKIP LOCKED claims and recovery, fenced updates, events, rollout and telemetry. Shared contract verified with SQLite only. Concurrency and migration behavior still need real PostgreSQL verification. |
| 3. Artifact storage | Streaming local and S3 adapters, configurable size bound, SHA-256, atomic local publication, failed-upload cleanup, bearer-controlled object routes and immutable dataset manifests with declared schemas. Local adapter and API verified. MinIO, crash cleanup, record-level validation, job dataset references and automatic offload of checkpoints or model outputs are pending. Existing inline job payloads remain supported and required for training. |
| 4. Scheduler | FIFO, priority, best-fit and priority aging strategies wired to claims. SQLite ordering verified. Persistent worker identity, concurrent execution, resource reservations, fairness across users, GPU and memory accounting, backpressure and health monitoring remain pending. |
| 5. ML lifecycle | Prior regression and classification recipes plus current PyTorch telemetry and checkpoint support. General preprocessing, tunable model families, lineage, persistent live metrics and XGBoost serving remain pending. |
| 6. Tests and documentation | Local suite run, shared repository/artifact tests, HLD/LLD and decisions, distributed Compose overlay and CI gate present. External-service and container checks remain pending. |

## Resume point

1. Run the new PostgreSQL/MinIO integration job from .github/workflows/ci.yml
   on Docker-enabled Linux. Fix any SQL, migration, or backend compatibility
   failures before production use. Run python-container CI and add an observed
   resource-enforcement and descendant-cleanup test. Use the separate Linux
   audit as evidence for the previous archive only.
2. Integrate streamed artifacts with jobs. Add a datasetVersion digest to the
   job contract, resolve schema and data at the worker with streaming validation,
   and publish checkpoint/model references under a live lease. Add bounded
   staging cleanup and multipart lifecycle handling. Test with a dataset beyond
   the JSON API cap and a restart between upload and claim.
3. Add persistent worker records and transactional per-worker CPU/memory
   reservations, and verify parallel claims against one worker cannot overbook.
   Continue with GPU metadata, fairness, worker lifecycle and ML lifecycle
   improvements after resource accounting is verified.

See ARCHITECTURE.md for the execution, repository and artifact designs.
