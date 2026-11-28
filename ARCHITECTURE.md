# ForgeML execution and persistence

## High-level design

The coordinator receives job specifications and is the authority for durable
job state. Workers poll for work and publish lease-fenced checkpoints and results.
An execution runtime owns the lifetime of each attempt. Coordinators can share
PostgreSQL. SQLite remains the local default with the same asynchronous API
contract. Artifact bytes flow through a separate storage API and never pass
through the JSON job parser.

## Low-level design

- **ExecutionRuntime** exposes start(job, emit) and returns a result promise and
  a termination handle. JavaScript runs in a worker thread. Native Python runs as
  the worker user and accepts bundled or operator-registered recipes. Container
  execution accepts an operator-selected image with no job-supplied mounts,
  command or image. The Python protocol uses stdin for the job, stdout for the
  bounded terminal result and stderr for logs and structured events. A checkpoint
  event is persisted only with a live lease. Other events stream to the worker log.
- **Repository** is asynchronous at the coordinator boundary. SQLite operations
  internally use synchronous atomic SQL. PostgreSQL uses a bounded connection
  pool. A transaction-scoped advisory lock serializes schema initialization.
  A unique submission key and canonical specification hash deduplicate retries.
  A claim selects an eligible row with FOR UPDATE SKIP LOCKED and atomically
  generates a lease. Lease comparisons use the database clock in PostgreSQL.
  A trigger writes state history with the job update. Deployment changes lock
  by endpoint name. Serving statistics use an atomic upsert in PostgreSQL.
- **ArtifactStore** stages and hashes streams with bounded memory and a configured
  byte limit. Local publication is an atomic hard link after validation. S3
  objects are published under digest keys. Downloads recheck SHA-256 as they
  stream. Consumers must treat a failed stream as invalid. Dataset manifests are
  immutable artifacts containing the object digest and declared field schema.

## Architecture decisions

1. Keep the native runner restricted to trusted code. POSIX termination targets
   the child's process group. Windows requests tree termination with taskkill
   and falls back to killing the leader if the system command fails. Escaped
   process groups and Windows descendant cleanup under restricted permissions
   still require dedicated verification.
2. Keep duplicate submission detection in the durable store. The shared name
   space for keys follows the single-project authorization model.
3. Stage uploads on disk before publication. This enables integrity verification
   and avoids temporary network-visible keys. Normal errors remove temporary
   files. A process crash can leave local staging files, and an interrupted
   multipart upload requires an object-store lifecycle rule or operator cleanup.
4. Keep dataset bytes separate from dataset metadata. The current API validates
   the manifest and streams bytes through size and hash validators. Record-level
   type validation and training from a version reference are pending.
