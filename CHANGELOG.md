# Changelog

All notable changes are listed here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/). Before 1.0, minor versions may change the API.

## [Unreleased]

## [0.0.4-beta.8] - 2026-12-14

### Fixed

- Settings answers that carry an `ETag` say `Cache-Control: no-transform`. A proxy that compresses answers, such as Cloudflare, weakened their tags, so every conditional write through it was refused with 412 and the remote client's `UpdatePool` and `UpdateQueue` started again without end. `If-Match` is still compared strongly.

## [0.0.4-beta.7] - 2026-12-14

### Added

- `remote.Client.Events` reads a namespace's final-state events after a sequence number, as the library's `Client.Events` does, so a remote consumer can follow job endings without receiving callbacks.

## [0.0.4-beta.6] - 2026-12-12

### Added

- `remote.Client.EnqueueFlow` enqueues a flow on a Runnel server, with the same steps and answer as the library's `EnqueueFlow`. `Flow.Steps` lists a flow's steps.

### Security

- Built with Go 1.27.5, which fixes six standard library bugs found by govulncheck, among them excessive allocations in JSON and in media type parsing in `net/http`.
- `golang.org/x/net` 0.64.0 fixes GO-2026-7051 in host name handling, reached by callback deliveries.

## [0.0.4-beta.5] - 2026-11-30

### Fixed

- A Go worker that cannot report a job's outcome keeps trying until the job's lease would end, a heartbeat says the job was lost, or the server refuses the outcome. Before, it gave up after six tries, about 13 seconds, so a server restart that took longer made a finished job run again. An outcome the server refuses as invalid, missing or final is no longer retried.

## [0.0.4-beta.4] - 2026-11-30

### Added

- `/v1/system` reports `memory.container_used_bytes`: the container's memory use without reclaimable file cache, as `docker stats` shows it, on cgroup v1 and v2.

### Fixed

- Hybrid store: dropping old events no longer makes memory grow with the square of the number of drops. Each drop deleted every older event again, and the disk store kept all those overlapping deletes in memory.

## [0.0.4-beta.3] - 2026-11-21

### Added

- `callbacks.max_payload` sets the largest callback delivery body (the job size limit plus 64 KiB by default). A delivery that would be larger is sent without the job's result. The maintainer also takes its job limits from `limits`, like the server.

### Security

- No key can claim from the reserved `runnel.callbacks` queue or change its settings, over HTTP or gRPC. Before, a key with only the `worker` role could take delivery jobs and have the server sign and send a payload of its choosing.
- A gRPC `Work` stream without valid credentials ends at once. Before, it held its connection open forever.
- Deleting a key or namespace removes it from the server's cache at once, even when the reload that follows fails.
- Callbacks also refuse the documentation, benchmarking, 6to4, Teredo, NAT64 and other reserved address ranges.
- The remote Go client never follows a redirect, so its credentials never go to another host.
- A finish over the API refuses a result larger than `limits.max_payload`.

### Fixed

- Hybrid store: a job cancelled or finished while its waiting copy was being moved to disk could come back as waiting and run. Moving jobs to disk and retiring finished ones now take turns.
- Hybrid store: a finished job kept on disk and then retried could come back from a crash or a backup as both waiting and finished. A spilled waiting job cancelled just before a crash no longer leaves a stale entry.
- Hybrid store: a crash while the log started a new segment could keep the store from opening again. A disk read error while opening is reported instead of being taken for a cut record, which dropped acknowledged changes.
- Hybrid store: a claim could miss due delayed jobs, or jobs it named by ID, when a spill moved them to disk while the claim ran. It returned fewer jobs than were ready.
- Hybrid store: a checkpoint during a spill could stop the store with `ErrBroken`. A failed write to the disk store after the log stops the store instead of going on with the two out of step.
- Hybrid store: due polling jobs can be claimed by id, as on the other stores. Repeated ids in one claim no longer corrupt counts on disk, a queue at its limit no longer holds up the other queues of a claim, and a flow step whose unique key is held by a job on disk waits on that job.
- SQL stores: a job enqueued while the holder of its unique key finished could be stored without its key, so duplicates got in. Pruning could delete a job that was retried at the same moment.
- Redis: pruning is no longer held up by thousands of older jobs in another state, and no longer reads every unique key on each run. Jobs and unique keys written by older versions are reached too, a little on each run.
- Redis: a paused pool with `paused_until` can be swapped and reads back as written. A claim limited to ids also takes due polling and delayed jobs. A list that stops early returns a cursor for the rest. A write checks the state it expects.
- A blocked job cancelled directly or expired by its deadline can be retried once its dependencies complete. A blocked job with a later start time counts its start timeout from that time once released.
- `EnqueueTx` reads queue settings through the transaction every time. Before, it could use cached settings, cache settings that were rolled back, or deadlock SQLite.
- A delivery job that cannot be made, such as one too large, no longer holds up every callback after it.
- A schedule far behind fires once at its latest due time, instead of at an off-schedule time or in a burst. Its own meta can no longer replace `schedule` or `fire_at`, a schedule needs room for both, and negative `max_attempts` is refused.
- A heartbeat that names no lease gets the default lease, not the shortest one. `run_at` and `deadline` must fall within `server.max_delay`, and a flow within `server.max_batch`.
- The remote client tells `ErrFinal` from `ErrNotFinal` again. An empty `If-Match` no longer skips the check. `Prefer: wait` under a second is not echoed as `wait=0`.
- Waits wake up and reconnect when the store's feed of finished jobs ends, instead of falling back to polling for good.
- Rates, backoff factors and jitter that are not finite numbers, and negative delays and TTLs, are refused.
- `runnel serve` waits for the maintainer and its callback workers before closing the store. A job run again on the same worker cancels its older run.
- Config: an admin token over 512 characters, lease bounds that contradict each other and empty `client_names` are refused. Certificate DNS names match without regard to case. `runnel bench` hides passwords that contain `@`. `runnel admin` trims spaces around roles.

## [0.0.4-beta.2] - 2026-11-19

### Security

- A schedule can no longer target the reserved `runnel.callbacks` queue or `runnel.callback` kind. Before, a namespace admin could make one whose payload named another namespace, and Runnel signed it with that namespace's callback secret. Deliveries are now signed with the secret of the namespace they run in, and one whose job names another namespace fails without being sent.

### Fixed

- Callbacks are no longer lost when their delivery job cannot be queued, such as on a full `runnel.callbacks` queue: the maintainer stops at that event and tries again on the next round.
- Jobs whose callback has not been queued yet are no longer pruned, so a queue with a short retention or a callback backlog keeps its deliveries.
- A maintainer given only some retention fields uses the default for the others, as documented. Before, the fields left at zero were never pruned.
- `Worker.Do` no longer holds up the worker's shutdown while it waits for a job that is not final.
- A worker that ran a job again on the same worker before the first run had ended no longer stops heartbeats for the second run.
- A job cancelled because a dependency failed can be retried once its dependencies complete. Before, `Retry` was always `ErrDependency`.
- A blocked job whose dependencies fail at the same time is cancelled once, with one event, on SQL stores.
- A `Retry-After` too large for a duration no longer wraps around to a short or negative delay.
- Server API keys: a reload that started before a key was deleted can no longer bring it back, and a key made while its namespace is deleted is removed. A client that hangs up during a key reload no longer logs an error.

## [0.0.4-beta.1] - 2026-11-15

### Added

- A gRPC, gRPC-Web and Connect API on the HTTP port, from the schema in `proto/runnel/v1`: jobs, workers, settings and admin, with the same credentials, roles and rules as the HTTP API, and a two-way `Work` stream that pushes jobs to workers as they give credit. Errors map to standard codes and name the Runnel error in `Runnel-Error`. Generated Go code is in `gen/runnel/v1`. Plain HTTP/2 (h2c) is accepted, so gRPC works without TLS on a private network. See [the gRPC and Connect API](docs/grpc-api.md).
- `sdk-contract/`: callback signature test vectors, checked against `VerifySignature`, and the scenarios every SDK runs against a real server.
- Docs for users: getting started, concepts with a job state diagram, nine guides (callbacks, rate-limited providers, async work, pipelines, fair sharing, safe re-enqueue, scheduled chores, graceful deploys, backpressure), every setting, the HTTP API and the SDKs. Tests check that every setting and endpoint is documented and that local links resolve.

## [0.0.3-beta.5] - 2026-11-15

### Added

- The remote Go client manages schedules like queues and pools: `SetSchedule`, `Schedules`, `DeleteSchedule` and `UpdateSchedule`. `runnel.Client` gains `UpdateSchedule` too, which changes only the fields you touch.
- A schedule's `overlap` setting: `queue` (the default) enqueues every firing as before; `skip` drops a firing while the schedule's previous job has not finished, so a slow chore never piles up runs.

### Changed

- A schedule firing refused because its queue or group is full is logged at debug, not as an error. Before, a refusal returned per job was not logged at all, and one returned for the call was logged as an error.

### Fixed

- The Docker image can write to a volume at `/data`, its working directory, so `runnel serve --store hybrid:/data` and the default `sqlite:runnel.db` work. Before, the image ran as a non-root user that could not write to a new volume or to `/`, and the server stopped with `permission denied`.

## [0.0.3-beta.4] - 2026-11-15

### Added

- User stories (`U` rules in SPEC.md) that walk whole uses of Runnel on every backend and over HTTP, boundary tests for each rule, and failure drills (`make drill`): a kill under load, a network cut, a low disk, a full disk, kills during writes and a restore from backup.
- A hybrid store refuses new jobs with `ErrNoSpace` (507 over HTTP) while its disk has less than `hybrid.min_free_bytes` free, 64 MiB by default. Workers, reads and finishes go on, and enqueues are taken again once space is freed, with no restart. Before, the disk filled until a write failed and the whole store stopped until restarted.

### Changed

- Deleting a queue, pool, schedule or namespace that does not exist is `ErrNotFound`, and 404 over HTTP, like deleting an unknown key. Before, it answered 204.

### Fixed

- A remote worker measures its jobs' deadlines on the server's clock, which claim and heartbeat answers now carry as `now`. Before, it used its own clock, so a worker whose clock was off stopped handlers early or late.
- A worker stopped while a job runs now writes the job back before `Run` returns. Before, the write used the cancelled shutdown context and failed, so the job stayed `running` until its lease ended and then lost an attempt.
- A running job's deadline is measured on the store's clock, like leases. Before, the worker used its own clock, so with the store's clock behind, the handler stopped early and the job ended `dead` instead of `expired`; with it ahead, the handler ran past the deadline. A job stopped by its deadline now always ends `expired`.
- A heartbeat answered after a job finished and was claimed again by the same worker, as polls are, no longer cancels the new run. Before, the new run's result was dropped and the job stayed `running` until its lease ended.
- A job retried after a failed attempt counts its start timeout again from when it is due, as T01 says. Before, the retry cleared the start deadline, so a retried job held back by a full pool could wait forever.
- On Redis, Valkey and Dragonfly, jobs of the same priority are claimed by start time to the millisecond, as on the other stores. Before, start times counted only to the second, so jobs due in the same second ran in id order. `Migrate` re-scores the waiting jobs of a store made by an older version once; upgrade every server before relying on the new order.

## [0.0.3-beta.3] - 2026-11-14

### Added

- A queue's `callback_url` is the callback of every job in it that sets none, so producers no longer add it to each job. Over the API it must use https unless the server allows http, like a job's.
- `Worker.SetConcurrency` changes a running worker's number of slots, and `Worker.Concurrency` reads it. Growing claims more jobs at once; shrinking lets running jobs finish first. The app decides when, for example from its own admin page.

### Changed

- The README says what Runnel is and who decides what, and has no question headings.

## [0.0.3-beta.2] - 2026-11-14

### Added

- `PATCH` on queues, pools and schedules takes an RFC 7396 merge patch: it changes only the fields named, `null` clears one, and a missing setting is created.
- Reading or setting one queue, pool or schedule answers with an `ETag`. `PUT` and `PATCH` honour `If-Match` and `If-None-Match: *`, and answer 412 when the setting changed.
- `UpdateQueue` and `UpdatePool` on `runnel.Client` and `remote.Client` change a setting from a fresh read and try again when another writer got there first. `runnel.ErrStale` is the 412.
- `Store.SwapConfig` writes a setting only if it still holds the value read. Every store has it.

### Fixed

- Two writers of one pool no longer undo each other: an app that sets slots keeps a pause set from elsewhere, when both use `UpdatePool` or `PATCH`.
- Hybrid store: a job that got a dependant while it was being moved to disk lost the link, so the dependant stayed blocked after the job ended. It now stays in memory instead.

## [0.0.3-beta.1] - 2026-11-14

### Added

- `GET /v1/system` (admin token) reports the version, start time, Go memory and the store's storage: bytes on disk for the hybrid store, the database size for Postgres, MySQL and SQLite, and used memory for Redis.
- Basic auth next to bearer tokens: user `admin` (`server.admin_user`) with the admin token as password, or a key's id and secret.
- `server.auth: none` turns auth off for private networks, with a warning at start.
- Built-in TLS: `server.tls.cert` and `key`, and client certificates with `client_ca`, `require_client_cert` and `client_names`.
- `remote.Open` and `remote.ParseURL` connect with one URL, such as `https://admin:PASSWORD@host:8700?ca=ca.pem`, with optional `ca`, `cert` and `key`.

### Changed

- `runnel backup --server` reads `RUNNEL_URL` instead of `RUNNEL_SERVER`, and takes credentials and TLS files from the URL.

## [0.0.2-alpha] - 2026-11-14

### Added

- Settings for what was fixed before. Server: `max_batch`, `max_delay`, `max_claim_queues`, `max_claim`, `default_lease`, `min_lease`, `max_lease`, `max_extend`, `key_cache_ttl`, `health_timeout`. Callbacks: `max_attempts`, `backoff_base`, `backoff_max`, `max_retry_after`, `unique_for`, `secret_ttl`. Limits: `max_meta_key`, `max_meta_value`. Tracing: `flush_timeout`.
- SQL connection pool in the store URL: `max_conns`, `max_idle_conns`, `conn_max_lifetime`, `conn_max_idle_time`, for databases that allow only a few connections.
- `remote.Client.WithWaits` sets how long the client waits for results and claims.
- `make test-box` runs tests in a container with caps on CPU, memory, processes and disk operations.
- Docs split into features, stores and benchmarks pages, with a shorter README.

### Changed

- `runnel.CallbackReader` replaces `ReadCallback`, with a settable body limit.
- `NewCallbackJob` takes a `CallbackConfig` instead of a queue name.
- Go 1.27.4 and the latest modules, tools and GitHub Actions.
- Releases are signed as cosign bundles. Verify with `cosign verify-blob --bundle checksums.txt.sigstore.json`.
- A heartbeat may extend 10,000 jobs by default instead of 1,000, so remote workers with more than 1,000 slots keep their leases.

### Fixed

- The Docker image is built with Go 1.27.4, which fixes the `net/http` crash (GO-2026-6859). The 0.0.1-alpha image was built with 1.26.10.

## [0.0.1-alpha] - 2026-11-14

First release, for trying Runnel out. The model is settled; the API may still change before 1.0.

### Added

- Job queue library and HTTP server, on Postgres, MySQL 8, SQLite, Redis, Valkey, Dragonfly and the hybrid store, all checked by one shared conformance suite.
- Hybrid store (`hybrid:DIR`, or `memory:` for no disk): a small record per job in memory, payloads and results on disk read through the OS page cache, every change in a write-ahead log, snapshots written without pausing calls. Finished jobs, and waiting jobs past a quarter of the memory limit, move to an embedded Pebble store on disk. `?sync=each|periodic|off` picks durability.
- Hybrid backups while calls go on: `GET /v1/backup` (admin token), `runnel backup` and `runnel restore`, `hybrid.Store.Backup` and `hybrid.Restore`.
- A `FORMAT` file in each hybrid data directory; a build refuses a directory written in a format it does not read.
- Namespaces: one isolated queue system per service, with its own API keys and roles (admin, producer, worker, reader).
- Queues with `max_running`, `group_max_running`, `max_queued`, `group_max_queued`, token-bucket `rate` and `group_rate`, pause, retries with backoff, timeouts, retention and a default `wait`.
- Pools: `slots` and `group_slots` shared by every queue whose jobs name the pool, a token-bucket `rate`, and `paused` or `paused_until` to hold its jobs back while the rest run.
- Groups: a plain id per job that every group limit counts by.
- Outcomes beyond retry: fail, busy without using an attempt, pending with polling of an outside task, and release.
- `start_timeout`, `deadline` and `ttl`: a job past them ends `expired`, with an event and its callback.
- Unique jobs, workflows with dependencies, and cron schedules.
- Callbacks signed with HMAC-SHA256, retried, never redirected and never sent to private addresses. `runnel.VerifySignature` and `runnel.ReadCallback` check them, with several secrets while one is rotated.
- Waiting for results: `Prefer: wait=N` on enqueue and read, `Client.Wait`, `EnqueueAndWait`, and direct start with `Worker.Do`.
- Enqueue inside your own transaction on the SQL stores (`Client.EnqueueTx`).
- Fair claiming: a group or pool at its limit never blocks the jobs behind it.
- A store clock, so every process measures leases on the database's or Redis's time.
- Remote worker protocol over HTTP with long-poll claims and leases, and a Go client for it, which also sets queues and pools.
- `/healthz` for liveness and `/readyz` for readiness; on shutdown `/readyz` answers 503 for `server.drain_delay` first.
- OpenTelemetry tracing: `tracing.Handler` for API requests (`tracing.enabled` in `runnel serve`), `tracing.Middleware` for worker attempts and `tracing.Job` for producers. A job carries `traceparent` in its meta from the enqueue to the worker and its callback.
- Prometheus metrics, OpenAPI 3.1 document at `/openapi.yaml`, `runnel bench`, and signed multi-platform releases with SBOMs.
- SPEC.md, every rule with an ID and the tests that check it; DESIGN.md, the decisions behind them; RUNBOOK.md, how to operate it.

[Unreleased]: https://github.com/kinoforge/runnel/compare/v0.0.4-beta.8...HEAD
[0.0.4-beta.8]: https://github.com/kinoforge/runnel/compare/v0.0.4-beta.7...v0.0.4-beta.8
[0.0.4-beta.7]: https://github.com/kinoforge/runnel/compare/v0.0.4-beta.6...v0.0.4-beta.7
[0.0.4-beta.6]: https://github.com/kinoforge/runnel/compare/v0.0.4-beta.5...v0.0.4-beta.6
[0.0.4-beta.5]: https://github.com/kinoforge/runnel/compare/v0.0.4-beta.4...v0.0.4-beta.5
[0.0.4-beta.4]: https://github.com/kinoforge/runnel/compare/v0.0.4-beta.3...v0.0.4-beta.4
[0.0.4-beta.3]: https://github.com/kinoforge/runnel/compare/v0.0.4-beta.2...v0.0.4-beta.3
[0.0.4-beta.2]: https://github.com/kinoforge/runnel/compare/v0.0.4-beta.1...v0.0.4-beta.2
[0.0.4-beta.1]: https://github.com/kinoforge/runnel/compare/v0.0.3-beta.5...v0.0.4-beta.1
[0.0.3-beta.5]: https://github.com/kinoforge/runnel/compare/v0.0.3-beta.4...v0.0.3-beta.5
[0.0.3-beta.4]: https://github.com/kinoforge/runnel/compare/v0.0.3-beta.3...v0.0.3-beta.4
[0.0.3-beta.3]: https://github.com/kinoforge/runnel/compare/v0.0.3-beta.2...v0.0.3-beta.3
[0.0.3-beta.2]: https://github.com/kinoforge/runnel/compare/v0.0.3-beta.1...v0.0.3-beta.2
[0.0.3-beta.1]: https://github.com/kinoforge/runnel/compare/v0.0.2-alpha...v0.0.3-beta.1
[0.0.2-alpha]: https://github.com/kinoforge/runnel/compare/v0.0.1-alpha...v0.0.2-alpha
[0.0.1-alpha]: https://github.com/kinoforge/runnel/releases/tag/v0.0.1-alpha
