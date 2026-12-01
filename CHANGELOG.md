# Changelog

## [0.0.14](https://github.com/kausys/azync/compare/v0.0.13...v0.0.14) (2026-12-01)


### Bug Fixes

* **security:** raise Go floor to 1.27.4, validate migrations table, harden CI and examples ([#31](https://github.com/kausys/azync/issues/31)) ([f9c0858](https://github.com/kausys/azync/commit/f9c0858a835c24449e9341c9a2af9e5cf9055aca))

## [0.0.13](https://github.com/kausys/azync/compare/v0.0.12...v0.0.13) (2026-10-12)


### Features

* ask whether an error is permanent and whether it will be retried ([#29](https://github.com/kausys/azync/issues/29)) ([51f3180](https://github.com/kausys/azync/commit/51f3180d3c65d66c1bf7c2359ef868bc7bfda07f))

## [0.0.12](https://github.com/kausys/azync/compare/v0.0.11...v0.0.12) (2026-10-11)


### Bug Fixes

* **deps:** declare go 1.27, update dependencies and CI ([#27](https://github.com/kausys/azync/issues/27)) ([672cb7b](https://github.com/kausys/azync/commit/672cb7bf84b4ce05230d1421b3629d2f0ec7246c))

## [0.0.11](https://github.com/kausys/azync/compare/v0.0.10...v0.0.11) (2026-09-24)


### Bug Fixes

* **azyncpgx:** keep the database/sql adapter a pgx.Rows as pgx grows ([#25](https://github.com/kausys/azync/issues/25)) ([c9b6394](https://github.com/kausys/azync/commit/c9b639435dacfbaa6b4adefb73a8c4de75be1d84))

## [0.0.10](https://github.com/kausys/azync/compare/v0.0.9...v0.0.10) (2026-09-24)


### Features

* outbox for writes committed in another database ([#19](https://github.com/kausys/azync/issues/19)) ([ac89d2b](https://github.com/kausys/azync/commit/ac89d2bb60119d9a1a54706b9c6557dac3fed484))


### Miscellaneous

* bump the patch for a feat on 0.0.x ([#22](https://github.com/kausys/azync/issues/22)) ([e66a644](https://github.com/kausys/azync/commit/e66a644f03bb858f99b10ce054576c0d8630a9ec))
* pin this cycle to 0.0.10 ([#21](https://github.com/kausys/azync/issues/21)) ([b25b922](https://github.com/kausys/azync/commit/b25b922930d0c734c8ad6196e7aa1391a2e6c1c1))

## [0.0.9](https://github.com/kausys/azync/compare/v0.0.8...v0.0.9) (2026-09-24)


### ⚠ BREAKING CHANGES

* generic methods on Go 1.27, database/sql transactions in azyncpgx ([#16](https://github.com/kausys/azync/issues/16))

### Features

* generic methods on Go 1.27, database/sql transactions in azyncpgx ([#16](https://github.com/kausys/azync/issues/16)) ([a40258f](https://github.com/kausys/azync/commit/a40258f8e4e8a98e7f731672c95069555f7a9eb2))


### Miscellaneous

* pin this cycle to 0.0.9 and require merge commits ([0c93d3f](https://github.com/kausys/azync/commit/0c93d3f98395b21cc13137db83b5173da51d178c))
* pin this cycle to 0.0.9 and require merge commits ([7637bf2](https://github.com/kausys/azync/commit/7637bf20fa514b19b6c01bfda0ecdc0b5f0e95b5))

## [0.0.8](https://github.com/kausys/azync/compare/v0.0.7...v0.0.8) (2026-07-31)


### Features

* export watch.ErrPollOnly for poll-only detection ([77765c7](https://github.com/kausys/azync/commit/77765c7adcc8c80495d6fadbdd548aaee8ec99ae))
* near-real-time change notifications (watch + driver.ChangeNotifier) ([3545c71](https://github.com/kausys/azync/commit/3545c71201c9ee0d24aa53bafa0bb08a4cff8b46))


### Bug Fixes

* deliver the opening change reset only once the stream is live ([3778760](https://github.com/kausys/azync/commit/377876036f46e92ddcf378217b4010001268ad1b))

## [0.0.7](https://github.com/kausys/azync/compare/v0.0.6...v0.0.7) (2026-07-28)


### ⚠ BREAKING CHANGES

* driver.DAGStore gains DAGDeps, DAGNameStateCounts and DAGTaskCounts (custom driver implementations must add them).

### Features

* enumerate DAG definitions with their run counts ([5ec244e](https://github.com/kausys/azync/commit/5ec244ef0b224e5aa6ba7fe27cae0c1df6147b61))
* expose the DAG graph, task timing and admin counts ([5f327d5](https://github.com/kausys/azync/commit/5f327d52f3d2777b10b4985f80024868729da79f))


### Miscellaneous

* pin this cycle to 0.0.7 ([297a908](https://github.com/kausys/azync/commit/297a90899c55d720d969cc6d67d70b33b56dcfa2))
* pin this cycle to 0.0.7 and document the footer that does it ([bdc17d9](https://github.com/kausys/azync/commit/bdc17d941d33584f61fb4bfcaa1fcd833589f035))

## [0.0.6](https://github.com/kausys/azync/compare/v0.0.5...v0.0.6) (2026-07-27)


### ⚠ BREAKING CHANGES

* driver.Store.Snooze returns (deadlined, error) and takes a deadline reason; DAGStore.Signal takes DAGSignalParams and returns (delivered, deduplicated, error); DAGStore gains DeliverBufferedSignals, PauseDAG and FindDAGByKey; driver.Store gains Skip and RunNow; driver.TaskResults returns map[string]TaskResult (carries Skipped); dag.ErrNoSignalMatched is removed (a buffered signal is not an error); JobState gains 'skipped' and DAGState gains 'paused'; RetryDAG also releases paused tasks and clears stamped snooze deadlines.

### Features

* bounded NotReady, durable DAG signals and operator verbs from the first production consumer ([8fa7382](https://github.com/kausys/azync/commit/8fa73827b6851fb2cdcc721836b29e944144a949))


### Bug Fixes

* harden 00009 against interrupted builds and pin rolling-deploy arbiter inference ([a369441](https://github.com/kausys/azync/commit/a369441d8dccca0255ec94d39dc9f731642fa9a1))

## [0.0.5](https://github.com/kausys/azync/compare/v0.0.4...v0.0.5) (2026-07-26)


### Bug Fixes

* make ListStalledWorkflows' olderThan cutoff inclusive ([765ba0e](https://github.com/kausys/azync/commit/765ba0e4fe2d1420e87e702c01328a6b9e438eab))

## [0.0.4](https://github.com/kausys/azync/compare/v0.0.3...v0.0.4) (2026-07-26)


### ⚠ BREAKING CHANGES

* driver.Store gains DeleteSubscriber and driver.WorkflowStore gains ListStalledWorkflows (custom driver implementations must add them); StartWorkflow/SignalWorkflow now atomically record history and schedule the task; queue.Worker.Start returns an error when crons are registered without a leader elector; Engine/Worker Start return nil instead of ctx.Err() on graceful shutdown.

### Features

* production hardening across driver, engine and all four runtimes ([a382d06](https://github.com/kausys/azync/commit/a382d068d9dbceeeaeba021c333bb1972c70a011))

## [0.0.3](https://github.com/kausys/azync/compare/v0.0.2...v0.0.3) (2026-07-26)


### Bug Fixes

* move tenant and trace into metadata ([03bef2d](https://github.com/kausys/azync/commit/03bef2de57d8c60991aa77a3fef1cda311b43553))

## [0.0.2](https://github.com/kausys/azync/compare/v0.0.1...v0.0.2) (2026-07-25)


### Bug Fixes

* clear CI lint and examples tidy drift ([c5aa92d](https://github.com/kausys/azync/commit/c5aa92d2158a9d5aa3ca883948796271531d63f4))
* **examples:** satisfy gci and exhaustive in shared-core ([8c1fdb4](https://github.com/kausys/azync/commit/8c1fdb43ddd47eb69028031204ceff36a17aaf39))

## [0.0.1](https://github.com/kausys/azync/compare/v0.0.0...v0.0.1) (2026-07-25)

### Features

* Initial release of azync: durable jobs over one `azync_jobs` table and a pluggable `driver.Store`
* `queue` — typed background jobs, cron, transactional outbox
* `event` — CQRS ledger, fan-out deliveries, Replay
* `dag` — static declared DAG executions
* `workflow` — workflow-as-code with deterministic replay, leased Operations, retention vacuum
* First-party PostgreSQL driver `azyncpgx` (migrations, LISTEN/NOTIFY, leader election)
