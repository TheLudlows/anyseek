# Roadmap and acceptance evidence

**English** · [简体中文](roadmap.md)

Review baseline is main `bb53b80` on 2026-11-17. The table below records this branch's Catalog persistence work and verification. This page tracks open work and evidence entry points. See [features and limits](features.en.md) for current capabilities, [architecture](architecture.en.md) for implementation, and the [service guide](../anyseek/src/server/README.en.md) for APIs and resource limits. Merge, release, and performance acceptance are separate milestones.

## Automatic Routing of Origence Workspace (2026-11-17)

Tenant namespace validation is independent and uses `^[a-z0-9][a-z0-9_-]{0,62}$`, which supports application UUIDs. Collection names retain the lowercase-letter start rule. Catalog paths, strict SQLite reopening, service backup path validation, HTTP, SDK, and console agree on namespaces. Origence sends the tenant UUID and maps the workspace to `ws_<无连字符 UUID>` (UUID without hyphens). The host creates collections on first use, with no tenant registration, tenant keys, or mapping table. `/api/v1/live` remains public, validates `apikey` when provided, and supports startup checks before provisioning collections.

Linux / Rust 1.99.1: 21 Catalog tests passed (1 subprocess worker ignored), and 27 regular service tests passed. The all-targets check without default features, regular service build and production lib/bin Clippy passed. Clippy retained existing warnings. The 38 console tests and build, Rust/console boundary checks and Python SDK compilation passed. Integration with Origence used production binaries and passed 8 real-engine contract tests and HTTP/stdio MCP acceptance, including first-use collection creation, UUIDs beginning with a number, isolation, recovery from an unknown publication outcome, and process reopen. This round did not run a local Windows build or real cloud S3 acceptance. The next section retains the scope of its original batch.

## Convergence of Catalog and Service Authentication Responsibilities (2026-11-17)

Based on the master `bb53b80`. Collections, backup ownership, and management receipts continue to use SQLite; tenant registration and tenant key issuance, persistence, revocation, and authentication are removed. User authentication and permissions are handled by Origence/Gateway; AnySeek only verifies the service credentials derived from process configuration, retaining trusted tenant namespaces.

- Catalog 7 keeps only four tables: `catalog_meta`, `catalog_collections`, `catalog_backups` and `catalog_operations`. Collection changes and management receipts commit in the same short transaction. Backup ownership, generation reclamation, historical management ID isolation and full service restore are preserved. Catalog no longer maintains a native log or stores master credential verification material.
- The data interface requires `apikey` service credentials and `X-AnySeek-Tenant`; tenants do not need to register. `/api/v1/tenants` and `/api/v1/apikey` are removed, and collection lists are unified as `GET /api/v1/index`. When querying management receipts, searches are performed by namespace if there is a tenant header, with the default used for service-level operations. Incorrect credentials, missing, or duplicate tenant headers are rejected before the body.
- The console selects only the tenant and accesses the gateway through an upstream login session. The service credential stays in the gateway or local Vite proxy. Connection fingerprints for pending operations are isolated by origin and namespace.
- S3 authority schema 3 and backup snapshot 2 retain their protocol and share `metadata.sqlite` with Catalog. Storage contracts, strict reopening of existing databases, the reduction in duplicate SQL for upload reservation and registration, and retirement rechecks after I/O are retained.
- The restore target uses its own master credential configuration. See the [storage protocol](storage.en.md) for supported formats.

Linux / Rust 1.99.1 verification:

| Check | Result |
| --- | --- |
| Default core precise list | PASS: 212 items |
| Catalog / service without default features | PASS: 20 / 35 tests. 1 subprocess worker is ignored and invoked by its parent test. |
| No default features in all-targets check, production lib/bin Clippy | PASS, Clippy retains existing alerts |
| Local HTTP Full Semantics and Explicit Failures | PASS: Launch, base, temporal, history, ingest, indexer, service authentication, and namespace |
| Local and S3 Fixture Collection Recycling | PASS: Backup protection, tier isolation, physical recycling, late objects, and restarting |
| POSIX SIGTERM Close | PASS: Owned writing after disconnection, consumers, root owner, and original ID reopening; explicit info log verification completed |
| Complete S3 Fixture Set (fault-injection) | PASS: 8 stages, including six sets of cold cache semantics and checkpoints/backups/restore |
| Console | PASS: 38 unit tests, 13 simulated gateway browser tests, 10 real service browser tests, and production build |
| Static Boundaries and S3 Runner UT | PASS: Three boundary checks, semantic suite entry UT, Python compilation, and new SQL module rustfmt |

Windows, real cloud S3, production capacity, or power failure acceptance were not performed, so throughput or P99 improvement cannot be inferred from this. The original full-target Clippy lifecycle test `async_yields_async` issue is not counted as a pass.

## Retrieval Configuration and Diagnostic Slices (2026-11-17)

Based on master `6614bbf`, this work adds the analysis configuration digest and query diagnostics for the Origence integration. It retains version, capacity, embedding_space_id, consumer progress and ranking contributions. It adds correlation IDs, explicit mode and timing boundaries, and error markers that do not expose content. Retrieval ranking, persistence format and authorization rules stay unchanged. New server regression cases cover request/body correlation, error responses, independent request IDs and custom dictionary redaction, and run as part of the core service checks. Linux / Rust 1.99.1 verification:

- `cargo check --locked --no-default-features --bin anyseek_server` passed.
- `cargo test --locked --no-default-features --bin anyseek_server -- --test-threads=1`: 34 items passed.
- Default feature `cargo test --locked --bin anyseek_server diagnostic_tests -- --test-threads=1`: 2 items passed.
- No default feature service build passed; script UT 1 item passed. New modules used the installed Rust 1.98 rustfmt formatting.
- Real-time integration with the diagnostic slice on Origence `dcde761`: 8 contracts, HTTP/stdio MCP, Run correlation/retry/restart approvals.

The above is a local inspection, with compilation alerts retained; no Windows, real S3, production capacity, or power failure acceptance tests conducted, thus not serving as proof for retrieval performance or throughput improvement.

## Current priorities

### Retrial of retrieval diagnostics (2026-11-17)

On `88ab7c1`, query diagnostics moved to v2 with the SHA256 digest of the current collection's embedding_space_id. The field is null when no space is configured. The digest is independent of the native analysis digest and lets callers compare same-dimensional spaces on each query. Diagnostics omit the original identifier, and callers remain responsible for verifying vector provenance. Linux / Rust 1.99.1 passed 35 service tests without default features, 3 diagnostic tests with default features, and a service build. New cases use real routes to verify distinct digests for two spaces with identical dimensions and analysis settings. The native bundle format and analysis digest definition are retained, with no change to ranking or authorization.

### Fixed query cuts and local write confirmation

[#280](https://github.com/TheLudlows/anyseek/issues/280) tracks fixed read cuts for ordinary full-text, vector, and hybrid queries and a shared write confirmation point for local collections with archiving disabled. The [Record contract](record-model.en.md) describes the current interfaces. The issue records paired measurements, latency changes, and remaining resource measurements.

Online checkpoint catch-up still needs comparison with a short write pause on representative devices. Optimized native batch commits also need comparison with queryable deltas. The [historical record](https://github.com/TheLudlows/anyseek/blob/0d1ac406059e9fa4517934fe0fd9998fc0e1e415/docs/roadmap.en.md#simplified-writing-process-2026-11-07) preserves the earlier W1–W5 decisions and references to their measurements.

### Other acceptance tasks

| Order | Task | Existing Implementation and Next Steps |
| --- | --- | --- |
| 1 | Write cost and lightweight publication | Ordinary writes plan an incremental prefix and can persist several independent writes together. #203 adds searchable lexical deltas, background native materialization and WAL-based reservation for the lexical/component workspace. Continue measuring durable physical disks, single writes, segment rotation, maintenance and backpressure. Historical measurements do not characterize the current write path |
| 2 | Unified local write confirmation and index catch-up | Local collections with archiving disabled return batch, ingest, and group replacement receipts after persisting the WAL and publishing a queryable commit. Verify real mixed traffic, pinned old readers, updates and deletes, late vectors and filters. Native fallback, checkpoints, and segment rotation can wait on I/O |
| 3 | Auxiliary query work and lock scope | Existing changes bound candidates, release component locks on selected pure full-text paths, and optimize identity lookup and counts. #203 narrows native I/O mutex scope to one physical directory. Keep measuring corpus statistics, physical_versions, progress across collections, and lock scope for Hybrid and field sorting. Directory microbenchmarks do not replace throughput or P99 acceptance |
| 4 | Continuous Operation and Capacity | History trim, expiration receipts GC, WAL/object GC, set level recycling, and #184 file inventory fixes with existing implementations. Verify long retention windows, large text/large-dimensional vectors, mixed read-write operations, cold recovery, deletion reconstruction, and backup protection. Do not replace acceptance with increasing upper limits |
| 5 | Combined resource isolation | Verify that while collections are hot, recovering cold data, blocked on slow I/O or output, or Busy, other collections and control endpoints can continue serving. Observe usage by State, derived indexes, object caches and backups together |
| 6 | Release Acceptance | Fixed candidate SHA runs on Linux/Windows full matrix; real S3, system/filesystem failures, power outages, and cross-AES results are recorded separately. Fast CI cannot replace this |

Read back the record revisions selected by the query and copy the requested output fields. Remote read redesign and vector algorithm changes are separate work. For deployment see the [service guide](../anyseek/src/server/README.en.md#build-and-start) and [console](../console/README.en.md#build-and-deploy). See the [architecture](architecture.en.md#service-shutdown) for shutdown ownership.

## Acceptance Evidence

| Topic | Evidence Entry | Scope and Gaps |
| --- | --- | --- |
| Full-text Bounded Candidates / #153 | [Candidate Comparison](../benchmarks/lexical-candidates/README.en.md) | #190 Acceptance materials have been integrated, comparing #178 precise previous and current versions; historical semantic testing, this targeted review, and performance evidence are recorded separately. Historical allocation summaries lack start and end counters, cannot fully restore the original counts at that time, and do not represent the overall performance of the current main branch |
| Write cost / #191 | [Reproduction](../benchmarks/write-cost/README.en.md), [report](../benchmarks/write-cost/REPORT.en.md) | The #197 tmpfs matrix covers synchronous and asynchronous inserts, vector patches, replacements and deletes, as well as segment rotation, CPU, allocation, receipt replay after reopen. Shared filesystem exhaustion interrupted the physical-disk run. The report's “current main” means its pinned measurement SHA, before #198/#200/#201. Remaining bottlenecks need rechecking |
| Query Auxiliary Work | [Query Cost](../benchmarks/query-cost/README.md) | Retains CPU/allocation, degraded samples, and continuous read/write measurements. The full acceptance of #155 has not been completed. |
| Query Concurrency Release | [Waiting Time and Tail Latency](../benchmarks/query-503/README.md), [Deadline Review](../benchmarks/query-503/REVIEW.md) | #199 has been integrated with release handover waiting and original request deadline protection. Reports are differentiated by version and load pattern. Timeouts after the service response header may appear as transmission errors. |
| Native Directory I/O / #203 | [Directory Isolation Experiment](../benchmarks/native-io/README.md) | Fixed versions before and after; diagnostic loads for real atomic write/sync. Supports eliminating mutex waits between unrelated directories. Does not prove end-to-end throughput, Busy, or P99 improvement. Windows, release, and representative persistent devices still require independent acceptance. |
| Vector Segment Ownership | [Before and After Comparison](../benchmarks/vector-segments/README.en.md) | Structure organization and behavioral evidence of #111. Does not claim performance benefits. |
| Single-node performance and recovery / #229 | [Reproduction and evidence](../benchmarks/single-node/README.md#shared-host-acceptance-results) | Shared-host timed load at three targets, equal-load operation measurements, same-version reopen, copied backup recovery and automatic Origence archive cut replay. |
| Online maintenance isolation / #237 | [Reproduction and evidence](../benchmarks/maintenance-isolation/README.md) | Small live-HTTP comparison with trace-confirmed overlaps for index build, derived cache compaction and reclamation. |
| Capacity and Asynchronous Comparison Tools | [Capacity Probe](../benchmarks/capacity/README.md), [ASYNC Protocol](../benchmarks/capacity/ASYNC-PROTOCOL.md) | Evidence covers the fixed corpus and measured workloads. |
| File inventory / #183 | [#184](https://github.com/TheLudlows/anyseek/pull/184), [storage protocol](storage.en.md#local-segments-and-combined-views) | Private builds perform bounded compaction and reference-aware GC before inventory, retaining the 1,024-file cap. Historical 8 regressions with 4,000 records of about 8 KiB and extending the original failing database to 5,000 records were not reruns at the current revision and do not constitute full capacity or real S3 acceptance. |

Each report uses its own source SHA, binary fingerprint, corpus, and environment. Do not aggregate different versions as current performance. Historical plans, cumulative test counts, and merge logs remain in Git history, PRs, and CI. See [development and verification](development.en.md) for local commands, real S3, and the [full matrix](development.en.md#full-acceptance).

Actual environment evidence is still required: real cloud S3 endpoint, system/file system crashes, hard power outages, manual cross-AES operations, and long-term continuous operations. Fixtures, process kills/exits, fsync calls, and compilation failures cannot replace these acceptance criteria.

## Capacity and architectural boundaries

Full logical State remains resident. Collection capacity depends on memory admission, checkpoint and journal byte budgets, and the input workload. Bounded admission and explicit buffer budgets do not hard-limit whole-process RSS or disk. The default service shares SQLite authority and a verified object cache. Multiple authorities, materialized indexes, and separate backups need total-capacity assessment.

Receipts become eligible for reclamation two days after creation, subject to the retry window, certified historical floor, generation, reader and backup protection. There is no fixed cleanup deadline. Capacity limits cannot be lifted by deleting protected receipts within the window. S3 mode requires metadata.sqlite, SQLite WAL and the owner lock file. The bucket alone cannot reconstruct authority. Initial SQLite support provides neither cross-host HA nor zero RPO if the authority volume is lost.

Very large collection sharding, automatic split/merge, cross-host HA, direct remote Directory, prefetch, and automatic scheduling are deferred until workloads justify them. PR #110 for #107 Catalog/Generation research is closed. Resume measurement only with a demonstrated workload bottleneck. No assumption of one internal watermark, replacing Operation IDs with UUIDs, or rebuilding the execution framework. Source, graph relationships, and memory policy are application concerns. Model inference, parsing/chunking, Embedding/Reflect, SQL/JOIN, a full graph language, and legacy migration are outside this scope.
