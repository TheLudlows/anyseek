# Single-node performance and recovery acceptance · #229

**English** · [简体中文](README.zh-CN.md)

This covers [#229](https://github.com/TheLudlows/anyseek/issues/229) under [#224](https://github.com/TheLudlows/anyseek/issues/224). The fixed baseline is `74d48d92db27d4fa155ce38004ac079f3bf92835`, which includes the capacity-limit removal in #220, the lexical visibility work in #221, and the retired upgrade-path cleanup in #223. Remote `master` pointed at this commit when inspected.

## Workload

- A fresh standalone service loads up to 64 Records per request through HTTP `POST /batch`. The hot collection targets 100,000, 1,000,000, or 3,000,000 Records, with a second active collection of 4,096 and a cold collection of 64. The loader checks every `applied` receipt and Record ID, then waits separately for lexical and vector watermarks. It generates one deterministic batch at a time and hashes the content by batch.
- Synthetic workload `anyseek-229-v1` cycles through 128, 128, 256 and 512 body bytes, 32 lexical topics and eight integer filter buckets. Vectors have 128 dimensions, Top-K is 16, and filters use half-open integer ranges. Readers rotate point reads, lexical queries, vector queries and filtered hybrid queries.
- After warmup, one closed-loop reader measures the hot collection before the peer and cold collections are created. A writer-only phase precedes the mixed phase with eight readers (six hot and two peer), one hot-collection writer and one maintenance client. The writer creates a two-member group, replaces it with one member, clears it, then makes an asynchronous write and an independent delete. Maintenance issues two actual PATCH index/checkpoint requests. The report records observed `state_image` events, payload compaction flags, worker outcomes and overlapping query intervals.
- Use the repository Release profile, default features, native CPU flags and the same two service CPUs. Build each engine version before measurement. The report saves cgroup limits, memory, media, CPU IDs, source revision and binary SHA-256. Use the same machine, devices, CPUs and workload for comparisons. Each candidate and scale gets a fresh root. Failed runs retain their reports.

## Run

This acceptance uses the `shared-host` profile. Run the two builds sequentially in the same Linux or WSL2 container environment with identical filesystem and resource settings. Use Python 3.11 or later and `findmnt` and `lsblk` from util-linux. Freeze a clean harness checkout at one full Git SHA for both builds. `BASE_CHECKOUT` and `CANDIDATE_CHECKOUT` are separate engine checkouts. The baseline is `74d48d92db27d4fa155ce38004ac079f3bf92835` and this round uses candidate `8f1956f95ef4dbd8dfa04a1f6a6e7378235e1163`. Use absolute paths for all checkouts, evidence directory `META_DIR`, and distinct data and backup directories `DATA_ROOT` and `BACKUP_ROOT`.

From the harness root, check that its working tree is clean, then save its commit and file hashes to `META_DIR` outside the checkout. The manifest covers the shared HTTP transport as well as the runner and its local helpers. Keep it with each pair's reports.

```bash
git status --short
test -z "$(git status --porcelain)" || exit 1
mkdir -p "$META_DIR"
git rev-parse --verify HEAD > "$META_DIR/harness.commit"
sha256sum benchmarks/single-node/{measure,recovery,point_fence,origence_pair}.py \
  benchmarks/shared_record_http.py scripts/origence_archive_cut_smoke.py > "$META_DIR/harness.sha256"
```

Check that the same Rust toolchain builds both engines before measuring. Start with Rust 1.98.0, the frozen baseline's verified toolchain. Keep the Release profile, default features, target CPU settings, and compiler overrides consistent. If a shared toolchain cannot build both, preserve the failed build evidence and record each version's actual compiler, flags and Release settings alongside its results. Qualify the comparison accordingly.

```bash
toolchain=1.98.0
base_revision=74d48d92db27d4fa155ce38004ac079f3bf92835
CANDIDATE_REVISION=8f1956f95ef4dbd8dfa04a1f6a6e7378235e1163
git -C "$BASE_CHECKOUT" checkout --detach "$base_revision" || exit 1
git -C "$CANDIDATE_CHECKOUT" checkout --detach "$CANDIDATE_REVISION" || exit 1
rustc "+$toolchain" --version --verbose > "$META_DIR/rustc.txt"
cargo "+$toolchain" --version --verbose > "$META_DIR/cargo.txt"
(cd "$BASE_CHECKOUT" && CARGO_TARGET_DIR="$BASE_CHECKOUT/target" cargo "+$toolchain" \
  build --locked --release -p anyseek --bin anyseek_server -j 4) > "$META_DIR/baseline-build.log" 2>&1 || exit 1
(cd "$CANDIDATE_CHECKOUT" && CARGO_TARGET_DIR="$CANDIDATE_CHECKOUT/target" cargo "+$toolchain" \
  build --locked --release -p anyseek --bin anyseek_server -j 4) > "$META_DIR/candidate-build.log" 2>&1 || exit 1
baseline="$BASE_CHECKOUT/target/release/anyseek_server"
CANDIDATE_BINARY="$CANDIDATE_CHECKOUT/target/release/anyseek_server"
sha256sum "$baseline" "$CANDIDATE_BINARY" > "$META_DIR/binaries.sha256"

python3 benchmarks/single-node/measure.py --binary "$baseline" \
  --revision 74d48d92db27d4fa155ce38004ac079f3bf92835 --out /tmp/anyseek-229-smoke

for scale in 100000 1000000 3000000; do
  test "$(git rev-parse --verify HEAD)" = "$(cat "$META_DIR/harness.commit")" || exit 1
  sha256sum -c "$META_DIR/harness.sha256" || exit 1
  python3 benchmarks/single-node/measure.py --binary "$baseline" \
    --revision "$base_revision" \
    --mode shared-host --scale "$scale" --load-budget-seconds 120 --cpus 0,1 \
    --out "$DATA_ROOT/baseline-$scale" --backup-root "$BACKUP_ROOT/baseline-$scale"
  python3 benchmarks/single-node/measure.py --binary "$CANDIDATE_BINARY" \
    --revision "$CANDIDATE_REVISION" \
    --mode shared-host --scale "$scale" --load-budget-seconds 120 --cpus 0,1 \
    --out "$DATA_ROOT/candidate-$scale" --backup-root "$BACKUP_ROOT/candidate-$scale"
done

for label in baseline candidate; do
  binary="$baseline" revision="$base_revision"
  if [ "$label" = candidate ]; then
    binary="$CANDIDATE_BINARY" revision="$CANDIDATE_REVISION"
  fi
  python3 benchmarks/single-node/measure.py --binary "$binary" --revision "$revision" \
    --mode shared-host --comparison-count 8192 --cpus 0,1 \
    --out "$DATA_ROOT/$label-paired" --backup-root "$BACKUP_ROOT/$label-paired"
done
```

Run one measurement at a time and retain `report.json` and `requests.jsonl.gz` from every run. Each target gets the same 120-second hot-load budget. At its end the runner records wall time, the confirmed prefix, the last lexical and vector watermarks, and the stopping batch. `load_time_budget` describes the observation window. The paired 8,192 + 4,096 + 64 Record run applies the full operation and recovery workload at equal counts. Shared-host loading retries explicit Busy with the original operation IDs for up to 30 seconds per batch within any hot-load budget. The report keeps the HTTP outcomes, device mapping and recovery failure domain. On shared storage, exercise copy corruption, process interruption and archive replay. The optional `--mode dedicated --exclusive-nvme` profile requires verifiable NVMe data storage and a separate backup device.

Record the environment and free bytes before scheduling either binary.

```bash
uname -srvmo
lscpu
taskset -pc "$$"
cat /proc/meminfo /sys/fs/cgroup/cpu.max /sys/fs/cgroup/memory.max
findmnt -T "$DATA_ROOT" -o SOURCE,TARGET,FSTYPE,OPTIONS
findmnt -T "$BACKUP_ROOT" -o SOURCE,TARGET,FSTYPE,OPTIONS
lsblk -b -o NAME,TYPE,TRAN,MODEL,SIZE,ROTA,MOUNTPOINTS
df -B1 --output=source,avail,target "$DATA_ROOT" "$BACKUP_ROOT"
```

The canonical document JSON has an upper bound of 1,441 bytes per Record averaged over each four-Record body cycle. The three scales, including the 4,096 and 64 auxiliary Records, have respective document JSON bounds of 150,094,560, 1,446,994,560, and 4,328,994,560 bytes. The bounds exclude the request envelope and on-disk data structures. Use `S` for measured steady physical engine bytes before backup, `A` for measured physical bytes of a complete archive copy, and `T` for additional peak bytes for maintenance, staging and temporary files above the reserved copies. Use physical `du -s -B1` and the report's allocation samples. For planning, reserve at least `1.2 × (2S + 4A + T)` for data and `1.2 × A` for backup per run. Add both reservations on shared media. Allow for the original and restored roots, the published archive, two restore-control copies and one transient archive-sized allowance. Sum retained runs and include the integrated replay window's measured log bytes before scheduling PITR. The 1 GiB admission estimate uses different inputs from archive disk usage. Record the first observed budget rejection separately.

Successful-request p99 in `report.json` uses nearest rank. HTTP latency includes the round trip and reading the response body. Workload generation and JSON decoding are excluded from HTTP latency and included in end-to-end throughput alongside validation, reporting and catch-up. Report Busy and other failures separately and preserve unknown outcomes. Sample process `VmHWM` and physical allocations in the data root and temporary directory every second. Sampled storage peaks can miss short-lived allocations. Reopen timings are process-cold with the OS cache intact. Device-cold measurements require separate cache evidence on the reserved machine.

`status: complete` means the runner reached the end. Record separate outcomes for HTTP 503, HTTP 429 and per-item Busy, archive publication and its budget, independent backup restore, same-version reopen, and PITR. Backup and restore controls retry HTTP 429 `busy` and HTTP 503 `outcome_unknown` within a 300-second retry window with the original Operation ID. A verified restore from the base archive covers its own cut. PITR needs separate target-cut evidence. The extraction below preserves each failed or Busy request's phase so intentional damaged-archive rejection can be identified. Set `run` to the output directory for either engine.

```bash
trace="$run/requests.jsonl.gz"
gzip -dc "$trace" | jq -c 'select(.status == 503 or .status == 429 or (.busy_items // 0) > 0)
  | {phase, operation, path, status, code: (.response.code // .response.error.code), busy_items}'
jq '{runner_status: .status,
     backup: (.backup | {status, http_status, preflight_payload_bytes, preflight_limit_bytes, archive_bytes: .copy.bytes}),
     independent_backup_restore, damaged_archive, same_version_reopen, pitr}' "$run/report.json"
```

For actual index catch-up in the write-only and mixed phases, use `wait_ms` from each trace event with `sample == "index_catch_up"`. It measures the post-receipt polling wait until both index watermarks reach the cut. `index_progress` HTTP p99 measures poll round trips. For bulk load, use the same kind of sample under each collection's `load.*.catch_up` in `report.json`.

```bash
gzip -dc "$trace" | jq -c 'select(.sample == "index_catch_up")
  | {phase: .sample_phase, cut, wait_ms, lexical_seq: .progress.lexical_seq, vector_seq: .progress.vector_seq}'
jq -c '.load | to_entries[] | .key as $collection | .value.catch_up[]?
  | {collection: $collection, cut, wait_ms, lexical_seq: .progress.lexical_seq, vector_seq: .progress.vector_seq}' "$run/report.json"
```

For collection-level mixed results, set `trace` to the run's `requests.jsonl.gz` and group the actual requests by collection and operation.

```bash
gzip -dc "$trace" | jq -c 'select(.phase == "mixed" and
  (.operation | IN("point", "lexical", "vector", "hybrid_filtered"))) |
  . + {collection: (.path | split("/")[4])}' |
jq -s 'group_by([.collection, .operation]) | map(
    (map(select(.success).http_ms) | sort) as $latency |
    {collection: .[0].collection, operation: .[0].operation, requests: length,
     busy: map(select(.busy)) | length,
     other_failures: map(select((.success or .busy) | not)) | length,
     p99_ms: (if ($latency | length) == 0 then null
              else $latency[(($latency | length) * 0.99 | ceil) - 1] end)})'
```

## Shared-host HTTP capacity gate

Use this functional gate before attempting a larger scale. It uses the same
deterministic Record batches and default HTTP limits, but performs no archive
backup, restore or explicit checkpoint. It retains the automatic maintenance
behavior. This is not the dedicated-media #229 acceptance.

```bash
python3 benchmarks/single-node/measure.py --binary "$CANDIDATE_BINARY" \
  --revision "$CANDIDATE_REVISION" --mode shared-host --capacity-gate \
  --scale 100000 --load-budget-seconds 1800 --out "$DATA_ROOT/capacity-100k"
```

Use a fresh directory on the test filesystem, a dedicated time slot, and the
same affinity for comparisons. Start with `--comparison-count 512` instead of
`--scale` and omit the load budget for an entry-point smoke test. At scale,
the budget can be omitted for an uninterrupted load. A deadline or rejection
is not a pass: the report preserves the confirmed count, final receipt,
watermarks and the stop reason. If the confirmed data is still readable, the
runner also verifies the most recent confirmed Record and its receipt after
SIGKILL without claiming the requested scale was reached.
If teardown also fails, the workload error remains primary and
`processes.<phase>.teardown_error` records the additional failure.

The complete-scale gate requires confirmed receipts for every Record, index
catch-up and the expected active count. It runs the hot-only, writer-only
and mixed loads before killing the process. It compares sampled documents,
the last load receipt, the active count and the committed cut after reopening,
then exercises all four read operations (point, lexical, vector and filtered
hybrid). A full run requires successful hot queries and writes overlapping
during mixed load, not merely successful peer queries. Report
`launch_to_first_point_ms` separately from listener and full verification
times. The operating-system page cache is unchanged. Read
`all_attempt_latency_ms` includes Busy and failures alongside the successful
request quantiles. `ok_within_100ms_fraction` divides on-time successes by
all attempts. The gate checks execution and consistency, not a latency or
success-rate SLO.

## Fixed-rate mixed load with index rebuild

On Linux, use the #229 restored service root containing tenant `bench229` and
8,192 hot, 4,096 peer, and 64 cold Records. Supply each Release binary and its
source revision. Keep the source root stopped. Every run starts from a disposable
copy, and paired rounds alternate engine order. Use an unused output path.

```sh
python3 benchmarks/single-node/mixed_rebuild.py \
  --snapshot "$restored_root" --output "$out" \
  --engine baseline "$baseline_revision" "$baseline_binary" \
  --engine candidate "$candidate_revision" "$candidate_binary" \
  --server-cpus 0 1 --diagnostics
```

The 30-second schedule sends 64 hot reads and four peer queries per second,
with four each of atomic group replacements, asynchronous writes, and deletes
per second. It sends one explicit peer PATCH to rebuild the index. The summary
records binary, snapshot, and schedule hashes, p99 across all attempts and
successful attempts, HTTP 429, both index watermarks, native rebuild overlap,
and the HTTP checkpoint result. The raw rows pair server request IDs with
diagnostic log entries. Use the same diagnostic setting across compared runs.
Use `--no-rebuild` to omit the peer PATCH. Independently, `--group-write-mode batch`
creates the same two documents at the same scheduled time through the batch API.
For a rebuild after warmup with only the progress poll running, set
`--hot 0 --peer 0 --writes 0`. Use the same accepted `--epoch` across runs to
keep operation IDs identical, and compare the schedule hashes.

On the shared host, the diagnostic build (`7ec64437` binary SHA-256 prefix)
returned the following hot hybrid HTTP 429 counts out of 1,097 attempts in each
round. The batch control submits the same documents and changes the publication semantics.

| Hot write | Peer rebuild off, rounds 1 / 2 | Peer rebuild on, rounds 1 / 2 |
| --- | ---: | ---: |
| Atomic group | 68 / 80 | 201 / 220 |
| Ordinary batch | 17 / 10 | 109 / 79 |

With both atomic groups and a peer rebuild, the group publication check accounted
for 181 / 205 rejections and foreground collection admission for 20 / 15. All
batch-control rejections came from collection admission. On this build the peer
rebuild alone returned HTTP 200 in 22.58 / 23.09 s after warmup and exceeded the
30 s deadline in both mixed group rounds.

With atomic groups and the peer rebuild enabled, four paired rounds alternated
engine order. The table pools individual requests across all four rounds.

| Metric | Main `725ab2e8` | Candidate (binary `2700e59f`) |
| --- | ---: | ---: |
| Peer checkpoints returning 200 | 0 / 4 | 4 / 4 (26.06–27.41 s) |
| Hot hybrid HTTP 429 / attempts | 1,216 / 4,388 | 1,190 / 4,388 |
| Hot hybrid p99, all / successful | 328.16 / 345.32 ms | 290.22 / 309.83 ms |
| Peer hybrid p99, all 480 queries successful | 124.84 ms | 121.21 ms |
| Acknowledged async writes reaching both indexes | 468 / 468 | 470 / 470 |

Candidate hot hybrid rejections increased in two pairs and decreased in two.
Of its 1,190 rejections, 766 observed a group change after readback, 344 after
scoring, and 80 came from collection admission. Each candidate checkpoint
installed the rebuilt peer index at sequence 4,096. The [measurement archive](results/mixed-rebuild-evidence.tar.gz)
contains the per-request rows, server logs, percentiles for each round, build
patches, and a manifest with SHA-256 hashes.

Two additional diagnostic rounds timed the 200 / 166 hot hybrid requests that
observed a group change after readback. Their median time reading, verifying,
and projecting hits was 30.92 / 29.52 ms. The subsequent wait to reacquire the
partition lock took 22.18 / 17.67 ms at the median. These elapsed times include
scheduling. The timing patch and its logs are in the archive under `timed-v6`
and `query-timing.patch`.

Two further pairs compared that candidate against a release with a shorter
readback check. Each engine received the same 2,194 hot hybrid requests. The
engine order was v6, v7, v7, v6. Percentiles below pool individual requests.

| Metric | v6 (`2700e59f`) | v7 (`557840e0`) |
| --- | ---: | ---: |
| Hot hybrid HTTP 429 | 483 (22.0%) | 397 (18.1%) |
| Hot hybrid p99, all / successful | 474.69 / 479.70 ms | 300.84 / 411.04 ms |
| Peer hybrid p99, all 240 successful | 109.57 ms | 104.52 ms |
| Peer rebuilds installed at sequence 4,096 | 2/2 (27.19–27.58 s) | 2/2 (26.72–28.47 s) |
| Acknowledged async writes reaching both indexes | 233/233 | 237/237 |

Of 2,071 hot hybrid requests reaching readback validation on v7, 1,027
returned their pinned hits after checking the publication under a shared read
lock. Eight detected a completed group replacement there and returned HTTP
429. The other 1,036 took the partition lock for full validation. Across all
397 hot hybrid rejections, 274 detected a group change after readback, 89
after scoring, and 34 came from collection admission. Successful-request p99
improved in the first pair and rose from 341.53 to 492.50 ms in the second.
The [readback comparison archive](results/mixed-readback-evidence.tar.gz)
includes request timings, path counts, engine patches, and binary hashes.

Four further pairs compared v7 with v8 (`fb4a8ff8`). When readback encounters
an atomic group publication in progress, v8 waits for that writer to finish
and checks the published group and health again. Each engine received the
same 4,388 hot hybrid requests. Engine order alternated between pairs.

| Metric | v7 | v8 |
| --- | ---: | ---: |
| Hot hybrid readbacks taking the partition lock / readbacks validated | 2,113 / 4,084 | 1,529 / 4,097 |
| Hot hybrid HTTP 429 | 892 | 881 |
| Hot hybrid p99, all / successful | 327.71 / 356.98 ms | 328.51 / 356.17 ms |
| Peer rebuilds installed at sequence 4,096 | 3/4 | 4/4 |
| Acknowledged async writes reaching both indexes | 471/471 | 469/469 |

On v8, 568 hot hybrid requests waited for a pending group and then returned
429 without acquiring the partition lock. Another 19 saw the new group
immediately. Of the 1,529 readbacks taking the lock, three found a group
change and 1,526 proceeded to per-hit validation. These 1,526 included 1,125
that encountered an independent write in progress, 288 with a changed
publication generation and 113 whose indexes lagged at pin time. The counts
describe the validation path taken. Pooled HTTP p99 changed by less than
1 ms for both all requests and successful requests. The
[group publication comparison archive](results/mixed-group-wait-evidence.tar.gz)
includes request traces, per-round path and reason counts, and engine hashes.

### Query completion after readback

Two diagnostic rounds replayed the schedule on a fresh synthetic backup and
restore on a shared Linux overlay filesystem. All 15 hot hybrid readbacks
that entered per-hit validation during an independent publication advanced
to a newer sequence. They checked 240 hits and retained all of them. The
other 31 per-hit validations retained all 496 checked hits while the indexes
were catching up. These counts describe the selected hits in this workload.

Across 2,106 successful hot hybrid requests, readback completion to the first
HTTP body frame handed to the transport took 0.13 ms at p50, 1.07 ms at p95,
and 19.47 ms at p99. Deferred maintenance scheduling took at least 10 ms in
13 requests and reached 171.11 ms, including the wait to acquire the partition
mutex again. The interval from maintenance completion to the start of response
encoding, which includes the progress sample, had a p99 of 5.12 ms. Encoding,
the handler publication check and the middleware header check had p99 values
of 0.88, 1.98 and 0.23 ms respectively.

The query now retries deferred maintenance while capturing the query under
the partition mutex. The owned worker then returns the validated result
directly. The regression test exercises the public query entry point while a
separate task holds the mutex after capture.

Four pairs compared regular Release builds of v8 (`577ef7c`) and v9
(`ae70c17`) on the same restored snapshot. Each build received 4,388 hot
hybrid attempts. The p99 values pool individual request times across rounds.

| Metric | v8 | v9 |
| --- | ---: | ---: |
| Hot hybrid HTTP 429 | 171 | 117 |
| Hot hybrid p99, all / successful | 123.52 / 90.45 ms | 40.42 / 32.01 ms |
| Peer hybrid p99, all / successful | 78.28 / 78.28 ms | 89.98 / 89.98 ms |
| Native peer rebuild and checkpoint installed at sequence 4,096 | 4/4 | 4/4 |
| Acknowledged async writes reaching both indexes | 477/477 | 479/479 |

Hot hybrid 429s were 78, 20, 29, and 44 for v8 and 40, 17, 36, and 24 for v9.
The first pair accounted for most of the pooled latency difference. Hot hybrid
all-attempt p99 increased in pairs three and four. The group publication check
after scoring accounted for 104 of the 117 v9 hot hybrid 429s.

The [query completion evidence](results/mixed-query-completion-evidence.tar.gz)
contains the fixture builder, diagnostic patch, request traces and build hashes.
Run `restore_fixture.py` with `PYTHONPATH=benchmarks/single-node` and the
baseline binary, a new fixture directory, and the operation epoch. Use
`snapshot_root` from `fixture.json` with the mixed workload runner above. Apply
`readback-trace.patch` to `577ef7c` in a disposable checkout to build the
diagnostic binary. `summarize_readback.py` joins timings to the request IDs in
the saved replay.

## Recovery and faults

### Point reads during publication

Run the same small-store probe for the frozen Release and each nominated #224 candidate. Each round uses four fresh roots with the same corpus and eight reader lanes. The four windows cover readers alone, concurrent writes, HTTP checkpoint, and writes plus HTTP checkpoint. Every initial and follow-up request is retained with its path and interval. An observer retries 503 reads during the mixed window and the main probe checks the same Record version and body after it ends. The progress route takes the partition lock, so a `false` response can follow the clearance of a short output fence. If reads or health still fail after the quiet interval, the probe attempts a same-version reopen and records its outcome.

```bash
python3 benchmarks/single-node/measure.py --binary "$baseline" \
  --revision 74d48d92db27d4fa155ce38004ac079f3bf92835 \
  --point-fence-probe --probe-rounds 3 --cpus 0,1 --out /tmp/anyseek-229-fence-baseline
python3 benchmarks/single-node/measure.py --binary "$CANDIDATE_BINARY" \
  --revision "$CANDIDATE_REVISION" \
  --point-fence-probe --probe-rounds 3 --cpus 0,1 --out /tmp/anyseek-229-fence-candidate
```

Exit 1 records an availability failure even when a retry gets the original data. HTTP 503 and HTTP 429 remain distinct. Exit 2 signals incomplete evidence, including a checkpoint scenario without a successful hot checkpoint overlapping point reads. Exit 0 covers the measured smoke windows. The command saves `report.json`, per-case compressed request traces, and service logs regardless of the verdict.

The frozen baseline failed the three-round overlay probe. The earlier five failures during a hot checkpoint remain in the original mixed trace. The controlled rerun reproduces them with concurrent writes both with and without checkpoint.

| Frozen baseline window | Initial point 503 / requests | All mixed HTTP 429 | Verified original version and body on the same process |
| --- | ---: | ---: | ---: |
| Readers only | 0 / 96 | 0 | 0 retries needed |
| Writes without checkpoint | 9 / 96 | 18 | 9 / 9 |
| Checkpoint without writes | 0 / 96 | 0 | 0 retries needed |
| Checkpoint and writes | 14 / 96 | 20 | 14 / 14 |

All 23 initial `recovery_required` responses overlapped a normal `async_write` or `record_delete` request. Six first retries also returned 503. Near-failure and settled progress samples reported `recovery_required: false`, and all failed reads recovered on the original process. The diagnostic Release emitted 14 `stage=capture ... fenced=true` events for eight initial failures and six first-retry failures. It emitted no rejection at the Record health check or output handoff. The diagnostic build adds logging only. [Probe reports](results/point-fence-report.json) · [Per-request traces](results/point-fence-requests.jsonl.gz) · [Fence and native regression output](results/point-fence-diagnostic.txt)

Integration Release `d8e19e18ac4166a5ffa71f41fe79888566496a89` also failed this probe. Initial point 503 counts were 7 of 96 with writes alone and 3 of 96 with writes and checkpoint. Both windows logged 23 mixed 429 responses each. The read-only and checkpoint-only controls had zero point 503s with four and one mixed 429 responses respectively. All ten failed reads recovered the original version and body on the same process. Five first retries still returned 503, the progress samples stayed healthy, and no reopen was required. [Integration PR #235](https://github.com/TheLudlows/anyseek/pull/235)

Integration Releases `2811966` and `f068270` each returned HTTP 200 for all 384 initial point reads in the same small-store probe. Each version had 72 same-collection read overlaps in each checkpoint case. Other mixed requests still returned HTTP 429, counted separately. Both builds used Rust 1.98.0. [Follow-up evidence in #233](https://github.com/TheLudlows/anyseek/pull/233)

The point route captures a synchronous `output_permit()` before looking up the Record. A set `OutputState.fenced` returns `RecordError::RecoveryRequired`, which becomes HTTP 503. An ordinary batch sets the flag while publishing and clears it on success. The progress call acquires `Inner` and can therefore wait out the transient fence. Preserve rejection for an actual failed publication. For #224, the point route's capture and handoff can use the existing wait-for-publication path used by query. Apply the probe again after the transport change, and preserve the paused-writer and failed-publication regressions. [Point handler](https://github.com/TheLudlows/anyseek/blob/74d48d92db27d4fa155ce38004ac079f3bf92835/anyseek/src/server/record_service.rs#L970-L995) · [Capture check](https://github.com/TheLudlows/anyseek/blob/74d48d92db27d4fa155ce38004ac079f3bf92835/anyseek/src/record.rs#L998-L1005) · [Writer publication](https://github.com/TheLudlows/anyseek/blob/74d48d92db27d4fa155ce38004ac079f3bf92835/anyseek/src/record/write.rs#L250-L281) · [Query handoff](https://github.com/TheLudlows/anyseek/blob/74d48d92db27d4fa155ce38004ac079f3bf92835/anyseek/src/server/record_service.rs#L1687-L1705)

To reproduce diagnostic output, apply the [logging patch](results/point-fence-diagnostic.patch.gz) only in a disposable `74d48d9` checkout, then build the same Release profile and run the same probe. Keep the binary separate from the frozen Release.

```bash
gzip -dc benchmarks/single-node/results/point-fence-diagnostic.patch.gz | git -C "$DIAGNOSTIC_CHECKOUT" apply
(cd "$DIAGNOSTIC_CHECKOUT" && cargo +1.98.0 build --locked --release -p anyseek --bin anyseek_server -j 4)
```

### Recovery matrix

| Case | Execution and checks |
| --- | --- |
| Same-version reopen | Confirm and verify C, then SIGKILL the owned process. Reopen the same root with the same binary. Check point versions, the group tombstone, original B/C receipts and that replaying B does not resurrect C's deletion. Read the untouched collection after reopening. |
| Independent backup | Take a native full-service backup at A and verify a copied archive file by file with SHA-256. Give only that archive to a fresh control root, call native `service-restores`, then boot the returned root. Check A's records and receipt and absence of B/C. Flip a byte in a second copy and require rejection while preserving the original archive. |
| PITR | Run the automatic archive cut probe below. It enrolls a base backup at A, publishes and verifies two authenticated WAL segments around atomic two-Record turns B and C, then replays to B. Check both B members and the original receipt, verify that turn C is excluded, and match Origence's paired `directory_sha256`, ordered turn readback, search, and isolation. The full-service benchmark separately verifies its ordinary operation witness on either side of its own backup. |
| Targeted process faults | Use the existing actual HTTP fault suite, the Release panic probe and the group WAL, checkpoint selection, reclamation and damaged-file regressions below. Each case uses fresh disposable data. |

The full-service snapshot checks a 1 GiB preflight before staging. Its estimate is serialized Catalog bytes plus each retained collection or backup's `checkpoint_bytes` and 4096 bytes per item. Record this estimate, the limit, HTTP outcome, physical archive bytes and query capacity separately. The stock baseline does not emit the estimated number of bytes, so that field is null for the pinned executable. Builds with diagnostics emit `service snapshot preflight payload_bytes=… limit_bytes=…`. [Baseline source](https://github.com/TheLudlows/anyseek/blob/74d48d92db27d4fa155ce38004ac079f3bf92835/anyseek/src/catalog/service_snapshot.rs#L339-L385)

```bash
CARGO_TARGET_DIR=target/fault-release cargo +1.98.0 build --locked --release -p anyseek \
  --features fault-injection --bin anyseek_server --example runtime_panic_probe
python3 scripts/record_service_smoke.py --server target/fault-release/release/anyseek_server --faults
python3 scripts/record_shutdown_smoke.py --server target/fault-release/release/anyseek_server
python3 scripts/record_reclamation_smoke.py --server target/fault-release/release/anyseek_server
python3 scripts/release_panic_smoke.py --probe target/fault-release/release/examples/runtime_panic_probe
for case in \
  record::group_write::tests::group_wal_process_exit_recovers_single_decision \
  record::anchor::tests::incremental_state_closure_survives_rejection_gc_and_reopen \
  record::anchor::tests::rejected_prepared_anchor_reclaims_only_unselected_objects \
  record::anchor::tests::multisegment_delete_and_corrupt_selected_object_fail_closed \
  record::output::tests::transport_output_waits_for_publication_and_cancellation_does_not_cancel_writer \
  record::output::tests::transport_output_rejects_failed_publication_and_old_permit_after_recovery; do
  cargo +1.98.0 test --locked -p anyseek --lib "$case" -- --exact
done
```

## Origence paired recovery

Use clean checkouts of Origence `8c04bb274facac69480621ec30461a4b27353cd5` and AnySeek `a7d317e9af432c983e45a5a1ef4756ba17c9575e`. Build the local archive tool together with the AnySeek service. Origence uses the `host` feature and a prebuilt repository fixture for workspace seeding and the stopped-pair `directory_sha256` proof. Both services bind loopback. [Current Origence recovery contract](https://github.com/TheLudlows/Origence/blob/8c04bb274facac69480621ec30461a4b27353cd5/docs/OPERATIONS.en.md#private-archive-and-paired-recovery)

```bash
(cd "$ORIGENCE_CHECKOUT" && cargo +1.98.0 build --locked --no-default-features \
  --features host --bin origence --example native_fixture)
(cd "$CANDIDATE_CHECKOUT" && cargo +1.98.0 build --locked --release -p anyseek \
  --bin anyseek_server --example local_archive_cut)

for variant in archived-c unarchived-c; do
  extra=()
  if [ "$variant" = unarchived-c ]; then extra=(--unarchived-c); fi
  python3 scripts/origence_archive_cut_smoke.py --automatic "${extra[@]}" \
    --origence-repo "$ORIGENCE_CHECKOUT" --origence-binary "$ORIGENCE_CHECKOUT/target/debug/origence" \
    --origence-fixture "$ORIGENCE_CHECKOUT/target/debug/examples/native_fixture" \
    --anyseek-binary "$CANDIDATE_CHECKOUT/target/release/anyseek_server" \
    --archive-tool "$CANDIDATE_CHECKOUT/target/release/examples/local_archive_cut" \
    --source-parent "$DATA_ROOT" --backup-parent "$BACKUP_ROOT" --restore-parent "$RESTORE_ROOT" \
    --require-independent-media --out "$META_DIR/origence-$variant"
done
```

The existing parents must be writable. Backup and restore must not share a backing disk with the source. Prefer a third disk for restore; a fresh restore directory on the backup disk is allowed. The runner refuses unverified backing media when `--require-independent-media` is set. For a same-filesystem smoke, omit the four media options and use an unused `--out` under an existing local scratch directory. In both cases the script creates its own fresh roots and renames only its stopped, disposable source root; it never unmounts media or touches the caller's existing data.

At A the probe stages the base backup, at B it stages the stopped Origence authority and AnySeek Catalog without the live partition, and at C it appends a distinguishable third turn. The archive chain must extend to C with an explicit checkpoint and stop at B without one. The retained base, B authority/Catalog, and authenticated WAL files alone must recover B in a fresh root. It verifies missing-segment rejection (and a wrong base with two windows), exact original receipt and bodies, ordered private turns, keyword and vector search, and workspace isolation. Current Origence retains original turns; deleting B's source event must return 403 and leave B readable.

Read `report.json` for both runs. Count the logical rehearsal as verified only with `status: "verified"`; count backing-media separation only when `independent_media_verified` is true. The paired RPO counts acknowledged fixture turns after B and the observed interval between the B and C receipts. The AnySeek-only archive gap is reported separately. RTO includes copying the staged inputs, verified replay, and service startup through the last HTTP assertion. Taking the source **path** offline is not physical loss, unmount, hard-power loss, or official exclusive NVMe acceptance. A physical-failure run requires an isolated host and separately unmounting the original device. The [historical Origence `d34804c` procedure](https://github.com/TheLudlows/anyseek/blob/a7d317e9af432c983e45a5a1ef4756ba17c9575e/benchmarks/single-node/README.md#origence-paired-recovery) used the old original-turn withdrawal contract; do not pass that checkout to the current probe.

## Shared-host acceptance results

The [structured report](results/shared-host-report.json) and [raw evidence](results/shared-host-evidence.tar.gz) retain the six target attempts, the equal-load pair and the exact harness bytes used for load measurement. Both engines ran in Docker Desktop on WSL2 with the server pinned to CPUs 0 and 1. The separate data, backup and recovery directories used one ext4 volume in the Docker VHDX on the host's Lexar ARES NVMe. Process-cold measurements retained the OS cache.

Each target has its actual confirmed count and final lexical and vector watermarks in the report. Both engines first returned HTTP 429 `busy` after acknowledging Record 1,025 and made further progress on original-ID retries. The 120-second observation limit is a load window.

| Hot target | Baseline confirmed | Candidate confirmed |
| ---: | ---: | ---: |
| 100,000 | 9,984 | 9,344 |
| 1,000,000 | 9,856 | 9,984 |
| 3,000,000 | 9,984 | 9,472 |

The paired workload confirmed 8,192 hot, 4,096 peer and 64 cold Records on both engines. Its mixed measurements use successful-request p99. The full report includes throughput, writer and delete outcomes, both index-watermark waits, sampled RSS and disk usage, and checkpoint overlap.

| Mixed phase and recovery | Baseline `74d48d9` | Candidate `8f1956f` |
| --- | ---: | ---: |
| Point p99 | 14.61 ms | 66.16 ms |
| Lexical p99 | 21.54 ms | 132.60 ms |
| Vector p99 | 32.16 ms | 219.29 ms |
| Filtered hybrid p99 | 32.86 ms | 207.59 ms |
| Filtered hybrid Busy | 0 / 1,024 | 358 / 1,024 |
| SIGKILL to verified C | 22.87 s | 22.18 s |
| Restore backup to verified A | 59.81 s | 64.25 s |

Both initial backup calls reached the HTTP deadline. Replaying the original Operation IDs returned the published A archives. Both copied archives restored into fresh roots and both damaged copies were rejected. The automatic Origence probe restored B from A, rejected the missing segment and a chain starting after A, and verified the group version, original receipt, `directory_sha256`, restored list, readback and withdrawal.

The same engine tree also passed the 11-job Linux and Windows matrix, including the Release panic probes. [Full engine acceptance](https://github.com/TheLudlows/anyseek/actions/runs/46176280199)

## Historical overlay smoke

The earlier Linux x86-64 overlay runner had a 16 GiB cgroup memory limit, a 4 vCPU quota, and server affinity on CPUs 0 and 1. The [dedicated-mode guard](results/media-guard.txt) rejected its storage. The [frozen Release run](results/overlay-report.json) confirmed 512 + 512 + 64 Records through actual HTTP. Its binary SHA-256 is `b09aa6a5ef012a3be8221c8ed9d6546c3843e0995c5b5eeb7af205d6c0bdebfc`.

| Check | Shared-runner observation |
| --- | --- |
| Read and maintenance | 128 queries overlapped the hot checkpoint and none overlapped the subsequent peer checkpoint. Across 128 mixed read requests, five point reads failed with 503 `recovery_required`. Thirteen search requests returned 429 Busy. See the [per-request trace](results/overlay-requests.jsonl.gz) and the controlled publication probe above. |
| Same-version reopen | Process-cold SIGKILL recovery checked C in 782 ms. |
| Independent backup | Backup A returned 200, and recovery from the copied archive into a fresh root verified A in 4,234 ms. Both roots used the same backing filesystem. The corrupt copy returned 503 `storage_error` with `unsupported payload segment`. |
| Snapshot budget | The frozen binary published a 17,454,518-byte archive. The [separate fault/diagnostic Release build](results/preflight-report.json) logged a 3,496,639-byte preflight estimate against a 1,073,741,824-byte limit, returned 200, and published 17,454,510 archive bytes. No preflight rejection or large-scale query capacity was measured. |
| PITR fixture | The [A/B/C fixture](results/pitr-fixture.json) records A's archive, B's two verified members and original receipt, and C's withdrawal and operation witness, captured before archive replay integration. |
| Targeted faults | The full HTTP fault suite, SIGTERM and reclamation smokes, three Release SIGABRT probes and four targeted library cases passed. [Command output](results/fault-cases.txt) |

[Origence `d34804c` evidence](results/origence-pinned.json) shows two archived turns and equal `directory_sha256` values before and after stopped paired restore. HTTP list, exact body and withdrawal passed on the recovered pair. Ordinary assets initially returned 200, then the worker logged `VERSION_OR_IDEMPOTENCY_CONFLICT` and the process exited with code 1 and `incompatible AnySeek retrieval collection`. Actual AnySeek Info exposes `max_candidates` and `max_journal_bytes` without the removed `max_records` field. The ordinary asset compatibility change uses its own Origence branch.
