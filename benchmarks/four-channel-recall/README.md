# Four-channel recall quality and cost

**English** · [简体中文](README.zh-CN.md)

This benchmark compares event time, lexical, exact vector, and one-hop relation recall through the public HTTP API. The default fixture reproduces the #224 pilot inputs with 200 synthetic records, eight operational intents, and 32 author-labeled relevance judgments. Its vectors, calendar, and graph are artificial. Use this fixture to check the API, evidence, and runner. Use a separately judged real corpus to evaluate user relevance.

## Run

```sh
python3 -B benchmarks/four-channel-recall/measure.py --validate-only
python3 -B benchmarks/four-channel-recall/test_measure.py
cargo build --locked --release -p anyseek --bin anyseek_server
python3 -B benchmarks/four-channel-recall/measure.py \
  --binary target/release/anyseek_server --binary-revision "$(git rev-parse HEAD)" \
  --out target/four-channel-paired
```

The native run needs Linux and `taskset`. Supply the full source SHA used to build the binary. The runner also records the executable SHA-256 and the runner and transport hashes. It starts a disposable loopback service with fresh local storage, ingests in slices, waits for the committed, lexical, and vector sequences to agree, and builds both certified projections. Use `--data-dir` for a fresh storage path on the filesystem under test. Use `--rounds 0` for quality only. The default 64 serial rounds produce 512 timed requests per route with the synthetic fixture.

To measure under a chosen concurrent client count, add `--load-rounds 64 --load-repeats 2 --clients 8`. Use `--cpus`, `--tokio-workers`, and `--rayon-workers` to match the target service. Defaults use two available server CPUs and two workers for each runtime. `--client-cpus` can place the driver on separate CPUs. The load phase runs a closed loop with one request in flight per client, warming each route before measuring separate homogeneous windows. Route order reverses between paired repeats. It records p50/p95/p99, completed successful requests per second, status and error-code counts, server CPU time and sampled process RSS. CPU deltas compare time per attempted request. RSS deltas compare sampled window peaks in the same warmed process and include retained memory. These are route-level resource effects, with process CPU tick and RSS sampling granularity.

## Read the evidence

- `metadata.json` records inputs, query configuration, CPU placement, binary identity and data path. `queries.jsonl.gz` holds observed status, latency, cut, ranked IDs and channel evidence per request. The output also retains the frozen corpus and qrels.
- `summary.json` includes per-intent status and error code, plus macro Recall, nDCG and MRR at the configured cutoff. Failed queries contribute an empty ranking. It counts unjudged hits per intent. The synthetic fixture treats unlisted records as distractors. For external inputs, unjudged hits receive zero gain and Recall uses judged positives as the denominator.
- Serial latency contrasts pair the same query and round under actual routes. They cover adding lexical or vector recall to time, adding a third channel, and adding relation to three channels. The ordinary lexical/vector to three-channel comparison includes route and fusion differences. The standalone relation API returns paths. The evaluator applies the common scope to seeds, declarations and members and orders the resulting member IDs for its quality control.
- Quality ablations mute one RRF contribution at a time in the four-channel route. Muted channels still execute. The resource phase compares actual execution routes. Failures remain in attempt percentiles and are counted separately from successful percentiles and valid matched pairs.

## Real relevance and target load

Use a frozen, authorized corpus representative of the deployment. Preserve source event times and independently verified relation facts. Freeze the common embedding model and extraction rule for the API's one positive analyzed term before judging. Pool retrieved candidate IDs, shuffle them, hide the route and rank, and have two reviewers assign 0–3 relevance grades independently. Record disagreement, adjudication, and coverage. Preserve unjudged status rather than assigning a judgment to a record that neither reviewer saw.

Pass `--dataset dataset.json` with format `anyseek-224-recall-external-v1`, `provenance`, `embedding_space_id`, `cutoff`, `records` and `queries`. See `corpus.jsonl.gz` and `queries-qrels.json` from a synthetic run for row shapes. Records use one scope value, `["live"]` or `["foreign"]`. Queries include a half-open window, one-hop selector, a single positive term, and the query embedding. `--validate-only` checks the input without starting a service.

To collect the blind review packet before assigning qrels, run the command above with `--dataset dataset.json --pool-only` and a fresh output directory. This mode executes the same native quality variants without timing phases, accepts queries without qrels, and writes the deduplicated, reproducibly shuffled `review-pool.json` only when all requests succeed. Give reviewers only this packet, not `queries.jsonl.gz`, which retains the original ranks and routes for audit. After adjudication, add `qrels` with at least one positive grade per query and run without `--pool-only`. Grade 0 identifies an assessed distractor. Check that `corpus_sha256`, `query_inputs_sha256`, and `request_manifest_sha256` match the review packet before comparing scores.

The [MIRACL quality inputs](../capacity/README.md) supply text judgments only. The [Origence pair fixtures](../single-node/README.md) cover synthetic archive and application behavior. A representative corpus with authorized business records, real event/relationship facts, and independent relevance judgments remains a separate input. Choose target data scale, request skew, concurrency, and storage for the deployment. The measured phases use a warm, read-only local collection and exact vector recall. A production traffic mix with writes or an arrival-rate target needs a corresponding load test.
