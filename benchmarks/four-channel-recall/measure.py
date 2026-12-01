#!/usr/bin/env python3
"""Four-channel recall evaluation through the native HTTP service."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import gzip
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import platform
import re
import statistics
import subprocess
import sys
import threading
import time

ROOT = Path(__file__).resolve().parent
BENCHMARKS = ROOT.parent
API = "/api/v1"
INDEX = f"{API}/index/recall224"
TENANT = "recall224"
DIMENSIONS = 64
DAYS = 86400000
START = 1735689600000
COMMON_FILTER = [{"StringSet": {"field": "scope", "filter": ["live"]}}]
WEIGHTS = {"time": "time_weight", "lexical": "keyword_weight",
           "vector": "vector_weight", "relation": "entity_weight"}
ROUTES = {
    "time": ("time",),
    "lexical": ("lexical",),
    "vector": ("vector",),
    "relation": ("relation",),
    "lexical_vector": ("lexical", "vector"),
    "time_lexical": ("time", "lexical"),
    "time_vector": ("time", "vector"),
    "three": ("time", "lexical", "vector"),
    "four": ("time", "lexical", "vector", "relation"),
}
CONTRASTS = {
    "lexical_added_to_time": ("time", "time_lexical"),
    "vector_added_to_time": ("time", "time_vector"),
    "lexical_added_to_time_vector": ("time_vector", "three"),
    "vector_added_to_time_lexical": ("time_lexical", "three"),
    "mixed_time_route_vs_ordinary_hybrid": ("lexical_vector", "three"),
    "relation_added_to_three": ("three", "four"),
}


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def parse_cpus(value):
    try:
        cpus = [int(cpu) for cpu in value.split(",")]
    except ValueError as error:
        raise argparse.ArgumentTypeError("use comma-separated Linux CPU IDs") from error
    if min(cpus) < 0 or len(set(cpus)) != len(cpus):
        raise argparse.ArgumentTypeError("CPU IDs must be distinct and nonnegative")
    return cpus


def fingerprint(value):
    return hashlib.sha256(canonical(value).encode("utf-8")).hexdigest()


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
                    encoding="utf-8")


def vector(index, key, central):
    """Deterministic synthetic geometry with no semantic model or qrel fitting."""
    digests = (hashlib.sha256(f"{key}-{half}".encode()).digest() for half in range(2))
    values = [round((byte - 127) / 4096, 6) for digest in digests for byte in digest]
    values[(index if central else index + 24) % DIMENSIONS] = 1
    assert len(values) == DIMENSIONS
    return values


def expand(fixture):
    assert fixture["format"] == "anyseek-224-recall-v1"
    assert 5 <= fixture["cutoff"] <= 32
    records, queries = [], []
    for i, case in enumerate(fixture["cases"]):
        name, term = case["id"], case["term"]
        assert term.isascii() and term.isalpha() and term.islower()
        assert set(case["docs"]) == set(case["qrels"]) == {"guide", "timeline", "semantic", "linked"}
        assert all(1 <= grade <= 3 for grade in case["qrels"].values())
        center = START + i * 4 * DAYS
        anchor = f"service:{name}"
        target = f"artifact:{name}"
        extra = f"unrelated:{name}"

        def add(role, passage, *, date=None, embedding=None, entities=None, edges=None, scope="live"):
            rid = f"{name}-{role}"
            doc = {"body": passage, "scope": [scope]}
            if embedding is not None:
                doc["vector"] = embedding
            if entities:
                doc["entity_ids"] = entities
            if edges:
                doc["relations"] = {"edges": [{"from": anchor, "to": end, "type": "investigates"} for end in edges]}
            row = {"record_id": rid, "expected": "Absent", "document": doc}
            if date:
                row["temporal"] = {"event_time_ms": date}
            records.append(row)
            return rid

        add("owner", "Service ownership entry in the operational catalog.",
            entities=[anchor], edges=[target, extra])
        for role, passage in case["docs"].items():
            date = center + 30000 if role == "timeline" else center - DAYS
            add(role, passage, date=date,
                embedding=vector(i, name + role, True) if role in ("guide", "semantic") else None,
                entities=[target] if role == "linked" else None)
        add("related-drill", fixture["wrong_scope"][1],
            date=center - DAYS, entities=[target])
        add("foreign", f"{term} " + fixture["wrong_scope"][0], date=center + 1,
            embedding=vector(i, name + "foreign", True), entities=[extra], scope="foreign")
        for n in range(18):
            if n < 6:
                passage = f"Standard {term} checklist, scheduling contacts, and on-call acknowledgment for other equipment."
            elif n < 12:
                passage = "Routine review of operating conditions, monitoring dashboards, and scheduled tests. No incident occurred."
            else:
                passage = "Shift handoff announces staffing changes and administrative tasks. No operational finding."
            key = f"{name}-distractor-{n:02}"
            add(f"distractor-{n:02}", passage,
                date=center + (n - 4) * 5000 if n >= 9 else center - 2 * DAYS,
                embedding=vector(i, key, n % 3 != 0))
        queries.append({
            "qid": name, "group": case["group"], "intent": case["intent"], "term": term,
            "vector": [int(axis == i) for axis in range(DIMENSIONS)],
            "time": {"from_ms": center, "to_ms": center + 120000},
            "entity": {"anchor": anchor, "kind": "investigates", "direction": "out", "visit_limit": 64},
            "qrels": {f"{name}-{role}": grade for role, grade in case["qrels"].items()},
        })
    return records, queries


def validate_dataset(records, queries, *, require_qrels=True):
    ids = {row["record_id"] for row in records}
    assert len(queries) == len({q["qid"] for q in queries}) and queries
    assert len(records) == len(ids)
    dimensions = len(queries[0]["vector"])
    assert 1 <= dimensions <= 4096
    assert all(row["document"]["scope"] in (["live"], ["foreign"]) for row in records)
    eligible = {row["record_id"] for row in records if row["document"]["scope"] == ["live"]}
    for q in queries:
        qid = q["qid"]
        qrels = q.get("qrels", {})
        assert isinstance(qrels, dict) and qrels.keys() <= eligible, (qid, "qrels or scope")
        assert all(type(grade) is int and 0 <= grade <= 3 for grade in qrels.values()), (qid, "grade")
        assert not require_qrels or any(qrels.values()), (qid, "positive qrel required for scoring")
        assert len(q["vector"]) == dimensions and any(q["vector"]) and all(map(math.isfinite, q["vector"])), (qid, "vector")
        assert q["time"]["from_ms"] < q["time"]["to_ms"], (qid, "time window")
    for row in records:
        vec = row["document"].get("vector")
        assert row["expected"] == "Absent"
        assert vec is None or (len(vec) == dimensions and any(vec) and all(map(math.isfinite, vec)))
    return dimensions


def review_pool(rows, queries, docs, corpus_sha256):
    """Show document text, never retrieval scores, ranks, or route provenance."""
    ids_by_query = {q["qid"]: set() for q in queries}
    for row in rows:
        ids_by_query[row["qid"]].update(row["ids"])
    return [{
        "qid": q["qid"],
        "intent": q["intent"],
        "candidates": [
            {"record_id": rid, "body": docs[rid]["body"]}
            for rid in sorted(ids_by_query[q["qid"]],
                              key=lambda rid: (fingerprint([corpus_sha256, q["qid"], rid]), rid))
        ],
    } for q in queries]


def request(q, mode, cutoff):
    if mode == "relation":
        return INDEX + "/entity/query", q["entity"]
    body = {"fields": ["body"], "length": cutoff, "filter": COMMON_FILTER}
    if mode == "time":
        return INDEX + "/event-time/query", dict(body, temporal={"event": q["time"]})
    lanes = ROUTES["four"] if mode.startswith("mute_") else ROUTES[mode]
    if "lexical" in lanes:
        body["query"] = q["term"]
    if "vector" in lanes:
        body.update(query_vector=q["vector"], all=True)
    if "time" in lanes:
        body["recall"] = {"time": q["time"]}
    if "relation" in lanes:
        body["recall"]["entity"] = q["entity"]
    if mode.startswith("mute_"):
        body["rrf"] = {WEIGHTS[mode.removeprefix("mute_")]: 0}
    return INDEX + "/query", body


def metrics(qrels, ids, cutoff):
    grade_sum = lambda grades: sum((2**grade - 1) / math.log2(rank + 2)
                                   for rank, grade in enumerate(grades))
    expected = grade_sum(sorted(qrels.values(), reverse=True)[:cutoff])
    seen = [qrels.get(rid, 0) for rid in ids[:cutoff]]
    return {
        f"recall@{cutoff}": sum(grade > 0 for grade in seen) / sum(grade > 0 for grade in qrels.values()),
        f"ndcg@{cutoff}": grade_sum(seen) / expected,
        f"mrr@{cutoff}": next((1 / (rank + 1) for rank, grade in enumerate(seen) if grade), 0.0),
    }


def percentile(values):
    if not values:
        return None
    ordered = sorted(values)
    return {f"p{p}": ordered[math.ceil(len(ordered) * p / 100) - 1] for p in (50, 95, 99)}


def request_totals(rows):
    good = [row["elapsed_ms"] for row in rows if row["ok"]]
    return {
        "attempts": len(rows), "successes": len(good),
        "status_counts": dict(Counter(row["status"] for row in rows)),
        "error_code_counts": dict(Counter(row["error_code"] for row in rows if not row["ok"])),
        "failed_rate": 1 - len(good) / len(rows),
        "all_attempt_ms": percentile([row["elapsed_ms"] for row in rows]),
        "successful_ms": percentile(good),
    }


def summarize(rows, queries, cutoff):
    qrels = {q["qid"]: q["qrels"] for q in queries}
    quality, timings = {}, {}
    for mode in sorted({row["mode"] for row in rows}):
        selected = [row for row in rows if row["mode"] == mode]
        judged = [row for row in selected if row["phase"] == "quality"]
        measured = [row for row in selected if row["phase"] == "timed"]
        assert len(judged) == len(queries)
        graded = [metrics(qrels[row["qid"]], row["ids"] if row["ok"] else [], cutoff) for row in judged]
        quality[mode] = {
            "queries": len(judged),
            "failed": sum(not row["ok"] for row in judged),
            "empty_success": sum(row["ok"] and not row["ids"] for row in judged),
            "macro": {key: statistics.mean(row[key] for row in graded) for key in graded[0]},
            "per_intent": {
                row["qid"]: dict(values, status=row["status"], error_code=row["error_code"],
                                 unjudged_hits=sum(rid not in qrels[row["qid"]] for rid in row["ids"]))
                for row, values in zip(judged, graded)
            },
        }
        if measured:
            timings[mode] = request_totals(measured)
    pairs = {}
    measured = {(row["round"], row["qid"], row["mode"]): row
                for row in rows if row["phase"] == "timed"}
    for label, (left, right) in CONTRASTS.items():
        deltas, failures = [], 0
        for (block, qid, mode), first in measured.items():
            if mode != left:
                continue
            second = measured[block, qid, right]
            if first["ok"] and second["ok"]:
                deltas.append(second["elapsed_ms"] - first["elapsed_ms"])
            else:
                failures += 1
        if deltas or failures:
            pairs[label] = {"before": left, "after": right, "matched_successes": len(deltas),
                            "failed_pairs": failures, "paired_delta_ms": percentile(deltas)}
    return quality, timings, pairs


def wait_cut(server, cut):
    until = time.monotonic() + 30
    while True:
        response, _ = server.call("GET", INDEX + "/ingest")
        assert not response.get("index_error") and not response.get("recovery_required"), response
        if all(response.get(key) == cut for key in ("committed_seq", "lexical_seq", "vector_seq")):
            return
        if time.monotonic() >= until:
            raise TimeoutError(response)
        time.sleep(.02)


def populate(server, records, dimensions, embedding_space, oid, master):
    epoch = int(time.time() // 86400)
    config = {
        "index_name": "recall224", "tokenizer": "TantivySimpleV1",
        "vector": {"dimensions": dimensions, "precision": "F32", "metric": "Cosine", "quantization": "None"},
        "schema": [
            {"field": "body", "field_type": "Text", "store": True, "index_lexical": True},
            {"field": "vector", "field_type": "Json", "index_vector": True},
            {"field": "scope", "field_type": "StringSet", "filterable": True},
            {"field": "entity_ids", "field_type": "StringSet", "store": True},
            {"field": "relations", "field_type": "Json", "store": True},
        ],
    }
    server.call("POST", API + "/index", {
        "operation_id": oid(epoch, "recall-create"), "collection_id": "recall224",
        "embedding_space_id": embedding_space, "config": config,
    })
    for start in range(0, len(records), 24):
        batch = [dict(row, operation_id=oid(epoch, "recall-" + row["record_id"]))
                 for row in records[start:start + 24]]
        response, _ = server.call("POST", INDEX + "/batch", {"writes": batch})
        receipts = response["results"]
        assert len(receipts) == len(batch) and all(x["code"] == "applied" for x in receipts), response
        expected_seq = list(range(start + 1, start + len(batch) + 1))
        assert [x["receipt"]["seq"] for x in receipts] == expected_seq, response
        assert [x["receipt"]["record_id"] for x in receipts] == [row["record_id"] for row in batch], response
        committed = start + len(batch)
        if committed % 96 == 0 and committed < len(records):
            # Keep setup below the active tail cap and outside the measured phase.
            wait_cut(server, committed)
            response, _ = server.call("PATCH", INDEX)
            assert response["indexed_seq"] == committed, response
    cut = len(records)
    wait_cut(server, cut)
    # Both are service-admin endpoints and require that the tenant header be absent.
    server.tenant = None
    try:
        for projection in ("event-time", "entity"):
            response, _ = server.call("POST", f"{API}/{projection}-checkpoints",
                                      {"tenant_id": TENANT, "collection_id": "recall224"}, key=master)
            assert response["indexed_seq"] == cut, response
    finally:
        server.tenant = TENANT
    return cut


def sample(server, q, mode, phase, block, cut, cutoff, docs):
    path, body = request(q, mode, cutoff)
    started = time.perf_counter()
    problem = None
    try:
        response, elapsed = server.call("POST", path, body, allowed=tuple(range(200, 600)))
        status = server.last_status
    except (json.JSONDecodeError, UnicodeError) as error:
        status = server.last_status or 0
        elapsed, response = (time.perf_counter() - started) * 1000, {"error": repr(error)}
        problem = "invalid_json"
    except (OSError, http.client.HTTPException) as error:
        status, elapsed, response = 0, (time.perf_counter() - started) * 1000, {"error": repr(error)}
    ids, evidence = [], []
    if status == 200 and not problem:
        if response.get("visible_seq") != cut:
            problem = "cut_mismatch"
        elif mode == "relation":
            # The standalone endpoint has no metadata filter or Top-K fields.
            # Apply the shared scope to the complete returned paths before ranking members.
            def in_scope(entry):
                return docs[entry["record_id"]]["scope"] == ["live"]

            if any(map(in_scope, response["seeds"])):
                members = {member["record_id"] for neighbor in response["neighbors"]
                           if any(map(in_scope, neighbor["declarations"]))
                           for member in neighbor["members"] if in_scope(member)}
                ids = sorted(members)[:cutoff]
        else:
            hits = response["hits"]
            ids = [hit["record_id"] if mode == "time" else hit["record"]["record_id"] for hit in hits]
            evidence = [hit.get("channels", []) for hit in hits]
            if len(ids) != len(set(ids)) or len(ids) > cutoff or any(
                    rid not in docs or docs[rid]["scope"] != ["live"] for rid in ids):
                problem = "invalid_candidates"
    error = response if status != 200 or problem else None
    code = problem
    if error is not None and code is None:
        detail = error.get("error")
        code = error.get("code") or (detail.get("code") if isinstance(detail, dict) else None)
        if not code:
            code = "transport_error" if status == 0 else "http_error"
    return {"phase": phase, "round": block, "qid": q["qid"], "mode": mode, "path": path,
            "status": status, "ok": status == 200 and problem is None, "problem": problem,
            "error": error, "error_code": code,
            "elapsed_ms": elapsed, "visible_seq": response.get("visible_seq"),
            "ids": ids, "channels": evidence}


def rss_kib(pid):
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1])
    raise RuntimeError(f"RSS unavailable for PID {pid}")


def route_load(query, queries, rounds, repeats, clients, pid, cpu, output):
    """Run homogeneous windows over the same intents with a fixed closed-loop client count."""
    modes = list(ROUTES)
    windows, responses, invalid = [], [], []
    plans = [(block, q) for block in range(rounds) for q in queries]

    with ThreadPoolExecutor(max_workers=clients) as pool:
        for trial in range(repeats):
            offset = trial // 2 % len(modes)
            order = modes[offset:] + modes[:offset]
            if trial % 2:
                order.reverse()
            for mode in order:
                # Start all workers on warmed connections before opening the resource window.
                ready = threading.Barrier(clients + 1, timeout=180)
                start = threading.Event()

                def worker(client):
                    try:
                        warm = query(queries[client % len(queries)], mode, "load_warmup", trial)
                    except BaseException:
                        ready.abort()
                        raise
                    ready.wait()
                    start.wait()
                    return warm, [query(q, mode, "load", block) for block, q in plans[client::clients]]

                workers = [pool.submit(worker, client) for client in range(clients)]
                done = threading.Event()

                def poll_rss():
                    while not done.wait(.1):
                        rss.append((time.perf_counter() - started, rss_kib(pid)))

                sampler = threading.Thread(target=poll_rss)
                try:
                    ready.wait()
                    started = time.perf_counter()
                    cpu_before = cpu(pid)
                    rss = [(0.0, rss_kib(pid))]
                    sampler.start()
                    start.set()
                    results = [worker.result() for worker in workers]
                    wall_s = time.perf_counter() - started
                    cpu_s = cpu(pid) - cpu_before
                finally:
                    done.set()
                    start.set()
                    if sampler.ident is not None:
                        sampler.join()
                rss.append((wall_s, rss_kib(pid)))
                measured = [row for _, client_rows in results for row in client_rows]
                for row in [warm for warm, _ in results] + measured:
                    row["trial"] = trial
                    output.write(canonical(row) + "\n")
                    if row["problem"]:
                        invalid.append(row)
                responses.extend(measured)
                totals = request_totals(measured)
                windows.append(dict(
                    totals, mode=mode, trial=trial, clients=clients, wall_s=wall_s,
                    throughput_per_s=totals["successes"] / wall_s, server_cpu_s=cpu_s,
                    server_cpu_ms_per_attempt=cpu_s * 1000 / len(measured),
                    rss_before_kib=rss[0][1], rss_peak_kib=max(value for _, value in rss),
                    rss_samples=[{"elapsed_s": elapsed, "rss_kib": value} for elapsed, value in rss],
                ))
    paired_resources = {}
    by_key = {(window["trial"], window["mode"]): window for window in windows}
    for label, (before, after) in CONTRASTS.items():
        pairs = [(by_key[trial, before], by_key[trial, after]) for trial in range(repeats)]
        paired_resources[label] = [
            {
                "trial": trial,
                "cpu_ms_per_attempt_delta": right["server_cpu_ms_per_attempt"] - left["server_cpu_ms_per_attempt"],
                "sampled_peak_rss_kib_delta": right["rss_peak_kib"] - left["rss_peak_kib"],
            }
            for trial, (left, right) in enumerate(pairs)
        ]
    return {
        "by_route": {mode: request_totals([row for row in responses if row["mode"] == mode]) for mode in modes},
        "windows": windows, "route_window_resource_deltas": paired_resources,
    }, invalid


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    inputs = parser.add_mutually_exclusive_group()
    inputs.add_argument("--fixture", type=Path)
    inputs.add_argument("--dataset", type=Path, help="frozen Record rows and query intents")
    parser.add_argument("--pool-only", action="store_true",
                        help="collect blind review candidates for --dataset without qrels or timing")
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--binary-revision", help="full source commit used to build the supplied binary")
    parser.add_argument("--out", type=Path)
    parser.add_argument("--data-dir", type=Path, help="fresh DB path, default OUT/db")
    parser.add_argument("--cpus", type=parse_cpus, help="server CPU IDs, default first two available")
    parser.add_argument("--client-cpus", type=parse_cpus, help="optional client CPU IDs")
    parser.add_argument("--tokio-workers", type=int, default=2)
    parser.add_argument("--rayon-workers", type=int, default=2)
    parser.add_argument("--warmup", type=int, default=3)
    parser.add_argument("--rounds", type=int, default=64, help="serial paired rounds; 0 skips serial timing")
    parser.add_argument("--load-rounds", type=int, default=0, help="rounds per route in each concurrent load window")
    parser.add_argument("--load-repeats", type=int, default=2, help="repetitions of concurrent route windows")
    parser.add_argument("--clients", type=int, default=4, help="closed-loop clients in each concurrent window")
    parser.add_argument("--validate-only", action="store_true", help="No process, network, or timing")
    a = parser.parse_args()
    if a.pool_only:
        if not a.dataset or a.load_rounds:
            parser.error("--pool-only requires --dataset and does not support concurrent load")
        a.rounds = a.warmup = 0
    source = json.loads((a.dataset or a.fixture or ROOT / "fixture.json").read_text(encoding="utf-8"))
    if a.dataset:
        records, queries = source["records"], source["queries"]
        embedding_space = source["embedding_space_id"]
        assert source["format"] == "anyseek-224-recall-external-v1" and embedding_space
    else:
        records, queries = expand(source)
        embedding_space = "manual-operational-geometry-v1"
    dimensions = validate_dataset(records, queries, require_qrels=not a.pool_only)
    cutoff = source["cutoff"]
    assert 5 <= cutoff <= 32
    modes = list(ROUTES)
    quality_modes = modes + [f"mute_{lane}" for lane in WEIGHTS]
    metadata = {
        "evaluation": source["provenance"], "fixture_sha256": fingerprint(source),
        "input_kind": "external" if a.dataset else "synthetic",
        "pool_only": a.pool_only,
        "runner_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "corpus_sha256": fingerprint(records), "queries_qrels_sha256": fingerprint(queries),
        "query_inputs_sha256": fingerprint([{k: v for k, v in q.items() if k != "qrels"} for q in queries]),
        "documents": len(records), "queries": len(queries), "cutoff": cutoff, "dimensions": dimensions,
        "positive_labels": sum(grade > 0 for q in queries for grade in q.get("qrels", {}).values()),
        "embedding_space_id": embedding_space,
        "request_manifest_sha256": fingerprint([request(q, mode, cutoff) for q in queries for mode in quality_modes]),
        "quality_modes": quality_modes, "timed_modes": [] if a.pool_only else modes,
    }
    if a.validate_only:
        print(json.dumps(metadata, ensure_ascii=False, indent=2))
        return
    if platform.system() != "Linux":
        parser.error("running the native HTTP benchmark requires Linux")
    if not (a.binary and a.out) or not re.fullmatch("[a-f0-9]{40}", a.binary_revision or ""):
        parser.error("provide --binary, --out and the full source SHA in --binary-revision")
    if min(a.rounds, a.warmup, a.load_rounds) < 0 or min(
            a.clients, a.load_repeats, a.tokio_workers, a.rayon_workers) <= 0:
        parser.error("round counts must be nonnegative and repetitions, clients and workers positive")
    if a.load_rounds and a.clients > len(queries) * a.load_rounds:
        parser.error("concurrent windows must have at least one query per client")
    binary, out = a.binary.resolve(), a.out.resolve()
    data = a.data_dir.resolve() if a.data_dir else out / "db"
    if data.exists():
        parser.error("data directory must be fresh")
    available = os.sched_getaffinity(0)
    cpus = a.cpus or sorted(available)[:2]
    if not set(cpus).union(a.client_cpus or []) <= available:
        parser.error("provide server and client CPUs available to this Linux process")
    if a.client_cpus:
        os.sched_setaffinity(0, a.client_cpus)
    sys.path.insert(0, str(BENCHMARKS))
    from shared_record_http import LocalServer, MASTER, cpu, oid

    class RecallServer(LocalServer):
        tenant = TENANT
        log_filter = "warn"
        tokio_workers = a.tokio_workers
        rayon_workers = a.rayon_workers

    out.mkdir(parents=True, exist_ok=False)
    data.parent.mkdir(parents=True, exist_ok=True)
    runner_head = subprocess.run(["git", "-C", str(BENCHMARKS.parent), "rev-parse", "HEAD"],
                                 text=True, capture_output=True)
    metadata.update(binary_revision=a.binary_revision, runner_head=runner_head.stdout.strip() or None,
                    transport_sha256=hashlib.sha256((BENCHMARKS / "shared_record_http.py").read_bytes()).hexdigest(),
                    kernel=platform.platform(), hostname=platform.node(),
                    server_cpus=cpus, client_cpus=sorted(os.sched_getaffinity(0)),
                    tokio_workers=a.tokio_workers, rayon_workers=a.rayon_workers, clients=a.clients,
                    load_rounds=a.load_rounds, load_repeats=a.load_repeats,
                    rounds=a.rounds, warmup=a.warmup, data_dir=str(data))
    with binary.open("rb") as stream:
        metadata["binary_sha256"] = hashlib.file_digest(stream, "sha256").hexdigest()
    write_json(out / "metadata.json", metadata)
    write_json(out / "queries-qrels.json", queries)
    with gzip.open(out / "corpus.jsonl.gz", "wt", encoding="utf-8") as output:
        for row in records:
            output.write(canonical(row) + "\n")
    docs = {row["record_id"]: row["document"] for row in records}
    server = RecallServer(binary, data, out / "server.log", cpus)
    rows = []
    try:
        cut = populate(server, records, dimensions, embedding_space, oid, MASTER)
        def query(q, mode, phase, block):
            return sample(server, q, mode, phase, block, cut, cutoff, docs)

        load, load_invalid = None, []
        with gzip.open(out / "queries.jsonl.gz", "wt", encoding="utf-8") as output:
            for phase, count, variants in (
                    ("quality", 1, quality_modes), ("warmup", a.warmup if a.rounds else 0, modes),
                    ("timed", a.rounds, modes)):
                for block in range(count):
                    for position, q in enumerate(queries):
                        offset = (block + position) % len(variants)
                        for mode in variants[offset:] + variants[:offset]:
                            row = query(q, mode, phase, block)
                            output.write(canonical(row) + "\n")
                            rows.append(row)
            if a.load_rounds:
                load, load_invalid = route_load(query, queries, a.load_rounds, a.load_repeats,
                                                a.clients, server.proc_pid, cpu, output)
        if a.pool_only:
            failures = sum(not row["ok"] for row in rows)
            if failures:
                print(f"{failures}/{len(rows)} pool requests failed; no review packet written",
                      file=sys.stderr)
                raise SystemExit(1)
            packet = review_pool(rows, queries, docs, metadata["corpus_sha256"])
            write_json(out / "review-pool.json", {
                "corpus_sha256": metadata["corpus_sha256"],
                "query_inputs_sha256": metadata["query_inputs_sha256"],
                "request_manifest_sha256": metadata["request_manifest_sha256"],
                "queries": packet,
            })
            print(f"{len(rows)} successful pool requests; cut {cut}; "
                  f"{sum(len(q['candidates']) for q in packet)} review candidates")
            return
        quality, latencies, deltas = summarize(rows, queries, cutoff)
        qrels = {q["qid"]: q["qrels"] for q in queries}
        positive_evidence = Counter(
            explanation["channel"]
            for row in rows if row["phase"] == "quality" and row["mode"] == "four" and row["ok"]
            for rid, explanations in zip(row["ids"], row["channels"]) if qrels[row["qid"]].get(rid, 0) > 0
            for explanation in explanations
        )
        reference = quality["four"]["macro"]
        ablations = {mode: {key: reference[key] - values["macro"][key] for key in reference}
                     for mode, values in quality.items() if mode.startswith("mute_")}
        write_json(out / "summary.json", {"visible_seq": cut, "quality": quality, "latency_ms": latencies,
                                         "concurrent_load": load,
                                         "four_channel_evidence_on_relevant_hits": dict(positive_evidence),
                                         "full_minus_quality_ablation": ablations, "paired_end_to_end_ms": deltas})
        invalid = [row for row in rows if row["problem"]] + load_invalid
        quality_failures = sum(value["failed"] for value in quality.values())
        load_attempts = sum(row["attempts"] for row in load["windows"]) if load else 0
        print(f"{len(rows)} serial and {load_attempts} concurrent attempts; cut {cut}; "
              f"quality failures {quality_failures}; invalid {len(invalid)}", flush=True)
        if quality_failures or invalid:
            raise SystemExit(1)
    finally:
        server.close()


if __name__ == "__main__":
    main()
