#!/usr/bin/env python3
"""Replay a fixed HTTP arrival schedule over the same restored #229 snapshot."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import dataclass
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
from tempfile import TemporaryDirectory
import threading
import time

import measure as m


COUNTS = {"hot": 8192, "peer": 4096, "cold": 64}
POLL_S = .25
PHASE = "mixed"
MAINTENANCE = re.compile(r"record_maintenance phase=|worker_(started|finished)|I/O admission exhausted")
QUERY_READBACK = re.compile(r"record_query_readback request_id=(\S+) path=(\S+)(?: reason=(\S+))?")
QUERY_BUSY = re.compile(r"record_query_busy request_id=(\S+) phase=(\S+)")
RESOURCE_BUSY = re.compile(r"resource budget exhausted: class=(collection|global)\b")
ATTRIBUTION = re.compile(r"\brecord_(checkpoint|maintenance|query(?:_dispatch)?)_attribution (.+)$")
QUERY_TIMING_FIELDS = ("worker_queue_us", "capture_wait_us", "capture_hold_us", "score_join_us", "resolve_candidates_us")
CLOCK_TOLERANCE_NS = 2_000_000


@dataclass(frozen=True)
class Request:
    at: float
    key: str
    group: str
    operation: str
    method: str
    path: str
    body: dict | None = None
    ordinal: int | None = None


def reader_request(collection, i, at, index):
    endpoint = m.path_for(collection)
    operation = "hybrid" if collection == "peer" else ("hybrid", "point", "hybrid", "lexical", "hybrid", "vector", "hybrid")[i % 7]
    args = (at, f"{collection}-{i}", collection, f"{collection}.{operation}")
    if operation == "point":
        return Request(*args, "GET", f"{endpoint}/doc/r{index:09d}", ordinal=index)
    query = {"length": m.TOP_K, "fields": ["body", "bucket"]}
    if operation != "vector":
        query["query"] = f"topic{index % 32:02d}"
    if operation != "lexical":
        query["query_vector"] = m.vector(index)
    if operation == "hybrid":
        bucket = index // 32 % 8
        query["filter"] = [{"Int": {"field": "bucket", "filter": {"start": bucket, "end": bucket + 1}}}]
    return Request(*args, "POST", endpoint + "/query", query, index)


def workload(seconds, hot_hz, peer_hz, writes_hz, epoch, rebuild, group_write_mode):
    plan = []
    for collection, hz, bound in (("hot", hot_hz, 7680), ("peer", peer_hz, COUNTS["peer"])):
        for i in range(seconds * hz):
            plan.append(reader_request(collection, i, i / hz, (i * 53 + 97) % bound))
    endpoint = m.path_for("hot")
    for i in range(seconds * writes_hz):
        group = f"mixed224-group-{i:04d}"
        records = [{"record_id": f"{group}-{j}", "document": m.document(10000 + i * 2 + j)} for j in range(2)]
        if group_write_mode == "group":
            route = "/group/replace"
            operation = "hot.group_replace"
            body = {"group_id": group, "operation_id": m.oid(epoch, group),
                    "expected_group_version": 0, "records": records}
        else:
            route = "/batch"
            operation = "hot.batch_create"
            body = {"writes": [dict(record, operation_id=m.oid(epoch, record["record_id"]), expected="Absent")
                               for record in records]}
        plan.extend([
            Request((i + .25) / writes_hz, f"create-group-{i}", "group", operation, "POST", endpoint + route, body),
            Request((i + .50) / writes_hz, f"append-{i}", "append", "hot.append", "POST", endpoint + "/batch",
                    {"writes": [{"record_id": f"mixed224-add-{i:04d}", "operation_id": m.oid(epoch, f"append-{i}"),
                                  "expected": "Absent", "document": m.document(12000 + i)}]}),
            Request((i + .75) / writes_hz, f"delete-{i}", "delete", "hot.delete", "POST", endpoint + "/batch",
                    {"writes": [{"record_id": f"r{7680 + i:09d}", "operation_id": m.oid(epoch, f"delete-{i}"),
                                 "expected": {"Match": 1}, "document": None}]}),
        ])
    assert seconds * writes_hz <= COUNTS["hot"] - 7680
    if rebuild:
        plan.append(Request(.75, "peer-rebuild", "maintenance", "peer.checkpoint", "PATCH", m.path_for("peer")))
    return sorted(plan, key=lambda request: (request.at, request.key))


class Evidence(m.Evidence):
    def __init__(self, out, raw):
        super().__init__(out, raw)
        self.context = threading.local()

    def event(self, **entry):
        request = getattr(self.context, "request", None)
        if request is not None:
            entry["request_id"] = request.key
            entry["scheduled_s"] = self.context.release
            if entry.get("status") is not None:
                entry["response_request_id"] = self.context.server.last_request_id
        super().event(**entry)


def validate(request, response, row):
    if not row["success"]:
        return
    name = request.operation.split(".")[1]
    if name == "point":
        i = request.ordinal
        assert (response["record_id"], response["version"], response["document"]) == (f"r{i:09d}", 1, m.document(i))
    elif name == "lexical":
        assert any(h["record"]["document"]["body"].startswith(request.body["query"] + " ") for h in response["hits"])
    elif name == "hybrid":
        bucket = request.body["filter"][0]["Int"]["filter"]["start"]
        assert response["hits"] and all(h["record"]["document"]["bucket"] == bucket for h in response["hits"])
    elif name == "vector":
        assert response["hits"]
    elif name == "group_replace":
        receipt = response["receipt"]
        assert response["atomic"] and receipt["group_id"] == request.body["group_id"]
        assert (receipt["group_version"], receipt["record_count"]) == (1, 2)
    elif name in ("append", "delete", "batch_create"):
        expected_items = request.body["writes"]
        for item, expected in zip(response["results"], expected_items, strict=True):
            assert item["operation_id"] == expected["operation_id"]
            assert item["receipt"]["record_id"] == expected["record_id"]
            assert item["receipt"]["version"] == (2 if name == "delete" else 1)
    elif name == "checkpoint":
        assert response["indexed_seq"] == COUNTS["peer"], response


def send(evidence, server, request, arrival):
    evidence.context.request = request
    evidence.context.release = arrival - evidence.origin
    evidence.context.server = server
    detail = request.group not in ("hot", "peer")
    response, row = evidence.call(server, PHASE, request.operation, request.method, request.path, request.body, detail=detail)
    assert row["status"] not in {400, 404, 409}, (request.key, response)
    validate(request, response, row)


def progress(evidence, server, until):
    deadline = time.perf_counter()
    while not until.is_set():
        evidence.call(server, "progress", "hot", "GET", m.path_for("hot") + "/ingest", detail=True)
        deadline += POLL_S
        until.wait(max(0, deadline - time.perf_counter()))


def monitor(log, evidence, phases, stop):
    with log.open(encoding="utf-8", errors="replace") as stream:
        while True:
            for line in stream:
                if MAINTENANCE.search(line):
                    phases.append({"observed_s": time.perf_counter() - evidence.origin, "line": line.strip()})
            if stop.wait(.01):
                return


def p99(values):
    values = sorted(values)
    return round(values[math.ceil(len(values) * .99) - 1], 2) if values else None


def distribution(rows):
    success = [row for row in rows if row["success"]]
    verdicts = Counter(str(row["status"]) for row in rows)
    return {"requests": len(rows), "success": len(success), "statuses": dict(verdicts),
            "http_429": verdicts["429"], "statuses_and_error": dict(Counter(f'{r["status"]}:{r.get("error_code")}' for r in rows if not r["success"])),
            "busy_responses": sum(r["busy"] for r in rows), "busy_items": sum(r["busy_items"] for r in rows),
            "all_p99_ms": p99(r["http_ms"] for r in rows), "success_p99_ms": p99(r["http_ms"] for r in success),
            "dispatch_lag_p99_ms": p99(1000 * (r["start_s"] - r["scheduled_s"]) for r in rows),
            "ok_within_100ms": sum(r["http_ms"] <= 100 for r in success),
            "scheduled_ok_within_100ms": sum(r["end_s"] - r["scheduled_s"] <= .1 for r in success)}


def utc_anchor():
    before = time.perf_counter_ns()
    wall = time.time_ns()
    after = time.perf_counter_ns()
    return wall - (before + after) // 2, (after - before + 1) // 2


def checkpoint_attribution(log, mixed, origin_s, before, after):
    # The logger deliberately omits timestamps. Each worker records its own
    # boundaries; do not use when the polling thread happened to see the line.
    shifts = abs(after[0] - before[0]) + before[1] + after[1]
    origin_unix_us = (round(origin_s * 1_000_000_000) + before[0]) / 1_000
    checkpoints = []
    maintenance = []
    timings = {}
    with log.open(encoding="utf-8", errors="replace") as stream:
        for line in stream:
            if not (match := ATTRIBUTION.search(line.rstrip())):
                continue
            pairs = dict(field.split("=", 1) for field in match[2].split())
            if match[1] in ("query", "query_dispatch"):
                query_id = pairs.pop("request_id")
                timings.setdefault(query_id, {}).update((k, int(v)) for k, v in pairs.items())
            else:
                target = checkpoints if match[1] == "checkpoint" else maintenance
                target.append({k: v if k == "phase" else int(v) if v != "unavailable" else None
                               for k, v in pairs.items()})
    # Identify the peer's full build using its actual PATCH interval and fixed
    # cut. Automatic or startup work at another time must not be counted.
    control = mixed.get("peer.checkpoint", [])
    if shifts <= CLOCK_TOLERANCE_NS:
        for event in checkpoints + maintenance:
            begin_us = event["begin_unix_us"]
            end_us = event["end_unix_us"]
            event["interval_s"] = [(bound - origin_unix_us) / 1_000_000 for bound in (begin_us, end_us)]
            start, end = event["interval_s"]
            event["peer_patch_overlap"] = (event["seq"] == COUNTS["peer"] and start <= end
                    and any(row["start_s"] <= start and end <= row["end_s"] for row in control))
    peer_phases = [e["interval_s"] for e in checkpoints if e.get("peer_patch_overlap")]
    peer_lock_phases = [(e["phase"], *e["interval_s"]) for e in maintenance
                        if e.get("peer_patch_overlap") and e["phase"].endswith("_locked")]
    def query_example(row, timing):
        begin_us = timing.get("begin_unix_us") if timing else None
        start = (begin_us - origin_unix_us) / 1_000_000 if (
            begin_us is not None and shifts <= CLOCK_TOLERANCE_NS) else None
        wait_us = timing.get("capture_wait_us") if timing else None
        wait_end = start + wait_us / 1_000_000 if start is not None and wait_us is not None else None
        watched_locks = peer_lock_phases if row["operation"].startswith("peer.") else []
        return {
            "request_id": row["request_id"], "response_request_id": row.get("response_request_id"),
            "http_ms": row["http_ms"], "status": row["status"], "engine_start_s": start,
            "engine_timing_us": {k: timing[k] for k in QUERY_TIMING_FIELDS if k in timing} if timing else None,
            "peer_encoding_overlap": (any(row["start_s"] < end and begin < row["end_s"]
                                          for begin, end in peer_phases) if peer_phases else None),
            "capture_wait_overlapping_peer_locked_phases": (sorted({
                phase for phase, begin, end in watched_locks if start < end and begin < wait_end
            }) if watched_locks and wait_end is not None else None),
        }

    operations = {}
    for name, rows in mixed.items():
        if not name.endswith((".hybrid", ".lexical", ".vector")):
            continue
        ranked = sorted(rows, key=lambda r: r["http_ms"], reverse=True)
        joined = [(r, timings.get(r.get("response_request_id"))) for r in ranked]
        operations[name] = {
            "total": len(rows),
            "with_query_timing": sum(timing is not None for _, timing in joined),
            "stage_p99_us": {field: p99(timing[field] for _, timing in joined if timing and field in timing)
                             for field in QUERY_TIMING_FIELDS},
            "slowest_examples": [query_example(r, timing) for r, timing in joined[:3]],
        }
    if not timings:
        raise RuntimeError("--checkpoint-attribution found no engine query timing; build with maintenance-diagnostics")
    if control and control[0]["success"] and shifts <= CLOCK_TOLERANCE_NS and not peer_phases:
        raise RuntimeError("peer checkpoint succeeded but no measured peer encoding was found")
    return {"utc_anchor_disagreement_us": shifts / 1_000,
            "clock_aligned": shifts <= CLOCK_TOLERANCE_NS,
            "encoding": checkpoints, "maintenance": maintenance, "operations": operations}


def query_busy_phase(row, busy_by_id):
    phase = busy_by_id.get(row.get("response_request_id"))
    if phase is not None:
        return phase
    message = row.get("response", {}).get("message", "")
    if match := RESOURCE_BUSY.match(message):
        return f"{match[1]}_resource_admission"
    if message.startswith("admission deadline exceeded"):
        return "admission_deadline"
    return "unattributed"


def catch_up(evidence, writes):
    samples = sorted((r for (phase, _), rows in evidence.samples.items() if phase == "progress" for r in rows if r["success"]), key=lambda r: r["end_s"])
    waits = []
    for row in writes:
        if not row["success"]:
            continue
        receipt = row["response"]["results"][0]["receipt"]
        for sample in samples:
            value = sample["response"]
            if min(value["lexical_seq"], value["vector_seq"]) >= receipt["seq"]:
                waits.append(max(0, (sample["end_s"] - row["end_s"]) * 1000))
                break
    return {"append_commits": sum(r["success"] for r in writes), "caught_up": len(waits),
            "observation_p99_ms": p99(waits), "poll_interval_ms": POLL_S * 1000,
            "last_progress": samples[-1]["response"] if samples else None}


def snapshot_hash(source):
    return hashlib.sha256(json.dumps([(f.relative_to(source).as_posix(), m.file_digest(f)) for f in sorted(source.rglob("*")) if f.is_file()]).encode()).hexdigest()


def verify_writes(evidence, server):
    endpoint = m.path_for("hot") + "/doc/"
    checked = {}
    for operation in ("hot.append", "hot.delete", "hot.group_replace", "hot.batch_create"):
        successful = [row for row in evidence.samples.get((PHASE, operation), []) if row["success"]]
        for row in (successful if len(successful) < 2 else [successful[0], successful[-1]]):
            if operation == "hot.group_replace":
                ids = [row["response"]["receipt"]["group_id"] + f"-{j}" for j in range(2)]
            else:
                ids = [item["receipt"]["record_id"] for item in row["response"]["results"]]
            for record in ids:
                response, attempt = evidence.call(server, "verify", operation, "GET", endpoint + record, detail=True)
                if operation == "hot.delete":
                    assert attempt["status"] == 404, (operation, record, response)
                else:
                    assert attempt["status"] == 200 and response["record_id"] == record and response["version"] == 1
                checked[record] = attempt["status"]
    return checked


def run(label, commit, binary, round_number, args, sha, schedule, out):
    stem = f"{label}-{round_number}"
    data = out / "data"
    shutil.copytree(args.snapshot, data)
    executable = out / "server"
    shutil.copyfile(binary, executable)
    executable.chmod(0o755)
    report = {"engine_commit": commit, "engine_sha256": m.file_digest(executable), "snapshot_sha256": sha,
              "duration_s": args.seconds, "hot_qps": args.hot, "peer_qps": args.peer,
              "writes_hz_per_operation": args.writes, "server_cpus": args.server_cpus,
              "operation_epoch": args.epoch, "query_busy_diagnostics": args.diagnostics,
              "group_write_mode": args.group_write_mode, "rebuild": not args.no_rebuild,
              "plan_sha256": m.digest([request.__dict__ for request in schedule]),
              "foreground_plan_sha256": m.digest([request.__dict__ for request in schedule
                                                   if request.group != "maintenance"])}
    log = out / "server.log"
    phases = []
    with (args.output / f"{stem}.jsonl").open("x", encoding="utf-8") as raw:
        evidence = Evidence(out, raw)
        anchor_before = utc_anchor() if args.checkpoint_attribution else None
        with m.service(executable, data, out, "server", args.server_cpus, evidence, report) as (server, _):
            for collection, count in COUNTS.items():
                value, _ = server.call("GET", m.path_for(collection))
                assert value["statistics"]["active_records"] == count, (collection, value)
                if collection != "cold":
                    for i in range(12):
                        req = reader_request(collection, i, 0, i * 53)
                        response, row = evidence.call(server, "warmup", req.operation, req.method, req.path, req.body)
                        validate(req, response, row)
                        assert row["success"], response
            stop_monitor = threading.Event()
            watch = threading.Thread(target=monitor, args=(log, evidence, phases, stop_monitor))
            watch.start()
            stop_progress = threading.Event()
            observer = ThreadPoolExecutor(max_workers=1)
            progress_future = observer.submit(progress, evidence, server, stop_progress)
            try:
                with ExitStack() as stack:
                    pools = {group: stack.enter_context(ThreadPoolExecutor(max_workers=count)) for group, count in
                             {"hot": 24, "peer": 8, "append": 2, "delete": 2, "group": 2, "maintenance": 1}.items()}
                    start = time.perf_counter() + .5
                    futures = []
                    for request in schedule:
                        release = start + request.at
                        time.sleep(max(0, release - time.perf_counter()))
                        futures.append(pools[request.group].submit(send, evidence, server, request, release))
                    for future in futures:
                        future.result()
                endpoint = m.path_for("hot") + "/ingest"
                final_ack = m.api(evidence, server, "final_catch_up", "authority", "GET", endpoint)
                m.wait_cut(evidence, server, "final_catch_up", "hot", final_ack["committed_seq"])
                m.api(evidence, server, "progress", "hot", "GET", endpoint, detail=True)
            finally:
                stop_progress.set()
                observer.shutdown()
                stop_monitor.set()
                watch.join()
            progress_future.result()
            report["verified_write_points"] = verify_writes(evidence, server)
        mixed = {name: rows for (phase, name), rows in evidence.samples.items() if phase == PHASE}
        seen = {r["request_id"] for rows in mixed.values() for r in rows}
        assert len(seen) == len(schedule) == sum(map(len, mixed.values()))
        report["operations"] = {name: distribution(rows) for name, rows in sorted(mixed.items())}
        report["checkpoint"] = mixed.get("peer.checkpoint", [None])[0]
        report["index_catch_up"] = catch_up(evidence, mixed.get("hot.append", []))
        assert report["index_catch_up"]["caught_up"] == report["index_catch_up"]["append_commits"]
        physical = next((event for event in phases if f"phase=native_prepare seq={COUNTS['peer']} event=exit" in event["line"]), None)
        if physical:
            duration = int(re.search(r"elapsed_us=(\d+)", physical["line"]).group(1)) / 1_000_000
            end = physical["observed_s"]
            begin = end - duration
            overlaps = {name: [row for row in rows if row["start_s"] < end and begin < row["end_s"]]
                        for name, rows in mixed.items() if name != "peer.checkpoint"}
            report["native_rebuild_observed"] = {"interval_start_s": begin, "interval_end_s": end,
                                                "log_poll_nominal_ms": 10, "operations": {n: distribution(r) for n, r in overlaps.items()}}
        report["maintenance_log_events"] = phases
    shutil.copyfile(log, args.output / f"{stem}-server.log")
    if args.checkpoint_attribution:
        report["checkpoint_attribution"] = checkpoint_attribution(
            log, mixed, evidence.origin, anchor_before, utc_anchor())
    if args.diagnostics:
        busy_phase = {}
        readback_path = {}
        with log.open(encoding="utf-8", errors="replace") as stream:
            for line in stream:
                if match := QUERY_BUSY.search(line):
                    request_id, phase = match.groups()
                    busy_phase[request_id] = phase
                if match := QUERY_READBACK.search(line):
                    request_id, path, reason = match.groups()
                    readback_path[request_id] = (path, reason)
        report["query_readback_paths"] = {
            name: dict(Counter(readback_path[key][0] for row in rows
                               if (key := row.get("response_request_id")) in readback_path))
            for name, rows in mixed.items() if name.endswith((".hybrid", ".lexical", ".vector"))
        }
        report["query_readback_by_reason"] = {
            name: dict(Counter(f"{reason}/{path}" for row in rows
                               if (key := row.get("response_request_id")) in readback_path
                               for path, reason in [readback_path[key]] if reason))
            for name, rows in mixed.items() if name.endswith((".hybrid", ".lexical", ".vector"))
        }
        report["query_429_by_phase"] = {
            name: dict(Counter(query_busy_phase(row, busy_phase)
                               for row in rows if row["status"] == 429))
            for name, rows in mixed.items() if name.endswith((".hybrid", ".lexical", ".vector"))
        }
    m.output_json(args.output / f"{stem}-summary.json", report)
    print(stem, json.dumps({"operations": report["operations"], "native_rebuild": bool(physical),
                            "index_catch_up": report["index_catch_up"]}, separators=(",", ":")), flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--scratch", type=Path, help="Parent for disposable snapshot copies")
    parser.add_argument("--engine", nargs=3, metavar=("LABEL", "VERSION", "BINARY"), action="append", required=True)
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--epoch", type=int, default=int(time.time() // 86400),
                        help="Operation ID epoch shared by all rounds (defaults to the current UTC day)")
    parser.add_argument("--server-cpus", type=int, nargs=2, default=[0, 1])
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--hot", type=int, default=64)
    parser.add_argument("--peer", type=int, default=4)
    parser.add_argument("--writes", type=int, default=4)
    parser.add_argument("--no-rebuild", action="store_true")
    parser.add_argument("--group-write-mode", choices=("group", "batch"), default="group")
    parser.add_argument("--diagnostics", action="store_true")
    parser.add_argument("--checkpoint-attribution", action="store_true",
                        help="Join opt-in engine encoding and query timings; requires hybrid/lexical/vector requests")
    args = parser.parse_args()
    if args.checkpoint_attribution and not (args.hot or args.peer):
        parser.error("--checkpoint-attribution needs a mixed query workload")
    labels = [label for label, _, _ in args.engine]
    if len(set(labels)) != len(labels) or any(not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]*", label) for label in labels):
        parser.error("engine labels must be unique alphanumeric labels with optional hyphens or underscores")
    if any(not Path(binary).is_file() for _, _, binary in args.engine):
        parser.error("each engine binary must be a file")
    if min(args.seconds, args.rounds) < 1 or min(args.hot, args.peer, args.writes) < 0 or args.seconds * args.writes > COUNTS["hot"] - 7680:
        parser.error("duration and rounds must be positive, rates nonnegative, and the schedule allows at most 512 deletes")
    if args.no_rebuild and not any((args.hot, args.peer, args.writes)):
        parser.error("the schedule must contain at least one request")
    args.snapshot = args.snapshot.resolve()
    args.output = args.output.resolve()
    if not args.snapshot.is_dir() or any(path.resolve().is_relative_to(args.snapshot) for path in (args.output, args.scratch) if path):
        parser.error("supply a snapshot directory and place output and scratch outside it")
    args.output.mkdir(parents=True)
    for name in list(os.environ):
        if name.startswith("ANYSEEK_"):
            del os.environ[name]
    if args.diagnostics:
        m.Server.log_filter += ",anyseek::record=info,anyseek::resources=warn,anyseek::record::maintenance=debug,anyseek::record::query=debug"
    if args.checkpoint_attribution:
        m.Server.log_filter += ",anyseek_maintenance_attribution=debug"
    sha = snapshot_hash(args.snapshot)
    schedule = workload(args.seconds, args.hot, args.peer, args.writes, args.epoch, not args.no_rebuild, args.group_write_mode)
    for round_number in range(1, args.rounds + 1):
        engines = args.engine if round_number % 2 else reversed(args.engine)
        for label, commit, binary in engines:
            with TemporaryDirectory(dir=args.scratch, prefix=f"mixed-rebuild-{label}-") as directory:
                run(label, commit, Path(binary), round_number, args, sha, schedule, Path(directory))


if __name__ == "__main__":
    main()
