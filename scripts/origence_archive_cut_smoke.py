#!/usr/bin/env python3
"""Rehearse current Origence/AnySeek paired archive recovery on disposable roots."""
import argparse
import json
import os
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.parse import urlencode

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "benchmarks" / "single-node"))
from measure import file_digest, mount, output_json
from recovery import copy_verified

BUDGET = 256 * 1024 * 1024


def separate(left, right):
    a, b = set(left["backing_devices"]), set(right["backing_devices"])
    return bool(a and b and a.isdisjoint(b) and left["device_id"] != right["device_id"])


def sync_directory(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def sync_file(path):
    with path.open("rb") as stream:
        os.fsync(stream.fileno())


def sync_tree(root):
    for directory, _, names in os.walk(root, topdown=False):
        for name in names:
            sync_file(Path(directory) / name)
        sync_directory(directory)


def checked_command(executable, *args, data=None, env=None, rejected=False):
    result = subprocess.run([executable, *map(str, args)], input=data, env=env,
                            capture_output=True, timeout=120)
    if (result.returncode == 0) == rejected:
        # Do not echo service paths, credentials or original Q&A from diagnostics.
        raise RuntimeError(f"{Path(executable).name} {args[0] if args else 'fixture'} "
                           f"unexpected exit status {result.returncode}")
    return result.stdout


def probe(args, source_root, medium, target, report):
    sys.path.insert(0, str(args.origence_repo / "tools"))
    from private_archive_smoke import ANSWER, MARKER, Model, Proxy, expect, native, new_turn, peer, request
    from mcp_smoke import Host, isolated_env

    class ObserveGroups(Proxy):
        def read_json(self):
            self.observed_request = super().read_json()
            return self.observed_request

        def reply(self, status, value, upstream_headers=None):
            if status == 200 and "/pr_" in self.path and self.path.endswith("/group/replace"):
                self.server.groups.append((
                    self.path, self.headers["X-AnySeek-Tenant"], self.observed_request, value,
                ))
            super().reply(status, value, upstream_headers)

    def archive(*values, rejected=False):
        return checked_command(args.archive_tool, *values, rejected=rejected)

    def fixture(env, kind, **values):
        return json.loads(checked_command(
            args.origence_fixture, data=json.dumps({"fixture": kind, **values}).encode(), env=env,
        ))

    def put(host, route, turn):
        reply = host.request(route, turn)
        assert reply["state"] == "archived" and reply["turn_id"] == turn["turn_id"]
        return reply

    def checkpoint(upstream):
        expect(request(upstream, collection, "PATCH", headers=headers), 200)

    def observed_write():
        path, scope, body, reply = proxy.groups[-1]
        assert path == group_path and scope == tenant and reply["atomic"]
        assert reply["receipt"]["record_count"] == 2 and len(body["records"]) == 2
        return body, reply

    authority = source_root / "origence"
    backend = source_root / "anyseek"
    authority.mkdir()
    base_turn = new_turn("Base synthetic question", "Base answer")
    turn_b = new_turn(MARKER + " synthetic question at B")
    turn_c = new_turn("aftercutneedle synthetic question at C", "Only at C")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    secret = secrets.token_hex(32)

    with peer(Model) as (_, model), peer(ObserveGroups) as (proxy, proxy_url):
        proxy.groups = []
        proxy.action = None
        env = isolated_env(str(authority))
        env.update(OC_ENABLE_MODELS="true", OC_EMBEDDING_BASE_URL=model + "/v1",
                   OC_EMBEDDING_MODEL="synthetic-vector", OC_EMBEDDING_DIMENSION="3",
                   OC_FULL_TEXT_BACKEND="anyseek", OC_ANYSEEK_URL=proxy_url)
        report["phase"] = "create_base_a"
        with native(args.anyseek_binary, backend, port, secret) as (upstream, key):
            proxy.upstream = upstream
            env["OC_ANYSEEK_API_KEY"] = key
            owner = fixture(env, "workspace", name="archive cut fixture")
            foreign = fixture(env, "workspace", name="foreign archive fixture", same_tenant_as=owner["workspace_id"])
            token, other_token = owner["token"], foreign["token"]
            forbidden = [token, other_token, key, MARKER, ANSWER]
            with Host(args.origence_binary, env, token, forbidden) as origence:
                session = origence.request("/v1/session")["session_id"]
                route = f"/v1/sessions/{session}/turns"
                put(origence, route, base_turn)
                group_path, tenant, _, first_receipt = proxy.groups[-1]
                headers = {"apikey": key, "X-AnySeek-Tenant": tenant}
                collection = group_path.removesuffix("/group/replace")
                checkpoint(upstream)
                backup = expect(request(
                    upstream, collection + "/backup", "POST", headers=headers,
                    body={"operation_id": {"epoch": int(time.time()) // 86400, "nonce": "synthetic-base"}},
                ), 200)
                base_seq = backup["visible_seq"]
                assert base_seq == first_receipt["receipt"]["seq"]
        candidates = list((backend / "collections" / tenant / collection.rsplit("/", 1)[1]).iterdir())
        assert len(candidates) == 1 and candidates[0].is_dir(), "expected one fixture partition"
        source = candidates[0]
        partition_relative = source.relative_to(backend)
        backup_name = "backup-" + backup["backup_id"]
        base = medium / "base-a"
        report["base_backup"] = copy_verified(backend / backup_name, base)
        sync_tree(base)
        stream = Path(json.loads(archive("enroll", source, base, medium, BUDGET, 2 * BUDGET, 2)))
        assert stream.resolve(strict=True).is_relative_to(medium), "archive stream is not on the staging medium"

        report["phase"] = "capture_paired_b"
        with native(args.anyseek_binary, backend, port, secret) as (upstream, _):
            proxy.upstream = upstream
            with Host(args.origence_binary, env, token, forbidden) as origence:
                receipt_b = put(origence, route, turn_b)
                witnessed_b = time.perf_counter()
                write_b, native_b = observed_write()
                cut = native_b["receipt"]["seq"]
                assert cut == base_seq + 1
            expected = fixture(env, "archive_manifest", embedded=False)
            assert expected["archived"] == 2 and len(expected["directory_sha256"]) == 64
            checkpoint(upstream)

        # B's paired authority is captured with both services stopped. Never
        # copy the live partition into the restore inputs.
        saved_authority = medium / "origence-b"
        saved_catalog = medium / "anyseek-catalog-b"
        report["origence_backup"] = copy_verified(authority, saved_authority)
        shutil.copytree(backend, saved_catalog, ignore=shutil.ignore_patterns("collections", backup_name))
        for original in sorted(backend.glob("metadata.sqlite*")):
            assert file_digest(saved_catalog / original.name) == file_digest(original)
        assert not (saved_catalog / partition_relative).exists()
        expected_manifest = medium / "expected-origence-b.json"
        output_json(expected_manifest, expected)
        report["expected_directory_sha256"] = expected["directory_sha256"]
        # The B pair must already be durable before C is acknowledged.
        sync_tree(medium)
        sync_directory(medium.parent)

        report["phase"] = "acknowledge_c"
        with native(args.anyseek_binary, backend, port, secret) as (upstream, _):
            proxy.upstream = upstream
            with Host(args.origence_binary, env, token, forbidden) as origence:
                put(origence, route, turn_c)
                witnessed_c = time.perf_counter()
                write_c, native_c = observed_write()
                assert native_c["receipt"]["seq"] == cut + 1
                assert origence.request(route + "/" + turn_c["turn_id"])["answer"] == turn_c["answer"]
            if not args.unarchived_c:
                checkpoint(upstream)

        parts = json.loads(archive("manifest", stream, BUDGET))
        last_archived = cut if args.unarchived_c else cut + 1
        spans = [(part["witness"]["base_seq"], part["witness"]["last_seq"]) for part in parts]
        assert spans == ([(base_seq, cut)] if args.unarchived_c else [(base_seq, cut), (cut, cut + 1)])
        assert all(Path(part["path"]).resolve(strict=True).is_relative_to(medium) for part in parts), "WAL source left the backup medium"
        manifest = medium / "parts.json"
        output_json(manifest, parts)
        sync_file(manifest)
        sync_directory(medium)

        # Take only the disposable fixture source path offline. Restore does
        # not read from the former source path (or rename caller-owned data).
        offline = source_root.parent / (source_root.name + "-offline")
        source_root.rename(offline)
        assert not source_root.exists()
        report.update(source_taken_offline=True, source_offline_path=str(offline),
                      base_seq=base_seq, target_seq=cut, latest_acknowledged_seq=cut + 1,
                      archive_last_seq=last_archived, archive_windows=spans,
                      anyseek_unarchived_sequences=cut + 1 - last_archived)

        report["phase"] = "reject_invalid_archive"
        invalid = target / "invalid-parts.json"
        rejected = target / "rejected-partition"
        output_json(invalid, [*parts[:-1], dict(parts[-1], path=str(target / "missing"))])
        archive("restore-chain", base, rejected, BUDGET, cut, invalid, rejected=True)
        assert not rejected.exists()
        report["missing_segment_rejected"] = True
        if len(parts) > 1:
            output_json(invalid, parts[1:])
            archive("restore-chain", base, rejected, BUDGET, cut, invalid, rejected=True)
            assert not rejected.exists()
            report["wrong_base_rejected"] = True

        report["phase"] = "restore_and_verify_b"
        restore_start = time.perf_counter()
        restored_authority = target / "origence"
        restored_backend = target / "anyseek"
        copy_verified(saved_authority, restored_authority)
        copy_verified(saved_catalog, restored_backend)
        copy_verified(base, restored_backend / backup_name)
        partition = restored_backend / partition_relative
        partition.parent.mkdir(parents=True)
        assert not partition.exists()
        archive("restore-chain", base, partition, BUDGET, cut, manifest)
        restored_env = dict(env, OC_DATA_DIR=str(restored_authority))
        with native(args.anyseek_binary, restored_backend, port, secret) as (upstream, _):
            proxy.upstream = upstream
            replayed = expect(request(upstream, group_path, "POST", headers=headers, body=write_b), 200)
            assert replayed == native_b
            group = expect(request(
                upstream, collection + "/group?" + urlencode({"group_id": write_b["group_id"]}), headers=headers,
            ), 200)
            assert group["group_version"] == native_b["receipt"]["group_version"] == 1
            for item in write_b["records"]:
                record = expect(request(upstream, collection + "/doc/" + item["record_id"], headers=headers), 200)
                assert record["document"] == item["document"]
            for item in write_c["records"]:
                expect(request(upstream, collection + "/doc/" + item["record_id"], headers=headers), 404)
            actual = fixture(restored_env, "archive_manifest", embedded=False)
            assert actual == json.loads(expected_manifest.read_bytes()), (
                "restored archive directory digest or count differs from cut B"
            )
            with Host(args.origence_binary, restored_env, token, forbidden) as origence:
                listed = origence.request(route)["turns"]
                assert [row["turn_id"] for row in listed] == [base_turn["turn_id"], turn_b["turn_id"]]
                assert [row["sequence"] for row in listed] == [1, 2]
                turn_b_path = route + "/" + turn_b["turn_id"]
                expect(request(origence.base, route + "/" + turn_c["turn_id"], token=token), 404)
                expect(request(origence.base, turn_b_path, token=other_token), 404)
                source_path = f"/v1/events/{receipt_b['source_event_id']}"
                expect(request(origence.base, source_path, "DELETE", token, {}), 403)
                contents = origence.request(turn_b_path)
                assert (contents["question"], contents["answer"]) == (turn_b["question"], turn_b["answer"])
                for mode, query in (("keyword", MARKER), ("vector", "semantic paraphrase")):
                    body = {"query": query, "mode": mode, "routes": [{"route": "session"}]}
                    result = origence.request("/v1/context", body)
                    found = [hit["provenance"]["turn_id"] for hit in result["items"]]
                    assert turn_b["turn_id"] in found and turn_c["turn_id"] not in found
                other = expect(request(origence.base, "/v1/context", "POST", other_token,
                                       {"query": MARKER, "mode": "keyword", "routes": [{"route": "session"}]}), 200)
                assert not other["items"]
                restore_time_ms = (time.perf_counter() - restore_start) * 1000
        report.update(status="verified", phase="complete", restored_seq=cut, archived_turns=actual["archived"],
                      paired_rpo_confirmed_turns=1,
                      paired_rpo_between_receipts_ms=(witnessed_c - witnessed_b) * 1000,
                      directory_sha256=actual["directory_sha256"],
                      list_body_keyword_vector_and_isolation_verified=True,
                      original_turn_retained_after_source_delete_denial=True,
                      original_anyseek_receipt_verified=True, c_members_absent=True,
                      restore_and_verify_ms=restore_time_ms)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("origence-repo", "origence-binary", "origence-fixture", "anyseek-binary", "archive-tool", "out"):
        parser.add_argument("--" + option, type=Path, required=True)
    parser.add_argument("--automatic", action="store_true", required=True, help="use checkpoint-triggered WAL archiving")
    for role in ("source", "backup", "restore"):
        parser.add_argument("--" + role + "-parent", type=Path, help="existing parent for a new disposable root")
    parser.add_argument("--require-independent-media", action="store_true",
                        help="verify backup and restore backing disks are distinct from the source")
    parser.add_argument("--unarchived-c", action="store_true", help="do not checkpoint after writing C")
    args = parser.parse_args()
    if not __debug__:
        parser.error("Python assertions must remain enabled")
    args.out = args.out.resolve()
    if not args.out.parent.is_dir() or args.out.exists():
        parser.error("--out must be an unused path below an existing directory")
    args.origence_repo = args.origence_repo.resolve(strict=True)
    for name in ("origence_binary", "origence_fixture", "anyseek_binary", "archive_tool"):
        path = getattr(args, name).resolve(strict=True)
        if not path.is_file() or not os.access(path, os.X_OK):
            parser.error(f"{name} must be an executable file")
        setattr(args, name, path)
    parents = {
        name: (getattr(args, name + "_parent") or args.out.parent).resolve(strict=True)
        for name in ("source", "backup", "restore")
    }
    if not all(path.is_dir() for path in parents.values()):
        parser.error("source, backup and restore parents must be existing directories")
    media = {name: mount(path) for name, path in parents.items()}
    independent = all(separate(media["source"], media[name]) for name in ("backup", "restore"))
    if args.require_independent_media and not independent:
        parser.error("backup and restore must have identifiable backing disks disjoint from the source")
    args.out.mkdir(mode=0o700)
    roots = {name: Path(tempfile.mkdtemp(prefix=f"anyseek-origence-{name}-", dir=path))
             for name, path in parents.items()}
    report = {"status": "running", "staged_media": media, "independent_media_verified": independent,
              "archive_c_requested": not args.unarchived_c, "roots": {name: str(path) for name, path in roots.items()}}
    try:
        assert all(path.stat().st_dev == media[name]["device_id"] for name, path in roots.items())
        report.update(
            origence_revision=subprocess.check_output(
                ["git", "-C", args.origence_repo, "rev-parse", "HEAD"], text=True,
            ).strip(),
            origence_checkout_clean=not subprocess.check_output(
                ["git", "-C", args.origence_repo, "status", "--porcelain"], text=True,
            ).strip(),
            anyseek_binary_sha256=file_digest(args.anyseek_binary),
            archive_tool_sha256=file_digest(args.archive_tool),
            origence_binary_sha256=file_digest(args.origence_binary),
            origence_fixture_sha256=file_digest(args.origence_fixture),
        )
        probe(args, roots["source"], roots["backup"], roots["restore"], report)
    except Exception as error:
        report.update(status="failed", failure_type=type(error).__name__)
        raise
    finally:
        output_json(args.out / "report.json", report)
    print(json.dumps(report))


if __name__ == "__main__":
    main()
