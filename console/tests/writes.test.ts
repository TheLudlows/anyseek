import { beforeEach, test } from "node:test";
import assert from "node:assert/strict";
import {
  prepareDocumentRequests,
  sendWrites,
  type PendingWrites,
} from "../src/writes.ts";
import {
  apiFieldText,
  apiJsonText,
  parseApiJson,
  prettyJson,
} from "../src/json.ts";
import { ApiError, storage } from "../src/api.ts";

let data: Map<string, string>;
beforeEach(() => {
  data = new Map();
  Object.defineProperty(globalThis, "sessionStorage", {
    configurable: true,
    value: {
      getItem: (k: string) => data.get(k) ?? null,
      setItem: (k: string, v: string) => {
        data.set(k, v);
      },
      removeItem: (k: string) => {
        data.delete(k);
      },
    },
  });
});
const pending = (
  source = '[{"rank":9223372036854775807},{"rank":-9223372036854775808}]',
): PendingWrites => ({
  owner: "owner",
  collection: "precision",
  requests: prepareDocumentRequests(source),
  completed: 0,
  unresolved: false,
});

const batchResults = (options: RequestInit | undefined, codes: string[] = []) => {
  const writes = JSON.parse(String(options?.body)).writes;
  return new Response(JSON.stringify({ results: writes.map((write: { operation_id: unknown; record_id: string }, i: number) => {
    const code = codes[i] ?? "applied";
    return {
      operation_id: write.operation_id, code,
      ...(code === "applied" ? { receipt: { record_id: write.record_id } } : { status: code === "conflict" ? 409 : 503 }),
    };
  }) }));
};
const twoWindows = () => pending("[" + Array.from({ length: 65 }, () => '{"rank":9007199254740993}').join(",") + "]");

test("document requests preserve i64 boundaries, nested numbers, exponents and escaping", () => {
  const numbers = [
    "-9223372036854775808",
    "9223372036854775807",
    "9007199254740991",
    "9007199254740992",
    "9007199254740993",
    "-9007199254740993",
    "-0",
    "1.2500e0",
    "1e-300",
    "1e999",
  ];
  const raws = numbers.map(
    (n) =>
      `{"rank":${n},"data":{"nested":[${n},true,false,null]},"string":"${n}","s":"[1,2], } \\\""}`,
  );
  const requests = prepareDocumentRequests(
    "\uFEFF [\n" + raws.join(" ,\n") + "\n ]",
  );
  requests.forEach((r, i) =>
    assert.ok(r.body.endsWith('"document":' + raws[i] + "}")),
  );
  for (const request of requests) {
    assert.deepEqual(Object.keys(JSON.parse(request.body)).sort(), [
      "document", "expected", "operation_id", "record_id",
    ]);
  }
  assert.equal(
    new Set(requests.map((r) => JSON.parse(r.body).operation_id.nonce)).size,
    raws.length,
  );
});

test("envelopes retain raw expected version and document; IDs remain editor-owned", () => {
  const source =
    '{"record_id":"r","expected":{"Match":9007199254740993},"document":{"rank":-9223372036854775808}}';
  const [request] = prepareDocumentRequests(source, true);
  assert.ok(request.body.startsWith(source.slice(0, -1) + ',"operation_id":'));
  for (const raw of [
    "",
    "null",
    "[]",
    "[{},1]",
    "[[]]",
    "true",
    '{"n":01}',
    '{"n":NaN}',
    "{},{}",
  ])
    assert.throws(() => prepareDocumentRequests(raw));
  assert.throws(() =>
    prepareDocumentRequests(
      '{"record_id":"r","expected":"Any","document":{},"operation_id":null}',
      true,
    ),
  );
});

test("source metadata remains plain document data and typed envelopes are rejected", () => {
  const source = '{"record_id":"r","expected":"Any","document":{"source_id":"s","source_version":7,"chunk_index":3,"system":{"kind":"source"}}}';
  assert.equal(JSON.parse(prepareDocumentRequests(source, true)[0].body).document.source_version, 7);
  for (const system of [null, { kind: "source" }, { kind: "derived", evidence_refs: [] }])
    assert.throws(() => prepareDocumentRequests(JSON.stringify({record_id:"r",expected:"Any",document:{},system}), true));
});

test("response JSON and individual fields retain exact numeric source tokens", () => {
  const raw =
    '{"visible_seq":9007199254740993,"next":{"visible_seq":9007199254740993,"after":"r"},"record":{"document":{"rank":9223372036854775807,"measure":1.2500e0,"data":{"n":-9223372036854775808}}}}';
  const value = parseApiJson(raw);
  assert.equal(apiJsonText(value), raw);
  const displayed = prettyJson(raw);
  assert.ok(displayed.includes("9007199254740993"));
  assert.ok(displayed.includes("1.2500e0"));
  assert.ok(displayed.includes("-9223372036854775808"));
  assert.deepEqual(JSON.parse(displayed), value);
  assert.equal(
    apiJsonText(value.next),
    '{"visible_seq":9007199254740993,"after":"r"}',
  );
  assert.equal(apiFieldText(value, "visible_seq"), "9007199254740993");
  assert.equal(
    apiFieldText(value.record.document, "rank"),
    "9223372036854775807",
  );
  assert.equal(apiFieldText(value.record.document, "measure"), "1.2500e0");
  assert.equal(
    apiJsonText(value.record.document),
    '{"rank":9223372036854775807,"measure":1.2500e0,"data":{"n":-9223372036854775808}}',
  );
});

test("partial transport failure, reload and retry reuse byte-identical original requests", async () => {
  const request = twoWindows(),
    sent: string[] = [];
  globalThis.fetch = async (_url, options) => {
    assert.equal(_url, "/api/v1/index/precision/batch");
    sent.push(String(options?.body));
    if (sent.length === 2) throw new Error("connection lost");
    return batchResults(options);
  };
  await assert.rejects(sendWrites(request, "key", "owner"));
  let saved = storage.get<PendingWrites>("pendingWrites")!;
  assert.equal(saved.completed, 64);
  assert.equal(saved.unresolved, true);
  const original = saved.requests[64].body;
  // Admission rejection of a previously unresolved request never proves failure.
  for (const [status, code] of [
    [400, "rejected"],
    [409, "conflict"],
    [429, "busy"],
  ] as const) {
    globalThis.fetch = async () =>
      new Response(JSON.stringify({ code, message: "retry " + code }), {
        status,
      });
    await assert.rejects(sendWrites(saved, "key", "owner"), ApiError);
    saved = storage.get<PendingWrites>("pendingWrites")!;
    assert.equal(saved.unresolved, true);
    assert.equal(saved.requests[64].outcome, "unknown");
    assert.equal(saved.requests[64].body, original);
  }
  globalThis.fetch = async (_url, options) => {
    sent.push(String(options?.body));
    return batchResults(options);
  };
  await sendWrites(saved, "key", "owner");
  assert.equal(sent[1], sent[2]);
  assert.equal(storage.get("pendingWrites"), null);
});

test("single batch item failures never count HTTP 200 as success or dispatch the tail", async () => {
  for (const code of ["conflict", "rejected", "outcome_unknown", "durable_pending", "recovery_required", "storage", "busy", "not_attempted"]) {
    const request = twoWindows();
    let calls = 0;
    globalThis.fetch = async (_url, options) => {
      calls++;
      return batchResults(options, Array(64).fill(code));
    };
    await assert.rejects(sendWrites(request, "key", "owner"), (error: unknown) => error instanceof ApiError && error.code === code);
    assert.equal(calls, 1);
    assert.equal(request.completed, 0);
    const outcome = ["conflict", "rejected"].includes(code) ? "rejected"
      : ["busy", "not_attempted"].includes(code) ? "not_attempted" : "unknown";
    assert.equal(request.requests[0].outcome, outcome);
    assert.equal(request.unresolved, !["conflict", "rejected", "busy", "not_attempted"].includes(code));
  }
});

test("failure to persist the identity prevents dispatch; other connections cannot replay it", async () => {
  let calls = 0;
  globalThis.fetch = async () => {
    calls++;
    return new Response('{"results":[{"code":"applied","receipt":{"record_id":"r"}}]}');
  };
  await assert.rejects(sendWrites(pending(), "other-key", "other-owner"));
  const old = sessionStorage.setItem;
  sessionStorage.setItem = () => {
    throw new Error("storage full");
  };
  await assert.rejects(sendWrites(pending(), "key", "owner"), /storage full/);
  sessionStorage.setItem = old;
  assert.equal(calls, 0);
});

test("saved batch outcomes retain original identities and skip confirmed requests", async () => {
  const { loadPendingWrites } = await import("../src/pending-writes.ts");
  const task = pending('[{"body":"confirmed"},{"body":"unknown"},{"body":"unsent"}]');
  task.requests[0].outcome = "committed";
  task.requests[1].outcome = "unknown";
  task.completed = 1;
  task.unresolved = true;
  storage.set("pendingWrites", task);
  let restored = loadPendingWrites()!;
  const sent: string[] = [];
  globalThis.fetch = async (_url, options) => {
    sent.push(String(options?.body));
    return new Response('{"code":"rejected"}', { status: 400 });
  };
  await assert.rejects(sendWrites(restored, "key", "owner"));
  restored = loadPendingWrites()!;
  assert.equal(restored.completed, 1);
  assert.equal(restored.unresolved, true);
  assert.equal(restored.requests[1].outcome, "unknown");
  globalThis.fetch = async (_url, options) => {
    sent.push(String(options?.body));
    return batchResults(options);
  };
  await sendWrites(restored, "key", "owner");
  const retry = '{"writes":[' + task.requests.slice(1).map(request => request.body).join(",") + "]}";
  assert.deepEqual(sent, [retry, retry]);
  assert.equal(loadPendingWrites(), null);
});

test("a saved legacy import keeps its original identity when saving confirmation fails", async () => {
  const { loadPendingWrites } = await import("../src/pending-writes.ts");
  storage.set("pendingWrites", { ...pending('{"body":"one"}'), delivery: "ingest" });
  let request = loadPendingWrites()!;
  const original = request.requests[0].body;
  const setItem = sessionStorage.setItem;
  globalThis.fetch = async (url, options) => {
    assert.equal(url, "/api/v1/index/precision/batch");
    assert.equal(options?.body, '{"writes":[' + original + "]}");
    sessionStorage.setItem = () => { throw new Error("confirmation quota"); };
    return batchResults(options);
  };
  await assert.rejects(sendWrites(request, "key", "owner"), /confirmation quota/);
  sessionStorage.setItem = setItem;
  request = loadPendingWrites()!;
  assert.equal(request.completed, 0);
  assert.equal(request.unresolved, true);
  globalThis.fetch = async () => new Response('{"code":"rejected"}', { status: 400 });
  await assert.rejects(sendWrites(request, "key", "owner"));
  request = loadPendingWrites()!;
  assert.equal(request.unresolved, true);
  assert.equal(request.requests[0].outcome, "unknown");
  assert.equal(request.requests[0].body, original);
});
