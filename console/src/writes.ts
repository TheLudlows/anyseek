import { t } from "./i18n.ts";
import {
  api,
  ApiError,
  collectionPath,
  newIdentity,
  newOperationId,
} from "./api.ts";
import { beginWriteAttempt, finishWriteAttempt, clearPendingWrites, type PendingWrites, type WriteOutcome } from "./pending-writes.ts";
export type { PendingWrites } from "./pending-writes.ts";
import type { Json } from "./types.ts";

export function documentJsonSlices(text: string, parsed: Json): string[] {
  if (!Array.isArray(parsed)) return [text];
  const slices: string[] = [];
  let start = 1,
    depth = 0,
    quoted = false,
    escaped = false;
  for (let i = 1; i < text.length; i++) {
    const ch = text[i];
    if (quoted) {
      if (escaped) escaped = false;
      else if (ch === "\\") escaped = true;
      else if (ch === '"') quoted = false;
    } else if (ch === '"') quoted = true;
    else if (ch === "[" || ch === "{") depth++;
    else if (ch === "]" && depth === 0) {
      slices.push(text.slice(start, i).trim());
      break;
    } else if (ch === "]" || ch === "}") depth--;
    else if (ch === "," && depth === 0) {
      slices.push(text.slice(start, i).trim());
      start = i + 1;
    }
  }
  return slices;
}
export function prepareDocumentRequests(source: string, envelopeMode = false) {
  const text = source.replace(/^\uFEFF/, "").trim();
  const parsed = JSON.parse(text);
  const docs = Array.isArray(parsed) ? parsed : [parsed];
  if (
    !docs.length ||
    !docs.every((d) => d && typeof d === "object" && !Array.isArray(d))
  )
    throw new Error(t("请输入一个 JSON 对象或非空的对象数组。"));
  return documentJsonSlices(text, parsed).map((raw, i) => {
    if (envelopeMode) {
      const doc = docs[i];
      if (Object.hasOwn(doc, "system"))
        throw new Error(t("来源与分块信息应作为 document 普通字段保存。"));
      if (
        (!Object.hasOwn(doc, "document") &&
          !Object.hasOwn(doc, "vector_patch")) ||
        !doc.record_id ||
        !doc.expected
      )
        throw new Error(
          t("Record envelope 需要 record_id、expected，以及 document 或 vector_patch。"),
        );
      if (Object.hasOwn(doc, "operation_id"))
        throw new Error(t("Operation ID 由控制台管理，请移除此字段。"));
      return {
        body:
          raw.slice(0, -1) +
          ',"operation_id":' +
          JSON.stringify(newOperationId()) +
          "}",
      };
    }
    const id = newIdentity();
    const header = JSON.stringify({
      operation_id: newOperationId(),
      record_id: id,
      expected: "Absent",
    });
    return {
      body: header.slice(0, -1) + ',"document":' + raw + "}",
    };
  });
}
export async function sendWrites(
  pending: PendingWrites,
  key: string,
  owner: string,
  progress: (done: number) => void = () => {},
) {
  if (pending.owner !== owner)
    throw new Error(t("保留的写入属于另一连接，请切回原租户处理。"));
  if (pending.embedding && pending.requests.some((request) => !request.embedded))
    throw new Error(t("请先完成向量生成，再提交写入。"));
  const remaining = pending.requests.filter((request) => request.outcome !== "committed");
  const encoder = new TextEncoder();
  for (let offset = 0; offset < remaining.length;) {
    const batch: typeof remaining = [];
    let bytes = '{"writes":[]}'.length;
    while (offset < remaining.length && batch.length < 64) {
      const request = remaining[offset];
      const size = encoder.encode(request.body).length + Number(batch.length > 0);
      if (bytes + size > 2 * 1024 * 1024) {
        if (batch.length === 0)
          throw new Error(t("单条写入超过 2 MiB，请处理保留请求后拆分导入。"));
        break;
      }
      batch.push(request);
      bytes += size;
      offset++;
    }
    const unknownBefore = beginWriteAttempt(pending, batch);
    let results: WriteResult[];
    try {
      const response = await api<{ results?: WriteResult[] }>(
        key,
        collectionPath(pending.collection) + "/batch",
        '{"writes":[' + batch.map((request) => request.body).join(",") + "]}",
      );
      if (!Array.isArray(response?.results) || response.results.length !== batch.length)
        throw new Error(t("写入回执身份或格式不匹配，请保留原请求重试。"));
      results = response.results;
      for (const [index, row] of results.entries()) {
        const { operation_id, record_id } = JSON.parse(batch[index].body);
        if (typeof row?.code !== "string" || row.operation_id?.epoch !== operation_id.epoch
          || row.operation_id?.nonce !== operation_id.nonce
          || (row.code === "applied" ? row.receipt?.record_id !== record_id : row.receipt !== undefined))
          throw new Error(t("写入回执身份或格式不匹配，请保留原请求重试。"));
      }
    } catch (error) {
      const outcome = error instanceof ApiError ? failedOutcome(error.code) : "unknown";
      finishWriteAttempt(pending, batch, unknownBefore, batch.map(() => outcome));
      throw error;
    }
    finishWriteAttempt(pending, batch, unknownBefore,
      results.map((row) => row.code === "applied" ? "committed" : failedOutcome(row.code)));
    progress(pending.completed);
    const failed = results.find((row) => row.code !== "applied");
    if (failed)
      throw new ApiError(failed.message || t("写入未全部确认，请重试保留的请求。"), failed.status, failed.code);
  }
  clearPendingWrites();
}

type WriteResult = {
  code: string;
  operation_id: ReturnType<typeof newOperationId>;
  receipt?: { record_id: string };
  message?: string;
  status?: number;
};

function failedOutcome(code: string): WriteOutcome {
  if (["rejected", "conflict", "operation_expired"].includes(code)) return "rejected";
  if (["busy", "not_attempted"].includes(code)) return "not_attempted";
  return "unknown";
}
