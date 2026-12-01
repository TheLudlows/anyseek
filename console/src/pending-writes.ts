import { storage } from "./api.ts";
import type { EmbeddingConfig } from "./embeddings.ts";

export type WriteOutcome = "committed" | "rejected" | "unknown" | "not_attempted";
type PendingRequest = { body: string; embedded?: boolean; outcome?: WriteOutcome };
export type PendingWrites = {
  owner: string;
  collection: string;
  requests: PendingRequest[];
  embedding?: { config: EmbeddingConfig; dimensions: number };
  completed: number;
  unresolved: boolean;
};

export function loadPendingWrites() {
  return storage.get<PendingWrites>("pendingWrites");
}
export function savePendingWrites(pending: PendingWrites) {
  storage.set("pendingWrites", pending);
}
export function clearPendingWrites() {
  storage.remove("pendingWrites");
}

function saveOutcomes(pending: PendingWrites) {
  pending.completed = pending.requests.filter((item) => item.outcome === "committed").length;
  pending.unresolved = pending.requests.some((item) => item.outcome === "unknown");
  savePendingWrites(pending);
}

export function beginWriteAttempt(pending: PendingWrites, batch: PendingRequest[]) {
  const unknownBefore = batch.map((item) => item.outcome === "unknown");
  batch.forEach((item) => { item.outcome = "unknown"; });
  // Persist original identities and unknown outcomes before dispatch.
  // A storage failure prevents dispatch; a lost response remains retryable.
  saveOutcomes(pending);
  return unknownBefore;
}

export function finishWriteAttempt(
  pending: PendingWrites, batch: PendingRequest[], unknownBefore: boolean[], outcomes: WriteOutcome[],
) {
  batch.forEach((item, i) => {
    // A later rejection cannot prove that an earlier unknown attempt failed.
    item.outcome = outcomes[i] === "committed" ? "committed"
      : unknownBefore[i] ? "unknown" : outcomes[i];
  });
  saveOutcomes(pending);
}
