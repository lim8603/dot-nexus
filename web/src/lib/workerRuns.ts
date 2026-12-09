import type { RunTriggerKind, WorkerRunDto, WorkerRunStatus } from "../types";

export interface WorkerRunFilterState {
  status: WorkerRunStatus | "all";
  /** Empty string means all rooms. */
  roomId: string;
  hideNoReply: boolean;
}

export const DEFAULT_WORKER_RUN_FILTERS: WorkerRunFilterState = {
  status: "all",
  roomId: "",
  hideNoReply: false,
};

/**
 * Comparator ordering runs newest-first (`created_at DESC, run_id DESC`), matching the hub SQL
 * index order (`idx_worker_runs_worker_created`, `FR-016`).
 */
export function compareWorkerRunsNewestFirst(a: WorkerRunDto, b: WorkerRunDto): number {
  const aMs = Date.parse(a.created_at);
  const bMs = Date.parse(b.created_at);
  if (!Number.isNaN(aMs) && !Number.isNaN(bMs) && aMs !== bMs) {
    return bMs - aMs;
  }
  if (a.created_at !== b.created_at) {
    return a.created_at < b.created_at ? 1 : -1;
  }
  if (a.run_id === b.run_id) return 0;
  return a.run_id < b.run_id ? 1 : -1;
}

/**
 * Evaluates whether `run` satisfies the drawer's active worker and filter selection.
 */
export function matchesWorkerRunFilters(
  run: WorkerRunDto,
  workerId: string,
  filters: WorkerRunFilterState,
): boolean {
  if (run.worker_id !== workerId) return false;
  if (filters.status !== "all" && run.status !== filters.status) return false;
  if (filters.roomId && run.room_id !== filters.roomId) return false;
  if (filters.hideNoReply && run.suppressed_no_reply) return false;
  return true;
}

/**
 * Deduplicates and merges worker run pages newest-first by `run_id`.
 */
export function mergeWorkerRunsNewestFirst(
  existing: readonly WorkerRunDto[],
  incoming: readonly WorkerRunDto[],
): WorkerRunDto[] {
  const byId = new Map<string, WorkerRunDto>();
  for (const r of existing) {
    byId.set(r.run_id, r);
  }
  for (const r of incoming) {
    byId.set(r.run_id, r);
  }
  return Array.from(byId.values()).sort(compareWorkerRunsNewestFirst);
}

/**
 * Applies a live `worker_run.updated` WS event to the open worker history drawer list:
 * - Ignores updates for other workers.
 * - Upserts and re-sorts when the updated run matches the active filters.
 * - Removes the run if a state transition caused it to stop matching (e.g., `running` -> `succeeded`
 *   while filtered to `running`, or `suppressed_no_reply` while `hideNoReply` is enabled).
 */
export function applyLiveWorkerRunUpdate(
  existing: readonly WorkerRunDto[],
  incoming: WorkerRunDto,
  workerId: string,
  filters: WorkerRunFilterState,
): WorkerRunDto[] {
  if (incoming.worker_id !== workerId) {
    return existing.slice();
  }
  if (!matchesWorkerRunFilters(incoming, workerId, filters)) {
    return existing.filter((r) => r.run_id !== incoming.run_id);
  }
  return mergeWorkerRunsNewestFirst(existing, [incoming]);
}

/**
 * Reconciles a REST page response (`replace` for initial load/refresh, `append` for older pages)
 * against live `worker_run.updated` events observed since the request generation started
 * (`REQ-083 R1`).
 *
 * Guarantees that:
 * - A delayed REST snapshot never regresses a run whose newer WS update already arrived.
 * - A run removed from the active filter by a live WS transition (e.g. `running` -> `succeeded`
 *   while filtered to `running`) never reappears when a delayed REST page resolves.
 * - During `append`, already-loaded rows take precedence over older-page duplicates.
 */
export function reconcileWorkerRunsPage(
  existing: readonly WorkerRunDto[],
  incomingPage: readonly WorkerRunDto[],
  liveOverrides: ReadonlyMap<string, WorkerRunDto>,
  workerId: string,
  filters: WorkerRunFilterState,
  mode: "replace" | "append",
): WorkerRunDto[] {
  const byId = new Map<string, WorkerRunDto>();
  if (mode === "append") {
    for (const run of existing) {
      byId.set(run.run_id, run);
    }
    for (const run of incomingPage) {
      if (!byId.has(run.run_id) && matchesWorkerRunFilters(run, workerId, filters)) {
        byId.set(run.run_id, run);
      }
    }
  } else {
    for (const run of incomingPage) {
      if (matchesWorkerRunFilters(run, workerId, filters)) {
        byId.set(run.run_id, run);
      }
    }
  }

  for (const [runId, liveRun] of liveOverrides.entries()) {
    if (liveRun.worker_id !== workerId) continue;
    if (matchesWorkerRunFilters(liveRun, workerId, filters)) {
      byId.set(runId, liveRun);
    } else {
      byId.delete(runId);
    }
  }

  return Array.from(byId.values()).sort(compareWorkerRunsNewestFirst);
}

/**
 * Formats an elapsed run duration in milliseconds (`ui_spec.md` §3 `SCR-004`).
 */
export function formatRunDuration(durationMs: number | null): string {
  if (durationMs === null || !Number.isFinite(durationMs) || durationMs < 0) {
    return "—";
  }
  if (durationMs < 1000) {
    return `${Math.round(durationMs)}ms`;
  }
  const totalSec = durationMs / 1000;
  if (totalSec < 60) {
    return `${totalSec.toFixed(1)}s`;
  }
  const mins = Math.floor(totalSec / 60);
  const remSec = Math.round(totalSec % 60);
  return remSec > 0 ? `${mins}m ${remSec}s` : `${mins}m`;
}

/**
 * Formats a token count compactly for dense run history rows.
 */
export function formatTokenCount(count: number): string {
  if (count >= 1_000_000) {
    return `${(count / 1_000_000).toFixed(1)}M`;
  }
  if (count >= 1000) {
    return `${(count / 1000).toFixed(1)}k`;
  }
  return String(Math.round(count));
}

/**
 * Human-readable trigger badge label (`ui_spec.md` §3 `SCR-004`).
 */
export function formatRunTriggerLabel(kind: RunTriggerKind): string {
  switch (kind) {
    case "mention":
      return "Mention";
    case "parallel_ask":
      return "Parallel Ask";
    case "debate":
      return "Debate";
    case "mission":
      return "Mission";
    case "handoff":
      return "Handoff";
    case "ambient":
      return "Ambient";
  }
}

/**
 * Status badge presentation distinguishing silent `NO_REPLY` completions (`SCR-004`, `REQ-006 R8`).
 */
export function formatRunStatusBadge(run: WorkerRunDto): { label: string; badgeClass: string } {
  if (run.suppressed_no_reply && run.status === "succeeded") {
    return { label: "NO_REPLY", badgeClass: "badge-muted" };
  }
  switch (run.status) {
    case "queued":
      return { label: "Queued", badgeClass: "badge-muted" };
    case "running":
      return { label: "Running", badgeClass: "badge-accent" };
    case "succeeded":
      return { label: "Succeeded", badgeClass: "badge-ok" };
    case "failed":
      return { label: "Failed", badgeClass: "badge-error" };
    case "cancelled":
      return { label: "Cancelled", badgeClass: "badge-warn" };
    case "blocked_budget":
      return { label: "Budget Blocked", badgeClass: "badge-warn" };
  }
}
