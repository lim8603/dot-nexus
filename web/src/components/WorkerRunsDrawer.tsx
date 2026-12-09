import { useEffect, useRef, useState } from "preact/hooks";
import { ApiClientError } from "../lib/api";
import {
  DEFAULT_WORKER_RUN_FILTERS,
  applyLiveWorkerRunUpdate,
  formatRunDuration,
  formatRunStatusBadge,
  formatRunTriggerLabel,
  formatTokenCount,
  reconcileWorkerRunsPage,
  type WorkerRunFilterState,
} from "../lib/workerRuns";
import {
  closeWorkerHistory,
  loadWorkerRunsAction,
  rooms,
  subscribeWorkerRunUpdates,
  workerHistoryTargetId,
  workers,
} from "../state/store";
import type { WorkerRunDto, WorkerRunStatus } from "../types";

export interface ThreadJumpFocus {
  messageId?: string | null;
  workerId?: string | null;
}

export interface WorkerRunsDrawerProps {
  onJumpToMessage: (roomId: string, messageId: string, seqId: number | null) => Promise<void>;
  onOpenThread: (roomId: string, threadId: string, focus?: ThreadJumpFocus) => Promise<void>;
}

const RUN_STATUS_OPTIONS: Array<{ value: WorkerRunStatus | "all"; label: string }> = [
  { value: "all", label: "All statuses" },
  { value: "running", label: "Running" },
  { value: "queued", label: "Queued" },
  { value: "succeeded", label: "Succeeded" },
  { value: "failed", label: "Failed" },
  { value: "cancelled", label: "Cancelled" },
  { value: "blocked_budget", label: "Budget Blocked" },
];

function formatRunTimestamp(iso: string): string {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString([], {
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });
}

/**
 * `SCR-004`: Slide-over Worker Run History drawer (`FR-016`, `US-007`, `ui_spec.md` §3).
 *
 * Shows newest-first `worker_runs` with status/room/`NO_REPLY` filtering, live `worker_run.updated`
 * synchronization, immutable adapter/model snapshots, duration/token telemetry, and jump-to-source
 * / jump-to-result / open-thread navigation.
 */
export function WorkerRunsDrawer({ onJumpToMessage, onOpenThread }: WorkerRunsDrawerProps) {
  const targetWorkerId = workerHistoryTargetId.value;
  const roomList = rooms.value;
  const workerSummary = targetWorkerId
    ? workers.value.find((w) => w.worker_id === targetWorkerId) ?? null
    : null;

  const [filters, setFilters] = useState<WorkerRunFilterState>(DEFAULT_WORKER_RUN_FILTERS);
  const [runs, setRuns] = useState<WorkerRunDto[]>([]);
  const [loading, setLoading] = useState(false);
  const [loadingMore, setLoadingMore] = useState(false);
  const [hasMore, setHasMore] = useState(false);
  const [nextCursor, setNextCursor] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [refreshNonce, setRefreshNonce] = useState(0);
  const [jumpingKey, setJumpingKey] = useState<string | null>(null);

  const loadMoreAbortRef = useRef<AbortController | null>(null);
  const filtersRef = useRef<WorkerRunFilterState>(filters);
  filtersRef.current = filters;
  /**
   * Per-request-generation overlay of live `worker_run.updated` events observed since the active
   * worker/filter/refresh query began (`REQ-083 R1`). Re-applied on both first-page/refresh and
   * older-page REST responses so delayed HTTP snapshots never revert newer WS transitions.
   */
  const liveOverridesRef = useRef<Map<string, WorkerRunDto>>(new Map());
  const requestGenRef = useRef<number>(0);

  // Reset filters when switching target worker or closing drawer.
  useEffect(() => {
    setFilters(DEFAULT_WORKER_RUN_FILTERS);
    filtersRef.current = DEFAULT_WORKER_RUN_FILTERS;
    setRuns([]);
    setHasMore(false);
    setNextCursor(null);
    setError(null);
    setJumpingKey(null);
    liveOverridesRef.current = new Map();
    requestGenRef.current += 1;
  }, [targetWorkerId]);

  // Close drawer on Escape key.
  useEffect(() => {
    if (!targetWorkerId) return;
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        closeWorkerHistory();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [targetWorkerId]);

  // Subscribe synchronously to live `worker_run.updated` frames so every transition is recorded
  // in `liveOverridesRef` without microtask coalescing (`REQ-083 R1`).
  useEffect(() => {
    if (!targetWorkerId) return;
    return subscribeWorkerRunUpdates((liveRun) => {
      if (liveRun.worker_id !== targetWorkerId) return;
      liveOverridesRef.current.set(liveRun.run_id, liveRun);
      setRuns((prev) =>
        applyLiveWorkerRunUpdate(prev, liveRun, targetWorkerId, filtersRef.current),
      );
    });
  }, [targetWorkerId]);

  // Fetch initial page whenever target worker, filters, or manual refresh changes.
  useEffect(() => {
    if (!targetWorkerId) return;

    loadMoreAbortRef.current?.abort();
    loadMoreAbortRef.current = null;
    setLoadingMore(false);

    const requestGen = requestGenRef.current + 1;
    requestGenRef.current = requestGen;
    liveOverridesRef.current = new Map();

    const activeFilters: WorkerRunFilterState = {
      status: filters.status,
      roomId: filters.roomId,
      hideNoReply: filters.hideNoReply,
    };

    const controller = new AbortController();
    setLoading(true);
    setError(null);

    void loadWorkerRunsAction(targetWorkerId, {
      status: activeFilters.status === "all" ? undefined : activeFilters.status,
      roomId: activeFilters.roomId || undefined,
      hideNoReply: activeFilters.hideNoReply,
      limit: 50,
      signal: controller.signal,
    })
      .then((res) => {
        if (controller.signal.aborted || res === null || requestGenRef.current !== requestGen) {
          return;
        }
        setRuns((prev) =>
          reconcileWorkerRunsPage(
            prev,
            res.runs,
            liveOverridesRef.current,
            targetWorkerId,
            activeFilters,
            "replace",
          ),
        );
        setHasMore(res.has_more);
        setNextCursor(res.next_before_run_id ?? null);
      })
      .catch((err) => {
        if (controller.signal.aborted || requestGenRef.current !== requestGen) return;
        setError(
          err instanceof ApiClientError ? err.message : "Failed to load worker run history.",
        );
      })
      .finally(() => {
        if (!controller.signal.aborted && requestGenRef.current === requestGen) {
          setLoading(false);
        }
      });

    return () => controller.abort();
  }, [targetWorkerId, filters.status, filters.roomId, filters.hideNoReply, refreshNonce]);

  if (!targetWorkerId) {
    return null;
  }

  const handleLoadMore = async () => {
    if (!nextCursor || loadingMore || loading) return;
    loadMoreAbortRef.current?.abort();
    const controller = new AbortController();
    loadMoreAbortRef.current = controller;
    const requestGen = requestGenRef.current;
    const activeFilters = { ...filtersRef.current };
    setLoadingMore(true);
    setError(null);
    try {
      const res = await loadWorkerRunsAction(targetWorkerId, {
        status: activeFilters.status === "all" ? undefined : activeFilters.status,
        roomId: activeFilters.roomId || undefined,
        hideNoReply: activeFilters.hideNoReply,
        beforeRunId: nextCursor,
        limit: 50,
        signal: controller.signal,
      });
      if (controller.signal.aborted || res === null || requestGenRef.current !== requestGen) {
        return;
      }
      setRuns((prev) =>
        reconcileWorkerRunsPage(
          prev,
          res.runs,
          liveOverridesRef.current,
          targetWorkerId,
          activeFilters,
          "append",
        ),
      );
      setHasMore(res.has_more);
      setNextCursor(res.next_before_run_id ?? null);
    } catch (err) {
      if (!controller.signal.aborted && requestGenRef.current === requestGen) {
        setError(err instanceof ApiClientError ? err.message : "Failed to load older runs.");
      }
    } finally {
      if (!controller.signal.aborted && requestGenRef.current === requestGen) {
        setLoadingMore(false);
      }
    }
  };

  const triggerJumpMessage = async (
    key: string,
    roomId: string,
    messageId: string,
    seqId: number | null,
  ) => {
    setJumpingKey(key);
    try {
      await onJumpToMessage(roomId, messageId, seqId);
    } finally {
      setJumpingKey(null);
    }
  };

  const triggerOpenThread = async (
    key: string,
    roomId: string,
    threadId: string,
    focus?: ThreadJumpFocus,
  ) => {
    setJumpingKey(key);
    try {
      await onOpenThread(roomId, threadId, focus);
    } finally {
      setJumpingKey(null);
    }
  };

  const roomNameById = new Map(roomList.map((r) => [r.room_id, r.name]));

  return (
    <div
      class="drawer-backdrop"
      role="dialog"
      aria-modal="true"
      aria-label={`Run history for @${targetWorkerId}`}
      onClick={(e) => {
        if (e.target === e.currentTarget) {
          closeWorkerHistory();
        }
      }}
    >
      <aside class="drawer-panel">
        <header class="drawer-header">
          <div class="drawer-title-group">
            <div class="drawer-title-row">
              <h2>@{targetWorkerId} · Run History</h2>
              {workerSummary && (
                <span
                  class={`badge ${
                    workerSummary.status === "idle"
                      ? "badge-ok"
                      : workerSummary.status === "busy"
                        ? "badge-accent"
                        : "badge-muted"
                  }`}
                >
                  {workerSummary.status}
                </span>
              )}
            </div>
            {workerSummary && (
              <div class="muted drawer-subtitle">
                {workerSummary.adapter_kind} · {workerSummary.model_id} · {workerSummary.host_name}{" "}
                · gen #{workerSummary.active_generation}
              </div>
            )}
          </div>
          <div class="drawer-header-actions">
            <button
              type="button"
              class="btn btn-ghost btn-sm"
              disabled={loading}
              onClick={() => setRefreshNonce((n) => n + 1)}
              title="Refresh run history"
            >
              {loading ? "Loading..." : "Refresh"}
            </button>
            <button
              type="button"
              class="btn btn-ghost btn-sm"
              onClick={closeWorkerHistory}
              aria-label="Close run history drawer"
            >
              Close
            </button>
          </div>
        </header>

        <section class="drawer-filters" aria-label="Run history filters">
          <label class="drawer-filter-field">
            <span class="sr-only">Filter by status</span>
            <select
              class="input input-sm"
              value={filters.status}
              onChange={(e) =>
                setFilters((prev) => ({
                  ...prev,
                  status: (e.currentTarget as HTMLSelectElement).value as WorkerRunStatus | "all",
                }))
              }
            >
              {RUN_STATUS_OPTIONS.map((opt) => (
                <option key={opt.value} value={opt.value}>
                  {opt.label}
                </option>
              ))}
            </select>
          </label>

          <label class="drawer-filter-field">
            <span class="sr-only">Filter by room</span>
            <select
              class="input input-sm"
              value={filters.roomId}
              onChange={(e) =>
                setFilters((prev) => ({
                  ...prev,
                  roomId: (e.currentTarget as HTMLSelectElement).value,
                }))
              }
            >
              <option value="">All rooms</option>
              {roomList.map((r) => (
                <option key={r.room_id} value={r.room_id}>
                  #{r.name}
                </option>
              ))}
            </select>
          </label>

          <label class="drawer-filter-toggle">
            <input
              type="checkbox"
              checked={filters.hideNoReply}
              onChange={(e) =>
                setFilters((prev) => ({
                  ...prev,
                  hideNoReply: (e.currentTarget as HTMLInputElement).checked,
                }))
              }
            />
            <span>Hide NO_REPLY</span>
          </label>
        </section>

        {error && (
          <div class="alert alert-error drawer-alert" role="alert">
            {error}
          </div>
        )}

        <div class="drawer-body">
          {loading && runs.length === 0 ? (
            <p class="muted empty-feed">Loading run history...</p>
          ) : runs.length === 0 ? (
            <p class="muted empty-feed">
              No runs match the current filters for @{targetWorkerId}.
            </p>
          ) : (
            <ul class="run-history-list">
              {runs.map((run) => {
                const statusBadge = formatRunStatusBadge(run);
                const roomName = roomNameById.get(run.room_id) ?? run.room_id;
                const durationLabel = formatRunDuration(run.duration_ms);
                const hasTokens = run.input_tokens !== null || run.output_tokens !== null;
                const tokenLabel = hasTokens
                  ? `${formatTokenCount(run.input_tokens ?? 0)} in / ${formatTokenCount(
                      run.output_tokens ?? 0,
                    )} out`
                  : null;
                const sourceKey = `src:${run.run_id}`;
                const resultKey = `res:${run.run_id}`;
                const threadKey = `thr:${run.run_id}`;

                return (
                  <li key={run.run_id} class="run-card">
                    <div class="run-card-head">
                      <div class="run-card-badges">
                        <span class="badge badge-muted">
                          {formatRunTriggerLabel(run.trigger_kind)}
                        </span>
                        <span class={`badge ${statusBadge.badgeClass}`}>{statusBadge.label}</span>
                        {run.mission_phase && (
                          <span class="badge badge-muted">{run.mission_phase}</span>
                        )}
                        {run.mission_task_outcome && (
                          <span class="badge badge-muted">{run.mission_task_outcome}</span>
                        )}
                      </div>
                      <time class="muted run-time" dateTime={run.created_at}>
                        {formatRunTimestamp(run.created_at)}
                      </time>
                    </div>

                    <div class="run-preview">
                      {run.prompt_preview.trim().length > 0
                        ? run.prompt_preview
                        : "(No prompt preview recorded)"}
                    </div>

                    {run.error_message && (
                      <div class="run-error-box" role="note">
                        {run.error_message}
                      </div>
                    )}

                    <div class="muted run-meta">
                      <span>#{roomName}</span>
                      <span>
                        {run.adapter_kind} / {run.model_id}
                      </span>
                      <span>gen #{run.generation}</span>
                      <span>Duration: {durationLabel}</span>
                      {tokenLabel && <span>Tokens: {tokenLabel}</span>}
                    </div>

                    <div class="run-actions">
                      {run.trigger_message_id && (
                        <button
                          type="button"
                          class="btn btn-ghost btn-xs"
                          disabled={jumpingKey !== null}
                          onClick={() =>
                            void triggerJumpMessage(
                              sourceKey,
                              run.room_id,
                              run.trigger_message_id!,
                              run.trigger_message_seq_id,
                            )
                          }
                        >
                          {jumpingKey === sourceKey
                            ? "Opening..."
                            : run.trigger_message_seq_id !== null
                              ? `Jump to Source (#${run.trigger_message_seq_id})`
                              : "Jump to Source"}
                        </button>
                      )}

                      {run.result_message_id && run.thread_id === null && (
                        <button
                          type="button"
                          class="btn btn-ghost btn-xs"
                          disabled={jumpingKey !== null}
                          onClick={() =>
                            void triggerJumpMessage(
                              resultKey,
                              run.room_id,
                              run.result_message_id!,
                              run.result_message_seq_id,
                            )
                          }
                        >
                          {jumpingKey === resultKey
                            ? "Opening..."
                            : run.result_message_seq_id !== null
                              ? `Jump to Result (#${run.result_message_seq_id})`
                              : "Jump to Result"}
                        </button>
                      )}

                      {run.thread_id && run.result_message_id && (
                        <button
                          type="button"
                          class="btn btn-ghost btn-xs"
                          disabled={jumpingKey !== null}
                          onClick={() =>
                            void triggerOpenThread(resultKey, run.room_id, run.thread_id!, {
                              messageId: run.result_message_id,
                              workerId: run.worker_id,
                            })
                          }
                        >
                          {jumpingKey === resultKey
                            ? "Opening..."
                            : run.result_message_seq_id !== null
                              ? `Jump to Result (#${run.result_message_seq_id})`
                              : "Jump to Result"}
                        </button>
                      )}

                      {run.thread_id && !run.result_message_id && (
                        <button
                          type="button"
                          class="btn btn-ghost btn-xs"
                          disabled={jumpingKey !== null}
                          onClick={() =>
                            void triggerOpenThread(threadKey, run.room_id, run.thread_id!, {
                              workerId: run.worker_id,
                            })
                          }
                        >
                          {jumpingKey === threadKey ? "Opening..." : "Open Thread"}
                        </button>
                      )}
                    </div>
                  </li>
                );
              })}
            </ul>
          )}

          {hasMore && nextCursor && (
            <div class="drawer-load-more">
              <button
                type="button"
                class="btn btn-ghost btn-sm"
                disabled={loadingMore || loading}
                onClick={() => void handleLoadMore()}
              >
                {loadingMore ? "Loading older runs..." : "Load older runs"}
              </button>
            </div>
          )}
        </div>
      </aside>
    </div>
  );
}
