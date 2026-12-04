import { useEffect, useState } from "preact/hooks";
import { formatRemainingTtl, sortWaitersFifo } from "../lib/guardrails";
import {
  forceReleaseLockAction,
  locks,
  me,
  pendingControlAction,
  refreshLocks,
  removeLockWaiterAction,
  waiters,
} from "../state/store";

/**
 * Left sidebar Shared Resource Locks & FIFO Wait Queue panel (`TASK-008`, `US-003`, `ADR-004`,
 * `ui_spec.md` §3 `SCR-002`).
 */
export function LocksPanel() {
  const [nowMs, setNowMs] = useState<number>(() => Date.now());
  const [refreshing, setRefreshing] = useState<boolean>(false);

  const lockList = locks.value;
  const waiterList = waiters.value;
  const isAdmin = me.value?.role === "admin";
  const pending = pendingControlAction.value;
  const hasEntries = lockList.length > 0 || waiterList.length > 0;

  useEffect(() => {
    if (!hasEntries) return;
    setNowMs(Date.now());
    const id = window.setInterval(() => {
      setNowMs(Date.now());
    }, 1000);
    return () => window.clearInterval(id);
  }, [hasEntries]);

  const handleRefresh = async () => {
    setRefreshing(true);
    try {
      await refreshLocks();
    } finally {
      setRefreshing(false);
    }
  };

  return (
    <section class="panel-section" aria-label="Shared resource locks">
      <div class="panel-head">
        <h3>Shared Locks ({lockList.length})</h3>
        <button
          type="button"
          class="btn btn-ghost btn-xs"
          disabled={refreshing}
          onClick={() => void handleRefresh()}
          title="Refresh shared locks and trigger server-side expiry sweep"
        >
          {refreshing ? "..." : "Refresh"}
        </button>
      </div>

      {lockList.length === 0 ? (
        <p class="muted small-note">No active resource locks.</p>
      ) : (
        <ul class="lock-list">
          {lockList.map((lk) => {
            const fifo = sortWaitersFifo(waiterList, lk.resource_name);
            const ttl = formatRemainingTtl(lk.expires_at, nowMs);
            const releaseKey = `lock:${lk.resource_name}`;
            const isReleasing = pending === releaseKey;
            return (
              <li key={lk.resource_name} class="lock-card">
                <div class="lock-title">
                  <strong>{lk.resource_name}</strong>
                  <span class="muted lock-lease">lease #{lk.lease_id}</span>
                </div>

                <div class="lock-row">
                  <span class="muted">Owner: @{lk.owner_worker_id}</span>
                  <span
                    class={`badge ${
                      ttl.expired
                        ? "badge-error"
                        : ttl.urgent
                          ? "badge-warn"
                          : "badge-muted"
                    }`}
                    title={`Expires at ${lk.expires_at}`}
                  >
                    {ttl.expired ? "Expired" : `TTL ${ttl.label}`}
                  </span>
                </div>

                {lk.reason && <div class="lock-reason">{lk.reason}</div>}

                {fifo.length > 0 && (
                  <div class="lock-queue">
                    <div class="muted lock-queue-label">FIFO Queue ({fifo.length})</div>
                    <ol class="lock-waiter-list">
                      {fifo.map((w, idx) => {
                        const wTtl = formatRemainingTtl(w.expires_at, nowMs);
                        const wKey = `waiter:${lk.resource_name}:${w.worker_id}`;
                        return (
                          <li key={`${w.resource_name}-${w.seq}`} class="lock-waiter-item">
                            <span>
                              #{idx + 1} @{w.worker_id}
                            </span>
                            <span class="muted lock-waiter-ttl">{wTtl.label}</span>
                            {isAdmin && (
                              <button
                                type="button"
                                class="btn btn-ghost btn-xs"
                                disabled={pending !== null}
                                onClick={() =>
                                  void removeLockWaiterAction(lk.resource_name, w.worker_id)
                                }
                                title={`Remove @${w.worker_id} from '${lk.resource_name}' queue`}
                                aria-label={`Remove @${w.worker_id} from ${lk.resource_name} queue`}
                              >
                                {pending === wKey ? "..." : "×"}
                              </button>
                            )}
                          </li>
                        );
                      })}
                    </ol>
                  </div>
                )}

                {isAdmin && (
                  <div class="lock-actions">
                    <button
                      type="button"
                      class="btn btn-danger btn-xs"
                      disabled={pending !== null}
                      onClick={() => void forceReleaseLockAction(lk.resource_name)}
                    >
                      {isReleasing ? "Releasing..." : "Force Release"}
                    </button>
                  </div>
                )}
              </li>
            );
          })}
        </ul>
      )}
    </section>
  );
}
