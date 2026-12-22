import { isCurrentHumanLeader, sortWorkersForDisplay } from "../lib/guardrails";
import { AmbientSettings } from "./AmbientSettings";
import { LocalLlmSettings } from "./LocalLlmSettings";
import {
  activeRoom,
  activeRoomId,
  authMode,
  humansOnline,
  insertWorkerMention,
  kickWorkerAction,
  me,
  openWorkerHistory,
  pendingControlAction,
  rooms,
  setRoomLeaderAction,
  transferRoomLeaderAction,
  triggerWorkerHandoffAction,
  workerHandoffStates,
  workers,
} from "../state/store";

export interface WorkersPanelProps {
  onMentionInserted?: () => void;
}

/**
 * Right sidebar Multi-Human Presence & Active Workers basic panel (`TASK-008`, `US-003`, `US-004`,
 * `ui_spec.md` §3 `SCR-002`).
 */
export function WorkersPanel({ onMentionInserted }: WorkersPanelProps) {
  const currentRoom = activeRoom.value;
  const currentRoomId = activeRoomId.value;
  const currentMe = me.value;
  const pending = pendingControlAction.value;
  const isAdmin = currentMe?.role === "admin";
  const canTransfer = !isAdmin && isCurrentHumanLeader(currentRoom, currentMe);
  const sortedWorkers = sortWorkersForDisplay(workers.value);

  return (
    <>
      <section class="panel-section" aria-label="Online humans">
        <div class="panel-head">
          <h3>Online Humans ({humansOnline.value.length})</h3>
        </div>
        <ul class="presence-list">
          {humansOnline.value.map((h) => {
            const isLeader =
              currentRoom?.leader_type === "human" && currentRoom.leader_id === h.human_id;
            return (
              <li key={h.human_id} class="presence-item">
                <span class="status-dot dot-online" />
                <span class="presence-name">{h.display_name}</span>
                {isLeader && <span class="badge badge-warn">Leader</span>}
                <span class={`badge ${h.role === "admin" ? "badge-accent" : "badge-muted"}`}>
                  {h.role}
                </span>
                {h.active_room_id && (
                  <span class="muted presence-room">
                    #
                    {rooms.value.find((r) => r.room_id === h.active_room_id)?.name ??
                      h.active_room_id}
                  </span>
                )}
              </li>
            );
          })}
        </ul>
      </section>

      <section class="panel-section" aria-label="Workers">
        <div class="panel-head">
          <h3>Workers ({sortedWorkers.length})</h3>
          {isAdmin && (
            <div class="panel-head-actions">
              <AmbientSettings key={`ambient:${currentMe.human_id}`} />
              {authMode.value.auth_enabled && <LocalLlmSettings key={currentMe.human_id} />}
            </div>
          )}
        </div>
        {sortedWorkers.length === 0 ? (
          <p class="muted small-note">
            No workers connected yet.
          </p>
        ) : (
          <ul class="worker-list">
            {sortedWorkers.map((w) => {
              const dotClass =
                w.status === "idle"
                  ? "dot-online"
                  : w.status === "busy"
                    ? "dot-busy"
                    : "dot-offline";
              const ctxPct =
                w.context_pct !== null
                  ? Math.min(100, Math.max(0, Math.round(w.context_pct)))
                  : null;
              const ctxFillClass =
                ctxPct !== null && ctxPct >= 90
                  ? "ctx-fill ctx-fill-error"
                  : ctxPct !== null && ctxPct >= 75
                    ? "ctx-fill ctx-fill-warn"
                    : "ctx-fill";
              const isRoomLeader =
                currentRoom?.leader_type === "worker" && currentRoom.leader_id === w.worker_id;
              const listensHere = currentRoom?.ambient_worker_ids.includes(w.worker_id);
              const kickKey = `kick:${w.worker_id}`;
              const handoffKey = `handoff:${w.worker_id}`;
              const hs = workerHandoffStates.value[w.worker_id];
              const isHandingOff =
                Boolean(w.handoff_requested) ||
                hs?.status === "scheduled" ||
                hs?.status === "pending";
              const handoffLabel =
                pending === handoffKey
                  ? "Starting..."
                  : hs?.status === "scheduled"
                    ? "Handoff Scheduled"
                    : isHandingOff
                      ? "Handing Off..."
                      : "Handoff";

              return (
                <li
                  key={w.worker_id}
                  class={`worker-card ${isRoomLeader ? "worker-card-leader" : ""}`}
                >
                  <div class="worker-head">
                    <div class="worker-identity">
                      <span class={`status-dot ${dotClass}`} />
                      <strong>@{w.worker_id}</strong>
                      {isRoomLeader && <span class="badge badge-warn">Leader</span>}
                      {listensHere && (
                        <span class="badge badge-accent" title={`Ambient listener in #${currentRoom?.name}`}>
                          🎧 Listening
                        </span>
                      )}
                      {isHandingOff && (
                        <span class="badge badge-accent">
                          {hs?.status === "scheduled" ? "Handoff Queued" : "Handing Off"}
                        </span>
                      )}
                    </div>
                    <span
                      class={`badge ${
                        w.status === "idle"
                          ? "badge-ok"
                          : w.status === "busy"
                            ? "badge-accent"
                            : "badge-muted"
                      }`}
                    >
                      {w.status}
                    </span>
                  </div>

                  <div class="muted worker-sub">
                    {w.adapter_kind} · {w.model_id} · {w.host_name} · gen #{w.active_generation}
                    {w.mode === "mcp_only" ? " · mcp" : ""}
                  </div>

                  {ctxPct !== null && (
                    <div class="ctx-wrap">
                      <div class="ctx-label">
                        <span>Context ({w.context_metric_kind ?? "est"})</span>
                        <span>{ctxPct}%</span>
                      </div>
                      <div class="ctx-bar">
                        <div class={ctxFillClass} style={{ width: `${ctxPct}%` }} />
                      </div>
                    </div>
                  )}

                  {w.skills.length > 0 && (
                    <div class="skill-chips">
                      {w.skills.map((s) => (
                        <span key={s} class="badge badge-muted">
                          {s}
                        </span>
                      ))}
                    </div>
                  )}

                  <div class="worker-actions">
                    <button
                      type="button"
                      class="btn btn-ghost btn-xs"
                      onClick={() => {
                        insertWorkerMention(currentRoomId, w.worker_id);
                        onMentionInserted?.();
                      }}
                      title={`Insert @${w.worker_id} into message composer`}
                    >
                      @Mention
                    </button>

                    <button
                      type="button"
                      class="btn btn-ghost btn-xs"
                      onClick={() => openWorkerHistory(w.worker_id)}
                      title={`Inspect run history for @${w.worker_id}`}
                    >
                      History
                    </button>

                    {w.status !== "offline" && (
                      <button
                        type="button"
                        class="btn btn-ghost btn-xs"
                        disabled={pending !== null || isHandingOff}
                        onClick={() =>
                          void triggerWorkerHandoffAction(w.worker_id, {
                            trigger_kind: "manual",
                            room_id: currentRoomId,
                          })
                        }
                        title={
                          w.mode === "mcp_only"
                            ? `@${w.worker_id} is mcp_only (click for manual summary prompt)`
                            : `Start two-phase context handoff for @${w.worker_id}`
                        }
                      >
                        {handoffLabel}
                      </button>
                    )}

                    {isAdmin && currentRoom && !isRoomLeader && (
                      <button
                        type="button"
                        class="btn btn-ghost btn-xs"
                        disabled={pending !== null}
                        onClick={() =>
                          void setRoomLeaderAction(currentRoom.room_id, {
                            leader_type: "worker",
                            leader_id: w.worker_id,
                          })
                        }
                        title={`Assign @${w.worker_id} as #${currentRoom.name} leader`}
                      >
                        Set Leader
                      </button>
                    )}

                    {canTransfer && currentRoom && !isRoomLeader && (
                      <button
                        type="button"
                        class="btn btn-ghost btn-xs"
                        disabled={pending !== null}
                        onClick={() =>
                          void transferRoomLeaderAction(currentRoom.room_id, {
                            target_type: "worker",
                            target_id: w.worker_id,
                          })
                        }
                        title={`Transfer #${currentRoom.name} leadership to @${w.worker_id}`}
                      >
                        Transfer
                      </button>
                    )}

                    {isAdmin && w.status !== "offline" && (
                      <button
                        type="button"
                        class="btn btn-danger btn-xs"
                        disabled={pending !== null}
                        onClick={() => void kickWorkerAction(w.worker_id)}
                        title={`Force-disconnect @${w.worker_id}`}
                      >
                        {pending === kickKey ? "Kicking..." : "Kick"}
                      </button>
                    )}
                  </div>
                </li>
              );
            })}
          </ul>
        )}
      </section>
    </>
  );
}
