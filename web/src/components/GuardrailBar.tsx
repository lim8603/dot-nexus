import { useEffect, useState } from "preact/hooks";
import {
  MAX_ROOM_TURN_BUDGET,
  classifyRoomBudget,
  formatRoomLeader,
  getRoomKillSwitchFlags,
  isCurrentHumanLeader,
} from "../lib/guardrails";
import {
  actionNotice,
  activeRoom,
  humansOnline,
  killSwitch,
  loadActiveAdminHumans,
  me,
  pendingControlAction,
  resumeKillSwitchAction,
  setRoomBudgetAction,
  setRoomLeaderAction,
  transferRoomLeaderAction,
  triggerKillSwitchAction,
  workers,
} from "../state/store";
import type { HumanAccountDto, LeaderType } from "../types";

type ActivePopover = "none" | "leader" | "budget";

function encodeLeaderChoice(leaderType: LeaderType, leaderId: string | null): string {
  if (leaderType === "none" || !leaderId) return "none:";
  return `${leaderType}:${leaderId}`;
}

function decodeLeaderChoice(encoded: string): {
  leaderType: LeaderType;
  leaderId: string | null;
} {
  const idx = encoded.indexOf(":");
  if (idx === -1) return { leaderType: "none", leaderId: null };
  const kind = encoded.slice(0, idx);
  const id = encoded.slice(idx + 1);
  if ((kind === "human" || kind === "worker") && id.length > 0) {
    return { leaderType: kind, leaderId: id };
  }
  return { leaderType: "none", leaderId: null };
}

/**
 * Topbar room coordination & guardrail controls (`TASK-008`, `US-004`, `BR-003`, `BR-006`,
 * `BR-007`, `ui_spec.md` §3 `SCR-002`):
 * - Dynamic room leader indicator + Admin force-set / current-leader transfer popover
 * - Autonomous turn budget gauge + Admin inline editor (`0..=50`)
 * - Admin-only Room & Global Kill Switch / Resume controls
 */
export function GuardrailBar() {
  const [popover, setPopover] = useState<ActivePopover>("none");
  const [leaderSelection, setLeaderSelection] = useState<string>("none:");
  const [leaderReason, setLeaderReason] = useState<string>("");
  const [budgetInput, setBudgetInput] = useState<string>("6");
  const [budgetError, setBudgetError] = useState<string | null>(null);
  const [adminHumans, setAdminHumans] = useState<HumanAccountDto[]>([]);

  const currentRoom = activeRoom.value;
  const currentMe = me.value;
  const ks = killSwitch.value;
  const onlineList = humansOnline.value;
  const workerList = workers.value;
  const pending = pendingControlAction.value;

  const isAdmin = currentMe?.role === "admin";
  const canTransfer = !isAdmin && isCurrentHumanLeader(currentRoom, currentMe);
  const canEditLeader = Boolean(currentRoom && (isAdmin || canTransfer));
  const ksFlags = getRoomKillSwitchFlags(ks, currentRoom);
  const budgetStatus = classifyRoomBudget(currentRoom);

  // Close popovers whenever room or role changes.
  useEffect(() => {
    setPopover("none");
    setBudgetError(null);
    setAdminHumans([]);
  }, [currentRoom?.room_id, currentMe?.human_id, currentMe?.role]);

  // Lazily load persisted active Human accounts when Admin opens the leader selector.
  // Routes `401` through `loadActiveAdminHumans` so expired sessions sign out immediately (`REQ-044 R3`).
  useEffect(() => {
    if (popover !== "leader" || !isAdmin) return;
    let cancelled = false;
    void loadActiveAdminHumans().then((activeList) => {
      if (!cancelled && activeList !== null) {
        setAdminHumans(activeList);
      }
    });
    return () => {
      cancelled = true;
    };
  }, [popover, isAdmin]);

  if (!currentRoom) {
    return null;
  }

  // Merge deduplicated Human candidate IDs for the leader picker.
  const humanChoices = new Map<string, string>();
  if (currentMe) {
    humanChoices.set(currentMe.human_id, currentMe.display_name);
  }
  for (const h of onlineList) {
    humanChoices.set(h.human_id, h.display_name);
  }
  if (isAdmin) {
    for (const h of adminHumans) {
      humanChoices.set(h.human_id, h.display_name);
    }
  }
  if (currentRoom.leader_type === "human" && currentRoom.leader_id) {
    if (!humanChoices.has(currentRoom.leader_id)) {
      humanChoices.set(currentRoom.leader_id, currentRoom.leader_id);
    }
  }

  const openLeaderPopover = () => {
    if (popover === "leader") {
      setPopover("none");
      return;
    }
    setLeaderReason("");
    if (isAdmin) {
      setLeaderSelection(encodeLeaderChoice(currentRoom.leader_type, currentRoom.leader_id));
    } else {
      // Transfer requires a target other than `none`.
      const firstWorker = workerList[0];
      const otherHuman = Array.from(humanChoices.keys()).find(
        (id) => id !== currentMe?.human_id,
      );
      if (firstWorker) {
        setLeaderSelection(`worker:${firstWorker.worker_id}`);
      } else if (otherHuman) {
        setLeaderSelection(`human:${otherHuman}`);
      } else {
        setLeaderSelection("");
      }
    }
    setPopover("leader");
  };

  const openBudgetPopover = () => {
    if (popover === "budget") {
      setPopover("none");
      return;
    }
    setBudgetInput(String(currentRoom.turn_budget));
    setBudgetError(null);
    setPopover("budget");
  };

  const handleLeaderSubmit = async (e: Event) => {
    e.preventDefault();
    const { leaderType, leaderId } = decodeLeaderChoice(leaderSelection);
    const reason = leaderReason.trim() || undefined;
    if (isAdmin) {
      const updated = await setRoomLeaderAction(currentRoom.room_id, {
        leader_type: leaderType,
        leader_id: leaderType === "none" ? null : leaderId,
        reason,
      });
      if (updated) setPopover("none");
      return;
    }
    if (canTransfer && (leaderType === "human" || leaderType === "worker") && leaderId) {
      const updated = await transferRoomLeaderAction(currentRoom.room_id, {
        target_type: leaderType,
        target_id: leaderId,
        reason,
      });
      if (updated) setPopover("none");
    }
  };

  const handleBudgetSubmit = async (e: Event) => {
    e.preventDefault();
    const trimmed = budgetInput.trim();
    if (!/^\d+$/.test(trimmed)) {
      setBudgetError(`Enter an integer between 0 and ${MAX_ROOM_TURN_BUDGET}.`);
      return;
    }
    const parsed = Number.parseInt(trimmed, 10);
    if (Number.isNaN(parsed) || parsed < 0 || parsed > MAX_ROOM_TURN_BUDGET) {
      setBudgetError(`Turn budget must be between 0 and ${MAX_ROOM_TURN_BUDGET}.`);
      return;
    }
    setBudgetError(null);
    const updated = await setRoomBudgetAction(currentRoom.room_id, parsed);
    if (updated) setPopover("none");
  };

  const budgetBadgeClass =
    budgetStatus === "reached"
      ? "badge-warn"
      : budgetStatus === "disabled"
        ? "badge-muted"
        : "badge-muted";

  const leaderLabel = formatRoomLeader(currentRoom);

  return (
    <div class="guardrail-controls">
      {/* Leader control */}
      <div class="popover-anchor">
        {canEditLeader ? (
          <button
            type="button"
            class={`btn btn-ghost btn-sm guardrail-pill ${
              currentRoom.leader_type !== "none" ? "guardrail-pill-active" : ""
            }`}
            onClick={openLeaderPopover}
            disabled={pending !== null}
            title={
              isAdmin
                ? "Change room dynamic leader (Admin)"
                : "Transfer your room leadership to another participant"
            }
          >
            Leader: {leaderLabel} {canTransfer ? "(Transfer)" : "▾"}
          </button>
        ) : (
          <span class="badge badge-muted">Leader: {leaderLabel}</span>
        )}

        {popover === "leader" && canEditLeader && (
          <form class="control-popover" onSubmit={handleLeaderSubmit}>
            <div class="popover-title">
              {isAdmin ? `Set Leader (#${currentRoom.name})` : `Transfer Leadership (#${currentRoom.name})`}
            </div>
            <label class="field-label" for="leader-select">
              Target
            </label>
            <select
              id="leader-select"
              class="input input-sm"
              value={leaderSelection}
              onChange={(e) =>
                setLeaderSelection((e.currentTarget as HTMLSelectElement).value)
              }
              disabled={pending !== null}
            >
              {isAdmin && <option value="none:">Unassigned (None)</option>}
              {(workerList.length > 0 ||
                (currentRoom.leader_type === "worker" && currentRoom.leader_id)) && (
                <optgroup label="Workers">
                  {workerList.map((w) => (
                    <option key={w.worker_id} value={`worker:${w.worker_id}`}>
                      @{w.worker_id} ({w.status})
                    </option>
                  ))}
                  {currentRoom.leader_type === "worker" &&
                    currentRoom.leader_id &&
                    !workerList.some((w) => w.worker_id === currentRoom.leader_id) && (
                      <option value={`worker:${currentRoom.leader_id}`}>
                        @{currentRoom.leader_id} (offline)
                      </option>
                    )}
                </optgroup>
              )}
              <optgroup label="Humans">
                {Array.from(humanChoices.entries())
                  .filter(([id]) => isAdmin || id !== currentMe?.human_id)
                  .sort(([a], [b]) => a.localeCompare(b))
                  .map(([id, name]) => (
                    <option key={id} value={`human:${id}`}>
                      {name} (@{id})
                    </option>
                  ))}
              </optgroup>
            </select>

            <input
              type="text"
              class="input input-sm"
              placeholder="Reason (optional)"
              value={leaderReason}
              maxLength={512}
              onInput={(e) => setLeaderReason((e.currentTarget as HTMLInputElement).value)}
              disabled={pending !== null}
            />

            <div class="popover-actions">
              <button
                type="button"
                class="btn btn-ghost btn-xs"
                onClick={() => setPopover("none")}
              >
                Cancel
              </button>
              <button
                type="submit"
                class="btn btn-primary btn-xs"
                disabled={pending !== null || (!isAdmin && !leaderSelection)}
              >
                {pending?.startsWith("leader:")
                  ? "Saving..."
                  : isAdmin
                    ? "Apply Leader"
                    : "Transfer"}
              </button>
            </div>
          </form>
        )}
      </div>

      {/* Turn Budget control */}
      <div class="popover-anchor">
        {isAdmin ? (
          <button
            type="button"
            class={`badge ${budgetBadgeClass} badge-btn`}
            onClick={openBudgetPopover}
            disabled={pending !== null}
            title="Edit room autonomous turn budget (0..50, Admin)"
          >
            Turns: {currentRoom.auto_turn_count}/{currentRoom.turn_budget}
            {budgetStatus === "disabled" ? " (Off)" : ""} ▾
          </button>
        ) : (
          <span class={`badge ${budgetBadgeClass}`}>
            Turns: {currentRoom.auto_turn_count}/{currentRoom.turn_budget}
            {budgetStatus === "disabled" ? " (Off)" : ""}
          </span>
        )}

        {popover === "budget" && isAdmin && (
          <form class="control-popover" onSubmit={handleBudgetSubmit}>
            <div class="popover-title">Turn Budget (#{currentRoom.name})</div>
            <label class="field-label" for="room-budget-input">
              Max autonomous turns (0–{MAX_ROOM_TURN_BUDGET})
            </label>
            <input
              id="room-budget-input"
              type="number"
              min={0}
              max={MAX_ROOM_TURN_BUDGET}
              step={1}
              class="input input-sm"
              value={budgetInput}
              onInput={(e) => setBudgetInput((e.currentTarget as HTMLInputElement).value)}
              disabled={pending !== null}
            />
            {budgetError && <div class="popover-error">{budgetError}</div>}
            <div class="popover-actions">
              <button
                type="button"
                class="btn btn-ghost btn-xs"
                onClick={() => setPopover("none")}
              >
                Cancel
              </button>
              <button type="submit" class="btn btn-primary btn-xs" disabled={pending !== null}>
                {pending?.startsWith("budget:") ? "Saving..." : "Save Budget"}
              </button>
            </div>
          </form>
        )}
      </div>

      {/* Kill Switch & Resume controls (Admin ONLY) */}
      {isAdmin && (
        <div class="kill-controls" aria-label="Kill switch controls">
          {ksFlags.roomActive ? (
            <button
              type="button"
              class="btn btn-ok btn-sm"
              disabled={pending !== null}
              onClick={() =>
                void resumeKillSwitchAction({
                  scope: "room",
                  room_id: currentRoom.room_id,
                })
              }
              title={`Resume autonomous dispatch for #${currentRoom.name}`}
            >
              {pending === `resume:room:${currentRoom.room_id}`
                ? "Resuming..."
                : `Resume #${currentRoom.name}`}
            </button>
          ) : (
            <button
              type="button"
              class="btn btn-danger btn-sm"
              disabled={pending !== null}
              onClick={() =>
                void triggerKillSwitchAction({
                  scope: "room",
                  room_id: currentRoom.room_id,
                })
              }
              title={`Stop all autonomous runs and threads in #${currentRoom.name}`}
            >
              {pending === `kill:room:${currentRoom.room_id}` ? "Stopping..." : "Stop Room"}
            </button>
          )}

          {ksFlags.globalActive ? (
            <button
              type="button"
              class="btn btn-ok btn-sm"
              disabled={pending !== null}
              onClick={() => void resumeKillSwitchAction({ scope: "global" })}
              title="Resume global hub autonomous dispatch"
            >
              {pending === "resume:global:global" ? "Resuming..." : "Resume Global"}
            </button>
          ) : (
            <button
              type="button"
              class="btn btn-danger btn-sm"
              disabled={pending !== null}
              onClick={() => void triggerKillSwitchAction({ scope: "global" })}
              title="Emergency global Kill Switch across all rooms"
            >
              {pending === "kill:global:global" ? "Stopping..." : "Kill All"}
            </button>
          )}
        </div>
      )}
    </div>
  );
}

/**
 * Full-width status banners rendered beneath the topbar for Kill Switch, Turn Budget exhaustion,
 * and Admin control action feedback (`ui_spec.md` §3 `SCR-002`).
 */
export function GuardrailBanners() {
  const currentRoom = activeRoom.value;
  const currentMe = me.value;
  const ks = killSwitch.value;
  const pending = pendingControlAction.value;
  const notice = actionNotice.value;

  const isAdmin = currentMe?.role === "admin";
  const ksFlags = getRoomKillSwitchFlags(ks, currentRoom);
  const budgetStatus = classifyRoomBudget(currentRoom);

  const scopeLabel =
    ksFlags.globalActive && ksFlags.roomActive
      ? `Global + #${currentRoom?.name ?? ""}`
      : ksFlags.globalActive
        ? "Global"
        : `#${currentRoom?.name ?? ""}`;

  return (
    <>
      {ksFlags.anyActive && (
        <div class="banner banner-error" role="alert">
          <span>
            Kill Switch active ({scopeLabel}) — autonomous dispatches are paused until an Admin
            explicitly resumes.
          </span>
          {isAdmin && (
            <div class="banner-actions">
              {ksFlags.roomActive && currentRoom && (
                <button
                  type="button"
                  class="btn btn-ok btn-xs"
                  disabled={pending !== null}
                  onClick={() =>
                    void resumeKillSwitchAction({
                      scope: "room",
                      room_id: currentRoom.room_id,
                    })
                  }
                >
                  Resume #{currentRoom.name}
                </button>
              )}
              {ksFlags.globalActive && (
                <button
                  type="button"
                  class="btn btn-ok btn-xs"
                  disabled={pending !== null}
                  onClick={() => void resumeKillSwitchAction({ scope: "global" })}
                >
                  Resume Global
                </button>
              )}
            </div>
          )}
        </div>
      )}

      {!ksFlags.anyActive && budgetStatus === "reached" && currentRoom && (
        <div class="banner banner-warn" role="status">
          <span>
            Autonomous turn budget reached ({currentRoom.auto_turn_count}/{currentRoom.turn_budget}
            ) — Human confirmation required (send a message to reset; blocked runs do not
            auto-resume).
          </span>
        </div>
      )}

      {!ksFlags.anyActive && budgetStatus === "disabled" && currentRoom && (
        <div class="banner banner-muted" role="status">
          <span>
            Worker-to-worker autonomous turns are disabled in #{currentRoom.name} (turn budget 0).
          </span>
        </div>
      )}

      {notice && (
        <div class="banner banner-ok" role="status">
          <span>{notice}</span>
          <button
            type="button"
            class="btn btn-ghost btn-xs"
            onClick={() => {
              actionNotice.value = null;
            }}
          >
            Dismiss
          </button>
        </div>
      )}
    </>
  );
}
