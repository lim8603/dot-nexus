import type {
  HumanIdentity,
  KillSwitchStateDto,
  LockWaiterDto,
  RoomSummary,
  WorkerSummary,
} from "../types";

/** Maximum room autonomous turn budget enforced by `RoomService` (`BR-006`, `ADR-006`). */
export const MAX_ROOM_TURN_BUDGET = 50;

export type RoomBudgetStatus = "normal" | "reached" | "disabled";

export interface TtlFormatResult {
  label: string;
  remainingSec: number;
  urgent: boolean;
  expired: boolean;
}

/**
 * Formats an RFC3339 lock or waiter expiration timestamp into a compact countdown (`MM:SS` or
 * `HH:MM:SS`) relative to `nowMs` (`ui_spec.md` §3 `SCR-002`).
 */
export function formatRemainingTtl(expiresAtIso: string, nowMs: number): TtlFormatResult {
  const targetMs = Date.parse(expiresAtIso);
  if (Number.isNaN(targetMs)) {
    return { label: "--:--", remainingSec: 0, urgent: false, expired: false };
  }
  const diffSec = Math.ceil((targetMs - nowMs) / 1000);
  if (diffSec <= 0) {
    return { label: "00:00", remainingSec: 0, urgent: true, expired: true };
  }
  const hours = Math.floor(diffSec / 3600);
  const mins = Math.floor((diffSec % 3600) / 60);
  const secs = diffSec % 60;
  const pad = (n: number) => String(n).padStart(2, "0");
  const label =
    hours > 0 ? `${hours}:${pad(mins)}:${pad(secs)}` : `${pad(mins)}:${pad(secs)}`;
  return {
    label,
    remainingSec: diffSec,
    urgent: diffSec <= 30,
    expired: false,
  };
}

/**
 * Returns FIFO waiters for `resourceName` sorted strictly by ascending `seq` (`ADR-004`).
 */
export function sortWaitersFifo(
  waiters: readonly LockWaiterDto[],
  resourceName: string,
): LockWaiterDto[] {
  return waiters
    .filter((w) => w.resource_name === resourceName)
    .slice()
    .sort((a, b) => a.seq - b.seq);
}

/**
 * Returns `true` when the given Human identity is currently the active dynamic leader of `room`
 * and is therefore authorized to call `POST /api/v1/rooms/{room_id}/leader/transfer` (`BR-003`).
 */
export function isCurrentHumanLeader(
  room: RoomSummary | null,
  identity: HumanIdentity | null,
): boolean {
  if (!room || !identity) return false;
  return room.leader_type === "human" && room.leader_id === identity.human_id;
}

/**
 * Returns a human-readable label for the room's dynamic leader (`ui_spec.md` §3).
 */
export function formatRoomLeader(room: RoomSummary | null): string {
  if (!room || room.leader_type === "none" || !room.leader_id) {
    return "Unassigned";
  }
  return room.leader_type === "worker" ? `@${room.leader_id}` : room.leader_id;
}

/**
 * Classifies a room's autonomous turn budget state (`BR-006`, `ADR-006`).
 */
export function classifyRoomBudget(room: RoomSummary | null): RoomBudgetStatus {
  if (!room) return "normal";
  if (room.turn_budget === 0) return "disabled";
  if (room.auto_turn_count >= room.turn_budget) return "reached";
  return "normal";
}

/**
 * Returns whether Kill Switch blocks autonomous dispatches in `room` (either globally or per-room).
 */
export function getRoomKillSwitchFlags(
  ks: KillSwitchStateDto,
  room: RoomSummary | null,
): { globalActive: boolean; roomActive: boolean; anyActive: boolean } {
  const globalActive = ks.global;
  const roomActive =
    room !== null && (room.kill_switch || ks.rooms.includes(room.room_id));
  return {
    globalActive,
    roomActive,
    anyActive: globalActive || roomActive,
  };
}

/**
 * Sorts workers with active online (`idle`/`busy`) workers before `offline`, then alphabetically
 * by `worker_id` so the right sidebar stays scannable and deterministic.
 */
export function sortWorkersForDisplay(workers: readonly WorkerSummary[]): WorkerSummary[] {
  const rank = (status: WorkerSummary["status"]): number => {
    if (status === "busy") return 0;
    if (status === "idle") return 1;
    return 2;
  };
  return workers.slice().sort((a, b) => {
    const diff = rank(a.status) - rank(b.status);
    return diff !== 0 ? diff : a.worker_id.localeCompare(b.worker_id);
  });
}

/**
 * Appends an `@worker-id ` mention cleanly into an existing room draft without duplicating a
 * trailing space.
 */
export function appendWorkerMentionToDraft(draft: string, workerId: string): string {
  const mention = `@${workerId} `;
  if (!draft) return mention;
  if (/\s$/.test(draft)) return `${draft}${mention}`;
  return `${draft} ${mention}`;
}

export interface ParsedHandoffSlashCommand {
  workerId: string;
  note?: string;
}

/**
 * Parses a manual `/handoff @worker-id [optional note]` slash command entered in the room
 * composer (`ADR-005`, `US-006 AC-1`). Returns `null` for ordinary messages or invalid syntax.
 */
export function parseHandoffSlashCommand(draft: string): ParsedHandoffSlashCommand | null {
  const trimmed = draft.trim();
  if (!trimmed.startsWith("/handoff")) return null;
  const match = /^\/handoff\s+@?([a-z0-9][a-z0-9_-]{0,63})(?:\s+([\s\S]+))?$/i.exec(trimmed);
  if (!match || !match[1]) return null;
  const workerId = match[1].toLowerCase();
  const note = match[2]?.trim();
  return note ? { workerId, note } : { workerId };
}
