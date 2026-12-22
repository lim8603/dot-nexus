import { computed, signal } from "@preact/signals";
import {
  ApiClientError,
  adminForceReleaseLock,
  adminKickWorker,
  adminListHumans,
  adminRemoveLockWaiter,
  adminResumeKillSwitch,
  adminSetRoomBudget,
  adminSetRoomLeader,
  adminTriggerKillSwitch,
  createNoAuthSession,
  createParallelAsk,
  createRoom,
  concludeThread,
  getAuthMe,
  getAuthMode,
  listLocks,
  listMessages,
  listRoomThreads,
  listWorkerRuns,
  loginWithToken,
  logoutSession,
  postMessage,
  readThread,
  sendMissionCommand,
  transferRoomLeader,
  triggerWorkerHandoff,
  uploadRoomFile,
  type ListMessagesOptions,
  type ListWorkerRunsOptions,
} from "../lib/api";
import {
  appendWorkerMentionToDraft,
  parseHandoffSlashCommand,
} from "../lib/guardrails";
import { UiWsClient, type SessionProbeResult, type WsConnectionState } from "../lib/ws";
import type {
  AmbientUpdatedPayload,
  AttachmentDto,
  AuthModeResponse,
  CreateRoomRequest,
  HumanAccountDto,
  HumanIdentity,
  HumanPresenceDto,
  KillSwitchRequest,
  KillSwitchResponse,
  KillSwitchStateDto,
  LockWaiterDto,
  MessageDto,
  MessageListResponse,
  ReleaseLockResponse,
  ResourceLockDto,
  ResumeKillSwitchRequest,
  RoomSummary,
  SetRoomLeaderRequest,
  MissionCommand,
  MissionOptions,
  ParallelAskRequest,
  ThreadDetail,
  ThreadDto,
  ThreadStreamDelta,
  TransferLeaderRequest,
  TriggerHandoffRequest,
  TriggerHandoffResponse,
  UiServerFrame,
  WorkerKickResponse,
  WorkerRunDto,
  WorkerRunListResponse,
  WorkerSummary,
} from "../types";

export interface RoomJumpFocusWindow {
  targetMessageId: string;
  targetSeqId: number;
  messages: MessageDto[];
}

export interface RoomTimelineState {
  messages: MessageDto[];
  loaded: boolean;
  loading: boolean;
  loadingOlder: boolean;
  hasMore: boolean;
  oldestCursor: number | null;
  /** Highest known seq across all timelines of this room when fully synchronized. */
  lastRoomSeq: number;
  /** `true` after a WS disconnect/lag until replay finishes with `has_more === false` (`REQ-030 R2`). */
  stale: boolean;
  /** Monotonic generation incremented on each disconnect/lag so in-flight resyncs re-check newer gaps. */
  staleEpoch: number;
  /** Frozen replay cursor isolated from live WS events arriving during catch-up (`REQ-030 R2`). */
  resyncCursor: number | null;
  resyncInProgress: boolean;
  resyncError: string | null;
  /**
   * Detached archived slice rendered when jumping directly to an old message whose sequence window
   * is not yet contiguous with the room's latest loaded timeline (`REQ-083 R3`).
   */
  jumpFocusWindow: RoomJumpFocusWindow | null;
}

export interface ActiveUpload {
  id: string;
  roomId: string;
  filename: string;
  loaded: number;
  total: number;
  abort: AbortController;
}

export interface RoomComposerState {
  draft: string;
  stagedAttachments: AttachmentDto[];
  activeUploads: ActiveUpload[];
  sending: boolean;
  error: string | null;
}

export const EMPTY_TIMELINE: RoomTimelineState = {
  messages: [],
  loaded: false,
  loading: false,
  loadingOlder: false,
  hasMore: false,
  oldestCursor: null,
  lastRoomSeq: 0,
  stale: false,
  staleEpoch: 0,
  resyncCursor: null,
  resyncInProgress: false,
  resyncError: null,
  jumpFocusWindow: null,
};

export const EMPTY_COMPOSER: RoomComposerState = {
  draft: "",
  stagedAttachments: [],
  activeUploads: [],
  sending: false,
  error: null,
};

/**
 * Pure helper that merges incoming messages into an ascending `seq_id` list with strict
 * deduplication by `seq_id` (`REQ-026 R4`, `REQ-027 R2`).
 */
export function mergeMessagesAsc(
  existing: readonly MessageDto[],
  incoming: readonly MessageDto[],
): MessageDto[] {
  if (incoming.length === 0) return existing.slice();
  const bySeq = new Map<number, MessageDto>();
  for (const m of existing) {
    bySeq.set(m.seq_id, m);
  }
  for (const m of incoming) {
    bySeq.set(m.seq_id, m);
  }
  return Array.from(bySeq.values()).sort((a, b) => a.seq_id - b.seq_id);
}

/**
 * Pure helper that computes the highest `seq_id` seen across all timelines of a room.
 */
export function computeMaxSeq(currentMax: number, items: readonly MessageDto[]): number {
  let maxSeq = currentMax;
  for (const m of items) {
    if (m.seq_id > maxSeq) maxSeq = m.seq_id;
  }
  return maxSeq;
}

/**
 * Marks every previously loaded room timeline as `stale` on WS reconnect, freezing each room's
 * `resyncCursor` at its pre-disconnect `lastRoomSeq` so concurrent live events never advance
 * past an un-replayed gap (`REQ-030 R2`).
 */
export function markLoadedTimelinesStale(
  current: Record<string, RoomTimelineState>,
): Record<string, RoomTimelineState> {
  const next: Record<string, RoomTimelineState> = {};
  for (const [roomId, tl] of Object.entries(current)) {
    if (tl.loaded) {
      next[roomId] = {
        ...tl,
        stale: true,
        staleEpoch: tl.staleEpoch + 1,
        resyncCursor: tl.resyncCursor ?? tl.lastRoomSeq,
        resyncError: null,
      };
    } else {
      next[roomId] = tl;
    }
  }
  return next;
}

/**
 * Applies a live `message.created` WS event to a room timeline without ever overwriting an
 * active `resyncCursor` while the room is still catching up (`REQ-030 R2`).
 */
export function applyLiveMessageToTimeline(
  prev: RoomTimelineState,
  msg: MessageDto,
): RoomTimelineState {
  const nextMessages =
    msg.thread_id === null ? mergeMessagesAsc(prev.messages, [msg]) : prev.messages;
  return {
    ...prev,
    messages: nextMessages,
    // Keep `lastRoomSeq` synced with newest known seq; `resyncCursor` remains frozen while `stale`.
    lastRoomSeq: computeMaxSeq(prev.lastRoomSeq, [msg]),
  };
}

/**
 * Applies a REST `POST /messages` response to a room timeline for immediate local rendering
 * WITHOUT advancing `lastRoomSeq` or `resyncCursor` (`REQ-031 R1`).
 *
 * Contiguous sequence progress is ONLY confirmed by ordered WS events or authoritative replay
 * pages, so a REST post sent while WS is disconnected (or half-open) can never skip an earlier
 * missed `seq_id`.
 */
export function applyRestPostedMessageToTimeline(
  prev: RoomTimelineState,
  msg: MessageDto,
): RoomTimelineState {
  const nextMessages =
    msg.thread_id === null ? mergeMessagesAsc(prev.messages, [msg]) : prev.messages;
  return {
    ...prev,
    messages: nextMessages,
  };
}

/**
 * Pure composer helper binding a completed upload strictly to its originating `roomId` (`REQ-030 R3`).
 */
export function addStagedAttachmentForRoom(
  map: Record<string, RoomComposerState>,
  roomId: string,
  att: AttachmentDto,
): Record<string, RoomComposerState> {
  const prev = map[roomId] ?? EMPTY_COMPOSER;
  return {
    ...map,
    [roomId]: {
      ...prev,
      stagedAttachments: [...prev.stagedAttachments, att],
    },
  };
}

/**
 * Pure composer helper clearing ONLY the originating room's sent draft & exact sent attachment IDs
 * (preserving any newly uploaded attachments staged while the send request was in flight, `REQ-030 R3`).
 */
export function clearSentComposerStateForRoom(
  map: Record<string, RoomComposerState>,
  roomId: string,
  sentAttachmentIds: readonly string[],
): Record<string, RoomComposerState> {
  const prev = map[roomId] ?? EMPTY_COMPOSER;
  const sentSet = new Set(sentAttachmentIds);
  return {
    ...map,
    [roomId]: {
      ...prev,
      draft: "",
      stagedAttachments: prev.stagedAttachments.filter(
        (a) => !sentSet.has(a.attachment_id),
      ),
      sending: false,
      error: null,
    },
  };
}

export type FetchMessagesPageFn = (
  roomId: string,
  opts: ListMessagesOptions,
) => Promise<MessageListResponse>;

/**
 * Replays ALL missed messages for `roomId` (main + all threads) from `resyncCursor` until
 * `has_more === false` with NO arbitrary 5,000-message cap, advancing `resyncCursor` per page
 * and leaving live WS events isolated (`REQ-030 R2`).
 */
export async function replayRoomUntilCaughtUp(
  roomId: string,
  getTimeline: (id: string) => RoomTimelineState,
  setTimeline: (
    id: string,
    updater: (prev: RoomTimelineState) => RoomTimelineState,
  ) => void,
  fetchPage: FetchMessagesPageFn,
  isCancelled?: () => boolean,
): Promise<void> {
  const initial = getTimeline(roomId);
  if (!initial.loaded || initial.resyncInProgress || isCancelled?.()) {
    return;
  }

  let cursor = initial.resyncCursor ?? initial.lastRoomSeq;
  let observedEpoch = initial.staleEpoch;
  setTimeline(roomId, (prev) => ({
    ...prev,
    stale: true,
    resyncCursor: cursor,
    resyncInProgress: true,
    resyncError: null,
  }));

  try {
    while (true) {
      if (isCancelled?.()) {
        return;
      }
      observedEpoch = getTimeline(roomId).staleEpoch;
      const page = await fetchPage(roomId, {
        afterSeq: cursor,
        includeThreads: true,
        limit: 200,
      });

      if (isCancelled?.()) {
        return;
      }

      const mainMsgs = page.messages.filter((m) => m.thread_id === null);
      const nextCursor = page.next_seq;
      const pageExhausted = !page.has_more || nextCursor === null || nextCursor <= cursor;
      let latestEpoch = observedEpoch;

      setTimeline(roomId, (prev) => {
        latestEpoch = prev.staleEpoch;
        const done = pageExhausted && latestEpoch === observedEpoch;
        const updatedCursor =
          nextCursor !== null && nextCursor > cursor ? nextCursor : cursor;
        return {
          ...prev,
          messages: mergeMessagesAsc(prev.messages, mainMsgs),
          lastRoomSeq: computeMaxSeq(prev.lastRoomSeq, page.messages),
          resyncCursor: done ? null : updatedCursor,
          stale: !done,
          resyncInProgress: !done,
          resyncError: null,
        };
      });

      if (nextCursor !== null && nextCursor > cursor) {
        cursor = nextCursor;
      }

      if (pageExhausted && latestEpoch === observedEpoch) {
        break;
      }
    }
  } catch (err) {
    if (isCancelled?.()) {
      return;
    }
    const message =
      err instanceof Error ? err.message : "Failed to resynchronize room messages.";
    setTimeline(roomId, (prev) => ({
      ...prev,
      stale: true,
      resyncCursor: cursor,
      resyncInProgress: false,
      resyncError: message,
    }));
    throw err;
  }
}

// --- Core reactive signals ---
export const authMode = signal<AuthModeResponse>({
  auth_enabled: true,
  tls_enabled: false,
  is_up_mode: false,
});
export const me = signal<HumanIdentity | null>(null);
export const authReady = signal<boolean>(false);
export const authError = signal<string | null>(null);
export const sessionNotice = signal<string | null>(null);

export const theme = signal<"dark" | "light">(loadInitialTheme());
export const wsState = signal<WsConnectionState>("disconnected");

export const rooms = signal<RoomSummary[]>([]);
export const activeRoomId = signal<string>("general");
export const timelines = signal<Record<string, RoomTimelineState>>({});
export const composers = signal<Record<string, RoomComposerState>>({});
export const humansOnline = signal<HumanPresenceDto[]>([]);
export const workers = signal<WorkerSummary[]>([]);
export const threadRevision = signal(0);
export const threadStreams = signal<Record<string, ThreadStreamDelta>>({});
export const workerHandoffStates = signal<
  Record<string, { handoff_id: string; status: string }>
>({});
const MAX_HANDOFF_STATUS_TRACKED = 256;
const handoffStatusRank = new Map<string, number>();

function handoffStatusToRank(status: string): number {
  switch (status) {
    case "scheduled":
      return 1;
    case "pending":
      return 2;
    case "completed":
    case "failed":
      return 3;
    default:
      return 0;
  }
}

function recordHandoffRank(handoffId: string, rank: number): void {
  if (handoffStatusRank.has(handoffId)) {
    handoffStatusRank.delete(handoffId);
  }
  handoffStatusRank.set(handoffId, rank);
  while (handoffStatusRank.size > MAX_HANDOFF_STATUS_TRACKED) {
    const oldest = handoffStatusRank.keys().next().value;
    if (oldest === undefined) break;
    handoffStatusRank.delete(oldest);
  }
}

/**
 * Monotonically merges `handoff.updated` WS events and `POST /handoff` HTTP `202` responses so a
 * delayed REST `202` resolving after WS `completed`/`failed` never re-inserts a terminal handoff
 * into `workerHandoffStates` or overwrites the completion notice (`REQ-073 R8`).
 */
function applyHandoffStatusUpdate(
  workerId: string,
  handoffId: string,
  status: string,
  source: "ws" | "rest",
): boolean {
  const prevRank = handoffStatusRank.get(handoffId) ?? 0;
  const nextRank = handoffStatusToRank(status);

  // Never regress or re-open a handoff that already reached a terminal state.
  if (prevRank >= 3) {
    return false;
  }
  // Ignore delayed REST `202` when WS already advanced this handoff to an equal/newer phase
  // or when another handoff is already active for this worker.
  if (source === "rest") {
    if (prevRank >= nextRank && nextRank > 0) {
      return false;
    }
    const existing = workerHandoffStates.value[workerId];
    if (existing && existing.handoff_id !== handoffId) {
      return false;
    }
  } else if (nextRank < prevRank) {
    return false;
  }

  recordHandoffRank(handoffId, Math.max(prevRank, nextRank));

  const next = { ...workerHandoffStates.value };
  if (status === "scheduled" || status === "pending") {
    next[workerId] = { handoff_id: handoffId, status };
  } else {
    const existing = next[workerId];
    const latestWorker = workers.value.find((w) => w.worker_id === workerId);
    const supersededByServer =
      latestWorker !== undefined &&
      (!latestWorker.handoff_requested ||
        (latestWorker.handoff_requested_id != null &&
          existing !== undefined &&
          latestWorker.handoff_requested_id !== existing.handoff_id));
    if (!existing || existing.handoff_id === handoffId || supersededByServer) {
      delete next[workerId];
    }
  }
  workerHandoffStates.value = next;
  return true;
}
export const locks = signal<ResourceLockDto[]>([]);
export const waiters = signal<LockWaiterDto[]>([]);
export const killSwitch = signal<KillSwitchStateDto>({ global: false, rooms: [], revision: 0 });

export const adminUsersModalOpen = signal<boolean>(false);
export const workerHistoryTargetId = signal<string | null>(null);
export const latestWorkerRunEvent = signal<WorkerRunDto | null>(null);
export const highlightedMessageId = signal<string | null>(null);
export const pendingMessageJump = signal<{
  roomId: string;
  messageId: string;
  seqId: number | null;
} | null>(null);
export const globalError = signal<string | null>(null);
export const actionNotice = signal<string | null>(null);
export const pendingControlAction = signal<string | null>(null);

export const activeRoom = computed<RoomSummary | null>(() => {
  const list = rooms.value;
  const id = activeRoomId.value;
  return list.find((r) => r.room_id === id) ?? list[0] ?? null;
});

export const activeTimeline = computed<RoomTimelineState>(() => {
  const id = activeRoomId.value;
  return timelines.value[id] ?? EMPTY_TIMELINE;
});

export const activeComposer = computed<RoomComposerState>(() => {
  const id = activeRoomId.value;
  return composers.value[id] ?? EMPTY_COMPOSER;
});

function loadInitialTheme(): "dark" | "light" {
  try {
    const saved = window.localStorage.getItem("dot-nexus-theme");
    if (saved === "light" || saved === "dark") {
      document.documentElement.setAttribute("data-theme", saved);
      return saved;
    }
  } catch {
    // Ignore storage access errors in restricted contexts.
  }
  document.documentElement.setAttribute("data-theme", "dark");
  return "dark";
}

export function toggleTheme(): void {
  const next = theme.value === "dark" ? "light" : "dark";
  theme.value = next;
  document.documentElement.setAttribute("data-theme", next);
  try {
    window.localStorage.setItem("dot-nexus-theme", next);
  } catch {
    // Ignore storage write failures.
  }
}

export async function probeSessionStatus(): Promise<SessionProbeResult> {
  try {
    await getAuthMe();
    return "valid";
  } catch (err) {
    if (err instanceof ApiClientError && err.status === 401) {
      return "revoked";
    }
    return "network_error";
  }
}

/** Monotonic auth session generation used to invalidate in-flight async batches on logout/re-login (`REQ-031 R2`). */
let authGeneration = 0;
/** Monotonic WS connection generation incremented on every disconnect so in-flight room loads know they crossed a gap (`REQ-031 R1`). */
let wsConnectionGeneration = 0;
/**
 * Monotonic lock fetch epoch incremented on every new `GET /locks` request, lock mutation start,
 * accepted WS `lock.updated`/`snapshot.init`, and session reset (`REQ-044 R1`).
 */
let lockFetchEpoch = 0;
/**
 * Highest server-authoritative `hub_state.lock_revision` applied in the current session,
 * rejecting older REST responses, delayed WS `lock.updated` frames, and stale `snapshot.init`
 * frames in BOTH directions (`REQ-045 R2`).
 */
let appliedLockRevision = 0;
let hasAuthoritativeLocks = false;
/**
 * Highest server-authoritative `hub_state.kill_switch_revision` applied in the current session,
 * rejecting older REST responses or delayed WS `kill_switch.updated` frames in BOTH directions
 * (`REQ-044 R2`).
 */
let appliedKillSwitchRevision = 0;
let hasAuthoritativeKillSwitch = false;
const roomSyncVersion = new Map<string, number>();
const workerSyncVersion = new Map<string, number>();
/** Synchronous subscribers notified on every `worker_run.updated` WS frame without microtask coalescing (`REQ-083 R1`). */
const workerRunUpdateListeners = new Set<(run: WorkerRunDto) => void>();

export function subscribeWorkerRunUpdates(listener: (run: WorkerRunDto) => void): () => void {
  workerRunUpdateListeners.add(listener);
  return () => {
    workerRunUpdateListeners.delete(listener);
  };
}
const ambientUpdateListeners = new Set<(roomId: string | null) => void>();

/**
 * Notifies when a room's ambient bindings may have changed; `null` means every room, after a
 * snapshot that may cover missed `ambient.updated` frames.
 */
export function subscribeAmbientUpdates(listener: (roomId: string | null) => void): () => void {
  ambientUpdateListeners.add(listener);
  return () => {
    ambientUpdateListeners.delete(listener);
  };
}
/** Batch-level AbortControllers for every active multi-file upload loop (`REQ-031 R2`). */
const activeUploadBatchAborts = new Set<AbortController>();
/** Shared in-flight initial room load promises so reconnect resyncs await completion instead of dropping (`REQ-032 R1`). */
const inFlightRoomLoads = new Map<string, Promise<void>>();
/** Pending logout HTTP request awaited before a rapid re-login to prevent cookie clobbering (`REQ-031 R2`). */
let pendingLogoutPromise: Promise<void> | null = null;

/**
 * Immediately freezes all loaded room resync cursors upon WS disconnect (`REQ-031 R1`).
 * Exported for deterministic unit/regression testing.
 */
export function handleWsDisconnect(): void {
  wsConnectionGeneration += 1;
  timelines.value = markLoadedTimelinesStale(timelines.value);
}

const wsClient = new UiWsClient({
  onStateChange(state) {
    wsState.value = state;
  },
  onFrame(frame, isReconnect) {
    handleWsFrame(frame, isReconnect);
  },
  onDisconnect() {
    handleWsDisconnect();
  },
  onSessionRevoked(reason) {
    handleForcedSignOut(reason);
  },
  verifySession: probeSessionStatus,
});

function invalidateAuthSessionState(): void {
  authGeneration += 1;
  wsConnectionGeneration += 1;
  lockFetchEpoch += 1;
  appliedLockRevision = 0;
  hasAuthoritativeLocks = false;
  appliedKillSwitchRevision = 0;
  hasAuthoritativeKillSwitch = false;
  roomSyncVersion.clear();
  workerSyncVersion.clear();
  inFlightRoomLoads.clear();
  for (const batchAbort of activeUploadBatchAborts) {
    batchAbort.abort();
  }
  activeUploadBatchAborts.clear();
  for (const comp of Object.values(composers.value)) {
    for (const u of comp.activeUploads) {
      u.abort.abort();
    }
  }
  composers.value = {};
}

function clearSessionSignals(notice: string | null): void {
  me.value = null;
  rooms.value = [];
  timelines.value = {};
  humansOnline.value = [];
  workers.value = [];
  threadStreams.value = {};
  threadRevision.value += 1;
  locks.value = [];
  waiters.value = [];
  killSwitch.value = { global: false, rooms: [], revision: 0 };
  globalError.value = null;
  actionNotice.value = null;
  pendingControlAction.value = null;
  workerHandoffStates.value = {};
  handoffStatusRank.clear();
  adminUsersModalOpen.value = false;
  workerHistoryTargetId.value = null;
  latestWorkerRunEvent.value = null;
  highlightedMessageId.value = null;
  pendingMessageJump.value = null;
  sessionNotice.value = notice;
}

function handleForcedSignOut(reason: string): void {
  wsClient.stop();
  invalidateAuthSessionState();
  clearSessionSignals(reason);
}

function updateTimeline(
  roomId: string,
  updater: (prev: RoomTimelineState) => RoomTimelineState,
): void {
  const prevMap = timelines.value;
  const prev = prevMap[roomId] ?? EMPTY_TIMELINE;
  timelines.value = {
    ...prevMap,
    [roomId]: updater(prev),
  };
}

function updateComposer(
  roomId: string,
  updater: (prev: RoomComposerState) => RoomComposerState,
): void {
  const prevMap = composers.value;
  const prev = prevMap[roomId] ?? EMPTY_COMPOSER;
  composers.value = {
    ...prevMap,
    [roomId]: updater(prev),
  };
}

function upsertRoom(updated: RoomSummary): void {
  const normalized: RoomSummary = hasAuthoritativeKillSwitch
    ? { ...updated, kill_switch: killSwitch.value.rooms.includes(updated.room_id) }
    : updated;
  const current = rooms.value;
  const idx = current.findIndex((r) => r.room_id === normalized.room_id);
  if (idx === -1) {
    rooms.value = [...current, normalized];
  } else {
    const copy = current.slice();
    copy[idx] = normalized;
    rooms.value = copy;
  }
}

function applyKillSwitchState(state: KillSwitchStateDto): void {
  const rev = state.revision ?? 0;
  if (hasAuthoritativeKillSwitch && rev < appliedKillSwitchRevision) {
    // Discard stale REST response or delayed WS frame from an earlier server commit (`REQ-044 R2`).
    return;
  }
  hasAuthoritativeKillSwitch = true;
  appliedKillSwitchRevision = rev;
  killSwitch.value = {
    global: state.global,
    rooms: state.rooms.slice(),
    revision: rev,
  };
  const killedSet = new Set(state.rooms);
  rooms.value = rooms.value.map((r) => {
    const nextKilled = killedSet.has(r.room_id);
    return r.kill_switch === nextKilled ? r : { ...r, kill_switch: nextKilled };
  });
}

function applyLockSnapshot(
  nextLocks: ResourceLockDto[],
  nextWaiters: LockWaiterDto[],
  revision: number | undefined,
  source: "rest" | "ws",
  expectedRestEpoch?: number,
): boolean {
  if (typeof revision === "number") {
    if (hasAuthoritativeLocks && revision < appliedLockRevision) {
      // Discard older REST snapshot, delayed WS `lock.updated`, or stale `snapshot.init` (`REQ-045 R2`).
      return false;
    }
    if (
      source === "rest" &&
      hasAuthoritativeLocks &&
      revision === appliedLockRevision &&
      expectedRestEpoch !== undefined &&
      lockFetchEpoch !== expectedRestEpoch
    ) {
      return false;
    }
    hasAuthoritativeLocks = true;
    appliedLockRevision = revision;
    locks.value = nextLocks;
    waiters.value = nextWaiters;
    if (source === "ws") {
      lockFetchEpoch += 1;
    }
    return true;
  }

  // Fallback for minimal mock payloads without `revision`: enforce local fetch epoch ordering (`REQ-044 R1`).
  if (source === "rest") {
    if (expectedRestEpoch !== undefined && lockFetchEpoch !== expectedRestEpoch) {
      return false;
    }
    locks.value = nextLocks;
    waiters.value = nextWaiters;
    return true;
  }

  lockFetchEpoch += 1;
  locks.value = nextLocks;
  waiters.value = nextWaiters;
  return true;
}

export function handleWsFrame(frame: UiServerFrame, isReconnect: boolean): void {
  switch (frame.type) {
    case "snapshot.init": {
      const snap = frame.payload as {
        me: HumanIdentity;
        humans_online: HumanPresenceDto[];
        rooms: RoomSummary[];
        workers: WorkerSummary[];
        locks: ResourceLockDto[];
        waiters: LockWaiterDto[];
        lock_revision?: number;
        kill_switch: KillSwitchStateDto;
      };
      me.value = snap.me;
      humansOnline.value = snap.humans_online;
      // Adopt or reject `snap.kill_switch` BEFORE applying `snap.rooms`, then normalize every
      // room's `kill_switch` flag against the adopted authoritative revision so a stale reconnect
      // snapshot never reverts Stop/Resume indicators (`REQ-045 R1`).
      applyKillSwitchState(snap.kill_switch);
      const authoritativeKilledRooms = hasAuthoritativeKillSwitch
        ? new Set(killSwitch.value.rooms)
        : null;
      rooms.value = authoritativeKilledRooms
        ? snap.rooms.map((r) => {
            const nextKilled = authoritativeKilledRooms.has(r.room_id);
            return r.kill_switch === nextKilled ? r : { ...r, kill_switch: nextKilled };
          })
        : snap.rooms;
      workers.value = snap.workers;
      threadStreams.value = {};
      threadRevision.value += 1;
      workerHandoffStates.value = {};
      // Preserve `handoffStatusRank` across reconnect `snapshot.init` within the same auth session
      // so a delayed `POST /handoff` HTTP `202` resolving after reconnect cannot resurrect an
      // already-completed/failed handoff (`REQ-074 R7`). Cleared only on auth session sign-out.
      applyLockSnapshot(snap.locks, snap.waiters, snap.lock_revision, "ws");
      for (const r of snap.rooms) {
        roomSyncVersion.set(r.room_id, (roomSyncVersion.get(r.room_id) ?? 0) + 1);
      }
      for (const w of snap.workers) {
        workerSyncVersion.set(w.worker_id, (workerSyncVersion.get(w.worker_id) ?? 0) + 1);
      }

      for (const listener of ambientUpdateListeners) {
        listener(null);
      }

      const currentId = activeRoomId.value;
      const validId = snap.rooms.some((r) => r.room_id === currentId)
        ? currentId
        : (snap.rooms[0]?.room_id ?? "general");
      activeRoomId.value = validId;
      wsClient.subscribeRoom(validId);

      if (isReconnect) {
        // Mark ALL cached rooms stale so switching back to any inactive room later replays its gap (`REQ-030 R2`).
        timelines.value = markLoadedTimelinesStale(timelines.value);
        void resyncRoomAfterLag(validId);
      } else {
        void ensureRoomLoaded(validId);
      }
      break;
    }
    case "human.presence_updated": {
      const p = frame.payload as { humans_online: HumanPresenceDto[] };
      humansOnline.value = p.humans_online;
      break;
    }
    case "room.updated": {
      const updated = frame.payload as RoomSummary;
      roomSyncVersion.set(updated.room_id, (roomSyncVersion.get(updated.room_id) ?? 0) + 1);
      upsertRoom(updated);
      break;
    }
    case "ambient.updated": {
      const p = frame.payload as AmbientUpdatedPayload;
      // A room summary from a REST call still in flight may predate this change.
      roomSyncVersion.set(p.room_id, (roomSyncVersion.get(p.room_id) ?? 0) + 1);
      rooms.value = rooms.value.map((r) =>
        r.room_id === p.room_id
          ? {
              ...r,
              ambient_worker_count: p.ambient_worker_count,
              ambient_worker_ids: p.ambient_worker_ids,
            }
          : r,
      );
      for (const listener of ambientUpdateListeners) {
        listener(p.room_id);
      }
      break;
    }
    case "message.created": {
      const msg = frame.payload as MessageDto;
      updateTimeline(msg.room_id, (prev) => applyLiveMessageToTimeline(prev, msg));
      break;
    }
    case "thread.created":
    case "thread.updated":
    case "mission_tasks.updated":
      threadRevision.value += 1;
      break;
    case "message.stream_delta": {
      const stream = frame.payload as ThreadStreamDelta;
      if (stream.thread_id) {
        const previous = threadStreams.value[stream.run_id]?.delta ?? "";
        threadStreams.value = {
          ...threadStreams.value,
          [stream.run_id]: { ...stream, delta: (previous + stream.delta).slice(0, 256 * 1024) },
        };
      }
      break;
    }
    case "worker_run.updated": {
      const run = frame.payload as WorkerRunDto;
      latestWorkerRunEvent.value = run;
      for (const listener of workerRunUpdateListeners) {
        listener(run);
      }
      if (run.thread_id && ["parallel_ask", "debate", "mission"].includes(run.trigger_kind)) {
        if (run.status !== "queued" && run.status !== "running") {
          if (threadStreams.value[run.run_id]) {
            const streams = { ...threadStreams.value };
            delete streams[run.run_id];
            threadStreams.value = streams;
          }
          threadRevision.value += 1;
        }
      }
      break;
    }
    case "worker.updated": {
      const updated = frame.payload as WorkerSummary;
      workerSyncVersion.set(
        updated.worker_id,
        (workerSyncVersion.get(updated.worker_id) ?? 0) + 1,
      );
      const list = workers.value;
      const idx = list.findIndex((w) => w.worker_id === updated.worker_id);
      if (updated.status === "offline" && idx !== -1 && list[idx].status !== "offline") {
        threadStreams.value = Object.fromEntries(
          Object.entries(threadStreams.value).filter(([, stream]) => stream.worker_id !== updated.worker_id),
        );
        threadRevision.value += 1;
      }
      if (idx === -1) {
        workers.value = [...list, updated];
      } else {
        const copy = list.slice();
        copy[idx] = updated;
        workers.value = copy;
      }
      const existingHandoff = workerHandoffStates.value[updated.worker_id];
      if (
        existingHandoff &&
        (!updated.handoff_requested ||
          (updated.handoff_requested_id != null &&
            updated.handoff_requested_id !== existingHandoff.handoff_id))
      ) {
        const nextStates = { ...workerHandoffStates.value };
        delete nextStates[updated.worker_id];
        workerHandoffStates.value = nextStates;
      }
      break;
    }
    case "lock.updated": {
      const p = frame.payload as {
        locks: ResourceLockDto[];
        waiters: LockWaiterDto[];
        revision?: number;
      };
      applyLockSnapshot(p.locks, p.waiters, p.revision, "ws");
      break;
    }
    case "kill_switch.updated": {
      applyKillSwitchState(frame.payload as KillSwitchStateDto);
      break;
    }
    case "handoff.updated": {
      const p = frame.payload as { worker_id: string; handoff_id: string; status: string };
      const applied = applyHandoffStatusUpdate(p.worker_id, p.handoff_id, p.status, "ws");
      if (applied) {
        if (p.status === "completed") {
          actionNotice.value = `Context handoff completed for @${p.worker_id}.`;
        } else if (p.status === "failed") {
          globalError.value = `Context handoff failed for @${p.worker_id}.`;
        }
      }
      break;
    }
    case "resync.required": {
      // Freeze stale cursors immediately upon receiving `resync.required`.
      handleWsDisconnect();
      break;
    }
    default:
      break;
  }
}

export async function bootstrapApp(): Promise<void> {
  authReady.value = false;
  authError.value = null;
  try {
    const mode = await getAuthMode();
    authMode.value = mode;

    try {
      const identity = await getAuthMe();
      me.value = identity;
      wsClient.start(activeRoomId.value);
      return;
    } catch (err) {
      if (!(err instanceof ApiClientError && err.status === 401)) {
        throw err;
      }
    }

    // In `--no-auth` mode, automatically bootstrap the local-admin session cookie (`ui_spec.md` SCR-001).
    if (!mode.auth_enabled) {
      const identity = await createNoAuthSession();
      me.value = identity;
      wsClient.start(activeRoomId.value);
    }
  } catch (err) {
    authError.value =
      err instanceof Error ? err.message : "Failed to connect to dot-nexus hub.";
  } finally {
    authReady.value = true;
  }
}

export async function signInWithHumanToken(
  rawToken: string,
  loginFn: typeof loginWithToken = loginWithToken,
): Promise<void> {
  const trimmed = rawToken.trim();
  authError.value = null;
  sessionNotice.value = null;

  if (!trimmed) {
    authError.value = "Please enter your individual Human token (dnx_h_...).";
    return;
  }
  if (trimmed.startsWith("dnx_w_") || trimmed.startsWith("dnx_c_")) {
    authError.value =
      "Worker tokens (dnx_w_ / dnx_c_) cannot access the Web UI. Please enter an individual Human token (dnx_h_...).";
    return;
  }

  if (pendingLogoutPromise !== null) {
    await pendingLogoutPromise;
  }
  const attemptGen = authGeneration;

  try {
    const identity = await loginFn(trimmed);
    if (authGeneration !== attemptGen) {
      return;
    }
    invalidateAuthSessionState();
    me.value = identity;
    timelines.value = {};
    wsClient.start(activeRoomId.value);
  } catch (err) {
    if (authGeneration !== attemptGen) {
      return;
    }
    if (err instanceof ApiClientError) {
      authError.value = err.message;
    } else {
      authError.value = "Sign in failed. Please check your token and try again.";
    }
  }
}

export async function signOut(
  logoutFn: () => Promise<unknown> = logoutSession,
): Promise<void> {
  // Synchronously stop WS, increment authGeneration, abort every multi-file upload batch, and
  // clear local session signals BEFORE awaiting the logout HTTP request (`REQ-031 R2`).
  wsClient.stop();
  invalidateAuthSessionState();
  clearSessionSignals(null);

  const req = (async () => {
    try {
      await logoutFn();
    } catch {
      // Even if session already expired, local state is already cleared cleanly.
    }
  })();
  pendingLogoutPromise = req;
  try {
    await req;
  } finally {
    if (pendingLogoutPromise === req) {
      pendingLogoutPromise = null;
    }
  }
}

export async function selectRoom(
  roomId: string,
  fetchPage: FetchMessagesPageFn = listMessages,
): Promise<void> {
  if (timelines.value[roomId]?.jumpFocusWindow) {
    updateTimeline(roomId, (prev) => ({ ...prev, jumpFocusWindow: null }));
  }
  activeRoomId.value = roomId;
  wsClient.subscribeRoom(roomId);
  await ensureRoomLoaded(roomId, fetchPage);
}

export async function ensureRoomLoaded(
  roomId: string,
  fetchPage: FetchMessagesPageFn = listMessages,
): Promise<void> {
  const startAuthGen = authGeneration;
  const existing = timelines.value[roomId];
  if (existing && existing.loaded) {
    // If an inactive room became stale during a WS disconnect, replay its gap now (`REQ-030 R2`).
    if (existing.stale && !existing.resyncInProgress) {
      await resyncRoomAfterLag(roomId, fetchPage);
    }
    return;
  }

  // If an initial load is already in flight (e.g., WS reconnect snapshot arrived before the slow
  // initial REST response), await the shared promise and then trigger resync/retry (`REQ-032 R1`).
  const inFlight = inFlightRoomLoads.get(roomId);
  if (inFlight) {
    await inFlight;
    if (authGeneration !== startAuthGen || me.value === null) {
      return;
    }
    const after = timelines.value[roomId];
    if (after?.loaded) {
      if (after.stale && !after.resyncInProgress) {
        await resyncRoomAfterLag(roomId, fetchPage);
      }
      return;
    }
    if (after?.loading) {
      return;
    }
    // Initial load failed before reconnect completed; fall through to retry cleanly now.
  } else if (existing && existing.loading) {
    return;
  }

  const startWsGen = wsConnectionGeneration;
  let needsAutoResync = false;

  const loadPromise = (async () => {
    updateTimeline(roomId, (prev) => ({ ...prev, loading: true }));
    try {
      const page = await fetchPage(roomId, { limit: 50 });
      if (authGeneration !== startAuthGen) {
        return;
      }
      const disconnectedDuringLoad =
        wsConnectionGeneration !== startWsGen || wsState.value !== "connected";
      const fetchedMaxSeq = computeMaxSeq(0, page.messages);

      updateTimeline(roomId, (prev) => {
        const merged = mergeMessagesAsc(prev.messages, page.messages);
        return {
          ...prev,
          messages: merged,
          loaded: true,
          loading: false,
          hasMore: page.has_more,
          oldestCursor: page.next_seq,
          lastRoomSeq: computeMaxSeq(prev.lastRoomSeq, page.messages),
          stale: disconnectedDuringLoad,
          staleEpoch: disconnectedDuringLoad ? prev.staleEpoch + 1 : prev.staleEpoch,
          resyncCursor: disconnectedDuringLoad
            ? (prev.resyncCursor ?? fetchedMaxSeq)
            : null,
          resyncError: null,
        };
      });

      needsAutoResync =
        disconnectedDuringLoad &&
        wsState.value === "connected" &&
        activeRoomId.value === roomId &&
        authGeneration === startAuthGen &&
        me.value !== null;
    } catch (err) {
      if (authGeneration !== startAuthGen) {
        return;
      }
      updateTimeline(roomId, (prev) => ({ ...prev, loading: false }));
      handleApiFailure(err, startAuthGen);
    }
  })();

  inFlightRoomLoads.set(roomId, loadPromise);
  try {
    await loadPromise;
  } finally {
    if (inFlightRoomLoads.get(roomId) === loadPromise) {
      inFlightRoomLoads.delete(roomId);
    }
  }

  if (needsAutoResync && authGeneration === startAuthGen && me.value !== null) {
    await resyncRoomAfterLag(roomId, fetchPage);
  }
}

export async function loadOlderMessages(
  roomId: string,
  fetchPage: FetchMessagesPageFn = listMessages,
): Promise<void> {
  const current = timelines.value[roomId];
  if (!current || !current.hasMore || current.loadingOlder || current.oldestCursor === null) {
    return;
  }

  const startAuthGen = authGeneration;
  updateTimeline(roomId, (prev) => ({ ...prev, loadingOlder: true }));
  try {
    const page = await fetchPage(roomId, {
      beforeSeq: current.oldestCursor,
      limit: 50,
    });
    if (authGeneration !== startAuthGen) {
      return;
    }
    updateTimeline(roomId, (prev) => ({
      ...prev,
      messages: mergeMessagesAsc(prev.messages, page.messages),
      loadingOlder: false,
      hasMore: page.has_more,
      oldestCursor: page.next_seq,
      lastRoomSeq: computeMaxSeq(prev.lastRoomSeq, page.messages),
    }));
  } catch (err) {
    if (authGeneration !== startAuthGen) {
      return;
    }
    updateTimeline(roomId, (prev) => ({ ...prev, loadingOlder: false }));
    handleApiFailure(err, startAuthGen);
  }
}

export async function resyncRoomAfterLag(
  roomId: string,
  fetchPage: FetchMessagesPageFn = listMessages,
): Promise<void> {
  const current = timelines.value[roomId];
  if (!current || !current.loaded) {
    await ensureRoomLoaded(roomId, fetchPage);
    return;
  }

  const startAuthGen = authGeneration;
  try {
    await replayRoomUntilCaughtUp(
      roomId,
      (id) => timelines.value[id] ?? EMPTY_TIMELINE,
      updateTimeline,
      fetchPage,
      () => authGeneration !== startAuthGen,
    );
  } catch (err) {
    handleApiFailure(err, startAuthGen);
  }
}

// --- Per-room composer actions (`REQ-030 R3`, `REQ-031 R2`) ---
export function setRoomDraft(roomId: string, draft: string): void {
  updateComposer(roomId, (prev) => ({ ...prev, draft }));
}

export function removeStagedAttachment(roomId: string, attachmentId: string): void {
  updateComposer(roomId, (prev) => ({
    ...prev,
    stagedAttachments: prev.stagedAttachments.filter(
      (a) => a.attachment_id !== attachmentId,
    ),
  }));
}

export function cancelRoomUpload(roomId: string, uploadId: string): void {
  const comp = composers.value[roomId];
  const target = comp?.activeUploads.find((u) => u.id === uploadId);
  target?.abort.abort();
}

export type UploadRoomFileFn = (
  roomId: string,
  file: File,
  onProgress?: (loaded: number, total: number) => void,
  signal?: AbortSignal,
) => Promise<AttachmentDto>;

export async function uploadFilesForRoom(
  roomId: string,
  files: FileList | File[],
  uploadFn: UploadRoomFileFn = uploadRoomFile,
): Promise<void> {
  if (me.value === null) {
    return;
  }
  const startAuthGen = authGeneration;
  const batchAbort = new AbortController();
  activeUploadBatchAborts.add(batchAbort);

  updateComposer(roomId, (prev) => ({ ...prev, error: null }));

  try {
    for (const file of Array.from(files)) {
      // Stop the entire multi-file batch immediately on logout, session revocation, or re-login (`REQ-031 R2`).
      if (batchAbort.signal.aborted || authGeneration !== startAuthGen || me.value === null) {
        break;
      }

      const uploadId = `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
      const fileAbort = new AbortController();
      const onBatchAbort = () => fileAbort.abort();
      batchAbort.signal.addEventListener("abort", onBatchAbort, { once: true });

      updateComposer(roomId, (prev) => ({
        ...prev,
        activeUploads: [
          ...prev.activeUploads,
          { id: uploadId, roomId, filename: file.name, loaded: 0, total: file.size, abort: fileAbort },
        ],
      }));

      try {
        const uploaded = await uploadFn(
          roomId,
          file,
          (loaded, total) => {
            if (batchAbort.signal.aborted || authGeneration !== startAuthGen) {
              return;
            }
            updateComposer(roomId, (prev) => ({
              ...prev,
              activeUploads: prev.activeUploads.map((u) =>
                u.id === uploadId ? { ...u, loaded, total } : u,
              ),
            }));
          },
          fileAbort.signal,
        );

        if (batchAbort.signal.aborted || authGeneration !== startAuthGen || me.value === null) {
          break;
        }
        if (!fileAbort.signal.aborted) {
          // Strictly bind completed attachment to its originating `roomId`, NEVER `activeRoomId` (`REQ-030 R3`).
          composers.value = addStagedAttachmentForRoom(composers.value, roomId, uploaded);
        }
      } catch (err) {
        if (batchAbort.signal.aborted || authGeneration !== startAuthGen) {
          break;
        }
        if (err instanceof ApiClientError && err.status === 401) {
          handleForcedSignOut("Session expired or revoked. Please sign in again.");
          break;
        }
        if (!(err instanceof ApiClientError && err.code === "ERR_CANCELLED")) {
          const msg =
            err instanceof Error ? err.message : `Failed to upload ${file.name}.`;
          updateComposer(roomId, (prev) => ({ ...prev, error: msg }));
        }
      } finally {
        batchAbort.signal.removeEventListener("abort", onBatchAbort);
        if (authGeneration === startAuthGen) {
          updateComposer(roomId, (prev) => ({
            ...prev,
            activeUploads: prev.activeUploads.filter((u) => u.id !== uploadId),
          }));
        }
      }
    }
  } finally {
    activeUploadBatchAborts.delete(batchAbort);
  }
}

export type PostMessageFn = typeof postMessage;

export async function sendComposerMessage(
  roomId: string,
  postFn: PostMessageFn = postMessage,
): Promise<void> {
  if (me.value === null) return;
  const current = composers.value[roomId] ?? EMPTY_COMPOSER;
  if (current.sending || current.activeUploads.length > 0) return;

  const body = current.draft;
  const attIds = current.stagedAttachments.map((a) => a.attachment_id);
  if (!body.trim() && attIds.length === 0) return;

  // Support `/handoff @worker-id [note]` directly in the room composer (`ADR-005`, `US-006 AC-1`).
  if (attIds.length === 0) {
    const handoffCmd = parseHandoffSlashCommand(body);
    if (handoffCmd !== null) {
      const res = await triggerWorkerHandoffAction(handoffCmd.workerId, {
        trigger_kind: "manual",
        note: handoffCmd.note,
        room_id: roomId,
      });
      if (res !== null) {
        composers.value = clearSentComposerStateForRoom(composers.value, roomId, []);
      }
      return;
    }
  }

  const startAuthGen = authGeneration;
  updateComposer(roomId, (prev) => ({ ...prev, sending: true, error: null }));
  try {
    const msg = await postFn(roomId, {
      body_md: body,
      thread_id: null,
      attachment_ids: attIds,
    });
    if (authGeneration !== startAuthGen) {
      return;
    }
    // Render the newly posted message immediately WITHOUT advancing `lastRoomSeq` or `resyncCursor` (`REQ-031 R1`).
    updateTimeline(roomId, (prev) => ({
      ...applyRestPostedMessageToTimeline(prev, msg),
      jumpFocusWindow: null,
    }));
    composers.value = clearSentComposerStateForRoom(composers.value, roomId, attIds);
  } catch (err) {
    if (authGeneration !== startAuthGen) {
      return;
    }
    updateComposer(roomId, (prev) => ({
      ...prev,
      sending: false,
      error: err instanceof ApiClientError ? err.message : "Failed to send message.",
    }));
    if (err instanceof ApiClientError && err.status === 401) {
      handleForcedSignOut("Session expired or revoked. Please sign in again.");
    }
  }
}

export function sendParallelAsk(
  roomId: string,
  workerIds: string[] | undefined,
  blindMode: boolean,
  debate?: import("../types").DebateOptions,
): Promise<string | null> {
  return sendThreadQuestion(roomId, {
    kind: debate ? "debate" : "parallel_ask",
    ...debate,
    participant_worker_ids: workerIds,
    blind_mode: !debate && blindMode,
  });
}

export function sendMission(
  roomId: string,
  workerIds: string[] | undefined,
  options: MissionOptions,
): Promise<string | null> {
  return sendThreadQuestion(roomId, {
    kind: "mission",
    ...options,
    moderator_type: "worker",
    participant_worker_ids: workerIds,
    blind_mode: false,
  });
}

/** Starts a thread from the room draft and clears the draft once the hub accepts it. */
async function sendThreadQuestion(
  roomId: string,
  request: Omit<ParallelAskRequest, "prompt_md">,
): Promise<string | null> {
  if (me.value === null) return null;
  const current = composers.value[roomId] ?? EMPTY_COMPOSER;
  if (current.sending || current.activeUploads.length > 0 || !current.draft.trim()) return null;
  if (current.stagedAttachments.length > 0) {
    updateComposer(roomId, (prev) => ({
      ...prev,
      error: "Remove attachments from this draft before starting a thread.",
    }));
    return null;
  }
  const startAuthGen = authGeneration;
  updateComposer(roomId, (prev) => ({ ...prev, sending: true, error: null }));
  try {
    const response = await createParallelAsk(roomId, { ...request, prompt_md: current.draft });
    if (authGeneration !== startAuthGen) return null;
    updateTimeline(roomId, (prev) => ({
      ...applyRestPostedMessageToTimeline(prev, response.root_message),
      jumpFocusWindow: null,
    }));
    composers.value = clearSentComposerStateForRoom(composers.value, roomId, []);
    threadRevision.value += 1;
    return response.thread.thread_id;
  } catch (err) {
    if (authGeneration !== startAuthGen) return null;
    updateComposer(roomId, (prev) => ({
      ...prev,
      sending: false,
      error: err instanceof ApiClientError ? err.message : "Failed to send the question.",
    }));
    if (err instanceof ApiClientError && err.status === 401) {
      handleForcedSignOut("Session expired or revoked. Please sign in again.");
    }
    return null;
  }
}

async function runThreadRequest<T>(
  signal: AbortSignal,
  request: () => Promise<T>,
): Promise<T | null> {
  if (me.value === null || signal.aborted) return null;
  const startAuthGen = authGeneration;
  try {
    const response = await request();
    return signal.aborted || authGeneration !== startAuthGen ? null : response;
  } catch (err) {
    if (signal.aborted || authGeneration !== startAuthGen) return null;
    if (err instanceof ApiClientError && err.status === 401) {
      handleSecondaryAuthFailure(err, startAuthGen);
      return null;
    }
    throw err;
  }
}

export async function loadRoomThreads(roomId: string, signal: AbortSignal): Promise<ThreadDto[] | null> {
  const response = await runThreadRequest(signal, () => listRoomThreads(roomId, signal));
  return response?.threads ?? null;
}

export function loadThread(threadId: string, signal: AbortSignal): Promise<ThreadDetail | null> {
  return runThreadRequest(signal, () => readThread(threadId, signal));
}

export async function endParallelAsk(threadId: string, signal: AbortSignal, conclusion?: import("../types").DebateConclusion): Promise<void> {
  const response = await runThreadRequest(signal, () => concludeThread(threadId, signal, conclusion));
  if (response !== null) threadRevision.value += 1;
}

/** Returns `false` when the request was abandoned (unmount, sign-out or `401`). */
export async function runMissionCommand(
  threadId: string,
  command: MissionCommand,
  signal: AbortSignal,
): Promise<boolean> {
  return (await runThreadRequest(signal, () => sendMissionCommand(threadId, command, signal))) !== null;
}

// --- Worker Run History drawer & jump-to-message actions (`TASK-014`, `FR-016`, `SCR-004`) ---

export function openWorkerHistory(workerId: string): void {
  workerHistoryTargetId.value = workerId;
}

export function closeWorkerHistory(): void {
  workerHistoryTargetId.value = null;
}

export function clearHighlightedMessage(): void {
  highlightedMessageId.value = null;
  pendingMessageJump.value = null;
}

export async function clearRoomJumpFocusWindow(
  roomId: string,
  fetchPage: FetchMessagesPageFn = listMessages,
): Promise<void> {
  if (timelines.value[roomId]?.jumpFocusWindow) {
    updateTimeline(roomId, (prev) => ({ ...prev, jumpFocusWindow: null }));
  }
  pendingMessageJump.value = null;
  const tl = timelines.value[roomId];
  if (me.value !== null && (!tl || !tl.loaded)) {
    await ensureRoomLoaded(roomId, fetchPage);
  }
}

export type ListWorkerRunsFn = typeof listWorkerRuns;

/**
 * Fetches worker run history with `authGeneration` isolation and unified `401` forced sign-out
 * (`REQ-044 R3`, `REQ-081 R3`, `FR-016`).
 */
export async function loadWorkerRunsAction(
  workerId: string,
  opts: ListWorkerRunsOptions = {},
  fetchRunsFn: ListWorkerRunsFn = listWorkerRuns,
): Promise<WorkerRunListResponse | null> {
  if (me.value === null || opts.signal?.aborted) return null;
  const startAuthGen = authGeneration;
  try {
    const response = await fetchRunsFn(workerId, opts);
    return opts.signal?.aborted || authGeneration !== startAuthGen || me.value === null
      ? null
      : response;
  } catch (err) {
    if (opts.signal?.aborted || authGeneration !== startAuthGen) return null;
    if (err instanceof ApiClientError && err.status === 401) {
      handleSecondaryAuthFailure(err, startAuthGen);
      return null;
    }
    throw err;
  }
}

const MAX_JUMP_BACKFILL_PAGES = 10;
const JUMP_CONTEXT_HALF_WINDOW = 25;

/**
 * Switches to `roomId` and focuses `messageId` in the main room feed (`FR-016`, `SCR-004`,
 * `REQ-083 R3`):
 * - If already loaded in the room's latest timeline, highlights immediately.
 * - If `seqId` is known, fetches the direct surrounding slice (`before_seq = seqId + 1` and
 *   `after_seq = seqId`) in parallel so arbitrarily old messages (well beyond 550 messages) are
 *   reached immediately in one round-trip. When contiguous with the latest timeline, merges
 *   seamlessly; otherwise renders as a detached `jumpFocusWindow` without corrupting
 *   `oldestCursor` or `resyncCursor`.
 * - Falls back to sequential backfill only when `seqId` is unavailable.
 */
export async function jumpToRoomMessage(
  roomId: string,
  messageId: string,
  seqId: number | null,
  fetchPage: FetchMessagesPageFn = listMessages,
): Promise<{ found: boolean; reason?: string }> {
  if (me.value === null) {
    return { found: false, reason: "Not signed in." };
  }
  const startAuthGen = authGeneration;
  const roomExists = rooms.value.some((r) => r.room_id === roomId);
  if (!roomExists) {
    return { found: false, reason: `Room '${roomId}' is no longer available.` };
  }

  pendingMessageJump.value = { roomId, messageId, seqId };
  await selectRoom(roomId, fetchPage);
  if (authGeneration !== startAuthGen || me.value === null) {
    return { found: false };
  }

  const currentTl = timelines.value[roomId];
  if (currentTl?.messages.some((m) => m.message_id === messageId)) {
    updateTimeline(roomId, (prev) => ({ ...prev, jumpFocusWindow: null }));
    highlightedMessageId.value = messageId;
    pendingMessageJump.value = { roomId, messageId, seqId };
    return { found: true };
  }

  // Direct sequence-cursor jump for arbitrary history depth (`REQ-083 R3`).
  if (seqId !== null) {
    try {
      const [beforePage, afterPage] = await Promise.all([
        fetchPage(roomId, { beforeSeq: seqId + 1, limit: JUMP_CONTEXT_HALF_WINDOW }),
        fetchPage(roomId, { afterSeq: seqId, limit: JUMP_CONTEXT_HALF_WINDOW }),
      ]);
      if (authGeneration !== startAuthGen || me.value === null) {
        return { found: false };
      }

      const windowMessages = mergeMessagesAsc(beforePage.messages, afterPage.messages);
      if (!windowMessages.some((m) => m.message_id === messageId)) {
        pendingMessageJump.value = null;
        return {
          found: false,
          reason: "Target message was not found in the room's main timeline.",
        };
      }

      updateTimeline(roomId, (prev) => {
        const prevOldestSeq = prev.messages[0]?.seq_id ?? null;
        const windowNewestSeq = windowMessages[windowMessages.length - 1]?.seq_id ?? null;
        // Never treat an unloaded room (e.g. after transient initial fetch failure) as connected
        // to the latest timeline; keep the historical slice detached until latest load succeeds
        // (`REQ-084 R1`).
        const connectedToLatest =
          prev.loaded &&
          (prev.messages.length === 0
            ? !afterPage.has_more
            : !afterPage.has_more ||
              (prevOldestSeq !== null &&
                windowNewestSeq !== null &&
                windowNewestSeq >= prevOldestSeq));

        if (connectedToLatest) {
          const merged = mergeMessagesAsc(prev.messages, windowMessages);
          const mergedOldestSeq = merged[0]?.seq_id ?? null;
          const extendedOlder =
            prevOldestSeq === null ||
            (mergedOldestSeq !== null && mergedOldestSeq < prevOldestSeq);
          const nextHasMore = extendedOlder ? beforePage.has_more : prev.hasMore;
          return {
            ...prev,
            messages: merged,
            hasMore: nextHasMore,
            oldestCursor: nextHasMore
              ? extendedOlder
                ? (beforePage.next_seq ?? mergedOldestSeq)
                : prev.oldestCursor
              : null,
            lastRoomSeq: computeMaxSeq(prev.lastRoomSeq, windowMessages),
            jumpFocusWindow: null,
          };
        }

        return {
          ...prev,
          jumpFocusWindow: {
            targetMessageId: messageId,
            targetSeqId: seqId,
            messages: windowMessages,
          },
        };
      });

      highlightedMessageId.value = messageId;
      pendingMessageJump.value = { roomId, messageId, seqId };
      return { found: true };
    } catch (err) {
      pendingMessageJump.value = null;
      handleApiFailure(err, startAuthGen);
      return {
        found: false,
        reason: err instanceof ApiClientError ? err.message : "Failed to jump to target message.",
      };
    }
  }

  for (let page = 0; page <= MAX_JUMP_BACKFILL_PAGES; page += 1) {
    const tl = timelines.value[roomId];
    if (tl?.messages.some((m) => m.message_id === messageId)) {
      highlightedMessageId.value = messageId;
      pendingMessageJump.value = { roomId, messageId, seqId };
      return { found: true };
    }
    if (!tl || !tl.hasMore || tl.oldestCursor === null) {
      break;
    }
    if (page === MAX_JUMP_BACKFILL_PAGES) {
      pendingMessageJump.value = null;
      return {
        found: false,
        reason: "Message is further back in history. Use \"Load older messages\" to browse further.",
      };
    }
    const prevCursor = tl.oldestCursor;
    await loadOlderMessages(roomId, fetchPage);
    if (authGeneration !== startAuthGen || me.value === null) {
      return { found: false };
    }
    const after = timelines.value[roomId];
    if (after?.oldestCursor === prevCursor && !after.messages.some((m) => m.message_id === messageId)) {
      break;
    }
  }

  pendingMessageJump.value = null;
  return {
    found: false,
    reason: "Target message was not found in the room's main timeline.",
  };
}

export async function createNewRoom(req: CreateRoomRequest): Promise<RoomSummary> {
  const startAuthGen = authGeneration;
  const room = await createRoom(req);
  if (authGeneration !== startAuthGen) {
    return room;
  }
  upsertRoom(room);
  await selectRoom(room.room_id);
  return room;
}

// --- Coordination panel actions (`TASK-008`: Locks/FIFO, Leader, Budget, Kill Switch, Workers) ---

export function insertWorkerMention(roomId: string, workerId: string): void {
  updateComposer(roomId, (prev) => ({
    ...prev,
    draft: appendWorkerMentionToDraft(prev.draft, workerId),
  }));
}

async function refreshLocksInternal(
  fetchLocksFn: typeof listLocks,
  startAuthGen: number,
  swallowNonAuthErrors: boolean,
): Promise<void> {
  const reqEpoch = ++lockFetchEpoch;
  try {
    const snap = await fetchLocksFn();
    if (authGeneration !== startAuthGen || me.value === null) return;
    applyLockSnapshot(snap.locks, snap.waiters, snap.revision, "rest", reqEpoch);
  } catch (err) {
    if (swallowNonAuthErrors) {
      handleSecondaryAuthFailure(err, startAuthGen);
    } else {
      handleApiFailure(err, startAuthGen);
    }
  }
}

export async function refreshLocks(
  fetchLocksFn: typeof listLocks = listLocks,
): Promise<void> {
  if (me.value === null) return;
  await refreshLocksInternal(fetchLocksFn, authGeneration, false);
}

export async function forceReleaseLockAction(
  resourceName: string,
  forceReleaseFn: typeof adminForceReleaseLock = adminForceReleaseLock,
  fetchLocksFn: typeof listLocks = listLocks,
): Promise<ReleaseLockResponse | null> {
  if (me.value?.role !== "admin") return null;
  const actionKey = `lock:${resourceName}`;
  if (pendingControlAction.value !== null) return null;

  const startAuthGen = authGeneration;
  // Supersede any earlier manual `GET /locks` already in flight before mutating (`REQ-044 R1`).
  lockFetchEpoch += 1;
  pendingControlAction.value = actionKey;
  globalError.value = null;
  actionNotice.value = null;
  try {
    const res = await forceReleaseFn(resourceName);
    if (authGeneration !== startAuthGen || me.value === null) return null;
    actionNotice.value = res.promoted_worker_id
      ? `Lock '${resourceName}' force-released — promoted @${res.promoted_worker_id} (lease #${res.promoted_lease_id ?? "?"}).`
      : `Lock '${resourceName}' force-released (queue empty).`;
    // Unify post-mutation lock refresh with manual refresh via `lockFetchEpoch`, propagating `401`
    // to forced sign-out while letting non-401 auxiliary errors converge via WS (`REQ-044 R1/R3`).
    await refreshLocksInternal(fetchLocksFn, startAuthGen, true);
    return res;
  } catch (err) {
    handleApiFailure(err, startAuthGen);
    return null;
  } finally {
    if (authGeneration === startAuthGen && pendingControlAction.value === actionKey) {
      pendingControlAction.value = null;
    }
  }
}

export async function removeLockWaiterAction(
  resourceName: string,
  workerId: string,
  removeFn: typeof adminRemoveLockWaiter = adminRemoveLockWaiter,
  fetchLocksFn: typeof listLocks = listLocks,
): Promise<boolean> {
  if (me.value?.role !== "admin") return false;
  const actionKey = `waiter:${resourceName}:${workerId}`;
  if (pendingControlAction.value !== null) return false;

  const startAuthGen = authGeneration;
  lockFetchEpoch += 1;
  pendingControlAction.value = actionKey;
  globalError.value = null;
  actionNotice.value = null;
  try {
    const res = await removeFn(resourceName, workerId);
    if (authGeneration !== startAuthGen || me.value === null) return false;
    actionNotice.value = res.cancelled
      ? `Removed @${workerId} from '${resourceName}' lock queue.`
      : `@${workerId} was no longer queued on '${resourceName}'.`;
    await refreshLocksInternal(fetchLocksFn, startAuthGen, true);
    return res.cancelled;
  } catch (err) {
    handleApiFailure(err, startAuthGen);
    return false;
  } finally {
    if (authGeneration === startAuthGen && pendingControlAction.value === actionKey) {
      pendingControlAction.value = null;
    }
  }
}

/**
 * Loads active Human accounts for the Admin leader selector, routing `401` session expiration to
 * forced sign-out (guarded by `authGeneration`) while falling back gracefully on transient errors
 * (`REQ-044 R3`).
 */
export async function loadActiveAdminHumans(
  listFn: typeof adminListHumans = adminListHumans,
): Promise<HumanAccountDto[] | null> {
  if (me.value?.role !== "admin") return null;
  const startAuthGen = authGeneration;
  try {
    const res = await listFn();
    if (authGeneration !== startAuthGen || me.value === null) {
      return null;
    }
    return res.humans.filter((h) => h.is_active);
  } catch (err) {
    handleSecondaryAuthFailure(err, startAuthGen);
    return null;
  }
}

export async function setRoomLeaderAction(
  roomId: string,
  req: SetRoomLeaderRequest,
  setLeaderFn: typeof adminSetRoomLeader = adminSetRoomLeader,
): Promise<RoomSummary | null> {
  if (me.value?.role !== "admin") return null;
  const actionKey = `leader:${roomId}`;
  if (pendingControlAction.value !== null) return null;

  const startAuthGen = authGeneration;
  const startRoomVer = roomSyncVersion.get(roomId) ?? 0;
  pendingControlAction.value = actionKey;
  globalError.value = null;
  actionNotice.value = null;
  try {
    const updated = await setLeaderFn(roomId, req);
    if (authGeneration !== startAuthGen || me.value === null) return null;
    if ((roomSyncVersion.get(roomId) ?? 0) === startRoomVer) {
      upsertRoom(updated);
    }
    const label =
      updated.leader_type === "none"
        ? "Unassigned"
        : updated.leader_type === "worker"
          ? `@${updated.leader_id ?? ""}`
          : (updated.leader_id ?? "Human");
    actionNotice.value = `Updated #${updated.name} leader to ${label}.`;
    return updated;
  } catch (err) {
    handleApiFailure(err, startAuthGen);
    return null;
  } finally {
    if (authGeneration === startAuthGen && pendingControlAction.value === actionKey) {
      pendingControlAction.value = null;
    }
  }
}

export async function transferRoomLeaderAction(
  roomId: string,
  req: TransferLeaderRequest,
  transferFn: typeof transferRoomLeader = transferRoomLeader,
): Promise<RoomSummary | null> {
  if (me.value === null) return null;
  const actionKey = `leader:${roomId}`;
  if (pendingControlAction.value !== null) return null;

  const startAuthGen = authGeneration;
  const startRoomVer = roomSyncVersion.get(roomId) ?? 0;
  pendingControlAction.value = actionKey;
  globalError.value = null;
  actionNotice.value = null;
  try {
    const updated = await transferFn(roomId, req);
    if (authGeneration !== startAuthGen || me.value === null) return null;
    if ((roomSyncVersion.get(roomId) ?? 0) === startRoomVer) {
      upsertRoom(updated);
    }
    const label =
      updated.leader_type === "worker"
        ? `@${updated.leader_id ?? ""}`
        : (updated.leader_id ?? "Human");
    actionNotice.value = `Transferred #${updated.name} leadership to ${label}.`;
    return updated;
  } catch (err) {
    handleApiFailure(err, startAuthGen);
    return null;
  } finally {
    if (authGeneration === startAuthGen && pendingControlAction.value === actionKey) {
      pendingControlAction.value = null;
    }
  }
}

export async function setRoomBudgetAction(
  roomId: string,
  turnBudget: number,
  setBudgetFn: typeof adminSetRoomBudget = adminSetRoomBudget,
): Promise<RoomSummary | null> {
  if (me.value?.role !== "admin") return null;
  const actionKey = `budget:${roomId}`;
  if (pendingControlAction.value !== null) return null;

  const startAuthGen = authGeneration;
  const startRoomVer = roomSyncVersion.get(roomId) ?? 0;
  pendingControlAction.value = actionKey;
  globalError.value = null;
  actionNotice.value = null;
  try {
    const updated = await setBudgetFn(roomId, { turn_budget: turnBudget });
    if (authGeneration !== startAuthGen || me.value === null) return null;
    if ((roomSyncVersion.get(roomId) ?? 0) === startRoomVer) {
      upsertRoom(updated);
    }
    actionNotice.value = `Updated #${updated.name} turn budget to ${updated.auto_turn_count}/${updated.turn_budget}.`;
    return updated;
  } catch (err) {
    handleApiFailure(err, startAuthGen);
    return null;
  } finally {
    if (authGeneration === startAuthGen && pendingControlAction.value === actionKey) {
      pendingControlAction.value = null;
    }
  }
}

export async function triggerKillSwitchAction(
  req: KillSwitchRequest,
  triggerFn: typeof adminTriggerKillSwitch = adminTriggerKillSwitch,
): Promise<KillSwitchResponse | null> {
  if (me.value?.role !== "admin") return null;
  const actionKey = `kill:${req.scope}:${req.room_id ?? "global"}`;
  if (pendingControlAction.value !== null) return null;

  const startAuthGen = authGeneration;
  pendingControlAction.value = actionKey;
  globalError.value = null;
  actionNotice.value = null;
  try {
    const res = await triggerFn(req);
    if (authGeneration !== startAuthGen || me.value === null) return null;
    applyKillSwitchState(res.state);
    const scopeLabel = req.scope === "global" ? "Global" : `#${req.room_id ?? ""}`;
    actionNotice.value = `${scopeLabel} Kill Switch activated: cancelled ${res.cancelled_runs} run(s) and ${res.cancelled_threads} thread(s).`;
    return res;
  } catch (err) {
    handleApiFailure(err, startAuthGen);
    return null;
  } finally {
    if (authGeneration === startAuthGen && pendingControlAction.value === actionKey) {
      pendingControlAction.value = null;
    }
  }
}

export async function resumeKillSwitchAction(
  req: ResumeKillSwitchRequest,
  resumeFn: typeof adminResumeKillSwitch = adminResumeKillSwitch,
): Promise<KillSwitchStateDto | null> {
  if (me.value?.role !== "admin") return null;
  const actionKey = `resume:${req.scope}:${req.room_id ?? "global"}`;
  if (pendingControlAction.value !== null) return null;

  const startAuthGen = authGeneration;
  pendingControlAction.value = actionKey;
  globalError.value = null;
  actionNotice.value = null;
  try {
    const stateDto = await resumeFn(req);
    if (authGeneration !== startAuthGen || me.value === null) return null;
    applyKillSwitchState(stateDto);
    const scopeLabel = req.scope === "global" ? "Global" : `#${req.room_id ?? ""}`;
    actionNotice.value = `${scopeLabel} Kill Switch resumed.`;
    return stateDto;
  } catch (err) {
    handleApiFailure(err, startAuthGen);
    return null;
  } finally {
    if (authGeneration === startAuthGen && pendingControlAction.value === actionKey) {
      pendingControlAction.value = null;
    }
  }
}

export async function kickWorkerAction(
  workerId: string,
  kickFn: typeof adminKickWorker = adminKickWorker,
): Promise<WorkerKickResponse | null> {
  if (me.value?.role !== "admin") return null;
  const actionKey = `kick:${workerId}`;
  if (pendingControlAction.value !== null) return null;

  const startAuthGen = authGeneration;
  const startWorkerVer = workerSyncVersion.get(workerId) ?? 0;
  pendingControlAction.value = actionKey;
  globalError.value = null;
  actionNotice.value = null;
  try {
    const res = await kickFn(workerId);
    if (authGeneration !== startAuthGen || me.value === null) return null;
    if ((workerSyncVersion.get(workerId) ?? 0) === startWorkerVer) {
      workers.value = workers.value.map((w) =>
        w.worker_id === workerId ? { ...w, status: "offline" } : w,
      );
    }
    actionNotice.value = `Disconnected @${workerId} (epoch #${res.conn_epoch}).`;
    return res;
  } catch (err) {
    handleApiFailure(err, startAuthGen);
    return null;
  } finally {
    if (authGeneration === startAuthGen && pendingControlAction.value === actionKey) {
      pendingControlAction.value = null;
    }
  }
}

export async function triggerWorkerHandoffAction(
  workerId: string,
  req: TriggerHandoffRequest = {},
  triggerFn: typeof triggerWorkerHandoff = triggerWorkerHandoff,
): Promise<TriggerHandoffResponse | null> {
  if (me.value === null) return null;
  const actionKey = `handoff:${workerId}`;
  if (pendingControlAction.value !== null) return null;

  const startAuthGen = authGeneration;
  const startWorkerVer = workerSyncVersion.get(workerId) ?? 0;
  pendingControlAction.value = actionKey;
  globalError.value = null;
  actionNotice.value = null;
  try {
    const payload: TriggerHandoffRequest = {
      trigger_kind: req.trigger_kind ?? "manual",
      ...(req.note ? { note: req.note } : {}),
      room_id: req.room_id ?? activeRoomId.value,
    };
    const res = await triggerFn(workerId, payload);
    if (authGeneration !== startAuthGen || me.value === null) return null;
    // Also cross-check the latest synced worker state (e.g. from reconnect `snapshot.init` or
    // `worker.updated`) in case completion happened while WS was disconnected (`REQ-074 R7`).
    const workerSyncedSinceStart = (workerSyncVersion.get(workerId) ?? 0) !== startWorkerVer;
    const latestWorker = workers.value.find((w) => w.worker_id === workerId);
    const supersededBySyncedWorker =
      workerSyncedSinceStart &&
      latestWorker !== undefined &&
      (!latestWorker.handoff_requested ||
        latestWorker.active_generation > res.from_generation ||
        (latestWorker.handoff_requested_id != null &&
          latestWorker.handoff_requested_id !== res.handoff_id));
    if (supersededBySyncedWorker) {
      return res;
    }
    const applied = applyHandoffStatusUpdate(workerId, res.handoff_id, res.status, "rest");
    if (applied) {
      if (!workerSyncedSinceStart) {
        workers.value = workers.value.map((w) =>
          w.worker_id === workerId
            ? { ...w, handoff_requested: true, handoff_requested_id: res.handoff_id }
            : w,
        );
      }
      actionNotice.value =
        res.status === "scheduled"
          ? `Scheduled context handoff for @${workerId} (gen #${res.from_generation}) after current turn.`
          : `Started context handoff for @${workerId} (gen #${res.from_generation} → #${res.from_generation + 1}).`;
    }
    return res;
  } catch (err) {
    if (
      err instanceof ApiClientError &&
      err.code === "ERR_HANDOFF_CONFLICT" &&
      typeof err.details?.manual_summary_prompt === "string"
    ) {
      globalError.value = `${err.message} ${err.details.manual_summary_prompt}`;
      return null;
    }
    handleApiFailure(err, startAuthGen);
    return null;
  } finally {
    if (authGeneration === startAuthGen && pendingControlAction.value === actionKey) {
      pendingControlAction.value = null;
    }
  }
}

export async function withSecondaryAuth<T>(request: Promise<T>): Promise<T> {
  const generation = authGeneration;
  try {
    return await request;
  } catch (error) {
    handleSecondaryAuthFailure(error, generation);
    throw error;
  }
}

function handleSecondaryAuthFailure(err: unknown, expectedAuthGen: number): void {
  if (authGeneration !== expectedAuthGen || me.value === null) {
    return;
  }
  if (err instanceof ApiClientError && err.status === 401) {
    handleForcedSignOut("Session expired or revoked. Please sign in again.");
  }
}

function handleApiFailure(err: unknown, expectedAuthGen?: number): void {
  if (expectedAuthGen !== undefined && authGeneration !== expectedAuthGen) {
    return;
  }
  if (err instanceof ApiClientError && err.status === 401) {
    handleForcedSignOut("Session expired or revoked. Please sign in again.");
    return;
  }
  globalError.value =
    err instanceof Error ? err.message : "An unexpected error occurred.";
}
