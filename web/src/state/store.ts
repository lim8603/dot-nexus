import { computed, signal } from "@preact/signals";
import {
  ApiClientError,
  createNoAuthSession,
  createRoom,
  getAuthMe,
  getAuthMode,
  listMessages,
  loginWithToken,
  logoutSession,
  postMessage,
  uploadRoomFile,
  type ListMessagesOptions,
} from "../lib/api";
import { UiWsClient, type SessionProbeResult, type WsConnectionState } from "../lib/ws";
import type {
  AttachmentDto,
  AuthModeResponse,
  CreateRoomRequest,
  HumanIdentity,
  HumanPresenceDto,
  KillSwitchStateDto,
  LockWaiterDto,
  MessageDto,
  MessageListResponse,
  ResourceLockDto,
  RoomSummary,
  UiServerFrame,
  WorkerSummary,
} from "../types";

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
export const locks = signal<ResourceLockDto[]>([]);
export const waiters = signal<LockWaiterDto[]>([]);
export const killSwitch = signal<KillSwitchStateDto>({ global: false, rooms: [] });

export const adminUsersModalOpen = signal<boolean>(false);
export const globalError = signal<string | null>(null);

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
  locks.value = [];
  waiters.value = [];
  adminUsersModalOpen.value = false;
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
  const current = rooms.value;
  const idx = current.findIndex((r) => r.room_id === updated.room_id);
  if (idx === -1) {
    rooms.value = [...current, updated];
  } else {
    const copy = current.slice();
    copy[idx] = updated;
    rooms.value = copy;
  }
}

function handleWsFrame(frame: UiServerFrame, isReconnect: boolean): void {
  switch (frame.type) {
    case "snapshot.init": {
      const snap = frame.payload as {
        me: HumanIdentity;
        humans_online: HumanPresenceDto[];
        rooms: RoomSummary[];
        workers: WorkerSummary[];
        locks: ResourceLockDto[];
        waiters: LockWaiterDto[];
        kill_switch: KillSwitchStateDto;
      };
      me.value = snap.me;
      humansOnline.value = snap.humans_online;
      rooms.value = snap.rooms;
      workers.value = snap.workers;
      locks.value = snap.locks;
      waiters.value = snap.waiters;
      killSwitch.value = snap.kill_switch;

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
      upsertRoom(frame.payload as RoomSummary);
      break;
    }
    case "ambient.updated": {
      const p = frame.payload as { room_id: string; ambient_worker_count: number };
      rooms.value = rooms.value.map((r) =>
        r.room_id === p.room_id
          ? { ...r, ambient_worker_count: p.ambient_worker_count }
          : r,
      );
      break;
    }
    case "message.created": {
      const msg = frame.payload as MessageDto;
      updateTimeline(msg.room_id, (prev) => applyLiveMessageToTimeline(prev, msg));
      break;
    }
    case "worker.updated": {
      const updated = frame.payload as WorkerSummary;
      const list = workers.value;
      const idx = list.findIndex((w) => w.worker_id === updated.worker_id);
      if (idx === -1) {
        workers.value = [...list, updated];
      } else {
        const copy = list.slice();
        copy[idx] = updated;
        workers.value = copy;
      }
      break;
    }
    case "lock.updated": {
      const p = frame.payload as {
        locks: ResourceLockDto[];
        waiters: LockWaiterDto[];
      };
      locks.value = p.locks;
      waiters.value = p.waiters;
      break;
    }
    case "kill_switch.updated": {
      killSwitch.value = frame.payload as KillSwitchStateDto;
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

export async function selectRoom(roomId: string): Promise<void> {
  activeRoomId.value = roomId;
  wsClient.subscribeRoom(roomId);
  await ensureRoomLoaded(roomId);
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

export async function loadOlderMessages(roomId: string): Promise<void> {
  const current = timelines.value[roomId];
  if (!current || !current.hasMore || current.loadingOlder || current.oldestCursor === null) {
    return;
  }

  const startAuthGen = authGeneration;
  updateTimeline(roomId, (prev) => ({ ...prev, loadingOlder: true }));
  try {
    const page = await listMessages(roomId, {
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
    updateTimeline(roomId, (prev) => applyRestPostedMessageToTimeline(prev, msg));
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
