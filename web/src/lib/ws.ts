import type { UiClientFrame, UiServerFrame } from "../types";

export type WsConnectionState =
  | "disconnected"
  | "connecting"
  | "connected"
  | "resyncing";

export type SessionProbeResult = "valid" | "revoked" | "network_error";

export interface WsClientCallbacks {
  onStateChange: (state: WsConnectionState) => void;
  onFrame: (frame: UiServerFrame, isReconnect: boolean) => void;
  onSessionRevoked: (reason: string) => void;
  /**
   * Called immediately when an active/connecting socket drops unexpectedly (`code !== 4001`) so
   * the store can freeze every loaded room's `resyncCursor` BEFORE any offline REST post or
   * reconnect snapshot arrives (`REQ-031 R1`).
   */
  onDisconnect?: () => void;
  /**
   * Called before reconnecting after an abnormal/unexpected close (`code !== 4001`) so a session
   * revoked or expired while offline (`GET /api/v1/auth/me` -> `401`) terminates the reconnect
   * loop and returns the user to the login screen, whereas transient network errors keep retrying
   * (`REQ-030 R4`).
   */
  verifySession?: () => Promise<SessionProbeResult>;
}

/**
 * Resilient `WS /ws/ui` transport client (`interface_contract.md` §3.1, `REQ-026 R4`, `REQ-027 R2`,
 * `REQ-030 R4`):
 * - Uses same-origin `HttpOnly` session cookie (never passes credentials in URL query strings).
 * - Immediately halts reconnect on application close code `4001` (session revoked/expired).
 * - On abnormal close (`1006`, `4002`, etc.), probes `/api/v1/auth/me` under backoff before opening
 *   the next socket: `401` forces sign-out, network failures continue capped exponential backoff.
 */
export class UiWsClient {
  private ws: WebSocket | null = null;
  private reconnectTimer: number | null = null;
  private backoffMs = 500;
  private stopped = true;
  private hasConnectedOnce = false;
  private pendingReconnectResync = false;
  private subscribedRoomId: string | null = null;
  private connectEpoch = 0;
  private readonly callbacks: WsClientCallbacks;

  constructor(callbacks: WsClientCallbacks) {
    this.callbacks = callbacks;
  }

  start(initialRoomId: string | null): void {
    this.stopped = false;
    this.connectEpoch += 1;
    this.subscribedRoomId = initialRoomId;
    this.backoffMs = 500;
    this.hasConnectedOnce = false;
    this.pendingReconnectResync = false;
    this.openSocket(this.connectEpoch);
  }

  stop(): void {
    this.stopped = true;
    this.connectEpoch += 1;
    this.clearReconnectTimer();
    if (this.ws) {
      const sock = this.ws;
      this.ws = null;
      try {
        sock.close(1000, "client logout");
      } catch {
        // Ignore close errors on already-closed sockets.
      }
    }
    this.callbacks.onStateChange("disconnected");
  }

  subscribeRoom(roomId: string): void {
    this.subscribedRoomId = roomId;
    this.sendFrame({
      type: "room.subscribe",
      payload: { room_id: roomId },
    });
  }

  private sendFrame(frame: UiClientFrame): void {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify(frame));
    }
  }

  private async reconnectWithProbe(epoch: number): Promise<void> {
    if (this.stopped || epoch !== this.connectEpoch) return;

    if (this.callbacks.verifySession) {
      this.callbacks.onStateChange("resyncing");
      let probe: SessionProbeResult;
      try {
        probe = await this.callbacks.verifySession();
      } catch {
        probe = "network_error";
      }

      if (this.stopped || epoch !== this.connectEpoch) return;

      if (probe === "revoked") {
        this.stopped = true;
        this.clearReconnectTimer();
        this.callbacks.onStateChange("disconnected");
        this.callbacks.onSessionRevoked(
          "Session expired or revoked while disconnected. Please sign in again.",
        );
        return;
      }

      if (probe === "network_error") {
        // Hub/network temporarily unreachable — never log out prematurely; continue backoff.
        this.scheduleReconnect(epoch);
        return;
      }
    }

    this.openSocket(epoch);
  }

  private openSocket(epoch: number): void {
    if (this.stopped || epoch !== this.connectEpoch) return;
    this.clearReconnectTimer();

    const wsProto = window.location.protocol === "https:" ? "wss:" : "ws:";
    const url = `${wsProto}//${window.location.host}/ws/ui`;
    this.callbacks.onStateChange(
      this.pendingReconnectResync ? "resyncing" : "connecting",
    );

    const sock = new WebSocket(url);
    this.ws = sock;

    sock.onopen = () => {
      if (this.ws !== sock || epoch !== this.connectEpoch) return;
      this.backoffMs = 500;
      this.callbacks.onStateChange(
        this.pendingReconnectResync ? "resyncing" : "connected",
      );
      if (this.subscribedRoomId) {
        this.sendFrame({
          type: "room.subscribe",
          payload: { room_id: this.subscribedRoomId },
        });
      }
    };

    sock.onmessage = (event) => {
      if (this.ws !== sock || epoch !== this.connectEpoch || typeof event.data !== "string") {
        return;
      }
      let frame: UiServerFrame;
      try {
        frame = JSON.parse(event.data) as UiServerFrame;
      } catch {
        return;
      }

      if (frame.type === "resync.required") {
        this.pendingReconnectResync = true;
        this.callbacks.onStateChange("resyncing");
      }

      const isReconnectSnapshot =
        frame.type === "snapshot.init" &&
        (this.hasConnectedOnce || this.pendingReconnectResync);

      if (frame.type === "snapshot.init") {
        this.hasConnectedOnce = true;
        this.pendingReconnectResync = false;
        this.callbacks.onStateChange("connected");
      }

      this.callbacks.onFrame(frame, isReconnectSnapshot);
    };

    sock.onclose = (ev) => {
      if (this.ws !== sock || epoch !== this.connectEpoch) return;
      this.ws = null;

      if (this.stopped) {
        this.callbacks.onStateChange("disconnected");
        return;
      }

      // 4001: server explicitly revoked/rotated/expired this Human session.
      if (ev.code === 4001) {
        this.stopped = true;
        this.callbacks.onStateChange("disconnected");
        this.callbacks.onSessionRevoked(
          ev.reason || "Session was revoked or expired. Please sign in again.",
        );
        return;
      }

      // 4002 or abnormal disconnect (including offline 401 handshake -> browser close 1006):
      // freeze room resync cursors IMMEDIATELY before scheduling backoff reconnect (`REQ-031 R1`).
      this.pendingReconnectResync = true;
      this.callbacks.onStateChange("resyncing");
      this.callbacks.onDisconnect?.();
      this.scheduleReconnect(epoch);
    };

    sock.onerror = () => {
      // Browser fires `onclose` immediately after `onerror`; let `onclose` handle backoff/probe.
    };
  }

  private scheduleReconnect(epoch: number): void {
    if (this.stopped || epoch !== this.connectEpoch) return;
    this.clearReconnectTimer();
    const delay = this.backoffMs;
    this.backoffMs = Math.min(this.backoffMs * 2, 5000);
    this.reconnectTimer = window.setTimeout(() => {
      this.reconnectTimer = null;
      void this.reconnectWithProbe(epoch);
    }, delay);
  }

  private clearReconnectTimer(): void {
    if (this.reconnectTimer !== null) {
      window.clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }
}
