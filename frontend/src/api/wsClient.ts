import {
  decodeMarketClock,
  type ContractHealthSnapshot,
  type StatusResponse,
  type Timeframe,
  type WsAgentContextUpdateMessage,
  type WsAgentIndicatorsUpdateMessage,
  type WsBarUpdateMessage,
  type WsDrawingsUpdateMessage,
  type WsErrorMessage,
  type WsFeedStatusMessage,
  type WsInboundMessage,
  type WsResyncRequiredMessage,
  type WsSubscribedMessage,
} from "./types";

export type WsConnectionState = "disconnected" | "connecting" | "connected";

type BarUpdateListener = (message: WsBarUpdateMessage) => void;
type FeedStatusListener = (message: WsFeedStatusMessage) => void;
type ResyncRequiredListener = (message: WsResyncRequiredMessage) => void;
type SubscribedListener = (message: WsSubscribedMessage) => void;
type DrawingsUpdateListener = (message: WsDrawingsUpdateMessage) => void;
type AgentContextUpdateListener = (message: WsAgentContextUpdateMessage) => void;
type AgentIndicatorsUpdateListener = (message: WsAgentIndicatorsUpdateMessage) => void;
type ErrorListener = (message: WsErrorMessage) => void;
type ConnectionStateListener = (state: WsConnectionState) => void;
type SessionExpiredListener = (reason: string) => void;
type SubscribeFrameSentListener = (contractId: string, timeframe: Timeframe) => void;

interface SubscriptionEntry {
  contractId: string;
  timeframe: Timeframe;
  count: number;
}

const INITIAL_BACKOFF_MS = 1000;
const MAX_BACKOFF_MS = 30000;
const PING_INTERVAL_MS = 20000;
const SESSION_CHECK_TIMEOUT_MS = 5000;
const WS_CLOSE_POLICY_VIOLATION = 1008;
const WS_CLOSE_SLOW_CONSUMER = 4008;

function subscriptionKey(contractId: string, timeframe: Timeframe): string {
  return `${contractId.trim().toUpperCase()}|${timeframe.trim().toLowerCase()}`;
}

export function buildMarketWsUrl(): string {
  const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
  return `${protocol}//${window.location.host}/ws/market`;
}

export class MarketWsClient {
  private socket: WebSocket | null = null;
  private shouldRun = false;
  private hasConnectedOnce = false;
  private reconnectAttempt = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private pingTimer: ReturnType<typeof setInterval> | null = null;
  private connectionState: WsConnectionState = "disconnected";
  private lastFeedState: string | null = null;
  private activeBootId: string | null = null;
  private activeBootIdSource: "ws" | "rest" | null = null;
  private readonly retiredBootIds = new Set<string>();
  private lastStatusSeq = 0;
  private hubConnected: boolean | null = null;
  private globalRecoveryActive: boolean | null = null;
  private contractsHealth: Record<string, ContractHealthSnapshot> = {};
  private hasAuthoritativeContracts = false;
  private awaitingCompleteSnapshotAfterConnect = false;

  private readonly subscriptions = new Map<string, SubscriptionEntry>();
  private readonly barListeners = new Set<BarUpdateListener>();
  private readonly feedStatusListeners = new Set<FeedStatusListener>();
  private readonly resyncListeners = new Set<ResyncRequiredListener>();
  private readonly subscribedListeners = new Set<SubscribedListener>();
  private readonly drawingsUpdateListeners = new Set<DrawingsUpdateListener>();
  private readonly agentContextUpdateListeners = new Set<AgentContextUpdateListener>();
  private readonly agentIndicatorsUpdateListeners = new Set<AgentIndicatorsUpdateListener>();
  private readonly errorListeners = new Set<ErrorListener>();
  private readonly connectionListeners = new Set<ConnectionStateListener>();
  private readonly sessionExpiredListeners = new Set<SessionExpiredListener>();
  private readonly subscribeFrameSentListeners = new Set<SubscribeFrameSentListener>();
  private readonly urlFactory: () => string;
  private readonly verifySession: ((signal: AbortSignal) => Promise<boolean>) | undefined;
  private sessionCheckController: AbortController | null = null;
  private sessionCheckTimer: ReturnType<typeof setTimeout> | null = null;
  private connectionEpoch = 0;

  constructor(
    urlFactory: () => string = buildMarketWsUrl,
    verifySession?: (signal: AbortSignal) => Promise<boolean>,
  ) {
    this.urlFactory = urlFactory;
    this.verifySession = verifySession;
  }

  getState(): WsConnectionState {
    return this.connectionState;
  }

  getConnectionState(): WsConnectionState {
    return this.connectionState;
  }

  getLastFeedState(): string | null {
    return this.lastFeedState;
  }

  getActiveBootId(): string | null {
    return this.activeBootId;
  }

  getLastStatusSeq(): number {
    return this.lastStatusSeq;
  }

  getHubConnected(): boolean | null {
    return this.hubConnected;
  }

  getGlobalRecoveryActive(): boolean | null {
    return this.globalRecoveryActive;
  }

  isAwaitingInitialSnapshot(): boolean {
    return this.awaitingCompleteSnapshotAfterConnect;
  }

  getContractsHealth(): Record<string, ContractHealthSnapshot> {
    return { ...this.contractsHealth };
  }

  getEffectiveContractHealth(
    contractId: string | null | undefined,
    liveMode?: boolean | null,
  ): string | null {
    if (this.connectionState !== "connected" || this.awaitingCompleteSnapshotAfterConnect) {
      return "DISCONNECTED";
    }
    if (this.hubConnected === false) {
      return "DISCONNECTED";
    }
    if (this.globalRecoveryActive === true) {
      return "RECOVERING";
    }
    if (this.hasAuthoritativeContracts) {
      const normalizedCid = contractId?.trim().toUpperCase() ?? "";
      if (!normalizedCid) {
        return "DISCONNECTED";
      }
      const entry = this.contractsHealth[normalizedCid];
      if (entry === undefined) {
        return "DISCONNECTED";
      }
      if (
        liveMode !== undefined &&
        liveMode !== null &&
        entry.live_mode !== liveMode
      ) {
        return "DISCONNECTED";
      }
      return entry.state;
    }
    return this.lastFeedState;
  }

  applyRestStatusSnapshot(status: StatusResponse): boolean {
    return this.mergeHealthSnapshot(status, "rest");
  }

  private mergeHealthSnapshot(
    msg: WsFeedStatusMessage | StatusResponse,
    source: "ws" | "rest",
  ): boolean {
    const rawBootId =
      typeof msg.boot_id === "string" && msg.boot_id.trim().length > 0
        ? msg.boot_id.trim()
        : null;
    const rawSeq =
      typeof msg.status_seq === "number" &&
      Number.isFinite(msg.status_seq) &&
      msg.status_seq >= 0
        ? Math.floor(msg.status_seq)
        : null;
    const hasBooleanFlags =
      typeof msg.hub_connected === "boolean" &&
      typeof msg.global_recovery_active === "boolean";
    const hasContractsMap =
      msg.contracts !== undefined &&
      msg.contracts !== null &&
      typeof msg.contracts === "object" &&
      !Array.isArray(msg.contracts);
    const hasFeedState =
      typeof msg.feed_state === "string" && msg.feed_state.trim().length > 0;
    const isComplete =
      rawBootId !== null &&
      rawSeq !== null &&
      hasBooleanFlags &&
      hasContractsMap &&
      hasFeedState;

    if (
      rawBootId !== null ||
      rawSeq !== null ||
      this.activeBootId !== null ||
      this.awaitingCompleteSnapshotAfterConnect
    ) {
      if (!isComplete) {
        return false;
      }
      if (this.awaitingCompleteSnapshotAfterConnect && source !== "ws") {
        return false;
      }
    } else {
      if (typeof msg.feed_state !== "string" || !msg.feed_state.trim()) {
        return false;
      }
      this.lastFeedState = msg.feed_state;
      return true;
    }

    if (this.activeBootId !== null && rawBootId !== this.activeBootId) {
      if (source === "rest") {
        if (
          this.retiredBootIds.has(rawBootId) ||
          this.activeBootIdSource === "ws" ||
          this.connectionState === "connected"
        ) {
          return false;
        }
      }
      this.retiredBootIds.add(this.activeBootId);
      this.activeBootId = rawBootId;
      this.activeBootIdSource = source;
      this.lastStatusSeq = rawSeq;
    } else if (this.activeBootId === null) {
      if (source === "rest" && this.retiredBootIds.has(rawBootId)) {
        return false;
      }
      this.activeBootId = rawBootId;
      this.activeBootIdSource = source;
      this.lastStatusSeq = rawSeq;
    } else {
      if (source === "rest" && rawSeq <= this.lastStatusSeq) {
        return false;
      }
      if (source === "ws" && rawSeq < this.lastStatusSeq) {
        return false;
      }
      this.lastStatusSeq = rawSeq;
      if (source === "ws") {
        this.activeBootIdSource = "ws";
      }
    }

    this.hubConnected = msg.hub_connected as boolean;
    this.globalRecoveryActive = msg.global_recovery_active as boolean;
    const normalized: Record<string, ContractHealthSnapshot> = {};
    for (const [k, v] of Object.entries(msg.contracts as Record<string, ContractHealthSnapshot>)) {
      if (v && typeof v === "object") {
        normalized[k.trim().toUpperCase()] = { ...v };
      }
    }
    this.contractsHealth = normalized;
    this.hasAuthoritativeContracts = true;
    if (typeof msg.feed_state === "string" && msg.feed_state.trim()) {
      this.lastFeedState = msg.feed_state;
    }
    this.awaitingCompleteSnapshotAfterConnect = false;
    return true;
  }

  connect(): void {
    this.shouldRun = true;
    if (
      this.socket !== null &&
      (this.socket.readyState === WebSocket.OPEN ||
        this.socket.readyState === WebSocket.CONNECTING)
    ) {
      return;
    }
    this.connectionEpoch += 1;
    this.abortSessionCheck();
    this.clearReconnectTimer();
    this.openSocket();
  }

  disconnect(): void {
    this.shouldRun = false;
    this.hasConnectedOnce = false;
    this.reconnectAttempt = 0;
    this.lastFeedState = null;
    this.hubConnected = null;
    this.globalRecoveryActive = null;
    this.contractsHealth = {};
    this.hasAuthoritativeContracts = false;
    this.connectionEpoch += 1;
    this.abortSessionCheck();
    this.clearTimers();
    if (this.socket !== null) {
      const sock = this.socket;
      this.socket = null;
      sock.close(1000, "client_disconnect");
    }
    this.setConnectionState("disconnected");
  }

  hasSubscription(contractId: string, timeframe: Timeframe): boolean {
    const normalizedId = contractId.trim().toUpperCase();
    const key = subscriptionKey(normalizedId, timeframe);
    return (this.subscriptions.get(key)?.count ?? 0) > 0;
  }

  onSubscribeFrameSent(listener: SubscribeFrameSentListener): () => void {
    this.subscribeFrameSentListeners.add(listener);
    return () => {
      this.subscribeFrameSentListeners.delete(listener);
    };
  }

  private emitSubscribeFrameSent(contractId: string, timeframe: Timeframe): void {
    for (const listener of this.subscribeFrameSentListeners) {
      listener(contractId, timeframe);
    }
  }

  subscribe(contractId: string, timeframe: Timeframe): () => void {
    const normalizedId = contractId.trim().toUpperCase();
    const key = subscriptionKey(normalizedId, timeframe);
    const existing = this.subscriptions.get(key);
    if (existing !== undefined) {
      existing.count += 1;
    } else {
      this.subscriptions.set(key, {
        contractId: normalizedId,
        timeframe,
        count: 1,
      });
      if (
        this.sendFrame({
          type: "subscribe",
          contract_id: normalizedId,
          timeframe,
        })
      ) {
        this.emitSubscribeFrameSent(normalizedId, timeframe);
      }
    }

    let disposed = false;
    return () => {
      if (disposed) {
        return;
      }
      disposed = true;
      const current = this.subscriptions.get(key);
      if (current === undefined) {
        return;
      }
      current.count -= 1;
      if (current.count <= 0) {
        this.subscriptions.delete(key);
        this.sendFrame({
          type: "unsubscribe",
          contract_id: current.contractId,
          timeframe: current.timeframe,
        });
      }
    };
  }

  onBarUpdate(listener: BarUpdateListener): () => void {
    this.barListeners.add(listener);
    return () => {
      this.barListeners.delete(listener);
    };
  }

  onFeedStatus(listener: FeedStatusListener): () => void {
    this.feedStatusListeners.add(listener);
    return () => {
      this.feedStatusListeners.delete(listener);
    };
  }

  onResyncRequired(listener: ResyncRequiredListener): () => void {
    this.resyncListeners.add(listener);
    return () => {
      this.resyncListeners.delete(listener);
    };
  }

  onSubscribed(listener: SubscribedListener): () => void {
    this.subscribedListeners.add(listener);
    return () => {
      this.subscribedListeners.delete(listener);
    };
  }

  onDrawingsUpdate(listener: DrawingsUpdateListener): () => void {
    this.drawingsUpdateListeners.add(listener);
    return () => {
      this.drawingsUpdateListeners.delete(listener);
    };
  }

  onAgentContextUpdate(listener: AgentContextUpdateListener): () => void {
    this.agentContextUpdateListeners.add(listener);
    return () => {
      this.agentContextUpdateListeners.delete(listener);
    };
  }

  onAgentIndicatorsUpdate(listener: AgentIndicatorsUpdateListener): () => void {
    this.agentIndicatorsUpdateListeners.add(listener);
    return () => {
      this.agentIndicatorsUpdateListeners.delete(listener);
    };
  }

  onError(listener: ErrorListener): () => void {
    this.errorListeners.add(listener);
    return () => {
      this.errorListeners.delete(listener);
    };
  }

  onConnectionState(listener: ConnectionStateListener): () => void {
    this.connectionListeners.add(listener);
    return () => {
      this.connectionListeners.delete(listener);
    };
  }

  onSessionExpired(listener: SessionExpiredListener): () => void {
    this.sessionExpiredListeners.add(listener);
    return () => {
      this.sessionExpiredListeners.delete(listener);
    };
  }

  private setConnectionState(next: WsConnectionState): void {
    if (this.connectionState === next) {
      return;
    }
    this.connectionState = next;
    for (const listener of this.connectionListeners) {
      listener(next);
    }
  }

  private openSocket(): void {
    this.setConnectionState("connecting");
    const ws = new WebSocket(this.urlFactory());
    this.socket = ws;
    let socketOpened = false;

    ws.addEventListener("open", () => {
      if (this.socket !== ws) {
        return;
      }
      socketOpened = true;
      const wasReconnect = this.hasConnectedOnce;
      this.hasConnectedOnce = true;
      this.reconnectAttempt = 0;
      if (wasReconnect || this.activeBootId !== null) {
        this.awaitingCompleteSnapshotAfterConnect = true;
      }
      this.setConnectionState("connected");
      for (const entry of this.subscriptions.values()) {
        if (entry.count > 0) {
          if (
            this.sendFrame({
              type: "subscribe",
              contract_id: entry.contractId,
              timeframe: entry.timeframe,
            })
          ) {
            this.emitSubscribeFrameSent(entry.contractId, entry.timeframe);
          }
        }
      }
      if (wasReconnect) {
        for (const listener of this.resyncListeners) {
          listener({
            type: "resync_required",
            reason: "ws_reconnected",
            contract_id: null,
          });
        }
      }
      this.clearPingTimer();
      this.pingTimer = setInterval(() => {
        this.sendFrame({ type: "ping" });
      }, PING_INTERVAL_MS);
    });

    ws.addEventListener("message", (event: MessageEvent<unknown>) => {
      if (this.socket !== ws) {
        return;
      }
      if (typeof event.data !== "string") {
        return;
      }
      let parsed: WsInboundMessage;
      try {
        parsed = JSON.parse(event.data) as WsInboundMessage;
      } catch {
        return;
      }
      if (parsed.type === "bar_update") {
        const normalizedBarMessage: WsBarUpdateMessage =
          "clock" in parsed && parsed.clock !== undefined
            ? { ...parsed, clock: decodeMarketClock(parsed.clock) }
            : parsed;
        for (const listener of this.barListeners) {
          listener(normalizedBarMessage);
        }
      } else if (parsed.type === "feed_status") {
        const accepted = this.mergeHealthSnapshot(parsed, "ws");
        if (!accepted) {
          return;
        }
        for (const listener of this.feedStatusListeners) {
          listener(parsed);
        }
      } else if (parsed.type === "resync_required") {
        for (const listener of this.resyncListeners) {
          listener(parsed);
        }
      } else if (parsed.type === "subscribed") {
        for (const listener of this.subscribedListeners) {
          listener(parsed);
        }
      } else if (parsed.type === "drawings_update") {
        for (const listener of this.drawingsUpdateListeners) {
          listener(parsed);
        }
      } else if (parsed.type === "agent_context_update") {
        for (const listener of this.agentContextUpdateListeners) {
          listener(parsed);
        }
      } else if (parsed.type === "agent_indicators_update") {
        for (const listener of this.agentIndicatorsUpdateListeners) {
          listener(parsed);
        }
      } else if (parsed.type === "error") {
        for (const listener of this.errorListeners) {
          listener(parsed);
        }
      }
    });

    ws.addEventListener("close", (event: CloseEvent) => {
      if (this.socket !== ws) {
        return;
      }
      this.socket = null;
      this.clearPingTimer();
      if (this.hasConnectedOnce || this.activeBootId !== null) {
        this.awaitingCompleteSnapshotAfterConnect = true;
      }
      this.setConnectionState("disconnected");

      if (event.code === WS_CLOSE_SLOW_CONSUMER) {
        for (const listener of this.resyncListeners) {
          listener({
            type: "resync_required",
            reason: event.reason || "slow_consumer_disconnect",
            contract_id: null,
          });
        }
      }

      if (event.code === WS_CLOSE_POLICY_VIOLATION) {
        this.shouldRun = false;
        const reason = event.reason || "Session expired";
        for (const listener of this.sessionExpiredListeners) {
          listener(reason);
        }
        return;
      }

      if (!this.shouldRun) {
        this.shouldRun = false;
        return;
      }
      if (!socketOpened && this.verifySession !== undefined) {
        const epoch = this.connectionEpoch;
        this.abortSessionCheck();
        let settled = false;
        const controller = new AbortController();
        this.sessionCheckController = controller;
        const settleSessionCheck = (isSessionValid: boolean): void => {
          if (
            settled ||
            controller.signal.aborted ||
            !this.shouldRun ||
            epoch !== this.connectionEpoch
          ) {
            return;
          }
          settled = true;
          this.clearSessionCheckTimer();
          if (this.sessionCheckController === controller) {
            this.sessionCheckController = null;
          }
          if (!isSessionValid) {
            this.shouldRun = false;
            for (const listener of this.sessionExpiredListeners) {
              listener("Session expired");
            }
            return;
          }
          this.scheduleReconnect();
        };
        this.sessionCheckTimer = setTimeout(() => {
          if (settled || !this.shouldRun || epoch !== this.connectionEpoch) {
            return;
          }
          settled = true;
          this.sessionCheckTimer = null;
          if (this.sessionCheckController === controller) {
            this.sessionCheckController = null;
          }
          controller.abort();
          if (this.shouldRun && epoch === this.connectionEpoch) {
            this.scheduleReconnect();
          }
        }, SESSION_CHECK_TIMEOUT_MS);

        let checkPromise: Promise<boolean>;
        try {
          checkPromise = this.verifySession(controller.signal);
        } catch {
          settleSessionCheck(true);
          return;
        }
        void checkPromise.then(
          (isValid) => {
            settleSessionCheck(isValid);
          },
          () => {
            settleSessionCheck(true);
          },
        );
        return;
      }
      this.scheduleReconnect();
    });

    ws.addEventListener("error", () => {
      if (this.socket !== ws) {
        return;
      }
      // Close event handles reconnect scheduling cleanly.
    });
  }

  private sendFrame(payload: Record<string, unknown>): boolean {
    if (this.socket !== null && this.socket.readyState === WebSocket.OPEN) {
      this.socket.send(JSON.stringify(payload));
      return true;
    }
    return false;
  }

  private scheduleReconnect(): void {
    if (this.reconnectTimer !== null) {
      return;
    }
    const delayMs = Math.min(
      MAX_BACKOFF_MS,
      INITIAL_BACKOFF_MS * 2 ** this.reconnectAttempt,
    );
    this.reconnectAttempt += 1;
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      if (this.shouldRun) {
        this.openSocket();
      }
    }, delayMs);
  }

  private abortSessionCheck(): void {
    this.clearSessionCheckTimer();
    if (this.sessionCheckController !== null) {
      this.sessionCheckController.abort();
      this.sessionCheckController = null;
    }
  }

  private clearSessionCheckTimer(): void {
    if (this.sessionCheckTimer !== null) {
      clearTimeout(this.sessionCheckTimer);
      this.sessionCheckTimer = null;
    }
  }

  private clearReconnectTimer(): void {
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }

  private clearPingTimer(): void {
    if (this.pingTimer !== null) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
  }

  private clearTimers(): void {
    this.clearReconnectTimer();
    this.clearPingTimer();
  }
}
