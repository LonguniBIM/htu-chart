import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  LIVE_WS_TIMEFRAMES,
  isLiveWsTimeframe,
  type WsAgentContextUpdateMessage,
  type WsAgentIndicatorsUpdateMessage,
  type WsDrawingsUpdateMessage,
  type WsFeedStatusMessage,
  type WsResyncRequiredMessage,
  type WsSubscribedMessage,
} from "./types";
import { MarketWsClient } from "./wsClient";

class FakeWebSocket {
  static readonly CONNECTING = 0;
  static readonly OPEN = 1;
  static readonly CLOSING = 2;
  static readonly CLOSED = 3;
  static instances: FakeWebSocket[] = [];

  readonly url: string;
  readyState = FakeWebSocket.CONNECTING;
  readonly sentFrames: Array<Record<string, unknown>> = [];
  readonly closeCalls: Array<{ code: number | undefined; reason: string | undefined }> = [];
  private readonly listeners = new Map<string, Set<(event: unknown) => void>>();

  constructor(url: string) {
    this.url = url;
    FakeWebSocket.instances.push(this);
  }

  addEventListener(type: string, listener: (event: unknown) => void): void {
    let bucket = this.listeners.get(type);
    if (bucket === undefined) {
      bucket = new Set();
      this.listeners.set(type, bucket);
    }
    bucket.add(listener);
  }

  send(data: string): void {
    this.sentFrames.push(JSON.parse(data) as Record<string, unknown>);
  }

  close(code?: number, reason?: string): void {
    this.closeCalls.push({ code, reason });
    this.readyState = FakeWebSocket.CLOSED;
  }

  emitOpen(): void {
    this.readyState = FakeWebSocket.OPEN;
    this.dispatch("open", {});
  }

  emitClose(code: number, reason = ""): void {
    this.readyState = FakeWebSocket.CLOSED;
    this.dispatch("close", { code, reason });
  }

  emitMessage(payload: unknown): void {
    this.dispatch("message", { data: JSON.stringify(payload) });
  }

  emitError(): void {
    this.dispatch("error", {});
  }

  private dispatch(type: string, event: unknown): void {
    const bucket = this.listeners.get(type);
    if (bucket === undefined) {
      return;
    }
    for (const listener of bucket) {
      listener(event);
    }
  }
}

describe("MarketWsClient (P1-04, P1-05, P2-003)", () => {
  beforeEach(() => {
    FakeWebSocket.instances = [];
    vi.useFakeTimers();
    vi.stubGlobal("WebSocket", FakeWebSocket);
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it("ref-counts subscribe/unsubscribe across two panes sharing (contract_id, timeframe)", () => {
    /**
     * Contract: Two panes subscribing to the same (contract_id, timeframe) send only one
     * subscribe frame and only unsubscribe when the final pane releases its handle.
     * Defect caught: Duplicate WS subscribe frames or premature unsubscribe while another pane is active.
     */
    const client = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market");
    client.connect();
    const ws = FakeWebSocket.instances[0];
    expect(ws).toBeDefined();
    ws?.emitOpen();

    const unsub1 = client.subscribe("con.f.us.mes.h26", "5m");
    const unsub2 = client.subscribe("CON.F.US.MES.H26", "5m");
    expect(
      ws?.sentFrames.filter((frame) => frame.type === "subscribe"),
    ).toEqual([
      {
        type: "subscribe",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
      },
    ]);

    unsub1();
    unsub1(); // idempotent repeat call
    expect(ws?.sentFrames.filter((frame) => frame.type === "unsubscribe")).toEqual([]);

    unsub2();
    expect(
      ws?.sentFrames.filter((frame) => frame.type === "unsubscribe"),
    ).toEqual([
      {
        type: "unsubscribe",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
      },
    ]);
  });

  it("ignores stale-socket close/message/error events after disconnect() + connect()", () => {
    /**
     * Contract: A replaced socket emitting close after disconnect() + connect() must never
     * clobber the active socket's connected state, clear its heartbeat timer, or open a second socket.
     * Defect caught: Stale WS close handler clearing active pingTimer and scheduling duplicate reconnects (P1-04).
     */
    const client = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market");
    client.connect();
    const ws1 = FakeWebSocket.instances[0];
    expect(ws1).toBeDefined();
    ws1?.emitOpen();
    expect(client.getConnectionState()).toBe("connected");

    client.disconnect();
    expect(client.getConnectionState()).toBe("disconnected");

    client.connect();
    const ws2 = FakeWebSocket.instances[1];
    expect(ws2).toBeDefined();
    ws2?.emitOpen();
    expect(client.getConnectionState()).toBe("connected");

    // Stale socket fires late error/message/close events
    ws1?.emitError();
    ws1?.emitMessage({ type: "resync_required", reason: "stale", contract_id: null });
    ws1?.emitClose(1006, "stale_socket_close");

    expect(client.getConnectionState()).toBe("connected");

    // Verify active ping timer on ws2 was NOT cleared and no duplicate reconnect socket was opened
    vi.advanceTimersByTime(20_500);
    expect(ws2?.sentFrames).toContainEqual({ type: "ping" });
    expect(FakeWebSocket.instances.length).toBe(2);
  });

  it("emits resync_required (ws_reconnected) and re-subscribes after unexpected drop and reconnect", () => {
    /**
     * Contract: After an unexpected close (1006), reconnecting emits resync_required with
     * reason='ws_reconnected' and re-sends active subscriptions so panes reload missed bars.
     * Defect caught: Silent bar gaps after WS drop + reconnect (P1-05, P2-003).
     */
    const client = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market");
    const resyncEvents: WsResyncRequiredMessage[] = [];
    client.onResyncRequired((event) => {
      resyncEvents.push(event);
    });

    client.connect();
    const ws1 = FakeWebSocket.instances[0];
    expect(ws1).toBeDefined();
    client.subscribe("CON.F.US.MNQ.H26", "15m");
    ws1?.emitOpen();
    expect(resyncEvents.length).toBe(0);

    ws1?.emitClose(1006, "network_drop");
    expect(client.getConnectionState()).toBe("disconnected");

    vi.advanceTimersByTime(1_000);
    expect(FakeWebSocket.instances.length).toBe(2);
    const ws2 = FakeWebSocket.instances[1];
    expect(ws2).toBeDefined();
    expect(client.getConnectionState()).toBe("connecting");

    ws2?.emitOpen();
    expect(client.getConnectionState()).toBe("connected");
    expect(resyncEvents.length).toBe(1);
    expect(resyncEvents[0]).toEqual({
      type: "resync_required",
      reason: "ws_reconnected",
      contract_id: null,
    });
    expect(ws2?.sentFrames).toContainEqual({
      type: "subscribe",
      contract_id: "CON.F.US.MNQ.H26",
      timeframe: "15m",
    });
  });

  it("ignores stale open and bar_update/feed_status messages from a replaced socket", () => {
    /**
     * Contract: Late open and message events emitted on a replaced socket are completely ignored
     * by onBarUpdate, onFeedStatus, and onResyncRequired listeners.
     * Defect caught: Missing this.socket !== ws guard leaking stale socket bars or feed_status.
     */
    const client = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market");
    const barListener = vi.fn();
    const feedStatusListener = vi.fn();
    const resyncListener = vi.fn();
    client.onBarUpdate(barListener);
    client.onFeedStatus(feedStatusListener);
    client.onResyncRequired(resyncListener);

    client.connect();
    const ws1 = FakeWebSocket.instances[0];
    expect(ws1).toBeDefined();
    client.subscribe("CON.F.US.MES.H26", "5m");

    client.disconnect();
    client.connect();
    const ws2 = FakeWebSocket.instances[1];
    expect(ws2).toBeDefined();
    ws2?.emitOpen();

    // Stale socket fires late open and inbound bar_update/feed_status messages
    ws1?.emitOpen();
    ws1?.emitMessage({
      type: "bar_update",
      contract_id: "CON.F.US.MES.H26",
      live_mode: false,
      timeframe: "5m",
      is_recovered_historical: false,
      recovery_tag: null,
      bar: {
        time: 1000,
        open: 5000,
        high: 5002,
        low: 4999,
        close: 5001,
        volume: 15,
        is_closed: true,
      },
    });
    ws1?.emitMessage({
      type: "feed_status",
      boot_id: "boot-stale",
      status_seq: 1,
      hub_connected: false,
      global_recovery_active: false,
      feed_state: "DISCONNECTED",
      contracts: {},
    });

    expect(barListener).not.toHaveBeenCalled();
    expect(feedStatusListener).not.toHaveBeenCalled();
    expect(resyncListener).not.toHaveBeenCalled();

    // Active socket still delivers bar_update and feed_status cleanly
    ws2?.emitMessage({
      type: "bar_update",
      contract_id: "CON.F.US.MES.H26",
      live_mode: false,
      timeframe: "5m",
      is_recovered_historical: false,
      recovery_tag: null,
      bar: {
        time: 2000,
        open: 5001,
        high: 5003,
        low: 5000,
        close: 5002,
        volume: 20,
        is_closed: false,
      },
    });
    ws2?.emitMessage({
      type: "feed_status",
      boot_id: "boot-active",
      status_seq: 1,
      hub_connected: true,
      global_recovery_active: false,
      feed_state: "LIVE",
      contracts: {
        "CON.F.US.MES.H26": {
          contract_id: "CON.F.US.MES.H26",
          live_mode: false,
          state: "LIVE",
        },
      },
    });

    expect(barListener).toHaveBeenCalledTimes(1);
    expect(feedStatusListener).toHaveBeenCalledTimes(1);
  });

  it("dispatches inbound error frames to onError, ignores stale sockets, and classifies live WS timeframes (P1-01)", () => {
    /**
     * Contract: MarketWsClient.onError delivers { type: "error", detail } frames from the
     * active socket while ignoring stale-socket errors, and isLiveWsTimeframe matches
     * BarAggregator DEFAULT_AGGREGATION_TIMEFRAMES.
     * Defect caught: Silent WS error swallowing and subscribing to unsupported 3m/30m feeds.
     */
    expect(LIVE_WS_TIMEFRAMES).toEqual([
      "1m",
      "5m",
      "15m",
      "45m",
      "1h",
      "135m",
      "4h",
      "405m",
      "1d",
    ]);
    expect(isLiveWsTimeframe("3m")).toBe(false);
    expect(isLiveWsTimeframe("30m")).toBe(false);
    expect(isLiveWsTimeframe("45m")).toBe(true);
    expect(isLiveWsTimeframe("135m")).toBe(true);
    expect(isLiveWsTimeframe("405m")).toBe(true);
    for (const tf of LIVE_WS_TIMEFRAMES) {
      expect(isLiveWsTimeframe(tf)).toBe(true);
    }

    const client = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market");
    const errors: string[] = [];
    const unsubscribe = client.onError((msg) => {
      errors.push(msg.detail);
    });

    client.connect();
    const ws1 = FakeWebSocket.instances[0];
    expect(ws1).toBeDefined();
    ws1?.emitOpen();

    client.disconnect();
    client.connect();
    const ws2 = FakeWebSocket.instances[1];
    expect(ws2).toBeDefined();
    ws2?.emitOpen();

    // Replaced stale socket error must be ignored
    ws1?.emitMessage({ type: "error", detail: "stale socket error" });
    expect(errors).toEqual([]);

    // Active socket error must reach onError listener
    ws2?.emitMessage({ type: "error", detail: "Timeframe '3m' is not enabled" });
    expect(errors).toEqual(["Timeframe '3m' is not enabled"]);

    unsubscribe();
    ws2?.emitMessage({ type: "error", detail: "after unsubscribe" });
    expect(errors).toEqual(["Timeframe '3m' is not enabled"]);
  });

  it("dispatches inbound subscribed ACKs to onSubscribed and ignores stale-socket frames (P2-001)", () => {
    /**
     * Contract: MarketWsClient.onSubscribed delivers { type: "subscribed", contract_id, timeframe }
     * frames from the active socket while ignoring replaced stale-socket frames and unsubscribed frames.
     * Defect caught: Missing onSubscribed listener or stale-socket subscribed ACK triggering resync.
     */
    const client = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market");
    const subscribedEvents: WsSubscribedMessage[] = [];
    const unsubscribe = client.onSubscribed((msg) => {
      subscribedEvents.push(msg);
    });

    client.connect();
    const ws1 = FakeWebSocket.instances[0];
    expect(ws1).toBeDefined();
    ws1?.emitOpen();

    client.disconnect();
    client.connect();
    const ws2 = FakeWebSocket.instances[1];
    expect(ws2).toBeDefined();
    ws2?.emitOpen();

    // Replaced stale socket subscribed frame must be ignored
    ws1?.emitMessage({
      type: "subscribed",
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m",
    });
    expect(subscribedEvents).toEqual([]);

    // Active socket unsubscribed frame must not fire onSubscribed
    ws2?.emitMessage({
      type: "unsubscribed",
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m",
    });
    expect(subscribedEvents).toEqual([]);

    // Active socket subscribed frame reaches listener
    ws2?.emitMessage({
      type: "subscribed",
      contract_id: "CON.F.US.MES.H26",
      timeframe: "5m",
    });
    expect(subscribedEvents).toEqual([
      {
        type: "subscribed",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
      },
    ]);

    unsubscribe();
    ws2?.emitMessage({
      type: "subscribed",
      contract_id: "CON.F.US.MNQ.H26",
      timeframe: "15m",
    });
    expect(subscribedEvents).toHaveLength(1);
  });

  it("invokes onSessionExpired and schedules zero reconnects on close 1008 (P1-R12-004)", () => {
    /**
     * Contract: When the active socket closes with WS_CLOSE_POLICY_VIOLATION (1008),
     * MarketWsClient invokes onSessionExpired listeners with event.reason (or "Session expired"),
     * ignores stale-socket 1008 closes, and schedules zero reconnect attempts.
     * Defect caught: WS close 1008 silently disconnecting without notifying App to invalidate session.
     */
    const client = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market");
    const expiredReasons: string[] = [];
    const unsubscribe = client.onSessionExpired((reason) => {
      expiredReasons.push(reason);
    });

    client.connect();
    const ws1 = FakeWebSocket.instances[0];
    expect(ws1).toBeDefined();
    ws1?.emitOpen();

    // Replace socket so ws1 is stale
    client.disconnect();
    client.connect();
    const ws2 = FakeWebSocket.instances[1];
    expect(ws2).toBeDefined();
    ws2?.emitOpen();

    // Stale socket 1008 close must be ignored
    ws1?.emitClose(1008, "stale session expired");
    expect(expiredReasons).toEqual([]);

    // Active socket 1008 close notifies listener and schedules zero reconnects
    ws2?.emitClose(1008, "Session expired");
    expect(client.getConnectionState()).toBe("disconnected");
    expect(expiredReasons).toEqual(["Session expired"]);

    vi.advanceTimersByTime(60_000);
    expect(FakeWebSocket.instances.length).toBe(2);

    // Default reason fallback when event.reason is empty and unsubscribe cleanup
    client.connect();
    const ws3 = FakeWebSocket.instances[2];
    expect(ws3).toBeDefined();
    ws3?.emitOpen();
    ws3?.emitClose(1008, "");
    expect(expiredReasons).toEqual(["Session expired", "Session expired"]);

    unsubscribe();
    client.connect();
    const ws4 = FakeWebSocket.instances[3];
    ws4?.emitOpen();
    ws4?.emitClose(1008, "after unsubscribe");
    expect(expiredReasons).toHaveLength(2);
  });

  it("verifies session on pre-open close 1006 and expires session when verifySession returns false (P1-R13-001, P2-R13-001)", async () => {
    /**
     * Contract: Mid-stream closes after socket open reconnect without calling verifySession, whereas
     * a pre-open close (1006 before open) invokes verifySession(signal). When verifySession resolves
     * false, MarketWsClient fires onSessionExpired("Session expired") and schedules zero reconnects.
     * Defect caught: Browser close 1006 from pre-accept HTTP 403 looping reconnects forever.
     */
    const verifySession = vi.fn<(signal: AbortSignal) => Promise<boolean>>();
    const client = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market", verifySession);
    const expiredReasons: string[] = [];
    client.onSessionExpired((reason) => {
      expiredReasons.push(reason);
    });

    client.connect();
    const ws1 = FakeWebSocket.instances[0];
    expect(ws1).toBeDefined();
    ws1?.emitOpen();

    // Mid-stream drop after open does NOT call verifySession and schedules reconnect
    ws1?.emitClose(1006, "network_drop");
    expect(verifySession).not.toHaveBeenCalled();

    vi.advanceTimersByTime(1_000);
    expect(FakeWebSocket.instances).toHaveLength(2);
    const ws2 = FakeWebSocket.instances[1];
    expect(ws2).toBeDefined();

    // Pre-open close 1006 on reconnect triggers verifySession -> false => session expired
    let capturedSignal: AbortSignal | undefined;
    verifySession.mockImplementationOnce(async (signal) => {
      capturedSignal = signal;
      return false;
    });
    ws2?.emitClose(1006, "");
    expect(verifySession).toHaveBeenCalledTimes(1);
    expect(capturedSignal?.aborted).toBe(false);

    await Promise.resolve();
    await Promise.resolve();

    expect(expiredReasons).toEqual(["Session expired"]);
    expect(client.getConnectionState()).toBe("disconnected");

    vi.advanceTimersByTime(60_000);
    expect(FakeWebSocket.instances).toHaveLength(2);
  });

  it("reconnects after backoff when pre-open close verifySession resolves true or rejects transiently (P1-R13-001)", async () => {
    /**
     * Contract: On a pre-open close 1006, if verifySession resolves true or rejects with a
     * transient error (network/5xx), onSessionExpired does NOT fire and reconnect is scheduled.
     * Defect caught: Transient session probe failures falsely logging the user out or halting reconnects.
     */
    const verifySession = vi
      .fn<(signal: AbortSignal) => Promise<boolean>>()
      .mockResolvedValueOnce(true)
      .mockRejectedValueOnce(new Error("503 Service Unavailable"));
    const client = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market", verifySession);
    const expiredListener = vi.fn();
    client.onSessionExpired(expiredListener);

    client.connect();
    const ws1 = FakeWebSocket.instances[0];
    expect(ws1).toBeDefined();
    ws1?.emitClose(1006, "");
    expect(verifySession).toHaveBeenCalledTimes(1);

    await Promise.resolve();
    await Promise.resolve();
    expect(expiredListener).not.toHaveBeenCalled();
    expect(FakeWebSocket.instances).toHaveLength(1);

    vi.advanceTimersByTime(1_000);
    expect(FakeWebSocket.instances).toHaveLength(2);

    const ws2 = FakeWebSocket.instances[1];
    expect(ws2).toBeDefined();
    ws2?.emitClose(1006, "");
    expect(verifySession).toHaveBeenCalledTimes(2);

    await Promise.resolve();
    await Promise.resolve();
    expect(expiredListener).not.toHaveBeenCalled();
    expect(FakeWebSocket.instances).toHaveLength(2);

    vi.advanceTimersByTime(2_000);
    expect(FakeWebSocket.instances).toHaveLength(3);
  });

  it("aborts pending verifySession on disconnect() and ignores late settlement across epochs (P1-R13-001)", async () => {
    /**
     * Contract: Calling disconnect() while verifySession is pending aborts its AbortSignal and
     * advances connectionEpoch so late settlement triggers neither onSessionExpired nor reconnect.
     * Defect caught: Stale verifySession settlement logging out or reconnecting a disconnected/new epoch.
     */
    let capturedSignal: AbortSignal | undefined;
    let resolvePending!: (value: boolean) => void;
    const verifySession = vi.fn<(signal: AbortSignal) => Promise<boolean>>((signal) => {
      capturedSignal = signal;
      return new Promise<boolean>((resolve) => {
        resolvePending = resolve;
      });
    });

    const client = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market", verifySession);
    const expiredListener = vi.fn();
    client.onSessionExpired(expiredListener);

    client.connect();
    const ws1 = FakeWebSocket.instances[0];
    expect(ws1).toBeDefined();
    ws1?.emitClose(1006, "");

    expect(verifySession).toHaveBeenCalledTimes(1);
    expect(capturedSignal?.aborted).toBe(false);

    client.disconnect();
    expect(capturedSignal?.aborted).toBe(true);

    resolvePending(false);
    await Promise.resolve();
    await Promise.resolve();

    expect(expiredListener).not.toHaveBeenCalled();
    vi.advanceTimersByTime(60_000);
    expect(FakeWebSocket.instances).toHaveLength(1);
  });

  it("aborts hung verifySession probe after 5000ms deadline and schedules reconnect (P2-R15-001)", async () => {
    /**
     * Contract: When pre-open close 1006 triggers verifySession(signal) and the probe never
     * settles within SESSION_CHECK_TIMEOUT_MS (5000ms), MarketWsClient aborts the probe
     * AbortSignal, does NOT fire onSessionExpired, and schedules reconnect after backoff.
     * Defect caught: Hung /api/auth/session probe permanently stranding MarketWsClient offline (P2-R15-001).
     */
    let capturedSignal: AbortSignal | undefined;
    const verifySession = vi.fn<(signal: AbortSignal) => Promise<boolean>>((signal) => {
      capturedSignal = signal;
      return new Promise<boolean>(() => {});
    });

    const client = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market", verifySession);
    const expiredListener = vi.fn();
    client.onSessionExpired(expiredListener);

    client.connect();
    const ws1 = FakeWebSocket.instances[0];
    expect(ws1).toBeDefined();
    ws1?.emitClose(1006, "");

    expect(verifySession).toHaveBeenCalledTimes(1);
    expect(capturedSignal?.aborted).toBe(false);

    vi.advanceTimersByTime(4_999);
    expect(capturedSignal?.aborted).toBe(false);
    expect(FakeWebSocket.instances).toHaveLength(1);

    vi.advanceTimersByTime(1);
    expect(capturedSignal?.aborted).toBe(true);
    expect(expiredListener).not.toHaveBeenCalled();
    expect(FakeWebSocket.instances).toHaveLength(1);

    vi.advanceTimersByTime(999);
    expect(FakeWebSocket.instances).toHaveLength(1);

    vi.advanceTimersByTime(1);
    expect(FakeWebSocket.instances).toHaveLength(2);
    const ws2 = FakeWebSocket.instances[1];
    expect(ws2).toBeDefined();
    expect(client.getConnectionState()).toBe("connecting");
    ws2?.emitOpen();
    expect(client.getConnectionState()).toBe("connected");
  });

  it("aborts pending verifySession and ignores late resolution/rejection when connect() starts a new epoch (P2-R13-001, P2-R15-001)", async () => {
    /**
     * Contract: Calling connect() while an earlier verifySession probe is still pending aborts
     * the old probe's AbortSignal, cancels its deadline timer, and ignores any late rejection or
     * resolution from the superseded probe without affecting the active socket.
     * Defect caught: Superseded verifySession probe expiring session or scheduling duplicate reconnects on a new connect() epoch.
     */
    const signals: AbortSignal[] = [];
    const resolvers: Array<(value: boolean) => void> = [];
    const rejectors: Array<(reason?: unknown) => void> = [];
    const verifySession = vi.fn<(signal: AbortSignal) => Promise<boolean>>((signal) => {
      signals.push(signal);
      return new Promise<boolean>((resolve, reject) => {
        resolvers.push(resolve);
        rejectors.push(reject);
      });
    });

    const client = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market", verifySession);
    const expiredListener = vi.fn();
    client.onSessionExpired(expiredListener);

    // Cycle 1: direct connect() while probe #1 is pending -> old signal aborted, late rejection ignored
    client.connect();
    const ws1 = FakeWebSocket.instances[0];
    expect(ws1).toBeDefined();
    ws1?.emitClose(1006, "");
    expect(verifySession).toHaveBeenCalledTimes(1);
    expect(signals[0]?.aborted).toBe(false);

    client.connect();
    expect(signals[0]?.aborted).toBe(true);
    expect(FakeWebSocket.instances).toHaveLength(2);
    const ws2 = FakeWebSocket.instances[1];
    expect(ws2).toBeDefined();
    ws2?.emitOpen();
    expect(client.getConnectionState()).toBe("connected");

    rejectors[0]?.(new Error("late probe rejection"));
    await Promise.resolve();
    await Promise.resolve();
    expect(expiredListener).not.toHaveBeenCalled();
    expect(client.getConnectionState()).toBe("connected");
    expect(FakeWebSocket.instances).toHaveLength(2);

    // Cycle 2: disconnect() + connect() while probe #2 is pending -> old signal aborted, late resolve(false) ignored
    ws2?.emitClose(1006, "drop_after_open");
    vi.advanceTimersByTime(1_000);
    expect(FakeWebSocket.instances).toHaveLength(3);
    const ws3 = FakeWebSocket.instances[2];
    expect(ws3).toBeDefined();
    ws3?.emitClose(1006, "");
    expect(verifySession).toHaveBeenCalledTimes(2);
    expect(signals[1]?.aborted).toBe(false);

    client.disconnect();
    client.connect();
    expect(signals[1]?.aborted).toBe(true);
    expect(FakeWebSocket.instances).toHaveLength(4);
    const ws4 = FakeWebSocket.instances[3];
    expect(ws4).toBeDefined();
    ws4?.emitOpen();
    expect(client.getConnectionState()).toBe("connected");

    resolvers[1]?.(false);
    await Promise.resolve();
    await Promise.resolve();
    vi.advanceTimersByTime(10_000);

    expect(expiredListener).not.toHaveBeenCalled();
    expect(client.getConnectionState()).toBe("connected");
    expect(FakeWebSocket.instances).toHaveLength(4);
  });

  it("dispatches inbound drawings_update frames to onDrawingsUpdate and ignores stale sockets (Phase 4)", () => {
    /**
     * Contract: MarketWsClient.onDrawingsUpdate delivers { type: "drawings_update", ... }
     * frames from the active socket while ignoring stale-socket frames and cleaning up on unsubscribe.
     * Defect caught: Missing drawings_update WS routing or stale socket leaking old drawing state.
     */
    const client = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market");
    const received: WsDrawingsUpdateMessage[] = [];
    const unsubscribe = client.onDrawingsUpdate((msg) => {
      received.push(msg);
    });

    client.connect();
    const ws1 = FakeWebSocket.instances[0];
    ws1?.emitOpen();

    client.disconnect();
    client.connect();
    const ws2 = FakeWebSocket.instances[1];
    ws2?.emitOpen();

    const payload: WsDrawingsUpdateMessage = {
      type: "drawings_update",
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      scope_revision: 3,
      command_type: "create",
      can_undo: true,
      can_redo: false,
      drawings: [
        {
          id: "draw-1",
          revision: 1,
          type: "hline",
          symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          pane_id: "pane-1",
          created_by: "user",
          source_bar_refs: [],
          coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5000 }] },
          style: {},
          metadata: {},
          created_at_utc: 1700000000,
          updated_at_utc: 1700000000,
        },
      ],
    };

    ws1?.emitMessage({ ...payload, scope_revision: 1 });
    expect(received).toEqual([]);

    ws2?.emitMessage(payload);
    expect(received).toEqual([payload]);

    unsubscribe();
    ws2?.emitMessage({ ...payload, scope_revision: 4 });
    expect(received).toHaveLength(1);
  });

  it("dispatches agent_context_update and agent_indicators_update frames and honors unsubscribe", () => {
    /**
     * Contract: MarketWsClient routes agent_context_update and agent_indicators_update inbound frames
     * from the active socket to registered listeners, ignores stale sockets, and stops after unsubscribe.
     * Defect caught: Missing WS dispatch or stale-socket leak for Chart Agent context/indicator updates.
     */
    const client = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market");
    const contextMsgs: WsAgentContextUpdateMessage[] = [];
    const indicatorMsgs: WsAgentIndicatorsUpdateMessage[] = [];
    const unsubCtx = client.onAgentContextUpdate((msg) => {
      contextMsgs.push(msg);
    });
    const unsubInd = client.onAgentIndicatorsUpdate((msg) => {
      indicatorMsgs.push(msg);
    });

    client.connect();
    const ws1 = FakeWebSocket.instances[0];
    ws1?.emitOpen();

    client.disconnect();
    client.connect();
    const ws2 = FakeWebSocket.instances[1];
    ws2?.emitOpen();

    const ctxPayload: WsAgentContextUpdateMessage = {
      type: "agent_context_update",
      workspace_id: "default",
      context_revision: 5,
      active_pane_id: "pane-1",
      active_pane: {
        pane_id: "pane-1",
        root_symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        timeframe: "5m",
        live_mode: false,
        playback_mode: "live",
        visible_time_range: { from: 1700000000, to: 1700003600 },
        replay_cursor_time: null,
        selected_object_ids: [],
      },
      panes: [
        {
          pane_id: "pane-1",
          root_symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          timeframe: "5m",
          live_mode: false,
          playback_mode: "live",
          visible_time_range: { from: 1700000000, to: 1700003600 },
          replay_cursor_time: null,
          selected_object_ids: [],
        },
      ],
      updated_at_utc: 1700003600,
    };

    const indPayload: WsAgentIndicatorsUpdateMessage = {
      type: "agent_indicators_update",
      workspace_id: "default",
      pane_id: "pane-1",
      context_revision: 6,
      indicators: [
        {
          indicator_id: "ema-20",
          name: "EMA 20",
          tier: "rule_spec",
          spec_digest: "abc123",
          confirmation_timing: "on_bar_close",
          repaint_allowed: false,
          applied_at_utc: 1700003600,
          outputs: {
            lines: [
              {
                id: "ema-20",
                name: "EMA 20",
                kind: "ema",
                pane: "main",
                color: "#2962ff",
                points: [{ time: 1700000000, value: 5000 }],
              },
            ],
            markers: [],
            boxes: [],
          },
        },
      ],
    };

    // Stale socket must be ignored
    ws1?.emitMessage({ ...ctxPayload, context_revision: 1 });
    ws1?.emitMessage({ ...indPayload, context_revision: 2 });
    expect(contextMsgs).toEqual([]);
    expect(indicatorMsgs).toEqual([]);

    // Active socket dispatches both
    ws2?.emitMessage(ctxPayload);
    ws2?.emitMessage(indPayload);
    expect(contextMsgs).toEqual([ctxPayload]);
    expect(indicatorMsgs).toEqual([indPayload]);

    // Unsubscribe stops delivery
    unsubCtx();
    unsubInd();
    ws2?.emitMessage({ ...ctxPayload, context_revision: 7 });
    ws2?.emitMessage({ ...indPayload, context_revision: 8 });
    expect(contextMsgs).toHaveLength(1);
    expect(indicatorMsgs).toHaveLength(1);
  });

  it("validates bar_update.clock with decodeMarketClock and drops invalid payloads", () => {
    /**
     * Contract (WP1 / DR-001): wsClient preserves valid bar_update.clock metadata and
     * normalizes malformed clock payloads to null so stale/corrupt clocks cannot reach panes.
     * Defect caught: Forwarding unvalidated or corrupt WS clock fields into chart state.
     */
    const client = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market");
    const received: unknown[] = [];
    client.onBarUpdate((msg) => {
      received.push(msg.clock);
    });
    client.connect();
    const ws = FakeWebSocket.instances[0]!;
    ws.emitOpen();

    const validClock = {
      server_now_utc: 1765200000,
      server_now_ms: 1765200000125,
      market_open: true,
      active_bar_open_utc: 1765191900,
      active_bar_close_utc: 1765200000,
      session_close_utc: 1765231200,
      next_session_open_utc: 1765234800,
    };
    ws.emitMessage({
      type: "bar_update",
      contract_id: "CON.F.US.MES.Z26",
      live_mode: false,
      timeframe: "135m",
      is_recovered_historical: false,
      recovery_tag: null,
      bar: {
        time: 1765191900,
        open: 5950,
        high: 5952,
        low: 5949,
        close: 5951,
        volume: 10,
        is_closed: false,
      },
      clock: validClock,
    });
    ws.emitMessage({
      type: "bar_update",
      contract_id: "CON.F.US.MES.Z26",
      live_mode: false,
      timeframe: "135m",
      is_recovered_historical: false,
      recovery_tag: null,
      bar: {
        time: 1765191900,
        open: 5950,
        high: 5952,
        low: 5949,
        close: 5951,
        volume: 11,
        is_closed: false,
      },
      clock: {
        server_now_utc: 1765200000,
        server_now_ms: 1765200000125,
        market_open: true,
        active_bar_open_utc: 1765200000,
        active_bar_close_utc: 1765191900,
        session_close_utc: 1765231200,
        next_session_open_utc: 1765234800,
      },
    });

    expect(received).toEqual([validClock, null]);
  });

  it("merges cross-channel (boot_id, status_seq), handles restart 914->1, rejects stale REST/partial weakening, and enforces per-contract isolation (Packet 2B)", () => {
    const client = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market");
    const delivered: WsFeedStatusMessage[] = [];
    client.onFeedStatus((msg) => delivered.push(msg));

    // Before WS open, effective health is DISCONNECTED regardless of REST.
    expect(client.getEffectiveContractHealth("CON.F.US.MES.Z26", false)).toBe("DISCONNECTED");

    client.connect();
    const ws = FakeWebSocket.instances[0]!;
    ws.emitOpen();

    // Boot A at status_seq=914 sets global_recovery_active=true.
    ws.emitMessage({
      type: "feed_status",
      boot_id: "boot-A",
      status_seq: 914,
      hub_connected: true,
      global_recovery_active: true,
      feed_state: "RECOVERING",
      contracts: {
        "CON.F.US.MES.Z26": {
          contract_id: "CON.F.US.MES.Z26",
          live_mode: false,
          state: "LIVE",
        },
        "CON.F.US.MNQ.Z26": {
          contract_id: "CON.F.US.MNQ.Z26",
          live_mode: false,
          state: "LIVE",
        },
      },
    });
    expect(client.getActiveBootId()).toBe("boot-A");
    expect(client.getLastStatusSeq()).toBe(914);
    expect(client.getEffectiveContractHealth("CON.F.US.MNQ.Z26", false)).toBe("RECOVERING");

    // Stale REST (same boot, seq <= 914) is discarded.
    expect(
      client.applyRestStatusSnapshot({
        boot_id: "boot-A",
        status_seq: 914,
        hub_connected: true,
        global_recovery_active: false,
        feed_state: "LIVE",
        contracts: {},
      }),
    ).toBe(false);
    expect(client.getGlobalRecoveryActive()).toBe(true);

    // Partial WS frame without hub_connected/global_recovery_active/contracts is rejected.
    ws.emitMessage({
      type: "feed_status",
      boot_id: "boot-A",
      status_seq: 915,
      feed_state: "LIVE",
    });
    expect(client.getLastStatusSeq()).toBe(914);
    expect(client.getGlobalRecoveryActive()).toBe(true);
    expect(client.getEffectiveContractHealth("CON.F.US.MNQ.Z26", false)).toBe("RECOVERING");

    // Out-of-order lower status_seq=913 frame is rejected.
    ws.emitMessage({
      type: "feed_status",
      boot_id: "boot-A",
      status_seq: 913,
      hub_connected: true,
      global_recovery_active: false,
      feed_state: "LIVE",
      contracts: {},
    });
    expect(client.getLastStatusSeq()).toBe(914);
    expect(delivered.some((m) => m.status_seq === 913 && m.global_recovery_active === false)).toBe(
      false,
    );

    // Server restarts: boot-B status_seq=1 is adopted immediately despite 914 -> 1!
    ws.emitMessage({
      type: "feed_status",
      boot_id: "boot-B",
      status_seq: 1,
      hub_connected: true,
      global_recovery_active: false,
      feed_state: "RECOVERING",
      contracts: {
        "CON.F.US.MES.Z26": {
          contract_id: "CON.F.US.MES.Z26",
          live_mode: false,
          state: "RECOVERING",
        },
        "CON.F.US.MNQ.Z26": {
          contract_id: "CON.F.US.MNQ.Z26",
          live_mode: false,
          state: "LIVE",
        },
      },
    });
    expect(client.getActiveBootId()).toBe("boot-B");
    expect(client.getLastStatusSeq()).toBe(1);
    expect(client.getEffectiveContractHealth("CON.F.US.MES.Z26", false)).toBe("RECOVERING");
    expect(client.getEffectiveContractHealth("CON.F.US.MNQ.Z26", false)).toBe("LIVE");
    // Unknown contract or live_mode mismatch resolves fail-closed to DISCONNECTED.
    expect(client.getEffectiveContractHealth("CON.F.US.MNQ.Z26", true)).toBe("DISCONNECTED");
    expect(client.getEffectiveContractHealth("CON.F.US.MYM.Z26", false)).toBe("DISCONNECTED");

    // Delayed REST from retired boot-A (seq=999) is discarded!
    expect(
      client.applyRestStatusSnapshot({
        boot_id: "boot-A",
        status_seq: 999,
        hub_connected: true,
        global_recovery_active: false,
        feed_state: "LIVE",
        contracts: {},
      }),
    ).toBe(false);
    expect(client.getActiveBootId()).toBe("boot-B");

    // Newer REST from boot-B (seq=2 > 1) is accepted cleanly.
    expect(
      client.applyRestStatusSnapshot({
        boot_id: "boot-B",
        status_seq: 2,
        hub_connected: true,
        global_recovery_active: false,
        feed_state: "LIVE",
        contracts: {
          "CON.F.US.MES.Z26": {
            contract_id: "CON.F.US.MES.Z26",
            live_mode: false,
            state: "LIVE",
          },
          "CON.F.US.MNQ.Z26": {
            contract_id: "CON.F.US.MNQ.Z26",
            live_mode: false,
            state: "LIVE",
          },
        },
      }),
    ).toBe(true);
    expect(client.getEffectiveContractHealth("CON.F.US.MES.Z26", false)).toBe("LIVE");

    // Browser WS close immediately forces DISCONNECTED even if REST was LIVE,
    // and reconnect stays DISCONNECTED until the first complete snapshot arrives.
    ws.emitClose(1006, "network drop");
    expect(client.getEffectiveContractHealth("CON.F.US.MNQ.Z26", false)).toBe("DISCONNECTED");

    vi.useFakeTimers();
    try {
      vi.advanceTimersByTime(1000);
      const ws2 = FakeWebSocket.instances[1]!;
      expect(ws2).toBeDefined();
      ws2.emitOpen();
      expect(client.getEffectiveContractHealth("CON.F.US.MNQ.Z26", false)).toBe("DISCONNECTED");

      // Partial snapshot missing feed_state after reconnect is rejected and keeps DISCONNECTED.
      ws2.emitMessage({
        type: "feed_status",
        boot_id: "boot-B",
        status_seq: 3,
        hub_connected: true,
        global_recovery_active: false,
        contracts: {},
      });
      expect(client.getEffectiveContractHealth("CON.F.US.MNQ.Z26", false)).toBe("DISCONNECTED");

      // REST /api/status while awaiting initial WS snapshot MUST NOT clear DISCONNECTED!
      expect(
        client.applyRestStatusSnapshot({
          boot_id: "boot-B",
          status_seq: 4,
          hub_connected: true,
          global_recovery_active: false,
          feed_state: "LIVE",
          contracts: {
            "CON.F.US.MNQ.Z26": {
              contract_id: "CON.F.US.MNQ.Z26",
              live_mode: false,
              state: "LIVE",
            },
          },
        }),
      ).toBe(false);
      expect(client.isAwaitingInitialSnapshot()).toBe(true);
      expect(client.getEffectiveContractHealth("CON.F.US.MNQ.Z26", false)).toBe("DISCONNECTED");

      // Partial snapshot after reconnect is rejected and keeps DISCONNECTED.
      ws2.emitMessage({
        type: "feed_status",
        boot_id: "boot-B",
        status_seq: 3,
        feed_state: "LIVE",
      });
      expect(client.getEffectiveContractHealth("CON.F.US.MNQ.Z26", false)).toBe("DISCONNECTED");

      // Complete snapshot after reconnect clears barrier and restores LIVE.
      ws2.emitMessage({
        type: "feed_status",
        boot_id: "boot-B",
        status_seq: 5,
        hub_connected: true,
        global_recovery_active: false,
        feed_state: "LIVE",
        contracts: {
          "CON.F.US.MNQ.Z26": {
            contract_id: "CON.F.US.MNQ.Z26",
            live_mode: false,
            state: "LIVE",
          },
        },
      });
      expect(client.isAwaitingInitialSnapshot()).toBe(false);
      expect(client.getEffectiveContractHealth("CON.F.US.MNQ.Z26", false)).toBe("LIVE");
    } finally {
      vi.useRealTimers();
    }
  });

  it("blocks partial feed_status on initial WS open until first complete authoritative snapshot (P2-06)", () => {
    const client = new MarketWsClient(() => "ws://127.0.0.1:8000/ws/market");
    const delivered: WsFeedStatusMessage[] = [];
    client.onFeedStatus((msg) => delivered.push(msg));

    client.connect();
    const ws1 = FakeWebSocket.instances[0]!;
    ws1.emitOpen();

    expect(client.isAwaitingInitialSnapshot()).toBe(true);
    expect(client.getEffectiveContractHealth("CON.F.US.MES.Z26", false)).toBe("DISCONNECTED");

    // Partial initial feed_status (legacy shape missing boot_id/status_seq/hub_connected/contracts)
    // must be rejected without relaxing DISCONNECTED.
    ws1.emitMessage({ type: "feed_status", feed_state: "LIVE" });
    expect(delivered).toHaveLength(0);
    expect(client.isAwaitingInitialSnapshot()).toBe(true);
    expect(client.getLastFeedState()).toBeNull();
    expect(client.getEffectiveContractHealth("CON.F.US.MES.Z26", false)).toBe("DISCONNECTED");

    // Complete initial authoritative snapshot clears barrier and restores LIVE.
    ws1.emitMessage({
      type: "feed_status",
      boot_id: "boot-init",
      status_seq: 1,
      hub_connected: true,
      global_recovery_active: false,
      feed_state: "LIVE",
      contracts: {
        "CON.F.US.MES.Z26": {
          contract_id: "CON.F.US.MES.Z26",
          live_mode: false,
          state: "LIVE",
        },
      },
    });
    expect(delivered).toHaveLength(1);
    expect(client.isAwaitingInitialSnapshot()).toBe(false);
    expect(client.getEffectiveContractHealth("CON.F.US.MES.Z26", false)).toBe("LIVE");
  });
});
