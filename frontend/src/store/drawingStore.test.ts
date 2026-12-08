import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { clearCsrfToken, login } from "../api/client";
import type { DrawingRecord, WsDrawingsUpdateMessage } from "../api/types";
import { buildDrawingScopeKey, useDrawingStore } from "./drawingStore";

function makeDrawing(id: string, price = 5000): DrawingRecord {
  return {
    id,
    revision: 1,
    type: "hline",
    symbol: "MES",
    contract_id: "CON.F.US.MES.H26",
    pane_id: "pane-1",
    created_by: "user",
    source_bar_refs: [],
    coordinates: { anchors: [{ role: "level", time: 1700000000, price }] },
    style: {},
    metadata: {},
    created_at_utc: 1700000000,
    updated_at_utc: 1700000000,
  };
}

function jsonResponse(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

describe("useDrawingStore and api/client drawing wire contract (Phase 4 Part 2)", () => {
  const scope = { symbol: "MES" as const, contractId: "CON.F.US.MES.H26", paneId: "pane-1" };
  const scopeKey = buildDrawingScopeKey("MES", "CON.F.US.MES.H26", "pane-1");

  beforeEach(() => {
    useDrawingStore.getState().setAuthErrorHandler(null);
    useDrawingStore.getState().reset();
    clearCsrfToken();
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    useDrawingStore.getState().setAuthErrorHandler(null);
    useDrawingStore.getState().reset();
    clearCsrfToken();
  });

  it("serializes mutations per scope, omits forbidden fields, and sends CSRF + actor on undo/redo", async () => {
    /**
     * Contract: Sequential mutations on the same scope serialize behind the per-scope queue so
     * expected_revision chains 0 -> 1 -> 2, POST bodies omit fields forbidden by Pydantic
     * ConfigDict(extra="forbid"), undo/redo send `actor` (not `created_by`), and X-CSRF-Token is attached.
     * Defect caught: Parallel drag/create racing on stale expected_revision or sending forbidden fields causing 422.
     */
    const recordedRequests: Array<{ url: string; method: string; headers: Record<string, string>; body: unknown }> = [];
    let releaseFirstCreate!: () => void;
    const firstCreateGate = new Promise<void>((resolve) => {
      releaseFirstCreate = resolve;
    });

    const d1 = makeDrawing("draw-1", 5000);
    const d1Updated = makeDrawing("draw-1", 5010);

    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      const method = init?.method ?? "GET";
      const headers = (init?.headers ?? {}) as Record<string, string>;
      const body = typeof init?.body === "string" ? JSON.parse(init.body) : null;
      recordedRequests.push({ url, method, headers, body });

      if (url === "/api/auth/login") {
        return jsonResponse(200, { authenticated: true, csrf_token: "csrf-drawing-secret" });
      }
      if (url === "/api/drawings/MES" && method === "POST" && (body as { action: string }).action === "create") {
        await firstCreateGate;
        return jsonResponse(200, {
          symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          pane_id: "pane-1",
          instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
          scope_revision: 1,
          can_undo: true,
          can_redo: false,
          deduplicated: false,
          affected_ids: ["draw-1"],
          drawings: [d1],
        });
      }
      if (url === "/api/drawings/MES" && method === "POST" && (body as { action: string }).action === "update") {
        return jsonResponse(200, {
          symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          pane_id: "pane-1",
          instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
          scope_revision: 2,
          can_undo: true,
          can_redo: false,
          deduplicated: false,
          affected_ids: ["draw-1"],
          drawings: [d1Updated],
        });
      }
      if (url === "/api/drawings/MES/undo" && method === "POST") {
        return jsonResponse(200, {
          symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          pane_id: "pane-1",
          instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
          scope_revision: 3,
          can_undo: true,
          can_redo: true,
          deduplicated: false,
          affected_ids: ["draw-1"],
          drawings: [d1],
        });
      }
      if (url === "/api/drawings/MES/redo" && method === "POST") {
        return jsonResponse(200, {
          symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          pane_id: "pane-1",
          instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
          scope_revision: 4,
          can_undo: true,
          can_redo: false,
          deduplicated: false,
          affected_ids: ["draw-1"],
          drawings: [d1Updated],
        });
      }
      if (url.startsWith("/api/drawings/MES?") && method === "DELETE") {
        return jsonResponse(200, {
          symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          pane_id: "pane-1",
          instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
          scope_revision: 5,
          can_undo: true,
          can_redo: false,
          deduplicated: false,
          affected_ids: ["draw-1"],
          drawings: [],
        });
      }
      return jsonResponse(500, { detail: `Unexpected ${method} ${url}` });
    });
    vi.stubGlobal("fetch", fetchMock);

    await login("pw");

    // Enqueue create and update concurrently; update must wait until create finishes and read rev 1
    const pCreate = useDrawingStore.getState().createDrawing(scope, {
      type: "hline",
      coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5000 }] },
    });
    const pUpdate = useDrawingStore.getState().updateDrawing(scope, "draw-1", {
      coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5010 }] },
    });

    await Promise.resolve();
    await Promise.resolve();
    // Only login + create have fired so far; update is queued behind create
    expect(recordedRequests).toHaveLength(2);

    releaseFirstCreate();
    await Promise.all([pCreate, pUpdate]);

    await useDrawingStore.getState().undoScope(scope);
    await useDrawingStore.getState().redoScope(scope);
    await useDrawingStore.getState().clearScopeDrawings(scope);

    const createReq = recordedRequests[1]!;
    expect(createReq.headers["X-CSRF-Token"]).toBe("csrf-drawing-secret");
    expect((createReq.body as Record<string, unknown>).expected_revision).toBe(0);
    expect("drawing_id" in (createReq.body as Record<string, unknown>)).toBe(false);
    expect("operations" in (createReq.body as Record<string, unknown>)).toBe(false);

    const updateReq = recordedRequests[2]!;
    expect((updateReq.body as Record<string, unknown>).expected_revision).toBe(1);
    expect("operations" in (updateReq.body as Record<string, unknown>)).toBe(false);

    const undoReq = recordedRequests[3]!;
    expect((undoReq.body as Record<string, unknown>).expected_revision).toBe(2);
    expect((undoReq.body as Record<string, unknown>).actor).toBe("user");
    expect("created_by" in (undoReq.body as Record<string, unknown>)).toBe(false);

    const redoReq = recordedRequests[4]!;
    expect((redoReq.body as Record<string, unknown>).expected_revision).toBe(3);
    expect((redoReq.body as Record<string, unknown>).actor).toBe("user");

    const clearReq = recordedRequests[5]!;
    expect(clearReq.method).toBe("DELETE");
    expect(clearReq.url).toContain("expected_revision=4");
    expect(useDrawingStore.getState().scopes[scopeKey]?.scopeRevision).toBe(5);
  });

  it("auto-resyncs authoritative scope state on 409 revision_conflict and preserves newer revisions on WS/loadScope", async () => {
    /**
     * Contract: On HTTP 409 { code: "revision_conflict" }, drawingStore parses ApiError.code,
     * automatically re-fetches GET /api/drawings/{symbol}, syncs scopeRevision & drawings, and
     * sets a non-fatal error; loadScope and applyWsDrawingsUpdate ignore stale lower revisions.
     * Defect caught: 409 conflict leaving client permanently stuck on stale expected_revision.
     */
    const serverDrawing = makeDrawing("draw-server", 5025);
    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      const method = init?.method ?? "GET";
      if (url === "/api/drawings/MES" && method === "POST") {
        return jsonResponse(409, {
          detail: {
            code: "revision_conflict",
            message: "Drawing scope revision conflict: expected 0, current is 4",
            current_revision: 4,
            expected_revision: 0,
          },
        });
      }
      if (url.startsWith("/api/drawings/MES") && method === "GET") {
        return jsonResponse(200, {
          symbol: "MES",
          contract_id: "CON.F.US.MES.H26",
          pane_id: "pane-1",
          instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
          scope_revision: 4,
          can_undo: true,
          can_redo: false,
          drawings: [serverDrawing],
        });
      }
      return jsonResponse(500, { detail: "unexpected" });
    });
    vi.stubGlobal("fetch", fetchMock);

    const res = await useDrawingStore.getState().createDrawing(scope, {
      type: "hline",
      coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5000 }] },
    });

    expect(res).toBeNull();
    const stateAfter409 = useDrawingStore.getState().scopes[scopeKey]!;
    expect(stateAfter409.scopeRevision).toBe(4);
    expect(stateAfter409.drawings).toEqual([serverDrawing]);
    expect(stateAfter409.error).toContain("Revision conflict");
    expect(stateAfter409.mutating).toBe(false);

    // Stale WS update (rev 3 <= 4) must be ignored
    const staleWs: WsDrawingsUpdateMessage = {
      type: "drawings_update",
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      scope_revision: 3,
      command_type: "create",
      can_undo: false,
      can_redo: false,
      drawings: [],
    };
    useDrawingStore.getState().applyWsDrawingsUpdate(staleWs);
    expect(useDrawingStore.getState().scopes[scopeKey]?.scopeRevision).toBe(4);

    // Newer WS update (rev 5 > 4) must apply
    useDrawingStore.getState().applyWsDrawingsUpdate({
      ...staleWs,
      scope_revision: 5,
      drawings: [],
    });
    expect(useDrawingStore.getState().scopes[scopeKey]?.scopeRevision).toBe(5);
    expect(useDrawingStore.getState().scopes[scopeKey]?.drawings).toEqual([]);

    // Stale loadScope (rev 4 < 5) must preserve newer local rev 5
    await useDrawingStore.getState().loadScope(scope);
    expect(useDrawingStore.getState().scopes[scopeKey]?.scopeRevision).toBe(5);
    expect(useDrawingStore.getState().scopes[scopeKey]?.drawings).toEqual([]);
  });

  it("triggers authErrorHandler on 401/403 and aborts/epoch-guards in-flight requests on reset()", async () => {
    /**
     * Contract: 401/403 errors invoke authErrorHandler when sessionEpoch matches; calling reset()
     * aborts in-flight fetch signals, bumps sessionEpoch, and discards late 401/200 settlements.
     * Defect caught: Stale 401 after Logout/Login invalidating the new authenticated session.
     */
    const authErrors: Array<{ status: number; detail: string }> = [];
    useDrawingStore.getState().setAuthErrorHandler((status, detail) => {
      authErrors.push({ status, detail });
    });

    let rejectPending!: (err: unknown) => void;
    let capturedSignal: AbortSignal | undefined;
    const fetchMock = vi
      .fn()
      .mockImplementationOnce((_url: RequestInfo | URL, init?: RequestInit) => {
        capturedSignal = init?.signal ?? undefined;
        return new Promise<Response>((_resolve, reject) => {
          rejectPending = reject;
        });
      })
      .mockResolvedValueOnce(jsonResponse(401, { detail: "Session expired" }));
    vi.stubGlobal("fetch", fetchMock);

    const staleLoad = useDrawingStore.getState().loadScope(scope);
    expect(capturedSignal?.aborted).toBe(false);

    useDrawingStore.getState().reset();
    expect(capturedSignal?.aborted).toBe(true);

    // Late rejection from previous epoch must NOT fire authErrorHandler
    rejectPending(new DOMException("Aborted", "AbortError"));
    await staleLoad;
    expect(authErrors).toEqual([]);

    // Active-epoch 401 MUST fire authErrorHandler
    await useDrawingStore.getState().loadScope(scope);
    expect(authErrors).toEqual([{ status: 401, detail: "Session expired" }]);
  });

  it("ignores stale overlapping loadScope 200/401/403, fires authErrorHandler on active 403/mutation/409-resync auth errors, and skips stale queued expectedDrawingRevision", async () => {
    /**
     * Contract:
     * (a) Overlapping loadScope calls ignore late 200/401/403 settlements from superseded requests.
     * (b) Active 403 in loadScope, 401/403 in postDrawingCommand, and 401/403 in 409 conflict-resync invoke authErrorHandler.
     * (c) updateDrawing with expectedDrawingRevision aborts cleanly without calling postDrawingCommand when a concurrent WS update bumps drawing.revision.
     * Defect caught: Out-of-order loadScope overwriting newer drawings, swallowed 403s, or stale drag commit overwriting newer drawing revision.
     */
    const authErrors: Array<{ status: number; detail: string }> = [];
    useDrawingStore.getState().setAuthErrorHandler((status, detail) => {
      authErrors.push({ status, detail });
    });

    const rev1Drawing = makeDrawing("d-overlap", 5000);
    const rev2Drawing: DrawingRecord = { ...rev1Drawing, revision: 2, coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5020 }] } };

    let resolveSlow401!: (res: Response) => void;
    let resolveSlow200!: (res: Response) => void;
    let resolveSlow403!: (res: Response) => void;
    let resolveFastLoad!: (res: Response) => void;
    let resolveQueuedCreate!: (res: Response) => void;

    const fetchMock = vi
      .fn()
      // 1. Slow loadScope #1 (will resolve with 401 after #4 finishes)
      .mockImplementationOnce(
        () =>
          new Promise<Response>((resolve) => {
            resolveSlow401 = resolve;
          }),
      )
      // 2. Slow loadScope #2 (will resolve with 200 after #4 finishes)
      .mockImplementationOnce(
        () =>
          new Promise<Response>((resolve) => {
            resolveSlow200 = resolve;
          }),
      )
      // 3. Slow loadScope #3 (will resolve with 403 after #4 finishes)
      .mockImplementationOnce(
        () =>
          new Promise<Response>((resolve) => {
            resolveSlow403 = resolve;
          }),
      )
      // 4. Newer loadScope #4
      .mockImplementationOnce(
        () =>
          new Promise<Response>((resolve) => {
            resolveFastLoad = resolve;
          }),
      )
      // 5. Active 403 in loadScope
      .mockResolvedValueOnce(jsonResponse(403, { detail: "Forbidden scope" }))
      // 6. Active 401 in mutation POST
      .mockResolvedValueOnce(jsonResponse(401, { detail: "Mutation unauthorized" }))
      // 7. Mutation 409 revision_conflict -> conflict resync GET returns 403
      .mockResolvedValueOnce(
        jsonResponse(409, {
          detail: { code: "revision_conflict", message: "conflict", current_revision: 5, expected_revision: 1 },
        }),
      )
      .mockResolvedValueOnce(jsonResponse(403, { detail: "Resync forbidden" }))
      // 8. Deferred first mutation (createDrawing) while queued updateDrawing waits behind it
      .mockImplementationOnce(
        () =>
          new Promise<Response>((resolve) => {
            resolveQueuedCreate = resolve;
          }),
      );
    vi.stubGlobal("fetch", fetchMock);

    // (a) Overlapping loadScope: #4 finishes with rev2Drawing, then superseded #1(401), #2(200), #3(403) settle -> all ignored
    const slow401Promise = useDrawingStore.getState().loadScope(scope);
    const slow200Promise = useDrawingStore.getState().loadScope(scope);
    const slow403Promise = useDrawingStore.getState().loadScope(scope);
    const fastPromise = useDrawingStore.getState().loadScope(scope);
    resolveFastLoad(
      jsonResponse(200, {
        symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        pane_id: "pane-1",
        instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
        scope_revision: 2,
        can_undo: false,
        can_redo: false,
        drawings: [rev2Drawing],
      }),
    );
    await fastPromise;

    resolveSlow401(jsonResponse(401, { detail: "Old 401" }));
    resolveSlow200(
      jsonResponse(200, {
        symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        pane_id: "pane-1",
        instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
        scope_revision: 99,
        can_undo: false,
        can_redo: false,
        drawings: [rev1Drawing],
      }),
    );
    resolveSlow403(jsonResponse(403, { detail: "Old 403" }));
    await Promise.all([slow401Promise, slow200Promise, slow403Promise]);

    expect(useDrawingStore.getState().scopes[scopeKey]?.drawings).toEqual([rev2Drawing]);
    expect(useDrawingStore.getState().scopes[scopeKey]?.scopeRevision).toBe(2);
    expect(authErrors).toEqual([]);

    // (b) Active 403 loadScope, active 401 mutation, and active 403 during 409 conflict-resync
    await useDrawingStore.getState().loadScope(scope);
    await useDrawingStore.getState().createDrawing(scope, {
      type: "hline",
      coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5000 }] },
    });
    await useDrawingStore.getState().createDrawing(scope, {
      type: "hline",
      coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5000 }] },
    });
    expect(authErrors).toEqual([
      { status: 403, detail: "Forbidden scope" },
      { status: 401, detail: "Mutation unauthorized" },
      { status: 403, detail: "Resync forbidden" },
    ]);

    // (c) Queued updateDrawing(..., { expectedDrawingRevision: 1 }) aborts when a concurrent WS update bumps revision to 2 while waiting in queue
    useDrawingStore.getState().applyWsDrawingsUpdate({
      type: "drawings_update",
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      scope_revision: 6,
      command_type: "create",
      can_undo: true,
      can_redo: false,
      drawings: [rev1Drawing],
    });

    const firstCreatePromise = useDrawingStore.getState().createDrawing(scope, {
      type: "hline",
      coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5015 }] },
    });
    const queuedUpdatePromise = useDrawingStore.getState().updateDrawing(
      scope,
      "d-overlap",
      { coordinates: { anchors: [{ role: "level", time: 1700000000, price: 5010 }] } },
      { expectedDrawingRevision: 1 },
    );

    await Promise.resolve();
    await Promise.resolve();

    // While createDrawing is still pending and queuedUpdate is waiting in queue, WS updates d-overlap to revision 2
    useDrawingStore.getState().applyWsDrawingsUpdate({
      type: "drawings_update",
      symbol: "MES",
      contract_id: "CON.F.US.MES.H26",
      pane_id: "pane-1",
      scope_revision: 7,
      command_type: "update",
      can_undo: true,
      can_redo: false,
      drawings: [rev2Drawing],
    });

    const callsAfterCreateStarted = fetchMock.mock.calls.length;
    const otherDrawing = makeDrawing("d-other", 5015);
    resolveQueuedCreate(
      jsonResponse(200, {
        symbol: "MES",
        contract_id: "CON.F.US.MES.H26",
        pane_id: "pane-1",
        instrument: { root_symbol: "MES", name: "MES", exchange: "CME", tick_size: 0.25, tick_value: 1.25, currency: "USD" },
        scope_revision: 8,
        can_undo: true,
        can_redo: false,
        deduplicated: false,
        affected_ids: ["d-other"],
        drawings: [rev2Drawing, otherDrawing],
      }),
    );

    const [, queuedResult] = await Promise.all([firstCreatePromise, queuedUpdatePromise]);
    expect(queuedResult).toBeNull();
    expect(fetchMock.mock.calls.length).toBe(callsAfterCreateStarted);
    expect(useDrawingStore.getState().scopes[scopeKey]?.drawings.find((d) => d.id === "d-overlap")).toEqual(
      rev2Drawing,
    );
  });

  it("sets and unsets default drawing template per drawing_type and enforces sessionEpoch + authErrorHandler guards", async () => {
    /**
     * Contract: setDefaultTemplate sends POST /api/drawings/templates/{id}/default with
     * { is_default } + CSRF token, atomically clears is_default on sibling templates of the same
     * drawing_type without affecting other types, ignores stale settlements across reset(), and
     * invokes authErrorHandler on active-epoch 401/403.
     * Defect caught: Multiple defaults per type in store state, cross-type clobbering, or
     * stale response overwriting post-reset session state.
     */
    const authErrors: Array<{ status: number; detail: string }> = [];
    useDrawingStore.getState().setAuthErrorHandler((status, detail) => {
      authErrors.push({ status, detail });
    });

    const vlineA = {
      id: "tpl-vl-a",
      name: "VLine_A",
      drawing_type: "vline" as const,
      style: { color: "#38bdf8" },
      metadata: { label: "A" },
      is_default: true,
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };
    const vlineB = {
      id: "tpl-vl-b",
      name: "VLine_B",
      drawing_type: "vline" as const,
      style: { color: "#f59e0b" },
      metadata: { label: "B" },
      is_default: false,
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };
    const trendC = {
      id: "tpl-tl-c",
      name: "TL_C",
      drawing_type: "trendline" as const,
      style: { color: "#22c55e" },
      metadata: { label: "C" },
      is_default: true,
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };

    useDrawingStore.setState({
      templates: [vlineA, vlineB, trendC],
      templatesLoaded: true,
    });

    const recordedRequests: Array<{ url: string; headers: Record<string, string>; body: unknown }> = [];
    let resolveStale!: (res: Response) => void;

    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      const headers = (init?.headers ?? {}) as Record<string, string>;
      const body = typeof init?.body === "string" ? JSON.parse(init.body) : null;
      recordedRequests.push({ url, headers, body });

      if (url === "/api/auth/login") {
        return jsonResponse(200, { authenticated: true, csrf_token: "csrf-tpl-secret" });
      }
      if (url === "/api/drawings/templates/tpl-vl-b/default") {
        const wantDefault = (body as { is_default: boolean }).is_default;
        return jsonResponse(200, {
          template: { ...vlineB, is_default: wantDefault, updated_at_utc: 1700000100 },
        });
      }
      if (url === "/api/drawings/templates/tpl-vl-a/default") {
        return new Promise<Response>((resolve) => {
          resolveStale = resolve;
        });
      }
      if (url === "/api/drawings/templates/tpl-tl-c/default") {
        return jsonResponse(401, { detail: "Template auth expired" });
      }
      return jsonResponse(500, { detail: `Unexpected ${url}` });
    });
    vi.stubGlobal("fetch", fetchMock);

    await login("pw");

    // 1. Replace default vlineA -> vlineB; trendC remains default
    const setRes = await useDrawingStore.getState().setDefaultTemplate("tpl-vl-b", true);
    expect(setRes?.is_default).toBe(true);
    expect(recordedRequests[1]!.headers["X-CSRF-Token"]).toBe("csrf-tpl-secret");
    expect(recordedRequests[1]!.body).toEqual({ is_default: true });

    const afterSet = useDrawingStore.getState().templates;
    expect(afterSet.find((t) => t.id === "tpl-vl-a")?.is_default).toBe(false);
    expect(afterSet.find((t) => t.id === "tpl-vl-b")?.is_default).toBe(true);
    expect(afterSet.find((t) => t.id === "tpl-tl-c")?.is_default).toBe(true);

    // 2. Unset default vlineB -> false; trendC remains default
    const unsetRes = await useDrawingStore.getState().setDefaultTemplate("tpl-vl-b", false);
    expect(unsetRes?.is_default).toBe(false);
    const afterUnset = useDrawingStore.getState().templates;
    expect(afterUnset.find((t) => t.id === "tpl-vl-b")?.is_default).toBe(false);
    expect(afterUnset.find((t) => t.id === "tpl-tl-c")?.is_default).toBe(true);

    // 3. Stale settlement across reset() must be discarded
    const stalePromise = useDrawingStore.getState().setDefaultTemplate("tpl-vl-a", true);
    await Promise.resolve();
    await Promise.resolve();
    useDrawingStore.getState().reset();
    resolveStale(jsonResponse(200, { template: { ...vlineA, is_default: true } }));
    expect(await stalePromise).toBeNull();
    expect(useDrawingStore.getState().templates).toEqual([]);

    // 4. Active-epoch 401 triggers authErrorHandler
    expect(await useDrawingStore.getState().setDefaultTemplate("tpl-tl-c", true)).toBeNull();
    expect(authErrors).toEqual([{ status: 401, detail: "Template auth expired" }]);
  });

  it("serializes loadTemplates/saveTemplate/setDefaultTemplate in FIFO order, preserves pre-existing defaults on initial load, and detaches hanging queue on reset()", async () => {
    /**
     * Contract:
     * 1. loadTemplates, saveTemplate, removeTemplate, and setDefaultTemplate serialize behind
     *    a per-session FIFO queue; saveTemplate/setDefaultTemplate never prematurely mark
     *    templatesLoaded=true before loadTemplates populates existing server templates.
     * 2. Overlapping loadTemplates() + saveTemplate() preserves both pre-existing defaults and
     *    the newly saved template whether load or save is queued first.
     * 3. Concurrent setDefaultTemplate A -> B executes strictly in FIFO order.
     * 4. reset() detaches any hanging previous-session promise so session-2 template operations
     *    run immediately without blocking.
     * Defect caught: saveTemplate wiping pre-existing templates on initial load, out-of-order
     * template mutations, or hanging session-1 fetch deadlocking session-2 template actions.
     */
    const tplA = {
      id: "tpl-fifo-a",
      name: "Alpha",
      drawing_type: "hline" as const,
      style: { color: "#38bdf8" },
      metadata: {},
      is_default: true,
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };
    const tplB = {
      id: "tpl-fifo-b",
      name: "Beta",
      drawing_type: "hline" as const,
      style: { color: "#22c55e" },
      metadata: {},
      is_default: false,
      created_at_utc: 1700000000,
      updated_at_utc: 1700000000,
    };
    const tplSaved = {
      id: "tpl-fifo-saved",
      name: "Gamma",
      drawing_type: "vline" as const,
      style: { color: "#f59e0b" },
      metadata: { label: "Open" },
      is_default: false,
      created_at_utc: 1700000050,
      updated_at_utc: 1700000050,
    };

    let resolveLoad1!: (res: Response) => void;
    let markLoadStarted!: () => void;
    const loadStarted = new Promise<void>((resolve) => {
      markLoadStarted = resolve;
    });
    let resolveSetA!: (res: Response) => void;
    let loadCount = 0;
    const callOrder: string[] = [];

    const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = String(input);
      const method = init?.method ?? "GET";
      callOrder.push(`${method} ${url}`);

      if (url === "/api/drawings/templates" && method === "GET") {
        loadCount += 1;
        if (loadCount === 1) {
          markLoadStarted();
          return new Promise<Response>((resolve) => {
            resolveLoad1 = resolve;
          });
        }
        return jsonResponse(200, { templates: [tplA, tplB, tplSaved] });
      }
      if (url === "/api/drawings/templates" && method === "POST") {
        const parsed = typeof init?.body === "string" ? (JSON.parse(init.body) as { name: string }) : null;
        if (parsed?.name === "Beta") {
          return jsonResponse(200, {
            template: { ...tplB, is_default: true, updated_at_utc: 1700000150 },
          });
        }
        return jsonResponse(200, { template: tplSaved });
      }
      if (url === "/api/drawings/templates/tpl-fifo-a/default") {
        return new Promise<Response>((resolve) => {
          resolveSetA = resolve;
        });
      }
      if (url === "/api/drawings/templates/tpl-fifo-b/default") {
        return jsonResponse(200, {
          template: { ...tplB, is_default: true, updated_at_utc: 1700000200 },
        });
      }
      if (url === "/api/drawings/templates/tpl-hanging/default") {
        // Intentionally never resolves (even ignoring AbortSignal) to verify reset() detachment
        return new Promise<Response>(() => {});
      }
      return jsonResponse(500, { detail: `Unexpected ${method} ${url}` });
    });
    vi.stubGlobal("fetch", fetchMock);

    // 1. Overlapping initial loadTemplates() (actually in-flight) + saveTemplate() preserves both
    const pLoad1 = useDrawingStore.getState().loadTemplates();
    await loadStarted;
    const pSave1 = useDrawingStore.getState().saveTemplate({
      name: "Gamma",
      drawing_type: "vline",
      style: { color: "#f59e0b" },
      metadata: { label: "Open" },
    });
    await Promise.resolve();
    await Promise.resolve();
    // saveTemplate waits behind the already in-flight loadTemplates in FIFO queue
    expect(callOrder).toEqual(["GET /api/drawings/templates"]);

    resolveLoad1(jsonResponse(200, { templates: [tplA, tplB] }));
    await Promise.all([pLoad1, pSave1]);
    expect(callOrder).toEqual([
      "GET /api/drawings/templates",
      "POST /api/drawings/templates",
    ]);
    expect(useDrawingStore.getState().templatesLoaded).toBe(true);
    expect(useDrawingStore.getState().templates.map((t) => t.id)).toEqual([
      "tpl-fifo-a",
      "tpl-fifo-b",
      "tpl-fifo-saved",
    ]);
    expect(useDrawingStore.getState().templates.find((t) => t.id === "tpl-fifo-a")?.is_default).toBe(
      true,
    );

    // 2. saveTemplate() overwriting Beta when server returns is_default=true clears sibling default Alpha
    const pSavePromoted = useDrawingStore.getState().saveTemplate({
      name: "Beta",
      drawing_type: "hline",
      style: { color: "#22c55e" },
      metadata: {},
    });
    await pSavePromoted;
    expect(useDrawingStore.getState().templates.find((t) => t.id === "tpl-fifo-a")?.is_default).toBe(
      false,
    );
    expect(useDrawingStore.getState().templates.find((t) => t.id === "tpl-fifo-b")?.is_default).toBe(
      true,
    );

    // 3. saveTemplate() queued before loadTemplates() does not set templatesLoaded=true prematurely
    useDrawingStore.getState().reset();
    callOrder.length = 0;
    const pSaveFirst = useDrawingStore.getState().saveTemplate({
      name: "Gamma",
      drawing_type: "vline",
      style: { color: "#f59e0b" },
      metadata: { label: "Open" },
    });
    const pLoadSecond = useDrawingStore.getState().loadTemplates();
    await pSaveFirst;
    expect(useDrawingStore.getState().templatesLoaded).toBe(false);
    await pLoadSecond;
    expect(useDrawingStore.getState().templatesLoaded).toBe(true);
    expect(useDrawingStore.getState().templates.map((t) => t.id)).toEqual([
      "tpl-fifo-a",
      "tpl-fifo-b",
      "tpl-fifo-saved",
    ]);

    // 4. Concurrent setDefaultTemplate(A) then setDefaultTemplate(B) execute in strict FIFO order
    callOrder.length = 0;
    const setAPromise = useDrawingStore.getState().setDefaultTemplate("tpl-fifo-a", true);
    const setBPromise = useDrawingStore.getState().setDefaultTemplate("tpl-fifo-b", true);
    await Promise.resolve();
    await Promise.resolve();
    expect(callOrder).toEqual(["POST /api/drawings/templates/tpl-fifo-a/default"]);

    resolveSetA(
      jsonResponse(200, {
        template: { ...tplA, is_default: true, updated_at_utc: 1700000100 },
      }),
    );
    await Promise.all([setAPromise, setBPromise]);
    expect(callOrder).toEqual([
      "POST /api/drawings/templates/tpl-fifo-a/default",
      "POST /api/drawings/templates/tpl-fifo-b/default",
    ]);
    const finalTemplates = useDrawingStore.getState().templates;
    expect(finalTemplates.find((t) => t.id === "tpl-fifo-a")?.is_default).toBe(false);
    expect(finalTemplates.find((t) => t.id === "tpl-fifo-b")?.is_default).toBe(true);

    // 5. Hanging session-1 request does NOT block session-2 after reset()
    void useDrawingStore.getState().setDefaultTemplate("tpl-hanging", true);
    await Promise.resolve();
    await Promise.resolve();
    useDrawingStore.getState().reset();
    useDrawingStore.setState({ templates: [tplA, tplB], templatesLoaded: true });

    const session2Res = await useDrawingStore.getState().setDefaultTemplate("tpl-fifo-b", true);
    expect(session2Res?.is_default).toBe(true);
    expect(useDrawingStore.getState().templates.find((t) => t.id === "tpl-fifo-b")?.is_default).toBe(
      true,
    );
  });
});
