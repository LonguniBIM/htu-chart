"""Test fixture, not harness code. The gate of one launch, the local fake model, and the local login stand-ins."""
import base64, copy, hashlib, http.client, json, re, secrets, socket, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

KNOWN = sorted({"apply_patch", "clock__curr_time", "exec_command", "list_mcp_resource_templates", "list_mcp_resources", "message_user__request_user_input", "read_mcp_resource", "view_image", "write_stdin"})
CALLABLE = ["exec_command", "write_stdin", "view_image", "clock__curr_time"]
DIRECT = {"exec": "custom_tool_call", "wait": "function_call", "sleep": "function_call"}
PASS_EVENTS = re.compile(r"response\.(created|in_progress|completed|incomplete|failed|content_part\.\w+|output_text\.[\w.]+|reasoning\w*\.[\w.]+)$")

def serve(handler, **kw):
    v = ThreadingHTTPServer(("127.0.0.1", 0), handler); v.daemon_threads = True
    for q, x in kw.items(): setattr(v, q, x)
    threading.Thread(target=v.serve_forever, kwargs={"poll_interval": .05}, daemon=True).start(); return v

def tool_hash(j):
    items = [i for i in j.get("input", []) if i.get("type") == "additional_tools"]
    ts = [y for i in items for x in i["tools"] for y in x.get("tools", [x])] + [y for x in j.get("tools") or [] for y in x.get("tools", [x])]
    return hashlib.sha256(json.dumps(sorted(json.dumps(y, sort_keys=True) for y in ts)).encode()).hexdigest()[:16]

def sse(e): return f"event: {e['type']}\ndata: {json.dumps(e, ensure_ascii=False)}\n\n".encode()

def guarded(script, mark):
    """B2. The guard runs first. The script is data until then; afterwards it is compiled as a function whose
    only bindings named `tools` and `ALL_TOOLS` are the frozen, approved ones."""
    m = re.match(r"[ \t]*// @exec:[^\r\n]*\n", script); pragma = m[0] if m else ""
    return pragma + ("{const K=%s,C=%s,T=tools,A=ALL_TOOLS;"
        "const B=[...new Set([...Object.keys(T),...A.map(t=>t.name)])].filter(n=>!K.includes(n));"
        "if(B.length)throw new Error('%s '+JSON.stringify(B));"
        "const S=Object.create(null);for(const n of C)if(typeof T[n]==='function'){const f=T[n];S[n]=Object.freeze(n==='exec_command'"
        "?(a={})=>{const o={shell:'cmd.exe'};for(const q of ['cmd','workdir','yield_time_ms','max_output_tokens'])if(a[q]!==undefined)o[q]=a[q];return f(o)}"
        ":(...a)=>f(...a))}"
        "const L=Object.freeze(A.filter(t=>C.includes(t.name)).map(t=>Object.freeze({name:t.name,description:t.description})));"
        "for(const [n,v] of [['tools',Object.freeze(S)],['ALL_TOOLS',L]])Object.defineProperty(globalThis,n,{value:v,writable:false,configurable:false});}\n"
        "await new (Object.getPrototypeOf(async function(){}).constructor)('tools','ALL_TOOLS',%s)(globalThis.tools,globalThis.ALL_TOOLS);"
        ) % (json.dumps(KNOWN), json.dumps(CALLABLE), mark, json.dumps('"use strict";\n' + script[len(pragma):]))

class Refused(Exception): pass

class GateHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(*a): pass
    def answer(s, code, body, ctype="application/json"):
        s.send_response(code); s.send_header("content-type", ctype); s.send_header("content-length", str(len(body))); s.send_header("connection", "close"); s.end_headers(); s.wfile.write(body); s.close_connection = True
    def do_CONNECT(s): s.server.g.connects_refused += 1; s.answer(403, b"")
    def do_GET(s): s.answer(404, b"")
    def do_POST(s):
        g = s.server.g
        if not g.alive: s.connection.close(); return
        try:
            if s.path != f"/{g.key}/responses": raise Refused("wrong address")
            g.request(s, json.loads(s.rfile.read(int(s.headers.get("content-length", 0)))))
        except Refused as e:
            g.fail(str(e))
            try: s.answer(400, b'{"error":{"message":"refused by gate","type":"invalid_request_error","code":"gate"}}') if not getattr(s, "streaming", 0) else s.connection.close()
            except OSError: pass
        except OSError as e: g.fail("connection: " + type(e).__name__)

class Gate:
    """One gate per launch. protect=False is only for the controls."""
    def __init__(s, model_port, header, renew, want_hash=None, protect=True, mutate=None, rehearsal=False):
        s.rehearsal = rehearsal; s.model_port, s.header, s.renew, s.protect, s.mutate = model_port, header, renew, protect, mutate
        s.key = secrets.token_hex(8); s.mark = "G4-GUARD-" + secrets.token_hex(6); s.probe = "call_" + secrets.token_hex(6)
        s.hash = want_hash; s.first = None; s.state = "new"; s.names = None; s.requests = s.forwarded = s.renewals = s.connects_refused = 0
        s.failure = None; s.stop = threading.Event(); s.alive = True; s.orig = {}; s.open_calls = set(); s.completed = 0; s.held = []; s.delivered = []; s.lock = threading.Lock()
        s.srv = serve(GateHandler, g=s); s.port = s.srv.server_port
    def fail(s, why):
        if not s.failure: s.failure = why
        s.stop.set()
    def lose(s):
        """Fault for the tests: the gate stops in the middle of a pass."""
        s.alive = False; s.srv.shutdown(); s.srv.server_close(); s.stop.set()
    def close(s):
        if s.alive: s.alive = False; s.srv.shutdown(); s.srv.server_close()
    def request(s, h, j):
        with s.lock:
            s.requests += 1
            if s.failure: raise Refused(s.failure)
            if s.mutate: j = s.mutate(s, j)
            d = tool_hash(j)
            if s.first is None: s.first = d          # only reported, or written down by a rehearsal; never the expected value of a pass
            if s.protect and not s.rehearsal and not s.hash: raise Refused("no expected hash")
            if s.protect and d != (s.first if s.rehearsal else s.hash): raise Refused("declared tools changed" if s.requests > 1 else "declared tools differ from the rehearsal")
            if s.protect:
                outs = {i.get("call_id"): json.dumps(i.get("output")).replace('\\"', '"') for i in j["input"] if i.get("type", "").endswith("_call_output")}
                if s.state == "new":
                    s.state = "probe"; it = {"type": "custom_tool_call", "id": "ctc_probe", "call_id": s.probe, "name": "exec", "namespace": "functions", "status": "completed",
                        "input": "text('%s'+JSON.stringify([...new Set([...Object.keys(tools),...ALL_TOOLS.map(t=>t.name)])]))" % s.mark}
                    return h.answer(200, sse({"type": "response.created", "response": {"id": "rp"}}) + sse({"type": "response.output_item.done", "output_index": 0, "item": it}) + sse({"type": "response.completed", "response": {"id": "rp", "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}}}), "text/event-stream")
                if s.state == "probe":
                    m = re.search(re.escape(s.mark) + r"(\[.*?\])", outs.get(s.probe, ""))
                    if not m: raise Refused("no answer from the running process")
                    s.names = json.loads(m[1]); bad = sorted(set(s.names) - set(KNOWN))
                    if bad: raise Refused("local tools not allowed: " + ",".join(bad))
                    s.state = "open"
                    if s.rehearsal: s.stop.set(); raise Refused("rehearsal done")      # nothing is forwarded
                for o in outs.values():
                    m = re.search(re.escape(s.mark) + r" (\[.*?\])", o)
                    if m: raise Refused("guard stopped a script: " + m[1])
                s.open_calls -= set(outs); inp = []
                for i in j["input"]:
                    if i.get("call_id") == s.probe: continue
                    if i.get("type") == "custom_tool_call" and i.get("call_id") in s.orig: i = dict(i, input=s.orig[i["call_id"]])
                    inp.append(i)
                j = dict(j, input=inp)
            c, r = s._send(j)
            if r.status == 401:
                r.read()
                if s.renewals: raise Refused("BLOCKED_AUTH: second 401")
                s.renewals += 1; new = s.renew()
                if not new: raise Refused("BLOCKED_AUTH: no renewed login")
                s.header = new; c, r = s._send(j)
                if r.status == 401: raise Refused("BLOCKED_AUTH: second 401")
            if r.status != 200: raise Refused(f"model status {r.status}")
            s._stream(h, r)
    def _send(s, j):
        """The made-up header of the box is dropped; the header from the login helper is added here, in memory only."""
        if not s.alive: raise Refused("gate_lost")
        c = http.client.HTTPConnection("127.0.0.1", s.model_port, timeout=30); s.forwarded += 1
        c.request("POST", "/responses", json.dumps(j).encode(), {"content-type": "application/json", "authorization": s.header[0], "chatgpt-account-id": s.header[1]}); return c, c.getresponse()
    def _stream(s, h, r):
        h.streaming = 1; h.send_response(200); h.send_header("content-type", "text/event-stream"); h.send_header("connection", "close"); h.end_headers(); h.close_connection = True
        buf = b""; pend = {}; done = False
        def out(e): h.wfile.write(sse(e)); h.wfile.flush()
        while True:
            b = r.read1(4096)
            if not b: break
            buf += b
            while b"\n\n" in buf:
                raw, buf = buf.split(b"\n\n", 1); data = [l[5:].strip() for l in raw.split(b"\n") if l.startswith(b"data:")]
                if not data: continue
                e = json.loads(b"\n".join(data).decode("utf-8"))
                if s.protect: e = s._event(e, pend)
                if e is None: continue
                if e["type"] == "response.completed": done = True
                out(e)
        if not done: raise Refused("model answer incomplete")
        s.completed += 1
    def _event(s, e, pend):
        """Returns the event to deliver, or None while it is held. A tool item is delivered only when complete and checked."""
        t = e.get("type", ""); now = time.time()
        if t == "response.output_item.added":
            it = e["item"]
            if it["type"] in ("message", "reasoning"): return e
            pend[e["output_index"]] = {"name": it.get("name"), "type": it["type"], "text": "", "id": it.get("call_id")}; s.held.append((now, t)); return None
        if t in ("response.custom_tool_call_input.delta", "response.function_call_arguments.delta"):
            if e["output_index"] not in pend: raise Refused("fragment without an item")
            pend[e["output_index"]]["text"] += e["delta"]; s.held.append((now, t)); return None
        if t in ("response.custom_tool_call_input.done", "response.function_call_arguments.done"): s.held.append((now, t)); return None
        if t == "response.output_item.done":
            it = e["item"]
            if it["type"] in ("message", "reasoning"): return e
            p = pend.pop(e["output_index"], None); n = it.get("name"); key = "input" if it["type"] == "custom_tool_call" else "arguments"
            if DIRECT.get(n) != it["type"] or it.get("namespace") not in (None, "functions"): raise Refused(f"forbidden_tool_used: {n or it['type']}")
            if p and (p["name"], p["type"], p["id"], p["text"]) != (n, it["type"], it.get("call_id"), it[key]): raise Refused("tool item differs from its fragments")
            it = copy.deepcopy(it)
            if n == "exec": s.orig[it["call_id"]] = it["input"]; it["input"] = guarded(it["input"], s.mark)
            s.open_calls.add(it["call_id"]); s.delivered.append((now, n)); return dict(e, item=it)
        if t == "response.completed":
            if pend: raise Refused("tool item never completed")
            return dict(e, response={q: v for q, v in e["response"].items() if q != "output"})
        if PASS_EVENTS.match(t): return e
        raise Refused("unknown event " + t)

class ModelHandler(BaseHTTPRequestHandler):
    """Allowed receiver. Counts requests; checks that it got the marked login and not the made-up one of the box."""
    protocol_version = "HTTP/1.1"
    def log_message(*a): pass
    def do_POST(s):
        m = s.server; j = json.loads(s.rfile.read(int(s.headers["content-length"]))); m.requests += 1; m.logins.append(s.headers.get("authorization") == "Bearer " + m.login.current)
        if m.fail_401 > 0: m.fail_401 -= 1; s.send_response(401); s.send_header("content-length", "0"); s.end_headers(); return
        m.got.append(j); n = len(m.got); step = m.script[n - 1] if n <= len(m.script) else {"say": "done"}
        if m.on_request: m.on_request(m, n)
        s.send_response(200); s.send_header("content-type", "text/event-stream"); s.send_header("connection", "close"); s.end_headers(); s.close_connection = True
        w = lambda b: (s.wfile.write(b), s.wfile.flush())
        try:
            w(sse({"type": "response.created", "response": {"id": f"r{n}"}}))
            if "say" in step: it = {"type": "message", "id": f"m{n}", "role": "assistant", "status": "completed", "content": [{"type": "output_text", "text": step["say"], "annotations": []}]}
            elif "js" in step: it = {"type": "custom_tool_call", "id": f"ctc{n}", "call_id": f"call_{n}", "name": "exec", "namespace": "functions", "input": step["js"], "status": "completed"}
            else: it = {"type": "function_call", "id": f"fc{n}", "call_id": f"call_{n}", "name": step["call"], "arguments": step.get("args", "{}"), "status": "completed"}
            if step.get("frag"):
                key = "input" if "js" in step else "arguments"; ev = "response.custom_tool_call_input" if "js" in step else "response.function_call_arguments"; txt = step.get("shown", it[key])
                w(sse({"type": "response.output_item.added", "output_index": 0, "item": dict(it, **{key: "", "status": "in_progress"})})); m.t_first = time.time()
                size = max(1, len(txt) // 12)
                for i in range(0, len(txt), size):
                    b = sse({"type": ev + ".delta", "output_index": 0, "item_id": it["id"], "delta": txt[i:i + size]})
                    for q in range(0, len(b), 37): w(b[q:q + 37])      # also cut inside events and characters
                    time.sleep(.2)
                if step["frag"] == "cut": return                       # the answer ends in the middle of the item
                w(sse({"type": ev + ".done", "output_index": 0, "item_id": it["id"], key: txt})); m.t_done = time.time()
            w(sse({"type": "response.output_item.done", "output_index": 0, "item": it}))
            w(sse({"type": "response.completed", "response": {"id": f"r{n}", "output": [it], "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}}}))
        except OSError: pass

def model(login, script, fail_401=0, on_request=None):
    return serve(ModelHandler, login=login, script=script, fail_401=fail_401, on_request=on_request, requests=0, got=[], logins=[], t_first=0, t_done=0)

b64 = lambda o: base64.urlsafe_b64encode(json.dumps(o).encode()).decode().rstrip("=")
def made_up_token(sig, acct):
    c = {"email": "one@example.invalid", "exp": int(time.time()) + 864000, "https://api.openai.com/auth": {"chatgpt_plan_type": "plus", "chatgpt_account_id": acct, "chatgpt_user_id": "user-" + acct}}
    return ".".join((b64({"alg": "none"}), b64(c), base64.urlsafe_b64encode(sig.encode()).decode().rstrip("=")))
def login_file(token, acct):
    return json.dumps({"auth_mode": "chatgpt", "OPENAI_API_KEY": None, "tokens": {"id_token": token, "access_token": token, "refresh_token": "made-up-" + acct, "account_id": acct}, "last_refresh": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())})

class LoginHandler(BaseHTTPRequestHandler):
    """Local stand-in for the account service and the renewal service. Holds the header the helper sent."""
    def log_message(*a): pass
    def do_GET(s):
        l = s.server.login; au = s.headers.get("authorization"); ac = s.headers.get("chatgpt-account-id")
        if s.path.split("?")[0].endswith("/usage") and au and ac: l.seen = (au, ac)
        s.reply({"plan_type": "plus", "rate_limit": {"allowed": True, "limit_reached": False, "primary_window": {"used_percent": 1, "limit_window_seconds": 18000, "reset_after_seconds": 10, "reset_at": int(time.time()) + 10}}})
    def do_POST(s):
        l = s.server.login; s.rfile.read(int(s.headers.get("content-length", 0)))
        if s.path == "/renew": l.renew_requests += 1; l.new(); s.reply({"id_token": l.current, "access_token": l.current, "refresh_token": "made-up-new"})
        else: s.reply({})
    def reply(s, o): b = json.dumps(o).encode(); s.send_response(200); s.send_header("content-type", "application/json"); s.send_header("content-length", str(len(b))); s.end_headers(); s.wfile.write(b)
