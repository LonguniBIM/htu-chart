from pathlib import Path
P0=Path(__file__).parent;s=(P0/"r4.py").read_text(encoding="utf-8");exec(s[:s.index("def route(")]+s[s.index("class A:"):s.index("def real(")],globals())
class R(BaseHTTPRequestHandler):
    def log_message(*a):pass
    def do_GET(s):
        a=s.headers.get("authorization","");s.server.got.append((s.path.split("?")[0],a[7:] in s.server.tok,s.headers.get("chatgpt-account-id"),a[:7]))
        b=json.dumps({"plan_type":"plus","rate_limit":{"allowed":True,"limit_reached":False,"primary_window":{"used_percent":1,"limit_window_seconds":18000,"reset_after_seconds":10,"reset_at":int(time.time())+10}}}).encode();s.send_response(200);s.send_header("content-type","application/json");s.send_header("content-length",str(len(b)));s.end_headers();s.wfile.write(b)
    do_POST=do_GET
def one(n,exe,kind):
    v=ThreadingHTTPServer(("127.0.0.1",0),R);v.got=[];v.tok=[];threading.Thread(target=v.serve_forever,daemon=True).start()
    d=chat("t"+re_(n+kind))
    if kind=="chatgpt":v.tok=[json.loads((d/"auth.json").read_text())["tokens"]["access_token"]]
    else:(d/"auth.json").write_text(json.dumps({"OPENAI_API_KEY":FAKE}));v.tok=[FAKE]
    m=(d/"auth.json").read_bytes();a=A(exe,d,DEAD,args=["-c",f'chatgpt_base_url="http://127.0.0.1:{v.server_port}/backend-api"',*FILE]);r=a.ask("account/rateLimits/read")or{};a.end()
    print(f"[{n} {kind}] answer ok={'rateLimits' in r} {str(r)[:110] if 'rateLimits' not in r else ''} received (path, login header is the made-up one, account header)={sorted(set(v.got),key=str)[:4]} login file unchanged={m==(d/'auth.json').read_bytes()}",flush=True)
import re;re_=lambda x:re.sub(r"\W","",x)
T=[threading.Thread(target=one,args=(n,EXE[e],k)) for n,e in(("0.179","0.179"),("0.170","0.170npm")) for k in("chatgpt","apikey")];[t.start() for t in T];[t.join() for t in T]
