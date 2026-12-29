"""Round 1: does `codex exec` itself show its tools and locks to a local fake server? Is an API key stopped at exec without side effects?"""
import json,os,subprocess,sys,threading,time,tempfile,hashlib,shutil,zlib,gzip
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from pathlib import Path
H=Path(tempfile.mkdtemp(dir=Path(__file__).parent,prefix="tmpr1")); L=Path(os.environ["LOCALAPPDATA"])
EXE={"0.179":str(L/"Programs/OpenAI/Codex/bin/codex.exe"),"0.170npm":str(Path(os.environ["APPDATA"])/"npm/codex.cmd"),"shim":str(L/"AI-Quota/bin/codex.exe")}
FAKE="sk-fake-not-a-key-0000"
base={k:v for k,v in os.environ.items() if k.upper() not in("CODEX_HOME","AQ_BYPASS","CODEX_API_KEY","CODEX_ACCESS_TOKEN","OPENAI_API_KEY")}
base["PATH"]=os.pathsep.join(p for p in base.get("PATH",base.get("Path","")).split(os.pathsep) if "windowsapps" not in p.lower())
F=("multi_agent","multi_agent_v2","agent_message_board","apps","plugins","image_generation")
OLD=[x for f in F[:3] for x in("--disable",f)]
LOCK=["-c","agents.enabled=false",*[x for f in F for x in("--disable",f)],"-c",'web_search="disabled"',"-c",'windows.sandbox="unelevated"']
CAP={}
class S(BaseHTTPRequestHandler):
    def log_message(s,*a):pass
    def do_GET(s): s.send_response(404);s.send_header("content-length","0");s.end_headers()
    def do_POST(s):
        b=s.rfile.read(int(s.headers.get("content-length",0))); enc=s.headers.get("content-encoding","")
        try: b=gzip.decompress(b) if enc=="gzip" else b; j=json.loads(b)
        except Exception as e: j={"_raw":enc,"n":len(b)}
        k=s.path.split("/")[1]; CAP.setdefault(k,[]).append((s.path,s.headers.get("user-agent"),(s.headers.get("authorization")or"")[:14],j))
        m=b'{"error":{"message":"rehearsal","type":"invalid_request_error","code":"rehearsal"}}'
        s.send_response(400);s.send_header("content-type","application/json");s.send_header("content-length",str(len(m)));s.end_headers();s.wfile.write(m)
srv=ThreadingHTTPServer(("127.0.0.1",0),S);threading.Thread(target=srv.serve_forever,daemon=True).start();PORT=srv.server_port
def home(n):
    d=H/n;d.mkdir();(d/"auth.json").write_text(json.dumps({"OPENAI_API_KEY":FAKE}));return d
def ex(exe,h,extra,to=45,prompt="hi",js=True):
    c=H/("cwd"+h.name if isinstance(h,Path) else "cwd");c.mkdir(exist_ok=True)
    cmd=[exe,"exec","--ignore-user-config","--ephemeral","--skip-git-repo-check","-s","read-only","-m","gpt-6.2-sol","-c",'model_reasoning_effort="low"',"-c",'approval_policy="never"',*extra,"-C",str(c),"--json","-"]
    t=time.time()
    try:p=subprocess.run(cmd,env=dict(base,CODEX_HOME=str(h)),input=prompt,capture_output=True,text=True,encoding="utf-8",errors="replace",timeout=to);return p.returncode,p.stdout,p.stderr,time.time()-t
    except subprocess.TimeoutExpired as e:
        return "timeout",(e.stdout or b"").decode("utf-8","replace") if isinstance(e.stdout,bytes) else e.stdout or "","",time.time()-t
def names(ts):
    o=[]
    for t in ts or[]:
        o.append(t.get("name") or t.get("type")); 
        if t.get("type")=="namespace": o+=["."+x.get("name","?") for x in t.get("tools",[])]
    return o
def reh(n,exe,locks):
    k=n.replace(".","_").replace(" ","-"); rc,o,e,s=ex(exe,home(k),[*locks,"-c",f'openai_base_url="http://127.0.0.1:{PORT}/{k}"'])
    c=CAP.get(k,[])
    if not c: print(f"[{n}] rc={rc} {s:.1f}s NO REQUEST",(o+e)[-300:],flush=True);return
    path,ua,au,j=c[-1]; body=json.dumps(j); (H.parent/f"req_{k}.json").write_text(body)
    print(f"[{n}] rc={rc} {s:.1f}s posts={len(c)} ua={ua} auth={au} keys={list(j)[:14]}\n    tools={names(j.get('tools'))}\n    model={j.get('model')} effort={(j.get('reasoning')or{}).get('effort')} readonly_text={'read-only' in body} spawn={'spawn_agent' in body}",flush=True)
def forced(n,exe):
    h=home("forced"+n.replace(".","")); k="forced"+n.replace(".","_"); rc,o,e,s=ex(exe,h,[*LOCK,"-c",'forced_login_method="chatgpt"',"-c",f'openai_base_url="http://127.0.0.1:{PORT}/{k}"'])
    print(f"[forced_login_method {n}] rc={rc} {s:.1f}s requests={len(CAP.get(k,[]))} auth.json still there={(h/'auth.json').exists()} msg={(o+e)[-200:]!r}",flush=True)
U='openai_base_url="https://chatgpt.com/backend-api/codex"'
def url(n,h):
    rc,o,e,s=ex(EXE["0.179"],h,[*LOCK,"-c",U],60,"Reply with the single word OK. Do not run commands."); 
    print(f"[fixed ChatGPT address, {n}] rc={rc} {s:.1f}s",[l[:330] for l in o.splitlines() if '"turn' in l or '"error"' in l or 'agent_message' in l][-2:],flush=True)
J=[(reh,("0.179 locked",EXE["0.179"],LOCK)),(reh,("0.179 old locks",EXE["0.179"],OLD)),(reh,("0.170npm locked",EXE["0.170npm"],LOCK)),(reh,("shim locked",EXE["shim"],LOCK)),(forced,("0.179",EXE["0.179"])),(forced,("0.170",EXE["0.170npm"])),(url,("made-up API key",home("urlkey"))),(url,("real ChatGPT login",L/"AI-Quota/profiles/codex/codex-acc2/g1"))]
T=[threading.Thread(target=f,args=a) for f,a in J];[t.start() for t in T];[t.join() for t in T]
print("dir",H)
