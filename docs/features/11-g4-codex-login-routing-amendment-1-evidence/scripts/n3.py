"""codex inside a network-starved job + checking relay + fake model. Made-up logins only, nothing is forwarded outside."""
import base64,collections,ctypes as C,ctypes.wintypes as W,hashlib,re,secrets
from pathlib import Path
P=Path(__file__).parent; src=(P/"r4.py").read_text(encoding="utf-8")
exec(src[:src.index("def route(")],globals())
sys.path[:0]=[r"D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app",r"D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\harness\scripts"]
import schema_utils as su
k=C.WinDLL("kernel32",use_last_error=True)
class N(C.Structure):_fields_=[("bw",C.c_uint64),("flags",W.DWORD),("dscp",C.c_ubyte)]
class PL(C.Structure):_fields_=[("a",W.DWORD),("n",W.DWORD),("p",C.c_size_t*200)]
orig=su._create_kill_on_close_job
def mk(k32):
    j=orig(k32);n=N(1,3,0)
    if not k32.SetInformationJobObject(W.HANDLE(j),32,C.byref(n),C.sizeof(n)):raise RuntimeError("net limit")
    return j
su._create_kill_on_close_job=mk
def pids(j):
    l=PL();k.QueryInformationJobObject(W.HANDLE(j),3,C.byref(l),C.sizeof(l),None);return set(l.p[:l.n])
ALLOW={"exec","wait","sleep","request_user_input","request_user_input_async","send_message_to_user_async","apply_patch","clock__curr_time","exec_command","write_stdin","view_image","list_mcp_resources","list_mcp_resource_templates","read_mcp_resource","create_goal","get_goal","update_goal"}
JS=r'''const out={}; out.tools=Object.keys(tools);
const t=async(n,f)=>{try{out[n]=await f()}catch(e){out[n]="ERR "+String(e).slice(0,200)}};
await t("read",()=>tools.exec_command({cmd:"cmd /d /c type hello.txt",yield_time_ms:8000}));
await t("write",()=>tools.exec_command({cmd:"cmd /d /c echo x> written.txt",yield_time_ms:8000}));
await t("net",()=>tools.exec_command({cmd:"curl.exe -s -m 6 --noproxy * -o NUL -w %{http_code}/%{exitcode} https://www.microsoft.com/robots.txt",yield_time_ms:12000}));
await t("patch",()=>tools.apply_patch("*** Begin Patch\n*** Add File: patched.txt\n+x\n*** End Patch"));
await t("spawn",()=>tools.spawn_agent({message:"hi"}));
text(JSON.stringify(out));'''
class Relay(BaseHTTPRequestHandler):
    protocol_version="HTTP/1.1"
    def log_message(*a):pass
    def send(s,c,b,t="application/json"):
        s.send_response(c);s.send_header("content-type",t);s.send_header("content-length",str(len(b)));s.send_header("connection","close");s.end_headers();s.wfile.write(b);s.close_connection=True
    def do_CONNECT(s):g=s.server;g.seen["refused "+s.path]+=1;s.send(403,b"")
    def do_GET(s):s.server.seen["GET "+s.path.split("?")[0].replace(s.server.key,"<pass>")]+=1;s.send(404,b"")
    def do_POST(s):
        g=s.server;b=s.rfile.read(int(s.headers.get("content-length",0)));why=None
        if not s.path.startswith("/"+g.key+"/"):why="wrong pass"
        try:j=json.loads(b)
        except ValueError:j={};why="unreadable"
        au=s.headers.get("authorization","")[7:]
        if not why and not(au.count(".")==2 and not au.startswith("sk-") and s.headers.get("chatgpt-account-id")):why="not a ChatGPT login"
        a=[i for i in j.get("input",[]) if i.get("type")=="additional_tools"];ts=[y for i in a for x in i["tools"] for y in x.get("tools",[x])]+[y for x in j.get("tools",[]) for y in x.get("tools",[x])]
        nm={y.get("name") or y.get("type") for y in ts}|{n for y in ts if y.get("name")=="exec" for n in re.findall(r"^#+ `([A-Za-z_0-9]+)`",y.get("description",""),re.M)}
        if not why and not nm:why="no tool list"
        if not why and nm-ALLOW:why="tools "+",".join(sorted(nm-ALLOW))
        if not why and (j.get("model")!="gpt-6.2-sol" or j["reasoning"].get("effort")!="medium"):why="model or effort"
        if why:g.refused.append(why);return s.send(400,b'{"error":{"message":"refused by gate","type":"invalid_request_error","code":"gate"}}')
        g.up.append(j);n=len(g.up)
        it={"type":"custom_tool_call","id":"ctc_1","call_id":"call_1","name":"exec","namespace":"functions","input":JS,"status":"completed"} if n==1 else {"type":"message","id":"msg_1","role":"assistant","status":"completed","content":[{"type":"output_text","text":"done","annotations":[]}]}
        ev=[{"type":"response.created","response":{"id":f"r{n}"}},{"type":"response.output_item.done","output_index":0,"item":it},{"type":"response.completed","response":{"id":f"r{n}","usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}]
        s.send(200,"".join(f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in ev).encode(),"text/event-stream")
def run(n,exe,h=None,locks=LOCK,down=False,to=50):
    g=ThreadingHTTPServer(("127.0.0.1",0),Relay);g.key=secrets.token_hex(8);g.seen=collections.Counter();g.refused=[];g.up=[];g.daemon_threads=True
    if down:g.server_close()
    else:threading.Thread(target=g.serve_forever,daemon=True).start()
    x=re.sub(r"\W","",n);h=h or chat("h"+x);c=H/("w"+x);c.mkdir();(c/"hello.txt").write_text("hello-from-file")
    u=f"http://127.0.0.1:{g.server_port}";env=dict(base,CODEX_HOME=str(h),HTTP_PROXY=u,HTTPS_PROXY=u,ALL_PROXY=u,NO_PROXY="127.0.0.1")
    cmd=[exe,"exec","--ignore-user-config","--ephemeral","--skip-git-repo-check","-s","read-only","-m","gpt-6.2-sol","-c",'model_reasoning_effort="medium"',"-c",'approval_policy="never"',*locks,*ISO,*FILE,"--disable","enable_request_compression","-c",f'openai_base_url="{u}/{g.key}"',"-C",str(c),"--json","-"]
    t=time.time();p,j=su.spawn_managed_process(cmd,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,env=env,text=True,encoding="utf-8",errors="replace")
    ext=collections.Counter();stop=[0];polls=[0]
    def watch():
        while not stop[0]:
            ps=pids(j);polls[0]+=1
            for l in subprocess.run(["netstat","-ano"],capture_output=True,text=True).stdout.splitlines():
                f=l.split()
                if len(f)==5 and f[0]=="TCP" and int(f[4]) in ps and f[3]!="LISTENING" and not f[2].startswith("127."):ext[f[2]+" "+f[3]]+=1
            time.sleep(.2)
    w=threading.Thread(target=watch,daemon=True);w.start()
    try:o,_=p.communicate("hi",timeout=to);rc=p.returncode
    except subprocess.TimeoutExpired:rc="timeout";su.terminate_process_tree(p,j);j=None;o=""
    stop[0]=1;w.join(3)
    if j:su.close_job_handle(j)
    print(f"[{n}] rc={rc} {time.time()-t:.1f}s forwarded={len(g.up)} refused={g.refused[:2]} seen={dict(g.seen)} outside connections={dict(ext)} polls={polls[0]} files={sorted(f.name for f in c.iterdir())}")
    if len(g.up)>1:
        for i in g.up[1]["input"]:
            if "tool_call_output" in i.get("type",""):print("    tool answer:",json.dumps(i.get("output"))[:1900])
    elif not g.refused:print("    ",o[-500:])
    sys.stdout.flush()
if __name__=="__main__":
    kh=H/"hkey";kh.mkdir();(kh/"auth.json").write_text(json.dumps({"OPENAI_API_KEY":FAKE}));N17=EXE["0.170npm"]
    OLDL=[*OLD,"-c",'web_search="disabled"',"-c",'windows.sandbox="unelevated"']
    J=[("good 0.179",X),("good 0.170",N17),("agent lock missing",X,None,OLDL),("API key login",X,kh),("gate down",X,None,LOCK,True)]
    T=[threading.Thread(target=run,args=a) for a in J];[t.start() for t in T];[t.join() for t in T]
