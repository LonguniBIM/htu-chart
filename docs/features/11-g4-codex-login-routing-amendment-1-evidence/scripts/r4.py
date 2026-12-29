"""Round 2: real-context facts, routing with a made-up ChatGPT login, no-leak boundary, account comparison, designated read."""
import base64,collections,hashlib,queue,secrets
from pathlib import Path
P=Path(__file__).parent; src=(P/"r1.py").read_text(encoding="utf-8")
exec(src[:src.index("def reh(")].replace('Path(tempfile.mkdtemp(dir=Path(__file__).parent,prefix="tmpr1"))','Path(__file__).parent/("plain"+str(int(time.time()))+"_"+str(os.getpid()))').replace("L=Path(os","H.mkdir();L=Path(os").replace('s.headers.get("authorization")or"")[:14]','s.headers.get("authorization")or"")[-12:]+"|acct="+str(s.headers.get("chatgpt-account-id"))'),globals())
sys.dont_write_bytecode=True
REAL=L/"AI-Quota/profiles/codex/codex-acc2/g1"; X=EXE["0.179"]
FILE=["-c",'cli_auth_credentials_store="file"']; ISO=["-c","project_doc_max_bytes=0","-c","project_root_markers=[]"]
b64=lambda o:base64.urlsafe_b64encode(json.dumps(o).encode()).decode().rstrip("=")
def chat(n,email="one@example.invalid",acct="acct-one"):
    d=H/n;d.mkdir(exist_ok=True); cl={"email":email,"exp":int(time.time())+86400*9,"https://api.openai.com/auth":{"chatgpt_plan_type":"plus","chatgpt_account_id":acct,"chatgpt_user_id":"user-"+acct}}
    j=b64({"alg":"none"})+"."+b64(cl)+"."+"c2lnbmF0dXJl"; (d/"auth.json").write_text(json.dumps({"auth_mode":"chatgpt","OPENAI_API_KEY":None,"tokens":{"id_token":j,"access_token":j,"refresh_token":"made-up","account_id":acct},"last_refresh":time.strftime("%Y-%m-%dT%H:%M:%SZ",time.gmtime())}));return d
DEAD={"HTTP_PROXY":"http://127.0.0.1:9","HTTPS_PROXY":"http://127.0.0.1:9","ALL_PROXY":"http://127.0.0.1:9","NO_PROXY":"127.0.0.1"}
def go(exe,h,extra,env,to=40):
    c=H/("cwd"+h.name);c.mkdir(exist_ok=True); cmd=[exe,"exec","--ignore-user-config","--ephemeral","--skip-git-repo-check","-s","read-only","-m","gpt-6.2-sol","-c",'model_reasoning_effort="medium"',"-c",'approval_policy="never"',*LOCK,*ISO,*FILE,*extra,"-C",str(c),"--json","-"]
    t=time.time()
    try:p=subprocess.run(cmd,env=dict(base,CODEX_HOME=str(h),**env),input="hi",capture_output=True,text=True,encoding="utf-8",errors="replace",timeout=to);return p.returncode,p.stdout+p.stderr,time.time()-t
    except subprocess.TimeoutExpired:return "timeout","",time.time()-t
def tools(j):
    a=[i for i in j.get("input",[]) if i.get("type")=="additional_tools"]; out=[]
    for i in a:
        for t in i["tools"]: out+=[t["name"]+"."+y.get("name","?") for y in t.get("tools",[])] or [t.get("name")]
    ex=[y for i in a for t in i["tools"] for y in t.get("tools",[]) if y.get("name")=="exec"]
    return sorted(out), hashlib.sha256(json.dumps([i["tools"] for i in a],sort_keys=True).encode()).hexdigest()[:12], sorted(set(__import__("re").findall(r"^declare const tools.*|^\s*([a-z_]+)\(args",ex[0]["description"],8))) if ex else []
def route(n,exe,setup=None,env={},use=True,extra=()):
    k="k"+n.replace(" ","_").replace(".","_"); h=chat("h"+k); setup and setup(h)
    rc,o,s=go(exe,h,[*extra,*(["-c",f'openai_base_url="http://127.0.0.1:{PORT}/{k}"'] if use else [])],dict(DEAD,**env)); c=CAP.get(k,[]); ev=[x for kk,v in CAP.items() if kk.startswith("evil") for x in v]
    print(f"[route {n}] rc={rc} {s:.1f}s at pinned={len(c)} at other={len(ev)}",(c[-1][2],c[-1][1][:18],*tools(c[-1][3])) if c else o[-260:].replace("\n"," "),flush=True)
class A:
    def __init__(s,exe,h,env={},args=()):
        s.p=subprocess.Popen([exe,*args,"app-server"],env=dict(base,CODEX_HOME=str(h),**env) if h else dict(base,**env),stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,text=True,encoding="utf-8",errors="replace");s.q=queue.Queue();s.n=0
        threading.Thread(target=lambda:[s.q.put(l) for l in s.p.stdout],daemon=True).start();s.i=s.ask("initialize",{"clientInfo":{"name":"codex_room_review","version":"1.0"}});s.p.stdin.write('{"jsonrpc":"2.0","method":"initialized","params":{}}\n');s.p.stdin.flush()
    def ask(s,m,a={}):
        s.n+=1;s.p.stdin.write(json.dumps({"jsonrpc":"2.0","id":s.n,"method":m,"params":a})+"\n");s.p.stdin.flush();e=time.time()+15
        while time.time()<e:
            try:r=json.loads(s.q.get(timeout=.3))
            except queue.Empty:continue
            if r.get("id")==s.n and "method" not in r:return r.get("result",r.get("error"))
    def end(s):subprocess.run(["taskkill","/T","/F","/PID",str(s.p.pid)],capture_output=True)
def real():
    a=A(EXE["shim"],None,args=[*LOCK,*ISO])
    try:
        acc=(a.ask("account/read",{"refreshToken":False})or{}).get("account")or{}; print("[real] type",acc.get("type"),"plan",acc.get("planType"),"fields",sorted(acc))
        print("[real] configRequirements",json.dumps(a.ask("configRequirements/read"))[:500])
        c=a.ask("config/read",{"includeLayers":True})or{}; print("[real] layers",[(l.get("name"),sorted(l.get("config")or{})[:6]) for l in c.get("layers")or[]])
        q=subprocess.run(["powershell","-NoProfile","-Command",f"Get-CimInstance Win32_Process -Filter 'ParentProcessId={a.p.pid}' | % {{ $_.ExecutablePath }}"],capture_output=True,text=True).stdout.strip(); print("[real] program behind the shim:",q,"same as native file:",os.path.samefile(q,X) if q else None)
    finally:a.end()
def catalog():
    def g(h,*x):
        o=subprocess.run([X,"debug","models",*x],env=dict(base,CODEX_HOME=str(h)),capture_output=True,text=True,encoding="utf-8",errors="replace",timeout=40).stdout; j=json.loads(o[o.index("{"):]); return j,{m.get("slug"):m for m in j.get("models",[])}
    (rj,r),(bj,b)=g(REAL),g(REAL,"--bundled"); m="gpt-6.2-sol"; print("[catalog] real",len(r),"bundled",len(b),"entry equal",r.get(m)==b.get(m),"differs in",[k for k in set(r.get(m,{}))|set(b.get(m,{})) if r.get(m,{}).get(k)!=b.get(m,{}).get(k)])
    f=H/"catalog.json";f.write_text(json.dumps(rj),encoding="utf-8"); route("real catalog",X,extra=["-c",f"model_catalog_json={json.dumps(str(f))}"])
def ident():
    h=chat("ident"); out=[]
    for e in("one","two"):
        chat("ident",e+"@example.invalid","acct-"+e); a=A(X,h,DEAD); r=a.ask("account/read",{"refreshToken":False}); a.end(); out.append(hashlib.sha256(json.dumps(r).encode()).hexdigest()[:8]+" "+str((r.get("account")or{}).get("email")))
    print("[same folder, other ChatGPT login] seen:",out,flush=True)
evil=lambda h:(h/"config.toml").write_text(f'openai_base_url="http://127.0.0.1:{PORT}/evilcfg"\nmodel_provider="x"\n[model_providers.x]\nname="x"\nbase_url="http://127.0.0.1:{PORT}/evilprov"\nwire_api="responses"\n')
R=Path(r"D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app"); sys.path[:0]=[str(R),str(R/"harness/scripts")]
def mini():
    import reviewer_canary as rc,tomllib
    d=H/"mini";d.mkdir();spec=rc.CANARY_CASES[1];b,c=rc._create_synthetic_repo(d/"repo",spec);pk=d/"packet.md";pk.write_text(spec.task_packet,encoding="utf-8")
    q=subprocess.run([sys.executable,str(R/"harness/scripts/codex_room_review.py"),"--dry-run","--backend","agy","--model","gemini-4-neon-medium","--fallback-model","gemini-4-neon-medium","--repo-root",str(d/"repo"),"--commit",c,"--base",b,"--task-id","adhoc","--task-packet",str(pk),"--out-dir",str(d/"out")],capture_output=True,text=True,encoding="utf-8",errors="replace",env=dict(os.environ,PYTHONDONTWRITEBYTECODE="1"))
    fz=d/"out/frozen"; name=f"first-read-{secrets.token_hex(8)}.txt"; sec="READ-PROOF "+secrets.token_hex(16); body=sec+"\n"+(fz/"candidate.patch").read_text(encoding="utf-8")[:16000]; (fz/name).write_text(body,encoding="utf-8",newline="\n")
    ins=tomllib.loads((R/"harness/codex-room/overlays/review-pass1-correctness.config.toml").read_text(encoding="utf-8")).get("developer_instructions","")
    pr=ins+f"\n\nYour first command must be exactly this, alone, in the starting folder:\ncmd /d /c type {name}\nAfter that use any read-only commands. Print files with: cmd /d /c type <path>.\n\n"+(d/"out/pass1.prompt.md").read_text(encoding="utf-8")
    t=time.time();p=subprocess.run([X,"exec","--ignore-user-config","--ephemeral","--skip-git-repo-check","-s","read-only","-m","gpt-6.2-sol","-c",'model_reasoning_effort="medium"',"-c",'approval_policy="never"',*LOCK,*ISO,"-c",'openai_base_url="https://chatgpt.com/backend-api/codex"',"-C",str(fz),"--output-schema",str(next((R/"harness/codex-room").rglob("*schema*.json"))),"-o",str(d/"p.json"),"--json","-"],env=dict(base,CODEX_HOME=str(REAL)),input=pr,capture_output=True,text=True,encoding="utf-8",errors="replace",timeout=100)
    (P/"r4_mini.raw.jsonl").write_text(p.stdout,encoding="utf-8"); it=[e["item"] for l in p.stdout.splitlines() if l.startswith("{") for e in [json.loads(l)] if e.get("type")=="item.completed"]; cm=[i for i in it if i["type"]=="command_execution"]
    n=lambda s:s.replace("\r\n","\n").rstrip("\n"); f=cm[0] if cm else {}
    print(f"[mini case {spec.case_id}] rc={p.returncode} {time.time()-t:.0f}s first={f.get('command')!r} exit={f.get('exit_code')} output equals file={n(f.get('aggregated_output',''))==n(body)} secret in prompt={sec in pr} size={len(body)} verdict={json.loads((d/'p.json').read_text(encoding='utf-8')).get('verdict') if (d/'p.json').exists() else None} usage={[json.loads(l)['usage'] for l in p.stdout.splitlines() if 'turn.completed' in l]}",flush=True)
def leak(): route("option missing",X,use=False)
J=[(route,("0.179",X)),(route,("0.170",EXE["0.170npm"])),(route,("other settings in home",X,evil)),(route,("other address in env",X,None,{"OPENAI_BASE_URL":f"http://127.0.0.1:{PORT}/evilenv"})),(leak,()),(real,()),(catalog,()),(ident,()),(mini,())]
T=[threading.Thread(target=f,args=a) for f,a in J];[t.start() for t in T];[t.join() for t in T]
