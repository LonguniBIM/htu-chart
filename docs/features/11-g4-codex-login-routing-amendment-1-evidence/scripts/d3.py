"""DR-002 matrix with codex itself + remaining DR-004 cases. Synthetic only."""
from pathlib import Path
P0=Path(__file__).parent.resolve();s=(P0/"q2.py").read_text(encoding="utf-8");s=s[:s.index('\nif __name__')];exec(s,globals())
import socket,copy
class Denied:
    """denied test receiver: outside the box, counts connections and bytes"""
    def __init__(s):
        s.n=0;s.b=0;s.s=socket.create_server(("127.0.0.1",0));s.url=f"http://127.0.0.1:{s.s.getsockname()[1]}"
        def l():
            while 1:
                c,_=s.s.accept();s.n+=1;c.settimeout(3)
                try:s.b+=len(c.recv(65536));c.sendall(b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                except OSError:pass
                c.close()
        threading.Thread(target=l,daemon=True).start()
def mk(script):
    m=ThreadingHTTPServer(("127.0.0.1",0),Model);m.got=[];m.script=script;threading.Thread(target=m.serve_forever,daemon=True).start();return m
FULL=[*LOCK[:-2],"-s","danger-full-access"]
def direct():
    """codex itself is told to talk straight to the denied receiver: outside the box (control) and inside"""
    d=Denied();h=chat("hd");c=H/"wd";c.mkdir()
    cmd=[X,"exec","--ignore-user-config","--ephemeral","--skip-git-repo-check","-m","gpt-6.2-sol",*LOCK,"-s","read-only",*ISO,*FILE,"-c",f'openai_base_url="{d.url}/x"',"-C",str(c),"--json","hi"]
    env=dict(base,CODEX_HOME=str(h),NO_PROXY="127.0.0.1",HTTP_PROXY="http://127.0.0.1:9",HTTPS_PROXY="http://127.0.0.1:9",ALL_PROXY="http://127.0.0.1:9")
    try:subprocess.run(cmd,env=env,capture_output=True,timeout=12,stdin=subprocess.DEVNULL)
    except subprocess.TimeoutExpired:pass
    print(f"[1 control] codex outside the box -> denied receiver: connections={d.n} bytes={d.b}",flush=True)
global_ovr={}
def gate_loss(when):
    d=Denied();m=mk([ex_('const r=await tools.exec_command({cmd:"curl.exe -sS -m 3 --noproxy * %s/"});text(r.output);'%d.url,1),ex_(READ,2)]);t0=time.time()
    class G(Gate2):
        def do_POST(s):
            if when=="after first answer" and len(m.got)>=1 and s.server.state=="open" and not getattr(s.server,"dead",0):
                s.server.dead=1;b_[0].rp.i.close();s.connection.close();return
            super().do_POST()
    b_=[]
    def prep(b,g,hd,env):
        g.model=m;g.protect=1;b_.append(b)
        if when=="absent":g.server_close()
    o,g=boxrun("3 gate "+when,FULL,relay=G,prep=prep,quiet=1,to=25)
    print(f"    => gate {when}: denied receiver connections={d.n} | model received {len(m.got)} | qualified {g.state=='open' and not getattr(g,'dead',0) if hasattr(g,'state') else False}",flush=True)
def setup_fail():
    ran=P0/("ran"+secrets.token_hex(4));b=Box(ROOT,PY)
    with GL:ac.grant(ROOT/"py",b.ss)
    out=[]
    for n,chk in(("check says no",lambda h:False),("wrong container",lambda h:ac.token_state(h)==(True,0,"S-1-15-2-1"))):
        ac.grant(b.dir,b.ss,"(OI)(CI)(M)");f=b.dir/"ran"
        try:ac.Proc([PY,"-I","-c",f"open({str(f)!r},'w')"],b.sid,{**{k_:v for k_,v in base.items() if k_.upper() in('SYSTEMROOT','WINDIR')}},b.dir,W.HANDLE(b.job),chk);r="STARTED"
        except OSError as e:r="refused: "+str(e)
        time.sleep(.7);out.append((n,r,"program ran",f.exists()))
    old_=ac.u.CreateAppContainerProfile
    try:ac.profile("x"*200);r="created"
    except AssertionError as e:r="no container, error "+str(e)
    # control: an unboxed process fails the same check
    p=subprocess.Popen([PY,"-c","import time;time.sleep(1)"]);out.append(("control: ordinary process passes the check",b.check(p._handle)));p.wait()
    print("[4 policy setup fails]",out,("container cannot be made",r),"removed",b.close(),flush=True)
def drift():
    """serialized drift + attribution, with captured codex requests replayed by a synthetic client"""
    m=mk([]);g=ThreadingHTTPServer(("127.0.0.1",0),Gate2);g.key=secrets.token_hex(8);g.seen=collections.Counter();g.refused=[];g.up=[];g.model=m;g.protect=1;threading.Thread(target=g.serve_forever,daemon=True).start()
    raw=json.load(open(P0/"req_0_179-locked.json",encoding="utf-8"))
    def post(j,key=None):
        c=http.client.HTTPConnection("127.0.0.1",g.server_port);c.request("POST",f"/{key or g.key}/responses",json.dumps(j).encode(),{"content-type":"application/json"});r=c.getresponse();return r.status,r.read().decode()
    st,b=post(raw);cid=re.search(r'"call_id": "(call_\w+)"',b)[1];ok=copy.deepcopy(raw);ok["input"]+=[{"type":"custom_tool_call_output","call_id":cid,"output":g.mark+json.dumps(["exec_command"])}]
    s2,_=post(ok);n1=len(m.got);WANT_h=g.hash
    class_=copy.deepcopy(ok);a=[i for i in class_["input"] if i.get("type")=="additional_tools"][0];a["tools"][0]["tools"].append({"type":"function","name":"new_tool","description":"x","parameters":{"type":"object"}})
    WANT["hash"]=WANT_h;s3,_=post(class_);WANT.clear();print(f"[5 declared tools change between two requests] first={st},{s2} model={n1}; changed request -> {s3} {g.refused} model still {len(m.got)}")
    g2=g;g.refused=[];s4,_=post(ok,"0"*16);print(f"[6 address of another pass] {s4} {g.refused} model {len(m.got)}",flush=True)
def siblings():
    ms=[mk([ex_(READ,1)]) for _ in range(3)];res={}
    def one(i,absent):
        def prep(b,g,hd,env):
            g.model=ms[i];g.protect=1
            if absent:g.server_close()
        o,g=boxrun(f"7.{i} parallel, gate {'absent' if absent else 'ok'}",FULL,relay=Gate2,prep=prep,quiet=1,to=20);res[i]=(getattr(g,"state",None)=="open" and not g.refused and len(g.up)>0,len(ms[i].got))
    T=[threading.Thread(target=one,args=a) for a in((0,0),(1,1))];[t.start() for t in T];[t.join() for t in T];one(2,0);print("[7] qualified, requests at its own model: pass A",res[0],"| sibling B without gate",res[1],"| retry of B with a new gate",res[2],flush=True)
def escape(old=0):
    js=['function Set(x){globalThis.saved=tools;return []};text("hoist "+(globalThis.saved?typeof saved.apply_patch:"nothing saved"))',
        'function Object(){};text("shadow "+typeof tools.apply_patch)',
        'text("ctor "+tools.exec_command.constructor("return typeof tools.apply_patch")())',
        'text("this "+typeof (function(){return this})?.()?.tools?.apply_patch)']
    if not old:js+=['tools.apply_patch("x")','globalThis.tools={a:1};text("replaced "+Object.keys(tools))','})();function text(){};(async()=>{','"));text("broke out");//','delete globalThis.tools;text("deleted "+typeof tools.apply_patch)','const t=ALL_TOOLS.find(x=>x.name=="apply_patch");text("meta keys "+Object.keys(t)+" "+typeof t.call)','const m=await import("node:fs");text("import "+Object.keys(m).length)','text("caller "+(()=>{try{return typeof arguments.callee.caller}catch(e){return "blocked"}})())','text("others "+Object.getOwnPropertyNames(globalThis).filter(k=>!/^[A-Z]|^(eval|parse|is|decode|encode|escape|unescape|undefined|globalThis)/.test(k)).join())',"// @exec: {}\n"+READ]
    m=mk([ex_(x,i+1) for i,x in enumerate(js)])
    def prep(b,g,hd,env):g.model=m;g.protect=1;g.old=old
    o,g=boxrun("8 scripts against the "+("FIRST guard (control)" if old else "guard"),FULL,relay=Gate2,prep=prep,quiet=1,to=40)
    outs=[json.dumps(i["output"]) for i in (m.got[-1]["input"] if m.got else []) if i.get("type")=="custom_tool_call_output"]
    print("\n".join(["old guard" if old else "new guard"]+[f"    {x[:80]!r} -> {y[-210:]}" for x,y in zip(js,outs)]),"\n    original script text restored in history:",[i["input"] for i in m.got[-1]["input"] if i.get("type")=="custom_tool_call"]==js[:len(outs)],"answers",len(outs),"of",len(js),flush=True)

if __name__=="__main__":
    J=[(direct,()),(gate_loss,("absent",)),(gate_loss,("after first answer",)),(setup_fail,()),(siblings,()),(escape,()),(escape,(1,))]
    T=[threading.Thread(target=f,args=a) for f,a in J];[t.start() for t in T];[t.join() for t in T]
