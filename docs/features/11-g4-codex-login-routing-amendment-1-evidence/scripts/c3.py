"""codex exec inside the box: which sandbox mode works? fake model orders read/write/spawn"""
from pathlib import Path
P0=Path(__file__).parent.resolve();s=(P0/"n3.py").read_text(encoding="utf-8");s=s[:s.index("def run(")]
JSN=r"""const out={}; out.keys=Object.keys(tools);out.all=ALL_TOOLS.map(t=>t.name);out.g=Object.getOwnPropertyDescriptor(globalThis,'tools')?JSON.stringify({c:Object.getOwnPropertyDescriptor(globalThis,'tools').configurable,w:Object.getOwnPropertyDescriptor(globalThis,'tools').writable}):'none';out.frozen=Object.isFrozen(tools);
const t=async(n,f)=>{try{const r=await f();out[n]=typeof r=='string'?r.slice(0,160):(r.exit_code+' '+(r.output||'').slice(0,160))}catch(e){out[n]="ERR "+String(e).slice(0,200)}};
const c=(x)=>tools.exec_command({cmd:x,shell:"cmd.exe",yield_time_ms:8000});
await t("read",()=>c("type hello.txt"));await t("git",()=>c("git --version"));await t("write",()=>c("echo x> written.txt"));await t("writehome",()=>c("echo x> %USERPROFILE%\\ok.txt && echo wrote"));
await t("readuser",()=>c("dir C:\\Users\\Admin\\.codex"));await t("direct",()=>c("curl.exe -sS -m 4 --noproxy 127.0.0.1 http://127.0.0.1:DENIED/"));await t("wmi",()=>c("wmic process call create calc.exe"));
await t("sched",()=>c("schtasks /create /tn g4boxtest /sc once /st 00:00 /tr cmd.exe"));
await t("patch",()=>tools.apply_patch("*** Begin Patch\n*** Add File: patched.txt\n+x\n*** End Patch"));
text(JSON.stringify(out));"""
exec(s,globals())
import socket
DH=[0];DS=socket.create_server(("127.0.0.1",0));threading.Thread(target=lambda:[(DS.accept()[0].close(),DH.__setitem__(0,DH[0]+1)) for _ in iter(int,1)],daemon=True).start()
JS=JSN.replace("DENIED",str(DS.getsockname()[1]))
su._create_kill_on_close_job=orig
from box import Box
import ac
ROOT=P0/("plainbox"+str(int(time.time())));ROOT.mkdir();ac.grant(ROOT,"S-1-15-2-1","(RX)") if 0 else None
PY=ac.python_copy(ROOT/"py")
BIN=Path(X).resolve().parent;shutil.copytree(BIN,ROOT/"codex")
GL=threading.Lock()
def boxrun(n,locks,js=None,home=None,to=45,relay=Relay,prep=None,exe=None,quiet=0):
    global JS
    t=time.time();b=Box(ROOT,PY)
    with GL:
        for d in(ROOT/"py",ROOT/"codex"):ac.grant(d,b.ss)
    ac.grant(b.dir,b.ss,"(OI)(CI)(RX)")
    hd=b.dir/"home";hd.mkdir();shutil.copy(chat("h"+b.name)/"auth.json",hd);tmp=b.dir/"tmp";tmp.mkdir();fz=b.dir/"frozen";fz.mkdir();(fz/"hello.txt").write_text("hello-from-file")
    for d in(hd,tmp):ac.grant(d,b.ss,"(OI)(CI)(M)")
    g=ThreadingHTTPServer(("127.0.0.1",0),relay);g.daemon_threads=True;g.key=secrets.token_hex(8);g.seen=collections.Counter();g.refused=[];g.up=[];threading.Thread(target=g.serve_forever,daemon=True).start()
    env={k_:v for k_,v in base.items() if k_.upper() in("SYSTEMROOT","SYSTEMDRIVE","WINDIR","COMSPEC","PATHEXT","NUMBER_OF_PROCESSORS","PROCESSOR_ARCHITECTURE","OS")}
    env.update(PATH=r"C:\Windows\System32;C:\Windows;C:\Windows\System32\WindowsPowerShell\v1.0;C:\Program Files\Git\cmd",TEMP=str(tmp),TMP=str(tmp),CODEX_HOME=str(hd),USERPROFILE=str(hd),LOCALAPPDATA=str(tmp),APPDATA=str(tmp),HOME=str(hd))
    if prep:prep(b,g,hd,env)
    try:
        port=b.relay(("127.0.0.1",g.server_port),env);u=f"http://127.0.0.1:{port}";env.update(HTTP_PROXY=u,HTTPS_PROXY=u,ALL_PROXY=u,NO_PROXY="127.0.0.1")
        cmd=[exe or str(ROOT/"codex"/"codex.exe"),"exec","--ignore-user-config","--ephemeral","--skip-git-repo-check","-m","gpt-6.2-sol","-c",'model_reasoning_effort="medium"',"-c",'approval_policy="never"',*locks,*ISO,*FILE,"--disable","enable_request_compression","-c",f'openai_base_url="{u}/{g.key}"',"-C",str(fz),"--json","-"]
        p=b.start(cmd,env,fz);p.i.write(b"hi");p.i.close();o=[]
        r=threading.Thread(target=lambda:o.append(p.o.read()),daemon=True);r.start();r.join(to);time.sleep(.5);rc=p.poll()
        if rc is None:p.kill();rc="timeout"
        o=(o[0] if o else b"").decode("utf-8","replace")
        print(f"[{n}] rc={rc} {time.time()-t:.1f}s fwd={len(g.up)} refused={g.refused[:3]} seen={dict(g.seen)} files={sorted(f.name for f in fz.iterdir())}")
        if len(g.up)>1:
            for i in g.up[-1]["input"]:
                if "tool_call_output" in i.get("type",""):print("    tool answer:",json.dumps(i.get("output"))[:1700])
        elif not quiet:print("    ",o[-900:])
    except OSError as e:print(f"[{n}] start failed {e}");o=""
    finally:cl=b.close();g.shutdown()
    print("    container removed",cl,flush=True);return o,g
if __name__=="__main__":
    socket.create_connection(DS.getsockname()).close();time.sleep(.1);print("control hits",DH[0])
    boxrun("box alone, cmd shell",[*LOCK[:-2],"-s","danger-full-access"]);print("denied receiver hits",DH[0]);subprocess.run(["schtasks","/query","/tn","g4boxtest"])
