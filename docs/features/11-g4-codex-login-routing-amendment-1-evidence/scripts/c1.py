"""codex exec inside the box: which sandbox mode works? fake model orders read/write/spawn"""
from pathlib import Path
P0=Path(__file__).parent.resolve();s=(P0/"n3.py").read_text(encoding="utf-8");s=s[:s.index("def run(")]
exec(s,globals())
su._create_kill_on_close_job=orig
from box import Box
import ac
ROOT=P0/("plainbox"+str(int(time.time()))+"_"+str(os.getpid()));ROOT.mkdir();ac.grant(ROOT,"S-1-15-2-1","(RX)") if 0 else None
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
    pt="""import ctypes as C,uuid,os,winreg
for n,g in(("Profile","5E6C858F-0E22-4760-9AFE-EA3317B67173"),("LocalAppData","F1B32785-6FBA-4FCF-9D55-7B8E7F157091")):
    p=C.c_wchar_p();r=C.windll.shell32.SHGetKnownFolderPath(uuid.UUID(g).bytes_le,0,None,C.byref(p));print(n,hex(r&0xffffffff),p.value is not None)
    p=C.c_wchar_p();r=C.windll.shell32.SHGetKnownFolderPath(uuid.UUID(g).bytes_le,0x4000,None,C.byref(p));print(n,"dont verify",hex(r&0xffffffff),p.value is not None)
"""
    def probe():
        b=Box(ROOT,PY)
        with GL:ac.grant(ROOT/"py",b.ss)
        ac.grant(b.dir,b.ss);(b.dir/"k.py").write_text(pt);e={k_:v for k_,v in base.items() if k_.upper() in("SYSTEMROOT","SYSTEMDRIVE","WINDIR")};e2=dict(e,USERPROFILE=str(b.dir))
        for q in(e,e2,dict(base)):p=b.start([PY,"-I",str(b.dir/"k.py")],q,b.dir);print("known folders:",p.o.read().decode().replace("\r\n","; "),flush=True)
        b.close()
    J=[(boxrun,("danger-full-access, box alone",[*LOCK[:-2],"-s","danger-full-access"])),(boxrun,("read-only, no windows.sandbox",[*LOCK[:-2],"-s","read-only"])),(probe,())]
    T=[threading.Thread(target=f,args=a) for f,a in J];[t.start() for t in T];[t.join() for t in T]
