from pathlib import Path
P0=Path(__file__).parent.resolve();s=(P0/"d3.py").read_text(encoding="utf-8");s=s[:s.index('\nif __name__')]
s=s.replace("s=s[:s.index('\\nif __name__')];exec(s,globals())","""s=s[:s.index('\\nif __name__')]
s=s.replace('if g.want and h!=g.want','if h!=(g.want or g.hash)')
s=s.replace("s=s[:s.index(\\"if __name__\\")]","s=s[:s.index(\\"if __name__\\")].replace('f\\\\'openai_base_url=\\"{u}/{g.key}\\"\\\\'','OVR.get(n) or f\\\\'openai_base_url=\\"{u}/{g.key}\\"\\\\'')",1)
exec(s,globals())""")
OVR={}
exec(s,globals())
def direct_box():
    e=Denied();m=mk([]);n="2 codex in the box told to use the denied receiver";OVR[n]=f'openai_base_url="{e.url}/x"'
    def prep(b,g,hd,env):g.model=m;g.protect=1
    o,g=boxrun(n,FULL,relay=Gate2,prep=prep,quiet=1,to=30)
    print(f"    => denied receiver: connections={e.n} bytes={e.b} | gate requests {len(g.up)} | model received {len(m.got)} | codex says {re.findall(r'(?:error sending|Connection|refused|timed out)[^\"]{0,80}',o)[:1]}",flush=True)
def old():
    v=next(Path(os.environ["APPDATA"]).glob("npm/node_modules/@openai/codex/node_modules/@openai/codex-win32-x64/vendor/x86_64-pc-windows-msvc"));shutil.copytree(v,ROOT/"codex170")
    ex=str(next((ROOT/"codex170").rglob("codex.exe")));print("0.170 sha256",hashlib.sha256(Path(ex).read_bytes()).hexdigest())
    body="READ-PROOF "+secrets.token_hex(16)+"\n"+("dòng tiếng Việt có dấu 0123456789\n"*200);cmd="type first-read-1.txt"
    for n,e_ in(("9 npm 0.170.0 valid + first read 8 KB UTF-8",ex),("9b 0.179.0 first read 8 KB UTF-8",None)):
        m=mk([ex_('const r=await tools.exec_command({cmd:"%s"});text(r.exit_code+" "+r.output.length);'%cmd,1)])
        def prep(b,g,hd,env):
            g.model=m;g.protect=1;(b.dir/"frozen"/"first-read-1.txt").write_bytes(body.encode())
            with GL:ac.grant(ROOT/"codex170",b.ss)
        o,g=boxrun(n,FULL,relay=Gate2,prep=prep,quiet=1,exe=e_)
        c=[json.loads(l)["item"] for l in o.splitlines() if '"item.completed"' in l and '"command_execution"' in l]
        print("    => bytes",len(body.encode()),"log command",[i["command"] for i in c],"output equals file",[i["aggregated_output"].replace("\r\n","\n").rstrip("\n")==body.rstrip("\n") for i in c],"local names",getattr(g,"names",None),"refused",g.refused,flush=True)
J=[(direct_box,()),(drift,()),(old,())]
T=[threading.Thread(target=f,args=a) for f,a in J];[t.start() for t in T];[t.join() for t in T]
