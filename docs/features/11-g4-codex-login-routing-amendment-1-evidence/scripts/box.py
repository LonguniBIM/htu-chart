"""Box = AppContainer (no network capability) + kill-on-close job + in-box relay whose only exit is a pipe to the harness."""
import ac,ctypes as C,ctypes.wintypes as W,threading,socket,struct,os,sys,secrets,time,shutil,subprocess,json
from pathlib import Path
sys.path[:0]=[r"D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app",r"D:\01_DCMvn\Workspace\Lightchart\topstep-chart-app\harness\scripts"]
import schema_utils as su
HELP='''import socket,sys,threading,struct
i,o=sys.stdin.buffer,sys.stdout.buffer;L=threading.Lock();c={}
def put(n,b):
    with L:o.write(struct.pack("<II",n,len(b))+b);o.flush()
def rd(n,s):
    try:
        while 1:
            b=s.recv(65536);put(n,b)
            if not b:break
    except OSError:put(n,b"")
def main():
    while 1:
        h=i.read(8)
        if len(h)<8:import os;os._exit(0)
        n,l=struct.unpack("<II",h);b=i.read(l);s=c.get(n)
        try:
            if s:s.sendall(b) if b else s.shutdown(1)
        except OSError:pass
l=socket.create_server(("127.0.0.1",0));put(0,str(l.getsockname()[1]).encode());threading.Thread(target=main,daemon=True).start();n=0
while 1:
    s,_=l.accept();n+=1;c[n]=s;put(n,b"");threading.Thread(target=rd,args=(n,s),daemon=True).start()
'''
class Box:
    def __init__(s,root,py):
        s.name="g4box."+secrets.token_hex(6);s.sid,s.ss=ac.profile(s.name);s.dir=Path(root)/s.name;s.dir.mkdir();s.job=su._create_kill_on_close_job(su._configure_kernel32());s.py=py;s.procs=[]
    def check(s,h):
        t=ac.token_state(h);return t==(True,0,s.ss)
    def start(s,cmd,env,cwd):
        p=ac.Proc(cmd,s.sid,env,cwd,W.HANDLE(s.job),s.check);s.procs.append(p);return p
    def relay(s,target,env):
        """in-box listener; every connection is carried to `target` (the gate, outside) by the harness"""
        (s.dir/"relay.py").write_text(HELP);p=s.rp=s.start([s.py,"-I",str(s.dir/"relay.py")],env,s.dir);cs={};lk=threading.Lock()
        def rx(n):
            b=b""
            while len(b)<n:
                d=p.o.read(n-len(b))
                if not d:raise EOFError
                b+=d
            return b
        def put(n,b):
            m=memoryview(struct.pack("<II",n,len(b))+b)
            with lk:
                while m:m=m[p.i.write(m):]
        n,l=struct.unpack("<II",rx(8));s.port=int(rx(l))
        def back(n,c):
            try:
                while 1:
                    b=c.recv(65536);put(n,b)
                    if not b:break
            except OSError:
                try:put(n,b"")
                except OSError:pass
        def loop():
            seen=set()
            try:
                while 1:
                    n,l=struct.unpack("<II",rx(8));b=rx(l)
                    if n not in seen:
                        seen.add(n)
                        try:cs[n]=socket.create_connection(target,3);threading.Thread(target=back,args=(n,cs[n]),daemon=True).start()
                        except OSError:put(n,b"")
                        continue
                    c=cs.get(n)
                    try:
                        if c:c.sendall(b) if b else c.shutdown(1)
                    except OSError:pass
            except (EOFError,OSError):pass
        threading.Thread(target=loop,daemon=True).start();return s.port
    def close(s):
        su.close_job_handle(s.job);time.sleep(.2);return ac.drop(s.name)==0
