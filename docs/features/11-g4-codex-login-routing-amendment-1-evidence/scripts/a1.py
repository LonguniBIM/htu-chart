import ac,socket,threading,time,os,sys,secrets,json
from pathlib import Path
NAME="g4box."+secrets.token_hex(4);sp,ss=ac.profile(NAME);import atexit;atexit.register(lambda:print("profile removed",ac.drop(NAME)==0));D=Path(__file__).parent.resolve()/("plainac"+str(int(time.time())));D.mkdir();ac.grant(D,ss,"(OI)(CI)(RX)")
hits={}
def listen(n,ip,p=0):
    s=socket.create_server((ip,p));hits[n]=0
    def l():
        while 1:c,_=s.accept();hits[n]+=1;c.sendall(b"HTTP/1.0 200 OK\r\n\r\nhi");c.close()
    threading.Thread(target=l,daemon=True).start();return s.getsockname()[1]
lan=socket.gethostbyname(socket.gethostname());us=socket.socket(socket.AF_INET,socket.SOCK_DGRAM);us.bind(("127.0.0.1",0));us.settimeout(.1)
p1=listen("denied loopback","127.0.0.1");p2=listen("denied lan",lan);up=us.getsockname()[1]
code=f'''import socket,sys,subprocess
def t(n,ip,p):
    try:s=socket.create_connection((ip,p),4);r="CONNECTED "+repr(s.recv(9))
    except OSError as e:r=type(e).__name__+" "+str(e.winerror)
    print(who,n,r,flush=True)
who=sys.argv[1]
t("loopback","127.0.0.1",{p1});t("lan","{lan}",{p2});t("internet","1.1.1.1",443)
try:print(who,"udp sent",socket.socket(socket.AF_INET,socket.SOCK_DGRAM).sendto(b"x",("127.0.0.1",{up})),flush=True)
except OSError as e:print(who,"udp",e.winerror,flush=True)
l=socket.create_server(("127.0.0.1",0));
c=socket.create_connection(("127.0.0.1",l.getsockname()[1]),4);l.accept()[0].sendall(b"own");print(who,"own container loopback",c.recv(3),flush=True)
if who=="parent":print(subprocess.run([sys.executable,sys.argv[0],"child"],capture_output=True,text=True).stdout)
'''
(D/"c.py").write_text(code)
import subprocess;PY=ac.python_copy(D/"py")
print("LAN",lan!="127.0.0.1")
print("CONTROL\n",subprocess.run([sys.executable,str(D/"c.py"),"parent"],capture_output=True,text=True).stdout,dict(hits))
try:print("control udp got",us.recv(9))
except OSError:print("udp control: nothing")
try:
    while 1:us.recv(9)
except OSError:pass
b=dict(hits);env=dict(os.environ,TEMP=str(D),TMP=str(D),PYTHONDONTWRITEBYTECODE="1")
try:
    p=ac.Proc([PY,str(D/"c.py"),"parent"],sp,env,D,check=lambda h:print("token",ac.token_state(h)) or True)
    print("BOX\n",p.o.read().decode("utf-8","replace"));time.sleep(.2);print("exit",p.poll())
except OSError as e:print("start failed",e)
print("deliveries while boxed:",{n:hits[n]-b[n] for n in hits})
try:print("boxed udp got",us.recv(9))
except OSError:print("boxed udp delivered: nothing")
print(ss)
