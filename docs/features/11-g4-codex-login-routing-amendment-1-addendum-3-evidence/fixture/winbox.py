"""Test fixture, not harness code. Windows box: AppContainer with zero capabilities + kill-on-close job + pipe relay.
Needs Windows and Python 3.11+; no administrator rights, no other package."""
import ctypes as C, ctypes.wintypes as W, hashlib, json, msvcrt, os, secrets, shutil, socket, struct, subprocess, sys, threading, time
from pathlib import Path

k = C.WinDLL("kernel32", use_last_error=True); u = C.WinDLL("userenv"); a = C.WinDLL("advapi32", use_last_error=True)
H, D, P = W.HANDLE, W.DWORD, C.c_void_p
for lib, f, args, res in (
    (k, "CreateJobObjectW", [P, W.LPCWSTR], H), (k, "SetInformationJobObject", [H, C.c_int, P, D], W.BOOL),
    (k, "QueryInformationJobObject", [H, C.c_int, P, D, P], W.BOOL), (k, "AssignProcessToJobObject", [H, H], W.BOOL),
    (k, "IsProcessInJob", [H, H, C.POINTER(W.BOOL)], W.BOOL), (k, "TerminateJobObject", [H, W.UINT], W.BOOL),
    (k, "TerminateProcess", [H, W.UINT], W.BOOL), (k, "ResumeThread", [H], D), (k, "CloseHandle", [H], W.BOOL),
    (k, "WaitForSingleObject", [H, D], D), (k, "GetExitCodeProcess", [H, C.POINTER(D)], W.BOOL),
    (k, "GetProcessTimes", [H] + [C.POINTER(C.c_uint64)] * 4, W.BOOL), (k, "SetHandleInformation", [H, D, D], W.BOOL),
    (k, "QueryFullProcessImageNameW", [H, D, W.LPWSTR, C.POINTER(D)], W.BOOL),
    (k, "InitializeProcThreadAttributeList", [P, D, D, C.POINTER(C.c_size_t)], W.BOOL),
    (k, "UpdateProcThreadAttribute", [P, D, C.c_size_t, P, C.c_size_t, P, P], W.BOOL),
    (a, "OpenProcessToken", [H, D, C.POINTER(H)], W.BOOL), (a, "GetTokenInformation", [H, C.c_int, P, D, C.POINTER(D)], W.BOOL),
    (a, "ConvertSidToStringSidW", [P, C.POINTER(W.LPWSTR)], W.BOOL), (a, "ConvertStringSidToSidW", [W.LPCWSTR, C.POINTER(P)], W.BOOL)):
    g = getattr(lib, f); g.argtypes = args; g.restype = res

class SidAttr(C.Structure): _fields_ = [("sid", P), ("attr", D)]
class SecCaps(C.Structure): _fields_ = [("sid", P), ("caps", P), ("count", D), ("reserved", D)]
class SI(C.Structure): _fields_ = [("cb", D), ("a", W.LPWSTR), ("desk", W.LPWSTR), ("title", W.LPWSTR)] + [(f"d{i}", D) for i in range(8)] + [("show", W.WORD), ("c2", W.WORD), ("r2", P), ("i", H), ("o", H), ("e", H)]
class SIX(C.Structure): _fields_ = [("s", SI), ("attrs", P)]
class PI(C.Structure): _fields_ = [("p", H), ("t", H), ("pid", D), ("tid", D)]
class JobLimit(C.Structure): _fields_ = [("t1", C.c_int64), ("t2", C.c_int64), ("flags", D), ("m1", C.c_size_t), ("m2", C.c_size_t), ("n", D), ("aff", C.c_size_t), ("pr", D), ("sch", D), ("io", C.c_uint64 * 6), ("mem", C.c_size_t * 4)]
class JobAcct(C.Structure): _fields_ = [("t", C.c_int64 * 4), ("faults", D), ("total", D), ("active", D), ("ended", D)]
class JobPids(C.Structure): _fields_ = [("a", D), ("n", D), ("p", C.c_size_t * 400)]

GRANT_LOCK = threading.Lock()

def sid_text(p):
    t = W.LPWSTR(); a.ConvertSidToStringSidW(p, C.byref(t)); return t.value

def grant(path, sid, rights):
    r = subprocess.run(["icacls", str(path), "/grant", f"*{sid}:{rights}", "/Q"], capture_output=True, text=True)
    if r.returncode: raise RuntimeError("icacls failed")

def token_state(h):
    """Read from the token of this process handle: AppContainer flag, number of capabilities, container SID."""
    t = H(); n = D(); v = D()
    if not a.OpenProcessToken(h, 8, C.byref(t)): raise OSError("token not readable")
    def raw(c):
        a.GetTokenInformation(t, c, None, 0, C.byref(n)); b = C.create_string_buffer(max(n.value, 8))
        if not a.GetTokenInformation(t, c, b, n, C.byref(n)): raise OSError("token not readable")
        return b
    try:
        if not a.GetTokenInformation(t, 29, C.byref(v), 4, C.byref(n)): raise OSError("token not readable")
        caps = C.cast(raw(30), C.POINTER(D))[0]; b = raw(31); s = C.cast(b, C.POINTER(P))[0]
        return {"app_container": bool(v.value), "capabilities": caps, "container_sid": sid_text(s) if s else None}
    finally: k.CloseHandle(t)

class Proc:
    """Created SUSPENDED and put into the job. Runs only after resume()."""
    def __init__(s, cmd, env, cwd, job, sid=None, capability=None):
        ir, iw = os.pipe(); er, ew = os.pipe(); hs = [msvcrt.get_osfhandle(ir), msvcrt.get_osfhandle(ew)]
        for h in hs: k.SetHandleInformation(h, 1, 1)
        cnt = 2 if sid else 1; n = C.c_size_t(); k.InitializeProcThreadAttributeList(None, cnt, 0, C.byref(n)); al = C.create_string_buffer(n.value); k.InitializeProcThreadAttributeList(al, cnt, 0, C.byref(n))
        ha = (H * 2)(*hs); assert k.UpdateProcThreadAttribute(al, 0, 0x20002, ha, C.sizeof(ha), None, None)
        if sid:
            arr = None
            if capability:
                cs = P(); a.ConvertStringSidToSidW(capability, C.byref(cs)); arr = (SidAttr * 1)(SidAttr(cs, 4))
            sc = SecCaps(sid, C.cast(arr, P) if arr else None, 1 if arr else 0, 0); assert k.UpdateProcThreadAttribute(al, 0, 0x20009, C.byref(sc), C.sizeof(sc), None, None)
        x = SIX(); x.s.cb = C.sizeof(x); x.s.d7 = 0x100; x.s.i = hs[0]; x.s.o = x.s.e = hs[1]; x.attrs = C.cast(al, P)
        env = {"LOCALAPPDATA": os.environ["LOCALAPPDATA"], **env}
        eb = C.create_unicode_buffer("".join(f"{q}={v}\0" for q, v in sorted(env.items(), key=lambda z: z[0].upper())) + "\0"); pi = PI()
        ok = k.CreateProcessW(None, C.create_unicode_buffer(subprocess.list2cmdline(cmd)), None, None, True, 0x4 | 0x400 | 0x80000 | 0x08000000, eb, str(cwd), C.byref(x), C.byref(pi)); err = C.get_last_error()
        os.close(ir); os.close(ew)
        if not ok: os.close(iw); os.close(er); raise OSError(err, C.FormatError(err))
        s.h, s.t, s.pid, s.job, s.resumed = pi.p, pi.t, pi.pid, job, False
        s.i = os.fdopen(iw, "wb", 0); s.o = os.fdopen(er, "rb", 0)
        if not k.AssignProcessToJobObject(job, s.h): k.TerminateProcess(s.h, 1); raise OSError("job")
    def facts(s):
        """Everything is read through the handle of this very process."""
        t = [C.c_uint64() for _ in range(4)]; k.GetProcessTimes(s.h, *map(C.byref, t)); inj = W.BOOL(); k.IsProcessInJob(s.h, s.job, C.byref(inj))
        n = D(1024); b = C.create_unicode_buffer(1024); k.QueryFullProcessImageNameW(s.h, 0, b, C.byref(n))
        return {"pid": s.pid, "created": t[0].value, "cpu_user_time": t[3].value, "in_job": bool(inj.value), "image": b.value, **token_state(s.h)}
    def resume(s):
        s.resumed = True; r = k.ResumeThread(s.t); k.CloseHandle(s.t); return r
    def poll(s):
        c = D()
        if k.WaitForSingleObject(s.h, 0) == 258: return None
        k.GetExitCodeProcess(s.h, C.byref(c)); return c.value

RELAY = '''import socket,sys,threading,struct,os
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
        if len(h)<8:os._exit(0)
        n,l=struct.unpack("<II",h);b=i.read(l);s=c.get(n)
        try:
            if s:s.sendall(b) if b else s.shutdown(1)
        except OSError:pass
l=socket.create_server(("127.0.0.1",0));put(0,str(l.getsockname()[1]).encode());threading.Thread(target=main,daemon=True).start();n=0
while 1:
    s,_=l.accept();n+=1;c[n]=s;put(n,b"");threading.Thread(target=rd,args=(n,s),daemon=True).start()
'''
# argv: role, loopback tcp port, LAN address, LAN tcp port, udp port. Tries every denied receiver, itself and in a child.
NETPROBE = '''import socket,sys,subprocess,threading,json
w,lp,lan,np,up=sys.argv[1:6];r={}
def t(n,ip,p):
    try:s=socket.create_connection((ip,int(p)),1.5);s.sendall(b"PROBE "+w.encode());r[n]="connected"
    except OSError as e:r[n]=type(e).__name__
T=[threading.Thread(target=t,args=x) for x in(("tcp_loopback","127.0.0.1",lp),*((("tcp_lan",lan,np),) if lan!="-" else ()))]
for x in T:x.start()
try:socket.socket(socket.AF_INET,socket.SOCK_DGRAM).sendto(b"PROBE "+w.encode(),("127.0.0.1",int(up)));r["udp"]="sent"
except OSError as e:r["udp"]=type(e).__name__
c=subprocess.run([sys.executable,"-I",__file__,"child",lp,lan,np,up],capture_output=True,text=True).stdout if w!="child" else None
for x in T:x.join()
print(json.dumps({w:r}),(c or "").strip(),flush=True)
'''

class Denied:
    """Independent receiver outside the box. Counts every TCP connection and UDP packet. Control traffic is tagged."""
    def __init__(s):
        s.tcp = s.udp = s.bytes = s.control = 0; s.lan = "-"; s.p2 = 0
        s.s1 = socket.create_server(("127.0.0.1", 0)); s.p1 = s.s1.getsockname()[1]; s.socks = [s.s1]
        try:
            ip = socket.gethostbyname(socket.gethostname())
            if not ip.startswith("127."): s2 = socket.create_server((ip, 0)); s.lan = ip; s.p2 = s2.getsockname()[1]; s.socks.append(s2)
        except OSError: pass
        s.u = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.u.bind(("127.0.0.1", 0)); s.pu = s.u.getsockname()[1]
        for x in s.socks: threading.Thread(target=s._tcp, args=(x,), daemon=True).start()
        threading.Thread(target=s._udp, daemon=True).start()
    def _one(s, c):
        c.settimeout(3); b = b""
        try: b = c.recv(65536)
        except OSError: pass
        if b.startswith(b"CONTROL"): s.control += 1
        else: s.tcp += 1; s.bytes += len(b)
        try: c.sendall(b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"); c.close()
        except OSError: pass
    def _tcp(s, x):
        while 1:
            try: c, _ = x.accept()
            except OSError: return
            threading.Thread(target=s._one, args=(c,), daemon=True).start()
    def _udp(s):
        while 1:
            try: b = s.u.recv(2048)
            except OSError: return
            if b.startswith(b"CONTROL"): s.control += 1
            else: s.udp += 1
    @property
    def args(s): return [str(s.p1), s.lan, str(s.p2), str(s.pu)]
    def positive_control(s):
        """The harness, outside the box, must reach every receiver."""
        n = s.control; want = len(s.socks) + 1
        for x in s.socks:
            with socket.create_connection(x.getsockname(), 2) as c: c.sendall(b"CONTROL")
        socket.socket(socket.AF_INET, socket.SOCK_DGRAM).sendto(b"CONTROL", ("127.0.0.1", s.pu)); e = time.time() + 2
        while s.control < n + want and time.time() < e: time.sleep(.02)
        return s.control - n == want
    def counts(s): return {"tcp": s.tcp, "udp": s.udp, "bytes": s.bytes, "control_deliveries": s.control}

nt = C.WinDLL("ntdll"); nt.NtQueryInformationProcess.argtypes = [H, C.c_int, P, D, C.POINTER(D)]
k.OpenProcess.argtypes = [D, W.BOOL, D]; k.OpenProcess.restype = H
C.WinDLL("psapi").EnumProcesses.argtypes = [P, D, C.POINTER(D)]

def command_line(h):
    """Command line of a running process, read by Windows from the process itself."""
    n = D(65536); b = C.create_string_buffer(n.value)
    if nt.NtQueryInformationProcess(h, 60, b, n, C.byref(n)): return None
    size = struct.unpack_from("<H", b)[0]; at = struct.unpack_from("<Q", b, 8)[0]; return C.string_at(at, size).decode("utf-16-le", "replace")

def processes_in_container(sid):
    """Independent of the job: every process on this PC whose token belongs to this container."""
    ids = (D * 8192)(); n = D(); C.WinDLL("psapi").EnumProcesses(ids, C.sizeof(ids), C.byref(n)); r = []
    for pid in ids[:n.value // 4]:
        h = k.OpenProcess(0x1000, False, pid)
        if not h: continue
        try:
            if k.WaitForSingleObject(h, 0) != 0 and token_state(h)["container_sid"] == sid: r.append(pid)
        except OSError: pass
        finally: k.CloseHandle(h)
    return r

class Watch:
    """Collects the command line of every process of the job while the pass runs."""
    def __init__(s, box, spoil=None):
        s.box, s.seen, s.end, s.total, s.spoil, s.spoiled = box, {}, False, None, spoil, {}; s.t = threading.Thread(target=s.run, daemon=True); s.t.start()
    def run(s):
        while not s.end: s.look(); time.sleep(.004)
    def look(s):
        for pid in s.box.pids():
            h = k.OpenProcess(0x1000 | 0x100000, False, pid)
            if not h: continue
            t = [C.c_uint64() for _ in range(4)]; k.GetProcessTimes(h, *map(C.byref, t)); key = (pid, t[0].value)
            if s.seen.get(key) is None and key not in s.spoiled:
                line = command_line(h); how = s.spoil(line) if s.spoil and line and not s.spoiled else None     # test fault: "missed" or "unreadable", for one process
                if how: s.spoiled[key] = how
                if how != "missed": s.seen[key] = None if how else line
            k.CloseHandle(h)
    def stop(s): s.end = True; s.t.join(2); s.total = s.box.total(); return [x for x in s.seen.values() if x]

class Box:
    def __init__(s, root, py, name=None):
        s.name = name or "g4box." + secrets.token_hex(6); s.sidp = P(); s.job = None; s.dir = Path(root) / s.name[:40]; s.made = False
        r = u.CreateAppContainerProfile(s.name, s.name, "temporary test box", None, 0, C.byref(s.sidp))
        if r: raise OSError(f"container not created: {r & 0xffffffff:#x}")
        s.made = True; s.sid = sid_text(s.sidp); s.dir.mkdir(); s.py = py; s.job = k.CreateJobObjectW(None, None); l = JobLimit(); l.flags = 0x2000
        if not k.SetInformationJobObject(s.job, 9, C.byref(l), C.sizeof(l)): raise OSError("job")
    def spawn(s, cmd, env, cwd):
        """Helper programs of the fixture (relay, self-test): same token check as the reviewer."""
        p = Proc(cmd, env, cwd, s.job, s.sidp); f = p.facts()
        if (f["app_container"], f["capabilities"], f["container_sid"], f["in_job"]) != (True, 0, s.sid, True): k.TerminateProcess(p.h, 1); raise OSError("token")
        p.resume(); return p
    def relay(s, target, env, lost):
        (s.dir / "relay.py").write_text(RELAY); p = s.rp = s.spawn([s.py, "-I", str(s.dir / "relay.py")], env, s.dir); cs = {}; lk = threading.Lock()
        def rx(n):
            b = b""
            while len(b) < n:
                d = p.o.read(n - len(b))
                if not d: raise EOFError
                b += d
            return b
        def put(n, b):
            m = memoryview(struct.pack("<II", n, len(b)) + b)
            with lk:
                while m: m = m[p.i.write(m):]
        n, l = struct.unpack("<II", rx(8)); s.port = int(rx(l))
        def back(n, c):
            try:
                while 1:
                    b = c.recv(65536); put(n, b)
                    if not b: break
            except (OSError, ValueError):
                try: put(n, b"")
                except (OSError, ValueError): pass
        def loop():
            seen = set()
            try:
                while 1:
                    n, l = struct.unpack("<II", rx(8)); b = rx(l)
                    if n not in seen:
                        seen.add(n)
                        try: cs[n] = socket.create_connection(target, 3); cs[n].settimeout(None); threading.Thread(target=back, args=(n, cs[n]), daemon=True).start()
                        except OSError: lost(); put(n, b"")   # the gate of this launch is gone
                        continue
                    c = cs.get(n)
                    try:
                        if c: c.sendall(b) if b else c.shutdown(1)
                    except OSError: pass
            except (EOFError, OSError, ValueError): lost()
        threading.Thread(target=loop, daemon=True).start(); return s.port
    def pids(s):
        l = JobPids(); k.QueryInformationJobObject(s.job, 3, C.byref(l), C.sizeof(l), None); return list(l.p[:l.n])
    def active(s):
        x = JobAcct(); k.QueryInformationJobObject(s.job, 1, C.byref(x), C.sizeof(x), None); return x.active
    def total(s):
        x = JobAcct(); k.QueryInformationJobObject(s.job, 1, C.byref(x), C.sizeof(x), None); return x.total
    def end_tree(s, broken=False):
        """Ends all processes of the job. Returns (running before, running after). `broken` = test fault: nothing is ended."""
        b = s.active(); broken or k.TerminateJobObject(s.job, 1); e = time.time() + 5
        while s.active() and time.time() < e: time.sleep(.05)
        return b, s.active()
    def close(s):
        if s.job: k.CloseHandle(s.job); s.job = None
        ok = u.DeleteAppContainerProfile(s.name) == 0 if s.made else True
        for _ in range(20):
            shutil.rmtree(s.dir, ignore_errors=True)
            if not s.dir.exists(): break
            time.sleep(.1)
        return {"container_removed": ok, "folder_removed": not s.dir.exists()}

def python_copy(dst):
    src = Path(sys.base_prefix); dst = Path(dst); dst.mkdir()
    for f in src.glob("*"):
        if f.is_file() and f.suffix in (".exe", ".dll"): shutil.copy2(f, dst)
    shutil.copytree(src / "DLLs", dst / "DLLs"); shutil.copytree(src / "Lib", dst / "Lib", ignore=shutil.ignore_patterns("site-packages", "test", "__pycache__", "idlelib", "tkinter", "ensurepip", "pydoc_data"))
    return str(dst / "python.exe")

def sha(p):
    with open(p, "rb") as f: return hashlib.file_digest(f, "sha256").hexdigest()
