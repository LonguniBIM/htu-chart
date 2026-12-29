"""Start a program in an AppContainer without any capability (no network), suspended, in a kill-on-close job. No admin, no profile created."""
import ctypes as C,ctypes.wintypes as W,subprocess,os,msvcrt,sys
k=C.WinDLL("kernel32",use_last_error=True);u=C.WinDLL("userenv");a=C.WinDLL("advapi32",use_last_error=True)
class SC(C.Structure):_fields_=[("sid",C.c_void_p),("caps",C.c_void_p),("n",W.DWORD),("r",W.DWORD)]
class SI(C.Structure):_fields_=[("cb",W.DWORD),("a",W.LPWSTR),("desk",W.LPWSTR),("t",W.LPWSTR)]+[(f"d{i}",W.DWORD) for i in range(8)]+[("sw",W.WORD),("c2",W.WORD),("r2",C.c_void_p),("i",W.HANDLE),("o",W.HANDLE),("e",W.HANDLE)]
class SIX(C.Structure):_fields_=[("s",SI),("al",C.c_void_p)]
class PI(C.Structure):_fields_=[("p",W.HANDLE),("t",W.HANDLE),("pid",W.DWORD),("tid",W.DWORD)]
def sid(name):
    s=C.c_void_p();r=u.DeriveAppContainerSidFromAppContainerName(name,C.byref(s));assert r==0,hex(r&0xffffffff);t=W.LPWSTR();a.ConvertSidToStringSidW(s,C.byref(t));return s,t.value
def grant(path,sidstr,rights="(OI)(CI)(RX)"):
    r=subprocess.run(["icacls",str(path),"/grant",f"*{sidstr}:{rights}","/Q"],capture_output=True,text=True);assert r.returncode==0,r.stdout+r.stderr
for f,at in(("InitializeProcThreadAttributeList",[C.c_void_p,W.DWORD,W.DWORD,C.POINTER(C.c_size_t)]),("UpdateProcThreadAttribute",[C.c_void_p,W.DWORD,C.c_size_t,C.c_void_p,C.c_size_t,C.c_void_p,C.c_void_p]),("SetHandleInformation",[W.HANDLE,W.DWORD,W.DWORD]),("AssignProcessToJobObject",[W.HANDLE,W.HANDLE]),("ResumeThread",[W.HANDLE]),("WaitForSingleObject",[W.HANDLE,W.DWORD]),("GetExitCodeProcess",[W.HANDLE,C.POINTER(W.DWORD)]),("TerminateJobObject",[W.HANDLE,W.UINT]),("CloseHandle",[W.HANDLE])):getattr(k,f).argtypes=at
class Proc:
    def __init__(s,cmd,sidp,env,cwd,job=None,check=None):
        env=dict({"LOCALAPPDATA":os.environ["LOCALAPPDATA"]},**env)
        ir,iw=os.pipe();er,ew=os.pipe();hs=[msvcrt.get_osfhandle(ir),msvcrt.get_osfhandle(ew)]
        for h in hs:k.SetHandleInformation(h,1,1)
        n=C.c_size_t();k.InitializeProcThreadAttributeList(None,2,0,C.byref(n));al=C.create_string_buffer(n.value);k.InitializeProcThreadAttributeList(al,2,0,C.byref(n))
        sc=SC(sidp,None,0,0);ha=(W.HANDLE*2)(*hs)
        assert k.UpdateProcThreadAttribute(al,0,0x20009,C.byref(sc),C.sizeof(sc),None,None);assert k.UpdateProcThreadAttribute(al,0,0x20002,ha,C.sizeof(ha),None,None)
        x=SIX();x.s.cb=C.sizeof(x);x.s.d7=0x100;x.s.i=hs[0];x.s.o=x.s.e=hs[1];x.al=C.cast(al,C.c_void_p)
        eb=C.create_unicode_buffer("".join(f"{a}={b}\0" for a,b in sorted(env.items(),key=lambda z:z[0].upper()))+"\0");pi=PI()
        ok=k.CreateProcessW(None,C.create_unicode_buffer(subprocess.list2cmdline(cmd)),None,None,True,0x4|0x400|0x80000|0x08000000,eb,str(cwd),C.byref(x),C.byref(pi));err=C.get_last_error()
        os.close(ir);os.close(ew)
        if not ok:os.close(iw);os.close(er);raise OSError(err,C.FormatError(err))
        s.h,s.pid,s.job=pi.p,pi.pid,job;s.i=os.fdopen(iw,"wb",0);s.o=os.fdopen(er,"rb",0)
        if job and not k.AssignProcessToJobObject(job,pi.p):k.TerminateProcess(pi.p,1);raise OSError("job")
        if check and not check(pi.p):k.TerminateProcess(W.HANDLE(pi.p),1);raise OSError("box check failed")
        k.ResumeThread(pi.t);k.CloseHandle(pi.t)
    def poll(s):
        c=W.DWORD();k.GetExitCodeProcess(s.h,C.byref(c));return None if k.WaitForSingleObject(s.h,0)==258 else c.value
    def kill(s):
        if s.job:k.TerminateJobObject(s.job,1)
        else:k.TerminateProcess(W.HANDLE(s.h),1)
def token_state(h):
    """(is AppContainer, number of capabilities, SID) read from the process token"""
    t=W.HANDLE();a.OpenProcessToken(W.HANDLE(h),8,C.byref(t));v=W.DWORD();n=W.DWORD();a.GetTokenInformation(t,29,C.byref(v),4,C.byref(n))
    a.GetTokenInformation(t,30,None,0,C.byref(n));b=C.create_string_buffer(n.value);a.GetTokenInformation(t,30,b,n,C.byref(n));cap=C.cast(b,C.POINTER(W.DWORD))[0]
    a.GetTokenInformation(t,31,None,0,C.byref(n));b=C.create_string_buffer(n.value);a.GetTokenInformation(t,31,b,n,C.byref(n));s=W.LPWSTR();sp=C.cast(b,C.POINTER(C.c_void_p))[0]
    if sp:a.ConvertSidToStringSidW(C.c_void_p(sp),C.byref(s))
    k.CloseHandle(t);return bool(v.value),cap,s.value
def profile(name):
    s=C.c_void_p();r=u.CreateAppContainerProfile(name,name,"temporary test box",None,0,C.byref(s));assert r==0,hex(r&0xffffffff);t=W.LPWSTR();a.ConvertSidToStringSidW(s,C.byref(t));return s,t.value
def drop(name):return u.DeleteAppContainerProfile(name)
def python_copy(dst):
    import shutil
    from pathlib import Path
    src=Path(sys.base_prefix);dst=Path(dst);dst.mkdir()
    for f in src.glob("*"):
        if f.is_file() and f.suffix in(".exe",".dll"):shutil.copy2(f,dst)
    shutil.copytree(src/"DLLs",dst/"DLLs");shutil.copytree(src/"Lib",dst/"Lib",ignore=shutil.ignore_patterns("site-packages","test","__pycache__","idlelib","tkinter","ensurepip"))
    return str(dst/"python.exe")
