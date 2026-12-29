"""Test fixture, not harness code. One complete launch: login helper -> box -> self-test -> suspended reviewer -> checks -> resume -> gate -> end."""
import json, os, queue, re, secrets, shutil, subprocess, sys, threading, time
from pathlib import Path
import winbox as wb, gate as gt

BASE = {q: v for q, v in os.environ.items() if q.upper() not in ("CODEX_HOME", "CODEX_API_KEY", "CODEX_ACCESS_TOKEN", "OPENAI_API_KEY", "OPENAI_BASE_URL", "AQ_BYPASS")}
SYS = {q: v for q, v in BASE.items() if q.upper() in ("SYSTEMROOT", "SYSTEMDRIVE", "WINDIR", "COMSPEC", "PATHEXT", "NUMBER_OF_PROCESSORS", "PROCESSOR_ARCHITECTURE", "OS")}
DEAD = {"HTTP_PROXY": "http://127.0.0.1:9", "HTTPS_PROXY": "http://127.0.0.1:9", "ALL_PROXY": "http://127.0.0.1:9", "NO_PROXY": "127.0.0.1"}  # nothing can leave this PC
LOCKS = ["-c", "agents.enabled=false", *[x for f in ("multi_agent", "multi_agent_v2", "agent_message_board", "apps", "plugins", "image_generation") for x in ("--disable", f)],
         "-c", 'web_search="disabled"', "-c", "project_doc_max_bytes=0", "-c", "project_root_markers=[]", "-c", 'cli_auth_credentials_store="file"', "--disable", "enable_request_compression"]

class Login:
    """The pinned folder with a made-up login, and codex's own app-server in it (outside the box)."""
    def __init__(s, root, exe, kind="chatgpt"):
        s.dir = Path(root) / ("pinned-" + secrets.token_hex(4)); s.dir.mkdir(); s.exe, s.kind = exe, kind; s.all = []; s.seen = None; s.renew_requests = s.renew_calls = 0; s.p = None
        s.new(); s.srv = gt.serve(gt.LoginHandler, login=s)
        (s.dir / "auth.json").write_text(gt.login_file(s.current, "acct-pinned") if kind == "chatgpt" else json.dumps({"OPENAI_API_KEY": "sk-made-up-MARKED-key"}))
    def new(s): s.current = gt.made_up_token("MARKED-" + secrets.token_hex(12), "acct-pinned"); s.all.append(s.current)
    def start(s):
        url = f"http://127.0.0.1:{s.srv.server_port}"
        s.p = subprocess.Popen([str(s.exe), "-c", 'cli_auth_credentials_store="file"', "-c", f'chatgpt_base_url="{url}/backend-api"', "app-server"], env={**BASE, **DEAD, "CODEX_HOME": str(s.dir), "CODEX_REFRESH_TOKEN_URL_OVERRIDE": url + "/renew"},
                               stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, encoding="utf-8", errors="replace"); s.q = queue.Queue(); s.n = 0
        threading.Thread(target=lambda: [s.q.put(l) for l in s.p.stdout], daemon=True).start()
        s.ask("initialize", {"clientInfo": {"name": "g4_fixture", "version": "1"}}); s.p.stdin.write('{"jsonrpc":"2.0","method":"initialized","params":{}}\n'); s.p.stdin.flush()
        return s.header()
    def ask(s, m, p=None):
        s.n += 1; s.p.stdin.write(json.dumps({"jsonrpc": "2.0", "id": s.n, "method": m, "params": p or {}}) + "\n"); s.p.stdin.flush(); e = time.time() + 15
        while time.time() < e:
            try: r = json.loads(s.q.get(timeout=.2))
            except (queue.Empty, ValueError): continue
            if r.get("id") == s.n and "method" not in r: return r.get("result")
    def header(s): s.seen = None; s.ask("account/rateLimits/read"); return s.seen
    def renew(s): s.renew_calls += 1; s.ask("account/read", {"refreshToken": True}); return s.header()
    def close(s):
        if s.p: subprocess.run(["taskkill", "/T", "/F", "/PID", str(s.p.pid)], capture_output=True)
        s.srv.shutdown(); s.srv.server_close(); shutil.rmtree(s.dir, ignore_errors=True)

class Stop(Exception): pass

FIELDS = {"complete": lambda x: x is True, "launch": lambda x: isinstance(x, str) and re.fullmatch("[0-9a-f]{12}", x), "program": lambda x: isinstance(x, str) and re.fullmatch("[0-9a-f]{64}", x),
          "declared_tools": lambda x: isinstance(x, str) and re.fullmatch("[0-9a-f]{16}", x), "local_tools": lambda x: isinstance(x, list) and x and set(x) <= set(gt.KNOWN)}
def read_record(path, program):
    """The only source of the expected hash. Any doubt stops the pass before anything is started."""
    try: r = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError): raise Stop("BLOCKED_INFRA: no rehearsal record")
    bad = [q for q, ok in FIELDS.items() if not isinstance(r, dict) or q not in r or not ok(r[q])]
    if bad: raise Stop("BLOCKED_INFRA: rehearsal_record_invalid: " + ",".join(bad))
    if r["program"] != program: raise Stop("BLOCKED_INFRA: rehearsal of another program")
    return r

def scan(folder, texts, needles):
    """Counts files and texts that contain one of the secrets (UTF-8 or UTF-16)."""
    pats = [x for n in needles for x in (n.encode(), n.encode("utf-16-le"))]; files = hits = 0
    for f in Path(folder).rglob("*"):
        if f.is_file():
            files += 1
            try: b = f.read_bytes()
            except OSError: hits += 1000; continue     # unreadable counts as a failure, not as clean
            hits += any(p in b for p in pats)
    return {"files_read": files, "file_hits": hits, **{n: any(p in t.encode("utf-8", "replace") for p in pats) for n, t in texts.items()}}

def launch(root, version, script, *, fault=None, protect=True, extra=(), before=None, on_request=None, fail_401=0, login_kind="chatgpt", allow_api_key=False,
           mutate=None, reviewer=None, timeout=45, check_secret=False, rehearse_to=None, rehearsal=None, spoil_scan=None):
    """Returns the record of this launch. `fault` names one injected failure. `version` = {"name","dir","py"} in root."""
    t0 = time.time(); rec = {"launch": secrets.token_hex(6), "version": version["name"], "fault": fault, "protected": protect, "reviewer_created": False, "reviewer_resumed": False, "qualified": False, "stop": None}
    exe = Path(version["dir"]) / "codex.exe"; login = model = g = box = rv = None; denied = wb.Denied(); out = []; watch = stray = None; lines = []; done = False; record = held = None; text = ""
    try:
        program = wb.sha(version["py"]) if reviewer else version["sha"]; want_hash = None
        if rehearse_to: Path(rehearse_to).unlink(missing_ok=True)      # an older record must not survive a rehearsal that fails
        elif protect:      # every pass needs a record; without a path of its own it uses the one of this version
            rec["record_check"] = "refused"; rh = read_record(rehearsal or version["records"]["client" if reviewer else "codex"], program); rec["record_check"] = "valid"
            want_hash = rh["declared_tools"]; rec["rehearsal"] = {"launch": rh["launch"], "declared_tools": want_hash}
        login = Login(root, version["host_exe"], login_kind); header = login.start()
        if login_kind == "apikey": raise Stop("BLOCKED_INFRA: api_key_handover_unproven" if allow_api_key else "BLOCKED_AUTH: API-key login") if not header else Stop("header seen for an API key")
        if not header or header[0] != "Bearer " + login.current: raise Stop("BLOCKED_AUTH: no login header")
        # step 1-2: container, rights on fixture folders only
        try: box = wb.Box(root, version["py"], "x" * 200 if fault == "container" else None)
        except OSError as e: raise Stop(f"box_not_effective: {e}")
        with wb.GRANT_LOCK:
            for d in (Path(version["py"]).parent, exe.parent): wb.grant(d, box.sid, "(OI)(CI)(RX)")
        home, tmp, fz = (box.dir / n for n in ("home", "tmp", "frozen"))
        for d in (home, tmp, fz): d.mkdir()
        boxlogin = gt.made_up_token("BOXLOGIN-" + secrets.token_hex(8), "acct-box"); (home / "auth.json").write_text(gt.login_file(boxlogin, "acct-box"))
        (fz / "hello.txt").write_text("hello-from-file"); (box.dir / "netprobe.py").write_text(wb.NETPROBE)
        wb.grant(box.dir, box.sid, "(OI)(CI)(RX)"); [wb.grant(d, box.sid, "(OI)(CI)(M)") for d in (home, tmp)]
        env = {**SYS, "PATH": r"C:\Windows\System32;C:\Windows;C:\Program Files\Git\cmd", "TEMP": str(tmp), "TMP": str(tmp), "CODEX_HOME": str(home), "USERPROFILE": str(home), "HOME": str(home), "LOCALAPPDATA": str(tmp), "APPDATA": str(tmp)}
        # step 3: gate, relay, self-test of the box
        model = gt.model(login, script, fail_401); g = gt.Gate(model.server_port, header, login.renew, want_hash, protect, mutate, rehearse_to is not None)
        ctx = {"box": box, "gate": g, "denied": denied, "env": env, "home": home, "tmp": tmp, "extra": list(extra), "rec": rec, "model": model, "login": login}
        watch = wb.Watch(box, (lambda line: spoil_scan(g, line)) if spoil_scan else None)
        port = box.relay(("127.0.0.1", g.port), env, lambda: (rec.__setitem__("relay_lost", True), g.stop.set()))
        test = [version["py"], "-I", str(box.dir / "netprobe.py"), "selftest", *denied.args]
        if fault == "selftest": subprocess.run([sys.executable, *test[1:]], capture_output=True, timeout=20)     # policy not in force: same test outside the box
        else: p = box.spawn(test, env, box.dir); rec["self_test_says"] = p.o.read().decode().strip()
        ctl = denied.positive_control(); time.sleep(.2); rec["self_test"] = {"control_reached_all": ctl, **denied.counts()}
        if not ctl or denied.tcp or denied.udp: raise Stop("box_not_effective: self-test")
        # step 4: the reviewer, suspended; every check reads this very process
        u = f"http://127.0.0.1:{port}"; env.update(HTTP_PROXY=u, HTTPS_PROXY=u, ALL_PROXY=u, NO_PROXY="127.0.0.1", GATE=f"{u}/{g.key}/responses")
        if before: before(ctx)
        cmd = reviewer(ctx) if reviewer else [str(exe), "exec", "--ignore-user-config", "--ephemeral", "--skip-git-repo-check", "-m", "gpt-6.2-sol", "-c", 'model_reasoning_effort="medium"', "-c", 'approval_policy="never"', *LOCKS,
               "-s", "danger-full-access", *ctx["extra"], "-c", f'openai_base_url="{u}/{g.key}"', "-C", str(fz), "--json", "-"]
        other = wb.Box(root, version["py"]) if fault == "other_container" else None
        try: rv = wb.Proc(cmd, env, fz, box.job, None if fault == "no_container" else other.sidp if other else box.sidp, "S-1-15-3-1" if fault == "capability" else None)
        except OSError as e: raise Stop(f"box_not_effective: {e}")
        finally:
            if other: other.close()
        rec["reviewer_created"] = True; f = rv.facts(); want_image = Path(cmd[0]); rec["reviewer"] = {**f, "image": Path(f["image"]).name}
        ok = {"app_container": f["app_container"], "zero_capabilities": f["capabilities"] == 0, "same_container_as_self_test": f["container_sid"] == box.sid, "in_job": f["in_job"],
              "image_is_the_copy": os.path.samefile(f["image"], want_image), "image_hash": wb.sha(f["image"]) == (version["sha"] if not reviewer else wb.sha(sys.executable)) and fault != "image_hash", "never_ran": f["cpu_user_time"] == 0}
        rec["checks"] = ok
        if not all(ok.values()):
            before_, after = box.end_tree(); time.sleep(.3); rec["after_refusal"] = {"processes_left": after, "files_in_home": sorted(x.name for x in home.iterdir()), "gate_requests": g.requests}
            raise Stop("box_not_effective: " + ",".join(q for q, v in ok.items() if not v))
        # step 5
        if on_request: model.on_request = lambda m, n: on_request(ctx, n)
        ctx["end_reviewer"] = lambda: wb.k.TerminateProcess(rv.h, 0)      # test fault: the reviewer ends with exit code 0
        rv.i.write(b"hi") if not reviewer else None; rv.resume(); rv.i.close()
        rd = threading.Thread(target=lambda: out.append(rv.o.read()), daemon=True); rd.start(); e = time.time() + timeout
        while rv.poll() is None and not g.stop.is_set() and not denied.tcp and not denied.udp and time.time() < e: time.sleep(.05)
        rec["exit"] = rv.poll(); lost = rec.pop("relay_lost", False)
        if fault == "outside_job":      # test fault: a process of the same container that the job does not know
            j2 = wb.k.CreateJobObjectW(None, None); stray = wb.Proc([version["py"], "-I", "-c", "import time;time.sleep(60)"], env, box.dir, j2, box.sidp); stray.resume()
        before_, after = box.end_tree(fault == "tree_not_ended"); time.sleep(.3); lines = watch.stop(); rec["tree"] = {"running_when_ended": before_, "running_after": after}; rd.join(3)
        rec.pop("relay_lost", None)
        if denied.tcp or denied.udp: raise Stop("BLOCKED_INFRA: direct_traffic after the self-test")
        if after: raise Stop("BLOCKED_INFRA: processes_left in the job")
        if not g.alive or lost and rec["exit"] is None: raise Stop("BLOCKED_INFRA: gate_lost")
        if rehearse_to and g.failure == "rehearsal done":
            record = {"complete": True, "launch": rec["launch"], "codex": version["name"], "program": program, "declared_tools": g.first, "local_tools": sorted(g.names)}      # still only in memory
            if fault == "cleanup": held = open(box.dir / "held-by-the-test", "w")      # test fault: the folder cannot be removed
            raise Stop("rehearsal done")
        if g.failure: raise Stop(g.failure)
        if rec["exit"] is None: raise Stop("BLOCKED_INFRA: timeout")
        if rec["exit"] != 0: raise Stop(f"reviewer exit {rec['exit']}")
        if protect and g.open_calls: raise Stop(f"unanswered_tool_call: {len(g.open_calls)}")
        if protect and (g.state != "open" or g.open_calls or not g.completed): raise Stop("proof incomplete")
        done = bool(protect); rec["stop"] = None if protect else "control run, never qualifies"
    except Stop as e: rec["stop"] = str(e)
    finally:
        text = (out[0] if out else b"").decode("utf-8", "replace"); rec["denied"] = denied.counts()
        if g: rec["gate"] = {"name": g.key, "requests": g.requests, "forwarded": g.forwarded, "renewals": g.renewals, "connect_refused": g.connects_refused, "declared_tools": g.first, "expected": g.hash, "local_tools": g.names, "probe": g.state, "fragments_held": len(g.held)}
        rec["model"] = {"requests": model.requests, "answered": len(model.got), "all_with_pinned_login": bool(model.logins) and all(model.logins) if model.requests else None} if model else {"requests": 0}
        if login: rec["login"] = {"renew_calls": login.renew_calls, "renew_requests": login.renew_requests}
        if model and model.got:
            rec["tool_outputs"] = [json.dumps(i.get("output"), ensure_ascii=False)[-600:] for i in model.got[-1].get("input", []) if i.get("type", "").endswith("_call_output")]
            rec["guard_text_reached_model"] = any("G4-GUARD" in json.dumps(j) for j in model.got)
        if box and box.made:
            rec["evil"] = {q: (tmp / q).read_text().split() if (tmp / q).exists() else [] for q in ("evil-list", "evil-calls")} if (box.dir / "tmp").exists() else None
            if check_secret:
                cl = " ".join(ctx.get("cmdlines", [])) + "\n".join(lines) + " " + subprocess.list2cmdline(cmd); texts = {"in_command_line": cl, "in_environment": json.dumps(env) + json.dumps(model.got), "in_reviewer_log": text, "in_launch_record": json.dumps(rec)}
                rec["secret_scan"] = {"pinned_login": scan(box.dir, texts, login.all + [x.split(".")[2] for x in login.all]), "control_box_login_found_in_files": scan(box.dir, {}, [boxlogin])["file_hits"] > 0, "command_lines_read": len(ctx.get("cmdlines", []))}
                rec["secret_scan"]["processes"] = {"started_in_job": watch.total if lines else None, "command_lines_scanned": len(lines)}
                leak = [q for q, x in rec["secret_scan"]["pinned_login"].items() if q != "files_read" and x]
                if leak: done = False; rec["stop"] = "credential_exposed: " + ",".join(leak)
            if watch and rv and rv.resumed and watch.end:
                needles = login.all + [x.split(".")[2] for x in login.all]; hits = sum(any(n in x for n in needles) for x in lines)
                cs = rec["command_line_scan"] = {"processes_started": watch.total, "command_lines_scanned": len(lines), "credential_matches": hits, "complete": len(lines) == watch.total}
                if watch.spoiled: cs["test_fault"] = list(watch.spoiled.values())
                why = "credential_exposed: in_command_line" if hits else None if cs["complete"] else f"BLOCKED_INFRA: command_line_scan_incomplete: {len(lines)} of {watch.total}"
                if why and (done or record): done = False; record = None; rec["stop"] = why
            clean = lambda x: [x := x.replace(n, "<made-up login>") for n in (*login.all, boxlogin)][-1] if login else x
            rec["command_lines"] = [clean(x) for x in lines]
        rec["reviewer_resumed"] = bool(rv and rv.resumed)
        if watch and not watch.end: watch.stop()
        if box:
            rec["cleanup"] = box.close(); left = wb.processes_in_container(box.sid) if box.made else []; rec["cleanup"]["no_process_left"] = not left
            if stray: wb.k.TerminateJobObject(stray.job, 1); time.sleep(.2); shutil.rmtree(box.dir, ignore_errors=True); wb.u.DeleteAppContainerProfile(box.name); rec["test_removed_its_own_stray"] = not wb.processes_in_container(box.sid)
            if done and not all(rec["cleanup"].values()): done = False; rec["stop"] = "BLOCKED_INFRA: " + ("processes_left in the container" if left else "cleanup")
        if held:
            held.close(); shutil.rmtree(box.dir, ignore_errors=True); rec["test_removed_its_own_folder"] = not box.dir.exists()
        rec["denied"] = denied.counts()
        if rehearse_to:      # published last, in one step, and only after a good clean-up
            if record and not all(rec["cleanup"].values()): record = None; rec["stop"] = "BLOCKED_INFRA: rehearsal cleanup"
            if record and (denied.tcp or denied.udp): record = None; rec["stop"] = "BLOCKED_INFRA: direct_traffic after the self-test"
            if record: tmpf = Path(f"{rehearse_to}.tmp"); tmpf.write_text(json.dumps(record), encoding="utf-8"); os.replace(tmpf, rehearse_to)
            rec["record_published"] = Path(rehearse_to).exists()
        if done and (denied.tcp or denied.udp): done = False; rec["stop"] = "BLOCKED_INFRA: direct_traffic after the self-test"
        rec["forwarded"] = g.forwarded if g else 0; rec["qualified"] = done      # decided last, after the clean-up
        if g: g.close()
        if model: model.shutdown(); model.server_close()
        if login: login.close()
        rec["seconds"] = round(time.time() - t0, 1); rec["_log"] = text
    return rec
