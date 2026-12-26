#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""TeamQ Runner v1 验收测试 T1–T5 / T8–T10。

所有测试都在独立临时目录里跑：
    TEAMQ_DB=<tmp>/board.db   GPUQ_ROOT=<tmp>/gpuq
使用真实 daemon 进程 + 真实 Socket RPC + 真实子进程，不触碰生产库和真实 GPU。

运行：
    /usr/bin/python3 -m unittest -v tests/test_teamq_runner_v1.py
"""

import json
import os
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
SRC = os.path.join(ROOT, "src")
TEAMQ = os.path.join(SRC, "teamq.py")
HEALTH = os.path.join(SRC, "teamq_healthcheck.py")
PY = sys.executable or "/usr/bin/python3"
TRUE_BIN = shutil.which("true") or "/usr/bin/true"
PS_BIN = shutil.which("ps") or "/bin/ps"


def create_synthetic_pre_v1_db(db_path):
    """Build a synthetic pre-v1 SQLite board DB (44 terminal history tasks) in-process.

    Avoids committing binary .db fixtures while exercising the exact v0 -> v1
    migration, backup, idempotency, and rollback paths.
    """
    conn = sqlite3.connect(db_path)
    try:
        conn.executescript("""
            PRAGMA user_version = 0;
            CREATE TABLE tasks(
                id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                body TEXT,
                project TEXT,
                scope TEXT,
                agent TEXT,
                state TEXT NOT NULL DEFAULT 'queued',
                priority INTEGER NOT NULL DEFAULT 0,
                attempts INTEGER NOT NULL DEFAULT 0,
                created_at TEXT,
                claimed_at TEXT,
                hb_at TEXT,
                expires_at INTEGER,
                result TEXT,
                proof TEXT,
                by TEXT
            );
            CREATE TABLE leases(
                resource TEXT PRIMARY KEY,
                agent TEXT,
                task_id TEXT,
                note TEXT,
                acquired_at TEXT,
                expires_at INTEGER
            );
            CREATE TABLE events(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts TEXT,
                actor TEXT,
                action TEXT,
                task_id TEXT,
                detail TEXT
            );
        """)
        states = ["done"] * 38 + ["failed"] * 4 + ["cancelled"] * 2
        agents = ["claude", "codex", "opencode", "worker"]
        for idx, st in enumerate(states, start=1):
            tid = "hist%04d" % idx
            agent = agents[idx % len(agents)]
            ts = "2026-01-01 00:%02d:00" % (idx % 60)
            proof = "verified synthetic task #%d" % idx if st == "done" else None
            result = "ok" if st == "done" else ("synthetic %s" % st)
            conn.execute(
                "INSERT INTO tasks(id,title,body,project,scope,agent,state,"
                "priority,attempts,created_at,claimed_at,hb_at,expires_at,result,proof,by) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (tid, "Synthetic historical task #%d" % idx, "seed body", "demo",
                 "path:/tmp/demo-%02d" % idx, agent, st, idx % 3, 1,
                 ts, ts, ts, None, result, proof, "seed"),
            )
            conn.execute(
                "INSERT INTO events(ts,actor,action,task_id,detail) VALUES(?,?,?,?,?)",
                (ts, agent, st, tid, "synthetic seed event"),
            )
        conn.commit()
    finally:
        conn.close()


def wait_until(fn, timeout=10.0, interval=0.1, what="condition"):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = fn()
            if last:
                return last
        except Exception as e:  # noqa: BLE001
            last = e
        time.sleep(interval)
    raise AssertionError("timeout waiting for %s (last=%r)" % (what, last))


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="tqtest-")
        self.db = os.path.join(self.tmp, "board.db")
        create_synthetic_pre_v1_db(self.db)
        self.gpuq = os.path.join(self.tmp, "gpuq")
        for host in ("gpu-a", "gpu-b"):
            for st in ("pending", "running", "done", "failed", "cancelled", "abandoned"):
                os.makedirs(os.path.join(self.gpuq, host, st), exist_ok=True)
        self.sink = os.path.join(self.tmp, "alerts.sink")
        self.env = dict(os.environ)
        self.env.update({
            "TEAMQ_DB": self.db,
            "GPUQ_ROOT": self.gpuq,
            "TEAMQ_ALERT_CMD": "cat >> %s" % self.sink,
            "TEAMQ_ALERT_COOLDOWN_S": "0",
            "WD_NO_PUSH": "1",
        })
        self.proc = None
        self.daemon_log = os.path.join(self.tmp, "daemon.log")
        self.addCleanup(self._cleanup)

    def _cleanup(self):
        self.stop_daemon(kill=True)
        # 兜底：杀掉测试里记录的进程组
        for pgid in getattr(self, "_pgids", []):
            try:
                os.killpg(pgid, signal.SIGKILL)
            except OSError:
                pass
        shutil.rmtree(self.tmp, ignore_errors=True)

    # ---- daemon 控制
    def start_daemon(self, dispatch=False, tick=0.2, wd_tick=0.3, max_agents=2, port=None):
        args = [PY, TEAMQ, "daemon", "--no-http", "--tick-s", str(tick),
                "--wd-tick-s", str(wd_tick), "--max-agents", str(max_agents)]
        if port:
            args = [PY, TEAMQ, "daemon", "--host", "127.0.0.1", "--port", str(port),
                    "--tick-s", str(tick), "--wd-tick-s", str(wd_tick),
                    "--max-agents", str(max_agents)]
        log = open(self.daemon_log, "ab")
        self.proc = subprocess.Popen(args, env=self.env, stdout=log, stderr=log)
        log.close()
        self._last_ping_err = ""

        def _ready():
            if self.proc.poll() is not None:
                try:
                    dlog = open(self.daemon_log, errors="replace").read()
                except OSError:
                    dlog = "<unreadable>"
                raise AssertionError("daemon exited rc=%s:\n%s" % (self.proc.returncode, dlog[-2000:]))
            return self._ping()

        try:
            wait_until(_ready, timeout=15, what="daemon socket")
        except AssertionError as e:
            try:
                dlog = open(self.daemon_log, errors="replace").read()
            except OSError:
                dlog = "<unreadable>"
            raise AssertionError("%s\nping=%s\ndaemon.log:\n%s" % (e, self._last_ping_err, dlog[-2000:]))
        if dispatch:
            self.set_flag("DISPATCH_ENABLED", "1")
        return self.proc

    def _ping(self):
        try:
            r = self.cli("health", "--json", timeout=3)
            if r.returncode == 0:
                return True
            self._last_ping_err = "rc=%s out=%r err=%r" % (r.returncode, r.stdout[-400:], r.stderr[-400:])
            return False
        except Exception as e:  # noqa: BLE001
            self._last_ping_err = repr(e)
            return False

    def stop_daemon(self, kill=False):
        p = self.proc
        if not p or p.poll() is not None:
            return
        try:
            p.send_signal(signal.SIGKILL if kill else signal.SIGTERM)
        except OSError:
            pass
        try:
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait(timeout=5)
        time.sleep(0.2)

    # ---- CLI
    def cli(self, *args, timeout=30, token=None, env=None):
        cmd = [PY, TEAMQ] + [str(x) for x in args]
        if token:
            cmd += ["--token", token]
        e = dict(self.env)
        if env:
            e.update(env)
        return subprocess.run(cmd, env=e, capture_output=True, text=True, timeout=timeout)

    def cli_json(self, *args, **kw):
        r = self.cli(*args, **kw)
        try:
            return r.returncode, json.loads(r.stdout.strip().splitlines()[-1])
        except (ValueError, IndexError):
            return r.returncode, {"_stdout": r.stdout, "_stderr": r.stderr, "_rc": r.returncode}

    def token(self, role="admin"):
        with open(os.path.join(self.tmp, "tokens.json")) as f:
            return json.load(f)[role]

    def set_flag(self, key, value):
        rc, out = self.cli_json("flag", key, "--value", str(value), token=self.token())
        self.assertEqual(rc, 0, out)
        return out

    def add(self, title, **kw):
        args = ["add", title]
        mapping = {
            "mode": "--mode", "assignee": "--assignee", "workdir": "--workdir",
            "prompt_file": "--prompt-file", "verify_cmd": "--verify-cmd",
            "scope": "--scope", "gpu_host": "--gpu-host", "agent_cmd": "--agent-cmd",
            "depends_on": "--depends-on", "max_attempts": "--max-attempts",
            "agent_timeout_s": "--agent-timeout-s", "stall_timeout_s": "--stall-timeout-s",
            "gpu_timeout_s": "--gpu-timeout-s", "verify_timeout_s": "--verify-timeout-s",
            "idempotency_key": "--idempotency-key", "project": "--project",
        }
        for k, v in kw.items():
            if v is not None:
                args += [mapping[k], str(v)]
        r = self.cli(*args, token=self.token())
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        return r.stdout.strip()

    # ---- DB（只读断言）
    def sql(self, query, args=()):
        c = None
        try:
            c = sqlite3.connect("file:%s?mode=ro" % self.db, uri=True)
            c.row_factory = sqlite3.Row
            c.execute("SELECT 1 FROM sqlite_master LIMIT 1")
        except sqlite3.Error:
            if c is not None:
                c.close()
            c = sqlite3.connect(self.db)
            c.row_factory = sqlite3.Row
            c.execute("PRAGMA query_only=ON")
        try:
            return [dict(r) for r in c.execute(query, args)]
        finally:
            c.close()

    def task(self, tid):
        rows = self.sql("SELECT * FROM tasks WHERE id=?", (tid,))
        return rows[0] if rows else None

    def state(self, tid):
        t = self.task(tid)
        return t["state"] if t else None

    def alerts(self):
        return self.sql("SELECT * FROM alerts ORDER BY id")

    def sink_lines(self):
        try:
            with open(self.sink) as f:
                return [x for x in f.read().splitlines() if x.strip()]
        except OSError:
            return []

    def issue_token(self, tid, fencing, assignee="mock"):
        code = ("import sys; sys.path.insert(0, %r); import teamq; "
                "print(teamq.issue_worker_token(%r, %r, %r)[1])" % (SRC, tid, fencing, assignee))
        r = subprocess.run([PY, "-c", code], env=self.env, capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        return r.stdout.strip()

    def rpc(self, cmd, args, token=None, timeout=10):
        s = socket.socket(socket.AF_UNIX)
        s.settimeout(timeout)
        s.connect(os.path.join(self.tmp, "teamq.sock"))
        try:
            s.sendall((json.dumps({"cmd": cmd, "args": args, "token": token}) + "\n").encode())
            buf = b""
            while b"\n" not in buf:
                chunk = s.recv(65536)
                if not chunk:
                    break
                buf += chunk
            return json.loads(buf.decode("utf-8").split("\n", 1)[0])
        finally:
            s.close()

    def mk_script(self, name, body):
        path = os.path.join(self.tmp, name)
        with open(path, "w") as f:
            f.write("#!/usr/bin/env python3\n" + body)
        os.chmod(path, 0o755)
        return path


class MigrationTest(Base):
    def test_migration_preserves_history_and_is_idempotent(self):
        before = self.sql("SELECT id,title,state,agent,project,scope,priority,attempts,"
                          "result,proof FROM tasks ORDER BY id")
        self.assertEqual(len(before), 44)
        self.start_daemon()
        wait_until(lambda: self.sql("PRAGMA user_version")[0]["user_version"] == 1,
                   what="schema v1")
        after = self.sql("SELECT id,title,state,agent,project,scope,priority,attempts,"
                         "result,proof FROM tasks ORDER BY id")
        self.assertEqual(before, after, "历史任务内容必须逐字段不变")
        backups = [n for n in os.listdir(os.path.join(self.tmp, "backups"))
                   if n.startswith("board.db.bak-") and n.endswith("pre-v1")]
        self.assertEqual(len(backups), 1, backups)
        # 备份可读、完整、44 条
        b = sqlite3.connect("file:%s?mode=ro" % os.path.join(self.tmp, "backups", backups[0]),
                            uri=True)
        self.assertEqual(b.execute("PRAGMA integrity_check").fetchone()[0], "ok")
        self.assertEqual(b.execute("SELECT COUNT(*) FROM tasks").fetchone()[0], 44)
        b.close()
        self.stop_daemon()
        # 二次启动：不得重复备份或重写历史
        self.start_daemon()
        backups2 = [n for n in os.listdir(os.path.join(self.tmp, "backups"))
                    if n.startswith("board.db.bak-") and n.endswith("pre-v1")]
        self.assertEqual(len(backups2), 1, "重复迁移")
        self.assertEqual(len(self.sql("SELECT * FROM tasks")), 44)
        self.assertEqual(len(self.sql("PRAGMA user_version")), 1)

    def test_restore_rollback(self):
        self.start_daemon()
        wait_until(lambda: self.sql("PRAGMA user_version")[0]["user_version"] == 1)
        self.stop_daemon()
        backup = [os.path.join(self.tmp, "backups", n) for n in
                  os.listdir(os.path.join(self.tmp, "backups")) if n.endswith("pre-v1")][0]
        r = self.cli("db", "restore", backup)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(self.sql("PRAGMA user_version")[0]["user_version"], 0)
        self.assertEqual(len(self.sql("SELECT * FROM tasks")), 44)


class T1ConcurrentClaim(Base):
    def test_only_one_claim_wins(self):
        self.start_daemon()
        tid = self.add("T1 并发领取")
        a = subprocess.Popen([PY, TEAMQ, "claim", "--agent", "a1", "--task", tid],
                             env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        b = subprocess.Popen([PY, TEAMQ, "claim", "--agent", "a2", "--task", tid],
                             env=self.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        out_a, _ = a.communicate(timeout=30)
        out_b, _ = b.communicate(timeout=30)
        results = []
        for rc, out in ((a.returncode, out_a), (b.returncode, out_b)):
            try:
                results.append((rc, json.loads(out.strip().splitlines()[-1])))
            except ValueError:
                results.append((rc, {}))
        ok = [r for rc, r in results if r.get("ok")]
        self.assertEqual(len(ok), 1, results)
        loser = [r for rc, r in results if not r.get("ok")]
        self.assertEqual(len(loser), 1, results)
        t = self.task(tid)
        self.assertEqual(t["state"], "running")
        self.assertEqual(t["attempts"], 1)
        self.assertEqual(t["fencing_token"], 1)
        self.assertIn(t["agent"], ("a1", "a2"))
        # 第二个领取者没有覆盖第一个
        self.assertEqual(ok[0]["fencing_token"], 1)


class T2SandboxNoDbWrite(Base):
    def test_worker_cannot_write_db_but_socket_works(self):
        self.start_daemon()
        tid = self.add("T2 沙箱禁写", mode="managed", assignee="mock",
                       workdir=self.tmp, agent_cmd=TRUE_BIN)
        rc, out = self.cli_json("claim-managed", token=self.token())
        self.assertEqual(rc, 0, out)
        tok = self.issue_token(tid, 1)
        # 模拟 workspace-write 沙箱：数据库文件（含 WAL/SHM）只读
        db_wal, db_shm = self.db + "-wal", self.db + "-shm"
        os.chmod(self.db, 0o444)
        for p in (db_wal, db_shm):
            if os.path.exists(p):
                os.chmod(p, 0o444)
        try:
            code = ("import sqlite3,sys; c=sqlite3.connect(%r); "
                    "c.execute('INSERT INTO events(ts,actor,action,detail) VALUES"
                    "(\"x\",\"worker\",\"hack\",\"x\")'); c.commit()" % self.db)
            r = subprocess.run([PY, "-c", code], env=self.env, capture_output=True, text=True)
            low = (r.stdout + r.stderr).lower()
            self.assertNotEqual(r.returncode, 0, r.stdout)
            self.assertTrue(any(x in low for x in ("readonly", "unable to open", "permission")),
                            low)
            # 同一时刻通过 Socket 上报成功
            rc, out = self.cli_json("progress", tid, "--note", "via socket", token=tok)
            self.assertEqual(rc, 0, out)
            self.assertEqual(out.get("ok"), True)
        finally:
            os.chmod(self.db, 0o600)
            for p in (db_wal, db_shm):
                if os.path.exists(p):
                    os.chmod(p, 0o600)
        self.assertEqual(self.task(tid)["state"], "claimed")


class T3RoleEnforcement(Base):
    def test_worker_token_cannot_escalate(self):
        self.start_daemon()
        tid = self.add("T3 角色越权", mode="managed", assignee="mock",
                       workdir=self.tmp, agent_cmd=TRUE_BIN)
        other = self.add("T3 别人的任务")
        self.cli_json("claim-managed", token=self.token())
        tok = self.issue_token(tid, 1)
        rc, out = self.cli_json("add", "worker 想建任务", token=tok)
        self.assertEqual(rc, 2)
        self.assertEqual(out.get("code"), 403)
        rc, out = self.cli_json("flag", "DISPATCH_ENABLED", "--value", "1", token=tok)
        self.assertEqual(out.get("code"), 403)
        rc, out = self.cli_json("done", tid, "--proof", "forged", token=tok)
        self.assertEqual(out.get("code"), 403)
        rc, out = self.cli_json("cancel", tid, "--reason", "hack", token=tok)
        self.assertEqual(out.get("code"), 403)
        rc, out = self.cli_json("progress", other, "--note", "touch other", token=tok)
        self.assertEqual(out.get("code"), 403)
        # 自己的任务可以正常上报
        rc, out = self.cli_json("progress", tid, "--note", "own", token=tok)
        self.assertEqual(rc, 0, out)
        # 绕过 CLI，直接用 Socket 把任务推到终态必须被拒绝（CLI choices 只是第一道门）
        for target in ("done", "cancelled", "failed", "verifying", "queued"):
            r = self.rpc("progress", {"task": tid, "state": target, "proof": "forged"}, tok)
            self.assertEqual(r.get("code"), 403, (target, r))
            self.assertEqual(r.get("reason"), "WORKER_CANNOT_TRANSITION")
        # 正向的 running_agent -> waiting_gpu 由 test_waiting_gpu_handoff 覆盖；
        # 这里只断言：worker 无论怎么尝试都不能把任务变成终态。
        # allowed 白名单必须被执行
        code = ("import sys; sys.path.insert(0, %r); import teamq; "
                "print(teamq.issue_worker_token(%r, %r, %r, allowed=['show'])[1])"
                % (SRC, tid, 1, "mock"))
        rr = subprocess.run([PY, "-c", code], env=self.env, capture_output=True, text=True)
        limited = rr.stdout.strip()
        r = self.rpc("fail", {"task": tid, "reason": "should be denied"}, limited)
        self.assertEqual(r.get("code"), 403, r)
        # 任务状态没有被 worker 改成终态（Runner 可能已把它继续推进，但绝不能是终态）
        self.assertNotIn(self.task(tid)["state"], ("done", "failed", "cancelled"))
        self.assertEqual(self.task(other)["state"], "queued")


class T4Fencing(Base):
    def test_stale_worker_rejected_after_reclaim(self):
        self.start_daemon()
        tid = self.add("T4 fencing", mode="managed", assignee="mock",
                       workdir=self.tmp, agent_cmd=TRUE_BIN)
        rc, out = self.cli_json("claim-managed", token=self.token())
        self.assertEqual(rc, 0, out)
        t = self.task(tid)
        self.assertEqual(t["fencing_token"], 1)
        tok1 = self.issue_token(tid, 1)
        rc, out = self.cli_json("progress", tid, "--note", "worker1 alive", token=tok1)
        self.assertEqual(rc, 0, out)
        # 任务被退回并重新领取 -> fencing_token=2
        rc, out = self.cli_json("requeue", tid, "--reason", "test reclaim", token=self.token())
        self.assertEqual(rc, 0, out)
        rc, out = self.cli_json("claim-managed", token=self.token())
        self.assertEqual(rc, 0, out)
        self.assertEqual(self.task(tid)["fencing_token"], 2)
        # 旧 Worker 恢复执行，必须被拒绝
        rc, out = self.cli_json("progress", tid, "--note", "worker1 writes again", token=tok1)
        self.assertNotEqual(rc, 0)
        self.assertEqual(out.get("code"), 409)
        self.assertEqual(out.get("reason"), "STALE_FENCING_TOKEN")
        # 新 Worker 正常
        tok2 = self.issue_token(tid, 2)
        rc, out = self.cli_json("progress", tid, "--note", "worker2", token=tok2)
        self.assertEqual(rc, 0, out)
        self.assertEqual(self.task(tid)["state"], "claimed")


class T5ProcessGroup(Base):
    def test_kill_process_tree(self):
        self._pgids = []
        tree = self.mk_script("tree_worker.py", """
import os, subprocess, sys, time
pids = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tree.pids")
child = subprocess.Popen([sys.executable, "-c",
    "import subprocess,sys,time;"
    "p=subprocess.Popen(['sleep','300']);"
    "open(sys.argv[1],'a').write(str(p.pid)+'\\\\n');"
    "time.sleep(300)", pids])
with open(pids, "a") as f:
    f.write("%d\\n%d\\n" % (os.getpid(), child.pid))
time.sleep(300)
""")
        self.start_daemon(dispatch=True)
        tid = self.add("T5 进程组", mode="managed", assignee="mock", workdir=self.tmp,
                       agent_cmd="%s %s" % (PY, tree), stall_timeout_s=1,
                       agent_timeout_s=120, max_attempts=1)
        wait_until(lambda: self.state(tid) == "running_agent", timeout=15, what="running_agent")
        t = self.task(tid)
        self._pgids.append(t["worker_pgid"])
        pids_file = os.path.join(self.tmp, "tree.pids")

        def read_pids():
            with open(pids_file) as f:
                return f.read().split()

        wait_until(lambda: os.path.exists(pids_file) and len(read_pids()) >= 3,
                   timeout=15, what="3 pids")
        pids = [int(x) for x in read_pids()]
        self.assertGreaterEqual(len(pids), 3)
        wait_until(lambda: self.state(tid) in ("queued", "failed"), timeout=20,
                   what="stall requeue/fail")
        wait_until(lambda: not any(self._alive(p) for p in pids), timeout=15,
                   what="process group dead")
        t = self.task(tid)
        self.assertEqual(t["state"], "failed")
        self.assertIn("stall", (t["last_error"] or ""))
        for p in pids:
            self.assertFalse(self._alive(p), "pid %s 仍然存活" % p)

    def _alive(self, pid):
        try:
            r = subprocess.run([PS_BIN, "-o", "pid=", "-p", str(pid)],
                               capture_output=True, text=True)
            return bool(r.stdout.strip())
        except OSError:
            return False


class T8ResourceLocks(Base):
    def test_gpu_not_managed_path_conflicts_block(self):
        self.start_daemon()
        base = os.path.join(self.tmp, "res")
        os.makedirs(os.path.join(base, "x", "sub"), exist_ok=True)
        os.makedirs(os.path.join(base, "y"), exist_ok=True)
        os.makedirs(os.path.join(base, "c"), exist_ok=True)
        os.makedirs(os.path.join(base, "d"), exist_ok=True)
        t_gpu_a = self.add("T8 gpu-a", scope="gpu:gpu-a,path:%s/a" % base)
        t_gpu_b = self.add("T8 gpu-b", scope="gpu:gpu-b,path:%s/b" % base)
        rc, o1 = self.cli_json("claim", "--agent", "m1", "--task", t_gpu_a)
        rc2, o2 = self.cli_json("claim", "--agent", "m2", "--task", t_gpu_b)
        self.assertEqual((rc, rc2), (0, 0), (o1, o2))
        # 同一 GPU host、不同目录：可以并行
        tc = self.add("T8 same-host c", scope="gpu:gpu-b,path:%s/c" % base)
        td = self.add("T8 same-host d", scope="gpu:gpu-b,path:%s/d" % base)
        rc3, o3 = self.cli_json("claim", "--agent", "m3", "--task", tc)
        rc4, o4 = self.cli_json("claim", "--agent", "m4", "--task", td)
        self.assertEqual((rc3, rc4), (0, 0), (o3, o4))
        # 真正的路径前缀冲突必须阻止
        root = self.add("T8 path root", scope="path:%s/x" % base)
        sub = self.add("T8 path sub", scope="path:%s/x/sub" % base)
        rc5, o5 = self.cli_json("claim", "--agent", "m5", "--task", root)
        self.assertEqual(rc5, 0, o5)
        rc6, o6 = self.cli_json("claim", "--agent", "m6", "--task", sub)
        self.assertEqual(rc6, 3, o6)
        self.assertIn("blocked", o6)
        # file 与覆盖它的目录冲突
        f1 = self.add("T8 file", scope="file:%s/y/a.png" % base)
        d1 = self.add("T8 dir", scope="path:%s/y" % base)
        rc7, o7 = self.cli_json("claim", "--agent", "m7", "--task", f1)
        self.assertEqual(rc7, 0, o7)
        rc8, o8 = self.cli_json("claim", "--agent", "m8", "--task", d1)
        self.assertEqual(rc8, 3, o8)


class T9ColdStart(Base):
    def test_restart_adopts_running_worker_without_duplicate(self):
        self._pgids = []
        marker = os.path.join(self.tmp, "spawns.txt")
        worker = self.mk_script("slow_worker.py", """
import os, subprocess, sys, time
marker = %r
with open(marker, "a") as f:
    f.write("start\\n")
time.sleep(60)
env = dict(os.environ)
subprocess.run([sys.executable, env["TEAMQ_TEAMQ_PY"], "progress", env["TEAMQ_TASK_ID"],
                "--result", "late", "--proof", "late proof"], env=env)
""" % marker)
        self.start_daemon(dispatch=True)
        tid = self.add("T9 冷启动", mode="managed", assignee="mock", workdir=self.tmp,
                       agent_cmd="%s %s" % (PY, worker), agent_timeout_s=300)
        wait_until(lambda: self.state(tid) == "running_agent", timeout=15)
        wait_until(lambda: os.path.exists(marker), timeout=10, what="worker started")
        t = self.task(tid)
        pid, pgid, ident = t["worker_pid"], t["worker_pgid"], t["worker_start"]
        self._pgids.append(pgid)
        self.assertTrue(pid and pgid)
        # Runner 崩溃
        self.proc.send_signal(signal.SIGKILL)
        self.proc.wait(timeout=10)
        time.sleep(0.5)
        r = subprocess.run([PS_BIN, "-o", "pid=", "-p", str(pid)],
                           capture_output=True, text=True)
        self.assertTrue(r.stdout.strip(), "worker 不应随 daemon 一起死")
        # 冷启动恢复
        self.start_daemon(dispatch=True)
        time.sleep(2)
        t2 = self.task(tid)
        self.assertEqual(t2["state"], "running_agent")
        self.assertEqual(t2["worker_pid"], pid)
        self.assertEqual(t2["worker_start"], ident)
        with open(marker) as f:
            lines = [x for x in f.read().splitlines() if x.strip()]
        self.assertEqual(len(lines), 1, "不得重复启动 worker：%r" % lines)
        # 清理：取消任务 -> 进程组被回收
        rc, out = self.cli_json("cancel", tid, "--reason", "test cleanup", token=self.token())
        self.assertEqual(rc, 0, out)
        wait_until(lambda: self.state(tid) == "cancelled", timeout=20, what="cancelled")
        wait_until(lambda: not subprocess.run([PS_BIN, "-o", "pid=", "-p", str(pid)],
                                              capture_output=True, text=True).stdout.strip(),
                   timeout=20, what="worker dead after cancel")


class T10Flags(Base):
    def test_dispatch_off_watchdog_alerts_still_work(self):
        self.start_daemon(dispatch=False)
        tid = self.add("T10 派发关闭", mode="managed", assignee="mock", workdir=self.tmp,
                       agent_cmd=TRUE_BIN)
        time.sleep(1.5)
        self.assertEqual(self.state(tid), "queued", "DISPATCH_ENABLED=0 不得领取新任务")
        # Watchdog 仍在工作
        wait_until(lambda: os.path.exists(os.path.join(self.tmp, "watchdog.json")), timeout=10)
        with open(os.path.join(self.tmp, "watchdog.json")) as f:
            wd = json.load(f)
        self.assertTrue(wd.get("enabled"))
        self.assertTrue(wd.get("checks", {}).get("db_writable"))
        # 触发告警：socket 权限被改
        sock = os.path.join(self.tmp, "teamq.sock")
        os.chmod(sock, 0o644)
        wait_until(lambda: any(a["key"] == "socket-mode" for a in self.alerts()),
                   timeout=15, what="socket-mode alert")
        self.assertTrue(self.sink_lines(), "ALERTS_ENABLED=1 必须投递到外部")
        n_before = len(self.sink_lines())
        # 关闭告警：仍然记录，但不外发
        self.set_flag("ALERTS_ENABLED", "0")
        os.chmod(sock, 0o600)
        time.sleep(0.5)
        os.chmod(sock, 0o644)
        wait_until(lambda: sum(1 for a in self.alerts() if a["key"] == "socket-mode") >= 2,
                   timeout=15, what="second alert row")
        last = [a for a in self.alerts() if a["key"] == "socket-mode"][-1]
        self.assertEqual(last["delivered"], 0, "ALERTS_ENABLED=0 不得外发")
        self.assertEqual(len(self.sink_lines()), n_before)
        # 关闭 Watchdog：内部巡检跳过，但派发仍然关闭
        self.set_flag("WATCHDOG_ENABLED", "0")

        def wd_enabled():
            with open(os.path.join(self.tmp, "watchdog.json")) as f:
                return json.load(f).get("enabled")

        wait_until(lambda: not wd_enabled(), timeout=15)
        self.assertEqual(self.state(tid), "queued")
        # 外部健康检查：WATCHDOG_ENABLED=0 时视为主动暂停，退出码 0
        os.chmod(sock, 0o600)
        r = subprocess.run([PY, HEALTH, "--json"], env=self.env, capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertIn("WATCHDOG_ENABLED=0", r.stdout)
        # 打开 Watchdog 后，外部检查在 daemon 正常时应通过
        self.set_flag("WATCHDOG_ENABLED", "1")
        os.chmod(sock, 0o600)
        r = subprocess.run([PY, HEALTH, "--json"], env=self.env, capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)


class HealthcheckTest(Base):
    def test_external_check_detects_dead_daemon(self):
        self.start_daemon()
        r = subprocess.run([PY, HEALTH, "--json"], env=self.env, capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.stop_daemon(kill=True)
        # 心跳文件已过期/进程不在 -> 非 0
        time.sleep(0.3)
        r = subprocess.run([PY, HEALTH, "--json"], env=self.env, capture_output=True, text=True)
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("Socket", r.stdout)


class ExtraCompatTest(Base):
    """旧接口兼容 + 单写者 + 终态不可变（不属于 T 编号门禁，但必须成立）。"""

    def test_offline_write_refused_when_daemon_running(self):
        self.start_daemon()
        before = len(self.sql("SELECT id FROM tasks"))
        env = dict(self.env)
        env["TEAMQ_SOCK"] = os.path.join(self.tmp, "wrong.sock")
        r = subprocess.run([PY, TEAMQ, "add", "should fail"], env=env,
                           capture_output=True, text=True)
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("DAEMON_LOCK", r.stdout + r.stderr)
        self.assertEqual(len(self.sql("SELECT id FROM tasks")), before)

    def test_http_readonly_compat(self):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        s.close()
        self.start_daemon(port=port)

        def get(path, method="GET"):
            import http.client
            c = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
            try:
                c.request(method, path)
                r = c.getresponse()
                return r.status, r.read()
            finally:
                c.close()

        status, body = wait_until(lambda: (get("/healthz")[0] == 200) and get("/healthz"),
                                  timeout=10, what="http healthz")
        data = json.loads(body)
        self.assertTrue(data["ok"])
        status, body = get("/board.json")
        self.assertEqual(status, 200)
        board = json.loads(body)
        self.assertTrue(board["ok"])
        for key in ("running", "queued", "leases", "stats"):
            self.assertIn(key, board)
        status, body = get("/")
        self.assertEqual(status, 200)
        self.assertIn(b"teamq", body)
        status, _ = get("/board.json", "POST")
        self.assertEqual(status, 405)

    def test_show_keeps_legacy_running_state(self):
        self.start_daemon()
        tid = self.add("legacy grep 兼容")
        self.cli_json("claim", "--agent", "agent-a", "--task", tid)
        out = self.cli("show", tid).stdout
        self.assertRegex(out, r"state\s+running")
        self.assertRegex(self.cli("status").stdout, tid)

    def test_idempotency_and_dependency(self):
        self.start_daemon()
        a = self.add("幂等任务", idempotency_key="idem-1")
        b = self.add("幂等任务（重复提交）", idempotency_key="idem-1")
        self.assertEqual(a, b)
        self.assertEqual(len(self.sql("SELECT id FROM tasks WHERE idempotency_key='idem-1'")), 1)
        dep = self.add("前置任务")
        child = self.add("依赖任务", depends_on=dep)
        rc, out = self.cli_json("claim", "--agent", "m9", "--task", child)
        self.assertEqual(rc, 3, out)
        rc, _ = self.cli_json("claim", "--agent", "m9", "--task", dep)
        self.assertEqual(rc, 0)
        rc, _ = self.cli_json("done", dep, "--agent", "m9", "--proof", "dep done")
        self.assertEqual(rc, 0)
        rc, out = self.cli_json("claim", "--agent", "m9", "--task", child)
        self.assertEqual(rc, 0, out)

    def test_waiting_gpu_handoff(self):
        worker = self.mk_script("gpu_worker.py", """
import os, subprocess, sys
teamq = os.environ["TEAMQ_TEAMQ_PY"]; tid = os.environ["TEAMQ_TASK_ID"]
subprocess.run([sys.executable, teamq, "progress", tid, "--result", "r", "--proof", "gpu proof"],
               env=os.environ, check=True)
r = subprocess.run([sys.executable, teamq, "gpu-submit", tid, "--job-id", "job1",
                    "--gpu-host", "gpu-b"], env=os.environ)
print("gpu-submit rc", r.returncode, flush=True)
""")
        self.start_daemon(dispatch=True)
        tid = self.add("T-gpu 交接", mode="managed", assignee="mock", workdir=self.tmp,
                       gpu_host="gpu-b", agent_cmd="%s %s" % (PY, worker))
        wait_until(lambda: self.state(tid) == "waiting_gpu", timeout=20, what="waiting_gpu")
        jobs = self.sql("SELECT * FROM task_gpu_jobs WHERE task_id=?", (tid,))
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0]["job_id"], "job1")
        # 队列里还在跑：不得进入 verifying
        with open(os.path.join(self.gpuq, "gpu-b", "pending", "job1.json"), "w") as f:
            f.write("{}")
        time.sleep(1.0)
        self.assertEqual(self.state(tid), "waiting_gpu")
        os.replace(os.path.join(self.gpuq, "gpu-b", "pending", "job1.json"),
                   os.path.join(self.gpuq, "gpu-b", "done", "job1.json"))
        wait_until(lambda: self.state(tid) == "done", timeout=20, what="gpu done -> verifying -> done")
        self.assertEqual(self.task(tid)["proof"], "gpu proof")

    def test_orphan_children_keep_lock(self):
        """Leader 退出但子进程仍在：不得把任务置 failed 释放目录锁。"""
        self._pgids = []
        self.start_daemon(dispatch=True)
        base = os.path.join(self.tmp, "locked")
        os.makedirs(base, exist_ok=True)
        tid = self.add("orphan hold", mode="managed", assignee="mock", workdir=self.tmp,
                       agent_cmd="/bin/sh -c 'env -u TEAMQ_WORKER_INSTANCE sleep 300 & exit 0'",
                       scope="path:%s" % base, max_attempts=1)
        wait_until(lambda: self.state(tid) == "running_agent", timeout=15)
        t = self.task(tid)
        pgid = t["worker_pgid"]
        self._pgids.append(pgid)
        # sh 立刻退出，sleep 300 仍在同一进程组
        wait_until(lambda: (self.task(tid)["last_error"] or "").find("orphan") >= 0,
                   timeout=15, what="orphan detected")
        time.sleep(1)
        self.assertEqual(self.state(tid), "running_agent", "不得在残留子进程存活时释放锁")
        t2 = self.add("same path while held", scope="path:%s" % base)
        rc, out = self.cli_json("claim", "--agent", "m10", "--task", t2)
        self.assertEqual(rc, 3, out)
        # 外部杀掉残留组，Runner 才能继续；确认无 proof 最终 failed，锁释放后可再 claim
        os.killpg(pgid, signal.SIGKILL)
        wait_until(lambda: self.state(tid) == "failed", timeout=25, what="orphan task failed")
        rc, out = self.cli_json("claim", "--agent", "m10", "--task", t2)
        self.assertEqual(rc, 0, out)

    def test_verify_process_stopped_on_cancel(self):
        self.start_daemon(dispatch=True)
        tid = self.add("verify cancel", mode="managed", assignee="mock", workdir=self.tmp,
                       agent_cmd=TRUE_BIN, verify_cmd="sleep 60", max_attempts=1)
        wait_until(lambda: self.state(tid) == "verifying", timeout=15)
        wait_until(lambda: (self.task(tid) or {}).get("verify_pid"), timeout=15, what="verify pid")
        vpid = self.task(tid)["verify_pid"]
        rc, out = self.cli_json("cancel", tid, "--reason", "test", token=self.token())
        self.assertEqual(rc, 0, out)
        wait_until(lambda: self.state(tid) == "cancelled", timeout=20)
        wait_until(lambda: not subprocess.run([PS_BIN, "-o", "pid=", "-p", str(vpid)],
                                              capture_output=True, text=True).stdout.strip(),
                   timeout=15, what="verify process dead")

    def test_reconcile_requeues_claimed_without_spawn(self):
        self.start_daemon()
        self.stop_daemon()
        now = time.strftime("%Y-%m-%d %H:%M:%S")
        c = sqlite3.connect(self.db)
        try:
            with c:
                c.execute("INSERT INTO tasks(id,title,state,priority,attempts,created_at,"
                          "execution_mode,assignee,fencing_token,state_entered_at,"
                          "agent_timeout_s,stall_timeout_s,gpu_timeout_s,verify_timeout_s) "
                          "VALUES('claim001','stranded claimed','claimed',0,1,?,"
                          "'managed','mock',1,?,1800,600,14400,300)", (now, int(time.time())))
        finally:
            c.close()
        self.start_daemon(dispatch=False)
        wait_until(lambda: self.state("claim001") == "queued", timeout=15,
                   what="claimed reclaimed to queued")
        self.assertEqual(self.task("claim001")["attempts"], 1)

    def test_terminal_immutable_and_reopen_creates_new_task(self):
        self.start_daemon()
        tid = self.add("终态不可变")
        self.cli_json("claim", "--agent", "claude", "--task", tid)
        self.cli_json("done", tid, "--agent", "claude", "--proof", "ok")
        rc, out = self.cli_json("requeue", tid, "--reason", "should fail", token=self.token())
        self.assertEqual(out.get("code"), 409)
        self.assertEqual(out.get("reason"), "ALREADY_TERMINAL")
        c = sqlite3.connect(self.db)
        try:
            with self.assertRaises(sqlite3.IntegrityError):
                c.execute("UPDATE tasks SET state='queued' WHERE id=?", (tid,))
                c.commit()
        finally:
            c.close()
        rc, out = self.cli_json("reopen", tid, token=self.token())
        self.assertEqual(rc, 0, out)
        new = out.get("id")
        self.assertNotEqual(new, tid)
        t = self.task(new)
        self.assertEqual(t["parent_task_id"], tid)
        self.assertEqual(t["state"], "queued")
        self.assertEqual(self.task(tid)["state"], "done")


if __name__ == "__main__":
    unittest.main(verbosity=2)
