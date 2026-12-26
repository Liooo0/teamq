#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""teamq — 跨工具共享任务板 + 单写者 daemon（TeamQ Runner v1）

架构
    launchd -> teamq.py daemon
                 ├── Unix Socket RPC   ~/.teamq/teamq.sock (0600)
                 ├── HTTP GET 只读      127.0.0.1:8791 (/board.json /healthz /)
                 ├── Runner Loop        managed 任务领取、进程组管理、验收
                 ├── Watchdog           心跳 / DB / 卡死检查 + 告警
                 └── SQLite 单写者       board.db (WAL)

硬规则
    - 全机只有一个 daemon 能以读写模式打开 board.db（daemon.lock 独占 flock）。
    - CLI 写命令走 Socket 交给 daemon；daemon 未运行时，CLI 也必须先拿到同一把锁才允许离线写。
    - 状态推进必须带 fencing_token + state 的 CAS。
    - done / failed / cancelled 为终态，由数据库触发器兜底。

兼容
    保留 v0 CLI 的 add/claim/hb/done/fail/hold/free/list/show/status/log/agents/serve/dash
    参数与 JSON 输出键；手工领取的任务状态继续叫 `running`（旧脚本靠它判断）。
"""

import argparse
import contextlib
import fcntl
import hashlib
import hmac
import json
import os
import secrets
import shlex
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.parse
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HOME = os.path.expanduser("~")
DB = os.environ.get("TEAMQ_DB") or os.path.join(HOME, ".teamq", "board.db")
ROOT = os.path.dirname(os.path.abspath(DB))
SOCK = os.environ.get("TEAMQ_SOCK") or os.path.join(ROOT, "teamq.sock")
LOCK_PATH = os.path.join(ROOT, "daemon.lock")
TOKENS_PATH = os.path.join(ROOT, "tokens.json")
TOKEN_DIR = os.path.join(ROOT, "tokens")
BACKUP_DIR = os.path.join(ROOT, "backups")
LOG_DIR = os.path.join(ROOT, "logs")
HEARTBEAT_PATH = os.path.join(ROOT, "daemon_heartbeat.json")
WATCHDOG_PATH = os.path.join(ROOT, "watchdog.json")
ALERTS_PATH = os.path.join(ROOT, "alerts.jsonl")
AGENTS_FILE = os.path.join(ROOT, "agents.json")
GPUQ_ROOT = os.environ.get("GPUQ_ROOT") or os.path.join(HOME, ".gpuq")

AGENTS = ("claude", "codex", "opencode", "cursor", "aider", "agent", "worker")
MAX_ATTEMPTS = 3
SCHEMA_VERSION = 1

ACTIVE_STATES = ("running", "claimed", "running_agent", "waiting_gpu", "verifying")
MANAGED_ACTIVE = ("claimed", "running_agent", "waiting_gpu", "verifying")
TERMINAL_STATES = ("done", "failed", "cancelled")

# 允许的状态迁移（done/failed/cancelled 没有出口）
ALLOWED = {
    "queued": {"claimed", "running", "cancelled"},
    "claimed": {"running_agent", "queued", "failed", "cancelled"},
    "running": {"done", "failed", "queued", "cancelled"},
    "running_agent": {"waiting_gpu", "verifying", "queued", "failed", "cancelled"},
    "waiting_gpu": {"verifying", "queued", "failed", "cancelled"},
    "verifying": {"done", "queued", "failed", "cancelled"},
}

FLAG_KEYS = ("DISPATCH_ENABLED", "WATCHDOG_ENABLED", "ALERTS_ENABLED")
DEFAULT_FLAGS = (("DISPATCH_ENABLED", "0"), ("WATCHDOG_ENABLED", "1"), ("ALERTS_ENABLED", "1"))

WRITE_OPS = {
    "add", "claim", "claim-managed", "hb", "done", "fail", "hold", "free",
    "flag", "cancel", "reopen", "progress", "gpu-submit", "requeue", "fail-task",
}
READ_OPS = {"ping", "health", "board", "list", "show", "status", "log", "agents", "flags"}

BASE_SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks(
    id TEXT PRIMARY KEY, title TEXT NOT NULL, body TEXT, project TEXT,
    scope TEXT, agent TEXT, state TEXT NOT NULL DEFAULT 'queued',
    priority INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
    created_at TEXT, claimed_at TEXT, hb_at TEXT, expires_at INTEGER,
    result TEXT, proof TEXT, by TEXT
);
CREATE TABLE IF NOT EXISTS leases(
    resource TEXT PRIMARY KEY, agent TEXT, task_id TEXT, note TEXT,
    acquired_at TEXT, expires_at INTEGER
);
CREATE TABLE IF NOT EXISTS events(
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT, actor TEXT,
    action TEXT, task_id TEXT, detail TEXT
);
"""

# 新列：名字 -> 类型/默认值（ADD COLUMN 不能加无默认的 NOT NULL）
NEW_COLUMNS = [
    ("execution_mode", "TEXT NOT NULL DEFAULT 'manual'"),
    ("assignee", "TEXT"),
    ("idempotency_key", "TEXT"),
    ("fencing_token", "INTEGER NOT NULL DEFAULT 0"),
    ("max_attempts", "INTEGER NOT NULL DEFAULT 3"),
    ("workdir", "TEXT"),
    ("prompt_file", "TEXT"),
    ("verify_cmd", "TEXT"),
    ("post_agent_prompt", "TEXT"),
    ("gpu_host", "TEXT"),
    ("depends_on", "TEXT"),
    ("agent_timeout_s", "INTEGER NOT NULL DEFAULT 1800"),
    ("stall_timeout_s", "INTEGER NOT NULL DEFAULT 600"),
    ("gpu_timeout_s", "INTEGER NOT NULL DEFAULT 14400"),
    ("verify_timeout_s", "INTEGER NOT NULL DEFAULT 300"),
    ("runner_pid", "INTEGER"),
    ("worker_pid", "INTEGER"),
    ("worker_pgid", "INTEGER"),
    ("worker_start", "TEXT"),
    ("worker_instance", "TEXT"),
    ("verify_pid", "INTEGER"),
    ("verify_pgid", "INTEGER"),
    ("verify_start", "TEXT"),
    ("worker_started_at", "INTEGER"),
    ("worker_token_id", "TEXT"),
    ("agent_attempts", "INTEGER NOT NULL DEFAULT 0"),
    ("gpu_attempts", "INTEGER NOT NULL DEFAULT 0"),
    ("verify_attempts", "INTEGER NOT NULL DEFAULT 0"),
    ("last_progress_at", "INTEGER"),
    ("last_exit_code", "INTEGER"),
    ("last_note", "TEXT"),
    ("last_error", "TEXT"),
    ("parent_task_id", "TEXT"),
    ("cancel_requested", "INTEGER NOT NULL DEFAULT 0"),
    ("state_entered_at", "INTEGER"),
    ("log_path", "TEXT"),
    ("agent_cmd", "TEXT"),
    ("updated_at", "TEXT"),
]

# 逐条执行（trigger 体内有分号，不能用 split(";")）
EXTRA_STATEMENTS = [
    """CREATE TABLE IF NOT EXISTS control_flags(
        key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_by TEXT,
        updated_at TEXT, reason TEXT)""",
    """CREATE TABLE IF NOT EXISTS task_runs(
        id INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL,
        stage TEXT NOT NULL, attempt INTEGER NOT NULL DEFAULT 0,
        fencing_token INTEGER NOT NULL DEFAULT 0,
        started_at TEXT, ended_at TEXT, exit_code INTEGER,
        pid INTEGER, pgid INTEGER, log_path TEXT, state TEXT, error TEXT)""",
    """CREATE TABLE IF NOT EXISTS task_gpu_jobs(
        id INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL,
        job_id TEXT NOT NULL, gpu_host TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'submitted',
        out_dir TEXT, input_hashes TEXT, submitted_at TEXT, finished_at TEXT, error TEXT,
        UNIQUE(task_id, job_id))""",
    """CREATE TABLE IF NOT EXISTS alerts(
        id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL,
        severity TEXT NOT NULL, source TEXT, key TEXT, message TEXT NOT NULL,
        delivered INTEGER NOT NULL DEFAULT 0, detail TEXT)""",
    "CREATE TABLE IF NOT EXISTS schema_meta(key TEXT PRIMARY KEY, value TEXT)",
    "CREATE INDEX IF NOT EXISTS idx_tasks_state ON tasks(state)",
    "CREATE INDEX IF NOT EXISTS idx_tasks_assignee ON tasks(assignee)",
    """CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_idem ON tasks(idempotency_key)
        WHERE idempotency_key IS NOT NULL""",
    "CREATE INDEX IF NOT EXISTS idx_runs_task ON task_runs(task_id)",
    "CREATE INDEX IF NOT EXISTS idx_gpu_jobs_task ON task_gpu_jobs(task_id)",
    "CREATE INDEX IF NOT EXISTS idx_alerts_key ON alerts(key, ts)",
    """CREATE TRIGGER IF NOT EXISTS trg_terminal_guard
       BEFORE UPDATE OF state ON tasks
       WHEN OLD.state IN ('done','failed','cancelled') AND NEW.state <> OLD.state
       BEGIN
           SELECT RAISE(ABORT, 'terminal state is immutable');
       END""",
]


# ---------------------------------------------------------------- 小工具
def now_s():
    return time.strftime("%Y-%m-%d %H:%M:%S")


def now_ts():
    return int(time.time())


def fmt_left(epoch):
    if not epoch:
        return "-"
    left = int(epoch) - now_ts()
    if left <= 0:
        return "expired"
    m, s = divmod(left, 60)
    h, m = divmod(m, 60)
    return f"{h}h{m:02d}m" if h else f"{m}m{s:02d}s"


def ensure_root():
    os.makedirs(ROOT, mode=0o700, exist_ok=True)
    for d in (TOKEN_DIR, BACKUP_DIR, LOG_DIR):
        os.makedirs(d, mode=0o700, exist_ok=True)
    with contextlib.suppress(OSError):
        os.chmod(ROOT, 0o700)
    if os.path.exists(DB):
        with contextlib.suppress(OSError):
            os.chmod(DB, 0o600)


def atomic_write(path, data, mode=0o600):
    d = os.path.dirname(path)
    os.makedirs(d, mode=0o700, exist_ok=True)
    tmp = os.path.join(d, ".tmp-%s-%d" % (os.path.basename(path), os.getpid()))
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        with contextlib.suppress(OSError):
            os.chmod(path, mode)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise


def atomic_write_json(path, obj, mode=0o600):
    atomic_write(path, json.dumps(obj, ensure_ascii=False, indent=1), mode)


def read_json(path, default=None):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def _tok_parts(tok):
    kind, _, val = tok.partition(":")
    return kind, val


def _split_host(val):
    if "@" in val:
        base, host = val.rsplit("@", 1)
        return base, host
    return val, None


def _is_under(a, b):
    """a 是否等于 b 或在 b 目录之下。"""
    if a == b:
        return True
    return a.startswith(b.rstrip(os.sep) + os.sep)


def norm_tokens(raw):
    """scope 字符串 → 规范化 token 列表。

    'path:~/a, gpu:gpu-b, model:WAN@gpu-a' -> ['gpu:gpu-b','model:WAN@gpu-a','path:/workspace/a']
    """
    out = []
    for part in (raw or "").replace("\n", ",").split(","):
        p = part.strip()
        if not p:
            continue
        if ":" in p and p.split(":", 1)[0] in (
                "path", "file", "gpu", "port", "svc", "db", "model"):
            kind, val = p.split(":", 1)
        else:
            kind, val = "path", p
        val = val.strip()
        if kind in ("path", "file"):
            val = os.path.normpath(os.path.abspath(os.path.expanduser(val)))
        out.append(f"{kind}:{val}")
    return sorted(set(out))


def conflicts(a_tokens, b_tokens, ignore_kinds=("gpu",)):
    """两个资源集合是否冲突。

    - path: 目录前缀重叠即冲突
    - file: 精确同文件；file 与覆盖它的 path 冲突
    - model / svc: 同名且 host 相同（未写 @host 视为任意 host）才冲突
    - port / db: 精确相同
    - gpu: 默认忽略（GPUQ 是 GPU 的唯一调度者，见任务书 §13）
    """
    for x in a_tokens:
        kx, vx = _tok_parts(x)
        if kx in ignore_kinds:
            continue
        for y in b_tokens:
            ky, vy = _tok_parts(y)
            if ky in ignore_kinds:
                continue
            if kx in ("path", "file") and ky in ("path", "file"):
                # 文件与覆盖它的目录也算冲突；file/file 只认精确相同
                if kx == ky == "file":
                    if vx == vy:
                        return x, y
                elif vx == vy or _is_under(vx, vy) or _is_under(vy, vx):
                    return x, y
                continue
            if kx != ky:
                continue
            if kx == "path":
                if _is_under(vx, vy) or _is_under(vy, vx):
                    return x, y
            elif kx in ("model", "svc"):
                bx, hx = _split_host(vx)
                by, hy = _split_host(vy)
                if bx == by and (hx is None or hy is None or hx == hy):
                    return x, y
            else:  # port / db / 其他显式资源
                if vx == vy:
                    return x, y
    return None


def parse_deps(raw):
    return [x.strip() for x in (raw or "").replace("\n", ",").split(",") if x.strip()]


# ---------------------------------------------------------------- 数据库
class Store:
    """daemon 内唯一写连接；读连接每次新建（WAL 下读不阻塞写）。"""

    def __init__(self, path=DB, writer=False):
        self.path = path
        self._lock = threading.RLock()
        self._c = None
        self._depth = 0
        if writer:
            self._c = self._connect_rw()

    def _connect_rw(self):
        c = sqlite3.connect(self.path, timeout=10.0, isolation_level=None,
                            check_same_thread=False)
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("PRAGMA busy_timeout=10000")
        c.execute("PRAGMA synchronous=NORMAL")
        c.execute("PRAGMA foreign_keys=ON")
        return c

    @contextlib.contextmanager
    def tx(self):
        """单写者事务：进程内锁 + BEGIN IMMEDIATE（跨进程靠 SQLite 锁）。

        嵌套调用改用 SAVEPOINT，避免 "cannot start a transaction within a transaction"。
        """
        with self._lock:
            if self._c is None:
                self._c = self._connect_rw()
            c = self._c
            top = self._depth == 0
            sp = None
            if top:
                c.execute("BEGIN IMMEDIATE")
            else:
                sp = "sp_%d_%d" % (os.getpid(), self._depth)
                c.execute("SAVEPOINT %s" % sp)
            self._depth += 1
            try:
                yield c
                if top:
                    c.execute("COMMIT")
                else:
                    c.execute("RELEASE %s" % sp)
            except BaseException:
                with contextlib.suppress(sqlite3.Error):
                    if top:
                        c.execute("ROLLBACK")
                    else:
                        c.execute("ROLLBACK TO %s" % sp)
                        c.execute("RELEASE %s" % sp)
                raise
            finally:
                self._depth -= 1

    @contextlib.contextmanager
    def ro(self):
        """只读连接。WAL 库在没有 -shm 时不能用 mode=ro 打开，退化为 query_only。"""
        c = None
        try:
            c = sqlite3.connect("file:%s?mode=ro" % self.path, uri=True, timeout=5.0)
            c.row_factory = sqlite3.Row
            c.execute("SELECT 1 FROM sqlite_master LIMIT 1")
        except sqlite3.Error:
            if c is not None:
                c.close()
            c = sqlite3.connect(self.path, timeout=5.0)
            c.row_factory = sqlite3.Row
            c.execute("PRAGMA query_only=ON")
        try:
            yield c
        finally:
            c.close()

    def fetchall(self, sql, args=()):
        with self.ro() as c:
            return [dict(r) for r in c.execute(sql, args)]

    def fetchone(self, sql, args=()):
        with self.ro() as c:
            r = c.execute(sql, args).fetchone()
            return dict(r) if r else None

    def close(self):
        with self._lock:
            if self._c is not None:
                self._c.close()
                self._c = None


def _table_cols(c, table):
    return {r[1] for r in c.execute("PRAGMA table_info(%s)" % table)}


def _checksum_tasks(c):
    h = hashlib.sha256()
    for r in c.execute(
            "SELECT id,title,state,COALESCE(agent,''),COALESCE(project,''),"
            "COALESCE(scope,''),priority,attempts,COALESCE(created_at,''),"
            "COALESCE(result,''),COALESCE(proof,'') FROM tasks ORDER BY id"):
        h.update("\x1f".join(str(x) for x in r).encode("utf-8"))
        h.update(b"\x1e")
    return h.hexdigest()


def backup_db(src_path, dst_path):
    """SQLite Backup API：WAL 模式下也能得到一致快照（不能只 cp 主文件）。"""
    os.makedirs(os.path.dirname(dst_path), mode=0o700, exist_ok=True)
    src = None
    try:
        src = sqlite3.connect("file:%s?mode=ro" % src_path, uri=True, timeout=10.0)
        src.execute("SELECT 1 FROM sqlite_master LIMIT 1")
    except sqlite3.Error:
        if src is not None:
            src.close()
        src = sqlite3.connect(src_path, timeout=10.0)
        src.execute("PRAGMA query_only=ON")
    dst = sqlite3.connect(dst_path)
    try:
        with dst:
            src.backup(dst)
        dst.execute("PRAGMA journal_mode=DELETE")
        ok = dst.execute("PRAGMA integrity_check").fetchone()[0]
    finally:
        dst.close()
        src.close()
    for suffix in ("-wal", "-shm"):
        with contextlib.suppress(OSError):
            os.unlink(dst_path + suffix)
    if ok != "ok":
        raise RuntimeError("backup integrity_check failed: %s" % ok)
    with contextlib.suppress(OSError):
        os.chmod(dst_path, 0o600)
    return dst_path


def ensure_schema(store, do_backup=True, actor="migration"):
    """幂等迁移到 SCHEMA_VERSION；返回 (migrated, info)。

    安全措施：SQLite Backup API 备份 → 事务内 DDL/DML → 迁移前后任务内容校验和比对。
    迁移中途崩溃时事务回滚，user_version 不变，可安全重跑。
    """
    ensure_root()
    info = {"from": None, "to": SCHEMA_VERSION, "backup": None,
            "tasks_before": None, "tasks_after": None,
            "checksum_before": None, "checksum_after": None,
            "added_columns": []}
    with store.tx() as c:  # 先补齐基础表（老库无表时）
        for stmt in BASE_SCHEMA.split(";"):
            if stmt.strip():
                c.execute(stmt)
        cols = _table_cols(c, "tasks")
        cur = c.execute("PRAGMA user_version").fetchone()[0]
    info["from"] = cur
    missing = [(n, d) for (n, d) in NEW_COLUMNS if n not in cols]

    if cur >= SCHEMA_VERSION and not missing:
        with store.tx() as c:
            for stmt in EXTRA_STATEMENTS:
                c.execute(stmt)
            for k, v in DEFAULT_FLAGS:
                c.execute("INSERT OR IGNORE INTO control_flags(key,value,updated_by,updated_at,reason)"
                          " VALUES(?,?,?,?,?)", (k, v, actor, now_s(), "schema default"))
        return False, info

    with store.ro() as c:
        info["tasks_before"] = c.execute("SELECT COUNT(*) FROM tasks").fetchone()[0]
        info["checksum_before"] = _checksum_tasks(c)

    if do_backup and os.path.exists(DB) and info["tasks_before"]:
        name = "board.db.bak-%s-pre-v%d" % (time.strftime("%Y%m%d-%H%M%S"), SCHEMA_VERSION)
        info["backup"] = backup_db(DB, os.path.join(BACKUP_DIR, name))

    with store.tx() as c:
        for name, decl in missing:
            c.execute('ALTER TABLE tasks ADD COLUMN "%s" %s' % (name, decl))
            info["added_columns"].append(name)
        for stmt in EXTRA_STATEMENTS:
            c.execute(stmt)
        for k, v in DEFAULT_FLAGS:
            c.execute("INSERT OR IGNORE INTO control_flags(key,value,updated_by,updated_at,reason)"
                      " VALUES(?,?,?,?,?)", (k, v, actor, now_s(), "schema v%d default" % SCHEMA_VERSION))
        c.execute("UPDATE tasks SET updated_at=COALESCE(updated_at,created_at,?) WHERE updated_at IS NULL",
                  (now_s(),))
        c.execute("UPDATE tasks SET state_entered_at=COALESCE(state_entered_at,"
                  "CAST(strftime('%s',COALESCE(claimed_at,created_at)) AS INTEGER)) "
                  "WHERE state_entered_at IS NULL")
        c.execute("UPDATE tasks SET execution_mode='manual' WHERE execution_mode IS NULL")
        info["checksum_after"] = _checksum_tasks(c)
        info["tasks_after"] = c.execute("SELECT COUNT(*) FROM tasks").fetchone()[0]
        if info["checksum_before"] != info["checksum_after"]:
            raise RuntimeError("migration changed historical task content; aborting")
        c.execute("PRAGMA user_version=%d" % SCHEMA_VERSION)
        c.execute("INSERT OR REPLACE INTO schema_meta(key,value) VALUES('schema_version',?)",
                  (str(SCHEMA_VERSION),))
        c.execute("INSERT OR REPLACE INTO schema_meta(key,value) VALUES('migrated_at',?)", (now_s(),))
        c.execute("INSERT OR REPLACE INTO schema_meta(key,value) VALUES('checksum',?)",
                  (info["checksum_after"],))
        if info["backup"]:
            c.execute("INSERT OR REPLACE INTO schema_meta(key,value) VALUES(?,?)",
                      ("pre_v%d_backup" % SCHEMA_VERSION, info["backup"]))
        log_event(c, actor, "migrate", "",
                  "schema v%d: tasks %s->%s, +%d cols, checksum %s" % (
                      SCHEMA_VERSION, info["tasks_before"], info["tasks_after"],
                      len(info["added_columns"]), info["checksum_after"][:12]))
    return True, info


# ---------------------------------------------------------------- Token / 角色
def ensure_tokens():
    data = read_json(TOKENS_PATH)
    if data and data.get("admin") and data.get("dispatcher") and data.get("runner"):
        with contextlib.suppress(OSError):
            os.chmod(TOKENS_PATH, 0o600)
        return data
    old = data or {}
    data = {
        "admin": old.get("admin") or secrets.token_hex(16),
        "dispatcher": old.get("dispatcher") or secrets.token_hex(16),
        "runner": old.get("runner") or secrets.token_hex(16),
        "workers": old.get("workers") or {},
        "created_at": old.get("created_at") or now_s(),
    }
    atomic_write_json(TOKENS_PATH, data, 0o600)
    return data


def read_tokens():
    return read_json(TOKENS_PATH) or {}


def _scoped_tokens():
    out = []
    try:
        names = os.listdir(TOKEN_DIR)
    except OSError:
        return out
    for n in names:
        if not n.endswith(".json"):
            continue
        d = read_json(os.path.join(TOKEN_DIR, n))
        if isinstance(d, dict) and d.get("token"):
            d["_file"] = os.path.join(TOKEN_DIR, n)
            out.append(d)
    return out


def issue_worker_token(task_id, fencing_token, assignee, ttl=7200, allowed=None):
    """单次任务级 Scoped Token（0600），绑定 task/assignee/fencing。"""
    os.makedirs(TOKEN_DIR, mode=0o700, exist_ok=True)
    token = secrets.token_hex(16)
    tid = "%s.%s.%s" % (task_id, fencing_token, token[:8])
    path = os.path.join(TOKEN_DIR, tid + ".json")
    data = {
        "id": tid,
        "token": token,
        "task_id": task_id,
        "assignee": assignee,
        "fencing_token": int(fencing_token),
        "allowed": sorted(allowed or ["gpu-submit", "hb", "progress", "show", "fail"]),
        "issued_at": now_s(),
        "expires_at": now_ts() + int(ttl),
    }
    atomic_write_json(path, data, 0o600)
    return tid, token, path


def revoke_worker_token(token_id):
    """按 id 前缀删掉 scoped token 文件。返回删除数。"""
    if not token_id:
        return 0
    n = 0
    for d in _scoped_tokens():
        if d.get("id") == token_id or d.get("id", "").startswith(str(token_id) + "."):
            with contextlib.suppress(OSError):
                os.unlink(d["_file"])
                n += 1
    return n


def role_for(token):
    """token -> {"role": admin|dispatcher|runner|worker|legacy, ...}。

    诚实说明：同一 macOS UID 下的进程都能读 token 文件，应用层 token 只能防误操作，
    不提供内核级恶意进程隔离（任务书 §5 要求如实披露）。
    """
    if not token:
        return {"role": "legacy", "agent": None}
    t = read_tokens()
    for role in ("admin", "dispatcher", "runner"):
        if t.get(role) and hmac.compare_digest(str(t[role]), str(token)):
            return {"role": role, "agent": role, "token_role": role}
    for d in _scoped_tokens():
        if hmac.compare_digest(str(d.get("token")), str(token)):
            if int(d.get("expires_at") or 0) < now_ts():
                return {"role": "expired", "agent": d.get("assignee"),
                        "task_id": d.get("task_id"), "fencing_token": d.get("fencing_token")}
            return {"role": "worker", "agent": d.get("assignee"),
                    "task_id": d.get("task_id"),
                    "fencing_token": int(d.get("fencing_token") or 0),
                    "token_id": d.get("id"), "allowed": set(d.get("allowed") or [])}
    return {"role": "unknown", "agent": None}


def require_role(ctx, *roles):
    if ctx.get("role") not in roles:
        return err(403, "FORBIDDEN", "role %s cannot do this" % ctx.get("role"))
    return None


def err(code, reason, detail=None):
    d = {"ok": False, "code": code, "reason": reason}
    if detail is not None:
        d["detail"] = detail
    return d


# ---------------------------------------------------------------- 事件 / 告警
def log_event(c, actor, action, task_id="", detail=""):
    c.execute("INSERT INTO events(ts,actor,action,task_id,detail) VALUES(?,?,?,?,?)",
              (now_s(), actor, action, task_id or "", (detail or "")[:4000]))


def get_flags(store):
    d = dict(DEFAULT_FLAGS)
    try:
        rows = store.fetchall("SELECT key,value FROM control_flags")
    except sqlite3.Error:
        return d
    for r in rows:
        d[r["key"]] = r["value"]
    return d


def deliver_alert(store, severity, source, key, message, detail=None, cooldown_s=1800):
    """写 alerts 表 + alerts.jsonl；ALERTS_ENABLED=1 时调用外部告警命令。

    返回 (recorded, delivered)。重复 key 在冷却期内不重复记录。
    """
    flags = get_flags(store)
    now = now_ts()
    if key:
        last = store.fetchone("SELECT id,ts FROM alerts WHERE key=? ORDER BY id DESC LIMIT 1", (key,))
        try:
            cooldown_s = int(os.environ.get("TEAMQ_ALERT_COOLDOWN_S", cooldown_s))
        except ValueError:
            pass
        if last and cooldown_s > 0:
            try:
                last_ts = int(time.mktime(time.strptime(last["ts"], "%Y-%m-%d %H:%M:%S")))
            except (ValueError, TypeError):
                last_ts = 0
            if now - last_ts < cooldown_s:
                return False, False
    delivered = 0
    payload = {"ts": now_s(), "severity": severity, "source": source,
               "key": key or "", "message": message, "detail": detail}
    if flags.get("ALERTS_ENABLED") == "1":
        cmd = os.environ.get("TEAMQ_ALERT_CMD")
        if cmd:
            env = dict(os.environ)
            env["TEAMQ_ALERT_JSON"] = json.dumps(payload, ensure_ascii=False)
            try:
                r = subprocess.run(cmd, shell=True, input=env["TEAMQ_ALERT_JSON"],
                                   text=True, timeout=20, env=env,
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                delivered = 1 if r.returncode == 0 else -1
            except Exception:  # noqa: BLE001
                delivered = -1
        else:
            delivered = 1  # 无外部命令时，落盘 alerts.jsonl 即视为已投递
    with store.tx() as c:
        c.execute("INSERT INTO alerts(ts,severity,source,key,message,delivered,detail)"
                  " VALUES(?,?,?,?,?,?,?)",
                  (payload["ts"], severity, source, key or "", message[:2000],
                   delivered, json.dumps(detail, ensure_ascii=False) if detail else None))
        log_event(c, source or "watchdog", "alert", "", "%s: %s" % (key or severity, message[:300]))
    try:
        with open(ALERTS_PATH, "a", encoding="utf-8") as f:
            f.write(json.dumps(payload, ensure_ascii=False) + "\n")
    except OSError:
        pass
    return True, bool(delivered > 0)


# ---------------------------------------------------------------- 业务操作
def _task_or_err(store, tid):
    t = store.fetchone("SELECT * FROM tasks WHERE id=?", (tid,))
    if not t:
        return None, err(404, "NO_SUCH_TASK", tid)
    return t, None


def _active_scopes(c, exclude_id=None):
    q = ("SELECT id,scope FROM tasks WHERE state IN (%s)" %
         ",".join("?" * len(ACTIVE_STATES)))
    args = list(ACTIVE_STATES)
    if exclude_id:
        q += " AND id<>?"
        args.append(exclude_id)
    return [(r["id"], norm_tokens(r["scope"])) for r in c.execute(q, args)]


def _live_leases(c):
    return [(r["resource"], r["agent"]) for r in
            c.execute("SELECT resource,agent FROM leases WHERE expires_at > ?", (now_ts(),))]


def expire_stale(c):
    """手工任务 TTL 过期 → 回队列；过期租约删除。只由 daemon/离线写者调用。"""
    t = now_ts()
    rows = c.execute(
        "SELECT id,agent FROM tasks WHERE state='running' AND expires_at IS NOT NULL AND expires_at < ?",
        (t,)).fetchall()
    for r in rows:
        c.execute("UPDATE tasks SET state='queued', agent=NULL, claimed_at=NULL, hb_at=NULL,"
                  " expires_at=NULL, updated_at=? WHERE id=?", (now_s(), r["id"]))
        log_event(c, "system", "expire", r["id"], "claim by %s timed out" % r["agent"])
    leases = c.execute("SELECT resource,agent FROM leases WHERE expires_at < ?", (t,)).fetchall()
    for l in leases:
        c.execute("DELETE FROM leases WHERE resource=?", (l["resource"],))
        log_event(c, "system", "lease-expire", "", "%s by %s" % (l["resource"], l["agent"]))
    return len(rows) + len(leases)


def dependency_cycle(c, tid, deps):
    """把 tid 作为新任务时，deps 里是否已有回到 tid 的环。返回环路径或 None。"""
    if not deps:
        return None
    graph = {}
    for r in c.execute("SELECT id,depends_on FROM tasks"):
        graph[r["id"]] = parse_deps(r["depends_on"])
    graph[tid] = list(deps)

    def walk(n, seen):
        for d in graph.get(n, []):
            if d == tid:
                return seen + [d]
            if d in seen:
                continue
            found = walk(d, seen + [d])
            if found:
                return found
        return None

    for d in deps:
        if d == tid:
            return [tid, tid]
        found = walk(d, [tid, d])
        if found:
            return found
    return None


def op_add(store, ctx, args):
    bad = require_role(ctx, "admin", "dispatcher", "legacy")
    if bad:
        return bad
    title = (args.get("title") or "").strip()
    if not title:
        return err(400, "TITLE_REQUIRED")
    mode = args.get("mode") or args.get("execution_mode") or "manual"
    if mode not in ("manual", "managed"):
        return err(400, "BAD_MODE", mode)
    assignee = (args.get("assignee") or "").strip() or None
    if mode == "managed" and not assignee:
        return err(400, "ASSIGNEE_REQUIRED_FOR_MANAGED")
    if assignee and ctx.get("role") == "legacy":
        return err(403, "FORBIDDEN", "legacy CLI cannot set assignee; use dispatcher token")
    scope = ",".join(norm_tokens(args.get("scope")))
    deps = parse_deps(args.get("depends_on"))
    idem = (args.get("idempotency_key") or "").strip() or None
    tid = (args.get("task_id") or "").strip() or uuid.uuid4().hex[:8]
    now = now_s()
    try:
        with store.tx() as c:
            if idem:
                row = c.execute("SELECT id FROM tasks WHERE idempotency_key=?", (idem,)).fetchone()
                if row:
                    return {"ok": True, "id": row["id"], "dedup": True}
            for d in deps:
                if not c.execute("SELECT 1 FROM tasks WHERE id=?", (d,)).fetchone():
                    return err(400, "DEP_NOT_FOUND", d)
            cyc = dependency_cycle(c, tid, deps)
            if cyc:
                return err(400, "DEP_CYCLE", cyc)
            c.execute(
                "INSERT INTO tasks(id,title,body,project,scope,state,priority,created_at,by,"
                "execution_mode,assignee,idempotency_key,workdir,prompt_file,verify_cmd,"
                "post_agent_prompt,gpu_host,depends_on,agent_timeout_s,stall_timeout_s,"
                "gpu_timeout_s,verify_timeout_s,parent_task_id,agent_cmd,max_attempts,"
                "state_entered_at,updated_at) "
                "VALUES(?,?,?,?,?,'queued',?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (tid, title, args.get("body"), args.get("project"), scope,
                 int(args.get("priority") or 0), now,
                 args.get("by") or ctx.get("agent") or "?",
                 mode, assignee, idem,
                 _abs(args.get("workdir")), _abs(args.get("prompt_file")),
                 args.get("verify_cmd"), args.get("post_agent_prompt"),
                 args.get("gpu_host"), ",".join(deps) or None,
                 int(args.get("agent_timeout_s") or 1800),
                 int(args.get("stall_timeout_s") or 600),
                 int(args.get("gpu_timeout_s") or 14400),
                 int(args.get("verify_timeout_s") or 300),
                 args.get("parent_task_id"), args.get("agent_cmd"),
                 int(args.get("max_attempts") or MAX_ATTEMPTS),
                 now_ts(), now))
            log_event(c, ctx.get("agent") or args.get("by") or "?", "add", tid, title)
    except sqlite3.IntegrityError:
        if idem:
            row = store.fetchone("SELECT id FROM tasks WHERE idempotency_key=?", (idem,))
            if row:
                return {"ok": True, "id": row["id"], "dedup": True}
        raise
    return {"ok": True, "id": tid, "mode": mode}


def _abs(p):
    if not p:
        return None
    return os.path.normpath(os.path.abspath(os.path.expanduser(p)))


def _dep_block(c, task):
    task = dict(task)
    deps = parse_deps(task.get("depends_on"))
    for d in deps:
        r = c.execute("SELECT state FROM tasks WHERE id=?", (d,)).fetchone()
        if not r:
            return "dep %s missing" % d
        if r["state"] != "done":
            return "dep %s is %s" % (d, r["state"])
    return None


def _pick_claimable(c, rows, agent, active, leases, ignore_kinds=("gpu",)):
    blocked = []
    for r in rows:
        dep = _dep_block(c, r)
        if dep:
            blocked.append((r["id"], dep))
            continue
        mine = norm_tokens(r["scope"])
        hit = None
        for oid, oscope in active:
            if oid == r["id"]:
                continue
            hit = conflicts(mine, oscope, ignore_kinds)
            if hit:
                blocked.append((r["id"], "与在跑任务 %s 冲突 %s" % (oid, hit[0])))
                break
        if hit:
            continue
        for res, holder in leases:
            if holder == agent:
                continue
            hit = conflicts(mine, norm_tokens(res), ignore_kinds)
            if hit:
                blocked.append((r["id"], "资源 %s 被 %s 持有" % (res, holder)))
                break
        if hit:
            continue
        return r, blocked
    return None, blocked


def op_claim(store, ctx, args):
    """手工领取（旧接口）：queued/manual -> running。"""
    bad = require_role(ctx, "admin", "dispatcher", "legacy")
    if bad:
        return bad
    agent = (args.get("agent") or "").strip()
    if not agent:
        return err(400, "AGENT_REQUIRED")
    ttl = int(args.get("ttl") or 1800)
    want = (args.get("task") or "").strip()
    title = (args.get("title") or "").strip()
    if title and want:
        return err(400, "USE_TASK_OR_TITLE")
    with store.tx() as c:
        expire_stale(c)
        if title:
            hits = c.execute("SELECT id,title,state FROM tasks WHERE title=?", (title,)).fetchall()
            if not hits:
                near = c.execute("SELECT id,title,state FROM tasks WHERE state IN ('queued','running')"
                                 " AND title LIKE ? ORDER BY created_at DESC LIMIT 5",
                                 ("%" + title + "%",)).fetchall()
                return {"ok": False, "reason": "no task with exact title",
                        "near": [dict(x) for x in near], "rc": 1}
            if len(hits) > 1:
                return {"ok": False, "reason": "ambiguous title",
                        "matches": [dict(x) for x in hits], "rc": 1}
            if hits[0]["state"] not in ("queued", "running"):
                return {"ok": False, "reason": "task already %s" % hits[0]["state"],
                        "id": hits[0]["id"], "rc": 1}
            want = hits[0]["id"]
        if want:
            t = c.execute("SELECT * FROM tasks WHERE id=?", (want,)).fetchone()
            if not t:
                return {"ok": False, "reason": "task not found", "rc": 1}
            if (t["execution_mode"] or "manual") == "managed":
                return err(403, "MANAGED_TASK_NOT_MANUAL_CLAIMABLE", want)
            if t["state"] == "running":
                return {"ok": False, "reason": "task already running by %s" % t["agent"],
                        "id": want, "rc": 1}
            if t["state"] != "queued":
                return {"ok": False, "reason": "task already %s" % t["state"],
                        "id": want, "rc": 1}
            rows = [t]
        else:
            rows = c.execute(
                "SELECT * FROM tasks WHERE state='queued'"
                " AND COALESCE(execution_mode,'manual')='manual'"
                " ORDER BY priority DESC, created_at ASC").fetchall()
        active = _active_scopes(c, exclude_id=want or None)
        leases = _live_leases(c)
        picked, blocked = _pick_claimable(c, rows, agent, active, leases)
        if not picked:
            return {"ok": False, "reason": "no claimable task", "blocked": blocked[:5], "rc": 3}
        t = now_ts() + max(60, ttl)
        cur = c.execute(
            "UPDATE tasks SET state='running', agent=?, claimed_at=?, hb_at=?, expires_at=?,"
            " attempts=attempts+1, fencing_token=fencing_token+1, state_entered_at=?, updated_at=?"
            " WHERE id=? AND state='queued'",
            (agent, now_s(), now_s(), t, now_ts(), now_s(), picked["id"]))
        if cur.rowcount != 1:
            return {"ok": False, "reason": "claim lost race", "rc": 3}
        row = c.execute("SELECT * FROM tasks WHERE id=?", (picked["id"],)).fetchone()
        log_event(c, agent, "claim", picked["id"], "ttl=%ss" % ttl)
    return {"ok": True, "id": row["id"], "title": row["title"],
            "project": row["project"], "scope": row["scope"].split(",") if row["scope"] else [],
            "expires_in": ttl, "attempt": row["attempts"],
            "fencing_token": row["fencing_token"]}


def op_claim_managed(store, ctx, args):
    """Runner 领取 managed 任务：queued -> claimed。"""
    bad = require_role(ctx, "admin", "runner")
    if bad:
        return bad
    runner_pid = int(args.get("runner_pid") or os.getpid())
    with store.tx() as c:
        expire_stale(c)
        rows = c.execute(
            "SELECT * FROM tasks WHERE state='queued'"
            " AND execution_mode='managed' AND assignee IS NOT NULL"
            " ORDER BY priority DESC, created_at ASC").fetchall()
        active = _active_scopes(c)
        leases = _live_leases(c)
        picked, blocked = _pick_claimable(c, rows, args.get("agent") or "runner", active, leases)
        if not picked:
            return {"ok": False, "reason": "no claimable managed task",
                    "blocked": blocked[:5], "rc": 3}
        cur = c.execute(
            "UPDATE tasks SET state='claimed', agent=?, runner_pid=?, claimed_at=?, hb_at=?,"
            " expires_at=NULL, attempts=attempts+1, fencing_token=fencing_token+1,"
            " state_entered_at=?, updated_at=? WHERE id=? AND state='queued'",
            (picked["assignee"], runner_pid, now_s(), now_s(), now_ts(), now_s(), picked["id"]))
        if cur.rowcount != 1:
            return {"ok": False, "reason": "claim lost race", "rc": 3}
        row = dict(c.execute("SELECT * FROM tasks WHERE id=?", (picked["id"],)).fetchone())
        log_event(c, "runner", "claim", row["id"], "managed assignee=%s" % row["assignee"])
    row["ok"] = True
    return row


def _owned_running(c, tid, agent):
    r = c.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone()
    if not r:
        return None, err(404, "NO_SUCH_TASK")
    if r["state"] != "running" or r["agent"] != agent:
        return None, err(409, "NOT_OWNED",
                         "not owned by %s (state=%s, agent=%s)" % (agent, r["state"], r["agent"]))
    return r, None


def _fencing_ok(ctx, task):
    """带 scoped token 的请求必须与任务当前 fencing 一致。"""
    if ctx.get("role") in ("worker", "expired"):
        ft = ctx.get("fencing_token")
        if ft is None or int(ft) != int(task["fencing_token"]):
            return err(409, "STALE_FENCING_TOKEN",
                       "token=%s task=%s" % (ft, task["fencing_token"]))
    return None


def op_hb(store, ctx, args):
    bad = require_role(ctx, "admin", "dispatcher", "legacy", "worker")
    if bad:
        return bad
    tid = args.get("task")
    with store.tx() as c:
        t = c.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone()
        if not t:
            return err(404, "NO_SUCH_TASK", tid)
        if ctx.get("role") == "worker" and t["id"] != ctx.get("task_id"):
            return err(403, "FORBIDDEN", "token bound to %s" % ctx.get("task_id"))
        bad = _fencing_ok(ctx, t)
        if bad:
            return bad
        agent = args.get("agent") or ctx.get("agent") or (t["assignee"] if t else None)
        if t["state"] == "running":
            if t["agent"] != agent:
                return err(409, "NOT_OWNED", "held by %s" % t["agent"])
            ttl = int(args.get("ttl") or 1800)
            c.execute("UPDATE tasks SET hb_at=?, expires_at=?, last_progress_at=?, updated_at=?"
                      " WHERE id=?",
                      (now_s(), now_ts() + max(60, ttl), now_ts(), now_s(), tid))
            log_event(c, agent, "hb", tid, args.get("note") or "")
            return {"ok": True, "expires_in": ttl}
        if t["state"] in MANAGED_ACTIVE and t["execution_mode"] == "managed" \
                and ctx.get("role") == "legacy":
            return err(403, "FORBIDDEN", "managed 任务必须带 worker token 心跳")
        if t["state"] in MANAGED_ACTIVE and t["assignee"] == agent:
            # managed 任务：hb 只证明"进程还在"，不刷新 last_progress_at。
            # 只有真正的 progress 上报才算进展，避免挂死进程靠心跳无限续命。
            cur = c.execute("UPDATE tasks SET hb_at=?, updated_at=?"
                            " WHERE id=? AND fencing_token=? AND state=?",
                            (now_s(), now_s(), tid, t["fencing_token"], t["state"]))
            if cur.rowcount != 1:
                return err(409, "STALE_FENCING_TOKEN", "CAS failed")
            log_event(c, agent, "hb", tid, args.get("note") or "")
            return {"ok": True, "expires_in": None, "note": "heartbeat only; use progress for stall clock"}
    return err(409, "INVALID_STATE", "cannot hb in state %s" % t["state"])


def op_done(store, ctx, args):
    bad = require_role(ctx, "admin", "dispatcher", "legacy")
    if bad:
        return bad
    tid = args.get("task")
    proof = (args.get("proof") or "").strip()
    with store.tx() as c:
        t = c.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone()
        if not t:
            return err(404, "NO_SUCH_TASK", tid)
        if (t["execution_mode"] or "manual") == "managed":
            return err(403, "WORKER_CANNOT_COMPLETE_MANAGED",
                       "managed 任务只能由 Runner 验收后置 done")
        bad = _fencing_ok(ctx, t)
        if bad:
            return bad
        agent = args.get("agent") or ctx.get("agent")
        r, e = _owned_running(c, tid, agent)
        if e:
            return e
        if not proof:
            return {"ok": False, "reason": "done 必须带 --proof（真实命令/文件路径/输出摘要）", "rc": 2}
        c.execute("UPDATE tasks SET state='done', result=?, proof=?, expires_at=NULL, updated_at=?"
                  " WHERE id=?", (args.get("result"), proof, now_s(), tid))
        log_event(c, agent, "done", tid, proof[:300])
    return {"ok": True, "id": tid}


def _requeue(c, task, reason, bump="agent"):
    """回 queued；attempts 达标则 failed。返回新状态。

    所有 UPDATE 都带终态保护：任务已被取消/完成时不再复活（触发器也会兜底）。
    """
    task = dict(task)
    guard = " AND state NOT IN ('done','failed','cancelled')"
    maxa = int(task.get("max_attempts") or MAX_ATTEMPTS)
    if bump == "agent":
        n = int(task.get("agent_attempts") or 0) + 1
        if n >= maxa:
            c.execute("UPDATE tasks SET state='failed', last_error=?, agent_attempts=?,"
                      " expires_at=NULL, updated_at=? WHERE id=?" + guard,
                      (reason[:2000], n, now_s(), task["id"]))
            log_event(c, "runner", "fail", task["id"], reason[:300])
            return "failed"
        cur = c.execute("UPDATE tasks SET state='queued', agent=NULL, agent_attempts=?,"
                        " claimed_at=NULL, hb_at=NULL, expires_at=NULL, worker_pid=NULL,"
                        " worker_pgid=NULL, worker_start=NULL, worker_instance=NULL,"
                        " cancel_requested=0, last_error=?, updated_at=? WHERE id=?" + guard,
                        (n, reason[:2000], now_s(), task["id"]))
        if cur.rowcount != 1:
            return "terminal"
        log_event(c, "runner", "requeue", task["id"], reason[:300])
        return "queued"
    if bump == "verify":
        n = int(task.get("verify_attempts") or 0) + 1
        if n >= maxa:
            c.execute("UPDATE tasks SET state='failed', last_error=?, verify_attempts=?,"
                      " expires_at=NULL, updated_at=? WHERE id=?" + guard,
                      (reason[:2000], n, now_s(), task["id"]))
            log_event(c, "runner", "fail", task["id"], reason[:300])
            return "failed"
        cur = c.execute("UPDATE tasks SET state='queued', agent=NULL, verify_attempts=?,"
                        " claimed_at=NULL, hb_at=NULL, expires_at=NULL, worker_pid=NULL,"
                        " worker_pgid=NULL, worker_start=NULL, worker_instance=NULL,"
                        " cancel_requested=0, last_error=?, updated_at=? WHERE id=?" + guard,
                        (n, reason[:2000], now_s(), task["id"]))
        if cur.rowcount != 1:
            return "terminal"
        log_event(c, "runner", "requeue", task["id"], "verify: " + reason[:280])
        return "queued"
    if bump == "gpu":
        n = int(task.get("gpu_attempts") or 0) + 1
        if n >= maxa:
            c.execute("UPDATE tasks SET state='failed', last_error=?, gpu_attempts=?,"
                      " expires_at=NULL, updated_at=? WHERE id=?" + guard,
                      (reason[:2000], n, now_s(), task["id"]))
            log_event(c, "runner", "fail", task["id"], reason[:300])
            return "failed"
        cur = c.execute("UPDATE tasks SET state='queued', agent=NULL, gpu_attempts=?,"
                        " claimed_at=NULL, hb_at=NULL, expires_at=NULL, last_error=?,"
                        " cancel_requested=0, updated_at=? WHERE id=?" + guard,
                        (n, reason[:2000], now_s(), task["id"]))
        if cur.rowcount != 1:
            return "terminal"
        log_event(c, "runner", "requeue", task["id"], "gpu: " + reason[:280])
        return "queued"
    if bump == "none":
        # 内部维护用：不增加任何 attempt（例如重启时回收"claimed 但从未 spawn"的任务）
        cur = c.execute("UPDATE tasks SET state='queued', agent=NULL, claimed_at=NULL,"
                        " hb_at=NULL, expires_at=NULL, worker_pid=NULL, worker_pgid=NULL,"
                        " worker_start=NULL, worker_instance=NULL, cancel_requested=0,"
                        " last_error=?, updated_at=? WHERE id=? AND state='claimed'",
                        (reason[:2000], now_s(), task["id"]))
        if cur.rowcount != 1:
            return "terminal"
        log_event(c, "runner", "requeue", task["id"], "reclaim: " + reason[:280])
        return "queued"
    return task["state"]


def op_fail(store, ctx, args):
    bad = require_role(ctx, "admin", "dispatcher", "legacy", "worker")
    if bad:
        return bad
    tid = args.get("task")
    reason = (args.get("reason") or "").strip()
    if not reason:
        return err(400, "REASON_REQUIRED")
    with store.tx() as c:
        t = c.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone()
        if not t:
            return err(404, "NO_SUCH_TASK", tid)
        if ctx.get("role") == "worker" and t["id"] != ctx.get("task_id"):
            return err(403, "FORBIDDEN", "token bound to %s" % ctx.get("task_id"))
        bad = _fencing_ok(ctx, t)
        if bad:
            return bad
        if (t["execution_mode"] or "manual") == "managed":
            if ctx.get("role") == "worker" and t["state"] in MANAGED_ACTIVE:
                if t["assignee"] != ctx.get("agent"):
                    return err(403, "NOT_ASSIGNEE", t["assignee"])
                state = _requeue(c, t, reason, "agent")
                return {"ok": True, "state": state, "attempts": t["agent_attempts"]}
            return err(403, "RUNNER_ONLY", "managed 任务由 Runner 处理失败")
        agent = args.get("agent") or ctx.get("agent")
        r, e = _owned_running(c, tid, agent)
        if e:
            return e
        if int(t["attempts"]) >= int(t["max_attempts"] or MAX_ATTEMPTS):
            c.execute("UPDATE tasks SET state='failed', result=?, last_error=?, expires_at=NULL,"
                      " updated_at=? WHERE id=?", (reason, reason[:2000], now_s(), tid))
            state = "failed"
        else:
            c.execute("UPDATE tasks SET state='queued', agent=NULL, expires_at=NULL,"
                      " last_error=?, updated_at=? WHERE id=?", (reason[:2000], now_s(), tid))
            state = "queued"
        log_event(c, agent, "fail", tid, reason[:300])
    return {"ok": True, "state": state, "attempts": t["attempts"]}


def op_progress(store, ctx, args):
    """Worker 汇报有效进展 / 可选状态推进（CAS: fencing + state）。"""
    bad = require_role(ctx, "admin", "worker", "runner")
    if bad:
        return bad
    tid = args.get("task")
    target = (args.get("state") or "").strip() or None
    note = args.get("note") or ""
    with store.tx() as c:
        t = c.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone()
        if not t:
            return err(404, "NO_SUCH_TASK", tid)
        if ctx.get("role") == "worker" and t["id"] != ctx.get("task_id"):
            return err(403, "FORBIDDEN", "token bound to %s" % ctx.get("task_id"))
        if ctx.get("role") == "worker" and t["assignee"] != ctx.get("agent"):
            return err(403, "NOT_ASSIGNEE", t["assignee"])
        bad = _fencing_ok(ctx, t)
        if bad:
            return bad
        if t["state"] not in MANAGED_ACTIVE:
            return err(409, "INVALID_STATE", t["state"])
        # Worker 只能把任务推进到 waiting_gpu；verifying/done/failed/cancelled 由 Runner 决定。
        # 否则 scoped token 可以连续 progress 绕过验收直接写 done。
        if ctx.get("role") == "worker" and target and target != "waiting_gpu":
            return err(403, "WORKER_CANNOT_TRANSITION",
                       "worker token may only move running_agent -> waiting_gpu")
        if target:
            if target not in ALLOWED.get(t["state"], set()):
                return err(409, "INVALID_TRANSITION", "%s -> %s" % (t["state"], target))
            if target == "verifying" and t["state"] == "waiting_gpu":
                pass
            cur = c.execute(
                "UPDATE tasks SET state=?, last_progress_at=?, hb_at=?, last_note=?,"
                " result=COALESCE(?,result), proof=COALESCE(?,proof),"
                " state_entered_at=?, updated_at=? "
                "WHERE id=? AND fencing_token=? AND state=?",
                (target, now_ts(), now_s(), note[:1000],
                 args.get("result"), args.get("proof"), now_ts(), now_s(),
                 tid, t["fencing_token"], t["state"]))
            if cur.rowcount != 1:
                return err(409, "STALE_FENCING_TOKEN", "CAS failed")
            log_event(c, ctx.get("agent") or "worker", "progress", tid,
                      "-> %s %s" % (target, note[:200]))
        else:
            cur = c.execute(
                "UPDATE tasks SET last_progress_at=?, hb_at=?, last_note=?,"
                " result=COALESCE(?,result), proof=COALESCE(?,proof), updated_at=?"
                " WHERE id=? AND fencing_token=? AND state=?",
                (now_ts(), now_s(), note[:1000], args.get("result"), args.get("proof"),
                 now_s(), tid, t["fencing_token"], t["state"]))
            if cur.rowcount != 1:
                return err(409, "STALE_FENCING_TOKEN", "CAS failed")
            log_event(c, ctx.get("agent") or "worker", "progress", tid, note[:200])
    return {"ok": True, "id": tid, "state": target or t["state"]}


def _file_signature(paths):
    out = {}
    for p in paths:
        try:
            with open(p, "rb") as f:
                h = hashlib.sha256()
                for chunk in iter(lambda: f.read(1 << 20), b""):
                    h.update(chunk)
                out[p] = {"sha256": h.hexdigest(), "size": os.path.getsize(p)}
        except OSError as e:
            out[p] = {"error": str(e)}
    return out


def op_gpu_submit(store, ctx, args):
    """Phase 1：只登记 Job 关联与输入快照，不做幂等提交（Phase 2）。

    hash 在事务外计算，避免大文件哈希长时间占用写锁。
    """
    bad = require_role(ctx, "admin", "worker", "runner")
    if bad:
        return bad
    tid = args.get("task")
    jid = (args.get("job_id") or "").strip()
    host = (args.get("gpu_host") or "").strip()
    if not jid or not host:
        return err(400, "JOB_ID_AND_HOST_REQUIRED")
    t = store.fetchone("SELECT * FROM tasks WHERE id=?", (tid,))
    if not t:
        return err(404, "NO_SUCH_TASK", tid)
    if ctx.get("role") == "worker" and t["id"] != ctx.get("task_id"):
        return err(403, "FORBIDDEN", "token bound to %s" % ctx.get("task_id"))
    if ctx.get("role") == "worker" and t["assignee"] != ctx.get("agent"):
        return err(403, "NOT_ASSIGNEE", t["assignee"])
    bad = _fencing_ok(ctx, t)
    if bad:
        return bad
    if t["state"] not in ("running_agent", "waiting_gpu"):
        return err(409, "INVALID_STATE", t["state"])
    files = [p.split(":", 1)[1] for p in norm_tokens(t["scope"]) if p.startswith("file:")]
    if t["prompt_file"]:
        files.append(t["prompt_file"])
    sig = _file_signature(files) if files else {}
    with store.tx() as c:
        t2 = c.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone()
        if not t2 or t2["state"] not in ("running_agent", "waiting_gpu"):
            return err(409, "INVALID_STATE", t2["state"] if t2 else "gone")
        if int(t2["fencing_token"]) != int(t["fencing_token"]):
            return err(409, "STALE_FENCING_TOKEN", "fencing changed")
        try:
            c.execute("INSERT INTO task_gpu_jobs(task_id,job_id,gpu_host,state,out_dir,"
                      "input_hashes,submitted_at) VALUES(?,?,?,'submitted',?,?,?)",
                      (tid, jid, host, args.get("out_dir"),
                       json.dumps(sig, ensure_ascii=False), now_s()))
        except sqlite3.IntegrityError:
            return {"ok": True, "dedup": True, "job_id": jid}
        if t2["state"] == "running_agent":
            c.execute("UPDATE tasks SET state='waiting_gpu', gpu_host=?, state_entered_at=?,"
                      " updated_at=? WHERE id=? AND fencing_token=? AND state='running_agent'",
                      (host, now_ts(), now_s(), tid, t2["fencing_token"]))
        log_event(c, ctx.get("agent") or "worker", "gpu-submit", tid, "%s@%s" % (jid, host))
    return {"ok": True, "id": tid, "job_id": jid, "files_hashed": len(sig)}


def op_hold(store, ctx, args):
    bad = require_role(ctx, "admin", "dispatcher", "legacy")
    if bad:
        return bad
    agent = args.get("agent") or ctx.get("agent")
    with store.tx() as c:
        expire_stale(c)
        res = norm_tokens(args.get("resource"))
        if len(res) != 1:
            return err(400, "ONE_RESOURCE_PER_HOLD")
        res = res[0]
        cur = c.execute("SELECT * FROM leases WHERE resource=?", (res,)).fetchone()
        if cur and cur["agent"] != agent:
            return {"ok": False, "reason": "%s 被 %s 持有至 %s" % (
                res, cur["agent"], fmt_left(cur["expires_at"])), "rc": 4}
        for r in c.execute("SELECT resource,agent FROM leases"):
            if r["agent"] == agent:
                continue
            hit = conflicts([res], norm_tokens(r["resource"]))
            if hit:
                return {"ok": False, "reason": "%s 与 %s（%s）冲突" % (res, r["resource"], r["agent"]),
                        "rc": 4}
        t = now_ts() + max(60, int(args.get("ttl") or 3600))
        c.execute(
            "INSERT INTO leases(resource,agent,task_id,note,acquired_at,expires_at)"
            " VALUES(?,?,?,?,?,?) ON CONFLICT(resource) DO UPDATE SET agent=excluded.agent,"
            " task_id=excluded.task_id, note=excluded.note, acquired_at=excluded.acquired_at,"
            " expires_at=excluded.expires_at",
            (res, agent, args.get("task"), args.get("note"), now_s(), t))
        log_event(c, agent, "hold", args.get("task") or "", "%s ttl=%ss" % (res, args.get("ttl") or 3600))
    return {"ok": True, "resource": res, "expires_in": int(args.get("ttl") or 3600)}


def op_free(store, ctx, args):
    bad = require_role(ctx, "admin", "dispatcher", "legacy")
    if bad:
        return bad
    agent = args.get("agent") or ctx.get("agent")
    with store.tx() as c:
        res = norm_tokens(args.get("resource"))
        if len(res) != 1:
            return err(400, "ONE_RESOURCE_PER_FREE")
        res = res[0]
        cur = c.execute("SELECT * FROM leases WHERE resource=?", (res,)).fetchone()
        if not cur:
            return {"ok": True, "note": "already free"}
        if cur["agent"] != agent and not args.get("force"):
            return {"ok": False, "reason": "held by %s" % cur["agent"], "rc": 4}
        c.execute("DELETE FROM leases WHERE resource=?", (res,))
        log_event(c, agent, "free", "", res)
    return {"ok": True, "resource": res}


def op_reap(store, ctx, args):
    bad = require_role(ctx, "admin", "dispatcher", "legacy")
    if bad:
        return bad
    with store.tx() as c:
        n = expire_stale(c)
    return {"ok": True, "reclaimed": n}


def op_flag(store, ctx, args):
    bad = require_role(ctx, "admin")
    if bad:
        return bad
    key = (args.get("key") or "").strip().upper()
    if key and key not in FLAG_KEYS:
        return err(400, "UNKNOWN_FLAG", key)
    with store.tx() as c:
        if key and args.get("value") is not None:
            v = str(args["value"]).strip().lower()
            if v not in ("0", "1"):
                return err(400, "FLAG_VALUE_MUST_BE_0_OR_1", v)
            c.execute("INSERT INTO control_flags(key,value,updated_by,updated_at,reason)"
                      " VALUES(?,?,?,?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value,"
                      " updated_by=excluded.updated_by, updated_at=excluded.updated_at,"
                      " reason=excluded.reason",
                      (key, v, ctx.get("agent") or "admin", now_s(), args.get("reason") or ""))
            log_event(c, "admin", "flag", "", "%s=%s %s" % (key, v, args.get("reason") or ""))
        rows = c.execute("SELECT key,value,updated_by,updated_at,reason FROM control_flags"
                         " ORDER BY key").fetchall()
    return {"ok": True, "flags": {r["key"]: r["value"] for r in rows},
            "detail": [dict(r) for r in rows]}


def op_cancel(store, ctx, args):
    bad = require_role(ctx, "admin", "dispatcher")
    if bad:
        return bad
    tid = args.get("task")
    reason = (args.get("reason") or "").strip() or "cancelled by %s" % ctx.get("role")
    with store.tx() as c:
        t = c.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone()
        if not t:
            return err(404, "NO_SUCH_TASK", tid)
        if t["state"] in TERMINAL_STATES:
            return err(409, "ALREADY_TERMINAL", t["state"])
        if t["state"] == "queued":
            c.execute("UPDATE tasks SET state='cancelled', last_error=?, updated_at=? WHERE id=?",
                      (reason[:2000], now_s(), tid))
            log_event(c, ctx.get("agent") or "admin", "cancel", tid, reason[:300])
            return {"ok": True, "id": tid, "state": "cancelled"}
        if t["state"] == "running":
            # 手工任务没有本地进程可停：直接置终态，旧 Agent 的 hb/done 会因状态不符被拒
            c.execute("UPDATE tasks SET state='cancelled', cancel_requested=1, last_error=?,"
                      " updated_at=? WHERE id=?", (reason[:2000], now_s(), tid))
            log_event(c, ctx.get("agent") or "admin", "cancel", tid, reason[:300])
            return {"ok": True, "id": tid, "state": "cancelled"}
        c.execute("UPDATE tasks SET cancel_requested=1, last_error=?, updated_at=? WHERE id=?",
                  (reason[:2000], now_s(), tid))
        log_event(c, ctx.get("agent") or "admin", "cancel-request", tid, reason[:300])
    return {"ok": True, "id": tid, "state": "cancelling"}


def op_reopen(store, ctx, args):
    """终态任务重新执行：按协议新建关联任务（不篡改原记录）。"""
    bad = require_role(ctx, "admin", "dispatcher")
    if bad:
        return bad
    tid = args.get("task")
    t = store.fetchone("SELECT * FROM tasks WHERE id=?", (tid,))
    if not t:
        return err(404, "NO_SUCH_TASK", tid)
    if t["state"] not in TERMINAL_STATES:
        return err(409, "NOT_TERMINAL", t["state"])
    new = op_add(store, {"role": "dispatcher", "agent": ctx.get("agent")},
                 {"title": t["title"], "body": t["body"], "project": t["project"],
                  "scope": t["scope"], "priority": t["priority"],
                  "mode": t["execution_mode"] or "manual", "assignee": t["assignee"],
                  "workdir": t["workdir"], "prompt_file": t["prompt_file"],
                  "verify_cmd": t["verify_cmd"], "post_agent_prompt": t["post_agent_prompt"],
                  "gpu_host": t["gpu_host"], "depends_on": t["depends_on"],
                  "agent_timeout_s": t["agent_timeout_s"], "stall_timeout_s": t["stall_timeout_s"],
                  "gpu_timeout_s": t["gpu_timeout_s"], "verify_timeout_s": t["verify_timeout_s"],
                  "parent_task_id": tid, "agent_cmd": t["agent_cmd"],
                  "max_attempts": t["max_attempts"], "by": ctx.get("agent") or "admin"})
    if new.get("ok"):
        with store.tx() as c:
            log_event(c, ctx.get("agent") or "admin", "reopen", new["id"], "from %s" % tid)
        new["reopened_from"] = tid
    return new


def op_requeue(store, ctx, args):
    """Runner/Admin 把任务退回队列（内部/维护用）。"""
    bad = require_role(ctx, "admin", "runner")
    if bad:
        return bad
    tid = args.get("task")
    with store.tx() as c:
        t = c.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone()
        if not t:
            return err(404, "NO_SUCH_TASK", tid)
        if t["state"] in TERMINAL_STATES:
            return err(409, "ALREADY_TERMINAL", t["state"])
        if t["state"] in ("running_agent", "verifying"):
            return err(409, "ACTIVE_TASK",
                       "%s 不能直接 requeue（会与新执行重叠）；请用 cancel" % t["state"])
        if t["state"] == "queued":
            return {"ok": True, "state": "queued", "note": "already queued"}
        state = _requeue(c, t, args.get("reason") or "requeued", args.get("bump") or "agent")
    return {"ok": True, "id": tid, "state": state}

def op_fail_task(store, ctx, args):
    """Runner/Admin 直接把任务置 failed（不可重试的规格错误）。"""
    bad = require_role(ctx, "admin", "runner")
    if bad:
        return bad
    tid = args.get("task")
    reason = (args.get("reason") or "").strip() or "failed"
    with store.tx() as c:
        t = c.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone()
        if not t:
            return err(404, "NO_SUCH_TASK", tid)
        if t["state"] in TERMINAL_STATES:
            return err(409, "ALREADY_TERMINAL", t["state"])
        c.execute("UPDATE tasks SET state='failed', last_error=?, expires_at=NULL, updated_at=?"
                  " WHERE id=? AND state=?", (reason[:2000], now_s(), tid, t["state"]))
        log_event(c, "runner", "fail", tid, reason[:300])
    return {"ok": True, "id": tid, "state": "failed"}


def op_ping(store, ctx, args):
    return {"ok": True, "pid": os.getpid()}


def op_health(store, ctx, args):
    hb = read_json(HEARTBEAT_PATH) or {}
    flags = get_flags(store)
    age = now_ts() - int(hb.get("ts") or 0) if hb else None
    return {"ok": True, "pid": os.getpid(), "sock": SOCK, "db": DB,
            "heartbeat_age": age, "flags": flags}


def op_flags(store, ctx, args):
    rows = store.fetchall("SELECT key,value,updated_by,updated_at,reason FROM control_flags"
                          " ORDER BY key")
    return {"ok": True, "flags": {r["key"]: r["value"] for r in rows},
            "detail": rows}


OPS = {
    "add": op_add, "claim": op_claim, "claim-managed": op_claim_managed,
    "hb": op_hb, "done": op_done, "fail": op_fail, "progress": op_progress,
    "gpu-submit": op_gpu_submit, "hold": op_hold, "free": op_free,
    "flag": op_flag, "cancel": op_cancel, "reopen": op_reopen,
    "requeue": op_requeue, "fail-task": op_fail_task, "reap": op_reap,
    "ping": op_ping, "health": op_health, "flags": op_flags,
}


class Ctl:
    """Runner / Watchdog 的写接口：与 CLI 共用同一个 Store 与事务语义。"""

    def __init__(self, store, app=None):
        self.store = store
        self.app = app

    def flags(self):
        return get_flags(self.store)

    def get_task(self, tid):
        return self.store.fetchone("SELECT * FROM tasks WHERE id=?", (tid,))

    def tasks(self, states):
        q = "SELECT * FROM tasks WHERE state IN (%s)" % ",".join("?" * len(states))
        return self.store.fetchall(q, list(states))

    def claim_managed(self, agent="runner", runner_pid=None):
        r = op_claim_managed(self.store, {"role": "runner", "agent": "runner"},
                             {"agent": agent, "runner_pid": runner_pid or os.getpid()})
        return r if r.get("ok") else None

    def transition(self, tid, from_states, to_state, fencing=None, **fields):
        """CAS 状态推进：WHERE id=? AND state IN (...) [AND fencing_token=?]。"""
        if isinstance(from_states, str):
            from_states = (from_states,)
        actor = fields.pop("_actor", None) or "runner"
        now = now_s()
        sets = ["state=?", "state_entered_at=?", "updated_at=?"]
        vals = [to_state, now_ts(), now]
        for k, v in fields.items():
            sets.append("%s=?" % k)
            vals.append(v)
        sql = "UPDATE tasks SET %s WHERE id=? AND state IN (%s)" % (
            ",".join(sets), ",".join("?" * len(from_states)))
        vals.extend([tid] + list(from_states))
        if fencing is not None:
            sql += " AND fencing_token=?"
            vals.append(fencing)
        with self.store.tx() as c:
            cur = c.execute(sql, vals)
            n = cur.rowcount
            if n == 1:
                log_event(c, actor, "state", tid, "-> %s" % to_state)
        return n == 1

    def update(self, tid, fencing=None, expected_state=None, **fields):
        if not fields:
            return False
        sets = []
        vals = []
        for k, v in fields.items():
            sets.append("%s=?" % k)
            vals.append(v)
        sets.append("updated_at=?")
        vals.append(now_s())
        sql = "UPDATE tasks SET %s WHERE id=?" % ",".join(sets)
        vals.append(tid)
        if fencing is not None:
            sql += " AND fencing_token=?"
            vals.append(fencing)
        if expected_state:
            states = (expected_state,) if isinstance(expected_state, str) else expected_state
            sql += " AND state IN (%s)" % ",".join("?" * len(states))
            vals.extend(states)
        with self.store.tx() as c:
            return c.execute(sql, vals).rowcount == 1

    def requeue(self, task, reason, bump="agent"):
        with self.store.tx() as c:
            return _requeue(c, task, reason, bump)

    def fail(self, task, reason):
        with self.store.tx() as c:
            c.execute("UPDATE tasks SET state='failed', last_error=?, expires_at=NULL,"
                      " updated_at=? WHERE id=? AND state NOT IN ('done','failed','cancelled')",
                      (reason[:2000], now_s(), task["id"]))
            log_event(c, "runner", "fail", task["id"], reason[:300])
        return True

    def record_run(self, task, stage, fencing=None, pid=None, pgid=None,
                   log_path=None, state="running", error=None):
        with self.store.tx() as c:
            cur = c.execute(
                "INSERT INTO task_runs(task_id,stage,attempt,fencing_token,started_at,"
                "pid,pgid,log_path,state,error) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (task["id"], stage, int(task.get("attempts") or 0),
                 int(fencing if fencing is not None else task["fencing_token"]),
                 now_s(), pid, pgid, log_path, state, error))
            return cur.lastrowid

    def finish_run(self, run_id, exit_code=None, state="exited", error=None):
        if not run_id:
            return
        with self.store.tx() as c:
            c.execute("UPDATE task_runs SET ended_at=?, exit_code=?, state=?, error=?"
                      " WHERE id=?", (now_s(), exit_code, state, error, run_id))

    def issue_token(self, task, ttl=7200, allowed=None):
        tid, token, path = issue_worker_token(task["id"], task["fencing_token"],
                                              task["assignee"], ttl, allowed)
        self.update(task["id"], fencing=task["fencing_token"], worker_token_id=tid)
        return tid, token, path

    def revoke_token(self, token_id):
        return revoke_worker_token(token_id)

    def event(self, actor, action, task_id="", detail=""):
        with self.store.tx() as c:
            log_event(c, actor, action, task_id, detail)

    def alert(self, severity, source, key, message, detail=None):
        return deliver_alert(self.store, severity, source, key, message, detail)

    def gpu_jobs(self, tid):
        return self.store.fetchall("SELECT * FROM task_gpu_jobs WHERE task_id=? ORDER BY id", (tid,))

    def close(self):
        self.store.close()



# ---------------------------------------------------------------- 读接口
def board_payload(store):
    t = now_ts()

    def row(r):
        return {"id": r["id"], "title": r["title"], "agent": r["agent"],
                "assignee": r["assignee"], "state": r["state"],
                "project": r["project"] or "",
                "scope": [s for s in (r["scope"] or "").split(",") if s],
                "attempts": r["attempts"],
                "left": max(0, int(r["expires_at"]) - t) if r["expires_at"] else 0}

    running = [row(r) for r in store.fetchall(
        "SELECT * FROM tasks WHERE state IN (%s) ORDER BY claimed_at, created_at" %
        ",".join("?" * len(ACTIVE_STATES)), ACTIVE_STATES)]
    queued = [row(r) for r in store.fetchall(
        "SELECT * FROM tasks WHERE state='queued' ORDER BY priority DESC, created_at")]
    leases = [{"resource": l["resource"], "agent": l["agent"],
               "left": max(0, int(l["expires_at"]) - t)}
              for l in store.fetchall("SELECT * FROM leases ORDER BY resource")]
    stats = {k: 0 for k in ACTIVE_STATES + TERMINAL_STATES + ("queued",)}
    for r in store.fetchall("SELECT state, COUNT(*) n FROM tasks GROUP BY state"):
        stats[r["state"]] = r["n"]
    return {"ok": True, "ts": now_s(), "host": os.uname().nodename,
            "running": running, "queued": queued, "leases": leases, "stats": stats,
            "flags": get_flags(store)}


def cmd_status(a, store):
    print("board  %s   %s" % (DB, now_s()))
    counts = {}
    for r in store.fetchall("SELECT state, COUNT(*) n FROM tasks GROUP BY state"):
        counts[r["state"]] = r["n"]
    print("tasks  " + ("  ".join("%s:%s" % (k, counts[k]) for k in sorted(counts))
                       if counts else "empty"))
    print("\n运行中")
    run = store.fetchall("SELECT * FROM tasks WHERE state IN (%s) ORDER BY claimed_at, created_at" %
                         ",".join("?" * len(ACTIVE_STATES)), ACTIVE_STATES)
    if not run:
        print("  -")
    for r in run:
        owner = r["agent"] or r["assignee"] or "-"
        extra = fmt_left(r["expires_at"]) if r["state"] == "running" else r["state"]
        print("  %s  %-9s %-10s %s" % (r["id"], owner, extra, r["title"]))
    print("\n队列")
    q = store.fetchall("SELECT * FROM tasks WHERE state='queued' ORDER BY priority DESC, created_at")
    if not q:
        print("  -")
    for r in q:
        print("  %s  p%s  %s  [%s]  %s" % (r["id"], r["priority"], r["title"],
                                           r["project"] or "-", r["scope"] or ""))
    print("\n资源租约")
    ls = store.fetchall("SELECT * FROM leases ORDER BY resource")
    if not ls:
        print("  -")
    for l in ls:
        print("  %-30s %-9s %s" % (l["resource"], l["agent"], fmt_left(l["expires_at"])))
    extra = store.fetchall("SELECT key,value FROM control_flags ORDER BY key")
    if extra:
        print("\n控制开关  " + "  ".join("%s=%s" % (r["key"], r["value"]) for r in extra))
    return 0


def cmd_list(a, store):
    q = "SELECT * FROM tasks WHERE 1=1"
    p = []
    if a.state:
        if a.state == "running":
            q += " AND state IN (%s)" % ",".join("?" * len(ACTIVE_STATES))
            p.extend(ACTIVE_STATES)
        else:
            q += " AND state=?"
            p.append(a.state)
    else:
        q += " AND state NOT IN ('done','failed','cancelled')"
    if a.agent:
        q += " AND agent=?"
        p.append(a.agent)
    rows = store.fetchall(q + " ORDER BY priority DESC, created_at ASC", p)
    if a.json:
        print(json.dumps(rows, ensure_ascii=False, indent=2))
        return 0
    for r in rows:
        left = fmt_left(r["expires_at"]) if r["state"] == "running" else "-"
        print("%s  %-8s %-9s %-8s %s  [%s]" % (
            r["id"], r["state"], r["agent"] or "-", left, r["title"], r["project"] or ""))
    return 0


def cmd_show(a, store):
    r = store.fetchone("SELECT * FROM tasks WHERE id=?", (a.task,))
    if not r:
        print("no such task")
        return 1
    for k in r.keys():
        print("%-11s %s" % (k, r[k]))
    print("\nevents:")
    for e in store.fetchall("SELECT ts,actor,action,detail FROM events WHERE task_id=? ORDER BY id",
                            (a.task,)):
        print("  %s  %-9s %-7s %s" % (e["ts"], e["actor"], e["action"], e["detail"]))
    runs = store.fetchall("SELECT * FROM task_runs WHERE task_id=? ORDER BY id", (a.task,))
    if runs:
        print("\nruns:")
        for x in runs:
            print("  #%s %-12s attempt=%s exit=%s pid=%s %s" % (
                x["id"], x["stage"], x["attempt"], x["exit_code"], x["pid"], x["error"] or ""))
    jobs = store.fetchall("SELECT * FROM task_gpu_jobs WHERE task_id=? ORDER BY id", (a.task,))
    if jobs:
        print("\ngpu jobs:")
        for x in jobs:
            print("  %s @%s %s %s" % (x["job_id"], x["gpu_host"], x["state"], x["error"] or ""))
    return 0


def cmd_log(a, store):
    for e in store.fetchall("SELECT * FROM events ORDER BY id DESC LIMIT ?", (a.limit,)):
        print("%s  %-9s %-12s %-9s %s" % (
            e["ts"], e["actor"], e["action"], e["task_id"], (e["detail"] or "")[:110]))
    return 0


# ---------------------------------------------------------------- RPC 客户端/服务
def socket_alive(timeout=0.8):
    if not os.path.exists(SOCK):
        return False
    try:
        s = socket_connect(timeout)
        try:
            s.sendall(b'{"cmd":"ping"}\n')
            data = s.recv(4096)
            return b'"ok": true' in data or b'"ok":true' in data
        finally:
            s.close()
    except OSError:
        return False


def socket_connect(timeout=5.0):
    import socket as _socket
    s = _socket.socket(_socket.AF_UNIX, _socket.SOCK_STREAM)
    s.settimeout(timeout)
    s.connect(SOCK)
    return s


def rpc_call(cmd, args, token=None, timeout=20.0):
    s = socket_connect(timeout)
    try:
        payload = {"v": 1, "cmd": cmd, "args": args, "token": token}
        s.sendall((json.dumps(payload, ensure_ascii=False) + "\n").encode())
        buf = b""
        while b"\n" not in buf:
            chunk = s.recv(65536)
            if not chunk:
                break
            buf += chunk
            if len(buf) > 4 << 20:
                break
        if not buf.strip():
            return {"ok": False, "code": 502, "reason": "EMPTY_RESPONSE"}
        return json.loads(buf.decode("utf-8").split("\n", 1)[0])
    except (OSError, ValueError) as e:
        return {"ok": False, "code": 502, "reason": "RPC_FAILED", "detail": str(e)}
    finally:
        s.close()


class RpcServer(threading.Thread):
    def __init__(self, app):
        super().__init__(daemon=True, name="teamq-rpc")
        self.app = app
        self.stop = threading.Event()
        self.srv = None

    def run(self):
        import socket as _socket
        with contextlib.suppress(OSError):
            os.unlink(SOCK)
        srv = _socket.socket(_socket.AF_UNIX, _socket.SOCK_STREAM)
        srv.bind(SOCK)
        os.chmod(SOCK, 0o600)
        srv.listen(64)
        srv.settimeout(1.0)
        self.srv = srv
        while not self.stop.is_set():
            try:
                conn, _ = srv.accept()
            except _socket.timeout:
                continue
            except OSError:
                break
            t = threading.Thread(target=self._handle_conn, args=(conn,), daemon=True)
            t.start()
        with contextlib.suppress(OSError):
            srv.close()

    def _handle_conn(self, conn):
        try:
            conn.settimeout(20.0)
            buf = b""
            while b"\n" not in buf and len(buf) < (4 << 20):
                chunk = conn.recv(65536)
                if not chunk:
                    break
                buf += chunk
            if not buf.strip():
                return
            req = json.loads(buf.decode("utf-8").split("\n", 1)[0])
            resp = self.app.dispatch(req.get("cmd") or "", req.get("args") or {},
                                     req.get("token"), via="rpc")
            out = json.dumps(resp, ensure_ascii=False)
            conn.sendall((out + "\n").encode())
        except Exception as e:  # noqa: BLE001
            with contextlib.suppress(OSError):
                conn.sendall((json.dumps({"ok": False, "code": 500, "reason": "SERVER_ERROR",
                                          "detail": str(e)}) + "\n").encode())
        finally:
            with contextlib.suppress(OSError):
                conn.close()


# ---------------------------------------------------------------- HTTP（只读）
def make_http_server(app, host, port):
    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            pass

        def _send(self, code, ctype, body):
            try:
                self.send_response(code)
                self.send_header("Content-Type", ctype)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Access-Control-Allow-Origin", "*")
                self.send_header("Cache-Control", "no-cache, no-store, must-revalidate")
                self.end_headers()
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def do_POST(self):
            self._send(405, "text/plain; charset=utf-8", b"read-only")

        def do_GET(self):
            path = urllib.parse.urlparse(self.path).path
            try:
                store = app.store
                if path in ("/board.json", "/api/board", "/status.json"):
                    body = json.dumps(board_payload(store), ensure_ascii=False).encode()
                    self._send(200, "application/json; charset=utf-8", body)
                elif path == "/healthz":
                    hb = read_json(HEARTBEAT_PATH) or {}
                    body = json.dumps({"ok": True, "pid": os.getpid(),
                                       "heartbeat_age": now_ts() - int(hb.get("ts") or 0)},
                                      ensure_ascii=False).encode()
                    self._send(200, "application/json; charset=utf-8", body)
                elif path in ("/", "/index.html"):
                    body = app.dash_html().encode("utf-8")
                    self._send(200, "text/html; charset=utf-8", body)
                else:
                    self._send(404, "text/plain; charset=utf-8", b"404")
            except Exception as e:  # noqa: BLE001
                self._send(500, "application/json; charset=utf-8",
                           json.dumps({"ok": False, "error": str(e)}, ensure_ascii=False).encode())

    srv = ThreadingHTTPServer((host, port), H)
    srv.daemon_threads = True
    return srv


# ---------------------------------------------------------------- 看板 HTML
AGENT_COLOR = {
    "claude": "#d97757", "codex": "#10a37f", "opencode": "#3b82f6",
    "cursor": "#7c6cf0", "aider": "#eab308", "agent": "#4f46e5",
    "worker": "#14b8a6", "runner": "#94a3b8",
}


def _bar(epoch, ttl_hint=7200):
    if not epoch:
        return ""
    left = max(0, int(epoch) - now_ts())
    pct = min(100, int(100 * left / max(1, ttl_hint)))
    color = "#22c55e" if pct > 40 else ("#f59e0b" if pct > 15 else "#ef4444")
    return '<div class="bar"><i style="width:%d%%;background:%s"></i></div>' % (pct, color)


def dash_html(store):
    import html as H
    tasks = store.fetchall("SELECT * FROM tasks ORDER BY state, priority DESC, created_at")
    leases = store.fetchall("SELECT * FROM leases ORDER BY resource")
    active = [t for t in tasks if t["state"] in ACTIVE_STATES]
    queued = [t for t in tasks if t["state"] == "queued"]
    done = [t for t in tasks if t["state"] == "done"]
    failed = [t for t in tasks if t["state"] == "failed"]

    def chip(agent):
        col = AGENT_COLOR.get(agent or "", "#888")
        return '<span class="chip" style="--c:%s">%s</span>' % (col, H.escape(agent or "-"))

    def card(t, show_ttl=True):
        scope = "".join("<code>%s</code>" % H.escape(s)
                        for s in (t["scope"] or "").split(",") if s)
        ttl = _bar(t["expires_at"]) if (show_ttl and t["state"] == "running") else ""
        meta = "%s · %s 次 · %s" % (H.escape(t["project"] or ""), t["attempts"],
                                    H.escape(t["state"]))
        return ('<div class="card"><div class="row"><span class="id">%s</span>%s</div>'
                '<div class="title">%s</div><div class="meta">%s</div>%s%s</div>' % (
                    t["id"], chip(t["agent"] or t["assignee"]), H.escape(t["title"]),
                    meta, scope, ttl))

    flags = get_flags(store)
    tpl = """<!doctype html><html lang="zh"><head><meta charset="utf-8">
<meta http-equiv="refresh" content="5"><title>teamq 任务板</title>
<style>
 :root{color-scheme:dark}
 body{margin:0;padding:20px 24px;background:#141418;color:#e8e8ec;
   font:14px/1.5 -apple-system,"PingFang SC",system-ui,sans-serif}
 h1{font-size:16px;margin:0 0 2px;letter-spacing:.3px}
 .sub{color:#8a8a96;font-size:12px;margin-bottom:18px}
 .grid{display:grid;grid-template-columns:1.4fr 1fr .9fr;gap:18px;align-items:start}
 @media(max-width:820px){.grid{grid-template-columns:1fr}}
 h2{font-size:12px;text-transform:uppercase;letter-spacing:1px;color:#8a8a96;
   margin:0 0 10px;font-weight:600}
 .card{background:#1c1c22;border:1px solid #2a2a33;border-radius:10px;padding:10px 12px;margin-bottom:8px}
 .row{display:flex;justify-content:space-between;align-items:center;gap:8px}
 .id{font:11px ui-monospace,monospace;color:#6b6b78}
 .chip{font-size:11px;padding:1px 8px;border-radius:999px;color:var(--c);
   background:color-mix(in srgb,var(--c) 16%,transparent);border:1px solid color-mix(in srgb,var(--c) 35%,transparent)}
 .title{margin-top:4px;font-weight:500}
 .meta{color:#8a8a96;font-size:12px}
 code{display:inline-block;font:11px ui-monospace,monospace;color:#9aa0b5;
   background:#22222a;border-radius:4px;padding:1px 6px;margin:4px 4px 0 0}
 .bar{height:3px;background:#2a2a33;border-radius:2px;margin-top:8px;overflow:hidden}
 .bar i{display:block;height:100%}
 .empty{color:#5c5c68;font-size:13px;padding:6px 0}
 .kv{display:flex;justify-content:space-between;font-size:13px;padding:6px 0;border-bottom:1px solid #26262e}
 .kv:last-child{border:0}
 .num{color:#e8e8ec;font-variant-numeric:tabular-nums}
</style></head><body>
<h1>teamq · 跨 agent 任务板</h1>
<div class="sub">{{TS}} · 自动刷新 5s · {{DB}} · DISPATCH={{DISPATCH}} WATCHDOG={{WATCHDOG}} ALERTS={{ALERTS}}</div>
<div class="grid">
  <div><h2>运行中 {{N_ACTIVE}}</h2>{{ACTIVE}}</div>
  <div><h2>队列 {{N_QUEUED}}</h2>{{QUEUED}}</div>
  <div><h2>资源租约 {{N_LEASES}}</h2>{{LEASES}}
    <h2 style="margin-top:22px">战绩</h2>
    <div class="kv"><span>已完成</span><span class="num">{{N_DONE}}</span></div>
    <div class="kv"><span>失败封存</span><span class="num">{{N_FAILED}}</span></div>
  </div>
</div></body></html>"""
    repl = {
        "TS": now_s(), "DB": H.escape(DB),
        "DISPATCH": flags.get("DISPATCH_ENABLED"),
        "WATCHDOG": flags.get("WATCHDOG_ENABLED"),
        "ALERTS": flags.get("ALERTS_ENABLED"),
        "N_ACTIVE": len(active),
        "ACTIVE": "".join(card(t) for t in active) or '<div class="empty">没有 agent 在跑</div>',
        "N_QUEUED": len(queued),
        "QUEUED": "".join(card(t, False) for t in queued) or '<div class="empty">队列空</div>',
        "N_LEASES": len(leases),
        "LEASES": "".join('<div class="kv"><span>%s</span><span class="num">%s · %s</span></div>' % (
            H.escape(l["resource"]), H.escape(l["agent"]), fmt_left(l["expires_at"]))
            for l in leases) or '<div class="empty">没有独占资源</div>',
        "N_DONE": len(done), "N_FAILED": len(failed),
    }
    for k, v in repl.items():
        tpl = tpl.replace("{{%s}}" % k, str(v))
    return tpl


def cmd_dash(a, store):
    out = a.out or os.path.join(ROOT, "dashboard.html")
    atomic_write(out, dash_html(store), 0o644)
    print(out)
    if a.open:
        subprocess.run(["open", out], check=False)
    return 0


# ---------------------------------------------------------------- CLI 调用路径
def daemon_lock_free():
    with contextlib.suppress(OSError):
        os.makedirs(ROOT, mode=0o700, exist_ok=True)
    f = open(LOCK_PATH, "a+")
    try:
        fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(f.fileno(), fcntl.LOCK_UN)
        return True
    except OSError:
        return False
    finally:
        f.close()


def invoke(cmd, args, token=None):
    token = token or os.environ.get("TEAMQ_TOKEN")
    ctx = role_for(token)
    if cmd in READ_OPS:
        if socket_alive():
            resp = rpc_call(cmd, args, token)
            if resp.get("code") not in (502, None):
                return resp
        store = Store(DB)
        return OPS[cmd](store, ctx, args) if cmd in OPS else {"ok": False, "reason": "bad read op"}
    # 写命令
    if socket_alive():
        return rpc_call(cmd, args, token)
    if not daemon_lock_free():
        return {"ok": False, "code": 503, "reason": "DAEMON_LOCK_HELD_BUT_SOCKET_DEAD"}
    # 离线管理员：拿到同一把 daemon 锁后才允许直接写
    f = open(LOCK_PATH, "a+")
    try:
        fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        f.close()
        return {"ok": False, "code": 503, "reason": "DAEMON_LOCK_HELD"}
    store = Store(DB, writer=True)
    try:
        ensure_schema(store, actor="offline")
        return OPS[cmd](store, ctx, args)
    finally:
        store.close()
        fcntl.flock(f.fileno(), fcntl.LOCK_UN)
        f.close()


def _print_json(d):
    print(json.dumps(d, ensure_ascii=False))
    if d.get("rc") is not None:
        return int(d["rc"])
    return 0 if d.get("ok") else 2


# ---------------------------------------------------------------- daemon
class App:
    def __init__(self, a):
        self.a = a
        self.tick_s = float(a.tick_s)
        self.wd_tick_s = float(a.wd_tick_s)
        self.stop = threading.Event()
        self.store = Store(DB, writer=True)
        self.rpc = None
        self.http = None
        self.runner = None
        self.last_tick = now_ts()
        self.lock_file = None
        self.started_at = now_s()
        self.db_path = DB
        self.sock_path = SOCK
        self.log_dir = LOG_DIR
        self.gpuq_root = GPUQ_ROOT
        self.agents_file = AGENTS_FILE
        self.teamq_py = os.path.abspath(__file__)
        self.ctl = Ctl(self.store, self)

    # ---- dispatch（RPC 与 CLI 共用）
    def dash_html(self):
        return dash_html(self.store)

    def dispatch(self, cmd, args, token, via="local"):
        ctx = role_for(token)
        if ctx.get("role") == "expired":
            return err(401, "TOKEN_EXPIRED", "worker token expired")
        if ctx.get("role") == "unknown":
            return err(401, "UNAUTHORIZED")
        if cmd == "ping":
            return op_ping(self.store, ctx, args)
        fn = OPS.get(cmd)
        if not fn:
            return err(400, "UNKNOWN_CMD", cmd)
        if ctx.get("role") == "worker" and cmd not in (ctx.get("allowed") or set()):
            return err(403, "FORBIDDEN", "worker token not allowed for %s" % cmd)
        if cmd in ("claim-managed", "requeue", "fail-task") and via == "local" \
                and ctx.get("role") not in ("admin", "runner"):
            return err(403, "FORBIDDEN")
        try:
            return fn(self.store, ctx, args)
        except sqlite3.OperationalError as e:
            return err(503, "DB_BUSY", str(e))
        except Exception as e:  # noqa: BLE001
            return err(500, "INTERNAL", "%s: %s" % (type(e).__name__, e))

    # ---- 生命周期
    def start(self):
        ensure_root()
        ensure_tokens()
        migrated, info = ensure_schema(self.store, actor="daemon")
        with self.store.tx() as c:
            log_event(c, "daemon", "start", "",
                      "pid=%s migrated=%s v%s" % (os.getpid(), migrated, SCHEMA_VERSION))
        self.rpc = RpcServer(self)
        self.rpc.start()
        if not self.a.no_http:
            try:
                self.http = make_http_server(self, self.a.host, self.a.port)
                threading.Thread(target=self.http.serve_forever, daemon=True,
                                 name="teamq-http").start()
            except OSError as e:
                print("teamq daemon: http %s:%s unavailable (%s)" % (self.a.host, self.a.port, e),
                      flush=True)
                self.http = None
        import teamq_runner
        self.runner = teamq_runner.Runner(self)
        self.wd = threading.Thread(target=self._watchdog_loop, daemon=True, name="teamq-wd")
        self.wd.start()
        try:
            self.runner.reconcile()
        except Exception as e:  # noqa: BLE001
            deliver_alert(self.store, "error", "daemon", "reconcile-failed",
                          "启动对账失败：%s" % e, {"error": str(e)})
        print("teamq daemon pid=%s sock=%s db=%s http=%s tick=%ss" % (
            os.getpid(), SOCK, DB, "off" if self.a.no_http else
            "%s:%s" % (self.a.host, self.a.port), self.tick_s), flush=True)

    def run(self):
        while not self.stop.is_set():
            started = time.time()
            self.last_tick = now_ts()
            try:
                atomic_write_json(HEARTBEAT_PATH,
                                  {"ts": self.last_tick, "pid": os.getpid(),
                                   "loop_count": self.loop_n if hasattr(self, "loop_n") else 0,
                                   "started_at": self.started_at})
            except OSError as e:
                # 磁盘满/目录权限异常不能拖垮整个 daemon：继续调度，只告警
                with contextlib.suppress(Exception):
                    deliver_alert(self.store, "error", "daemon", "heartbeat-write",
                                  "心跳文件写入失败：%s" % e)
            self.loop_n = getattr(self, "loop_n", 0) + 1
            try:
                with self.store.tx() as c:
                    expire_stale(c)
                self.runner.tick()
            except Exception as e:  # noqa: BLE001
                with contextlib.suppress(Exception):
                    deliver_alert(self.store, "error", "daemon", "tick-failed",
                                  "Runner tick 异常：%s" % e, {"error": str(e)})
            elapsed = time.time() - started
            self.stop.wait(max(0.1, self.tick_s - elapsed))

    def shutdown(self):
        self.stop.set()
        if self.rpc:
            self.rpc.stop.set()
        if self.http:
            with contextlib.suppress(Exception):
                self.http.shutdown()
        if self.runner:
            with contextlib.suppress(Exception):
                self.runner.shutdown()
        with contextlib.suppress(Exception):
            with self.store.tx() as c:
                log_event(c, "daemon", "stop", "", "pid=%s" % os.getpid())
        self.store.close()
        with contextlib.suppress(OSError):
            os.unlink(SOCK)

    # ---- watchdog
    def _watchdog_loop(self):
        while not self.stop.is_set():
            try:
                self.watchdog_tick()
            except Exception as e:  # noqa: BLE001
                with contextlib.suppress(Exception):
                    deliver_alert(self.store, "error", "watchdog", "watchdog-crash",
                                  "Watchdog 自身异常：%s" % e, {"error": str(e)})
            self.stop.wait(self.wd_tick_s)

    def watchdog_tick(self):
        flags = get_flags(self.store)
        rec = {"ts": now_s(), "enabled": flags.get("WATCHDOG_ENABLED") == "1",
               "alerts": flags.get("ALERTS_ENABLED") == "1", "checks": {}}
        if flags.get("WATCHDOG_ENABLED") != "1":
            rec["checks"]["skipped"] = "WATCHDOG_ENABLED=0"
            atomic_write_json(WATCHDOG_PATH, rec, 0o644)
            return rec
        # 1) 主循环心跳
        age = now_ts() - int(self.last_tick or 0)
        rec["checks"]["main_loop_age_s"] = age
        if age > max(30, self.wd_tick_s * 3):
            deliver_alert(self.store, "error", "watchdog", "main-loop-stall",
                          "daemon 主循环 %ss 未推进（阈值 %ss）" % (age, int(self.wd_tick_s * 3)))
        # 2) DB 可写（独立连接，短超时）
        try:
            c = sqlite3.connect(DB, timeout=2.0, isolation_level=None)
            c.execute("PRAGMA busy_timeout=2000")
            c.execute("BEGIN IMMEDIATE")
            c.execute("SELECT 1")
            c.execute("ROLLBACK")
            c.close()
            rec["checks"]["db_writable"] = True
        except sqlite3.Error as e:
            rec["checks"]["db_writable"] = False
            deliver_alert(self.store, "error", "watchdog", "db-not-writable",
                          "数据库不可写：%s" % e)
        # 3) socket 权限
        try:
            st = os.stat(SOCK)
            rec["checks"]["socket_mode"] = oct(st.st_mode & 0o777)
            if (st.st_mode & 0o777) != 0o600:
                deliver_alert(self.store, "warn", "watchdog", "socket-mode",
                              "socket 权限为 %s，应为 0600" % oct(st.st_mode & 0o777))
        except OSError:
            rec["checks"]["socket_mode"] = None
            deliver_alert(self.store, "warn", "watchdog", "socket-missing", "socket 文件不存在")
        # 4) 任务超时（runner 会处理；这里独立复核并告警）
        now = now_ts()
        stuck = []
        for t in self.store.fetchall(
                "SELECT * FROM tasks WHERE state IN ('running_agent','waiting_gpu','verifying')"):
            base = t["worker_started_at"] or t["last_progress_at"] or t["state_entered_at"] or now
            limit = t["agent_timeout_s"] if t["state"] == "running_agent" else (
                t["gpu_timeout_s"] if t["state"] == "waiting_gpu" else t["verify_timeout_s"])
            if now - int(base) > int(limit or 600) + 60:
                stuck.append(t["id"])
                deliver_alert(self.store, "warn", "watchdog", "task-timeout:%s" % t["id"],
                              "任务 %s 状态 %s 超过 %ss" % (t["id"], t["state"], limit))
        rec["checks"]["stuck_tasks"] = stuck
        rec["checks"]["flags"] = flags
        atomic_write_json(WATCHDOG_PATH, rec, 0o644)
        return rec


def cmd_daemon(a):
    ensure_root()
    lockf = open(LOCK_PATH, "a+")
    try:
        fcntl.flock(lockf.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print("teamq daemon: another instance holds %s; exit" % LOCK_PATH, flush=True)
        lockf.close()
        return 0
    lockf.seek(0)
    lockf.truncate()
    lockf.write("%d %s\n" % (os.getpid(), now_s()))
    lockf.flush()
    app = App(a)
    app.lock_file = lockf

    def _sig(signum, frame):
        app.stop.set()

    signal.signal(signal.SIGTERM, _sig)
    signal.signal(signal.SIGINT, _sig)
    try:
        app.start()
        app.run()
    finally:
        app.shutdown()
    return 0


# ---------------------------------------------------------------- 数据库维护
def cmd_db(a, store):
    if a.action == "backup":
        if not os.path.exists(DB):
            print("no database")
            return 1
        name = "board.db.manual-%s" % time.strftime("%Y%m%d-%H%M%S")
        path = backup_db(DB, os.path.join(BACKUP_DIR, name))
        print(path)
        return 0
    if a.action == "list":
        for n in sorted(os.listdir(BACKUP_DIR)) if os.path.isdir(BACKUP_DIR) else []:
            p = os.path.join(BACKUP_DIR, n)
            print("%s  %s B" % (n, os.path.getsize(p) if os.path.exists(p) else "?"))
        return 0
    if a.action == "verify":
        with store.ro() as c:
            print("integrity:", c.execute("PRAGMA integrity_check").fetchone()[0])
            print("user_version:", c.execute("PRAGMA user_version").fetchone()[0])
            print("tasks:", c.execute("SELECT COUNT(*) FROM tasks").fetchone()[0])
            print("events:", c.execute("SELECT COUNT(*) FROM events").fetchone()[0])
            print("checksum:", _checksum_tasks(c))
            print("flags:", {r["key"]: r["value"] for r in c.execute("SELECT key,value FROM control_flags")})
        return 0
    if a.action == "restore":
        if not a.path or not os.path.exists(a.path):
            print("usage: teamq.py db restore <backup.db>  (requires daemon stopped)")
            return 2
        if not daemon_lock_free():
            print("refuse: daemon is running; stop it first", file=sys.stderr)
            return 5
        src_check = sqlite3.connect("file:%s?mode=ro" % a.path, uri=True)
        try:
            src_ok = src_check.execute("PRAGMA integrity_check").fetchone()[0]
        finally:
            src_check.close()
        if src_ok != "ok":
            print("refuse: backup integrity_check=%s" % src_ok, file=sys.stderr)
            return 2
        for suffix in ("-wal", "-shm"):
            with contextlib.suppress(OSError):
                os.unlink(DB + suffix)
        src = sqlite3.connect("file:%s?mode=ro" % a.path, uri=True)
        dst = sqlite3.connect(DB)
        try:
            with dst:
                src.backup(dst)
        finally:
            src.close()
            dst.close()
        print("restored %s -> %s" % (a.path, DB))
        return 0
    print("unknown db action")
    return 2


# ---------------------------------------------------------------- CLI
def build_parser():
    p = argparse.ArgumentParser(prog="teamq", description="跨工具共享任务板 / 单写者 daemon")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("add", help="新建任务")
    s.add_argument("title")
    s.add_argument("--project")
    s.add_argument("--scope", help="逗号分隔：path:~/a, file:/x/y.png, gpu:gpu-a, port:8788, svc:foo, model:wan@gpu-a")
    s.add_argument("--body")
    s.add_argument("--priority", type=int, default=0)
    s.add_argument("--by", default=os.environ.get("TEAMQ_AGENT", "?"))
    s.add_argument("--mode", choices=("manual", "managed"), default=None)
    s.add_argument("--execution-mode", dest="execution_mode", choices=("manual", "managed"))
    s.add_argument("--assignee")
    s.add_argument("--idempotency-key")
    s.add_argument("--workdir")
    s.add_argument("--prompt-file")
    s.add_argument("--verify-cmd")
    s.add_argument("--post-agent-prompt")
    s.add_argument("--gpu-host")
    s.add_argument("--depends-on")
    s.add_argument("--agent-timeout-s", type=int, default=1800)
    s.add_argument("--stall-timeout-s", type=int, default=600)
    s.add_argument("--gpu-timeout-s", type=int, default=14400)
    s.add_argument("--verify-timeout-s", type=int, default=300)
    s.add_argument("--max-attempts", type=int, default=MAX_ATTEMPTS)
    s.add_argument("--agent-cmd")
    s.add_argument("--parent-task-id")
    s.add_argument("--json", action="store_true")
    s.add_argument("--token")

    s = sub.add_parser("claim", help="原子领取手工任务")
    s.add_argument("--agent", required=True)
    s.add_argument("--task")
    s.add_argument("--title")
    s.add_argument("--ttl", type=int, default=1800)
    s.add_argument("--token")

    s = sub.add_parser("claim-managed", help="Runner 领取 managed 任务")
    s.add_argument("--runner-pid", type=int)
    s.add_argument("--token")

    s = sub.add_parser("hb", help="续租 / 上报心跳")
    s.add_argument("task")
    s.add_argument("--agent")
    s.add_argument("--ttl", type=int, default=1800)
    s.add_argument("--note")
    s.add_argument("--token")

    s = sub.add_parser("done", help="完成（手工任务，必须带证据）")
    s.add_argument("task")
    s.add_argument("--agent")
    s.add_argument("--proof")
    s.add_argument("--result")
    s.add_argument("--token")

    s = sub.add_parser("fail", help="失败退回队列")
    s.add_argument("task")
    s.add_argument("--agent")
    s.add_argument("--reason")
    s.add_argument("--token")

    s = sub.add_parser("progress", help="Worker 上报进展 / 推进状态")
    s.add_argument("task")
    s.add_argument("--state", choices=("running_agent", "waiting_gpu", "verifying"))
    s.add_argument("--note")
    s.add_argument("--result")
    s.add_argument("--proof")
    s.add_argument("--token")

    s = sub.add_parser("gpu-submit", help="登记 GPUQ Job 关联（不做幂等提交）")
    s.add_argument("task")
    s.add_argument("--job-id", required=True)
    s.add_argument("--gpu-host", required=True)
    s.add_argument("--out-dir")
    s.add_argument("--token")

    s = sub.add_parser("hold", help="占独占资源")
    s.add_argument("resource")
    s.add_argument("--agent")
    s.add_argument("--ttl", type=int, default=3600)
    s.add_argument("--task")
    s.add_argument("--note")
    s.add_argument("--token")

    s = sub.add_parser("free", help="释放资源")
    s.add_argument("resource")
    s.add_argument("--agent")
    s.add_argument("--force", action="store_true")
    s.add_argument("--token")

    s = sub.add_parser("flag", help="读写控制开关（仅 admin）")
    s.add_argument("key", nargs="?", choices=FLAG_KEYS)
    s.add_argument("--value")
    s.add_argument("--reason")
    s.add_argument("--token")

    s = sub.add_parser("cancel", help="取消任务")
    s.add_argument("task")
    s.add_argument("--reason")
    s.add_argument("--token")

    s = sub.add_parser("reopen", help="重开终态任务（新建关联任务）")
    s.add_argument("task")
    s.add_argument("--token")

    s = sub.add_parser("requeue", help="退回队列（Runner/Admin 维护用）")
    s.add_argument("task")
    s.add_argument("--reason")
    s.add_argument("--bump", choices=("agent", "verify", "gpu"), default="agent")
    s.add_argument("--token")

    s = sub.add_parser("fail-task", help="直接置 failed（不可重试的规格错误）")
    s.add_argument("task")
    s.add_argument("--reason")
    s.add_argument("--token")

    s = sub.add_parser("list", help="列任务")
    s.add_argument("--state")
    s.add_argument("--agent")
    s.add_argument("--json", action="store_true")

    s = sub.add_parser("show", help="任务详情+事件")
    s.add_argument("task")

    s = sub.add_parser("status", help="总览")
    s = sub.add_parser("reap", help="回收过期占用（daemon 负责，保留兼容）")
    s = sub.add_parser("log", help="事件流")
    s.add_argument("--limit", type=int, default=30)
    s = sub.add_parser("agents", help="列出认可的名字")
    s = sub.add_parser("serve", help="独立 HTTP 服务（兼容旧用法）")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8791)
    s = sub.add_parser("dash", help="生成 HTML 看板")
    s.add_argument("--out")
    s.add_argument("--open", action="store_true")

    s = sub.add_parser("health", help="健康检查（外部看门狗用，退出码 0=正常）")
    s.add_argument("--json", action="store_true")

    s = sub.add_parser("db", help="数据库备份 / 校验 / 恢复")
    s.add_argument("action", choices=("backup", "list", "verify", "restore"))
    s.add_argument("path", nargs="?")

    s = sub.add_parser("daemon", help="单写者 daemon：Socket RPC + 只读 HTTP + Runner + Watchdog")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8791)
    s.add_argument("--tick-s", type=float, default=5.0)
    s.add_argument("--wd-tick-s", type=float, default=60.0)
    s.add_argument("--max-agents", type=int, default=4)
    s.add_argument("--no-http", action="store_true")
    return p


def main():
    p = build_parser()
    a = p.parse_args()
    token = getattr(a, "token", None)
    if a.cmd == "daemon":
        return cmd_daemon(a)
    if a.cmd == "serve":
        return cmd_serve(a)
    if a.cmd in ("status", "list", "show", "log", "dash", "db", "health"):
        store = Store(DB)
        if a.cmd == "status":
            return cmd_status(a, store)
        if a.cmd == "list":
            return cmd_list(a, store)
        if a.cmd == "show":
            return cmd_show(a, store)
        if a.cmd == "log":
            return cmd_log(a, store)
        if a.cmd == "dash":
            return cmd_dash(a, store)
        if a.cmd == "db":
            return cmd_db(a, store)
        if a.cmd == "health":
            return cmd_health(a)
    if a.cmd == "agents":
        print(" ".join(AGENTS))
        return 0
    if a.cmd == "reap":
        r = invoke("reap", {}, token)
        return _print_json(r)
    args = {k: v for k, v in vars(a).items() if k not in ("cmd", "func", "token")}
    r = invoke(a.cmd, args, token)
    if a.cmd == "add" and r.get("ok") and not args.get("json"):
        print(r["id"])  # 兼容 v0：add 只打印任务 id
        return 0
    return _print_json(r)


def cmd_health(a):
    hb = read_json(HEARTBEAT_PATH) or {}
    alive = socket_alive()
    age = now_ts() - int(hb.get("ts") or 0) if hb else None
    flags = get_flags(Store(DB))
    wd = read_json(WATCHDOG_PATH) or {}
    ok = bool(alive) and age is not None and age < 120
    out = {"ok": ok, "daemon_alive": alive, "pid": hb.get("pid"),
           "heartbeat_age": age, "flags": flags,
           "watchdog": wd.get("ts"), "db": DB}
    if a.json:
        print(json.dumps(out, ensure_ascii=False))
    else:
        print("teamq health: %s  daemon=%s pid=%s heartbeat=%ss flags=%s" % (
            "OK" if ok else "DEGRADED", alive, hb.get("pid"), age,
            " ".join("%s=%s" % (k, flags.get(k)) for k in FLAG_KEYS)))
    return 0 if ok else 1


def cmd_serve(a):
    """兼容旧用法：独立只读 HTTP（不写库，不需要 daemon 锁）。"""
    store = Store(DB)
    app = type("_P", (), {"store": store, "dash_html": lambda self: dash_html(store)})()
    try:
        srv = make_http_server(app, a.host, a.port)
    except OSError as e:
        print("teamq serve: %s:%s 已被占用（%s），本实例退出" % (a.host, a.port, e), flush=True)
        return 0
    print("teamq serve on http://%s:%s/board.json  (db=%s)" % (a.host, a.port, DB), flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main() or 0)
