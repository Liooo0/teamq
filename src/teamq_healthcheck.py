#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""teamq_healthcheck — TeamQ daemon 的外部健康检查（不依赖 daemon 内部线程）。

为什么需要它
    内部 Watchdog 线程和 daemon 在同一个进程里。如果整个进程卡死（GIL/死锁/被挂起），
    内部线程也一起停摆。所以必须有一个外部进程定期从"外面"看：
      - daemon_heartbeat.json 是否还在更新
      - Unix Socket 是否还能 ping 通
      - 数据库是否还能写（BEGIN IMMEDIATE）
      - WATCHDOG_ENABLED / ALERTS_ENABLED 是否被关掉

用法
    python3 teamq_healthcheck.py            # 有问题时退出码 1，并打印原因
    python3 teamq_healthcheck.py --json
    WD_NO_PUSH=1 python3 teamq_healthcheck.py   # 只检查不推送

环境变量
    TEAMQ_DB / TEAMQ_SOCK   与 daemon 相同
    TEAMQ_ALERT_CMD         可选：自定义推送命令（stdin 收到 JSON）
    WD_NO_PUSH=1            禁止推送
"""

import argparse
import json
import os
import socket
import sqlite3
import subprocess
import sys
import time
import urllib.request

HOME = os.path.expanduser("~")
DB = os.environ.get("TEAMQ_DB") or os.path.join(HOME, ".teamq", "board.db")
ROOT = os.path.dirname(os.path.abspath(DB))
SOCK = os.environ.get("TEAMQ_SOCK") or os.path.join(ROOT, "teamq.sock")
HEARTBEAT = os.path.join(ROOT, "daemon_heartbeat.json")
WATCHDOG = os.path.join(ROOT, "watchdog.json")
WXPUSHER_ENV = os.environ.get("WD_WXPUSHER_ENV", os.path.join(HOME, ".teamq/wxpusher.env"))
DEFAULT_FLAGS = {"DISPATCH_ENABLED": "0", "WATCHDOG_ENABLED": "1", "ALERTS_ENABLED": "1"}


def read_json(path, default=None):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def flags():
    d = dict(DEFAULT_FLAGS)
    c = None
    try:
        try:
            c = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=3.0)
            c.execute("SELECT 1 FROM sqlite_master LIMIT 1")
        except sqlite3.Error:
            if c is not None:
                c.close()
            c = sqlite3.connect(DB, timeout=3.0)
            c.execute("PRAGMA query_only=ON")
        for k, v in c.execute("SELECT key,value FROM control_flags"):
            d[k] = v
    except sqlite3.Error:
        pass
    finally:
        if c is not None:
            c.close()
    return d


def socket_ping(timeout=2.0):
    try:
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        s.settimeout(timeout)
        s.connect(SOCK)
        s.sendall(b'{"cmd":"ping"}\n')
        data = s.recv(4096)
        s.close()
        return b'"ok": true' in data or b'"ok":true' in data
    except OSError:
        return False


def db_writable(timeout=2.0):
    try:
        c = sqlite3.connect(DB, timeout=timeout, isolation_level=None)
        c.execute("PRAGMA busy_timeout=%d" % int(timeout * 1000))
        c.execute("BEGIN IMMEDIATE")
        c.execute("SELECT 1")
        c.execute("ROLLBACK")
        c.close()
        return True
    except sqlite3.Error:
        return False


def push_wx(title, body):
    if os.environ.get("WD_NO_PUSH"):
        return False, "WD_NO_PUSH"
    cmd = os.environ.get("TEAMQ_ALERT_CMD")
    if cmd:
        try:
            r = subprocess.run(cmd, shell=True, input=body, text=True, timeout=20,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            return r.returncode == 0, "cmd rc=%s" % r.returncode
        except Exception as e:  # noqa: BLE001
            return False, str(e)[:120]
    creds = {}
    try:
        with open(WXPUSHER_ENV) as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    creds[k.strip()] = v.strip()
    except OSError:
        return False, "no credentials"
    token, uid = creds.get("WXPUSHER_APP_TOKEN"), creds.get("WXPUSHER_UID")
    if not token or not uid:
        return False, "no credentials"
    payload = json.dumps({"appToken": token, "content": body, "summary": title,
                          "contentType": 1, "uids": [uid]}).encode()
    req = urllib.request.Request("https://wxpusher.zjiecode.com/api/send/message",
                                 data=payload, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            resp = json.loads(r.read().decode() or "{}")
        ok = bool(resp.get("success")) or resp.get("code") == 1000
        return ok, str(resp.get("msg") or resp.get("code"))
    except Exception as e:  # noqa: BLE001
        return False, str(e)[:120]


def check():
    f = flags()
    hb = read_json(HEARTBEAT, {}) or {}
    wd = read_json(WATCHDOG, {}) or {}
    now = time.time()
    hb_age = now - hb.get("ts", 0) if hb else None
    problems = []
    info = {"flags": f, "heartbeat_age": hb_age, "pid": hb.get("pid"),
            "watchdog_ts": wd.get("ts"), "socket": SOCK}
    watchdog_paused = f.get("WATCHDOG_ENABLED") != "1"
    if watchdog_paused:
        # Watchdog 被主动暂停：只跳过"内部巡检是否新鲜"，daemon 本身是否活着仍要查
        info["note"] = "WATCHDOG_ENABLED=0"
    if hb_age is None:
        problems.append("没有 daemon 心跳文件（daemon 从未启动或目录不对）")
    elif hb_age > 120:
        problems.append("daemon 心跳已 %.0fs 未更新（阈值 120s）" % hb_age)
    if not socket_ping():
        problems.append("Unix Socket ping 不通")
    if not db_writable():
        problems.append("数据库 BEGIN IMMEDIATE 失败（可能被卡住或权限不对）")
    if not watchdog_paused and wd and wd.get("ts"):
        try:
            wd_age = now - time.mktime(time.strptime(wd["ts"], "%Y-%m-%d %H:%M:%S"))
            info["watchdog_age"] = wd_age
            if wd_age > 600:
                problems.append("内部 Watchdog 已 %.0fs 未巡检（阈值 600s）" % wd_age)
        except (ValueError, TypeError):
            pass
    if not os.path.exists(SOCK):
        problems.append("Socket 文件不存在")
    else:
        mode = os.stat(SOCK).st_mode & 0o777
        info["socket_mode"] = oct(mode)
        if mode != 0o600:
            problems.append("Socket 权限 %s != 0600" % oct(mode))
    return info, problems


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args()
    info, problems = check()
    info["ok"] = not problems
    info["problems"] = problems
    if problems and info["flags"].get("ALERTS_ENABLED") == "1":
        ok, note = push_wx("TeamQ 调度器健康检查失败",
                           "；".join(problems) + "\n" + json.dumps(info, ensure_ascii=False))
        info["pushed"] = bool(ok)
        info["push_note"] = note
    if a.json:
        print(json.dumps(info, ensure_ascii=False))
    elif problems and not a.quiet:
        print("TEAMQ HEALTH FAIL: " + "；".join(problems))
        print(json.dumps(info, ensure_ascii=False))
    elif not a.quiet:
        print("TEAMQ HEALTH OK  pid=%s heartbeat=%.0fs watchdog=%s flags=%s" % (
            info.get("pid"), info.get("heartbeat_age") or 0, info.get("watchdog_ts"),
            " ".join("%s=%s" % (k, info["flags"].get(k)) for k in DEFAULT_FLAGS)))
    return 0 if not problems else 1


if __name__ == "__main__":
    sys.exit(main())
