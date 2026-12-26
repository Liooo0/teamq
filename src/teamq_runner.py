#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""teamq_runner — TeamQ Runner v1 的执行侧。

由 `teamq.py daemon` 驱动，负责 managed 任务的生命周期：
    queued -> claimed -> running_agent -> waiting_gpu -> verifying -> done
失败/取消分支：failed / cancelled。

设计约束
    - 只有 daemon 一个写者；本模块只通过 app.ctl 写库；
    - 所有状态推进都带 fencing_token + state 的 CAS；
    - 旧 Worker 的 PID 必须同时匹配启动时间（防 PID 重用），否则绝不 kill；
    - 确认进程组完全退出后才推进状态（也就是才释放隐式目录锁）；
    - 取消绝不调用 ComfyUI /interrupt，绝不删除 GPUQ 的 running 文件。
"""

import hashlib
import json
import os
import shlex
import shutil
import signal
import subprocess
import sys
import threading
import time
import uuid

ACTIVE = ("claimed", "running_agent", "waiting_gpu", "verifying")
GPUQ_TERMINAL = ("done", "failed", "cancelled", "abandoned")
PS_BIN = shutil.which("ps") or "/bin/ps"


# ---------------------------------------------------------------- 进程工具
def ps_identity(pid):
    """返回稳定的进程身份串（启动时间 + pgid）；PID 不存在时 None。

    macOS / Linux: `ps -o lstart= -o pgid=`。lstart 秒级精度，配合 pgid 足以防 PID 重用误判。
    """
    if not pid:
        return None
    try:
        r = subprocess.run([PS_BIN, "-o", "lstart=", "-o", "pgid=", "-p", str(int(pid))],
                           capture_output=True, text=True, timeout=5,
                           env=dict(os.environ, LC_ALL="C"))
    except (OSError, subprocess.SubprocessError):
        return None
    out = " ".join((r.stdout or "").split())
    if r.returncode != 0 or not out:
        return None
    return out


def group_alive(pgid):
    if not pgid:
        return False
    try:
        os.killpg(int(pgid), 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def process_matches(pid, identity, pgid=None):
    """进程存在且身份一致才算"我们的进程"。"""
    if not pid:
        return False
    cur = ps_identity(pid)
    if not cur or not identity or cur != identity:
        return False
    if pgid:
        try:
            if int(pgid) != int(cur.rsplit(" ", 1)[-1]):
                return False
        except (ValueError, IndexError):
            return False
    return True


def marked_pids(instance):
    """通过进程环境标记找属于某次执行的进程（Linux 读 /proc/*/environ，macOS 走 ps -E）。

    用于 Leader 已退出、但子进程还在的回收场景：只杀带我们唯一标记的进程，
    绝不按可能被复用的 PGID 误杀无关进程。
    """
    if not instance:
        return []
    marker = "TEAMQ_WORKER_INSTANCE=%s" % instance
    if sys.platform.startswith("linux") and os.path.isdir("/proc"):
        out = []
        marker_b = marker.encode("utf-8")
        try:
            entries = os.listdir("/proc")
        except OSError:
            return []
        for name in entries:
            if not name.isdigit():
                continue
            pid = int(name)
            try:
                with open("/proc/%d/environ" % pid, "rb") as f:
                    env_bytes = f.read()
                if marker_b in env_bytes.split(b"\x00"):
                    out.append((pid, os.getpgid(pid)))
            except (OSError, ProcessLookupError):
                continue
        return out
    try:
        r = subprocess.run([PS_BIN, "-A", "-E", "-ww", "-o", "pid=,pgid=,command="],
                           capture_output=True, text=True, timeout=10,
                           env=dict(os.environ, LC_ALL="C"))
    except (OSError, subprocess.SubprocessError):
        return []
    out = []
    for line in (r.stdout or "").splitlines():
        if marker in line:
            parts = line.split(None, 2)
            try:
                out.append((int(parts[0]), int(parts[1])))
            except (ValueError, IndexError):
                continue
    return out


def terminate_group(pid, identity, pgid, instance=None, term_wait=10.0, kill_wait=5.0):
    """SIGTERM → 等待 → SIGKILL → 确认退出。返回 (stopped, note)。"""
    pid = int(pid or 0)
    pgid = int(pgid or pid or 0)
    leader_ok = bool(pid) and process_matches(pid, identity, pgid)
    marked = marked_pids(instance) if instance else []
    if not pid and not pgid and not marked:
        return True, "no process recorded"
    if not leader_ok and not marked:
        if not group_alive(pgid):
            return True, "process already gone"
        # 身份不匹配但同 pgid 仍有进程：可能是 PID/PGID 重用，绝不误杀
        return False, "identity mismatch; refuse to kill pgid=%s" % pgid
    # 无论 Leader 是否存活，带唯一标记的进程都要一起停掉（覆盖脱离进程组的情况）
    targets = sorted({p for p, _ in marked} | ({pid} if leader_ok else set()))
    if leader_ok:
        try:
            os.killpg(pgid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        except OSError as e:
            return False, "SIGTERM failed: %s" % e
    else:
        for p in targets:
            try:
                os.kill(p, signal.SIGTERM)
            except ProcessLookupError:
                pass
            except OSError:
                pass

    def gone():
        if leader_ok and group_alive(pgid):
            return False
        return not marked_pids(instance) if instance else True

    deadline = time.time() + term_wait
    while time.time() < deadline:
        if gone():
            return True, "SIGTERM ok"
        time.sleep(0.1)
    if leader_ok:
        try:
            os.killpg(pgid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    for p in targets:
        try:
            os.kill(p, signal.SIGKILL)
        except ProcessLookupError:
            pass
        except OSError:
            pass
    deadline = time.time() + kill_wait
    while time.time() < deadline:
        if gone():
            return True, "SIGKILL ok"
        time.sleep(0.1)
    return False, "processes still alive after SIGKILL"


# ---------------------------------------------------------------- Runner
class Runner:
    def __init__(self, app):
        self.app = app
        self.store = app.store
        self.ctl = app.ctl
        self.cfg = app.a
        self.max_agents = max(1, int(getattr(self.cfg, "max_agents", 4) or 1))
        self._procs = {}
        self._runs = {}
        self._verify_threads = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._reconciled = False

    # ---- 主循环 ------------------------------------------------------
    def tick(self):
        if self._stop.is_set():
            return
        if not self._reconciled:
            self.reconcile()
            self._reconciled = True
        self._cancel_pump()
        self._supervise()
        self._waiting_gpu_pump()
        self._verifying_pump()
        if self.ctl.flags().get("DISPATCH_ENABLED") == "1":
            self._dispatch()

    def shutdown(self):
        self._stop.set()
        for tid in list(self._procs):
            t = self.ctl.get_task(tid)
            if not t:
                continue
            t = dict(t)
            if t["state"] == "running_agent":
                stopped, note = terminate_group(t["worker_pid"], t["worker_start"], t["worker_pgid"],
                                                t.get("worker_instance"))
                self.ctl.event("runner", "shutdown-stop", tid, note)
                if stopped:
                    with self.store.tx() as c:
                        c.execute("UPDATE tasks SET state='queued', agent=NULL, claimed_at=NULL,"
                                  " hb_at=NULL, expires_at=NULL, worker_pid=NULL, worker_pgid=NULL,"
                                  " worker_start=NULL, last_error='daemon shutdown', updated_at=?"
                                  " WHERE id=? AND state='running_agent'", (time.strftime(
                                      "%Y-%m-%d %H:%M:%S"), tid))
                    self.ctl.revoke_token(t.get("worker_token_id"))
        # 验收进程也必须在关机前停掉（它是独立 session，不随 daemon 退出）
        for t in self.ctl.tasks(("verifying",)):
            t = dict(t)
            stopped, note = self._stop_verify(t)
            if not stopped:
                self.ctl.alert("error", "runner", "shutdown-verify:%s" % t["id"],
                               "关机时无法停止验收进程：%s" % note)
        # claimed 但还没 spawn 的任务：退回队列，避免重启后永远卡 claimed
        for t in self.ctl.tasks(("claimed",)):
            t = dict(t)
            if t["execution_mode"] == "managed":
                self.ctl.requeue(t, "daemon shutdown before spawn", "none")
        self._procs.clear()

    # ---- 对账 --------------------------------------------------------
    def reconcile(self):
        """启动恢复：claimed / running_agent / waiting_gpu / verifying。"""
        summary = {"adopted": [], "requeued": [], "cancelled": [], "verifying": [], "errors": []}
        for row in self.ctl.tasks(ACTIVE):
            t = dict(row)
            try:
                if t["execution_mode"] != "managed":
                    continue  # 手工任务由 TTL 过期逻辑处理
                if t["cancel_requested"]:
                    stopped, note = terminate_group(t["worker_pid"], t["worker_start"],
                                                    t["worker_pgid"], t.get("worker_instance"))
                    if stopped:
                        self._finish_cancel(t, note)
                        summary["cancelled"].append(t["id"])
                    else:
                        summary["errors"].append("%s: %s" % (t["id"], note))
                    continue
                st = t["state"]
                if st == "claimed":
                    # 崩溃/关停发生在 claim 与 spawn 之间：没有任何进程在跑，直接退回队列
                    self.ctl.requeue(t, "reclaimed: claimed without spawn after restart", "none")
                    self.ctl.event("runner", "reconcile", t["id"], "claimed -> queued")
                    summary["requeued"].append(t["id"])
                elif st == "running_agent":
                    if process_matches(t["worker_pid"], t["worker_start"], t["worker_pgid"]):
                        self._procs.pop(t["id"], None)  # 不是本进程的子进程，靠身份巡查
                        self.ctl.event("runner", "adopt", t["id"],
                                       "pid=%s" % t["worker_pid"])
                        summary["adopted"].append(t["id"])
                    else:
                        self._after_agent_exit(t, reason="worker not alive at reconcile")
                        summary["requeued"].append(t["id"])
                elif st == "waiting_gpu":
                    summary["verifying"].append(t["id"])  # 由 pump 判定
                elif st == "verifying":
                    summary["verifying"].append(t["id"])
            except Exception as e:  # noqa: BLE001
                summary["errors"].append("%s: %s" % (t.get("id"), e))
                self.ctl.alert("error", "runner", "reconcile:%s" % t.get("id"),
                               "启动恢复失败：%s" % e, {"error": str(e)})
        if summary["errors"]:
            self.ctl.alert("error", "runner", "reconcile-errors",
                           "启动对账有 %d 个错误" % len(summary["errors"]), summary)
        self.ctl.event("runner", "reconcile-done", "", json.dumps(summary, ensure_ascii=False))
        return summary

    # ---- 取消 --------------------------------------------------------
    def _cancel_pump(self):
        """claimed 阶段被取消（还没 spawn）时立即收口，避免永远卡在 claimed。"""
        for row in self.ctl.tasks(("claimed",)):
            t = dict(row)
            if t["cancel_requested"]:
                self._finish_cancel(t, "cancel while claimed")

    # ---- 派发 --------------------------------------------------------
    def _dispatch(self):
        active = len(self.ctl.tasks(ACTIVE))
        while active < self.max_agents and not self._stop.is_set():
            t = self.ctl.claim_managed()
            if not t:
                break
            t = dict(t)
            if not self._spawn(t):
                active += 0  # spawn 失败已回队列/失败，继续尝试其他任务
                continue
            active += 1

    def _agent_cmd(self, t):
        tmpl = t.get("agent_cmd")
        if not tmpl:
            cfg = {}
            try:
                with open(self.app.agents_file, encoding="utf-8") as f:
                    cfg = json.load(f)
            except (OSError, ValueError):
                cfg = {}
            tmpl = cfg.get(t.get("assignee") or "")
        if not tmpl:
            return None, "no agent_cmd for assignee=%s (set task.agent_cmd or %s)" % (
                t.get("assignee"), self.app.agents_file)
        return tmpl, None

    def _spawn(self, t):
        """claimed -> running_agent；任何规格错误都明确失败，不猜。"""
        tid = t["id"]
        workdir = t.get("workdir") or os.path.dirname(os.path.abspath(__file__))
        if not os.path.isdir(workdir):
            self._fail_spec(t, "workdir not found: %s" % workdir)
            return False
        prompt_file = t.get("prompt_file")
        if prompt_file and not os.path.isfile(prompt_file):
            self._fail_spec(t, "prompt_file not found: %s" % prompt_file)
            return False
        tmpl, e = self._agent_cmd(t)
        if e:
            self._fail_spec(t, e)
            return False
        try:
            token_id, token, token_path = self.ctl.issue_token(t, ttl=int(t.get("agent_timeout_s") or 1800) + 600)
        except OSError as ex:
            self._fail_spec(t, "cannot issue worker token: %s" % ex)
            return False
        log_path = os.path.join(self.app.log_dir, "%s.%s.log" % (tid, t["fencing_token"]))
        instance = uuid.uuid4().hex
        mapping = {
            "task_id": tid, "assignee": t.get("assignee") or "",
            "workdir": workdir, "prompt_file": prompt_file or "",
            "token": token, "token_file": token_path, "log_file": log_path,
            "gpu_host": t.get("gpu_host") or "", "db": self.app.db_path,
            "sock": self.app.sock_path, "instance": instance,
        }
        try:
            argv = shlex.split(tmpl.format(**mapping))
        except (KeyError, ValueError) as ex:
            self.ctl.revoke_token(token_id)
            self._fail_spec(t, "bad agent_cmd template: %s" % ex)
            return False
        if not argv:
            self.ctl.revoke_token(token_id)
            self._fail_spec(t, "empty agent_cmd")
            return False
        env = dict(os.environ)
        env.update({
            "TEAMQ_TASK_ID": tid, "TEAMQ_ASSIGNEE": t.get("assignee") or "",
            "TEAMQ_FENCING_TOKEN": str(t["fencing_token"]), "TEAMQ_TOKEN": token,
            "TEAMQ_TOKEN_FILE": token_path, "TEAMQ_DB": self.app.db_path,
            "TEAMQ_SOCK": self.app.sock_path, "TEAMQ_WORKDIR": workdir,
            "TEAMQ_GPU_HOST": t.get("gpu_host") or "", "TEAMQ_LOG_FILE": log_path,
            "TEAMQ_TEAMQ_PY": self.app.teamq_py,
            "TEAMQ_WORKER_INSTANCE": instance,
            "TEAMQ_POST_AGENT_PROMPT": t.get("post_agent_prompt") or "",
        })
        os.makedirs(self.app.log_dir, mode=0o700, exist_ok=True)
        try:
            logf = open(log_path, "ab")
        except OSError as ex:
            self.ctl.revoke_token(token_id)
            self._fail_spec(t, "cannot open log: %s" % ex)
            return False
        try:
            p = subprocess.Popen(argv, cwd=workdir, env=env, stdin=subprocess.DEVNULL,
                                 stdout=logf, stderr=subprocess.STDOUT,
                                 start_new_session=True, close_fds=True)
        except OSError as ex:
            logf.close()
            self.ctl.revoke_token(token_id)
            self._requeue_or_fail(t, "spawn failed: %s" % ex)
            return False
        finally:
            try:
                logf.close()
            except OSError:
                pass
        identity = ps_identity(p.pid)
        try:
            pgid = os.getpgid(p.pid)
        except ProcessLookupError:
            # worker 在几毫秒内就退出（macOS 会 ESRCH）；start_new_session 保证 pgid=pid
            pgid = p.pid
        ok = self.ctl.transition(
            tid, ("claimed",), "running_agent", fencing=t["fencing_token"],
            worker_pid=p.pid, worker_pgid=pgid, worker_start=identity,
            worker_instance=instance,
            worker_started_at=int(time.time()), last_progress_at=int(time.time()),
            runner_pid=os.getpid(), log_path=log_path, last_exit_code=None,
            worker_token_id=token_id)
        if not ok:
            # 任务在 spawn 期间被取消/改派：立刻停掉刚起的进程
            terminate_group(p.pid, identity, pgid, instance, term_wait=3, kill_wait=2)
            self.ctl.revoke_token(token_id)
            return False
        run_id = self.ctl.record_run(t, "agent", fencing=t["fencing_token"],
                                     pid=p.pid, pgid=pgid, log_path=log_path)
        self._procs[tid] = p
        self._runs[tid] = run_id
        threading.Thread(target=self._wait_child, args=(tid, p, run_id),
                         daemon=True, name="wait-%s" % tid).start()
        self.ctl.event("runner", "spawn", tid, "pid=%s pgid=%s log=%s" % (p.pid, pgid, log_path))
        return True

    def _wait_child(self, tid, p, run_id):
        rc = p.wait()
        self.ctl.finish_run(run_id, exit_code=rc)
        t = self.ctl.get_task(tid)
        if t and t["state"] == "running_agent":
            self.ctl.update(tid, fencing=dict(t)["fencing_token"],
                            expected_state="running_agent", last_exit_code=rc)
        with self._lock:
            self._procs.pop(tid, None)
            self._runs.pop(tid, None)

    def _fail_spec(self, t, reason):
        self.ctl.fail(t, "spec error: %s" % reason)
        self.ctl.alert("error", "runner", "spec:%s" % t["id"], "任务 %s 规格错误：%s" % (t["id"], reason))

    def _requeue_or_fail(self, t, reason):
        t2 = dict(self.ctl.get_task(t["id"]) or t)
        state = self.ctl.requeue(t2, reason, "agent")
        if state == "failed":
            self.ctl.alert("error", "runner", "failed:%s" % t["id"],
                           "任务 %s 失败：%s" % (t["id"], reason))

    # ---- 监督 --------------------------------------------------------
    def _supervise(self):
        now = int(time.time())
        for row in self.ctl.tasks(("running_agent",)):
            t = dict(row)
            tid = t["id"]
            if t["cancel_requested"]:
                stopped, note = terminate_group(t["worker_pid"], t["worker_start"],
                                                t["worker_pgid"], t.get("worker_instance"))
                if stopped:
                    self._finish_cancel(t, note)
                else:
                    self.ctl.alert("error", "runner", "cancel-stop:%s" % tid,
                                   "取消时无法确认进程组停止：%s" % note)
                continue
            if not process_matches(t["worker_pid"], t["worker_start"], t["worker_pgid"]):
                self._after_agent_exit(t, reason="worker exited")
                continue
            started = int(t["worker_started_at"] or t["state_entered_at"] or now)
            progress = int(t["last_progress_at"] or started)
            agent_limit = int(t["agent_timeout_s"] or 1800)
            stall_limit = int(t["stall_timeout_s"] or 600)
            if now - started > agent_limit:
                self._kill_and_fail(t, "agent timeout %ss" % agent_limit)
            elif now - progress > stall_limit:
                self._kill_and_fail(t, "no progress for %ss (stall)" % stall_limit)

    def _kill_and_fail(self, t, reason):
        stopped, note = terminate_group(t["worker_pid"], t["worker_start"], t["worker_pgid"],
                                        t.get("worker_instance"))
        if not stopped:
            self.ctl.alert("error", "runner", "kill-fail:%s" % t["id"],
                           "无法停止进程组，不释放资源：%s" % note)
            return
        self.ctl.event("runner", "kill", t["id"], "%s (%s)" % (reason, note))
        self._requeue_or_fail(t, reason)

    def _after_agent_exit(self, t, reason="exited"):
        """Agent 退出 != 任务完成：先确认旧执行环境停了，再进入 verifying。"""
        rc = t.get("last_exit_code")
        # Leader 已退出但子进程可能还在写文件：必须确认整组停掉
        if group_alive(t["worker_pgid"]) or marked_pids(t.get("worker_instance")):
            stopped, note = terminate_group(t["worker_pid"], t["worker_start"],
                                            t["worker_pgid"], t.get("worker_instance"),
                                            term_wait=3, kill_wait=2)
            if not stopped:
                # 不能确认旧执行环境停止：绝不进入 verifying/failed（那会释放隐式目录锁）。
                # 保持 running_agent，每 tick 重试并告警，等人工处理。
                self.ctl.update(t["id"], fencing=t["fencing_token"],
                                expected_state="running_agent",
                                last_error="orphan processes: %s" % note[:500])
                self.ctl.alert("error", "runner", "orphan:%s" % t["id"],
                               "任务 %s 有残留进程且无法确认停止，任务保持占用：%s" % (t["id"], note))
                return
            self.ctl.event("runner", "cleanup-group", t["id"], note)
        if rc is not None and rc != 0:
            self._requeue_or_fail(t, "agent exit=%s (%s)" % (rc, reason))
            return
        ok = self.ctl.transition(t["id"], ("running_agent",), "verifying",
                                 fencing=t["fencing_token"], last_error=None)
        if ok:
            self.ctl.event("runner", "agent-exit", t["id"], "%s rc=%s" % (reason, rc))

    def _finish_cancel(self, t, note=""):
        # 取消前必须确认验收进程也停了，否则目录锁释放后它还在写
        stopped, vnote = self._stop_verify(t)
        if not stopped:
            self.ctl.alert("error", "runner", "cancel-verify:%s" % t["id"],
                           "取消时无法确认验收进程停止：%s" % vnote)
            return False
        ok = self.ctl.transition(t["id"], ("claimed", "running_agent", "waiting_gpu", "verifying"),
                                 "cancelled", expires_at=None, last_error=(t.get("last_error") or note)[:2000])
        if ok:
            self.ctl.revoke_token(t.get("worker_token_id"))
            self.ctl.event("runner", "cancelled", t["id"], note)
        return ok

    # ---- waiting_gpu ------------------------------------------------
    def _waiting_gpu_pump(self):
        now = int(time.time())
        for row in self.ctl.tasks(("waiting_gpu",)):
            t = dict(row)
            tid = t["id"]
            if t["cancel_requested"]:
                self._finish_cancel(t, "cancel while waiting_gpu")
                continue
            jobs = self.ctl.gpu_jobs(tid)
            entered = int(t["state_entered_at"] or now)
            timeout = int(t["gpu_timeout_s"] or 14400)
            if not jobs:
                # 没有 GPU Job：按任务书进入 verifying
                if self.ctl.transition(tid, ("waiting_gpu",), "verifying", fencing=t["fencing_token"]):
                    self.ctl.event("runner", "no-gpu-job", tid, "waiting_gpu -> verifying")
                continue
            states = [self._gpu_state(j["gpu_host"], j["job_id"]) for j in jobs]
            if any(s in ("pending", "running", "unknown") for s in states):
                if now - entered > timeout:
                    self._requeue_or_fail(t, "gpu timeout %ss (jobs=%s)" % (
                        timeout, list(zip([j["job_id"] for j in jobs], states))))
                    self.ctl.alert("warn", "runner", "gpu-timeout:%s" % tid,
                                   "任务 %s GPU 超时：%s" % (tid, states))
                continue
            self._check_input_hashes(t, jobs)
            with self.ctl.store.tx() as c:
                for j, s in zip(jobs, states):
                    c.execute("UPDATE task_gpu_jobs SET state=?, finished_at=? WHERE id=?",
                              (s, time.strftime("%Y-%m-%d %H:%M:%S"), j["id"]))
            if self.ctl.transition(tid, ("waiting_gpu",), "verifying", fencing=t["fencing_token"],
                                   last_error=("gpu failed: %s" % states) if any(
                                       s != "done" for s in states) else None):
                self.ctl.event("runner", "gpu-done", tid, "states=%s" % states)

    def _gpu_state(self, host, jid):
        if not host or not jid:
            return "unknown"
        for state in ("running", "pending", "done", "failed", "cancelled", "abandoned"):
            if os.path.exists(os.path.join(self.app.gpuq_root, host, state, str(jid) + ".json")):
                return state
        return "unknown"

    def _check_input_hashes(self, t, jobs):
        """waiting_gpu 期间源文件被改 → 告警（最小可行的快照校验）。"""
        for j in jobs:
            try:
                stored = json.loads(j.get("input_hashes") or "{}")
            except ValueError:
                stored = {}
            for path, old in stored.items():
                try:
                    h = hashlib.sha256()
                    with open(path, "rb") as f:
                        for chunk in iter(lambda: f.read(1 << 20), b""):
                            h.update(chunk)
                    if old.get("sha256") and h.hexdigest() != old["sha256"]:
                        self.ctl.alert("warn", "runner", "input-changed:%s:%s" % (t["id"], path),
                                       "任务 %s 的输入文件在 GPU 执行期间被修改：%s" % (t["id"], path))
                except OSError:
                    pass

    # ---- verifying ---------------------------------------------------
    def _verifying_pump(self):
        for row in self.ctl.tasks(("verifying",)):
            t = dict(row)
            tid = t["id"]
            if t["cancel_requested"]:
                self._finish_cancel(t, "cancel while verifying")
                continue
            th = self._verify_threads.get(tid)
            if th and th.is_alive():
                continue
            # 没有线程但记录了 verify 进程：多半是 daemon 重启遗留，先停掉再重跑（避免两份验收并发）
            if t.get("verify_pid"):
                stopped, note = self._stop_verify(t)
                if not stopped:
                    self.ctl.alert("error", "runner", "verify-orphan:%s" % tid,
                                   "验收进程无法停止，暂不重启验收：%s" % note)
                    continue
                self.ctl.event("runner", "verify-cleanup", tid, note)
            th = threading.Thread(target=self._verify, args=(t,), daemon=True,
                                  name="verify-%s" % tid)
            self._verify_threads[tid] = th
            th.start()

    def _stop_verify(self, t):
        pid = int(t.get("verify_pid") or 0)
        if not pid:
            return True, "no verify process"
        if process_matches(pid, t.get("verify_start"), t.get("verify_pgid")):
            stopped, note = terminate_group(pid, t.get("verify_start"), t.get("verify_pgid"))
        else:
            stopped, note = True, "verify process already gone"
        if stopped:
            self.ctl.update(t["id"], fencing=t["fencing_token"],
                            verify_pid=None, verify_pgid=None, verify_start=None)
        return stopped, note

    def _verify(self, t):
        tid = t["id"]
        try:
            if t["cancel_requested"]:
                self._finish_cancel(t, "cancel before verify")
                return
            cmd = (t.get("verify_cmd") or "").strip()
            workdir = t.get("workdir") or os.path.dirname(os.path.abspath(__file__))
            if cmd:
                ok, detail = self._run_verify(t, cmd, workdir)
            else:
                proof = (t.get("proof") or "").strip()
                ok, detail = bool(proof), ("proof: %s" % proof[:120]) if proof else "no proof recorded"
            # 验收期间被取消：绝不能把结果写成 done/failed（取消路径负责回收进程与收口）
            fresh = self.ctl.get_task(tid)
            if fresh and (fresh["cancel_requested"]
                          or fresh["state"] in ("done", "failed", "cancelled")):
                self.ctl.event("runner", "verify-superseded", tid,
                               "state=%s cancel_requested=%s" % (fresh["state"],
                                                                 fresh["cancel_requested"]))
                return
            if ok:
                done = self.ctl.transition(
                    tid, ("verifying",), "done", fencing=t["fencing_token"],
                    result=("verify ok: %s" % detail)[:1000],
                    proof=(t.get("proof") or detail)[:2000], expires_at=None)
                if done:
                    self.ctl.revoke_token(t.get("worker_token_id"))
                    self.ctl.event("runner", "verified", tid, detail[:300])
            else:
                state = self.ctl.requeue(dict(self.ctl.get_task(tid) or t),
                                         "verify failed: %s" % detail, "verify")
                self.ctl.event("runner", "verify-fail", tid, detail[:300])
                if state == "failed":
                    self.ctl.alert("error", "runner", "verify-failed:%s" % tid,
                                   "任务 %s 验收失败：%s" % (tid, detail))
        except Exception as e:  # noqa: BLE001
            self.ctl.alert("error", "runner", "verify-error:%s" % tid,
                           "验收异常：%s" % e, {"error": str(e)})
        finally:
            with self._lock:
                self._verify_threads.pop(tid, None)

    def _run_verify(self, t, cmd, workdir):
        env = dict(os.environ)
        env.update({"TEAMQ_TASK_ID": t["id"], "TEAMQ_WORKDIR": workdir,
                    "TEAMQ_GPU_HOST": t.get("gpu_host") or "",
                    "TEAMQ_DB": self.app.db_path, "TEAMQ_SOCK": self.app.sock_path})
        timeout = int(t.get("verify_timeout_s") or 300)
        try:
            p = subprocess.Popen(["/bin/sh", "-lc", cmd], cwd=workdir, env=env,
                                 stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                 stderr=subprocess.STDOUT, start_new_session=True)
        except OSError as e:
            return False, "verify spawn failed: %s" % e
        ident = ps_identity(p.pid)
        try:
            vpgid = os.getpgid(p.pid)
        except ProcessLookupError:
            vpgid = p.pid
        self.ctl.update(t["id"], fencing=t["fencing_token"], expected_state="verifying",
                        verify_pid=p.pid, verify_pgid=vpgid, verify_start=ident)
        try:
            try:
                out, _ = p.communicate(timeout=timeout)
                rc = p.returncode
            except subprocess.TimeoutExpired:
                terminate_group(p.pid, ident, vpgid, term_wait=3, kill_wait=2)
                try:
                    out, _ = p.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    out = b""
                return False, "verify timeout %ss" % timeout
            text = (out or b"").decode("utf-8", "replace")[-2000:]
            return rc == 0, "exit=%s %s" % (rc, text.replace("\n", " | ")[-500:])
        finally:
            self.ctl.update(t["id"], fencing=t["fencing_token"],
                            verify_pid=None, verify_pgid=None, verify_start=None)
