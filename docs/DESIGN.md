# TeamQ Runner v1 设计说明

## 1. 组件与进程模型

```
launchd (com.lio.teamq)
  │
  └── teamq.py daemon                    ← 全机唯一的数据库写者
        ├── Unix Socket RPC  teamq.sock (0600)   写命令 + 读命令
        ├── HTTP GET 只读    127.0.0.1:8791      /board.json /healthz / 看板
        ├── Runner Loop                           managed 任务全生命周期
        ├── Watchdog Thread                       心跳/DB/socket/超时 + 告警
        └── SQLite (WAL)     board.db             事务化写入，单写者
```

- `teamq.py`：常量、Schema/迁移、读写接口、业务操作（ops）、CLI、Socket 服务、HTTP、daemon 主循环、看板。
- `teamq_runner.py`：Runner Loop、进程组管理、对账、GPU 交接、验收。
- `teamq_healthcheck.py`：**外部**健康检查（独立进程，daemon 卡死也能发现问题）。

## 2. Single-Writer 如何成立

1. **进程级互斥**：daemon 启动时对 `~/.teamq/daemon.lock` 做 `flock(LOCK_EX|LOCK_NB)`，拿不到就退出（launchd 的第二个实例不会双写）。
2. **所有写路径都用同一把锁**：
   - CLI 写命令 → Unix Socket → daemon 的 `Store.tx()`（`threading.RLock` + `BEGIN IMMEDIATE`）；
   - daemon 未运行时，CLI 的离线写也必须先拿到同一个 `daemon.lock`，否则返回 `503 DAEMON_LOCK_HELD`。
3. **事务边界**：领取、状态推进、配额计数、事件写入都在一个事务里；嵌套调用用 SAVEPOINT。
4. **数据库兜底**：`trg_terminal_guard` 触发器拒绝把 done/failed/cancelled 改回其他状态。

诚实边界：同一 macOS UID 的任意进程仍可以直接 `sqlite3.connect(board.db)` 写入。SQLite 没有强制单写者的能力，这里的锁是**协作式**约束；应用层 token 也不能抵抗同 UID 的恶意进程。这是任务书 §5 要求披露的限制。

## 3. Socket API 与角色

请求：一行 JSON `{"v":1,"cmd":"...","args":{...},"token":"..."}`；响应一行 JSON。
Socket 权限 0600，`getpeereid` 未使用（同 UID 机器上无意义）。

| 角色 | 来源 | 权限 |
|---|---|---|
| admin | `tokens.json.admin` | 全部（含 flag/cancel/reopen） |
| dispatcher | `tokens.json.dispatcher` | add/cancel/reopen/claim/hb/done/fail/hold/free |
| runner | `tokens.json.runner` | claim-managed/requeue/fail-task/progress |
| worker | `tokens/<task>.<fencing>.<nonce>.json` | 仅自己任务的 progress/hb/gpu-submit/fail/show |
| legacy | 无 token（旧 CLI） | 旧命令，但只能操作 manual 任务；不能 add assignee、不能碰 managed 任务 |

Scoped token 文件 0600，内容绑定 `task_id / assignee / fencing_token / allowed / expires_at`。
每次 Runner 启动 Worker 时签发；任务终态时撤销。

## 4. 状态机

```
queued ──claim(manual)──────────────▶ running ──done──▶ done
   │                                    │ └─fail──▶ queued / failed
   │                                    └──cancel──▶ cancelled
   ├──claim-managed──▶ claimed ──spawn──▶ running_agent
   │                     │                    │
   │                     └──requeue──▶ queued  ├── gpu-submit ──▶ waiting_gpu ──job terminal──▶ verifying
   │                                           ├── agent 退出 ──▶ verifying
   │                                           └── timeout/stall ──▶ queued / failed
   └──cancel──▶ cancelled                       verifying ──verify ok──▶ done
                                                          └─verify fail──▶ queued / failed
```

规则：
- `running` 是**手工任务**的兼容状态（旧脚本 `show | grep "state.*running"` 依赖它）。
- Agent 退出不等于完成：退出码 0 → `verifying`，由 `verify_cmd` 或已上报的 proof 判定。
- Worker 不能直接 `done`（返回 403）；managed 任务的 done 只能由 Runner 在验收通过后写入。
- done/failed/cancelled 为终态，触发器兜底。
- 失败重试保留原任务记录；`reopen` 新建 `parent_task_id` 关联任务（协议 v2.0）。

## 5. Fencing Token

- 每次领取（手工或 Runner）`fencing_token += 1`。
- Worker 的 `progress/hb/fail/gpu-submit` 都走：
  `UPDATE ... WHERE id=? AND fencing_token=? AND state=?`，`rowcount != 1` 即失败。
- 旧 token 在新领取后回写 → `409 STALE_FENCING_TOKEN`（T4 覆盖）。
- 旧 Worker 不可能覆盖新 Worker 的 result/proof。

## 6. Runner

**派发**：`DISPATCH_ENABLED=1` 时，每 tick 领取 `queued + managed + assignee` 任务（检查 depends_on 全部 done、scope 不冲突），最多 `--max-agents` 个并发。

**启动**：拼接 `agent_cmd` 模板（或 `~/.teamq/agents.json` 中 assignee 对应项），占位符：
`{task_id} {assignee} {workdir} {prompt_file} {token} {token_file} {log_file} {gpu_host} {db} {sock} {instance}`。
`subprocess.Popen(..., start_new_session=True)`，记录：
`worker_pid / worker_pgid / worker_start(ps lstart+pgid) / worker_instance / worker_started_at / log_path / last_progress_at`。

**监督**：
- 每 tick 校验 `ps -o lstart= -o pgid=` 身份；不匹配 → 视为退出（绝不按 PID 盲杀）。
- `agent_timeout_s` / `stall_timeout_s`（`last_progress_at`）触发回收。
- 回收顺序：SIGTERM → 最多 10s → SIGKILL → 最多 5s → 确认整组退出；Leader 已死但子进程存活时，用 `ps -E` 中 `TEAMQ_WORKER_INSTANCE=<uuid>` 找到并只杀带标记的进程。确认停止后才推进状态（也就是才释放隐式目录锁）。
- `waitpid` 只能回收直接子进程；孙进程靠进程组信号 + 标记兜底。脱离 session 且清空环境变量的进程无法保证回收（已列入风险）。

**GPU 交接（Phase 1）**：Worker 调 `gpu-submit` 登记 `task_gpu_jobs`（job_id/host/输入文件 sha256），状态转 `waiting_gpu`；Runner 只读 `GPUQ_ROOT/<host>/<state>/<job>.json` 判断终态，**不提交、不取消、不删除** GPUQ 任务。无 Job 时转 `verifying`；超 `gpu_timeout_s` 重试/失败。
源文件在 GPU 执行期间被改 → 产生 `input-changed` 告警（最小可行的快照校验）。

**验收**：`verify_cmd` 用 `/bin/sh -lc` 在 workdir 执行（超时 `verify_timeout_s`），退出码 0 → done；否则按 `verify_attempts` 重试/失败。没有 verify_cmd 时必须已有 proof，否则判失败。

## 7. Reconcile（启动恢复）

daemon 每次启动先对账：
- `claimed`：留给 Runner 下一 tick spawn（dispatch 关闭时不会启动新工作）。
- `running_agent`：PID+启动身份匹配 → 接管继续监督；不匹配 → 视为已退出，按退出码/verifying 处理。
- `waiting_gpu`：交给 pump 读 GPUQ 状态，绝不重复提交。
- `verifying`：重新验收（验收命令必须可重复执行；文档要求）。
- 每步异常 → `last_error` + alert；对账结果写 events（`reconcile-done`）。
- PID 重用：启动身份不匹配时只清理数据库记录，不 kill 任何无关进程。

## 8. Watchdog 与三个开关

| 开关 | 默认 | 影响 |
|---|---|---|
| DISPATCH_ENABLED | 0 | 只控制是否领取**新**任务 |
| WATCHDOG_ENABLED | 1 | 内部巡检 + 外部健康检查是否执行 |
| ALERTS_ENABLED | 1 | 是否把告警投递到外部命令 |

- 内部 Watchdog 线程每 `--wd-tick-s`（默认 60s）检查：主循环心跳年龄、`BEGIN IMMEDIATE` 可写性、Socket 权限、活动任务的超时；写 `watchdog.json`，告警进 `alerts` 表 + `alerts.jsonl`。
- `TEAMQ_ALERT_CMD`（可选）收到 JSON，用 shell 执行；未配置则只落盘。
- 外部：`teamq_healthcheck.py` 独立检查心跳/Socket/DB 可写/权限；`WATCHDOG_ENABLED=0` 视为主动暂停（退出码 0），异常退出码 1。它不依赖 daemon 内部线程，也不依赖外部定时调度器。
- 关闭派发不会关闭对账、Watchdog、告警（T10 覆盖）。

## 9. 资源锁

TeamQ 只管理：`path:` `file:` `model:` `svc:` `port:` `db:`。
- `path:` 前缀重叠冲突；`file:` 精确相同，且与覆盖它的 `path:` 冲突。
- `model:` / `svc:` 同名且 host 相同才冲突（`model:wan@gpu-a` vs `model:wan@gpu-b` 不冲突）。
- `gpu:` **不参与冲突**：GPUQ 是 GPU 的唯一调度者（任务书 §13）；TeamQ 仍记录该标签用于展示与审计。
- `waiting_gpu` 期间路径锁不会提前释放：任务仍是活动状态，直到终态。

## 10. 旧接口兼容

- CLI 命令、参数、主要 JSON 键保持；`add` 仍只打印 id（新增 `--json`）。
- 手工领取状态仍是 `running`；`show`/`status`/`board.json` 的旧字段保留。
- `serve` 独立只读 HTTP 保留；daemon 与 serve 默认都绑 127.0.0.1，需要 LAN 看板时显式 `--host 0.0.0.0`。
- 旧脚本 legacy batch scripts 的调用方式不需要改。
