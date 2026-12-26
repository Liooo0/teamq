# teamq

[![CI](https://github.com/Liooo0/teamq/actions/workflows/ci.yml/badge.svg)](https://github.com/Liooo0/teamq/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Zero Dependencies](https://img.shields.io/badge/dependencies-zero%20(stdlib%20only)-brightgreen.svg)](#)

**Cross-tool multi-AI-agent shared task board, resource lease manager, and single-writer daemon — SQLite WAL + Unix Domain Socket RPC + scoped role tokens + monotonic fencing tokens + 8+1 state machine + autonomous runner & watchdog. Zero external dependencies.**

跨工具多 AI Agent 共享任务板、资源租约与单写者执行引擎（纯 Python 标准库、零依赖）：解决 **Claude Code / Codex / OpenCode / Cursor / Aider / 自定义 Worker** 等多款独立 Agent 在同一台机器上并行工作时「抢同一任务、互相覆盖代码目录、争抢本地 GPU/端口、假称完成无证据」的核心协作痛点。

## The Problem

Built-in multi-agent features only coordinate processes inside *one* vendor's runtime. When you run multiple coding agents side-by-side on the same workstation, the only shared layer is the filesystem — leading to three predictable collisions:

1. **Duplicate work**: two agents pick up the same bug and burn tokens twice.
2. **Directory / file clobbering**: two agents edit overlapping paths concurrently.
3. **Exclusive resource contention**: two agents race on the same local GPU, port, or service.

## Architecture

```
Claude Code / Codex / OpenCode / Cursor / Custom Workers
        │  CLI / Unix Socket JSON-RPC (scoped role tokens)
        ▼
┌──────────────────────────────────────────────────────────┐
│ teamq Single-Writer Daemon (src/teamq.py)                │
│  ├── SQLite (WAL) atomic claim + monotonic fencing token │
│  ├── Scope overlap conflict guard (path/file/gpu/port/svc│
│  ├── Proof-gated done (rejects completion without proof) │
│  ├── 8+1 state machine + TTL leases + zombie reaper      │
│  └── Built-in live Web dashboard (teamq serve)           │
└───────────────────────────────┬──────────────────────────┘
                                │
        ┌───────────────────────┴──────────────────────────┐
        ▼                                                  ▼
  src/teamq_runner.py                           src/teamq_healthcheck.py
  (autonomous poll/claim/run/heartbeat/         (daemon, socket, queue &
   gpu-aware reconcile/watchdog)                 stuck-task health probe)
```

### Core Guarantees

- **Single-writer daemon + Unix Socket RPC**: eliminates SQLite write contention across concurrent agent processes while preserving offline admin fallback (`--offline-admin`).
- **Scoped role tokens + fencing tokens**: every `claim` increments a monotonic `fencing_token`; stale heartbeats, expired workers, or cross-agent mutations are rejected deterministically.
- **Resource & path overlap prevention**: declaring `--scope "path:~/proj/api, gpu:gpu-a, port:8000"` automatically blocks any overlapping candidate task (including parent/child directory overlap!).
- **Proof-gated completion**: `done <task_id>` rejects empty completions — workers must supply concrete command/output proof.
- **Zero dependencies**: pure Python 3.9+ stdlib (`sqlite3`, `socket`, `fcntl`, `hmac`, `secrets`, `threading`, `http.server`), verified in CI via `python -S`.

See [docs/DESIGN.md](docs/DESIGN.md) for the full protocol, state machine, and fencing design.

## Quick Start

```bash
git clone https://github.com/Liooo0/teamq.git
cd teamq

# 1. Start the single-writer daemon (defaults to ~/.teamq)
python3 src/teamq.py daemon start

# 2. Add a task with explicit scope (directory / GPU / port)
python3 src/teamq.py add "Implement streaming endpoint" \
  --project demo --scope "path:./api, port:8000" --by claude

# 3. Atomically claim next non-conflicting task (returns JSON + fencing_token; exit 3 on conflict)
python3 src/teamq.py claim --agent codex --ttl 1800

# 4. Hold an exclusive resource lease before touching shared GPU/services
python3 src/teamq.py hold gpu:gpu-a --agent codex --ttl 3600
python3 src/teamq.py free gpu:gpu-a --agent codex

# 5. Renew lease & complete with verifiable proof
python3 src/teamq.py hb <task_id> --agent codex
python3 src/teamq.py done <task_id> --agent codex --proof "pytest -q -> 42 passed"

# 6. Inspect global board or launch built-in dashboard
python3 src/teamq.py status
python3 src/teamq.py serve --port 8765
```

## Testing

```bash
python3 -m unittest -v tests.test_teamq_runner_v1
```

Covers single-writer daemon lifecycle, Unix Socket RPC authentication, scoped token isolation, fencing-token rejection of stale workers, path/GPU scope conflict detection, runner execution, watchdog reaping, and GPU-aware reconciliation.

## License

[MIT](LICENSE)
