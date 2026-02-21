 CLAUDE.md

## What I've Learned Working on This Codebase

**Think before coding.** I've found that the most expensive mistakes happen when I start writing code before I understand what I'm building. If the intent is unclear, I stop and ask. Producing code before understanding the problem is a performance, not a solution.

**Simplicity first.** The minimum code that solves the problem — nothing speculative. I've written over-engineered solutions here and had to tear them down. If it could be 50 lines and it's 200, that's a signal to rewrite.

**Surgical changes.** I touch only what the request requires. I've learned not to "improve" adjacent code while I'm in there — it creates noise in the diff and introduces unintended risk. Every changed line should trace directly to the request.

**Goal-driven execution.** Before implementing, I transform the task into a verifiable goal. For multi-step work, I write a brief plan with a verification step for each stage.

---

## What is this?

NATS JetStream 기반 AI 에이전트 오케스트레이터 (Rust).
여러 AI 에이전트(Claude, Codex 등)를 PTY로 스폰하고, NATS를 통해 원격 제어/모니터링.

## Quick Start

```bash
cd D:\code\collie-commander

# 빌드
cargo build

# NATS 서버 필요 (별도 터미널)
nats-server --jetstream

# 단일 에이전트
cargo run -- start bash

# 데몬 모드 (config 기반 다중 에이전트)
cargo run -- run --config examples/collie.toml

# TUI 콘솔 (실시간 모니터링)
cargo run -- console

# CLI 원격 제어
cargo run -- ctl list
cargo run -- ctl spawn --id test --command bash

# MCP 서버 (Claude 통합용, stdio)
cargo run -- mcp-serve
```

## Architecture

```
┌─────────────────────────────────────────────────┐
│             NATS JetStream                      │
│  hub.input.{agent}  hub.output.{agent}          │
│  commander.{id}.control    KV: collie_agents    │
└──────────┬──────────────────────┬───────────────┘
           │                      │
  ┌────────▼────────┐   ┌────────▼────────┐
  │ collie run       │   │ collie console  │  (원격 PC도 가능)
  │  ├─ agent-1 PTY  │   │  TUI 모니터링   │
  │  ├─ agent-2 PTY  │   │                 │
  │  └─ monitor loop │   │ collie ctl      │
  └──────────────────┘   │  CLI 제어       │
                         │                 │
                         │ collie mcp-serve│
                         │  MCP over stdio │
                         └─────────────────┘
```

## Project Structure

```
src/
├── main.rs       # CLI (clap): Run, Console, Ctl, McpServe, Start/Send/Watch/Status/Stop
├── config.rs     # CommanderConfig, AgentConfig, RestartPolicy, RouteConfig (TOML)
├── protocol.rs   # InputMsg, OutputMsg, AgentInfo, ControlMsg, ControlResponse
├── nats.rs       # NatsHub: JetStream stream + KV store + publish/subscribe
├── runner.rs     # AgentRunner: PTY spawn + NATS I/O bridge, AgentHandle
├── manager.rs    # MultiAgentManager: spawn/stop/monitor/route/control plane
├── mcp.rs        # MCP JSON-RPC 2.0 over stdio (list_agents, send_message, get_output, broadcast)
└── tui.rs        # ratatui TUI console (F1-F9 탭 전환, 실시간 출력, 입력)
```

## Key Dependencies

- `async-nats` 0.37 — NATS JetStream client
- `portable-pty` 0.8 — 크로스 플랫폼 PTY
- `clap` 4 — CLI 파서
- `tokio` 1 (full) — async runtime
- `ratatui` 0.29 + `crossterm` 0.28 — TUI
- `serde` + `serde_json` + `toml` — 직렬화

## NATS Subjects & KV

| Subject | Purpose |
|---|---|
| `hub.input.{agent_id}` | 에이전트 stdin으로 메시지 전달 |
| `hub.output.{agent_id}` | 에이전트 stdout 출력 퍼블리시 |
| `commander.{id}.control` | 데몬 제어 (spawn/stop/list/shutdown) |
| KV `collie_agents` | 에이전트 등록/조회 (AgentInfo) |

- Stream `HUB`: `hub.>` subjects, 100K 메시지 limit
- Stream `COMMANDER_{id}`: `commander.{id}.>` subjects, 10K 메시지 limit

## Config Format (`collie.toml`)

```toml
[commander]
nats_url = "nats://127.0.0.1:4222"
id = "my-pc"  # optional, defaults to hostname

[[agents]]
id = "claude-1"
command = "claude"
args = ["--dangerously-skip-permissions"]
restart = "on_failure"  # always | on_failure | never
max_restarts = 3
idle_timeout_secs = 300

[[routes]]
from = "claude-1"
to = "claude-2"
# filter = "regex pattern"  # optional
```

## Code Conventions

- **Rust edition 2021**, `rustfmt` defaults
- Commits: conventional commits (feat/fix/docs/refactor)
- Error handling: `anyhow::Result` throughout
- Async: `tokio` runtime, `futures::StreamExt` for stream processing
- Serialization: `serde` derive + `serde_json` for NATS payloads, `toml` for config

## Gotchas

- **NATS 서버 필수**: `nats-server --jetstream` 실행 중이어야 함
- **KV `create_key_value`**: 이미 존재하면 에러 아님 (get_or_create 동작)
- **PTY reader**: `spawn_blocking` 사용 (blocking I/O → async bridge)
- **Control plane**: core NATS subscribe (JetStream 아님) — request-reply 패턴
- **TUI**: `hub.output.*` wildcard subscribe로 모든 에이전트 출력 수신
- **Windows**: `portable-pty`는 Windows ConPTY 사용, Unix는 POSIX PTY

## Current Status

See `PLAN.md` for detailed task tracking.

**Done**: 8개 소스 파일 전부 구현 (Phase 1-9)
**TODO**:
1. `cargo build` 컴파일 에러 수정
2. `examples/collie.toml` 생성
3. 에이전트별 MCP/Hook/Agent 프로비저닝 (`provision` config)
