# collie-commander — Implementation Plan

## Project Summary

NATS JetStream 기반 AI 에이전트 오케스트레이터.
PTY로 에이전트 프로세스를 관리하고, NATS를 통해 원격 제어 가능.

## Architecture

```
collie-commander run --config collie.toml    (데몬 — 에이전트 스폰/관리)
collie-commander console                      (TUI — 실시간 모니터링)
collie-commander ctl list/spawn/kill/shutdown  (CLI — 원격 제어)
collie-commander mcp-serve                    (MCP 서버 — Claude 통합)
collie-commander start/send/watch/status/stop (레거시 단일 에이전트)
```

```
[PC-A: run]              [PC-B: 에이전트 없음]
  ├─ agent: claude-1         ├─ ctl --commander pc-a list
  ├─ agent: claude-2         ├─ console  (TUI 감시)
  └─ NATS ←─────────────→   ├─ send claude-1 "hello"
                             └─ mcp-serve (Claude가 원격 제어)
```

## Completed (Phase 1-9)

- [x] `Cargo.toml` — portable-pty, async-nats, clap, tokio, ratatui, crossterm
- [x] `src/config.rs` — CommanderConfig, AgentConfig, RestartPolicy, RouteConfig
- [x] `src/protocol.rs` — Action, InputMsg, OutputMsg, AgentInfo, ControlMsg, ControlResponse
- [x] `src/nats.rs` — NatsHub (JetStream + KV store), ensure_stream, register/unregister agent
- [x] `src/runner.rs` — AgentRunner (PTY spawn), AgentHandle (stop_tx, join_handle)
- [x] `src/manager.rs` — MultiAgentManager (spawn/stop/monitor/route/control plane)
- [x] `src/mcp.rs` — MCP JSON-RPC 2.0 over stdio (list_agents, send_message, get_output, broadcast)
- [x] `src/tui.rs` — ratatui TUI console (F1-F9 탭, 실시간 출력, 입력)
- [x] `src/main.rs` — Run, Console, Ctl, McpServe + 레거시 서브커맨드

## Remaining Tasks

### Task 1: `examples/collie.toml` 예제 설정
로컬 데몬 + 원격 제어 시나리오 예제.

### Task 2: `cargo build` 성공 검증
컴파일 에러 수정 후 빌드 확인.

### Task 3: 에이전트별 MCP/Agent/Hook 프로비저닝 (신규 요청)

**유저 질문**: "collie-commander가 각 agent들에게 필요한 MCP, agent, hook 설치 가능?"

#### 현재 상태
- AgentConfig에 `command`, `args`, `restart`, `idle_timeout_secs`만 있음
- 에이전트 프로세스 스폰 시 `COLLIE_AGENT_ID`, `COLLIE_NATS_URL` env만 주입

#### 제안: AgentConfig에 프로비저닝 필드 추가

```toml
[[agents]]
id = "claude-1"
command = "claude"
args = ["--dangerously-skip-permissions"]

# 에이전트 실행 전 자동 설치
[agents.provision]
# MCP 서버 설치 (claude mcp add)
mcp_servers = [
  { name = "filesystem", command = "npx", args = ["-y", "@anthropic/mcp-filesystem", "/workspace"] },
  { name = "collie", command = "collie-commander", args = ["mcp-serve"] },
]
# Claude Code hooks (.claude/hooks.json 에 설정)
hooks = [
  { event = "on_tool_use", pattern = "Bash", command = "echo 'tool used'" },
]
# Claude agent 설정 (.claude/agents/)
agents = [
  { name = "researcher", file = "./agents/researcher.md" },
]
# 환경변수 추가 주입
env = { WORKSPACE = "/workspace", DEBUG = "true" }
# 작업 디렉토리 (에이전트 프로세스의 cwd)
workdir = "/path/to/project"
```

#### 구현 방향

1. **`config.rs`** — `ProvisionConfig` 구조체 추가
   - `mcp_servers: Vec<McpServerConfig>`
   - `hooks: Vec<HookConfig>`
   - `agents: Vec<AgentFileConfig>`
   - `env: HashMap<String, String>`
   - `workdir: Option<String>`

2. **`runner.rs`** — `AgentRunner::provision()` 메서드
   - 스폰 전에 MCP 서버 등록 (`claude mcp add --scope project`)
   - hooks.json 생성/수정
   - agents 디렉토리에 .md 파일 복사
   - env 변수 주입

3. **`mcp.rs`** — `provision_agent` MCP 도구 추가
   - 원격에서도 에이전트 프로비저닝 가능

#### 핵심 고려사항

- **Claude Code 전용?** — `claude mcp add` 같은 CLI는 Claude Code에만 해당. 다른 에이전트(Codex, Cursor)는 다른 방식.
- **범용 접근**: env + workdir + pre_run 스크립트로 범용화 가능
  ```toml
  [agents.provision]
  pre_run = ["./scripts/setup-agent.sh"]  # 스폰 전 실행할 스크립트
  post_run = ["./scripts/cleanup-agent.sh"]  # 종료 후 실행
  ```
- **Claude Code 특화**: MCP/hooks/agents는 Claude Code의 `.claude/` 디렉토리 구조에 직접 쓰기

## File Structure

```
collie-commander/
├── Cargo.toml
├── Cargo.lock
├── PLAN.md              ← 이 파일
├── examples/
│   └── collie.toml      ← TODO
├── src/
│   ├── main.rs          ✅
│   ├── config.rs        ✅ (provision 확장 필요)
│   ├── protocol.rs      ✅
│   ├── nats.rs          ✅
│   ├── runner.rs        ✅ (provision 확장 필요)
│   ├── manager.rs       ✅
│   ├── mcp.rs           ✅
│   └── tui.rs           ✅
└── target/
```

## Build & Test

```bash
cd D:\code\collie-commander
cargo build

# 단일 에이전트 (레거시)
collie-commander start bash

# 데몬 모드
collie-commander run --config examples/collie.toml

# TUI 콘솔
collie-commander console

# CLI 제어
collie-commander ctl list
collie-commander ctl spawn --id test --command bash

# MCP 서버
collie-commander mcp-serve
```

## Next Steps (우선순위)

1. `cargo build` 성공시키기 (컴파일 에러 수정)
2. `examples/collie.toml` 생성
3. Task 3 (provision) 설계 확정 → 구현
